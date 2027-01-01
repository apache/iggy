// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! One TCP or WebSocket connection that carries many requests at once.
//!
//! A writer task and a reader task own the two halves of the connection, and
//! each reply goes to the request with its id. So a caller that goes away
//! never leaves a frame half written or half read on the connection.

use crate::links::{
    Frame, LateReply, PreDispatchCancel, Reply, Transport, committing_cancel_requested,
    committing_cancelled, mark_committing_cancelled,
};
use crate::vsr::{decode_eviction, eviction_reason, peek_command, reply_request_id, response_size};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use iggy_binary_protocol::consensus::{Command, EvictionReason, HEADER_SIZE};
use iggy_common::IggyError;
#[cfg(all(feature = "ipc", target_os = "linux"))]
use iggy_ipc::{
    config::ClientService,
    link::{LinkReceiver, LinkSender},
    stream::StreamLimits,
    wake::WakeListener,
};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
#[cfg(all(feature = "ipc", target_os = "linux"))]
use tokio::sync::Notify;
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tracing::{debug, error, trace};

#[cfg(all(feature = "ipc", target_os = "linux"))]
pub(super) mod ipc;

/// Frames queued for the writer task before a sender waits for room.
const LINK_WRITE_QUEUE: usize = 32;
/// Requests that wait for a reply on one link at once. It matches
/// `message_bus.client_queue_capacity`, the most requests the server runs at
/// once for one connection.
const MAX_PENDING_PER_LINK: usize = 256;
/// A peer that stops reading cannot hold up a shutdown for longer than this.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
/// Socket stream buffer sizes: keep writes at 8 KiB so larger frames bypass
/// copying and go out via vectored writes, and read headers and small replies
/// through a reusable 16 KiB buffer while streaming large reply bodies directly
/// into an exact-sized `BytesMut`.
const TCP_WRITE_BUFFER_SIZE: usize = 8 * 1024;
const TCP_READ_CHUNK_SIZE: usize = 16 * 1024;
const WEBSOCKET_CLOSE_REASON: &str = "Client requested shutdown";

type Waiter = oneshot::Sender<Result<Reply, IggyError>>;

struct QueuedFrame {
    frame: Frame,
    uses_write_permit: bool,
}

/// A connection that carries many requests at once. Dropping the link stops
/// its tasks, which closes the connection.
#[derive(Debug)]
pub struct MuxLink {
    shared: Arc<MuxShared>,
    queue: mpsc::Sender<QueuedFrame>,
    tasks: LinkTasks,
    transport: Transport,
}

#[derive(Debug)]
struct MuxShared {
    peer: SocketAddr,
    evicted: AtomicBool,
    no_session_eviction: AtomicBool,
    pending: StdMutex<Pending>,
    permits: Semaphore,
    write_permits: Semaphore,
    /// Before bind, request ids repeat, so one such exchange runs at a time.
    unbound: Mutex<()>,
    /// Turns true once, when the link closes.
    closed: watch::Sender<bool>,
    /// Captured at link startup so `PendingEntry::drop` can spawn late
    /// settlement even when a future is dropped outside a Tokio runtime.
    runtime: tokio::runtime::Handle,
}

#[derive(Debug)]
struct Pending {
    /// Cleared when the link closes. A closed link never opens again.
    open: bool,
    waiters: HashMap<u64, (Awaiting, Option<usize>)>,
}

/// What waits for the reply of a request.
enum Awaiting {
    Caller(Waiter),
    /// A committing request whose caller left after the cancel. Its one reply settles it.
    Cancelled(LateReply),
}

impl fmt::Debug for Awaiting {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Caller(_) => "Caller",
            Self::Cancelled(_) => "Cancelled",
        })
    }
}

impl Awaiting {
    fn answer(self, result: Result<Reply, IggyError>) {
        match self {
            Self::Caller(waiter) => {
                // An error means that the caller left, and no one takes the reply.
                let _: Option<()> = waiter.send(result).ok();
            }
            Self::Cancelled(late) => late(result),
        }
    }
}

#[derive(Debug)]
struct LinkTasks {
    writer: JoinHandle<()>,
    reader: JoinHandle<()>,
}

impl Drop for LinkTasks {
    fn drop(&mut self) {
        self.writer.abort();
        self.reader.abort();
    }
}

/// A request that waits for its reply. Dropping it ends the wait.
struct PendingEntry<'a> {
    shared: &'a MuxShared,
    request: u64,
    /// Set for a repeated id that reached the queue: its late reply would
    /// answer the next request with the same id.
    close_if_abandoned: bool,
    cancellation: Option<(mpsc::OwnedPermit<QueuedFrame>, Frame)>,
    /// The reply of the request, until the caller takes it.
    reply: Option<oneshot::Receiver<Result<Reply, IggyError>>>,
    /// Takes the reply that the cancel of a committing request leaves.
    late: Option<LateReply>,
}

/// What a reader holds of a frame that spans messages.
#[derive(Debug, Default)]
struct Spanning {
    /// The bytes so far of a frame that a request waits for.
    buffer: BytesMut,
    /// The bytes still to come of a frame that nothing waits for. The
    /// reader drops them, as the TCP reader does.
    skip: usize,
}

impl Spanning {
    /// Counts off the part of `len` new bytes that `skip` covers, and
    /// returns that part.
    fn skip(&mut self, len: usize) -> usize {
        let skipped = self.skip.min(len);
        self.skip -= skipped;
        skipped
    }
}

impl MuxLink {
    pub(crate) fn forget_cancelled(&self, request: u64) {
        let removed = {
            let mut pending = self.shared.lock_pending();
            if !matches!(
                pending.waiters.get(&request),
                Some((Awaiting::Cancelled(_), _))
            ) {
                return;
            }
            pending.waiters.remove(&request)
        };
        drop(removed);
    }

    pub(crate) fn evicted(&self) -> bool {
        self.shared.evicted.load(Ordering::Acquire)
    }

    pub(crate) fn no_session_eviction(&self) -> bool {
        self.shared.no_session_eviction.load(Ordering::Acquire)
    }

    pub(crate) fn peer(&self) -> SocketAddr {
        self.shared.peer
    }

    pub(crate) const fn transport(&self) -> Transport {
        self.transport
    }

    /// A link over the two halves of a TCP connection to `peer`, plain or
    /// TLS.
    pub(crate) fn tcp<R, W>(reader: R, writer: W, peer: SocketAddr) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Self::over_stream(reader, writer, peer, Transport::Tcp { peer })
    }

    /// A link over the two halves of a byte stream that `transport` carries.
    pub(crate) fn over_stream<R, W>(
        reader: R,
        writer: W,
        peer: SocketAddr,
        transport: Transport,
    ) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Self::start(
            peer,
            transport,
            |frames, shared| {
                write_tcp(
                    BufWriter::with_capacity(TCP_WRITE_BUFFER_SIZE, writer),
                    frames,
                    shared,
                )
            },
            |shared| read_tcp(reader, shared),
        )
    }

    /// A link over a WebSocket connection, plain or TLS.
    pub(crate) fn websocket<S>(stream: WebSocketStream<S>, peer: SocketAddr) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (sink, stream) = stream.split();
        Self::start(
            peer,
            Transport::WebSocket,
            |frames, shared| write_websocket(sink, frames, shared),
            |shared| read_websocket(stream, shared),
        )
    }

    /// A link over the two halves of a shared memory connection, from
    /// [`iggy_ipc::link::join`] with the limits `down`. `listener` is the
    /// listener of the wake service of that connection.
    ///
    /// The writer task owns `sender`. Its drop is the close signal for the
    /// server, and it also runs when the task is aborted.
    ///
    /// # Errors
    ///
    /// Returns an error if the runtime cannot watch the descriptor of
    /// `listener`. The halves drop then, which closes the connection.
    #[cfg(all(feature = "ipc", target_os = "linux"))]
    pub(crate) fn ipc(
        sender: LinkSender<ClientService>,
        receiver: LinkReceiver<ClientService>,
        listener: WakeListener<ClientService>,
        down: StreamLimits,
        peer: SocketAddr,
    ) -> io::Result<Self> {
        let chunk = down.chunk();
        let wake = ipc::register_wake(listener)?;
        let credit = Arc::new(Notify::new());
        let writer_credit = Arc::clone(&credit);
        Ok(Self::start(
            peer,
            Transport::SharedMemory,
            |frames, shared| ipc::write_ipc(sender, chunk, writer_credit, frames, shared),
            |shared| ipc::read_ipc(receiver, wake, down.borrow(), credit, shared),
        ))
    }

    /// Sends `frame` and waits for its reply until `deadline`. `sent` turns
    /// true when the frame reaches the queue, so a caller that goes away
    /// before the reply still knows that the frame left.
    ///
    /// `NotConnected` means the frame never reached the queue, so the request
    /// can go again. `Disconnected` or an eviction reason means it did, and no
    /// reply came.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the write permit stays held until the frame is queued, and then passes to the \
                  writer"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "keeps permit acquisition, pre-enqueue cancellation, and reply wait in one scope"
    )]
    pub(crate) async fn send(
        &self,
        frame: Frame,
        deadline: Instant,
        sent: &mut bool,
        late: Option<LateReply>,
        pre_dispatch_cancel: PreDispatchCancel,
    ) -> Result<Reply, IggyError> {
        let request = frame.header.request;
        let unbound = frame.header.session == 0;
        let cancel_header = frame.header.deferred_cancellation();
        let cancel_unsent = matches!(pre_dispatch_cancel, PreDispatchCancel::Allow)
            && cancel_header.is_some()
            && late.is_some();
        if cancel_unsent && committing_cancel_requested() {
            mark_committing_cancelled();
            return Err(IggyError::TransientNotAccepted);
        }
        let _unbound_turn = if unbound {
            let turn = timeout_at(deadline, async {
                tokio::select! {
                    biased;
                    () = committing_cancelled(), if cancel_unsent => {
                        mark_committing_cancelled();
                        Err(IggyError::TransientNotAccepted)
                    }
                    guard = self.shared.unbound.lock() => Ok(guard),
                }
            })
            .await
            .map_err(|_| IggyError::NotConnected)??;
            Some(turn)
        } else {
            None
        };
        let _permit = timeout_at(deadline, async {
            tokio::select! {
                biased;
                () = committing_cancelled(), if cancel_unsent => {
                    mark_committing_cancelled();
                    Err(IggyError::TransientNotAccepted)
                }
                permit = self.shared.permits.acquire() => {
                    permit.map_err(|_| IggyError::NotConnected)
                }
            }
        })
        .await
        .map_err(|_| IggyError::NotConnected)??;
        let (waiter, reply) = oneshot::channel();
        let cancellation = if let Some(header) = cancel_header {
            Some((
                self.reserve_cancel_slot(deadline, cancel_unsent).await?,
                Frame {
                    header,
                    body: Bytes::new(),
                },
            ))
        } else {
            None
        };
        let write_permit = timeout_at(deadline, async {
            tokio::select! {
                biased;
                () = committing_cancelled(), if cancel_unsent => {
                    mark_committing_cancelled();
                    Err(IggyError::TransientNotAccepted)
                }
                permit = self.shared.write_permits.acquire() => {
                    permit.map_err(|_| IggyError::NotConnected)
                }
            }
        })
        .await
        .map_err(|_| IggyError::NotConnected)??;
        let late = late.filter(|_| cancellation.is_some());
        let mut entry =
            self.shared
                .wait_for(request, waiter, frame.response_body_limit(), late.is_some())?;
        entry.reply = Some(reply);
        let queue_permit = self.reserve_frame_slot(deadline, cancel_unsent).await?;
        // Final synchronous check right before handing the frame to the writer task so a
        // committing poll cancelled while waiting for queue capacity never leaves the client.
        if cancel_unsent && committing_cancel_requested() {
            mark_committing_cancelled();
            return Err(IggyError::TransientNotAccepted);
        }
        queue_permit.send(QueuedFrame {
            frame,
            uses_write_permit: true,
        });
        // A successful enqueue transfers the permit to the writer. A failed
        // or cancelled send still returns it through the borrowed guard.
        write_permit.forget();
        *sent = true;
        entry.close_if_abandoned = unbound;
        entry.late = late;
        entry.cancellation = cancellation;
        let committing = entry.late.is_some();
        let Some(pending_reply) = entry.reply.as_mut() else {
            return Err(IggyError::Disconnected);
        };
        let pending_cancellation = &mut entry.cancellation;
        let replied = timeout_at(deadline, async {
            if committing {
                tokio::select! {
                    biased;
                    replied = &mut *pending_reply => return replied,
                    () = committing_cancelled() => {
                        mark_committing_cancelled();
                    }
                }
                // The server answers the request once more, which settles it.
                if let Some((permit, cancel_frame)) = pending_cancellation.take() {
                    let _: mpsc::Sender<QueuedFrame> = permit.send(QueuedFrame {
                        frame: cancel_frame,
                        uses_write_permit: false,
                    });
                }
            }
            pending_reply.await
        })
        .await;
        // Only clear `late` when the caller actually received the result; a
        // deadline expiry leaves `late` intact so `PendingEntry::drop` cancels
        // the committing poll and settles it from the server's one reply.
        if replied.is_ok() {
            entry.late = None;
        }
        match replied {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(IggyError::Disconnected),
            Err(_) => {
                error!(
                    "No reply to request {request} from {} before its deadline.",
                    self.shared.peer
                );
                Err(IggyError::Disconnected)
            }
        }
    }

    async fn reserve_frame_slot(
        &self,
        deadline: Instant,
        is_committing: bool,
    ) -> Result<mpsc::Permit<'_, QueuedFrame>, IggyError> {
        if *self.shared.closed.borrow() {
            return Err(IggyError::NotConnected);
        }
        match self.queue.try_reserve() {
            Ok(permit) => Ok(permit),
            Err(mpsc::error::TrySendError::Closed(())) => Err(IggyError::NotConnected),
            Err(mpsc::error::TrySendError::Full(())) => {
                Box::pin(self.reserve_frame_slot_slow(deadline, is_committing)).await
            }
        }
    }

    async fn reserve_frame_slot_slow(
        &self,
        deadline: Instant,
        is_committing: bool,
    ) -> Result<mpsc::Permit<'_, QueuedFrame>, IggyError> {
        let closed = self.closed();
        timeout_at(deadline, async {
            tokio::select! {
                biased;
                () = committing_cancelled(), if is_committing => {
                    mark_committing_cancelled();
                    Err(IggyError::TransientNotAccepted)
                }
                () = closed => Err(IggyError::NotConnected),
                permit = self.queue.reserve() => {
                    permit.map_err(|_| IggyError::NotConnected)
                }
            }
        })
        .await
        .map_err(|_| IggyError::NotConnected)?
    }

    async fn reserve_cancel_slot(
        &self,
        deadline: Instant,
        is_committing: bool,
    ) -> Result<mpsc::OwnedPermit<QueuedFrame>, IggyError> {
        if *self.shared.closed.borrow() {
            return Err(IggyError::NotConnected);
        }
        match self.queue.clone().try_reserve_owned() {
            Ok(permit) => Ok(permit),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(IggyError::NotConnected),
            Err(mpsc::error::TrySendError::Full(_)) => {
                Box::pin(self.reserve_cancel_slot_slow(deadline, is_committing)).await
            }
        }
    }

    async fn reserve_cancel_slot_slow(
        &self,
        deadline: Instant,
        is_committing: bool,
    ) -> Result<mpsc::OwnedPermit<QueuedFrame>, IggyError> {
        let closed = self.closed();
        timeout_at(deadline, async {
            tokio::select! {
                biased;
                () = committing_cancelled(), if is_committing => {
                    mark_committing_cancelled();
                    Err(IggyError::TransientNotAccepted)
                }
                () = closed => Err(IggyError::NotConnected),
                permit = self.queue.clone().reserve_owned() => {
                    permit.map_err(|_| IggyError::NotConnected)
                }
            }
        })
        .await
        .map_err(|_| IggyError::NotConnected)?
    }

    /// Fails every waiting request. The writer task then ends the connection
    /// the way its protocol expects.
    pub(crate) fn close(&self) {
        self.shared.close(&IggyError::Disconnected);
    }

    /// The receiver lets a retirement timer wait without keeping the link alive.
    pub(crate) fn closed(&self) -> impl Future<Output = ()> + use<> {
        let mut closed = self.shared.closed.subscribe();
        async move {
            let _: Option<watch::Ref<'_, bool>> = closed.wait_for(|closed| *closed).await.ok();
        }
    }

    /// Ends the connection the way its protocol expects: a FIN for TCP, a
    /// Close message for WebSocket. The link counts as closed first, so the
    /// reader does not report the end of the connection as an error.
    pub(crate) async fn shutdown(self) {
        let Self {
            shared,
            queue,
            mut tasks,
            ..
        } = self;
        shared.close(&IggyError::Disconnected);
        drop(queue);
        // A writer that does not end in time aborts when `tasks` drops.
        let _: Option<Result<(), JoinError>> =
            timeout(SHUTDOWN_TIMEOUT, &mut tasks.writer).await.ok();
    }

    fn start<Writer, Reader>(
        peer: SocketAddr,
        transport: Transport,
        writer: impl FnOnce(mpsc::Receiver<QueuedFrame>, Arc<MuxShared>) -> Writer,
        reader: impl FnOnce(Arc<MuxShared>) -> Reader,
    ) -> Self
    where
        Writer: Future<Output = ()> + Send + 'static,
        Reader: Future<Output = ()> + Send + 'static,
    {
        let shared = Arc::new(MuxShared {
            peer,
            evicted: AtomicBool::new(false),
            no_session_eviction: AtomicBool::new(false),
            pending: StdMutex::new(Pending {
                open: true,
                waiters: HashMap::new(),
            }),
            permits: Semaphore::new(MAX_PENDING_PER_LINK),
            write_permits: Semaphore::new(LINK_WRITE_QUEUE),
            unbound: Mutex::new(()),
            closed: watch::Sender::new(false),
            runtime: tokio::runtime::Handle::current(),
        });
        // At most MAX_PENDING_PER_LINK slots are held for cancellation. The
        // remaining slots let the FIFO drain, while write_permits bounds payloads.
        let (queue, frames) = mpsc::channel(LINK_WRITE_QUEUE + MAX_PENDING_PER_LINK);
        let tasks = LinkTasks {
            writer: tokio::spawn(writer(frames, Arc::clone(&shared))),
            reader: tokio::spawn(reader(Arc::clone(&shared))),
        };
        Self {
            shared,
            queue,
            tasks,
            transport,
        }
    }
}

impl MuxShared {
    fn wait_for(
        &self,
        request: u64,
        waiter: Waiter,
        limit: Option<usize>,
        committing: bool,
    ) -> Result<PendingEntry<'_>, IggyError> {
        let mut pending = self.lock_pending();
        if !pending.open {
            return Err(IggyError::NotConnected);
        }
        if committing && pending.waiters.len() >= MAX_PENDING_PER_LINK {
            return Err(IggyError::TransientNotAccepted);
        }
        match pending.waiters.entry(request) {
            // Two requests with one id could not tell their replies apart.
            Entry::Occupied(_) => {
                error!(
                    "Request {request} already waits for a reply from {}.",
                    self.peer
                );
                Err(IggyError::NotConnected)
            }
            Entry::Vacant(entry) => {
                let _: &mut (Awaiting, Option<usize>) =
                    entry.insert((Awaiting::Caller(waiter), limit));
                Ok(PendingEntry {
                    shared: self,
                    request,
                    close_if_abandoned: false,
                    cancellation: None,
                    reply: None,
                    late: None,
                })
            }
        }
    }

    /// Dispatches each whole frame of `message` as a slice of it. Only a frame
    /// that spans messages and that a request waits for is copied, into the
    /// buffer of `spanning`.
    fn deliver_message(
        &self,
        spanning: &mut Spanning,
        mut message: Bytes,
    ) -> Result<(), IggyError> {
        message.advance(self.consume_prefix(spanning, &message)?);
        self.deliver_frames(spanning, message)
    }

    fn deliver_frames(&self, spanning: &mut Spanning, mut message: Bytes) -> Result<(), IggyError> {
        while let Some(&header) = message.first_chunk::<HEADER_SIZE>() {
            let (size, read) = self.frame_size(&header)?;
            if message.len() < size {
                if !read {
                    spanning.skip = size - message.len();
                    return Ok(());
                }
                spanning.buffer.reserve(size);
                break;
            }
            if !read {
                message.advance(size);
                continue;
            }
            let body = message.split_to(size).slice(HEADER_SIZE..);
            self.dispatch(Reply { header, body })?;
        }
        spanning.buffer.extend_from_slice(&message);
        Ok(())
    }

    /// Only the unfinished frame goes into the buffer. A small reply in the
    /// rest of the message must never hold that allocation.
    fn consume_prefix(&self, spanning: &mut Spanning, bytes: &[u8]) -> Result<usize, IggyError> {
        if spanning.buffer.is_empty() {
            return Ok(spanning.skip(bytes.len()));
        }
        let prefix = HEADER_SIZE
            .saturating_sub(spanning.buffer.len())
            .min(bytes.len());
        spanning.buffer.extend_from_slice(&bytes[..prefix]);
        let Some(&header) = spanning.buffer.first_chunk::<HEADER_SIZE>() else {
            return Ok(prefix);
        };
        let (size, read) = self.frame_size(&header)?;
        let remaining = size - spanning.buffer.len();
        if !read {
            spanning.buffer = BytesMut::new();
            spanning.skip = remaining;
            return Ok(prefix + spanning.skip(bytes.len() - prefix));
        }
        let taken = remaining.min(bytes.len() - prefix);
        spanning.buffer.reserve(remaining);
        spanning
            .buffer
            .extend_from_slice(&bytes[prefix..prefix + taken]);
        if taken == remaining {
            let body = std::mem::take(&mut spanning.buffer)
                .freeze()
                .slice(HEADER_SIZE..);
            self.dispatch(Reply { header, body })?;
        }
        Ok(prefix + taken)
    }

    /// The size of the frame, and whether something reads its body. Nothing
    /// reads a reply that no request waits for.
    fn frame_size(&self, header: &[u8; HEADER_SIZE]) -> Result<(usize, bool), IggyError> {
        let size = response_size(header).map_err(|_| {
            error!(
                "Received a frame shorter than its header from {}.",
                self.peer
            );
            IggyError::Disconnected
        })?;
        if peek_command(header) != Command::Reply {
            return Ok((size, true));
        }
        match self.lock_pending().waiters.get(&reply_request_id(header)) {
            Some((_, Some(limit))) if size - HEADER_SIZE > *limit => {
                Err(IggyError::InvalidSizeBytes)
            }
            waiter => Ok((size, waiter.is_some())),
        }
    }

    /// Gives a reply to the request that waits for it. An error closes the link,
    /// so an eviction interrupts every request sharing that connection.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "a client takes only a reply or an eviction, and every other `Command` is invalid here"
    )]
    fn dispatch(&self, reply: Reply) -> Result<(), IggyError> {
        match peek_command(&reply.header) {
            Command::Reply => {
                let request = reply_request_id(&reply.header);
                let waiter = self.lock_pending().waiters.remove(&request);
                if let Some((waiter, _)) = waiter {
                    waiter.answer(Ok(reply));
                } else {
                    trace!(
                        "Dropped a reply to request {request} from {}, which nothing waits for.",
                        self.peer
                    );
                }
                Ok(())
            }
            Command::Eviction => {
                self.evicted.store(true, Ordering::Release);
                self.no_session_eviction.store(
                    eviction_reason(&reply.header) == Some(EvictionReason::NoSession),
                    Ordering::Release,
                );
                Err(decode_eviction(&reply.header))
            }
            _ => {
                error!(
                    "Received a frame that is neither a reply nor an eviction from {}.",
                    self.peer
                );
                Err(IggyError::Disconnected)
            }
        }
    }

    /// Fails every waiting request with `reason`. A request that comes later
    /// fails with `NotConnected`.
    fn close(&self, reason: &IggyError) {
        let waiters = {
            let mut pending = self.lock_pending();
            pending.open = false;
            std::mem::take(&mut pending.waiters)
        };
        self.permits.close();
        self.write_permits.close();
        let _: bool = self.closed.send_replace(true);
        for (waiter, _) in waiters.into_values() {
            waiter.answer(Err(reason.clone()));
        }
    }

    /// The next frame to write, or `None` once the link closed or every
    /// sender went away.
    async fn next_frame(&self, frames: &mut mpsc::Receiver<QueuedFrame>) -> Option<Frame> {
        let mut closed = self.closed.subscribe();
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => None,
            frame = frames.recv() => frame.map(|queued| {
                if queued.uses_write_permit {
                    self.write_permits.add_permits(1);
                }
                queued.frame
            }),
        }
    }

    fn is_open(&self) -> bool {
        self.lock_pending().open
    }

    fn lock_pending(&self) -> MutexGuard<'_, Pending> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for PendingEntry<'_> {
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the waiter leaves the map and its cancelled form goes back in under one lock"
    )]
    fn drop(&mut self) {
        let late = self.late.take();
        let (abandoned, late) = {
            let mut pending = self.shared.lock_pending();
            match pending.waiters.remove(&self.request) {
                // The cancel follows, and the server answers it once.
                Some((_, limit)) if late.is_some() && pending.open => {
                    if let Some(late) = late {
                        let _: Option<(Awaiting, Option<usize>)> = pending
                            .waiters
                            .insert(self.request, (Awaiting::Cancelled(late), limit));
                    }
                    (true, None)
                }
                Some(_) => (true, None),
                None => (false, late),
            }
        };
        // The reply arrived before the caller left, so it settles the request now.
        if let Some(late) = late
            && let Some(mut reply) = self.reply.take()
        {
            match reply.try_recv() {
                Ok(result) => late(result),
                Err(oneshot::error::TryRecvError::Empty) => {
                    drop(self.shared.runtime.spawn(async move {
                        late(reply.await.unwrap_or(Err(IggyError::Disconnected)));
                    }));
                }
                Err(oneshot::error::TryRecvError::Closed) => late(Err(IggyError::Disconnected)),
            }
        }
        if abandoned && let Some((permit, frame)) = self.cancellation.take() {
            // Reserved before sending the poll, so cancellation cannot lose a
            // race with queue backpressure and always follows the original frame.
            let _: mpsc::Sender<QueuedFrame> = permit.send(QueuedFrame {
                frame,
                uses_write_permit: false,
            });
        }
        if abandoned && self.close_if_abandoned {
            debug!(
                "Closing the link to {}: request {} left before its reply.",
                self.shared.peer, self.request
            );
            self.shared.close(&IggyError::Disconnected);
        }
    }
}

async fn write_tcp<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut frames: mpsc::Receiver<QueuedFrame>,
    shared: Arc<MuxShared>,
) {
    while let Some(frame) = shared.next_frame(&mut frames).await {
        let written = async {
            // One write for both: a header sent alone makes Nagle hold the
            // body until the peer acknowledges the header, which it delays.
            let mut bytes = Buf::chain(bytemuck::bytes_of(&frame.header), &frame.body[..]);
            writer.write_all_buf(&mut bytes).await?;
            // A frame queued behind this one goes out with the same flush.
            if frames.is_empty() {
                writer.flush().await?;
            }
            Ok::<_, io::Error>(())
        }
        .await;
        if let Err(error) = written {
            error!("Failed to send a request to {}: {error}", shared.peer);
            shared.close(&IggyError::Disconnected);
            return;
        }
    }
    // The link ends either way, so a failed shutdown changes nothing.
    let _: Option<()> = writer.shutdown().await.ok();
}

async fn read_tcp<R: AsyncRead + Unpin>(mut reader: R, shared: Arc<MuxShared>) {
    let mut buf = BytesMut::with_capacity(TCP_READ_CHUNK_SIZE);
    let reason = loop {
        match read_tcp_reply(&mut reader, &mut buf, &shared).await {
            Ok(Some(reply)) => {
                if let Err(reason) = shared.dispatch(reply) {
                    break reason;
                }
            }
            Ok(None) => {}
            Err(error) => {
                if shared.is_open() {
                    error!("Failed to read a reply from {}: {error}", shared.peer);
                }
                break IggyError::Disconnected;
            }
        }
    };
    shared.close(&reason);
}

async fn read_tcp_reply<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    shared: &MuxShared,
) -> io::Result<Option<Reply>> {
    while buf.len() < HEADER_SIZE {
        if buf.capacity() < HEADER_SIZE {
            buf.reserve(TCP_READ_CHUNK_SIZE - buf.len());
        }
        if reader.read_buf(buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    let header = *buf
        .first_chunk::<HEADER_SIZE>()
        .ok_or(io::ErrorKind::UnexpectedEof)?;
    buf.advance(HEADER_SIZE);
    let (size, read) = shared
        .frame_size(&header)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    let body_len = size - HEADER_SIZE;
    let buffered = buf.len().min(body_len);
    if !read {
        buf.advance(buffered);
        let remaining = body_len - buffered;
        if remaining > 0 {
            let copied = tokio::io::copy(
                &mut (&mut *reader).take(remaining as u64),
                &mut tokio::io::sink(),
            )
            .await?;
            if copied != remaining as u64 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        return Ok(None);
    }
    if body_len <= TCP_READ_CHUNK_SIZE {
        buf.reserve(body_len.saturating_sub(buf.len()));
        while buf.len() < body_len {
            if reader.read_buf(buf).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        let body = Bytes::copy_from_slice(&buf[..body_len]);
        buf.advance(body_len);
        return Ok(Some(Reply { header, body }));
    }
    // Stream large frames directly into an exact-sized buffer so the reusable
    // chunk buffer stays small and a trailing small reply cannot pin this allocation.
    let mut body = BytesMut::with_capacity(body_len);
    body.extend_from_slice(&buf[..buffered]);
    buf.advance(buffered);
    let missing = body_len - buffered;
    let mut frame_rest = (&mut *reader).take(missing as u64);
    while body.len() < body_len {
        if frame_rest.read_buf(&mut body).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(Some(Reply {
        header,
        body: body.freeze(),
    }))
}

async fn write_websocket<S: AsyncRead + AsyncWrite + Unpin>(
    mut sink: SplitSink<WebSocketStream<S>, Message>,
    mut frames: mpsc::Receiver<QueuedFrame>,
    shared: Arc<MuxShared>,
) {
    while let Some(frame) = shared.next_frame(&mut frames).await {
        // A message takes one contiguous payload. Two fragments would make the
        // server join them with a copy of its own.
        let mut message = BytesMut::with_capacity(HEADER_SIZE + frame.body.len());
        message.put_slice(bytemuck::bytes_of(&frame.header));
        message.put_slice(&frame.body);
        let message = Message::Binary(message.freeze());
        // A frame queued behind this one goes out with the same flush.
        let written = if frames.is_empty() {
            sink.send(message).await
        } else {
            sink.feed(message).await
        };
        if let Err(error) = written {
            error!("Failed to send a request to {}: {error}", shared.peer);
            shared.close(&IggyError::Disconnected);
            return;
        }
    }
    let close = CloseFrame {
        code: CloseCode::Normal,
        reason: WEBSOCKET_CLOSE_REASON.into(),
    };
    // The link ends either way, so a failed close message changes nothing.
    let _: Option<()> = sink.send(Message::Close(Some(close))).await.ok();
}

async fn read_websocket<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: SplitStream<WebSocketStream<S>>,
    shared: Arc<MuxShared>,
) {
    let mut spanning = Spanning::default();
    let reason = loop {
        match stream.next().await {
            Some(Ok(message @ (Message::Binary(_) | Message::Text(_)))) => {
                if let Err(reason) = shared.deliver_message(&mut spanning, message.into_data()) {
                    break reason;
                }
            }
            // Tungstenite answers a Ping on the next read, and this loop
            // always reads.
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
            Some(Ok(Message::Close(_))) | None => {
                if shared.is_open() {
                    debug!("{} closed the WebSocket connection.", shared.peer);
                }
                break IggyError::Disconnected;
            }
            Some(Err(error)) => {
                if shared.is_open() {
                    error!("Failed to read a reply from {}: {error}", shared.peer);
                }
                break IggyError::Disconnected;
            }
        }
    };
    shared.close(&reason);
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;
    use crate::links::test_support::{
        CLIENT, DUPLEX_CAPACITY, LOCALHOST, read_request_header, reply, request, request_with_body,
    };
    use iggy_binary_protocol::consensus::{EvictionHeader, EvictionReason, RequestHeader};
    use std::collections::BTreeSet;
    use std::io::IoSlice;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{DuplexStream, duplex};
    use tokio_tungstenite::{accept_async, client_async};

    const BOUND_SESSION: u64 = 3;
    const UNBOUND_SESSION: u64 = 0;
    const TEST_BUDGET: Duration = Duration::from_secs(5);
    /// Larger than the buffers on both sides, so a reply arrives in pieces.
    const LARGE_REPLY: usize = 3 * DUPLEX_CAPACITY;
    /// Larger than the write buffer of a TCP link.
    const LARGE_REQUEST: usize = TCP_WRITE_BUFFER_SIZE + 1;

    /// A socket with room for every write, as a vectored TCP socket has. It
    /// records the bytes of each write call.
    #[derive(Clone, Default)]
    struct RecordingSocket {
        writes: Arc<StdMutex<Vec<usize>>>,
    }

    impl RecordingSocket {
        fn writes(&self) -> Vec<usize> {
            self.writes.lock().unwrap().clone()
        }

        fn take(&self, len: usize) -> Poll<io::Result<usize>> {
            self.writes.lock().unwrap().push(len);
            Poll::Ready(Ok(len))
        }
    }

    impl AsyncWrite for RecordingSocket {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.take(buf.len())
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            self.take(bufs.iter().map(|buf| buf.len()).sum())
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    enum Peer {
        Tcp(DuplexStream),
        WebSocket(Box<WebSocketStream<DuplexStream>>),
    }

    impl Peer {
        async fn read_request(&mut self) -> (RequestHeader, Bytes) {
            let (header, body): ([u8; HEADER_SIZE], Bytes) = match self {
                Self::Tcp(stream) => {
                    let mut header = [0; HEADER_SIZE];
                    stream.read_exact(&mut header).await.unwrap();
                    let size = read_request_header(&header).size as usize;
                    let mut body = vec![0; size - HEADER_SIZE];
                    stream.read_exact(&mut body).await.unwrap();
                    (header, body.into())
                }
                Self::WebSocket(stream) => {
                    let message = stream.next().await.unwrap().unwrap().into_data();
                    let header = *message.first_chunk::<HEADER_SIZE>().unwrap();
                    (header, message.slice(HEADER_SIZE..))
                }
            };
            (read_request_header(&header), body)
        }

        async fn write(&mut self, frame: Vec<u8>) {
            match self {
                Self::Tcp(stream) => stream.write_all(&frame).await.unwrap(),
                Self::WebSocket(stream) => {
                    stream.send(Message::Binary(frame.into())).await.unwrap();
                }
            }
        }
    }

    fn tcp_link() -> (MuxLink, Peer) {
        let (client, server) = duplex(DUPLEX_CAPACITY);
        let (reader, writer) = tokio::io::split(client);
        (MuxLink::tcp(reader, writer, LOCALHOST), Peer::Tcp(server))
    }

    async fn websocket_link() -> (MuxLink, WebSocketStream<DuplexStream>) {
        let (client, server) = duplex(DUPLEX_CAPACITY);
        let (client, server) = tokio::join!(
            client_async("ws://localhost/", client),
            accept_async(server)
        );
        (
            MuxLink::websocket(client.unwrap().0, LOCALHOST),
            server.unwrap(),
        )
    }

    fn reply_body(request: u64) -> Vec<u8> {
        vec![u8::try_from(request).unwrap(); LARGE_REPLY]
    }

    async fn send(link: &MuxLink, frame: Frame, deadline: Instant) -> Result<Reply, IggyError> {
        link.send(frame, deadline, &mut false, None, PreDispatchCancel::Skip)
            .await
    }

    #[tokio::test]
    async fn given_two_requests_in_flight_when_replies_arrive_reversed_should_deliver_each_to_its_caller()
     {
        let (websocket, server) = websocket_link().await;
        for (link, mut peer) in [tcp_link(), (websocket, Peer::WebSocket(Box::new(server)))] {
            let deadline = Instant::now() + TEST_BUDGET;
            let answer = async {
                let (first, first_body) = peer.read_request().await;
                let (second, second_body) = peer.read_request().await;
                for (header, body) in [(second, second_body), (first, first_body)] {
                    assert_eq!(body[..], header.request.to_le_bytes());
                    peer.write(reply(header.request, &reply_body(header.request)))
                        .await;
                }
            };
            let (first, second, ()) = tokio::join!(
                send(&link, request(1, BOUND_SESSION), deadline),
                send(&link, request(2, BOUND_SESSION), deadline),
                answer
            );
            assert_eq!(first.unwrap().body[..], reply_body(1));
            assert_eq!(second.unwrap().body[..], reply_body(2));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_frame_larger_than_the_write_buffer_when_sent_should_reach_the_socket_in_one_write()
     {
        let (reader, _peer) = duplex(DUPLEX_CAPACITY);
        let socket = RecordingSocket::default();
        let link = MuxLink::tcp(reader, socket.clone(), LOCALHOST);
        let frame = request_with_body(1, BOUND_SESSION, Bytes::from(vec![0; LARGE_REQUEST]));

        // The peer never answers, so the request ends at its deadline.
        let unanswered = send(&link, frame, Instant::now() + TEST_BUDGET).await;

        assert_eq!(unanswered.unwrap_err(), IggyError::Disconnected);
        assert_eq!(socket.writes(), [HEADER_SIZE + LARGE_REQUEST]);
    }

    #[tokio::test]
    async fn given_a_cancelled_caller_when_its_late_reply_arrives_should_not_complete_the_next_request()
     {
        let (link, mut peer) = tcp_link();
        let deadline = Instant::now() + TEST_BUDGET;
        {
            let cancelled = send(&link, request(1, BOUND_SESSION), deadline);
            tokio::pin!(cancelled);
            tokio::select! {
                result = &mut cancelled => panic!("no reply was sent: {result:?}"),
                (header, _) = peer.read_request() => assert_eq!(header.request, 1),
            }
        }
        assert!(link.shared.lock_pending().waiters.is_empty());

        let answer = async {
            let (header, _) = peer.read_request().await;
            peer.write(reply(1, b"late")).await;
            peer.write(reply(header.request, b"next")).await;
        };
        let (next, ()) = tokio::join!(send(&link, request(2, BOUND_SESSION), deadline), answer);
        assert_eq!(next.unwrap().body[..], *b"next");
    }

    #[tokio::test]
    async fn given_a_cancelled_deferred_poll_should_send_cancellation_and_keep_the_connection() {
        let (websocket, server) = websocket_link().await;
        for (link, mut peer) in [tcp_link(), (websocket, Peer::WebSocket(Box::new(server)))] {
            let deadline = Instant::now() + TEST_BUDGET;
            let mut frame = request(1, BOUND_SESSION);
            frame.header.reserved =
                iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
            {
                let cancelled = send(&link, frame, deadline);
                tokio::pin!(cancelled);
                tokio::select! {
                    result = &mut cancelled => panic!("no reply was sent: {result:?}"),
                    (header, _) = peer.read_request() => assert_eq!(header.request, 1),
                }
            }
            let (cancel, body) = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
            assert_eq!(
                cancel.reserved,
                iggy_binary_protocol::codes::CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes()
            );
            assert_eq!(cancel.request, 1);
            assert_eq!(cancel.session, BOUND_SESSION);
            assert!(body.is_empty());

            let answer = async {
                let (header, _) = peer.read_request().await;
                peer.write(reply(header.request, b"next")).await;
            };
            let (next, ()) = tokio::join!(send(&link, request(2, BOUND_SESSION), deadline), answer);
            assert_eq!(next.unwrap().body[..], *b"next");
        }
    }

    #[tokio::test]
    async fn given_more_parked_polls_than_write_slots_when_sending_should_keep_serving_requests() {
        const PARKED_POLLS: usize = LINK_WRITE_QUEUE * 2;
        let (websocket, server) = websocket_link().await;
        for (link, mut peer) in [tcp_link(), (websocket, Peer::WebSocket(Box::new(server)))] {
            let deadline = Instant::now() + TEST_BUDGET;
            let parked = futures::future::join_all((1..=PARKED_POLLS as u64).map(|id| {
                let mut frame = request(id, BOUND_SESSION);
                frame.header.reserved =
                    iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
                send(&link, frame, deadline)
            }));
            tokio::pin!(parked);
            tokio::select! {
                results = &mut parked => panic!("polls received no reply: {results:?}"),
                result = timeout(TEST_BUDGET, async {
                    for _ in 0..PARKED_POLLS {
                        peer.read_request().await;
                    }
                    let answer = async {
                        let (header, _) = peer.read_request().await;
                        peer.write(reply(header.request, b"ordinary")).await;
                    };
                    let (result, ()) = tokio::join!(
                        send(&link, request(PARKED_POLLS as u64 + 1, BOUND_SESSION), deadline),
                        answer,
                    );
                    assert_eq!(result.unwrap().body[..], *b"ordinary");
                }) => result.expect("parked polls must leave write capacity"),
            }
        }
    }

    /// A link whose writer stops before its first frame. The writer hands its queue of frames
    /// over and writes them once `resume` gives the queue back.
    struct PausedLink {
        link: MuxLink,
        peer: Peer,
        frames: mpsc::Receiver<QueuedFrame>,
        resume: oneshot::Sender<mpsc::Receiver<QueuedFrame>>,
    }

    impl PausedLink {
        async fn start(websocket: bool) -> Self {
            let (client, server) = duplex(DUPLEX_CAPACITY);
            let (resume, paused) = oneshot::channel();
            let (queued, queue) = oneshot::channel();
            let (link, peer) = if websocket {
                let (client, server) = tokio::join!(
                    client_async("ws://localhost/", client),
                    accept_async(server)
                );
                let (sink, stream) = client.unwrap().0.split();
                (
                    MuxLink::start(
                        LOCALHOST,
                        Transport::WebSocket,
                        |frames, shared| async move {
                            queued.send(frames).unwrap();
                            let frames = paused.await.unwrap();
                            write_websocket(sink, frames, shared).await;
                        },
                        |shared| read_websocket(stream, shared),
                    ),
                    Peer::WebSocket(Box::new(server.unwrap())),
                )
            } else {
                let (reader, writer) = tokio::io::split(client);
                (
                    MuxLink::start(
                        LOCALHOST,
                        Transport::Tcp { peer: LOCALHOST },
                        |frames, shared| async move {
                            queued.send(frames).unwrap();
                            let frames = paused.await.unwrap();
                            write_tcp(BufWriter::new(writer), frames, shared).await;
                        },
                        |shared| read_tcp(reader, shared),
                    ),
                    Peer::Tcp(server),
                )
            };
            let frames = queue.await.unwrap();
            Self {
                link,
                peer,
                frames,
                resume,
            }
        }
    }

    /// Reads the cancel of each poll in `pending_cancels`, then checks that a new request on
    /// `link` still gets its reply.
    async fn assert_cancels_then_traffic(
        link: &MuxLink,
        peer: &mut Peer,
        pending_cancels: &mut BTreeSet<u64>,
        deadline: Instant,
    ) {
        timeout(TEST_BUDGET, async {
            for _ in 0..MAX_PENDING_PER_LINK {
                let (header, body) = peer.read_request().await;
                assert_eq!(
                    header.reserved,
                    iggy_binary_protocol::codes::CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes()
                );
                assert!(
                    pending_cancels.remove(&header.request),
                    "cancel must match an earlier poll exactly once"
                );
                assert!(body.is_empty());
            }
            let answer = async {
                let (header, _) = peer.read_request().await;
                peer.write(reply(header.request, b"after cancellation"))
                    .await;
            };
            let (result, ()) = tokio::join!(
                send(
                    link,
                    request(
                        (LINK_WRITE_QUEUE + MAX_PENDING_PER_LINK + 1) as u64,
                        BOUND_SESSION
                    ),
                    deadline
                ),
                answer,
            );
            assert_eq!(result.unwrap().body[..], *b"after cancellation");
        })
        .await
        .expect("all cancellations and subsequent traffic must reach the peer");
    }

    #[tokio::test]
    async fn given_aborted_polls_and_full_queue_when_writer_resumes_should_preserve_order_and_drain()
     {
        for websocket in [false, true] {
            let PausedLink {
                link,
                mut peer,
                frames,
                resume,
            } = PausedLink::start(websocket).await;
            let deadline = Instant::now() + TEST_BUDGET;
            let poll = |id| {
                let mut frame = request(id, BOUND_SESSION);
                frame.header.reserved =
                    iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
                send(&link, frame, deadline)
            };
            // Since tokio 1.54 a send can take its queue permit and still yield
            // to the coop budget, so the capacity check below would pass before
            // every poll reached the FIFO. Unconstrained, one poll sends them all.
            let mut abandoned = Box::pin(tokio::task::unconstrained(futures::future::join_all(
                (1..=LINK_WRITE_QUEUE as u64).map(poll),
            )));
            timeout(TEST_BUDGET, async {
                // Reservations consume capacity before the send finishes.
                // Wait for the original frames themselves before dropping callers.
                while frames.len() != LINK_WRITE_QUEUE {
                    assert!(futures::poll!(&mut abandoned).is_pending());
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("every original poll must enter the FIFO before cancellation");
            assert_eq!(link.shared.write_permits.available_permits(), 0);
            let mut not_enqueued = Box::pin(poll((LINK_WRITE_QUEUE + 1) as u64));
            assert!(futures::poll!(&mut not_enqueued).is_pending());
            drop(not_enqueued);
            assert_eq!(link.shared.write_permits.available_permits(), 0);
            assert_eq!(
                link.queue.capacity(),
                MAX_PENDING_PER_LINK - LINK_WRITE_QUEUE
            );
            drop(abandoned);

            let mut waiting = Box::pin(futures::future::join_all(
                ((LINK_WRITE_QUEUE + 1) as u64..=(LINK_WRITE_QUEUE + MAX_PENDING_PER_LINK) as u64)
                    .map(poll),
            ));
            timeout(TEST_BUDGET, async {
                while link.queue.capacity() != 0 {
                    assert!(futures::poll!(&mut waiting).is_pending());
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancellations and reservations must fill the FIFO");
            assert_eq!(
                link.queue.capacity(),
                0,
                "cancels and reservations fill the FIFO"
            );
            assert_eq!(link.shared.write_permits.available_permits(), 0);
            resume.send(frames).unwrap();

            let mut pending_cancels = BTreeSet::new();
            tokio::select! {
                results = &mut waiting => panic!("polls received no reply: {results:?}"),
                result = timeout(TEST_BUDGET, async {
                    let mut abandoned = BTreeSet::new();
                    for _ in 0..LINK_WRITE_QUEUE {
                        let (header, _) = peer.read_request().await;
                        assert!(abandoned.insert(header.request));
                        assert_eq!(header.reserved, iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes());
                    }
                    for _ in 0..LINK_WRITE_QUEUE {
                        let (header, body) = peer.read_request().await;
                        assert!(abandoned.remove(&header.request), "cancel must match an earlier poll exactly once");
                        assert_eq!(header.reserved, iggy_binary_protocol::codes::CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());
                        assert!(body.is_empty());
                    }
                    for _ in 0..MAX_PENDING_PER_LINK {
                        let (header, _) = peer.read_request().await;
                        assert_eq!(header.reserved, iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes());
                        assert!(pending_cancels.insert(header.request));
                    }
                }) => result.expect("queued frames must drain despite held cancel reservations"),
            }
            drop(waiting);

            assert_cancels_then_traffic(&link, &mut peer, &mut pending_cancels, deadline).await;
            assert_eq!(
                link.shared.write_permits.available_permits(),
                LINK_WRITE_QUEUE
            );
        }
    }

    #[tokio::test]
    async fn given_a_lost_link_when_requests_are_pending_should_fail_all_of_them_at_once() {
        let (link, mut peer) = tcp_link();
        let deadline = Instant::now() + TEST_BUDGET;
        let lose = async move {
            peer.read_request().await;
            peer.read_request().await;
        };
        let (first, second, ()) = tokio::join!(
            send(&link, request(1, BOUND_SESSION), deadline),
            send(&link, request(2, BOUND_SESSION), deadline),
            lose
        );

        assert_eq!(first.unwrap_err(), IggyError::Disconnected);
        assert_eq!(second.unwrap_err(), IggyError::Disconnected);
        assert!(Instant::now() < deadline);
        let after = send(&link, request(3, BOUND_SESSION), deadline).await;
        assert_eq!(after.unwrap_err(), IggyError::NotConnected);
    }

    #[tokio::test]
    async fn given_an_eviction_when_requests_are_pending_should_fail_all_of_them_and_close_the_link()
     {
        let (link, mut peer) = tcp_link();
        let deadline = Instant::now() + TEST_BUDGET;
        let evict = async {
            peer.read_request().await;
            peer.read_request().await;
            let eviction = EvictionHeader::new(0, 0, 0, CLIENT, EvictionReason::StaleClient);
            peer.write(bytemuck::bytes_of(&eviction).to_vec()).await;
        };
        let (first, second, ()) = tokio::join!(
            send(&link, request(1, BOUND_SESSION), deadline),
            send(&link, request(2, BOUND_SESSION), deadline),
            evict
        );

        assert_eq!(first.unwrap_err(), IggyError::StaleClient);
        assert_eq!(second.unwrap_err(), IggyError::StaleClient);
        let after = send(&link, request(3, BOUND_SESSION), deadline).await;
        assert_eq!(after.unwrap_err(), IggyError::NotConnected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_full_pending_entries_when_sending_should_wait_inside_the_deadline() {
        const WAIT: Duration = Duration::from_millis(100);
        let (link, mut peer) = tcp_link();
        let far = Instant::now() + Duration::from_secs(3600);
        let held = futures::future::join_all(
            (1..=MAX_PENDING_PER_LINK as u64)
                .map(|id| send(&link, request(id, BOUND_SESSION), far)),
        );
        tokio::pin!(held);
        let read_all = async {
            for _ in 0..MAX_PENDING_PER_LINK {
                peer.read_request().await;
            }
        };
        tokio::select! {
            results = &mut held => panic!("no reply was sent: {results:?}"),
            () = read_all => {}
        }

        let started = Instant::now();
        let overflow = tokio::select! {
            results = &mut held => panic!("no reply was sent: {results:?}"),
            result = send(&link, request(MAX_PENDING_PER_LINK as u64 + 1, BOUND_SESSION), started + WAIT) => result,
        };

        assert_eq!(overflow.unwrap_err(), IggyError::NotConnected);
        assert_eq!(started.elapsed(), WAIT);
        assert!(timeout(WAIT, peer.read_request()).await.is_err());
    }

    #[tokio::test]
    async fn given_an_unbound_link_when_a_cancelled_caller_already_sent_should_close_the_link() {
        let (link, mut peer) = tcp_link();
        let deadline = Instant::now() + TEST_BUDGET;
        {
            let cancelled = send(&link, request(1, UNBOUND_SESSION), deadline);
            tokio::pin!(cancelled);
            tokio::select! {
                result = &mut cancelled => panic!("no reply was sent: {result:?}"),
                _ = peer.read_request() => {}
            }
        }

        let after = send(&link, request(1, UNBOUND_SESSION), deadline).await;
        assert_eq!(after.unwrap_err(), IggyError::NotConnected);
    }

    #[tokio::test]
    async fn given_a_pending_request_id_when_sent_again_should_refuse_the_second_send() {
        let (link, mut peer) = tcp_link();
        let deadline = Instant::now() + TEST_BUDGET;
        let first = send(&link, request(1, BOUND_SESSION), deadline);
        tokio::pin!(first);
        tokio::select! {
            result = &mut first => panic!("no reply was sent: {result:?}"),
            _ = peer.read_request() => {}
        }

        let duplicate = send(&link, request(1, BOUND_SESSION), deadline).await;
        assert_eq!(duplicate.unwrap_err(), IggyError::NotConnected);
        assert_eq!(
            link.shared.write_permits.available_permits(),
            LINK_WRITE_QUEUE
        );
        peer.write(reply(1, b"first")).await;
        assert_eq!(first.await.unwrap().body[..], *b"first");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_sender_waiting_for_a_permit_when_the_link_closes_should_fail_at_once() {
        for write_permits in [false, true] {
            let (link, peer) = tcp_link();
            let far = Instant::now() + Duration::from_secs(3600);
            let (semaphore, count) = if write_permits {
                (&link.shared.write_permits, LINK_WRITE_QUEUE)
            } else {
                (&link.shared.permits, MAX_PENDING_PER_LINK)
            };
            let _held = semaphore
                .acquire_many(u32::try_from(count).unwrap())
                .await
                .unwrap();
            let started = Instant::now();
            let waiting = send(&link, request(1, BOUND_SESSION), far);
            tokio::pin!(waiting);
            tokio::select! {
                result = &mut waiting => panic!("no permit was free: {result:?}"),
                () = tokio::task::yield_now() => {}
            }

            drop(peer);

            assert_eq!(waiting.await.unwrap_err(), IggyError::NotConnected);
            assert_eq!(started.elapsed(), Duration::ZERO);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_full_send_queue_when_the_link_closes_should_fail_queue_waiters_at_once() {
        let (link, _peer) = tcp_link();
        // Stall the writer by filling the duplex stream with one large frame, then fill
        // the send queue with cancel frames that do not consume `write_permits`.
        let large = request_with_body(1, BOUND_SESSION, Bytes::from(vec![0; DUPLEX_CAPACITY * 2]));
        link.queue
            .try_send(QueuedFrame {
                frame: large,
                uses_write_permit: false,
            })
            .unwrap();
        tokio::task::yield_now().await;
        let mut id = 2_u64;
        while link
            .queue
            .try_send(QueuedFrame {
                frame: request(id, BOUND_SESSION),
                uses_write_permit: false,
            })
            .is_ok()
        {
            id += 1;
        }

        let far = Instant::now() + Duration::from_secs(3600);
        let started = Instant::now();
        let mut deferred = request(id + 1, BOUND_SESSION);
        deferred.header.reserved =
            iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let waiting_reserve = send(&link, deferred, far);
        let waiting_send = send(&link, request(id + 2, BOUND_SESSION), far);
        tokio::pin!(waiting_reserve);
        tokio::pin!(waiting_send);
        tokio::select! {
            result = &mut waiting_reserve => panic!("queue was full: {result:?}"),
            result = &mut waiting_send => panic!("queue was full: {result:?}"),
            () = tokio::task::yield_now() => {}
        }

        link.close();

        assert_eq!(waiting_reserve.await.unwrap_err(), IggyError::NotConnected);
        assert_eq!(waiting_send.await.unwrap_err(), IggyError::NotConnected);
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(
            link.shared.write_permits.available_permits(),
            LINK_WRITE_QUEUE
        );
    }

    #[tokio::test]
    async fn given_websocket_messages_that_split_and_join_frames_should_deliver_each_reply() {
        const HEADER_CUT: usize = HEADER_SIZE / 2;
        const BODY_CUT: usize = HEADER_SIZE + 2;
        let (link, server) = websocket_link().await;
        let mut peer = Peer::WebSocket(Box::new(server));
        let deadline = Instant::now() + TEST_BUDGET;
        let answer = async {
            let (first, _) = peer.read_request().await;
            let (second, _) = peer.read_request().await;
            let mut joined = reply(second.request, &second.request.to_le_bytes());
            let split = reply(first.request, &first.request.to_le_bytes());
            joined.extend_from_slice(&split[..HEADER_CUT]);
            peer.write(joined).await;
            peer.write(split[HEADER_CUT..BODY_CUT].to_vec()).await;
            peer.write(split[BODY_CUT..].to_vec()).await;
        };
        let (first, second, ()) = tokio::join!(
            send(&link, request(1, BOUND_SESSION), deadline),
            send(&link, request(2, BOUND_SESSION), deadline),
            answer
        );
        assert_eq!(first.unwrap().body[..], 1u64.to_le_bytes());
        assert_eq!(second.unwrap().body[..], 2u64.to_le_bytes());
    }

    #[tokio::test]
    async fn given_a_full_late_reply_map_when_another_poll_leaves_should_bound_retained_callbacks()
    {
        let (link, _peer) = tcp_link();
        for request in 1..=MAX_PENDING_PER_LINK as u64 + 1 {
            let (waiter, _reply) = oneshot::channel();
            let Ok(mut entry) = link.shared.wait_for(request, waiter, None, true) else {
                break;
            };
            entry.late = Some(Box::new(|_| {}));
        }
        assert_eq!(
            link.shared.lock_pending().waiters.len(),
            MAX_PENDING_PER_LINK
        );
    }

    #[tokio::test]
    async fn given_a_reply_being_dispatched_when_its_caller_leaves_should_still_settle_it() {
        let (link, _peer) = tcp_link();
        let (waiter, reply) = oneshot::channel();
        let (settled, late_reply) = oneshot::channel();
        let mut entry = link.shared.wait_for(1, waiter, None, false).unwrap();
        entry.reply = Some(reply);
        entry.late = Some(Box::new(move |result| {
            let _ = settled.send(result);
        }));

        let (dispatching, _) = link.shared.lock_pending().waiters.remove(&1).unwrap();
        drop(entry);
        dispatching.answer(Ok(Reply {
            header: [0; HEADER_SIZE],
            body: Bytes::from_static(b"stored"),
        }));

        let result = timeout(TEST_BUDGET, late_reply).await.unwrap().unwrap();
        assert_eq!(result.unwrap().body[..], *b"stored");
    }

    #[tokio::test]
    async fn given_a_reply_being_dispatched_when_its_caller_drops_outside_a_runtime_should_still_settle_without_panicking()
     {
        let (link, _peer) = tcp_link();
        let shared = Arc::clone(&link.shared);
        let (waiter, reply) = oneshot::channel();
        let (settled, late_reply) = oneshot::channel();
        let mut entry = shared.wait_for(1, waiter, None, false).unwrap();
        entry.reply = Some(reply);
        entry.late = Some(Box::new(move |result| {
            let _ = settled.send(result);
        }));

        let (dispatching, _) = shared.lock_pending().waiters.remove(&1).unwrap();
        std::thread::scope(|scope| {
            scope
                .spawn(|| drop(entry))
                .join()
                .expect("dropping PendingEntry outside a Tokio runtime must not panic");
        });
        dispatching.answer(Ok(Reply {
            header: [0; HEADER_SIZE],
            body: Bytes::from_static(b"stored"),
        }));

        let result = timeout(TEST_BUDGET, late_reply).await.unwrap().unwrap();
        assert_eq!(result.unwrap().body[..], *b"stored");
    }

    #[tokio::test]
    async fn given_whole_replies_in_one_websocket_message_should_hand_over_slices_of_it() {
        let (link, _server) = websocket_link().await;
        let mut message = reply(1, &1u64.to_le_bytes());
        message.extend_from_slice(&reply(2, &2u64.to_le_bytes()));
        let message = Bytes::from(message);
        let (first_waiter, first) = oneshot::channel();
        let (second_waiter, second) = oneshot::channel();
        let _first_entry = link.shared.wait_for(1, first_waiter, None, false).unwrap();
        let _second_entry = link.shared.wait_for(2, second_waiter, None, false).unwrap();
        let mut spanning = Spanning::default();

        link.shared
            .deliver_message(&mut spanning, message.clone())
            .unwrap();

        let first = first.await.unwrap().unwrap();
        let second = second.await.unwrap().unwrap();
        let second_frame = message.len() / 2;
        assert_eq!(first.body.as_ptr(), message[HEADER_SIZE..].as_ptr());
        assert_eq!(
            second.body.as_ptr(),
            message[second_frame + HEADER_SIZE..].as_ptr()
        );
        assert!(spanning.buffer.is_empty());
    }

    #[tokio::test]
    async fn given_a_reply_that_nothing_waits_for_across_messages_should_skip_it_and_deliver_the_next()
     {
        let (link, _peer) = tcp_link();
        let unwanted = reply(1, &reply_body(1));
        let (waiter, next) = oneshot::channel();
        let _entry = link.shared.wait_for(2, waiter, None, false).unwrap();
        let header_cut = HEADER_SIZE + 1;
        let tail_cut = unwanted.len() - 1;
        let mut spanning = Spanning::default();

        link.shared
            .deliver_message(
                &mut spanning,
                Bytes::copy_from_slice(&unwanted[..header_cut]),
            )
            .unwrap();
        assert!(spanning.buffer.is_empty());
        link.shared
            .deliver_message(
                &mut spanning,
                Bytes::copy_from_slice(&unwanted[header_cut..tail_cut]),
            )
            .unwrap();
        assert!(spanning.buffer.is_empty());
        assert_eq!(spanning.skip, unwanted.len() - tail_cut);
        let mut rest = unwanted[tail_cut..].to_vec();
        rest.extend_from_slice(&reply(2, &2u64.to_le_bytes()));
        link.shared
            .deliver_message(&mut spanning, Bytes::from(rest))
            .unwrap();

        assert_eq!(next.await.unwrap().unwrap().body[..], 2u64.to_le_bytes());
        assert!(spanning.buffer.is_empty());
        assert_eq!(spanning.skip, 0);
    }

    #[tokio::test]
    async fn given_a_buffered_reply_when_its_caller_leaves_should_drop_its_bytes_and_deliver_the_next()
     {
        let (link, _peer) = tcp_link();
        let late = reply(1, &reply_body(1));
        let (late_waiter, _late) = oneshot::channel();
        let (next_waiter, next) = oneshot::channel();
        let late_entry = link.shared.wait_for(1, late_waiter, None, false).unwrap();
        let _next_entry = link.shared.wait_for(2, next_waiter, None, false).unwrap();
        let header_cut = HEADER_SIZE + 1;
        let tail_cut = late.len() - 1;
        let mut spanning = Spanning::default();

        link.shared
            .deliver_message(&mut spanning, Bytes::copy_from_slice(&late[..header_cut]))
            .unwrap();
        assert_eq!(spanning.buffer.len(), header_cut, "a request waits");
        assert!(
            spanning.buffer.capacity() >= late.len(),
            "the buffer has room for the whole reply"
        );
        drop(late_entry);
        link.shared
            .deliver_message(
                &mut spanning,
                Bytes::copy_from_slice(&late[header_cut..tail_cut]),
            )
            .unwrap();
        assert!(spanning.buffer.is_empty(), "nothing waits now");
        assert_eq!(spanning.buffer.capacity(), 0, "the buffer keeps no memory");
        assert_eq!(spanning.skip, late.len() - tail_cut);
        let mut rest = late[tail_cut..].to_vec();
        rest.extend_from_slice(&reply(2, &2u64.to_le_bytes()));
        link.shared
            .deliver_message(&mut spanning, Bytes::from(rest))
            .unwrap();

        assert_eq!(next.await.unwrap().unwrap().body[..], 2u64.to_le_bytes());
        assert!(spanning.buffer.is_empty());
        assert_eq!(spanning.skip, 0);
    }

    #[tokio::test]
    async fn given_a_skipped_reply_when_the_same_request_id_registers_before_its_body_arrives_should_not_deliver_empty_reply()
     {
        let (link, mut peer) = tcp_link();
        let stale_body = vec![0xAA; 1024];
        let stale = reply(1, &stale_body);
        // Send only the header of an unwanted reply for request 1 first.
        peer.write(stale[..HEADER_SIZE].to_vec()).await;
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Now a repeated request with id 1 registers while the reader is skipping the body.
        let (waiter, delivered) = oneshot::channel();
        let _entry = link.shared.wait_for(1, waiter, None, false).unwrap();

        // Finish the skipped body, then send the real reply for the repeated request 1.
        peer.write(stale[HEADER_SIZE..].to_vec()).await;
        peer.write(reply(1, b"fresh-reply")).await;

        let got = timeout(TEST_BUDGET, delivered)
            .await
            .expect("repeated request must receive its real reply")
            .unwrap()
            .unwrap();
        assert_eq!(got.body[..], *b"fresh-reply");
    }

    #[tokio::test]
    async fn given_a_cancelled_reply_when_its_last_byte_arrives_should_release_the_allocation() {
        let (link, _peer) = tcp_link();
        let late = reply(1, &reply_body(1));
        let (waiter, _reply) = oneshot::channel();
        let entry = link.shared.wait_for(1, waiter, None, false).unwrap();
        let mut spanning = Spanning::default();
        let tail = late.len() - 1;
        link.shared
            .deliver_message(&mut spanning, Bytes::copy_from_slice(&late[..tail]))
            .unwrap();
        let allocation = spanning.buffer.as_ptr();
        drop(entry);
        link.shared
            .deliver_message(&mut spanning, Bytes::copy_from_slice(&late[tail..]))
            .unwrap();

        assert_eq!(spanning.skip, 0);
        assert_eq!(spanning.buffer.capacity(), 0);
        assert_ne!(
            spanning.buffer.as_ptr(),
            allocation.wrapping_add(late.len())
        );
    }

    #[tokio::test]
    async fn given_a_reply_whose_header_spans_messages_should_size_the_buffer_for_the_whole_reply()
    {
        let (link, _peer) = tcp_link();
        let spanned = reply(1, &reply_body(1));
        let (waiter, delivered) = oneshot::channel();
        let _entry = link.shared.wait_for(1, waiter, None, false).unwrap();
        let header_cut = HEADER_SIZE / 2;
        let body_cut = HEADER_SIZE + 1;
        let mut spanning = Spanning::default();

        link.shared
            .deliver_message(
                &mut spanning,
                Bytes::copy_from_slice(&spanned[..header_cut]),
            )
            .unwrap();
        link.shared
            .deliver_message(
                &mut spanning,
                Bytes::copy_from_slice(&spanned[header_cut..body_cut]),
            )
            .unwrap();
        assert!(
            spanning.buffer.capacity() >= spanned.len(),
            "the buffer has room for the whole reply"
        );
        link.shared
            .deliver_message(&mut spanning, Bytes::copy_from_slice(&spanned[body_cut..]))
            .unwrap();

        assert_eq!(delivered.await.unwrap().unwrap().body, reply_body(1));
        assert!(spanning.buffer.is_empty());
    }

    #[tokio::test]
    async fn given_buffered_tcp_replies_when_reading_should_isolate_each_body_from_the_chunk() {
        let (link, _peer) = tcp_link();
        let (pending, _received) = oneshot::channel();
        let _entry = link.shared.wait_for(1, pending, None, false).unwrap();
        for size in [
            HEADER_SIZE + 1,
            TCP_READ_CHUNK_SIZE,
            TCP_READ_CHUNK_SIZE + 1,
        ] {
            let body = vec![42; size];
            let next = reply(1, b"next");
            let mut buf = BytesMut::with_capacity(2 * TCP_READ_CHUNK_SIZE);
            buf.extend_from_slice(&reply(1, &body));
            buf.extend_from_slice(&next);
            let allocation = buf.as_ptr().addr()..buf.as_ptr().addr() + buf.capacity();

            let first = read_tcp_reply(&mut tokio::io::empty(), &mut buf, &link.shared)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(first.body, body);
            assert_eq!(buf.as_ref(), next);
            assert!(!allocation.contains(&first.body.as_ptr().addr()));
        }
    }

    #[tokio::test]
    async fn given_isolated_small_replies_when_reading_should_reuse_the_chunk() {
        let (link, _peer) = tcp_link();
        let (pending, _received) = oneshot::channel();
        let _entry = link.shared.wait_for(1, pending, None, false).unwrap();
        let mut buf = BytesMut::with_capacity(TCP_READ_CHUNK_SIZE);
        let start = buf.as_ptr();
        let frame = reply(1, b"small");
        let mut retained = Vec::new();
        for _ in 0..3 {
            let item = read_tcp_reply(&mut frame.as_slice(), &mut buf, &link.shared)
                .await
                .unwrap()
                .unwrap();
            retained.push(item.body);
        }
        assert!(buf.as_ptr().addr() >= start.addr());
        assert!(buf.as_ptr().addr() < start.addr() + TCP_READ_CHUNK_SIZE);
        assert!(retained.iter().all(|body| body.as_ref() == b"small"));
    }

    #[tokio::test]
    async fn given_reply_limits_when_requests_share_a_link_should_bound_only_the_matching_reply() {
        const BODY_LIMIT: usize = 40;
        let (link, _peer) = tcp_link();
        let (limited, _limited_reply) = oneshot::channel();
        let (ordinary, _ordinary_reply) = oneshot::channel();
        let _limited_entry = link
            .shared
            .wait_for(1, limited, Some(BODY_LIMIT), false)
            .unwrap();
        let _ordinary_entry = link.shared.wait_for(2, ordinary, None, false).unwrap();
        let body = vec![0; BODY_LIMIT + 1];
        let mut frames = reply(3, &body);
        frames.extend_from_slice(&reply(2, &body));
        let mut reader = frames.as_slice();

        let mut buf = BytesMut::new();
        let orphan = read_tcp_reply(&mut reader, &mut buf, &link.shared)
            .await
            .unwrap();
        assert!(
            orphan.is_none(),
            "a cancelled reply is drained without retaining or dispatching its body"
        );
        let ordinary = read_tcp_reply(&mut reader, &mut buf, &link.shared)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ordinary.body.as_ref(), body);

        let oversized = reply(1, &body);
        let mut header_only = &oversized[..HEADER_SIZE];
        let mut header_buf = BytesMut::new();
        let error = read_tcp_reply(&mut header_only, &mut header_buf, &link.shared)
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            io::ErrorKind::InvalidData,
            "reject before reading the body"
        );
    }

    #[tokio::test]
    async fn given_a_websocket_link_when_shut_down_should_send_a_normal_close() {
        let (link, mut server) = websocket_link().await;

        link.shutdown().await;

        let message = timeout(TEST_BUDGET, server.next()).await.unwrap();
        assert!(
            matches!(
                message,
                Some(Ok(Message::Close(Some(CloseFrame {
                    code: CloseCode::Normal,
                    ..
                }))))
            ),
            "{message:?}"
        );
    }

    #[tokio::test]
    async fn given_a_websocket_ping_when_the_reader_runs_should_answer_with_a_pong() {
        const PING: &[u8] = b"keepalive";
        let (_link, mut server) = websocket_link().await;

        server
            .send(Message::Ping(Bytes::from_static(PING)))
            .await
            .unwrap();
        let answer = timeout(TEST_BUDGET, server.next()).await.unwrap();

        assert_eq!(
            answer.unwrap().unwrap(),
            Message::Pong(Bytes::from_static(PING))
        );
    }

    fn committing_frame(id: u64, session: u64) -> Frame {
        let mut frame = request(id, session);
        frame.header.reserved =
            iggy_binary_protocol::codes::POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        frame
    }

    #[tokio::test]
    async fn given_committing_poll_parked_on_unbound_turn_when_cancelled_should_not_write_frame() {
        let (link, mut peer) = tcp_link();
        let held_unbound = link.shared.unbound.lock().await;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let late: LateReply = Box::new(|_| panic!("unsent request must not invoke late"));
        let mut left = false;
        let result = {
            let send_fut = crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send(
                    committing_frame(1, UNBOUND_SESSION),
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                ),
            );
            tokio::pin!(send_fut);
            assert!(
                timeout(Duration::from_millis(20), &mut send_fut)
                    .await
                    .is_err(),
                "committing send must park while unbound turn is held"
            );
            cancel_tx.send_replace(true);
            timeout(TEST_BUDGET, &mut send_fut).await.unwrap()
        };
        drop(held_unbound);

        assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
        assert!(!left);
        assert!(triggered.load(Ordering::Acquire));
        assert!(
            timeout(Duration::from_millis(30), peer.read_request())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn given_committing_poll_parked_on_in_flight_permits_when_cancelled_should_not_write_frame()
     {
        let (link, mut peer) = tcp_link();
        let permits = link
            .shared
            .permits
            .acquire_many(u32::try_from(link.shared.permits.available_permits()).unwrap())
            .await
            .unwrap();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let late: LateReply = Box::new(|_| panic!("unsent request must not invoke late"));
        let mut left = false;
        let result = {
            let send_fut = crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send(
                    committing_frame(1, BOUND_SESSION),
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                ),
            );
            tokio::pin!(send_fut);
            assert!(
                timeout(Duration::from_millis(20), &mut send_fut)
                    .await
                    .is_err(),
                "committing send must park while in-flight permits are exhausted"
            );
            cancel_tx.send_replace(true);
            timeout(TEST_BUDGET, &mut send_fut).await.unwrap()
        };
        drop(permits);

        assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
        assert!(!left);
        assert!(triggered.load(Ordering::Acquire));
        assert!(
            timeout(Duration::from_millis(30), peer.read_request())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn given_committing_poll_parked_on_cancel_slot_when_cancelled_should_not_write_frame() {
        let (link, mut peer) = tcp_link();
        let mut held_slots = Vec::new();
        while let Ok(permit) = link.queue.clone().try_reserve_owned() {
            held_slots.push(permit);
        }
        assert!(!held_slots.is_empty());
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let late: LateReply = Box::new(|_| panic!("unsent request must not invoke late"));
        let mut left = false;
        let result = {
            let send_fut = crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send(
                    committing_frame(1, BOUND_SESSION),
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                ),
            );
            tokio::pin!(send_fut);
            assert!(
                timeout(Duration::from_millis(20), &mut send_fut)
                    .await
                    .is_err(),
                "committing send must park while queue is full at cancel-slot reservation"
            );
            cancel_tx.send_replace(true);
            timeout(TEST_BUDGET, &mut send_fut).await.unwrap()
        };
        drop(held_slots);

        assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
        assert!(!left);
        assert!(triggered.load(Ordering::Acquire));
        assert!(
            timeout(Duration::from_millis(30), peer.read_request())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn given_committing_poll_parked_on_write_permit_when_cancelled_should_not_write_frame() {
        let (link, mut peer) = tcp_link();
        let write_permits = link
            .shared
            .write_permits
            .acquire_many(u32::try_from(link.shared.write_permits.available_permits()).unwrap())
            .await
            .unwrap();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let late: LateReply = Box::new(|_| panic!("unsent request must not invoke late"));
        let mut left = false;
        let result = {
            let send_fut = crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send(
                    committing_frame(1, BOUND_SESSION),
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                ),
            );
            tokio::pin!(send_fut);
            assert!(
                timeout(Duration::from_millis(20), &mut send_fut)
                    .await
                    .is_err(),
                "committing send must park while write permits are exhausted"
            );
            cancel_tx.send_replace(true);
            timeout(TEST_BUDGET, &mut send_fut).await.unwrap()
        };
        drop(write_permits);

        assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
        assert!(!left);
        assert!(triggered.load(Ordering::Acquire));
        assert!(
            timeout(Duration::from_millis(30), peer.read_request())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn given_committing_poll_parked_on_frame_slot_when_cancelled_should_not_write_frame() {
        let (link, mut peer) = tcp_link();
        // Leave exactly one queue slot so reserve_cancel_slot succeeds and reserve_frame_slot parks.
        let mut held_slots = Vec::new();
        while link.queue.capacity() > 1
            && let Ok(permit) = link.queue.clone().try_reserve_owned()
        {
            held_slots.push(permit);
        }
        assert_eq!(link.queue.capacity(), 1);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let late: LateReply = Box::new(|_| panic!("unsent request must not invoke late"));
        let mut left = false;
        let result = {
            let send_fut = crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send(
                    committing_frame(1, BOUND_SESSION),
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                ),
            );
            tokio::pin!(send_fut);
            assert!(
                timeout(Duration::from_millis(20), &mut send_fut)
                    .await
                    .is_err(),
                "committing send must park while frame slot is unavailable"
            );
            cancel_tx.send_replace(true);
            timeout(TEST_BUDGET, &mut send_fut).await.unwrap()
        };
        drop(held_slots);

        assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
        assert!(!left);
        assert!(triggered.load(Ordering::Acquire));
        assert!(
            timeout(Duration::from_millis(30), peer.read_request())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn given_uncertain_committing_replay_with_skip_pre_dispatch_cancel_when_cancel_is_set_should_still_send()
     {
        let (link, mut peer) = tcp_link();
        let (_cancel_tx, cancel_rx) = watch::channel(true);
        let triggered = Arc::new(AtomicBool::new(false));
        let late: LateReply = Box::new(|_| panic!("caller receives the reply"));
        let mut left = false;
        let answer = async {
            let (header, _) = peer.read_request().await;
            assert_eq!(header.request, 1);
            peer.write(reply(1, b"replayed")).await;
        };
        let (result, ()) = tokio::join!(
            crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send(
                    committing_frame(1, BOUND_SESSION),
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Skip,
                ),
            ),
            answer
        );

        assert!(left);
        assert_eq!(result.unwrap().body[..], *b"replayed");
    }
}
