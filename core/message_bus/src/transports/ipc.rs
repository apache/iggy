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

//! Shared memory transport for a client on the host of the server.
//!
//! One [`IpcEndpoint`] exists for each shard. It owns the iceoryx2 node of
//! the shard, the listener of its wake service and the slot table. Each
//! connection is an [`IpcTransportConn`] with one slot. A client notifies
//! with its slot as the event id, and [`IpcEndpoint::pump`] wakes the
//! reader of that slot. A wake is only a hint: the reader takes chunks
//! until its port is empty.
//!
//! The byte stream of a connection is the sequence of chunk payloads. The
//! reader copies it into message buffers, and the writer copies the
//! fragments of each frame into chunks. The rules of the link itself
//! (credits, attach, close) live in [`iggy_ipc::link`].

use super::tcp::reader_loop;
use super::{ActorContext, TransportConn};
use crate::BusMessage;
use crate::lifecycle::{BusReceiver, FusedShutdown, Shutdown, ShutdownToken};
use async_channel::{Receiver, Sender, bounded};
use compio::BufResult;
use compio::buf::IoBufMut;
use compio::io::AsyncRead;
use compio::runtime::fd::PollFd;
use futures::FutureExt;
use iggy_ipc::chunk::{ChunkPacker, ChunkSpan};
use iggy_ipc::config::{ServerService, node};
use iggy_ipc::iceoryx2::identifiers::UniqueNodeId;
use iggy_ipc::iceoryx2::node::{Node, NodeCreationFailure};
use iggy_ipc::iceoryx2::prelude::Config;
use iggy_ipc::link::{
    self, IPC_CONNECT_TIMEOUT, LinkFault, LinkReceiver, LinkSender, LinkSetupError, Taken,
};
use iggy_ipc::name::ConnectionNames;
use iggy_ipc::reserve::{IPC_SHM_HEADROOM, PoolSegment, ReserveError, ensure_free_space};
use iggy_ipc::root::RootLock;
use iggy_ipc::stream::{ChunkSample, StreamLimits};
use iggy_ipc::wake::{IPC_MAX_CONNECTIONS_PER_SHARD, WakeError, WakeLimits, WakeListener};
use server_common::fs_utils::run_blocking;
use server_common::iobuf::Frozen;
use server_common::yield_to_reactor;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::time::Instant;
use thiserror::Error;
use tracing::{debug, error, warn};

/// The thread that reserves the pool of a new connection, under the 15
/// bytes of a thread name that Linux keeps.
const RESERVE_THREAD_NAME: &str = "iggy-ipc-pool";

/// Yield at the first chunk boundary after this many bytes, even if the
/// client returns credit faster than the shard fills the next chunk.
const WRITE_BUDGET: usize = 1024 * 1024;

/// Why the shared memory endpoint of a shard cannot start.
#[derive(Debug, Error)]
pub enum IpcEndpointError {
    /// `/dev/shm` has no room for the node and the wake service.
    #[error(
        "the shard cannot start its shared memory link. Free space in /dev/shm, or set \
         ipc.enabled = false: {0}"
    )]
    FreeSpace(ReserveError),
    /// iceoryx2 cannot create the node of the shard.
    #[error("cannot create the iceoryx2 node of the shard: {0}")]
    Node(NodeCreationFailure),
    /// The wake service of the shard or its listener cannot open.
    #[error(transparent)]
    Wake(#[from] WakeError),
    /// The runtime cannot poll the wake listener.
    #[error("cannot register the wake listener with the runtime: {0}")]
    Listener(io::Error),
    /// The shard started its endpoint before.
    #[error("the shard already has a shared memory endpoint")]
    AlreadyStarted,
}

/// Why a shard does not take a new shared memory connection.
#[derive(Debug, Error)]
pub enum IpcAcceptError {
    /// All [`IPC_MAX_CONNECTIONS_PER_SHARD`] slots of the shard are in use.
    #[error("the shard serves its maximum of {IPC_MAX_CONNECTIONS_PER_SHARD} connections")]
    Full,
    /// The wake pump of the shard stopped, so no reader learns of new chunks.
    #[error("the wake pump of the shard stopped")]
    PumpStopped,
    /// The services of the connection cannot open, or their memory cannot be reserved.
    #[error(transparent)]
    Setup(#[from] LinkSetupError),
    /// The thread that reserves the pool of the connection does not start
    /// or does not end.
    #[error("the thread that reserves the pool of the connection failed: {0}")]
    Worker(io::Error),
    /// The node of the client is dead, or the wake pump stopped, while the
    /// pool of the connection was reserved.
    #[error("the connection closed while its pool was reserved")]
    Closed,
}

/// State that the pump and one connection share.
struct Slot {
    /// Holds at most one wake, so a wake between an empty take and the
    /// wait of the reader is not lost.
    wake: Sender<()>,
    client_node: UniqueNodeId,
    /// Set when the node of the client is dead or the pump stopped.
    closed: Rc<Cell<bool>>,
}

/// The shared memory side of one shard.
pub struct IpcEndpoint {
    node: Node<ServerService>,
    down: StreamLimits,
    listener: PollFd<WakeListener<ServerService>>,
    slots: RefCell<Vec<Option<Slot>>>,
    pump_stopped: Cell<bool>,
    /// Last, so it ends after the node and every port of the endpoint.
    _root_lock: Option<RootLock>,
}

impl std::fmt::Debug for IpcEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcEndpoint")
            .field("node", self.node.id())
            .field("down", &self.down)
            .field("pump_stopped", &self.pump_stopped.get())
            .finish_non_exhaustive()
    }
}

impl IpcEndpoint {
    /// Creates the node of the shard and its wake service `wake_name`.
    /// `down` holds the limits that every connection of the shard gets.
    ///
    /// The endpoint holds a [`RootLock`] for its life. If the lock fails,
    /// it logs a warning and works on without it.
    ///
    /// # Errors
    ///
    /// Returns an error if `/dev/shm` has less than [`IPC_SHM_HEADROOM`]
    /// free, or if the node, the service or its listener fails.
    pub fn new(
        config: &Config,
        wake_name: &str,
        down: StreamLimits,
    ) -> Result<Rc<Self>, IpcEndpointError> {
        // iceoryx2 writes a new segment through its mapping, and a full tmpfs
        // answers that write with SIGBUS.
        ensure_free_space(IPC_SHM_HEADROOM).map_err(IpcEndpointError::FreeSpace)?;
        let node = node::<ServerService>(config).map_err(IpcEndpointError::Node)?;
        let root_lock = RootLock::new(config)
            .inspect_err(|error| warn!("{error}"))
            .ok();
        let wake = WakeLimits::SHARD.create(&node, wake_name)?;
        let listener =
            PollFd::new(WakeListener::new(&wake)?).map_err(IpcEndpointError::Listener)?;
        Ok(Rc::new(Self {
            node,
            down,
            listener,
            slots: RefCell::new((0..IPC_MAX_CONNECTIONS_PER_SHARD).map(|_| None).collect()),
            pump_stopped: Cell::new(false),
            _root_lock: root_lock,
        }))
    }

    /// The node that a client watches to find a server that stopped.
    #[must_use]
    pub fn node_id(&self) -> UniqueNodeId {
        *self.node.id()
    }

    /// The limits of the stream from the server to each client of the shard.
    #[must_use]
    pub const fn limits(&self) -> StreamLimits {
        self.down
    }

    pub(crate) const fn node(&self) -> &Node<ServerService> {
        &self.node
    }

    /// Creates the services of the connection `nonce` and gives it a slot.
    /// The client must hold the listener of its wake service already. The
    /// connection is ready after [`IpcPendingConn::reserve`].
    ///
    /// # Errors
    ///
    /// Returns an error if the shard has no free slot, or if the setup of
    /// the link fails. Nothing of the connection exists then.
    pub fn accept(
        self: &Rc<Self>,
        nonce: u128,
        client_node: UniqueNodeId,
    ) -> Result<(usize, IpcPendingConn), IpcAcceptError> {
        if self.pump_stopped.get() {
            return Err(IpcAcceptError::PumpStopped);
        }
        let mut slots = self.slots.borrow_mut();
        let index = slots
            .iter()
            .position(Option::is_none)
            .ok_or(IpcAcceptError::Full)?;
        let (sender, receiver, pool) =
            link::serve(&self.node, &ConnectionNames::new(nonce), self.down)?;
        let (wake, inbound) = bounded(1);
        let closed = Rc::new(Cell::new(false));
        slots[index] = Some(Slot {
            wake,
            client_node,
            closed: Rc::clone(&closed),
        });
        let pending = IpcPendingConn {
            sender,
            receiver,
            pool,
            inbound,
            closed,
            chunk: self.down.chunk(),
            slot: SlotGuard {
                endpoint: Rc::clone(self),
                index,
            },
        };
        Ok((index, pending))
    }

    /// Waits for wakes of the clients and passes each one to its slot.
    /// Run it as one task of the shard. It ends at `shutdown`.
    ///
    /// If the listener fails, it closes every connection of the shard,
    /// because no reader can learn of new chunks after that.
    #[expect(
        clippy::future_not_send,
        reason = "compio runs each shard on one thread, so its futures never move"
    )]
    pub async fn pump(&self, shutdown: ShutdownToken) {
        loop {
            let ready = futures::select! {
                () = shutdown.wait().fuse() => return,
                ready = self.listener.read_ready().fuse() => ready,
            };
            let drained = ready.map_err(|error| error.to_string()).and_then(|()| {
                let slots = self.slots.borrow();
                self.listener
                    .drain(|index| {
                        if let Some(Some(slot)) = slots.get(index) {
                            // A full channel already holds a wake.
                            let _: Option<()> = slot.wake.try_send(()).ok();
                        }
                    })
                    .map_err(|error| error.to_string())
            });
            if let Err(error) = drained {
                error!(%error, "ipc wake pump stopped, closing the connections of the shard");
                self.pump_stopped.set(true);
                self.close_where(|_| true);
                return;
            }
        }
    }

    /// Closes every connection of a client node that is dead.
    pub fn node_dead(&self, client_node: UniqueNodeId) {
        self.close_where(|slot| slot.client_node == client_node);
    }

    fn close_where(&self, matches: impl Fn(&Slot) -> bool) {
        for slot in self.slots.borrow().iter().flatten() {
            if matches(slot) {
                slot.closed.set(true);
                let _: Option<()> = slot.wake.try_send(()).ok();
            }
        }
    }
}

/// Gives the slot back when the connection ends.
struct SlotGuard {
    endpoint: Rc<IpcEndpoint>,
    index: usize,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        // A late notify of the old client can wake the next connection in
        // this slot. That reader then finds an empty port and waits again.
        self.endpoint.slots.borrow_mut()[self.index] = None;
    }
}

/// A connection whose pool is not reserved yet, from
/// [`IpcEndpoint::accept`]. It holds its slot, so a wake and a dead node
/// reach it already.
pub struct IpcPendingConn {
    sender: LinkSender<ServerService>,
    receiver: LinkReceiver<ServerService>,
    pool: PoolSegment,
    inbound: Receiver<()>,
    closed: Rc<Cell<bool>>,
    chunk: NonZeroUsize,
    slot: SlotGuard,
}

impl IpcPendingConn {
    /// Reserves the pool on a thread of its own, and then gives the
    /// connection. The writer of the connection fills the pool, and a write
    /// into a page that is not reserved meets a full `/dev/shm` with
    /// `SIGBUS`.
    ///
    /// # Errors
    ///
    /// Returns an error if the reserve or its thread fails, or if the
    /// connection closed meanwhile. Nothing of the connection exists then.
    #[expect(
        clippy::future_not_send,
        reason = "compio runs each shard on one thread, so its futures never move"
    )]
    pub async fn reserve(self) -> Result<IpcTransportConn, IpcAcceptError> {
        let Self {
            sender,
            receiver,
            pool,
            inbound,
            closed,
            chunk,
            slot,
        } = self;
        let _: u64 = run_blocking(RESERVE_THREAD_NAME, move || Ok(pool.reserve()))
            .await
            .map_err(IpcAcceptError::Worker)?
            .map_err(LinkSetupError::Reserve)?;
        if closed.get() {
            return Err(IpcAcceptError::Closed);
        }
        Ok(IpcTransportConn {
            sender,
            receiver,
            inbound,
            closed,
            chunk,
            attach_deadline: Instant::now() + IPC_CONNECT_TIMEOUT,
            slot,
        })
    }
}

/// One shared memory connection, from [`IpcPendingConn::reserve`].
pub struct IpcTransportConn {
    sender: LinkSender<ServerService>,
    receiver: LinkReceiver<ServerService>,
    inbound: Receiver<()>,
    closed: Rc<Cell<bool>>,
    chunk: NonZeroUsize,
    attach_deadline: Instant,
    slot: SlotGuard,
}

impl std::fmt::Debug for IpcTransportConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcTransportConn")
            .field("slot", &self.slot.index)
            .field("chunk", &self.chunk)
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}

impl TransportConn for IpcTransportConn {
    #[expect(
        clippy::future_not_send,
        reason = "compio runs each shard on one thread, so its futures never move"
    )]
    async fn run(self, ctx: ActorContext) {
        let Self {
            sender,
            receiver,
            inbound,
            closed,
            chunk,
            attach_deadline,
            slot,
        } = self;
        let ActorContext {
            in_tx,
            rx,
            shutdown,
            conn_shutdown,
            max_batch,
            max_message_size,
            label,
            peer,
        } = ctx;
        // Holds one signal, like the wake of a slot.
        let (writable, credit) = bounded(1);

        let reader = ChunkReader {
            receiver,
            current: None,
            inbound,
            writable,
            closed,
            shutdown: shutdown.clone(),
            attach_deadline: Some(attach_deadline),
        };
        let reader_handle = compio::runtime::spawn(reader_loop(
            reader,
            in_tx,
            max_message_size,
            None,
            "ipc",
            label,
            peer.clone(),
        ));
        let writer_handle = compio::runtime::spawn(writer_loop(
            sender,
            rx,
            credit,
            shutdown,
            conn_shutdown,
            max_batch,
            chunk,
            label,
            peer,
        ));
        let _: Option<_> = reader_handle.await.ok();
        let _: Option<_> = writer_handle.await.ok();
        // After both tasks: the ports of the connection are gone.
        drop(slot);
    }
}

/// The inbound chunks of a connection as a byte stream.
struct ChunkReader {
    receiver: LinkReceiver<ServerService>,
    /// The chunk in use and the count of its bytes that were read.
    current: Option<(ChunkSample<ServerService>, usize)>,
    inbound: Receiver<()>,
    /// Tells the writer that it can have new credit or a report to send.
    writable: Sender<()>,
    closed: Rc<Cell<bool>>,
    shutdown: FusedShutdown,
    /// `Some` until the client joined. A client that does not join by
    /// then is gone, and nothing else removes its connection.
    attach_deadline: Option<Instant>,
}

impl ChunkReader {
    /// Waits for the next wake. Returns false if the connection must end.
    #[expect(
        clippy::future_not_send,
        reason = "compio runs each shard on one thread, so its futures never move"
    )]
    async fn wait(&self) -> bool {
        let woken = async {
            futures::select! {
                woken = self.inbound.recv().fuse() => woken.is_ok(),
                () = self.shutdown.wait().fuse() => false,
            }
        };
        match self.attach_deadline {
            // After the deadline, one more take decides.
            Some(deadline) => compio::time::timeout_at(deadline, woken)
                .await
                .unwrap_or(true),
            None => woken.await,
        }
    }
}

impl AsyncRead for ChunkReader {
    /// An end of the connection is `Ok(0)`, like the end of a socket.
    #[expect(
        clippy::future_not_send,
        reason = "compio runs each shard on one thread, so its futures never move"
    )]
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        loop {
            if let Some((sample, position)) = self.current.as_mut() {
                let payload = sample.payload();
                let mut rest = &payload[*position..];
                let BufResult(result, buf) = rest.read(buf).await;
                *position = payload.len() - rest.len();
                if *position == payload.len() {
                    self.current = None;
                }
                return BufResult(result, buf);
            }
            if self.closed.get() {
                return BufResult(Ok(0), buf);
            }
            match self.receiver.take() {
                Ok(Taken::Chunk(sample)) => {
                    self.current = Some((sample, 0));
                    let _: Option<()> = self.writable.try_send(()).ok();
                }
                Ok(Taken::Empty) => {
                    if self.receiver.peer_seen() {
                        self.attach_deadline = None;
                    } else if self
                        .attach_deadline
                        .is_some_and(|deadline| Instant::now() >= deadline)
                    {
                        debug!("ipc reader: the client did not join in time");
                        return BufResult(Ok(0), buf);
                    }
                    // A report gives credit and is not a chunk.
                    let _: Option<()> = self.writable.try_send(()).ok();
                    if !self.wait().await {
                        return BufResult(Ok(0), buf);
                    }
                }
                Ok(Taken::Closed) => return BufResult(Ok(0), buf),
                Err(fault) => return BufResult(Err(io::Error::other(fault)), buf),
            }
        }
    }
}

/// Drains [`ActorContext::rx`] into chunks while the client has credit.
///
/// On exit the scopeguard triggers the shutdown of the connection, which
/// ends the wait of the reader. The drop of `sender` then tells the client
/// that the connection closed.
#[expect(
    clippy::future_not_send,
    reason = "compio runs each shard on one thread, so its futures never move"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "the loop owns each part of the connection that it gets"
)]
async fn writer_loop(
    sender: LinkSender<ServerService>,
    rx: BusReceiver,
    credit: Receiver<()>,
    shutdown: FusedShutdown,
    conn_shutdown: Shutdown,
    max_batch: usize,
    chunk: NonZeroUsize,
    label: &'static str,
    peer: String,
) {
    let _wake_reader = scopeguard::guard(conn_shutdown, |s| s.trigger());
    let mut packer = ChunkPacker::new(chunk);
    let mut cursor = FragmentCursor::default();
    let mut queue: VecDeque<(NonZeroUsize, BusMessage)> = VecDeque::with_capacity(max_batch);
    let mut shutdown_fut = pin!(shutdown.wait().fuse());
    let mut budget = WRITE_BUDGET;

    while !shutdown.is_triggered() {
        while queue.len() < max_batch {
            match rx.try_recv() {
                Ok(frame) => push_frame(&mut queue, frame),
                Err(_) => break,
            }
        }
        match write_pass(&sender, &mut packer, &mut cursor, &mut queue, budget) {
            Ok(0) => budget = WRITE_BUDGET,
            Ok(sent) => {
                if sent >= budget {
                    yield_to_reactor().await;
                    budget = WRITE_BUDGET;
                } else {
                    budget -= sent;
                }
                continue;
            }
            Err(fault) => {
                error!(%label, %peer, error = %fault, "ipc writer: send failed, closing");
                return;
            }
        }

        let next_frame = async {
            if queue.len() < max_batch {
                rx.recv().await
            } else {
                future::pending().await
            }
        };
        futures::select! {
            () = shutdown_fut.as_mut() => {
                debug!(%label, %peer, "ipc writer: shutdown observed");
                return;
            }
            signal = credit.recv().fuse() => {
                if signal.is_err() {
                    debug!(%label, %peer, "ipc writer: reader ended");
                    return;
                }
            }
            frame = next_frame.fuse() => {
                let Ok(frame) = frame else {
                    debug!(%label, %peer, "ipc writer: channel closed");
                    return;
                };
                push_frame(&mut queue, frame);
            }
        }
    }
}

/// A frame with no bytes adds nothing to the stream, so it is written
/// the moment it is taken.
fn push_frame(queue: &mut VecDeque<(NonZeroUsize, BusMessage)>, mut frame: BusMessage) {
    match NonZeroUsize::new(frame.total_len()) {
        Some(len) => queue.push_back((len, frame)),
        None => {
            if let Some(receipt) = frame.take_write_receipt() {
                receipt.complete();
            }
        }
    }
}

/// The first fragment of the oldest queued frame that holds unsent bytes.
///
/// A poll reply can hold thousands of fragments and go out over hundreds
/// of chunks. A walk from its first fragment for each chunk costs time that
/// grows with the product of both counts.
#[derive(Debug, Default)]
struct FragmentCursor {
    index: usize,
    /// Bytes of the fragments before `index`.
    skipped: usize,
}

impl FragmentCursor {
    /// Moves past each fragment of `oldest` that ends inside its first
    /// `sent` bytes.
    fn advance(&mut self, oldest: &BusMessage, sent: usize) {
        let fragments = oldest.fragments().get(self.index..).unwrap_or_default();
        for fragment in fragments {
            if self.skipped + fragment.len() > sent {
                break;
            }
            self.skipped += fragment.len();
            self.index += 1;
        }
    }
}

/// Returns the payload bytes sent. A chunk larger than the budget goes
/// out whole so the configured chunk size still controls packing.
fn write_pass(
    sender: &LinkSender<ServerService>,
    packer: &mut ChunkPacker,
    cursor: &mut FragmentCursor,
    queue: &mut VecDeque<(NonZeroUsize, BusMessage)>,
    budget: usize,
) -> Result<usize, LinkFault> {
    let mut sent = 0;
    while sent < budget && sender.may_send() {
        let Some(span) = packer.next_span(queue.iter().map(|(len, _)| *len)) else {
            break;
        };
        let mut frames = queue.iter().map(|(_, frame)| frame.fragments());
        let oldest = frames
            .next()
            .and_then(|fragments| fragments.get(cursor.index..))
            .unwrap_or_default();
        let bytes = oldest.iter().chain(frames.flatten()).map(Frozen::as_slice);
        let unsent = ChunkSpan {
            offset: span.offset - cursor.skipped,
            ..span
        };
        sender.send(span.len, unsent.segments(bytes))?;
        match queue.front() {
            Some((_, front)) if span.frames == 0 => cursor.advance(front, span.offset + span.len),
            _ => *cursor = FragmentCursor::default(),
        }
        for (_, mut frame) in queue.drain(..span.frames) {
            if let Some(receipt) = frame.take_write_receipt() {
                receipt.complete();
            }
        }
        sent += span.len;
    }
    if sent > 0 || sender.report_if_due()? {
        sender.notify()?;
    }
    Ok(sent)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::framing;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use iggy_ipc::config::ClientService;
    use iggy_ipc::iceoryx2::prelude::{FileName, Path as IceoryxPath, SemanticString};
    use iggy_ipc::nodes::remove_prefix_files;
    use nix::errno::Errno;
    use nix::fcntl::{Flock, FlockArg, OFlag, open};
    use nix::sys::stat::Mode;
    use server_common::{MESSAGE_ALIGN, Message, ResponseBacking, ResponseFragments};
    use std::path::Path;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;
    use tempfile::TempDir;

    pub const DOWN: StreamLimits = match StreamLimits::new(4096, 4, 2) {
        Ok(limits) => limits,
        Err(_) => panic!("the test limits are valid"),
    };
    pub const WAKE_NAME: &str = "bus/wake";
    pub const STEP: Duration = Duration::from_millis(1);
    pub const LIMIT: Duration = Duration::from_secs(10);
    /// More chunks than one window, so the frame needs credit reports.
    const LARGE_FRAME: usize = 10 * DOWN.chunk().get() + 123;

    static NEXT_PREFIX: AtomicU32 = AtomicU32::new(0);

    /// An iceoryx2 prefix of one test. The drop removes its files.
    pub struct Prefix {
        pub config: Config,
        prefix: String,
    }

    impl Prefix {
        pub fn new() -> Self {
            let prefix = format!(
                "iggyt_{}_bus_{}_",
                std::process::id(),
                NEXT_PREFIX.fetch_add(1, Ordering::Relaxed)
            );
            let mut config = iggy_ipc::config::server_config();
            config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
            Self { config, prefix }
        }
    }

    impl Drop for Prefix {
        fn drop(&mut self) {
            let _: Option<()> = remove_prefix_files(&self.prefix).ok();
        }
    }

    /// One shard with its pump, under a prefix of its own.
    struct Shard {
        endpoint: Rc<IpcEndpoint>,
        stop_pump: Shutdown,
        prefix: Prefix,
    }

    impl Shard {
        fn new() -> Self {
            let prefix = Prefix::new();
            let endpoint = IpcEndpoint::new(&prefix.config, WAKE_NAME, DOWN).unwrap();
            let (stop_pump, token) = Shutdown::new();
            let pump = Rc::clone(&endpoint);
            compio::runtime::spawn(async move { pump.pump(token).await }).detach();
            Self {
                endpoint,
                stop_pump,
                prefix,
            }
        }

        /// A connection with its client side and the channels of the bus.
        #[expect(
            clippy::future_not_send,
            reason = "the compio test runtime runs on one thread, so its futures never move"
        )]
        async fn connect(&self, nonce: u128) -> (Client, Driven) {
            let dialer = Dialer::new(&self.prefix.config, nonce);
            let (slot, pending) = self.endpoint.accept(nonce, dialer.node_id()).unwrap();
            let conn = pending.reserve().await.unwrap();
            let client = dialer.join(WAKE_NAME, slot).unwrap();
            (client, drive(conn))
        }
    }

    impl Drop for Shard {
        fn drop(&mut self) {
            self.stop_pump.trigger();
        }
    }

    /// A client before the server accepted it: its node and its wake.
    pub struct Dialer {
        pub node: Node<ClientService>,
        listener: WakeListener<ClientService>,
        names: ConnectionNames,
    }

    impl Dialer {
        pub fn new(config: &Config, nonce: u128) -> Self {
            let node = node::<ClientService>(config).unwrap();
            let names = ConnectionNames::new(nonce);
            let wake = WakeLimits::CLIENT.create(&node, &names.wake()).unwrap();
            let listener = WakeListener::new(&wake).unwrap();
            Self {
                node,
                listener,
                names,
            }
        }

        pub fn node_id(&self) -> UniqueNodeId {
            *self.node.id()
        }

        pub fn join(self, shard_wake: &str, slot: usize) -> Result<Client, LinkSetupError> {
            let (tx, rx) = link::join(&self.node, &self.names, DOWN, shard_wake, slot)?;
            Ok(Client {
                tx: Some(tx),
                rx,
                inbound: Vec::new(),
                _listener: self.listener,
                node: self.node,
            })
        }
    }

    /// The bus side of one connection.
    struct Driven {
        out_tx: Sender<BusMessage>,
        in_rx: Receiver<Message<GenericHeader>>,
        shutdown: Shutdown,
        handle: compio::runtime::JoinHandle<()>,
    }

    fn drive(conn: IpcTransportConn) -> Driven {
        let (out_tx, out_rx) = bounded::<BusMessage>(16);
        let (in_tx, in_rx) = bounded::<Message<GenericHeader>>(16);
        let (shutdown, token) = Shutdown::new();
        let ctx = ActorContext {
            in_tx,
            rx: out_rx,
            shutdown: FusedShutdown::single(token),
            conn_shutdown: shutdown.clone(),
            max_batch: 16,
            max_message_size: framing::MAX_MESSAGE_SIZE,
            label: "test",
            peer: "test".to_owned(),
        };
        let handle = compio::runtime::spawn(async move { conn.run(ctx).await });
        Driven {
            out_tx,
            in_rx,
            shutdown,
            handle,
        }
    }

    /// The client side, as the SDK builds it from the same link halves.
    pub struct Client {
        tx: Option<LinkSender<ClientService>>,
        rx: LinkReceiver<ClientService>,
        /// Stream bytes that arrived while the client waited for credit.
        inbound: Vec<u8>,
        _listener: WakeListener<ClientService>,
        node: Node<ClientService>,
    }

    impl Client {
        pub fn node_id(&self) -> UniqueNodeId {
            *self.node.id()
        }

        fn tx(&self) -> &LinkSender<ClientService> {
            self.tx.as_ref().unwrap()
        }

        /// Takes what the port holds. Returns false after a close.
        fn take_all(&mut self) -> bool {
            loop {
                match self.rx.take().unwrap() {
                    Taken::Chunk(sample) => self.inbound.extend_from_slice(sample.payload()),
                    Taken::Empty => break,
                    Taken::Closed => return false,
                }
            }
            if self.tx().report_if_due().unwrap() {
                self.tx().notify().unwrap();
            }
            true
        }

        #[expect(
            clippy::future_not_send,
            reason = "the compio test runtime runs on one thread, so its futures never move"
        )]
        pub async fn send(&mut self, frame: &[u8]) {
            let mut packer = ChunkPacker::new(DOWN.chunk());
            let len = NonZeroUsize::new(frame.len()).unwrap();
            let deadline = Instant::now() + LIMIT;
            loop {
                while !self.tx().may_send() {
                    assert!(Instant::now() < deadline, "no credit from the server");
                    assert!(self.take_all());
                    compio::time::sleep(STEP).await;
                }
                let span = packer.next_span([len]).unwrap();
                self.tx().send(span.len, span.segments([frame])).unwrap();
                self.tx().notify().unwrap();
                if span.frames == 1 {
                    return;
                }
            }
        }

        #[expect(
            clippy::future_not_send,
            reason = "the compio test runtime runs on one thread, so its futures never move"
        )]
        async fn receive(&mut self, len: usize) -> Vec<u8> {
            let deadline = Instant::now() + LIMIT;
            while self.inbound.len() < len {
                assert!(Instant::now() < deadline, "no frame from the server");
                assert!(self.take_all());
                compio::time::sleep(STEP).await;
            }
            self.inbound.drain(..len).collect()
        }

        #[expect(
            clippy::future_not_send,
            reason = "the compio test runtime runs on one thread, so its futures never move"
        )]
        pub async fn wait_for_close(&mut self) {
            let deadline = Instant::now() + LIMIT;
            while self.take_all() {
                assert!(Instant::now() < deadline, "the server did not close");
                compio::time::sleep(STEP).await;
            }
        }
    }

    /// A frame of `size` bytes whose body is a counter, so a lost or
    /// reordered chunk changes the bytes.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "test frames stay far below 4 GiB, and the byte pattern wraps on purpose"
    )]
    pub fn frame(command: Command, size: usize) -> Frozen<MESSAGE_ALIGN> {
        let mut message = Message::<GenericHeader>::new(size).transmute_header(
            |_, header: &mut GenericHeader| {
                header.command = command;
                header.size = size as u32;
            },
        );
        for (index, byte) in message.as_mut_slice()[HEADER_SIZE..].iter_mut().enumerate() {
            *byte = index as u8;
        }
        message.into_frozen()
    }

    #[expect(
        clippy::future_not_send,
        reason = "the compio test runtime runs on one thread, so its futures never move"
    )]
    async fn next_inbound(driven: &Driven) -> Message<GenericHeader> {
        compio::time::timeout(LIMIT, driven.in_rx.recv())
            .await
            .expect("a frame inside the limit")
            .expect("an open queue")
    }

    #[expect(
        clippy::future_not_send,
        reason = "the compio test runtime runs on one thread, so its futures never move"
    )]
    async fn inbound_closes(driven: &Driven, limit: Duration) -> bool {
        matches!(
            compio::time::timeout(limit, driven.in_rx.recv()).await,
            Ok(Err(_))
        )
    }

    /// Whether the aging of systemd-tmpfiles can go below `root` now. It
    /// opens each directory anew and takes an exclusive flock that does not
    /// wait, before it removes anything below it.
    fn tmpfiles_can_clean(root: &Path) -> bool {
        let directory = open(
            root,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .unwrap();
        match Flock::lock(directory, FlockArg::LockExclusiveNonblock) {
            Ok(_) => true,
            Err((_, Errno::EWOULDBLOCK)) => false,
            Err((_, errno)) => panic!("cannot probe {}: {errno}", root.display()),
        }
    }

    #[compio::test]
    async fn request_reaches_the_bus_and_its_reply_returns() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;
        let request = frame(Command::Request, HEADER_SIZE);
        let reply = frame(Command::Reply, HEADER_SIZE + 100);

        client.send(&request).await;
        let inbound = next_inbound(&driven).await;
        assert_eq!(inbound.header().command, Command::Request);
        driven.out_tx.send(reply.clone().into()).await.unwrap();

        assert_eq!(client.receive(reply.len()).await, reply.as_slice());
    }

    #[compio::test]
    async fn frames_larger_than_a_window_cross_whole_in_both_directions() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;
        let request = frame(Command::Request, LARGE_FRAME);
        let reply = frame(Command::Reply, LARGE_FRAME);

        client.send(&request).await;
        let inbound = next_inbound(&driven).await;
        assert_eq!(inbound.as_slice(), request.as_slice());

        driven.out_tx.send(reply.clone().into()).await.unwrap();
        assert_eq!(client.receive(reply.len()).await, reply.as_slice());
    }

    #[compio::test]
    async fn given_credit_for_a_whole_reply_when_the_budget_runs_out_should_resume_at_the_next_chunk()
     {
        let shard = Shard::new();
        let dialer = Dialer::new(&shard.prefix.config, 1);
        let (slot, pending) = shard.endpoint.accept(1, dialer.node_id()).unwrap();
        let conn = pending.reserve().await.unwrap();
        let mut client = dialer.join(WAKE_NAME, slot).unwrap();
        let chunk = DOWN.chunk();
        let reply = frame(Command::Reply, chunk.get() + HEADER_SIZE);
        let mut queue = VecDeque::new();
        push_frame(&mut queue, reply.clone().into());
        let mut packer = ChunkPacker::new(chunk);
        let mut cursor = FragmentCursor::default();
        let mut pass = || {
            write_pass(
                &conn.sender,
                &mut packer,
                &mut cursor,
                &mut queue,
                chunk.get(),
            )
            .unwrap()
        };

        assert_eq!(pass(), chunk.get());
        assert!(conn.sender.may_send());
        assert_eq!(
            client.receive(chunk.get()).await,
            &reply.as_slice()[..chunk.get()]
        );
        assert_eq!(pass(), HEADER_SIZE);
        assert_eq!(
            client.receive(HEADER_SIZE).await,
            &reply.as_slice()[chunk.get()..]
        );
    }

    /// A poll reply of small batches has many fragments. The edges of the
    /// fragments and of the chunks do not meet, and a frame follows it.
    #[compio::test]
    async fn fragmented_frame_larger_than_a_window_crosses_whole() {
        const FRAGMENT: usize = 7;
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;
        let whole = frame(Command::Reply, LARGE_FRAME);
        let mut fragments = ResponseFragments::new();
        fragments.push(whole.slice(..HEADER_SIZE));
        fragments.extend(
            (HEADER_SIZE..whole.len())
                .step_by(FRAGMENT)
                .map(|start| whole.slice(start..(start + FRAGMENT).min(whole.len()))),
        );
        let fragmented = Message::<GenericHeader, ResponseBacking>::try_from(fragments)
            .unwrap()
            .into_inner();
        let next = frame(Command::Ping, HEADER_SIZE + 100);

        driven.out_tx.send(fragmented).await.unwrap();
        driven.out_tx.send(next.clone().into()).await.unwrap();

        assert_eq!(client.receive(whole.len()).await, whole.as_slice());
        assert_eq!(client.receive(next.len()).await, next.as_slice());
    }

    #[compio::test]
    async fn small_frames_share_chunks_and_keep_their_order() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;
        let commands = [Command::Ping, Command::Prepare, Command::Request];

        for command in commands {
            let reply = frame(command, HEADER_SIZE);
            driven.out_tx.send(reply.into()).await.unwrap();
        }
        for command in commands {
            client.send(&frame(command, HEADER_SIZE)).await;
        }

        for command in commands {
            assert_eq!(next_inbound(&driven).await.header().command, command);
            let reply = frame(command, HEADER_SIZE);
            assert_eq!(client.receive(reply.len()).await, reply.as_slice());
        }
    }

    #[compio::test]
    async fn write_receipt_completes_after_the_frame_left() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;
        let reply = frame(Command::Reply, LARGE_FRAME);
        let mut message: BusMessage = reply.clone().into();
        let written = message.track_write();

        driven.out_tx.send(message).await.unwrap();
        // The frame needs more than one window, so it cannot leave whole
        // before the client takes a chunk.
        compio::time::sleep(STEP * 20).await;
        let mut written = Box::pin(written);
        assert!(futures::poll!(written.as_mut()).is_pending());

        assert_eq!(client.receive(reply.len()).await, reply.as_slice());
        compio::time::timeout(LIMIT, written)
            .await
            .unwrap()
            .unwrap();
    }

    #[compio::test]
    async fn client_close_ends_the_reader_after_its_last_frame() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;
        client.send(&frame(Command::Ping, HEADER_SIZE)).await;
        assert_eq!(next_inbound(&driven).await.header().command, Command::Ping);

        // With credit left, the send does not wait before the close.
        client.send(&frame(Command::Request, HEADER_SIZE)).await;
        client.tx = None;

        assert_eq!(
            next_inbound(&driven).await.header().command,
            Command::Request
        );
        assert!(inbound_closes(&driven, LIMIT).await);
    }

    /// The limit of the attach rule: the server reader did not take once
    /// while the client lived, so the frame is lost. The deadline for a
    /// client that never joined then removes the connection.
    #[compio::test]
    async fn client_that_leaves_before_the_first_take_loses_its_frame() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;

        client.send(&frame(Command::Request, HEADER_SIZE)).await;
        client.tx = None;

        assert!(inbound_closes(&driven, IPC_CONNECT_TIMEOUT * 2).await);
    }

    #[compio::test]
    async fn shutdown_closes_the_link_and_frees_the_slot() {
        let shard = Shard::new();
        let (mut client, driven) = shard.connect(1).await;

        driven.shutdown.trigger();
        compio::time::timeout(LIMIT, driven.handle)
            .await
            .unwrap()
            .unwrap();

        client.wait_for_close().await;
        let (again, _driven) = shard.connect(2).await;
        drop(again);
        assert!(shard.endpoint.slots.borrow()[0].is_some());
        assert!(shard.endpoint.slots.borrow()[1].is_none());
    }

    #[compio::test]
    async fn dead_client_node_closes_only_its_connections() {
        let shard = Shard::new();
        let (dead, dead_driven) = shard.connect(1).await;
        let (mut alive, alive_driven) = shard.connect(2).await;

        shard.endpoint.node_dead(*dead.node.id());

        assert!(inbound_closes(&dead_driven, LIMIT).await);
        alive.send(&frame(Command::Request, HEADER_SIZE)).await;
        assert_eq!(
            next_inbound(&alive_driven).await.header().command,
            Command::Request
        );
    }

    #[compio::test]
    async fn client_that_never_joins_is_removed_after_the_deadline() {
        let shard = Shard::new();
        let node = node::<ClientService>(&shard.prefix.config).unwrap();
        let names = ConnectionNames::new(1);
        let wake = WakeLimits::CLIENT.create(&node, &names.wake()).unwrap();
        let _listener = WakeListener::new(&wake).unwrap();
        let (_slot, pending) = shard.endpoint.accept(1, *node.id()).unwrap();
        let driven = drive(pending.reserve().await.unwrap());

        assert!(!inbound_closes(&driven, IPC_CONNECT_TIMEOUT / 2).await);
        assert!(inbound_closes(&driven, IPC_CONNECT_TIMEOUT).await);
    }

    #[compio::test]
    async fn accept_fails_without_the_wake_service_of_the_client() {
        let shard = Shard::new();
        let node = node::<ClientService>(&shard.prefix.config).unwrap();

        assert!(matches!(
            shard.endpoint.accept(1, *node.id()),
            Err(IpcAcceptError::Setup(LinkSetupError::Wake(_)))
        ));
        assert!(shard.endpoint.slots.borrow().iter().all(Option::is_none));
    }

    #[compio::test]
    async fn endpoint_keeps_tmpfiles_out_of_its_iceoryx2_root_until_its_drop() {
        let prefix = Prefix::new();
        // The node creates the root, so a lock taken before the node fails.
        let parent = TempDir::new().unwrap();
        let root = parent.path().join("root");
        let mut config = prefix.config.clone();
        let root_path = IceoryxPath::new(format!("{}/", root.display()).as_bytes()).unwrap();
        config.global.set_root_path(&root_path);

        let endpoint = IpcEndpoint::new(&config, WAKE_NAME, DOWN).unwrap();

        assert!(!tmpfiles_can_clean(&root));
        drop(endpoint);
        assert!(tmpfiles_can_clean(&root));
    }
}
