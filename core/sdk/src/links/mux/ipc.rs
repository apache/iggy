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

//! The writer task and the reader task of a link over shared memory, and
//! the handle that closes such a link from outside.
//!
//! The byte stream of the link is the sequence of chunk payloads. The writer
//! copies each frame into chunks, and the reader gives each chunk to the mux
//! as one message. The rules of the link itself (credits, attach, close) live
//! in [`iggy_ipc::link`]. No call of that module waits once both sides
//! joined, so both tasks call it on the runtime threads.

use super::{MuxLink, MuxShared, QueuedFrame, Spanning};
use crate::links::Frame;
use bytes::{Buf, Bytes};
use futures_util::FutureExt;
use iggy_binary_protocol::consensus::HEADER_SIZE;
use iggy_common::IggyError;
use iggy_ipc::chunk::ChunkPacker;
use iggy_ipc::config::ClientService;
use iggy_ipc::link::{LinkFault, LinkReceiver, LinkSender, Taken};
use iggy_ipc::stream::ChunkSample;
use iggy_ipc::wake::WakeListener;
use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::sync::{Notify, mpsc};
use tokio::task::coop::consume_budget;
use tracing::{debug, error};

/// The wake listener of a link, as a descriptor that the runtime watches.
pub(super) type Wake = AsyncFd<WakeListener<ClientService>>;

/// Every frame starts with a header, so no frame is empty.
const HEADER_LEN: NonZeroUsize = NonZeroUsize::new(HEADER_SIZE).unwrap();

/// Closes a link without keeping it alive. A server that stops without a
/// close sends nothing over shared memory, so something outside the link
/// must close it.
#[derive(Debug)]
pub struct CloseHandle(Weak<MuxShared>);

impl CloseHandle {
    /// True while the link exists and did not close.
    pub(crate) fn is_open(&self) -> bool {
        self.0.upgrade().is_some_and(|shared| shared.is_open())
    }

    /// Closes the link as [`MuxLink::close`] does.
    pub(crate) fn close(&self) {
        if let Some(shared) = self.0.upgrade() {
            shared.close(&IggyError::Disconnected);
        }
    }
}

impl MuxLink {
    pub(crate) fn close_handle(&self) -> CloseHandle {
        CloseHandle(Arc::downgrade(&self.shared))
    }
}

/// Registers the descriptor of `listener` with the runtime of the caller.
#[expect(
    unsafe_code,
    reason = "the listener owns its descriptor and keeps it open while the `AsyncFd` owns the \
              listener"
)]
pub(super) fn register_wake(listener: WakeListener<ClientService>) -> io::Result<Wake> {
    // SAFETY: the listener owns its descriptor and keeps it open while the
    // `AsyncFd` owns the listener.
    Ok(unsafe { AsyncFd::register_with_interest(listener, Interest::READABLE) }?)
}

/// Copies the frames of the mux into chunks while the server has credit.
/// `credit` fires when the reader took a chunk or a report.
///
/// The drop of `sender` tells the server that the link closed. This task
/// owns it, so that drop runs on every way out, also at an abort.
pub(super) async fn write_ipc(
    sender: LinkSender<ClientService>,
    chunk: NonZeroUsize,
    credit: Arc<Notify>,
    mut frames: mpsc::Receiver<QueuedFrame>,
    shared: Arc<MuxShared>,
) {
    let mut closed = shared.closed.subscribe();
    let mut outbound = Outbound::new(chunk);
    loop {
        match outbound.write_pass(&sender, &mut frames, &shared) {
            Ok(Pass::Sent) => {
                // Frames and credit that keep coming must not keep the
                // runtime thread.
                consume_budget().await;
                continue;
            }
            Ok(Pass::Idle) => {}
            Ok(Pass::Ended) => return,
            Err(fault) => {
                if shared.is_open() {
                    error!("Failed to send a request to {}: {fault}", shared.peer);
                }
                shared.close(&IggyError::Disconnected);
                return;
            }
        }
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => return,
            () = credit.notified() => {}
            frame = shared.next_frame(&mut frames), if outbound.wants_frame(&sender) => {
                match frame {
                    Some(frame) => outbound.push(frame),
                    None => return,
                }
            }
        }
    }
}

/// Gives each chunk of the server to the mux as one message. The
/// application can read at most `borrow - 1` chunks in place at one time.
pub(super) async fn read_ipc(
    mut receiver: LinkReceiver<ClientService>,
    wake: Wake,
    borrow: u32,
    credit: Arc<Notify>,
    shared: Arc<MuxShared>,
) {
    let mut closed = shared.closed.subscribe();
    let mut spanning = Spanning::default();
    let borrows = Borrows::new(borrow);
    let reason = loop {
        // The first pass needs no wake: the server can have sent chunks
        // before this task started.
        if let Err(reason) =
            take_pass(&mut receiver, &borrows, &mut spanning, &credit, &shared).await
        {
            break reason;
        }
        let woken = tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => return,
            ready = wake.readable() => ready.and_then(|mut ready| {
                // Before the next pass and never after it: a wake for a
                // chunk that the pass misses then stays in the socket.
                let drained = wake.get_ref().drain(|_| {}).map_err(io::Error::other);
                ready.clear_ready();
                drained
            }),
        };
        if let Err(error) = woken {
            error!("Failed to wait for a wake from {}: {error}", shared.peer);
            break IggyError::Disconnected;
        }
    };
    shared.close(&reason);
}

/// What one pass of the writer did.
enum Pass {
    /// A chunk went out, so the next pass can have more to send.
    Sent,
    /// Nothing to send, or no credit.
    Idle,
    /// The mux closed, or every sender of frames went away.
    Ended,
}

/// The frames that the writer took from the mux and did not send yet.
struct Outbound {
    packer: ChunkPacker,
    chunk: usize,
    queue: VecDeque<Frame>,
    /// Bytes of `queue` that no chunk carries yet.
    backlog: usize,
}

impl Outbound {
    const fn new(chunk: NonZeroUsize) -> Self {
        Self {
            packer: ChunkPacker::new(chunk),
            chunk: chunk.get(),
            queue: VecDeque::new(),
            backlog: 0,
        }
    }

    /// A frame beyond one chunk of bytes, or a frame with no credit, cannot
    /// leave now. It stays in the queue of the mux, where it counts against
    /// the limit of queued frames.
    fn wants_frame(&self, sender: &LinkSender<ClientService>) -> bool {
        self.backlog < self.chunk && sender.may_send()
    }

    fn push(&mut self, frame: Frame) {
        self.backlog += frame_len(&frame).get();
        self.queue.push_back(frame);
    }

    /// Sends what the credit allows, or a report if one is due and no data
    /// chunk went out. Frames that wait in the mux share a chunk.
    fn write_pass(
        &mut self,
        sender: &LinkSender<ClientService>,
        frames: &mut mpsc::Receiver<QueuedFrame>,
        shared: &MuxShared,
    ) -> Result<Pass, LinkFault> {
        let mut sent = false;
        loop {
            while self.wants_frame(sender) {
                match shared.next_frame(frames).now_or_never() {
                    Some(Some(frame)) => self.push(frame),
                    Some(None) => return Ok(Pass::Ended),
                    None => break,
                }
            }
            if !sender.may_send() {
                break;
            }
            let Some(span) = self.packer.next_span(self.queue.iter().map(frame_len)) else {
                break;
            };
            let bytes = self
                .queue
                .iter()
                .flat_map(|frame| [bytemuck::bytes_of(&frame.header), &frame.body[..]]);
            sender.send(span.len, span.segments(bytes))?;
            drop(self.queue.drain(..span.frames));
            self.backlog -= span.len;
            sent = true;
        }
        if !sent {
            sent = sender.report_if_due()?;
        }
        if sent {
            sender.notify()?;
        }
        Ok(if sent { Pass::Sent } else { Pass::Idle })
    }
}

const fn frame_len(frame: &Frame) -> NonZeroUsize {
    HEADER_LEN.saturating_add(frame.body.len())
}

/// Takes chunks until the port is empty. An error is the reason that
/// closes the link.
async fn take_pass(
    receiver: &mut LinkReceiver<ClientService>,
    borrows: &Borrows,
    spanning: &mut Spanning,
    credit: &Notify,
    shared: &MuxShared,
) -> Result<(), IggyError> {
    loop {
        let taken = receiver.take();
        // After each take: a chunk can make a report due, and a report,
        // which the take does not return, can give the writer credit.
        credit.notify_one();
        match taken {
            Ok(Taken::Chunk(sample)) => {
                let used = shared.consume_prefix(spanning, sample.payload())?;
                if used < sample.payload().len() {
                    let message = borrows.message(sample, used);
                    shared.deliver_frames(spanning, message)?;
                } else {
                    drop(sample);
                }
                // A server that keeps the port filled must not keep the
                // runtime thread.
                consume_budget().await;
            }
            Ok(Taken::Empty) => return Ok(()),
            Ok(Taken::Closed) => {
                if shared.is_open() {
                    debug!("{} closed the shared memory link.", shared.peer);
                }
                return Err(IggyError::Disconnected);
            }
            Err(fault) => {
                if shared.is_open() {
                    error!("Failed to read a reply from {}: {fault}", shared.peer);
                }
                return Err(IggyError::Disconnected);
            }
        }
    }
}

/// Counts the chunks that the application reads in place.
///
/// iceoryx2 refuses a take while `borrow` samples are out, and that fault
/// would close the link. So one sample always stays free for the reader.
struct Borrows {
    out: Arc<AtomicU32>,
    limit: u32,
}

impl Borrows {
    fn new(borrow: u32) -> Self {
        Self {
            out: Arc::new(AtomicU32::new(0)),
            limit: borrow.saturating_sub(1),
        }
    }

    /// The payload of `sample` as a message: the sample itself while the
    /// application can hold one more, and a copy otherwise.
    fn message(&self, sample: ChunkSample<ClientService>, offset: usize) -> Bytes {
        // Only the reader raises the count, so the value it reads is never
        // below the real one.
        if self.out.load(Ordering::Acquire) < self.limit {
            let _: u32 = self.out.fetch_add(1, Ordering::AcqRel);
            let mut message = Bytes::from_owner(BorrowedChunk {
                sample,
                _slot: BorrowSlot(Arc::clone(&self.out)),
            });
            message.advance(offset);
            message
        } else {
            Bytes::copy_from_slice(&sample.payload()[offset..])
        }
    }
}

/// A chunk that the application reads in place.
struct BorrowedChunk {
    // The field order is the drop order. The sample goes back to iceoryx2
    // before the count falls, so the count is never below the samples
    // that are out.
    sample: ChunkSample<ClientService>,
    _slot: BorrowSlot,
}

impl AsRef<[u8]> for BorrowedChunk {
    fn as_ref(&self) -> &[u8] {
        self.sample.payload()
    }
}

struct BorrowSlot(Arc<AtomicU32>);

impl Drop for BorrowSlot {
    fn drop(&mut self) {
        let _: u32 = self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::future_not_send,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on, reuses names for each \
              step and awaits its fake server on the test thread"
)]
pub mod tests {
    use super::*;
    use crate::links::Reply;
    use crate::links::test_support::{
        LOCALHOST, read_request_header, reply, request, request_with_body,
    };
    use futures_util::future::join_all;
    use iggy_binary_protocol::consensus::RequestHeader;
    use iggy_ipc::chunk::ChunkHeader;
    use iggy_ipc::config::{self as ipc_config, ServerService};
    use iggy_ipc::iceoryx2::node::Node;
    use iggy_ipc::iceoryx2::port::notifier::Notifier;
    use iggy_ipc::iceoryx2::prelude::{Config, FileName, PortFactory, SemanticString};
    use iggy_ipc::link;
    use iggy_ipc::name::ConnectionNames;
    use iggy_ipc::nodes::remove_prefix_files;
    use iggy_ipc::stream::{ChunkPublisher, StreamLimits, StreamService, send_chunk};
    use iggy_ipc::wake::{self, WakeLimits};
    use std::sync::{Mutex, PoisonError};
    use std::time::Duration;
    use tokio::runtime::Builder;
    use tokio::time::{Instant, sleep, timeout};

    const CHUNK: usize = 4096;
    const WINDOW: u32 = 4;
    pub const DOWN: StreamLimits = limits(CHUNK, WINDOW, 2);
    /// The server holds one sample of `up` at a time.
    const UP: StreamLimits = limits(CHUNK, WINDOW, 1);
    const SHARD_WAKE: &str = "sdk/wake";
    pub const SLOT: usize = 3;
    const NONCE: u128 = 1;
    pub const SESSION: u64 = 1;
    pub const STEP: Duration = Duration::from_millis(1);
    pub const LIMIT: Duration = Duration::from_secs(10);
    /// Later than every wait of a test. A request that fails inside
    /// `LIMIT` was failed by the link and not by its deadline.
    pub const REQUEST_DEADLINE: Duration = Duration::from_secs(30);
    /// More chunks than one window, so the frame needs credit reports.
    const LARGE_BODY: usize = 10 * CHUNK + 123;
    const MANY: u64 = 300;
    /// More replies than the pool of `down` has chunks.
    const HELD: u64 = 16;

    static NEXT_PREFIX: AtomicU32 = AtomicU32::new(0);
    /// iceoryx2 changes the umask of the process while a listener binds. A
    /// node of another test that creates its directory in that moment
    /// could not use it, so one test sets up at a time.
    pub static SETUP: Mutex<()> = Mutex::new(());

    pub type ShardWake = AsyncFd<WakeListener<ServerService>>;

    const fn limits(chunk: usize, window: u32, borrow: u32) -> StreamLimits {
        match StreamLimits::new(chunk, window, borrow) {
            Ok(limits) => limits,
            Err(_) => panic!("the test limits are valid"),
        }
    }

    /// The iceoryx2 prefix of one test, in the configuration of each side.
    /// The drop removes its files.
    pub struct Prefix {
        name: String,
        pub(crate) server: Config,
        pub(crate) client: Config,
    }

    impl Prefix {
        pub(crate) fn new(label: &str) -> Self {
            let name = format!(
                "iggyt_{}_{label}_{}_",
                std::process::id(),
                NEXT_PREFIX.fetch_add(1, Ordering::Relaxed)
            );
            let mut server = ipc_config::server_config();
            server.global.prefix = FileName::new(name.as_bytes()).unwrap();
            let mut client = ipc_config::config();
            client.global.prefix = FileName::new(name.as_bytes()).unwrap();
            Self {
                name,
                server,
                client,
            }
        }
    }

    impl Drop for Prefix {
        fn drop(&mut self) {
            let _ = remove_prefix_files(&self.name);
        }
    }

    /// Runs `test` over the link of `setup`, on a runtime with two worker
    /// threads, so the tasks of the link run beside the server side.
    fn run<Fixture, Test>(
        setup: impl FnOnce(&Prefix) -> (MuxLink, Fixture),
        test: impl FnOnce(MuxLink, Fixture) -> Test,
    ) where
        Test: Future<Output = ()>,
    {
        // Declared first, so it drops last: the drop of the runtime ends
        // the tasks of the link, and their ports go before the files.
        let prefix = Prefix::new("sdk");
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (link, fixture) = {
                let _turn = SETUP.lock().unwrap_or_else(PoisonError::into_inner);
                setup(&prefix)
            };
            test(link, fixture).await;
        });
    }

    fn names() -> ConnectionNames {
        ConnectionNames::new(NONCE)
    }

    /// The node of a shard and the listener of its wake service.
    fn shard(prefix: &Prefix) -> (Node<ServerService>, ShardWake) {
        let node = ipc_config::node::<ServerService>(&prefix.server).unwrap();
        let wake = listen(&node, WakeLimits::SHARD, SHARD_WAKE);
        (node, wake)
    }

    /// Creates the wake service `name` and its listener.
    #[expect(
        unsafe_code,
        reason = "the listener owns its descriptor and keeps it open while the `AsyncFd` owns \
                  the listener"
    )]
    pub fn listen(node: &Node<ServerService>, limits: WakeLimits, name: &str) -> ShardWake {
        let service = limits.create(node, name).unwrap();
        let listener = WakeListener::new(&service).unwrap();
        // SAFETY: the listener owns its descriptor and keeps it open while
        // the `AsyncFd` owns the listener.
        unsafe { AsyncFd::register_with_interest(listener, Interest::READABLE) }.unwrap()
    }

    /// A client before the server accepted it: its node and its wake.
    struct Dialer {
        node: Node<ClientService>,
        listener: WakeListener<ClientService>,
    }

    impl Dialer {
        fn new(prefix: &Prefix) -> Self {
            let node = ipc_config::node::<ClientService>(&prefix.client).unwrap();
            let service = WakeLimits::CLIENT.create(&node, &names().wake()).unwrap();
            let listener = WakeListener::new(&service).unwrap();
            Self { node, listener }
        }

        /// Joins the connection and starts the link over its halves.
        fn join(self) -> (MuxLink, Node<ClientService>) {
            let (sender, receiver) =
                link::join(&self.node, &names(), DOWN, SHARD_WAKE, SLOT).unwrap();
            let link = MuxLink::ipc(sender, receiver, self.listener, DOWN, LOCALHOST).unwrap();
            (link, self.node)
        }
    }

    /// The server side of one connection, from the link halves alone.
    pub struct Server {
        tx: Option<LinkSender<ServerService>>,
        rx: Option<LinkReceiver<ServerService>>,
        wake: ShardWake,
        /// Stream bytes that arrived and that no test read yet.
        inbound: Vec<u8>,
        node: Node<ServerService>,
        /// `None` if the test keeps the node of the client itself.
        _client_node: Option<Node<ClientService>>,
    }

    fn connect(prefix: &Prefix) -> (MuxLink, Server) {
        let (node, wake) = shard(prefix);
        let dialer = Dialer::new(prefix);
        let (tx, rx, pool) = link::serve(&node, &names(), DOWN).unwrap();
        pool.reserve().unwrap();
        let (link, client_node) = dialer.join();
        let server = Server::new(node, wake, (tx, rx), Some(client_node));
        (link, server)
    }

    /// Waits for a wake of the client with the event `id` and takes it
    /// out of the socket, as the pump of a shard does.
    pub async fn woken(wake: &ShardWake, id: usize) {
        let mut ready = timeout(LIMIT, wake.readable())
            .await
            .expect("a wake of the client inside the limit")
            .unwrap();
        wake.get_ref().drain(|event| assert_eq!(event, id)).unwrap();
        ready.clear_ready();
    }

    impl Server {
        pub(crate) fn new(
            node: Node<ServerService>,
            wake: ShardWake,
            (tx, rx): (LinkSender<ServerService>, LinkReceiver<ServerService>),
            client_node: Option<Node<ClientService>>,
        ) -> Self {
            Self {
                tx: Some(tx),
                rx: Some(rx),
                wake,
                inbound: Vec::new(),
                node,
                _client_node: client_node,
            }
        }

        fn tx(&self) -> &LinkSender<ServerService> {
            self.tx.as_ref().expect("the sender of the server")
        }

        fn rx(&mut self) -> &mut LinkReceiver<ServerService> {
            self.rx.as_mut().expect("the receiver of the server")
        }

        /// Waits for a wake, takes what the port holds and reports credit.
        /// Returns false after a close.
        async fn pass(&mut self) -> bool {
            woken(&self.wake, SLOT).await;
            loop {
                match self.rx().take().unwrap() {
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

        async fn read(&mut self, len: usize) -> Vec<u8> {
            while self.inbound.len() < len {
                assert!(self.pass().await, "the client closed");
            }
            self.inbound.drain(..len).collect()
        }

        async fn read_request(&mut self) -> (RequestHeader, Vec<u8>) {
            let header: [u8; HEADER_SIZE] = self.read(HEADER_SIZE).await.try_into().unwrap();
            let header = read_request_header(&header);
            let body = self.read(header.size as usize - HEADER_SIZE).await;
            (header, body)
        }

        /// Sends `frame` in chunks of its own. It waits for a report of the
        /// client when the window is full.
        async fn send(&mut self, frame: &[u8]) {
            let mut packer = ChunkPacker::new(DOWN.chunk());
            let len = NonZeroUsize::new(frame.len()).unwrap();
            loop {
                while !self.tx().may_send() {
                    assert!(self.pass().await, "the client closed");
                }
                let span = packer.next_span([len]).unwrap();
                self.tx().send(span.len, span.segments([frame])).unwrap();
                self.tx().notify().unwrap();
                if span.frames == 1 {
                    return;
                }
            }
        }

        /// Waits for a wake and then for the close: no publisher on `up`
        /// and no chunk left. It reports no credit. Returns the count of
        /// chunks that it took on the way.
        async fn wait_for_close(&mut self) -> u32 {
            woken(&self.wake, SLOT).await;
            let mut chunks = 0;
            loop {
                match self.rx().take().unwrap() {
                    Taken::Chunk(_) => chunks += 1,
                    Taken::Empty => woken(&self.wake, SLOT).await,
                    Taken::Closed => return chunks,
                }
            }
        }

        /// Waits until the reader of the client let go of its port. No
        /// wake tells the server of that.
        async fn wait_for_no_subscriber(&self) {
            let down = DOWN.open(&self.node, &names().down()).unwrap();
            let deadline = Instant::now() + LIMIT;
            while down.dynamic_config().number_of_subscribers() > 0 {
                assert!(Instant::now() < deadline, "the reader holds its port");
                sleep(STEP).await;
            }
        }
    }

    /// A server side that sends what no real server sends.
    struct Forger {
        publisher: ChunkPublisher<ServerService>,
        notifier: Notifier<ServerService>,
        _up: StreamService<ServerService>,
        _wake: ShardWake,
        _node: Node<ServerService>,
        _client_node: Node<ClientService>,
    }

    fn connect_to_forger(prefix: &Prefix) -> (MuxLink, Forger) {
        let (node, wake) = shard(prefix);
        let dialer = Dialer::new(prefix);
        let names = names();
        let client_wake = WakeLimits::CLIENT.open(&node, &names.wake()).unwrap();
        let notifier = wake::notifier(&client_wake, 0).unwrap();
        let up = UP.create(&node, &names.up()).unwrap();
        let publisher = DOWN
            .publisher(&DOWN.create(&node, &names.down()).unwrap())
            .unwrap();
        let (link, client_node) = dialer.join();
        let forger = Forger {
            publisher,
            notifier,
            _up: up,
            _wake: wake,
            _node: node,
            _client_node: client_node,
        };
        (link, forger)
    }

    async fn exchange(link: &MuxLink, frame: Frame) -> Result<Reply, IggyError> {
        let deadline = Instant::now() + REQUEST_DEADLINE;
        link.send(
            frame,
            deadline,
            &mut false,
            None,
            crate::links::PreDispatchCancel::Skip,
        )
        .await
    }

    /// One request, and its reply in a chunk of its own with the body of
    /// the request. Returns the body of the reply.
    pub async fn round_trip(link: &MuxLink, server: &mut Server, id: u64) -> Bytes {
        let serve = async {
            let (header, body) = server.read_request().await;
            assert_eq!(header.request, id);
            server.send(&reply(id, &body)).await;
        };
        let (answer, ()) = tokio::join!(exchange(link, request(id, SESSION)), serve);
        answer.unwrap().body
    }

    /// Bytes with a period that no chunk size divides, so a lost or
    /// reordered chunk changes them.
    fn pattern(len: usize) -> Bytes {
        (0..len)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect()
    }

    /// A copy is the only reference to its buffer once the reader let go
    /// of the message. A `Bytes` over a sample never is.
    async fn becomes_unique(body: &Bytes) -> bool {
        let deadline = Instant::now() + LIMIT;
        while !body.is_unique() {
            if Instant::now() >= deadline {
                return false;
            }
            sleep(STEP).await;
        }
        true
    }

    #[test]
    fn given_a_request_when_the_server_replies_should_deliver_the_reply() {
        run(connect, |link, mut server| async move {
            let body = round_trip(&link, &mut server, 1).await;

            assert_eq!(body, &1u64.to_le_bytes()[..]);
        });
    }

    #[test]
    fn given_a_request_larger_than_the_credit_window_when_sent_should_reach_the_server_whole() {
        run(connect, |link, mut server| async move {
            let body = pattern(LARGE_BODY);
            let serve = async {
                let (header, received) = server.read_request().await;
                assert_eq!(header.request, 1);
                assert!(received == body, "the server got other bytes");
                server.send(&reply(1, b"stored")).await;
            };

            let frame = request_with_body(1, SESSION, body.clone());
            let (answer, ()) = tokio::join!(exchange(&link, frame), serve);

            assert_eq!(answer.unwrap().body, &b"stored"[..]);
        });
    }

    #[test]
    fn given_a_reply_larger_than_the_credit_window_when_received_should_deliver_it_whole() {
        run(connect, |link, mut server| async move {
            let body = pattern(LARGE_BODY);
            let serve = async {
                server.read_request().await;
                server.send(&reply(1, &body)).await;
            };

            let (answer, ()) = tokio::join!(exchange(&link, request(1, SESSION)), serve);

            assert!(answer.unwrap().body == body, "the client got other bytes");
        });
    }

    #[test]
    fn given_a_chunk_ending_a_large_reply_when_another_follows_should_borrow_only_the_tail() {
        run(connect, |link, mut server| async move {
            let body = pattern(LARGE_BODY);
            let serve = async {
                server.read_request().await;
                server.read_request().await;
                let mut replies = reply(1, &body);
                replies.extend_from_slice(&reply(2, b"tail"));
                server.send(&replies).await;
            };
            let (large, small, ()) = tokio::join!(
                exchange(&link, request(1, SESSION)),
                exchange(&link, request(2, SESSION)),
                serve
            );
            let large = large.unwrap().body;
            let small = small.unwrap().body;
            assert_eq!(large, body);
            assert!(
                large.is_unique(),
                "the small reply holds the large allocation"
            );
            assert_eq!(small, &b"tail"[..]);
        });
    }

    #[test]
    fn given_a_reply_whose_caller_left_when_it_spans_chunks_should_skip_it_and_deliver_the_next() {
        run(connect, |link, mut server| async move {
            tokio::select! {
                _ = exchange(&link, request(1, SESSION)) => panic!("the server sent no reply yet"),
                _ = server.read_request() => {}
            }
            let body = Bytes::from_static(b"the next reply");
            // One send, so the last chunk of the first reply starts the next.
            let mut replies = reply(1, &pattern(LARGE_BODY));
            replies.extend_from_slice(&reply(2, &body));
            let serve = async {
                server.read_request().await;
                server.send(&replies).await;
            };

            let (answer, ()) = tokio::join!(exchange(&link, request(2, SESSION)), serve);

            assert!(answer.unwrap().body == body, "the client got other bytes");
        });
    }

    #[test]
    fn given_many_requests_in_a_row_when_replies_return_should_deliver_each_to_its_caller() {
        run(connect, |link, mut server| async move {
            let serve = async {
                for _ in 0..MANY {
                    let (header, body) = server.read_request().await;
                    assert_eq!(body, header.request.to_le_bytes());
                    server.send(&reply(header.request, &body)).await;
                }
            };

            let requests = join_all((1..=MANY).map(|id| exchange(&link, request(id, SESSION))));
            let (answers, ()) = tokio::join!(requests, serve);

            for (id, answer) in (1..=MANY).zip(answers) {
                assert_eq!(answer.unwrap().body, &id.to_le_bytes()[..]);
            }
        });
    }

    #[test]
    fn given_a_request_in_flight_when_the_server_closes_should_fail_it_and_close_the_mux() {
        run(connect, |link, mut server| async move {
            let close = async {
                server.read_request().await;
                server.tx = None;
            };

            let in_flight = exchange(&link, request(1, SESSION));
            let (answer, ()) = timeout(LIMIT, async { tokio::join!(in_flight, close) })
                .await
                .expect("a failed request inside the limit");

            assert!(matches!(answer, Err(IggyError::Disconnected)));
            timeout(LIMIT, link.closed()).await.expect("a closed mux");
            let late = exchange(&link, request(2, SESSION)).await;
            assert!(matches!(late, Err(IggyError::NotConnected)));
        });
    }

    #[test]
    fn given_a_dropped_link_when_the_server_wakes_should_find_no_publisher() {
        run(connect, |link, mut server| async move {
            // The server counts a client as gone only after it saw it.
            round_trip(&link, &mut server, 1).await;

            drop(link);

            assert_eq!(server.wait_for_close().await, 0);
        });
    }

    #[test]
    fn given_a_link_shut_down_when_the_server_wakes_should_find_no_publisher() {
        run(connect, |link, mut server| async move {
            round_trip(&link, &mut server, 1).await;

            link.shutdown().await;

            assert_eq!(server.wait_for_close().await, 0);
        });
    }

    #[test]
    fn given_a_writer_out_of_credit_when_the_mux_closes_should_end_both_tasks() {
        run(connect, |link, mut server| async move {
            // The server reads the chunks of a client only after it saw it.
            round_trip(&link, &mut server, 1).await;
            let frame = request_with_body(2, SESSION, pattern(LARGE_BODY));
            let close = async {
                // The writer wakes the server after it filled the window.
                // The server takes nothing, so no credit comes back.
                woken(&server.wake, SLOT).await;
                link.close();
                server.wait_for_close().await
            };

            let in_flight = exchange(&link, frame);
            let (answer, chunks) = timeout(LIMIT, async { tokio::join!(in_flight, close) })
                .await
                .expect("a failed request inside the limit");

            assert!(matches!(answer, Err(IggyError::Disconnected)));
            assert_eq!(chunks, DOWN.window().get());
            server.wait_for_no_subscriber().await;
            // Held to the end: the close signal ended the tasks, not an abort.
            drop(link);
        });
    }

    #[test]
    fn given_a_held_reply_when_the_link_and_the_server_sender_are_gone_should_still_read_it() {
        run(connect, |link, mut server| async move {
            let in_place = round_trip(&link, &mut server, 1).await;

            drop(link);
            assert_eq!(server.wait_for_close().await, 0);
            server.wait_for_no_subscriber().await;
            drop(server.tx.take());

            assert!(!in_place.is_unique(), "the reply is a copy");
            assert_eq!(in_place, &1u64.to_le_bytes()[..]);
            drop(in_place);
            // The node of the client outlives its samples, as in a process.
            drop(server);
        });
    }

    #[test]
    fn given_a_held_reply_when_more_replies_arrive_should_copy_them_and_keep_the_link() {
        run(connect, |link, mut server| async move {
            let in_place = round_trip(&link, &mut server, 1).await;

            #[expect(
                clippy::collection_is_never_read,
                reason = "the vector keeps each copied reply alive, as an application that holds \
                          its replies would"
            )]
            let mut copies = Vec::new();
            for id in 2..=HELD {
                let body = round_trip(&link, &mut server, id).await;
                assert!(becomes_unique(&body).await, "reply {id} is not a copy");
                copies.push(body);
            }
            // The reader let go of that message long ago.
            assert!(!in_place.is_unique(), "the first reply is a copy");

            drop(in_place);
            let in_place = round_trip(&link, &mut server, HELD + 1).await;
            let copy = round_trip(&link, &mut server, HELD + 2).await;

            assert!(becomes_unique(&copy).await);
            assert!(!in_place.is_unique(), "the free sample was not used");
            assert_eq!(in_place, &(HELD + 1).to_le_bytes()[..]);
        });
    }

    #[test]
    fn given_a_server_without_a_subscriber_when_a_request_is_sent_should_close_the_mux() {
        run(connect, |link, mut server| async move {
            drop(server.rx.take());

            let answer = timeout(LIMIT, exchange(&link, request(1, SESSION)))
                .await
                .expect("a failed request inside the limit");

            assert!(matches!(answer, Err(IggyError::Disconnected)));
            timeout(LIMIT, link.closed()).await.expect("a closed mux");
            // Still open: the failed send closed the mux, not the close test.
            drop(server);
        });
    }

    #[test]
    fn given_a_report_above_the_sent_chunks_when_taken_should_close_the_mux() {
        run(connect_to_forger, |link, forger| async move {
            send_chunk(&forger.publisher, ChunkHeader { taken: 1 }, 0, []).unwrap();
            forger.notifier.notify().unwrap();

            timeout(LIMIT, link.closed()).await.expect("a closed mux");
            let late = exchange(&link, request(1, SESSION)).await;
            assert!(matches!(late, Err(IggyError::NotConnected)));
            // Still open: the fault closed the mux, not the close test.
            drop(forger);
        });
    }
}
