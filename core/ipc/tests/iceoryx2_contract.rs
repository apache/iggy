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

//! The iceoryx2 behavior that the link depends on. Each test pins one fact
//! that the iceoryx2 documents do not promise, so a version bump that
//! changes the fact fails here and not in a running server.

#![cfg(target_os = "linux")]
#![expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names for each step"
)]

use compio::runtime::fd::PollFd;
use iceoryx2::identifiers::UniqueNodeId;
use iceoryx2::node::{NodeState, NodeView};
use iceoryx2::port::notifier::NotifierNotifyError;
use iceoryx2::prelude::{
    CallbackProgression, Config, FileName, Node, NodeBuilder, Path as IceoryxPath, PortFactory,
    SemanticString, ServiceName, SignalHandlingMode, ipc, ipc_threadsafe,
};
use iceoryx2::service::Service;
use iceoryx2::service::builder::event::EventOpenError;
use iggy_ipc::chunk::ChunkHeader;
use iggy_ipc::connect::{self, ConnectServiceError, IPC_MAX_CLIENT_PROCESSES};
use iggy_ipc::handshake::{Accepted, ConnectReply, ConnectRequest, ConnectStatus};
use iggy_ipc::link::{self, LinkFault, LinkReceiver, LinkSender, LinkSetupError, Taken};
use iggy_ipc::name::{ConnectionNames, MAX_SERVICE_NAME_LENGTH, ServerKey};
use iggy_ipc::nodes::{NodeSweep, remove_prefix_files, sweep_dead_nodes};
use iggy_ipc::reserve::{IPC_SHM_HEADROOM, PoolSegment, ReserveError, ensure_free_space};
use iggy_ipc::stream::{
    ChunkPublisher, ChunkSample, ChunkSendError, ChunkSubscriber, StreamLimits, StreamService,
    send_chunk,
};
use iggy_ipc::wake::{self, IPC_MAX_CONNECTIONS_PER_SHARD, WakeError, WakeLimits, WakeListener};
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::Duration;
use tokio::io::unix::AsyncFd;

const LIMITS: StreamLimits = limits(4096, 8, 1);
const BLOCK_SIZE: u64 = 512;
const SHM_DIR: &str = "/dev/shm";
const REPLICA_ID: u8 = 1;
const BOOT: u64 = 0xB007;
const WAKE_NAME: &str = "contract/wake";
const NO_EVENTS: [usize; 0] = [];
const ACCEPTED: Accepted = Accepted {
    shard: 3,
    slot: 17,
    chunk: 4096,
    window: 8,
    borrow: 4,
};
/// A wait this long with no wake counts as "the fd is not readable".
const QUIET: Duration = Duration::from_millis(100);
const WAKE_DELAY: Duration = Duration::from_millis(50);
const WAKE_LIMIT: Duration = Duration::from_secs(10);

static NEXT_PREFIX: AtomicU32 = AtomicU32::new(0);

const fn limits(chunk: usize, window: u32, borrow: u32) -> StreamLimits {
    match StreamLimits::new(chunk, window, borrow) {
        Ok(limits) => limits,
        Err(_) => panic!("the test limits are valid"),
    }
}

/// One connection direction inside this process: the server side creates
/// the service and subscribes, and the client side opens it and publishes.
struct Link {
    config: Config,
    service: StreamService<ipc::Service>,
    subscriber: ChunkSubscriber<ipc::Service>,
    publisher: Option<ChunkPublisher<ipc::Service>>,
    _client_service: StreamService<ipc::Service>,
    _server: Node<ipc::Service>,
    _client: Node<ipc::Service>,
    // The last field, so it runs after both nodes left.
    _cleanup: PrefixCleanup,
}

/// iceoryx2 keeps one small file for each prefix after the last node left.
struct PrefixCleanup(String);

impl Drop for PrefixCleanup {
    fn drop(&mut self) {
        let _ = remove_prefix_files(&self.0);
    }
}

impl Link {
    fn new() -> Self {
        let (config, cleanup) = isolated();
        let server = node(&config);
        let client = node(&config);
        let service = LIMITS.create(&server, "contract/up").unwrap();
        let subscriber = LIMITS.subscriber(&service).unwrap();
        let client_service = LIMITS.open(&client, "contract/up").unwrap();
        let publisher = LIMITS.publisher(&client_service).unwrap();
        Self {
            config,
            service,
            subscriber,
            publisher: Some(publisher),
            _client_service: client_service,
            _server: server,
            _client: client,
            _cleanup: cleanup,
        }
    }

    const fn publisher(&self) -> &ChunkPublisher<ipc::Service> {
        self.publisher.as_ref().unwrap()
    }

    fn send(&self, taken: u64, payload: &[u8]) -> Result<(), ChunkSendError> {
        send_chunk(
            self.publisher(),
            ChunkHeader { taken },
            payload.len(),
            [payload],
        )
    }
}

/// A configuration with a prefix of its own, which keeps a test apart from
/// other tests and from a server on this host. Bind the guard before any
/// node, so it runs after all of them left.
fn isolated() -> (Config, PrefixCleanup) {
    let mut config = Config::default();
    let prefix = format!(
        "iggyt_{}_{}_",
        std::process::id(),
        NEXT_PREFIX.fetch_add(1, Ordering::Relaxed)
    );
    config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
    (config, PrefixCleanup(prefix))
}

fn node(config: &Config) -> Node<ipc::Service> {
    NodeBuilder::new()
        .config(config)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .unwrap()
}

#[test]
fn report_with_no_payload_arrives_with_its_header() {
    let link = Link::new();

    link.send(7, &[]).unwrap();

    let sample = link.subscriber.receive().unwrap().unwrap();
    assert_eq!(sample.payload(), []);
    assert_eq!(*sample.user_header(), ChunkHeader { taken: 7 });
}

#[test]
fn chunk_carries_segments_in_order() {
    let link = Link::new();
    let publisher = link.publisher();

    send_chunk(
        publisher,
        ChunkHeader::default(),
        5,
        [&b"ab"[..], &b""[..], &b"cde"[..]],
    )
    .unwrap();

    let sample = link.subscriber.receive().unwrap().unwrap();
    assert_eq!(sample.payload(), b"abcde");
}

#[test]
fn segments_that_do_not_match_the_length_send_nothing() {
    let link = Link::new();
    let publisher = link.publisher();

    let short = send_chunk(publisher, ChunkHeader::default(), 4, [&b"abc"[..]]);
    let long = send_chunk(publisher, ChunkHeader::default(), 2, [&b"abc"[..]]);

    assert!(matches!(
        short,
        Err(ChunkSendError::Length { len: 4, actual: 3 })
    ));
    assert!(matches!(
        long,
        Err(ChunkSendError::Length { len: 2, actual: 3 })
    ));
    assert!(link.subscriber.receive().unwrap().is_none());
    // The failed loans went back to the pool.
    link.send(0, b"x").unwrap();
}

#[test]
fn chunk_above_the_limit_is_refused() {
    let link = Link::new();
    let payload = vec![0; LIMITS.chunk().get() + 1];

    assert!(matches!(
        link.send(0, &payload),
        Err(ChunkSendError::Loan { .. })
    ));
    link.send(0, &payload[..LIMITS.chunk().get()]).unwrap();
}

#[test]
fn full_buffer_discards_the_next_chunk_without_a_wait() {
    let link = Link::new();
    let payload = vec![1; LIMITS.chunk().get()];

    for _ in 0..LIMITS.buffer() {
        link.send(0, &payload).unwrap();
    }

    assert!(matches!(
        link.send(0, &payload),
        Err(ChunkSendError::NotDelivered)
    ));
}

#[test]
fn attached_subscriber_reads_the_chunks_of_a_publisher_that_left() {
    let mut link = Link::new();
    // A subscriber attaches to a publisher inside `receive`.
    assert!(link.subscriber.receive().unwrap().is_none());
    for index in 0..LIMITS.buffer() {
        let payload = vec![u8::try_from(index).unwrap(); LIMITS.chunk().get()];
        link.send(index as u64, &payload).unwrap();
    }
    assert_eq!(link.service.dynamic_config().number_of_publishers(), 1);

    link.publisher = None;

    // The close test of a reader: zero publishers, then one more drain.
    assert_eq!(link.service.dynamic_config().number_of_publishers(), 0);
    for index in 0..LIMITS.buffer() {
        let sample = link.subscriber.receive().unwrap().unwrap();
        assert_eq!(sample.user_header().taken, index as u64);
        assert!(
            sample
                .payload()
                .iter()
                .all(|&byte| usize::from(byte) == index)
        );
    }
    assert!(link.subscriber.receive().unwrap().is_none());
}

/// A reader must call `receive` once while the publisher of its peer
/// lives. Without that call, a close of the peer takes its chunks along.
#[test]
fn subscriber_that_never_attached_loses_the_chunks_of_a_publisher_that_left() {
    let mut link = Link::new();
    link.send(0, b"lost").unwrap();

    link.publisher = None;

    assert_eq!(link.service.dynamic_config().number_of_publishers(), 0);
    assert!(link.subscriber.receive().unwrap().is_none());
}

#[test]
fn reserve_gives_every_page_of_the_pool_a_block() {
    let link = Link::new();
    let prefix = link.config.global.prefix.to_string();
    let segment = std::fs::read_dir(SHM_DIR)
        .unwrap()
        .filter_map(Result::ok)
        .find(|entry| {
            let name = entry.file_name().into_string().unwrap();
            name.starts_with(&prefix)
                && Path::new(&name)
                    .extension()
                    .is_some_and(|extension| extension == "data")
        })
        .unwrap();
    // iceoryx2 sets the size of the file and leaves the pool without blocks.
    let before = segment.metadata().unwrap();
    assert!(before.blocks() * BLOCK_SIZE < LIMITS.pool_bytes());

    let size = PoolSegment::of(link.publisher(), &link.config)
        .reserve()
        .unwrap();

    assert!(size >= LIMITS.pool_bytes(), "{size}");
    let after = segment.metadata().unwrap();
    assert_eq!(after.len(), size);
    assert!(after.blocks() * BLOCK_SIZE >= size);
}

#[test]
fn reserve_reports_a_publisher_without_a_segment() {
    let link = Link::new();
    let mut other = link.config.clone();
    other.global.prefix = FileName::new(b"iggyt_no_such_prefix_").unwrap();

    assert!(matches!(
        PoolSegment::of(link.publisher(), &other).reserve(),
        Err(ReserveError::SegmentNotFound(_))
    ));
}

/// Another local user can put a file with a matching name into the world
/// writable `/dev/shm`. The real segment is then not known.
#[test]
fn reserve_refuses_a_second_file_that_matches_the_segment() {
    let link = Link::new();
    let planted = Path::new(SHM_DIR).join(format!(
        "{}planted_{}{}",
        link.config.global.prefix,
        link.publisher().id().value(),
        link.config.global.service.data_segment_suffix
    ));
    std::fs::File::create(&planted).unwrap().set_len(1).unwrap();

    assert!(matches!(
        PoolSegment::of(link.publisher(), &link.config).reserve(),
        Err(ReserveError::SegmentNotUnique(_))
    ));
}

#[test]
fn free_space_test_refuses_more_than_the_file_system_holds() {
    assert!(ensure_free_space(1).is_ok());
    assert!(matches!(
        ensure_free_space(u64::MAX),
        Err(ReserveError::NoSpace {
            needed: u64::MAX,
            ..
        })
    ));
}

#[test]
fn longest_server_name_is_a_valid_service_name() {
    assert_eq!(
        iceoryx2::constants::MAX_SERVICE_NAME_LENGTH,
        MAX_SERVICE_NAME_LENGTH
    );
    let longest_key: ServerKey = "k"
        .repeat(MAX_SERVICE_NAME_LENGTH - "/connect/wake".len())
        .parse()
        .unwrap();
    let longest = longest_key.connect_wake();

    assert_eq!(longest.len(), MAX_SERVICE_NAME_LENGTH);
    assert!(ServiceName::new(&longest).is_ok());
    assert!(ServiceName::new(&format!("{longest}c")).is_err());

    let key = ServerKey::new(u8::MAX, u64::MAX);
    for name in [key.connect(), key.connect_wake(), key.shard_wake(u16::MAX)] {
        assert!(ServiceName::new(&name).is_ok(), "{name}");
    }
}

fn server_key() -> ServerKey {
    ServerKey::new(REPLICA_ID, BOOT)
}

fn request(client: &Node<ipc::Service>, nonce: u128) -> ConnectRequest {
    ConnectRequest::new(&ConnectionNames::new(nonce), 7, 8, *client.id())
}

#[test]
fn connect_request_waits_at_the_server_until_its_answer() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let client_node = node(&config);
    let key = server_key();
    let service = connect::open_or_create(&server_node, &key).unwrap();
    let server = connect::server(&service).unwrap();
    let client_service = connect::open(&client_node, &key).unwrap();
    let client = connect::client(&client_service).unwrap();

    let pending = client.send_copy(request(&client_node, 0xAB)).unwrap();
    let held = server.receive().unwrap().unwrap();

    // Shard 0 keeps the request while the target shard builds the
    // connection, and it reads the service again in that time.
    assert!(server.receive().unwrap().is_none());
    assert!(pending.receive().unwrap().is_none());
    assert!(held.is_connected());
    assert_eq!(held.payload().nonce, 0xAB);
    assert_eq!(held.payload().client_id, 7);
    assert_eq!(held.payload().connection_id, 8);
    assert_eq!(held.payload().node_id, *client_node.id());

    held.send_copy(ConnectReply::accepted(*server_node.id(), ACCEPTED))
        .unwrap();

    let reply = pending.receive().unwrap().unwrap();
    assert_eq!(reply.payload().status(), Ok(ConnectStatus::Ok));
    assert_eq!(reply.payload().node_id, *server_node.id());
    assert_eq!(reply.payload().accepted_values(), Some(ACCEPTED));
    assert!(pending.receive().unwrap().is_none());
}

#[test]
fn server_sees_that_a_client_gave_up_its_request() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let client_node = node(&config);
    let key = server_key();
    let service = connect::open_or_create(&server_node, &key).unwrap();
    let server = connect::server(&service).unwrap();
    let client_service = connect::open(&client_node, &key).unwrap();
    let client = connect::client(&client_service).unwrap();
    let pending = client.send_copy(request(&client_node, 1)).unwrap();
    let held = server.receive().unwrap().unwrap();

    drop(pending);

    assert!(!held.is_connected());
    // The answer goes nowhere and is no error, so the server must test
    // `is_connected` before it keeps a connection for the request.
    assert!(
        held.send_copy(ConnectReply::refused(
            *server_node.id(),
            ConnectStatus::Busy
        ))
        .is_ok()
    );
}

#[test]
fn client_cannot_send_a_second_request_while_one_waits() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let client_node = node(&config);
    let key = server_key();
    let service = connect::open_or_create(&server_node, &key).unwrap();
    let _server = connect::server(&service).unwrap();
    let client_service = connect::open(&client_node, &key).unwrap();
    let client = connect::client(&client_service).unwrap();

    let pending = client.send_copy(request(&client_node, 1)).unwrap();

    assert!(client.send_copy(request(&client_node, 2)).is_err());
    drop(pending);
    assert!(client.send_copy(request(&client_node, 3)).is_ok());
}

#[test]
fn second_server_port_is_refused() {
    let (config, _cleanup) = isolated();
    let first_node = node(&config);
    let second_node = node(&config);
    let key = server_key();
    let service = connect::open_or_create(&first_node, &key).unwrap();
    let _server = connect::server(&service).unwrap();

    let second_service = connect::open_or_create(&second_node, &key).unwrap();

    assert!(matches!(
        connect::server(&second_service),
        Err(ConnectServiceError::Server(_))
    ));
}

#[test]
fn client_port_beyond_the_process_limit_is_refused() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let key = server_key();
    let service = connect::open_or_create(&server_node, &key).unwrap();

    let clients: Vec<_> = (0..IPC_MAX_CLIENT_PROCESSES)
        .map(|_| connect::client(&service).unwrap())
        .collect();

    assert!(matches!(
        connect::client(&service),
        Err(ConnectServiceError::Client(_))
    ));
    drop(clients);
}

#[test]
fn connect_service_goes_away_with_its_last_user() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let client_node = node(&config);
    let key = server_key();
    let service = connect::open_or_create(&server_node, &key).unwrap();
    assert!(connect::open(&client_node, &key).is_ok());

    drop(service);

    assert!(matches!(
        connect::open(&client_node, &key),
        Err(ConnectServiceError::Open(_))
    ));
}

/// A client tests for the service before its process has a node, and with
/// the service variant of the SDK.
#[test]
fn process_with_no_node_sees_whether_the_connect_service_exists() {
    let (config, _cleanup) = isolated();
    let key = server_key();
    let exists = || connect::exists::<ipc_threadsafe::Service>(&config, &key).unwrap();
    assert!(!exists());

    let server_node = node(&config);
    let service = connect::open_or_create(&server_node, &key).unwrap();
    assert!(exists());

    drop(service);
    assert!(!exists());
}

/// On a host where iceoryx2 never ran, the test for the service creates no
/// file, not even the root directory.
#[test]
fn test_for_the_connect_service_creates_no_file() {
    let (mut config, _cleanup) = isolated();
    let prefix = config.global.prefix.to_string();
    let root = std::env::temp_dir().join(format!("{prefix}root"));
    let root_path = IceoryxPath::new(format!("{}/", root.display()).as_bytes()).unwrap();
    config.global.set_root_path(&root_path);

    let exists = connect::exists::<ipc_threadsafe::Service>(&config, &server_key());

    assert!(matches!(exists, Ok(false)), "{exists:?}");
    assert!(!root.exists(), "{} was created", root.display());
    let shm_files = std::fs::read_dir(SHM_DIR)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
        .count();
    assert_eq!(shm_files, 0);
}

/// A client in a handshake keeps the service alive over a clean server
/// restart, so the new server opens the service and does not create it.
#[test]
fn new_server_takes_over_a_service_that_a_client_holds() {
    let (config, _cleanup) = isolated();
    let client_node = node(&config);
    let key = server_key();
    let old_node = node(&config);
    let old_service = connect::open_or_create(&old_node, &key).unwrap();
    let old_server = connect::server(&old_service).unwrap();
    let client_service = connect::open(&client_node, &key).unwrap();
    let client = connect::client(&client_service).unwrap();
    let lost = client.send_copy(request(&client_node, 1)).unwrap();

    drop(old_server);
    drop(old_service);
    drop(old_node);
    let new_node = node(&config);
    let new_service = connect::open_or_create(&new_node, &key).unwrap();
    let new_server = connect::server(&new_service).unwrap();

    // The request to the old server is lost. The client learns it only
    // through its timeout.
    assert!(new_server.receive().unwrap().is_none());
    assert!(lost.receive().unwrap().is_none());
    drop(lost);
    let pending = client.send_copy(request(&client_node, 2)).unwrap();
    let held = new_server.receive().unwrap().unwrap();
    assert_eq!(held.payload().nonce, 2);
    held.send_copy(ConnectReply::refused(*new_node.id(), ConnectStatus::Busy))
        .unwrap();
    let reply = pending.receive().unwrap().unwrap();
    assert_eq!(reply.payload().status(), Ok(ConnectStatus::Busy));
}

fn drain(listener: &WakeListener<ipc::Service>) -> Vec<usize> {
    let mut ids = Vec::new();
    listener.drain(|id| ids.push(id)).unwrap();
    ids.sort_unstable();
    ids
}

#[test]
fn wake_reports_each_event_id_once_for_many_notifies() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let client_node = node(&config);
    let service = WakeLimits::SHARD.create(&server_node, WAKE_NAME).unwrap();
    let listener = WakeListener::new(&service).unwrap();
    let client_service = WakeLimits::SHARD.open(&client_node, WAKE_NAME).unwrap();
    let low = wake::notifier(&client_service, 3).unwrap();
    let high = wake::notifier(&client_service, IPC_MAX_CONNECTIONS_PER_SHARD - 1).unwrap();
    assert_eq!(drain(&listener), NO_EVENTS);

    assert_eq!(low.notify().unwrap(), 1);
    assert_eq!(low.notify().unwrap(), 1);
    assert_eq!(high.notify().unwrap(), 1);

    assert_eq!(drain(&listener), [3, IPC_MAX_CONNECTIONS_PER_SHARD - 1]);
    assert_eq!(drain(&listener), NO_EVENTS);
}

#[test]
fn event_id_above_the_limit_is_refused() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let service = WakeLimits::SHARD.create(&server_node, WAKE_NAME).unwrap();
    let listener = WakeListener::new(&service).unwrap();

    // The port exists, and each notify fails.
    let notifier = wake::notifier(&service, IPC_MAX_CONNECTIONS_PER_SHARD).unwrap();

    assert!(matches!(
        notifier.notify(),
        Err(NotifierNotifyError::EventIdOutOfBounds)
    ));
    assert_eq!(drain(&listener), NO_EVENTS);
}

/// iceoryx2 counts the distinct nodes of a service, and each slot of a
/// shard can belong to another client process.
#[test]
fn shard_wake_admits_a_client_node_for_each_slot() {
    // The client nodes with their services and notifiers hold more file
    // descriptors than the common soft limit of 1024.
    let (_, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
    setrlimit(Resource::RLIMIT_NOFILE, hard, hard).unwrap();
    let (isolated_config, _cleanup) = isolated();
    // A cleanup of dead nodes scans every node, so 256 client nodes make the
    // cleanups inside node creations and service opens quadratic.
    let config = manual_cleanup(&isolated_config.global.prefix.to_string());
    let server_node = node(&config);
    let service = WakeLimits::SHARD.create(&server_node, WAKE_NAME).unwrap();
    let _listener = WakeListener::new(&service).unwrap();
    let client_nodes: Vec<_> = (0..IPC_MAX_CONNECTIONS_PER_SHARD)
        .map(|_| node(&config))
        .collect();

    let notifiers: Vec<_> = client_nodes
        .iter()
        .enumerate()
        .map(|(slot, client_node)| {
            let client_service = WakeLimits::SHARD.open(client_node, WAKE_NAME).unwrap();
            wake::notifier(&client_service, slot).unwrap()
        })
        .collect();

    let late_node = node(&config);
    assert!(matches!(
        WakeLimits::SHARD.open(&late_node, WAKE_NAME),
        Err(WakeError::Open(EventOpenError::ExceedsMaxNumberOfNodes))
    ));
    drop(notifiers);
}

#[test]
fn second_listener_is_refused() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let service = WakeLimits::CLIENT.create(&server_node, WAKE_NAME).unwrap();
    let _listener = WakeListener::new(&service).unwrap();

    assert!(matches!(
        WakeListener::new(&service),
        Err(WakeError::Listener(_))
    ));
}

#[test]
fn notify_without_a_listener_reaches_nobody() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let service = WakeLimits::CLIENT.create(&server_node, WAKE_NAME).unwrap();
    let notifier = wake::notifier(&service, 0).unwrap();

    assert_eq!(notifier.notify().unwrap(), 0);
}

/// Notifies like a peer process: from another thread, through a node and
/// a notifier of its own, while the listener side sleeps in its wait.
fn notify_later(config: &Config) -> thread::JoinHandle<()> {
    let config = config.clone();
    thread::spawn(move || {
        let peer = node(&config);
        let service = WakeLimits::CLIENT.open(&peer, WAKE_NAME).unwrap();
        let notifier = wake::notifier(&service, 0).unwrap();
        thread::sleep(WAKE_DELAY);
        assert_eq!(
            notifier.notify().unwrap(),
            1,
            "the wake did not reach the listener that the test waits on"
        );
    })
}

#[compio::test]
async fn compio_wait_on_the_listener_fd_ends_at_a_wake() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let service = WakeLimits::CLIENT.create(&server_node, WAKE_NAME).unwrap();
    let listener = PollFd::new(WakeListener::new(&service).unwrap()).unwrap();
    assert!(
        compio::time::timeout(QUIET, listener.read_ready())
            .await
            .is_err()
    );

    let peer = notify_later(&config);
    compio::time::timeout(WAKE_LIMIT, listener.read_ready())
        .await
        .unwrap()
        .unwrap();
    peer.join().unwrap();

    assert_eq!(drain(&listener), [0]);
    // A drain takes the wake out of the socket.
    assert!(
        compio::time::timeout(QUIET, listener.read_ready())
            .await
            .is_err()
    );
}

#[tokio::test]
#[expect(
    unsafe_code,
    reason = "the listener owns its descriptor and keeps it open while the `AsyncFd` owns the \
              listener"
)]
async fn tokio_wait_on_the_listener_fd_ends_at_a_wake() {
    let (config, _cleanup) = isolated();
    let server_node = node(&config);
    let service = WakeLimits::CLIENT.create(&server_node, WAKE_NAME).unwrap();
    // SAFETY: the listener owns its descriptor and keeps it open while the
    // `AsyncFd` owns the listener.
    let listener = unsafe { AsyncFd::register(WakeListener::new(&service).unwrap()) }.unwrap();
    assert!(
        tokio::time::timeout(QUIET, listener.readable())
            .await
            .is_err()
    );

    let peer = notify_later(&config);
    let mut ready = tokio::time::timeout(WAKE_LIMIT, listener.readable())
        .await
        .unwrap()
        .unwrap();
    peer.join().unwrap();

    assert_eq!(drain(listener.get_ref()), [0]);
    ready.clear_ready();
    assert!(
        tokio::time::timeout(QUIET, listener.readable())
            .await
            .is_err()
    );
}

const CHILD_PREFIX_ENV: &str = "IGGY_IPC_CONTRACT_CHILD_PREFIX";
const CHILD_TEST: &str = "killed_peer_child";
const UP_NAME: &str = "contract/up";

/// A configuration like the one of the server: no cleanup of dead nodes
/// inside other calls, so the test decides when the cleanup runs.
fn manual_cleanup(prefix: &str) -> Config {
    let mut config = Config::default();
    config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
    config.global.node.cleanup_dead_nodes_on_creation = false;
    config.global.node.cleanup_dead_nodes_on_destruction = false;
    config.global.service.cleanup_dead_nodes_on_open = false;
    config
}

/// The body of the process that `killed_peer_leaves_ports_until_the_cleanup`
/// stops. That test runs it with `--ignored`. Without the prefix variable,
/// it returns at once.
#[test]
#[ignore = "the child process of killed_peer_leaves_ports_until_the_cleanup"]
fn killed_peer_child() {
    let Ok(prefix) = std::env::var(CHILD_PREFIX_ENV) else {
        return;
    };
    let config = manual_cleanup(&prefix);
    let node = node(&config);
    let key = server_key();
    let connect_service = connect::open_or_create(&node, &key).unwrap();
    let _server = connect::server(&connect_service).unwrap();
    let connect_wake = WakeLimits::CONNECT
        .open_or_create(&node, &key.connect_wake())
        .unwrap();
    let _listener = WakeListener::new(&connect_wake).unwrap();
    let up = LIMITS.open(&node, UP_NAME).unwrap();
    let publisher = LIMITS.publisher(&up).unwrap();
    let wake = WakeLimits::CLIENT.open(&node, WAKE_NAME).unwrap();
    let notifier = wake::notifier(&wake, 0).unwrap();

    send_chunk(&publisher, ChunkHeader { taken: 0 }, 1, [&b"a"[..]]).unwrap();
    println!("ready");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    send_chunk(&publisher, ChunkHeader { taken: 1 }, 1, [&b"b"[..]]).unwrap();
    send_chunk(&publisher, ChunkHeader { taken: 2 }, 1, [&b"c"[..]]).unwrap();
    notifier.notify().unwrap();
    println!("sent");
    loop {
        thread::sleep(WAKE_LIMIT);
    }
}

fn wait_for_line(output: &mut impl BufRead, expected: &str) {
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(output.read_line(&mut line).unwrap(), 0, "the child ended");
        if line.trim_end().ends_with(expected) {
            return;
        }
    }
}

fn node_states(config: &Config) -> (Vec<UniqueNodeId>, Vec<UniqueNodeId>) {
    let mut alive = Vec::new();
    let mut dead = Vec::new();
    Node::<ipc::Service>::list(config, |state| {
        match state {
            NodeState::Alive(view) => alive.push(*view.id()),
            NodeState::Dead(view) => dead.push(*view.id()),
            NodeState::Inaccessible(id) | NodeState::Undefined(id) => {
                panic!("node {id:?} has no readable state")
            }
        }
        CallbackProgression::Continue
    })
    .unwrap();
    (alive, dead)
}

#[test]
fn killed_peer_leaves_ports_until_the_cleanup() {
    let (isolated, _cleanup) = isolated();
    let prefix = isolated.global.prefix.to_string();
    let config = manual_cleanup(&prefix);
    let node = node(&config);
    let key = server_key();
    let up = LIMITS.create(&node, UP_NAME).unwrap();
    let subscriber = LIMITS.subscriber(&up).unwrap();
    let wake = WakeLimits::CLIENT.create(&node, WAKE_NAME).unwrap();
    let listener = WakeListener::new(&wake).unwrap();

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([CHILD_TEST, "--exact", "--nocapture", "--ignored"])
        .env(CHILD_PREFIX_ENV, &prefix)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    wait_for_line(&mut output, "ready");
    // Only the file lock of the other process shows its node alive. The
    // SDK reads the node of a server with its own service variant.
    let (alive, dead) = node_states(&config);
    assert_eq!((alive.len(), dead.len()), (2, 0));
    let peer = alive.into_iter().find(|id| id != node.id()).unwrap();
    let state = Node::<ipc_threadsafe::Service>::state_of(&config, peer).unwrap();
    assert!(matches!(state, Some(NodeState::Alive(_))), "{state:?}");
    assert_eq!(
        subscriber.receive().unwrap().unwrap().user_header().taken,
        0
    );
    let connect_service = connect::open(&node, &key).unwrap();
    let connect_wake = WakeLimits::CONNECT
        .open(&node, &key.connect_wake())
        .unwrap();
    child.stdin.take().unwrap().write_all(b"go\n").unwrap();
    wait_for_line(&mut output, "sent");

    child.kill().unwrap();
    child.wait().unwrap();

    // The kernel closed the process, and iceoryx2 still counts its ports.
    let (alive, dead) = node_states(&config);
    assert_eq!(alive, [*node.id()]);
    assert_eq!(dead, [peer]);
    let state = Node::<ipc_threadsafe::Service>::state_of(&config, peer).unwrap();
    assert!(matches!(state, Some(NodeState::Dead(_))), "{state:?}");
    assert_eq!(up.dynamic_config().number_of_publishers(), 1);
    assert_eq!(connect_service.dynamic_config().number_of_servers(), 1);
    assert_eq!(connect_wake.dynamic_config().number_of_listeners(), 1);
    assert!(matches!(
        connect::server(&connect_service),
        Err(ConnectServiceError::Server(_))
    ));
    assert!(matches!(
        WakeListener::new(&connect_wake),
        Err(WakeError::Listener(_))
    ));
    assert_eq!(drain(&listener), [0]);
    assert_eq!(
        subscriber.receive().unwrap().unwrap().user_header().taken,
        1
    );

    let sweep = sweep_dead_nodes::<ipc::Service>(&config).unwrap();

    assert_eq!(
        sweep,
        NodeSweep {
            live: vec![*node.id()],
            cleaned: 1,
            failed: 0,
        }
    );
    assert_eq!(node_states(&config), (vec![*node.id()], Vec::new()));
    // A cleaned node is absent, so "absent" must count as dead.
    assert!(
        Node::<ipc::Service>::state_of(&config, dead[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(up.dynamic_config().number_of_publishers(), 0);
    assert_eq!(connect_service.dynamic_config().number_of_servers(), 0);
    // An attached subscriber keeps the chunks of the cleaned publisher.
    let last = subscriber.receive().unwrap().unwrap();
    assert_eq!((last.user_header().taken, last.payload()), (2, &b"c"[..]));
    assert!(connect::server(&connect_service).is_ok());
    assert!(WakeListener::new(&connect_wake).is_ok());
}

const SLOT: usize = 17;
const SHARD_WAKE_NAME: &str = "contract/shard-wake";
const DOWN: StreamLimits = limits(4096, 4, 4);

/// A whole connection in one process. The server side runs on
/// `ipc::Service` and the client side on `ipc_threadsafe::Service`, as the
/// server and the SDK do.
struct Connection {
    server_tx: Option<LinkSender<ipc::Service>>,
    server_rx: LinkReceiver<ipc::Service>,
    client_tx: Option<LinkSender<ipc_threadsafe::Service>>,
    client_rx: LinkReceiver<ipc_threadsafe::Service>,
    shard_listener: WakeListener<ipc::Service>,
    client_listener: WakeListener<ipc_threadsafe::Service>,
    _server: Node<ipc::Service>,
    _client: Node<ipc_threadsafe::Service>,
    cleanup: PrefixCleanup,
}

impl Connection {
    fn new() -> Self {
        let (config, cleanup) = isolated();
        let server = node(&config);
        let client = NodeBuilder::new()
            .config(&config)
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<ipc_threadsafe::Service>()
            .unwrap();
        let names = ConnectionNames::new(0x00C0_FFEE);
        let shard_wake = WakeLimits::SHARD.create(&server, SHARD_WAKE_NAME).unwrap();
        let shard_listener = WakeListener::new(&shard_wake).unwrap();
        let client_wake = WakeLimits::CLIENT.create(&client, &names.wake()).unwrap();
        let client_listener = WakeListener::new(&client_wake).unwrap();

        let (server_tx, mut server_rx, pool) = link::serve(&server, &names, DOWN).unwrap();
        pool.reserve().unwrap();
        assert!(
            matches!(server_rx.take(), Ok(Taken::Empty)),
            "the server side found a chunk, a close or a fault before any client joined"
        );
        assert!(
            !server_rx.peer_seen(),
            "the server side saw a peer before any client joined"
        );
        let (client_tx, client_rx) =
            link::join(&client, &names, DOWN, SHARD_WAKE_NAME, SLOT).unwrap();
        // The client attached inside `join`. The server attaches in its
        // first take after the client joined.
        assert!(
            client_rx.peer_seen(),
            "the client side did not attach to the server publisher inside `join`"
        );
        assert!(
            matches!(server_rx.take(), Ok(Taken::Empty)),
            "the server side found a chunk, a close or a fault right after the join"
        );
        assert!(
            server_rx.peer_seen(),
            "the server side did not attach to the client publisher in its first take"
        );
        Self {
            server_tx: Some(server_tx),
            server_rx,
            client_tx: Some(client_tx),
            client_rx,
            shard_listener,
            client_listener,
            _server: server,
            _client: client,
            cleanup,
        }
    }

    const fn client_tx(&self) -> &LinkSender<ipc_threadsafe::Service> {
        self.client_tx.as_ref().unwrap()
    }

    const fn server_tx(&self) -> &LinkSender<ipc::Service> {
        self.server_tx.as_ref().unwrap()
    }
}

fn chunk<S: Service>(taken: Result<Taken<S>, LinkFault>) -> ChunkSample<S> {
    match taken.unwrap() {
        Taken::Chunk(sample) => sample,
        other @ (Taken::Empty | Taken::Closed) => panic!("expected a chunk, found {other:?}"),
    }
}

fn wakes<S: Service>(listener: &WakeListener<S>) -> Vec<usize> {
    let mut ids = Vec::new();
    listener.drain(|id| ids.push(id)).unwrap();
    ids
}

const fn assert_send<T: Send>() {}

/// The SDK starts the tasks of a link with `tokio::spawn`.
#[test]
fn client_side_of_a_link_can_move_to_another_thread() {
    assert_send::<Node<ipc_threadsafe::Service>>();
    assert_send::<LinkSender<ipc_threadsafe::Service>>();
    assert_send::<LinkReceiver<ipc_threadsafe::Service>>();
    assert_send::<WakeListener<ipc_threadsafe::Service>>();
    assert_send::<ChunkSample<ipc_threadsafe::Service>>();
    assert_send::<connect::ConnectClient<ipc_threadsafe::Service>>();
}

#[test]
fn link_carries_chunks_both_ways_between_the_two_service_variants() {
    let mut connection = Connection::new();

    connection
        .client_tx()
        .send(5, [&b"he"[..], &b"llo"[..]])
        .unwrap();
    connection.client_tx().notify().unwrap();

    assert_eq!(wakes(&connection.shard_listener), [SLOT]);
    assert_eq!(chunk(connection.server_rx.take()).payload(), b"hello");
    assert!(matches!(connection.server_rx.take(), Ok(Taken::Empty)));

    connection.server_tx().send(5, [&b"reply"[..]]).unwrap();
    connection.server_tx().notify().unwrap();

    assert_eq!(wakes(&connection.client_listener), [0]);
    assert_eq!(chunk(connection.client_rx.take()).payload(), b"reply");
    assert!(matches!(connection.client_rx.take(), Ok(Taken::Empty)));
}

#[test]
fn sender_stops_at_the_window_and_goes_on_after_a_report() {
    let mut connection = Connection::new();
    for _ in 0..DOWN.window().get() {
        assert!(connection.client_tx().may_send());
        connection.client_tx().send(1, [&b"x"[..]]).unwrap();
    }
    assert!(!connection.client_tx().may_send());
    assert!(matches!(
        connection.client_tx().send(1, [&b"x"[..]]),
        Err(LinkFault::NoCredit)
    ));
    assert!(!connection.server_tx().report_if_due().unwrap());

    for _ in 0..DOWN.window().get() / 2 {
        drop(chunk(connection.server_rx.take()));
    }
    assert!(connection.server_tx().report_if_due().unwrap());
    assert!(!connection.server_tx().report_if_due().unwrap());

    // The report is applied inside `take` and is not a chunk of the stream.
    assert!(matches!(connection.client_rx.take(), Ok(Taken::Empty)));
    assert!(connection.client_tx().may_send());
}

#[test]
fn drop_of_a_sender_closes_the_link_after_its_last_chunk() {
    let mut connection = Connection::new();
    connection.client_tx().send(1, [&b"a"[..]]).unwrap();
    connection.client_tx().send(1, [&b"b"[..]]).unwrap();
    assert_eq!(wakes(&connection.shard_listener), NO_EVENTS);

    connection.client_tx = None;

    // The drop wakes the peer, and the peer still reads every chunk.
    assert_eq!(wakes(&connection.shard_listener), [SLOT]);
    assert_eq!(chunk(connection.server_rx.take()).payload(), b"a");
    assert_eq!(chunk(connection.server_rx.take()).payload(), b"b");
    assert!(matches!(connection.server_rx.take(), Ok(Taken::Closed)));
    assert!(matches!(connection.server_rx.take(), Ok(Taken::Closed)));
}

/// The client takes for the first time after the server left. It still
/// reads the chunk, because `join` attached it to the server publisher.
#[test]
fn client_reads_the_chunks_of_a_server_that_left_before_its_first_take() {
    let mut connection = Connection::new();
    connection.server_tx().send(1, [&b"z"[..]]).unwrap();

    connection.server_tx = None;

    assert_eq!(wakes(&connection.client_listener), [0]);
    assert_eq!(chunk(connection.client_rx.take()).payload(), b"z");
    assert!(matches!(connection.client_rx.take(), Ok(Taken::Closed)));
}

#[test]
fn join_fails_after_the_server_closed_the_connection() {
    let (config, _cleanup) = isolated();
    let server = node(&config);
    let client = node(&config);
    let names = ConnectionNames::new(7);
    let _shard_wake = WakeLimits::SHARD.create(&server, SHARD_WAKE_NAME).unwrap();
    let client_wake = WakeLimits::CLIENT.create(&client, &names.wake()).unwrap();
    let _client_listener = WakeListener::new(&client_wake).unwrap();
    let (server_tx, _server_rx, _pool) = link::serve(&server, &names, DOWN).unwrap();

    drop(server_tx);

    // `down` went away with its publisher, which was its last user.
    let joined = link::join(&client, &names, DOWN, SHARD_WAKE_NAME, SLOT);
    assert!(
        matches!(joined, Err(LinkSetupError::Stream(_))),
        "{:?}",
        joined.as_ref().err()
    );
}

#[test]
fn data_chunk_with_no_payload_is_refused() {
    let connection = Connection::new();

    assert!(matches!(
        connection.client_tx().send(0, []),
        Err(LinkFault::EmptyChunk)
    ));
}

#[test]
fn small_objects_of_one_connection_fit_in_the_headroom() {
    let connection = Connection::new();
    let up = limits(DOWN.chunk().get(), DOWN.window().get(), 1);
    let pools = DOWN.pool_bytes() + up.pool_bytes();

    let used: u64 = std::fs::read_dir(SHM_DIR)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(&connection.cleanup.0)
        })
        .map(|entry| entry.metadata().unwrap().blocks() * BLOCK_SIZE)
        .sum();

    // The files also hold both nodes and the wake service of the shard,
    // which a server creates once and not for each connection.
    assert!(used > pools, "{used}");
    assert!(used - pools < IPC_SHM_HEADROOM, "{used}");
}
