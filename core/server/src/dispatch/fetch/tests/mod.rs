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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]

use super::*;
use crate::dispatch::failure::ClientOrigin;
use crate::dispatch::reads::handle_non_replicated_request;
use crate::dispatch::test_support::{
    FIRST_BOOT, SpyBus, TestShard, attach_root_session, recreate_topic_in, request_message,
    route_partitions_to, stored_batch_record, test_shard,
};
use crate::reply_frame::build_polled_messages_body;
use crate::session_manager::ConnectionContext;
use bytes::Bytes;
use configs::server::ServerConfig;
use futures::channel::oneshot;
use iggy_binary_protocol::codes::FETCH_MESSAGES_CODE;
use iggy_binary_protocol::requests::messages::{
    FetchMessagesTarget, MIN_DEFERRED_POLL_REPLY_MARGIN_US,
};
use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use iggy_binary_protocol::responses::messages::{FetchMessagesResponse, FetchMessagesSection};
use iggy_binary_protocol::{
    MAX_RECORD_REPLY_SIZE, Operation, ReplyHeader, WireConsumer, WireEncode, WireIdentifier,
};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{Aes256GcmEncryptor, PollingKind};
use message_bus::MessageBus;
use message_bus::installer::conn_info::ClientTransportKind;
use partitions::Fragment;
use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;
use server_common::send_messages::{
    COMMAND_HEADER_SIZE, IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::{PartitionLocation, ShardId};
use shard::config::DeferredPollConfig;
use shard::{
    ANY_MESSAGE, LifecycleFrame, PartitionRead, ReadinessWait, Receiver, Sender, ShardFrame,
    TaggedSender, shard_channel,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Instant;

mod budgets;
mod chains;
mod deferred;
mod multi_target;
mod replica;
mod serving;
mod split;
mod waits;

const CLIENT: u128 = 1;

const SESSION: u64 = 1;

/// The shard that owns the partitions of a fixture, which is not the
/// shard that serves the fetch.
const OWNER: u16 = 1;

const REQUEST: u64 = 1;

/// The connection that sends a fetch on the deferred path.
const TRANSPORT: u128 = 91;

const CONSUMER_ID: u32 = 1;

/// Room for every frame that one fetch sends to the owner at once.
const INBOX_CAPACITY: usize = 16;

const WAIT_US: u64 = 1_000_000;

const REQUEST_TIMEOUT_US: u64 = WAIT_US + MIN_DEFERRED_POLL_REPLY_MARGIN_US;

const MIN_COUNT: u32 = 3;

const COUNT: u32 = 100;

const MAX_BYTES: u32 = 1024 * 1024;

/// Small enough that the request bytes hold a read of every target.
const TARGET_MAX_BYTES: u32 = 64 * 1024;

/// The applied metadata commit of the shard.
const COMMIT: u64 = 17;

/// The current offset that the owner reports with a served read.
const CURRENT_OFFSET: u64 = 99;

/// The messages of [`stored_batch_record`], at offsets 0 and 1.
const STORED_BATCH_MESSAGES: u32 = 2;

/// One shard that owns `partitions` partitions of one topic, with a bound
/// root session. The frames that the shard sends to the owner of a
/// partition land in `owner_inbox`, where the test answers as the owner.
struct Fixture {
    bus: SpyBus,
    shard: Rc<TestShard>,
    sessions: Rc<RefCell<SessionManager>>,
    attachment: SessionAttachment,
    namespaces: Vec<IggyNamespace>,
    owner_inbox: Receiver<ShardFrame>,
    _owner_replies: Receiver<ShardFrame>,
    _own_inbox: (Receiver<ShardFrame>, Receiver<ShardFrame>),
}

impl Fixture {
    fn new(partitions: u32) -> Self {
        Self::with_shards(partitions, Vec::new())
    }

    /// [`Self::new`] on a shard that also reaches `others`, the shards
    /// after the owner.
    fn with_shards(partitions: u32, others: Vec<TaggedSender>) -> Self {
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (own, own_inbox, own_replies) = shard_channel(0, INBOX_CAPACITY, 1);
        let (sender, owner_inbox, owner_replies) = shard_channel(OWNER, INBOX_CAPACITY, 1);
        shard.attach_senders([own, sender].into_iter().chain(others).collect());
        let shard = Rc::new(shard);
        let namespaces = route_partitions_to(&shard, partitions, OWNER);
        shard.plane.metadata().applied_frontier().advance(COMMIT);
        let attachment = attach_root_session(&shard, CLIENT, SESSION);
        Self {
            bus,
            shard,
            sessions: Rc::new(RefCell::new(SessionManager::new())),
            attachment,
            namespaces,
            owner_inbox,
            _owner_replies: owner_replies,
            _own_inbox: (own_inbox, own_replies),
        }
    }

    /// A target of `partition_id` that names its incarnation.
    fn target(&self, partition_id: u32, strategy: WirePollingStrategy) -> FetchMessagesTarget {
        FetchMessagesTarget {
            partition_id,
            strategy,
            max_bytes: TARGET_MAX_BYTES,
            incarnation: self.context(partition_id).incarnation,
            owner_generation: 0,
        }
    }

    /// The context of `partition_id` at the applied commit.
    fn context(&self, partition_id: u32) -> PartitionContext {
        let namespace = self.namespaces[partition_id as usize];
        PartitionContext {
            incarnation: self
                .shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace)
                .expect("the partition exists"),
            owner_generation: 0,
            metadata_op: COMMIT,
        }
    }

    /// The table entry of a section that [`served`] a record of
    /// `records_len` bytes.
    fn served_header(&self, partition_id: u32, records_len: usize) -> FetchMessagesSectionHeader {
        FetchMessagesSectionHeader {
            partition_id,
            status: STATUS_OK,
            current_offset: CURRENT_OFFSET,
            messages_count: STORED_BATCH_MESSAGES,
            context: self.context(partition_id),
            next_offset: u64::from(STORED_BATCH_MESSAGES),
            records_len: u32::try_from(records_len).expect("a record fits u32"),
        }
    }

    async fn fetch(&self, wire: &FetchMessagesRequest) -> Result<BusMessage, IggyError> {
        self.fetch_holding(wire).await.map(|(reply, _)| reply)
    }

    /// [`Self::fetch`] with the session room that its reply holds.
    async fn fetch_holding(
        &self,
        wire: &FetchMessagesRequest,
    ) -> Result<(BusMessage, Vec<FetchReadGuard>), IggyError> {
        self.fetch_holding_from(wire, false).await
    }

    /// [`Self::fetch_holding`] that a backup may serve when `from_replica`.
    async fn fetch_holding_from(
        &self,
        wire: &FetchMessagesRequest,
        from_replica: bool,
    ) -> Result<(BusMessage, Vec<FetchReadGuard>), IggyError> {
        let request = fetch_request(&wire.to_bytes());
        fetch_messages(
            &self.shard,
            &self.sessions,
            (ClientOrigin::capture(&self.bus, TRANSPORT), &request),
            (wire, None, from_replica),
            (TRANSPORT, CLIENT, &self.attachment, DEFAULT_ROOT_USER_ID),
        )
        .await
    }

    /// Serves `body` as a fetch of the root session on the connection
    /// [`TRANSPORT`]. The reply lands in the client replies of the bus.
    async fn serve(&self, body: &[u8]) {
        self.serve_from(ClientOrigin::capture(&self.bus, TRANSPORT), body)
            .await;
    }

    /// [`Self::serve`] for a frame that arrived at `origin`.
    async fn serve_from(&self, origin: ClientOrigin, body: &[u8]) {
        self.serve_code_from(origin, FETCH_MESSAGES_CODE, body)
            .await;
    }

    /// [`Self::serve_from`] under the command `code`.
    async fn serve_code_from(&self, origin: ClientOrigin, code: u32, body: &[u8]) {
        let config = Arc::new(ServerConfig::default());
        handle_non_replicated_request(
            &self.shard,
            &self.sessions,
            &config,
            origin,
            request_with_code(code, body),
            ConnectionContext {
                bound: Some((CLIENT, SESSION)),
                attachment: Some(self.attachment.clone()),
                user_id: Some(DEFAULT_ROOT_USER_ID),
                address: None,
                metadata_watermark: 0,
                protocol_version: 0,
            },
            MAX_RECORD_REPLY_SIZE,
        )
        .await;
    }

    /// The frames that the shard sent to the owner since the last call.
    fn owner_frames(&self) -> Vec<LifecycleFrame> {
        iter::from_fn(|| self.owner_inbox.try_recv().ok())
            .map(|frame| {
                let ShardFrame::Lifecycle(frame) = frame else {
                    panic!("a fetch sends its owner lifecycle frames only");
                };
                frame
            })
            .collect()
    }

    /// Answers the stored-offset read of each `Next` target with the
    /// entry of `answers` for its partition.
    fn answer_stored_offsets(&self, mut answers: BTreeMap<usize, PartitionReadReply>) {
        let mut frames = self.owner_frames();
        assert_eq!(
            frames.len(),
            1,
            "a fetch reads the stored offsets of one owner in one frame"
        );
        let Some(LifecycleFrame::PartitionRead {
            read: PartitionRead::ConsumerOffsetsOnPrimary { reads, .. },
            reply,
            ..
        }) = frames.pop()
        else {
            panic!("a fetch reads the stored offsets of its next targets first");
        };
        let offsets = reads
            .into_iter()
            .map(|read| {
                let partition_id = read.namespace.partition_id();
                assert_eq!(
                    read.consumer,
                    Some(offset_key(partition_id)),
                    "the read names the offset key of the target"
                );
                answers
                    .remove(&partition_id)
                    .expect("only a next target reads its stored offset")
            })
            .collect();
        reply
            .try_send(PartitionReadReply::ConsumerOffsets(offsets))
            .expect("the fetch awaits the stored offsets");
        assert!(
            answers.is_empty(),
            "each next target reads its stored offset"
        );
    }

    /// The stored-offset read and the reads that the shard sent to the
    /// owner at once, by kind.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "a fetch of next targets sends the owner only its stored-offset read and deferred polls, and any other frame fails the test"
    )]
    fn offsets_and_reads(&self) -> (StoredOffsets, BTreeMap<usize, OwnerRead>) {
        let mut offsets = None;
        let mut reads = BTreeMap::new();
        for frame in self.owner_frames() {
            match frame {
                LifecycleFrame::PartitionRead {
                    read: PartitionRead::ConsumerOffsetsOnPrimary { reads, .. },
                    reply,
                    ..
                } => offsets = Some(StoredOffsets { reads, reply }),
                LifecycleFrame::PartitionRead {
                    namespace,
                    read: PartitionRead::DeferredPoll(request),
                    reply,
                    ..
                } => {
                    reads.insert(namespace.partition_id(), OwnerRead { request, reply });
                }
                _ => panic!("a fetch reads stored offsets and messages here"),
            }
        }
        (
            offsets.expect("a fetch of next targets reads their stored offsets"),
            reads,
        )
    }

    /// What the shard sent to the owner at once, by kind.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "a fetch sends the owner only stored-offset reads, deferred polls, readiness waits and their cancels, and any other frame fails the test"
    )]
    fn owner_work(&self) -> OwnerWork {
        let mut work = OwnerWork::default();
        for frame in self.owner_frames() {
            match frame {
                LifecycleFrame::PartitionRead {
                    read: PartitionRead::ConsumerOffsetsOnPrimary { reads, hold_until },
                    reply,
                    ..
                } => work
                    .offsets
                    .push((StoredOffsets { reads, reply }, hold_until)),
                LifecycleFrame::PartitionRead {
                    namespace,
                    read: PartitionRead::DeferredPoll(request),
                    reply,
                    ..
                } => {
                    work.reads
                        .insert(namespace.partition_id(), OwnerRead { request, reply });
                }
                LifecycleFrame::ReadinessWait { wait, reply, .. } => {
                    work.waits.push((*wait, reply));
                }
                LifecycleFrame::ReadinessCancel { .. } => {}
                _ => panic!("a fetch reads stored offsets, waits and reads messages"),
            }
        }
        work
    }

    /// Answers the readiness wait of the fetch with `ready`, and returns
    /// the wait.
    fn answer_wait(&self, ready: Vec<ReadyTarget>) -> ReadinessWait {
        self.answer_wait_with(PartitionReadReply::Ready {
            shard: OWNER,
            parked: None,
            partitions: ready,
        })
    }

    fn answer_wait_with(&self, answer: PartitionReadReply) -> ReadinessWait {
        let mut frames = self.owner_frames();
        assert_eq!(
            frames.len(),
            1,
            "the fetch waits for its targets in one frame"
        );
        let Some(LifecycleFrame::ReadinessWait { wait, reply, .. }) = frames.pop() else {
            panic!("the fetch must wait for its targets");
        };
        reply.try_send(answer).expect("the fetch awaits its wait");
        *wait
    }

    async fn refuse_reads(
        &self,
        mut fetch: Pin<&mut impl Future>,
        count: usize,
    ) -> BTreeMap<usize, OwnerRead> {
        let mut reads = BTreeMap::new();
        while reads.len() < count {
            let current = self.reads();
            assert!(!current.is_empty(), "a refused read starts the next one");
            for read in current.values() {
                read.reply
                    .try_send(PartitionReadReply::Rejected(IggyError::NotPrimary))
                    .unwrap();
            }
            reads.extend(current);
            if reads.len() < count {
                assert!(futures::poll!(fetch.as_mut()).is_pending());
            }
        }
        assert_eq!(reads.len(), count);
        reads
    }

    /// The reads that the shard sent to the owner, by partition id.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "after its wait a fetch sends the owner only deferred polls, and any other frame fails the test"
    )]
    fn reads(&self) -> BTreeMap<usize, OwnerRead> {
        self.owner_frames()
            .into_iter()
            .map(|frame| match frame {
                LifecycleFrame::PartitionRead {
                    namespace,
                    read: PartitionRead::DeferredPoll(request),
                    reply,
                    ..
                } => (namespace.partition_id(), OwnerRead { request, reply }),
                _ => panic!("after its wait a fetch sends reads only"),
            })
            .collect()
    }
}

/// The frames of a fetch that its owner received at once.
#[derive(Default)]
struct OwnerWork {
    /// Each stored-offset read with the end of its hold.
    offsets: Vec<(StoredOffsets, u64)>,
    waits: Vec<(ReadinessWait, Sender<PartitionReadReply>)>,
    reads: BTreeMap<usize, OwnerRead>,
}

/// One read of a fetch, as its owner receives it.
struct OwnerRead {
    request: Box<DeferredPollRequest>,
    reply: Sender<PartitionReadReply>,
}

impl OwnerRead {
    /// The count, the start offset and the byte cap of the read.
    fn allotment(&self) -> (u32, u64, u32) {
        (
            self.request.args.count,
            self.request.args.value,
            self.request.options.max_bytes,
        )
    }

    fn answer(self, reply: PartitionReadReply) {
        self.reply
            .try_send(reply)
            .expect("the fetch awaits its read");
    }
}

/// The stored-offset read of a fetch, as its owner receives it.
struct StoredOffsets {
    reads: Vec<ConsumerOffsetRead>,
    reply: Sender<PartitionReadReply>,
}

impl StoredOffsets {
    /// Answers each read with the entry of `answers` for its partition.
    fn answer(self, mut answers: BTreeMap<usize, PartitionReadReply>) {
        let offsets = self
            .reads
            .iter()
            .map(|read| {
                answers
                    .remove(&read.namespace.partition_id())
                    .expect("each next target reads its stored offset")
            })
            .collect();
        self.reply
            .try_send(PartitionReadReply::ConsumerOffsets(offsets))
            .expect("the fetch awaits the stored offsets");
        assert!(
            answers.is_empty(),
            "only next targets read their stored offset"
        );
    }
}

/// The status of a reply frame.
fn reply_status(frame: &[u8]) -> u32 {
    const STATUS: usize = std::mem::offset_of!(ReplyHeader, status);
    u32::from_le_bytes(
        frame[STATUS..STATUS + size_of::<u32>()]
            .try_into()
            .expect("the reply holds a status"),
    )
}

/// `body` as a fetch request of the root session.
fn fetch_request(body: &[u8]) -> Message<RoutedRequestHeader> {
    request_with_code(FETCH_MESSAGES_CODE, body)
}

/// `body` as a request of the root session under the command `code`.
fn request_with_code(code: u32, body: &[u8]) -> Message<RoutedRequestHeader> {
    request_message(Operation::NonReplicated, CLIENT, SESSION, REQUEST, body).transmute_header(
        |old, header: &mut RoutedRequestHeader| {
            *header = old;
            let code = code.to_le_bytes();
            header.reserved[..code.len()].copy_from_slice(&code);
        },
    )
}

/// A fetch of `targets` by the plain consumer [`CONSUMER_ID`].
fn fetch_of(targets: Vec<FetchMessagesTarget>) -> FetchMessagesRequest {
    FetchMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        wait_us: WAIT_US,
        request_timeout_us: REQUEST_TIMEOUT_US,
        min_count: MIN_COUNT,
        count: COUNT,
        max_bytes: MAX_BYTES,
        auto_commit: false,
        targets,
    }
}

/// The offset key of [`CONSUMER_ID`] on `partition_id`.
fn offset_key(partition_id: usize) -> PollingConsumer {
    let consumer = usize::try_from(CONSUMER_ID).expect("the consumer id fits usize");
    PollingConsumer::Consumer(consumer, partition_id)
}

/// A ready target that holds `available` messages, without known bytes.
const fn ready(partition_id: u32, available: u64) -> ReadyTarget {
    ReadyTarget {
        partition_id,
        available,
        known_bytes: None,
    }
}

/// The owner reply of a read that served `fragments`, which hold
/// [`stored_batch_record`].
fn served(context: PartitionContext, fragments: PollFragments) -> PartitionReadReply {
    PartitionReadReply::Poll {
        context,
        empty_permit: None,
        fragments,
        current_offset: CURRENT_OFFSET,
        encryptor: None,
        next_offset: Some(u64::from(STORED_BATCH_MESSAGES)),
    }
}

fn whole(record: &Frozen<MESSAGE_ALIGN>) -> PollFragments {
    PollFragments::from_iter([Fragment::whole(record.clone())])
}

/// The sections of the fetch reply `frame`.
fn sections(frame: &[u8]) -> Vec<FetchMessagesSection<'_>> {
    FetchMessagesResponse::decode(&frame[size_of::<ReplyHeader>()..])
        .expect("the reply decodes")
        .sections
}

/// Asserts that a scrape of the metrics of `shard` holds the line `series`.
fn assert_scraped(shard: &TestShard, series: &str) {
    let mut registry = Registry::default();
    shard.metrics().register(&mut registry);
    let mut scrape = String::new();
    encode(&mut scrape, &registry).expect("the scrape encodes");
    assert!(
        scrape.lines().any(|line| line == series),
        "{series} is not in the scrape:\n{scrape}"
    );
}
