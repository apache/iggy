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
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each \
              step and drops the values that it does not check with `let _`"
)]

use super::{
    CREATE_REPLY_BUDGET, CompletionKey, CompletionRelays, commit_retention_truncate,
    committed_reply_commit, decode_relayed_truncation, forward_completion_message,
    handle_metadata_submit, relay_message, reports_for_itself, retention_truncate_request,
    submit_client_request_on_owner, submit_client_request_on_shard_zero,
};
use crate::dispatch::host::ServerHost;
use crate::dispatch::test_support::{
    FIRST_BOOT, SpyBus, TestShard, attach_root_session, create_one_partition, create_partitions_in,
    prepare_message, request_message, test_shard,
};
use crate::reply_frame::{build_deny_reply, build_reply_from_bytes};
use bytes::Bytes;
use configs::server::ServerConfig;
use configs::sharding::RECONCILE_PERIODIC_INTERVAL_MAX;
use consensus::{
    Consensus as _, MetadataHandle, PIPELINE_PREPARE_QUEUE_MAX, PlaneKind, TimeoutManager,
};
use futures::FutureExt as _;
use futures::channel::oneshot;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;

use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ReportClusterTransitionRequest, WireClusterAction, WirePlacementStep,
    WireStoreDuty,
};
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, ForwardCompletionHeader, GenericHeader, HEADER_SIZE, Operation,
    PrepareHeader, RoutedRequestHeader, StartViewChangeHeader, WireEncode, WireIdentifier,
    WireName, WireOptions,
};
use iggy_common::{IggyDuration, IggyError, TopicCreateOptions};
use journal::prepare_journal::PrepareJournal;
use message_bus::MessageBus as _;
use metadata::MetadataSubmitError;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::StateMachine as _;
use metadata::stm::consumer_group::{
    CompleteConsumerGroupRevocationRequest, ConsumerGroupOwnershipTransition,
    JoinConsumerGroupRequest, LeaveConsumerGroupRequest,
};
use metadata::stm::lifecycle::{
    CompleteLifecycleRequest, LIFECYCLE_COMPLETIONS_MAX, LifecycleCompletion,
};
use metadata::stm::stream::TruncatePartitionRequest;
use server_common::iobuf::Owned;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message};
use shard::shards_table::PartitionShards;
use shard::{
    LifecycleFrame, PartitionRead, PartitionReadReply, ShardFrame, ShardHost as _, shard_channel,
};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

/// Replica 1 of 3 in view 0, so replica 0 is the primary.
const BACKUP: u8 = 1;
const REPLICAS: u8 = 3;
const PRIMARY: u8 = 0;
const REPORTER: u16 = 3;
/// The completion arms do not read it.
const SESSION_TIMEOUT: Duration = Duration::from_secs(30);
/// The default `cluster.commit_busy_heartbeat_interval`.
const BROADCAST: Duration = Duration::from_millis(500);
/// Two broadcasts of [`BROADCAST`] and the 500 ms margin.
const RELAY_INTERVAL_MICROS: u64 = 1_500_000;
/// The bus time at which a backup first sees a completion.
const FIRST_SIGHT: u64 = 1_000_000;
/// The partition op that installed the fence or the owner.
const PARTITION_OP: u64 = 9;

/// Commit position of the frames below. Above zero on purpose: `0` is the
/// "promised nothing" answer, so a fixture at zero could not tell a
/// classified success from a rejected frame.
const COMMIT: u64 = 9;

/// A result-framed body: `[count][index][result]`, then the payload.
fn result_body(code: u32, payload: &[u8]) -> Bytes {
    let mut body = Vec::new();
    let count = u32::from(code != 0);
    body.extend_from_slice(&count.to_le_bytes());
    if count == 1 {
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&code.to_le_bytes());
    }
    body.extend_from_slice(payload);
    Bytes::from(body)
}

#[test]
fn given_a_metadata_transition_report_when_relayed_should_stage_only_the_reporters_own_vote() {
    let staged = ReportClusterTransitionRequest::MetadataStaged {
        operation_id: 20,
        node: 7,
        incarnation: 0x17,
    };
    assert!(reports_for_itself(&staged, 7));
    assert!(!reports_for_itself(&staged, 31));
    let cut = ReportClusterTransitionRequest::MetadataCut {
        operation_id: 20,
        source_epoch: 1,
        target_digest: 9,
        cut_view: 4,
    };
    let confirmed = ReportClusterTransitionRequest::MetadataConfirmed {
        operation_id: 20,
        target_epoch: 2,
        cut_op: 30,
    };
    assert!(reports_for_itself(&cut, 0));
    assert!(reports_for_itself(&confirmed, 31));
    for cleanup in [
        ReportClusterTransitionRequest::AbandonedDonorsReleased { operation_id: 20 },
        ReportClusterTransitionRequest::MetadataTransitionPruned { operation_id: 20 },
        ReportClusterTransitionRequest::ReleasedDiskRecorded {
            node: 0,
            incarnation: 0x10,
        },
        ReportClusterTransitionRequest::StoreReleaseDropped {
            node: 0,
            incarnation: 0x10,
        },
    ] {
        assert!(
            !reports_for_itself(&cleanup, 0),
            "only the primary itself proposes a cleanup"
        );
    }
}

/// The whole classification in one table: only a successful commit hands
/// the read gate a floor. Everything else stamps the primary's
/// `commit_max` into a frame that promised the caller nothing, and a floor
/// taken from one of those parks the caller's next read on a backup until
/// the budget expires.
#[test]
fn given_a_metadata_reply_when_classified_should_promise_only_a_committed_success() {
    let request = request_message(Operation::CreateStream, 42, 7, 3, &[]);

    let committed =
        build_reply_from_bytes(request.header(), 42, 7, COMMIT, &result_body(0, b"payload"))
            .into_generic();
    assert_eq!(
        committed_reply_commit(&committed),
        Some(COMMIT),
        "a committed success is the one frame that promises the caller its op"
    );

    for code in [
        IggyError::TransientNotCommitted.as_code(),
        IggyError::TransientNotAccepted.as_code(),
        IggyError::UserAlreadyExists.as_code(),
    ] {
        let rejected =
            build_reply_from_bytes(request.header(), 42, 7, COMMIT, &result_body(code, &[]))
                .into_generic();
        assert_eq!(
            committed_reply_commit(&rejected),
            None,
            "result code {code} mutated nothing, so it promises no read floor"
        );
    }

    let denied = build_deny_reply(
        request.header(),
        42,
        7,
        COMMIT,
        IggyError::Unauthorized.as_code(),
    )
    .into_generic();
    assert_eq!(
        committed_reply_commit(&denied),
        None,
        "a request-level denial names itself in `status` and commits nothing"
    );

    // Any non-`Reply` command stands in for the eviction frame, whose bytes
    // would otherwise cast cleanly as a `ReplyHeader`.
    assert_eq!(
        committed_reply_commit(&request.into_generic()),
        None,
        "only a `Reply` carries a commit position"
    );
}

/// The client whose `CreateTopic` the [`CreateFixture`] commits.
const CREATOR: u128 = 1;
/// The session that `prepare_message` stamps.
const CREATOR_SESSION: u64 = 1;
const CREATE_REQUEST: u64 = 2;
const CREATE_OP: u64 = 7;

/// Replica 0 of [`REPLICAS`] with one stream. The test owns the inbox of
/// every shard, so it plays the owner of every partition and decides when
/// a partition counts as built.
struct CreateFixture {
    shard: Rc<TestShard>,
    owner_inboxes: Vec<shard::Receiver<ShardFrame>>,
    create: CreateTopicWithAssignmentsRequest,
}

impl CreateFixture {
    /// One shard. `members` lists the nodes of each partition of the
    /// topic that [`Self::commit_create`] creates. An empty list is every
    /// node.
    fn new(bus: &SpyBus, inbox_capacity: usize, members: &[&[u8]]) -> Self {
        Self::with_owners(bus, &[inbox_capacity], members)
    }

    /// One shard for each entry of `inbox_capacities`.
    fn with_owners(bus: &SpyBus, inbox_capacities: &[usize], members: &[&[u8]]) -> Self {
        let mut shard = test_shard(bus, PRIMARY, REPLICAS, FIRST_BOOT);
        let (senders, owner_inboxes) = (0u16..)
            .zip(inbox_capacities)
            .map(|(owner, capacity)| {
                let (sender, inbox, _replies) = shard_channel(owner, *capacity, 1);
                (sender, inbox)
            })
            .unzip();
        shard.attach_senders(senders);
        let mux_stm = &shard.plane.metadata().mux_stm;
        mux_stm.users().ensure_root_user("iggy", "hash");
        attach_root_session(&shard, CREATOR, CREATOR_SESSION);
        mux_stm
            .update(prepare_message(
                Operation::CreateStream,
                CREATOR,
                1,
                &CreateStreamRequest {
                    name: WireName::new("stream").unwrap(),
                    options: WireOptions::empty(),
                }
                .to_bytes(),
            ))
            .unwrap();
        let replication_factor = members
            .first()
            .filter(|members| !members.is_empty())
            .map(|members| u32::try_from(members.len()).unwrap());
        let partitions: Vec<_> = (0u32..)
            .zip(members)
            .map(|(partition_id, members)| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: u64::from(partition_id) + 1,
                members: members.to_vec(),
            })
            .collect();
        let create = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::String(WireName::new("stream").unwrap()),
                partitions_count: u32::try_from(partitions.len()).unwrap(),
                name: WireName::new("topic").unwrap(),
                options: TopicCreateOptions {
                    replication_factor,
                    ..Default::default()
                }
                .to_wire()
                .unwrap(),
            },
            derived_options: WireOptions::empty(),
            partitions,
            initial_segments_count: 1,
        };
        Self {
            shard: Rc::new(shard),
            owner_inboxes,
            create,
        }
    }

    /// Commits the `CreateTopic` as request `request` of [`CREATOR`] at
    /// metadata op `op`, and returns the client request. Its reply is in
    /// the client table, as after a commit whose reply never reached the
    /// client, so the returned request gets that reply.
    fn commit_create(&self, request: u64, op: u64) -> Message<RoutedRequestHeader> {
        let metadata = self.shard.plane.metadata();
        let prepare = prepare_message(
            Operation::CreateTopicWithAssignments,
            CREATOR,
            request,
            &self.create.to_bytes(),
        )
        .transmute_header(|old, header: &mut PrepareHeader| {
            *header = old;
            header.op = op;
        });
        metadata::apply_committed_prepare(
            &*metadata.mux_stm,
            &metadata.client_table,
            true,
            |_| {},
            prepare,
        );
        request_message(
            Operation::CreateTopic,
            CREATOR,
            CREATOR_SESSION,
            request,
            &self.create.request.to_bytes(),
        )
    }

    /// The bus clock reading of a request that arrives now.
    fn arrived_now(&self) -> u64 {
        self.shard.bus.monotonic_micros()
    }

    /// The read that the owner of a new partition was asked: the
    /// partition, and the sender of the answer.
    fn asked(&self) -> Option<(IggyNamespace, shard::Sender<PartitionReadReply>)> {
        self.asked_on(0)
    }

    /// [`Self::asked`] for the shard `owner`.
    fn asked_on(&self, owner: u16) -> Option<(IggyNamespace, shard::Sender<PartitionReadReply>)> {
        match self.owner_inboxes[usize::from(owner)].try_recv().ok()? {
            ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                namespace,
                read: PartitionRead::Primary,
                reply,
                ..
            }) => Some((namespace, reply)),
            ShardFrame::Consensus { .. }
            | ShardFrame::Replica { .. }
            | ShardFrame::Lifecycle(_)
            | _ => panic!("only primary reads go to the owner"),
        }
    }
}

/// A create that committed late must answer its client before the client
/// stops waiting, so the reply budget ends the wait for an owner that
/// stays silent.
#[compio::test]
async fn given_committed_create_when_reply_budget_ends_should_reply_without_owner_answer() {
    const NOW: u64 = 100_000_000;
    const LEFT: Duration = Duration::from_secs(5);
    let bus = SpyBus::default();
    bus.monotonic.set(Some(NOW));
    // The read budget of the owner takes the first timer and never ends,
    // so only the reply budget can end the wait.
    let (_read_budget, held) = oneshot::channel();
    *bus.held_timer.borrow_mut() = Some(held);
    bus.instant_timers.set(true);
    let fixture = CreateFixture::new(&bus, 1, &[&[]]);
    let request = fixture.commit_create(CREATE_REQUEST, CREATE_OP);
    let spent = u64::try_from(CREATE_REPLY_BUDGET.saturating_sub(LEFT).as_micros()).unwrap();

    let reply = submit_client_request_on_owner(&fixture.shard, request, NOW - spent)
        .now_or_never()
        .expect("the reply budget ends the wait");

    assert!(
        fixture.asked().is_some(),
        "the owner was asked and did not answer"
    );
    assert_eq!(bus.sleeps.borrow().last(), Some(&LEFT));
    assert_eq!(committed_reply_commit(&reply.unwrap()), Some(CREATE_OP));
}

#[compio::test]
async fn given_committed_create_when_reply_budget_is_spent_should_reply_at_once() {
    const NOW: u64 = 100_000_000;
    let bus = SpyBus::default();
    bus.monotonic.set(Some(NOW));
    bus.frozen_timers.set(true);
    let fixture = CreateFixture::new(&bus, 1, &[&[]]);
    let request = fixture.commit_create(CREATE_REQUEST, CREATE_OP);
    let spent = u64::try_from(CREATE_REPLY_BUDGET.as_micros()).unwrap();

    let reply = submit_client_request_on_owner(&fixture.shard, request, NOW - spent)
        .now_or_never()
        .expect("no time is left for the wait");

    assert!(fixture.asked().is_none(), "no owner is asked");
    assert_eq!(committed_reply_commit(&reply.unwrap()), Some(CREATE_OP));
}

/// Sends the committed create again and plays the owner of its partition.
/// The reply must wait for `answer`, and then be the committed success.
async fn assert_reply_waits_for_owner(answer: PartitionReadReply) {
    let bus = SpyBus::default();
    // The answer of the owner ends the wait, never the read budget.
    bus.frozen_timers.set(true);
    let fixture = CreateFixture::new(&bus, 1, &[&[]]);
    let request = fixture.commit_create(CREATE_REQUEST, CREATE_OP);

    let mut reply = Box::pin(submit_client_request_on_owner(
        &fixture.shard,
        request,
        fixture.arrived_now(),
    ));
    assert!(
        futures::poll!(reply.as_mut()).is_pending(),
        "the reply waits for the owner of the new partition"
    );
    let (namespace, answer_to) = fixture.asked().expect("the owner is asked");
    assert_eq!(namespace, IggyNamespace::new(0, 0, 0));
    answer_to.try_send(answer).unwrap();

    assert_eq!(
        committed_reply_commit(&reply.await.unwrap()),
        Some(CREATE_OP)
    );
}

#[compio::test]
async fn given_committed_create_when_partition_is_unbuilt_should_hold_reply_until_insert() {
    assert_reply_waits_for_owner(PartitionReadReply::Primary {
        configuration_epoch: 0,
        view: 0,
        primary: PRIMARY,
    })
    .await;
}

/// The owner ends its hold with `NotFound` when it did not build the
/// partition in time. The create is committed all the same.
#[compio::test]
async fn given_committed_create_when_hold_ends_without_a_build_should_reply_success() {
    assert_reply_waits_for_owner(PartitionReadReply::NotFound).await;
}

#[compio::test]
async fn given_committed_create_when_node_stores_no_partition_should_reply_at_once() {
    let bus = SpyBus::default();
    let fixture = CreateFixture::new(&bus, 1, &[&[1, 2]]);
    let request = fixture.commit_create(CREATE_REQUEST, CREATE_OP);

    let reply = submit_client_request_on_owner(&fixture.shard, request, fixture.arrived_now())
        .now_or_never()
        .expect("no partition to wait for");

    assert_eq!(committed_reply_commit(&reply.unwrap()), Some(CREATE_OP));
    assert!(fixture.asked().is_none());
}

/// The second create of one topic name commits as a rejection. The
/// partition of the first create is still unbuilt, and is not waited for.
#[compio::test]
async fn given_failed_create_when_replying_should_not_wait() {
    let bus = SpyBus::default();
    let fixture = CreateFixture::new(&bus, 1, &[&[]]);
    fixture.commit_create(CREATE_REQUEST, CREATE_OP);
    let request = fixture.commit_create(CREATE_REQUEST + 1, CREATE_OP + 1);

    let reply = submit_client_request_on_owner(&fixture.shard, request, fixture.arrived_now())
        .now_or_never()
        .expect("a rejection waits for nothing")
        .unwrap();

    assert_eq!(reply.header().command, Command::Reply);
    assert_eq!(committed_reply_commit(&reply), None);
    assert!(fixture.asked().is_none());
}

/// An owner inbox with room for one frame takes the read of partition 0
/// and refuses the read of partition 1. The reply waits for the read that
/// the owner took, and for nothing else.
#[compio::test]
async fn given_committed_create_when_owner_inbox_refuses_a_read_should_wait_for_the_reads_it_took()
{
    let bus = SpyBus::default();
    bus.frozen_timers.set(true);
    let fixture = CreateFixture::new(&bus, 1, &[&[], &[]]);
    let request = fixture.commit_create(CREATE_REQUEST, CREATE_OP);

    let mut reply = Box::pin(submit_client_request_on_owner(
        &fixture.shard,
        request,
        fixture.arrived_now(),
    ));
    assert!(futures::poll!(reply.as_mut()).is_pending());
    let (namespace, answer_to) = fixture.asked().expect("the owner took one read");
    assert_eq!(namespace, IggyNamespace::new(0, 0, 0));
    answer_to
        .try_send(PartitionReadReply::Primary {
            configuration_epoch: 0,
            view: 0,
            primary: PRIMARY,
        })
        .unwrap();

    assert_eq!(
        committed_reply_commit(&reply.await.unwrap()),
        Some(CREATE_OP)
    );
    assert!(fixture.asked().is_none());
}

/// The inbox of the owner of partition 0 has room for one frame, so it
/// refuses the read of its next partition. The partitions of the other
/// owner come after that refusal too, and the reply must wait for them.
#[compio::test]
async fn given_committed_create_when_one_owner_inbox_refuses_should_wait_for_the_other_owner() {
    const PARTITIONS: usize = 8;
    let placement = PartitionShards::new(2, false);
    let owner_of = |partition: usize| placement.shard_for(&IggyNamespace::new(0, 0, partition));
    let full = owner_of(0);
    let roomy = 1 - full;
    let mut inbox_capacities = [PARTITIONS; 2];
    inbox_capacities[usize::from(full)] = 1;
    let refused = (1..PARTITIONS)
        .find(|partition| owner_of(*partition) == full)
        .expect("the full owner has a second partition");
    let roomy_partitions: Vec<_> = (0..PARTITIONS)
        .filter(|partition| owner_of(*partition) == roomy)
        .collect();
    assert!(
        roomy_partitions.last().is_some_and(|last| *last > refused),
        "a partition of the other owner follows the refusal"
    );
    let bus = SpyBus::default();
    bus.frozen_timers.set(true);
    let every_node: &[u8] = &[];
    let fixture = CreateFixture::with_owners(&bus, &inbox_capacities, &[every_node; PARTITIONS]);
    assert_eq!(fixture.shard.partition_shards(), placement);
    let request = fixture.commit_create(CREATE_REQUEST, CREATE_OP);

    let mut reply = Box::pin(submit_client_request_on_owner(
        &fixture.shard,
        request,
        fixture.arrived_now(),
    ));
    assert!(futures::poll!(reply.as_mut()).is_pending());
    let (taken, answer_to) = fixture
        .asked_on(full)
        .expect("the full owner took one read");
    assert_eq!(taken, IggyNamespace::new(0, 0, 0));
    let primary = || PartitionReadReply::Primary {
        configuration_epoch: 0,
        view: 0,
        primary: PRIMARY,
    };
    answer_to.try_send(primary()).unwrap();
    let asked: Vec<_> = std::iter::from_fn(|| fixture.asked_on(roomy)).collect();
    assert_eq!(
        asked
            .iter()
            .map(|(namespace, _)| *namespace)
            .collect::<Vec<_>>(),
        roomy_partitions
            .iter()
            .map(|partition| IggyNamespace::new(0, 0, *partition))
            .collect::<Vec<_>>(),
        "every partition of the other owner is asked"
    );
    assert!(
        futures::poll!(reply.as_mut()).is_pending(),
        "the reply waits for the other owner"
    );
    for (_, answer_to) in asked {
        answer_to.try_send(primary()).unwrap();
    }

    assert_eq!(
        committed_reply_commit(&reply.await.unwrap()),
        Some(CREATE_OP)
    );
}

fn lifecycle_batch(metadata_op: u64) -> CompleteLifecycleRequest {
    CompleteLifecycleRequest::new(
        metadata_op,
        0,
        vec![LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op: PARTITION_OP,
        }],
    )
    .expect("one completion with an op is a well-formed batch")
}

fn revocation(
    transition: &ConsumerGroupOwnershipTransition,
) -> CompleteConsumerGroupRevocationRequest {
    CompleteConsumerGroupRevocationRequest {
        stream_id: WireIdentifier::numeric(transition.stream_id),
        topic_id: WireIdentifier::numeric(transition.topic_id),
        partition_id: transition.partition_id,
        installation: transition.installation,
        partition_op: PARTITION_OP,
    }
}

/// Deletes the topic of [`create_one_partition`], so that a lifecycle
/// intent waits for its partition, and returns the op of that intent.
fn pending_delete_intent(shard: &TestShard) -> u64 {
    create_one_partition(shard);
    let mux = &shard.plane.metadata().mux_stm;
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    let applied = mux
        .update(prepare_message(
            Operation::DeleteTopic,
            1,
            3,
            &delete.to_bytes(),
        ))
        .expect("the delete applies");
    assert_eq!(applied.code, 0);
    let intents = mux.streams().pending_lifecycles();
    assert_eq!(intents.len(), 1, "the delete waits for its partition");
    intents[0].context.metadata_op
}

/// Two groups on the only partition of [`create_one_partition`], each
/// waiting for its first owner.
fn two_pending_revocations(shard: &TestShard) -> Vec<ConsumerGroupOwnershipTransition> {
    create_one_partition(shard);
    let mux = &shard.plane.metadata().mux_stm;
    for (group_id, client_id) in [(0, 41), (1, 42)] {
        let create = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: WireName::new(format!("group-{group_id}")).expect("a short name"),
        };
        let join = JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(group_id),
            client_id,
            session: 1,
        };
        for prepare in [
            prepare_message(
                Operation::CreateConsumerGroup,
                client_id,
                1,
                &create.to_bytes(),
            ),
            prepare_message(Operation::JoinConsumerGroup, client_id, 2, &join.to_bytes()),
        ] {
            assert_eq!(mux.update(prepare).expect("the group op applies").code, 0);
        }
    }
    let pending = mux.streams().consumer_group_pending_revocations();
    assert_eq!(pending.len(), 2, "each group waits for its first owner");
    pending
}

/// The relay map of a node at [`BROADCAST`].
fn relay_map() -> Rc<RefCell<CompletionRelays>> {
    Rc::new(RefCell::new(CompletionRelays::new(BROADCAST)))
}

/// Hands shard 0 a reconciler's lifecycle submit at bus time `now`, and
/// returns the receiver of its answer.
fn start_lifecycle_submit(
    shard: &Rc<TestShard>,
    bus: &SpyBus,
    completion_relays: &Rc<RefCell<CompletionRelays>>,
    now: u64,
    request: &CompleteLifecycleRequest,
) -> shard::Receiver<bool> {
    bus.realtime.set(Some(now));
    let (reply, answer) = shard::channel::<bool>(1);
    handle_metadata_submit(
        Rc::clone(shard),
        shard::MetadataSubmit::CompleteLifecycle {
            request: request.clone(),
            reporter: REPORTER,
            reply,
        },
        &Rc::default(),
        SESSION_TIMEOUT,
        completion_relays,
    );
    answer
}

/// Runs a reconciler's lifecycle submit on shard 0 at bus time `now`. Every
/// wait before the answer resolves at once.
async fn submit_lifecycle(
    shard: &Rc<TestShard>,
    bus: &SpyBus,
    completion_relays: &Rc<RefCell<CompletionRelays>>,
    now: u64,
    request: &CompleteLifecycleRequest,
) -> bool {
    bus.instant_timers.set(true);
    start_lifecycle_submit(shard, bus, completion_relays, now, request)
        .recv()
        .await
        .expect("the submit answers")
}

/// Runs a reconciler's lifecycle submit on shard 0 at bus time `now`, and
/// checks that `case` waits and sends no answer until the test ends the
/// wait.
async fn submit_lifecycle_and_end_wait(
    shard: &Rc<TestShard>,
    bus: &SpyBus,
    completion_relays: &Rc<RefCell<CompletionRelays>>,
    now: u64,
    request: &CompleteLifecycleRequest,
    case: &str,
) -> bool {
    let end_wait = hold_next_sleep(bus);
    let answer = start_lifecycle_submit(shard, bus, completion_relays, now, request);
    assert_waits(bus, &answer, case).await;
    let _ = end_wait.send(());
    answer.recv().await.expect("the submit answers")
}

/// Holds the next sleep on `bus` until the returned sender fires.
fn hold_next_sleep(bus: &SpyBus) -> oneshot::Sender<()> {
    let (end_wait, wait) = oneshot::channel();
    bus.held_timer.replace(Some(wait));
    end_wait
}

/// Lets a started submit run, and checks that `case` sleeps on the held
/// timer and sent no answer yet. A submit that did not run yet fails the
/// second check.
async fn assert_waits(bus: &SpyBus, answer: &shard::Receiver<bool>, case: &str) {
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        answer.try_recv().ok(),
        None,
        "{case} sends no answer before the wait ends"
    );
    assert!(bus.held_timer.borrow().is_none(), "{case} waits");
}

/// Checks that `case`, a primary that stays behind, refuses the batch and
/// answers after one relay interval, checked every consensus tick.
async fn assert_stays_behind_for_one_interval(
    shard: &Rc<TestShard>,
    bus: &SpyBus,
    request: &CompleteLifecycleRequest,
    case: &str,
) {
    assert_eq!(
        shard
            .plane
            .metadata()
            .submit_complete_lifecycle_in_process(request.clone(), REPORTER)
            .await,
        Err(MetadataSubmitError::NotCaughtUp),
        "{case} is not caught up"
    );
    assert!(
        submit_lifecycle(shard, bus, &relay_map(), FIRST_SIGHT, request).await,
        "{case} asks the reporter for its next report"
    );
    let sleeps = bus.sleeps.take();
    assert!(
        sleeps
            .iter()
            .all(|sleep| *sleep <= shard::CONSENSUS_TICK_INTERVAL),
        "{case} is checked every consensus tick, slept {sleeps:?}"
    );
    assert_eq!(
        sleeps.iter().sum::<Duration>(),
        Duration::from_micros(RELAY_INTERVAL_MICROS),
        "{case} answers after one relay interval"
    );
}

/// Runs a reconciler's revocation submit on shard 0 at bus time `now`.
async fn submit_revocation(
    shard: &Rc<TestShard>,
    bus: &SpyBus,
    completion_relays: &Rc<RefCell<CompletionRelays>>,
    now: u64,
    transition: &ConsumerGroupOwnershipTransition,
) -> Option<u64> {
    bus.realtime.set(Some(now));
    let (reply, commit) = shard::channel::<Option<u64>>(1);
    handle_metadata_submit(
        Rc::clone(shard),
        shard::MetadataSubmit::CompleteRevocation {
            stream_id: transition.stream_id,
            topic_id: transition.topic_id,
            partition_id: transition.partition_id,
            installation: transition.installation,
            partition_op: PARTITION_OP,
            reply,
        },
        &Rc::default(),
        SESSION_TIMEOUT,
        completion_relays,
    );
    commit.recv().await.expect("the submit answers")
}

/// Hands shard 0 the relay of a backup at bus time `now`, and lets the arm
/// run to its first suspension.
async fn receive_relay(
    shard: &Rc<TestShard>,
    bus: &SpyBus,
    completion_relays: &Rc<RefCell<CompletionRelays>>,
    now: u64,
    key: CompletionKey,
    body: &[u8],
) {
    bus.realtime.set(Some(now));
    handle_metadata_submit(
        Rc::clone(shard),
        shard::MetadataSubmit::ForwardedCompletion(forward_completion_message(
            1, 0, BACKUP, key, body,
        )),
        &Rc::default(),
        SESSION_TIMEOUT,
        completion_relays,
    );
    compio::time::sleep(Duration::from_millis(1)).await;
}

/// Every frame the backup sent, parsed the way the primary's router parses it.
fn relays(bus: &SpyBus) -> Vec<(u8, Message<ForwardCompletionHeader>)> {
    bus.replica_sends
        .borrow()
        .iter()
        .map(|(target, frame)| {
            let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(frame.len());
            owned.as_mut_slice().copy_from_slice(frame);
            let relay = Message::<GenericHeader>::try_from(owned)
                .and_then(Message::try_into_typed::<ForwardCompletionHeader>)
                .expect("a relay is a sealed and valid forward completion");
            (*target, relay)
        })
        .collect()
}

#[compio::test]
async fn given_normal_backup_when_completion_stays_pending_should_relay_it_once_per_interval() {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let completion_relays = relay_map();
    // The last submit runs on a clock that went back, which counts as due.
    for (now, relayed) in [
        (FIRST_SIGHT, 0),
        (FIRST_SIGHT + RELAY_INTERVAL_MICROS - 1, 0),
        (FIRST_SIGHT + RELAY_INTERVAL_MICROS, 1),
        (FIRST_SIGHT + 2 * RELAY_INTERVAL_MICROS - 1, 1),
        (FIRST_SIGHT + 2 * RELAY_INTERVAL_MICROS, 2),
        (FIRST_SIGHT, 3),
    ] {
        submit_lifecycle(&shard, &bus, &completion_relays, now, &request).await;
        assert_eq!(
            bus.replica_sends.borrow().len(),
            relayed,
            "relays sent by {now} us"
        );
    }
    for (target, relay) in relays(&bus) {
        assert_eq!(target, PRIMARY, "a relay goes to the primary of the view");
        assert_eq!(relay.header().operation, Operation::CompleteLifecycle);
        assert_eq!(relay.header().reporter, REPORTER);
        assert_eq!(relay.header().replica, BACKUP);
        assert_eq!(
            relay.body(),
            &request.to_bytes()[..],
            "the body is the op body"
        );
    }
}

/// A relay commits nothing, so only the answer wakes the reporter before
/// its periodic pass. A backup answers once the batch may relay again. An
/// earlier answer would make the reporter and shard 0 spin.
#[compio::test]
async fn given_normal_backup_when_lifecycle_batch_is_submitted_should_wake_the_reporter_once_its_relay_is_due()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let completion_relays = relay_map();
    for (now, relayed) in [(FIRST_SIGHT, 0), (FIRST_SIGHT + RELAY_INTERVAL_MICROS, 1)] {
        let case = format!("the submit at {now} us");
        assert!(
            submit_lifecycle_and_end_wait(&shard, &bus, &completion_relays, now, &request, &case)
                .await,
            "{case} asks the reporter for its next report"
        );
        assert_eq!(
            bus.replica_sends.borrow().len(),
            relayed,
            "relays sent by {now} us"
        );
    }
    assert_eq!(
        *bus.sleeps.borrow(),
        [Duration::from_micros(RELAY_INTERVAL_MICROS); 2],
        "each answer waits until the batch may relay again"
    );
}

/// Nothing wakes the reporter when a view change ends, so a node in a view
/// change answers after one relay interval.
#[compio::test]
async fn given_node_in_view_change_when_lifecycle_batch_is_submitted_should_wake_the_reporter_after_one_interval()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let metadata = shard.plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    for _ in 0..TimeoutManager::NORMAL_HEARTBEAT_TICKS {
        consensus.tick_clock().advance();
        consensus.tick(PlaneKind::Metadata);
    }
    let vote = Message::<StartViewChangeHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = consensus.cluster();
            header.group = consensus.group();
            header.view = 1;
            header.replica = PRIMARY;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.seal();
        },
    );
    consensus.handle_start_view_change(PlaneKind::Metadata, vote.header());
    assert!(
        !consensus.is_normal(),
        "a quorum of votes starts a view change"
    );
    assert_eq!(
        metadata
            .submit_complete_lifecycle_in_process(request.clone(), REPORTER)
            .await,
        Err(MetadataSubmitError::NotPrimary)
    );
    let case = "a NotPrimary refusal";
    assert!(
        submit_lifecycle_and_end_wait(&shard, &bus, &relay_map(), FIRST_SIGHT, &request, case)
            .await,
        "{case} asks the reporter for its next report"
    );
    assert_eq!(
        *bus.sleeps.borrow(),
        [Duration::from_micros(RELAY_INTERVAL_MICROS)],
        "{case} waits one relay interval"
    );
}

/// A view change cancels the batch in the pipeline of the old primary. The
/// batch may never commit, and then no commit wakes the reporter.
#[compio::test]
async fn given_primary_when_view_change_cancels_lifecycle_batch_should_wake_the_reporter_after_one_interval()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    let end_wait = hold_next_sleep(&bus);
    let answer = start_lifecycle_submit(&shard, &bus, &relay_map(), FIRST_SIGHT, &request);
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "the test shard has no journal, so the batch waits for its quorum"
    );
    // Drops the reply sender of the batch, as a view change does.
    consensus.clear_pipeline();
    let case = "a canceled batch";
    assert_waits(&bus, &answer, case).await;
    let _ = end_wait.send(());
    assert!(
        answer.recv().await.expect("the submit answers"),
        "{case} asks the reporter for its next report"
    );
    assert_eq!(
        *bus.sleeps.borrow(),
        [Duration::from_micros(RELAY_INTERVAL_MICROS)],
        "{case} waits one relay interval"
    );
}

/// A restarted primary lags until its recovered suffix commits again, and
/// a primary lags while it applies ops that it knows committed. The commit
/// that ends the lag finds the batch in flight, so only the answer can
/// wake the reporter.
#[compio::test]
async fn given_lagging_primary_when_lifecycle_batch_is_submitted_should_wake_the_reporter_once_it_caught_up()
 {
    const LAGGING_TICKS: usize = 3;
    let tick = shard::CONSENSUS_TICK_INTERVAL;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    let lagging_op = consensus.commit_min() + 1;
    consensus.set_recovery_barrier(lagging_op);
    assert_eq!(
        consensus.commit_min(),
        consensus.commit_max(),
        "only the recovery barrier holds the primary back"
    );
    assert_stays_behind_for_one_interval(
        &shard,
        &bus,
        &request,
        "a primary behind its recovery barrier",
    )
    .await;
    consensus.advance_commit_max(lagging_op);
    assert_stays_behind_for_one_interval(
        &shard,
        &bus,
        &request,
        "a primary that applies committed ops",
    )
    .await;

    let mut end_tick = hold_next_sleep(&bus);
    let answer = start_lifecycle_submit(&shard, &bus, &relay_map(), FIRST_SIGHT, &request);
    for lagged in 0..=LAGGING_TICKS {
        assert_waits(
            &bus,
            &answer,
            &format!("a primary that lagged for {lagged} ticks"),
        )
        .await;
        if lagged == LAGGING_TICKS {
            consensus.advance_commit_min(lagging_op);
        }
        let _ = end_tick.send(());
        end_tick = hold_next_sleep(&bus);
    }
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        answer.try_recv().ok(),
        Some(true),
        "the answer comes one tick after the primary caught up"
    );
    assert_eq!(
        *bus.sleeps.borrow(),
        [tick; LAGGING_TICKS + 1],
        "a lagging primary is checked once per tick until it caught up"
    );
}

/// While a batch of the reporter waits in the pipeline, the primary
/// refuses its next one, and the commit of the first wakes the reporter.
/// A `true` answer would make the reporter submit into the same refusal.
#[compio::test]
async fn given_reporter_batch_in_primary_pipeline_when_reporter_submits_again_should_not_wake_the_reporter()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    start_lifecycle_submit(&shard, &bus, &relay_map(), FIRST_SIGHT, &request);
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        shard
            .plane
            .metadata()
            .submit_complete_lifecycle_in_process(request.clone(), REPORTER)
            .await,
        Err(MetadataSubmitError::InProgress)
    );

    let answer = start_lifecycle_submit(&shard, &bus, &relay_map(), FIRST_SIGHT, &request);
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        answer.try_recv().ok(),
        Some(false),
        "an InProgress refusal answers false at once"
    );
    assert!(
        bus.sleeps.borrow().is_empty(),
        "an InProgress refusal does not wait"
    );
}

#[compio::test]
async fn given_invalid_lifecycle_batch_when_committed_should_not_wake_the_reporter() {
    const SINGLE_REPLICA: u8 = 1;
    const WRONG_STREAM: u32 = 1;
    let directory = tempfile::tempdir().expect("create the metadata journal directory");
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, PRIMARY, SINGLE_REPLICA, FIRST_BOOT);
    shard.plane.metadata_mut().journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .expect("open the metadata journal"),
    );
    let shard = Rc::new(shard);
    let metadata_op = pending_delete_intent(&shard);
    let mut request = lifecycle_batch(metadata_op);
    request.stream_id = WRONG_STREAM;
    let metadata = shard.plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    let before_commit = consensus.commit_min();

    let answer = start_lifecycle_submit(&shard, &bus, &relay_map(), FIRST_SIGHT, &request);
    assert!(
        !answer.recv().await.expect("the committed batch answers"),
        "a committed batch rejected during apply must not wake the reporter"
    );
    assert_eq!(consensus.commit_min(), before_commit + 1);
    assert_eq!(consensus.pipeline_len(), 0);
    assert!(metadata.mux_stm.streams().lifecycle_pending(metadata_op));
    assert!(bus.sleeps.borrow().is_empty());
}

/// The committed truncation watermark of `namespace`, next to the
/// incarnation that holds it.
fn committed_truncation(shard: &TestShard, namespace: IggyNamespace) -> (u64, u64) {
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(namespace, |partition| {
            (partition.created_revision, partition.deleted_up_to_offset)
        })
        .expect("the partition is committed")
}

#[compio::test]
async fn given_a_retention_decision_when_this_node_leads_metadata_should_commit_each_offset_once() {
    const SINGLE_REPLICA: u8 = 1;
    const DECIDED: u64 = 9;
    let directory = tempfile::tempdir().expect("create the metadata journal directory");
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, PRIMARY, SINGLE_REPLICA, FIRST_BOOT);
    shard.plane.metadata_mut().journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .expect("open the metadata journal"),
    );
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    let (created_revision, untrimmed) = committed_truncation(&shard, namespace);
    assert_eq!(untrimmed, 0);
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    let before_commit = consensus.commit_min();

    handle_metadata_submit(
        Rc::clone(&shard),
        shard::MetadataSubmit::RetentionTruncate {
            namespace,
            created_revision,
            up_to_offset: Some(DECIDED),
        },
        &Rc::default(),
        SESSION_TIMEOUT,
        &relay_map(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while committed_truncation(&shard, namespace).1 != DECIDED {
        assert!(
            std::time::Instant::now() < deadline,
            "the truncation did not commit"
        );
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(consensus.commit_min(), before_commit + 1);

    // What the watermark covers, and a decision read from another
    // incarnation, propose nothing.
    for (revision, up_to_offset) in [
        (created_revision, DECIDED),
        (created_revision, DECIDED - 1),
        (created_revision + 1, DECIDED + 1),
    ] {
        assert_eq!(
            commit_retention_truncate(&shard, namespace, revision, up_to_offset).await,
            None
        );
    }
    assert_eq!(consensus.commit_min(), before_commit + 1);
    assert_eq!(committed_truncation(&shard, namespace).1, DECIDED);

    assert_eq!(
        commit_retention_truncate(&shard, namespace, created_revision, DECIDED + 1).await,
        Some(Ok(true))
    );
    assert_eq!(committed_truncation(&shard, namespace).1, DECIDED + 1);
    assert_eq!(consensus.commit_min(), before_commit + 2);

    // A truncation that commits as a rejection is not reported as applied.
    let other_incarnation = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        up_to_offset: DECIDED + 2,
        delete_first_offset: false,
        expected_history: Some(created_revision + 1),
    };
    assert_eq!(
        shard
            .plane
            .metadata()
            .submit_truncate_partition_in_process(&other_incarnation)
            .await,
        Ok(false)
    );
    assert_eq!(committed_truncation(&shard, namespace).1, DECIDED + 1);
}

#[compio::test]
async fn given_a_retention_decision_when_building_its_truncation_should_bind_it_to_the_incarnation()
{
    let bus = SpyBus::default();
    let shard = test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT);
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);

    let request = retention_truncate_request(
        shard.plane.metadata().mux_stm.streams(),
        namespace,
        created_revision,
        9,
    )
    .expect("the watermark is below the decision");

    assert_eq!(request.up_to_offset, 9);
    assert_eq!(request.partition_id as usize, namespace.partition_id());
    assert_eq!(
        request.expected_history,
        Some(created_revision),
        "a partition recreated before the commit must not be truncated"
    );
}

#[compio::test]
async fn given_a_full_primary_pipeline_when_a_retention_decision_arrives_should_refuse_it() {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);
    let metadata = shard.plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    for up_to_offset in (1..).take(PIPELINE_PREPARE_QUEUE_MAX) {
        assert!(
            commit_retention_truncate(&shard, namespace, created_revision, up_to_offset)
                .now_or_never()
                .is_none(),
            "the truncation stays in the pipeline without a journal or quorum"
        );
    }
    assert!(consensus.pipeline_is_full());

    assert_eq!(
        commit_retention_truncate(&shard, namespace, created_revision, u64::MAX).await,
        Some(Err(MetadataSubmitError::PipelineFull))
    );
    assert_eq!(consensus.pipeline_len(), PIPELINE_PREPARE_QUEUE_MAX);
}

/// Every voter reports each partition it trimmed in the same cleaner pass,
/// more at once than the metadata pipeline holds. The primary commits them a
/// few at a time and queues the rest instead of refusing them.
#[compio::test]
async fn given_more_retention_starts_than_the_pipeline_holds_when_they_arrive_together_should_queue_the_rest()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let reports = PIPELINE_PREPARE_QUEUE_MAX + 8;
    let namespaces = create_partitions_in(
        &shard.plane.metadata().mux_stm,
        u32::try_from(reports).unwrap(),
    );
    // A cluster transition report waits for the first op of the view.
    let (created_revision, _) = committed_truncation(&shard, namespaces[0]);
    assert!(
        commit_retention_truncate(&shard, namespaces[0], created_revision, 1)
            .now_or_never()
            .is_none()
    );
    for &namespace in &namespaces {
        let (incarnation, _) = committed_truncation(&shard, namespace);
        handle_metadata_submit(
            Rc::clone(&shard),
            shard::MetadataSubmit::ReportClusterTransition(
                ReportClusterTransitionRequest::RetentionStart {
                    namespace: namespace.inner(),
                    incarnation,
                    configuration_epoch: 0,
                    node: PRIMARY,
                    start_offset: 20,
                    metadata_op: 0,
                },
            ),
            &Rc::default(),
            SESSION_TIMEOUT,
            &relay_map(),
        );
    }
    for _ in 0..reports {
        compio::time::sleep(Duration::from_millis(1)).await;
    }

    assert_eq!(
        pipeline_len(&shard),
        1 + shard::retention_starts::RETENTION_START_DRAINS
    );
    let mut queued = 0;
    while shard.next_queued_retention_start().is_some() {
        queued += 1;
    }
    assert_eq!(
        queued,
        reports - shard::retention_starts::RETENTION_START_DRAINS
    );
}

/// A primary that has committed nothing in its view refuses a cluster
/// transition report only for now. The retention start waits in the queue
/// for the next tick instead of clearing the queue.
#[compio::test]
async fn given_a_primary_not_caught_up_when_a_retention_start_arrives_should_keep_it_queued() {
    let bus = SpyBus::default();
    bus.frozen_timers.set(true);
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (incarnation, _) = committed_truncation(&shard, namespace);
    let report = retention_start(namespace, incarnation, 20);

    hand_retention_start(&shard, report);
    compio::time::sleep(Duration::from_millis(1)).await;

    assert_eq!(*bus.sleeps.borrow(), [shard::CONSENSUS_TICK_INTERVAL]);
    assert_eq!(shard.next_queued_retention_start(), Some(report));
}

#[compio::test]
async fn given_a_full_metadata_pipeline_when_a_retention_start_arrives_should_keep_it_queued() {
    let bus = SpyBus::default();
    bus.frozen_timers.set(true);
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (incarnation, _) = committed_truncation(&shard, namespace);
    for up_to_offset in (1..).take(PIPELINE_PREPARE_QUEUE_MAX) {
        assert!(
            commit_retention_truncate(&shard, namespace, incarnation, up_to_offset)
                .now_or_never()
                .is_none()
        );
    }
    let report = retention_start(namespace, incarnation, 20);

    hand_retention_start(&shard, report);
    compio::time::sleep(Duration::from_millis(1)).await;

    assert_eq!(shard.next_queued_retention_start(), Some(report));
}

/// A voter retracts the start it reported while the primary still submits
/// that start. The applied record does not hold the start yet, so the
/// retraction changes nothing there, but it must commit after the start.
#[compio::test]
async fn given_a_start_being_submitted_when_its_voter_retracts_it_should_queue_the_retraction_behind_it()
 {
    let bus = SpyBus::default();
    bus.frozen_timers.set(true);
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (incarnation, _) = committed_truncation(&shard, namespace);
    // A cluster transition report waits for the first op of the view.
    assert!(
        commit_retention_truncate(&shard, namespace, incarnation, 1)
            .now_or_never()
            .is_none()
    );
    let start = retention_start(namespace, incarnation, 20);
    let retraction = retention_start(namespace, incarnation, 0);
    hand_retention_start(&shard, start);
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(pipeline_len(&shard), 2, "the start waits for its commit");

    hand_retention_start(&shard, retraction);
    compio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(pipeline_len(&shard), 2, "one report of a voter at a time");
    shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus")
        .clear_pipeline();
    compio::time::sleep(Duration::from_millis(1)).await;

    assert_eq!(
        shard.next_queued_retention_start(),
        Some(retraction),
        "the start a view change dropped does not overtake the retraction"
    );
}

/// The walk only names a floor. Shard 0 prepares nothing for a floor that
/// its voters have not repeated since it became ready.
#[compio::test]
async fn given_a_floor_its_voters_did_not_repeat_when_shard_zero_is_asked_to_propose_it_should_prepare_nothing()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (incarnation, _) = committed_truncation(&shard, namespace);
    let streams = shard.plane.metadata().mux_stm.streams();
    for (node, op) in (0..REPLICAS).zip(10..) {
        streams.seed_cluster_report(
            ReportClusterTransitionRequest::RetentionStart {
                namespace: namespace.inner(),
                incarnation,
                configuration_epoch: 0,
                node,
                start_offset: 20,
                metadata_op: 0,
            },
            op,
        );
    }

    handle_metadata_submit(
        Rc::clone(&shard),
        shard::MetadataSubmit::RetentionTruncate {
            namespace,
            created_revision: incarnation,
            up_to_offset: None,
        },
        &Rc::default(),
        SESSION_TIMEOUT,
        &relay_map(),
    );
    compio::time::sleep(Duration::from_millis(1)).await;

    assert_eq!(pipeline_len(&shard), 0);
}

/// The retention start of `start_offset` that this node reports as a voter.
fn retention_start(
    namespace: IggyNamespace,
    incarnation: u64,
    start_offset: u64,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::RetentionStart {
        namespace: namespace.inner(),
        incarnation,
        configuration_epoch: 0,
        node: PRIMARY,
        start_offset,
        metadata_op: 0,
    }
}

/// Hands shard 0 a retention start that its cleaner reported.
fn hand_retention_start(shard: &Rc<TestShard>, report: ReportClusterTransitionRequest) {
    handle_metadata_submit(
        Rc::clone(shard),
        shard::MetadataSubmit::ReportClusterTransition(report),
        &Rc::default(),
        SESSION_TIMEOUT,
        &relay_map(),
    );
}

#[compio::test]
async fn given_a_retention_decision_when_this_node_is_a_metadata_backup_should_commit_nothing() {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);

    assert_eq!(
        commit_retention_truncate(&shard, namespace, created_revision, 9).await,
        Some(Err(MetadataSubmitError::NotPrimary))
    );

    assert_eq!(committed_truncation(&shard, namespace).1, 0);
    assert!(
        bus.replica_sends.borrow().is_empty(),
        "a refused proposal relays nothing, so a relayed decision takes one hop"
    );
}

/// The body a backup relays for a retention decision.
fn retention_truncation(
    namespace: IggyNamespace,
    created_revision: u64,
    up_to_offset: u64,
) -> TruncatePartitionRequest {
    TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(u32::try_from(namespace.stream_id()).unwrap()),
        topic_id: WireIdentifier::numeric(u32::try_from(namespace.topic_id()).unwrap()),
        partition_id: u32::try_from(namespace.partition_id()).unwrap(),
        up_to_offset,
        delete_first_offset: false,
        expected_history: Some(created_revision),
    }
}

/// Hands shard 0 the retention decision of a partition primary on this
/// node, and lets the arm run to its first suspension.
async fn submit_retention_decision(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    created_revision: u64,
    up_to_offset: u64,
) {
    handle_metadata_submit(
        Rc::clone(shard),
        shard::MetadataSubmit::RetentionTruncate {
            namespace,
            created_revision,
            up_to_offset: Some(up_to_offset),
        },
        &Rc::default(),
        SESSION_TIMEOUT,
        &relay_map(),
    );
    compio::time::sleep(Duration::from_millis(1)).await;
}

/// Hands shard 0 the retention truncation that a backup relayed, and lets
/// the arm run to its first suspension.
async fn receive_retention_relay(shard: &Rc<TestShard>, request: &TruncatePartitionRequest) {
    handle_metadata_submit(
        Rc::clone(shard),
        shard::MetadataSubmit::ForwardedCompletion(relay_message(
            1,
            0,
            BACKUP,
            Operation::TruncatePartition,
            0,
            &request.to_bytes(),
        )),
        &Rc::default(),
        SESSION_TIMEOUT,
        &relay_map(),
    );
    compio::time::sleep(Duration::from_millis(1)).await;
}

/// Applies `request` to the committed state of `shard`, as replication
/// from the primary does.
fn apply_truncation(shard: &TestShard, request: &TruncatePartitionRequest) {
    let applied = shard
        .plane
        .metadata()
        .mux_stm
        .update(prepare_message(
            Operation::TruncatePartition,
            0,
            1,
            &request.to_bytes(),
        ))
        .expect("the truncation applies");
    assert_eq!(applied.code, 0);
}

/// How many of the frames this node sent to replicas are relays.
fn relays_sent(bus: &SpyBus) -> usize {
    bus.replica_sends
        .borrow()
        .iter()
        .filter(|(_, frame)| {
            let mut owned = Owned::<MESSAGE_ALIGN>::zeroed(frame.len());
            owned.as_mut_slice().copy_from_slice(frame);
            Message::<GenericHeader>::try_from(owned)
                .is_ok_and(|message| message.header().command == Command::ForwardCompletion)
        })
        .count()
}

fn pipeline_len(shard: &TestShard) -> usize {
    shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus")
        .pipeline_len()
}

#[compio::test]
async fn given_a_retention_decision_when_this_node_is_a_metadata_backup_should_relay_it_to_the_primary()
 {
    const DECIDED: u64 = 9;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);

    submit_retention_decision(&shard, namespace, created_revision, DECIDED).await;

    let relays = relays(&bus);
    assert_eq!(relays.len(), 1, "one decision is one relay");
    let (target, relay) = &relays[0];
    assert_eq!(*target, PRIMARY, "a relay goes to the primary of the view");
    assert_eq!(relay.header().operation, Operation::TruncatePartition);
    assert_eq!(relay.header().reporter, 0);
    assert_eq!(relay.header().replica, BACKUP);
    assert_eq!(
        relay.body(),
        &retention_truncation(namespace, created_revision, DECIDED).to_bytes()[..],
        "the body is the truncation bound to the incarnation"
    );
    assert_eq!(
        decode_relayed_truncation(relay.body()),
        Some((namespace, created_revision, DECIDED)),
        "the primary reads back what the backup decided"
    );
    assert_eq!(pipeline_len(&shard), 0, "a backup proposes nothing");
    assert_eq!(committed_truncation(&shard, namespace).1, 0);
}

/// The backup's committed state can only be behind the primary's, so what
/// it rules out the primary would drop too.
#[compio::test]
async fn given_a_ruled_out_retention_decision_when_this_node_is_a_metadata_backup_should_relay_nothing()
 {
    const COMMITTED: u64 = 9;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);
    apply_truncation(
        &shard,
        &retention_truncation(namespace, created_revision, COMMITTED),
    );
    assert_eq!(committed_truncation(&shard, namespace).1, COMMITTED);

    for (revision, up_to_offset) in [
        (created_revision, COMMITTED),
        (created_revision, COMMITTED - 1),
        (created_revision + 1, COMMITTED + 1),
    ] {
        submit_retention_decision(&shard, namespace, revision, up_to_offset).await;
        assert!(
            bus.replica_sends.borrow().is_empty(),
            "offset {up_to_offset} of incarnation {revision} is not relayed"
        );
    }

    submit_retention_decision(&shard, namespace, created_revision, COMMITTED + 1).await;
    assert_eq!(
        relays(&bus).len(),
        1,
        "a decision above the watermark relays"
    );
}

/// The test shard has no journal, so the prepare stays in the pipeline.
#[compio::test]
async fn given_a_retention_decision_when_this_node_leads_metadata_should_propose_it_and_relay_nothing()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);

    submit_retention_decision(&shard, namespace, created_revision, 9).await;

    assert_eq!(pipeline_len(&shard), 1, "the primary proposes in process");
    assert_eq!(relays_sent(&bus), 0, "the primary has no one to relay to");
}

#[compio::test]
async fn given_a_relayed_retention_truncation_when_this_node_leads_metadata_should_commit_it() {
    const SINGLE_REPLICA: u8 = 1;
    const DECIDED: u64 = 9;
    let directory = tempfile::tempdir().expect("create the metadata journal directory");
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, PRIMARY, SINGLE_REPLICA, FIRST_BOOT);
    shard.plane.metadata_mut().journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .expect("open the metadata journal"),
    );
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    let before_commit = consensus.commit_min();

    receive_retention_relay(
        &shard,
        &retention_truncation(namespace, created_revision, DECIDED),
    )
    .await;

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while committed_truncation(&shard, namespace).1 != DECIDED {
        assert!(
            std::time::Instant::now() < deadline,
            "the relayed truncation did not commit"
        );
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(consensus.commit_min(), before_commit + 1);
    assert_eq!(relays_sent(&bus), 0, "a relay takes one hop");
}

/// A relay can be older than a commit, and slab ids are reused after a
/// delete, so the primary checks a relay against its own committed state.
/// The test shard has no journal, so a proposed relay stays in the pipeline.
#[compio::test]
async fn given_a_relayed_retention_truncation_when_the_committed_state_rules_it_out_should_propose_nothing()
 {
    const COMMITTED: u64 = 9;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);
    apply_truncation(
        &shard,
        &retention_truncation(namespace, created_revision, COMMITTED),
    );

    for (revision, up_to_offset) in [
        (created_revision, COMMITTED),
        (created_revision, COMMITTED - 1),
        (created_revision + 1, COMMITTED + 1),
    ] {
        receive_retention_relay(
            &shard,
            &retention_truncation(namespace, revision, up_to_offset),
        )
        .await;
        assert_eq!(
            pipeline_len(&shard),
            0,
            "offset {up_to_offset} of incarnation {revision} takes no prepare"
        );
    }
    let gone = IggyNamespace::new(0, 0, 1);
    receive_retention_relay(
        &shard,
        &retention_truncation(gone, created_revision, COMMITTED + 1),
    )
    .await;
    assert_eq!(pipeline_len(&shard), 0, "an unknown partition takes none");

    receive_retention_relay(
        &shard,
        &retention_truncation(namespace, created_revision, COMMITTED + 1),
    )
    .await;
    assert_eq!(
        pipeline_len(&shard),
        1,
        "a relay above the watermark of the same incarnation is proposed"
    );
    assert_eq!(committed_truncation(&shard, namespace).1, COMMITTED);
}

#[compio::test]
async fn given_a_relayed_retention_truncation_when_receiver_is_a_backup_should_neither_propose_nor_relay_again()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let namespace = create_one_partition(&shard);
    let (created_revision, _) = committed_truncation(&shard, namespace);

    receive_retention_relay(
        &shard,
        &retention_truncation(namespace, created_revision, 9),
    )
    .await;

    assert_eq!(pipeline_len(&shard), 0, "only the primary proposes");
    assert!(
        bus.replica_sends.borrow().is_empty(),
        "a relay received by a backup is dropped, not relayed again"
    );
    assert_eq!(committed_truncation(&shard, namespace).1, 0);
}

/// Both bodies have the size the frame admits for a truncation, or decode
/// as one, and neither names a partition incarnation by number.
#[test]
fn given_a_relayed_truncation_body_when_it_is_not_bound_to_a_numbered_incarnation_should_not_decode()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bound = retention_truncation(namespace, 7, 9);
    assert_eq!(
        decode_relayed_truncation(&bound.to_bytes()),
        Some((namespace, 7, 9))
    );

    let unbound = TruncatePartitionRequest {
        expected_history: None,
        ..bound.clone()
    };
    assert_eq!(decode_relayed_truncation(&unbound.to_bytes()), None);

    // A four-byte name encodes to the size of a numeric id.
    let by_stream_name = TruncatePartitionRequest {
        stream_id: WireIdentifier::named("abcd").expect("a short name"),
        ..bound.clone()
    };
    assert_eq!(by_stream_name.to_bytes().len(), bound.to_bytes().len());
    assert_eq!(decode_relayed_truncation(&by_stream_name.to_bytes()), None);
    let by_topic_name = TruncatePartitionRequest {
        topic_id: WireIdentifier::named("abcd").expect("a short name"),
        ..bound
    };
    assert_eq!(decode_relayed_truncation(&by_topic_name.to_bytes()), None);
    assert_eq!(decode_relayed_truncation(&[]), None);
}

#[compio::test]
async fn given_full_primary_pipeline_when_lifecycle_batch_is_submitted_should_not_wake_the_reporter()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let metadata = shard.plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    for reporter in (0..=u16::MAX)
        .filter(|reporter| *reporter != REPORTER)
        .take(PIPELINE_PREPARE_QUEUE_MAX)
    {
        assert!(
            metadata
                .submit_complete_lifecycle_in_process(request.clone(), reporter)
                .now_or_never()
                .is_none(),
            "the batch stays in the pipeline without a journal or quorum"
        );
    }
    assert!(consensus.pipeline_is_full());
    assert_eq!(
        metadata
            .submit_complete_lifecycle_in_process(request.clone(), REPORTER)
            .await,
        Err(MetadataSubmitError::PipelineFull)
    );

    let answer = start_lifecycle_submit(&shard, &bus, &relay_map(), FIRST_SIGHT, &request);
    assert!(
        !answer.recv().await.expect("the refused batch answers"),
        "a PipelineFull refusal must not wake the reporter"
    );
    assert_eq!(consensus.pipeline_len(), PIPELINE_PREPARE_QUEUE_MAX);
    assert!(
        bus.sleeps.borrow().is_empty(),
        "a PipelineFull refusal does not wait"
    );
}

/// The relay interval follows `[cluster] commit_busy_heartbeat_interval`.
#[compio::test]
async fn given_configured_commit_broadcast_when_backup_answers_lifecycle_batch_should_wait_two_broadcasts_and_the_margin()
 {
    let mut server_config = ServerConfig::default();
    server_config.cluster.commit_busy_heartbeat_interval =
        IggyDuration::from(Duration::from_secs(1));
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let host = ServerHost::new(&bus, &shard_handle, Arc::new(server_config));
    let (reply, answer) = shard::channel::<bool>(1);
    host.on_metadata_submit(shard::MetadataSubmit::CompleteLifecycle {
        request: lifecycle_batch(pending_delete_intent(&shard)),
        reporter: REPORTER,
        reply,
    });
    assert!(answer.recv().await.expect("the submit answers"));
    assert_eq!(
        *bus.sleeps.borrow(),
        [Duration::from_millis(2_500)],
        "two broadcasts of 1 s and the 500 ms margin"
    );
}

/// The largest batch must pass `validate`, or sealing its relay panics the
/// shard 0 task of the backup.
#[test]
fn given_largest_lifecycle_batch_when_relayed_should_parse_as_forward_completion() {
    let completions = (0..LIFECYCLE_COMPLETIONS_MAX)
        .map(|partition_id| LifecycleCompletion {
            topic_id: 0,
            partition_id: u32::try_from(partition_id).expect("a batch index fits u32"),
            partition_op: PARTITION_OP,
        })
        .collect();
    let request =
        CompleteLifecycleRequest::new(1, 0, completions).expect("a full batch is well formed");
    let key = CompletionKey::Lifecycle {
        reporter: REPORTER,
        metadata_op: request.metadata_op,
    };
    let relay = forward_completion_message(1, 0, BACKUP, key, &request.to_bytes())
        .into_generic()
        .try_into_typed::<ForwardCompletionHeader>()
        .expect("the largest batch is a valid forward completion");
    assert_eq!(relay.body(), &request.to_bytes()[..]);
}

#[test]
fn given_a_relayed_transition_report_when_it_speaks_for_another_node_should_refuse_it() {
    let witness = |acked_nodes| ReportClusterTransitionRequest::Confirmed {
        operation_id: 9,
        namespace: 1,
        partition_incarnation: 1,
        target_epoch: 1,
        confirm_op: 4,
        acked_nodes,
    };
    assert!(reports_for_itself(&witness(0b0010), BACKUP));
    assert!(!reports_for_itself(&witness(0b0110), BACKUP));
    assert!(!reports_for_itself(&witness(0), BACKUP));
    assert!(!reports_for_itself(&witness(0), 32));

    let bind = |slot| ReportClusterTransitionRequest::BindStaticDisk {
        slot,
        incarnation: 7,
    };
    assert!(reports_for_itself(&bind(BACKUP), BACKUP));
    assert!(!reports_for_itself(&bind(0), BACKUP));

    let release = |node| ReportClusterTransitionRequest::Released {
        operation_id: 9,
        node,
        incarnation: 7,
    };
    assert!(reports_for_itself(&release(BACKUP), BACKUP));
    assert!(!reports_for_itself(&release(2), BACKUP));
    let bound_release = |node| ReportClusterTransitionRequest::BoundSourceReleased {
        operation_id: 9,
        node,
        incarnation: 7,
    };
    assert!(reports_for_itself(&bound_release(BACKUP), BACKUP));
    assert!(!reports_for_itself(&bound_release(2), BACKUP));
    let retention_start = |node| ReportClusterTransitionRequest::RetentionStart {
        namespace: 1,
        incarnation: 7,
        configuration_epoch: 0,
        node,
        start_offset: 20,
        metadata_op: 0,
    };
    assert!(reports_for_itself(&retention_start(BACKUP), BACKUP));
    assert!(!reports_for_itself(&retention_start(2), BACKUP));

    let placement = ReportClusterTransitionRequest::AdvancePlacement {
        operation_id: 9,
        expected_revision: 3,
        step: WirePlacementStep::Settle,
    };
    assert!(!reports_for_itself(&placement, BACKUP));

    let staged = |staged_nodes| ReportClusterTransitionRequest::Staged {
        operation_id: 9,
        namespace: 1,
        partition_incarnation: 1,
        source_epoch: 0,
        staged_nodes,
    };
    assert!(reports_for_itself(&staged(0b1000), BACKUP));
    assert!(!reports_for_itself(&staged(0b1010), BACKUP));
    assert!(!reports_for_itself(&staged(0), 32));

    let checked = |node| ReportClusterTransitionRequest::PartitionStoreChecked {
        operation_id: 9,
        expected_revision: 10,
        node,
        blocker: None,
    };
    assert!(reports_for_itself(&checked(BACKUP), BACKUP));
    assert!(!reports_for_itself(&checked(2), BACKUP));

    let store = |node, duty| ReportClusterTransitionRequest::StoreDuty { node, duty };
    assert!(reports_for_itself(
        &store(BACKUP, WireStoreDuty::ClaimReleased),
        BACKUP
    ));
    assert!(!reports_for_itself(
        &store(0, WireStoreDuty::Claimed),
        BACKUP
    ));
    assert!(!reports_for_itself(
        &store(BACKUP, WireStoreDuty::TransferClaim),
        BACKUP
    ));
}

/// Reconcile passes can be as far apart as the longest periodic interval,
/// so only a resolved completion may lose its record.
#[compio::test]
async fn given_passes_further_apart_than_two_intervals_when_completion_stays_pending_should_relay_on_each_pass()
 {
    let gap = u64::try_from(RECONCILE_PERIODIC_INTERVAL_MAX.as_micros())
        .expect("the longest periodic interval fits u64");
    assert!(gap > 2 * RELAY_INTERVAL_MICROS);
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let completion_relays = relay_map();
    for (pass, relayed) in [(0, 0), (1, 1), (2, 2)] {
        submit_lifecycle(
            &shard,
            &bus,
            &completion_relays,
            FIRST_SIGHT + pass * gap,
            &request,
        )
        .await;
        assert_eq!(
            bus.replica_sends.borrow().len(),
            relayed,
            "relays sent by pass {pass}"
        );
    }
    let mux = &shard.plane.metadata().mux_stm;
    let completed = mux
        .update(prepare_message(
            Operation::CompleteLifecycle,
            1,
            4,
            &request.to_bytes(),
        ))
        .expect("the completion applies");
    assert_eq!(completed.code, 0);
    assert!(!mux.streams().lifecycle_pending(request.metadata_op));
    submit_lifecycle(
        &shard,
        &bus,
        &completion_relays,
        FIRST_SIGHT + 3 * gap,
        &request,
    )
    .await;
    assert_eq!(
        bus.replica_sends.borrow().len(),
        2,
        "a resolved completion loses its record, so it starts over as a first sight"
    );
}

/// Two groups that revoke one partition are separate completions, so
/// neither waits behind the other. A revocation submits on every tick
/// while it stays pending, so only the relay map paces its relay, here at
/// a broadcast other than the default.
#[compio::test]
async fn given_two_groups_revoking_one_partition_when_both_stay_pending_should_relay_both() {
    /// The largest broadcast that the default heartbeat timeout allows.
    const SLOW_BROADCAST: Duration = Duration::from_millis(1_250);
    /// Two broadcasts of [`SLOW_BROADCAST`] and the 500 ms margin.
    const SLOW_RELAY_INTERVAL_MICROS: u64 = 3_000_000;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let pending = two_pending_revocations(&shard);
    let completion_relays = Rc::new(RefCell::new(CompletionRelays::new(SLOW_BROADCAST)));
    for (now, relayed) in [
        (FIRST_SIGHT, 0),
        (FIRST_SIGHT + RELAY_INTERVAL_MICROS, 0),
        (FIRST_SIGHT + SLOW_RELAY_INTERVAL_MICROS - 1, 0),
        (FIRST_SIGHT + SLOW_RELAY_INTERVAL_MICROS, 2),
    ] {
        for transition in &pending {
            assert_eq!(
                submit_revocation(&shard, &bus, &completion_relays, now, transition).await,
                None,
                "a backup commits nothing itself"
            );
        }
        assert_eq!(
            bus.replica_sends.borrow().len(),
            relayed,
            "relays sent by {now} us"
        );
    }
    for ((target, relay), transition) in relays(&bus).iter().zip(&pending) {
        assert_eq!(*target, PRIMARY, "a relay goes to the primary of the view");
        assert_eq!(
            relay.header().operation,
            Operation::CompleteConsumerGroupRevocation
        );
        assert_eq!(
            relay.body(),
            &revocation(transition).to_bytes()[..],
            "each relay carries the revocation of its own group"
        );
    }
}

/// Each relay is still pending on the receiver, so it passes the pre-check.
/// The receiver keeps one relay map, so a resend through it would go out at
/// the second receipt, one interval after the first.
#[compio::test]
async fn given_relayed_completion_when_receiver_is_a_backup_should_not_relay_again() {
    let bus = SpyBus::default();
    let lifecycle_shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&lifecycle_shard));
    let key = CompletionKey::Lifecycle {
        reporter: REPORTER,
        metadata_op: request.metadata_op,
    };
    let completion_relays = relay_map();
    for now in [FIRST_SIGHT, FIRST_SIGHT + RELAY_INTERVAL_MICROS] {
        receive_relay(
            &lifecycle_shard,
            &bus,
            &completion_relays,
            now,
            key,
            &request.to_bytes(),
        )
        .await;
        assert!(
            bus.replica_sends.borrow().is_empty(),
            "a lifecycle relay received at {now} us is proposed in process and never relayed again"
        );
    }
    let revocation_shard = Rc::new(test_shard(&bus, BACKUP, REPLICAS, FIRST_BOOT));
    let transition = &two_pending_revocations(&revocation_shard)[0];
    let key = CompletionKey::Revocation {
        namespace: IggyNamespace::new(0, 0, 0),
        group_id: transition.installation.group_id,
    };
    let completion_relays = relay_map();
    for now in [FIRST_SIGHT, FIRST_SIGHT + RELAY_INTERVAL_MICROS] {
        receive_relay(
            &revocation_shard,
            &bus,
            &completion_relays,
            now,
            key,
            &revocation(transition).to_bytes(),
        )
        .await;
        assert!(
            bus.replica_sends.borrow().is_empty(),
            "a revocation relay received at {now} us is proposed in process and never relayed again"
        );
    }
}

/// The primary drops a relay that its applied state already resolved,
/// because it would commit as a no-op. A pending one takes a prepare. The
/// test shard has no journal, so each prepare stays in the pipeline.
#[compio::test]
async fn given_relayed_lifecycle_batch_when_primary_resolved_its_intent_should_propose_nothing() {
    // Another reporter has its own internal client, so its relay does not
    // wait behind the prepare of the first one.
    const OTHER_REPORTER: u16 = REPORTER + 1;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let request = lifecycle_batch(pending_delete_intent(&shard));
    let metadata = shard.plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    let relay_from = |reporter| CompletionKey::Lifecycle {
        reporter,
        metadata_op: request.metadata_op,
    };
    receive_relay(
        &shard,
        &bus,
        &relay_map(),
        FIRST_SIGHT,
        relay_from(REPORTER),
        &request.to_bytes(),
    )
    .await;
    assert_eq!(
        consensus
            .pipeline_head_header()
            .map(|header| header.operation),
        Some(Operation::CompleteLifecycle),
        "a relay of a pending intent takes a prepare"
    );
    let completed = metadata
        .mux_stm
        .update(prepare_message(
            Operation::CompleteLifecycle,
            1,
            4,
            &request.to_bytes(),
        ))
        .expect("the completion applies");
    assert_eq!(completed.code, 0);
    assert!(
        !metadata
            .mux_stm
            .streams()
            .lifecycle_pending(request.metadata_op)
    );
    receive_relay(
        &shard,
        &bus,
        &relay_map(),
        FIRST_SIGHT,
        relay_from(OTHER_REPORTER),
        &request.to_bytes(),
    )
    .await;
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "a relay of a resolved intent takes no prepare"
    );
}

/// A pending revocation of the same group with another installation does
/// not count: the apply matches the exact installation.
#[compio::test]
async fn given_relayed_revocation_when_primary_resolved_it_should_propose_nothing() {
    const REPLACEMENT_CLIENT: u128 = 43;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    let pending = two_pending_revocations(&shard);
    let (completed, left) = (&pending[0], &pending[1]);
    let metadata = shard.plane.metadata();
    let mux = &metadata.mux_stm;
    let group_id = WireIdentifier::numeric(
        u32::try_from(left.installation.group_id).expect("a test group id fits u32"),
    );
    let join = JoinConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        group_id: group_id.clone(),
        client_id: REPLACEMENT_CLIENT,
        session: 1,
    };
    let leave = LeaveConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        group_id,
        client_id: left.installation.owner.client_id,
    };
    for prepare in [
        prepare_message(
            Operation::JoinConsumerGroup,
            REPLACEMENT_CLIENT,
            1,
            &join.to_bytes(),
        ),
        prepare_message(
            Operation::LeaveConsumerGroup,
            left.installation.owner.client_id,
            3,
            &leave.to_bytes(),
        ),
        prepare_message(
            Operation::CompleteConsumerGroupRevocation,
            1,
            3,
            &revocation(completed).to_bytes(),
        ),
    ] {
        assert_eq!(mux.update(prepare).expect("the op applies").code, 0);
    }
    let replacement = mux
        .streams()
        .consumer_group_pending_revocation(IggyNamespace::new(0, 0, 0), left.installation.group_id)
        .expect("the group waits for the member that stayed");
    assert_eq!(replacement.installation.owner.client_id, REPLACEMENT_CLIENT);
    let consensus = metadata
        .consensus
        .as_ref()
        .expect("shard 0 holds the metadata consensus");
    for (transition, proposed, case) in [
        (completed, None, "a completed revocation"),
        (
            left,
            None,
            "an owner that left before it took the partition",
        ),
        (
            &replacement,
            Some(Operation::CompleteConsumerGroupRevocation),
            "the waiting revocation",
        ),
    ] {
        let key = CompletionKey::Revocation {
            namespace: IggyNamespace::new(0, 0, 0),
            group_id: transition.installation.group_id,
        };
        receive_relay(
            &shard,
            &bus,
            &relay_map(),
            FIRST_SIGHT,
            key,
            &revocation(transition).to_bytes(),
        )
        .await;
        assert_eq!(
            consensus
                .pipeline_head_header()
                .map(|header| header.operation),
            proposed,
            "the relay of {case}"
        );
    }
}

#[test]
fn given_a_migration_producer_blocker_when_forwarded_should_require_its_own_node() {
    let report = ReportClusterTransitionRequest::MigrationProducerState {
        operation_id: 7,
        namespace: 1,
        incarnation: 2,
        configuration_epoch: 3,
        node: 4,
        disk: 5,
    };
    assert!(reports_for_itself(&report, 4));
    assert!(!reports_for_itself(&report, 2));
}

#[compio::test]
async fn given_a_cut_short_target_probe_when_submitting_voter_change_should_reply_transient_not_accepted()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, PRIMARY, REPLICAS, FIRST_BOOT));
    attach_root_session(&shard, 1, 1);
    shard
        .plane
        .metadata()
        .applied_frontier()
        .begin_storage_verification();
    let manage = ManageClusterRequest {
        request_id: 99,
        expected_revision: 0,
        action: WireClusterAction::RemoveMetadataVoter {
            node: 2,
            primary_node: PRIMARY,
        },
    };
    let request = request_message(Operation::ManageCluster, 1, 1, 1, &manage.to_bytes());

    let reply = submit_client_request_on_shard_zero(&shard, request)
        .await
        .expect("a rejection reply");
    let body = &reply.as_slice()[HEADER_SIZE..reply.header().size as usize];
    assert!(body.len() >= 12, "result-framed rejection body");
    let code = u32::from_le_bytes(body[8..12].try_into().unwrap());
    assert_eq!(code, IggyError::TransientNotAccepted.as_code());
}
