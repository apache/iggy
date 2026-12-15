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
use crate::consumer_group::lease::Unprovable;
use crate::dispatch::test_support::{
    SpyBus, TestShard, prepare_message, register_reply, test_shard,
};
use consensus::client_table::ClientTable;
use consensus::{LocalPipeline, PartitionsHandle, Sequencer, ViewRestore, VsrConsensus};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::{Operation, WireDecode, WireIdentifier, WireName, WireOptions};
use journal::prepare_journal::PrepareJournal;
use message_bus::lifecycle::Shutdown;
use metadata::stm::StateMachine;
use metadata::stm::consumer_group::JoinConsumerGroupRequest;
use server_common::MessageBag;
use server_common::sharding::METADATA_GROUP;

const CLIENT: u128 = 7;
const SESSION: u64 = 11;
const VIEW: u32 = 3;
const CLUSTER: u128 = 42;
const TIMEOUT: Duration = Duration::from_secs(30);

#[compio::test]
async fn heartbeat_batches_fit_the_transport_limit_without_losing_sessions() {
    const SMALL_FRAME_CAP: usize = 4096;
    let sessions = (0..=MAX_CONSUMER_SESSIONS_PER_HEARTBEAT)
        .map(|index| ConsumerSession {
            client_id: CLIENT + index as u128,
            session: SESSION,
        })
        .collect::<Vec<_>>();
    for cap in [
        HEADER_SIZE + ConsumerSession::ENCODED_SIZE,
        SMALL_FRAME_CAP,
        HEADER_SIZE + MAX_CONSUMER_SESSIONS_PER_HEARTBEAT * ConsumerSession::ENCODED_SIZE,
    ] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 1, 3, 1));
        shard.set_bus_max_message_size(cap);
        let tracker = RefCell::new(ConsumerGroupLiveness::default());
        let (_stop, receiver) = shard::channel(1);
        let (_signal, shutdown) = Shutdown::new();
        assert_eq!(
            report_sessions(&shard, &tracker, &sessions, false, &receiver, &shutdown).await,
            Pass::Drained
        );
        let frames = bus.replica_sends.borrow();
        assert!(frames.iter().all(|(_, frame)| frame.len() <= cap));
        let received = frames
            .iter()
            .flat_map(|(_, frame)| {
                frame[HEADER_SIZE..]
                    .as_chunks::<{ ConsumerSession::ENCODED_SIZE }>()
                    .0
                    .iter()
            })
            .map(|bytes| ConsumerSession::decode(bytes).unwrap().0)
            .collect::<Vec<_>>();
        assert_eq!(received, sessions);
        assert!(!tracker.borrow().report_incomplete);
    }
}

#[compio::test]
async fn heartbeat_reports_retry_a_full_peer_queue_until_the_tail_is_sent() {
    const PEER_QUEUE_CAPACITY: usize = 2;
    let sessions = (0..=MAX_CONSUMER_SESSIONS_PER_HEARTBEAT * PEER_QUEUE_CAPACITY)
        .map(|index| ConsumerSession {
            client_id: CLIENT + index as u128,
            session: SESSION,
        })
        .collect::<Vec<_>>();
    let bus = SpyBus::default();
    bus.replica_send_capacity.set(Some(PEER_QUEUE_CAPACITY));
    let shard = Rc::new(test_shard(&bus, 1, 3, 1));
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    let send = report_sessions(&shard, &tracker, &sessions, false, &receiver, &shutdown);
    let drain = async {
        let mut received = Vec::new();
        while received.len() < sessions.len() {
            for (_, frame) in bus.replica_sends.borrow_mut().drain(..) {
                received.extend(
                    frame[HEADER_SIZE..]
                        .as_chunks::<{ ConsumerSession::ENCODED_SIZE }>()
                        .0
                        .iter()
                        .map(|bytes| ConsumerSession::decode(bytes).unwrap().0),
                );
            }
            if received.len() < sessions.len() {
                compio::time::sleep(HEARTBEAT_RETRY_INTERVAL).await;
            }
        }
        received
    };
    let (pass, received) = compio::time::timeout(TIMEOUT, async { futures::join!(send, drain) })
        .await
        .expect("heartbeat sender must yield to the peer writer");
    assert_eq!(pass, Pass::Drained);
    assert_eq!(received, sessions);
    assert!(!tracker.borrow().report_incomplete);
}

#[compio::test]
async fn timed_out_reports_resume_at_the_unsent_session_and_defer_expiry() {
    let sessions = (0..=MAX_CONSUMER_SESSIONS_PER_HEARTBEAT)
        .map(|index| ConsumerSession {
            client_id: CLIENT + index as u128,
            session: SESSION,
        })
        .collect::<Vec<_>>();
    let bus = SpyBus::default();
    bus.replica_send_capacity.set(Some(1));
    let shard = Rc::new(test_shard(&bus, 1, 3, 1));
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    assert_eq!(
        report_sessions(&shard, &tracker, &sessions, false, &receiver, &shutdown).await,
        Pass::Drained
    );
    assert!(tracker.borrow().report_incomplete);
    assert_eq!(
        tracker.borrow().report_offset,
        MAX_CONSUMER_SESSIONS_PER_HEARTBEAT
    );
    bus.replica_sends.borrow_mut().clear();
    bus.replica_send_capacity.set(None);
    assert_eq!(
        report_sessions(&shard, &tracker, &sessions, false, &receiver, &shutdown).await,
        Pass::Drained
    );
    {
        let frames = bus.replica_sends.borrow();
        assert_eq!(
            ConsumerSession::decode(&frames[0].1[HEADER_SIZE..])
                .unwrap()
                .0,
            sessions[MAX_CONSUMER_SESSIONS_PER_HEARTBEAT]
        );
        assert!(frames.iter().all(|(_, frame)| {
            frame[std::mem::offset_of!(ConsumerSessionHeartbeatHeader, incomplete)] == 1
        }));
    }
    assert!(!tracker.borrow().report_incomplete);
    bus.replica_sends.borrow_mut().clear();
    stop.try_send(()).unwrap();
    assert_eq!(
        report_sessions(&shard, &tracker, &sessions, false, &receiver, &shutdown).await,
        Pass::Stopped
    );
    assert!(bus.replica_sends.borrow().is_empty());
}

#[compio::test]
async fn membership_epochs_do_not_replace_the_durable_session_registry() {
    let (_dir, shard) = shard_with_members(1).await;
    let metadata = shard.plane.metadata();
    let topic = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("legacy").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 2,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    let group = CreateConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(1),
        name: WireName::new("legacy").unwrap(),
    };
    let legacy_join = JoinConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(1),
        group_id: WireIdentifier::numeric(0),
        client_id: CLIENT,

        session: 1,
    };
    for (operation, body) in [
        (Operation::CreateTopicWithAssignments, topic.to_bytes()),
        (Operation::CreateConsumerGroup, group.to_bytes()),
        (Operation::JoinConsumerGroup, legacy_join.to_bytes()),
    ] {
        assert_eq!(
            metadata
                .mux_stm
                .update(prepare_message(operation, CLIENT, 1, &body))
                .unwrap()
                .code,
            0
        );
    }
    assert_eq!(
        metadata.client_table.borrow().get_epoch(CLIENT),
        Some(SESSION)
    );
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    report_and_expire(&shard, &tracker, &receiver, &shutdown, TIMEOUT, TIMEOUT, "").await;
    assert_eq!(tracker.borrow().leases[&CLIENT].session, Some(SESSION));
    let expired_at = Instant::now() + TIMEOUT * 2;
    assert_eq!(
        expire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, expired_at).await,
        Pass::Drained
    );
    assert_eq!(
        metadata
            .mux_stm
            .streams()
            .consumer_group_memberships(CLIENT),
        []
    );
}

#[compio::test]
async fn transferring_backup_still_reports_while_transferring_primary_does_not() {
    for replica in [0, 1] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, replica, 3, 1));
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        consensus.begin_state_transfer_await();
        assert!(consensus.is_normal());
        assert!(consensus.is_transferring());
        let (_stop, receiver) = shard::channel(1);
        let (_signal, shutdown) = Shutdown::new();
        let tracker = RefCell::new(ConsumerGroupLiveness::default());
        assert_eq!(
            report_and_expire(&shard, &tracker, &receiver, &shutdown, TIMEOUT, TIMEOUT, "").await,
            Pass::Drained
        );
        if replica == 0 {
            assert!(bus.replica_sends.borrow().is_empty());
        } else {
            let (target, header) = bus.sole_replica_send::<ConsumerSessionHeartbeatHeader>();
            assert_eq!(target, 0);
            assert_eq!(header.replica, replica);
            assert_eq!(header.view, consensus.view());
            assert_eq!(header.incomplete, 1);
        }
    }
}

#[test]
fn one_lost_report_with_gather_delays_does_not_expire_live_members() {
    const INTERVAL: Duration = Duration::from_secs(20);
    const VALID_TIMEOUT: Duration = Duration::from_secs(67);
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(VIEW, &BTreeMap::from([(CLIENT, Some(SESSION))]), now);
    let next_report = now
        + (INTERVAL
            + server_common::sharding::LIST_CLIENTS_GATHER_TIMEOUT
            + CONSUMER_SESSION_REPORT_TIMEOUT)
            * 2;
    assert!(!tracker.expired(VIEW, CLIENT, Some(SESSION), next_report, VALID_TIMEOUT));
    tracker.receive(
        CLUSTER,
        Some(VIEW),
        &heartbeat_message(
            CLUSTER,
            VIEW,
            1,
            &[ConsumerSession {
                client_id: CLIENT,
                session: SESSION,
            }],
            false,
        ),
        next_report,
        VALID_TIMEOUT,
    );
    assert!(!tracker.expired(
        VIEW,
        CLIENT,
        Some(SESSION),
        now + VALID_TIMEOUT,
        VALID_TIMEOUT
    ));
    assert!(tracker.expired(
        VIEW,
        CLIENT,
        Some(SESSION),
        next_report + VALID_TIMEOUT,
        VALID_TIMEOUT
    ));
}

#[compio::test]
async fn capped_expiry_with_a_fenced_candidate_continues_but_deferral_stops() {
    let (_dir, shard) = shard_with_members(MAX_LOGOUTS_PER_PASS + 1).await;
    let metadata = shard.plane.metadata();
    let now = Instant::now();
    let members = (0..=MAX_LOGOUTS_PER_PASS)
        .map(|index| (CLIENT + index as u128, Some(SESSION)))
        .collect();
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    tracker.borrow_mut().reconcile(0, &members, now);
    metadata.mux_stm.streams().refresh_consumer_group_session(
        CLIENT,
        SESSION + 1,
        SESSION + 1,
        iggy_common::IggyTimestamp::default(),
        None,
    );
    let mut table = ClientTable::new(MAX_LOGOUTS_PER_PASS + 1);
    for index in 0..=MAX_LOGOUTS_PER_PASS {
        let client_id = CLIENT + index as u128;
        let epoch = if index == 0 { SESSION + 1 } else { SESSION };
        table
            .commit_register(client_id, 0, [0x5a; 32], register_reply(client_id, epoch))
            .unwrap();
    }
    *metadata.client_table.borrow_mut() = table;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.advance_commit_max(SESSION + 1);
    consensus.advance_commit_min(SESSION + 1);
    consensus.sequencer().set_sequence(SESSION + 1);
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();

    tracker.borrow_mut().defer_expiry(now + TIMEOUT, TIMEOUT, 1);
    assert_eq!(
        expire_sessions(
            &shard,
            &tracker,
            &receiver,
            &shutdown,
            TIMEOUT,
            now + TIMEOUT
        )
        .await,
        Pass::Drained
    );
    assert_eq!(
        metadata.consensus.as_ref().unwrap().commit_min(),
        SESSION + 1
    );

    assert_eq!(
        expire_sessions(
            &shard,
            &tracker,
            &receiver,
            &shutdown,
            TIMEOUT,
            now + TIMEOUT * 2
        )
        .await,
        Pass::HitCap
    );
    assert_eq!(
        metadata.consensus.as_ref().unwrap().commit_min(),
        SESSION + 1 + (MAX_LOGOUTS_PER_PASS - 1) as u64
    );
    assert_eq!(
        metadata.mux_stm.streams().consumer_group_session(CLIENT),
        Some(SESSION + 1)
    );
    assert_eq!(
        metadata
            .mux_stm
            .streams()
            .consumer_group_session(CLIENT + MAX_LOGOUTS_PER_PASS as u128),
        Some(SESSION)
    );

    let remaining = BTreeMap::from([
        (CLIENT, Some(SESSION + 1)),
        (CLIENT + MAX_LOGOUTS_PER_PASS as u128, Some(SESSION)),
    ]);
    tracker
        .borrow_mut()
        .reconcile(0, &remaining, now + TIMEOUT * 2);
    assert_eq!(
        expire_sessions(
            &shard,
            &tracker,
            &receiver,
            &shutdown,
            TIMEOUT,
            now + TIMEOUT * 2
        )
        .await,
        Pass::Drained
    );
    assert_eq!(
        metadata
            .mux_stm
            .streams()
            .consumer_group_session(CLIENT + MAX_LOGOUTS_PER_PASS as u128),
        None
    );
    assert_eq!(
        metadata.mux_stm.streams().consumer_group_session(CLIENT),
        Some(SESSION + 1)
    );
}

async fn shard_with_members(count: usize) -> (tempfile::TempDir, Rc<TestShard>) {
    shard_with_members_on_partitions(count, 1).await
}

async fn shard_with_members_on_partitions(
    count: usize,
    partitions_count: u32,
) -> (tempfile::TempDir, Rc<TestShard>) {
    let dir = tempfile::tempdir().unwrap();
    let mut shard = Rc::try_unwrap(super::super::tests::partition_read_shard(1))
        .ok()
        .unwrap();
    let metadata = shard.plane.metadata_mut();
    metadata.journal = Some(
        PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    metadata.client_table = RefCell::new(ClientTable::new(count));
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.restore_commit_state(SESSION, SESSION);
    consensus.sequencer().set_sequence(SESSION);
    let create_stream = CreateStreamRequest {
        name: WireName::new("stream").unwrap(),
        options: WireOptions::empty(),
    };
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count,
            name: WireName::new("topic").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: (0..partitions_count)
            .map(|partition_id| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: u64::from(partition_id) + 1,
                members: Vec::new(),
            })
            .collect(),
        initial_segments_count: 1,
    };
    let create_group = CreateConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: WireName::new("group").unwrap(),
    };
    for (operation, body) in [
        (Operation::CreateStream, create_stream.to_bytes()),
        (
            Operation::CreateTopicWithAssignments,
            create_topic.to_bytes(),
        ),
        (Operation::CreateConsumerGroup, create_group.to_bytes()),
    ] {
        assert_eq!(
            metadata
                .mux_stm
                .update(prepare_message(operation, CLIENT, 1, &body))
                .unwrap()
                .code,
            0
        );
    }
    for index in 0..count {
        let client_id = CLIENT + index as u128;
        metadata
            .client_table
            .borrow_mut()
            .commit_register(client_id, 0, [0x5a; 32], register_reply(client_id, SESSION))
            .unwrap();
        let join = JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
            client_id,

            session: 1,
        };
        assert_eq!(
            metadata
                .mux_stm
                .update(prepare_message(
                    Operation::JoinConsumerGroup,
                    client_id,
                    1,
                    &join.to_bytes()
                ))
                .unwrap()
                .code,
            0
        );
        metadata.mux_stm.streams().refresh_consumer_group_session(
            client_id,
            SESSION,
            SESSION,
            iggy_common::IggyTimestamp::default(),
            None,
        );
    }
    (dir, Rc::new(shard))
}

#[test]
fn recovered_members_receive_full_timeout_including_missing_client_table_entries() {
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(
        VIEW,
        &BTreeMap::from([(CLIENT, Some(SESSION)), (CLIENT + 1, None)]),
        now,
    );
    assert!(!tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT / 2, TIMEOUT));
    assert!(tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT, TIMEOUT));
    assert!(tracker.expired(VIEW, CLIENT + 1, None, now + TIMEOUT, TIMEOUT));
    tracker.reconcile(VIEW, &BTreeMap::new(), now + TIMEOUT);
    assert!(tracker.leases.is_empty());
}

#[compio::test]
async fn given_a_learner_session_when_the_primary_receives_a_heartbeat_should_renew_its_lease() {
    let bus = SpyBus::default();
    let shard = test_shard(&bus, 0, 3, 1);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let node = 7;
    consensus
        .register_learners(
            consensus::LearnerSet::new(
                &consensus.members(),
                &[consensus::Learner {
                    node,
                    incarnation: iggy_common::StorageIncarnation::from(1),
                }],
            )
            .unwrap(),
        )
        .unwrap();
    let view = consensus.view();
    let now = Instant::now();
    for (sender, expires) in [(node, false), (node + 1, true)] {
        let mut tracker = ConsumerGroupLiveness::default();
        tracker.reconcile(view, &BTreeMap::from([(CLIENT, Some(SESSION))]), now);
        let report = heartbeat_message(
            consensus.cluster(),
            view,
            sender,
            &[ConsumerSession {
                client_id: CLIENT,
                session: SESSION,
            }],
            false,
        );
        tracker.receive_from(consensus, &report, now + TIMEOUT / 2, TIMEOUT);
        assert_eq!(
            tracker.expired(view, CLIENT, Some(SESSION), now + TIMEOUT, TIMEOUT),
            expires
        );
    }
}

#[test]
fn remote_heartbeats_renew_only_matching_sessions() {
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(
        VIEW,
        &BTreeMap::from([(CLIENT, Some(SESSION)), (CLIENT + 1, Some(SESSION))]),
        now,
    );
    let message = heartbeat_message(
        CLUSTER,
        VIEW,
        2,
        &[ConsumerSession {
            client_id: CLIENT,
            session: SESSION,
        }],
        false,
    );
    tracker.receive(CLUSTER, Some(VIEW), &message, now + TIMEOUT / 2, TIMEOUT);
    assert!(!tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT, TIMEOUT));
    assert!(tracker.expired(VIEW, CLIENT + 1, Some(SESSION), now + TIMEOUT, TIMEOUT));
    assert!(tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT * 2, TIMEOUT));

    tracker.reconcile(
        VIEW,
        &BTreeMap::from([(CLIENT, Some(SESSION + 1))]),
        now + TIMEOUT,
    );
    tracker.receive(CLUSTER, Some(VIEW), &message, now + TIMEOUT * 2, TIMEOUT);
    assert!(tracker.expired(VIEW, CLIENT, Some(SESSION + 1), now + TIMEOUT * 2, TIMEOUT));
}

#[test]
fn promotion_grants_full_grace_and_rejects_old_view_or_foreign_heartbeats() {
    let now = Instant::now();
    let members = BTreeMap::from([(CLIENT, Some(SESSION))]);
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(VIEW, &members, now);
    tracker.observe_view(None);
    tracker.reconcile(VIEW + 1, &members, now + TIMEOUT);
    assert!(!tracker.expired(VIEW + 1, CLIENT, Some(SESSION), now + TIMEOUT, TIMEOUT));
    for (cluster, view) in [(CLUSTER + 1, VIEW + 1), (CLUSTER, VIEW)] {
        let message = heartbeat_message(
            cluster,
            view,
            2,
            &[ConsumerSession {
                client_id: CLIENT,
                session: SESSION,
            }],
            false,
        );
        tracker.receive(
            CLUSTER,
            Some(VIEW + 1),
            &message,
            now + TIMEOUT * 2,
            TIMEOUT,
        );
    }
    assert!(tracker.expired(VIEW + 1, CLIENT, Some(SESSION), now + TIMEOUT * 2, TIMEOUT));
    assert!(!tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT * 2, TIMEOUT));
}

#[test]
fn unknown_sessions_do_not_grow_the_tracker_and_malformed_batches_do_not_renew() {
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(VIEW, &BTreeMap::from([(CLIENT, Some(SESSION))]), now);
    for sessions in [
        vec![ConsumerSession {
            client_id: CLIENT + 1,
            session: SESSION,
        }],
        vec![
            ConsumerSession {
                client_id: CLIENT,
                session: SESSION,
            },
            ConsumerSession {
                client_id: 0,
                session: 0,
            },
        ],
    ] {
        let message = heartbeat_message(CLUSTER, VIEW, 2, &sessions, false);
        tracker.receive(CLUSTER, Some(VIEW), &message, now + TIMEOUT, TIMEOUT);
    }
    assert_eq!(tracker.leases.len(), 1);
    assert!(tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT, TIMEOUT));
}

#[test]
fn incomplete_local_gathers_grant_another_timeout_before_expiry() {
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    let members = BTreeMap::from([(CLIENT, Some(SESSION))]);
    tracker.reconcile(VIEW, &members, now);
    tracker.defer_expiry(now + TIMEOUT, TIMEOUT, 0);
    tracker.reconcile(VIEW, &members, now + TIMEOUT + TIMEOUT / 2);
    assert!(!tracker.expired(
        VIEW,
        CLIENT,
        Some(SESSION),
        now + TIMEOUT + TIMEOUT / 2,
        TIMEOUT
    ));
    assert!(tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT * 2, TIMEOUT));
}

#[test]
fn incomplete_remote_gathers_defer_expiry_even_without_sessions() {
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(VIEW, &BTreeMap::from([(CLIENT, Some(SESSION))]), now);
    let incomplete = heartbeat_message(CLUSTER, VIEW, 2, &[], true);
    let routed = MessageBag::try_from(incomplete.into_generic())
        .unwrap()
        .into_generic()
        .try_into_typed::<ConsumerSessionHeartbeatHeader>()
        .unwrap();
    for tick in 1..=3 {
        let received = now + TIMEOUT * tick;
        tracker.receive(CLUSTER, Some(VIEW), &routed, received, TIMEOUT);
        assert!(!tracker.expired(VIEW, CLIENT, Some(SESSION), received, TIMEOUT));
    }
    let complete = heartbeat_message(CLUSTER, VIEW, 2, &[], false);
    tracker.receive(
        CLUSTER,
        Some(VIEW),
        &complete,
        now + TIMEOUT * 3 + TIMEOUT / 2,
        TIMEOUT,
    );
    assert!(!tracker.expired(
        VIEW,
        CLIENT,
        Some(SESSION),
        now + TIMEOUT * 3 + TIMEOUT / 2,
        TIMEOUT
    ));
    assert!(
        tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT * 4, TIMEOUT),
        "a crashed or recovered node must stop deferring expiry"
    );
}

#[test]
fn foreign_or_malformed_incomplete_reports_cannot_defer_expiry() {
    let now = Instant::now();
    let mut tracker = ConsumerGroupLiveness::default();
    tracker.reconcile(VIEW, &BTreeMap::from([(CLIENT, Some(SESSION))]), now);
    for message in [
        heartbeat_message(CLUSTER + 1, VIEW, 2, &[], true),
        heartbeat_message(CLUSTER, VIEW + 1, 2, &[], true),
        heartbeat_message(
            CLUSTER,
            VIEW,
            2,
            &[ConsumerSession {
                client_id: 0,
                session: SESSION,
            }],
            true,
        ),
    ] {
        tracker.receive(CLUSTER, Some(VIEW), &message, now + TIMEOUT, TIMEOUT);
    }
    assert!(tracker.expired(VIEW, CLIENT, Some(SESSION), now + TIMEOUT, TIMEOUT));
}

#[compio::test]
async fn retirement_sweep_discards_quorum_from_the_previous_view() {
    const END_OP: u64 = SESSION + 1;
    let (_directory, mut shard) = shard_with_members(1).await;
    let mut consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        shard.bus.clone(),
        LocalPipeline::new(),
    );
    consensus.restore_view(ViewRestore {
        durable_view: Some((VIEW, VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    consensus.init();
    consensus.restore_commit_state(END_OP, END_OP);
    consensus.sequencer().set_sequence(END_OP);
    Rc::get_mut(&mut shard)
        .unwrap()
        .plane
        .metadata_mut()
        .consensus = Some(consensus);
    let metadata = shard.plane.metadata();
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, END_OP)
    );
    let identity = metadata
        .client_table
        .borrow()
        .ended_sessions()
        .next()
        .unwrap();
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    {
        let mut tracker = tracker.borrow_mut();
        tracker.observe_view(Some(VIEW - 1));
        let mut progress = RetirementProgress::new(END_OP, Rc::from([]), Instant::now());
        progress.reported = true;
        tracker.retirement = Some(progress);
        tracker.retirement_reports.extend([
            (0, (END_OP, Some(Rc::default()))),
            (1, (END_OP, Some(Rc::default()))),
        ]);
    }
    let (stop, receiver) = shard::channel(1);
    stop.try_send(()).unwrap();
    let (_signal, shutdown) = Shutdown::new();
    let sweep = Box::pin(retire_sessions(
        &shard, &tracker, &receiver, &shutdown, TIMEOUT, "",
    ));
    assert!(
        futures::poll!(sweep).is_ready(),
        "old-view quorum must not start a session finalization"
    );
    let tracker = tracker.borrow();
    assert!(tracker.retirement_reports.is_empty());
    let progress = tracker.retirement.as_ref().unwrap();
    assert!(!progress.reported);
    assert_eq!(progress.cursor, 0);
    assert_eq!(
        metadata
            .consensus
            .as_ref()
            .unwrap()
            .sequencer()
            .current_sequence(),
        END_OP
    );
    assert_eq!(
        metadata.client_table.borrow().ended_sessions().next(),
        Some(identity)
    );
}

#[test]
fn given_a_partition_without_member_reports_when_finalizing_should_owe_debt_not_block() {
    let streams = Streams::default();
    let stored = server_common::sharding::IggyNamespace::new(0, 0, 0);
    let sibling = server_common::sharding::IggyNamespace::new(0, 0, 1);
    let everywhere = server_common::sharding::IggyNamespace::new(1, 0, 0);
    for (namespace, group) in [(stored, 1), (sibling, 2)] {
        streams.seed_namespace_on(
            namespace,
            group,
            0,
            iggy_common::Durability::Persisted,
            &[1, 3, 4],
        );
    }
    streams.seed_namespace_on(
        everywhere,
        3,
        0,
        iggy_common::Durability::Persisted,
        &[0, 1, 2, 3, 4],
    );
    let debt = |namespace: server_common::sharding::IggyNamespace| RetirementDebt {
        namespace: namespace.inner(),
        created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
    };
    let groups = build_retirement_groups(&streams, 5);
    let settle = |reports: &[(u8, Unprovable)]| {
        let reports = reports
            .iter()
            .map(|(node, unprovable)| (*node, (SESSION, unprovable.clone())))
            .collect();
        retirement_settlement(&groups, &reports, 5).map(|mut debt| {
            debt.sort_unstable();
            debt
        })
    };
    let vouches = |node: u8| (node, Some(Rc::<Withheld>::default()));
    let withholds = |node: u8, unprovable: &[RetirementDebt]| {
        (
            node,
            Some(Rc::new(withheld_vouches(
                &groups,
                &unprovable.iter().copied().collect(),
            ))),
        )
    };
    let mut both = vec![debt(stored), debt(sibling)];
    both.sort_unstable();
    assert_eq!(
        settle(&[vouches(0), vouches(1), vouches(2)]),
        Some(both.clone()),
        "a cluster quorum holding one member finalizes and leaves the partitions owing"
    );
    assert_eq!(
        settle(&[vouches(0), vouches(1), vouches(3)]),
        Some(Vec::new())
    );
    assert_eq!(
        settle(&[vouches(1), vouches(3)]),
        None,
        "the cluster-wide quorum still applies"
    );
    assert_eq!(
        settle(&[
            vouches(0),
            withholds(1, &[debt(stored)]),
            vouches(3),
            (4, None)
        ]),
        Some(vec![debt(stored)]),
        "an unprovable or withheld report is not a vouch"
    );
    assert_eq!(
        settle(&[
            vouches(0),
            withholds(1, &[debt(stored), debt(sibling)]),
            vouches(3),
        ]),
        Some(both),
        "a withheld member set counts against every partition in it"
    );
    assert_eq!(
        settle(&[
            vouches(0),
            vouches(1),
            vouches(3),
            withholds(4, &[debt(stored)]),
        ]),
        Some(Vec::new()),
        "two of three members still vouch"
    );
}

#[test]
fn given_withheld_vouches_when_reporting_progress_should_round_trip_or_withhold_all() {
    const RETIRED_THROUGH: u64 = 3;
    let withheld = Withheld {
        masks: vec![0b1010],
        partitions: vec![RetirementDebt {
            namespace: 5,
            created_revision: 6,
        }],
    };
    let report = |body: &[u8]| {
        heartbeat_frame(CLUSTER, VIEW, 1, body, false).transmute_header(|old, header| {
            *header = old;
            header.command = Command::SessionRetirementProgress;
            header.retired_through = RETIRED_THROUGH;
            header.seal();
        })
    };
    for (sent, body_max, expected) in [
        (Some(&withheld), 1024, Some(Rc::new(withheld.clone()))),
        (Some(&Withheld::default()), 1024, Some(Rc::default())),
        (Some(&withheld), ConsumerSession::ENCODED_SIZE, None),
        (None, 1024, None),
    ] {
        let mut tracker = ConsumerGroupLiveness::default();
        tracker.observe_view(Some(VIEW));
        let body = encode_retirement_progress(sent, body_max);
        tracker.receive(CLUSTER, Some(VIEW), &report(&body), Instant::now(), TIMEOUT);
        assert_eq!(
            tracker.retirement_reports.get(&1),
            Some(&(RETIRED_THROUGH, expected))
        );
    }
}

/// Nodes start their walks at different ops, so each report covers the
/// sessions at or below its own watermark, and the primary finalizes
/// through the lowest one.
#[compio::test]
async fn given_reports_of_walks_with_different_watermarks_when_settling_should_finalize_through_the_lowest()
 {
    const LOWER: u64 = SESSION;
    const HIGHER: u64 = SESSION + 2;
    let (_directory, mut shard) = shard_with_members(1).await;
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        shard.bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    Rc::get_mut(&mut shard)
        .unwrap()
        .plane
        .metadata_mut()
        .consensus = Some(consensus);
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let vouch = |retired_through| (retired_through, Some(Rc::<Withheld>::default()));
    tracker
        .borrow_mut()
        .retirement_reports
        .insert(1, vouch(HIGHER));
    assert_eq!(
        settle_retirement(&shard, &tracker),
        None,
        "one report of three nodes is no quorum"
    );
    tracker
        .borrow_mut()
        .retirement_reports
        .insert(2, vouch(LOWER));
    assert_eq!(
        settle_retirement(&shard, &tracker),
        Some((LOWER, Vec::new()))
    );
}

#[compio::test]
async fn given_retirement_budget_expires_during_finalization_when_logging_in_should_make_progress()
{
    const LOGIN_TIMEOUT: Duration = Duration::from_secs(5);
    let (_directory, shard) = shard_with_members(2).await;
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    metadata
        .client_table
        .borrow_mut()
        .commit_capacity(3)
        .unwrap();
    // The report below covers only the first session.
    for (client_id, end_op) in [(CLIENT, SESSION), (CLIENT + 1, SESSION + 1)] {
        assert!(
            metadata
                .client_table
                .borrow_mut()
                .end_session(client_id, 0, SESSION, end_op)
        );
    }
    let consensus = metadata.consensus.as_ref().unwrap();
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    {
        let mut tracker = tracker.borrow_mut();
        tracker.observe_view(Some(consensus.view()));
        tracker
            .retirement_reports
            .insert(consensus.replica(), (SESSION, Some(Rc::default())));
    }
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    // Expire at the finalization's first I/O yield, after it claims an op.
    shard.bus.instant_timers.set(true);
    retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, "").await;
    shard.bus.instant_timers.set(false);

    metadata.resume_stranded_commits().await;
    let login = Box::pin(compio::time::timeout(
        LOGIN_TIMEOUT,
        metadata.submit_register_in_process(
            CLIENT + 2,
            0,
            iggy_binary_protocol::requests::users::login_register::RegisterRequest {
                credential:
                    iggy_binary_protocol::requests::users::login_register::CredentialProof::account(
                        1, 1,
                    ),
                bind_verifier: [0x6b; 32],
            },
        ),
    ))
    .await
    .expect("a retirement deadline must not strand a prepare ahead of the next login")
    .expect("finalization must release capacity for the new login");
    assert_eq!(login.epoch, SESSION + 2);
    assert_eq!(metadata.client_table.borrow().count(), 2);
    assert!(metadata.client_table.borrow().get_epoch(CLIENT).is_none());
    assert_eq!(
        metadata
            .client_table
            .borrow()
            .ended_sessions()
            .next()
            .map(|identity| identity.client_id),
        Some(CLIENT + 1),
        "the expired sweep must defer the next session's finalization"
    );
    assert_eq!(
        consensus.commit_min(),
        consensus.sequencer().current_sequence()
    );
}

#[compio::test]
async fn given_failed_partition_when_retiring_should_allow_new_sessions() {
    let (directory, shard) = shard_with_members(1).await;
    shard.bus.frozen_timers.set(true);
    let metadata = shard.plane.metadata();
    let namespace = server_common::sharding::IggyNamespace::new(0, 0, 0);
    let created_revision = metadata
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, SESSION)
    );
    shard.plane.partitions().fence(namespace, created_revision);
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    super::super::tests::run_with_partition_message_pump(
        &shard,
        retire_sessions(
            &shard,
            &tracker,
            &receiver,
            &shutdown,
            TIMEOUT,
            directory.path().to_str().unwrap(),
        ),
    )
    .await;
    assert_eq!(
        metadata.client_table.borrow().count(),
        0,
        "one failed partition must not fill the session registry permanently"
    );
    assert_eq!(
        crate::partition_helpers::partition_retirement_fence(
            directory.path().to_str().unwrap(),
            namespace,
        )
        .await
        .unwrap(),
        Some(created_revision)
    );
    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT + 1,
            0,
            [0x6b; 32],
            register_reply(CLIENT + 1, SESSION + 2),
        )
        .expect("retirement must release capacity for a new login");
}

#[compio::test]
async fn given_failed_fence_write_when_retiring_should_retain_session_until_retry() {
    let (directory, shard) = shard_with_members(1).await;
    shard.bus.frozen_timers.set(true);
    let system_path = directory.path().to_str().unwrap();
    let metadata = shard.plane.metadata();
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, SESSION)
    );
    let namespace = server_common::sharding::IggyNamespace::new(0, 0, 0);
    let created_revision = metadata
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    shard.plane.partitions().fence(namespace, created_revision);
    let obstruction = directory.path().join("partition-initialization");
    std::fs::write(&obstruction, b"not a directory").unwrap();
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    super::super::tests::run_with_partition_message_pump(
        &shard,
        retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
    )
    .await;
    assert_eq!(
        metadata.client_table.borrow().count(),
        1,
        "an unpersisted fence is not a retirement proof"
    );
    std::fs::remove_file(obstruction).unwrap();
    super::super::tests::run_with_partition_message_pump(
        &shard,
        retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
    )
    .await;
    assert_eq!(
        crate::partition_helpers::partition_retirement_fence(system_path, namespace)
            .await
            .unwrap(),
        Some(created_revision)
    );
    assert_eq!(metadata.client_table.borrow().count(), 0);
}

#[compio::test]
async fn given_teardown_or_stale_failure_when_retiring_should_not_fence_current_incarnation() {
    for failed_revision in [None, Some(0)] {
        let (directory, shard) = shard_with_members(1).await;
        let metadata = shard.plane.metadata();
        assert!(
            metadata
                .client_table
                .borrow_mut()
                .end_session(CLIENT, 0, SESSION, SESSION)
        );
        let namespace = server_common::sharding::IggyNamespace::new(0, 0, 0);
        if let Some(revision) = failed_revision {
            shard.plane.partitions().fence(namespace, revision);
        } else {
            shard.plane.partitions().tombstone(namespace);
        }
        let tracker = RefCell::new(ConsumerGroupLiveness::default());
        let (_stop, receiver) = shard::channel(1);
        let (_signal, shutdown) = Shutdown::new();
        super::super::tests::run_with_partition_message_pump(
            &shard,
            retire_sessions(
                &shard,
                &tracker,
                &receiver,
                &shutdown,
                TIMEOUT,
                directory.path().to_str().unwrap(),
            ),
        )
        .await;
        assert_eq!(metadata.client_table.borrow().count(), 1);
        assert_eq!(
            crate::partition_helpers::partition_retirement_fence(
                directory.path().to_str().unwrap(),
                namespace,
            )
            .await
            .unwrap(),
            None
        );
    }
}

/// Pins the release pace of the registry capacity of ended sessions. One
/// walk covers every session that ended before it started, at most
/// `MAX_RETIREMENTS_PER_PASS` partitions per pass, so all of them are
/// released in pass `ceil(P / MAX_RETIREMENTS_PER_PASS)`. Failed partitions
/// report through their fence and need no barrier, so the count covers
/// only the walk and the finalization.
#[compio::test]
async fn given_ended_sessions_across_partitions_when_sweeping_should_release_them_in_one_walk() {
    const SESSIONS: usize = 3;
    const MANY_PARTITIONS: u32 = 1000;
    const PASSES_MAX: usize = 64;
    let one_pass = u32::try_from(MAX_RETIREMENTS_PER_PASS).unwrap();
    for partitions_count in [one_pass, MANY_PARTITIONS] {
        let sweep_passes = partitions_count.div_ceil(one_pass) as usize;
        let (directory, shard) = shard_with_members_on_partitions(SESSIONS, partitions_count).await;
        // A real budget ends a pass by the clock, so the disk speed of the
        // fence writes would move every release.
        shard.bus.frozen_timers.set(true);
        let system_path = directory.path().to_str().unwrap();
        let metadata = shard.plane.metadata();
        let streams = metadata.mux_stm.streams();
        for partition_id in 0..partitions_count {
            let namespace =
                server_common::sharding::IggyNamespace::new(0, 0, partition_id as usize);
            let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
            shard.plane.partitions().fence(namespace, created_revision);
        }
        for index in 0..SESSIONS {
            assert!(metadata.client_table.borrow_mut().end_session(
                CLIENT + index as u128,
                0,
                SESSION,
                SESSION
            ));
        }
        let tracker = RefCell::new(ConsumerGroupLiveness::default());
        let (_stop, receiver) = shard::channel(1);
        let (_signal, shutdown) = Shutdown::new();
        let mut release_passes = Vec::with_capacity(SESSIONS);
        for pass in 1..=PASSES_MAX {
            let before = metadata.client_table.borrow().count();
            Box::pin(compio::time::timeout(
                Duration::from_secs(30),
                super::super::tests::run_with_partition_message_pump(
                    &shard,
                    retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
                ),
            ))
            .await
            .expect("a frozen virtual budget must still obey the external test deadline");
            let after = metadata.client_table.borrow().count();
            release_passes.extend(std::iter::repeat_n(pass, before - after));
            if after == 0 {
                break;
            }
        }
        assert_eq!(
            release_passes,
            vec![sweep_passes; SESSIONS],
            "P={partitions_count}: every slot must be released in the pass where the walk \
             covers every partition"
        );
    }
}

#[compio::test]
async fn given_a_recorded_debt_when_paying_should_retire_the_finalized_session_and_open_the_gate() {
    const STRANDED: u128 = CLIENT + 7;
    const STRANDED_SESSION: u64 = 5;
    const DEBT_OP: u64 = 9;
    let (_directory, shard) = shard_with_members(1).await;
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(0, 0, 0);
    let created_revision = insert_in_memory_partition(&shard, namespace);
    let mut messages = server_common::send_messages::IggyMessages::with_capacity(1);
    messages.push(server_common::send_messages::IggyMessage {
        header: server_common::send_messages::IggyMessageHeader::default(),
        payload: bytes::Bytes::from_static(b"stranded"),
        user_headers: None,
    });
    let batch =
        server_common::send_messages::SendMessagesOwned::from_messages(namespace, &messages)
            .unwrap();
    let mut body = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut body);
    body[iggy_binary_protocol::batch::BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    let send = crate::dispatch::test_support::request_message(
        Operation::SendMessages,
        STRANDED,
        STRANDED_SESSION,
        1,
        &body,
    )
    .transmute_header(|original, header: &mut RoutedRequestHeader| {
        *header = original;
        header.cluster = 1;
        header.group = namespace.inner();
        header.partition_incarnation = created_revision;
    });
    super::super::tests::run_with_partition_message_pump(&shard, async {
        let ticket = shard.partition_submit(namespace, send).unwrap();
        let reply = shard.await_partition_submit(ticket).await.unwrap();
        assert!(reply_committed(&reply), "the stranded session writes once");
    })
    .await;
    let slice_holds = |shard: &TestShard| {
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .observe_retirement_debt(0)
    };
    assert_eq!(
        slice_holds(&shard),
        RetirementDebtStatus::Paid,
        "no debt is owed before one is recorded"
    );
    assert_eq!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .observe_retirement_debt(1),
        RetirementDebtStatus::Unpaid(Some(RetirementSlice {
            sessions: vec![(STRANDED, STRANDED_SESSION)],
            pending: Vec::new(),
        }))
    );
    metadata.mux_stm.streams().record_retirement_debt(
        &[RetirementDebt {
            namespace: namespace.inner(),
            created_revision,
        }],
        DEBT_OP,
    );

    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    super::super::tests::run_with_partition_message_pump(
        &shard,
        pay_retirement_debts(&shard, &tracker, &receiver, &shutdown),
    )
    .await;

    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(
        !partition.owes_session_retirement(),
        "the payment committed and opened the gate"
    );
    assert_eq!(
        partition.observe_retirement_debt(DEBT_OP),
        RetirementDebtStatus::Paid
    );
    assert_eq!(
        partition.observe_retirement_debt(DEBT_OP + 1),
        RetirementDebtStatus::Unpaid(Some(RetirementSlice::default())),
        "the finalized session left the retry slice"
    );
    let tracker = tracker.borrow();
    assert!(tracker.retirement_debts.unpaid.is_empty());
    assert_eq!(
        tracker.retirement_debts.paid.get(&namespace),
        Some(&(created_revision, DEBT_OP))
    );
    assert_eq!(shard.metrics().retirement_debts_paid_value(), 1);
}

#[test]
fn given_a_payment_that_outlived_its_sweep_when_a_later_sweep_finds_it_paid_should_count_it_once() {
    const DEBT: (u64, u64) = (3, 9);
    const NEXT_DEBT: (u64, u64) = (3, 12);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut debts = RetirementDebts::default();
    debts.unpaid.insert(namespace, DEBT);
    debts.submitted.insert(namespace, DEBT);

    assert!(settle_debt(
        &mut debts,
        namespace,
        DEBT,
        DebtSettlement::Paid
    ));
    assert_eq!(debts.paid.get(&namespace), Some(&DEBT));
    assert!(
        !settle_debt(&mut debts, namespace, DEBT, DebtSettlement::Paid),
        "a settled debt counts once"
    );
    debts.unpaid.insert(namespace, NEXT_DEBT);
    assert!(
        !settle_debt(&mut debts, namespace, NEXT_DEBT, DebtSettlement::Paid),
        "a debt this node sent no payment for was paid elsewhere"
    );
    assert_eq!(debts.paid.get(&namespace), Some(&NEXT_DEBT));
}

#[test]
fn given_a_finalized_session_with_a_request_in_flight_when_paying_should_wait_for_its_commit() {
    const DEBT_OP: u64 = 9;
    const FINALIZED: u128 = CLIENT + 1;
    const LIVE: u128 = CLIENT + 2;
    const LIVE_SESSION: u64 = DEBT_OP + 1;
    let session_epoch = |client_id: u128| (client_id == LIVE).then_some(LIVE_SESSION);
    let slice = |pending: Vec<(u128, u64)>| RetirementSlice {
        sessions: vec![(LIVE, 1), (FINALIZED, 1)],
        pending,
    };
    let retired = |client_id: u128| SessionIdentity {
        client_id,
        session: 1,
        metadata_watermark: DEBT_OP,
    };

    assert_eq!(
        retired_identities(
            slice(vec![(LIVE, LIVE_SESSION), (FINALIZED, 1)]),
            DEBT_OP,
            DEBT_OP,
            session_epoch
        ),
        None,
        "a request of a finalized session commits before the payment can forget it"
    );
    assert_eq!(
        retired_identities(slice(vec![(LIVE, 1)]), DEBT_OP, DEBT_OP, session_epoch),
        None,
        "the old session of a client that signed in again is finalized"
    );
    assert_eq!(
        retired_identities(
            slice(vec![(LIVE, LIVE_SESSION)]),
            DEBT_OP,
            DEBT_OP,
            session_epoch
        ),
        Some(vec![retired(FINALIZED), retired(LIVE)]),
        "a request of a live session does not hold off the payment"
    );
}

#[compio::test]
async fn given_a_suspect_partition_that_commits_when_sweeping_should_prove_without_debt() {
    const PASSES_MAX: usize = 16;
    let (directory, shard) = shard_with_members(1).await;
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(0, 0, 0);
    let created_revision = insert_in_memory_partition(&shard, namespace);
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, SESSION)
    );
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    // An earlier walk found the partition without its member quorum.
    tracker.borrow_mut().retirement_suspects.insert(namespace);
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    let system_path = directory.path().to_str().unwrap();
    for _ in 0..PASSES_MAX {
        if metadata.client_table.borrow().count() == 0 {
            break;
        }
        super::super::tests::run_with_partition_message_pump(
            &shard,
            retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
        )
        .await;
    }

    assert_eq!(metadata.client_table.borrow().count(), 0);
    assert_eq!(
        metadata
            .mux_stm
            .streams()
            .retirement_debt_for(namespace, created_revision),
        Some(0),
        "a suspect that commits again proves the session instead of owing it"
    );
    assert!(!tracker.borrow().retirement_suspects.contains(&namespace));
}

/// A backup proves its copy only after the node of the partition primary
/// commits a barrier. So a retried namespace stays pending while the walk
/// is young, and becomes unprovable once the walk proves nothing for
/// `UNPROVABLE_AFTER`.
#[compio::test]
async fn given_an_unprovable_partition_when_the_walk_stalls_should_owe_it_and_not_before() {
    let (directory, shard) = shard_with_members(1).await;
    let system_path = directory.path().to_str().unwrap();
    let metadata = shard.plane.metadata();
    // In metadata but not served here, so no read proves it.
    let namespace = IggyNamespace::new(0, 0, 0);
    let created_revision = metadata
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, SESSION)
    );
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    let pass = || {
        super::super::tests::run_with_partition_message_pump(
            &shard,
            retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
        )
    };
    // The first round, then a retry right after it.
    for _ in 0..2 {
        pass().await;
    }
    {
        let tracker = tracker.borrow();
        let progress = tracker.retirement.as_ref().unwrap();
        assert_eq!(
            progress.pending.get(&namespace),
            Some(&(created_revision, true))
        );
        assert!(
            progress.unprovable.is_empty(),
            "a walk that is not stalled waits for the barrier of another node"
        );
    }
    assert_eq!(metadata.client_table.borrow().count(), 1);

    {
        let mut tracker = tracker.borrow_mut();
        let progress = tracker.retirement.as_mut().unwrap();
        progress.last_progress = progress
            .last_progress
            .checked_sub(UNPROVABLE_AFTER)
            .unwrap();
    }
    pass().await;
    assert_eq!(metadata.client_table.borrow().count(), 0);
    assert!(
        metadata
            .mux_stm
            .streams()
            .retirement_debt_for(namespace, created_revision)
            .is_some_and(|debt_op| debt_op > SESSION),
        "a stalled walk reports the partition, which then owes the retirement"
    );
}

/// A proof in a retry pass is progress, so the walk keeps waiting for the
/// barriers of other nodes while it still proves namespaces.
#[compio::test]
async fn given_a_retry_pass_that_proves_a_namespace_when_the_clock_passes_the_stall_limit_should_keep_the_rest_pending()
 {
    let (directory, shard) = shard_with_members_on_partitions(1, 2).await;
    let system_path = directory.path().to_str().unwrap();
    let metadata = shard.plane.metadata();
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, SESSION)
    );
    // Not served here, so no read proves it.
    let unprovable = IggyNamespace::new(0, 0, 0);
    let unprovable_revision = metadata
        .mux_stm
        .streams()
        .created_revision_for_namespace(unprovable)
        .unwrap();
    let provable = IggyNamespace::new(0, 0, 1);
    let provable_revision = insert_in_memory_partition(&shard, provable);
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    {
        let mut tracker = tracker.borrow_mut();
        tracker.observe_view(Some(metadata.consensus.as_ref().unwrap().view()));
        let mut progress = RetirementProgress::new(
            SESSION,
            Rc::from([
                stored_partition(&shard, unprovable),
                stored_partition(&shard, provable),
            ]),
            Instant::now().checked_sub(UNPROVABLE_AFTER).unwrap(),
        );
        progress.cursor = progress.namespaces.len();
        progress.pending = BTreeMap::from([
            (unprovable, (unprovable_revision, true)),
            (provable, (provable_revision, false)),
        ]);
        tracker.retirement = Some(progress);
    }
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    super::super::tests::run_with_partition_message_pump(
        &shard,
        retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
    )
    .await;

    let tracker = tracker.borrow();
    let progress = tracker.retirement.as_ref().unwrap();
    assert_eq!(
        progress.pending,
        BTreeMap::from([(unprovable, (unprovable_revision, true))])
    );
    assert!(
        progress.unprovable.is_empty(),
        "the proof restarted the stall clock"
    );
    assert_eq!(metadata.client_table.borrow().count(), 1);
}

/// A pass ends at its deadline, so an attempt that did not start in it is
/// no retry and cannot make its namespace unprovable.
#[compio::test]
async fn given_a_retry_pass_cut_by_its_deadline_when_marking_retries_should_count_only_started_attempts()
 {
    const PARTITIONS: usize = RETIREMENT_ATTEMPTS_IN_FLIGHT + 1;
    let (directory, shard) =
        shard_with_members_on_partitions(1, u32::try_from(PARTITIONS).unwrap()).await;
    let system_path = directory.path().to_str().unwrap();
    let metadata = shard.plane.metadata();
    assert!(
        metadata
            .client_table
            .borrow_mut()
            .end_session(CLIENT, 0, SESSION, SESSION)
    );
    let namespaces: Vec<StoredPartition> = (0..PARTITIONS)
        .map(|partition_id| {
            let namespace = IggyNamespace::new(0, 0, partition_id);
            insert_in_memory_partition(&shard, namespace);
            stored_partition(&shard, namespace)
        })
        .collect();
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    {
        let mut tracker = tracker.borrow_mut();
        tracker.observe_view(Some(metadata.consensus.as_ref().unwrap().view()));
        let mut progress =
            RetirementProgress::new(SESSION, Rc::from(namespaces.clone()), Instant::now());
        // The first round ended and proved nothing.
        progress.cursor = PARTITIONS;
        progress.pending = namespaces
            .iter()
            .map(|partition| (partition.namespace, (partition.created_revision, false)))
            .collect();
        tracker.retirement = Some(progress);
    }
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    // With no message pump, no read answers before the pass deadline.
    retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path).await;

    let tracker = tracker.borrow();
    let pending = &tracker.retirement.as_ref().unwrap().pending;
    assert_eq!(pending.len(), PARTITIONS);
    assert_eq!(
        pending.values().filter(|(_, retried)| *retried).count(),
        RETIREMENT_ATTEMPTS_IN_FLIGHT,
        "only the attempts in flight ran"
    );
}

/// A barrier raises the frontier to the newest end op. So the walk that
/// starts after the next finalization proves the partition with a read.
#[compio::test]
async fn given_a_session_that_ended_during_a_walk_when_proving_should_cover_it_with_the_same_barrier()
 {
    const PASSES_MAX: usize = 16;
    let (directory, shard) = shard_with_members(2).await;
    let system_path = directory.path().to_str().unwrap();
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(0, 0, 0);
    insert_in_memory_partition(&shard, namespace);
    for (client_id, end_op) in [(CLIENT, SESSION), (CLIENT + 1, SESSION + 1)] {
        assert!(
            metadata
                .client_table
                .borrow_mut()
                .end_session(client_id, 0, SESSION, end_op)
        );
    }
    let tracker = RefCell::new(ConsumerGroupLiveness::default());
    {
        let mut tracker = tracker.borrow_mut();
        tracker.observe_view(Some(metadata.consensus.as_ref().unwrap().view()));
        // The walk started before the second session ended.
        tracker.retirement = Some(RetirementProgress::new(
            SESSION,
            Rc::from([stored_partition(&shard, namespace)]),
            Instant::now(),
        ));
    }
    let (_stop, receiver) = shard::channel(1);
    let (_signal, shutdown) = Shutdown::new();
    for _ in 0..PASSES_MAX {
        if metadata.client_table.borrow().count() == 0 {
            break;
        }
        super::super::tests::run_with_partition_message_pump(
            &shard,
            retire_sessions(&shard, &tracker, &receiver, &shutdown, TIMEOUT, system_path),
        )
        .await;
    }
    assert_eq!(metadata.client_table.borrow().count(), 0);
    assert_eq!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .commit_min(),
        1,
        "two walks need one barrier"
    );
}

/// The listing entry of the committed partition at `namespace`.
fn stored_partition(shard: &TestShard, namespace: IggyNamespace) -> StoredPartition {
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(namespace, |partition| StoredPartition {
            namespace,
            created_revision: partition.created_revision,
            created_op: partition.created_op,
        })
        .unwrap()
}

/// A single-replica in-memory partition at `namespace`, routed to shard 0.
fn insert_in_memory_partition(shard: &TestShard, namespace: IggyNamespace) -> u64 {
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace.inner(),
        shard.bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition = partitions::IggyPartition::with_in_memory_storage(
        std::sync::Arc::new(iggy_common::PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_created_revision(created_revision);
    shard.plane.partitions().insert(namespace, partition);
    shard::shards_table::ShardsTable::insert(
        shard.shards_table(),
        namespace,
        server_common::sharding::PartitionLocation::new(
            server_common::sharding::ShardId::new(0),
            created_revision,
        ),
    );
    created_revision
}

#[test]
fn bounded_heartbeat_round_trips_through_replica_routing() {
    let sessions = vec![
        ConsumerSession {
            client_id: CLIENT,
            session: SESSION
        };
        MAX_CONSUMER_SESSIONS_PER_HEARTBEAT
    ];
    for (command, retired_through) in [
        (Command::ConsumerSessionHeartbeat, 0),
        (Command::SessionRetirementProgress, SESSION),
    ] {
        let message = heartbeat_message(CLUSTER, VIEW, 2, &sessions, false).transmute_header(
            |old, header| {
                *header = old;
                header.command = command;
                header.retired_through = retired_through;
                header.seal();
            },
        );
        assert_eq!(
            u128::from(iggy_common::calculate_checksum(message.body())),
            message.header().checksum_body
        );
        let bag = MessageBag::try_from(message.into_generic()).unwrap();
        assert_eq!(bag.command(), command);
        assert_eq!(
            bag.routing(),
            (iggy_binary_protocol::Operation::Reserved, METADATA_GROUP)
        );
        let typed = bag
            .into_generic()
            .try_into_typed::<ConsumerSessionHeartbeatHeader>()
            .unwrap();
        assert_eq!(
            typed.body().len(),
            sessions.len() * ConsumerSession::ENCODED_SIZE
        );
        let mut corrupted = typed.into_generic();
        corrupted.as_mut_slice()[std::mem::offset_of!(ConsumerSessionHeartbeatHeader, view)] ^= 1;
        assert!(MessageBag::try_from(corrupted).is_err());
    }
}
