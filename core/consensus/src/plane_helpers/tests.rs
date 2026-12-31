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
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::*;
use crate::dvc_merge::suffix_all_present;
use crate::test_bus::advance_and_tick;
use crate::view_change_quorum::{DvcSuffix, dvc_blank};
use crate::{
    Consensus, ConsensusClock, CopyHistory, LocalPipeline, MergeOutcome, MergeQuorums,
    PREPARE_QUEUE_CEILING, PROBE_ATTEMPTS_MAX, RecoveryReply, ReplicaSet, StoredDvc,
    TimeoutManager, VsrAction, dvc_quorum_array_empty, dvc_record, merge_view_change,
};
use aligned_vec::{AVec, ConstAlign};
use iggy_binary_protocol::{
    ConsensusHeader, DoViewChangeHeader, Operation, PrepareProgressHeader, StartViewChangeHeader,
};
use iggy_common::calculate_checksum;
use message_bus::{BusMessage, SendError};
use server_common::tracing_capture::logged_events;
use server_common::{MESSAGE_ALIGN, iobuf::Frozen, sharding::METADATA_GROUP};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

/// `PrepareHeader`'s alignment, which every suffix body has to satisfy.
const BODY_ALIGN: usize = align_of::<PrepareHeader>();

/// A control-message body, aligned for the headers packed into it.
type Body = AVec<u8, ConstAlign<BODY_ALIGN>>;

#[derive(Debug, Default)]
struct NoopBus;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the stub accepts every send at once and never waits"
)]
impl MessageBus for NoopBus {
    fn monotonic_micros(&self) -> u64 {
        0
    }

    fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        Ok(())
    }

    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }

    fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn prepare_message(op: u64, parent: u128, checksum: u128) -> Message<PrepareHeader> {
    Message::<PrepareHeader>::new(std::mem::size_of::<PrepareHeader>()).transmute_header(
        |_, new| {
            *new = PrepareHeader {
                command: Command::Prepare,
                size: std::mem::size_of::<PrepareHeader>() as u32,
                op,
                parent,
                checksum,
                ..Default::default()
            };
        },
    )
}

#[test]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn replicate_preflight_fences_prepare_views() {
    let mut consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.set_view(2);

    let prepare_with_view = |view: u32| {
        Message::<PrepareHeader>::new(std::mem::size_of::<PrepareHeader>()).transmute_header(
            |_, new| {
                *new = PrepareHeader {
                    command: Command::Prepare,
                    size: std::mem::size_of::<PrepareHeader>() as u32,
                    op: 1,
                    view,
                    ..Default::default()
                };
            },
        )
    };

    let stale = prepare_with_view(1);
    assert_eq!(
        replicate_preflight(&consensus, stale.header()),
        Err(IgnoreReason::OlderView)
    );

    let ahead = prepare_with_view(3);
    assert_eq!(
        replicate_preflight(&consensus, ahead.header()),
        Err(IgnoreReason::NewerView)
    );

    let current = prepare_with_view(2);
    assert!(replicate_preflight(&consensus, current.header()).is_ok());
}

// Regression: DVC must carry commit_max not commit_min - see
// `handle_start_view_change`.
#[test]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn do_view_change_carries_commit_max_not_commit_min() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();

    // Diverge the frontiers: applied (commit_min=5) lags known-committed
    // (commit_max=13). op is at 13 (>= commit_max), so the op clamp on the
    // DVC commit is a no-op here and the carried value is commit_max. The
    // clamp itself is covered by
    // `do_view_change_commit_clamped_to_op_when_commit_max_exceeds_op`.
    consensus.advance_commit_max(13);
    consensus.sequencer().set_sequence(13);
    for op in 1..=5 {
        consensus.advance_commit_min(op);
    }
    assert_eq!(consensus.commit_min(), 5);
    assert_eq!(consensus.commit_max(), 13);

    // An SVC for a higher view from another replica moves this node into the
    // view change; with f = 1 SVC excluding self, it emits its own DVC.
    let svc = Message::<StartViewChangeHeader>::new(std::mem::size_of::<StartViewChangeHeader>())
        .transmute_header(|_, new: &mut StartViewChangeHeader| {
            new.command = Command::StartViewChange;
            new.size = std::mem::size_of::<StartViewChangeHeader>() as u32;
            new.view = 1;
            new.replica = 0;
            new.group = 0;
        });
    let actions = consensus.handle_start_view_change(PlaneKind::Metadata, svc.header());

    let dvc_commit = actions.iter().find_map(|action| match action {
        VsrAction::SendDoViewChange { commit, .. } => Some(*commit),
        VsrAction::SendStartViewChange { .. }
        | VsrAction::SendRequestStartView { .. }
        | VsrAction::SendStartView { .. }
        | VsrAction::SendPrepareOk { .. }
        | VsrAction::RetransmitPrepares { .. }
        | VsrAction::RetryLocalWrite { .. }
        | VsrAction::RebuildPipeline { .. }
        | VsrAction::CommitJournal
        | VsrAction::SendCommit { .. }
        | VsrAction::SendCommitReply { .. }
        | VsrAction::SendRecoveryChallenge { .. } => None,
    });
    assert_eq!(
        dvc_commit,
        Some(13),
        "DVC must carry commit_max (13), not commit_min (5)"
    );
}

// Regression: a backup that learned commit_max from a heartbeat before
// receiving the prepares has commit_max > op. The DVC must clamp commit to
// op so `DoViewChangeHeader::validate` (commit <= op) does not drop it;
// dropping a quorum DVC stalls the view change.
#[test]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn do_view_change_commit_clamped_to_op_when_commit_max_exceeds_op() {
    use iggy_binary_protocol::{ConsensusHeader, DoViewChangeHeader};

    let consensus = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();

    // Behind backup: op = 4, but commit_max = 5 (a heartbeat raised the
    // commit point ahead of the prepares this replica holds).
    consensus.sequencer().set_sequence(4);
    consensus.advance_commit_max(5);
    assert_eq!(consensus.commit_max(), 5);

    let svc = Message::<StartViewChangeHeader>::new(std::mem::size_of::<StartViewChangeHeader>())
        .transmute_header(|_, new: &mut StartViewChangeHeader| {
            new.command = Command::StartViewChange;
            new.size = std::mem::size_of::<StartViewChangeHeader>() as u32;
            new.view = 1;
            new.replica = 0;
            new.group = 0;
        });
    let actions = consensus.handle_start_view_change(PlaneKind::Metadata, svc.header());

    let (dvc_op, dvc_commit) = actions
        .iter()
        .find_map(|action| match action {
            VsrAction::SendDoViewChange { op, commit, .. } => Some((*op, *commit)),
            VsrAction::SendStartViewChange { .. }
            | VsrAction::SendRequestStartView { .. }
            | VsrAction::SendStartView { .. }
            | VsrAction::SendPrepareOk { .. }
            | VsrAction::RetransmitPrepares { .. }
            | VsrAction::RetryLocalWrite { .. }
            | VsrAction::RebuildPipeline { .. }
            | VsrAction::CommitJournal
            | VsrAction::SendCommit { .. }
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendRecoveryChallenge { .. } => None,
        })
        .expect("a DoViewChange must be emitted");
    assert_eq!(dvc_op, 4);
    assert_eq!(
        dvc_commit, 4,
        "commit must be clamped to op (4), not commit_max (5)"
    );

    // The clamped value passes the wire validate gate; the unclamped
    // commit_max (5) would be rejected and the DVC dropped.
    let header = |commit: u64| DoViewChangeHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 0,
        size: std::mem::size_of::<DoViewChangeHeader>() as u32,
        view: 1,
        release: 0,
        command: Command::DoViewChange,
        replica: 1,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        op: dvc_op,
        commit,
        group: 0,
        log_view: 0,
        flags: 0,
        reserved: [0; 3],
        incarnation: 0,
        reserved_tail: [0; 40],
        partition_incarnation: 0,
        nack_bitset: 0,
        present_bitset: 0,
    };
    assert!(header(dvc_commit).validate().is_ok());
    assert!(
        header(5).validate().is_err(),
        "commit > op must be rejected by the wire gate"
    );
}

#[test]
fn given_restamped_view_when_sealing_should_keep_the_same_identity() {
    // `restamp_prepare_view` rewrites `view` on retransmission. If the identity
    // moved with it, one op would carry different checksums per receiving view
    // and the merge would read them as competing prepares nacking each other.
    let base = PrepareHeader {
        command: Command::Prepare,
        operation: iggy_binary_protocol::Operation::CreateStream,
        op: 9,
        view: 4,
        client: 11,
        request: 2,
        timestamp: 1234,
        checksum_body: 99,
        ..Default::default()
    };
    let restamped = PrepareHeader { view: 12, ..base };
    assert_eq!(
        base.identity_checksum(),
        restamped.identity_checksum(),
        "view must not participate in a prepare's identity"
    );
}

#[test]
fn given_matching_view_when_restamping_should_reuse_frozen_prepare() {
    let message = prepare_message(9, 7, 11).transmute_header(|old, new: &mut PrepareHeader| {
        *new = old;
        new.view = 4;
    });
    let frozen = message.into_frozen();
    let original_ptr = frozen.as_slice().as_ptr();

    let restamped = restamp_prepare_view(frozen, 4).expect("valid prepare");
    let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
        &restamped[..size_of::<PrepareHeader>()],
    )
    .expect("restamped prepare header");

    assert_eq!(restamped.as_slice().as_ptr(), original_ptr);
    assert_eq!(header.view, 4);
}

#[test]
fn given_new_view_when_restamping_should_only_change_view() {
    let message = prepare_message(9, 7, 11).transmute_header(|old, new: &mut PrepareHeader| {
        *new = old;
        new.view = 4;
        new.client = 17;
        new.request = 23;
    });
    let expected_identity = message.header().identity_checksum();
    let expected_op = message.header().op;
    let expected_client = message.header().client;
    let expected_request = message.header().request;

    let restamped = restamp_prepare_view(message.into_frozen(), 12).expect("valid prepare");
    let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
        &restamped[..size_of::<PrepareHeader>()],
    )
    .expect("restamped prepare header");

    assert_eq!(header.view, 12);
    assert_eq!(header.identity_checksum(), expected_identity);
    assert_eq!(header.op, expected_op);
    assert_eq!(header.client, expected_client);
    assert_eq!(header.request, expected_request);
}

#[test]
fn given_truncated_buffer_when_restamping_should_reject() {
    let malformed: Frozen<MESSAGE_ALIGN> = Owned::<MESSAGE_ALIGN>::copy_from_slice(&[0]).into();

    assert!(restamp_prepare_view(malformed, 1).is_none());
}

#[test]
fn given_restamped_lower_op_when_rebuilding_pipeline_should_keep_the_chain() {
    // A backup that missed op 9 journals the copy the view-3 primary
    // retransmits, restamped to view 3, while op 10 keeps the view-0 stamp it
    // arrived with. Promoted later, it rebuilds its pipeline from these headers.
    let retransmitted =
        restamp_prepare_view(prepare_message(9, 7, 11).into_frozen(), 3).expect("valid prepare");
    let lower = *bytemuck::checked::try_from_bytes::<PrepareHeader>(
        &retransmitted[..size_of::<PrepareHeader>()],
    )
    .expect("restamped prepare header");
    let upper = *prepare_message(10, lower.checksum, 13).header();
    assert!(upper.view < lower.view);

    let mut pipeline = LocalPipeline::new();
    pipeline.push(PipelineEntry::new(lower));
    pipeline.push(PipelineEntry::new(upper));

    assert_eq!(pipeline.prepare_count(), 2);
    assert!(pipeline.message_by_op_and_checksum(10, 13).is_some());
}

#[test]
fn given_truncated_buffer_when_reading_frozen_prepare_should_reject() {
    let malformed: Frozen<MESSAGE_ALIGN> = Owned::<MESSAGE_ALIGN>::copy_from_slice(&[0]).into();

    assert!(matches!(
        frozen_prepare_header(&malformed),
        Err(PrepareReplicationError::MalformedPrepare)
    ));
}

#[test]
fn given_a_primary_when_replicating_should_enqueue_every_backup_independently() {
    for count in [3, 5] {
        for primary in 0..count {
            for frozen in [false, true] {
                let mut consensus =
                    VsrConsensus::new(1, primary, count, 0, SpyBus::new(), LocalPipeline::new());
                consensus.set_view(u32::from(primary));
                consensus.set_log_view(u32::from(primary));
                consensus.mark_superblock_durable(u32::from(primary), u32::from(primary));
                consensus.init();
                consensus.mark_superblock_durable(u32::from(primary), u32::from(primary));
                let message = prepare_message(1, 0, 42).transmute_header(
                    |old, header: &mut PrepareHeader| {
                        *header = old;
                        header.view = u32::from(primary);
                    },
                );
                let result = if frozen {
                    futures::executor::block_on(replicate_frozen_prepare(
                        &consensus,
                        message.deep_copy().into_frozen(),
                    ))
                } else {
                    futures::executor::block_on(replicate_prepare(&consensus, &message))
                };
                result.unwrap();
                let sent = consensus.message_bus().sent.borrow();
                let expected: Vec<_> = (0..count).filter(|peer| *peer != primary).collect();
                assert_eq!(
                    sent.iter().map(|(peer, _)| *peer).collect::<Vec<_>>(),
                    expected
                );
                for (_, copy) in sent.iter() {
                    assert_eq!(copy.as_slice(), message.as_slice());
                    assert!(
                        copy.shares_allocation(&sent[0].1),
                        "fanout shares one wire allocation"
                    );
                }
                assert_eq!(consensus.commit_max(), 0, "enqueueing is not an ack");
            }
        }
    }
}

#[test]
fn given_one_full_replica_queue_when_replicating_should_still_enqueue_the_healthy_backup() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();
    consensus
        .message_bus()
        .failures
        .borrow_mut()
        .insert(1, SendError::Backpressure);
    let result = futures::executor::block_on(replicate_frozen_prepare(
        &consensus,
        prepare_message(1, 0, 42).into_frozen(),
    ));
    assert!(
        result.is_err(),
        "the failed enqueue remains visible for retransmission"
    );
    assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 2]);
    assert_eq!(consensus.message_bus().sent.borrow()[0].0, 2);
}

#[test]
fn given_a_backup_or_singleton_when_replicating_should_enqueue_nothing() {
    for count in [1, 3, 5] {
        for view in 0..count {
            for replica in 0..count {
                if count > 1 && replica == view {
                    continue;
                }
                let consensus =
                    VsrConsensus::new(1, replica, count, 0, SpyBus::new(), LocalPipeline::new());
                consensus.init();
                let prepare = prepare_message(1, 0, 42).transmute_header(
                    |old, header: &mut PrepareHeader| {
                        *header = old;
                        header.view = u32::from(view);
                    },
                );
                futures::executor::block_on(replicate_frozen_prepare(
                    &consensus,
                    prepare.into_frozen(),
                ))
                .unwrap();
                assert!(consensus.message_bus().attempts.borrow().is_empty());
            }
        }
    }
}

#[test]
fn given_a_view_that_is_not_durable_when_replicating_should_send_no_prepare_until_it_is() {
    const VIEW: u32 = 3;
    let mut consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.set_view(VIEW);
    consensus.set_log_view(VIEW);
    consensus.init();
    assert!(consensus.needs_superblock_persist());
    let message = prepare_message(1, 0, 42).transmute_header(|old, header: &mut PrepareHeader| {
        *header = old;
        header.view = VIEW;
    });
    let size = u64::from(message.header().size);

    futures::executor::block_on(replicate_prepare(&consensus, &message)).unwrap();
    assert!(consensus.message_bus().attempts.borrow().is_empty());
    for send in [
        ReplicationSend::Live,
        ReplicationSend::Replay,
        ReplicationSend::Retransmit,
    ] {
        assert!(!consensus.admit_replication(1, 1, size, send), "{send:?}");
    }

    consensus.mark_superblock_durable(VIEW, VIEW);
    futures::executor::block_on(replicate_prepare(&consensus, &message)).unwrap();
    assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 2]);
}

#[test]
fn given_an_enqueue_error_when_replicating_should_attempt_every_other_backup() {
    for error in [
        SendError::ReplicaNotConnected(1),
        SendError::ConnectionClosed,
        SendError::Backpressure,
        SendError::ReplicaRouteMissing(1),
        SendError::ReplicaForwardFailed(1),
        SendError::BusShuttingDown,
    ] {
        let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();
        consensus
            .message_bus()
            .failures
            .borrow_mut()
            .insert(1, error);
        let result = futures::executor::block_on(replicate_frozen_prepare(
            &consensus,
            prepare_message(1, 0, 42).into_frozen(),
        ));
        assert!(result.is_err());
        assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 2]);
        assert_eq!(consensus.message_bus().sent.borrow()[0].0, 2);
    }
}

#[test]
fn given_committed_prepare_when_selecting_replication_target_should_reject() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    let prepare = prepare_message(0, 0, 0);

    assert!(matches!(
        primary_sends_prepare(&consensus, prepare.header()),
        Err(PrepareReplicationError::CommittedPrepare {
            op: 0,
            commit_min: 0
        })
    ));
}

/// A crash of the primary would forget the view, and its peers must not hold a
/// prepare of a view that never started.
#[test]
fn given_a_primary_whose_view_is_not_durable_when_replicating_should_send_only_after_the_write() {
    const VIEW: u32 = 3;
    let mut consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.set_view(VIEW);
    consensus.set_log_view(VIEW);
    consensus.init();
    let prepare =
        prepare_message(1, 0, 42).transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.view = VIEW;
        });
    assert!(matches!(
        primary_sends_prepare(&consensus, prepare.header()),
        Ok(false)
    ));

    consensus.mark_superblock_durable(VIEW, VIEW);

    assert!(matches!(
        primary_sends_prepare(&consensus, prepare.header()),
        Ok(true)
    ));
}

#[test]
fn given_different_prepares_at_one_op_when_sealing_should_differ() {
    // The distinction the merge depends on: two prepares at one op number are
    // told apart, so a canonical header is distinguishable from a stale one.
    let first = PrepareHeader {
        command: Command::Prepare,
        operation: iggy_binary_protocol::Operation::CreateStream,
        op: 5,
        client: 1,
        request: 1,
        timestamp: 100,
        ..Default::default()
    };
    let second = PrepareHeader { client: 2, ..first };
    assert_ne!(
        first.identity_checksum(),
        second.identity_checksum(),
        "distinct prepares at the same op must not share an identity"
    );

    let body_differs = PrepareHeader {
        checksum_body: 7,
        ..first
    };
    assert_ne!(
        first.identity_checksum(),
        body_differs.identity_checksum(),
        "the body reaches the identity through checksum_body"
    );
}

#[test]
fn loopback_push_and_drain() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();

    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert!(buf.is_empty());

    let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
    consensus.push_loopback(msg.into_generic());
    consensus.drain_loopback_into(&mut buf);
    assert_eq!(buf.len(), 1);
    buf.clear();
    consensus.drain_loopback_into(&mut buf);
    assert!(buf.is_empty());
}

#[test]
fn loopback_notifier_registers_existing_work_and_only_notifies_new_edges() {
    let consensus = Rc::new(VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new()));
    consensus.init();
    let message = || Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).into_generic();
    consensus.push_loopback(message());
    let notifications = Rc::new(Cell::new(0));
    let observed = Rc::clone(&notifications);
    let owner = Rc::downgrade(&consensus);
    consensus.set_loopback_notifier(Some(crate::LoopbackNotifier::new(move || {
        assert!(
            owner.upgrade().unwrap().has_loopback(),
            "notification releases the queue borrow"
        );
        observed.set(observed.get() + 1);
    })));
    assert_eq!(notifications.get(), 1);
    consensus.push_loopback(message());
    assert_eq!(notifications.get(), 1);
    let mut messages = Vec::new();
    consensus.drain_loopback_into(&mut messages);
    assert_eq!(messages.len(), 2);
    consensus.push_loopback(message());
    assert_eq!(notifications.get(), 2);
    consensus.set_loopback_notifier(None);
    consensus.drain_loopback_into(&mut messages);
    consensus.push_loopback(message());
    assert_eq!(notifications.get(), 2, "retired owners do not notify");
}

#[test]
fn loopback_cleared_on_view_change_reset() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();

    let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
    consensus.push_loopback(msg.into_generic());
    consensus.reset_view_change_state();
    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert!(buf.is_empty());
}

#[test]
fn send_prepare_ok_pushes_to_loopback_when_primary() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();

    let prepare_header = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        view: 0,
        op: 0,
        checksum: 42,
        ..Default::default()
    };

    futures::executor::block_on(send_prepare_ok(&consensus, &prepare_header, true));

    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert_eq!(buf.len(), 1);
    assert_eq!(buf[0].header().command, Command::PrepareOk);

    let typed: Message<PrepareOkHeader> = buf
        .remove(0)
        .try_into_typed()
        .expect("loopback message must be PrepareOk");
    assert_eq!(typed.header().command, Command::PrepareOk);
}

/// A sender's suffix and matching body bytes for a replica that holds every op
/// in `commit..=op` and can serve each body. Checksums derive from `(op, view)`
/// so the hash chain connects, which the merge checks.
fn dvc_with_full_suffix(
    replica: u8,
    view: u32,
    log_view: u32,
    op: u64,
    commit: u64,
) -> (iggy_binary_protocol::DoViewChangeHeader, Body) {
    dvc_with_suffix(replica, view, log_view, op, commit, None)
}

/// As [`dvc_with_full_suffix`], but `withhold_body` names one op whose present
/// bit is cleared: header held, body unservable. A quorum where every sender
/// withholds the same op decides nothing yet.
fn dvc_with_suffix(
    replica: u8,
    view: u32,
    log_view: u32,
    op: u64,
    commit: u64,
    withhold_body: Option<u64>,
) -> (iggy_binary_protocol::DoViewChangeHeader, Body) {
    use iggy_binary_protocol::DoViewChangeHeader;

    let headers = suffix_headers(commit, op, log_view);
    let body = encode_body(&headers);
    let mut present = if headers.is_empty() {
        0
    } else {
        (1u128 << headers.len()) - 1
    };
    if let Some(withheld) = withhold_body
        && let Some(index) = headers.iter().position(|header| header.op == withheld)
    {
        present &= !(1u128 << index);
    }
    let header = DoViewChangeHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 0,
        size: u32::try_from(std::mem::size_of::<DoViewChangeHeader>() + body.len())
            .expect("synthetic DVC frame fits u32"),
        view,
        release: 0,
        command: Command::DoViewChange,
        replica,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        op,
        commit,
        group: 0,
        log_view,
        flags: 0,
        reserved: [0; 3],
        incarnation: 0,
        reserved_tail: [0; 40],
        partition_incarnation: 0,
        nack_bitset: 0,
        present_bitset: present,
    };
    (header, body)
}

/// A DVC carrying `op` and `commit` only. Abstention: counts toward the
/// view-change quorum, says nothing about any op.
fn dvc_numbers_only(
    replica: u8,
    view: u32,
    log_view: u32,
    op: u64,
    commit: u64,
) -> (iggy_binary_protocol::DoViewChangeHeader, Body) {
    use iggy_binary_protocol::DoViewChangeHeader;

    let headers: Vec<PrepareHeader> = Vec::new();
    let body = encode_body(&headers);
    let header = DoViewChangeHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 0,
        size: u32::try_from(std::mem::size_of::<DoViewChangeHeader>() + body.len())
            .expect("synthetic DVC frame fits u32"),
        view,
        release: 0,
        command: Command::DoViewChange,
        replica,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        op,
        commit,
        group: 0,
        log_view,
        flags: 0,
        reserved: [0; 3],
        incarnation: 0,
        reserved_tail: [0; 40],
        partition_incarnation: 0,
        nack_bitset: 0,
        present_bitset: 0,
    };
    (header, body)
}

/// Headers for `low..=high`, high-to-low as a suffix requires, sealed and
/// chained the way a real producer writes them.
///
/// Built ascending so each `parent` is the previous entry's real identity, then
/// reversed. The decoder recomputes both, so fabricated checksums are rejected
/// before the code under test sees them.
fn suffix_headers(low: u64, high: u64, view: u32) -> Vec<PrepareHeader> {
    if high == 0 {
        return Vec::new();
    }
    let mut parent = 0u128;
    let mut ascending = Vec::new();
    for op in low.max(1)..=high {
        let mut header = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            operation: iggy_binary_protocol::Operation::CreateStream,
            op,
            view,
            parent,
            // Strictly increasing with op, so the suffix reads decreasing.
            timestamp: op,
            // Zero so the DVC's own commit drives `commit_max`.
            commit: 0,
            ..Default::default()
        };
        header.checksum = header.identity_checksum();
        parent = header.checksum;
        ascending.push(header);
    }
    ascending.reverse();
    ascending
}

fn svc_header(replica: u8, view: u32) -> iggy_binary_protocol::StartViewChangeHeader {
    iggy_binary_protocol::StartViewChangeHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 0,
        size: u32::try_from(std::mem::size_of::<
            iggy_binary_protocol::StartViewChangeHeader,
        >())
        .expect("header fits u32"),
        view,
        release: 0,
        command: Command::StartViewChange,
        replica,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        group: 0,
        partition_incarnation: 0,
        reserved: [0; 112],
    }
}

/// Install the suffix this replica would read from its own journal.
fn install_local_suffix(
    consensus: &VsrConsensus<NoopBus, LocalPipeline>,
    op: u64,
    commit: u64,
    log_view: u32,
) {
    let headers = suffix_headers(commit, op, log_view);
    consensus.set_local_dvc_suffix(crate::dvc_merge::suffix_all_present(headers));
}

mod storage_recovery;

/// The replica that prepared the head is gone for good, one survivor holds its
/// header without the body and the other never had it. Both survivors are
/// outside the ack set, so the op is truncated and the view starts. Counting the
/// header-only sender as neither copy nor nack instead waits for the crashed
/// replica forever.
#[test]
fn given_a_crashed_body_holder_when_merging_should_truncate_and_start_the_view() {
    // View 3 of 3 replicas elects this one.
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(4);
    // Bit 0 is op 4: its header, never journaled.
    let local = suffix_headers(2, 4, 0);
    consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(local, 0, 0b110));

    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

    // Replica 1 stops at op 3. Replica 2 held the only body and never reports.
    let (dvc, body) = dvc_with_suffix(1, 3, 0, 3, 2, None);
    let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    let pending = consensus
        .pending_view_log()
        .expect("two senders outside op 4's ack set decide it without replica 2");
    assert_eq!(
        pending.op_head, 3,
        "op 4 never committed, so it is truncated"
    );
    assert_eq!(pending.commit_max, 2);
}

/// The shard's refresh, gate included: it re-reads the journal only when the
/// snapshot no longer describes it (`refresh_metadata_dvc_suffix`).
fn refresh_local_suffix_if_stale(
    consensus: &VsrConsensus<NoopBus, LocalPipeline>,
    journal: crate::view_change_quorum::DvcSuffix,
) {
    if consensus.local_dvc_suffix_stale() {
        consensus.set_local_dvc_suffix(journal);
    }
}

/// A backup that adopted a `StartView` sits at the announced head with the
/// bodies still missing, so repair filling one moves neither the head nor the
/// commit point. Tag the snapshot by those two alone and it keeps reading as
/// current, which the merge takes as proof this replica never journaled the op.
#[test]
fn given_a_repaired_body_under_an_unmoved_head_when_tagging_should_read_the_snapshot_stale() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(4);
    let headers = suffix_headers(2, 4, 0);
    consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(headers, 0, 0b110));
    assert!(!consensus.local_dvc_suffix_stale());

    consensus.note_journal_mutation();

    assert!(
        consensus.local_dvc_suffix_stale(),
        "the head and the commit point did not move, so only the journal counter \
         can report the body landing"
    );
    assert!(
        consensus.local_dvc_suffix().is_empty(),
        "a snapshot that no longer describes the log must nack nothing"
    );
}

/// The same op, carried through the merge: once the refresh is allowed to run,
/// this replica offers op 4's body and the peer that never prepared it is one
/// nack short of the quorum, so the view starts keeping the op it acked.
#[test]
fn given_a_repaired_body_under_an_unmoved_head_when_merging_should_keep_the_acked_op() {
    // View 3 of 3 replicas elects this one.
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(4);
    // Adopted the view's header for op 4, body still being repaired.
    let headers = suffix_headers(2, 4, 0);
    consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(
        headers.clone(),
        0,
        0b110,
    ));
    // Repair journals the body and this replica acks it: a replication quorum
    // with the primary, so op 4 is committed even though nobody's commit point
    // has caught up yet.
    consensus.note_journal_mutation();
    refresh_local_suffix_if_stale(&consensus, crate::dvc_merge::suffix_all_present(headers));

    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

    // Replica 1's log stops at op 3, an explicit nack for op 4. Replica 2 is the
    // crashed primary and never reports.
    let (dvc, body) = dvc_with_suffix(1, 3, 0, 3, 2, None);
    let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    let pending = consensus
        .pending_view_log()
        .expect("op 4 is servable from this replica, so the view can start");
    assert_eq!(
        pending.op_head, 4,
        "one nack cannot discard an op this replica journaled and acked"
    );
}

#[test]
fn given_an_undecidable_quorum_when_a_later_dvc_decides_it_should_start_the_view() {
    // Reaching a view-change quorum is not the same as deciding a log. Latching
    // `do_view_change_quorum` at the quorum makes every non-Ready outcome
    // terminal: later DoViewChanges are recorded, but the guard that calls the
    // merge is already false, so the view burns its status timeout for nothing.
    //
    // 5 replicas, view_change quorum 3, replica 0 is primary for view 5.
    let consensus = VsrConsensus::new(1, 0, 5, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(4);
    // This replica holds op 4's header but cannot serve its body. Suffix entries
    // run high-to-low, so bit 0 is op 4: clearing it offers ops 3 and 2 only.
    let local = suffix_headers(2, 4, 0);
    consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(local, 0, 0b110));

    // Two peers abstain, reaching the quorum of 3 and leaving op 4 one nack short.
    // The first brings this replica into view 5, which it announces, before f
    // StartViewChanges arrive, so it sends no DoViewChange of its own.
    for replica in [1u8, 2] {
        let (dvc, body) = dvc_numbers_only(replica, 5, 0, 4, 2);
        let actions = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);
        assert!(
            actions
                .iter()
                .all(|action| matches!(action, VsrAction::SendStartViewChange { view: 5, .. })),
            "{actions:?}"
        );
    }
    assert!(
        consensus.pending_view_log().is_none(),
        "op 4 is neither servable nor provably dead, so nothing may be parked yet"
    );

    // Replica 3 arrives holding the body: the deciding message, still merged.
    let (dvc, body) = dvc_with_full_suffix(3, 5, 0, 4, 2);
    let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    let pending = consensus
        .pending_view_log()
        .expect("the DVC that supplies the missing body must complete the merge");
    assert_eq!(pending.op_head, 4);
    assert_eq!(pending.commit_max, 2);
}

#[test]
fn given_a_sealed_prepare_when_verifying_integrity_should_accept() {
    let message = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.op = 7;
            header.size = u32::try_from(size_of::<PrepareHeader>()).expect("header fits u32");
        },
    );
    let sealed = seal_prepare_checksum(message);
    assert_eq!(verify_prepare_integrity(sealed.header(), &[]), Ok(()));
}

#[test]
fn given_a_prepare_whose_header_was_altered_when_verifying_should_reject() {
    // Downstream compares `checksum` as an opaque token, so without this a frame
    // corrupted in transit is journaled and then re-served to peers from the WAL.
    let message = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.op = 7;
            header.size = u32::try_from(size_of::<PrepareHeader>()).expect("header fits u32");
        },
    );
    let mut sealed = seal_prepare_checksum(message);
    let bytes = &mut sealed.as_mut_slice()[..size_of::<PrepareHeader>()];
    let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(bytes)
        .expect("a prepare header round-trips its own bit pattern");
    header.op = 8;
    assert!(verify_prepare_integrity(&header.clone(), &[]).is_err());
}

#[test]
fn given_an_unsealed_prepare_when_verifying_should_abstain() {
    // The partition plane leaves `checksum` at `CHECKSUM_UNSEALED` and carries a
    // verified `batch_checksum` over the same bytes instead.
    let header = PrepareHeader {
        command: Command::Prepare,
        op: 7,
        ..Default::default()
    };
    assert_eq!(header.checksum, CHECKSUM_UNSEALED);
    assert_eq!(verify_prepare_integrity(&header, &[]), Ok(()));
}

/// A frame carrying `body`, with `size` covering exactly header + body and
/// `checksum_body` sealed over it, as the metadata projection does.
/// `trailing` bytes of garbage past the sealed frame, which `size` does not
/// cover. The buffer is `MESSAGE_ALIGN`ed: `PrepareHeader` holds `u128`s, so a
/// `Vec<u8>` would only be 16-aligned by the allocator's good graces and miri
/// rejects the cast.
fn sealed_frame(body: &[u8], trailing: usize) -> Owned<MESSAGE_ALIGN> {
    let size = size_of::<PrepareHeader>() + body.len();
    let mut frame = Owned::<MESSAGE_ALIGN>::zeroed(size + trailing);
    let bytes = frame.as_mut_slice();
    bytes[size_of::<PrepareHeader>()..size].copy_from_slice(body);
    bytes[size..].fill(0xAA);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut bytes[..size_of::<PrepareHeader>()],
    );
    header.command = Command::Prepare;
    header.op = 7;
    header.size = u32::try_from(size).expect("fits u32");
    header.checksum_body = u128::from(calculate_checksum(body));
    frame
}

fn frame_header(frame: &Owned<MESSAGE_ALIGN>) -> PrepareHeader {
    *bytemuck::checked::from_bytes::<PrepareHeader>(&frame.as_slice()[..size_of::<PrepareHeader>()])
}

#[test]
fn given_a_prepare_whose_body_was_altered_when_verifying_should_reject() {
    let mut frame = sealed_frame(b"body", 0);
    let header = frame_header(&frame);
    assert_eq!(verify_prepare_integrity(&header, frame.as_slice()), Ok(()));

    *frame
        .as_mut_slice()
        .last_mut()
        .expect("the frame has a body") ^= 1;
    assert!(verify_prepare_integrity(&header, frame.as_slice()).is_err());
}

#[test]
fn given_bytes_past_the_frame_size_when_verifying_should_ignore_them() {
    // `try_from` accepts a buffer longer than `size` without trimming; hashing to
    // the end would reject a correctly sealed prepare and disagree with the WAL scan.
    let padded = sealed_frame(b"body", 16);
    let header = frame_header(&padded);
    assert_eq!(
        verify_prepare_integrity(&header, padded.as_slice()),
        Ok(()),
        "only the bytes `size` covers are the body"
    );
}

#[test]
fn given_a_size_that_overruns_the_buffer_when_verifying_should_reject() {
    // Truncated frame, header still claims the full length: the body it names is
    // not there to hash.
    let frame = sealed_frame(b"body", 0);
    let header = frame_header(&frame);

    let truncated = &frame.as_slice()[..frame.as_slice().len() - 1];
    assert!(verify_prepare_integrity(&header, truncated).is_err());
}

#[test]
fn given_a_parked_merge_when_not_yet_started_should_not_advance_log_view() {
    // `log_view` claims "my log IS the log this view decided", which is what
    // makes a sender canonical next time. Raising it when the merge parks, before
    // the merged head is installed, lets a primary-elect that never finishes
    // repair vote as canonical carrying its own stale head, and ops the merge
    // kept then fall outside the next scan range, dropped with no nack.
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(3);
    install_local_suffix(&consensus, 3, 2, 0);
    assert_eq!(consensus.log_view(), 0);

    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));
    let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
    let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    assert!(consensus.pending_view_log().is_some(), "the merge parks");
    assert_eq!(
        consensus.log_view(),
        0,
        "a parked merge has installed nothing, so log_view must still \
         describe the log this replica actually holds"
    );
    assert_eq!(consensus.view(), 3, "the view itself did advance");

    let _ = consensus.start_pending_view(PlaneKind::Metadata);
    assert_eq!(
        consensus.log_view(),
        3,
        "installing the merged head is what earns the log_view claim"
    );
}

#[test]
fn given_a_started_view_when_its_head_is_unapplied_should_report_the_view_start_unapplied() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    assert!(
        consensus.applied_view_start(),
        "a replica that started no view has nothing to apply"
    );
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(3);
    install_local_suffix(&consensus, 3, 2, 0);
    let _ = consensus.handle_start_view_change(PlaneKind::Partitions, &svc_header(1, 3));
    let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
    let _ = consensus.handle_do_view_change(PlaneKind::Partitions, &dvc, &body);
    let _ = consensus.start_pending_view(PlaneKind::Partitions);
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!((consensus.commit_min(), consensus.commit_max()), (2, 2));
    assert!(
        !consensus.applied_view_start(),
        "op 3 can be a write that the old view acknowledged, and \
         commit_min == commit_max does not cover it"
    );
    assert!(
        !crate::is_settled_primary(&consensus),
        "the superblock does not hold the started view yet"
    );
    consensus.mark_superblock_durable(consensus.view(), consensus.log_view());
    assert!(crate::is_settled_primary(&consensus));
    assert!(!crate::is_applied_settled_primary(&consensus));

    consensus.advance_commit_max(3);
    consensus.advance_commit_min(3);
    assert!(consensus.applied_view_start());
    assert!(crate::is_applied_settled_primary(&consensus));
}

#[test]
fn given_parked_view_repair_when_starting_should_rebuild_only_unapplied_ops() {
    const MERGED_COMMIT: u64 = 2;
    const HEAD: u64 = 5;
    const VIEW: u32 = 3;

    for (applied_before, repaired_to, expected_start) in [
        (2, 3, Some(4)),
        (2, 5, None),
        (2, 2, Some(3)),
        (0, 0, Some(3)),
    ] {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(applied_before, MERGED_COMMIT);
        consensus.sequencer().set_sequence(HEAD);
        install_local_suffix(&consensus, HEAD, MERGED_COMMIT, 0);
        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, VIEW));
        let (dvc, body) = dvc_with_full_suffix(2, VIEW, 0, HEAD, MERGED_COMMIT);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);
        let merged = consensus.pending_view_log().expect("the view is parked");
        assert_eq!(merged.commit_max, MERGED_COMMIT);

        // Repair may apply a verified prefix after the DVC quorum is frozen.
        for op in applied_before + 1..=repaired_to {
            consensus.advance_commit_max(op);
            consensus.advance_commit_min(op);
        }
        assert_eq!(consensus.log_view(), 0);
        consensus.settle_view_log_proof();
        let actions = consensus.start_pending_view(PlaneKind::Metadata);
        let mut rebuilt_from = None;
        for action in actions {
            match action {
                VsrAction::CommitJournal => {
                    for op in consensus.commit_min() + 1..=consensus.commit_max() {
                        consensus.advance_commit_min(op);
                    }
                }
                VsrAction::RebuildPipeline { from_op, to_op } => {
                    rebuilt_from = Some(from_op);
                    assert_eq!(to_op, HEAD);
                    consensus.with_pipeline_mut(|pipeline| {
                        for op in from_op..=to_op {
                            let header = *merged
                                .headers
                                .iter()
                                .find(|header| header.op == op)
                                .expect("the decided history is available");
                            let mut entry = PipelineEntry::new(header);
                            entry.add_ack(consensus.replica());
                            pipeline.push(entry);
                        }
                    });
                }
                VsrAction::SendStartViewChange { .. }
                | VsrAction::SendDoViewChange { .. }
                | VsrAction::SendRequestStartView { .. }
                | VsrAction::SendStartView { .. }
                | VsrAction::SendPrepareOk { .. }
                | VsrAction::RetransmitPrepares { .. }
                | VsrAction::RetryLocalWrite { .. }
                | VsrAction::SendCommit { .. }
                | VsrAction::SendCommitReply { .. }
                | VsrAction::SendRecoveryChallenge { .. } => {}
            }
        }
        assert_eq!(
            rebuilt_from, expected_start,
            "repair applied through {repaired_to}"
        );

        for header in merged
            .headers
            .iter()
            .rev()
            .filter(|header| header.op > repaired_to.max(MERGED_COMMIT))
        {
            let ack = PrepareOkHeader {
                command: Command::PrepareOk,
                view: VIEW,
                replica: 1,
                op: header.op,
                prepare_checksum: header.checksum,
                ..Default::default()
            };
            assert!(ack_quorum_reached(&consensus, PlaneKind::Metadata, &ack));
            let ready =
                peek_committable_head(&consensus).expect("the next op must commit in this view");
            assert_eq!(ready.checksum, header.checksum);
            assert_eq!(consensus.pop_committed_prepare().unwrap().header, ready);
            consensus.advance_commit_min(ready.op);
        }
        assert_eq!(consensus.view(), VIEW);
        assert_eq!(consensus.status(), Status::Normal);
        assert_eq!(consensus.commit_min(), HEAD);
        assert!(consensus.pipeline_is_empty());
        assert!(consensus.applied_view_start());
        assert_eq!(
            consensus.last_prepare_checksum(),
            merged.headers[0].checksum
        );
    }
}

#[test]
fn loopback_cleared_on_complete_view_change_as_primary() {
    // 3 replicas, replica 0 is primary for view 0 (and view 3: 3 % 3 = 0).
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(3);
    install_local_suffix(&consensus, 3, 2, 0);

    // SVC from replica 1, view 3. Replica 0 advances, records own SVC+DVC and
    // replica 1's SVC. DVC quorum needs 2; have 1.
    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

    // Stale loopback queued between SVC and DVC quorum.
    let stale_msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
    consensus.push_loopback(stale_msg.into_generic());

    // DVC from replica 2 forms the quorum and the merge settles the log.
    let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
    let actions = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    // Parked: nothing is announced until the journal can serve it.
    assert!(
        actions.is_empty(),
        "a merged view change must announce nothing until repair completes"
    );
    let pending = consensus
        .pending_view_log()
        .expect("a decidable quorum must park a merged log");
    assert_eq!(pending.op_head, 3);
    assert_eq!(pending.commit_max, 2);
    assert_eq!(consensus.status(), Status::ViewChange);

    // Stale loopback must be cleared.
    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert!(
        buf.is_empty(),
        "loopback queue must be empty after view change completion"
    );

    // Journal now covers the merged log, so the view starts and announces.
    let actions = consensus.start_pending_view(PlaneKind::Metadata);
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, crate::VsrAction::SendStartView { .. })),
        "expected SendStartView once the view starts"
    );
    assert_eq!(consensus.status(), Status::Normal);
    assert!(
        consensus.pending_view_log().is_none(),
        "starting the view must consume the parked log"
    );
}

/// Refusing to start a view must not be terminal.
///
/// A parked merge leaves the replica in `ViewChange` announcing nothing if the
/// bodies never arrive, which is the intended trade against losing data but has
/// to stay recoverable: the status timeout votes for the next view, and the
/// quorum that joins the vote drops the parked log. Reusing a log merged for a
/// superseded view would leak a truncation decided there into a view that never
/// voted for it.
/// A `StartView` from the view's primary, optionally carrying the view's
/// canonical headers.
fn start_view_with_suffix(
    replica: u8,
    view: u32,
    op: u64,
    commit: u64,
    with_suffix: bool,
) -> (iggy_binary_protocol::StartViewHeader, Body) {
    use iggy_binary_protocol::StartViewHeader;

    let body = if with_suffix {
        encode_body(&suffix_headers(commit, op, view))
    } else {
        Body::new(BODY_ALIGN)
    };
    let header = StartViewHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 1,
        size: u32::try_from(std::mem::size_of::<StartViewHeader>() + body.len())
            .expect("synthetic StartView fits u32"),
        view,
        release: 0,
        command: Command::StartView,
        replica,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        op,
        commit,
        group: 0,
        partition_incarnation: 0,
        reserved: [0; 80],
        incarnation: 0,
    };
    (header, body)
}

/// Encode headers as a control-message body.
///
/// Aligned, because `dvc_suffix_decode` uses a checked `bytemuck` cast per
/// 256-byte chunk: a `Vec<u8>` body reports `MalformedHeader` for entry 0
/// instead of the failure under test. glibc over-aligns these; Miri does not.
fn encode_body(headers: &[PrepareHeader]) -> Body {
    let mut body = Body::with_capacity(BODY_ALIGN, std::mem::size_of_val(headers));
    for header in headers {
        body.extend_from_slice(bytemuck::bytes_of(header));
    }
    body
}

#[test]
fn given_a_corrupted_suffix_entry_when_decoding_should_reject_the_frame() {
    // The worst failure mode: a flipped bit in a canonical sender's header makes
    // it canonical for the view, so honest senders read as disagreeing and can
    // reach a nack quorum against a committed op. Recomputing keeps that out.
    let mut headers = suffix_headers(2, 4, 1);
    headers[0].timestamp ^= 0xFF;
    let body = encode_body(&headers);

    let error = crate::dvc_suffix_decode(&body, 4, 0, 0)
        .expect_err("a header that does not match its own checksum must be rejected");
    assert_eq!(error, crate::DvcSuffixError::ChecksumMismatch { index: 0 });
}

#[test]
fn given_a_broken_suffix_chain_when_decoding_should_reject_the_frame() {
    // Well-sealed entries that do not link: a log, not a bag of records.
    let mut headers = suffix_headers(2, 4, 1);
    headers[0].parent ^= 0xFF;
    headers[0].checksum = headers[0].identity_checksum();
    let body = encode_body(&headers);

    let error = crate::dvc_suffix_decode(&body, 4, 0, 0)
        .expect_err("a suffix whose entries do not chain must be rejected");
    assert_eq!(error, crate::DvcSuffixError::ChainBreak { index: 1 });
}

#[test]
fn given_a_suffix_with_mixed_view_stamps_when_decoding_should_be_accepted() {
    // A stitched suffix: a held op keeps the view that delivered it, a repaired
    // neighbour carries the view that decided it. Rejecting drops the sender's
    // vote forever (the retransmit is byte-identical) and the cluster can fail to
    // elect. No re-seal: `identity_checksum` excludes `view`.
    let mut headers = suffix_headers(2, 4, 2);
    headers[1].view = 1;
    let body = encode_body(&headers);

    let suffix = crate::dvc_suffix_decode(&body, 4, 0, 0)
        .expect("a stitched suffix with mixed view stamps must decode");
    assert_eq!(suffix.len(), 3);
}

#[test]
fn given_an_unsealed_suffix_when_decoding_should_be_accepted() {
    // The on-disk sentinel: suffixes are read out of the journal, which may hold
    // pre-seal entries. Both planes seal newly prepared headers.
    let headers: Vec<PrepareHeader> = suffix_headers(2, 4, 1)
        .into_iter()
        .map(|mut header| {
            header.checksum = 0;
            header.parent = 0;
            header
        })
        .collect();
    let body = encode_body(&headers);

    let suffix =
        crate::dvc_suffix_decode(&body, 4, 0, 0).expect("an unsealed suffix must still decode");
    assert_eq!(suffix.len(), 3);
}

#[test]
fn given_start_view_with_suffix_when_adopted_should_record_the_canonical_headers() {
    // The backup keeps the view's headers so its repair ingest can reject a body
    // that disagrees with the view's decision, and so a disagreeing local entry
    // is reported rather than silently blocking its own repair forever.
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();

    // Replica 1 is primary for view 1 (1 % 3).
    let (header, body) = start_view_with_suffix(1, 1, 5, 3, true);
    let actions = consensus.handle_start_view(PlaneKind::Metadata, &header, &body);

    assert!(!actions.is_empty(), "a valid StartView must be adopted");
    assert_eq!(consensus.status(), Status::Normal);
    assert_eq!(consensus.sequencer().current_sequence(), 5);

    let recorded = consensus
        .pending_view_log()
        .expect("an adopted StartView carrying a suffix must record its headers");
    assert_eq!(recorded.op_head, 5);
    assert_eq!(recorded.commit_max, 3);
    assert_eq!(
        recorded.headers.iter().map(|h| h.op).collect::<Vec<_>>(),
        vec![5, 4, 3],
        "headers run high-to-low from the head down to the announced commit"
    );
}

#[test]
fn given_start_view_without_suffix_when_adopted_should_keep_proof_pending() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    let (header, body) = start_view_with_suffix(1, 1, 5, 3, false);
    assert!(body.is_empty());
    let actions = consensus.handle_start_view(PlaneKind::Metadata, &header, &body);

    assert!(!actions.is_empty());
    assert_eq!(consensus.sequencer().current_sequence(), 5);
    let pending = consensus.pending_view_log().unwrap();
    assert_eq!(pending.op_head, 5);
    assert_eq!(pending.headers, [] as [PrepareHeader; 0]);
    assert!(consensus.view_log_unproven());
}

#[test]
fn given_parked_view_change_when_a_quorum_votes_after_its_status_timeout_should_drop_merged_log() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(2, 2);
    consensus.sequencer().set_sequence(3);
    install_local_suffix(&consensus, 3, 2, 0);

    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));
    let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
    let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    // Parked: no shard here reports coverage, so the view never starts.
    assert!(consensus.pending_view_log().is_some());
    assert_eq!(consensus.status(), Status::ViewChange);
    let parked_view = consensus.view();

    // The status timeout votes for the next view and keeps the parked merge,
    // which can still start the view once repair covers it.
    let next_view = parked_view + 1;
    let voted = (0..crate::TimeoutManager::VIEW_CHANGE_STATUS_TICKS)
        .flat_map(|_| advance_and_tick(&consensus, PlaneKind::Metadata))
        .any(|action| {
            matches!(action, VsrAction::SendStartViewChange { view, .. } if view == next_view)
        });
    assert!(
        voted,
        "a parked view change must still vote on the status timeout"
    );
    assert_eq!(consensus.view(), parked_view);
    assert!(consensus.pending_view_log().is_some());

    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, next_view));

    assert_eq!(consensus.view(), next_view);
    assert!(
        consensus.pending_view_log().is_none(),
        "the superseded merged log must be dropped, not carried into the next view"
    );
    assert_eq!(consensus.status(), Status::ViewChange);
}

/// A merged log may claim an uncommitted range up to the *configured*
/// prepare depth. With a pipeline deeper than the default const, the new
/// primary schedules the rebuild rather than panicking on the old
/// `PIPELINE_PREPARE_QUEUE_MAX` bound.
#[test]
fn given_view_change_range_above_default_when_starting_view_should_rebuild() {
    let depth = crate::PIPELINE_PREPARE_QUEUE_MAX * 2;
    // Strictly above the default const, still within the configured depth.
    let winner_op = (crate::PIPELINE_PREPARE_QUEUE_MAX + 8) as u64;

    // 3 replicas, replica 0 is primary for view 3 (3 % 3 = 0).
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        0,
        NoopBus,
        LocalPipeline::with_capacities(depth, depth * 2),
    );
    consensus.init();
    consensus.sequencer().set_sequence(winner_op);
    install_local_suffix(&consensus, winner_op, 1, 0);

    // SVC from replica 1 moves replica 0 into view 3 and records its own DVC.
    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

    // DVC from replica 2 claims the same deep log, forming quorum.
    let (dvc, body) = dvc_with_full_suffix(2, 3, 0, winner_op, 1);
    let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

    let actions = consensus.start_pending_view(PlaneKind::Metadata);
    assert!(
        actions.iter().any(|action| matches!(
            action,
            VsrAction::RebuildPipeline { from_op: 2, to_op } if *to_op == winner_op
        )),
        "expected RebuildPipeline over the uncommitted range, got {actions:?}"
    );
}

#[test]
fn send_prepare_ok_sends_to_bus_when_not_primary() {
    // Replica 1, view 0; primary=0, so send_or_loopback takes bus path.
    let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();

    let prepare_header = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        view: 0,
        op: 0,
        checksum: 42,
        ..Default::default()
    };

    futures::executor::block_on(send_prepare_ok(&consensus, &prepare_header, true));

    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert!(buf.is_empty(), "non-primary must not loopback");

    let sent = consensus.message_bus().sent.borrow();
    assert_eq!(
        sent.len(),
        1,
        "exactly one PrepareOk must be sent to the bus"
    );
    assert_eq!(
        sent[0].0, 0,
        "addressed to the primary (replica 0 in view 0)"
    );
}

#[test]
fn send_prepare_ok_reports_transport_failure_and_can_be_retried() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();
    let header = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        checksum: 42,
        ..Default::default()
    };
    consensus.message_bus().reject_sends.set(true);
    assert!(!futures::executor::block_on(send_prepare_ok(
        &consensus, &header, true,
    )));
    assert!(consensus.message_bus().sent.borrow().is_empty());

    consensus.message_bus().reject_sends.set(false);
    assert!(futures::executor::block_on(send_prepare_ok(
        &consensus, &header, true,
    )));
    assert_eq!(consensus.message_bus().sent.borrow().len(), 1);
}

struct SpyBus {
    sent: std::cell::RefCell<Vec<(u8, Frozen<MESSAGE_ALIGN>)>>,
    reject_sends: std::cell::Cell<bool>,
    failures: std::cell::RefCell<BTreeMap<u8, SendError>>,
    attempts: std::cell::RefCell<Vec<u8>>,
}

impl SpyBus {
    fn new() -> Self {
        Self {
            sent: std::cell::RefCell::new(Vec::new()),
            reject_sends: std::cell::Cell::new(false),
            failures: std::cell::RefCell::new(BTreeMap::new()),
            attempts: std::cell::RefCell::new(Vec::new()),
        }
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the spy records sends in memory and never waits"
)]
impl MessageBus for SpyBus {
    fn monotonic_micros(&self) -> u64 {
        0
    }

    fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    async fn send_to_replica(
        &self,
        replica: u8,
        data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        self.attempts.borrow_mut().push(replica);
        if self.reject_sends.get() {
            return Err(SendError::ReplicaNotConnected(replica));
        }
        if let Some(error) = self.failures.borrow_mut().remove(&replica) {
            return Err(error);
        }
        self.sent.borrow_mut().push((replica, data));
        Ok(())
    }

    fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
}

#[test]
fn send_or_loopback_routes_self_to_queue() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();

    let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
    futures::executor::block_on(consensus.send_or_loopback(0, msg.into_generic()));

    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert_eq!(buf.len(), 1);
    assert!(consensus.message_bus().sent.borrow().is_empty());
}

#[test]
fn send_or_loopback_routes_other_to_bus() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();

    let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
    futures::executor::block_on(consensus.send_or_loopback(1, msg.into_generic()));

    let mut buf = Vec::new();
    consensus.drain_loopback_into(&mut buf);
    assert!(buf.is_empty());

    let sent = consensus.message_bus().sent.borrow();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, 1);
}

const SUBSET_MEMBERS: [u8; 3] = [4, 1, 3];

fn subset_consensus(self_node: u8) -> VsrConsensus<SpyBus> {
    let consensus = VsrConsensus::with_members(
        1,
        self_node,
        ReplicaSet::new(&SUBSET_MEMBERS).expect("valid members"),
        0,
        SpyBus::new(),
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.init();
    consensus
}

#[test]
fn given_subset_group_when_sending_to_members_should_address_their_nodes() {
    let consensus = subset_consensus(1);
    let message =
        || Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>()).into_generic();

    assert!(futures::executor::block_on(
        consensus.send_or_loopback(0, message())
    ));
    assert!(futures::executor::block_on(
        consensus.send_or_loopback(2, message())
    ));
    assert!(futures::executor::block_on(
        consensus.send_or_loopback(1, message())
    ));
    assert!(matches!(
        futures::executor::block_on(consensus.send_to_member(3, message().into_frozen())),
        Err(SendError::ReplicaNotConnected(3))
    ));

    let mut looped = Vec::new();
    consensus.drain_loopback_into(&mut looped);
    assert_eq!(looped.len(), 1, "member 1 is this node");
    assert_eq!(*consensus.message_bus().attempts.borrow(), [4, 3]);
}

#[test]
fn given_no_link_to_a_member_when_sending_should_count_it_out_of_sync() {
    let consensus = subset_consensus(4);
    let send = |consensus: &VsrConsensus<SpyBus>| {
        futures::executor::block_on(
            consensus.send_to_member(
                1,
                Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>())
                    .into_generic()
                    .into_frozen(),
            ),
        )
    };
    assert_eq!(consensus.in_sync_members(crate::MEMBER_LAG_MAX), Some(3));

    consensus.message_bus().reject_sends.set(true);
    assert!(send(&consensus).is_err());
    assert_eq!(consensus.in_sync_members(crate::MEMBER_LAG_MAX), Some(2));

    consensus.message_bus().reject_sends.set(false);
    send(&consensus).expect("the link is back");
    assert_eq!(consensus.in_sync_members(crate::MEMBER_LAG_MAX), Some(3));
}

#[test]
fn given_subset_group_when_replicating_should_send_to_each_member_node() {
    let consensus = subset_consensus(4);
    futures::executor::block_on(replicate_frozen_prepare(
        &consensus,
        prepare_message(1, 0, 42).into_frozen(),
    ))
    .expect("both backups are connected");
    assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 3]);

    let consensus = subset_consensus(4);
    consensus
        .message_bus()
        .failures
        .borrow_mut()
        .insert(1, SendError::ReplicaNotConnected(1));
    let result = futures::executor::block_on(replicate_frozen_prepare(
        &consensus,
        prepare_message(1, 0, 42).into_frozen(),
    ));
    assert!(result.is_err(), "the unreachable backup stays visible");
    assert_eq!(
        *consensus.message_bus().attempts.borrow(),
        [1, 3],
        "node 3 still gets its copy"
    );
}

/// `advance_commit_min` is strictly sequential, so draining op 7 with 6 never
/// applied panics the shard pump. The commit gate must hold instead.
#[test]
fn given_a_hole_below_the_head_when_committing_should_hold_the_head() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(5, 5);

    // Op 6 never arrived; 7 and 8 did, and the cluster committed through 8.
    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(7, 0, 70));
    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(8, 70, 80));
    consensus.advance_commit_max(8);

    assert!(
        peek_committable_head(&consensus).is_none(),
        "the head is covered by the frontier but op 6 is not applied"
    );
    assert_eq!(
        consensus.pipeline_head_header().map(|header| header.op),
        Some(7),
        "holding must not consume the entry"
    );
}

/// The shape the journal-walk caps prevent. The gate must still refuse it:
/// re-applying an applied op panics `advance_commit_min`.
#[test]
fn given_an_applied_head_when_committing_should_refuse_it() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(4, 4);

    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(5, 0, 50));
    consensus.advance_commit_max(6);
    // The journal walk got there first and applied 5 and 6 out of the WAL.
    consensus.advance_commit_min(5);
    consensus.advance_commit_min(6);

    assert!(
        peek_committable_head(&consensus).is_none(),
        "op 5 is already applied; re-applying it panics advance_commit_min"
    );
    assert_eq!(consensus.pipeline_head_header().unwrap().op, 5);
}

#[test]
fn drains_only_up_to_commit_frontier_even_without_quorum_flags() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    // Pipeline opens at op 5, so the state machine must already be through 4.
    consensus.restore_commit_state(4, 4);

    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(5, 0, 50));
    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(6, 50, 60));
    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(7, 60, 70));

    consensus.advance_commit_max(6);
    let mut drained_ops = Vec::new();
    while let Some(header) = peek_committable_head(&consensus) {
        assert_eq!(consensus.pop_committed_prepare().unwrap().header, header);
        consensus.advance_commit_min(header.op);
        drained_ops.push(header.op);
    }

    assert_eq!(drained_ops, vec![5, 6]);
    assert_eq!(
        consensus.pipeline_head_header().map(|header| header.op),
        Some(7)
    );
}

// A deny echoes the request frame with an empty body, carries the error
// code in `status`, and keeps `op` at 0 even when the group has committed
// ops -- reply consumers read `op == 0` as "nothing committed", and the
// deny must never be mistaken for a committed reply.
#[test]
fn deny_reply_from_request_stamps_status_and_commits_nothing() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.advance_commit_max(4);

    let request = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::DeleteConsumerOffset,
        client: 42,
        request: 7,
        ..Default::default()
    };
    let status = 3021;
    let reply = build_deny_reply_from_request(&consensus, &request, status);

    let header = reply.header();
    assert_eq!(header.command, Command::Reply);
    assert_eq!(header.status, status);
    assert_eq!(header.op, 0, "a deny commits nothing");
    assert_eq!(header.commit, 4);
    assert_eq!(header.client, 42);
    assert_eq!(header.request, 7);
    assert_eq!(header.operation, Operation::DeleteConsumerOffset);
    assert_eq!(
        header.size as usize,
        std::mem::size_of::<ReplyHeader>(),
        "deny reply body must be empty"
    );
    assert!(header.validate().is_ok());
}

fn header_with_checksum(op: u64, checksum: u128) -> PrepareHeader {
    PrepareHeader {
        command: Command::Prepare,
        op,
        checksum,
        ..Default::default()
    }
}

#[test]
fn given_lower_backfill_when_resolving_repaired_frontier_should_not_rewind() {
    let headers = BTreeMap::from([
        (169, header_with_checksum(169, 1690)),
        (170, header_with_checksum(170, 1700)),
        (171, header_with_checksum(171, 1710)),
    ]);

    let update = repaired_frontier_update(171, |op| headers.get(&op).copied());

    // Not a rewind: the frontier does not move, and the checksum re-anchors
    // on the entry the sequencer already points at rather than on the
    // backfill that just arrived below it.
    assert_eq!(update, Some((171, 1710)));
}

#[test]
fn given_gap_closure_when_resolving_repaired_frontier_should_use_new_head_checksum() {
    let headers = BTreeMap::from([
        (170, header_with_checksum(170, 1700)),
        (171, header_with_checksum(171, 1710)),
        (172, header_with_checksum(172, 1720)),
    ]);

    let update = repaired_frontier_update(169, |op| headers.get(&op).copied());

    assert_eq!(update, Some((172, 1720)));
}

#[test]
fn given_view_suffix_when_proving_local_history_should_distinguish_gaps_from_divergence() {
    let local: Vec<_> = (3..=6)
        .map(|op| PrepareHeader {
            op,
            parent: u128::from(op - 1),
            commit: 2,
            checksum: u128::from(op),
            ..Default::default()
        })
        .collect();
    let canonical = [*local.last().unwrap()];
    let proof = |floor, entries: &[PrepareHeader], canonical: &[PrepareHeader]| {
        let held: BTreeMap<_, _> = entries.iter().map(|header| (header.op, *header)).collect();
        view_log_proof(floor, canonical, 6, |op| held.get(&op).copied())
    };
    assert_eq!(proof(2, &local, &canonical), ViewLogProof::Proven);
    let mut gap = local.clone();
    gap.remove(2);
    assert_eq!(
        proof(2, &gap, &canonical),
        ViewLogProof::Missing {
            op: 5,
            unproven_through: 5
        }
    );
    let bridged = [local[3], local[2]];
    assert_eq!(
        proof(2, &gap, &bridged),
        ViewLogProof::Missing {
            op: 5,
            unproven_through: 0,
        },
        "a canonical header proves the prefix even while its body is missing"
    );
    let mut off_chain = bridged;
    off_chain[1].checksum += 10;
    assert_eq!(
        proof(2, &gap, &off_chain),
        ViewLogProof::Missing {
            op: 5,
            unproven_through: 5
        },
        "a canonical header off the chain is no header, and nothing is held to remove"
    );
    gap[1].checksum += 10;
    assert_eq!(
        proof(2, &gap, &bridged),
        ViewLogProof::Divergent { first: 4, last: 4 }
    );
    assert_eq!(
        proof(2, &gap, &canonical),
        ViewLogProof::Missing {
            op: 5,
            unproven_through: 5
        },
        "a gap cannot prove the held prefix divergent"
    );
    gap.insert(2, local[2]);
    assert_eq!(
        proof(2, &gap, &canonical),
        ViewLogProof::Divergent { first: 4, last: 4 }
    );
    assert_eq!(
        proof(2, &local, &[]),
        ViewLogProof::Missing {
            op: 6,
            unproven_through: 6
        }
    );
    assert_eq!(proof(6, &local, &[]), ViewLogProof::Proven);
}

/// A backup that adopted a view holding only the head body proves the rest
/// through canonical headers, and repairs from the reported op up to the head.
/// Reporting the highest missing body fetched one body per round trip, each
/// open to a stall retry, so a full pipeline took hundreds of ticks to commit.
#[test]
fn given_bridged_bodies_missing_when_proving_history_should_report_the_lowest() {
    const FLOOR: u64 = 2;
    const HEAD: u64 = 6;
    let canonical: Vec<_> = (FLOOR + 1..=HEAD)
        .rev()
        .map(|op| PrepareHeader {
            op,
            parent: u128::from(op - 1),
            checksum: u128::from(op),
            ..Default::default()
        })
        .collect();
    let head = canonical[0];

    assert_eq!(
        view_log_proof(FLOOR, &canonical, HEAD, |op| (op == HEAD).then_some(head)),
        ViewLogProof::Missing {
            op: FLOOR + 1,
            unproven_through: 0,
        },
        "a repair window opened above the lowest missing body leaves it for another round"
    );
}

#[test]
fn given_a_divergent_run_when_proving_history_should_report_the_whole_proven_run() {
    const FLOOR: u64 = 2;
    const FIRST: u64 = FLOOR + 1;
    const DIVERGENT: u64 = 32;
    const LAST: u64 = FIRST + DIVERGENT - 1;
    const HEAD: u64 = LAST + 3;
    const UNKNOWN: u64 = FIRST + 10;
    const HOLE: u64 = FIRST + 20;
    const COMMITTED: u64 = FIRST + 4;
    const STALE: u128 = 1 << 64;
    let view = |op: u64| PrepareHeader {
        op,
        parent: u128::from(op - 1),
        checksum: u128::from(op),
        ..Default::default()
    };
    let held: BTreeMap<_, _> = (1..=HEAD)
        .map(|op| {
            let mut header = view(op);
            if (FIRST..=LAST).contains(&op) {
                header.checksum += STALE;
                if op > FIRST {
                    header.parent += STALE;
                }
            }
            (op, header)
        })
        .collect();
    let canonical: Vec<_> = (FLOOR + 1..=HEAD).rev().map(view).collect();
    let proof = |floor, held: &BTreeMap<u64, PrepareHeader>, canonical: &[PrepareHeader]| {
        view_log_proof(floor, canonical, HEAD, |op| held.get(&op).copied())
    };

    assert_eq!(
        proof(FLOOR, &held, &canonical),
        ViewLogProof::Divergent {
            first: FIRST,
            last: LAST
        }
    );
    let unknown: Vec<_> = canonical
        .iter()
        .copied()
        .filter(|header| header.op != UNKNOWN)
        .collect();
    assert_eq!(
        proof(FLOOR, &held, &unknown),
        ViewLogProof::Divergent {
            first: UNKNOWN,
            last: LAST
        },
        "the header above an unknown op still proves it, but nothing below it"
    );
    let mut holed = held.clone();
    holed.remove(&HOLE);
    assert_eq!(
        proof(FLOOR, &holed, &canonical),
        ViewLogProof::Divergent {
            first: HOLE + 1,
            last: LAST
        },
        "a run never spans a held gap"
    );
    assert_eq!(
        proof(COMMITTED, &held, &canonical),
        ViewLogProof::Divergent {
            first: COMMITTED + 1,
            last: LAST
        },
        "a run never reaches the commit floor"
    );
}

#[test]
fn given_blank_view_slots_when_proving_history_should_wait_for_evidence() {
    const HEAD: u64 = 4;
    let blank = crate::dvc_blank(HEAD);
    let local = PrepareHeader {
        op: HEAD,
        parent: 3,
        checksum: 4,
        ..Default::default()
    };
    for held in [None, Some(local)] {
        assert_eq!(
            view_log_proof(HEAD - 1, &[blank], HEAD, |_| held),
            ViewLogProof::Missing {
                op: HEAD,
                unproven_through: HEAD,
            },
            "a blank head cannot prove either a missing or held prepare divergent"
        );
    }
    assert_eq!(
        view_log_proof(HEAD - 2, &[local, crate::dvc_blank(HEAD - 1)], HEAD, |op| {
            (op == HEAD).then_some(local)
        }),
        ViewLogProof::Missing {
            op: HEAD - 1,
            unproven_through: HEAD - 1,
        },
        "a blank predecessor cannot bridge a proof gap"
    );
}

#[test]
fn given_commit_stamps_when_proving_history_should_require_a_sealed_contiguous_chain() {
    const FLOOR: u64 = 2;
    let headers: Vec<_> = (FLOOR + 1..=6)
        .map(|op| PrepareHeader {
            op,
            parent: u128::from(op - 1),
            checksum: u128::from(op),
            commit: op - 1,
            ..Default::default()
        })
        .collect();
    let proof = |headers: &[PrepareHeader]| {
        view_log_proof(FLOOR, &[], 5, |op| {
            headers.iter().find(|header| header.op == op).copied()
        })
    };
    assert_eq!(proof(&headers), ViewLogProof::Proven);
    for damaged in [0, 1] {
        let mut broken = headers.clone();
        if damaged == 0 {
            broken[1].checksum = CHECKSUM_UNSEALED;
        } else {
            broken[1].parent += 1;
        }
        assert_eq!(
            proof(&broken),
            ViewLogProof::Missing {
                op: 5,
                unproven_through: 5
            },
            "a later commit stamp must not bridge an unsealed or disconnected prefix"
        );
    }
    let mut gap = headers;
    gap.remove(1);
    assert_eq!(
        proof(&gap),
        ViewLogProof::Missing {
            op: 5,
            unproven_through: 5
        }
    );
}

#[test]
fn given_a_repaired_prepare_when_classifying_should_require_evidence_from_the_view_log() {
    const VIEW: u32 = 3;
    const OP: u64 = 5;
    let entry = |op: u64, branch: u128, view: u32| PrepareHeader {
        op,
        parent: u128::from(op - 1) + branch,
        checksum: u128::from(op) + branch,
        view,
        ..Default::default()
    };
    let committed = entry(OP, 0, VIEW - 1);
    let abandoned = entry(OP, 100, VIEW - 2);
    let pending = |headers: &[PrepareHeader], committed_elsewhere: &[PrepareHeader]| MergedLog {
        op_head: OP + 1,
        commit_max: OP + 1,
        headers: headers.to_vec(),
        committed_elsewhere: committed_elsewhere.to_vec(),
    };
    let classify =
        |frame: &PrepareHeader, canonical: &[PrepareHeader], held: &[(PrepareHeader, bool)]| {
            repaired_prepare_evidence(frame, VIEW, Some(&pending(canonical, &[])), |op| {
                held.iter().find(|(header, _)| header.op == op).copied()
            })
        };
    let above = entry(OP + 1, 0, VIEW);
    let below = entry(OP - 1, 0, VIEW - 1);

    assert_eq!(
        classify(&committed, &[committed], &[]),
        RepairEvidence::Proven
    );
    assert_eq!(
        classify(&abandoned, &[committed], &[]),
        RepairEvidence::Contradicted
    );
    let committed_elsewhere = pending(&[], &[committed]);
    for (frame, evidence) in [
        (committed, RepairEvidence::Proven),
        (abandoned, RepairEvidence::Contradicted),
    ] {
        assert_eq!(
            repaired_prepare_evidence(&frame, VIEW, Some(&committed_elsewhere), |_| None),
            evidence
        );
    }
    assert_eq!(classify(&committed, &[above], &[]), RepairEvidence::Proven);
    assert_eq!(
        classify(&committed, &[], &[(above, true)]),
        RepairEvidence::Proven
    );
    assert_eq!(
        classify(&abandoned, &[], &[(above, true)]),
        RepairEvidence::Contradicted
    );
    assert_eq!(
        classify(&entry(OP, 0, VIEW), &[], &[]),
        RepairEvidence::Proven,
        "only this view's primary stamps a prepare with this view"
    );
    assert_eq!(
        classify(&committed, &[], &[(below, true)]),
        RepairEvidence::Unproven,
        "a parent link proves continuity, not identity"
    );
    assert_eq!(
        classify(&committed, &[], &[(above, false)]),
        RepairEvidence::Unproven,
        "an unproven neighbor cannot vouch"
    );
    let stale_below = entry(OP - 1, 100, VIEW - 2);
    assert_eq!(
        classify(&committed, &[], &[(stale_below, true)]),
        RepairEvidence::Contradicted
    );
    assert_eq!(
        classify(&committed, &[], &[(stale_below, false)]),
        RepairEvidence::Contradicted,
        "an unproven frame must not splice onto another branch"
    );
    assert_eq!(
        classify(&committed, &[above], &[(stale_below, false)]),
        RepairEvidence::Proven,
        "a proven frame outranks an unproven neighbor"
    );
    let mut unsealed_below = stale_below;
    unsealed_below.checksum = CHECKSUM_UNSEALED;
    assert_eq!(
        classify(&committed, &[], &[(unsealed_below, true)]),
        RepairEvidence::Unproven
    );
}

/// A vouched neighbor outranks the view stamp. Op 1 has no prepare below it,
/// so whatever a lookup returns for op 0 is no neighbor.
#[test]
fn given_a_vouched_neighbor_when_classifying_should_trust_only_a_real_prepare() {
    const VIEW: u32 = 3;
    let stamped = PrepareHeader {
        op: 5,
        parent: 4,
        checksum: 5,
        view: VIEW,
        ..Default::default()
    };
    let other_branch = PrepareHeader {
        op: 4,
        checksum: 104,
        view: VIEW - 2,
        ..Default::default()
    };
    let held_below = |op| (op == 4).then_some((other_branch, true));
    assert_eq!(
        repaired_prepare_evidence(&stamped, VIEW, None, |_| None),
        RepairEvidence::Proven
    );
    assert_eq!(
        repaired_prepare_evidence(&stamped, VIEW, None, held_below),
        RepairEvidence::Contradicted
    );

    let first = PrepareHeader {
        op: 1,
        checksum: 1,
        view: VIEW - 1,
        ..Default::default()
    };
    let slot_zero = PrepareHeader {
        checksum: 77,
        ..Default::default()
    };
    assert_eq!(
        repaired_prepare_evidence(&first, VIEW, None, |op| {
            (op == 0).then_some((slot_zero, true))
        }),
        RepairEvidence::Unproven
    );
}

#[test]
fn given_a_replication_failure_when_reporting_should_expose_only_a_transport_cause() {
    let transport = PrepareReplicationError::from(SendError::ReplicaNotConnected(2));
    assert!(transport.is_transport());
    let cause = transport.source().expect("the bus error").to_string();
    assert_eq!(cause, "replica 2 not reachable from this node");
    assert_eq!(transport.to_string(), cause);
    for (error, message) in [
        (
            PrepareReplicationError::MalformedPrepare,
            "malformed prepare frame",
        ),
        (
            PrepareReplicationError::UnexpectedCommand {
                command: Command::Reply,
            },
            "expected prepare command, found Reply",
        ),
        (
            PrepareReplicationError::CommittedPrepare {
                op: 4,
                commit_min: 5,
            },
            "prepare op 4 is not above committed op 5",
        ),
    ] {
        assert!(!error.is_transport(), "{message}");
        assert!(error.source().is_none(), "{message}");
        assert_eq!(error.to_string(), message);
    }
}

#[test]
fn given_a_backup_or_a_recovering_primary_when_acks_arrive_should_ignore_them() {
    let primary = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    primary.init();
    assert!(ack_preflight(&primary).is_ok());
    primary.begin_view_probe();
    assert!(matches!(
        ack_preflight(&primary),
        Err(IgnoreReason::NotNormal)
    ));

    let backup = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
    backup.init();
    assert!(matches!(
        ack_preflight(&backup),
        Err(IgnoreReason::NotPrimary)
    ));
}

#[test]
fn given_a_recovering_backup_when_checking_its_repair_session_should_end_it() {
    let consensus = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    assert!(repair_session_live(&consensus));
    consensus.begin_view_probe();
    assert!(!consensus.is_primary_elect());
    assert!(!repair_session_live(&consensus));
}

#[test]
fn given_a_later_op_reaching_quorum_first_when_acked_should_not_commit_past_the_gap() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(1, 0, 10));
    consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(2, 10, 20));
    let ack = |replica, op, prepare_checksum| PrepareOkHeader {
        command: Command::PrepareOk,
        replica,
        op,
        prepare_checksum,
        ..Default::default()
    };
    let acked = |header| ack_quorum_reached(&consensus, PlaneKind::Metadata, &header);

    assert!(!acked(ack(0, 2, 20)));
    assert!(!acked(ack(1, 2, 20)), "op 1 has no quorum yet");
    assert_eq!(consensus.commit_max(), 0);
    assert!(!acked(ack(0, 1, 10)));
    assert!(acked(ack(1, 1, 10)));
    assert_eq!(consensus.commit_max(), 2);
}

/// A head above a hole clears once repair fills it, so it is routine. A head
/// at or below the applied op holds until a view change, so it warns.
#[test]
fn given_a_held_head_when_reporting_should_warn_only_at_or_below_the_applied_op() {
    const COMMIT_MIN: u64 = 5;
    for (head_op, level) in [
        (COMMIT_MIN + 1, tracing::Level::DEBUG),
        (COMMIT_MIN, tracing::Level::WARN),
        (COMMIT_MIN - 1, tracing::Level::WARN),
    ] {
        let events = logged_events(|| {
            report_uncommittable_head(0, head_op, COMMIT_MIN, COMMIT_MIN + 2, 0);
        });
        assert_eq!(
            events.iter().map(|event| event.level).collect::<Vec<_>>(),
            [level],
            "head {head_op}"
        );
    }
}

#[test]
fn given_a_request_answered_without_a_prepare_when_replying_should_stamp_this_replica_and_echo_the_request()
 {
    const CLUSTER: u128 = 9;
    const REPLICA: u8 = 1;
    const VIEW: u32 = 4;
    const COMMIT: u64 = 6;
    let mut consensus = VsrConsensus::new(CLUSTER, REPLICA, 3, 0, NoopBus, LocalPipeline::new());
    consensus.set_view(VIEW);
    consensus.init();
    consensus.advance_commit_max(COMMIT);
    let request = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        client: 42,
        request: 7,
        request_checksum: 0xabcd,
        timestamp: 77,
        ..Default::default()
    };

    let reply =
        build_reply_from_request(&consensus, &request, bytes::Bytes::from_static(b"result"));

    let header = reply.header();
    assert_eq!(
        (header.cluster, header.view, header.replica),
        (CLUSTER, VIEW, REPLICA)
    );
    assert_eq!((header.op, header.commit), (COMMIT, COMMIT));
    assert_eq!(
        (header.client, header.request, header.request_checksum),
        (42, 7, 0xabcd)
    );
    assert_eq!(header.timestamp, 77);
    assert_eq!(header.operation, Operation::SendMessages);
    assert_eq!(reply.body(), b"result");
}

#[test]
fn given_a_request_for_a_group_this_shard_lacks_when_denying_should_answer_its_client() {
    const STATUS: u32 = 3021;
    let request = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        client: 42,
        request: 7,
        ..Default::default()
    };

    let reply = build_deny_reply_from_request_header(&request, STATUS);

    let header = reply.header();
    assert_eq!((header.client, header.request), (42, 7));
    assert_eq!(header.status, STATUS);
    assert_eq!((header.op, header.commit), (0, 0));
}

#[test]
fn given_a_matching_parent_or_a_new_view_when_linking_should_accept_the_prepare() {
    let previous = PrepareHeader {
        view: 1,
        checksum: 10,
        ..Default::default()
    };
    for current in [
        PrepareHeader {
            view: 1,
            parent: 10,
            ..Default::default()
        },
        PrepareHeader {
            view: 2,
            parent: 99,
            ..Default::default()
        },
    ] {
        panic_if_hash_chain_would_break_in_same_view(&previous, &current);
    }
}

#[test]
#[should_panic(expected = "hash chain broken in same view")]
fn given_another_parent_in_the_same_view_when_linking_should_panic() {
    let previous = PrepareHeader {
        view: 1,
        checksum: 10,
        ..Default::default()
    };
    let current = PrepareHeader {
        view: 1,
        parent: 99,
        ..Default::default()
    };
    panic_if_hash_chain_would_break_in_same_view(&previous, &current);
}

/// Each withheld ack closes one gate, and every other gate stays open. Only
/// the metadata plane certifies its history, so the replica is a metadata one.
#[test]
fn given_one_closed_ack_gate_when_sending_prepare_ok_should_withhold_it() {
    type Close = fn(&VsrConsensus<SpyBus>);
    let header = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        checksum: 42,
        ..Default::default()
    };
    let backup = || {
        let consensus =
            VsrConsensus::new(1, 1, 3, METADATA_GROUP, SpyBus::new(), LocalPipeline::new());
        consensus.init();
        consensus
    };
    let closed_gates = |consensus: &VsrConsensus<SpyBus>| {
        [
            consensus.is_transferring(),
            consensus.view_log_unproven(),
            !consensus.history_certified(),
            !consensus.may_acknowledge(),
        ]
    };
    let gates: [(&str, Close); 4] = [
        ("state transfer", |consensus| {
            consensus.begin_state_transfer_await();
        }),
        ("unproven view log", |consensus| {
            consensus.fence_view_log(1, 1);
        }),
        ("uncertified history", |consensus| consensus.set_log_view(1)),
        ("no history record", |consensus| {
            consensus.set_copy_history(CopyHistory::Unbuilt);
        }),
    ];
    for (closed, (gate, close)) in gates.into_iter().enumerate() {
        let consensus = backup();
        close(&consensus);
        let mut expected = [false; 4];
        expected[closed] = true;
        assert_eq!(closed_gates(&consensus), expected, "{gate}");
        assert_eq!(consensus.status(), Status::Normal, "{gate}");
        assert!(
            !futures::executor::block_on(send_prepare_ok(&consensus, &header, true)),
            "{gate}"
        );
        assert!(consensus.message_bus().sent.borrow().is_empty(), "{gate}");
    }
    assert!(futures::executor::block_on(send_prepare_ok(
        &backup(),
        &header,
        true
    )));
}

#[test]
fn given_a_persisted_prepare_when_acknowledging_should_echo_its_identity_and_this_commit() {
    const COMMIT: u64 = 3;
    let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
    consensus.init();
    consensus.restore_commit_state(COMMIT, COMMIT);
    let prepare = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        checksum: 42,
        parent: 41,
        timestamp: 77,
        request: 9,
        operation: Operation::SendMessages,
        ..Default::default()
    };

    assert!(futures::executor::block_on(send_prepare_ok(
        &consensus, &prepare, true
    )));

    let sent = consensus.message_bus().sent.borrow();
    let ack = bytemuck::checked::try_from_bytes::<PrepareOkHeader>(
        &sent[0].1.as_slice()[..size_of::<PrepareOkHeader>()],
    )
    .expect("a PrepareOk header");
    assert_eq!((ack.cluster, ack.replica, ack.view), (1, 1, 0));
    assert_eq!((ack.op, ack.commit), (prepare.op, COMMIT));
    assert_eq!((ack.prepare_checksum, ack.parent), (42, 41));
    assert_eq!((ack.timestamp, ack.request), (77, 9));
    assert_eq!(ack.operation, Operation::SendMessages);
}

/// A divergent run ends at a held entry the view agrees with and at a view
/// header off the chain, even while older entries still differ.
#[test]
fn given_a_divergent_run_above_agreeing_or_unknown_history_when_proving_should_stop_there() {
    const FLOOR: u64 = 2;
    const HEAD: u64 = 6;
    const STALE: u128 = 1 << 64;
    let view = |op: u64| PrepareHeader {
        op,
        parent: u128::from(op - 1),
        checksum: u128::from(op),
        ..Default::default()
    };
    let canonical: Vec<_> = (FLOOR + 1..=HEAD).rev().map(view).collect();
    let held = |divergent: std::ops::RangeInclusive<u64>| -> BTreeMap<u64, PrepareHeader> {
        (FLOOR + 1..=HEAD)
            .map(|op| {
                let mut header = view(op);
                if divergent.contains(&op) {
                    header.checksum += STALE;
                    if op > *divergent.start() {
                        header.parent += STALE;
                    }
                }
                (op, header)
            })
            .collect()
    };
    let proof = |held: &BTreeMap<u64, PrepareHeader>, canonical: &[PrepareHeader]| {
        view_log_proof(FLOOR, canonical, HEAD, |op| held.get(&op).copied())
    };

    assert_eq!(
        proof(&held(5..=5), &canonical),
        ViewLogProof::Divergent { first: 5, last: 5 },
        "the agreeing entries below the run stay"
    );
    assert_eq!(
        proof(&held(3..=5), &canonical),
        ViewLogProof::Divergent { first: 3, last: 5 }
    );
    let mut off_chain = canonical;
    off_chain
        .iter_mut()
        .find(|header| header.op == 4)
        .expect("op 4 is in the view")
        .checksum += 1 << 32;
    assert_eq!(
        proof(&held(3..=5), &off_chain),
        ViewLogProof::Divergent { first: 4, last: 5 },
        "a view header off the chain proves nothing below it"
    );
}
