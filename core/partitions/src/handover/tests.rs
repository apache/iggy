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
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]

use super::{
    ABANDON_MOVE, AppliedAbandon, AppliedCut, CONFIRM_GROUP, CUT_GROUP, GroupAbandon, GroupConfirm,
    GroupCut, HANDOVER_DRAIN_DEADLINE, HANDOVER_MACHINE, Handover, HandoverCutError,
    HandoverStoreProbe, HandoverVersions, TARGET_READY_LAG_MAX,
};
use crate::iggy_partition::TransferCancel;
use crate::iggy_partition::tests::{
    build_segment_record, checksummed_segment_prepare, repair_config, test_partition_on_shared_bus,
    test_partition_with_replicas,
};
use crate::read_runtime::ReadRuntime;
use crate::segment_chain::{HashSource, SegmentRecord};
use crate::state_machine::tests::{commit_all, head, partition_path, refusal};
use crate::state_machine::{Applied, MachineCommand, PartitionStateMachine};
use crate::state_transfer::{
    CONSUMER_OFFSETS_HANDOVER_VERSION, CONSUMER_OFFSETS_MAGIC, ConsumerOffsetsWire,
    ConsumerOffsetsWireError,
};
use crate::tiered_floor::AdvanceTieredFloor;
use crate::{
    IggyPartition, ManifestBase, ManifestPublishOutcome, ManifestPublished, PartitionIoStep,
    PreparedPrimaryTransfer, PrimaryTransferOrigin, RemoteObjects, RemoteSegments,
    RepairConclusion, RepairMemoryBudget, RepairSession,
};
use consensus::{
    ConfigurationEpoch, GroupConfiguration, LocalPipeline, PipelineEntry, ReplicaSet, Sequencer,
    VsrAction, VsrConsensus, target_view_after,
};
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::{Command, Operation, PrepareHeader, StartViewChangeHeader};
use iggy_common::{IggyError, IggyTimestamp, PartitionStats, StorageIncarnation};
use iggy_object_store::{
    KeyLayout, ManifestWriter, MemoryStore, ObjectMeta, ObjectPrefix, ObjectRange, ObjectStore,
    ObjectStoreError, PutBody, PutOptions, SegmentKey, SegmentObject,
};
use journal::Journal;
use message_bus::{IggyMessageBus, MessageBus, ReplicaLinkId};
use server_common::iobuf::{Frozen, Owned};
use server_common::sharding::IggyNamespace;
use server_common::{Message, MessageBag};
use std::cell::{Cell, RefCell};
use std::ops::Range;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

const AUTHORIZED_OP: u64 = 41;
/// The member of the source `[0, 1, 2]` that the target `[0, 1, 3]` drops.
const OUTGOING_MEMBER: u8 = 2;
/// Magic, group, incarnation and op ahead of the offsets artifact in a receipt checkpoint.
const RETRY_CHECKPOINT_IDENTITY_LEN: usize = 4 + 3 * size_of::<u64>();

#[test]
fn given_a_large_evicted_prefix_when_cutting_should_budget_for_a_single_metadata_slot() {
    // The verification lane may have only one slot available at 40 ms per pair.
    let records: Vec<_> = (0..2_000)
        .map(|start_offset| record_for_cut(start_offset, &[]))
        .collect();
    let elapsed = Duration::from_millis(40) * 2_000;
    assert!(HandoverVersions::default().recheck_budget(&records) > elapsed);
}

struct CutClock {
    now: Cell<Instant>,
    timers: RefCell<Vec<(Instant, oneshot::Sender<()>)>>,
}

impl CutClock {
    fn advance(&self, elapsed: Duration) {
        let now = self.now() + elapsed;
        self.now.set(now);
        for (_, wake) in self
            .timers
            .borrow_mut()
            .extract_if(.., |(at, _)| *at <= now)
        {
            let _expired = wake.send(());
        }
    }
}

impl ReadRuntime for CutClock {
    fn now(&self) -> Instant {
        self.now.get()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        let (wake, timer) = oneshot::channel();
        self.timers.borrow_mut().push((self.now() + duration, wake));
        timer.map(drop).boxed_local()
    }

    fn spawn(&self, _future: LocalBoxFuture<'static, ()>) {
        panic!("cut verification does not spawn work on the read runtime");
    }
}

struct SlowCutStore {
    objects: MemoryStore,
    clock: Rc<CutClock>,
    head_delay: Cell<Duration>,
}

impl RemoteObjects for SlowCutStore {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        RemoteObjects::get_range(&self.objects, key, range)
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        async move {
            let delay = self.head_delay.get();
            if !delay.is_zero() {
                self.clock.sleep(delay).await;
            }
            ObjectStore::head(&self.objects, key).await
        }
        .boxed_local()
    }
}

async fn store_for_version_pass(
    count: u64,
    indexed: u64,
) -> (
    Rc<RemoteSegments>,
    Rc<SlowCutStore>,
    ObjectPrefix,
    Vec<SegmentRecord>,
) {
    let clock = Rc::new(CutClock {
        now: Cell::new(Instant::now()),
        timers: RefCell::default(),
    });
    let store = Rc::new(SlowCutStore {
        objects: MemoryStore::new(),
        clock: Rc::clone(&clock),
        head_delay: Cell::default(),
    });
    let layout = KeyLayout::new("handover").unwrap();
    let prefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id: 3,
        created_revision: 1,
    };
    let namespace = IggyNamespace::new(1, 2, 3);
    let mut records = Vec::new();
    for start_offset in 0..count {
        let log = build_segment_record(namespace, start_offset);
        records.push(record_for_cut(start_offset, &log));
        let key = |object| {
            layout.segment_key(&SegmentKey {
                prefix,
                start_offset,
                object,
            })
        };
        store
            .objects
            .put(
                &key(SegmentObject::Log),
                PutBody::from_bytes(log),
                &PutOptions::default(),
            )
            .await
            .unwrap();
        if start_offset < indexed {
            let index: Vec<u8> = [start_offset, 0, 0]
                .into_iter()
                .flat_map(u64::to_le_bytes)
                .collect();
            store
                .objects
                .put(
                    &key(SegmentObject::Index),
                    PutBody::from_bytes(index),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
        }
    }
    let remote = Rc::new(RemoteSegments::new(store.clone(), layout).with_runtime(clock));
    (remote, store, prefix, records)
}

#[compio::test]
async fn given_slow_healthy_remote_heads_when_cutting_should_allow_all_batches_to_finish() {
    let (remote, store, prefix, records) = store_for_version_pass(5, 4).await;
    let clock = &store.clock;
    let probe = HandoverStoreProbe {
        remote: Some(Rc::clone(&remote)),
        prefix: Some(prefix),
        records: Ok(records),
    };
    let mut versions = HandoverVersions::default();
    assert!(
        remote
            .check_handover(prefix, probe.records.as_ref().unwrap(), &mut versions, true)
            .await
            .is_none()
    );

    let head_delay = Duration::from_secs(4);
    store.head_delay.set(head_delay);
    {
        let mut cut = pin!(probe.check_for_cut(&mut versions, || clock.now()));
        for _ in 0..3 {
            assert_eq!(futures::poll!(cut.as_mut()), Poll::Pending);
            clock.advance(head_delay);
        }
        assert_eq!(
            futures::poll!(cut.as_mut()),
            Poll::Ready(Ok(clock.now() + HANDOVER_DRAIN_DEADLINE))
        );
    }

    {
        let mut check = pin!(remote.recheck_handover(
            prefix,
            probe.records.as_ref().unwrap(),
            &mut versions,
            3 * head_delay,
        ));
        for _ in 0..3 {
            assert_eq!(futures::poll!(check.as_mut()), Poll::Pending);
            clock.advance(head_delay);
        }
        assert_eq!(
            futures::poll!(check.as_mut()),
            Poll::Ready(Err(HandoverCutError::Retry))
        );
    }

    store.head_delay.set(Duration::from_secs(6));
    let mut cut = pin!(probe.check_for_cut(&mut versions, || clock.now()));
    assert_eq!(futures::poll!(cut.as_mut()), Poll::Pending);
    clock.advance(Duration::from_secs(5));
    assert_eq!(
        futures::poll!(cut.as_mut()),
        Poll::Ready(Err(HandoverCutError::Retry))
    );
}

#[compio::test]
async fn given_twenty_indexless_segments_when_rechecking_replacements_should_allow_all_heads() {
    let (remote, store, prefix, records) = store_for_version_pass(20, 0).await;
    let versions = remote
        .validate_replacements(prefix, records.iter())
        .await
        .unwrap();
    assert_eq!(versions.len(), 20);
    let delay = Duration::from_secs(4);
    store.head_delay.set(delay);
    let clock = &store.clock;
    let started = clock.now();
    let mut recheck = pin!(remote.recheck_replacements(prefix, 0, versions));
    for _ in 0..10 {
        assert_eq!(futures::poll!(recheck.as_mut()), Poll::Pending);
        clock.advance(delay);
    }
    assert_eq!(
        futures::poll!(recheck.as_mut()),
        Poll::Ready(Ok(started + Duration::from_secs(40)))
    );
}

fn record_for_cut(start_offset: u64, log: &[u8]) -> SegmentRecord {
    SegmentRecord {
        start_offset,
        end_offset: start_offset,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: log.len() as u64,
        incarnation: 1,
        hash: *blake3::hash(log).as_bytes(),
        crc32c: crc32c::crc32c(log),
        source: HashSource::CommitPath,
        starts_after_gap: false,
    }
}

#[test]
fn given_a_cut_and_its_confirmation_when_encoded_and_decoded_should_round_trip() {
    let cut = cut(0, 1, &[0, 1, 3], 2);

    assert_eq!(GroupCut::try_from(cut.encode().as_slice()), Ok(cut));
    assert_eq!(
        GroupConfirm::try_from(cut.confirm().encode().as_slice()),
        Ok(cut.confirm())
    );
    assert_eq!(cut.designated_node(), 3);
}

#[test]
fn given_malformed_cut_payloads_when_decoded_should_refuse_them() {
    let valid = cut(0, 1, &[0, 1, 3], 0).encode();
    let mut designated_outside = valid.clone();
    designated_outside[24] = 3;
    let mut epoch_not_ahead = valid.clone();
    epoch_not_ahead[16..24].copy_from_slice(&0u64.to_le_bytes());
    let mut duplicate_node = valid.clone();
    duplicate_node[26 + 17] = 0;
    let mut trailing = valid.clone();
    trailing.push(0);

    for payload in [
        &[][..],
        &valid[..valid.len() - 1],
        &designated_outside,
        &epoch_not_ahead,
        &duplicate_node,
        &trailing,
    ] {
        assert!(GroupCut::try_from(payload).is_err(), "{payload:?}");
    }
    assert!(GroupConfirm::try_from(&[0; 15][..]).is_err());
}

#[test]
fn given_a_static_group_when_its_cut_and_confirmation_apply_should_move_its_epoch_once() {
    let mut handover = Handover::default();
    let first = cut(0, 1, &[0, 1, 3], 0);

    assert_eq!(apply_cut(&mut handover, 7, &first), Applied::Changed);
    assert_eq!(handover.open_cut(), Some(AppliedCut { op: 7, cut: first }));
    // One cut seals the source. A second one, even identical, is history
    // the source cannot have appended.
    assert_eq!(apply_cut(&mut handover, 8, &first), Applied::Refused);
    let foreign = GroupConfirm {
        authorized_op: AUTHORIZED_OP + 1,
        ..first.confirm()
    };
    assert_eq!(apply_confirm(&mut handover, 8, foreign), Applied::Refused);
    assert_eq!(handover.epoch(), ConfigurationEpoch::STATIC);

    assert_eq!(
        apply_confirm(&mut handover, 8, first.confirm()),
        Applied::Changed
    );
    assert_eq!(handover.epoch(), ConfigurationEpoch::from(1));
    assert_eq!(handover.open_cut(), None);
    assert_eq!(
        apply_confirm(&mut handover, 9, first.confirm()),
        Applied::Refused
    );
    // The next move starts from the confirmed epoch, never the old one.
    assert_eq!(
        apply_cut(&mut handover, 9, &cut(0, 2, &[0, 1, 2], 0)),
        Applied::Refused
    );
    assert_eq!(
        apply_cut(&mut handover, 9, &cut(1, 2, &[1, 3, 4], 1)),
        Applied::Refused
    );
    let next = GroupCut {
        authorized_op: AUTHORIZED_OP + 1,
        ..cut(1, 2, &[1, 3, 4], 1)
    };
    assert_eq!(apply_cut(&mut handover, 9, &next), Applied::Changed);
}

#[test]
fn given_a_handover_when_snapshotted_and_restored_should_bring_it_back() {
    let mut empty = Vec::new();
    Handover::default().snapshot_into(&mut empty);
    assert_eq!(empty, Vec::<u8>::new());

    let mut handover = Handover::default();
    let first = cut(0, 1, &[2, 0, 1], 1);
    apply_cut(&mut handover, 3, &first);
    for state in [handover.clone(), confirmed(handover, &first)] {
        let mut snapshot = Vec::new();
        state.snapshot_into(&mut snapshot);
        let mut restored = Handover::default();
        restored.restore(&snapshot).expect("restores");
        assert_eq!(restored, state);
    }

    let mut restored = Handover::default();
    assert!(restored.restore(&[0; 7]).is_err());
    assert!(restored.restore(&[0; 9][..]).is_ok());
    let mut confirmed_without_cut = vec![0; 8];
    confirmed_without_cut.push(1);
    assert!(restored.restore(&confirmed_without_cut).is_err());
    restored.reset();
    assert_eq!(restored, Handover::default());
}

#[test]
fn given_cut_and_abandon_for_same_move_when_applying_in_either_order_should_fence_the_loser_across_snapshot()
 {
    let first = cut(0, 1, &[2, 0, 1], 1);
    let abandon = GroupAbandon {
        authorized_op: first.authorized_op,
        source_epoch: first.source_epoch,
        namespace: 0,
        incarnation: 1,
        target_digest: 77,
    };
    let apply_abandon = |handover: &mut Handover, op: u64, cmd: &GroupAbandon| -> Applied {
        let payload = cmd.encode();
        handover.apply_prepared(
            &PrepareHeader {
                operation: Operation::StateMachineCommand,
                op,
                group: 0,
                partition_incarnation: 1,
                checksum: 123,
                ..PrepareHeader::default()
            },
            MachineCommand {
                kind: ABANDON_MOVE,
                payload: &payload,
            },
        )
    };

    let mut abandoned_first = Handover::default();
    assert_eq!(
        apply_abandon(&mut abandoned_first, 2, &abandon),
        Applied::Changed
    );
    assert_eq!(
        apply_abandon(&mut abandoned_first, 3, &abandon),
        Applied::Refused
    );
    assert_eq!(apply_cut(&mut abandoned_first, 4, &first), Applied::Refused);
    assert!(abandoned_first.open_cut().is_none());
    assert_eq!(
        abandoned_first.abandoned_move(first.authorized_op),
        Some(AppliedAbandon {
            op: 2,
            abandon,
            checksum: 123
        })
    );

    let mut snapshot = Vec::new();
    abandoned_first.snapshot_into(&mut snapshot);
    assert_eq!(snapshot.len(), abandoned_first.snapshot_size());
    let mut restored = Handover::default();
    restored
        .restore(&snapshot)
        .expect("restore extended handover");
    assert_eq!(restored, abandoned_first);
    assert_eq!(apply_cut(&mut restored, 5, &first), Applied::Refused);

    let mut next_move = first;
    next_move.authorized_op = first.authorized_op + 1;
    assert_eq!(apply_cut(&mut restored, 6, &next_move), Applied::Changed);
    assert_eq!(
        apply_confirm(&mut restored, 7, next_move.confirm()),
        Applied::Changed
    );
    let mut combined_snapshot = Vec::new();
    restored.snapshot_into(&mut combined_snapshot);
    assert_eq!(combined_snapshot.len(), restored.snapshot_size());
    let mut restored_combined = Handover::default();
    restored_combined
        .restore(&combined_snapshot)
        .expect("restore cut plus abandonment");
    assert_eq!(restored_combined, restored);

    let mut cut_first = Handover::default();
    assert_eq!(apply_cut(&mut cut_first, 2, &first), Applied::Changed);
    assert_eq!(apply_abandon(&mut cut_first, 3, &abandon), Applied::Refused);
    assert!(cut_first.abandoned_move(first.authorized_op).is_none());
    assert_eq!(
        apply_confirm(&mut cut_first, 4, first.confirm()),
        Applied::Changed
    );
    assert_eq!(apply_abandon(&mut cut_first, 5, &abandon), Applied::Refused);
}

#[compio::test]
async fn given_a_source_when_its_cut_commits_should_take_it_only_after_a_drain_and_seal_the_group()
{
    let mut partition = with_handover(test_partition_with_replicas(1));
    let first = cut(0, 1, &[0, 1, 3], 0);
    let request = partition.cut_request(&first, 1).expect("cut request");
    assert_eq!(
        refusal(&mut partition, request).await,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(head(&partition), 0);

    partition.begin_handover_drain(Instant::now());
    let late = partition.cut_request(&first, 2).expect("cut request");
    Box::pin(partition.on_request(late, None)).await;
    assert_eq!(head(&partition), 0, "an expired drain cannot propose a cut");
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    assert!(partition.handover_drained());
    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    };
    let write = partition
        .advance_tiered_floor_request(&advance, 2)
        .expect("advance request");
    assert_eq!(
        refusal(&mut partition, write).await,
        IggyError::TransientNotAccepted.as_code()
    );
    let request = partition.cut_request(&first, 3).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    assert_eq!(head(&partition), 1);
    assert_eq!(partition.open_cut(), Some(first));

    commit_all(&mut partition).await;
    partition.end_handover_drain();
    assert_eq!(
        partition.handover().and_then(Handover::open_cut),
        Some(AppliedCut { op: 1, cut: first })
    );
    for request in [
        partition
            .advance_tiered_floor_request(&advance, 4)
            .expect("advance request"),
        partition.confirm_request(&first, 5).expect("confirm"),
        partition.cut_request(&first, 6).expect("cut request"),
    ] {
        assert_eq!(
            refusal(&mut partition, request).await,
            IggyError::TransientNotAccepted.as_code()
        );
    }
    assert_eq!(head(&partition), 1);
    assert!(
        partition
            .state_machine::<Handover>(HANDOVER_MACHINE)
            .is_some()
    );
}

/// An unactivated source checkpoints a committed abandonment as version 11,
/// which no release floor may accompany. The restored copy keeps the fence,
/// refuses the stale cut and drains and cuts for the next move.
#[compio::test]
async fn given_a_committed_abandonment_when_checkpointed_should_write_version_11_and_restore_the_fence()
 {
    let directory = tempfile::tempdir().expect("directory");
    let path = partition_path(&directory);
    let mut source = with_handover(test_partition_with_replicas(1));
    source.set_partition_dir(path.clone());
    let abandon = abandon_of(&source);
    let request = source
        .abandon_request(&abandon, 1)
        .expect("abandon request");
    Box::pin(source.on_request(request, None)).await;
    commit_all(&mut source).await;
    let checkpoint = source.consensus().commit_min();
    let fence = source
        .handover()
        .and_then(|state| state.abandoned_move(AUTHORIZED_OP))
        .expect("committed fence");
    assert_eq!(fence.op, checkpoint);

    let bytes = source
        .encode_retry_checkpoint(checkpoint)
        .expect("checkpoint");
    let wire = &bytes[RETRY_CHECKPOINT_IDENTITY_LEN..bytes.len() - size_of::<u64>()];
    assert_eq!(
        (
            &wire[..CONSUMER_OFFSETS_MAGIC.len()],
            wire[CONSUMER_OFFSETS_MAGIC.len()]
        ),
        (
            &CONSUMER_OFFSETS_MAGIC[..],
            CONSUMER_OFFSETS_HANDOVER_VERSION
        )
    );
    assert_eq!(CONSUMER_OFFSETS_HANDOVER_VERSION, 11);
    let decoded = ConsumerOffsetsWire::decode(wire).expect("version 11 decodes");
    let prepare_checksum = source.consensus().last_prepare_checksum();
    assert_eq!(decoded.next_offset, 0);
    assert_eq!(decoded.prepare_checksum, Some(prepare_checksum));
    assert_eq!(
        decoded.encode(),
        wire,
        "version 11 re-encodes byte for byte"
    );
    assert!(
        decoded
            .machines
            .as_ref()
            .is_some_and(|snapshot| snapshot.machines().any(|(id, _)| id == HANDOVER_MACHINE))
    );
    for version in [10, 12] {
        let mut stamped = wire.to_vec();
        stamped[CONSUMER_OFFSETS_MAGIC.len()] = version;
        let trailer = stamped.len() - size_of::<u64>();
        let checksum = consensus::state_artifact_checksum(&stamped[..trailer]);
        stamped[trailer..].copy_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            ConsumerOffsetsWire::decode(&stamped),
            Err(ConsumerOffsetsWireError::InvalidActivationFloor),
            "version {version} requires a release floor"
        );
    }

    Box::pin(source.persist_retry_checkpoint(checkpoint))
        .await
        .expect("persists");
    drop(source);
    let mut recovered = with_handover(test_partition_with_replicas(1));
    recovered.set_partition_dir(path);
    Box::pin(recovered.restore_retry_checkpoint(checkpoint))
        .await
        .expect("restores version 11");
    recovered
        .consensus()
        .restore_commit_state(checkpoint, checkpoint);
    recovered.consensus().sequencer().set_sequence(checkpoint);
    assert_eq!(
        recovered
            .handover()
            .and_then(|state| state.abandoned_move(AUTHORIZED_OP)),
        Some(fence)
    );

    recovered.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let stale = cut(0, 1, &[0, 1, 3], 0);
    let request = recovered.cut_request(&stale, 2).expect("cut request");
    assert_eq!(
        refusal(&mut recovered, request).await,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(
        head(&recovered),
        checkpoint,
        "the abandoned move cannot cut"
    );
    let next = GroupCut {
        authorized_op: AUTHORIZED_OP + 1,
        ..stale
    };
    let request = recovered.cut_request(&next, 3).expect("cut request");
    Box::pin(recovered.on_request(request, None)).await;
    commit_all(&mut recovered).await;
    assert_eq!(
        recovered.handover().and_then(Handover::open_cut),
        Some(AppliedCut {
            op: checkpoint + 1,
            cut: next
        })
    );
}

/// The abandonment of [`AUTHORIZED_OP`] in the static source of `partition`.
fn abandon_of<B: MessageBus>(partition: &IggyPartition<B>) -> GroupAbandon {
    GroupAbandon {
        authorized_op: AUTHORIZED_OP,
        source_epoch: ConfigurationEpoch::STATIC,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        target_digest: 77,
    }
}

fn start_view_change(view: u32, replica: u8) -> MessageBag {
    MessageBag::StartViewChange(
        Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>()).transmute_header(
            |_, header: &mut StartViewChangeHeader| {
                header.command = Command::StartViewChange;
                header.size =
                    u32::try_from(size_of::<StartViewChangeHeader>()).expect("header size");
                header.view = view;
                header.replica = replica;
            },
        ),
    )
}

fn cut(source: u64, target: u64, nodes: &[u8], designated: u8) -> GroupCut {
    let incarnations: Vec<_> = nodes
        .iter()
        .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
        .collect();
    GroupCut {
        authorized_op: AUTHORIZED_OP,
        source_epoch: ConfigurationEpoch::from(source),
        target: GroupConfiguration::new(
            ConfigurationEpoch::from(target),
            ReplicaSet::new(nodes).expect("members"),
            &incarnations,
        )
        .expect("target"),
        designated,
    }
}

fn apply_cut(handover: &mut Handover, op: u64, cut: &GroupCut) -> Applied {
    let payload = cut.encode();
    handover.apply(
        op,
        MachineCommand {
            kind: CUT_GROUP,
            payload: &payload,
        },
    )
}

fn apply_confirm(handover: &mut Handover, op: u64, confirm: GroupConfirm) -> Applied {
    let payload = confirm.encode();
    handover.apply(
        op,
        MachineCommand {
            kind: CONFIRM_GROUP,
            payload: &payload,
        },
    )
}

fn confirmed(mut handover: Handover, cut: &GroupCut) -> Handover {
    let confirm_op = handover
        .open_cut()
        .map_or(4, |open| open.op.saturating_add(1));
    apply_confirm(&mut handover, confirm_op, cut.confirm());
    handover
}

/// The checksum and entry of each op a primary journals for a floor advance
/// by `hash` at op 1 and the cut `first` at op 2.
async fn journal_floor_then_cut(hash: [u8; 32], first: &GroupCut) -> [(u128, Frozen<4096>); 2] {
    let mut source = with_handover(test_partition_on_shared_bus(3));
    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash,
    };
    let write = source
        .advance_tiered_floor_request(&advance, 1)
        .expect("advance request");
    Box::pin(source.on_request(write, None)).await;
    commit_all(&mut source).await;
    source.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = source.cut_request(first, 2).expect("cut request");
    Box::pin(source.on_request(request, None)).await;
    let journal = &source.log.journal().inner;
    [1, 2].map(|op| {
        (
            journal.header_by_op(op).expect("journaled").checksum,
            journal.repair_entry(op).expect("journaled"),
        )
    })
}

#[compio::test]
async fn given_a_committed_cut_when_the_copy_stays_in_the_source_should_seal_it_for_reads() {
    let mut partition = with_handover(test_partition_with_replicas(1));
    let first = cut(0, 1, &[0, 1, 3], 0);
    assert!(!partition.sealed_source(), "no cut, no seal");

    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;
    partition.end_handover_drain();
    assert!(partition.sealed_source());
}

/// The source refuses every send once its cut is journaled, and the target
/// until its confirmation commits, so neither may let one be stored.
#[compio::test]
async fn given_a_cut_when_asked_for_placed_sends_should_take_none_until_the_target_is_confirmed() {
    let mut partition = with_handover(test_partition_on_shared_bus(1));
    partition.set_places_batches(true);
    let first = cut(0, 1, &[0, 1, 3], 0);
    assert!(partition.takes_placed_sends());

    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    partition.end_handover_drain();
    assert_eq!(partition.handover().and_then(Handover::open_cut), None);
    assert!(!partition.takes_placed_sends(), "the cut is journaled");

    commit_all(&mut partition).await;
    assert!(partition.sealed_source());
    assert!(!partition.takes_placed_sends(), "the cut committed");
    assert!(
        partition.proves_placed_batches(),
        "the source still proves what it committed"
    );

    let target_view = target_view_after(
        partition.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");
    partition
        .enter_cut_target(target_view)
        .expect("enters the target");
    assert!(
        !partition.takes_placed_sends(),
        "the target waits for its confirmation"
    );

    let mut unconfirmed = with_handover(test_partition_on_shared_bus(3));
    unconfirmed.set_places_batches(true);
    assert!(unconfirmed.takes_placed_sends());
    let unconfirmed_view = target_view_after(
        unconfirmed.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");
    unconfirmed
        .consensus_mut()
        .enter_configuration(first.target, unconfirmed_view)
        .expect("enters target configuration without open cut");
    assert_eq!(unconfirmed.open_cut(), None);
    assert!(unconfirmed.awaiting_epoch_confirmation());
    assert!(
        !unconfirmed.takes_placed_sends(),
        "an unconfirmed configuration epoch without an open cut must refuse placed sends"
    );
}

#[compio::test]
async fn given_a_primary_when_its_move_drains_or_cuts_should_refuse_a_transfer_until_the_move_goes_on()
 {
    let mut partition = with_handover(test_partition_with_replicas(1));
    let first = cut(0, 1, &[0, 1, 3], 0);
    assert!(!partition.move_refuses_transfer(), "no move");

    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    assert!(partition.move_refuses_transfer(), "the drain runs");
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    partition.end_handover_drain();
    assert!(partition.move_refuses_transfer(), "the cut is journaled");
    commit_all(&mut partition).await;
    assert!(partition.move_refuses_transfer(), "the cut is committed");

    partition.consensus().init_as_backup();
    assert!(!partition.move_refuses_transfer(), "no primary to transfer");

    let mut unconfirmed = with_handover(test_partition_on_shared_bus(3));
    let target_view = target_view_after(
        unconfirmed.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");
    unconfirmed
        .consensus_mut()
        .enter_configuration(first.target, target_view)
        .expect("enters target configuration without open cut");
    connect_learner_link(unconfirmed.consensus().message_bus(), 1, 0);
    assert_eq!(unconfirmed.open_cut(), None);
    assert!(unconfirmed.awaiting_epoch_confirmation());
    assert!(
        unconfirmed.move_refuses_transfer(),
        "an unconfirmed configuration epoch without an open cut must refuse primary transfer"
    );
    let transfer = PreparedPrimaryTransfer {
        created_revision: unconfirmed.created_revision(),
        configuration_epoch: unconfirmed.consensus().configuration_epoch(),
        expected_view: unconfirmed.consensus().view(),
        target: 1,
        expires_at: unconfirmed.consensus().message_bus().monotonic_now() + Duration::from_secs(30),
        origin: PrimaryTransferOrigin::Coordinator,
    };
    assert!(
        matches!(
            unconfirmed.primary_transfer_refusal(&transfer),
            Some(TransferCancel::MoveDrain)
        ),
        "primary transfer refusal must report MoveDrain while the target epoch awaits confirmation"
    );
    assert!(!unconfirmed.defer_primary_transfer(transfer));
}

#[compio::test]
async fn given_a_draining_source_when_it_enters_the_target_should_end_the_drain_and_stay_sealed() {
    let mut partition = with_handover(test_partition_on_shared_bus(1));
    let first = cut(0, 1, &[0, 1, 3], 0);
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;
    let target_view = target_view_after(
        partition.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");

    partition
        .enter_cut_target(target_view)
        .expect("enters the target");

    assert_eq!(partition.handover_drain_deadline(), None);
    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    };
    let write = partition
        .advance_tiered_floor_request(&advance, 2)
        .expect("advance request");
    assert_eq!(
        refusal(&mut partition, write).await,
        IggyError::TransientNotAccepted.as_code()
    );
}

#[compio::test]
async fn given_a_cut_journaled_in_an_earlier_view_when_entering_at_the_recorded_target_view_should_enter_it()
 {
    let mut partition = with_handover(test_partition_on_shared_bus(3));
    let first = cut(0, 1, &[0, 1, 3], 0);
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;
    let members = first.target.members();
    let (nodes, designated) = (members.nodes(), first.designated_node());
    let journaled = target_view_after(partition.consensus().view(), nodes, designated);
    // Another replica journaled the cut restamped in view 3 and reported first.
    let recorded = target_view_after(3, nodes, designated).expect("target view");
    assert_ne!(journaled, Some(recorded));

    partition
        .enter_cut_target(recorded)
        .expect("enters the target");

    assert_eq!(partition.consensus().view(), recorded);
    assert_eq!(partition.consensus().configuration_epoch(), 1);
}

#[compio::test]
async fn given_deferred_source_votes_when_entering_the_target_should_drop_incoming_and_outgoing_votes()
 {
    let mut partition = with_handover(test_partition_on_shared_bus(3));
    let first = cut(0, 1, &[0, 1, 3], 0);
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;
    let target_view = target_view_after(
        partition.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");
    // Source view changes can climb past the target's first view before this
    // copy learns the cut.
    partition.consensus_mut().set_view(target_view);
    partition.consensus().set_log_view(target_view);
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    partition.defer_wire_actions(vec![VsrAction::SendStartViewChange {
        view: target_view,
        group: partition.namespace().inner(),
    }]);
    partition.defer_view_transition(start_view_change(target_view + 1, OUTGOING_MEMBER));

    partition
        .enter_cut_target(target_view)
        .expect("enters the target");

    assert!(
        !matches!(
            partition.resume_io(&repair_config()).await,
            PartitionIoStep::Transition(_) | PartitionIoStep::WireActions(_)
        ),
        "a vote of the source group replayed into the target"
    );
    assert!(!partition.read_history_is_changing());
}

#[compio::test]
async fn given_a_manifest_publish_in_flight_when_entering_the_target_at_its_view_should_drop_it() {
    let mut partition = with_handover(test_partition_on_shared_bus(3));
    partition.set_places_batches(true);
    let first = cut(0, 1, &[0, 1, 3], 0);
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let request = partition.cut_request(&first, 1).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;
    let target_view = target_view_after(
        partition.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");
    // A source view change made this copy the source primary in the view that
    // has the number of the target's first view.
    partition.consensus_mut().set_view(target_view);
    let now = IggyTimestamp::now();
    let (job, ..) = partition
        .begin_manifest_publish(now)
        .expect("the source primary publishes");
    assert_eq!(partition.prior_configuration_end(), None);

    partition
        .enter_cut_target(target_view)
        .expect("enters the target");
    assert!(partition.manifest_awaits_first_pass());
    let deposed: ManifestPublishOutcome = Ok(Ok(ManifestPublished::Deposed {
        by: ManifestWriter {
            cluster_uid: 0,
            configuration_epoch: 0,
            view: target_view + 1,
        },
    }));
    partition.finish_manifest_publish(job, &deposed, now);

    let (_, manifest, base, _) = partition
        .begin_manifest_publish(now)
        .expect("the target primary stores its first manifest");
    assert_eq!(
        partition.prior_configuration_end(),
        Some(partition.offset_frontier())
    );
    assert_eq!(
        (manifest.writer.configuration_epoch, manifest.writer.view),
        (first.target.epoch().into(), target_view)
    );
    assert_eq!(
        base,
        ManifestBase::Unread,
        "a new primary reads the store first"
    );
}

fn test_backup_on_shared_bus(replica_count: u8) -> IggyPartition<Rc<IggyMessageBus>> {
    let consensus = VsrConsensus::new(
        1,
        1,
        replica_count,
        IggyNamespace::new(1, 1, 0).inner(),
        Rc::new(IggyMessageBus::new(1)),
        LocalPipeline::new(),
    );
    consensus.init();
    IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        repair_config().segment_size,
    )
}

#[compio::test]
async fn given_a_learner_journal_when_metadata_names_the_cut_should_advance_the_commit_only_over_a_suffix_chained_to_it()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([7; 32], &first).await;
    let divergent = journal_floor_then_cut([8; 32], &first).await;
    let cut_checksum = canonical[1].0;
    assert_ne!(canonical[0].0, divergent[0].0);

    let mut holes = test_backup_on_shared_bus(3);
    assert!(
        holes.commit_through_cut(u64::MAX, cut_checksum),
        "an empty journal can repair from the source regardless of the gap"
    );
    assert!(
        holes.view_fenced(),
        "an empty journal window must keep the cut checksum fence until entries are proven"
    );
    assert!(holes.has_cut_fence(u64::MAX, cut_checksum));
    assert_eq!(holes.consensus().commit_max(), u64::MAX);

    let mut chained = test_backup_on_shared_bus(3);
    for (_, entry) in &canonical {
        chained
            .log
            .journal()
            .inner
            .append(entry.clone())
            .await
            .expect("appends");
    }
    assert!(
        !chained.commit_through_cut(2, cut_checksum ^ 1),
        "a contradicted resident entry must not advance commit_max"
    );
    assert!(
        chained.view_fenced(),
        "a mismatched cut checksum must fence resident prepares before advancing commit"
    );
    assert_eq!(chained.consensus().commit_max(), 0);
    assert_eq!(
        chained.prove_view_window().await,
        Some(crate::ViewWindowVerdict::Break { op: 2 }),
        "proof must break and drop a resident entry that disagrees with the cut checksum"
    );
    assert_eq!(chained.consensus().commit_min(), 0);

    let mut hole_above_resident = with_handover(test_backup_on_shared_bus(3));
    hole_above_resident
        .log
        .journal()
        .inner
        .append(canonical[0].1.clone())
        .await
        .expect("appends op 1");
    assert!(hole_above_resident.commit_through_cut(2, cut_checksum));
    assert!(
        hole_above_resident.view_fenced(),
        "an op journaled below a hole must be fenced until the cut arrives"
    );
    assert_eq!(hole_above_resident.consensus().commit_max(), 2);
    hole_above_resident.commit_journal(&repair_config()).await;
    assert_eq!(
        hole_above_resident.consensus().commit_min(),
        0,
        "fenced ops must not apply before the cut checksum chain is complete"
    );
    hole_above_resident
        .log
        .journal()
        .inner
        .append(canonical[1].1.clone())
        .await
        .expect("appends cut op 2");
    hole_above_resident.commit_journal(&repair_config()).await;
    assert!(!hole_above_resident.view_fenced());
    assert_eq!(hole_above_resident.consensus().commit_min(), 2);

    let mut clean = test_partition_on_shared_bus(3);
    for (_, entry) in &canonical {
        clean
            .log
            .journal()
            .inner
            .append(entry.clone())
            .await
            .expect("appends");
    }
    assert!(clean.commit_through_cut(2, cut_checksum));
    assert!(!clean.view_fenced());
    assert_eq!(clean.consensus().commit_max(), 2);
    assert!(
        !clean.commit_through_cut(u64::MAX, cut_checksum),
        "a still-acting primary must not fence or advance commit_max over missing ops"
    );
    assert!(!clean.view_fenced());
    assert_eq!(clean.consensus().commit_max(), 2);

    let mut clean_backup = test_backup_on_shared_bus(3);
    for (_, entry) in &canonical {
        clean_backup
            .log
            .journal()
            .inner
            .append(entry.clone())
            .await
            .expect("appends");
    }
    assert!(clean_backup.commit_through_cut(2, cut_checksum));
    assert!(!clean_backup.view_fenced());
    assert!(
        clean_backup.commit_through_cut(u64::MAX, cut_checksum),
        "a higher cut above a backup's resident suffix must fence the missing tail"
    );
    assert!(clean_backup.view_fenced());

    let mut forked = test_backup_on_shared_bus(3);
    for (_, entry) in [&divergent[0], &canonical[1]] {
        forked
            .log
            .journal()
            .inner
            .append(entry.clone())
            .await
            .expect("appends");
    }
    assert!(
        !forked.commit_through_cut(2, cut_checksum),
        "a forked suffix below the cut must not advance commit_max before breaking"
    );
    assert!(
        forked.view_fenced(),
        "a forked suffix below the cut must be fenced"
    );
    assert_eq!(forked.consensus().commit_max(), 0);
    assert_eq!(
        forked.prove_view_window().await,
        Some(crate::ViewWindowVerdict::Break { op: 1 }),
        "proof must break at the forked op below the cut"
    );
    assert_eq!(forked.consensus().commit_min(), 0);
    assert!(
        forked.commit_through_cut(2, cut_checksum),
        "once the forked suffix is dropped, repair may advance commit_max under the cut fence"
    );
    assert_eq!(forked.consensus().commit_max(), 2);
}

#[test]
fn given_a_confirmed_copy_when_its_history_is_quarantined_should_witness_nothing() {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let mut handover = Handover::default();
    apply_cut(&mut handover, 3, &first);
    let mut partition = test_partition_with_replicas(1);
    partition
        .register_state_machine(Box::new(confirmed(handover, &first)))
        .expect("registers");
    assert_eq!(
        partition.witnessed_cut(),
        Some(AppliedCut { op: 3, cut: first })
    );

    partition.begin_quarantine(partition.consensus().commit_min());
    assert_eq!(partition.witnessed_cut(), None);
}

#[compio::test]
async fn given_an_applied_cut_when_the_wal_has_not_synced_it_should_not_count_on_it_after_a_restart()
 {
    let directory = tempfile::tempdir().expect("directory");
    let mut copy = test_partition_with_replicas(3);
    copy.set_partition_dir(partition_path(&directory));
    copy.open_persistence().await.expect("opens");
    let mut handover = Handover::default();
    apply_cut(&mut handover, 1, &cut(0, 1, &[0, 1, 3], 0));
    copy.register_state_machine(Box::new(handover))
        .expect("registers");
    let persistence = Rc::clone(copy.persistence.as_ref().expect("opened"));
    let prepare = checksummed_segment_prepare(1, 0, 0, b"cut");
    persistence
        .append(prepare.into_frozen(), false)
        .expect("appends");
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(!copy.cut_survives_restart(), "written but not synced");

    persistence.sync();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(copy.cut_survives_restart());
}

fn connect_learner_link(bus: &IggyMessageBus, replica: u8, epoch: u32) {
    let link = ReplicaLinkId {
        replica,
        link: 0,
        epoch,
    };
    assert!(bus.owner_table().try_claim(link, 0));
    bus.refresh_replica_bundle(replica);
}

#[compio::test]
async fn given_a_staged_learner_when_the_primary_commits_past_it_should_report_it_staged_only_within_the_lag()
 {
    let mut partition = with_handover(test_partition_with_replicas(1));
    connect_learner_link(partition.consensus().message_bus(), 3, 0);
    assert!(
        !partition.learner_staged(3, 0, TARGET_READY_LAG_MAX),
        "no progress is no evidence"
    );

    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    };
    for request in 1..=3 {
        let write = partition
            .advance_tiered_floor_request(&advance, request)
            .expect("advance request");
        Box::pin(partition.on_request(write, None)).await;
    }
    commit_all(&mut partition).await;
    assert_eq!(partition.consensus().commit_min(), 3);

    partition.note_staged(3, 2, 0);
    partition.note_staged(3, 1, 0);
    assert!(!partition.learner_staged(3, 0, TARGET_READY_LAG_MAX));
    assert!(partition.learner_staged(3, 1, TARGET_READY_LAG_MAX));
    partition.note_staged(3, 3, 0);
    assert!(partition.learner_staged(3, 0, TARGET_READY_LAG_MAX));

    partition.retain_staged(|node| node != 3);
    assert!(
        !partition.learner_staged(3, 0, TARGET_READY_LAG_MAX),
        "a learner no longer staged is forgotten"
    );
}

#[compio::test]
async fn given_an_empty_group_when_a_learner_confirms_it_should_count_it_staged_until_an_op_commits()
 {
    let mut partition = with_handover(test_partition_with_replicas(1));
    connect_learner_link(partition.consensus().message_bus(), 3, 0);
    partition.note_staged(3, 0, 0);
    assert!(
        partition.learner_staged(3, 0, TARGET_READY_LAG_MAX),
        "nothing committed is all the history"
    );

    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    };
    let write = partition
        .advance_tiered_floor_request(&advance, 1)
        .expect("advance request");
    Box::pin(partition.on_request(write, None)).await;
    commit_all(&mut partition).await;
    assert!(
        !partition.learner_staged(3, 1, TARGET_READY_LAG_MAX),
        "an empty prefix holds no op"
    );
}

/// Registered the way every builder does it. Boxed: a partition is large.
fn with_handover<B: MessageBus>(partition: IggyPartition<B>) -> Box<IggyPartition<B>> {
    let mut partition = Box::new(partition);
    partition
        .register_builtin_state_machines()
        .expect("registers");
    partition
}

#[test]
fn given_a_new_cut_when_the_journal_is_lost_should_preserve_the_prepare_view_and_checksum() {
    let cut = cut(0, 1, &[0, 1, 2], 0);
    let mut machine = Handover::default();
    let header = PrepareHeader {
        operation: Operation::StateMachineCommand,
        op: 7,
        checksum: 123,
        view: 19,
        ..PrepareHeader::default()
    };
    assert_eq!(
        machine.apply_prepared(
            &header,
            MachineCommand {
                kind: CUT_GROUP,
                payload: &cut.encode()
            }
        ),
        Applied::Changed
    );
    let mut bytes = Vec::new();
    machine.snapshot_into(&mut bytes);
    assert_eq!(bytes.len(), machine.snapshot_size());
    for end in 1..bytes.len() {
        assert!(
            Handover::default().restore(&bytes[..end]).is_err(),
            "truncated cut accepted at {end}"
        );
    }
    let mut restored = Handover::default();
    restored
        .restore(&bytes)
        .expect("checkpoint from committed cut");
    let mut partition = test_partition_with_replicas(1);
    partition
        .register_state_machine(Box::new(restored))
        .expect("recovered machine");
    assert_eq!(
        partition.committed_cut(),
        Some((AppliedCut { op: 7, cut }, 123, 19))
    );
}

#[test]
fn given_repeated_abandonments_when_replaying_should_keep_the_latest_fence_in_constant_space() {
    let mut machine = Handover::default();
    let mut size = None;
    for op in 1..=1025 {
        let abandon = GroupAbandon {
            authorized_op: op,
            source_epoch: ConfigurationEpoch::STATIC,
            namespace: 0,
            incarnation: 1,
            target_digest: 77,
        };
        let header = PrepareHeader {
            operation: Operation::StateMachineCommand,
            op,
            group: 0,
            partition_incarnation: 1,
            checksum: u128::from(op),
            ..PrepareHeader::default()
        };
        let command = MachineCommand {
            kind: ABANDON_MOVE,
            payload: &abandon.encode(),
        };
        assert_eq!(machine.apply_prepared(&header, command), Applied::Changed);
        assert_eq!(
            *size.get_or_insert_with(|| machine.snapshot_size()),
            machine.snapshot_size()
        );
    }
    let mut bytes = Vec::new();
    machine.snapshot_into(&mut bytes);
    let mut restored = Handover::default();
    restored.restore(&bytes).expect("latest abandonment");
    assert!(restored.abandoned_move(1025).is_some());
    assert_eq!(
        apply_cut(&mut restored, 1026, &cut(0, 1, &[0, 1, 2], 0)),
        Applied::Refused
    );
}

#[compio::test]
async fn given_a_confirmed_copy_when_materialization_is_missing_should_witness_nothing() {
    let directory = tempfile::tempdir().expect("directory");
    let dir_path = partition_path(&directory);
    let first = cut(0, 1, &[0, 1, 3], 0);
    let mut handover = Handover::default();
    apply_cut(&mut handover, 1, &first);
    let confirmed_handover = confirmed(handover, &first);

    let mut original = test_partition_with_replicas(3);
    original.set_partition_dir(dir_path.clone());
    original.open_persistence().await.expect("opens");
    original
        .register_state_machine(Box::new(confirmed_handover.clone()))
        .expect("registers");
    let persistence = Rc::clone(original.persistence.as_ref().expect("opened"));
    let cut_prepare = checksummed_segment_prepare(1, 0, 0, b"cut");
    let confirm_prepare =
        checksummed_segment_prepare(2, cut_prepare.header().checksum, 1, b"confirm");
    persistence
        .append(cut_prepare.into_frozen(), true)
        .expect("appends cut");
    persistence
        .append(confirm_prepare.into_frozen(), true)
        .expect("appends confirm");
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    original.consensus().advance_commit_max(2);
    original.consensus().advance_commit_min(1);
    original.consensus().advance_commit_min(2);
    Box::pin(original.persist_retry_checkpoint(2))
        .await
        .expect("writes retry checkpoint");
    persistence.checkpoint(2);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(
        original.witnessed_cut(),
        Some(AppliedCut { op: 1, cut: first }),
        "a durable confirmed copy must witness its move before materialization is lost"
    );
    drop(original);

    crate::state_transfer::mark_materialization_missing(&dir_path, 0)
        .await
        .expect("marks missing");

    let mut recovered = test_partition_with_replicas(3);
    recovered.set_partition_dir(dir_path);
    recovered
        .register_state_machine(Box::new(confirmed_handover))
        .expect("registers");
    recovered
        .open_persistence()
        .await
        .expect("reopens with missing materialization");

    assert!(recovered.requires_state_transfer());
    assert!(recovered.wal_keeps_log_view());
    assert!(
        recovered
            .persistence
            .as_ref()
            .expect("opened")
            .is_durable_through(2),
        "WAL durability must remain satisfied so only missing materialization blocks witnessing"
    );
    assert_eq!(
        recovered.witnessed_cut(),
        None,
        "a copy awaiting state transfer must not witness its move"
    );
}

#[compio::test]
async fn given_a_confirmed_copy_when_confirm_op_is_unsynced_should_witness_nothing() {
    let directory = tempfile::tempdir().expect("directory");
    let mut copy = test_partition_with_replicas(3);
    copy.set_partition_dir(partition_path(&directory));
    copy.open_persistence().await.expect("opens");
    let first = cut(0, 1, &[0, 1, 3], 0);
    let mut handover = Handover::default();
    apply_cut(&mut handover, 1, &first);
    copy.register_state_machine(Box::new(confirmed(handover, &first)))
        .expect("registers");
    let persistence = Rc::clone(copy.persistence.as_ref().expect("opened"));
    let cut_prepare = checksummed_segment_prepare(1, 0, 0, b"cut");
    let cut_checksum = cut_prepare.header().checksum;
    persistence
        .append(cut_prepare.into_frozen(), true)
        .expect("appends cut");
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(
        persistence.failure().is_none(),
        "cut append failed: {:?}",
        persistence.failure()
    );
    let confirm_prepare = checksummed_segment_prepare(2, cut_checksum, 1, b"confirm");
    persistence
        .append(confirm_prepare.into_frozen(), false)
        .expect("appends confirm without sync");
    if persistence.start() {
        Rc::clone(&persistence).run().await;
    }
    assert!(
        persistence.failure().is_none(),
        "confirm append failed: {:?}",
        persistence.failure()
    );
    assert_eq!(
        copy.witnessed_cut(),
        None,
        "cut synced but confirm_op not synced must not witness"
    );

    persistence.sync();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(copy.witnessed_cut(), Some(AppliedCut { op: 1, cut: first }));

    copy.consensus_mut().set_view(1);
    assert!(copy.consensus().needs_superblock_persist());
    assert!(copy.wal_keeps_log_view());
    assert_eq!(
        copy.witnessed_cut(),
        None,
        "a pending superblock persist must withhold witnessing"
    );
    copy.consensus().mark_superblock_durable(1, 0);
    assert!(!copy.consensus().needs_superblock_persist());
    assert_eq!(copy.witnessed_cut(), Some(AppliedCut { op: 1, cut: first }));

    copy.consensus().set_log_view(1);
    copy.consensus().mark_superblock_durable(1, 1);
    assert!(!copy.consensus().needs_superblock_persist());
    assert!(!copy.wal_keeps_log_view());
    assert_eq!(
        copy.witnessed_cut(),
        None,
        "an uncertified WAL log view must withhold witnessing"
    );
}

#[compio::test]
async fn given_an_unconfirmed_target_epoch_without_open_cut_when_receiving_a_write_should_refuse() {
    let mut partition = with_handover(test_partition_on_shared_bus(3));
    let first = cut(0, 1, &[0, 1, 3], 0);
    let target_view = target_view_after(
        partition.consensus().view(),
        first.target.members().nodes(),
        first.designated_node(),
    )
    .expect("target view");
    partition
        .consensus_mut()
        .enter_configuration(first.target, target_view)
        .expect("enters target configuration without cut");
    assert_eq!(partition.open_cut(), None);
    assert!(partition.awaiting_epoch_confirmation());

    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    };
    let write = partition
        .advance_tiered_floor_request(&advance, 1)
        .expect("advance request");
    assert_eq!(
        refusal(&mut partition, write).await,
        IggyError::TransientNotAccepted.as_code()
    );
}

#[compio::test]
async fn given_a_staged_learner_when_cleared_or_past_max_age_should_not_count_it_staged() {
    let partition = with_handover(test_partition_with_replicas(1));
    let bus = partition.consensus().message_bus();
    connect_learner_link(bus, 3, 0);
    partition.note_staged(3, 0, 0);
    assert!(partition.learner_staged(3, 0, TARGET_READY_LAG_MAX));
    partition.clear_staged(3);
    assert!(!partition.learner_staged(3, 0, TARGET_READY_LAG_MAX));

    partition.note_staged(3, 0, 0);
    assert!(partition.learner_staged(3, 0, TARGET_READY_LAG_MAX));
    bus.owner_table().release(
        ReplicaLinkId {
            replica: 3,
            link: 0,
            epoch: 0,
        },
        0,
    );
    bus.refresh_replica_bundle(3);
    assert!(
        !partition.learner_staged(3, 0, TARGET_READY_LAG_MAX),
        "a disconnected link must invalidate staged progress"
    );
    connect_learner_link(bus, 3, 1);
    assert!(
        !partition.learner_staged(3, 0, TARGET_READY_LAG_MAX),
        "a reconnected link with a new epoch must not inherit prior staged progress"
    );

    partition.note_staged(3, 0, 0);
    assert!(
        !partition.learner_staged(3, 0, TARGET_READY_LAG_MAX),
        "a report stamped with a closed link epoch must not credit the new link"
    );

    partition.note_staged(3, 0, 1);
    std::thread::sleep(Duration::from_millis(2));
    assert!(
        !partition.learner_staged(3, 0, Duration::ZERO),
        "a report older than max_age must not count"
    );
}

#[compio::test]
async fn given_an_acting_primary_with_a_divergent_prepare_when_shutdown_follows_a_refused_cut_should_not_apply_it()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([2; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let config = repair_config();

    let mut primary = with_handover(test_partition_on_shared_bus(3));
    let divergent_write = primary
        .advance_tiered_floor_request(
            &AdvanceTieredFloor {
                start: 0,
                up_to: 9,
                hash: [1; 32],
            },
            1,
        )
        .expect("advance request");
    Box::pin(primary.on_request(divergent_write, None)).await;
    assert_eq!(primary.consensus().pipeline_len(), 1);
    assert_eq!(primary.consensus().commit_min(), 0);

    assert!(
        !primary.commit_through_cut(2, cut_checksum),
        "a still-acting primary must not fence or raise commit_max on a divergent journal"
    );
    assert!(!primary.view_fenced());
    assert_eq!(primary.consensus().commit_max(), 0);
    primary.begin_shutdown_io();
    let _step = primary.resume_io(&config).await;
    assert_eq!(
        primary.consensus().commit_min(),
        0,
        "shutdown drain must not apply a divergent queued prepare"
    );
}

#[compio::test]
async fn given_two_pipelined_prepares_when_truncating_the_tail_should_rewind_the_sequencer_and_deny_parked_requests()
 {
    let mut primary = with_handover(test_partition_on_shared_bus(3));
    for seq in 1..=2u8 {
        let request = primary
            .advance_tiered_floor_request(
                &AdvanceTieredFloor {
                    start: 0,
                    up_to: u64::from(seq),
                    hash: [seq; 32],
                },
                u64::from(seq),
            )
            .expect("advance request");
        Box::pin(primary.on_request(request, None)).await;
    }
    let parked = primary
        .advance_tiered_floor_request(
            &AdvanceTieredFloor {
                start: 0,
                up_to: 3,
                hash: [3; 32],
            },
            3,
        )
        .expect("parked advance request");
    assert!(
        primary
            .consensus()
            .push_queued_request(consensus::RequestEntry::with_sender(parked, None))
            .is_ok()
    );
    assert_eq!(primary.consensus().pipeline_len(), 2);
    assert_eq!(
        primary
            .consensus()
            .with_pipeline(consensus::Pipeline::request_queue_len),
        1,
        "one request must be parked behind the pipeline before truncation"
    );
    let kept_checksum = primary
        .log
        .journal()
        .inner
        .repair_header(1)
        .expect("kept op 1")
        .checksum;
    let removed = primary
        .truncate_uncommitted_from(2)
        .await
        .expect("truncates from op 2");
    assert!(removed > 0);
    assert_eq!(primary.consensus().pipeline_len(), 1);
    assert_eq!(
        primary
            .consensus()
            .with_pipeline(consensus::Pipeline::request_queue_len),
        0,
        "truncation must deny parked requests"
    );
    assert_eq!(primary.consensus().sequencer().current_sequence(), 1);
    assert_eq!(primary.consensus().last_prepare_checksum(), kept_checksum);
    primary.drain_request_queue_into_prepares(1).await;
    let replacement = primary
        .advance_tiered_floor_request(
            &AdvanceTieredFloor {
                start: 0,
                up_to: 99,
                hash: [9; 32],
            },
            4,
        )
        .expect("replacement request");
    Box::pin(primary.on_request(replacement, None)).await;
    assert_eq!(primary.consensus().pipeline_len(), 2);
    assert_eq!(primary.consensus().sequencer().current_sequence(), 2);
}

#[compio::test]
async fn given_a_divergent_pipelined_prepare_when_repaired_should_discard_it_and_chain_to_the_replacement()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([2; 32], &first).await;
    let divergent = journal_floor_then_cut([1; 32], &first).await;
    let mut backup = with_handover(test_backup_on_shared_bus(3));
    let stale =
        Message::<PrepareHeader>::try_from(Owned::copy_from_slice(divergent[0].1.as_slice()))
            .expect("stale prepare");
    assert_ne!(stale.header().checksum, canonical[0].0);
    backup
        .consensus()
        .with_pipeline_mut(|pipeline| pipeline.push(PipelineEntry::new(*stale.header())));
    backup.consensus().sequencer().set_sequence(1);
    backup
        .consensus()
        .set_last_prepare_checksum(stale.header().checksum);
    assert_eq!(backup.consensus().pipeline_len(), 1);
    assert!(backup.commit_through_cut(2, canonical[1].0));
    backup.set_repair(Some(RepairSession {
        nonce: 1,
        view: 0,
        from_op: 1,
        commit_to_op: 2,
        fetch_to_op: 2,
        floor: None,
        peer: 0,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(1),
    }));
    let replacement =
        Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[0].1.as_slice()))
            .expect("canonical prepare");
    assert_eq!(
        backup.apply_repaired_prepare(replacement).await,
        crate::RepairIngest::Handled
    );
    assert_eq!(backup.consensus().pipeline_len(), 0);
    assert_eq!(backup.consensus().sequencer().current_sequence(), 1);
    assert_eq!(backup.consensus().last_prepare_checksum(), canonical[0].0);
    assert_eq!(
        backup
            .log
            .journal()
            .inner
            .repair_header(1)
            .unwrap()
            .checksum,
        canonical[0].0
    );
}

#[compio::test]
async fn given_a_divergent_backup_when_the_cut_arrives_should_drop_the_broken_suffix_before_committing()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([2; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let config = repair_config();
    let mut repairing_backup = with_handover(test_backup_on_shared_bus(3));
    let divergent_entry = journal_floor_then_cut([1; 32], &first).await;
    repairing_backup
        .log
        .journal()
        .inner
        .append(divergent_entry[0].1.clone())
        .await
        .expect("appends divergent op 1");
    assert!(repairing_backup.commit_through_cut(2, cut_checksum));
    repairing_backup
        .log
        .journal()
        .inner
        .append(canonical[1].1.clone())
        .await
        .expect("appends cut op");
    assert_eq!(
        repairing_backup.prove_view_window().await,
        Some(crate::ViewWindowVerdict::Break { op: 1 }),
        "proof must reject the divergent prepare at op 1"
    );
    for (_, entry) in &canonical {
        repairing_backup
            .log
            .journal()
            .inner
            .append(entry.clone())
            .await
            .expect("appends canonical");
    }
    repairing_backup.commit_journal(&config).await;
    assert!(!repairing_backup.view_fenced());
    assert_eq!(repairing_backup.consensus().commit_min(), 2);
}

#[compio::test]
async fn given_an_empty_journal_window_when_committing_through_cut_should_fence_and_reject_divergent_cut_prepare()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([7; 32], &first).await;
    let divergent = journal_floor_then_cut([8; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let config = repair_config();

    let mut copy = with_handover(test_backup_on_shared_bus(3));
    assert!(copy.commit_through_cut(2, cut_checksum));
    assert!(copy.view_fenced());
    assert!(copy.has_cut_fence(2, cut_checksum));
    assert!(copy.commit_through_cut(2, cut_checksum));
    assert!(copy.has_cut_fence(2, cut_checksum));

    for (_, entry) in &divergent {
        copy.log
            .journal()
            .inner
            .append(entry.clone())
            .await
            .expect("appends divergent");
    }
    copy.commit_journal(&config).await;
    assert_eq!(
        copy.consensus().commit_min(),
        0,
        "a delayed conflicting prepare at the cut must not apply on an empty-window cut fence"
    );
    assert!(copy.view_fenced());
    assert!(
        copy.log.journal().inner.header_by_op(2).is_none(),
        "the broken cut prepare must be dropped"
    );

    copy.log
        .journal()
        .inner
        .append(canonical[1].1.clone())
        .await
        .expect("appends canonical cut op");
    copy.commit_journal(&config).await;
    assert_eq!(copy.consensus().commit_min(), 0);
    assert!(
        copy.log.journal().inner.header_by_op(1).is_none(),
        "the broken lower prepare must be dropped once the cut header exposes the mismatch"
    );

    copy.log
        .journal()
        .inner
        .append(canonical[0].1.clone())
        .await
        .expect("appends canonical op 1");
    copy.log
        .journal()
        .inner
        .append(canonical[1].1.clone())
        .await
        .expect("appends canonical op 2");
    copy.commit_journal(&config).await;
    assert!(!copy.view_fenced());
    assert_eq!(copy.consensus().commit_min(), 2);
}

#[compio::test]
async fn given_a_cut_fenced_repair_when_memory_budget_is_exhausted_should_refuse_floor_for_state_transfer()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([5; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let config = repair_config();

    let backup_consensus = VsrConsensus::new(
        1,
        1,
        3,
        IggyNamespace::new(0, 0, 0).inner(),
        Rc::new(IggyMessageBus::new(1)),
        LocalPipeline::new(),
    );
    backup_consensus.init();
    let mut backup = with_handover(IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        backup_consensus,
        config.segment_size,
    ));
    assert!(!backup.consensus().view_log_unproven());
    assert!(backup.commit_through_cut(2, cut_checksum));
    assert!(backup.view_fenced());
    backup.set_repair(Some(RepairSession {
        nonce: 1,
        view: 0,
        from_op: 1,
        commit_to_op: 2,
        fetch_to_op: 2,
        floor: None,
        peer: 0,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(1),
    }));
    let tight = Arc::new(RepairMemoryBudget::new(1));
    backup.proof_walk_memory = Some(tight.reservation());
    let op1 = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[0].1.as_slice()))
        .expect("op 1");
    let _ingest = backup.apply_repaired_prepare(op1).await;
    assert!(backup.log.journal().inner.is_empty());
    assert_eq!(
        backup.complete_repair(&config).await,
        RepairConclusion::FloorRefused { floor: 0, to_op: 2 },
        "cut-fenced repair must fall back to state transfer when the memory budget runs out"
    );

    let generous = Arc::new(RepairMemoryBudget::new(64 * 1024));
    backup.proof_walk_memory = Some(generous.reservation());
    backup.set_repair(Some(RepairSession {
        nonce: 2,
        view: 0,
        from_op: 1,
        commit_to_op: 2,
        fetch_to_op: 2,
        floor: None,
        peer: 0,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(1),
    }));
    let op1 = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[0].1.as_slice()))
        .expect("op 1");
    let _ingest = backup.apply_repaired_prepare(op1).await;
    assert!(
        backup
            .proof_walk_memory
            .as_ref()
            .expect("reservation")
            .bytes()
            > 0,
        "cut-fenced repair must charge retained frames against the proof budget"
    );
    let op2 = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[1].1.as_slice()))
        .expect("op 2");
    let _ingest = backup.apply_repaired_prepare(op2).await;
    backup.commit_journal(&config).await;
    assert!(!backup.view_fenced());
    assert_eq!(backup.consensus().commit_min(), 2);
    assert_eq!(
        backup
            .proof_walk_memory
            .as_ref()
            .expect("reservation")
            .bytes(),
        0,
        "lifting the cut fence must release its reserved proof memory"
    );
}

#[compio::test]
async fn given_a_fenced_repair_above_recovered_commit_when_commit_min_climbs_should_keep_proof_walk_memory_charged()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([6; 32], &first).await;
    let config = repair_config();

    let mut backup = with_handover(test_backup_on_shared_bus(3));
    backup.recovered_commit = 1;
    backup.consensus().advance_commit_max(2);
    backup.fence_view_window(2, None);
    backup
        .log
        .journal()
        .inner
        .append(canonical[0].1.clone())
        .await
        .expect("recovered op 1");
    assert!(backup.view_fenced());
    assert_eq!(backup.fence_floor(), 1);

    let budget = Arc::new(RepairMemoryBudget::new(64 * 1024));
    backup.proof_walk_memory = Some(budget.reservation());
    backup.set_repair(Some(RepairSession {
        nonce: 1,
        view: 0,
        from_op: 2,
        commit_to_op: 2,
        fetch_to_op: 2,
        floor: None,
        peer: 0,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(2),
    }));
    let op2 = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[1].1.as_slice()))
        .expect("op 2");
    assert_eq!(
        backup.apply_repaired_prepare(op2).await,
        crate::RepairIngest::Handled
    );
    assert!(backup.log.journal().inner.holds_op(2));
    let charged_before_climb = backup
        .proof_walk_memory
        .as_ref()
        .expect("reservation")
        .bytes();
    assert!(charged_before_climb > 0);

    backup.commit_journal(&config).await;
    assert_eq!(backup.consensus().commit_min(), 1);
    backup.commit_journal(&config).await;
    assert_eq!(backup.consensus().commit_min(), 1);
    assert!(backup.view_fenced());
    assert_eq!(
        backup
            .proof_walk_memory
            .as_ref()
            .expect("reservation")
            .bytes(),
        charged_before_climb,
        "advancing commit_min toward recovered_commit under a fence must keep proof memory charged"
    );
}

#[compio::test]
async fn given_a_discarded_prepare_below_a_missing_cut_op_when_repairing_should_accept_cut_drop_discarded_and_apply_canonical()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([9; 32], &first).await;
    let divergent = journal_floor_then_cut([10; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let config = repair_config();

    for replica_view in [0u32, 3] {
        let mut backup = with_handover(test_backup_on_shared_bus(3));
        backup.consensus_mut().set_view(replica_view);
        backup.consensus().set_log_view(replica_view);
        backup
            .log
            .journal()
            .inner
            .append(divergent[0].1.clone())
            .await
            .expect("append discarded op 1");
        assert!(!backup.consensus().view_log_unproven());
        assert!(backup.commit_through_cut(2, cut_checksum));
        assert!(backup.has_cut_fence(2, cut_checksum));
        assert_eq!(backup.consensus().commit_max(), 2);

        backup.set_repair(Some(RepairSession {
            nonce: 1,
            view: replica_view,
            from_op: 2,
            commit_to_op: 2,
            fetch_to_op: 2,
            floor: None,
            peer: 0,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(2),
        }));
        let cut_frame =
            Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[1].1.as_slice()))
                .expect("cut op 2");
        assert_eq!(
            backup.apply_repaired_prepare(cut_frame).await,
            crate::RepairIngest::Handled,
            "discarded op 1 under the cut fence must not contradict canonical op 2 (view {replica_view})"
        );
        assert!(backup.log.journal().inner.holds_op(2));
        assert_eq!(
            backup.prove_view_window().await,
            Some(crate::ViewWindowVerdict::Break { op: 1 }),
            "proving the cut fence must break at discarded op 1 (view {replica_view})"
        );
        assert!(!backup.log.journal().inner.holds_op(1));
        assert!(!backup.log.journal().inner.holds_op(2));

        for op_index in [0, 1] {
            let frame = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(
                canonical[op_index].1.as_slice(),
            ))
            .expect("canonical frame");
            assert_eq!(
                backup.apply_repaired_prepare(frame).await,
                crate::RepairIngest::Handled,
                "canonical op {} must ingest after dropping discarded op 1 (view {replica_view})",
                op_index + 1
            );
        }
        backup.commit_journal(&config).await;
        assert!(!backup.view_fenced());
        assert_eq!(backup.consensus().commit_min(), 2);
        assert_eq!(
            backup
                .handover()
                .and_then(Handover::open_cut)
                .map(|open| open.op),
            Some(2)
        );
    }
}

#[compio::test]
async fn given_a_cut_fence_when_installing_a_checkpoint_below_the_cut_should_keep_the_cut_across_views()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([13; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let mut backup = with_handover(test_backup_on_shared_bus(3));
    assert!(backup.commit_through_cut(2, cut_checksum));

    backup
        .consensus()
        .install_checkpoint(1, Some(canonical[0].0));
    backup.forget_recovered_commit();
    assert_eq!(backup.fence_floor(), 1);
    assert_eq!(backup.consensus().commit_max(), 2);
    assert!(backup.commit_through_cut(2, cut_checksum));

    backup.consensus_mut().set_view(1);
    backup.consensus().set_log_view(1);
    backup.fence_view_window(1, None);
    assert!(backup.has_cut_fence(2, cut_checksum));

    backup.consensus().install_checkpoint(2, Some(cut_checksum));
    backup.forget_recovered_commit();
    backup.fence_view_window(2, None);
    assert!(!backup.has_cut_fence(2, cut_checksum));
}

#[compio::test]
async fn given_a_cut_fence_when_a_late_start_view_replaces_the_fence_should_reinstall_cut_fence_and_refuse_divergent_commit()
 {
    let first = cut(0, 1, &[0, 1, 3], 0);
    let canonical = journal_floor_then_cut([11; 32], &first).await;
    let divergent = journal_floor_then_cut([12; 32], &first).await;
    let cut_checksum = canonical[1].0;
    let config = repair_config();

    let mut backup = with_handover(test_backup_on_shared_bus(3));
    backup
        .log
        .journal()
        .inner
        .append(divergent[0].1.clone())
        .await
        .expect("append discarded op 1");
    assert!(backup.commit_through_cut(2, cut_checksum));
    assert!(backup.has_cut_fence(2, cut_checksum));
    assert_eq!(backup.consensus().commit_max(), 2);

    // A late StartView from a superseded view must keep the cut fence even with an empty window.
    backup.consensus_mut().set_view(1);
    backup.consensus().set_log_view(1);
    backup.fence_view_window(0, None);
    assert!(
        backup.has_cut_fence(2, cut_checksum),
        "fence_view_window(0, None) must reinstall the cut fence in the adopted view"
    );
    backup.commit_journal(&config).await;
    assert_eq!(
        backup.consensus().commit_min(),
        0,
        "divergent op 1 must not commit after a late StartView with through == 0"
    );

    // Late StartView naming a divergent op 2 anchor must not overwrite the cut fence either.
    let divergent_anchor =
        *Message::<PrepareHeader>::try_from(Owned::copy_from_slice(divergent[1].1.as_slice()))
            .expect("divergent op 2")
            .header();
    backup.consensus_mut().set_view(2);
    backup.consensus().set_log_view(2);
    backup.fence_view_window(1, Some(divergent_anchor));
    assert!(
        backup.has_cut_fence(2, cut_checksum),
        "fence_view_window with a divergent anchor must keep the cut fence"
    );
    backup.commit_journal(&config).await;
    assert_eq!(
        backup.consensus().commit_min(),
        0,
        "divergent op 1 must not commit under a superseded view's anchor"
    );

    // Repairing the canonical cut breaks the divergent entry and applies the cut cleanly.
    backup.set_repair(Some(RepairSession {
        nonce: 2,
        view: 2,
        from_op: 2,
        commit_to_op: 2,
        fetch_to_op: 2,
        floor: None,
        peer: 0,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(2),
    }));
    let cut_frame =
        Message::<PrepareHeader>::try_from(Owned::copy_from_slice(canonical[1].1.as_slice()))
            .expect("cut op 2");
    assert_eq!(
        backup.apply_repaired_prepare(cut_frame).await,
        crate::RepairIngest::Handled
    );
    assert_eq!(
        backup.prove_view_window().await,
        Some(crate::ViewWindowVerdict::Break { op: 1 })
    );
    for op_index in [0, 1] {
        let frame = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(
            canonical[op_index].1.as_slice(),
        ))
        .expect("canonical frame");
        assert_eq!(
            backup.apply_repaired_prepare(frame).await,
            crate::RepairIngest::Handled
        );
    }
    backup.commit_journal(&config).await;
    assert!(!backup.view_fenced());
    assert_eq!(backup.consensus().commit_min(), 2);

    // Once commit_min reaches the cut op, later view changes no longer reinstall the cut fence.
    backup.consensus_mut().set_view(3);
    backup.fence_view_window(0, None);
    assert!(!backup.view_fenced());
}
