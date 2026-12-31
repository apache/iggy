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

//! The peer manifests that a follower commits: the deltas its primary
//! proposes for a fetched manifest, the machine every replica applies them
//! to, and the peer log that follows the machine.

use super::offsets::persisted_offset;
use super::peer_log::{ORIGIN_ROOT, follower, listed, log_shape, manifest_of, unattached};
use super::segment_chain::PREFIX;
use super::*;
use crate::inspection::{builtin_state_machines, inspect_offsets, inspect_retry_checkpoint};
use crate::peer_manifests::{
    DELTA_SEGMENTS_MAX, FOLLOW_PEER_MANIFEST, PEER_MANIFEST_MACHINE, PeerManifestCommitError,
    PeerManifestDelta, PeerManifests, deltas,
};
use crate::state_machine::{Applied, MachineCommand, PartitionStateMachine, StateMachineSnapshot};
use crate::state_transfer::{ConsumerOffsetsWire, PartitionInstallError};
use crate::{PeerLogError, PeerManifestRefusal, SegmentLocation};
use iggy_common::{IggyDuration, IggyExpiry, IggyTimestamp, PollingStrategy};
use iggy_object_store::{MemoryStore, ObjectPrefix, PartitionManifest};
use journal::read_only_storage::ReadOnlyStorage;
use std::time::Duration;

const CONSUMER_ID: u32 = 7;

/// A manifest of `count` one-segment runs of ten offsets from `first`,
/// above `trim_point`.
fn run_of(trim_point: Option<u64>, first: u64, count: u64) -> PartitionManifest {
    let ranges: Vec<(u64, u64)> = (0..count)
        .map(|index| (first + index * 10, first + index * 10 + 9))
        .collect();
    manifest_of(trim_point, &ranges)
}

/// Apply every delta that takes the machine from what it holds to
/// `fetched`, and return the manifest of each step.
fn commit_all(machine: &mut PeerManifests, fetched: &PartitionManifest) -> Vec<PartitionManifest> {
    let steps = deltas(machine.applied(), fetched).unwrap();
    steps
        .iter()
        .enumerate()
        .map(|(op, delta)| {
            assert_eq!(apply(machine, op as u64 + 1, delta), Applied::Changed);
            machine.applied().unwrap().clone()
        })
        .collect()
}

fn apply(machine: &mut PeerManifests, op: u64, delta: &PeerManifestDelta) -> Applied {
    let payload = delta.encode();
    machine.apply(
        op,
        MachineCommand {
            kind: FOLLOW_PEER_MANIFEST,
            payload: &payload,
        },
    )
}

/// Commit `delta` on `partition` as a replica does at commit.
fn commit<SB: SuperblockStore>(
    partition: &mut IggyPartition<IggyMessageBus, SB>,
    op: u64,
    delta: &PeerManifestDelta,
) {
    let payload = delta.encode();
    let applied = partition
        .state_machines
        .apply(
            op,
            MachineCommand {
                kind: FOLLOW_PEER_MANIFEST,
                payload: &payload,
            },
        )
        .unwrap();
    if applied == Applied::Changed {
        partition.follow_committed_peer_manifest();
    }
}

#[test]
fn given_each_delta_shape_when_encoded_should_decode_to_the_same_delta() {
    let fetched = run_of(Some(4), 5, 3);
    for delta in [
        PeerManifestDelta {
            prefix: PREFIX,
            published_at: 77,
            floor: fetched.floor,
            trim_point: fetched.trim_point,
            segments_keyed_by_both_offsets: true,
            kept: 2,
            segments: fetched.segments,
        },
        PeerManifestDelta {
            prefix: PREFIX,
            published_at: 0,
            floor: None,
            trim_point: None,
            segments_keyed_by_both_offsets: false,
            kept: 0,
            segments: Vec::new(),
        },
    ] {
        let payload = delta.encode();
        assert_eq!(PeerManifestDelta::decode(&payload).as_ref(), Some(&delta));
        assert_eq!(
            PeerManifestDelta::decode(&payload[..payload.len() - 1]),
            None
        );
    }
}

#[test]
fn given_a_long_first_manifest_when_split_should_commit_it_in_bounded_steps_with_rising_floors() {
    let mut machine = PeerManifests::default();
    let count = DELTA_SEGMENTS_MAX as u64 * 2 + 10;
    let fetched = run_of(None, 0, count);

    let steps = commit_all(&mut machine, &fetched);

    assert_eq!(steps.len(), 3);
    let floors: Vec<Option<u64>> = steps.iter().map(|step| step.floor).collect();
    assert!(floors.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(machine.applied(), Some(&fetched));
    for delta in deltas(None, &fetched).unwrap() {
        assert!(delta.segments.len() <= DELTA_SEGMENTS_MAX);
        assert!(delta.encode().len() + 8 <= crate::state_machine::COMMAND_BYTES_MAX);
    }
}

#[test]
fn given_an_appended_and_trimmed_manifest_when_split_should_list_only_the_new_segments() {
    let mut machine = PeerManifests::default();
    commit_all(&mut machine, &run_of(None, 0, 4));
    let fetched = run_of(Some(9), 10, 5);

    let steps = deltas(machine.applied(), &fetched).unwrap();

    assert_eq!(steps.len(), 1);
    assert_eq!(
        steps[0].kept, 3,
        "the three segments above the trim point stay"
    );
    assert_eq!(steps[0].segments, fetched.segments[3..]);
    commit_all(&mut machine, &fetched);
    assert_eq!(machine.applied(), Some(&fetched));
}

#[test]
fn given_a_committed_delta_when_committed_again_should_hold_the_same_manifest() {
    let mut machine = PeerManifests::default();
    commit_all(&mut machine, &run_of(None, 0, 2));
    let fetched = run_of(Some(9), 10, 3);
    let delta = deltas(machine.applied(), &fetched).unwrap().remove(0);

    assert_eq!(apply(&mut machine, 10, &delta), Applied::Changed);
    assert_eq!(apply(&mut machine, 11, &delta), Applied::Changed);

    assert_eq!(machine.applied(), Some(&fetched));
}

#[test]
fn given_deltas_that_break_the_log_when_applied_should_refuse_each_and_keep_the_manifest() {
    let mut machine = PeerManifests::default();
    let applied = run_of(None, 0, 3);
    commit_all(&mut machine, &applied);
    let newer = deltas(machine.applied(), &run_of(None, 0, 4))
        .unwrap()
        .remove(0);
    let other_prefix = PeerManifestDelta {
        prefix: ObjectPrefix {
            created_revision: PREFIX.created_revision + 1,
            ..PREFIX
        },
        ..newer.clone()
    };
    let keeps_too_many = PeerManifestDelta {
        kept: 9,
        ..newer.clone()
    };
    let goes_back = PeerManifestDelta {
        floor: Some(19),
        kept: 2,
        segments: Vec::new(),
        ..newer
    };
    let with_a_gap = PeerManifestDelta {
        segments: vec![listed(40, 49)],
        floor: Some(49),
        ..newer
    };

    for (op, delta) in [other_prefix, keeps_too_many, goes_back, with_a_gap]
        .iter()
        .enumerate()
    {
        assert_eq!(
            apply(&mut machine, op as u64 + 10, delta),
            Applied::Refused,
            "{delta:?}"
        );
        assert_eq!(machine.applied(), Some(&applied));
    }
    assert_eq!(
        machine.apply(
            20,
            MachineCommand {
                kind: FOLLOW_PEER_MANIFEST,
                payload: &[1, 2, 3],
            },
        ),
        Applied::Refused
    );
}

#[test]
fn given_a_committed_manifest_when_snapshotted_should_restore_the_same_manifest() {
    let mut machine = PeerManifests::default();
    assert!(!machine.holds_state());
    let fetched = run_of(Some(4), 5, 6);
    commit_all(&mut machine, &fetched);
    let mut snapshot = Vec::new();
    machine.snapshot_into(&mut snapshot);
    assert_eq!(
        (iggy_binary_protocol::REPLICA_WIRE_REVISION, &snapshot[..8]),
        (33, b"IGGYMAN2".as_slice())
    );

    let mut restored = PeerManifests::default();
    restored.restore(&snapshot).unwrap();

    assert_eq!(restored.applied(), Some(&fetched));
    assert!(restored.restore(&snapshot[..snapshot.len() - 1]).is_err());
    restored.reset();
    assert_eq!(restored.applied(), None);
}

#[test]
fn given_a_snapshot_with_an_unlisted_floor_when_restoring_should_refuse_the_manifest() {
    let mut snapshot = run_of(None, 0, 1);
    snapshot.floor = Some(snapshot.floor.unwrap() + 1);
    let mut machine = PeerManifests::default();
    assert!(machine.restore(&snapshot.encode()).is_err());
    assert_eq!(machine.applied(), None);
}

#[compio::test]
async fn given_committed_deltas_when_a_follower_applies_them_should_bring_its_peer_log_along() {
    let (_directory, mut partition) = follower(Rc::new(MemoryStore::new()));
    partition.register_builtin_state_machines().unwrap();
    let remote = |start, end| (start, end, SegmentLocation::Remote);
    let tail = |start| (start, start, SegmentLocation::Local);
    let first = run_of(None, 0, 2);
    let second = run_of(Some(9), 10, 3);

    let mut op = 0;
    for fetched in [&first, &second] {
        for delta in deltas(partition.committed_peer_manifest(), fetched).unwrap() {
            op += 1;
            commit(&mut partition, op, &delta);
        }
    }

    assert_eq!(partition.committed_peer_manifest(), Some(&second));
    assert_eq!(
        log_shape(&partition),
        (
            vec![remote(10, 19), remote(20, 29), remote(30, 39), tail(40)],
            39,
            true
        )
    );
}

#[compio::test]
async fn given_a_restarted_follower_with_committed_manifests_when_it_follows_again_should_rebuild_its_log()
 {
    let (_directory, mut before) = follower(Rc::new(MemoryStore::new()));
    before.register_builtin_state_machines().unwrap();
    let fetched = run_of(None, 0, 3);
    for (op, delta) in deltas(None, &fetched).unwrap().iter().enumerate() {
        commit(&mut before, op as u64 + 1, delta);
    }
    let snapshot = before.machines_snapshot_at(1).unwrap().unwrap();

    let (_restarted_directory, mut restarted) = unattached();
    restarted.register_builtin_state_machines().unwrap();
    restarted.restore_machines(Some(&snapshot), 1).unwrap();
    // A restart can count the peer's offsets before the log follows it.
    restarted.set_offset_space_used(true);
    restarted
        .follow_peer_log(super::peer_log::ORIGIN_ROOT, PREFIX)
        .unwrap();

    assert_eq!(log_shape(&restarted), log_shape(&before));
}

fn shadow_with_store(
    partition: IggyPartition<IggyMessageBus, RecordingSuperblock>,
    store: &Rc<RecordingSuperblock>,
    recovered: Option<&consensus::VsrState>,
) -> Box<IggyPartition<IggyMessageBus, RecordingSuperblock>> {
    let mut shadow = Box::new(partition);
    shadow.register_builtin_state_machines().unwrap();
    shadow.set_superblock(Rc::clone(store), recovered);
    shadow.restore_offset_frontier(recovered);
    shadow.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    shadow
}

#[compio::test]
async fn given_a_failed_peer_floor_when_manifests_advance_should_publish_only_the_durable_log() {
    let config = repair_config();
    let store = Rc::new(RecordingSuperblock::default());
    let mut shadow = shadow_with_store(solo_recording_partition(), &store, None);
    shadow.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    let first = run_of(None, 0, 1);
    let second = run_of(None, 0, 2);
    let last = run_of(None, 0, 3);

    commit(&mut shadow, 1, &deltas(None, &first).unwrap()[0]);
    store.fail_writes.set(true);
    let crate::PartitionIoStep::Ready(plan) = shadow.resume_io(&config).await else {
        panic!("the first committed peer floor requires a superblock write");
    };
    execute_partition_io_plan(&mut shadow, &config, plan).await;
    assert_eq!(store.attempts.get(), 1);
    assert_eq!(shadow.offset_frontier(), 0);
    assert_eq!(shadow.peer_log().unwrap().applied(), None);
    assert_eq!(shadow.committed_peer_manifest(), Some(&first));

    shadow.superblock_retry_after_micros.set(u64::MAX);
    store.fail_writes.set(false);
    commit(&mut shadow, 2, &deltas(Some(&first), &second).unwrap()[0]);
    assert!(matches!(
        shadow.resume_io(&config).await,
        crate::PartitionIoStep::Pending
    ));
    assert_eq!(store.attempts.get(), 1);
    shadow.superblock_retry_after_micros.set(0);
    let crate::PartitionIoStep::Ready(plan) = shadow.resume_io(&config).await else {
        panic!("the retry must cover both committed floors");
    };
    let captured = shadow.capture_io(plan, &config).unwrap().unwrap();
    commit(&mut shadow, 3, &deltas(Some(&second), &last).unwrap()[0]);
    let result = captured.job.execute().await;
    shadow.accept_io(captured.identity, result).unwrap();
    captured.gate.unwrap().release();
    assert_eq!(last_recorded_frontier(&store), second.floor.unwrap() + 1);
    assert_eq!(shadow.offset_frontier(), 0);
    assert_eq!(shadow.log.segments().len(), 1);
    assert_eq!(shadow.poll_visibility().1.offset, None);

    settle_partition_io(&mut shadow, &config).await;
    assert_eq!(store.attempts.get(), 3);
    assert_eq!(last_recorded_frontier(&store), last.floor.unwrap() + 1);
    assert_eq!(shadow.poll_visibility().1.offset, last.floor);
    assert_eq!(shadow.log.segments().len(), last.segments.len() + 1);
}

async fn commit_offsets_before_peer_sync(
    shadow: &mut IggyPartition<IggyMessageBus, RecordingSuperblock>,
    store: &RecordingSuperblock,
    config: &PartitionsConfig,
    manifest: &PartitionManifest,
) -> [(ConsumerKind, u64); ConsumerKind::COUNT] {
    let directory = config.get_partition_path(1, 1, 0);
    set_offset_dirs_under(shadow, Path::new(&directory));
    shadow.set_partition_dir(directory);
    shadow.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    commit(shadow, 1, &deltas(None, manifest).unwrap()[0]);
    store.fail_writes.set(true);
    settle_partition_io(shadow, config).await;
    assert!(store.attempts.get() > 0);
    assert_eq!(shadow.offset_frontier(), 0);
    shadow.superblock_retry_after_micros.set(u64::MAX);

    let floor = manifest.floor.unwrap();
    let offsets = [
        (ConsumerKind::Consumer, floor),
        (ConsumerKind::ConsumerGroup, floor - 1),
        (ConsumerKind::ExternalGroup, floor + 1),
    ];
    let mut checkpoint = 1;
    for (kind, offset) in offsets {
        checkpoint += 1;
        shadow.stage_consumer_offset_upsert(checkpoint, kind, CONSUMER_ID, offset, false);
        shadow
            .apply_staged_consumer_offset_commit(checkpoint)
            .await
            .unwrap();
    }
    shadow
        .dedup_mut()
        .commit_capacity(consensus::PARTITION_DEDUP_CLIENTS_MAX)
        .unwrap();
    shadow.consensus().sequencer().set_sequence(checkpoint);
    shadow
        .consensus()
        .restore_commit_state(checkpoint, checkpoint);
    offsets
}

#[compio::test]
async fn given_an_unpublished_peer_floor_when_receiving_a_manifest_should_protect_the_committed_prefix()
 {
    let store = Rc::new(RecordingSuperblock::default());
    let mut shadow = shadow_with_store(solo_recording_partition(), &store, None);
    shadow.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    let committed = run_of(None, 0, 2);
    commit(&mut shadow, 1, &deltas(None, &committed).unwrap()[0]);
    store.fail_writes.set(true);
    settle_partition_io(&mut shadow, &repair_config()).await;
    assert!(store.attempts.get() > 0);
    assert!(shadow.peer_log().unwrap().applied().is_none());
    let check_transfer = |manifest: &PartitionManifest| {
        let wire = ConsumerOffsetsWire {
            next_offset: manifest.floor.unwrap() + 1,
            machines: Some(StateMachineSnapshot::from_parts(
                2,
                &[(PEER_MANIFEST_MACHINE, &manifest.encode())],
            )),
            ..ConsumerOffsetsWire::default()
        };
        shadow.check_transferred_peer_log(&wire, false)
    };

    let stale = run_of(None, 0, 1);
    assert!(matches!(
        check_transfer(&stale),
        Err(PartitionInstallError::PeerManifest(
            PeerManifestRefusal::GoesBack { .. }
        ))
    ));
    let mut diverged = committed.clone();
    diverged.segments[1].size += 1;
    assert!(matches!(
        check_transfer(&diverged),
        Err(PartitionInstallError::PeerManifest(
            PeerManifestRefusal::Diverged {
                start_offset: 10,
                ..
            }
        ))
    ));
    assert!(matches!(
        shadow.peer_manifest_requests(&diverged, 2),
        Err(PeerManifestCommitError::Refused(
            PeerManifestRefusal::Diverged {
                start_offset: 10,
                ..
            }
        ))
    ));
    check_transfer(&committed).unwrap();
    check_transfer(&run_of(None, 0, 3)).unwrap();
    check_transfer(&run_of(Some(9), 10, 1)).unwrap();
    assert_eq!(shadow.committed_peer_manifest(), Some(&committed));
    assert!(shadow.peer_log().unwrap().applied().is_none());
}

#[compio::test]
async fn given_an_unpublished_peer_floor_when_transferring_should_keep_committed_offsets() {
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let store = Rc::new(RecordingSuperblock::default());
    let mut donor = shadow_with_store(solo_recording_partition(), &store, None);
    let manifest = run_of(None, 0, 1);
    let offsets = commit_offsets_before_peer_sync(&mut donor, &store, &config, &manifest).await;

    let offer = Box::pin(serve_offer(&mut donor)).await;
    assert!(offer.segments.is_empty());
    assert_eq!(donor.poll_visibility().1.offset, None);
    let wire = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    assert_eq!(wire.next_offset, manifest.floor.unwrap() + 1);

    let (_directory, mut receiver) = transfer_receiver();
    receiver.register_builtin_state_machines().unwrap();
    receiver.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    receiver
        .install_state_transfer(&config, offer.commit_op, Vec::new(), &offer.offsets.1)
        .await
        .unwrap();

    assert_eq!(receiver.consensus().commit_min(), offer.commit_op);
    assert_eq!(receiver.committed_peer_manifest(), Some(&manifest));
    for (kind, offset) in offsets {
        assert_eq!(
            receiver.retained_consumer_offsets(kind),
            [(CONSUMER_ID, offset)],
            "{kind}"
        );
        let path = receiver.persisted_offset_path(kind, CONSUMER_ID).unwrap();
        assert_eq!(persisted_offset(&path), Some(offset), "{kind}");
    }
}

#[compio::test]
async fn given_a_checkpoint_before_the_first_peer_floor_sync_when_restarting_should_keep_consumer_offsets()
 {
    const AHEAD_GROUP_ID: u32 = 8;
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    let store = Rc::new(RecordingSuperblock::default());
    let backup = || {
        let mut shadow = shadow_with_store(partition_at_view(1, 1), &store, None);
        shadow.runtime_options.durability = Persisted;
        shadow.runtime_options.consumer_offset_durability = Persisted;
        shadow
    };
    let manifest = run_of(None, 0, 1);
    let floor = manifest.floor.unwrap();
    let mut before = backup();
    let offsets = commit_offsets_before_peer_sync(&mut before, &store, &config, &manifest).await;
    let checkpoint = before.consensus().commit_min();
    let path = before.retry_checkpoint_path(checkpoint).unwrap();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    before.persist_retry_checkpoint(checkpoint).await.unwrap();
    let past_end = before
        .persisted_offset_path(ConsumerKind::ConsumerGroup, AHEAD_GROUP_ID)
        .unwrap();
    persist_offset(&past_end, floor + 1, true).await.unwrap();
    assert!(store.writes.borrow().is_empty());
    drop(before);

    let mut shadow = backup();
    let namespace = shadow.namespace();
    let storage = ReadOnlyStorage::new(Path::new(&directory)).unwrap();
    let mut machines = builtin_state_machines().unwrap();
    assert_eq!(machines.peer_manifest_end(), None);
    inspect_retry_checkpoint(
        &storage,
        path.parent().unwrap(),
        namespace.inner(),
        shadow.created_revision(),
        checkpoint,
        None,
        &mut machines,
    )
    .await
    .unwrap();
    let frontier = machines.peer_manifest_end().unwrap();
    assert_eq!(frontier, floor + 1);
    let inspected = inspect_offsets(&storage, &config, namespace, |_| false)
        .await
        .unwrap();
    let clamps: Vec<_> = inspected
        .positions
        .iter()
        .filter(|position| position.offset >= frontier)
        .map(|position| (position.kind, position.id))
        .collect();
    assert_eq!(clamps, [(ConsumerKind::ConsumerGroup, AHEAD_GROUP_ID)]);

    shadow.set_partition_dir(directory);
    shadow.restore_retry_checkpoint(checkpoint).await.unwrap();
    assert_eq!(shadow.committed_peer_manifest(), Some(&manifest));
    crate::configure_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut shadow,
        &config,
        namespace,
    )
    .await
    .unwrap();
    for (kind, offset) in offsets {
        let retained = shadow.retained_consumer_offsets(kind);
        assert!(
            retained.contains(&(CONSUMER_ID, offset)),
            "{kind}: {retained:?}"
        );
        let path = shadow.persisted_offset_path(kind, CONSUMER_ID).unwrap();
        assert_eq!(persisted_offset(&path), Some(offset), "{kind}");
    }
    assert_eq!(persisted_offset(&past_end), Some(frontier - 1));
    shadow
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    assert_eq!(shadow.offset_frontier(), 0);
    assert_eq!(shadow.mint_frontier(), 0);
    assert_eq!(shadow.poll_visibility().1.offset, None);
    assert_eq!(shadow.peer_log().unwrap().applied(), None);

    store.fail_writes.set(false);
    settle_partition_io(&mut shadow, &config).await;
    assert_eq!(last_recorded_frontier(&store), floor + 1);
    assert_eq!(shadow.poll_visibility().1.offset, Some(floor));
}

#[compio::test]
async fn given_a_crash_after_the_peer_floor_write_when_replaying_should_withhold_the_partial_prefix()
 {
    let config = repair_config();
    let store = Rc::new(RecordingSuperblock::default());
    let fetched = run_of(None, 0, 3);
    let frontier = fetched.floor.unwrap() + 1;
    let mut before = shadow_with_store(solo_recording_partition(), &store, None);
    before.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    commit(&mut before, 1, &deltas(None, &fetched).unwrap()[0]);
    let crate::PartitionIoStep::Ready(plan) = before.resume_io(&config).await else {
        panic!("the peer floor must be written before publication");
    };
    let captured = before.capture_io(plan, &config).unwrap().unwrap();
    drop(captured.job.execute().await);
    drop(before);
    let recovered = consensus::VsrState::try_from(store.writes.borrow()[0].as_slice()).unwrap();
    // Boot from a receipt preceding the first peer manifest. Its local append
    // cursor stays empty even though the superblock already records a peer floor.
    let mut unseeded = shadow_with_store(solo_recording_partition(), &store, None);
    unseeded.set_superblock(Rc::clone(&store), Some(&recovered));
    unseeded
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    assert_eq!(unseeded.mint_frontier(), 0);
    let reported = crate::Partition::offsets(&*unseeded);
    assert_eq!(reported.commit_offset, frontier - 1);
    assert_eq!(reported.write_offset, frontier - 1);
    let args = PollingArgs::new(PollingStrategy::first(), 1, false);
    let pending = unseeded.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    assert!(matches!(
        unseeded.complete_poll(pending.execute_resident()),
        Err(IggyError::TransientNotAccepted)
    ));
    drop(unseeded);

    let mut shadow = shadow_with_store(solo_recording_partition(), &store, Some(&recovered));
    assert_eq!(shadow.offset_frontier(), frontier);
    assert_eq!(
        shadow.follow_peer_log(ORIGIN_ROOT, PREFIX),
        Err(PeerLogError::HoldsMessages)
    );

    shadow
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    assert_eq!(shadow.offset_frontier(), frontier);
    assert_eq!(shadow.mint_frontier(), frontier);
    let first = run_of(None, 0, 1);
    commit(&mut shadow, 1, &deltas(None, &first).unwrap()[0]);
    assert_eq!(shadow.committed_peer_manifest(), Some(&first));
    assert_eq!(shadow.log.segments().len(), 1);
    assert_eq!(shadow.offset_frontier(), frontier);
    assert_eq!(shadow.poll_visibility().1.offset, None);
    let args = PollingArgs::new(PollingStrategy::first(), 1, false);
    let plan = shadow.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    assert_eq!(plan.commit_offset, frontier - 1);
    assert!(matches!(
        shadow.complete_poll(plan.execute_resident()),
        Err(IggyError::TransientNotAccepted)
    ));

    let held = shadow.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    commit(&mut shadow, 2, &deltas(Some(&first), &fetched).unwrap()[0]);
    assert!(matches!(
        shadow.complete_poll(held.execute_resident()),
        Err(IggyError::TransientNotAccepted)
    ));
    assert_eq!(shadow.committed_peer_manifest(), Some(&fetched));
    assert_eq!(shadow.log.segments().len(), fetched.segments.len() + 1);
    assert_eq!(shadow.poll_visibility().1.offset, fetched.floor);
    assert_eq!(store.attempts.get(), 1);
}

#[compio::test]
async fn given_a_fetched_manifest_when_asking_for_its_commands_should_skip_a_same_one_and_refuse_an_older_one()
 {
    let (_directory, mut partition) = follower(Rc::new(MemoryStore::new()));
    partition.register_builtin_state_machines().unwrap();
    let fetched = run_of(None, 0, 3);
    let requests = partition.peer_manifest_requests(&fetched, 1).unwrap();
    assert_eq!(requests.len(), 1);
    for (op, delta) in deltas(None, &fetched).unwrap().iter().enumerate() {
        commit(&mut partition, op as u64 + 1, delta);
    }

    let republished = PartitionManifest {
        published_at: fetched.published_at + 10,
        ..fetched
    };
    assert!(
        partition
            .peer_manifest_requests(&republished, 2)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        partition.peer_manifest_requests(&run_of(None, 0, 2), 2),
        Err(PeerManifestCommitError::Refused(
            PeerManifestRefusal::GoesBack { .. }
        ))
    ));
}

#[test]
fn given_the_machine_when_registered_should_own_the_follow_command() {
    let machine = PeerManifests::default();
    assert_eq!(machine.id(), PEER_MANIFEST_MACHINE);
    assert_eq!(machine.command_kinds(), [FOLLOW_PEER_MANIFEST]);
}

/// A follower that committed `fetched`.
fn committed_follower(
    fetched: &PartitionManifest,
) -> (tempfile::TempDir, Box<IggyPartition<IggyMessageBus>>) {
    let (directory, mut partition) = follower(Rc::new(MemoryStore::new()));
    partition.register_builtin_state_machines().unwrap();
    for (op, delta) in deltas(None, fetched).unwrap().iter().enumerate() {
        commit(&mut partition, op as u64 + 1, delta);
    }
    (directory, partition)
}

/// Commit what `trimmed` changes, as the primary proposes it.
fn commit_trim(
    partition: &mut IggyPartition<IggyMessageBus>,
    op: u64,
    trimmed: &PartitionManifest,
) {
    let steps = deltas(partition.committed_peer_manifest(), trimmed).unwrap();
    assert_eq!(steps.len(), 1, "a trim is one command");
    assert!(steps[0].segments.is_empty(), "a trim lists no segment");
    assert_eq!(
        partition.peer_manifest_requests(trimmed, 1).unwrap().len(),
        1
    );
    commit(partition, op, &steps[0]);
}

fn expiry_of(micros: u64) -> IggyExpiry {
    IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_micros(micros)))
}

#[compio::test]
async fn given_expired_segments_of_a_retired_origin_when_retained_should_commit_a_trim_of_them() {
    let fetched = run_of(None, 0, 4);
    let (_directory, mut partition) = committed_follower(&fetched);
    let remote = |start, end| (start, end, SegmentLocation::Remote);
    // The newest message of the second segment is a second old.
    let now = IggyTimestamp::from(1_000_000 + 1_019);

    let trimmed = partition
        .retired_peer_retention(now, expiry_of(1_000_000), None)
        .unwrap();

    assert_eq!(trimmed.trim_point, Some(19));
    assert_eq!(trimmed.floor, fetched.floor);
    assert_eq!(trimmed.segments, fetched.segments[2..]);
    commit_trim(&mut partition, 10, &trimmed);
    assert_eq!(partition.committed_peer_manifest(), Some(&trimmed));
    let (segments, _, _) = log_shape(&partition);
    assert_eq!(segments[..2], [remote(20, 29), remote(30, 39)]);
    assert_eq!(
        partition.retired_peer_retention(now, expiry_of(1_000_000), None),
        None,
        "nothing more expired"
    );
}

/// A poll reserves what its count is expected to read, so a follower has to
/// know its mean message size at every point of its life.
#[compio::test]
async fn given_a_follower_when_it_applies_trims_and_restarts_should_expect_the_listed_bytes_of_a_count()
 {
    // Each message of a listed segment holds 100 bytes.
    const COUNT: u32 = 7;
    const EXPECTED: Option<u32> = Some(700);
    let fetched = run_of(None, 0, 4);
    let (_directory, unfed) = follower(Rc::new(MemoryStore::new()));
    assert_eq!(unfed.expected_poll_bytes(COUNT), None);

    let (_directory, mut partition) = committed_follower(&fetched);
    assert_eq!(partition.expected_poll_bytes(COUNT), EXPECTED);

    let trimmed = partition
        .retired_peer_retention(
            IggyTimestamp::from(2_000),
            IggyExpiry::NeverExpire,
            Some(1_500),
        )
        .unwrap();
    commit_trim(&mut partition, 10, &trimmed);
    assert_eq!(partition.expected_poll_bytes(COUNT), EXPECTED);

    let snapshot = partition.machines_snapshot_at(10).unwrap().unwrap();
    let (_restarted_directory, mut restarted) = unattached();
    restarted.register_builtin_state_machines().unwrap();
    restarted.restore_machines(Some(&snapshot), 10).unwrap();
    restarted
        .follow_peer_log(super::peer_log::ORIGIN_ROOT, PREFIX)
        .unwrap();
    assert_eq!(restarted.expected_poll_bytes(COUNT), EXPECTED);
    assert_eq!(
        restarted.stats.messages_count_inconsistent(),
        partition.stats.messages_count_inconsistent()
    );
}

#[compio::test]
async fn given_every_segment_expired_when_retained_should_keep_the_last() {
    let fetched = run_of(None, 0, 3);
    let (_directory, partition) = committed_follower(&fetched);

    let trimmed = partition
        .retired_peer_retention(IggyTimestamp::from(u64::MAX / 2), expiry_of(1), None)
        .unwrap();

    assert_eq!(trimmed.trim_point, Some(19));
    assert_eq!(trimmed.segments, fetched.segments[2..]);
}

#[compio::test]
async fn given_more_bytes_than_the_budget_when_retained_should_trim_the_oldest_segments() {
    let fetched = run_of(None, 0, 4);
    let (_directory, partition) = committed_follower(&fetched);

    // Each segment holds 1000 bytes, and three come before the last one.
    let trimmed = partition
        .retired_peer_retention(
            IggyTimestamp::from(2_000),
            IggyExpiry::NeverExpire,
            Some(1_500),
        )
        .unwrap();

    assert_eq!(trimmed.trim_point, Some(19));
    assert_eq!(
        partition.retired_peer_retention(IggyTimestamp::from(2_000), IggyExpiry::NeverExpire, None),
        None,
        "a topic without retention keeps every segment"
    );
}

#[compio::test]
async fn given_a_partition_that_follows_nothing_when_retained_should_trim_nothing() {
    let (_directory, mut partition) = unattached();
    partition.register_builtin_state_machines().unwrap();

    assert_eq!(
        partition.retired_peer_retention(IggyTimestamp::from(u64::MAX / 2), expiry_of(1), None),
        None
    );
}

#[compio::test]
async fn given_segments_past_any_retention_when_asking_what_a_copy_holds_should_keep_every_segment_the_shadow_lists()
 {
    let fetched = run_of(None, 0, 4);
    let (_directory, partition) = committed_follower(&fetched);
    let mut read = fetched.clone();
    read.segments.remove(0);
    read.trim_point = Some(fetched.segments[0].end_offset);

    assert_eq!(
        partition.peer_copy_wanted(None),
        Some(&fetched),
        "only a trim of the peer drops a segment from the copy"
    );
    assert_eq!(partition.peer_copy_wanted(Some(&read)), Some(&read));
    assert_eq!(
        partition.committed_peer_manifest(),
        Some(&fetched),
        "nothing commits"
    );
}

#[compio::test]
async fn given_a_partition_that_follows_nothing_when_asking_what_a_copy_holds_should_answer_nothing()
 {
    let (_directory, mut partition) = unattached();
    partition.register_builtin_state_machines().unwrap();

    assert_eq!(partition.peer_copy_wanted(None), None);
}
