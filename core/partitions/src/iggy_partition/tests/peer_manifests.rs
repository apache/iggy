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
use super::peer_log::{
    ORIGIN_ROOT, follower, listed, log_shape, manifest_of, unattached, unattached_with_superblock,
};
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
use iggy_binary_protocol::RoutedRequestHeader;
use iggy_common::{IggyDuration, IggyExpiry, IggyTimestamp, PollingStrategy};
use iggy_object_store::{MemoryStore, ObjectPrefix, PartitionManifest};
use journal::read_only_storage::ReadOnlyStorage;
use server_common::Message;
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
            segments: fetched.segments.clone(),
            writer_cluster_uid: 0,
            rewinds: false,
        },
        PeerManifestDelta {
            prefix: PREFIX,
            published_at: 0,
            floor: None,
            trim_point: None,
            segments_keyed_by_both_offsets: false,
            kept: 0,
            segments: Vec::new(),
            writer_cluster_uid: 0,
            rewinds: false,
        },
        PeerManifestDelta {
            prefix: PREFIX,
            published_at: 78,
            floor: fetched.floor,
            trim_point: fetched.trim_point,
            segments_keyed_by_both_offsets: true,
            kept: 1,
            segments: fetched.segments,
            writer_cluster_uid: SUCCESSOR_WRITER,
            rewinds: false,
        },
        PeerManifestDelta {
            prefix: PREFIX,
            published_at: 79,
            floor: Some(4),
            trim_point: Some(4),
            segments_keyed_by_both_offsets: true,
            kept: 0,
            segments: Vec::new(),
            writer_cluster_uid: SUCCESSOR_WRITER,
            rewinds: true,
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
        (37, b"IGGYMAN2".as_slice())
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
        shadow.check_transferred_peer_log(&wire, 2, false, false)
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

const RETIRED_WRITER: u128 = 0x0a0a;
const SUCCESSOR_WRITER: u128 = 0x0b0b;

/// Where the successor took the retired writer's segments up to as they
/// were: one past offset 19, the published end of its recovery record.
const PUBLISHED_END: u64 = 20;

fn written_by(cluster_uid: u128, mut manifest: PartitionManifest) -> PartitionManifest {
    manifest.writer.cluster_uid = cluster_uid;
    manifest
}

/// The retired writer's manifest that a shadow committed: the segments the
/// successor took up to offset 19, and one up to 29 that the writer stored
/// after the successor planned the partition with cutover 25.
fn retired_past_the_cutover() -> PartitionManifest {
    written_by(
        RETIRED_WRITER,
        manifest_of(None, &[(0, 9), (10, 19), (20, 29)]),
    )
}

/// The successor's manifest: the segments it took, then its own from 20 on,
/// which hold other messages from the cutover on.
fn successor_manifest() -> PartitionManifest {
    written_by(
        SUCCESSOR_WRITER,
        manifest_of(None, &[(0, 9), (10, 19), (20, 24), (25, 34)]),
    )
}

/// Commit every request of `requests` on `partition`, as each replica
/// applies them in op order, from `op` on.
fn commit_requests<SB: SuperblockStore>(
    partition: &mut IggyPartition<IggyMessageBus, SB>,
    op: u64,
    requests: &[Message<RoutedRequestHeader>],
) {
    for (op, request) in (op..).zip(requests) {
        let command =
            MachineCommand::decode(&request.as_slice()[size_of::<RoutedRequestHeader>()..])
                .unwrap();
        let applied = partition.state_machines.apply(op, command).unwrap();
        if applied == Applied::Changed {
            partition.follow_committed_peer_manifest();
        }
    }
}

/// A shadow follows the retired cluster, which still runs after its
/// successor planned the partition. The retired cluster stores a manifest
/// that lists offsets past the cutover, the shadow commits it, and then the
/// successor's manifest lists other messages there. The shadow drops the
/// retired writer's segments from the published end on, and serves the
/// successor's log.
#[compio::test]
async fn given_a_shadow_that_committed_a_retired_writer_past_the_cutover_when_the_successor_manifest_arrives_should_serve_the_successor_log()
 {
    let (_directory, mut partition) = committed_follower(&retired_past_the_cutover());
    let successor = successor_manifest();
    assert!(
        matches!(
            partition.peer_manifest_requests(&successor, 1),
            Err(PeerManifestCommitError::Refused(
                PeerManifestRefusal::Diverged {
                    start_offset: 20,
                    ..
                }
            ))
        ),
        "the log of the retired writer contradicts the successor's"
    );

    let rewind = partition
        .peer_rewind_requests(&successor, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    assert_eq!((rewind.dropped, rewind.refused), (1, None));
    assert_eq!(rewind.requests.len(), 2, "the rewind, then one delta");
    commit_requests(&mut partition, 10, &rewind.requests);

    assert_eq!(partition.committed_peer_manifest(), Some(&successor));
    let remote = |start, end| (start, end, SegmentLocation::Remote);
    let tail = |start| (start, start, SegmentLocation::Local);
    assert_eq!(
        log_shape(&partition),
        (
            vec![
                remote(0, 9),
                remote(10, 19),
                remote(20, 24),
                remote(25, 34),
                tail(35)
            ],
            34,
            true
        )
    );
    assert_eq!(
        partition.stats.messages_count_inconsistent(),
        35,
        "the dropped segment's messages leave the count"
    );
}

/// A shadow with a superblock records the rewound frontier before its peer
/// log drops the retired tail, and lowers the reservation with it. A
/// restart from that record follows the successor's log without a write,
/// and one that replays the rewind from a checkpoint before it takes the
/// retired log back up to the rewind and then rewinds again.
#[compio::test]
async fn given_a_committed_rewind_when_restarting_should_keep_the_lower_frontier() {
    let config = repair_config();
    let store = Rc::new(RecordingSuperblock::default());
    let mut before = shadow_with_store(solo_recording_partition(), &store, None);
    before.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    let retired = retired_past_the_cutover();
    let steps = deltas(None, &retired).unwrap();
    for (op, delta) in (1..).zip(&steps) {
        commit(&mut before, op, delta);
    }
    settle_partition_io(&mut before, &config).await;
    let retired_op = u64::try_from(steps.len()).unwrap();
    assert_eq!(last_recorded_frontier(&store), 30);
    assert_eq!(before.offset_frontier(), 30);
    let retired_snapshot = before.machines_snapshot_at(retired_op).unwrap();
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = before
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    let rewind_op = retired_op + 1;
    commit_requests(&mut before, rewind_op, &rewind.requests);
    assert_eq!(before.committed_peer_manifest(), Some(&taken));
    assert_eq!(
        before.peer_log().unwrap().applied().unwrap().floor,
        Some(29),
        "the peer log waits for the lower frontier"
    );

    settle_partition_io(&mut before, &config).await;
    assert_eq!(last_recorded_frontier(&store), PUBLISHED_END);
    assert_eq!(last_recorded_reservation(&store), PUBLISHED_END);
    assert_eq!(before.offset_frontier(), PUBLISHED_END);
    assert_eq!(
        before.peer_log().unwrap().applied().unwrap().floor,
        Some(19)
    );
    let rewound_snapshot = before.machines_snapshot_at(rewind_op).unwrap();
    let rewound_shape = log_shape(&before);
    let attempts = store.attempts.get();
    drop(before);

    let recovered =
        consensus::VsrState::try_from(store.writes.borrow()[..].last().unwrap().as_slice())
            .unwrap();
    let mut restarted = shadow_with_store(solo_recording_partition(), &store, Some(&recovered));
    restarted
        .restore_machines(rewound_snapshot.as_ref(), rewind_op)
        .unwrap();
    restarted
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    settle_partition_io(&mut restarted, &config).await;
    assert_eq!(
        store.attempts.get(),
        attempts,
        "the record already holds it"
    );
    assert_eq!(restarted.offset_frontier(), PUBLISHED_END);
    assert_eq!(log_shape(&restarted), rewound_shape);
    drop(restarted);

    let mut replayed = shadow_with_store(solo_recording_partition(), &store, Some(&recovered));
    replayed
        .restore_machines(retired_snapshot.as_ref(), retired_op)
        .unwrap();
    replayed
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    settle_partition_io(&mut replayed, &config).await;
    assert_eq!(
        replayed.peer_log().unwrap().applied().unwrap().floor,
        Some(29)
    );
    commit_requests(&mut replayed, rewind_op, &rewind.requests);
    settle_partition_io(&mut replayed, &config).await;
    assert_eq!(last_recorded_frontier(&store), PUBLISHED_END);
    assert_eq!(replayed.offset_frontier(), PUBLISHED_END);
    assert_eq!(log_shape(&replayed), rewound_shape);
}

/// A crash between the commit of a rewind and the write of its collapse
/// leaves the superblock above the rewound manifest, and a checkpoint at the
/// rewind restores no log to compare the manifest with. The end before the
/// rewind, which the checkpoint carries, tells the restart that the lower
/// manifest is a rewind, so it lowers the frontier and follows the manifest
/// instead of refusing it until the successor passes 30.
#[compio::test]
async fn given_a_crash_before_the_collapse_of_a_rewind_when_restarting_should_follow_the_rewound_manifest()
 {
    let config = repair_config();
    let store = Rc::new(RecordingSuperblock::default());
    let mut before = shadow_with_store(solo_recording_partition(), &store, None);
    before.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    let steps = deltas(None, &retired_past_the_cutover()).unwrap();
    for (op, delta) in (1..).zip(&steps) {
        commit(&mut before, op, delta);
    }
    settle_partition_io(&mut before, &config).await;
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = before
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    let rewind_op = u64::try_from(steps.len()).unwrap() + 1;
    commit_requests(&mut before, rewind_op, &rewind.requests);
    let rewound_snapshot = before.machines_snapshot_at(rewind_op).unwrap();
    let attempts = store.attempts.get();
    drop(before);
    let recovered =
        consensus::VsrState::try_from(store.writes.borrow().last().unwrap().as_slice()).unwrap();
    assert_eq!(recovered.offset_frontier, 30, "the collapse never landed");

    let mut restarted = shadow_with_store(solo_recording_partition(), &store, Some(&recovered));
    restarted
        .restore_machines(rewound_snapshot.as_ref(), rewind_op)
        .unwrap();
    restarted
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    assert_eq!(restarted.peer_log().unwrap().applied(), None);
    settle_partition_io(&mut restarted, &config).await;

    assert_eq!(store.attempts.get(), attempts + 1);
    assert_eq!(last_recorded_frontier(&store), PUBLISHED_END);
    assert_eq!(last_recorded_reservation(&store), PUBLISHED_END);
    assert_eq!(restarted.offset_frontier(), PUBLISHED_END);
    assert_eq!(
        restarted.peer_log().unwrap().applied().unwrap().floor,
        Some(19)
    );
    assert_eq!(restarted.poll_visibility().1.offset, Some(19));
}

/// A checkpoint at a rewind, before a manifest of the successor that the
/// superblock recorded, restarts below the record and above the rewound
/// end, so the restart takes the durable frontier down to the rewound end.
/// The replay of the successor's manifest can commit before that write
/// lands, and the log follows it at once. The frontier then goes back up to
/// the manifest, since a restart must not find the log past the record.
#[compio::test]
async fn given_a_replayed_manifest_past_a_restarted_rewind_when_the_collapse_lands_should_record_the_manifest()
 {
    let config = repair_config();
    let store = Rc::new(RecordingSuperblock::default());
    let mut before = shadow_with_store(solo_recording_partition(), &store, None);
    before.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    let steps = deltas(None, &retired_past_the_cutover()).unwrap();
    for (op, delta) in (1..).zip(&steps) {
        commit(&mut before, op, delta);
    }
    settle_partition_io(&mut before, &config).await;
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = before
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    let rewind_op = u64::try_from(steps.len()).unwrap() + 1;
    commit_requests(&mut before, rewind_op, &rewind.requests);
    settle_partition_io(&mut before, &config).await;
    let rewound_snapshot = before.machines_snapshot_at(rewind_op).unwrap();
    let successor = written_by(
        SUCCESSOR_WRITER,
        manifest_of(None, &[(0, 9), (10, 19), (20, 24)]),
    );
    let next = deltas(before.committed_peer_manifest(), &successor).unwrap();
    assert_eq!(next.len(), 1);
    commit(&mut before, rewind_op + 1, &next[0]);
    settle_partition_io(&mut before, &config).await;
    assert_eq!(last_recorded_frontier(&store), 25);
    drop(before);
    let recovered =
        consensus::VsrState::try_from(store.writes.borrow().last().unwrap().as_slice()).unwrap();

    let mut restarted = shadow_with_store(solo_recording_partition(), &store, Some(&recovered));
    restarted
        .restore_machines(rewound_snapshot.as_ref(), rewind_op)
        .unwrap();
    restarted
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    commit(&mut restarted, rewind_op + 1, &next[0]);
    assert_eq!(
        restarted.peer_log().unwrap().applied().unwrap().floor,
        Some(24)
    );
    settle_partition_io(&mut restarted, &config).await;

    assert_eq!(last_recorded_frontier(&store), 25);
    assert_eq!(restarted.offset_frontier(), 25);
    assert_eq!(
        restarted.peer_log().unwrap().applied().unwrap().floor,
        Some(24)
    );
}

/// A replay that commits a manifest below the recorded frontier without a
/// rewind before it, as a checkpoint before several committed manifests
/// replays them, keeps the frontier and waits for the manifest that reaches
/// it, see `given_a_crash_after_the_peer_floor_write_when_replaying_should_withhold_the_partial_prefix`.
#[compio::test]
async fn given_a_lower_manifest_without_a_rewind_when_restarting_should_keep_the_recorded_frontier()
{
    let config = repair_config();
    let store = Rc::new(RecordingSuperblock::default());
    let mut before = shadow_with_store(solo_recording_partition(), &store, None);
    before.follow_peer_log(ORIGIN_ROOT, PREFIX).unwrap();
    let first = run_of(None, 0, 1);
    commit(&mut before, 1, &deltas(None, &first).unwrap()[0]);
    let first_snapshot = before.machines_snapshot_at(1).unwrap();
    commit(
        &mut before,
        2,
        &deltas(Some(&first), &run_of(None, 0, 3)).unwrap()[0],
    );
    settle_partition_io(&mut before, &config).await;
    drop(before);
    let recovered =
        consensus::VsrState::try_from(store.writes.borrow().last().unwrap().as_slice()).unwrap();
    assert_eq!(recovered.offset_frontier, 30);
    let attempts = store.attempts.get();

    let mut restarted = shadow_with_store(solo_recording_partition(), &store, Some(&recovered));
    restarted
        .restore_machines(first_snapshot.as_ref(), 1)
        .unwrap();
    restarted
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    settle_partition_io(&mut restarted, &config).await;

    assert_eq!(store.attempts.get(), attempts);
    assert_eq!(restarted.offset_frontier(), 30);
    assert_eq!(restarted.peer_log().unwrap().applied(), None);
}

/// The successor has stored nothing past the segments it took yet, so its
/// manifest is older than the retired writer's. The rewind still drops the
/// offsets past the cutover, and the successor's next manifest goes on from
/// there.
#[compio::test]
async fn given_a_successor_manifest_of_only_the_taken_segments_when_rewinding_should_drop_the_retired_tail()
 {
    let (_directory, mut partition) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));

    let rewind = partition
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        rewind.requests.len(),
        1,
        "the rewound log lists what the successor's manifest does"
    );
    commit_requests(&mut partition, 10, &rewind.requests);

    let (segments, offset, _) = log_shape(&partition);
    assert_eq!(segments.len(), 3, "two segments and the tail at 20");
    assert_eq!(offset, 19);
    assert_eq!(
        partition
            .committed_peer_manifest()
            .map(|committed| committed.writer.cluster_uid),
        Some(SUCCESSOR_WRITER)
    );
    let requests = partition
        .peer_manifest_requests(&successor_manifest(), 2)
        .unwrap();
    commit_requests(&mut partition, 11, &requests);
    assert_eq!(
        partition.committed_peer_manifest(),
        Some(&successor_manifest())
    );
}

/// A log whose every segment ends below the published end holds nothing
/// that the successor lacks, so there is no rewind.
#[compio::test]
async fn given_a_retired_log_below_the_published_end_when_rewinding_should_ask_for_nothing() {
    let retired = written_by(RETIRED_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let (_directory, partition) = committed_follower(&retired);

    assert!(
        partition
            .peer_rewind_requests(&successor_manifest(), PUBLISHED_END, 1)
            .unwrap()
            .is_none()
    );
}

/// A successor's manifest that names no writer, or the writer of the
/// committed log, gets no rewind: the machine refuses a rewind of either.
#[compio::test]
async fn given_a_manifest_of_no_writer_or_the_committed_writer_when_rewinding_should_ask_for_nothing()
 {
    let (_directory, partition) = committed_follower(&retired_past_the_cutover());
    let lists = successor_manifest();

    for writer in [0, RETIRED_WRITER] {
        assert!(
            partition
                .peer_rewind_requests(&written_by(writer, lists.clone()), PUBLISHED_END, 1)
                .unwrap()
                .is_none(),
            "writer {writer:#x}"
        );
    }
}

/// The retired writer merged two segments below the published end after the
/// successor read the store, and stored a segment past it. The successor
/// lists the two segments unmerged, so the rewind drops the merged one too,
/// and the shadow then follows the successor.
#[compio::test]
async fn given_a_retired_writer_that_merged_below_the_published_end_when_rewinding_should_keep_only_what_the_successor_lists()
 {
    let keyed = |mut manifest: PartitionManifest| {
        manifest.segments_keyed_by_both_offsets = true;
        manifest
    };
    let retired = written_by(
        RETIRED_WRITER,
        keyed(manifest_of(None, &[(0, 19), (20, 29)])),
    );
    let successor = written_by(
        SUCCESSOR_WRITER,
        keyed(manifest_of(None, &[(0, 9), (10, 19), (20, 24), (25, 34)])),
    );
    let (_directory, mut partition) = committed_follower(&retired);

    let rewind = partition
        .peer_rewind_requests(&successor, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    assert_eq!((rewind.dropped, rewind.refused), (2, None));
    assert_eq!(rewind.requests.len(), 2, "the rewind, then one delta");
    commit_requests(&mut partition, 10, &rewind.requests);

    assert_eq!(partition.committed_peer_manifest(), Some(&successor));
    let remote = |start, end| (start, end, SegmentLocation::Remote);
    assert_eq!(
        log_shape(&partition),
        (
            vec![
                remote(0, 9),
                remote(10, 19),
                remote(20, 24),
                remote(25, 34),
                (35, 35, SegmentLocation::Local)
            ],
            34,
            true
        )
    );
}

/// The retired writer trimmed its first segment after the successor read
/// the store, the shadow committed that trim, and the successor still lists
/// the segment. The trim point never goes down, so the shadow commits the
/// successor's manifests without that segment until the successor trims as
/// far, and from then on commits them as they are.
#[compio::test]
async fn given_a_retired_writer_that_trimmed_further_than_the_successor_when_rewinding_should_keep_the_trim_point_until_the_successor_passes_it()
 {
    let retired = written_by(RETIRED_WRITER, manifest_of(Some(9), &[(10, 19), (20, 29)]));
    let (_directory, mut partition) = committed_follower(&retired);
    let successor = successor_manifest();
    let trim_point = |partition: &IggyPartition<IggyMessageBus>| {
        partition
            .committed_peer_manifest()
            .and_then(|committed| committed.trim_point)
    };
    let remote = |start, end| (start, end, SegmentLocation::Remote);

    let rewind = partition
        .peer_rewind_requests(&successor, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        (rewind.dropped, rewind.refused),
        (1, None),
        "the successor's manifest does not go back once trimmed as the shadow is"
    );
    assert_eq!(rewind.requests.len(), 2, "the rewind, then one delta");
    commit_requests(&mut partition, 10, &rewind.requests);

    let held = written_by(
        SUCCESSOR_WRITER,
        manifest_of(Some(9), &[(10, 19), (20, 24), (25, 34)]),
    );
    assert_eq!(partition.committed_peer_manifest(), Some(&held));
    assert_eq!(
        partition.peer_manifest_trimmed_as_committed(&successor),
        Some(held)
    );
    let (segments, offset, _) = log_shape(&partition);
    assert_eq!(
        segments[..3],
        [remote(10, 19), remote(20, 24), remote(25, 34)]
    );
    assert_eq!(offset, 34);

    let appended = written_by(
        SUCCESSOR_WRITER,
        manifest_of(None, &[(0, 9), (10, 19), (20, 24), (25, 34), (35, 44)]),
    );
    let requests = partition.peer_manifest_requests(&appended, 3).unwrap();
    assert_eq!(requests.len(), 1);
    commit_requests(&mut partition, 12, &requests);
    assert_eq!(trim_point(&partition), Some(9), "the trim point stays");
    assert_eq!(
        partition
            .committed_peer_manifest()
            .and_then(|committed| committed.floor),
        Some(44)
    );
    assert!(
        partition
            .peer_manifest_requests(&appended, 4)
            .unwrap()
            .is_empty(),
        "the trimmed manifest is the committed one"
    );

    let passed = written_by(
        SUCCESSOR_WRITER,
        manifest_of(Some(19), &[(20, 24), (25, 34), (35, 44)]),
    );
    assert_eq!(partition.peer_manifest_trimmed_as_committed(&passed), None);
    let requests = partition.peer_manifest_requests(&passed, 4).unwrap();
    commit_requests(&mut partition, 13, &requests);
    assert_eq!(partition.committed_peer_manifest(), Some(&passed));
    let (segments, offset, _) = log_shape(&partition);
    assert_eq!(
        segments[..3],
        [remote(20, 24), remote(25, 34), remote(35, 44)]
    );
    assert_eq!(offset, 44);
}

/// A segment that the successor merged across the shadow's trim point
/// would bring trimmed offsets back. The rewind still drops the retired
/// writer's tail, and the shadow follows the successor once it trims that
/// segment.
#[compio::test]
async fn given_a_successor_that_merged_across_the_committed_trim_point_when_rewinding_should_drop_the_retired_tail_and_wait_for_its_trim()
 {
    let retired = written_by(RETIRED_WRITER, manifest_of(Some(9), &[(10, 19), (20, 29)]));
    let (_directory, mut partition) = committed_follower(&retired);
    let merged = written_by(
        SUCCESSOR_WRITER,
        manifest_of(None, &[(0, 19), (20, 24), (25, 34)]),
    );

    let rewind = partition
        .peer_rewind_requests(&merged, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    assert_eq!(rewind.dropped, 1);
    assert_eq!(rewind.requests.len(), 1, "the rewind alone");
    assert!(matches!(
        rewind.refused,
        Some(PeerManifestCommitError::Refused(PeerManifestRefusal::Gap {
            start_offset: 0
        }))
    ));
    commit_requests(&mut partition, 10, &rewind.requests);
    assert_eq!(
        partition.committed_peer_manifest(),
        Some(&written_by(
            SUCCESSOR_WRITER,
            manifest_of(Some(9), &[(10, 19)])
        ))
    );

    let passed = written_by(
        SUCCESSOR_WRITER,
        manifest_of(Some(19), &[(20, 24), (25, 34)]),
    );
    let requests = partition.peer_manifest_requests(&passed, 2).unwrap();
    commit_requests(&mut partition, 11, &requests);
    assert_eq!(partition.committed_peer_manifest(), Some(&passed));
}

/// The retired writer merged two segments that the successor took as they
/// were, and the successor merged its first two segments across the
/// shadow's trim point. The retired writer's merged segment ends past the
/// successor's, so the rewind drops it too: kept, it would refuse the
/// successor's manifests after the successor trims its merged segment.
#[compio::test]
async fn given_a_retired_merge_past_a_successor_merge_across_the_trim_point_when_rewinding_should_drop_it_and_follow_the_successors_trim()
 {
    let keyed = |mut manifest: PartitionManifest| {
        manifest.segments_keyed_by_both_offsets = true;
        manifest
    };
    let retired = written_by(
        RETIRED_WRITER,
        keyed(manifest_of(Some(9), &[(10, 29), (30, 39)])),
    );
    let (_directory, mut partition) = committed_follower(&retired);
    let merged = written_by(
        SUCCESSOR_WRITER,
        keyed(manifest_of(None, &[(0, 19), (20, 29), (30, 34)])),
    );

    let rewind = partition
        .peer_rewind_requests(&merged, 30, 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        rewind.dropped, 2,
        "the merged segment ends past the successor's"
    );
    assert_eq!(rewind.requests.len(), 1, "the rewind alone");
    assert!(matches!(
        rewind.refused,
        Some(PeerManifestCommitError::Refused(PeerManifestRefusal::Gap {
            start_offset: 0
        }))
    ));
    commit_requests(&mut partition, 10, &rewind.requests);
    assert_eq!(
        partition.committed_peer_manifest(),
        Some(&written_by(
            SUCCESSOR_WRITER,
            keyed(manifest_of(Some(9), &[]))
        ))
    );

    let passed = written_by(
        SUCCESSOR_WRITER,
        keyed(manifest_of(Some(19), &[(20, 29), (30, 34)])),
    );
    let requests = partition.peer_manifest_requests(&passed, 2).unwrap();
    commit_requests(&mut partition, 11, &requests);
    assert_eq!(partition.committed_peer_manifest(), Some(&passed));
}

/// A rewind that the primary proposed twice commits once: the second finds
/// the log of the writer it hands the log to, and keeps the successor's
/// segments. A rewind that lists or changes segments is no rewind.
#[test]
fn given_rewinds_the_machine_refuses_when_applied_should_keep_the_successor_log() {
    let mut machine = PeerManifests::default();
    commit_all(&mut machine, &retired_past_the_cutover());
    let rewind = PeerManifestDelta {
        prefix: PREFIX,
        published_at: 1,
        floor: Some(19),
        trim_point: None,
        segments_keyed_by_both_offsets: false,
        kept: 2,
        segments: Vec::new(),
        writer_cluster_uid: SUCCESSOR_WRITER,
        rewinds: true,
    };
    let of_the_same_writer = PeerManifestDelta {
        writer_cluster_uid: RETIRED_WRITER,
        ..rewind.clone()
    };
    let of_no_writer = PeerManifestDelta {
        writer_cluster_uid: 0,
        ..rewind.clone()
    };
    let off_its_floor = PeerManifestDelta {
        floor: Some(29),
        ..rewind.clone()
    };
    let keeping_all = PeerManifestDelta {
        floor: Some(29),
        kept: 3,
        ..rewind.clone()
    };
    for (op, delta) in [of_the_same_writer, of_no_writer, off_its_floor, keeping_all]
        .iter()
        .enumerate()
    {
        assert_eq!(
            apply(&mut machine, op as u64 + 10, delta),
            Applied::Refused,
            "{delta:?}"
        );
    }
    assert_eq!(machine.applied(), Some(&retired_past_the_cutover()));

    assert_eq!(apply(&mut machine, 20, &rewind), Applied::Changed);
    commit_all(&mut machine, &successor_manifest());
    assert_eq!(apply(&mut machine, 30, &rewind), Applied::Refused);
    assert_eq!(machine.applied(), Some(&successor_manifest()));
    assert_eq!(
        PeerManifestDelta::decode(
            &PeerManifestDelta {
                segments: vec![listed(20, 24)],
                ..rewind
            }
            .encode()
        ),
        None,
        "a rewind lists no segment"
    );
}

/// A rewind keeps the end that the committed log reached before it, which
/// the snapshot carries ahead of the manifest until a manifest reaches that
/// end again. A snapshot without it is the manifest alone, as before.
#[test]
fn given_a_committed_rewind_when_snapshotted_should_keep_the_end_before_it() {
    let mut machine = PeerManifests::default();
    commit_all(&mut machine, &retired_past_the_cutover());
    let rewind = PeerManifestDelta {
        prefix: PREFIX,
        published_at: 1,
        floor: Some(19),
        trim_point: None,
        segments_keyed_by_both_offsets: false,
        kept: 2,
        segments: Vec::new(),
        writer_cluster_uid: SUCCESSOR_WRITER,
        rewinds: true,
    };
    assert_eq!(machine.rewound_end(), None);
    assert_eq!(apply(&mut machine, 10, &rewind), Applied::Changed);
    assert_eq!(machine.rewound_end(), Some(30));
    let mut snapshot = Vec::new();
    machine.snapshot_into(&mut snapshot);
    assert_eq!(snapshot.len(), machine.snapshot_size());
    assert_eq!(
        (
            iggy_binary_protocol::REPLICA_WIRE_REVISION,
            &snapshot[..8],
            &snapshot[8..16],
            &snapshot[16..24],
        ),
        (
            37,
            b"IGGYPMR1".as_slice(),
            30_u64.to_le_bytes().as_slice(),
            b"IGGYMAN2".as_slice()
        )
    );

    let mut restored = PeerManifests::default();
    restored.restore(&snapshot).unwrap();
    assert_eq!(restored.applied(), machine.applied());
    assert_eq!(restored.rewound_end(), Some(30));
    assert!(restored.restore(&snapshot[..12]).is_err());
    let mut not_above = snapshot.clone();
    not_above[8..16].copy_from_slice(&20_u64.to_le_bytes());
    assert!(PeerManifests::default().restore(&not_above).is_err());

    let successor = written_by(
        SUCCESSOR_WRITER,
        manifest_of(None, &[(0, 9), (10, 19), (20, 24)]),
    );
    let short = &deltas(machine.applied(), &successor).unwrap()[0];
    assert_eq!(apply(&mut machine, 11, short), Applied::Changed);
    assert_eq!(machine.rewound_end(), Some(30), "25 is still below 30");
    let past = &deltas(machine.applied(), &successor_manifest()).unwrap()[0];
    assert_eq!(apply(&mut machine, 12, past), Applied::Changed);
    assert_eq!(machine.rewound_end(), None, "35 reaches past 30");
    let mut plain = Vec::new();
    machine.snapshot_into(&mut plain);
    assert_eq!(plain, machine.applied().unwrap().encode());
    restored.restore(&plain).unwrap();
    assert_eq!(restored.rewound_end(), None);
    restored.reset();
    assert_eq!((restored.applied(), restored.rewound_end()), (None, None));
}

/// The bytes, messages and segments that `partition` counts.
fn counts(partition: &IggyPartition<IggyMessageBus>) -> (u64, u64, u32) {
    (
        partition.stats.size_bytes_inconsistent(),
        partition.stats.messages_count_inconsistent(),
        partition.stats.segments_count_inconsistent(),
    )
}

/// What a state transfer from `source` at `commit_op` carries, without
/// consumer offsets.
fn transfer_of(
    source: &IggyPartition<IggyMessageBus>,
    commit_op: u64,
) -> crate::state_transfer::ConsumerOffsetsWire {
    crate::state_transfer::ConsumerOffsetsWire {
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        next_offset: source.offset_frontier(),
        machines: source.machines_snapshot_at(commit_op).unwrap(),
        ..Default::default()
    }
}

/// Install `transfer` at `commit_op` on `receiver`, whose offset files go
/// under `directory`.
async fn install<SB: SuperblockStore>(
    receiver: &mut IggyPartition<IggyMessageBus, SB>,
    directory: &tempfile::TempDir,
    commit_op: u64,
    transfer: &crate::state_transfer::ConsumerOffsetsWire,
) -> Result<
    crate::state_transfer::PartitionInstallOutcome,
    crate::state_transfer::PartitionInstallError,
> {
    for (kind, name) in [
        (ConsumerKind::Consumer, "consumers"),
        (ConsumerKind::ConsumerGroup, "groups"),
        (ConsumerKind::ExternalGroup, "external_groups"),
    ] {
        receiver.consumer_offset_dirs[kind.index()] =
            Some(directory.path().join(name).to_string_lossy().into_owned());
    }
    receiver
        .install_state_transfer(&repair_config(), commit_op, Vec::new(), &transfer.encode())
        .await
}

/// A state transfer install keeps the segments of the log and follows the
/// installed manifest from them, so a replica that installs a manifest past
/// the one its log follows lists every segment of it.
#[compio::test]
async fn given_an_installed_manifest_past_the_followed_one_when_installed_should_list_every_segment()
 {
    let older = manifest_of(None, &[(0, 9), (10, 19)]);
    let (directory, mut lagging) = committed_follower(&older);
    let (_source_directory, mut source) = committed_follower(&older);
    let newer = manifest_of(None, &[(0, 9), (10, 19), (20, 29)]);
    let requests = source.peer_manifest_requests(&newer, 1).unwrap();
    commit_requests(&mut source, 10, &requests);

    install(&mut lagging, &directory, 10, &transfer_of(&source, 10))
        .await
        .unwrap();

    assert_eq!(lagging.committed_peer_manifest(), Some(&newer));
    assert_eq!(log_shape(&lagging), log_shape(&source));
    assert_eq!(counts(&lagging), counts(&source));
}

/// A state transfer can carry the successor's manifest past a rewind that a
/// replica never applied. The kept log contradicts it, so the follow after
/// the swap rebases the log onto it and lists every segment it holds.
#[compio::test]
async fn given_a_transferred_manifest_past_a_rewind_when_installed_should_list_every_segment() {
    let (directory, mut lagging) = committed_follower(&retired_past_the_cutover());
    let (_source_directory, mut source) = committed_follower(&retired_past_the_cutover());
    let successor = successor_manifest();
    let rewind = source
        .peer_rewind_requests(&successor, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut source, 10, &rewind.requests);

    install(&mut lagging, &directory, 11, &transfer_of(&source, 11))
        .await
        .unwrap();

    assert_eq!(lagging.committed_peer_manifest(), Some(&successor));
    assert_eq!(log_shape(&lagging), log_shape(&source));
    assert_eq!(counts(&lagging), counts(&source));
}

/// The shadow committed a rewind to a successor that holds nothing past
/// the segments it took yet, so its frontier went down from 30 to 20. A
/// replica that missed the rewind installs the transfer that shows it,
/// rather than refusing every transfer until the successor's log passes 29.
#[compio::test]
async fn given_a_replica_that_missed_a_rewind_when_the_transfer_shows_it_should_install_the_lower_frontier()
 {
    let (directory, mut lagging) = committed_follower(&retired_past_the_cutover());
    let (_source_directory, mut source) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = source
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut source, 10, &rewind.requests);
    assert_eq!(
        (lagging.offset_frontier(), source.offset_frontier()),
        (30, 20)
    );

    install(&mut lagging, &directory, 10, &transfer_of(&source, 10))
        .await
        .unwrap();

    assert_eq!(
        lagging.committed_peer_manifest(),
        source.committed_peer_manifest()
    );
    assert_eq!(log_shape(&lagging), log_shape(&source));
    assert_eq!(counts(&lagging), counts(&source));
    assert_eq!(lagging.offset_frontier(), 20);
}

/// A replica with a superblock that missed a rewind records the frontier
/// and reservation of the install in the last superblock write of the
/// install, which the earlier writes of an install never lower. A restart
/// from that record follows the installed manifest without another write.
#[compio::test]
async fn given_a_superblock_that_missed_a_rewind_when_installing_should_record_the_lower_frontier()
{
    let store = Rc::new(RecordingSuperblock::default());
    let (directory, mut lagging) = unattached_with_superblock(&store, &recorded_state(30, 30));
    lagging
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    for (op, delta) in (1..).zip(&deltas(None, &retired_past_the_cutover()).unwrap()) {
        commit(&mut lagging, op, delta);
    }
    assert_eq!((lagging.offset_frontier(), store.attempts.get()), (30, 0));
    let (_source_directory, mut source) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = source
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut source, 10, &rewind.requests);

    install(&mut lagging, &directory, 10, &transfer_of(&source, 10))
        .await
        .unwrap();

    assert_eq!(last_recorded_frontier(&store), PUBLISHED_END);
    assert_eq!(last_recorded_reservation(&store), PUBLISHED_END);
    assert_eq!(lagging.offset_frontier(), PUBLISHED_END);
    assert_eq!(log_shape(&lagging), log_shape(&source));
    let installed = lagging.machines_snapshot_at(10).unwrap();
    let attempts = store.attempts.get();
    drop(lagging);

    let recovered =
        consensus::VsrState::try_from(store.writes.borrow().last().unwrap().as_slice()).unwrap();
    let (_restarted_directory, mut restarted) = unattached_with_superblock(&store, &recovered);
    restarted.restore_machines(installed.as_ref(), 10).unwrap();
    restarted
        .recover_peer_log(ORIGIN_ROOT.to_owned(), PREFIX)
        .unwrap();
    assert_eq!(store.attempts.get(), attempts);
    assert_eq!(restarted.offset_frontier(), PUBLISHED_END);
    assert_eq!(log_shape(&restarted), log_shape(&source));
}

/// A lower frontier stays refused when the transfer does not show a rewind:
/// one no newer than what the replica's machines applied, and one whose
/// frontier is not where its peer manifest ends.
#[compio::test]
async fn given_a_lower_frontier_that_no_rewind_explains_when_installed_should_refuse_it() {
    let (_source_directory, mut source) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = source
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut source, 10, &rewind.requests);
    let rewound = transfer_of(&source, 10);

    let (stale_directory, mut applied_later) = follower(Rc::new(MemoryStore::new()));
    applied_later.register_builtin_state_machines().unwrap();
    for (op, delta) in (20..).zip(deltas(None, &retired_past_the_cutover()).unwrap()) {
        commit(&mut applied_later, op, &delta);
    }
    let (directory, mut lagging) = committed_follower(&retired_past_the_cutover());
    let off_its_floor = crate::state_transfer::ConsumerOffsetsWire {
        next_offset: 15,
        ..transfer_of(&source, 10)
    };
    for (receiver, directory, transfer, offered) in [
        (&mut applied_later, &stale_directory, &rewound, 20),
        (&mut lagging, &directory, &off_its_floor, 15),
    ] {
        let refused = install(receiver, directory, 10, transfer).await;
        assert!(
            matches!(
                refused,
                Err(
                    crate::state_transfer::PartitionInstallError::OfferRewindsDurableData {
                        offer_next_offset,
                        local_next_offset: 30,
                    }
                ) if offer_next_offset == offered
            ),
            "{refused:?}"
        );
        assert_eq!(receiver.offset_frontier(), 30);
    }
}

/// A shadow that committed the retired writer's log past the cutover, the
/// rewind to the segments the successor took, and `successor` after it.
fn rewound_follower(
    successor: &PartitionManifest,
) -> (tempfile::TempDir, Box<IggyPartition<IggyMessageBus>>) {
    let (directory, mut shadow) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = shadow
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut shadow, 10, &rewind.requests);
    if shadow.committed_peer_manifest() != Some(successor) {
        let steps = deltas(shadow.committed_peer_manifest(), successor).unwrap();
        for (op, delta) in (10 + u64::try_from(rewind.requests.len()).unwrap()..).zip(&steps) {
            commit(&mut shadow, op, delta);
        }
    }
    assert_eq!(shadow.committed_peer_manifest(), Some(successor));
    (directory, shadow)
}

/// A shadow that restarts without its files restores its machines from the
/// receipt at its checkpoint and commits nothing, so only what its machines
/// applied tells a stale transfer from a newer one. Past a rewind to a
/// successor that has not reached the retired end yet, a transfer cut before
/// the rewind carries the retired writer's manifest, which ends past the
/// committed one, whether it contradicts the successor's log or only adds
/// segments to it. The shadow refuses it and keeps the successor's log.
#[compio::test]
async fn given_a_transfer_cut_before_an_applied_rewind_when_it_ends_past_the_log_should_refuse_it()
{
    let (_source_directory, source) = committed_follower(&retired_past_the_cutover());
    let stale = transfer_of(&source, 1);
    for (segments, frontier) in [
        (&[(0, 9), (10, 19)][..], 20),
        (&[(0, 9), (10, 19), (20, 24)][..], 25),
    ] {
        let successor = written_by(SUCCESSOR_WRITER, manifest_of(None, segments));
        let (directory, mut shadow) = rewound_follower(&successor);
        assert_eq!(
            (
                stale.next_offset,
                shadow.offset_frontier(),
                shadow.consensus().commit_min()
            ),
            (30, frontier, 0)
        );
        let before = (log_shape(&shadow), counts(&shadow));

        let refused = install(&mut shadow, &directory, 1, &stale).await;

        assert!(
            matches!(
                refused,
                Err(PartitionInstallError::PeerManifest(
                    PeerManifestRefusal::GoesBack {
                        floor: Some(29),
                        ..
                    }
                ))
            ),
            "{refused:?}"
        );
        assert_eq!(shadow.committed_peer_manifest(), Some(&successor));
        assert_eq!((log_shape(&shadow), counts(&shadow)), before);
        assert_eq!(shadow.offset_frontier(), frontier);
    }
}

/// A transfer cut before a rewind can also carry a retired manifest that
/// ends where the successor's log ends now and contradicts it. Only a
/// transfer newer than what the machines applied can show a rewind that the
/// shadow missed, so the shadow refuses it as the progress check does.
#[compio::test]
async fn given_a_transfer_cut_before_an_applied_rewind_when_it_ends_with_the_log_should_refuse_it()
{
    let (_source_directory, source) = committed_follower(&retired_past_the_cutover());
    let stale = transfer_of(&source, 1);
    let successor = written_by(
        SUCCESSOR_WRITER,
        manifest_of(None, &[(0, 9), (10, 19), (20, 24), (25, 29)]),
    );
    let (directory, mut shadow) = rewound_follower(&successor);
    assert_eq!((stale.next_offset, shadow.offset_frontier()), (30, 30));
    let before = (log_shape(&shadow), counts(&shadow));

    let refused = install(&mut shadow, &directory, 1, &stale).await;

    assert!(
        matches!(
            refused,
            Err(PartitionInstallError::PeerManifest(
                PeerManifestRefusal::Diverged {
                    start_offset: 20,
                    ..
                }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(shadow.committed_peer_manifest(), Some(&successor));
    assert_eq!((log_shape(&shadow), counts(&shadow)), before);
}

/// The follow of a committed rewind that comes while an install owns the
/// peer log, as when the collapse of the rewind lands during the drain, is
/// refused, and the log keeps the retired writer's segments. Here the
/// replica applies the rewind at the op the transfer was cut at, so the
/// transfer no longer shows a rewind it missed and the install fails before
/// it publishes. The log then follows the rewind, so polls read the
/// successor's log past it and not the retired writer's.
#[compio::test]
async fn given_a_rewind_refused_during_an_install_when_the_install_fails_should_follow_the_rewind()
{
    let (_source_directory, mut source) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = source
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut source, 10, &rewind.requests);
    let (directory, mut shadow) = committed_follower(&retired_past_the_cutover());
    set_offset_dirs_under(&mut shadow, directory.path());
    shadow
        .queue_state_transfer_install(10, Vec::new(), &transfer_of(&source, 10).encode(), 0)
        .unwrap();
    while !shadow.install_owns_peer_log() {
        assert!(matches!(
            Box::pin(shadow.resume_io(&repair_config())).await,
            crate::PartitionIoStep::Progress
        ));
    }
    commit_requests(&mut shadow, 10, &rewind.requests);
    assert_eq!(shadow.committed_peer_manifest(), Some(&taken));
    assert_eq!(
        shadow.peer_log().unwrap().applied().unwrap().floor,
        Some(29),
        "the install owns the log"
    );

    let failed = Box::pin(finish_install_io(&mut shadow)).await;

    assert!(
        matches!(
            failed,
            Err(PartitionInstallError::OfferRewindsDurableData {
                offer_next_offset: 20,
                local_next_offset: 30,
            })
        ),
        "{failed:?}"
    );
    assert!(shadow.fatal().is_none());
    assert_eq!(log_shape(&shadow), log_shape(&source));
    assert_eq!(counts(&shadow), counts(&source));
    assert_eq!(shadow.offset_frontier(), PUBLISHED_END);
}

/// The offsets that consumers committed while the retired writer's log
/// reached 29 stay above the frontier of 20 that the rewind left, on every
/// replica that applied it. A replica that installs the transfer keeps them
/// too, so it skips what the others skip, and clamps one past 29 to 29.
#[compio::test]
async fn given_offsets_past_a_rewound_frontier_when_installed_should_keep_them() {
    let (directory, mut receiver) = committed_follower(&manifest_of(None, &[(0, 9)]));
    let (_source_directory, mut source) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = source
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut source, 10, &rewind.requests);
    let transfer = crate::state_transfer::ConsumerOffsetsWire {
        consumers: vec![(1, 29), (2, 15), (4, 31)],
        groups: vec![(3, 29)],
        ..transfer_of(&source, 10)
    };

    install(&mut receiver, &directory, 10, &transfer)
        .await
        .unwrap();

    assert_eq!(receiver.offset_frontier(), 20);
    let consumers = receiver.consumer_offsets.borrow();
    let committed = |id: usize| {
        consumers
            .get(&id)
            .map(|offset| offset.offset.load(Ordering::Relaxed))
    };
    assert_eq!(
        (committed(1), committed(2), committed(4)),
        (Some(29), Some(15), Some(29))
    );
    assert_eq!(
        receiver
            .consumer_group_offsets
            .borrow()
            .get(&ConsumerGroupId(3))
            .map(|offset| offset.offset.load(Ordering::Relaxed)),
        Some(29)
    );
}

/// Boot clamps the stored offsets to the offset space of the partition once
/// the WAL is replayed. A shadow that committed a rewind from 29 to the
/// successor's 19 holds offsets that its consumers committed up to 29, as
/// every replica that applied the rewind does, so a restart keeps them
/// rather than lower them below what the other replicas skip. One past 29,
/// which no consumer could have committed, still comes down to 29.
#[compio::test]
async fn given_offsets_past_a_rewound_frontier_when_a_restart_clamps_the_offsets_should_keep_them()
{
    let (directory, mut shadow) = committed_follower(&retired_past_the_cutover());
    let taken = written_by(SUCCESSOR_WRITER, manifest_of(None, &[(0, 9), (10, 19)]));
    let rewind = shadow
        .peer_rewind_requests(&taken, PUBLISHED_END, 1)
        .unwrap()
        .unwrap();
    commit_requests(&mut shadow, 10, &rewind.requests);
    assert_eq!(shadow.offset_frontier(), PUBLISHED_END);
    let mut files = Vec::new();
    for (kind, name, id, offset, kept) in [
        (ConsumerKind::Consumer, "consumers", 1_u32, 29, 29),
        (ConsumerKind::Consumer, "consumers", 2, 15, 15),
        (ConsumerKind::ConsumerGroup, "groups", 3, 29, 29),
        (ConsumerKind::Consumer, "consumers", 4, 31, 29),
    ] {
        let dir = directory.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        shadow.consumer_offset_dirs[kind.index()] = Some(dir.to_string_lossy().into_owned());
        let path = dir.join(id.to_string()).to_string_lossy().into_owned();
        persist_offset(&path, offset, true).await.unwrap();
        let stored = iggy_common::ConsumerOffset::new(kind, id, offset, path.clone());
        let key = usize::try_from(id).unwrap();
        let replaced = if kind == ConsumerKind::Consumer {
            shadow.consumer_offsets.borrow_mut().insert(key, stored)
        } else {
            shadow
                .consumer_group_offsets
                .borrow_mut()
                .insert(ConsumerGroupId(key), stored)
        };
        assert!(replaced.is_none());
        files.push((path, kept));
    }

    crate::partition_storage::clamp_consumer_offsets(&shadow, shadow.namespace())
        .await
        .unwrap();

    let consumer = |id: usize| {
        shadow
            .consumer_offsets
            .borrow()
            .get(&id)
            .map(|offset| offset.offset.load(Ordering::Relaxed))
    };
    assert_eq!(
        (consumer(1), consumer(2), consumer(4)),
        (Some(29), Some(15), Some(29))
    );
    assert_eq!(
        shadow
            .consumer_group_offsets
            .borrow()
            .get(&ConsumerGroupId(3))
            .map(|offset| offset.offset.load(Ordering::Relaxed)),
        Some(29)
    );
    for (path, offset) in files {
        let record = decode_offset_record(&std::fs::read(&path).unwrap());
        assert!(
            matches!(record, OffsetRecord::Value { offset: stored, .. } if stored == offset),
            "{path}: {record:?}"
        );
    }
}

/// A shadow's log is its peer log's, so an install that carries a local
/// segment is refused before it touches the log, and the shadow keeps the
/// committed manifest and the segments it lists.
#[compio::test]
async fn given_a_local_segment_when_installing_on_a_shadow_should_keep_the_committed_manifest() {
    let committed = manifest_of(None, &[(0, 9), (10, 19)]);
    let (directory, mut partition) = committed_follower(&committed);
    let before = (log_shape(&partition), counts(&partition));
    let missing = crate::state_transfer::StagedSegmentMeta {
        start_offset: 0,
        end_offset: 0,
        index_size: 0,
        size: 8,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        log_staging: directory.path().join("00000000000000000000.log.staging"),
        index_staging: directory.path().join("00000000000000000000.index.staging"),
        checksum: 0,
        hashes: None,
        linked: false,
        gap_start: None,
        holds_placed: false,
    };
    let transfer = crate::state_transfer::ConsumerOffsetsWire {
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        next_offset: 20,
        ..Default::default()
    };
    for (kind, name) in [
        (ConsumerKind::Consumer, "consumers"),
        (ConsumerKind::ConsumerGroup, "groups"),
        (ConsumerKind::ExternalGroup, "external_groups"),
    ] {
        partition.consumer_offset_dirs[kind.index()] =
            Some(directory.path().join(name).to_string_lossy().into_owned());
    }

    let failed = partition
        .install_state_transfer(&repair_config(), 10, vec![missing], &transfer.encode())
        .await;

    assert!(
        matches!(
            failed,
            Err(crate::state_transfer::PartitionInstallError::LocalSegmentsOnShadow)
        ),
        "{failed:?}"
    );
    assert_eq!(partition.committed_peer_manifest(), Some(&committed));
    assert_eq!((log_shape(&partition), counts(&partition)), before);
}
