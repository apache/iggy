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

use super::*;
use futures::executor::block_on;
use iggy_binary_protocol::placement;
use iggy_object_store::{
    FreshBatch, FreshObject, FreshObjectHeader, FreshPartition, FreshProducer, ManifestSegment,
    MemoryStore, PositionsKey, SealedFreshObject,
};

const RETIRED: u128 = 0x0a0a;
const OTHER: u128 = 0x0b0b;
const SUCCESSOR: u128 = 0x0c0c;
const NOW: u64 = 1_700_000_000_000_000;
const EARLY: u64 = NOW;
const LATE: u64 = NOW + 1_000_000;

fn prefix() -> ObjectPrefix {
    ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id: 3,
        created_revision: 7,
    }
}

fn namespace() -> u64 {
    namespace_of(&prefix())
}

fn layout() -> KeyLayout {
    KeyLayout::new("iggy").unwrap()
}

fn id(started_at: u64, sequence: u64) -> FreshObjectId {
    FreshObjectId::new(0, 1, started_at, sequence).unwrap()
}

/// The manifest of segments from 0 through `floor`, the last of which
/// commits its last batch at `max_timestamp`.
fn manifest(floor: u64, max_timestamp: u64) -> PartitionManifest {
    PartitionManifest {
        prefix: prefix(),
        published_at: NOW,
        writer: iggy_object_store::ManifestWriter::default(),
        floor: Some(floor),
        trim_point: None,
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: false,
        segments: vec![ManifestSegment {
            start_offset: 0,
            end_offset: floor,
            start_timestamp: NOW - 10,
            end_timestamp: max_timestamp,
            max_timestamp,
            size: 4096,
            crc32c: 1,
            hash: [2; iggy_object_store::SEGMENT_HASH_LEN],
        }],
    }
}

/// One object of `cluster_uid` that holds the partition's batches of these
/// message counts, claimed from `claimed_first`, and `proofs`.
struct Object {
    id: FreshObjectId,
    cluster_uid: u128,
    view: u32,
    sealed_at: u64,
    claimed_first: u64,
    counts: Vec<u32>,
    proofs: Vec<FreshProofRow>,
}

impl Object {
    fn new(object_id: FreshObjectId, view: u32, claimed_first: u64, counts: &[u32]) -> Self {
        Self {
            id: object_id,
            cluster_uid: RETIRED,
            view,
            sealed_at: NOW,
            claimed_first,
            counts: counts.to_vec(),
            proofs: Vec::new(),
        }
    }

    fn proving(object_id: FreshObjectId, proofs: Vec<FreshProofRow>) -> Self {
        Self {
            proofs,
            ..Self::new(object_id, 1, 0, &[])
        }
    }

    fn sealed_at(self, sealed_at: u64) -> Self {
        Self { sealed_at, ..self }
    }

    fn sealed(&self) -> SealedFreshObject {
        let batches = self
            .counts
            .iter()
            .enumerate()
            .map(|(index, count)| {
                let blob = vec![u8::try_from(index % 251).unwrap(); 16 + index];
                FreshBatch {
                    message_count: *count,
                    origin_timestamp: NOW - 1,
                    blob_checksum: placement::blob_checksum(&blob),
                    producer: None,
                    blob,
                }
            })
            .collect();
        SealedFreshObject::seal(
            FreshObjectHeader {
                object_id: self.id,
                cluster_uid: self.cluster_uid,
                sealed_at: self.sealed_at,
            },
            &[FreshPartition {
                namespace: namespace(),
                created_revision: prefix().created_revision,
                view: self.view,
                claimed_first_offset: self.claimed_first,
                proven_below: 0,
                batches,
                proofs: self.proofs.clone(),
            }],
        )
        .unwrap()
    }

    fn index(&self) -> FreshIndex {
        self.sealed().index
    }
}

/// The proof that batch `batch` of `source` committed at `base_offset` and
/// `base_timestamp`.
fn proof(
    source: &FreshIndex,
    batch: usize,
    base_offset: u64,
    base_timestamp: u64,
) -> FreshProofRow {
    let row = source.partition(namespace()).unwrap();
    let (position, batch_row) = source.batches_of(row).nth(batch).unwrap();
    let object_id = source.header().object_id;
    let placed = placed_batch(
        row,
        batch_row,
        object_id,
        position,
        base_offset,
        base_timestamp,
    )
    .unwrap();
    let mut bytes = [0; PLACED_BATCH_SIZE];
    placed.encode_into(&mut bytes);
    FreshProofRow {
        object_id,
        position,
        base_offset,
        base_timestamp,
        message_count: batch_row.message_count,
        placed_checksum: placement::checksum_of(&bytes),
    }
}

fn scan(indexes: impl IntoIterator<Item = FreshIndex>) -> FreshScan {
    let mut scan = FreshScan::default();
    for index in indexes {
        scan.insert(index);
    }
    scan
}

fn plan(
    manifest: Option<PartitionManifest>,
    scan: &FreshScan,
    adopt_unproven: bool,
) -> PartitionRecovery {
    plan_partition(RETIRED, prefix(), manifest.into(), scan, adopt_unproven).unwrap()
}

/// `(base_offset, message_count)` of each batch the plan takes.
fn offsets(recovery: &PartitionRecovery) -> Vec<(u64, u32)> {
    recovery
        .plan
        .batches
        .iter()
        .map(|batch| (batch.header.base_offset, batch.header.message_count))
        .collect()
}

fn reasons(recovery: &PartitionRecovery) -> Vec<(Range<u64>, DropReason)> {
    recovery
        .dropped
        .iter()
        .map(|dropped| (dropped.offsets.clone(), dropped.reason))
        .collect()
}

/// Three batches above floor 9: offsets 10..12, 12..15 and 15..16.
fn three_batches() -> FreshIndex {
    Object::new(id(EARLY, 1), 1, 10, &[2, 3, 1]).index()
}

#[test]
fn given_proofs_with_a_gap_when_planning_should_take_the_proven_batches_up_to_the_gap() {
    let source = three_batches();
    let first = Object::proving(
        id(EARLY, 2),
        vec![
            proof(&source, 0, 10, NOW + 10),
            proof(&source, 1, 12, NOW + 12),
        ],
    )
    .index();
    // The third batch committed at 16, so offset 15 has no proof.
    let past_gap = Object::proving(id(EARLY, 3), vec![proof(&source, 2, 16, NOW + 16)]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, first, past_gap]),
        true,
    );

    assert_eq!(recovery.plan.published_end(), 10);
    assert_eq!(recovery.plan.proven_end, 15);
    assert_eq!(recovery.plan.cutover(), 15);
    assert_eq!(offsets(&recovery), [(10, 2), (12, 3)]);
    assert_eq!(
        recovery
            .plan
            .batches
            .iter()
            .map(|batch| batch.header.base_timestamp)
            .collect::<Vec<_>>(),
        [NOW + 10, NOW + 12]
    );
    assert_eq!(reasons(&recovery), [(16..17, DropReason::ProvenPastGap)]);
    assert_eq!(recovery.conflict_at, None);
}

#[test]
fn given_a_proof_that_two_objects_repeat_when_planning_should_take_its_batch_once() {
    let source = three_batches();
    let first = Object::proving(id(EARLY, 2), vec![proof(&source, 0, 10, NOW + 10)]).index();
    let again = Object::proving(
        id(EARLY, 3),
        vec![
            proof(&source, 0, 10, NOW + 10),
            proof(&source, 1, 12, NOW + 12),
            proof(&source, 2, 15, NOW + 15),
        ],
    )
    .index();

    let recovery = plan(Some(manifest(9, NOW)), &scan([source, first, again]), true);

    assert_eq!(offsets(&recovery), [(10, 2), (12, 3), (15, 1)]);
    assert_eq!(recovery.plan.proven_end, 16);
    assert!(recovery.dropped.is_empty(), "{:?}", recovery.dropped);
}

#[test]
fn given_two_different_proofs_of_one_offset_when_planning_should_end_the_proven_range_below_it_and_adopt_nothing()
 {
    let source = three_batches();
    let first = Object::proving(
        id(EARLY, 2),
        vec![
            proof(&source, 0, 10, NOW + 10),
            proof(&source, 1, 12, NOW + 12),
        ],
    )
    .index();
    let diverged = Object::proving(id(EARLY, 3), vec![proof(&source, 1, 12, NOW + 99)]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, first, diverged]),
        true,
    );

    assert_eq!(recovery.conflict_at, Some(12));
    assert_eq!(recovery.plan.proven_end, 12);
    assert_eq!(offsets(&recovery), [(10, 2)]);
    assert_eq!(
        reasons(&recovery),
        [
            (12..15, DropReason::ProvenPastGap),
            (15..16, DropReason::ProofsConflict)
        ]
    );
}

#[test]
fn given_a_proof_that_overlaps_an_earlier_one_from_inside_it_when_planning_should_end_the_proven_range_below_the_overlap()
 {
    let source = three_batches();
    let first = Object::proving(
        id(EARLY, 2),
        vec![
            proof(&source, 0, 10, NOW + 10),
            proof(&source, 1, 12, NOW + 12),
        ],
    )
    .index();
    // A proof of 11..14 overlaps 10..12 at offset 11, which both bind.
    let diverged = Object::proving(id(EARLY, 3), vec![proof(&source, 1, 11, NOW + 99)]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, first, diverged]),
        true,
    );

    assert_eq!(recovery.conflict_at, Some(11));
    assert_eq!(recovery.plan.proven_end, 10);
    assert_eq!(offsets(&recovery), []);
    assert_eq!(
        reasons(&recovery),
        [
            (10..12, DropReason::ProvenPastGap),
            (11..14, DropReason::ProvenPastGap),
            (12..15, DropReason::ProvenPastGap),
            (15..16, DropReason::ProofsConflict),
        ]
    );
}

#[test]
fn given_a_proof_that_overlaps_a_later_proven_batch_when_planning_should_take_up_to_it_and_end_below_the_overlap()
 {
    let source = three_batches();
    let first = Object::proving(
        id(EARLY, 2),
        vec![
            proof(&source, 0, 10, NOW + 10),
            proof(&source, 1, 12, NOW + 12),
        ],
    )
    .index();
    // A proof of 13..15 overlaps 12..15 at offset 13, which both bind.
    let diverged = Object::proving(id(EARLY, 3), vec![proof(&source, 0, 13, NOW + 99)]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, first, diverged]),
        true,
    );

    assert_eq!(recovery.conflict_at, Some(13));
    assert_eq!(recovery.plan.proven_end, 12);
    assert_eq!(offsets(&recovery), [(10, 2)]);
    assert_eq!(
        reasons(&recovery),
        [
            (12..15, DropReason::ProvenPastGap),
            (13..15, DropReason::ProvenPastGap),
            (15..16, DropReason::ProofsConflict),
        ]
    );
}

#[test]
fn given_a_conflict_above_a_gap_from_the_floor_when_planning_should_report_it_and_block_adoption() {
    let source = three_batches();
    // Proofs 11..13 and 12..15 bind offset 12 to different batches, above a
    // gap from the floor: the first proof is at 11 and the floor ends at 9.
    let first = Object::proving(id(EARLY, 2), vec![proof(&source, 0, 11, NOW + 11)]).index();
    let diverged = Object::proving(id(EARLY, 3), vec![proof(&source, 1, 12, NOW + 99)]).index();
    // A claim 10..16 that no proof names, which adoption would otherwise take
    // across the disputed offset.
    let claim = Object::new(id(LATE, 5), 1, 10, &[6]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, first, diverged, claim]),
        true,
    );

    assert_eq!(recovery.conflict_at, Some(12));
    assert_eq!(recovery.plan.proven_end, 10);
    assert_eq!(offsets(&recovery), []);
    assert!(
        recovery
            .dropped
            .iter()
            .any(|dropped| dropped.offsets == (10..16)
                && dropped.reason == DropReason::ProofsConflict),
        "the unproven claim is blocked by the conflict: {:?}",
        recovery.dropped
    );
}

#[test]
fn given_a_floor_crossing_proof_that_conflicts_with_one_above_it_when_planning_should_report_it() {
    let source = three_batches();
    // A proof 9..12 crosses the floor at 10; a proof 10..13 binds offset 10 to
    // a different batch. The part of 9..12 above the floor installs nothing but
    // still conflicts with 10..13, which recovery would otherwise accept.
    let crossing = Object::proving(id(EARLY, 2), vec![proof(&source, 1, 9, NOW + 9)]).index();
    let above = Object::proving(id(EARLY, 3), vec![proof(&source, 1, 10, NOW + 99)]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, crossing, above]),
        true,
    );

    assert_eq!(recovery.conflict_at, Some(10));
    assert_eq!(recovery.plan.proven_end, 10);
    assert_eq!(offsets(&recovery), []);
}

#[test]
fn given_a_floor_crossing_proof_and_no_proof_above_the_floor_when_planning_should_report_the_floor_and_block_adoption()
 {
    let source = three_batches();
    // A proof 9..12 crosses the floor at 10, and no proof starts above it.
    let crossing = Object::proving(id(EARLY, 2), vec![proof(&source, 1, 9, NOW + 9)]).index();
    // A claim 10..16 that no proof names, which adoption would otherwise take
    // across offsets 10 and 11 that the crossing proof binds.
    let claim = Object::new(id(LATE, 5), 1, 10, &[6]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, crossing, claim]),
        true,
    );

    assert_eq!(recovery.conflict_at, Some(10));
    assert_eq!(recovery.plan.proven_end, 10);
    assert_eq!(offsets(&recovery), []);
    assert!(
        recovery
            .dropped
            .iter()
            .any(|dropped| dropped.offsets == (10..16)
                && dropped.reason == DropReason::ProofsConflict),
        "the unproven claim is blocked by the floor-crossing proof: {:?}",
        recovery.dropped
    );
}

#[test]
fn given_claims_on_one_offset_when_planning_should_keep_the_higher_view_then_the_later_life_then_the_later_object()
 {
    let objects = [
        // A later life, but a lower view: loses to the next one.
        Object::new(id(LATE, 9), 1, 0, &[3]),
        Object::new(id(EARLY, 1), 2, 0, &[3]),
        // One view: the later life wins over a later object of the earlier
        // one.
        Object::new(id(EARLY, 2), 2, 3, &[2]),
        Object::new(id(LATE, 1), 2, 3, &[2]),
        // One view and one life: the later object wins.
        Object::new(id(LATE, 2), 2, 5, &[1]),
        Object::new(id(LATE, 3), 2, 5, &[1]),
    ];

    let recovery = plan(None, &scan(objects.iter().map(Object::index)), true);

    let adopted: Vec<_> = recovery
        .plan
        .batches
        .iter()
        .map(|batch| FreshObjectId::from_raw(batch.placement.object_id))
        .collect();
    assert_eq!(adopted, [id(EARLY, 1), id(LATE, 1), id(LATE, 3)]);
    assert_eq!(offsets(&recovery), [(0, 3), (3, 2), (5, 1)]);
    assert_eq!(recovery.plan.proven_end, 0);
    assert_eq!(recovery.plan.cutover(), 6);
    let mut lost: Vec<_> = recovery
        .dropped
        .iter()
        .map(|dropped| (dropped.object_id, dropped.reason))
        .collect();
    lost.sort_by_key(|(object_id, _)| *object_id);
    assert_eq!(
        lost,
        [
            (id(EARLY, 2), DropReason::LostOverlap),
            (id(LATE, 2), DropReason::LostOverlap),
            (id(LATE, 9), DropReason::LostOverlap),
        ]
    );
}

#[test]
fn given_a_claim_that_loses_one_offset_when_planning_should_drop_it_whole_and_stop_there() {
    let objects = [
        Object::new(id(EARLY, 1), 1, 0, &[2, 3]),
        // Takes offset 3 of the second batch above, so that batch goes, and
        // nothing starts at 2.
        Object::new(id(EARLY, 2), 1, 3, &[1, 1]),
    ];

    let recovery = plan(None, &scan(objects.iter().map(Object::index)), true);

    assert_eq!(offsets(&recovery), [(0, 2)]);
    assert_eq!(recovery.plan.cutover(), 2);
    let mut dropped = reasons(&recovery);
    dropped.sort_by_key(|(offsets, _)| offsets.start);
    assert_eq!(
        dropped,
        [
            (2..5, DropReason::LostOverlap),
            (3..4, DropReason::PastGap),
            (4..5, DropReason::PastGap),
        ]
    );
}

#[test]
fn given_claims_after_the_proven_range_when_planning_should_stamp_timestamps_that_rise_from_the_last_proven_one()
 {
    let source = Object::new(id(EARLY, 1), 1, 10, &[2])
        .sealed_at(NOW + 5)
        .index();
    let proving = Object::proving(id(EARLY, 2), vec![proof(&source, 0, 10, NOW + 200)]).index();
    // Sealed before the proven batch committed, then long after it.
    let sealed_early = Object::new(id(EARLY, 3), 1, 12, &[1])
        .sealed_at(NOW + 150)
        .index();
    let sealed_late = Object::new(id(EARLY, 4), 1, 13, &[4])
        .sealed_at(NOW + 500)
        .index();

    let recovery = plan(
        Some(manifest(9, NOW + 100)),
        &scan([source, proving, sealed_early, sealed_late]),
        true,
    );

    assert_eq!(offsets(&recovery), [(10, 2), (12, 1), (13, 4)]);
    let stamps: Vec<_> = recovery
        .plan
        .batches
        .iter()
        .map(|batch| batch.header.base_timestamp)
        .collect();
    assert_eq!(stamps, [NOW + 200, NOW + 201, NOW + 500]);
    assert_eq!(recovery.plan.proven_end, 12);
    assert_eq!(recovery.plan.cutover(), 17);
    assert_eq!(
        (recovery.proven_batches(), recovery.adopted_batches()),
        (1, 2)
    );
}

#[test]
fn given_no_proven_batch_when_planning_should_stamp_timestamps_that_rise_from_the_manifest() {
    let claim = Object::new(id(EARLY, 1), 1, 10, &[1, 1])
        .sealed_at(NOW + 50)
        .index();

    let recovery = plan(Some(manifest(9, NOW + 100)), &scan([claim]), true);

    let stamps: Vec<_> = recovery
        .plan
        .batches
        .iter()
        .map(|batch| batch.header.base_timestamp)
        .collect();
    assert_eq!(stamps, [NOW + 101, NOW + 102]);
}

#[test]
fn given_adoption_off_when_planning_should_take_only_the_proven_range() {
    let source = Object::new(id(EARLY, 1), 1, 10, &[2, 1]).index();
    let proving = Object::proving(id(EARLY, 2), vec![proof(&source, 0, 10, NOW + 10)]).index();

    let recovery = plan(Some(manifest(9, NOW)), &scan([source, proving]), false);

    assert_eq!(offsets(&recovery), [(10, 2)]);
    assert_eq!(recovery.plan.cutover(), 12);
    assert_eq!(reasons(&recovery), [(12..13, DropReason::AdoptionOff)]);
}

#[test]
fn given_a_claim_that_reaches_into_the_proven_range_when_planning_should_drop_it() {
    let source = Object::new(id(EARLY, 1), 1, 10, &[5]).index();
    let proving = Object::proving(id(EARLY, 2), vec![proof(&source, 0, 10, NOW + 10)]).index();
    // Claims 13..16 and 16..17, after a refusal moved its writer's
    // prediction.
    let stale = Object::new(id(EARLY, 3), 1, 13, &[3, 1]).index();

    let recovery = plan(
        Some(manifest(9, NOW)),
        &scan([source, proving, stale]),
        true,
    );

    assert_eq!(offsets(&recovery), [(10, 5)]);
    assert_eq!(
        reasons(&recovery),
        [
            (13..16, DropReason::OverlapsProven),
            (16..17, DropReason::PastGap)
        ]
    );
}

#[test]
fn given_a_proof_whose_batch_does_not_rebuild_when_planning_should_drop_it() {
    let source = three_batches();
    let mut damaged = proof(&source, 0, 10, NOW + 10);
    damaged.placed_checksum ^= 1;
    let proving = Object::proving(id(EARLY, 2), vec![damaged]).index();

    let recovery = plan(Some(manifest(9, NOW)), &scan([source, proving]), true);

    assert_eq!(recovery.plan.proven_end, 10);
    assert_eq!(
        reasons(&recovery)[0],
        (10..12, DropReason::InvalidProof),
        "{:?}",
        recovery.dropped
    );
    // The batch a proof names is not a claim either.
    assert_eq!(offsets(&recovery), []);
}

#[test]
fn given_a_manifest_of_another_partition_when_planning_should_refuse_it() {
    let mut other = manifest(9, NOW);
    other.prefix.partition_id += 1;
    let mut tiered = manifest(9, NOW);
    tiered.segments_keyed_by_both_offsets = false;

    assert!(matches!(
        plan_partition(
            RETIRED,
            prefix(),
            Some(other).into(),
            &FreshScan::default(),
            true
        ),
        Err(RecoveryPlanError::ManifestOfAnotherPartition { .. })
    ));
    assert_eq!(
        plan_partition(
            RETIRED,
            prefix(),
            Some(tiered).into(),
            &FreshScan::default(),
            true
        ),
        Err(RecoveryPlanError::NotLongTermSegments(prefix()))
    );
}

fn recovered() -> PartitionRecovery {
    let source = Object::new(id(EARLY, 1), 1, 10, &[2, 1]).index();
    let proving = Object::proving(id(EARLY, 2), vec![proof(&source, 0, 10, NOW + 10)]).index();
    plan(Some(manifest(9, NOW)), &scan([source, proving]), true)
}

#[test]
fn given_a_plan_when_encoding_should_decode_to_the_same_plan() {
    let plan = recovered().plan;
    let empty = RecoveryPlan {
        manifest: None,
        proven_end: 0,
        batches: Vec::new(),
        ..plan.clone()
    };

    let mut positioned = plan.clone();
    positioned.positions = BTreeMap::from([(billing(), offset(1, 9))]);

    for plan in [plan, empty, positioned] {
        assert_eq!(RecoveryPlan::decode(&plan.encode().unwrap()), Ok(plan));
    }
}

#[test]
fn given_positions_around_the_cutover_when_taking_them_should_move_back_the_ones_past_it() {
    let mut recovery = recovered();
    let last = recovery.plan.cutover() - 1;
    let reader = PositionHolder::Consumer;

    recovery.take_positions(BTreeMap::from([
        (billing(), offset(0, last + 10)),
        (reader(1), offset(2, last + 1)),
        (reader(2), offset(0, last)),
        (
            reader(3),
            GeoPosition {
                reset: 4,
                value: PositionValue::Unset,
            },
        ),
    ]));

    assert_eq!(
        recovery.plan.positions,
        BTreeMap::from([
            (billing(), offset(1, last)),
            (reader(1), offset(3, last)),
            (reader(2), offset(0, last)),
            (
                reader(3),
                GeoPosition {
                    reset: 4,
                    value: PositionValue::Unset
                }
            ),
        ])
    );
    assert_eq!(recovery.positions_moved_back, 2);
}

#[test]
fn given_a_position_in_a_partition_that_lost_all_when_taking_it_should_start_the_consumer_over() {
    let mut recovery = plan(None, &scan([]), true);

    recovery.take_positions(BTreeMap::from([(billing(), offset(0, 29))]));

    assert_eq!(
        recovery.plan.positions[&billing()],
        GeoPosition {
            reset: 1,
            value: PositionValue::Unset
        }
    );
    assert!(recovery.plan.holds_anything());
}

#[test]
fn given_objects_of_several_nodes_when_reading_the_own_positions_should_keep_the_highest_of_each_consumer()
 {
    let store = MemoryStore::new();
    let log = |origin: &str| GeoLog {
        origin: origin.to_owned(),
        stream_id: 1,
        topic_id: 2,
        created_revision: 9,
    };
    let place = |origin: &str, replica, position| {
        let object = PositionsObject {
            key: PositionsKey {
                log: log(origin),
                replica,
            },
            published_at: 0,
            partitions: BTreeMap::from([(0, BTreeMap::from([(billing(), position)]))]),
            forgotten: BTreeMap::new(),
        };
        let key = layout().positions_key(&object.key);
        put(&store, &key, object.encode().unwrap().into());
    };
    place("dc-a", 0, offset(0, 29));
    place("dc-a", 1, offset(1, 5));
    place("dc-b", 0, offset(7, 7));
    let damaged = PositionsKey {
        log: log("dc-a"),
        replica: 2,
    };
    put(
        &store,
        &layout().positions_key(&damaged),
        Bytes::from_static(b"damaged"),
    );

    let read = block_on(read_own_positions(&store, &layout(), "dc-a")).unwrap();

    assert_eq!(
        read,
        BTreeMap::from([(
            log("dc-a"),
            BTreeMap::from([(0, BTreeMap::from([(billing(), offset(1, 5))]))])
        )])
    );
}

#[test]
fn given_forgotten_reset_read_before_stale_active_object_when_reading_own_positions_should_keep_reset()
 {
    let store = MemoryStore::new();
    let log = GeoLog {
        origin: "dc-a".to_owned(),
        stream_id: 1,
        topic_id: 2,
        created_revision: 9,
    };
    let forgotten_reset = GeoPosition {
        reset: 2,
        value: PositionValue::Deleted,
    };
    let newer = PositionsObject {
        key: PositionsKey {
            log: log.clone(),
            replica: 0,
        },
        published_at: 20,
        partitions: BTreeMap::new(),
        forgotten: BTreeMap::from([(0, BTreeMap::from([(billing(), forgotten_reset)]))]),
    };
    let stale = PositionsObject {
        key: PositionsKey {
            log: log.clone(),
            replica: 1,
        },
        published_at: 10,
        partitions: BTreeMap::from([(0, BTreeMap::from([(billing(), offset(1, 50))]))]),
        forgotten: BTreeMap::new(),
    };
    put(
        &store,
        &layout().positions_key(&newer.key),
        newer.encode().unwrap().into(),
    );
    put(
        &store,
        &layout().positions_key(&stale.key),
        stale.encode().unwrap().into(),
    );

    let read = block_on(read_own_positions(&store, &layout(), "dc-a")).unwrap();

    assert_eq!(
        read[&log][&0][&billing()],
        forgotten_reset,
        "a forgotten reset read on an earlier key must still override a stale offset read later"
    );
}

#[test]
fn given_more_positions_than_one_table_holds_when_taking_them_should_keep_live_consumers_over_ended_ones()
 {
    let mut recovery = recovered();
    let cutover = recovery.plan.cutover();
    let ended = GeoPosition {
        reset: 1,
        value: PositionValue::Unset,
    };
    let cap = u32::try_from(GEO_POSITIONS_PER_KIND_MAX).unwrap();
    let mut merged = BTreeMap::new();
    for id in 0..10 {
        let _: Option<GeoPosition> = merged.insert(PositionHolder::Consumer(id), ended);
    }
    for id in 10..cap + 10 {
        let _: Option<GeoPosition> =
            merged.insert(PositionHolder::Consumer(id), offset(0, cutover + 5));
    }

    recovery.take_positions(merged);

    assert_eq!(recovery.plan.positions.len(), GEO_POSITIONS_PER_KIND_MAX);
    assert_eq!(recovery.positions_moved_back, GEO_POSITIONS_PER_KIND_MAX);
    assert!(
        !recovery
            .plan
            .positions
            .contains_key(&PositionHolder::Consumer(0))
    );
    assert_eq!(
        recovery
            .plan
            .positions
            .get(&PositionHolder::Consumer(cap + 9)),
        Some(&offset(1, cutover - 1))
    );
    assert_eq!(
        RecoveryPlan::decode(&recovery.plan.encode().unwrap()),
        Ok(recovery.plan)
    );
}

#[test]
fn given_a_full_recovery_plan_when_round_tripping_should_keep_ended_holders_at_the_tail() {
    let mut plan = recovered().plan;
    let last = u32::try_from(GEO_POSITIONS_PER_KIND_MAX).unwrap();
    let ended = GeoPosition {
        reset: 2,
        value: PositionValue::Unset,
    };
    plan.positions = (1..=last)
        .map(|id| {
            let position = if id > last - 64 { ended } else { offset(0, 9) };
            (PositionHolder::Consumer(id), position)
        })
        .collect();
    let restored = RecoveryPlan::decode(&plan.encode().unwrap()).unwrap();
    assert_eq!(restored.positions.len(), GEO_POSITIONS_PER_KIND_MAX);
    let mut machine = GeoPositions::unbound(&restored.positions);
    let tail = PositionHolder::Consumer(last);
    assert!(!machine.adopt(&tail, offset(1, 10)));
    assert_eq!(machine.get(&tail).unwrap().position, ended);
    assert_eq!(restored, plan);
}

#[test]
fn given_a_kafka_group_at_cutover_or_zero_on_empty_log_when_taking_positions_should_keep_it() {
    let mut recovery = recovered();
    let cutover = recovery.plan.cutover();
    let caught_up = PositionHolder::ExternalGroup("kafka-caught-up".to_owned());
    let ahead = PositionHolder::ExternalGroup("kafka-ahead".to_owned());
    recovery.take_positions(BTreeMap::from([
        (caught_up.clone(), offset(0, cutover)),
        (ahead.clone(), offset(0, cutover + 5)),
    ]));

    assert_eq!(recovery.positions_moved_back, 1);
    assert_eq!(
        recovery.plan.positions.get(&caught_up),
        Some(&offset(0, cutover)),
        "Kafka stores the next offset, so cutover itself is caught up"
    );
    assert_eq!(
        recovery.plan.positions.get(&ahead),
        Some(&offset(1, cutover)),
        "a Kafka group past cutover clamps to cutover one reset higher"
    );
    assert_eq!(
        RecoveryPlan::decode(&recovery.plan.encode().unwrap()),
        Ok(recovery.plan)
    );

    let mut empty = plan_partition(
        RETIRED,
        prefix(),
        PublishedSegments::default(),
        &FreshScan::default(),
        true,
    )
    .unwrap();
    assert_eq!(empty.plan.cutover(), 0);
    let zero = PositionHolder::ExternalGroup("kafka-empty".to_owned());
    empty.take_positions(BTreeMap::from([(zero.clone(), offset(0, 0))]));

    assert_eq!(empty.positions_moved_back, 0);
    assert_eq!(
        empty.plan.positions.get(&zero),
        Some(&offset(0, 0)),
        "offset zero on an empty log stays offset zero for Kafka"
    );
    assert_eq!(
        RecoveryPlan::decode(&empty.plan.encode().unwrap()),
        Ok(empty.plan)
    );
}

fn billing() -> PositionHolder {
    PositionHolder::Group("billing".to_owned())
}

const fn offset(reset: u64, offset: u64) -> GeoPosition {
    GeoPosition {
        reset,
        value: PositionValue::Offset(offset),
    }
}

#[test]
fn given_a_plan_a_reader_would_refuse_when_encoding_or_decoding_should_refuse_it() {
    let plan = recovered().plan;
    let mut gap = plan.clone();
    gap.batches.remove(0);
    let mut inside = plan.clone();
    inside.proven_end = 11;
    let mut other = plan.clone();
    other.prefix.partition_id += 1;
    let mut past = plan.clone();
    past.positions = BTreeMap::from([(billing(), offset(0, plan.cutover()))]);

    assert_eq!(past.encode(), Err(RecoveryPlanError::Positions));
    assert_eq!(gap.encode(), Err(RecoveryPlanError::Batches { offset: 12 }));
    assert_eq!(inside.encode(), Err(RecoveryPlanError::ProvenEnd(11)));
    assert!(matches!(
        other.encode(),
        Err(RecoveryPlanError::ManifestOfAnotherPartition { .. })
    ));
    let encoded = plan.encode().unwrap();
    for at in [0, 9, encoded.len() / 2, encoded.len() - 1] {
        let mut damaged = encoded.clone();
        damaged[at] ^= 1;
        assert!(RecoveryPlan::decode(&damaged).is_err(), "byte {at}");
    }
    assert!(RecoveryPlan::decode(&encoded[..encoded.len() - 1]).is_err());
}

#[test]
fn given_a_stored_plan_when_reading_it_back_should_find_it_under_its_successor_and_prefix_alone() {
    let store = MemoryStore::new();
    let plan = recovered().plan;
    let mut other = prefix();
    other.partition_id += 1;

    block_on(plan.store(&store, &layout(), SUCCESSOR)).unwrap();

    let read = |clusters, prefix: ObjectPrefix| {
        block_on(RecoveryPlan::read(&store, &layout(), clusters, &prefix))
    };
    assert_eq!(read((SUCCESSOR, RETIRED), prefix()).unwrap(), Some(plan));
    assert_eq!(read((SUCCESSOR, RETIRED), other).unwrap(), None);
    assert_eq!(read((OTHER, RETIRED), prefix()).unwrap(), None);
    assert!(matches!(
        read((SUCCESSOR, OTHER), prefix()),
        Err(ObjectStoreError::Malformed(_))
    ));
}

fn put(store: &MemoryStore, key: &str, bytes: Bytes) {
    block_on(store.put(key, PutBody::from_bytes(bytes), &PutOptions::default())).unwrap();
}

#[test]
fn given_objects_of_other_formats_and_clusters_when_scanning_should_take_only_the_retired_clusters_self_describing_ones()
 {
    let store = MemoryStore::new();
    let layout = layout();
    let ours = Object::new(id(EARLY, 1), 1, 0, &[1]).sealed();
    let theirs = Object {
        cluster_uid: OTHER,
        ..Object::new(id(EARLY, 2), 1, 0, &[1])
    }
    .sealed();
    let mut older = FreshObject::new();
    older.push(b"messages of the format before");
    let truncated = ours.bytes.slice(..40);
    put(&store, &layout.fresh_key(id(EARLY, 1).get()), ours.bytes);
    put(&store, &layout.fresh_key(id(EARLY, 2).get()), theirs.bytes);
    put(
        &store,
        &layout.fresh_key(id(EARLY, 3).get()),
        older.into_bytes(),
    );
    put(&store, &layout.fresh_key(id(EARLY, 4).get()), truncated);
    put(
        &store,
        &format!("{}00/0001/not-a-fresh-object", layout.fresh_prefix()),
        Bytes::from_static(b"x"),
    );

    let scan = block_on(scan_fresh_objects(&store, &layout, RETIRED)).unwrap();

    let taken: Vec<_> = scan
        .indexes()
        .map(|index| index.header().object_id)
        .collect();
    assert_eq!(taken, [id(EARLY, 1)]);
    assert_eq!(
        scan.skipped()
            .iter()
            .map(|skipped| (skipped.object_id, skipped.reason.clone()))
            .collect::<Vec<_>>(),
        [
            (id(EARLY, 2), SkipReason::OtherCluster(OTHER)),
            (id(EARLY, 3), SkipReason::NotSelfDescribing),
            (
                id(EARLY, 4),
                SkipReason::Unreadable(FreshObjectError::Incomplete { have: 40, need: 64 })
            ),
        ]
    );
}

#[test]
fn given_an_index_longer_than_the_first_read_when_scanning_should_read_the_rest_and_decode_it() {
    let store = MemoryStore::new();
    let layout = layout();
    let counts = vec![1; 2000];
    let long = Object::new(id(EARLY, 1), 1, 0, &counts).sealed();
    assert!(long.index.index_len() > FRESH_INDEX_FIRST_READ);
    put(&store, &layout.fresh_key(id(EARLY, 1).get()), long.bytes);

    let scan = block_on(scan_fresh_objects(&store, &layout, RETIRED)).unwrap();

    assert_eq!(scan.indexes().collect::<Vec<_>>(), [&long.index]);
    assert_eq!(scan.skipped(), []);
}

#[test]
fn given_an_adopted_batch_of_an_idempotent_producer_when_installing_should_record_the_producer() {
    let object = Object::new(id(EARLY, 1), 1, 0, &[2]).sealed();
    let index = &object.index;
    let row = *index.partition(namespace()).unwrap();
    let (position, batch) = index.batches_of(&row).next().unwrap();
    let mut batch = *batch;
    batch.producer = Some(FreshProducer {
        producer_id: 42,
        epoch: 3,
        base_sequence: 0,
    });

    let placed = placed_batch(&row, &batch, id(EARLY, 1), position, 0, NOW).unwrap();
    let producers = producers_of(&[placed]);

    assert_eq!(producers.len(), 1);
    assert_eq!(producers[0].0, 42);
    assert_eq!(producers[0].1.epoch, 3);
    batch.producer = Some(FreshProducer {
        producer_id: 42,
        epoch: u16::MAX,
        base_sequence: 0,
    });
    assert_eq!(
        placed_batch(&row, &batch, id(EARLY, 1), position, 0, NOW),
        None
    );
}
