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

//! What a cluster rebuilt on empty disks takes back of a geo partition of
//! the cluster that wrote its store before, the retired one.
//!
//! The store keeps three things of the partition: the manifest, which lists
//! its long-term segments, the segments stored after that manifest, see
//! [`take_leftover_segments`], and the self-describing fresh objects, whose
//! indexes hold the batches above the segments. The floor F is the last
//! offset of the segments of both kinds. A proof row binds a batch to the
//! offset and the timestamp it committed at, so the batches the proofs name
//! from F on without a gap come back exactly, up to P. The batches no proof
//! names carry only the offsets their writer expected, their claims. The
//! ones that follow P without a gap come back at those offsets, up to the
//! cutover Q, unless adoption is off:
//!
//! - Of two claims on one offset, the one of the higher view wins, then
//!   the one of the later writer life, then the later object of that life.
//!   A batch that loses one of its offsets is dropped whole.
//! - The walk from P takes the batch that starts at the next offset, and
//!   stops at the first offset no batch takes.
//! - An adopted batch commits at `max(previous + 1, sealed_at)`, the
//!   timestamp of the batch before it plus one or when its object was
//!   sealed, so timestamps keep rising.
//!
//! Two valid proofs that bind one offset to different batches mean that the
//! retired cluster's consensus diverged. The proven range then ends below
//! that offset and nothing is adopted.
//!
//! Only objects of the self-describing format count. One of the format
//! before, or of another cluster, is reported and skipped.
//!
//! The retired cluster's nodes also left the positions that its consumers
//! stored. They come back with the plan, see [`RecoveryPlan::positions`].
//!
//! The result is a [`RecoveryPlan`] per partition, which the rebuilt cluster
//! stores before any node builds the partition. Each replica then installs
//! the same plan into its empty partition, as a state transfer installs
//! placed segments: the manifest's segments as its long-term log and the
//! taken batches as its placed batches, with the next offset after Q.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Range;

use bytes::Bytes;
use consensus::StateArtifact;
use consensus::state_manifest::artifact_kind;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader, BatchProducer};
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch, Placement};
use iggy_common::ConsumerKind;
use iggy_object_store::{
    FreshBatchRow, FreshDirectoryRow, FreshIndex, FreshObjectError, FreshObjectId, FreshProofRow,
    GeoLog, GeoPosition, KeyLayout, ListRequest, ManifestError, ObjectPrefix, ObjectStore,
    ObjectStoreError, PartitionManifest, PositionHolder, PositionValue, PositionsObject, PutBody,
    PutMode, PutOptions, UserMetadata,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use tracing::warn;

use crate::IggyPartition;
use crate::geo_positions::{
    GEO_POSITIONS_MACHINE, GEO_POSITIONS_PER_KIND_MAX, GeoPositions, has_ended, offset_kind,
};
use crate::long_term::{LONG_TERM_LOG_MACHINE, LongTermLog};
use crate::positions_publish::LogPositions;
use crate::producer_state::{ProducerTable, StampedBatch};
use crate::proven_batch::ProvenBatch;
use crate::segment_chain::object_prefix;
use crate::state_machine::{MachineId, PartitionStateMachine, StateMachineSnapshot};
use crate::state_transfer::{
    PartitionInstallError, PartitionInstallOutcome, PartitionTransferUnavailable, SpillError,
};
use crate::types::PartitionsConfig;

mod leftover_segments;
pub use leftover_segments::{LeftReason, LeftSegment, PublishedSegments, take_leftover_segments};

/// Bytes of the first read of each fresh object, which holds the whole
/// index of most objects.
pub const FRESH_INDEX_FIRST_READ: u64 = 64 * 1024;

/// The most batches one plan takes, which keeps a plan below 1.3 GiB.
pub const RECOVERY_PLAN_BATCHES_MAX: usize = 4 * 1024 * 1024;

const PLAN_MAGIC: u64 = u64::from_le_bytes(*b"IGGYRPL1");
/// A plan with consumer positions. One without them keeps the format that
/// earlier builds read.
const PLAN_WITH_POSITIONS_MAGIC: u64 = u64::from_le_bytes(*b"IGGYRPL2");
const PLAN_HEADER_LEN: usize = 8 + 16 + 4 * 8 + 8;
const PLAN_CHECKSUM_LEN: usize = 4;

/// The indexes of the retired cluster's fresh objects, and the objects the
/// scan did not take.
#[derive(Debug, Default)]
pub struct FreshScan {
    indexes: BTreeMap<FreshObjectId, FreshIndex>,
    skipped: Vec<SkippedObject>,
}

/// A fresh object the scan did not take, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedObject {
    /// The object's id.
    pub object_id: FreshObjectId,
    /// Why the scan did not take it.
    pub reason: SkipReason,
}

/// Why the scan did not take a fresh object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// The object starts with the magic of another format, such as the one
    /// before objects described themselves.
    NotSelfDescribing,
    /// The index does not decode.
    Unreadable(FreshObjectError),
    /// Another cluster wrote the object.
    OtherCluster(u128),
    /// The object went between the listing and its read.
    Gone,
}

/// What the recovery of one partition takes and drops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRecovery {
    /// What the replicas install.
    pub plan: RecoveryPlan,
    /// The batches the plan leaves out, in the order the walk met them.
    pub dropped: Vec<DroppedBatch>,
    /// The first disputed offset, when the proven range ended there: one
    /// that two valid proofs bind to different batches, or the one after the
    /// floor, when a valid proof crosses the floor and binds the offsets above
    /// it to a batch that the published segments end inside.
    pub conflict_at: Option<u64>,
    /// As [`PublishedSegments::taken_back`].
    pub taken_back: usize,
    /// As [`PublishedSegments::left`].
    pub left: Vec<LeftSegment>,
    /// How many consumers stored an offset at or past the cutover and go
    /// back to it.
    pub positions_moved_back: usize,
}

/// A batch of the retired cluster that the recovery does not take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedBatch {
    /// The object that holds its messages.
    pub object_id: FreshObjectId,
    /// Where its messages start in that object.
    pub position: u64,
    /// The offsets its proof binds it to, or that its writer claimed.
    pub offsets: Range<u64>,
    /// Why the plan leaves it out.
    pub reason: DropReason,
}

/// Why the recovery does not take a batch of the retired cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// A proof names it, and the proven range stopped below it.
    ProvenPastGap,
    /// Its proof does not rebuild the batch it names.
    InvalidProof,
    /// Its claim starts below the end of the proven range.
    OverlapsProven,
    /// A claim of a higher view, writer life or object takes one of its
    /// offsets.
    LostOverlap,
    /// The walk stopped below its claim.
    PastGap,
    /// Adoption of the batches no proof names is off.
    AdoptionOff,
    /// Two proofs bind one offset to different batches, or one proof
    /// crosses the floor, so no claim is adopted.
    ProofsConflict,
    /// Its row carries a producer that no batch header carries.
    InvalidProducer,
}

/// Why a recovery plan cannot be built, encoded or decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryPlanError {
    /// The manifest is of another partition than the plan.
    #[error("the manifest describes {found:?}, and the partition is {expected:?}")]
    ManifestOfAnotherPartition {
        /// The prefix of the plan's partition.
        expected: ObjectPrefix,
        /// The prefix the manifest names.
        found: ObjectPrefix,
    },
    /// The manifest of the prefix lists segments that are not keyed by both
    /// of their offsets.
    #[error("the manifest of {0:?} lists segments that are not long-term segments")]
    NotLongTermSegments(ObjectPrefix),
    /// The plan holds this many batches, more than
    /// `RECOVERY_PLAN_BATCHES_MAX`.
    #[error("the plan holds {0} batches, more than a plan takes")]
    TooManyBatches(usize),
    /// The plan is this many bytes, which its fields do not fill exactly, or
    /// the manifest it holds is this many bytes, too long for its `u32`
    /// length field.
    #[error("the plan is {0} bytes, too short for its fields")]
    Truncated(usize),
    /// The plan starts with this magic, which this build does not read.
    #[error("the plan starts with {0:#018x}, a version this build does not read")]
    UnsupportedVersion(u64),
    /// The stored CRC32C of the plan differs from the one of its bytes.
    #[error("the plan's checksum is {stored:#010x}, and its bytes hash to {computed:#010x}")]
    ChecksumMismatch {
        /// The CRC32C the plan carries.
        stored: u32,
        /// The CRC32C of the plan's bytes.
        computed: u32,
    },
    /// The manifest inside the plan does not decode.
    #[error("the plan's manifest does not decode: {0}")]
    Manifest(ManifestError),
    /// The batch at this offset does not start where the one before it ends,
    /// holds no message, belongs to another partition or does not decode.
    #[error("the plan's batch at offset {offset} does not continue the ones before it")]
    Batches {
        /// The base offset of the batch. For a batch that does not decode,
        /// the base offset of the batch before it, or 0 for the first.
        offset: u64,
    },
    /// The proven range ends at this offset, where no batch ends.
    #[error("the plan's proven range ends at {0}, which is not where a batch ends")]
    ProvenEnd(u64),
    /// The consumer positions do not decode, or one is at or past the
    /// cutover.
    #[error("the plan's consumer positions do not decode or pass its cutover")]
    Positions,
}

/// What one replica installs into its empty partition: see the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryPlan {
    /// The cluster whose objects the plan recovers.
    pub retired_cluster_uid: u128,
    /// The partition the plan is for.
    pub prefix: ObjectPrefix,
    /// The retired cluster's last manifest of the partition, with the
    /// segments [`take_leftover_segments`] added to it.
    pub manifest: Option<PartitionManifest>,
    /// One past the last offset that a proof names, at a batch boundary.
    pub proven_end: u64,
    /// The batches from the manifest's floor on, proven first, each starting
    /// where the one before it ends.
    pub batches: Vec<PlacedBatch>,
    /// The positions that consumers of the partition stored in the retired
    /// cluster, see [`PartitionRecovery::take_positions`].
    pub positions: BTreeMap<PositionHolder, GeoPosition>,
}

/// Why a partition does not install a recovery plan.
#[derive(Debug, thiserror::Error)]
pub enum RecoveryInstallError {
    /// The plan is for another partition.
    #[error("the plan is of {plan:?}, and the partition is {partition:?}")]
    OtherPartition {
        /// The prefix the plan names.
        plan: ObjectPrefix,
        /// The prefix of this partition.
        partition: ObjectPrefix,
    },
    /// The partition keeps no long-term log.
    #[error("the partition keeps no long-term log")]
    KeepsNoLongTermLog,
    /// The partition places its batches, and the plan is of a local log.
    #[error("the partition places its batches, and the plan is of a local log")]
    PlacesBatches,
    /// The plan of a `geo_link` partition cannot be installed.
    #[error("the plan of a geo_link partition cannot be installed: {0}")]
    LinkPlan(String),
    /// The partition holds messages or applied an operation already.
    #[error("the partition holds messages or applied an operation already")]
    NotEmpty,
    /// The manifest's segments are no run of offsets that a long-term log
    /// takes.
    #[error("the manifest's segments are no run of offsets a long-term log takes")]
    LongTermLog,
    /// The partition cannot describe its empty state.
    #[error("the partition cannot describe its empty state: {0:?}")]
    Snapshot(PartitionTransferUnavailable),
    /// The plan's placed batches could not be staged.
    #[error("the plan's placed batches could not be staged: {0:?}")]
    Stage(SpillError),
    /// The state transfer install failed.
    #[error("the install failed: {0:?}")]
    Install(PartitionInstallError),
}

/// List every fresh object under the root of `layout` and decode the index
/// of each one that `retired_cluster_uid` wrote.
///
/// # Errors
/// The store's error for a listing or a read that failed. An object that
/// went between the listing and its read is skipped as [`SkipReason::Gone`].
pub async fn scan_fresh_objects<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    retired_cluster_uid: u128,
) -> Result<FreshScan, ObjectStoreError> {
    let prefix = layout.fresh_prefix();
    let mut scan = FreshScan::default();
    let mut continuation: Option<String> = None;
    loop {
        let request = ListRequest::new(&prefix);
        let request = continuation
            .as_deref()
            .map_or(request, |continuation| request.after(continuation));
        let page = store.list(&request).await?;
        for listed in &page.objects {
            let Some(object_id) = layout
                .parse_fresh_key(&listed.key)
                .map(FreshObjectId::from_raw)
            else {
                continue;
            };
            match read_index(store, &listed.key, object_id).await? {
                Ok(index) if index.header().cluster_uid == retired_cluster_uid => {
                    scan.insert(index);
                }
                Ok(index) => scan.skip(
                    object_id,
                    SkipReason::OtherCluster(index.header().cluster_uid),
                ),
                Err(reason) => scan.skip(object_id, reason),
            }
        }
        continuation = page.next;
        if continuation.is_none() {
            return Ok(scan);
        }
    }
}

/// The positions that the nodes of the cluster `origin` stored of its own logs.
///
/// Of each consumer it keeps the highest over the objects under the root of
/// `layout`. An object that does not decode is left out: no peer reads it
/// either.
///
/// # Errors
/// The store's error for a listing or a read that failed.
pub async fn read_own_positions<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    origin: &str,
) -> Result<BTreeMap<GeoLog, LogPositions>, ObjectStoreError> {
    let prefix = layout.positions_prefix();
    let mut logs: BTreeMap<GeoLog, LogPositions> = BTreeMap::new();
    let mut forgotten_by_log: BTreeMap<GeoLog, LogPositions> = BTreeMap::new();
    let mut continuation: Option<String> = None;
    loop {
        let request = ListRequest::new(&prefix);
        let request = continuation
            .as_deref()
            .map_or(request, |continuation| request.after(continuation));
        let page = store.list(&request).await?;
        for listed in &page.objects {
            let Some(key) = layout
                .parse_positions_key(&listed.key)
                .filter(|key| key.log.origin == origin)
            else {
                continue;
            };
            let max_len = iggy_object_store::MAX_POSITIONS_OBJECT_LEN as u64;
            let read = match store.get_range(&listed.key, 0..max_len + 1).await {
                Ok(read) => read,
                Err(
                    ObjectStoreError::NotFound { .. }
                    | ObjectStoreError::InvalidRange { start: 0, .. },
                ) => continue,
                Err(error) => return Err(error),
            };
            if read.size > max_len {
                warn!(
                    key = listed.key,
                    size = read.size,
                    limit = iggy_object_store::MAX_POSITIONS_OBJECT_LEN,
                    "an object of consumer positions of the retired cluster exceeds the size \
                     limit, so its consumers start from what the other objects and the peers hold"
                );
                continue;
            }
            let object = match PositionsObject::decode_under(&key, &read.bytes) {
                Ok(object) => object,
                Err(error) => {
                    warn!(
                        key = listed.key,
                        %error,
                        "an object of consumer positions of the retired cluster does not decode, \
                         so its consumers start from what the other objects and the peers hold"
                    );
                    continue;
                }
            };
            let log = logs.entry(key.log.clone()).or_default();
            for (partition_id, positions) in object.partitions {
                let partition = log.entry(partition_id).or_default();
                for (holder, position) in positions {
                    let _: &mut GeoPosition = partition
                        .entry(holder)
                        .and_modify(|held| *held = (*held).max(position))
                        .or_insert(position);
                }
            }
            if !object.forgotten.is_empty() {
                let forgotten_log = forgotten_by_log.entry(key.log).or_default();
                for (partition_id, forgotten) in object.forgotten {
                    let partition = forgotten_log.entry(partition_id).or_default();
                    for (holder, position) in forgotten {
                        let _: &mut GeoPosition = partition
                            .entry(holder)
                            .and_modify(|held| *held = (*held).max(position))
                            .or_insert(position);
                    }
                }
            }
        }
        continuation = page.next;
        if continuation.is_none() {
            for (geo_log, forgotten_partitions) in forgotten_by_log {
                let Some(log) = logs.get_mut(&geo_log) else {
                    continue;
                };
                for (partition_id, forgotten) in forgotten_partitions {
                    let Some(partition) = log.get_mut(&partition_id) else {
                        continue;
                    };
                    for (holder, position) in forgotten {
                        if let Some(held) = partition.get_mut(&holder)
                            && position > *held
                        {
                            *held = position;
                        }
                    }
                }
            }
            return Ok(logs);
        }
    }
}

/// The index of the object under `key`, read with one ranged read, or two
/// when the index is longer than the first.
async fn read_index<S: ObjectStore>(
    store: &S,
    key: &str,
    object_id: FreshObjectId,
) -> Result<Result<FreshIndex, SkipReason>, ObjectStoreError> {
    let mut range = 0..FRESH_INDEX_FIRST_READ;
    loop {
        let read = match store.get_range(key, range.clone()).await {
            Ok(read) => read,
            Err(ObjectStoreError::NotFound { .. }) => return Ok(Err(SkipReason::Gone)),
            Err(ObjectStoreError::InvalidRange { .. }) => {
                return Ok(Err(SkipReason::Unreadable(FreshObjectError::Incomplete {
                    have: 0,
                    need: range.end,
                })));
            }
            Err(error) => return Err(error),
        };
        match FreshIndex::decode(&read.bytes, object_id) {
            Err(FreshObjectError::Incomplete { need, .. })
                if need > range.end && need <= read.size =>
            {
                range = 0..need;
            }
            Ok(index) => return Ok(Ok(index)),
            Err(FreshObjectError::UnknownMagic(_)) => {
                return Ok(Err(SkipReason::NotSelfDescribing));
            }
            Err(error) => return Ok(Err(SkipReason::Unreadable(error))),
        }
    }
}

impl FreshScan {
    /// Take the index of an object of the retired cluster.
    pub fn insert(&mut self, index: FreshIndex) {
        let _: Option<FreshIndex> = self.indexes.insert(index.header().object_id, index);
    }

    pub(crate) fn skip(&mut self, object_id: FreshObjectId, reason: SkipReason) {
        self.skipped.push(SkippedObject { object_id, reason });
    }

    /// The objects taken, ascending by id.
    pub fn indexes(&self) -> impl Iterator<Item = &FreshIndex> {
        self.indexes.values()
    }

    /// The objects the scan did not take, in the order of the listing.
    #[must_use]
    pub fn skipped(&self) -> &[SkippedObject] {
        &self.skipped
    }

    /// Each object that holds a directory row of `namespace` of revision
    /// `created_revision`, with that row.
    fn rows_of(
        &self,
        namespace: u64,
        created_revision: u64,
    ) -> impl Iterator<Item = (&FreshIndex, &FreshDirectoryRow)> {
        self.indexes.values().filter_map(move |index| {
            index
                .partition(namespace)
                .filter(|row| row.created_revision == created_revision)
                .map(|row| (index, row))
        })
    }
}

/// What the store gives back of the partition `prefix`, whose `published`
/// segments [`take_leftover_segments`] found: see the module docs.
///
/// # Errors
/// [`RecoveryPlanError::ManifestOfAnotherPartition`] for a manifest of
/// another prefix, and [`RecoveryPlanError::NotLongTermSegments`] for one
/// whose segments are keyed by their first offset alone, as those of a
/// tiered topic are.
pub fn plan_partition(
    retired_cluster_uid: u128,
    prefix: ObjectPrefix,
    published: PublishedSegments,
    scan: &FreshScan,
    adopt_unproven: bool,
) -> Result<PartitionRecovery, RecoveryPlanError> {
    let PublishedSegments {
        manifest,
        taken_back,
        left,
    } = published;
    if let Some(manifest) = &manifest {
        if manifest.prefix != prefix {
            return Err(RecoveryPlanError::ManifestOfAnotherPartition {
                expected: prefix,
                found: manifest.prefix,
            });
        }
        if !manifest.segments.is_empty() && !manifest.segments_keyed_by_both_offsets {
            return Err(RecoveryPlanError::NotLongTermSegments(prefix));
        }
    }
    let namespace = namespace_of(&prefix);
    let published_end = manifest
        .as_ref()
        .and_then(|manifest| manifest.floor)
        .map_or(0, |floor| floor.saturating_add(1));
    let mut dropped = Vec::new();
    let proofs = ProvenRows::collect(scan, namespace, prefix.created_revision, published_end);
    dropped.extend(proofs.invalid.iter().cloned());
    let walk = proofs.walk(published_end);
    dropped.extend(walk.past_gap);
    let proven_end = walk.end;
    let mut batches = walk.batches;
    let candidates = Candidates::collect(scan, namespace, prefix.created_revision, &proofs.named);
    let previous_timestamp = batches
        .last()
        .map(|batch| batch.header.base_timestamp)
        .or_else(|| {
            manifest
                .as_ref()
                .and_then(|manifest| manifest.segments.last())
                .map(|segment| segment.max_timestamp)
        })
        .unwrap_or(0);
    let blocked = if walk.conflict_at.is_some() {
        Some(DropReason::ProofsConflict)
    } else if adopt_unproven {
        None
    } else {
        Some(DropReason::AdoptionOff)
    };
    let adopted = candidates.adopt(proven_end, previous_timestamp, blocked, &mut dropped);
    batches.extend(adopted);
    Ok(PartitionRecovery {
        plan: RecoveryPlan {
            retired_cluster_uid,
            prefix,
            manifest,
            proven_end,
            batches,
            positions: BTreeMap::new(),
        },
        dropped,
        conflict_at: walk.conflict_at,
        taken_back,
        left,
        positions_moved_back: 0,
    })
}

/// The valid proofs of one partition above the floor, by the offset they
/// bind, and every batch a proof names at any offset.
struct ProvenRows {
    rows: BTreeMap<u64, (FreshProofRow, PlacedBatch)>,
    /// Offsets two valid proofs bind to different batches.
    conflicts: BTreeSet<u64>,
    /// `(object, position)` of every batch a proof of the partition names,
    /// valid or not.
    named: HashSet<(FreshObjectId, u64)>,
    invalid: Vec<DroppedBatch>,
}

/// Where the walk of the proven batches from the floor stopped.
struct ProvenWalk {
    end: u64,
    batches: Vec<PlacedBatch>,
    past_gap: Vec<DroppedBatch>,
    conflict_at: Option<u64>,
}

impl ProvenRows {
    fn collect(
        scan: &FreshScan,
        namespace: u64,
        created_revision: u64,
        published_end: u64,
    ) -> Self {
        let mut proven = Self {
            rows: BTreeMap::new(),
            conflicts: BTreeSet::new(),
            named: HashSet::new(),
            invalid: Vec::new(),
        };
        // Whether a valid proof starts at or below the floor and reaches
        // above it. Its published part came back from the manifest, so it
        // installs no batch, but the published segments end at the floor,
        // inside the batch it proves, so the offsets above the floor that it
        // binds are disputed whether or not another proof binds them.
        let mut crosses_floor = false;
        for (index, row) in scan.rows_of(namespace, created_revision) {
            for proof in index.proofs_of(row) {
                let _: bool = proven.named.insert((proof.object_id, proof.position));
                // Published offsets come back from the manifest, so a proof
                // that starts below the floor installs nothing above it, but
                // one that crosses the floor still binds the offsets above it.
                if proof.base_offset < published_end {
                    if !crosses_floor && proof.end_offset().is_some_and(|end| end > published_end) {
                        crosses_floor = scan
                            .indexes
                            .get(&proof.object_id)
                            .and_then(|source| ProvenBatch::find(proof, row, source).ok())
                            .and_then(|found| PlacedBatch::try_from(found).ok())
                            .is_some();
                    }
                    continue;
                }
                let rebuilt = scan
                    .indexes
                    .get(&proof.object_id)
                    .and_then(|source| ProvenBatch::find(proof, row, source).ok())
                    .and_then(|found| PlacedBatch::try_from(found).ok());
                let Some(placed) = rebuilt else {
                    proven.invalid.push(DroppedBatch {
                        object_id: proof.object_id,
                        position: proof.position,
                        offsets: proven_offsets(proof),
                        reason: DropReason::InvalidProof,
                    });
                    continue;
                };
                match proven.rows.get(&proof.base_offset) {
                    None => {
                        let _: Option<(FreshProofRow, PlacedBatch)> =
                            proven.rows.insert(proof.base_offset, (*proof, placed));
                    }
                    // Every object of a primary carries the proofs it has not
                    // seen stored yet, so a proof repeats.
                    Some((known, _)) if known == proof => {}
                    Some(_) => {
                        let _: bool = proven.conflicts.insert(proof.base_offset);
                    }
                }
            }
        }
        // The walk from the floor then stops at once, and adoption is
        // blocked, even where no proof starts above the floor.
        if crosses_floor {
            let _: bool = proven.conflicts.insert(published_end);
        }
        // Two valid proofs can also bind one offset to different batches
        // without sharing a base offset: an earlier proof reaches above the
        // base offset of a later one. Record that base offset, the first the
        // two bind in common, so the walk stops below it.
        let mut reach: Option<u64> = None;
        let mut overlaps = Vec::new();
        for (&base_offset, (proof, _)) in &proven.rows {
            if reach.is_some_and(|reach| reach > base_offset) {
                overlaps.push(base_offset);
            }
            if let Some(end) = proof.end_offset() {
                reach = Some(reach.map_or(end, |reach| reach.max(end)));
            }
        }
        proven.conflicts.extend(overlaps);
        proven
    }

    /// The proven batches from `published_end` on without a gap, and the
    /// proven ones past where they stop.
    fn walk(&self, published_end: u64) -> ProvenWalk {
        let mut next = published_end;
        let mut batches = Vec::new();
        let mut conflict_at = None;
        while let Some((proof, placed)) = self.rows.get(&next) {
            let Some(end) = proof.end_offset() else {
                break;
            };
            // Stop below the first offset two valid proofs bind to different
            // batches. The batch that holds it is not proven, so it and the
            // batches above it are left for the report.
            if let Some(&offset) = self.conflicts.range(next..end).next() {
                conflict_at = Some(offset);
                break;
            }
            batches.push(*placed);
            next = end;
        }
        // A gap, or the end of the proofs, can stop the walk below a conflict
        // the collected set still holds. Report the earliest conflict at or
        // above where the walk stopped, so recovery blocks adoption below it
        // even though no proven batch reached it.
        if conflict_at.is_none() {
            conflict_at = self.conflicts.range(next..).next().copied();
        }
        let past_gap = self
            .rows
            .range(next..)
            .map(|(_, (proof, _))| DroppedBatch {
                object_id: proof.object_id,
                position: proof.position,
                offsets: proven_offsets(proof),
                reason: DropReason::ProvenPastGap,
            })
            .collect();
        ProvenWalk {
            end: next,
            batches,
            past_gap,
            conflict_at,
        }
    }
}

fn proven_offsets(proof: &FreshProofRow) -> Range<u64> {
    proof.base_offset..proof.end_offset().unwrap_or(u64::MAX)
}

/// The batches of one partition that no proof names, with the offsets their
/// writer claimed.
struct Candidates<'a> {
    claims: Vec<Candidate<'a>>,
}

#[derive(Clone)]
struct Candidate<'a> {
    object_id: FreshObjectId,
    position: u64,
    offsets: Range<u64>,
    view: u32,
    sealed_at: u64,
    row: &'a FreshDirectoryRow,
    batch: &'a FreshBatchRow,
}

impl Candidate<'_> {
    /// The order of two claims on one offset: the higher view first, then
    /// the later writer life, then the later object of that life. The id
    /// and the position after those only make the order total.
    fn rank(&self) -> (u32, u64, u64, u128, u64) {
        let id = self.object_id.get();
        let started_at = u64::try_from(id >> 64).unwrap_or(u64::MAX);
        let sequence = u64::try_from(id & u128::from(FreshObjectId::SEQUENCE_MAX)).unwrap_or(0);
        (self.view, started_at, sequence, id, self.position)
    }

    fn dropped(&self, reason: DropReason) -> DroppedBatch {
        DroppedBatch {
            object_id: self.object_id,
            position: self.position,
            offsets: self.offsets.clone(),
            reason,
        }
    }
}

impl<'a> Candidates<'a> {
    fn collect(
        scan: &'a FreshScan,
        namespace: u64,
        created_revision: u64,
        named: &HashSet<(FreshObjectId, u64)>,
    ) -> Self {
        let mut claims = Vec::new();
        for (index, row) in scan.rows_of(namespace, created_revision) {
            let header = index.header();
            let mut start = row.claimed_first_offset;
            for (position, batch) in index.batches_of(row) {
                let end = start.saturating_add(u64::from(batch.message_count));
                if !named.contains(&(header.object_id, position)) {
                    claims.push(Candidate {
                        object_id: header.object_id,
                        position,
                        offsets: start..end,
                        view: row.view,
                        sealed_at: header.sealed_at,
                        row,
                        batch,
                    });
                }
                start = end;
            }
        }
        Self { claims }
    }

    /// The claims adopted from `proven_end` on, unless `blocked` names why
    /// none is. `previous_timestamp` is the timestamp of the batch below
    /// `proven_end`. What is not adopted goes to `dropped`.
    fn adopt(
        self,
        proven_end: u64,
        previous_timestamp: u64,
        blocked: Option<DropReason>,
        dropped: &mut Vec<DroppedBatch>,
    ) -> Vec<PlacedBatch> {
        // Only the claims above the proven range are candidates.
        let mut eligible: Vec<Candidate<'_>> = Vec::with_capacity(self.claims.len());
        for claim in self.claims {
            if claim.offsets.end <= proven_end {
                continue;
            }
            if claim.offsets.start < proven_end {
                dropped.push(claim.dropped(DropReason::OverlapsProven));
            } else if let Some(reason) = blocked {
                dropped.push(claim.dropped(reason));
            } else {
                eligible.push(claim);
            }
        }
        eligible.sort_by_key(|claim| std::cmp::Reverse(claim.rank()));
        // Each claim against every higher-ranked one: a claim that shares an
        // offset with one loses whole, and still takes its offsets from the
        // claims below it.
        let mut taken = Claimed::default();
        let mut whole = BTreeMap::new();
        for claim in eligible {
            let offsets = claim.offsets.clone();
            if taken.overlaps(&offsets) {
                dropped.push(claim.dropped(DropReason::LostOverlap));
            } else {
                let _: Option<Candidate<'_>> = whole.insert(offsets.start, claim);
            }
            taken.add(offsets);
        }
        let mut adopted = Vec::new();
        let mut next = proven_end;
        let mut timestamp = previous_timestamp;
        while let Some(claim) = whole.remove(&next) {
            timestamp = timestamp.saturating_add(1).max(claim.sealed_at);
            let Some(placed) = placed_batch(
                claim.row,
                claim.batch,
                claim.object_id,
                claim.position,
                next,
                timestamp,
            ) else {
                dropped.push(claim.dropped(DropReason::InvalidProducer));
                break;
            };
            adopted.push(placed);
            next = claim.offsets.end;
        }
        dropped.extend(
            whole
                .into_values()
                .map(|claim| claim.dropped(DropReason::PastGap)),
        );
        adopted
    }
}

/// The offsets that the claims taken so far hold, merged into disjoint
/// ranges keyed by their start.
#[derive(Default)]
struct Claimed {
    ranges: BTreeMap<u64, u64>,
}

impl Claimed {
    fn overlaps(&self, offsets: &Range<u64>) -> bool {
        self.ranges
            .range(..offsets.end)
            .next_back()
            .is_some_and(|(_, end)| *end > offsets.start)
    }

    fn add(&mut self, offsets: Range<u64>) {
        let (mut start, mut end) = (offsets.start, offsets.end);
        let touching: Vec<(u64, u64)> = self
            .ranges
            .range(..=end)
            .rev()
            .take_while(|(_, other_end)| **other_end >= start)
            .map(|(other_start, other_end)| (*other_start, *other_end))
            .collect();
        for (other_start, other_end) in touching {
            let _: Option<u64> = self.ranges.remove(&other_start);
            start = start.min(other_start);
            end = end.max(other_end);
        }
        let _: Option<u64> = self.ranges.insert(start, end);
    }
}

/// The placed batch of the batch row `batch` under `row`, whose messages
/// start at `position` of `object_id`, committed at `base_offset` and
/// `base_timestamp`. `None` for a producer that no batch header carries.
fn placed_batch(
    row: &FreshDirectoryRow,
    batch: &FreshBatchRow,
    object_id: FreshObjectId,
    position: u64,
    base_offset: u64,
    base_timestamp: u64,
) -> Option<PlacedBatch> {
    let producer = match batch.producer {
        Some(producer) => Some(BatchProducer::new(
            producer.producer_id,
            producer.epoch,
            producer.base_sequence,
        )?),
        None => None,
    };
    let length = u64::from(batch.blob_length);
    Some(PlacedBatch::new(
        BatchHeader {
            partition_id: IggyNamespace::from_raw(row.namespace).partition_id() as u64,
            base_offset,
            base_timestamp,
            origin_timestamp: batch.origin_timestamp,
            batch_length: BATCH_HEADER_SIZE as u64 + length,
            batch_checksum: 0,
            message_count: batch.message_count,
            producer,
            linked: None,
        },
        Placement {
            object_id: object_id.get(),
            position,
            length,
            blob_checksum: batch.blob_checksum,
            proven_below: row.proven_below,
        },
    ))
}

fn namespace_of(prefix: &ObjectPrefix) -> u64 {
    let id = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
    IggyNamespace::new(
        id(prefix.stream_id),
        id(prefix.topic_id),
        id(prefix.partition_id),
    )
    .inner()
}

impl PartitionRecovery {
    /// Give the partition `positions`, those its consumers stored in the
    /// retired cluster.
    ///
    /// The rebuilt partition gives the offsets from the cutover on to other
    /// messages. So a native consumer or group that stored `cutover` or above
    /// goes back to the last offset below the cutover, one reset higher, while
    /// an external group (Kafka, which stores the next offset to read) keeps
    /// `cutover` itself and moves anything above `cutover` back to `cutover`,
    /// one reset higher.
    pub fn take_positions(&mut self, mut positions: BTreeMap<PositionHolder, GeoPosition>) {
        cap_positions_per_kind(&mut positions);
        let cutover = self.plan.cutover();
        self.positions_moved_back = 0;
        for (holder, position) in &mut positions {
            if is_past_cutover(holder, *position, cutover) {
                *position = GeoPosition {
                    reset: position.reset.saturating_add(1),
                    value: cutover_value(holder, cutover),
                };
                self.positions_moved_back += 1;
            }
        }
        self.plan.positions = positions;
    }

    /// How many of the plan's batches proofs name.
    #[must_use]
    pub fn proven_batches(&self) -> usize {
        self.plan
            .batches
            .iter()
            .take_while(|batch| batch.header.base_offset < self.plan.proven_end)
            .count()
    }

    /// How many of the plan's batches only their claims place.
    #[must_use]
    pub fn adopted_batches(&self) -> usize {
        self.plan.batches.len() - self.proven_batches()
    }
}

impl RecoveryPlan {
    /// One past the last offset of the manifest, where the plan's batches
    /// start.
    #[must_use]
    pub fn published_end(&self) -> u64 {
        self.manifest
            .as_ref()
            .and_then(|manifest| manifest.floor)
            .map_or(0, |floor| floor.saturating_add(1))
    }

    /// One past the last offset the plan takes: where the rebuilt
    /// partition's next batch starts.
    #[must_use]
    pub fn cutover(&self) -> u64 {
        self.batches.last().map_or_else(
            || self.published_end(),
            |batch| {
                batch
                    .header
                    .base_offset
                    .saturating_add(u64::from(batch.header.message_count))
            },
        )
    }

    /// Whether the plan gives the partition anything: a segment, a batch or
    /// a consumer position.
    #[must_use]
    pub fn holds_anything(&self) -> bool {
        self.cutover() > 0
            || !self.positions.is_empty()
            || self
                .manifest
                .as_ref()
                .is_some_and(|manifest| !manifest.segments.is_empty())
    }

    /// `magic u64 "IGGYRPL1" | retired_cluster_uid u128 | stream_id u64 |
    /// topic_id u64 | partition_id u64 | created_revision u64 | proven_end
    /// u64 | manifest length u32 | manifest | batch count u32 | placed
    /// batches | crc32c u32`, little-endian. A manifest length of zero is no
    /// manifest. A plan with positions starts with `"IGGYRPL2"` and holds
    /// them after the batches, as [`GeoPositions`] snapshots its entries.
    ///
    /// # Errors
    /// What [`Self::decode`] would refuse of these fields.
    pub fn encode(&self) -> Result<Vec<u8>, RecoveryPlanError> {
        self.check()?;
        let manifest = self
            .manifest
            .as_ref()
            .map_or_else(Vec::new, PartitionManifest::encode);
        let positions =
            (!self.positions.is_empty()).then(|| GeoPositions::unbound(&self.positions));
        let positions_len = positions
            .as_ref()
            .map_or(0, PartitionStateMachine::snapshot_size);
        let mut bytes = Vec::with_capacity(
            PLAN_HEADER_LEN
                + 4
                + manifest.len()
                + 4
                + self.batches.len() * PLACED_BATCH_SIZE
                + positions_len
                + PLAN_CHECKSUM_LEN,
        );
        let magic = if positions.is_none() {
            PLAN_MAGIC
        } else {
            PLAN_WITH_POSITIONS_MAGIC
        };
        bytes.extend_from_slice(&magic.to_le_bytes());
        bytes.extend_from_slice(&self.retired_cluster_uid.to_le_bytes());
        for value in [
            self.prefix.stream_id,
            self.prefix.topic_id,
            self.prefix.partition_id,
            self.prefix.created_revision,
            self.proven_end,
        ] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        let manifest_len = u32::try_from(manifest.len())
            .map_err(|_| RecoveryPlanError::Truncated(manifest.len()))?;
        bytes.extend_from_slice(&manifest_len.to_le_bytes());
        bytes.extend_from_slice(&manifest);
        let count = u32::try_from(self.batches.len())
            .map_err(|_| RecoveryPlanError::TooManyBatches(self.batches.len()))?;
        bytes.extend_from_slice(&count.to_le_bytes());
        for batch in &self.batches {
            let start = bytes.len();
            bytes.resize(start + PLACED_BATCH_SIZE, 0);
            batch.encode_into(&mut bytes[start..]);
        }
        if let Some(positions) = positions {
            positions.snapshot_into(&mut bytes);
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    /// # Errors
    /// See [`RecoveryPlanError`]. A plan that fails here must not be used in
    /// part.
    pub fn decode(encoded: &[u8]) -> Result<Self, RecoveryPlanError> {
        let truncated = || RecoveryPlanError::Truncated(encoded.len());
        let (body, checksum) = encoded
            .split_last_chunk::<PLAN_CHECKSUM_LEN>()
            .ok_or_else(truncated)?;
        let mut fields = PlanFields(body);
        let magic = fields.u64().ok_or_else(truncated)?;
        if magic != PLAN_MAGIC && magic != PLAN_WITH_POSITIONS_MAGIC {
            return Err(RecoveryPlanError::UnsupportedVersion(magic));
        }
        let stored = u32::from_le_bytes(*checksum);
        let computed = crc32c::crc32c(body);
        if stored != computed {
            return Err(RecoveryPlanError::ChecksumMismatch { stored, computed });
        }
        let retired_cluster_uid = fields.u128().ok_or_else(truncated)?;
        let prefix = ObjectPrefix {
            stream_id: fields.u64().ok_or_else(truncated)?,
            topic_id: fields.u64().ok_or_else(truncated)?,
            partition_id: fields.u64().ok_or_else(truncated)?,
            created_revision: fields.u64().ok_or_else(truncated)?,
        };
        let proven_end = fields.u64().ok_or_else(truncated)?;
        let manifest_len = fields.u32().ok_or_else(truncated)?;
        let manifest = fields
            .take(usize::try_from(manifest_len).unwrap_or(usize::MAX))
            .ok_or_else(truncated)?;
        let manifest = (!manifest.is_empty())
            .then(|| PartitionManifest::decode(manifest))
            .transpose()
            .map_err(RecoveryPlanError::Manifest)?;
        let count = usize::try_from(fields.u32().ok_or_else(truncated)?).unwrap_or(usize::MAX);
        if count > RECOVERY_PLAN_BATCHES_MAX {
            return Err(RecoveryPlanError::TooManyBatches(count));
        }
        let batches_len = count.checked_mul(PLACED_BATCH_SIZE).ok_or_else(truncated)?;
        let batches = fields.take(batches_len).ok_or_else(truncated)?;
        let mut positions = GeoPositions::default();
        if magic == PLAN_WITH_POSITIONS_MAGIC {
            positions
                .restore(fields.0)
                .map_err(|_| RecoveryPlanError::Positions)?;
        } else if !fields.0.is_empty() {
            return Err(truncated());
        }
        let mut decoded = Vec::with_capacity(count);
        for bytes in batches.as_chunks::<PLACED_BATCH_SIZE>().0 {
            let offset = decoded
                .last()
                .map_or(0, |batch: &PlacedBatch| batch.header.base_offset);
            decoded.push(
                PlacedBatch::decode(bytes).map_err(|_| RecoveryPlanError::Batches { offset })?,
            );
        }
        let plan = Self {
            retired_cluster_uid,
            prefix,
            manifest,
            proven_end,
            batches: decoded,
            positions: positions
                .entries()
                .iter()
                .map(|(holder, entry)| (holder.clone(), entry.position))
                .collect(),
        };
        plan.check()?;
        Ok(plan)
    }

    /// Store the plan of the recovery by `successor_cluster_uid` under its
    /// key, over any object there. The recovery stores it before the rebuilt cluster owns the root, and builds the
    /// same plan from the same store when it runs again.
    ///
    /// # Errors
    /// The refusals of [`Self::encode`] as
    /// [`ObjectStoreError::InvalidRequest`], and any error of the put.
    pub async fn store<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        successor_cluster_uid: u128,
    ) -> Result<(), ObjectStoreError> {
        let bytes = self
            .encode()
            .map_err(|error| ObjectStoreError::InvalidRequest(error.to_string()))?;
        let options = PutOptions {
            mode: PutMode::Overwrite,
            metadata: UserMetadata::default(),
            crc32c: Some(crc32c::crc32c(&bytes)),
            ..PutOptions::default()
        };
        store
            .put(
                &layout.recovery_plan_key(successor_cluster_uid, &self.prefix),
                PutBody::from_bytes(Bytes::from(bytes)),
                &options,
            )
            .await
            .map(drop)
    }

    /// The plan of `prefix` that `successor_cluster_uid` stored in its
    /// recovery of `retired_cluster_uid`, `None` when it stored none.
    ///
    /// # Errors
    /// Any error of the read but a missing object, and a plan that does not
    /// decode or names another partition as
    /// [`ObjectStoreError::Malformed`].
    pub async fn read<S: ObjectStore>(
        store: &S,
        layout: &KeyLayout,
        (successor_cluster_uid, retired_cluster_uid): (u128, u128),
        prefix: &ObjectPrefix,
    ) -> Result<Option<Self>, ObjectStoreError> {
        let key = layout.recovery_plan_key(successor_cluster_uid, prefix);
        let size = match store.head(&key).await {
            Ok(head) => head.size,
            Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        let read = match store.get_range(&key, 0..size).await {
            Ok(read) => read,
            Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        match Self::decode(&read.bytes) {
            Ok(plan)
                if plan.prefix == *prefix && plan.retired_cluster_uid == retired_cluster_uid =>
            {
                Ok(Some(plan))
            }
            Ok(plan) => Err(ObjectStoreError::Malformed(format!(
                "the recovery plan under {key} is of {:?}",
                plan.prefix
            ))),
            Err(error) => Err(ObjectStoreError::Malformed(format!(
                "the recovery plan under {key} does not decode: {error}"
            ))),
        }
    }

    fn check(&self) -> Result<(), RecoveryPlanError> {
        if self.batches.len() > RECOVERY_PLAN_BATCHES_MAX {
            return Err(RecoveryPlanError::TooManyBatches(self.batches.len()));
        }
        if let Some(manifest) = &self.manifest {
            if manifest.prefix != self.prefix {
                return Err(RecoveryPlanError::ManifestOfAnotherPartition {
                    expected: self.prefix,
                    found: manifest.prefix,
                });
            }
            if !manifest.segments.is_empty() && !manifest.segments_keyed_by_both_offsets {
                return Err(RecoveryPlanError::NotLongTermSegments(self.prefix));
            }
        }
        let partition_id = self.prefix.partition_id;
        let mut next = self.published_end();
        let mut proven_at_boundary = self.proven_end == next;
        for batch in &self.batches {
            let header = &batch.header;
            if header.base_offset != next
                || header.message_count == 0
                || header.partition_id != partition_id
            {
                return Err(RecoveryPlanError::Batches {
                    offset: header.base_offset,
                });
            }
            next = next.saturating_add(u64::from(header.message_count));
            proven_at_boundary |= self.proven_end == next;
        }
        if !proven_at_boundary {
            return Err(RecoveryPlanError::ProvenEnd(self.proven_end));
        }
        if self
            .positions
            .iter()
            .any(|(holder, position)| is_past_cutover(holder, *position, next))
            || ConsumerKind::ALL.into_iter().any(|kind| {
                self.positions
                    .keys()
                    .filter(|holder| offset_kind(holder) == kind)
                    .count()
                    > GEO_POSITIONS_PER_KIND_MAX
            })
        {
            return Err(RecoveryPlanError::Positions);
        }
        Ok(())
    }
}

/// Reads fields off the front of a plan whose checksum matched.
struct PlanFields<'a>(&'a [u8]);

impl<'a> PlanFields<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (field, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(field)
    }

    fn u128(&mut self) -> Option<u128> {
        self.take(16)?.try_into().ok().map(u128::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.take(8)?.try_into().ok().map(u64::from_le_bytes)
    }

    fn u32(&mut self) -> Option<u32> {
        self.take(4)?.try_into().ok().map(u32::from_le_bytes)
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Install `plan` into this partition, which must be built and empty and
    /// not yet serve any frame. Every replica installs the same plan, so the
    /// group starts from the same state at op 0: the manifest's segments as
    /// the long-term log, the plan's batches as committed placed batches, the
    /// producers those batches name, the consumer positions, and the next
    /// offset at the plan's cutover.
    ///
    /// # Errors
    /// See [`RecoveryInstallError`].
    pub async fn install_recovery_plan(
        &mut self,
        config: &PartitionsConfig,
        plan: &RecoveryPlan,
    ) -> Result<(), RecoveryInstallError> {
        let own = object_prefix(self.namespace(), self.created_revision());
        if plan.prefix != own {
            return Err(RecoveryInstallError::OtherPartition {
                plan: plan.prefix,
                partition: own,
            });
        }
        if !self.keeps_long_term_log() {
            return Err(RecoveryInstallError::KeepsNoLongTermLog);
        }
        if self.offset_space.append_live
            || self.offset_space.committed_seeded
            || self.consensus().commit_min() > 0
        {
            return Err(RecoveryInstallError::NotEmpty);
        }
        let mut offsets = self
            .offsets_wire_snapshot()
            .map_err(RecoveryInstallError::Snapshot)?;
        offsets.next_offset = plan.cutover();
        offsets.machines = machines_of(plan)?;
        offsets.producers = producers_of(&plan.batches);
        let mut staged = Vec::new();
        if !plan.batches.is_empty() {
            let mut body = vec![0; plan.batches.len() * PLACED_BATCH_SIZE];
            for (batch, bytes) in plan
                .batches
                .iter()
                .zip(body.as_chunks_mut::<PLACED_BATCH_SIZE>().0)
            {
                batch.encode_into(bytes);
            }
            let artifact =
                StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, plan.published_end(), &body);
            staged.push(
                self.spill_transfer_segment(&artifact, body, None)
                    .await
                    .map_err(RecoveryInstallError::Stage)?,
            );
        }
        let _: PartitionInstallOutcome = self
            .install_state_transfer(config, 0, staged, &offsets.encode_with_anchors(&[]))
            .await
            .map_err(RecoveryInstallError::Install)?;
        Ok(())
    }
}

/// The machines of a partition whose long-term log lists the plan's
/// manifest and whose consumers have its positions, at op 0. `None` for a
/// plan with neither.
fn machines_of(plan: &RecoveryPlan) -> Result<Option<StateMachineSnapshot>, RecoveryInstallError> {
    let mut long_term = Vec::new();
    let mut positions = Vec::new();
    let mut parts: Vec<(MachineId, &[u8])> = Vec::new();
    if let Some(manifest) = plan
        .manifest
        .as_ref()
        .filter(|manifest| !manifest.segments.is_empty())
    {
        LongTermLog::listing(&manifest.segments)
            .ok_or(RecoveryInstallError::LongTermLog)?
            .snapshot_into(&mut long_term);
        parts.push((LONG_TERM_LOG_MACHINE, &long_term));
    }
    if !plan.positions.is_empty() {
        GeoPositions::unbound(&plan.positions).snapshot_into(&mut positions);
        parts.push((GEO_POSITIONS_MACHINE, &positions));
    }
    Ok((!parts.is_empty()).then(|| StateMachineSnapshot::from_parts(0, &parts)))
}

/// Whether `position` of `holder` is past `cutover`, the partition's next
/// offset. Native consumers and groups store the last offset they read, so
/// `cutover` itself names a lost message; external groups (Kafka) store the
/// next offset to read, so `cutover` is caught up, including 0 on an empty
/// log.
const fn is_past_cutover(holder: &PositionHolder, position: GeoPosition, cutover: u64) -> bool {
    match (holder, position.value) {
        (PositionHolder::ExternalGroup(_), PositionValue::Offset(stored)) => stored > cutover,
        (_, PositionValue::Offset(stored)) => stored >= cutover,
        _ => false,
    }
}

/// The position value at `cutover` for `holder` when moving a position back.
const fn cutover_value(holder: &PositionHolder, cutover: u64) -> PositionValue {
    match holder {
        PositionHolder::ExternalGroup(_) => PositionValue::Offset(cutover),
        PositionHolder::Group(_) | PositionHolder::Consumer(_) => {
            PositionValue::of_offset(cutover.checked_sub(1))
        }
    }
}

/// Keep at most [`GEO_POSITIONS_PER_KIND_MAX`] holders of each kind when
/// merging the objects of several nodes of the retired cluster. Ended entries
/// leave first, then the lowest positions, so live consumers and those past
/// the cutover stay.
fn cap_positions_per_kind(positions: &mut BTreeMap<PositionHolder, GeoPosition>) {
    if positions.len() <= GEO_POSITIONS_PER_KIND_MAX {
        return;
    }
    for kind in ConsumerKind::ALL {
        let count = positions
            .keys()
            .filter(|holder| offset_kind(holder) == kind)
            .count();
        if count <= GEO_POSITIONS_PER_KIND_MAX {
            continue;
        }
        let mut by_drop_order: Vec<(bool, GeoPosition, PositionHolder)> = positions
            .iter()
            .filter(|(holder, _)| offset_kind(holder) == kind)
            .map(|(holder, position)| (!has_ended(holder, *position), *position, holder.clone()))
            .collect();
        by_drop_order.sort_unstable();
        for (_, _, holder) in by_drop_order
            .into_iter()
            .take(count - GEO_POSITIONS_PER_KIND_MAX)
        {
            let _: Option<GeoPosition> = positions.remove(&holder);
        }
    }
}

/// The producer table that committing `batches` in order leaves.
fn producers_of(batches: &[PlacedBatch]) -> Vec<(u64, crate::producer_state::ProducerEntry)> {
    let mut table = ProducerTable::from_entries(std::iter::empty());
    for batch in batches {
        if let Some(producer) = batch.header.producer {
            table.record(&StampedBatch {
                producer,
                message_count: batch.header.message_count,
                base_offset: batch.header.base_offset,
                timestamp: batch.header.base_timestamp,
            });
        }
    }
    table
        .entries()
        .map(|(producer_id, entry)| (producer_id, *entry))
        .collect()
}

#[cfg(test)]
mod tests;
