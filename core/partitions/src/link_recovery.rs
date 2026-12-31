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

//! What a cluster rebuilt on empty disks takes back of a `geo_link` partition
//! of the cluster that wrote its store before.
//!
//! The store holds the sealed segments the retired cluster uploaded, keyed
//! by their start offsets. The walk takes them from the first one, each
//! following the one before it or starting after a gap its metadata names,
//! and stops at the first that does not: the store's end. The shadow topics
//! of the linked peers hold what the retired cluster committed past it, the
//! tail, with the origin's offsets and timestamps. The recovery reads the
//! tail from the peer that holds the most and stores it in pages that the
//! plan names, so neither the recovery nor an install holds more than one
//! page of it, whatever its size. The plan and its pages are under the
//! recovering cluster's own prefix, see [`KeyLayout::recovered_prefix`], and
//! the pages of each attempt under keys of their own.
//!
//! Every replica installs the same plan at op 0: the walked segments as
//! remote segments of the chain, the tiered floor at the store's end, and
//! the tail as local segments, so the group starts from one state.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use consensus::StateArtifact;
use consensus::state_manifest::artifact_kind;
use futures::{StreamExt, stream};
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader, decode_batch_slice};
use iggy_binary_protocol::linked::carries_linked_flags;
use iggy_object_store::{
    KeyLayout, MAX_KEYS_PER_REQUEST, ObjectMeta, ObjectPrefix, ObjectStore, ObjectStoreError,
    PutBody, PutMode, PutOptions, SegmentKey, SegmentMetadata, SegmentObject, UserMetadata,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;

use crate::IggyPartition;
use crate::chain_rebuild::{StoredLog, head_log};
use crate::object_delete::{ListedSegment, list_incarnation};
use crate::origin_recovery::{RecoveryInstallError, RecoveryPlan};
use crate::producer_state::{ProducerTable, StampedBatch};
use crate::segment_chain::{
    Chain, ChainRecord, HashSource, RECORD_SIZE, SegmentRecord, object_prefix,
};
use crate::state_machine::StateMachineSnapshot;
use crate::state_transfer::PartitionInstallOutcome;
use crate::tiered_floor::TIERED_FLOOR_MACHINE;
use crate::types::PartitionsConfig;

/// The most bytes of one tail page, but for a page of one larger batch.
pub const LINK_RECOVERY_TAIL_PAGE_BYTES: usize = 16 * 1024 * 1024;

/// The most tail pages one plan lists: 16 TiB of tail.
pub const LINK_RECOVERY_TAIL_PAGES_MAX: usize = 1024 * 1024;

/// The most segments one plan lists.
pub const LINK_RECOVERY_SEGMENTS_MAX: usize = 1024 * 1024;

const LINK_PLAN_MAGIC: u64 = u64::from_le_bytes(*b"IGGYLRP4");
const LINK_PLAN_HEADER_LEN: usize = 8 + 16 + 16 + 5 * 8 + 4;
const LINK_PLAN_CHECKSUM_LEN: usize = 4;

/// HEADs of `.log` objects one walk has in flight at once.
const STORE_WALK_HEADS: usize = 16;

/// How often a recovery sends the HEAD of a segment it needs, the first one
/// included, before it fails.
const STORE_WALK_HEAD_ATTEMPTS: u32 = 4;

/// The pause before the second HEAD of a segment, doubled before each one
/// after it.
const STORE_WALK_HEAD_BACKOFF: Duration = Duration::from_millis(100);

/// What one replica installs into its empty `geo_link` partition: see the
/// module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkRecoveryPlan {
    /// The cluster whose objects the plan recovers.
    pub retired_cluster_uid: u128,
    /// The attempt of the recovery that stored the tail pages, which their
    /// keys name.
    pub attempt: u128,
    /// The partition the plan is for.
    pub prefix: ObjectPrefix,
    /// The committed trim point of the partition's manifest: retention
    /// removed every offset at or below it.
    pub trim_point: Option<u64>,
    /// The segments the store holds above the trim point, in offset order.
    pub segments: Vec<SegmentRecord>,
    /// The pages of the batches from the store's end on, back to back, as
    /// the retired cluster committed them. Each page is an object of its own,
    /// see [`KeyLayout::recovery_tail_key`].
    pub tail: Vec<TailPage>,
}

/// Why the bytes of a stored [`LinkRecoveryPlan`] do not decode to a plan.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LinkRecoveryPlanError {
    /// The plan is too short for its fields.
    #[error("the plan is {0} bytes, too short for its fields")]
    Truncated(usize),
    /// The plan starts with a version this build does not read.
    #[error("the plan starts with {0:#018x}, a version this build does not read")]
    UnsupportedVersion(u64),
    /// The plan's bytes do not hash to its stored checksum.
    #[error("the plan's checksum is {stored:#010x}, and its bytes hash to {computed:#010x}")]
    ChecksumMismatch {
        /// The checksum the plan carries.
        stored: u32,
        /// The checksum of its bytes.
        computed: u32,
    },
    /// The plan lists more segments than a plan takes.
    #[error("the plan lists {0} segments, more than a plan takes")]
    TooManySegments(usize),
    /// The plan lists more tail pages than a plan takes.
    #[error("the plan lists {0} tail pages, more than a plan takes")]
    TooManyPages(usize),
    /// A segment of the plan is not one the walk takes.
    #[error("the plan's segment at offset {0} is not one the walk takes")]
    Segment(u64),
    /// A tail batch of the plan does not continue the log.
    #[error("the plan's tail batch at offset {offset} does not continue the log: {reason}")]
    Tail {
        /// The first offset of the batch.
        offset: u64,
        /// What does not continue.
        reason: String,
    },
}

/// Why the walk of the store stopped before a segment it lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    /// The store lists no `.log` or no `.index` object of the segment.
    Incomplete,
    /// The object went between the listing and its HEAD.
    Gone,
    /// The HEAD failed.
    Unreadable(String),
    /// The object carries no segment metadata this build reads, or metadata
    /// of another segment.
    Metadata(String),
    /// The store keeps no CRC32C of the object, which a remote segment needs.
    NoChecksum,
    /// The segment starts above the end of the one before it, and its
    /// metadata does not say that the log continues there after a gap.
    Hole {
        /// The end offset of the segment before it.
        previous_end: u64,
    },
    /// The segment starts at or below the end of the one before it.
    Overlap {
        /// The end offset of the segment before it.
        previous_end: u64,
    },
}

/// The segments a walk of the store took, and the first it did not take.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreWalk {
    /// The trim point the walk started above.
    pub trim_point: Option<u64>,
    /// The segments the walk took, in offset order.
    pub segments: Vec<SegmentRecord>,
    /// The start offset of the first segment the walk did not take, and
    /// why. The segments above it are left out too.
    pub stopped_at: Option<(u64, StopReason)>,
    /// How many listed segments the walk left out.
    pub left_out: usize,
}

impl StoreWalk {
    /// One past the last offset the walked segments hold, or past the trim
    /// point without one: where the tail starts.
    #[must_use]
    pub fn end(&self) -> u64 {
        log_end(self.trim_point, &self.segments)
    }
}

/// One past the last offset of `segments`, or past `trim_point` without a
/// segment: a log that retention emptied still never reuses its offsets.
fn log_end(trim_point: Option<u64>, segments: &[SegmentRecord]) -> u64 {
    segments.last().map_or_else(
        || trim_point.map_or(0, |trim_point| trim_point.saturating_add(1)),
        |segment| segment.end_offset.saturating_add(1),
    )
}

/// A plan the recovery stored for a partition, of either kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredRecoveryPlan {
    /// Of a geo topic, whose batches the store places.
    Placed(RecoveryPlan),
    /// Of a `geo_link` topic, whose log is local and tiered.
    Linked(LinkRecoveryPlan),
}

impl StoredRecoveryPlan {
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
        let malformed = |error: String| {
            ObjectStoreError::Malformed(format!("the recovery plan under {key} {error}"))
        };
        let magic = read
            .bytes
            .first_chunk::<8>()
            .map(|magic| u64::from_le_bytes(*magic));
        let plan = match magic {
            Some(LINK_PLAN_MAGIC) => LinkRecoveryPlan::decode(&read.bytes)
                .map(Self::Linked)
                .map_err(|error| malformed(format!("does not decode: {error}")))?,
            _ => RecoveryPlan::decode(&read.bytes)
                .map(Self::Placed)
                .map_err(|error| malformed(format!("does not decode: {error}")))?,
        };
        let (found_prefix, found_uid) = match &plan {
            Self::Placed(plan) => (plan.prefix, plan.retired_cluster_uid),
            Self::Linked(plan) => (plan.prefix, plan.retired_cluster_uid),
        };
        if found_prefix != *prefix || found_uid != retired_cluster_uid {
            return Err(malformed(format!("is of {found_prefix:?}")));
        }
        Ok(Some(plan))
    }
}

/// Walk the segments the store holds of `prefix` above `trim_point`, the
/// trim point of the partition's manifest: see the module docs.
///
/// A failed HEAD says nothing of the store, so it never ends the walk: the
/// walk sends the HEAD of a segment it needs again after a backoff, and
/// fails once `STORE_WALK_HEAD_ATTEMPTS` of them failed. Taking the store
/// as ending there would drop every segment above it for good.
///
/// # Errors
/// The store's error for the listing, and for the last HEAD of a segment
/// the walk needs that failed every attempt.
pub async fn walk_stored_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    trim_point: Option<u64>,
) -> Result<StoreWalk, ObjectStoreError> {
    let listed = above_trim_point(
        list_incarnation(store, layout, &prefix).await?.segments,
        trim_point,
    );
    let complete: Vec<u64> = listed
        .iter()
        .filter(|(_, segment)| segment.log_size.is_some() && segment.index_size.is_some())
        .map(|(start, _)| *start)
        .collect();
    let mut logs: BTreeMap<u64, StoredLog> = stream::iter(complete)
        .map(|start| head_log(store, layout, prefix, start))
        .buffered(STORE_WALK_HEADS)
        .collect()
        .await;
    loop {
        let walk = StoreWalk {
            trim_point,
            ..walk_store(&listed, &logs, prefix.created_revision)
        };
        let Some((start, StopReason::Unreadable(_))) = walk.stopped_at else {
            return Ok(walk);
        };
        let key = layout.segment_key(&SegmentKey {
            prefix,
            start_offset: start,
            object: SegmentObject::Log,
        });
        let log = head_again(store, &key)
            .await?
            .map_or(StoredLog::Gone, |meta| StoredLog::Found {
                size: meta.size,
                crc32c: meta.crc32c,
                metadata: SegmentMetadata::try_from(&meta.metadata),
            });
        let _: Option<StoredLog> = logs.insert(start, log);
    }
}

/// The listed segments that start above `trim_point`. Retention trims whole
/// segments, and the objects of a trimmed one stay in the store for
/// [`crate::RETIRED_OBJECT_GRACE`] after the trim.
#[must_use]
fn above_trim_point(
    mut listed: BTreeMap<u64, ListedSegment>,
    trim_point: Option<u64>,
) -> BTreeMap<u64, ListedSegment> {
    if let Some(trim_point) = trim_point {
        listed.retain(|&start, _| start > trim_point);
    }
    listed
}

/// The HEAD of the object under `key`, whose first HEAD failed, sent again
/// after a backoff until one gets an answer. `None` when the object is gone.
///
/// # Errors
/// The store's error for the last attempt.
pub async fn head_again<S: ObjectStore>(
    store: &S,
    key: &str,
) -> Result<Option<ObjectMeta>, ObjectStoreError> {
    let mut backoff = STORE_WALK_HEAD_BACKOFF;
    let mut attempt = 1;
    loop {
        compio::time::sleep(backoff).await;
        attempt += 1;
        match store.head(key).await {
            Ok(meta) => return Ok(Some(meta)),
            Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
            Err(error) if attempt >= STORE_WALK_HEAD_ATTEMPTS => return Err(error),
            Err(_) => backoff = backoff.saturating_mul(2),
        }
    }
}

/// The walk of [`walk_stored_segments`] over what the store listed and what
/// the HEADs of its `.log` objects found.
#[must_use]
pub fn walk_store(
    listed: &BTreeMap<u64, ListedSegment>,
    logs: &BTreeMap<u64, StoredLog>,
    created_revision: u64,
) -> StoreWalk {
    let mut walk = StoreWalk::default();
    for (position, (&start, segment)) in listed.iter().enumerate() {
        match walked_segment(start, segment, logs.get(&start), walk.end(), &walk.segments) {
            Ok(mut record) => {
                record.incarnation = created_revision;
                walk.segments.push(record);
            }
            Err(reason) => {
                walk.stopped_at = Some((start, reason));
                walk.left_out = listed.len() - position;
                break;
            }
        }
    }
    walk
}

fn walked_segment(
    start: u64,
    segment: &ListedSegment,
    log: Option<&StoredLog>,
    previous_end: u64,
    walked: &[SegmentRecord],
) -> Result<SegmentRecord, StopReason> {
    if segment.log_size.is_none() || segment.index_size.is_none() {
        return Err(StopReason::Incomplete);
    }
    let (size, crc32c, metadata) = match log {
        Some(StoredLog::Found {
            size,
            crc32c,
            metadata,
        }) => (*size, *crc32c, metadata),
        Some(StoredLog::Gone) | None => return Err(StopReason::Gone),
        Some(StoredLog::Failed(error)) => return Err(StopReason::Unreadable(error.clone())),
    };
    let metadata = metadata
        .as_ref()
        .map_err(|error| StopReason::Metadata(error.to_string()))?;
    if metadata.start_offset != start
        || metadata.size != size
        || metadata.end_offset < metadata.start_offset
    {
        return Err(StopReason::Metadata(format!(
            "it describes offsets {}..={} in {} bytes, and the object is {size} bytes at {start}",
            metadata.start_offset, metadata.end_offset, metadata.size
        )));
    }
    let crc32c = crc32c.ok_or(StopReason::NoChecksum)?;
    if let Some(last) = walked.last() {
        let previous_end = previous_end.saturating_sub(1);
        if start <= last.end_offset {
            return Err(StopReason::Overlap { previous_end });
        }
        if start != last.end_offset + 1 && !metadata.starts_after_gap {
            return Err(StopReason::Hole { previous_end });
        }
    }
    Ok(SegmentRecord {
        start_offset: metadata.start_offset,
        end_offset: metadata.end_offset,
        start_timestamp: metadata.start_timestamp,
        end_timestamp: metadata.end_timestamp,
        max_timestamp: metadata.max_timestamp,
        size: metadata.size,
        incarnation: 0,
        hash: metadata.hash,
        crc32c,
        source: HashSource::Disk,
        starts_after_gap: metadata.starts_after_gap,
    })
}

/// One page of a tail: the whole batches it holds, back to back, from
/// `first_offset` up to `end_offset`, exclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailPage {
    /// The first offset of the page.
    pub first_offset: u64,
    /// One past the last offset of the page.
    pub end_offset: u64,
    /// The bytes of the page object.
    pub len: u64,
    /// The CRC32C of the page object.
    pub crc32c: u32,
}

impl TailPage {
    /// `first_offset u64 | end_offset u64 | len u64 | crc32c u32`.
    const RECORD_LEN: usize = 8 * 3 + 4;

    /// The bytes of this page, the page `index` that the attempt `attempt`
    /// of the recovery by `successor_cluster_uid` stored, checked against
    /// what the plan names of it.
    ///
    /// # Errors
    /// The store's error, and a page of another size or checksum as
    /// [`ObjectStoreError::Malformed`].
    pub async fn read<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        (successor_cluster_uid, attempt, index): (u128, u128, usize),
    ) -> Result<Bytes, ObjectStoreError> {
        let key = layout.recovery_tail_key(successor_cluster_uid, attempt, index);
        let read = store.get_range(&key, 0..self.len).await?;
        let crc32c = crc32c::crc32c(&read.bytes);
        if read.size != self.len || read.bytes.len() as u64 != self.len || crc32c != self.crc32c {
            return Err(ObjectStoreError::Malformed(format!(
                "the tail page under {key} is {} bytes that hash to {crc32c:#010x}, and its \
                 plan names {} bytes that hash to {:#010x}",
                read.size, self.len, self.crc32c
            )));
        }
        Ok(read.bytes)
    }

    fn encode(&self, bytes: &mut Vec<u8>) {
        for value in [self.first_offset, self.end_offset, self.len] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        bytes.extend_from_slice(&self.crc32c.to_le_bytes());
    }

    fn decode(fields: &mut Fields<'_>) -> Option<Self> {
        Some(Self {
            first_offset: fields.u64()?,
            end_offset: fields.u64()?,
            len: fields.u64()?,
            crc32c: fields.u32()?,
        })
    }
}

impl LinkRecoveryPlan {
    /// One past the last offset of the store's segments, or past the trim
    /// point without one: where the tail starts.
    #[must_use]
    pub fn store_end(&self) -> u64 {
        log_end(self.trim_point, &self.segments)
    }

    /// One past the last offset the plan takes: where the rebuilt
    /// partition's next batch starts.
    #[must_use]
    pub fn cutover(&self) -> u64 {
        self.tail
            .last()
            .map_or_else(|| self.store_end(), |page| page.end_offset)
    }

    /// Whether the plan gives the partition anything: a segment, a batch or
    /// a trim point to start above.
    #[must_use]
    pub const fn holds_anything(&self) -> bool {
        !self.segments.is_empty() || !self.tail.is_empty() || self.trim_point.is_some()
    }

    /// `magic u64 "IGGYLRP4" | retired_cluster_uid u128 | attempt u128 |
    /// stream_id u64 | topic_id u64 | partition_id u64 | created_revision u64
    /// | log_start u64 | segment count u32 | remote chain records | page count
    /// u32 | tail pages | crc32c u32`, little-endian. `log_start` is one past
    /// the trim point, zero without one.
    ///
    /// # Errors
    /// What [`Self::decode`] would refuse of these fields.
    pub fn encode(&self) -> Result<Vec<u8>, LinkRecoveryPlanError> {
        self.check()?;
        let count = u32::try_from(self.segments.len())
            .map_err(|_| LinkRecoveryPlanError::TooManySegments(self.segments.len()))?;
        let pages = u32::try_from(self.tail.len())
            .map_err(|_| LinkRecoveryPlanError::TooManyPages(self.tail.len()))?;
        let mut bytes = Vec::with_capacity(
            LINK_PLAN_HEADER_LEN
                + self.segments.len() * RECORD_SIZE
                + 4
                + self.tail.len() * TailPage::RECORD_LEN
                + LINK_PLAN_CHECKSUM_LEN,
        );
        bytes.extend_from_slice(&LINK_PLAN_MAGIC.to_le_bytes());
        bytes.extend_from_slice(&self.retired_cluster_uid.to_le_bytes());
        bytes.extend_from_slice(&self.attempt.to_le_bytes());
        for value in [
            self.prefix.stream_id,
            self.prefix.topic_id,
            self.prefix.partition_id,
            self.prefix.created_revision,
            self.trim_point.map_or(0, |trim_point| trim_point + 1),
        ] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        bytes.extend_from_slice(&count.to_le_bytes());
        for segment in &self.segments {
            bytes.extend_from_slice(&ChainRecord::Remote(*segment).encode());
        }
        bytes.extend_from_slice(&pages.to_le_bytes());
        for page in &self.tail {
            page.encode(&mut bytes);
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    /// # Errors
    /// See [`LinkRecoveryPlanError`]. A plan that fails here must not be used
    /// in part.
    pub fn decode(bytes: &[u8]) -> Result<Self, LinkRecoveryPlanError> {
        let truncated = || LinkRecoveryPlanError::Truncated(bytes.len());
        let (body, checksum) = bytes
            .split_last_chunk::<LINK_PLAN_CHECKSUM_LEN>()
            .ok_or_else(truncated)?;
        let mut fields = Fields(body);
        let magic = fields.u64().ok_or_else(truncated)?;
        if magic != LINK_PLAN_MAGIC {
            return Err(LinkRecoveryPlanError::UnsupportedVersion(magic));
        }
        let stored = u32::from_le_bytes(*checksum);
        let computed = crc32c::crc32c(body);
        if stored != computed {
            return Err(LinkRecoveryPlanError::ChecksumMismatch { stored, computed });
        }
        let retired_cluster_uid = fields.u128().ok_or_else(truncated)?;
        let attempt = fields.u128().ok_or_else(truncated)?;
        let prefix = ObjectPrefix {
            stream_id: fields.u64().ok_or_else(truncated)?,
            topic_id: fields.u64().ok_or_else(truncated)?,
            partition_id: fields.u64().ok_or_else(truncated)?,
            created_revision: fields.u64().ok_or_else(truncated)?,
        };
        let trim_point = fields.u64().ok_or_else(truncated)?.checked_sub(1);
        let count = usize::try_from(fields.u32().ok_or_else(truncated)?).unwrap_or(usize::MAX);
        if count > LINK_RECOVERY_SEGMENTS_MAX {
            return Err(LinkRecoveryPlanError::TooManySegments(count));
        }
        let mut segments = Vec::with_capacity(count);
        for _ in 0..count {
            let record = fields
                .take(RECORD_SIZE)
                .and_then(|record| record.first_chunk::<RECORD_SIZE>())
                .ok_or_else(truncated)?;
            let Some(ChainRecord::Remote(segment)) = ChainRecord::decode(record) else {
                let offset = segments
                    .last()
                    .map_or(0, |segment: &SegmentRecord| segment.end_offset);
                return Err(LinkRecoveryPlanError::Segment(offset));
            };
            segments.push(segment);
        }
        let pages = usize::try_from(fields.u32().ok_or_else(truncated)?).unwrap_or(usize::MAX);
        if pages > LINK_RECOVERY_TAIL_PAGES_MAX {
            return Err(LinkRecoveryPlanError::TooManyPages(pages));
        }
        let mut tail = Vec::with_capacity(pages);
        for _ in 0..pages {
            tail.push(TailPage::decode(&mut fields).ok_or_else(truncated)?);
        }
        if !fields.0.is_empty() {
            return Err(truncated());
        }
        let plan = Self {
            retired_cluster_uid,
            attempt,
            prefix,
            trim_point,
            segments,
            tail,
        };
        plan.check()?;
        Ok(plan)
    }

    /// Store the plan of the recovery by `successor_cluster_uid` under its
    /// key, over any object there. Its tail pages must be stored before it,
    /// see [`TailPageWriter`].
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
        put_overwrite(
            store,
            &layout.recovery_plan_key(successor_cluster_uid, &self.prefix),
            bytes,
        )
        .await
    }

    fn check(&self) -> Result<(), LinkRecoveryPlanError> {
        if self.segments.len() > LINK_RECOVERY_SEGMENTS_MAX {
            return Err(LinkRecoveryPlanError::TooManySegments(self.segments.len()));
        }
        if self.tail.len() > LINK_RECOVERY_TAIL_PAGES_MAX {
            return Err(LinkRecoveryPlanError::TooManyPages(self.tail.len()));
        }
        if self.trim_point == Some(u64::MAX) {
            return Err(LinkRecoveryPlanError::Tail {
                offset: u64::MAX,
                reason: "the trim point leaves no offset to go on at".to_owned(),
            });
        }
        let mut previous: Option<&SegmentRecord> = None;
        for segment in &self.segments {
            let follows = previous.map_or_else(
                || Some(segment.start_offset) > self.trim_point,
                |previous| {
                    segment.start_offset == previous.end_offset + 1
                        || (segment.starts_after_gap
                            && segment.start_offset > previous.end_offset + 1)
                },
            );
            if !follows
                || segment.end_offset < segment.start_offset
                || segment.incarnation != self.prefix.created_revision
            {
                return Err(LinkRecoveryPlanError::Segment(segment.start_offset));
            }
            previous = Some(segment);
        }
        let mut next = self.store_end();
        for page in &self.tail {
            if page.first_offset != next
                || page.end_offset <= page.first_offset
                || page.len < BATCH_HEADER_SIZE as u64
            {
                return Err(LinkRecoveryPlanError::Tail {
                    offset: next,
                    reason: format!(
                        "a page holds offsets {}..{} in {} bytes",
                        page.first_offset, page.end_offset, page.len
                    ),
                });
            }
            next = page.end_offset;
        }
        Ok(())
    }

    /// The chain whose remote segments are the store's, below them the trim
    /// point, `None` without a segment or a trim point.
    fn chain(&self) -> Option<Chain> {
        if self.segments.is_empty() && self.trim_point.is_none() {
            return None;
        }
        let trim_point = self
            .segments
            .first()
            .map_or(self.trim_point, |first| first.start_offset.checked_sub(1));
        let mut records = Vec::with_capacity(self.segments.len() + 1);
        records.extend(trim_point.map(ChainRecord::TrimPoint));
        records.extend(self.segments.iter().copied().map(ChainRecord::Remote));
        let mut chain = Chain {
            prefix: self.prefix,
            records,
            valid_len: 0,
            torn_tail: false,
        };
        chain.valid_len = chain.encoded_len() as u64;
        Some(chain)
    }

    /// The tiered floor at the store's end, `None` without a segment or a
    /// trim point.
    fn floor_snapshot(&self) -> Option<StateMachineSnapshot> {
        let floor = self.store_end().checked_sub(1)?;
        Some(StateMachineSnapshot::from_parts(
            0,
            &[(TIERED_FLOOR_MACHINE, &floor.to_le_bytes())],
        ))
    }
}

/// Writes the tail of one partition to the store in pages of at most
/// [`LINK_RECOVERY_TAIL_PAGE_BYTES`], so a recovery holds one page of it at
/// a time, whatever the tail's size.
pub struct TailPageWriter {
    successor_cluster_uid: u128,
    attempt: u128,
    prefix: ObjectPrefix,
    page_bytes: usize,
    next: u64,
    page: Vec<u8>,
    page_first: u64,
    pages: Vec<TailPage>,
}

impl TailPageWriter {
    /// A tail of the partition `prefix` that starts at `store_end`, which
    /// the attempt `attempt` of the recovery by `successor_cluster_uid`
    /// stores. An attempt stores no other tail.
    #[must_use]
    pub const fn new(
        (successor_cluster_uid, attempt): (u128, u128),
        prefix: ObjectPrefix,
        store_end: u64,
    ) -> Self {
        Self {
            successor_cluster_uid,
            attempt,
            prefix,
            page_bytes: LINK_RECOVERY_TAIL_PAGE_BYTES,
            next: store_end,
            page: Vec::new(),
            page_first: store_end,
            pages: Vec::new(),
        }
    }

    /// The same writer with pages of at most `page_bytes`, for tests of the
    /// crates that pull a tail, which need a tail of several pages.
    #[doc(hidden)]
    #[must_use]
    pub const fn with_page_bytes(mut self, page_bytes: usize) -> Self {
        self.page_bytes = page_bytes;
        self
    }

    /// One past the last offset of the batches taken so far.
    #[must_use]
    pub const fn next_offset(&self) -> u64 {
        self.next
    }

    /// Take `batch`, whole, which must continue the tail, and store the page
    /// that it fills.
    ///
    /// # Errors
    /// A batch that does not continue the tail as
    /// [`ObjectStoreError::InvalidRequest`], and any error of the put.
    pub async fn push<S: ObjectStore>(
        &mut self,
        store: &S,
        layout: &KeyLayout,
        batch: &[u8],
    ) -> Result<(), ObjectStoreError> {
        let header = tail_batch(batch, self.next, self.prefix.partition_id)
            .map_err(|reason| ObjectStoreError::InvalidRequest(reason.to_string()))?;
        if usize::try_from(header.batch_length).ok() != Some(batch.len()) {
            return Err(ObjectStoreError::InvalidRequest(format!(
                "the batch at {} is not whole",
                self.next
            )));
        }
        if !self.page.is_empty() && self.page.len() + batch.len() > self.page_bytes {
            self.flush(store, layout).await?;
        }
        self.page.extend_from_slice(batch);
        self.next = batch_end(&header);
        Ok(())
    }

    /// Store the last page, and hand over every page in order. A writer whose
    /// last page failed to store can still [`Self::discard`] the others.
    ///
    /// # Errors
    /// Any error of the put.
    pub async fn finish<S: ObjectStore>(
        &mut self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<Vec<TailPage>, ObjectStoreError> {
        if !self.page.is_empty() {
            self.flush(store, layout).await?;
        }
        Ok(std::mem::take(&mut self.pages))
    }

    /// Delete the pages stored so far, of a tail that no plan takes, and the
    /// next one, which a put that answered an error may have stored.
    ///
    /// # Errors
    /// The first error of the deletes.
    pub async fn discard<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        let keys: Vec<String> = (0..=self.pages.len())
            .map(|page| layout.recovery_tail_key(self.successor_cluster_uid, self.attempt, page))
            .collect();
        for batch in keys.chunks(MAX_KEYS_PER_REQUEST) {
            if let Some(failure) = store.delete(batch).await?.failed.into_iter().next() {
                return Err(failure.error);
            }
        }
        Ok(())
    }

    async fn flush<S: ObjectStore>(
        &mut self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        if self.pages.len() == LINK_RECOVERY_TAIL_PAGES_MAX {
            return Err(ObjectStoreError::InvalidRequest(
                LinkRecoveryPlanError::TooManyPages(self.pages.len() + 1).to_string(),
            ));
        }
        let bytes = std::mem::take(&mut self.page);
        let page = TailPage {
            first_offset: self.page_first,
            end_offset: self.next,
            len: bytes.len() as u64,
            crc32c: crc32c::crc32c(&bytes),
        };
        let key =
            layout.recovery_tail_key(self.successor_cluster_uid, self.attempt, self.pages.len());
        put_overwrite(store, &key, bytes).await?;
        self.pages.push(page);
        self.page_first = self.next;
        Ok(())
    }
}

async fn put_overwrite<S: ObjectStore>(
    store: &S,
    key: &str,
    bytes: Vec<u8>,
) -> Result<(), ObjectStoreError> {
    let options = PutOptions {
        mode: PutMode::Overwrite,
        metadata: UserMetadata::default(),
        crc32c: Some(crc32c::crc32c(&bytes)),
        ..PutOptions::default()
    };
    store
        .put(key, PutBody::from_bytes(Bytes::from(bytes)), &options)
        .await
        .map(drop)
}

/// The header of the batch that `bytes` start with, which must be a batch
/// of the partition `partition_id` that starts at `next`, of the retired
/// cluster's own.
fn tail_batch(
    bytes: &[u8],
    next: u64,
    partition_id: u64,
) -> Result<BatchHeader, LinkRecoveryPlanError> {
    let refused = |reason: String| LinkRecoveryPlanError::Tail {
        offset: next,
        reason,
    };
    let batch = decode_batch_slice(bytes).map_err(|error| refused(error.to_string()))?;
    let header = batch.header;
    let len = usize::try_from(header.batch_length).unwrap_or(usize::MAX);
    if len < BATCH_HEADER_SIZE || len > bytes.len() {
        return Err(refused("its length runs past the tail".to_owned()));
    }
    if header.partition_id != partition_id {
        return Err(refused(format!(
            "it is of partition {}",
            header.partition_id
        )));
    }
    if header.message_count == 0 || header.base_offset != next {
        return Err(refused(format!(
            "it starts at {} with {} messages",
            header.base_offset, header.message_count
        )));
    }
    if carries_linked_flags(&bytes[..len]) {
        return Err(refused("it carries the flags of a linked batch".to_owned()));
    }
    Ok(header)
}

/// One batch of a tail page: its header and where its bytes are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageBatch {
    pub header: BatchHeader,
    pub bytes: (usize, usize),
}

/// The batches of one tail page that starts at `page.first_offset`, each
/// verified and starting where the one before it ends, the last ending at
/// `page.end_offset`.
pub fn page_batches(
    bytes: &[u8],
    page: &TailPage,
    partition_id: u64,
) -> Result<Vec<PageBatch>, LinkRecoveryPlanError> {
    let mut batches = Vec::new();
    let mut next = page.first_offset;
    let mut position = 0;
    while position < bytes.len() {
        let header = tail_batch(&bytes[position..], next, partition_id)?;
        let len = usize::try_from(header.batch_length).unwrap_or(usize::MAX);
        next = batch_end(&header);
        batches.push(PageBatch {
            header,
            bytes: (position, position + len),
        });
        position += len;
    }
    if next != page.end_offset {
        return Err(LinkRecoveryPlanError::Tail {
            offset: next,
            reason: format!("the page ends here, and the plan names {}", page.end_offset),
        });
    }
    Ok(batches)
}

/// The byte ranges of `batches` cut at batch boundaries into segments of at
/// most `segment_size` bytes, a batch larger than that in a segment of its
/// own, each with its first offset.
pub fn cut_into_segments(batches: &[PageBatch], segment_size: u64) -> Vec<(u64, (usize, usize))> {
    let mut segments: Vec<(u64, (usize, usize))> = Vec::new();
    for batch in batches {
        let (from, to) = batch.bytes;
        match segments.last_mut() {
            Some((_, (start, end))) if ((to - *start) as u64) <= segment_size => *end = to,
            _ => segments.push((batch.header.base_offset, (from, to))),
        }
    }
    segments
}

const fn batch_end(header: &BatchHeader) -> u64 {
    header
        .base_offset
        .saturating_add(header.message_count as u64)
}

/// Reads fields off the front of a plan whose checksum matched.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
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
    /// group starts from the same state at op 0: the store's segments as
    /// remote segments, the tiered floor at their end, the tail as local
    /// segments, the producers the tail names, and the next offset at the
    /// plan's cutover.
    ///
    /// `read_page` reads the tail page of an index, see [`TailPage::read`].
    /// The install holds one page at a time.
    ///
    /// # Errors
    /// See [`RecoveryInstallError`].
    pub async fn install_link_recovery_plan<R, F>(
        &mut self,
        config: &PartitionsConfig,
        plan: &LinkRecoveryPlan,
        mut read_page: R,
    ) -> Result<(), RecoveryInstallError>
    where
        R: FnMut(usize) -> F,
        F: Future<Output = Result<Bytes, String>>,
    {
        let own = object_prefix(self.namespace(), self.created_revision());
        if plan.prefix != own {
            return Err(RecoveryInstallError::OtherPartition {
                plan: plan.prefix,
                partition: own,
            });
        }
        if self.keeps_long_term_log() {
            return Err(RecoveryInstallError::PlacesBatches);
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
        offsets.machines = plan.floor_snapshot();
        let segment_size = self.effective_segment_size().as_bytes_u64();
        let mut producers = ProducerTable::from_entries(std::iter::empty());
        let mut staged = Vec::new();
        for (index, page) in plan.tail.iter().enumerate() {
            let bytes = read_page(index)
                .await
                .map_err(RecoveryInstallError::LinkPlan)?;
            if bytes.len() as u64 != page.len || crc32c::crc32c(&bytes) != page.crc32c {
                return Err(RecoveryInstallError::LinkPlan(format!(
                    "tail page {index} is not the page the plan names"
                )));
            }
            let batches = page_batches(&bytes, page, plan.prefix.partition_id)
                .map_err(|error| RecoveryInstallError::LinkPlan(error.to_string()))?;
            for PageBatch { header, .. } in &batches {
                if let Some(producer) = header.producer {
                    producers.record(&StampedBatch {
                        producer,
                        message_count: header.message_count,
                        base_offset: header.base_offset,
                        timestamp: header.base_timestamp,
                    });
                }
            }
            for (first_offset, (from, to)) in cut_into_segments(&batches, segment_size) {
                let piece = &bytes[from..to];
                let artifact =
                    StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, first_offset, piece);
                staged.push(
                    self.spill_transfer_segment(&artifact, piece.to_vec(), None)
                        .await
                        .map_err(RecoveryInstallError::Stage)?,
                );
            }
        }
        offsets.producers = producers
            .entries()
            .map(|(producer_id, entry)| (producer_id, *entry))
            .collect();
        let chain = plan.chain().map(|chain| chain.encode());
        let _: PartitionInstallOutcome = self
            .install_state_transfer_with_chain(
                config,
                0,
                staged,
                &offsets.encode_with_anchors(&[]),
                chain.as_deref(),
            )
            .await
            .map_err(RecoveryInstallError::Install)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
