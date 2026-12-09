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
//! tail from the peer that holds the most and keeps it in the plan.
//!
//! Every replica installs the same plan at op 0: the walked segments as
//! remote segments of the chain, the tiered floor at the store's end, and
//! the tail as local segments, so the group starts from one state.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use consensus::StateArtifact;
use consensus::state_manifest::artifact_kind;
use futures::{StreamExt, stream};
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader, decode_batch_slice};
use iggy_binary_protocol::linked::carries_linked_flags;
use iggy_object_store::{
    KeyLayout, ObjectPrefix, ObjectStore, ObjectStoreError, PutBody, PutMode, PutOptions,
    SegmentKey, SegmentMetadata, SegmentObject, UserMetadata,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;

use crate::IggyPartition;
use crate::chain_rebuild::{StoredLog, head_log};
use crate::object_delete::{ListedSegment, list_incarnation};
use crate::origin_recovery::{RecoveryInstallError, RecoveryPlan};
use crate::producer_state::{ProducerEntry, ProducerTable, StampedBatch};
use crate::segment_chain::{
    Chain, ChainRecord, HashSource, RECORD_SIZE, SegmentRecord, object_prefix,
};
use crate::state_machine::StateMachineSnapshot;
use crate::tiered_floor::TIERED_FLOOR_MACHINE;
use crate::types::PartitionsConfig;

/// The most tail bytes one plan holds. The recovery reads no more of a
/// peer, and the rest of the tail stays lost.
pub const LINK_RECOVERY_TAIL_BYTES_MAX: u64 = 512 * 1024 * 1024;

/// The most segments one plan lists.
pub const LINK_RECOVERY_SEGMENTS_MAX: usize = 1024 * 1024;

const LINK_PLAN_MAGIC: u64 = u64::from_le_bytes(*b"IGGYLRP1");
const LINK_PLAN_HEADER_LEN: usize = 8 + 16 + 4 * 8 + 4;
const LINK_PLAN_CHECKSUM_LEN: usize = 4;

/// HEADs of `.log` objects one walk has in flight at once.
const STORE_WALK_HEADS: usize = 16;

/// How often a walk sends the HEAD of a segment it needs, the first one
/// included, before the walk fails.
const STORE_WALK_HEAD_ATTEMPTS: u32 = 4;

/// The pause before the second HEAD of a segment, doubled before each one
/// after it.
const STORE_WALK_HEAD_BACKOFF: Duration = Duration::from_millis(100);

/// What one replica installs into its empty `geo_link` partition: see the
/// module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkRecoveryPlan {
    pub retired_cluster_uid: u128,
    pub prefix: ObjectPrefix,
    /// The segments the store holds, in offset order.
    pub segments: Vec<SegmentRecord>,
    /// The batches from the store's end on, back to back, as the retired
    /// cluster committed them.
    pub tail: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LinkRecoveryPlanError {
    #[error("the plan is {0} bytes, too short for its fields")]
    Truncated(usize),
    #[error("the plan starts with {0:#018x}, a version this build does not read")]
    UnsupportedVersion(u64),
    #[error("the plan's checksum is {stored:#010x}, and its bytes hash to {computed:#010x}")]
    ChecksumMismatch { stored: u32, computed: u32 },
    #[error("the plan lists {0} segments, more than a plan takes")]
    TooManySegments(usize),
    #[error("the plan's tail is {0} bytes, more than a plan takes")]
    TailTooLarge(u64),
    #[error("the plan's segment at offset {0} is not one the walk takes")]
    Segment(u64),
    #[error("the plan's tail batch at offset {offset} does not continue the log: {reason}")]
    Tail { offset: u64, reason: String },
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
    Hole { previous_end: u64 },
    /// The segment starts at or below the end of the one before it.
    Overlap { previous_end: u64 },
}

/// The segments a walk of the store took, and the first it did not take.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreWalk {
    pub segments: Vec<SegmentRecord>,
    /// The start offset of the first segment the walk did not take, and
    /// why. The segments above it are left out too.
    pub stopped_at: Option<(u64, StopReason)>,
    /// How many listed segments the walk left out.
    pub left_out: usize,
}

impl StoreWalk {
    /// One past the last offset the walked segments hold: where the tail
    /// starts.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.segments
            .last()
            .map_or(0, |segment| segment.end_offset.saturating_add(1))
    }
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
    /// The plan of `prefix` that the recovery of `retired_cluster_uid`
    /// stored, `None` when it stored none.
    ///
    /// # Errors
    /// Any error of the read but a missing object, and a plan that does not
    /// decode or names another partition as
    /// [`ObjectStoreError::Malformed`].
    pub async fn read<S: ObjectStore>(
        store: &S,
        layout: &KeyLayout,
        retired_cluster_uid: u128,
        prefix: &ObjectPrefix,
    ) -> Result<Option<Self>, ObjectStoreError> {
        let key = layout.recovery_plan_key(retired_cluster_uid, prefix);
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

/// Walk the segments the store holds of `prefix`: see the module docs.
///
/// A failed HEAD says nothing of the store, so it never ends the walk: the
/// walk sends the HEAD of a segment it needs again after a backoff, and
/// fails once [`STORE_WALK_HEAD_ATTEMPTS`] of them failed. Taking the store
/// as ending there would drop every segment above it for good.
///
/// # Errors
/// The store's error for the listing, and for the last HEAD of a segment
/// the walk needs that failed every attempt.
pub async fn walk_stored_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: ObjectPrefix,
) -> Result<StoreWalk, ObjectStoreError> {
    let listed = list_incarnation(store, layout, &prefix).await?.segments;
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
        let walk = walk_store(&listed, &logs, prefix.created_revision);
        let Some((start, StopReason::Unreadable(_))) = walk.stopped_at else {
            return Ok(walk);
        };
        let log = head_again(store, layout, prefix, start).await?;
        logs.insert(start, log);
    }
}

/// The HEAD of the `.log` object of the segment keyed `start`, whose first
/// HEAD failed, sent again after a backoff until one gets an answer.
async fn head_again<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    start: u64,
) -> Result<StoredLog, ObjectStoreError> {
    let key = layout.segment_key(&SegmentKey {
        prefix,
        start_offset: start,
        object: SegmentObject::Log,
    });
    let mut backoff = STORE_WALK_HEAD_BACKOFF;
    let mut attempt = 1;
    loop {
        compio::time::sleep(backoff).await;
        attempt += 1;
        match store.head(&key).await {
            Ok(meta) => {
                return Ok(StoredLog::Found {
                    size: meta.size,
                    crc32c: meta.crc32c,
                    metadata: SegmentMetadata::try_from(&meta.metadata),
                });
            }
            Err(ObjectStoreError::NotFound { .. }) => return Ok(StoredLog::Gone),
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

/// One batch of a tail: where its bytes are and the offsets it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TailBatch {
    header: BatchHeader,
    bytes: (usize, usize),
}

impl LinkRecoveryPlan {
    /// One past the last offset of the store's segments: where the tail
    /// starts.
    #[must_use]
    pub fn store_end(&self) -> u64 {
        self.segments
            .last()
            .map_or(0, |segment| segment.end_offset.saturating_add(1))
    }

    /// One past the last offset the plan takes: where the rebuilt
    /// partition's next batch starts. The store's end for a tail that does
    /// not decode, which [`Self::decode`] refuses.
    #[must_use]
    pub fn cutover(&self) -> u64 {
        self.tail_batches()
            .ok()
            .and_then(|batches| batches.last().map(|batch| batch_end(&batch.header)))
            .unwrap_or_else(|| self.store_end())
    }

    /// Whether the plan gives the partition anything: a segment or a batch.
    #[must_use]
    pub const fn holds_anything(&self) -> bool {
        !self.segments.is_empty() || !self.tail.is_empty()
    }

    /// `magic u64 "IGGYLRP1" | retired_cluster_uid u128 | stream_id u64 |
    /// topic_id u64 | partition_id u64 | created_revision u64 | segment count
    /// u32 | remote chain records | tail length u64 | tail | crc32c u32`,
    /// little-endian.
    ///
    /// # Errors
    /// What [`Self::decode`] would refuse of these fields.
    pub fn encode(&self) -> Result<Vec<u8>, LinkRecoveryPlanError> {
        self.check()?;
        let count = u32::try_from(self.segments.len())
            .map_err(|_| LinkRecoveryPlanError::TooManySegments(self.segments.len()))?;
        let mut bytes = Vec::with_capacity(
            LINK_PLAN_HEADER_LEN
                + self.segments.len() * RECORD_SIZE
                + 8
                + self.tail.len()
                + LINK_PLAN_CHECKSUM_LEN,
        );
        bytes.extend_from_slice(&LINK_PLAN_MAGIC.to_le_bytes());
        bytes.extend_from_slice(&self.retired_cluster_uid.to_le_bytes());
        for value in [
            self.prefix.stream_id,
            self.prefix.topic_id,
            self.prefix.partition_id,
            self.prefix.created_revision,
        ] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        bytes.extend_from_slice(&count.to_le_bytes());
        for segment in &self.segments {
            bytes.extend_from_slice(&ChainRecord::Remote(*segment).encode());
        }
        bytes.extend_from_slice(&(self.tail.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&self.tail);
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
        let prefix = ObjectPrefix {
            stream_id: fields.u64().ok_or_else(truncated)?,
            topic_id: fields.u64().ok_or_else(truncated)?,
            partition_id: fields.u64().ok_or_else(truncated)?,
            created_revision: fields.u64().ok_or_else(truncated)?,
        };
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
        let tail_len = fields.u64().ok_or_else(truncated)?;
        if tail_len > LINK_RECOVERY_TAIL_BYTES_MAX {
            return Err(LinkRecoveryPlanError::TailTooLarge(tail_len));
        }
        let tail = fields
            .take(usize::try_from(tail_len).unwrap_or(usize::MAX))
            .ok_or_else(truncated)?
            .to_vec();
        if !fields.0.is_empty() {
            return Err(truncated());
        }
        let plan = Self {
            retired_cluster_uid,
            prefix,
            segments,
            tail,
        };
        plan.check()?;
        Ok(plan)
    }

    /// Store the plan under its key, over any object there.
    ///
    /// # Errors
    /// The refusals of [`Self::encode`] as
    /// [`ObjectStoreError::InvalidRequest`], and any error of the put.
    pub async fn store<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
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
                &layout.recovery_plan_key(self.retired_cluster_uid, &self.prefix),
                PutBody::from_bytes(Bytes::from(bytes)),
                &options,
            )
            .await
    }

    fn check(&self) -> Result<(), LinkRecoveryPlanError> {
        if self.segments.len() > LINK_RECOVERY_SEGMENTS_MAX {
            return Err(LinkRecoveryPlanError::TooManySegments(self.segments.len()));
        }
        if self.tail.len() as u64 > LINK_RECOVERY_TAIL_BYTES_MAX {
            return Err(LinkRecoveryPlanError::TailTooLarge(self.tail.len() as u64));
        }
        let mut previous: Option<&SegmentRecord> = None;
        for segment in &self.segments {
            let follows = previous.is_none_or(|previous| {
                segment.start_offset == previous.end_offset + 1
                    || (segment.starts_after_gap && segment.start_offset > previous.end_offset + 1)
            });
            if !follows
                || segment.end_offset < segment.start_offset
                || segment.incarnation != self.prefix.created_revision
            {
                return Err(LinkRecoveryPlanError::Segment(segment.start_offset));
            }
            previous = Some(segment);
        }
        self.tail_batches().map(drop)
    }

    /// The batches of the tail, each verified and starting where the one
    /// before it ends, the first at the store's end.
    fn tail_batches(&self) -> Result<Vec<TailBatch>, LinkRecoveryPlanError> {
        let mut batches = Vec::new();
        let mut next = self.store_end();
        let mut position = 0;
        while position < self.tail.len() {
            let rest = &self.tail[position..];
            let refused = |reason: String| LinkRecoveryPlanError::Tail {
                offset: next,
                reason,
            };
            let batch = decode_batch_slice(rest).map_err(|error| refused(error.to_string()))?;
            let header = batch.header;
            let len = usize::try_from(header.batch_length).unwrap_or(usize::MAX);
            if len < BATCH_HEADER_SIZE || len > rest.len() {
                return Err(refused("its length runs past the tail".to_owned()));
            }
            if header.partition_id != self.prefix.partition_id {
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
            if carries_linked_flags(&rest[..len]) {
                return Err(refused("it carries the flags of a linked batch".to_owned()));
            }
            next = batch_end(&header);
            batches.push(TailBatch {
                header,
                bytes: (position, position + len),
            });
            position += len;
        }
        Ok(batches)
    }

    /// The tail cut at batch boundaries into segments of at most
    /// `segment_size` bytes, a batch larger than that in a segment of its
    /// own, each with its first offset.
    pub(crate) fn tail_segments(
        &self,
        segment_size: u64,
    ) -> Result<Vec<(u64, &[u8])>, LinkRecoveryPlanError> {
        let mut segments: Vec<(u64, (usize, usize))> = Vec::new();
        for batch in self.tail_batches()? {
            match segments.last_mut() {
                Some((_, (start, end))) if ((batch.bytes.1 - *start) as u64) <= segment_size => {
                    *end = batch.bytes.1;
                }
                _ => segments.push((batch.header.base_offset, batch.bytes)),
            }
        }
        Ok(segments
            .into_iter()
            .map(|(first, (start, end))| (first, &self.tail[start..end]))
            .collect())
    }

    /// The chain whose remote segments are the store's, `None` without one.
    fn chain(&self) -> Option<Chain> {
        let first = self.segments.first()?;
        let mut records = Vec::with_capacity(self.segments.len() + 1);
        if let Some(trim_point) = first.start_offset.checked_sub(1) {
            records.push(ChainRecord::TrimPoint(trim_point));
        }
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

    /// The tiered floor at the store's end, `None` without a segment.
    fn floor_snapshot(&self) -> Option<StateMachineSnapshot> {
        let floor = self.store_end().checked_sub(1)?;
        Some(StateMachineSnapshot::from_parts(
            0,
            &[(TIERED_FLOOR_MACHINE, &floor.to_le_bytes())],
        ))
    }

    /// The producer table that committing the tail in order leaves.
    fn producers(&self) -> Result<Vec<(u64, ProducerEntry)>, LinkRecoveryPlanError> {
        let mut table = ProducerTable::from_entries(std::iter::empty());
        for batch in self.tail_batches()? {
            if let Some(producer) = batch.header.producer {
                table.record(&StampedBatch {
                    producer,
                    message_count: batch.header.message_count,
                    base_offset: batch.header.base_offset,
                    timestamp: batch.header.base_timestamp,
                });
            }
        }
        Ok(table
            .entries()
            .map(|(producer_id, entry)| (producer_id, *entry))
            .collect())
    }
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
    /// # Errors
    /// See [`RecoveryInstallError`].
    pub async fn install_link_recovery_plan(
        &mut self,
        config: &PartitionsConfig,
        plan: &LinkRecoveryPlan,
    ) -> Result<(), RecoveryInstallError> {
        let own = object_prefix(self.namespace(), self.created_revision());
        if plan.prefix != own {
            return Err(RecoveryInstallError::OtherPartition {
                plan: plan.prefix,
                partition: own,
            });
        }
        if self.places_batches() {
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
        offsets.producers = plan
            .producers()
            .map_err(|error| RecoveryInstallError::LinkPlan(error.to_string()))?;
        let segment_size = self.effective_segment_size().as_bytes_u64();
        let pieces = plan
            .tail_segments(segment_size)
            .map_err(|error| RecoveryInstallError::LinkPlan(error.to_string()))?;
        let mut staged = Vec::with_capacity(pieces.len());
        for (first_offset, bytes) in pieces {
            let artifact =
                StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, first_offset, bytes);
            staged.push(
                self.spill_transfer_segment(&artifact, bytes.to_vec(), None)
                    .await
                    .map_err(RecoveryInstallError::Stage)?,
            );
        }
        let chain = plan.chain().map(|chain| chain.encode());
        self.install_state_transfer_with_chain(
            config,
            0,
            staged,
            &offsets.encode(),
            chain.as_deref(),
        )
        .await
        .map_err(RecoveryInstallError::Install)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
