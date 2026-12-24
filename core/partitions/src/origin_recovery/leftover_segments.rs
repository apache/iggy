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

//! The long-term segments of a retired cluster that its last manifest does
//! not list.
//!
//! A primary stores the objects of a segment first, then commits the segment
//! to its long-term log, and stores the manifest last. A cluster that dies in
//! between leaves whole segments above the manifest's floor. Only committed
//! batches are rewritten or merged, so such a segment is as good as a listed
//! one, and the recovery publishes those that continue the manifest.
//!
//! Every other object stays where it is, and the caller reports it.

use std::collections::BTreeMap;
use std::time::SystemTime;

use futures::{StreamExt, TryStreamExt, stream};
use iggy_object_store::{
    KeyLayout, ListRequest, LongTermKey, ManifestSegment, ManifestWriter, ObjectMeta, ObjectPrefix,
    ObjectStore, ObjectStoreError, PartitionManifest, SegmentMetadata, SegmentObject,
};

use crate::iggy_index::IGGY_INDEX_SIZE;
use crate::link_recovery::head_again;
use crate::long_term::LONG_TERM_SEGMENTS_MAX;
use crate::orphan_sweep::no_newer_than_claim;

/// HEADs of `.log` objects in flight at once.
const LEFTOVER_HEADS: usize = 16;

/// What a retired cluster published of a partition: its last manifest and
/// the segments it stored after it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishedSegments {
    /// The manifest with the segments taken back at its end and its floor at
    /// the last of them. `None` without a manifest and without such a
    /// segment.
    pub manifest: Option<PartitionManifest>,
    /// How many segments were taken back.
    pub taken_back: usize,
    /// The segments above the manifest's floor that were not, in the order
    /// of their offsets.
    pub left: Vec<LeftSegment>,
}

impl From<Option<PartitionManifest>> for PublishedSegments {
    /// What `manifest` lists, and nothing else.
    fn from(manifest: Option<PartitionManifest>) -> Self {
        Self {
            manifest,
            ..Self::default()
        }
    }
}

/// A stored long-term segment that a recovery neither takes nor deletes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftSegment {
    /// The first offset its key names.
    pub start_offset: u64,
    /// The last offset its key names.
    pub end_offset: u64,
    /// Why it was not taken.
    pub reason: LeftReason,
}

/// Why a recovery does not take a stored long-term segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeftReason {
    /// The store lists no `.log`, or no `.index` of whole entries.
    Incomplete,
    /// The `.log` went between the listing and its HEAD.
    Gone,
    /// The `.log` is no newer than the retired cluster's claim of the root,
    /// so a cluster before it stored the segment.
    EarlierCluster,
    /// The `.log` carries no segment metadata this build reads, or metadata
    /// that its key or its size contradicts.
    Metadata(String),
    /// The store keeps no CRC32C of the `.log`, which a manifest needs.
    NoChecksum,
    /// It starts at or below the last offset published without it.
    Overlaps,
    /// No published segment ends right before it.
    PastGap,
    /// The long-term log takes no more segments.
    LogFull,
}

/// The sizes of the objects the store lists for one long-term segment.
#[derive(Default)]
struct Listed {
    log: Option<u64>,
    index: Option<u64>,
}

impl Listed {
    fn is_complete(&self) -> bool {
        self.log.is_some()
            && self
                .index
                .is_some_and(|size| size != 0 && size.is_multiple_of(IGGY_INDEX_SIZE as u64))
    }
}

/// Add the segments that the store holds of `prefix` and `manifest` does not
/// list to it, from its floor on without a gap. `claimed_at` is when the
/// retired cluster claimed the root.
///
/// A manifest of another partition, or one of segments keyed by their start
/// alone, comes back as it is, for [`super::plan_partition`] to refuse.
///
/// # Errors
/// The store's error for the listing, and for a HEAD that failed every
/// attempt: a plan without a segment that the store holds would lose it.
pub async fn take_leftover_segments<S: ObjectStore>(
    (store, layout): (&S, &KeyLayout),
    claimed_at: SystemTime,
    prefix: ObjectPrefix,
    manifest: Option<PartitionManifest>,
) -> Result<PublishedSegments, ObjectStoreError> {
    if manifest.as_ref().is_some_and(|manifest| {
        manifest.prefix != prefix
            || (!manifest.segments.is_empty() && !manifest.segments_keyed_by_both_offsets)
    }) {
        return Ok(PublishedSegments::from(manifest));
    }
    let next = manifest
        .as_ref()
        .and_then(|manifest| manifest.floor)
        .map_or(0, |floor| floor.saturating_add(1));
    let room = LONG_TERM_SEGMENTS_MAX.saturating_sub(
        manifest
            .as_ref()
            .map_or(0, |manifest| manifest.segments.len()),
    );

    let mut reasons = BTreeMap::new();
    let mut complete = Vec::new();
    for (offsets, listed) in list_above(store, layout, &prefix, next).await? {
        if offsets.0 < next {
            let _: Option<LeftReason> = reasons.insert(offsets, LeftReason::Overlaps);
        } else if listed.is_complete() {
            complete.push(offsets);
        } else {
            let _: Option<LeftReason> = reasons.insert(offsets, LeftReason::Incomplete);
        }
    }
    let heads: Vec<((u64, u64), Option<ObjectMeta>)> = stream::iter(complete)
        .map(|offsets| async move {
            let key = layout.long_term_key(&LongTermKey {
                prefix,
                start_offset: offsets.0,
                end_offset: offsets.1,
                object: SegmentObject::Log,
            });
            head(store, &key).await.map(|held| (offsets, held))
        })
        .buffered(LEFTOVER_HEADS)
        .try_collect()
        .await?;
    let mut whole = BTreeMap::new();
    for (offsets, held) in heads {
        match stored_segment(offsets, held, claimed_at) {
            Ok(segment) => {
                let _: Option<ManifestSegment> = whole.insert(offsets, segment);
            }
            Err(reason) => {
                let _: Option<LeftReason> = reasons.insert(offsets, reason);
            }
        }
    }

    let mut run = furthest_run(&whole, next);
    let full = run.len() > room;
    run.truncate(room);
    let end = run
        .last()
        .map_or(next, |segment| segment.end_offset.saturating_add(1));
    for segment in &run {
        let _: Option<ManifestSegment> = whole.remove(&(segment.start_offset, segment.end_offset));
    }
    reasons.extend(whole.into_keys().map(|offsets| {
        let reason = if offsets.0 < end {
            LeftReason::Overlaps
        } else if full {
            LeftReason::LogFull
        } else {
            LeftReason::PastGap
        };
        (offsets, reason)
    }));
    Ok(PublishedSegments {
        taken_back: run.len(),
        manifest: published(prefix, manifest, run),
        left: reasons
            .into_iter()
            .map(|((start_offset, end_offset), reason)| LeftSegment {
                start_offset,
                end_offset,
                reason,
            })
            .collect(),
    })
}

/// `manifest` with `run` at its end. The writer and the time stay those of
/// the manifest, so every attempt of a recovery plans the same bytes.
fn published(
    prefix: ObjectPrefix,
    manifest: Option<PartitionManifest>,
    run: Vec<ManifestSegment>,
) -> Option<PartitionManifest> {
    let Some(last) = run.last() else {
        return manifest;
    };
    let floor = Some(last.end_offset);
    let mut manifest = manifest.unwrap_or_else(|| PartitionManifest {
        prefix,
        published_at: 0,
        writer: ManifestWriter::default(),
        floor: None,
        trim_point: None,
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: false,
        segments: Vec::new(),
    });
    manifest.floor = floor;
    manifest.segments_keyed_by_both_offsets = true;
    manifest.segments.extend(run);
    Some(manifest)
}

/// The long-term segments of `prefix` that the store lists with an offset at
/// or above `next`, by their first and last offset.
async fn list_above<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    next: u64,
) -> Result<BTreeMap<(u64, u64), Listed>, ObjectStoreError> {
    let listing_prefix = layout.incarnation_prefix(prefix);
    let mut segments: BTreeMap<(u64, u64), Listed> = BTreeMap::new();
    let mut continuation: Option<String> = None;
    loop {
        let request = ListRequest::new(&listing_prefix);
        let request = continuation
            .as_deref()
            .map_or(request, |continuation| request.after(continuation));
        let page = store.list(&request).await?;
        for object in &page.objects {
            let Some(key) = layout
                .parse_long_term_key(&object.key)
                .filter(|key| key.prefix == *prefix && key.end_offset >= next)
            else {
                continue;
            };
            let segment = segments
                .entry((key.start_offset, key.end_offset))
                .or_default();
            match key.object {
                SegmentObject::Log => segment.log = Some(object.size),
                SegmentObject::Index => segment.index = Some(object.size),
            }
        }
        continuation = page.next;
        if continuation.is_none() {
            return Ok(segments);
        }
    }
}

/// The HEAD of `key`, `None` when no object is there.
async fn head<S: ObjectStore>(
    store: &S,
    key: &str,
) -> Result<Option<ObjectMeta>, ObjectStoreError> {
    match store.head(key).await {
        Ok(held) => Ok(Some(held)),
        Err(ObjectStoreError::NotFound { .. }) => Ok(None),
        Err(_) => head_again(store, key).await,
    }
}

/// The manifest entry of the segment keyed by `offsets`, from what the HEAD
/// of its `.log` found.
fn stored_segment(
    (start_offset, end_offset): (u64, u64),
    held: Option<ObjectMeta>,
    claimed_at: SystemTime,
) -> Result<ManifestSegment, LeftReason> {
    let held = held.ok_or(LeftReason::Gone)?;
    if no_newer_than_claim(held.last_modified, claimed_at) {
        return Err(LeftReason::EarlierCluster);
    }
    let metadata = SegmentMetadata::try_from(&held.metadata)
        .map_err(|error| LeftReason::Metadata(error.to_string()))?;
    if (metadata.start_offset, metadata.end_offset) != (start_offset, end_offset)
        || metadata.size != held.size
    {
        return Err(LeftReason::Metadata(format!(
            "it describes offsets {}..={} in {} bytes, and the object is {} bytes",
            metadata.start_offset, metadata.end_offset, metadata.size, held.size
        )));
    }
    if metadata.starts_after_gap {
        return Err(LeftReason::Metadata(
            "its metadata marks it as starting after a gap".to_owned(),
        ));
    }
    Ok(ManifestSegment {
        start_offset,
        end_offset,
        start_timestamp: metadata.start_timestamp,
        end_timestamp: metadata.end_timestamp,
        max_timestamp: metadata.max_timestamp,
        size: held.size,
        crc32c: held.crc32c.ok_or(LeftReason::NoChecksum)?,
        hash: metadata.hash,
    })
}

/// The segments of `whole` that follow each other from `next` on and reach
/// the furthest, the longer one where two reach as far.
///
/// The longest segment at each offset is not enough: it can end inside a
/// later one, when the primary that stored it lost primacy and the next one
/// ended its segment elsewhere.
fn furthest_run(whole: &BTreeMap<(u64, u64), ManifestSegment>, next: u64) -> Vec<ManifestSegment> {
    // By start offset: how far a run from there reaches, and the end of its
    // first segment.
    let mut best: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    for &(start, end) in whole.keys().rev() {
        let reach = end
            .checked_add(1)
            .and_then(|after| best.get(&after))
            .map_or(end, |&(reach, _)| reach);
        let known = best.entry(start).or_insert((reach, end));
        *known = (*known).max((reach, end));
    }
    let mut run = Vec::new();
    let mut start = next;
    while let Some(segment) = best
        .get(&start)
        .and_then(|&(_, end)| whole.get(&(start, end)))
    {
        run.push(*segment);
        let Some(after) = segment.end_offset.checked_add(1) else {
            break;
        };
        start = after;
    }
    run
}

#[cfg(test)]
mod tests;
