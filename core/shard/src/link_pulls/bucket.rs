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

//! The reads of the origin's bucket for the catch-up of a linked shadow
//! partition: the manifest of the origin's partition, and whole batches of
//! its sealed segments. They go through the peer's own tier service, as the
//! reads of the manifests of a peer's `geo` topics do, and only while the
//! node reads the peer's root as the cluster that the shadow topic was
//! adopted from.

use std::rc::Rc;
use std::time::Instant;

use iggy_object_store::{
    KeyLayout, LongTermKey, ObjectPrefix, ObjectStoreError, PartitionManifest, SegmentKey,
    SegmentMetadata, SegmentObject,
};
use partitions::RemoteObjects;
use peer_link::FetchedBatch;

use super::catch_up::{SegmentRead, SegmentStart, TakeError, index_position, take_batches};
use crate::peers::SharedPeerStatus;

/// The bucket of a peer as a pull reads it.
#[derive(Clone)]
pub struct PeerBucket {
    /// Remote reader for the origin's bucket.
    pub objects: Rc<dyn RemoteObjects>,
    /// Key layout of the origin's stored segments and manifests.
    pub layout: KeyLayout,
    /// Store identity checked before and after each read.
    pub status: SharedPeerStatus,
}

/// What one read of a segment brought.
#[derive(Debug)]
pub struct SegmentChunk {
    pub batches: Vec<FetchedBatch>,
    /// Where the next read of the segment starts.
    pub next_position: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum BucketReadError {
    #[error(
        "this node does not read the peer's root as the cluster the shadow came from, or a \
         successor of that cluster asked it about the shadow"
    )]
    OtherCluster,
    #[error(transparent)]
    Store(#[from] ObjectStoreError),
    #[error("the manifest does not decode: {0}")]
    Manifest(String),
    #[error("the manifest describes another partition")]
    OtherPartition,
    #[error("the segment object holds {held} bytes, and the manifest names {named}")]
    OtherSegment { held: u64, named: u64 },
    #[error("the segment starts above the shadow's end without a gap that its object marks")]
    UnmarkedGap,
    #[error(transparent)]
    Take(#[from] TakeError),
    #[error("the segment ends inside a batch")]
    CutBatch,
}

/// The bucket catch-up gate checked before proposing each batch of a bucket
/// handover on the shard pump.
#[derive(Clone)]
pub struct BucketFence {
    status: SharedPeerStatus,
    cluster_uid: u128,
}

impl BucketFence {
    /// A fence for batches read from `status`'s bucket as `cluster_uid`.
    #[must_use]
    pub const fn new(status: SharedPeerStatus, cluster_uid: u128) -> Self {
        Self {
            status,
            cluster_uid,
        }
    }

    /// Whether the node still reads the peer's root as the shadow's cluster
    /// and no successor of that cluster asked it lately about its shadows.
    #[must_use]
    pub fn allows(&self) -> bool {
        let status = self.status.get();
        status.serves_jobs()
            && status.identity.readable() == Some(self.cluster_uid)
            && !self
                .status
                .recovery_probed(self.cluster_uid, Instant::now())
    }
}

impl PeerBucket {
    /// The gate that allows batches of `cluster_uid` from this bucket.
    #[must_use]
    pub fn fence(&self, cluster_uid: u128) -> BucketFence {
        BucketFence {
            status: self.status.clone(),
            cluster_uid,
        }
    }

    /// Whether the node reads the peer's root as `cluster_uid` now, and no
    /// successor of `cluster_uid` asked it lately where it holds the log of
    /// `cluster_uid`: that successor restarts each partition past what the
    /// shadow held when it asked.
    pub(super) fn reads(&self, cluster_uid: u128) -> bool {
        self.fence(cluster_uid).allows()
    }

    fn check(&self, cluster_uid: u128) -> Result<(), BucketReadError> {
        if self.reads(cluster_uid) {
            Ok(())
        } else {
            Err(BucketReadError::OtherCluster)
        }
    }
}

/// Read the manifest of the origin's partition under `prefix`.
///
/// # Errors
/// The node does not read the root as `cluster_uid`, before or after the
/// read, the read fails, or the manifest does not decode or describes
/// another partition.
pub async fn read_manifest(
    bucket: PeerBucket,
    cluster_uid: u128,
    prefix: ObjectPrefix,
) -> Result<PartitionManifest, BucketReadError> {
    bucket.check(cluster_uid)?;
    let key = bucket.layout.manifest_key(&prefix);
    let object = bucket.objects.get_range(&key, 0..u64::MAX).await?;
    let manifest = PartitionManifest::decode(&object.bytes)
        .map_err(|error| BucketReadError::Manifest(error.to_string()))?;
    bucket.check(cluster_uid)?;
    if manifest.prefix != prefix {
        return Err(BucketReadError::OtherPartition);
    }
    Ok(manifest)
}

/// Read up to `chunk` bytes of the segment of `read` and take its whole
/// batches. A batch longer than `chunk` is read whole.
///
/// # Errors
/// The node does not read the root as `cluster_uid`, before or after the
/// reads, a read fails, the object is not the one the manifest names, or
/// its batches are not those that continue the shadow.
pub async fn read_segment(
    bucket: PeerBucket,
    cluster_uid: u128,
    prefix: ObjectPrefix,
    read: SegmentRead,
    chunk: u64,
) -> Result<SegmentChunk, BucketReadError> {
    bucket.check(cluster_uid)?;
    let log_key = segment_key(&bucket.layout, prefix, &read, SegmentObject::Log);
    if read.after_gap.is_some() {
        let meta = bucket.objects.head(&log_key).await?;
        let marked = SegmentMetadata::try_from(&meta.metadata).is_ok_and(|metadata| {
            metadata.starts_after_gap && metadata.start_offset == read.segment.start_offset
        });
        if !marked {
            return Err(BucketReadError::UnmarkedGap);
        }
    }
    let position = match read.start {
        SegmentStart::Position(position) => position,
        SegmentStart::Index => {
            let index_key = segment_key(&bucket.layout, prefix, &read, SegmentObject::Index);
            let index = bucket.objects.get_range(&index_key, 0..u64::MAX).await?;
            index_position(&index.bytes, read.from)
        }
    };
    let size = read.segment.size;
    let mut start = position;
    let mut batches = Vec::new();
    let mut next_position = position;
    while start < size {
        let end = start.saturating_add(chunk.max(1)).min(size);
        let object = bucket.objects.get_range(&log_key, start..end).await?;
        if object.size != size {
            return Err(BucketReadError::OtherSegment {
                held: object.size,
                named: size,
            });
        }
        let taken = take_batches(&object.bytes, read.from, read.until)?;
        next_position = start + taken.consumed;
        if !taken.batches.is_empty() {
            batches = taken.batches;
            break;
        }
        match taken.needs {
            // The read ended inside a batch longer than it: read that batch
            // whole.
            Some(needs) if next_position.saturating_add(needs) <= size => {
                let whole = next_position + needs;
                let batch_range = bucket
                    .objects
                    .get_range(&log_key, next_position..whole)
                    .await?;
                let whole_batch = take_batches(&batch_range.bytes, read.from, read.until)?;
                if whole_batch.consumed == 0 && whole_batch.needs.is_some() {
                    return Err(BucketReadError::CutBatch);
                }
                next_position += whole_batch.consumed;
                if !whole_batch.batches.is_empty() || whole_batch.consumed == 0 {
                    batches = whole_batch.batches;
                    break;
                }
                start = next_position;
            }
            Some(_) => return Err(BucketReadError::CutBatch),
            // Every batch of the read lies below the first wanted offset, or
            // the next one ends past the bound.
            None if next_position > start => start = next_position,
            None => break,
        }
    }
    bucket.check(cluster_uid)?;
    Ok(SegmentChunk {
        batches,
        next_position,
    })
}

fn segment_key(
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    read: &SegmentRead,
    object: SegmentObject,
) -> String {
    if read.keyed_by_both_offsets {
        layout.long_term_key(&LongTermKey {
            prefix,
            start_offset: read.segment.start_offset,
            end_offset: read.segment.end_offset,
            object,
        })
    } else {
        layout.segment_key(&SegmentKey {
            prefix,
            start_offset: read.segment.start_offset,
            object,
        })
    }
}
