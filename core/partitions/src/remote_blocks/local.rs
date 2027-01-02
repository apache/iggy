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

//! Local files participate in the same reads, admission and eviction as objects.
//! An active tail can change while a read waits, so only its committed bytes
//! are returned and none of its short block is retained.

use std::io;
use std::ops::Range;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use iggy_object_store::ObjectPrefix;
use journal::durable_storage::{DurableStorage, OpenMode};
use server_common::disk_io::{BLOCK_SIZE, BytePermit, DataFile, DirectFile, covering_extent};
use server_common::iobuf::{Frozen, IOV_MAX, MessageAllocator, Owned};
use tracing::warn;

use super::{
    AheadFetch, Block, BlockSender, BlockSource, CacheHit, FetchKind, Flight, HeldBlocks,
    NextSegment, OWN_STORE, ObjectId, ObjectName, ReadCache, ReadOwner, RunOutcome, assemble,
    deliver,
};
use crate::poll_plan::{DISK_POLL_CHUNK_MAX, DiskFault, LocalReads, REPLY_COPY_STRIDE};
use crate::remote_segments::ReadPolicy;
use crate::{WalFile, WalStorage};

const IDLE_BUFFER_BYTES_MAX: u64 = 128 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LocalSegmentId(u64);

impl LocalSegmentId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// A snapshot of one committed end. A path can name another segment after
/// an install, even at the same offset.
#[derive(Debug, Clone, Copy)]
pub struct LocalSegment {
    identity: LocalSegmentId,
    committed: u64,
    sealed: bool,
}

#[cfg(test)]
impl Default for LocalSegment {
    fn default() -> Self {
        Self::new(LocalSegmentId::next(), 0, false)
    }
}

impl LocalSegment {
    pub(crate) const fn new(identity: LocalSegmentId, committed: u64, sealed: bool) -> Self {
        Self {
            identity,
            committed,
            sealed,
        }
    }

    pub(super) const fn object(self) -> ObjectId {
        ObjectId {
            store: OWN_STORE,
            owner: 0,
            name: ObjectName::Local {
                identity: self.identity,
                sealed: self.sealed,
            },
            end: Some(self.committed),
        }
    }
}

struct Cached {
    cache: Rc<ReadCache>,
    prefix: ObjectPrefix,
    segment: LocalSegment,
    policy: ReadPolicy,
    reads: LocalReads,
}

/// A poll's read-only handle. Bulk scans and buffered nodes bypass the cache.
pub struct LocalFile {
    file: WalFile,
    cached: Option<Cached>,
}

impl LocalFile {
    pub(crate) fn new(
        file: impl Into<WalFile>,
        cache: Option<Rc<ReadCache>>,
        prefix: ObjectPrefix,
        segment: LocalSegment,
        policy: ReadPolicy,
        reads: &LocalReads,
    ) -> Self {
        Self {
            file: file.into(),
            cached: cache.map(|cache| Cached {
                cache,
                prefix,
                segment,
                policy,
                reads: reads.clone(),
            }),
        }
    }

    pub(crate) fn uncached(file: impl Into<WalFile>) -> Self {
        Self {
            file: file.into(),
            cached: None,
        }
    }

    /// The last incomplete block of the active file always bypasses the cache.
    pub(crate) fn active_tail_start(&self) -> Option<u64> {
        let cached = self.cached.as_ref()?;
        let segment = cached.segment;
        let tail = segment.committed % cached.cache.block_bytes;
        (!segment.sealed && tail != 0).then_some(segment.committed - tail)
    }

    pub(crate) async fn read_range(
        &self,
        offset: u64,
        length: usize,
    ) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
        self.read(offset, length, None, None).await
    }

    pub(crate) async fn read(
        &self,
        offset: u64,
        length: usize,
        next: Option<NextSegment<'_>>,
        poll_offset: Option<u64>,
    ) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
        self.read_with_reservation(offset, length, next, poll_offset, 0, &mut CacheHit::Copy)
            .await
    }

    pub(crate) async fn read_with_reservation(
        &self,
        offset: u64,
        length: usize,
        next: Option<NextSegment<'_>>,
        poll_offset: Option<u64>,
        prepaid: usize,
        hit: &mut CacheHit,
    ) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
        let Some(Cached {
            cache,
            prefix,
            segment,
            policy,
            reads,
        }) = &self.cached
        else {
            return read_file(&self.file, offset, length).await;
        };
        let end = offset
            .checked_add(length as u64)
            .filter(|end| *end <= segment.committed)
            .ok_or(DiskFault::Unreadable)?;
        let settings = policy.current(None);
        if settings.left_shard() {
            return Err(DiskFault::Retryable);
        }
        let owner = ReadOwner {
            store: OWN_STORE,
            prefix: *prefix,
        };
        let reading = cache
            .keeps_fetched()
            .then(|| cache.reading(owner, &settings))
            .flatten();
        if let Some(reading) = reading
            && (segment.sealed
                || offset / cache.block_bytes < segment.committed / cache.block_bytes)
        {
            let cached_end = self.active_tail_start().map_or(end, |tail| end.min(tail));
            let range = offset..cached_end;
            let source = BlockSource::Local(&self.file, reads.runtime());
            let object = segment.object();
            let mut copy = CacheHit::Copy;
            let hit = if segment.sealed && direct_file(&self.file).is_some() {
                hit
            } else {
                &mut copy
            };
            if cached_end == end
                && length <= REPLY_COPY_STRIDE
                && let Some(bytes) =
                    cache.cached(&reading, (object, source), &range, next, poll_offset, hit)
            {
                return Ok(bytes);
            }
            if let Some(mut held) = cache
                .blocks(reading, object, source, &range, next, poll_offset)
                .await?
                && held.reserve_copy(length, prepaid)?
            {
                let _tail_permit = if cached_end < end {
                    let tail =
                        usize::try_from(end - cached_end).map_err(|_| DiskFault::Unreadable)?;
                    let (bytes, permit) = self.bypass(cache, cached_end, tail).await?;
                    held.blocks.push(Block::Local(bytes));
                    Some(permit)
                } else {
                    None
                };
                return assemble(
                    &held.blocks,
                    held.first,
                    cache.block_bytes,
                    &(offset..end),
                    REPLY_COPY_STRIDE,
                )
                .await
                .map_err(|_| DiskFault::Unreadable);
            }
        }
        self.bypass(cache, offset, length)
            .await
            .map(|(bytes, _)| bytes)
    }

    async fn bypass(
        &self,
        cache: &ReadCache,
        offset: u64,
        length: usize,
    ) -> Result<(Frozen<BLOCK_SIZE>, BytePermit), DiskFault> {
        let (_, _, extent) = covering_extent(offset, length).map_err(|_| DiskFault::Unreadable)?;
        let permit = cache.demand.acquire(extent).await;
        let bytes = read_file(&self.file, offset, length).await?;
        let mut counted = cache.counted.get();
        counted.local_bypass_bytes += length as u64;
        cache.counted.set(counted);
        Ok((bytes, permit))
    }

    pub(crate) fn forget(&self, offset: u64, length: usize) {
        let Some(Cached { cache, segment, .. }) = &self.cached else {
            return;
        };
        let object = segment.object();
        let range = offset..offset.saturating_add(length as u64);
        let Some(blocks) = object.blocks_of(&range, cache.block_bytes) else {
            return;
        };
        let mut held = cache.cache.borrow_mut();
        for index in blocks {
            held.remove(&object.block(index, cache.block_bytes));
        }
    }
}

impl HeldBlocks {
    // Cover any destination bytes the caller has not reserved before the
    // copy yields. Never wait for room while holding hits.
    fn reserve_copy(&mut self, length: usize, prepaid: usize) -> Result<bool, DiskFault> {
        if length <= REPLY_COPY_STRIDE {
            return Ok(true);
        }
        let bytes = Frozen::<BLOCK_SIZE>::allocation_size(length).ok_or(DiskFault::Unreadable)?;
        Ok(self
            .permit
            .as_mut()
            .is_some_and(|permit| permit.try_grow(bytes.saturating_sub(prepaid), true)))
    }
}

impl Flight {
    pub(super) async fn fetch_local(
        mut self,
        source: LocalSource,
        senders: &mut impl Iterator<Item = BlockSender>,
    ) -> Result<(), DiskFault> {
        let super::Fetched::Blocks(run) = &self.fetched else {
            return Err(DiskFault::Unreadable);
        };
        let block_bytes = self.cache.block_bytes;
        let range = self.object.bytes_of(run, block_bytes);
        let budget = match self.kind {
            FetchKind::Demand => &self.cache.demand,
            FetchKind::Ahead => &self.cache.speculative,
        };
        let size = usize::try_from(range.end - range.start)
            .ok()
            .and_then(|size| size.checked_next_multiple_of(BLOCK_SIZE))
            .ok_or(DiskFault::Unreadable)?;
        let _permit = budget.acquire(size).await;
        if self.reading.left_shard() {
            return Err(DiskFault::Retryable);
        }
        let file = match source {
            LocalSource::Open(file) => file,
            LocalSource::Next(path, storage) => storage
                .open_data(Path::new(&path), OpenMode::Read)
                .await
                .map_err(|_| DiskFault::Retryable)?,
        };
        let mut remaining = run.clone();
        while !remaining.is_empty() {
            let missing = match self.kind {
                FetchKind::Ahead => {
                    if self.reading.left_shard() {
                        break;
                    }
                    let Some(missing) = self.submit_ahead(&mut remaining) else {
                        break;
                    };
                    missing
                }
                FetchKind::Demand => {
                    let start = remaining.start;
                    remaining.start = remaining
                        .end
                        .min(start.saturating_add(read_width(block_bytes)));
                    start..remaining.start
                }
            };
            let missing_range = self.object.bytes_of(&missing, block_bytes);
            let blocks = read_blocks(&file, missing_range, &self.cache).await?;
            if self.kind == FetchKind::Demand {
                let mut fetching = self.cache.fetching.borrow_mut();
                for index in missing.clone() {
                    let _: Option<super::BlockFetch> =
                        fetching.remove(&self.object.block(index, block_bytes));
                }
                // A failed checksum can start a replacement read before this
                // flight ends. Drop must only retire the unfinished suffix.
                self.fetched = super::Fetched::Blocks(remaining.clone());
            }
            self.cache.keep(
                self.kind,
                &self.reading,
                self.object,
                &super::Fetched::Blocks(missing),
                &blocks,
            );
            deliver(senders, blocks);
        }
        Ok(())
    }

    // Demand can fill any part of a queued run while the file or byte
    // permit is pending. Only the part submitted now is safe to join.
    fn submit_ahead(&self, remaining: &mut Range<u64>) -> Option<Range<u64>> {
        let block_bytes = self.cache.block_bytes;
        let cache = self.cache.cache.borrow();
        let fetching = self.cache.fetching.borrow();
        let missing = |index: &u64| {
            let key = self.object.block(*index, block_bytes);
            !cache.holds(&key) && !fetching.contains_key(&key)
        };
        let start = remaining.find(missing)?;
        let limit = remaining
            .end
            .min(start.saturating_add(read_width(block_bytes)));
        let end = (remaining.start..limit)
            .find(|index| !missing(index))
            .unwrap_or(limit);
        remaining.start = end;
        let mut ahead = self.cache.fetching_ahead.borrow_mut();
        for index in start..end {
            if let Some(slot) = ahead.get_mut(&self.object.block(index, block_bytes)) {
                *slot = AheadFetch::Submitted(None);
            }
        }
        Some(start..end)
    }
}

pub(super) enum LocalSource {
    Open(WalFile),
    Next(String, WalStorage),
}

async fn read_file(
    file: &WalFile,
    offset: u64,
    length: usize,
) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
    file.read_range(offset, length)
        .await
        .map_err(|error| read_fault(offset, length as u64, &error))
}

fn read_fault(offset: u64, length: u64, error: &io::Error) -> DiskFault {
    warn!(target: "iggy.partitions.diag", plane = "partitions", offset, length, %error, "local segment read failed");
    DiskFault::Retryable
}

// Bound both the bytes and the number of vectors in one readv.
fn read_width(block_bytes: u64) -> u64 {
    (DISK_POLL_CHUNK_MAX / block_bytes).clamp(1, IOV_MAX as u64)
}

impl ReadCache {
    /// Idle payload has its own per-shard limit, independent of the read run
    /// and the live cache budget. Only whole cache blocks can be recycled.
    #[must_use]
    pub const fn idle_blocks(block_bytes: u64, cache_bytes: u64) -> u64 {
        if block_bytes == 0
            || cache_bytes < block_bytes
            || !block_bytes.is_multiple_of(BLOCK_SIZE as u64)
        {
            return 0;
        }
        IDLE_BUFFER_BYTES_MAX / block_bytes
    }

    pub(super) fn allocator(block_bytes: u64, budget: usize) -> Option<MessageAllocator> {
        let slots = Self::idle_blocks(block_bytes, budget as u64);
        MessageAllocator::new(
            usize::try_from(block_bytes).ok()?,
            usize::try_from(slots).ok()?,
        )
    }
}

const fn direct_file(file: &WalFile) -> Option<&DirectFile> {
    #[cfg(feature = "simulator")]
    let WalFile::Disk(file) = file else {
        return None;
    };
    match file {
        DataFile::Direct(file) => Some(file),
        DataFile::Buffered(_) => None,
    }
}

async fn read_blocks(file: &WalFile, range: Range<u64>, cache: &ReadCache) -> RunOutcome {
    let block_bytes = cache.block_bytes;
    let direct = direct_file(file).zip(cache.allocator.as_ref());
    let count = (range.end - range.start).div_ceil(block_bytes);
    // Sequential read-ahead usually advances by one block.
    if count == 1 {
        let length = usize::try_from(range.end - range.start).map_err(|_| DiskFault::Unreadable)?;
        let block = if let Some((disk, allocator)) = direct
            && length as u64 == block_bytes
        {
            disk.read_block(range.start, allocator.checkout())
                .await
                .map_err(|error| read_fault(range.start, block_bytes, &error))?
        } else {
            read_file(file, range.start, length).await?
        };
        return Ok(vec![Block::Local(block)]);
    }
    debug_assert!(count <= read_width(block_bytes));
    #[cfg(feature = "simulator")]
    let WalFile::Disk(file) = file else {
        let length = usize::try_from(range.end - range.start).map_err(|_| DiskFault::Unreadable)?;
        let width = usize::try_from(block_bytes).map_err(|_| DiskFault::Unreadable)?;
        let bytes = read_file(file, range.start, length).await?;
        // Evicting a block must release its bytes independently of adjacent blocks.
        return Ok(bytes
            .as_slice()
            .chunks(width)
            .map(|part| Block::Local(Owned::copy_from_slice(part).into()))
            .collect());
    };
    let count = usize::try_from(count).map_err(|_| DiskFault::Unreadable)?;
    let start = range.start;
    let mut buffers = Vec::with_capacity(count);
    for index in 0..count {
        let logical = block_bytes.min(range.end - start - index as u64 * block_bytes);
        let buffer = if let Some((_, allocator)) = direct
            && logical == block_bytes
        {
            allocator.checkout()
        } else {
            let capacity = usize::try_from(logical)
                .map_err(|_| DiskFault::Unreadable)?
                .next_multiple_of(BLOCK_SIZE);
            Owned::with_capacity(capacity)
        };
        buffers.push(buffer);
    }
    let (read, buffers) = file
        .read_vectored_at(start, buffers)
        .await
        .map_err(|error| read_fault(start, range.end - start, &error))?;
    if (read as u64) < range.end - start {
        warn!(target: "iggy.partitions.diag", plane = "partitions", start, read, required = range.end - start, "short direct segment read");
        return Err(DiskFault::Retryable);
    }
    let mut blocks = Vec::with_capacity(count);
    for (index, mut buffer) in (0..).zip(buffers) {
        let at = start + index * block_bytes;
        let logical =
            usize::try_from(block_bytes.min(range.end - at)).map_err(|_| DiskFault::Unreadable)?;
        if buffer.as_slice().len() < logical {
            return Err(DiskFault::Retryable);
        }
        buffer.truncate(logical);
        blocks.push(Block::Local(buffer.into()));
    }
    Ok(blocks)
}
