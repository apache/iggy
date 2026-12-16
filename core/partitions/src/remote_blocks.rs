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

//! What a shard reads from object stores, kept in memory: from the node's own
//! store and from the stores of its geo peers, under one budget.
//!
//! Objects are kept in blocks. The blocks a read misses come with one GET for
//! each run of adjacent ones, and the reads that miss the same block at once
//! share its GET. A poll reads a segment in chunks, and each chunk starts
//! again at the batch that the one before it cut. A poll of a later offset
//! can walk again from the same index entry. In blocks, the bytes read again
//! come from memory. A reader that goes on from its last read gets the next
//! blocks fetched ahead, and on into the object after it when the read names
//! one.
//!
//! The budget is the shard's, and every partition reads within it. What a
//! partition fetches is its own, and a partition can have a limit on it, see
//! [`PartitionReadSettings`]: a limit and not a reservation, which the
//! partition over it meets by evicting its own blocks.
//!
//! The fresh objects that the shard uploads are held whole, apart from what
//! reads fetch, until the long-term floor of every partition with a batch in
//! one passes it. A rewrite hands the end of each long-term segment it
//! stores to the cache. The bytes of a geo peer's store are served only
//! while the peer may be read, and only under the identity of the cluster
//! that owned its root when they were read.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::{Range, RangeInclusive};
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures::channel::oneshot;
use futures::future::Shared;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use iggy_object_store::{
    AHEAD_SHARE, Admission, ByteCache, Lookup, ObjectPrefix, ObjectRange, SegmentKey, SegmentObject,
};
use server_common::iobuf::{Frozen, Owned};
use server_common::sharding::IggyNamespace;
use tracing::{error, info};

use crate::poll_plan::DiskFault;
use crate::read_runtime::ReadRuntime;
use crate::remote_segments::{RemoteObjects, RemoteRange, fault};
use crate::rewrite_share::RewriteShare;

/// Blocks that the first readahead in front of a reader fetches. Each
/// sequential read after it doubles them, up to
/// [`ReadCacheSettings::read_ahead`].
pub const READ_AHEAD_START_BLOCKS: u64 = 2;

/// How long after a GET of readahead started a read may still wait for it.
///
/// Past it, the read fetches the blocks itself. A read with a deadline stops
/// at half the time left to it, if that is sooner, so that it has the time
/// for that GET.
pub const READ_AHEAD_WAIT_MAX: Duration = Duration::from_secs(1);

/// Where the node's own store is among the stores a shard's cache keeps.
pub const OWN_STORE: StoreSlot = StoreSlot(0);

/// Bytes of the fresh objects a shard uploaded that its cache holds when it
/// keeps nothing it fetched.
///
/// Not a setting: a shard always kept this much of what it uploaded, so that
/// a consumer at the tail of a geo topic reads it from memory however the
/// cache is set.
pub const FRESH_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Readers that a shard follows through their objects. Past it, the one that
/// read the longest ago is forgotten.
const READERS_MAX: usize = 256;

/// Blocks below which a partition's limit keeps nothing it fetches: the
/// least a shard's whole cache may be, so that readahead has a block of it.
pub const LIMIT_BLOCKS_MIN: u64 = AHEAD_SHARE as u64;

/// How a shard keeps what it reads from object stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadCacheSettings {
    /// Bytes that the shard keeps at most. With 0 it keeps nothing that
    /// reads fetch, and each read asks the store for exactly its range. The
    /// fresh objects it uploads are held then in [`FRESH_CACHE_BYTES`].
    pub cache_bytes: usize,
    /// Bytes of one block. The blocks of an object start at its byte 0, and
    /// its last block is shorter.
    pub block_bytes: u64,
    /// Bytes that readahead fetches in front of a sequential reader at most,
    /// in whole blocks. 0 turns readahead off.
    pub read_ahead: u64,
    /// Readahead fetches that the shard has in flight at most on each tier
    /// service, the slots of its speculative fetches. The node's own store
    /// and the copies of peers in it share one service. A service starts the
    /// fetches of a class in the order they came, and one queued behind many
    /// others can start after its reader went past its blocks.
    pub read_ahead_fetches: usize,
    /// Bytes of one readahead fetch at most, the byte cap of its speculative
    /// fetches, past which the tier service would start a fetch alone.
    /// Below one block, nothing is fetched ahead.
    pub read_ahead_fetch_bytes: u64,
}

/// What a partition's topic sets for the partition's reads through the
/// shard's cache. `None` leaves a value to the shard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionReadSettings {
    /// The most bytes of the shard's cache that the blocks the partition
    /// fetched hold: a limit, not a reservation, so what it leaves unused is
    /// there for the others. Below [`LIMIT_BLOCKS_MIN`] blocks the partition
    /// keeps nothing it fetches, and each of its reads asks the store for
    /// exactly its range.
    pub limit: Option<usize>,
    /// Bytes that readahead fetches in front of the partition's sequential
    /// readers at most, and never more than an eighth of its limit or of the
    /// shard's budget, whichever is smaller. Below
    /// [`READ_AHEAD_START_BLOCKS`] blocks, none.
    pub read_ahead: Option<u64>,
    /// Whether the partition left the shard, `None` for reads that no
    /// partition makes. The polls and rewrites that outlive it carry it.
    pub(crate) left: Option<PartitionLeft>,
    /// When the poll that reads stops waiting, `None` for reads without a
    /// deadline.
    pub(crate) deadline: Option<Instant>,
}

impl PartitionReadSettings {
    /// Every value left to the shard.
    pub const SHARD: Self = Self {
        limit: None,
        read_ahead: None,
        left: None,
        deadline: None,
    };

    /// What a topic sets: `limit` and `read_ahead`, `None` to leave either
    /// to the shard.
    #[must_use]
    pub const fn new(limit: Option<usize>, read_ahead: Option<u64>) -> Self {
        Self {
            limit,
            read_ahead,
            left: None,
            deadline: None,
        }
    }

    /// Whether the partition that reads with these left the shard: it keeps
    /// nothing in the cache from then on, and starts no GET.
    pub(crate) fn left_shard(&self) -> bool {
        self.left.as_ref().is_some_and(PartitionLeft::is_set)
    }
}

/// Whether a partition left the shard, which the partition shares with the
/// snapshots of its polls and rewrites.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionLeft(Rc<Cell<bool>>);

impl PartitionLeft {
    pub(crate) fn set(&self) {
        self.0.set(true);
    }

    fn is_set(&self) -> bool {
        self.0.get()
    }
}

/// What the cache of a shard did since the last [`ReadCache::take_metrics`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RemoteReadMetrics {
    /// Blocks that reads took from the cache.
    pub block_hits: u64,
    /// Blocks that reads fetched, or waited for while another read fetched
    /// them.
    pub block_misses: u64,
    /// First reads of blocks that readahead fetched.
    pub read_ahead_hits: u64,
    /// Blocks that readahead fetched.
    pub blocks_fetched_ahead: u64,
    /// Bytes of the GETs that reads waited for.
    pub demand_bytes: u64,
    /// Bytes of the GETs of readahead.
    pub ahead_bytes: u64,
    /// Bytes that the cache holds now.
    pub cached_bytes: u64,
    /// Bytes of the fresh objects the shard uploaded that the cache holds
    /// now for the polls of their partitions.
    pub held_bytes: u64,
    /// Fresh objects that the cache stopped holding: once the long-term
    /// floors of their partitions passed them, once every send in them was
    /// answered and none committed, or once their partitions left the shard.
    pub fresh_releases: u64,
    /// Bytes of long-term segments that rewrites handed to the cache as they
    /// stored them.
    pub carried_bytes: u64,
    /// Blocks and objects that left the cache because their partition was
    /// over its limit.
    pub limit_evictions: u64,
}

/// One of the stores whose bytes a shard's cache keeps: the node's own, or
/// the store of a geo peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreSlot(pub u8);

/// Whether a store may be read now. Every read asks, whether the cache
/// holds its bytes or not.
pub trait ReadGate {
    /// The identity of the cluster that owns the store, for a read that
    /// starts now, or `None` while nothing of the store may be read. Bytes
    /// read under one identity are never served under another.
    fn admit(&self) -> Option<u128>;
}

/// The gate of the node's own store, which is always open.
pub struct OwnStoreGate;

impl ReadGate for OwnStoreGate {
    fn admit(&self) -> Option<u128> {
        Some(0)
    }
}

/// The bytes that one shard read from object stores, which every store it
/// reads shares.
pub struct ReadCache {
    cache: RefCell<ByteCache<CacheKey, ReadOwner>>,
    /// Whether it keeps what reads fetch, or only the fresh objects the
    /// shard uploads.
    keeps_fetched: bool,
    /// The GETs that reads wait for, under each block or object they fetch.
    fetching: RefCell<BTreeMap<CacheKey, RunFetch>>,
    /// The GETs of readahead, under each block they fetch. A read waits for
    /// one only once it started, because a queued one asks the store nothing
    /// when reads fetched its blocks meanwhile, and no longer than
    /// [`READ_AHEAD_WAIT_MAX`].
    fetching_ahead: RefCell<BTreeMap<CacheKey, AheadFetch>>,
    /// Readahead fetches in flight on each tier service, under
    /// [`RemoteBlocks::ahead_service`].
    ahead_fetches: RefCell<BTreeMap<StoreSlot, usize>>,
    /// See [`ReadCacheSettings::read_ahead_fetches`].
    ahead_fetches_max: usize,
    block_bytes: u64,
    /// Blocks that readahead keeps in front of a reader at most.
    ahead_blocks_max: u64,
    /// Blocks of one GET of readahead at most.
    ahead_run_blocks_max: usize,
    readers: RefCell<Readers>,
    counted: Cell<RemoteReadMetrics>,
    held: RefCell<HeldFresh>,
    /// The blocks and objects that rewrites handed over and nobody read yet.
    /// They wait in the part of readahead, and their first reads are no
    /// readahead hits.
    carried: RefCell<BTreeSet<CacheKey>>,
}

impl ReadCache {
    /// The cache that `settings` describe. With no bytes for it, it keeps
    /// nothing that reads fetch and holds only the fresh objects the shard
    /// uploads, in [`FRESH_CACHE_BYTES`].
    #[must_use]
    pub fn new(settings: ReadCacheSettings) -> Rc<Self> {
        let keeps_fetched = settings.cache_bytes > 0;
        let budget = if keeps_fetched {
            settings.cache_bytes
        } else {
            FRESH_CACHE_BYTES
        };
        let block_bytes = settings.block_bytes.max(1);
        Rc::new(Self {
            cache: RefCell::new(ByteCache::new(budget)),
            keeps_fetched,
            fetching: RefCell::default(),
            fetching_ahead: RefCell::default(),
            ahead_fetches: RefCell::default(),
            ahead_fetches_max: settings.read_ahead_fetches,
            block_bytes,
            ahead_blocks_max: settings.read_ahead / block_bytes,
            ahead_run_blocks_max: usize::try_from(settings.read_ahead_fetch_bytes / block_bytes)
                .unwrap_or(usize::MAX),
            readers: RefCell::default(),
            counted: Cell::default(),
            held: RefCell::default(),
            carried: RefCell::default(),
        })
    }

    /// Whether it keeps what reads fetch from the store.
    #[must_use]
    pub const fn keeps_fetched(&self) -> bool {
        self.keeps_fetched
    }

    /// Readahead fetches in flight on the tier service of the store in
    /// `service`.
    fn ahead_fetches(&self, service: StoreSlot) -> usize {
        self.ahead_fetches
            .borrow()
            .get(&service)
            .copied()
            .unwrap_or(0)
    }

    /// What the cache did since the last take, and the bytes it holds.
    #[must_use]
    pub fn take_metrics(&self) -> RemoteReadMetrics {
        let mut cache = self.cache.borrow_mut();
        RemoteReadMetrics {
            cached_bytes: cache.held() as u64,
            held_bytes: cache.held_apart() as u64,
            limit_evictions: cache.take_limit_evictions(),
            ..self.counted.take()
        }
    }

    /// How `owner` reads with `settings`: its limit goes to the cache when
    /// it changed, and `None` says that it keeps nothing it fetches.
    fn reading(&self, owner: ReadOwner, settings: &PartitionReadSettings) -> Option<Reading> {
        let kept_at_least = LIMIT_BLOCKS_MIN.saturating_mul(self.block_bytes);
        let limit = settings.limit.map(|limit| {
            if (limit as u64) < kept_at_least {
                0
            } else {
                limit
            }
        });
        let budget = {
            let mut cache = self.cache.borrow_mut();
            if cache.limit(&owner) != limit {
                // Logged when the effective limit becomes zero, not on each
                // update: a share that changes while it stays below the
                // minimum keeps the limit at zero and logs nothing again.
                if let (Some(0), Some(share @ 1..)) = (limit, settings.limit) {
                    info!(
                        prefix = ?owner.prefix,
                        share,
                        kept_at_least,
                        "a partition's share of its topic's read_cache_size is below \
                         {LIMIT_BLOCKS_MIN} blocks of this node's read_cache_block_size, so it \
                         keeps nothing that its reads fetch"
                    );
                }
                cache.set_limit(owner, limit);
            }
            cache.budget()
        };
        if limit == Some(0) {
            return None;
        }
        // The shard's own readahead passed the checks of its settings.
        let ahead_blocks = if settings.read_ahead.is_none() && limit.is_none() {
            self.ahead_blocks_max
        } else {
            let wanted = settings
                .read_ahead
                .map_or(self.ahead_blocks_max, |bytes| bytes / self.block_bytes);
            let room = limit.map_or(budget, |limit| limit.min(budget));
            let within = wanted.min(room as u64 / AHEAD_SHARE as u64 / self.block_bytes);
            if within < READ_AHEAD_START_BLOCKS {
                0
            } else {
                within
            }
        };
        Some(Reading {
            owner,
            ahead_blocks,
            left: settings.left.clone(),
            deadline: settings.deadline,
        })
    }

    /// Drop every block and object kept of the store in `store`.
    fn forget_store(&self, store: StoreSlot) {
        self.cache.borrow_mut().retain(|key| key.store() != store);
    }

    /// A batch of `namespace` in the fresh object `object_id` committed, its
    /// last message at `end_offset`.
    pub(crate) fn note_fresh_commit(
        &self,
        namespace: IggyNamespace,
        object_id: u128,
        end_offset: u64,
    ) {
        let mut held = self.held.borrow_mut();
        if held.objects.is_empty() {
            return;
        }
        held.commit(namespace, object_id, end_offset);
    }

    /// Every send of the fresh object `object_id` was answered. A partition
    /// that committed none of its batches in it will never read it.
    pub(crate) fn settle_fresh(&self, object_id: u128) {
        let released = {
            let mut held = self.held.borrow_mut();
            let Some(partitions) = held.objects.get_mut(&object_id) else {
                return;
            };
            partitions.retain(|_, end_offset| end_offset.is_some());
            partitions.is_empty()
        };
        if released {
            let _: Option<BTreeMap<IggyNamespace, Option<u64>>> =
                self.held.borrow_mut().objects.remove(&object_id);
            self.release_fresh(object_id);
        }
    }

    /// The long-term floor of `namespace` reached `floor`, so its polls of
    /// the offsets up to it read long-term segments.
    pub(crate) fn passed_fresh(&self, namespace: IggyNamespace, floor: u64) {
        let released = {
            let mut held = self.held.borrow_mut();
            if held.by_end.is_empty() {
                return;
            }
            held.passed(namespace, floor)
        };
        for object_id in released {
            self.release_fresh(object_id);
        }
    }

    /// `namespace` left the shard, and reads none of what the shard holds.
    pub(crate) fn forget_fresh(&self, namespace: IggyNamespace) {
        let released = self.held.borrow_mut().forget(namespace);
        for object_id in released {
            self.release_fresh(object_id);
        }
    }

    /// Whether the fresh object `object_id` of the node's own store is still
    /// held for the polls of its partitions.
    #[cfg(test)]
    pub(crate) fn holds_fresh(&self, object_id: u128) -> bool {
        self.cache
            .borrow()
            .is_held(&CacheKey::Whole(ObjectId::own_fresh(object_id)))
    }

    /// Hold the fresh object `fresh_id` of `key`, which the partitions
    /// `partitions` read until their long-term floors pass it.
    fn hold_fresh(
        &self,
        key: CacheKey,
        fresh_id: u128,
        bytes: Bytes,
        partitions: impl IntoIterator<Item = IggyNamespace>,
    ) {
        let mut cache = self.cache.borrow_mut();
        let Some((bytes, taken)) = held_within(bytes, cache.held_limit()) else {
            return;
        };
        cache.insert(key, bytes, taken, Admission::Held);
        let mut held = self.held.borrow_mut();
        // Uploads end in any order, so the objects the cache let go of are
        // not the ones with the lowest ids.
        for let_go in cache.take_let_go() {
            if let CacheKey::Whole(ObjectId {
                name: ObjectName::Fresh(object_id),
                ..
            }) = let_go
            {
                held.drop_object(object_id);
            }
        }
        if cache.is_held(&key) {
            let _: Option<BTreeMap<IggyNamespace, Option<u64>>> = held.objects.insert(
                fresh_id,
                partitions
                    .into_iter()
                    .map(|namespace| (namespace, None))
                    .collect(),
            );
        }
    }

    /// The fresh object `object_id` leaves the held ones. With nothing else
    /// cached it leaves the cache too, and otherwise it is evicted as bytes
    /// nobody read. One that the cache released on its own counts once.
    fn release_fresh(&self, object_id: u128) {
        let key = CacheKey::Whole(ObjectId::own_fresh(object_id));
        let mut cache = self.cache.borrow_mut();
        let held = cache.is_held(&key);
        if self.keeps_fetched {
            cache.release(&key);
        } else {
            cache.remove(&key);
        }
        if held {
            let mut counted = self.counted.get();
            counted.fresh_releases += 1;
            self.counted.set(counted);
        }
    }

    /// The cached ones of `blocks`, `None` for the others, and whether the
    /// read goes on where a reader was expected to.
    fn look_up(
        &self,
        object: ObjectId,
        blocks: RangeInclusive<u64>,
        follows: Option<&Expectation>,
    ) -> (Vec<Option<Bytes>>, bool) {
        let first = *blocks.start();
        // The reader's last read counted these. Counted again, every block
        // of one pass would look like one that readers came back to.
        let read_through = follows.and_then(|last_read| last_read.last_block(self.block_bytes));
        let mut sequential = follows.is_some();
        let mut found = Vec::with_capacity(usize::try_from(blocks.end() - first + 1).unwrap_or(0));
        let mut counted = self.counted.get();
        let mut cache = self.cache.borrow_mut();
        for index in blocks {
            let key = CacheKey::Block { object, index };
            let bytes = if read_through.is_some_and(|through| index <= through) {
                cache.peek(&key)
            } else {
                match cache.read(&key) {
                    Lookup::Hit(bytes) => Some(bytes),
                    Lookup::AheadHit(bytes) => {
                        if !self.first_carried_read(&key) {
                            counted.read_ahead_hits += 1;
                        }
                        sequential |= index == first;
                        Some(bytes)
                    }
                    Lookup::Miss => None,
                }
            };
            if bytes.is_some() {
                counted.block_hits += 1;
            } else {
                counted.block_misses += 1;
            }
            found.push(bytes);
        }
        self.counted.set(counted);
        (found, sequential)
    }

    /// Take the ones of the blocks `missing` of `object` that the cache holds
    /// by now to their places in `found`. The read counted them as missed.
    fn read_fetched(
        &self,
        object: ObjectId,
        missing: &mut Vec<(usize, u64)>,
        found: &mut [Option<Bytes>],
    ) {
        let mut counted = self.counted.get();
        let mut cache = self.cache.borrow_mut();
        missing.retain(|(slot, index)| {
            let key = CacheKey::Block {
                object,
                index: *index,
            };
            found[*slot] = match cache.read(&key) {
                Lookup::Hit(bytes) => Some(bytes),
                Lookup::AheadHit(bytes) => {
                    if !self.first_carried_read(&key) {
                        counted.read_ahead_hits += 1;
                    }
                    Some(bytes)
                }
                Lookup::Miss => None,
            };
            found[*slot].is_none()
        });
        self.counted.set(counted);
    }

    /// The blocks that readahead keeps in front of a sequential reader whose
    /// last readahead kept `last_window` there, at most `most`.
    fn next_window(last_window: u64, most: u64) -> u64 {
        let window = if last_window == 0 {
            READ_AHEAD_START_BLOCKS
        } else {
            last_window.saturating_mul(2)
        };
        window.min(most)
    }

    /// Whether a GET of readahead for `keys` would fetch anything that the
    /// cache or a GET that reads wait for does not hold already.
    fn wants_ahead(&self, mut keys: impl Iterator<Item = CacheKey>) -> bool {
        let cache = self.cache.borrow();
        let fetching = self.fetching.borrow();
        keys.any(|key| !cache.holds(&key) && !fetching.contains_key(&key))
    }

    /// Whether `key` is a first read of what a rewrite handed over, which
    /// readahead did not fetch. Its next reads are none.
    fn first_carried_read(&self, key: &CacheKey) -> bool {
        self.carried.borrow_mut().remove(key)
    }

    /// Keep what a GET of `kind` for `reading` fetched of `object`, unless
    /// its partition left the shard since. The blocks of readahead that
    /// reads `joined` are kept as read, and so is all of a demand GET, which
    /// has no `joined`.
    fn keep(
        &self,
        kind: FetchKind,
        joined: Option<&BTreeSet<CacheKey>>,
        reading: &Reading,
        (object, fetched): (ObjectId, &Fetched),
        blocks: &[Bytes],
    ) {
        if !reading.left_shard() {
            let owner = reading.owner;
            let mut cache = self.cache.borrow_mut();
            let mut carried = self.carried.borrow_mut();
            for (key, bytes) in fetched.keys(object).zip(blocks) {
                // Readahead may have fetched it meanwhile, and then the read
                // that this GET was for is its first.
                if kind == FetchKind::Ahead || matches!(cache.read(&key), Lookup::Miss) {
                    let _: bool = carried.remove(&key);
                    let unread = joined.is_some_and(|joined| !joined.contains(&key));
                    let admission = if unread {
                        Admission::Ahead
                    } else {
                        Admission::Read
                    };
                    cache.insert_owned(key, bytes.clone(), bytes.len(), admission, owner);
                }
            }
        }
        let bytes: u64 = blocks.iter().map(|bytes| bytes.len() as u64).sum();
        let mut counted = self.counted.get();
        match kind {
            FetchKind::Demand => counted.demand_bytes += bytes,
            FetchKind::Ahead => {
                counted.blocks_fetched_ahead += blocks.len() as u64;
                counted.ahead_bytes += bytes;
            }
        }
        self.counted.set(counted);
    }
}

/// The reads of one store through a shard's [`ReadCache`].
pub struct RemoteBlocks {
    cache: Rc<ReadCache>,
    store: StoreSlot,
    gate: Rc<dyn ReadGate>,
    demand: Rc<dyn RemoteObjects>,
    /// Reads for readahead. Their class starts only while no demand fetch
    /// waits, so a read waits for one only once it started.
    ahead: Rc<dyn RemoteObjects>,
    /// The store whose tier service runs the GETs, which bounds how many of
    /// readahead are in flight. [`Self::store`], unless several stores are
    /// read through one service.
    ahead_service: StoreSlot,
    /// The identity that the gate admitted last, `None` before it admitted
    /// one or once it refused.
    admitted: Cell<Option<u128>>,
    /// Runs the GETs, see [`crate::RemoteSegments::with_runtime`].
    runtime: Rc<dyn ReadRuntime>,
}

impl RemoteBlocks {
    /// The reads of the store in `store`, through `demand` for what a read
    /// waits for and `ahead` for readahead, once `gate` admits them. Their
    /// GETs run on `runtime`.
    pub(crate) fn new(
        cache: Rc<ReadCache>,
        store: StoreSlot,
        gate: Rc<dyn ReadGate>,
        demand: Rc<dyn RemoteObjects>,
        ahead: Rc<dyn RemoteObjects>,
        runtime: Rc<dyn ReadRuntime>,
    ) -> Self {
        Self {
            cache,
            store,
            gate,
            demand,
            ahead,
            ahead_service: store,
            admitted: Cell::new(None),
            runtime,
        }
    }

    /// The reads of the node's own store.
    pub(crate) fn own(
        cache: Rc<ReadCache>,
        demand: Rc<dyn RemoteObjects>,
        ahead: Rc<dyn RemoteObjects>,
        runtime: Rc<dyn ReadRuntime>,
    ) -> Self {
        Self::new(
            cache,
            OWN_STORE,
            Rc::new(OwnStoreGate),
            demand,
            ahead,
            runtime,
        )
    }

    /// Run the GETs on `runtime`.
    #[must_use]
    pub(crate) fn with_runtime(mut self, runtime: Rc<dyn ReadRuntime>) -> Self {
        self.runtime = runtime;
        self
    }

    /// Count readahead with that of the node's own store, whose tier service
    /// runs the GETs.
    #[must_use]
    pub(crate) const fn on_own_service(mut self) -> Self {
        self.ahead_service = OWN_STORE;
        self
    }

    pub(crate) const fn cache(&self) -> &Rc<ReadCache> {
        &self.cache
    }

    /// How the partition whose incarnation `prefix` names in this store reads
    /// with `settings`, `None` for one that keeps nothing it fetches. Its
    /// limit takes effect here, at its first read after it changed.
    pub(crate) fn reading(
        &self,
        prefix: ObjectPrefix,
        settings: &PartitionReadSettings,
    ) -> Option<Reading> {
        self.cache.reading(self.owner(prefix), settings)
    }

    /// The partition whose incarnation `prefix` names in this store left the
    /// shard: what it holds goes.
    pub(crate) fn forget_reader(&self, prefix: ObjectPrefix) {
        self.cache
            .cache
            .borrow_mut()
            .remove_owner(&self.owner(prefix));
    }

    const fn owner(&self, prefix: ObjectPrefix) -> ReadOwner {
        ReadOwner {
            store: self.store,
            prefix,
        }
    }

    /// Exactly `range` of the segment object that `source` reads: the blocks
    /// it covers from the cache, and the others with one GET for each run of
    /// adjacent ones. `key_of` names the object of a segment. Readahead goes
    /// on into `next`, the segment after it. `poll_offset` is the offset that
    /// the poll reads next, when it knows one.
    pub(crate) async fn read_segment(
        &self,
        reading: Reading,
        source: &RemoteRange,
        key_of: &dyn Fn(&RemoteRange) -> String,
        range: Range<u64>,
        next: Option<&RemoteRange>,
        poll_offset: Option<u64>,
    ) -> Result<Frozen<4096>, DiskFault> {
        let identity = self.admit()?;
        let object = ObjectId::segment(self.store, identity, source);
        let object_key = || key_of(source);
        let next_key = next.map(|next| move || key_of(next));
        let next = next.zip(next_key.as_ref()).map(|(next, next_key)| {
            let next_key: &dyn Fn() -> String = next_key;
            (ObjectId::segment(self.store, identity, next), next_key)
        });
        let (first, found) = self
            .blocks(reading, object, &object_key, &range, next, poll_offset)
            .await?;
        assemble(&found, first, self.cache.block_bytes, &range)
    }

    /// Whether the cache holds every block of `range` of the segment object
    /// that `source` reads, so that a read of it asks the store nothing.
    pub(crate) fn holds_segment(&self, source: &RemoteRange, range: &Range<u64>) -> bool {
        let Ok(identity) = self.admit() else {
            return false;
        };
        let object = ObjectId::segment(self.store, identity, source);
        let cache = self.cache.cache.borrow();
        object
            .blocks_of(range, self.cache.block_bytes)
            .is_none_or(|mut blocks| {
                blocks.all(|index| cache.holds(&CacheKey::Block { object, index }))
            })
    }

    /// Drop the blocks of `range` of the segment object that `source` reads,
    /// whose bytes are not what the store holds, so that the next read
    /// fetches them again.
    pub(crate) fn forget_segment(&self, source: &RemoteRange, range: &Range<u64>) {
        let Ok(identity) = self.admit() else {
            return;
        };
        let object = ObjectId::segment(self.store, identity, source);
        let Some(blocks) = object.blocks_of(range, self.cache.block_bytes) else {
            return;
        };
        let mut cache = self.cache.cache.borrow_mut();
        for index in blocks {
            cache.remove(&CacheKey::Block { object, index });
        }
    }

    /// The `.index` object of the segment that `source` reads, which
    /// `key_of` names, whole and at most `cap` bytes. Its size is what the
    /// store says, and the reads that miss it at once share one GET.
    pub(crate) async fn read_segment_index(
        &self,
        reading: Reading,
        source: &RemoteRange,
        key_of: &dyn Fn() -> String,
        cap: u64,
    ) -> Result<Bytes, DiskFault> {
        let identity = self.admit()?;
        let object = ObjectId {
            store: self.store,
            owner: identity,
            name: ObjectName::Segment {
                key: SegmentKey {
                    object: SegmentObject::Index,
                    ..source.key
                },
                keyed_end_offset: source.keyed_end_offset,
            },
            end: None,
        };
        self.read_whole(&reading, object, key_of, cap).await
    }

    /// Hold the whole fresh object `object_id`, which this shard has just
    /// uploaded, until the long-term floors of `partitions` pass it. Only the
    /// node's own store holds what it uploads.
    pub(crate) fn hold_fresh(
        &self,
        object_id: u128,
        bytes: Bytes,
        partitions: impl IntoIterator<Item = IggyNamespace>,
    ) {
        if self.store != OWN_STORE {
            return;
        }
        let key = CacheKey::Whole(ObjectId::own_fresh(object_id));
        self.cache.hold_fresh(key, object_id, bytes, partitions);
    }

    /// The whole fresh object `object_id` while this shard holds it. Not
    /// counted as a read of it: once its data is in a long-term segment,
    /// nothing reads it, however often it was read before.
    pub(crate) fn held_fresh(&self, object_id: u128) -> Option<Bytes> {
        let owner = self.admit().ok()?;
        let object = self
            .cache
            .cache
            .borrow()
            .peek(&CacheKey::Whole(self.fresh(owner, object_id)))?;
        let mut counted = self.cache.counted.get();
        counted.block_hits += 1;
        self.cache.counted.set(counted);
        Some(object)
    }

    /// `range` of the fresh object `object_id`, which `key_of` names, in
    /// blocks of the cache. The store tells where the object ends. The
    /// blocks are the reader's, whoever else reads them later.
    pub(crate) async fn read_fresh(
        &self,
        reading: Reading,
        object_id: u128,
        key_of: &dyn Fn() -> String,
        range: Range<u64>,
    ) -> Result<Bytes, DiskFault> {
        let identity = self.admit()?;
        let object = self.fresh(identity, object_id);
        let (first, found) = self
            .blocks(reading, object, key_of, &range, None, None)
            .await?;
        assemble_bytes(&found, first, self.cache.block_bytes, &range)
    }

    /// `range` of the fresh object `object_id` when the cache holds it,
    /// whole or in blocks, without counting a read of it. The pieces of the
    /// blocks that hold it are not copied together.
    pub(crate) fn peek_fresh(&self, object_id: u128, range: &Range<u64>) -> Option<Vec<Bytes>> {
        let owner = self.admit().ok()?;
        let object = self.fresh(owner, object_id);
        let cache = self.cache.cache.borrow();
        if let Some(whole) = cache.peek(&CacheKey::Whole(object)) {
            return slice_of(&whole, 0, range).map(|bytes| vec![bytes]);
        }
        let block_bytes = self.cache.block_bytes;
        let pieces = object
            .blocks_of(range, block_bytes)?
            .map(|index| {
                let block = cache.peek(&CacheKey::Block { object, index })?;
                let part = piece(&block, index * block_bytes, range)?;
                Some(block.slice_ref(part))
            })
            .collect::<Option<Vec<_>>>()?;
        let len: u64 = pieces.iter().map(|piece| piece.len() as u64).sum();
        (len == range.end - range.start).then_some(pieces)
    }

    const fn fresh(&self, owner: u128, object_id: u128) -> ObjectId {
        ObjectId {
            store: self.store,
            owner,
            name: ObjectName::Fresh(object_id),
            end: None,
        }
    }

    /// Keep what a reader just behind a rewrite reads next of the long-term
    /// segment the rewrite stored: its whole index `index_bytes`, and the end
    /// of its `log`, as much as waits for a reader in the part of the cache
    /// that readahead takes beside the index. `source` reads the segment's
    /// `.log`.
    ///
    /// They count towards the limit of the segment's partition, as of its
    /// last read, and take at most an eighth of it.
    ///
    /// The blocks are copied a stride at a time, a block larger than a
    /// stride in several, giving way to the shard's other tasks by `share`
    /// in between: an eighth of a large cache takes milliseconds to copy.
    /// The index goes in last, so it is the newest of what waits there and
    /// the last of it to go. Once the partition that reads with `settings`
    /// leaves the shard, nothing more of it goes in.
    pub(crate) async fn carry_segment(
        &self,
        source: &RemoteRange,
        log: &[u8],
        index_bytes: &[u8],
        settings: &PartitionReadSettings,
        share: &mut RewriteShare,
    ) {
        let Ok(identity) = self.admit() else {
            return;
        };
        let owner = self.owner(source.key.prefix);
        let object = ObjectId::segment(self.store, identity, source);
        let index_object = ObjectId {
            name: ObjectName::Segment {
                key: SegmentKey {
                    object: SegmentObject::Index,
                    ..source.key
                },
                keyed_end_offset: source.keyed_end_offset,
            },
            end: None,
            ..object
        };
        let block_bytes = self.cache.block_bytes;
        let owner_room = {
            let cache = self.cache.cache.borrow();
            let budget = cache.budget();
            cache
                .limit(&owner)
                .map_or(budget, |limit| limit.min(budget))
        };
        if (owner_room as u64) < LIMIT_BLOCKS_MIN.saturating_mul(block_bytes) {
            return;
        }
        let share_bytes = (owner_room / AHEAD_SHARE) as u64;
        // The index waits in the same share, and the oldest of it goes first.
        // Alone past the share, it would wait there all the same.
        let Some(tail_room) = share_bytes.checked_sub(index_bytes.len() as u64) else {
            return;
        };
        let first = (log.len() as u64)
            .saturating_sub(tail_room)
            .div_ceil(block_bytes);
        let Some(tail) = usize::try_from(first * block_bytes)
            .ok()
            .and_then(|from| log.get(from..))
        else {
            return;
        };
        let mut carried_bytes = 0;
        let block_len = usize::try_from(block_bytes).unwrap_or(usize::MAX);
        'blocks: for (index, block) in (first..).zip(tail.chunks(block_len)) {
            let mut copy = BytesMut::with_capacity(block.len());
            let mut rest = block;
            while !rest.is_empty() {
                let room = share.room().await;
                // The cache forgot what it kept under another identity.
                if settings.left_shard() || self.admit() != Ok(identity) {
                    break 'blocks;
                }
                let (part, after) = rest.split_at(rest.len().min(room));
                copy.extend_from_slice(part);
                share.took(part.len());
                rest = after;
            }
            let key = CacheKey::Block { object, index };
            let _: bool = self.cache.carried.borrow_mut().insert(key);
            self.cache.cache.borrow_mut().insert_owned(
                key,
                copy.freeze(),
                block.len(),
                Admission::Ahead,
                owner,
            );
            carried_bytes += block.len();
        }
        let left = settings.left_shard();
        let same_identity = self.admit() == Ok(identity);
        let mut cache = self.cache.cache.borrow_mut();
        let mut carried = self.cache.carried.borrow_mut();
        if !left && same_identity {
            let index_key = CacheKey::Whole(index_object);
            let _: bool = carried.insert(index_key);
            cache.insert_owned(
                index_key,
                Bytes::copy_from_slice(index_bytes),
                index_bytes.len(),
                Admission::Ahead,
                owner,
            );
            carried_bytes += index_bytes.len();
        }
        // Only what the cache still holds may be read as handed over.
        carried.retain(|key| cache.holds(key));
        drop((cache, carried));
        if left {
            return;
        }
        let mut counted = self.cache.counted.get();
        counted.carried_bytes += carried_bytes as u64;
        self.cache.counted.set(counted);
    }

    /// The identity under which the store is read now. Once it moves, no
    /// read reaches the blocks kept under the last one, so they go.
    fn admit(&self) -> Result<u128, DiskFault> {
        let admitted = self.gate.admit();
        if let Some(last) = self.admitted.replace(admitted)
            && admitted != Some(last)
        {
            self.cache.forget_store(self.store);
        }
        // A store that refuses reads now fails them as a store that does not
        // answer, which a later poll can get past.
        admitted.ok_or(DiskFault::Retryable)
    }

    /// The blocks of `object` that hold `range`, from the first of them on,
    /// for the reader that `reading` describes.
    async fn blocks(
        &self,
        reading: Reading,
        object: ObjectId,
        key_of: &dyn Fn() -> String,
        range: &Range<u64>,
        next: Option<(ObjectId, &dyn Fn() -> String)>,
        poll_offset: Option<u64>,
    ) -> Result<(u64, Vec<Bytes>), DiskFault> {
        // A poll that outlives its partition reads a block at a time, and
        // starts no GET for it.
        if reading.left_shard() {
            return Err(DiskFault::Retryable);
        }
        let cache = &self.cache;
        let Some(blocks) = object.blocks_of(range, cache.block_bytes) else {
            return Ok((0, Vec::new()));
        };
        let first = *blocks.start();
        let last = *blocks.end();
        let follows = cache
            .readers
            .borrow_mut()
            .follow(object, range, poll_offset);
        let (mut found, sequential) = cache.look_up(object, blocks, follows.as_ref());
        let window = if sequential {
            ReadCache::next_window(
                follows.map_or(0, |last_read| last_read.window),
                reading.ahead_blocks,
            )
        } else {
            0
        };
        cache.readers.borrow_mut().record(Expectation {
            object,
            read: range.clone(),
            poll_offset,
            window,
        });
        let missing = (first..)
            .zip(&found)
            .enumerate()
            .filter(|(_, (_, bytes))| bytes.is_none())
            .map(|(slot, (index, _))| (slot, index));
        let mut waits = self.fetch_missing(&reading, object, key_of, missing, true);
        self.read_ahead(&reading, (object, key_of), last, window, next, poll_offset);
        // Every GET runs in a task of its own, so the order of the waits
        // holds none back. What one GET of readahead fails to bring is asked
        // for while the others still run.
        let mut ahead: FuturesUnordered<_> = waits
            .ahead
            .into_iter()
            .map(|joined| async move {
                let first_fetched = joined.fetch.first;
                let left = joined.until.saturating_duration_since(self.runtime.now());
                let fetched = self.runtime.timeout(left, joined.fetch.blocks()).await;
                // Readahead fails no read, which then fetches the blocks itself.
                let fetched = fetched.and_then(Result::ok).unwrap_or_default();
                (joined.blocks, first_fetched, fetched)
            })
            .collect();
        while let Some((joined, first_fetched, fetched)) = ahead.next().await {
            let mut unanswered = Vec::new();
            for (slot, index) in joined {
                match block_of(&fetched, first_fetched, index) {
                    Some(bytes) => found[slot] = Some(bytes),
                    None => unanswered.push((slot, index)),
                }
            }
            if unanswered.is_empty() {
                continue;
            }
            if reading.left_shard() {
                return Err(DiskFault::Retryable);
            }
            // Another read may have fetched them during the waits.
            cache.read_fetched(object, &mut unanswered, &mut found);
            let again = self.fetch_missing(&reading, object, key_of, unanswered, false);
            waits.demand.extend(again.demand);
        }
        for (slot, index, fetch) in waits.demand {
            found[slot] = Some(fetch.block(index).await?);
        }
        let found = found.into_iter().collect::<Option<Vec<_>>>();
        Ok((first, found.ok_or(DiskFault::Retryable)?))
    }

    /// The whole `object`, of at most `cap` bytes, for `reading`.
    async fn read_whole(
        &self,
        reading: &Reading,
        object: ObjectId,
        key_of: &dyn Fn() -> String,
        cap: u64,
    ) -> Result<Bytes, DiskFault> {
        if reading.left_shard() {
            return Err(DiskFault::Retryable);
        }
        let whole = CacheKey::Whole(object);
        let cached = self.cache.cache.borrow_mut().read(&whole);
        let mut counted = self.cache.counted.get();
        let found = match cached {
            Lookup::Hit(bytes) => Some(bytes),
            Lookup::AheadHit(bytes) => {
                if !self.cache.first_carried_read(&whole) {
                    counted.read_ahead_hits += 1;
                }
                Some(bytes)
            }
            Lookup::Miss => None,
        };
        if found.is_some() {
            counted.block_hits += 1;
        } else {
            counted.block_misses += 1;
        }
        self.cache.counted.set(counted);
        if let Some(bytes) = found {
            return Ok(bytes);
        }
        let joined = self.cache.fetching.borrow().get(&whole).cloned();
        let fetch = joined.unwrap_or_else(|| {
            self.start_fetch(
                FetchKind::Demand,
                reading,
                object,
                key_of,
                Fetched::Whole { cap },
            )
        });
        fetch.block(0).await
    }

    /// Start the GETs of the `missing` blocks of `object`, each with its
    /// place in the read, or join the ones that fetch them already. With
    /// `join_ahead` that includes readahead's, from when they start, see
    /// [`READ_AHEAD_WAIT_MAX`].
    fn fetch_missing(
        &self,
        reading: &Reading,
        object: ObjectId,
        key_of: &dyn Fn() -> String,
        missing: impl IntoIterator<Item = (usize, u64)>,
        join_ahead: bool,
    ) -> Waits {
        let mut waits = Waits::default();
        let mut unfetched: Vec<(usize, u64)> = Vec::new();
        {
            let fetching = self.cache.fetching.borrow();
            let fetching_ahead = self.cache.fetching_ahead.borrow();
            for (slot, index) in missing {
                let key = CacheKey::Block { object, index };
                if let Some(fetch) = fetching.get(&key) {
                    waits.demand.push((slot, index, fetch.clone()));
                } else if let Some((ahead, until)) = fetching_ahead
                    .get(&key)
                    .filter(|_| join_ahead)
                    .and_then(|ahead| {
                        let until = ahead.join(key, self.runtime.now(), reading.deadline)?;
                        Some((ahead, until))
                    })
                {
                    match waits.ahead.last_mut() {
                        Some(joined) if joined.fetch.first == ahead.fetch.first => {
                            joined.blocks.push((slot, index));
                        }
                        _ => waits.ahead.push(JoinedAhead {
                            fetch: ahead.fetch.clone(),
                            blocks: vec![(slot, index)],
                            until,
                        }),
                    }
                } else {
                    unfetched.push((slot, index));
                }
            }
        }
        for run in unfetched.chunk_by(|(_, before), (_, after)| before + 1 == *after) {
            let (Some((_, start)), Some((_, end))) = (run.first(), run.last()) else {
                continue;
            };
            let fetched = Fetched::Blocks(*start..end + 1);
            let fetch = self.start_fetch(FetchKind::Demand, reading, object, key_of, fetched);
            waits.demand.extend(
                run.iter()
                    .map(|(slot, index)| (*slot, *index, fetch.clone())),
            );
        }
        waits
    }

    /// Fetch the `window` blocks after block `last` of `object` that no
    /// cache or GET holds, and past its end the first ones of `next`, for a
    /// poll that reads `poll_offset` next. Each object comes with its key.
    fn read_ahead(
        &self,
        reading: &Reading,
        (object, key_of): (ObjectId, &dyn Fn() -> String),
        last: u64,
        window: u64,
        next: Option<(ObjectId, &dyn Fn() -> String)>,
        poll_offset: Option<u64>,
    ) {
        let block_bytes = self.cache.block_bytes;
        let Some(last_block) = object.last_block(block_bytes) else {
            return;
        };
        let reach = last.saturating_add(window);
        let through = reach.min(last_block);
        self.fetch_ahead(reading, object, key_of, last + 1..=through);
        // A reader that reached the end of the object, or whose readahead
        // did, goes on in `next`, even one that takes each object in one
        // read and so never had a window.
        let Some((next, next_key_of)) = next.filter(|_| reach >= last_block) else {
            return;
        };
        let Some(next_last) = next.last_block(block_bytes) else {
            return;
        };
        // The reader's first read of `next` goes on with this window.
        self.cache.readers.borrow_mut().record(Expectation {
            object: next,
            read: 0..0,
            poll_offset,
            window,
        });
        if reach > through {
            self.fetch_ahead(
                reading,
                next,
                next_key_of,
                0..=(reach - through - 1).min(next_last),
            );
        }
    }

    /// Fetch the ones of `blocks` of `object` that no cache or GET holds,
    /// unless too many readahead fetches of its tier service are in flight.
    /// No GET of readahead is longer than its byte cap allows.
    fn fetch_ahead(
        &self,
        reading: &Reading,
        object: ObjectId,
        key_of: &dyn Fn() -> String,
        blocks: RangeInclusive<u64>,
    ) {
        let read_cache = &self.cache;
        if blocks.is_empty()
            || read_cache.ahead_run_blocks_max == 0
            || read_cache.ahead_fetches(self.ahead_service) >= read_cache.ahead_fetches_max
        {
            return;
        }
        let missing: Vec<u64> = {
            let cache = self.cache.cache.borrow();
            let fetching = self.cache.fetching.borrow();
            let fetching_ahead = self.cache.fetching_ahead.borrow();
            blocks
                .filter(|index| {
                    let key = CacheKey::Block {
                        object,
                        index: *index,
                    };
                    !cache.holds(&key)
                        && !fetching.contains_key(&key)
                        && !fetching_ahead.contains_key(&key)
                })
                .collect()
        };
        let runs = missing
            .chunk_by(|before, after| before + 1 == *after)
            .flat_map(|run| run.chunks(read_cache.ahead_run_blocks_max));
        for run in runs {
            let (Some(start), Some(end)) = (run.first(), run.last()) else {
                continue;
            };
            if read_cache.ahead_fetches(self.ahead_service) >= read_cache.ahead_fetches_max {
                return;
            }
            let _: RunFetch = self.start_fetch(
                FetchKind::Ahead,
                reading,
                object,
                key_of,
                Fetched::Blocks(*start..end + 1),
            );
        }
    }

    /// Start one GET of `fetched` of `object` for `reading` in a task of its
    /// own, which keeps what it fetched whether anyone still waits for it or
    /// not.
    fn start_fetch(
        &self,
        kind: FetchKind,
        reading: &Reading,
        object: ObjectId,
        key_of: &dyn Fn() -> String,
        fetched: Fetched,
    ) -> RunFetch {
        let (done, awaited) = oneshot::channel();
        let fetch = RunFetch {
            first: fetched.first(),
            fetched: awaited.shared(),
        };
        let flight = Flight::begin(self, kind, reading.clone(), object, fetched, &fetch);
        let key = key_of();
        self.runtime.spawn(
            async move {
                let outcome = flight.fetch(&key).await;
                // Every read that waited may have reached its deadline.
                let _: Option<()> = done.send(outcome).ok();
            }
            .boxed_local(),
        );
        fetch
    }
}

/// The fresh objects that a shard uploaded and holds, with the partitions
/// that may still read each.
#[derive(Default)]
struct HeldFresh {
    /// Each partition with a batch in an object, and the last offset of its
    /// batches there once one committed.
    objects: BTreeMap<u128, BTreeMap<IggyNamespace, Option<u64>>>,
    /// The last committed offset of each partition in each object, so that a
    /// floor finds the objects it passed without a walk of the others.
    by_end: BTreeSet<(IggyNamespace, u64, u128)>,
}

impl HeldFresh {
    fn commit(&mut self, namespace: IggyNamespace, object_id: u128, end_offset: u64) {
        let Some(last) = self
            .objects
            .get_mut(&object_id)
            .and_then(|partitions| partitions.get_mut(&namespace))
        else {
            return;
        };
        if let Some(before) = *last {
            if before >= end_offset {
                return;
            }
            let _: bool = self.by_end.remove(&(namespace, before, object_id));
        }
        *last = Some(end_offset);
        let _: bool = self.by_end.insert((namespace, end_offset, object_id));
    }

    /// Drop `namespace` from the objects whose batches of it end at or below
    /// `floor`, and return the objects no partition reads any more.
    fn passed(&mut self, namespace: IggyNamespace, floor: u64) -> Vec<u128> {
        let passed: Vec<(IggyNamespace, u64, u128)> = self
            .by_end
            .range((namespace, 0, 0)..=(namespace, floor, u128::MAX))
            .copied()
            .collect();
        let mut released = Vec::new();
        for row in passed {
            let _: bool = self.by_end.remove(&row);
            let (_, _, object_id) = row;
            if let Some(partitions) = self.objects.get_mut(&object_id) {
                let _: Option<Option<u64>> = partitions.remove(&namespace);
                if partitions.is_empty() {
                    let _: Option<BTreeMap<IggyNamespace, Option<u64>>> =
                        self.objects.remove(&object_id);
                    released.push(object_id);
                }
            }
        }
        released
    }

    /// Drop `namespace` from every object, and return the objects no
    /// partition reads any more.
    fn forget(&mut self, namespace: IggyNamespace) -> Vec<u128> {
        let mut released = Vec::new();
        for (object_id, partitions) in &mut self.objects {
            if let Some(Some(end_offset)) = partitions.remove(&namespace) {
                let _: bool = self.by_end.remove(&(namespace, end_offset, *object_id));
            }
            if partitions.is_empty() {
                released.push(*object_id);
            }
        }
        for object_id in &released {
            let _: Option<BTreeMap<IggyNamespace, Option<u64>>> = self.objects.remove(object_id);
        }
        released
    }

    fn drop_object(&mut self, object_id: u128) {
        let Some(partitions) = self.objects.remove(&object_id) else {
            return;
        };
        for (namespace, end_offset) in partitions {
            if let Some(end_offset) = end_offset {
                let _: bool = self.by_end.remove(&(namespace, end_offset, object_id));
            }
        }
    }
}

/// The partition that reads an entry, as the cache counts what each one
/// holds: its incarnation's prefix in the store in `store`. A prefix names one
/// incarnation of one partition in a store, so a partition that comes back
/// after it left is another owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ReadOwner {
    store: StoreSlot,
    prefix: ObjectPrefix,
}

/// How one partition reads through the cache.
#[derive(Debug, Clone)]
pub struct Reading {
    owner: ReadOwner,
    /// Blocks that readahead keeps in front of its readers at most.
    ahead_blocks: u64,
    /// See [`PartitionReadSettings::left`].
    left: Option<PartitionLeft>,
    /// See [`PartitionReadSettings::deadline`].
    deadline: Option<Instant>,
}

impl Reading {
    fn left_shard(&self) -> bool {
        self.left.as_ref().is_some_and(PartitionLeft::is_set)
    }
}

/// An object as the cache names it: in which store, under whose identity,
/// which object, and where it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ObjectId {
    store: StoreSlot,
    /// The identity of the cluster that owned the store when the bytes
    /// were read.
    owner: u128,
    name: ObjectName,
    /// Where the bytes that reads take end, which is where the last block
    /// ends. `None` for an object whose end the store tells.
    end: Option<u64>,
}

/// Which object of a store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ObjectName {
    Segment {
        key: SegmentKey,
        keyed_end_offset: Option<u64>,
    },
    /// A fresh object, by its id.
    Fresh(u128),
}

impl ObjectId {
    /// The fresh object `object_id` of the node's own store.
    const fn own_fresh(object_id: u128) -> Self {
        Self {
            store: OWN_STORE,
            owner: 0,
            name: ObjectName::Fresh(object_id),
            end: None,
        }
    }

    const fn segment(store: StoreSlot, owner: u128, source: &RemoteRange) -> Self {
        Self {
            store,
            owner,
            name: ObjectName::Segment {
                key: source.key,
                keyed_end_offset: source.keyed_end_offset,
            },
            end: Some(source.range.end),
        }
    }

    /// The blocks of `block_bytes` that hold `range`, `None` for an empty
    /// one.
    fn blocks_of(&self, range: &Range<u64>, block_bytes: u64) -> Option<RangeInclusive<u64>> {
        let end = self.end.map_or(range.end, |end| range.end.min(end));
        (range.start < end).then(|| range.start / block_bytes..=(range.end - 1) / block_bytes)
    }

    /// The last block, `None` while the end of the object is unknown.
    fn last_block(&self, block_bytes: u64) -> Option<u64> {
        self.end.map(|end| end.saturating_sub(1) / block_bytes)
    }

    /// The bytes of the blocks `run` of `block_bytes`.
    fn bytes_of(&self, run: &Range<u64>, block_bytes: u64) -> Range<u64> {
        let start = run.start.saturating_mul(block_bytes);
        let end = run.end.saturating_mul(block_bytes);
        start..self.end.map_or(end, |object_end| end.min(object_end))
    }
}

/// What the cache keeps: one block of an object, or a whole object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CacheKey {
    Block { object: ObjectId, index: u64 },
    Whole(ObjectId),
}

impl CacheKey {
    const fn store(&self) -> StoreSlot {
        match self {
            Self::Block { object, .. } | Self::Whole(object) => object.store,
        }
    }
}

/// What one GET fetches of an object.
#[derive(Debug, Clone)]
enum Fetched {
    /// A run of adjacent blocks.
    Blocks(Range<u64>),
    /// The whole object, which is at most `cap` bytes.
    Whole { cap: u64 },
}

impl Fetched {
    /// The block a [`RunFetch`] of this starts at.
    const fn first(&self) -> u64 {
        match self {
            Self::Blocks(run) => run.start,
            Self::Whole { .. } => 0,
        }
    }

    /// The key of every block or object this fetches of `object`, in the
    /// order of the bytes a GET of it returns.
    fn keys(&self, object: ObjectId) -> impl Iterator<Item = CacheKey> + use<> {
        let (run, whole) = match self {
            Self::Blocks(run) => (run.clone(), None),
            Self::Whole { .. } => (0..0, Some(CacheKey::Whole(object))),
        };
        run.map(move |index| CacheKey::Block { object, index })
            .chain(whole)
    }
}

/// How a GET ended: the blocks it fetched, the first one first, or the
/// whole object alone.
type RunOutcome = Result<Rc<[Bytes]>, DiskFault>;

/// A GET of a run of adjacent blocks, or of a whole object, in a task of its
/// own.
#[derive(Clone)]
struct RunFetch {
    /// The first block of the run.
    first: u64,
    fetched: Shared<oneshot::Receiver<RunOutcome>>,
}

impl RunFetch {
    /// Block `index` of the run, once the GET ends.
    async fn block(self, index: u64) -> Result<Bytes, DiskFault> {
        let first = self.first;
        let blocks = self.blocks().await?;
        // A run can end early only where its object does, so a block past
        // the run's end is past the object's end.
        block_of(&blocks, first, index).ok_or(DiskFault::Tiered)
    }

    /// Every block of the run, once the GET ends.
    async fn blocks(self) -> RunOutcome {
        // The sender goes only with a task that its runtime dropped.
        self.fetched.await.map_err(|_| DiskFault::Retryable)?
    }
}

/// Block `index` out of `blocks`, whose first one is block `first`.
fn block_of(blocks: &[Bytes], first: u64, index: u64) -> Option<Bytes> {
    let at = usize::try_from(index.checked_sub(first)?).ok()?;
    blocks.get(at).cloned()
}

/// The GETs that the missing blocks of a read come with.
#[derive(Default)]
struct Waits {
    /// Each block with its place in the read, its index and its GET.
    demand: Vec<(usize, u64, RunFetch)>,
    ahead: Vec<JoinedAhead>,
}

/// A GET of readahead that a read waits for.
struct JoinedAhead {
    fetch: RunFetch,
    /// The place in the read and the index of each block that it waits for.
    blocks: Vec<(usize, u64)>,
    /// When the read stops waiting.
    until: Instant,
}

/// A GET of readahead, which reads may join once it started.
#[derive(Clone)]
struct AheadFetch {
    fetch: RunFetch,
    state: Rc<AheadState>,
}

impl AheadFetch {
    /// Join it for the block `key`, in a read that ends at `deadline`, and
    /// return when to stop waiting for it. `None` while it is queued and once
    /// it ran for [`READ_AHEAD_WAIT_MAX`].
    fn join(&self, key: CacheKey, now: Instant, deadline: Option<Instant>) -> Option<Instant> {
        let mut until = self.state.started.get()? + READ_AHEAD_WAIT_MAX;
        if let Some(deadline) = deadline {
            until = until.min(now + deadline.saturating_duration_since(now) / 2);
        }
        if until <= now {
            return None;
        }
        let _: bool = self.state.joined.borrow_mut().insert(key);
        Some(until)
    }
}

/// What became of a GET of readahead after it was queued.
#[derive(Default)]
struct AheadState {
    /// When its job started, if that still wanted its blocks.
    started: Cell<Option<Instant>>,
    /// The blocks that reads wait for, which it fetches as read, not as
    /// readahead.
    joined: RefCell<BTreeSet<CacheKey>>,
}

/// Who a GET is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FetchKind {
    /// Reads that wait for it.
    Demand,
    /// Readahead, which reads wait for only once it started.
    Ahead,
}

/// One GET, listed under each block or object it fetches until its task
/// ends.
struct Flight {
    cache: Rc<ReadCache>,
    objects: Rc<dyn RemoteObjects>,
    kind: FetchKind,
    reading: Reading,
    object: ObjectId,
    fetched: Fetched,
    /// `None` for a demand GET.
    ahead: Option<Rc<AheadState>>,
    /// See [`RemoteBlocks::ahead_service`].
    ahead_service: StoreSlot,
    runtime: Rc<dyn ReadRuntime>,
}

impl Flight {
    fn begin(
        blocks: &RemoteBlocks,
        kind: FetchKind,
        reading: Reading,
        object: ObjectId,
        fetched: Fetched,
        fetch: &RunFetch,
    ) -> Self {
        let cache = Rc::clone(&blocks.cache);
        let keys = fetched.keys(object);
        let (objects, ahead) = match kind {
            FetchKind::Demand => {
                cache
                    .fetching
                    .borrow_mut()
                    .extend(keys.map(|key| (key, fetch.clone())));
                (&blocks.demand, None)
            }
            FetchKind::Ahead => {
                let state = Rc::new(AheadState::default());
                let ahead = AheadFetch {
                    fetch: fetch.clone(),
                    state: Rc::clone(&state),
                };
                cache
                    .fetching_ahead
                    .borrow_mut()
                    .extend(keys.map(|key| (key, ahead.clone())));
                *cache
                    .ahead_fetches
                    .borrow_mut()
                    .entry(blocks.ahead_service)
                    .or_default() += 1;
                (&blocks.ahead, Some(state))
            }
        };
        Self {
            cache,
            objects: Rc::clone(objects),
            kind,
            reading,
            object,
            fetched,
            ahead,
            ahead_service: blocks.ahead_service,
            runtime: Rc::clone(&blocks.runtime),
        }
    }

    /// GET what the flight fetches from the object `key` and keep it.
    /// Nothing of a failed or short GET is kept. Readahead that waited for
    /// its slot until reads fetched its blocks asks the store nothing.
    async fn fetch(self, key: &str) -> RunOutcome {
        let block_bytes = self.cache.block_bytes;
        let range = match &self.fetched {
            Fetched::Blocks(run) => self.object.bytes_of(run, block_bytes),
            Fetched::Whole { cap } => 0..*cap,
        };
        let fetched = match &self.ahead {
            None => match self.objects.get_range(key, range.clone()).await {
                Ok(fetched) => fetched,
                Err(error) => return Err(fault(key, &error)),
            },
            Some(state) => {
                let cache = Rc::clone(&self.cache);
                let keys = self.fetched.keys(self.object);
                let state = Rc::clone(state);
                let runtime = Rc::clone(&self.runtime);
                let wanted = Box::new(move || {
                    let wanted = cache.wants_ahead(keys);
                    state.started.set(wanted.then(|| runtime.now()));
                    wanted
                });
                match self.objects.get_range_if(key, range.clone(), wanted).await {
                    Ok(Some(fetched)) => fetched,
                    Ok(None) | Err(_) => return Err(DiskFault::Retryable),
                }
            }
        };
        let bytes = self.checked(key, &range, fetched)?;
        let blocks: Rc<[Bytes]> = match &self.fetched {
            // One allocation for each block, so evicting a block frees its
            // bytes.
            Fetched::Blocks(_) => bytes
                .chunks(usize::try_from(block_bytes).unwrap_or(usize::MAX))
                .map(Bytes::copy_from_slice)
                .collect(),
            Fetched::Whole { .. } => Rc::from([Bytes::copy_from_slice(&bytes)]),
        };
        let joined = self.ahead.as_ref().map(|ahead| ahead.joined.borrow());
        self.cache.keep(
            self.kind,
            joined.as_deref(),
            &self.reading,
            (self.object, &self.fetched),
            &blocks,
        );
        Ok(blocks)
    }

    /// The bytes of `fetched` when they are all of `range` that the object
    /// holds: exactly the range, or for an object whose end the store tells,
    /// the range cut inside its last block, or anywhere for a whole object.
    fn checked(
        &self,
        key: &str,
        range: &Range<u64>,
        fetched: ObjectRange,
    ) -> Result<Bytes, DiskFault> {
        let asked = range.end - range.start;
        let returned = fetched.bytes.len() as u64;
        let ends_inside = match &self.fetched {
            Fetched::Blocks(_) => returned + self.cache.block_bytes > asked,
            Fetched::Whole { .. } => true,
        };
        let complete = returned == asked
            || (self.object.end.is_none()
                && returned < asked
                && ends_inside
                && range.start + returned == fetched.size);
        if complete {
            return Ok(fetched.bytes);
        }
        if self.kind == FetchKind::Demand {
            error!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                key,
                start = range.start,
                asked,
                returned,
                size = fetched.size,
                "remote poll: the object is shorter than its reader expects"
            );
        }
        Err(DiskFault::Tiered)
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        let keys = self.fetched.keys(self.object);
        match self.kind {
            FetchKind::Demand => {
                let mut fetching = self.cache.fetching.borrow_mut();
                for key in keys {
                    let _: Option<RunFetch> = fetching.remove(&key);
                }
            }
            FetchKind::Ahead => {
                let mut fetching_ahead = self.cache.fetching_ahead.borrow_mut();
                for key in keys {
                    let _: Option<AheadFetch> = fetching_ahead.remove(&key);
                }
                let mut ahead_fetches = self.cache.ahead_fetches.borrow_mut();
                if let Some(in_flight) = ahead_fetches.get_mut(&self.ahead_service) {
                    *in_flight = in_flight.saturating_sub(1);
                    if *in_flight == 0 {
                        let _: Option<usize> = ahead_fetches.remove(&self.ahead_service);
                    }
                }
            }
        }
    }
}

/// The last read of a reader, which its next read goes on from when it reads
/// in order.
#[derive(Debug, Clone)]
struct Expectation {
    object: ObjectId,
    read: Range<u64>,
    /// The offset that the poll which read was to read next, when it knew
    /// one.
    poll_offset: Option<u64>,
    /// Blocks that readahead keeps in front of the reader, 0 for none.
    window: u64,
}

impl Expectation {
    /// The next read of a sequential reader starts no earlier than this one
    /// did and no later than where it ended, and starts later, ends later or
    /// is for a later offset. A poll that goes on reads again the batch this
    /// one cut, and a poll of a later offset walks again from the same index
    /// entry, as far as this one or further. The same bytes for the same
    /// offset are read again.
    fn continued_by(&self, object: ObjectId, read: &Range<u64>, poll_offset: Option<u64>) -> bool {
        let later_offset = matches!(
            (self.poll_offset, poll_offset),
            (Some(last), Some(next)) if next > last
        );
        self.object == object
            && (self.read.start..=self.read.end).contains(&read.start)
            && (read.start > self.read.start || read.end > self.read.end || later_offset)
    }

    /// The last block the read took, `None` for a reader that took none of
    /// the object yet.
    fn last_block(&self, block_bytes: u64) -> Option<u64> {
        (!self.read.is_empty()).then(|| (self.read.end - 1) / block_bytes)
    }
}

/// The readers expected to read on, the one that read last at the back.
#[derive(Default)]
struct Readers {
    expected: VecDeque<Expectation>,
}

impl Readers {
    /// The expectation that a read of `read` of `object` for `poll_offset`
    /// meets, which leaves the table.
    fn follow(
        &mut self,
        object: ObjectId,
        read: &Range<u64>,
        poll_offset: Option<u64>,
    ) -> Option<Expectation> {
        let at = self
            .expected
            .iter()
            .rposition(|expectation| expectation.continued_by(object, read, poll_offset))?;
        self.expected.remove(at)
    }

    fn record(&mut self, expectation: Expectation) {
        // Readahead names the start of the next object on each read near the
        // end of one, and one row is enough.
        if let Some(at) = self.expected.iter().position(|recorded| {
            recorded.object == expectation.object && recorded.read == expectation.read
        }) {
            let _: Option<Expectation> = self.expected.remove(at);
        }
        if self.expected.len() >= READERS_MAX {
            let _: Option<Expectation> = self.expected.pop_front();
        }
        self.expected.push_back(expectation);
    }
}

/// `range` of an object out of its adjacent blocks of `block_bytes` in
/// `found`, the first of which is block `first`.
fn assemble(
    found: &[Bytes],
    first: u64,
    block_bytes: u64,
    range: &Range<u64>,
) -> Result<Frozen<4096>, DiskFault> {
    let len = usize::try_from(range.end - range.start).map_err(|_| DiskFault::Tiered)?;
    let mut owned = Owned::<4096>::with_capacity(len);
    for (index, block) in (first..).zip(found) {
        let piece = piece(block, index * block_bytes, range).ok_or(DiskFault::Tiered)?;
        owned.extend_from_slice(piece);
    }
    if owned.as_slice().len() != len {
        return Err(DiskFault::Tiered);
    }
    Ok(Frozen::from(owned))
}

/// `range` of an object out of its adjacent blocks of `block_bytes` in
/// `found`, the first of which is block `first`. A range inside one block is
/// a view of it.
fn assemble_bytes(
    found: &[Bytes],
    first: u64,
    block_bytes: u64,
    range: &Range<u64>,
) -> Result<Bytes, DiskFault> {
    if let [block] = found {
        return slice_of(block, first * block_bytes, range).ok_or(DiskFault::Tiered);
    }
    let len = usize::try_from(range.end - range.start).map_err(|_| DiskFault::Tiered)?;
    let mut bytes = BytesMut::with_capacity(len);
    for (index, block) in (first..).zip(found) {
        bytes.extend_from_slice(piece(block, index * block_bytes, range).ok_or(DiskFault::Tiered)?);
    }
    if bytes.len() != len {
        return Err(DiskFault::Tiered);
    }
    Ok(bytes.freeze())
}

/// `range` of an object out of `bytes`, which start at byte `at` of it,
/// when they hold all of it.
fn slice_of(bytes: &Bytes, at: u64, range: &Range<u64>) -> Option<Bytes> {
    let start = usize::try_from(range.start.checked_sub(at)?).ok()?;
    let end = usize::try_from(range.end.checked_sub(at)?).ok()?;
    (start <= end && end <= bytes.len()).then(|| bytes.slice(start..end))
}

/// `buffer` as the cache holds it, and the memory it takes, or `None` for
/// a buffer longer than `limit`, which the cache would refuse, so it is not
/// copied first.
///
/// A buffer that grew by doubling takes up to twice its length. One with no
/// other owner is kept as it is while its capacity is within `limit`, so
/// holding it copies nothing. Any other buffer is copied to its length: one
/// that is shared can take more memory than this owner can measure.
fn held_within(buffer: Bytes, limit: usize) -> Option<(Bytes, usize)> {
    if buffer.len() > limit {
        return None;
    }
    let exact = |bytes: &[u8]| (Bytes::copy_from_slice(bytes), bytes.len());
    Some(match buffer.try_into_mut() {
        Ok(unique) if unique.capacity() <= limit => {
            let held = unique.capacity();
            (unique.freeze(), held)
        }
        Ok(unique) => exact(&unique),
        Err(shared) => exact(&shared),
    })
}

/// The part of `range` of an object that `block`, which starts at byte `at`
/// of it, holds.
fn piece<'a>(block: &'a [u8], at: u64, range: &Range<u64>) -> Option<&'a [u8]> {
    let from = range.start.max(at) - at;
    let to = range.end.min(at + block.len() as u64).saturating_sub(at);
    block.get(usize::try_from(from).ok()?..usize::try_from(to).ok()?)
}

#[cfg(test)]
mod tests;
