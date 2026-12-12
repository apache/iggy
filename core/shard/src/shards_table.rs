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

//! Which shard of this node owns each partition: the per-shard routing table
//! and the placement rule that picks the owner of a new partition.

use hash32::{Hasher, Murmur3Hasher};
use server_common::sharding::{IggyNamespace, PARTITION_MASK, PARTITION_SHIFT, PartitionLocation};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::hash::Hasher as _;
use std::ops::Bound::{Excluded, Unbounded};

/// Lookup table that maps partition namespaces to their owning shard.
///
/// Implementations can be:
/// - A shared concurrent map (`DashMap`, papaya, etc.) referenced by all shards.
/// - A per-shard local `HashMap` replica, updated via a
///   broadcast when partitions are created, deleted, or moved.
pub trait ShardsTable {
    /// Returns the shard id that owns `namespace`, or `None` if the
    /// namespace is not yet registered (partition not created or update
    /// hasn't propagated).
    fn shard_for(&self, namespace: IggyNamespace) -> Option<u16>;

    /// Epoch (`Partition::created_revision`) stored on the row, if any.
    /// The reconciler compares it to the committed value to detect a
    /// stale local partition after slab-key reuse.
    fn epoch_for(&self, namespace: IggyNamespace) -> Option<u64>;

    /// Writes the row of `namespace`, replacing any row it had.
    fn insert(&self, namespace: IggyNamespace, location: PartitionLocation);

    /// Removes the row of `namespace` and returns it, `None` when it had none.
    fn remove(&self, namespace: &IggyNamespace) -> Option<PartitionLocation>;

    /// Every namespace that has a row, in no set order.
    fn namespaces(&self) -> Vec<IggyNamespace>;
}

/// Always-`None` impl. Satisfies the trait for test / simulator paths
/// that never route via the table (e.g. [`crate::IggyShard::without_inbox`]).
/// Do not use in production: the router drops any partition frame whose
/// `shard_for` returns `None`, so a real cluster wired to this impl would
/// silently shed every partition request.
impl ShardsTable for () {
    fn shard_for(&self, _namespace: IggyNamespace) -> Option<u16> {
        None
    }

    fn epoch_for(&self, _namespace: IggyNamespace) -> Option<u64> {
        None
    }

    fn insert(&self, _namespace: IggyNamespace, _location: PartitionLocation) {}

    fn remove(&self, _namespace: &IggyNamespace) -> Option<PartitionLocation> {
        None
    }

    fn namespaces(&self) -> Vec<IggyNamespace> {
        Vec::new()
    }
}

/// Shards table backed by [`papaya::HashMap`], whose lookups take no lock.
///
/// One shard owns a table, and only that shard writes it or walks it.
pub struct PapayaShardsTable {
    inner: papaya::HashMap<IggyNamespace, PartitionLocation>,
    /// The namespaces of `inner` in key order. The map has no cursor, and a
    /// walk in parts needs one ([`Self::namespaces_after`]). Written together
    /// with `inner`, and never borrowed across an `.await`.
    ordered: RefCell<BTreeSet<IggyNamespace>>,
}

impl Default for PapayaShardsTable {
    fn default() -> Self {
        Self::new()
    }
}

impl PapayaShardsTable {
    /// An empty table.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: papaya::HashMap::new(),
            ordered: RefCell::new(BTreeSet::new()),
        }
    }

    /// An empty table with room for `capacity` rows before it grows.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: papaya::HashMap::with_capacity(capacity),
            ordered: RefCell::new(BTreeSet::new()),
        }
    }

    /// The namespaces after `after` in key order, at most `limit` of them,
    /// from the first one for `None`. A walk in parts passes the last
    /// namespace it got, so it holds no place in the table between two
    /// parts, and a row written or removed between them cannot break it.
    #[must_use]
    pub fn namespaces_after(
        &self,
        after: Option<IggyNamespace>,
        limit: usize,
    ) -> Vec<IggyNamespace> {
        self.ordered
            .borrow()
            .range((after.map_or(Unbounded, Excluded), Unbounded))
            .take(limit)
            .copied()
            .collect()
    }
}

impl ShardsTable for PapayaShardsTable {
    fn shard_for(&self, namespace: IggyNamespace) -> Option<u16> {
        let guard = self.inner.guard();
        self.inner.get(&namespace, &guard).map(|loc| *loc.shard_id)
    }

    fn epoch_for(&self, namespace: IggyNamespace) -> Option<u64> {
        let guard = self.inner.guard();
        self.inner.get(&namespace, &guard).map(|loc| loc.epoch)
    }

    fn insert(&self, namespace: IggyNamespace, location: PartitionLocation) {
        if self.inner.pin().insert(namespace, location).is_none() {
            let _: bool = self.ordered.borrow_mut().insert(namespace);
        }
    }

    fn remove(&self, namespace: &IggyNamespace) -> Option<PartitionLocation> {
        let guard = self.inner.guard();
        let removed = self.inner.remove(namespace, &guard).copied();
        if removed.is_some() {
            let _: bool = self.ordered.borrow_mut().remove(namespace);
        }
        removed
    }

    /// Snapshot: papaya guards cannot escape the call site.
    fn namespaces(&self) -> Vec<IggyNamespace> {
        let guard = self.inner.guard();
        self.inner.iter(&guard).map(|(ns, _)| *ns).collect()
    }
}

/// The shards of one node that host partitions and their placement rule.
///
/// The router, reconciler and recovery all use this rule. Each receiver
/// resolves ownership locally. Different shard configurations can require
/// forwarding to another shard and splitting commit batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionShards {
    count: u16,
    skip_shard_zero: bool,
}

impl PartitionShards {
    /// `count` is the node's shard count. With `skip_shard_zero` and more than
    /// one shard, no partition lands on shard 0, which runs the metadata plane.
    #[must_use]
    pub const fn new(count: u16, skip_shard_zero: bool) -> Self {
        // The config validator and the shard ctors guarantee a shard. A zero
        // count would otherwise surface as an opaque remainder-by-zero panic.
        debug_assert!(count > 0, "shard count must be > 0");
        Self {
            count,
            skip_shard_zero,
        }
    }

    /// Every shard of the node, shard 0 included.
    #[must_use]
    pub const fn shard_count(self) -> u16 {
        self.count
    }

    /// Whether partitions avoid shard 0 on a node with more than one shard,
    /// see [`Self::new`].
    #[must_use]
    pub const fn skip_shard_zero(self) -> bool {
        self.skip_shard_zero
    }

    /// The shards that own partitions. The per-node partition budgets split
    /// between them only. Boot refuses `skip_shard_zero` on a node with one
    /// shard, and that shard still owns every partition here, so a test shard
    /// built that way cannot divide by zero.
    #[must_use]
    pub const fn owner_count(self) -> u16 {
        if self.skip_shard_zero && self.count > 1 {
            self.count - 1
        } else {
            self.count
        }
    }

    /// The lowest shard that owns partitions. The shards below it own none.
    #[must_use]
    pub const fn first_owner(self) -> u16 {
        self.count - self.owner_count()
    }

    /// The shard that owns the partition at `namespace`.
    #[must_use]
    pub fn shard_for(self, namespace: &IggyNamespace) -> u16 {
        self.shard_for_consensus_ns(namespace.inner())
    }

    /// The local owner of a packed partition group. The router handles metadata separately.
    /// Each aligned block of partition IDs visits every owner once. Advancing the start
    /// after each block breaks repeated alignment with round-robin partition leaders.
    #[must_use]
    pub fn shard_for_consensus_ns(self, ns: u64) -> u16 {
        let partition = (ns >> PARTITION_SHIFT) & PARTITION_MASK;
        let mut hasher = Murmur3Hasher::default();
        hasher.write_u64(ns & !(PARTITION_MASK << PARTITION_SHIFT));
        let base = u64::from(hasher.finish32() >> 16);
        let owners = u64::from(self.owner_count());
        let cycle = partition / owners;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the remainder is below the u16 owner count"
        )]
        let index = ((base + partition + cycle) % owners) as u16;
        self.first_owner() + index
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use server_common::sharding::{MAX_PARTITIONS, MAX_STREAMS, MAX_TOPICS, ShardId};

    const SHARD_COUNTS: [u16; 5] = [1, 2, 3, 4, 8];
    /// Enough namespaces that every shard of the largest count gets one.
    const NAMESPACES: u64 = 4096;

    fn owners(shards: PartitionShards) -> BTreeSet<u16> {
        (0..NAMESPACES)
            .map(|ns| shards.shard_for_consensus_ns(ns))
            .collect()
    }

    #[test]
    fn given_skip_and_several_shards_when_placing_should_use_every_shard_but_zero() {
        for count in SHARD_COUNTS.into_iter().filter(|count| *count > 1) {
            let shards = PartitionShards::new(count, true);
            assert_eq!(
                owners(shards),
                (1..count).collect::<BTreeSet<_>>(),
                "{count} shards"
            );
            assert_eq!(shards.owner_count(), count - 1, "{count} shards");
            assert_eq!(shards.first_owner(), 1, "{count} shards");
        }
    }

    #[test]
    fn given_one_shard_when_placing_should_always_pick_shard_zero() {
        for skip_shard_zero in [false, true] {
            let shards = PartitionShards::new(1, skip_shard_zero);
            assert_eq!(
                owners(shards),
                BTreeSet::from([0]),
                "skip_shard_zero = {skip_shard_zero}"
            );
            assert_eq!(
                shards.owner_count(),
                1,
                "skip_shard_zero = {skip_shard_zero}"
            );
            assert_eq!(
                shards.first_owner(),
                0,
                "skip_shard_zero = {skip_shard_zero}"
            );
        }
    }

    #[test]
    fn given_four_partitions_when_placed_on_four_shards_should_use_every_owner() {
        let shards = PartitionShards::new(4, false);
        assert_eq!(
            [0, 1, 2, 3].map(|id| shards.shard_for(&IggyNamespace::new(0, 0, id))),
            [1, 2, 3, 0]
        );
    }

    #[test]
    fn given_two_topics_when_placing_twelve_partitions_should_spread_each_topic() {
        for skip in [false, true] {
            let shards = PartitionShards::new(32, skip);
            let owners = [0, 1].map(|topic| {
                std::array::from_fn::<_, 12, _>(|partition| {
                    shards.shard_for(&IggyNamespace::new(0, topic, partition))
                })
            });
            if skip {
                assert_eq!(
                    owners,
                    [
                        [27, 28, 29, 30, 31, 1, 2, 3, 4, 5, 6, 7],
                        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
                    ]
                );
            } else {
                assert_eq!(
                    owners,
                    [
                        [5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        [25, 26, 27, 28, 29, 30, 31, 0, 1, 2, 3, 4]
                    ]
                );
            }
        }
    }

    #[test]
    fn given_aligned_ranges_when_placing_partitions_should_balance_owner_counts() {
        for count in [1, 2, 3, 8, 31, 32, u16::MAX] {
            for skip in [false, true] {
                let shards = PartitionShards::new(count, skip);
                let owners = usize::from(shards.owner_count());
                for length in [0, 1, owners - 1, owners, owners + 1, 2 * owners + 7] {
                    for first in [0, (MAX_PARTITIONS - length) / owners * owners] {
                        let mut loads = vec![0u32; owners];
                        for partition in first..first + length {
                            let ns = IggyNamespace::new(MAX_STREAMS - 1, MAX_TOPICS - 1, partition);
                            let owner = shards.shard_for(&ns);
                            loads[usize::from(owner - shards.first_owner())] += 1;
                        }
                        assert!(loads.iter().max().unwrap() - loads.iter().min().unwrap() <= 1);
                    }
                }
            }
        }
    }

    #[test]
    fn given_round_robin_leaders_when_placing_full_cycles_should_use_every_owner_per_leader() {
        for replicas in [2, 3, 5, 7] {
            for owners in [replicas, 2 * replicas, 4 * replicas] {
                for skip in [false, true] {
                    let shards = PartitionShards::new(
                        u16::try_from(owners + usize::from(skip)).unwrap(),
                        skip,
                    );
                    let mut loads = vec![vec![0; owners]; replicas];
                    for partition in 0..owners * owners {
                        let owner = shards.shard_for(&IggyNamespace::new(0, 1, partition));
                        loads[partition % replicas][usize::from(owner - shards.first_owner())] += 1;
                    }
                    assert!(
                        loads
                            .iter()
                            .flatten()
                            .all(|count| *count == owners / replicas)
                    );
                }
            }
        }
    }

    #[test]
    fn given_the_largest_namespace_when_placing_should_advance_within_the_last_block() {
        let last = IggyNamespace::new(MAX_STREAMS - 1, MAX_TOPICS - 1, MAX_PARTITIONS - 1);
        let previous = IggyNamespace::new(MAX_STREAMS - 1, MAX_TOPICS - 1, MAX_PARTITIONS - 2);
        for skip in [false, true] {
            let shards = PartitionShards::new(u16::MAX, skip);
            let owner = shards.shard_for(&previous);
            let next = if owner == shards.shard_count() - 1 {
                shards.first_owner()
            } else {
                owner + 1
            };
            assert_eq!(shards.shard_for(&last), next);
            assert_eq!(shards.shard_for_consensus_ns(last.inner()), next);
        }
    }

    #[test]
    fn given_sparse_partitions_when_placing_across_cycles_should_allow_shared_owners() {
        let shards = PartitionShards::new(32, false);
        assert_eq!(
            shards.shard_for(&IggyNamespace::new(0, 1, 0)),
            shards.shard_for(&IggyNamespace::new(0, 1, 63))
        );
    }

    /// The walk in parts must name each row once, in key order, whatever
    /// order the rows were written in, and no row that was removed.
    #[test]
    fn given_written_and_removed_rows_when_walking_in_parts_should_name_each_row_once_in_key_order()
    {
        const PART: usize = 2;
        let table = PapayaShardsTable::new();
        let location = |epoch| PartitionLocation::new(ShardId::new(1), epoch);
        let namespaces = [5, 1, 4, 2, 3].map(|stream| IggyNamespace::new(stream, 0, 0));
        for namespace in namespaces {
            table.insert(namespace, location(1));
        }
        table.insert(namespaces[0], location(2));
        assert!(table.remove(&namespaces[2]).is_some());
        assert!(table.remove(&namespaces[2]).is_none());

        let mut walked = Vec::new();
        let mut after = None;
        loop {
            let part = table.namespaces_after(after, PART);
            walked.extend(&part);
            if part.len() < PART {
                break;
            }
            after = part.last().copied();
        }

        assert_eq!(
            walked,
            [1, 2, 3, 5].map(|stream| IggyNamespace::new(stream, 0, 0))
        );
        assert_eq!(table.epoch_for(namespaces[0]), Some(2));
        let mut snapshot = table.namespaces();
        snapshot.sort_unstable();
        assert_eq!(
            snapshot, walked,
            "the walk and the map must hold the same rows"
        );
    }

    #[test]
    fn given_a_partition_when_placing_should_put_it_on_the_shard_of_its_consensus_group() {
        for count in SHARD_COUNTS {
            for skip_shard_zero in [false, true] {
                let shards = PartitionShards::new(count, skip_shard_zero);
                for partition in 0..64 {
                    let namespace = IggyNamespace::new(1, 2, partition);
                    assert_eq!(
                        shards.shard_for(&namespace),
                        shards.shard_for_consensus_ns(namespace.inner()),
                        "{shards:?}, partition {partition}"
                    );
                }
            }
        }
    }
}
