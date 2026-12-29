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

//! What the round shard and shard 0 hand each other. The round shard runs
//! the rounds of the node and so learns which partitions are crowded, while
//! shard 0 lists the node's own objects in the bucket and hands out the
//! peers' positions, which needs the crowded partitions. On a node that keeps
//! its partitions off shard 0 those are two shards.

use std::collections::BTreeSet;
use std::rc::Rc;

use iggy_object_store::PositionsObject;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::StoredPositions;
use server_common::sharding::IggyNamespace;

use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, ShardFrame};

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// The shard that runs the node's rounds, the lowest one that owns
    /// partitions. Only it and the shards above it report to the rounds. On
    /// a node that keeps its partitions off shard 0, the round that an offset
    /// store waits for so does not wait for the metadata plane there.
    /// The round shard owns partitions, so a round puts its objects in a job
    /// class of its own, [`iggy_object_store::TierJobClass::PositionsUpload`],
    /// and a round of many logs does not delay the fresh uploads of its
    /// producers.
    #[must_use]
    pub const fn geo_round_shard(&self) -> u16 {
        self.partition_shards.first_owner()
    }

    /// Crowded partitions reported by all shards on this node. The round
    /// shard writes them after each round and relays them to shard 0, see
    /// [`Self::relay_crowded_partitions`].
    #[must_use]
    pub fn crowded_geo_partitions(&self) -> Rc<BTreeSet<IggyNamespace>> {
        Rc::clone(&self.geo_positions.crowded_partitions.borrow())
    }

    /// Seed what the round shard stored with this node's own objects that
    /// shard 0 found in the bucket after a restart, so a former leader
    /// refreshes stale partitions it now follows. When the round shard is
    /// another shard, shard 0 hands it the objects it did not hand it yet.
    pub fn seed_own_positions<'a>(
        &self,
        objects: impl Iterator<Item = (&'a str, &'a PositionsObject)>,
    ) {
        let round_shard = self.geo_round_shard();
        if self.id == round_shard {
            self.seed_listed_positions(objects);
            return;
        }
        if self.id != 0 {
            return;
        }
        let replica = self.partition_consensus.self_replica_id;
        let mut handed = self.geo_positions.own_handed.borrow_mut();
        let mut listed = BTreeSet::new();
        let mut unhanded = Vec::new();
        for (etag, object) in objects.filter(|(_, object)| object.key.replica == replica) {
            let _: bool = listed.insert(object.key.clone());
            if !handed.contains(&object.key) {
                unhanded.push((etag.to_owned(), object.clone()));
            }
        }
        // A deleted object leaves the listing, so one that comes back is
        // handed again, as the round shard forgets the log it deleted.
        handed.retain(|key| listed.contains(key));
        if unhanded.is_empty() {
            return;
        }
        let keys: Vec<_> = unhanded
            .iter()
            .map(|(_, object)| object.key.clone())
            .collect();
        let Some(sender) = self.senders.get(usize::from(round_shard)) else {
            return;
        };
        // Refused objects stay unhanded, so the next listing offers them
        // again.
        if sender
            .try_send(ShardFrame::lifecycle(
                LifecycleFrame::OwnGeoPositionsListed(unhanded),
            ))
            .is_ok()
        {
            handed.extend(keys);
        }
    }

    /// The round shard takes the node's own objects that shard 0 listed, see
    /// [`Self::seed_own_positions`].
    pub(crate) fn on_own_geo_positions_listed(&self, objects: &[(String, PositionsObject)]) {
        if self.id != self.geo_round_shard() {
            return;
        }
        self.seed_listed_positions(objects.iter().map(|(etag, object)| (etag.as_str(), object)));
    }

    /// Hand shard 0 the crowded partitions of the node when they changed
    /// since it took them last. A refused frame leaves shard 0 with the set
    /// it took last, and the next round offers the new one again.
    pub(super) fn relay_crowded_partitions(&self) {
        if self.id == 0 {
            return;
        }
        let crowded = self.crowded_geo_partitions();
        let mut relayed = self.geo_positions.crowded_relayed.borrow_mut();
        if *relayed == crowded {
            return;
        }
        let Some(sender) = self.senders.first() else {
            return;
        };
        if sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::GeoCrowdedPartitions(
                BTreeSet::clone(&crowded),
            )))
            .is_ok()
        {
            *relayed = crowded;
        }
    }

    /// Shard 0 takes the crowded partitions that the round shard relays, see
    /// [`Self::relay_crowded_partitions`].
    pub(crate) fn on_geo_crowded_partitions(&self, crowded: BTreeSet<IggyNamespace>) {
        *self.geo_positions.crowded_partitions.borrow_mut() = Rc::new(crowded);
    }

    fn seed_listed_positions<'a>(
        &self,
        objects: impl Iterator<Item = (&'a str, &'a PositionsObject)>,
    ) {
        let replica = self.partition_consensus.self_replica_id;
        let mut publisher = self.geo_positions.publisher.borrow_mut();
        let mut seeded_any = false;
        for (etag, object) in objects {
            if object.key.replica != replica || publisher.stored.contains_key(&object.key) {
                continue;
            }
            seeded_any = true;
            let _: bool = publisher.seen.insert(object.key.log.clone());
            let _: Option<StoredPositions> = publisher.stored.insert(
                object.key.clone(),
                StoredPositions {
                    etag: (!etag.is_empty()).then(|| etag.to_owned()),
                    partitions: object.partitions.clone(),
                    forgotten: object.forgotten.clone(),
                },
            );
        }
        if seeded_any {
            publisher.followed_epoch = publisher.followed_epoch.saturating_add(1);
        }
    }
}
