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

//! What a round of positions reads of the node: the metadata of the logs it
//! holds, and which logs of `geo_link` topics it read every replica of, see
//! [`super::GeoPositionsReport::read_links`].

use std::collections::{BTreeMap, BTreeSet};

use consensus::{Consensus, MetadataHandle, PartitionsHandle};
use iggy_common::is_link_group_name;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::IggyPartition;
use partitions::geo_positions::LocalGroup;
use server_common::sharding::IggyNamespace;

use super::{
    GeoPositionSettings, GeoProposal, LedPositions, LocalLog, PartitionPositions, Round,
    local_logs, topic_groups,
};
use crate::geo_link_positions::{LinkLog, link_logs};
use crate::shards_table::ShardsTable;
use crate::{IggyShard, RestorableMetadataStm};

/// A `geo_link` partition primary that already had no commits to fold at round
/// start or committed its fold in this round: `(namespace, created revision, view)`.
pub type FoldedPrimary = (IggyNamespace, u64, u32);

/// What a shard gathered for a round of positions.
pub(super) struct CollectedPositions {
    pub(super) led: LedPositions,
    pub(super) proposals: Vec<GeoProposal>,
    pub(super) clean_primaries: BTreeSet<FoldedPrimary>,
}

/// Snapshot of logs and per-topic group state read from metadata for a round.
pub(super) struct RoundMetadata {
    pub(super) logs: Vec<(LocalLog, Option<LinkLog>)>,
    pub(super) groups: BTreeMap<(usize, usize), (Vec<LocalGroup>, u64)>,
}

impl LedPositions {
    /// Add the positions of a partition of a `geo_link` log when `linked`,
    /// of a `geo` log otherwise, that the shard leads, or follows as a
    /// current backup when `followed`.
    pub(super) fn add(&mut self, linked: bool, followed: bool, positions: PartitionPositions) {
        let target = match (linked, followed) {
            (false, false) => &mut self.stored,
            (false, true) => &mut self.followed,
            (true, false) => &mut self.linked,
            (true, true) => &mut self.linked_followed,
        };
        target.push(positions);
    }
}

impl Round {
    /// The logs of `geo_link` topics that every shard read, see
    /// [`super::GeoPositionsReport::read_links`]. A log that a shard did not
    /// scan, as one that its metadata did not hold yet, is not among them.
    pub(super) fn take_read_links(&mut self) -> BTreeSet<LinkLog> {
        let mut reports = self.reports.iter_mut().flatten();
        let mut read = reports
            .next()
            .map_or_default(|report| std::mem::take(&mut report.read_links));
        for report in reports {
            read.retain(|link| report.read_links.contains(link));
        }
        read
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Snapshot every geo and `geo_link` log held here with each topic's
    /// local groups and `next_consumer_group_id` from one metadata read.
    pub(super) fn round_logs_and_groups(&self, settings: &GeoPositionSettings) -> RoundMetadata
    where
        M: RestorableMetadataStm,
    {
        let own_cluster_uid = self.own_cluster_uid();
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let logs: Vec<(LocalLog, Option<LinkLog>)> = local_logs(inner, &settings.origin)
                .into_iter()
                .map(|local| (local, None))
                .chain(
                    link_logs(inner, &settings.origin, own_cluster_uid)
                        .into_iter()
                        .map(|linked| (linked.local, Some(linked.link))),
                )
                .collect();
            let groups = logs
                .iter()
                .filter_map(|(local, link)| {
                    let topic = inner
                        .items
                        .get(local.stream_id)?
                        .topics
                        .get(local.topic_id)?;
                    let mut groups = topic_groups(topic);
                    if link.is_some() {
                        groups.retain(|group| !is_link_group_name(&group.name));
                    }
                    Some((
                        (local.stream_id, local.topic_id),
                        (groups, topic.next_consumer_group_id),
                    ))
                })
                .collect();
            RoundMetadata { logs, groups }
        })
    }

    /// Whether this shard builds a replica of the partition of `namespace`
    /// at its current revision `created_revision`: the partition hashes
    /// here, this node stores it, and recovery did not refuse that replica.
    /// A refused replica stays down until a repair, and the partition's
    /// primary on another node answers for it.
    pub(super) fn awaits_replica(&self, namespace: IggyNamespace, created_revision: u64) -> bool
    where
        M: StreamsFrontend,
    {
        self.partition_shards.shard_for(&namespace) == self.id
            && self.stored_partition_revision(namespace).is_some()
            && self.plane.partitions().failed_revision(&namespace) != Some(created_revision)
    }
}

/// Whether a replica that is not a current primary leaves its log read, see
/// [`super::GeoPositionsReport::read_links`]. A replica that looks for its
/// view, as after a restart, may lead the partition once it finds it. A
/// normal follower already has a primary on another node, and a copy
/// awaiting state transfer for missing local data cannot elect or lead until
/// transfer finishes.
pub(super) fn leaves_log_read<B, SB>(partition: &IggyPartition<B, SB>) -> bool
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    partition.requires_state_transfer() || (consensus.is_normal() && consensus.is_follower())
}
