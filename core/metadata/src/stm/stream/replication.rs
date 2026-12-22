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

use super::{Partition, PartitionReplication, PartitionReplicationPass, find_partition};
use crate::stm::shadow::ShadowRetention;
use crate::stm::stream::PlacementRoute;
use crate::stm::stream::Streams;
use ahash::AHashMap;
use consensus::ReplicaSet;
use server_common::sharding::IggyNamespace;
use std::time::Instant;

impl Streams {
    /// A committed partition naming a member that is neither one of the
    /// `nodes` static nodes, a bound node nor a metadata voter, with that
    /// member: state the cluster cannot serve.
    #[must_use]
    pub fn member_outside_cluster(&self, nodes: u8) -> Option<(IggyNamespace, u8)> {
        self.inner.read(|inner| {
            let cluster = &inner.cluster;
            let known = |node: u8| {
                node < nodes
                    || cluster
                        .metadata_configuration()
                        .is_some_and(|voters| voters.members.contains(&node))
                    || cluster
                        .bound_nodes()
                        .any(|admission| admission.slot.get() == node)
            };
            inner.items.iter().find_map(|(stream_id, stream)| {
                stream.topics.iter().find_map(|(topic_id, topic)| {
                    topic.partitions.iter().find_map(|partition| {
                        let node = partition
                            .members?
                            .nodes()
                            .iter()
                            .copied()
                            .find(|node| !known(*node))?;
                        Some((IggyNamespace::new(stream_id, topic_id, partition.id), node))
                    })
                })
            })
        })
    }

    /// The committed partition's members and epoch, with the view its primary
    /// last reported for that incarnation and epoch, from one read. A report
    /// of another epoch names a view of another voter set, so the view the
    /// epoch started in stands in for it.
    #[must_use]
    pub fn partition_route_inputs(&self, namespace: IggyNamespace) -> Option<PlacementRoute> {
        self.inner.read(|inner| {
            let partition = find_partition(
                &inner
                    .items
                    .get(namespace.stream_id())?
                    .topics
                    .get(namespace.topic_id())?
                    .partitions,
                namespace.partition_id(),
            )?;
            let reported = inner
                .stats_registry
                .directory()
                .get(namespace, partition.created_revision)
                .filter(|status| status.configuration_epoch == partition.configuration_epoch)
                .map(|status| status.view);
            Some(PlacementRoute {
                members: partition.members,
                configuration_epoch: partition.configuration_epoch,
                view: reported.unwrap_or_else(|| partition.view_floor()),
            })
        })
    }

    /// How many committed partitions run short of their factor, and how many
    /// cannot commit, counted once for the whole cluster. A partition whose
    /// primary, as last reported or created before any report, is `live`
    /// counts the members of its last report that are live too. One whose
    /// primary is not live counts its live members, which must elect a primary
    /// before anything commits.
    ///
    /// A primary reports only while it leads, so a report received before
    /// `stale_before` lists no member in sync, here and in every read of it
    /// on this node. A partition with no report counts the same way once it
    /// was first found without one before `stale_before`, and is left out
    /// until then.
    ///
    /// One call visits at most `limit` partitions in tree order, from where
    /// the last call of `pass` stopped, and returns the counts once the pass
    /// reaches the end. The next call starts a new pass. A partition deleted
    /// before the pass reaches it is not counted, and one created behind the
    /// cursor counts in the next pass.
    #[must_use]
    pub fn partition_replication(
        &self,
        live: &[bool],
        now: Instant,
        stale_before: Option<Instant>,
        pass: &mut PartitionReplicationPass,
        limit: usize,
    ) -> Option<PartitionReplication> {
        let nodes = u8::try_from(live.len()).unwrap_or(u8::MAX);
        let is_live = |node: u8| live.get(usize::from(node)).copied().unwrap_or(false);
        let (first_stream, first_topic, first_partition) = pass.cursor.unwrap_or_else(|| {
            pass.unreported.previous = std::mem::take(&mut pass.unreported.since);
            (0, 0, 0)
        });
        pass.cursor = self.inner.read(|inner| {
            let directory = inner.stats_registry.directory();
            let mut visits_left = limit;
            for (stream_id, stream) in inner.items.iter_from(first_stream) {
                let same_stream = stream_id == first_stream;
                let topics = stream
                    .topics
                    .iter_from(if same_stream { first_topic } else { 0 });
                for (topic_id, topic) in topics {
                    let skipped = if same_stream && topic_id == first_topic {
                        first_partition
                    } else {
                        0
                    };
                    for (index, partition) in topic.partitions.iter().enumerate().skip(skipped) {
                        if visits_left == 0 {
                            return Some((stream_id, topic_id, index));
                        }
                        visits_left -= 1;
                        let members = partition.replica_set(nodes);
                        let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                        // A report of another epoch names a view of another voter
                        // set, so count the partition as unreported in its epoch
                        // and let `view_floor()` seed its primary, as
                        // `partition_route_inputs` does.
                        let report = directory
                            .expire_and_get(namespace, partition.created_revision, stale_before)
                            .filter(|status| {
                                status.configuration_epoch == partition.configuration_epoch
                            });
                        let unreported_long = report.is_none() && {
                            let key = (
                                namespace.inner(),
                                partition.created_revision,
                                partition.configuration_epoch,
                            );
                            let since = pass.unreported.previous.remove(&key).unwrap_or(now);
                            let _: Option<Instant> = pass.unreported.since.insert(key, since);
                            stale_before.is_some_and(|before| since < before)
                        };
                        let view =
                            report.map_or_else(|| partition.view_floor(), |status| status.view);
                        let (holding, quorum) =
                            if partition.primary_node(view, nodes).is_some_and(is_live) {
                                let in_sync_nodes = match report {
                                    Some(report) => report.in_sync_nodes,
                                    None if unreported_long => 0,
                                    None => continue,
                                };
                                let in_sync = members
                                    .nodes()
                                    .iter()
                                    .filter(|&&node| {
                                        1_u32
                                            .checked_shl(u32::from(node))
                                            .is_some_and(|bit| in_sync_nodes & bit != 0)
                                    })
                                    .count();
                                (in_sync, consensus::quorum_replication(members.len()))
                            } else {
                                let live_members = members
                                    .nodes()
                                    .iter()
                                    .filter(|&&node| is_live(node))
                                    .count();
                                (live_members, consensus::quorum_view_change(members.len()))
                            };
                        pass.counts.under_replicated +=
                            usize::from(holding < usize::from(members.len()));
                        pass.counts.below_write_quorum += usize::from(holding < quorum);
                    }
                }
            }
            None
        });
        if pass.in_progress() {
            return None;
        }
        pass.unreported.previous = AHashMap::default();
        Some(std::mem::take(&mut pass.counts))
    }

    /// The committed partition's member list, `Some(None)` when every node
    /// stores it.
    #[must_use]
    pub fn members_for_namespace(&self, namespace: IggyNamespace) -> Option<Option<ReplicaSet>> {
        self.with_committed_partition(namespace, |partition| partition.members)
    }

    /// Reads the committed partition the `namespace` tuple denotes, resolved
    /// like [`Self::created_revision_for_namespace`].
    pub fn with_committed_partition<T>(
        &self,
        namespace: IggyNamespace,
        read: impl FnOnce(&Partition) -> T,
    ) -> Option<T> {
        self.inner.read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let topic = stream.topics.get(namespace.topic_id())?;
            find_partition(&topic.partitions, namespace.partition_id()).map(read)
        })
    }

    /// The retention of the shadow partition `namespace` once its origin
    /// retired: its incarnation, the retention of its topic in the peer, and
    /// the topic's partition count. `None` for any other partition.
    #[must_use]
    pub fn retired_shadow_retention(
        &self,
        namespace: IggyNamespace,
    ) -> Option<(u64, ShadowRetention, usize)> {
        self.inner.read(|inner| {
            if !inner.serves_retired_origin(namespace.stream_id()) {
                return None;
            }
            let topic = inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?;
            // A linked shadow keeps its own log, which the retention of its
            // topic trims as any other tiered topic's.
            let shadow = topic.shadow.filter(|shadow| !shadow.is_linked())?;
            let partition = find_partition(&topic.partitions, namespace.partition_id())?;
            Some((
                partition.created_revision,
                shadow.retention,
                topic.partitions.len(),
            ))
        })
    }
}
