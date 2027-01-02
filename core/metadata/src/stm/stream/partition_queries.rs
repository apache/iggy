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

use super::{
    OwedRetirement, PartitionChange, RecordRetirementDebtRequest, committed_report, find_partition,
};
use crate::stm::ApplyContext;
use crate::stm::stream::{Streams, StreamsCommand};
use iggy_binary_protocol::WireIdentifier;
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use iggy_binary_protocol::requests::system::RetirementDebt;
use iggy_common::IggyTimestamp;
use server_common::sharding::IggyNamespace;
use std::sync::atomic::Ordering;
use std::time::Instant;

impl Streams {
    /// Total committed partition count across all topics (for the node-wide
    /// `[metadata] partitions_max` admission check).
    #[must_use]
    pub fn partition_count(&self) -> usize {
        self.inner.read(|inner| inner.placement_index.partitions)
    }

    /// The resolved `(stream id, topic id)` of a topic and the id that its
    /// next partition takes: one above the highest, `0` without partitions.
    /// `None` when the stream or topic does not resolve.
    #[must_use]
    pub fn partition_count_context(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<((usize, usize), u32)> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let stream = inner.items.get(stream_id)?;
            let topic = stream.topics.get(topic_id)?;
            let next_partition_id = topic
                .partitions
                .iter()
                .map(|partition| partition.id)
                .max()
                .and_then(|partition_id| partition_id.checked_add(1))
                .and_then(|partition_id| u32::try_from(partition_id).ok())
                .unwrap_or(0);
            Some(((stream_id, topic_id), next_partition_id))
        })
    }

    /// Pick the next partition for a `Balanced` send, advancing the topic's
    /// round-robin counter. `None` if the topic has no partitions.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a partition id at or above `MAX_PARTITIONS`, which fits `u32`"
    )]
    pub fn next_balanced_partition(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<u32> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            let count = topic.partitions.len();
            if count == 0 {
                return None;
            }
            let current = topic
                .round_robin_counter
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |c| {
                    Some((c + 1) % count)
                })
                .unwrap_or(0);
            Some(topic.partitions[current % count].id as u32)
        })
    }

    /// Pick the partition for a `MessagesKey` send by hashing the key modulo
    /// the partition count. `None` if the topic has no partitions.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a partition id at or above `MAX_PARTITIONS`, which fits `u32`"
    )]
    pub fn partition_by_messages_key(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        key: &[u8],
    ) -> Option<u32> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            let count = topic.partitions.len();
            if count == 0 {
                return None;
            }
            let index = iggy_common::calculate_32(key) as usize % count;
            Some(topic.partitions[index].id as u32)
        })
    }

    /// The namespace of partition `partition_id` of a topic. `None` when the
    /// stream, topic or partition does not resolve.
    #[must_use]
    pub fn namespace_from_partition(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        partition_id: u32,
    ) -> Option<IggyNamespace> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let stream = inner.items.get(stream_id)?;
            let topic = stream.topics.get(topic_id)?;
            let partition_id = usize::try_from(partition_id).ok()?;
            find_partition(&topic.partitions, partition_id)
                .map(|_| IggyNamespace::new(stream_id, topic_id, partition_id))
        })
    }

    /// Committed [`Partition::created_revision`](super::Partition::created_revision) for the exact
    /// partition the `namespace` tuple denotes, or `None` if any level of the tuple is not
    /// committed.
    ///
    /// Resolves by slab index rather than by name, so a delete + recreate that
    /// recycled the freed keys reports the NEW incarnation's revision under the
    /// byte-identical namespace. That difference is the only thing separating
    /// the two incarnations, so callers can use it to tell a materialised
    /// partition apart from the committed one it is impersonating.
    /// This sits on the per-request incarnation fence
    /// (`IggyShard::serves_committed_incarnation`) and on the park stamp, so it
    /// runs once per partition request rather than once per reconciler pass. A
    /// plain scan of `partitions` would therefore cost ~N element visits per
    /// request on an N-partition topic. Partitions are pushed in dense id order by
    /// `CreateTopicWithAssignments` / `CreatePartitionsWithAssignments`, so the
    /// direct index hits in one step; a binary search by id stays as the
    /// fallback because nothing in the type enforces that density.
    #[must_use]
    pub fn created_revision_for_namespace(&self, namespace: IggyNamespace) -> Option<u64> {
        self.with_committed_partition(namespace, |partition| partition.created_revision)
    }

    /// Committed [`Partition::created_view`](super::Partition::created_view) for the exact
    /// partition the `namespace` tuple denotes; resolved like
    /// [`Self::created_revision_for_namespace`].
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn created_view_for_namespace(&self, namespace: IggyNamespace) -> Option<u32> {
        self.with_committed_partition(namespace, |partition| partition.created_view)
    }

    /// Local primaries already own their counters. Only refresh their directory entries.
    pub fn record_local_partition_statuses(&self, statuses: &[PartitionStatusEntry], now: Instant) {
        self.inner
            .read(|inner| inner.stats_registry.directory().record_local(statuses, now));
    }

    /// Take in partition reports from their primaries, received at `now`.
    /// Counters of a partition `self_node` does not store follow its report;
    /// a stored one keeps its own.
    pub fn record_partition_statuses(
        &self,
        statuses: &[PartitionStatusEntry],
        self_node: u8,
        nodes: u8,
        now: Instant,
    ) {
        self.inner.read(|inner| {
            let registry = &inner.stats_registry;
            for status in registry.directory().record(statuses.iter().copied(), now) {
                let namespace = IggyNamespace::from_raw(status.namespace);
                let Some(topic) = inner
                    .items
                    .get(namespace.stream_id())
                    .and_then(|stream| stream.topics.get(namespace.topic_id()))
                else {
                    continue;
                };
                let Some(partition) = find_partition(&topic.partitions, namespace.partition_id())
                else {
                    continue;
                };
                if partition.created_revision != status.created_revision
                    || partition.replica_set(nodes).member(self_node).is_some()
                {
                    continue;
                }
                registry
                    .partition(
                        namespace.stream_id(),
                        namespace.topic_id(),
                        partition,
                        topic.stats.clone(),
                    )
                    .store_reported(
                        status.size_bytes,
                        status.messages_count,
                        status.segments_count,
                        status.current_offset,
                    );
            }
        });
    }

    /// The newest directory change, so a cursor starting there sends only
    /// later ones.
    #[must_use]
    pub fn partition_status_last_change(&self) -> u64 {
        self.inner
            .read(|inner| inner.stats_registry.directory().last_change())
    }

    /// Count the reports of `namespaces` as changed after every earlier
    /// change, so a cursor that already passed them sends them again.
    pub fn mark_partition_statuses_changed(&self, namespaces: &[u64]) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .mark_changed(namespaces.iter().copied());
        });
    }

    /// How many partition reports this node holds.
    #[must_use]
    pub fn partition_status_count(&self) -> usize {
        self.inner
            .read(|inner| inner.stats_registry.directory().report_count())
    }

    /// Up to `limit` directory reports that still name a committed incarnation
    /// and changed their incarnation, view or in-sync nodes after change
    /// `after`, with the last change they reach as the next call's `after`.
    #[must_use]
    pub fn partition_status_changes(
        &self,
        after: u64,
        limit: usize,
    ) -> (Vec<PartitionStatusEntry>, u64) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .changed_after(after, limit, |status| committed_report(inner, status))
        })
    }

    /// Up to `limit` directory reports after `after` that still name a
    /// committed incarnation. A peer storing a partition reads its counters
    /// locally but still takes its report, for the in-sync nodes. Visits at
    /// most `scan_max` reports and returns the last one visited as the next
    /// cursor.
    #[must_use]
    pub fn partition_status_batch(
        &self,
        after: Option<u64>,
        limit: usize,
        scan_max: usize,
    ) -> (Vec<PartitionStatusEntry>, Option<u64>) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .scan(after, limit, scan_max, |status| {
                    committed_report(inner, status)
                })
        })
    }

    /// Narrow the in-sync nodes the directory's reports carry to
    /// `ready_nodes`, the nodes the metadata primary hears from, or stop
    /// narrowing them with `u32::MAX`.
    pub fn set_partition_directory_ready_nodes(&self, ready_nodes: u32) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .set_ready_nodes(ready_nodes);
        });
    }

    /// Stop counting the copies of `node` in sync on a report received until
    /// `confirmed_at`, when this node confirmed a new boot of `node`.
    pub fn record_partition_directory_boot(&self, node: u8, confirmed_at: Instant) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .record_boot(node, confirmed_at);
        });
    }

    /// The directory's latest report of `namespace`, if it still names the
    /// committed incarnation.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_status(&self, namespace: IggyNamespace) -> Option<PartitionStatusEntry> {
        self.inner.read(|inner| {
            let created_revision = inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| find_partition(&topic.partitions, namespace.partition_id()))?
                .created_revision;
            inner
                .stats_registry
                .directory()
                .get(namespace, created_revision)
        })
    }

    /// Forget, among at most `limit` reports after `after`, those of
    /// partitions no longer committed in the incarnation they describe.
    /// Returns where the next chunk starts, `None` after the last one.
    pub fn retain_partition_directory(&self, after: Option<u64>, limit: usize) -> Option<u64> {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .retain_chunk(after, limit, |namespace, revision| {
                    inner
                        .committed_partition(IggyNamespace::from_raw(namespace))
                        .is_some_and(|partition| partition.created_revision == revision)
                })
        })
    }

    /// Record what a committed `FinalizeSession` at `metadata_op` left owed.
    /// Applied on every replica as a side effect of that op.
    pub fn record_retirement_debt(&self, debts: &[RetirementDebt], metadata_op: u64) {
        if debts.is_empty() {
            return;
        }
        let command = StreamsCommand::RecordRetirementDebt(
            RecordRetirementDebtRequest {
                debts: debts.to_vec(),
            },
            IggyTimestamp::default(),
            ApplyContext {
                metadata_op,
                ..ApplyContext::default()
            },
        );
        if let Err(error) = self.inner.try_apply(command) {
            tracing::error!(target: "metadata::stm::stream", %error, "record_retirement_debt dispatched to reader-only Streams STM");
        }
    }

    /// Every committed partition `node` stores that owes a retirement, as
    /// `(namespace, created_revision, retirement_debt_op)`, with the newest
    /// debt op. A walk: prefer [`Self::retirement_debts_since`].
    #[must_use]
    pub fn retirement_debts_stored_by(&self, node: u8, nodes: u8) -> (Vec<OwedRetirement>, u64) {
        self.inner.read(|inner| {
            let mut debts = Vec::new();
            for (stream_id, stream) in &inner.items {
                for (topic_id, topic) in &stream.topics {
                    for partition in &topic.partitions {
                        if partition.retirement_debt_op != 0
                            && partition.replica_set(nodes).member(node).is_some()
                        {
                            debts.push((
                                IggyNamespace::new(stream_id, topic_id, partition.id),
                                partition.created_revision,
                                partition.retirement_debt_op,
                            ));
                        }
                    }
                }
            }
            (debts, inner.retirement_debt_revision)
        })
    }

    /// `revision` and the partition changes after `synced`, from one read so
    /// no change lands between the two. The changes are `None` without a
    /// cursor, or when the feed no longer holds all of them.
    #[must_use]
    pub fn revision_and_partition_changes(
        &self,
        synced: Option<u64>,
    ) -> (u64, Option<Vec<PartitionChange>>) {
        self.inner.read(|inner| {
            let changes = synced
                .and_then(|synced| inner.partition_changes_since(synced))
                .map(|changes| changes.copied().collect());
            (inner.revision, changes)
        })
    }

    /// The debts of committed partitions `node` stores that ops after
    /// `seen_through` recorded, with the newest debt op, or `None` when they
    /// are no longer all recorded.
    #[must_use]
    pub fn retirement_debts_since(
        &self,
        seen_through: u64,
        node: u8,
        nodes: u8,
    ) -> Option<(Vec<OwedRetirement>, u64)> {
        self.inner.read(|inner| {
            let debts = inner
                .recent_retirement_debts
                .since(seen_through)?
                .filter_map(|(op, debt)| {
                    let namespace = IggyNamespace::from_raw(debt.namespace);
                    let partition = find_partition(
                        &inner
                            .items
                            .get(namespace.stream_id())?
                            .topics
                            .get(namespace.topic_id())?
                            .partitions,
                        namespace.partition_id(),
                    )?;
                    (partition.created_revision == debt.created_revision
                        && partition.replica_set(nodes).member(node).is_some())
                    .then_some((namespace, debt.created_revision, *op))
                })
                .collect();
            Some((debts, inner.retirement_debt_revision))
        })
    }

    /// The committed partition's retirement debt op if it is still the
    /// `created_revision` incarnation.
    #[must_use]
    pub fn retirement_debt_for(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> Option<u64> {
        self.with_committed_partition(namespace, |partition| {
            (partition.created_revision == created_revision).then_some(partition.retirement_debt_op)
        })
        .flatten()
    }

    #[must_use]
    /// The highest consensus group that a committed partition took since the
    /// last restore, without a walk of the partitions.
    pub(crate) fn highest_committed_consensus_group_id(&self) -> u64 {
        self.inner
            .read(|inner| inner.placement_index.highest_consensus_group_id)
    }

    pub(crate) fn highest_partition_consensus_group_id(&self) -> u64 {
        self.inner.read(|inner| {
            inner
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
                .flat_map(|(_, topic)| topic.partitions.iter())
                .map(|partition| partition.consensus_group_id)
                .max()
                .unwrap_or(0)
        })
    }
}
