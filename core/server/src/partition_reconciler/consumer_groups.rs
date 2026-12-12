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

use super::{GroupOffsetCleanup, PassCounters, submit_partition_fence};
use crate::shell::{ShellBus, ShellShard};
use consensus::{Consensus, MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::requests::consumer_offsets::DeleteConsumerOffsetRequest;
use iggy_binary_protocol::{
    AckLevel, Command, GenericHeader, Operation, PrepareHeader, RoutedRequestHeader, WireConsumer,
    WireEncode, WireIdentifier,
};
use iggy_common::ConsumerKind;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::AUTO_COMMIT_CLIENT_ID;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::lifecycle::LifecycleFence;
use metadata::stm::stream::PartitionChangeKind;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::MetadataSubmit;
use std::rc::Rc;

pub(super) const GROUP_OFFSET_DELETES_PER_PASS: usize = 32;

/// Reclaim deleted groups through ordered offset deletes, then retire their
/// owners. Replicas must see each delete before a replacement store can reuse
/// its durable slot.
///
/// Visits only the partitions that marked themselves dirty and the local
/// partitions of topics whose group was deleted since the last call. The first
/// call with a fresh `cleanup` visits every local partition.
pub fn reconcile_consumer_group_offsets<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    cleanup: &GroupOffsetCleanup,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    reconcile_group_offsets(shard, cleanup, &mut PassCounters::default());
}

pub(super) fn reconcile_group_offsets<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    cleanup: &GroupOffsetCleanup,
    counters: &mut PassCounters,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    mark_deleted_group_offsets(shard, cleanup);
    let partitions = shard.plane.partitions();
    let mut catalog: Option<((usize, usize), Option<GroupCatalog>)> = None;
    for namespace in partitions.take_consumer_group_offsets_dirty() {
        // Its completion task marks the namespace again.
        if cleanup.inflight.borrow().contains(&namespace) {
            continue;
        }
        let status = partitions.with_partition(&namespace, |partition| {
            let consensus = partition.consensus();
            (consensus.is_primary(), consensus.is_normal())
        });
        // Marked once per view, at the first operation that sees it, which can
        // come before the view is normal. Keep the mark until it is.
        if let Some((_, false)) = status {
            partitions.mark_consumer_group_offsets_dirty(namespace);
        }
        // Only a primary in a normal view deletes or retires. A backup is
        // marked again by the view that makes it primary.
        if status != Some((true, true)) {
            continue;
        }
        let topic = (namespace.stream_id(), namespace.topic_id());
        if catalog.as_ref().is_none_or(|(cached, _)| *cached != topic) {
            catalog = Some((topic, topic_group_catalog(shard, topic.0, topic.1)));
        }
        let Some((_, Some(catalog))) = &catalog else {
            continue;
        };
        let dead = partitions
            .with_partition(&namespace, |partition| {
                // A lagging metadata replica cannot prove a group deleted
                // until it has applied the allocation of that group's id.
                partition.dead_group_offset_keys(|group_id| catalog.is_live(group_id))
            })
            .unwrap_or_default();
        // Bound work per pass so a historical directory cannot monopolize the
        // reconciler. The completion task marks the namespace again for the
        // keys left, and anything refused here marks it below.
        let mut refused = false;
        let mut tickets = Vec::with_capacity(dead.len().min(GROUP_OFFSET_DELETES_PER_PASS));
        for (kind, consumer_id) in dead.into_iter().take(GROUP_OFFSET_DELETES_PER_PASS) {
            let context = partitions
                .with_partition(&namespace, |partition| {
                    let owner_generation = if kind == ConsumerKind::ConsumerGroup {
                        let group_id = u64::from(consumer_id);
                        match partition.consumer_group_owner(group_id) {
                            Some(owner) if owner.is_unassigned() => owner.generation,
                            // A retired group has no row, and its cleanup needs none.
                            None if partition.consumer_group_retired(group_id) => 0,
                            _ => return None,
                        }
                    } else {
                        0
                    };
                    Some(PartitionContext {
                        incarnation: partition.created_revision(),
                        owner_generation,
                        metadata_op: shard.plane.metadata().applied_frontier().get(),
                    })
                })
                .flatten();
            let Some(context) = context else {
                counters.cg_offsets_pending += 1;
                refused = true;
                continue;
            };
            let request = group_offset_delete_request(namespace, kind, consumer_id, context);
            if let Ok(ticket) = shard.partition_submit(namespace, request) {
                counters.cg_offsets_submitted += 1;
                tickets.push(ticket);
            } else {
                counters.cg_offsets_pending += 1;
                refused = true;
            }
        }
        let retirement_ticket = consumer_group_retirement_request(shard, namespace, catalog)
            .and_then(|request| {
                let ticket = shard.partition_submit(namespace, request).ok();
                if ticket.is_none() {
                    counters.cg_offsets_pending += 1;
                    refused = true;
                }
                ticket
            });
        if refused {
            partitions.mark_consumer_group_offsets_dirty(namespace);
        }
        if tickets.is_empty() && retirement_ticket.is_none() {
            continue;
        }
        let _: bool = cleanup.inflight.borrow_mut().insert(namespace);
        let inflight = Rc::clone(&cleanup.inflight);
        let shard = Rc::clone(shard);
        shard.bus.clone().spawn(async move {
            let _: Vec<Option<Message<GenericHeader>>> = futures::future::join_all(
                tickets
                    .into_iter()
                    .map(|ticket| shard.await_partition_submit(ticket)),
            )
            .await;
            if let Some(ticket) = retirement_ticket {
                let _: Option<Message<GenericHeader>> = shard.await_partition_submit(ticket).await;
            }
            let _: bool = inflight.borrow_mut().remove(&namespace);
            shard
                .plane
                .partitions()
                .mark_consumer_group_offsets_dirty(namespace);
        });
    }
}

/// Marks the local partitions of each topic whose consumer group was deleted
/// since the last call, or every local partition when the change feed cannot
/// tell.
fn mark_deleted_group_offsets<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    cleanup: &GroupOffsetCleanup,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let partitions = shard.plane.partitions();
    let (revision, changes) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .revision_and_partition_changes(cleanup.synced_revision.get());
    cleanup.synced_revision.set(Some(revision));
    let Some(changes) = changes else {
        for &namespace in partitions.namespaces() {
            partitions.mark_consumer_group_offsets_dirty(namespace);
        }
        return;
    };
    let deleted = changes
        .iter()
        .filter(|change| change.kind == PartitionChangeKind::ConsumerGroupDeleted);
    for change in deleted {
        if partitions.contains(&change.namespace) {
            partitions.mark_consumer_group_offsets_dirty(change.namespace);
        }
    }
}

/// The owner retirement request of `namespace`, whose replica the caller found
/// to be the primary of a normal view.
fn consumer_group_retirement_request<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    namespace: IggyNamespace,
    groups: &GroupCatalog,
) -> Option<Message<RoutedRequestHeader>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let catalog = shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            let kept = partition.retirement_kept_groups(|id| groups.is_live(id))?;
            let mut live_group_ids = groups.live.clone();
            if !kept.is_empty() {
                live_group_ids.extend(kept);
                live_group_ids.sort_unstable();
            }
            Some(
                iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest {
                    incarnation: partition.created_revision(),
                    metadata_op: groups.metadata_op,
                    next_group_id: groups.next_group_id,
                    live_group_ids,
                },
            )
        })
        .flatten()?;
    let context = PartitionContext {
        incarnation: catalog.incarnation,
        owner_generation: 0,
        metadata_op: catalog.metadata_op,
    };
    Some(partition_maintenance_request(
        namespace,
        Operation::RetireConsumerGroupOwners,
        &catalog.to_bytes(),
        context,
        1,
    ))
}

#[expect(
    clippy::expect_used,
    reason = "IggyNamespace returns each id from a masked field of at most 20 bits, so each fits u32"
)]
pub(super) fn group_offset_delete_request(
    namespace: IggyNamespace,
    kind: ConsumerKind,
    consumer_id: u32,
    context: PartitionContext,
) -> Message<RoutedRequestHeader> {
    let body = DeleteConsumerOffsetRequest {
        consumer: WireConsumer {
            kind: kind.as_code(),
            id: WireIdentifier::Numeric(consumer_id),
        },
        stream_id: WireIdentifier::Numeric(
            u32::try_from(namespace.stream_id()).expect("stream id fits u32"),
        ),
        topic_id: WireIdentifier::Numeric(
            u32::try_from(namespace.topic_id()).expect("topic id fits u32"),
        ),
        partition_id: Some(u32::try_from(namespace.partition_id()).expect("partition id fits u32")),
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    partition_maintenance_request(
        namespace,
        Operation::DeleteConsumerOffset,
        &body,
        context,
        1,
    )
}

#[expect(
    clippy::expect_used,
    reason = "a body is a fixed-size offset delete, owner install or history transition, or an owner retirement catalog of 8-byte group ids: the live groups of one topic, which the create guard of metadata keeps below CONSUMER_GROUP_OWNERS_MAX (2^20), and the deleted groups that still hold a durable offset, which `ConsumerOffsetCapacity::check` caps at `consumer_offsets_max` when each offset is stored, a value that config validation keeps at most PARTITION_CONSUMER_OFFSETS_CEILING (2^18); about 10 MiB in all, far below u32::MAX bytes"
)]
pub(super) fn partition_maintenance_request(
    namespace: IggyNamespace,
    operation: Operation,
    body: &[u8],
    context: PartitionContext,
    request_id: u64,
) -> Message<RoutedRequestHeader> {
    let size = size_of::<RoutedRequestHeader>() + body.len();
    let mut request = Message::<RoutedRequestHeader>::new(size);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(body);
    request.transmute_header(|_, header: &mut RoutedRequestHeader| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation,
            size: u32::try_from(size).expect("maintenance request fits u32"),
            client: AUTO_COMMIT_CLIENT_ID,
            session: 1,
            request: request_id,
            group: namespace.inner(),
            partition_incarnation: context.incarnation,
            owner_generation: context.owner_generation,
            minimum_metadata_op: context.metadata_op,
            metadata_watermark: context.metadata_op,
            ..Default::default()
        };
    })
}

/// Only the partition primary decides drain and orders installation. Any local
/// replica may relay matching committed installation evidence to metadata.
pub fn reconcile_pending_revocations<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    now: u64,
    timeout: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let partitions = shard.plane.partitions();
    for transition in streams.consumer_group_unblocked_revocations() {
        let namespace = IggyNamespace::new(
            transition.stream_id as usize,
            transition.topic_id as usize,
            transition.partition_id as usize,
        );
        let Some(partition) = partitions.get_by_ns(&namespace) else {
            continue;
        };
        if let Some(partition_op) =
            partition.installed_consumer_group_owner(&transition.installation)
        {
            let (reply, _receiver) = shard::channel::<Option<u64>>(1);
            shard.forward_metadata_submit(MetadataSubmit::CompleteRevocation {
                stream_id: transition.stream_id,
                topic_id: transition.topic_id,
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op,
                reply,
            });
            continue;
        }
        if partition.created_revision() != transition.installation.incarnation {
            continue;
        }
        if !transition.skip_drain
            && !partition.consumer_group_drained(transition.installation.group_id)
            && now.saturating_sub(transition.created_at) < timeout
        {
            continue;
        }
        let _: bool = submit_partition_fence(
            shard,
            namespace,
            LifecycleFence::Owner(transition.installation),
        );
    }
}

/// One topic's consumer groups and the op that last changed them. The applied
/// frontier is published apart from the groups and can already cover a later
/// change, so a partition only gets the op read together with the groups.
struct GroupCatalog {
    metadata_op: u64,
    next_group_id: u64,
    /// Sorted.
    live: Vec<u64>,
}

impl GroupCatalog {
    /// Ids at or above the allocation boundary may exist on a newer replica.
    fn is_live(&self, group_id: u64) -> bool {
        group_id >= self.next_group_id || self.live.binary_search(&group_id).is_ok()
    }
}

/// One topic's consumer group catalog from committed metadata, `None` once the
/// topic is gone. The partition plane keys a group's offset by the monotonic
/// group id (the store path is rewritten to it; the read path resolves it), so
/// the live set carries those ids too -- otherwise the reconciler would treat
/// every live offset as orphaned and purge it.
fn topic_group_catalog<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    stream_id: usize,
    topic_id: usize,
) -> Option<GroupCatalog>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    shard.plane.metadata().mux_stm.streams().read(|inner| {
        let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
        let mut live: Vec<u64> = topic
            .consumer_groups
            .values()
            .map(|group| group.id)
            .collect();
        live.sort_unstable();
        Some(GroupCatalog {
            metadata_op: topic.consumer_group_catalog_op,
            next_group_id: topic.next_consumer_group_id,
            live,
        })
    })
}
