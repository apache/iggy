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
    ConsumerOffsetEffect, IggyPartition, NoAckPhase, NoAckStep, PendingConsumerOffsetCommit,
    PendingConsumerOffsetMutation, PendingNoAck, committed_reply_body, keyed_by_group,
    upsert_committed_offset,
};
use crate::PollingConsumer;
use crate::consumer_offset_capacity::{ConsumerOffsetCapacity, ConsumerOffsetCapacityError};
use consensus::{
    Consensus, LocalRequestOrder, PlaneKind, ReplicaLogContext, Sequencer,
    build_deny_reply_from_request, build_reply_from_request,
};
use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::{
    Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader, WireDecode,
};
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset, IggyError};
use journal::Journal;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::poll::AutoCommitReservation;
use server_common::sharding::IggyNamespace;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::atomic::Ordering;
use tracing::{error, warn};

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    #[expect(
        clippy::expect_used,
        reason = "a 64-bit `usize` holds every `u32` consumer id; the server builds for 64-bit \
                  targets only"
    )]
    pub(super) fn apply_consumer_offset_commit(&self, pending: PendingConsumerOffsetCommit) {
        if keyed_by_group(pending.kind)
            && matches!(pending.mutation, PendingConsumerOffsetMutation::Delete)
        {
            self.mark_consumer_group_offsets_dirty();
        }
        let id = pending.consumer_id;
        if !pending.auto_commit {
            let now = self.consensus.message_bus().monotonic_micros();
            match pending.mutation {
                PendingConsumerOffsetMutation::Upsert(_) => {
                    self.explicit_offset_stores
                        .record_store(pending.kind, id, now);
                }
                PendingConsumerOffsetMutation::Delete => {
                    self.explicit_offset_stores
                        .record_delete(pending.kind, id, now);
                }
            }
        }
        let key = usize::try_from(id).expect("u32 consumer id must fit usize");
        match (pending.kind, pending.mutation) {
            (ConsumerKind::Consumer, PendingConsumerOffsetMutation::Upsert(offset)) => {
                let create = || {
                    self.consumer_offsets_dir(ConsumerKind::Consumer)
                        .map_or_else(
                            || ConsumerOffset::new(ConsumerKind::Consumer, id, 0, String::new()),
                            |path| ConsumerOffset::default_for_consumer(id, path),
                        )
                };
                upsert_committed_offset(
                    &self.consumer_offsets,
                    key,
                    offset,
                    pending.auto_commit,
                    create,
                );
            }
            (ConsumerKind::ConsumerGroup, PendingConsumerOffsetMutation::Upsert(offset)) => {
                let key = ConsumerGroupId(key);
                let create = || {
                    self.consumer_offsets_dir(ConsumerKind::ConsumerGroup)
                        .map_or_else(
                            || {
                                ConsumerOffset::new(
                                    ConsumerKind::ConsumerGroup,
                                    id,
                                    0,
                                    String::new(),
                                )
                            },
                            |path| ConsumerOffset::default_for_consumer_group(key, path),
                        )
                };
                upsert_committed_offset(
                    &self.consumer_group_offsets,
                    key,
                    offset,
                    pending.auto_commit,
                    create,
                );
            }
            // Two independently admitted deletes can commit after both saw
            // the key present. Deletion is idempotent on every replica, while
            // admission still rejects a request for an already absent key.
            (ConsumerKind::Consumer, PendingConsumerOffsetMutation::Delete) => {
                let _: Option<ConsumerOffset> = self.consumer_offsets.borrow_mut().remove(&key);
            }
            (ConsumerKind::ConsumerGroup, PendingConsumerOffsetMutation::Delete) => {
                let _: Option<ConsumerOffset> = self
                    .consumer_group_offsets
                    .borrow_mut()
                    .remove(&ConsumerGroupId(key));
            }
            // `persist_consumer_offset_commit` already updated the durable
            // table, the only store of an external offset.
            (ConsumerKind::ExternalGroup, _) => {}
        }
    }

    /// Whether a client stored or deleted the offset of `consumer` at or after
    /// `since` on the bus clock, also with the value it held, or has such a
    /// store staged that is not applied yet. A parked committing read is
    /// fenced by any such store.
    #[must_use]
    pub fn consumer_offset_stored_since(&self, consumer: PollingConsumer, since: u64) -> bool {
        let (kind, id) = match consumer {
            PollingConsumer::Consumer(id, _) => (ConsumerKind::Consumer, id),
            PollingConsumer::ConsumerGroup(id, _) => (ConsumerKind::ConsumerGroup, id),
        };
        let Ok(id) = u32::try_from(id) else {
            return false;
        };
        // A staged store applies before the commit of a read that finishes
        // now, which would then pass over it.
        self.explicit_offset_stores.since(kind, id, since)
            || self
                .pending_consumer_offset_commits
                .values()
                .any(|pending| {
                    !pending.auto_commit && pending.kind == kind && pending.consumer_id == id
                })
    }

    /// Group ids that currently have a stored offset on this partition. Used by
    /// the reconciler to find offsets belonging to deleted consumer groups.
    #[must_use]
    pub fn consumer_group_offset_ids(&self) -> Vec<u64> {
        self.consumer_group_offsets
            .borrow()
            .keys()
            .map(|key| key.0 as u64)
            .collect()
    }

    /// Snapshot the committed offsets of every kind keyed by consumer group
    /// whose group `is_live` rejects, for deletion through the partition's VSR
    /// log. A local unlink could free the primary's quota while backups
    /// retained every older generation, so reclamation uses the same ordered
    /// delete as an explicit consumer-offset request.
    ///
    /// Ordered by group id, with both kinds of one group side by side: the
    /// reconciler deletes a bounded number of keys per pass, so a backlog of
    /// one kind must not hold the other back by whole passes.
    #[must_use]
    pub fn dead_group_offset_keys(
        &self,
        is_live: impl Fn(u64) -> bool,
    ) -> Vec<(ConsumerKind, u32)> {
        if !self.consensus.is_primary() || !self.consensus.is_normal() {
            return Vec::new();
        }
        let mut dead = Vec::new();
        for kind in [ConsumerKind::ConsumerGroup, ConsumerKind::ExternalGroup] {
            // A stranded file already failed normal loading or unlink. Reissuing
            // replicated deletes every reconciliation pass cannot make its
            // filesystem writable and would create a permanent commit loop.
            // A single-replica explicit deletion can retry after repair. On a
            // replicated partition the file must be repaired or removed locally,
            // because older peers do not recognize a delete for a map-missing key.
            let capacity = self.consumer_offset_capacity_for(kind);
            let ids: Vec<u32> = self.durable_consumer_offsets.with_entries(kind, |entries| {
                entries
                    .keys()
                    .copied()
                    .filter(|&id| !is_live(u64::from(id)) && !capacity.is_stranded(id))
                    .collect()
            });
            dead.extend(ids.into_iter().map(|id| (kind, id)));
        }
        dead.sort_unstable_by_key(|&(kind, id)| (id, kind.index()));
        dead
    }

    pub(crate) fn set_consumer_group_offsets_dirty(
        &mut self,
        dirty: Rc<RefCell<BTreeSet<IggyNamespace>>>,
    ) {
        self.consumer_group_offsets_dirty = dirty;
        self.mark_consumer_group_offsets_dirty();
    }

    pub(crate) fn set_commit_signals(&mut self, signals: Rc<crate::types::CommitSignals>) {
        self.commit_signals = signals;
    }

    pub(super) fn mark_consumer_group_offsets_dirty(&self) {
        let _: bool = self
            .consumer_group_offsets_dirty
            .borrow_mut()
            .insert(self.namespace());
    }

    /// The stored offset of external group `group_id`, if any.
    #[must_use]
    pub fn external_group_offset(&self, group_id: u32) -> Option<u64> {
        self.durable_consumer_offsets
            .get(ConsumerKind::ExternalGroup, group_id)
            .map(|state| state.committed_offset)
    }

    /// Whether an external group whose id is `first_group_id` or higher
    /// stored an offset here, or has a store of one on its way to commit.
    #[must_use]
    pub fn stores_external_group_from(&self, first_group_id: u64) -> bool {
        self.durable_consumer_offsets
            .with_entries(ConsumerKind::ExternalGroup, |entries| {
                entries.keys().any(|&id| u64::from(id) >= first_group_id)
            })
            || self.consumer_offset_op_in_flight(|kind, consumer_id| {
                kind == ConsumerKind::ExternalGroup && u64::from(consumer_id) >= first_group_id
            })
    }

    /// Whether a store or a delete of an offset that `names` matches is
    /// staged for its commit, waits in the `no_ack` FIFO or is queued as a
    /// request.
    pub(super) fn consumer_offset_op_in_flight(
        &self,
        names: impl Fn(ConsumerKind, u32) -> bool,
    ) -> bool {
        self.pending_consumer_offset_commits
            .values()
            .any(|pending| names(pending.kind, pending.consumer_id))
            || self
                .no_ack
                .iter()
                .any(|pending| names(pending.pending.kind, pending.pending.consumer_id))
            || self.consensus.with_pipeline(|pipeline| {
                pipeline.pending_requests().any(|entry| {
                    let operation = entry.message.header().operation;
                    matches!(
                        operation,
                        Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
                    ) && Self::parse_consumer_offset_request(operation, &entry.message)
                        .is_ok_and(|(kind, consumer_id, _, _)| names(kind, consumer_id))
                })
            })
    }

    /// Cooperative-rebalance classification: a group's `(last_polled, committed)`
    /// offsets on this partition, so the join enrichment can tell an in-flight
    /// partition (committed < last-polled) from a never-polled/drained one.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a 64-bit `usize` holds every `u64`, so the key is the id itself; the server \
                  builds for 64-bit targets only"
    )]
    pub fn group_offset_state(&self, group_id: u64) -> (Option<u64>, Option<u64>) {
        let key = ConsumerGroupId(group_id as usize);
        let load = |offset: &ConsumerOffset| offset.offset.load(Ordering::Relaxed);
        let last_polled = self.last_polled_offsets.borrow().get(&key).map(load);
        let committed = self.consumer_group_offsets.borrow().get(&key).map(load);
        (last_polled, committed)
    }

    /// The FIFO owns capacity and replies until the local mutation's barrier
    /// settles. `link_revision` is the revision that a link's store names
    /// after its body.
    pub(super) async fn apply_consumer_offset_no_ack(
        &mut self,
        request_header: Box<RoutedRequestHeader>,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: Option<u64>,
        link_revision: Option<u64>,
        waiter: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        let admission = self.reserve_no_ack(kind, consumer_id);
        let (order, reservation) = match admission {
            Ok(admission) => admission,
            Err(error) => {
                Self::send_partition_deny_or_log(
                    &self.consensus,
                    &request_header,
                    error.as_code(),
                    "no_ack admission reply failed",
                    waiter,
                )
                .await;
                return;
            }
        };
        let mut pending = PendingConsumerOffsetCommit::explicit(kind, consumer_id, offset);
        if kind == ConsumerKind::ExternalGroup {
            pending.owner_generation = request_header.owner_generation;
            pending.link_revision = link_revision;
        }
        self.no_ack.push_back(PendingNoAck {
            request_header,
            pending,
            reply: waiter,
            local_order: order,
            reservation,
            phase: NoAckPhase::Validate,
        });
        self.local_request_order.set(order.0.get());
        self.drain_no_ack().await;
    }

    fn reserve_no_ack(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
    ) -> Result<(LocalRequestOrder, AutoCommitReservation), IggyError> {
        if self.no_ack.len()
            >= self
                .consensus
                .with_pipeline(consensus::LocalPipeline::request_queue_capacity)
        {
            return Err(IggyError::TransientNotAccepted);
        }
        let order = self.next_local_request_order()?;
        let reservation = self
            .consumer_offset_capacity_for(kind)
            .reserve_provisional(consumer_id, &self.durable_consumer_offsets)
            .map_err(|error| self.consumer_offset_capacity_error(error))?;
        Ok((order, reservation))
    }

    pub(super) async fn drain_no_ack(&mut self) {
        if self.has_io_dispatcher() {
            self.notify_io();
            return;
        }
        loop {
            match self.drive_no_ack() {
                NoAckStep::Progress => {}
                NoAckStep::Pending => return,
                NoAckStep::Ready => match self.capture_no_ack_phase() {
                    Ok(job) => {
                        let result = job
                            .execute_with_storage(&self.storage(), self.consensus().message_bus())
                            .await;
                        self.accept_no_ack_phase(result);
                    }
                    Err(error) => self.fail_no_ack(error, false),
                },
                NoAckStep::Reply => self.deliver_no_ack_reply().await,
            }
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "`no_ack` had a head at the top, and only the async `deliver_no_ack_reply` and \
                  `drive_quarantine_io` remove one"
    )]
    pub(super) fn drive_no_ack(&mut self) -> NoAckStep {
        let Some(head) = self.no_ack.front() else {
            return NoAckStep::Pending;
        };
        match &head.phase {
            NoAckPhase::Validate => {
                let pending = head.pending;
                if let Some(error) = self.no_ack_refusal(head) {
                    self.fail_no_ack(error, false);
                    return NoAckStep::Reply;
                }
                if self.pending_commit.is_some() {
                    return NoAckStep::Pending;
                }
                if self
                    .consensus
                    .with_pipeline(|pipeline| pipeline.has_request_before(head.local_order))
                {
                    if self.maintenance.shutdown.is_some() {
                        self.fail_no_ack(IggyError::TransientNotAccepted, false);
                        return NoAckStep::Reply;
                    }
                    return NoAckStep::Pending;
                }
                let validation = match pending.mutation {
                    PendingConsumerOffsetMutation::Upsert(offset) => self
                        .store_offset_range_error(pending.kind, offset)
                        .map_or(Ok(()), Err),
                    PendingConsumerOffsetMutation::Delete => {
                        self.ensure_consumer_offset_exists(pending.kind, pending.consumer_id)
                    }
                };
                if let Err(error) = validation {
                    self.fail_no_ack(error, false);
                    return NoAckStep::Reply;
                }
                let tracked = self
                    .durable_consumer_offsets
                    .get(pending.kind, pending.consumer_id);
                let plan = self.plan_consumer_offset_effect(
                    pending,
                    tracked,
                    self.durable_consumer_offsets.emptied_at(),
                );
                if let Some(effect) = plan.ready_effect() {
                    self.publish_no_ack_effect(effect);
                } else {
                    self.no_ack.front_mut().expect("no_ack head exists").phase =
                        NoAckPhase::OffsetReady(plan);
                }
                NoAckStep::Progress
            }
            NoAckPhase::OffsetReady(plan) if self.offset_effect_waits_for_checkpoint(plan) => {
                NoAckStep::Pending
            }
            NoAckPhase::OffsetReady(_) => NoAckStep::Ready,
            NoAckPhase::Directory => {
                if self.consumer_offset_dirs_dirty[head.pending.kind.index()].get() {
                    NoAckStep::Ready
                } else {
                    self.no_ack.front_mut().expect("no_ack head exists").phase =
                        NoAckPhase::Reply(Ok(()));
                    NoAckStep::Reply
                }
            }
            NoAckPhase::OffsetSubmitted(_) | NoAckPhase::DirectorySubmitted => NoAckStep::Pending,
            NoAckPhase::Reply(_) => NoAckStep::Reply,
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "`no_ack` had a head at the top, and only the async `deliver_no_ack_reply` and \
                  `drive_quarantine_io` remove one"
    )]
    pub(super) fn capture_no_ack_phase(
        &mut self,
    ) -> Result<crate::io::PartitionIoJob<SB>, IggyError> {
        // TODO: Batch independent NoAck offsets while preserving key and session order.
        let head = self.no_ack.front().ok_or(IggyError::CannotWriteToFile)?;
        let (job, submitted) = match &head.phase {
            NoAckPhase::OffsetReady(plan) => (
                self.capture_consumer_offset_effect(plan)?,
                NoAckPhase::OffsetSubmitted(*plan),
            ),
            NoAckPhase::Directory => {
                let mut kinds = [false; ConsumerKind::COUNT];
                kinds[head.pending.kind.index()] = true;
                (
                    crate::io::PartitionIoJob::OffsetDirectories(
                        self.prepare_consumer_offset_directories(kinds),
                    ),
                    NoAckPhase::DirectorySubmitted,
                )
            }
            NoAckPhase::Validate
            | NoAckPhase::OffsetSubmitted(_)
            | NoAckPhase::DirectorySubmitted
            | NoAckPhase::Reply(_) => return Err(IggyError::CannotWriteToFile),
        };
        self.no_ack.front_mut().expect("no_ack head exists").phase = submitted;
        Ok(job)
    }

    #[expect(
        clippy::expect_used,
        reason = "`no_ack` had a head at the top, and only the async `deliver_no_ack_reply` and \
                  `drive_quarantine_io` remove one"
    )]
    pub(super) fn accept_no_ack_phase(&mut self, result: crate::io::PartitionIoResult) {
        let Some(head) = self.no_ack.front() else {
            return;
        };
        match (&head.phase, result) {
            (NoAckPhase::OffsetSubmitted(plan), result) => {
                match self.accept_consumer_offset_effect(*plan, result) {
                    Ok(effect) => self.publish_no_ack_effect(effect),
                    Err(error) => self.fail_no_ack(error, true),
                }
            }
            (
                NoAckPhase::DirectorySubmitted,
                crate::io::PartitionIoResult::OffsetDirectories(result),
            ) => {
                self.accept_consumer_offset_directories(&result);
                if result.failed.iter().any(|failed| *failed) {
                    self.fail_no_ack(IggyError::CannotSyncFile, true);
                } else {
                    self.no_ack.front_mut().expect("no_ack head exists").phase =
                        NoAckPhase::Reply(Ok(()));
                }
            }
            _ => self.fail_no_ack(IggyError::CannotWriteToFile, true),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "both callers, `drive_no_ack` and `accept_no_ack_phase`, found a `no_ack` head, \
                  and only the async `deliver_no_ack_reply` and `drive_quarantine_io` remove one"
    )]
    fn publish_no_ack_effect(&mut self, effect: ConsumerOffsetEffect) {
        self.publish_consumer_offset_effect(effect);
        self.apply_consumer_offset_commit(effect.pending);
        self.no_ack.front_mut().expect("no_ack head exists").phase = NoAckPhase::Directory;
    }

    #[expect(
        clippy::expect_used,
        reason = "`no_ack` had a head at the top, and only the async `deliver_no_ack_reply` and \
                  `drive_quarantine_io` remove one"
    )]
    pub(super) fn fail_no_ack(&mut self, error: IggyError, file_attempted: bool) {
        let Some(head) = self.no_ack.front() else {
            return;
        };
        if file_attempted {
            self.consumer_offset_capacity_for(head.pending.kind)
                .record_stranded(head.pending.consumer_id);
        }
        warn!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            operation = ?head.request_header.operation, %error,
            "local consumer offset mutation failed"
        );
        self.no_ack.front_mut().expect("no_ack head exists").phase = NoAckPhase::Reply(Err(error));
    }

    pub(super) async fn deliver_no_ack_reply(&mut self) {
        let Some(head) = self.no_ack.pop_front() else {
            return;
        };
        let NoAckPhase::Reply(outcome) = head.phase else {
            self.no_ack.push_front(head);
            return;
        };
        let reply = match outcome {
            Ok(()) => build_reply_from_request(
                &self.consensus,
                &head.request_header,
                committed_reply_body(head.request_header.operation),
            ),
            Err(error) => build_deny_reply_from_request(
                &self.consensus,
                &head.request_header,
                error.as_code(),
            ),
        };
        Self::deliver_reply_or_log(
            &self.consensus,
            &head.request_header,
            reply.into(),
            head.reply,
            "no_ack reply send failed",
        )
        .await;
        drop(head.reservation);
        self.refresh_consumer_offset_reservation(head.pending.kind, head.pending.consumer_id);
    }

    pub(crate) fn persisted_offset_path(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
    ) -> Option<String> {
        self.consumer_offsets_dir(kind)
            .map(|path| format!("{path}/{consumer_id}"))
    }

    /// The offset directory of `kind`, once storage is configured.
    pub(crate) fn consumer_offsets_dir(&self, kind: ConsumerKind) -> Option<&str> {
        self.consumer_offset_dirs[kind.index()].as_deref()
    }

    /// The marker beside the offset directories that names the committed
    /// delete which emptied every kind. `None` unless every kind has a
    /// directory under one parent, which is where boot reads it.
    pub(crate) fn emptied_marker_path(&self) -> Option<String> {
        let mut parents = ConsumerKind::ALL.into_iter().map(|kind| {
            self.consumer_offsets_dir(kind)
                .and_then(|dir| std::path::Path::new(dir).parent())
        });
        let parent = parents.next().flatten()?;
        parents.all(|other| other == Some(parent)).then(|| {
            parent
                .join(crate::offset_storage::EMPTIED_MARKER_FILE)
                .to_string_lossy()
                .into_owned()
        })
    }

    pub(crate) const fn consumer_offset_capacity_for(
        &self,
        kind: ConsumerKind,
    ) -> &ConsumerOffsetCapacity {
        &self.consumer_offset_capacities[kind.index()]
    }

    /// Whether `kind` holds `consumer_id`: the live map of a polled kind, or the
    /// durable table of an external group.
    #[expect(
        clippy::expect_used,
        reason = "a 64-bit `usize` holds every `u32` consumer id; the server builds for 64-bit \
                  targets only"
    )]
    pub(super) fn offset_key_exists(&self, kind: ConsumerKind, consumer_id: u32) -> bool {
        let key = || usize::try_from(consumer_id).expect("u32 consumer id must fit usize");
        match kind {
            ConsumerKind::Consumer => self.consumer_offsets.borrow().contains_key(&key()),
            ConsumerKind::ConsumerGroup => self
                .consumer_group_offsets
                .borrow()
                .contains_key(&ConsumerGroupId(key())),
            ConsumerKind::ExternalGroup => {
                self.durable_consumer_offsets.contains(kind, consumer_id)
            }
        }
    }

    pub(super) fn reserve_consumer_offset(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
    ) -> Result<(), ConsumerOffsetCapacityError> {
        self.consumer_offset_capacity_for(kind)
            .try_reserve(consumer_id, &self.durable_consumer_offsets)
    }

    pub(super) fn refresh_consumer_offset_reservation(&self, kind: ConsumerKind, consumer_id: u32) {
        let count = self
            .pending_consumer_offset_commits
            .values()
            .filter(|pending| {
                pending.kind == kind
                    && pending.consumer_id == consumer_id
                    && matches!(pending.mutation, PendingConsumerOffsetMutation::Upsert(_))
            })
            .count();
        let capacity = self.consumer_offset_capacity_for(kind);
        capacity.set_pending_count(consumer_id, count);
        capacity.rearm_if_below_limit(&self.durable_consumer_offsets);
    }

    pub(super) async fn admit_consumer_offset_key(
        &self,
        header: &RoutedRequestHeader,
        kind: ConsumerKind,
        consumer_id: u32,
        waiter: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> bool {
        if self.consumer_offset_capacity_for(kind).is_uncertain()
            && !self.durable_consumer_offsets.contains(kind, consumer_id)
        {
            Self::send_partition_deny_or_log(
                &self.consensus,
                header,
                IggyError::TransientNotAccepted.as_code(),
                "consumer offset accounting unavailable reply send failed",
                waiter.take(),
            )
            .await;
            return false;
        }
        let Err(capacity_error) = self.reserve_consumer_offset(kind, consumer_id) else {
            return true;
        };
        if capacity_error.first_in_episode {
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                replica_id = self.consensus.replica(),
                namespace_raw = self.namespace().inner(),
                ?kind,
                occupied = capacity_error.occupied,
                limit = capacity_error.limit,
                config = "[partition] consumer_offsets_max",
                "consumer offset admission limit reached"
            );
        }
        Self::send_partition_deny_or_log(
            &self.consensus,
            header,
            IggyError::TooManyConsumerOffsets.as_code(),
            "consumer offset capacity deny reply send failed",
            waiter.take(),
        )
        .await;
        false
    }

    #[expect(
        clippy::expect_used,
        reason = "a 64-bit `usize` holds every `u32` consumer id; the server builds for 64-bit \
                  targets only"
    )]
    pub(super) fn ensure_consumer_offset_exists(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
    ) -> Result<(), IggyError> {
        if self.durable_consumer_offsets.contains(kind, consumer_id)
            || self.has_adopted_position_offset(kind, consumer_id)
        {
            return Ok(());
        }
        // A local-only cursor is not a replicated key. Older replicas reject
        // missing-key deletes when replaying as primary during a rolling upgrade.
        if self.consensus.replica_count() > 1 {
            return Err(IggyError::ConsumerOffsetNotFound(consumer_id as usize));
        }
        let found = self.offset_key_exists(kind, consumer_id);

        let local_stranded = self
            .consumer_offset_capacity_for(kind)
            .is_stranded(consumer_id);
        if found || local_stranded {
            Ok(())
        } else {
            Err(IggyError::ConsumerOffsetNotFound(
                usize::try_from(consumer_id).expect("u32 consumer id must fit usize"),
            ))
        }
    }

    #[must_use]
    pub(super) const fn diag_ctx(&self) -> ReplicaLogContext {
        ReplicaLogContext::from_consensus(self.consensus(), PlaneKind::Partitions)
    }

    /// `None` for an external group: its value belongs to the external system.
    pub(super) fn store_offset_range_error(
        &self,
        kind: ConsumerKind,
        offset: u64,
    ) -> Option<IggyError> {
        if kind == ConsumerKind::ExternalGroup {
            return None;
        }
        let current = self.stats.current_offset();
        // Cleanup accounting can still include a retired message at offset 0.
        let empty_at_zero = current == 0 && {
            let local_contains_zero = self
                .log
                .segments()
                .first()
                .is_some_and(|segment| segment.start_offset == 0);
            let long_term_contains_zero = self.keeps_long_term_log()
                && self.long_term_trim_point().is_none()
                && self
                    .long_term_segments()
                    .first()
                    .is_some_and(|segment| segment.start_offset == 0);
            !self.holds_committed_messages() || (!local_contains_zero && !long_term_contains_zero)
        };
        (offset > current || empty_at_zero).then_some(IggyError::InvalidOffset(offset))
    }

    pub(super) fn resynchronize_consumer_offset_reservations(&mut self) {
        self.resynchronize_consumer_offset_reservations_inner(false);
    }

    /// Retry incomplete accounting at most once per shard tick, after progress.
    pub fn retry_consumer_offset_reservations(&mut self) {
        if self.any_consumer_offset_capacity_uncertain() {
            self.resynchronize_consumer_offset_reservations_inner(true);
        }
    }

    pub(super) fn any_consumer_offset_capacity_uncertain(&self) -> bool {
        self.consumer_offset_capacities
            .iter()
            .any(ConsumerOffsetCapacity::is_uncertain)
    }

    fn resynchronize_consumer_offset_reservations_inner(&mut self, from_tick: bool) {
        let current_view = self.consensus.view();
        let scan_state = (
            self.consensus.commit_min(),
            self.consensus.commit_max(),
            self.consensus.sequencer().current_sequence(),
            self.log.journal().inner.last_op(),
        );
        let uncertain = self.any_consumer_offset_capacity_uncertain();
        // After a truncation the latch rebuild below runs before the next
        // admission reads the latch, even while uncertainty holds rescans.
        let truncated = self.truncated_since_scan.take();
        if current_view == self.observed_view && !truncated {
            if uncertain && !from_tick {
                return;
            }
            let retry_requested = self.offset_reservations_need_resync.get()
                || (uncertain && self.offset_reservations_scan_state != Some(scan_state));
            if !retry_requested {
                return;
            }
        }

        if current_view != self.observed_view {
            self.last_polled_offsets.borrow_mut().clear();
            self.consumer_group_polls.clear();
            self.pending_owner_install.set(None);
            self.pending_history_transition.set(None);
            self.discard_queued_auto_commits();
            self.mark_consumer_group_offsets_dirty();
            self.forget_uncommitted_offsets();
        } else if truncated {
            // A dropped install or history transition never publishes, so a
            // latch on it refuses later admissions. A truncation follows a view
            // change, which empties the request queue, so the retained log
            // alone re-arms either latch.
            self.pending_owner_install.set(None);
            self.pending_history_transition.set(None);
            self.forget_uncommitted_offsets();
        }

        let from_op = self.consensus.commit_min().saturating_add(1);
        let commit_max = self.consensus.commit_max();
        let to_op = self
            .consensus
            .sequencer()
            .current_sequence()
            .min(self.log.journal().inner.last_op().unwrap_or(commit_max));
        // Committed offset prepares still need local apply, even if a message
        // flush already evicted their journal bytes. Never drop their staging.
        // Within one view an op is assigned once, so uncommitted staging is
        // kept too; only a view change can replace what sits at those ops, and
        // only then is the tail decoded again.
        let same_view = current_view == self.observed_view;
        let mut rebuilt: HashMap<_, _> = self
            .pending_consumer_offset_commits
            .iter()
            .filter(|(op, _)| {
                **op >= from_op && (**op <= commit_max || (same_view && **op <= to_op))
            })
            .map(|(op, pending)| (*op, *pending))
            .collect();
        let headers = self.log.journal().inner.repair_headers_in(from_op..=to_op);
        self.owner_install_barrier = headers
            .iter()
            .rev()
            .find(|(_, header)| header.operation == Operation::InstallConsumerGroupOwner)
            .map_or(0, |(op, _)| *op);
        let uncommitted_from = from_op.max(commit_max.saturating_add(1));
        let expected = to_op
            .checked_sub(uncommitted_from)
            .map_or(0, |span| span.saturating_add(1));
        let headers_missing =
            headers.keys().filter(|op| **op >= uncommitted_from).count() as u64 != expected;
        let restage_failed = self.restage_offset_reservations(headers, &mut rebuilt);
        let decode_failed = headers_missing || restage_failed;
        self.pending_consumer_offset_commits = rebuilt;
        if decode_failed {
            for capacity in &self.consumer_offset_capacities {
                capacity.mark_uncertain();
            }
        } else {
            for kind in ConsumerKind::ALL {
                let ids = self
                    .pending_consumer_offset_commits
                    .values()
                    .filter(|pending| {
                        pending.kind == kind
                            && matches!(pending.mutation, PendingConsumerOffsetMutation::Upsert(_))
                    })
                    .map(|pending| pending.consumer_id);
                self.consumer_offset_capacity_for(kind)
                    .rebuild(&self.durable_consumer_offsets, ids);
            }
        }
        self.observed_view = current_view;
        self.offset_reservations_scan_state = Some(scan_state);
        // The shard tick retries uncertainty after journal or frontier progress.
        self.offset_reservations_need_resync.set(false);
    }

    /// Re-arms the history and owner latches from `headers` and restages each
    /// consumer offset prepare that `rebuilt` lacks. Returns whether a prepare
    /// failed to decode, which ends the walk.
    fn restage_offset_reservations(
        &self,
        headers: BTreeMap<u64, PrepareHeader>,
        rebuilt: &mut HashMap<u64, PendingConsumerOffsetCommit>,
    ) -> bool {
        for (op, header) in headers {
            if header.operation == Operation::TransitionPartitionHistory
                && let Some(prepare) = self.log.journal().inner.repair_entry(op)
                && let Some(body) = prepare.as_slice().get(iggy_binary_protocol::HEADER_SIZE..)
                && let Ok(transition) = TransitionPartitionHistoryRequest::decode_from(body)
            {
                self.pending_history_transition.set(Some(transition));
            }
            if header.operation == Operation::InstallConsumerGroupOwner
                && let Some(prepare) = self.log.journal().inner.repair_entry(op)
                && let Some(body) = prepare.as_slice().get(iggy_binary_protocol::HEADER_SIZE..)
                && let Ok(installation) = InstallConsumerGroupOwnerRequest::decode_from(body)
            {
                self.pending_owner_install.set(Some(installation));
            }
            if !matches!(
                header.operation,
                Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
            ) {
                continue;
            }
            if rebuilt.contains_key(&op) {
                continue;
            }
            match self.restage_consumer_offset_from_journal(op) {
                Ok(pending) => {
                    let _: Option<PendingConsumerOffsetCommit> = rebuilt.insert(op, pending);
                }
                Err(error) => {
                    error!(
                        target: "iggy.partitions.diag",
                        plane = "partitions",
                        replica_id = self.consensus.replica(),
                        namespace_raw = self.namespace().inner(),
                        op,
                        %error,
                        "failed to rebuild consumer offset reservations after view change"
                    );
                    return true;
                }
            }
        }
        false
    }

    pub(super) fn reclaim_phantom_offsets(&self, kind: ConsumerKind, map_count: usize) {
        let capacity = self.consumer_offset_capacity_for(kind);
        if self.durable_consumer_offsets.count(kind) >= capacity.limit()
            || !capacity.should_reclaim(&self.durable_consumer_offsets)
        {
            return;
        }
        let needed = map_count.saturating_sub(capacity.limit()).saturating_add(1);
        match kind {
            ConsumerKind::Consumer => {
                self.reclaim_phantom_offset_keys(&self.consumer_offsets, kind, needed, |key| {
                    u32::try_from(*key).ok()
                });
            }
            ConsumerKind::ConsumerGroup => self.reclaim_phantom_offset_keys(
                &self.consumer_group_offsets,
                kind,
                needed,
                |key| u32::try_from(key.0).ok(),
            ),
            // Never polled, so every key it holds is durable.
            ConsumerKind::ExternalGroup => {}
        }
    }

    fn reclaim_phantom_offset_keys<K: Ord + Copy>(
        &self,
        offsets: &RefCell<BTreeMap<K, ConsumerOffset>>,
        kind: ConsumerKind,
        remaining: usize,
        consumer_id: impl Fn(&K) -> Option<u32>,
    ) {
        let capacity = self.consumer_offset_capacity_for(kind);
        // `take` ends the walk at the last key this call needs.
        let phantoms: Vec<(K, u32)> = offsets
            .borrow()
            .keys()
            .filter_map(|key| Some((*key, consumer_id(key)?)))
            .filter(|(_, id)| !capacity.holds(*id, &self.durable_consumer_offsets))
            .take(remaining)
            .collect();
        for (key, id) in phantoms {
            let _: Option<ConsumerOffset> = offsets.borrow_mut().remove(&key);
            capacity.forget_inactive_provisional(id);
            // This cursor was never durable, so the consumer's next `Next`
            // poll restarts from offset 0 and redelivers. At-least-once
            // permits it; an operator should still see it happen.
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = self.namespace().inner(),
                ?kind,
                consumer_id = id,
                "reclaimed a local consumer offset cursor with no durable backing; its next \
                 poll restarts from offset 0"
            );
        }
    }

    /// The offset that the live `offset` of `id` stands for: itself once the
    /// partition has resynchronized with its view, and otherwise the value
    /// that [`Self::forget_uncommitted_offsets`] will leave.
    pub(crate) fn settled_offset(&self, kind: ConsumerKind, id: u32, offset: u64) -> Option<u64> {
        if self.observed_view == self.consensus.view() && !self.truncated_since_scan.get() {
            return Some(offset);
        }
        self.committed_offset_cap(kind, id, offset)
    }

    /// Lower each live offset to its committed value, and drop one that has
    /// none. An auto-commit poll moves a live offset before its commit
    /// replicates, a view change or a truncation can drop that commit, and a
    /// later commit applies as a max, so the dropped value would outlive it.
    fn forget_uncommitted_offsets(&self) {
        self.forget_uncommitted_offset_keys(
            &self.consumer_offsets,
            ConsumerKind::Consumer,
            |key| u32::try_from(*key).ok(),
        );
        self.forget_uncommitted_offset_keys(
            &self.consumer_group_offsets,
            ConsumerKind::ConsumerGroup,
            |key| u32::try_from(key.0).ok(),
        );
    }

    fn forget_uncommitted_offset_keys<K: Ord>(
        &self,
        offsets: &RefCell<BTreeMap<K, ConsumerOffset>>,
        kind: ConsumerKind,
        consumer_id: impl Fn(&K) -> Option<u32>,
    ) {
        let capacity = self.consumer_offset_capacity_for(kind);
        offsets.borrow_mut().retain(|key, offset| {
            let Some(id) = consumer_id(key) else {
                return true;
            };
            if let Some(committed) =
                self.committed_offset_cap(kind, id, offset.offset.load(Ordering::Relaxed))
            {
                offset.offset.store(committed, Ordering::Relaxed);
                true
            } else {
                capacity.forget_inactive_provisional(id);
                false
            }
        });
    }

    /// `offset` capped at the committed offset of `id`, or `None` when `id`
    /// has none.
    fn committed_offset_cap(&self, kind: ConsumerKind, id: u32, offset: u64) -> Option<u64> {
        self.committed_offset(kind, id)
            .map(|committed| offset.min(committed))
    }
}
