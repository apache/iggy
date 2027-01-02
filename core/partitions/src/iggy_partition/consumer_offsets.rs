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
    ConsumerOffsetAction, ConsumerOffsetEffect, ConsumerOffsetPlan, IggyPartition,
    PendingConsumerOffsetCommit, PendingConsumerOffsetMutation, consumer_offset_effect,
    is_stale_link_store, keyed_by_group, stored_link_generation,
};
use crate::LinkGeneration;
use crate::consumer_offset_capacity::DurableOffsetState;
use crate::offset_storage::OffsetOpenHint;
use crate::types::{ConsumerGroupOffsets, ConsumerOffsets};
use iggy_binary_protocol::Operation;
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset, IggyError};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;

use tracing::warn;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// `dirs` holds one offset directory per kind, in [`ConsumerKind::index`] order.
    pub fn configure_consumer_offset_storage(
        &mut self,
        dirs: [String; ConsumerKind::COUNT],
        consumer_offsets: ConsumerOffsets,
        consumer_group_offsets: ConsumerGroupOffsets,
    ) {
        self.invalidate_poll_history();
        *self.consumer_offsets.get_mut() = consumer_offsets;
        *self.consumer_group_offsets.get_mut() = consumer_group_offsets;
        self.consumer_offset_dirs = dirs.map(Some);
    }

    /// Seed committed membership from one recovered offset file.
    pub fn seed_recovered_consumer_offset(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        committed_offset: u64,
        persisted_high_water: u64,
    ) {
        let _: bool = self.durable_consumer_offsets.record_recovered(
            kind,
            consumer_id,
            committed_offset,
            persisted_high_water,
        );
    }

    /// Give the recovered offset of external group `group_id` the link
    /// generation that its file holds.
    pub(crate) fn seed_recovered_link_generation(&self, group_id: u32, generation: LinkGeneration) {
        let kind = ConsumerKind::ExternalGroup;
        if let Some(state) = self.durable_consumer_offsets.get(kind, group_id) {
            let _: bool = self.durable_consumer_offsets.record_state(
                kind,
                group_id,
                DurableOffsetState {
                    generation,
                    ..state
                },
            );
        }
    }

    /// Drop a recovered offset whose file boot removed, as if it had never been loaded.
    pub(crate) fn forget_recovered_consumer_offset(&self, kind: ConsumerKind, consumer_id: u32) {
        match kind {
            ConsumerKind::Consumer => {
                let _: Option<ConsumerOffset> = self
                    .consumer_offsets
                    .borrow_mut()
                    .remove(&(consumer_id as usize));
            }
            ConsumerKind::ConsumerGroup => {
                let _: Option<ConsumerOffset> = self
                    .consumer_group_offsets
                    .borrow_mut()
                    .remove(&ConsumerGroupId(consumer_id as usize));
            }
            // The durable table below is the only store of an external offset.
            ConsumerKind::ExternalGroup => {}
        }
        let _: bool = self.durable_consumer_offsets.remove(kind, consumer_id);
    }

    /// Count `consumer_id` against the capacity of `kind` as a stranded key,
    /// one whose offset file boot could not load. Returns whether it was
    /// recorded: a key the durable offsets hold is not stranded.
    pub fn seed_stranded_consumer_offset(&self, kind: ConsumerKind, consumer_id: u32) -> bool {
        if !self.durable_consumer_offsets.contains(kind, consumer_id) {
            self.consumer_offset_capacity_for(kind)
                .record_stranded(consumer_id);
            return true;
        }
        false
    }

    /// Restore the op of the committed delete that emptied the recovered table.
    pub(crate) fn seed_offsets_emptied_at(&self, op: u64) {
        self.durable_consumer_offsets.set_emptied_at(op);
    }

    /// The number of `kind` keys in the durable offset table.
    #[must_use]
    pub fn durable_consumer_offset_count(&self, kind: ConsumerKind) -> usize {
        self.durable_consumer_offsets.count(kind)
    }

    /// The consumer or group ids of `kind` currently in the durable offset table.
    #[must_use]
    pub fn durable_consumer_offset_ids(&self, kind: ConsumerKind) -> Vec<u32> {
        self.durable_consumer_offsets
            .with_entries(kind, |entries| entries.keys().copied().collect())
    }

    /// The number of `kind` keys that count against its capacity: the durable
    /// keys plus every pending, provisional or stranded key they do not hold.
    #[must_use]
    pub fn occupied_consumer_offset_count(&self, kind: ConsumerKind) -> usize {
        self.consumer_offset_capacity_for(kind)
            .occupied(&self.durable_consumer_offsets)
    }

    /// The number of `kind` offsets held in memory. An external group keeps
    /// no in-memory map, so its count is the durable one.
    #[must_use]
    pub fn consumer_offset_map_count(&self, kind: ConsumerKind) -> usize {
        match kind {
            ConsumerKind::Consumer => self.consumer_offsets.borrow().len(),
            ConsumerKind::ConsumerGroup => self.consumer_group_offsets.borrow().len(),
            ConsumerKind::ExternalGroup => self.durable_consumer_offsets.count(kind),
        }
    }

    /// Stage an already journaled mutation without touching its offset file.
    /// The commit driver persists it before publication, so discarding an
    /// uncommitted prepare does not require rolling back a file write.
    ///
    /// A store below the bound of the object delete in flight cancels it
    /// here, since a peer may apply the store before it applies on this
    /// replica.
    pub(crate) fn stage_consumer_offset_upsert(
        &mut self,
        op: u64,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
        auto_commit: bool,
    ) {
        let pending = if auto_commit {
            PendingConsumerOffsetCommit::upsert_auto_commit(kind, consumer_id, offset)
        } else {
            PendingConsumerOffsetCommit::upsert(kind, consumer_id, offset)
        };
        let barrier_offset = pending.barrier_offset();
        let replaced = self.pending_consumer_offset_commits.insert(op, pending);
        if let Some(replaced) = replaced {
            self.refresh_consumer_offset_reservation(replaced.kind, replaced.consumer_id);
        }
        self.refresh_consumer_offset_reservation(kind, consumer_id);
        self.stop_object_deletes_needed_after(|| barrier_offset);
    }

    /// Stage a consumer offset delete for the replicated op. See
    /// [`Self::stage_consumer_offset_upsert`] for the ordering contract.
    ///
    /// Deliberately infallible: this runs on the replicated-apply path (every
    /// replica), where the offset may legitimately be absent (e.g. a backup
    /// that never observed the primary-only `NoAck` store). The client-facing
    /// "offset must exist" precondition is enforced once at primary admission
    /// (`ensure_consumer_offset_exists` in `on_request`); re-checking here would
    /// fail the replicated apply on such a replica and wedge the group.
    pub(crate) fn stage_consumer_offset_delete(
        &mut self,
        op: u64,
        kind: ConsumerKind,
        consumer_id: u32,
    ) {
        let pending = PendingConsumerOffsetCommit::delete(kind, consumer_id);
        if let Some(replaced) = self.pending_consumer_offset_commits.insert(op, pending) {
            self.refresh_consumer_offset_reservation(replaced.kind, replaced.consumer_id);
        }
    }

    #[cfg(test)]
    pub(crate) async fn apply_staged_consumer_offset_commit(
        &mut self,
        op: u64,
    ) -> Result<(), IggyError> {
        // Keep the staged cursor until materialization succeeds. The commit
        // walk fences a failed apply, which must not look like a completed op.
        let pending = match self.pending_consumer_offset_commits.get(&op) {
            Some(pending) => *pending,
            // A view change clears the staged table (uncommitted ops may be
            // superseded by the new view's log), and suffixes adopted via
            // DoViewChange/StartView or journal repair never pass the live
            // staging path at all. The journal entry IS the new view's
            // authoritative content for this op, so re-derive the commit
            // from it instead of wedging the commit walk.
            None => self.restage_consumer_offset_from_journal(op)?,
        };
        // Persist to the on-disk offset table first so a crash after the
        // in-memory apply cannot observe a readable offset that was not
        // durably stored; the in-memory update is idempotent on replay
        // because we look up by (kind, id).
        self.persist_consumer_offset_commit(pending).await?;
        if let Some(persistence) = &self.persistence {
            persistence.mark_offset_dirty(
                pending.kind.index(),
                pending.consumer_id,
                matches!(pending.mutation, PendingConsumerOffsetMutation::Upsert(_)),
            );
        }
        let operation = match pending.mutation {
            PendingConsumerOffsetMutation::Upsert(_) => Operation::StoreConsumerOffset,
            PendingConsumerOffsetMutation::Delete => Operation::DeleteConsumerOffset,
        };
        // A covered store also depends on an earlier dirty directory entry.
        self.consumer_offset_dirs_touched[pending.kind.index()].set(Some((op, operation)));
        self.apply_consumer_offset_commit(pending);
        let _: Option<PendingConsumerOffsetCommit> =
            self.pending_consumer_offset_commits.remove(&op);
        self.refresh_consumer_offset_reservation(pending.kind, pending.consumer_id);
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn write_consumer_offset(
        &self,
        path: &str,
        offset: u64,
        persisted: bool,
    ) -> Result<(), IggyError> {
        let job = self.prepare_consumer_offset_write(
            path,
            offset,
            persisted,
            false,
            OffsetOpenHint::OpenFirst,
        );
        let result = job.execute_with_storage(&self.storage()).await;
        self.accept_consumer_offset_write(result).map(|_| ())
    }

    #[cfg(test)]
    pub(super) async fn write_cold_consumer_offset(
        &self,
        path: &str,
        offset: u64,
        persisted: bool,
    ) -> Result<(u64, bool), IggyError> {
        let job = self.prepare_consumer_offset_write(
            path,
            offset,
            persisted,
            true,
            OffsetOpenHint::OpenFirst,
        );
        let result = job.execute_with_storage(&self.storage()).await;
        self.accept_consumer_offset_write(result)
            .map(|value| (value.offset, value.written))
    }

    fn prepare_consumer_offset_write(
        &self,
        path: &str,
        offset: u64,
        persisted: bool,
        fold_max: bool,
        open_hint: OffsetOpenHint,
    ) -> crate::io::OffsetIoJob {
        let (owner, checked_out) = match (&self.persistence, persisted) {
            (Some(persistence), _) => (
                crate::io::OffsetFileOwner::Wal,
                persistence.checkout_offset_file(path),
            ),
            (None, false) => self.workerless_offset_files.checkout(path).map_or(
                (crate::io::OffsetFileOwner::Uncached, None),
                |checked_out| (crate::io::OffsetFileOwner::Workerless, Some(checked_out)),
            ),
            (None, true) => {
                self.workerless_offset_files.retire(path);
                self.workerless_offset_files.discard_retired();
                (crate::io::OffsetFileOwner::Uncached, None)
            }
        };
        let (file, permit) =
            checked_out.map_or((None, None), |(file, permit)| (file, Some(permit)));
        crate::io::OffsetIoJob {
            path: path.to_owned(),
            offset,
            generation: LinkGeneration::NONE,
            fold_max,
            persisted,
            open_hint,
            owner,
            file,
            permit,
            retired_marker: None,
        }
    }

    fn accept_consumer_offset_write(
        &self,
        result: crate::io::OffsetIoResult,
    ) -> Result<crate::offset_storage::PersistedOffset, IggyError> {
        let crate::io::OffsetIoResult {
            path,
            owner,
            file,
            permit,
            outcome,
            write_error,
        } = result;
        match owner {
            crate::io::OffsetFileOwner::Wal => {
                let persistence = self
                    .persistence
                    .as_ref()
                    .ok_or(IggyError::CannotWriteToFile)?;
                if let (Some(file), Some(permit)) = (file, permit) {
                    persistence.return_offset_file(&path, file, permit);
                } else {
                    persistence.retire_offset_file(&path);
                }
                if let Some(error) = write_error {
                    persistence.fail_operation(error, Operation::StoreConsumerOffset);
                }
            }
            crate::io::OffsetFileOwner::Workerless => {
                if write_error.is_some() || file.is_none() {
                    self.workerless_offset_files.retire(&path);
                }
                if let (Some(file), Some(permit)) = (file, permit) {
                    self.workerless_offset_files.put(&path, file, permit);
                }
                self.workerless_offset_files.discard_retired();
            }
            crate::io::OffsetFileOwner::Uncached => {}
        }
        outcome
    }

    pub(crate) fn retire_consumer_offset_file(&self, path: &str) {
        if let Some(persistence) = &self.persistence {
            persistence.retire_offset_file(path);
        } else {
            self.workerless_offset_files.retire(path);
            self.workerless_offset_files.discard_retired();
        }
    }

    fn prepare_consumer_offset_delete(&self, path: &str) -> crate::io::OffsetDeleteIoJob {
        self.retire_consumer_offset_file(path);
        crate::io::OffsetDeleteIoJob {
            path: path.to_owned(),
            emptied_marker: None,
        }
    }

    #[cfg(test)]
    pub(super) async fn persist_consumer_offset_commit(
        &self,
        pending: PendingConsumerOffsetCommit,
    ) -> Result<(), IggyError> {
        let tracked = self
            .durable_consumer_offsets
            .get(pending.kind, pending.consumer_id);
        let effect = self
            .persist_consumer_offset_effect(pending, tracked)
            .await?;
        self.publish_consumer_offset_effect(effect);
        Ok(())
    }

    #[cfg(test)]
    async fn persist_consumer_offset_effect(
        &self,
        pending: PendingConsumerOffsetCommit,
        tracked: Option<DurableOffsetState>,
    ) -> Result<ConsumerOffsetEffect, IggyError> {
        let plan = self.plan_consumer_offset_effect(
            pending,
            tracked,
            self.durable_consumer_offsets.emptied_at(),
        );
        if let Some(effect) = plan.ready_effect() {
            return Ok(effect);
        }
        let job = self.capture_consumer_offset_effect(&plan)?;
        let result = job
            .execute_with_storage(&self.storage(), self.consensus().message_bus())
            .await;
        self.accept_consumer_offset_effect(plan, result)
    }

    /// `table_emptied_at` is the emptied-at op of the table this effect lands in.
    pub(super) fn plan_consumer_offset_effect(
        &self,
        pending: PendingConsumerOffsetCommit,
        tracked: Option<DurableOffsetState>,
        table_emptied_at: u64,
    ) -> ConsumerOffsetPlan {
        let has_path = self.consumer_offsets_dir(pending.kind).is_some();
        let stale = is_stale_link_store(pending, tracked);
        let action = match pending.mutation {
            // Admission refuses such a store, so only one that a newer store
            // overtook in the log gets here, and it commits as no change.
            PendingConsumerOffsetMutation::Upsert(_) if stale => {
                ConsumerOffsetAction::Ready(tracked)
            }
            PendingConsumerOffsetMutation::Upsert(offset) => {
                if !has_path {
                    ConsumerOffsetAction::Ready(
                        consumer_offset_effect(pending, tracked, offset).state,
                    )
                } else if pending.auto_commit
                    && let Some(state) = tracked
                        .filter(|state| !state.recovered && offset <= state.persisted_high_water)
                {
                    ConsumerOffsetAction::Ready(
                        consumer_offset_effect(pending, tracked, state.persisted_high_water).state,
                    )
                } else {
                    ConsumerOffsetAction::Write {
                        offset: if pending.auto_commit {
                            tracked.map_or(offset, |state| state.committed_offset.max(offset))
                        } else {
                            offset
                        },
                        fold_max: pending.auto_commit && tracked.is_none(),
                    }
                }
            }
            PendingConsumerOffsetMutation::Delete => {
                if has_path {
                    ConsumerOffsetAction::Delete
                } else {
                    ConsumerOffsetAction::Ready(None)
                }
            }
        };
        ConsumerOffsetPlan {
            pending,
            tracked,
            persisted: self.consumer_offset_durability().is_persisted()
                && self.persistence.is_none(),
            action,
            emptied_at: (!stale
                && matches!(pending.mutation, PendingConsumerOffsetMutation::Upsert(_))
                && table_emptied_at != 0)
                .then_some(0),
        }
    }

    pub(super) fn capture_consumer_offset_effect(
        &self,
        plan: &ConsumerOffsetPlan,
    ) -> Result<crate::io::PartitionIoJob<SB>, IggyError> {
        let path = self
            .persisted_offset_path(plan.pending.kind, plan.pending.consumer_id)
            .ok_or(IggyError::CannotWriteToFile)?;
        let marker = plan
            .emptied_at
            .and_then(|emptied_at| Some((self.emptied_marker_path()?, emptied_at)));
        match plan.action {
            ConsumerOffsetAction::Write { offset, fold_max } => {
                let open_hint = if plan.tracked.is_none() {
                    OffsetOpenHint::CreateFirst
                } else {
                    OffsetOpenHint::OpenFirst
                };
                let mut job = self.prepare_consumer_offset_write(
                    &path,
                    offset,
                    plan.persisted,
                    fold_max,
                    open_hint,
                );
                job.generation = stored_link_generation(plan.pending, plan.tracked);
                job.retired_marker = marker.map(|(marker, _)| marker);
                Ok(crate::io::PartitionIoJob::OffsetWrite(job))
            }
            ConsumerOffsetAction::Delete => {
                let mut job = self.prepare_consumer_offset_delete(&path);
                job.emptied_marker = marker;
                Ok(crate::io::PartitionIoJob::OffsetDelete(job))
            }
            ConsumerOffsetAction::Ready(_) => Err(IggyError::CannotWriteToFile),
        }
    }

    pub(super) fn accept_consumer_offset_effect(
        &self,
        plan: ConsumerOffsetPlan,
        result: crate::io::PartitionIoResult,
    ) -> Result<ConsumerOffsetEffect, IggyError> {
        let pending = plan.pending;
        match (plan.action, result) {
            (
                ConsumerOffsetAction::Write { .. },
                crate::io::PartitionIoResult::OffsetWrite(result),
            ) => {
                let value = self.accept_consumer_offset_write(result)?;
                if value.written && plan.persisted {
                    self.mark_consumer_offset_dir_dirty(pending.kind);
                }
                Ok(consumer_offset_effect(pending, plan.tracked, value.offset))
            }
            (ConsumerOffsetAction::Delete, crate::io::PartitionIoResult::OffsetDelete(outcome)) => {
                match outcome {
                    Ok(removed) => {
                        if removed && plan.persisted {
                            self.mark_consumer_offset_dir_dirty(pending.kind);
                        }
                        Ok(ConsumerOffsetEffect {
                            pending,
                            state: None,
                        })
                    }
                    // Only a failed unlink reports this error. The marker write
                    // after a successful one leaves no file behind to strand.
                    Err(error @ IggyError::CannotDeleteConsumerOffsetFile(_)) => {
                        self.consumer_offset_capacity_for(pending.kind)
                            .record_stranded(pending.consumer_id);
                        warn!(
                            target: "partitions::iggy_partition",
                            namespace_raw = self.namespace().inner(),
                            kind = ?pending.kind, consumer_id = pending.consumer_id, %error,
                            "committed consumer offset delete could not remove its file"
                        );
                        Err(error)
                    }
                    Err(error) => Err(error),
                }
            }
            _ => Err(IggyError::CannotWriteToFile),
        }
    }

    pub(super) fn publish_consumer_offset_effect(&self, effect: ConsumerOffsetEffect) {
        let ConsumerOffsetEffect { pending, state } = effect;
        let capacity = self.consumer_offset_capacity_for(pending.kind);
        if let Some(state) = state {
            let created = !self
                .durable_consumer_offsets
                .contains(pending.kind, pending.consumer_id);
            if pending.auto_commit {
                self.durable_consumer_offsets.record_auto_commit(
                    pending.kind,
                    pending.consumer_id,
                    state.committed_offset,
                    state.persisted_high_water,
                );
            } else {
                let _: bool = self.durable_consumer_offsets.record_state(
                    pending.kind,
                    pending.consumer_id,
                    state,
                );
            }
            if keyed_by_group(pending.kind) && created {
                self.mark_consumer_group_offsets_dirty();
            }
            if pending.kind != ConsumerKind::ExternalGroup {
                self.stop_object_deletes_needed_after(|| {
                    self.durable_consumer_offsets
                        .get(pending.kind, pending.consumer_id)
                        .map(|committed| committed.committed_offset)
                });
            }
        } else {
            let _: bool = self
                .durable_consumer_offsets
                .remove(pending.kind, pending.consumer_id);
            capacity.forget_inactive_provisional(pending.consumer_id);
            capacity.rearm_if_below_limit(&self.durable_consumer_offsets);
        }
        capacity.clear_stranded(pending.consumer_id);
    }
}
