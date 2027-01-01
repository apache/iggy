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

#[cfg(any(test, feature = "simulator"))]
use super::TaggedSender;
#[cfg(any(test, feature = "simulator"))]
use super::validate_sender_ordering;
use super::{
    IggyShard, LifecycleFrame, MetadataSubmit, ReconcileOp, RestorableMetadataStm, ShardFrame,
};
#[cfg(any(test, feature = "simulator"))]
use crate::shards_table::PartitionShards;
use crate::shards_table::ShardsTable;
use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyExpiry, IggyTimestamp};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::migration::MigrationGate;
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
use std::collections::BTreeSet;
use std::rc::Rc;

impl<B: MessageBus, SB> ReconcileOp<B, SB> {
    const fn follow_up_namespace(&self) -> Option<IggyNamespace> {
        match self {
            Self::InsertOwned { namespace, .. }
            | Self::InsertRouted { namespace, .. }
            | Self::ConfirmRemove { namespace }
            | Self::RemoveRouted { namespace } => Some(*namespace),
            // A refresh changes neither mount nor routing. Rechecking it
            // would queue another refresh on every pass.
            Self::RefreshTopicOptions { .. } => None,
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Attach the sender mesh to a shard built by [`Self::without_inbox`], which
    /// leaves it empty.
    ///
    /// Exists for out-of-crate tests: the paths that hand work back to the pump
    /// (`stage_transient_deny`, the parked-frame re-dispatch) index
    /// `senders[self.id]`, so without a mesh they silently no-op and a test
    /// asserting on them proves nothing. The caller must keep the paired
    /// receivers alive; dropping one turns every `try_send` into `Disconnected`.
    ///
    /// Whole mesh, not one sender: consumers index by shard id and
    /// `forward_metadata_submit` indexes `senders[0]` unconditionally, so a
    /// one-element vec is correct only for shard 0. `partition_shards` counts it,
    /// as in both constructors.
    ///
    /// # Panics
    /// If the mesh is not ordered `senders[i].shard_id() == i` or does not cover
    /// this shard. Either routes frames to the wrong pump. Also if it holds more
    /// than `u16::MAX` senders, more than the shard count can hold.
    #[cfg(any(test, feature = "simulator"))]
    #[expect(
        clippy::expect_used,
        reason = "only tests call this, with a mesh ordered by shard id and at most `u16::MAX` \
                  senders, as the Panics section requires"
    )]
    pub fn attach_senders(&mut self, senders: Vec<TaggedSender>) {
        assert!(
            (self.id as usize) < senders.len(),
            "attach_senders: mesh of {} does not cover shard {}",
            senders.len(),
            self.id
        );
        validate_sender_ordering(&senders).expect("attach_senders: mesh must be ordered by shard");
        let count = u16::try_from(senders.len()).expect("shard count fits u16");
        self.partition_shards =
            PartitionShards::new(count, self.partition_shards.skip_shard_zero());
        self.senders = senders;
    }

    /// `None` removes the handler; subsequent ticks drop with a metric bump.
    pub fn set_metadata_tick_handler(&self, handler: Option<Rc<dyn Fn()>>) {
        *self.metadata_tick_handler.borrow_mut() = handler;
    }

    /// Returns `true` if a handler ran. Pump bumps the drop metric on `false`.
    pub fn dispatch_metadata_commit_tick(&self) -> bool {
        self.signal_reconcile_wake()
    }

    /// Internal: invoke the installed wake handler (same channel the
    /// metadata commit tick uses). Called from `ConfirmRemove` so the
    /// reconciler re-runs immediately after the pump drops a tombstoned
    /// partition, tightening the delete-recreate-same-ns latency window
    /// from one `reconcile_periodic_interval` to one pump-iter.
    pub(super) fn signal_reconcile_wake(&self) -> bool {
        let handler = self.metadata_tick_handler.borrow().clone();
        handler.is_some_and(|handler| {
            handler();
            true
        })
    }

    /// Stage a partition mutation for the pump.
    ///
    /// Marker `try_send` is best-effort; the pump's tail drain on every
    /// frame and its consensus-tick drain catch dropped markers, so the
    /// queue never strands ops for longer than one tick.
    pub fn enqueue_reconcile_op(&self, op: ReconcileOp<B, SB>) {
        self.reconcile_queue.borrow_mut().push_back(op);
        self.wake_reconcile_apply();
    }

    /// The namespaces recorded for the reconciler since the last call: every
    /// mount or routing change, and every partition install that finished. An op
    /// staged before a delete and applied after it leaves a ghost that only
    /// this record names.
    #[must_use]
    pub fn take_reconcile_needed(&self) -> BTreeSet<IggyNamespace> {
        self.reconcile_needed.take()
    }

    /// Whether `namespace` is recorded and not yet taken.
    #[must_use]
    pub fn reconcile_needed_contains(&self, namespace: IggyNamespace) -> bool {
        self.reconcile_needed.borrow().contains(&namespace)
    }

    /// Consumes a recorded quarantine failure for `namespace`, if any.
    #[must_use]
    pub fn take_quarantine_failed(&self, namespace: IggyNamespace) -> bool {
        self.quarantine_failed.borrow_mut().remove(&namespace)
    }

    /// Record that a partition's quarantine failed and wake the reconciler to
    /// re-drive teardown and reload the directory.
    pub fn note_quarantine_failed(&self, namespace: IggyNamespace) {
        let _: bool = self.quarantine_failed.borrow_mut().insert(namespace);
        let _: bool = self.reconcile_needed.borrow_mut().insert(namespace);
        let _: bool = self.signal_reconcile_wake();
    }

    /// Wake the pump after off-pump work becomes visible. A refused marker is
    /// safe because a full inbox has already woken the pump, whose frame and
    /// tick arms both apply staged reconciliation work.
    pub(super) fn wake_reconcile_apply(&self) {
        let Some(sender) = self.senders.get(self.id as usize) else {
            return;
        };
        // A full inbox has already woken the pump.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::ReconcileApply))
            .ok();
    }

    /// `true` when an `InsertOwned` for `namespace` is built and queued but not
    /// yet applied.
    ///
    /// The reconciler's own "already handled" test is `IggyPartitions::contains`,
    /// which only turns true once the pump applies, so without this a pass run
    /// during that lag rebuilds a namespace an earlier pass already built. The
    /// queue IS the record of that in-flight work, so asking it cannot drift
    /// from reality the way a parallel set would: every op leaves the queue
    /// through `apply_reconcile_ops`, which either inserts or discards.
    ///
    /// Deliberately blind to `epoch`. Matching it would let a delete + recreate
    /// landing inside the lag build a second incarnation over the queued one's
    /// on-disk path, which is the case this exists to prevent; the recreate is
    /// not lost, it costs one pass. The queued (dead-epoch) op applies, and the
    /// next pass reads the epoch mismatch off the routing row and takes the
    /// stale-incarnation teardown into a clean rebuild.
    pub fn has_staged_insert_owned(&self, namespace: IggyNamespace) -> bool {
        self.reconcile_queue.borrow().iter().any(|op| {
            matches!(
                op,
                ReconcileOp::InsertOwned {
                    namespace: staged_namespace,
                    ..
                } if *staged_namespace == namespace
            )
        })
    }

    /// Stage a segment-cleaner pass for `namespace` on this shard's pump. The
    /// timer task resolves retention config off-pump and stamps `now`; the pump
    /// is the single writer of partition state, so the deletion runs there,
    /// serialized with reads. The pass names the partition mounted now, and
    /// the pump drops it once another incarnation is mounted. Nothing is
    /// staged while none is. Returns `false` when this shard's inbox refused
    /// the pass, so the cleaner starts its next pass there.
    pub fn request_clean_partition(
        &self,
        namespace: IggyNamespace,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) -> bool {
        let Some(sender) = self.senders.get(self.id as usize) else {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PARTITION,
                crate::metrics::frame_drop_reason::UNROUTABLE,
            );
            return false;
        };
        let Some(created_revision) = self.mounted_revision(namespace) else {
            return true;
        };
        let Err(error) = sender.try_send(ShardFrame::lifecycle(LifecycleFrame::CleanPartition {
            namespace,
            created_revision,
            now,
            message_expiry,
            max_bytes,
        })) else {
            return true;
        };
        self.metrics.record_frame_drop(
            crate::metrics::frame_drop_variant::PARTITION,
            crate::coordinator::classify_try_send_err(&error),
        );
        tracing::debug!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            "segment cleaner pass refused by own inbox: {error:?}"
        );
        false
    }

    /// Stage a retention pass for `namespace`, a partition of a tiered or a
    /// `geo_link` topic,
    /// on this shard's pump. `created_revision` is the incarnation the policy
    /// belongs to, and `committed_up_to` the truncation watermark metadata
    /// already holds for it, `None` while nothing was trimmed. Returns `false`
    /// when this shard's inbox refused the pass, so the cleaner starts its
    /// next pass there.
    pub fn request_retain_partition(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
        committed_up_to: Option<u64>,
    ) -> bool {
        self.senders.get(self.id as usize).is_some_and(|sender| {
            sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::RetainPartition {
                    namespace,
                    created_revision,
                    now,
                    message_expiry,
                    max_bytes,
                    committed_up_to,
                }))
                .is_ok()
        })
    }

    /// Run a retention pass over `namespace` on the pump: when its partition
    /// is the incarnation `created_revision` and a primary, tiered or of a
    /// `geo_link` topic, whose
    /// retention removes segments past `committed_up_to`, hand the offset to
    /// shard 0 to commit.
    pub(crate) fn on_retain_partition(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
        committed_up_to: Option<u64>,
    ) where
        M: StreamsFrontend,
    {
        // The peers that pull a `geo_link` topic hold what they did not pull
        // yet, through the positions they keep here, up to the cap.
        let settings = self.link_hold_settings();
        let holders = self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .geo_link_holders(namespace, &settings.peers);
        let group_ids: Vec<u32> = holders.iter().map(|holder| holder.group_id).collect();
        // The policy and the watermark belong to `created_revision`. Judged
        // against any other incarnation they would truncate a topic that
        // never had this policy.
        let retention = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .filter(|partition| partition.created_revision() == created_revision)
            .and_then(|partition| {
                partition.total_retention_end_held(
                    now,
                    message_expiry,
                    max_bytes,
                    &group_ids,
                    settings.cap,
                )
            });
        self.report_link_holds(namespace, &holders, retention.as_ref());
        let decision = retention.and_then(|retention| retention.end);
        // The same decision comes back on every tick until the replicas
        // enforce it, and committing it again would only wake every
        // reconciler.
        if let Some(up_to_offset) = decision
            && Some(up_to_offset) > committed_up_to
        {
            self.forward_metadata_submit(MetadataSubmit::RetentionTruncate {
                namespace,
                created_revision,
                up_to_offset: Some(up_to_offset),
            });
        }
    }

    /// Run the segment cleaner pass that [`Self::request_clean_partition`]
    /// staged for `namespace`.
    pub(crate) async fn on_clean_partition(
        &self,
        namespace: IggyNamespace,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        // A fenced partition still belongs to the closed import until this
        // replica applies the opening for the whole catalog.
        if self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|state| state.cluster.migration.gate() == MigrationGate::ImportClosed)
        {
            return;
        }
        // Pump-side: the single writer of partition state. The timer
        // task already resolved the retention decision off-pump, so
        // this only mutates, serialized with reads on the same loop.
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        // The I/O lane finishes a removal after its pass, so a voter that
        // removes on every pass would never report from the end of one. It
        // reports the start the previous removal left before the next one.
        let dispatched = partition.has_io_dispatcher();
        if dispatched {
            self.report_retention_start(namespace, partition);
        }
        let removal = partition
            .clean_expired_segments(now, message_expiry, max_bytes)
            .await;
        if removal.invalidates_transfer {
            self.drop_partition_transfer_state(namespace, partition);
        }
        if removal.segments > 0 {
            tracing::debug!(
                shard = self.id,
                namespace_raw = namespace.inner(),
                segments = removal.segments,
                messages = removal.messages,
                "segment cleaner removed sealed segments"
            );
        }
        if removal.budget_spent {
            // The pass stopped on its per-frame budget with more to
            // remove. Leaving the rest to the next interval tick
            // caps reclaim at one budget per interval, which a
            // producer outruns forever on small segments. Re-stage
            // as a frame rather than looping, so the pump keeps
            // interleaving consensus ticks between passes. This
            // terminates: a pass re-arms only when MORE than a full
            // budget was removable and it retires exactly the
            // budget, so the backlog strictly shrinks; a pass held
            // by the consumer barrier stops at or below the budget
            // and does not re-arm at all. The re-staged pass reports
            // the start it reaches. A refused one waits for the cleaner's
            // next pass.
            let _: bool = self.request_clean_partition(namespace, now, message_expiry, max_bytes);
        } else if !dispatched {
            self.report_retention_start(namespace, partition);
        }
    }

    /// Drop what this shard keeps of the partition of `namespace` beside the
    /// partition itself.
    fn forget_removed_partition(&self, namespace: IggyNamespace) {
        self.drop_transfers_for(namespace.inner());
        self.forget_parked_votes(namespace.inner());
        self.forget_link_holds(namespace);
        self.forget_geo_positions_partition(namespace);
        // Here and not on the next tick: a partition created in its place
        // before then takes the namespace, and its first sends would claim
        // their offsets behind these, which never reach it. A refused staged
        // send answers the held and delayed ones too, but with none staged
        // they would wait on for the new partition.
        self.deny_staged_fresh_sends(namespace);
        self.deny_held_sends(namespace);
        self.deny_delayed_fresh_sends(namespace);
    }

    /// Stage an eviction pass for `namespace` on this shard's pump, for the
    /// partition mounted now as [`Self::request_clean_partition`] does.
    /// Returns `false` when this shard's inbox refused the pass, so the
    /// cleaner starts its next pass there.
    pub fn request_evict_partition(
        &self,
        namespace: IggyNamespace,
        now: IggyTimestamp,
        envelope: partitions::LocalEnvelope,
    ) -> bool {
        let Some(sender) = self.senders.get(self.id as usize) else {
            return false;
        };
        let Some(created_revision) = self.mounted_revision(namespace) else {
            return true;
        };
        sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::EvictPartition {
                namespace,
                created_revision,
                now,
                envelope,
            }))
            .is_ok()
    }

    /// Stage a `TruncatePartition` enforcement for `namespace` on this shard's
    /// pump: delete sealed segments up to `up_to_offset`. The reconciler calls
    /// this after observing a committed delete watermark for an owned partition.
    pub fn request_truncate_partition(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        up_to_offset: u64,
    ) {
        let Some(sender) = self.senders.get(self.id as usize) else {
            return;
        };
        // The reconciler keeps the namespace pending until the trim lands, so
        // its next pass asks again.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::TruncatePartition {
                namespace,
                created_revision,
                up_to_offset,
            }))
            .ok();
    }

    /// Whether the partition mounted under `namespace` is still the
    /// incarnation `created_revision` that work was staged for. A delete and
    /// a create of the topic can mount another one under the same ids while
    /// that work waits.
    pub(crate) fn mounts_incarnation(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> bool {
        self.mounted_revision(namespace) == Some(created_revision)
    }

    pub(crate) fn mounted_revision(&self, namespace: IggyNamespace) -> Option<u64> {
        self.plane
            .partitions()
            .with_partition(&namespace, IggyPartition::created_revision)
    }

    /// Drain and apply staged [`ReconcileOp`]s on the pump task.
    ///
    /// Synchronous: every arm is in-memory only. `ConfirmRemove`'s fsync and
    /// blocking close are offloaded to a detached task so the pump does not
    /// stall on bulk teardown. An `InsertOwned` can stage parked frames, so a
    /// live-pump caller must return to the ranked redispatch select arm before
    /// reading the inbox again. The graceful-shutdown caller drains the queue
    /// explicitly because it has already left the select loop.
    pub fn apply_reconcile_ops(&self)
    where
        B: MessageBus + 'static,
        M: StreamsFrontend,
    {
        if self.reconcile_queue.borrow().is_empty() {
            return;
        }
        let self_shard_id = self.id;
        let partitions = self.plane.partitions();
        let mut confirmed_remove = false;
        for op in self.reconcile_queue.take() {
            if let Some(namespace) = op.follow_up_namespace() {
                let _: bool = self.reconcile_needed.borrow_mut().insert(namespace);
            }
            match op {
                ReconcileOp::InsertOwned {
                    namespace,
                    partition,
                    epoch,
                } => {
                    // The shutdown drain owns a fixed set of partition owners.
                    if self.shutting_down.get() {
                        continue;
                    }
                    // Idempotent apply, mirroring `ConfirmRemove` (idempotent
                    // via `remove`'s `None` early-return). An unconditional
                    // `insert` over a live namespace would push a duplicate
                    // partition and overwrite the `ns -> idx` entry, orphaning
                    // the first: its VSR group + segment writers leak and `len`
                    // inflates.
                    //
                    // A backstop, not the mechanism. The reconciler's target
                    // check skips a namespace whose `InsertOwned` is already
                    // staged ([`Self::has_staged_insert_owned`]), so a second op for a
                    // live namespace should not be built at all. Dropping one
                    // here is damage control rather than a free no-op: the
                    // build already planted its initial segment over the live
                    // incarnation's path and folded that into the namespace's
                    // shared stats.
                    if partitions.contains(&namespace) {
                        tracing::error!(
                            target: "shard",
                            shard = self_shard_id,
                            ns_raw = namespace.inner(),
                            epoch,
                            "discarding duplicate InsertOwned for a live namespace: the \
                             staged-op guard was bypassed and the build re-planted segment 0 \
                             over the live incarnation's path"
                        );
                        self.metrics.record_duplicate_partition_build_discarded();
                        drop(partition);
                        continue;
                    }
                    // A standing tombstone is a damage verdict or an
                    // unfinished teardown, and it lifts only through
                    // `ConfirmRemove` below, i.e. proof the disk delete
                    // completed. Inserting would route the namespace while
                    // the verdict stands: the plane drops requests for
                    // tombstoned namespaces without replying, so clients
                    // would hang to their read timeout over data declared
                    // lost. The reconciler skips tombstoned namespaces
                    // before building, so reaching this means the op was
                    // staged before the fence landed. Damage control like
                    // the guard above: the build already planted its
                    // initial segment on disk.
                    if partitions.is_tombstoned(&namespace) {
                        tracing::error!(
                            target: "shard",
                            shard = self_shard_id,
                            ns_raw = namespace.inner(),
                            epoch,
                            "discarding InsertOwned for a tombstoned namespace: the \
                             tombstone lifts only via ConfirmRemove, never by routing a \
                             fresh build over it"
                        );
                        drop(partition);
                        continue;
                    }
                    self.mount_partition(namespace, *partition, epoch);
                }
                ReconcileOp::InsertRouted {
                    namespace,
                    owner,
                    epoch,
                } => {
                    self.shards_table
                        .insert(namespace, PartitionLocation::new(owner, epoch));
                }
                ReconcileOp::RefreshTopicOptions { namespace, epoch } => {
                    self.refresh_topic_options(namespace, epoch);
                }
                ReconcileOp::ConfirmRemove { namespace } => {
                    // Tombstone bit set + shards_table row removed synchronously
                    // before this op was enqueued -- by the reconciler on a real
                    // delete or before it loads the copy again, by
                    // `fence_partition_for_rebuild` when a partition is retired
                    // for rebuild -- so no in-flight frame can reach
                    // the partition between `remove` and the drop here. On the
                    // delete path teardown already unlinked the on-disk hierarchy
                    // via `delete_partitions_from_disk`, so the partition drops
                    // inline: its compio file handles close through io_uring
                    // without blocking, and no fsync is wanted on data that is
                    // already gone. A copy that is loaded again needs none
                    // either, because the load syncs the log that it keeps.
                    self.forget_removed_partition(namespace);
                    self.retract_removed_partition(namespace);
                    let removed = partitions.remove(&namespace);
                    partitions.untombstone(&namespace);
                    self.note_partition_departed(namespace);
                    // A topic created then deleted before its `InsertOwned`
                    // pass never drains parked frames the normal way; reclaim
                    // them here so they cannot leak across many create-delete
                    // races (the partition is gone, so the frames are moot).
                    self.discard_parked_partition_frames(namespace);
                    self.metrics.record_partition_removed();
                    confirmed_remove = true;
                    if let Some(partition) = removed {
                        // Tail of the gap-drop count. The tick sweep drains it
                        // per pass, but `get_by_ns` stops answering the moment
                        // the reconciler tombstones the namespace, so whatever
                        // the last pass before the tombstone left would go to
                        // the floor with the partition value.
                        self.metrics
                            .record_partition_prepare_gap_drops(partition.take_prepare_gap_drops());
                        self.metrics.record_partition_applied_log_contradictions(
                            partition.consensus().take_applied_log_contradictions(),
                        );
                        // Roll whatever this partition still counts out of its
                        // parent topic and stream. Here and not in the
                        // reconciler's teardown: a handler suspended mid-append
                        // holds its own `Arc` past the tombstone, and an earlier
                        // settle leaves its increment in the parents with the
                        // partition already gone. This is the drop point, so
                        // nothing can add through that handle afterwards. The
                        // rollback clamps, so the usual case -- the metadata
                        // apply already zeroed these counters at commit -- takes
                        // nothing.
                        partition.stats.zero_out_all();
                    } else {
                        tracing::trace!(
                            target: "shard",
                            shard = self_shard_id,
                            namespace_raw = namespace.inner(),
                            "ConfirmRemove with no in-memory partition (retry after disk-delete failure)"
                        );
                    }
                }
                ReconcileOp::RemoveRouted { namespace } => {
                    let _: Option<PartitionLocation> = self.shards_table.remove(&namespace);
                    self.note_partition_departed(namespace);
                    self.discard_parked_partition_frames(namespace);
                }
            }
        }

        if confirmed_remove {
            // Re-wake the reconciler once per drain batch so a delete→recreate
            // of a namespace that landed in STM while the unlink was in-flight
            // materialises within one pump-iter, not one
            // `reconcile_periodic_interval`. The wake channel is capacity-1, so
            // a per-op wake would coalesce anyway; firing once avoids K
            // redundant handler borrows on a bulk DeleteStream.
            let _: bool = self.signal_reconcile_wake();
        }
    }

    fn mount_partition(
        &self,
        namespace: IggyNamespace,
        mut partition: IggyPartition<B, SB>,
        epoch: u64,
    ) where
        M: StreamsFrontend,
    {
        self.prepare_partition_mount(&mut partition);
        let recovering = partition.consensus().is_storage_recovering();
        let partitions = self.plane.partitions();
        if let Err(error) = partitions.try_insert(namespace, partition) {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                ns_raw = namespace.inner(),
                %error,
                "deferring partition mount until its repair floor fits"
            );
            partitions.await_load(namespace);
            return;
        }
        if recovering {
            self.metrics.record_recovering_partition_mount();
        }
        self.shards_table.insert(
            namespace,
            PartitionLocation::new(ShardId::new(self.id), epoch),
        );
        self.metrics.record_partition_materialised();
        let _: bool = self.redispatch_parked_frames(namespace, epoch);
    }

    fn refresh_topic_options(&self, namespace: IggyNamespace, epoch: u64)
    where
        M: StreamsFrontend,
    {
        // A second mode switch can commit while the first refresh is queued.
        let streams = self.plane.metadata().mux_stm.streams();
        let Some((tiered, geo, delete_watermark)) = streams.read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let topic = stream.topics.get(namespace.topic_id())?;
            let runtime = topic.resolved.runtime;
            let geo = (runtime.geo_topic && !runtime.geo_link_origin).then_some((
                runtime.places_batches,
                topic.resolved.geo_mode.unwrap_or_default(),
            ));
            let delete_watermark = topic
                .partitions
                .get(namespace.partition_id())
                .and_then(metadata::stm::stream::Partition::delete_watermark);
            Some((topic.resolved.tiered_storage, geo, delete_watermark))
        }) else {
            return;
        };
        if streams.created_revision_for_namespace(namespace) != Some(epoch) {
            return;
        }
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        if partition.created_revision() != epoch || partition.peer_log().is_some() {
            return;
        }
        if tiered && !partition.is_tiered() {
            let front = partition
                .log
                .segments()
                .first()
                .map(|segment| segment.start_offset);
            if let Some(untrimmed) = partitions::untrimmed_front(
                front,
                None,
                delete_watermark,
                partition.consensus().replica_count(),
            ) {
                partition.withhold_trim_point(untrimmed.trim_point());
            }
            partition.enable_tiering(partitions::object_prefix(namespace, epoch));
            if partition.withheld_trim_point().is_some() {
                self.report_retention_start(namespace, partition);
            }
        }
        if let Some((places_batches, geo_mode)) = geo
            && partition.places_batches() != places_batches
        {
            partition.set_places_batches(places_batches);
            tracing::info!(
                stream_id = namespace.stream_id(),
                topic_id = namespace.topic_id(),
                partition_id = namespace.partition_id(),
                ns_raw = namespace.inner(),
                %geo_mode,
                "geo topic partition writes its next sends in its new mode"
            );
            // The primary can accept whole batches immediately. Recovery
            // needs the manifest to reflect that before the next tick.
            self.request_publish_manifest(
                namespace,
                epoch,
                IggyTimestamp::from(self.bus.realtime_micros()),
            );
        }
    }
}
