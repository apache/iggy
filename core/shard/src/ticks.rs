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
    GapArm, IggyShard, LOCAL_WORK_WAIT_DIVISOR, LifecycleFrame,
    PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS, PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN,
    PARTITION_REPAIR_ARMS_PER_TICK_MAX, PARTITION_SLEEP_CHECKS_PER_TICK,
    PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX, PARTITION_VIEW_CHANGES_INFLIGHT_MAX,
    PARTITION_WALKS_PER_TICK_MAX, STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE, ShardFrame, coordinator,
    dispatch_partition_wire_actions_batched, drive_group_gap_debounce, gap_repair_peer,
    group_is_gap_stopped, group_is_walk_stalled, metrics, next_stalled_repair_peer,
    partition_gap_probe, partition_repair_retry_due, refresh_partition_dvc_suffix,
    rotate_sweep_to_cursor, spent_repair_ring_transfer_peer, split_local_actions,
    superblock_wedged,
};
use crate::prepare_repair::PreparesRequest;
use crate::{commit_batch, next_repair_peer};

use crate::shards_table::ShardsTable;
use crate::vsr_dispatch::{dispatch_partition_journal_actions, dispatch_vsr_actions};
use consensus::{
    Consensus, FatalReason, MetadataHandle, PartitionsHandle, PlaneKind, StateTransferStage,
    Status, VsrAction, VsrConsensus,
};

use crate::PARKED_VOTE_EXPIRY_TICKS;
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use iggy_common::{ConsumerKind, IggyTimestamp};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::PartitionPlacementView;
use partitions::state_transfer::PrefixSeed;
use partitions::{FatalCommit, IggyPartition, SentReport, TenureReading, WakeAt};
use server_common::Message;
use server_common::disk_io::ByteBudget;
use server_common::sharding::IggyNamespace;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::ops::ControlFlow;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Shard ticks so far: the clock of every [`WarnPace`](crate::WarnPace) and of the
    /// partition timers.
    pub(super) fn ticks(&self) -> u64 {
        self.plane.partitions().tick_clock().now()
    }

    pub(super) fn transfer_offer_expiry_ticks(&self) -> u32 {
        self.repair_retry_ticks
            .get()
            .max(1)
            .saturating_mul(STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE)
    }

    /// Tick partition consensuses. Loop partitions. No partitions-plane journal.
    /// Returns the commit fault that fenced a partition on this shard, if one
    /// has. The pump turns it into a server shutdown: a fenced partition is
    /// divergent from the cluster and can never advance again, so the tick
    /// stops driving it and the node stops rather than serving a prefix the
    /// cluster has moved past.
    pub async fn tick_partitions(
        &self,
        namespace_scratch: &mut Vec<IggyNamespace>,
    ) -> Option<FatalCommit>
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: crate::RestorableMetadataStm,
    {
        self.tick_release_activation_partitions().await;
        self.tick_migration_seal_partitions().await;
        self.plane.partitions().expire_primary_flows();
        let fatal = self.tick_partition_groups(namespace_scratch).await;
        // One batch per peer node for this shard tick, with the Commits of
        // both planes.
        self.flush_commit_outbox().await;
        self.flush_reply_outbox().await;
        // After the flushes: a failed send records itself on its partition.
        self.settle_ticked_partitions(namespace_scratch);
        namespace_scratch.clear();
        // After the sweep, so its count of running view changes holds those
        // that started since the last tick. It starts the coordinator grants
        // that wait first.
        self.tick_primary_handoff();
        fatal
    }

    /// Lets each partition that this tick visited sleep until its next
    /// timeout when it has nothing to do before, and keeps the others awake.
    /// The next ticks skip a sleeping partition, see
    /// [`IggyPartitions::due_namespaces`](partitions::IggyPartitions::due_namespaces).
    ///
    /// The last step of the tick, with no await: it reads every partition as
    /// the tick leaves it, so it also sees what a task outside the pump
    /// changed while the tick awaited.
    fn settle_ticked_partitions(&self, visited: &[IggyNamespace]) {
        let partitions = self.plane.partitions();
        let manifest_now = IggyTimestamp::from(self.bus.realtime_micros());
        for namespace in visited {
            let quiet_until = partitions
                .sent_report(namespace)
                .and_then(|(partition, sent)| {
                    if let Some(window) = partition.log.journal().inner.take_window_metrics() {
                        self.metrics.record_poll_window(&window);
                    }
                    self.pace_placing_primary(*namespace, partition);
                    self.note_fresh_proofs(*namespace, partition);
                    self.stage_manifest_pass(*namespace, partition, manifest_now);
                    self.partition_quiet_until(*namespace, partition, sent.get())
                });
            partitions.settle(namespace, quiet_until);
        }
        // The stop plans its checkpoints once, when it begins.
        if !self.shutting_down.get() {
            let _: usize = partitions.queue_reload_checkpoints();
        }
        if let Some(bytes_max) = partitions.wal_reload_bytes_max() {
            self.metrics.set_wal_reload_budget(bytes_max);
        }
        let levels = partitions.gauge_sums();
        if let Some(sender) = self.senders.get(usize::from(self.id)) {
            sender
                .placement()
                .record_partition_tick(self.ticks(), levels.failover_pending != 0);
        }
        partitions.set_recovering_partitions(levels.recovery_backlog);
        self.metrics
            .set_partitions_storage_recovering(levels.storage_recovering);
        self.metrics.set_partition_levels(&levels);
        self.metrics.record_poll_buffers(
            self.poll_completions
                .reply_budget()
                .map_or(0, ByteBudget::used),
        );
        if let Some(cache) = partitions.read_cache() {
            self.metrics.record_remote_reads(&cache.take_metrics());
        }
        self.check_sleeping_partitions();
    }

    /// The deadlines before which no shard tick has work for `partition`, `None`
    /// when the next tick can have some.
    fn partition_quiet_until(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        sent: SentReport,
    ) -> Option<WakeAt> {
        let partitions = self.plane.partitions();
        // The checkpoint deadline only moves later without an op, and an op
        // reaches the partition through an accessor that wakes it.
        let quiet_until = partition.quiet_until().map(|quiet_until| {
            partitions
                .checkpoint_delays()
                .and_then(|delays| partition.checkpoint_deadline(delays))
                .map_or(quiet_until, |deadline| quiet_until.min(deadline))
        })?;
        // The sweep reads the fault of a tombstoned partition, and a queued
        // report waits for its batch.
        if sent.queued || partitions.is_tombstoned(&namespace) {
            return None;
        }
        let consensus = partition.consensus();
        let micros = consensus
            .replication_deadline()
            .min(
                consensus
                    .member_lag_deadline(consensus::MEMBER_LAG_MAX)
                    .unwrap_or(u64::MAX),
            )
            .min(consensus.quorum_lease_deadline().unwrap_or(u64::MAX));
        let (view, status, _) = self.next_report(namespace, partition, sent);
        if view.is_some() || status.is_some() {
            return None;
        }
        // Only an acting primary reports counters, once per interval.
        let tick = if sent.primary {
            let interval =
                u64::try_from(PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS).unwrap_or(u64::MAX);
            let counters = sent.checked_at.saturating_add(interval);
            let confirmation = consensus.confirmed_node_deadline(sent.in_sync_nodes);
            quiet_until.min(confirmation.map_or(counters, |expiry| expiry.min(counters)))
        } else {
            quiet_until
        };
        Some(WakeAt { tick, micros })
    }

    /// Tests sleeping partitions for work that no wake-up announced. A debug
    /// build tests all of them on every tick and fails on the first one. A
    /// release build tests `PARTITION_SLEEP_CHECKS_PER_TICK` in slot order,
    /// wakes such a partition and counts it.
    fn check_sleeping_partitions(&self) {
        let partitions = self.plane.partitions();
        let slots = partitions.slot_count();
        let checks = if cfg!(debug_assertions) {
            slots
        } else {
            slots.min(PARTITION_SLEEP_CHECKS_PER_TICK)
        };
        let now = self.ticks();
        let mut slot = self.partition_sleep_check_cursor.get();
        for _ in 0..checks {
            slot = if slot + 1 < slots { slot + 1 } else { 0 };
            let Some(sleeper) = partitions.sleeper(slot, now) else {
                continue;
            };
            let quiet_until = self.partition_quiet_until(
                sleeper.namespace,
                sleeper.partition,
                sleeper.sent_report,
            );
            // A monotonic deadline may expire while the check reads the report.
            if self.bus.monotonic_micros() >= sleeper.wake_at.micros
                || (sleeper.gauge_share_current
                    && quiet_until.is_some_and(|deadline| {
                        deadline.tick >= sleeper.wake_at.tick
                            && deadline.micros >= sleeper.wake_at.micros
                    }))
            {
                continue;
            }
            debug_assert!(
                false,
                "partition {} sleeps until {:?} at tick {now} with work: quiet until \
                 {quiet_until:?}, gauge share current: {}",
                sleeper.namespace.inner(),
                sleeper.wake_at,
                sleeper.gauge_share_current,
            );
            self.metrics.record_partition_missed_wakeup();
            let mut pace = self.partition_missed_wakeup_warn.get();
            if pace.admit(now) {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = sleeper.namespace.inner(),
                    wake_at = ?sleeper.wake_at,
                    ?quiet_until,
                    "a sleeping partition had work that no wake-up announced; waking it"
                );
            }
            self.partition_missed_wakeup_warn.set(pace);
            partitions.settle(&sleeper.namespace, None);
        }
        self.partition_sleep_check_cursor.set(slot);
    }

    async fn tick_partition_groups(
        &self,
        namespace_scratch: &mut Vec<IggyNamespace>,
    ) -> Option<FatalCommit>
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        debug_assert!(
            namespace_scratch.is_empty(),
            "namespace_scratch must be empty on entry",
        );
        // The metadata tick of this shard tick already counted it.
        if !self.metadata_ticked.replace(false) {
            self.shard_ticks.set(self.shard_ticks.get().wrapping_add(1));
        }
        let partitions = self.plane.partitions();
        partitions.tick_clock().advance();
        let repair_retry_ticks = self.repair_retry_ticks.get();
        let local_work_ticks_max = self.transfer_offer_expiry_ticks() / LOCAL_WORK_WAIT_DIVISOR;
        self.partition_io.tick();
        for identity in self.partition_io.interrupted() {
            if let Some(partition) = partitions.get_io_owner(&identity.namespace) {
                partition.interrupt_io(identity);
            }
        }
        let gap_debounce_ticks = self.repair_gap_debounce_ticks.get();
        self.collect_due_partitions(namespace_scratch);
        self.metrics
            .record_partition_tick_visits(namespace_scratch.len());

        let view_writes_pending = self.persist_visited_partitions(namespace_scratch).await;
        let (view_changes_inflight, view_changes, votes) = self
            .drive_visited_persistence(namespace_scratch, repair_retry_ticks)
            .await;

        let mut sweep = GroupSweep {
            repair_retry_ticks,
            gap_debounce_ticks,
            local_work_ticks_max,
            view_changes_inflight,
            repair_arms: 0,
            votes,
            held_by_sweep: 0,
            held_by_inflight: 0,
            walks: 0,
            walk_cursor: None,
            fatal: None,
        };
        for &namespace in namespace_scratch.iter() {
            self.tick_partition_group(namespace, &mut sweep).await;
        }

        // The first group the walk cap turned away is where the next sweep
        // enters the group set; a sweep that turned nobody away resets to the
        // front, since a stale cursor would keep re-entering at a point no cap
        // chose.
        self.partition_walk_cursor.set(sweep.walk_cursor);
        // Count after every rotation, transfer abandonment and scheduled arm,
        // including paths that skip the rest of their partition's sweep.
        let mut repairs_live = 0usize;
        let mut view_moves = 0usize;
        // A stranded key stays until its own store or delete succeeds, so a
        // gauge that never falls is the operator's only signal.
        let mut stranded = [0usize; ConsumerKind::COUNT];
        for namespace in namespace_scratch.iter() {
            if let Some(partition) = partitions.get_by_ns(namespace) {
                repairs_live += usize::from(partition.repair().is_some());
                view_moves += usize::from(
                    partition.primary_transfer_pending()
                        || partition.consensus().view_change_in_flight(),
                );
                for kind in ConsumerKind::ALL {
                    stranded[kind.index()] += partition.stranded_consumer_offset_count(kind);
                }
            }
        }
        self.partition_repairs_inflight.set(repairs_live);
        self.note_swept_view_moves(view_moves);
        self.metrics.set_partition_view_changes(
            view_changes,
            sweep.held_by_sweep,
            sweep.held_by_inflight,
        );
        if sweep.held_by_sweep > 0 || sweep.held_by_inflight > 0 {
            tracing::debug!(
                target: "iggy.shard.failover",
                shard = self.id,
                tick = partitions.tick_clock().now(),
                held_by_sweep = sweep.held_by_sweep,
                held_by_inflight = sweep.held_by_inflight,
                view_changes_inflight,
                view_writes_pending,
                partition_io_wait_depth = self.partition_io.wait_depth(),
                "held partition heartbeat votes"
            );
        }
        for kind in ConsumerKind::ALL {
            self.metrics
                .set_consumer_offsets_stranded(kind, stranded[kind.index()]);
        }
        self.publish_partition_views(namespace_scratch);

        sweep.fatal
    }

    /// Snapshot before awaiting any group. Give the oldest transfer first
    /// chance at a slot, then resume where the last sweep ran out of walks.
    fn collect_due_partitions(&self, namespaces: &mut Vec<IggyNamespace>) {
        let partitions = self.plane.partitions();
        let _: usize = partitions.request_queued_checkpoints(PARTITION_WALKS_PER_TICK_MAX);
        let oldest = partitions.wake_transfer_waiters(crate::PARTITION_TRANSFERS_INFLIGHT_MAX);
        partitions.due_namespaces(self.ticks(), self.bus.monotonic_micros(), namespaces);
        namespaces.sort_unstable();
        let rest = if let Some(index) = oldest.and_then(|ns| namespaces.binary_search(&ns).ok()) {
            namespaces[..=index].rotate_right(1);
            &mut namespaces[1..]
        } else {
            &mut namespaces[..]
        };
        rotate_sweep_to_cursor(rest, self.partition_walk_cursor.get());
    }

    /// Queue each visited partition whose report to shard 0 changed, then send
    /// the retractions of removed partitions and the oldest queued reports, one
    /// batch per tick. A batch holds
    /// `PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN` reports, or more when the
    /// shard owns too many partitions for that pace to report them all within
    /// one interval. A full inbox keeps them queued.
    pub(super) fn publish_partition_views(&self, visited: &[IggyNamespace]) {
        let Some(sender) = self.senders.first() else {
            return;
        };
        let partitions = self.plane.partitions();
        // The sweep leaves many visits early and skips tombstoned partitions,
        // so one pass after it checks every visited partition.
        for namespace in visited {
            if let Some((partition, sent)) = partitions.sent_report(namespace) {
                self.queue_changed_report(*namespace, partition, sent);
            }
        }
        let batch = partitions
            .len()
            .div_ceil(
                usize::try_from(PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS).unwrap_or(usize::MAX),
            )
            .max(PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN);
        let mut queued = self.partition_reports_queued.borrow_mut();
        let mut retractions = self.partition_retractions.borrow_mut();
        let removed = retractions.len().min(batch);
        let taken = queued.len().min(batch - removed);
        let mut views = Vec::new();
        let mut statuses: Vec<_> = retractions.range(..removed).copied().collect();
        let mut rollback = Vec::with_capacity(taken);
        for namespace in queued.range(..taken) {
            // A removed partition left its retraction behind, and a namespace
            // created again queued itself, maybe twice: the first entry clears
            // the flag.
            let Some((partition, report)) = partitions
                .sent_report(namespace)
                .filter(|(_, report)| report.get().queued)
            else {
                continue;
            };
            let (view, status, next) = self.next_report(*namespace, partition, report.get());
            views.extend(view);
            statuses.extend(status);
            rollback.push((report, report.replace(next)));
        }
        if !(views.is_empty() && statuses.is_empty())
            && let Err(error) = sender.try_send(ShardFrame::lifecycle(
                LifecycleFrame::PartitionPlacementViews(views, statuses, self.bus.monotonic_now()),
            ))
        {
            self.metrics.record_frame_drop(
                metrics::frame_drop_variant::PARTITION_PLACEMENT_VIEWS,
                coordinator::classify_try_send_err(&error),
            );
            for (report, previous) in rollback {
                report.set(previous);
            }
            return;
        }
        drop(queued.drain(..taken));
        drop(retractions.drain(..removed));
    }

    /// Queue `namespace` once shard 0 holds other than what it would report
    /// now.
    fn queue_changed_report(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        sent: &Cell<SentReport>,
    ) {
        let report = sent.get();
        if report.queued {
            return;
        }
        let (view, status, _) = self.next_report(namespace, partition, report);
        if view.is_some() || status.is_some() {
            sent.set(SentReport {
                queued: true,
                ..report
            });
            self.partition_reports_queued
                .borrow_mut()
                .push_back(namespace);
        }
    }

    /// What `namespace` reports to shard 0 after `sent`, with what shard 0
    /// then holds:
    /// - its view, once it serves one it has not reported,
    /// - a fresh status every interval while it acts as primary and whenever
    ///   its view or in-sync nodes change,
    /// - a retraction, a status with no node in sync, once it stops acting as
    ///   primary.
    fn next_report(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        sent: SentReport,
    ) -> (
        Option<PartitionPlacementView>,
        Option<PartitionStatusEntry>,
        SentReport,
    ) {
        let now = self.ticks();
        let consensus = partition.consensus();
        let view = consensus.view();
        let configuration_epoch = consensus.configuration_epoch();
        let ceded = consensus.has_ceded_primaryship()
            && consensus.primary_index(view) == consensus.replica();
        // A learner serves no view of its own until it enters the target.
        let serving = !self.plane.partitions().is_tombstoned(&namespace)
            && partition.fatal().is_none()
            && !consensus.is_learner()
            && consensus.is_normal()
            && !consensus.is_transferring()
            && !ceded;
        let mut next = SentReport {
            queued: false,
            ..sent
        };
        let reported = sent.view == view && sent.configuration_epoch == configuration_epoch;
        let placement = (serving && !(sent.placed && reported)).then(|| {
            next.view = view;
            next.configuration_epoch = configuration_epoch;
            next.placed = true;
            PartitionPlacementView {
                namespace,
                created_revision: partition.created_revision(),
                configuration_epoch,
                view,
            }
        });
        // `Some` exactly for an acting primary: the checks above leave no
        // other kind of primary.
        let in_sync_nodes = serving
            .then(|| consensus.confirmed_in_sync_nodes(consensus::MEMBER_LAG_MAX))
            .flatten();
        let status = in_sync_nodes.map_or_else(
            // A retraction keeps the epoch and view it retracts, so a
            // successor's report of a newer one still wins over it.
            || {
                sent.primary.then(|| {
                    status_entry(namespace, partition, sent.configuration_epoch, sent.view, 0)
                })
            },
            |in_sync_nodes| {
                let moved = !sent.primary || !reported || sent.in_sync_nodes != in_sync_nodes;
                // Retention moves the counters with no commit, so all of them
                // count.
                let counters_due = u128::from(now.saturating_sub(sent.checked_at))
                    >= PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS;
                if !(moved || counters_due) {
                    return None;
                }
                let status = status_entry(
                    namespace,
                    partition,
                    configuration_epoch,
                    view,
                    in_sync_nodes,
                );
                next.checked_at = now;
                Some(status)
            },
        );
        if let Some(status) = &status {
            next.primary = in_sync_nodes.is_some();
            next.in_sync_nodes = status.in_sync_nodes;
        }
        (placement, status, next)
    }

    /// A removal drops the slot that records what shard 0 holds, so a
    /// partition that last reported as acting primary leaves its retraction
    /// to the next batch.
    pub(super) fn retract_removed_partition(&self, namespace: IggyNamespace) {
        let Some((partition, sent)) = self.plane.partitions().sent_report(&namespace) else {
            return;
        };
        let sent = sent.get();
        if sent.primary {
            self.partition_retractions
                .borrow_mut()
                .push_back(status_entry(
                    namespace,
                    partition,
                    sent.configuration_epoch,
                    sent.view,
                    0,
                ));
        }
    }
}

/// The phases and per-group steps of `tick_partition_groups`, in the order
/// the tick runs them.
impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    T: ShardsTable,
    MJ: JournalHandle,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    /// The first pass over the visited groups: extend an offset reservation
    /// that runs low, drive a superblock write, hold the peer timeouts of a
    /// group whose view is not durable yet, and queue a retry of the file
    /// jobs of an owner that asks for one. Returns the number of groups
    /// waiting for a local superblock write.
    async fn persist_visited_partitions(&self, visited: &[IggyNamespace]) -> usize {
        let partitions = self.plane.partitions();
        let mut view_writes_pending = 0;
        for namespace in visited {
            if let Some(partition) = partitions.get_by_ns(namespace) {
                if partition.needs_offset_reservation_extension() {
                    // A failure needs no handling here: the writer logs it and
                    // backs off.
                    let _: bool = partition.extend_offset_reservation().await;
                }
                // Drives the write only: `dispatch_partition_wire_actions_batched`
                // reads the verdict before it sends.
                let _: bool = partition.persist_superblock_if_needed().await;
                if partition.view_persist_pending() {
                    view_writes_pending += 1;
                    partition.consensus().hold_peer_timeouts();
                }
            }
            if let Some(partition) = partitions.get_io_owner(namespace)
                && partition.needs_io_retry()
            {
                self.partition_io.retry(*namespace, partition.incarnation());
            }
        }
        view_writes_pending
    }

    /// The persistence pass over the visited groups: expire the parked votes
    /// that are due, drive the persistence of each group and count its state,
    /// then report the counts and warn about restarts and retirements that
    /// wait for other nodes. Returns the view changes in flight and the
    /// groups in a view change, then the budget for due heartbeat votes.
    async fn drive_visited_persistence(
        &self,
        visited: &[IggyNamespace],
        repair_retry_ticks: u32,
    ) -> (usize, usize, HeartbeatBudget) {
        let tick = self.ticks();
        let mut warn_pace = self.recovery_wait_warn.get();
        let first_sweep = warn_pace.logged_at.is_none();
        let warning_due = warn_pace.admit(tick) && !first_sweep;
        self.recovery_wait_warn.set(warn_pace);
        if tick.is_multiple_of(PARKED_VOTE_EXPIRY_TICKS) {
            let freed: usize = self
                .parked_votes
                .borrow_mut()
                .extract_if(.., |_, vote| {
                    tick.saturating_sub(vote.parked_at) >= PARKED_VOTE_EXPIRY_TICKS
                })
                .map(|(_, vote)| vote.footprint())
                .sum();
            self.parked_vote_bytes
                .set(self.parked_vote_bytes.get() - freed);
        }
        let mut pass = PersistencePass {
            repair_retry_ticks,
            retired_nodes: self.bus.retired_nodes(),
            warning_due,
            // The replication gauges are scraped, not driven: once per report
            // interval is enough.
            replication_due: u128::from(self.ticks())
                .is_multiple_of(PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS),
            persistence_metrics: partitions::PersistenceMetrics::default(),
            untrusted_logs: 0,
            deadlocked_merges: 0,
            awaiting_groups: 0,
            awaited_nodes: BTreeSet::new(),
            view_changes_inflight: 0,
            view_changes: 0,
            heartbeat_votes: HeartbeatBacklog::default(),
            owing_retirement: 0,
        };
        for namespace in visited {
            self.drive_group_persistence(namespace, &mut pass).await;
        }
        let view_changes = (
            pass.view_changes_inflight,
            pass.view_changes,
            pass.heartbeat_votes.budget(),
        );
        self.report_persistence_pass(visited, pass).await;
        view_changes
    }

    /// Drive the persistence of the group `namespace` and count its state in
    /// `pass`.
    async fn drive_group_persistence(&self, namespace: &IggyNamespace, pass: &mut PersistencePass) {
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_mut_by_ns(namespace) else {
            return;
        };
        partition.expire_transfer_tails(
            self.ticks(),
            u64::from(pass.repair_retry_ticks.max(1))
                * u64::from(STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE),
        );
        partition.drive_persistence().await;
        // The stop plans its checkpoints once, when it begins.
        if !self.shutting_down.get()
            && let Some(delays) = partitions.checkpoint_delays()
            && let Some(trigger) = partition.take_due_checkpoint(self.ticks(), delays)
        {
            partitions.enqueue_checkpoint(*namespace, trigger);
        }
        let consensus = partition.consensus();
        consensus.note_retired_nodes(pass.retired_nodes);
        pass.untrusted_logs += usize::from(consensus.has_untrusted_log());
        pass.deadlocked_merges += usize::from(consensus.merge_deadlocked());
        if pass.warning_due {
            pass.record_awaited(consensus);
        }
        if partition.take_storage_recovery_exit() {
            let (stream_id, topic_id, partition_id) = (
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
            );
            let (replica, view) = (consensus.replica(), consensus.view());
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                stream_id,
                topic_id,
                partition_id,
                replica,
                view,
                "Partition {partition_id} of topic {topic_id} in stream {stream_id} left storage recovery in view {view}."
            );
        }
        pass.view_changes_inflight += usize::from(consensus.view_change_in_flight());
        pass.view_changes += usize::from(consensus.status() == Status::ViewChange);
        if !consensus.votes_to_leave_view()
            && consensus.heartbeat_timed_out()
            && !partition.history_writes_pending()
        {
            pass.heartbeat_votes.record(consensus);
        }
        pass.owing_retirement +=
            usize::from(pass.replication_due && partition.owes_session_retirement());
        if let Some(metrics) = partition.take_persistence_metrics() {
            pass.persistence_metrics.queued_bytes += metrics.queued_bytes;
            pass.persistence_metrics.in_flight_bytes += metrics.in_flight_bytes;
            pass.persistence_metrics.checkpoints_pending += metrics.checkpoints_pending;
            pass.persistence_metrics.completed_batches += metrics.completed_batches;
            pass.persistence_metrics.batched_prepares += metrics.batched_prepares;
            pass.persistence_metrics.group_commit_waits += metrics.group_commit_waits;
            pass.persistence_metrics.completed_checkpoints += metrics.completed_checkpoints;
            pass.persistence_metrics.failed_writes += metrics.failed_writes;
            pass.persistence_metrics.backpressure_refusals += metrics.backpressure_refusals;
        }
    }

    /// Drive the replication of the visited groups, report what the
    /// persistence pass counted, and warn about restarts and retirements
    /// that wait for other nodes.
    async fn report_persistence_pass(&self, visited: &[IggyNamespace], mut pass: PersistencePass) {
        let partitions = self.plane.partitions();
        if let Some(shed) = partitions.shed_repair_rings() {
            self.metrics.record_repair_ring_shed(&shed);
        }
        self.drive_replication(visited).await;
        self.metrics.record_persistence(&pass.persistence_metrics);
        self.metrics.set_checkpoint_queue(
            partitions.checkpoint_queue_len(),
            partitions.queued_checkpoints_in_flight(),
        );
        self.partition_io.record_metrics(&self.metrics);
        self.metrics
            .record_replica_reads(&self.bus.take_replica_read_stats());
        self.metrics
            .record_replica_link_stats(&self.bus.take_replica_link_stats());
        self.metrics
            .set_partitions_untrusted_log(pass.untrusted_logs);
        self.metrics
            .set_partitions_merge_deadlocked(pass.deadlocked_merges);
        if pass.warning_due
            && let Some(consensus) = &self.plane.metadata().consensus
        {
            pass.record_awaited(consensus);
            let retired_by = consensus.retired_by();
            if retired_by != 0 {
                let node = consensus.replica();
                let nodes: Vec<u8> = (0..consensus.replica_count())
                    .filter(|member| retired_by & (1 << member) != 0)
                    .collect();
                if consensus.storage_empty() {
                    tracing::warn!(
                        target: "shard",
                        shard = self.id,
                        "Node {node} waits for nodes {nodes:?} to lift its retirement as a lost \
                         voter."
                    );
                } else {
                    tracing::error!(
                        target: "shard",
                        shard = self.id,
                        "Nodes {nodes:?} retired node {node} as lost. Empty its data directory \
                         and restart it to rejoin."
                    );
                }
            }
        }
        let PersistencePass {
            awaiting_groups,
            awaited_nodes,
            replication_due,
            owing_retirement,
            ..
        } = pass;
        if awaiting_groups > 0 {
            let node = self.partition_consensus.self_replica_id;
            let nodes: Vec<u8> = awaited_nodes.into_iter().collect();
            tracing::warn!(
                target: "shard",
                shard = self.id,
                awaiting_groups,
                "Node {node} waits for nodes {nodes:?} to confirm its restart of \
                     {awaiting_groups} groups on this shard before they rejoin."
            );
        }
        if replication_due {
            // Counted once for the cluster, so a partition whose primary is down
            // or stepped down is not left to a node that no longer leads it.
            let replication = self.primary_rebalance.borrow().partition_replication();
            self.metrics.set_partition_replication(
                replication.under_replicated,
                replication.below_write_quorum,
            );
            self.metrics
                .set_partitions_owing_retirement(owing_retirement);
        }
    }

    /// One group's turn in the sweep of the tick. A step that ends the turn
    /// early moves the sweep on to the next group.
    async fn tick_partition_group(&self, namespace: IggyNamespace, sweep: &mut GroupSweep) {
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_by_ns(&namespace) else {
            if let Some(owner) = partitions.get_io_owner(&namespace) {
                owner.cancel_retired_transfer();
                if sweep.fatal.is_none() {
                    sweep.fatal = owner.fatal().cloned();
                }
            }
            return;
        };
        self.record_dropped_prepares(partition);
        // A fenced partition must not tick: its consensus would emit
        // view-scoped sends for a log the cluster has already passed.
        if let Some(fault) = partition.fatal() {
            if sweep.fatal.is_none() {
                sweep.fatal = Some(fault.clone());
            }
            return;
        }
        self.exit_on_wedged_superblock(namespace, partition);
        let consensus = partition.consensus();
        partition.catch_up.observe(
            self.bus.monotonic_now(),
            consensus.commit_min(),
            consensus.commit_max(),
            partition.repair().is_some(),
        );
        if partition.primary_tenure.observe(TenureReading {
            configuration_epoch: consensus.configuration_epoch(),
            view: consensus.view(),
            normal: consensus.is_normal(),
            leads: consensus.is_primary() && !consensus.has_ceded_primaryship(),
        }) {
            self.note_primary_lost(namespace, consensus.view());
        }
        self.tick_group_consensus(namespace, partition, sweep).await;
        // Learners get no prepares. Send each new commit, including the cut,
        // without waiting for the heartbeat or the next handover pass.
        if consensus.is_learner() {
            self.confirm_staged_history(partition).await;
        } else if !consensus.learners().is_empty() {
            commit_batch::queue_learner_commit(&self.commit_outbox, consensus);
        }
        let ControlFlow::Continue(stalled) = self.stalled_repair(namespace, sweep).await else {
            return;
        };
        if self
            .retry_stalled_repair(namespace, stalled)
            .await
            .is_break()
        {
            return;
        }
        let ControlFlow::Continue(walk_stalled) = self.drive_gap_detector(namespace, sweep).await
        else {
            return;
        };
        if walk_stalled && self.resume_stalled_walk(namespace, sweep).await.is_break() {
            return;
        }
        self.probe_view_fence(namespace).await;
        let ControlFlow::Continue(transfer) = self.tick_transfer_session(namespace, sweep) else {
            return;
        };
        if self
            .retry_stalled_transfer(namespace, transfer)
            .await
            .is_break()
        {
            return;
        }
        self.rearm_scheduled_transfer(namespace).await;
    }

    /// Record the prepares that the gap check dropped and the applied-log
    /// contradictions of the group. Ahead of the fence check and every early
    /// end of the group's turn: the count is the only record those prepares
    /// existed, and a partition that fences here never ticks again.
    fn record_dropped_prepares(&self, partition: &IggyPartition<B, SB>) {
        let gap_drops = partition.take_prepare_gap_drops();
        if gap_drops > 0 {
            self.metrics.record_partition_prepare_gap_drops(gap_drops);
        }
        let contradictions = partition.consensus().take_applied_log_contradictions();
        if contradictions > 0 {
            self.metrics
                .record_partition_applied_log_contradictions(contradictions);
        }
    }

    /// Same bound the metadata plane fail-stops on, applied per group, and it
    /// exits the NODE rather than fencing the group: a partition whose
    /// superblock keeps refusing withholds every view-scoped send, and on a
    /// solo group refuses every append too, so it serves nothing while the
    /// process still reports healthy.
    fn exit_on_wedged_superblock(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        let superblock_failures = partition.superblock_write_failures();
        if superblock_wedged(
            superblock_failures,
            self.superblock_wedged_fatal_failures.get(),
        ) {
            consensus::fatal(
                FatalReason::SuperblockWedged,
                &format!(
                    "partition superblock persist failed {superblock_failures} consecutive \
                     times for namespace {}, past the [cluster] \
                     superblock_wedged_fatal_timeout window; exiting so a supervisor handles \
                     the wedge instead of the replica limping fenced",
                    namespace.inner()
                ),
            );
        }
    }

    /// Tick the consensus of the group and dispatch what it emits, then finish
    /// a view change whose quorum decided ahead of the local log.
    async fn tick_group_consensus(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        sweep: &mut GroupSweep,
    ) {
        let consensus = partition.consensus();
        // Only while a view change is live. A `Normal` tick has no consumer:
        // `start_election` records no DoViewChange, and every path that does
        // either refreshes at its own call site (the SVC and DVC handlers,
        // still `Normal` at that point) or runs in `ViewChange`.
        //
        // Ungated, this rebuilt a 128-entry window every 10 ms per advancing
        // partition: a linear `header_by_op` scan per entry plus 32 KiB.
        if consensus.status() != Status::Normal {
            refresh_partition_dvc_suffix(partition);
        }
        partition.ensure_materialization_recovery();
        let grid_tick = consensus
            .heartbeat_schedule()
            .is_grid_tick(self.shard_ticks.get());
        let voted_before = consensus.votes_to_leave_view();
        let history_fenced = partition.history_writes_pending();
        let expired = consensus.expired_heartbeat_tick();
        let due = !voted_before && !history_fenced && expired.is_some();
        let priority = due && consensus.declined_early_vote();
        let inflight_full = sweep.view_changes_inflight >= PARTITION_VIEW_CHANGES_INFLIGHT_MAX;
        let vote_held = inflight_full || (due && !sweep.votes.admit(priority));
        let actions =
            consensus.tick_with_grid(PlaneKind::Partitions, history_fenced, grid_tick, vote_held);
        let voted = consensus.votes_to_leave_view();
        if !voted_before
            && voted
            && let Some(expired_tick) = expired
        {
            tracing::debug!(
                target: "iggy.shard.failover",
                shard = self.id,
                namespace_raw = namespace.inner(),
                replica = consensus.replica(),
                expired_tick,
                priority,
                admitted_tick = self.ticks(),
                partition_io_wait_depth = self.partition_io.wait_depth(),
                view_changes_inflight = sweep.view_changes_inflight,
                "admitted partition heartbeat vote"
            );
        }
        if vote_held && !history_fenced && consensus.heartbeat_timed_out() {
            if inflight_full {
                sweep.held_by_inflight += 1;
            } else {
                sweep.held_by_sweep += 1;
            }
        }
        partition.ensure_materialization_recovery();
        // The tick emits view-scoped sends (heartbeats, view-change
        // retransmits), so it persists first like every dispatch site;
        // it is also what retries a persist an earlier site withheld on.
        let (local_actions, wire_actions) = split_local_actions(actions);
        // Locals to the partition dispatcher only; see the view-change
        // sites for the rationale.
        dispatch_partition_journal_actions(consensus, partition, &local_actions).await;
        dispatch_partition_wire_actions_batched::<B, _, MJ, _>(
            consensus,
            partition,
            wire_actions,
            Some(&self.commit_outbox),
        )
        .await;

        // Finish a view change whose quorum decided ahead of the local log.
        self.advance_pending_partition_view(namespace).await;
    }

    /// Stall retry, first part: run the walks the group owes, drop a repair
    /// session that finished or was superseded, and find the window of a
    /// stalled session to request again, with whether to rotate its peer.
    /// `Break` ends the group's turn.
    ///
    /// Repair frames are fire-and-forget, so a lost frame (or a peer that
    /// went silent mid-stream) would leave the session armed forever with
    /// `commit_min` pinned below `commit_max`. Re-request the remaining window
    /// from the serving peer; the ingest path skips duplicates, so overlap is
    /// harmless.
    async fn stalled_repair(
        &self,
        namespace: IggyNamespace,
        sweep: &mut GroupSweep,
    ) -> ControlFlow<(), Option<(StalledRepairWindow, bool)>> {
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
            return ControlFlow::Break(());
        };
        partition.retry_consumer_offset_reservations();
        if partition.queued_requests_ready() {
            if sweep.walks < PARTITION_WALKS_PER_TICK_MAX {
                sweep.walks += 1;
                partition.resume_queued_requests().await;
            } else {
                let _: &mut IggyNamespace = sweep.walk_cursor.get_or_insert(namespace);
            }
        }
        if partition.needs_persistence_checkpoint() {
            if sweep.walks < PARTITION_WALKS_PER_TICK_MAX {
                sweep.walks += 1;
                if let Some(trigger) = partition.checkpoint_persistence(partitions.config()).await {
                    self.metrics.record_checkpoint_start(trigger);
                }
            } else {
                let _: &mut IggyNamespace = sweep.walk_cursor.get_or_insert(namespace);
            }
        }
        // Entries that filled the window after its last proof re-drive
        // nothing themselves once there is nothing left to fetch. A backup
        // in a view change must not truncate what its DVC reported.
        if consensus::repair_session_live(partition.consensus()) && partition.view_fence_provable()
        {
            if sweep.walks < PARTITION_WALKS_PER_TICK_MAX {
                sweep.walks += 1;
                partition.commit_journal(partitions.config()).await;
            } else {
                let _: &mut IggyNamespace = sweep.walk_cursor.get_or_insert(namespace);
            }
        }
        if let Some(fault) = partition.fatal() {
            if sweep.fatal.is_none() {
                sweep.fatal = Some(fault.clone());
            }
            return ControlFlow::Break(());
        }
        let consensus_view = partition.consensus().view();
        let commit_min = partition.consensus().commit_min();
        // A primary-elect's merged-log session legitimately runs outside
        // `Normal` (`request_partition_view_repair`). Same predicate as the
        // two ingest sites, so the arming side and the ingest side cannot
        // drift apart.
        let session_live = consensus::repair_session_live(partition.consensus());
        let repair_finished = partition.repair().is_some_and(|session| {
            if !session_live || consensus_view != session.view {
                return true;
            }
            // Floored at the LIVE commit point, like `complete_repair`:
            // committing past `commit_to_op` evicts exactly the suffix
            // headers this shape would look for, and ops at or below
            // `commit_min` are committed and applied, a monotone fact
            // the flush cannot erase.
            let fetch_complete = session.fetch_to_op <= session.commit_to_op
                || partition
                    .log
                    .journal()
                    .inner
                    .repaired_window_shape(
                        session.commit_to_op.max(commit_min),
                        session.fetch_to_op,
                    )
                    .complete;
            commit_min >= session.commit_to_op && fetch_complete
        });
        if repair_finished {
            partition.set_repair(None);
            partition.transfer_rearm = None;
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                commit_min,
                consensus_view,
                "partition journal repair completed or was superseded"
            );
            return ControlFlow::Break(());
        }
        if partition.repair().is_none() {
            return ControlFlow::Continue(None);
        }
        let flow_replays = partitions.primary_replays_missing_ops(namespace, partition);
        ControlFlow::Continue(due_repair_retry(
            partition,
            session_live,
            flow_replays,
            commit_min,
            sweep.repair_retry_ticks,
        ))
    }

    /// Stall retry, second part: convert a stalled session whose ring is spent
    /// to a state transfer, re-arm one whose retry budget ran out from another
    /// replica, or request the rest of its window again. `Break` ends the
    /// group's turn.
    async fn retry_stalled_repair(
        &self,
        namespace: IggyNamespace,
        stalled: Option<(StalledRepairWindow, bool)>,
    ) -> ControlFlow<()> {
        if let Some(((peer, nonce, from_op, to_op), rotate)) = stalled
            && from_op <= to_op
        {
            if rotate
                && let Some(primary) = self
                    .plane
                    .partitions()
                    .get_by_ns(&namespace)
                    .and_then(spent_repair_ring_transfer_peer)
            {
                self.convert_stalled_repair(namespace, primary, from_op, to_op)
                    .await;
                return ControlFlow::Break(());
            }
            if rotate {
                self.rotate_stalled_repair(namespace, peer, from_op, to_op)
                    .await;
                return ControlFlow::Break(());
            }
            let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
                return ControlFlow::Break(());
            };
            let to_op = partition.repair_request_to_op(from_op, to_op);
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                from_op,
                to_op,
                peer,
                "partition repair stalled; re-requesting remaining window"
            );
            self.send_request_prepares(
                partition.consensus(),
                PreparesRequest {
                    target: peer,
                    nonce,
                    from_op,
                    to_op,
                    namespace: namespace.inner(),
                    partition_incarnation: partition.created_revision(),
                    held_below_hole: partition.note_requested_ops(from_op, to_op),
                },
            )
            .await;
        }
        ControlFlow::Continue(())
    }

    /// Convert a repair session that stalled past the ring budget to a state
    /// transfer from `primary`.
    async fn convert_stalled_repair(
        &self,
        namespace: IggyNamespace,
        primary: u8,
        from_op: u64,
        to_op: u64,
    ) {
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        tracing::warn!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            peer = primary,
            from_op,
            to_op,
            rotations = partition.repair_rotations(),
            "partition repair stalled past the ring budget; converting to state transfer"
        );
        self.arm_partition_transfer(partition, primary).await;
    }

    /// Drop a repair session that stalled past its retry budget and re-arm it
    /// from another replica than `peer`.
    async fn rotate_stalled_repair(
        &self,
        namespace: IggyNamespace,
        peer: u8,
        from_op: u64,
        to_op: u64,
    ) {
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        let group_consensus = partition.consensus();
        let next_peer = if group_consensus.is_learner() {
            next_repair_peer(
                group_consensus.replica(),
                peer,
                group_consensus.replica_count(),
            )
        } else {
            next_stalled_repair_peer(group_consensus, peer)
        };
        tracing::warn!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            peer,
            next_peer,
            from_op,
            to_op,
            "partition repair stalled past its retry budget; re-arming from \
             another replica"
        );
        partition.set_repair(None);
        // A parked view change re-arms from the merged log's senders,
        // not around the cluster ring:
        // `maybe_request_partition_repair` refuses outside `Normal`,
        // and a replica that never named the op answers `RangeEvicted`
        // for a range it never held.
        if partition.consensus().is_primary_elect() {
            self.request_partition_view_repair(partition, from_op, to_op, Some(peer))
                .await;
            return;
        }
        if next_peer == peer {
            // The ring had nobody else to offer (a solo group, or a
            // two-replica group whose only peer is the one that
            // went quiet). Dropping the session is still the right
            // move: it unfences the detector, which re-arms after
            // its debounce and logs the state each interval.
            return;
        }
        // The last recount or arming site counted this session.
        // Keep its slot until the ring is spent; rings that cannot
        // convert must then leave capacity for waiting groups.
        let consensus = partition.consensus();
        let other_replicas =
            u32::from(consensus.replica_count()) - u32::from(!consensus.is_learner());
        if partition.repair_rotations().saturating_add(1) < other_replicas {
            self.partition_repairs_inflight
                .set(self.partition_repairs_inflight.get().saturating_sub(1));
        }
        if self
            .maybe_request_partition_repair(partition, next_peer)
            .await
        {
            partition.note_repair_rotation();
        }
    }

    /// Level-triggered gap detector. Every other partition arming site is
    /// edge-triggered and the edges are starvable: the commit-heartbeat
    /// backstop needs `CommitOutcome::Advanced`, and a follower has already
    /// advanced `commit_max` from each prepare header in `replicate_preflight`
    /// before the gap check dropped the prepare, so under produce load the
    /// heartbeat lands as `Accepted` and the gap wedges until an unrelated
    /// view change. Those edges stay the fast path; this is the ~1s floor
    /// under them. Returns whether the commit walk of the group is stalled
    /// over resident committed ops. `Break` ends the group's turn.
    async fn drive_gap_detector(
        &self,
        namespace: IggyNamespace,
        sweep: &mut GroupSweep,
    ) -> ControlFlow<(), bool> {
        let partitions = self.plane.partitions();
        // Runs entirely on the shared borrow: the in-flight scan below reads
        // every partition on the shard, so it must not run under a `&mut`,
        // and `gap_ticks` is a `Cell` for exactly that reason.
        let (walk_stalled, arm_peer) = {
            let Some(partition) = partitions.get_by_ns(&namespace) else {
                return ControlFlow::Break(());
            };
            let probe = partition_gap_probe(partition);
            // A fenced walk takes only the recovered committed prefix; the
            // proof, re-driven by repair and the anchor, releases the rest.
            let walk_stalled = !partition.has_pending_commit()
                && group_is_walk_stalled(&probe)
                && (!partition.view_fenced() || partition.recovered_prefix_pending());
            // The RATE cap only. The concurrency cap lives in the arm fn,
            // which is the funnel every arming site goes through; resolved
            // before the debounce either way, so a refusal keeps the group
            // due rather than spending its arm.
            let may_arm = group_is_gap_stopped(&probe)
                && sweep.repair_arms < PARTITION_REPAIR_ARMS_PER_TICK_MAX;
            let mut gap_ticks = partition.gap_ticks.get();
            if group_is_gap_stopped(&probe) {
                let head = partition.log.journal().inner.last_op();
                let in_order = delivers_in_order(
                    partition.gap_journal_head.replace(head),
                    head,
                    probe.commit_min,
                );
                if in_order || partitions.primary_replays_missing_ops(namespace, partition) {
                    gap_ticks = 0;
                }
            }
            let verdict =
                drive_group_gap_debounce(&probe, &mut gap_ticks, sweep.gap_debounce_ticks, may_arm);
            partition.gap_ticks.set(gap_ticks);
            let arm_peer = match verdict {
                GapArm::NotDue | GapArm::Deferred => None,
                GapArm::Arm => {
                    let consensus = partition.consensus();
                    let peer = gap_repair_peer(
                        consensus.replica(),
                        consensus.replica_count(),
                        consensus.primary_hint(),
                    );
                    if peer.is_none() {
                        // Restart the debounce so this repeats at its
                        // interval rather than every tick.
                        partition.gap_ticks.set(0);
                        tracing::warn!(
                            target: "shard",
                            shard = self.id,
                            namespace_raw = namespace.inner(),
                            commit_min = probe.commit_min,
                            commit_max = probe.commit_max,
                            "partition is gap-stopped below its own commit frontier with no \
                             peer to repair from"
                        );
                    }
                    peer
                }
            };
            (walk_stalled, arm_peer)
        };
        if let Some(peer) = arm_peer {
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                return ControlFlow::Break(());
            };
            // Logged by `maybe_request_partition_repair` at info, with the
            // same fields plus the window it settled on. A refusal there
            // (the concurrency cap, or a guard the probe cannot see) spends
            // no rate budget and leaves the debounce satisfied, so the group
            // is due again next pass.
            if self.maybe_request_partition_repair(partition, peer).await {
                sweep.repair_arms += 1;
            }
        }
        ControlFlow::Continue(walk_stalled)
    }

    /// Resume the commit walk of a group that is walk-stalled, within the
    /// walk budget. `Break` ends the group's turn.
    ///
    /// Capped like the repair arm, and for the same reason: a node-wide
    /// rejoin leaves every group on the shard walk-stalled in the same tick,
    /// and each walk reaches a segment flush. Undebounced, though -- the
    /// predicate guarantees the walk finds at least the next op, so it
    /// cannot spin: `group_is_walk_stalled` reads residency off
    /// `op_to_storage_offset` while the walk reads `headers`, and those two
    /// are written and cleared together (see `Journal::holds_op`), so a group
    /// the predicate admits has an op for the walk to take.
    async fn resume_stalled_walk(
        &self,
        namespace: IggyNamespace,
        sweep: &mut GroupSweep,
    ) -> ControlFlow<()> {
        if sweep.walks >= PARTITION_WALKS_PER_TICK_MAX {
            // Deferred, not dropped: this group becomes the next
            // sweep's starting point, so a shard with more owed walks
            // than budget drains them round-robin. Without the cursor
            // the leading groups would take the whole budget every
            // pass and the tail would keep its committed ops resident
            // indefinitely.
            let _: &mut IggyNamespace = sweep.walk_cursor.get_or_insert(namespace);
        } else {
            let partitions = self.plane.partitions();
            let config = partitions.config();
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                return ControlFlow::Break(());
            };
            let consensus = partition.consensus();
            // Debug, not info: an in-flight repair journals bodies
            // without walking them, so this is the steady state for the
            // whole duration of a rejoin and would be one line per group
            // per tick.
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                commit_min = consensus.commit_min(),
                commit_max = consensus.commit_max(),
                "partition commit walk parked over resident committed ops; resuming"
            );
            partition.commit_journal(config).await;
            sweep.walks += 1;
            // Re-read, because the aggregate above was sampled BEFORE
            // this walk: a local commit failure fences the partition
            // here, and reporting the stale verdict would let the pump
            // keep serving a divergent replica until the next tick
            // noticed.
            if let Some(fault) = partition.fatal() {
                if sweep.fatal.is_none() {
                    sweep.fatal = Some(fault.clone());
                }
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    /// A fence with no anchor stays shut until the view's primary names the
    /// header above it; ask again rather than wait for the next prepare.
    async fn probe_view_fence(&self, namespace: IggyNamespace) {
        if let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace)
            && !partition
                .consensus()
                .is_primary_for_view(partition.consensus().view())
            // The answer would re-adopt the view and drop the live repair session.
            && !partition.consensus().view_log_unproven()
            && partition.view_fence_probe_due(self.repair_retry_ticks.get())
        {
            // A probe promises nothing about this replica's view, so it skips the
            // superblock gate, which cannot certify while the fence holds the
            // WAL back.
            let consensus = partition.consensus();
            let probe = [VsrAction::SendRequestStartView {
                view: consensus.view(),
                group: consensus.group(),
            }];
            dispatch_vsr_actions::<B, _, MJ>(consensus, None, &probe).await;
        }
    }

    /// Transfer stall retry, first part: age the state transfer session of
    /// the group and see what its local work did. `Break` ends the group's
    /// turn.
    ///
    /// Descriptor and chunk frames are fire-and-forget, so a lost one must
    /// not wedge the session (and the rejoin behind it) forever.
    /// Budget-bounded: a peer that died mid-transfer is abandoned back to
    /// journal repair, which re-targets the current primary.
    fn tick_transfer_session(
        &self,
        namespace: IggyNamespace,
        sweep: &GroupSweep,
    ) -> ControlFlow<(), TransferTick> {
        let mut prefix_read_expired = false;
        let mut reuse_scan_expired = false;
        let mut local_work_landed = false;
        let mut local_work_keepalive = None;
        let transfer_stalled = {
            let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
                return ControlFlow::Break(());
            };
            // A complete pull installs once the local history writes land,
            // and one superblock write may take far longer than the retries.
            let install_waits = partition.history_is_busy();
            partition.transfer_mut().and_then(|session| {
                session.idle_ticks += 1;
                let local_work = session.scan.is_some()
                    || session.spill.is_some()
                    || matches!(session.seed, Some(PrefixSeed::Reading { .. }));
                // A manifest holds up to 65,536 artifacts, so a pull checks
                // whether it holds them all only when its stall clock is due
                // and no local work holds it anyway.
                let clock_due = session.idle_ticks >= sweep.repair_retry_ticks;
                let install_waits =
                    install_waits && !local_work && clock_due && session.holds_every_artifact();
                // A nonce-preserving retry renews the same pinned offer
                // while this node validates or syncs its local files. A
                // complete pull needs no offer, and a donor whose offer
                // expired would take a slot to build another. Its probe
                // replies keep the repair tail that the donor holds for it.
                if session.target_accepted
                    && local_work
                    && session
                        .idle_ticks
                        .is_multiple_of(sweep.repair_retry_ticks.max(1))
                {
                    local_work_keepalive = Some((session.peer, session.nonce));
                }
                // Local work, not the peer, holds the pull, so a slow disk
                // burns no retry of the peer. Work that outlives its bound
                // is asked to stop, and the pull goes on once it lands. A
                // stopped prefix read thus frees its artifact buffer before
                // the pull fetches the whole artifact into a new one, and a
                // stopped reuse scan leaves the rest to the pull. Work that
                // landed resumes the pull here when no I/O turn did.
                if let Some(scan) = &session.scan {
                    if scan.landed() {
                        local_work_landed = true;
                    } else if session.idle_ticks >= sweep.local_work_ticks_max && scan.stop() {
                        reuse_scan_expired = true;
                    }
                    return None;
                }
                if let Some(spill) = &session.spill {
                    local_work_landed = spill.work.landed();
                    return None;
                }
                if let Some(PrefixSeed::Reading { read, .. }) = &session.seed {
                    if read.landed() {
                        local_work_landed = true;
                    } else if session.idle_ticks >= sweep.local_work_ticks_max && read.stop() {
                        prefix_read_expired = true;
                    }
                    return None;
                }
                if install_waits {
                    // The clock starts again, so the wait burns no retry of
                    // the peer and the next check is a full interval away.
                    session.idle_ticks = 0;
                    return None;
                }
                if session.idle_ticks < sweep.repair_retry_ticks {
                    return None;
                }
                session.idle_ticks = 0;
                Some((session.peer, session.nonce, session.target_accepted))
            })
        };
        ControlFlow::Continue(TransferTick {
            prefix_read_expired,
            reuse_scan_expired,
            local_work_landed,
            local_work_keepalive,
            transfer_stalled,
        })
    }

    /// Transfer stall retry, second part: log the local work that outlived
    /// its bound, renew the offer while local work holds the pull, resume a
    /// pull whose local work landed, and retry or abandon a stalled session.
    /// `Break` ends the group's turn.
    async fn retry_stalled_transfer(
        &self,
        namespace: IggyNamespace,
        transfer: TransferTick,
    ) -> ControlFlow<()> {
        let partitions = self.plane.partitions();
        let TransferTick {
            prefix_read_expired,
            reuse_scan_expired,
            local_work_landed,
            local_work_keepalive,
            transfer_stalled,
        } = transfer;
        if reuse_scan_expired {
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                "the reuse scan outlived its bound, so the pull fetches the segments \
                 that it did not reuse"
            );
        }
        if prefix_read_expired {
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                "the local segment prefix read outlived its bound, so it is asked to \
                 stop before the pull goes on"
            );
        }
        if let Some((peer, nonce)) = local_work_keepalive
            && let Some(partition) = partitions.get_by_ns(&namespace)
        {
            self.send_request_state_transfer(partition.consensus(), peer, nonce)
                .await;
        }
        if local_work_landed {
            self.on_partition_transfer_progress(namespace.inner()).await;
        }
        if let Some((peer, nonce, target_accepted)) = transfer_stalled {
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                return ControlFlow::Break(());
            };
            if partition.burn_transfer_attempt() {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace.inner(),
                    peer,
                    "partition state transfer stalled past its retry budget; abandoning with a backed-off re-arm"
                );
                // Staging files are KEPT: a later attempt adopts every
                // segment whose manifest entry still matches. The shared
                // path charges the failure, rotates the peer and schedules
                // the re-arm.
                self.abandon_or_rearm_partition_transfer(partition, peer)
                    .await;
            } else if target_accepted {
                self.request_pending_partition_chunk(namespace.inner())
                    .await;
            } else {
                self.send_request_state_transfer(partition.consensus(), peer, nonce)
                    .await;
            }
        }
        ControlFlow::Continue(())
    }

    /// Scheduled transfer re-arm: wait for the deadline and fire once nothing
    /// else recovered the partition in the meantime (a live session or an
    /// install owns the slot, so the pending entry is then dropped as
    /// superseded). A journal that holds every op through `commit_max` is
    /// recovered as well, by the live stream or by repair, and the commit
    /// walk owns the rest. That re-arm stands down at once, not at the end of
    /// its backoff: while it waits, every repair route stays closed, so a gap
    /// that opens meanwhile heals only through a transfer.
    async fn rearm_scheduled_transfer(&self, namespace: IggyNamespace) {
        if self.shutting_down.get() {
            return;
        }
        let partitions = self.plane.partitions();
        let (rearm_peer, journal_recovered, probe_vote) = {
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                return;
            };
            let journal_recovered = partition.transfer_rearm.is_some()
                && !(partition.requires_state_transfer() || partition.needs_append_restage())
                && partition.holds_known_commits();
            // Only a settled primary serves, and the session would drop the
            // repaired prepares that the view needs. The view starting stands
            // the re-arm down, and a view lost lets it run as a backup.
            let electing =
                partition.consensus().is_primary_elect() && !partition.requires_state_transfer();
            // An empty vote leaves the view of this replica below the vote,
            // and a late StartView can start a view below it. The primary
            // of that view could serve only an offer that this replica
            // refuses, at the cost of a build on the donor, so the re-arm
            // waits until this replica adopts a view at or above the vote.
            let fenced = partition.offer_predates_acked_view(partition.consensus().view());
            // The group can stay below the vote for good, when no quorum
            // joined the view change this replica voted in, and the commits
            // of its primary keep this replica from voting to leave. A probe
            // that names the vote makes that primary lead the group up to
            // it, once per retry interval while the re-arm waits.
            let now = self.ticks();
            let probe_vote = fenced
                && !journal_recovered
                && partition.consensus().status() == Status::Normal
                && partition.transfer_rearm.as_mut().is_some_and(|pending| {
                    let due = pending.retry_at <= now;
                    if due {
                        pending.retry_at = now + u64::from(self.repair_retry_ticks.get().max(1));
                    }
                    due
                });
            let rearm_peer = match partition.transfer_rearm {
                Some(pending)
                    if (pending.retry_at > self.ticks() || electing || fenced)
                        && !journal_recovered =>
                {
                    None
                }
                Some(_)
                    if !journal_recovered
                        && partitions
                            .transfer_slots_full(crate::PARTITION_TRANSFERS_INFLIGHT_MAX) =>
                {
                    self.note_transfer_slot_deferral(partition);
                    None
                }
                Some(pending) => {
                    let retry = partition.transfer().is_none() && !journal_recovered;
                    if !retry {
                        partition.transfer_rearm = None;
                    }
                    retry.then_some(pending.peer)
                }
                None => None,
            };
            (rearm_peer, journal_recovered, probe_vote)
        };
        if probe_vote && let Some(partition) = partitions.get_mut_by_ns(&namespace) {
            let consensus = partition.consensus();
            let probe = [VsrAction::SendRequestStartView {
                view: consensus.probe_view(),
                group: consensus.group(),
            }];
            dispatch_vsr_actions::<B, _, MJ>(consensus, None, &probe).await;
        }
        if journal_recovered {
            self.prove_view_log_after_transfer(namespace).await;
            return;
        }
        if let Some(peer) = rearm_peer {
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                return;
            };
            let consensus = partition.consensus();
            match consensus.state_transfer_stage() {
                StateTransferStage::Idle => {}
                StateTransferStage::AwaitingTarget
                    if consensus.is_learner() || partition.requires_state_transfer() => {}
                StateTransferStage::AwaitingTarget
                | StateTransferStage::Fetching
                | StateTransferStage::Installing => {
                    partition.transfer_rearm = None;
                    return;
                }
            }
            self.arm_partition_transfer(partition, peer).await;
        }
    }

    /// Prove the view log of a partition whose transfer ended without an
    /// install and whose journal then caught up from the live stream.
    ///
    /// A view adopted while the transfer ran skipped the proof, as the install
    /// would have replaced the log. Nothing else runs it once the re-arm is
    /// gone: the commit walk and the acknowledgements wait for the proof, and
    /// the commit point that would trigger it cannot move without them when
    /// this replica completes the quorum.
    async fn prove_view_log_after_transfer(&self, namespace: IggyNamespace) {
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        let consensus = partition.consensus();
        if !consensus.view_log_unproven() {
            return;
        }
        let primary = consensus.primary_index(consensus.view());
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            peer = primary,
            "partition caught up after its transfer ended without an install; proving the view log"
        );
        let _: bool = self
            .maybe_request_partition_repair(partition, primary)
            .await;
    }
}

/// The window of a repair session that stalled, if its retry is due, with
/// whether its peer rotates: the part of the stall retry that reads and
/// updates the session. A session counts no stall while `flow_replays`, the
/// replication flow of the primary still bringing what it lacks.
fn due_repair_retry<B, SB>(
    partition: &mut IggyPartition<B, SB>,
    session_live: bool,
    flow_replays: bool,
    commit_min: u64,
    repair_retry_ticks: u32,
) -> Option<(StalledRepairWindow, bool)>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let proof_op = partition.consensus().view_log_repair_op();
    let fetch_ready = partition.repair_fetch_ready();
    let retry_ticks = repair_retry_ticks_after_silence(partition, repair_retry_ticks);
    partition.age_repair_request();
    let mut silent_retry = false;
    let retry_due = partition.repair_mut().is_some_and(|session| {
        if !session_live || !fetch_ready || flow_replays {
            return false;
        }
        session.idle_ticks += 1;
        if !partition_repair_retry_due(session.requested_from, session.idle_ticks, retry_ticks) {
            return false;
        }
        silent_retry = session.requested_from.is_some();
        session.idle_ticks = 0;
        true
    });
    if silent_retry {
        partition.note_silent_repair_retry();
    }
    // A pending proof names the hole to fetch. Otherwise the held run,
    // not `commit_min`, marks progress: a fenced commit point cannot
    // move until the whole window is held.
    let pull_from = retry_due.then(|| partition.repair_pull_from()).flatten();
    let due = partition
        .repair_mut()
        .filter(|_| retry_due)
        .and_then(|session| {
            let floor_pending = session.floor.is_some_and(|floor| floor > commit_min);
            let from_op = match proof_op {
                Some(op) => op,
                // A fully resident window puts a floor-held pull past
                // `fetch_to_op`, yet only a `RepairDone` concludes that
                // session, completing or refusing it. Asking again for
                // the last op draws one, and keeps the stall budget able
                // to rotate off a dead peer.
                None if floor_pending => pull_from?.min(session.fetch_to_op),
                None => pull_from?,
            };
            session.from_op = from_op;
            session.requested_from = Some(from_op);
            if proof_op.is_none() && from_op > session.fetch_to_op {
                return None;
            }
            Some((session.peer, session.nonce, from_op, session.fetch_to_op))
        });
    // A session pins its peer and fences every arming site while it
    // stands, so a peer that cannot answer wedges the group harder
    // than having no session at all -- and the gap-stopped-primary
    // rotation above can pick a peer that is simply down. Past the
    // budget the session is dropped and re-armed one step around
    // the ring with a fresh budget, until the ring is spent
    // (`spent_repair_ring_transfer_peer`); an ordinary lost frame
    // is re-requested long before that.
    //
    // A resident next op leaves progress to the walk backstop
    // later in the group's turn, or to the I/O lane while a commit is pending. The
    // re-request then starts at an op this journal holds, so a
    // correct peer can have nothing new to send, and a charge
    // would rotate a served session away while this replica's own
    // walk stalls.
    due.map(|stalled| {
        partition.note_repair_request();
        let walk_owns_progress = group_is_walk_stalled(&partition_gap_probe(partition));
        (
            stalled,
            !walk_owns_progress && partition.burn_repair_attempt(),
        )
    })
}

/// The stall retry interval of the open repair session of `partition`,
/// doubled for each retry in a row that brought nothing from a peer that
/// served before and is still connected, and at least the answer wait of
/// [`IggyPartition::repair_answer_wait_ticks`] while that peer is up.
fn repair_retry_ticks_after_silence<B, SB>(
    partition: &IggyPartition<B, SB>,
    retry_ticks: u32,
) -> u32
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let peer_up = partition.repair().is_some_and(|session| {
        consensus
            .message_bus()
            .replica_is_up(consensus.member_node(session.peer))
    });
    backed_off_retry_ticks(
        retry_ticks,
        partition.repair_retry_backoff_shift(),
        partition.repair_answer_wait_ticks(retry_ticks),
        peer_up,
    )
}

/// `retry_ticks` doubled `shift` times, and at least `answer_wait`, while
/// frames reach the peer. A peer that is down keeps the base interval, so its
/// session rotates away as fast as before.
const fn backed_off_retry_ticks(
    retry_ticks: u32,
    shift: u32,
    answer_wait: u32,
    peer_up: bool,
) -> u32 {
    if !peer_up {
        return retry_ticks;
    }
    let backed_off = match 1_u32.checked_shl(shift) {
        Some(factor) => retry_ticks.saturating_mul(factor),
        None => u32::MAX,
    };
    if backed_off > answer_wait {
        backed_off
    } else {
        answer_wait
    }
}

/// The peer, nonce and op window of a stalled repair session to request
/// again.
type StalledRepairWindow = (u8, u128, u64, u64);

/// The budgets and results that the steps of one sweep over the partition
/// groups share.
struct GroupSweep {
    /// `repair_retry_ticks` as the tick read it at its start.
    repair_retry_ticks: u32,
    /// `repair_gap_debounce_ticks` as the tick read it at its start.
    gap_debounce_ticks: u32,
    /// The ticks a state transfer session waits for its local work before it
    /// asks the work to stop.
    local_work_ticks_max: u32,
    /// The view changes in flight that the persistence pass counted, against
    /// `PARTITION_VIEW_CHANGES_INFLIGHT_MAX`.
    view_changes_inflight: usize,
    /// Repair sessions this sweep has opened, against
    /// `PARTITION_REPAIR_ARMS_PER_TICK_MAX`.
    repair_arms: usize,
    votes: HeartbeatBudget,
    held_by_sweep: usize,
    held_by_inflight: usize,
    /// Commit walks this sweep has run, against
    /// `PARTITION_WALKS_PER_TICK_MAX`.
    walks: usize,
    /// First group the WALK budget turned away, which becomes the next
    /// sweep's starting point. Recorded per SWEEP, not per group: the cursor
    /// only has to name where the budget ran out, and every group after it
    /// is reached on the next pass by the rotation at the start of the sweep.
    ///
    /// The walk cap alone, because only its eligible set regenerates: a
    /// walked group is walk-stalled again on the next produce, so a fixed
    /// start would re-spend the budget on the same prefix forever. An ARMED
    /// group leaves the gap-stopped set for the life of its session, so the
    /// arm cap drains its own queue in namespace order with no cursor, and
    /// letting an arm deferral move this one would pull the walk's resume
    /// point backwards and break the `ceil(groups / cap)` bound.
    ///
    /// It always advances: the walk budget is fresh at the group the sweep
    /// starts on, so the first group can never be the deferred one, and a
    /// cursor that stood still would re-skip the same tail forever.
    walk_cursor: Option<IggyNamespace>,
    /// The first commit fault that fenced a partition on this shard.
    fatal: Option<FatalCommit>,
}

/// What the transfer stall retry found in the state transfer session of a
/// group, for the second part of the retry to act on.
struct TransferTick {
    /// The local segment prefix read outlived its bound and was asked to stop.
    prefix_read_expired: bool,
    /// The reuse scan outlived its bound and was asked to stop.
    reuse_scan_expired: bool,
    /// Local work landed, so the pull can go on.
    local_work_landed: bool,
    /// The peer and nonce of an accepted offer to renew while local work
    /// holds the pull.
    local_work_keepalive: Option<(u8, u128)>,
    /// The peer, nonce and accepted-target flag of a session that stalled
    /// past its retry interval.
    transfer_stalled: Option<(u8, u128, bool)>,
}

/// Spread the local vote budget over a common backlog without reordering
/// commit walks. The first ordinary group supplies the member order. With three
/// replicas, the two backups start at opposite ends. Every sweep recomputes
/// the offset, so a backup can drain the entire backlog on its own.
#[derive(Default)]
struct HeartbeatBacklog {
    ordinary: usize,
    priority: usize,
    rank: usize,
    backups: usize,
}

impl HeartbeatBacklog {
    fn record<B: MessageBus>(&mut self, consensus: &VsrConsensus<B>) {
        if consensus.declined_early_vote() {
            self.priority += 1;
            return;
        }
        if self.ordinary == 0 {
            let members = usize::from(consensus.replica_count());
            let replica = usize::from(consensus.replica());
            let primary = usize::from(consensus.primary_index(consensus.view()));
            self.backups = members - 1;
            self.rank = (replica + members - primary - 1) % members;
        }
        self.ordinary += 1;
    }

    fn budget(&self) -> HeartbeatBudget {
        // Even a continual stream of early votes must leave ordinary timeouts a turn.
        let priority = self
            .priority
            .min(PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX - usize::from(self.ordinary > 0));
        let ordinary = PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX - priority;
        let skip = if self.backups < 2 || self.rank >= self.backups {
            0
        } else {
            self.ordinary.saturating_sub(ordinary) * self.rank / (self.backups - 1)
        };
        HeartbeatBudget {
            skip,
            ordinary,
            priority,
        }
    }
}

struct HeartbeatBudget {
    skip: usize,
    ordinary: usize,
    priority: usize,
}

impl HeartbeatBudget {
    const fn admit(&mut self, priority: bool) -> bool {
        if !priority && self.skip > 0 {
            self.skip -= 1;
            return false;
        }
        let remaining = if priority {
            &mut self.priority
        } else {
            &mut self.ordinary
        };
        if *remaining == 0 {
            return false;
        }
        *remaining -= 1;
        true
    }
}

/// The persistence pass of one tick over the groups it visits: what it reads
/// once for all of them, and what it counts. These counts cover the visited
/// partitions. They are exact, because a partition in a state that one of
/// them counts never sleeps.
struct PersistencePass {
    /// `repair_retry_ticks` as the tick read it at its start.
    repair_retry_ticks: u32,
    /// The nodes this node retired as lost, as a node bitmask.
    retired_nodes: u32,
    /// Whether the restart and retirement warnings are due this tick.
    warning_due: bool,
    /// Whether the replication gauges are due this tick.
    replication_due: bool,
    persistence_metrics: partitions::PersistenceMetrics,
    untrusted_logs: usize,
    deadlocked_merges: usize,
    /// The groups that wait for other nodes to confirm their restart.
    awaiting_groups: usize,
    /// The nodes those groups wait for.
    awaited_nodes: BTreeSet<u8>,
    /// Against `PARTITION_VIEW_CHANGES_INFLIGHT_MAX`. View changes that
    /// start in a frame handler show up in the count of the next sweep.
    view_changes_inflight: usize,
    /// The gauge counts the view changes that the limit skips too, so a
    /// group that lost its quorum stays visible.
    view_changes: usize,
    heartbeat_votes: HeartbeatBacklog,
    owing_retirement: usize,
}

impl PersistencePass {
    /// Count a group that waits for other nodes to confirm its restart, and
    /// the nodes it waits for.
    fn record_awaited<B: MessageBus>(&mut self, consensus: &VsrConsensus<B>) {
        let awaited = consensus.recovery_view_awaited();
        if awaited != 0 {
            self.awaiting_groups += 1;
            self.awaited_nodes.extend(
                (0..consensus.replica_count())
                    .filter(|member| awaited & (1 << member) != 0)
                    .map(|member| consensus.member_node(member)),
            );
        }
    }
}

/// Whether the journal head grew since the previous gap-stopped visit with no
/// hole below it: the primary's replay or live prepares still deliver the next
/// op in order, and a pull repair would fetch the same ops a second time. A
/// head that stopped, or a hole below the head, lets the debounce run out.
pub const fn delivers_in_order(
    previous_head: Option<u64>,
    head: Option<u64>,
    commit_min: u64,
) -> bool {
    match (previous_head, head) {
        (Some(previous), Some(head)) => head > previous && head <= commit_min,
        _ => false,
    }
}

/// The status of `partition` at `view` with its counters as they are now. No
/// node in sync makes it a retraction.
fn status_entry<B, SB>(
    namespace: IggyNamespace,
    partition: &IggyPartition<B, SB>,
    configuration_epoch: u64,
    view: u32,
    in_sync_nodes: u32,
) -> PartitionStatusEntry
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let stats = &partition.stats;
    PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision: partition.created_revision(),
        configuration_epoch,
        view,
        commit: partition.consensus().commit_min(),
        current_offset: stats.current_offset(),
        messages_count: stats.messages_count_inconsistent(),
        size_bytes: stats.size_bytes_inconsistent(),
        segments_count: stats.segments_count_inconsistent(),
        in_sync_nodes,
    }
}

#[cfg(test)]
mod catch_up_traffic_tests;
