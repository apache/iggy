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

use super::CommitAnnouncements;
use super::ConsensusClock;
use super::JoinMode;
use super::LocalSequencer;
use super::PROBE_ATTEMPTS_MAX;
use super::PipelineEntry;
use super::REPLICAS_MAX;
use super::StateTransferStage;
use super::Status;
use super::ViewRestore;
use super::VsrConsensus;
use super::VsrRestore;
use crate::HistoryCertificate;
use crate::Pipeline;
use crate::ReplicaSet;
use crate::vsr_timeout::HeartbeatSchedule;
use crate::vsr_timeout::TickClock;
use crate::vsr_timeout::TimeoutKind;
use crate::vsr_timeout::TimeoutManager;
use bit_set::BitSet;
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use server_common::sharding::METADATA_GROUP;
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::time::Duration;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// # Panics
    /// - If `replica >= replica_count`.
    /// - If `replica_count < 1`.
    pub fn new(
        cluster: u128,
        replica: u8,
        replica_count: u8,
        group: u64,
        message_bus: B,
        pipeline: P,
    ) -> Self {
        Self::with_clock(
            cluster,
            replica,
            replica_count,
            group,
            message_bus,
            pipeline,
            ConsensusClock::system(),
        )
    }

    /// Restore constructor: the one ordered boot path for every plane, so the
    /// metadata and partition planes cannot diverge in restore order. Timers
    /// first, then the durable view, then role selection - a probe must never
    /// advertise a view older than the recorded one.
    ///
    /// # Panics
    /// If `self_node` is not in `members`.
    pub fn restored(
        cluster: u128,
        self_node: u8,
        members: ReplicaSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        restore: VsrRestore<'_>,
    ) -> Self {
        let mut consensus = Self::with_members(
            cluster,
            self_node,
            members,
            group,
            message_bus,
            pipeline,
            ConsensusClock::system(),
        );
        let timers = restore.timers;
        consensus.set_heartbeat_schedule(timers.heartbeat);
        consensus.set_prepare_ticks(timers.prepare_ticks);
        consensus.set_view_change_retransmit_ticks(timers.view_change_retransmit_ticks);
        consensus.set_view_change_status_ticks(timers.view_change_status_ticks);
        consensus.set_request_start_view_ticks(timers.request_start_view_ticks);
        consensus.set_probe_attempts_max(timers.probe_attempts_max);
        if let Some(incarnation) = restore.incarnation {
            consensus.set_incarnation(incarnation);
        }
        consensus.restore_view(ViewRestore {
            durable_view: restore.durable_view,
            view_fallback: restore.view_fallback,
            seed_view: restore.seed_view,
        });
        consensus.join(restore.join);
        consensus
    }

    /// The view ladder of every boot path: the durable record, else the
    /// uncertified floor, else the seed. See [`VsrRestore`] for each rung.
    ///
    /// Must run before `init` / `init_as_backup`: restoring after either would
    /// advertise a view older than the recorded one.
    pub fn restore_view(&mut self, restore: ViewRestore) {
        let ViewRestore {
            durable_view,
            view_fallback,
            seed_view,
        } = restore;
        let group = self.group;
        if let Some((view, log_view)) = durable_view {
            let installed_view = match view_fallback {
                Some(floor) if log_view == 0 => view.max(floor),
                _ => view,
            };
            // The one line proving the durable record was READ BACK, not merely
            // written: a replica that came back at view 0 is otherwise
            // indistinguishable from one that resumed correctly until it votes.
            // Only the metadata group says so at INFO. Every partition group
            // restores through here too, and one line each floods the boot log.
            if group == METADATA_GROUP {
                tracing::info!(
                    group,
                    view,
                    log_view,
                    installed_view,
                    "restored group view from its superblock"
                );
            } else {
                tracing::debug!(
                    group,
                    view,
                    log_view,
                    installed_view,
                    "restored group view from its superblock"
                );
            }
            self.set_view(installed_view);
            self.set_log_view(log_view);
            self.mark_superblock_durable(view, log_view);
        } else if let Some(view) = view_fallback {
            self.set_view(view);
        } else if let Some(view) = seed_view {
            tracing::info!(
                group,
                view,
                "seeded a group with no history of its own at its creation view"
            );
            self.set_view(view);
            self.set_log_view(view);
        }
    }

    /// Enter the role `mode` selects. Call it after [`Self::restore_view`].
    pub fn join(&self, mode: JoinMode) {
        match mode {
            JoinMode::Init => self.init(),
            JoinMode::ProbeAsBackup {
                await_state_transfer,
            } => {
                self.init_as_backup();
                self.rejoined_on_recovered_log.set(true);
                self.begin_view_probe();
                if await_state_transfer {
                    self.begin_state_transfer_await();
                }
            }
        }
    }

    /// [`Self::new`] with an explicit time source. Simulator and clock
    /// tests only; production wiring stays on the system-clock default.
    ///
    /// # Panics
    /// - If `replica >= replica_count`.
    /// - If `replica_count < 1`.
    pub fn with_clock(
        cluster: u128,
        replica: u8,
        replica_count: u8,
        group: u64,
        message_bus: B,
        pipeline: P,
        clock: ConsensusClock,
    ) -> Self {
        assert!(
            replica < replica_count,
            "replica index must be < replica_count"
        );
        assert!(replica_count >= 1, "need at least 1 replica");
        Self::with_members(
            cluster,
            replica,
            ReplicaSet::all(replica_count),
            group,
            message_bus,
            pipeline,
            clock,
        )
    }

    /// A group whose members are the cluster nodes `members` lists, in member
    /// order. [`Self::with_clock`] is the case where they are every node.
    ///
    /// # Panics
    /// If `self_node` is not in `members`.
    pub fn with_members(
        cluster: u128,
        self_node: u8,
        members: ReplicaSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        clock: ConsensusClock,
    ) -> Self {
        let replica = members
            .member(self_node)
            .unwrap_or_else(|| panic!("node {self_node} is not a member of group {group:#x}"));
        let replica_count = members.len();
        // Consensus-control routing distinguishes metadata frames from
        // partition frames by the group id: metadata uses the sentinel,
        // partitions use `IggyNamespace::inner()` which lives strictly
        // inside the packed range. A group outside both ranges would
        // route to neither and silently warn-drop on every receiving peer.
        debug_assert!(
            group == METADATA_GROUP || IggyNamespace::is_packable(group),
            "VsrConsensus group must be METADATA_GROUP or a packable \
             IggyNamespace; got {group:#x}"
        );
        let prepare_queue_max = pipeline.prepare_queue_max();
        // A metadata replica with no history holds view 0's empty log until boot
        // restores what recovery decided. Partitions keep no certificate.
        let empty_history = (group == METADATA_GROUP).then_some(HistoryCertificate::new(0, 0, 0));
        Self {
            cluster,
            replica,
            replica_count,
            members,
            group,
            view: Cell::new(0),
            log_view: Cell::new(0),
            view_durable: Cell::new(0),
            log_view_durable: Cell::new(0),
            incarnation: Cell::new(0),
            partition_incarnation: Cell::new(0),
            recovery_barrier: Cell::new(0),
            recovery_deadline: Cell::new(Duration::ZERO),
            view_start_head: Cell::new(0),
            ceded_primaryship: Cell::new(false),
            status: Cell::new(Status::Recovering),
            state_transfer_stage: Cell::new(StateTransferStage::Idle),
            observed_newer_view: Cell::new(0),
            observed_primary: Cell::new(None),
            sequencer: LocalSequencer::new(0),
            commit_min: Cell::new(0),
            commit_max: Cell::new(0),
            last_timestamp: Cell::new(0),
            last_prepare_checksum: Cell::new(0),
            pipeline: RefCell::new(pipeline),
            pipeline_used: Cell::new(false),
            prepare_queue_max,
            message_bus,
            loopback_queue: RefCell::new(VecDeque::with_capacity(prepare_queue_max)),
            loopback_notifier: RefCell::new(None),
            start_view_change_from_all_replicas: RefCell::new(BitSet::with_capacity(REPLICAS_MAX)),
            start_view_change_view: Cell::new(0),
            probe_attempts: Cell::new(0),
            probe_attempts_max: Cell::new(PROBE_ATTEMPTS_MAX),
            recovery_election_allowed: Cell::new(true),
            recovered_log_complete: Cell::new(true),
            rejoined_on_recovered_log: Cell::new(false),
            untrusted_log: Cell::new(false),
            untrusted_view_change_timeouts: Cell::new(0),
            local_dvc_suffix: RefCell::new(None),
            journal_mutations: Cell::new(0),
            pending_view_log: RefCell::new(None),
            adopted_view: RefCell::new(None),
            adopted_view_dirty: Cell::new(false),
            view_log_unproven: Cell::new(false),
            log_view_proven: Cell::new(0),
            view_log_merged: Cell::new(false),
            view_log_merge_uncertified: Cell::new(false),
            view_log_unproven_through: Cell::new(u64::MAX),
            view_log_missing_op: Cell::new(None),
            history_certificate: Cell::new(empty_history),
            history_certificate_durable: Cell::new(empty_history),
            do_view_change_from_all_replicas: RefCell::new(None),
            do_view_change_quorum: Cell::new(false),
            sent_own_start_view_change: Cell::new(false),
            sent_own_do_view_change: Cell::new(false),
            timeouts: RefCell::new(TimeoutManager::new(TickClock::default())),
            heartbeat_watermark: Cell::new((0, 0)),
            heartbeats_sent: RefCell::new(VecDeque::new()),
            quorum_evidence: RefCell::new(vec![None; usize::from(replica_count)]),
            heartbeat_schedule: Cell::new(HeartbeatSchedule::default()),
            heartbeat_due: Cell::new(false),
            group_idle: Cell::new(false),
            heartbeat_activity: Cell::new(((0, 0), 0)),
            eager_commit: Cell::new(false),
            commit_announcements: RefCell::new(CommitAnnouncements::new(replica_count)),
            member_unreachable: Cell::new(0),
            replication: RefCell::new(crate::replication::ReplicationFlow::new(replica_count)),
            applied_log_contradictions: Cell::new(0),
            applied_log_contradictions_taken: Cell::new(0),
            contradiction_reported_view: Cell::new(None),
            clock,
        }
    }

    /// Set the Commit heartbeat schedule, from the five `[cluster]
    /// commit_*heartbeat*` options. Call it before `init` or `init_as_backup`,
    /// because it discards any countdown in flight.
    pub fn set_heartbeat_schedule(&self, schedule: HeartbeatSchedule) {
        self.heartbeat_schedule.set(schedule);
        let mut timeouts = self.timeouts.borrow_mut();
        timeouts.set_normal_heartbeat_ticks(schedule.busy_timeout_ticks);
        timeouts.set_commit_message_ticks(schedule.busy_interval_ticks);
    }

    #[must_use]
    pub const fn heartbeat_schedule(&self) -> HeartbeatSchedule {
        self.heartbeat_schedule.get()
    }

    /// Whether this partition group turned idle. See [`Self::tick_with_grid`].
    #[must_use]
    pub const fn is_group_idle(&self) -> bool {
        self.group_idle.get()
    }

    /// Set only the busy timeout of the schedule. Call it before `init`.
    pub fn set_normal_heartbeat_ticks(&self, ticks: u64) {
        self.set_heartbeat_schedule(HeartbeatSchedule {
            busy_timeout_ticks: ticks,
            ..self.heartbeat_schedule.get()
        });
    }

    /// Set only the busy heartbeat interval of the schedule. Call it before
    /// `init`.
    pub fn set_commit_message_ticks(&self, ticks: u64) {
        self.set_heartbeat_schedule(HeartbeatSchedule {
            busy_interval_ticks: ticks,
            ..self.heartbeat_schedule.get()
        });
    }

    /// Override the primary's prepare-retransmit interval, in consensus ticks.
    /// Sized from `[cluster] prepare_retransmit_interval` by the runtime. Must
    /// run before `init` / `init_as_backup`: the override discards any
    /// countdown already in flight.
    pub fn set_prepare_ticks(&self, ticks: u64) {
        self.timeouts.borrow_mut().set_prepare_ticks(ticks);
    }

    /// Override the view-change retransmit interval (`StartViewChange` and
    /// `DoViewChange`, kept equal), in consensus ticks. Sized from `[cluster]
    /// view_change_retransmit_interval` by the runtime. Must run before `init`
    /// / `init_as_backup`: the override discards any countdown already in
    /// flight.
    pub fn set_view_change_retransmit_ticks(&self, ticks: u64) {
        self.timeouts
            .borrow_mut()
            .set_view_change_retransmit_ticks(ticks);
    }

    /// Override the view-change status backstop, in consensus ticks. Sized from
    /// `[cluster] view_change_status_timeout` by the runtime. Must run before
    /// `init` / `init_as_backup`: the override discards any countdown already
    /// in flight.
    pub fn set_view_change_status_ticks(&self, ticks: u64) {
        self.timeouts
            .borrow_mut()
            .set_view_change_status_ticks(ticks);
    }

    /// Override the request-start-view retransmit interval, in consensus ticks.
    /// Sized from `[cluster] request_start_view_retransmit_interval` by the
    /// runtime. Must run before `init` / `init_as_backup`: the override
    /// discards any countdown already in flight.
    pub fn set_request_start_view_ticks(&self, ticks: u64) {
        self.timeouts
            .borrow_mut()
            .set_request_start_view_ticks(ticks);
    }

    /// Move the timers from the private clock every constructor makes onto
    /// `clock`, which the driver of this group advances. Running timers keep
    /// the ticks they have left, so a timer that `init` started does not fire
    /// at once on a clock that is far ahead.
    pub fn install_tick_clock(&self, clock: TickClock) {
        self.timeouts.borrow_mut().install_clock(clock);
    }

    /// The clock of the timers. Its driver advances it once per tick, before
    /// it ticks the groups on it.
    #[must_use]
    pub fn tick_clock(&self) -> TickClock {
        self.timeouts.borrow().clock().clone()
    }

    /// Ticks so far on the clock of the timers, the time base of the heartbeat
    /// schedule and of the quorum window.
    pub(super) fn now_ticks(&self) -> u64 {
        self.timeouts.borrow().clock().now()
    }

    /// Override the recovering-replica probe-attempt ceiling before it falls
    /// back to an election. Sized from `[cluster] view_probe_attempts_max` by
    /// the runtime; the simulator and tests keep [`PROBE_ATTEMPTS_MAX`]. Must
    /// run before `init` / `init_as_backup`.
    pub fn set_probe_attempts_max(&self, max: u32) {
        self.probe_attempts_max.set(max);
    }

    pub fn set_recovery_election_allowed(&self, allowed: bool) {
        self.recovery_election_allowed.set(allowed);
    }

    #[must_use]
    pub const fn recovery_election_allowed(&self) -> bool {
        self.recovery_election_allowed.get()
    }

    /// Declare whether a restart recovers every prepare this replica
    /// acknowledged. `true` (the default) when every acknowledgement waits for
    /// stable storage; `false` when some are sent once the write is queued, as
    /// `replicated` partition durability does.
    ///
    /// With `false`, a restarted replica whose boot view probe goes unanswered
    /// still elects, since a full-cluster restart has nobody to answer it, but
    /// its log is untrusted until a settled primary vouches for it: its
    /// `DoViewChange` says so, and no view starts on it short of a trusted
    /// quorum or every replica reporting. See [`Self::has_untrusted_log`].
    pub fn set_recovered_log_complete(&self, complete: bool) {
        self.recovered_log_complete.set(complete);
    }

    #[must_use]
    pub const fn recovered_log_complete(&self) -> bool {
        self.recovered_log_complete.get()
    }

    /// Whether this replica elected on a recovered log that may lack ops it
    /// acknowledged and has not yet been synced by a settled primary.
    #[must_use]
    pub const fn has_untrusted_log(&self) -> bool {
        self.untrusted_log.get()
    }

    pub fn init(&self) {
        self.status.set(Status::Normal);
        self.rejoined_on_recovered_log.set(false);
        self.reset_quorum_window();
        if self.is_primary() {
            self.arm_first_heartbeat();
        }
        let mut timeouts = self.timeouts.borrow_mut();
        if self.is_primary() {
            // Prepare is deliberately NOT armed here: a fresh primary has an
            // empty pipeline and nothing to retransmit, and the timer is owned by
            // the pipeline's edges from this point on ("ticking iff the pipeline
            // is non-empty", see `sync_prepare_timeout`). The first
            // `push_prepare_entry` arms it, timed from that push rather than from
            // boot.
            timeouts.start(TimeoutKind::CheckQuorum);
        } else {
            timeouts.start(TimeoutKind::NormalHeartbeat);
        }
    }

    /// Initialize a restarted replica as a backup regardless of what its
    /// recovered view says about primaryship. A resumed stale primary races
    /// the peers' election: if they moved on (or move on now), two nodes act
    /// primary for different planes and clients route to the wrong one. Join
    /// as a backup instead; either the peers' heartbeat timeout elects a
    /// primary and its `StartView` brings this replica forward, or this
    /// replica's own silence provokes that election.
    ///
    /// The local journal is intact here, so the normal commit walk applies it and no
    /// commit-floor fast-forward is needed. Callers pair this with
    /// [`Self::begin_view_probe`], which moves the replica to `Status::Recovering` so
    /// it stays quorum-invisible until a `StartView` answers.
    pub fn init_as_backup(&self) {
        self.status.set(Status::Normal);
        self.rejoined_on_recovered_log.set(false);
        self.ceded_primaryship.set(true);
        self.timeouts
            .borrow_mut()
            .start(TimeoutKind::NormalHeartbeat);
    }

    /// See the `ceded_primaryship` field.
    #[must_use]
    pub const fn has_ceded_primaryship(&self) -> bool {
        self.ceded_primaryship.get()
    }

    /// Normal status can persist while a newer view is being confirmed.
    #[must_use]
    pub const fn has_observed_newer_view(&self) -> bool {
        self.observed_newer_view.get() > self.view.get()
    }

    /// Set the per-boot incarnation nonce, at boot before `init`. Production
    /// supplies a random `u128`; the deterministic simulator supplies a
    /// seed-derived value bumped per restart. See the `incarnation` field.
    pub fn set_incarnation(&self, incarnation: u128) {
        self.incarnation.set(incarnation);
    }

    /// This replica's per-boot incarnation nonce (`0` when unset). Stamped on
    /// outbound `RequestStartView` probes by the shard.
    #[must_use]
    pub const fn incarnation(&self) -> u128 {
        self.incarnation.get()
    }
}
