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
    ConfigurationInstallError, InstalledConfiguration, LEARNER_MEMBER, LocalRequestOrder,
    LocalSequencer, PipelineEntry, PrepareRollback, Sequencer, Status, VsrAction, VsrConsensus,
    quorum_nack_prepare, quorum_replication, quorum_view_change,
};
use crate::oneshot::{Receiver, Sender};
use crate::vsr_timeout::TimeoutKind;
use crate::{
    Consensus, GroupConfiguration, GroupRole, LearnerSet, Pipeline, PlaneKind, PrepareLogEvent,
    ReplicaLogContext, ReplicaSet, SimEventKind, ViewChangeReason, emit_sim_event,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, DoViewChangeHeader, PrepareHeader, ReplyHeader,
};
use iggy_common::calculate_checksum;
use message_bus::MessageBus;
use server_common::Message;
use server_common::sharding::METADATA_GROUP;
use std::cell::Ref;
use std::time::Duration;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// Member index of `view`'s primary: views rotate the primary role
    /// through the members in member order.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the remainder of a division by `replica_count`, a `u8`, is below `replica_count`"
    )]
    pub const fn primary_index(&self, view: u32) -> u8 {
        (view % self.replica_count.get() as u32) as u8
    }

    /// Node id of `view`'s primary, for anything addressed outside the group.
    #[must_use]
    pub fn primary_node(&self, view: u32) -> u8 {
        self.member_node(self.primary_index(view))
    }

    /// The primary index this replica names to clients and peers: that of the
    /// current view, or `None` while this replica is primary-by-index but is
    /// not acting (ceded at boot, not in `Normal`, or behind a newer view).
    #[must_use]
    pub fn advertised_primary_node(&self) -> Option<u8> {
        if self.is_primary() && (!self.is_acting_primary() || self.has_observed_newer_view()) {
            None
        } else {
            Some(self.primary_node(self.view()))
        }
    }

    /// Whether the current view makes this replica its primary. View math
    /// only: status and a ceded primaryship do not count.
    #[must_use]
    pub const fn is_primary(&self) -> bool {
        self.primary_index(self.view.get()) == self.replica.get()
    }

    /// The primary of a Normal view, unless it ceded at boot
    /// (`init_as_backup`): then it is a backup by role however the view math
    /// reads, so it neither retransmits prepares nor announces commits.
    #[must_use]
    pub fn is_acting_primary(&self) -> bool {
        self.is_primary() && self.status.get() == Status::Normal && !self.ceded_primaryship.get()
    }

    /// Ask the group's quorum to elect node `target_node` in the next view
    /// assigned to it. Only the primary can: its `StartViewChange` leaves its
    /// view, so its backups follow it, while that of a backup is only a vote.
    /// Refusal leaves consensus unchanged.
    /// The caller fences the incarnation, drains history work, refreshes the DVC
    /// suffix and persists the new view before dispatching the returned actions.
    ///
    /// The metadata group takes the same view change a primary timeout starts,
    /// only earlier and aimed. It asks for an empty pipeline as well, so the
    /// view it leaves has nothing in flight for the next primary to settle.
    pub fn request_primary_transfer(&self, expected_view: u32, target_node: u8) -> Vec<VsrAction> {
        let view = self.view();
        let metadata = self.group == METADATA_GROUP;
        if (metadata && !self.pipeline_is_empty())
            || view != expected_view
            || !self.is_acting_primary()
            // Defence in depth: the vote guards keep a primary out of every
            // view below its vote view (`joins_view_change_vote`,
            // `handle_do_view_change`).
            || self.acks_fenced()
            || self.is_transferring()
            || self.view_log_unproven()
            || self.observed_newer_view.get() > view
            || self.commit_min() != self.commit_max()
            || self.commit_max() < self.recovery_barrier()
            || !self.applied_view_start()
        {
            return Vec::new();
        }
        let Some(next_view) = self.primary_transfer_view(target_node) else {
            return Vec::new();
        };
        let plane = if metadata {
            PlaneKind::Metadata
        } else {
            PlaneKind::Partitions
        };
        self.enter_view_change(plane, next_view, ViewChangeReason::PrimaryTransfer)
    }

    /// The view that [`Self::request_primary_transfer`] to `target_node` asks
    /// the group to elect: the first one after the current view that
    /// `target_node` leads. `None` when it is no member or leads the current
    /// view.
    #[must_use]
    pub fn primary_transfer_view(&self, target_node: u8) -> Option<u32> {
        let view = self.view();
        let target = self.members.get().member(target_node)?;
        let primary = self.primary_index(view);
        if target == primary {
            return None;
        }
        let replicas = u32::from(self.replica_count.get());
        let distance = (u32::from(target) + replicas - u32::from(primary)) % replicas;
        view.checked_add(distance)
    }

    /// Advance `commit_max` - the highest op known to be committed by the cluster.
    ///
    /// Called when the replica learns about new commits from the primary
    /// (via prepare messages, commit heartbeats, or view change messages).
    ///
    /// # Panics
    /// If `commit_max` would be less than `commit_min` after the update
    /// (invariant violation).
    pub fn advance_commit_max(&self, commit: u64) {
        if commit > self.commit_max.get() {
            self.commit_max.set(commit);
            // A prepare just committed. Re-arm the prepare-retransmit timer for
            // the next-oldest pending prepare rather than letting it inherit the
            // previous op's grown backoff: the push-site `start` is a no-op
            // while ticking and nothing else clears `attempts`, so under
            // sustained load the backoff ratchets up to 16x base and the tail
            // op's retransmit fires too rarely to recover a lost backup ack,
            // stalling commit. `start` (not `reset`) forces the timer ticking
            // at the base interval - `reset` leaves a timer stopped earlier
            // stopped, so it would never fire. Only the pipeline of an acting
            // primary holds a prepare to resend, so a backup, or a primary with
            // nothing pending, leaves the timer stopped.
            if self.sequencer.current_sequence() > commit
                && self.is_acting_primary()
                && !self.pipeline.borrow().is_empty()
            {
                self.timeouts.borrow_mut().start(TimeoutKind::Prepare);
            }
        }
        assert!(self.commit_max.get() >= self.commit_min.get());
    }

    /// Advance `commit_min` - the highest op locally executed.
    ///
    /// Called after each op is applied through `commit_journal` (backup)
    /// or `on_ack` (primary). Must advance sequentially (by 1).
    ///
    /// # Panics
    /// - If `op` is not exactly `commit_min + 1` (must advance sequentially).
    /// - If `commit_min` would exceed `commit_max` after the update.
    pub fn advance_commit_min(&self, op: u64) {
        assert_eq!(
            op,
            self.commit_min.get() + 1,
            "commit_min must advance sequentially: expected {}, got {op}",
            self.commit_min.get() + 1
        );
        self.commit_min.set(op);
        assert!(self.commit_max.get() >= self.commit_min.get());
        // Members acked ops up to the view start in an earlier view, and the
        // acks this view counts were reset with it.
        if self.is_primary() && op > self.view_start_head.get() {
            self.commit_announcements
                .borrow_mut()
                .record_commit(op, || self.message_bus.monotonic_micros());
        }
    }

    /// Members, this replica included, that keep up with this primary: a link
    /// reaches them and they trail its commit point for less than `lag_max`.
    /// `None` unless this replica is the acting primary.
    #[must_use]
    pub fn in_sync_members(&self, lag_max: Duration) -> Option<u8> {
        self.in_sync_member_mask(lag_max)
            .and_then(|mask| u8::try_from(mask.count_ones()).ok())
    }

    /// [`Self::in_sync_members`] as a mask of node ids, bit `n` for node `n`.
    #[must_use]
    pub fn in_sync_nodes(&self, lag_max: Duration) -> Option<u32> {
        self.in_sync_member_mask(lag_max).map(|mask| {
            (0..self.replica_count.get())
                .filter(|member| mask & (1 << member) != 0)
                .filter_map(|member| self.members.get().node(member))
                .filter_map(|node| 1_u32.checked_shl(u32::from(node)))
                .fold(0, |nodes, bit| nodes | bit)
        })
    }

    /// Nodes eligible for a maintenance stop. A backup must have answered
    /// a heartbeat in this view within its current quorum window.
    #[must_use]
    pub fn confirmed_in_sync_nodes(&self, lag_max: Duration) -> Option<u32> {
        self.in_sync_member_mask(lag_max).map(|mask| {
            let now = self.now_ticks();
            let window = self
                .heartbeat_schedule
                .get()
                .quorum_window_ticks(self.group_idle.get());
            let announcements = self.commit_announcements.borrow();
            (0..self.replica_count.get())
                .filter(|member| mask & (1 << member) != 0)
                .filter(|&member| {
                    if member == self.replica.get() {
                        !self.acks_fenced()
                    } else {
                        announcements.replicas[usize::from(member)].recently_serving(now, window)
                    }
                })
                .filter_map(|member| self.members.get().node(member))
                .filter_map(|node| 1_u32.checked_shl(u32::from(node)))
                .fold(0, |nodes, bit| nodes | bit)
        })
    }

    /// Nodes confirmed in sync within `lag_max` that this primary knows to
    /// hold `op` in its current view: a backup that acknowledged `op` or a
    /// later op here, or any confirmed member when the view started with `op`
    /// in its log. `None` unless this replica is the acting primary.
    #[must_use]
    pub fn confirmed_nodes_holding(&self, op: u64, lag_max: Duration) -> Option<u32> {
        let confirmed = self.confirmed_in_sync_nodes(lag_max)?;
        if op <= self.view_start_head.get() {
            return Some(confirmed);
        }
        let members = self.members.get();
        let announcements = self.commit_announcements.borrow();
        let holding = (0..self.replica_count.get())
            .filter(|&member| {
                member == self.replica.get()
                    || announcements
                        .replicas
                        .get(usize::from(member))
                        .is_some_and(|progress| progress.acked >= op)
            })
            .filter_map(|member| members.node(member))
            .filter_map(|node| 1_u32.checked_shl(u32::from(node)))
            .fold(0, |nodes, bit| nodes | bit);
        Some(confirmed & holding)
    }

    /// Earliest tick when a reported backup can lose its heartbeat confirmation
    /// without another frame arriving. The primary has no reply deadline.
    #[must_use]
    pub fn confirmed_node_deadline(&self, reported: u32) -> Option<u64> {
        let window = self
            .heartbeat_schedule
            .get()
            .quorum_window_ticks(self.group_idle.get());
        let members = self.members.get();
        let announcements = self.commit_announcements.borrow();
        (0..self.replica_count.get())
            .filter(|&member| member != self.replica.get())
            .filter(|&member| {
                members
                    .node(member)
                    .and_then(|node| 1_u32.checked_shl(u32::from(node)))
                    .is_some_and(|bit| reported & bit != 0)
            })
            .filter_map(|member| {
                announcements.replicas[usize::from(member)]
                    .service_reply
                    .and_then(|(sent, serving)| serving.then_some(sent))
            })
            .min()
            .map(|tick| tick.saturating_add(window))
    }

    /// Whether [`Self::in_sync_members`] can lose a member with no frame and
    /// no request: an acting primary has a member that trails its commit
    /// point for less than `lag_max`.
    #[must_use]
    pub fn member_lag_pending(&self, lag_max: Duration) -> bool {
        self.member_lag_deadline(lag_max).is_some()
    }

    /// Monotonic microseconds of the next change to the in-sync mask without a frame.
    #[must_use]
    pub fn member_lag_deadline(&self, lag_max: Duration) -> Option<u64> {
        if !self.is_acting_primary() {
            return None;
        }
        self.commit_announcements.borrow().lag_deadline(
            self.replica.get(),
            self.message_bus.monotonic_micros(),
            u64::try_from(lag_max.as_micros()).unwrap_or(u64::MAX),
        )
    }

    /// The in-sync members as a mask of member indices.
    fn in_sync_member_mask(&self, lag_max: Duration) -> Option<u32> {
        if !self.is_acting_primary() {
            return None;
        }
        let now = self.message_bus.monotonic_micros();
        let lag_max = u64::try_from(lag_max.as_micros()).unwrap_or(u64::MAX);
        let unreachable = self.member_unreachable.get();
        let announcements = self.commit_announcements.borrow();
        let mask = (0..self.replica_count.get())
            .filter(|member| {
                *member == self.replica.get()
                    || !(unreachable & (1 << member) != 0
                        || announcements.lagging(*member, now, lag_max))
            })
            .fold(0, |mask, member| mask | (1 << member));
        drop(announcements);
        Some(mask)
    }

    /// Restore local commit progress from already-applied state during bootstrap.
    ///
    /// Unlike `advance_commit_min`, this is intended for recovery paths where the
    /// state machine has already been restored up to the supplied commit point.
    ///
    /// # Panics
    /// - If `commit_min > commit_max`.
    /// - If commit progress has already been initialized on this consensus instance.
    pub fn restore_commit_state(&self, commit_min: u64, commit_max: u64) {
        assert!(
            commit_min <= commit_max,
            "commit_min ({commit_min}) must be <= commit_max ({commit_max})"
        );
        assert_eq!(
            self.commit_min.get(),
            0,
            "restore_commit_state must only be used on a fresh consensus instance"
        );
        assert_eq!(
            self.commit_max.get(),
            0,
            "restore_commit_state must only be used on a fresh consensus instance"
        );
        self.commit_max.set(commit_max);
        self.commit_min.set(commit_min);
    }

    /// Replicas that must ack before an op is committed; see [`quorum_replication`].
    #[must_use]
    pub const fn quorum_replication(&self) -> usize {
        quorum_replication(self.replica_count.get())
    }

    /// Replicas that must send a `DoViewChange` before a view can start; see
    /// [`quorum_view_change`].
    #[must_use]
    pub const fn quorum_view_change(&self) -> usize {
        quorum_view_change(self.replica_count.get())
    }

    /// Nacks required to prove an op was never committed. See
    /// [`quorum_nack_prepare`].
    #[must_use]
    pub const fn quorum_nack_prepare(&self) -> usize {
        quorum_nack_prepare(self.replica_count.get())
    }

    /// Highest op locally executed (state machine applied, client table updated).
    #[must_use]
    pub const fn commit_min(&self) -> u64 {
        self.commit_min.get()
    }

    /// The sealed `DoViewChange` frame that `action` describes, stamped with
    /// this replica's identity, incarnation and history flags. `None` when
    /// `action` is not [`VsrAction::SendDoViewChange`] or the frame would not
    /// fit a `u32` size.
    pub fn do_view_change_frame(&self, action: &VsrAction) -> Option<Message<DoViewChangeHeader>> {
        let VsrAction::SendDoViewChange {
            view,
            log_view,
            op,
            commit,
            group,
            suffix,
            untrusted_log,
            log_scanned,
            ..
        } = action
        else {
            return None;
        };
        let header_size = size_of::<DoViewChangeHeader>();
        let total_size = header_size + suffix.encoded_len();
        let size = u32::try_from(total_size).ok()?;
        let mut msg = Message::<DoViewChangeHeader>::new(total_size);
        // Body first: `transmute_header` zeroes only the header region, so
        // anything past it survives. Same order as the manifest build.
        suffix.encode_into(&mut msg.as_mut_slice()[header_size..total_size]);
        let body = &msg.as_slice()[header_size..total_size];
        let body_checksum = if body.is_empty() {
            0
        } else {
            u128::from(calculate_checksum(body))
        };
        let nack_bitset = suffix.nack_bitset();
        let present_bitset = suffix.present_bitset();
        let msg = msg.transmute_header(|_, h: &mut DoViewChangeHeader| {
            h.command = Command::DoViewChange;
            h.partition_incarnation = self.partition_incarnation();
            h.configuration_epoch = self.configuration_epoch();
            h.cluster = self.cluster();
            h.replica = self.replica();
            h.view = *view;
            h.log_view = *log_view;
            h.op = *op;
            h.commit = *commit;
            h.group = *group;
            if *untrusted_log {
                h.flags |= DoViewChangeHeader::FLAG_UNTRUSTED_LOG;
            }
            if *log_scanned {
                h.flags |= DoViewChangeHeader::FLAG_LOG_SCANNED;
            }
            if !self.holds_history_record() {
                h.flags |= if self.history_gone() {
                    DoViewChangeHeader::FLAG_COPY_GONE
                } else {
                    DoViewChangeHeader::FLAG_NO_HISTORY_RECORD
                };
            }
            h.nack_bitset = nack_bitset;
            h.present_bitset = present_bitset;
            h.incarnation = self.incarnation();
            h.checksum_body = body_checksum;
            h.size = size;
            // Last: covers the bitsets a new primary truncates on.
            h.seal();
        });
        Some(msg)
    }

    /// Highest op known to be committed by the cluster.
    #[must_use]
    pub const fn commit_max(&self) -> u64 {
        self.commit_max.get()
    }

    /// This replica's member index in the group, not its node id. A learner
    /// holds no member index and reads `u8::MAX`.
    #[must_use]
    pub const fn replica(&self) -> u8 {
        self.replica.get()
    }

    /// This replica's cluster node id.
    #[must_use]
    pub fn node_id(&self) -> u8 {
        self.installed.borrow().as_ref().map_or_else(
            || self.member_node(self.replica.get()),
            |installed| installed.node,
        )
    }

    /// The voting members of the group: node ids in member order.
    #[must_use]
    pub const fn members(&self) -> ReplicaSet {
        self.members.get()
    }

    /// The group's ordered voters with their storage incarnations.
    #[must_use]
    pub fn configuration(&self) -> GroupConfiguration {
        self.installed.borrow().as_ref().map_or_else(
            || GroupConfiguration::derived(self.members.get()),
            |installed| installed.configuration,
        )
    }

    /// Epoch of the installed voters, the value every frame of this group carries.
    #[must_use]
    pub fn configuration_epoch(&self) -> u64 {
        self.installed
            .borrow()
            .as_ref()
            .map_or(0, |installed| u64::from(installed.configuration.epoch()))
    }

    /// The learners of the installed configuration, empty while none is
    /// installed. The returned guard borrows the configuration cell.
    #[must_use]
    pub fn learners(&self) -> Ref<'_, LearnerSet> {
        static EMPTY: LearnerSet = LearnerSet::EMPTY;
        Ref::map(self.installed.borrow(), |installed| {
            installed
                .as_ref()
                .map_or(&EMPTY, |installed| &installed.learners)
        })
    }

    /// The role `node` holds in this group, `None` when it holds none.
    #[must_use]
    pub fn role_of(&self, node: u8) -> Option<GroupRole> {
        self.installed.borrow().as_ref().map_or_else(
            || {
                self.members
                    .get()
                    .member(node)
                    .map(|member| GroupRole::Voter { member })
            },
            |installed| installed.configuration.role_of(node, &installed.learners),
        )
    }

    /// Whether this replica copies the group without a member index.
    #[must_use]
    pub const fn is_learner(&self) -> bool {
        self.replica.get() == LEARNER_MEMBER
    }

    /// The [`configuration_installs`](super::configuration_installs) value the installed
    /// configuration took, zero for the static derivation.
    #[must_use]
    pub fn installed_at(&self) -> u64 {
        self.installed
            .borrow()
            .as_ref()
            .map_or(0, |installed| installed.installed_at)
    }

    /// Replace the learners of this group and keep its voters. A learner holds
    /// no member index, so no member-indexed state or install generation changes.
    ///
    /// # Errors
    /// If a learner is a voter of this group, or this replica is a learner
    /// that `learners` leaves out.
    pub fn register_learners(&self, learners: LearnerSet) -> Result<(), ConfigurationInstallError> {
        Self::check_learner_roles(self.members.get(), &learners)?;
        let node = self.node_id();
        if self.is_learner() && learners.learner(node).is_none() {
            return Err(ConfigurationInstallError::NotInGroup { node });
        }
        self.commit_announcements.borrow_mut().learners = 0;
        let mut installed = self.installed.borrow_mut();
        match installed.as_mut() {
            Some(installed) => installed.learners = learners,
            None if learners.is_empty() => {}
            None => {
                *installed = Some(Box::new(InstalledConfiguration {
                    configuration: GroupConfiguration::derived(self.members.get()),
                    learners,
                    entry_view: None,
                    installed_at: 0,
                    node,
                }));
            }
        }
        Ok(())
    }

    pub(super) fn check_learner_roles(
        members: ReplicaSet,
        learners: &LearnerSet,
    ) -> Result<(), ConfigurationInstallError> {
        if let Some(learner) = learners
            .learners()
            .iter()
            .find(|learner| members.member(learner.node).is_some())
        {
            return Err(ConfigurationInstallError::LearnerIsVoter { node: learner.node });
        }
        Ok(())
    }

    /// Node id of `member`, which every caller derives from this group's size.
    ///
    /// # Panics
    /// If `member` is not below [`Self::replica_count`].
    #[must_use]
    #[expect(
        clippy::panic,
        reason = "callers derive `member` from this group's size, so an index outside \
                  `members` is a replica bug that must stop it"
    )]
    pub fn member_node(&self, member: u8) -> u8 {
        self.members.get().node(member).unwrap_or_else(|| {
            panic!(
                "member {member} outside group {:#x} of {}",
                self.group,
                self.replica_count.get()
            )
        })
    }

    /// Hands out op numbers. Its current sequence is the op head of the log.
    #[must_use]
    pub const fn sequencer(&self) -> &LocalSequencer {
        &self.sequencer
    }

    /// The current view. It only grows.
    #[must_use]
    pub const fn view(&self) -> u32 {
        self.view.get()
    }

    /// Commit point the recovered WAL suffix must re-reach before this
    /// replica (as primary) admits new client requests; `0` when no suffix
    /// was re-pipelined. See `is_caught_up_primary`.
    pub const fn recovery_barrier(&self) -> u64 {
        self.recovery_barrier.get()
    }

    /// Arm [`Self::recovery_barrier`] at `required_commit`, or disarm it with
    /// `0`.
    pub fn set_recovery_barrier(&self, required_commit: u64) {
        self.recovery_barrier.set(required_commit);
    }

    /// Re-decide the barrier against a log head the cluster just settled.
    ///
    /// Boot arms it at the recovered journal head: those ops were acked before the
    /// restart, so admitting writes before they re-commit rolls back committed
    /// history. It otherwise clears only by `commit_max` passing it, which never
    /// happens when a view change discards the suffix instead of re-committing it.
    /// The boot re-pipeline already ran, so nothing re-prepares those ops,
    /// `is_caught_up_primary` stays shut, and the primary drops the very requests
    /// that would raise `commit_max`.
    ///
    /// Call this wherever the head is authoritatively re-decided: a merged log at
    /// view start, an adopted `StartView`. `head` lowers the barrier when the view
    /// truncated the suffix, keeps it when the suffix survived.
    ///
    /// Lowered, never cleared. `is_caught_up_primary` reads it against `commit_max`
    /// and a met barrier costs it nothing, but `await_recovery_barrier` reads it
    /// against `commit_min`, and adoption raises `commit_max` before walking the
    /// suffix into the state machine. Zeroing a met barrier would open that read
    /// gate over the unapplied window it exists to hold.
    ///
    /// `head == 0` returns instead of lowering: zero is the DISARMED value, not a
    /// met barrier. `barrier_state` (`server/src/http/reads.rs`) reads zero as
    /// "nothing gated" and skips the `commit_min` comparison, so writing it would
    /// open the gate rather than lower it. Reachable on the wire:
    /// `adopt_start_view_suffix` returns `StartViewHeader.op` verbatim when the
    /// suffix fails to decode, `validate` does not require `op >= 1`, and
    /// `head == 0` passes the committed-prefix guard of `handle_start_view` only
    /// while `commit_max` is 0. Then nothing is committed, so the read gate
    /// holds no window, and the barrier disarms. Armed, it would keep the
    /// replica from admitting any request once it leads.
    pub(super) fn redecide_recovery_barrier(&self, head: u64) {
        if let Some(recovered) = self.storage_recovery_head.get()
            && head < recovered
            && self.commit_min() < recovered
        {
            self.storage_recovery_head.set(Some(head));
        }
        let barrier = self.recovery_barrier.get();
        if barrier == 0 {
            return;
        }
        if head == 0 {
            if self.commit_max() == 0 {
                self.recovery_barrier.set(0);
            }
            return;
        }
        self.recovery_barrier.set(barrier.min(head));
    }

    /// Deadline paired with [`Self::recovery_barrier`]; only meaningful while the
    /// barrier is armed (non-zero).
    #[must_use]
    pub const fn recovery_deadline(&self) -> Duration {
        self.recovery_deadline.get()
    }

    /// Set [`Self::recovery_deadline`]. Arm it together with the barrier.
    pub fn set_recovery_deadline(&self, deadline: Duration) {
        self.recovery_deadline.set(deadline);
    }

    /// Whether `commit_min` reached the op head of the view this replica last
    /// started as primary. See `view_start_head`.
    #[must_use]
    pub const fn applied_view_start(&self) -> bool {
        self.commit_min.get() >= self.view_start_head.get()
    }

    /// Move to `view` and point the view-change votes at it, without a view
    /// change. For restore and tests, before the replica serves.
    pub fn set_view(&mut self, view: u32) {
        self.view.set(view);
        self.start_view_change_view.set(view);
    }

    /// Normal, view change or recovering.
    #[must_use]
    pub const fn status(&self) -> Status {
        self.status.get()
    }

    /// Run `f` against the pipeline.
    ///
    /// The borrow cannot escape `f`, so it cannot be held across an `.await` and
    /// alias a sibling task's `borrow_mut` into a `BorrowMutError` panic. Same
    /// shape, and the same reason, as `IggyPartitions::with_partition`. Prefer
    /// the named accessors below; this is for the few callers that need several
    /// reads under one borrow.
    pub fn with_pipeline<R>(&self, f: impl FnOnce(&P) -> R) -> R {
        f(&self.pipeline.borrow())
    }

    /// [`Self::with_pipeline`] for a mutating operation.
    ///
    /// Callers that pop or clear should prefer [`Self::pop_committed_prepare`] /
    /// [`Self::clear_pipeline`], which also keep the prepare timeout's
    /// ticking-iff-non-empty invariant. This form does not.
    ///
    /// `f` can push, so the call counts as use of the pipeline for the idle
    /// check of the commit heartbeat.
    pub fn with_pipeline_mut<R>(&self, f: impl FnOnce(&mut P) -> R) -> R {
        self.pipeline_used.set(true);
        f(&mut self.pipeline.borrow_mut())
    }

    /// Whether the prepare queue is at its depth bound; callers route to
    /// [`Self::push_queued_request`] on `true`.
    #[must_use]
    pub fn pipeline_is_full(&self) -> bool {
        self.pipeline.borrow().is_full()
    }

    /// Whether both pipeline queues are empty.
    #[must_use]
    pub fn pipeline_is_empty(&self) -> bool {
        self.pipeline.borrow().is_empty()
    }

    /// In-flight prepare count.
    #[must_use]
    pub fn pipeline_len(&self) -> usize {
        self.pipeline.borrow().len()
    }

    /// Requests parked waiting for a prepare slot.
    #[must_use]
    pub fn request_queue_len(&self) -> usize {
        self.pipeline.borrow().request_queue_len()
    }

    /// Whether either queue already carries a request from `client_id`: the
    /// metadata plane's in-flight dedup.
    #[must_use]
    pub fn pipeline_has_message_from_client(&self, client_id: u128) -> bool {
        self.pipeline.borrow().has_message_from_client(client_id)
    }

    /// Session, request number and operation of the request of `client_id`
    /// that either pipeline queue holds, if any.
    #[must_use]
    pub fn pending_request(
        &self,
        client_id: u128,
    ) -> Option<(u64, u64, iggy_binary_protocol::Operation)> {
        self.pipeline.borrow().pending_request(client_id)
    }

    /// Header of the oldest in-flight prepare.
    #[must_use]
    pub fn pipeline_head_header(&self) -> Option<PrepareHeader> {
        self.pipeline.borrow().head().map(|entry| entry.header)
    }

    /// Whether an in-flight prepare matches `(op, checksum)`: the ack paths' test
    /// that the frame they are about to count still describes a live entry.
    #[must_use]
    pub fn pipeline_holds_entry(&self, op: u64, checksum: u128) -> bool {
        self.pipeline
            .borrow()
            .entry_by_op_and_checksum(op, checksum)
            .is_some()
    }

    /// Promote the oldest parked request, if any.
    pub fn pop_queued_request(&self) -> Option<P::Request> {
        self.pipeline.borrow_mut().pop_request()
    }

    /// Pop the pipeline head once its op has committed, keeping the prepare
    /// timeout's lifecycle in step.
    ///
    /// The timeout measures the age of the oldest un-acked prepare, so draining
    /// the head has to either stop it (nothing left to retransmit) or restart it
    /// (the next entry becomes the oldest, and it must be timed from now rather
    /// than inheriting the drained entry's elapsed ticks). Arming happens in
    /// `Self::push_prepare_entry`; between the two the invariant is "ticking
    /// iff the pipeline is non-empty".
    pub fn pop_committed_prepare(&self) -> Option<P::Entry> {
        let popped = self.pipeline.borrow_mut().pop();
        if popped.is_some() {
            self.sync_prepare_timeout();
        }
        popped
    }

    /// Drop every in-flight prepare at or above `from_op` and resync the
    /// prepare timeout when any entry is removed.
    pub fn truncate_pipeline_prepares_from(&self, from_op: u64) -> usize {
        let removed = self.pipeline.borrow_mut().truncate_prepares_from(from_op);
        if removed > 0 {
            self.sync_prepare_timeout();
        }
        removed
    }

    /// Drop every in-flight prepare and parked request, and disarm the prepare
    /// timeout with them (a view change re-prepares from the new primary; there
    /// is nothing left here to retransmit).
    pub fn clear_pipeline(&self) {
        self.pipeline.borrow_mut().clear();
        self.timeouts.borrow_mut().stop(TimeoutKind::Prepare);
    }

    /// Re-establish "prepare timeout ticking iff the pipeline is non-empty".
    ///
    /// Stops the timer on an empty pipeline; otherwise restarts it so it times
    /// the current oldest entry from now. Exposed for the plane-side drains that
    /// pop through [`Pipeline`] directly rather than
    /// through [`Self::pop_committed_prepare`].
    pub fn sync_prepare_timeout(&self) {
        let empty = self.pipeline.borrow().is_empty();
        let mut timeouts = self.timeouts.borrow_mut();
        if empty {
            timeouts.stop(TimeoutKind::Prepare);
        } else {
            // `start`, not `reset`: `reset` leaves a timer stopped earlier
            // stopped, so it would never fire. On an already-ticking timer the
            // two are the same call. Same trap `advance_commit_max` documents.
            timeouts.start(TimeoutKind::Prepare);
        }
    }

    /// Push a pre-built [`PipelineEntry`]; start prepare timeout if idle.
    ///
    /// Shared by [`Consensus::pipeline_message`] (no subscriber) and
    /// [`Self::pipeline_message_with_subscriber`] (in-band receiver). The
    /// only difference is whether the entry carries `reply_sender`;
    /// everything else (sim event, timeout, primary assertion) is here.
    pub(super) fn push_prepare_entry(
        &self,
        plane: PlaneKind,
        message: &Message<PrepareHeader>,
        entry: PipelineEntry,
    ) {
        assert!(self.is_primary(), "only primary can pipeline messages");

        let mut pipeline = self.pipeline.borrow_mut();
        pipeline.push(entry);
        let pipeline_depth = pipeline.len();
        drop(pipeline);
        self.pipeline_used.set(true);

        let header = message.header();

        // Atomically advance sequencer + last_prepare_checksum with the
        // push. Without this, a sibling on_request that runs while on_replicate
        // awaits journal.append would project a duplicate op + parent.
        // The late set in on_replicate (metadata/plane.rs / iggy_partition/replication.rs) is
        // backup-only for the same reason: re-setting on primary would rewind
        // past a sibling prepare pipelined during the append await.
        self.sequencer.set_sequence(header.op);
        self.set_last_prepare_checksum(header.checksum);
        self.observe_prepare_timestamp(header.timestamp);

        emit_sim_event(
            SimEventKind::PrepareQueued,
            &PrepareLogEvent {
                replica: ReplicaLogContext::from_consensus(self, plane),
                op: header.op,
                parent_checksum: header.parent,
                prepare_checksum: header.checksum,
                client_id: header.client,
                request_id: header.request,
                operation: header.operation,
                pipeline_depth,
            },
        );

        // Start (not reset) prepare timeout: an already-ticking timer must not
        // be pushed out by every new request. Drives retransmit on missing acks.
        let mut timeouts = self.timeouts.borrow_mut();
        if !timeouts.is_ticking(TimeoutKind::Prepare) {
            timeouts.start(TimeoutKind::Prepare);
        }
    }

    /// Undo the `Self::push_prepare_entry` pre-advance for a prepare whose
    /// journal append failed, so the op it claimed is handed back.
    ///
    /// The pre-advance runs the sequencer ahead of the WAL on purpose, so that a
    /// sibling `on_request` racing the append await cannot project a duplicate op.
    /// The cost is that a failed append leaves the op claimed with nothing durable
    /// behind it: the next prepare chains off a phantom, the WAL takes a permanent
    /// hole at that op, and the divergence rides the handoff bundle out to peers.
    ///
    /// Rolls the sequencer back to `header.op - 1` and the parent chain to
    /// `header.parent`, both of which the header records from the moment it was
    /// projected, and drops the pipeline entry so the reclaimed op is free rather
    /// than colliding with a live entry. Dropping the entry drops its reply
    /// sender, so a waiting client observes `Canceled` instead of hanging until
    /// the request times out.
    ///
    /// The observed prepare timestamp is deliberately NOT rolled back:
    /// [`Self::next_monotonic_timestamp`] only ever needs a lower bound, and
    /// lowering it back could re-stamp a value a peer already observed.
    ///
    /// Runs after an `.await`, so the state it means to unwind may have been
    /// reassigned meanwhile. Four guards prove the pre-advance is still this
    /// prepare's (primaryship, its view, `Normal` status, and a tail matched on
    /// `(op, checksum)`), and only [`PrepareRollback::Unwound`] mutates.
    ///
    /// See [`PrepareRollback`] for the outcomes.
    pub fn rollback_pipelined_prepare(&self, header: &PrepareHeader) -> PrepareRollback {
        if !self.is_primary() {
            return PrepareRollback::NotPreAdvanced;
        }
        // Ahead of the sequencer compare: a view change concluding under the append
        // leaves it able to match `header.op` with a different prepare beneath it.
        if header.view != self.view.get() || !self.is_normal() {
            return PrepareRollback::Superseded {
                view: self.view.get(),
            };
        }
        let sequence = self.sequencer.current_sequence();
        if sequence != header.op {
            return PrepareRollback::Overtaken { sequence };
        }
        // Matched on `(op, checksum)`: an op number alone is not unique across views,
        // and a same-numbered entry belonging to someone else is the whole hazard.
        // A refusal, not a `debug_assert`: the state is reachable from a race rather
        // than a bug here, and asserting would panic debug builds on exactly what
        // release declines to act on.
        let Some(removed) = self
            .pipeline
            .borrow_mut()
            .remove_tail(header.op, header.checksum)
        else {
            return PrepareRollback::TailMismatch;
        };
        drop(removed);
        self.sequencer.set_sequence(header.op.saturating_sub(1));
        self.set_last_prepare_checksum(header.parent);
        // The pop may have emptied the pipeline; the timeout is owned by its edges.
        self.sync_prepare_timeout();
        PrepareRollback::Unwound
    }

    /// Unwind the pipelined suffix from `header.op` through the current
    /// sequencer head when a primary prepare stops before its WAL append
    /// (for example because the superblock does not hold the view state yet).
    ///
    /// Safe only when the caller holds the journal gate and no op at or above
    /// `header.op` has reached the WAL. Every check runs before any mutation;
    /// only [`PrepareRollback::Unwound`] mutates state.
    pub fn rollback_pipelined_from(&self, header: &PrepareHeader) -> PrepareRollback {
        if !self.is_primary() {
            return PrepareRollback::NotPreAdvanced;
        }
        if header.view != self.view.get() || !self.is_normal() {
            return PrepareRollback::Superseded {
                view: self.view.get(),
            };
        }
        let sequence = self.sequencer.current_sequence();
        if sequence < header.op {
            return PrepareRollback::Overtaken { sequence };
        }
        let mut pipeline = self.pipeline.borrow_mut();
        if sequence
            .checked_add(1)
            .is_some_and(|next| pipeline.entry_by_op(next).is_some())
        {
            return PrepareRollback::TailMismatch;
        }
        let mut expected_parent = header.parent;
        for op in header.op..=sequence {
            let Some(entry) = pipeline.entry_by_op(op) else {
                return PrepareRollback::TailMismatch;
            };
            let entry_header = entry.header;
            if entry_header.view != header.view || entry_header.parent != expected_parent {
                return PrepareRollback::TailMismatch;
            }
            if op == header.op && entry_header.checksum != header.checksum {
                return PrepareRollback::TailMismatch;
            }
            expected_parent = entry_header.checksum;
        }
        let mut checksum = expected_parent;
        for op in (header.op..=sequence).rev() {
            let Some(removed) = pipeline.remove_tail(op, checksum) else {
                return PrepareRollback::TailMismatch;
            };
            checksum = removed.header.parent;
        }
        drop(pipeline);
        self.sequencer.set_sequence(header.op.saturating_sub(1));
        self.set_last_prepare_checksum(header.parent);
        self.sync_prepare_timeout();
        PrepareRollback::Unwound
    }

    /// Push `message` with in-band reply subscriber.
    ///
    /// Like [`Consensus::pipeline_message`], but entry is built via
    /// [`PipelineEntry::with_subscriber`]; caller gets a [`Receiver`] that
    /// wakes via `take_reply_sender().send(reply)` from the commit handler
    /// (or `Canceled` on view-change reset / entry drop).
    ///
    /// In-process producers (e.g. `IggyMetadata::submit_register_in_process`)
    /// use this to learn their own prepare's commit without `send_to_client`.
    /// Additive: wire reply still fires (`commit_register`/`commit_reply`),
    /// so wire SDK + in-process awaiter both see the same reply.
    ///
    /// # Panics
    /// If not primary (mirrors [`Consensus::pipeline_message`]).
    pub fn pipeline_message_with_subscriber(
        &self,
        plane: PlaneKind,
        message: &Message<PrepareHeader>,
    ) -> Receiver<Message<ReplyHeader>> {
        let (entry, receiver) = PipelineEntry::with_subscriber(*message.header());
        self.push_prepare_entry(plane, message, entry);
        receiver
    }

    /// [`Self::pipeline_message_with_subscriber`] for a promoted queued
    /// request: adopts the sender the request carried through the request
    /// queue instead of minting a fresh channel, so the awaiter that parked
    /// at enqueue time resolves on this prepare's commit.
    ///
    /// # Panics
    /// If not primary (mirrors [`Consensus::pipeline_message`]).
    pub fn pipeline_message_with_sender(
        &self,
        plane: PlaneKind,
        message: &Message<PrepareHeader>,
        sender: Sender<Message<ReplyHeader>>,
    ) {
        let entry = PipelineEntry::with_sender(*message.header(), sender);
        self.push_prepare_entry(plane, message, entry);
    }

    /// Preserve local admission order when a queued request becomes a prepare.
    ///
    /// # Panics
    /// If not primary, as with other pipeline insertion methods.
    pub fn pipeline_message_with_order(
        &self,
        plane: PlaneKind,
        message: &Message<PrepareHeader>,
        sender: Option<Sender<Message<ReplyHeader>>>,
        order: Option<LocalRequestOrder>,
    ) {
        let mut entry = sender.map_or_else(
            || PipelineEntry::new(*message.header()),
            |sender| PipelineEntry::with_sender(*message.header(), sender),
        );
        entry.local_order = order;
        self.push_prepare_entry(plane, message, entry);
    }

    /// Id of the cluster, stamped on every frame this replica builds.
    #[must_use]
    pub const fn cluster(&self) -> u128 {
        self.cluster
    }

    /// Number of voting members, the length of [`Self::members`].
    #[must_use]
    pub const fn replica_count(&self) -> u8 {
        self.replica_count.get()
    }

    /// Namespace of the group: `METADATA_GROUP`, or the packed id of a
    /// partition.
    #[must_use]
    pub const fn group(&self) -> u64 {
        self.group
    }

    /// Set the partition's metadata creation revision before serving its group.
    pub fn set_partition_incarnation(&self, partition_incarnation: u64) {
        self.partition_incarnation.set(partition_incarnation);
    }

    /// Metadata creation revision of the partition, zero for the metadata
    /// group. See [`Self::set_partition_incarnation`].
    #[must_use]
    pub const fn partition_incarnation(&self) -> u64 {
        self.partition_incarnation.get()
    }

    /// Checksum of the prepare at the sequencer's op, which the next prepare
    /// stamps as its `parent`. Zero for an empty log.
    #[must_use]
    pub const fn last_prepare_checksum(&self) -> u128 {
        self.last_prepare_checksum.get()
    }

    /// Move the hash-chain head of [`Self::last_prepare_checksum`]. Callers
    /// move it together with the sequencer, so both describe one op.
    pub fn set_last_prepare_checksum(&self, checksum: u128) {
        self.last_prepare_checksum.set(checksum);
    }

    /// Primary-stamped prepare timestamp, strictly greater than every value
    /// this primary has stamped or observed (see
    /// [`Self::observe_prepare_timestamp`]). Monotonicity guards `created_at`
    /// ordering against an NTP step backwards.
    ///
    /// Lower bound only. The upper bound (clamping the read to a Marzullo
    /// interval over a peer-clock quorum, and abdicating if the primary cannot
    /// synchronize) is not enforced: Iggy has no peer-clock sync, so a runaway
    /// primary clock can stamp a far-future value. Backups lift their floor to it on observe,
    /// before commit, so even a view-change-truncated prepare poisons
    /// `created_at` cluster-wide and survives view changes. Consensus safety is
    /// unaffected (all replicas agree on the value); only wall-clock-derived
    /// semantics (retention, PAT expiry) skew. An upper bound is unenforceable
    /// at observe time (a backup clamping by its local clock would diverge from
    /// peers); the only sound site is mint, pending the unbuilt peer-clock
    /// subsystem.
    pub fn next_monotonic_timestamp(&self) -> u64 {
        let now = self.clock.realtime().as_micros();
        let prev = self.last_timestamp.get();
        let next = now.max(prev.saturating_add(1));
        // Strict monotonicity, except at prev == u64::MAX (saturating add
        // sticks, stamp repeats): reachable only via a malformed peer stamp
        // (none rejected yet) or year ~586_524. Debug-only; release never panics.
        debug_assert!(
            next > prev,
            "prepare timestamp not strictly monotonic (prev at u64::MAX?): prev={prev} next={next}"
        );
        self.last_timestamp.set(next);
        next
    }

    /// Read-only clock read (microseconds since the Unix epoch). Unlike
    /// [`Self::next_monotonic_timestamp`] it does not advance the floor:
    /// snapshots stamp `created_at` from the same seed-derived clock so a
    /// replayed seed reproduces identical bytes, without consuming the
    /// monotonic sequence.
    #[must_use]
    pub fn clock_realtime_micros(&self) -> u64 {
        self.clock.realtime().as_micros()
    }

    /// Lift the monotonic floor to a prepare timestamp observed from the log:
    /// backups per replicated prepare, recovery for the restored head, pipeline
    /// rebuilds per entry. Without it the floor is per-primary in-memory state,
    /// so a new primary whose clock lags its predecessor would stamp below
    /// committed entries after a view change. Monotone max-merge: idempotent,
    /// order-independent.
    ///
    /// Observed at append (in `on_replicate`), before commit, so a truncated
    /// prepare still raises the floor: the cluster-wide `created_at` blast
    /// radius noted on [`Self::next_monotonic_timestamp`]. Deliberate: observing
    /// at assignment is the conservative floor, and the runaway-clock fix is the
    /// upper peer-clock (Marzullo) window, not narrowing this to the commit
    /// path. Revisit only together.
    pub fn observe_prepare_timestamp(&self, timestamp: u64) {
        if timestamp > self.last_timestamp.get() {
            self.last_timestamp.set(timestamp);
        }
    }
}
