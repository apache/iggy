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
    CONFIGURATION_INSTALLS, CommitAnnouncements, ConfigurationInstallError, ConsensusClock,
    CopyHistory, EntryError, InstalledConfiguration, JoinMode, LEARNER_MEMBER, LocalSequencer,
    PROBE_ATTEMPTS_MAX, PipelineEntry, REPLICAS_MAX, RecoveryView, StateTransferStage, Status,
    ViewRestore, VsrConsensus, VsrRestore,
};
use crate::impls::Sequencer;
use crate::peer_incarnations::PeerIncarnations;
use crate::vsr_timeout::{HeartbeatSchedule, TickClock, TimeoutKind, TimeoutManager};
use crate::{
    Consensus, GroupConfiguration, HistoryCertificate, LearnerSet, Pipeline, RecoveryReply,
    ReplicaSet, VsrState,
};
use bit_set::BitSet;
use message_bus::MessageBus;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::Duration;

impl<B, P> VsrConsensus<B, P>
where
    B: MessageBus + Clone,
    P: Pipeline<Entry = PipelineEntry> + Default,
{
    /// Enter `configuration` at its first `view`, once this replica committed
    /// the source's cut as its last op. Every vote, acknowledgement and
    /// liveness record of the source counts its members, so the target starts
    /// all of them empty. The op frontier, the prepare chain, the timers and
    /// the durable view carry over, so the first persist records the target.
    ///
    /// # Errors
    /// If this node is not a voter of `configuration`, its epoch does not
    /// follow the installed one, an op above the commit point remains, or a
    /// state transfer still installs.
    pub fn enter_configuration(
        &mut self,
        configuration: GroupConfiguration,
        view: u32,
    ) -> Result<(), EntryError> {
        self.enter_configuration_in_place(configuration, view)
    }

    /// [`Self::enter_configuration`] through a shared reference, for a group
    /// that others hold, such as the metadata group.
    ///
    /// # Errors
    /// As [`Self::enter_configuration`].
    pub fn enter_configuration_in_place(
        &self,
        configuration: GroupConfiguration,
        view: u32,
    ) -> Result<(), EntryError> {
        let node = self.node_id();
        let Some(replica) = configuration.members().member(node) else {
            return Err(EntryError::NotInGroup { node });
        };
        let recovering = self.is_storage_recovering() || self.entry_fenced();
        self.replace_configuration(&configuration, LearnerSet::EMPTY, replica, view)?;
        self.init();
        if recovering {
            if self.replica_count() == 1 {
                // The committed cut is the sole voter's head. No other
                // voter can answer a probe in this configuration.
                self.storage_recovery_head
                    .set(Some(self.sequencer.current_sequence()));
            } else {
                self.require_recovery_view();
            }
        }
        Ok(())
    }

    /// Follow `configuration` as the learner this replica is, once it
    /// committed the source's cut as its last op. It stays without a vote and
    /// waits for the `StartView` of a target primary, as a restarted learner
    /// does.
    ///
    /// # Errors
    /// If this replica is no learner or `configuration` gives it a vote, its
    /// epoch does not follow the installed one, an op above the commit point
    /// remains, or a state transfer still installs.
    pub fn follow_configuration_in_place(
        &self,
        configuration: GroupConfiguration,
        view: u32,
    ) -> Result<(), EntryError> {
        let node = self.node_id();
        let learners = self
            .learners()
            .learner(node)
            .filter(|_| self.is_learner())
            .and_then(|own| LearnerSet::new(&configuration.members(), &[*own]).ok())
            .ok_or(EntryError::NotInGroup { node })?;
        let fenced = self.entry_fenced();
        self.replace_configuration(&configuration, learners, LEARNER_MEMBER, view)?;
        self.entry_fenced.set(fenced);
        self.begin_state_transfer_await();
        Ok(())
    }

    /// Replace the group with `configuration` at `view`, in which this node
    /// holds the member index `replica`.
    fn replace_configuration(
        &self,
        configuration: &GroupConfiguration,
        learners: LearnerSet,
        replica: u8,
        view: u32,
    ) -> Result<(), EntryError> {
        let node = self.node_id();
        let installed = self.configuration_epoch();
        let target = u64::from(configuration.epoch());
        if target <= installed {
            return Err(EntryError::Epoch { installed, target });
        }
        let op = self.sequencer.current_sequence();
        let commit = self.commit_min.get();
        if commit != op || !self.pipeline.borrow().is_empty() {
            return Err(EntryError::Uncommitted { commit, op });
        }
        // An install publishes its history before its last writes, and then
        // ends the transfer that an entry in between would have reset.
        if self.state_transfer_stage.get() == StateTransferStage::Installing {
            return Err(EntryError::Installing);
        }
        let pipeline = std::mem::take(&mut *self.pipeline.borrow_mut());
        let mut entered = Self::with_member_index(
            self.cluster,
            replica,
            configuration.members(),
            self.group,
            self.message_bus.clone(),
            pipeline,
            self.clock.clone(),
        );
        std::mem::swap(
            &mut *entered.timeouts.borrow_mut(),
            &mut *self.timeouts.borrow_mut(),
        );
        {
            let mut timeouts = entered.timeouts.borrow_mut();
            for kind in [
                TimeoutKind::Prepare,
                TimeoutKind::CommitMessage,
                TimeoutKind::CheckQuorum,
                TimeoutKind::NormalHeartbeat,
                TimeoutKind::StartViewChangeMessage,
                TimeoutKind::ViewChangeStatus,
                TimeoutKind::DoViewChangeMessage,
                TimeoutKind::RequestStartViewMessage,
            ] {
                timeouts.stop(kind);
            }
        }
        entered
            .heartbeat_schedule
            .set(self.heartbeat_schedule.get());
        entered
            .probe_attempts_max
            .set(self.probe_attempts_max.get());
        entered
            .recovery_election_allowed
            .set(self.recovery_election_allowed.get());
        entered
            .partition_incarnation
            .set(self.partition_incarnation.get());
        entered.incarnation.set(self.incarnation.get());
        entered
            .storage_recovery_head
            .set(self.storage_recovery_head());
        entered.commit_min.set(op);
        entered.commit_max.set(op);
        entered.sequencer.set_sequence(op);
        entered.last_timestamp.set(self.last_timestamp.get());
        entered
            .last_prepare_checksum
            .set(self.last_prepare_checksum.get());
        entered.configuration_epoch.set(target);
        // Entering a strictly newer epoch has no prior votes in `target`, so a
        // source view above `view` does not invalidate this entry. Leaving the
        // durable epoch at `installed` forces a superblock write before any
        // vote or acknowledgement leaves in `target`.
        entered.configuration_epoch_durable.set(installed);
        entered.view_durable.set(0);
        entered.log_view_durable.set(0);
        self.carry_retirements(&entered);
        *entered.loopback_notifier.get_mut() = self.loopback_notifier.borrow_mut().take();
        *entered.loopback_queue.get_mut() = std::mem::take(&mut *self.loopback_queue.borrow_mut());
        *entered.installed.get_mut() = Some(Box::new(InstalledConfiguration {
            configuration: *configuration,
            learners,
            entry_view: Some(view),
            installed_at: CONFIGURATION_INSTALLS.fetch_add(1, Ordering::SeqCst) + 1,
            node,
        }));
        entered.set_view(view);
        entered.log_view.set(view);
        entered.view_start_head.set(op);
        self.adopt(entered);
        Ok(())
    }

    /// Copy what this boot knows about retirements into `entered`. The probe in
    /// the target epoch speaks for this boot too: it still asks to retire the
    /// lost nodes, and still says the store began empty.
    fn carry_retirements(&self, entered: &Self) {
        entered.retired_nodes.set(self.retired_nodes.get());
        entered
            .retirement_requests
            .set(self.retirement_requests.get());
        entered.storage_empty.set(self.storage_empty.get());
    }

    /// Take every value of `entered`, a group built from this one, in place,
    /// so holders of a shared reference see the entered group. The
    /// destructuring names every field, so a new one fails to compile here
    /// until it is carried over.
    #[expect(
        clippy::too_many_lines,
        unused_results,
        reason = "adopting a group exhaustively replaces its fields and discards their previous values"
    )]
    fn adopt(&self, entered: Self) {
        let Self {
            cluster,
            replica,
            replica_count,
            members,
            installed,
            group,
            partition_incarnation,
            view,
            log_view,
            configuration_epoch,
            configuration_epoch_durable,
            view_durable,
            log_view_durable,
            incarnation,
            recovery_barrier,
            recovery_deadline,
            view_start_head,
            ceded_primaryship,
            status,
            state_transfer_stage,
            observed_newer_view,
            observed_primary,
            commit_min,
            commit_max,
            sequencer,
            last_timestamp,
            last_prepare_checksum,
            pipeline,
            pipeline_used,
            prepare_queue_max,
            message_bus,
            loopback_queue,
            loopback_notifier,
            start_view_change_from_all_replicas,
            start_view_change_view,
            probe_attempts,
            probe_attempts_max,
            recovery_election_allowed,
            recovered_log_complete,
            rejoined_on_recovered_log,
            probing_acknowledged_log,
            untrusted_log,
            untrusted_view_change_timeouts,
            storage_recovering,
            storage_recovering_durable,
            recovery_view,
            entry_fenced,
            storage_recovery_head,
            peer_incarnations,
            history,
            roster_holds_no_history,
            unrecorded_votes,
            gone_votes,
            unrecorded_peers,
            retirement_requests,
            retired_nodes,
            storage_empty,
            reregistered,
            vote_view,
            local_dvc_suffix,
            journal_mutations,
            pending_view_log,
            adopted_view,
            adopted_view_dirty,
            view_log_unproven,
            log_view_proven,
            view_log_merged,
            view_log_merge_uncertified,
            view_log_unproven_through,
            view_log_missing_op,
            history_certificate,
            history_certificate_durable,
            do_view_change_from_all_replicas,
            do_view_change_quorum,
            merge_deadlocked,
            sent_own_start_view_change,
            sent_own_do_view_change,
            timeouts,
            heartbeat_watermark,
            heartbeats_sent,
            quorum_evidence,
            quorum_window_started_micros,
            quorum_lease_established,
            heartbeat_schedule,
            heartbeat_due,
            heartbeat_requested,
            group_idle,
            heartbeat_activity,
            eager_commit,
            commit_announcements,
            member_unreachable,
            replication,
            applied_log_contradictions,
            applied_log_contradictions_taken,
            contradiction_reported_view,
            clock,
        } = entered;
        debug_assert_eq!(self.cluster, cluster, "an entered group keeps its cluster");
        self.replica.replace(replica.into_inner());
        self.replica_count.replace(replica_count.into_inner());
        self.members.replace(members.into_inner());
        self.installed.replace(installed.into_inner());
        debug_assert_eq!(self.group, group, "an entered group keeps its group");
        self.partition_incarnation
            .replace(partition_incarnation.into_inner());
        self.view.replace(view.into_inner());
        self.log_view.replace(log_view.into_inner());
        self.configuration_epoch
            .replace(configuration_epoch.into_inner());
        self.configuration_epoch_durable
            .replace(configuration_epoch_durable.into_inner());
        self.view_durable.replace(view_durable.into_inner());
        self.log_view_durable.replace(log_view_durable.into_inner());
        self.incarnation.replace(incarnation.into_inner());
        self.recovery_barrier.replace(recovery_barrier.into_inner());
        self.recovery_deadline
            .replace(recovery_deadline.into_inner());
        self.view_start_head.replace(view_start_head.into_inner());
        self.ceded_primaryship
            .replace(ceded_primaryship.into_inner());
        self.status.replace(status.into_inner());
        self.state_transfer_stage
            .replace(state_transfer_stage.into_inner());
        self.observed_newer_view
            .replace(observed_newer_view.into_inner());
        self.observed_primary.replace(observed_primary.into_inner());
        self.commit_min.replace(commit_min.into_inner());
        self.commit_max.replace(commit_max.into_inner());
        self.sequencer.set_sequence(sequencer.current_sequence());
        self.last_timestamp.replace(last_timestamp.into_inner());
        self.last_prepare_checksum
            .replace(last_prepare_checksum.into_inner());
        self.pipeline.replace(pipeline.into_inner());
        self.pipeline_used.replace(pipeline_used.into_inner());
        debug_assert_eq!(
            self.prepare_queue_max, prepare_queue_max,
            "an entered group keeps its prepare_queue_max"
        );
        drop(message_bus);
        self.loopback_queue.replace(loopback_queue.into_inner());
        self.loopback_notifier
            .replace(loopback_notifier.into_inner());
        self.start_view_change_from_all_replicas
            .replace(start_view_change_from_all_replicas.into_inner());
        self.start_view_change_view
            .replace(start_view_change_view.into_inner());
        self.probe_attempts.replace(probe_attempts.into_inner());
        self.probe_attempts_max
            .replace(probe_attempts_max.into_inner());
        self.recovery_election_allowed
            .replace(recovery_election_allowed.into_inner());
        self.recovered_log_complete
            .replace(recovered_log_complete.into_inner());
        self.rejoined_on_recovered_log
            .replace(rejoined_on_recovered_log.into_inner());
        self.probing_acknowledged_log
            .replace(probing_acknowledged_log.into_inner());
        self.untrusted_log.replace(untrusted_log.into_inner());
        self.untrusted_view_change_timeouts
            .replace(untrusted_view_change_timeouts.into_inner());
        self.storage_recovering
            .replace(storage_recovering.into_inner());
        self.storage_recovering_durable
            .replace(storage_recovering_durable.into_inner());
        self.recovery_view.replace(recovery_view.into_inner());
        self.entry_fenced.replace(entry_fenced.into_inner());
        self.storage_recovery_head
            .replace(storage_recovery_head.into_inner());
        self.peer_incarnations
            .replace(peer_incarnations.into_inner());
        self.history.replace(history.into_inner());
        self.roster_holds_no_history
            .replace(roster_holds_no_history.into_inner());
        self.unrecorded_votes.replace(unrecorded_votes.into_inner());
        self.gone_votes.replace(gone_votes.into_inner());
        self.unrecorded_peers.replace(unrecorded_peers.into_inner());
        self.retirement_requests
            .replace(retirement_requests.into_inner());
        self.retired_nodes.replace(retired_nodes.into_inner());
        self.storage_empty.replace(storage_empty.into_inner());
        self.reregistered.replace(reregistered.into_inner());
        self.vote_view.replace(vote_view.into_inner());
        self.local_dvc_suffix.replace(local_dvc_suffix.into_inner());
        self.journal_mutations
            .replace(journal_mutations.into_inner());
        self.pending_view_log.replace(pending_view_log.into_inner());
        self.adopted_view.replace(adopted_view.into_inner());
        self.adopted_view_dirty
            .replace(adopted_view_dirty.into_inner());
        self.view_log_unproven
            .replace(view_log_unproven.into_inner());
        self.log_view_proven.replace(log_view_proven.into_inner());
        self.view_log_merged.replace(view_log_merged.into_inner());
        self.view_log_merge_uncertified
            .replace(view_log_merge_uncertified.into_inner());
        self.view_log_unproven_through
            .replace(view_log_unproven_through.into_inner());
        self.view_log_missing_op
            .replace(view_log_missing_op.into_inner());
        self.history_certificate
            .replace(history_certificate.into_inner());
        self.history_certificate_durable
            .replace(history_certificate_durable.into_inner());
        self.do_view_change_from_all_replicas
            .replace(do_view_change_from_all_replicas.into_inner());
        self.do_view_change_quorum
            .replace(do_view_change_quorum.into_inner());
        self.merge_deadlocked.replace(merge_deadlocked.into_inner());
        self.sent_own_start_view_change
            .replace(sent_own_start_view_change.into_inner());
        self.sent_own_do_view_change
            .replace(sent_own_do_view_change.into_inner());
        self.timeouts.replace(timeouts.into_inner());
        self.heartbeat_watermark
            .replace(heartbeat_watermark.into_inner());
        self.heartbeats_sent.replace(heartbeats_sent.into_inner());
        self.quorum_evidence.replace(quorum_evidence.into_inner());
        self.quorum_window_started_micros
            .replace(quorum_window_started_micros.into_inner());
        self.quorum_lease_established
            .replace(quorum_lease_established.into_inner());
        self.heartbeat_schedule
            .replace(heartbeat_schedule.into_inner());
        self.heartbeat_due.replace(heartbeat_due.into_inner());
        self.heartbeat_requested
            .replace(heartbeat_requested.into_inner());
        self.group_idle.replace(group_idle.into_inner());
        self.heartbeat_activity
            .replace(heartbeat_activity.into_inner());
        self.eager_commit.replace(eager_commit.into_inner());
        self.commit_announcements
            .replace(commit_announcements.into_inner());
        self.member_unreachable
            .replace(member_unreachable.into_inner());
        self.replication.replace(replication.into_inner());
        self.applied_log_contradictions
            .replace(applied_log_contradictions.into_inner());
        self.applied_log_contradictions_taken
            .replace(applied_log_contradictions_taken.into_inner());
        self.contradiction_reported_view
            .replace(contradiction_reported_view.into_inner());
        drop(clock);
    }
}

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
        consensus.restore_timers_and_view(&restore);
        consensus.join(restore.join);
        consensus
    }

    /// [`Self::restored`] for a voter of `configuration`, whose epoch every
    /// frame of the group then carries.
    ///
    /// # Errors
    /// If `self_node` is not a voter of `configuration`, or a learner is.
    #[expect(
        clippy::too_many_arguments,
        reason = "the voter constructor binds a complete group configuration and its runtime dependencies"
    )]
    pub fn restored_voter(
        cluster: u128,
        self_node: u8,
        configuration: GroupConfiguration,
        learners: LearnerSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        restore: VsrRestore<'_>,
    ) -> Result<Self, ConfigurationInstallError> {
        let mut consensus = Self::voter(
            cluster,
            self_node,
            configuration,
            learners,
            group,
            message_bus,
            pipeline,
            ConsensusClock::system(),
        )?;
        consensus.restore_timers_and_view(&restore);
        consensus.join(restore.join);
        Ok(consensus)
    }

    /// [`Self::restored`] for one of `learners`. It ignores `restore.join` and
    /// stays `Recovering` until it adopts the `StartView` of a primary.
    ///
    /// # Errors
    /// If `self_node` is not one of `learners`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the server boot path calls it; the arguments are those of `restored` plus the \
                  learner configuration"
    )]
    pub fn restored_learner(
        cluster: u128,
        self_node: u8,
        configuration: GroupConfiguration,
        learners: LearnerSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        restore: VsrRestore<'_>,
    ) -> Result<Self, ConfigurationInstallError> {
        let mut consensus = Self::learner(
            cluster,
            self_node,
            configuration,
            learners,
            group,
            message_bus,
            pipeline,
            ConsensusClock::system(),
        )?;
        consensus.restore_timers_and_view(&restore);
        consensus.begin_state_transfer_await();
        Ok(consensus)
    }

    fn restore_timers_and_view(&mut self, restore: &VsrRestore<'_>) {
        let timers = restore.timers;
        self.set_heartbeat_schedule(timers.heartbeat);
        self.set_prepare_ticks(timers.prepare_ticks);
        self.set_view_change_retransmit_ticks(timers.view_change_retransmit_ticks);
        self.set_view_change_status_ticks(timers.view_change_status_ticks);
        self.set_request_start_view_ticks(timers.request_start_view_ticks);
        self.set_probe_attempts_max(timers.probe_attempts_max);
        if let Some(incarnation) = restore.incarnation {
            self.set_incarnation(incarnation);
        }
        self.restore_view(ViewRestore {
            durable_view: restore.durable_view,
            view_fallback: restore.view_fallback,
            seed_view: restore.seed_view,
        });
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
                    target: "consensus::impls",
                    group,
                    view,
                    log_view,
                    installed_view,
                    "restored group view from its superblock"
                );
            } else {
                tracing::debug!(
                    target: "consensus::impls",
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
                target: "consensus::impls",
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
    #[expect(
        clippy::panic,
        reason = "callers build `members` from the placement of this node; a replica outside its \
                  own group would act under another node's member index"
    )]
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
        Self::with_member_index(
            cluster,
            replica,
            members,
            group,
            message_bus,
            pipeline,
            clock,
        )
    }

    /// A group this node copies as one of `learners`. It holds no member index,
    /// so it never votes, acknowledges, reports an absent prepare or leads.
    ///
    /// # Errors
    /// If `self_node` is not one of `learners`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the shard calls it; the arguments are those of `with_members` plus the learner \
                  configuration"
    )]
    pub fn learner(
        cluster: u128,
        self_node: u8,
        configuration: GroupConfiguration,
        learners: LearnerSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        clock: ConsensusClock,
    ) -> Result<Self, ConfigurationInstallError> {
        Self::check_learner_roles(configuration.members(), &learners)?;
        if learners.learner(self_node).is_none() {
            return Err(ConfigurationInstallError::NotInGroup { node: self_node });
        }
        let mut consensus = Self::with_member_index(
            cluster,
            LEARNER_MEMBER,
            configuration.members(),
            group,
            message_bus,
            pipeline,
            clock,
        );
        consensus
            .configuration_epoch
            .set(u64::from(configuration.epoch()));
        *consensus.installed.get_mut() = Some(Box::new(InstalledConfiguration {
            configuration,
            learners,
            entry_view: None,
            installed_at: CONFIGURATION_INSTALLS.fetch_add(1, Ordering::SeqCst) + 1,
            node: self_node,
        }));
        Ok(consensus)
    }

    /// A group this node votes in as a member of `configuration`.
    ///
    /// # Errors
    /// If `self_node` is not a voter of `configuration`, or a learner is.
    #[expect(
        clippy::too_many_arguments,
        reason = "the voter constructor binds a complete group configuration and its runtime dependencies"
    )]
    pub fn voter(
        cluster: u128,
        self_node: u8,
        configuration: GroupConfiguration,
        learners: LearnerSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        clock: ConsensusClock,
    ) -> Result<Self, ConfigurationInstallError> {
        Self::check_learner_roles(configuration.members(), &learners)?;
        let Some(replica) = configuration.members().member(self_node) else {
            return Err(ConfigurationInstallError::NotInGroup { node: self_node });
        };
        let mut consensus = Self::with_member_index(
            cluster,
            replica,
            configuration.members(),
            group,
            message_bus,
            pipeline,
            clock,
        );
        consensus
            .configuration_epoch
            .set(u64::from(configuration.epoch()));
        *consensus.installed.get_mut() = Some(Box::new(InstalledConfiguration {
            configuration,
            learners,
            entry_view: None,
            installed_at: CONFIGURATION_INSTALLS.fetch_add(1, Ordering::SeqCst) + 1,
            node: self_node,
        }));
        Ok(consensus)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one struct literal that names every field of `VsrConsensus`"
    )]
    fn with_member_index(
        cluster: u128,
        replica: u8,
        members: ReplicaSet,
        group: u64,
        message_bus: B,
        pipeline: P,
        clock: ConsensusClock,
    ) -> Self {
        let replica_count = members.len();
        Self::assert_group(group);
        let prepare_queue_max = pipeline.prepare_queue_max();
        // A metadata replica with no history holds view 0's empty log until boot
        // restores what recovery decided. Partitions keep no certificate.
        let empty_history = (group == METADATA_GROUP).then_some(HistoryCertificate::new(0, 0, 0));
        Self {
            cluster,
            replica: Cell::new(replica),
            replica_count: Cell::new(replica_count),
            members: Cell::new(members),
            installed: RefCell::new(None),
            group,
            view: Cell::new(0),
            log_view: Cell::new(0),
            configuration_epoch: Cell::new(0),
            configuration_epoch_durable: Cell::new(0),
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
            quorum_window_started_micros: Cell::new(message_bus.monotonic_micros()),
            message_bus,
            loopback_queue: RefCell::new(VecDeque::new()),
            loopback_notifier: RefCell::new(None),
            start_view_change_from_all_replicas: RefCell::new(BitSet::with_capacity(REPLICAS_MAX)),
            start_view_change_view: Cell::new(0),
            probe_attempts: Cell::new(0),
            probe_attempts_max: Cell::new(PROBE_ATTEMPTS_MAX),
            recovery_election_allowed: Cell::new(true),
            recovered_log_complete: Cell::new(true),
            rejoined_on_recovered_log: Cell::new(false),
            probing_acknowledged_log: Cell::new(false),
            untrusted_log: Cell::new(false),
            untrusted_view_change_timeouts: Cell::new(0),
            storage_recovering: Cell::new(false),
            storage_recovering_durable: Cell::new(false),
            recovery_view: RefCell::new(None),
            entry_fenced: Cell::new(false),
            storage_recovery_head: Cell::new(None),
            peer_incarnations: RefCell::new(PeerIncarnations::new(replica_count)),
            history: Cell::new(CopyHistory::Recorded),
            roster_holds_no_history: Cell::new(false),
            unrecorded_votes: Cell::new(0),
            gone_votes: Cell::new(0),
            unrecorded_peers: Cell::new(0),
            retirement_requests: Cell::new(0),
            retired_nodes: Cell::new(0),
            storage_empty: Cell::new(false),
            reregistered: Cell::new(0),
            vote_view: Cell::new(0),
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
            merge_deadlocked: Cell::new(false),
            sent_own_start_view_change: Cell::new(false),
            sent_own_do_view_change: Cell::new(false),
            timeouts: RefCell::new(TimeoutManager::new(TickClock::default())),
            heartbeat_watermark: Cell::new((0, 0)),
            heartbeats_sent: RefCell::new(VecDeque::new()),
            quorum_evidence: RefCell::new(vec![None; usize::from(replica_count)].into()),
            quorum_lease_established: Cell::new(false),
            heartbeat_schedule: Cell::new(HeartbeatSchedule::default()),
            heartbeat_due: Cell::new(false),
            heartbeat_requested: Cell::new(false),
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

    fn assert_group(group: u64) {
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

    /// The Commit heartbeat schedule that [`Self::set_heartbeat_schedule`] set.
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

    /// The interval between two `RequestStartView` sends of this group, in ticks.
    #[must_use]
    pub fn request_start_view_ticks(&self) -> u64 {
        self.timeouts.borrow().request_start_view_ticks()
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

    /// Allow or forbid a recovering replica to elect after its view probes
    /// all go unanswered. See [`Self::recovery_election_allowed`].
    pub fn set_recovery_election_allowed(&self, allowed: bool) {
        self.recovery_election_allowed.set(allowed);
    }

    /// Whether a recovering replica may elect once its view probes all go
    /// unanswered, as after a full-cluster restart where nobody can answer.
    #[must_use]
    pub const fn recovery_election_allowed(&self) -> bool {
        self.recovery_election_allowed.get()
    }

    /// Whether a view probe nobody answered may fall back to an election. A
    /// fenced metadata replica may: its untrusted votes nack nothing, and
    /// metadata casts no empty vote, so fenced peers could never elect without it.
    pub(super) const fn may_elect_after_unanswered_probe(&self) -> bool {
        self.recovery_election_allowed.get()
            || (self.group == METADATA_GROUP && self.storage_recovering.get())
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

    /// See [`Self::set_recovered_log_complete`].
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

    /// Mark this replica as one that may have acknowledged prepares its
    /// storage no longer holds. Until its journal holds every op of a view it
    /// is normal in, its `DoViewChange` is untrusted, so the merge reads none
    /// of its entries as a nack.
    pub fn begin_storage_recovery(&self) {
        self.storage_recovering.set(true);
    }

    /// This boot's recovery view. Boxed: only a restarted replica holds one,
    /// and only until its view binds, while every partition carries the field.
    pub(super) fn recovery_view(&self) -> Option<RecoveryView> {
        self.recovery_view.borrow().as_deref().copied()
    }

    fn set_recovery_view(&self, view: Option<RecoveryView>) {
        *self.recovery_view.borrow_mut() = view.map(Box::new);
    }

    /// Fence a restarted copy: begin storage recovery and probe for the view
    /// until every other voter answered this boot. Clears the head a finished
    /// recovery recorded.
    /// A learner casts no vote, so it waits for no bound view.
    pub fn require_recovery_view(&self) {
        if self.is_learner() {
            return;
        }
        self.begin_storage_recovery();
        self.set_recovery_view(Some(RecoveryView::default()));
        self.storage_recovery_head.set(None);
        self.begin_view_probe();
    }

    /// This learner's disk may be an old copy of one that already voted, so it
    /// enters its first configuration as a voter that
    /// [`Self::require_recovery_view`] fences.
    pub fn fence_entry(&self) {
        if self.is_learner() {
            self.entry_fenced.set(true);
        }
    }

    /// Whether [`Self::fence_entry`] holds for this learner.
    #[must_use]
    pub const fn entry_fenced(&self) -> bool {
        self.entry_fenced.get()
    }

    /// The log head at which the last storage recovery finished, `None` before
    /// one finished. A view that truncates the log below it lowers it.
    #[must_use]
    pub const fn storage_recovery_head(&self) -> Option<u64> {
        self.storage_recovery_head.get()
    }

    pub(super) fn finish_storage_recovery(&self, head: u64) {
        if self.storage_recovering.replace(false) {
            self.storage_recovery_head.set(Some(head));
        }
        self.set_recovery_view(None);
    }

    /// The view last made durable, and whether storage recovery is over.
    #[must_use]
    pub const fn durable_recovery_view(&self) -> (u32, bool) {
        (self.view_durable.get(), !self.is_storage_recovering())
    }

    /// Whether this boot's recovery probe still waits for answers before its
    /// view binds. See [`Self::require_recovery_view`].
    #[must_use]
    pub fn awaits_recovery_view(&self) -> bool {
        self.recovery_view().is_some_and(|view| !view.established)
    }

    /// Send the next probe or `RequestStartView` at the next tick, whatever
    /// interval or backoff the timeout ran.
    pub(crate) fn request_start_view_at_next_tick(&self) {
        self.timeouts
            .borrow_mut()
            .start_with(TimeoutKind::RequestStartViewMessage, 0);
    }

    /// The members whose answer this boot's recovery probe still waits for, as
    /// a bitmask of member indexes. Zero once the view is bound.
    #[must_use]
    pub fn recovery_view_awaited(&self) -> u32 {
        let Some(recovery) = self.recovery_view().filter(|view| !view.established) else {
            return 0;
        };
        self.recovery_roster_others() & !recovery.responders & !self.waived_members(&recovery)
    }

    /// The members this boot's recovery probe goes to: those it still waits
    /// for, and every responder that this node has not retired while the
    /// answers on record do not cover a node this node retired and still waits
    /// for. A newer answer can name that retirement.
    #[must_use]
    pub fn recovery_probe_targets(&self) -> u32 {
        let Some(recovery) = self.recovery_view().filter(|view| !view.established) else {
            return 0;
        };
        let awaited = self.recovery_view_awaited();
        let retired_awaited = self.retired_nodes.get() & self.nodes_of_members(awaited);
        let live = self.unretired_responders(&recovery);
        if live & !recovery.retired_round != 0 || retired_awaited & !recovery.retired_reports != 0 {
            return awaited | live;
        }
        awaited
    }

    /// Count one reply to this boot's probe. The view is bound once every other
    /// voter answered, as only a voter that registered this boot refuses the
    /// votes of an earlier life, or is a node this node and every responder
    /// retired as lost, which no live voter hears from again.
    pub(crate) fn record_recovery_view(&self, reply: RecoveryReply) {
        let RecoveryReply {
            member,
            view,
            trusted,
            history,
            unserved,
            retired,
        } = reply;
        self.note_history_evidence(member, unserved);
        let Some(mut recovery) = self.recovery_view() else {
            return;
        };
        if recovery.established {
            return;
        }
        let bit = 1u32 << member;
        if retired & self.nodes_of_members(1 << self.replica.get()) != 0 {
            recovery.retired_by |= bit;
            self.set_recovery_view(Some(recovery));
            return;
        }
        recovery.retired_by &= !bit;
        // It is asked again until it retired every requested node that has not answered itself.
        let requested = self.retirement_requests.get()
            & self.nodes_of_members(self.recovery_roster_others() & !(recovery.responders | bit));
        if requested & !retired != 0 {
            self.set_recovery_view(Some(recovery));
            return;
        }
        if recovery.retired_round & bit != 0
            && retired & self.retired_nodes.get() & !recovery.retired_reports != 0
        {
            recovery.retired_round = 0;
        }
        recovery.retired_reports = if recovery.retired_round == 0 {
            retired
        } else {
            recovery.retired_reports & retired
        };
        recovery.retired_round |= bit;
        recovery.responders |= bit;
        if trusted {
            recovery.trusted |= bit;
        }
        if history == CopyHistory::Recorded {
            recovery.held |= bit;
        } else if history == CopyHistory::Gone {
            recovery.gone |= bit;
        }
        recovery.highest = recovery.highest.max(view);
        self.bind_answered_recovery_view(&mut recovery);
        self.set_recovery_view(Some(recovery));
    }

    /// Publish the nodes this node durably retired as lost, and bind a recovery
    /// view that their retirement leaves answered.
    pub fn note_retired_nodes(&self, nodes: u32) {
        let previous = self.retired_nodes.replace(nodes);
        // A learner seats no votes and binds no recovery view.
        if previous == nodes || self.is_learner() {
            return;
        }
        // `merge_quorums` stops waiting for a retired voter, so a vote it seated
        // before its retirement would stand in for a voter that can still report.
        let retired = self.members_of_nodes(nodes & !previous) & self.recovery_roster_others();
        for member in (0..self.replica_count.get()).filter(|member| retired & (1 << member) != 0) {
            self.drop_votes_of(member);
        }
        if let Some(mut recovery) = self.recovery_view().filter(|view| !view.established) {
            // Answers from before this retirement cannot vouch for it.
            if nodes & !previous & !recovery.retired_reports != 0 {
                recovery.retired_round = 0;
            }
            self.bind_answered_recovery_view(&mut recovery);
            self.set_recovery_view(Some(recovery));
        }
    }

    /// Ask the other voters to retire `nodes` as lost before this boot's view binds.
    pub fn set_retirement_requests(&self, nodes: u32) {
        self.retirement_requests.set(nodes);
    }

    /// The nodes this boot asks the other voters to retire as lost, a node
    /// bitmask. See [`Self::set_retirement_requests`].
    #[must_use]
    pub const fn retirement_requests(&self) -> u32 {
        self.retirement_requests.get()
    }

    /// The nodes this node durably retired as lost, a node bitmask.
    #[must_use]
    pub const fn retired_nodes(&self) -> u32 {
        self.retired_nodes.get()
    }

    /// Whether this boot's metadata store held nothing. See
    /// [`Self::set_storage_empty`].
    #[must_use]
    pub const fn storage_empty(&self) -> bool {
        self.storage_empty.get()
    }

    /// Mark this boot's metadata store as empty, which lets a peer lift a retirement of this node.
    pub fn set_storage_empty(&self, empty: bool) {
        self.storage_empty.set(empty);
    }

    /// The members whose latest answer to this boot's probe said they retired this node.
    #[must_use]
    pub fn retired_by(&self) -> u32 {
        self.recovery_view()
            .filter(|view| !view.established)
            .map_or(0, |view| view.retired_by)
    }

    fn bind_answered_recovery_view(&self, recovery: &mut RecoveryView) {
        let waived = self.waived_members(recovery);
        if recovery.responders == 0 || recovery.responders | waived != self.recovery_roster_others()
        {
            return;
        }
        recovery.established = true;
        tracing::info!(
            replica = self.replica.get(),
            namespace_raw = self.group,
            "Every other voter answered the recovery probe of this boot, so its view is bound."
        );
        // The durable view of this replica floors the bound, so a `StartView` of
        // that view must echo this boot's incarnation too: one sent before the
        // restart can name a head below an op this replica acknowledged.
        recovery.highest = recovery.highest.max(self.view());
        self.view.set(recovery.highest);
        self.start_view_change_view.set(self.view());
        self.probe_attempts.set(0);
        // The view is bound, so ask its primary at once, not one interval later.
        self.request_start_view_at_next_tick();
        if waived != 0 {
            let nodes: Vec<u8> = (0..self.replica_count.get())
                .filter(|member| waived & (1 << member) != 0)
                .map(|member| self.member_node(member))
                .collect();
            for member in (0..self.replica_count.get()).filter(|member| waived & (1 << member) != 0)
            {
                self.note_history_evidence(member, true);
            }
            tracing::warn!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                "Group {} binds view {} without nodes {nodes:?}, which this node and every \
                 other voter retired as lost.",
                self.group,
                self.view.get()
            );
        }
        // An acknowledged op had a replication quorum of holders. A copy
        // gone from its disk held one only before a storage fault, and one
        // fault leaves no second holder among the copies never built. A
        // retired voter's copy is out of reach, so it counts as gone.
        let gone =
            (recovery.gone | waived).count_ones() as usize + usize::from(self.history_gone());
        if self.group != METADATA_GROUP
            && recovery.held == 0
            && !self.holds_history_record()
            && gone < self.quorum_replication()
        {
            tracing::info!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                "No voter of partition group {} holds a record of it: electing it fresh.",
                self.group
            );
            self.recovery_election_allowed.set(true);
            self.roster_holds_no_history.set(true);
        }
    }

    /// Every member but this one. A learner holds no member index, so for it
    /// that is every member.
    pub(super) fn recovery_roster_others(&self) -> u32 {
        let roster = u32::try_from((1u64 << self.replica_count.get()) - 1).unwrap_or(u32::MAX);
        roster & !1u32.checked_shl(u32::from(self.replica.get())).unwrap_or(0)
    }

    /// The members that have not answered and that this node and every
    /// responder retired as lost.
    pub(super) fn waived_members(&self, recovery: &RecoveryView) -> u32 {
        // A responder outside the round answered before a retirement it may have
        // made since, so nothing is waived until it answers again. A responder
        // that this node retired since then never answers again, and its node
        // is one of the retired, so the round goes on without it.
        let live = self.unretired_responders(recovery);
        if live == 0 || live & !recovery.retired_round != 0 {
            return 0;
        }
        self.members_of_nodes(self.retired_nodes.get() & recovery.retired_reports)
            & self.recovery_roster_others()
            & !recovery.responders
    }

    /// The responders whose node this node has not retired as lost.
    fn unretired_responders(&self, recovery: &RecoveryView) -> u32 {
        recovery.responders & !self.members_of_nodes(self.retired_nodes.get())
    }

    /// The members whose node is in the node bitmask `nodes`.
    pub(super) fn members_of_nodes(&self, nodes: u32) -> u32 {
        self.members
            .get()
            .nodes()
            .iter()
            .zip(0u32..)
            .filter(|(node, _)| nodes & 1u32.checked_shl(u32::from(**node)).unwrap_or(0) != 0)
            .fold(0, |members, (_, member)| members | 1 << member)
    }

    /// The node bitmask of the members in `members`.
    fn nodes_of_members(&self, members: u32) -> u32 {
        self.members
            .get()
            .nodes()
            .iter()
            .zip(0u32..)
            .filter(|(_, member)| members & 1u32.checked_shl(*member).unwrap_or(0) != 0)
            .fold(0, |nodes, (node, _)| {
                nodes | 1u32.checked_shl(u32::from(*node)).unwrap_or(0)
            })
    }

    /// Whether the voters that may hold a history record, this one included,
    /// fall short of a replication quorum, so nothing commits before this
    /// replica serves a transfer.
    #[must_use]
    pub fn commits_need_a_transfer(&self) -> bool {
        let unrecorded = self.unrecorded_peers.get().count_ones() as usize;
        let holders = usize::from(self.replica_count.get()) - 1 - unrecorded
            + usize::from(self.holds_history_record());
        holders < self.quorum_replication()
    }

    /// Note whether `member`'s latest recovery reply said it holds no history record.
    pub(crate) fn note_history_evidence(&self, member: u8, unrecorded: bool) {
        if member == self.replica.get() || member >= self.replica_count.get() {
            return;
        }
        let bit = 1u32 << member;
        let peers = self.unrecorded_peers.get();
        self.unrecorded_peers.set(if unrecorded {
            peers | bit
        } else {
            peers & !bit
        });
    }

    /// Its copy holds a history record and this life cast no `DoViewChange` in a higher view.
    #[must_use]
    pub const fn may_acknowledge(&self) -> bool {
        self.holds_history_record() && !self.acks_fenced()
    }

    /// Whether this replica vouches for its journaled prepares in its current
    /// view. A state transfer can still drop them, and an unproven or uncertified
    /// log can hold entries that the view replaced.
    #[must_use]
    pub fn sends_prepare_ok(&self) -> bool {
        self.is_normal()
            && !self.is_learner()
            && !self.is_transferring()
            && !self.view_log_unproven()
            && self.history_certified()
            && self.may_acknowledge()
    }

    /// This life voted in a higher view, so it acknowledges nothing in this one.
    #[must_use]
    pub const fn acks_fenced(&self) -> bool {
        self.acks_fenced_in(self.view.get())
    }

    /// This life voted in a view above `view`, so it would acknowledge nothing
    /// in `view` either.
    #[must_use]
    pub const fn acks_fenced_in(&self, view: u32) -> bool {
        view < self.vote_view.get()
    }

    /// The view a `RequestStartView` of this replica names: its own, or the
    /// view of a vote above it. The primary of an older view answers a probe
    /// that names a newer one by leading the group up to it, where this
    /// replica acknowledges again, and a `StartView` of the older view would
    /// leave every ack fenced. With a voter down as well, the group may not
    /// finish that view change and steps up views until the voter returns:
    /// the two faults together exceed what the group tolerates.
    #[must_use]
    pub fn probe_view(&self) -> u32 {
        self.view.get().max(self.vote_view.get())
    }

    /// Members whose registered incarnation changed since the last call.
    pub const fn take_reregistered(&self) -> u32 {
        self.reregistered.replace(0)
    }

    /// Every voter answered without a history record, so the empty log is the whole history.
    #[must_use]
    pub const fn roster_holds_no_history(&self) -> bool {
        self.roster_holds_no_history.get()
    }

    /// Whether this copy of the group may have acknowledged anything.
    #[must_use]
    pub const fn holds_history_record(&self) -> bool {
        matches!(self.history.get(), CopyHistory::Recorded)
    }

    /// Whether the copy was lost with its disk.
    #[must_use]
    pub const fn history_gone(&self) -> bool {
        matches!(self.history.get(), CopyHistory::Gone)
    }

    /// Record what this copy's disk says about the group's history, before
    /// the replica votes or acknowledges.
    pub fn set_copy_history(&self, history: CopyHistory) {
        self.history.set(history);
    }

    /// Whether a `DoViewChange` that `member` stamped with `incarnation` may
    /// count. Inert while this replica has no incarnation, as in unit tests.
    #[must_use]
    pub fn admits_vote_of(&self, member: u8, incarnation: u128) -> bool {
        self.incarnation() == 0 || self.peer_incarnations.borrow().admits(member, incarnation)
    }

    /// The incarnation `member` proved by answering a challenge, `None` until
    /// it answered one.
    #[must_use]
    pub fn confirmed_peer_incarnation(&self, member: u8) -> Option<u128> {
        self.peer_incarnations.borrow().confirmed(member)
    }

    /// The challenge outstanding for `member`, minted when none is.
    pub(crate) fn peer_challenge(&self, member: u8) -> Option<u128> {
        if member == self.replica.get() {
            return None;
        }
        self.peer_incarnations
            .borrow_mut()
            .challenge(member, self.incarnation())
    }

    /// Register what `member` answered `challenge` with.
    pub(crate) fn register_peer_incarnation(
        &self,
        member: u8,
        challenge: u128,
        incarnation: u128,
    ) -> bool {
        let answered = self
            .peer_incarnations
            .borrow_mut()
            .answer(member, challenge, incarnation);
        if answered == Some(true) {
            self.unseat_votes_of(member);
        }
        answered.is_some()
    }

    /// Drop every vote seated from a life of `member` this replica no longer registers.
    fn unseat_votes_of(&self, member: u8) {
        self.commit_announcements.borrow_mut().replicas[usize::from(member)]
            .record_service_reply(self.now_ticks(), false);
        self.drop_votes_of(member);
        self.reregistered
            .set(self.reregistered.get() | 1u32 << member);
    }

    /// Drop the `DoViewChange` seat and the `StartViewChange` vote of `member`.
    fn drop_votes_of(&self, member: u8) {
        if let Some(dvcs) = self
            .do_view_change_from_all_replicas
            .borrow_mut()
            .as_deref_mut()
        {
            dvcs[usize::from(member)] = None;
        }
        let bit = 1u32 << member;
        self.unrecorded_votes
            .set(self.unrecorded_votes.get() & !bit);
        self.gone_votes.set(self.gone_votes.get() & !bit);
        let _: bool = self
            .start_view_change_from_all_replicas
            .borrow_mut()
            .remove(usize::from(member));
    }

    /// Whether `member` sits on a node this node durably retired as lost.
    #[must_use]
    pub fn is_retired_member(&self, member: u8) -> bool {
        self.members_of_nodes(self.retired_nodes.get())
            & 1u32.checked_shl(u32::from(member)).unwrap_or(0)
            != 0
    }

    /// Register `member` from its answer to this boot's own recovery probe.
    pub(crate) fn fill_peer_incarnation(&self, member: u8, incarnation: u128) {
        if member != self.replica.get() {
            self.peer_incarnations
                .borrow_mut()
                .fill(member, incarnation);
        }
    }

    pub(super) fn restore_storage_recovery(&self, record: Option<&VsrState>) {
        let fenced = record.is_some_and(|state| state.storage_recovering);
        self.storage_recovering_durable.set(fenced);
        // A sole voter replays its committed WAL locally. Persistently
        // fencing it again would leave it waiting for a peer that left.
        if fenced && (self.replica_count() > 1 || self.is_learner()) {
            self.begin_storage_recovery();
        }
    }

    /// Record the storage recovery flag that the superblock now durably holds:
    /// the value written, not a re-read of the current one.
    pub fn mark_storage_recovery_durable(&self, written: bool) {
        self.storage_recovering_durable.set(written);
    }

    pub(super) const fn advertises_untrusted_log(&self) -> bool {
        self.untrusted_log.get() || self.storage_recovering.get()
    }

    /// Whether storage recovery runs. See [`Self::begin_storage_recovery`].
    #[must_use]
    pub const fn is_storage_recovering(&self) -> bool {
        self.storage_recovering.get()
    }

    /// Start a fresh replica in its view as `Normal`: a primary starts its
    /// quorum check and first heartbeat, a backup its heartbeat timeout.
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
