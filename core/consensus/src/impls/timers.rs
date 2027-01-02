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
    PipelineEntry, REPLICAS_MAX, SentHeartbeat, Sequencer, StateTransferStage, Status, VsrAction,
    VsrConsensus,
};

use crate::vsr_timeout::{TimeoutKind, jitter_salt};
use crate::{
    ControlActionLogEvent, DvcQuorumArray, Pipeline, PlaneKind, ReplicaLogContext, SimEventKind,
    StoredDvc, ViewChangeLogEvent, ViewChangeReason, dvc_quorum_array_empty, dvc_record,
    emit_sim_event,
};
use iggy_binary_protocol::{CommitEntry, HeartbeatState, PrepareHeader};
use message_bus::MessageBus;
use server_common::sharding::METADATA_GROUP;
use std::cell::Ref;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// Whether `view` makes this replica its primary. View math only, as
    /// [`Self::is_primary`].
    #[must_use]
    pub const fn is_primary_for_view(&self, view: u32) -> bool {
        self.primary_index(view) == self.replica.get()
    }

    /// Count SVCs from OTHER replicas (excluding self).
    pub(super) fn svc_count_excluding_self(&self) -> usize {
        let svc = self.start_view_change_from_all_replicas.borrow();
        let total = svc.count();
        if svc.contains(self.replica.get() as usize) {
            total.saturating_sub(1)
        } else {
            total
        }
    }

    /// Reset SVC quorum tracking.
    fn reset_svc_quorum(&self) {
        self.start_view_change_from_all_replicas
            .borrow_mut()
            .make_empty();
    }

    /// Reset DVC quorum tracking.
    fn reset_dvc_quorum(&self) {
        self.clear_dvcs();
        self.do_view_change_quorum.set(false);
    }

    /// The DVCs recorded for the current view change.
    pub(super) fn dvc_quorum(&self) -> Ref<'_, DvcQuorumArray> {
        static NO_DVCS: DvcQuorumArray = [const { None }; REPLICAS_MAX];
        Ref::map(self.do_view_change_from_all_replicas.borrow(), |dvcs| {
            dvcs.as_deref().unwrap_or(&NO_DVCS)
        })
    }

    /// Records `dvc`. Returns true if this is a new entry (not duplicate).
    pub(super) fn record_dvc(&self, dvc: StoredDvc) -> bool {
        dvc_record(
            self.do_view_change_from_all_replicas
                .borrow_mut()
                .get_or_insert_with(|| Box::new(dvc_quorum_array_empty())),
            dvc,
        )
    }

    pub(super) fn clear_dvcs(&self) {
        let _: Option<Box<DvcQuorumArray>> = self.do_view_change_from_all_replicas.replace(None);
        self.unrecorded_votes.set(0);
        self.gone_votes.set(0);
    }

    /// Reset view-change state on view transition.
    ///
    /// - Clear loopback (stale `PrepareOks` would no-op).
    /// - Cancel subscribers (awaiters wake with `Canceled`).
    /// - Drop `request_queue` (buffered requests have no DVC role).
    ///
    /// `prepare_queue` survives here for DVC log reconciliation; cleared
    /// at view-change *completion*.
    ///
    /// # Safety
    /// `request_queue` clear required: a future broadening of
    /// `drain_request_queue_into_prepares` could project stale entries
    /// via `pipeline_prepare_common`, which panics on non-normal status.
    pub(crate) fn reset_view_change_state(&self) {
        self.timeouts.borrow_mut().stop(TimeoutKind::CheckQuorum);
        self.reset_dvc_quorum();
        self.sent_own_do_view_change.set(false);
        // A merge parked for the superseded view may describe a different log, so
        // drop it and let the new attempt re-derive from the DVCs it collects.
        *self.pending_view_log.borrow_mut() = None;
        self.release_waiters();
    }

    /// Wake every client waiting on this replica's pipeline with `Canceled`,
    /// drop the requests it queued, and forget the acknowledgements and commit
    /// announcements of the view it leaves. The prepare queue stays for the
    /// `DoViewChange`.
    pub(super) fn release_waiters(&self) {
        self.loopback_queue.borrow_mut().clear();
        self.commit_announcements.borrow_mut().reset();
        let mut pipeline = self.pipeline.borrow_mut();
        pipeline.cancel_all_subscribers();
        pipeline.clear_request_queue();
    }

    /// Handle the timeouts that fired on [`Self::tick_clock`]. The driver
    /// advances that clock once per [`crate::TICK_INTERVAL`] before it ticks
    /// the groups on it.
    ///
    /// Returns a list of actions to take based on fired timeouts.
    /// Empty vec means no actions needed. Every tick counts as a grid tick.
    pub fn tick(&self, plane: PlaneKind) -> Vec<VsrAction> {
        self.tick_with_grid(plane, false, true, false)
    }

    /// Timers and retransmissions continue while storage leases defer history
    /// changes. Every tick counts as a grid tick.
    pub fn tick_with_history_fence(
        &self,
        plane: PlaneKind,
        history_fenced: bool,
    ) -> Vec<VsrAction> {
        self.tick_with_grid(plane, history_fenced, true, false)
    }

    /// Process one shard tick. A heartbeat leaves only when `grid_tick` is
    /// true, and its timer then restarts from that tick. Eager Commits and a
    /// heartbeat that [`Self::request_heartbeat`] asked for leave on any tick.
    ///
    /// With `heartbeat_vote_held`, a backup whose heartbeat timer fired casts no
    /// vote on this tick. The timer stays fired, so the vote leaves on the first
    /// tick that allows it, or with the vote of a peer
    /// ([`Self::handle_start_view_change`]). Nothing else is held: a replica in
    /// a view change still votes for the next view, and a recovering replica
    /// still elects after unanswered probes.
    pub fn tick_with_grid(
        &self,
        plane: PlaneKind,
        history_fenced: bool,
        grid_tick: bool,
        heartbeat_vote_held: bool,
    ) -> Vec<VsrAction> {
        // A learner runs no election, heartbeat or retransmit timer.
        if self.is_learner() {
            return Vec::new();
        }
        self.wake_idle_group();
        let mut actions = Vec::new();
        let mut timeouts = self.timeouts.borrow_mut();

        if timeouts.fired(TimeoutKind::CheckQuorum)
            || (self.is_acting_primary() && !self.has_check_quorum_monotonic_lease())
        {
            drop(timeouts);
            self.handle_check_quorum_timeout();
            timeouts = self.timeouts.borrow_mut();
        }
        if !history_fenced && timeouts.fired(TimeoutKind::NormalHeartbeat) {
            drop(timeouts);
            actions.extend(self.handle_normal_heartbeat_timeout(plane, heartbeat_vote_held));
            timeouts = self.timeouts.borrow_mut();
        }

        if timeouts.fired(TimeoutKind::StartViewChangeMessage) {
            drop(timeouts);
            actions.extend(self.handle_start_view_change_message_timeout(plane));
            timeouts = self.timeouts.borrow_mut();
        }

        if timeouts.fired(TimeoutKind::DoViewChangeMessage) {
            drop(timeouts);
            actions.extend(self.handle_do_view_change_message_timeout(plane));
            timeouts = self.timeouts.borrow_mut();
        }

        if timeouts.fired(TimeoutKind::Prepare) {
            drop(timeouts);
            actions.extend(self.handle_prepare_timeout());
            timeouts = self.timeouts.borrow_mut();
        }

        // The heartbeat carries `commit_min` too, so it also answers a pending
        // eager request.
        let eager_commit = self.eager_commit.take();
        let heartbeat_requested = self.heartbeat_requested.take();
        if timeouts.fired(TimeoutKind::CommitMessage) {
            timeouts.stop(TimeoutKind::CommitMessage);
            self.heartbeat_due.set(true);
        }
        if grid_tick && self.heartbeat_due.get() {
            drop(timeouts);
            actions.extend(self.handle_commit_message_timeout(plane));
            timeouts = self.timeouts.borrow_mut();
        } else if heartbeat_requested && self.is_primary() && self.status.get() == Status::Normal {
            let state = if self.group_idle.get() {
                HeartbeatState::Idle
            } else {
                HeartbeatState::Busy
            };
            drop(timeouts);
            actions.push(self.commit_heartbeat(state));
            timeouts = self.timeouts.borrow_mut();
        } else if eager_commit {
            drop(timeouts);
            actions.extend(self.eager_commit_actions());
            timeouts = self.timeouts.borrow_mut();
        }

        if !history_fenced && timeouts.fired(TimeoutKind::RequestStartViewMessage) {
            drop(timeouts);
            self.handle_request_start_view_message_timeout(plane, &mut actions);
            timeouts = self.timeouts.borrow_mut();
        }

        if !history_fenced && timeouts.fired(TimeoutKind::ViewChangeStatus) {
            drop(timeouts);
            actions.extend(self.handle_view_change_status_timeout(plane));
            // timeouts = self.timeouts.borrow_mut(); // Not needed if last
        }

        actions
    }

    /// Called when `request_start_view_message` fires: a recovering replica
    /// probes again or, once its probes went unanswered, elects; a backup in a
    /// view change asks again for the `StartView`.
    fn handle_request_start_view_message_timeout(
        &self,
        plane: PlaneKind,
        actions: &mut Vec<VsrAction>,
    ) {
        // Two probers share this timeout, both asking "resend me the
        // current StartView":
        // - Recovering (boot probe): re-broadcast until the settled
        //   primary answers or an election's StartView adopts us.
        // - ViewChange backup: the election may have concluded with our
        //   copy of the StartView lost; re-requesting it is a
        //   two-message fix, while the ViewChangeStatus backstop votes
        //   for a fresh cluster-wide election. The primary candidate of
        //   the view skips the probe (it concludes the view itself, or
        //   probes from its status timeout once it saw a newer view).
        match self.status.get() {
            Status::Recovering => {
                // A probe answered by nobody, repeatedly, means nobody is
                // settled -- the whole cluster restarted together and
                // every group sits quorum-invisible waiting for a primary
                // that cannot exist. Fall back to an election: recovered
                // WALs compete on (log_view, op) in the DVC exchange, so
                // the best surviving log leads; a group whose members all
                // rejoined journal-less elects on equal terms and stands
                // on its recovered durable state. Any still-live settled
                // primary answers well before the fallback fires.
                let attempts = self.probe_attempts.get().saturating_add(1);
                self.probe_attempts.set(attempts);
                if !self.awaits_recovery_view()
                    && attempts >= self.probe_attempts_max.get()
                    && self.may_elect_after_unanswered_probe()
                {
                    // Nobody answered: full-cluster bootstrap, so there
                    // is no live primary to fetch state from. Local
                    // recovery is authoritative; abandon the transfer
                    // and elect on recovered logs.
                    if self.state_transfer_stage.get() != StateTransferStage::Idle {
                        tracing::info!(
                            target: "consensus::impls",
                            replica = self.replica.get(),
                            namespace_raw = self.group,
                            "view probe exhausted; abandoning state transfer (cluster bootstrap)"
                        );
                        self.set_state_transfer_stage(StateTransferStage::Idle);
                    }
                    self.finish_view_probe();
                    // "Nobody answered" does not prove nobody is alive: a
                    // survivor mid view change answers no probe. If this log
                    // can lack acknowledged ops, a quorum of restarted
                    // replicas could otherwise elect past a survivor holding
                    // committed ops that only it still has. Only a log read
                    // back after a restart can be short of what it acked.
                    if self.rejoined_on_recovered_log.get() && !self.recovered_log_complete.get() {
                        tracing::info!(
                            target: "consensus::impls",
                            replica = self.replica.get(),
                            namespace_raw = self.group,
                            view = self.view.get(),
                            "view probe exhausted on a log that may lack acknowledged ops; \
                             electing, but marking the log untrusted in every DoViewChange"
                        );
                        self.untrusted_log.set(true);
                        self.untrusted_view_change_timeouts.set(0);
                    }
                    actions
                        .extend(self.start_election(plane, ViewChangeReason::ViewProbeUnanswered));
                } else {
                    // A restart settles within a few probes, while peers make their
                    // view durable. Only a voter that stays silent longer is backed off.
                    let silent = attempts.saturating_sub(self.probe_attempts_max.get());
                    let mut timeouts = self.timeouts.borrow_mut();
                    if self.awaits_recovery_view() && silent > 0 {
                        timeouts.backoff_recovery_probe(
                            jitter_salt(self.group, self.replica.get()),
                            silent,
                        );
                    } else {
                        timeouts.reset(TimeoutKind::RequestStartViewMessage);
                    }
                    drop(timeouts);
                    actions.push(VsrAction::SendRequestStartView {
                        view: self.probe_view(),
                        group: self.group,
                    });
                }
            }
            Status::ViewChange if self.primary_index(self.view.get()) != self.replica.get() => {
                self.timeouts
                    .borrow_mut()
                    .reset(TimeoutKind::RequestStartViewMessage);
                actions.push(VsrAction::SendRequestStartView {
                    view: self.probe_view(),
                    group: self.group,
                });
            }
            Status::Normal | Status::ViewChange => {
                // Stale arm (e.g. went Normal without passing an exit
                // that stops it): silence it instead of refiring every
                // tick.
                self.timeouts
                    .borrow_mut()
                    .stop(TimeoutKind::RequestStartViewMessage);
            }
        }
    }

    /// Called when `normal_heartbeat` timeout fires: the backup did not hear its
    /// primary, so it votes to replace it, unless `vote_held` keeps the vote
    /// for a later tick.
    pub(super) fn handle_normal_heartbeat_timeout(
        &self,
        plane: PlaneKind,
        vote_held: bool,
    ) -> Vec<VsrAction> {
        // A recovering replica makes progress through RequestStartView
        // retries, not elections; it is quorum-invisible.
        if self.status.get() == Status::Recovering {
            return Vec::new();
        }

        // Only backups trigger view change on heartbeat timeout. `is_primary`
        // is pure view math though: a replica that booted recovering / with
        // ceded primaryship while sitting at the primary index is a backup by
        // role -- if it early-returned here it would neither heartbeat nor
        // start an election, silently dropping out of quorum until an
        // unrelated view change rescues it. Let it climb StartViewChange like
        // any other backup.
        if self.is_primary() && !self.ceded_primaryship.get() {
            return Vec::new();
        }

        // Already in view change
        if self.status.get() == Status::ViewChange {
            return Vec::new();
        }

        // Distinguish "primary died" from "primary moved to a view I missed".
        // If newer-view traffic has been arriving (a partition that healed
        // across an election, or a fresh/rejoined node that never saw the
        // election), the primary is alive and the timer only fired because a
        // matching-view heartbeat never reset it. Electing would be futile --
        // a lagging replica cannot win -- and would drag a healthy cluster
        // through a needless view change. Probe instead: the current primary
        // answers a `RequestStartView` with its live `StartView` regardless of
        // the probe's view stamp, and adopting it routes into journal repair
        // (and state transfer, if the gap fell below the peer's floor). The
        // probe re-broadcasts on its own timer, so no action is emitted here;
        // `Recovering` also makes this timeout inert until the probe resolves.
        if self.observed_newer_view.get() > self.view.get() {
            tracing::info!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                observed_newer_view = self.observed_newer_view.get(),
                "heartbeat timed out behind a newer view; probing to catch up"
            );
            self.begin_view_probe();
            // Normal in its view until now, so its journal holds every op it
            // acknowledged there, unless a repair is still filling the log.
            self.probing_acknowledged_log
                .set(!self.view_log_unproven.get());
            return Vec::new();
        }

        // The timer stays fired, so this runs again on the next tick, and a
        // peer that votes meanwhile still gets this replica's vote.
        if vote_held {
            return Vec::new();
        }

        // The timer keeps running: each firing starts a fresh round of votes, and
        // the heartbeat that resets it withdraws the vote.
        self.timeouts
            .borrow_mut()
            .reset(TimeoutKind::NormalHeartbeat);
        self.vote_for_next_view(plane, ViewChangeReason::NormalHeartbeatTimeout)
    }

    /// Advance to the next view, at least the view this life last voted in, and
    /// start a view change (own SVC counted).
    pub(super) fn start_election(
        &self,
        plane: PlaneKind,
        reason: ViewChangeReason,
    ) -> Vec<VsrAction> {
        let current = self.view();
        let next = if self.group == METADATA_GROUP
            && self.sequencer.current_sequence() == 0
            && self.log_view() == 0
            && self
                .recovery_view()
                .is_some_and(|recovery| recovery.established && recovery.trusted == 0)
        {
            // A fresh static roster elects its configured first primary after every disk reports.
            current.checked_add(
                u32::from(self.replica_count.get()) - current % u32::from(self.replica_count.get()),
            )
        } else {
            current.checked_add(1)
        };
        next.map_or_else(Vec::new, |view| {
            self.enter_view_change(plane, view.max(self.vote_view.get()), reason)
        })
    }

    /// Start a fresh round of votes to leave this view, for the next view or for
    /// the higher one this replica already votes for. A round drops the votes of
    /// the last one, so a peer that heard the primary again stops counting once it
    /// stops sending its vote.
    pub(super) fn vote_for_next_view(
        &self,
        plane: PlaneKind,
        reason: ViewChangeReason,
    ) -> Vec<VsrAction> {
        let view = self
            .start_view_change_view
            .get()
            .max(self.view.get() + 1)
            .max(self.vote_view.get());
        tracing::info!(
            target: "consensus::impls",
            replica = self.replica.get(),
            namespace_raw = self.group,
            view = self.view.get(),
            next_view = view,
            reason = reason.as_str(),
            "voting to leave the view"
        );
        self.start_view_change_view.set(view);
        self.reset_svc_quorum();
        self.count_view_change_vote(plane, view, None, reason)
    }

    /// Count the vote of `voter` to leave this view for `view`, and the vote of
    /// this replica. A view-change quorum of votes enters `view`. The votes carry
    /// into it, so the `DoViewChange` goes out at once.
    pub(super) fn count_view_change_vote(
        &self,
        plane: PlaneKind,
        view: u32,
        voter: Option<u8>,
        reason: ViewChangeReason,
    ) -> Vec<VsrAction> {
        if view > self.start_view_change_view.get() {
            self.start_view_change_view.set(view);
            self.reset_svc_quorum();
        }
        let (vote_count, own_vote_is_new) = {
            let mut voters = self.start_view_change_from_all_replicas.borrow_mut();
            if let Some(voter) = voter {
                let _: bool = voters.insert(usize::from(voter));
            }
            let own_vote_is_new = voters.insert(usize::from(self.replica.get()));
            (voters.count(), own_vote_is_new)
        };
        if vote_count >= self.quorum_view_change() {
            let mut actions = self.enter_view_change(plane, view, reason);
            actions.extend(self.send_do_view_change_on_votes(plane));
            return actions;
        }
        if !own_vote_is_new {
            return Vec::new();
        }
        // A vote that waited for its tick leaves with the vote it joins. Its
        // timer then runs on as after any vote, or the next tick would start a
        // fresh round and drop the vote counted here.
        if self.heartbeat_timed_out() {
            self.timeouts
                .borrow_mut()
                .reset(TimeoutKind::NormalHeartbeat);
        }
        self.sent_own_start_view_change.set(true);
        self.timeouts
            .borrow_mut()
            .start(TimeoutKind::StartViewChangeMessage);
        let action = VsrAction::SendStartViewChange {
            view,
            group: self.group,
        };
        emit_sim_event(
            SimEventKind::ControlMessageScheduled,
            &ControlActionLogEvent::from_vsr_action(
                ReplicaLogContext::from_consensus(self, plane),
                &action,
            ),
        );
        vec![action]
    }

    /// Whether this replica votes to leave its view for `view`, a higher one,
    /// with `voter`.
    ///
    /// A replica in normal operation that heard its primary since its last
    /// heartbeat timeout refuses, and so does the primary itself, so a replica
    /// that stops hearing a primary its peers still hear cannot depose it. A
    /// replica that saw a newer view catches up through its probe instead, so its
    /// vote never counts against a primary it did not hear.
    pub(super) fn joins_view_change_vote(&self, voter: u8, view: u32) -> bool {
        let current = self.view.get();
        view >= self.start_view_change_view.get()
            // In a view below one this life voted in, every ack is fenced.
            && view >= self.vote_view.get()
            && !self.has_observed_newer_view()
            && (self.status.get() == Status::ViewChange
                || self.votes_to_leave_view()
                // Its own vote is due and only waits for a tick that allows it.
                || self.heartbeat_timed_out()
                // The primary left its view.
                || voter == self.primary_index(current)
                // The voter left this view already. Only a replica that entered a
                // view alone gets there while its peers stay behind.
                || view - current > 1)
    }

    /// Whether this replica votes to leave a view it has not left yet.
    #[must_use]
    pub const fn votes_to_leave_view(&self) -> bool {
        self.start_view_change_view.get() > self.view.get()
    }

    /// Whether this replica is in a view change and has not voted to leave it.
    ///
    /// A replica votes to leave its view change when the status timeout fires,
    /// or when it joins the vote of a peer for a higher view. From then on it
    /// waits for its peers, not for its own writes. A view change that lost its
    /// quorum stays in that state for as long as its peers are down.
    #[must_use]
    pub const fn view_change_in_flight(&self) -> bool {
        matches!(self.status.get(), Status::ViewChange) && !self.votes_to_leave_view()
    }

    /// Whether this replica's last merge deadlocked in an unresolved view change.
    #[must_use]
    pub const fn merge_deadlocked(&self) -> bool {
        self.merge_deadlocked.get() && matches!(self.status.get(), Status::ViewChange)
    }

    /// Whether the heartbeat vote of this backup is due: it stopped hearing its
    /// primary, and no tick cast the vote for that timeout yet. A heartbeat
    /// restarts the timer and so ends it.
    #[must_use]
    pub fn heartbeat_timed_out(&self) -> bool {
        self.expired_heartbeat_tick().is_some()
    }

    /// The original vote deadline, including while a local vote is held.
    /// A backup behind a newer view probes instead of voting.
    #[must_use]
    pub fn expired_heartbeat_tick(&self) -> Option<u64> {
        if self.status.get() != Status::Normal
            || self.is_learner()
            || self.is_acting_primary()
            || self.has_observed_newer_view()
        {
            return None;
        }
        self.timeouts.borrow().expired_heartbeat_tick()
    }

    /// A peer asked for the next view before this heartbeat expired.
    /// Only affects scheduling once the local heartbeat vote is due.
    #[must_use]
    pub fn declined_early_vote(&self) -> bool {
        self.timeouts.borrow().early_view_change && !self.has_observed_newer_view()
    }

    /// Drop the vote of this replica to leave its view, and the votes it counted
    /// with it: it follows a primary of its view again.
    pub(super) fn withdraw_view_change_vote(&self) {
        self.start_view_change_view.set(self.view.get());
        self.reset_svc_quorum();
        self.sent_own_start_view_change.set(false);
        self.timeouts
            .borrow_mut()
            .stop(TimeoutKind::StartViewChangeMessage);
    }

    /// Enter `Status::ViewChange` at `new_view`: count this replica's own SVC,
    /// arm the view-change timers, and schedule the SVC broadcast.
    ///
    /// The own-SVC bookkeeping is a direct insert rather than an SVC delivered to
    /// self through the loopback. Deciding to change view is a local state
    /// transition, not a message this replica happens to address to itself, and
    /// it has to be atomic with the view/status writes above it: a self-message
    /// would land on a later pump drain, leaving a window where the replica has
    /// entered a view change without counting itself. On a solo group that window
    /// IS the whole quorum. `PrepareOk` loops through the loopback because it
    /// genuinely is a message to a peer that happens to be this replica.
    ///
    /// A timed-out primary candidate can become a backup in the next view,
    /// so every transition must restart its probe for a missing `StartView`.
    pub(super) fn enter_view_change(
        &self,
        plane: PlaneKind,
        new_view: u32,
        reason: ViewChangeReason,
    ) -> Vec<VsrAction> {
        if self.is_learner() {
            return Vec::new();
        }
        let old_view = self.view.get();

        // Votes counted for `new_view` carry into it.
        if self.start_view_change_view.get() != new_view {
            self.start_view_change_view.set(new_view);
            self.reset_svc_quorum();
        }
        self.view.set(new_view);
        self.status.set(Status::ViewChange);
        self.probing_acknowledged_log.set(false);
        self.reset_view_change_state();
        self.unprove_superseded_merge();
        self.sent_own_start_view_change.set(true);
        let _: bool = self
            .start_view_change_from_all_replicas
            .borrow_mut()
            .insert(self.replica.get() as usize);

        {
            let mut timeouts = self.timeouts.borrow_mut();
            timeouts.stop(TimeoutKind::NormalHeartbeat);
            // Nothing is resent until a primary of the new view rebuilds its
            // pipeline.
            timeouts.stop(TimeoutKind::Prepare);
            timeouts.start(TimeoutKind::StartViewChangeMessage);
            timeouts.start_view_change_status();
            timeouts.start(TimeoutKind::RequestStartViewMessage);
        }

        emit_sim_event(
            SimEventKind::ViewChangeStarted,
            &ViewChangeLogEvent {
                replica: ReplicaLogContext::from_consensus(self, plane),
                old_view,
                new_view,
                reason,
            },
        );

        let action = VsrAction::SendStartViewChange {
            view: new_view,
            group: self.group,
        };
        emit_sim_event(
            SimEventKind::ControlMessageScheduled,
            &ControlActionLogEvent::from_vsr_action(
                ReplicaLogContext::from_consensus(self, plane),
                &action,
            ),
        );
        vec![action]
    }

    /// Resend the vote of this replica, while it has one.
    fn handle_start_view_change_message_timeout(&self, plane: PlaneKind) -> Vec<VsrAction> {
        if !self.sent_own_start_view_change.get() {
            return Vec::new();
        }

        self.timeouts
            .borrow_mut()
            .reset(TimeoutKind::StartViewChangeMessage);

        let action = VsrAction::SendStartViewChange {
            view: self.start_view_change_view.get(),
            group: self.group,
        };
        emit_sim_event(
            SimEventKind::ControlMessageScheduled,
            &ControlActionLogEvent::from_vsr_action(
                ReplicaLogContext::from_consensus(self, plane),
                &action,
            ),
        );
        vec![action]
    }

    /// Resend DVC message if we've sent one.
    fn handle_do_view_change_message_timeout(&self, plane: PlaneKind) -> Vec<VsrAction> {
        // Nothing to resend outside a view change, before this view's own
        // DVC, or on a candidate that holds a quorum. The fired timer would
        // refire every tick, and the next DVC send starts it again.
        if self.status.get() != Status::ViewChange
            || !self.sent_own_do_view_change.get()
            || (self.is_primary() && self.do_view_change_quorum.get())
        {
            self.timeouts
                .borrow_mut()
                .stop(TimeoutKind::DoViewChangeMessage);
            return Vec::new();
        }

        self.timeouts
            .borrow_mut()
            .reset(TimeoutKind::DoViewChangeMessage);

        // The shard refreshes the suffix before this tick. The candidate keeps the first real vote it seats.
        let action = self.build_do_view_change(self.primary_index(self.view.get()));
        emit_sim_event(
            SimEventKind::ControlMessageScheduled,
            &ControlActionLogEvent::from_vsr_action(
                ReplicaLogContext::from_consensus(self, plane),
                &action,
            ),
        );
        vec![action]
    }

    /// Vote for the next view if this view change is stuck. The replica stays in
    /// its view change, so a late `StartView` still lands, and leaves the view
    /// only once a view-change quorum votes with it. The primary candidate of the
    /// view does not probe, so once it saw a newer view it probes from here: the
    /// cluster elected past this view without it.
    pub(super) fn handle_view_change_status_timeout(&self, plane: PlaneKind) -> Vec<VsrAction> {
        if self.status.get() != Status::ViewChange {
            return Vec::new();
        }
        if self.untrusted_log.get() {
            self.warn_untrusted_halt();
        }
        if self.has_observed_newer_view() {
            self.begin_view_probe();
            return Vec::new();
        }
        self.timeouts.borrow_mut().restart_view_change_status();
        self.vote_for_next_view(plane, ViewChangeReason::ViewChangeStatusTimeout)
    }

    /// No view starts without a quorum of trusted logs or every replica
    /// reporting, which looks like an ordinary stuck view change unless it says
    /// so. Logged on the 1st, 2nd, 4th ... 64th status timeout and every 64th
    /// after, so a halt that lasts hours stays visible without a line per timeout.
    fn warn_untrusted_halt(&self) {
        const STEADY_INTERVAL: u32 = 64;
        let timeouts = self.untrusted_view_change_timeouts.get().saturating_add(1);
        self.untrusted_view_change_timeouts.set(timeouts);
        let due = if timeouts <= STEADY_INTERVAL {
            timeouts.is_power_of_two()
        } else {
            timeouts.is_multiple_of(STEADY_INTERVAL)
        };
        if !due {
            return;
        }
        let view = self.view.get();
        let primary = self.primary_index(view);
        let awaited_do_view_change: Vec<u8> = if self.is_primary_for_view(view) {
            let received = self.dvc_quorum();
            (0..self.replica_count.get())
                .filter(|replica| {
                    *replica != self.replica.get() && received[usize::from(*replica)].is_none()
                })
                .collect()
        } else {
            Vec::new()
        };
        tracing::warn!(
            target: "consensus::impls",
            replica = self.replica.get(),
            namespace_raw = self.group,
            view,
            primary,
            view_change_timeouts = timeouts,
            ?awaited_do_view_change,
            "view change halted: this replica elected on a log that may lack acknowledged ops, \
             so no view starts until a quorum of replicas with intact logs, or every replica, \
             reports"
        );
    }

    /// Restart the countdowns of this replica that wait for its peers. The
    /// driver calls it on each tick while the view state of this replica waits
    /// for its own superblock write.
    ///
    /// No peer hears of the view from this replica before that write lands, so
    /// a countdown that runs in that wait ends a view that nobody tried, and
    /// the next view costs every replica one more write.
    pub fn hold_peer_timeouts(&self) {
        match self.status.get() {
            // A replica that saw a newer view keeps its countdown: it then
            // probes, which needs no write.
            Status::ViewChange if !self.has_observed_newer_view() => {
                self.timeouts.borrow_mut().restart_view_change_status();
            }
            // Its `StartView` and its heartbeats wait behind the write, so no
            // member can answer yet.
            Status::Normal if self.is_acting_primary() => {
                self.timeouts.borrow_mut().reset(TimeoutKind::CheckQuorum);
                self.quorum_window_started_micros
                    .set(self.message_bus.monotonic_micros());
            }
            Status::Normal | Status::ViewChange | Status::Recovering => {}
        }
    }

    /// What the prepare timeout has to re-drive, as `(retransmits, local retries)`.
    ///
    /// Retransmits pair an op short of quorum with the backups missing its ack.
    /// Local retries are the ops short of quorum this primary has not acked.
    fn prepare_timeout_targets(&self) -> (Vec<(PrepareHeader, Vec<u8>)>, Vec<u64>) {
        let pipeline = self.pipeline.borrow();
        let current_op = self.sequencer.current_sequence();
        let replica_count = self.replica_count.get();
        let self_replica = self.replica.get();
        let mut retransmits = Vec::new();
        let mut local_retries = Vec::new();

        let mut op = self.commit_max() + 1;
        while op <= current_op {
            if let Some(entry) = pipeline.entry_by_op(op)
                && !entry.ok_quorum_received
            {
                if !entry.has_ack(self_replica) && !self.loopback_holds_prepare_ok(op) {
                    local_retries.push(op);
                }
                let missing: Vec<u8> = (0..replica_count)
                    .filter(|&replica| replica != self_replica && !entry.has_ack(replica))
                    .collect();
                if !missing.is_empty() {
                    retransmits.push((entry.header, missing));
                }
            }
            op += 1;
        }

        (retransmits, local_retries)
    }

    /// Retransmit uncommitted prepares when the prepare timeout fires, and
    /// retry the local write for any that still lack this primary's own ack.
    ///
    /// Only acts on the primary in normal status with a non-empty pipeline.
    /// Resets the timeout with backoff on each firing.
    pub(super) fn handle_prepare_timeout(&self) -> Vec<VsrAction> {
        // The timer's lifecycle is maintained at the pipeline's own edges
        // (`push_prepare_entry` arms, `sync_prepare_timeout` disarms on empty and
        // restarts on a new head), so by the time this fires the timer is already
        // measuring the current oldest prepare rather than inheriting a drained
        // entry's elapsed ticks. The stop below is now a backstop for a pipeline
        // emptied by a path that skipped that maintenance, not the primary
        // disarm.
        //
        // Every early return below must stop or back off the timeout.
        // `fired()` stays true until the timer is rearmed, so returning
        // with the fired state intact turns the next pipeline push into
        // an instant spurious retransmit on the following tick (the push
        // sees `is_ticking` and does not restart the timer).
        if !self.is_acting_primary() {
            self.timeouts.borrow_mut().stop(TimeoutKind::Prepare);
            return Vec::new();
        }

        if self.pipeline.borrow().is_empty() {
            // Everything committed before the timeout fired; the next
            // push restarts the timer from zero.
            self.timeouts.borrow_mut().stop(TimeoutKind::Prepare);
            return Vec::new();
        }

        let (targets, local_retries) = self.prepare_timeout_targets();
        if targets.is_empty() && local_retries.is_empty() {
            // In-flight ops all have their acks; re-check after backoff.
            self.timeouts
                .borrow_mut()
                .backoff_prepare(jitter_salt(self.group, self.replica.get()));
            return Vec::new();
        }

        tracing::debug!(
            target: "consensus::impls",
            replica = self.replica.get(),
            view = self.view.get(),
            targets = targets.len(),
            first_retransmit_op = targets.first().map(|(h, _)| h.op),
            local_retries = local_retries.len(),
            first_local_retry_op = local_retries.first(),
            "prepare timeout: re-driving un-acked prepares"
        );
        self.timeouts
            .borrow_mut()
            .backoff_prepare(jitter_salt(self.group, self.replica.get()));

        let mut actions =
            Vec::with_capacity(local_retries.len() + usize::from(!targets.is_empty()));
        actions.extend(
            local_retries
                .into_iter()
                .map(|op| VsrAction::RetryLocalWrite { op }),
        );
        if !targets.is_empty() {
            actions.push(VsrAction::RetransmitPrepares { targets });
        }
        actions
    }

    /// Primary heartbeat: send commit point to all backups so they know
    /// the primary is alive and can advance their own `commit_max`. Runs on
    /// the grid tick after the heartbeat timer expired.
    pub(super) fn handle_commit_message_timeout(&self, plane: PlaneKind) -> Vec<VsrAction> {
        self.heartbeat_due.set(false);
        if !self.is_primary() || self.status.get() != Status::Normal {
            self.timeouts.borrow_mut().stop(TimeoutKind::CommitMessage);
            return Vec::new();
        }

        // A primary-by-index that has seen a newer view is stale: the cluster
        // elected past it while it was gone, and it booted primary-by-index at
        // an old view (a fresh or rejoined node that missed the election). It
        // has no `NormalHeartbeat` timeout to catch this -- it IS the heartbeat
        // sender -- so convert here instead of advertising a commit point no
        // peer will accept. The probe solicits the current `StartView`, which
        // demotes this replica to a backup and routes into repair / state
        // transfer. `begin_view_probe` stops this timer.
        if self.observed_newer_view.get() > self.view.get() {
            tracing::info!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                observed_newer_view = self.observed_newer_view.get(),
                "stale primary-by-index behind a newer view; probing to catch up"
            );
            self.begin_view_probe();
            return Vec::new();
        }

        // The heartbeat is the one periodic event of an idle primary, so the
        // idle check of the pipeline needs no timer of its own. A group that
        // takes a write in every heartbeat interval keeps its queue buffers.
        // An idle group gives them back at the second heartbeat after its
        // last write.
        if !self.pipeline_used.replace(false) {
            self.pipeline.borrow_mut().shrink_to_fit();
        }
        let state = self.heartbeat_state_at_expiry(plane);
        let period = self
            .heartbeat_schedule
            .get()
            .heartbeat_interval_ticks(state == HeartbeatState::Idle);
        // Started on a grid tick with a whole number of grid ticks, so the
        // timer expires on a grid tick again.
        self.timeouts
            .borrow_mut()
            .start_with(TimeoutKind::CommitMessage, period);
        vec![self.commit_heartbeat(state)]
    }

    /// Make the first heartbeat of this primary leave on the next grid tick.
    /// The heartbeat timer starts on that grid tick.
    pub(super) fn arm_first_heartbeat(&self) {
        self.heartbeat_due.set(true);
        self.group_idle.set(false);
        self.heartbeat_activity
            .set(((self.view.get(), self.commit_min.get()), self.now_ticks()));
        self.timeouts.borrow_mut().stop(TimeoutKind::CommitMessage);
    }

    /// Send a heartbeat on the next tick, for a caller that waits for the
    /// answers of the backups. It leaves off the grid, so the heartbeats of
    /// the partitions that a caller asks at different times do not answer
    /// together, and the heartbeat timer keeps its schedule.
    pub fn request_heartbeat(&self) {
        if self.is_primary() && self.status.get() == Status::Normal {
            self.heartbeat_requested.set(true);
        }
    }

    /// The state of the heartbeat that the expired timer sends. A partition
    /// group turns idle when its `view` and `commit_min` did not change for
    /// the busy timeout. Its first idle heartbeat goes on this grid tick.
    fn heartbeat_state_at_expiry(&self, plane: PlaneKind) -> HeartbeatState {
        let now = self.now_ticks();
        let current = (self.view.get(), self.commit_min.get());
        let (last, since) = self.heartbeat_activity.get();
        if current != last {
            self.heartbeat_activity.set((current, now));
            self.group_idle.set(false);
        } else if matches!(plane, PlaneKind::Partitions)
            && now.saturating_sub(since) >= self.heartbeat_schedule.get().busy_timeout_ticks
        {
            self.group_idle.set(true);
        }
        if self.group_idle.get() {
            HeartbeatState::Idle
        } else {
            HeartbeatState::Busy
        }
    }

    /// An idle group whose `view` or `commit_min` moved is busy again. Its
    /// next heartbeat goes on the next grid tick, with the busy period.
    fn wake_idle_group(&self) {
        if self.idle_group_moved() {
            self.arm_first_heartbeat();
        }
    }

    fn idle_group_moved(&self) -> bool {
        self.group_idle.get()
            && (self.view.get(), self.commit_min.get()) != self.heartbeat_activity.get().0
    }

    /// The tick of [`Self::tick_clock`] at which a tick next has timer work,
    /// provided no frame and no request reaches the group before: the
    /// earliest timeout deadline, `u64::MAX` for learners or when every timeout is stopped.
    ///
    /// `None` while the next tick can have work that no timeout announces: a
    /// heartbeat that waits for its grid tick or that a caller asked for, an
    /// eager Commit, or an idle group whose `view` or `commit_min` moved.
    #[must_use]
    pub fn next_timer_deadline(&self) -> Option<u64> {
        if self.is_learner() {
            return Some(u64::MAX);
        }
        if self.heartbeat_due.get()
            || self.heartbeat_requested.get()
            || self.eager_commit.get()
            || self.idle_group_moved()
        {
            return None;
        }
        Some(self.timeouts.borrow().earliest_deadline())
    }

    /// Ask the next tick to send `commit_min` to the backups instead of waiting
    /// for the `CommitMessage` heartbeat.
    ///
    /// A backup learns a commit from the next prepare or from that heartbeat,
    /// so on a quiet group it applies a committed op up to a heartbeat interval
    /// late. The tick sends a `Commit` to each backup whose `PrepareOk` shows it
    /// holds the op, and a backup that acks it later gets one on the tick after
    /// its ack. Requests and acks before a tick share one `Commit` per backup,
    /// and none is sent while the newest prepare already carries `commit_min`.
    pub fn request_eager_commit(&self) {
        if self.replica_count.get() > 1 && self.is_acting_primary() {
            self.commit_announcements.borrow_mut().eager = self.commit_min.get();
            self.eager_commit.set(true);
        }
    }

    /// The `Commit` the learners are owed: `commit_min` once it passed the
    /// last one they were sent, recorded as sent. Learners get no prepares,
    /// so without it they learn each commit a heartbeat late. It carries the
    /// counter of the last heartbeat, so the heartbeat accounting of the
    /// members stays as it was.
    #[must_use]
    pub fn take_learner_commit(&self) -> Option<CommitEntry> {
        if !self.is_acting_primary() || self.has_observed_newer_view() || self.learners().is_empty()
        {
            return None;
        }
        let commit = self.commit_min.get();
        let mut announcements = self.commit_announcements.borrow_mut();
        if commit <= announcements.learners {
            return None;
        }
        announcements.learners = commit;
        Some(CommitEntry::new(
            self.group,
            self.partition_incarnation(),
            self.view.get(),
            commit,
            self.heartbeat_watermark.get().1,
            HeartbeatState::Eager,
            self.replica.get(),
            self.configuration_epoch(),
        ))
    }

    /// The `Commit`s owed since [`Self::request_eager_commit`], unless the
    /// backups learn `commit_min` from a prepare already sent.
    fn eager_commit_actions(&self) -> Vec<VsrAction> {
        // A stale primary leaves the probe to `handle_commit_message_timeout`.
        if !self.is_acting_primary() || self.has_observed_newer_view() {
            return Vec::new();
        }
        let commit_min = self.commit_min.get();
        let carried = self
            .pipeline
            .borrow()
            .entry_by_op(self.sequencer.current_sequence())
            .is_some_and(|entry| entry.header.commit >= commit_min);
        if carried {
            return Vec::new();
        }
        let mut announcements = self.commit_announcements.borrow_mut();
        (0..self.replica_count.get())
            .filter(|&replica| replica != self.replica.get())
            .filter_map(|replica| {
                let commit = announcements.take_owed(replica, commit_min)?;
                Some(self.commit_message(Some(replica), commit, HeartbeatState::Eager))
            })
            .collect()
    }

    pub(super) fn commit_heartbeat(&self, heartbeat_state: HeartbeatState) -> VsrAction {
        // Don't advertise a commit point we haven't locally executed yet.
        // After view change the new primary may have commit_min < commit_max
        // until commit_journal catches up. Send commit_min (what we've
        // actually applied) so backups don't advance past us.
        let commit = self.commit_min.get();
        self.commit_announcements
            .borrow_mut()
            .record_broadcast(commit);
        self.commit_message(None, commit, heartbeat_state)
    }

    fn commit_message(
        &self,
        target: Option<u8>,
        commit: u64,
        heartbeat_state: HeartbeatState,
    ) -> VsrAction {
        let ts = self.heartbeat_watermark.get().1 + 1;
        self.heartbeat_watermark.set((self.view.get(), ts));
        let now = self.now_ticks();
        let now_micros = self.message_bus.monotonic_micros();
        let schedule = self.heartbeat_schedule.get();
        let idle = self.group_idle.get();
        let window = schedule.quorum_window_ticks(idle);
        let window_micros = schedule.quorum_window_micros(idle);
        let mut sent = self.heartbeats_sent.borrow_mut();
        while sent.front().is_some_and(|hb| {
            hb.sent_tick.saturating_add(window) <= now
                || hb.sent_micros.saturating_add(window_micros) <= now_micros
        }) {
            let _: Option<SentHeartbeat> = sent.pop_front();
        }
        sent.push_back(SentHeartbeat {
            seq: ts,
            sent_tick: now,
            sent_micros: now_micros,
        });

        VsrAction::SendCommit {
            view: self.view.get(),
            commit,
            group: self.group,
            timestamp_monotonic: ts,
            heartbeat_state,
            target,
        }
    }
}
