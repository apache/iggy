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
    ContradictionSource, PipelineEntry, Sequencer, StartViewRefusal, StateTransferStage, Status,
    VsrAction, VsrConsensus,
};

use crate::vsr_timeout::TimeoutKind;
use crate::{
    ControlActionLogEvent, DvcHeaderKind, DvcSuffix, MergedLog, Pipeline, PlaneKind,
    ReplicaLogContext, SimEventKind, StoredDvc, ViewChangeReason, dvc_count, dvc_header_kind,
    dvc_suffix_decode, emit_replica_event, emit_sim_event,
};
use iggy_binary_protocol::{
    CHECKSUM_UNSEALED, DoViewChangeHeader, PrepareHeader, RequestStartViewHeader,
    StartViewChangeHeader, StartViewHeader,
};
use message_bus::MessageBus;
use server_common::sharding::METADATA_GROUP;
use std::ops::ControlFlow;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// Handle a received `StartViewChange` message.
    ///
    /// For a higher view it is a vote to leave this view for that one. This
    /// replica joins the vote only as `Self::joins_view_change_vote` allows,
    /// and enters the view once a view-change quorum voted for it, its own vote
    /// included. A replica that votes stays in its view meanwhile.
    ///
    /// For the view this replica changes to, it sends its `DoViewChange` once a
    /// view-change quorum voted for that view. With `2f + 1` replicas that is the
    /// vote of `f` other replicas, as in the paper.
    ///
    /// # Panics
    /// If `header.group` does not match this replica's namespace.
    pub fn handle_start_view_change(
        &self,
        plane: PlaneKind,
        header: &StartViewChangeHeader,
    ) -> Vec<VsrAction> {
        assert_eq!(header.group, self.group, "SVC routed to wrong group");
        if self.is_learner() || self.awaits_recovery_view() {
            return Vec::new();
        }
        // A recovering replica is quorum-invisible: it lost (or cannot trust)
        // its durable state, so it must not vote history into existence. The
        // election proceeds among the peers; its conclusion reaches this
        // replica via StartView, which recovery accepts. The empty vote
        // carries no history, so it is no exception.
        if self.status.get() == Status::Recovering {
            return self
                .empty_do_view_change(plane, header.view)
                .into_iter()
                .collect();
        }
        let from_replica = header.replica;
        let msg_view = header.view;

        if msg_view > self.view.get() {
            if !self.joins_view_change_vote(from_replica, msg_view) {
                // A peer may time out a few ticks before us. Give our own vote
                // an earlier turn once due, without counting the peer's vote.
                if matches!(plane, PlaneKind::Partitions)
                    && self.status.get() == Status::Normal
                    && !self.is_acting_primary()
                    && !self.votes_to_leave_view()
                    && !self.has_observed_newer_view()
                {
                    self.timeouts.borrow_mut().early_view_change = true;
                }
                return Vec::new();
            }
            return self.count_view_change_vote(
                plane,
                msg_view,
                Some(from_replica),
                ViewChangeReason::ReceivedStartViewChange,
            );
        }

        // Normal operation has no use for a vote for its own view, and a replica
        // that votes for the next view dropped the votes for this one.
        if msg_view < self.view.get()
            || self.status.get() != Status::ViewChange
            || self.votes_to_leave_view()
        {
            return Vec::new();
        }
        let _: bool = self
            .start_view_change_from_all_replicas
            .borrow_mut()
            .insert(from_replica as usize);
        self.send_do_view_change_on_votes(plane)
    }

    /// Send the `DoViewChange` of this replica once a view-change quorum, this
    /// replica included, voted for the view it changes to. A `DoViewChange` pulls
    /// every replica into its view, so fewer votes than that can depose a primary
    /// that the rest still hear.
    pub(super) fn send_do_view_change_on_votes(&self, plane: PlaneKind) -> Vec<VsrAction> {
        let mut actions = Vec::new();
        if !self.sent_own_do_view_change.get()
            && self.svc_count_excluding_self() + 1 >= self.quorum_view_change()
        {
            self.sent_own_do_view_change.set(true);

            let primary_candidate = self.primary_index(self.view.get());
            let current_op = self.sequencer.current_sequence();
            let commit = self.dvc_commit();

            // Start DVC timeout
            self.timeouts
                .borrow_mut()
                .start(TimeoutKind::DoViewChangeMessage);

            let action = self.build_do_view_change(primary_candidate);
            emit_sim_event(
                SimEventKind::ControlMessageScheduled,
                &ControlActionLogEvent::from_vsr_action(
                    ReplicaLogContext::from_consensus(self, plane),
                    &action,
                ),
            );
            actions.push(action);

            // If we are the primary candidate, record our own DVC
            if primary_candidate == self.replica.get() {
                let own_dvc = StoredDvc {
                    replica: self.replica.get(),
                    log_view: self.log_view_claim(),
                    op: current_op,
                    commit,
                    suffix: self.local_dvc_suffix(),
                    untrusted_log: self.advertises_untrusted_log(),
                    log_scanned: true,
                };
                let _: bool = self.record_dvc(own_dvc);

                // `complete_view_change_as_primary` latches only once the merge
                // decides, so an undecidable quorum stays open to later DVCs.
                if !self.do_view_change_quorum.get()
                    && dvc_count(&self.dvc_quorum()) >= self.quorum_view_change()
                {
                    actions.extend(self.complete_view_change_as_primary(plane));
                }
            }
        }

        actions
    }

    /// The `commit` this replica advertises in a `DoViewChange`, and in any
    /// `StartView` it announces.
    ///
    /// `commit_max`, not `commit_min`: the new primary floors its pipeline rebuild
    /// at `max(commit)` across the quorum, and only `commit_max` bounds that range
    /// to the pipeline depth. `commit_min` can lag far enough to overflow the
    /// rebuild; `CommitJournal` replays the committed-but-unapplied tail instead.
    ///
    /// Clamped to `op`, since a backup learns `commit_max` from a heartbeat before
    /// the prepares and `DoViewChangeHeader::validate` rejects `commit > op`.
    /// Lossless for the rebuild floor: quorum intersection guarantees some sender
    /// whose head covers the true commit point carries it.
    #[must_use]
    pub fn dvc_commit(&self) -> u64 {
        let op = self.sequencer.current_sequence();
        self.commit_max.get().min(op)
    }

    /// Build this replica's `DoViewChange` for the current view.
    pub(super) fn build_do_view_change(&self, target: u8) -> VsrAction {
        let commit = self.dvc_commit();
        self.vote_view
            .set(self.vote_view.get().max(self.view.get()));
        VsrAction::SendDoViewChange {
            view: self.view.get(),
            target,
            log_view: self.log_view_claim(),
            op: self.sequencer.current_sequence(),
            commit,
            group: self.group,
            suffix: self.local_dvc_suffix(),
            untrusted_log: self.advertises_untrusted_log(),
            log_scanned: true,
        }
    }

    /// The `DoViewChange` a recovering replica barred from electing sends in
    /// answer to a `StartViewChange` for `view`, or `None` when it must stay
    /// silent. Never in answer to a `DoViewChange`: see `handle_do_view_change`.
    ///
    /// Without it a group whose every log is untrusted could never start a
    /// view, since that takes every replica reporting and a barred replica
    /// waits for a `StartView` instead. The vote holds no log: flagged
    /// untrusted and not scanned, at `log_view` 0 with nothing in it, it nacks
    /// nothing, offers nothing and commits nothing, so it counts toward every
    /// replica reporting and decides nothing else. It also leaves this replica
    /// `Recovering` in its own view and never makes it a candidate: it waits for
    /// the `StartView` and the state transfer it was waiting for already.
    ///
    /// Only where a recovered log can be untrusted. A fenced metadata replica
    /// elects on its untrusted log instead.
    pub(super) fn empty_do_view_change(&self, plane: PlaneKind, view: u32) -> Option<VsrAction> {
        if self.is_learner()
            || self.recovered_log_complete.get()
            || self.recovery_election_allowed.get()
            || view < self.view.get()
            || self.is_primary_for_view(view)
        {
            return None;
        }
        self.vote_view.set(self.vote_view.get().max(view));
        let action = VsrAction::SendDoViewChange {
            view,
            target: self.primary_index(view),
            log_view: 0,
            op: 0,
            commit: 0,
            group: self.group,
            suffix: DvcSuffix::empty(),
            untrusted_log: true,
            log_scanned: false,
        };
        emit_sim_event(
            SimEventKind::ControlMessageScheduled,
            &ControlActionLogEvent::from_vsr_action(
                ReplicaLogContext::from_consensus(self, plane),
                &action,
            ),
        );
        Some(action)
    }

    /// Decode a peer's suffix, or `None` to drop the whole `DoViewChange`.
    ///
    /// A suffix that will not decode makes the numbers untrustworthy too. Dropping
    /// the message lets the sender's retransmit try again, rather than seating a
    /// vote whose nacks and offered bodies cannot be placed against an op.
    fn decode_peer_suffix(
        &self,
        header: &DoViewChangeHeader,
        suffix_body: &[u8],
    ) -> Option<DvcSuffix> {
        match dvc_suffix_decode(
            suffix_body,
            header.op,
            header.nack_bitset,
            header.present_bitset,
        ) {
            Ok(suffix) => Some(suffix),
            Err(error) => {
                tracing::warn!(
                    target: "consensus::impls",
                    replica = self.replica.get(),
                    from_replica = header.replica,
                    view = header.view,
                    op = header.op,
                    "dropping do_view_change with an unreadable suffix: {error}"
                );
                None
            }
        }
    }

    /// `suffix_body` is the sender's uncommitted-suffix headers. Empty from a peer
    /// unable to snapshot one, which then contributes numbers only.
    ///
    /// # Panics
    /// If `header.group` does not match this replica's namespace.
    pub fn handle_do_view_change(
        &self,
        plane: PlaneKind,
        header: &DoViewChangeHeader,
        suffix_body: &[u8],
    ) -> Vec<VsrAction> {
        assert_eq!(header.group, self.group, "DVC routed to wrong group");
        if self.is_learner() {
            return Vec::new();
        }
        // Quorum-invisible while recovering (see handle_start_view_change):
        // a recovering replica must not collect DVCs and crown itself. Nor does
        // it answer one with its empty vote: DVCs are broadcast, so two barred
        // replicas would answer each other's empty votes forever. The
        // candidate's SVC retransmits keep soliciting the vote instead.
        if self.status.get() == Status::Recovering {
            return Vec::new();
        }
        let from_replica = header.replica;
        // `merge_quorums` stops waiting for a retired voter, so its vote must not
        // count either. A parked vote replayed after the retirement ends here.
        if self.is_retired_member(from_replica) {
            return Vec::new();
        }
        // Refused before the vote can pull this replica into its view: an earlier
        // life of the sender may have sent it before losing what it promised.
        if !self.admits_vote_of(from_replica, header.incarnation) {
            return self
                .peer_challenge(from_replica)
                .map(|challenge| VsrAction::SendRecoveryChallenge {
                    member: from_replica,
                    challenge,
                })
                .into_iter()
                .collect();
        }
        let msg_view = header.view;
        let msg_log_view = header.log_view;
        let msg_op = header.op;
        let msg_commit = header.commit;

        let Some(msg_suffix) = self.decode_peer_suffix(header, suffix_body) else {
            return Vec::new();
        };

        // Ignore DVCs for old views, and for views below one this life voted in:
        // it may acknowledge nothing there, so it must neither enter nor lead one.
        if msg_view < self.view.get() || msg_view < self.vote_view.get() {
            return Vec::new();
        }

        let mut actions = Vec::new();

        let dvc = StoredDvc {
            replica: from_replica,
            log_view: msg_log_view,
            op: msg_op,
            commit: msg_commit,
            suffix: msg_suffix,
            untrusted_log: header.untrusted_log(),
            log_scanned: header.log_scanned(),
        };
        // The sender of a real DVC for a higher view counted a view-change quorum
        // of votes for that view. A barred replica sends its empty vote to answer
        // any `StartViewChange`, a vote nobody joined included, so that one counts
        // only as the vote of its sender.
        if msg_view > self.view.get() {
            if dvc.is_empty_vote() {
                if !self.joins_view_change_vote(from_replica, msg_view) {
                    return actions;
                }
                actions.extend(self.count_view_change_vote(
                    plane,
                    msg_view,
                    Some(from_replica),
                    ViewChangeReason::ReceivedDoViewChange,
                ));
                if self.view.get() != msg_view {
                    return actions;
                }
            } else {
                actions.extend(self.enter_view_change(
                    plane,
                    msg_view,
                    ViewChangeReason::ReceivedDoViewChange,
                ));
            }
        }

        // Only the primary candidate processes DVCs for quorum
        if !self.is_primary_for_view(self.view.get()) {
            return actions;
        }

        // Must be in view change to process DVCs
        if self.status.get() != Status::ViewChange {
            return actions;
        }

        let current_op = self.sequencer.current_sequence();
        // commit_max clamped to op: see `handle_start_view_change`.
        let commit = self.commit_max.get().min(current_op);

        // If we haven't sent our own DVC yet, record it. The merge counts it
        // like a sent one, so it fences acks below this view the same way.
        if !self.sent_own_do_view_change.get() {
            self.sent_own_do_view_change.set(true);
            self.vote_view
                .set(self.vote_view.get().max(self.view.get()));

            let own_dvc = StoredDvc {
                replica: self.replica.get(),
                log_view: self.log_view_claim(),
                op: current_op,
                commit,
                suffix: self.local_dvc_suffix(),
                untrusted_log: self.advertises_untrusted_log(),
                log_scanned: true,
            };
            let _: bool = self.record_dvc(own_dvc);
        }

        // A retransmit changes nothing the last merge did not already see.
        if !self.record_dvc(dvc) {
            return actions;
        }
        self.record_vote_history(header);

        // `complete_view_change_as_primary` latches only once the merge decides,
        // so an undecidable quorum re-merges as each further DVC lands.
        if !self.do_view_change_quorum.get()
            && dvc_count(&self.dvc_quorum()) >= self.quorum_view_change()
        {
            actions.extend(self.complete_view_change_as_primary(plane));
        }

        actions
    }

    fn record_vote_history(&self, header: &DoViewChangeHeader) {
        let bit = 1 << header.replica;
        if header.copy_gone() {
            self.gone_votes.set(self.gone_votes.get() | bit);
        } else if header.no_history_record() {
            self.unrecorded_votes.set(self.unrecorded_votes.get() | bit);
        }
    }

    /// Begin the view probe: broadcast `RequestStartView` and keep
    /// re-broadcasting on `TimeoutKind::RequestStartViewMessage` until the
    /// current view's primary answers with a targeted `StartView` (or an
    /// election's `StartView` adopts this replica first). The replica sits
    /// in `Status::Recovering` meanwhile: it acks nothing, votes in no
    /// election, and initiates nothing.
    /// Returns nothing: the first probe rides the
    /// `RequestStartViewMessage` timeout (~1s after boot), by which point
    /// the replica mesh -- absent entirely at the boot-time call sites --
    /// has formed. Emitting an action here implied a send that never
    /// happened.
    pub fn begin_view_probe(&self) {
        if self.is_learner() {
            return;
        }
        tracing::info!(
            target: "consensus::impls",
            replica = self.replica.get(),
            namespace_raw = self.group,
            "beginning view probe"
        );
        // Only the caller knows whether the log survived: see
        // `handle_normal_heartbeat_timeout`.
        self.probing_acknowledged_log.set(false);
        self.status.set(Status::Recovering);
        self.probe_attempts.set(0);
        self.withdraw_view_change_vote();
        // A primary that steps down here leaves its view as surely as one that
        // starts a view change, so its waiters retry on the next primary. The
        // parked log stays: a backup checks repaired bodies against it.
        self.release_waiters();
        self.heartbeat_due.set(false);
        let mut timeouts = self.timeouts.borrow_mut();
        timeouts.stop(TimeoutKind::Prepare);
        timeouts.stop(TimeoutKind::CommitMessage);
        timeouts.stop(TimeoutKind::CheckQuorum);
        timeouts.stop(TimeoutKind::NormalHeartbeat);
        timeouts.stop(TimeoutKind::DoViewChangeMessage);
        timeouts.stop(TimeoutKind::ViewChangeStatus);
        timeouts.start(TimeoutKind::RequestStartViewMessage);
    }

    /// Arm state transfer for a cluster restart: the replica will replace
    /// its snapshot-shaped state from the live primary the view probe finds
    /// (the shard's transfer session drives the stage from there). If the
    /// probe exhausts instead -- full-cluster bootstrap, nobody to fetch
    /// from -- the election fallback clears the stage and local recovery
    /// stands.
    pub fn begin_state_transfer_await(&self) {
        self.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    }

    /// Record that a message stamped with `view` arrived that this replica
    /// could not process because the view is ahead of its own. Monotone: only
    /// a value strictly above the current record moves it. Called from the two
    /// ingress paths that drop newer-view traffic (`handle_commit` and
    /// `replicate_preflight`); read by the heartbeat-timeout handler to choose
    /// catch-up over election.
    pub fn observe_newer_view(&self, view: u32) {
        if view > self.observed_newer_view.get() {
            self.observed_newer_view.set(view);
        }
    }

    /// Record a frame from `replica` stamped with `view`, if `replica` is that
    /// view's primary. Monotone in `view`.
    pub fn observe_primary(&self, view: u32, replica: u8) {
        if replica != self.primary_index(view) {
            return;
        }
        if self
            .observed_primary
            .get()
            .is_none_or(|(observed_view, _)| view > observed_view)
        {
            self.observed_primary.set(Some((view, replica)));
        }
    }

    /// Drop the observed primary if it is `replica`, after a request to it
    /// failed. A dead primary sends nothing newer, so a kept hint would steer
    /// every later rotation back to it.
    pub fn forget_primary(&self, replica: u8) {
        if self
            .observed_primary
            .get()
            .is_some_and(|(_, observed)| observed == replica)
        {
            self.observed_primary.set(None);
        }
    }

    /// The replica most likely to be the group's primary, or `None` when this
    /// replica cannot tell.
    ///
    /// `primary_index(view)` only while `view` is the view the log was adopted
    /// in: past it, `view` may have climbed through elections nobody joined.
    /// An observed primary counts only from `log_view` on, because below it the
    /// group has provably moved on.
    #[must_use]
    pub fn primary_hint(&self) -> Option<u8> {
        let log_view = self.log_view.get();
        if let Some((view, replica)) = self.observed_primary.get()
            && view >= log_view
        {
            return Some(replica);
        }
        let view = self.view.get();
        (view == log_view).then(|| self.primary_index(view))
    }

    /// Where this replica stands in a state transfer. See
    /// [`StateTransferStage`].
    #[must_use]
    pub const fn state_transfer_stage(&self) -> StateTransferStage {
        self.state_transfer_stage.get()
    }

    /// # Panics
    /// On an illegal stage transition (see
    /// [`StateTransferStage::valid_transition`]).
    pub fn set_state_transfer_stage(&self, to: StateTransferStage) {
        let from = self.state_transfer_stage.get();
        assert!(
            StateTransferStage::valid_transition(from, to),
            "state transfer stage transition {from:?} -> {to:?} is illegal"
        );
        tracing::info!(
            target: "consensus::impls",
            replica = self.replica.get(),
            namespace_raw = self.group,
            ?from,
            ?to,
            "state transfer stage"
        );
        self.state_transfer_stage.set(to);
    }

    /// Peer side of the probe (sent by a Recovering replica at boot, or by
    /// a `ViewChange` backup whose copy of the concluding `StartView` was
    /// lost). Only the current view's PRIMARY answers, with a `StartView`;
    /// backups stay silent and the prober retries. Two probes move the group
    /// instead of drawing an answer:
    ///
    /// - A probe FROM the replica that is the current view's primary-by-index
    ///   proves that primary cannot lead (a probing replica has either lost
    ///   its state or abandoned the view), so a peer receiving it votes for
    ///   the next view immediately instead of waiting out the heartbeat
    ///   timeout on a slot known to be dead.
    /// - A probe from a voter of this configuration stamped with a view above
    ///   the primary's own makes the primary enter a view change, because the
    ///   prober refuses every `StartView` below its view.
    ///
    /// # Panics
    /// Panics when the probe is routed to the wrong group.
    pub fn handle_request_start_view(
        &self,
        plane: PlaneKind,
        header: &RequestStartViewHeader,
    ) -> Vec<VsrAction> {
        assert_eq!(
            header.group, self.group,
            "RequestStartView routed to wrong group"
        );
        if self.is_learner() || self.status.get() != Status::Normal {
            return Vec::new();
        }
        if header.replica == self.replica.get() {
            return Vec::new();
        }
        if self.primary_index(self.view.get()) == header.replica {
            // Probes are re-broadcast on a timer, so delayed duplicates are
            // the normal case, and `primary_index` is view % replica_count:
            // a stale probe from replica R re-matches every replica_count
            // views. Only a probe stamped with the CURRENT view proves the
            // current primary is the one probing; anything else falls
            // through (a backup answers nothing, and the true primary of a
            // newer view answers with its StartView).
            if header.view == self.view.get() {
                return self.vote_for_next_view(plane, ViewChangeReason::PrimaryProbedView);
            }
            return Vec::new();
        }
        if !self.is_primary() || self.ceded_primaryship.get() {
            return Vec::new();
        }
        // A primary mid-transition (log_view lagging) has no settled
        // frontier to publish yet.
        if self.log_view.get() != self.view.get() {
            return Vec::new();
        }
        // The prober's view is above this one, and it refuses every `StartView`
        // below its view. Lead the group up to it, as a TigerBeetle replica
        // joins the view change of a message from a newer view. Only a voter of
        // this configuration can pull the group along: a frame of another epoch
        // names a member index of another roster. A prober that is the primary
        // of its own view cannot lead it, as above, so the group goes one view
        // further.
        if header.view > self.view.get()
            && header.replica < self.replica_count.get()
            && header.configuration_epoch == self.configuration_epoch.get()
        {
            let target = if self.primary_index(header.view) == header.replica {
                header.view.checked_add(1)
            } else {
                Some(header.view)
            };
            return target.map_or_else(Vec::new, |view| {
                self.enter_view_change(
                    plane,
                    view.max(self.vote_view.get()),
                    ViewChangeReason::ProbeFromNewerView,
                )
            });
        }
        vec![self.start_view_reply(header)]
    }

    /// The `StartView` that a settled primary sends a learner that asks for
    /// it, or nothing. It never moves the group: a learner, or a voter of an
    /// older configuration that repairs through the learner path, cannot pull
    /// the group along.
    ///
    /// # Panics
    /// Panics when the probe is routed to the wrong group.
    #[must_use]
    pub fn learner_start_view(&self, header: &RequestStartViewHeader) -> Option<VsrAction> {
        assert_eq!(
            header.group, self.group,
            "RequestStartView routed to wrong group"
        );
        (!self.is_learner()
            && self.status.get() == Status::Normal
            && self.is_primary()
            && !self.ceded_primaryship.get()
            && self.log_view.get() == self.view.get())
        .then(|| self.start_view_reply(header))
    }

    /// The `StartView` of the current view, addressed to the prober alone.
    fn start_view_reply(&self, header: &RequestStartViewHeader) -> VsrAction {
        // Echo the requester's incarnation so it can prove this StartView
        // post-dates its restart (a probe reply, not a stale in-flight message).
        // Addressed to the requester alone: the nonce proves freshness for that
        // replica only, and a peer recovering at the same time would read it as
        // foreign and reject a StartView that is in fact current.
        VsrAction::SendStartView {
            view: self.view.get(),
            op: self.sequencer.current_sequence(),
            commit: self.dvc_commit(),
            incarnation: header.incarnation,
            target: Some(header.replica),
            // A prober can hold a different entry at an op at or below this
            // commit point, left from a view whose entry the change truncated.
            // Without the canonical headers it cannot know, so it adopts the
            // commit point and applies its own stale entry.
            suffix: self.local_dvc_suffix().headers().to_vec(),
            group: self.group,
        }
    }

    /// Set the commit floor after journal repair filled `(floor, commit_max]`:
    /// everything at or below `floor` is represented by this replica's
    /// recovered durable state (segments + offset files), proven by the
    /// serving peer answering `RangeEvicted { retained_from = floor + 1 }`.
    /// Unlike the retired first-commit fast-forward, ops in the repair window
    /// are journaled and WALKED, never skipped.
    ///
    /// # Panics
    /// Panics when `floor` would rewind the already-executed `commit_min`.
    pub fn set_commit_floor(&self, floor: u64) {
        let current = self.commit_min.get();
        assert!(
            current <= floor,
            "commit floor {floor} may not rewind commit_min {current}"
        );
        self.commit_min.set(floor);
        // The view-log proof was taken from the old commit point. A missing op the
        // floor now covers is applied state that peers have compacted: every repair
        // window opened at it draws `RangeEvicted`, and the proof it would close
        // keeps the commit walk fenced. Drop it so the plane re-derives the proof
        // from the new floor.
        if self
            .view_log_missing_op
            .get()
            .is_some_and(|missing| missing <= floor)
        {
            self.view_log_missing_op.set(None);
            self.view_log_unproven_through.set(u64::MAX);
            self.invalidate_local_dvc_suffix();
        }
    }

    /// Adopt a state-transfer checkpoint at `commit_op`, whose prepare has
    /// `checksum`, and clear the pipeline. The last prepare checksum becomes
    /// `checksum` only when the head moves to `commit_op`: a head above it keeps
    /// its own, and without a checksum it stays as it is.
    ///
    /// Raises the commit floor and never lowers the head. A head above the
    /// checkpoint came from an adopted `StartView` or from prepares journaled
    /// before the install wiped the journal, and the `DoViewChange` suffix still
    /// reaches up to it, so a rewound sequencer would stamp a vote whose header op
    /// disagrees with its own suffix. Journal repair fetches the ops between the
    /// checkpoint and the head, as after a restart.
    pub fn install_checkpoint(&self, commit_op: u64, checksum: Option<u128>) {
        if commit_op > self.commit_min.get() {
            self.set_commit_floor(commit_op);
        }
        if commit_op >= self.sequencer.current_sequence() {
            self.sequencer.set_sequence(commit_op);
            if let Some(checksum) = checksum {
                self.set_last_prepare_checksum(checksum);
            }
        }
        self.clear_pipeline();
        self.advance_commit_max(commit_op);
        // A checkpoint above the head of an adopted `StartView` holds every op that
        // log names, so an open proof has nothing left to check. The parked log goes
        // too: the plane reads its head as the log head, now below the commit floor.
        // A primary-elect keeps its parked log: its view starts from that log.
        let covers_adopted_log = self.view_log_unproven.get()
            && !self.is_primary_elect()
            && self
                .pending_view_log
                .borrow()
                .as_ref()
                .is_some_and(|pending| pending.op_head < commit_op);
        if covers_adopted_log {
            *self.pending_view_log.borrow_mut() = None;
            self.settle_view_log_proof();
        }
    }

    pub(super) fn finish_view_probe(&self) {
        self.probe_attempts.set(0);
        self.timeouts
            .borrow_mut()
            .stop(TimeoutKind::RequestStartViewMessage);
    }

    /// Decide which head to adopt from a `StartView`, and record the view's
    /// canonical headers when it carried any.
    ///
    /// Headers go in `pending_view_log`, not the journal: a journal entry is a
    /// header plus its body, and a backup adopting a view usually holds neither.
    /// Keeping them lets the repair ingest reject a body that disagrees with what
    /// the view decided, which is what makes fetching by op number safe.
    ///
    /// Falls back to the announced `op` on an empty body (probe answer, stale-view
    /// correction).
    fn adopt_start_view_suffix(&self, header: &StartViewHeader, suffix: &DvcSuffix) -> u64 {
        let headers = suffix.headers();
        if headers.is_empty() && !self.view_log_unproven() {
            return header.op;
        }
        *self.pending_view_log.borrow_mut() = Some(MergedLog {
            op_head: header.op,
            commit_max: header.commit,
            headers: headers.to_vec(),
            committed_elsewhere: Vec::new(),
        });
        header.op
    }

    /// True when `headers` name a different prepare than this replica applied at
    /// some op at or below `commit_min`. The caller refuses the log that carried
    /// them.
    ///
    /// Quorum intersection puts every committed op in each later view's log, so a
    /// mismatch means a quorum decided a log that contradicts a committed op.
    /// Adopting it, or reading its prepare as an old retransmit, hides the loss.
    ///
    /// `applied_at` answers the header of the prepare this replica applied at an
    /// op, `None` once the journal no longer holds it. Only ops it answers for are
    /// compared, and an unsealed checksum on either side carries no identity, so
    /// a healthy replica never trips this.
    ///
    /// `view` is the view of the message that carried the log. The first
    /// contradiction in each newer view is logged with both checksums and
    /// counted. A redelivered `StartView` or a retransmitted prepare of that view
    /// is refused without either, so a peer that keeps resending cannot flood
    /// the log.
    pub fn contradicts_applied_log<'a>(
        &self,
        plane: PlaneKind,
        source: ContradictionSource,
        view: u32,
        headers: impl IntoIterator<Item = &'a PrepareHeader>,
        applied_at: impl Fn(u64) -> Option<PrepareHeader>,
    ) -> bool {
        let commit_min = self.commit_min();
        let contradiction = headers
            .into_iter()
            .filter(|header| {
                header.op <= commit_min && dvc_header_kind(header) == DvcHeaderKind::Valid
            })
            .find_map(|header| {
                applied_at(header.op)
                    .filter(|applied| {
                        applied.checksum != header.checksum
                            && applied.checksum != CHECKSUM_UNSEALED
                            && header.checksum != CHECKSUM_UNSEALED
                    })
                    .map(|applied| (header, applied))
            });
        let Some((header, applied)) = contradiction else {
            return false;
        };
        if self
            .contradiction_reported_view
            .get()
            .is_some_and(|reported| reported >= view)
        {
            return true;
        }
        self.contradiction_reported_view.set(Some(view));
        self.applied_log_contradictions
            .set(self.applied_log_contradictions.get().saturating_add(1));
        tracing::error!(
            target: "consensus::impls",
            plane = plane.as_str(),
            group = self.group,
            replica = self.replica.get(),
            view = self.view.get(),
            message_view = view,
            ?source,
            op = header.op,
            commit_min,
            applied_checksum = applied.checksum,
            announced_checksum = header.checksum,
            "refusing a log that names a different prepare at op {} than this replica \
             applied: a quorum decided a log that contradicts a committed op",
            header.op
        );
        true
    }

    /// Views whose logs [`Self::contradicts_applied_log`] refused since boot.
    #[must_use]
    pub const fn applied_log_contradictions(&self) -> u64 {
        self.applied_log_contradictions.get()
    }

    /// Views counted by [`Self::applied_log_contradictions`] since the last
    /// call. The total keeps counting, so invariants still read it whole.
    #[must_use]
    pub const fn take_applied_log_contradictions(&self) -> u64 {
        let total = self.applied_log_contradictions.get();
        total - self.applied_log_contradictions_taken.replace(total)
    }

    /// [`Self::handle_start_view_guarded`] for a caller that cannot read back the
    /// prepares it applied.
    ///
    /// # Panics
    /// If `header.group` does not match this replica's namespace.
    pub fn handle_start_view(
        &self,
        plane: PlaneKind,
        header: &StartViewHeader,
        suffix_body: &[u8],
    ) -> Vec<VsrAction> {
        self.handle_start_view_guarded(plane, header, suffix_body, |_| None)
            .unwrap_or_default()
    }

    /// [`Self::try_handle_start_view`] for a caller that only needs to know
    /// whether the `StartView` was refused.
    ///
    /// # Panics
    /// If `header.group` does not match this replica's namespace.
    pub fn handle_start_view_guarded(
        &self,
        plane: PlaneKind,
        header: &StartViewHeader,
        suffix_body: &[u8],
        applied_at: impl Fn(u64) -> Option<PrepareHeader>,
    ) -> Option<Vec<VsrAction>> {
        self.try_handle_start_view(plane, header, suffix_body, applied_at)
            .ok()
    }

    /// Handle a received `StartView` message (backups only).
    ///
    /// "When other replicas receive the STARTVIEW message, they replace their log
    /// with the one in the message, set their op-number to that of the latest entry
    /// in the log, set their view-number to the view number in the message, change
    /// their status to normal, and send `PrepareOK` for any uncommitted ops."
    ///
    /// # Panics
    /// If `header.group` does not match this replica's namespace.
    /// # Client-table maintenance
    ///
    /// Backups maintain the client-table during normal operation via
    /// `commit_journal` in `on_replicate`, which walks the WAL and updates
    /// the client table for each committed op. The WAL survives view changes,
    /// so the new primary can process any committed op it received.
    ///
    /// Gap: if a backup never received a prepare (lost message),
    /// `commit_journal` stops at the gap. Requires message repair.
    /// `suffix_body` is the message body: the view's canonical headers, empty
    /// when the announcement carries numbers only.
    ///
    /// # Errors
    /// Refuses a `StartView` that would be adopted, and nothing changed: its
    /// body is malformed or names another group, or its headers contradict a
    /// prepare `applied_at` reports (see [`Self::contradicts_applied_log`]).
    pub fn try_handle_start_view(
        &self,
        plane: PlaneKind,
        header: &StartViewHeader,
        suffix_body: &[u8],
        applied_at: impl Fn(u64) -> Option<PrepareHeader>,
    ) -> Result<Vec<VsrAction>, StartViewRefusal> {
        assert_eq!(header.group, self.group, "SV routed to wrong group");
        if let ControlFlow::Break(actions) = self.filter_start_view(header) {
            return Ok(actions);
        }
        let msg_view = header.view;
        let msg_op = header.op;
        let msg_commit = header.commit;

        let suffix = match dvc_suffix_decode(suffix_body, msg_op, 0, 0) {
            Ok(suffix) => suffix,
            Err(error) => {
                tracing::warn!(
                    target: "consensus::impls",
                    view = msg_view,
                    op = msg_op,
                    %error,
                    "refusing malformed StartView evidence"
                );
                return Err(StartViewRefusal::InvalidEvidence);
            }
        };
        let adopted = crate::AdoptedView {
            view: msg_view,
            group: self.group,
            partition_incarnation: self.partition_incarnation.get(),
            op_head: msg_op,
            commit_max: msg_commit,
            headers: suffix.headers().to_vec(),
        };
        if let Err(error) = adopted.validate(self.cluster, msg_view) {
            tracing::warn!(
                target: "consensus::impls",
                view = msg_view,
                op = msg_op,
                %error,
                "refusing mismatched StartView evidence"
            );
            return Err(StartViewRefusal::InvalidEvidence);
        }
        if self.contradicts_applied_log(
            plane,
            ContradictionSource::StartView,
            msg_view,
            suffix.headers(),
            applied_at,
        ) {
            return Err(StartViewRefusal::ContradictsAppliedLog(
                adopted.merged_log(),
            ));
        }

        Ok(self.adopt_start_view(plane, header, &suffix, adopted))
    }

    /// The checks that drop a `StartView` or take only its commit point, before
    /// its evidence is read. Breaks with the actions to return; continues when
    /// the `StartView` may be adopted.
    fn filter_start_view(&self, header: &StartViewHeader) -> ControlFlow<Vec<VsrAction>> {
        let from_replica = header.replica;
        let msg_view = header.view;
        let msg_op = header.op;
        let msg_commit = header.commit;

        if let Some(recovery) = self.recovery_view()
            && (!recovery.established
                || msg_view < recovery.highest
                || (msg_view == recovery.highest && header.incarnation != self.incarnation()))
        {
            return ControlFlow::Break(Vec::new());
        }
        // Verify sender is the primary for this view
        if self.primary_index(msg_view) != from_replica {
            return ControlFlow::Break(Vec::new());
        }

        // Ignore old views
        if msg_view < self.view.get() {
            return ControlFlow::Break(Vec::new());
        }

        // Incarnation guard. While Recovering (probing after a restart), only adopt
        // a StartView that is provably post-restart: a strictly newer view, a head
        // at or past ours, or one echoing our current incarnation (a reply to our
        // own probe). Otherwise it may be addressed to a previous incarnation still
        // in flight, and adopting it could install a stale head and let this replica
        // act in a view it will not remember after another crash. Inert when no
        // incarnation is set, as in tests.
        //
        // A zero `header.incarnation` makes no claim either way: it is what an
        // unsolicited StartView carries.
        // Classifying it stale would have this replica reject a current StartView
        // from a healthy primary purely because that primary is older, so it falls
        // through to the view checks that governed before the field existed.
        let self_incarnation = self.incarnation.get();
        if self.status.get() == Status::Recovering
            && self_incarnation != 0
            && header.incarnation != 0
            && msg_view <= self.view.get()
            && msg_op < self.sequencer.current_sequence()
            && header.incarnation != self_incarnation
        {
            tracing::debug!(
                target: "consensus::impls",
                replica = self.replica.get(),
                view = msg_view,
                op = msg_op,
                incarnation = header.incarnation,
                self_incarnation,
                "ignoring StartView while recovering: stale incarnation"
            );
            return ControlFlow::Break(Vec::new());
        }

        // Within one view the primary's log only grows. A Normal replica already
        // in that log_view must keep its acknowledged head when a StartView arrives
        // late or forwarded prepares overtake it. Only its commit watermark can advance.
        // A live replica that probes behind a newer view keeps its head too, as
        // it never restarted. A restarted replica re-derives its head from a
        // journal that can still hold a suffix the view discarded. Skipping on
        // that head would drop the answer to its own probe, and its election
        // would push the discarded suffix back.
        let head = self.sequencer.current_sequence();
        let status = self.status.get();
        let holds_acknowledged_head = status == Status::Normal
            || (status == Status::Recovering && self.probing_acknowledged_log.get());
        if holds_acknowledged_head
            && !self.view_log_unproven()
            && msg_view == self.log_view.get()
            && msg_op <= head
        {
            if msg_commit > self.commit_max() {
                self.advance_commit_max(msg_commit);
                return ControlFlow::Break(vec![VsrAction::CommitJournal]);
            }
            return ControlFlow::Break(Vec::new());
        }

        // Adoption may discard an uncommitted WAL suffix, never a committed prefix. A
        // newer view's head covers every op committed before that view, the skip
        // above keeps what a Normal replica acked in its view, and this guard keeps
        // what this replica knows is committed, except for commits it never held
        // (see `may_adopt_below_known_commit`). A restarted replica relies on no
        // StartView sent before its restart reaching it; the incarnation guard
        // enforces that for probe answers when incarnations are set.
        //
        // Adoption can leave the WAL above the adopted head. Consensus is sans-io and
        // cannot truncate it; the plane sweeps it on every adoption
        // (`reconcile_{metadata,partition}_view_divergence`, above-head branch)
        // before the primary's next prepare can land on a relic.
        if msg_op < self.commit_max() && !self.may_adopt_below_known_commit(msg_view, msg_op) {
            tracing::warn!(
                target: "consensus::impls",
                group = self.group,
                replica = self.replica.get(),
                current_view = self.view.get(),
                view = msg_view,
                op = msg_op,
                commit_min = self.commit_min(),
                commit_max = self.commit_max(),
                "ignoring StartView that omits known committed entries"
            );
            return ControlFlow::Break(Vec::new());
        }

        // We shouldn't process our own StartView
        if from_replica == self.replica.get() {
            return ControlFlow::Break(Vec::new());
        }

        ControlFlow::Continue(())
    }

    /// Whether a `StartView` of `msg_view` with head `msg_op` below
    /// `commit_max` discards only commits that this replica heard of and never
    /// held.
    ///
    /// Under `replicated` durability a view change can drop an op with every
    /// replica that held it (`MergeQuorums::unservable_discards`). A backup
    /// that learned of its commit from a heartbeat cannot bring it back, and
    /// refusing the view keeps it out of an idle group for good. Only a newer
    /// view than the log's can drop it: within one view the primary's log only
    /// grows, so a `StartView` of the log's own view below a known commit is
    /// a late one.
    ///
    /// A replica that waits for a transfer counts only its commit point as
    /// held, as the install replaces its log. A copy that lost its files never
    /// held the ops its sequencer names: that is the head of a view it adopted
    /// without them. A lagging backup can hold journaled ops above a gap, and
    /// this rule lets the view drop them. The drop is safe: they sit above the
    /// commit point, so nothing applied them, and the merge of the view already
    /// chose its log without them. Refusing the view would not bring them back,
    /// only keep this replica out of the group.
    fn may_adopt_below_known_commit(&self, msg_view: u32, msg_op: u64) -> bool {
        let held_head = if matches!(
            self.state_transfer_stage(),
            StateTransferStage::AwaitingTarget | StateTransferStage::Fetching
        ) {
            self.commit_min()
        } else {
            self.sequencer.current_sequence()
        };
        msg_view > self.log_view.get()
            && !self.recovered_log_complete.get()
            && msg_op >= self.commit_min()
            && msg_op >= self.commit_max().min(held_head)
    }

    /// Adopt the view of a `StartView` whose evidence passed: install its log,
    /// go `Normal` as a backup, and ack the ops above its commit point.
    fn adopt_start_view(
        &self,
        plane: PlaneKind,
        header: &StartViewHeader,
        suffix: &DvcSuffix,
        adopted: crate::AdoptedView,
    ) -> Vec<VsrAction> {
        let from_replica = header.replica;
        let msg_view = header.view;
        let msg_op = header.op;
        let msg_commit = header.commit;

        // Accept the StartView and transition to normal
        tracing::info!(
            target: "consensus::impls",
            replica = self.replica.get(),
            old_view = self.view.get(),
            new_view = msg_view,
            op = msg_op,
            commit = msg_commit,
            "adopting view from StartView"
        );
        // A StartView concluding around an in-flight view probe supersedes
        // it: the new primary's numbers are at least as fresh as any probe
        // answer.
        self.finish_view_probe();
        let needs_reconciliation = self.view_log_unproven.get()
            || self.status.get() != Status::Normal
            || self.log_view.get() != msg_view;
        if self.group != METADATA_GROUP && !self.view_log_unproven.get() {
            self.log_view_proven.set(self.log_view.get());
        }
        self.view.set(msg_view);
        self.log_view.set(msg_view);
        self.merge_deadlocked.set(false);
        self.status.set(Status::Normal);
        self.rejoined_on_recovered_log.set(false);
        self.probing_acknowledged_log.set(false);
        self.ceded_primaryship.set(false);
        // The view's log comes from a settled primary, but until repair fills this
        // replica's holes from it the log can still lack acknowledged ops, so a
        // later view change must not count it as trusted.
        if !needs_reconciliation {
            self.untrusted_log.set(false);
        }
        // The view lost commits this replica never held. Forget them, so that
        // the prepare that reuses one of their op numbers waits for its own.
        if msg_op < self.commit_max.get() {
            tracing::warn!(
                target: "consensus::impls",
                group = self.group,
                replica = self.replica.get(),
                view = msg_view,
                op = msg_op,
                commit_max = self.commit_max.get(),
                "adopting a view that lost ops this replica heard committed but never held"
            );
            self.commit_max.set(msg_commit.max(self.commit_min.get()));
        }
        self.advance_commit_max(msg_commit);
        self.reset_view_change_state();
        self.withdraw_view_change_vote();

        // Stale pipeline entries from the old view must be discarded
        self.view_log_unproven.set(needs_reconciliation);
        self.view_log_unproven_through.set(u64::MAX);
        self.view_log_missing_op.set(None);
        self.clear_pipeline();

        // Cross-check the announced head against the headers published with it: a
        // suffix head disagreeing with `header.op` means an inconsistently built
        // frame, and either value leaves this replica chasing an unservable head.
        let announced = self.adopt_start_view_suffix(header, suffix);
        *self.adopted_view.borrow_mut() = Some(adopted);
        self.adopted_view_dirty.set(true);
        // The snapshot describes the log of the previous `log_view`. A view that
        // keeps the head, the commit point and the journal would leave it
        // matching its tag, and the next vote would present it under this view.
        self.invalidate_local_dvc_suffix();
        self.sequencer.set_sequence(announced);
        // Settle a gated suffix's fate as a backup too, so a later election inherits
        // a decided barrier rather than a latched one.
        self.redecide_recovery_barrier(announced);

        // Update timeouts for normal backup operation
        {
            let mut timeouts = self.timeouts.borrow_mut();
            timeouts.stop(TimeoutKind::ViewChangeStatus);
            timeouts.stop(TimeoutKind::DoViewChangeMessage);
            timeouts.stop(TimeoutKind::RequestStartViewMessage);
            timeouts.start(TimeoutKind::NormalHeartbeat);
        }

        // Send PrepareOK for uncommitted ops that we actually have in the WAL.
        // The caller must verify each op exists before sending.
        emit_replica_event(
            SimEventKind::ReplicaStateChanged,
            &ReplicaLogContext::from_consensus(self, plane),
        );

        // CommitJournal so backup applies inherited ops to client_table now,
        // mirroring `complete_view_change_as_primary`. Without this, the
        // table lags until the next Commit heartbeat / Prepare, a
        // promoted-resigned-re-elected primary running register_preflight
        // in that window observes incomplete state.
        let mut actions = Vec::new();
        actions.push(VsrAction::CommitJournal);

        // The rule `send_prepare_ok` applies, kept on the sending side.
        if msg_commit < msg_op && !self.is_learner() && self.may_acknowledge() {
            let send_prepare_ok = VsrAction::SendPrepareOk {
                view: msg_view,
                from_op: msg_commit + 1,
                to_op: msg_op,
                target: from_replica,
                group: self.group,
            };
            emit_sim_event(
                SimEventKind::ControlMessageScheduled,
                &ControlActionLogEvent::from_vsr_action(
                    ReplicaLogContext::from_consensus(self, plane),
                    &send_prepare_ok,
                ),
            );
            actions.push(send_prepare_ok);
        }
        actions
    }
}
