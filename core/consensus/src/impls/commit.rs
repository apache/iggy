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
    CommitOutcome, PREPARE_QUEUE_CEILING, PipelineEntry, QuorumEvidence, REPLICAS_MAX, Status,
    VsrAction, VsrConsensus,
};

use crate::vsr_timeout::TimeoutKind;
use crate::{
    MergeOutcome, MergeQuorums, Pipeline, PlaneKind, ReplicaLogContext, SimEventKind, dvc_iter,
    emit_replica_event, empty_votes_max, merge_view_change,
};
use iggy_binary_protocol::{CommitEntry, CommitReplyEntry};
use message_bus::MessageBus;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// Handle one `Commit` entry from the primary.
    ///
    /// Advances `commit_max` and restarts the backup's `NormalHeartbeat` timeout
    /// so it doesn't start a spurious view change. Returns
    /// [`CommitOutcome::Advanced`] if `commit_max` advanced, signalling the
    /// caller to run `commit_journal`.
    ///
    /// Only refreshes liveness for a newer heartbeat within its view, so old or
    /// replayed messages cannot suppress the `NormalHeartbeat` vote. Such a
    /// heartbeat also withdraws the vote of this replica to replace the primary.
    /// The timeout then waits as long as the heartbeat state of the entry asks.
    /// An entry with an unknown heartbeat state is ignored.
    ///
    /// # Panics
    /// If `entry.group` does not match this replica's namespace.
    pub fn handle_commit(&self, entry: &CommitEntry) -> CommitOutcome {
        assert_eq!(entry.group, self.group, "Commit routed to wrong group");
        let Ok(heartbeat_state) = entry.heartbeat_state() else {
            return CommitOutcome::Ignored;
        };

        if self.is_primary() {
            // A heartbeat from the primary of an OLDER view means that
            // replica missed our view change entirely -- typically it
            // restarted while the view advanced and recovered the stale
            // view from its journal (there is no durable view watermark),
            // so the SVC/DVC/SV exchange never reached it. Left alone it
            // wedges: it drops our newer-view traffic as foreign and we
            // drop its stale prepares, while its live heartbeats keep its
            // backups from electing anyone. Re-announcing the current view
            // lets its `handle_start_view` adopt the view and cancel its
            // stale pipeline.
            if self.status.get() == Status::Normal
                && entry.view < self.view.get()
                && entry.replica == self.primary_index(entry.view)
            {
                return CommitOutcome::RespondStartView;
            }
            // A "primary" hearing a NEWER view is stale-by-index: the cluster
            // elected past it. Record so its heartbeat-send timer converts to
            // a probe (see `handle_commit_message_timeout`).
            if entry.view > self.view.get() {
                self.observe_newer_view(entry.view);
            }
            return CommitOutcome::Ignored;
        }

        if self.status.get() != Status::Normal {
            return CommitOutcome::Ignored;
        }

        if entry.view != self.view.get() {
            // A heartbeat from a newer view is proof the cluster elected past
            // this replica. Record it so the heartbeat-timeout handler probes
            // to catch up instead of electing (this same heartbeat cannot
            // reset the timer -- the reset below is gated on a matching view).
            if entry.view > self.view.get() {
                self.observe_newer_view(entry.view);
            }
            return CommitOutcome::Ignored;
        }

        // Tolerant skip, not an assert: the replica handshake proves cluster
        // membership only, so nothing binds `entry.replica` to the sender.
        if entry.replica != self.primary_index(entry.view) {
            return CommitOutcome::Ignored;
        }

        let heartbeat = (entry.view, entry.timestamp_monotonic);
        if self.heartbeat_watermark.get() < heartbeat {
            self.heartbeat_watermark.set(heartbeat);
            let wait = self
                .heartbeat_schedule
                .get()
                .backup_wait_ticks(heartbeat_state);
            {
                let mut timeouts = self.timeouts.borrow_mut();
                timeouts.start_with(TimeoutKind::NormalHeartbeat, wait);
                timeouts.end_view_change_rounds();
            }
            if self.votes_to_leave_view() {
                self.withdraw_view_change_vote();
            }
        }

        let old_commit_max = self.commit_max.get();
        self.advance_commit_max(entry.commit);
        if self.commit_max.get() > old_commit_max {
            CommitOutcome::Advanced
        } else {
            CommitOutcome::Accepted
        }
    }

    /// Record that a member answered a heartbeat of this quorum window. The
    /// member then counts as alive at the tick when that heartbeat left. The
    /// entry carries no cluster: the replica handshake proved it.
    pub fn handle_commit_reply(&self, entry: &CommitReplyEntry) {
        if !self.is_acting_primary()
            || entry.group != self.group
            || entry.partition_incarnation != self.partition_incarnation.get()
            || entry.view != self.view.get()
            || entry.replica >= self.replica_count.get()
            || entry.replica == self.replica.get()
        {
            return;
        }
        let sent = self.heartbeats_sent.borrow();
        let Ok(index) = sent.binary_search_by_key(&entry.timestamp_monotonic, |hb| hb.seq) else {
            return;
        };
        let heartbeat = sent[index];
        drop(sent);
        let mut announcements = self.commit_announcements.borrow_mut();
        let progress = &mut announcements.replicas[usize::from(entry.replica)];
        progress.record_service_reply(
            heartbeat.sent_tick,
            !entry.acks_fenced() && !entry.storage_recovering() && !entry.copy_unavailable(),
        );
        drop(announcements);
        let mut evidence = self.quorum_evidence.borrow_mut();
        // A member that acknowledges nothing in this view keeps no write quorum
        // alive, and an older unfenced reply cannot revive a fenced member.
        QuorumEvidence::record(
            &mut evidence[usize::from(entry.replica)],
            heartbeat,
            !entry.acks_fenced(),
        );
        drop(evidence);
        if !self.quorum_lease_established.get() && self.has_quorum_lease() {
            self.quorum_lease_established.set(true);
        }
    }

    /// Start a new term as primary. Replies to earlier heartbeats no longer
    /// count. The first check timer gives the members time to answer.
    pub(super) fn reset_quorum_window(&self) {
        self.heartbeats_sent.borrow_mut().clear();
        self.quorum_evidence.borrow_mut().fill(None);
        self.quorum_window_started_micros
            .set(self.message_bus.monotonic_micros());
        self.quorum_lease_established.set(false);
        for member in &mut self.commit_announcements.borrow_mut().replicas {
            member.service_reply = None;
        }
    }

    /// Whether this acting primary holds a fresh quorum lease on the bus's
    /// monotonic clock. Multi-voter groups require fresh acknowledging backup
    /// replies up to replication quorum with no initial grace period, so a
    /// stale primary cannot serve primary reads before backups confirm it.
    #[must_use]
    pub fn has_quorum_lease(&self) -> bool {
        if !self.is_acting_primary() {
            return false;
        }
        if usize::from(!self.acks_fenced()) >= self.quorum_replication() {
            return true;
        }
        let window_micros = self
            .heartbeat_schedule
            .get()
            .quorum_window_micros(self.group_idle.get());
        self.has_quorum_lease_at(self.message_bus.monotonic_micros(), window_micros)
    }

    /// Whether this replica and the backups that acknowledged a heartbeat of
    /// the last `window_micros` before `now_micros` form a replication quorum.
    fn has_quorum_lease_at(&self, now_micros: u64, window_micros: u64) -> bool {
        let local = usize::from(!self.acks_fenced());
        let self_replica = usize::from(self.replica.get());
        let fresh_backups = self
            .quorum_evidence
            .borrow()
            .iter()
            .enumerate()
            .filter(|&(replica, entry)| {
                replica != self_replica
                    && entry.is_some_and(|ev| {
                        ev.acknowledging
                            && ev.heartbeat.sent_micros.saturating_add(window_micros) > now_micros
                    })
            })
            .count();
        local + fresh_backups >= self.quorum_replication()
    }

    /// Whether this acting primary is still inside its initial quorum window
    /// waiting for the first backup heartbeat replies to establish a lease.
    #[must_use]
    pub fn awaiting_initial_quorum_lease(&self) -> bool {
        if self.quorum_lease_established.get()
            || usize::from(!self.acks_fenced()) >= self.quorum_replication()
            || !self.is_acting_primary()
            || self.has_observed_newer_view()
        {
            return false;
        }
        let now_micros = self.message_bus.monotonic_micros();
        let window_micros = self
            .heartbeat_schedule
            .get()
            .quorum_window_micros(self.group_idle.get());
        !self.has_quorum_lease_at(now_micros, window_micros)
            && self.has_check_quorum_monotonic_lease_at(now_micros, window_micros)
    }

    /// Whether the monotonic quorum window still holds for `CheckQuorum`
    /// step-down, including the initial grace window after becoming primary so
    /// a newly elected primary has one window to collect its first replies.
    #[must_use]
    pub(crate) fn has_check_quorum_monotonic_lease(&self) -> bool {
        if !self.is_acting_primary() {
            return false;
        }
        let window_micros = self
            .heartbeat_schedule
            .get()
            .quorum_window_micros(self.group_idle.get());
        self.has_check_quorum_monotonic_lease_at(self.message_bus.monotonic_micros(), window_micros)
    }

    fn has_check_quorum_monotonic_lease_at(&self, now_micros: u64, window_micros: u64) -> bool {
        self.quorum_window_started_micros
            .get()
            .saturating_add(window_micros)
            > now_micros
            || self.has_quorum_lease_at(now_micros, window_micros)
    }

    /// Earliest monotonic microsecond deadline at which this acting primary's
    /// `CheckQuorum` lease (or initial grace window) expires if no fresher
    /// replies arrive. Used to wake quiet partitions on the first tick after a
    /// CPU stall crosses lease expiry.
    #[must_use]
    pub fn quorum_lease_deadline(&self) -> Option<u64> {
        if !self.is_acting_primary() {
            return None;
        }
        let quorum = self.quorum_replication();
        if quorum == 1 {
            return self.acks_fenced().then_some(0);
        }
        let window_micros = self
            .heartbeat_schedule
            .get()
            .quorum_window_micros(self.group_idle.get());
        let grace_deadline = self
            .quorum_window_started_micros
            .get()
            .saturating_add(window_micros);
        let evidence = self.quorum_evidence.borrow();
        let count = evidence.len().min(REPLICAS_MAX);
        let self_replica = usize::from(self.replica.get());
        let mut stamps = [None; REPLICAS_MAX];
        for (index, slot) in stamps.iter_mut().take(count).enumerate() {
            *slot = if index == self_replica {
                (!self.acks_fenced()).then_some(u64::MAX)
            } else {
                evidence[index].and_then(QuorumEvidence::acknowledging_micros)
            };
        }
        stamps[..count].sort_unstable_by(|left, right| right.cmp(left));
        let evidence_deadline =
            stamps[quorum - 1].map_or(0, |held_since| held_since.saturating_add(window_micros));
        Some(evidence_deadline.max(grace_deadline))
    }

    /// Step down when no replication quorum of members that acknowledge in this
    /// view answered a heartbeat within the last window on either the tick
    /// clock or the bus's monotonic clock. Otherwise check again on the tick
    /// when the current quorum expires.
    pub(super) fn handle_check_quorum_timeout(&self) {
        if !self.is_acting_primary() {
            return;
        }
        let now = self.now_ticks();
        let now_micros = self.message_bus.monotonic_micros();
        let schedule = self.heartbeat_schedule.get();
        let idle = self.group_idle.get();
        let window = schedule.quorum_window_ticks(idle);
        let window_micros = schedule.quorum_window_micros(idle);
        let quorum = self.quorum_replication();
        let mut stamps = [None; REPLICAS_MAX];
        let evidence = self.quorum_evidence.borrow();
        let count = evidence.len().min(REPLICAS_MAX);
        for (slot, entry) in stamps.iter_mut().zip(evidence.iter()) {
            *slot = entry.and_then(QuorumEvidence::acknowledging_tick);
        }
        drop(evidence);
        stamps[usize::from(self.replica.get())] = (!self.acks_fenced()).then_some(now);
        stamps[..count].sort_unstable_by(|left, right| right.cmp(left));
        // The quorum holds since the oldest tick among its newest members.
        let expires = stamps[quorum - 1].map_or(0, |held_since| held_since.saturating_add(window));
        if expires <= now || !self.has_check_quorum_monotonic_lease_at(now_micros, window_micros) {
            let responding = self
                .quorum_evidence
                .borrow()
                .iter()
                .enumerate()
                .filter(|&(replica, entry)| {
                    if replica == usize::from(self.replica.get()) {
                        !self.acks_fenced()
                    } else {
                        entry.is_some_and(|ev| {
                            ev.acknowledging
                                && ev.heartbeat.sent_tick.saturating_add(window) > now
                                && ev.heartbeat.sent_micros.saturating_add(window_micros)
                                    > now_micros
                        })
                    }
                })
                .count();
            tracing::warn!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                responding,
                quorum,
                "primary lost heartbeat quorum; relinquishing leadership and probing the view"
            );
            // Probing stops admission and heartbeats without replacing history
            // that an outstanding file lease may still own.
            self.begin_view_probe();
            return;
        }
        let mut timeouts = self.timeouts.borrow_mut();
        timeouts.start_with(TimeoutKind::CheckQuorum, expires - now);
        timeouts.end_view_change_rounds();
    }

    /// Complete view change as the new primary after collecting DVC quorum.
    ///
    /// # Client-table maintenance
    ///
    /// Backups populate the client-table during normal operation via
    /// `commit_journal` in `on_replicate`. The WAL survives view changes, so
    /// when this replica transitions from backup to primary, its table
    /// contains entries for all committed ops it received.
    ///
    /// Gap: missing prepares (lost messages) require message repair.
    ///
    /// Re-entrant, called again for every `DoViewChange` landing while the merge is
    /// undecided. Every non-`Ready` outcome leaves this replica untouched, so a
    /// re-run costs only the merge.
    pub(super) fn complete_view_change_as_primary(&self, plane: PlaneKind) -> Vec<VsrAction> {
        let merged = {
            let dvc_array = self.dvc_quorum();
            merge_view_change(&dvc_array, self.merge_quorums())
        };

        self.merge_deadlocked
            .set(matches!(merged, MergeOutcome::Deadlocked { .. }));
        let merged = match merged {
            MergeOutcome::Ready(merged) => merged,
            // Every non-ready outcome keeps this replica in `ViewChange` with its
            // log untouched. Picking a winner unconditionally and letting the
            // pipeline rebuild truncate what it cannot find locally discards
            // committed ops; an unavailable cluster that says so is the better
            // failure.
            //
            // None of these latch `do_view_change_quorum`: an undecidable quorum is
            // not a decision, and the replicas still to report are what would
            // settle it. The flag belongs only where the quorum is decidable.
            MergeOutcome::AwaitingQuorum => return Vec::new(),
            MergeOutcome::AwaitingRepair { undecided_op } => {
                tracing::debug!(
                    target: "consensus::impls",
                    replica = self.replica.get(),
                    view = self.view.get(),
                    undecided_op,
                    "view change waiting on more DoViewChange messages to decide an op"
                );
                return Vec::new();
            }
            MergeOutcome::Deadlocked { undecided_op } => {
                tracing::error!(
                    target: "consensus::impls",
                    replica = self.replica.get(),
                    namespace_raw = self.group,
                    view = self.view.get(),
                    undecided_op,
                    "view change cannot start: op {undecided_op} is neither recoverable from any \
                     replica nor provably uncommitted"
                );
                return Vec::new();
            }
        };

        // The pipeline must hold the whole uncommitted range, and the merge decides
        // that range against a cluster-wide ceiling, so a node configured shallower
        // than its peers can be handed a range it cannot rebuild.
        //
        // Refuse rather than panic: a further DoViewChange can raise `commit_max`
        // and shrink the range, and otherwise the status timeout votes to leave the
        // view. A panic would restart into the same merge.
        if merged.op_head.saturating_sub(merged.commit_max) > self.prepare_queue_max as u64 {
            tracing::error!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                commit_max = merged.commit_max,
                op_head = merged.op_head,
                prepare_queue_max = self.prepare_queue_max,
                "view change cannot start: the merged log claims {} in-flight ops, more than this \
                 replica's pipeline holds; refusing the view",
                merged.op_head - merged.commit_max,
            );
            return Vec::new();
        }

        // A commit number can reach a backup before its prepare does, and a vote
        // reports a commit only up to the head of its sender (`dvc_commit`). When
        // the replicas that held the op lost it, the merge ends below a commit
        // that this replica knows. No replica can supply the ops between, so as
        // primary it would never apply up to `commit_max`, and a primary takes
        // no request before that. Its heartbeats would keep the backups in the
        // view. Refuse instead: the status timeout votes to leave the view, and
        // a replica that does not know the op can lead the next one.
        // `handle_start_view` applies the same rule to a backup.
        if merged.op_head < self.commit_max() {
            tracing::error!(
                target: "consensus::impls",
                replica = self.replica.get(),
                namespace_raw = self.group,
                view = self.view.get(),
                op_head = merged.op_head,
                commit_max = self.commit_max(),
                "view change cannot start: the merged log ends below an op that this replica \
                 knows as committed; refusing the view"
            );
            return Vec::new();
        }

        // Quorum closed now the merge decided: re-merging after parking could
        // produce a different log than the one already being repaired toward.
        self.do_view_change_quorum.set(true);

        // The merged log is authoritative but this replica may not hold every body
        // yet. Park it, let the shard repair up to it, and `start_pending_view`
        // finishes once the journal covers the range. Until then this replica stays
        // in `ViewChange` and prepares nothing, so no client op is stamped onto an
        // unproven log. `log_view` does NOT advance here; see `start_pending_view`.
        let max_commit = merged.commit_max;
        let new_op = merged.op_head;
        self.advance_commit_max(max_commit);
        *self.pending_view_log.borrow_mut() = Some(merged);
        self.reopen_view_log_proof();

        // Stale pipeline entries are invalid in new view; reconciliation
        // replays from journal.
        //
        // Cancel BEFORE clear: relying on Sender::Drop is correct today
        // (drop → Canceled), but a future refactor that moves senders
        // out-of-band could silently lose the wake-up. Explicit cancel
        // pins the contract.
        {
            let mut pipeline = self.pipeline.borrow_mut();
            pipeline.cancel_all_subscribers();
            pipeline.clear();
        }
        // Stale PrepareOk messages from the old view must not leak into the new view.
        // `reset_view_change_state` handles this for view-number advances (SVC/DVC/SV),
        // but this path fires within the current view after DVC quorum -- so we clear
        // the loopback queue directly.
        self.loopback_queue.borrow_mut().clear();

        tracing::info!(
            target: "consensus::impls",
            replica = self.replica.get(),
            view = self.view.get(),
            op_head = new_op,
            commit_max = max_commit,
            "view-change quorum merged; repairing up to the merged log before starting the view"
        );
        emit_replica_event(
            SimEventKind::ReplicaStateChanged,
            &ReplicaLogContext::from_consensus(self, plane),
        );

        // No sends yet: `SendStartView` promises this replica can serve every op in
        // the merged log, and a backup adopting the announced head asks it for the
        // bodies behind it.
        Vec::new()
    }

    /// Sizes handed to the DVC merge. `merge_view_change` raises the quorum to
    /// every replica, drops absence nacks, and discards an op that no replica
    /// can serve, when too few senders trust their logs.
    pub(super) fn merge_quorums(&self) -> MergeQuorums {
        let placeholders = |senders: u32| {
            dvc_iter(&self.dvc_quorum())
                .filter(|dvc| dvc.is_empty_vote() && senders & (1 << dvc.replica) != 0)
                .count()
        };
        let unrecorded_placeholders = placeholders(self.unrecorded_votes.get());
        let gone_placeholders = placeholders(self.gone_votes.get());
        MergeQuorums {
            view_change: self.quorum_view_change(),
            nack_prepare: self.quorum_nack_prepare(),
            // A retired voter never reports, and its copies are declared lost.
            replica_count: usize::from(self.replica_count.get())
                - self.members_of_nodes(self.retired_nodes.get()).count_ones() as usize,
            // The cluster-wide ceiling, not `self.prepare_queue_max`: this node's
            // config says nothing about how deep a peer's pipeline is.
            prepare_queue_ceiling: PREPARE_QUEUE_CEILING as u64,
            absence_nacks: true,
            // One storage fault leaves at most one placeholder without a history
            // record that can hide an op its sender acknowledged. A copy gone
            // from its disk hides one only behind that same fault, so beside it
            // no placeholder without a record does.
            empty_votes_max: if self.recovered_log_complete.get() {
                empty_votes_max(
                    self.quorum_replication(),
                    unrecorded_placeholders,
                    gone_placeholders,
                )
            } else {
                self.replica_count.get() as usize
            },
            unservable_discards: false,
        }
    }
}
