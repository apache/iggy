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

//! An overloaded node gives up the partition primaries it leads, with the
//! pass that a node that leaves runs, and takes them again once it recovered.

use super::takers::{PASS_REFUSALS, PASS_VOTER_REFUSALS};
use super::{
    ADMISSION_LAPSE_HANDOFF_AFTER, GRANT_TIMEOUT, HANDOFF_NODES, HeartbeatAnswers, HeartbeatTerm,
    PrimaryHandoff, STATUS_ENTRIES_PER_FRAME, heartbeat_answer_ticks, partition_kept_up,
    partition_log_ready,
};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable};
use consensus::{MetadataHandle, PartitionsHandle, Status, VsrConsensus};
use iggy_binary_protocol::{CommitReplyEntry, PrepareHeader};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::{IggyPartition, PreparedPrimaryTransfer, PrimaryTransferOrigin};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, VecDeque};
use std::mem;
use std::time::{Duration, Instant};

/// How long an overloaded shard waits after a pass before it looks for
/// partitions that elections gave it since.
pub const SHED_PASS_INTERVAL: Duration = Duration::from_secs(5);

/// How long the drain of one handoff of an overloaded shard may take. Its pump
/// runs each step of the drain late, and clients keep sending to the partition
/// until the view changes, so the drain outlasts the grant of a node that
/// leaves and the primary never moves.
pub(super) const SHED_GRANT_TIMEOUT: Duration = Duration::from_secs(10);

/// The handoffs that this shard asked of a member that declined them, by
/// partition, in the lapse of the quorum credit that began at `lapse`. A
/// lapse allows one such handoff of each partition. When every node lapses
/// at once, the partition then goes around at most once instead of on every
/// pass. A handoff cancelled before its view change moved nothing, so it
/// gives the allowance back. The record of a lapse goes once the credit
/// returns, even while the node stays overloaded.
#[derive(Debug, Default)]
pub struct ForcedHandoffs {
    lapse: Option<Instant>,
    partitions: BTreeMap<IggyNamespace, PreparedPrimaryTransfer>,
}

impl ForcedHandoffs {
    /// Forget the handoffs of every lapse but the one that began at `lapse`,
    /// `None` while the credit lasts.
    fn follow(&mut self, lapse: Option<Instant>) {
        if self.lapse != lapse {
            self.lapse = lapse;
            self.partitions.clear();
        }
    }

    /// Whether the lapse that began at `lapse` still allows a handoff of
    /// incarnation `created_revision` of `namespace` to a member that declines
    /// it.
    fn allows(&self, lapse: Instant, namespace: IggyNamespace, created_revision: u64) -> bool {
        self.lapse != Some(lapse)
            || self
                .partitions
                .get(&namespace)
                .is_none_or(|recorded| recorded.created_revision != created_revision)
    }

    /// Note that the lapse that began at `lapse` asked for `request`, the
    /// handoff of `namespace` to a member that declines it.
    fn note(&mut self, lapse: Instant, namespace: IggyNamespace, request: PreparedPrimaryTransfer) {
        self.follow(Some(lapse));
        let _: Option<PreparedPrimaryTransfer> = self.partitions.insert(namespace, request);
    }

    /// Whether `request` is the handoff of `namespace` that the lapse asked
    /// of a member that declines it.
    pub(super) fn holds(
        &self,
        namespace: IggyNamespace,
        request: &PreparedPrimaryTransfer,
    ) -> bool {
        self.partitions.get(&namespace) == Some(request)
    }

    /// The handoff `request` of `namespace` was cancelled before its view
    /// change. When it was the one that used the allowance of the
    /// partition, the lapse allows another.
    fn release(&mut self, namespace: IggyNamespace, request: &PreparedPrimaryTransfer) {
        if self.holds(namespace, request) {
            let _: Option<PreparedPrimaryTransfer> = self.partitions.remove(&namespace);
        }
    }

    /// The partitions that a lapse handed to a member that declined them.
    #[cfg(test)]
    pub(super) const fn len(&self) -> usize {
        self.partitions.len()
    }
}

/// What a pass does with a handoff it started.
enum HandoffWait {
    /// The handoff still needs this node.
    Waits,
    /// The handoff ended, or the pass stops waiting for it.
    Ends,
    /// The transfer ended without a view change, and this node still leads
    /// the partition, so the pass hands it off again.
    Cancelled,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The state after a pass visited every partition and its view changes
    /// ended: an overloaded node passes again later, a node that leaves is done.
    pub(super) fn ended_primary_handoff(
        &self,
        shedding: bool,
        requested: u32,
        now: Instant,
    ) -> PrimaryHandoff {
        if shedding {
            tracing::info!(
                shard = self.id,
                requested,
                "ended a primary handoff of this shard: the node is overloaded or serves no \
                 partition request"
            );
            return PrimaryHandoff::Shed {
                next_pass: now + SHED_PASS_INTERVAL,
            };
        }
        // Each group it still leads waits for a heartbeat timeout once the node
        // stops. A partition with one replica has no member to take it.
        let partitions = self.plane.partitions();
        let led = self
            .local_primaries()
            .iter()
            .filter_map(|namespace| partitions.peek_by_ns(namespace))
            .filter(|partition| partition.consensus().replica_count() > 1)
            .count();
        if led > 0 {
            tracing::warn!(
                shard = self.id,
                requested,
                partitions = led,
                "ended the primary handoff of this shard before shutdown, still leading partitions"
            );
        } else {
            tracing::info!(
                shard = self.id,
                requested,
                "ended the primary handoff of this shard before shutdown"
            );
        }
        PrimaryHandoff::Done
    }

    /// Start a pass over the partitions this shard leads while the node is
    /// overloaded or its quorum credit stays out, and stop passing once it
    /// recovered. A node that leaves keeps its own pass.
    pub(crate) fn tick_primary_shedding(&self) {
        self.forced_handoffs
            .borrow_mut()
            .follow(self.partition_admission_lapse());
        let overloaded = self.node_overloaded();
        let admission_lapsed = self.partition_admission_lapsed(ADMISSION_LAPSE_HANDOFF_AFTER);
        let sheds = overloaded || admission_lapsed;
        let mut handoff = self.primary_handoff.pass.borrow_mut();
        let now = self.bus.monotonic_now();
        let pass_due = match &mut *handoff {
            PrimaryHandoff::Off => sheds,
            PrimaryHandoff::Shed { next_pass } => {
                if !sheds {
                    *handoff = PrimaryHandoff::Off;
                    return;
                }
                now >= *next_pass
            }
            PrimaryHandoff::Walking {
                shedding: true,
                handed_off,
                ..
            } => {
                if !sheds {
                    // A drain refuses requests to a partition that this node
                    // can lead again.
                    let handed_off = mem::take(handed_off);
                    *handoff = PrimaryHandoff::Off;
                    let partitions = self.plane.partitions();
                    let mut forced = self.forced_handoffs.borrow_mut();
                    let cancelled = handed_off
                        .iter()
                        .filter(|(namespace, request)| {
                            let cancelled =
                                partitions
                                    .get_mut_by_ns(namespace)
                                    .is_some_and(|partition| {
                                        partition.cancel_primary_transfer_of(request)
                                    });
                            if cancelled {
                                forced.release(*namespace, request);
                            }
                            cancelled
                        })
                        .count();
                    tracing::info!(
                        shard = self.id,
                        cancelled,
                        "stopped the primary handoff of this shard: the node recovered"
                    );
                }
                return;
            }
            PrimaryHandoff::Walking {
                shedding: false, ..
            }
            | PrimaryHandoff::Done => return,
        };
        if !pass_due {
            return;
        }
        let led = self.local_primaries();
        if led.is_empty() {
            *handoff = PrimaryHandoff::Shed {
                next_pass: now + SHED_PASS_INTERVAL,
            };
            return;
        }
        tracing::info!(
            shard = self.id,
            partitions = led.len(),
            overloaded,
            admission_lapsed,
            "began a primary handoff of this shard: the node is overloaded or serves no \
             partition request"
        );
        *handoff = PrimaryHandoff::Walking {
            shedding: true,
            answers_due_at: self.heartbeat_answers_due_at(&led),
            answers: self.seeded_heartbeat_answers(&led),
            remaining: led.into(),
            handed_off: Vec::new(),
            given: Box::new([0; HANDOFF_NODES]),
            leaving: 0,
            moves_wait_until: now + SHED_GRANT_TIMEOUT,
        };
    }

    pub(super) fn local_primaries(&self) -> Vec<IggyNamespace> {
        let partitions = self.plane.partitions();
        partitions
            .namespaces()
            .filter(|namespace| {
                partitions
                    .peek_by_ns(namespace)
                    .is_some_and(|partition| partition.consensus().is_primary())
            })
            .copied()
            .collect()
    }

    /// What every partition of this node shares when a primary asks for a
    /// handoff.
    pub(crate) fn node_handoff_state(&self) -> NodeHandoffState {
        NodeHandoffState {
            overloaded: self.node_overloaded(),
            leaving: self.is_leaving(),
            probation: self.primary_probation(),
            declines: self.declines_partition_primaries(),
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    /// One step of the pass that gives up the partitions this shard leads.
    ///
    /// Each partition goes to the in-sync member that takes it, see
    /// [`HeartbeatAnswers`], and took the fewest so far. A tie goes to the
    /// member that an election would pick. A member that placement drains
    /// takes none, even one that answered before the drain began. A node
    /// whose credit stayed out serves no request to a partition that no
    /// member takes, so it gives the partition once per lapse to an in-sync
    /// member that declines it, chosen the same way, when the members with a
    /// healthy copy form a view-change quorum with it. The drained members
    /// are those of the metadata that shard 0 published last, so while it
    /// hangs, such a handoff can reach a member drained since. The
    /// coordinator then moves the primary off that member. The pass
    /// takes no partition that this node gets after it began: peers that
    /// leave at the same time hand partitions to this node, and the pass would
    /// send them around. It visits a partition of its own again while
    /// heartbeat answers are due, while a replica move or the start of a view
    /// refuses the handoff of a node that leaves, and after a transfer that
    /// was cancelled while this node still leads the partition.
    ///
    /// Each handoff is a view change through the partition I/O lane, so the
    /// limits on heartbeat votes pace the pass.
    pub(crate) fn tick_primary_handoff(&self) {
        self.begin_primary_transfer_tick();
        let mut handoff = self.primary_handoff.pass.borrow_mut();
        let PrimaryHandoff::Walking {
            shedding,
            remaining,
            handed_off,
            given,
            leaving,
            answers,
            answers_due_at,
            moves_wait_until,
        } = &mut *handoff
        else {
            return;
        };
        let partitions = self.plane.partitions();
        let now = self.bus.monotonic_now();
        self.settle_handoffs(handed_off, remaining, given, now);
        let tick = partitions.tick_clock().now();
        let waiting_for_answers = tick < *answers_due_at;
        let draining = self.draining_nodes();
        let Some((grant_timeout, origin)) = self.handoff_grant(*shedding) else {
            return;
        };
        let lapsed_since = self
            .partition_admission_lapse()
            .filter(|_| origin == PrimaryTransferOrigin::AdmissionLapse);
        for _ in 0..remaining.len().min(STATUS_ENTRIES_PER_FRAME) {
            if !self.admits_primary_transfer() {
                return;
            }
            let Some(namespace) = remaining.pop_back() else {
                break;
            };
            let Some(partition) = partitions.peek_by_ns(&namespace) else {
                continue;
            };
            // A transfer would end the drain of a move early. A node that
            // leaves still hands the partition off, or it would lead it until
            // the move ends, which a stalled move never does. The partition
            // refuses while it drains or its cut is open, and a new primary
            // refuses until it commits the start of its view, so the pass
            // waits for both.
            if *shedding {
                if self.replicas_move(namespace, partition.created_revision()) {
                    continue;
                }
            } else if partition.move_refuses_transfer() || partition.view_start_refuses_transfer() {
                // A source sealed by a cut whose target leaves this node out
                // never leads the partition again and never clears the cut. The
                // other refusals clear as the move goes on or a write quorum
                // acknowledges the commits, but a deadline bounds that wait so a
                // stalled move or quorum cannot keep the node from shutting down.
                if !partition.sealed_source_left_out() && now < *moves_wait_until {
                    answers.defer(namespace, HeartbeatTerm::from(partition.consensus()), tick);
                    remaining.push_front(namespace);
                }
                continue;
            }
            let consensus = partition.consensus();
            answers.follow(namespace, HeartbeatTerm::from(consensus), tick);
            let candidates = self.handoff_candidates(consensus, *leaving);
            // A drained member takes no primary, but it still votes in the
            // view change.
            let eligible = candidates & !draining;
            let link = |node| self.bus.replica_link_epoch(node);
            let takers = answers.takers(namespace, link, PASS_REFUSALS);
            let answer_wait = heartbeat_answer_ticks(consensus.heartbeat_schedule());
            // A member that declines answered, but one may still take the
            // partition while none does.
            if (waiting_for_answers || answers.awaited(namespace, tick, answer_wait))
                && eligible != 0
                && (candidates & !answers.answered(namespace, link) != 0 || eligible & takers == 0)
            {
                remaining.push_front(namespace);
                continue;
            }
            let Some((target, forced)) = self.choose_handoff_target(
                namespace,
                partition,
                answers,
                candidates,
                eligible,
                given,
                *shedding,
                lapsed_since,
            ) else {
                continue;
            };
            let request = PreparedPrimaryTransfer {
                created_revision: partition.created_revision(),
                configuration_epoch: consensus.configuration_epoch(),
                expected_view: consensus.view(),
                target,
                expires_at: now + grant_timeout,
                origin,
            };
            if self.rebalance_incarnation_current(namespace, request.created_revision)
                && partitions.get_mut_by_ns(&namespace).is_some_and(|source| {
                    self.start_primary_transfer(|| source.defer_primary_transfer(request))
                })
            {
                given[usize::from(target)] += 1;
                handed_off.push((namespace, request));
                self.note_forced_handoff(forced, namespace, request);
            }
        }
        if !remaining.is_empty() || !handed_off.is_empty() {
            return;
        }
        // A request that expires in its drain, or whose target goes away,
        // moves no primary, so this is not the number that moved.
        let requested = given.iter().sum::<u32>();
        *handoff = self.ended_primary_handoff(*shedding, requested, now);
    }

    /// Choose the target for `namespace`, together with the lapse timestamp
    /// when the handoff goes to a member that declined it.
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is one slice of the pass state that picks a target"
    )]
    fn choose_handoff_target(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        answers: &HeartbeatAnswers,
        candidates: u32,
        eligible: u32,
        given: &[u32; HANDOFF_NODES],
        shedding: bool,
        lapsed_since: Option<Instant>,
    ) -> Option<(u8, Option<Instant>)> {
        let consensus = partition.consensus();
        let link = |node| self.bus.replica_link_epoch(node);
        // An overloaded primary can still commit with fewer voters than an
        // election needs. Only the target must take the partition.
        let voters = candidates & answers.takers(namespace, link, PASS_VOTER_REFUSALS);
        if shedding && (voters.count_ones() as usize + 1) < consensus.quorum_view_change() {
            return None;
        }
        let takers = eligible & answers.takers(namespace, link, PASS_REFUSALS);
        if let Some(target) = least_given(consensus, takers, given) {
            return Some((target, None));
        }
        let lapse = lapsed_since?;
        let target =
            self.forced_handoff_target(namespace, partition, answers, eligible, given, lapse)?;
        Some((target, Some(lapse)))
    }

    /// The member that gets `namespace` from a node whose credit stayed out
    /// since `lapse` when no member takes it: of the `eligible` members that
    /// `consensus` confirms in sync, the one that took the fewest partitions
    /// of the pass, although it declines. `None` once the lapse handed the
    /// partition so.
    ///
    /// A member declines for a drain as for a lapse of its own, and no answer
    /// says which, so only `eligible`, from the metadata that a hang of shard
    /// 0 can leave stale, leaves out the drained members.
    fn forced_handoff_target(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        answers: &HeartbeatAnswers,
        eligible: u32,
        given: &[u32; HANDOFF_NODES],
        lapse: Instant,
    ) -> Option<u8> {
        if !self
            .forced_handoffs
            .borrow()
            .allows(lapse, namespace, partition.created_revision())
        {
            return None;
        }
        let consensus = partition.consensus();
        // Only a member that answered this pass with a voting copy can take
        // the partition; a silent peer still sits in `confirmed` until the
        // quorum window expires.
        let confirmed = consensus.confirmed_in_sync_nodes(consensus::MEMBER_LAG_MAX)?;
        let link = |node| self.bus.replica_link_epoch(node);
        let voters = answers.takers(namespace, link, PASS_VOTER_REFUSALS);
        least_given(consensus, eligible & confirmed & voters, given)
    }

    /// Note `request`, the handoff of `namespace` that started, when the
    /// lapse that began at `forced` asked for it of a member that declines.
    fn note_forced_handoff(
        &self,
        forced: Option<Instant>,
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    ) {
        if let Some(lapse) = forced {
            self.forced_handoffs
                .borrow_mut()
                .note(lapse, namespace, request);
        }
    }

    /// Drop the handoffs of the pass that ended, and visit the partitions of
    /// those that were cancelled again.
    fn settle_handoffs(
        &self,
        handed_off: &mut Vec<(IggyNamespace, PreparedPrimaryTransfer)>,
        remaining: &mut VecDeque<IggyNamespace>,
        given: &mut [u32; HANDOFF_NODES],
        now: Instant,
    ) {
        handed_off.retain(|(namespace, request)| {
            match self.handoff_wait(*namespace, request, now) {
                HandoffWait::Waits => true,
                HandoffWait::Ends => {
                    self.stop_heartbeats_after_lapsed_handoff(*namespace, request, now);
                    false
                }
                HandoffWait::Cancelled => {
                    self.forced_handoffs
                        .borrow_mut()
                        .release(*namespace, request);
                    remaining.push_front(*namespace);
                    if let Some(requested) = given.get_mut(usize::from(request.target)) {
                        *requested = requested.saturating_sub(1);
                    }
                    false
                }
            }
        });
    }

    /// The grant timeout and the origin of the handoffs that the pass asks
    /// for, which runs `shedding` or for a node that leaves. `None` when a
    /// shedding node recovered since `tick_primary_shedding` ran. A credit
    /// that stayed out names the handoffs of an overloaded node too: the node
    /// serves no request to the partitions, so only such a handoff goes to a
    /// member that declines it.
    fn handoff_grant(&self, shedding: bool) -> Option<(Duration, PrimaryTransferOrigin)> {
        if !shedding {
            Some((GRANT_TIMEOUT, PrimaryTransferOrigin::Shutdown))
        } else if self.partition_admission_lapsed(ADMISSION_LAPSE_HANDOFF_AFTER) {
            Some((SHED_GRANT_TIMEOUT, PrimaryTransferOrigin::AdmissionLapse))
        } else if self.node_overloaded() {
            Some((SHED_GRANT_TIMEOUT, PrimaryTransferOrigin::Overload))
        } else {
            None
        }
    }

    /// What the pass does with the handoff of `namespace` that asked for
    /// `request`. The node waits for its own handoffs only. A view change
    /// that a peer started ends without it, and one that lost its quorum
    /// never ends. A target that cannot lead after all holds its view change
    /// until the status timeout. So the wait for each handoff has its own
    /// deadline: the transfer starts before it expires, and its view change
    /// gets one more grant to end.
    fn handoff_wait(
        &self,
        namespace: IggyNamespace,
        request: &PreparedPrimaryTransfer,
        now: Instant,
    ) -> HandoffWait {
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.peek_by_ns(&namespace).filter(|partition| {
            partition.created_revision() == request.created_revision
                && now < request.expires_at + GRANT_TIMEOUT
        }) else {
            return HandoffWait::Ends;
        };
        let consensus = partition.consensus();
        // A view change whose next primary went away cannot end before the
        // status timeout.
        if partition.primary_transfer_pending()
            || (consensus.status() == Status::ViewChange
                && self
                    .bus
                    .replica_is_up(consensus.primary_node(consensus.view())))
        {
            return HandoffWait::Waits;
        }
        // A drain that outlasted its grant would outlast the next one too. A
        // grant whose view or voter set moved since cannot run again, though,
        // so the pass stops waiting for it rather than handing it off in a view
        // the grant was never for, which would requeue it without end.
        if now < request.expires_at
            && consensus.is_primary()
            && consensus.status() == Status::Normal
            && request.expected_view == consensus.view()
            && request.configuration_epoch == consensus.configuration_epoch()
        {
            // The view frame that cancelled the transfer refuses the next one
            // too, until consensus handled it.
            return if partition.read_history_is_changing() {
                HandoffWait::Waits
            } else {
                HandoffWait::Cancelled
            };
        }
        HandoffWait::Ends
    }

    /// The handoff of `namespace` that asked for `request` ended. A handoff of
    /// a shedding pass that expired in its drain while the quorum credit of
    /// the node stayed out moved nothing, for example while the log writes of
    /// the partition hang. The node serves no request to the partition, and
    /// its heartbeats keep the backups from electing another primary, so the
    /// partition stops them as a primary that lost its heartbeat quorum does.
    /// That holds for a handoff that an overload asked for before the lapse
    /// too.
    fn stop_heartbeats_after_lapsed_handoff(
        &self,
        namespace: IggyNamespace,
        request: &PreparedPrimaryTransfer,
        now: Instant,
    ) {
        if !matches!(
            request.origin,
            PrimaryTransferOrigin::AdmissionLapse | PrimaryTransferOrigin::Overload
        ) || now < request.expires_at
            || !self.partition_admission_lapsed(ADMISSION_LAPSE_HANDOFF_AFTER)
        {
            return;
        }
        // A read that wakes the partition, so that the timers of its probe run.
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_by_ns(&namespace) else {
            return;
        };
        let consensus = partition.consensus();
        if !consensus.is_primary()
            || consensus.status() != Status::Normal
            || request.created_revision != partition.created_revision()
            || request.expected_view != consensus.view()
            || request.configuration_epoch != consensus.configuration_epoch()
        {
            return;
        }
        tracing::warn!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            view = consensus.view(),
            target = request.target,
            "the handoff of a partition that this node serves no request for expired in its \
             drain, relinquishing leadership and probing the view"
        );
        consensus.begin_view_probe();
    }

    /// Whether metadata moves the replicas of incarnation `created_revision`
    /// of `namespace`.
    pub(super) fn replicas_move(&self, namespace: IggyNamespace, created_revision: u64) -> bool {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .partition_transition(namespace, created_revision)
                .is_some()
        })
    }

    /// The in-sync members of `consensus` that frames reach, except this node
    /// and the nodes of `leaving`.
    pub(super) fn handoff_candidates(&self, consensus: &VsrConsensus<B>, leaving: u32) -> u32 {
        let own = 1_u32
            .checked_shl(u32::from(consensus.node_id()))
            .unwrap_or(0);
        consensus
            .in_sync_nodes(consensus::MEMBER_LAG_MAX)
            .map_or(0, |nodes| self.links_up(nodes & !own & !leaving))
    }

    /// The nodes of `nodes` that frames reach now. The in-sync mask of a quiet
    /// group still names a node that went away after its last heartbeat.
    fn links_up(&self, nodes: u32) -> u32 {
        (0..u8::MAX)
            .take(HANDOFF_NODES)
            .filter(|node| nodes & (1 << node) != 0 && self.bus.replica_is_up(*node))
            .fold(0, |up, node| up | (1 << node))
    }
}

/// The node of `nodes` that took the fewest partitions of the pass. A tie goes
/// to the node that leads first after the current view of `consensus`, so a
/// lone group lands where an election would put it.
pub(super) fn least_given<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    nodes: u32,
    given: &[u32; HANDOFF_NODES],
) -> Option<u8> {
    (1..=u32::from(consensus.replica_count()))
        .filter_map(|ahead| consensus.view().checked_add(ahead))
        .map(|view| consensus.primary_node(view))
        .filter(|&node| {
            1_u32
                .checked_shl(u32::from(node))
                .is_some_and(|bit| nodes & bit != 0)
        })
        .min_by_key(|&node| given[usize::from(node)])
}

/// The node-wide part of the answer to a partition handoff. It is read from
/// every shard of the node, so a batch of heartbeats reads it once.
#[derive(Debug, Clone, Copy)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is one state of the node that the answers read on its own"
)]
pub struct NodeHandoffState {
    pub overloaded: bool,
    leaving: bool,
    probation: bool,
    /// The node declines moves and handoffs for a reason that its pump does
    /// not show, see `declines_partition_primaries`.
    declines: bool,
}

impl NodeHandoffState {
    /// Whether the node turns down every partition handoff because it is
    /// overloaded or shuts down.
    pub(crate) const fn refuses_handoffs(self) -> bool {
        self.overloaded || self.leaving
    }

    pub(crate) const fn metadata_reply_flags(self) -> u8 {
        if self.refuses_handoffs() {
            CommitReplyEntry::LEAVING
        } else {
            0
        }
    }

    /// A healthy copy can still decline primaryship until the node recovers from overload or
    /// probation, or for as long as it declines new primaries.
    pub(crate) fn partition_reply_flags<B: MessageBus, SB: SuperblockStore>(
        self,
        partition: &IggyPartition<B, SB>,
    ) -> u8 {
        // A commit announced by this heartbeat may still await application. Only its absence matters.
        if self.leaving
            || !partition_log_ready(partition)
            || partition.repair().is_some()
            || !partition.holds_known_commits()
        {
            CommitReplyEntry::COPY_UNAVAILABLE | CommitReplyEntry::LEAVING
        } else if self.overloaded || self.declines || !partition_kept_up(partition, self.probation)
        {
            CommitReplyEntry::LEAVING
        } else {
            0
        }
    }
}
