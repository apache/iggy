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

//! The voters that a primary counts on when it gives a partition away.
//!
//! The view change that elects the target needs a quorum of voters, and a
//! primary commits with fewer. A voter that restarted rejoins in sync while
//! its copy still recovers, and it votes only once it recovered. So a primary
//! gives a partition away only while fresh answers to its heartbeats show
//! that the target and a view change quorum take it, see
//! [`HeartbeatAnswers`].

use super::{
    ADMISSION_LAPSE_HANDOFF_AFTER, HeartbeatAnswers, HeartbeatTerm, PROBE_TIMEOUT, PrimaryHandoff,
};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable, commit_batch};
use consensus::{PartitionsHandle, VsrConsensus};
use iggy_binary_protocol::{CommitReplyEntry, PrepareHeader};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::{PreparedPrimaryTransfer, PrimaryTransferOrigin};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// The reply flags by which a node turns down a partition that a pass of its
/// primary gives away. Nothing probed the node, so its answer alone tells
/// whether it votes in the view change and leads the next view.
pub(super) const PASS_REFUSALS: u8 = CommitReplyEntry::STORAGE_RECOVERING
    | CommitReplyEntry::ACKS_FENCED
    | CommitReplyEntry::LEAVING
    | CommitReplyEntry::COPY_UNAVAILABLE;

/// The reply flags by which a node no longer votes in the view change of a
/// partition that a pass of its primary gives away. A node that declines to
/// lead, by `LEAVING` alone, still votes.
pub(super) const PASS_VOTER_REFUSALS: u8 = PASS_REFUSALS & !CommitReplyEntry::LEAVING;

/// The reply flags by which the target of a grant of the coordinator turns it
/// down. Its probe judged its vote by the view it will lead, and
/// `ACKS_FENCED` judges by the current view, so that flag is not read here.
const GRANT_TARGET_REFUSALS: u8 = CommitReplyEntry::STORAGE_RECOVERING
    | CommitReplyEntry::LEAVING
    | CommitReplyEntry::COPY_UNAVAILABLE;

/// The reply flags by which a witness of a grant of the coordinator no longer
/// votes in the view change that elects the target. A witness that declines
/// to lead, by `LEAVING` alone, still votes, and its probe judged its vote by
/// the view of that change.
const GRANT_WITNESS_REFUSALS: u8 =
    CommitReplyEntry::STORAGE_RECOVERING | CommitReplyEntry::COPY_UNAVAILABLE;

/// How long after the capture of its commit point a partition waits for the
/// grant of the coordinator. Each phase of a move lasts up to a probe timeout,
/// and the probe of the target follows the capture.
const GRANT_WAIT: Duration = PROBE_TIMEOUT.saturating_mul(2);

/// How long a grant of the coordinator waits for answers that confirm it
/// before its partition sends another heartbeat. A full link can drop a
/// heartbeat or its answer, and an idle partition sends its next heartbeat
/// only about when the grant expires, after `GRANT_TIMEOUT`.
pub(super) const GRANT_HEARTBEAT_RETRY: Duration = Duration::from_millis(250);

/// The handoffs of a shard: the pass of a node that leaves or is overloaded,
/// and the grants of the coordinator.
#[derive(Debug, Default)]
pub struct Handoffs {
    pub(super) pass: RefCell<PrimaryHandoff>,
    granted: RefCell<GrantedTransfers>,
}

/// The moves of the coordinator whose partitions this shard holds, and the
/// answers to the heartbeats that each of these partitions sent since the
/// coordinator captured its commit point or, without a capture, since its
/// grant arrived.
#[derive(Debug, Default)]
struct GrantedTransfers {
    grants: BTreeMap<IggyNamespace, Grant>,
    answers: HeartbeatAnswers,
}

#[derive(Debug, Clone, Copy)]
enum Grant {
    /// The coordinator captured the commit point of the partition for a move,
    /// so its grant may arrive until `until`.
    Expected { until: Instant },
    /// The grant arrived, and `deferred` says whether its drain started.
    /// `heartbeat_at` is when the partition last asked for a heartbeat whose
    /// answers count for it, or when the grant arrived after a capture.
    Arrived {
        request: PreparedPrimaryTransfer,
        deferred: bool,
        heartbeat_at: Instant,
    },
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether a pass or a grant of the coordinator waits for heartbeat
    /// answers.
    pub(crate) fn heartbeat_answers_wanted(&self) -> bool {
        matches!(
            *self.primary_handoff.pass.borrow(),
            PrimaryHandoff::Walking { .. }
        ) || !self.primary_handoff.granted.borrow().grants.is_empty()
    }

    /// Note the heartbeats of `queue` that leave for `node` now, for the pass
    /// that walks and for the partitions that hold a grant.
    pub(crate) fn note_heartbeats_sent(&self, node: u8, queue: &[commit_batch::QueuedCommit]) {
        let mut pass = self.primary_handoff.pass.borrow_mut();
        let mut pass_answers = match &mut *pass {
            PrimaryHandoff::Walking {
                answers,
                answers_due_at,
                ..
            } => Some((answers, *answers_due_at)),
            PrimaryHandoff::Off | PrimaryHandoff::Done | PrimaryHandoff::Shed { .. } => None,
        };
        let mut granted = self.primary_handoff.granted.borrow_mut();
        let GrantedTransfers { grants, answers } = &mut *granted;
        if pass_answers.is_none() && grants.is_empty() {
            return;
        }
        // A heartbeat that finds the link down reaches nobody.
        let Some(link) = self.bus.replica_link_epoch(node) else {
            return;
        };
        let now = self.plane.partitions().tick_clock().now();
        // The `Commit` of a learner is no heartbeat of the group.
        for queued in queue.iter().filter(|queued| queued.member != u8::MAX) {
            let entry = &queued.entry;
            let namespace = IggyNamespace::from_raw(entry.group);
            let term = HeartbeatTerm::from(entry);
            let heartbeat = entry.timestamp_monotonic;
            if let Some((pass_answers, answers_due_at)) = pass_answers.as_mut() {
                pass_answers.wait_for_answers(namespace, term, now, *answers_due_at);
                pass_answers.note_sent(namespace, term, heartbeat, node, link);
            }
            if grants.contains_key(&namespace) {
                answers.note_sent(namespace, term, heartbeat, node, link);
            }
        }
    }

    /// Note the reply `entry` of `node`, for the pass that walks and for the
    /// partitions that hold a grant.
    pub(crate) fn note_heartbeat_answer(&self, node: u8, entry: &CommitReplyEntry) {
        let Some(link) = self.bus.replica_link_epoch(node) else {
            return;
        };
        let namespace = IggyNamespace::from_raw(entry.group);
        let term = HeartbeatTerm::from(entry);
        let heartbeat = entry.timestamp_monotonic;
        if let PrimaryHandoff::Walking { answers, .. } =
            &mut *self.primary_handoff.pass.borrow_mut()
        {
            answers.note_answer(namespace, node, term, heartbeat, link, entry.flags);
        }
        self.primary_handoff
            .granted
            .borrow_mut()
            .answers
            .note_answer(namespace, node, term, heartbeat, link, entry.flags);
    }

    /// The partition `namespace` registered another life of `node`.
    pub(crate) fn forget_heartbeat_answer(&self, namespace: IggyNamespace, node: u8) {
        if let PrimaryHandoff::Walking { answers, .. } =
            &mut *self.primary_handoff.pass.borrow_mut()
        {
            answers.forget(namespace, node);
        }
        self.primary_handoff
            .granted
            .borrow_mut()
            .answers
            .forget(namespace, node);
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
    /// The voters other than this node that may take the partition of
    /// `namespace` by `request` now, one bit per node: the members that
    /// [`Self::handoff_candidates`] names whose latest answer to a heartbeat
    /// sent over their current link takes this partition. A shedding pass
    /// reads the answers of its heartbeats by [`PASS_REFUSALS`], and a grant
    /// of the coordinator those since the capture of its move, or since it
    /// arrived without one, as [`Self::grant_takers`] does. A handoff of a
    /// node whose credit stayed out reads them as its pass chose the target,
    /// see [`Self::shed_takers`].
    ///
    /// `None` once the handoff that made `request` ended: the node recovered,
    /// or the shedding pass that made it ended, or the grant expired. Another
    /// shard can clear the last overload, and shard 0 can renew the credit,
    /// before the next tick of this one ends its pass, so the overload and the
    /// lapse are read here too.
    pub(super) fn transfer_takers(
        &self,
        consensus: &VsrConsensus<B>,
        namespace: IggyNamespace,
        request: &PreparedPrimaryTransfer,
    ) -> Option<u32> {
        match request.origin {
            PrimaryTransferOrigin::Overload => {
                let PrimaryHandoff::Walking {
                    shedding: true,
                    handed_off,
                    leaving,
                    answers,
                    ..
                } = &*self.primary_handoff.pass.borrow()
                else {
                    return None;
                };
                (self.node_overloaded() && handed_off.contains(&(namespace, *request))).then(|| {
                    let link = |node| self.bus.replica_link_epoch(node);
                    self.handoff_candidates(consensus, *leaving)
                        & answers.takers(namespace, link, PASS_REFUSALS)
                })
            }
            PrimaryTransferOrigin::AdmissionLapse => {
                let PrimaryHandoff::Walking {
                    shedding: true,
                    handed_off,
                    leaving,
                    answers,
                    ..
                } = &*self.primary_handoff.pass.borrow()
                else {
                    return None;
                };
                (self.partition_admission_lapsed(ADMISSION_LAPSE_HANDOFF_AFTER)
                    && handed_off.contains(&(namespace, *request)))
                .then(|| self.shed_takers(consensus, namespace, request, *leaving, answers))
            }
            PrimaryTransferOrigin::Coordinator => {
                let granted = self.primary_handoff.granted.borrow();
                match granted.grants.get(&namespace) {
                    Some(Grant::Arrived { request: grant, .. }) if grant == request => Some(
                        self.grant_takers(consensus, namespace, request.target, &granted.answers),
                    ),
                    _ => None,
                }
            }
            // Only a node that leaves hands a partition off for shutdown, and
            // it gives the partition away without this check.
            PrimaryTransferOrigin::Shutdown => None,
        }
    }

    /// The voters other than this node that the `answers` of a shedding pass
    /// show taking the handoff of `namespace` by `request` as the pass chose
    /// it, one bit per node. The target takes the partition, or only votes
    /// when a lapse of the credit gave it the partition although it declines,
    /// see `forced_handoff_target`. Every other member counts while its copy
    /// votes in the view change, see [`PASS_VOTER_REFUSALS`].
    fn shed_takers(
        &self,
        consensus: &VsrConsensus<B>,
        namespace: IggyNamespace,
        request: &PreparedPrimaryTransfer,
        leaving: u32,
        answers: &HeartbeatAnswers,
    ) -> u32 {
        let link = |node| self.bus.replica_link_epoch(node);
        let target_refusals = if self.forced_handoffs.borrow().holds(namespace, request) {
            PASS_VOTER_REFUSALS
        } else {
            PASS_REFUSALS
        };
        let target = 1_u32.checked_shl(u32::from(request.target)).unwrap_or(0);
        let takers = (answers.takers(namespace, link, target_refusals) & target)
            | (answers.takers(namespace, link, PASS_VOTER_REFUSALS) & !target);
        self.handoff_candidates(consensus, leaving) & takers
    }

    /// The coordinator captured the commit point of the partition of
    /// `namespace`, which this node leads in `consensus`, to move it away.
    /// The answers to the heartbeats sent from now on count for its grant, so
    /// a grant that arrives after them starts its drain at once.
    pub(super) fn expect_grant(&self, namespace: IggyNamespace, consensus: &VsrConsensus<B>) {
        let until = self.bus.monotonic_now() + GRANT_WAIT;
        let mut granted = self.primary_handoff.granted.borrow_mut();
        match granted.grants.get_mut(&namespace) {
            Some(Grant::Expected { until: expected }) => *expected = until,
            Some(Grant::Arrived { .. }) => return,
            None => {
                let _: Option<Grant> = granted.grants.insert(namespace, Grant::Expected { until });
            }
        }
        consensus.request_heartbeat();
    }

    /// The grant of the coordinator to hand the partition of `namespace` to
    /// the target of `request` arrived. Its drain starts once the answers to
    /// the heartbeats sent since the capture, or since now without one,
    /// confirm the target and a view change quorum, and the limits on primary
    /// transfers admit it. Until the answers confirm it, the partition sends
    /// another heartbeat every [`GRANT_HEARTBEAT_RETRY`].
    pub(super) fn on_granted_transfer(
        &self,
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    ) {
        if !self.rebalance_incarnation_current(namespace, request.created_revision) {
            return;
        }
        // The lookup wakes the partition, so a heartbeat it asks for leaves
        // on the next tick.
        if self.plane.partitions().get_by_ns(&namespace).is_none() {
            return;
        }
        let mut granted = self.primary_handoff.granted.borrow_mut();
        let GrantedTransfers { grants, answers } = &mut *granted;
        let captured = match grants.get(&namespace) {
            Some(Grant::Arrived { deferred: true, .. }) => return,
            Some(Grant::Expected { .. } | Grant::Arrived { .. }) => true,
            None => false,
        };
        let mut grant = Grant::Arrived {
            request,
            deferred: false,
            heartbeat_at: self.bus.monotonic_now(),
        };
        // A refused grant leaves the partition as it is, and the coordinator's
        // move expires after `TRANSFER_TIMEOUT`.
        if !self.advance_grant(namespace, &mut grant, answers) {
            let _: Option<Grant> = grants.remove(&namespace);
            answers.remove(namespace);
            return;
        }
        if !captured
            && matches!(
                grant,
                Grant::Arrived {
                    deferred: false,
                    ..
                }
            )
            && let Some(partition) = self.plane.partitions().peek_by_ns(&namespace)
        {
            partition.consensus().request_heartbeat();
        }
        let _: Option<Grant> = grants.insert(namespace, grant);
    }

    /// A grant of the coordinator arrives for the partition of `namespace`,
    /// as from a round whose probes the simulation skips. Returns whether the
    /// partition took the grant.
    #[cfg(feature = "simulator")]
    pub fn receive_primary_transfer_grant(
        &self,
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    ) -> bool {
        self.on_granted_transfer(namespace, request);
        self.primary_handoff
            .granted
            .borrow()
            .grants
            .contains_key(&namespace)
    }

    /// Start the drain of each grant whose target and a view change quorum
    /// took the partition, as far as the limits on primary transfers admit,
    /// and forget the grants that expired, whose partition changed hands or
    /// whose replicas move, or whose transfer ended.
    pub(crate) fn tick_granted_transfers(&self) {
        let mut granted = self.primary_handoff.granted.borrow_mut();
        if granted.grants.is_empty() {
            return;
        }
        let GrantedTransfers { grants, answers } = &mut *granted;
        grants.retain(|namespace, grant| {
            let keep = self.advance_grant(*namespace, grant, answers);
            if !keep {
                answers.remove(*namespace);
            }
            keep
        });
    }

    /// Start the drain of `grant` once `answers` show that the target and a
    /// view change quorum take the partition of `namespace` and the limits
    /// admit one more transfer. Returns whether `grant` still waits for its
    /// grant, its answers, its turn or its drain.
    fn advance_grant(
        &self,
        namespace: IggyNamespace,
        grant: &mut Grant,
        answers: &HeartbeatAnswers,
    ) -> bool {
        let partitions = self.plane.partitions();
        let now = self.bus.monotonic_now();
        let Some(partition) = partitions.peek_by_ns(&namespace) else {
            return false;
        };
        let consensus = partition.consensus();
        match grant {
            Grant::Expected { until } => now < *until && consensus.is_primary(),
            Grant::Arrived {
                request,
                deferred,
                heartbeat_at,
            } => {
                if now >= request.expires_at {
                    return false;
                }
                if *deferred {
                    return partition.primary_transfer_pending();
                }
                if !consensus.is_primary() || consensus.view() != request.expected_view {
                    return false;
                }
                // A transfer mid-move would send the staging of a replica
                // move back to the start, so the grant lapses with the move.
                if self.replicas_move(namespace, request.created_revision) {
                    return false;
                }
                let takers = self.grant_takers(consensus, namespace, request.target, answers);
                if !takes_transfer(consensus, takers, request.target) {
                    // The lookup wakes the partition, so the heartbeat it asks
                    // for leaves on the next tick.
                    if now.duration_since(*heartbeat_at) >= GRANT_HEARTBEAT_RETRY
                        && let Some(woken) = partitions.get_by_ns(&namespace)
                    {
                        woken.consensus().request_heartbeat();
                        *heartbeat_at = now;
                    }
                    return true;
                }
                // The coordinator grants the moves of a round at once, and
                // refusing all but a few would hold each of them until
                // `TRANSFER_TIMEOUT`, so a grant over the limits waits for a
                // later tick.
                if !self.admits_primary_transfer() {
                    return true;
                }
                *deferred = self.rebalance_incarnation_current(namespace, request.created_revision)
                    && partitions.get_mut_by_ns(&namespace).is_some_and(|source| {
                        self.start_primary_transfer(|| source.defer_primary_transfer(*request))
                    });
                *deferred
            }
        }
    }

    /// The voters other than this node that `answers` show taking the grant
    /// of the coordinator to hand the partition of `namespace` to `target`,
    /// one bit per node. The probes of the move judged the votes of the
    /// target and the witnesses, so an answer turns the grant down only by
    /// what changed since: the target declines to lead, or a voter recovers
    /// its storage or cannot confirm its copy.
    fn grant_takers(
        &self,
        consensus: &VsrConsensus<B>,
        namespace: IggyNamespace,
        target: u8,
        answers: &HeartbeatAnswers,
    ) -> u32 {
        let link = |node| self.bus.replica_link_epoch(node);
        let target = 1_u32.checked_shl(u32::from(target)).unwrap_or(0);
        let takers = (answers.takers(namespace, link, GRANT_TARGET_REFUSALS) & target)
            | (answers.takers(namespace, link, GRANT_WITNESS_REFUSALS) & !target);
        self.handoff_candidates(consensus, 0) & takers
    }
}

/// Whether `takers` hold `target` and, with this node, a view change quorum
/// of `consensus`.
pub(super) fn takes_transfer<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    takers: u32,
    target: u8,
) -> bool {
    1_u32
        .checked_shl(u32::from(target))
        .is_some_and(|bit| takers & bit != 0)
        && takers.count_ones() as usize + 1 >= consensus.quorum_view_change()
}
