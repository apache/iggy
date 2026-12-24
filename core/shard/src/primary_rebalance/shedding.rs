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

use super::{
    ADMISSION_LAPSE_HANDOFF_AFTER, GRANT_TIMEOUT, HANDOFF_NODES, HeartbeatAnswers, HeartbeatTerm,
    PrimaryHandoff, STATUS_ENTRIES_PER_FRAME, partition_kept_up, partition_log_ready,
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
                "ended a primary handoff of this overloaded shard"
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
        let overloaded = self.node_overloaded();
        let admission_lapsed = self.partition_admission_lapsed(ADMISSION_LAPSE_HANDOFF_AFTER);
        let sheds = overloaded || admission_lapsed;
        let mut handoff = self.primary_handoff.borrow_mut();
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
                    let cancelled = handed_off
                        .iter()
                        .filter(|(namespace, request)| {
                            partitions
                                .get_mut_by_ns(namespace)
                                .is_some_and(|partition| {
                                    partition.cancel_primary_transfer_of(request)
                                })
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
            remaining: led.into(),
            handed_off: Vec::new(),
            given: Box::new([0; HANDOFF_NODES]),
            leaving: 0,
            answers: HeartbeatAnswers::default(),
            moves_wait_until: now + SHED_GRANT_TIMEOUT,
        };
    }

    /// What asked for the transfer `request` of the primary of `namespace`, as
    /// logs name it. The pass keeps a cancelled handoff until its next tick, so
    /// a grant can apply while the pass still lists the partition.
    pub(super) fn primary_transfer_origin(
        &self,
        namespace: IggyNamespace,
        request: &PreparedPrimaryTransfer,
    ) -> &'static str {
        match &*self.primary_handoff.borrow() {
            PrimaryHandoff::Walking {
                shedding,
                handed_off,
                ..
            } if handed_off
                .iter()
                .any(|(handed, asked)| *handed == namespace && asked == request) =>
            {
                if *shedding {
                    "overload"
                } else {
                    "shutdown"
                }
            }
            PrimaryHandoff::Off
            | PrimaryHandoff::Walking { .. }
            | PrimaryHandoff::Done
            | PrimaryHandoff::Shed { .. } => "coordinator",
        }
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
    /// member that an election would pick. The pass takes no partition that
    /// this node gets after it began: peers that leave at the same time hand
    /// partitions to this node, and the pass would send them around. It visits
    /// a partition of its own again while heartbeat answers are due, while a
    /// replica move or the start of a view refuses the handoff of a node that
    /// leaves, and after a transfer that was cancelled while this node still
    /// leads the partition.
    ///
    /// Each handoff is a view change through the partition I/O lane, so the
    /// limits on heartbeat votes pace the pass.
    pub(crate) fn tick_primary_handoff(&self) {
        self.begin_primary_transfer_tick();
        let mut handoff = self.primary_handoff.borrow_mut();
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
        handed_off.retain(|(namespace, request)| {
            match self.handoff_wait(*namespace, request, now) {
                HandoffWait::Waits => true,
                HandoffWait::Ends => false,
                HandoffWait::Cancelled => {
                    remaining.push_front(*namespace);
                    if let Some(requested) = given.get_mut(usize::from(request.target)) {
                        *requested = requested.saturating_sub(1);
                    }
                    false
                }
            }
        });
        let waiting_for_answers = partitions.tick_clock().now() < *answers_due_at;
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
                    remaining.push_front(namespace);
                }
                continue;
            }
            let consensus = partition.consensus();
            answers.follow(namespace, HeartbeatTerm::from(consensus));
            let candidates = self.handoff_candidates(consensus, *leaving);
            let takers = answers.takers(namespace);
            // A member that declines answered, but one may still take the
            // partition while none does.
            if waiting_for_answers
                && candidates != 0
                && (candidates & !answers.answered(namespace) != 0 || candidates & takers == 0)
            {
                remaining.push_front(namespace);
                continue;
            }
            let confirmed = candidates & takers;
            // An overloaded primary can still commit with fewer voters than an election needs.
            if *shedding && confirmed.count_ones() as usize + 1 < consensus.quorum_view_change() {
                continue;
            }
            let Some(target) = least_given(consensus, confirmed, given) else {
                continue;
            };
            let (expires_at, origin) = if *shedding {
                (now + SHED_GRANT_TIMEOUT, PrimaryTransferOrigin::Overload)
            } else {
                (now + GRANT_TIMEOUT, PrimaryTransferOrigin::Shutdown)
            };
            let request = PreparedPrimaryTransfer {
                created_revision: partition.created_revision(),
                configuration_epoch: consensus.configuration_epoch(),
                expected_view: consensus.view(),
                target,
                expires_at,
                origin,
            };
            if self.rebalance_incarnation_current(namespace, request.created_revision)
                && partitions.get_mut_by_ns(&namespace).is_some_and(|source| {
                    self.start_primary_transfer(|| source.defer_primary_transfer(request))
                })
            {
                given[usize::from(target)] += 1;
                handed_off.push((namespace, request));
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
        let Some(partition) = partitions
            .peek_by_ns(&namespace)
            .filter(|_| now < request.expires_at + GRANT_TIMEOUT)
        else {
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
    fn handoff_candidates(&self, consensus: &VsrConsensus<B>, leaving: u32) -> u32 {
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
    /// The node takes no new primary for a reason that its pump does not
    /// show, see `declines_partition_primaries`.
    declines: bool,
}

impl NodeHandoffState {
    /// Whether the node turns down every partition handoff.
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
