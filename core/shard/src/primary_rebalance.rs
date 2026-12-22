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

//! The metadata primary coordinates partition view changes in rounds of up to
//! `REBALANCE_MOVES_INFLIGHT_MAX` moves.
//! Moves require fresh challenges, and a transfer additionally requires
//! the target's applied partition prefix. The grant then goes to the source
//! primary, because only its drain fences the replica where prepares start.
//! The source bounds that drain to `GRANT_TIMEOUT` after receipt. Authority
//! loss after receipt does not revoke an accepted grant, so the worst case is
//! one extra move per grant that left.
//!
//! A node that leaves needs no coordinator: each of its shards hands the
//! partitions it leads to a member that keeps up, through the same drain, and
//! the node refuses every probe so that no primary comes back to it. An
//! overloaded node requires a view-change quorum including itself before
//! handing off a partition, see [`crate::overload`].

use crate::commit_batch;
use crate::{
    IggyShard, LifecycleFrame, RestorableMetadataStm, ShardFrame, ShardsTable,
    dispatch_partition_journal_actions, dispatch_partition_wire_actions,
    refresh_partition_dvc_suffix, split_local_actions,
};
use consensus::{
    Consensus, GroupRole, HeartbeatSchedule, Learner, MetadataHandle, PartitionsHandle,
    QUORUM_REPLICATION_MAX, ReplicaSet, Status, VsrConsensus, quorum_view_change,
};
pub use iggy_binary_protocol::primitives::cluster::WireReachability as PeerReachability;
use iggy_binary_protocol::primitives::partition_status::{
    PartitionStatusEntry, encode_status_entries,
};
use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WireStoreDuty};
use iggy_binary_protocol::{
    Command, CommitEntry, CommitReplyEntry, ConsensusHeader, HEADER_SIZE, HeartbeatState,
    PrepareHeader, PrimaryRebalanceHeader, PrimaryRebalanceKind, StartViewChangeHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::cluster_evidence::MetadataTargetProbe;
use metadata::impls::metadata::PartitionPrimaryTransfer;
use metadata::stm::stream::{PartitionReplication, PartitionReplicationPass};
use partitions::{IggyPartition, PreparedPrimaryTransfer};
use server_common::Message;
use server_common::MessageBag;
use server_common::sharding::IggyNamespace;
use server_common::sharding::METADATA_GROUP;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};
use std::{iter, mem};

/// Normal interval between metadata probes, whose replies carry partition
/// reports. Rounds of moves and replication scans start at most this often.
pub const PROBE_INTERVAL: Duration = Duration::from_secs(1);
/// How long a probe answer stays evidence that its peer hears this primary.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// Consecutive timed-out probe rounds in the current view required before a
/// peer counts as sustained unreachable (distinct from unknown or a single
/// missed probe).
pub const SUSTAINED_UNREACHABLE_ROUNDS: u8 = 2;
/// Bounded wait for a fresh target-quorum probe round before admitting or
/// cutting a metadata membership transition.
const FRESH_TARGET_PROBE_WAIT: Duration = Duration::from_millis(500);
const FRESH_TARGET_PROBE_POLL: Duration = Duration::from_millis(10);
const STABLE_INTERVAL: Duration = Duration::from_secs(5);
/// One stuck election must not prevent balancing on a surviving quorum.
const FAILOVER_WAIT_MAX: Duration = Duration::from_secs(30);
const GRANT_TIMEOUT: Duration = Duration::from_secs(1);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(30);
const PROBES_PER_TICK: usize = 8;
/// A moved primary that keeps its partition this long counts as held.
///
/// A backup that cannot follow the target loses the view inside it: one
/// view-change status timeout to give up on the view, one more to escalate past
/// it. Sized for the default 5 s timeouts. Also the first wait after a failed
/// move.
pub const MOVE_HOLD_INTERVAL: Duration = Duration::from_secs(30);
/// How long the coordinator watches a moved primary before it trusts the
/// target again.
///
/// A target that keeps the heartbeats just inside the timeout can hold a
/// partition for minutes while it cannot keep up. Also how long a node that
/// lost a primary in a view change it did not ask for stays on probation.
pub const MOVE_WATCH_INTERVAL: Duration = TARGET_BACKOFF_MAX;
/// Caps the wait after repeated failed moves, so a target that recovered gets
/// primaries back within minutes.
const TARGET_BACKOFF_MAX: Duration = Duration::from_secs(240);
/// Partition reports one metadata probe or reply carries.
const STATUS_ENTRIES_PER_FRAME: usize = 512;
/// Bound the extra probes of a voter with a burst of partition changes.
const STATUS_BURST_INTERVAL: Duration = Duration::from_millis(100);
/// A full reply can be all routine refreshes. Ask sooner if half the usual
/// change budget updated the directory, allowing overlap with the cycle.
const STATUS_BURST_CHANGES: u64 = (STATUS_ENTRIES_PER_FRAME / 4) as u64;
/// How many passes a report waits before it counts as stale. A pass is the
/// frames all of a node's reports fill. Changes leave the cycle half of each
/// frame, so it comes round within two passes, and a lost reply costs one more
/// round.
const STALE_REPORT_PASSES: u32 = 4;
/// Moves the coordinator has planned, probed or granted at one time. A move
/// ends with the report of its new view. One reply of the target carries
/// `STATUS_ENTRIES_PER_FRAME` reports per probe interval, at least half of
/// them changes, so a larger round would only wait for its reports.
const REBALANCE_MOVES_INFLIGHT_MAX: usize = STATUS_ENTRIES_PER_FRAME;
/// Directory reports one probe batch visits while skipping those of deleted
/// incarnations.
const STATUS_ENTRIES_SCANNED_PER_FRAME: usize = 4 * STATUS_ENTRIES_PER_FRAME;
/// Nodes the in-sync mask of a partition can name.
const HANDOFF_NODES: usize = u32::BITS as usize;
/// Directory reports one retain pass checks under the directory lock.
const DIRECTORY_RETAIN_CHUNK: usize = 1024;
/// Partitions one tick of the replication count visits, so its read stays
/// short at any cluster size.
const PARTITION_REPLICATION_CHUNK: usize = 1024;

mod answers;
mod grants;
mod losses;
mod metadata_target;
mod outbox;
mod shedding;
#[cfg(test)]
pub mod tests;

use answers::HeartbeatAnswers;
use grants::{CededView, GrantLog};
use losses::LostPrimary;
#[cfg(test)]
use losses::on_probation;
pub use outbox::{OutboxUnsent, PartitionStatusOutbox};
pub use shedding::NodeHandoffState;
use shedding::SHED_GRANT_TIMEOUT;
pub use shedding::SHED_PASS_INTERVAL;

/// Metadata consensus state and peer observations from shard 0 for cluster
/// discovery responses.
#[derive(Debug, Clone)]
pub struct ClusterDiscovery {
    /// Advertised metadata primary replica id, if known.
    pub primary: Option<u8>,
    /// Whether local metadata consensus is in normal status.
    pub local_normal: bool,
    /// Peer observations from shard 0 when this node is the metadata primary.
    pub observations: Vec<PeerObservation>,
}

pub struct PrimaryRebalance {
    view: Option<u32>,
    installed_at: u64,
    /// Per metadata member index.
    peers: Vec<Peer>,
    /// Resume after the last voter probed when a tick exhausted its budget.
    next_voter: u8,
    /// Learners, probed for health only, so they count toward no admission.
    learners: Vec<LearnerPeer>,
    /// Per node id.
    eligible: Vec<bool>,
    /// Every peer was heard from in this view, so placement got `eligible`
    /// rather than no evidence.
    readiness_known: bool,
    /// The cluster's partitions short of their factor or of a write quorum,
    /// as of the last finished pass.
    replication: PartitionReplication,
    /// The nodes the directory last narrowed in-sync reports to.
    live_nodes: u32,
    /// The local voter can still follow while overloaded or out of receive slots.
    local_follower: bool,
    /// When the oldest answer that makes a peer ready in `eligible` grows too
    /// old to count, as placement last got it.
    eligible_until: Option<Instant>,
    replication_pass: PartitionReplicationPass,
    /// When this node started coordinating `view`.
    view_since: Instant,
    next_quorum_scan: Instant,
    stable_since: Instant,
    stable_ticks: Vec<u64>,
    next_move: Instant,
    cursor: Option<IggyNamespace>,
    /// Moves planned, probed or granted whose new view no report shows yet.
    pending: BTreeMap<IggyNamespace, PendingMove>,
    /// Identity and local receipt time of the newest accepted metadata probe.
    received_probe: Option<((u32, u64, u128), Instant)>,
    /// The earliest probe of the view with evidence whose commit this node
    /// has not applied yet. Its credit waits for that commit.
    held_probe: Option<HeldProbe>,
    /// When this node's partition admission last opened under this authority.
    /// A probe sent before then carried no fresh quorum evidence.
    admission_opened: Option<Instant>,
    /// Moves a source carried out, watched until the target holds the
    /// partition for `MOVE_WATCH_INTERVAL`, loses it to a view change, or
    /// stops answering probes as ready. A later move of a partition replaces
    /// its watch, with no verdict, once its view change shows.
    moves: BTreeMap<IggyNamespace, MovedPrimary>,
    /// A round fills `moves` with thousands of entries, so they are judged
    /// once per probe interval instead of on every tick.
    next_watch: Instant,
    /// Last completed metadata target voter probe in the current view.
    last_target_probe: Option<MetadataTargetProbe>,
    /// Per node id. A target ready for a move can still be one that a backup
    /// cannot hear in time, and only a lost view shows it. Moving to it again
    /// at once would repeat the view changes forever.
    backoffs: Vec<TargetBackoff>,
    /// Nodes that lost a partition primary that no move planned, waiting for
    /// their next probe answer.
    lost_primaries: Vec<LostPrimary>,
    /// The transfers this coordinator granted lately. Their moves can end
    /// before a report shows the view change they cause, which is no loss.
    grants: GrantLog,
    /// The `primary_lost_at_micros` stamp of this node's own latest loss
    /// that the coordinator judged.
    own_loss_judged: u64,
}

/// What shard 0 of the metadata primary observes of one node of the metadata
/// group. Node local, never replicated, built on demand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerObservation {
    /// The observed node's id.
    pub node: u8,
    /// Whether the node answered a probe within [`PROBE_TIMEOUT`]. This node
    /// itself is always reachable.
    pub reachability: PeerReachability,
    /// Send time of the newest probe the node answered in `metadata_view`.
    /// `None` for this node itself and for a node that has not answered.
    pub answered_at: Option<Instant>,
    /// The metadata view in which the primary made the observation.
    pub metadata_view: u32,
    /// Whether the node accepts a new primary. A reachable node can decline
    /// while recovering copies or leaving the cluster.
    pub ready: bool,
    /// The node's role in the metadata group: a voter with its member index,
    /// or a learner.
    pub role: GroupRole,
    /// Whether this peer missed at least [`SUSTAINED_UNREACHABLE_ROUNDS`]
    /// consecutive probe rounds in the current metadata view without answering.
    pub sustained_unreachable: bool,
}

impl PeerObservation {
    /// When a voter last proved it heard the primary of `metadata_view`, if at
    /// most `max_age` before `now`. A learner's answer is never evidence.
    #[must_use]
    pub fn voter_evidence(
        &self,
        metadata_view: u32,
        now: Instant,
        max_age: Duration,
    ) -> Option<Instant> {
        if !matches!(self.role, GroupRole::Voter { .. }) || self.metadata_view != metadata_view {
            return None;
        }
        self.answered_at
            .filter(|answered| now.saturating_duration_since(*answered) <= max_age)
    }
}

#[derive(Clone)]
struct LearnerPeer {
    node: u8,
    role: GroupRole,
    peer: Peer,
}

impl LearnerPeer {
    fn matches(&self, learner: &Learner) -> bool {
        self.node == learner.node
            && self.role
                == (GroupRole::Learner {
                    incarnation: learner.incarnation,
                })
    }
}

/// How far a node that leaves, or that is overloaded, got in giving up the
/// partitions it leads.
#[derive(Debug, Default)]
pub enum PrimaryHandoff {
    /// The node stays and may lead.
    #[default]
    Off,
    /// One pass over the partitions the shard held when the node began to
    /// leave, or that it led when an overload began.
    Walking {
        /// The pass gives up partitions because the node is overloaded. It
        /// ends when the node recovers, and a later pass hands off what the
        /// shard took since.
        shedding: bool,
        /// A partition still awaiting heartbeat answers goes to the back.
        remaining: VecDeque<IggyNamespace>,
        /// Partitions whose handoff started and still needs this node, each
        /// with the time after which the pass stops waiting for it.
        handed_off: Vec<(IggyNamespace, Instant)>,
        /// Partitions each node took, so the members of a group share them.
        given: Box<[u32; HANDOFF_NODES]>,
        /// Peers that hand a partition to this node, one bit per node. They
        /// leave too, so they get none.
        leaving: u32,
        /// What the peers replied to the heartbeats of the pass.
        answers: HeartbeatAnswers,
        /// The shard tick by which every peer had the time to answer a
        /// heartbeat of each partition.
        answers_due_at: u64,
    },
    /// The pass of a node that leaves visited every partition, and its view
    /// changes ended.
    Done,
    /// The node is overloaded and the last pass ended. The next one starts at
    /// `next_pass`, for partitions that elections gave this shard since.
    Shed { next_pass: Instant },
}

struct MovedPrimary {
    plan: PartitionPrimaryTransfer,
    granted_at: Instant,
    since: Instant,
}

#[derive(Clone, Copy, Default)]
struct TargetBackoff {
    until: Option<Instant>,
    wait: Duration,
    /// The latest failed move to the target or loss of a primary on it.
    setback_at: Option<Instant>,
    /// The node handed its primaries off on purpose and may not lead yet.
    shed: bool,
}

impl TargetBackoff {
    fn blocks(self, now: Instant) -> bool {
        self.until.is_some_and(|until| now < until)
    }

    /// Moves watched together often fail together, for example when the target
    /// restarts, so a failure inside a running wait counts once.
    fn record_failure(&mut self, now: Instant) {
        self.setback_at = Some(now);
        if self.blocks(now) {
            return;
        }
        self.wait = (self.wait * 2).clamp(MOVE_HOLD_INTERVAL, TARGET_BACKOFF_MAX);
        self.until = Some(now + self.wait);
    }

    /// A node that lost a primary that no move planned sits out the whole
    /// watch, then gets one move first, as after a failed move.
    fn record_loss(&mut self, now: Instant) {
        self.setback_at = Some(now);
        let until = now + MOVE_WATCH_INTERVAL;
        self.until = Some(self.until.map_or(until, |current| current.max(until)));
        self.wait = self.wait.max(MOVE_HOLD_INTERVAL);
    }

    /// Whether a move granted at `granted_at` that its target held counts for
    /// the target. One granted before the latest setback says nothing about the
    /// target since.
    fn granted_after_setback(self, granted_at: Instant) -> bool {
        self.setback_at.is_none_or(|setback| granted_at > setback)
    }
}

#[derive(Clone, Default)]
struct Peer {
    nonce: Option<u128>,
    sent_at: Option<Instant>,
    ready_at: Option<Instant>,
    /// When the peer last reported that it can tier topics.
    tiered_storage_ready_at: Option<Instant>,
    /// When the peer last answered a probe of this view, ready or not.
    live_at: Option<Instant>,
    answered_at: Option<Instant>,
    /// The peer answered a probe of this view, or one timed out or never left
    /// this node, so `ready_at` reflects the peer rather than the view's start.
    heard: bool,
    /// The peer answered the newest probe that left this node, so it accepts no
    /// older probe after the next one.
    replied: bool,
    missed_rounds: u8,
    missed_at: Option<Instant>,
    disconnected_since: Option<Instant>,
    target_challenge: Option<metadata_target::Challenge>,
    /// The last partition report sent to this peer.
    status_cursor: Option<u64>,
    /// The last directory change sent to this peer.
    changes_sent: u64,
    /// The last reply warrants one early probe for more changes.
    status_burst: bool,
    /// The boot of the peer that the metadata group last confirmed. Suspicion
    /// and readiness belong to that life only.
    life: Option<u128>,
}

impl Peer {
    /// Whether the peer `node` of `peers`, by member index, answered a probe
    /// within `PROBE_TIMEOUT`.
    fn live(peers: &[Self], members: &ReplicaSet, node: u8, now: Instant) -> bool {
        members
            .member(node)
            .and_then(|member| peers.get(usize::from(member)))
            .and_then(|peer| peer.live_at)
            .is_some_and(|live| now.saturating_duration_since(live) <= PROBE_TIMEOUT)
    }

    /// The peer once the group confirmed its boot `life`: `None` while the life
    /// is unchanged, else a peer that keeps only whether it was heard in this
    /// view and the reports sent to it.
    fn of_life(&self, life: Option<u128>) -> Option<Self> {
        let life = life?;
        self.life.is_some_and(|known| known != life).then(|| Self {
            heard: self.heard,
            status_cursor: self.status_cursor,
            changes_sent: self.changes_sent,
            life: Some(life),
            ..Self::default()
        })
    }

    fn follow_life(&mut self, life: Option<u128>) {
        if let Some(next) = self.of_life(life) {
            *self = next;
        } else if life.is_some() {
            self.life = life;
        }
    }

    fn forget_unsent(&mut self, nonce: u128) {
        if self.nonce == Some(nonce) {
            self.nonce = None;
            self.heard = true;
        }
    }

    fn observe_transport(&mut self, now: Instant, connected: bool) {
        if connected {
            self.disconnected_since = None;
        } else {
            let _since = self.disconnected_since.get_or_insert(now);
        }
        if self.missed_at.is_some_and(|last| {
            now.saturating_duration_since(last) > PROBE_TIMEOUT + PROBE_INTERVAL
        }) {
            self.missed_rounds = 0;
            self.missed_at = None;
        }
    }

    const fn timeout(&mut self, now: Instant) {
        self.heard = true;
        self.missed_rounds = self.missed_rounds.saturating_add(1);
        self.missed_at = Some(now);
    }

    const fn answered(&mut self, now: Instant) {
        self.live_at = Some(now);
        self.heard = true;
        self.missed_rounds = 0;
        self.missed_at = None;
        self.disconnected_since = None;
    }
}

/// Where a peer's reports stood before a probe that may not leave this node.
#[derive(Debug, Clone, Copy, Default)]
struct StatusCursors {
    status_cursor: Option<u64>,
    changes_sent: u64,
}

struct PendingMove {
    /// Partition members that confirmed the captured prefix, by node id.
    confirmed: u32,
    plan: PartitionPrimaryTransfer,
    probe: PrimaryRebalanceHeader,
    phase: MovePhase,
    since: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MovePhase {
    Capture,
    Probe,
    Transfer,
}

/// The frames one coordinator tick sends once it released its state.
struct RebalanceSends {
    /// Metadata probes, by member index.
    outgoing: Vec<(u8, PrimaryRebalanceHeader)>,
    /// Health probes, by learner node id.
    learner_probes: Vec<(u8, PrimaryRebalanceHeader)>,
    /// The probes that capture the commit point of each planned move.
    captures: Vec<PrimaryRebalanceHeader>,
}

/// Only the metadata owner accepts wire frames. Partition owners receive
/// in-process probes and grants after that owner has checked their authority.
pub enum LocalRebalance {
    Wire(PrimaryRebalanceHeader),
    Capture(PrimaryRebalanceHeader),
    Probe(PrimaryRebalanceHeader),
    Transfer {
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    },
}

impl PrimaryRebalance {
    /// On the metadata primary's first shard, the cluster's partitions short
    /// of their factor or of a write quorum. Zero elsewhere, and until the
    /// first pass of this view ends, which waits until every peer was heard
    /// from.
    pub(crate) const fn partition_replication(&self) -> PartitionReplication {
        self.replication
    }

    /// Whether this reply answers the outstanding probe for its disk.
    fn observe_peer(
        &mut self,
        members: &ReplicaSet,
        header: &PrimaryRebalanceHeader,
        now: Instant,
    ) -> bool {
        if self.view != Some(header.view) {
            return false;
        }
        let member = members.member(header.replica);
        let peer = match member {
            Some(member) => self.peers.get_mut(usize::from(member)),
            None => self
                .learners
                .iter_mut()
                .find(|learner| learner.node == header.replica)
                .map(|learner| &mut learner.peer),
        };
        let Some(peer) = peer else {
            return false;
        };
        if peer.nonce != Some(header.nonce)
            || peer
                .sent_at
                .is_none_or(|sent| now.duration_since(sent) > PROBE_TIMEOUT)
        {
            return false;
        }
        peer.nonce = None;
        peer.answered_at = peer.sent_at;
        peer.ready_at = (header.ready == 1).then_some(now);
        peer.tiered_storage_ready_at = (header.tiered_storage_ready == 1).then_some(now);
        peer.answered(now);
        peer.replied = true;
        true
    }

    /// Voters in member order, then learners. `life` names the boot the group
    /// confirmed for a member, so a voter that restarted since its last probe
    /// shows nothing of its earlier life.
    fn observations<'a>(
        &'a self,
        members: &'a ReplicaSet,
        self_member: u8,
        life: impl Fn(u8) -> Option<u128> + 'a,
        now: Instant,
    ) -> impl Iterator<Item = PeerObservation> + 'a {
        let view = self.view.unwrap_or_default();
        let voters =
            members
                .nodes()
                .iter()
                .zip(&self.peers)
                .zip(0..)
                .map(move |((node, peer), member)| {
                    if member == self_member {
                        return PeerObservation {
                            node: *node,
                            reachability: PeerReachability::Reachable,
                            answered_at: None,
                            metadata_view: view,
                            ready: self.eligible.get(usize::from(*node)).copied() == Some(true),
                            role: GroupRole::Voter { member },
                            sustained_unreachable: false,
                        };
                    }
                    peer.of_life(life(member))
                        .as_ref()
                        .unwrap_or(peer)
                        .observation(*node, GroupRole::Voter { member }, view, now)
                });
        let learners = self.learners.iter().map(move |learner| {
            learner
                .peer
                .observation(learner.node, learner.role, view, now)
        });
        voters.chain(learners)
    }

    /// Follow the learners `registered` in the configuration.
    fn sync_learners(&mut self, registered: &[Learner]) {
        if self.learners.len() != registered.len()
            || self
                .learners
                .iter()
                .zip(registered)
                .any(|(probed, learner)| !probed.matches(learner))
        {
            let mut previous = mem::take(&mut self.learners);
            self.learners = registered
                .iter()
                .map(|learner| {
                    let peer = previous
                        .iter()
                        .position(|probed| probed.matches(learner))
                        .map_or_else(Peer::default, |index| previous.swap_remove(index).peer);
                    LearnerPeer {
                        node: learner.node,
                        role: GroupRole::Learner {
                            incarnation: learner.incarnation,
                        },
                        peer,
                    }
                })
                .collect();
        }
    }

    /// A probe the bus refused never left this node, so nothing can answer it.
    /// The peer is probed again at the regular cadence, not after the timeout,
    /// and gets the reports that probe carried in the next one.
    fn forget_unsent(&mut self, member: u8, node: u8, nonce: u128, unsent: StatusCursors) {
        if let Some(peer) = self.peers.get_mut(usize::from(member)) {
            if peer.nonce == Some(nonce) {
                for lost in &mut self.lost_primaries {
                    lost.forget_unsent_probe(node, peer.sent_at);
                }
            }
            peer.forget_unsent(nonce);
            peer.status_cursor = unsent.status_cursor;
            peer.changes_sent = unsent.changes_sent;
        }
    }

    /// Drop the planned moves that are not granted yet. A granted move keeps
    /// its place, so its target gets no second one meanwhile.
    fn keep_granted_moves(&mut self) {
        self.pending
            .retain(|_, pending| pending.phase == MovePhase::Transfer);
    }

    /// How many more moves each node may get now, by node id.
    ///
    /// A node without a backoff has no limit. A backed-off node waits first. It
    /// then gets one move per hold interval, plus one for each move since its
    /// last setback that it held that long, so the moves double while it holds
    /// them all.
    fn move_allowances(&self, now: Instant) -> Vec<usize> {
        (0..=u8::MAX)
            .zip(&self.backoffs)
            .map(|(node, backoff)| {
                if backoff.wait.is_zero() {
                    return usize::MAX;
                }
                if backoff.blocks(now) {
                    return 0;
                }
                let pending = self
                    .pending
                    .values()
                    .filter(|pending| pending.plan.target == node)
                    .count();
                let (held, unproven) = self
                    .moves
                    .values()
                    .filter(|moved| moved.plan.target == node)
                    .fold((0_usize, pending), |(held, unproven), moved| {
                        if now.duration_since(moved.since) < MOVE_HOLD_INTERVAL {
                            (held, unproven + 1)
                        } else if backoff.granted_after_setback(moved.granted_at) {
                            (held + 1, unproven)
                        } else {
                            (held, unproven)
                        }
                    });
                (1 + held).saturating_sub(unproven)
            })
            .collect()
    }

    /// Drop the planned moves to `nodes` that are not granted yet, once these
    /// failed a move or lost a primary. A granted move cannot be called back.
    fn cancel_moves_to(&mut self, nodes: &BTreeSet<u8>) {
        if nodes.is_empty() {
            return;
        }
        self.pending.retain(|_, pending| {
            pending.phase == MovePhase::Transfer || !nodes.contains(&pending.plan.target)
        });
    }

    /// A grant the bus or a shard inbox refused never reached the source, so no
    /// view change can follow it. The move ends at once instead of holding its
    /// place until the transfer timeout, and a loss of the view it named counts
    /// again.
    fn forget_unsent_grant(&mut self, grant: &PrimaryRebalanceHeader) {
        let namespace = IggyNamespace::from_raw(grant.namespace);
        if self.pending.get(&namespace).is_some_and(|pending| {
            pending.phase == MovePhase::Transfer && pending.probe.nonce == grant.nonce
        }) {
            let _: Option<PendingMove> = self.pending.remove(&namespace);
            self.grants.forget(CededView::from(grant));
        }
    }

    pub(crate) fn reset_authority(&mut self) {
        // Only a coordinator holding a view sets the fields cleared here.
        if self.view.is_none() {
            return;
        }
        // Authority can change without a new view. Keep replay protection and
        // the separately published deadline through that transition.
        *self = Self {
            installed_at: self.installed_at,
            received_probe: self.received_probe,
            held_probe: self.held_probe,
            ..Self::default()
        };
    }

    /// Send time of the oldest of the newest voter answers a write quorum
    /// needs besides this node. The admission window bounds its age.
    fn quorum_evidence(
        &self,
        members: &ReplicaSet,
        self_member: u8,
        quorum: usize,
        now: Instant,
    ) -> Option<Instant> {
        let view = self.view?;
        let required_peers = quorum.checked_sub(1)?;
        let mut newest = [None; QUORUM_REPLICATION_MAX - 1];
        for observation in self.observations(members, self_member, |_| None, now) {
            let mut candidate = observation.voter_evidence(view, now, Duration::MAX);
            for rank in newest.iter_mut().take(required_peers) {
                if candidate > *rank {
                    std::mem::swap(rank, &mut candidate);
                }
            }
        }
        newest
            .get(required_peers.checked_sub(1)?)
            .copied()
            .flatten()
    }

    /// Records a probe newer than every accepted one and returns when the
    /// previous accepted probe of its view arrived. A primary advertises
    /// evidence only once the peer answered its previous probe, so that
    /// receipt precedes the evidence leaving the primary, however long this
    /// probe was in transit.
    fn accept_probe(&mut self, header: &PrimaryRebalanceHeader, now: Instant) -> Option<Instant> {
        // A restarted primary with retained metadata must advance the view.
        // An empty view-0 restart may lower its boot-seeded nonce, but cannot
        // serve a partition until its metadata commit advances.
        let identity = (header.view, header.commit, header.nonce);
        let previous = self.received_probe;
        if previous.is_some_and(|(previous, _)| identity <= previous) {
            return None;
        }
        self.received_probe = Some((identity, now));
        previous.and_then(|((view, ..), received)| (view == header.view).then_some(received))
    }

    fn matching_move(
        &self,
        header: &PrimaryRebalanceHeader,
        phase: MovePhase,
        now: Instant,
    ) -> Option<&PendingMove> {
        self.pending
            .get(&IggyNamespace::from_raw(header.namespace))
            .filter(|pending| {
                self.view == Some(header.view)
                    && pending.phase == phase
                    && now.duration_since(pending.since) <= PROBE_TIMEOUT
                    && pending.probe.nonce == header.nonce
                    && pending.probe.created_revision == header.created_revision
                    && pending.probe.configuration_epoch == header.configuration_epoch
                    && pending.probe.partition_view == header.partition_view
                    && (phase == MovePhase::Capture || pending.probe.commit == header.commit)
            })
    }
}

/// A metadata probe that waits for this node to apply its commit.
///
/// Under a steady metadata load a probe often names a commit that reaches
/// this node a moment later. Without the wait such a probe gives no credit,
/// and a run of them closes partition admission on a healthy backup.
#[derive(Debug, Clone, Copy)]
struct HeldProbe {
    view: u32,
    commit: u64,
    /// Upper bound of the age of the evidence at `received`.
    evidence_age: Duration,
    received: Instant,
}

impl Peer {
    fn observation(&self, node: u8, role: GroupRole, view: u32, now: Instant) -> PeerObservation {
        let live = self
            .live_at
            .is_some_and(|live| now.duration_since(live) <= PROBE_TIMEOUT);
        PeerObservation {
            node,
            reachability: if live {
                PeerReachability::Reachable
            } else if self.heard {
                PeerReachability::Unreachable
            } else {
                PeerReachability::Unknown
            },
            answered_at: self.answered_at,
            metadata_view: view,
            ready: self
                .ready_at
                .is_some_and(|ready| now.duration_since(ready) <= PROBE_TIMEOUT),
            role,
            sustained_unreachable: !live
                && ((self.missed_rounds >= SUSTAINED_UNREACHABLE_ROUNDS
                    && self.missed_at.is_some_and(|at| {
                        now.saturating_duration_since(at) <= PROBE_TIMEOUT + PROBE_INTERVAL
                    }))
                    || (self.sent_at.is_some_and(|sent| {
                        now.saturating_duration_since(sent) <= PROBE_TIMEOUT + PROBE_INTERVAL
                    }) && self.disconnected_since.is_some_and(|at| {
                        now.saturating_duration_since(at)
                            >= PROBE_TIMEOUT * u32::from(SUSTAINED_UNREACHABLE_ROUNDS)
                    }))),
        }
    }
}

impl HeldProbe {
    /// Upper bound of the age of the evidence at `now`.
    fn evidence_age_at(&self, now: Instant) -> Duration {
        self.evidence_age
            .saturating_add(now.saturating_duration_since(self.received))
    }
}

impl Default for PrimaryRebalance {
    fn default() -> Self {
        Self {
            view: None,
            installed_at: 0,
            peers: Vec::new(),
            next_voter: 0,
            learners: Vec::new(),
            eligible: Vec::new(),
            readiness_known: false,
            replication: PartitionReplication::default(),
            live_nodes: u32::MAX,
            local_follower: false,
            eligible_until: None,
            replication_pass: PartitionReplicationPass::default(),
            view_since: Instant::now(),
            next_quorum_scan: Instant::now(),
            stable_since: Instant::now(),
            stable_ticks: Vec::new(),
            next_move: Instant::now(),
            cursor: None,
            pending: BTreeMap::new(),
            received_probe: None,
            held_probe: None,
            admission_opened: None,
            moves: BTreeMap::new(),
            next_watch: Instant::now(),
            last_target_probe: None,
            backoffs: Vec::new(),
            lost_primaries: Vec::new(),
            grants: GrantLog::default(),
            own_loss_judged: 0,
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// A node that leaves gives up the partitions this shard leads before its
    /// bus shuts down, so that no group waits for a heartbeat timeout. The
    /// pump does the work on its ticks, see `tick_primary_handoff`.
    pub fn begin_primary_handoff(&self)
    where
        B: 'static,
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let mut handoff = self.primary_handoff.borrow_mut();
        let handed_off = match &mut *handoff {
            PrimaryHandoff::Walking {
                shedding: false, ..
            }
            | PrimaryHandoff::Done => return,
            PrimaryHandoff::Walking {
                shedding: true,
                handed_off,
                ..
            } => mem::take(handed_off),
            PrimaryHandoff::Off | PrimaryHandoff::Shed { .. } => Vec::new(),
        };
        let remaining = self.local_primaries();
        *handoff = PrimaryHandoff::Walking {
            shedding: false,
            answers_due_at: self.heartbeat_answers_due_at(&remaining),
            remaining: remaining.into(),
            handed_off,
            given: Box::new([0; HANDOFF_NODES]),
            leaving: 0,
            answers: HeartbeatAnswers::default(),
        };
        drop(handoff);

        // A create or a target's reply can arrive before the next tick.
        let mut state = self.primary_rebalance.borrow_mut();
        let metadata = self.plane.metadata();
        if let Some(consensus) = metadata.consensus.as_ref()
            && state.view == Some(consensus.view())
            && state.installed_at == consensus.installed_at()
            && let Some(local) = state.eligible.get_mut(usize::from(consensus.node_id()))
        {
            *local = false;
            let known = state.readiness_known;
            let live = state.live_nodes;
            self.update_placement_readiness(
                &mut state,
                consensus,
                self.bus.monotonic_now(),
                true,
                known,
                live,
            );
        } else {
            state.keep_granted_moves();
            metadata.observe_replica_readiness(&[], 0, 0, None);
        }
    }

    /// The tick by which every peer had the time to answer a heartbeat that
    /// each of `namespaces` sends from now on.
    fn heartbeat_answers_due_at(&self, namespaces: &[IggyNamespace]) -> u64 {
        let partitions = self.plane.partitions();
        let wait = namespaces
            .iter()
            .filter_map(|namespace| partitions.peek_by_ns(namespace))
            .map(|partition| heartbeat_answer_ticks(partition.consensus().heartbeat_schedule()))
            .max()
            .unwrap_or(0);
        partitions.tick_clock().now().saturating_add(wait)
    }

    /// Whether the handoff still has a partition to visit or a view change of
    /// its own to wait for.
    pub fn primary_handoff_pending(&self) -> bool {
        matches!(
            *self.primary_handoff.borrow(),
            PrimaryHandoff::Walking { .. }
        )
    }

    /// Note the heartbeats of `queue` that leave now, for the pass that walks.
    pub(crate) fn note_heartbeats_sent(&self, queue: &[commit_batch::QueuedCommit]) {
        let PrimaryHandoff::Walking { answers, .. } = &mut *self.primary_handoff.borrow_mut()
        else {
            return;
        };
        // The `Commit` of a learner is no heartbeat of the group.
        for queued in queue.iter().filter(|queued| queued.member != u8::MAX) {
            let entry = &queued.entry;
            answers.note_sent(
                IggyNamespace::from_raw(entry.group),
                entry.view,
                entry.timestamp_monotonic,
            );
        }
    }

    /// Note the reply `entry` of `node`, for the pass that walks.
    pub(crate) fn note_heartbeat_answer(&self, node: u8, entry: &CommitReplyEntry) {
        if let PrimaryHandoff::Walking { answers, .. } = &mut *self.primary_handoff.borrow_mut() {
            answers.note_answer(
                IggyNamespace::from_raw(entry.group),
                node,
                entry.view,
                entry.timestamp_monotonic,
                !entry.storage_recovering() && !entry.leaving() && !entry.copy_unavailable(),
            );
        }
    }

    /// The partition `namespace` registered another life of `node`.
    pub(crate) fn forget_heartbeat_answer(&self, namespace: IggyNamespace, node: u8) {
        if let PrimaryHandoff::Walking { answers, .. } = &mut *self.primary_handoff.borrow_mut() {
            answers.forget(namespace, node);
        }
    }

    /// A node that leaves takes no primary: not from a move, not from a
    /// handoff, and not as the first primary of a new partition.
    pub(crate) fn is_leaving(&self) -> bool {
        matches!(
            *self.primary_handoff.borrow(),
            PrimaryHandoff::Walking {
                shedding: false,
                ..
            } | PrimaryHandoff::Done
        )
    }

    /// Whether this node may take a partition primary. An overloaded node
    /// takes none, like one that leaves, but it stays ready for the HTTP
    /// probe and keeps the metadata primary.
    pub(crate) fn may_lead_partitions(&self) -> bool {
        !self.is_leaving() && !self.node_overloaded()
    }

    /// Local metadata readiness shared by peer and HTTP probes. It does not
    /// attest to quorum or the state of individual partitions.
    pub fn metadata_ready(&self) -> bool {
        let metadata = self.plane.metadata();
        metadata.consensus.as_ref().is_some_and(consensus_ready)
            && metadata.applied_frontier().storage_verified()
            && !self.is_leaving()
    }

    /// A recovered partition can answer before the node has any spare
    /// transfer capacity. Keep elections independent of voluntary placement.
    fn accepts_primary_placement(&self) -> bool {
        self.may_lead_partitions()
            && !self
                .plane
                .partitions()
                .recovery_at_capacity(crate::PARTITION_TRANSFERS_INFLIGHT_MAX)
    }

    /// Takes the sender of `vote` for a node that leaves, if it is the primary
    /// of the group and its vote gives the group to this node.
    ///
    /// The coordinator moves no primary to a node that leaves, so a primary
    /// that gives a group to this node during the pass hands it off: that peer
    /// leaves too, and it gets no partition from this node. Without this,
    /// nodes that stop at the same time hand their partitions to each other
    /// until the timeout.
    ///
    /// A move granted just before this node began to leave, a primary that
    /// steps down for another reason, or a view that this replica missed makes
    /// a peer that stays look like one that leaves. If no other target is
    /// left, the partitions of this shard wait for a heartbeat timeout, as
    /// they did before the handoff existed.
    pub(crate) fn note_group_given_up(
        &self,
        consensus: &VsrConsensus<B>,
        vote: &StartViewChangeHeader,
    ) {
        let mut handoff = self.primary_handoff.borrow_mut();
        let PrimaryHandoff::Walking { leaving, .. } = &mut *handoff else {
            return;
        };
        // The first test also proves that `vote.replica` is a member.
        if consensus.primary_index(consensus.log_view()) == vote.replica
            && consensus.is_primary_for_view(vote.view)
        {
            *leaving |= 1_u32
                .checked_shl(u32::from(consensus.member_node(vote.replica)))
                .unwrap_or(0);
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
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants, and only the seven named here can fence the \
                  rebalance authority; every other message leaves it"
    )]
    pub(crate) fn fence_rebalance_authority(&self, message: &MessageBag) {
        if message.routing().1 != METADATA_GROUP {
            return;
        }
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        // A vote for the current view cannot depose its normal primary. Late
        // votes keep arriving after a view change and must not reset readiness.
        let invalidates = match message {
            MessageBag::StartViewChange(message) => message.header().view > consensus.view(),
            MessageBag::DoViewChange(message) => message.header().view > consensus.view(),
            MessageBag::StartView(message) => message.header().view >= consensus.view(),
            MessageBag::RequestStartView(message) => message.header().view > consensus.view(),
            MessageBag::Commit(message) => commit_batch::verified_entries::<_, CommitEntry>(
                message,
                message.header().checksum_body,
            )
            .is_some_and(|entries| {
                entries
                    .iter()
                    .any(|entry| entry.group == METADATA_GROUP && entry.view > consensus.view())
            }),
            MessageBag::Prepare(message) => message.header().view > consensus.view(),
            MessageBag::RepairPrepare(message) => message.header().0.view > consensus.view(),
            _ => false,
        };
        // Drop authority before a metadata handler can suspend on persistence,
        // so no reply handled meanwhile grants a move or credits admission.
        if invalidates {
            self.primary_rebalance.borrow_mut().reset_authority();
            self.plane
                .metadata()
                .observe_tiered_storage_readiness(false);
        }
    }

    pub(crate) async fn tick_primary_rebalance(&self) {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        if self.id == 0 {
            self.sync_probe_configuration(consensus);
            self.retain_partition_directories(
                self.bus.monotonic_now(),
                consensus.is_primary()
                    && self.primary_rebalance.borrow().view == Some(consensus.view()),
            );
        }
        if self.id != 0
            || !metadata.applied_frontier().storage_verified()
            || !consensus.is_primary()
            || !consensus_ready(consensus)
        {
            let mut state = self.primary_rebalance.borrow_mut();
            state.reset_authority();
            state.live_nodes = u32::MAX;
            state.replication = PartitionReplication::default();
            state.replication_pass = PartitionReplicationPass::default();
            drop(state);
            if self.id == 0 {
                self.credit_held_probe(consensus);
            }
            metadata.observe_replica_readiness(&[], 0, 0, None);
            metadata.observe_tiered_storage_readiness(false);
            if self.id == 0 {
                metadata
                    .mux_stm
                    .streams()
                    .set_partition_directory_ready_nodes(u32::MAX);
            }
            return;
        }
        let now = self.bus.monotonic_now();
        // After a shrink the sole voter has a quorum without a peer probe.
        if consensus.replica_count() == 1 {
            let _: bool = self.credit_partition_admission(consensus, now, Duration::ZERO);
        }
        let RebalanceSends {
            outgoing,
            learner_probes,
            captures,
        } = self.plan_rebalance_tick(consensus, now);
        for probe in captures {
            if let Some(source) = self.partition_primary_node(probe.namespace, probe.partition_view)
            {
                // A capture the bus refused expires with its move after
                // `PROBE_TIMEOUT`.
                let _: bool = self.send_rebalance(source, probe, &[]).await;
            }
        }
        for (replica, probe) in outgoing {
            let (statuses, unsent) = self.next_status_batch(replica);
            let node = consensus.member_node(replica);
            if !self.send_rebalance(node, probe, &statuses).await {
                self.primary_rebalance.borrow_mut().forget_unsent(
                    replica,
                    node,
                    probe.nonce,
                    unsent,
                );
            }
        }
        for (node, probe) in learner_probes {
            if !self.send_rebalance(node, probe, &[]).await
                && let Some(learner) = self
                    .primary_rebalance
                    .borrow_mut()
                    .learners
                    .iter_mut()
                    .find(|learner| learner.node == node)
            {
                learner.peer.forget_unsent(probe.nonce);
            }
        }
    }

    /// One tick of the coordinator on the ready metadata primary: refresh its
    /// view of the peers, publish readiness, liveness and the replication
    /// counts, and plan moves. Returns the frames to send once the state is
    /// released.
    fn plan_rebalance_tick(&self, consensus: &VsrConsensus<B>, now: Instant) -> RebalanceSends {
        let metadata = self.plane.metadata();
        let mut outgoing = Vec::new();
        let mut learner_probes = Vec::new();
        let mut captures = Vec::new();
        let mut state = self.primary_rebalance.borrow_mut();
        let members = consensus.members();
        let replicas = usize::from(consensus.replica_count());
        // Placement, liveness and backoffs are read by node id.
        let node_slots = members
            .nodes()
            .iter()
            .max()
            .map_or(0, |node| usize::from(*node) + 1);
        if state.view != Some(consensus.view()) {
            self.restart_rebalance_view(&mut state, consensus, replicas, node_slots, now);
        }
        // Learners registered since the last tick start unprobed, kept ones
        // keep their probe state.
        let learners = consensus.learners();
        let registered = learners.learners();
        state.sync_learners(registered);
        let changed = self.probe_voters(&mut state, consensus, &members, now, &mut outgoing);
        self.probe_learners(&mut state, consensus, now, &mut learner_probes);
        let readiness_known = state
            .peers
            .iter()
            .enumerate()
            .all(|(index, peer)| index == usize::from(consensus.replica()) || peer.heard);
        // Placement readiness drops a node whose metadata consensus has not
        // settled, which says nothing about whether it holds its
        // partitions. Liveness is whether it answers at all.
        let mut live_by_node = vec![false; node_slots];
        for (replica, node) in (0..).zip(members.nodes()) {
            live_by_node[usize::from(*node)] = replica == consensus.replica()
                || state.peers[usize::from(replica)]
                    .live_at
                    .is_some_and(|live| now.duration_since(live) <= PROBE_TIMEOUT);
        }
        let live_nodes = if readiness_known {
            node_mask(&live_by_node)
        } else {
            u32::MAX
        };
        self.update_placement_readiness(
            &mut state,
            consensus,
            now,
            changed,
            readiness_known,
            live_nodes,
        );
        // Published every tick because this node's own flag can change
        // without any peer's report changing.
        let tiered_storage_ready = self.cluster_tiered_storage_ready(
            &state,
            consensus,
            &members,
            registered,
            readiness_known,
            now,
        );
        metadata.observe_tiered_storage_readiness(tiered_storage_ready);
        self.advance_replication_pass(&mut state, &live_by_node, readiness_known, now);
        self.expire_pending_moves(&mut state, now);
        self.judge_lost_primaries(&mut state, consensus, &members, now);
        self.watch_moved_primaries(&mut state, now);
        self.plan_primary_moves(&mut state, consensus, now, &mut captures);
        RebalanceSends {
            outgoing,
            learner_probes,
            captures,
        }
    }

    fn update_placement_readiness(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        now: Instant,
        changed: bool,
        readiness_known: bool,
        live_nodes: u32,
    ) {
        let metadata = self.plane.metadata();
        // A voter can decline new primaries long before it stops answering.
        if changed || (state.readiness_known && state.live_nodes & !live_nodes != 0) {
            state.stable_since = now;
            state.stable_ticks = self.partition_ticks().collect();
            state.keep_granted_moves();
        }
        let local_follower = !self.is_leaving()
            && state.eligible.get(usize::from(consensus.node_id())) == Some(&false);
        // A create can come before the next tick finds that an answer expired.
        let eligible_until = (0..)
            .zip(consensus.members().nodes())
            .filter(|&(replica, node)| {
                replica != consensus.replica()
                    && state.eligible.get(usize::from(*node)) == Some(&true)
            })
            .filter_map(|(replica, _)| state.peers.get(usize::from(replica))?.ready_at)
            .min()
            .map(|ready| ready + PROBE_TIMEOUT);
        if changed
            || readiness_known != state.readiness_known
            || live_nodes != state.live_nodes
            || local_follower != state.local_follower
            || eligible_until != state.eligible_until
        {
            state.readiness_known = readiness_known;
            state.local_follower = local_follower;
            state.eligible_until = eligible_until;
            if readiness_known {
                // A remote reply cannot distinguish overload from departure.
                let local = 1_u32
                    .checked_shl(u32::from(consensus.node_id()))
                    .unwrap_or(0);
                let followers = if local_follower { local } else { 0 };
                let unconfirmed = live_nodes & !node_mask(&state.eligible) & !local;
                metadata.observe_replica_readiness(
                    &state.eligible,
                    followers,
                    unconfirmed,
                    eligible_until,
                );
            } else {
                metadata.observe_replica_readiness(&[], 0, 0, None);
            }
        }
        if live_nodes != state.live_nodes {
            state.live_nodes = live_nodes;
            metadata
                .mux_stm
                .streams()
                .set_partition_directory_ready_nodes(live_nodes);
        }
    }

    /// Start coordinating the view of `consensus`, keeping only the newest
    /// accepted metadata probe.
    fn restart_rebalance_view(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        replicas: usize,
        node_slots: usize,
        now: Instant,
    ) {
        let metadata = self.plane.metadata();
        let streams = metadata.mux_stm.streams();
        let changes_sent = streams.partition_status_last_change();
        // The failover that made this node metadata primary can also
        // have given it partitions, and its shards may have reported
        // them before this view started. No metadata primary relayed
        // those, so this node's own reports count as changed after it.
        streams.mark_partition_statuses_changed(&self.partition_status_outbox.namespaces());
        *state = PrimaryRebalance {
            view: Some(consensus.view()),
            installed_at: consensus.installed_at(),
            // A partition's members never move, so placement waits to
            // hear from every peer rather than presume the node whose
            // failure started this view is ready.
            // Reports from before this view went out under the last
            // metadata primary or come round in the cycle. The changes
            // a failover makes come after it, so they go first.
            peers: vec![
                Peer {
                    changes_sent,
                    ..Peer::default()
                };
                replicas
            ],
            eligible: vec![false; node_slots],
            view_since: now,
            next_quorum_scan: now,
            backoffs: vec![TargetBackoff::default(); node_slots],
            stable_since: now,
            stable_ticks: self.partition_ticks().collect(),
            next_move: now,
            next_watch: now,
            received_probe: state.received_probe,
            ..PrimaryRebalance::default()
        };
    }

    /// Mark which members placement may use, and probe the members due for
    /// one, at most `PROBES_PER_TICK`. Returns whether a member's readiness
    /// changed.
    fn probe_voters(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        members: &ReplicaSet,
        now: Instant,
        outgoing: &mut Vec<(u8, PrimaryRebalanceHeader)>,
    ) -> bool {
        let mut changed = false;
        let admission_opened = state.admission_opened;
        let start = state.next_voter;
        for replica in (start..members.len()).chain(0..start) {
            let index = usize::from(replica);
            let node = usize::from(members.nodes()[index]);
            let ready = if replica == consensus.replica() {
                self.accepts_primary_placement()
            } else {
                let peer = &mut state.peers[index];
                peer.follow_life(consensus.confirmed_peer_incarnation(replica));
                peer.ready_at
                    .is_some_and(|ready| now.duration_since(ready) <= PROBE_TIMEOUT)
            };
            if state.eligible[node] != ready {
                state.eligible[node] = ready;
                changed = true;
            }
            if replica == consensus.replica() || outgoing.len() == PROBES_PER_TICK {
                continue;
            }
            let peer = &mut state.peers[index];
            peer.observe_transport(now, self.bus.replica_is_up(members.nodes()[index]));
            let elapsed = peer.sent_at.map_or(PROBE_TIMEOUT + PROBE_INTERVAL, |sent| {
                now.duration_since(sent)
            });
            if peer.nonce.is_some() && elapsed > PROBE_TIMEOUT {
                peer.timeout(now);
            }
            // A backup that answered a probe sent before admission opened
            // would otherwise wait a full interval for its own credit. The
            // re-probe is stamped at or after the opening, so it runs once.
            let missed_opening = peer.nonce.is_none()
                && admission_opened
                    .is_some_and(|opened| peer.sent_at.is_some_and(|sent| sent < opened));
            let interval = if peer.status_burst {
                STATUS_BURST_INTERVAL
            } else {
                PROBE_INTERVAL
            };
            if !missed_opening
                && ((peer.nonce.is_some() && elapsed <= PROBE_TIMEOUT) || elapsed < interval)
            {
                continue;
            }
            let nonce = self.next_forward_nonce(consensus.replica());
            peer.replied &= peer.nonce.is_none();
            peer.nonce = Some(nonce);
            peer.sent_at = Some(now);
            peer.status_burst = false;
            outgoing.push((replica, probe_header(consensus, nonce)));
            if outgoing.len() == PROBES_PER_TICK {
                state.next_voter = (replica + 1) % members.len();
            }
        }
        changed
    }

    /// Probe the learners due for a health probe, at most `PROBES_PER_TICK`.
    fn probe_learners(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        now: Instant,
        learner_probes: &mut Vec<(u8, PrimaryRebalanceHeader)>,
    ) {
        for learner in &mut state.learners {
            if learner_probes.len() == PROBES_PER_TICK {
                break;
            }
            let peer = &mut learner.peer;
            peer.observe_transport(now, self.bus.replica_is_up(learner.node));
            let elapsed = peer.sent_at.map_or(PROBE_TIMEOUT + PROBE_INTERVAL, |sent| {
                now.duration_since(sent)
            });
            if peer.nonce.is_some() && elapsed > PROBE_TIMEOUT {
                peer.timeout(now);
            }
            if (peer.nonce.is_some() && elapsed <= PROBE_TIMEOUT) || elapsed < PROBE_INTERVAL {
                continue;
            }
            let nonce = self.next_forward_nonce(consensus.replica());
            peer.nonce = Some(nonce);
            peer.sent_at = Some(now);
            learner_probes.push((learner.node, probe_header(consensus, nonce)));
        }
    }

    /// Whether every node of the cluster can tier topics, as the tick
    /// publishes it.
    fn cluster_tiered_storage_ready(
        &self,
        state: &PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        members: &ReplicaSet,
        registered: &[Learner],
        readiness_known: bool,
        now: Instant,
    ) -> bool {
        let metadata = self.plane.metadata();
        // A tiered topic's partitions can land on any member, so one that
        // is unheard in this view or whose report aged out counts against
        // the whole cluster.
        let stores_data = |peer: &Peer| {
            peer.tiered_storage_ready_at
                .is_some_and(|ready| now.duration_since(ready) <= PROBE_TIMEOUT)
        };
        readiness_known
            && metadata.applied_frontier().tiered_storage_ready()
            && state
                .peers
                .iter()
                .enumerate()
                .all(|(index, peer)| index == usize::from(consensus.replica()) || stores_data(peer))
            && state
                .learners
                .iter()
                .all(|learner| stores_data(&learner.peer))
            && metadata.mux_stm.streams().read(|inner| {
                inner.cluster.bound_nodes().all(|bound| {
                    let node = bound.slot.get();
                    members.member(node).is_some()
                        || inner.cluster.removed_metadata_voter(node).is_some()
                        || registered.iter().any(|entry| {
                            entry.node == node && entry.incarnation == bound.bound_incarnation
                        })
                })
            })
    }

    /// Take the next step of the pass that counts the cluster's partitions
    /// short of their factor or of a write quorum.
    fn advance_replication_pass(
        &self,
        state: &mut PrimaryRebalance,
        live: &[bool],
        readiness_known: bool,
        now: Instant,
    ) {
        let metadata = self.plane.metadata();
        // A pass spans ticks and takes each tick's liveness and stale
        // cutoff. Only the gauges read its counts, so churn skews them for
        // one pass at most.
        let continues = state.replication_pass.in_progress();
        if readiness_known && (continues || now >= state.next_quorum_scan) {
            if !continues {
                state.next_quorum_scan = now + PROBE_INTERVAL;
            }
            let streams = metadata.mux_stm.streams();
            let stale_before = self.reports_stale_before(state, now);
            let PrimaryRebalance {
                replication,
                replication_pass,
                ..
            } = &mut *state;
            if let Some(counts) = streams.partition_replication(
                live,
                now,
                stale_before,
                replication_pass,
                PARTITION_REPLICATION_CHUNK,
            ) {
                *replication = counts;
            }
        }
    }

    /// The time before which a partition report counts as stale, or `None`
    /// while the reports of this view may not have come round once. Those from
    /// before it came through the last metadata primary.
    pub(super) fn reports_stale_before(
        &self,
        state: &PrimaryRebalance,
        now: Instant,
    ) -> Option<Instant> {
        let reports = self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .partition_status_count();
        now.checked_sub(report_stale_after(reports))
            .filter(|cutoff| *cutoff >= state.view_since)
    }

    /// Drop the moves whose planned view ended or whose phase timed out, and
    /// watch the target of each granted move whose view ended.
    fn expire_pending_moves(&self, state: &mut PrimaryRebalance, now: Instant) {
        let metadata = self.plane.metadata();
        let PrimaryRebalance { pending, moves, .. } = &mut *state;
        pending.retain(|_, pending| {
            let current = metadata
                .partition_placement_view(pending.plan.namespace, pending.plan.created_revision);
            let invalid = current.is_none_or(|current| current.view != pending.plan.view);
            let expired = now.duration_since(pending.since)
                > match pending.phase {
                    MovePhase::Capture | MovePhase::Probe => PROBE_TIMEOUT,
                    // The coordinator cannot see whether the source used the
                    // grant. Giving up before the new view shows up would
                    // let a later round move the partition a second time.
                    MovePhase::Transfer => TRANSFER_TIMEOUT,
                };
            if !invalid && !expired {
                return true;
            }
            // The planned view ended after the grant, so watch whether
            // the target keeps the partition.
            if invalid && current.is_some() && pending.phase == MovePhase::Transfer {
                let _: Option<MovedPrimary> = moves.insert(
                    pending.plan.namespace,
                    MovedPrimary {
                        plan: pending.plan,
                        granted_at: pending.since,
                        since: now,
                    },
                );
            }
            false
        });
    }

    /// Once a probe interval, end the watch of each moved primary that its
    /// target held for `MOVE_WATCH_INTERVAL` or lost, and back off from a
    /// target that lost it or stopped answering probes as ready.
    fn watch_moved_primaries(&self, state: &mut PrimaryRebalance, now: Instant) {
        let metadata = self.plane.metadata();
        if now >= state.next_watch {
            state.next_watch = now + PROBE_INTERVAL;
            let mut failed = BTreeSet::new();
            let PrimaryRebalance {
                moves,
                backoffs,
                eligible,
                ..
            } = &mut *state;
            moves.retain(|_, moved| {
                let target = moved.plan.target;
                let (Some(current), Some(backoff)) = (
                    metadata.partition_placement_view(
                        moved.plan.namespace,
                        moved.plan.created_revision,
                    ),
                    backoffs.get_mut(usize::from(target)),
                ) else {
                    return false;
                };
                if self.partition_primary_node(moved.plan.namespace.inner(), current.view)
                    != Some(target)
                    || !eligible.get(usize::from(target)).copied().unwrap_or(false)
                {
                    backoff.record_failure(now);
                    let _: bool = failed.insert(target);
                    return false;
                }
                if now.duration_since(moved.since) >= MOVE_WATCH_INTERVAL {
                    if backoff.granted_after_setback(moved.granted_at) {
                        *backoff = TargetBackoff::default();
                    }
                    return false;
                }
                true
            });
            state.cancel_moves_to(&failed);
        }
    }

    fn partition_ticks(&self) -> impl Iterator<Item = u64> {
        iter::once(self.ticks()).chain(
            self.senders
                .iter()
                .filter(|sender| sender.shard_id() != self.id)
                .map(|sender| sender.placement().partition_tick()),
        )
    }

    /// A departing peer stops taking placements before it finishes handing
    /// off. After a crash even the first vote can wait an idle heartbeat.
    /// A shard may still have votes waiting for its next sweep after the
    /// coordinator's own elections finish.
    fn failover_pending(
        &self,
        state: &PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        now: Instant,
    ) -> bool {
        let wait = consensus
            .heartbeat_schedule()
            .backup_wait_ticks(HeartbeatState::Idle);
        now.duration_since(state.stable_since) < FAILOVER_WAIT_MAX
            && consensus
                .members()
                .nodes()
                .iter()
                .any(|&node| !state.eligible[usize::from(node)])
            && (self
                .partition_ticks()
                .zip(&state.stable_ticks)
                .any(|(tick, &start)| tick.saturating_sub(start) < wait)
                || self.plane.partitions().primary_changes_in_flight() > 0
                || self
                    .senders
                    .iter()
                    .any(|sender| sender.placement().failover_pending()))
    }

    /// Plan the moves of a round when one is due, and queue the probe that
    /// captures each source's commit point.
    fn plan_primary_moves(
        &self,
        state: &mut PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        now: Instant,
        captures: &mut Vec<PrimaryRebalanceHeader>,
    ) {
        let metadata = self.plane.metadata();
        if state.pending.len() < REBALANCE_MOVES_INFLIGHT_MAX
            && now >= state.next_move
            && now.duration_since(state.stable_since) >= STABLE_INTERVAL
        {
            state.next_move = now + PROBE_INTERVAL;
            if self.failover_pending(state, consensus, now) {
                return;
            }
            // A backed-off target that may get no move now also sits out as a
            // source: it lost the primaries moved to it, so it rarely has any
            // to give.
            let mut allowances = state.move_allowances(now);
            let mut candidates = state.eligible.clone();
            for (eligible, allowance) in candidates.iter_mut().zip(&allowances) {
                *eligible &= *allowance > 0;
            }
            // Each planned move joins the moves in flight, so the next
            // pick counts it as done and the round ends in balance.
            let mut inflight: BTreeMap<_, _> = state
                .pending
                .iter()
                .map(|(namespace, pending)| (*namespace, pending.plan))
                .collect();
            while inflight.len() < REBALANCE_MOVES_INFLIGHT_MAX
                && let Some(plan) =
                    metadata.primary_rebalance_candidate(&candidates, state.cursor, &inflight)
            {
                let target = usize::from(plan.target);
                if let Some(allowance) = allowances.get_mut(target)
                    && let Some(eligible) = candidates.get_mut(target)
                {
                    *allowance = allowance.saturating_sub(1);
                    *eligible &= *allowance > 0;
                }
                let mut probe =
                    probe_header(consensus, self.next_forward_nonce(consensus.replica()));
                probe.kind = PrimaryRebalanceKind::SourceProbe;
                probe.namespace = plan.namespace.inner();
                probe.created_revision = plan.created_revision;
                // The partition kinds name the probed group's epoch.
                probe.configuration_epoch = plan.configuration_epoch;
                probe.partition_view = plan.view;
                state.cursor = Some(plan.namespace);
                let _: Option<PartitionPrimaryTransfer> = inflight.insert(plan.namespace, plan);
                let _: Option<PendingMove> = state.pending.insert(
                    plan.namespace,
                    PendingMove {
                        confirmed: 0,
                        plan,
                        probe,
                        phase: MovePhase::Capture,
                        since: now,
                    },
                );
                captures.push(probe);
            }
        }
    }

    /// Whether `report` may commit as far as its store duty heir goes. Only an
    /// `ObjectsSettled` store duty names an heir, and it passes only on the
    /// metadata primary with verified storage, for an heir that is a member
    /// other than the reporting node and can tier topics: by this node's own
    /// state, or by its answer to a probe of this view within
    /// [`PROBE_TIMEOUT`]. Every other report passes.
    #[must_use]
    pub fn store_heir_ready(&self, report: &ReportClusterTransitionRequest) -> bool {
        if let ReportClusterTransitionRequest::StoreDuty {
            node,
            duty:
                WireStoreDuty::FencedOwnerReleased {
                    successor,
                    incarnation,
                },
        } = report
        {
            return self.fenced_store_owner_ready(
                *node,
                iggy_common::StorageIncarnation::from(*incarnation),
                *successor,
            );
        }
        if let ReportClusterTransitionRequest::StoreDuty {
            node,
            duty: WireStoreDuty::ReplaceClaimSuccessor,
        } = report
        {
            return self.claim_successor_replacement_ready(*node);
        }
        let ReportClusterTransitionRequest::StoreDuty {
            node,
            duty: WireStoreDuty::ObjectsSettled { successor },
        } = report
        else {
            return true;
        };
        let metadata = self.plane.metadata();
        let Some(group) = metadata.consensus.as_ref() else {
            return false;
        };
        let Some(heir) = successor.filter(|heir| heir != node) else {
            return false;
        };
        let Some(member) = group.members().member(heir) else {
            return false;
        };
        if !group.is_primary() || !metadata.applied_frontier().storage_verified() {
            return false;
        }
        if member == group.replica() {
            return metadata.applied_frontier().tiered_storage_ready();
        }
        let state = self.primary_rebalance.borrow();
        state.view == Some(group.view())
            && state.installed_at == group.installed_at()
            && state
                .peers
                .get(usize::from(member))
                .and_then(|peer| peer.tiered_storage_ready_at)
                .is_some_and(|verified| {
                    self.bus.monotonic_now().saturating_duration_since(verified) <= PROBE_TIMEOUT
                })
    }

    /// Bit `n` for every node currently observed live in the metadata primary's
    /// current view (independent of partition leadership eligibility).
    #[must_use]
    pub fn live_metadata_nodes_mask(&self) -> u32 {
        self.peer_observations()
            .iter()
            .filter(|peer| peer.reachability == PeerReachability::Reachable)
            .filter_map(|peer| 1_u32.checked_shl(u32::from(peer.node)))
            .fold(0, |mask, bit| mask | bit)
    }

    /// Bit `n` for every node that missed at least
    /// [`SUSTAINED_UNREACHABLE_ROUNDS`] consecutive probe rounds in the current
    /// metadata view without answering.
    #[must_use]
    pub fn sustained_unreachable_nodes_mask(&self) -> u32 {
        self.peer_observations()
            .iter()
            .filter(|peer| peer.sustained_unreachable)
            .filter_map(|peer| 1_u32.checked_shl(u32::from(peer.node)))
            .fold(0, |mask, bit| mask | bit)
    }

    /// Last completed metadata target voter probe on shard 0 in the current view.
    #[must_use]
    pub fn last_metadata_target_probe(&self) -> Option<MetadataTargetProbe> {
        let consensus = self.plane.metadata().consensus.as_ref()?;
        let state = self.primary_rebalance.borrow();
        (self.id == 0
            && state.view == Some(consensus.view())
            && state.installed_at == consensus.installed_at())
        .then_some(state.last_target_probe)
        .flatten()
    }

    /// What shard 0 of the metadata primary observes of every node of the
    /// group in its current view, voters in member order and then learners.
    #[must_use]
    pub fn peer_observations(&self) -> Vec<PeerObservation> {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return Vec::new();
        };
        let state = self.primary_rebalance.borrow();
        if self.id != 0
            || state.view != Some(consensus.view())
            || state.installed_at != consensus.installed_at()
        {
            return Vec::new();
        }
        state
            .observations(
                &consensus.members(),
                consensus.replica(),
                |member| consensus.confirmed_peer_incarnation(member),
                self.bus.monotonic_now(),
            )
            .filter(|observation| consensus.role_of(observation.node) == Some(observation.role))
            .collect()
    }

    /// Oldest acceptable report for a maintenance assessment. Evidence must
    /// come from this metadata view and fall inside the freshness window.
    #[must_use]
    pub fn partition_report_cutoff(&self) -> Option<Instant> {
        let consensus = self.plane.metadata().consensus.as_ref()?;
        let state = self.primary_rebalance.borrow();
        (self.id == 0
            && state.view == Some(consensus.view())
            && state.installed_at == consensus.installed_at())
        .then(|| {
            let count = self
                .plane
                .metadata()
                .mux_stm
                .streams()
                .partition_status_count();
            self.bus
                .monotonic_now()
                .checked_sub(report_stale_after(count))
                .map_or(state.view_since, |cutoff| cutoff.max(state.view_since))
        })
    }

    fn sync_probe_configuration(&self, consensus: &VsrConsensus<B>) {
        let mut state = self.primary_rebalance.borrow_mut();
        if state.installed_at != consensus.installed_at() {
            *state = PrimaryRebalance {
                installed_at: consensus.installed_at(),
                ..PrimaryRebalance::default()
            };
            self.plane
                .metadata()
                .applied_frontier()
                .clear_partition_freshness();
        }
    }

    /// The next run of directory reports for `peer`, advancing its cursors,
    /// with the cursors from before it for a send that fails.
    fn next_status_batch(&self, peer: u8) -> (Vec<PartitionStatusEntry>, StatusCursors) {
        let mut state = self.primary_rebalance.borrow_mut();
        let Some(cursor) = state.peers.get_mut(usize::from(peer)) else {
            return (Vec::new(), StatusCursors::default());
        };
        let before = StatusCursors {
            status_cursor: cursor.status_cursor,
            changes_sent: cursor.changes_sent,
        };
        let streams = self.plane.metadata().mux_stm.streams();
        // Changes first: a new primary reaches every node within a probe, not
        // once the cycle through every partition comes back to it.
        let (mut batch, changes_sent) =
            streams.partition_status_changes(cursor.changes_sent, STATUS_ENTRIES_PER_FRAME);
        cursor.changes_sent = changes_sent;
        let room = STATUS_ENTRIES_PER_FRAME - batch.len();
        if room > 0 {
            let (cycle, last) = streams.partition_status_batch(
                cursor.status_cursor,
                room,
                STATUS_ENTRIES_SCANNED_PER_FRAME,
            );
            cursor.status_cursor = last;
            batch.extend(cycle);
        }
        (batch, before)
    }

    /// Node id of the primary `view` assigns in the committed partition behind
    /// `namespace`. `None` on a shard with no metadata group, so only the
    /// coordinator asks. A shard asks the consensus of its own partition.
    fn partition_primary_node(&self, namespace: u64, view: u32) -> Option<u8> {
        let nodes = self.plane.metadata().consensus.as_ref()?.replica_count();
        let members = self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .members_for_namespace(IggyNamespace::from_raw(namespace))?;
        metadata::stm::stream::primary_of(members, view, nodes)
    }

    /// Once per probe interval, check one chunk of the directory for deleted
    /// partitions. The cross shard directory lock is held for one chunk only.
    fn retain_partition_directories(&self, now: Instant, primary: bool) {
        if self
            .partition_directory_retained_at
            .get()
            .is_some_and(|retained| now.duration_since(retained) < PROBE_INTERVAL)
        {
            return;
        }
        self.partition_directory_retained_at.set(Some(now));
        let streams = self.plane.metadata().mux_stm.streams();
        if primary {
            let outbox = &self.partition_status_outbox;
            let (batch, _) = outbox.next_batch_at(DIRECTORY_RETAIN_CHUNK, now);
            let mut entries = outbox.entries.borrow_mut();
            let () = streams.read(|inner| {
                for status in batch {
                    if entries
                        .get(&status.namespace)
                        .is_some_and(|entry| !entry.changed)
                        && inner
                            .committed_partition(IggyNamespace::from_raw(status.namespace))
                            .is_none_or(|partition| {
                                partition.created_revision != status.created_revision
                            })
                    {
                        let _removed = entries.remove(&status.namespace);
                    }
                }
            });
        }
        let next = streams.retain_partition_directory(
            self.partition_directory_retain_cursor.get(),
            DIRECTORY_RETAIN_CHUNK,
        );
        self.partition_directory_retain_cursor.set(next);
    }

    /// Take in partition reports from peers.
    pub(crate) fn record_partition_statuses(&self, statuses: &[PartitionStatusEntry]) {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        if statuses.is_empty() {
            return;
        }
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .record_partition_statuses(
                statuses,
                consensus.node_id(),
                consensus.replica_count(),
                self.bus.monotonic_now(),
            );
    }

    pub(crate) async fn on_primary_rebalance(
        &self,
        header: PrimaryRebalanceHeader,
        statuses: Vec<PartitionStatusEntry>,
    ) {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        if self.id != 0
            || header.cluster != consensus.cluster()
            || consensus.role_of(header.replica).is_none()
            || header.view != consensus.view()
        {
            return;
        }
        let now = self.bus.monotonic_now();
        self.sync_probe_configuration(consensus);
        match header.kind {
            PrimaryRebalanceKind::MetadataProbe
            | PrimaryRebalanceKind::PartitionProbe
            | PrimaryRebalanceKind::SourceProbe => {
                self.on_rebalance_probe(consensus, header, &statuses, now)
                    .await;
            }
            PrimaryRebalanceKind::MetadataReply => {
                self.on_metadata_rebalance_reply(consensus, header, &statuses, now);
            }
            PrimaryRebalanceKind::SourceReply => {
                self.on_source_rebalance_reply(consensus, header, now).await;
            }
            PrimaryRebalanceKind::PartitionReply => {
                self.on_partition_rebalance_reply(consensus, header, now)
                    .await;
            }
            PrimaryRebalanceKind::PrimaryTransfer => {
                self.on_primary_transfer_grant(consensus, header, now);
            }
        }
    }

    /// A probe from the metadata primary: a partition or source probe goes
    /// to the shard that owns the partition once this node is ready, and
    /// every other one gets its reply here.
    async fn on_rebalance_probe(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        probe_statuses: &[PartitionStatusEntry],
        now: Instant,
    ) {
        if header.replica != consensus.primary_node(header.view) {
            return;
        }
        if header.kind == PrimaryRebalanceKind::MetadataProbe
            && metadata_target::is_challenge(header.nonce)
        {
            self.reply_target_challenge(consensus, header).await;
            return;
        }
        if header.kind == PrimaryRebalanceKind::MetadataProbe
            && header.configuration_epoch != consensus.configuration_epoch()
        {
            // Evidence of touch with the quorum of another configuration epoch
            // cannot keep this node's admission open across the voter change.
            return;
        }
        if header.kind != PrimaryRebalanceKind::MetadataProbe && consensus_ready(consensus) {
            // A probe the inbox refused expires the coordinator's move after
            // `PROBE_TIMEOUT`.
            let _: bool = self.send_local_rebalance(
                self.rebalance_partition_shard(header.namespace),
                if header.kind == PrimaryRebalanceKind::SourceProbe {
                    LocalRebalance::Capture(header)
                } else {
                    LocalRebalance::Probe(header)
                },
            );
            return;
        }
        if header.kind == PrimaryRebalanceKind::MetadataProbe {
            self.credit_backup_freshness(consensus, &header, now);
            self.record_partition_statuses(probe_statuses);
        }
        let mut reply = header;
        if header.kind == PrimaryRebalanceKind::MetadataProbe {
            reply.commit = 0;
            reply.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
        }
        reply.replica = consensus.node_id();
        reply.kind = match header.kind {
            PrimaryRebalanceKind::MetadataProbe => PrimaryRebalanceKind::MetadataReply,
            PrimaryRebalanceKind::SourceProbe => PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PartitionProbe
            | PrimaryRebalanceKind::MetadataReply
            | PrimaryRebalanceKind::PartitionReply
            | PrimaryRebalanceKind::SourceReply
            | PrimaryRebalanceKind::PrimaryTransfer => PrimaryRebalanceKind::PartitionReply,
        };
        reply.ready = u8::from(
            header.kind == PrimaryRebalanceKind::MetadataProbe
                && self.metadata_ready()
                && self.accepts_primary_placement(),
        );
        reply.tiered_storage_ready = u8::from(
            header.kind == PrimaryRebalanceKind::MetadataProbe
                && self
                    .plane
                    .metadata()
                    .applied_frontier()
                    .tiered_storage_ready(),
        );
        if header.kind == PrimaryRebalanceKind::MetadataProbe {
            self.partition_status_outbox.observe_probe_view(
                header.view,
                consensus.installed_at(),
                now,
            );
            let (statuses, unsent) = self.next_reported_statuses();
            if !self.send_rebalance(header.replica, reply, &statuses).await {
                self.partition_status_outbox
                    .forget_unsent(&statuses, unsent);
            }
            let pending = self.partition_status_outbox.changes.borrow().len();
            if pending > 0 {
                tracing::debug!(
                    pending_status_changes = pending,
                    "partition reports queued after metadata probe"
                );
            }
        } else {
            // A reply the bus refused expires the coordinator's move after
            // `PROBE_TIMEOUT`.
            let _: bool = self.send_rebalance(header.replica, reply, &[]).await;
        }
    }

    /// A peer's reply to a metadata probe of this primary: note its readiness
    /// and its partition reports, and credit partition admission when a
    /// quorum's evidence is fresh.
    fn on_metadata_rebalance_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        statuses: &[PartitionStatusEntry],
        now: Instant,
    ) {
        if consensus.is_primary() && consensus_ready(consensus) {
            if metadata_target::is_challenge(header.nonce) {
                self.record_target_reply(consensus, &header, now);
                return;
            }
            if header.configuration_epoch != consensus.configuration_epoch() {
                // A reply from another configuration epoch stands for touch
                // with a quorum this node no longer belongs to.
                return;
            }
            let (answered, evidence) = {
                let mut state = self.primary_rebalance.borrow_mut();
                let answered = state.observe_peer(&consensus.members(), &header, now);
                // A create or a grant can run before the next tick.
                if answered
                    && header.ready != 1
                    && let Some(eligible) = state.eligible.get_mut(usize::from(header.replica))
                    && *eligible
                {
                    *eligible = false;
                    let known = state.readiness_known;
                    let live = state.live_nodes;
                    self.update_placement_readiness(&mut state, consensus, now, true, known, live);
                }
                (
                    answered,
                    state.quorum_evidence(
                        &consensus.members(),
                        consensus.replica(),
                        consensus.quorum_replication(),
                        now,
                    ),
                )
            };
            // The next tick would reach the same verdict, but a create
            // prepared before it would still be admitted.
            if answered && header.tiered_storage_ready != 1 {
                self.plane
                    .metadata()
                    .observe_tiered_storage_readiness(false);
            }
            // Only a reply to the outstanding probe carries reports
            // newer than what the directory already holds.
            if answered && let Some(member) = consensus.members().member(header.replica) {
                let streams = self.plane.metadata().mux_stm.streams();
                let before = (statuses.len() == STATUS_ENTRIES_PER_FRAME)
                    .then(|| streams.partition_status_last_change());
                self.record_partition_statuses(statuses);
                if let Some(before) = before {
                    let changed = streams
                        .partition_status_last_change()
                        .saturating_sub(before);
                    let mut state = self.primary_rebalance.borrow_mut();
                    state.peers[usize::from(member)].status_burst = changed >= STATUS_BURST_CHANGES;
                }
                let views: Vec<_> = statuses
                    .iter()
                    .map(|status| metadata::impls::metadata::PartitionPlacementView {
                        namespace: IggyNamespace::from_raw(status.namespace),
                        created_revision: status.created_revision,
                        configuration_epoch: status.configuration_epoch,
                        view: status.view,
                    })
                    .collect();
                self.observe_partition_views(&views);
            }
            if let Some(sent) = evidence
                && self.credit_partition_admission(
                    consensus,
                    now,
                    now.saturating_duration_since(sent),
                )
            {
                self.primary_rebalance.borrow_mut().admission_opened = Some(now);
            }
        }
    }

    fn move_members(&self, header: &PrimaryRebalanceHeader) -> Option<(ReplicaSet, u8)> {
        let metadata = self.plane.metadata();
        let nodes = metadata.consensus.as_ref()?.replica_count();
        metadata.mux_stm.streams().with_committed_partition(
            IggyNamespace::from_raw(header.namespace),
            |partition| {
                if partition.created_revision != header.created_revision
                    || partition.configuration_epoch != header.configuration_epoch
                {
                    return None;
                }
                Some((
                    partition.replica_set(nodes),
                    partition.primary_node(header.partition_view, nodes)?,
                ))
            },
        )?
    }

    /// A source and target suffice for a small group. Wider groups need
    /// fresh evidence from additional voters in this partition's view.
    async fn on_source_rebalance_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if !consensus.is_primary() || !consensus_ready(consensus) {
            return;
        }
        let (target, probe, members, eligible) = {
            let mut state = self.primary_rebalance.borrow_mut();
            if state
                .matching_move(&header, MovePhase::Capture, now)
                .is_none()
            {
                return;
            }
            let namespace = IggyNamespace::from_raw(header.namespace);
            let Some((members, source)) = self.move_members(&header) else {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            };
            if header.replica != source {
                return;
            }
            if header.ready == 0 {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            }
            let Some(pending) = state.pending.get_mut(&namespace) else {
                return;
            };
            pending.probe.commit = header.commit;
            pending.probe.kind = PrimaryRebalanceKind::PartitionProbe;
            pending.confirmed = 1_u32 << header.replica;
            pending.phase = MovePhase::Probe;
            pending.since = now;
            (
                pending.plan.target,
                pending.probe,
                members,
                node_mask(&state.eligible),
            )
        };
        // A probe the bus refused expires with its move after `PROBE_TIMEOUT`.
        let _: bool = self.send_rebalance(target, probe, &[]).await;
        if quorum_view_change(members.len()) > 2 {
            for &node in members.nodes() {
                if node != target && node != header.replica && eligible & (1 << node) != 0 {
                    let _: bool = self.send_rebalance(node, probe, &[]).await;
                }
            }
        }
    }

    /// Only distinct confirmations for the same capture count. A refusal
    /// from a non-target still leaves other voters able to form a quorum.
    async fn on_partition_rebalance_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if !consensus.is_primary() || !consensus_ready(consensus) {
            return;
        }
        let outgoing = {
            let mut state = self.primary_rebalance.borrow_mut();
            let namespace = IggyNamespace::from_raw(header.namespace);
            let Some(matched) = state.matching_move(&header, MovePhase::Probe, now) else {
                return;
            };
            let target = matched.plan.target;
            let Some((members, source)) = self.move_members(&header) else {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            };
            let quorum = quorum_view_change(members.len());
            if members.member(header.replica).is_none()
                || (header.replica != target
                    && (header.ready == 0
                        || quorum <= 2
                        || state.eligible.get(usize::from(header.replica)) != Some(&true)))
            {
                return;
            }
            if header.ready == 0 || !self.target_still_ready(&state, consensus, target, now) {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            }
            let Some(pending) = state.pending.get_mut(&namespace) else {
                return;
            };
            pending.confirmed |= 1_u32 << header.replica;
            if pending.confirmed & (1_u32 << target) == 0
                || (pending.confirmed.count_ones() as usize) < quorum
            {
                return;
            }
            if !self.planned_view_current(&pending.plan) {
                let _: Option<PendingMove> = state.pending.remove(&namespace);
                return;
            }
            pending.probe.kind = PrimaryRebalanceKind::PrimaryTransfer;
            pending.probe.target = pending.plan.target;
            pending.phase = MovePhase::Transfer;
            pending.since = now;
            let grant = pending.probe;
            state.grants.record(CededView::from(&grant), now);
            (source, grant)
        };
        let (source, grant) = outgoing;
        if !self.send_rebalance(source, grant, &[]).await {
            self.primary_rebalance
                .borrow_mut()
                .forget_unsent_grant(&grant);
        }
    }

    /// Whether the view that `plan` takes the primary from still runs, as far
    /// as reports show. A grant for a view that an election ended moves
    /// nothing, and the watch of that move would blame its target.
    fn planned_view_current(&self, plan: &PartitionPrimaryTransfer) -> bool {
        self.plane
            .metadata()
            .partition_placement_view(plan.namespace, plan.created_revision)
            .is_some_and(|current| CededView::from(&current) == CededView::from(plan))
    }

    /// Whether `target` is still fit for a primary after the round planned its
    /// move. The tick drops the moves to a node that turned unready or lost a
    /// primary, so what arrived since the last tick counts here too.
    fn target_still_ready(
        &self,
        state: &PrimaryRebalance,
        consensus: &VsrConsensus<B>,
        target: u8,
        now: Instant,
    ) -> bool {
        let held_back = state
            .backoffs
            .get(usize::from(target))
            .is_some_and(|backoff| backoff.blocks(now))
            || state.lost_primaries.iter().any(|lost| lost.node == target);
        if held_back {
            return false;
        }
        if target == consensus.node_id() {
            return self.accepts_primary_placement()
                && self.primary_lost_at_micros() <= state.own_loss_judged;
        }
        consensus
            .members()
            .member(target)
            .and_then(|member| state.peers.get(usize::from(member)))
            .and_then(|peer| peer.ready_at)
            .is_some_and(|ready| now.duration_since(ready) <= PROBE_TIMEOUT)
    }

    /// The metadata primary's grant to hand a partition primary to its
    /// target: the shard that owns the partition defers the transfer.
    fn on_primary_transfer_grant(
        &self,
        consensus: &VsrConsensus<B>,
        header: PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if header.replica != consensus.primary_node(header.view) || !consensus_ready(consensus) {
            return;
        }
        let queued = self.send_local_rebalance(
            self.rebalance_partition_shard(header.namespace),
            LocalRebalance::Transfer {
                namespace: IggyNamespace::from_raw(header.namespace),
                request: PreparedPrimaryTransfer {
                    created_revision: header.created_revision,
                    configuration_epoch: header.configuration_epoch,
                    expected_view: header.partition_view,
                    target: header.target,
                    expires_at: now + GRANT_TIMEOUT,
                },
            },
        );
        // Another coordinator's move expires after `TRANSFER_TIMEOUT`.
        if !queued && header.replica == consensus.node_id() {
            self.primary_rebalance
                .borrow_mut()
                .forget_unsent_grant(&header);
        }
    }

    pub(crate) async fn on_local_rebalance(&self, frame: LocalRebalance) {
        match frame {
            LocalRebalance::Wire(header) => self.on_primary_rebalance(header, Vec::new()).await,
            LocalRebalance::Capture(mut header) | LocalRebalance::Probe(mut header) => {
                let capture = matches!(frame, LocalRebalance::Capture(_));
                let namespace = IggyNamespace::from_raw(header.namespace);
                let partition = self.plane.partitions().get_by_ns(&namespace);
                header.ready = u8::from(partition.is_some_and(|partition| {
                    self.rebalance_incarnation_current(namespace, header.created_revision)
                        && if capture {
                            !self.is_leaving()
                                && partition_history_ready(partition, &header)
                                && partition.consensus().is_primary()
                        } else {
                            self.accepts_primary_placement()
                                && partition_ready(partition, &header, self.primary_probation())
                        }
                }));
                if let Some(partition) = partition {
                    let coordinator = header.replica;
                    header.replica = partition.consensus().node_id();
                    header.kind = if capture {
                        header.commit = partition.consensus().commit_max();
                        PrimaryRebalanceKind::SourceReply
                    } else {
                        PrimaryRebalanceKind::PartitionReply
                    };
                    // A reply the bus refused expires the coordinator's move
                    // after `PROBE_TIMEOUT`.
                    let _: bool = self.send_rebalance(coordinator, header, &[]).await;
                }
            }
            LocalRebalance::Transfer { namespace, request } => {
                if self.rebalance_incarnation_current(namespace, request.created_revision)
                    && let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace)
                {
                    // A refused grant leaves the partition as it is, and the
                    // coordinator's move expires after `TRANSFER_TIMEOUT`.
                    let _: bool = partition.defer_primary_transfer(request);
                }
            }
        }
    }

    pub(crate) async fn apply_primary_transfer(
        &self,
        namespace: IggyNamespace,
        request: PreparedPrimaryTransfer,
    ) {
        if !self.rebalance_incarnation_current(namespace, request.created_revision) {
            return;
        }
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return;
        };
        if partition.created_revision() != request.created_revision
            || partition.fatal().is_some()
            || partition.requires_state_transfer()
            || partition.history_is_busy()
            || self.bus.monotonic_now() >= request.expires_at
        {
            return;
        }
        refresh_partition_dvc_suffix(partition);
        let consensus = partition.consensus();
        let actions = consensus.request_primary_transfer(request.expected_view, request.target);
        if actions.is_empty() {
            return;
        }
        tracing::info!(
            namespace_raw = namespace.inner(),
            created_revision = request.created_revision,
            previous_view = request.expected_view,
            view = consensus.view(),
            target = request.target,
            "rebalancing partition primary after target readiness confirmation"
        );
        partition
            .primary_tenure
            .note_handoff(request.configuration_epoch, request.expected_view);
        let (local, wire) = split_local_actions(actions);
        dispatch_partition_journal_actions(consensus, partition, &local).await;
        dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire).await;
    }

    /// One step of the pass that gives up the partitions this shard leads.
    ///
    /// Each partition goes to the in-sync member that takes it, see
    /// [`HeartbeatAnswers`], and took the fewest so far. A tie goes to the
    /// member that an election would pick. The pass visits a
    /// partition once: peers that leave at the same time hand partitions to
    /// this node, and a second pass would send them around.
    ///
    /// Each handoff is a view change through the partition I/O lane, so the
    /// limits on heartbeat votes pace the pass.
    pub(crate) fn tick_primary_handoff(&self) {
        let mut handoff = self.primary_handoff.borrow_mut();
        let PrimaryHandoff::Walking {
            shedding,
            remaining,
            handed_off,
            given,
            leaving,
            answers,
            answers_due_at,
        } = &mut *handoff
        else {
            return;
        };
        let partitions = self.plane.partitions();
        let now = self.bus.monotonic_now();
        // The node waits for its own handoffs only. A view change that a peer
        // started ends without it, and one that lost its quorum never ends.
        // A target that cannot lead after all holds its view change until the
        // status timeout. So the wait for each handoff has its own deadline.
        handed_off.retain(|(namespace, wait_until)| {
            now < *wait_until
                && partitions.peek_by_ns(namespace).is_some_and(|partition| {
                    let consensus = partition.consensus();
                    // A view change whose next primary went away cannot end
                    // before the status timeout.
                    partition.primary_transfer_pending()
                        || (consensus.status() == Status::ViewChange
                            && self
                                .bus
                                .replica_is_up(consensus.primary_node(consensus.view())))
                })
        });
        let waiting_for_answers = partitions.tick_clock().now() < *answers_due_at;
        let mut started = 0usize;
        for _ in 0..remaining.len().min(STATUS_ENTRIES_PER_FRAME) {
            if started == crate::PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX
                || self.partition_view_moves_inflight.get()
                    >= crate::PARTITION_VIEW_CHANGES_INFLIGHT_MAX
            {
                return;
            }
            let Some(namespace) = remaining.pop_back() else {
                break;
            };
            let Some(partition) = partitions.peek_by_ns(&namespace) else {
                continue;
            };
            let consensus = partition.consensus();
            let candidates = self.handoff_candidates(consensus, *leaving);
            let takers = answers.takers(namespace);
            if waiting_for_answers && candidates & !takers != 0 {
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
            let expires_at = now
                + if *shedding {
                    SHED_GRANT_TIMEOUT
                } else {
                    GRANT_TIMEOUT
                };
            let request = PreparedPrimaryTransfer {
                created_revision: partition.created_revision(),
                configuration_epoch: consensus.configuration_epoch(),
                expected_view: consensus.view(),
                target,
                expires_at,
            };
            if self.rebalance_incarnation_current(namespace, request.created_revision)
                && partitions
                    .get_mut_by_ns(&namespace)
                    .is_some_and(|source| source.defer_primary_transfer(request))
            {
                given[usize::from(target)] += 1;
                started += 1;
                self.partition_view_moves_inflight
                    .set(self.partition_view_moves_inflight.get() + 1);
                // The transfer starts before it expires, and its view change
                // gets one more grant to end.
                handed_off.push((namespace, expires_at + GRANT_TIMEOUT));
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

    fn rebalance_incarnation_current(&self, namespace: IggyNamespace, revision: u64) -> bool {
        self.shards_table.epoch_for(namespace) == Some(revision)
            && !self
                .plane
                .metadata()
                .mux_stm
                .streams()
                .lifecycle_blocks(namespace.stream_id(), Some(namespace.topic_id()))
            && self
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace)
                == Some(revision)
    }

    fn rebalance_partition_shard(&self, raw: u64) -> u16 {
        let namespace = IggyNamespace::from_raw(raw);
        self.shards_table
            .shard_for(namespace)
            .unwrap_or_else(|| self.partition_shards.shard_for(&namespace))
    }

    /// Returns false when the frame did not reach the inbox of `shard`.
    fn send_local_rebalance(&self, shard: u16, frame: LocalRebalance) -> bool {
        let Some(sender) = self.senders.get(usize::from(shard)) else {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PRIMARY_REBALANCE,
                crate::metrics::frame_drop_reason::UNROUTABLE,
            );
            return false;
        };
        // Every phase is bounded by a coordinator deadline; a full inbox
        // abandons this attempt without retaining another queue of work.
        if let Err(error) = sender.try_send(ShardFrame::lifecycle(
            LifecycleFrame::PrimaryRebalance(Box::new(frame)),
        )) {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PRIMARY_REBALANCE,
                crate::coordinator::classify_try_send_err(&error),
            );
            return false;
        }
        true
    }

    fn credit_backup_freshness(
        &self,
        consensus: &VsrConsensus<B>,
        header: &PrimaryRebalanceHeader,
        now: Instant,
    ) {
        if header.replica == consensus.node_id() {
            return;
        }
        let Some(previous_received) = self
            .primary_rebalance
            .borrow_mut()
            .accept_probe(header, now)
        else {
            return;
        };
        if header.quorum_age_ns == PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE {
            return;
        }
        let evidence_age = Duration::from_nanos(header.quorum_age_ns)
            .saturating_add(now.saturating_duration_since(previous_received));
        match self.applied_probe_commit(consensus, header.view, header.commit) {
            Some(true) => {
                self.primary_rebalance.borrow_mut().held_probe = None;
                let _: bool = self.credit_partition_admission(consensus, now, evidence_age);
            }
            Some(false) => {
                let freshness_window = self
                    .plane
                    .metadata()
                    .applied_frontier()
                    .partition_freshness_window();
                let held = &mut self.primary_rebalance.borrow_mut().held_probe;
                // The commit of an earlier probe is applied first. A backup
                // that applies later than the next probe arrives would never
                // reach the commit of the newest one. A probe of the same
                // commit takes the place when its evidence is younger. A held
                // probe past the freshness window can no longer credit when its
                // commit lands, so a fresh probe takes the place rather than
                // wait behind it.
                if held.is_none_or(|held| {
                    held.view != header.view
                        || freshness_window
                            .is_some_and(|window| held.evidence_age_at(now) >= window)
                        || (held.commit == header.commit
                            && evidence_age < held.evidence_age_at(now))
                }) {
                    *held = Some(HeldProbe {
                        view: header.view,
                        commit: header.commit,
                        evidence_age,
                        received: now,
                    });
                }
            }
            None => {}
        }
    }

    /// Whether this node applied the metadata that a probe of `view` at
    /// `commit` stands for. `None` when that probe can never give credit.
    fn applied_probe_commit(
        &self,
        consensus: &VsrConsensus<B>,
        view: u32,
        commit: u64,
    ) -> Option<bool> {
        let floor = consensus.probe_commit_floor(view)?;
        (commit >= floor).then(|| self.plane.metadata().applied_frontier().get() >= commit)
    }

    /// Gives the credit of the held probe once this node applied its commit.
    /// That equals a probe that arrived later: the evidence is the same, and
    /// its age counts on from the receipt. A probe of another view is dropped.
    fn credit_held_probe(&self, consensus: &VsrConsensus<B>) {
        let Some(probe) = self.primary_rebalance.borrow().held_probe else {
            return;
        };
        let now = self.bus.monotonic_now();
        let expired = self
            .plane
            .metadata()
            .applied_frontier()
            .partition_freshness_window()
            .is_some_and(|window| probe.evidence_age_at(now) >= window);
        let applied = (probe.view == consensus.view())
            .then(|| self.applied_probe_commit(consensus, probe.view, probe.commit))
            .flatten();
        // A probe whose evidence outran the window credits nothing once its
        // commit lands, so drop it rather than wait and block a fresher one.
        if applied == Some(false) && !expired {
            return;
        }
        self.primary_rebalance.borrow_mut().held_probe = None;
        if applied == Some(true) && !expired {
            let _: bool =
                self.credit_partition_admission(consensus, now, probe.evidence_age_at(now));
        }
    }

    fn credit_partition_admission(
        &self,
        consensus: &VsrConsensus<B>,
        now: Instant,
        evidence_age: Duration,
    ) -> bool {
        if self.plane.metadata().source_sealed_by_cut(consensus) {
            // The local log holds a cut out of this node's configuration. Two
            // isolated source voters in the same stale epoch would otherwise
            // keep crediting admission from each other, matching epochs and
            // all, and serve a principal the cut revoked past the window. The
            // epoch comparison alone misses them: neither has left the epoch.
            return false;
        }
        let opened = self
            .plane
            .metadata()
            .applied_frontier()
            .credit_partition_freshness(now, evidence_age);
        if opened {
            tracing::info!(
                replica = consensus.replica(),
                view = consensus.view(),
                ?evidence_age,
                "partition admission opened"
            );
        }
        opened
    }

    /// Returns false when the frame did not leave this node, or did not reach
    /// its own inbox. `statuses` rides only on a metadata probe or reply.
    async fn send_rebalance(
        &self,
        target: u8,
        mut header: PrimaryRebalanceHeader,
        statuses: &[PartitionStatusEntry],
    ) -> bool {
        if header.kind == PrimaryRebalanceKind::MetadataProbe {
            let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
                return false;
            };
            if header.view != consensus.view()
                || !consensus.is_primary()
                || !consensus_ready(consensus)
            {
                return false;
            }
            header.commit = self.plane.metadata().applied_frontier().get();
            let evidence = {
                let state = self.primary_rebalance.borrow();
                consensus
                    .members()
                    .member(target)
                    .and_then(|member| state.peers.get(usize::from(member)))
                    .filter(|peer| peer.replied)
                    .and_then(|_| {
                        state.quorum_evidence(
                            &consensus.members(),
                            consensus.replica(),
                            consensus.quorum_replication(),
                            self.bus.monotonic_now(),
                        )
                    })
            };
            header.quorum_age_ns =
                evidence.map_or(PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE, |sent| {
                    u64::try_from(
                        self.bus
                            .monotonic_now()
                            .saturating_duration_since(sent)
                            .as_nanos(),
                    )
                    .unwrap_or(PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE)
                });
        }
        if target == header.replica {
            return self.send_local_rebalance(0, LocalRebalance::Wire(header));
        }
        let body = encode_status_entries(statuses);
        let size = HEADER_SIZE + body.len();
        header.size = u32::try_from(size).unwrap_or(u32::MAX);
        header.checksum_body = if body.is_empty() {
            0
        } else {
            u128::from(iggy_common::calculate_checksum(&body))
        };
        header.seal();
        let mut message = Message::<PrimaryRebalanceHeader>::new(size)
            .transmute_header(|_, output: &mut PrimaryRebalanceHeader| *output = header);
        message.as_mut_slice()[HEADER_SIZE..size].copy_from_slice(&body);
        self.bus
            .send_to_replica(target, message.into_generic().into_frozen())
            .await
            .is_ok()
    }

    /// The next run of this node's own partition reports for a metadata reply.
    fn next_reported_statuses(&self) -> (Vec<PartitionStatusEntry>, OutboxUnsent) {
        self.partition_status_outbox
            .next_batch_at(STATUS_ENTRIES_PER_FRAME, self.bus.monotonic_now())
    }
}

/// How long a partition report goes without a newer copy before its primary
/// counts as no longer leading. A node sends the reports of what it leads one
/// frame per probe and leads at most the `reports` held here, so they fill at
/// most `passes` frames. [`STALE_REPORT_PASSES`] of those, a probe and a probe
/// timeout cover the cycle through them and a lost reply.
fn report_stale_after(reports: usize) -> Duration {
    let passes = u32::try_from(reports.div_ceil(STATUS_ENTRIES_PER_FRAME)).unwrap_or(u32::MAX);
    PROBE_INTERVAL
        .saturating_mul(passes.saturating_mul(STALE_REPORT_PASSES).saturating_add(1))
        .saturating_add(PROBE_TIMEOUT)
}

/// `eligible` as a mask of node ids, bit `n` for node `n`.
fn node_mask(eligible: &[bool]) -> u32 {
    eligible
        .iter()
        .enumerate()
        .filter(|(_, ready)| **ready)
        .filter_map(|(node, _)| u32::try_from(node).ok())
        .filter_map(|node| 1_u32.checked_shl(node))
        .fold(0, |mask, bit| mask | bit)
}

/// The node of `nodes` that took the fewest partitions of the pass. A tie goes
/// to the node that leads first after the current view of `consensus`, so a
/// lone group lands where an election would put it.
fn least_given<B: MessageBus>(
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

/// Ticks within which a member in normal status answers a heartbeat.
const fn heartbeat_answer_ticks(schedule: HeartbeatSchedule) -> u64 {
    schedule
        .idle_interval_ticks
        .saturating_add(schedule.busy_interval_ticks)
}

pub fn consensus_ready<B: MessageBus>(consensus: &VsrConsensus<B>) -> bool {
    consensus.is_normal()
        && !consensus.has_ceded_primaryship()
        && !consensus.has_observed_newer_view()
        && !consensus.is_transferring()
        && !consensus.view_log_unproven()
        && consensus.applied_view_start()
        && consensus.commit_min() >= consensus.recovery_barrier()
}

/// Whether this replica may take the primary of `partition` that `probe`
/// offers. A replica on `probation` lost a primary it meant to keep, so a
/// steady window counts only if traffic flowed through it: a partition that
/// stood idle proves nothing about how the node copes under load.
fn partition_ready<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    probe: &PrimaryRebalanceHeader,
    probation: bool,
) -> bool {
    let consensus = partition.consensus();
    partition_history_ready(partition, probe)
        && partition.repair().is_none()
        && consensus.commit_min() >= probe.commit
        && consensus.commit_min() == consensus.commit_max()
        && partition_kept_up(partition, probation)
        && !partition.history_is_busy()
}

/// Whether this replica of `partition` kept up with its commit point for
/// `STABLE_INTERVAL`, and on a node on primary `probation` also applied
/// commits throughout it.
fn partition_kept_up<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    probation: bool,
) -> bool {
    let now = partition.consensus().message_bus().monotonic_now();
    partition.catch_up.steady_for(now, STABLE_INTERVAL)
        && (!probation || partition.catch_up.under_traffic_for(now, STABLE_INTERVAL))
}

fn partition_history_ready<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    probe: &PrimaryRebalanceHeader,
) -> bool {
    partition.created_revision() == probe.created_revision
        && partition.consensus().configuration_epoch() == probe.configuration_epoch
        && partition.consensus().view() == probe.partition_view
        && partition_log_ready(partition)
}

/// Whether this replica of `partition` could lead its group with the log it
/// has: it is in normal status, and no transfer of its history runs or waits.
fn partition_log_ready<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
) -> bool {
    consensus_ready(partition.consensus())
        && partition.fatal().is_none()
        && !partition.requires_state_transfer()
        && partition.transfer().is_none()
        && partition.transfer_rearm.is_none()
        && !partition.consensus().has_untrusted_log()
        && !partition.read_history_is_changing()
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "HEADER_SIZE is fixed at 256 bytes"
)]
fn probe_header<B: MessageBus>(consensus: &VsrConsensus<B>, nonce: u128) -> PrimaryRebalanceHeader {
    PrimaryRebalanceHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: consensus.cluster(),
        size: HEADER_SIZE as u32,
        view: consensus.view(),
        release: 0,
        command: Command::PrimaryRebalance,
        replica: consensus.node_id(),
        reserved_frame: [0; 58],
        configuration_epoch: consensus.configuration_epoch(),
        nonce,
        namespace: 0,
        created_revision: 0,
        commit: 0,
        quorum_age_ns: PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE,
        partition_view: 0,
        kind: PrimaryRebalanceKind::MetadataProbe,
        ready: 0,
        target: 0,
        tiered_storage_ready: 0,
        reserved: [0; 72],
    }
}
