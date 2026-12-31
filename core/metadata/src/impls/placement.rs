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

use crate::impls::metadata::{MovesInflight, PartitionPlacementView, PartitionPrimaryTransfer};
use crate::stm::cluster::node_mask;
use crate::stm::shadow::ShadowTopicRequest;
use crate::stm::stream::{
    Partition, PartitionChangeKind, Streams, StreamsInner, find_partition, primary_of,
};
use ahash::AHashMap;
use consensus::{ReplicaSet, quorum_replication, quorum_view_change};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterResolvedRequest, ReportClusterTransitionRequest, WireClusterAction,
    WireImportCatalog, WireImportStep,
};
use iggy_binary_protocol::requests::partitions::CreatePartitionsWithAssignmentsRequest;
use iggy_binary_protocol::requests::topics::CreateTopicWithAssignmentsRequest;
use iggy_binary_protocol::{Operation, PrepareHeader, WireDecode};
use iggy_common::IggyError;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::time::Instant;

/// Summaries are only a cache. The live canonical pipeline decides which
/// reservations count, so commit, rejection and log replacement need no undo.
#[derive(Default)]
pub(super) struct PlacementState {
    observations: AHashMap<IggyNamespace, ObservedView>,
    /// Per replica, observed primaries minus created ones, for one replica count.
    moved: Option<(u8, Vec<i64>)>,
    /// Every observation by class, for one replica count. Kept like `moved`.
    classes: Option<(u8, Classes)>,
    /// The `revision` whose removals `observations` reflects.
    synced_revision: Option<u64>,
    /// Changes with every observation, so a scan can tell its input moved.
    observed_generation: u64,
    last_scan: Option<(ScanInputs, Option<PartitionPrimaryTransfer>)>,
    /// The hidden topics and the primaries per node without them. Counting
    /// walks every partition of every hidden topic, and a round of picks
    /// shares one count.
    visible: Option<VisibleCounts>,
    reservations: AHashMap<(u64, u128), PlacementCounts>,
    eligible: Option<(u32, Vec<bool>)>,
    /// When the oldest answer that makes a peer ready in `eligible` grows too
    /// old to count, so `eligible` may no longer hold. `None` while no peer
    /// is ready on an answer.
    eligible_until: Option<Instant>,
    /// Voters known to be staying even though they decline new primaries.
    followers: u32,
    /// A remote refusal can also mean shutdown or incomplete recovery.
    unconfirmed: u32,
    /// A readiness coordinator has reported. A metadata plane without one has
    /// no evidence to wait for and counts every node as ready.
    readiness_reported: bool,
    /// Per node, the failure domain it sits in, `None` for a node that named
    /// none and so shares a domain with no other.
    racks: Vec<Option<u32>>,
    /// The name of each failure domain, by domain id.
    rack_names: Vec<String>,
}

/// Per node: partitions it is primary of, and partitions it stores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PlacementCounts {
    pub(super) primaries: Vec<u64>,
    pub(super) replicas: Vec<u64>,
    /// Bit `n` for each node an evacuation empties or a maintenance window
    /// rests, which takes no new partition.
    pub(super) draining: u32,
    /// Voters still in the roster, with the retired slots of a sparse voter
    /// set left out. An all-nodes topic's write quorum spans these, not the
    /// full slot range a replacement leaves behind.
    pub(super) active_voters: u8,
}

impl PlacementCounts {
    fn new(nodes: u8) -> Self {
        Self {
            primaries: vec![0; usize::from(nodes)],
            replicas: vec![0; usize::from(nodes)],
            draining: 0,
            active_voters: nodes,
        }
    }

    fn nodes(&self) -> u8 {
        u8::try_from(self.primaries.len()).unwrap_or(u8::MAX)
    }

    /// Count one partition whose `created_view` names its primary among
    /// `members`, or among every node when it has no member list.
    fn record(&mut self, members: Option<ReplicaSet>, created_view: u32) {
        let nodes = self.nodes();
        if let Some(primary) = primary_of(members, created_view, nodes)
            && let Some(count) = self.primaries.get_mut(usize::from(primary))
        {
            *count += 1;
        }
        match members {
            Some(members) => {
                for node in members.nodes() {
                    if let Some(count) = self.replicas.get_mut(usize::from(*node)) {
                        *count += 1;
                    }
                }
            }
            None => {
                for count in &mut self.replicas {
                    *count += 1;
                }
            }
        }
    }

    fn add(&mut self, other: &Self) {
        for (count, added) in self.primaries.iter_mut().zip(&other.primaries) {
            *count += added;
        }
        for (count, added) in self.replicas.iter_mut().zip(&other.replicas) {
            *count += added;
        }
    }
}

/// Observed partitions by class: the primary at the observed view, and the
/// members. Whether a partition may move, and to which node, depends only on
/// its class.
type Classes = BTreeMap<(u8, ReplicaSet), BTreeSet<IggyNamespace>>;

#[derive(Clone, Copy, PartialEq, Eq)]
struct ObservedView {
    report: PartitionPlacementView,
    view_floor: u32,
    members: Option<ReplicaSet>,
}

/// Everything a rebalance scan reads. `revision` moves with the partition set
/// and with every lifecycle intent, which hides partitions from the scan.
/// `cluster_revision` moves when a replica move starts or ends, which the
/// partition tree marks with a transition the scan skips but `revision` leaves
/// untouched.
#[derive(PartialEq, Eq)]
struct ScanInputs {
    revision: u64,
    cluster_revision: u64,
    observed_generation: u64,
    replicas: u8,
    eligible: Vec<bool>,
    after: Option<IggyNamespace>,
    draining: u32,
    receivable: Option<Vec<bool>>,
}

/// The two node lists a rebalance pick reads. `ready` counts toward the quorum
/// a move needs and names the nodes that may give a primary away. `receivable`,
/// when set, narrows which of them may take one; `None` lets every ready node.
#[derive(Clone, Copy)]
struct MoveEligibility<'a> {
    ready: &'a [bool],
    receivable: Option<&'a [bool]>,
}

impl MoveEligibility<'_> {
    /// Whether `node` is a ready voter: it counts toward the quorum and may give
    /// a primary away.
    fn is_ready(self, node: u8) -> bool {
        self.ready.get(usize::from(node)) == Some(&true)
    }

    /// Whether `node` may take a primary this round. A ready node out of its
    /// move allowance still counts and still gives primaries away; it only may
    /// not receive one.
    fn may_receive(self, node: u8) -> bool {
        self.receivable.map_or_else(
            || self.is_ready(node),
            |receivable| receivable.get(usize::from(node)) == Some(&true),
        )
    }
}

struct VisibleCounts {
    inputs: VisibleInputs,
    hidden: BTreeSet<(usize, usize)>,
    primaries: Vec<u64>,
}

/// Everything the hidden topics and the visible counts read. The tree changes
/// its partitions, and which topics its lifecycle intents hide, only with
/// `revision`. A partition changes its members and view floor only with a
/// move that bumps it too.
#[derive(PartialEq, Eq)]
struct VisibleInputs {
    revision: u64,
    observed_generation: u64,
    replicas: u8,
}

impl PlacementState {
    pub(super) fn set_racks(&mut self, racks: Vec<Option<u32>>, rack_names: Vec<String>) {
        self.racks = racks;
        self.rack_names = rack_names;
    }

    /// The failure domain of every node by node id: the static racks, then
    /// the racks `admitted` names, a new name taking a new domain.
    pub(super) fn racks_with<'a>(
        &self,
        admitted: impl Iterator<Item = (u8, Option<&'a str>)>,
    ) -> Vec<Option<u32>> {
        let mut racks = self.racks.clone();
        let mut names = self.rack_names.clone();
        for (node, name) in admitted {
            let index = usize::from(node);
            if racks.len() <= index {
                racks.resize(index + 1, None);
            }
            racks[index] = name.and_then(|name| {
                let domain = names
                    .iter()
                    .position(|known| known == name)
                    .unwrap_or_else(|| {
                        names.push(name.to_owned());
                        names.len() - 1
                    });
                u32::try_from(domain).ok()
            });
        }
        racks
    }

    pub(super) fn placement_racks(&self, inner: &StreamsInner) -> Vec<Option<u32>> {
        self.racks_with(
            inner
                .cluster
                .bound_nodes()
                .map(|admission| (admission.slot.get(), admission.rack.as_deref())),
        )
    }

    pub(super) fn observe_replicas(
        &mut self,
        view: u32,
        eligible: &[bool],
        followers: u32,
        unconfirmed: u32,
        eligible_until: Option<Instant>,
    ) {
        self.readiness_reported = true;
        let eligible = (!eligible.is_empty()).then(|| (view, eligible.to_vec()));
        // The coordinator reports again for each newer answer. When that
        // moves only `eligible_until`, which no scan reads, the last scan holds.
        if (&eligible, followers, unconfirmed) != (&self.eligible, self.followers, self.unconfirmed)
        {
            self.last_scan = None;
        }
        self.eligible = eligible;
        self.eligible_until = eligible_until;
        self.followers = followers;
        self.unconfirmed = unconfirmed;
    }

    pub(super) fn observe(&mut self, streams: &Streams, reports: &[PartitionPlacementView]) {
        let () = streams.read(|inner| {
            for report in reports {
                let namespace = report.namespace;
                let Some(partition) = inner.committed_partition(namespace) else {
                    continue;
                };
                if partition.created_revision != report.created_revision
                    || partition.configuration_epoch != report.configuration_epoch
                {
                    continue;
                }
                if report.view < partition.view_floor() {
                    continue;
                }
                let mut observed = ObservedView {
                    report: *report,
                    view_floor: partition.view_floor(),
                    members: partition.members,
                };
                if let Some(previous) = self.observations.get(&namespace).copied() {
                    if (
                        previous.report.created_revision,
                        previous.report.configuration_epoch,
                    ) == (report.created_revision, report.configuration_epoch)
                    {
                        observed.report.view = previous.report.view.max(report.view);
                    }
                    if observed == previous {
                        continue;
                    }
                    self.track(namespace, previous, -1);
                }
                if observed.report.view > partition.view_floor() {
                    inner.stats_registry.directory().require_view(
                        namespace.inner(),
                        report.created_revision,
                        report.configuration_epoch,
                        observed.report.view,
                    );
                }
                self.track(namespace, observed, 1);
                let _: Option<ObservedView> = self.observations.insert(namespace, observed);
                self.observed_generation += 1;
            }
        });
    }

    pub(super) fn committed_counts(&mut self, streams: &Streams, nodes: u8) -> PlacementCounts {
        streams.read(|inner| self.counts_for_placement(inner, nodes))
    }

    pub(super) fn counts_for_placement(
        &mut self,
        inner: &StreamsInner,
        nodes: u8,
    ) -> PlacementCounts {
        self.retire_removed(inner);
        let mut counts = self.counts(inner, node_slots(inner, nodes));
        counts.draining = inner.cluster.draining_nodes();
        if let Some(configuration) = inner.cluster.metadata_configuration() {
            let slots = counts.nodes();
            let voters = node_mask(&configuration.members);
            counts.draining |= node_mask(ReplicaSet::all(slots).nodes()) & !voters;
            counts.active_voters = u8::try_from(voters.count_ones()).unwrap_or(slots);
        }
        counts
    }

    /// `eligible` names the nodes that are ready: it counts toward the quorum a
    /// move needs and tells which nodes may give a primary away. `receivable`,
    /// when set, narrows which of them may take one, for a node that is ready
    /// yet out of its move allowance; `None` lets every ready node receive.
    pub(super) fn primary_rebalance_candidate(
        &mut self,
        streams: &Streams,
        replicas: u8,
        eligible: &[bool],
        after: Option<IggyNamespace>,
        inflight: &MovesInflight,
        receivable: Option<&[bool]>,
    ) -> Option<PartitionPrimaryTransfer> {
        let required = (usize::from(replicas) / 2 + 1).max(2);
        let ready = eligible.iter().filter(|&&available| available).count();
        if ready + usize::from(self.followers | self.unconfirmed != 0) < required {
            return None;
        }
        streams.read(|inner| {
            let nodes = node_slots(inner, replicas);
            if eligible.len() != usize::from(nodes) {
                return None;
            }
            self.retire_removed(inner);
            // A zero budget moves no primary. Returning before the memo keeps a
            // poisoned `None` out of it and a cached transfer from outliving it.
            if inflight.per_member_max == 0 {
                return None;
            }
            // The memo holds the pick with no move in flight. A round of
            // picks changes `inflight` with each one, so none of them repeats.
            let eligibility = MoveEligibility {
                ready: eligible,
                receivable,
            };
            if !inflight.moves.is_empty() {
                return self.pick(
                    inner,
                    nodes,
                    eligibility,
                    ready >= required,
                    after,
                    inflight,
                );
            }
            let inputs = ScanInputs {
                revision: inner.revision,
                cluster_revision: inner.cluster.revision,
                observed_generation: self.observed_generation,
                replicas,
                eligible: eligible.to_vec(),
                after,
                draining: inner.cluster.draining_nodes(),
                receivable: receivable.map(<[bool]>::to_vec),
            };
            if let Some((scanned, plan)) = &self.last_scan
                && *scanned == inputs
            {
                return *plan;
            }
            let plan = self.pick(
                inner,
                nodes,
                eligibility,
                ready >= required,
                after,
                inflight,
            );
            self.last_scan = Some((inputs, plan));
            plan
        })
    }

    pub(super) fn partition_placement_view(
        &self,
        streams: &Streams,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> Option<PartitionPlacementView> {
        streams.read(|inner| {
            if inner.lifecycle_blocks(namespace.stream_id(), Some(namespace.topic_id())) {
                return None;
            }
            let topic = inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?;
            let partition = find_partition(&topic.partitions, namespace.partition_id())?;
            if partition.created_revision != created_revision {
                return None;
            }
            self.matching_view(namespace, partition)
        })
    }

    /// Members and created view for one new partition, counted into `counts`.
    ///
    /// The primary is the ready node leading the fewest partitions. The other
    /// members are the nodes storing the fewest, ready nodes first, so a node
    /// that is down is chosen only when too few are up. `None` keeps the
    /// layout from before replication factors: no member list, every node
    /// stores it.
    ///
    /// # Errors
    /// `InvalidReplicationFactor` for a factor of zero or above the node count,
    /// `TransientNotAccepted` when no node is ready to lead or, once a
    /// coordinator reports, while it has no readiness for this view that
    /// still holds.
    #[cfg(test)]
    pub(super) fn select(
        &self,
        counts: &mut PlacementCounts,
        view: u32,
        replication_factor: Option<u8>,
    ) -> Result<(Vec<u8>, u32), IggyError> {
        self.select_with_racks(
            counts,
            view,
            replication_factor,
            &self.racks,
            Instant::now(),
        )
    }

    pub(super) fn select_with_racks(
        &self,
        counts: &mut PlacementCounts,
        view: u32,
        replication_factor: Option<u8>,
        racks: &[Option<u32>],
        now: Instant,
    ) -> Result<(Vec<u8>, u32), IggyError> {
        let nodes = counts.nodes();
        if replication_factor.is_some_and(|factor| factor == 0 || factor > nodes) {
            return Err(IggyError::InvalidReplicationFactor);
        }
        let eligible = self.eligible.as_ref().filter(|(observed_view, eligible)| {
            *observed_view == view
                && eligible.len() == usize::from(nodes)
                && self.eligible_until.is_none_or(|until| now <= until)
        });
        // The assignment never moves, so guessing would leave a failed node
        // holding the partition until it returns.
        if self.readiness_reported && eligible.is_none() {
            return Err(IggyError::TransientNotAccepted);
        }
        let ready = |node: u8| eligible.is_none_or(|(_, eligible)| eligible[usize::from(node)]);
        let load = |node: u8| {
            (
                counts.primaries[usize::from(node)],
                counts.replicas[usize::from(node)],
            )
        };
        let drained = |node: u8| counts.draining & node_mask(&[node]) != 0;
        let primary = (0..nodes)
            .filter(|node| ready(*node) && !drained(*node))
            .min_by_key(|node| (load(*node), *node))
            .ok_or(IggyError::TransientNotAccepted)?;
        let Some(factor) = replication_factor else {
            // An all-nodes topic stores on every node, so its write quorum spans
            // all of them. The follower loop below never runs for it, so count
            // the nodes that can acknowledge a write here instead.
            let acknowledging = (0..nodes)
                .filter(|&node| {
                    !drained(node) && (ready(node) || self.followers & node_mask(&[node]) != 0)
                })
                .count();
            if acknowledging < quorum_replication(counts.active_voters) {
                return Err(IggyError::TransientNotAccepted);
            }
            counts.record(None, u32::from(primary));
            return Ok((Vec::new(), u32::from(primary)));
        };
        // Prefer a healthy follower over a peer that may be leaving, then
        // spread copies across racks within each readiness class.
        let rack = |node: u8| racks.get(usize::from(node)).copied().flatten();
        let mut members = vec![primary];
        let mut used_racks: Vec<u32> = rack(primary).into_iter().collect();
        let mut candidates: Vec<u8> = (0..nodes)
            .filter(|node| *node != primary && !drained(*node))
            .collect();
        for _ in 1..factor {
            let (index, &follower) = candidates
                .iter()
                .enumerate()
                .min_by_key(|&(_, &node)| {
                    let (primaries, replicas) = load(node);
                    let shares_rack = rack(node).is_some_and(|rack| used_racks.contains(&rack));
                    let can_lead = ready(node);
                    let bit = node_mask(&[node]);
                    let unconfirmed = !can_lead && self.followers & bit == 0;
                    let offline = unconfirmed && self.unconfirmed & bit == 0;
                    (
                        offline,
                        unconfirmed,
                        shares_rack,
                        !can_lead,
                        replicas,
                        primaries,
                        node,
                    )
                })
                .ok_or(IggyError::TransientNotAccepted)?;
            // A remote refusal can mean either a full receiver or a node
            // leaving. A rack preference cannot decide the write quorum.
            if members.len() < quorum_replication(factor)
                && !ready(follower)
                && self.followers & node_mask(&[follower]) == 0
            {
                return Err(IggyError::TransientNotAccepted);
            }
            let _: u8 = candidates.swap_remove(index);
            used_racks.extend(rack(follower));
            members.push(follower);
        }
        members.sort_unstable();
        let created_view = members
            .iter()
            .position(|node| *node == primary)
            .and_then(|index| u32::try_from(index).ok())
            .ok_or(IggyError::InvalidReplicationFactor)?;
        let set = ReplicaSet::new(&members).map_err(|_| IggyError::InvalidReplicationFactor)?;
        counts.record(Some(set), created_view);
        Ok((members, created_view))
    }

    pub(super) fn prune(&mut self, retained: impl Fn(u64, u128) -> bool) {
        self.reservations
            .retain(|&(op, checksum), _| retained(op, checksum));
    }

    pub(super) fn contains(&self, header: &PrepareHeader) -> bool {
        self.reservations
            .contains_key(&(header.op, header.checksum))
    }

    /// Partitions the create behind `header` adds when it commits.
    pub(super) fn reserved_partitions(&self, header: &PrepareHeader) -> Result<u64, IggyError> {
        self.reservations
            .get(&(header.op, header.checksum))
            .map(|reserved| reserved.primaries.iter().sum())
            .ok_or(IggyError::TransientNotAccepted)
    }

    pub(super) fn add_reservation(
        &self,
        header: &PrepareHeader,
        counts: &mut PlacementCounts,
    ) -> Result<(), IggyError> {
        let reserved = self
            .reservations
            .get(&(header.op, header.checksum))
            .ok_or(IggyError::TransientNotAccepted)?;
        counts.add(reserved);
        Ok(())
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the `Operation`s named here add partitions or take an empty \
                  reservation, and every other operation or report reserves nothing"
    )]
    pub(super) fn remember(
        &mut self,
        prepare: &Message<PrepareHeader>,
        replicas: u8,
    ) -> Result<Option<u64>, IggyError> {
        let partitions = match prepare.header().operation {
            Operation::ManageClusterResolved => {
                let request = ManageClusterResolvedRequest::decode_from(prepare.body())
                    .map_err(|_| IggyError::InvalidCommand)?;
                let WireClusterAction::ImportCatalog(WireImportCatalog {
                    step: WireImportStep::Topic(topic),
                    ..
                }) = request.request.action
                else {
                    return Ok(None);
                };
                topic.partitions
            }
            Operation::CreateTopicWithAssignments => {
                CreateTopicWithAssignmentsRequest::decode_from(prepare.body())
                    .map_err(|_| IggyError::InvalidCommand)?
                    .partitions
            }
            Operation::CreatePartitionsWithAssignments => {
                CreatePartitionsWithAssignmentsRequest::decode_from(prepare.body())
                    .map_err(|_| IggyError::InvalidCommand)?
                    .partitions
            }
            // Only an adoption, a restore or a growth adds partitions. Every
            // other shadow op takes an empty reservation, since the pipeline
            // lists each of them.
            Operation::ShadowTopic => {
                match ShadowTopicRequest::decode_from(prepare.body())
                    .map_err(|_| IggyError::InvalidCommand)?
                    .into_operation()
                {
                    ShadowTopicRequest::AdoptTopic { create, .. }
                    | ShadowTopicRequest::RestoreTopic { create, .. } => create.partitions,
                    ShadowTopicRequest::AddPartitions { create, .. }
                    | ShadowTopicRequest::RestorePartitions { create, .. } => create.partitions,
                    ShadowTopicRequest::CreateStream { .. }
                    | ShadowTopicRequest::RenameStream { .. }
                    | ShadowTopicRequest::RemoveStream { .. }
                    | ShadowTopicRequest::DetachTopic { .. }
                    | ShadowTopicRequest::RemoveTopic { .. }
                    | ShadowTopicRequest::RestoreStream { .. }
                    | ShadowTopicRequest::SetReadCache { .. }
                    | ShadowTopicRequest::FollowSuccessor { .. }
                    | ShadowTopicRequest::SetGeoMode { .. }
                    | ShadowTopicRequest::StartTiering { .. }
                    | ShadowTopicRequest::ProveTopics { .. }
                    | ShadowTopicRequest::FinishRecovery { .. }
                    | ShadowTopicRequest::LegacyUnchecked(_) => Vec::new(),
                }
            }
            // A retention start changes no member of the cluster and adds no
            // partition, so it takes an empty reservation and a create is
            // placed while it waits. Every other report reserves nothing, so
            // creates wait for it to commit. The deletion floor still waits
            // for every report, since it reads the pipeline itself.
            Operation::ReportClusterTransition => {
                match ReportClusterTransitionRequest::decode_from(prepare.body()) {
                    Ok(ReportClusterTransitionRequest::RetentionStart { .. }) => Vec::new(),
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        let slots = partitions
            .iter()
            .flat_map(|partition| &partition.members)
            .max()
            .map_or(replicas, |node| replicas.max(node.saturating_add(1)));
        let mut counts = PlacementCounts::new(slots);
        let mut highest_group_id = 0;
        for CreatedPartitionAssignment {
            consensus_group_id,
            initial_view,
            members,
            ..
        } in partitions
        {
            let members = (!members.is_empty())
                .then(|| ReplicaSet::new(&members))
                .transpose()
                .map_err(|_| IggyError::InvalidCommand)?;
            counts.record(members, initial_view);
            highest_group_id = highest_group_id.max(consensus_group_id);
        }
        let _: Option<PlacementCounts> = self
            .reservations
            .insert((prepare.header().op, prepare.header().checksum), counts);
        Ok(Some(highest_group_id))
    }

    /// One primary move to a ready member of the same partition leading at
    /// least two fewer partitions, the widest such gap first. A partition
    /// qualifies only while enough of its members are ready to elect. Equal
    /// gaps go to the lowest source node, then rotate with `after`.
    ///
    /// Those rules read only the class of a partition, so each class is judged
    /// once, and only the classes of the best gap and source are walked. A
    /// topic with a pending lifecycle intent takes no part in the rebalance,
    /// nor does a partition whose replicas move.
    ///
    /// A move in `inflight` counts as done: its source leads one partition
    /// fewer and its target one more, and its partition does not move again.
    /// So the picks of one round are the picks that follow each other when
    /// each move ends before the next pick. The classes that share a member at
    /// its limit of those moves wait for a later round.
    fn pick(
        &mut self,
        inner: &StreamsInner,
        nodes: u8,
        eligibility: MoveEligibility<'_>,
        ready_quorum: bool,
        after: Option<IggyNamespace>,
        inflight: &MovesInflight,
    ) -> Option<PartitionPrimaryTransfer> {
        self.count_visible(inner, nodes);
        let VisibleCounts {
            hidden, primaries, ..
        } = self.visible.as_ref()?;
        let mut counts = primaries.clone();
        let member_moves = self.count_inflight(hidden, nodes, inflight, &mut counts);
        if self
            .classes
            .as_ref()
            .is_none_or(|(built_for, _)| *built_for != nodes)
        {
            self.classes = Some((nodes, self.observed_classes(nodes)));
        }
        let (_, classes) = self.classes.as_ref()?;
        let ready = |node: u8| eligibility.is_ready(node);
        let may_receive = |node: u8| eligibility.may_receive(node);
        let count = |node: u8| counts.get(usize::from(node)).copied().unwrap_or(u64::MAX);
        let draining = inner.cluster.draining_nodes();
        let drains = |node: u8| draining & node_mask(&[node]) != 0;
        let at_limit = |node: u8| {
            member_moves
                .get(usize::from(node))
                .is_some_and(|&moves| moves >= inflight.per_member_max)
        };
        let mut moves: Vec<_> = classes
            .iter()
            .filter_map(|(&(source, members), namespaces)| {
                // Only the source probe can confirm the missing vote.
                if (!ready_quorum && ready(source))
                    || !self.can_hand_off(source, &members, eligibility.ready)
                    || members.nodes().iter().any(|&node| at_limit(node))
                {
                    return None;
                }
                let target = members
                    .nodes()
                    .iter()
                    .copied()
                    .filter(|node| *node != source && may_receive(*node) && !drains(*node))
                    .min_by_key(|node| (count(*node), *node))?;
                let gap = count(source).saturating_sub(count(target));
                // A draining node hands off every primary, whatever the gap.
                let drain = drains(source);
                (drain || gap > 1).then_some((
                    (Reverse(drain), Reverse(gap), source),
                    target,
                    namespaces,
                ))
            })
            .collect();
        moves.sort_unstable_by_key(|(rank, ..)| *rank);
        let movable = |namespace: IggyNamespace, target: u8| {
            if hidden.contains(&(namespace.stream_id(), namespace.topic_id()))
                || inflight.moves.contains_key(&namespace)
            {
                return None;
            }
            // A move drains and cuts the group of its source until it ends.
            let committed = inner
                .committed_partition(namespace)
                .filter(|partition| partition.transition.is_none())?;
            let report = self.matching_view(namespace, committed)?;
            Some(PartitionPrimaryTransfer {
                namespace,
                created_revision: report.created_revision,
                configuration_epoch: report.configuration_epoch,
                view: report.view,
                target,
            })
        };
        let after_cursor = (
            after.map_or(Bound::Unbounded, Bound::Excluded),
            Bound::Unbounded,
        );
        moves
            .chunk_by(|(rank, ..), (next, ..)| rank == next)
            .find_map(|tied| {
                let lowest = |range: (Bound<IggyNamespace>, Bound<IggyNamespace>)| {
                    tied.iter()
                        .filter_map(|(_, target, namespaces)| {
                            namespaces
                                .range(range)
                                .find_map(|&namespace| movable(namespace, *target))
                        })
                        .min_by_key(|transfer| transfer.namespace)
                };
                lowest(after_cursor).or_else(|| lowest((Bound::Unbounded, Bound::Unbounded)))
            })
    }

    /// Counts each move of `inflight` as done in `primaries`, the partitions
    /// that each node leads. Returns how many of the moves each node takes
    /// part in.
    fn count_inflight(
        &self,
        hidden: &BTreeSet<(usize, usize)>,
        nodes: u8,
        inflight: &MovesInflight,
        primaries: &mut [u64],
    ) -> Vec<usize> {
        let mut member_moves = vec![0_usize; usize::from(nodes)];
        for moving in inflight.moves.values() {
            let namespace = moving.namespace;
            if hidden.contains(&(namespace.stream_id(), namespace.topic_id())) {
                continue;
            }
            // A plan whose view ended moved already, or never will.
            let Some((source, members)) = self
                .observations
                .get(&namespace)
                .filter(|observed| {
                    observed.report.created_revision == moving.created_revision
                        && observed.report.view == moving.view
                })
                .and_then(|observed| observed.class(nodes))
            else {
                continue;
            };
            if let Some(count) = primaries.get_mut(usize::from(source)) {
                *count = count.saturating_sub(1);
            }
            if let Some(count) = primaries.get_mut(usize::from(moving.target)) {
                *count += 1;
            }
            for &node in members.nodes() {
                if let Some(moves) = member_moves.get_mut(usize::from(node)) {
                    *moves += 1;
                }
            }
        }
        member_moves
    }

    /// Only the source gets a separate probe proving it can hand off this
    /// partition before the coordinator issues a grant.
    fn can_hand_off(&self, source: u8, members: &ReplicaSet, eligible: &[bool]) -> bool {
        let ready = |node: u8| eligible.get(usize::from(node)) == Some(&true);
        let reachable = (self.followers | self.unconfirmed) & node_mask(&[source]) != 0;
        if !ready(source) && !reachable {
            return false;
        }
        let voters = members
            .nodes()
            .iter()
            .filter(|&&node| node == source || ready(node))
            .count();
        voters >= quorum_view_change(members.len())
    }

    /// Finds the hidden topics and counts the visible primaries again, unless
    /// their inputs did not change since the last count.
    fn count_visible(&mut self, inner: &StreamsInner, nodes: u8) {
        let inputs = VisibleInputs {
            revision: inner.revision,
            observed_generation: self.observed_generation,
            replicas: nodes,
        };
        if self
            .visible
            .as_ref()
            .is_some_and(|visible| visible.inputs == inputs)
        {
            return;
        }
        let hidden = hidden_topics(inner);
        let primaries = self.visible_counts(inner, nodes, &hidden);
        self.visible = Some(VisibleCounts {
            inputs,
            hidden,
            primaries,
        });
    }

    /// Per node, the partitions it leads at their observed views, without the
    /// topics in `hidden`.
    fn visible_counts(
        &mut self,
        inner: &StreamsInner,
        nodes: u8,
        hidden: &BTreeSet<(usize, usize)>,
    ) -> Vec<u64> {
        let mut counts = self.counts(inner, nodes).primaries;
        for &(stream_id, topic_id) in hidden {
            let Some(topic) = inner
                .items
                .get(stream_id)
                .and_then(|stream| stream.topics.get(topic_id))
            else {
                continue;
            };
            for partition in &topic.partitions {
                let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                let view = self
                    .matching_view(namespace, partition)
                    .map_or_else(|| partition.view_floor(), |report| report.view);
                if let Some(count) = partition
                    .primary_node(view, nodes)
                    .and_then(|primary| counts.get_mut(usize::from(primary)))
                {
                    *count = count.saturating_sub(1);
                }
            }
        }
        counts
    }

    /// Per node, the partitions it leads at their observed views and the
    /// partitions it stores. Expects the removals of `inner` retired.
    fn counts(&mut self, inner: &StreamsInner, nodes: u8) -> PlacementCounts {
        let index = &inner.placement_index;
        let mut counts = PlacementCounts::new(nodes);
        let without_members: u64 = index.created_views.values().sum();
        for (&view, &partitions) in &index.created_views {
            counts.primaries[(view % u32::from(nodes)) as usize] += partitions;
        }
        for (&node, &partitions) in &index.created_primaries {
            if let Some(count) = counts.primaries.get_mut(usize::from(node)) {
                *count += partitions;
            }
        }
        for (node, count) in (0..nodes).zip(counts.replicas.iter_mut()) {
            *count = without_members + index.stored_replicas.get(&node).copied().unwrap_or(0);
        }
        for (count, &moved) in counts.primaries.iter_mut().zip(self.moved(nodes)) {
            *count = count.saturating_add_signed(moved);
        }
        counts
    }

    fn matching_view(
        &self,
        namespace: IggyNamespace,
        partition: &Partition,
    ) -> Option<PartitionPlacementView> {
        self.observations
            .get(&namespace)
            .map(|observation| observation.report)
            .filter(|report| {
                report.created_revision == partition.created_revision
                    && report.configuration_epoch == partition.configuration_epoch
            })
            .filter(|report| report.view >= partition.view_floor())
    }

    /// Drops what was observed of partitions that commits removed or moved
    /// since the last call. When the tree no longer records all of those
    /// changes, every observation is checked against the tree instead.
    fn retire_removed(&mut self, inner: &StreamsInner) {
        if self.synced_revision == Some(inner.revision) {
            return;
        }
        let changes = self
            .synced_revision
            .and_then(|synced| inner.partition_changes_since(synced));
        if let Some(changes) = changes {
            let removals = changes.filter(|change| {
                matches!(
                    change.kind,
                    PartitionChangeKind::Removed | PartitionChangeKind::Reconfigured
                )
            });
            for removed in removals {
                if self
                    .observations
                    .get(&removed.namespace)
                    .is_some_and(|observed| {
                        observed.report.created_revision == removed.created_revision
                    })
                    && let Some(observed) = self.observations.remove(&removed.namespace)
                {
                    self.track(removed.namespace, observed, -1);
                    self.observed_generation += 1;
                }
            }
        } else {
            self.observations.retain(|&namespace, observed| {
                inner
                    .committed_partition(namespace)
                    .is_some_and(|partition| {
                        partition.created_revision == observed.report.created_revision
                            && partition.members == observed.members
                            && partition.view_floor() == observed.view_floor
                    })
            });
            self.moved = None;
            self.classes = None;
            self.observed_generation += 1;
        }
        self.synced_revision = Some(inner.revision);
    }

    fn moved(&mut self, replicas: u8) -> &[i64] {
        if self
            .moved
            .as_ref()
            .is_none_or(|(built_for, _)| *built_for != replicas)
        {
            let mut moved = vec![0; usize::from(replicas)];
            for observed in self.observations.values() {
                observed.shift(replicas, &mut moved, 1);
            }
            self.moved = Some((replicas, moved));
        }
        self.moved.as_ref().map_or(&[], |(_, moved)| moved)
    }

    /// Every observation by its class in a cluster of `replicas` nodes.
    fn observed_classes(&self, replicas: u8) -> Classes {
        let mut classes: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (&namespace, observed) in &self.observations {
            if let Some(class) = observed.class(replicas) {
                classes.entry(class).or_default().push(namespace);
            }
        }
        // A set collected from a vector sorts it once and builds in bulk, far
        // cheaper than one insert per observation after a takeover.
        classes
            .into_iter()
            .map(|(class, namespaces)| (class, namespaces.into_iter().collect()))
            .collect()
    }

    fn track(&mut self, namespace: IggyNamespace, observed: ObservedView, by: i64) {
        if let Some((replicas, moved)) = self.moved.as_mut() {
            observed.shift(*replicas, moved, by);
        }
        if let Some((replicas, classes)) = self.classes.as_mut()
            && let Some(class) = observed.class(*replicas)
        {
            if by > 0 {
                let _: bool = classes.entry(class).or_default().insert(namespace);
            } else if let Some(namespaces) = classes.get_mut(&class) {
                let _: bool = namespaces.remove(&namespace);
                if namespaces.is_empty() {
                    let _: Option<BTreeSet<IggyNamespace>> = classes.remove(&class);
                }
            }
        }
    }
}

impl ObservedView {
    /// Its primary at the observed view and its members, in a cluster of
    /// `nodes` nodes.
    fn class(self, nodes: u8) -> Option<(u8, ReplicaSet)> {
        let source = primary_of(self.members, self.report.view, nodes)?;
        Some((
            source,
            self.members.unwrap_or_else(|| ReplicaSet::all(nodes)),
        ))
    }

    /// Counts this partition at its observed primary instead of its created
    /// one, or back for a negative `by`.
    fn shift(self, nodes: u8, moved: &mut [i64], by: i64) {
        let observed = self.report.view.max(self.view_floor);
        if let Some(count) = primary_of(self.members, observed, nodes)
            .and_then(|node| moved.get_mut(usize::from(node)))
        {
            *count += by;
        }
        if let Some(count) = primary_of(self.members, self.view_floor, nodes)
            .and_then(|node| moved.get_mut(usize::from(node)))
        {
            *count -= by;
        }
    }
}

fn node_slots(inner: &StreamsInner, static_nodes: u8) -> u8 {
    inner
        .cluster
        .metadata_configuration()
        .and_then(|voters| voters.members.iter().max())
        .map_or(static_nodes, |node| node + 1)
}

/// The topics a pending lifecycle intent blocks, found from the intents
/// instead of a walk of every topic.
fn hidden_topics(inner: &StreamsInner) -> BTreeSet<(usize, usize)> {
    let mut hidden = BTreeSet::new();
    for &(stream_id, scope_topic_id, _) in &inner.lifecycle_scopes {
        if let Some(topic_id) = scope_topic_id {
            let _: bool = hidden.insert((stream_id, topic_id));
        } else if let Some(stream) = inner.items.get(stream_id) {
            hidden.extend(
                stream
                    .topics
                    .iter()
                    .map(|(topic_id, _)| (stream_id, topic_id)),
            );
        }
    }
    // The scopes only name candidates. The rule every other reader applies
    // decides, so a scope that outlived its intent cannot hide a topic.
    hidden.retain(|&(stream_id, topic_id)| inner.lifecycle_blocks(stream_id, Some(topic_id)));
    hidden
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
mod tests;
