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
    IggyMetadata, StreamsFrontend, resolve_acting_user_id, static_roster_mask,
    validate_partitions_limit,
};
use crate::impls::placement::{PlacementCounts, PlacementState};
use crate::placement_plan::PlacementContext;
use crate::stm::StateMachine;
use crate::stm::authz::{PartitionsCreate, admits_partitions_create};
use crate::stm::user::CreatePersonalAccessTokenRequest;
use consensus::{
    Pipeline, PipelineEntry, Sequencer, VsrConsensus, is_caught_up_primary,
    verify_prepare_integrity,
};
use iggy_binary_protocol::primitives::cluster::{CLUSTER_NODE_SLOTS, WireReachability};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::cluster::{ManageClusterRequest, WireClusterAction};
use iggy_binary_protocol::requests::partitions::CreatePartitionsRequest as WireCreatePartitionsRequest;
use iggy_binary_protocol::requests::topics::CreateTopicRequest as WireCreateTopicRequest;
use iggy_binary_protocol::{
    Operation, PrepareHeader, RoutedRequestHeader, WireDecode, WireIdentifier,
};
use iggy_common::{GeoTopicAdmission, IggyError};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::ops::ControlFlow;
use std::time::Instant;
use tracing::warn;

/// Last locally observed normal view of one committed partition incarnation.
/// Absence of a newer report preserves this view; it is not a health signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPlacementView {
    /// The stream, topic and partition ids of the partition.
    pub namespace: IggyNamespace,
    /// [`Partition::created_revision`](crate::stm::stream::Partition::created_revision)
    /// of the incarnation that this view belongs to.
    pub created_revision: u64,
    /// The epoch of the voter set that leads `view`. Only views of the
    /// committed epoch count, since a sealed source keeps changing views.
    pub configuration_epoch: u64,
    /// The newest normal view that this replica saw in the consensus group of
    /// the partition.
    pub view: u32,
}

/// The moves of a round that did not end yet. A pick counts each as done.
#[derive(Debug)]
pub struct MovesInflight {
    /// Each move, by the partition that it moves.
    pub moves: BTreeMap<IggyNamespace, PartitionPrimaryTransfer>,
    /// How many of the moves one node may take part in. Every member of a
    /// partition joins the view change of its move.
    pub per_member_max: usize,
}

/// One suggested transfer, fenced by the observed view, epoch and committed incarnation.
/// Execution must separately confirm source and target partition readiness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPrimaryTransfer {
    /// The stream, topic and partition ids of the partition to move.
    pub namespace: IggyNamespace,
    /// The committed incarnation that the suggestion is for.
    pub created_revision: u64,
    /// The epoch of the voter set that leads `view`, as the placement view of
    /// the partition reported it.
    pub configuration_epoch: u64,
    /// The observed view of the current primary. A group that moved past it
    /// makes the suggestion stale.
    pub view: u32,
    /// The replica id of the member that is to become the primary.
    pub target: u8,
}

impl<C, J, S, M, SB> IggyMetadata<C, J, S, M, SB> {
    /// Place partitions only on the readiness that a coordinator reports, and
    /// on no node before its first report. The shard that holds this plane
    /// runs that coordinator. A plane without one counts every node as ready.
    #[must_use]
    pub fn with_readiness_coordinator(mut self) -> Self {
        // An empty report marks no node ready, so its view does not matter.
        self.placement
            .get_mut()
            .observe_replicas(0, &[], 0, 0, None);
        self
    }
}

impl<B, P, J, S, M, SB> IggyMetadata<VsrConsensus<B, P>, J, S, M, SB>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    /// Refuses a move or a placement change while the pipeline may hold an
    /// uncommitted op that changes a partition's members. A retention start
    /// changes none, and the apply refuses one that a committed move made
    /// stale, so it holds back no move.
    pub(super) fn check_pending_placement_changes(&self) -> Result<(), IggyError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?;
        let placement = self.placement.borrow();
        if has_pending(consensus, |header| {
            changes_placement(header) && !is_retention_start(header, &placement)
        })? {
            Err(IggyError::TransientNotAccepted)
        } else {
            Ok(())
        }
    }

    pub(super) fn check_pending_membership_changes(&self) -> Result<(), IggyError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?;
        if has_pending(consensus, changes_membership)? {
            Err(IggyError::TransientNotAccepted)
        } else {
            Ok(())
        }
    }

    /// Whether a cluster change waits in the metadata pipeline uncommitted,
    /// or this primary cannot tell. Such a change may have been admitted
    /// before `refuse_during_origin_recovery` began to refuse it.
    #[must_use]
    pub fn has_pending_cluster_change(&self) -> bool {
        self.consensus.as_ref().is_some_and(|consensus| {
            has_pending(consensus, |header| {
                matches!(
                    header.operation,
                    Operation::ManageClusterResolved | Operation::ReportClusterTransition
                )
            })
            .unwrap_or(true)
        })
    }

    /// Name in a cancel of a placement the metadata voter change that the
    /// placement started, so that both stop in one step, see
    /// [`crate::stm::cluster::ClusterState::placement_voter_change_to_cancel`].
    /// A first cancel waits while a cluster transition report is uncommitted:
    /// the step that starts the change or confirms it would commit right
    /// before the cancel, which was decided on the state before that step.
    pub(super) fn redirect_placement_cancel(
        &self,
        request: &mut ManageClusterRequest,
    ) -> Result<(), IggyError> {
        let (redirect, races) = self.mux_stm.streams().read(|inner| {
            (
                inner.cluster.placement_voter_change_to_cancel(request),
                inner.cluster.placement_cancel_races_voter_change(request),
            )
        });
        if races {
            let consensus = self
                .consensus
                .as_ref()
                .ok_or(IggyError::TransientNotAccepted)?;
            if has_pending(consensus, |header| {
                header.operation == Operation::ReportClusterTransition
            })? {
                return Err(IggyError::TransientNotAccepted);
            }
        }
        if let Some(operation_id) = redirect {
            request.action = WireClusterAction::CancelOperation { operation_id };
        }
        Ok(())
    }

    /// Whether `request` would be refused by
    /// [`Self::refuse_during_origin_recovery`], without emitting a warning.
    #[must_use]
    pub fn is_refused_during_origin_recovery(&self, request: &ManageClusterRequest) -> bool {
        let changes_cluster = matches!(
            request.action,
            WireClusterAction::EvacuateNode { .. }
                | WireClusterAction::RedistributeNodes { .. }
                | WireClusterAction::ReplaceNode { .. }
                | WireClusterAction::MaintainNode { .. }
                | WireClusterAction::PromoteMetadataVoters(_)
                | WireClusterAction::RemoveMetadataVoter { .. }
        );
        if !changes_cluster || !self.applied_frontier.origin_recovery_pending() {
            return false;
        }
        let own = self.consensus.as_ref().map(|consensus| {
            let roster = self
                .static_roster
                .get()
                .unwrap_or_else(|| consensus.replica_count());
            (consensus.node_id(), static_roster_mask(roster))
        });
        let admitted = self.mux_stm.streams().read(|inner| {
            inner.cluster.has_request(request.request_id)
                || own.is_some_and(|(own, static_roster)| {
                    inner.cluster.admits_during_origin_recovery(
                        &request.action,
                        own,
                        static_roster,
                        inner,
                    )
                })
        });
        !admitted
    }

    /// Refuse a new placement operation or metadata voter change while the
    /// geo topics of a lost cluster wait for their recovery, as
    /// [`crate::AppliedFrontier::origin_recovery_pending`] records it. Only the
    /// store claimer runs that recovery, and only while it leads the
    /// metadata, so such a change can stop it for good, or leave a restored
    /// topic too few nodes to place it on. A primary that is not the claimer
    /// still admits what
    /// [`crate::stm::cluster::ClusterState::admits_during_origin_recovery`]
    /// lets through, so a lost claimer can be replaced and the lead can move
    /// to the claimer.
    ///
    /// # Errors
    /// [`IggyError::ClusterOriginRecoveryPending`] for a refused change.
    pub fn refuse_during_origin_recovery(
        &self,
        request: &ManageClusterRequest,
    ) -> Result<(), IggyError> {
        if !self.is_refused_during_origin_recovery(request) {
            return Ok(());
        }
        warn!(
            request_id = request.request_id,
            "Refusing cluster change {} while geo topics of a lost cluster wait for their recovery from the store",
            request.request_id
        );
        Err(IggyError::ClusterOriginRecoveryPending)
    }

    /// Whether the pipeline may hold an uncommitted op that changes a
    /// partition's members or a cluster transition report, such as a
    /// retention start that retracts a voter's report. A proposal that
    /// depends on the applied state of those must wait, since those ops
    /// apply before it. `true` also when the pipeline cannot be read.
    #[must_use]
    pub fn placement_change_pending(&self) -> bool {
        self.consensus
            .as_ref()
            .is_none_or(|consensus| has_pending(consensus, changes_placement).unwrap_or(true))
    }

    /// Merge locally published normal views without treating missing reports as
    /// failures. Incarnation checks keep deleted namespaces from transferring load.
    pub fn observe_partition_views(&self, reports: &[PartitionPlacementView]) {
        self.placement
            .borrow_mut()
            .observe(self.mux_stm.streams(), reports);
    }

    /// Initial placement uses readiness only within the metadata view that observed it,
    /// and only until `eligible_until`, when the oldest answer that makes a peer
    /// ready may be too old to count. A full receiver can follow. An unconfirmed
    /// peer ranks below ready followers but ahead of an unreachable peer when the
    /// factor demands it.
    pub fn observe_replica_readiness(
        &self,
        eligible: &[bool],
        followers: u32,
        unconfirmed: u32,
        eligible_until: Option<Instant>,
    ) {
        if let Some(consensus) = self.consensus.as_ref() {
            self.placement.borrow_mut().observe_replicas(
                consensus.view(),
                eligible,
                followers,
                unconfirmed,
                eligible_until,
            );
        }
    }

    /// Note that the metadata group confirmed a new boot of its member
    /// `member` at `confirmed_at`. Partition reports from until then name the
    /// copies of the boot before it, which may still be recovering.
    pub fn observe_peer_boot(&self, member: u8, confirmed_at: Instant) {
        let node = self
            .consensus
            .as_ref()
            .and_then(|consensus| consensus.members().node(member));
        if let Some(node) = node {
            self.mux_stm
                .streams()
                .record_partition_directory_boot(node, confirmed_at);
        }
    }

    /// Whether every member of the cluster can tier topics, as the metadata
    /// primary's probes last found. The verdict holds only within the metadata
    /// view that observed it, so one from before a view change admits nothing.
    /// `false` clears it when the coordinator loses authority.
    pub fn observe_tiered_storage_readiness(&self, cluster_ready: bool) {
        self.tiered_storage_ready_view.set(
            self.consensus
                .as_ref()
                .filter(|_| cluster_ready)
                .map(|consensus| (consensus.view(), self.mux_stm.streams().cluster_revision())),
        );
    }

    /// Whether a request may turn tiered storage on: the last verdict was that
    /// every member is ready, and it was reached in the current metadata view.
    #[must_use]
    pub fn tiered_storage_cluster_ready(&self) -> bool {
        self.consensus.as_ref().is_some_and(|consensus| {
            self.tiered_storage_ready_view.get()
                == Some((consensus.view(), self.mux_stm.streams().cluster_revision()))
        })
    }

    /// What this node knows of its cluster for the create of a geo topic:
    /// whether every member can tier topics in the current metadata view,
    /// and whether the cluster has an origin.
    #[must_use]
    pub fn geo_topic_admission(&self) -> GeoTopicAdmission {
        GeoTopicAdmission {
            cluster_ready: self.tiered_storage_cluster_ready(),
            has_origin: self.geo_origin_configured.get(),
        }
    }

    /// Suggest one count-balancing move only after normal failover has settled.
    /// `after` rotates candidates so a recovering target cannot starve other groups.
    /// Each move in `inflight` counts as done, so a caller plans a round of
    /// moves by adding each suggestion to `inflight` before the next call. A
    /// member at its limit of them holds up only the partitions it stores.
    pub fn primary_rebalance_candidate(
        &self,
        eligible: &[bool],
        after: Option<IggyNamespace>,
        inflight: &MovesInflight,
        receivable: Option<&[bool]>,
    ) -> Option<PartitionPrimaryTransfer> {
        self.placement.borrow_mut().primary_rebalance_candidate(
            self.mux_stm.streams(),
            self.consensus.as_ref()?.replica_count(),
            eligible,
            after,
            inflight,
            receivable,
        )
    }

    /// Return an observed normal view only for the current, unblocked incarnation.
    pub fn partition_placement_view(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> Option<PartitionPlacementView> {
        self.placement.borrow().partition_placement_view(
            self.mux_stm.streams(),
            namespace,
            created_revision,
        )
    }

    /// Reconstruct at most one missing reservation per metadata tick. Admission
    /// stays synchronous and refuses creates until every canonical summary exists.
    pub async fn refresh_placement(&self) {
        let (Some(consensus), Some(journal)) = (self.consensus.as_ref(), self.journal.as_ref())
        else {
            return;
        };
        let Ok(headers) = self.pending_placement_headers() else {
            return;
        };
        let Some(header) = headers
            .into_iter()
            .find(|header| !self.placement.borrow().contains(header))
        else {
            return;
        };
        let view = consensus.view();
        let Some(prepare) = journal.handle().entry(&header).await else {
            return;
        };
        if prepare.header().op != header.op
            || prepare.header().checksum != header.checksum
            || verify_prepare_integrity(prepare.header(), prepare.as_slice()).is_err()
            || consensus.view() != view
            || !is_caught_up_primary(consensus)
            || header.op <= consensus.commit_min()
            || !consensus.pipeline_holds_entry(header.op, header.checksum)
        {
            return;
        }
        if let Ok(Some(highest_group_id)) = self
            .placement
            .borrow_mut()
            .remember(&prepare, consensus.replica_count())
        {
            self.allocator.observe(highest_group_id);
        }
    }

    /// `[metadata] partitions_max` admission for a `CreateTopic` or
    /// `CreatePartitions`. Other operations pass.
    ///
    /// The apply must not branch on node config, so the primary checks the cap
    /// in `prepare_request`, right before the create enters the prepare
    /// pipeline with no await between. It counts the committed partitions and
    /// those of every create in that pipeline, so creates admitted before any
    /// of them commits cannot take the node past the cap. A create leaves the
    /// count when it leaves the pipeline: it commits, the apply refuses it, or
    /// a view change drops it. A create parked in the request queue is checked
    /// when it is promoted. The apply can still refuse a create in flight, so a
    /// create that fits the committed partitions alone is refused as transient,
    /// and only one past the cap on committed partitions gets the cap's error.
    ///
    /// A body that does not decode passes here, and `prepare_request` evicts
    /// the session for it. A create that the gated apply refuses, for a
    /// missing target, a missing grant or a topic name already in use, also
    /// passes, so it gets that error and not the cap's. That verdict reads the
    /// committed state, and an op in flight can create the target, grant the
    /// permission or free the name before the create applies, so while any op
    /// is in flight such a create is refused as transient instead.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two creates of `Operation` add partitions, and every other operation \
                  of the protocol passes"
    )]
    pub(super) fn admit_partitions(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> Result<(), IggyError> {
        let partitions_max = self.partitions_max.get();
        if partitions_max == 0 {
            return Ok(());
        }
        let header = message.header();
        let body = &message.as_slice()[size_of::<RoutedRequestHeader>()..header.size as usize];
        let (requested, stream_id, create) = match header.operation {
            Operation::CreateTopic => match WireCreateTopicRequest::decode_from(body) {
                Ok(request) => (
                    request.partitions_count,
                    request.stream_id,
                    PartitionsCreate::Topic { name: request.name },
                ),
                Err(_) => return Ok(()),
            },
            Operation::CreatePartitions => match WireCreatePartitionsRequest::decode_from(body) {
                Ok(request) => (
                    request.partitions_count,
                    request.stream_id,
                    PartitionsCreate::Partitions {
                        topic_id: request.topic_id,
                    },
                ),
                Err(_) => return Ok(()),
            },
            _ => return Ok(()),
        };
        let committed = u64::try_from(self.mux_stm.streams().partition_count()).unwrap_or(u64::MAX);
        let pending = self.pending_partitions()?;
        let admitted =
            validate_partitions_limit(partitions_max, requested, committed.saturating_add(pending));
        if admitted.is_err() {
            let applies =
                resolve_acting_user_id(header.operation, header.client, &self.client_table)
                    .ok()
                    .flatten()
                    .is_some_and(|user_id| {
                        admits_partitions_create(
                            self.mux_stm.users(),
                            self.mux_stm.streams(),
                            user_id,
                            &stream_id,
                            &create,
                        )
                    });
            if !applies {
                // Any pending metadata may change validity. Conservatively defer
                // even unrelated work; steady traffic can leave this request at
                // 58 until its deadline. A valid create gets the cap error only
                // when the committed partitions alone exceed the cap.
                let consensus = self
                    .consensus
                    .as_ref()
                    .ok_or(IggyError::TransientNotAccepted)?;
                if consensus.sequencer().current_sequence() > consensus.commit_min() {
                    return Err(IggyError::TransientNotAccepted);
                }
                return Ok(());
            }
            if validate_partitions_limit(partitions_max, requested, committed).is_ok() {
                return Err(IggyError::TransientNotAccepted);
            }
            warn!(
                target: "metadata::impls::metadata",
                operation = ?header.operation,
                partitions_max,
                committed,
                pending,
                requested,
                "refused a create that would take the node past metadata.partitions_max"
            );
        }
        admitted
    }

    /// Check the token name and `max_tokens_per_user` after deduplication.
    /// A replay may refer to a name an older server accepted. Deletes pass
    /// so users can still revoke those tokens and free a slot at the cap.
    ///
    /// Checked where and how [`Self::admit_partitions`] checks its cap: the
    /// user's committed tokens plus the user's creates in the prepare
    /// pipeline. A pipeline entry keeps only its header, so a create in flight
    /// counts for its acting user. Every transport rewrites the body for the
    /// session's user, and `prepare_request` stamps that same user into the
    /// header. The apply can still refuse a create in flight, for a taken name
    /// or an expiry already past, so a create that fits the committed tokens
    /// alone is refused as transient. It runs before the apply, so a create
    /// past the cap on committed tokens reports the cap even when its name is
    /// taken, as the legacy server did.
    ///
    /// The PAT rewrite of every transport encodes the body, so the decode
    /// cannot fail for a client request.
    pub(super) fn admit_personal_access_token(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> Result<(), IggyError> {
        if message.header().operation != Operation::CreatePersonalAccessToken {
            return Ok(());
        }
        let Ok(request) = CreatePersonalAccessTokenRequest::decode_from(message.body()) else {
            return Ok(());
        };
        // URL parsers resolve these names as dot segments in the HTTP delete path.
        if matches!(request.name.as_str(), "." | "..") {
            return Err(IggyError::InvalidPersonalAccessTokenName);
        }
        let max_tokens_per_user = self.max_tokens_per_user.get();
        if max_tokens_per_user == 0 {
            return Ok(());
        }
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?;
        let pending = pending_headers(consensus, |header| {
            header.operation == Operation::CreatePersonalAccessToken
                && header.user_id == request.user_id
        })?
        .len();
        let committed = self
            .mux_stm
            .users()
            .read(|users| users.pat_count_of(request.user_id));
        if committed.saturating_add(pending) >= max_tokens_per_user as usize {
            if committed < max_tokens_per_user as usize {
                return Err(IggyError::TransientNotAccepted);
            }
            return Err(IggyError::PersonalAccessTokensLimitReached(
                request.user_id,
                max_tokens_per_user,
            ));
        }
        Ok(())
    }

    /// Combine observations of each node, its reachability and its readiness
    /// with the current placement counts. Only a failed probe can waive a
    /// leaving node's release, even if it cannot accept a primary.
    #[must_use]
    pub fn placement_context(
        &self,
        peers: impl IntoIterator<Item = (u8, WireReachability, bool)>,
        sustained_unreachable: u32,
        report_cutoff: Option<std::time::Instant>,
    ) -> Option<PlacementContext> {
        let consensus = self.consensus.as_ref()?;
        let mut available = 0;
        let mut reachable = 0;
        let mut unreachable = 0;
        for (node, reachability, ready) in peers {
            let bit = 1_u32.checked_shl(u32::from(node)).unwrap_or(0);
            match reachability {
                WireReachability::Reachable => {
                    reachable |= bit;
                    if ready {
                        available |= bit;
                    }
                }
                WireReachability::Unreachable => unreachable |= bit,
                WireReachability::Unknown => {}
            }
        }
        let streams = self.mux_stm.streams();
        let mut placement = self.placement.borrow_mut();
        streams.read(|inner| {
            let counts = placement.counts_for_placement(inner, consensus.replica_count());
            let mut primaries = [0; CLUSTER_NODE_SLOTS as usize];
            for (slot, count) in primaries.iter_mut().zip(&counts.primaries) {
                *slot = u32::try_from(*count).unwrap_or(u32::MAX);
            }
            Some(PlacementContext {
                available,
                reachable,
                unreachable,
                sustained_unreachable: sustained_unreachable & unreachable,
                racks: placement.placement_racks(inner),
                primaries,
                metadata_primary: Some(consensus.primary_node(consensus.view())),
                revisions: (inner.revision, inner.cluster.revision),
                report_cutoff,
            })
        })
    }

    #[expect(
        clippy::unwrap_used,
        reason = "`pending_placement_headers` refuses a shard without consensus before this unwrap"
    )]
    pub(super) fn placement_counts(&self) -> Result<PlacementCounts, IggyError> {
        let headers = self.pending_placement_headers()?;
        let consensus = self.consensus.as_ref().unwrap();
        let mut placement = self.placement.borrow_mut();
        let mut counts =
            placement.committed_counts(self.mux_stm.streams(), consensus.replica_count());
        for header in headers {
            placement.add_reservation(&header, &mut counts)?;
        }
        Ok(counts)
    }

    fn placement_racks(&self) -> Vec<Option<u32>> {
        self.mux_stm
            .streams()
            .read(|inner| self.placement.borrow().placement_racks(inner))
    }

    /// The assignments of `partitions_count` new partitions: a consensus
    /// group of its own for each, and members for `replication_factor`, or
    /// every node without one. Partition ids count from 0, and apply places
    /// them after the partitions the topic holds.
    pub(super) fn assign_partitions(
        &self,
        view: u32,
        partitions_count: u32,
        replication_factor: Option<u8>,
    ) -> Result<Vec<CreatedPartitionAssignment>, IggyError> {
        let mut counts = self.placement_counts()?;
        let racks = self.placement_racks();
        let now = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?
            .message_bus()
            .monotonic_now();
        self.allocator
            .allocate_many(partitions_count as usize)
            .into_iter()
            .enumerate()
            .map(|(offset, consensus_group_id)| {
                let (members, initial_view) = self.placement.borrow().select_with_racks(
                    &mut counts,
                    view,
                    replication_factor,
                    &racks,
                    now,
                )?;
                Ok(CreatedPartitionAssignment {
                    partition_id: u32::try_from(offset).map_err(|_| IggyError::InvalidCommand)?,
                    consensus_group_id,
                    initial_view,
                    members,
                })
            })
            .collect()
    }

    /// The committed topic's replication factor. `None` for a topic created
    /// before replication factors, or one that does not exist. A topic not
    /// committed yet refuses transiently while a create waits in the pipeline:
    /// that create may be the one named, and its factor is unknown until it
    /// commits.
    pub(super) fn committed_replication_factor(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Result<Option<u8>, IggyError> {
        let committed = self.mux_stm.streams().read(|inner| {
            let stream = inner.resolve_stream_id(stream_id)?;
            let topic = inner.resolve_topic_id(stream, topic_id)?;
            let topic = inner.items.get(stream)?.topics.get(topic)?;
            let factor = topic.effective_replication_factor(inner.cluster.static_roster_size());
            Some((factor, inner.cluster.draining_nodes()))
        });
        let Some((factor, draining)) = committed else {
            // The topic is not committed. A create of it, or a rename, shadow
            // restore or other lifecycle intent that could resolve to it, is
            // about to give it a factor, so refuse transiently until the
            // pipeline drains and the create reads a settled target.
            let creating_topic = self
                .pending_placement_headers()?
                .iter()
                .any(|header| header.operation == Operation::CreateTopicWithAssignments);
            return if creating_topic || self.pending_topic_lifecycle()? {
                Err(IggyError::TransientNotAccepted)
            } else {
                Ok(None)
            };
        };
        // A delete or recreate of the topic waiting in the pipeline is about to
        // change the factor just read, so placing against it would commit
        // partitions with a factor the topic no longer has. Refuse transiently
        // until the pipeline settles.
        if self.pending_topic_lifecycle()? {
            return Err(IggyError::TransientNotAccepted);
        }
        if factor.is_none() && draining != 0 {
            let nodes = self
                .static_roster
                .get()
                .or_else(|| self.consensus.as_ref().map(VsrConsensus::replica_count))
                .ok_or(IggyError::TransientNotAccepted)?;
            if draining.trailing_zeros() < u32::from(nodes) {
                return Err(IggyError::ClusterOperationActive);
            }
        }
        factor
            .map(|factor| u8::try_from(factor).map_err(|_| IggyError::InvalidReplicationFactor))
            .transpose()
    }

    /// Whether the prepare pipeline holds an operation that deletes a topic,
    /// renames a topic or stream, or restores a shadow, so a committed
    /// replication factor a create reads, or the resolution of the create's
    /// own target, may be about to change. A `CreateTopic` cannot overwrite a
    /// committed topic, so it is not one of these: the absent-topic branch
    /// guards against a create of the target on its own. Refuses transiently
    /// on a pipeline gap, as [`pending_headers`] does.
    fn pending_topic_lifecycle(&self) -> Result<bool, IggyError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?;
        let headers = pending_headers(consensus, |header| {
            matches!(
                header.operation,
                Operation::DeleteTopic
                    | Operation::DeleteStream
                    | Operation::CompleteLifecycle
                    | Operation::UpdateTopicResolved
                    | Operation::UpdateStreamResolved
                    | Operation::ShadowTopic
            )
        })?;
        Ok(!headers.is_empty())
    }

    /// Partitions the creates in the prepare pipeline add when they commit.
    pub(super) fn pending_partitions(&self) -> Result<u64, IggyError> {
        let headers = self.pending_placement_headers()?;
        let placement = self.placement.borrow();
        headers
            .iter()
            .map(|header| placement.reserved_partitions(header))
            .sum()
    }

    fn pending_placement_headers(&self) -> Result<Vec<PrepareHeader>, IggyError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?;
        if !is_caught_up_primary(consensus) {
            return Err(IggyError::TransientNotAccepted);
        }
        self.placement.borrow_mut().prune(|op, checksum| {
            op > consensus.commit_min() && consensus.pipeline_holds_entry(op, checksum)
        });
        let headers = pending_headers(consensus, |header| {
            changes_membership(header)
                || matches!(
                    header.operation,
                    Operation::CreateTopicWithAssignments
                        | Operation::CreatePartitionsWithAssignments
                        | Operation::ShadowTopic
                )
        })?;
        // An imported topic reserves partitions under ManageClusterResolved, and
        // a retention start reserves none. Other cluster changes still block
        // placement until the roster is committed.
        if headers
            .iter()
            .any(|header| changes_membership(header) && !self.placement.borrow().contains(header))
        {
            return Err(IggyError::TransientNotAccepted);
        }
        Ok(headers)
    }
}

/// Whether `header` can change the members of the cluster, or which nodes store
/// a copy.
pub(super) const fn changes_placement(header: &PrepareHeader) -> bool {
    changes_membership(header)
        || matches!(
            header.operation,
            Operation::CreateTopicWithAssignments
                | Operation::CreatePartitionsWithAssignments
                | Operation::ShadowTopic
                | Operation::CompleteLifecycle
                | Operation::DeleteStream
                | Operation::DeleteTopic
                | Operation::DeletePartitions
        )
}

/// Whether `header` is a retention start: the only cluster transition report
/// the primary takes a placement reservation for.
fn is_retention_start(header: &PrepareHeader, placement: &PlacementState) -> bool {
    header.operation == Operation::ReportClusterTransition && placement.contains(header)
}

const fn changes_membership(header: &PrepareHeader) -> bool {
    matches!(
        header.operation,
        Operation::ManageClusterResolved
            | Operation::BindClusterNode
            | Operation::ReportClusterTransition
    )
}

/// Headers that `keep` selects among the ops prepared after `commit_min`,
/// oldest first. Refuses while one of those ops is missing from the pipeline:
/// it could be a create that the caller has to count.
pub(super) fn pending_headers<B, P>(
    consensus: &VsrConsensus<B, P>,
    keep: impl Fn(&PrepareHeader) -> bool,
) -> Result<Vec<PrepareHeader>, IggyError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let mut headers = Vec::new();
    visit_pending(consensus, |header| {
        if keep(header) {
            headers.push(*header);
        }
        ControlFlow::Continue(())
    })
    .map(|_| headers)
}

/// Whether an op prepared after `commit_min` matches. Refuses while an op that
/// could match is missing from the pipeline.
pub(super) fn has_pending<B, P>(
    consensus: &VsrConsensus<B, P>,
    matches: impl Fn(&PrepareHeader) -> bool,
) -> Result<bool, IggyError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    visit_pending(consensus, |header| {
        if matches(header) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .map(|visited| visited.is_break())
}

fn visit_pending<B, P>(
    consensus: &VsrConsensus<B, P>,
    mut visit: impl FnMut(&PrepareHeader) -> ControlFlow<()>,
) -> Result<ControlFlow<()>, IggyError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    consensus.with_pipeline(|pipeline| {
        let committed = consensus.commit_min();
        let sequence = consensus.sequencer().current_sequence();
        if sequence < committed || sequence - committed > pipeline.prepare_queue_max() as u64 {
            return Err(IggyError::TransientNotAccepted);
        }
        for op in committed.saturating_add(1)..=sequence {
            let entry = pipeline
                .entry_by_op(op)
                .ok_or(IggyError::TransientNotAccepted)?;
            if visit(&entry.header).is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    })
}
