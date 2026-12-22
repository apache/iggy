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

use crate::join::JOIN_RECORD_FILE;
use crate::shell::ServerShard;
use crate::{metadata_bootstrap, retired_nodes};
use configs::cluster::ClusterNodeConfig;
use consensus::{
    BootstrapEndpoint, BootstrapPhase, Consensus, GroupConfiguration, MetadataBootstrap,
    MetadataHandle, Sequencer as _, VsrConsensus, quorum_replication,
};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::{JoinGrantSecret, StorageIncarnation};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::replica::join::{JoinDecision, JoinRequest};
use message_bus::replica::join_handshake::join_seed;
use message_bus::{IggyMessageBus, MessageBus};
use metadata::impls::metadata::{StreamsFrontend, metadata_wal_head};
use metadata::stm::cluster::{
    ClusterState, MetadataTransitionRecord, metadata_target_quorum_check, node_mask,
};
use metadata::{IggyMetadata, MetadataSubmitError};
use server_common::Message;
use shard::shards_table::ShardsTable;
use shard::{IggyShard, MetadataSubmit, RestorableMetadataStm};
use std::cell::{Cell, RefCell};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// How often shard 0 moves a transition of the metadata group a step on.
const DRIVE_INTERVAL: Duration = Duration::from_millis(100);
/// How long a report waits before this node sends it again.
const REPORT_INTERVAL: Duration = Duration::from_secs(1);
/// How long the source primary waits for the promoted nodes to hold the cut.
const LEARNER_CUT_WAIT: Duration = Duration::from_secs(10);
/// How often an unsettled node probes known peers over the authenticated join
/// channel for committed removal evidence, and how often a removed voter asks
/// the target voters it waits for whether they entered.
const REMOVAL_PROBE_INTERVAL: Duration = Duration::from_secs(1);
/// Per-peer timeout for an authenticated removal check.
const REMOVAL_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// Removal probes without evidence after which the node names what it lacks.
const MISSING_EVIDENCE_PROBES: u32 = 30;

/// Drives the local steps of a committed metadata voter transition.
pub struct MetadataTransitionDriver {
    data_dir: PathBuf,
    cluster: u128,
    node: u8,
    storage: StorageIncarnation,
    /// The replica endpoint of each static roster node, this one included.
    static_endpoints: Vec<BootstrapEndpoint>,
    recorded: RefCell<Option<MetadataBootstrap>>,
    last_report: Cell<Option<(ReportKey, Instant)>>,
    /// When the driver last probed peers for committed removal evidence.
    last_removal_probe: Cell<Option<Instant>>,
    /// Removal probes in this unsettled period that found no evidence.
    unsettled_probes: Cell<u32>,
    /// Where `retired.nodes` lives.
    system_path: PathBuf,
    /// The disk at each slot when the retired voters were last enforced.
    occupants: RefCell<Option<Vec<(u8, StorageIncarnation)>>>,
    /// The transition whose cut the source primary waits on, and until when.
    cut_wait: Cell<Option<(u64, Instant)>>,
    /// The target voters this removed node waits for before it stops.
    target_wait: RefCell<Option<TargetWait>>,
}

/// A removed voter that keeps running until enough target voters entered.
#[derive(Debug, PartialEq, Eq)]
struct TargetWait {
    operation_id: u64,
    /// The voters last logged as awaited.
    nodes: Vec<u8>,
    /// When this node last asked them for their epoch.
    asked_at: Instant,
}

/// What this node does next for a transition, decided from committed state
/// and its own consensus alone.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MetadataStep {
    Idle,
    Record(Box<MetadataBootstrap>),
    Report(ReportClusterTransitionRequest),
    Cut(ReportClusterTransitionRequest),
    Enter {
        configuration: Box<GroupConfiguration>,
        view: u32,
    },
    /// Ask the target voters that did not enter yet for their epoch.
    AwaitTarget(Vec<u8>),
    Leave,
}

/// This node's metadata consensus, as the driver reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LocalGroup {
    role: LocalRole,
    storage_verified: bool,
    view: u32,
    epoch: u64,
    commit_min: u64,
    idle_head: Option<u64>,
    /// Every promoted node was served the committed cut, or the wait ran out.
    learners_hold_cut: bool,
    /// The nodes seen past this node's epoch, a node bitmask.
    entered_nodes: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalRole {
    Primary,
    Backup,
    /// Copies the group without a vote.
    Learner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReportKey {
    operation_id: u64,
    kind: u8,
}

impl MetadataTransitionDriver {
    /// A driver for node `node` of `cluster`, whose disk carries `storage`.
    /// `recorded` is the bootstrap record that `data_dir` holds already, and
    /// `system_path` is where `retired.nodes` lives.
    #[must_use]
    pub const fn new(
        data_dir: PathBuf,
        cluster: u128,
        node: u8,
        storage: StorageIncarnation,
        static_endpoints: Vec<BootstrapEndpoint>,
        recorded: Option<MetadataBootstrap>,
        system_path: PathBuf,
    ) -> Self {
        Self {
            data_dir,
            cluster,
            node,
            storage,
            static_endpoints,
            recorded: RefCell::new(recorded),
            last_report: Cell::new(None),
            last_removal_probe: Cell::new(None),
            unsettled_probes: Cell::new(0),
            system_path,
            occupants: RefCell::new(None),
            cut_wait: Cell::new(None),
            target_wait: RefCell::new(None),
        }
    }

    async fn drive(
        &self,
        shard: &ServerShard,
        formation: &[ClusterNodeConfig],
        shutdown: &AtomicBool,
    ) {
        let occupants = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|state| retired_nodes::disk_occupants(&state.cluster));
        self.enforce_retirements(shard, occupants);
        if self
            .advance(shard, async |path, record| {
                if self.recorded.borrow().is_none() {
                    metadata_bootstrap::record_formation(
                        path,
                        self.cluster,
                        self.node,
                        self.storage,
                        formation,
                    )
                    .await?;
                }
                metadata_bootstrap::record(path, record).await
            })
            .await
        {
            shutdown.store(true, Ordering::Relaxed);
            return;
        }
        self.probe_removal_if_unsettled(shard, formation, shutdown)
            .await;
    }

    /// Take this node's next step for the newest metadata transition in the
    /// shard's cluster. Store its bootstrap record through `persist`, report or cut
    /// it, or enter its configuration. Returns `true` when this node has
    /// durably fenced its disk after leaving the metadata group and should stop
    /// serving.
    pub async fn advance<B, J, S, M, T, SB>(
        &self,
        shard: &IggyShard<B, J, S, M, T, SB>,
        persist: impl AsyncFnOnce(
            &Path,
            &MetadataBootstrap,
        ) -> Result<(), metadata_bootstrap::MetadataBootstrapFileError>,
    ) -> bool
    where
        B: MessageBus + Clone + 'static,
        J: JournalHandle,
        J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
        SB: SuperblockStore,
    {
        let metadata = shard.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return false;
        };
        let now = consensus.message_bus().monotonic_now();
        let entered_nodes = shard.nodes_past_metadata_epoch();
        let transition = metadata.mux_stm.streams().read(|state| {
            let cluster = &state.cluster;
            let record = self.select_transition(
                cluster,
                consensus.configuration_epoch(),
                consensus.is_learner(),
            )?;
            let local = self.local_group(metadata, consensus, record, now, entered_nodes);
            let recover_storage = matches!(
                record.phase,
                BootstrapPhase::Confirmed { cut_op, .. } if local.commit_min > cut_op
            ) && record.target.members.contains(&self.node);
            let step = self.next_step(cluster, record, &local);
            let target_check = matches!(step, MetadataStep::Cut(_))
                .then(|| (record.target.members.clone(), record.primary_node));
            self.trace_step(record, &local, &step);
            Some((record.operation_id, recover_storage, target_check, step))
        });
        let Some((operation_id, recover_storage, target_check, step)) = transition else {
            return false;
        };
        match step {
            MetadataStep::Idle => false,
            MetadataStep::Record(bootstrap) => {
                self.store_bootstrap_record(persist, bootstrap, operation_id)
                    .await;
                false
            }
            MetadataStep::Report(report) => {
                if self.report_due(operation_id, &report, now) {
                    shard.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
                }
                false
            }
            MetadataStep::Cut(report) => {
                if let Some((target_members, primary_node)) = target_check {
                    let reachable = shard.probe_metadata_target_voters(&target_members).await;
                    if let Err(error) =
                        metadata_target_quorum_check(&target_members, primary_node, reachable)
                    {
                        if self.report_due(operation_id, &report, now) {
                            warn!(
                                operation_id,
                                %error,
                                "holding metadata cut for transition {operation_id}: target quorum unavailable"
                            );
                        }
                        return false;
                    }
                }
                self.submit_cut(metadata, &report, operation_id, now).await;
                false
            }
            MetadataStep::Enter {
                configuration,
                view,
            } => {
                if recover_storage {
                    consensus.begin_storage_recovery();
                }
                let source = consensus.members();
                let target = configuration.members();
                let epoch = consensus.configuration_epoch();
                self.enter_configuration(metadata, consensus, operation_id, configuration, view)
                    .await;
                if consensus.configuration_epoch() != epoch && target.member(self.node).is_some() {
                    // The links to a removed voter close once the target confirms,
                    // so it hears of this entry now and not at its next question.
                    let removed: Vec<u8> = source
                        .nodes()
                        .iter()
                        .copied()
                        .filter(|node| target.member(*node).is_none())
                        .collect();
                    shard.announce_metadata_epoch(&removed).await;
                }
                false
            }
            MetadataStep::AwaitTarget(nodes) => {
                if self.target_ask_due(operation_id, &nodes, now) {
                    shard.announce_metadata_epoch(&nodes).await;
                }
                false
            }
            MetadataStep::Leave => {
                warn!(
                    operation_id,
                    node = self.node,
                    "node {} left the metadata group in transition {operation_id}. Stopping service cleanly with local data preserved",
                    self.node
                );
                true
            }
        }
    }

    /// Whether to ask the awaited target voters for their epoch now. Logs the
    /// start of the wait and each change of the voters it waits for.
    fn target_ask_due(&self, operation_id: u64, nodes: &[u8], now: Instant) -> bool {
        let mut wait = self.target_wait.borrow_mut();
        let Some(wait) = wait
            .as_mut()
            .filter(|wait| wait.operation_id == operation_id)
        else {
            info!(
                operation_id,
                node = self.node,
                ?nodes,
                "Node {} left the metadata voters in transition {operation_id}. It keeps running until enough of voters {nodes:?} entered the new group to commit without it",
                self.node
            );
            self.last_removal_probe.set(Some(now));
            self.unsettled_probes.set(0);
            *wait = Some(TargetWait {
                operation_id,
                nodes: nodes.to_vec(),
                asked_at: now,
            });
            return true;
        };
        if wait.nodes != nodes {
            debug!(
                operation_id,
                node = self.node,
                ?nodes,
                "Removed node {} still waits for voters {nodes:?} to enter the new metadata group",
                self.node
            );
            wait.nodes = nodes.to_vec();
        }
        if now.saturating_duration_since(wait.asked_at) < REMOVAL_PROBE_INTERVAL {
            return false;
        }
        wait.asked_at = now;
        true
    }

    fn local_group<B, J, S, M, SB>(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, J, S, M, SB>,
        consensus: &VsrConsensus<B>,
        record: &MetadataTransitionRecord,
        now: Instant,
        entered_nodes: u32,
    ) -> LocalGroup
    where
        B: MessageBus + Clone + 'static,
        J: JournalHandle,
        J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        SB: SuperblockStore,
    {
        let role = if consensus.is_learner() {
            LocalRole::Learner
        } else if consensus.is_primary() {
            LocalRole::Primary
        } else {
            LocalRole::Backup
        };
        LocalGroup {
            role,
            storage_verified: metadata.applied_frontier().storage_verified(),
            view: consensus.view(),
            epoch: consensus.configuration_epoch(),
            commit_min: consensus.commit_min(),
            idle_head: consensus
                .pipeline_is_empty()
                .then(|| consensus.sequencer().current_sequence()),
            learners_hold_cut: match record.phase {
                BootstrapPhase::Cut { cut_op, .. } if role == LocalRole::Primary => self
                    .learners_hold_cut(record, now, |node| metadata.learner_staged(node, cut_op)),
                BootstrapPhase::Authorized
                | BootstrapPhase::Cut { .. }
                | BootstrapPhase::Confirmed { .. }
                | BootstrapPhase::Cancelled => true,
            },
            entered_nodes,
        }
    }

    fn trace_step(
        &self,
        record: &MetadataTransitionRecord,
        local: &LocalGroup,
        step: &MetadataStep,
    ) {
        if !record.is_confirmed() || !matches!(step, MetadataStep::Idle) {
            tracing::trace!(
                target: "iggy.placement",
                node = self.node,
                request_id = record.request_id,
                operation_id = record.operation_id,
                updated_op = record.updated_op,
                phase = ?record.phase,
                promoted_nodes = record.promoted_nodes(),
                staged_nodes = record.staged_nodes,
                ?local,
                step = match step {
                    MetadataStep::Idle => "Idle",
                    MetadataStep::Record(_) => "Record",
                    MetadataStep::Report(_) => "Report",
                    MetadataStep::Cut(_) => "Cut",
                    MetadataStep::Enter { .. } => "Enter",
                    MetadataStep::AwaitTarget(_) => "AwaitTarget",
                    MetadataStep::Leave => "Leave",
                },
                "Metadata voter transition"
            );
        }
    }

    /// When a voter returns on an old disk after its slot was removed and
    /// released, directional consensus links may never connect. Probe known
    /// peers over the authenticated join channel for committed removal evidence
    /// bound to this exact `(cluster, slot, disk)` and fence locally if proven.
    /// A removed voter that waits for its target asks here too, because the
    /// target voters close their links to it once they confirmed.
    async fn probe_removal_if_unsettled(
        &self,
        shard: &ServerShard,
        formation: &[ClusterNodeConfig],
        shutdown: &AtomicBool,
    ) {
        let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
            return;
        };
        let awaited = self
            .target_wait
            .borrow()
            .as_ref()
            .map(|wait| wait.nodes.clone());
        if awaited.is_none() && (consensus.is_normal() || consensus.is_learner()) {
            self.last_removal_probe.set(None);
            self.unsettled_probes.set(0);
            return;
        }
        let now = shard.bus.monotonic_now();
        if self
            .last_removal_probe
            .get()
            .is_some_and(|at| now.saturating_duration_since(at) < REMOVAL_PROBE_INTERVAL)
        {
            return;
        }
        self.last_removal_probe.set(Some(now));
        let Some(joiner_ctx) = shard
            .bus
            .replica_handshake_ctx()
            .and_then(message_bus::replica::handshake::ReplicaHandshakeCtx::joiner_ctx)
        else {
            return;
        };
        let Some(own_endpoint) = self
            .static_endpoints
            .iter()
            .find(|peer| peer.slot == self.node)
            .map(|peer| peer.endpoint.clone())
            .or_else(|| {
                self.recorded
                    .borrow()
                    .as_ref()
                    .and_then(|rec| rec.endpoints.iter().find(|peer| peer.slot == self.node))
                    .map(|peer| peer.endpoint.clone())
            })
        else {
            return;
        };
        let request = JoinRequest {
            operation_id: 0,
            slot: self.node,
            secret: JoinGrantSecret::from([0u8; 32]),
            storage_incarnation: self.storage,
            endpoint: own_endpoint,
        };
        let admitted = self.system_path.join(JOIN_RECORD_FILE).exists();
        for peer in self.removal_seeds() {
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
            if let Ok(JoinDecision::Removed(bytes)) =
                join_seed(&peer, &joiner_ctx, &request, REMOVAL_PROBE_TIMEOUT).await
                && let Ok(bootstrap) = MetadataBootstrap::decode(&bytes)
                && self.verify_removal_bootstrap(&bootstrap, admitted)
                && self
                    .persist_verified_removal(bootstrap, formation, &peer, shutdown)
                    .await
            {
                return;
            }
        }
        let probes = self.unsettled_probes.get().saturating_add(1);
        self.unsettled_probes.set(probes);
        if probes != MISSING_EVIDENCE_PROBES {
            return;
        }
        if let Some(nodes) = awaited {
            warn!(
                node = self.node,
                ?nodes,
                "Removed node {} keeps running. After {probes} probes no seed confirmed that enough of voters {nodes:?} entered the new metadata group to commit without it",
                self.node
            );
        } else {
            warn!(
                node = self.node,
                storage_incarnation = %self.storage,
                "Node {} is still unsettled after {probes} removal probes. No seed answered with committed evidence that disk {} left the metadata group at slot {}, so it stays fenced until a seed that retains that removal answers or a quorum that names this disk returns.",
                self.node,
                self.storage,
                self.node
            );
        }
    }

    async fn persist_verified_removal(
        &self,
        bootstrap: MetadataBootstrap,
        formation: &[ClusterNodeConfig],
        peer: &iggy_common::ReplicaEndpoint,
        shutdown: &AtomicBool,
    ) -> bool {
        if self.recorded.borrow().is_none()
            && let Err(error) = metadata_bootstrap::record_formation(
                &self.data_dir,
                self.cluster,
                self.node,
                self.storage,
                formation,
            )
            .await
        {
            warn!(
                operation_id = bootstrap.operation_id,
                "Node {} cannot record formation before removal fence: {error}", self.node
            );
            return true;
        }
        match metadata_bootstrap::record(&self.data_dir, &bootstrap).await {
            Ok(()) => {
                let operation_id = bootstrap.operation_id;
                *self.recorded.borrow_mut() = Some(bootstrap);
                warn!(
                    operation_id,
                    node = self.node,
                    %peer,
                    "node {} left the metadata group in transition {operation_id} (verified via {peer}). Stopping service cleanly with local data preserved",
                    self.node
                );
                shutdown.store(true, Ordering::Relaxed);
                true
            }
            Err(error) => {
                warn!(
                    operation_id = bootstrap.operation_id,
                    "Node {} cannot persist verified removal fence: {error}", self.node
                );
                false
            }
        }
    }

    fn removal_seeds(&self) -> Vec<iggy_common::ReplicaEndpoint> {
        let mut peers: Vec<iggy_common::ReplicaEndpoint> = self
            .static_endpoints
            .iter()
            .filter(|peer| peer.slot != self.node)
            .map(|peer| peer.endpoint.clone())
            .collect();
        if let Some(recorded) = self.recorded.borrow().as_ref() {
            for peer in &recorded.endpoints {
                if peer.slot != self.node && !peers.contains(&peer.endpoint) {
                    peers.push(peer.endpoint.clone());
                }
            }
        }
        peers
    }

    /// Whether `bootstrap` proves that this disk left the metadata group.
    /// `admitted` tells that this disk joined through an admission. A voter that
    /// waits for its target needs a confirmed change, which a commit quorum of
    /// the target made after it entered.
    fn verify_removal_bootstrap(&self, bootstrap: &MetadataBootstrap, admitted: bool) -> bool {
        bootstrap.cluster == self.cluster
            && bootstrap.node == self.node
            && bootstrap.operation_id != 0
            && bootstrap.directory_revision >= bootstrap.operation_id
            && self.recorded.borrow().as_ref().is_none_or(|old| {
                old.operation_id < bootstrap.operation_id
                    || (old.operation_id == bootstrap.operation_id
                        && old.phase != BootstrapPhase::Cancelled
                        && old.source == bootstrap.source
                        && old.target == bootstrap.target)
            })
            && match bootstrap.phase {
                BootstrapPhase::Confirmed { .. } => true,
                BootstrapPhase::Cut { .. } => self.target_wait.borrow().is_none(),
                BootstrapPhase::Authorized | BootstrapPhase::Cancelled => false,
            }
            && bootstrap.source.members().member(self.node).is_some()
            && bootstrap.target.members().member(self.node).is_none()
            && if u64::from(bootstrap.source.epoch()) == 0 {
                // Epoch 0 binds no disk. Its voters are the static disks, which
                // no admission bound, and the seed checked the static binding.
                !admitted
            } else {
                bootstrap.source.binds(self.node, self.storage).is_ok()
            }
    }

    async fn store_bootstrap_record(
        &self,
        persist: impl AsyncFnOnce(
            &Path,
            &MetadataBootstrap,
        ) -> Result<(), metadata_bootstrap::MetadataBootstrapFileError>,
        bootstrap: Box<MetadataBootstrap>,
        operation_id: u64,
    ) {
        match persist(&self.data_dir, &bootstrap).await {
            Ok(()) => {
                info!(
                    operation_id,
                    "Node {} stored the bootstrap record of metadata transition {operation_id} at {:?}.",
                    self.node,
                    bootstrap.phase
                );
                *self.recorded.borrow_mut() = Some(*bootstrap);
            }
            Err(error) => warn!(
                operation_id,
                "Node {} cannot store the bootstrap record of metadata transition {operation_id}: {error}",
                self.node
            ),
        }
    }

    async fn submit_cut<B, J, S, M, SB>(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, J, S, M, SB>,
        report: &ReportClusterTransitionRequest,
        operation_id: u64,
        now: Instant,
    ) where
        B: MessageBus + Clone + 'static,
        J: JournalHandle,
        J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        SB: SuperblockStore,
    {
        if !self.report_due(operation_id, report, now) {
            return;
        }
        match metadata
            .submit_report_cluster_transition_in_process(report)
            .await
        {
            Ok(true) => info!(
                operation_id,
                "The metadata group cut its configuration for transition {operation_id}."
            ),
            Ok(false) => warn!(
                operation_id,
                "The metadata group refused the cut of transition {operation_id}."
            ),
            Err(MetadataSubmitError::DepartingVoterDuty(node)) => warn!(
                operation_id,
                node,
                blocker = "store_duty",
                "Metadata transition {operation_id} cannot cut while departing voter {node} holds a store duty."
            ),
            Err(error) => warn!(
                operation_id,
                ?error,
                "The cut of metadata transition {operation_id} did not commit, the next pass cuts again."
            ),
        }
    }

    async fn enter_configuration<B, J, S, M, SB>(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, J, S, M, SB>,
        consensus: &VsrConsensus<B>,
        operation_id: u64,
        configuration: Box<GroupConfiguration>,
        view: u32,
    ) where
        B: MessageBus + Clone + 'static,
        J: JournalHandle,
        J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        SB: SuperblockStore,
    {
        let entered = if configuration.members().member(self.node).is_some() {
            consensus.enter_configuration_in_place(*configuration, view)
        } else {
            consensus.follow_configuration_in_place(*configuration, view)
        };
        match entered {
            Ok(()) => {
                // The entered view's log is the WAL through the cut, so it is
                // proven here and no view change certifies it.
                if !consensus.awaits_recovery_view()
                    && !consensus.is_learner()
                    && let Some(journal) = metadata.journal.as_ref()
                {
                    let (op, checksum) = metadata_wal_head(journal.handle(), u64::MAX);
                    consensus.certify_view_log(op, checksum);
                }
                let _: bool = metadata.persist_superblock_if_needed(consensus).await;
                info!(
                    operation_id,
                    view,
                    "Node {} entered metadata configuration epoch {} with voters {:?} at view {view}.",
                    self.node,
                    configuration.epoch(),
                    configuration.members().nodes()
                );
            }
            Err(error) => warn!(
                operation_id,
                view,
                "Node {} cannot enter metadata configuration epoch {} yet: {error:?}",
                self.node,
                configuration.epoch()
            ),
        }
    }

    fn select_transition<'a>(
        &self,
        cluster: &'a ClusterState,
        local_epoch: u64,
        learner: bool,
    ) -> Option<&'a MetadataTransitionRecord> {
        cluster
            .removed_metadata_voter(self.node)
            .or_else(|| {
                cluster.metadata_transitions.values().rev().find(|record| {
                    matches!(
                        record.phase,
                        BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. }
                    ) && record.target.epoch > local_epoch
                        && (learner || record.target.members.contains(&self.node))
                })
            })
            .or_else(|| cluster.metadata_transitions.values().next_back())
    }

    fn next_step(
        &self,
        cluster: &ClusterState,
        record: &MetadataTransitionRecord,
        local: &LocalGroup,
    ) -> MetadataStep {
        let Some(wanted) = self.wanted_record(cluster, record, local) else {
            return MetadataStep::Idle;
        };
        if self.recorded.borrow().as_ref() != Some(&wanted) {
            if let Some(nodes) = self.awaited_target_voters(record, local) {
                return MetadataStep::AwaitTarget(nodes);
            }
            return MetadataStep::Record(Box::new(wanted));
        }
        match record.phase {
            BootstrapPhase::Authorized => self.staging_step(record, local),
            BootstrapPhase::Cancelled => MetadataStep::Idle,
            BootstrapPhase::Cut {
                cut_op,
                target_view,
                ..
            }
            | BootstrapPhase::Confirmed {
                cut_op,
                target_view,
                ..
            } => self.cut_step(record, &wanted.target, local, cut_op, target_view),
        }
    }

    /// The target voters this removed voter still waits for before it records
    /// the cut, `None` when it waits for none. A recorded cut refuses the next
    /// boot, so until as many voters entered as the target needs to commit, this
    /// node may be the only one that knows that the cut committed.
    fn awaited_target_voters(
        &self,
        record: &MetadataTransitionRecord,
        local: &LocalGroup,
    ) -> Option<Vec<u8>> {
        if !matches!(record.phase, BootstrapPhase::Cut { .. })
            || !record.source.members.contains(&self.node)
            || record.target.members.contains(&self.node)
        {
            return None;
        }
        let (entered, awaited): (Vec<u8>, Vec<u8>) = record
            .target
            .members
            .iter()
            .partition(|node| local.entered_nodes & node_mask(&[**node]) != 0);
        let voters = u8::try_from(record.target.members.len()).unwrap_or(u8::MAX);
        (entered.len() < quorum_replication(voters)).then_some(awaited)
    }

    /// The bootstrap record this node keeps for `record`, `None` when the
    /// transition does not involve it. A learner that the transition does not
    /// name keeps the cut that it has yet to follow.
    fn wanted_record(
        &self,
        cluster: &ClusterState,
        record: &MetadataTransitionRecord,
        local: &LocalGroup,
    ) -> Option<MetadataBootstrap> {
        let named = record.source.members.contains(&self.node)
            || record.target.members.contains(&self.node);
        let follows = local.role == LocalRole::Learner
            && record.target.epoch > local.epoch
            && record.is_cut();
        if !named && !follows {
            return None;
        }
        let source = GroupConfiguration::try_from(&record.source).ok()?;
        let target = GroupConfiguration::try_from(&record.target).ok()?;
        source.binds(self.node, self.storage).ok()?;
        target.binds(self.node, self.storage).ok()?;
        if record.source.epoch == 0
            && record.source.members.contains(&self.node)
            && cluster.static_binding(self.node) != Some(self.storage)
        {
            return None;
        }
        Some(MetadataBootstrap {
            cluster: self.cluster,
            node: self.node,
            operation_id: record.operation_id,
            source,
            target,
            primary: record.primary_node,
            phase: record.phase,
            directory_revision: record.operation_id,
            endpoints: self.endpoints(cluster, record),
        })
    }

    /// A promoted node reports that it staged, and the source primary cuts
    /// once every promoted node did.
    fn staging_step(&self, record: &MetadataTransitionRecord, local: &LocalGroup) -> MetadataStep {
        let bit = 1u32.checked_shl(u32::from(self.node)).unwrap_or(0);
        let promoted = record.promoted_nodes();
        if local.storage_verified && promoted & bit != 0 && record.staged_nodes & bit == 0 {
            return MetadataStep::Report(ReportClusterTransitionRequest::MetadataStaged {
                operation_id: record.operation_id,
                node: self.node,
                incarnation: self.storage.into(),
            });
        }
        if local.role != LocalRole::Primary
            || local.epoch != record.source.epoch
            || record.staged_nodes & promoted != promoted
        {
            return MetadataStep::Idle;
        }
        MetadataStep::Cut(ReportClusterTransitionRequest::MetadataCut {
            operation_id: record.operation_id,
            source_epoch: record.source.epoch,
            target_digest: record.target_digest(),
            cut_view: local.view,
        })
    }

    /// A target member or a learner enters once it holds the cut, the source
    /// primary once every promoted node holds it too, and the target primary
    /// confirms.
    fn cut_step(
        &self,
        record: &MetadataTransitionRecord,
        target: &GroupConfiguration,
        local: &LocalGroup,
        cut_op: u64,
        target_view: u32,
    ) -> MetadataStep {
        if record.source.members.contains(&self.node) && !record.target.members.contains(&self.node)
        {
            return MetadataStep::Leave;
        }
        let target_epoch = record.target.epoch;
        if local.epoch < target_epoch {
            if local.commit_min < cut_op
                || local.idle_head != Some(local.commit_min)
                || (local.role == LocalRole::Primary && !local.learners_hold_cut)
            {
                return MetadataStep::Idle;
            }
            return MetadataStep::Enter {
                configuration: Box::new(*target),
                view: target_view,
            };
        }
        if record.is_confirmed() || local.epoch != target_epoch || local.role != LocalRole::Primary
        {
            return MetadataStep::Idle;
        }
        MetadataStep::Report(ReportClusterTransitionRequest::MetadataConfirmed {
            operation_id: record.operation_id,
            target_epoch,
            cut_op,
        })
    }

    /// Whether the source primary may leave for the target: every promoted
    /// node was served the cut, or the wait for them ran out. A promoted node
    /// pulls from the source primary until it holds the cut.
    fn learners_hold_cut(
        &self,
        record: &MetadataTransitionRecord,
        now: Instant,
        staged: impl Fn(u8) -> bool,
    ) -> bool {
        let held = record
            .target
            .members
            .iter()
            .filter(|node| !record.source.members.contains(node))
            .all(|node| staged(*node));
        if held {
            return true;
        }
        let deadline = match self.cut_wait.get() {
            Some((operation_id, deadline)) if operation_id == record.operation_id => deadline,
            _ => {
                let deadline = now + LEARNER_CUT_WAIT;
                self.cut_wait.set(Some((record.operation_id, deadline)));
                deadline
            }
        };
        if now < deadline {
            return false;
        }
        warn!(
            operation_id = record.operation_id,
            "The metadata primary enters the target of transition {} before every promoted node holds the cut.",
            record.operation_id
        );
        true
    }

    /// Refuse a retired disk only while the cluster names it at its slot, so a
    /// disk that took the slot over is let in without a restart. Reads the file
    /// without an await: the reconciler publishes the bus mask after each write,
    /// so a read that raced a write is overwritten by it.
    fn enforce_retirements(&self, shard: &ServerShard, occupants: Vec<(u8, StorageIncarnation)>) {
        if self.occupants.borrow().as_ref() == Some(&occupants) {
            return;
        }
        match retired_nodes::load_blocking(&self.system_path) {
            Ok(retired) => {
                shard.bus.set_retired_nodes(retired.enforced(&occupants));
                *self.occupants.borrow_mut() = Some(occupants);
            }
            Err(error) => warn!("Cannot enforce the retired voters of this node: {error}"),
        }
    }

    /// How to reach each voter of the transition: a node admitted later at the
    /// endpoint its admission bound, a static node at its roster endpoint.
    /// Includes source voters while the source configuration may still remain
    /// in force (before cut or after cancellation).
    fn endpoints(
        &self,
        cluster: &ClusterState,
        record: &MetadataTransitionRecord,
    ) -> Vec<BootstrapEndpoint> {
        let mut pairs: Vec<(u8, StorageIncarnation)> = record
            .target
            .members
            .iter()
            .copied()
            .zip(record.target.incarnations.iter().copied())
            .collect();
        if matches!(
            record.phase,
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled
        ) {
            for (index, &slot) in record.source.members.iter().enumerate() {
                if pairs.iter().any(|(existing, _)| *existing == slot) {
                    continue;
                }
                let incarnation = record
                    .source
                    .incarnations
                    .get(index)
                    .copied()
                    .or_else(|| cluster.static_binding(slot))
                    .or_else(|| {
                        cluster
                            .bound_nodes()
                            .find(|admission| admission.slot.get() == slot)
                            .map(|admission| admission.bound_incarnation)
                    })
                    .unwrap_or(StorageIncarnation::UNBOUND);
                pairs.push((slot, incarnation));
            }
        }
        let mut endpoints: Vec<BootstrapEndpoint> = pairs
            .into_iter()
            .filter_map(|(slot, incarnation)| {
                let (endpoint, certificate) = cluster
                    .bound_nodes()
                    .find(|admission| admission.slot.get() == slot)
                    .and_then(|admission| {
                        Some((admission.endpoint.replica_target()?, admission.certificate))
                    })
                    .or_else(|| {
                        self.static_endpoints
                            .iter()
                            .find(|peer| {
                                peer.slot == slot && cluster.released_slots() & (1 << slot) == 0
                            })
                            .map(|peer| (peer.endpoint.clone(), peer.certificate))
                    })?;
                let endpoint = super::rehearsal::replica(slot, endpoint)?;
                Some(BootstrapEndpoint {
                    slot,
                    endpoint,
                    certificate,
                    storage_incarnation: incarnation,
                })
            })
            .collect();
        endpoints.sort_by_key(|endpoint| endpoint.slot);
        endpoints
    }

    fn report_due(
        &self,
        operation_id: u64,
        report: &ReportClusterTransitionRequest,
        now: Instant,
    ) -> bool {
        let key = ReportKey {
            operation_id,
            kind: report.kind() as u8,
        };
        if self
            .last_report
            .get()
            .is_some_and(|(last, at)| last == key && now.duration_since(at) < REPORT_INTERVAL)
        {
            return false;
        }
        self.last_report.set(Some((key, now)));
        true
    }
}

/// Drive `shard` every [`DRIVE_INTERVAL`] until `shutdown` is set. The bus
/// awaits the task on its own shutdown.
pub(in crate::boot) fn spawn_metadata_transition_driver(
    shard: &Rc<ServerShard>,
    bus: &Rc<IggyMessageBus>,
    driver: MetadataTransitionDriver,
    formation: Vec<ClusterNodeConfig>,
    shutdown: Arc<AtomicBool>,
) {
    let shard = Rc::clone(shard);
    let task = compio::runtime::spawn(async move {
        loop {
            compio::time::sleep(DRIVE_INTERVAL).await;
            if shutdown.load(Ordering::Relaxed) {
                break;
            }
            driver.drive(&shard, &formation, &shutdown).await;
        }
    });
    bus.track_background(task);
}

#[cfg(test)]
mod tests {
    use super::*;
    use consensus::{ConfigurationEpoch, ReplicaSet};
    use metadata::stm::cluster::StoredConfiguration;
    use std::collections::BTreeMap;
    use std::net::SocketAddr;

    const CLUSTER: u128 = 0x00C0_FFEE;

    #[test]
    fn given_a_staging_transition_when_driving_should_record_before_staging_or_cutting() {
        let state = cluster(BootstrapPhase::Authorized, 0);
        let record = &state.metadata_transitions[&20];
        let step = driver(31, None).next_step(&state, record, &backup(1));
        let MetadataStep::Record(bootstrap) = step else {
            panic!("a promoted node records first, got {step:?}");
        };
        assert_eq!(bootstrap.phase, BootstrapPhase::Authorized);
        assert_eq!(
            bootstrap
                .endpoints
                .iter()
                .map(|endpoint| (endpoint.slot, endpoint.endpoint.clone()))
                .collect::<Vec<_>>(),
            vec![(0, address(0)), (7, address(7)), (31, address(31))]
        );
        let verifying = LocalGroup {
            storage_verified: false,
            ..backup(1)
        };
        assert_eq!(
            driver(31, Some((*bootstrap).clone())).next_step(&state, record, &verifying),
            MetadataStep::Idle
        );
        assert_eq!(
            driver(31, Some(*bootstrap)).next_step(&state, record, &backup(1)),
            MetadataStep::Report(ReportClusterTransitionRequest::MetadataStaged {
                operation_id: 20,
                node: 31,
                incarnation: 0x2F,
            })
        );

        assert!(matches!(
            driver(0, None).next_step(&state, record, &primary(1)),
            MetadataStep::Record(_)
        ));
        assert_eq!(
            driver(0, Some(recorded(&state, 0))).next_step(&state, record, &primary(1)),
            MetadataStep::Idle,
            "no cut before every promoted node staged"
        );
        let staged = cluster(BootstrapPhase::Authorized, 1 << 31);
        let staged_record = &staged.metadata_transitions[&20];
        assert_eq!(
            driver(0, Some(recorded(&staged, 0))).next_step(&staged, staged_record, &primary(1)),
            MetadataStep::Cut(ReportClusterTransitionRequest::MetadataCut {
                operation_id: 20,
                source_epoch: 1,
                target_digest: staged_record.target_digest(),
                cut_view: 4,
            })
        );
    }

    #[test]
    fn given_a_committed_cut_when_driving_should_enter_once_caught_up_and_confirm_on_the_target_primary()
     {
        let state = cluster(
            BootstrapPhase::Cut {
                cut_op: 40,
                cut_view: 4,
                target_view: 5,
            },
            1 << 31,
        );
        let record = &state.metadata_transitions[&20];
        let node = driver(31, Some(recorded(&state, 31)));
        let target = GroupConfiguration::try_from(&record.target).expect("target");
        let behind = LocalGroup {
            commit_min: 39,
            ..backup(1)
        };
        assert_eq!(node.next_step(&state, record, &behind), MetadataStep::Idle);
        assert_eq!(
            node.next_step(&state, record, &backup(1)),
            MetadataStep::Enter {
                configuration: Box::new(target),
                view: 5
            }
        );
        let repaired_past_the_cut = LocalGroup {
            commit_min: 42,
            idle_head: Some(42),
            ..backup(1)
        };
        assert_eq!(
            node.next_step(&state, record, &repaired_past_the_cut),
            MetadataStep::Enter {
                configuration: Box::new(target),
                view: 5
            },
            "ops past the cut that the target committed do not hold the entry back"
        );
        let uncommitted = LocalGroup {
            idle_head: Some(41),
            ..backup(1)
        };
        assert_eq!(
            node.next_step(&state, record, &uncommitted),
            MetadataStep::Idle
        );
        let past = LocalGroup {
            view: 6,
            ..backup(1)
        };
        assert_eq!(
            node.next_step(&state, record, &past),
            MetadataStep::Enter {
                configuration: Box::new(target),
                view: 5
            },
            "a late entrant probes from the committed target view"
        );
        assert_eq!(
            node.next_step(&state, record, &primary(2)),
            MetadataStep::Report(ReportClusterTransitionRequest::MetadataConfirmed {
                operation_id: 20,
                target_epoch: 2,
                cut_op: 40,
            })
        );
        assert_eq!(
            driver(9, None).next_step(&state, record, &backup(1)),
            MetadataStep::Idle,
            "a node neither configuration lists does nothing"
        );
    }

    #[test]
    fn given_a_committed_cut_when_a_promoted_node_lacks_it_should_hold_the_source_primary_until_the_wait_runs_out()
     {
        let state = cluster(
            BootstrapPhase::Cut {
                cut_op: 40,
                cut_view: 4,
                target_view: 5,
            },
            1 << 31,
        );
        let record = &state.metadata_transitions[&20];
        let node = driver(0, Some(recorded(&state, 0)));
        let waiting = LocalGroup {
            learners_hold_cut: false,
            ..primary(1)
        };
        assert_eq!(node.next_step(&state, record, &waiting), MetadataStep::Idle);
        assert!(matches!(
            node.next_step(&state, record, &primary(1)),
            MetadataStep::Enter { view: 5, .. }
        ));

        assert!(!node.learners_hold_cut(record, Instant::now(), |_| false));
        assert!(node.learners_hold_cut(record, Instant::now(), |staged| staged == 31));
        node.cut_wait.set(Some((20, Instant::now())));
        assert!(
            node.learners_hold_cut(record, Instant::now(), |_| false),
            "a promoted node that never pulls the cut is left behind"
        );
    }

    #[test]
    fn given_a_learner_that_a_cut_does_not_name_when_stepping_should_record_and_follow_it() {
        let state = cluster(
            BootstrapPhase::Cut {
                cut_op: 40,
                cut_view: 4,
                target_view: 5,
            },
            1 << 31,
        );
        let record = &state.metadata_transitions[&20];
        let following = LocalGroup {
            role: LocalRole::Learner,
            ..backup(1)
        };
        let node = driver(4, None);
        assert_eq!(
            node.next_step(&state, record, &backup(1)),
            MetadataStep::Idle
        );
        let MetadataStep::Record(bootstrap) = node.next_step(&state, record, &following) else {
            panic!("the learner records the cut before it follows");
        };
        assert_eq!(bootstrap.node, 4);
        let recorded_node = driver(4, Some(*bootstrap));
        let behind = LocalGroup {
            commit_min: 39,
            ..following
        };
        assert_eq!(
            recorded_node.next_step(&state, record, &behind),
            MetadataStep::Idle
        );
        assert!(matches!(
            recorded_node.next_step(&state, record, &following),
            MetadataStep::Enter { view: 5, .. }
        ));
        let followed = LocalGroup {
            epoch: 2,
            ..following
        };
        assert_eq!(
            recorded_node.next_step(&state, record, &followed),
            MetadataStep::Idle
        );

        let authorized = cluster(BootstrapPhase::Authorized, 0);
        assert_eq!(
            driver(4, None).next_step(
                &authorized,
                &authorized.metadata_transitions[&20],
                &following
            ),
            MetadataStep::Idle
        );
    }

    #[test]
    fn given_a_removed_voter_when_the_cut_commits_should_leave_once_enough_target_voters_entered() {
        let mut state = cluster(
            BootstrapPhase::Cut {
                cut_op: 40,
                cut_view: 4,
                target_view: 5,
            },
            0,
        );
        let transition = state.metadata_transitions.get_mut(&20).unwrap();
        transition.source = transition.target.clone();
        transition.source.epoch = 1;
        let _node = transition.target.members.remove(1);
        let _disk = transition.target.incarnations.remove(1);
        let record = &state.metadata_transitions[&20];
        let node = driver(7, None);
        for (entered_nodes, awaited) in [(0, vec![0, 31]), (1, vec![31])] {
            let local = LocalGroup {
                entered_nodes,
                ..primary(1)
            };
            assert_eq!(
                node.next_step(&state, record, &local),
                MetadataStep::AwaitTarget(awaited)
            );
        }
        let entered = LocalGroup {
            entered_nodes: 1 | 1 << 31,
            ..primary(1)
        };
        let MetadataStep::Record(bootstrap) = node.next_step(&state, record, &entered) else {
            panic!("the target can commit without this voter");
        };
        assert_eq!(
            driver(7, Some(*bootstrap)).next_step(&state, record, &backup(1)),
            MetadataStep::Leave
        );
    }

    #[test]
    fn given_a_removed_voter_that_waits_when_driving_should_ask_the_target_voters_once_a_second() {
        let driver = driver(2, None);
        let start = Instant::now();
        let asked = |operation_id, nodes: &[u8], millis| {
            driver.target_ask_due(operation_id, nodes, start + Duration::from_millis(millis))
        };
        assert!(asked(20, &[1, 3], 0), "the first pass asks at once");
        assert!(!asked(20, &[1, 3], 100));
        assert!(!asked(20, &[3], 999), "a smaller set waits its turn");
        assert_eq!(
            *driver.target_wait.borrow(),
            Some(TargetWait {
                operation_id: 20,
                nodes: vec![3],
                asked_at: start,
            })
        );
        assert!(asked(20, &[3], 1_000));
        assert!(!asked(20, &[3], 1_900));
        assert!(asked(20, &[3], 2_000));
        assert!(asked(30, &[3], 2_100), "another transition starts anew");
    }

    #[test]
    fn given_a_removed_voter_when_recovering_should_require_the_exact_disk_and_transition() {
        let mut state = cluster(
            BootstrapPhase::Confirmed {
                cut_op: 40,
                target_view: 5,
                confirm_op: 41,
            },
            1 << 31,
        );
        let transition = state.metadata_transitions.get_mut(&20).unwrap();
        let _node = transition.target.members.remove(1);
        let _disk = transition.target.incarnations.remove(1);
        let proof = recorded(&state, 7);
        let returning = driver(7, None);
        assert!(returning.verify_removal_bootstrap(&proof, false));
        assert!(
            returning.verify_removal_bootstrap(&proof, true),
            "a dynamic source names the admitted disk itself"
        );
        let mut foreign = proof.clone();
        foreign.cluster += 1;
        assert!(!returning.verify_removal_bootstrap(&foreign, false));
        let mut newer = proof.clone();
        newer.operation_id += 1;
        assert!(
            !driver(7, Some(newer)).verify_removal_bootstrap(&proof, false),
            "a stale seed cannot roll back a newer record"
        );
        let mut wrong_disk = driver(7, None);
        wrong_disk.storage = StorageIncarnation::from(0x99_u128);
        assert!(!wrong_disk.verify_removal_bootstrap(&proof, false));
        let mut cancelled = proof.clone();
        cancelled.phase = BootstrapPhase::Cancelled;
        assert!(!returning.verify_removal_bootstrap(&cancelled, false));
        assert!(!driver(7, Some(cancelled)).verify_removal_bootstrap(&proof, false));
        let mut authorized = proof.clone();
        authorized.phase = BootstrapPhase::Authorized;
        assert!(
            !returning.verify_removal_bootstrap(&authorized, false),
            "an uncut transition proves no removal"
        );
        let waiting = driver(7, None);
        assert!(waiting.target_ask_due(proof.operation_id, &[0, 31], Instant::now()));
        let cut = MetadataBootstrap {
            phase: BootstrapPhase::Cut {
                cut_op: 40,
                cut_view: 4,
                target_view: 5,
            },
            ..proof.clone()
        };
        let confirmed = MetadataBootstrap {
            phase: BootstrapPhase::Confirmed {
                cut_op: 40,
                target_view: 5,
                confirm_op: 41,
            },
            ..proof.clone()
        };
        assert!(returning.verify_removal_bootstrap(&cut, false));
        assert!(
            !waiting.verify_removal_bootstrap(&cut, false),
            "a cut does not prove that the target can commit without the waiting voter"
        );
        assert!(waiting.verify_removal_bootstrap(&confirmed, false));
        let mut other_node = proof.clone();
        other_node.node = 0;
        assert!(!returning.verify_removal_bootstrap(&other_node, false));
        let mut valid_member = proof;
        valid_member.target = valid_member.source;
        assert!(!returning.verify_removal_bootstrap(&valid_member, false));
    }

    #[test]
    fn given_a_removal_from_the_static_roster_when_recovering_should_fence_only_a_static_disk() {
        let source =
            GroupConfiguration::derived(ReplicaSet::new(&[0, 7, 31]).expect("static roster"));
        let incarnations = [0x10, 0x1F].map(StorageIncarnation::from);
        let target = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&[0, 31]).expect("target"),
            &incarnations,
        )
        .expect("target configuration");
        let proof = MetadataBootstrap {
            cluster: CLUSTER,
            node: 7,
            operation_id: 20,
            source,
            target,
            primary: 0,
            phase: BootstrapPhase::Confirmed {
                cut_op: 23,
                target_view: 1,
                confirm_op: 24,
            },
            directory_revision: 20,
            endpoints: Vec::new(),
        };
        assert!(driver(7, None).verify_removal_bootstrap(&proof, false));
        assert!(
            !driver(7, None).verify_removal_bootstrap(&proof, true),
            "epoch 0 names no admitted disk, so a joined disk in the slot keeps serving"
        );
        let older = MetadataBootstrap {
            operation_id: 30,
            ..proof.clone()
        };
        assert!(
            !driver(7, Some(older)).verify_removal_bootstrap(&proof, false),
            "an old epoch answer cannot replace a later record"
        );
    }

    #[test]
    fn given_a_cancelled_promotion_when_replaying_should_keep_the_source_and_reject_a_stale_cut() {
        let pending = cluster(BootstrapPhase::Authorized, 0);
        let cancelled = cluster(BootstrapPhase::Cancelled, 0);
        let record = &cancelled.metadata_transitions[&20];
        let node = driver(7, Some(recorded(&pending, 7)));
        let MetadataStep::Record(bootstrap) = node.next_step(&cancelled, record, &primary(1))
        else {
            panic!("cancellation must be durable")
        };
        let restored = MetadataBootstrap::decode(&bootstrap.to_bytes()).unwrap();
        assert_eq!(restored.in_force(), restored.source);
        assert_eq!(restored.phase, BootstrapPhase::Cancelled);
        assert!(
            restored
                .verify_terminal(40, 1, record.target_digest(), 4)
                .is_err()
        );
        assert_eq!(
            driver(7, Some(restored)).next_step(&cancelled, record, &primary(1)),
            MetadataStep::Idle
        );
    }

    #[test]
    fn given_a_cancelled_metadata_transition_when_crashing_at_each_persistence_boundary_should_keep_the_source_and_allow_a_new_change()
     {
        let pending = cluster(BootstrapPhase::Authorized, 0);
        let cancelled = cluster(BootstrapPhase::Cancelled, 0);
        let cancelled_record = &cancelled.metadata_transitions[&20];
        let authorized_bootstrap = recorded(&pending, 7);

        // Each boundary is what `metadata.bootstrap` holds when the process
        // restarts after crashing: before persisting Authorized, after
        // persisting Authorized (before or after Cancelled commits), and after
        // persisting Cancelled.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(metadata_bootstrap::METADATA_BOOTSTRAP_FILE);
        for (label, before_crash) in [
            ("before_authorized_persisted", None),
            ("after_authorized_persisted", Some(authorized_bootstrap)),
        ] {
            if let Some(record) = &before_crash {
                std::fs::write(&path, record.to_bytes()).expect("persist pre-crash bootstrap");
            } else if path.exists() {
                std::fs::remove_file(&path).expect("remove pre-crash bootstrap");
            }
            let on_disk = std::fs::read(&path)
                .ok()
                .map(|bytes| MetadataBootstrap::decode(&bytes).expect("decode pre-crash"));
            let restarted = driver(7, on_disk);
            let MetadataStep::Record(persisted) =
                restarted.next_step(&cancelled, cancelled_record, &primary(1))
            else {
                panic!("{label}: restarted driver must persist the cancellation");
            };
            let bytes = persisted.to_bytes();
            assert_eq!(
                u16::from_le_bytes([bytes[4], bytes[5]]),
                3,
                "{label}: cancelled record uses layout 3"
            );
            std::fs::write(&path, &bytes).expect("persist cancelled bootstrap");

            // Crash again after persisting Cancelled: restart reads layout 3,
            // stays on the source configuration, refuses a stale cut, and goes idle.
            let reopened =
                MetadataBootstrap::decode(&std::fs::read(&path).expect("read cancelled"))
                    .expect("decode cancelled");
            assert_eq!(reopened.in_force(), reopened.source, "{label}");
            assert_eq!(reopened.phase, BootstrapPhase::Cancelled, "{label}");
            assert!(
                reopened
                    .verify_terminal(40, 1, cancelled_record.target_digest(), 4)
                    .is_err(),
                "{label}"
            );
            let after_cancel = driver(7, Some(reopened));
            assert_eq!(
                after_cancel.next_step(&cancelled, cancelled_record, &primary(1)),
                MetadataStep::Idle,
                "{label}"
            );

            // A later transition at the same target epoch 2 (operation 25) is
            // accepted and persisted over the cancelled record.
            let mut next_state = cancelled.clone();
            let mut next_record = cancelled_record.clone();
            next_record.operation_id = 25;
            next_record.request_id = 2;
            next_record.phase = BootstrapPhase::Authorized;
            next_record.updated_op = 25;
            assert!(
                next_state
                    .metadata_transitions
                    .insert(25, next_record.clone())
                    .is_none(),
                "{label}"
            );
            let MetadataStep::Record(next_bootstrap) =
                after_cancel.next_step(&next_state, &next_record, &primary(1))
            else {
                panic!("{label}: a new authorization at epoch 2 must persist");
            };
            assert_eq!(next_bootstrap.operation_id, 25, "{label}");
            assert_eq!(next_bootstrap.phase, BootstrapPhase::Authorized, "{label}");
            assert_eq!(
                next_bootstrap.target.epoch(),
                ConfigurationEpoch::from(2),
                "{label}: reauthorized at the same next epoch"
            );
        }
    }

    fn driver(node: u8, recorded: Option<MetadataBootstrap>) -> MetadataTransitionDriver {
        MetadataTransitionDriver::new(
            PathBuf::from("unused"),
            CLUSTER,
            node,
            StorageIncarnation::from(0x10 + u128::from(node)),
            [0, 7, 31]
                .into_iter()
                .map(|slot| BootstrapEndpoint {
                    slot,
                    endpoint: address(slot),
                    storage_incarnation: StorageIncarnation::UNBOUND,
                    certificate: None,
                })
                .collect(),
            recorded,
            PathBuf::from("unused"),
        )
    }

    fn recorded(state: &ClusterState, node: u8) -> MetadataBootstrap {
        let record = state
            .metadata_transitions
            .values()
            .next_back()
            .expect("record");
        match driver(node, None).next_step(state, record, &backup(1)) {
            MetadataStep::Record(bootstrap) => *bootstrap,
            other @ (MetadataStep::Idle
            | MetadataStep::Report(_)
            | MetadataStep::Cut(_)
            | MetadataStep::Enter { .. }
            | MetadataStep::AwaitTarget(_)
            | MetadataStep::Leave) => panic!("expected a record, got {other:?}"),
        }
    }

    fn cluster(phase: BootstrapPhase, staged_nodes: u32) -> ClusterState {
        let incarnations = |nodes: &[u8]| -> Vec<StorageIncarnation> {
            nodes
                .iter()
                .map(|node| StorageIncarnation::from(0x10 + u128::from(*node)))
                .collect()
        };
        ClusterState {
            metadata_transitions: BTreeMap::from([(
                20,
                MetadataTransitionRecord {
                    operation_id: 20,
                    request_id: 1,
                    source: StoredConfiguration {
                        epoch: 1,
                        members: vec![0, 7],
                        incarnations: incarnations(&[0, 7]),
                    },
                    target: StoredConfiguration {
                        epoch: 2,
                        members: vec![0, 7, 31],
                        incarnations: incarnations(&[0, 7, 31]),
                    },
                    primary_node: 31,
                    staged_nodes,
                    phase,
                    created_at_us: 0,
                    updated_op: 20,
                },
            )]),
            ..ClusterState::default()
        }
    }

    const fn backup(epoch: u64) -> LocalGroup {
        LocalGroup {
            role: LocalRole::Backup,
            storage_verified: true,
            view: 4,
            epoch,
            commit_min: 40,
            idle_head: Some(40),
            learners_hold_cut: true,
            entered_nodes: 0,
        }
    }

    const fn primary(epoch: u64) -> LocalGroup {
        LocalGroup {
            role: LocalRole::Primary,
            ..backup(epoch)
        }
    }

    fn address(node: u8) -> iggy_common::ReplicaEndpoint {
        SocketAddr::from(([10, 0, 0, node], 8090))
            .try_into()
            .unwrap()
    }

    #[test]
    fn given_a_missed_confirmed_transition_followed_by_a_cancelled_transition_when_selecting_should_enter_confirmed_first()
     {
        let incarnations = |nodes: &[u8]| {
            nodes
                .iter()
                .map(|node| StorageIncarnation::from(0x10 + u128::from(*node)))
                .collect()
        };
        let confirmed = MetadataTransitionRecord {
            operation_id: 20,
            request_id: 1,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: incarnations(&[0, 1, 2]),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![0, 1, 2, 3],
                incarnations: incarnations(&[0, 1, 2, 3]),
            },
            primary_node: 0,
            staged_nodes: 1 << 3,
            phase: BootstrapPhase::Confirmed {
                cut_op: 10,
                target_view: 1,
                confirm_op: 11,
            },
            created_at_us: 0,
            updated_op: 21,
        };
        let cancelled = MetadataTransitionRecord {
            operation_id: 30,
            request_id: 2,
            source: confirmed.target.clone(),
            target: StoredConfiguration {
                epoch: 2,
                members: vec![0, 1, 2, 3, 4],
                incarnations: incarnations(&[0, 1, 2, 3, 4]),
            },
            primary_node: 0,
            staged_nodes: 0,
            phase: BootstrapPhase::Cancelled,
            created_at_us: 0,
            updated_op: 31,
        };
        let cluster = ClusterState {
            metadata_transitions: BTreeMap::from([(20, confirmed), (30, cancelled)]),
            ..ClusterState::default()
        };
        let driver = MetadataTransitionDriver::new(
            PathBuf::new(),
            1,
            2,
            StorageIncarnation::from(0x12),
            Vec::new(),
            None,
            PathBuf::new(),
        );
        let selected = driver
            .select_transition(&cluster, 0, false)
            .expect("selected transition");
        assert_eq!(
            selected.operation_id, 20,
            "voter behind epoch 1 must select the missed confirmed transition before a later cancelled one"
        );
        // A new learner (node 4) at epoch 0 that was not in transition 20 still falls back to 30.
        let learner = MetadataTransitionDriver::new(
            PathBuf::new(),
            1,
            4,
            StorageIncarnation::from(0x14),
            Vec::new(),
            None,
            PathBuf::new(),
        );
        let learner_selected = learner
            .select_transition(&cluster, 0, false)
            .expect("learner selected transition");
        assert_eq!(learner_selected.operation_id, 30);
    }
}
