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

use super::learners::{SeedDirectory, SharedSeedDirectory};
use crate::join::JOIN_RECORD_FILE;
use crate::shell::ServerShard;
use crate::{metadata_bootstrap, retired_nodes};
use compio::runtime::JoinHandle;
use configs::cluster::ClusterNodeConfig;
use consensus::{
    BootstrapEndpoint, BootstrapPhase, Consensus, GroupConfiguration, MetadataBootstrap,
    MetadataHandle, ReplicaSet, Sequencer as _, VsrConsensus, quorum_replication,
};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::{JoinGrantSecret, ReplicaEndpoint, StorageIncarnation};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::replica::join::{JoinAcceptance, JoinDecision, JoinRequest};
use message_bus::replica::join_handshake::{JoinerCtx, join_seed};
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
    /// Whether a task asks the seeds for removal evidence now.
    removal_round: Cell<bool>,
    /// Verified evidence that the last round found, and the seed that sent it.
    removal_evidence: RefCell<Option<(MetadataBootstrap, ReplicaEndpoint)>>,
    /// The replica endpoint that this node was admitted with.
    admitted_endpoint: Option<ReplicaEndpoint>,
    /// The configured join seeds, asked before the voters that this node knows.
    join_seeds: Vec<ReplicaEndpoint>,
    /// The current voters, as the newest answer of a seed names them.
    seed_directory: SharedSeedDirectory,
    /// Where `retired.nodes` lives.
    system_path: PathBuf,
    /// The disk at each slot when the retired voters were last enforced.
    occupants: RefCell<Option<Vec<(u8, StorageIncarnation)>>>,
    /// The transition whose cut the source primary waits on, and until when.
    cut_wait: Cell<Option<(u64, Instant)>>,
    /// The target voters this removed node waits for before it stops.
    target_wait: RefCell<Option<TargetWait>>,
    /// The transition whose cut this primary holds, and the target voters it
    /// last logged as missing.
    held_cut: Cell<Option<(u64, u32)>>,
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
    pub fn new(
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
            removal_round: Cell::new(false),
            removal_evidence: RefCell::new(None),
            admitted_endpoint: None,
            join_seeds: Vec::new(),
            seed_directory: Rc::default(),
            system_path,
            occupants: RefCell::new(None),
            cut_wait: Cell::new(None),
            target_wait: RefCell::new(None),
            held_cut: Cell::new(None),
        }
    }

    /// Ask `join_seeds` too, and publish the voters that they name in
    /// `seed_directory`.
    #[must_use]
    pub(super) fn with_seeds(
        mut self,
        admitted_endpoint: Option<ReplicaEndpoint>,
        join_seeds: Vec<ReplicaEndpoint>,
        seed_directory: SharedSeedDirectory,
    ) -> Self {
        self.admitted_endpoint = admitted_endpoint;
        self.join_seeds = join_seeds;
        self.seed_directory = seed_directory;
        self
    }

    async fn drive(
        self: &Rc<Self>,
        shard: &ServerShard,
        formation: &[ClusterNodeConfig],
        shutdown: &Arc<AtomicBool>,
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
            let target_check = matches!(step, MetadataStep::Cut(_)).then(|| {
                (
                    record.target.members.clone(),
                    record.primary_node,
                    cluster.maintained_nodes(),
                )
            });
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
                if !self.report_due(operation_id, &report, now) {
                    return false;
                }
                if let Some(target) = target_check
                    && !self.cut_target_ready(shard, operation_id, target).await
                {
                    return false;
                }
                submit_cut(metadata, &report, operation_id).await;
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
                    let mut removed = source.nodes().to_vec();
                    removed.retain(|node| target.member(*node).is_none());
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

    /// Whether the next voter group of `operation_id` can take its cut now:
    /// `members` with first primary `primary_node`, of which `maintained` are
    /// in a maintenance window. Logs each new set of missing voters once.
    async fn cut_target_ready<B, J, S, M, T, SB>(
        &self,
        shard: &IggyShard<B, J, S, M, T, SB>,
        operation_id: u64,
        (members, primary_node, maintained): (Vec<u8>, u8, u32),
    ) -> bool
    where
        B: MessageBus + Clone + 'static,
        J: JournalHandle,
        J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
        SB: SuperblockStore,
    {
        let Some(voters) = shard.probe_metadata_target_voters(&members).await else {
            return false;
        };
        let Err(error) = metadata_target_quorum_check(&members, primary_node, voters) else {
            self.held_cut.set(None);
            return true;
        };
        if self.should_log_held_cut(operation_id, error.unavailable_nodes()) {
            let maintained_members: Vec<u8> = error
                .missing_members
                .iter()
                .copied()
                .filter(|node| maintained & node_mask(&[*node]) != 0)
                .collect();
            warn!(
                operation_id,
                %error,
                ?maintained_members,
                "holding metadata cut for transition {operation_id}: target quorum unavailable. Missing voters in a maintenance window: {maintained_members:?}"
            );
        }
        false
    }

    /// Whether the cut of `operation_id` misses other voters than those last
    /// logged, so the primary names a lasting shortfall once and not on
    /// every report.
    fn should_log_held_cut(&self, operation_id: u64, missing: u32) -> bool {
        self.held_cut.replace(Some((operation_id, missing))) != Some((operation_id, missing))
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
    /// target voters close their links to it once they confirmed. So does a
    /// learner that hears no voter: all that it knows may have left meanwhile,
    /// and its links refuse a voter that was admitted while it was down.
    async fn probe_removal_if_unsettled(
        self: &Rc<Self>,
        shard: &ServerShard,
        formation: &[ClusterNodeConfig],
        shutdown: &Arc<AtomicBool>,
    ) {
        let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
            return;
        };
        let settled = if consensus.is_learner() {
            self.hears_a_voter(&shard.bus, &consensus.members())
        } else {
            consensus.is_normal()
        };
        if self.target_wait.borrow().is_none() && settled {
            self.last_removal_probe.set(None);
            self.unsettled_probes.set(0);
            let _: Option<_> = self.removal_evidence.take();
            return;
        }
        let admitted = self.system_path.join(JOIN_RECORD_FILE).exists();
        // Only this loop writes the bootstrap record, so the round hands its
        // evidence over, and the record may have moved on since.
        if let Some((bootstrap, peer)) = self.removal_evidence.take()
            && self.verify_removal_bootstrap(&bootstrap, admitted)
            && self
                .persist_verified_removal(bootstrap, formation, &peer, shutdown)
                .await
        {
            return;
        }
        if self.removal_round.get() {
            return;
        }
        let now = shard.bus.monotonic_now();
        match self.last_removal_probe.get() {
            Some(at) if now.saturating_duration_since(at) < REMOVAL_PROBE_INTERVAL => return,
            // The links of a learner that just started are still forming.
            None if consensus.is_learner() => {
                self.last_removal_probe.set(Some(now));
                return;
            }
            Some(_) | None => self.last_removal_probe.set(Some(now)),
        }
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
            .or_else(|| self.admitted_endpoint.clone())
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
        shard
            .bus
            .track_background(self.start_removal_round(joiner_ctx, request, admitted, shutdown));
    }

    fn hears_a_voter(&self, bus: &IggyMessageBus, members: &ReplicaSet) -> bool {
        let known = self.seed_directory.borrow();
        let named = known.iter().flat_map(|directory| &directory.voters);
        members
            .nodes()
            .iter()
            .copied()
            .chain(named.map(|voter| voter.slot))
            .any(|node| bus.replica_is_up(node))
    }

    /// Ask each seed in turn for removal evidence or the current voters in a
    /// task of its own. A seed that does not answer takes
    /// [`REMOVAL_PROBE_TIMEOUT`], and the driver keeps acting on the transition
    /// meanwhile.
    fn start_removal_round(
        self: &Rc<Self>,
        joiner: JoinerCtx,
        request: JoinRequest,
        admitted: bool,
        shutdown: &Arc<AtomicBool>,
    ) -> JoinHandle<()> {
        self.removal_round.set(true);
        let driver = Rc::clone(self);
        let shutdown = Arc::clone(shutdown);
        compio::runtime::spawn(async move {
            let mut found_voters = false;
            for peer in driver.seeds() {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
                match join_seed(&peer, &joiner, &request, REMOVAL_PROBE_TIMEOUT).await {
                    Ok(JoinDecision::Removed(bytes)) => {
                        if let Ok(bootstrap) = MetadataBootstrap::decode(&bytes)
                            && driver.verify_removal_bootstrap(&bootstrap, admitted)
                        {
                            let _: Option<_> =
                                driver.removal_evidence.replace(Some((bootstrap, peer)));
                            break;
                        }
                    }
                    Ok(JoinDecision::Accepted(answer)) => {
                        found_voters |= driver.note_current_voters(&answer, &peer);
                    }
                    Ok(JoinDecision::Pending | JoinDecision::Refused(_)) | Err(_) => {}
                }
            }
            if !found_voters && driver.removal_evidence.borrow().is_none() {
                driver.count_unanswered_round();
            }
            driver.removal_round.set(false);
        })
    }

    /// Keep the voters that `seed` named, `false` when they are not newer than
    /// the ones that this node knows from a seed already.
    fn note_current_voters(&self, answer: &JoinAcceptance, seed: &ReplicaEndpoint) -> bool {
        let Some(directory) = SeedDirectory::from_answer(answer) else {
            return false;
        };
        let mut known = self.seed_directory.borrow_mut();
        if known
            .as_ref()
            .is_some_and(|known| known.revision >= directory.revision)
        {
            return false;
        }
        info!(
            node = self.node,
            %seed,
            revision = directory.revision,
            voters = ?directory.voters.iter().map(|voter| voter.slot).collect::<Vec<_>>(),
            "Node {} hears none of the metadata voters it knows. Seed {seed} named the current ones at membership revision {}",
            self.node,
            directory.revision
        );
        *known = Some(directory);
        true
    }

    /// Name what an unsettled node lacks once enough rounds found no evidence.
    fn count_unanswered_round(&self) {
        if self.last_removal_probe.get().is_none() {
            return;
        }
        let probes = self.unsettled_probes.get().saturating_add(1);
        self.unsettled_probes.set(probes);
        if probes != MISSING_EVIDENCE_PROBES {
            return;
        }
        if let Some(TargetWait { nodes, .. }) = self.target_wait.borrow().as_ref() {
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
                "Node {} is still unsettled after {probes} probes. No seed named voters that it can reach or a confirmed voter change that removed disk {} at slot {}. It waits until a seed does or until a quorum that names this disk returns. If every member it knows left, list a running one in cluster.join.seeds and restart it.",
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
        peer: &ReplicaEndpoint,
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

    fn seeds(&self) -> Vec<ReplicaEndpoint> {
        let mut seeds = self.join_seeds.clone();
        let recorded = self.recorded.borrow();
        let known = recorded.iter().flat_map(|recorded| &recorded.endpoints);
        for peer in self.static_endpoints.iter().chain(known) {
            if peer.slot != self.node && !seeds.contains(&peer.endpoint) {
                seeds.push(peer.endpoint.clone());
            }
        }
        seeds
    }

    /// Whether `bootstrap` proves that this disk left the metadata group.
    /// `admitted` tells that this disk joined through an admission. Only a
    /// confirmed change counts, which a commit quorum of the target made after
    /// it entered. Until then this disk may hold the only durable copy of the
    /// cut, and a recorded removal refuses its next boot.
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
            && matches!(bootstrap.phase, BootstrapPhase::Confirmed { .. })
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
                    record.is_cut()
                        && record.target.epoch > local_epoch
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
        let voters = &record.target.members;
        let awaited: Vec<u8> = voters
            .iter()
            .copied()
            .filter(|node| local.entered_nodes & node_mask(&[*node]) == 0)
            .collect();
        let required = quorum_replication(u8::try_from(voters.len()).unwrap_or(u8::MAX));
        (voters.len() - awaited.len() < required).then_some(awaited)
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
    let driver = Rc::new(driver);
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

async fn submit_cut<B, J, S, M, SB>(
    metadata: &IggyMetadata<VsrConsensus<B>, J, S, M, SB>,
    report: &ReportClusterTransitionRequest,
    operation_id: u64,
) where
    B: MessageBus + Clone + 'static,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    SB: SuperblockStore,
{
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

#[cfg(test)]
mod tests {
    use super::*;
    use consensus::{ConfigurationEpoch, ReplicaSet};
    use message_bus::DirectoryPeer;
    use message_bus::replica::auth::{HeartbeatTimings, IDENTITY_LEN, ReplicaAuth};
    use message_bus::replica::join::{DirectoryMember, JoinVoters};
    use metadata::stm::cluster::StoredConfiguration;
    use std::collections::BTreeMap;
    use std::net::{SocketAddr, TcpListener};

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
        for driver in [&returning, &waiting] {
            assert!(
                !driver.verify_removal_bootstrap(&cut, false),
                "a cut does not prove that the target can commit without this voter"
            );
            assert!(driver.verify_removal_bootstrap(&confirmed, false));
        }
        let mut other_node = proof.clone();
        other_node.node = 0;
        assert!(!returning.verify_removal_bootstrap(&other_node, false));
        let mut valid_member = proof;
        valid_member.target = valid_member.source;
        assert!(!returning.verify_removal_bootstrap(&valid_member, false));
    }

    #[test]
    fn given_the_answers_of_seeds_when_noting_the_voters_should_keep_the_newest_and_skip_the_roster()
     {
        let voter = |slot: u8, incarnation: u128| DirectoryPeer {
            slot,
            endpoint: address(slot),
            certificate: None,
            storage_incarnation: StorageIncarnation::from(incarnation),
        };
        let answer = |revision| JoinAcceptance {
            configuration: Some(JoinVoters {
                released_slots: 0b10,
                formation: Vec::new(),
                epoch: 5,
                members: vec![voter(0, 10), voter(4, 14)],
            }),
            slot: 7,
            endpoint: address(7),
            directory_revision: revision,
            members: vec![DirectoryMember {
                slot: 0,
                storage_incarnation: StorageIncarnation::UNBOUND,
                endpoint: address(0),
            }],
        };
        let mut driver = driver(7, None);
        driver.join_seeds = vec![address(4)];
        driver.static_endpoints = (0..2)
            .map(|slot| BootstrapEndpoint {
                slot,
                endpoint: address(slot),
                storage_incarnation: StorageIncarnation::UNBOUND,
                certificate: None,
            })
            .collect();
        assert_eq!(driver.seeds(), [address(4), address(0), address(1)]);

        let mut static_roster = answer(60);
        static_roster.configuration = None;
        assert!(!driver.note_current_voters(&static_roster, &address(4)));
        assert!(driver.note_current_voters(&answer(40), &address(4)));
        assert!(!driver.note_current_voters(&answer(40), &address(0)));
        assert!(!driver.note_current_voters(&answer(39), &address(0)));
        assert_eq!(
            *driver.seed_directory.borrow(),
            SeedDirectory::from_answer(&answer(40))
        );
        assert_eq!(
            driver
                .seed_directory
                .borrow()
                .as_ref()
                .map(|directory| directory.voters.clone()),
            Some(vec![voter(4, 14)])
        );
    }

    #[compio::test]
    async fn given_a_seed_that_never_answers_when_probing_should_run_one_round_in_the_background() {
        let silent = TcpListener::bind("127.0.0.1:0").expect("a silent seed");
        let mut driver = driver(7, None);
        driver.static_endpoints = vec![BootstrapEndpoint {
            slot: 0,
            endpoint: silent
                .local_addr()
                .expect("its address")
                .try_into()
                .expect("a replica endpoint"),
            storage_incarnation: StorageIncarnation::UNBOUND,
            certificate: None,
        }];
        let driver = Rc::new(driver);
        driver.last_removal_probe.set(Some(Instant::now()));
        let joiner = JoinerCtx {
            cluster_id: CLUSTER,
            binary_identity: [0; IDENTITY_LEN],
            compatible_releases: Rc::from([]),
            heartbeat: HeartbeatTimings::default(),
            auth: Rc::new(ReplicaAuth::new(b"secret")),
            tls: None,
        };
        let request = JoinRequest {
            operation_id: 0,
            slot: 7,
            secret: JoinGrantSecret::from([0u8; 32]),
            storage_incarnation: driver.storage,
            endpoint: address(7),
        };

        let round =
            driver.start_removal_round(joiner, request, false, &Arc::new(AtomicBool::new(false)));
        compio::time::sleep(Duration::from_millis(20)).await;

        assert!(driver.removal_round.get(), "the seed did not answer yet");
        assert_eq!(driver.unsettled_probes.get(), 0);
        drop(silent);
        round.await.expect("the round ends");
        assert!(!driver.removal_round.get());
        assert_eq!(driver.unsettled_probes.get(), 1);
        assert!(driver.removal_evidence.borrow().is_none());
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

    #[test]
    fn given_a_held_cut_when_the_same_voters_stay_missing_should_log_them_once() {
        let node = driver(0, None);
        assert!(node.should_log_held_cut(20, 1 << 7));
        assert!(!node.should_log_held_cut(20, 1 << 7), "the same voters");
        assert!(
            node.should_log_held_cut(20, 1 << 7 | 1 << 31),
            "another voter"
        );
        assert!(
            node.should_log_held_cut(21, 1 << 7 | 1 << 31),
            "another transition"
        );
        node.held_cut.set(None);
        assert!(
            node.should_log_held_cut(21, 1 << 7 | 1 << 31),
            "missing again after a cut check passed"
        );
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
