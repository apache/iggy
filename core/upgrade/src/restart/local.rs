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
    BackupCopy, BackupRecord, BackupSettings, Canary, CanaryLedger, CoordinatedPlan, IdentityProof,
    Ledger, LedgerEntry, PinnedBuild, PlannedSlot, RecoveryRecord, RehearsalReport, RestartError,
    RestartExecutor, RestoreOutcome, StartReport, recovery_point, recovery_record_path,
};
use crate::assessment::{
    DeploymentObservation, SlotHealth, SlotObservation, SlotRole, VolumeCapacity,
};
use crate::cluster_control::{ClusterEndpoint, Credentials};
use crate::ids::{ClusterLifetime, Digest, MetadataPosition, NodeSlot, PlanGeneration};
use crate::selection::{
    self, FileSelectors, Reconciliation, Selection, SelectionError, SlotSelection,
    read_root_identity,
};
use crate::staging::{self, StagingError, StagingRequest};
use crate::supervisor::{
    ExecutorError, ExecutorRefusal, ProcessIdentity, ProcessState, SlotLaunch, StopReport,
    Supervisor, SupervisorError,
};
use async_trait::async_trait;
use iggy::prelude::{
    Client, Consumer, Identifier, IdentityInfo, IggyError, MessageClient, PollOptions,
    PollingStrategy, TcpClient, TcpClientConfig, UserClient,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::{self, File};
use std::io;
use std::ops::ControlFlow;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const DATA_PATH_VARIABLE: &str = "IGGY_PATH";
const CONFIG_PATH_VARIABLE: &str = "IGGY_CONFIG_PATH";
const PREFLIGHT_FLAG: &str = "--storage-preflight";
const WIRE_LOG_FIELD: &str = "replica_wire_revision=";
const APPLIED_OP: &str = "applied op ";
const CHECKPOINT_OP: &str = "checkpoint op ";
const LOGIN_PATH: &str = "/users/login";
const STATS_PATH: &str = "/stats";
const POLL_PAGE: u32 = 1000;
const ESCAPE: char = '\u{1b}';

/// What the local executor of a coordinated plan needs.
#[derive(Debug, Clone)]
pub struct RestartSettings {
    /// The launch of every slot with its current build.
    pub launches: Vec<SlotLaunch>,
    /// The client endpoints of every slot.
    pub endpoints: Vec<ClusterEndpoint>,
    /// The credentials of the canary reads and the node evidence.
    pub credentials: Credentials,
    /// How long a process may take to exit after the graceful signal.
    pub grace: Duration,
    /// How often a wait polls.
    pub poll_interval: Duration,
    /// How long a started set may take to serve.
    pub boot_budget: Duration,
}

/// The coordinated executor of local processes, volumes and selectors.
#[derive(Debug)]
pub struct LocalRestartExecutor {
    settings: RestartSettings,
    control: Supervisor,
    builds: BTreeMap<(Digest, Option<PathBuf>), Supervisor>,
    http: reqwest::Client,
}

#[derive(Serialize)]
struct Login<'credentials> {
    username: &'credentials str,
    password: &'credentials str,
}

#[derive(Deserialize)]
struct ProcessStats {
    process_id: u32,
}

/// A set of clones of the backup, booted with one build.
struct CloneSet {
    supervisor: Supervisor,
    root: PathBuf,
}

impl LocalRestartExecutor {
    /// An executor over the launches of `settings`.
    ///
    /// # Errors
    /// Returns the supervisor refusal of the launches.
    pub fn new(settings: RestartSettings) -> Result<Self, SupervisorError> {
        let control = Supervisor::new(settings.launches.clone())?;
        Ok(Self {
            settings,
            control,
            builds: BTreeMap::new(),
            http: reqwest::Client::new(),
        })
    }

    /// The supervisor of the current launches.
    #[must_use]
    pub const fn supervisor(&self) -> &Supervisor {
        &self.control
    }

    /// The digest of the configuration `slot` launches with under `build`.
    ///
    /// # Errors
    /// Returns the failure to read the configuration file.
    pub fn configuration_digest(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
    ) -> Result<Digest, SupervisorError> {
        self.supervisor_for(build)?.configuration_digest(slot)
    }

    /// Every slot as it runs now under `source`, with the configuration digests of both builds.
    ///
    /// # Errors
    /// Returns the disk identity failure, or [`RestartError::ForeignBuild`]
    /// when a slot runs another executable.
    pub fn planned_slots(
        &mut self,
        source: &PinnedBuild,
        target: &PinnedBuild,
    ) -> Result<BTreeMap<NodeSlot, PlannedSlot>, RestartError> {
        let mut slots = BTreeMap::new();
        for launch in self.settings.launches.clone() {
            let occupants = self.control.occupants(launch.slot)?;
            if let Some(foreign) = occupants
                .iter()
                .find(|occupant| occupant.executable != source.digest)
            {
                return Err(RestartError::ForeignBuild {
                    slot: launch.slot,
                    pid: foreign.pid.0,
                });
            }
            let planned = PlannedSlot {
                root: read_root_identity(&launch.data_directory)?,
                process: occupants.first().copied(),
                source_configuration: self.configuration_digest(launch.slot, source)?,
                target_configuration: self.configuration_digest(launch.slot, target)?,
                data_directory: launch.data_directory,
            };
            let _: Option<PlannedSlot> = slots.insert(launch.slot, planned);
        }
        Ok(slots)
    }

    /// The deployment as a coordinated plan sees it: one build on every slot,
    /// a slot ready when its node answers from the process found on its disk,
    /// and the space the backup and the rehearsal need.
    ///
    /// # Errors
    /// Returns the failure to measure a tree or a volume.
    pub async fn observe(
        &self,
        lifetime: ClusterLifetime,
        slots: &BTreeMap<NodeSlot, PlannedSlot>,
        source: &PinnedBuild,
        backup: &BackupSettings,
    ) -> Result<DeploymentObservation, RestartError> {
        let mut observed = Vec::with_capacity(slots.len());
        let mut bytes = 0_u64;
        for (slot, planned) in slots {
            bytes = bytes.saturating_add(staging::tree_bytes(&planned.data_directory)?);
            let endpoint = self
                .settings
                .endpoints
                .iter()
                .find(|endpoint| endpoint.slot == *slot)
                .and_then(|endpoint| endpoint.http.clone());
            let answering = match (planned.process, endpoint) {
                (Some(process), Some(endpoint)) => self
                    .process_id(&endpoint)
                    .await
                    .is_ok_and(|pid| pid == process.pid.0),
                (Some(_) | None, _) => false,
            };
            observed.push(SlotObservation {
                slot: *slot,
                disk: planned.root.disk,
                release: source.identity.key.clone(),
                executable: planned
                    .process
                    .map_or(source.digest, |process| process.executable),
                configuration: planned.source_configuration,
                role: SlotRole::Voter,
                rack: None,
                health: if answering {
                    SlotHealth::Ready
                } else {
                    SlotHealth::Unreachable
                },
            });
        }
        for store in &backup.object_stores {
            bytes = bytes.saturating_add(staging::tree_bytes(store)?);
        }
        let mut volumes = Vec::with_capacity(2);
        for (root, required) in [
            (&backup.root, bytes),
            (
                &backup.rehearsal,
                bytes.saturating_add(
                    backup
                        .growth_allowance
                        .saturating_mul(u64::try_from(slots.len()).unwrap_or(u64::MAX)),
                ),
            ),
        ] {
            fs::create_dir_all(root).map_err(|error| RestartError::Io {
                path: root.clone(),
                source: error,
            })?;
            volumes.push(VolumeCapacity {
                volume: root.display().to_string(),
                available: fs2::available_space(root).map_err(|error| RestartError::Io {
                    path: root.clone(),
                    source: error,
                })?,
                required,
                reserve: backup.reserve,
            });
        }
        Ok(DeploymentObservation {
            lifetime,
            slots: observed,
            groups: Vec::new(),
            pending_operations: Vec::new(),
            volumes,
            recovery_point: None,
        })
    }

    fn supervisor_for(&mut self, build: &PinnedBuild) -> Result<&mut Supervisor, SupervisorError> {
        match self
            .builds
            .entry((build.digest, build.configuration.clone()))
        {
            Entry::Occupied(occupied) => Ok(occupied.into_mut()),
            Entry::Vacant(vacant) => Ok(vacant.insert(Supervisor::new(launches_for(
                &self.settings.launches,
                build,
            ))?)),
        }
    }

    /// Clone the backup below `root`, preflight every clone with `build` and start it.
    fn boot_clones(
        &self,
        build: &PinnedBuild,
        backup: &BackupRecord,
        root: &Path,
        reserve: u64,
    ) -> Result<
        (
            CloneSet,
            BTreeMap<NodeSlot, ProcessIdentity>,
            MetadataPosition,
        ),
        ExecutorError,
    > {
        let launches = clone_launches(&self.settings.launches, build, root);
        fs::create_dir_all(root).map_err(|error| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("cannot create {}: {error}", root.display()),
            )
        })?;
        let mut supervisor = Supervisor::new(launches.clone())?;
        let mut metadata = MetadataPosition(0);
        for launch in &launches {
            let copy = backup.slots.get(&launch.slot).ok_or_else(|| {
                refused(
                    ExecutorRefusal::Unavailable,
                    format!("the backup has no copy of {}", launch.slot),
                )
            })?;
            let _: staging::StagedTree = staging::stage(
                &StagingRequest {
                    source: copy.generation.clone(),
                    generation: launch.data_directory.clone(),
                    reserve,
                    quota: None,
                },
                |_| ControlFlow::Continue(()),
            )?;
            metadata = metadata.max(metadata_position(&run_preflight(launch)?));
        }
        let mut processes = BTreeMap::new();
        for launch in &launches {
            let process = supervisor.start(launch.slot, &build.executable, build.digest)?;
            let _: Option<ProcessIdentity> = processes.insert(launch.slot, process);
        }
        Ok((
            CloneSet {
                supervisor,
                root: root.to_path_buf(),
            },
            processes,
            metadata,
        ))
    }

    /// Wait until every process serves, logged the build's wire revision and
    /// the canaries read the same twice, or exactly `expected`.
    async fn await_set(
        &self,
        supervisor: &mut Supervisor,
        launches: &[SlotLaunch],
        build: &PinnedBuild,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        canaries: &[Canary],
        expected: Option<&Ledger>,
    ) -> Result<Ledger, ExecutorError> {
        let deadline = Instant::now() + self.settings.boot_budget;
        let wire = build.identity.key.wire.0;
        let mut previous: Option<Ledger> = None;
        let mut last_failure = String::from("nothing was observed");
        loop {
            match self
                .observe_set(supervisor, launches, wire, processes, canaries)
                .await
            {
                Ok(ledger) => match expected {
                    Some(expected) if ledger == *expected => return Ok(ledger),
                    Some(expected) => {
                        last_failure = format!(
                            "the canaries served {} messages, the cutoff holds {}",
                            message_count(&ledger),
                            message_count(expected)
                        );
                    }
                    None if previous.as_ref() == Some(&ledger) => return Ok(ledger),
                    None => previous = Some(ledger),
                },
                Err(Observation::Fatal(detail)) => {
                    return Err(refused(ExecutorRefusal::StartFailed, detail));
                }
                Err(Observation::Pending(detail)) => last_failure = detail,
            }
            if Instant::now() >= deadline {
                return Err(refused(ExecutorRefusal::StartFailed, last_failure));
            }
            sleep(self.settings.poll_interval).await;
        }
    }

    async fn observe_set(
        &self,
        supervisor: &mut Supervisor,
        launches: &[SlotLaunch],
        wire: u32,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        canaries: &[Canary],
    ) -> Result<Ledger, Observation> {
        for (slot, process) in processes {
            if supervisor
                .probe(process)
                .map_err(|error| Observation::Fatal(error.to_string()))?
                == ProcessState::Exited
            {
                return Err(Observation::Fatal(format!(
                    "process {} of {slot} exited after its start",
                    process.pid.0
                )));
            }
            let launch = launches
                .iter()
                .find(|launch| launch.slot == *slot)
                .ok_or_else(|| Observation::Fatal(format!("{slot} has no launch")))?;
            match logged_wire(&launch.log_file) {
                Some(logged) if logged == wire => {}
                Some(logged) => {
                    return Err(Observation::Fatal(format!(
                        "{slot} logged replica wire revision {logged}, the build declares {wire}"
                    )));
                }
                None => {
                    return Err(Observation::Pending(format!(
                        "{slot} logged no replica wire revision yet"
                    )));
                }
            }
            let endpoint = self
                .settings
                .endpoints
                .iter()
                .find(|endpoint| endpoint.slot == *slot)
                .and_then(|endpoint| endpoint.http.clone())
                .ok_or_else(|| Observation::Fatal(format!("{slot} has no HTTP address")))?;
            match self.process_id(&endpoint).await {
                Ok(pid) if pid == process.pid.0 => {}
                Ok(pid) => {
                    return Err(Observation::Fatal(format!(
                        "{slot} answered from process {pid}, not the started {}",
                        process.pid.0
                    )));
                }
                Err(detail) => {
                    return Err(Observation::Pending(format!(
                        "{slot} served no stats: {detail}"
                    )));
                }
            }
        }
        self.read_ledger(canaries)
            .await
            .map_err(Observation::Pending)
    }

    async fn process_id(&self, base: &str) -> Result<u32, String> {
        let identity: IdentityInfo = self
            .http
            .post(format!("{base}{LOGIN_PATH}"))
            .json(&Login {
                username: &self.settings.credentials.username,
                password: self.settings.credentials.password(),
            })
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| error.to_string())?
            .json()
            .await
            .map_err(|error| error.to_string())?;
        let token = identity
            .access_token
            .map(|token| token.token)
            .ok_or_else(|| "the login returned no token".to_owned())?;
        let stats: ProcessStats = self
            .http
            .get(format!("{base}{STATS_PATH}"))
            .bearer_auth(token)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| error.to_string())?
            .json()
            .await
            .map_err(|error| error.to_string())?;
        Ok(stats.process_id)
    }

    /// The longest history of every canary any node serves.
    async fn read_ledger(&self, canaries: &[Canary]) -> Result<Ledger, String> {
        let mut longest: Vec<Option<Vec<LedgerEntry>>> = vec![None; canaries.len()];
        let mut failures = Vec::new();
        for endpoint in &self.settings.endpoints {
            match self.read_from(endpoint, canaries).await {
                Ok(histories) => {
                    for (best, history) in longest.iter_mut().zip(histories) {
                        if best.as_ref().is_none_or(|best| best.len() < history.len()) {
                            *best = Some(history);
                        }
                    }
                }
                Err(error) => failures.push(format!("{}: {error}", endpoint.slot)),
            }
        }
        let partitions = canaries
            .iter()
            .zip(longest)
            .map(|(canary, entries)| {
                entries
                    .map(|entries| CanaryLedger {
                        canary: canary.clone(),
                        entries,
                    })
                    .ok_or_else(|| format!("no node served {canary}: {}", failures.join(", ")))
            })
            .collect::<Result<Vec<_>, String>>()?;
        if canaries.is_empty() && failures.len() == self.settings.endpoints.len() {
            return Err(format!(
                "no node accepted a client: {}",
                failures.join(", ")
            ));
        }
        Ok(Ledger { partitions })
    }

    async fn read_from(
        &self,
        endpoint: &ClusterEndpoint,
        canaries: &[Canary],
    ) -> Result<Vec<Vec<LedgerEntry>>, IggyError> {
        let client = TcpClient::create(Arc::new(TcpClientConfig {
            server_address: endpoint.tcp.clone(),
            ..TcpClientConfig::default()
        }))?;
        client.connect().await?;
        let _: IdentityInfo = client
            .login_user(
                &self.settings.credentials.username,
                self.settings.credentials.password(),
            )
            .await?;
        let mut histories = Vec::with_capacity(canaries.len());
        for canary in canaries {
            let stream = Identifier::named(&canary.stream)?;
            let topic = Identifier::named(&canary.topic)?;
            let mut entries = Vec::new();
            loop {
                let next = entries
                    .last()
                    .map_or(0, |entry: &LedgerEntry| entry.offset + 1);
                let polled = client
                    .poll_messages(
                        &stream,
                        &topic,
                        canary.partition,
                        &Consumer::default(),
                        &PollingStrategy::offset(next),
                        PollOptions {
                            count: POLL_PAGE,
                            ..PollOptions::default()
                        },
                    )
                    .await?;
                if polled.messages.is_empty() {
                    break;
                }
                entries.extend(polled.messages.iter().map(|message| {
                    let mut hasher = blake3::Hasher::new();
                    let length = u64::try_from(message.payload.len()).unwrap_or(u64::MAX);
                    let _: &mut blake3::Hasher = hasher.update(&length.to_le_bytes());
                    let _: &mut blake3::Hasher = hasher.update(&message.payload);
                    if let Some(headers) = &message.user_headers {
                        let _: &mut blake3::Hasher = hasher.update(headers);
                    }
                    LedgerEntry {
                        offset: message.header.offset,
                        digest: Digest(*hasher.finalize().as_bytes()),
                    }
                }));
            }
            histories.push(entries);
        }
        if let Err(error) = client.disconnect().await {
            tracing::debug!("The canary client did not disconnect cleanly: {error}");
        }
        Ok(histories)
    }

    fn stop_clones(&self, clones: &mut CloneSet) -> Result<(), ExecutorError> {
        let grace = self.settings.grace;
        let slots: Vec<NodeSlot> = clones.supervisor.slots().collect();
        for slot in slots {
            for occupant in clones.supervisor.occupants(slot)? {
                let _: StopReport = clones.supervisor.stop(&occupant, grace)?;
            }
        }
        Ok(())
    }

    /// Stop whatever an interrupted rehearsal left running under `root` and remove it.
    fn clear_rehearsal(&self, root: &Path, build: &PinnedBuild) -> Result<(), ExecutorError> {
        if !root.exists() {
            return Ok(());
        }
        let mut leftovers = CloneSet {
            supervisor: Supervisor::new(clone_launches(&self.settings.launches, build, root))?,
            root: root.to_path_buf(),
        };
        self.stop_clones(&mut leftovers)?;
        fs::remove_dir_all(&leftovers.root).map_err(|error| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("cannot remove {}: {error}", leftovers.root.display()),
            )
        })
    }
}

#[async_trait]
impl RestartExecutor for LocalRestartExecutor {
    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        Ok(self.control.occupants(slot)?)
    }

    async fn stop(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        Ok(self.control.stop(process, self.settings.grace)?)
    }

    async fn sample(&mut self, canaries: &[Canary]) -> Result<Ledger, ExecutorError> {
        self.read_ledger(canaries)
            .await
            .map_err(ExecutorError::Uncertain)
    }

    async fn back_up(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<BackupRecord, ExecutorError> {
        let root = plan.backup.root.join(format!("g{}", generation.0));
        fs::create_dir_all(&root).map_err(|error| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("cannot create {}: {error}", root.display()),
            )
        })?;
        let mut slots = BTreeMap::new();
        for (slot, planned) in &plan.slots {
            let held = self.control.volume_holders(*slot)?;
            if !held.is_empty() {
                return Err(refused(
                    ExecutorRefusal::VolumeHeld,
                    format!("{slot} is still in use, a backup needs every slot stopped"),
                ));
            }
            let copy = back_up_tree(
                &planned.data_directory,
                &root.join(format!("node-{}", slot.0)),
                plan.backup.reserve,
            )?;
            let _: Option<BackupCopy> = slots.insert(*slot, copy);
        }
        let mut object_stores = Vec::with_capacity(plan.backup.object_stores.len());
        for (index, store) in plan.backup.object_stores.iter().enumerate() {
            object_stores.push(back_up_tree(
                store,
                &root.join(format!("object-store-{index}")),
                plan.backup.reserve,
            )?);
        }
        let point = recovery_point(&slots, &object_stores);
        tracing::info!(
            generation = generation.0,
            "The coordinated backup of {generation} is recovery point {point}."
        );
        Ok(BackupRecord {
            recovery_point: point,
            slots,
            object_stores,
        })
    }

    async fn rehearse(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
        backup: &BackupRecord,
        floor: &Ledger,
    ) -> Result<RehearsalReport, ExecutorError> {
        let root = plan.backup.rehearsal.join(format!("g{}", generation.0));
        let source_root = root.join("source");
        let target_root = root.join("target");
        self.clear_rehearsal(&source_root, &plan.source)?;
        self.clear_rehearsal(&target_root, &plan.target)?;

        let (mut source_set, source_processes, metadata) =
            self.boot_clones(&plan.source, backup, &source_root, plan.backup.reserve)?;
        let source_launches = clone_launches(&self.settings.launches, &plan.source, &source_root);
        let cutoff = self
            .await_set(
                &mut source_set.supervisor,
                &source_launches,
                &plan.source,
                &source_processes,
                &plan.canaries,
                None,
            )
            .await;
        self.stop_clones(&mut source_set)?;
        self.clear_rehearsal(&source_root, &plan.source)?;
        let cutoff = cutoff?;
        if !cutoff.covers(floor) {
            return Err(refused(
                ExecutorRefusal::StartFailed,
                "the source build serves fewer messages from the backup than before the stop"
                    .to_owned(),
            ));
        }

        let (mut target_set, target_processes, _) =
            self.boot_clones(&plan.target, backup, &target_root, plan.backup.reserve)?;
        let target_launches = clone_launches(&self.settings.launches, &plan.target, &target_root);
        let served = self
            .await_set(
                &mut target_set.supervisor,
                &target_launches,
                &plan.target,
                &target_processes,
                &plan.canaries,
                Some(&cutoff),
            )
            .await;
        self.stop_clones(&mut target_set)?;
        let mut growth = 0;
        for launch in &target_launches {
            let before = backup.slots.get(&launch.slot).map_or(0, |copy| copy.bytes);
            let after = staging::tree_bytes(&launch.data_directory)?;
            growth = growth.max(after.saturating_sub(before));
        }
        self.clear_rehearsal(&target_root, &plan.target)?;
        let _: Ledger = served?;
        if growth > plan.backup.growth_allowance {
            return Err(refused(
                ExecutorRefusal::StartFailed,
                format!(
                    "a clone grew by {growth} bytes on the target, the allowance is {}",
                    plan.backup.growth_allowance
                ),
            ));
        }
        verify_originals(plan, backup)?;
        let record = RecoveryRecord {
            generation,
            backup: backup.clone(),
            cutoff: cutoff.clone(),
            build: plan.source.clone(),
            slots: plan
                .slots
                .iter()
                .map(|(slot, planned)| {
                    (
                        *slot,
                        SlotSelection {
                            data_directory: planned.data_directory.clone(),
                            root: planned.root,
                            configuration: planned.source_configuration,
                        },
                    )
                })
                .collect(),
        };
        record
            .store(&recovery_record_path(&plan.backup.root, generation))
            .map_err(|error| refused(ExecutorRefusal::Unavailable, error.to_string()))?;
        Ok(RehearsalReport {
            cutoff,
            metadata,
            growth,
        })
    }

    async fn preflight(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
    ) -> Result<String, ExecutorError> {
        let launch = self.supervisor_for(build)?.launch(slot)?.clone();
        run_preflight(&launch)
    }

    async fn reconcile(&mut self, selection: &Selection) -> Result<Reconciliation, SelectionError> {
        let directories = self
            .settings
            .launches
            .iter()
            .map(|launch| (launch.slot, launch.data_directory.clone()))
            .collect();
        selection::reconcile(Some(selection), &directories, &mut FileSelectors)
    }

    async fn start(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        selection: &Selection,
    ) -> Result<ProcessIdentity, ExecutorError> {
        selection::check(Some(selection), slot, build.digest, &mut FileSelectors)
            .map_err(|error| refused(ExecutorRefusal::StartFailed, error.to_string()))?;
        Ok(self
            .supervisor_for(build)?
            .start(slot, &build.executable, build.digest)?)
    }

    async fn verify(
        &mut self,
        plan: &CoordinatedPlan,
        build: &PinnedBuild,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        expected: &Ledger,
    ) -> Result<StartReport, ExecutorError> {
        if build.proof == IdentityProof::Reported {
            let reported = Supervisor::executable_identity(&build.executable)?;
            if (reported.digest, &reported.release) != (build.digest, &build.identity) {
                return Err(refused(
                    ExecutorRefusal::ExecutableChanged,
                    format!(
                        "{} no longer reports the selected build",
                        build.executable.display()
                    ),
                ));
            }
        }
        for (slot, process) in processes {
            let occupants = self.control.occupants(*slot)?;
            if occupants.len() != 1
                || occupants.iter().any(|occupant| {
                    (occupant.boot, occupant.executable) != (process.boot, build.digest)
                })
            {
                return Err(refused(
                    ExecutorRefusal::IdentityMismatch,
                    format!(
                        "{slot} is not served by exactly the started process {}",
                        process.pid.0
                    ),
                ));
            }
        }
        let launches = launches_for(&self.settings.launches, build);
        let mut supervisor = Supervisor::new(launches.clone())?;
        let ledger = self
            .await_set(
                &mut supervisor,
                &launches,
                build,
                processes,
                &plan.canaries,
                Some(expected),
            )
            .await?;
        Ok(StartReport {
            processes: processes.clone(),
            wire: build.identity.key.wire.0,
            ledger,
        })
    }

    async fn restore(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
        recovery: &RecoveryRecord,
    ) -> Result<RestoreOutcome, ExecutorError> {
        let mut superseded = BTreeMap::new();
        for (slot, choice) in &recovery.slots {
            let copy = recovery.backup.slots.get(slot).ok_or_else(|| {
                refused(
                    ExecutorRefusal::Unavailable,
                    format!("the backup has no copy of {slot}"),
                )
            })?;
            let kept = swap_in(
                &copy.generation,
                copy.manifest,
                &choice.data_directory,
                generation,
                plan.backup.reserve,
            )?;
            let _: Option<PathBuf> = superseded.insert(*slot, kept);
        }
        for copy in &recovery.backup.object_stores {
            let _: PathBuf = swap_in(
                &copy.generation,
                copy.manifest,
                &copy.source,
                generation,
                plan.backup.reserve,
            )?;
        }
        tracing::warn!(
            generation = generation.0,
            "Every data directory now holds recovery point {}.",
            recovery.backup.recovery_point
        );
        Ok(RestoreOutcome { superseded })
    }
}

impl From<StagingError> for ExecutorError {
    fn from(error: StagingError) -> Self {
        refused(ExecutorRefusal::Unavailable, error.to_string())
    }
}

/// Whether a failed observation of a started set can still pass by waiting.
enum Observation {
    Fatal(String),
    Pending(String),
}

/// The launches of `build`: its executable and, when it names one, its configuration.
fn launches_for(base: &[SlotLaunch], build: &PinnedBuild) -> Vec<SlotLaunch> {
    base.iter()
        .map(|launch| {
            let mut launch = launch.clone();
            launch.executable.clone_from(&build.executable);
            if let Some(configuration) = &build.configuration {
                launch.configuration = Some(configuration.clone());
                let _: Option<String> = launch.environment.insert(
                    CONFIG_PATH_VARIABLE.to_owned(),
                    configuration.display().to_string(),
                );
            }
            launch
        })
        .collect()
}

/// The launches of `build` on clones below `root`, forced away from every original path.
fn clone_launches(base: &[SlotLaunch], build: &PinnedBuild, root: &Path) -> Vec<SlotLaunch> {
    launches_for(base, build)
        .into_iter()
        .map(|mut launch| {
            let directory = root.join(format!("node-{}", launch.slot.0));
            let _: Option<String> = launch.environment.insert(
                DATA_PATH_VARIABLE.to_owned(),
                directory.display().to_string(),
            );
            launch.log_file = root.join(format!("node-{}.log", launch.slot.0));
            launch.working_directory.clone_from(&directory);
            launch.data_directory = directory;
            launch
        })
        .collect()
}

/// Prove every original disk still holds exactly the backup taken from it.
fn verify_originals(plan: &CoordinatedPlan, backup: &BackupRecord) -> Result<(), ExecutorError> {
    for (slot, planned) in &plan.slots {
        let copy = backup.slots.get(slot).ok_or_else(|| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("the backup has no copy of {slot}"),
            )
        })?;
        let (manifest, _) = staging::verify_generation(&copy.generation)?;
        staging::verify_tree(&planned.data_directory, &manifest).map_err(|error| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("the original disk of {slot} changed during the rehearsal: {error}"),
            )
        })?;
    }
    Ok(())
}

fn back_up_tree(
    source: &Path,
    generation: &Path,
    reserve: u64,
) -> Result<BackupCopy, ExecutorError> {
    let staged = staging::stage(
        &StagingRequest {
            source: source.to_path_buf(),
            generation: generation.to_path_buf(),
            reserve,
            quota: None,
        },
        |_| ControlFlow::Continue(()),
    )?;
    staging::verify_tree(source, &staged.manifest).map_err(|error| {
        refused(
            ExecutorRefusal::Unavailable,
            format!("{} changed while it was copied: {error}", source.display()),
        )
    })?;
    Ok(BackupCopy {
        source: source.to_path_buf(),
        generation: generation.to_path_buf(),
        manifest: staged.digest,
        bytes: staged.manifest.bytes,
    })
}

/// Stage a copy of the backup next to `target`, keep `target` aside and rename the copy into place.
pub(super) fn swap_in(
    copy: &Path,
    manifest: Digest,
    target: &Path,
    generation: PlanGeneration,
    reserve: u64,
) -> Result<PathBuf, ExecutorError> {
    let (backup_manifest, digest) = staging::verify_generation(copy)?;
    if digest != manifest {
        return Err(refused(
            ExecutorRefusal::Unavailable,
            format!("the backup {} is not the recorded one", copy.display()),
        ));
    }
    let name = target
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    let parent = target.parent().unwrap_or_else(|| Path::new("/"));
    let staged = parent.join(format!("{name}.restore-g{}", generation.0));
    let kept = parent.join(format!("{name}.superseded-g{}", generation.0));
    if kept.exists() && staging::verify_tree(target, &backup_manifest).is_ok() {
        finish_swap(parent, &staged)?;
        return Ok(kept);
    }
    if target.exists() {
        let mounted = fs::metadata(target)
            .and_then(|own| fs::metadata(parent).map(|above| own.dev() != above.dev()))
            .map_err(|error| refused(ExecutorRefusal::Unavailable, error.to_string()))?;
        if mounted {
            return Err(refused(
                ExecutorRefusal::Unavailable,
                format!(
                    "{} is a mount point, a restore cannot swap it",
                    target.display()
                ),
            ));
        }
    }
    let _: staging::StagedTree = staging::stage(
        &StagingRequest {
            source: copy.to_path_buf(),
            generation: staged.clone(),
            reserve,
            quota: None,
        },
        |_| ControlFlow::Continue(()),
    )?;
    let rename = |from: &Path, to: &Path| {
        fs::rename(from, to).map_err(|error| {
            refused(
                ExecutorRefusal::Unavailable,
                format!(
                    "cannot rename {} to {}: {error}",
                    from.display(),
                    to.display()
                ),
            )
        })
    };
    if target.exists() && !kept.exists() {
        rename(target, &kept)?;
    }
    rename(&staged, target)?;
    finish_swap(parent, &staged)?;
    Ok(kept)
}

fn finish_swap(parent: &Path, staged: &Path) -> Result<(), ExecutorError> {
    let staged_manifest = staging::manifest_path(staged);
    match fs::remove_file(&staged_manifest) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return Err(refused(
                ExecutorRefusal::Unavailable,
                format!("cannot remove {}: {error}", staged_manifest.display()),
            ));
        }
        Ok(()) | Err(_) => {}
    }
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| refused(ExecutorRefusal::Unavailable, error.to_string()))?;
    Ok(())
}

fn run_preflight(launch: &SlotLaunch) -> Result<String, ExecutorError> {
    let output = Command::new(&launch.executable)
        .args(&launch.arguments)
        .arg(PREFLIGHT_FLAG)
        .env_clear()
        .envs(&launch.environment)
        .current_dir(&launch.working_directory)
        .output()
        .map_err(|error| refused(ExecutorRefusal::StartFailed, error.to_string()))?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let text = strip_escapes(&text);
    if !output.status.success() {
        let lines: Vec<&str> = text.lines().collect();
        let tail = lines
            .get(lines.len().saturating_sub(5)..)
            .unwrap_or_default()
            .join(" ");
        return Err(refused(
            ExecutorRefusal::StartFailed,
            format!(
                "the storage preflight of {} refused the disk: {tail}",
                launch.slot
            ),
        ));
    }
    Ok(text
        .lines()
        .find(|line| line.contains("preflight passed"))
        .unwrap_or_else(|| text.trim())
        .trim()
        .to_owned())
}

/// The applied operation a preflight report names, or its checkpoint on builds that report none.
fn metadata_position(report: &str) -> MetadataPosition {
    let number_after = |marker: &str| {
        report.find(marker).and_then(|start| {
            report[start + marker.len()..]
                .split(|character: char| !character.is_ascii_digit())
                .next()
                .and_then(|digits| digits.parse().ok())
        })
    };
    MetadataPosition(
        number_after(APPLIED_OP)
            .or_else(|| number_after(CHECKPOINT_OP))
            .unwrap_or(0),
    )
}

/// The replica wire revision the newest boot in `log` reported.
fn logged_wire(log: &Path) -> Option<u32> {
    let text = strip_escapes(&String::from_utf8_lossy(&fs::read(log).ok()?));
    let start = text.rfind(WIRE_LOG_FIELD)? + WIRE_LOG_FIELD.len();
    text[start..]
        .split(|character: char| !character.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// `text` without terminal color sequences, which a log may carry around field names.
fn strip_escapes(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        if character == ESCAPE {
            for inside in characters.by_ref() {
                if inside.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            plain.push(character);
        }
    }
    plain
}

fn message_count(ledger: &Ledger) -> usize {
    ledger
        .partitions
        .iter()
        .map(|partition| partition.entries.len())
        .sum()
}

const fn refused(kind: ExecutorRefusal, detail: String) -> ExecutorError {
    ExecutorError::Refused { kind, detail }
}
