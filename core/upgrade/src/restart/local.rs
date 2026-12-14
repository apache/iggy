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
    DeploymentObservation, GroupEvidence, SlotHealth, SlotObservation, SlotRole, VolumeCapacity,
};
use crate::cluster_control::{ClusterEndpoint, Credentials};
use crate::ids::{ClusterLifetime, Digest, MetadataPosition, NodeSlot, PlanGeneration};
use crate::selection::{
    self, FileSelectors, Reconciliation, Selection, SelectionError, SlotSelection,
    read_root_identity,
};
use crate::staging::{self, StagingError, StagingRequest};
use crate::supervisor::{
    BOOT_LOG_BOUNDARY, ExecutorError, ExecutorRefusal, ProcessIdentity, ProcessState, SlotLaunch,
    StopReport, Supervisor, SupervisorError, digest_file,
};
use async_trait::async_trait;
use iggy::prelude::{
    Client, Consumer, Identifier, IdentityInfo, IggyError, MessageClient, PollOptions,
    PollingStrategy, TcpClient, TcpClientConfig, TcpClientReconnectionConfig, UserClient,
};
use serde::{Deserialize, Serialize};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::net::{Ipv4Addr, TcpListener};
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
    /// Maximum duration of one call to a canary or process endpoint.
    pub call_timeout: Duration,
    /// Whether all competing restart policies are disabled.
    pub restart_policies_disabled: bool,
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

#[derive(Default)]
struct Observations {
    ready: BTreeSet<NodeSlot>,
    clients: BTreeMap<NodeSlot, TcpClient>,
}

impl Observations {
    async fn disconnect(self, timeout: Duration) {
        for client in self.clients.into_values() {
            match tokio::time::timeout(timeout, client.disconnect()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::debug!("The canary client did not disconnect cleanly: {error}");
                }
                Err(_) => tracing::debug!("The canary client timed out on disconnect"),
            }
        }
    }
}

#[derive(Clone, Copy)]
enum LedgerCheck<'ledger> {
    Stable,
    Exact(&'ledger Ledger),
    Prefix(&'ledger Ledger),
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

    /// Revalidate the recovery record and build a restore before stopping a slot.
    ///
    /// # Errors
    /// Refuses unrecorded volumes, unsupported swaps, changed source binaries,
    /// configurations or disk identities, and insufficient staging space.
    pub fn restore_plan(
        &mut self,
        root: &Path,
        recovery: RecoveryRecord,
        reserve: u64,
    ) -> Result<CoordinatedPlan, RestartError> {
        if !self.settings.restart_policies_disabled {
            return Err(RestartError::InvalidPlan(
                "disable automatic restarts before restoring a backup",
            ));
        }
        if self.settings.launches.len() != recovery.slots.len() {
            return Err(RestartError::InvalidPlan(
                "the restore and deployment must cover the same slots",
            ));
        }
        if digest_file(&recovery.build.executable)? != recovery.build.digest {
            return Err(RestartError::InvalidPlan(
                "the source executable no longer matches the backup",
            ));
        }
        let backup = &recovery.backup;
        if recovery_point(&backup.slots, &backup.object_stores) != backup.recovery_point {
            return Err(RestartError::InvalidPlan(
                "the recovery point does not match the recorded manifests",
            ));
        }
        validate_swaps(backup, reserve)?;
        let mut slots = BTreeMap::new();
        for (slot, choice) in &recovery.slots {
            let launch = self.control.launch(*slot)?;
            if launch.data_directory != choice.data_directory
                || read_root_identity(&choice.data_directory)? != choice.root
                || read_root_identity(
                    &backup
                        .slots
                        .get(slot)
                        .ok_or(RestartError::InvalidPlan(
                            "a slot is missing from the backup",
                        ))?
                        .generation,
                )? != choice.root
            {
                return Err(RestartError::InvalidPlan(
                    "the current disks or backup do not match the recorded deployment",
                ));
            }
            if self.configuration_digest(*slot, &recovery.build)? != choice.configuration {
                return Err(RestartError::InvalidPlan(
                    "the original launch configuration changed",
                ));
            }
            let occupants = self.control.occupants(*slot)?;
            if occupants.len() > 1 {
                return Err(RestartError::InvalidPlan(
                    "multiple processes occupy a restore volume",
                ));
            }
            let _slot = slots.insert(
                *slot,
                PlannedSlot {
                    data_directory: choice.data_directory.clone(),
                    root: choice.root,
                    process: occupants.first().copied(),
                    source_configuration: choice.configuration,
                    target_configuration: choice.configuration,
                },
            );
        }
        Ok(CoordinatedPlan {
            kind: super::CoordinatedKind::Restore,
            source: recovery.build.clone(),
            target: recovery.build.clone(),
            slots,
            backup: BackupSettings {
                root: root.to_owned(),
                rehearsal: root.to_owned(),
                object_stores: backup
                    .object_stores
                    .iter()
                    .map(|copy| copy.source.clone())
                    .collect(),
                reserve,
                growth_allowance: 0,
            },
            canaries: recovery
                .cutoff
                .partitions
                .iter()
                .map(|partition| partition.canary.clone())
                .collect(),
            assessment: None,
            recovery: Some(recovery),
        })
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
        for launch in &self.settings.launches {
            let store = configured_store(launch)?;
            if store
                .as_ref()
                .is_some_and(|path| !backup.object_stores.contains(path))
            {
                return Err(RestartError::InvalidPlan(
                    "the configured filesystem store must be in the backup set",
                ));
            }
        }
        let mut observed = Vec::with_capacity(slots.len());
        let mut bytes = 0_u64;
        for (slot, planned) in slots {
            bytes = bytes.saturating_add(staging::backup_bytes(&planned.data_directory)?);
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
                release: Some(source.identity.key.clone()),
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
            bytes = bytes.saturating_add(staging::backup_bytes(store)?);
        }
        let volumes = backup_capacity(backup, bytes, slots.len())?;
        check_paths(slots, backup)?;
        Ok(DeploymentObservation {
            lifetime,
            groups: vec![GroupEvidence {
                namespace: crate::rolling::METADATA_NAMESPACE,
                voters: observed
                    .iter()
                    .filter(|slot| slot.role == SlotRole::Voter)
                    .map(|slot| slot.slot)
                    .collect(),
                eligible: observed
                    .iter()
                    .filter(|slot| slot.role == SlotRole::Voter && slot.health == SlotHealth::Ready)
                    .map(|slot| slot.slot)
                    .collect(),
                busy: None,
            }],
            slots: observed,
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

    fn isolated(&self) -> Result<Self, ExecutorError> {
        let mut settings = self.settings.clone();
        let unavailable =
            |error: std::io::Error| refused(ExecutorRefusal::Unavailable, error.to_string());
        let mut listeners = Vec::new();
        let mut reserve = || {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(unavailable)?;
            let address = listener.local_addr().map_err(unavailable)?;
            listeners.push(listener);
            Ok::<_, ExecutorError>(address)
        };
        let mut roster = BTreeMap::new();
        for endpoint in &mut settings.endpoints {
            let tcp = reserve()?;
            let http = reserve()?;
            let replica = reserve()?;
            endpoint.tcp = tcp.to_string();
            endpoint.http = Some(format!("http://{http}"));
            let _previous = roster.insert(endpoint.slot, (tcp, http, replica));
        }
        for launch in &mut settings.launches {
            let (own_tcp, own_http, _) = roster.get(&launch.slot).ok_or_else(|| {
                refused(
                    ExecutorRefusal::Unavailable,
                    format!("missing endpoints for {}", launch.slot),
                )
            })?;
            let env = &mut launch.environment;
            let _tcp = env.insert("IGGY_TCP_ADDRESS".into(), own_tcp.to_string());
            let _http = env.insert("IGGY_HTTP_ADDRESS".into(), own_http.to_string());
            let _quic = env.insert("IGGY_QUIC_ENABLED".into(), "false".into());
            let _ws = env.insert("IGGY_WEBSOCKET_ENABLED".into(), "false".into());
            for (slot, (tcp, http, replica)) in &roster {
                let id = slot.0;
                for (field, value) in [
                    ("IP", "127.0.0.1".to_owned()),
                    ("PORTS_TCP", tcp.port().to_string()),
                    ("PORTS_TCP_REPLICA", replica.port().to_string()),
                    ("PORTS_HTTP", http.port().to_string()),
                ] {
                    let _old = env.insert(format!("IGGY_CLUSTER_NODES_{id}_{field}"), value);
                }
            }
        }
        drop(listeners);
        Ok(Self::new(settings)?)
    }

    /// Clone the backup below `root`, preflight every clone with `build` and start it.
    async fn boot_clones(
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
        let source = backup.clone();
        let directory = root.to_path_buf();
        let (launches, metadata) = tokio::task::spawn_blocking(move || {
            prepare_clones(launches, &source, &directory, reserve)
        })
        .await
        .map_err(|error| worker_failure(&error))??;
        let mut supervisor = Supervisor::new(launches.clone())?;
        let mut processes = BTreeMap::new();
        for launch in &launches {
            let process = match supervisor.start(launch.slot, &build.executable, build.digest) {
                Ok(process) => process,
                Err(error) => {
                    let mut failure = None;
                    for started in processes.values() {
                        if let Err(cleanup) = supervisor.stop(started, self.settings.grace) {
                            failure = Some(cleanup);
                        }
                    }
                    return Err(failure.unwrap_or(error).into());
                }
            };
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
    /// the canaries match the required history.
    async fn await_set(
        &self,
        supervisor: &mut Supervisor,
        launches: &[SlotLaunch],
        build: &PinnedBuild,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        canaries: &[Canary],
        check: LedgerCheck<'_>,
    ) -> Result<Ledger, ExecutorError> {
        let deadline = Instant::now() + self.settings.boot_budget;
        let wire = build.identity.key.wire.0;
        let mut previous: Option<Ledger> = None;
        let mut last_failure = String::from("nothing was observed");
        let mut observed = Observations::default();
        let result = loop {
            match self
                .observe_set(
                    supervisor,
                    launches,
                    wire,
                    processes,
                    canaries,
                    &mut observed,
                )
                .await
            {
                Ok(ledger) => match check {
                    LedgerCheck::Exact(expected) if ledger == *expected => break Ok(ledger),
                    LedgerCheck::Prefix(expected) if ledger.starts_with(expected) => {
                        break Ok(ledger);
                    }
                    LedgerCheck::Exact(expected) | LedgerCheck::Prefix(expected) => {
                        last_failure = format!(
                            "the canaries served {} messages, the cutoff holds {}",
                            message_count(&ledger),
                            message_count(expected)
                        );
                    }
                    LedgerCheck::Stable if previous.as_ref() == Some(&ledger) => break Ok(ledger),
                    LedgerCheck::Stable => previous = Some(ledger),
                },
                Err(Observation::Fatal(detail)) => {
                    break Err(refused(ExecutorRefusal::StartFailed, detail));
                }
                Err(Observation::Pending(detail)) => last_failure = detail,
            }
            if Instant::now() >= deadline {
                break Err(refused(ExecutorRefusal::StartFailed, last_failure));
            }
            sleep(self.settings.poll_interval).await;
        };
        observed.disconnect(self.settings.call_timeout).await;
        result
    }

    async fn observe_set(
        &self,
        supervisor: &mut Supervisor,
        launches: &[SlotLaunch],
        wire: u32,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        canaries: &[Canary],
        observed: &mut Observations,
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
            if observed.ready.contains(slot) {
                continue;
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
                Ok(pid) if pid == process.pid.0 => {
                    let _first = observed.ready.insert(*slot);
                }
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
        self.read_ledger(canaries, observed)
            .await
            .map_err(Observation::Pending)
    }

    async fn process_id(&self, base: &str) -> Result<u32, String> {
        let identity: IdentityInfo = self
            .http
            .post(format!("{base}{LOGIN_PATH}"))
            .timeout(self.settings.call_timeout)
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
            .timeout(self.settings.call_timeout)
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
    async fn read_ledger(
        &self,
        canaries: &[Canary],
        observed: &mut Observations,
    ) -> Result<Ledger, String> {
        let mut longest: Vec<Option<Vec<LedgerEntry>>> = vec![None; canaries.len()];
        let mut failures = Vec::new();
        for endpoint in &self.settings.endpoints {
            match self.read_from(endpoint, canaries, observed).await {
                Ok(histories) => {
                    for (best, history) in longest.iter_mut().zip(histories) {
                        if best.as_ref().is_none_or(|best| best.len() < history.len()) {
                            *best = Some(history);
                        }
                    }
                }
                Err(error) => {
                    let _failed = observed.clients.remove(&endpoint.slot);
                    failures.push(format!("{}: {error}", endpoint.slot));
                }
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

    async fn canary_call<T>(
        &self,
        call: impl Future<Output = Result<T, IggyError>>,
    ) -> Result<T, IggyError> {
        tokio::time::timeout(self.settings.call_timeout, call)
            .await
            .map_err(|_| IggyError::TaskTimeout)?
    }

    async fn read_from(
        &self,
        endpoint: &ClusterEndpoint,
        canaries: &[Canary],
        observed: &mut Observations,
    ) -> Result<Vec<Vec<LedgerEntry>>, IggyError> {
        let client = match observed.clients.entry(endpoint.slot) {
            Entry::Occupied(occupied) => occupied.into_mut(),
            Entry::Vacant(vacant) => {
                let client = TcpClient::create(Arc::new(TcpClientConfig {
                    server_address: endpoint.tcp.clone(),
                    reconnection: TcpClientReconnectionConfig {
                        enabled: false,
                        ..TcpClientReconnectionConfig::default()
                    },
                    ..TcpClientConfig::default()
                }))?;
                self.canary_call(client.connect()).await?;
                let _: IdentityInfo = self
                    .canary_call(client.login_user(
                        &self.settings.credentials.username,
                        self.settings.credentials.password(),
                    ))
                    .await?;
                vacant.insert(client)
            }
        };
        let mut histories = Vec::with_capacity(canaries.len());
        for canary in canaries {
            let stream = Identifier::named(&canary.stream)?;
            let topic = Identifier::named(&canary.topic)?;
            let mut entries = Vec::new();
            loop {
                let next = entries
                    .last()
                    .map_or(0, |entry: &LedgerEntry| entry.offset + 1);
                let polled = self
                    .canary_call(client.poll_messages(
                        &stream,
                        &topic,
                        canary.partition,
                        &Consumer::default(),
                        &PollingStrategy::offset(next),
                        PollOptions {
                            count: POLL_PAGE,
                            ..PollOptions::default()
                        },
                    ))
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
        Ok(histories)
    }

    fn stop_clones(&self, clones: &mut CloneSet) -> Result<(), ExecutorError> {
        let grace = self.settings.grace;
        let slots: Vec<NodeSlot> = clones.supervisor.slots().collect();
        let mut failure = None;
        for slot in slots {
            let occupants = match clones.supervisor.occupants(slot) {
                Ok(found) => found,
                Err(error) => {
                    failure = Some(ExecutorError::from(error));
                    continue;
                }
            };
            for occupant in occupants {
                let executable = &clones.supervisor.launch(slot)?.executable;
                if digest_file(executable)? != occupant.executable {
                    failure = Some(refused(
                        ExecutorRefusal::IdentityMismatch,
                        format!(
                            "unrecognized process {} in the rehearsal directory of {slot}",
                            occupant.pid.0
                        ),
                    ));
                    continue;
                }
                if let Err(error) = clones.supervisor.stop(&occupant, grace) {
                    failure = Some(error.into());
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Stop whatever an interrupted rehearsal left running under `root` and remove it.
    fn clear_rehearsal(&self, root: &Path, build: &PinnedBuild) -> Result<(), ExecutorError> {
        if !root.exists() {
            return Ok(());
        }
        let mut leftovers = CloneSet {
            supervisor: Supervisor::new(
                clone_launches(&self.settings.launches, build, root)
                    .into_iter()
                    .filter(|launch| launch.data_directory.exists())
                    .map(|mut launch| {
                        // An interrupted rehearsal used private ports that a new run cannot reconstruct.
                        launch.environment.retain(|name, _| {
                            matches!(name.as_str(), DATA_PATH_VARIABLE | CONFIG_PATH_VARIABLE)
                        });
                        launch
                    }),
            )?,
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
    async fn clear_clones(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        if plan.kind == super::CoordinatedKind::Restart {
            let root = plan.backup.rehearsal.join(format!("g{}", generation.0));
            self.clear_rehearsal(&root.join("source"), &plan.source)?;
            self.clear_rehearsal(&root.join("target"), &plan.target)?;
        }
        Ok(())
    }
    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        Ok(self.control.occupants(slot)?)
    }

    async fn stop(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        Ok(self.control.stop(process, self.settings.grace)?)
    }

    async fn sample(&mut self, canaries: &[Canary]) -> Result<Ledger, ExecutorError> {
        let mut observed = Observations::default();
        let result = self
            .read_ledger(canaries, &mut observed)
            .await
            .map_err(ExecutorError::Uncertain);
        observed.disconnect(self.settings.call_timeout).await;
        result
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
        for slot in plan.slots.keys() {
            if !self.control.volume_holders(*slot)?.is_empty() {
                return Err(refused(
                    ExecutorRefusal::VolumeHeld,
                    format!("{slot} is still in use, a backup needs every slot stopped"),
                ));
            }
        }
        let mut slots = BTreeMap::new();
        let reserve = plan.backup.reserve;
        let jobs: Vec<_> = plan
            .slots
            .iter()
            .map(|(slot, planned)| (*slot, planned.data_directory.clone()))
            .collect();
        for batch in jobs.chunks(4) {
            let mut workers = Vec::with_capacity(batch.len());
            for (slot, directory) in batch {
                let target = root.join(format!("node-{}", slot.0));
                let source = directory.clone();
                workers.push((
                    *slot,
                    tokio::task::spawn_blocking(move || back_up_tree(&source, &target, reserve)),
                ));
            }
            // Drain the entire batch before cancellation may restart any source process.
            let mut failure = None;
            for (slot, worker) in workers {
                match worker
                    .await
                    .map_err(|error| worker_failure(&error))
                    .and_then(std::convert::identity)
                {
                    Ok(copy) => {
                        let _previous = slots.insert(slot, copy);
                    }
                    Err(error) => failure = Some(error),
                }
            }
            if let Some(error) = failure {
                return Err(error);
            }
        }
        let mut object_stores = Vec::with_capacity(plan.backup.object_stores.len());
        for (index, store) in plan.backup.object_stores.iter().enumerate() {
            let directory = root.join(format!("object-store-{index}"));
            let source = store.clone();
            object_stores.push(
                tokio::task::spawn_blocking(move || back_up_tree(&source, &directory, reserve))
                    .await
                    .map_err(|error| worker_failure(&error))??,
            );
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

        let isolated = self.isolated()?;
        let (mut source_set, source_processes, metadata) = isolated
            .boot_clones(&plan.source, backup, &source_root, plan.backup.reserve)
            .await?;
        let source_launches =
            clone_launches(&isolated.settings.launches, &plan.source, &source_root);
        let cutoff = isolated
            .await_set(
                &mut source_set.supervisor,
                &source_launches,
                &plan.source,
                &source_processes,
                &plan.canaries,
                LedgerCheck::Stable,
            )
            .await;
        isolated.stop_clones(&mut source_set)?;
        isolated.clear_rehearsal(&source_root, &plan.source)?;
        let cutoff = cutoff?;
        if !cutoff.fits_journal() {
            return Err(refused(
                ExecutorRefusal::StartFailed,
                "the stopped canary cutoff exceeds 8 MiB. Cancel and choose smaller canaries"
                    .into(),
            ));
        }
        if !cutoff.covers(floor) {
            return Err(refused(
                ExecutorRefusal::StartFailed,
                "the source build serves fewer messages from the backup than before the stop"
                    .to_owned(),
            ));
        }

        let (mut target_set, target_processes, _) = isolated
            .boot_clones(&plan.target, backup, &target_root, plan.backup.reserve)
            .await?;
        let target_launches =
            clone_launches(&isolated.settings.launches, &plan.target, &target_root);
        let served = isolated
            .await_set(
                &mut target_set.supervisor,
                &target_launches,
                &plan.target,
                &target_processes,
                &plan.canaries,
                LedgerCheck::Exact(&cutoff),
            )
            .await;
        isolated.stop_clones(&mut target_set)?;
        let mut growth = 0;
        for launch in &target_launches {
            let before = backup.slots.get(&launch.slot).map_or(0, |copy| copy.bytes);
            let after = staging::tree_bytes(&launch.data_directory)?;
            growth = growth.max(after.saturating_sub(before));
        }
        isolated.clear_rehearsal(&target_root, &plan.target)?;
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
        let originals = plan.clone();
        let saved = backup.clone();
        tokio::task::spawn_blocking(move || verify_originals(&originals, &saved))
            .await
            .map_err(|error| worker_failure(&error))??;
        store_recovery(plan, generation, backup, &cutoff)?;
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
        let configuration = self.configuration_digest(slot, build)?;
        selection
            .check_launch(slot, build.digest, configuration, &mut FileSelectors)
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
            let occupants = self.supervisor_for(build)?.occupants(*slot)?;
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
                LedgerCheck::Prefix(expected),
            )
            .await?;
        Ok(StartReport {
            processes: processes.clone(),
            wire: build.identity.key.wire.0,
            additional_messages: message_count(&ledger).saturating_sub(message_count(expected)),
            ledger: expected.clone(),
        })
    }

    async fn restore(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
        recovery: &RecoveryRecord,
    ) -> Result<RestoreOutcome, ExecutorError> {
        if !self.settings.restart_policies_disabled {
            return Err(refused(
                ExecutorRefusal::Unavailable,
                "disable automatic restarts before restoring a backup".into(),
            ));
        }
        let check_stopped = |slot| {
            let holders = self.control.volume_holders(slot)?;
            if holders.is_empty() {
                Ok(())
            } else {
                Err(refused(
                    ExecutorRefusal::VolumeHeld,
                    format!("{slot} is in use by {holders:?} during restore"),
                ))
            }
        };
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
                || check_stopped(*slot),
            )?;
            let _: Option<PathBuf> = superseded.insert(*slot, kept);
        }
        let mut object_stores = Vec::with_capacity(recovery.backup.object_stores.len());
        for copy in &recovery.backup.object_stores {
            let kept = swap_in(
                &copy.generation,
                copy.manifest,
                &copy.source,
                generation,
                plan.backup.reserve,
                || self.control.slots().try_for_each(check_stopped),
            )?;
            object_stores.push(kept);
        }
        tracing::warn!(
            generation = generation.0,
            "Every data directory now holds recovery point {}.",
            recovery.backup.recovery_point
        );
        Ok(RestoreOutcome {
            superseded,
            object_stores,
        })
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

fn store_recovery(
    plan: &CoordinatedPlan,
    generation: PlanGeneration,
    backup: &BackupRecord,
    cutoff: &Ledger,
) -> Result<(), ExecutorError> {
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
    Ok(())
}

fn worker_failure(error: &tokio::task::JoinError) -> ExecutorError {
    ExecutorError::Uncertain(error.to_string())
}

fn prepare_clones(
    mut launches: Vec<SlotLaunch>,
    backup: &BackupRecord,
    root: &Path,
    reserve: u64,
) -> Result<(Vec<SlotLaunch>, MetadataPosition), ExecutorError> {
    fs::create_dir_all(root).map_err(|error| {
        refused(
            ExecutorRefusal::Unavailable,
            format!("cannot create {}: {error}", root.display()),
        )
    })?;
    let required = backup
        .slots
        .values()
        .chain(&backup.object_stores)
        .fold(reserve, |total, copy| total.saturating_add(copy.bytes));
    let available = fs2::available_space(root)
        .map_err(|source| refused(ExecutorRefusal::Unavailable, source.to_string()))?;
    if required > available {
        return Err(StagingError::InsufficientSpace {
            required,
            available,
        }
        .into());
    }
    let mut stores = Vec::new();
    for (index, copy) in backup.object_stores.iter().enumerate() {
        let directory = root.join(format!("store-{index}"));
        staging::rehearsal_copy(&copy.generation, copy.manifest, &directory)?;
        stores.push((copy.source.clone(), directory));
    }
    for launch in &mut launches {
        if let Some(store) = configured_store(launch)? {
            let (_, directory) = stores
                .iter()
                .find(|(source, _)| *source == store)
                .ok_or_else(|| {
                    refused(
                        ExecutorRefusal::Unavailable,
                        format!("missing object store backup for {}", store.display()),
                    )
                })?;
            let _old = launch.environment.insert(
                "IGGY_TIERED_STORAGE_PATH".into(),
                directory.display().to_string(),
            );
        }
    }
    let mut metadata = MetadataPosition(0);
    for launch in &launches {
        let copy = backup.slots.get(&launch.slot).ok_or_else(|| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("the backup has no copy of {}", launch.slot),
            )
        })?;
        staging::rehearsal_copy(&copy.generation, copy.manifest, &launch.data_directory)?;
        metadata = metadata.max(metadata_position(&run_preflight(launch)?));
    }
    Ok((launches, metadata))
}

fn backup_capacity(
    backup: &BackupSettings,
    bytes: u64,
    slots: usize,
) -> Result<Vec<VolumeCapacity>, RestartError> {
    let mut volumes: Vec<VolumeCapacity> = Vec::with_capacity(2);
    let mut device = None;
    for (root, required) in [
        (&backup.root, bytes),
        (
            &backup.rehearsal,
            bytes.saturating_add(
                backup
                    .growth_allowance
                    .saturating_mul(u64::try_from(slots).unwrap_or(u64::MAX)),
            ),
        ),
    ] {
        fs::create_dir_all(root).map_err(|error| RestartError::Io {
            path: root.clone(),
            source: error,
        })?;
        let current = fs::metadata(root)
            .map_err(|source| RestartError::Io {
                path: root.clone(),
                source,
            })?
            .dev();
        if device == Some(current)
            && let Some(same) = volumes.first_mut()
        {
            same.required = same.required.saturating_add(required);
            continue;
        }
        device = Some(current);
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
    Ok(volumes)
}

fn check_paths(
    slots: &BTreeMap<NodeSlot, PlannedSlot>,
    backup: &BackupSettings,
) -> Result<(), RestartError> {
    let mut resolved = Vec::new();
    for path in slots
        .values()
        .map(|planned| &planned.data_directory)
        .chain(&backup.object_stores)
        .chain([&backup.root, &backup.rehearsal])
    {
        let absolute = fs::canonicalize(path).map_err(|source| RestartError::Io {
            path: path.clone(),
            source,
        })?;
        if resolved
            .iter()
            .any(|other: &PathBuf| other.starts_with(&absolute) || absolute.starts_with(other))
        {
            return Err(RestartError::InvalidPlan(
                "data, store, backup and rehearsal paths must be disjoint",
            ));
        }
        resolved.push(absolute);
    }
    Ok(())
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

fn configured_store(launch: &SlotLaunch) -> Result<Option<PathBuf>, ExecutorError> {
    let problem = |message: String| refused(ExecutorRefusal::Unavailable, message);
    let config = launch
        .configuration
        .as_ref()
        .map(|path| {
            fs::read_to_string(path)
                .map_err(|error| problem(format!("cannot read {}: {error}", path.display())))
        })
        .transpose()?
        .map(|text| {
            toml::from_str::<toml::Table>(&text).map_err(|error| problem(error.to_string()))
        })
        .transpose()?;
    let entry = |key: &str| config.as_ref()?.get("tiered_storage")?.get(key)?.as_str();
    let backend = launch
        .environment
        .get("IGGY_TIERED_STORAGE_BACKEND")
        .map(String::as_str)
        .or_else(|| entry("backend"))
        .unwrap_or("none");
    match backend {
        "none" => Ok(None),
        "fs" => launch
            .environment
            .get("IGGY_TIERED_STORAGE_PATH")
            .map(String::as_str)
            .or_else(|| entry("path"))
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .map(Some)
            .ok_or_else(|| {
                problem("a rehearsal requires an absolute filesystem store path".into())
            }),
        _ => Err(problem(format!(
            "cannot isolate the {backend} object store during rehearsal"
        ))),
    }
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
    for copy in &backup.object_stores {
        let (manifest, digest) = staging::verify_generation(&copy.generation)?;
        if digest != copy.manifest {
            return Err(refused(
                ExecutorRefusal::Unavailable,
                "object store backup changed during rehearsal".into(),
            ));
        }
        staging::verify_tree(&copy.source, &manifest)?;
    }
    for (slot, planned) in &plan.slots {
        let copy = backup.slots.get(slot).ok_or_else(|| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("the backup has no copy of {slot}"),
            )
        })?;
        let (manifest, digest) = staging::verify_generation(&copy.generation)?;
        if digest != copy.manifest {
            return Err(refused(
                ExecutorRefusal::Unavailable,
                format!("the backup of {slot} changed during rehearsal"),
            ));
        }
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
    Ok(BackupCopy {
        source: source.to_path_buf(),
        generation: generation.to_path_buf(),
        manifest: staged.digest,
        bytes: staged.manifest.bytes,
    })
}

fn validate_swaps(backup: &BackupRecord, reserve: u64) -> Result<(), RestartError> {
    let mut required = BTreeMap::<u64, u64>::new();
    for copy in backup.slots.values().chain(&backup.object_stores) {
        let (manifest, digest) = staging::verify_generation(&copy.generation)?;
        if digest != copy.manifest || manifest.source.path != copy.source {
            return Err(RestartError::InvalidPlan(
                "backup manifest or restore path changed",
            ));
        }
        let parent = copy.source.parent().ok_or(RestartError::InvalidPlan(
            "the restore cannot swap a filesystem root",
        ))?;
        let io_error = |source| RestartError::Io {
            path: copy.source.clone(),
            source,
        };
        let device = fs::metadata(parent).map_err(io_error)?.dev();
        if fs::metadata(&copy.source).map_err(io_error)?.dev() != device {
            return Err(RestartError::InvalidPlan(
                "the restore cannot swap a mount point",
            ));
        }
        let bytes = required.entry(device).or_insert(reserve);
        *bytes = bytes.saturating_add(staging::backup_bytes(&copy.generation)?);
        if *bytes > fs2::available_space(parent).map_err(io_error)? {
            return Err(RestartError::InvalidPlan(
                "insufficient free space on the restore volume",
            ));
        }
    }
    Ok(())
}

/// Stage a copy of the backup next to `target`, keep `target` aside and rename the copy into place.
pub(super) fn swap_in(
    copy: &Path,
    manifest: Digest,
    target: &Path,
    generation: PlanGeneration,
    reserve: u64,
    check_stopped: impl FnOnce() -> Result<(), ExecutorError>,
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
    check_stopped()?;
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
    const WINDOW: u64 = 64 * 1024;
    let mut file = File::open(log).ok()?;
    let mut end = file.metadata().ok()?.len();
    while end > 0 {
        let start = end.saturating_sub(WINDOW);
        let _position = file.seek(SeekFrom::Start(start)).ok()?;
        let mut bytes = Vec::new();
        let _read = Read::by_ref(&mut file)
            .take(end - start + 256)
            .read_to_end(&mut bytes)
            .ok()?;
        let text = strip_escapes(&String::from_utf8_lossy(&bytes));
        let boundary = text.rfind(BOOT_LOG_BOUNDARY);
        let boot = &text[boundary.unwrap_or(0)..];
        if let Some(position) = boot.rfind(WIRE_LOG_FIELD) {
            return boot[position + WIRE_LOG_FIELD.len()..]
                .split(|character: char| !character.is_ascii_digit())
                .next()?
                .parse()
                .ok();
        }
        if boundary.is_some() {
            return None;
        }
        end = start;
    }
    None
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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn given_a_new_boot_when_waiting_for_the_wire_revision_should_ignore_the_previous_boot() {
        let directory = TempDir::new().expect("log directory");
        let log = directory.path().join("server.log");
        let previous = format!(
            "{WIRE_LOG_FIELD}15\n{BOOT_LOG_BOUNDARY}\n{}",
            ".".repeat(65_536)
        );
        fs::write(&log, &previous).expect("old boot");
        assert_eq!(logged_wire(&log), None);
        fs::write(&log, format!("{previous}\n{WIRE_LOG_FIELD}16\n")).expect("new boot");
        assert_eq!(logged_wire(&log), Some(16));
    }
}
