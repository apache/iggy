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

mod canaries;
mod observation;
mod roster;
pub use observation::rolling_inventory;
mod store;
mod swap;

use self::canaries::Observations;
use self::roster::{has_stored_roster, stored_roster};
pub(super) use self::swap::stage_swap;
use self::swap::{Capacity, check_quiescent, swap_paths, validate_swaps};
use super::{
    BackupCopy, BackupRecord, BackupSettings, Canary, CanaryLedger, CoordinatedPlan, IdentityProof,
    Ledger, LedgerEntry, PinnedBuild, PlannedSlot, RecoveryRecord, RehearsalReport, RestartError,
    RestartExecutor, RestoreOutcome, StartReport, recovery_point, recovery_record_path,
};
use crate::assessment::{DeploymentObservation, VolumeCapacity};
use crate::cluster_control::{
    ClusterControl, ClusterEndpoint, Credentials, ReleaseState, SdkClusterControl,
};
use crate::deployment::TlsSettings;
use crate::ids::{ClusterLifetime, Digest, MetadataPosition, NodeSlot, PlanGeneration};
use crate::journal::{IntendedEffect, PlanState};
use crate::selection::{
    self, FileSelectors, Reconciliation, Selection, SelectionError, SlotSelection,
    read_root_identity,
};
use crate::staging::{self, StagingError, StagingRequest};
use crate::supervisor::{
    BOOT_LOG_BOUNDARY, ExecutableImage, ExecutorError, ExecutorRefusal, ProcessIdentity,
    ProcessState, ServiceCredentials, SlotLaunch, StopReport, Supervisor, SupervisorError,
    digest_file,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::net::{Ipv4Addr, TcpListener};
use std::ops::ControlFlow;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout_at};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::{EnvFilter, Registry};

const DATA_PATH_VARIABLE: &str = "IGGY_PATH";
const CONFIG_PATH_VARIABLE: &str = "IGGY_CONFIG_PATH";
const ENV_PATH_VARIABLE: &str = "IGGY_ENV_PATH";
const CLIENT_AUTH_MODE_VARIABLE: &str = "IGGY_TCP_TLS_CLIENT_AUTH_MODE";
const CLIENT_AUTH_CA_FILE_VARIABLE: &str = "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE";
const PREFLIGHT_FLAG: &str = "--storage-preflight";
const WIRE_LOG_FIELD: &str = "replica_wire_revision=";
const APPLIED_OP: &str = "applied op ";
const CHECKPOINT_OP: &str = "checkpoint op ";
const COPY_WORKERS: usize = 4;
const REHEARSAL_ATTEMPTS: usize = 3;
const CLONE_PORTS: &str = "ports.json";
const NODE_PREFIX: &str = "IGGY_CLUSTER_NODES_";
const DEFAULT_CONFIG: &str = include_str!("../../../server/config.toml");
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
}

#[derive(Deserialize)]
struct RosterNode {
    name: String,
    replica_id: u8,
    rack: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct ClonePorts {
    tcp: u16,
    http: u16,
    replica: u16,
}

type Ports = BTreeMap<NodeSlot, ClonePorts>;

#[derive(Clone, Copy)]
enum LedgerCheck<'ledger> {
    Stable,
    Exact(&'ledger Ledger),
    Prefix(&'ledger Ledger, &'ledger BTreeMap<NodeSlot, PlannedSlot>),
}

/// What one boot of isolated clones proved.
struct CloneRun {
    served: Ledger,
    metadata: MetadataPosition,
    growth: u64,
    release: Option<ReleaseState>,
}

impl LocalRestartExecutor {
    /// An executor over the launches of `settings`.
    ///
    /// # Errors
    /// Returns the supervisor refusal of the launches.
    pub fn new(settings: RestartSettings) -> Result<Self, SupervisorError> {
        let control = Supervisor::new(settings.launches.clone())?;
        Ok(Self::with_control(settings, control))
    }

    /// Reopen a recorded plan on the original slots, including an interrupted restore swap.
    ///
    /// # Errors
    /// Refuses changed paths, automatic restarts and absent disks without a pending swap.
    pub fn resume(
        settings: RestartSettings,
        open: &PlanState<CoordinatedPlan>,
    ) -> Result<Self, RestartError> {
        if !settings.restart_policies_disabled {
            return Err(RestartError::InvalidPlan(
                "disable automatic restarts before resuming the coordinated plan",
            ));
        }
        let planned = &open.plan.slots;
        let directories: BTreeMap<_, _> = settings
            .launches
            .iter()
            .map(|launch| (launch.slot, &launch.data_directory))
            .collect();
        if planned.len() != directories.len()
            || planned.iter().any(|(slot, choice)| {
                directories.get(slot).copied() != Some(&choice.data_directory)
            })
        {
            return Err(SelectionError::from(selection::Contradiction::DeploymentChanged).into());
        }
        let mut pending = BTreeSet::new();
        if let Some(record) = &open.plan.recovery
            && open.plan.kind == super::CoordinatedKind::Restore
            && matches!(open.outstanding().map(|intent| intent.effect),
                Some(IntendedEffect::Coordinated(super::CoordinatedEffect::RestoreSet { backup })) if backup == record.backup.recovery_point)
        {
            for (slot, copy) in &record.backup.slots {
                let (staged, kept) = swap_paths(&copy.source, open.generation);
                if !copy.source.exists()
                    && directories.get(slot).copied() == Some(&copy.source)
                    && kept.is_dir()
                    && !kept.is_symlink()
                    && staged.is_dir()
                    && !staged.is_symlink()
                {
                    let _pending = pending.insert(*slot);
                }
            }
        }
        let control = Supervisor::with_pending_swaps(settings.launches.clone(), &pending)?;
        Ok(Self::with_control(settings, control))
    }

    const fn with_control(settings: RestartSettings, control: Supervisor) -> Self {
        Self {
            settings,
            control,
            builds: BTreeMap::new(),
        }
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
        for build in [source, target] {
            for mut launch in launches_for(&self.settings.launches, build) {
                resolve_environment(&mut launch)?;
                let _roster = rehearsal_roster(
                    &launch,
                    self.control.slots().collect(),
                    self.settings
                        .endpoints
                        .iter()
                        .find(|endpoint| endpoint.slot == launch.slot),
                )?;
                if has_stored_roster(&launch.data_directory) && build.identity.key.wire.0 < 20 {
                    return Err(unavailable(
                        "the selected server cannot isolate stored voter endpoints".to_owned(),
                    )
                    .into());
                }
            }
        }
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
            if occupants.len() > 1 {
                return Err(RestartError::Slot {
                    slot: launch.slot,
                    path: launch.data_directory,
                    reason: "multiple processes occupy a restart volume",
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
        self.restore_from(root, recovery, reserve, None)
    }

    pub(super) fn restore_from(
        &mut self,
        root: &Path,
        recovery: RecoveryRecord,
        reserve: u64,
        current: Option<(&PinnedBuild, &Selection)>,
    ) -> Result<CoordinatedPlan, RestartError> {
        let stores = self.validate_restore(
            &recovery,
            reserve,
            current.map_or(&recovery.build, |(build, _)| build),
        )?;
        let backup = &recovery.backup;
        let mut slots = BTreeMap::new();
        for (slot, choice) in &recovery.slots {
            let launch = self.control.launch(*slot)?;
            let directory =
                fs::canonicalize(&choice.data_directory).map_err(|source| RestartError::Io {
                    path: choice.data_directory.clone(),
                    source,
                })?;
            if launch.data_directory != directory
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
                return Err(RestartError::Slot {
                    slot: *slot,
                    path: choice.data_directory.clone(),
                    reason: "the current disks or backup do not match the recorded deployment",
                });
            }
            if self.configuration_digest(*slot, &recovery.build)? != choice.configuration {
                return Err(RestartError::Slot {
                    slot: *slot,
                    path: choice.data_directory.clone(),
                    reason: "the original launch configuration changed",
                });
            }
            let process = self.restore_occupant(*slot, current)?;
            let _slot = slots.insert(
                *slot,
                PlannedSlot {
                    data_directory: choice.data_directory.clone(),
                    root: choice.root,
                    process,
                    source_configuration: process
                        .map_or(choice.configuration, |process| process.configuration),
                    target_configuration: choice.configuration,
                },
            );
        }
        Ok(CoordinatedPlan {
            kind: super::CoordinatedKind::Restore,
            source: current.map_or(&recovery.build, |(build, _)| build).clone(),
            target: recovery.build.clone(),
            slots,
            backup: BackupSettings {
                root: root.to_owned(),
                rehearsal: root.to_owned(),
                object_stores: stores,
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
        target: &PinnedBuild,
        backup: &BackupSettings,
    ) -> Result<DeploymentObservation, RestartError> {
        self.check_rehearsal(source, target, backup)?;
        for root in [&backup.root, &backup.rehearsal] {
            fs::create_dir_all(root).map_err(|error| RestartError::Io {
                path: root.clone(),
                source: error,
            })?;
        }
        check_paths(slots, backup)?;
        let bytes = swap::check_restart(slots, backup)?;
        let mut volumes = backup_capacity(backup, bytes, slots.len() + backup.object_stores.len())?;
        for volume in &mut volumes {
            volume.slots.extend(slots.keys().copied());
        }
        let mut observation = self.observe_cluster(lifetime, slots, source).await?;
        observation.volumes = volumes;
        Ok(observation)
    }

    fn validate_restore(
        &self,
        recovery: &RecoveryRecord,
        reserve: u64,
        current: &PinnedBuild,
    ) -> Result<Vec<PathBuf>, RestartError> {
        if !self.settings.restart_policies_disabled {
            return Err(RestartError::InvalidPlan(
                "disable automatic restarts before restoring a backup",
            ));
        }
        if !recovery.canaries_verified && !recovery.cutoff.partitions.is_empty() {
            return Err(RestartError::InvalidPlan(
                "the backup does not prove that its canary messages never expire",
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
        let stores: Vec<_> = backup
            .object_stores
            .iter()
            .map(|copy| copy.source.clone())
            .collect();
        self.check_stores(&recovery.build, current, &stores)?;
        for copy in &backup.object_stores {
            store::check_directory(&copy.generation)?;
        }
        validate_swaps(backup, reserve)?;
        Ok(stores)
    }

    fn restore_occupant(
        &mut self,
        slot: NodeSlot,
        current: Option<(&PinnedBuild, &Selection)>,
    ) -> Result<Option<ProcessIdentity>, RestartError> {
        let occupants = if let Some((build, selected)) = current {
            let occupants = self.supervisor_for(build)?.occupants(slot)?;
            if occupants.iter().any(|process| {
                process.executable != build.digest
                    || selected
                        .slots
                        .get(&slot)
                        .is_none_or(|entry| entry.configuration != process.configuration)
            }) {
                return Err(RestartError::Slot {
                    slot,
                    path: self.control.launch(slot)?.data_directory.clone(),
                    reason: "a restore occupant differs from the selected launch",
                });
            }
            occupants
        } else {
            self.control.occupants(slot)?
        };
        if occupants.len() > 1 {
            return Err(RestartError::Slot {
                slot,
                path: self.control.launch(slot)?.data_directory.clone(),
                reason: "multiple processes occupy a restore volume",
            });
        }
        Ok(occupants.first().copied())
    }

    pub(in crate::restart) fn prepare_workspace(
        &self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        self.check_rehearsal(&plan.source, &plan.target, &plan.backup)?;
        let root = rehearsal_root(plan, generation);
        reserve_rehearsal(&root, plan)
    }

    fn check_rehearsal(
        &self,
        source: &PinnedBuild,
        target: &PinnedBuild,
        backup: &BackupSettings,
    ) -> Result<(), ExecutorError> {
        if source.identity.key.wire.0 < 18 || target.identity.key.wire.0 < 20 {
            let _auditor = historical_auditor()?;
        }
        for build in [source, target] {
            for mut launch in launches_for(&self.settings.launches, build) {
                resolve_environment(&mut launch)?;
                let _roster = rehearsal_roster(
                    &launch,
                    self.control.slots().collect(),
                    self.settings
                        .endpoints
                        .iter()
                        .find(|endpoint| endpoint.slot == launch.slot),
                )?;
                if has_stored_roster(&launch.data_directory) && build.identity.key.wire.0 < 20 {
                    return Err(unavailable(
                        "the selected server cannot isolate stored voter endpoints".to_owned(),
                    ));
                }
            }
        }
        self.check_stores(source, target, &backup.object_stores)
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

    fn isolated(
        &self,
        build: &PinnedBuild,
        root: &Path,
        stores: &[PathBuf],
        ports: &Ports,
    ) -> Result<RestartSettings, ExecutorError> {
        let mut settings = self.settings.clone();
        settings.launches = clone_launches(&settings.launches, build, root)?;
        for endpoint in &mut settings.endpoints {
            let own = ports
                .get(&endpoint.slot)
                .ok_or_else(|| unavailable(format!("no clone ports for {}", endpoint.slot)))?;
            endpoint.tcp = format!("127.0.0.1:{}", own.tcp);
            let https = endpoint
                .http
                .as_ref()
                .is_some_and(|url| url.starts_with("https://"));
            if https && endpoint.http_tls.is_none() {
                let name = endpoint
                    .http
                    .as_ref()
                    .and_then(|base| reqwest::Url::parse(base).ok())
                    .and_then(|url| url.host_str().map(str::to_owned))
                    .ok_or_else(|| unavailable("invalid rehearsal HTTPS identity".into()))?;
                endpoint.http_tls = Some(TlsSettings {
                    server_name: name,
                    ca_file: None,
                });
            }
            let scheme = if https { "https" } else { "http" };
            endpoint.http = Some(format!("{scheme}://127.0.0.1:{}", own.http));
        }
        for launch in &mut settings.launches {
            store::isolate(launch, root, stores)?;
            if ports.len() == 32 {
                let _previous = launch.environment.insert(
                    "__IGGY_REHEARSAL_PORTS".into(),
                    root.join(CLONE_PORTS).display().to_string(),
                );
            }
            isolate_nodes(
                launch,
                ports,
                settings
                    .endpoints
                    .iter()
                    .find(|endpoint| endpoint.slot == launch.slot),
            )?;
        }
        Ok(settings)
    }

    async fn rehearse_build(
        &self,
        plan: &CoordinatedPlan,
        build: &PinnedBuild,
        backup: &BackupRecord,
        root: &Path,
        check: LedgerCheck<'_>,
    ) -> Result<CloneRun, ExecutorError> {
        for attempt in 1..=REHEARSAL_ATTEMPTS {
            let result = self.boot_clones(plan, build, backup, root, check).await;
            let collision = result.is_err()
                && self.settings.launches.iter().any(|launch| {
                    let path = root.join(format!("node-{}.log", launch.slot.0));
                    fs::read_to_string(path).is_ok_and(|log| {
                        log.contains("Address already in use") || log.contains("AddrInUse")
                    })
                });
            check_reservation(
                root.parent()
                    .ok_or_else(|| unavailable("no rehearsal generation".into()))?,
                plan,
            )?;
            self.clear_rehearsal(root, build, &plan.backup.object_stores)
                .await?;
            if collision && attempt < REHEARSAL_ATTEMPTS {
                tracing::warn!(
                    attempt,
                    "A rehearsal listener was taken before bind, retrying on fresh ports"
                );
                continue;
            }
            return result;
        }
        Err(unavailable(
            "no rehearsal attempt was configured".to_owned(),
        ))
    }

    async fn boot_clones(
        &self,
        plan: &CoordinatedPlan,
        build: &PinnedBuild,
        backup: &BackupRecord,
        root: &Path,
        check: LedgerCheck<'_>,
    ) -> Result<CloneRun, ExecutorError> {
        let templates = clone_launches(&self.settings.launches, build, root)?;
        let reserve = plan
            .backup
            .reserve
            .checked_add(swap::growth(plan)?)
            .ok_or_else(swap::overflow)?;
        prepare_clones(&templates, backup, root, reserve).await?;
        let dynamic = self
            .settings
            .launches
            .iter()
            .any(|entry| has_stored_roster(&entry.data_directory));
        let (ports, mut listeners) = if dynamic {
            reserve_ports((0..32).map(NodeSlot))?
        } else {
            reserve_ports(self.control.slots())?
        };
        store_ports(root, &ports)?;
        let settings = self.isolated(build, root, &plan.backup.object_stores, &ports)?;
        let launches = settings.launches.clone();
        let isolated = Self::new(settings)?;
        let auditor = (matches!(check, LedgerCheck::Stable) && build.identity.key.wire.0 < 18)
            .then(historical_auditor)
            .transpose()?
            .map(|id| (id.path, id.digest));
        let planned_copies: BTreeMap<NodeSlot, usize> = launches
            .iter()
            .map(|launch| {
                (
                    launch.slot,
                    super::planned_copies_for_slot(plan, launch.slot),
                )
            })
            .collect();
        let metadata = clone_preflight(
            &launches,
            &planned_copies,
            check,
            self.settings.boot_budget,
            build.digest,
            auditor,
        )
        .await?;
        let mut supervisor = Supervisor::new(launches.clone())?;
        let mut processes = BTreeMap::new();
        for launch in &launches {
            drop(listeners.remove(&launch.slot));
            let process = match supervisor.start(launch.slot, &build.executable, build.digest) {
                Ok(process) => process,
                Err(error) => {
                    isolated.stop_clones(&mut supervisor).await?;
                    return Err(error.into());
                }
            };
            let _previous = processes.insert(launch.slot, process);
        }
        let result = isolated
            .await_set(
                &mut supervisor,
                &launches,
                build,
                &processes,
                &plan.canaries,
                check,
            )
            .await;
        isolated.stop_clones(&mut supervisor).await?;
        let (served, _, release) = result?;
        let mut growth = 0;
        for launch in &launches {
            let before = backup.slots.get(&launch.slot).map_or(0, |copy| copy.bytes);
            let after = staging::tree_bytes(&launch.data_directory)?;
            growth = growth.max(after.saturating_sub(before));
        }
        for (index, store) in backup.object_stores.iter().enumerate() {
            let after = staging::tree_bytes(&root.join(format!("store-{index}")))?;
            growth = growth.max(after.saturating_sub(store.bytes));
        }
        Ok(CloneRun {
            served,
            metadata,
            growth,
            release,
        })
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
    ) -> Result<(Ledger, usize, Option<ReleaseState>), ExecutorError> {
        let deadline = Instant::now() + self.settings.boot_budget;
        let mut previous = None;
        let mut last_failure = String::from("nothing was observed");
        let mut observed = Observations::default();
        if let LedgerCheck::Prefix(_, planned) = check {
            // A service manager may have started an untouched slot without a supervisor log.
            for (slot, process) in processes {
                if planned.get(slot).and_then(|choice| choice.process) == Some(*process) {
                    let _existing = observed.existing.insert(*slot);
                }
            }
        }
        let result = timeout_at(deadline, async {
            loop {
                if Instant::now() >= deadline {
                    break Err(refused(ExecutorRefusal::StartFailed, last_failure.clone()));
                }
                let observation = match SdkClusterControl::new(
                    self.settings.endpoints.clone(),
                    self.settings.credentials.clone(),
                    self.settings.call_timeout,
                ) {
                    Ok(control) => {
                        Self::observe_set(
                            &control, supervisor, launches, build, processes, &observed,
                        )
                        .await
                    }
                    Err(error) => Err(Observation::Pending(error.to_string())),
                };
                let result = match observation {
                    Ok(release) => {
                        observed.release = release;
                        self.read_ledger(canaries, &mut observed, check).await
                    }
                    Err(error) => Err(error),
                };
                if Instant::now() >= deadline {
                    break Err(refused(ExecutorRefusal::StartFailed, last_failure.clone()));
                }
                match result {
                    Ok(additional) => {
                        let count = message_count(&observed.sample);
                        if !matches!(check, LedgerCheck::Stable) || previous == Some(count) {
                            let sample = std::mem::take(&mut observed.sample);
                            break Ok((sample, additional, observed.release));
                        }
                        previous = Some(count);
                    }
                    Err(Observation::Fatal(detail)) => {
                        break Err(refused(ExecutorRefusal::StartFailed, detail));
                    }
                    Err(Observation::Pending(detail)) => {
                        previous = None;
                        last_failure = detail;
                    }
                }
                sleep(self.settings.poll_interval).await;
            }
        })
        .await
        .unwrap_or_else(|_| Err(refused(ExecutorRefusal::StartFailed, last_failure)));
        let _disconnected =
            timeout_at(deadline, observed.disconnect(self.settings.call_timeout)).await;
        result
    }

    async fn observe_set(
        control: &impl ClusterControl,
        supervisor: &mut Supervisor,
        launches: &[SlotLaunch],
        build: &PinnedBuild,
        processes: &BTreeMap<NodeSlot, ProcessIdentity>,
        observed: &Observations,
    ) -> Result<Option<ReleaseState>, Observation> {
        let wire = build.identity.key.wire.0;
        let pending =
            |error: crate::cluster_control::ControlError| Observation::Pending(error.to_string());
        let members = control.members().await.map_err(pending)?;
        let floor = control
            .applied_position(members.observer)
            .await
            .map_err(pending)?;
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
            if !observed.existing.contains(slot) {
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
            }
            let proof = control
                .rejoin_evidence(*slot, floor, process.pid.0)
                .await
                .map_err(pending)?;
            if !proof.partitions_settled() {
                return Err(Observation::Pending(format!(
                    "{slot} has unsettled partition copies: {proof:?}"
                )));
            }
        }
        let release = observation::set_release_state(control, build, &members)
            .await
            .map_err(pending)?;
        if !members.primary || control.members().await.map_err(pending)? != members {
            return Err(Observation::Pending(
                "metadata leadership or membership changed during verification".into(),
            ));
        }
        Ok(release)
    }

    async fn stop_clones(&self, supervisor: &mut Supervisor) -> Result<(), ExecutorError> {
        let grace = self.settings.grace;
        let slots: Vec<NodeSlot> = supervisor.slots().collect();
        let mut failure = None;
        for slot in slots {
            let occupants = match supervisor.occupants(slot) {
                Ok(found) => found,
                Err(error) => {
                    failure = Some(ExecutorError::from(error));
                    continue;
                }
            };
            for occupant in occupants {
                let executable = &supervisor.launch(slot)?.executable;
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
                if let Err(error) = supervisor
                    .stop_async(&occupant, grace, self.settings.poll_interval)
                    .await
                {
                    failure = Some(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Stop whatever an interrupted rehearsal left running under `root` and remove it.
    async fn clear_rehearsal(
        &self,
        root: &Path,
        build: &PinnedBuild,
        stores: &[PathBuf],
    ) -> Result<(), ExecutorError> {
        if !root
            .try_exists()
            .map_err(|error| unavailable(error.to_string()))?
        {
            return Ok(());
        }
        if root.is_symlink() || !root.is_dir() {
            return Err(unavailable(format!(
                "invalid rehearsal directory {}",
                root.display()
            )));
        }
        let path = root.join(CLONE_PORTS);
        let launches = match fs::read(&path) {
            Ok(bytes) => {
                let ports = serde_json::from_slice(&bytes).map_err(|error| {
                    unavailable(format!("cannot read {}: {error}", path.display()))
                })?;
                self.isolated(build, root, stores, &ports)?.launches
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                clone_launches(&self.settings.launches, build, root)?
            }
            Err(error) => {
                return Err(unavailable(format!(
                    "cannot read {}: {error}",
                    path.display()
                )));
            }
        };
        let mut leftovers = Supervisor::new(
            launches
                .into_iter()
                .filter(|launch| launch.data_directory.exists()),
        )?;
        self.stop_clones(&mut leftovers).await?;
        fs::remove_dir_all(root)
            .map_err(|error| unavailable(format!("cannot remove {}: {error}", root.display())))
    }
}

#[async_trait]
impl RestartExecutor for LocalRestartExecutor {
    async fn recover_stop(
        &mut self,
        plan: &CoordinatedPlan,
        slot: NodeSlot,
    ) -> Result<(), ExecutorError> {
        let report = self
            .preflight(
                slot,
                &plan.source,
                super::planned_copies_for_slot(plan, slot),
            )
            .await?;
        super::preflight::verify_recovery(&report, slot, plan).map_err(unavailable)
    }

    async fn verify_stopped(
        &mut self,
        plan: &CoordinatedPlan,
        backup: &BackupRecord,
    ) -> Result<(), ExecutorError> {
        check_quiescent(plan, None)?;
        verify_originals(plan, backup).await
    }

    async fn prepare_rehearsal(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        self.prepare_workspace(plan, generation)?;
        let _bytes = swap::check_restart(&plan.slots, &plan.backup)
            .map_err(|error| unavailable(error.to_string()))?;
        let accepted = &plan
            .assessment
            .as_ref()
            .ok_or_else(|| unavailable("no restart assessment".into()))?
            .observation;
        let current = self
            .observe_cluster(accepted.lifetime, &plan.slots, &plan.source)
            .await
            .map_err(|error| unavailable(error.to_string()))?;
        if current.activation_level != accepted.activation_level
            || current.pending_activation != accepted.pending_activation
            || current.replica_auth != accepted.replica_auth
            || current.slots != accepted.slots
            || current.groups != accepted.groups
            || current.committed_groups != accepted.committed_groups
            || !current.pending_operations.is_empty()
        {
            return Err(unavailable(
                "release, authentication, membership, placement or readiness changed since assessment".into(),
            ));
        }
        Ok(())
    }

    async fn clear_clones(
        &mut self,
        plan: &CoordinatedPlan,
        generation: PlanGeneration,
    ) -> Result<(), ExecutorError> {
        if plan.kind == super::CoordinatedKind::Restart {
            let root = rehearsal_root(plan, generation);
            check_reservation(&root, plan)?;
            self.clear_rehearsal(
                &root.join("source"),
                &plan.source,
                &plan.backup.object_stores,
            )
            .await?;
            self.clear_rehearsal(
                &root.join("target"),
                &plan.target,
                &plan.backup.object_stores,
            )
            .await?;
        }
        Ok(())
    }
    async fn release_state(
        &mut self,
        plan: &CoordinatedPlan,
    ) -> Result<ReleaseState, ExecutorError> {
        let lifetime = plan
            .assessment
            .as_ref()
            .ok_or_else(|| unavailable("no restart assessment".into()))?
            .observation
            .lifetime;
        // The metadata primary may have stopped with the previous slot, so
        // wait for the remaining voters to elect another.
        let budget = self.settings.boot_budget;
        let this = &*self;
        read_release_within(Instant::now() + budget, this.settings.poll_interval, || {
            this.live_release_state(lifetime, &plan.source)
        })
        .await
    }

    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        Ok(self.control.occupants(slot)?)
    }

    async fn occupants_for(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        selected: Option<&Selection>,
    ) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        let supervisor = self.supervisor_for(build)?;
        let occupants = supervisor.occupants(slot)?;
        if let (Some(selection), [process]) = (selected, occupants.as_slice()) {
            selection
                .check_launch(
                    slot,
                    build.digest,
                    supervisor.configuration_digest(slot)?,
                    &mut FileSelectors,
                )
                .map_err(|error| refused(ExecutorRefusal::StartFailed, error.to_string()))?;
            let launch = supervisor.launch(slot)?;
            if selection.slots[&slot].data_directory != launch.data_directory
                || process.configuration != selection.slots[&slot].configuration
                || process.executable != build.digest
            {
                return Err(refused(
                    ExecutorRefusal::IdentityMismatch,
                    format!("the occupant of {slot} differs from the selected launch"),
                ));
            }
            crate::supervisor::verify_inherited_lease(launch, process)?;
            let log = fs::metadata(&launch.log_file).map_err(|error| {
                unavailable(format!(
                    "cannot inspect the boot log {} for {slot}: {error}",
                    launch.log_file.display()
                ))
            })?;
            let stdout =
                fs::metadata(format!("/proc/{}/fd/1", process.pid.0)).map_err(|error| {
                    unavailable(format!(
                        "cannot inspect stdout of PID {} on {slot}: {error}",
                        process.pid.0
                    ))
                })?;
            verify_boot_identity(
                slot,
                &log,
                &stdout,
                logged_wire(&launch.log_file),
                build.identity.key.wire.0,
                || supervisor.probe(process),
            )?;
        }
        Ok(occupants)
    }

    fn start_settle_budget(&self) -> Duration {
        self.settings.boot_budget
    }

    fn start_settle_poll_interval(&self) -> Duration {
        self.settings.poll_interval
    }

    async fn stop(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        self.control
            .stop_async(process, self.settings.grace, self.settings.poll_interval)
            .await
    }

    async fn exited(
        &mut self,
        process: &ProcessIdentity,
        pending_stop: bool,
    ) -> Result<bool, ExecutorError> {
        let deadline = Instant::now() + self.settings.grace;
        while self.control.probe(process)? == ProcessState::Running {
            if !pending_stop || Instant::now() >= deadline {
                return Ok(false);
            }
            sleep(
                self.settings
                    .poll_interval
                    .min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
        Ok(true)
    }

    async fn sample(&mut self, canaries: &[Canary]) -> Result<Ledger, ExecutorError> {
        let mut observed = Observations::default();
        let result = self
            .read_ledger(canaries, &mut observed, LedgerCheck::Stable)
            .await
            .map(|_| std::mem::take(&mut observed.sample))
            .map_err(|error| match error {
                Observation::Pending(detail) | Observation::Fatal(detail) => {
                    ExecutorError::Uncertain(detail)
                }
            });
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
        check_quiescent(plan, None)?;
        let mut slots = BTreeMap::new();
        let mut object_stores = Vec::with_capacity(plan.backup.object_stores.len());
        let reserve = plan.backup.reserve;
        let jobs = plan
            .slots
            .iter()
            .map(|(slot, planned)| {
                (
                    Some(*slot),
                    planned.data_directory.clone(),
                    root.join(format!("node-{}", slot.0)),
                )
            })
            .chain(
                plan.backup
                    .object_stores
                    .iter()
                    .enumerate()
                    .map(|(index, store)| {
                        (
                            None,
                            store.clone(),
                            root.join(format!("object-store-{index}")),
                        )
                    }),
            );
        let jobs: Vec<_> = jobs.collect();
        let mut capacity = Capacity::default();
        for (_, source, target) in &jobs {
            capacity.include(&root, staging::remaining_bytes(source, target)?, reserve)?;
        }
        let clones = jobs.iter().try_fold(0_u64, |total, (_, source, _)| {
            total
                .checked_add(staging::tree_bytes(source)?)
                .ok_or_else(swap::overflow)
        })?;
        capacity.include(&plan.backup.rehearsal, clones, reserve)?;
        capacity.include(&plan.backup.rehearsal, swap::growth(plan)?, reserve)?;
        let copies = run_file_jobs(jobs, move |(slot, source, target)| {
            Ok((slot, back_up_tree(&source, &target, reserve)?))
        })
        .await?;
        for (slot, copy) in copies {
            if let Some(slot) = slot {
                let _previous = slots.insert(slot, copy);
            } else {
                object_stores.push(copy);
            }
        }
        check_quiescent(plan, None)?;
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
        let root = rehearsal_root(plan, generation);
        let source_root = root.join("source");
        let target_root = root.join("target");
        self.clear_clones(plan, generation).await?;
        let CloneRun {
            served: cutoff,
            metadata,
            release,
            ..
        } = self
            .rehearse_build(
                plan,
                &plan.source,
                backup,
                &source_root,
                LedgerCheck::Stable,
            )
            .await?;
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

        let CloneRun { growth, .. } = self
            .rehearse_build(
                plan,
                &plan.target,
                backup,
                &target_root,
                LedgerCheck::Exact(&cutoff),
            )
            .await?;
        if growth > plan.backup.growth_allowance {
            return Err(refused(
                ExecutorRefusal::StartFailed,
                format!(
                    "a clone grew by {growth} bytes on the target, the allowance is {}",
                    plan.backup.growth_allowance
                ),
            ));
        }
        self.check_growth(plan, backup, growth)?;
        verify_originals(plan, backup).await?;
        store_recovery(plan, generation, backup, &cutoff)?;
        Ok(RehearsalReport {
            cutoff,
            metadata,
            growth,
            release,
        })
    }

    fn check_growth(
        &self,
        plan: &CoordinatedPlan,
        backup: &BackupRecord,
        growth: u64,
    ) -> Result<(), ExecutorError> {
        swap::check_live_space(backup, plan.backup.reserve, growth)
    }

    async fn preflight(
        &mut self,
        slot: NodeSlot,
        build: &PinnedBuild,
        planned_copies: usize,
    ) -> Result<String, ExecutorError> {
        let launch = self.supervisor_for(build)?.launch(slot)?.clone();
        let report = run_preflight(
            &launch,
            self.settings.boot_budget,
            build.digest,
            planned_copies,
        )
        .await?;
        if build.identity.key.wire.0 >= 20 || !report.contains("Replica ") {
            return Ok(report);
        }
        let auditor = historical_auditor()?;
        let mut audit = launch;
        audit.executable = auditor.path;
        let evidence = run_preflight(
            &audit,
            self.settings.boot_budget,
            auditor.digest,
            planned_copies,
        )
        .await?;
        Ok(format!(
            "{report}\nIGGY_PREFLIGHT_AUDIT {}\n{evidence}",
            auditor.digest
        ))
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

    async fn inspect_selectors(
        &mut self,
        selection: Option<&Selection>,
    ) -> Result<(), SelectionError> {
        let directories = self
            .settings
            .launches
            .iter()
            .map(|launch| (launch.slot, launch.data_directory.clone()))
            .collect();
        selection::inspect(selection, &directories, &mut FileSelectors)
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
            if occupants.as_slice() != [*process] || process.executable != build.digest {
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
        let (_, additional_messages, release) = self
            .await_set(
                &mut supervisor,
                &launches,
                build,
                processes,
                &plan.canaries,
                LedgerCheck::Prefix(expected, &plan.slots),
            )
            .await?;
        Ok(StartReport {
            processes: processes.clone(),
            wire: build.identity.key.wire.0,
            additional_messages,
            ledger: expected.clone(),
            release,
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
        let check_stopped = || check_quiescent(plan, Some(generation));
        check_stopped()?;
        swap::check_remaining(&recovery.backup, generation, plan.backup.reserve)?;
        let mut superseded = BTreeMap::new();
        let mut object_stores = Vec::with_capacity(recovery.backup.object_stores.len());
        let reserve = plan.backup.reserve;
        let jobs = recovery
            .backup
            .slots
            .iter()
            .map(|(slot, copy)| (Some(*slot), copy.clone()))
            .chain(
                recovery
                    .backup
                    .object_stores
                    .iter()
                    .map(|copy| (None, copy.clone())),
            );
        let swaps = run_file_jobs(jobs.collect(), move |(slot, copy)| {
            Ok((
                slot,
                stage_swap(
                    &copy.generation,
                    copy.manifest,
                    &copy.source,
                    generation,
                    reserve,
                )?,
            ))
        })
        .await?;
        for (_, swap) in &swaps {
            swap.verify()?;
        }
        for (slot, swap) in swaps {
            let kept = swap.install(check_stopped)?;
            if let Some(slot) = slot {
                let _previous = superseded.insert(slot, kept);
            } else {
                object_stores.push(kept);
            }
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
        canaries_verified: true,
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
        slot_copies: plan
            .slots
            .keys()
            .map(|&slot| (slot, super::planned_copies_for_slot(plan, slot)))
            .collect(),
    };
    record
        .store(&recovery_record_path(&plan.backup.root, generation))
        .map_err(|error| refused(ExecutorRefusal::Unavailable, error.to_string()))?;
    Ok(())
}

/// Read the release state with `read` until it answers, retrying a failed
/// request every `poll_interval`. One deadline bounds every read and every
/// pause, so an answer that arrives after it is never accepted.
async fn read_release_within<F>(
    deadline: Instant,
    poll_interval: Duration,
    mut read: impl FnMut() -> F,
) -> Result<ReleaseState, ExecutorError>
where
    F: Future<Output = Result<ReleaseState, RestartError>>,
{
    let mut last = None;
    let attempts = async {
        loop {
            match read().await {
                Ok(state) => return Ok(state),
                Err(RestartError::Request(error)) => {
                    tracing::debug!("The release state cannot be read yet: {error}");
                    last = Some(error);
                    sleep(poll_interval).await;
                }
                Err(error) => return Err(unavailable(error.to_string())),
            }
        }
    };
    let outcome = timeout_at(deadline, attempts).await;
    outcome.unwrap_or_else(|_| {
        Err(unavailable(last.map_or_else(
            || "the release state read did not answer in time".to_owned(),
            |error| format!("the release state could not be read in time: {error}"),
        )))
    })
}

fn worker_failure(error: &tokio::task::JoinError) -> ExecutorError {
    ExecutorError::Uncertain(error.to_string())
}

fn rehearsal_root(plan: &CoordinatedPlan, generation: PlanGeneration) -> PathBuf {
    plan.backup.rehearsal.join(format!("g{}", generation.0))
}

fn reservation(root: &Path, plan: &CoordinatedPlan) -> Result<Digest, ExecutorError> {
    let directory = staging::entry_metadata(root)?;
    if !directory.is_dir() || directory.mode() & 0o077 != 0 {
        return Err(unavailable(format!(
            "{} is not a private rehearsal directory",
            root.display()
        )));
    }
    let bytes = serde_json::to_vec(&(root, directory.dev(), directory.ino(), plan))
        .map_err(|error| unavailable(error.to_string()))?;
    Ok(Digest::of(&bytes))
}

fn check_reservation(root: &Path, plan: &CoordinatedPlan) -> Result<(), ExecutorError> {
    let marker = root.with_extension("owner");
    let expected = reservation(root, plan)?;
    if marker.is_symlink() || !fs::read(&marker).is_ok_and(|bytes| bytes == expected.0) {
        return Err(unavailable(format!(
            "{} is not reserved for this restart",
            root.display()
        )));
    }
    Ok(())
}

fn reserve_rehearsal(root: &Path, plan: &CoordinatedPlan) -> Result<(), ExecutorError> {
    let failed = |error| unavailable(format!("cannot reserve {}: {error}", root.display()));
    let marker = root.with_extension("owner");
    match fs::DirBuilder::new().mode(0o700).create(root) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if marker.try_exists().map_err(failed)? || marker.is_symlink() {
                return check_reservation(root, plan);
            }
            if !staging::entry_metadata(root)?.is_dir()
                || fs::read_dir(root).map_err(failed)?.next().is_some()
            {
                return Err(unavailable(format!(
                    "{} is not an empty rehearsal directory",
                    root.display()
                )));
            }
        }
        Err(error) => return Err(failed(error)),
    }
    let digest = reservation(root, plan)?;
    let mut owner = tempfile::NamedTempFile::new_in(&plan.backup.rehearsal).map_err(failed)?;
    std::io::Write::write_all(&mut owner, &digest.0).map_err(failed)?;
    owner.as_file().sync_all().map_err(failed)?;
    File::open(root)
        .and_then(|directory| directory.sync_all())
        .map_err(failed)?;
    let _published = owner
        .persist_noclobber(marker)
        .map_err(|error| failed(error.error))?;
    File::open(&plan.backup.rehearsal)
        .and_then(|directory| directory.sync_all())
        .map_err(failed)
}

async fn prepare_clones(
    launches: &[SlotLaunch],
    backup: &BackupRecord,
    root: &Path,
    reserve: u64,
) -> Result<(), ExecutorError> {
    fs::create_dir(root).map_err(|error| {
        refused(
            ExecutorRefusal::Unavailable,
            format!("cannot create {}: {error}", root.display()),
        )
    })?;
    let required = backup
        .slots
        .values()
        .chain(&backup.object_stores)
        .try_fold(reserve, |total, copy| {
            total.checked_add(copy.bytes).ok_or_else(swap::overflow)
        })?;
    let available = fs2::available_space(root).map_err(|source| {
        unavailable(format!(
            "cannot measure free space at {}: {source}",
            root.display()
        ))
    })?;
    if required > available {
        return Err(StagingError::InsufficientSpace {
            path: root.to_owned(),
            required,
            available,
        }
        .into());
    }
    let mut jobs = Vec::with_capacity(backup.object_stores.len() + launches.len());
    for (index, copy) in backup.object_stores.iter().enumerate() {
        jobs.push((
            copy.generation.clone(),
            copy.manifest,
            root.join(format!("store-{index}")),
        ));
    }
    for launch in launches {
        let copy = backup.slots.get(&launch.slot).ok_or_else(|| {
            refused(
                ExecutorRefusal::Unavailable,
                format!("the backup has no copy of {}", launch.slot),
            )
        })?;
        jobs.push((
            copy.generation.clone(),
            copy.manifest,
            launch.data_directory.clone(),
        ));
    }
    let _copied = run_file_jobs(jobs, |(source, manifest, directory)| {
        staging::rehearsal_copy(&source, manifest, &directory)?;
        Ok(())
    })
    .await?;
    Ok(())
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
        let resolved = fs::canonicalize(root).map_err(|source| RestartError::Io {
            path: root.clone(),
            source,
        })?;
        let current = staging::entry_metadata(&resolved)?.dev();
        if device == Some(current)
            && let Some(same) = volumes.first_mut()
        {
            same.required = same.required.saturating_add(required);
            continue;
        }
        device = Some(current);
        volumes.push(VolumeCapacity {
            filesystem: current,
            slots: BTreeSet::new(),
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
        if path.is_symlink() {
            return Err(RestartError::InvalidPlan(
                "a coordinated restart path cannot end in a symbolic link",
            ));
        }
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

const fn unavailable(detail: String) -> ExecutorError {
    refused(ExecutorRefusal::Unavailable, detail)
}

fn resolve_environment(launch: &mut SlotLaunch) -> Result<(), ExecutorError> {
    let _path = launch
        .environment
        .entry(DATA_PATH_VARIABLE.into())
        .or_insert_with(|| launch.data_directory.display().to_string());
    launch.environment.extend(launch.file_environment()?);
    let _previous = launch
        .environment
        .insert(ENV_PATH_VARIABLE.into(), "/dev/null".into());
    launch.configuration = launch.configuration_file()?;
    let config = launch_config(launch)?;
    let path = launch
        .environment
        .get(DATA_PATH_VARIABLE)
        .filter(|value| !value.is_empty())
        .map(String::as_str)
        .or_else(|| config.get("path").and_then(toml::Value::as_str))
        .unwrap_or("local_data");
    let effective = launch.working_directory.join(path);
    let planned = fs::canonicalize(&launch.data_directory).map_err(|error| {
        unavailable(format!(
            "cannot resolve data_directory for {}: {error}",
            launch.slot
        ))
    })?;
    if !fs::canonicalize(&effective).is_ok_and(|directory| directory == planned) {
        return Err(unavailable(format!(
            "the data path {} for {} must resolve to data_directory {}",
            effective.display(),
            launch.slot,
            planned.display()
        )));
    }
    let level = launch
        .environment
        .get("RUST_LOG")
        .or_else(|| {
            launch
                .environment
                .get("IGGY_LOGGING_LEVEL")
                .filter(|value| !value.is_empty())
        })
        .map(String::as_str)
        .or_else(|| config.get("logging")?.get("level")?.as_str())
        .unwrap_or("info");
    let filter = EnvFilter::try_new(level)
        .map_err(|_| unavailable(format!("invalid logging filter for {}", launch.slot)))?;
    let enabled = tracing::subscriber::with_default(
        Registry::default().with(filter),
        || tracing::event_enabled!(target: "server::boot", tracing::Level::INFO),
    );
    if !enabled {
        return Err(unavailable(format!(
            "enable INFO for server::boot on {} to verify the replica wire revision",
            launch.slot
        )));
    }
    Ok(())
}

fn launch_config(launch: &SlotLaunch) -> Result<toml::Table, ExecutorError> {
    let contents = launch
        .configuration
        .as_ref()
        .map(|path| {
            fs::read_to_string(path)
                .map_err(|error| unavailable(format!("cannot read {}: {error}", path.display())))
        })
        .transpose()?;
    toml::from_str(contents.as_deref().unwrap_or(DEFAULT_CONFIG))
        .map_err(|_| unavailable(format!("invalid server configuration for {}", launch.slot)))
}

fn check_transports(
    launch: &SlotLaunch,
    config: &toml::Table,
    endpoint: Option<&ClusterEndpoint>,
) -> Result<(), ExecutorError> {
    check_client_auth(launch, config)?;
    for (transport, variable) in [
        ("http", "IGGY_HTTP_TLS_ENABLED"),
        ("tcp", "IGGY_TCP_TLS_ENABLED"),
    ] {
        let tls = tls_enabled(launch, config, transport, variable)?;
        let required = endpoint.is_some_and(|endpoint| {
            if transport == "http" {
                endpoint
                    .http
                    .as_ref()
                    .is_some_and(|base| base.starts_with("https://"))
            } else {
                endpoint.tcp_tls.is_some()
            }
        });
        if tls != required {
            return Err(unavailable(format!(
                "cannot verify {} over {} during rehearsal",
                launch.slot,
                if transport == "http" {
                    "HTTPS"
                } else {
                    "TCP with TLS"
                }
            )));
        }
        // The supervisor reaches every node through the Rust SDK, which cannot
        // present a client certificate. A target that requires one passes the
        // check above and only fails once every voter has stopped.
        if transport == "tcp" && tls && requires_client_certificate(launch, config) {
            return Err(unavailable(format!(
                "cannot verify {} over TCP with TLS while it requires client certificates",
                launch.slot
            )));
        }
    }
    Ok(())
}

/// The server refuses to boot with a checked client auth mode that has no TCP
/// TLS listener or no readable CA bundle. Rehearsal would only find out after
/// every voter has stopped, so the same conditions are checked up front.
fn check_client_auth(launch: &SlotLaunch, config: &toml::Table) -> Result<(), ExecutorError> {
    let Some(mode) = client_auth_mode(launch, config) else {
        return Ok(());
    };
    match mode {
        "disabled" => return Ok(()),
        "optional" | "required" => {}
        other => {
            return Err(unavailable(format!(
                "{} has tcp.tls.client_auth.mode = \"{other}\", which is not disabled, optional or required",
                launch.slot
            )));
        }
    }
    let tcp_enabled = environment_flag(launch, "IGGY_TCP_ENABLED")?.unwrap_or_else(|| {
        config
            .get("tcp")
            .and_then(|tcp| tcp.get("enabled"))
            .is_none_or(|value| value.as_bool() != Some(false))
    });
    if !tcp_enabled || !tls_enabled(launch, config, "tcp", "IGGY_TCP_TLS_ENABLED")? {
        return Err(unavailable(format!(
            "{} has tcp.tls.client_auth.mode = \"{mode}\", which needs TCP and TCP TLS to be enabled",
            launch.slot
        )));
    }
    let ca_file = client_auth_ca_file(launch, config)
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            unavailable(format!(
                "{} has tcp.tls.client_auth.mode = \"{mode}\" without a tcp.tls.client_auth.ca_file",
                launch.slot
            ))
        })?;
    let path = launch.working_directory.join(ca_file);
    if !fs::metadata(&path).is_ok_and(|metadata| metadata.is_file())
        || fs::File::open(&path).is_err()
    {
        return Err(unavailable(format!(
            "{} cannot read the client CA file {}",
            launch.slot,
            path.display()
        )));
    }
    Ok(())
}

fn client_auth_ca_file<'a>(launch: &'a SlotLaunch, config: &'a toml::Table) -> Option<&'a str> {
    environment_override(launch, CLIENT_AUTH_CA_FILE_VARIABLE)
        .or_else(|| client_auth_setting(config, "ca_file"))
}

/// The value the server will see for `name`. It skips an empty variable, so
/// the file value applies, and so must this check.
fn environment_override<'a>(launch: &'a SlotLaunch, name: &str) -> Option<&'a str> {
    launch
        .environment
        .get(name)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
}

fn tls_enabled(
    launch: &SlotLaunch,
    config: &toml::Table,
    transport: &str,
    variable: &str,
) -> Result<bool, ExecutorError> {
    Ok(environment_flag(launch, variable)?.unwrap_or_else(|| {
        config
            .get(transport)
            .and_then(|section| section.get("tls"))
            .and_then(|tls| tls.get("enabled"))
            .is_some_and(|value| value.as_bool() != Some(false))
    }))
}

/// The server reads a flag only as `true` or `false` and refuses to boot on
/// anything else, so the supervisor must not guess a meaning for it.
fn environment_flag(launch: &SlotLaunch, name: &str) -> Result<Option<bool>, ExecutorError> {
    match environment_override(launch, name) {
        None => Ok(None),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(Some(true)),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(Some(false)),
        Some(value) => Err(unavailable(format!(
            "{name} = \"{value}\" for {} must be true or false",
            launch.slot
        ))),
    }
}

fn client_auth_mode<'a>(launch: &'a SlotLaunch, config: &'a toml::Table) -> Option<&'a str> {
    environment_override(launch, CLIENT_AUTH_MODE_VARIABLE)
        .or_else(|| client_auth_setting(config, "mode"))
}

fn requires_client_certificate(launch: &SlotLaunch, config: &toml::Table) -> bool {
    client_auth_mode(launch, config).is_some_and(|mode| mode.eq_ignore_ascii_case("required"))
}

fn client_auth_setting<'a>(config: &'a toml::Table, key: &str) -> Option<&'a str> {
    config
        .get("tcp")?
        .get("tls")?
        .get("client_auth")?
        .get(key)?
        .as_str()
}

/// A clone runs in its own directory, so a relative `ca_file` would no longer
/// find the bundle the original server reads from its working directory.
fn absolutize_client_auth_ca_file(launch: &mut SlotLaunch) -> Result<(), ExecutorError> {
    let config = launch_config(launch)?;
    // A server that does not check client certificates never reads the file,
    // and a build that predates the setting rejects the unknown variable.
    let checks_client_certificates = tls_enabled(launch, &config, "tcp", "IGGY_TCP_TLS_ENABLED")?
        && client_auth_mode(launch, &config)
            .is_some_and(|mode| !mode.eq_ignore_ascii_case("disabled"));
    if !checks_client_certificates {
        return Ok(());
    }
    let absolute = client_auth_ca_file(launch, &config)
        .map(str::trim)
        .filter(|path| !path.is_empty() && Path::new(path).is_relative())
        .map(|path| launch.working_directory.join(path).display().to_string());
    if let Some(absolute) = absolute {
        let _: Option<String> = launch
            .environment
            .insert(CLIENT_AUTH_CA_FILE_VARIABLE.to_owned(), absolute);
    }
    Ok(())
}

fn rehearsal_roster(
    launch: &SlotLaunch,
    mut slots: BTreeSet<NodeSlot>,
    endpoint: Option<&ClusterEndpoint>,
) -> Result<Vec<RosterNode>, ExecutorError> {
    let config = launch_config(launch)?;
    let stored = stored_roster(launch)?;
    let dynamic = has_stored_roster(&launch.data_directory);
    check_transports(launch, &config, endpoint)?;
    if config
        .get("geo")
        .and_then(|geo| geo.get("peers"))
        .is_some_and(|peers| !peers.as_array().is_some_and(Vec::is_empty))
        || launch
            .environment
            .iter()
            .any(|(key, value)| key.starts_with("IGGY_GEO_PEERS") && !value.is_empty())
    {
        return Err(unavailable(format!(
            "cannot rehearse {} with configured geo peers",
            launch.slot
        )));
    }
    let invalid = || {
        unavailable(format!(
            "the cluster roster of {} must name every deployment slot exactly once",
            launch.slot
        ))
    };
    let env = &launch.environment;
    let roster: Vec<RosterNode> = if let Some(nodes) = stored {
        nodes
    } else if env.keys().any(|key| key.starts_with(NODE_PREFIX)) {
        let mut entries = Vec::new();
        let indices: BTreeSet<_> = env
            .keys()
            .filter_map(|key| {
                key.strip_prefix(NODE_PREFIX)?
                    .split_once('_')
                    .map(|(index, _)| index)
            })
            .collect();
        for index in 0..indices.len() {
            let field = |key: &str| {
                env.get(&format!("{NODE_PREFIX}{index}_{key}"))
                    .filter(|value| !value.is_empty())
            };
            entries.push(RosterNode {
                name: field("NAME").ok_or_else(invalid)?.clone(),
                replica_id: field("REPLICA_ID")
                    .ok_or_else(invalid)?
                    .parse()
                    .map_err(|_| invalid())?,
                rack: field("RACK").cloned(),
            });
        }
        entries
    } else {
        config
            .get("cluster")
            .and_then(|cluster| cluster.get("nodes"))
            .cloned()
            .ok_or_else(invalid)?
            .try_into()
            .map_err(|_| invalid())?
    };
    let mut names = BTreeSet::new();
    if dynamic || slots.len() == 32 {
        slots = roster
            .iter()
            .map(|member| NodeSlot(member.replica_id))
            .collect();
        if slots.iter().any(|slot| slot.0 >= 32) || slots.is_empty() {
            return Err(invalid());
        }
    }
    if roster.iter().any(|entry| {
        entry.name.trim().is_empty()
            || !names.insert(&entry.name)
            || !slots.remove(&NodeSlot(entry.replica_id))
    }) || !slots.is_empty()
    {
        return Err(invalid());
    }
    Ok(roster)
}

fn isolate_nodes(
    launch: &mut SlotLaunch,
    ports: &Ports,
    endpoint: Option<&ClusterEndpoint>,
) -> Result<(), ExecutorError> {
    let roster = rehearsal_roster(launch, ports.keys().copied().collect(), endpoint)?;
    let own = ports
        .get(&launch.slot)
        .ok_or_else(|| unavailable(format!("missing ports for {}", launch.slot)))?;
    let env = &mut launch.environment;
    env.retain(|name, _| !name.starts_with(NODE_PREFIX));
    let _tcp = env.insert("IGGY_TCP_ADDRESS".into(), format!("127.0.0.1:{}", own.tcp));
    let _http = env.insert(
        "IGGY_HTTP_ADDRESS".into(),
        format!("127.0.0.1:{}", own.http),
    );
    let _telemetry = env.insert("IGGY_TELEMETRY_ENABLED".into(), "false".into());
    let _quic = env.insert("IGGY_QUIC_ENABLED".into(), "false".into());
    let _ws = env.insert("IGGY_WEBSOCKET_ENABLED".into(), "false".into());
    for (index, node) in roster.into_iter().enumerate() {
        let id = NodeSlot(node.replica_id);
        let assigned = ports
            .get(&id)
            .ok_or_else(|| unavailable(format!("missing ports for {id}")))?;
        for (field, value) in [
            ("NAME", node.name),
            ("REPLICA_ID", node.replica_id.to_string()),
            ("IP", "127.0.0.1".to_owned()),
            ("PORTS_TCP", assigned.tcp.to_string()),
            ("PORTS_HTTP", assigned.http.to_string()),
            ("PORTS_TCP_REPLICA", assigned.replica.to_string()),
        ] {
            let _previous = env.insert(format!("{NODE_PREFIX}{index}_{field}"), value);
        }
        if let Some(rack) = node.rack {
            let _previous = env.insert(format!("{NODE_PREFIX}{index}_RACK"), rack);
        }
    }
    Ok(())
}

type Reservations = BTreeMap<NodeSlot, Vec<TcpListener>>;

fn reserve_ports(
    slots: impl Iterator<Item = NodeSlot>,
) -> Result<(Ports, Reservations), ExecutorError> {
    let mut ports = Ports::new();
    let mut held = Reservations::new();
    for slot in slots {
        let mut listeners = Vec::with_capacity(3);
        let mut reserve = || {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .map_err(|error| unavailable(error.to_string()))?;
            let port = listener
                .local_addr()
                .map_err(|error| unavailable(error.to_string()))?
                .port();
            listeners.push(listener);
            Ok::<_, ExecutorError>(port)
        };
        let assigned = ClonePorts {
            tcp: reserve()?,
            http: reserve()?,
            replica: reserve()?,
        };
        let _entry = ports.insert(slot, assigned);
        let _bound = held.insert(slot, listeners);
    }
    Ok((ports, held))
}

fn store_ports(root: &Path, ports: &Ports) -> Result<(), ExecutorError> {
    // Reconstruct interrupted launches without saving credentials or other environment values.
    let path = root.join(CLONE_PORTS);
    let temporary = path.with_extension("tmp");
    let file = File::create(&temporary)
        .map_err(|error| unavailable(format!("cannot create {}: {error}", temporary.display())))?;
    serde_json::to_writer(&file, ports)
        .map_err(|error| unavailable(format!("cannot write {}: {error}", temporary.display())))?;
    file.sync_all()
        .and_then(|()| fs::rename(temporary, &path))
        .and_then(|()| File::open(root)?.sync_all())
        .map_err(|error| unavailable(format!("cannot record {}: {error}", path.display())))
}

/// The launches of `build` on clones below `root`, forced away from every original path.
fn clone_launches(
    base: &[SlotLaunch],
    build: &PinnedBuild,
    root: &Path,
) -> Result<Vec<SlotLaunch>, ExecutorError> {
    launches_for(base, build)
        .into_iter()
        .map(|mut launch| {
            resolve_environment(&mut launch)?;
            absolutize_client_auth_ca_file(&mut launch)?;
            // An absolute path prevents Figment from loading a rehearsal ancestor's config.
            let config = launch
                .configuration
                .get_or_insert_with(|| PathBuf::from("/dev/null"));
            let _original = launch
                .environment
                .insert(CONFIG_PATH_VARIABLE.into(), config.display().to_string());
            let directory = root.join(format!("node-{}", launch.slot.0));
            let _: Option<String> = launch.environment.insert(
                DATA_PATH_VARIABLE.to_owned(),
                directory.display().to_string(),
            );
            let _logging = launch.environment.insert(
                "IGGY_LOGGING_PATH".into(),
                root.join(format!("logs-{}", launch.slot.0))
                    .display()
                    .to_string(),
            );
            launch.log_file = root.join(format!("node-{}.log", launch.slot.0));
            launch.working_directory.clone_from(&directory);
            launch.data_directory = directory;
            Ok(launch)
        })
        .collect()
}

async fn clone_preflight(
    launches: &[SlotLaunch],
    planned_copies: &BTreeMap<NodeSlot, usize>,
    check: LedgerCheck<'_>,
    budget: Duration,
    expected: Digest,
    auditor: Option<(PathBuf, Digest)>,
) -> Result<MetadataPosition, ExecutorError> {
    // Only the source reports supply the recovery point. Each real disk still runs the target preflight.
    if !matches!(check, LedgerCheck::Stable) {
        return Ok(MetadataPosition(0));
    }
    let jobs: Vec<_> = launches
        .iter()
        .cloned()
        .map(|launch| {
            let copies = planned_copies.get(&launch.slot).copied().unwrap_or(0);
            (launch, copies, auditor.clone())
        })
        .collect();
    let positions = run_jobs(jobs, move |(launch, copies, job_auditor)| async move {
        let report = run_preflight(&launch, budget, expected, copies).await?;
        if let Some((executable, digest)) = job_auditor
            && !report.contains(APPLIED_OP)
            && report.contains("Replica ")
        {
            let mut audit = launch;
            audit.executable = executable;
            return metadata_position(&run_preflight(&audit, budget, digest, copies).await?);
        }
        metadata_position(&report)
    })
    .await?;
    Ok(positions.into_iter().max().unwrap_or(MetadataPosition(0)))
}

/// Keep stores in their recorded order. Drain started work on failure before cancellation can restart the source.
async fn run_file_jobs<T: Send + 'static, U: Send + 'static>(
    jobs: Vec<T>,
    run: impl Fn(T) -> Result<U, ExecutorError> + Copy + Send + 'static,
) -> Result<Vec<U>, ExecutorError> {
    run_jobs(jobs, move |job| async move {
        tokio::task::spawn_blocking(move || run(job))
            .await
            .map_err(|error| worker_failure(&error))?
    })
    .await
}

async fn run_jobs<T: Send + 'static, U: Send + 'static, F>(
    jobs: Vec<T>,
    run: impl Fn(T) -> F + Copy + Send + 'static,
) -> Result<Vec<U>, ExecutorError>
where
    F: Future<Output = Result<U, ExecutorError>> + Send + 'static,
{
    let mut jobs = jobs.into_iter().enumerate();
    let mut workers = JoinSet::new();
    let mut completed = BTreeMap::new();
    let mut failure = None;
    loop {
        while failure.is_none() && workers.len() < COPY_WORKERS {
            let Some((index, job)) = jobs.next() else {
                break;
            };
            let _task = workers.spawn(async move { run(job).await.map(|result| (index, result)) });
        }
        let Some(result) = workers.join_next().await else {
            break;
        };
        match result
            .map_err(|error| worker_failure(&error))
            .and_then(std::convert::identity)
        {
            Ok((index, result)) => {
                let _previous = completed.insert(index, result);
            }
            Err(error) => {
                let _first = failure.get_or_insert(error);
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(completed.into_values().collect())
}

/// Prove every original disk still holds exactly the backup taken from it.
async fn verify_originals(
    plan: &CoordinatedPlan,
    backup: &BackupRecord,
) -> Result<(), ExecutorError> {
    if plan.slots.len() != backup.slots.len()
        || plan.slots.iter().any(|(slot, planned)| {
            backup
                .slots
                .get(slot)
                .is_none_or(|copy| copy.source != planned.data_directory)
        })
        || plan
            .backup
            .object_stores
            .iter()
            .ne(backup.object_stores.iter().map(|copy| &copy.source))
    {
        return Err(refused(
            ExecutorRefusal::Unavailable,
            "the backup no longer covers the original disks and stores".to_owned(),
        ));
    }
    let copies = backup.slots.values().chain(&backup.object_stores).cloned();
    let _verified = run_file_jobs(copies.collect(), |copy| {
        let (manifest, digest) = staging::verify_generation(&copy.generation)?;
        if digest != copy.manifest {
            return Err(
                StagingError::StaleManifest(staging::manifest_path(&copy.generation)).into(),
            );
        }
        staging::verify_tree(&copy.source, &manifest)?;
        Ok(())
    })
    .await?;
    Ok(())
}

fn recorded_manifest(
    generation: &Path,
    expected: Digest,
) -> Result<staging::Manifest, ExecutorError> {
    let path = staging::manifest_path(generation);
    let (manifest, digest) = staging::read_manifest(&path)?;
    if digest != expected {
        return Err(StagingError::StaleManifest(path).into());
    }
    Ok(manifest)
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

fn historical_auditor() -> Result<crate::supervisor::ExecutableIdentity, ExecutorError> {
    let path = std::env::var_os("CARGO_BIN_EXE_iggy-server").map_or_else(
        || {
            std::env::current_exe()
                .map(|binary| binary.with_file_name("iggy-server"))
                .map_err(|error| unavailable(error.to_string()))
        },
        |path| Ok(PathBuf::from(path)),
    )?;
    let auditor = Supervisor::executable_identity(&path)?;
    if auditor.release
        != crate::catalog::candidate_identity().map_err(|error| unavailable(error.to_string()))?
    {
        return Err(unavailable(
            "the current server must verify historical preflight reports".to_owned(),
        ));
    }
    Ok(auditor)
}

const PREFLIGHT_REPORT_BASE_BYTES: usize = 1024 * 1024;
const PREFLIGHT_REPORT_BYTES_PER_COPY: usize = 1024;

const fn preflight_report_cap(planned_copies: usize) -> usize {
    PREFLIGHT_REPORT_BASE_BYTES
        .saturating_add(planned_copies.saturating_mul(PREFLIGHT_REPORT_BYTES_PER_COPY))
}

async fn run_preflight(
    launch: &SlotLaunch,
    budget: Duration,
    expected: Digest,
    planned_copies: usize,
) -> Result<String, ExecutorError> {
    let failed = |error: io::Error| refused(ExecutorRefusal::StartFailed, error.to_string());
    let image = ExecutableImage::load(&launch.executable, Some(expected))?;
    let credentials = ServiceCredentials::planned(launch)?;
    let mut command = Command::new(&image.path);
    if credentials.uid != rustix::process::geteuid().as_raw()
        || credentials.gid != rustix::process::getegid().as_raw()
    {
        let _credentials = command.uid(credentials.uid).gid(credentials.gid);
    }
    let mut child = command
        .args(&launch.arguments)
        .arg(PREFLIGHT_FLAG)
        .env_clear()
        .envs(&launch.environment)
        .env(DATA_PATH_VARIABLE, &launch.data_directory)
        .current_dir(&launch.working_directory)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(failed)?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| unavailable("no preflight stdout".into()))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| unavailable("no preflight stderr".into()))?;
    let mut out = Vec::new();
    let mut err = Vec::new();
    let cap = preflight_report_cap(planned_copies);
    let read_limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    let mut stdout = tokio::io::AsyncReadExt::take(&mut stdout, read_limit);
    let mut stderr = tokio::io::AsyncReadExt::take(&mut stderr, read_limit);
    let read = async {
        tokio::try_join!(
            child.wait(),
            tokio::io::AsyncReadExt::read_to_end(&mut stdout, &mut out),
            tokio::io::AsyncReadExt::read_to_end(&mut stderr, &mut err),
        )
    };
    let status = match tokio::time::timeout(budget, read).await {
        Ok(Ok((status, _, _))) => status,
        result => {
            if child.try_wait().map_err(failed)?.is_none() {
                child.kill().await.map_err(failed)?;
            }
            return Err(match result {
                Ok(Err(error)) => failed(error),
                _ => refused(
                    ExecutorRefusal::StartFailed,
                    format!(
                        "the storage preflight of {} timed out after {budget:?}",
                        launch.slot
                    ),
                ),
            });
        }
    };
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out),
        String::from_utf8_lossy(&err)
    );
    let text = strip_escapes(&text);
    if !status.success() {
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
    if text.len() > cap || !text.contains("preflight passed") {
        return Err(unavailable(
            "missing or oversized storage preflight report".into(),
        ));
    }
    Ok(text.trim().to_owned())
}

/// The applied operation a preflight report names, or its checkpoint on builds that report none.
fn metadata_position(report: &str) -> Result<MetadataPosition, ExecutorError> {
    let number_after = |marker: &str| {
        report.find(marker).and_then(|start| {
            report[start + marker.len()..]
                .split(|character: char| !character.is_ascii_digit())
                .next()
                .and_then(|digits| digits.parse().ok())
        })
    };
    number_after(APPLIED_OP)
        .or_else(|| number_after(CHECKPOINT_OP))
        .map(MetadataPosition)
        .ok_or_else(|| {
            unavailable("preflight omitted the applied metadata position and checkpoint".into())
        })
}

fn verify_boot_identity(
    slot: NodeSlot,
    log: &fs::Metadata,
    stdout: &fs::Metadata,
    logged: Option<u32>,
    expected: u32,
    probe: impl FnOnce() -> Result<ProcessState, SupervisorError>,
) -> Result<(), ExecutorError> {
    if (log.dev(), log.ino()) != (stdout.dev(), stdout.ino()) || probe()? != ProcessState::Running {
        return Err(refused(
            ExecutorRefusal::IdentityMismatch,
            format!("cannot verify boot log and process lifetime for {slot}"),
        ));
    }
    match logged {
        Some(revision) if revision == expected => Ok(()),
        Some(revision) => Err(refused(
            ExecutorRefusal::IdentityMismatch,
            format!(
                "{slot} logged replica wire revision {revision}, the build declares {expected}"
            ),
        )),
        None => Err(ExecutorError::Uncertain(format!(
            "{slot} logged no replica wire revision yet"
        ))),
    }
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
                .split_once(|character: char| !character.is_ascii_digit())?
                .0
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

#[cfg(all(test, target_os = "linux"))]
mod set_tests;
#[cfg(test)]
mod tests;
