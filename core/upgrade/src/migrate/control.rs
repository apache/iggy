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

use super::live::{self, World};
use super::{MigrationEffect, MigrationIntent, MigrationOutcome, MigrationRefusal};
use crate::cluster_control::{ControlError, RequestKey};
use crate::deployment::{self, Deployment, DeploymentError};
use crate::ids::{ClusterLifetime, Digest, DiskIncarnation, NodeSlot, PlanGeneration};
use crate::journal::{
    ControlJournal, JournalEntry, JournalError, JournalState, PlanState, Terminal,
};
use crate::migration::export::TransferError;
use crate::migration::records::RecordError;
use crate::restart::{COORDINATED_JOURNAL, CoordinatedPlan};
use crate::rolling::RollingPlan;
use crate::selection::SelectionError;
use crate::supervisor::SupervisorError;
use iggy::prelude::{IggyError, MigrationDigest, MigrationId, MigrationOpening};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const POINTER: &str = "migration.guard";
const DIRECTORY: &str = "migration";

#[derive(Debug)]
#[doc(hidden)]
pub enum Action {
    Start(PathBuf),
    Resume,
    Abort,
    Retire,
}

#[derive(Debug, thiserror::Error)]
#[doc(hidden)]
pub enum MigrationError {
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    Transfer(#[from] TransferError),
    #[error(transparent)]
    Record(#[from] RecordError),
    #[error(transparent)]
    Client(#[from] IggyError),
    #[error(transparent)]
    Selection(#[from] SelectionError),
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Codec(#[from] serde_json::Error),
    #[error(transparent)]
    Order(#[from] MigrationRefusal),
    #[error("Invalid transfer configuration")]
    Settings,
    #[error(
        "Expected independent, authenticated three-voter deployments with disabled restart policies"
    )]
    Profile,
    #[error("The frozen deployments, inventory or manifest changed")]
    Changed,
    #[error("Another plan or migration guard prevents this action")]
    Reserved,
    #[error("No recorded transfer permits this action")]
    Missing,
    #[error("The decision could not be verified on two distinct source disks")]
    Certificate,
    #[error("Topic {stream}/{topic} uses tiered storage. No object format converter is qualified")]
    Tiered { stream: u32, topic: u32 },
    #[error(
        "Topic {stream}/{topic} requires three local replicas with persisted messages and offsets"
    )]
    UnsupportedTopic { stream: u32, topic: u32 },
    #[error("The destination is not empty")]
    Occupied,
    #[error("The source recovery window has not elapsed")]
    Window,
    #[error("The cluster has not confirmed the migration step. Resume to reconcile it")]
    Pending,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    destination: PathBuf,
    recovery_window_seconds: u64,
    pub users: BTreeMap<String, User>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct User {
    pub id: u32,
    pub username: String,
    pub password_file: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Inventory {
    pub uid: ClusterLifetime,
    pub epoch: u64,
    pub voters: BTreeMap<NodeSlot, DiskIncarnation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Transfer {
    pub id: MigrationId,
    pub verification_key: MigrationDigest,
    pub source: Inventory,
    pub target: Inventory,
    pub keys: BTreeMap<NodeSlot, Digest>,
    config: PathBuf,
    inputs: Digest,
    window: u64,
    pub retire: Option<PlanGeneration>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Guard {
    journal: PathBuf,
    generation: PlanGeneration,
    uid: ClusterLifetime,
    id: MigrationId,
}

pub(super) type Result<T> = std::result::Result<T, MigrationError>;
pub(super) type Plan = PlanState<Transfer>;
type Journal = ControlJournal<Transfer>;
pub(super) type DeploymentJournal = ControlJournal<RollingPlan>;
pub(super) fn history(path: &Path) -> Result<JournalState<Transfer>> {
    Ok(Journal::inspect(path)?)
}

#[doc(hidden)]
pub fn status(deployment: &Deployment) -> Result<Option<String>> {
    let path = deployment.journal.join(DIRECTORY);
    if !path.try_exists()? {
        return Ok(None);
    }
    Journal::inspect(&path)?
        .latest_plan()
        .map(serde_json::to_string_pretty)
        .transpose()
        .map_err(Into::into)
}

#[doc(hidden)]
pub fn opened_operation(source: &Path) -> Result<u64> {
    let deployment = Deployment::load(source)?;
    let state = Journal::inspect(&deployment.journal.join(DIRECTORY))?;
    state
        .plans
        .iter()
        .rev()
        .find(|plan| plan.plan.retire.is_none() && plan.verified().is_some())
        .ok_or(MigrationError::Missing)?
        .target_operation()
}

#[doc(hidden)]
pub fn ensure_available(deployment: &Deployment) -> Result<()> {
    check_available(&deployment.journal)
}

fn check_available(directory: &Path) -> Result<()> {
    let path = directory.join(POINTER);
    let expected = DeploymentJournal::inspect(directory)?.migration_guard;
    if !path.try_exists()? {
        if expected.is_some() {
            return Err(MigrationError::Reserved);
        }
        return Ok(());
    }
    let bytes = fs::read(path)?;
    if expected != Some(Digest::of(&bytes)) {
        return Err(MigrationError::Reserved);
    }
    let guard: Guard = serde_json::from_slice(&bytes)?;
    let state = Journal::inspect(&guard.journal)?;
    let plan = state
        .plans
        .iter()
        .find(|plan| plan.generation == guard.generation && plan.plan.id == guard.id)
        .ok_or(MigrationError::Reserved)?;
    let source = plan.plan.source.uid == guard.uid;
    if plan.terminal == Some(Terminal::Cancelled) && plan.source_operation().is_err() {
        return Ok(());
    }
    let selected = plan.outcomes().any(|outcome| {
        matches!(
            (source, outcome),
            (true, MigrationOutcome::Source) | (false, MigrationOutcome::Verified(_))
        )
    });
    if selected && plan.terminal.is_some() && (source || guard.uid == plan.plan.target.uid) {
        if !source {
            let origin = guard.journal.parent().ok_or(MigrationError::Reserved)?;
            check_guard(&guard.journal, plan, origin, plan.plan.source.uid)?;
        }
        Ok(())
    } else {
        Err(MigrationError::Reserved)
    }
}

#[doc(hidden)]
pub async fn execute(source_path: &Path, action: Action) -> Result<()> {
    let source = Deployment::load(source_path)?;
    let source_lock = lock(&source)?;
    let (mut journal, _) = Journal::open(&source.journal.join(DIRECTORY))?;
    let previous = journal.state().latest_plan();
    let config = match &action {
        Action::Start(path) => {
            if journal.state().open_plan().is_some() {
                return Err(MigrationError::Reserved);
            }
            ensure_available(&source)?;
            fs::canonicalize(path)?
        }
        Action::Resume if previous.is_some_and(|plan| plan.terminal.is_some()) => return Ok(()),
        Action::Abort | Action::Retire | Action::Resume => {
            previous.ok_or(MigrationError::Missing)?.plan.config.clone()
        }
    };
    let data = fs::read_to_string(&config)?;
    let settings: Settings = toml::from_str(&data).map_err(|_| MigrationError::Settings)?;
    let destination = Deployment::load(&settings.destination)?;
    validate_paths(&source, &destination)?;
    let target_lock = lock(&destination)?;
    let inputs = Digest::of(&serde_json::to_vec(&(
        Digest::of(data.as_bytes()),
        Digest::of(&fs::read(source_path)?),
        Digest::of(&fs::read(&settings.destination)?),
    ))?);
    if matches!(action, Action::Start(_)) {
        ensure_available(&destination)?;
        let id = MigrationId::generate()?;
        let source_inventory = live::inventory(&source, false).await?;
        let target_inventory = live::inventory(&destination, true).await?;
        let transfer = Transfer {
            id,
            verification_key: create_signing_key(journal.directory(), id)?,

            source: source_inventory,
            target: target_inventory,
            keys: live::keys(&source)?
                .into_iter()
                .map(|(slot, key)| (slot, Digest::of(&key)))
                .collect(),
            config,
            inputs,
            window: settings.recovery_window_seconds,
            retire: None,
        };
        if transfer.source.uid == transfer.target.uid
            || transfer
                .source
                .voters
                .values()
                .any(|disk| transfer.target.voters.values().any(|peer| peer == disk))
        {
            return Err(MigrationError::Profile);
        }
        let generation = next_generation(&source, journal.state())?;
        let _sequence = journal.append(JournalEntry::PlanAccepted {
            generation,
            digest: Digest::of(&serde_json::to_vec(&transfer)?),
            plan: transfer,
        })?;
    } else {
        let plan = previous.ok_or(MigrationError::Missing)?;
        if inputs != plan.plan.inputs {
            return Err(MigrationError::Changed);
        }
        if matches!(action, Action::Retire) {
            if plan.plan.retire.is_some() && plan.terminal.is_some() {
                return Ok(());
            }
            if plan.plan.retire.is_none() {
                let verified = plan
                    .verified()
                    .filter(|_| plan.terminal.is_some())
                    .ok_or(MigrationError::Missing)?;
                if now()? < verified.saturating_add(plan.plan.window) {
                    return Err(MigrationError::Window);
                }
                let mut retirement = plan.plan.clone();
                retirement.retire = Some(plan.generation);
                let _generation = journal.accept_plan(plan.digest, retirement)?;
            }
        }
    }
    let mut world = live::Deployments {
        source_lock,
        target_lock,
        source: &source,
        target: &destination,
        settings: &settings,
        directory: journal.directory().to_path_buf(),
        source_client: None,
        target_client: None,
    };
    drive(&mut journal, &mut world, matches!(action, Action::Abort)).await
}

fn next_generation(source: &Deployment, state: &JournalState<Transfer>) -> Result<PlanGeneration> {
    let pointer = source.journal.join(POINTER);
    let next = state.next_generation();
    if !pointer.try_exists()? {
        return Ok(next);
    }
    let guard: Guard = serde_json::from_slice(&fs::read(pointer)?)?;
    let successor = guard
        .generation
        .0
        .checked_add(1)
        .ok_or(MigrationError::Changed)?;
    Ok(next.max(PlanGeneration(successor)))
}

fn create_signing_key(directory: &Path, id: MigrationId) -> Result<MigrationDigest> {
    let mut seed = [0; 32];
    getrandom::fill(&mut seed).map_err(|_| MigrationError::Settings)?;
    let verification_key = MigrationOpening::verification_key(&seed)?;
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join(format!("{id}.key")))?;
    file.write_all(&seed)?;
    file.sync_all()?;
    File::open(directory)?.sync_all()?;
    Ok(verification_key)
}

pub(super) fn signing_key(directory: &Path, transfer: &Transfer) -> Result<[u8; 32]> {
    let seed = fs::read(directory.join(format!("{}.key", transfer.id)))?
        .try_into()
        .map_err(|_| MigrationError::Changed)?;
    if MigrationOpening::verification_key(&seed)? != transfer.verification_key {
        return Err(MigrationError::Changed);
    }
    Ok(seed)
}

fn lock(deployment: &Deployment) -> Result<ControlJournal<RollingPlan>> {
    let (journal, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    let coordinated = deployment.journal.join(COORDINATED_JOURNAL);
    if journal.state().open_plan().is_some()
        || (coordinated.try_exists()?
            && ControlJournal::<CoordinatedPlan>::inspect(&coordinated)?
                .open_plan()
                .is_some())
    {
        return Err(MigrationError::Reserved);
    }
    Ok(journal)
}

fn validate_paths(source: &Deployment, target: &Deployment) -> Result<()> {
    let mut trees = vec![&source.journal, &target.journal];
    for deployment in [source, target] {
        if deployment.slots.len() != 3
            || !deployment.cluster.replica_auth
            || !deployment.restart_policies_disabled
            || deployment.cluster.activation_level != 2
        {
            return Err(MigrationError::Profile);
        }
        trees.extend(deployment.slots.iter().map(|slot| &slot.data_directory));
    }
    for (index, path) in trees.iter().enumerate() {
        if !path.is_absolute()
            || trees[..index]
                .iter()
                .any(|other| deployment::shares_tree(path, other))
        {
            return Err(MigrationError::Profile);
        }
    }
    Ok(())
}

pub(super) fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

pub(super) fn reserve(
    directory: &Path,
    plan: &Plan,
    deployment: &mut DeploymentJournal,
    uid: ClusterLifetime,
) -> Result<()> {
    let path = deployment.directory().join(POINTER);
    let guard = Guard {
        journal: directory.to_path_buf(),
        generation: plan.generation,
        uid,
        id: plan.plan.id,
    };
    let bytes = serde_json::to_vec(&guard)?;
    if path.try_exists()? && fs::read(&path)? == bytes {
        File::open(deployment.directory())?.sync_all()?;
    } else if plan.cancel_requested {
        return Ok(());
    } else {
        check_available(deployment.directory())?;
        archive(&path, &bytes)?;
    }
    let digest = Digest::of(&bytes);
    if deployment.state().migration_guard != Some(digest) {
        let _sequence = deployment.append(JournalEntry::MigrationGuard(digest))?;
    }
    Ok(())
}

pub(super) fn check_guard(
    directory: &Path,
    plan: &Plan,
    deployment: &Path,
    uid: ClusterLifetime,
) -> Result<()> {
    let bytes = fs::read(deployment.join(POINTER))?;
    let guard: Guard = serde_json::from_slice(&bytes)?;
    if DeploymentJournal::inspect(deployment)?.migration_guard != Some(Digest::of(&bytes))
        || guard.generation != plan.generation
        || guard.uid != uid
        || guard.journal != directory
        || guard.id != plan.plan.id
    {
        return Err(MigrationError::Reserved);
    }
    Ok(())
}

pub(super) fn archive(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or(MigrationError::Settings)?;
    let temp = path.with_added_extension("next");
    let mut file = File::create(&temp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&temp, path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub(super) async fn drive(
    journal: &mut Journal,
    world: &mut impl World,
    abort: bool,
) -> Result<()> {
    loop {
        let plan = journal.state().open_plan().ok_or(MigrationError::Missing)?;
        let generation = plan.generation;
        if abort
            && (plan.plan.retire.is_some()
                || plan
                    .migration
                    .iter()
                    .any(|step| step.intent.effect == MigrationEffect::Grant))
        {
            return Err(MigrationRefusal.into());
        }
        if (abort
            || plan
                .outcomes()
                .any(|outcome| matches!(outcome, MigrationOutcome::NotStarted)))
            && !plan.cancel_requested
        {
            let _sequence = journal.append(JournalEntry::CancelRequested { generation })?;
            continue;
        }
        let intent = if let Some(intent) = plan.outstanding_migration() {
            intent.clone()
        } else {
            let next = if plan.plan.retire.is_some() && plan.migration.is_empty() {
                Some(MigrationEffect::Retire)
            } else {
                MigrationEffect::next(&plan.migration, plan.cancel_requested)?
            };
            let Some(effect) = next else {
                let _sequence = journal.append(if plan.cancel_requested {
                    JournalEntry::CancellationApplied { generation }
                } else {
                    JournalEntry::PlanCompleted { generation }
                })?;
                return Ok(());
            };
            let intent = MigrationIntent {
                generation,
                step: plan.next_migration_step(),
                request: RequestKey::generate()?,
                effect,
            };
            let _sequence = journal.append(JournalEntry::MigrationIntended(intent.clone()))?;
            intent
        };
        let recorded = journal.state().open_plan().ok_or(MigrationError::Missing)?;
        let outcome = if recorded.cancel_requested
            && intent.effect.is_disruptive()
            && !matches!(
                intent.effect,
                MigrationEffect::Capture | MigrationEffect::Reserve
            ) {
            MigrationOutcome::Withheld
        } else {
            match world.perform(recorded, &intent).await {
                Err(
                    error @ MigrationError::Client(
                        IggyError::InvalidCommand
                        | IggyError::InvalidReplicationFactor
                        | IggyError::ClusterMetadataGroupTooSmall
                        | IggyError::ClusterActivationLevelMismatch
                        | IggyError::ClusterHistoryFull
                        | IggyError::ClusterOperationFinished
                        | IggyError::ClusterNodeStorageUnknown,
                    ),
                ) if intent.effect == MigrationEffect::Capture => {
                    let _sequence = journal.append(JournalEntry::MigrationFinished {
                        generation,
                        step: intent.step,
                        outcome: MigrationOutcome::NotStarted,
                    })?;
                    return Err(error);
                }
                other => other?,
            }
        };
        let _sequence = journal.append(JournalEntry::MigrationFinished {
            generation,
            step: intent.step,
            outcome,
        })?;
    }
}

impl Plan {
    pub(super) fn outcomes(&self) -> impl Iterator<Item = &MigrationOutcome> {
        self.migration
            .iter()
            .filter_map(|step| step.outcome.as_ref())
    }

    pub(super) fn source_operation(&self) -> Result<u64> {
        self.outcomes()
            .find_map(|outcome| {
                let MigrationOutcome::Capturing(id) = outcome else {
                    return None;
                };
                Some(*id)
            })
            .ok_or(MigrationError::Missing)
    }

    pub(super) fn target_operation(&self) -> Result<u64> {
        self.outcomes()
            .find_map(|outcome| {
                let MigrationOutcome::Closed(id) = outcome else {
                    return None;
                };
                Some(*id)
            })
            .ok_or(MigrationError::Missing)
    }

    fn verified(&self) -> Option<u64> {
        self.outcomes().find_map(|outcome| {
            let MigrationOutcome::Verified(time) = outcome else {
                return None;
            };
            Some(*time)
        })
    }
}

#[doc(hidden)]
pub fn pending(deployment: &Deployment) -> Result<bool> {
    let directory = deployment.journal.join(DIRECTORY);
    Ok(directory.try_exists()? && Journal::inspect(&directory)?.open_plan().is_some())
}

#[cfg(test)]
mod tests;
