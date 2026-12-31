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

//! Assess, roll, restart, restore, resume and cancel an in-place upgrade of one supervised Apache Iggy deployment.

use clap::{Args, Parser, Subcommand};
use iggy_binary_protocol::REPLICA_WIRE_REVISION;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::LazyLock;
use std::time::Duration;
use strum::IntoEnumIterator;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry, fmt};
use upgrade::assessment::{
    Assessment, AssessmentError, AssessmentRequest, Blocker, BlockerKind, BlockerOwner,
    ControlProof, NextAction, Supervision, assess,
};
use upgrade::catalog::{
    CANDIDATE_SERVER_RELEASE, candidate_identity, compiled_matrix, historical_identities,
};
use upgrade::cluster_control::{
    ClusterControl, ControlError, ControlFailure, ReleaseState, SdkClusterControl,
};
use upgrade::deployment::{Deployment, DeploymentError};
use upgrade::ids::{NodeSlot, PlanGeneration};
use upgrade::journal::{
    ControlJournal, JournalEntry, JournalError, PlanState, RecordSequence, RecoveryChoice, Terminal,
};
use upgrade::matrix::StepMode;
use upgrade::migrate::{self, Action, MigrationError};
use upgrade::release::{ActivationLevel, ReleaseKey};
use upgrade::restart::{
    AssessmentInputs, BackupSettings, COORDINATED_JOURNAL, Canary, CoordinatedKind,
    CoordinatedPlan, CoordinatedRestart, IdentityProof, LocalRestartExecutor, PinnedBuild,
    RECOVERY_SUFFIX, RecoveryRecord, RestartError, RestartSettings, RunOutcome,
    recovery_record_path, start_gate_refusal,
};
use upgrade::rolling::{
    RollProgress, RollingController, RollingError, RollingPlan, RollingPolicy, Survey,
    cancel_marker, deployment_observation, holds_window, rolling_plan, survey,
};
use upgrade::selection::{self, FileSelectors, SelectionError};
use upgrade::staging::{self, StagingError, StagingRequest};
use upgrade::supervisor::{
    ExecutorError, LocalExecutor, SelectedExecutable, Supervisor, SupervisorError, digest_file,
};

static VERSION: LazyLock<String> = LazyLock::new(|| {
    format!(
        "{} (server {CANDIDATE_SERVER_RELEASE}, replica wire revision {REPLICA_WIRE_REVISION})",
        env!("CARGO_PKG_VERSION")
    )
});

const REFUSED: u8 = 4;
const HALTED: u8 = 3;
const DEFAULT_GROWTH_ALLOWANCE: u64 = 1 << 30;

#[derive(Debug, Parser)]
#[command(
    name = "iggy-upgrade",
    version = VERSION.as_str(),
    about = "Assess and supervise Apache Iggy upgrades on Linux",
    after_help = "Exit codes: 0 success, 1 failure, 2 usage, 3 halted, 4 refused or cancelled execution."
)]
struct Cli {
    /// The deployment file: slots, executables, data directories, journal and cluster access.
    #[arg(long, short)]
    deployment: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Explain routes and record the assessment without changing server processes.
    Assess(AssessArguments),
    /// Plan and run a rolling upgrade to the target build, one node at a time.
    Roll(RollArguments),
    /// Print the open or newest rolling and coordinated plans without taking ownership.
    Status(StatusArguments),
    /// Continue a halted plan once its recovery choice was taken.
    Resume,
    /// Stop dispatching, finish the step in flight and close its window.
    Cancel {
        /// Close only the orphan maintenance window with this assessment fingerprint.
        #[arg(long)]
        orphan: Option<String>,
    },
    /// Pause clients first. Stop every slot, back up, rehearse, select and start the target build together.
    Restart(Box<RestartArguments>),
    /// Copy a stopped tree byte for byte into a new generation directory.
    Stage(StageArguments),
    /// Reconcile every local selector with the journal, or check one start against it.
    Select(SelectArguments),
    /// Pause clients first. Stop every slot and return all of them to a coordinated backup.
    Restore(RestoreArguments),
    /// Hand over to an independent destination or abort before grant.
    Migrate(MigrateArguments),
    /// Stop the source and archive its disks after the recovery window.
    Retire,
}

#[derive(Debug, Args)]
struct MigrateArguments {
    /// Transfer file naming the destination, recovery window and user mapping.
    #[arg(
        long,
        required_unless_present_any = ["abort", "discard_revocation"],
        conflicts_with_all = ["abort", "discard_revocation"]
    )]
    config: Option<PathBuf>,
    /// Retain the source before a grant, even when the destination is unavailable.
    #[arg(long, conflicts_with = "discard_revocation")]
    abort: bool,
    /// Discard a pending destination revocation that can never be delivered: the destination was wiped or rebuilt, or it has no record of the close.
    #[arg(long)]
    discard_revocation: bool,
}

#[derive(Debug, Args)]
struct AssessArguments {
    /// The absolute path of the target executable.
    #[arg(long)]
    target: PathBuf,
    /// Print the assessment as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct RollArguments {
    /// The absolute path of the target executable.
    #[arg(long)]
    target: PathBuf,
    /// The slots in the order they restart, followers first and the primary last when absent.
    #[arg(long, value_delimiter = ',')]
    order: Option<Vec<u8>>,
}

#[derive(Debug, Default, Args)]
struct StatusArguments {
    /// Print the plan as JSON.
    #[arg(long)]
    json: bool,
    /// Use version 2 to include all three plans. The default keeps the original response shape.
    #[arg(long, requires = "json", value_parser = clap::value_parser!(u8).range(1..=2))]
    json_version: Option<u8>,
}

#[derive(Debug, Args)]
struct RestartArguments {
    /// The absolute path of the target executable.
    #[arg(conflicts_with_all=["resume","cancel"],long, required_unless_present_any = ["resume", "cancel"])]
    target: Option<PathBuf>,
    /// The catalog line of a target that predates `--build-identity`, as `<server version>/<wire revision>`.
    #[arg(conflicts_with_all=["resume","cancel"],long,value_parser=declared_release)]
    target_release: Option<ReleaseKey>,
    /// The configuration file the target starts with, instead of each slot's own.
    #[arg(conflicts_with_all=["resume","cancel"],long)]
    target_configuration: Option<PathBuf>,
    /// The catalog line of a running build that predates `--build-identity`.
    #[arg(conflicts_with_all=["resume","cancel"],long,value_parser=declared_release)]
    source_release: Option<ReleaseKey>,
    /// The directory of backup generations, outside every data directory.
    #[arg(conflicts_with_all=["resume","cancel"],long, required_unless_present_any = ["resume", "cancel"])]
    backup: Option<PathBuf>,
    /// The directory of rehearsal clones, outside every data directory.
    #[arg(conflicts_with_all=["resume","cancel"],long, required_unless_present_any = ["resume", "cancel"])]
    rehearsal: Option<PathBuf>,
    /// A partition whose messages prove the data, as `stream/topic/partition`.
    #[arg(conflicts_with_all=["resume","cancel"],long = "canary")]
    canaries: Vec<Canary>,
    /// An object-store root the slots write to, backed up with the disks.
    #[arg(conflicts_with_all=["resume","cancel"],long = "object-store")]
    object_stores: Vec<PathBuf>,
    /// Bytes every copy leaves free on its volume.
    #[arg(conflicts_with_all=["resume","cancel"],long, default_value_t = 0)]
    reserve: u64,
    /// Bytes a rehearsal clone may grow while the target boots on it.
    #[arg(conflicts_with_all=["resume","cancel"],long, default_value_t = DEFAULT_GROWTH_ALLOWANCE)]
    growth_allowance: u64,
    /// Continue the open coordinated plan once its recovery choice was taken.
    #[arg(long, conflicts_with = "cancel")]
    resume: bool,
    /// Cancel the open coordinated plan, which is refused once it selected the target.
    #[arg(long)]
    cancel: bool,
}

impl RestartArguments {
    fn backup_settings(
        &self,
        root: PathBuf,
        rehearsal: PathBuf,
        executor: &LocalRestartExecutor,
        source: &PinnedBuild,
        target: &PinnedBuild,
    ) -> Result<BackupSettings, CommandError> {
        let stores = self
            .object_stores
            .iter()
            .map(|path| absolute_path(path))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(BackupSettings {
            root,
            rehearsal,
            object_stores: executor.backup_stores(source, target, &stores)?,
            reserve: self.reserve,
            growth_allowance: self.growth_allowance,
        })
    }

    fn paths(&self) -> Result<(PathBuf, PathBuf, PathBuf), CommandError> {
        let (Some(target), Some(backup), Some(rehearsal)) = (
            self.target.as_deref(),
            self.backup.as_deref(),
            self.rehearsal.as_deref(),
        ) else {
            return Err(RestartError::InvalidPlan(
                "restart requires a target, backup and rehearsal directory",
            )
            .into());
        };
        if self.canaries.is_empty() {
            eprintln!(
                "No canaries selected. Verification cannot compare messages or measure restore losses."
            );
        }
        eprintln!("Clients must remain paused until coordinated verification finishes.");
        Ok((
            target.to_owned(),
            absolute_path(backup)?,
            absolute_path(rehearsal)?,
        ))
    }
}

#[derive(Debug, Args)]
struct StageArguments {
    /// The stopped tree to copy.
    #[arg(long)]
    source: PathBuf,
    /// The new generation directory.
    #[arg(long)]
    into: PathBuf,
    /// Bytes the copy leaves free on its volume.
    #[arg(long, default_value_t = 0)]
    reserve: u64,
}

#[derive(Debug, Args)]
struct SelectArguments {
    /// Only check whether `--executable` may start `--slot` now. Writes nothing.
    #[arg(long, requires_all = ["slot", "executable"])]
    check: bool,
    /// The slot to check.
    #[arg(long, requires = "check")]
    slot: Option<u8>,
    /// The executable the service manager is about to start.
    #[arg(long, requires = "check")]
    executable: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct RestoreArguments {
    /// The directory of backup generations.
    #[arg(conflicts_with = "resume", long, required_unless_present = "resume")]
    backup: Option<PathBuf>,
    /// Required when a slot is running. With every slot stopped, defaults to the newest generation.
    #[arg(conflicts_with = "resume", long)]
    generation: Option<u64>,
    /// Bytes the staged copies leave free on their volumes.
    #[arg(conflicts_with = "resume", long, default_value_t = 0)]
    reserve: u64,
    /// Continue the open restore once its recovery choice was taken.
    #[arg(long)]
    resume: bool,
}

#[derive(Debug, thiserror::Error)]
enum CommandError {
    #[error(transparent)]
    Migration(Box<MigrationError>),
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Rolling(#[from] RollingError),
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    Assessment(#[from] AssessmentError),
    #[error("the compiled support matrix is invalid: {0}")]
    Catalog(#[from] upgrade::matrix::MatrixError),
    #[error(transparent)]
    ReleaseVersion(#[from] semver::Error),
    #[error("cannot write the output: {0}")]
    Output(#[from] io::Error),
    #[error("cannot encode the output: {0}")]
    Encode(#[from] serde_json::Error),
    #[error(transparent)]
    Restart(Box<RestartError>),
    #[error(transparent)]
    Staging(#[from] StagingError),
    #[error(transparent)]
    Selection(#[from] SelectionError),
    #[error("plan {0} is still open, resume or cancel it first")]
    PlanOpen(u64),
    #[error("coordinated plan {0} is still open, resume or cancel it first")]
    CoordinatedPlanOpen(u64),
    #[error("the slots run different executables, a coordinated plan needs one source build")]
    MixedSource,
    #[error("the deployment has no slots")]
    NoSlots,
    #[error("the catalog contains no row for {0}")]
    UnknownRelease(ReleaseKey),
    #[error("{0} holds no recovery record")]
    NoRecoveryRecord(PathBuf),
    #[error(
        "restore would stop {slot} and discard later writes. Check the recovery record and specify --generation {generation}"
    )]
    GenerationRequired { slot: NodeSlot, generation: u64 },
}

impl From<MigrationError> for CommandError {
    fn from(error: MigrationError) -> Self {
        Self::Migration(Box::new(error))
    }
}

impl From<RestartError> for CommandError {
    fn from(error: RestartError) -> Self {
        Self::Restart(Box::new(error))
    }
}

impl CommandError {
    fn exit_code(&self) -> ExitCode {
        if let Self::Migration(error) = self {
            return match error.as_ref() {
                MigrationError::Pending
                | MigrationError::CloseMissing
                | MigrationError::CaptureHeld(_)
                | MigrationError::CopyLagging { .. }
                | MigrationError::PauseBudget { .. } => ExitCode::from(HALTED),
                MigrationError::Window { .. }
                | MigrationError::Deadline(_)
                | MigrationError::CaptureRejected(_)
                | MigrationError::SourceMigrated
                | MigrationError::GrantRequested
                | MigrationError::Reserved
                | MigrationError::GuardHeld { .. }
                | MigrationError::Occupied
                | MigrationError::InputChanged(_)
                | MigrationError::SourceGranted(_)
                | MigrationError::GrantRecorded { .. }
                | MigrationError::RevocationPending { .. }
                | MigrationError::PlanOpen { .. }
                | MigrationError::Configuration { .. }
                | MigrationError::InvalidProfile(_)
                | MigrationError::Key { .. }
                | MigrationError::Password(_)
                | MigrationError::Tiered { .. }
                | MigrationError::Retention { .. }
                | MigrationError::UnsupportedTopic { .. }
                | MigrationError::MappedUserMissing { .. }
                | MigrationError::Encrypted(_)
                | MigrationError::ChecksumValidation(_)
                | MigrationError::Missing
                | MigrationError::Order(_) => ExitCode::from(REFUSED),
                MigrationError::Journal(_)
                | MigrationError::Deployment(_)
                | MigrationError::Control(_)
                | MigrationError::Transfer(_)
                | MigrationError::Record(_)
                | MigrationError::Client(_)
                | MigrationError::Random(_)
                | MigrationError::Selection(_)
                | MigrationError::Supervisor(_)
                | MigrationError::Io { .. }
                | MigrationError::Clock(_)
                | MigrationError::Codec(_)
                | MigrationError::Unreachable { .. }
                | MigrationError::Changed(_)
                | MigrationError::Certificate { .. } => ExitCode::FAILURE,
            };
        }
        let refusal = matches!(
            self,
            Self::GenerationRequired { .. }
                | Self::PlanOpen(_)
                | Self::CoordinatedPlanOpen(_)
                | Self::MixedSource
                | Self::NoSlots
                | Self::UnknownRelease(_)
                | Self::NoRecoveryRecord(_)
                | Self::Selection(SelectionError::Contradiction(_))
                | Self::Staging(StagingError::InsufficientSpace { .. })
        ) || matches!(
            self,
            Self::Rolling(
                RollingError::SupervisionRequired { .. }
                    | RollingError::PlanOpen(_)
                    | RollingError::OrphanFingerprintMismatch { .. }
                    | RollingError::VoterUnavailable { .. }
            )
        ) || matches!(self, Self::Restart(error) if matches!(error.as_ref(),
            RestartError::InvalidPlan(_) | RestartError::Slot { .. } | RestartError::ForeignBuild { .. }
            | RestartError::RestorePathChanged { .. } | RestartError::PlanOpen(_)
            | RestartError::CancelAfterSelection(_) | RestartError::CancelAfterStop(_) | RestartError::CancelAfterHalt(_)
            | RestartError::Observation(ExecutorError::Refused { .. })
            | RestartError::Staging(StagingError::InsufficientSpace { .. })
            | RestartError::Selection(SelectionError::Contradiction(_))
        ));
        if refusal {
            ExitCode::from(REFUSED)
        } else {
            ExitCode::FAILURE
        }
    }
}

struct Assessed {
    survey: Survey,
    target: SelectedExecutable,
    assessment: Assessment,
}

#[tokio::main]
async fn main() -> ExitCode {
    Registry::default()
        .with(fmt::layer().with_writer(io::stderr))
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("INFO")))
        .init();
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("The upgrade command failed: {error}");
            error.exit_code()
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode, CommandError> {
    let deployment = Deployment::load(&cli.deployment)?;
    match cli.command {
        Command::Migrate(MigrateArguments {
            config,
            discard_revocation,
            ..
        }) => {
            let start = config.is_some();
            let action = config.map_or(
                if discard_revocation {
                    Action::DiscardRevocation
                } else {
                    Action::Abort
                },
                Action::Start,
            );
            let outcome = migrate::execute(&cli.deployment, action).await?;
            let reported = status(&deployment, &StatusArguments::default())?;
            Ok(migrate_exit(start, outcome, reported))
        }
        Command::Retire => {
            let _outcome = migrate::execute(&cli.deployment, Action::Retire).await?;
            status(&deployment, &StatusArguments::default())
        }
        Command::Resume => {
            let pending = migrate::pending(&deployment)?;
            if resume_reconciles_migration(
                pending,
                migrate::stale_signing_key(&deployment)?,
                plans_open(&deployment)?,
            ) {
                let outcome = migrate::execute(&cli.deployment, Action::Resume).await?;
                if !resume_continues_roll(pending, roll_completed(&deployment)?) {
                    let _reported = status(&deployment, &StatusArguments::default())?;
                    return Ok(migration_exit(outcome));
                }
            }
            resume(&deployment).await
        }
        Command::Assess(arguments) => assess_target(&deployment, &arguments).await,
        Command::Roll(arguments) => roll(&deployment, arguments).await,
        Command::Status(arguments) => status(&deployment, &arguments),
        Command::Cancel { orphan: None } => cancel(&deployment).await,
        Command::Cancel {
            orphan: Some(fingerprint),
        } => {
            let (journal, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
            migrate::ensure_available(&deployment)?;
            let coordinated =
                ControlJournal::<CoordinatedPlan>::inspect(&coordinated_journal(&deployment))?;
            if let Some(plan) = coordinated.open_plan() {
                return Err(CommandError::CoordinatedPlanOpen(plan.generation.0));
            }
            let closed = controller(&deployment, journal)?
                .close_orphan(&fingerprint)
                .await?;
            print(&format!("Closed {closed}."))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Restart(arguments) => restart(&deployment, *arguments).await,
        Command::Stage(arguments) => stage(&arguments),
        Command::Select(arguments) => select(&deployment, &arguments),
        Command::Restore(arguments) => restore(&deployment, &arguments).await,
    }
}

async fn assess_target(
    deployment: &Deployment,
    arguments: &AssessArguments,
) -> Result<ExitCode, CommandError> {
    let (cluster, mut executor) = actuators(deployment)?;
    let modes: Vec<StepMode> = StepMode::iter().collect();
    let assessed = assessed(
        deployment,
        &cluster,
        &mut executor,
        &arguments.target,
        &modes,
    )
    .await?;
    if arguments.json {
        print(&serde_json::to_string_pretty(&assessed.assessment)?)?;
    } else {
        print(&assessed.assessment.explain())?;
    }
    let digest = assessed.assessment.digest;
    match ControlJournal::<CoordinatedPlan>::open(&coordinated_journal(deployment)) {
        Ok((mut journal, _)) => {
            let _: RecordSequence = journal.append(JournalEntry::Assessed { digest })?;
            if !arguments.json {
                print(&format!("Assessment digest {digest} was journaled."))?;
            }
        }
        Err(JournalError::Locked { .. }) if arguments.json => {
            eprintln!("The journal is locked. Assessment digest {digest} was not recorded.");
        }
        Err(JournalError::Locked { .. }) => print(&format!(
            "Assessment digest {digest}. A running plan holds the journal, so it was not journaled."
        ))?,
        Err(error) => return Err(error.into()),
    }
    Ok(if assessed.assessment.is_executable() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(REFUSED)
    })
}

async fn roll(deployment: &Deployment, arguments: RollArguments) -> Result<ExitCode, CommandError> {
    let (journal, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    migrate::ensure_available(deployment)?;
    if let Some(open) = journal.state().open_plan() {
        return Err(CommandError::PlanOpen(open.generation.0));
    }
    let coordinated = ControlJournal::<CoordinatedPlan>::inspect(&coordinated_journal(deployment))?;
    if let Some(open) = coordinated.open_plan() {
        return Err(CommandError::CoordinatedPlanOpen(open.generation.0));
    }
    let (cluster, mut executor) = actuators(deployment)?;
    let assessed = assessed(
        deployment,
        &cluster,
        &mut executor,
        &arguments.target,
        &[StepMode::Rolling],
    )
    .await?;
    if !assessed.assessment.is_executable() {
        print(&assessed.assessment.explain())?;
        return Ok(ExitCode::from(REFUSED));
    }
    let order = arguments
        .order
        .map(|order| order.into_iter().map(NodeSlot).collect());
    let mut plan = rolling_plan(&assessed.survey, assessed.target, order)?;
    plan.selection_epoch = coordinated
        .selection
        .as_ref()
        .map(|selected| selected.epoch);
    let mut controller = RollingController::new(
        journal,
        cluster,
        executor,
        RollingPolicy::from(deployment.policy),
        Supervision::ExclusiveLocal,
    );
    let _: PlanGeneration = controller.accept(plan, &assessed.assessment)?;
    finish_roll(deployment, &mut controller, false).await
}

async fn finish_roll(
    deployment: &Deployment,
    controller: &mut RollingController<SdkClusterControl, LocalExecutor>,
    resume: bool,
) -> Result<ExitCode, CommandError> {
    let progress = controller.drive(resume).await?;
    let directory = coordinated_journal(deployment);
    if matches!(progress, RollProgress::Completed)
        && directory.try_exists()?
        && let Some(plan) = controller.journal().state().latest_plan()
    {
        let (mut owner, _) = ControlJournal::<CoordinatedPlan>::open(&directory)?;
        owner.record_roll(plan, &Supervisor::new(deployment.launches())?)?;
    }
    report(progress, false)
}

async fn restart(
    deployment: &Deployment,
    mut arguments: RestartArguments,
) -> Result<ExitCode, CommandError> {
    let (rolling, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    migrate::ensure_available(deployment)?;
    if let Some(open) = rolling.state().open_plan() {
        return Err(CommandError::PlanOpen(open.generation.0));
    }
    let mut controller = coordinated_controller(
        deployment,
        (arguments.resume || arguments.cancel).then_some(CoordinatedKind::Restart),
    )?;
    let open = controller
        .journal()
        .state()
        .open_plan()
        .map(|plan| plan.generation.0);
    if arguments.cancel {
        let _: PlanGeneration = controller.cancel()?;
        return coordinated_report(controller.run().await?, &controller, true);
    }
    if arguments.resume {
        controller.resume()?;
        return coordinated_report(controller.run().await?, &controller, false);
    }
    if let Some(open) = open {
        return Err(CommandError::CoordinatedPlanOpen(open));
    }
    let (target, backup, rehearsal) = arguments.paths()?;
    let source = pinned(
        &source_executable(deployment)?,
        arguments.source_release.as_ref(),
        None,
    )?;
    let target = pinned(
        &target,
        arguments.target_release.as_ref(),
        arguments.target_configuration.take(),
    )?;
    let backup = arguments.backup_settings(
        backup,
        rehearsal,
        controller.executor_mut(),
        &source,
        &target,
    )?;
    let slots = controller.executor_mut().planned_slots(&source, &target)?;
    let (cluster, _) = actuators(deployment)?;
    let observation = controller
        .executor_mut()
        .observe(cluster.lifetime().await?, &slots, &source, &target, &backup)
        .await?;
    let control = ControlProof {
        supervision: if slots.values().all(|planned| planned.process.is_some()) {
            Supervision::ExclusiveLocal
        } else {
            Supervision::External
        },
        restart_policies_disabled: deployment.restart_policies_disabled,
    };
    let request = AssessmentRequest {
        target: target.identity.key.clone(),
        profile: deployment.profile(&[StepMode::CoordinatedRestart]),
    };
    let mut assessment = assess(&compiled_matrix()?, &request, &observation, &control)?;
    if !CoordinatedPlan::can_start(&assessment) {
        explain_restart_refusal(&mut assessment)?;
        return Ok(ExitCode::from(REFUSED));
    }
    controller
        .executor_mut()
        .validate_canaries(&arguments.canaries)
        .await?;
    print(&format!("Assessment digest {}.", assessment.digest))?;
    let plan = CoordinatedPlan {
        kind: CoordinatedKind::Restart,
        source,
        target,
        slots,
        backup,
        canaries: arguments.canaries,
        assessment: Some(
            AssessmentInputs {
                request,
                observation,
                control,
            }
            .into(),
        ),
        recovery: None,
    };
    let _: PlanGeneration = controller.accept(assessment.digest, plan)?;
    let outcome = controller.run().await?;
    drop(rolling);
    coordinated_report(outcome, &controller, false)
}

fn explain_restart_refusal(assessment: &mut Assessment) -> Result<(), CommandError> {
    if assessment
        .selected
        .as_ref()
        .is_some_and(|route| route.steps.len() > 1)
    {
        print("Restart one qualified step at a time.")?;
    }
    assessment
        .blockers
        .retain(|blocker| blocker.kind != BlockerKind::NoRecoveryPoint);
    print(&assessment.explain())
}

fn stage(arguments: &StageArguments) -> Result<ExitCode, CommandError> {
    let staged = staging::stage(
        &StagingRequest {
            source: arguments.source.clone(),
            generation: arguments.into.clone(),
            reserve: arguments.reserve,
            quota: None,
        },
        |_| ControlFlow::Continue(()),
    )?;
    print(&format!(
        "Staged {} into {}: {} entries, {} bytes, {} placement, manifest {} with digest {}.",
        arguments.source.display(),
        staged.generation.display(),
        staged.manifest.entries.len(),
        staged.manifest.bytes,
        staged.manifest.placement,
        staged.manifest_path.display(),
        staged.digest
    ))?;
    Ok(ExitCode::SUCCESS)
}

fn select(deployment: &Deployment, arguments: &SelectArguments) -> Result<ExitCode, CommandError> {
    let directory = coordinated_journal(deployment);
    if let (true, Some(slot), Some(executable)) =
        (arguments.check, arguments.slot, &arguments.executable)
    {
        migrate::ensure_voter_start(deployment, NodeSlot(slot))?;
        let state = if directory.try_exists().map_err(CommandError::Output)? {
            Some(ControlJournal::<CoordinatedPlan>::inspect(&directory)?)
        } else {
            None
        };
        if let Some(refusal) = state.as_ref().and_then(start_gate_refusal) {
            print(&refusal.to_string())?;
            return Ok(ExitCode::from(REFUSED));
        }
        let selection = state.as_ref().and_then(|state| state.selection.as_ref());
        let slot = NodeSlot(slot);
        if let Some(selected) = selection
            && let Err(error) =
                selection::check_directories(&selected.slots, &deployment_directories(deployment))
        {
            print(&format!("{slot} stays stopped. {error}"))?;
            return Ok(ExitCode::from(REFUSED));
        }
        let launches = deployment.launches();
        let Some(launch) = launches.iter().find(|launch| launch.slot == slot) else {
            let error = selection::Contradiction::UnselectedSlot(slot);
            print(&format!("{slot} stays stopped. {error}"))?;
            return Ok(ExitCode::from(REFUSED));
        };
        let digest = digest_file(executable)?;
        let check = if let Some(selected) = selection {
            let configuration = Supervisor::new(launches)?.configuration_digest(slot)?;
            selected.check_launch(slot, digest, configuration, &mut FileSelectors)
        } else {
            let directories = BTreeMap::from([(slot, launch.data_directory.clone())]);
            selection::reconcile(None, &directories, &mut FileSelectors).map(drop)
        };
        return match check {
            Ok(()) => {
                print(&format!("{slot} may start {}.", executable.display()))?;
                Ok(ExitCode::SUCCESS)
            }
            Err(error) => {
                print(&format!("{slot} stays stopped. {error}"))?;
                Ok(ExitCode::from(REFUSED))
            }
        };
    }
    let (_rolling, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    migrate::ensure_available(deployment)?;
    let (journal, _) = ControlJournal::<CoordinatedPlan>::open(&directory)?;
    let directories = deployment_directories(deployment);
    match selection::reconcile(
        journal.state().selection.as_ref(),
        &directories,
        &mut FileSelectors,
    ) {
        Ok(reconciliation) => {
            print(&format!(
                "Selectors rewritten for {}. Selectors already matching for {}.",
                slot_list(&reconciliation.rewritten),
                slot_list(&reconciliation.matched)
            ))?;
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            print(&format!("Every slot stays stopped: {error}"))?;
            Ok(ExitCode::from(REFUSED))
        }
    }
}

fn slot_list(slots: &[NodeSlot]) -> String {
    if slots.is_empty() {
        return "no nodes".to_owned();
    }
    slots
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn deployment_directories(deployment: &Deployment) -> BTreeMap<NodeSlot, PathBuf> {
    deployment
        .slots
        .iter()
        .map(|entry| (NodeSlot(entry.slot), entry.data_directory.clone()))
        .collect()
}

async fn restore(
    deployment: &Deployment,
    arguments: &RestoreArguments,
) -> Result<ExitCode, CommandError> {
    let (rolling, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    migrate::ensure_available(deployment)?;
    if let Some(open) = rolling.state().open_plan() {
        return Err(CommandError::PlanOpen(open.generation.0));
    }
    let mut controller = coordinated_controller(
        deployment,
        arguments.resume.then_some(CoordinatedKind::Restore),
    )?;
    if arguments.resume {
        controller.resume()?;
        return coordinated_report(controller.run().await?, &controller, false);
    }
    let Some(backup) = &arguments.backup else {
        return Err(RestartError::InvalidPlan("restore requires a backup directory").into());
    };
    let backup = absolute_path(backup)?;
    let path = match arguments.generation {
        Some(generation) => recovery_record_path(&backup, PlanGeneration(generation)),
        None => newest_recovery_record(&backup)?,
    };
    let recovery = RecoveryRecord::load(&path)?;
    if path != recovery_record_path(&backup, recovery.generation) {
        return Err(RestartError::DamagedRecord(path).into());
    }
    describe_recovery(&path, &recovery)?;
    selection::check_directories(&recovery.slots, &deployment_directories(deployment))
        .map_err(SelectionError::from)?;
    let generation = recovery.generation;
    let digest = recovery.backup.recovery_point;
    let plan = controller.restore_plan(&backup, recovery, arguments.reserve)?;
    check_generation(
        arguments.generation,
        plan.slots
            .values()
            .find_map(|planned| planned.process.map(|process| process.slot)),
        generation,
    )?;
    let _generation = controller.accept(digest, plan)?;
    let outcome = controller.run().await?;
    drop(rolling);
    coordinated_report(outcome, &controller, false)
}

fn check_generation(
    requested: Option<u64>,
    running: Option<NodeSlot>,
    generation: PlanGeneration,
) -> Result<(), CommandError> {
    if let Some(slot) = running
        && requested != Some(generation.0)
    {
        return Err(CommandError::GenerationRequired {
            slot,
            generation: generation.0,
        });
    }
    Ok(())
}

fn describe_recovery(path: &Path, recovery: &RecoveryRecord) -> Result<(), CommandError> {
    let modified = fs::metadata(path)
        .and_then(|entry| entry.modified())
        .map_err(|source| RestartError::Io {
            path: path.to_owned(),
            source,
        })?;
    let age = modified.elapsed().map_or_else(
        |_| "modification time is in the future".to_owned(),
        |age| format!("modified {} seconds ago", age.as_secs()),
    );
    print(&format!(
        "Restore generation {} from {} ({age}). Recovery point {}.",
        recovery.generation.0,
        path.display(),
        recovery.backup.recovery_point
    ))?;
    if recovery.cutoff.partitions.is_empty() {
        print("No canaries were recorded. The message cutoff is unknown.")?;
    }
    for partition in &recovery.cutoff.partitions {
        let cutoff = partition.entries.last().map_or_else(
            || "empty".to_owned(),
            |entry| format!("through offset {}", entry.offset),
        );
        print(&format!("Canary {} is {cutoff}.", partition.canary))?;
    }
    print("Restoring discards writes after the backup cutoff.")
}

fn absolute_path(path: &Path) -> Result<PathBuf, CommandError> {
    std::path::absolute(path).map_err(|source| {
        RestartError::Io {
            path: path.to_owned(),
            source,
        }
        .into()
    })
}

fn status_json<R: Serialize, C: Serialize>(
    rolling: Option<&R>,
    coordinated: Option<&C>,
    journal_damage: &[String],
) -> Result<String, serde_json::Error> {
    #[derive(Serialize)]
    struct Plans<'a, R, C> {
        rolling: Option<&'a R>,
        coordinated: Option<&'a C>,
        #[serde(skip_serializing_if = "slice_is_empty")]
        journal_damage: &'a [String],
    }
    serde_json::to_string_pretty(&Plans {
        rolling,
        coordinated,
        journal_damage,
    })
}

const fn slice_is_empty<T>(slice: &[T]) -> bool {
    slice.is_empty()
}

#[derive(Serialize)]
struct JournalStatus<'a, M> {
    rolling: Option<&'a PlanState<RollingPlan>>,
    coordinated: Option<&'a PlanState<CoordinatedPlan>>,
    migration: Option<M>,
    #[serde(skip_serializing_if = "slice_is_empty")]
    journal_damage: &'a [String],
}

fn migration_exit(outcome: Terminal) -> ExitCode {
    match outcome {
        Terminal::Completed => ExitCode::SUCCESS,
        Terminal::Cancelled => ExitCode::from(REFUSED),
    }
}

/// The exit of `migrate`. A started transfer that ends cancelled was aborted by
/// the supervisor and exits refused. Every other run, including an abort or a
/// discarded revocation that ends cancelled as requested, exits with the status
/// report's code, so journal damage still refuses a completed transfer.
fn migrate_exit(start: bool, outcome: Terminal, reported: ExitCode) -> ExitCode {
    if start && outcome == Terminal::Cancelled {
        ExitCode::from(REFUSED)
    } else {
        reported
    }
}

fn status(deployment: &Deployment, arguments: &StatusArguments) -> Result<ExitCode, CommandError> {
    if !arguments.json && arguments.json_version.is_none() {
        print(&format!("Journal {}", deployment.journal.display()))?;
    }
    let state = ControlJournal::<RollingPlan>::inspect_prefix(&deployment.journal)?;
    let restarts =
        ControlJournal::<CoordinatedPlan>::inspect_prefix(&coordinated_journal(deployment))?;
    let (migration_status, migration_diagnostic) = migrate::status_prefix(deployment)?;
    let diagnostics: Vec<_> = [
        state.diagnostic(),
        restarts.diagnostic(),
        migration_diagnostic,
    ]
    .into_iter()
    .flatten()
    .collect();
    let rolling = state.state().latest_plan();
    let coordinated = restarts.state().latest_plan();
    let exit = if diagnostics.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(REFUSED)
    };
    if arguments.json_version == Some(2) {
        print(&serde_json::to_string_pretty(&JournalStatus {
            rolling,
            coordinated,
            migration: migration_status,
            journal_damage: &diagnostics,
        })?)?;
    } else if arguments.json {
        print(&status_json(rolling, coordinated, &diagnostics)?)?;
    } else if !diagnostics.is_empty() {
        print(&diagnostics.join("\n"))?;
    } else {
        let migration = migrate::summary(deployment)?;
        if let Some(plan) = rolling {
            print(&describe(plan))?;
        }
        if let Some(plan) = coordinated {
            print(&describe_restart(plan))?;
        }
        if let Some(text) = migration {
            print(&text)?;
        } else if rolling.is_none() && coordinated.is_none() {
            print("No plan was ever accepted.")?;
        }
    }
    Ok(exit)
}

fn describe_restart(plan: &PlanState<CoordinatedPlan>) -> String {
    let mut lines = vec![format!(
        "Coordinated {} {} is {}.",
        plan.plan.kind,
        plan.generation,
        plan.status()
    )];
    for step in &plan.steps {
        let effect =
            if let upgrade::journal::IntendedEffect::Coordinated(effect) = step.intent.effect {
                effect.to_string()
            } else {
                format!("{} on {}", step.intent.effect, step.intent.target.slot)
            };
        let outcome = match &step.outcome {
            None => "outcome unknown",
            Some(upgrade::journal::StepOutcome::Coordinated(outcome)) => {
                <&'static str>::from(outcome)
            }
            Some(outcome) => outcome.description(),
        };
        lines.push(format!("{} {effect} ({outcome}).", step.intent.step));
    }
    if let Some(recovery) = &plan.recovery {
        lines.push(recovery.to_string());
        lines.push(restart_guidance(plan, recovery.choice));
    }
    lines.join("\n")
}

fn restart_guidance(plan: &PlanState<CoordinatedPlan>, choice: RecoveryChoice) -> String {
    if plan.plan.kind == CoordinatedKind::Restore {
        return "Repair the cause, then run restore --resume.".to_owned();
    }
    match choice {
        RecoveryChoice::ReconcileStopThenResume => {
            "Confirm that the replica stopped safely, then run restart --resume.".to_owned()
        }
        RecoveryChoice::RepairForwardOrCoordinatedRestore => format!(
            "Repair forward and run restart --resume, or run restore --backup {} --generation {}.",
            plan.plan.backup.root.display(),
            plan.generation.0
        ),
        RecoveryChoice::FixThenResumeOrCancel | RecoveryChoice::ClearBlockerThenResume => {
            "Clear the blocker and run restart --resume, or run restart --cancel to return to the source.".to_owned()
        }
        RecoveryChoice::ReconcileSelectionThenResume => {
            "Repair the selector conflict, run select, then run restart --resume.".to_owned()
        }
        RecoveryChoice::CancelThenReassess => {
            "Run restart --cancel, then assess again before a new restart.".to_owned()
        }
        RecoveryChoice::RestoreNodeThenResume
        | RecoveryChoice::RemoveForeignProcessThenResume
        | RecoveryChoice::ReattachDiskThenResume
        | RecoveryChoice::RestoreExecutableThenResume
        | RecoveryChoice::RestoreConnectivityThenResume
        | RecoveryChoice::FixThenResume => {
            "Repair the cause, then run restart --resume.".to_owned()
        }
    }
}

async fn resume(deployment: &Deployment) -> Result<ExitCode, CommandError> {
    if ControlJournal::<CoordinatedPlan>::inspect(&coordinated_journal(deployment))?
        .open_plan()
        .is_some()
    {
        let (_lock, _report) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
        migrate::ensure_available(deployment)?;
        let mut controller = coordinated_controller(deployment, None)?;
        controller.resume()?;
        return coordinated_report(controller.run().await?, &controller, false);
    }
    let (journal, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    migrate::ensure_available(deployment)?;
    let mut controller = controller(deployment, journal)?;
    finish_roll(deployment, &mut controller, true).await
}

async fn cancel(deployment: &Deployment) -> Result<ExitCode, CommandError> {
    let held = match migrate::ensure_available(deployment) {
        Ok(()) => false,
        Err(
            error @ (MigrationError::SourceGranted(_)
            | MigrationError::GrantRecorded { .. }
            | MigrationError::RevocationPending { .. }),
        ) => {
            print(&error.to_string())?;
            return Ok(ExitCode::from(REFUSED));
        }
        Err(MigrationError::Reserved | MigrationError::GuardHeld { .. }) => true,
        Err(error) => return Err(error.into()),
    };
    if held || migrate::pending(deployment)? {
        print(
            "A migration holds this deployment. Use migrate --abort on its source before a grant, or resume the migration.",
        )?;
        return Ok(ExitCode::from(REFUSED));
    }
    if ControlJournal::<CoordinatedPlan>::inspect(&coordinated_journal(deployment))?
        .open_plan()
        .is_some()
    {
        let (_lock, _report) = match ControlJournal::<RollingPlan>::open(&deployment.journal) {
            Ok(journal) => journal,
            Err(JournalError::Locked { .. }) => {
                print("A coordinated controller is active. Stop it before running cancel.")?;
                return Ok(ExitCode::from(REFUSED));
            }
            Err(error) => return Err(error.into()),
        };
        let mut controller = coordinated_controller(deployment, None)?;
        let _generation = controller.cancel()?;
        return coordinated_report(controller.run().await?, &controller, true);
    }
    let journal = match ControlJournal::<RollingPlan>::open(&deployment.journal) {
        Ok((journal, _)) => journal,
        Err(JournalError::Locked { directory, .. }) => {
            let state = ControlJournal::<RollingPlan>::inspect(&directory)?;
            let plan = state.open_plan().ok_or(RollingError::NoOpenPlan)?;
            let marker = cancel_marker(plan);
            let temp = directory.join(format!("{marker}.{}", std::process::id()));
            let mut file = fs::File::create(&temp)?;
            writeln!(file, "{}", plan.generation.0)?;
            file.sync_all()?;
            fs::rename(temp, directory.join(marker))?;
            fs::File::open(&directory)?.sync_all()?;
            print(&format!(
                "Cancellation requested for {}. Check status and use resume if the controller exits before applying it.",
                plan.generation
            ))?;
            return Ok(ExitCode::SUCCESS);
        }
        Err(error) => return Err(error.into()),
    };
    let mut controller = controller(deployment, journal)?;
    if controller
        .journal()
        .state()
        .open_plan()
        .is_some_and(|plan| !plan.cancel_requested)
    {
        controller.request_cancel()?;
    }
    let progress = controller.drive(false).await?;
    let halted = matches!(progress, RollProgress::Halted(_));
    let code = report(progress, true)?;
    if halted {
        print(
            if controller
                .journal()
                .state()
                .open_plan()
                .is_some_and(holds_window)
            {
                "Cancellation was recorded. Take the recovery action, then run resume to apply it."
            } else {
                "Cancellation was recorded. No maintenance window is open, so run resume to apply it."
            },
        )?;
    }
    Ok(code)
}

fn controller(
    deployment: &Deployment,
    journal: ControlJournal<RollingPlan>,
) -> Result<RollingController<SdkClusterControl, LocalExecutor>, CommandError> {
    let (cluster, executor) = actuators(deployment)?;
    Ok(RollingController::new(
        journal,
        cluster,
        executor,
        RollingPolicy::from(deployment.policy),
        if deployment.restart_policies_disabled {
            Supervision::ExclusiveLocal
        } else {
            Supervision::External
        },
    ))
}

fn actuators(deployment: &Deployment) -> Result<(SdkClusterControl, LocalExecutor), CommandError> {
    let cluster = SdkClusterControl::new(
        deployment.endpoints(),
        deployment.credentials()?,
        deployment.call_timeout(),
    )?;
    let executor = LocalExecutor::new(
        Supervisor::new(deployment.launches())?,
        deployment.stop_grace(),
        RollingPolicy::from(deployment.policy).poll_interval,
    )
    .with_call_timeout(deployment.call_timeout());
    Ok((cluster, executor))
}

async fn assessed(
    deployment: &Deployment,
    cluster: &SdkClusterControl,
    executor: &mut LocalExecutor,
    target: &Path,
    modes: &[StepMode],
) -> Result<Assessed, CommandError> {
    let reported = Supervisor::inspect_executable(target, deployment.call_timeout()).await?;
    let selected = SelectedExecutable {
        path: reported.path,
        digest: reported.digest,
        identity: reported.release,
    };
    let survey = survey(cluster, executor).await?;
    let control = survey.control_proof(deployment.restart_policies_disabled);
    let request = AssessmentRequest {
        target: selected.identity.key.clone(),
        profile: deployment.profile(modes),
    };
    let matrix = compiled_matrix()?;
    let identity = survey
        .check_catalog(&matrix, &selected)
        .and_then(|()| survey.check_target(&selected));
    let mut assessment = assess(
        &matrix,
        &request,
        &deployment_observation(&survey),
        &control,
    )?;
    if let Err(error) = identity {
        assessment.blockers.push(Blocker {
            kind: BlockerKind::ArtifactDrift,
            owner: BlockerOwner::Operator,
            subject: error.to_string(),
            next_action: NextAction::ChooseAnotherRoute,
        });
    }
    for (slot, error) in &survey.missing_evidence {
        assessment.blockers.push(evidence_blocker(*slot, error));
    }
    Ok(Assessed {
        survey,
        target: selected,
        assessment,
    })
}

fn coordinated_controller(
    deployment: &Deployment,
    requested: Option<CoordinatedKind>,
) -> Result<CoordinatedRestart<LocalRestartExecutor>, CommandError> {
    let (journal, _) = ControlJournal::<CoordinatedPlan>::open(&coordinated_journal(deployment))?;
    let open = journal.state().open_plan();
    if let Some(kind) = requested {
        let active = open.ok_or(RestartError::NoOpenPlan)?;
        if active.plan.kind != kind {
            return Err(RestartError::InvalidPlan(
                "the requested command does not match the open coordinated plan",
            )
            .into());
        }
    }
    let policy = RollingPolicy::from(deployment.policy);
    let settings = RestartSettings {
        launches: deployment.launches(),
        endpoints: deployment.endpoints(),
        credentials: deployment.credentials()?,
        grace: deployment.stop_grace(),
        call_timeout: deployment.call_timeout(),
        restart_policies_disabled: deployment.restart_policies_disabled,
        poll_interval: policy.poll_interval,
        boot_budget: policy.rejoin_budget.max(Duration::from_secs(1)),
    };
    let executor = match open {
        Some(plan) => LocalRestartExecutor::resume(settings, plan)?,
        None => LocalRestartExecutor::new(settings)?,
    };
    Ok(CoordinatedRestart::new(
        journal,
        executor,
        compiled_matrix()?,
    ))
}

fn coordinated_journal(deployment: &Deployment) -> PathBuf {
    deployment.journal.join(COORDINATED_JOURNAL)
}

/// Whether a resume reconciles the migration journal rather than a rolling or
/// coordinated plan. A pending migration always reconciles. A cancelled
/// migration's leftover signing key diverts the resume only when no rolling or
/// coordinated plan is open, because locking the migration journal fails
/// against an open plan and would strand that plan's own resume.
const fn resume_reconciles_migration(
    pending: bool,
    stale_signing_key: bool,
    plan_open: bool,
) -> bool {
    pending || (stale_signing_key && !plan_open)
}

/// Whether a resume that only removed a cancelled migration's leftover signing
/// key goes on with the normal resume, so a completed roll that did not record
/// its selection yet still records it.
const fn resume_continues_roll(pending: bool, roll_completed: bool) -> bool {
    !pending && roll_completed
}

/// Whether the latest rolling plan of this deployment completed.
fn roll_completed(deployment: &Deployment) -> Result<bool, CommandError> {
    Ok(ControlJournal::<RollingPlan>::inspect(&deployment.journal)?
        .latest_plan()
        .is_some_and(|plan| plan.terminal == Some(Terminal::Completed)))
}

/// Whether a rolling or coordinated plan is open on this deployment.
fn plans_open(deployment: &Deployment) -> Result<bool, CommandError> {
    if ControlJournal::<CoordinatedPlan>::inspect(&coordinated_journal(deployment))?
        .open_plan()
        .is_some()
    {
        return Ok(true);
    }
    Ok(ControlJournal::<RollingPlan>::inspect(&deployment.journal)?
        .open_plan()
        .is_some())
}

/// The one executable every slot runs.
fn source_executable(deployment: &Deployment) -> Result<PathBuf, CommandError> {
    let mut executables = deployment.slots.iter().map(|slot| &slot.executable);
    let first = executables.next().ok_or(CommandError::NoSlots)?;
    if executables.any(|executable| executable != first) {
        return Err(CommandError::MixedSource);
    }
    Ok(first.clone())
}

#[derive(Debug, thiserror::Error)]
enum DeclaredReleaseError {
    #[error("expected <server version>/<wire revision>")]
    Shape,
    #[error("invalid server version: {0}")]
    Version(#[from] semver::Error),
    #[error("invalid replica wire revision: {0}")]
    Wire(#[from] std::num::ParseIntError),
}

fn declared_release(value: &str) -> Result<ReleaseKey, DeclaredReleaseError> {
    let (version, wire) = value.split_once('/').ok_or(DeclaredReleaseError::Shape)?;
    Ok(ReleaseKey::parse(version, wire.parse()?)?)
}

/// `executable` pinned by its bytes, identified by its own report or, for a
/// build that predates the report, by the catalog line `release` names.
fn pinned(
    executable: &Path,
    release: Option<&ReleaseKey>,
    configuration: Option<PathBuf>,
) -> Result<PinnedBuild, CommandError> {
    let Some(release) = release else {
        let reported = Supervisor::executable_identity(executable)?;
        return Ok(PinnedBuild {
            executable: reported.path,
            digest: reported.digest,
            identity: reported.release,
            proof: IdentityProof::Reported,
            configuration,
        });
    };
    let identity = historical_identities()?
        .into_iter()
        .chain([candidate_identity()?])
        .find(|identity| &identity.key == release)
        .ok_or_else(|| CommandError::UnknownRelease(release.to_owned()))?;
    let digest = digest_file(executable)?;
    Supervisor::check_declared(executable, digest, &identity)?;
    Ok(PinnedBuild {
        executable: executable.to_path_buf(),
        digest,
        identity,
        proof: IdentityProof::Declared,
        configuration,
    })
}

fn newest_recovery_record(backup: &Path) -> Result<PathBuf, CommandError> {
    let newest = fs::read_dir(backup)?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            name.strip_prefix('g')
                .and_then(|rest| rest.strip_suffix(RECOVERY_SUFFIX))
                .and_then(|generation| generation.parse::<u64>().ok())
        })
        .max()
        .ok_or_else(|| CommandError::NoRecoveryRecord(backup.to_path_buf()))?;
    Ok(recovery_record_path(backup, PlanGeneration(newest)))
}

fn coordinated_report(
    outcome: RunOutcome,
    controller: &CoordinatedRestart<LocalRestartExecutor>,
    cancelling: bool,
) -> Result<ExitCode, CommandError> {
    match outcome {
        RunOutcome::Completed(report) => {
            print(&format!(
                "Coordinated {} {} completed. Every slot runs selection epoch {} at recovery point {}.",
                report.kind, report.generation, report.selection.0, report.recovery_point
            ))?;
            if report.verified.additional_messages > 0 {
                print(&format!(
                    "Verification also read {} canary messages after the cutoff.",
                    report.verified.additional_messages
                ))?;
            }
            let assessed = controller
                .journal()
                .state()
                .latest_plan()
                .filter(|plan| plan.generation == report.generation)
                .and_then(|plan| plan.plan.assessment.as_ref())
                .map(|inputs| inputs.observation.activation_level);
            for line in activation_report(report.verified.release, assessed) {
                print(&line)?;
            }
            if report.kind == CoordinatedKind::Restore {
                if !report.later_known {
                    let cause = report
                        .sample_failure
                        .as_deref()
                        .unwrap_or("no cause was recorded");
                    print(&format!(
                        "Canary sampling failed before the restore ({cause}). The writes after the cutoff are unknown."
                    ))?;
                } else if report.verified.ledger.partitions.is_empty() {
                    print(
                        "No canaries were selected. The number of discarded messages is unknown.",
                    )?;
                } else {
                    print(&format!(
                        "At least {} sampled canary messages after the cutoff were discarded. Writes after sampling are unknown.",
                        report.discarded.len()
                    ))?;
                }
                for partition in &report.verified.ledger.partitions {
                    print(&format!(
                        "{} restored {}.",
                        partition.canary,
                        partition.entries.last().map_or_else(
                            || "empty".to_owned(),
                            |entry| format!("through offset {}", entry.offset)
                        )
                    ))?;
                }
                if let Some(paths) = &report.restored {
                    for (slot, path) in &paths.superseded {
                        print(&format!(
                            "Superseded data for {slot} retained at {}.",
                            path.display()
                        ))?;
                    }
                    for path in &paths.object_stores {
                        print(&format!(
                            "Superseded object store retained at {}.",
                            path.display()
                        ))?;
                    }
                }
                for discarded in &report.discarded {
                    print(&format!(
                        "Discarded {} offset {}.",
                        discarded.canary, discarded.entry.offset
                    ))?;
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        RunOutcome::Cancelled(generation) => {
            print(&format!("Coordinated plan {generation} was cancelled."))?;
            if let Some(plan) = controller.journal().state().latest_plan() {
                let backup = plan.plan.backup.root.join(format!("g{}", generation.0));
                if backup.try_exists()? {
                    print(&format!("The backup was retained at {}.", backup.display()))?;
                }
            }
            Ok(if cancelling {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(REFUSED)
            })
        }
        RunOutcome::Halted(recovery) => {
            print(&format!("The plan halted. {recovery}"))?;
            if let Some(plan) = controller.journal().state().open_plan() {
                print(&restart_guidance(plan, recovery.choice))?;
            }
            Ok(ExitCode::from(HALTED))
        }
    }
}

/// The activation the started set reports, and whether it moved since `assessed`.
fn activation_report(
    release: Option<ReleaseState>,
    assessed: Option<ActivationLevel>,
) -> Vec<String> {
    let Some(release) = release else {
        return Vec::new();
    };
    let level = release.activation_level.0;
    let mut lines = vec![format!("The cluster publishes activation level {level}.")];
    if let Some(pending) = release.pending_activation {
        lines.push(format!("An activation to level {} is pending.", pending.0));
    }
    if let Some(assessed) = assessed
        && assessed != release.activation_level
    {
        lines.push(format!(
            "The activation level changed from {} to {level} after the plan was assessed. Assess the deployment again before another upgrade.",
            assessed.0
        ));
    }
    lines
}

fn evidence_blocker(slot: NodeSlot, error: &ControlError) -> Blocker {
    let (kind, next_action) = if matches!(
        error,
        ControlError::Evidence(ControlFailure::Supervisor(..))
    ) {
        (BlockerKind::NoExclusiveControl, NextAction::AcquireControl)
    } else {
        (BlockerKind::IncompleteObservation, NextAction::ObserveAgain)
    };
    Blocker {
        kind,
        owner: BlockerOwner::Operator,
        subject: format!("{slot} ({error})"),
        next_action,
    }
}

fn report(progress: RollProgress, cancelling: bool) -> Result<ExitCode, CommandError> {
    match progress {
        RollProgress::Completed => {
            print("Every slot runs the target build and every window closed.")?;
            Ok(ExitCode::SUCCESS)
        }
        RollProgress::Cancelled => {
            print("The plan was cancelled after the step in flight was reconciled.")?;
            Ok(if cancelling {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(REFUSED)
            })
        }
        RollProgress::Halted(recovery) => {
            print(&format!("The plan halted. {recovery}"))?;
            Ok(ExitCode::from(HALTED))
        }
    }
}

fn describe(plan: &PlanState<RollingPlan>) -> String {
    let order: Vec<String> = plan.plan.order.iter().map(ToString::to_string).collect();
    let mut lines = vec![
        format!("Plan {} is {}.", plan.generation, plan.status()),
        format!(
            "Rolling {} to {} with executable {} in the order {}.",
            plan.plan.source,
            plan.plan.target.identity.key,
            plan.plan.target.path.display(),
            order.join(", ")
        ),
    ];
    for step in &plan.steps {
        let outcome = step.outcome.as_ref().map_or(
            "outcome unknown",
            upgrade::journal::StepOutcome::description,
        );
        lines.push(format!(
            "{} {} on {}: {outcome}.",
            step.intent.step, step.intent.effect, step.intent.target.slot
        ));
    }
    if let Some(recovery) = &plan.recovery {
        lines.push(format!("Halted: {recovery}"));
    }
    lines.join("\n")
}

fn print(text: &str) -> Result<(), CommandError> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{text}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy::prelude::{IggyError, MigrationId};
    use std::collections::BTreeSet;
    use tempfile::tempdir;
    use upgrade::cluster_control::{ReleaseState, RequestKey};
    use upgrade::ids::{BootIdentity, Digest, DiskIncarnation};
    use upgrade::journal::{
        Absent, ExpectedPrior, IntendedEffect, PlanPayload, StepIntent, StepNumber, StepOutcome,
        StepTarget,
    };

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
    struct MigrationFixture(serde_json::Value);

    impl PlanPayload for MigrationFixture {
        type Effect = Absent;
        type Selection = Absent;
    }

    #[tokio::test]
    async fn given_a_pending_migration_cancellation_when_resuming_should_close_it_and_exit_refused()
    {
        let directory = tempdir().unwrap();
        let root = directory.path();
        let path = root.join("source.toml");
        let source = format!(
            r#"journal="{0}/journal"
restart_policies_disabled=true
[cluster]
username="iggy"
activation_level=2
password={{source="environment",variable="TEST_MIGRATION"}}
[[slots]]
slot=0
executable="{0}/server"
data_directory="{0}/data"
log_file="{0}/log"
tcp="127.0.0.1:8090"
http="http://127.0.0.1:3000"
"#,
            root.display()
        );
        fs::write(&path, &source).unwrap();
        let deployment = Deployment::load(&path).unwrap();
        let digest = Digest::of(source.as_bytes());
        let plan = MigrationFixture(serde_json::json!({
            "id": "01".repeat(16),
            "verification_key": digest,
            "source": {"uid": 1, "epoch": 1, "voters": {"0": 1}},
            "target": {"uid": 2, "epoch": 1, "voters": {"0": 2}},
            "target_journal": root.join("destination"),
            "keys": {"0": digest},
            "config": root.join("migration.toml"),
            "inputs": digest,
            "source_input": digest,
            "window": 0
        }));
        let (mut journal, _) = ControlJournal::open(&deployment.journal.join("migration")).unwrap();
        let generation = journal.accept_plan(digest, plan).unwrap();
        let _sequence = journal
            .append(JournalEntry::CancelRequested { generation })
            .unwrap();
        drop(journal);

        let command = |command| Cli {
            command,
            deployment: path.clone(),
        };
        assert!(migrate::pending(&deployment).unwrap());
        assert_eq!(
            run(command(Command::Status(StatusArguments::default())))
                .await
                .unwrap(),
            ExitCode::SUCCESS
        );
        assert!(migrate::pending(&deployment).unwrap());
        assert_eq!(
            run(command(Command::Resume)).await.unwrap(),
            ExitCode::from(REFUSED)
        );
        assert!(!migrate::pending(&deployment).unwrap());
        assert_eq!(migration_exit(Terminal::Completed), ExitCode::SUCCESS);
    }

    #[test]
    fn given_a_cancelled_migration_when_exiting_should_refuse_only_a_started_transfer() {
        let refused = ExitCode::from(REFUSED);
        assert_eq!(
            migrate_exit(true, Terminal::Cancelled, ExitCode::SUCCESS),
            refused
        );
        assert_eq!(
            migrate_exit(true, Terminal::Completed, ExitCode::SUCCESS),
            ExitCode::SUCCESS
        );
        assert_eq!(migrate_exit(true, Terminal::Completed, refused), refused);
        assert_eq!(
            migrate_exit(false, Terminal::Cancelled, ExitCode::SUCCESS),
            ExitCode::SUCCESS
        );
        assert_eq!(migrate_exit(false, Terminal::Cancelled, refused), refused);
    }

    #[test]
    fn given_a_stale_signing_key_when_a_plan_is_open_resume_should_not_reconcile_the_migration() {
        // A pending migration reconciles the migration journal regardless.
        assert!(resume_reconciles_migration(true, false, false));
        assert!(resume_reconciles_migration(true, true, true));
        // A leftover signing key reconciles only while no plan is open.
        assert!(resume_reconciles_migration(false, true, false));
        assert!(!resume_reconciles_migration(false, true, true));
        // Nothing left to reconcile: a resume handles the open plan instead.
        assert!(!resume_reconciles_migration(false, false, false));
        assert!(!resume_reconciles_migration(false, false, true));
    }

    #[test]
    fn given_a_leftover_signing_key_when_the_latest_roll_completed_resume_should_continue_the_roll()
    {
        // After the key cleanup, a completed roll still records its selection.
        assert!(resume_continues_roll(false, true));
        // A cleanup without a completed roll reports the migration alone.
        assert!(!resume_continues_roll(false, false));
        // A pending migration is the whole resume, whatever the roll did.
        assert!(!resume_continues_roll(true, true));
        assert!(!resume_continues_roll(true, false));
    }

    #[test]
    fn given_a_status_query_when_requesting_migration_json_should_require_version_two() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(
                ["iggy-upgrade", "--deployment", "cluster.toml", "status"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
        };
        assert!(parse(&["--json-version", "2"]).is_err());
        assert!(parse(&["--json", "--json-version", "3"]).is_err());
        assert!(matches!(
            parse(&["--json", "--json-version", "2"]).unwrap().command,
            Command::Status(StatusArguments {
                json: true,
                json_version: Some(2)
            })
        ));
        assert!(matches!(
            parse(&["--json"]).unwrap().command,
            Command::Status(StatusArguments {
                json: true,
                json_version: None
            })
        ));
    }

    #[test]
    fn given_migration_errors_when_exiting_should_distinguish_halt_refusal_and_failure() {
        for (error, code) in [
            (MigrationError::Pending, HALTED),
            (MigrationError::CloseMissing, HALTED),
            (
                MigrationError::Window {
                    remaining_seconds: 1,
                },
                REFUSED,
            ),
            (
                MigrationError::CaptureRejected(IggyError::ClusterRevisionChanged),
                REFUSED,
            ),
            (MigrationError::SourceMigrated, REFUSED),
            (
                MigrationError::CaptureHeld(IggyError::ClusterMigrationUnsupportedProfile),
                HALTED,
            ),
            (MigrationError::GrantRequested, REFUSED),
            (
                MigrationError::GrantRecorded {
                    id: MigrationId::try_from(1).expect("migration id"),
                    marker: PathBuf::from("data.migration-granted"),
                },
                REFUSED,
            ),
            (
                MigrationError::RevocationPending {
                    journal: PathBuf::from("migration"),
                    id: MigrationId::try_from(1).expect("migration id"),
                },
                REFUSED,
            ),
            (MigrationError::Occupied, REFUSED),
            (
                MigrationError::Certificate {
                    failures: BTreeMap::from([(1, "invalid signature")]),
                },
                1,
            ),
            (
                MigrationError::CopyLagging {
                    remaining: 1099,
                    limit: 1000,
                },
                HALTED,
            ),
        ] {
            assert_eq!(CommandError::from(error).exit_code(), ExitCode::from(code));
        }
    }

    #[test]
    fn given_migration_arguments_when_parsing_should_require_config_or_abort() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(
                ["iggy-upgrade", "--deployment", "cluster.toml", "migrate"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
        };
        assert!(parse(&[]).is_err());
        assert!(parse(&["--abort", "--config", "migration.toml"]).is_err());
        assert!(parse(&["--discard-revocation", "--config", "migration.toml"]).is_err());
        assert!(parse(&["--discard-revocation", "--abort"]).is_err());
        assert!(matches!(
            parse(&["--abort"]).unwrap().command,
            Command::Migrate(MigrateArguments {
                abort: true,
                discard_revocation: false,
                config: None
            })
        ));
        assert!(matches!(
            parse(&["--discard-revocation"]).unwrap().command,
            Command::Migrate(MigrateArguments {
                abort: false,
                discard_revocation: true,
                config: None
            })
        ));
        assert!(matches!(
            parse(&["--config", "migration.toml"]).unwrap().command,
            Command::Migrate(MigrateArguments {
                abort: false,
                discard_revocation: false,
                config: Some(_)
            })
        ));
    }

    #[tokio::test]
    async fn given_a_migration_guard_when_cancelling_should_never_signal_the_next_roll() {
        let root = tempdir().unwrap();
        let data = format!(
            r#"journal="{}"
restart_policies_disabled=true
slots=[]
[cluster]
username="iggy"
activation_level=2
password={{source="environment",variable="TEST_MIGRATION"}}"#,
            root.path().display()
        );
        let deployment: Deployment = toml::from_str(&data).unwrap();
        let (mut owner, _) = ControlJournal::<RollingPlan>::open(root.path()).unwrap();
        let _reservation = owner
            .append(JournalEntry::MigrationGuard(Digest::of(b"guard")))
            .unwrap();
        assert_eq!(cancel(&deployment).await.unwrap(), ExitCode::from(REFUSED));
        assert!(!root.path().read_dir().unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(upgrade::rolling::CANCEL_MARKER)
        }));
    }

    #[test]
    fn given_each_stop_disposition_when_printing_status_should_show_the_recorded_outcome_and_halt()
    {
        let candidate = candidate_identity().unwrap();
        for (forced, reconciled, disposition, halt) in [
            (Some(true), false, "forced stop", Some("forced outcome")),
            (Some(false), false, "graceful stop", None),
            (
                None,
                true,
                "exit observed, stop disposition unknown",
                Some("uncertain outcome"),
            ),
        ] {
            let root = tempdir().unwrap();
            let (mut journal, _) = ControlJournal::<RollingPlan>::open(root.path()).unwrap();
            let slot = NodeSlot(1);
            let generation = journal
                .accept_plan(
                    Digest::of(b"assessment"),
                    RollingPlan {
                        selection_epoch: None,
                        release_state: ReleaseState {
                            activation_level: candidate.activation_level,
                            pending_activation: None,
                            replica_auth: false,
                        },
                        id: None,
                        lifetime: None,
                        source: candidate.key.clone(),
                        target: SelectedExecutable {
                            path: PathBuf::from("/opt/iggy/iggy-server"),
                            digest: Digest::of(b"target"),
                            identity: candidate.clone(),
                        },
                        order: vec![slot],
                        voters: BTreeSet::from([slot]),
                        disks: BTreeMap::from([(slot, DiskIncarnation(9))]),
                        processes: BTreeMap::new(),
                    },
                )
                .unwrap();
            let _intent = journal
                .append(JournalEntry::StepIntended(StepIntent {
                    generation,
                    step: StepNumber(1),
                    request: RequestKey(11),
                    expected: ExpectedPrior::default(),
                    target: StepTarget {
                        slot,
                        disk: DiskIncarnation(9),
                        boot: Some(BootIdentity(5)),
                    },
                    effect: IntendedEffect::StopProcess,
                }))
                .unwrap();
            let _outcome = journal
                .append(JournalEntry::StepFinished {
                    generation,
                    step: StepNumber(1),
                    outcome: StepOutcome::Stopped { forced, reconciled },
                })
                .unwrap();
            let plan = journal.state().latest_plan().unwrap();

            let text = describe(plan);
            let json: serde_json::Value =
                serde_json::from_str(&status_json(Some(plan), None::<&()>, &[]).unwrap()).unwrap();

            assert!(
                text.contains(&format!("1 stop_process on {slot}: {disposition}.")),
                "{text}"
            );
            assert_eq!(
                json["rolling"]["steps"][0]["outcome"]["stopped"],
                serde_json::json!({"forced": forced, "reconciled": reconciled})
            );
            if let Some(halt) = halt {
                assert!(text.contains("Halted: "), "{text}");
                assert!(text.contains(halt), "{text}");
                assert_eq!(
                    json["rolling"]["recovery"]["cause"],
                    serde_json::json!("stop_outcome_unknown")
                );
            } else {
                assert!(!text.contains("Halted: "), "{text}");
                assert!(json["rolling"]["recovery"].is_null());
            }
        }
    }
}

#[cfg(test)]
mod restart_tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn given_selector_results_when_formatting_should_show_nodes_without_debug_wrappers() {
        assert_eq!(slot_list(&[]), "no nodes");
        assert_eq!(slot_list(&[NodeSlot(1), NodeSlot(7)]), "node 1, node 7");
    }

    #[test]
    fn given_a_selector_or_restart_when_arguments_conflict_should_refuse_before_opening_a_journal()
    {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(
                ["iggy-upgrade", "--deployment", "cluster.toml"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
        };
        assert!(parse(&["select", "--slot", "1", "--executable", "server"]).is_err());
        assert!(parse(&["select", "--check", "--slot", "1", "--executable", "server"]).is_ok());
        assert!(parse(&["restart", "--resume", "--target", "server"]).is_err());
        assert!(parse(&["restart", "--cancel", "--backup", "dir"]).is_err());
        assert!(parse(&["restart", "--resume"]).is_ok());
        assert!(
            parse(&[
                "stage",
                "--source",
                "original",
                "--into",
                "copy",
                "--convert"
            ])
            .is_err()
        );
        assert!(parse(&["restore", "--resume", "--backup", "dir"]).is_err());
        assert!(parse(&["restore", "--resume"]).is_ok());
    }
    #[test]
    fn given_a_declared_release_when_parsing_should_distinguish_bad_components() {
        assert!(matches!(
            declared_release("1.2.3"),
            Err(DeclaredReleaseError::Shape)
        ));
        assert!(matches!(
            declared_release("x/17"),
            Err(DeclaredReleaseError::Version(_))
        ));
        assert!(matches!(
            declared_release("1.2.3/x"),
            Err(DeclaredReleaseError::Wire(_))
        ));
        assert_eq!(declared_release("1.2.3/17").unwrap().wire.0, 17);
    }
    #[test]
    fn given_a_running_slot_when_restoring_should_require_the_selected_generation() {
        let selected = PlanGeneration(9);
        let running = Some(NodeSlot(2));
        for requested in [None, Some(1)] {
            let error = check_generation(requested, running, selected).unwrap_err();
            assert_eq!(error.exit_code(), ExitCode::from(REFUSED));
            assert!(error.to_string().contains("--generation 9"));
        }
        check_generation(Some(9), running, selected).unwrap();
        check_generation(None, None, selected).unwrap();
    }

    #[test]
    fn given_a_plan_refusal_when_exiting_should_distinguish_io_failure() {
        let refused = CommandError::from(RestartError::InvalidPlan("disk mismatch"));
        assert_eq!(refused.exit_code(), ExitCode::from(REFUSED));
        let failed = CommandError::from(RestartError::Io {
            path: "/backup".into(),
            source: io::ErrorKind::PermissionDenied.into(),
        });
        assert_eq!(failed.exit_code(), ExitCode::FAILURE);
    }

    #[test]
    fn given_multiple_backups_when_choosing_should_use_the_highest_numeric_generation() {
        let root = tempdir().unwrap();
        for entry in [
            "g9.recovery",
            "g11.recovery",
            "g42.recovery.tmp",
            "g900.other",
        ] {
            fs::write(root.path().join(entry), b"").unwrap();
        }
        assert_eq!(
            newest_recovery_record(root.path()).unwrap(),
            root.path().join("g11.recovery")
        );
    }
    #[test]
    fn given_large_boot_ids_when_printing_status_should_preserve_each_value() {
        #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct DecodedStatus {
            rolling: Option<u128>,
            coordinated: Option<u128>,
            journal_damage: Vec<String>,
        }

        let boot = u128::MAX;
        for (rolling, coordinated) in [
            (None, None),
            (Some(&boot), None),
            (None, Some(&boot)),
            (Some(&boot), Some(&boot)),
        ] {
            let encoded = status_json(rolling, coordinated, &[]).unwrap();
            let plans: BTreeMap<String, Option<u128>> = serde_json::from_str(&encoded).unwrap();
            assert_eq!(plans.len(), 2);
            assert_eq!(plans["rolling"].as_ref(), rolling);
            assert_eq!(plans["coordinated"].as_ref(), coordinated);
        }
        let damage = vec!["damaged rolling journal suffix".to_owned()];
        let encoded = status_json(Some(&boot), None::<&u128>, &damage).unwrap();
        let decoded: DecodedStatus = serde_json::from_str(&encoded).unwrap();
        assert_eq!(
            decoded,
            DecodedStatus {
                rolling: Some(boot),
                coordinated: None,
                journal_damage: damage,
            }
        );
    }

    #[test]
    fn given_relative_roots_when_planning_a_restart_should_use_absolute_paths() {
        let cli = Cli::try_parse_from([
            "iggy-upgrade",
            "--deployment",
            "cluster.toml",
            "restart",
            "--target",
            "/server",
            "--backup",
            "backup",
            "--rehearsal",
            "rehearsal",
        ])
        .unwrap();
        let Command::Restart(arguments) = cli.command else {
            panic!("expected restart");
        };
        let (_, backup, rehearsal) = arguments.paths().unwrap();
        assert!(backup.is_absolute() && rehearsal.is_absolute());
    }

    #[test]
    fn given_a_level_published_during_a_restart_when_reporting_should_name_both_levels() {
        let state = |level, pending: Option<u32>| ReleaseState {
            activation_level: ActivationLevel(level),
            pending_activation: pending.map(ActivationLevel),
            replica_auth: false,
        };
        let assessed = Some(ActivationLevel(1));
        assert_eq!(
            activation_report(Some(state(1, None)), assessed),
            ["The cluster publishes activation level 1."]
        );

        let lines = activation_report(Some(state(2, Some(3))), assessed);

        assert_eq!(lines[0], "The cluster publishes activation level 2.");
        assert_eq!(lines[1], "An activation to level 3 is pending.");
        assert!(lines[2].contains("changed from 1 to 2"), "{lines:?}");
        assert_eq!(activation_report(Some(state(2, None)), None).len(), 1);
        assert_eq!(activation_report(None, assessed), Vec::<String>::new());
    }
}

#[cfg(test)]
mod assessment_tests {
    use super::*;

    #[test]
    fn given_missing_evidence_when_reporting_should_distinguish_lease_and_endpoint_failures() {
        let slot = NodeSlot(2);
        let lost = ControlError::Evidence(ControlFailure::Supervisor(slot, "lease".into()));
        let lease_blocker = evidence_blocker(slot, &lost);
        assert_eq!(lease_blocker.kind, BlockerKind::NoExclusiveControl);
        assert_eq!(lease_blocker.next_action, NextAction::AcquireControl);
        for failure in [
            ControlFailure::MissingGauge(slot, "partitions_awaiting_load"),
            ControlFailure::WrongProcess(slot, 3, 4),
            ControlFailure::Http(Some(404), "metrics".into()),
        ] {
            let blocker = evidence_blocker(slot, &ControlError::Evidence(failure));
            assert_eq!(blocker.kind, BlockerKind::IncompleteObservation);
            assert_eq!(blocker.next_action, NextAction::ObserveAgain);
        }
    }

    #[test]
    fn given_version_when_requested_should_identify_the_server_and_wire_revision() {
        let output = Cli::try_parse_from(["iggy-upgrade", "--version"])
            .unwrap_err()
            .to_string();
        assert!(output.contains(CANDIDATE_SERVER_RELEASE));
        assert!(output.contains(&format!("replica wire revision {REPLICA_WIRE_REVISION}")));
    }
}
