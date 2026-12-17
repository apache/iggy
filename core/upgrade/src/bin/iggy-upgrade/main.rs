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

//! Assess, roll, resume and cancel an in-place upgrade of one supervised Apache Iggy deployment.

use clap::{Args, Parser, Subcommand};
use iggy_binary_protocol::REPLICA_WIRE_REVISION;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::LazyLock;
use strum::IntoEnumIterator;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry, fmt};
use upgrade::assessment::{
    Assessment, AssessmentError, AssessmentRequest, Blocker, BlockerKind, BlockerOwner, NextAction,
    Supervision, assess,
};
use upgrade::catalog::{CANDIDATE_SERVER_RELEASE, compiled_matrix};
use upgrade::cluster_control::{ControlError, ControlFailure, SdkClusterControl};
use upgrade::deployment::{Deployment, DeploymentError};
use upgrade::ids::{NodeSlot, PlanGeneration};
use upgrade::journal::{ControlJournal, JournalEntry, JournalError, PlanState, RecordSequence};
use upgrade::matrix::StepMode;
use upgrade::rolling::{
    RollProgress, RollingController, RollingError, RollingPlan, RollingPolicy, Survey,
    cancel_marker, deployment_observation, rolling_plan, survey,
};
use upgrade::supervisor::{LocalExecutor, SelectedExecutable, Supervisor, SupervisorError};

static VERSION: LazyLock<String> = LazyLock::new(|| {
    format!(
        "{} (server {CANDIDATE_SERVER_RELEASE}, replica wire revision {REPLICA_WIRE_REVISION})",
        env!("CARGO_PKG_VERSION")
    )
});

const REFUSED: u8 = 4;
const HALTED: u8 = 3;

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
    /// Print the open or newest plan from the journal without taking it over.
    Status(StatusArguments),
    /// Continue a halted plan once its recovery choice was taken.
    Resume,
    /// Stop dispatching, finish the step in flight and close its window.
    Cancel,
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

#[derive(Debug, Args)]
struct StatusArguments {
    /// Print the plan as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, thiserror::Error)]
enum CommandError {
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
    #[error("cannot write the output: {0}")]
    Output(#[from] io::Error),
    #[error("cannot encode the output: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("plan {0} is still open, resume or cancel it first")]
    PlanOpen(u64),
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
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode, CommandError> {
    let deployment = Deployment::load(&cli.deployment)?;
    match cli.command {
        Command::Assess(arguments) => assess_target(&deployment, &arguments).await,
        Command::Roll(arguments) => roll(&deployment, arguments).await,
        Command::Status(arguments) => status(&deployment, arguments.json),
        Command::Resume => resume(&deployment).await,
        Command::Cancel => cancel(&deployment).await,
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
    match ControlJournal::<RollingPlan>::open(&deployment.journal) {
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
    if let Some(open) = journal.state().open_plan() {
        return Err(CommandError::PlanOpen(open.generation.0));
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
    let plan = rolling_plan(&assessed.survey, assessed.target, order)?;
    let mut controller = RollingController::new(
        journal,
        cluster,
        executor,
        RollingPolicy::from(deployment.policy),
        Supervision::ExclusiveLocal,
    );
    let _: PlanGeneration = controller.accept(plan, &assessed.assessment)?;
    report(controller.drive(false).await?, false)
}

fn status(deployment: &Deployment, json: bool) -> Result<ExitCode, CommandError> {
    if !json {
        print(&format!("Journal {}", deployment.journal.display()))?;
    }
    let state = ControlJournal::<RollingPlan>::inspect(&deployment.journal)?;
    let Some(plan) = state.open_plan().or_else(|| state.latest_plan()) else {
        print(if json {
            "null"
        } else {
            "No plan was ever accepted."
        })?;
        return Ok(ExitCode::SUCCESS);
    };
    if json {
        print(&serde_json::to_string_pretty(plan)?)?;
    } else {
        print(&describe(plan))?;
    }
    Ok(ExitCode::SUCCESS)
}

async fn resume(deployment: &Deployment) -> Result<ExitCode, CommandError> {
    let (journal, _) = ControlJournal::<RollingPlan>::open(&deployment.journal)?;
    let mut controller = controller(deployment, journal)?;
    report(controller.drive(true).await?, false)
}

async fn cancel(deployment: &Deployment) -> Result<ExitCode, CommandError> {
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
    report(controller.drive(false).await?, true)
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
            if cancelling {
                print(
                    "Cancellation was recorded. Take the recovery action, then run resume to apply it.",
                )?;
            }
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
        let outcome = step
            .outcome
            .as_ref()
            .map_or("outcome unknown", <&'static str>::from);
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
