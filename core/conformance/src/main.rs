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

//! The `iggy-conformance` command: runs the corpus against an SDK agent,
//! serves the agent of the Rust SDK, checks the test files, and joins the
//! reports of several runs into one matrix.

use clap::{Parser, Subcommand};
use iggy_conformance::agent;
use iggy_conformance::agent_host::AgentCommand;
use iggy_conformance::format::{self, Credentials, LoadError, Transport};
use iggy_conformance::report::{self, RunFailure, Totals};
use iggy_conformance::runner::{ClusterAddresses, RunConfig, RunError, RunReport, Runner};
use iggy_conformance::skips::{SkipList, SkipListError};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(about = "Runs the cross-SDK conformance corpus of Apache Iggy")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs the corpus against an SDK agent.
    Run(RunArgs),
    /// Serves the agent protocol for the Rust SDK on stdin and stdout.
    Agent,
    /// Runs tests with the Rust agent and prints every answer as a JSON line.
    /// Review the output before it becomes an expectation: a recorded value
    /// turns a bug of the Rust SDK into the contract.
    Record(RunArgs),
    /// Loads and checks every test file without a server.
    Check {
        #[arg(long, default_value = "conformance/tests")]
        tests: PathBuf,
    },
    /// Joins JSON reports of several runs into one Markdown matrix.
    Matrix {
        reports: Vec<PathBuf>,
        #[arg(long)]
        markdown: Option<PathBuf>,
    },
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long, default_value = "conformance/tests")]
    tests: PathBuf,
    /// The TCP address of the single node.
    #[arg(
        long,
        env = "IGGY_CONFORMANCE_SERVER",
        default_value = "127.0.0.1:8090"
    )]
    server: String,
    /// The TCP address of a node that cannot reach quorum.
    #[arg(long, env = "IGGY_CONFORMANCE_NO_QUORUM")]
    no_quorum: Option<String>,
    /// The TCP address of the primary of a two-node cluster.
    #[arg(long, env = "IGGY_CONFORMANCE_LEADER", requires = "follower")]
    leader: Option<String>,
    /// The TCP address of the backup of a two-node cluster.
    #[arg(long, env = "IGGY_CONFORMANCE_FOLLOWER", requires = "leader")]
    follower: Option<String>,
    /// The host that the cluster nodes advertise to clients from that host. The
    /// orchestrator listens there on the port of each node and dials the
    /// nodes from it.
    #[arg(long, env = "IGGY_CONFORMANCE_CLUSTER_PROXY_HOST", requires = "leader")]
    cluster_proxy_host: Option<String>,
    /// `rust` for the built-in agent, or a shell command that starts an agent.
    #[arg(long, default_value = "rust")]
    agent: String,
    #[arg(long, value_enum, default_value = "tcp")]
    transport: TransportArg,
    #[arg(long, env = "IGGY_ROOT_USERNAME", default_value = "iggy")]
    username: String,
    #[arg(long, env = "IGGY_ROOT_PASSWORD", default_value = "iggy")]
    password: String,
    /// Runs only the tests whose id contains this text.
    #[arg(long)]
    filter: Option<String>,
    /// The longest wait for one answer that has no time bound.
    #[arg(long, default_value = "90s", value_parser = humantime::parse_duration)]
    call_timeout: Duration,
    /// The longest wait for the agent's hello, which covers its start.
    #[arg(long, default_value = "300s", value_parser = humantime::parse_duration)]
    hello_timeout: Duration,
    #[arg(long)]
    junit: Option<PathBuf>,
    #[arg(long)]
    json: Option<PathBuf>,
    /// Fails the run on a skip that this list does not allow.
    #[arg(long)]
    skips: Option<PathBuf>,
    /// The servers are new and belong to this run, so the orchestrator cleans
    /// each one fully before each test. Without it, the run deletes only what
    /// it created.
    #[arg(long)]
    disposable: bool,
}

/// Why a command fails.
#[derive(Debug, thiserror::Error)]
enum CliError {
    #[error(transparent)]
    Load(#[from] LoadError),
    #[error(transparent)]
    Skips(#[from] SkipListError),
    #[error(transparent)]
    Run(#[from] RunError),
    #[error("agent: {0}")]
    Agent(std::io::Error),
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{path}: {source}")]
    Report {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("record runs the Rust agent only, so it takes no other --agent")]
    RecordAgent,
    #[error(
        "record prints its answers and passes past mismatches, so it takes no --junit, --json or --skips"
    )]
    RecordReports,
    #[error("the conformance run failed: {0}")]
    Failed(#[from] RunFailure),
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum TransportArg {
    Tcp,
    Http,
    Quic,
    Websocket,
}

impl From<TransportArg> for Transport {
    fn from(transport: TransportArg) -> Self {
        match transport {
            TransportArg::Tcp => Self::Tcp,
            TransportArg::Http => Self::Http,
            TransportArg::Quic => Self::Quic,
            TransportArg::Websocket => Self::Websocket,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let cli = Cli::parse();
    let outcome = match cli.command {
        Command::Agent => agent::serve_stdio().await.map_err(CliError::Agent),
        Command::Check { tests } => check(&tests),
        Command::Matrix { reports, markdown } => matrix(&reports, markdown.as_deref()),
        Command::Run(args) => run(args, false).await,
        Command::Record(args) => run(args, true).await,
    };
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

/// Loads every file as a run does, which also decodes the arguments of each
/// call, so a mistake in a test file never reaches an agent.
fn check(tests: &Path) -> Result<(), CliError> {
    let files = format::load_corpus(tests)?;
    let count: usize = files.iter().map(|file| file.file.tests.len()).sum();
    println!("{} files with {count} tests are valid", files.len());
    Ok(())
}

fn matrix(paths: &[PathBuf], markdown: Option<&Path>) -> Result<(), CliError> {
    let mut reports = Vec::new();
    for path in paths {
        let text = std::fs::read_to_string(path).map_err(|source| CliError::Read {
            path: path.clone(),
            source,
        })?;
        let report: RunReport = serde_json::from_str(&text).map_err(|source| CliError::Report {
            path: path.clone(),
            source,
        })?;
        reports.push(report);
    }
    let table = report::matrix_markdown(&reports);
    markdown.map_or_else(
        || {
            print!("{table}");
            Ok(())
        },
        |path| write(path, &table),
    )
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "`stop` consumes `runner`, so nothing drops late"
)]
async fn run(args: RunArgs, record: bool) -> Result<(), CliError> {
    if record && args.agent != "rust" {
        return Err(CliError::RecordAgent);
    }
    if record && (args.junit.is_some() || args.json.is_some() || args.skips.is_some()) {
        return Err(CliError::RecordReports);
    }
    let files = format::load_corpus(&args.tests)?;
    let skips = args.skips.as_deref().map(SkipList::load).transpose()?;
    let config = RunConfig {
        server: args.server,
        no_quorum: args.no_quorum,
        cluster: args
            .leader
            .zip(args.follower)
            .map(|(leader, follower)| ClusterAddresses {
                leader,
                follower,
                proxy_host: args.cluster_proxy_host,
            }),
        root: Credentials {
            username: args.username,
            password: args.password,
        },
        transport: args.transport.into(),
        agent: if record || args.agent == "rust" {
            AgentCommand::BuiltIn
        } else {
            AgentCommand::Shell(args.agent)
        },
        call_timeout: args.call_timeout,
        hello_timeout: args.hello_timeout,
        filter: args.filter.clone(),
        record,
        disposable: args.disposable,
        skips: skips.clone(),
    };
    let mut runner = Runner::start(config).await?;
    tracing::info!(
        "Running against the {} agent {}",
        runner.hello().sdk,
        runner.hello().sdk_version
    );
    let reports = Reports {
        junit: args.junit.as_deref(),
        json: args.json.as_deref(),
    };
    // The reports grow after each test, so a run that a job kills still
    // leaves them for its finished tests.
    let report = runner
        .run(&files, |partial| {
            if let Err(error) = reports.write(partial) {
                tracing::error!("{error}");
            }
        })
        .await;
    runner.stop().await;
    reports.write(&report)?;

    let totals = Totals::of(&report.tests);
    println!(
        "{}: {} passed, {} failed, {} known divergences, {} errored, {} skipped",
        report.sdk, totals.passed, totals.failed, totals.known, totals.errored, totals.skipped
    );
    for test in &report.tests {
        if let Some(listed) = &test.listed {
            println!("listed: {}: {} ({})", test.id, listed.reason, listed.issue);
        }
    }
    let violations = skips
        .as_ref()
        .map_or_default(|list| list.violations(&report, args.filter.is_some()));
    for violation in &violations {
        eprintln!("{violation}");
    }
    totals.verdict(violations.len())?;
    Ok(())
}

/// Where the reports of a run go.
struct Reports<'a> {
    junit: Option<&'a Path>,
    json: Option<&'a Path>,
}

impl Reports<'_> {
    fn write(&self, report: &RunReport) -> Result<(), CliError> {
        if let Some(path) = self.junit {
            write(path, &report::junit_xml(report))?;
        }
        if let Some(path) = self.json {
            let json = serde_json::to_string_pretty(report).map_err(|source| CliError::Report {
                path: path.to_path_buf(),
                source,
            })?;
            write(path, &json)?;
        }
        Ok(())
    }
}

fn write(path: &Path, text: &str) -> Result<(), CliError> {
    std::fs::write(path, text).map_err(|source| CliError::Write {
        path: path.to_path_buf(),
        source,
    })
}
