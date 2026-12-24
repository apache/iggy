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

//! Runs the tests of a corpus against one agent and judges every answer.

use crate::agent::RustAgent;
use crate::agent_host::{AgentCommand, AgentHost, HostError};
use crate::api::Method;
use crate::canonical::{ClusterMetadataResult, ClusterNodeResult};
use crate::format::{
    self, AdminCall, ClientSpec, Credentials, EntityArgs, EntitySpec, ErrorExpectation,
    FrameExpectation, LoadedFile, Login, LoginKeyword, Node, ORCHESTRATOR, Operation,
    OrchestratorCall, PROXY, ProxyCall, Requirements, TaskArgs, TestCase, Topology, Transport,
    WaitArgs,
};
use crate::matcher::{self, Captures, MatchError, compact};
use crate::protocol::{Answer, CreateClientArgs, EntityKind, Hello, Reply, Request};
use crate::proxy::{ClientArgs, FailFramesArgs, ProxyHub, RefuseConnectionsArgs};
use crate::skips::SkipList;
use crate::wire::{self, WireU64};
use iggy_common::IggyErrorDiscriminants;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::{Duration, Instant};
use strum::IntoStaticStr;

/// The entity id of the orchestrator's own client.
const ADMIN: &str = "admin";

/// The entity id of the orchestrator's client of the cluster leader.
const CLUSTER_ADMIN: &str = "admin-cluster";

/// How long past a time bound the runner waits before it calls an answer
/// late, so that a late answer fails with its time instead of a timeout.
const LATE_GRACE: Duration = Duration::from_secs(1);

/// The pause between two reads of an `eventually` operation.
const EVENTUALLY_INTERVAL: Duration = Duration::from_millis(100);

/// How long a reset may take before the runner restarts the agent.
const RESET_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a new partition may stay unreadable after `initial_data`.
const PARTITION_READY_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest wait for one call of the admin client. A server that hangs
/// then costs one test, not the job.
const ADMIN_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the node given as `--leader` may take to lead at the start.
const LEADER_TIMEOUT: Duration = Duration::from_secs(30);

/// The errors of a create whose outcome is unknown: the server can hold the
/// resource although the call failed.
const UNCERTAIN_CODES: [u32; 1] = [IggyErrorDiscriminants::OperationUncertain as u32];

/// The errors that name a retained operation, from 14006 to 14010. Agent
/// rule 2 gives each of them an `operation_id`.
const RETAINED_CODES: [u32; 5] = [
    IggyErrorDiscriminants::OperationUncertain as u32,
    IggyErrorDiscriminants::LaneBlocked as u32,
    IggyErrorDiscriminants::OperationNotRetained as u32,
    IggyErrorDiscriminants::PartitionLaneBlocked as u32,
    IggyErrorDiscriminants::FetchProgressUncertain as u32,
];

/// The error that also names its partition.
const PARTITION_LANE_BLOCKED: u32 = IggyErrorDiscriminants::PartitionLaneBlocked as u32;

/// What a run tests, against which servers, and with which agent.
#[derive(Debug, Clone)]
pub struct RunConfig {
    /// The TCP address of the single node.
    pub server: String,
    /// The TCP address of a node that cannot reach quorum, if one runs.
    pub no_quorum: Option<String>,
    /// The TCP addresses of the primary and of a backup of a cluster, if one runs.
    pub cluster: Option<ClusterAddresses>,
    /// The root user of every server, for the admin clients and for the
    /// clients that a test logs in as `root`.
    pub root: Credentials,
    /// The transport of the SDK clients. The admin clients always use TCP.
    pub transport: Transport,
    /// The agent program to start.
    pub agent: AgentCommand,
    /// The longest wait for one answer without a time bound.
    pub call_timeout: Duration,
    /// The longest wait for the hello of the agent, which covers its start.
    pub hello_timeout: Duration,
    /// Runs only the tests whose id contains this text.
    pub filter: Option<String>,
    /// Prints every answer as a JSON line and continues past mismatches, so
    /// that a test author can start from what the agent observed.
    pub record: bool,
    /// The servers are new and belong to this run, so each test starts from
    /// an empty server. Without it, the run deletes only what it created.
    pub disposable: bool,
    /// The skip list, whose entries the reports name.
    pub skips: Option<SkipList>,
}

/// The two nodes of the cluster of a run.
#[derive(Debug, Clone)]
pub struct ClusterAddresses {
    /// The TCP address of the node that must lead the cluster at the start.
    pub leader: String,
    /// The TCP address of the other node.
    pub follower: String,
    /// The host that the nodes advertise to clients from that host. The
    /// orchestrator listens there on the port of each node and dials the
    /// nodes from it, so every SDK client of the cluster goes through the
    /// fault proxy, a redirect included, and the admin client stays direct.
    pub proxy_host: Option<String>,
}

/// The proxy listener of a cluster node, as `fail_frames` and `expect_frames`
/// name it in place of a client.
pub(crate) const LEADER_LISTENER: &str = "@leader";
pub(crate) const FOLLOWER_LISTENER: &str = "@follower";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", content = "reason", rename_all = "snake_case")]
pub(crate) enum Verdict {
    Passed,
    Failed(String),
    Skipped(String),
    /// The test could not run: an agent failure, or a mistake in the file.
    Errored(String),
}

/// Where a test stopped: an operation, counted from 0, or a phase around the
/// operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Stage {
    /// The operation at this index of the test.
    Operation(usize),
    /// A phase before or after the operations.
    Phase(Phase),
}

/// A stage of a test outside its operations, in the order in which they run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, IntoStaticStr)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Phase {
    /// The check of `run_on` against the run, before any call.
    Requirements,
    /// The admin calls of `initial_data`.
    InitialData,
    /// The creates of `create_entities`.
    CreateEntities,
    /// The check of `expect_frames` after the operations.
    ExpectFrames,
    /// The admin calls of `outcome` after the operations.
    Outcome,
}

impl Default for Stage {
    fn default() -> Self {
        Self::Phase(Phase::Requirements)
    }
}

impl fmt::Display for Stage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Operation(index) => write!(formatter, "operation {index}"),
            Self::Phase(phase) => formatter.write_str(phase.into()),
        }
    }
}

/// Why a test skipped. A missing topology or transport is a fact of the run,
/// and the other causes are gaps of the SDK that the skip list must name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SkipCause {
    /// The capabilities that the hello leaves out.
    Capability(Vec<String>),
    /// The agent answered `unsupported` at the stage of the test.
    Unsupported,
    Topology,
    Transport,
}

/// The entry of the skip list that names a failure or a skip.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listed {
    /// The link to the issue that tracks the gap.
    pub issue: String,
    /// Why the SDK fails or skips the test.
    pub reason: String,
}

/// The outcome of one test, as the JSON report holds it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestReport {
    /// The stable id of the test, `<file>#<description>`.
    pub id: String,
    pub(crate) file: String,
    pub(crate) description: String,
    #[serde(flatten)]
    pub(crate) verdict: Verdict,
    /// Where a failed or skipped test stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) operation: Option<Stage>,
    /// The answer at that stage of a failed test, with u64 values as numbers:
    /// `{result}`, `{error}` or `{timeout}` at an operation or in the outcome,
    /// and `{client, index, frame}` for the first frame that does not match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) answer: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cause: Option<SkipCause>,
    /// The entry of the skip list that names this failure or skip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listed: Option<Listed>,
    /// What a run on a shared server can leave behind: the creates of the
    /// test with an unknown outcome, and the deletes that failed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) leftovers: Vec<String>,
    pub(crate) duration_ms: u64,
}

/// The JSON report of a run, which `iggy-conformance matrix` reads back.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunReport {
    /// The SDK name from the hello of the agent, such as `rust`.
    pub sdk: String,
    pub(crate) sdk_version: String,
    pub(crate) transport: Transport,
    /// The tests in the order in which they ran.
    pub tests: Vec<TestReport>,
}

/// Why a run cannot start.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// An admin client cannot connect, log in or list the data of its server,
    /// or a `--disposable` server holds data.
    #[error("the admin client cannot start: {0}")]
    Admin(String),
    /// The agent does not start or sends no valid hello.
    #[error(transparent)]
    Agent(#[from] HostError),
    /// The hello of the agent does not list the transport of the run.
    #[error("the agent does not support the {0:?} transport of this run")]
    Transport(Transport),
    /// The cluster of the run cannot be used.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
}

/// A cluster that the run cannot use as it was given.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClusterError {
    /// The run has no cluster, and a test needs a node of one.
    #[error("no cluster in this run")]
    Absent,
    /// This node address has no port.
    #[error("{0} has no port")]
    NoPort(String),
    /// This proxy host is not an IP address.
    #[error("the cluster proxy host {0} is not an IP")]
    ProxyHost(String),
    /// The proxy listener of a node cannot bind its address.
    #[error("cannot listen at {address}: {reason}")]
    Listen {
        /// The address that the listener binds.
        address: String,
        /// The bind error.
        reason: String,
    },
    /// Another node than the one given as the leader leads the cluster.
    #[error("{leader} leads the cluster, not the node of --leader, {expected}")]
    OtherLeader {
        /// The node that leads.
        leader: String,
        /// The node given as the leader.
        expected: String,
    },
    /// No node led the cluster within this time, with the last reason.
    #[error("no node led the cluster within {0:?}: {1}")]
    NoLeader(Duration, String),
}

/// Runs the tests of a corpus against one agent, with the admin clients and
/// the fault proxies of the run.
pub struct Runner {
    config: RunConfig,
    admin: RustAgent,
    sdk_addresses: HashMap<String, String>,
    proxy: ProxyHub,
    /// The listeners of the cluster nodes, open for the whole run.
    node_proxy: ProxyHub,
    host: Option<AgentHost>,
    hello: Hello,
}

impl Runner {
    /// Connects the admin client, checks the leader of a cluster and starts
    /// the agent.
    ///
    /// # Errors
    ///
    /// Fails when the server or the agent cannot be reached, or when the
    /// node given as the leader does not lead.
    pub async fn start(config: RunConfig) -> Result<Self, RunError> {
        let admin = RustAgent::default();
        let mut admins = vec![(ADMIN, config.server.clone())];
        if let Some(cluster) = &config.cluster {
            admins.push((CLUSTER_ADMIN, cluster.leader.clone()));
        }
        for (entity, address) in &admins {
            let args = admin_client_args(address, &config.root)?;
            let create = Request::Create {
                kind: EntityKind::Client,
                entity: (*entity).to_owned(),
                args,
            };
            match tokio::time::timeout(ADMIN_TIMEOUT, admin.handle(create)).await {
                Ok(Answer {
                    reply: Reply::Result(_),
                    ..
                }) => {}
                Ok(answer) => return Err(RunError::Admin(answer.reply.to_string())),
                Err(_) => {
                    return Err(RunError::Admin(format!(
                        "{address} did not answer within {ADMIN_TIMEOUT:?}"
                    )));
                }
            }
            // A run cleans a whole server only when it provisioned the server,
            // and a wrong address must not name a server that holds data.
            if config.disposable {
                let holdings = tokio::time::timeout(
                    ADMIN_TIMEOUT,
                    admin.holdings(entity, &config.root.username),
                )
                .await
                .map_err(|_| RunError::Admin(format!("{address} did not list its data")))?
                .map_err(|error| RunError::Admin(error.to_string()))?;
                if !holdings.is_empty() {
                    return Err(RunError::Admin(format!(
                        "--disposable needs a new server, and {address} holds {}",
                        holdings.join(", ")
                    )));
                }
            }
        }
        let mut node_proxy = ProxyHub::default();
        if let Some(cluster) = &config.cluster {
            await_leader(&admin, cluster).await?;
            if config.transport == Transport::Tcp
                && let Some(proxy_host) = &cluster.proxy_host
            {
                for (key, upstream) in [
                    (LEADER_LISTENER, &cluster.leader),
                    (FOLLOWER_LISTENER, &cluster.follower),
                ] {
                    let bind = advertised(proxy_host, upstream)?;
                    let source = proxy_host
                        .parse()
                        .map_err(|_| ClusterError::ProxyHost(proxy_host.clone()))?;
                    let _address = node_proxy
                        .listen_at(key, &bind, upstream, Some(source))
                        .await
                        .map_err(|error| ClusterError::Listen {
                            address: bind.clone(),
                            reason: error.to_string(),
                        })?;
                }
            }
        }
        let mut sdk_addresses = HashMap::new();
        if config.transport != Transport::Tcp {
            let single = read_roster(&admin, ADMIN).await?;
            let single_address =
                transport_address(&single.nodes, &config.server, config.transport)?;
            let _: Option<String> = sdk_addresses.insert(config.server.clone(), single_address);
            if let Some(cluster) = &config.cluster {
                let roster = read_roster(&admin, CLUSTER_ADMIN).await?;
                for tcp in [&cluster.leader, &cluster.follower] {
                    let address = transport_address(&roster.nodes, tcp, config.transport)?;
                    let _: Option<String> = sdk_addresses.insert(tcp.clone(), address);
                }
            }
        }
        let host = AgentHost::spawn(&config.agent, config.hello_timeout).await?;
        let hello = host.hello().clone();
        if !hello.transports.contains(&config.transport) {
            host.stop().await;
            return Err(RunError::Transport(config.transport));
        }
        Ok(Self {
            config,
            admin,
            sdk_addresses,
            host: Some(host),
            proxy: ProxyHub::default(),
            node_proxy,
            hello,
        })
    }

    /// The hello that the agent sent at its start.
    #[must_use]
    pub const fn hello(&self) -> &Hello {
        &self.hello
    }

    /// Runs every selected test of `files` in order, and hands the report to
    /// `progress` after each test, so that a run that a job kills still
    /// leaves the reports of its finished tests.
    pub async fn run(
        &mut self,
        files: &[LoadedFile],
        mut progress: impl FnMut(&RunReport),
    ) -> RunReport {
        let mut report = RunReport {
            sdk: self.hello.sdk.clone(),
            sdk_version: self.hello.sdk_version.clone(),
            transport: self.config.transport,
            tests: Vec::new(),
        };
        for file in files {
            for test in &file.file.tests {
                let id = file.test_id(test);
                if self
                    .config
                    .filter
                    .as_ref()
                    .is_some_and(|filter| !id.contains(filter.as_str()))
                {
                    continue;
                }
                let started = Instant::now();
                let ended = self.run_test(file, test, &id).await;
                let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                log_verdict(&id, &ended.verdict);
                let mut test_report = TestReport {
                    id,
                    file: file.name.clone(),
                    description: test.description.clone(),
                    verdict: ended.verdict,
                    operation: ended.operation,
                    answer: ended.answer,
                    cause: ended.cause,
                    listed: None,
                    leftovers: ended.leftovers,
                    duration_ms,
                };
                test_report.listed = self
                    .config
                    .skips
                    .as_ref()
                    .and_then(|skips| skips.listing(&report.sdk, &test_report));
                report.tests.push(test_report);
                progress(&report);
            }
        }
        report
    }

    /// Stops the agent and closes the admin client.
    pub async fn stop(mut self) {
        if let Some(host) = self.host.take() {
            host.stop().await;
        }
        self.admin.reset().await;
    }

    async fn run_test(&mut self, file: &LoadedFile, test: &TestCase, id: &str) -> Ended {
        if self.host.is_none() {
            match AgentHost::spawn(&self.config.agent, self.config.hello_timeout).await {
                Ok(host) if host.hello() == &self.hello => self.host = Some(host),
                Ok(host) => {
                    let hello = host.hello().clone();
                    host.stop().await;
                    return Ended::from(Verdict::Errored(format!(
                        "the restarted agent says {hello:?}, and the run started with {:?}",
                        self.hello
                    )));
                }
                Err(error) => {
                    return Ended::from(Verdict::Errored(format!(
                        "cannot restart the agent: {error}"
                    )));
                }
            }
        }
        let mut state = TestState {
            test: id.to_owned(),
            ..TestState::default()
        };
        let outcome = self.execute(file, test, &mut state).await;
        let mut ended = match outcome {
            Ok(()) => Ended::from(Verdict::Passed),
            Err(Step::Failed(reason)) => Ended {
                verdict: Verdict::Failed(reason),
                operation: Some(state.stage),
                answer: state.answer.take(),
                ..Ended::from(Verdict::Passed)
            },
            Err(Step::Skipped(cause, reason)) => Ended {
                verdict: Verdict::Skipped(reason),
                operation: Some(state.stage),
                cause: Some(cause),
                ..Ended::from(Verdict::Passed)
            },
            Err(Step::Errored(reason)) => Ended::from(Verdict::Errored(reason)),
            Err(Step::Agent(error)) => Ended::from(Verdict::Errored(format!("agent: {error}"))),
        };
        if !state.reset {
            self.reset_agent().await;
        }
        self.proxy.close_all();
        self.node_proxy.reset();
        // A disposable server loses everything before the next test, so
        // nothing that the test made stays.
        if !self.config.disposable {
            let failed = self.delete_created(&state).await;
            state.leftovers.extend(failed);
            for leftover in &state.leftovers {
                tracing::warn!("{id} can leave {leftover} on the server");
            }
            ended.leftovers = std::mem::take(&mut state.leftovers);
        }
        ended
    }

    /// Deletes the streams and users that the test created, newest first,
    /// and returns what it could not delete. A test can delete them itself,
    /// and the server can then give the id to another client, so each one is
    /// deleted only while it keeps the name and the creation time of the
    /// create.
    async fn delete_created(&self, state: &TestState) -> Vec<String> {
        let mut failed = Vec::new();
        for created in state.created.iter().rev() {
            let id = json!({ created.kind.id_field(): created.id });
            let current = match self
                .admin_call(created.admin, created.kind.get(), id.clone())
                .await
            {
                Reply::Result(Value::Null) => continue,
                Reply::Result(mut current) => {
                    match wire::to_numbers(&mut current, &wire::RESULT_FIELDS) {
                        Ok(()) => current,
                        Err(error) => {
                            failed.push(format!("{created}: cannot read it: {error}"));
                            continue;
                        }
                    }
                }
                other @ (Reply::Error(_) | Reply::Unsupported(_) | Reply::Failure(_)) => {
                    failed.push(format!("{created}: cannot read it: {other}"));
                    continue;
                }
            };
            if !created.is(&current) {
                tracing::info!("{created} was deleted, and its id now names another resource");
                continue;
            }
            match self
                .admin_call(created.admin, created.kind.delete(), id)
                .await
            {
                Reply::Result(_) => {}
                other @ (Reply::Error(_) | Reply::Unsupported(_) | Reply::Failure(_)) => {
                    failed.push(format!("{created}: the delete failed: {other}"));
                }
            }
        }
        failed
    }

    /// Records what a create call left on the server: the identity of a
    /// created stream or user, or the name of one whose create has an unknown
    /// outcome.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm per method, so that a new method needs a decision here"
    )]
    fn note_creation(state: &mut TestState, method: Method, args: &Value, reply: &Reply) {
        let kind = match method {
            Method::CreateStream => CreatedKind::Stream,
            Method::CreateUser => CreatedKind::User,
            Method::Connect
            | Method::Disconnect
            | Method::Ping
            | Method::LoginUser
            | Method::LogoutUser
            | Method::GetStream
            | Method::GetStreams
            | Method::UpdateStream
            | Method::DeleteStream
            | Method::GetTopic
            | Method::GetTopics
            | Method::CreateTopic
            | Method::UpdateTopic
            | Method::DeleteTopic
            | Method::SendMessages
            | Method::PollMessages
            | Method::CreateConsumerGroup
            | Method::GetConsumerGroup
            | Method::DeleteConsumerGroup
            | Method::StoreConsumerOffset
            | Method::GetConsumerOffset
            | Method::DeleteConsumerOffset
            | Method::StoreConsumerPosition
            | Method::DeleteConsumerPosition
            | Method::GetStreamsPage
            | Method::GetTopicsPage
            | Method::GetConsumerGroupsPage
            | Method::GetUsersPage
            | Method::GetPartitionsPage
            | Method::CreatePartitions
            | Method::DeletePartitions
            | Method::DeleteSegments
            | Method::GetConsumerGroups
            | Method::JoinConsumerGroup
            | Method::LeaveConsumerGroup
            | Method::BuildReader
            | Method::BuildConsumer
            | Method::ResolveOperation
            | Method::AbandonOperation
            | Method::SendBinaryRequest
            | Method::SendBinaryRequestToReplica
            | Method::DescribeOptions
            | Method::GetMe
            | Method::GetClient
            | Method::GetClients
            | Method::GetStats
            | Method::Snapshot
            | Method::RetireGeoOrigin
            | Method::GetUser
            | Method::GetUsers
            | Method::UpdatePermissions
            | Method::ChangePassword
            | Method::GetPersonalAccessTokens
            | Method::CreatePersonalAccessToken
            | Method::DeletePersonalAccessToken
            | Method::LoginWithPersonalAccessToken
            | Method::UpdateUser
            | Method::DeleteUser
            | Method::GetMetadataChanges
            | Method::GetConnectionInfo
            | Method::GetClusterMetadata
            | Method::GetClusterIdentity
            | Method::GetClusterMembersPage
            | Method::GetClusterOperation
            | Method::AdmitClusterNode
            | Method::CancelClusterOperation
            | Method::MoveClusterPartition
            | Method::EvacuateClusterNode
            | Method::RedistributeClusterNodes
            | Method::ReplaceClusterNode
            | Method::MaintainClusterNode
            | Method::PromoteMetadataVoters
            | Method::RemoveMetadataVoter
            | Method::ActivateRelease
            | Method::Next => return,
        };
        match reply {
            Reply::Result(value) => {
                let id = value
                    .get("id")
                    .and_then(Value::as_u64)
                    .and_then(|id| u32::try_from(id).ok());
                if let Some(id) = id {
                    state.created.push(Created {
                        admin: state.admin,
                        kind,
                        id,
                        name: value
                            .get(kind.name_field())
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        creation_micros: value
                            .get("created_at")
                            .and_then(Value::as_str)
                            .and_then(|text| WireU64::from_str(text).ok())
                            .map(|WireU64(micros)| micros),
                    });
                }
            }
            Reply::Error(error) if !UNCERTAIN_CODES.contains(&error.code) => {}
            Reply::Error(_) | Reply::Failure(_) | Reply::Unsupported(_) => {
                let name = args
                    .get(kind.name_field())
                    .and_then(Value::as_str)
                    .unwrap_or("?");
                state.leftovers.push(format!("{} {name}", kind.noun()));
            }
        }
    }

    /// Forgets a stream or a user that the test deleted, so the cleanup does
    /// not delete what the server later gives the same id.
    fn note_deletion(state: &mut TestState, method: Method, args: &Value, reply: &Reply) {
        let kind = match method {
            Method::DeleteStream => CreatedKind::Stream,
            Method::DeleteUser => CreatedKind::User,
            Method::Connect
            | Method::Disconnect
            | Method::Ping
            | Method::LoginUser
            | Method::LogoutUser
            | Method::GetStream
            | Method::GetStreams
            | Method::CreateStream
            | Method::UpdateStream
            | Method::GetTopic
            | Method::GetTopics
            | Method::CreateTopic
            | Method::UpdateTopic
            | Method::DeleteTopic
            | Method::SendMessages
            | Method::PollMessages
            | Method::CreateConsumerGroup
            | Method::GetConsumerGroup
            | Method::DeleteConsumerGroup
            | Method::StoreConsumerOffset
            | Method::GetConsumerOffset
            | Method::DeleteConsumerOffset
            | Method::StoreConsumerPosition
            | Method::DeleteConsumerPosition
            | Method::GetStreamsPage
            | Method::GetTopicsPage
            | Method::GetConsumerGroupsPage
            | Method::GetUsersPage
            | Method::GetPartitionsPage
            | Method::CreatePartitions
            | Method::DeletePartitions
            | Method::DeleteSegments
            | Method::GetConsumerGroups
            | Method::JoinConsumerGroup
            | Method::LeaveConsumerGroup
            | Method::BuildReader
            | Method::BuildConsumer
            | Method::ResolveOperation
            | Method::AbandonOperation
            | Method::SendBinaryRequest
            | Method::SendBinaryRequestToReplica
            | Method::DescribeOptions
            | Method::GetMe
            | Method::GetClient
            | Method::GetClients
            | Method::GetStats
            | Method::Snapshot
            | Method::RetireGeoOrigin
            | Method::CreateUser
            | Method::GetUser
            | Method::GetUsers
            | Method::UpdatePermissions
            | Method::ChangePassword
            | Method::GetPersonalAccessTokens
            | Method::CreatePersonalAccessToken
            | Method::DeletePersonalAccessToken
            | Method::LoginWithPersonalAccessToken
            | Method::UpdateUser
            | Method::GetMetadataChanges
            | Method::GetConnectionInfo
            | Method::GetClusterMetadata
            | Method::GetClusterIdentity
            | Method::GetClusterMembersPage
            | Method::GetClusterOperation
            | Method::AdmitClusterNode
            | Method::CancelClusterOperation
            | Method::MoveClusterPartition
            | Method::EvacuateClusterNode
            | Method::RedistributeClusterNodes
            | Method::ReplaceClusterNode
            | Method::MaintainClusterNode
            | Method::PromoteMetadataVoters
            | Method::RemoveMetadataVoter
            | Method::ActivateRelease
            | Method::Next => return,
        };
        if !matches!(reply, Reply::Result(_)) {
            return;
        }
        let target = args.get(kind.id_field());
        state
            .created
            .retain(|created| created.kind != kind || !created.is_named_by(target));
    }

    /// Waits until a poll of each partition that `initial_data` created
    /// succeeds, because the teardown of a deleted partition runs after the
    /// delete commits.
    async fn await_partitions(&self, state: &TestState) -> Result<(), Step> {
        for created in &state.created {
            if created.kind != CreatedKind::Stream {
                continue;
            }
            let args = json!({ "stream_id": created.id });
            let Reply::Result(mut stream) =
                self.admin_call(created.admin, "get_stream", args).await
            else {
                continue;
            };
            wire::to_numbers(&mut stream, Method::GetStream.result_fields())
                .map_err(|error| Step::Errored(error.to_string()))?;
            let topics = stream["topics"].as_array().cloned().unwrap_or_default();
            for topic in topics {
                let partitions = topic["partitions_count"].as_u64().unwrap_or_default();
                for partition in 0..partitions {
                    self.await_partition(created, &topic["id"], partition)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn await_partition(
        &self,
        created: &Created,
        topic: &Value,
        partition: u64,
    ) -> Result<(), Step> {
        let started = Instant::now();
        loop {
            let args = json!({
                "stream_id": created.id,
                "topic_id": topic,
                "partition_id": partition,
                "strategy": "first",
                "count": 1,
            });
            let reply = self.admin_probe(created.admin, "poll_messages", args).await;
            if matches!(reply, Reply::Result(_)) {
                return Ok(());
            }
            if started.elapsed() > PARTITION_READY_TIMEOUT {
                return Err(Step::Errored(format!(
                    "partition {partition} of topic {topic} of stream {} is not readable after \
                     {PARTITION_READY_TIMEOUT:?}: {reply}",
                    created.id
                )));
            }
            tokio::time::sleep(EVENTUALLY_INTERVAL).await;
        }
    }

    async fn check_deployment(
        &self,
        file: &LoadedFile,
        test: &TestCase,
    ) -> Result<&'static str, Step> {
        let offer = self.offer();
        offer.check(&file.file.run_on)?;
        offer.check(&test.run_on)?;
        for EntitySpec { client } in &test.create_entities {
            let topology = client.node.topology();
            if !offer.topologies.contains(&topology) {
                return Err(Step::Skipped(
                    SkipCause::Topology,
                    format!("no {topology:?} deployment in this run"),
                ));
            }
        }
        if format::uses_node_listeners(test) && self.node_proxy.is_empty() {
            return Err(Step::Skipped(
                SkipCause::Topology,
                "the cluster of this run has no proxy listeners (--cluster-proxy-host)".to_owned(),
            ));
        }
        let admin = Self::admin_of(test);
        let calls = || {
            file.file
                .initial_data
                .iter()
                .chain(&test.outcome)
                .map(|call| call.name.as_str())
                .chain(
                    test.operations
                        .iter()
                        .map(|operation| operation.name.as_str()),
                )
        };
        let mutates_cluster = calls().any(cluster_mutation);
        if mutates_cluster && (!self.config.disposable || admin != CLUSTER_ADMIN) {
            return Err(Step::Skipped(
                SkipCause::Topology,
                "cluster changes require a disposable two-voter cluster".to_owned(),
            ));
        }
        // The server keeps a retired origin for good, also one that it never
        // followed.
        if !self.config.disposable && calls().any(|name| name == Method::RetireGeoOrigin.name()) {
            return Err(Step::Skipped(
                SkipCause::Topology,
                "a retire of a geo origin is permanent, so it needs a disposable server".to_owned(),
            ));
        }
        if admin == CLUSTER_ADMIN
            && let Some(cluster) = &self.config.cluster
        {
            let roster = check_leader(&self.admin, cluster)
                .await
                .map_err(|error| Step::Errored(format!("the cluster: {error}")))?;
            if mutates_cluster && !expected_voters(&roster.nodes, cluster) {
                return Err(Step::Errored("cluster changes require voters 0 and 1 at the configured leader and follower addresses".to_owned()));
            }
        }
        Ok(admin)
    }

    async fn execute(
        &mut self,
        file: &LoadedFile,
        test: &TestCase,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let admin = self.check_deployment(file, test).await?;
        if self.config.disposable {
            for entity in self.admin_entities() {
                tokio::time::timeout(
                    ADMIN_TIMEOUT,
                    self.admin.purge(entity, &self.config.root.username),
                )
                .await
                .map_err(|_| {
                    Step::Errored(format!("{entity} did not purge within {ADMIN_TIMEOUT:?}"))
                })?
                .map_err(|error| Step::Errored(format!("cannot purge {entity}: {error}")))?;
            }
        }
        state.admin = admin;
        // The checkpoints of a test come only from its own polls.
        for entity in self.admin_entities() {
            self.admin.forget_poll(entity);
        }
        // Tests refer to the root credentials of the run with `$$ref`.
        state.captures.insert(
            "root_username",
            Value::from(self.config.root.username.clone()),
        );
        state.captures.insert(
            "root_password",
            Value::from(self.config.root.password.clone()),
        );
        // And to the addresses of the nodes, to check where a client went.
        state
            .captures
            .insert("server_address", Value::from(self.server_address()));
        // And to the transport of the run, which a client info names.
        state.captures.insert(
            "transport",
            Value::from(self.config.transport.server_name()),
        );
        if self.config.cluster.is_some() {
            for (name, node) in [
                ("leader_address", Node::Leader),
                ("follower_address", Node::Follower),
            ] {
                let address = self
                    .node_address(node)
                    .map_err(|error| Step::Errored(error.to_string()))?;
                state.captures.insert(name, Value::from(address));
            }
        }
        state.stage = Stage::Phase(Phase::InitialData);
        for call in &file.file.initial_data {
            self.run_admin_call(admin, call, state)
                .await
                .map_err(|step| step.errored(&format!("initial_data {}", call.name)))?;
        }
        self.await_partitions(state).await?;
        state.stage = Stage::Phase(Phase::CreateEntities);
        for EntitySpec { client } in &test.create_entities {
            self.create_client(client, state).await?;
        }
        for (index, operation) in test.operations.iter().enumerate() {
            state.stage = Stage::Operation(index);
            state.answer = None;
            self.run_operation(operation, state).await.map_err(|step| {
                step.context(&format!(
                    "operation {index} ({}.{})",
                    operation.object, operation.name
                ))
            })?;
        }
        state.stage = Stage::Phase(Phase::ExpectFrames);
        for expectation in &test.expect_frames {
            state.answer = None;
            self.expect_frames(expectation, state)?;
        }
        // The outcome reads the state that the SDK left, after its entities
        // closed and its tasks ended.
        self.reset_agent().await;
        state.reset = true;
        state.stage = Stage::Phase(Phase::Outcome);
        for call in &test.outcome {
            state.answer = None;
            self.run_admin_call(admin, call, state)
                .await
                .map_err(|step| step.context(&format!("outcome {}", call.name)))?;
        }
        Ok(())
    }

    /// Matches the frames of the listeners of `expectation`, merged in the
    /// order in which the proxy read them. A mismatch answers with the first
    /// frame that does not match. A frame count that differs comes first.
    /// Then the answer is the first extra frame. If the frames end too early,
    /// it is null.
    fn expect_frames(
        &self,
        expectation: &FrameExpectation,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let mut frames = Vec::new();
        for name in expectation.client.names() {
            frames.extend(
                self.proxy_of(name)
                    .frames(name)
                    .map_err(|error| Step::Errored(error.to_string()))?,
            );
        }
        frames.sort_by_key(|frame| frame.order);
        let selected = frames
            .iter()
            .filter(|frame| expectation.include_pings || !frame.is_ping())
            .filter(|frame| {
                expectation.commands.is_empty() || expectation.commands.contains(&frame.command)
            })
            .filter(|frame| {
                expectation
                    .direction
                    .is_none_or(|direction| direction == frame.direction)
            })
            .map(serde_json::to_value)
            .collect::<Result<Vec<Value>, _>>()
            .map_err(|error| Step::Errored(format!("a frame: {error}")))?;
        match matcher::matches(
            &expectation.frames,
            &Value::Array(selected.clone()),
            &mut state.captures,
        ) {
            Ok(()) => Ok(()),
            Err(MatchError::Mismatch(mismatch)) => {
                let index = expectation
                    .frames
                    .as_array()
                    .and_then(|expected| {
                        matcher::first_mismatch(expected, &selected, &state.captures)
                    })
                    .unwrap_or_default();
                state.answer = Some(json!({
                    "client": expectation.client.to_string(),
                    "index": index,
                    "frame": selected.get(index).cloned().unwrap_or(Value::Null),
                }));
                Err(Step::Failed(format!(
                    "expect_frames of {}: {mismatch}",
                    expectation.client
                )))
            }
            Err(invalid) => Err(Step::Errored(format!(
                "expect_frames of {}: {invalid}",
                expectation.client
            ))),
        }
    }

    /// The deployments, the transport and the capabilities that this run
    /// offers a test.
    fn offer(&self) -> Offer<'_> {
        let mut topologies = vec![Topology::Single];
        if self.config.no_quorum.is_some() {
            topologies.push(Topology::NoQuorum);
        }
        if self.config.cluster.is_some() {
            topologies.push(Topology::Cluster);
        }
        Offer {
            topologies,
            transport: self.config.transport,
            capabilities: &self.hello.capabilities,
            disposable: self.config.disposable,
        }
    }

    fn server_address(&self) -> String {
        self.sdk_addresses
            .get(&self.config.server)
            .unwrap_or(&self.config.server)
            .clone()
    }

    async fn create_client(
        &mut self,
        spec: &ClientSpec,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let upstream = match spec.node {
            Node::Default => self.server_address(),
            Node::NoQuorum => self.config.no_quorum.clone().ok_or_else(|| {
                Step::Skipped(
                    SkipCause::Topology,
                    "no no_quorum node in this run".to_owned(),
                )
            })?,
            Node::Leader | Node::Follower => {
                if self.config.cluster.is_none() {
                    return Err(Step::Skipped(
                        SkipCause::Topology,
                        "no cluster in this run".to_owned(),
                    ));
                }
                self.node_address(spec.node)
                    .map_err(|error| Step::Errored(error.to_string()))?
            }
        };
        // `check` keeps `through_proxy` to the single node: a client of a
        // proxied cluster already goes through the node listeners.
        let address = if spec.through_proxy {
            self.proxy
                .listen(&spec.id, &upstream)
                .await
                .map_err(|error| Step::Errored(format!("cannot open a proxy listener: {error}")))?
        } else {
            upstream
        };
        let login = match &spec.login {
            Login::Keyword(LoginKeyword::Root) => Some(self.config.root.clone()),
            Login::Keyword(LoginKeyword::None) => None,
            Login::Credentials(credentials) => Some(credentials.clone()),
        };
        let args = serde_json::to_value(CreateClientArgs {
            transport: self.config.transport,
            address,
            login,
            rack: spec.rack.clone(),
        })
        .map_err(|error| Step::Errored(format!("the create of {}: {error}", spec.id)))?;
        let request = Request::Create {
            kind: EntityKind::Client,
            entity: spec.id.clone(),
            args,
        };
        match self.request(request, self.config.call_timeout).await? {
            Reply::Result(_) => {
                let _previous = state.entities.insert(spec.id.clone(), EntityKind::Client);
                Ok(())
            }
            Reply::Unsupported(reason) => Err(Step::Skipped(SkipCause::Unsupported, reason)),
            other @ (Reply::Error(_) | Reply::Failure(_)) => {
                Err(Step::Errored(format!("cannot create {}: {other}", spec.id)))
            }
        }
    }

    async fn run_operation(
        &self,
        operation: &Operation,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let args =
            matcher::resolve_refs(&Value::Object(operation.arguments.clone()), &state.captures)
                .map_err(|error| Step::Errored(error.to_string()))?;
        match operation.object.as_str() {
            ORCHESTRATOR => self.orchestrator_call(operation, args, state).await,
            PROXY => self.proxy_call(operation, args),
            format::ADMIN => self.admin_operation(operation, args, state).await,
            entity => self.entity_call(entity, operation, args, state).await,
        }
    }

    /// The method of `operation` and the kind of `entity`, when the entity
    /// has the method and the agent has the capability that the call needs.
    fn callable(
        &self,
        entity: &str,
        operation: &Operation,
        state: &TestState,
    ) -> Result<(Method, EntityKind), Step> {
        let kind = *state
            .entities
            .get(entity)
            .ok_or_else(|| Step::Errored(format!("no entity {entity:?}")))?;
        let method = Method::from_str(&operation.name)
            .map_err(|_| Step::Errored(format!("unknown method {}", operation.name)))?;
        if !method.targets().contains(&kind) {
            return Err(Step::Errored(format!(
                "{} is a method of {:?}, and {entity} is a {kind:?}",
                operation.name,
                method.targets()
            )));
        }
        if let Some(capability) = method.capability(kind)
            && !self
                .hello
                .capabilities
                .iter()
                .any(|known| known == capability)
        {
            return Err(Step::Skipped(
                SkipCause::Capability(vec![capability.to_owned()]),
                format!("the agent lacks {capability}"),
            ));
        }
        Ok((method, kind))
    }

    async fn entity_call(
        &self,
        entity: &str,
        operation: &Operation,
        args: Value,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let (method, kind) = self.callable(entity, operation, state)?;
        method
            .check_args(&args)
            .map_err(|error| Step::Errored(format!("arguments: {error}")))?;
        let mut args = args;
        wire::to_text(&mut args, &wire::ARGUMENT_FIELDS);
        if let Some(task) = &operation.background {
            let started = Instant::now();
            let request = Request::Start {
                task: task.clone(),
                entity: entity.to_owned(),
                method: operation.name.clone(),
                args,
            };
            return match self.request(request, self.config.call_timeout).await? {
                Reply::Result(Value::Null) => {
                    let _previous = state.tasks.insert(
                        task.clone(),
                        Task {
                            method,
                            kind,
                            started,
                        },
                    );
                    Ok(())
                }
                Reply::Unsupported(reason) => Err(Step::Skipped(SkipCause::Unsupported, reason)),
                other @ (Reply::Result(_) | Reply::Error(_) | Reply::Failure(_)) => {
                    Err(Step::Errored(format!("start: {other}")))
                }
            };
        }
        let save_as = save_target(method, operation)?;
        if operation.eventually.is_some() {
            return self
                .eventually(entity, operation, (method, kind), &args, state)
                .await;
        }
        let args_sent = args.clone();
        let request = Request::Call {
            entity: entity.to_owned(),
            method: operation.name.clone(),
            args,
            save_as: save_as.clone(),
        };
        let started = Instant::now();
        let limit = operation
            .within
            .map_or(self.config.call_timeout, |within| within + LATE_GRACE);
        let reply = match self
            .timed_request(request, limit, operation.within, state)
            .await
        {
            Ok(reply) => reply,
            Err(step) => {
                Self::note_creation(state, method, &args_sent, &Reply::Failure(String::new()));
                return Err(step);
            }
        };
        Self::note_creation(state, method, &args_sent, &reply);
        Self::note_deletion(state, method, &args_sent, &reply);
        let elapsed = started.elapsed();
        let produced = matches!(reply, Reply::Result(_));
        self.judge_recorded(state, method, kind, operation, reply, elapsed)?;
        self.bounds_recorded(state, elapsed, operation)?;
        if let (Some(created), Some(id), true) = (method.creates(), save_as, produced) {
            let _previous = state.entities.insert(id, created);
        }
        Ok(())
    }

    /// Repeats a read until its answer matches, within the time of
    /// `eventually` from the first read. Each read gets only the time that
    /// remains, so a late answer fails even when it matches.
    async fn eventually(
        &self,
        entity: &str,
        operation: &Operation,
        (method, kind): (Method, EntityKind),
        args: &Value,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let limit = operation.eventually.unwrap_or_default();
        let deadline = Instant::now() + limit;
        let mut last_mismatch = None;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let request = Request::Call {
                entity: entity.to_owned(),
                method: operation.name.clone(),
                args: args.clone(),
                save_as: None,
            };
            let reply = match self.request(request, remaining + LATE_GRACE).await {
                Ok(reply) => reply,
                Err(Step::Agent(HostError::Timeout(_))) => {
                    state.answer = Some(json!({ "timeout": millis(limit) }));
                    return Err(Step::Failed(format!(
                        "no answer within eventually {limit:?}{}",
                        last_mismatch.map_or_default(|reason| format!(
                            ", and the last one failed: {reason}"
                        ))
                    )));
                }
                Err(step) => return Err(step),
            };
            let late = Instant::now() > deadline;
            state.answer = Some(answer_of(method, &reply));
            match judge(
                method,
                kind,
                operation.expect_result.as_ref(),
                operation.expect_error.as_ref(),
                reply,
                &mut state.captures,
            ) {
                Ok(()) if late => {
                    return Err(Step::Failed(format!(
                        "the matching answer came after eventually {limit:?}"
                    )));
                }
                Err(Step::Failed(reason)) if late => {
                    return Err(Step::Failed(format!("still after {limit:?}: {reason}")));
                }
                Err(Step::Failed(reason)) => {
                    last_mismatch = Some(reason);
                    let pause =
                        EVENTUALLY_INTERVAL.min(deadline.saturating_duration_since(Instant::now()));
                    tokio::time::sleep(pause).await;
                }
                other => return other,
            }
        }
    }

    async fn orchestrator_call(
        &self,
        operation: &Operation,
        args: Value,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let call = OrchestratorCall::from_str(&operation.name).map_err(Step::Errored)?;
        match call {
            OrchestratorCall::Wait => {
                let args: WaitArgs = decode(args)?;
                tokio::time::sleep(Duration::from_millis(args.duration_ms)).await;
                Ok(())
            }
            OrchestratorCall::Await => {
                let args: TaskArgs = decode(args)?;
                let task = state
                    .tasks
                    .remove(&args.task)
                    .ok_or_else(|| Step::Errored(format!("no task {:?}", args.task)))?;
                // The bounds count the time that the agent measured for the
                // task. The wait for the answer needs only to cover it.
                let limit = operation.within.map_or(self.config.call_timeout, |within| {
                    (task.started + within).saturating_duration_since(Instant::now()) + LATE_GRACE
                });
                let answer = match self
                    .request_answer(Request::Await { task: args.task }, limit)
                    .await
                {
                    Err(Step::Agent(HostError::Timeout(_))) if operation.within.is_some() => {
                        let within = operation.within.unwrap_or_default();
                        state.answer = Some(json!({ "timeout": millis(within) }));
                        return Err(Step::Failed(format!("no answer within {within:?}")));
                    }
                    other => other?,
                };
                let elapsed = match (&answer.reply, answer.elapsed_ms) {
                    (_, Some(elapsed_ms)) => Duration::from_millis(elapsed_ms),
                    (Reply::Unsupported(_) | Reply::Failure(_), None) => task.started.elapsed(),
                    (Reply::Result(_) | Reply::Error(_), None) => {
                        return Err(Step::Errored(
                            "the answer to await has no elapsed_ms".to_owned(),
                        ));
                    }
                };
                self.judge_recorded(
                    state,
                    task.method,
                    task.kind,
                    operation,
                    answer.reply,
                    elapsed,
                )?;
                self.bounds_recorded(state, elapsed, operation)
            }
            OrchestratorCall::Cancel => {
                let args: TaskArgs = decode(args)?;
                let _cancelled = state
                    .tasks
                    .remove(&args.task)
                    .ok_or_else(|| Step::Errored(format!("no task {:?}", args.task)))?;
                let reply = self
                    .request(
                        Request::Cancel { task: args.task },
                        self.config.call_timeout,
                    )
                    .await?;
                expect_null(&reply, "cancel")
            }
            OrchestratorCall::Close => {
                let args: EntityArgs = decode(args)?;
                let _closed = state
                    .entities
                    .remove(&args.entity)
                    .ok_or_else(|| Step::Errored(format!("no entity {:?}", args.entity)))?;
                let reply = self
                    .request(
                        Request::Close {
                            entity: args.entity,
                        },
                        self.config.call_timeout,
                    )
                    .await?;
                expect_null(&reply, "close")
            }
        }
    }

    fn proxy_call(&self, operation: &Operation, args: Value) -> Result<(), Step> {
        let call = ProxyCall::from_str(&operation.name).map_err(Step::Errored)?;
        let applied = match call {
            ProxyCall::FailFrames => {
                let args: FailFramesArgs = decode(args)?;
                self.proxy_of(&args.client).fail_frames(args)
            }
            ProxyCall::RefuseConnections => {
                let args: RefuseConnectionsArgs = decode(args)?;
                self.proxy_of(&args.client).refuse_connections(&args)
            }
            ProxyCall::ClearRules => {
                let args: ClientArgs = decode(args)?;
                self.proxy_of(&args.client).clear_rules(&args.client)
            }
        };
        applied.map_err(|error| Step::Errored(error.to_string()))
    }

    /// The node listeners for `@leader` and `@follower`, the per-client
    /// listeners for an entity.
    fn proxy_of(&self, client: &str) -> &ProxyHub {
        if client.starts_with('@') {
            &self.node_proxy
        } else {
            &self.proxy
        }
    }

    /// The address that a client of a cluster node dials: the advertised proxy
    /// address when the cluster runs behind the proxy.
    fn node_address(&self, node: Node) -> Result<String, ClusterError> {
        let cluster = self.config.cluster.as_ref().ok_or(ClusterError::Absent)?;
        let address = if node == Node::Leader {
            &cluster.leader
        } else {
            &cluster.follower
        };
        if let Some(endpoint) = self.sdk_addresses.get(address) {
            return Ok(endpoint.clone());
        }
        cluster.proxy_host.as_ref().map_or_else(
            || Ok(address.clone()),
            |proxy_host| advertised(proxy_host, address),
        )
    }

    /// A setup call with the orchestrator's own client, so that a step that a
    /// test does not check never fails on a divergence of the SDK under test.
    async fn admin_operation(
        &self,
        operation: &Operation,
        args: Value,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let method = Method::from_str(&operation.name)
            .map_err(|_| Step::Errored(format!("unknown method {}", operation.name)))?;
        method
            .check_args(&args)
            .map_err(|error| Step::Errored(format!("arguments: {error}")))?;
        let reply = self
            .admin_call(state.admin, &operation.name, args.clone())
            .await;
        Self::note_creation(state, method, &args, &reply);
        Self::note_deletion(state, method, &args, &reply);
        state.answer = Some(answer_of(method, &reply));
        judge(
            method,
            EntityKind::Client,
            operation.expect_result.as_ref(),
            operation.expect_error.as_ref(),
            reply,
            &mut state.captures,
        )
    }

    /// The admin client of the deployment that a test uses: the cluster for a
    /// test with a client of a cluster node, the single node otherwise.
    fn admin_of(test: &TestCase) -> &'static str {
        let clustered = test
            .create_entities
            .iter()
            .any(|entity| entity.client.node.topology() == Topology::Cluster);
        if clustered { CLUSTER_ADMIN } else { ADMIN }
    }

    fn admin_entities(&self) -> Vec<&'static str> {
        if self.config.cluster.is_some() {
            vec![ADMIN, CLUSTER_ADMIN]
        } else {
            vec![ADMIN]
        }
    }

    /// A call of the admin client, which fails instead of waiting without
    /// end for a server that hangs.
    async fn admin_call(&self, admin: &str, method: &str, args: Value) -> Reply {
        Self::in_time(method, self.admin.call(admin, method, args, None)).await
    }

    /// A call of the admin client as `admin_call` makes it, but one that
    /// keeps no poll, so that a readiness poll changes no checkpoint of the
    /// test.
    async fn admin_probe(&self, admin: &str, method: &str, args: Value) -> Reply {
        Self::in_time(method, self.admin.probe(admin, method, args)).await
    }

    async fn in_time(method: &str, call: impl Future<Output = Reply>) -> Reply {
        tokio::time::timeout(ADMIN_TIMEOUT, call)
            .await
            .unwrap_or_else(|_| {
                Reply::Failure(format!(
                    "the admin call {method} did not answer within {ADMIN_TIMEOUT:?}"
                ))
            })
    }

    async fn run_admin_call(
        &self,
        admin: &str,
        call: &AdminCall,
        state: &mut TestState,
    ) -> Result<(), Step> {
        let method = Method::from_str(&call.name)
            .map_err(|_| Step::Errored(format!("unknown method {}", call.name)))?;
        let args = matcher::resolve_refs(&Value::Object(call.arguments.clone()), &state.captures)
            .map_err(|error| Step::Errored(error.to_string()))?;
        method
            .check_args(&args)
            .map_err(|error| Step::Errored(format!("arguments: {error}")))?;
        let reply = self.admin_call(admin, &call.name, args.clone()).await;
        Self::note_creation(state, method, &args, &reply);
        Self::note_deletion(state, method, &args, &reply);
        state.answer = Some(answer_of(method, &reply));
        judge(
            method,
            EntityKind::Client,
            call.expect_result.as_ref(),
            None,
            reply,
            &mut state.captures,
        )
    }

    /// Judges an answer, and in record mode prints it and keeps going.
    fn judge_recorded(
        &self,
        state: &mut TestState,
        method: Method,
        kind: EntityKind,
        operation: &Operation,
        reply: Reply,
        elapsed: Duration,
    ) -> Result<(), Step> {
        state.answer = Some(answer_of(method, &reply));
        if self.config.record {
            let answer = serde_json::to_value(Answer::from(reply.clone()).into_line(0))
                .map_err(|error| Step::Errored(format!("the answer: {error}")))?;
            let line = json!({
                "test": state.test,
                "operation": state.stage,
                "call": format!("{}.{}", operation.object, operation.name),
                "elapsed_ms": millis(elapsed),
                "answer": answer,
            });
            println!("{line}");
        }
        let judged = judge(
            method,
            kind,
            operation.expect_result.as_ref(),
            operation.expect_error.as_ref(),
            reply,
            &mut state.captures,
        );
        self.recorded(state, judged)
    }

    fn bounds_recorded(
        &self,
        state: &TestState,
        elapsed: Duration,
        operation: &Operation,
    ) -> Result<(), Step> {
        self.recorded(
            state,
            check_bounds(elapsed, operation.within, operation.not_before),
        )
    }

    fn recorded(&self, state: &TestState, outcome: Result<(), Step>) -> Result<(), Step> {
        match outcome {
            Err(Step::Failed(reason)) if self.config.record => {
                tracing::warn!("{} {}: {reason}", state.test, state.stage);
                Ok(())
            }
            other => other,
        }
    }

    /// A request whose timeout is a failure of a time bound, not of the agent.
    async fn timed_request(
        &self,
        request: Request,
        limit: Duration,
        within: Option<Duration>,
        state: &mut TestState,
    ) -> Result<Reply, Step> {
        match (self.request(request, limit).await, within) {
            (Err(Step::Agent(HostError::Timeout(_))), Some(within)) => {
                state.answer = Some(json!({ "timeout": millis(within) }));
                Err(Step::Failed(format!("no answer within {within:?}")))
            }
            (other, _) => other,
        }
    }

    async fn request(&self, request: Request, limit: Duration) -> Result<Reply, Step> {
        self.request_answer(request, limit)
            .await
            .map(|answer| answer.reply)
    }

    async fn request_answer(&self, request: Request, limit: Duration) -> Result<Answer, Step> {
        let host = self
            .host
            .as_ref()
            .ok_or_else(|| Step::Errored("the agent is not running".to_owned()))?;
        host.request(request, limit).await.map_err(Step::Agent)
    }

    /// Resets the agent, and restarts it if the reset fails.
    async fn reset_agent(&mut self) {
        let Some(host) = self.host.as_ref() else {
            return;
        };
        match host.request(Request::Reset, RESET_TIMEOUT).await {
            Ok(Answer {
                reply: Reply::Result(_),
                ..
            }) => {}
            outcome => {
                tracing::warn!("The agent did not reset ({outcome:?}), so it restarts");
                if let Some(stopped_host) = self.host.take() {
                    stopped_host.stop().await;
                }
            }
        }
    }
}

/// The entity id under which the entity that `method` creates is kept. A
/// call that creates an entity must name one, and no other call may.
fn save_target(method: Method, operation: &Operation) -> Result<Option<String>, Step> {
    match (method.creates(), &operation.save_result_as) {
        (Some(_), Some(id)) => Ok(Some(id.clone())),
        (Some(_), None) => Err(Step::Errored(format!(
            "{} creates an entity and needs save_result_as",
            operation.name
        ))),
        (None, Some(_)) => Err(Step::Errored(format!(
            "{} creates no entity to save",
            operation.name
        ))),
        (None, None) => Ok(None),
    }
}

/// Waits until the node given as `--leader` leads the cluster. A test of a
/// cluster names its nodes by role, so a run with another leader would fail
/// a correct SDK.
async fn await_leader(admin: &RustAgent, cluster: &ClusterAddresses) -> Result<(), ClusterError> {
    let started = Instant::now();
    loop {
        match check_leader(admin, cluster).await {
            Ok(_) => return Ok(()),
            Err(ClusterError::NoLeader(_, reason)) if started.elapsed() < LEADER_TIMEOUT => {
                tracing::debug!("The cluster has no leader yet: {reason}");
                tokio::time::sleep(EVENTUALLY_INTERVAL).await;
            }
            Err(ClusterError::NoLeader(_, reason)) => {
                return Err(ClusterError::NoLeader(LEADER_TIMEOUT, reason));
            }
            Err(other) => return Err(other),
        }
    }
}

fn cluster_mutation(name: &str) -> bool {
    Method::from_str(name).is_ok_and(|method| {
        method.capability(EntityKind::Client) == Some("cluster_scaling") && !method.is_read()
    })
}

/// The create arguments of an admin client: a signed-in TCP client of the
/// server, without a rack.
fn admin_client_args(address: &str, root: &Credentials) -> Result<Value, RunError> {
    serde_json::to_value(CreateClientArgs {
        transport: Transport::Tcp,
        address: address.to_owned(),
        login: Some(root.clone()),
        rack: None,
    })
    .map_err(|error| RunError::Admin(error.to_string()))
}

fn expected_voters(nodes: &[ClusterNodeResult], cluster: &ClusterAddresses) -> bool {
    nodes.len() == 2
        && [
            (0, "leader", &cluster.leader),
            (1, "follower", &cluster.follower),
        ]
        .iter()
        .all(|(id, role, address)| {
            nodes.iter().any(|node| {
                node.replica_id == *id
                    && node.role == *role
                    && same_address(&format!("{}:{}", node.ip, node.endpoints.tcp), address)
            })
        })
}

fn transport_address(
    nodes: &[ClusterNodeResult],
    tcp: &str,
    transport: Transport,
) -> Result<String, RunError> {
    let node = match nodes {
        [single] => single,
        _ => nodes
            .iter()
            .find(|node| same_address(&format!("{}:{}", node.ip, node.endpoints.tcp), tcp))
            .ok_or_else(|| RunError::Admin(format!("no advertised node for {tcp}")))?,
    };
    let port = match transport {
        Transport::Tcp => node.endpoints.tcp,
        Transport::Quic => node.endpoints.quic,
        Transport::Http => node.endpoints.http,
        Transport::Websocket => node.endpoints.websocket,
    };
    if port == 0 {
        return Err(RunError::Admin(format!(
            "{tcp} has no {transport:?} listener"
        )));
    }
    let (host, _) = tcp
        .rsplit_once(':')
        .ok_or_else(|| ClusterError::NoPort(tcp.to_owned()))?;
    Ok(format!("{host}:{port}"))
}

async fn read_roster(
    admin: &RustAgent,
    entity: &str,
) -> Result<ClusterMetadataResult, ClusterError> {
    let no_leader = |reason: String| ClusterError::NoLeader(Duration::ZERO, reason);
    let call = admin.call(entity, "get_cluster_metadata", json!({}), None);
    let reply = tokio::time::timeout(ADMIN_TIMEOUT, call)
        .await
        .map_err(|_| no_leader(format!("no roster within {ADMIN_TIMEOUT:?}")))?;
    let Reply::Result(roster) = reply else {
        return Err(no_leader(reply.to_string()));
    };
    serde_json::from_value(roster).map_err(|error| no_leader(error.to_string()))
}

/// Checks that the node given as `--leader` leads the cluster now.
async fn check_leader(
    admin: &RustAgent,
    cluster: &ClusterAddresses,
) -> Result<ClusterMetadataResult, ClusterError> {
    let roster = read_roster(admin, CLUSTER_ADMIN).await?;
    let leader = roster
        .nodes
        .iter()
        .find(|node| node.role == "leader")
        .map(|node| format!("{}:{}", node.ip, node.endpoints.tcp))
        .ok_or_else(|| {
            ClusterError::NoLeader(Duration::ZERO, format!("no node of {} leads", roster.name))
        })?;
    if same_address(&leader, &cluster.leader) {
        Ok(roster)
    } else {
        Err(ClusterError::OtherLeader {
            leader,
            expected: cluster.leader.clone(),
        })
    }
}

fn same_address(left: &str, right: &str) -> bool {
    match (left.parse::<SocketAddr>(), right.parse::<SocketAddr>()) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

/// What a run offers a test: its deployments, its transport, the
/// capabilities of its agent, and whether its servers belong to it.
struct Offer<'a> {
    topologies: Vec<Topology>,
    transport: Transport,
    capabilities: &'a [String],
    disposable: bool,
}

impl Offer<'_> {
    /// Passes when one requirement set holds. Otherwise the skip names its
    /// cause: the capabilities of a set that the run could serve otherwise,
    /// which the skip list must name, or else the topology or transport of
    /// the run, which it need not.
    fn check(&self, sets: &[Requirements]) -> Result<(), Step> {
        if sets.is_empty() {
            return Ok(());
        }
        let mut reasons = Vec::new();
        let mut lacking: Option<Vec<String>> = None;
        let mut deployment = SkipCause::Topology;
        for set in sets {
            let mut unmet = Vec::new();
            let topology = set
                .topology
                .filter(|topology| !self.topologies.contains(topology));
            if let Some(topology) = topology {
                unmet.push(format!("no {topology:?} deployment"));
            }
            let owned = self.disposable || !set.disposable;
            if !owned {
                unmet.push("no disposable server".to_owned());
            }
            let mut deployable = topology.is_none() && owned;
            if !set.transports.is_empty() && !set.transports.contains(&self.transport) {
                unmet.push(format!(
                    "needs {:?}, the run uses {:?}",
                    set.transports, self.transport
                ));
                if deployable {
                    deployment = SkipCause::Transport;
                }
                deployable = false;
            }
            let missing: Vec<String> = set
                .capabilities
                .iter()
                .filter(|capability| !self.capabilities.contains(capability))
                .cloned()
                .collect();
            if !missing.is_empty() {
                unmet.push(format!("the agent lacks {}", missing.join(", ")));
                if deployable {
                    lacking.get_or_insert_with(Vec::new).extend(missing);
                }
            }
            if unmet.is_empty() {
                return Ok(());
            }
            reasons.push(unmet.join(" and "));
        }
        let cause = lacking.map_or(deployment, SkipCause::Capability);
        Err(Step::Skipped(cause, reasons.join("; ")))
    }
}

#[derive(Default)]
struct TestState {
    test: String,
    /// The admin client of the deployment that the test uses.
    admin: &'static str,
    stage: Stage,
    /// The last answer at the current stage.
    answer: Option<Value>,
    /// The agent reset before the outcome.
    reset: bool,
    /// The streams and users that the test created and did not delete.
    created: Vec<Created>,
    leftovers: Vec<String>,
    captures: Captures,
    entities: HashMap<String, EntityKind>,
    tasks: HashMap<String, Task>,
}

struct Task {
    method: Method,
    kind: EntityKind,
    started: Instant,
}

/// How a test ended, for its report.
struct Ended {
    verdict: Verdict,
    operation: Option<Stage>,
    answer: Option<Value>,
    cause: Option<SkipCause>,
    leftovers: Vec<String>,
}

impl From<Verdict> for Ended {
    fn from(verdict: Verdict) -> Self {
        Self {
            verdict,
            operation: None,
            answer: None,
            cause: None,
            leftovers: Vec::new(),
        }
    }
}

/// A stream or a user that a test created, with the admin client of its
/// deployment, and the name and creation time that prove it is the same one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Created {
    admin: &'static str,
    kind: CreatedKind,
    id: u32,
    name: Option<String>,
    creation_micros: Option<u64>,
}

impl Created {
    /// Whether `current`, the answer of a read of the id, is still the
    /// resource that the test created.
    fn is(&self, current: &Value) -> bool {
        let name = current.get(self.kind.name_field()).and_then(Value::as_str);
        let created_at = current.get("created_at").and_then(Value::as_u64);
        self.name.is_some()
            && self.creation_micros.is_some()
            && name == self.name.as_deref()
            && created_at == self.creation_micros
    }

    /// Whether an identifier argument, a number or a name, names it.
    fn is_named_by(&self, identifier: Option<&Value>) -> bool {
        match identifier {
            Some(Value::Number(id)) => id.as_u64() == Some(u64::from(self.id)),
            Some(Value::String(name)) => self.name.as_deref() == Some(name.as_str()),
            _ => false,
        }
    }
}

impl fmt::Display for Created {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} {} ({})",
            self.kind.noun(),
            self.id,
            self.name.as_deref().unwrap_or("?")
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreatedKind {
    Stream,
    User,
}

impl CreatedKind {
    const fn noun(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::User => "user",
        }
    }

    const fn id_field(self) -> &'static str {
        match self {
            Self::Stream => "stream_id",
            Self::User => "user_id",
        }
    }

    const fn name_field(self) -> &'static str {
        match self {
            Self::Stream => "name",
            Self::User => "username",
        }
    }

    const fn get(self) -> &'static str {
        match self {
            Self::Stream => "get_stream",
            Self::User => "get_user",
        }
    }

    const fn delete(self) -> &'static str {
        match self {
            Self::Stream => "delete_stream",
            Self::User => "delete_user",
        }
    }
}

/// Why a test stopped before its end.
#[derive(Debug)]
enum Step {
    Failed(String),
    Skipped(SkipCause, String),
    Errored(String),
    Agent(HostError),
}

impl Step {
    fn context(self, place: &str) -> Self {
        match self {
            Self::Failed(reason) => Self::Failed(format!("{place}: {reason}")),
            Self::Errored(reason) => Self::Errored(format!("{place}: {reason}")),
            Self::Agent(error) => Self::Errored(format!("{place}: agent: {error}")),
            Self::Skipped(cause, reason) => Self::Skipped(cause, reason),
        }
    }

    /// A failure of a setup step is an error of the test, not a failure.
    fn errored(self, place: &str) -> Self {
        match self {
            Self::Failed(reason) | Self::Errored(reason) => {
                Self::Errored(format!("{place}: {reason}"))
            }
            other @ (Self::Skipped(..) | Self::Agent(_)) => other.context(place),
        }
    }
}

/// Compares an answer with the expectation of its call.
fn judge(
    method: Method,
    kind: EntityKind,
    expect_result: Option<&Value>,
    expect_error: Option<&ErrorExpectation>,
    reply: Reply,
    captures: &mut Captures,
) -> Result<(), Step> {
    match reply {
        Reply::Unsupported(reason) => Err(Step::Skipped(
            SkipCause::Unsupported,
            format!("unsupported: {reason}"),
        )),
        Reply::Failure(reason) => Err(Step::Errored(format!("agent failure: {reason}"))),
        Reply::Result(mut value) => {
            wire::to_numbers(&mut value, method.result_fields()).map_err(|error| {
                Step::Failed(format!(
                    "the result is not the canonical form of {}: {error}: {}",
                    method.name(),
                    compact(&value)
                ))
            })?;
            method.check_result(kind, &value).map_err(|error| {
                Step::Failed(format!(
                    "the result is not the canonical form of {}: {error}: {}",
                    method.name(),
                    compact(&value)
                ))
            })?;
            if let Some(expected) = expect_error {
                return Err(Step::Failed(format!(
                    "expected the error {expected}, got the result {}",
                    compact(&value)
                )));
            }
            if let Some(expected) = expect_result {
                matched(matcher::matches(expected, &value, captures), "result")?;
            }
            Ok(())
        }
        Reply::Error(error) => {
            // Agent rule 2: a retained operation names its id, and a blocked
            // partition also names the partition.
            if RETAINED_CODES.contains(&error.code) && error.operation_id.is_none() {
                return Err(Step::Failed(format!(
                    "the error {error} has no operation_id, which every error from 14006 to \
                     14010 needs"
                )));
            }
            if error.code == PARTITION_LANE_BLOCKED && error.partition_id.is_none() {
                return Err(Step::Failed(format!(
                    "the error {error} has no partition_id, which error 14009 needs"
                )));
            }
            let Some(expected) = expect_error else {
                return Err(Step::Failed(format!("unexpected error {error}")));
            };
            if expected.code() != Some(error.code) {
                return Err(Step::Failed(format!(
                    "expected the error {expected}, got {error}"
                )));
            }
            for (field, expectation, actual) in [
                ("operation_id", &expected.operation_id, error.operation_id),
                (
                    "partition_id",
                    &expected.partition_id,
                    error.partition_id.map(u64::from),
                ),
            ] {
                if let Some(expectation) = expectation {
                    let actual = actual.map_or(Value::Null, Value::from);
                    matched(
                        matcher::matches(expectation, &actual, captures),
                        &format!("error {field}"),
                    )?;
                }
            }
            Ok(())
        }
    }
}

/// A mismatch is a failure of the SDK. Any other match error is a mistake of
/// the test file.
fn matched(result: Result<(), MatchError>, place: &str) -> Result<(), Step> {
    match result {
        Ok(()) => Ok(()),
        Err(MatchError::Mismatch(mismatch)) => Err(Step::Failed(format!("{place}: {mismatch}"))),
        Err(invalid) => Err(Step::Errored(format!("{place}: {invalid}"))),
    }
}

/// The answer of a call as a skip list names it, with u64 values as numbers
/// and without the free text of an error.
fn answer_of(method: Method, reply: &Reply) -> Value {
    match reply {
        Reply::Result(value) => {
            let mut value = value.clone();
            // A result that breaks the form keeps its text, and the judge
            // reports the break.
            drop(wire::to_numbers(&mut value, method.result_fields()));
            json!({ "result": value })
        }
        Reply::Error(error) => {
            let mut fields = json!({ "code": error.code });
            if let Some(operation_id) = error.operation_id {
                fields["operation_id"] = Value::from(operation_id);
            }
            if let Some(partition_id) = error.partition_id {
                fields["partition_id"] = Value::from(partition_id);
            }
            json!({ "error": fields })
        }
        Reply::Unsupported(reason) => json!({ "unsupported": reason }),
        Reply::Failure(reason) => json!({ "failure": reason }),
    }
}

fn check_bounds(
    elapsed: Duration,
    within: Option<Duration>,
    not_before: Option<Duration>,
) -> Result<(), Step> {
    if let Some(within) = within
        && elapsed > within
    {
        return Err(Step::Failed(format!(
            "answered after {elapsed:?}, later than {within:?}"
        )));
    }
    if let Some(not_before) = not_before
        && elapsed < not_before
    {
        return Err(Step::Failed(format!(
            "answered after {elapsed:?}, earlier than {not_before:?}"
        )));
    }
    Ok(())
}

/// The proxy host with the port of a node address.
fn advertised(proxy_host: &str, address: &str) -> Result<String, ClusterError> {
    let (_, port) = address
        .rsplit_once(':')
        .ok_or_else(|| ClusterError::NoPort(address.to_owned()))?;
    Ok(format!("{proxy_host}:{port}"))
}

fn expect_null(reply: &Reply, what: &str) -> Result<(), Step> {
    match reply {
        Reply::Result(Value::Null) => Ok(()),
        other
        @ (Reply::Result(_) | Reply::Error(_) | Reply::Unsupported(_) | Reply::Failure(_)) => {
            Err(Step::Errored(format!("{what}: {other}")))
        }
    }
}

fn decode<T: DeserializeOwned>(args: Value) -> Result<T, Step> {
    serde_json::from_value(args).map_err(|error| Step::Errored(format!("arguments: {error}")))
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn log_verdict(id: &str, verdict: &Verdict) {
    match verdict {
        Verdict::Passed => tracing::info!("PASS {id}"),
        Verdict::Failed(reason) => tracing::error!("FAIL {id}: {reason}"),
        Verdict::Skipped(reason) => tracing::info!("SKIP {id}: {reason}"),
        Verdict::Errored(reason) => tracing::error!("ERROR {id}: {reason}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::AgentError;

    #[test]
    fn given_a_cluster_change_when_selecting_a_fixture_should_require_exactly_the_expected_voters()
    {
        assert!(cluster_mutation("remove_metadata_voter"));
        assert!(cluster_mutation("activate_release"));
        assert!(!cluster_mutation("get_cluster_members_page"));
        let cluster = ClusterAddresses {
            leader: "127.0.0.1:8090".into(),
            follower: "127.0.0.1:8091".into(),
            proxy_host: None,
        };
        let node = |replica_id, role: &str| ClusterNodeResult {
            replica_id,
            ip: "127.0.0.1".into(),
            name: format!("node{replica_id}"),
            role: role.into(),
            status: "healthy".into(),
            endpoints: crate::canonical::EndpointsResult {
                tcp: 8090 + u16::from(replica_id),
                http: 3000 + u16::from(replica_id),
                quic: 8080 + u16::from(replica_id),
                websocket: 8070 + u16::from(replica_id),
            },
        };
        let mut nodes = vec![node(1, "follower"), node(0, "leader")];
        assert!(expected_voters(&nodes, &cluster));
        for (transport, port) in [
            (Transport::Http, 3001),
            (Transport::Quic, 8081),
            (Transport::Websocket, 8071),
        ] {
            assert_eq!(
                transport_address(&nodes, &cluster.follower, transport).unwrap(),
                format!("127.0.0.1:{port}")
            );
        }
        nodes.push(node(9, "follower"));
        assert!(!expected_voters(&nodes, &cluster));
        assert!(!expected_voters(&nodes[1..], &cluster));
    }

    fn offer(capabilities: &[String]) -> Offer<'_> {
        Offer {
            topologies: vec![Topology::Single, Topology::NoQuorum],
            transport: Transport::Tcp,
            capabilities,
            disposable: false,
        }
    }

    fn set(
        topology: Option<Topology>,
        transports: &[Transport],
        capabilities: &[&str],
    ) -> Requirements {
        Requirements {
            topology,
            transports: transports.to_vec(),
            capabilities: capabilities.iter().map(|name| (*name).to_owned()).collect(),
            disposable: false,
        }
    }

    fn cause(result: Result<(), Step>) -> SkipCause {
        match result {
            Err(Step::Skipped(cause, _)) => cause,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn given_requirement_sets_when_checking_should_name_the_cause_that_the_skip_list_sees() {
        let capabilities = vec!["reader".to_owned()];
        let offer = offer(&capabilities);
        assert!(offer.check(&[]).is_ok());
        assert!(offer.check(&[set(None, &[], &["reader"])]).is_ok());
        assert_eq!(
            cause(offer.check(&[set(None, &[], &["consumer"])])),
            SkipCause::Capability(vec!["consumer".to_owned()])
        );
        assert_eq!(
            cause(offer.check(&[set(Some(Topology::Cluster), &[], &[])])),
            SkipCause::Topology
        );
        assert_eq!(
            cause(offer.check(&[set(None, &[Transport::Quic], &[])])),
            SkipCause::Transport
        );
        let disposable = Requirements {
            disposable: true,
            ..set(None, &[], &[])
        };
        assert_eq!(
            cause(offer.check(std::slice::from_ref(&disposable))),
            SkipCause::Topology
        );
        let owned = Offer {
            topologies: vec![Topology::Single],
            transport: Transport::Tcp,
            capabilities: &capabilities,
            disposable: true,
        };
        assert!(owned.check(&[disposable]).is_ok());
        // A set that the run could not serve anyway does not make its
        // missing capability the cause, so the skip stays free.
        assert_eq!(
            cause(offer.check(&[set(Some(Topology::Cluster), &[], &["consumer"])])),
            SkipCause::Topology
        );
        // A set that the run could serve but for a capability makes the skip
        // a gap of the SDK, also next to a set of another topology.
        assert_eq!(
            cause(offer.check(&[
                set(Some(Topology::Cluster), &[], &[]),
                set(None, &[], &["consumer"]),
            ])),
            SkipCause::Capability(vec!["consumer".to_owned()])
        );
    }

    #[test]
    fn given_steps_when_adding_context_should_keep_skips_and_make_setup_failures_errors() {
        assert!(matches!(
            Step::Failed("x".to_owned()).context("operation 1"),
            Step::Failed(reason) if reason == "operation 1: x"
        ));
        assert!(matches!(
            Step::Agent(HostError::Exited).context("operation 1"),
            Step::Errored(reason) if reason == "operation 1: agent: the agent exited"
        ));
        assert!(matches!(
            Step::Skipped(SkipCause::Unsupported, "x".to_owned()).context("operation 1"),
            Step::Skipped(SkipCause::Unsupported, reason) if reason == "x"
        ));
        assert!(matches!(
            Step::Failed("x".to_owned()).errored("initial_data"),
            Step::Errored(reason) if reason == "initial_data: x"
        ));
        assert!(matches!(
            Step::Skipped(SkipCause::Topology, "x".to_owned()).errored("initial_data"),
            Step::Skipped(SkipCause::Topology, _)
        ));
    }

    fn error(code: u32, operation_id: Option<u64>, partition_id: Option<u32>) -> Reply {
        Reply::Error(AgentError {
            code,
            operation_id,
            partition_id,
            message: None,
        })
    }

    #[test]
    fn given_creates_when_noting_them_should_keep_ids_and_report_unknown_outcomes() {
        let mut state = TestState::default();
        let created = Reply::Result(json!({"id": 3, "name": "orders", "created_at": "17"}));
        let args = json!({"name": "orders"});
        Runner::note_creation(&mut state, Method::CreateStream, &args, &created);
        assert_eq!(
            state.created,
            [Created {
                admin: "",
                kind: CreatedKind::Stream,
                id: 3,
                name: Some("orders".to_owned()),
                creation_micros: Some(17),
            }]
        );
        Runner::note_creation(
            &mut state,
            Method::CreateStream,
            &args,
            &error(14006, Some(1), None),
        );
        Runner::note_creation(
            &mut state,
            Method::CreateStream,
            &args,
            &Reply::Failure(String::new()),
        );
        Runner::note_creation(
            &mut state,
            Method::CreateStream,
            &args,
            &error(1012, None, None),
        );
        Runner::note_creation(
            &mut state,
            Method::GetStream,
            &args,
            &Reply::Failure(String::new()),
        );
        assert_eq!(state.leftovers, ["stream orders", "stream orders"]);
        assert_eq!(state.created.len(), 1);
    }

    #[test]
    fn given_a_delete_by_the_test_when_noting_it_should_forget_the_resource() {
        let mut state = TestState::default();
        for (id, name) in [(1, "a"), (2, "b")] {
            Runner::note_creation(
                &mut state,
                Method::CreateStream,
                &json!({}),
                &Reply::Result(json!({"id": id, "name": name, "created_at": "5"})),
            );
        }
        let deleted = Reply::Result(Value::Null);
        Runner::note_deletion(
            &mut state,
            Method::DeleteStream,
            &json!({"stream_id": 1}),
            &deleted,
        );
        assert_eq!(state.created.len(), 1);
        Runner::note_deletion(
            &mut state,
            Method::DeleteStream,
            &json!({"stream_id": "b"}),
            &error(1009, None, None),
        );
        assert_eq!(state.created.len(), 1);
        Runner::note_deletion(
            &mut state,
            Method::DeleteStream,
            &json!({"stream_id": "b"}),
            &deleted,
        );
        assert_eq!(state.created, Vec::new());
    }

    #[test]
    fn given_a_reused_id_when_checking_ownership_should_not_claim_the_resource() {
        let created = Created {
            admin: ADMIN,
            kind: CreatedKind::Stream,
            id: 3,
            name: Some("orders".to_owned()),
            creation_micros: Some(17),
        };
        assert!(created.is(&json!({"id": 3, "name": "orders", "created_at": 17})));
        assert!(!created.is(&json!({"id": 3, "name": "orders", "created_at": 18})));
        assert!(!created.is(&json!({"id": 3, "name": "other", "created_at": 17})));
        let unknown = Created {
            creation_micros: None,
            ..created
        };
        assert!(!unknown.is(&json!({"id": 3, "name": "orders", "created_at": 17})));
    }

    fn judged(reply: Reply, expect_error: Option<&str>) -> Result<(), Step> {
        let expected: Option<ErrorExpectation> =
            expect_error.map(|text| serde_yaml_ng::from_str(text).unwrap());
        judge(
            Method::SendMessages,
            EntityKind::Client,
            None,
            expected.as_ref(),
            reply,
            &mut Captures::default(),
        )
    }

    #[test]
    fn given_a_retained_operation_error_without_its_ids_when_judging_should_fail() {
        for reply in [
            error(14006, None, None),
            error(14007, None, None),
            error(14010, None, None),
            error(14009, Some(4), None),
        ] {
            assert!(
                matches!(
                    judged(reply.clone(), Some("{code: 14006}")),
                    Err(Step::Failed(_))
                ),
                "{reply:?}"
            );
        }
        assert!(
            judged(
                error(14006, Some(4), None),
                Some("{name: operation_uncertain}")
            )
            .is_ok()
        );
    }

    #[test]
    fn given_a_partition_expectation_when_judging_should_match_the_partition() {
        let blocked = error(14009, Some(4), Some(2));
        assert!(
            judged(
                blocked.clone(),
                Some("{name: partition_lane_blocked, partition_id: 2}")
            )
            .is_ok()
        );
        assert!(matches!(
            judged(
                blocked,
                Some("{name: partition_lane_blocked, partition_id: 3}")
            ),
            Err(Step::Failed(_))
        ));
    }

    #[test]
    fn given_an_error_without_an_id_when_capturing_it_should_fail_and_a_typo_should_error() {
        assert!(matches!(
            judged(
                error(40, None, None),
                Some("{name: unauthenticated, operation_id: {$$capture: lost}}")
            ),
            Err(Step::Failed(_))
        ));
        assert!(matches!(
            judged(
                error(14006, Some(1), None),
                Some("{name: operation_uncertain, operation_id: {$$ref: lots}}")
            ),
            Err(Step::Errored(_))
        ));
    }

    #[test]
    fn given_bounds_when_checking_an_elapsed_time_should_fail_outside_them() {
        let second = Some(Duration::from_secs(1));
        assert!(check_bounds(Duration::from_millis(500), second, None).is_ok());
        assert!(check_bounds(Duration::from_millis(1500), second, None).is_err());
        assert!(check_bounds(Duration::from_millis(500), None, second).is_err());
    }

    #[test]
    fn given_stages_when_displayed_should_use_the_names_of_the_skip_list() {
        assert_eq!(Stage::Operation(2).to_string(), "operation 2");
        assert_eq!(
            Stage::Phase(Phase::ExpectFrames).to_string(),
            "expect_frames"
        );
    }
}
