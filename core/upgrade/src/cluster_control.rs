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

use crate::ids::{ClusterLifetime, DiskIncarnation, MetadataPosition, NodeSlot};
use async_trait::async_trait;
use iggy::prelude::{
    CancelClusterOperation, Client, ClusterClient, ClusterCommittedRole, ClusterMembers,
    ClusterNodeId, ClusterNodeStop, ClusterObserverRole, ClusterOperation, ClusterOperationBlocker,
    ClusterOperationKind, ClusterOperationSelector, ClusterOperationState, ClusterReachability,
    ClusterRequestId, IdentityInfo, IggyError, MaintainClusterNode, PageQuery, Stats, TcpClient,
    TcpClientConfig, TcpClientReconnectionConfig, UserClient,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// The response header that carries a node's applied metadata operation.
pub const APPLIED_OP_HEADER: &str = "iggy-applied-op";
/// The gauge of partition copies a node has not loaded yet, -1 while unknown.
pub const AWAITING_LOAD_GAUGE: &str = "partitions_awaiting_load";
/// The gauge of mounted partition copies still in storage recovery.
pub const STORAGE_RECOVERING_GAUGE: &str = "partitions_storage_recovering";
/// The gauge of partition copies waiting for trusted history.
pub const UNTRUSTED_LOG_GAUGE: &str = "partitions_untrusted_log";
const STATS_PATH: &str = "/stats";
const LOCAL_READ_PATH: &str = "/cluster/members?consistency=serializable&limit=1";
const LOGIN_PATH: &str = "/users/login";

/// The membership revision a change names as its expected revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MembershipRevision(pub u64);

/// The id of one cluster operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OperationId(pub u64);

/// The nonzero identity of one request, kept across its retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RequestKey(pub u128);

/// The membership the metadata group committed for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum MemberRole {
    /// A metadata voter.
    Voter,
    /// A learner.
    Learner,
    /// No committed membership.
    None,
}

/// What the metadata primary saw of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum NodeHealth {
    /// Fresh evidence: reachable, metadata settled, storage verified, not leaving.
    Ready,
    /// Reachable but not ready.
    Reachable,
    /// The primary cannot reach it.
    Unreachable,
    /// No fresh evidence.
    Unknown,
}

/// One member as the metadata primary reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberView {
    /// The slot.
    pub slot: NodeSlot,
    /// The committed role.
    pub role: MemberRole,
    /// The disk bound to the slot.
    pub disk: DiskIncarnation,
    /// What the primary saw.
    pub health: NodeHealth,
    /// The rack, if configured.
    pub rack: Option<String>,
}

/// The members read, with who answered it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembersView {
    /// The membership revision.
    pub revision: MembershipRevision,
    /// The node that answered.
    pub observer: NodeSlot,
    /// Whether the answer came from the metadata primary.
    pub primary: bool,
    /// The metadata view of the answer.
    pub metadata_view: u32,
    /// The operation in progress, if any.
    pub active_operation: Option<OperationId>,
    /// Every member in slot order.
    pub members: Vec<MemberView>,
}

/// Whether a node may stop, as the server judged it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopVerdict {
    /// A live verdict on a running node in a maintenance window.
    Assessed {
        /// The node.
        slot: NodeSlot,
        /// Whether the stop is safe for the observation of the read.
        safe: bool,
        /// Partitions the node still leads.
        primaries: u32,
        /// The membership revision the verdict read.
        revision: MembershipRevision,
    },
    /// The node left every group. A rolling plan never acts on it.
    Removed {
        /// The node.
        slot: NodeSlot,
        /// The disk the removal released.
        disk: DiskIncarnation,
    },
}

/// The first thing the server says an operation waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerBlocker {
    /// The blocker.
    pub kind: ClusterOperationBlocker,
    /// The group it names.
    pub group: Option<u64>,
    /// The node it names.
    pub node: Option<NodeSlot>,
}

/// One operation read, with who answered it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationView {
    /// The operation.
    pub operation: OperationId,
    /// The request that started it.
    pub request: RequestKey,
    /// Whether it is a maintenance window.
    pub maintenance: bool,
    /// The node it names.
    pub slot: NodeSlot,
    /// Where it stands.
    pub state: ClusterOperationState,
    /// The membership revision now.
    pub revision: MembershipRevision,
    /// The node that answered.
    pub observer: NodeSlot,
    /// Whether the answer came from the metadata primary.
    pub primary: bool,
    /// The metadata view of the answer.
    pub metadata_view: u32,
    /// What it waits for.
    pub blocker: Option<ServerBlocker>,
    /// The stop verdict of a placement or maintenance operation.
    pub stop: Option<StopVerdict>,
}

/// What a membership change committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MutationView {
    /// The operation the request started or names.
    pub operation: OperationId,
    /// The membership revision after the change.
    pub revision: MembershipRevision,
    /// Whether a retry found the request already applied.
    pub existing: bool,
}

/// What one node reports about itself, read directly from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeEvidence {
    /// The operating system process that answered.
    pub process_id: u32,
    /// The metadata operation the node applied.
    pub applied: MetadataPosition,
    /// Partition copies not loaded yet, summed over shards, -1 while unknown.
    pub awaiting_load: i64,
    /// Mounted partition copies still in storage recovery.
    pub storage_recovering: i64,
    /// Partition copies waiting for trusted history.
    pub untrusted_log: i64,
}

/// A cluster call that failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ControlError {
    /// No node answered as the metadata primary.
    #[error("no node answered as metadata primary: {0}")]
    NoPrimary(String),
    /// The request named a stale membership revision and was not applied.
    #[error("the membership revision changed")]
    RevisionChanged,
    /// The request identity was used with other arguments.
    #[error("the request identity was used with other arguments")]
    RequestMismatch,
    /// Another operation holds the cluster.
    #[error("another cluster operation is active")]
    OperationActive,
    /// The operation is unknown.
    #[error("the operation is unknown")]
    OperationNotFound,
    /// The request may or may not have applied.
    #[error("the outcome is unknown: {0}")]
    Uncertain(String),
    /// The server refused for another reason.
    #[error("the server refused: {0}")]
    Refused(String),
    /// A node's own evidence could not be read.
    #[error("cannot read node evidence: {0}")]
    Evidence(String),
}

/// The server operations the rolling controller needs.
#[async_trait]
pub trait ClusterControl: Send + Sync {
    /// The metadata log lifetime of the cluster.
    async fn lifetime(&self) -> Result<ClusterLifetime, ControlError>;
    /// The members, read from the current metadata primary.
    async fn members(&self) -> Result<MembersView, ControlError>;
    /// One operation by id, read from the current metadata primary.
    async fn operation(&self, operation: OperationId) -> Result<OperationView, ControlError>;
    /// The operation a request started, `None` when the server knows no such request.
    async fn operation_by_request(
        &self,
        request: RequestKey,
    ) -> Result<Option<OperationView>, ControlError>;
    /// Open a maintenance window on `slot` with `request` at `revision`.
    async fn open_maintenance(
        &self,
        request: RequestKey,
        revision: MembershipRevision,
        slot: NodeSlot,
    ) -> Result<MutationView, ControlError>;
    /// Cancel `operation` with its own `request` at `revision`.
    async fn cancel_operation(
        &self,
        request: RequestKey,
        revision: MembershipRevision,
        operation: OperationId,
    ) -> Result<MutationView, ControlError>;
    /// What `slot` reports about itself, read directly from that node.
    async fn node_evidence(&self, slot: NodeSlot) -> Result<NodeEvidence, ControlError>;
    /// Read the node's metadata position without requiring partition gauges.
    async fn applied_position(&self, slot: NodeSlot) -> Result<MetadataPosition, ControlError> {
        Ok(self.node_evidence(slot).await?.applied)
    }
    /// Read recovery gauges after checking the local applied position and process identity.
    async fn rejoin_evidence(
        &self,
        slot: NodeSlot,
        _floor: MetadataPosition,
        _expected_pid: u32,
    ) -> Result<NodeEvidence, ControlError> {
        self.node_evidence(slot).await
    }
}

/// Where one node serves clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterEndpoint {
    /// The slot.
    pub slot: NodeSlot,
    /// The TCP client address, `host:port`.
    pub tcp: String,
    /// The HTTP base URL, `http://host:port`, for node-local evidence.
    pub http: Option<String>,
    /// The HTTP path serving the partition recovery gauges.
    pub metrics_path: String,
}

/// A user name and password. The password never appears in output.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    /// The user name.
    pub username: String,
    password: String,
}

/// The [`ClusterControl`] of a real cluster through the Rust SDK.
#[derive(Debug)]
pub struct SdkClusterControl {
    endpoints: Vec<ClusterEndpoint>,
    credentials: Credentials,
    timeout: Duration,
    http: reqwest::Client,
    sessions: Mutex<BTreeMap<NodeSlot, Arc<TcpClient>>>,
    tokens: Mutex<BTreeMap<NodeSlot, String>>,
    primary: Mutex<Option<NodeSlot>>,
}

impl RequestKey {
    /// A fresh random request identity.
    ///
    /// # Errors
    /// Returns [`ControlError::Refused`] when the system random source fails.
    pub fn generate() -> Result<Self, ControlError> {
        ClusterRequestId::generate()
            .map(|request| Self(u128::from(request)))
            .map_err(|error| ControlError::Refused(error.to_string()))
    }
}

impl MembersView {
    /// The member in `slot`.
    #[must_use]
    pub fn member(&self, slot: NodeSlot) -> Option<&MemberView> {
        self.members.iter().find(|member| member.slot == slot)
    }
}

impl NodeEvidence {
    /// Whether every partition copy is loaded, out of recovery and trusted.
    #[must_use]
    pub const fn partitions_settled(&self) -> bool {
        self.awaiting_load == 0 && self.storage_recovering == 0 && self.untrusted_log == 0
    }
}

impl Credentials {
    /// Credentials of `username` with `password`.
    #[must_use]
    pub const fn new(username: String, password: String) -> Self {
        Self { username, password }
    }

    /// The password, for a login. Never print it.
    #[must_use]
    pub fn password(&self) -> &str {
        &self.password
    }
}

impl SdkClusterControl {
    /// A control over `endpoints` that signs in with `credentials` and waits
    /// at most `timeout` for any one call.
    ///
    /// # Errors
    /// Returns [`ControlError::Refused`] when the HTTP client cannot be built.
    pub fn new(
        endpoints: Vec<ClusterEndpoint>,
        credentials: Credentials,
        timeout: Duration,
    ) -> Result<Self, ControlError> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| ControlError::Refused(error.to_string()))?;
        Ok(Self {
            endpoints,
            credentials,
            timeout,
            http,
            sessions: Mutex::new(BTreeMap::new()),
            tokens: Mutex::new(BTreeMap::new()),
            primary: Mutex::new(None),
        })
    }

    /// The endpoints, the last known primary first.
    async fn candidates(&self) -> Vec<ClusterEndpoint> {
        let primary = *self.primary.lock().await;
        let mut endpoints = self.endpoints.clone();
        endpoints.sort_by_key(|endpoint| Some(endpoint.slot) != primary);
        endpoints
    }

    async fn session(&self, endpoint: &ClusterEndpoint) -> Result<Arc<TcpClient>, ControlError> {
        if let Some(session) = self.sessions.lock().await.get(&endpoint.slot) {
            return Ok(Arc::clone(session));
        }
        let config = TcpClientConfig {
            server_address: endpoint.tcp.clone(),
            nodelay: true,
            reconnection: TcpClientReconnectionConfig {
                enabled: false,
                ..TcpClientReconnectionConfig::default()
            },
            ..TcpClientConfig::default()
        };
        let client = TcpClient::create(Arc::new(config)).map_err(ControlError::from)?;
        self.bounded(client.connect()).await?;
        let _: IdentityInfo = self
            .bounded(client.login_user(&self.credentials.username, &self.credentials.password))
            .await?;
        let session = Arc::new(client);
        let _: Option<Arc<TcpClient>> = self
            .sessions
            .lock()
            .await
            .insert(endpoint.slot, Arc::clone(&session));
        Ok(session)
    }

    async fn forget(&self, slot: NodeSlot) {
        let session = self.sessions.lock().await.remove(&slot);
        if let Some(session) = session
            && let Err(error) = session.disconnect().await
        {
            tracing::debug!(
                slot = slot.0,
                "The session to {slot} did not close cleanly: {error}."
            );
        }
    }

    async fn bounded<T>(
        &self,
        call: impl Future<Output = Result<T, IggyError>> + Send,
    ) -> Result<T, ControlError> {
        tokio::time::timeout(self.timeout, call)
            .await
            .map_err(|_| ControlError::Uncertain("the call timed out".to_owned()))?
            .map_err(ControlError::from)
    }

    async fn primary_endpoint(&self) -> Result<ClusterEndpoint, ControlError> {
        let members = self.members().await?;
        self.endpoints
            .iter()
            .find(|endpoint| endpoint.slot == members.observer)
            .cloned()
            .ok_or_else(|| ControlError::NoPrimary(format!("{} has no endpoint", members.observer)))
    }

    async fn answers_as_primary(&self, endpoint: &ClusterEndpoint) -> bool {
        let Some(base) = endpoint.http.as_ref() else {
            return false;
        };
        let Ok(response) = self.get(endpoint.slot, base, LOCAL_READ_PATH).await else {
            return false;
        };
        response
            .json::<ClusterMembers>()
            .await
            .is_ok_and(|members| {
                members.observation.observer.get() == endpoint.slot.0
                    && members.observation.observer_role == ClusterObserverRole::Primary
            })
    }

    async fn read_members(&self, session: &TcpClient) -> Result<ClusterMembers, ControlError> {
        let mut query = PageQuery::default();
        let mut first = self
            .bounded(session.get_cluster_members_page(&query))
            .await?;
        loop {
            let Some(next) = query.next(&first.members).map_err(ControlError::from)? else {
                return Ok(first);
            };
            let page = self
                .bounded(session.get_cluster_members_page(&next))
                .await?;
            if page.revision != first.revision {
                return Err(ControlError::Uncertain(
                    "the membership changed between pages".to_owned(),
                ));
            }
            first.members.items.extend(page.members.items);
            first.members.next = page.members.next;
            query = next;
        }
    }

    async fn login_http(&self, slot: NodeSlot, base: &str) -> Result<String, ControlError> {
        if let Some(token) = self.tokens.lock().await.get(&slot) {
            return Ok(token.clone());
        }
        let response = self
            .http
            .post(format!("{base}{LOGIN_PATH}"))
            .json(&LoginBody {
                username: &self.credentials.username,
                password: &self.credentials.password,
            })
            .send()
            .await
            .map_err(ControlError::from)?
            .error_for_status()
            .map_err(ControlError::from)?;
        let identity: IdentityInfo = response.json().await.map_err(ControlError::from)?;
        let token = identity
            .access_token
            .map(|token| token.token)
            .ok_or_else(|| ControlError::Evidence("the login returned no token".to_owned()))?;
        let _: Option<String> = self.tokens.lock().await.insert(slot, token.clone());
        Ok(token)
    }

    async fn get(
        &self,
        slot: NodeSlot,
        base: &str,
        path: &str,
    ) -> Result<reqwest::Response, ControlError> {
        let token = self.login_http(slot, base).await?;
        let response = self
            .http
            .get(format!("{base}{path}"))
            .bearer_auth(token)
            .send()
            .await
            .map_err(ControlError::from)?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            let _: Option<String> = self.tokens.lock().await.remove(&slot);
        }
        response.error_for_status().map_err(ControlError::from)
    }

    fn http_endpoint(&self, slot: NodeSlot) -> Result<(&str, &ClusterEndpoint), ControlError> {
        self.endpoints
            .iter()
            .find(|endpoint| endpoint.slot == slot)
            .and_then(|endpoint| endpoint.http.as_deref().map(|base| (base, endpoint)))
            .ok_or_else(|| ControlError::Evidence(format!("{slot} has no HTTP address")))
    }

    async fn local_position(
        &self,
        slot: NodeSlot,
        base: &str,
    ) -> Result<MetadataPosition, ControlError> {
        let local = self.get(slot, base, LOCAL_READ_PATH).await?;
        let applied = local
            .headers()
            .get(APPLIED_OP_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| ControlError::Evidence(format!("{slot} sent no {APPLIED_OP_HEADER}")))?;
        let observed = local
            .json::<ClusterMembers>()
            .await
            .map_err(ControlError::from)?
            .observation
            .observer
            .get();
        if observed != slot.0 {
            return Err(ControlError::Evidence(format!(
                "expected {slot}, endpoint reports node {observed}"
            )));
        }
        Ok(MetadataPosition(applied))
    }

    async fn local_evidence(
        &self,
        slot: NodeSlot,
        floor: MetadataPosition,
        expected_pid: Option<u32>,
    ) -> Result<NodeEvidence, ControlError> {
        let (base, endpoint) = self.http_endpoint(slot)?;
        let applied = self.local_position(slot, base).await?;
        if applied < floor {
            return Err(ControlError::Evidence(format!(
                "{slot} applied metadata op {}, the primary had {}",
                applied.0, floor.0
            )));
        }
        let stats: Stats = self
            .get(slot, base, STATS_PATH)
            .await?
            .json()
            .await
            .map_err(ControlError::from)?;
        if let Some(pid) = expected_pid
            && pid != stats.process_id
        {
            return Err(ControlError::Evidence(format!(
                "process {} answered for {slot}, expected {pid}",
                stats.process_id
            )));
        }
        let metrics = self
            .get(slot, base, &endpoint.metrics_path)
            .await?
            .text()
            .await
            .map_err(ControlError::from)?;
        let gauge = |name: &str| {
            gauge_sum(&metrics, name)
                .ok_or_else(|| ControlError::Evidence(format!("{slot} exports no {name}")))
        };
        Ok(NodeEvidence {
            process_id: stats.process_id,
            applied,
            awaiting_load: gauge(AWAITING_LOAD_GAUGE)?,
            storage_recovering: gauge(STORAGE_RECOVERING_GAUGE)?,
            untrusted_log: gauge(UNTRUSTED_LOG_GAUGE)?,
        })
    }
}

#[async_trait]
impl ClusterControl for SdkClusterControl {
    async fn lifetime(&self) -> Result<ClusterLifetime, ControlError> {
        let mut last = String::from("no endpoint");
        for endpoint in self.candidates().await {
            let attempt = async {
                let session = self.session(&endpoint).await?;
                self.bounded(session.get_cluster_identity()).await
            }
            .await;
            match attempt {
                Ok(identity) => {
                    return identity
                        .cluster_uid
                        .map(|uid| ClusterLifetime(u128::from(uid)))
                        .ok_or_else(|| {
                            ControlError::Refused("the cluster has no uid yet".to_owned())
                        });
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = error.to_string();
                }
            }
        }
        Err(ControlError::NoPrimary(last))
    }

    async fn members(&self) -> Result<MembersView, ControlError> {
        let mut last = String::from("no endpoint");
        for endpoint in self.candidates().await {
            let attempt = async {
                let session = self.session(&endpoint).await?;
                self.read_members(&session).await
            }
            .await;
            match attempt {
                Ok(members)
                    if members.observation.observer_role == ClusterObserverRole::Primary =>
                {
                    let view = MembersView::from(&members);
                    *self.primary.lock().await = Some(view.observer);
                    return Ok(view);
                }
                Ok(members) => {
                    last = format!(
                        "node {} answered as {}",
                        members.observation.observer, members.observation.observer_role
                    );
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = error.to_string();
                }
            }
        }
        *self.primary.lock().await = None;
        Err(ControlError::NoPrimary(last))
    }

    async fn operation(&self, operation: OperationId) -> Result<OperationView, ControlError> {
        let query = PageQuery {
            limit: 1,
            ..PageQuery::default()
        };
        let mut last = String::from("no endpoint");
        for endpoint in self.candidates().await {
            let attempt = async {
                let session = self.session(&endpoint).await?;
                self.bounded(session.get_cluster_operation(
                    ClusterOperationSelector::Operation(operation.0),
                    &query,
                ))
                .await
            }
            .await;
            match attempt {
                Ok(read) if read.observation.observer_role == ClusterObserverRole::Primary => {
                    return Ok(OperationView::from(&read));
                }
                Ok(read) => {
                    last = format!(
                        "node {} answered as {}",
                        read.observation.observer, read.observation.observer_role
                    );
                }
                Err(ControlError::OperationNotFound)
                    if self.answers_as_primary(&endpoint).await =>
                {
                    return Err(ControlError::OperationNotFound);
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = error.to_string();
                }
            }
        }
        Err(ControlError::NoPrimary(last))
    }

    async fn operation_by_request(
        &self,
        request: RequestKey,
    ) -> Result<Option<OperationView>, ControlError> {
        let selector = ClusterOperationSelector::Request(
            ClusterRequestId::try_from(request.0).map_err(ControlError::from)?,
        );
        let query = PageQuery {
            limit: 1,
            ..PageQuery::default()
        };
        let mut last = String::from("no endpoint");
        for endpoint in self.candidates().await {
            let attempt = async {
                let session = self.session(&endpoint).await?;
                self.bounded(session.get_cluster_operation(selector, &query))
                    .await
            }
            .await;
            match attempt {
                Ok(read) if read.observation.observer_role == ClusterObserverRole::Primary => {
                    return Ok(Some(OperationView::from(&read)));
                }
                Ok(read) => {
                    last = format!("node {} is no primary", read.observation.observer);
                }
                Err(ControlError::OperationNotFound)
                    if self.answers_as_primary(&endpoint).await =>
                {
                    return Ok(None);
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = error.to_string();
                }
            }
        }
        Err(ControlError::NoPrimary(last))
    }

    async fn open_maintenance(
        &self,
        request: RequestKey,
        revision: MembershipRevision,
        slot: NodeSlot,
    ) -> Result<MutationView, ControlError> {
        let endpoint = self.primary_endpoint().await?;
        let maintenance = MaintainClusterNode {
            request_id: ClusterRequestId::try_from(request.0).map_err(ControlError::from)?,
            expected_revision: revision.0,
            node_id: ClusterNodeId::try_from(slot.0).map_err(ControlError::from)?,
        };
        let attempt = async {
            let session = self.session(&endpoint).await?;
            self.bounded(session.maintain_cluster_node(&maintenance))
                .await
        }
        .await;
        if matches!(attempt, Err(ControlError::Uncertain(_))) {
            // A session that saw an uncertain write blocks further writes, a new login does not.
            self.forget(endpoint.slot).await;
        }
        attempt.map(|mutation| MutationView {
            operation: OperationId(mutation.operation_id),
            revision: MembershipRevision(mutation.revision),
            existing: mutation.existing,
        })
    }

    async fn cancel_operation(
        &self,
        request: RequestKey,
        revision: MembershipRevision,
        operation: OperationId,
    ) -> Result<MutationView, ControlError> {
        let endpoint = self.primary_endpoint().await?;
        let cancellation = CancelClusterOperation {
            request_id: ClusterRequestId::try_from(request.0).map_err(ControlError::from)?,
            expected_revision: revision.0,
            operation_id: operation.0,
        };
        let attempt = async {
            let session = self.session(&endpoint).await?;
            self.bounded(session.cancel_cluster_operation(&cancellation))
                .await
        }
        .await;
        if matches!(attempt, Err(ControlError::Uncertain(_))) {
            self.forget(endpoint.slot).await;
        }
        attempt.map(|mutation| MutationView {
            operation: OperationId(mutation.operation_id),
            revision: MembershipRevision(mutation.revision),
            existing: mutation.existing,
        })
    }

    async fn node_evidence(&self, slot: NodeSlot) -> Result<NodeEvidence, ControlError> {
        self.local_evidence(slot, MetadataPosition(0), None).await
    }

    async fn applied_position(&self, slot: NodeSlot) -> Result<MetadataPosition, ControlError> {
        let (base, _) = self.http_endpoint(slot)?;
        self.local_position(slot, base).await
    }

    async fn rejoin_evidence(
        &self,
        slot: NodeSlot,
        floor: MetadataPosition,
        expected_pid: u32,
    ) -> Result<NodeEvidence, ControlError> {
        self.local_evidence(slot, floor, Some(expected_pid)).await
    }
}

impl From<&ClusterMembers> for MembersView {
    fn from(members: &ClusterMembers) -> Self {
        Self {
            revision: MembershipRevision(members.revision),
            observer: NodeSlot(members.observation.observer.get()),
            primary: members.observation.observer_role == ClusterObserverRole::Primary,
            metadata_view: members.observation.metadata_view,
            active_operation: members.active_operation.map(OperationId),
            members: members
                .members
                .items
                .iter()
                .map(|member| MemberView {
                    slot: NodeSlot(member.node_id.get()),
                    role: match member.committed_role {
                        ClusterCommittedRole::Voter => MemberRole::Voter,
                        ClusterCommittedRole::Learner => MemberRole::Learner,
                        ClusterCommittedRole::None => MemberRole::None,
                    },
                    disk: DiskIncarnation(u128::from(member.storage_incarnation)),
                    health: match (member.observation.reachability, member.observation.ready) {
                        (ClusterReachability::Reachable, true) => NodeHealth::Ready,
                        (ClusterReachability::Reachable, false) => NodeHealth::Reachable,
                        (ClusterReachability::Unreachable, _) => NodeHealth::Unreachable,
                        (ClusterReachability::Unknown, _) => NodeHealth::Unknown,
                    },
                    rack: member.rack.clone(),
                })
                .collect(),
        }
    }
}

impl From<&ClusterOperation> for OperationView {
    fn from(operation: &ClusterOperation) -> Self {
        let placement = operation.placement.as_ref();
        Self {
            operation: OperationId(operation.operation_id),
            request: RequestKey(u128::from(operation.request_id)),
            maintenance: operation.kind == ClusterOperationKind::Maintenance,
            slot: NodeSlot(operation.node_id.get()),
            state: operation.state,
            revision: MembershipRevision(operation.revision),
            observer: NodeSlot(operation.observation.observer.get()),
            primary: operation.observation.observer_role == ClusterObserverRole::Primary,
            metadata_view: operation.observation.metadata_view,
            blocker: (operation.blocker != ClusterOperationBlocker::None).then(|| ServerBlocker {
                kind: operation.blocker,
                group: placement.and_then(|placement| placement.blocked_group),
                node: placement
                    .and_then(|placement| placement.blocked_node)
                    .map(|node| NodeSlot(node.get())),
            }),
            stop: placement
                .and_then(|placement| placement.stop)
                .map(|stop| match stop {
                    ClusterNodeStop::Assessed {
                        node_id,
                        safe,
                        primaries,
                        revision,
                    } => StopVerdict::Assessed {
                        slot: NodeSlot(node_id.get()),
                        safe,
                        primaries,
                        revision: MembershipRevision(revision),
                    },
                    ClusterNodeStop::Removed {
                        node_id,
                        incarnation,
                        ..
                    } => StopVerdict::Removed {
                        slot: NodeSlot(node_id.get()),
                        disk: DiskIncarnation(u128::from(incarnation)),
                    },
                }),
        }
    }
}

impl From<IggyError> for ControlError {
    fn from(error: IggyError) -> Self {
        if matches!(error, IggyError::ClusterRevisionChanged) {
            Self::RevisionChanged
        } else if matches!(error, IggyError::ClusterRequestMismatch) {
            Self::RequestMismatch
        } else if matches!(error, IggyError::ClusterOperationActive) {
            Self::OperationActive
        } else if matches!(error, IggyError::ClusterOperationNotFound) {
            Self::OperationNotFound
        } else if matches!(
            error,
            IggyError::Disconnected
                | IggyError::NotConnected
                | IggyError::CannotEstablishConnection
                | IggyError::ConnectionClosed
                | IggyError::StaleClient
                | IggyError::TcpError
                | IggyError::NotPrimary
                | IggyError::TransientNotCommitted
                | IggyError::TransientNotAccepted
                | IggyError::TaskTimeout
                | IggyError::OperationUncertain(_)
                | IggyError::LaneBlocked(_)
        ) {
            Self::Uncertain(error.to_string())
        } else {
            Self::Refused(error.to_string())
        }
    }
}

impl From<reqwest::Error> for ControlError {
    fn from(error: reqwest::Error) -> Self {
        Self::Evidence(error.to_string())
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Credentials")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl fmt::Display for MembershipRevision {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "revision {}", self.0)
    }
}

impl fmt::Display for OperationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "operation {}", self.0)
    }
}

impl fmt::Display for RequestKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

#[derive(Serialize)]
struct LoginBody<'credentials> {
    username: &'credentials str,
    password: &'credentials str,
}

/// The sum of every sample of gauge `name` in Prometheus text, -1 when any
/// sample is negative, `None` without a sample.
#[must_use]
pub fn gauge_sum(metrics: &str, name: &str) -> Option<i64> {
    let mut found = false;
    let mut total: i64 = 0;
    for line in metrics
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with('#'))
    {
        let metric = line.split(['{', ' ']).next().unwrap_or_default();
        if metric != name {
            continue;
        }
        let value = line.rsplit(' ').next().unwrap_or_default();
        let sample = value.parse::<i64>().ok().or_else(|| {
            value
                .parse::<f64>()
                .ok()
                .filter(|float| float.is_finite())
                .map(|float| {
                    if float < 0.0 {
                        -1
                    } else {
                        i64::from(float > 0.0)
                    }
                })
        })?;
        found = true;
        if sample < 0 {
            return Some(-1);
        }
        total = total.saturating_add(sample);
    }
    found.then_some(total)
}

#[cfg(test)]
pub(crate) mod fake;
