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

use crate::assessment::GroupEvidence;
use crate::deployment::TlsSettings;
use crate::ids::{ClusterLifetime, DiskIncarnation, MetadataPosition, NodeSlot};
use crate::release::ActivationLevel;
use async_trait::async_trait;
use iggy::prelude::{
    CancelClusterOperation, Client, ClusterClient, ClusterCommittedRole, ClusterIdentity,
    ClusterMembers, ClusterNodeId, ClusterNodeStop, ClusterObserverRole, ClusterOperation,
    ClusterOperationBlocker, ClusterOperationKind, ClusterOperationSelector, ClusterOperationState,
    ClusterReachability, ClusterRequestId, IdentityInfo, IggyError, MaintainClusterNode, PageQuery,
    Stats, TcpClient, TcpClientConfig, TcpClientReconnectionConfig, UserClient,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::sync::{Arc, OnceLock};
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
    /// Epoch of the committed metadata configuration.
    pub configuration_epoch: u64,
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

/// The release state and replica authentication observed on the metadata primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseState {
    /// Level published by committed metadata.
    pub activation_level: ActivationLevel,
    /// Target of an unfinished activation.
    pub pending_activation: Option<ActivationLevel>,
    /// Whether the node authenticates its replica connections.
    pub replica_auth: bool,
}

/// The specific problem behind a failed cluster call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ControlFailure {
    /// The metadata primary did not supply its release evidence.
    #[error("{0} supplied no valid activation or replica authentication evidence")]
    ReleaseState(NodeSlot),
    /// No endpoint was configured.
    #[error("no endpoint")]
    NoEndpoint,
    /// The named node could not be contacted.
    #[error("{0} is unavailable")]
    Unavailable(NodeSlot),
    /// A follower answered a primary read.
    #[error("{0} is not primary")]
    NotPrimary(NodeSlot),
    /// A candidate returned a more specific error.
    #[error(transparent)]
    Candidate(Box<ControlError>),
    /// A client request could not be assigned an ID.
    #[error("cannot generate a request ID ({0})")]
    RequestId(String),
    /// A server or transport error, including its Iggy code.
    #[error("{1} (code {0})")]
    Server(u32, String),
    /// The HTTP exchange failed, with a status when one was received.
    #[error("{1}")]
    Http(Option<u16>, String),
    /// The request exceeded its time budget.
    #[error("the call timed out")]
    Timeout,
    /// Membership changed between two pages.
    #[error("membership changed between pages")]
    MembershipChanged,
    /// The cluster has no identity yet.
    #[error("the cluster has no uid yet")]
    MissingUid,
    /// An endpoint belongs to another metadata log lifetime.
    #[error("cluster UID {1:032x} differs from the planned {0:032x}")]
    WrongCluster(u128, u128),
    /// The endpoint disagrees with a previously observed cluster identity.
    #[error("{0} reports cluster UID {2:032x}, expected {1:032x}")]
    EndpointCluster(NodeSlot, u128, u128),
    /// Login returned no token.
    #[error("the login returned no token")]
    MissingToken,
    /// The server did not include the local applied position.
    #[error("{0} sent no iggy-applied-op")]
    MissingPosition(NodeSlot),
    /// A different replica answered for the requested slot.
    #[error("expected {0}, endpoint reports node {1}")]
    WrongObserver(NodeSlot, u8),
    /// The local position is below the primary's required floor.
    #[error("{0} applied metadata op {1}, the primary had {2}")]
    Behind(NodeSlot, u64, u64),
    /// A different process answered for the slot.
    #[error("process {1} answered for {0}, expected {2}")]
    WrongProcess(NodeSlot, u32, u32),
    /// The server omitted a required gauge.
    #[error("{0} exports no {1}")]
    MissingGauge(NodeSlot, &'static str),
    /// Local process supervision could not establish exclusive control.
    #[error("cannot supervise {0} ({1})")]
    Supervisor(NodeSlot, String),
}

/// A cluster call that failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ControlError {
    /// No node answered as the metadata primary.
    #[error("no node answered as metadata primary: {0}")]
    NoPrimary(#[source] ControlFailure),
    /// The request named a stale membership revision and was not applied.
    #[error("the membership revision changed")]
    RevisionChanged,
    /// The request identity was used with other arguments.
    #[error("the request identity was used with other arguments")]
    RequestMismatch,
    /// Another operation holds the cluster.
    #[error("another cluster operation is active")]
    OperationActive,
    /// The geo topics of a lost cluster wait for their origin recovery, and
    /// the metadata primary admits no cluster change until it ends.
    #[error("the geo topics of a lost cluster wait for their origin recovery")]
    OriginRecoveryPending,
    /// The operation is unknown.
    #[error("the operation is unknown")]
    OperationNotFound,
    /// The request may or may not have applied.
    #[error("the outcome is unknown: {0}")]
    Uncertain(#[source] ControlFailure),
    /// The server refused for another reason.
    #[error("the server refused: {0}")]
    Refused(#[source] ControlFailure),
    /// A node's own evidence could not be read.
    #[error("cannot read node evidence: {0}")]
    Evidence(#[source] ControlFailure),
}

impl ControlError {
    pub(crate) fn is_permanent_refusal(&self) -> bool {
        match self {
            Self::NoPrimary(ControlFailure::Candidate(error)) => error.is_permanent_refusal(),
            Self::Refused(_)
            | Self::RequestMismatch
            | Self::NoPrimary(ControlFailure::NoEndpoint)
            | Self::Evidence(
                ControlFailure::EndpointCluster(..) | ControlFailure::WrongCluster(..),
            ) => true,
            Self::NoPrimary(_)
            | Self::Uncertain(_)
            | Self::RevisionChanged
            | Self::OperationActive
            | Self::OriginRecoveryPending
            | Self::OperationNotFound
            | Self::Evidence(_) => false,
        }
    }
}

/// The server operations the rolling controller needs.
#[async_trait]
pub trait ClusterControl: Send + Sync {
    /// Read all partition groups under one stable membership and placement.
    async fn partition_groups(
        &self,
        members: &MembersView,
    ) -> Result<Vec<GroupEvidence>, ControlError>;
    /// Read release evidence at this membership revision on its primary.
    async fn release_state(&self, members: &MembersView) -> Result<ReleaseState, ControlError>;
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
    /// Read the local process ID after verifying the endpoint's replica ID.
    async fn process_id(&self, slot: NodeSlot) -> Result<u32, ControlError> {
        Ok(self.node_evidence(slot).await?.process_id)
    }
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
    /// Trust settings of the TCP listener.
    pub tcp_tls: Option<TlsSettings>,
    /// Trust settings of the HTTPS listener.
    pub http_tls: Option<TlsSettings>,
}

impl ClusterEndpoint {
    pub(crate) fn tcp_config(&self) -> TcpClientConfig {
        TcpClientConfig {
            server_address: self.tcp.clone(),
            tls_enabled: self.tcp_tls.is_some(),
            tls_validate_certificate: true,
            tls_domain: self
                .tcp_tls
                .as_ref()
                .map_or_else(String::new, |settings| settings.server_name.clone()),
            tls_ca_file: self
                .tcp_tls
                .as_ref()
                .and_then(|settings| settings.ca_file.clone()),
            nodelay: true,
            reconnection: TcpClientReconnectionConfig {
                enabled: false,
                ..TcpClientReconnectionConfig::default()
            },
            ..TcpClientConfig::default()
        }
    }

    fn http_client(&mut self, timeout: Duration) -> Result<reqwest::Client, ControlError> {
        let invalid = |reason: &str| {
            ControlError::Refused(ControlFailure::Supervisor(self.slot, reason.to_owned()))
        };
        let mut builder = reqwest::Client::builder()
            .timeout(timeout)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none());
        if let Some(tls) = self.http_tls.as_ref() {
            let base = self
                .http
                .as_mut()
                .ok_or_else(|| invalid("missing HTTPS endpoint"))?;
            let mut url =
                reqwest::Url::parse(base).map_err(|_| invalid("invalid HTTPS endpoint"))?;
            if url.scheme() != "https" || tls.server_name.is_empty() {
                return Err(invalid("TLS requires HTTPS and a server name"));
            }
            builder = builder.https_only(true);
            if let Some(ca_file) = &tls.ca_file {
                let roots =
                    std::fs::read(ca_file).map_err(|_| invalid("cannot read HTTPS trust roots"))?;
                let certs = reqwest::Certificate::from_pem_bundle(&roots)
                    .map_err(|_| invalid("invalid HTTPS trust roots"))?;
                if certs.is_empty() {
                    return Err(invalid("empty HTTPS trust roots"));
                }
                builder = builder.tls_certs_only(certs);
            }
            if url.host_str() != Some(tls.server_name.as_str()) {
                let address = base
                    .strip_prefix("https://")
                    .and_then(|address| address.parse().ok())
                    .ok_or_else(|| {
                        invalid("an HTTPS name override requires an IP address and port")
                    })?;
                url.set_host(Some(&tls.server_name))
                    .map_err(|_| invalid("invalid HTTPS server name"))?;
                let host = url
                    .domain()
                    .ok_or_else(|| invalid("the HTTPS server name must be a DNS name"))?;
                builder = builder.resolve(host, address);
                url.as_str().trim_end_matches('/').clone_into(base);
            }
        }
        builder
            .build()
            .map_err(|error| ControlError::Refused(ControlFailure::from(error)))
    }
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
    http: BTreeMap<NodeSlot, reqwest::Client>,
    lifetime: OnceLock<ClusterLifetime>,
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
            .map_err(|error| ControlError::Refused(ControlFailure::RequestId(error.to_string())))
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
        mut endpoints: Vec<ClusterEndpoint>,
        credentials: Credentials,
        timeout: Duration,
    ) -> Result<Self, ControlError> {
        let mut http = BTreeMap::new();
        for endpoint in &mut endpoints {
            let client = endpoint.http_client(timeout)?;
            if http.insert(endpoint.slot, client).is_some() {
                return Err(ControlError::Refused(ControlFailure::Supervisor(
                    endpoint.slot,
                    "duplicate HTTP endpoint".into(),
                )));
            }
        }
        Ok(Self {
            endpoints,
            credentials,
            timeout,
            http,
            lifetime: OnceLock::new(),
            sessions: Mutex::new(BTreeMap::new()),
            tokens: Mutex::new(BTreeMap::new()),
            primary: Mutex::new(None),
        })
    }

    /// The endpoints, the last known primary first.
    async fn candidates(&self) -> impl Iterator<Item = &ClusterEndpoint> {
        let primary = *self.primary.lock().await;
        let preferred =
            primary.and_then(|slot| self.endpoints.iter().find(|endpoint| endpoint.slot == slot));
        preferred.into_iter().chain(
            self.endpoints
                .iter()
                .filter(move |endpoint| Some(endpoint.slot) != primary),
        )
    }

    fn verify_identity(
        &self,
        slot: NodeSlot,
        identity: &ClusterIdentity,
    ) -> Result<(), ControlError> {
        let found = identity
            .cluster_uid
            .map(u128::from)
            .ok_or(ControlError::Refused(ControlFailure::MissingUid))?;
        let expected = self.lifetime.get_or_init(|| ClusterLifetime(found));
        if expected.0 != found {
            return Err(ControlError::Evidence(ControlFailure::EndpointCluster(
                slot, expected.0, found,
            )));
        }
        Ok(())
    }

    async fn local_members(
        &self,
        slot: NodeSlot,
        base: &str,
    ) -> Result<reqwest::Response, ControlError> {
        let identity = self
            .get(slot, base, "/cluster/identity")
            .await?
            .json::<ClusterIdentity>()
            .await
            .map_err(ControlError::from)?;
        self.verify_identity(slot, &identity)?;
        self.get(slot, base, LOCAL_READ_PATH).await
    }

    pub(crate) async fn session(
        &self,
        endpoint: &ClusterEndpoint,
    ) -> Result<Arc<TcpClient>, ControlError> {
        if let Some(session) = self.sessions.lock().await.get(&endpoint.slot) {
            return Ok(Arc::clone(session));
        }
        let config = endpoint.tcp_config();
        let client = TcpClient::create(Arc::new(config)).map_err(ControlError::from)?;
        self.bounded(client.connect()).await?;
        let _: IdentityInfo = self
            .bounded(client.login_user(&self.credentials.username, &self.credentials.password))
            .await?;
        self.verify_identity(
            endpoint.slot,
            &self.bounded(client.get_cluster_identity()).await?,
        )?;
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

    pub(crate) async fn bounded<T>(
        &self,
        call: impl Future<Output = Result<T, IggyError>> + Send,
    ) -> Result<T, ControlError> {
        tokio::time::timeout(self.timeout, call)
            .await
            .map_err(|_| ControlError::Uncertain(ControlFailure::Timeout))?
            .map_err(ControlError::from)
    }

    async fn primary_endpoint(&self) -> Result<&ClusterEndpoint, ControlError> {
        let members = self.members().await?;
        self.endpoints
            .iter()
            .find(|endpoint| endpoint.slot == members.observer)
            .ok_or(ControlError::NoPrimary(ControlFailure::Unavailable(
                members.observer,
            )))
    }

    async fn answers_as_primary(&self, endpoint: &ClusterEndpoint) -> bool {
        let Some(base) = endpoint.http.as_ref() else {
            return false;
        };
        let Ok(response) = self.local_members(endpoint.slot, base).await else {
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

    pub(crate) async fn read_members(
        &self,
        session: &TcpClient,
    ) -> Result<ClusterMembers, ControlError> {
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
            if page.revision != first.revision
                || page.cluster_id != first.cluster_id
                || page.observation.observer != first.observation.observer
                || page.observation.observer_role != first.observation.observer_role
                || page.observation.metadata_view != first.observation.metadata_view
                || page.active_operation != first.active_operation
                || page.members.items.is_empty()
                || first
                    .members
                    .items
                    .last()
                    .zip(page.members.items.first())
                    .is_none_or(|(last, following)| last.node_id.get() >= following.node_id.get())
                || page.observation.configuration_epoch != first.observation.configuration_epoch
            {
                return Err(ControlError::Uncertain(ControlFailure::MembershipChanged));
            }
            first.members.items.extend(page.members.items);
            first.members.next = page.members.next;
            query = next;
        }
    }

    async fn lookup_operation(
        &self,
        selector: ClusterOperationSelector,
    ) -> Result<OperationView, ControlError> {
        let query = PageQuery {
            limit: 1,
            ..PageQuery::default()
        };
        let mut last = ControlFailure::NoEndpoint;
        for endpoint in self.candidates().await {
            let attempt = async {
                let session = self.session(endpoint).await?;
                self.bounded(session.get_cluster_operation(selector, &query))
                    .await
            }
            .await;
            match attempt {
                Ok(read) if read.observation.observer_role == ClusterObserverRole::Primary => {
                    return Ok(OperationView::from(&read));
                }
                Ok(read) => {
                    self.forget(endpoint.slot).await;
                    last = ControlFailure::NotPrimary(NodeSlot(read.observation.observer.get()));
                }
                Err(ControlError::OperationNotFound) if self.answers_as_primary(endpoint).await => {
                    return Err(ControlError::OperationNotFound);
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = ControlFailure::Candidate(Box::new(error));
                }
            }
        }
        Err(ControlError::NoPrimary(last))
    }

    async fn login_http(&self, slot: NodeSlot, base: &str) -> Result<String, ControlError> {
        if let Some(token) = self.tokens.lock().await.get(&slot) {
            return Ok(token.clone());
        }
        let response = self
            .http
            .get(&slot)
            .ok_or(ControlError::Refused(ControlFailure::Unavailable(slot)))?
            .post(format!("{base}{LOGIN_PATH}"))
            .json(&LoginBody {
                username: &self.credentials.username,
                password: &self.credentials.password,
            })
            .send()
            .await
            .map_err(ControlError::from)?;
        let identity: IdentityInfo = answered(response)?
            .json()
            .await
            .map_err(ControlError::from)?;
        let token = identity
            .access_token
            .map(|token| token.token)
            .ok_or(ControlError::Evidence(ControlFailure::MissingToken))?;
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
            .get(&slot)
            .ok_or(ControlError::Refused(ControlFailure::Unavailable(slot)))?
            .get(format!("{base}{path}"))
            .bearer_auth(token)
            .send()
            .await
            .map_err(ControlError::from)?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            let _: Option<String> = self.tokens.lock().await.remove(&slot);
        }
        answered(response)
    }

    fn http_endpoint(&self, slot: NodeSlot) -> Result<(&str, &ClusterEndpoint), ControlError> {
        self.endpoints
            .iter()
            .find(|endpoint| endpoint.slot == slot)
            .and_then(|endpoint| endpoint.http.as_deref().map(|base| (base, endpoint)))
            .ok_or(ControlError::Evidence(ControlFailure::Unavailable(slot)))
    }

    async fn local_position(
        &self,
        slot: NodeSlot,
        base: &str,
    ) -> Result<MetadataPosition, ControlError> {
        let local = self.local_members(slot, base).await?;
        let applied = local
            .headers()
            .get(APPLIED_OP_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or(ControlError::Evidence(ControlFailure::MissingPosition(
                slot,
            )))?;
        let observed = local
            .json::<ClusterMembers>()
            .await
            .map_err(ControlError::from)?
            .observation
            .observer
            .get();
        if observed != slot.0 {
            return Err(ControlError::Evidence(ControlFailure::WrongObserver(
                slot, observed,
            )));
        }
        Ok(MetadataPosition(applied))
    }

    async fn stats_pid(&self, slot: NodeSlot, base: &str) -> Result<u32, ControlError> {
        let stats: Stats = self
            .get(slot, base, STATS_PATH)
            .await?
            .json()
            .await
            .map_err(ControlError::from)?;
        Ok(stats.process_id)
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
            return Err(ControlError::Evidence(ControlFailure::Behind(
                slot, applied.0, floor.0,
            )));
        }
        let process_id = self.stats_pid(slot, base).await?;
        if let Some(pid) = expected_pid
            && pid != process_id
        {
            return Err(ControlError::Evidence(ControlFailure::WrongProcess(
                slot, process_id, pid,
            )));
        }
        let metrics = self
            .get(slot, base, &endpoint.metrics_path)
            .await?
            .text()
            .await
            .map_err(ControlError::from)?;
        verify_gauge_coverage(&metrics, slot)?;
        let gauge = |name: &'static str| {
            gauge_sum(&metrics, name).ok_or(ControlError::Evidence(ControlFailure::MissingGauge(
                slot, name,
            )))
        };
        Ok(NodeEvidence {
            process_id,
            applied,
            awaiting_load: gauge(AWAITING_LOAD_GAUGE)?,
            storage_recovering: gauge(STORAGE_RECOVERING_GAUGE)?,
            untrusted_log: gauge(UNTRUSTED_LOG_GAUGE)?,
        })
    }
}

#[async_trait]
impl ClusterControl for SdkClusterControl {
    async fn partition_groups(
        &self,
        members: &MembersView,
    ) -> Result<Vec<GroupEvidence>, ControlError> {
        for endpoint in &self.endpoints {
            self.forget(endpoint.slot).await;
        }
        crate::restart::rolling_inventory(self, members, &self.endpoints).await
    }

    async fn release_state(&self, members: &MembersView) -> Result<ReleaseState, ControlError> {
        let slot = members.observer;
        let (base, _) = self.http_endpoint(slot)?;
        let response = self.local_members(slot, base).await?;
        let missing = || ControlError::Evidence(ControlFailure::ReleaseState(slot));
        let header = |name| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(missing)
        };
        let activation_level = header("iggy-activation-level")?
            .parse()
            .map_err(|_| missing())?;
        let pending: u32 = header("iggy-pending-activation")?
            .parse()
            .map_err(|_| missing())?;
        let replica_auth = header("iggy-replica-auth")?
            .parse()
            .map_err(|_| missing())?;
        let local = response
            .json::<ClusterMembers>()
            .await
            .map_err(ControlError::from)?;
        if local.observation.observer.get() != slot.0
            || local.observation.observer_role != ClusterObserverRole::Primary
            || local.observation.metadata_view != members.metadata_view
            || local.revision != members.revision.0
            || local.active_operation.map(OperationId) != members.active_operation
        {
            return Err(ControlError::Uncertain(ControlFailure::MembershipChanged));
        }
        Ok(ReleaseState {
            activation_level: ActivationLevel(activation_level),
            pending_activation: (pending != 0).then_some(ActivationLevel(pending)),
            replica_auth,
        })
    }

    async fn lifetime(&self) -> Result<ClusterLifetime, ControlError> {
        let mut last = ControlFailure::NoEndpoint;
        for endpoint in self.candidates().await {
            match self.session(endpoint).await {
                Ok(_) => {}
                Err(error @ ControlError::Evidence(ControlFailure::EndpointCluster(..))) => {
                    return Err(error);
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = ControlFailure::Candidate(Box::new(error));
                }
            }
        }
        self.lifetime
            .get()
            .copied()
            .ok_or(ControlError::NoPrimary(last))
    }

    async fn members(&self) -> Result<MembersView, ControlError> {
        let mut last = ControlFailure::NoEndpoint;
        for endpoint in self.candidates().await {
            let attempt = async {
                let session = self.session(endpoint).await?;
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
                    // A client can keep routing reads to the primary from its initial login.
                    self.forget(endpoint.slot).await;
                    last = ControlFailure::NotPrimary(NodeSlot(members.observation.observer.get()));
                }
                Err(error) => {
                    self.forget(endpoint.slot).await;
                    last = ControlFailure::Candidate(Box::new(error));
                }
            }
        }
        *self.primary.lock().await = None;
        Err(ControlError::NoPrimary(last))
    }

    async fn operation(&self, operation: OperationId) -> Result<OperationView, ControlError> {
        self.lookup_operation(ClusterOperationSelector::Operation(operation.0))
            .await
    }

    async fn operation_by_request(
        &self,
        request: RequestKey,
    ) -> Result<Option<OperationView>, ControlError> {
        let selector = ClusterOperationSelector::Request(
            ClusterRequestId::try_from(request.0).map_err(ControlError::from)?,
        );
        match self.lookup_operation(selector).await {
            Ok(view) => Ok(Some(view)),
            Err(ControlError::OperationNotFound) => Ok(None),
            Err(error) => Err(error),
        }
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
            let session = self.session(endpoint).await?;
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
            let session = self.session(endpoint).await?;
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

    async fn process_id(&self, slot: NodeSlot) -> Result<u32, ControlError> {
        let (base, _) = self.http_endpoint(slot)?;
        let _applied = self.local_position(slot, base).await?;
        self.stats_pid(slot, base).await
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

fn verify_gauge_coverage(metrics: &str, slot: NodeSlot) -> Result<(), ControlError> {
    let names = [
        AWAITING_LOAD_GAUGE,
        STORAGE_RECOVERING_GAUGE,
        UNTRUSTED_LOG_GAUGE,
    ];
    let mut seen = [BTreeSet::new(), BTreeSet::new(), BTreeSet::new()];
    let mut shards = BTreeSet::new();
    let missing = |name| ControlError::Evidence(ControlFailure::MissingGauge(slot, name));
    for line in metrics
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with('#'))
    {
        let Some((name, rest)) = line.split_once('{') else {
            continue;
        };
        let Some((labels, _)) = rest.split_once('}') else {
            continue;
        };
        let Some(shard) = labels.split(',').find_map(|value| {
            value
                .trim()
                .strip_prefix("shard=\"")
                .and_then(|label| label.strip_suffix('"'))
        }) else {
            continue;
        };
        let shard = shard.parse::<u16>().map_err(|_| missing("shard"))?;
        let _added = shards.insert(shard);
        if let Some(position) = names.iter().position(|gauge| *gauge == name)
            && !seen[position].insert(shard)
        {
            return Err(missing(names[position]));
        }
    }
    if shards.is_empty() || shards.iter().copied().map(usize::from).ne(0..shards.len()) {
        return Err(missing("shard"));
    }
    for (name, actual) in names.into_iter().zip(seen) {
        if shards != actual {
            return Err(missing(name));
        }
    }
    Ok(())
}

/// `response` if it succeeded. An unfollowed redirect carries no answer.
fn answered(response: reqwest::Response) -> Result<reqwest::Response, ControlError> {
    let response = response.error_for_status().map_err(ControlError::from)?;
    let status = response.status();
    if !status.is_success() {
        return Err(ControlError::Evidence(ControlFailure::Http(
            Some(status.as_u16()),
            format!("unexpected HTTP status {status}"),
        )));
    }
    Ok(response)
}

impl From<&ClusterMembers> for MembersView {
    fn from(members: &ClusterMembers) -> Self {
        Self {
            revision: MembershipRevision(members.revision),
            configuration_epoch: members.observation.configuration_epoch,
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
        } else if matches!(error, IggyError::ClusterOriginRecoveryPending) {
            Self::OriginRecoveryPending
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
            Self::Uncertain(ControlFailure::Server(error.as_code(), error.to_string()))
        } else {
            Self::Refused(ControlFailure::Server(error.as_code(), error.to_string()))
        }
    }
}

impl From<reqwest::Error> for ControlFailure {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(
            error.status().map(|status| status.as_u16()),
            error.to_string(),
        )
    }
}

impl From<reqwest::Error> for ControlError {
    fn from(error: reqwest::Error) -> Self {
        Self::Evidence(ControlFailure::from(error))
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

#[cfg(any(test, feature = "simulator"))]
#[expect(
    missing_docs,
    reason = "fault injection controls are only built for simulator and unit tests"
)]
#[expect(
    clippy::expect_used,
    reason = "a poisoned fake deployment or a failed fault fixture must fail its test"
)]
/// Deterministic cluster control and process executor for controller fault tests.
pub mod fake;

#[cfg(test)]
mod endpoint_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;

    #[test]
    fn given_partial_or_duplicate_shard_coverage_when_surveying_should_refuse_it() {
        let mut metrics = String::new();
        for shard in [0, 1] {
            for gauge in [
                AWAITING_LOAD_GAUGE,
                STORAGE_RECOVERING_GAUGE,
                UNTRUSTED_LOG_GAUGE,
            ] {
                writeln!(metrics, "{gauge}{{shard=\"{shard}\"}} 0").unwrap();
            }
        }
        let slot = NodeSlot(2);
        verify_gauge_coverage(&metrics, slot).unwrap();
        let incomplete = metrics.replace("partitions_untrusted_log{shard=\"1\"} 0", "");
        assert!(verify_gauge_coverage(&incomplete, slot).is_err());
        metrics.push_str("partitions_untrusted_log{shard=\"1\"} 0\n");
        assert!(verify_gauge_coverage(&metrics, slot).is_err());
    }

    #[test]
    fn given_identical_cluster_names_when_a_second_endpoint_has_another_uid_should_refuse_it() {
        let control = SdkClusterControl::new(
            Vec::new(),
            Credentials::new(String::new(), String::new()),
            Duration::from_secs(1),
        )
        .unwrap();
        let identity = |uid: u128| ClusterIdentity {
            name: "same".to_owned(),
            geo_origin: None,
            cluster_uid: Some(uid.into()),
        };
        control.verify_identity(NodeSlot(0), &identity(10)).unwrap();
        assert_eq!(
            control.verify_identity(NodeSlot(1), &identity(20)),
            Err(ControlError::Evidence(ControlFailure::EndpointCluster(
                NodeSlot(1),
                10,
                20
            )))
        );
        control.verify_identity(NodeSlot(0), &identity(10)).unwrap();
    }
}
