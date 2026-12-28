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

//! Fake replicas over in-memory streams, for the tests of the links and the
//! driver.

#![expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::dial::test_support::{Accepted, ScriptedDialer};
use super::test_support::{
    DUPLEX_CAPACITY, LOCALHOST, read_request_header, refusal, refusal_in_view, reply,
};
use super::{Dialer, ReconnectPolicy, ReplicaLinks};
use crate::session_owner::SessionOwner;
use crate::tcp::tcp_client::TcpClient;
use futures::FutureExt;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, DELETE_CONSUMER_OFFSET_CODE,
    FETCH_MESSAGES_CODE, GET_CLUSTER_METADATA_CODE, GET_CONSUMER_OFFSET_CODE, GET_IPC_KEY_CODE,
    GET_PARTITION_EPOCH_ROUTE_CODE, GET_STATS_CODE, LOGIN_REGISTER_CODE, LOGOUT_USER_CODE,
    STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::consensus::{
    EvictionHeader, EvictionReason, HEADER_SIZE, NON_REPLICATED_CODE_RANGE, Operation,
    PrepareHeader, REJECTION_SECTION_LEN, ReplyHeader, RequestHeader, write_rejection_section,
};
use iggy_binary_protocol::requests::messages::FetchMessagesRequest;
use iggy_binary_protocol::requests::system::BindSessionRequest;
use iggy_binary_protocol::requests::users::LoginRegisterRequest;
use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
use iggy_binary_protocol::responses::streams::get_stream::TopicResponse;
use iggy_binary_protocol::responses::system::{ClusterMetadataResponse, ClusterNodeResponse};
use iggy_binary_protocol::responses::topics::{GetTopicResponse, PartitionResponse};
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{PartitionContext, WireDecode, WireEncode, WireName, WireOptions};
use iggy_common::{
    AutoLogin, ClientState, ClusterNodeRole, ClusterNodeStatus, Credentials, IggyError,
};
use secrecy::SecretString;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout};

pub const PORT: u16 = 8090;
pub const CLUSTER_NAME: &str = "fake";
pub const FIRST_SESSION: u64 = 100;
pub const INTERVAL: Duration = Duration::from_secs(1);
pub const REESTABLISH_AFTER: Duration = Duration::from_secs(5);
pub const TEST_BUDGET: Duration = Duration::from_secs(120);
/// The key of the shared memory link that every replica sends.
pub const IPC_KEY: &str = "0/00000000000000fa";
pub const IPC_CONNECTION_ID: u128 = 0x1234_5678_9abc_def0_fedc_ba98_7654_3210;
/// A request code that the fake replicas never answer.
pub const UNANSWERED_CODE: u32 = GET_STATS_CODE;
const USER_ID: u32 = 1;
/// The partition that a refused offset write names: the fake does not decode request bodies.
const REFUSED_PARTITION: u32 = 0;
const POLL_STEP: Duration = Duration::from_millis(10);

/// How a replica answers one scripted request.
#[derive(Debug, Clone)]
pub enum Answer {
    Body(Vec<u8>),
    /// Keeps the old operation live independently of its connection until released.
    GatedBody {
        release: Arc<Notify>,
        completed: Arc<AtomicBool>,
        body: Vec<u8>,
    },
    /// A refusal with the status of this error.
    Refuse(IggyError),
    /// A refusal with the status of this error from a replica in this view.
    RefuseInView(IggyError, u32),
    /// The reply of a committed metadata request at this commit.
    Commit(u64),
    CommitBody(u64, Vec<u8>),
    /// As `CommitBody`, sent this long after the request arrives.
    LateCommitBody(Duration, u64, Vec<u8>),
    CommitRejected(u64, IggyError),
    /// A refusal with `StaleClient` from a replica that replaced its client
    /// table. The session stays.
    Detached,
    Evict(EvictionReason),
    IncompatibleProtocol(u32),
    /// The connection ends once the request arrives.
    HangUp,
    Silence,
}

/// A request as a replica received it.
#[derive(Debug, Clone)]
pub struct Received {
    pub(crate) endpoint: String,
    pub(crate) header: RequestHeader,
    pub(crate) body: Vec<u8>,
}

/// Replicas that answer each request by a script, else by its code. The
/// cluster keeps one session: a Register starts a new one, a bind of any
/// other session fails with `Unauthenticated`, and a scripted refusal or
/// rejection with `StaleClient` ends it.
#[derive(Default)]
pub struct FakeCluster {
    pub(crate) protocol_version: std::sync::atomic::AtomicU32,
    pub(crate) nodes: Mutex<Vec<ClusterNodeResponse>>,
    /// Endpoints that refuse each dial.
    pub(crate) down: Mutex<HashSet<String>>,
    /// Endpoints that never finish a dial.
    pub(crate) silent: Mutex<HashSet<String>>,
    /// Endpoints that close the connection on a Register.
    pub(crate) hang_up_on_register: Mutex<HashSet<String>>,
    /// Names that a dial resolves to the endpoint of a replica, as DNS would.
    /// The dial counts under the name, and its requests under the replica.
    pub(crate) aliases: Mutex<HashMap<String, String>>,
    /// Usernames whose Register registers a session at once, but whose reply
    /// waits until the name leaves the set.
    pub(crate) held_registers: Mutex<HashSet<String>>,
    held_replies: Mutex<HashMap<u32, Vec<HeldReply>>>,
    pub(crate) reject_credentials: Mutex<bool>,
    /// When set, a second Register for another client id on a connection still
    /// bound to a live session evicts the connection with `SessionError`, as
    /// the real server does.
    pub(crate) reject_rebind_on_connection: AtomicBool,
    pub(crate) session: Mutex<Option<u64>>,
    /// The username of each client id that registered with a password. As on
    /// a server, a Register for another user under that client id ends in an
    /// eviction.
    registered_users: Mutex<HashMap<u128, String>>,
    /// The answer of every replica to a route lookup without a script.
    pub(crate) route: Mutex<Option<PartitionEpochRouteResponse>>,
    /// The owner of every group partition, set by [`Self::install_owner`].
    owner: Mutex<Option<PartitionContext>>,
    /// Answers by endpoint and code, used before the answer by code.
    script: Mutex<HashMap<(String, u32), VecDeque<Answer>>>,
    registered: AtomicU64,
    received: Mutex<Vec<(u32, Received)>>,
    pub(crate) dials: Mutex<Vec<(String, Instant)>>,
    connections: Mutex<Vec<(String, AbortHandle)>>,
    open_dials: AtomicUsize,
    pub(crate) max_open_dials: AtomicUsize,
    pub(crate) cut_dials: Mutex<Vec<Duration>>,
}

struct HeldReply {
    sender: flume::Sender<Vec<u8>>,
    frame: Vec<u8>,
}

impl FakeCluster {
    pub(crate) fn hold(&self, code: u32) {
        assert!(
            self.held_replies
                .lock()
                .unwrap()
                .insert(code, Vec::new())
                .is_none()
        );
    }

    pub(crate) fn release(&self, code: u32) {
        let replies = self.held_replies.lock().unwrap().remove(&code).unwrap();
        for reply in replies {
            reply.sender.send(reply.frame).unwrap();
        }
    }

    pub(crate) fn release_latest(&self, code: u32) {
        let reply = self
            .held_replies
            .lock()
            .unwrap()
            .get_mut(&code)
            .unwrap()
            .pop()
            .unwrap();
        reply.sender.send(reply.frame).unwrap();
    }

    /// `count` replicas, the first one the metadata primary.
    pub(crate) fn new(count: u8) -> Arc<Self> {
        let cluster = Self::default();
        cluster.protocol_version.store(
            iggy_binary_protocol::IGGY_PROTOCOL_VERSION,
            Ordering::Release,
        );
        *cluster.nodes.lock().unwrap() = (0..count)
            .map(|id| node(id, &ip(id), PORT, id == 0))
            .collect();
        Arc::new(cluster)
    }

    pub(crate) fn dialer(self: &Arc<Self>) -> Dialer {
        let cluster = Arc::clone(self);
        Dialer::Scripted(ScriptedDialer::new(move |endpoint: &str| {
            Arc::clone(&cluster).accept(endpoint.to_owned()).boxed()
        }))
    }

    /// Queues `answers` for the next requests of `code` to `endpoint`.
    pub(crate) fn script(
        &self,
        endpoint: &str,
        code: u32,
        answers: impl IntoIterator<Item = Answer>,
    ) {
        self.script
            .lock()
            .unwrap()
            .entry((endpoint.to_owned(), code))
            .or_default()
            .extend(answers);
    }

    /// Drops the answers that [`Self::script`] queued and no request took.
    pub(crate) fn unscript(&self, endpoint: &str, code: u32) {
        let _: Option<VecDeque<Answer>> = self
            .script
            .lock()
            .unwrap()
            .remove(&(endpoint.to_owned(), code));
    }

    /// Installs the owner of every group partition: its history, generation and installation op.
    pub(crate) fn install_owner(&self, owner: PartitionContext) {
        *self.owner.lock().unwrap() = Some(owner);
    }

    /// The rule of a server for an offset write: it names the history of the installed owner,
    /// and owner 0 binds to that owner only under a metadata op at or after its installation.
    fn binds_owner(&self, request: &RequestHeader) -> bool {
        self.owner.lock().unwrap().is_none_or(|owner| {
            request.partition_incarnation == owner.incarnation
                && match request.owner_generation {
                    0 => owner.metadata_op <= request.minimum_metadata_op,
                    generation => generation == owner.owner_generation,
                }
        })
    }

    /// Makes `id` the metadata primary of the roster that the replicas send.
    pub(crate) fn elect(&self, id: u8) {
        for node in self.nodes.lock().unwrap().iter_mut() {
            let role = if node.replica_id == id {
                ClusterNodeRole::Leader
            } else {
                ClusterNodeRole::Follower
            };
            node.role = role as u8;
        }
    }

    /// Every request of `code`, in arrival order.
    pub(crate) fn received(&self, code: u32) -> Vec<Received> {
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter(|(received, _)| *received == code)
            .map(|(_, request)| request.clone())
            .collect()
    }

    /// Ends every connection to `endpoint`, as a replica restart does.
    pub(crate) fn drop_connections(&self, endpoint: &str) {
        self.connections.lock().unwrap().retain(|(to, served)| {
            let dropped = to == endpoint;
            if dropped {
                served.abort();
            }
            !dropped
        });
    }

    pub(crate) fn open_connections(&self, endpoint: &str) -> usize {
        self.connections
            .lock()
            .unwrap()
            .iter()
            .filter(|(to, served)| to == endpoint && !served.is_finished())
            .count()
    }

    pub(crate) fn codes(&self, endpoint: &str) -> Vec<u32> {
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, request)| request.endpoint == endpoint)
            .map(|(code, _)| *code)
            .collect()
    }

    pub(crate) fn count(&self, code: u32) -> usize {
        self.received(code).len()
    }

    pub(crate) fn dials_to(&self, endpoint: &str) -> Vec<Instant> {
        self.dials
            .lock()
            .unwrap()
            .iter()
            .filter(|(to, _)| to == endpoint)
            .map(|(_, at)| *at)
            .collect()
    }

    async fn accept(self: Arc<Self>, dialed: String) -> Result<Accepted, IggyError> {
        self.dials
            .lock()
            .unwrap()
            .push((dialed.clone(), Instant::now()));
        let endpoint = self
            .aliases
            .lock()
            .unwrap()
            .get(&dialed)
            .cloned()
            .unwrap_or(dialed);
        let peer = endpoint.parse().unwrap_or(LOCALHOST);
        if self.silent.lock().unwrap().contains(&endpoint) {
            let _open = OpenDial::new(&self);
            return std::future::pending().await;
        }
        if self.down.lock().unwrap().contains(&endpoint) {
            return Err(IggyError::CannotEstablishConnection);
        }
        let (client, server) = tokio::io::duplex(DUPLEX_CAPACITY);
        let serving = tokio::spawn(Arc::clone(&self).serve(endpoint.clone(), server));
        self.connections
            .lock()
            .unwrap()
            .push((endpoint, serving.abort_handle()));
        Ok((client, peer))
    }

    async fn serve(self: Arc<Self>, endpoint: String, stream: DuplexStream) {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let (replies, responses) = flume::unbounded::<Vec<u8>>();
        let receive = async move {
            let mut bound_client: Option<(u128, u64)> = None;
            let mut header = [0; HEADER_SIZE];
            while reader.read_exact(&mut header).await.is_ok() {
                let request = read_request_header(&header);
                let mut body = vec![0; request.size as usize - HEADER_SIZE];
                if reader.read_exact(&mut body).await.is_err() {
                    return;
                }
                let code = request_code(&request);
                let (username, answer) =
                    self.receive_request(&endpoint, &request, code, body, &mut bound_client);
                let frame = match answer {
                    Answer::Body(body) => reply(request.request, &body),
                    Answer::GatedBody {
                        release,
                        completed,
                        body,
                    } => {
                        let replies = replies.clone();
                        tokio::spawn(async move {
                            release.notified().await;
                            completed.store(true, Ordering::SeqCst);
                            let _ = replies.send(reply(request.request, &body));
                        });
                        continue;
                    }
                    Answer::Refuse(error) => refusal(request.request, &error),
                    Answer::RefuseInView(error, view) => {
                        refusal_in_view(request.request, &error, view)
                    }
                    Answer::Detached => refusal(request.request, &IggyError::StaleClient),
                    Answer::Commit(commit) => committed(&request, commit, None, &[]),
                    Answer::CommitBody(commit, body) => committed(&request, commit, None, &body),
                    Answer::LateCommitBody(delay, commit, body) => {
                        let replies = replies.clone();
                        tokio::spawn(async move {
                            sleep(delay).await;
                            let _ = replies.send(committed(&request, commit, None, &body));
                        });
                        continue;
                    }
                    Answer::CommitRejected(commit, error) => {
                        committed(&request, commit, Some(&error), &[])
                    }
                    Answer::Evict(reason) => {
                        let header = EvictionHeader::new(0, 0, 0, request.client, reason);
                        let _ = replies.send(bytemuck::bytes_of(&header).to_vec());
                        return;
                    }
                    Answer::IncompatibleProtocol(version) => {
                        let header = EvictionHeader::incompatible_protocol(
                            0,
                            0,
                            0,
                            request.client,
                            version,
                            iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN,
                        );
                        let _ = replies.send(bytemuck::bytes_of(&header).to_vec());
                        return;
                    }
                    Answer::HangUp => return,
                    Answer::Silence => continue,
                };
                while username
                    .as_ref()
                    .is_some_and(|username| self.held_registers.lock().unwrap().contains(username))
                {
                    sleep(POLL_STEP).await;
                }
                if let Some(held) = self.held_replies.lock().unwrap().get_mut(&code) {
                    held.push(HeldReply {
                        sender: replies.clone(),
                        frame,
                    });
                } else if replies.send(frame).is_err() {
                    return;
                }
            }
        };
        let send = async move {
            while let Ok(frame) = responses.recv_async().await {
                if writer.write_all(&frame).await.is_err() {
                    return;
                }
            }
        };
        tokio::join!(receive, send);
    }

    fn receive_request(
        &self,
        endpoint: &str,
        request: &RequestHeader,
        code: u32,
        body: Vec<u8>,
        bound_client: &mut Option<(u128, u64)>,
    ) -> (Option<String>, Answer) {
        let binding_session = (code == BIND_SESSION_CODE)
            .then(|| BindSessionRequest::decode_from(&body).ok())
            .flatten()
            .map(|bind| bind.identity.session);
        let version = self.protocol_version.load(Ordering::Acquire);
        let incompatible = matches!(code, LOGIN_REGISTER_CODE | BIND_SESSION_CODE)
            && iggy_binary_protocol::ClientVersionInfo::decode(&body).is_ok_and(|(info, _)| {
                info.protocol_version & !iggy_binary_protocol::ROUTES_BY_EPOCH > version
            });
        let username = register_username(code, &body);
        // The server refuses a fetch that does not validate, for example a fetch from a
        // start other than an offset or `Next`.
        let invalid =
            code == FETCH_MESSAGES_CODE && FetchMessagesRequest::decode_from(&body).is_err();
        self.received.lock().unwrap().push((
            code,
            Received {
                endpoint: endpoint.to_owned(),
                header: *request,
                body,
            },
        ));
        let answer = if incompatible && code == LOGIN_REGISTER_CODE {
            Answer::IncompatibleProtocol(version)
        } else if incompatible {
            Answer::Refuse(IggyError::IncompatibleProtocolVersion(0, 0, 0))
        } else if invalid {
            Answer::Refuse(IggyError::InvalidCommand)
        } else {
            self.answer(
                endpoint,
                request,
                code,
                username.as_deref(),
                binding_session,
                bound_client,
            )
        };
        (username, answer)
    }

    fn answer(
        &self,
        endpoint: &str,
        request: &RequestHeader,
        code: u32,
        username: Option<&str>,
        binding_session: Option<u64>,
        bound_client: &mut Option<(u128, u64)>,
    ) -> Answer {
        let scripted = self
            .script
            .lock()
            .unwrap()
            .get_mut(&(endpoint.to_owned(), code))
            .and_then(VecDeque::pop_front);
        let mut session = self.session.lock().unwrap();
        if let Some(answer) = scripted {
            if let Answer::Refuse(IggyError::StaleClient)
            | Answer::CommitRejected(_, IggyError::StaleClient) = answer
            {
                *session = None;
            }
            return answer;
        }
        match code {
            LOGIN_REGISTER_CODE if self.hang_up_on_register.lock().unwrap().contains(endpoint) => {
                Answer::HangUp
            }
            LOGIN_REGISTER_CODE if *self.reject_credentials.lock().unwrap() => {
                Answer::Refuse(IggyError::InvalidCredentials)
            }
            LOGIN_REGISTER_CODE
                if self.reject_rebind_on_connection.load(Ordering::Acquire)
                    && bound_client.is_some_and(|(client, sid)| {
                        client != request.client && *session == Some(sid)
                    }) =>
            {
                Answer::Evict(EvictionReason::SessionError)
            }
            LOGIN_REGISTER_CODE if self.registered_to_another_user(request.client, username) => {
                Answer::Evict(EvictionReason::SessionError)
            }
            LOGIN_REGISTER_CODE => {
                let registered = FIRST_SESSION + self.registered.fetch_add(1, Ordering::SeqCst);
                *session = Some(registered);
                *bound_client = Some((request.client, registered));
                if let Some(username) = username {
                    self.registered_users
                        .lock()
                        .unwrap()
                        .insert(request.client, username.to_owned());
                }
                Answer::Body(binding(
                    registered,
                    self.protocol_version.load(Ordering::Acquire),
                ))
            }
            LOGOUT_USER_CODE => {
                *bound_client = None;
                Answer::Body(Vec::new())
            }
            BIND_SESSION_CODE if binding_session.is_some() && *session == binding_session => {
                let sid = binding_session.unwrap();
                *bound_client = Some((request.client, sid));
                Answer::Body(binding(sid, self.protocol_version.load(Ordering::Acquire)))
            }
            BIND_SESSION_CODE => Answer::Refuse(IggyError::Unauthenticated),
            GET_CLUSTER_METADATA_CODE => Answer::Body(self.roster()),
            GET_IPC_KEY_CODE => {
                Answer::Body(format!("{IPC_KEY}:{IPC_CONNECTION_ID:032x}").into_bytes())
            }
            GET_PARTITION_EPOCH_ROUTE_CODE => {
                let route = *self.route.lock().unwrap();
                route.map_or_else(
                    || Answer::Refuse(IggyError::TransientNotAccepted),
                    |route| Answer::Body(route.to_bytes().to_vec()),
                )
            }
            // No partition has the history 0, and a server checks the history first.
            STORE_CONSUMER_OFFSET_CODE | DELETE_CONSUMER_OFFSET_CODE | GET_CONSUMER_OFFSET_CODE
                if request.partition_incarnation == 0 =>
            {
                Answer::Refuse(IggyError::HistoryUnavailable)
            }
            STORE_CONSUMER_OFFSET_CODE | DELETE_CONSUMER_OFFSET_CODE
                if !self.binds_owner(request) =>
            {
                Answer::Refuse(IggyError::ConsumerGroupPartitionNotOwned(
                    request.client,
                    REFUSED_PARTITION,
                ))
            }
            // The server answers the cancelled request, never the cancel.
            UNANSWERED_CODE | CANCEL_DEFERRED_REQUEST_CODE => Answer::Silence,
            FETCH_MESSAGES_CODE => Answer::Body(0_u32.to_le_bytes().to_vec()),
            _ if !matches!(
                request.operation,
                Operation::NonReplicated | Operation::Logout
            ) =>
            {
                Answer::Commit(1)
            }
            _ => Answer::Body(Vec::new()),
        }
    }

    fn registered_to_another_user(&self, client: u128, username: Option<&str>) -> bool {
        username.is_some_and(|username| {
            self.registered_users
                .lock()
                .unwrap()
                .get(&client)
                .is_some_and(|registered| registered != username)
        })
    }

    /// The body of the roster that the replicas send.
    pub(crate) fn roster(&self) -> Vec<u8> {
        ClusterMetadataResponse {
            name: CLUSTER_NAME.to_owned(),
            nodes: self.nodes.lock().unwrap().clone(),
        }
        .to_bytes()
        .to_vec()
    }
}

/// A dial that has not finished, counted while it lasts.
struct OpenDial {
    cluster: Arc<FakeCluster>,
    started: Instant,
}

impl OpenDial {
    fn new(cluster: &Arc<FakeCluster>) -> Self {
        let open = cluster.open_dials.fetch_add(1, Ordering::SeqCst) + 1;
        cluster.max_open_dials.fetch_max(open, Ordering::SeqCst);
        Self {
            cluster: Arc::clone(cluster),
            started: Instant::now(),
        }
    }
}

impl Drop for OpenDial {
    fn drop(&mut self) {
        self.cluster.open_dials.fetch_sub(1, Ordering::SeqCst);
        self.cluster
            .cut_dials
            .lock()
            .unwrap()
            .push(self.started.elapsed());
    }
}

pub fn topic_body(partitions_count: u32) -> Vec<u8> {
    GetTopicResponse {
        topic: TopicResponse {
            id: 1,
            created_at: 0,
            partitions_count,
            size_bytes: 0,
            messages_count: 0,
            name: WireName::new("topic").unwrap(),
            options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
        partitions: (0..partitions_count)
            .map(|id| PartitionResponse {
                id,
                created_at: 0,
                segments_count: 0,
                current_offset: 0,
                size_bytes: 0,
                messages_count: 0,
                context: PartitionContext {
                    incarnation: 7,
                    owner_generation: 0,
                    metadata_op: 11,
                },
                members: vec![0],
                in_sync_members: vec![0],
            })
            .collect(),
    }
    .to_bytes()
    .to_vec()
}

pub fn ip(id: u8) -> String {
    format!("10.0.0.{}", u16::from(id) + 1)
}

pub fn endpoint(id: u8) -> String {
    format!("{}:{PORT}", ip(id))
}

pub fn node(id: u8, ip: &str, tcp_port: u16, leader: bool) -> ClusterNodeResponse {
    let role = if leader {
        ClusterNodeRole::Leader
    } else {
        ClusterNodeRole::Follower
    };
    ClusterNodeResponse {
        replica_id: id,
        name: format!("node-{id}"),
        ip: ip.to_owned(),
        tcp_port,
        quic_port: 0,
        http_port: 0,
        websocket_port: 0,
        role: role as u8,
        status: ClusterNodeStatus::Healthy as u8,
    }
}

pub fn policy() -> ReconnectPolicy {
    ReconnectPolicy {
        enabled: true,
        max_retries: None,
        interval: INTERVAL,
        reestablish_after: REESTABLISH_AFTER,
    }
}

pub fn links(
    cluster: &Arc<FakeCluster>,
    configured: &str,
    policy: ReconnectPolicy,
) -> ReplicaLinks {
    let credentials = Credentials::UsernamePassword("iggy".to_owned(), SecretString::from("iggy"));
    let session = Arc::new(SessionOwner::new(AutoLogin::Enabled(credentials)));
    ReplicaLinks::new(cluster.dialer(), configured.to_owned(), policy, session)
}

/// A client that never connects but owes a sign-in, so each request waits for a session until its
/// deadline and sends nothing.
pub fn stalled_client(cluster: &Arc<FakeCluster>) -> TcpClient {
    let client = TcpClient::from_links(links(cluster, &endpoint(0), policy()));
    let session = client.driver.session();
    session.reset_if_fence(session.fence(), true).unwrap();
    // A disconnected client refuses `Authenticated` until a connect starts.
    client.driver.links().set_state(ClientState::Connecting);
    client.driver.links().set_state(ClientState::Authenticated);
    client
}

/// Connects, and waits until `count` slots serve the session.
pub async fn connected(cluster: &Arc<FakeCluster>, count: usize) -> ReplicaLinks {
    connected_with(cluster, count, policy()).await
}

/// Connects under `policy`, and waits until `count` slots serve the session.
pub async fn connected_with(
    cluster: &Arc<FakeCluster>,
    count: usize,
    policy: ReconnectPolicy,
) -> ReplicaLinks {
    let links = links(cluster, &endpoint(0), policy);
    links.connect().await.unwrap();
    eventually("every slot is ready", || {
        links.ready_replicas().len() == count
    })
    .await;
    links
}

pub async fn eventually(what: &str, condition: impl Fn() -> bool + Send + Sync) {
    let waited = timeout(TEST_BUDGET, async {
        while !condition() {
            sleep(POLL_STEP).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{what}");
}

fn binding(session: u64, server_protocol_version: u32) -> Vec<u8> {
    LoginRegisterResponse {
        user_id: USER_ID,
        session,
        server_protocol_version,
        server_version: WireName::new("fake").unwrap(),
    }
    .to_bytes()
    .to_vec()
}

/// The username of a Register with a password.
fn register_username(code: u32, body: &[u8]) -> Option<String> {
    if code != LOGIN_REGISTER_CODE {
        return None;
    }
    LoginRegisterRequest::decode_from(body)
        .ok()
        .map(|request| request.username.as_str().to_owned())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "every `Operation` of the protocol but these three maps through `to_command_code`"
)]
fn request_code(request: &RequestHeader) -> u32 {
    match request.operation {
        Operation::Register => LOGIN_REGISTER_CODE,
        Operation::Logout => LOGOUT_USER_CODE,
        Operation::NonReplicated => u32::from_le_bytes(
            request.reserved[NON_REPLICATED_CODE_RANGE]
                .try_into()
                .unwrap(),
        ),
        operation => operation.to_command_code().unwrap_or_default(),
    }
}

/// The reply of a committed request at `commit`. A metadata reply raises the
/// metadata watermark of the client.
fn committed(
    request: &RequestHeader,
    commit: u64,
    rejection: Option<&IggyError>,
    payload: &[u8],
) -> Vec<u8> {
    // An empty result section: no error, then the payload.
    let mut body = rejection.map_or_else(
        || {
            if request.operation.is_result_framed() {
                0_u32.to_le_bytes().to_vec()
            } else {
                Vec::new()
            }
        },
        |error| {
            assert!(request.operation.is_result_framed());
            let mut body = vec![0; REJECTION_SECTION_LEN];
            write_rejection_section(&mut body, error.as_code());
            body
        },
    );
    body.extend_from_slice(payload);
    let prepare = PrepareHeader {
        operation: request.operation,
        client: request.client,
        request: request.request,
        request_checksum: request.request_checksum,
        partition_incarnation: request.partition_incarnation,
        op: commit,
        ..Default::default()
    };
    let header =
        ReplyHeader::from_prepare(&prepare, u32::try_from(HEADER_SIZE + body.len()).unwrap());
    let mut frame = bytemuck::bytes_of(&header).to_vec();
    frame.extend_from_slice(&body);
    frame
}
