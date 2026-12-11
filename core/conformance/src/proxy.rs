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

//! The fault proxy between an SDK client and the server.
//!
//! Each client entity that a test routes through the proxy gets a listener of
//! its own, so every frame on it belongs to that client. The proxy splits the
//! byte stream at the 256-byte consensus headers, forwards each frame
//! unchanged, applies the `fail_frames` rules of the client and records every
//! frame for `expect_frames`. Frames keep their bytes, so checksums stay valid.

use crate::format::Direction;
use crate::sync::Unpoisoned;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, LOGIN_REGISTER_CODE, LOGOUT_USER_CODE,
    command_name,
};
use iggy_binary_protocol::{
    Command, GenericHeader, HEADER_SIZE, Operation, ReplyHeader, RequestHeader, read_size_field,
    result_code, result_section_len, routes_by_epoch,
};
use serde::{Deserialize, Serialize, Serializer};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Above the largest frame that an SDK sends, so that garbage cannot make
/// the proxy allocate without bound.
const MAX_FRAME_SIZE: usize = 256 * 1024 * 1024;

/// The pause after a failed accept, so that a lasting error such as `EMFILE`
/// does not spin a core.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// The order in which the proxy read each frame, over every listener, so that
/// the frames of several listeners merge into one list.
static FRAME_ORDER: AtomicU64 = AtomicU64::new(0);

/// Frames of keep-alive traffic, which `expect_frames` leaves out by default.
const PING_COMMANDS: [&str; 3] = ["ping", "ping_client", "pong_client"];

/// What a rule does to the frame that it matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// The server never sees the request. The connection stays open.
    DropRequest,
    /// The server applies the request, and the reply never arrives.
    DropReply,
    /// The proxy closes the connection instead of forwarding the frame.
    CloseBeforeForward,
    /// The proxy forwards the frame, then closes the connection.
    CloseAfterForward,
    /// The proxy holds the frame for `delay_ms`, then forwards it.
    Delay,
}

/// What happened to a recorded frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Forwarded,
    Dropped,
    Delayed,
    ClosedBefore,
    ClosedAfter,
}

/// One recorded frame, in the form that `expect_frames` matches.
#[derive(Debug, Clone, Serialize)]
pub struct Frame {
    /// The client or the cluster node whose listener read the frame.
    pub listener: String,
    /// The proxy's number of the TCP connection on its listener, from 1.
    pub connection: u64,
    pub direction: Direction,
    /// The protocol command name, such as `consumer_group.join`, or the
    /// consensus command for a frame that carries no request, such as
    /// `ping_client`.
    pub command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<u32>,
    /// The request number, which a reply repeats.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<u64>,
    /// The client id as decimal text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<u64>,
    /// The status in the header of a reply: zero, or the code of an error
    /// before the commit. Zero alone does not prove a commit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<u32>,
    /// The code in the result section of a reply to a metadata or
    /// consumer-offset operation, or of a non-empty `Register` reply.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<ResultCode>,
    /// For a reply, whether its header marks a final committed result.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed: Option<bool>,
    /// For a `Register` or `BindSession` request, the raw `protocol_version` u32
    /// from the leading `ClientVersionInfo` prefix, including capability bits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_version: Option<u32>,
    /// For a `Register` or `BindSession` request, whether bit 30 (`ROUTES_BY_EPOCH`)
    /// is set in `client_version`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub routes_by_epoch: Option<bool>,
    pub size: u32,
    /// Milliseconds since the listener started.
    pub at_ms: u64,
    pub outcome: Outcome,
    /// The place of the frame in the order of every listener.
    #[serde(skip)]
    pub order: u64,
}

impl Frame {
    #[must_use]
    pub fn is_ping(&self) -> bool {
        PING_COMMANDS.contains(&self.command.as_str())
    }
}

/// The result section of a reply: its leading code, or `invalid` for a
/// section that the operation needs and the reply lacks or garbles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultCode {
    Code(u32),
    Invalid,
}

impl Serialize for ResultCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Code(code) => serializer.serialize_u32(*code),
            Self::Invalid => serializer.serialize_str("invalid"),
        }
    }
}

/// The result section of a reply with `status` and `body` to `operation`, as
/// the SDK decodes it (`decode_result` in `core/sdk/src/vsr.rs`). A nonzero
/// status carries an empty body, and an empty `Register` body is a sign-in
/// failure without a section.
#[must_use]
pub fn reply_result(operation: Operation, status: u32, body: &[u8]) -> Option<ResultCode> {
    let framed =
        operation.is_result_framed() || (operation == Operation::Register && !body.is_empty());
    if status != 0 || !framed {
        return None;
    }
    Some(match (result_section_len(body), result_code(body)) {
        (Some(_), Some(code)) => ResultCode::Code(code),
        _ => ResultCode::Invalid,
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailFramesArgs {
    pub client: String,
    #[serde(rename = "match", default)]
    pub frame: FrameMatch,
    /// Matching frames that pass before the rule applies.
    #[serde(default)]
    pub skip: u32,
    /// Matching frames that the rule applies to.
    #[serde(default = "one")]
    pub times: u32,
    pub action: Action,
    pub delay_ms: Option<u64>,
}

impl FailFramesArgs {
    /// Refuses a rule that contradicts itself, so that a test file with one
    /// fails the load.
    ///
    /// # Errors
    ///
    /// Returns the contradiction.
    pub fn validate(&self) -> Result<(), ProxyError> {
        let implied = self.action.direction();
        if let (Some(implied), Some(direction)) = (implied, self.frame.direction)
            && implied != direction
        {
            return Err(ProxyError::Direction {
                action: self.action,
                direction,
            });
        }
        if (self.action == Action::Delay) != self.delay_ms.is_some() {
            return Err(ProxyError::DelayMs);
        }
        if self.frame.committed.is_some()
            && self.frame.direction.or(implied) != Some(Direction::Reply)
        {
            return Err(ProxyError::CommittedRequest);
        }
        Ok(())
    }
}

/// The frames that a rule changes. A field that the match leaves out matches
/// every frame.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrameMatch {
    pub direction: Option<Direction>,
    pub command: Option<String>,
    pub code: Option<u32>,
    /// Whether a reply marks a committed result, so a rule can lose only the
    /// reply after a commit, and not a rejection before it.
    pub committed: Option<bool>,
}

/// A proxy call that cannot apply.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProxyError {
    #[error("{0:?} does not go through the proxy")]
    NoListener(String),
    #[error("{action:?} cannot change {direction:?} frames")]
    Direction {
        action: Action,
        direction: Direction,
    },
    #[error("delay_ms goes with the delay action, and only with it")]
    DelayMs,
    #[error("committed matches replies only")]
    CommittedRequest,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefuseConnectionsArgs {
    pub client: String,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientArgs {
    pub client: String,
}

const fn one() -> u32 {
    1
}

impl Action {
    /// The direction of the frames that the action can change.
    #[must_use]
    pub const fn direction(self) -> Option<Direction> {
        match self {
            Self::DropRequest => Some(Direction::Request),
            Self::DropReply => Some(Direction::Reply),
            Self::CloseBeforeForward | Self::CloseAfterForward | Self::Delay => None,
        }
    }
}

/// The listeners of one test, or of the cluster nodes for a whole run. Each
/// listener closes with the hub.
#[derive(Default)]
pub struct ProxyHub {
    listeners: HashMap<String, Listener>,
}

impl Drop for ProxyHub {
    fn drop(&mut self) {
        self.close_all();
    }
}

struct Listener {
    state: Arc<ListenerState>,
    accept: JoinHandle<()>,
}

struct ListenerState {
    /// The client or the cluster node of the listener.
    key: String,
    upstream: String,
    /// The local address that the proxy dials the upstream from, so that a
    /// cluster node hands the proxy the address of its listener.
    source: Option<IpAddr>,
    started: Mutex<Instant>,
    /// Moves on at each reset, which drops the frames that `delay` holds.
    epoch: watch::Sender<u64>,
    rules: Mutex<Vec<Rule>>,
    frames: Mutex<Vec<Frame>>,
    connections: AtomicU64,
    refuse_until: Mutex<Option<Instant>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

struct Rule {
    args: FailFramesArgs,
    matched: u32,
    applied: u32,
}

impl ProxyHub {
    /// Opens a listener for `client` that forwards to `upstream`, and returns
    /// the address that the client dials.
    ///
    /// # Errors
    ///
    /// Fails when no local port is free.
    pub async fn listen(&mut self, client: &str, upstream: &str) -> io::Result<String> {
        self.listen_at(client, "127.0.0.1:0", upstream, None).await
    }

    /// Opens a listener at a fixed address, such as the address that a cluster
    /// node advertises to clients, and dials the upstream from `source`.
    ///
    /// # Errors
    ///
    /// Fails when the address is taken.
    pub async fn listen_at(
        &mut self,
        key: &str,
        bind: &str,
        upstream: &str,
        source: Option<IpAddr>,
    ) -> io::Result<String> {
        let socket = TcpListener::bind(bind).await?;
        let address = socket.local_addr()?.to_string();
        let state = Arc::new(ListenerState {
            key: key.to_owned(),
            upstream: upstream.to_owned(),
            source,
            started: Mutex::new(Instant::now()),
            epoch: watch::Sender::new(0),
            rules: Mutex::default(),
            frames: Mutex::default(),
            connections: AtomicU64::new(0),
            refuse_until: Mutex::default(),
            tasks: Mutex::default(),
        });
        let accept = tokio::spawn(accept_loop(socket, Arc::clone(&state)));
        if let Some(previous) = self
            .listeners
            .insert(key.to_owned(), Listener { state, accept })
        {
            previous.close();
        }
        Ok(address)
    }

    /// Forgets the rules and the recorded frames of every listener, drops the
    /// frames that `delay` holds, and restarts the connection count and the
    /// clock. The listeners and their connections stay open.
    pub fn reset(&self) {
        for listener in self.listeners.values() {
            let state = &listener.state;
            state.rules.locked().clear();
            state.frames.locked().clear();
            *state.refuse_until.locked() = None;
            state.connections.store(0, Ordering::Relaxed);
            *state.started.locked() = Instant::now();
            state.epoch.send_modify(|epoch| *epoch += 1);
        }
    }

    /// Whether the hub has no listener, as the node listeners of a run
    /// without `--cluster-proxy-host`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.listeners.is_empty()
    }

    /// # Errors
    ///
    /// Fails for a client without a listener, or a rule that contradicts
    /// itself.
    pub fn fail_frames(&self, args: FailFramesArgs) -> Result<(), ProxyError> {
        args.validate()?;
        let state = self.state(&args.client)?;
        state.rules.locked().push(Rule {
            args,
            matched: 0,
            applied: 0,
        });
        Ok(())
    }

    /// # Errors
    ///
    /// Fails for a client without a listener.
    pub fn refuse_connections(&self, args: &RefuseConnectionsArgs) -> Result<(), ProxyError> {
        let state = self.state(&args.client)?;
        *state.refuse_until.locked() =
            Some(Instant::now() + Duration::from_millis(args.duration_ms));
        Ok(())
    }

    /// # Errors
    ///
    /// Fails for a client without a listener.
    pub fn clear_rules(&self, client: &str) -> Result<(), ProxyError> {
        let state = self.state(client)?;
        state.rules.locked().clear();
        *state.refuse_until.locked() = None;
        Ok(())
    }

    /// The frames of `client`, in the order in which the proxy read them.
    ///
    /// # Errors
    ///
    /// Fails for a client without a listener.
    pub fn frames(&self, client: &str) -> Result<Vec<Frame>, ProxyError> {
        Ok(self.state(client)?.frames.locked().clone())
    }

    /// Closes every listener and every connection.
    pub fn close_all(&mut self) {
        for (_, listener) in self.listeners.drain() {
            listener.close();
        }
    }

    fn state(&self, client: &str) -> Result<&Arc<ListenerState>, ProxyError> {
        self.listeners
            .get(client)
            .map(|listener| &listener.state)
            .ok_or_else(|| ProxyError::NoListener(client.to_owned()))
    }
}

impl Listener {
    fn close(self) {
        self.accept.abort();
        for task in self.state.tasks.locked().drain(..) {
            task.abort();
        }
    }
}

impl ListenerState {
    /// The action of the first rule that applies to `frame`, which also
    /// counts the frame for each rule that it matches.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the rules stay locked for one pass, and the guard drops right after the loop"
    )]
    fn action(&self, frame: &Frame) -> Option<(Action, Option<u64>)> {
        let mut rules = self.rules.locked();
        for rule in rules.iter_mut() {
            if !rule.matches(frame) {
                continue;
            }
            rule.matched += 1;
            if rule.matched > rule.args.skip && rule.applied < rule.args.times {
                rule.applied += 1;
                return Some((rule.args.action, rule.args.delay_ms));
            }
        }
        None
    }

    fn refusing(&self) -> bool {
        self.refuse_until
            .locked()
            .is_some_and(|until| Instant::now() < until)
    }
}

impl Rule {
    fn matches(&self, frame: &Frame) -> bool {
        let FrameMatch {
            direction,
            command,
            code,
            committed,
        } = &self.args.frame;
        direction
            .or(self.args.action.direction())
            .is_none_or(|direction| direction == frame.direction)
            && command
                .as_ref()
                .is_none_or(|command| *command == frame.command)
            && code.is_none_or(|code| Some(code) == frame.code)
            && committed.is_none_or(|committed| Some(committed) == frame.committed)
    }
}

async fn accept_loop(socket: TcpListener, state: Arc<ListenerState>) {
    loop {
        let client = match socket.accept().await {
            Ok((client, _)) => client,
            Err(error) => {
                tracing::warn!("The proxy cannot accept: {error}");
                tokio::time::sleep(ACCEPT_RETRY).await;
                continue;
            }
        };
        if state.refusing() {
            drop(client);
            continue;
        }
        let connection = state.connections.fetch_add(1, Ordering::Relaxed) + 1;
        let task = tokio::spawn(serve(client, connection, Arc::clone(&state)));
        let mut tasks = state.tasks.locked();
        tasks.retain(|pending| !pending.is_finished());
        tasks.push(task);
    }
}

async fn serve(client: TcpStream, connection: u64, state: Arc<ListenerState>) {
    let server = match dial(&state.upstream, state.source).await {
        Ok(server) => server,
        Err(error) => {
            tracing::warn!("The proxy cannot reach {}: {error}", state.upstream);
            return;
        }
    };
    // Both sockets get the option, also when the first one refuses it.
    let client_nodelay = client.set_nodelay(true);
    let server_nodelay = server.set_nodelay(true);
    if let Err(error) = client_nodelay.and(server_nodelay) {
        tracing::warn!("The proxy cannot set TCP_NODELAY: {error}");
    }
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    let (close, closed) = watch::channel(false);
    let link = Link {
        connection,
        state,
        requests: Arc::default(),
        close,
    };
    let upstream = pump(
        &link,
        Direction::Request,
        client_read,
        server_write,
        closed.clone(),
    );
    let downstream = pump(&link, Direction::Reply, server_read, client_write, closed);
    // The first side to end tears the connection down, as a lost network
    // link does.
    tokio::select! {
        result = upstream => log_end(result),
        result = downstream => log_end(result),
    }
}

async fn dial(upstream: &str, source: Option<IpAddr>) -> io::Result<TcpStream> {
    let Some(source) = source else {
        return TcpStream::connect(upstream).await;
    };
    let address = tokio::net::lookup_host(upstream)
        .await?
        .find(|address| address.is_ipv4() == source.is_ipv4())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{upstream} has no address of the family of {source}"),
            )
        })?;
    let socket = if source.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.bind(SocketAddr::new(source, 0))?;
    socket.connect(address).await
}

/// The state that both directions of one connection share.
struct Link {
    connection: u64,
    state: Arc<ListenerState>,
    /// The command and the session of each request number, which name the
    /// reply to it.
    requests: Arc<Mutex<HashMap<u64, Sent>>>,
    close: watch::Sender<bool>,
}

#[derive(Debug, Clone, Copy)]
struct Sent {
    code: u32,
    session: u64,
}

async fn pump(
    link: &Link,
    direction: Direction,
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut closed: watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        let bytes = tokio::select! {
            read = read_frame(&mut from) => match read? {
                Some(bytes) => bytes,
                None => return Ok(()),
            },
            _ = closed.changed() => return Ok(()),
        };
        let mut frame = describe(link, direction, &bytes);
        frame.order = FRAME_ORDER.fetch_add(1, Ordering::Relaxed);
        let action = link.state.action(&frame);
        frame.outcome = match action {
            None => Outcome::Forwarded,
            Some((Action::DropRequest | Action::DropReply, _)) => Outcome::Dropped,
            Some((Action::Delay, _)) => Outcome::Delayed,
            Some((Action::CloseBeforeForward, _)) => Outcome::ClosedBefore,
            Some((Action::CloseAfterForward, _)) => Outcome::ClosedAfter,
        };
        // Recorded before the forward, so that a request always precedes its
        // reply in the record.
        link.state.frames.locked().push(frame);
        match action {
            None => forward(&mut to, &bytes).await?,
            Some((Action::DropRequest | Action::DropReply, _)) => {}
            Some((Action::Delay, delay_ms)) => {
                let mut epoch = link.state.epoch.subscribe();
                // Later frames in this direction wait behind the held one.
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_millis(delay_ms.unwrap_or_default())) => {
                        forward(&mut to, &bytes).await?;
                    }
                    _ = epoch.changed() => {}
                }
            }
            Some((Action::CloseBeforeForward, _)) => {
                let _send_result = link.close.send(true);
                return Ok(());
            }
            Some((Action::CloseAfterForward, _)) => {
                forward(&mut to, &bytes).await?;
                let _send_result = link.close.send(true);
                return Ok(());
            }
        }
    }
}

async fn read_frame(from: &mut OwnedReadHalf) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; HEADER_SIZE];
    match from.read_exact(&mut header).await {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let size = read_size_field(&header).map_or(0, |size| size as usize);
    if !(HEADER_SIZE..=MAX_FRAME_SIZE).contains(&size) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a frame of {size} bytes"),
        ));
    }
    let mut frame = vec![0u8; size];
    frame[..HEADER_SIZE].copy_from_slice(&header);
    let _: usize = from.read_exact(&mut frame[HEADER_SIZE..]).await?;
    Ok(Some(frame))
}

async fn forward(to: &mut OwnedWriteHalf, bytes: &[u8]) -> io::Result<()> {
    to.write_all(bytes).await?;
    to.flush().await
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "every `Command` of the protocol but a request and a reply is named after its variant"
)]
fn describe(link: &Link, direction: Direction, bytes: &[u8]) -> Frame {
    let header = &bytes[..HEADER_SIZE];
    let mut frame = Frame {
        listener: link.state.key.clone(),
        connection: link.connection,
        direction,
        command: "unknown".to_owned(),
        code: None,
        request: None,
        client: None,
        session: None,
        status: None,
        result: None,
        committed: None,
        client_version: None,
        routes_by_epoch: None,
        size: read_size_field(header).unwrap_or_default(),
        at_ms: u64::try_from(link.state.started.locked().elapsed().as_millis()).unwrap_or(u64::MAX),
        outcome: Outcome::Forwarded,
        order: 0,
    };
    let Ok(generic) = bytemuck::checked::try_pod_read_unaligned::<GenericHeader>(header) else {
        return frame;
    };
    match generic.command {
        Command::Request => {
            if let Ok(request) = bytemuck::checked::try_pod_read_unaligned::<RequestHeader>(header)
            {
                let code = request_code(&request);
                let mut requests = link.requests.locked();
                // A deferred-poll cancel reuses the request number of its poll
                // and gets no reply, so the poll keeps naming the reply.
                if code != CANCEL_DEFERRED_REQUEST_CODE || !requests.contains_key(&request.request)
                {
                    let _previous = requests.insert(
                        request.request,
                        Sent {
                            code,
                            session: request.session,
                        },
                    );
                }
                drop(requests);
                frame.command = name_of(code);
                frame.code = Some(code);
                frame.request = Some(request.request);
                frame.client = Some(request.client.to_string());
                frame.session = Some(request.session);
                if let Some(version) =
                    request_client_version(request.operation, code, &bytes[HEADER_SIZE..])
                {
                    frame.client_version = Some(version);
                    frame.routes_by_epoch = Some(routes_by_epoch(version));
                }
            }
        }
        Command::Reply => {
            if let Ok(reply) = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header) {
                // A reply ends its request, and a replay adds the request again.
                let sent = link.requests.locked().remove(&reply.request);
                let code = sent
                    .map(|sent| sent.code)
                    .or_else(|| reply.operation.to_command_code());
                frame.command = code.map_or_else(|| "reply".to_owned(), name_of);
                frame.code = code;
                frame.request = Some(reply.request);
                frame.client = Some(reply.client.to_string());
                frame.session = sent.map(|sent| sent.session);
                frame.status = Some(reply.status);
                frame.result = reply_result(reply.operation, reply.status, &bytes[HEADER_SIZE..]);
                frame.committed = Some(reply.has_committed_result());
            }
        }
        other => frame.command = snake_case(&format!("{other:?}")),
    }
    frame
}

/// The command code of a request, as the server dispatches it.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "every `Operation` of the protocol but these three maps through `to_command_code`"
)]
fn request_code(request: &RequestHeader) -> u32 {
    match request.operation {
        Operation::Register => LOGIN_REGISTER_CODE,
        Operation::Logout => LOGOUT_USER_CODE,
        Operation::NonReplicated => u32::from_le_bytes(request.reserved),
        operation => operation.to_command_code().unwrap_or_default(),
    }
}

fn request_client_version(operation: Operation, code: u32, body: &[u8]) -> Option<u32> {
    if operation != Operation::Register && code != BIND_SESSION_CODE {
        return None;
    }
    let prefix: [u8; 4] = body.get(..4)?.try_into().ok()?;
    Some(u32::from_le_bytes(prefix))
}

fn name_of(code: u32) -> String {
    command_name(code).map_or_else(|_| format!("code_{code}"), str::to_owned)
}

fn snake_case(name: &str) -> String {
    let mut snake = String::with_capacity(name.len() + 4);
    for (index, character) in name.chars().enumerate() {
        if character.is_uppercase() {
            if index > 0 {
                snake.push('_');
            }
            snake.extend(character.to_lowercase());
        } else {
            snake.push(character);
        }
    }
    snake
}

fn log_end(result: io::Result<()>) {
    if let Err(error) = result {
        tracing::debug!("A proxied connection ended: {error}");
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "tests check side effects and validation errors"
)]
mod tests {
    use super::*;
    use iggy_binary_protocol::SIZE_FIELD_OFFSET;

    fn frame(direction: Direction, command: &str, committed: Option<bool>) -> Frame {
        Frame {
            listener: "client0".to_owned(),
            connection: 1,
            direction,
            command: command.to_owned(),
            code: None,
            request: None,
            client: None,
            session: None,
            status: None,
            result: None,
            committed,
            client_version: None,
            routes_by_epoch: None,
            size: 256,
            at_ms: 0,
            outcome: Outcome::Forwarded,
            order: 0,
        }
    }

    fn args(action: Action, frame: FrameMatch) -> FailFramesArgs {
        FailFramesArgs {
            client: "client0".to_owned(),
            frame,
            skip: 0,
            times: 1,
            action,
            delay_ms: (action == Action::Delay).then_some(200),
        }
    }

    fn rule(action: Action, command: &str, skip: u32, times: u32) -> Rule {
        let frame = FrameMatch {
            command: Some(command.to_owned()),
            ..FrameMatch::default()
        };
        Rule {
            args: FailFramesArgs {
                skip,
                times,
                ..args(action, frame)
            },
            matched: 0,
            applied: 0,
        }
    }

    #[test]
    fn given_a_drop_request_rule_when_a_reply_matches_the_command_should_not_apply() {
        let rule = rule(Action::DropRequest, "message.send", 0, 1);
        assert!(rule.matches(&frame(Direction::Request, "message.send", None)));
        assert!(!rule.matches(&frame(Direction::Reply, "message.send", Some(true))));
    }

    #[test]
    fn given_committed_in_a_match_when_replies_arrive_should_apply_to_committed_ones_only() {
        let rule = Rule {
            args: args(
                Action::DropReply,
                FrameMatch {
                    committed: Some(true),
                    ..FrameMatch::default()
                },
            ),
            matched: 0,
            applied: 0,
        };
        assert!(rule.matches(&frame(Direction::Reply, "message.send", Some(true))));
        assert!(!rule.matches(&frame(Direction::Reply, "message.send", Some(false))));
    }

    #[test]
    fn given_a_rule_that_contradicts_itself_when_validating_should_refuse_it() {
        let towards = |direction| FrameMatch {
            direction: Some(direction),
            ..FrameMatch::default()
        };
        assert!(matches!(
            args(Action::DropReply, towards(Direction::Request)).validate(),
            Err(ProxyError::Direction { .. })
        ));
        assert!(matches!(
            args(Action::DropRequest, towards(Direction::Reply)).validate(),
            Err(ProxyError::Direction { .. })
        ));
        let committed_request = FrameMatch {
            committed: Some(true),
            ..towards(Direction::Request)
        };
        assert_eq!(
            args(Action::CloseAfterForward, committed_request).validate(),
            Err(ProxyError::CommittedRequest)
        );
        let mut without_delay = args(Action::Delay, FrameMatch::default());
        without_delay.delay_ms = None;
        assert_eq!(without_delay.validate(), Err(ProxyError::DelayMs));
        assert!(
            args(Action::DropReply, towards(Direction::Reply))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn given_skip_and_times_when_frames_match_should_apply_only_in_between() {
        let state = ListenerState {
            key: "client0".to_owned(),
            upstream: String::new(),
            source: None,
            started: Mutex::new(Instant::now()),
            epoch: watch::Sender::new(0),
            rules: Mutex::new(vec![rule(Action::DropRequest, "message.send", 1, 2)]),
            frames: Mutex::default(),
            connections: AtomicU64::new(0),
            refuse_until: Mutex::default(),
            tasks: Mutex::default(),
        };
        let send = frame(Direction::Request, "message.send", None);
        let actions: Vec<bool> = (0..4).map(|_| state.action(&send).is_some()).collect();
        assert_eq!(actions, [false, true, true, false]);
    }

    /// A frame of a bare header, which the proxy reads as an unknown command.
    fn bare_frame() -> Vec<u8> {
        let mut bytes = vec![0u8; HEADER_SIZE];
        let size = u32::try_from(HEADER_SIZE).unwrap().to_le_bytes();
        bytes[SIZE_FIELD_OFFSET..SIZE_FIELD_OFFSET + 4].copy_from_slice(&size);
        bytes
    }

    /// A hub with one listener for `client0` in front of a new upstream.
    async fn proxied() -> (ProxyHub, TcpListener, String) {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut hub = ProxyHub::default();
        let address = hub
            .listen("client0", &upstream.local_addr().unwrap().to_string())
            .await
            .unwrap();
        (hub, upstream, address)
    }

    async fn closed(stream: &mut TcpStream) -> bool {
        let mut byte = [0u8; 1];
        matches!(
            tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte)).await,
            Ok(Ok(0) | Err(_))
        )
    }

    #[tokio::test]
    async fn given_close_before_forward_when_a_request_matches_should_close_without_forwarding() {
        let (hub, upstream, address) = proxied().await;
        hub.fail_frames(args(Action::CloseBeforeForward, FrameMatch::default()))
            .unwrap();
        let mut client = TcpStream::connect(&address).await.unwrap();
        client.write_all(&bare_frame()).await.unwrap();
        let (mut server, _) = upstream.accept().await.unwrap();
        assert!(closed(&mut server).await, "the frame reached the server");
        assert!(closed(&mut client).await);
        let frames = hub.frames("client0").unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].outcome, Outcome::ClosedBefore);
    }

    #[tokio::test]
    async fn given_a_delay_when_a_request_matches_should_forward_it_after_the_delay() {
        let (hub, upstream, address) = proxied().await;
        hub.fail_frames(args(Action::Delay, FrameMatch::default()))
            .unwrap();
        let mut client = TcpStream::connect(&address).await.unwrap();
        let sent = Instant::now();
        client.write_all(&bare_frame()).await.unwrap();
        let (mut server, _) = upstream.accept().await.unwrap();
        let mut received = vec![0u8; HEADER_SIZE];
        server.read_exact(&mut received).await.unwrap();
        assert!(sent.elapsed() >= Duration::from_millis(200));
        assert_eq!(received, bare_frame());
        assert_eq!(hub.frames("client0").unwrap()[0].outcome, Outcome::Delayed);
    }

    #[tokio::test]
    async fn given_refuse_connections_when_a_client_connects_should_close_it_until_the_time_passes()
    {
        let (hub, upstream, address) = proxied().await;
        hub.refuse_connections(&RefuseConnectionsArgs {
            client: "client0".to_owned(),
            duration_ms: 300,
        })
        .unwrap();
        let mut refused = TcpStream::connect(&address).await.unwrap();
        assert!(closed(&mut refused).await);
        tokio::time::sleep(Duration::from_millis(400)).await;
        let mut client = TcpStream::connect(&address).await.unwrap();
        client.write_all(&bare_frame()).await.unwrap();
        let (mut server, _) = upstream.accept().await.unwrap();
        let mut received = vec![0u8; HEADER_SIZE];
        server.read_exact(&mut received).await.unwrap();
        assert_eq!(hub.frames("client0").unwrap().len(), 1);
    }

    #[test]
    fn given_reply_bodies_when_reading_the_result_section_should_decode_as_the_sdk_does() {
        let success = 0u32.to_le_bytes().to_vec();
        let mut rejection = vec![0u8; iggy_binary_protocol::REJECTION_SECTION_LEN];
        iggy_binary_protocol::write_rejection_section(&mut rejection, 57);
        let truncated = 1u32.to_le_bytes().to_vec();
        assert_eq!(
            reply_result(Operation::CreateStream, 0, &success),
            Some(ResultCode::Code(0))
        );
        assert_eq!(
            reply_result(Operation::CreateStream, 0, &rejection),
            Some(ResultCode::Code(57))
        );
        assert_eq!(
            reply_result(Operation::CreateStream, 0, &truncated),
            Some(ResultCode::Invalid)
        );
        assert_eq!(
            reply_result(Operation::CreateStream, 0, &[]),
            Some(ResultCode::Invalid)
        );
        assert_eq!(reply_result(Operation::CreateStream, 40, &[]), None);
        assert_eq!(
            reply_result(Operation::Register, 0, &rejection),
            Some(ResultCode::Code(57))
        );
        assert_eq!(reply_result(Operation::Register, 0, &[]), None);
        assert_eq!(reply_result(Operation::SendMessages, 0, &rejection), None);
    }

    #[test]
    fn given_consensus_command_names_when_converting_should_use_snake_case() {
        assert_eq!(snake_case("PingClient"), "ping_client");
        assert_eq!(snake_case("Eviction"), "eviction");
    }

    #[test]
    fn given_register_and_bind_session_bodies_when_decoding_version_should_report_epoch_bit() {
        let capable =
            iggy_binary_protocol::IGGY_PROTOCOL_VERSION | iggy_binary_protocol::ROUTES_BY_EPOCH;
        let legacy = iggy_binary_protocol::IGGY_PROTOCOL_VERSION;
        assert_eq!(
            request_client_version(
                Operation::Register,
                LOGIN_REGISTER_CODE,
                &capable.to_le_bytes()
            ),
            Some(capable)
        );
        assert!(routes_by_epoch(capable));
        assert_eq!(
            request_client_version(
                Operation::NonReplicated,
                BIND_SESSION_CODE,
                &legacy.to_le_bytes()
            ),
            Some(legacy)
        );
        assert!(!routes_by_epoch(legacy));
        assert_eq!(
            request_client_version(Operation::CreateStream, 202, &capable.to_le_bytes()),
            None
        );
        assert_eq!(
            request_client_version(Operation::Register, LOGIN_REGISTER_CODE, &[1, 2, 3]),
            None
        );
    }
}
