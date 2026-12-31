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

//! The agent of the Rust SDK, `iggy-conformance agent`.
//!
//! It is also the admin client of the orchestrator, which calls it in process
//! instead of through stdio.

mod calls;
mod forms;
#[cfg(test)]
mod tests;

use crate::format::Transport;
use crate::protocol::{
    AgentError, Answer, CreateClientArgs, EntityKind, Hello, HelloLine, PROTOCOL_VERSION, Reply,
    Request, RequestLine,
};
use crate::sync::Unpoisoned;
use iggy::prelude::{
    Checkpoint, Client, ClientWrapper, HttpClient, HttpClientConfig, Identifier, IggyClient,
    IggyConsumer, IggyError, PartitionReader, PolledMessages, QuicClient, QuicClientConfig,
    StreamClient, TcpClient, TcpClientConfig, UserClient, WebSocketClient, WebSocketClientConfig,
};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex as SyncMutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, mpsc};
use tokio::task::{AbortHandle, JoinHandle, JoinSet};

/// The version of the `iggy` crate that the agent runs, which `build.rs`
/// reads from its manifest.
const SDK_VERSION: &str = env!("IGGY_SDK_VERSION");

/// What this agent implements beyond the methods every agent has.
const CAPABILITIES: [&str; 13] = [
    "reader",
    "consumer",
    "resolve_operation",
    "abandon_operation",
    "raw_command",
    "raw_command_replica",
    "describe_options",
    "metadata_changes",
    "connection_info",
    "cluster_metadata",
    "cluster_scaling",
    "wire_operation_ids",
    "client_rack",
];

/// Serves the protocol on stdin and stdout until stdin closes.
///
/// # Errors
///
/// Fails when stdout cannot be written.
#[expect(
    clippy::significant_drop_tightening,
    reason = "`agent` is used until the reset at the end of the function"
)]
pub async fn serve_stdio() -> std::io::Result<()> {
    let (answers, mut outbox) = mpsc::unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(line) = outbox.recv().await {
            stdout.write_all(line.as_bytes()).await?;
            stdout.write_all(b"\n").await?;
            stdout.flush().await?;
        }
        Ok::<(), std::io::Error>(())
    });
    let hello = serde_json::to_string(&HelloLine { hello: hello() })
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    send(&answers, hello);

    let agent = RustAgent::default();
    // Each request runs on its own task, so a long call never delays a reset
    // or a cancellation behind it.
    let mut calls = JoinSet::new();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        while calls.try_join_next().is_some() {}
        if line.trim().is_empty() {
            continue;
        }
        let request: RequestLine = match serde_json::from_str(&line) {
            Ok(request) => request,
            Err(error) => {
                tracing::error!("Cannot read the request {line}: {error}");
                continue;
            }
        };
        // A reset cancels every call that still runs, as agent rule 5 asks.
        if matches!(request.request, Request::Reset) {
            calls.abort_all();
        }
        let agent = agent.clone();
        let answers = answers.clone();
        let _abort = calls.spawn(async move {
            let answer = agent.handle(request.request).await;
            match serde_json::to_string(&answer.into_line(request.id)) {
                Ok(text) => send(&answers, text),
                Err(error) => tracing::error!("Cannot encode an answer: {error}"),
            }
        });
    }
    calls.shutdown().await;
    agent.reset().await;
    drop(answers);
    writer
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?
}

fn send(answers: &mpsc::UnboundedSender<String>, line: String) {
    if answers.send(line).is_err() {
        tracing::error!("The answer writer stopped");
    }
}

#[must_use]
fn hello() -> Hello {
    Hello {
        sdk: "rust".to_owned(),
        sdk_version: SDK_VERSION.to_owned(),
        protocol: PROTOCOL_VERSION,
        transports: vec![
            Transport::Tcp,
            Transport::Http,
            Transport::Quic,
            Transport::Websocket,
        ],
        capabilities: CAPABILITIES.iter().map(|name| (*name).to_owned()).collect(),
    }
}

/// The entities and tasks of one agent. Clones share them.
#[derive(Clone, Default)]
pub(crate) struct RustAgent {
    state: Arc<State>,
}

/// A background call, with the time from its start to its end, and its poll.
type TaskHandle = JoinHandle<(Reply, Duration, Option<Polled>)>;

#[derive(Default)]
struct State {
    clients: SyncMutex<HashMap<String, Arc<AgentClient>>>,
    readers: SyncMutex<HashMap<String, Arc<Mutex<PartitionReader>>>>,
    consumers: SyncMutex<HashMap<String, Arc<Mutex<IggyConsumer>>>>,
    /// The tasks that no `await` or `cancel` took yet.
    tasks: SyncMutex<HashMap<String, TaskHandle>>,
    /// Every task, also one that an `await` waits for, so a reset cancels it.
    started: SyncMutex<Vec<AbortHandle>>,
}

/// A client entity, with the last `poll_messages` answer that it gave, whose
/// checkpoints the position methods take. The answer stays on the client that
/// polled, so a poll that ends after a close or a reset leaves nothing for a
/// later client of the same name.
struct AgentClient {
    iggy: IggyClient,
    last_poll: SyncMutex<Option<PolledMessages>>,
}

impl AgentClient {
    /// The checkpoint of message `index` of the last poll.
    fn checkpoint(&self, index: usize) -> Option<Checkpoint> {
        self.last_poll.locked().as_ref()?.checkpoint_at(index)
    }
}

/// A poll answer, which becomes the last poll of its client only when the
/// caller takes the answer. A background poll that a test cancels so changes
/// no checkpoint.
struct Polled {
    client: Arc<AgentClient>,
    batch: PolledMessages,
}

impl Polled {
    fn keep(self) {
        *self.client.last_poll.locked() = Some(self.batch);
    }
}

impl RustAgent {
    #[expect(
        clippy::significant_drop_in_scrutinee,
        reason = "`abort` only flags the previous task, so the task map stays locked for a moment"
    )]
    pub async fn handle(&self, request: Request) -> Answer {
        match request {
            Request::Create {
                kind: EntityKind::Client,
                entity,
                args,
            } => self.create_client(entity, args).await.into(),
            Request::Create { kind, .. } => {
                Reply::Unsupported(format!("creating a {kind:?} with create")).into()
            }
            Request::Call {
                entity,
                method,
                args,
                save_as,
            } => self.call(&entity, &method, args, save_as).await.into(),
            Request::Start {
                task,
                entity,
                method,
                args,
            } => {
                let agent = self.clone();
                let handle = tokio::spawn(async move {
                    let started = Instant::now();
                    let (reply, polled) = calls::call(&agent, &entity, &method, args, None).await;
                    (reply, started.elapsed(), polled)
                });
                {
                    let mut started = self.state.started.locked();
                    started.retain(|pending| !pending.is_finished());
                    started.push(handle.abort_handle());
                }
                if let Some(previous) = self.state.tasks.locked().insert(task, handle) {
                    previous.abort();
                }
                Reply::Result(Value::Null).into()
            }
            Request::Await { task } => {
                let Some(handle) = self.state.tasks.locked().remove(&task) else {
                    return Reply::Failure(format!("no task {task:?}")).into();
                };
                match handle.await {
                    Ok((reply, elapsed, polled)) => {
                        if let Some(polled) = polled {
                            polled.keep();
                        }
                        Answer {
                            reply,
                            elapsed_ms: Some(
                                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                            ),
                        }
                    }
                    Err(error) => Reply::Failure(format!("task {task:?}: {error}")).into(),
                }
            }
            Request::Cancel { task } => {
                let Some(handle) = self.state.tasks.locked().remove(&task) else {
                    return Reply::Failure(format!("no task {task:?}")).into();
                };
                handle.abort();
                Reply::Result(Value::Null).into()
            }
            Request::Close { entity } => {
                self.close(&entity).await;
                Reply::Result(Value::Null).into()
            }
            Request::Reset => {
                self.reset().await;
                Reply::Result(Value::Null).into()
            }
        }
    }

    /// Calls a method of an entity directly, as the orchestrator's admin does.
    pub async fn call(
        &self,
        entity: &str,
        method: &str,
        args: Value,
        save_as: Option<String>,
    ) -> Reply {
        let (reply, polled) = calls::call(self, entity, method, args, save_as).await;
        if let Some(polled) = polled {
            polled.keep();
        }
        reply
    }

    /// Calls a method of an entity as `call` does, but keeps no poll, so a
    /// check of the orchestrator changes no checkpoint of a test.
    pub async fn probe(&self, entity: &str, method: &str, args: Value) -> Reply {
        calls::call(self, entity, method, args, None).await.0
    }

    /// Forgets the last poll of the client `entity`, so that the checkpoints of
    /// a test come only from the polls of that test.
    pub fn forget_poll(&self, entity: &str) {
        if let Some(client) = self.client(entity) {
            *client.last_poll.locked() = None;
        }
    }

    async fn create_client(&self, entity: String, args: Value) -> Reply {
        let args: CreateClientArgs = match serde_json::from_value(args) {
            Ok(args) => args,
            Err(error) => return Reply::Failure(format!("create arguments: {error}")),
        };
        match connect(args).await {
            Ok(iggy) => {
                let client = AgentClient {
                    iggy,
                    last_poll: SyncMutex::default(),
                };
                let _previous = self.state.clients.locked().insert(entity, Arc::new(client));
                Reply::Result(Value::Null)
            }
            Err(error) => sdk_error(&error),
        }
    }

    fn client(&self, entity: &str) -> Option<Arc<AgentClient>> {
        self.state.clients.locked().get(entity).cloned()
    }

    fn reader(&self, entity: &str) -> Option<Arc<Mutex<PartitionReader>>> {
        self.state.readers.locked().get(entity).cloned()
    }

    fn keep_reader(&self, entity: String, reader: PartitionReader) {
        let _previous = self
            .state
            .readers
            .locked()
            .insert(entity, Arc::new(Mutex::new(reader)));
    }

    fn consumer(&self, entity: &str) -> Option<Arc<Mutex<IggyConsumer>>> {
        self.state.consumers.locked().get(entity).cloned()
    }

    fn keep_consumer(&self, entity: String, consumer: IggyConsumer) {
        let _previous = self
            .state
            .consumers
            .locked()
            .insert(entity, Arc::new(Mutex::new(consumer)));
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "`consumer` moves into the `if let`, so nothing drops late"
    )]
    async fn close(&self, entity: &str) {
        drop(self.state.readers.locked().remove(entity));
        let consumer = self.state.consumers.locked().remove(entity);
        if let Some(consumer) = consumer {
            shut_down(entity, &consumer).await;
        }
        let client = self.state.clients.locked().remove(entity);
        if let Some(client) = client
            && let Err(error) = client.iggy.shutdown().await
        {
            tracing::warn!("Cannot shut down the client {entity}: {error}");
        }
    }

    /// The streams and the users other than `keep_user` on the server of the
    /// client `entity`, as `stream <name>` and `user <name>`.
    ///
    /// # Errors
    ///
    /// Returns the first SDK error.
    pub async fn holdings(&self, entity: &str, keep_user: &str) -> Result<Vec<String>, IggyError> {
        let client = self.client(entity).ok_or(IggyError::NotConnected)?;
        let mut holdings: Vec<String> = client
            .iggy
            .get_streams()
            .await?
            .into_iter()
            .map(|stream| format!("stream {}", stream.name))
            .collect();
        holdings.extend(
            client
                .iggy
                .get_users()
                .await?
                .into_iter()
                .filter(|user| user.username != keep_user)
                .map(|user| format!("user {}", user.username)),
        );
        Ok(holdings)
    }

    /// Deletes every stream and every user but `keep_user`, with the client
    /// `entity`, so that each test starts from an empty server.
    ///
    /// # Errors
    ///
    /// Returns the first SDK error.
    pub async fn purge(&self, entity: &str, keep_user: &str) -> Result<(), IggyError> {
        let owner = self.client(entity).ok_or(IggyError::NotConnected)?;
        let client = &owner.iggy;
        for stream in client.get_streams().await? {
            client
                .delete_stream(&Identifier::numeric(stream.id)?)
                .await?;
        }
        for user in client.get_users().await? {
            if user.username != keep_user {
                client.delete_user(&Identifier::numeric(user.id)?).await?;
            }
        }
        Ok(())
    }

    /// Cancels every task and closes every entity.
    pub async fn reset(&self) {
        self.state.tasks.locked().clear();
        for task in self.state.started.locked().drain(..) {
            task.abort();
        }
        self.state.readers.locked().clear();
        let consumers: Vec<(String, Arc<Mutex<IggyConsumer>>)> =
            self.state.consumers.locked().drain().collect();
        for (entity, consumer) in consumers {
            shut_down(&entity, &consumer).await;
        }
        let clients: Vec<(String, Arc<AgentClient>)> =
            self.state.clients.locked().drain().collect();
        for (entity, client) in clients {
            if let Err(error) = client.iggy.shutdown().await {
                tracing::warn!("Cannot shut down the client {entity}: {error}");
            }
        }
    }
}

async fn shut_down(entity: &str, consumer: &Mutex<IggyConsumer>) {
    if let Err(error) = consumer.lock().await.shutdown().await {
        tracing::warn!("Cannot shut down the consumer {entity}: {error}");
    }
}

async fn connect(args: CreateClientArgs) -> Result<IggyClient, IggyError> {
    let wrapper = match args.transport {
        Transport::Tcp => {
            let config = TcpClientConfig {
                server_address: args.address,
                client_rack: args.rack,
                ..TcpClientConfig::default()
            };
            ClientWrapper::Tcp(TcpClient::create(Arc::new(config))?)
        }
        Transport::Http => {
            let api_url = if args.address.contains("://") {
                args.address
            } else {
                format!("http://{}", args.address)
            };
            let config = HttpClientConfig {
                api_url,
                ..HttpClientConfig::default()
            };
            ClientWrapper::Http(HttpClient::create(Arc::new(config))?)
        }
        Transport::Quic => {
            let config = QuicClientConfig {
                server_address: args.address,
                client_rack: args.rack,
                ..QuicClientConfig::default()
            };
            ClientWrapper::Quic(QuicClient::create(Arc::new(config))?)
        }
        Transport::Websocket => {
            let config = WebSocketClientConfig {
                server_address: args.address,
                client_rack: args.rack,
                ..WebSocketClientConfig::default()
            };
            ClientWrapper::WebSocket(WebSocketClient::create(Arc::new(config))?)
        }
    };
    let client = IggyClient::create(wrapper, None, None);
    client.connect().await?;
    if let Some(credentials) = args.login {
        let _identity = client
            .login_user(&credentials.username, &credentials.password)
            .await?;
    }
    Ok(client)
}

/// The answer for an SDK error, with the operation that a retained-operation
/// error names.
#[must_use]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "of the hundreds of `IggyError` variants only `PartitionLaneBlocked` names a partition"
)]
fn sdk_error(error: &IggyError) -> Reply {
    let partition_id = match error {
        IggyError::PartitionLaneBlocked(partition, _) => Some(*partition),
        _ => None,
    };
    Reply::Error(AgentError {
        code: error.as_code(),
        operation_id: error.operation_id(),
        partition_id,
        message: Some(error.to_string()),
    })
}
