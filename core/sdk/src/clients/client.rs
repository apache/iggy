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

use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::client_wrappers::connection_info::ConnectionInfo;
use crate::clients::client_builder::IggyClientBuilder;
use crate::http::http_client::HttpClient;
use crate::http::http_transport::HttpTransport;
use crate::prelude::EncryptorKind;
use crate::prelude::Identifier;
use crate::prelude::IggyConsumerBuilder;
use crate::prelude::IggyError;
use crate::prelude::IggyProducerBuilder;
use crate::prelude::ReaderBuilder;
use crate::quic::quic_client::QuicClient;
use crate::tcp::tcp_client::TcpClient;
use crate::websocket::websocket_client::WebSocketClient;
use async_broadcast::Receiver;
use async_trait::async_trait;
use bytes::Bytes;
use iggy_binary_protocol::codes::{
    LOGIN_REGISTER_CODE, LOGIN_REGISTER_WITH_PAT_CODE, LOGIN_USER_CODE,
    LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE, LOGOUT_USER_CODE,
};
use iggy_common::Consumer;
use iggy_common::{BinaryTransport, Client, HttpMethod, SystemClient};
use iggy_common::{ConnectionStringUtils, DiagnosticEvent, Partitioner, TransportProtocol};
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;
use tokio::spawn;
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, timeout_at};
use tracing::log::warn;
use tracing::{debug, error, info};

/// Auth/session codes rejected by the raw binary path. Must go through the
/// typed `login_user` / `logout_user` methods to keep session state correct.
const SESSION_CONTROL_CODES: [u32; 5] = [
    LOGIN_USER_CODE,
    LOGOUT_USER_CODE,
    LOGIN_REGISTER_CODE,
    LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE,
    LOGIN_REGISTER_WITH_PAT_CODE,
];

/// A high-level, transport-agnostic client for an Iggy server.
///
/// `IggyClient` wraps a transport-specific low-level **client** ([`ClientWrapper`]) and
/// **provides access to the full server API**.
/// Iggy comes with four options for client-server communication: TCP, QUIC, WebSocket and HTTP.
/// The `IggyClient` is configured with one of these transport modes, hence abstracting
/// transport specific implementations away.
///
/// The [`ClientWrapper`] is shared through an [`Arc`]. You create a single
/// client and use its connection from many tasks at once (e.g. producers,
/// consumers).
///
/// A [`Partitioner`] and a client-side [`EncryptorKind`] are optional, and both
/// default to disabled. The [`Partitioner`] computes on the client-side the target
/// partition for messages published without an explicit partition. Hence, you can
/// configure routing to partitions within a topic yourself dependent on the stream,
/// topic, and/ or message contents.
///
/// The [`EncryptorKind`] encrypts each message payload before it leaves the client and decrypts it on
/// the way back, keeping payloads opaque to the server. Attach either through
/// [`create()`].
///
/// # What you can do
///
/// Configure a connection with an Iggy server and interact with it.
/// The `IggyClient` provides various methods to setup the connection using connection strings,
/// builder patterns or an already existing [`ClientWrapper`].
/// You can spawn [`IggyConsumer`]s and [`IggyProducer`]s that share that connection.
///
/// The full server API is split into domain-specific traits.
/// `IggyClient` implements [`Client`], the supertrait, which pulls every domain-specific trait.
/// Bring the one you need into scope to call its methods.
/// `use iggy::prelude::*` brings all of them in at once.
///
/// - [`SystemClient`]: ping, server statistics, snapshots, and connected-client info.
/// - [`UserClient`]: create, inspect, update, and delete users and their permissions.
/// - [`PersonalAccessTokenClient`]: create, list, and delete personal access tokens, log in with one.
/// - [`StreamClient`]: create, get, update, and delete streams.
/// - [`TopicClient`]: create, get, update, and delete topics within a stream.
/// - [`PartitionClient`]: add and remove partitions on a topic.
/// - [`SegmentClient`]: delete closed segments from a partition.
/// - [`ConsumerGroupClient`]: create, get, delete, and join or leave consumer groups.
/// - [`ConsumerOffsetClient`]: store, read, and delete consumer offsets.
/// - [`MessageClient`]: send and poll messages.
///
/// Additionally, you can bypass invoking methods from these traits and directly talk to the server with [`send_binary_request`] and [`send_http_request`] for http.
/// Both trade typed API's safety for low-level control. You need to know the server codes and the wire format.
///
/// On TCP, QUIC and WebSocket, each read with [`CommitPolicy::OnRead`] holds one slot of a
/// pool with the [`PendingOperationsConfig`] limits (256 operations and 64 MiB by default) for the
/// whole call, also while the server waits for messages, and after an unknown outcome until a
/// definitive late binary reply or [`abandon_operation`] frees it. If a reader stopped the
/// partition because of the block, it still needs a
/// [`PartitionReader::seek`](crate::clients::reader::PartitionReader::seek) after the slot
/// clears. When the pool is full, the read returns [`IggyError::TransientNotAccepted`] at its
/// deadline.
///
/// # Usage
///
/// The typical lifecycle of an `IggyClient` is construct, [`connect()`], use, and finally shutdown.
///
/// 1. Construct a client from a connection string ([`from_connection_string()`]),
///    from the [`builder()`], or by wrapping an existing transport client with
///    [`new()`] / [`create()`].
/// 2. Call [`connect()`] to establish the transport-level connection. If the transport was
///    configured with auto-login, this also authenticates. Otherwise call
///    [`login_user()`] afterwards. For HTTP always call [`login_user()`] instead of [`connect()`].
/// 3. Spawn [`IggyConsumer`]s and [`IggyProducer`]s to write to, and consume messages
///    from, the server.
/// 4. To shut everything down, call [`IggyConsumer::shutdown()`] on each consumer to store their
///    final offset and leave consumer groups. Then, call [`IggyProducer::shutdown()`] on each
///    [`IggyProducer`] so that _background_ producers flush the latest state. Finally,
///    call [`shutdown()`] on the [`IggyClient`] which closes the connection.
///    Use [`disconnect()`] rather than [`shutdown()`] to close the connection but keep the client usable, as a
///    client that has been shut down cannot reconnect. The disconnect holds until the next
///    [`connect()`]: requests fail and nothing reconnects in the background, even with `auto-login`.
///    Explicit disconnect clears the remembered sign-in. Configured auto-login still authenticates
///    on the next connection; otherwise call [`connect()`] and [`login_user()`] again before
///    issuing requests.
///
/// A [`connect()`] and a [`disconnect()`] that race on different tasks end in no defined
/// order. A caller that needs a defined end state makes both calls from one task.
///
/// The background heartbeat task is shared with every [`PartitionReader`](crate::prelude::PartitionReader),
/// [`IggyConsumer`], [`IggyGeoConsumer`](crate::prelude::IggyGeoConsumer) and [`IggyProducer`]
/// built from this client. Dropping `IggyClient` leaves the heartbeat running while any of those
/// handles remains alive; it stops on binary [`disconnect()`], on [`shutdown()`] for any
/// transport including HTTP, or when the last handle drops.
///
/// # Examples
///
/// Build a client from a connection string, connect, publish through a
/// background batching producer, consume with a standalone consumer, and shut down cleanly.
///
/// ```no_run
/// use iggy::prelude::*;
/// use futures_util::StreamExt;
/// use std::str::FromStr;
///
/// # async fn run() -> Result<(), IggyError> {
/// // Auto-logs in from the credentials in the string and retries forever on disconnect.
/// let client = IggyClient::builder_from_connection_string(
///     "iggy+tcp://user:secret@localhost:8090\
///      ?reconnection_max_retries=unlimited&reconnection_interval=1s&heartbeat_interval=5s&nodelay=true",
/// )?
/// .build()?;
/// client.connect().await?;
///
/// // A background producer batches messages and creates a topic.
/// let producer = client
///     .producer("stream_name", "topic_name")?
///     .topic_durability(iggy::prelude::Durability::Persisted)
///     .background(
///         BackgroundConfig::builder()
///             .batch_length(1000)
///             .linger_time(IggyDuration::ONE_SECOND)
///             .build(),
///     )
///     .partitioning(Partitioning::balanced())
///     .create_topic_if_not_exists(
///         3,
///         IggyExpiry::ServerDefault,
///         MaxTopicSize::ServerDefault,
///     )
///     .build();
/// producer.init().await?;
/// producer
///     .send(vec![IggyMessage::from_str("our-first-message")?])
///     .await?;
///
/// // A consumer of one partition, whose offset the server stores
/// // when it reads a batch (not when the batch is consumed!).
/// let mut consumer = client
///     .consumer("consumer_name", "stream_name", "topic_name")?
///     .partitions([1])
///     .poll_options(PollOptions {
///         commit: CommitPolicy::OnRead,
///         ..PollOptions::wait(IggyDuration::ONE_SECOND)
///     })
///     .polling_strategy(PollingStrategy::next())
///     .build();
/// consumer.init().await?;
///
/// while let Some(message) = consumer.next().await {
///     let message = message?;
///     // Handle `message.message.payload` here however required
///     break;
/// }
///
/// // Finish commit before stopping (comp. method docs).
/// consumer.shutdown().await?;
/// // Finish flush before stopping (comp. method docs).
/// producer.shutdown().await;
///
/// client.shutdown().await?;
/// # Ok(())
/// # }
/// ```
///
/// [`IggyConsumer`]: crate::prelude::IggyConsumer
/// [`IggyProducer`]: crate::prelude::IggyProducer
/// [`IggyConsumer::shutdown()`]: crate::prelude::IggyConsumer::shutdown
/// [`IggyProducer::shutdown()`]: crate::prelude::IggyProducer::shutdown
/// [`new()`]: IggyClient::new
/// [`create()`]: IggyClient::create
/// [`send_binary_request`]: IggyClient::send_binary_request
/// [`send_http_request`]: IggyClient::send_http_request
/// [`shutdown()`]: IggyClient::shutdown
/// [`login_user()`]: crate::prelude::UserClient::login_user
/// [`connect()`]: IggyClient::connect
/// [`disconnect()`]: IggyClient::disconnect
/// [`producer()`]: IggyClient::producer
/// [`consumer()`]: IggyClient::consumer
/// [`builder()`]: IggyClient::builder
/// [`from_connection_string()`]: IggyClient::from_connection_string
/// [`consumer_group()`]: IggyClient::consumer_group
/// [`ClientWrapper`]: enum@crate::prelude::ClientWrapper
/// [`Client`]: trait@crate::prelude::Client
/// [`SystemClient`]: trait@crate::prelude::SystemClient
/// [`UserClient`]: trait@crate::prelude::UserClient
/// [`PersonalAccessTokenClient`]: trait@crate::prelude::PersonalAccessTokenClient
/// [`StreamClient`]: trait@crate::prelude::StreamClient
/// [`TopicClient`]: trait@crate::prelude::TopicClient
/// [`PartitionClient`]: trait@crate::prelude::PartitionClient
/// [`SegmentClient`]: trait@crate::prelude::SegmentClient
/// [`MessageClient`]: trait@crate::prelude::MessageClient
/// [`ConsumerOffsetClient`]: trait@crate::prelude::ConsumerOffsetClient
/// [`ConsumerGroupClient`]: trait@crate::prelude::ConsumerGroupClient
/// [`ClusterClient`]: trait@crate::prelude::ClusterClient
/// [`CommitPolicy::OnRead`]: crate::prelude::CommitPolicy::OnRead
/// [`PendingOperationsConfig`]: crate::prelude::PendingOperationsConfig
/// [`abandon_operation`]: crate::prelude::Client::abandon_operation
#[derive(Debug)]
pub struct IggyClient {
    pub(crate) client: Arc<ClientWrapper>,
    partitioner: Option<Arc<dyn Partitioner>>,
    pub(crate) encryptor: Option<Arc<EncryptorKind>>,
    heartbeat: Arc<HeartbeatOwner>,
}

/// Shared owner of the heartbeat task. `IggyClient` and every reader, consumer and producer
/// it builds hold a clone, so the heartbeat keeps recovering links until the last of them drops
/// or an explicit binary `disconnect()` or `shutdown()` stops it. The heartbeat task itself never
/// holds this guard.
#[derive(Debug, Default)]
pub(crate) struct HeartbeatOwner {
    state: Mutex<Heartbeat>,
}

impl HeartbeatOwner {
    fn lock(&self) -> MutexGuard<'_, Heartbeat> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Marks the heartbeat stopped and takes its task, under one lock, so a
    /// `start_heartbeat` that runs later finds the mark.
    fn stop(&self) -> Option<JoinHandle<()>> {
        let mut heartbeat = self.lock();
        heartbeat.stopped = true;
        heartbeat.handle.take()
    }
}

impl Drop for HeartbeatOwner {
    fn drop(&mut self) {
        if let Some(handle) = self.stop() {
            handle.abort();
        }
    }
}

/// The heartbeat task, and whether an explicit `disconnect()` stopped it.
/// Only `connect()` clears the stop. A racing `disconnect()` prevents the
/// completed connection attempt from starting another heartbeat.
#[derive(Debug, Default)]
struct Heartbeat {
    handle: Option<JoinHandle<()>>,
    stopped: bool,
}

impl Default for IggyClient {
    fn default() -> Self {
        Self::new(ClientWrapper::Tcp(TcpClient::default()))
    }
}

impl IggyClient {
    /// Returns an empty [`IggyClientBuilder`].
    ///
    /// The returned builder is not ready to be [`IggyClientBuilder::build()`].
    /// It sill needs to configure a mode of transport.
    #[must_use]
    pub fn builder() -> IggyClientBuilder {
        IggyClientBuilder::new()
    }

    /// Creates an [`IggyClientBuilder`] with the transport preconfigured from a
    /// connection string.
    ///
    /// The transport is selected from the scheme:
    /// - `iggy://` defaults to TCP.
    /// - `iggy+tcp://` for TCP.
    /// - `iggy+quic://` for QUIC.
    /// - `iggy+http://` for HTTP.
    /// - `iggy+ws://` for WebSocket.
    ///
    /// Protected requests require authentication. The credential field is required
    /// by the parser; HTTP callers must still log in explicitly. Binary transports
    /// apply these credentials during `connect()`.
    /// - user + password: `<user>:<password>@<host>:<port>` or
    ///   `<user>:<password>@[<ipv6>]:<port>`
    /// - personal access token: `<personal_access_token>@<host>:<port>` or
    ///   `<personal_access_token>@[<ipv6>]:<port>`
    ///
    /// Optional `?key=value&key=value` queries carry transport specific
    /// configuration. The query is parsed per transport, so the accepted keys differ
    /// by scheme. An unknown key is rejected.
    /// If no queries are provided optional configurations are automatically set to their default values.
    ///
    /// # Examples
    ///
    /// Each example lists configuration options per transport mode and shows
    /// one concrete example.
    ///
    /// If the value of an option is
    /// - a duration pass a `humantime` string such as `5s`, `500ms`, or `1h 1m 1s`.
    ///   These are cast into an [`IggyDuration`]/[`NonZeroIggyDuration`].
    ///   For [`IggyDuration`], `unlimited`, `none`, `disabled`, and `0` parse to zero.
    /// - a retry count use either the literal `unlimited` or a number such as `5`.
    /// - a bool use the literal `true` or `false`.
    /// - bytes and millisecond options provide a number such as `1024`.
    ///
    /// Deprecated aliases warn on each parsed occurrence. For retry, cooldown,
    /// and certificate validation options, the last occurrence wins across both
    /// spellings. Malformed values fail even when a later value would override them.
    ///
    /// Certificate validation accepts exactly `true` or `false`. Disabling it
    /// leaves the connection vulnerable to server impersonation.
    ///
    /// ## TCP
    ///
    /// The same options apply for `iggy://` and `iggy+tcp://`.
    ///
    /// - `tls`: bool. Enable/disable TLS. Default: `false`; only `true` and `false` are accepted.
    /// - `tls_domain`: string. Server name to validate the certificate against. Default: unset.
    /// - `tls_ca_file`: filesystem path. PEM roots replacing the built-in roots. Default: unset.
    /// - `tls_validate_certificate`: bool. Verify the server certificate. Default: `true`; only `true` and `false` are accepted.
    /// - `reconnection_max_retries`: "unlimited" or u32. Retry passes after the initial endpoint pass. Default: `unlimited`.
    /// - `reconnection_retries`: deprecated alias for `reconnection_max_retries`. If both are supplied, the last value wins.
    /// - `reconnection_interval`: [`NonZeroIggyDuration`]. Full-jitter exponential backoff base, capped at 10 seconds. Default: `1s`.
    /// - `reestablish_after`: [`IggyDuration`]. Stable connection duration that resets the retry count and backoff. Default: `5s`.
    /// - `max_pending_operations`: positive usize. Active and retained mutations per session. Default: `256`.
    /// - `max_pending_operation_bytes`: positive usize. Frozen mutation headers and bodies. Default: `67108864` (64 MiB).
    /// - `heartbeat_interval`: [`NonZeroIggyDuration`]. Client heartbeat period. Default: `5s`.
    /// - `nodelay`: `bool`. Disable Nagle's algorithm (`TCP_NODELAY`). Default: `false`.
    /// - `ipc`: bool. Allow the client to move a connection to a server on the same host to the shared memory link. Default: `false`.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::builder_from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090\
    ///      ?tls=true&tls_domain=localhost&tls_ca_file=/etc/iggy/ca.pem\
    ///      &tls_validate_certificate=true&reconnection_max_retries=unlimited\
    ///      &reconnection_interval=1s&reestablish_after=5s&heartbeat_interval=5s&nodelay=true",
    /// )?
    /// .build()?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// ## QUIC
    ///
    /// - `tls_validate_certificate`: bool. Verify the server certificate. Default: `false`; only `true` and `false` are accepted.
    /// - `validate_certificate`: deprecated alias for `tls_validate_certificate`. If both are supplied, the last value wins.
    /// - `heartbeat_interval`: [`NonZeroIggyDuration`]. Client heartbeat period. Default: `5s`.
    /// - `reconnection_max_retries`: "unlimited" or u32. Retry passes after the initial endpoint pass. Default: `unlimited`.
    /// - `reconnection_interval`: [`NonZeroIggyDuration`]. Full-jitter exponential backoff base, capped at 10 seconds. Default: `1s`.
    /// - `reestablish_after`: [`IggyDuration`]. Stable connection duration that resets the retry count and backoff. Default: `5s`.
    /// - `reconnection_reestablish_after`: deprecated alias for `reestablish_after`. If both are supplied, the last value wins.
    /// - `max_pending_operations`: positive usize. Active and retained mutations per session. Default: `256`.
    /// - `max_pending_operation_bytes`: positive usize. Frozen mutation headers and bodies. Default: `67108864` (64 MiB).
    /// - `response_buffer_size`: u64. Number of bytes in the response receive buffer, at least the largest read reply of one record. Default: `64156564`.
    /// - `max_concurrent_bidi_streams`: u64. Number of concurrent bidirectional streams. Default: `10000`.
    /// - `datagram_send_buffer_size`: u64. Number of bytes in the datagram send buffer. Default: `100000`.
    /// - `initial_mtu`: u16. Initial MTU estimate (in bytes). Default: `1200`.
    /// - `send_window`: u64. Number of bytes of the flow-control send window. Default: `100000`.
    /// - `receive_window`: u64. Number of bytes of the flow-control receive window. Default: `100000`.
    /// - `keep_alive_interval`: u64. QUIC keep-alive period in milliseconds; zero disables it. Default: `5000`.
    /// - `max_idle_timeout`: u64. Idle timeout in milliseconds; zero leaves Quinn's 30-second default. Default: `10000`.
    ///
    /// Certificate validation uses the configured QUIC server name, which defaults to
    /// `localhost` for connection strings. To use another certificate name, configure
    /// [`iggy_common::QuicClientConfigBuilder::with_server_name`] explicitly.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::builder_from_connection_string(
    ///     "iggy+quic://user:secret@localhost:8080\
    ///      ?tls_validate_certificate=true&heartbeat_interval=5s\
    ///      &reconnection_max_retries=unlimited&reconnection_interval=1s&reestablish_after=5s\
    ///      &response_buffer_size=64156564&max_concurrent_bidi_streams=10000\
    ///      &datagram_send_buffer_size=100000&initial_mtu=1200\
    ///      &send_window=100000&receive_window=100000\
    ///      &keep_alive_interval=5000&max_idle_timeout=10000",
    /// )?
    /// .build()?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// ## HTTP
    ///
    /// A REST transport. Iggy uses the `reqwest` crate to manage the HTTP client.
    /// Hence, transport specific configuration is abstracted away.
    ///
    /// Configurable options are:
    /// - `heartbeat_interval`: [`NonZeroIggyDuration`]. Client heartbeat period. Default: `5s`.
    /// - `retries`: u32. Number of retries when sending a request. Default: `3`.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::builder_from_connection_string(
    ///     "iggy+http://user:password@127.0.0.1:3000?heartbeat_interval=5s&retries=3",
    /// )?
    /// .build()?;
    /// client.login_user("user", "password").await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// ## WebSocket
    ///
    /// - `heartbeat_interval`: [`NonZeroIggyDuration`]. Client heartbeat period. Default: `5s`.
    /// - `reconnection_max_retries`: "unlimited" or u32. Retry passes after the initial endpoint pass. Default: `unlimited`.
    /// - `reconnection_retries`: deprecated alias for `reconnection_max_retries`. If both are supplied, the last value wins.
    /// - `reconnection_interval`: [`NonZeroIggyDuration`]. Full-jitter exponential backoff base, capped at 10 seconds. Default: `1s`.
    /// - `reestablish_after`: [`IggyDuration`]. Stable connection duration that resets the retry count and backoff. Default: `5s`.
    /// - `max_pending_operations`: positive usize. Active and retained mutations per session. Default: `256`.
    /// - `max_pending_operation_bytes`: positive usize. Frozen mutation headers and bodies. Default: `67108864` (64 MiB).
    /// - `read_buffer_size`: usize. Size of the read buffer in bytes. Default: `131072`.
    /// - `write_buffer_size`: usize. Size of the write buffer in bytes. Default: `131072`.
    /// - `max_write_buffer_size`: usize. Must exceed `write_buffer_size`. Default: `usize::MAX`.
    /// - `max_message_size`: usize. Maximum accepted message size in bytes. Default: `67108864`.
    /// - `max_frame_size`: usize. Maximum accepted frame size in bytes. Default: `16777216`.
    /// - `accept_unmasked_frames`: bool. Has no effect on client connections. Default: `false`.
    /// - `tls`: bool. Enable/disable TLS. Default: `false`; only `true` and `false` are accepted.
    /// - `tls_domain`: string. Server name to validate the certificate against. Default: unset.
    /// - `tls_ca_file`: filesystem path. PEM roots replacing the built-in roots. Default: unset.
    /// - `tls_validate_certificate`: bool. Verify the server certificate. Default: `false`; only `true` and `false` are accepted.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::builder_from_connection_string(
    ///     "iggy+ws://user:secret@localhost:8092\
    ///      ?heartbeat_interval=5s&reconnection_max_retries=unlimited&reconnection_interval=1s&reestablish_after=5s\
    ///      &read_buffer_size=131072&write_buffer_size=131072\
    ///      &max_message_size=67108864&max_frame_size=16777216&accept_unmasked_frames=false\
    ///      &tls=true&tls_domain=localhost&tls_ca_file=/etc/iggy/ca.pem&tls_validate_certificate=true",
    /// )?
    /// .build()?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`IggyError::InvalidConnectionString`] if the connection string is malformed.
    ///
    /// [`IggyDuration`]: crate::prelude::IggyDuration
    /// [`NonZeroIggyDuration`]: crate::prelude::NonZeroIggyDuration
    pub fn builder_from_connection_string(
        connection_string: &str,
    ) -> Result<IggyClientBuilder, IggyError> {
        IggyClientBuilder::from_connection_string(connection_string)
    }

    /// Creates a new `IggyClient` from an already-constructed transport client.
    ///
    /// Use this when you built the transport client yourself
    /// and want the full high-level `IggyClient` surface on top of it. To start
    /// from a connection string instead, prefer
    /// [`from_connection_string`](IggyClient::from_connection_string) or
    /// [`builder_from_connection_string`](IggyClient::builder_from_connection_string).
    /// To also attach a [`Partitioner`] or client-side [`EncryptorKind`], use
    /// [`create`].
    ///
    /// # Examples
    ///
    /// Build a [`TcpClient`] from a config, wrap it in a [`ClientWrapper`], and
    /// hand it to `IggyClient` for the full server API.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    /// use std::sync::Arc;
    ///
    /// # fn run() -> Result<(), IggyError> {
    /// let config = TcpClientConfigBuilder::new()
    ///     .with_server_address("127.0.0.1:8090".to_owned())
    ///     .build()?;
    /// let tcp_client = TcpClient::create(Arc::new(config))?;
    ///
    /// let client = IggyClient::new(ClientWrapper::Tcp(tcp_client));
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`create`]: IggyClient::create
    /// [`Partitioner`]: crate::prelude::Partitioner
    /// [`EncryptorKind`]: crate::prelude::EncryptorKind
    /// [`TcpClient`]: crate::prelude::TcpClient
    /// [`ClientWrapper`]: enum@crate::prelude::ClientWrapper
    pub fn new(client: ClientWrapper) -> Self {
        Self::create(client, None, None)
    }

    /// Creates a new `IggyClient` directly from a connection string.
    ///
    /// This is a shortcut for [`builder_from_connection_string`] followed by
    /// [`build`](IggyClientBuilder::build) when no partitioner or encryptor is
    /// needed.
    ///
    /// Refer to [`builder_from_connection_string`] for concise examples on how
    /// to use a connection string.
    /// To also attach a [`Partitioner`] or client-side [`EncryptorKind`], use
    /// [`create`].
    ///
    /// # Errors
    ///
    /// Returns [`IggyError::InvalidConnectionString`] if the connection string is
    /// malformed.
    ///
    /// [`builder_from_connection_string`]: IggyClient::builder_from_connection_string
    /// [`create`]: IggyClient::create
    pub fn from_connection_string(connection_string: &str) -> Result<Self, IggyError> {
        match ConnectionStringUtils::parse_protocol(connection_string)? {
            TransportProtocol::Tcp => Ok(Self::new(ClientWrapper::Tcp(
                TcpClient::from_connection_string(connection_string)?,
            ))),
            TransportProtocol::Quic => Ok(Self::new(ClientWrapper::Quic(
                QuicClient::from_connection_string(connection_string)?,
            ))),
            TransportProtocol::Http => Ok(Self::new(ClientWrapper::Http(
                HttpClient::from_connection_string(connection_string)?,
            ))),
            TransportProtocol::WebSocket => Ok(Self::new(ClientWrapper::WebSocket(
                WebSocketClient::from_connection_string(connection_string)?,
            ))),
        }
    }

    /// Creates a new `IggyClient` from a transport client, with an optional
    /// [`Partitioner`] and client-side [`EncryptorKind`].
    ///
    /// The partitioner picks the target partition for messages published without
    /// an explicit partition assigned to them. Note, that setting a [`Partitioner`] overrides a producer's
    /// [`Partitioning`](crate::prelude::Partitioning) the partition id is
    /// computed client-side and the partitioning strategy is forced to [`PartitioningKind::PartitionId`] using the computed ID.
    /// The encryptor encrypts payloads before they leave the client. Pass [`None`] for either to
    /// disable it, just as [`new`](IggyClient::new) does for both.
    ///
    /// # Examples
    ///
    /// Wrap a [`TcpClient`] together with a custom [`Partitioner`] and an
    /// AES-256-GCM payload [`EncryptorKind`].
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    /// use std::sync::Arc;
    ///
    /// // Routes every message to partition 1.
    /// #[derive(Debug)]
    /// struct FixedPartitioner;
    ///
    /// impl Partitioner for FixedPartitioner {
    ///     fn calculate_partition_id(
    ///         &self,
    ///         _stream_id: &Identifier,
    ///         _topic_id: &Identifier,
    ///         _messages: &[IggyMessage],
    ///     ) -> Result<u32, IggyError> {
    ///         Ok(1)
    ///     }
    /// }
    ///
    /// # fn run() -> Result<(), IggyError> {
    /// let tcp_client =
    ///     TcpClient::from_connection_string("iggy+tcp://user:secret@localhost:8090")?;
    ///
    /// let partitioner: Arc<dyn Partitioner> = Arc::new(FixedPartitioner);
    /// let encryptor = Arc::new(EncryptorKind::Aes256Gcm(Aes256GcmEncryptor::new(&[0u8; 32])?));
    ///
    /// let client = IggyClient::create(
    ///     ClientWrapper::Tcp(tcp_client),
    ///     Some(partitioner),
    ///     Some(encryptor),
    /// );
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`Partitioner`]: crate::prelude::Partitioner
    /// [`PartitioningKind::PartitionId`]: iggy_common::PartitioningKind::PartitionId
    /// [`EncryptorKind`]: crate::prelude::EncryptorKind
    /// [`TcpClient`]: crate::prelude::TcpClient
    /// [`ClientWrapper`]: enum@crate::prelude::ClientWrapper
    pub fn create(
        client: ClientWrapper,
        partitioner: Option<Arc<dyn Partitioner>>,
        encryptor: Option<Arc<EncryptorKind>>,
    ) -> Self {
        if partitioner.is_some() {
            info!("Partitioner is enabled.");
        }
        if encryptor.is_some() {
            info!("Client-side encryption is enabled.");
        }

        Self {
            client: Arc::new(client),
            partitioner,
            encryptor,
            heartbeat: Arc::default(),
        }
    }

    /// Returns a handle to the underlying transport client.
    ///
    /// The handle shares the connection with this `IggyClient` and with every
    /// producer, consumer and reader built from it, so on TCP, QUIC and WebSocket a
    /// `disconnect()` or `shutdown()` through the handle affects all of them.
    ///
    /// Prefer [`connect()`](Client::connect) and [`disconnect()`](Client::disconnect)
    /// of the `IggyClient` itself, which also manage its heartbeat. The methods of
    /// the handle do not manage that heartbeat, and without one a link that used up
    /// its retries stays down until the next `connect()` or explicit login.
    ///
    /// The handle also skips the [`EncryptorKind`] of this `IggyClient`, but not the
    /// one of an `IggyClient` that it wraps ([`ClientWrapper::Iggy`]), which still
    /// encrypts and decrypts. To use the encryptor of this `IggyClient`, send and poll
    /// through it, or through a producer, consumer or reader built from it. The
    /// [`Partitioner`] applies only to producers built with
    /// [`producer()`](IggyClient::producer).
    ///
    /// # Examples
    ///
    /// Reach the underlying transport directly, here to ping the server over
    /// the raw connection.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run(client: IggyClient) -> Result<(), IggyError> {
    /// client.client().ping().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn client(&self) -> Arc<ClientWrapper> {
        Arc::clone(&self.client)
    }

    /// Returns an [`IggyConsumerBuilder`] to build a standalone consumer.
    ///
    /// Copies the client and the encryptor registered with the [`IggyClient`]
    /// into a [`IggyConsumerBuilder`] and returns it.
    /// Sets the consumer to [`ConsumerKind::Consumer`], i.e. a single consumer,
    /// with the provided name.
    /// Registers a consumer for `stream` and `topic`. It reads the partitions of
    /// [`IggyConsumerBuilder::partitions`], which a standalone consumer requires.
    ///
    /// To get builder for a load-balanced consumer group, use
    /// [`consumer_group`](IggyClient::consumer_group) instead.
    ///
    /// Refer to the [`IggyConsumer`] type and the [`IggyConsumerBuilder`]
    /// for details on how a consumer can be configured.
    ///
    /// # Examples
    ///
    /// Connect a client, build a consumer of partitions 0 and 1, and configure
    /// it to store the processed positions every 10,000 messages or 5 s.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let consumer = client
    ///     .consumer("consumer_name", "stream_name", "topic_name")? // returns IggyConsumerBuilder from IggyClient
    ///     .partitions([0, 1])
    ///     .poll_options(PollOptions {
    ///         commit: CommitPolicy::Auto(AutoCommit::default()),
    ///         ..PollOptions::wait(IggyDuration::ONE_SECOND)
    ///     })
    ///     .polling_strategy(PollingStrategy::next())
    ///     .build(); // returns IggyConsumer from IggyConsumerBuilder
    /// # let _ = consumer;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`IggyError::InvalidIdentifier`] if `name`, `stream`, or `topic`
    /// is not a valid identifier.
    ///
    /// [`ConsumerKind::Consumer`]: crate::prelude::ConsumerKind::Consumer
    /// [`IggyConsumer`]: crate::prelude::IggyConsumer
    pub fn consumer(
        &self,
        name: &str,
        stream: &str,
        topic: &str,
    ) -> Result<IggyConsumerBuilder, IggyError> {
        Ok(IggyConsumerBuilder::new(
            self.client.clone(),
            name.to_owned(),
            Consumer::new(name.try_into()?),
            Identifier::named(stream)?,
            Identifier::named(topic)?,
            self.encryptor.clone(),
        )
        .with_heartbeat(Arc::clone(&self.heartbeat)))
    }

    /// Returns an [`IggyConsumerBuilder`] for a member of a consumer group.
    ///
    /// Copies the client and the encryptor registered with the [`IggyClient`]
    /// into a [`IggyConsumerBuilder`] and returns it.
    /// Sets the consumer to [`ConsumerKind::ConsumerGroup`], i.e. a member of a
    /// load-balanced group. The provided name identifies the group.
    /// Registers the member for every partition of `topic` in `stream`. The
    /// group then balances those partitions across its members, so each message is
    /// delivered to exactly one member. When consumers leave or join a group,
    /// rebalancing (re-assigning consumers to partitions) might deliver messages again
    /// in cases where they were polled, but the read did not commit yet.
    /// Since the new consumer starts reading from the last commit, messages are delivered
    /// at-least-once.
    ///
    /// For a consumer of chosen partitions, use
    /// [`consumer`](IggyClient::consumer) instead.
    ///
    /// Refer to the [`IggyConsumer`] type and the [`IggyConsumerBuilder`]
    /// for details on how a consumer can be configured.
    ///
    /// # Examples
    ///
    /// Connect a client, build a member of a consumer group, and configure it to
    /// let the server store the offset of each batch that it reads.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let consumer = client
    ///     .consumer_group("group_name", "stream_name", "topic_name")? // returns IggyConsumerBuilder from IggyClient
    ///     .poll_options(PollOptions {
    ///         commit: CommitPolicy::OnRead,
    ///         ..PollOptions::wait(IggyDuration::ONE_SECOND)
    ///     })
    ///     .polling_strategy(PollingStrategy::next())
    ///     .build(); // returns IggyConsumer from IggyConsumerBuilder
    /// # let _ = consumer;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`IggyError::InvalidIdentifier`] if `name`, `stream`, or `topic`
    /// is not a valid identifier.
    ///
    /// [`ConsumerKind::ConsumerGroup`]: crate::prelude::ConsumerKind::ConsumerGroup
    /// [`IggyConsumer`]: crate::prelude::IggyConsumer
    pub fn consumer_group(
        &self,
        name: &str,
        stream: &str,
        topic: &str,
    ) -> Result<IggyConsumerBuilder, IggyError> {
        Ok(IggyConsumerBuilder::new(
            self.client.clone(),
            name.to_owned(),
            Consumer::group(Identifier::named(name)?),
            Identifier::named(stream)?,
            Identifier::named(topic)?,
            self.encryptor.clone(),
        )
        .with_heartbeat(Arc::clone(&self.heartbeat)))
    }

    /// Returns a [`ReaderBuilder`] for a [`PartitionReader`] of `topic` in `stream`, which reads
    /// as `consumer` and decodes with the encryptor of the client.
    ///
    /// A standalone [`Consumer`] reads the partitions of [`ReaderBuilder::partitions`]. A
    /// consumer group reads the assignment of its member.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let (stream, topic) = (Identifier::named("orders")?, Identifier::named("events")?);
    /// let mut reader = client
    ///     .reader(&stream, &topic, &Consumer::new(Identifier::named("audit")?))
    ///     .partitions(0..8)
    ///     .build()
    ///     .await?;
    /// let batch = reader.next().await?;
    /// if let Some(checkpoint) = batch.checkpoint() {
    ///     reader.commit(checkpoint).await?;
    /// }
    /// reader.close().await
    /// # }
    /// ```
    ///
    /// [`PartitionReader`]: crate::prelude::PartitionReader
    #[must_use]
    pub fn reader(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        consumer: &Consumer,
    ) -> ReaderBuilder {
        ReaderBuilder::new(
            self.client.clone(),
            stream.clone(),
            topic.clone(),
            consumer.clone(),
            self.encryptor.clone(),
        )
        .with_heartbeat(Arc::clone(&self.heartbeat))
    }

    /// Returns an [`IggyProducerBuilder`].
    ///
    /// Copies the client and the encryptor registered with the [`IggyClient`]
    /// into a [`IggyProducerBuilder`] and returns it.
    ///
    /// Binds a producer to the provided stream and topic.
    /// Refer to the [`IggyProducer`] type and the [`IggyProducerBuilder`]
    /// for details on how a producer can be configured.
    ///
    /// # Examples
    ///
    /// Connect a client, build a producer that creates the topic if it is
    /// missing, then publish a message.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    /// use std::str::FromStr;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let producer = client
    ///     .producer("stream_name", "topic_name")?
    ///     .topic_durability(iggy::prelude::Durability::Persisted)
    ///     .partitioning(Partitioning::balanced())
    ///     .create_topic_if_not_exists(
    ///         3,
    ///         IggyExpiry::ServerDefault,
    ///         MaxTopicSize::ServerDefault,
    ///     )
    ///     .build(); // returns IggyProducer from IggyProducerBuilder
    /// producer.init().await?;
    /// producer
    ///     .send(vec![IggyMessage::from_str("our-first-message")?])
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`IggyError::InvalidIdentifier`] if `stream` or `topic` is not a
    /// valid identifier.
    ///
    /// [`IggyProducer`]: crate::prelude::IggyProducer
    pub fn producer(&self, stream: &str, topic: &str) -> Result<IggyProducerBuilder, IggyError> {
        Ok(IggyProducerBuilder::new(
            self.client.clone(),
            Identifier::named(stream)?,
            stream.to_owned(),
            Identifier::named(topic)?,
            topic.to_owned(),
            self.encryptor.clone(),
            self.partitioner.clone(),
        )
        .with_heartbeat(Arc::clone(&self.heartbeat)))
    }

    /// Returns the current [`ConnectionInfo`].
    ///
    /// The transport protocol and the server address the client is connected to.
    ///
    /// # Examples
    ///
    /// Connect a client and print the transport protocol and server address it
    /// is connected to.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let info = client.get_connection_info().await;
    /// println!("connected to {} over {}", info.server_address, info.protocol);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_connection_info(&self) -> ConnectionInfo {
        self.client.get_connection_info().await
    }

    /// Sends a raw binary command (`code` plus serialized `payload`) and returns
    /// the raw response payload.
    ///
    /// Use this method for commands the typed API does not cover, for
    /// example a command you added to a forked server.
    ///
    /// `code` selects the command. Available codes are defined in
    /// [`iggy_binary_protocol::codes`]
    ///
    /// `payload` is the command body already serialized in the Iggy wire format,
    /// and the returned [`Bytes`] is the raw response body in that same format,
    /// which you need to decode yourself. The wire frame that carries both (length, code,
    /// status) is documented at the [`iggy_binary_protocol`]. You pass
    /// and receive only the payload, the transport configured with the client frames it.
    ///
    /// Only the binary transports (TCP, QUIC, WebSocket) have a raw binary path.
    /// The HTTP counterpart is
    /// [`send_http_request`](IggyClient::send_http_request).
    ///
    /// Partition commands carry the partition context the typed API would send.
    /// `SendMessages` with an explicit partition id captures one from
    /// `GetPartitionRoute` and caches it. `PollMessages`, `StoreConsumerOffset` and
    /// `DeleteConsumerOffset` are routed like their typed calls and take the
    /// context their route reports, so after another client deleted and
    /// recreated the partition, one call can fail with
    /// [`IggyError::HistoryUnavailable`]
    /// ([`IggyError::ConsumerGroupPartitionNotOwned`] for a consumer group).
    /// The failed route is dropped and the next call routes again. See
    /// [`BinaryTransport::send_raw_with_response`].
    ///
    /// # Examples
    ///
    /// Ping the server over the raw binary path. `PING_CODE` takes an empty
    /// payload and the server replies with an empty payload.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    /// use iggy_binary_protocol::codes::PING_CODE;
    /// use bytes::Bytes;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let response = client.send_binary_request(PING_CODE, Bytes::new()).await?;
    /// assert!(response.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// [`IggyError::InvalidCommand`] if `code` is one of the session-control
    /// codes (login, logout, and register). Use the typed `login_user` /
    /// `logout_user` methods so the SDK's session state stays correct.
    /// The same error, before anything is sent, if the payload of a partition
    /// command does not decode.
    /// [`IggyError::FeatureUnavailable`] on the HTTP transport, which has no
    /// binary path, and before anything is sent for `SendMessages` with
    /// `Balanced` or `MessagesKey` partitioning. Use
    /// [`send_messages`](crate::prelude::MessageClient::send_messages) or an
    /// explicit partition id.
    ///
    /// [`iggy_binary_protocol`]: iggy_binary_protocol
    /// [`iggy_binary_protocol::codes`]: iggy_binary_protocol::codes
    pub async fn send_binary_request(&self, code: u32, payload: Bytes) -> Result<Bytes, IggyError> {
        if SESSION_CONTROL_CODES.contains(&code) {
            return Err(IggyError::InvalidCommand);
        }
        super::with_client!(self, client => match client {
            ClientWrapper::Tcp(client) => client.send_raw_with_response(code, payload).await,
            ClientWrapper::Quic(client) => client.send_raw_with_response(code, payload).await,
            ClientWrapper::WebSocket(client) => client.send_raw_with_response(code, payload).await,
            ClientWrapper::Http(_) | ClientWrapper::Iggy(_) => Err(IggyError::FeatureUnavailable),
        })
    }

    /// Sends a raw binary request with a caller-supplied deadline.
    ///
    /// The deadline covers routing, admission and retries.
    /// An earlier enclosing operation deadline still applies. Routing, cancellation
    /// and error handling follow [`Self::send_binary_request`].
    ///
    /// # Errors
    ///
    /// The errors of [`Self::send_binary_request`], where `deadline`, or an earlier
    /// enclosing one, is the deadline of the call.
    pub async fn send_binary_request_with_deadline(
        &self,
        code: u32,
        payload: Bytes,
        deadline: Instant,
    ) -> Result<Bytes, IggyError> {
        iggy_common::with_binary_deadline(deadline.into(), self.send_binary_request(code, payload))
            .await
    }

    /// Sends a raw request to the replica `replica_id` and returns its raw
    /// reply body.
    ///
    /// [`send_binary_request`](IggyClient::send_binary_request) lets the client
    /// pick the replica, the metadata primary for any command it does not
    /// route by partition. This function sends to the replica the caller names,
    /// for example to read the stats each node keeps for itself. Replica ids
    /// are the ones [`get_cluster_metadata`](crate::prelude::ClusterClient::get_cluster_metadata)
    /// returns. The request carries the session's metadata watermark, so the
    /// replica answers once it applied the metadata the session saw. The reply
    /// is that replica's own, a refusal such as [`IggyError::NotPrimary`]
    /// included: nothing is retried on another replica. A replica that is
    /// reconnecting is waited for within the operation deadline.
    ///
    /// # Examples
    ///
    /// Read the stats of replica 1.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    /// use iggy_binary_protocol::codes::GET_STATS_CODE;
    /// use bytes::Bytes;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+tcp://user:secret@localhost:8090",
    /// )?;
    /// client.connect().await?;
    ///
    /// let stats = client
    ///     .send_binary_request_to_replica(GET_STATS_CODE, Bytes::new(), 1)
    ///     .await?;
    /// # let _ = stats;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// [`IggyError::InvalidCommand`] before anything is sent if `code` is a
    /// session-control code, a replicated command, a poll, a fetch, a
    /// deferred-request cancel, or a consumer-offset read. Writes and partition reads reach their primary through the typed
    /// API and [`send_binary_request`](IggyClient::send_binary_request).
    /// [`IggyError::InvalidIdentifier`] if the roster does not name
    /// `replica_id`, or names it without an endpoint for this transport.
    /// [`IggyError::TransientNotAccepted`] if the replica stays unreachable
    /// until the deadline. [`IggyError::TransientNotCommitted`] if a link was
    /// lost after the request was written and no later attempt got a reply,
    /// because the replica may have run it. [`IggyError::FeatureUnavailable`]
    /// on the HTTP transport, which has no binary path.
    pub async fn send_binary_request_to_replica(
        &self,
        code: u32,
        payload: Bytes,
        replica_id: u8,
    ) -> Result<Bytes, IggyError> {
        if SESSION_CONTROL_CODES.contains(&code) {
            return Err(IggyError::InvalidCommand);
        }
        super::with_client!(self, client => match client {
            ClientWrapper::Tcp(client) => client.send_raw_to_replica(code, payload, replica_id).await,
            ClientWrapper::Quic(client) => client.send_raw_to_replica(code, payload, replica_id).await,
            ClientWrapper::WebSocket(client) => {
                client.send_raw_to_replica(code, payload, replica_id).await
            }
            ClientWrapper::Http(_) | ClientWrapper::Iggy(_) => Err(IggyError::FeatureUnavailable),
        })
    }

    /// Attempt a non-replicated request once on the selected replica. A caller
    /// coordinating several replicas can advance to the next one on a refusal.
    ///
    /// # Errors
    ///
    /// As [`Self::send_binary_request_to_replica`], returning a transient error
    /// immediately when the attempt would need a retry. If the replica has
    /// no ready link, the call can return [`IggyError::TransientNotAccepted`]
    /// without sending the command. It does not wait for a link to become ready.
    pub async fn send_binary_request_to_replica_once(
        &self,
        code: u32,
        payload: Bytes,
        replica_id: u8,
    ) -> Result<Bytes, IggyError> {
        if SESSION_CONTROL_CODES.contains(&code) {
            return Err(IggyError::InvalidCommand);
        }
        super::with_client!(self, client => match client {
            ClientWrapper::Tcp(client) => client.driver.send_to_replica_once(code, payload, replica_id).await,
            ClientWrapper::Quic(client) => client.driver.send_to_replica_once(code, payload, replica_id).await,
            ClientWrapper::WebSocket(client) => client.driver.send_to_replica_once(code, payload, replica_id).await,
            ClientWrapper::Http(_) | ClientWrapper::Iggy(_) => Err(IggyError::FeatureUnavailable),
        })
    }

    /// Sends a raw binary request to a named replica with a caller-supplied deadline.
    ///
    /// The deadline covers connection setup and the reply.
    /// An earlier enclosing operation deadline still applies. The command restrictions
    /// and error handling follow [`Self::send_binary_request_to_replica`].
    ///
    /// # Errors
    ///
    /// The errors of [`Self::send_binary_request_to_replica`], where `deadline`, or an
    /// earlier enclosing one, is the deadline of the call.
    pub async fn send_binary_request_to_replica_with_deadline(
        &self,
        code: u32,
        payload: Bytes,
        replica_id: u8,
        deadline: Instant,
    ) -> Result<Bytes, IggyError> {
        iggy_common::with_binary_deadline(
            deadline.into(),
            self.send_binary_request_to_replica(code, payload, replica_id),
        )
        .await
    }

    /// Invokes a HTTP endpoint and returns the raw response body.
    ///
    /// This is the HTTP counterpart to
    /// [`send_binary_request`](IggyClient::send_binary_request).
    ///
    /// `method` is the HTTP verb and `path` is joined onto the
    /// client's configured API URL, e.g. `/streams`.
    /// `body` (if needed) is sent as-is as the request body. The client
    /// attaches its bearer token. The returned [`Bytes`] is the raw response body
    /// for a response, which you decode yourself.
    ///
    /// # Examples
    ///
    /// Fetch the server's stats over the raw HTTP path with a `GET` and no body.
    ///
    /// ```no_run
    /// use iggy::prelude::*;
    ///
    /// # async fn run() -> Result<(), IggyError> {
    /// let client = IggyClient::from_connection_string(
    ///     "iggy+http://user:secret@localhost:3000",
    /// )?;
    /// client.login_user("user", "password").await?;
    ///
    /// let response = client
    ///     .send_http_request(HttpMethod::Get, "/stats", None)
    ///     .await?;
    /// // `response` is the raw JSON body, decode it however required.
    /// # let _ = response;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`IggyError::FeatureUnavailable`] on the TCP, QUIC, and WebSocket
    /// transports, which have no HTTP path.
    pub async fn send_http_request(
        &self,
        method: HttpMethod,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<Bytes, IggyError> {
        match &*self.client {
            ClientWrapper::Http(client) => client.send_http_request(method, path, body).await,
            ClientWrapper::Tcp(_)
            | ClientWrapper::Quic(_)
            | ClientWrapper::WebSocket(_)
            | ClientWrapper::Iggy(_) => Err(IggyError::FeatureUnavailable),
        }
    }

    /// [`Client::resolve_operation`], which also tells when no later replay can prove the
    /// outcome of `op`.
    ///
    /// The server can refuse a replay for good, for example after the topic of the operation was
    /// deleted. [`Client::resolve_operation`] then returns `OperationUncertain(op)` each time, as
    /// it does while the server is away. This method returns [`ReplayError::Refused`] instead, and
    /// [`ReplayError::OutOfSequence`] for a batch that does not follow the last one of its
    /// producer. In both cases the operation stays retained and keeps its lane, so a caller that
    /// gives up calls [`Client::abandon_operation`].
    ///
    /// The deadline covers the retries. An earlier enclosing operation
    /// deadline still applies.
    ///
    /// # Errors
    ///
    /// [`ReplayError::Refused`] or [`ReplayError::OutOfSequence`] with the refusal, and else
    /// [`ReplayError::Failed`] with the error that [`Client::resolve_operation`] returns.
    pub async fn replay_operation(&self, op: u64, deadline: Instant) -> Result<(), ReplayError> {
        iggy_common::with_binary_deadline(deadline.into(), async {
            self.client
                .replay_operation(op, iggy_common::binary_operation_deadline().into_std())
                .await
        })
        .await
        .map_err(|failure| match failure.refusal() {
            None => ReplayError::Failed(failure.error),
            Some(
                refusal @ (IggyError::ProducerSequenceOutOfOrder | IggyError::ProducerUnknown),
            ) => ReplayError::OutOfSequence(refusal.clone()),
            Some(refusal) => ReplayError::Refused(refusal.clone()),
        })
    }
}

/// Why [`IggyClient::replay_operation`] proved no successful commit.
#[derive(Debug, Clone, PartialEq)]
pub enum ReplayError {
    /// The error that [`Client::resolve_operation`] returns for the replay. After
    /// `OperationUncertain`, a later replay can still prove the outcome.
    Failed(IggyError),
    /// The partition refused the batch of an idempotent producer, because it does not follow the
    /// last one that the partition holds: [`IggyError::ProducerSequenceOutOfOrder`] or
    /// [`IggyError::ProducerUnknown`]. If the batch before it is still on its way, a later replay
    /// can succeed once that one arrived, but it cannot take the lane that this operation keeps.
    /// If the partition holds newer batches, or dropped the producer, each later replay meets the
    /// refusal again.
    OutOfSequence(IggyError),
    /// The refusal that each later replay meets again, unless its cause goes away, such as a
    /// missing permission. The outcome stays unknown.
    Refused(IggyError),
}

impl Display for ReplayError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(error) => Display::fmt(error, f),
            Self::OutOfSequence(refusal) => write!(f, "the server refused this replay: {refusal}"),
            Self::Refused(refusal) => write!(f, "the server refuses each replay: {refusal}"),
        }
    }
}

impl Error for ReplayError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Failed(error) | Self::OutOfSequence(error) | Self::Refused(error) => Some(error),
        }
    }
}

impl IggyClient {
    async fn start_heartbeat(&self) {
        let heartbeat_interval = self.client.heartbeat_interval().await;
        let mut heartbeat = self.heartbeat();
        if heartbeat.stopped
            || heartbeat
                .handle
                .as_ref()
                .is_some_and(|handle| !handle.is_finished())
        {
            return;
        }

        drop(heartbeat.handle.take());
        let client = self.client.clone();
        heartbeat.handle = Some(spawn(async move {
            loop {
                debug!("Sending the heartbeat...");
                let keepalive = client.keepalive().await;
                let next_tick = tokio::time::Instant::now() + heartbeat_interval.get_duration();
                match keepalive {
                    Err(error) => {
                        error!("There was an error when sending a heartbeat. {error}");
                        if error == IggyError::ClientShutdown {
                            warn!("The client has been shut down - stopping the heartbeat.");
                            return;
                        }
                    }
                    Ok(true) => {
                        debug!("Heartbeat was sent successfully.");
                        // Picks up a widened assignment without waiting for an ownership-fence rejection.
                        // All groups share the time until the next tick, so syncs that the
                        // coordinator leaves unanswered never delay the keepalive, which
                        // restarts the stopped links.
                        let refresh = client.refresh_consumer_group_assignments();
                        if timeout_at(next_tick, refresh).await.is_err() {
                            warn!(
                                "The consumer group assignments were not refreshed before the next heartbeat."
                            );
                        }
                    }
                    Ok(false) => {}
                }
                sleep_until(next_tick).await;
            }
        }));
    }

    fn stop_heartbeat(&self) -> Option<JoinHandle<()>> {
        self.heartbeat.stop()
    }

    fn heartbeat(&self) -> MutexGuard<'_, Heartbeat> {
        self.heartbeat.lock()
    }
}

#[async_trait]
impl Client for IggyClient {
    async fn connect(&self) -> Result<(), IggyError> {
        self.heartbeat().stopped = false;
        self.client.connect().await?;
        self.start_heartbeat().await;
        Ok(())
    }

    /// Stops the binary client's heartbeat. An explicit login can reconnect,
    /// but only [`connect`](Client::connect) restarts the heartbeat.
    async fn disconnect(&self) -> Result<(), IggyError> {
        // HTTP keeps no connection, so its disconnect changes nothing and the
        // heartbeat keeps running.
        let is_http = matches!(&*self.client, ClientWrapper::Http(_));
        // A heartbeat ping on a disconnected client only logs errors, and on
        // QUIC a redial it starts during the disconnect blocks the call. The
        // aborted task is awaited, so a reconnect it owned is over before the
        // transport tears down. Only `connect` starts the heartbeat again.
        if !is_http && let Some(handle) = self.stop_heartbeat() {
            handle.abort();
            // The result only tells how the task ended, and it has ended either way.
            let _: Option<()> = handle.await.ok();
        }
        self.client.disconnect().await
    }

    async fn shutdown(&self) -> Result<(), IggyError> {
        if let Some(handle) = self.stop_heartbeat() {
            handle.abort();
            let _: Option<()> = handle.await.ok();
        }
        self.client.shutdown().await
    }

    async fn subscribe_events(&self) -> Receiver<DiagnosticEvent> {
        self.client.subscribe_events().await
    }

    async fn resolve_operation(&self, op: u64, deadline: Instant) -> Result<(), IggyError> {
        iggy_common::with_binary_deadline(deadline.into(), async {
            // An enclosing deadline can be earlier, and the driver takes only the one it gets.
            let stop = iggy_common::binary_operation_deadline();
            self.client.resolve_operation(op, stop.into_std()).await
        })
        .await
    }

    async fn abandon_operation(&self, op: u64) -> Result<(), IggyError> {
        super::with_client!(self, client => client.abandon_operation(op).await)
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::clients::producer_config::DirectConfig;
    use crate::links::fake_cluster::{
        Answer, FakeCluster, connected, connected_with, endpoint, eventually,
    };
    use crate::links::test_support::LOCALHOST;
    use crate::links::{OPERATION_TIMEOUT, ReconnectPolicy};
    use iggy_binary_protocol::codes::{
        CREATE_STREAM_CODE, GET_STATS_CODE, LOGIN_REGISTER_CODE, PING_CODE, SEND_MESSAGES_CODE,
        SYNC_CONSUMER_GROUP_CODE,
    };
    use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
    use iggy_common::{
        BatchProducer, IggyMessage, MessageClient, Partitioning, PersonalAccessTokenClient,
        StreamClient, StreamCreateOptions, TcpClientConfig, TcpClientReconnectionConfig,
        UserClient,
    };
    use std::iter::repeat_n;
    use std::str::FromStr;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::time::sleep;

    #[tokio::test(start_paused = true)]
    async fn given_a_raw_request_with_a_long_deadline_when_the_reply_is_late_should_return_it() {
        const CUSTOM_CODE: u32 = u32::MAX;
        for replica in [None, Some(1)] {
            let cluster = FakeCluster::new(2);
            let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
                connected(&cluster, 1).await,
            )));
            let destination = replica.unwrap_or(0);
            let payload = Bytes::from_static(b"request");
            let response = Bytes::from_static(b"response");
            cluster.script(
                &endpoint(destination),
                CUSTOM_CODE,
                [Answer::Body(response.to_vec())],
            );
            cluster.hold(CUSTOM_CODE);
            let started = tokio::time::Instant::now();
            let deadline = started + Duration::from_secs(60);
            let request = async {
                match replica {
                    None => {
                        client
                            .send_binary_request_with_deadline(
                                CUSTOM_CODE,
                                payload.clone(),
                                deadline.into_std(),
                            )
                            .await
                    }
                    Some(replica) => {
                        client
                            .send_binary_request_to_replica_with_deadline(
                                CUSTOM_CODE,
                                payload.clone(),
                                replica,
                                deadline.into_std(),
                            )
                            .await
                    }
                }
            };
            let (result, ()) = tokio::join!(request, async {
                eventually("the raw request reaches its destination", || {
                    cluster.count(CUSTOM_CODE) == 1
                })
                .await;
                sleep(Duration::from_secs(45)).await;
                cluster.release(CUSTOM_CODE);
            });
            assert_eq!(result, Ok(response));
            assert!(tokio::time::Instant::now() - started > OPERATION_TIMEOUT);
            let received = cluster.received(CUSTOM_CODE);
            assert_eq!(received.len(), 1);
            assert_eq!(received[0].endpoint, endpoint(destination));
            assert_eq!(received[0].body, payload);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_client_that_owes_its_sign_in_when_a_request_waits_should_expire_without_sending()
     {
        for replica in [None, Some(1)] {
            let cluster = FakeCluster::new(2);
            let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
                connected(&cluster, 2).await,
            )));
            cluster.script(
                &endpoint(replica.unwrap_or(0)),
                GET_STATS_CODE,
                [Answer::Body(Vec::new())],
            );
            let request = async |deadline: tokio::time::Instant| match replica {
                None => {
                    client
                        .send_binary_request_with_deadline(
                            GET_STATS_CODE,
                            Bytes::new(),
                            deadline.into_std(),
                        )
                        .await
                }
                Some(replica) => {
                    client
                        .send_binary_request_to_replica_with_deadline(
                            GET_STATS_CODE,
                            Bytes::new(),
                            replica,
                            deadline.into_std(),
                        )
                        .await
                }
            };
            cluster
                .held_registers
                .lock()
                .unwrap()
                .insert("iggy".to_owned());
            *cluster.session.lock().unwrap() = None;
            cluster.drop_connections(&endpoint(0));
            eventually("the client signs in again", || {
                cluster.count(LOGIN_REGISTER_CODE) == 2
            })
            .await;

            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let expired = request(deadline).await;

            assert_eq!(expired, Err(IggyError::TransientNotAccepted));
            assert_eq!(tokio::time::Instant::now(), deadline);
            assert_eq!(cluster.count(GET_STATS_CODE), 0);

            // The same request goes out once the sign-in ends, so only the wait held it back.
            cluster.held_registers.lock().unwrap().clear();
            let served = request(tokio::time::Instant::now() + OPERATION_TIMEOUT).await;

            assert_eq!(served, Ok(Bytes::new()));
            assert_eq!(cluster.count(GET_STATS_CODE), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_enclosing_deadline_when_a_raw_request_asks_for_longer_should_keep_the_earlier_budget()
     {
        for replica in [None, Some(1)] {
            let cluster = FakeCluster::new(2);
            let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
                connected(&cluster, 1).await,
            )));
            let started = tokio::time::Instant::now();
            let outer = started + Duration::from_secs(5);
            let requested = started + Duration::from_secs(60);
            let result = iggy_common::with_binary_deadline(outer, async {
                match replica {
                    None => {
                        client
                            .send_binary_request_with_deadline(
                                GET_STATS_CODE,
                                Bytes::new(),
                                requested.into_std(),
                            )
                            .await
                    }
                    Some(replica) => {
                        client
                            .send_binary_request_to_replica_with_deadline(
                                GET_STATS_CODE,
                                Bytes::new(),
                                replica,
                                requested.into_std(),
                            )
                            .await
                    }
                }
            })
            .await;
            assert_eq!(result, Err(IggyError::TransientNotCommitted));
            assert_eq!(tokio::time::Instant::now(), outer);
            assert_eq!(cluster.count(GET_STATS_CODE), 1);
            assert!(iggy_common::binary_operation_deadline() > outer);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_expired_raw_request_deadline_when_called_should_send_nothing() {
        for replica in [None, Some(1)] {
            let cluster = FakeCluster::new(2);
            let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
                connected(&cluster, 1).await,
            )));
            let deadline = (tokio::time::Instant::now() - Duration::from_secs(1)).into_std();
            let result = match replica {
                None => {
                    client
                        .send_binary_request_with_deadline(GET_STATS_CODE, Bytes::new(), deadline)
                        .await
                }
                Some(replica) => {
                    client
                        .send_binary_request_to_replica_with_deadline(
                            GET_STATS_CODE,
                            Bytes::new(),
                            replica,
                            deadline,
                        )
                        .await
                }
            };
            assert_eq!(result, Err(IggyError::TransientNotAccepted));
            assert_eq!(cluster.count(GET_STATS_CODE), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_unsupported_raw_request_when_refused_should_keep_standard_requests_working() {
        const CUSTOM_CODE: u32 = u32::MAX;
        for replica in [None, Some(1)] {
            let cluster = FakeCluster::new(2);
            let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
                connected(&cluster, 1).await,
            )));
            cluster.script(
                &endpoint(replica.unwrap_or(0)),
                CUSTOM_CODE,
                [Answer::Refuse(IggyError::InvalidCommand)],
            );
            let deadline = (tokio::time::Instant::now() + Duration::from_secs(60)).into_std();
            let result = match replica {
                None => {
                    client
                        .send_binary_request_with_deadline(CUSTOM_CODE, Bytes::new(), deadline)
                        .await
                }
                Some(replica) => {
                    client
                        .send_binary_request_to_replica_with_deadline(
                            CUSTOM_CODE,
                            Bytes::new(),
                            replica,
                            deadline,
                        )
                        .await
                }
            };
            assert_eq!(result, Err(IggyError::InvalidCommand));
            assert_eq!(cluster.count(CUSTOM_CODE), 1);
            assert_eq!(client.ping().await, Ok(()));
            assert_eq!(cluster.count(PING_CODE), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_producer_when_the_handle_of_its_client_shuts_down_should_fail_with_the_client()
    {
        let cluster = FakeCluster::new(1);
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            connected(&cluster, 1).await,
        )));
        let producer = client.producer("stream", "topic").unwrap().build();
        assert_eq!(client.ping().await, Ok(()));

        client.client().shutdown().await.unwrap();

        assert_eq!(client.ping().await, Err(IggyError::ClientShutdown));
        let sent = producer
            .send_one(IggyMessage::from_str("message").unwrap())
            .await;
        drop(producer);
        let Err(IggyError::ProducerSendFailed { cause, .. }) = sent else {
            panic!("a send after the shutdown must fail: {sent:?}");
        };
        assert_eq!(*cause, IggyError::ClientShutdown);
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_silent_server_when_resolving_an_operation_should_end_by_the_given_deadline_and_retain_it()
     {
        let cluster = FakeCluster::new(1);
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            connected(&cluster, 1).await,
        )));
        cluster.script(
            &endpoint(0),
            CREATE_STREAM_CODE,
            [Answer::Silence, Answer::Silence],
        );
        let created = client
            .create_stream("stream", &StreamCreateOptions::default())
            .await;
        let Err(IggyError::OperationUncertain(op)) = created else {
            panic!("a sent mutation must return its retained operation identity");
        };
        let budget = Duration::from_secs(5);
        let start = tokio::time::Instant::now();

        let resolved = client
            .resolve_operation(op, (start + budget).into_std())
            .await;

        assert_eq!(resolved, Err(IggyError::OperationUncertain(op)));
        assert_eq!(start.elapsed(), budget);
        assert_eq!(
            cluster.count(CREATE_STREAM_CODE),
            2,
            "the create and its replay"
        );
        assert!(client.client.retains_operation(op));
    }

    /// `OperationUncertain` alone would make a caller replay such an operation without end.
    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_operation_when_its_replay_is_refused_should_tell_a_refusal_for_good()
     {
        let cluster = FakeCluster::new(1);
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            connected(&cluster, 1).await,
        )));
        let refuse = || Answer::Refuse(IggyError::Unauthorized);
        cluster.script(
            &endpoint(0),
            CREATE_STREAM_CODE,
            [Answer::Silence, Answer::Silence, refuse(), refuse()],
        );
        let created = client
            .create_stream("stream", &StreamCreateOptions::default())
            .await;
        let Err(IggyError::OperationUncertain(op)) = created else {
            panic!("a sent mutation must return its retained operation identity");
        };
        let soon = || (tokio::time::Instant::now() + Duration::from_secs(5)).into_std();
        let uncertain = IggyError::OperationUncertain(op);

        assert_eq!(
            client.replay_operation(op, soon()).await,
            Err(ReplayError::Failed(uncertain.clone())),
            "no answer: a later replay can prove it"
        );
        assert_eq!(
            client.replay_operation(op, soon()).await,
            Err(ReplayError::Refused(IggyError::Unauthorized))
        );
        assert_eq!(
            client.resolve_operation(op, soon()).await,
            Err(uncertain),
            "the refusal released nothing"
        );
        client.abandon_operation(op).await.unwrap();
        assert_eq!(
            client.replay_operation(op, soon()).await,
            Err(ReplayError::Failed(IggyError::OperationNotRetained(op)))
        );
    }

    /// A caller that takes the gap for a refusal for good would give up a batch that the server
    /// takes once the missing one arrived.
    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_batch_when_the_one_before_it_is_missing_should_tell_that_a_later_replay_can_succeed()
     {
        let cluster = FakeCluster::new(1);
        *cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
            incarnation: 7,
            configuration_epoch: 0,
            metadata_op: 11,
            view: 0,
            partitions_count: 1,
            primary_replica: 0,
        });
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            connected(&cluster, 1).await,
        )));
        let gaps = [
            IggyError::ProducerSequenceOutOfOrder,
            IggyError::ProducerUnknown,
        ];
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Silence,
                Answer::Refuse(gaps[0].clone()),
                Answer::Refuse(gaps[1].clone()),
                Answer::CommitBody(1, Vec::new()),
            ],
        );
        let sent = client
            .send_producer_messages(
                &Identifier::numeric(1).unwrap(),
                &Identifier::numeric(1).unwrap(),
                0,
                BatchProducer::new(9_000, 0, 5).unwrap(),
                &mut [IggyMessage::from_str("late").unwrap()],
            )
            .await;
        let Err(IggyError::OperationUncertain(op)) = sent else {
            panic!("a send without an answer must return its retained operation identity");
        };
        let soon = || (tokio::time::Instant::now() + Duration::from_secs(5)).into_std();

        for gap in gaps {
            assert_eq!(
                client.replay_operation(op, soon()).await,
                Err(ReplayError::OutOfSequence(gap))
            );
        }
        assert_eq!(client.replay_operation(op, soon()).await, Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_earlier_enclosing_deadline_when_a_nested_client_replays_should_stop_every_wait_by_it()
     {
        let cluster = FakeCluster::new(1);
        let inner = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            connected(&cluster, 1).await,
        )));
        let outer = IggyClient::new(ClientWrapper::Iggy(inner));
        cluster.script(
            &endpoint(0),
            CREATE_STREAM_CODE,
            [Answer::Silence, Answer::Silence, Answer::Silence],
        );
        let created = outer
            .create_stream("stream", &StreamCreateOptions::default())
            .await;
        let Err(IggyError::OperationUncertain(op)) = created else {
            panic!("a sent mutation must return its retained operation identity");
        };
        let budget = Duration::from_secs(5);
        let uncertain = IggyError::OperationUncertain(op);

        let start = tokio::time::Instant::now();
        let later = (start + OPERATION_TIMEOUT).into_std();
        assert_eq!(
            iggy_common::with_binary_deadline(start + budget, outer.replay_operation(op, later))
                .await,
            Err(ReplayError::Failed(uncertain.clone()))
        );
        assert_eq!(start.elapsed(), budget);
        assert_eq!(
            iggy_common::with_binary_deadline(
                start + budget * 2,
                outer.resolve_operation(op, later)
            )
            .await,
            Err(uncertain)
        );
        assert_eq!(start.elapsed(), budget * 2);
    }

    #[test]
    fn should_construct_http_clients_from_fully_qualified_and_unicode_hostnames() {
        for hostname in ["iggy.example.com.", "例子.example"] {
            let connection_string = format!("iggy+http://user:secret@{hostname}:3000");
            let client = IggyClient::from_connection_string(&connection_string);
            assert!(
                client.is_ok(),
                "Failed to construct HTTP client for {hostname}"
            );
        }
    }

    #[tokio::test]
    async fn should_construct_clients_from_ipv6_connection_strings() {
        for authority in ["user:secret@[::1]", "iggypat-1234567890abcdef@[::1]"] {
            for (scheme, port) in [
                ("iggy", 8090),
                ("iggy+tcp", 8090),
                ("iggy+quic", 8080),
                ("iggy+http", 3000),
                ("iggy+ws", 8092),
            ] {
                let connection_string = format!("{scheme}://{authority}:{port}");
                let client = IggyClient::from_connection_string(&connection_string);
                assert!(client.is_ok(), "Failed to construct {scheme} client");
            }
        }
    }

    #[test]
    fn should_fail_with_empty_connection_string() {
        let value = "";
        let client = IggyClient::from_connection_string(value);
        assert!(client.is_err());
    }

    #[test]
    fn should_fail_without_username() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_err());
    }

    #[test]
    fn should_fail_without_password() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_err());
    }

    #[test]
    fn should_fail_without_server_address() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_err());
    }

    #[test]
    fn should_fail_without_port() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_err());
    }

    #[test]
    fn should_fail_with_invalid_prefix() {
        let connection_string_prefix = "invalid+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_err());
    }

    #[test]
    fn should_succeed_with_default_prefix() {
        let default_connection_string_prefix = "iggy://";
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{default_connection_string_prefix}{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[test]
    fn should_succeed_with_tcp_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[test]
    fn should_succeed_with_tcp_protocol_using_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn should_succeed_with_quic_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Quic;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn should_succeed_with_quic_protocol_using_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Quic;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[test]
    fn should_succeed_with_http_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[test]
    fn should_succeed_with_http_protocol_with_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let client = IggyClient::from_connection_string(&value);
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn should_reject_http_request_on_binary_transport() {
        let client = IggyClient::default();
        let result = client
            .send_http_request(HttpMethod::Get, "/ping", None)
            .await;
        assert!(matches!(result, Err(IggyError::FeatureUnavailable)));
    }

    #[tokio::test]
    async fn should_reject_binary_request_on_http_transport() {
        let client =
            IggyClient::from_connection_string("iggy+http://user:secret@127.0.0.1:1234").unwrap();
        let result = client.send_binary_request(0, Bytes::new()).await;
        assert!(matches!(result, Err(IggyError::FeatureUnavailable)));
    }

    #[tokio::test]
    async fn should_reject_session_control_codes_on_binary_request() {
        let client = IggyClient::default();
        for code in SESSION_CONTROL_CODES {
            let result = client.send_binary_request(code, Bytes::new()).await;
            assert!(
                matches!(result, Err(IggyError::InvalidCommand)),
                "code {code} must be rejected before reaching the transport"
            );
        }
    }

    #[tokio::test]
    async fn should_start_no_heartbeat_after_disconnect_until_connect() {
        let listener = TcpListener::bind(LOCALHOST).await.unwrap();
        let tcp = TcpClient::create(Arc::new(TcpClientConfig {
            server_address: listener.local_addr().unwrap().to_string(),
            ..Default::default()
        }))
        .unwrap();
        let client = IggyClient::new(ClientWrapper::Tcp(tcp));
        client.disconnect().await.unwrap();

        // A redirect reconnect that finished just before the disconnect starts
        // the heartbeat after it.
        client.start_heartbeat().await;
        let runs_after_disconnect = heartbeat_runs(&client);
        client.connect().await.unwrap();
        let runs_after_connect = heartbeat_runs(&client);

        assert!(
            !runs_after_disconnect && runs_after_connect,
            "heartbeat after disconnect() {runs_after_disconnect}, \
             after connect() {runs_after_connect}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_coordinator_that_never_answers_syncs_when_the_heartbeat_refreshes_three_groups_should_restart_links_every_tick()
     {
        const GROUPS: u32 = 3;
        const TICKS: u32 = 4;
        let cluster = FakeCluster::new(2);
        let stopped = endpoint(1);
        cluster.down.lock().unwrap().insert(stopped.clone());
        cluster.script(
            &endpoint(0),
            SYNC_CONSUMER_GROUP_CODE,
            repeat_n(Answer::Silence, (GROUPS * TICKS) as usize),
        );
        let no_retry = TcpClientReconnectionConfig {
            max_retries: Some(0),
            ..TcpClientReconnectionConfig::default()
        };
        let links = connected_with(&cluster, 1, ReconnectPolicy::from(&no_retry)).await;
        eventually("the link to replica 1 gives up", || {
            !cluster.dials_to(&stopped).is_empty()
        })
        .await;
        let first_dials = cluster.dials_to(&stopped).len();
        let tcp = TcpClient::from_links(links);
        let stream = Identifier::numeric(1).unwrap();
        let topic = Identifier::numeric(1).unwrap();
        for group in 1..=GROUPS {
            let group = Identifier::numeric(group).unwrap();
            tcp.consumer_group_state().register_group(
                group.to_string(),
                stream.clone(),
                topic.clone(),
                group,
            );
        }
        let client = IggyClient::new(ClientWrapper::Tcp(tcp));
        let interval = TcpClientConfig::default().heartbeat_interval.get_duration();

        client.start_heartbeat().await;
        sleep(interval * TICKS).await;

        let restarts = cluster.dials_to(&stopped).len() - first_dials;
        assert!(
            restarts >= TICKS as usize,
            "{restarts} link restarts in {TICKS} heartbeat ticks"
        );
    }

    /// How long a tight loop may fail before its test gives up. The loop checks it itself, because
    /// a `timeout` around a loop that never yields does not fire.
    const TIGHT_LOOP_LIMIT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn given_a_signed_out_client_when_login_finishes_during_a_refusal_should_send_no_create()
    {
        let (cluster, client) = signed_in_client().await;
        client.logout_user().await.unwrap();
        let options = StreamCreateOptions::default();
        let mut call = client.create_stream("stream", &options);

        // Force the next budget check to suspend the call before login.
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(futures::poll!(&mut call).is_pending());
        client.login_user("iggy", "iggy").await.unwrap();

        let result = call.await;
        assert_eq!(cluster.count(CREATE_STREAM_CODE), 0);
        assert_eq!(result.map(drop), Err(IggyError::Unauthenticated));
    }

    #[tokio::test]
    async fn given_a_signed_in_client_when_another_user_signs_in_before_a_call_is_sent_should_refuse_the_call()
     {
        let (cluster, client) = signed_in_client().await;
        let options = StreamCreateOptions::default();
        let mut call = client.create_stream("stream", &options);

        // Force the next budget check to suspend the call before it is sent.
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(futures::poll!(&mut call).is_pending());
        client.logout_user().await.unwrap();
        client.login_user("other", "other").await.unwrap();

        let result = call.await;
        assert_eq!(cluster.count(CREATE_STREAM_CODE), 0);
        assert_eq!(result.map(drop), Err(IggyError::Unauthenticated));
    }

    #[tokio::test]
    async fn given_a_signed_in_client_when_another_user_signs_in_before_a_readiness_lookup_should_refuse_the_lookup()
     {
        let (cluster, client) = signed_in_client().await;
        *cluster.route.lock().unwrap() = Some(ONE_PARTITION);
        let handle = client.client();
        let id = Identifier::numeric(1).unwrap();
        let mut lookup = Box::pin(handle.readiness_groups(&id, &id, &[0]));

        // Force the next budget check to suspend the lookup before it starts.
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(futures::poll!(&mut lookup).is_pending());
        client.logout_user().await.unwrap();
        client.login_user("other", "other").await.unwrap();

        assert_eq!(lookup.await, Err(IggyError::Unauthenticated));
    }

    #[tokio::test]
    async fn given_a_signed_in_client_when_another_login_is_dropped_before_it_starts_should_keep_the_session()
     {
        let (cluster, client) = signed_in_client().await;
        let logins = cluster.count(LOGIN_REGISTER_CODE);
        let mut login = client.login_user("other", "other");

        // Force the next budget check to suspend the login before it starts.
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(futures::poll!(&mut login).is_pending());
        drop(login);

        let options = StreamCreateOptions::default();
        let created = client.create_stream("stream", &options).await;
        assert_ne!(created.map(drop), Err(IggyError::Unauthenticated));
        assert_eq!(cluster.count(CREATE_STREAM_CODE), 1);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), logins);
    }

    #[tokio::test]
    async fn given_a_shut_down_client_when_connecting_in_a_tight_loop_should_let_another_task_run()
    {
        let client = shut_down_client().await;

        refuse_until_another_task_runs(&IggyError::ClientShutdown, async || client.connect().await)
            .await;
    }

    #[tokio::test]
    async fn given_a_shut_down_client_when_logging_in_in_a_tight_loop_should_let_another_task_run()
    {
        let client = shut_down_client().await;

        refuse_until_another_task_runs(&IggyError::ClientShutdown, async || {
            client.login_user("iggy", "iggy").await.map(drop)
        })
        .await;
    }

    #[tokio::test]
    async fn given_a_shut_down_client_when_logging_in_with_a_token_in_a_tight_loop_should_let_another_task_run()
     {
        let client = shut_down_client().await;

        refuse_until_another_task_runs(&IggyError::ClientShutdown, async || {
            client
                .login_with_personal_access_token("token")
                .await
                .map(drop)
        })
        .await;
    }

    #[tokio::test]
    async fn given_an_unknown_operation_when_abandoning_it_in_a_tight_loop_should_let_another_task_run()
     {
        const UNKNOWN: u64 = 1_000;
        let (_cluster, client) = signed_in_client().await;

        refuse_until_another_task_runs(&IggyError::OperationNotRetained(UNKNOWN), async || {
            client.abandon_operation(UNKNOWN).await
        })
        .await;
    }

    #[tokio::test]
    async fn given_a_client_that_gave_up_when_looking_up_readiness_groups_in_a_tight_loop_should_let_another_task_reconnect()
     {
        let (cluster, client) = client_that_gave_up().await;
        *cluster.route.lock().unwrap() = Some(ONE_PARTITION);
        let handle = client.client();
        let id = Identifier::numeric(1).unwrap();
        let reconnected = reconnect(&client);

        retry_at_once(IggyError::NotConnected, async || {
            handle.readiness_groups(&id, &id, &[0]).await.map(drop)
        })
        .await;

        reconnected.await.unwrap();
    }

    #[tokio::test]
    async fn given_a_client_that_gave_up_when_pinging_in_a_tight_loop_should_let_another_task_reconnect()
     {
        let (_cluster, client) = client_that_gave_up().await;
        let reconnected = reconnect(&client);

        retry_at_once(IggyError::NotConnected, async || client.ping().await).await;

        reconnected.await.unwrap();
    }

    #[tokio::test]
    async fn given_a_client_that_gave_up_when_pinging_on_its_handle_in_a_tight_loop_should_let_another_task_reconnect()
     {
        let (_cluster, client) = client_that_gave_up().await;
        let handle = client.client();
        let reconnected = reconnect(&client);

        retry_at_once(IggyError::NotConnected, async || handle.ping().await).await;

        reconnected.await.unwrap();
    }

    #[tokio::test]
    async fn given_a_client_that_gave_up_when_sending_directly_in_a_tight_loop_should_let_another_task_reconnect()
     {
        let (cluster, client) = client_that_gave_up().await;
        *cluster.route.lock().unwrap() = Some(ONE_PARTITION);
        let producer = client
            .producer("1", "1")
            .unwrap()
            .partitioning(Partitioning::partition_id(0))
            .direct(DirectConfig::builder().build())
            .build();
        let reconnected = reconnect(&client);

        retry_at_once(IggyError::Disconnected, async || {
            match producer.send(vec![message()]).await {
                Err(IggyError::ProducerSendFailed { cause, .. }) => Err(*cause),
                sent => sent.map(drop),
            }
        })
        .await;

        reconnected.await.unwrap();
    }

    #[tokio::test]
    async fn given_a_signed_out_client_when_requesting_in_a_tight_loop_should_let_another_task_sign_in()
     {
        let (_cluster, client) = signed_in_client().await;
        client.logout_user().await.unwrap();
        let signing_in = Arc::clone(&client);
        let signed_in = spawn(async move { signing_in.login_user("iggy", "iggy").await });

        retry_at_once(IggyError::Unauthenticated, async || {
            match client.get_streams().await {
                // The fake cluster sends no stream list, so this is an answer to a signed-in client.
                Err(IggyError::InvalidFormat) => Ok(()),
                listed => listed.map(drop),
            }
        })
        .await;

        signed_in.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn given_a_signed_out_client_when_asking_for_a_producer_id_in_a_tight_loop_should_let_another_task_sign_in()
     {
        let (_cluster, client) = signed_in_client().await;
        client.logout_user().await.unwrap();
        let signing_in = Arc::clone(&client);
        let signed_in = spawn(async move { signing_in.login_user("iggy", "iggy").await });

        retry_at_once(IggyError::Unauthenticated, async || {
            client.next_producer_id().await.map(drop)
        })
        .await;

        signed_in.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn given_a_client_that_gave_up_when_a_timeout_wraps_a_tight_loop_should_end_the_loop() {
        let (_cluster, client) = client_that_gave_up().await;
        let started = std::time::Instant::now();

        let outcome = tokio::time::timeout(Duration::from_millis(50), async {
            while started.elapsed() < TIGHT_LOOP_LIMIT {
                client.ping().await.unwrap_err();
            }
        })
        .await;

        assert!(outcome.is_err(), "the timeout never fired");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_blocked_metadata_lane_when_creating_in_a_tight_loop_should_let_another_task_abandon_the_block()
     {
        let (cluster, client) = signed_in_client().await;

        abandon_while_retrying(&cluster, &client, CREATE_STREAM_CODE, async || {
            client
                .create_stream("stream", &StreamCreateOptions::default())
                .await
                .map(drop)
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_blocked_partition_lane_when_sending_in_a_tight_loop_should_let_another_task_abandon_the_block()
     {
        let (cluster, client) = signed_in_client().await;
        *cluster.route.lock().unwrap() = Some(ONE_PARTITION);
        let id = Identifier::numeric(1).unwrap();
        let partitioning = Partitioning::partition_id(0);

        abandon_while_retrying(&cluster, &client, SEND_MESSAGES_CODE, async || {
            client
                .send_messages(&id, &id, &partitioning, &mut [message()])
                .await
                .map(drop)
        })
        .await;
    }

    const ONE_PARTITION: PartitionEpochRouteResponse = PartitionEpochRouteResponse {
        incarnation: 7,
        configuration_epoch: 0,
        metadata_op: 11,
        view: 0,
        partitions_count: 1,
        primary_replica: 0,
    };

    fn message() -> IggyMessage {
        IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap()
    }

    async fn signed_in_client() -> (Arc<FakeCluster>, Arc<IggyClient>) {
        let cluster = FakeCluster::new(1);
        let tcp = TcpClient::from_links(connected(&cluster, 1).await);
        (cluster, Arc::new(IggyClient::new(ClientWrapper::Tcp(tcp))))
    }

    async fn shut_down_client() -> Arc<IggyClient> {
        let (_cluster, client) = signed_in_client().await;
        client.shutdown().await.unwrap();
        client
    }

    /// Repeats `call` at once until another task runs. Each call must end with `refusal`.
    async fn refuse_until_another_task_runs(
        refusal: &IggyError,
        mut call: impl AsyncFnMut() -> Result<(), IggyError>,
    ) {
        const MAX_ATTEMPTS: usize = 10_000;
        let other = spawn(async {});
        let mut attempts = 0;
        while !other.is_finished() {
            assert_eq!(call().await.as_ref(), Err(refusal));
            attempts += 1;
            assert!(attempts < MAX_ATTEMPTS, "the other task never ran");
        }
    }

    /// Loses the reply of `call`, which sends `code`, so its operation blocks the lane. Then
    /// repeats `call` at once until another task abandons the operation.
    async fn abandon_while_retrying(
        cluster: &FakeCluster,
        client: &Arc<IggyClient>,
        code: u32,
        mut call: impl AsyncFnMut() -> Result<(), IggyError>,
    ) {
        const MAX_ATTEMPTS: usize = 10_000;
        cluster.script(&endpoint(0), code, [Answer::Silence]);
        let lost = call().await;
        let operation = cluster.received(code)[0].header.request;
        assert_eq!(lost, Err(IggyError::OperationUncertain(operation)));
        // The lost reply also makes a send look its route up again, which yields. The later
        // refusals find the route in the cache.
        assert_eq!(call().await, Err(IggyError::LaneBlocked(operation)));
        let abandoning = Arc::clone(client);
        let abandoned = spawn(async move { abandoning.abandon_operation(operation).await });

        let mut refusals = 0;
        while call().await == Err(IggyError::LaneBlocked(operation)) {
            refusals += 1;
            assert!(refusals < MAX_ATTEMPTS, "the other task never ran");
        }

        assert!(refusals > 0, "the lane must be blocked at first");
        assert_eq!(abandoned.await.unwrap(), Ok(()));
        assert_eq!(
            cluster.count(code),
            2,
            "the last call must reach the server"
        );
    }

    /// A client that used up its reconnection attempts, on a cluster that is up again. A request
    /// does not reconnect it.
    async fn client_that_gave_up() -> (Arc<FakeCluster>, Arc<IggyClient>) {
        let cluster = FakeCluster::new(1);
        let no_retry = TcpClientReconnectionConfig {
            max_retries: Some(0),
            ..TcpClientReconnectionConfig::default()
        };
        let links = connected_with(&cluster, 1, ReconnectPolicy::from(&no_retry)).await;
        let client = Arc::new(IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            links,
        ))));
        cluster.down.lock().unwrap().insert(endpoint(0));
        cluster.drop_connections(&endpoint(0));
        let started = std::time::Instant::now();
        while client.ping().await != Err(IggyError::NotConnected) {
            assert!(
                started.elapsed() < TIGHT_LOOP_LIMIT,
                "the client never gave up"
            );
            sleep(Duration::from_millis(5)).await;
        }
        cluster.down.lock().unwrap().clear();
        (cluster, client)
    }

    fn reconnect(client: &Arc<IggyClient>) -> JoinHandle<()> {
        let client = Arc::clone(client);
        spawn(async move { client.connect().await.unwrap() })
    }

    /// Repeats `call` without a pause until it succeeds. The first call must end with `refusal`.
    /// Later ones can also meet the states in between.
    async fn retry_at_once(
        refusal: IggyError,
        mut call: impl AsyncFnMut() -> Result<(), IggyError>,
    ) {
        let started = std::time::Instant::now();
        assert_eq!(call().await, Err(refusal));
        while let Err(error) = call().await {
            assert!(
                started.elapsed() < TIGHT_LOOP_LIMIT,
                "no retry succeeded in time, last error: {error}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_consumer_when_client_is_dropped_should_keep_heartbeat_running_until_consumer_drops()
     {
        const TICKS: u32 = 3;
        let cluster = FakeCluster::new(2);
        let stopped = endpoint(1);
        cluster.down.lock().unwrap().insert(stopped.clone());
        let no_retry = TcpClientReconnectionConfig {
            max_retries: Some(0),
            ..TcpClientReconnectionConfig::default()
        };
        let links = connected_with(&cluster, 1, ReconnectPolicy::from(&no_retry)).await;
        eventually("the link to replica 1 gives up", || {
            !cluster.dials_to(&stopped).is_empty()
        })
        .await;
        let first_dials = cluster.dials_to(&stopped).len();
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(links)));
        let interval = TcpClientConfig::default().heartbeat_interval.get_duration();
        client.start_heartbeat().await;

        let consumer = client
            .consumer("reader", "stream", "topic")
            .unwrap()
            .partitions([0])
            .build();
        drop(client);

        sleep(interval * TICKS).await;
        let restarts_while_alive = cluster.dials_to(&stopped).len() - first_dials;
        assert!(
            restarts_while_alive >= 1,
            "heartbeat must keep recovering links while a consumer handle is alive (restarts={restarts_while_alive})"
        );

        let dials_before_drop = cluster.dials_to(&stopped).len();
        drop(consumer);
        sleep(interval * TICKS).await;
        assert_eq!(
            cluster.dials_to(&stopped).len(),
            dials_before_drop,
            "heartbeat must stop once the last handle drops"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_reader_or_producer_when_disconnect_runs_should_stop_heartbeat_immediately() {
        const TICKS: u32 = 3;
        let cluster = FakeCluster::new(2);
        let stopped = endpoint(1);
        cluster.down.lock().unwrap().insert(stopped.clone());
        let no_retry = TcpClientReconnectionConfig {
            max_retries: Some(0),
            ..TcpClientReconnectionConfig::default()
        };
        let links = connected_with(&cluster, 1, ReconnectPolicy::from(&no_retry)).await;
        eventually("the link to replica 1 gives up", || {
            !cluster.dials_to(&stopped).is_empty()
        })
        .await;
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(links)));
        let interval = TcpClientConfig::default().heartbeat_interval.get_duration();
        client.start_heartbeat().await;

        let producer = client.producer("stream", "topic").unwrap().build();
        client.disconnect().await.unwrap();
        let dials_after_disconnect = cluster.dials_to(&stopped).len();
        sleep(interval * TICKS).await;
        assert_eq!(
            cluster.dials_to(&stopped).len(),
            dials_after_disconnect,
            "explicit disconnect() must stop the heartbeat even while a producer is alive"
        );
        drop(producer);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_surviving_reader_after_client_drop_when_replica_recovers_should_reconnect_via_heartbeat()
     {
        const TICKS: u32 = 3;
        let cluster = FakeCluster::new(2);
        let stopped = endpoint(1);
        cluster.down.lock().unwrap().insert(stopped.clone());
        let no_retry = TcpClientReconnectionConfig {
            max_retries: Some(0),
            ..TcpClientReconnectionConfig::default()
        };
        let links = connected_with(&cluster, 1, ReconnectPolicy::from(&no_retry)).await;
        eventually("the link to replica 1 gives up", || {
            !cluster.dials_to(&stopped).is_empty()
        })
        .await;
        let first_dials = cluster.dials_to(&stopped).len();
        let client = IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(links)));
        let interval = TcpClientConfig::default().heartbeat_interval.get_duration();
        client.start_heartbeat().await;

        let reader = client
            .reader(
                &Identifier::numeric(1).unwrap(),
                &Identifier::numeric(1).unwrap(),
                &Consumer::new(Identifier::numeric(1).unwrap()),
            )
            .partitions([0])
            .build()
            .await
            .unwrap();
        drop(client);

        sleep(interval * TICKS).await;
        let dials_while_down = cluster.dials_to(&stopped).len();
        assert!(
            dials_while_down > first_dials,
            "heartbeat must keep trying to recover links while a reader survives client drop"
        );

        // Bring replica 1 back up and verify heartbeat dials and stops failing.
        assert!(cluster.down.lock().unwrap().remove(&stopped));
        sleep(interval * 2).await;
        let dials_after_recovery = cluster.dials_to(&stopped).len();
        assert!(dials_after_recovery > dials_while_down);

        // Take replica 1 down again and drop its connection so a still-running heartbeat would
        // dial it after `drop(reader)`.
        assert!(cluster.down.lock().unwrap().insert(stopped.clone()));
        cluster.drop_connections(&stopped);
        sleep(interval * 2).await;
        let dials_while_down_again = cluster.dials_to(&stopped).len();
        assert!(
            dials_while_down_again > dials_after_recovery,
            "heartbeat must keep dialling the down replica while reader survives"
        );

        drop(reader);
        let dials_at_drop = cluster.dials_to(&stopped).len();
        sleep(interval * TICKS).await;
        assert_eq!(
            cluster.dials_to(&stopped).len(),
            dials_at_drop,
            "heartbeat must stop once the last surviving reader drops"
        );
    }

    #[tokio::test]
    async fn given_an_http_client_when_disconnect_vs_shutdown_runs_should_keep_heartbeat_on_disconnect_and_stop_on_shutdown()
     {
        let http = HttpClient::create(Arc::new(iggy_common::HttpClientConfig {
            api_url: "http://127.0.0.1:1".to_owned(),
            ..Default::default()
        }))
        .unwrap();
        let client = IggyClient::new(ClientWrapper::Http(http));
        client.start_heartbeat().await;
        assert!(heartbeat_runs(&client));

        client.disconnect().await.unwrap();
        assert!(
            heartbeat_runs(&client),
            "HTTP disconnect must leave the heartbeat active"
        );

        client.shutdown().await.unwrap();
        assert!(
            !heartbeat_runs(&client),
            "shutdown must stop the heartbeat on HTTP too"
        );
    }

    fn heartbeat_runs(client: &IggyClient) -> bool {
        client
            .heartbeat()
            .handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }
}
