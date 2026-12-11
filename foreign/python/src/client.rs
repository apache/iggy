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

use bytes::Bytes;
use iggy::prelude::{
    Consumer as RustConsumer, GeoMode as RustGeoMode, IggyClient as RustIggyClient,
    IggyExpiry as RustIggyExpiry, IggyMessage as RustMessage, MaxTopicSize as RustMaxTopicSize,
    OptionKey as RustOptionKey, Partitioning as RustPartitioning, PollOptions as RustPollOptions,
    PollingStrategy as RustPollingStrategy, ReadError as RustReadError, *,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDelta, PyList, PyType};
use pyo3::{PyErrArguments, PyRef};
use pyo3_stub_gen::define_stub_info_gatherer;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::client_info::{ClientInfo as PyClientInfo, ClientInfoDetails as PyClientInfoDetails};
use crate::cluster::{
    ClusterIdentity as PyClusterIdentity, ClusterMembers as PyClusterMembers,
    ClusterMetadata as PyClusterMetadata, ClusterMutation as PyClusterMutation,
    ClusterNodeEndpoint as PyClusterNodeEndpoint, ClusterOperation as PyClusterOperation,
    build_activate_release, build_admit_cluster_node, build_cancel_cluster_admission,
    build_evacuate_cluster_node, build_maintain_cluster_node, build_move_cluster_partition,
    build_promote_metadata_voters, build_redistribute_cluster_nodes, build_remove_metadata_voter,
    build_replace_cluster_node, resolve_operation_selector, resolve_page_cursor,
};
use crate::config::PyClientConfig;
use crate::consumer::{
    Consumer as PyConsumer, ConsumerGroup as PyConsumerGroup,
    ConsumerGroupDetails as PyConsumerGroupDetails, ConsumerOffsetInfo, IggyConsumer,
};
use crate::duration::{py_delta_to_iggy_duration, reject_zero};
use crate::event_loop::{attach_unless_exiting, future_into_py, on_event_loop};
use crate::identifier::PyIdentifier;
use crate::metadata_changes::{
    MetadataChangeGroup, MetadataChangeStart, MetadataChanges, validated_query,
};
use crate::options::OptionSpec as PyOptionSpec;
use crate::page::{
    ConsumerGroupsPage, PageOrder, PartitionsPage, StreamsPage, TopicsPage, UsersPage,
    validated_named_page_query, validated_page_query,
};
use crate::partitioning::PyPartitioning;
use crate::permissions::Permissions as PyPermissions;
use crate::poll_options::PollOptions;
use crate::producer::{IggyProducer, ProducerMode, u32_param as producer_u32_param};
use crate::reader::PartitionReader;
use crate::receive_message::{Checkpoint, PolledBatch, PollingStrategy};
use crate::resource_options::{
    GeoMode, OptionKey, StreamOptions, TopicOptions, UserOptions, geo_topic_durations,
    topic_read_cache,
};
use crate::send_message::{SendMessage, SendMessagesResponse as PySendMessagesResponse};
use crate::snapshot::{
    SnapshotCompression as PySnapshotCompression, SystemSnapshotType as PySystemSnapshotType,
};
use crate::stats::Stats as PyStats;
use crate::stream::{Stream, StreamDetails};
use crate::topic::{IggyExpiry, MaxTopicSize, Topic, TopicDetails};
use crate::user::{
    IdentityInfo as PyIdentityInfo, PersonalAccessTokenInfo as PyPersonalAccessTokenInfo,
    UserInfo as PyUserInfo, UserInfoDetails as PyUserInfoDetails, UserStatus as PyUserStatus,
};
use tokio::sync::{Mutex, watch};

const DEFAULT_RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

/// A Python class representing the Iggy client.
/// It provides asynchronous functionality through the contained runtime.
#[gen_stub_pyclass]
#[pyclass]
pub struct IggyClient {
    inner: Arc<RustIggyClient>,
}

/// The transport and server address reported by the client at the time of the call.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct ConnectionInfo {
    /// One of `tcp`, `quic`, `http`, or `ws`.
    #[pyo3(get)]
    protocol: &'static str,
    /// For binary transports, the metadata leader's address if known, otherwise
    /// the bootstrap or configured address. For HTTP, the API URL.
    #[pyo3(get)]
    server_address: String,
}

/// An error of the Iggy SDK. `code` is the numeric Iggy error code, the same
/// code that every other Iggy SDK reports for it.
#[gen_stub_pyclass]
#[pyclass(frozen, subclass, name = "IggyError", extends=PyRuntimeError)]
pub struct PyIggyError {
    #[pyo3(get)]
    code: u32,
}

impl From<&IggyError> for PyIggyError {
    fn from(error: &IggyError) -> Self {
        Self {
            code: error.as_code(),
        }
    }
}

/// An operation with an unknown outcome, or a call that such an operation blocks. `operation_id`
/// names the operation for `IggyClient.resolve_operation()` and `IggyClient.abandon_operation()`.
/// The client retains no operation for kind `not_retained`, and none for a group join that
/// `reader()` abandoned.
#[gen_stub_pyclass]
#[pyclass(frozen, extends=PyIggyError)]
pub struct PendingOperationError {
    #[pyo3(get)]
    operation_id: u64,
    #[pyo3(get)]
    kind: &'static str,
    #[pyo3(get)]
    partition_id: Option<u32>,
}

/// An option refusal, with the server error code and its snake_case name as `kind`.
#[gen_stub_pyclass]
#[pyclass(frozen, extends=PyIggyError)]
pub struct OptionError {
    #[pyo3(get)]
    kind: &'static str,
}

/// A failed read of a `PartitionReader` or an `IggyConsumer`. The reader stays usable after
/// it and retries by itself. `code` is the code of `error`.
#[gen_stub_pyclass]
#[pyclass(frozen, extends=PyIggyError)]
pub struct ReadError {
    /// The partition of the error, or `None` for an error of the whole reader.
    #[pyo3(get)]
    partition_id: Option<u32>,
    error: Py<PyAny>,
    skip: Option<RustPollingStrategy>,
    #[pyo3(get)]
    offset: Option<u64>,
    record: Option<Bytes>,
    /// Whether the reader stopped the partition after six refusals in a row that a retry does
    /// not change, such as `Unauthorized` (41), or after one `TieredReadFailed` (96). A `seek()`
    /// of the partition reads it again.
    #[pyo3(get)]
    is_lasting_refusal: bool,
    /// For messages that a lost read committed and that the reader could not read again: their
    /// first and last offset, as `(first, last)`. The error is then `FetchProgressUncertain`
    /// (14010). `None` for every other error. This error stops nothing and needs no `seek()`.
    /// A batch that the reader holds after the range comes next, and a `seek()` before the
    /// application takes it drops it. If the reader stopped the partition, the error that
    /// stopped it comes after that batch.
    #[pyo3(get)]
    lost: Option<(u64, u64)>,
}

#[gen_stub_pymethods]
#[pymethods]
impl ReadError {
    /// The error as the client raises it for any other call: an `IggyError`, or a
    /// `PendingOperationError` with the operation to abandon.
    #[gen_stub(override_return_type(type_repr = "IggyError"))]
    #[getter]
    fn error(&self, py: Python<'_>) -> Py<PyAny> {
        self.error.clone_ref(py)
    }

    /// For a message that does not decode: the continuation after it. The messages before it
    /// arrive in a batch before this error, and the reader reads the message again until
    /// `seek()` to this continuation skips it. `None` for every other error.
    #[gen_stub(override_return_type(type_repr = "PollingStrategy | None"))]
    #[getter]
    fn skip(&self) -> Option<PollingStrategy> {
        self.skip.map(PollingStrategy::from)
    }

    #[gen_stub(override_return_type(type_repr = "bytes | None"))]
    #[getter]
    fn record<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.record.as_ref().map(|record| PyBytes::new(py, record))
    }
}

/// The JSON error body the HTTP API returns.
#[derive(Deserialize)]
struct HttpErrorBody {
    id: u32,
    reason: String,
}

/// Raises every SDK error with its code, and an operation with its recovery
/// identity, rather than requiring callers to parse an error message.
///
/// The Python exception is built when Python raises it, on a thread that holds the GIL, so the
/// Tokio worker that fails a call never waits for the GIL.
pub(crate) fn to_runtime_error(error: IggyError) -> PyErr {
    PyErr::new::<PyIggyError, _>(RuntimeErrorArguments(error))
}

/// Raises a read error with its partition and skip, and its cause as `to_runtime_error` raises it.
pub(crate) fn to_read_error(error: RustReadError) -> PyErr {
    PyErr::new::<ReadError, _>(ReadErrorArguments(error))
}

struct RuntimeErrorArguments(IggyError);

impl PyErrArguments for RuntimeErrorArguments {
    fn arguments(self, py: Python<'_>) -> Py<PyAny> {
        runtime_error_value(py, self.0)
    }
}

struct ReadErrorArguments(RustReadError);

impl PyErrArguments for ReadErrorArguments {
    fn arguments(self, py: Python<'_>) -> Py<PyAny> {
        let error = self.0;
        let message = error.to_string();
        let coded = PyIggyError::from(&error.error);
        let is_lasting_refusal = error.is_lasting_refusal();
        let read_error = ReadError {
            partition_id: error.partition_id,
            error: runtime_error_value(py, error.error),
            skip: error.skip,
            offset: error.offset,
            record: error.record,
            is_lasting_refusal,
            lost: error.lost.map(RangeInclusive::into_inner),
        };
        exception_value(
            py,
            Bound::new(py, PyClassInitializer::from(coded).add_subclass(read_error)),
            message,
        )
    }
}

/// The exception instance of an SDK error: an `OptionError`, a `PendingOperationError` or an
/// `IggyError`, with the error message as its only argument.
fn runtime_error_value(py: Python<'_>, error: IggyError) -> Py<PyAny> {
    if let Some((code, kind, message)) = option_error(&error) {
        let instance = Bound::new(
            py,
            PyClassInitializer::from(PyIggyError { code }).add_subclass(OptionError { kind }),
        );
        return exception_value(py, instance, message);
    }
    let pending = match error {
        IggyError::OperationUncertain(operation_id) => Some((operation_id, "uncertain", None)),
        IggyError::FetchProgressUncertain(operation_id) => {
            Some((operation_id, "fetch_progress_uncertain", None))
        }
        IggyError::LaneBlocked(operation_id) => Some((operation_id, "lane_blocked", None)),
        IggyError::PartitionLaneBlocked(partition_id, operation_id) => {
            Some((operation_id, "lane_blocked", Some(partition_id)))
        }
        IggyError::OperationNotRetained(operation_id) => Some((operation_id, "not_retained", None)),
        _ => None,
    };
    let coded = PyIggyError::from(&error);
    let message = error.to_string();
    match pending {
        Some((operation_id, kind, partition_id)) => exception_value(
            py,
            Bound::new(
                py,
                PyClassInitializer::from(coded).add_subclass(PendingOperationError {
                    operation_id,
                    kind,
                    partition_id,
                }),
            ),
            message,
        ),
        None => exception_value(py, Bound::new(py, coded), message),
    }
}

/// The instance with `message` as its arguments, or the error that building it raised.
fn exception_value<T>(
    py: Python<'_>,
    instance: PyResult<Bound<'_, T>>,
    message: String,
) -> Py<PyAny> {
    let instance = match instance {
        Ok(instance) => instance.into_any(),
        Err(error) => return error.into_value(py).into_any(),
    };
    match instance.setattr("args", (message,)) {
        Ok(()) => instance.unbind(),
        Err(error) => error.into_value(py).into_any(),
    }
}

/// Every transport reports an option refusal with the same code: binary by the error itself,
/// HTTP by the `id` of its JSON error body. The code, its snake_case name and the message, or
/// `None` for any other error.
fn option_error(error: &IggyError) -> Option<(u32, &'static str, String)> {
    let (code, message) = match error {
        IggyError::HttpResponseError(_, body) => {
            let body = serde_json::from_str::<HttpErrorBody>(body).ok()?;
            (body.id, body.reason)
        }
        _ => (error.as_code(), error.to_string()),
    };
    if !is_option_error(&IggyError::from_code(code)) {
        return None;
    }
    Some((code, IggyError::from_code_as_string(code), message))
}

fn is_option_error(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::UnsupportedOptionKey(_)
            | IggyError::InvalidOptionValue(_)
            | IggyError::OptionsBlockTooLarge(_)
            | IggyError::OptionNotUpdatable(_)
            | IggyError::OptionNotResettable(_)
            | IggyError::ReadOnlyOption(_)
            | IggyError::StreamEncryptionUnavailable
            | IggyError::UnsupportedCriticalOption(_)
            | IggyError::CannotModifyRootUser
            | IggyError::InvalidReplicationFactor
    )
}

fn to_value_error<E: Display>(error: E) -> PyErr {
    PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string())
}

fn cluster_mutation(
    py: Python<'_>,
    mutation: impl Future<Output = Result<ClusterMutation, IggyError>> + Send + 'static,
) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        mutation
            .await
            .map(PyClusterMutation::from)
            .map_err(to_runtime_error)
    })
}

fn reset_keys(reset: Option<Vec<OptionKey>>) -> BTreeSet<RustOptionKey> {
    reset
        .into_iter()
        .flatten()
        .map(RustOptionKey::from)
        .collect()
}

#[gen_stub_pymethods]
#[pymethods]
impl IggyClient {
    /// Constructs a new IggyClient from a TCP server address, a `TcpConfig`, a
    /// `QuicConfig`, an `HttpConfig`, or a `WebSocketConfig`. Construction is
    /// synchronous; async methods return asyncio awaitables backed by the shared
    /// Tokio runtime.
    ///
    /// Args:
    ///     conn: A `host:port` address, a `TcpConfig`, a `QuicConfig`, an
    ///         `HttpConfig`, or a `WebSocketConfig`. Defaults to `127.0.0.1:8090`
    ///         over TCP with auto-login disabled. A malformed address is reported
    ///         differently depending on the form: the string form raises
    ///         `RuntimeError` here, while every config type raises `ValueError`
    ///         when it is constructed, before any of them reaches this call. Neither
    ///         exception is a subclass of the other.
    ///
    /// Raises:
    ///     RuntimeError: If the address passed as a string is not a valid
    ///         `host:port` pair. QUIC binds its local UDP socket during
    ///         `connect()`, which reports a port already in use.
    #[new]
    #[pyo3(signature = (conn=None))]
    fn new(
        #[gen_stub(override_type(
            type_repr = "TcpConfig | QuicConfig | HttpConfig | WebSocketConfig | builtins.str | None"
        ))]
        conn: Option<PyClientConfig>,
    ) -> PyResult<Self> {
        let wrapper = match conn {
            Some(PyClientConfig::Tcp(config)) => ClientWrapper::Tcp(
                TcpClient::create(config.client_config()).map_err(to_runtime_error)?,
            ),
            Some(PyClientConfig::ServerAddress(server_address)) => {
                let config = Arc::new(
                    TcpClientConfigBuilder::new()
                        .with_server_address(server_address)
                        .build()
                        .map_err(to_runtime_error)?,
                );
                ClientWrapper::Tcp(TcpClient::create(config).map_err(to_runtime_error)?)
            }
            Some(PyClientConfig::Quic(config)) => ClientWrapper::Quic(
                QuicClient::create(config.client_config()).map_err(to_runtime_error)?,
            ),
            Some(PyClientConfig::Http(config)) => ClientWrapper::Http(
                HttpClient::create(config.client_config()).map_err(to_runtime_error)?,
            ),
            Some(PyClientConfig::WebSocket(config)) => ClientWrapper::WebSocket(
                WebSocketClient::create(config.client_config()).map_err(to_runtime_error)?,
            ),
            None => ClientWrapper::Tcp(
                TcpClient::create(Arc::new(TcpClientConfig::default()))
                    .map_err(to_runtime_error)?,
            ),
        };
        Ok(Self {
            inner: Arc::new(RustIggyClient::new(wrapper)),
        })
    }

    /// Constructs a new IggyClient from a connection string.
    /// Returns an error if the connection string provided is invalid.
    // TODO: add examples for connection strings or at least a link to the doc page where
    // connection strings are explained.
    #[classmethod]
    #[pyo3(signature = (connection_string))]
    fn from_connection_string(
        _cls: &Bound<'_, PyType>,
        connection_string: String,
    ) -> PyResult<Self> {
        let client =
            RustIggyClient::from_connection_string(&connection_string).map_err(to_runtime_error)?;
        Ok(Self {
            inner: Arc::new(client),
        })
    }

    /// Sends a ping request to the server to check connectivity.
    /// Raises `RuntimeError` if the connection fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn ping<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(
            py,
            async move { inner.ping().await.map_err(to_runtime_error) },
        )
    }

    /// Get the client's current transport and server address.
    ///
    /// For example, after connecting through a follower, read
    /// `(await client.get_connection_info()).server_address` to see which
    /// endpoint the client selected.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ConnectionInfo]", imports=("collections.abc")))]
    fn get_connection_info<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let info = inner.get_connection_info().await;
            Ok(ConnectionInfo {
                protocol: info.protocol.as_str(),
                server_address: info.server_address,
            })
        })
    }

    /// Get the statistics and details of the server and its running process.
    ///
    /// Requires an authenticated session whose user holds the `read_servers`
    /// or `manage_servers` global permission.
    ///
    /// Returns:
    ///     An awaitable that resolves to `Stats`.
    ///
    /// Raises:
    ///     RuntimeError: If the client is not connected, the session is not
    ///         authenticated, the user lacks the permission, or the request
    ///         fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[Stats]", imports=("collections.abc")))]
    fn get_stats<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let stats = inner.get_stats().await.map_err(to_runtime_error)?;
            Ok(PyStats::from(stats))
        })
    }

    /// Get the info about this client: its connection, the user it logged in
    /// as and the consumer groups it has joined.
    ///
    /// Requires an authenticated session. Unlike `get_client` and
    /// `get_clients`, it needs no permission.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClientInfoDetails`.
    ///
    /// Raises:
    ///     IggyError: If the client is not connected, the session is not
    ///         authenticated, or the request fails. Over HTTP it always
    ///         raises `Feature is unavailable`, because the HTTP client does
    ///         not implement it.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClientInfoDetails]", imports=("collections.abc")))]
    fn get_me<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let client = inner.get_me().await.map_err(to_runtime_error)?;
            Ok(PyClientInfoDetails::from(client))
        })
    }

    /// Get the info about a client connected to the server node that answers
    /// the request, by its id.
    ///
    /// Requires an authenticated session whose user holds the `read_servers`
    /// or `manage_servers` global permission.
    ///
    /// The server gathers the clients from every shard and skips a shard that
    /// does not answer in time, so a connected client can resolve to `None`.
    ///
    /// Args:
    ///     client_id: The id that `get_me` and `get_clients` report as
    ///         `client_id`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClientInfoDetails`, or to `None` if
    ///     no client on that node has the id.
    ///
    /// Raises:
    ///     OverflowError: If `client_id` is outside the unsigned 32-bit range.
    ///         The call raises it before it returns the awaitable.
    ///     IggyError: If the client is not connected, the session is not
    ///         authenticated, or the request fails. A user without the
    ///         permission gets the unauthorized code.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClientInfoDetails | None]", imports=("collections.abc")))]
    fn get_client<'a>(&self, py: Python<'a>, client_id: u32) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let client = inner
                .get_client(client_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(client.map(PyClientInfoDetails::from))
        })
    }

    /// Get the info about every client connected to the server node that
    /// answers the request.
    ///
    /// Requires an authenticated session whose user holds the `read_servers`
    /// or `manage_servers` global permission.
    ///
    /// The server gathers the clients from every shard and leaves out a shard
    /// that does not answer in time, so the list can miss connected clients.
    ///
    /// Returns:
    ///     An awaitable that resolves to `list[ClientInfo]`.
    ///
    /// Raises:
    ///     IggyError: If the client is not connected, the session is not
    ///         authenticated, or the request fails. A user without the
    ///         permission gets the unauthorized code.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[ClientInfo]]", imports=("collections.abc")))]
    fn get_clients<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let clients = inner.get_clients().await.map_err(to_runtime_error)?;
            Ok(clients
                .into_iter()
                .map(PyClientInfo::from)
                .collect::<Vec<_>>())
        })
    }

    /// Capture a diagnostic snapshot of the server as a compressed ZIP archive.
    ///
    /// Requires an authenticated session whose user holds the `manage_servers`
    /// global permission.
    ///
    /// Args:
    ///     snapshot_compression: Archive compression method as a
    ///         `SnapshotCompression` enum.
    ///     snapshot_types: Data to include in the snapshot as a list of
    ///         `SystemSnapshotType` enums. `SystemSnapshotType.All` cannot be
    ///         combined with any other snapshot type.
    ///
    /// Returns:
    ///     An awaitable that resolves to the ZIP archive `bytes`.
    ///
    /// Raises:
    ///     TypeError: If `snapshot_compression` is not a `SnapshotCompression`
    ///         or `snapshot_types` contains elements other than `SystemSnapshotType`.
    ///     ValueError: If `snapshot_types` is empty.
    ///     RuntimeError: If the client is not connected, the session is not
    ///         authenticated, the user lacks the permission, `SystemSnapshotType.All` is
    ///         combined with another snapshot type, the 30-second binary
    ///         operation deadline expires, or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[bytes]", imports=("collections.abc")))]
    fn snapshot<'a>(
        &self,
        py: Python<'a>,
        snapshot_compression: PySnapshotCompression,
        snapshot_types: Vec<PySystemSnapshotType>,
    ) -> PyResult<Bound<'a, PyAny>> {
        if snapshot_types.is_empty() {
            return Err(PyValueError::new_err("snapshot_types must not be empty"));
        }

        let mut parsed_types = Vec::with_capacity(snapshot_types.len());
        for snapshot_type in snapshot_types {
            let rust_type = SystemSnapshotType::from(snapshot_type);
            if !parsed_types.contains(&rust_type) {
                parsed_types.push(rust_type);
            }
        }

        let inner = self.inner.clone();
        let compression = SnapshotCompression::from(snapshot_compression);
        future_into_py(py, async move {
            let snapshot = inner
                .snapshot(compression, parsed_types)
                .await
                .map_err(to_runtime_error)?;
            Ok(Python::attach(|py| PyBytes::new(py, &snapshot.0).unbind()))
        })
    }

    /// Retire the geo origin of a datacenter that never returns.
    ///
    /// The cluster then follows nothing more of the origin: its shadow topics
    /// serve what they hold until their retention removes it, and a client
    /// may delete them. Retiring an origin that is retired already changes
    /// nothing. A datacenter that comes back needs another origin name.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     origin: The origin name of the lost datacenter, such as `"dc-a"`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` once the cluster committed
    ///     the retirement.
    ///
    /// Raises:
    ///     IggyError: If the user lacks the permission, the server refuses
    ///         the origin, or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn retire_geo_origin<'a>(&self, py: Python<'a>, origin: String) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .retire_geo_origin(&origin)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Get cluster metadata including node replica ids, endpoints, roles, and statuses.
    ///
    /// Requires authentication.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMetadata`.
    ///
    /// Raises:
    ///     IggyError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMetadata]", imports=("collections.abc")))]
    fn get_cluster_metadata<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let metadata = inner
                .get_cluster_metadata()
                .await
                .map_err(to_runtime_error)?;
            Ok(PyClusterMetadata::from(metadata))
        })
    }

    /// Get the stable identity of the cluster: its name, geo origin, and `cluster_uid`.
    ///
    /// Requires authentication, and no special permission.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterIdentity`.
    ///
    /// Raises:
    ///     IggyError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterIdentity]", imports=("collections.abc")))]
    fn get_cluster_identity<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let identity = inner
                .get_cluster_identity()
                .await
                .map_err(to_runtime_error)?;
            Ok(PyClusterIdentity::from_parts(
                identity.name,
                identity.geo_origin,
                identity.cluster_uid.map(|uid| uid.to_string()),
            ))
        })
    }

    /// Read one page of cluster members in node id order with observer evidence.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     after: Cursor from a previous page's `next` attribute, or `None` for the first page.
    ///     limit: Maximum members per page, or `None` for the server default.
    ///     descending: Walk in descending node id order when `True`.
    ///     cursor: Alias for `after`. Do not pass both.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMembers`.
    ///
    /// Raises:
    ///     ValueError: If both `after` and `cursor` are provided.
    ///     IggyError: If the query is invalid or the request fails.
    #[pyo3(signature = (after=None, limit=None, descending=false, *, cursor=None, order=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMembers]", imports=("collections.abc")))]
    fn get_cluster_members_page<'a>(
        &self,
        py: Python<'a>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] after: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        descending: bool,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let page_cursor = resolve_page_cursor(after, cursor)?;
        let query = validated_page_query(order, descending, limit, page_cursor)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let members = inner
                .get_cluster_members_page(&query)
                .await
                .map_err(to_runtime_error)?;
            Ok(PyClusterMembers::from(members))
        })
    }

    /// Read one cluster operation with one page of its partition group progress.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     selector_kind: `"active"`, `"operation"`, `"request"`, a `ClusterOperationSelector`,
    ///         or `None` (inferred from `operation_id`/`request_id`, defaulting to `"active"`).
    ///     operation_id: Numeric operation id when selecting by operation.
    ///     request_id: 32-hex-character request id when selecting by request.
    ///     after: Cursor from a previous operation page's `next` attribute, or `None`.
    ///     limit: Maximum group progress entries per page, or `None` for the server default.
    ///     cursor: Alias for `after`. Do not pass both.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterOperation`.
    ///
    /// Raises:
    ///     ValueError: If the selector arguments or `request_id` are invalid.
    ///     IggyError: If the query is invalid or the request fails.
    #[pyo3(signature = (selector_kind=None, operation_id=None, request_id=None, after=None, limit=None, *, cursor=None, order=None, descending=false))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterOperation]", imports=("collections.abc")))]
    #[allow(clippy::too_many_arguments)]
    fn get_cluster_operation<'a>(
        &self,
        py: Python<'a>,
        #[gen_stub(override_type(type_repr = "ClusterOperationSelector | builtins.str | None"))]
        selector_kind: Option<&Bound<'_, PyAny>>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] operation_id: Option<u64>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] request_id: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] after: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
        descending: bool,
    ) -> PyResult<Bound<'a, PyAny>> {
        let selector = resolve_operation_selector(selector_kind, operation_id, request_id)?;
        let page_cursor = resolve_page_cursor(after, cursor)?;
        let query = validated_page_query(order, descending, limit, page_cursor)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let operation = inner
                .get_cluster_operation(selector, &query)
                .await
                .map_err(to_runtime_error)?;
            Ok(PyClusterOperation::from(operation))
        })
    }

    /// Admit a new node as a nonvoting learner with a cluster-bound join grant verifier.
    ///
    /// Requires root or the global `manage_servers` permission. Reuse `request_id`
    /// and `expected_revision` on uncertain retries.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     endpoint: Joining node addresses as `ClusterNodeEndpoint`.
    ///     grant_verifier: 64-hex-character BLAKE3 verifier derived from `JoinGrantSecret`.
    ///     expires_at_us: Grant expiry timestamp in Unix microseconds.
    ///     requested_slot: Optional node slot in `0..32`; `None` picks the lowest free slot.
    ///     rack: Optional rack label for the node.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id`, `grant_verifier`, or `requested_slot` is invalid.
    ///     IggyError: If the server refuses the admission or the request fails.
    #[pyo3(signature = (request_id, expected_revision, endpoint, grant_verifier, expires_at_us, requested_slot=None, rack=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    #[allow(clippy::too_many_arguments)]
    fn admit_cluster_node<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        endpoint: &PyClusterNodeEndpoint,
        grant_verifier: &str,
        expires_at_us: u64,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] requested_slot: Option<u8>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] rack: Option<String>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let admission = build_admit_cluster_node(
            request_id,
            expected_revision,
            endpoint,
            grant_verifier,
            expires_at_us,
            requested_slot,
            rack,
        )?;
        let inner = self.inner.clone();

        cluster_mutation(
            py,
            async move { inner.admit_cluster_node(&admission).await },
        )
    }

    /// Cancel a pending or expired admission, or stop a placement or maintenance operation.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     operation_id: Numeric id of the operation to cancel.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` is invalid.
    ///     IggyError: If the server refuses the cancellation or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn cancel_cluster_admission<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        operation_id: u64,
    ) -> PyResult<Bound<'a, PyAny>> {
        let cancellation =
            build_cancel_cluster_admission(request_id, expected_revision, operation_id)?;
        let inner = self.inner.clone();

        cluster_mutation(py, async move {
            inner.cancel_cluster_admission(&cancellation).await
        })
    }

    /// Move one partition's consensus group to an ordered list of target nodes.
    ///
    /// Requires root or the global `manage_servers` permission. The order of
    /// `target_nodes` is preserved verbatim.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     stream_id: Numeric stream id.
    ///     topic_id: Numeric topic id.
    ///     partition_id: Numeric partition id.
    ///     target_nodes: Ordered target node slots in `0..32`.
    ///     primary_node: Target node slot that leads the target configuration first.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or any node slot is invalid.
    ///     IggyError: If the server refuses the move or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    #[allow(clippy::too_many_arguments)]
    fn move_cluster_partition<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        stream_id: u32,
        topic_id: u32,
        partition_id: u32,
        target_nodes: Vec<u8>,
        primary_node: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let movement = build_move_cluster_partition(
            request_id,
            expected_revision,
            stream_id,
            topic_id,
            partition_id,
            target_nodes,
            primary_node,
        )?;
        let inner = self.inner.clone();

        cluster_mutation(
            py,
            async move { inner.move_cluster_partition(&movement).await },
        )
    }

    /// Evacuate every partition copy off `node_id` and retire it.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     node_id: Node slot in `0..32` to evacuate.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or `node_id` is invalid.
    ///     IggyError: If the server refuses the evacuation or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn evacuate_cluster_node<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        node_id: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let evacuation = build_evacuate_cluster_node(request_id, expected_revision, node_id)?;
        let inner = self.inner.clone();

        cluster_mutation(
            py,
            async move { inner.evacuate_cluster_node(&evacuation).await },
        )
    }

    /// Redistribute partition copies onto the given node slots.
    ///
    /// Requires root or the global `manage_servers` permission. The order of
    /// `node_ids` is preserved verbatim.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     node_ids: Node slots in `0..32` receiving copies (strictly ascending for server validation).
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or any node slot is invalid.
    ///     IggyError: If the server refuses the redistribution or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn redistribute_cluster_nodes<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        node_ids: Vec<u8>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let redistribution =
            build_redistribute_cluster_nodes(request_id, expected_revision, node_ids)?;
        let inner = self.inner.clone();

        cluster_mutation(py, async move {
            inner.redistribute_cluster_nodes(&redistribution).await
        })
    }

    /// Replace `node_id` with an empty admitted spare node `spare_node_id`.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     node_id: Node slot in `0..32` to replace.
    ///     spare_node_id: Empty spare node slot in `0..32`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or either node slot is invalid.
    ///     IggyError: If the server refuses the replacement or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn replace_cluster_node<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        node_id: u8,
        spare_node_id: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let replacement =
            build_replace_cluster_node(request_id, expected_revision, node_id, spare_node_id)?;
        let inner = self.inner.clone();

        cluster_mutation(
            py,
            async move { inner.replace_cluster_node(&replacement).await },
        )
    }

    /// Open a maintenance window on `node_id` to drain its primary duties.
    ///
    /// Requires root or the global `manage_servers` permission. Cancel the
    /// resulting operation to close the maintenance window.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     node_id: Node slot in `0..32` to place into maintenance.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or `node_id` is invalid.
    ///     IggyError: If the server refuses maintenance or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn maintain_cluster_node<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        node_id: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let maintenance = build_maintain_cluster_node(request_id, expected_revision, node_id)?;
        let inner = self.inner.clone();

        cluster_mutation(py, async move {
            inner.maintain_cluster_node(&maintenance).await
        })
    }

    /// Promote bound learner nodes to voting members of the metadata group.
    ///
    /// Requires root or the global `manage_servers` permission. The order of
    /// `nodes` is preserved verbatim.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     nodes: Ordered learner node slots in `0..32` to promote.
    ///     primary_node: Voter slot in `0..32` that leads the new configuration first.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or any node slot is invalid.
    ///     IggyError: If the server refuses the promotion or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn promote_metadata_voters<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        nodes: Vec<u8>,
        primary_node: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let request =
            build_promote_metadata_voters(request_id, expected_revision, nodes, primary_node)?;
        let inner = self.inner.clone();

        cluster_mutation(
            py,
            async move { inner.promote_metadata_voters(&request).await },
        )
    }

    /// Remove one voter from the metadata group while keeping it a cluster member.
    ///
    /// Requires root or the global `manage_servers` permission.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     node: Voter node slot in `0..32` to remove.
    ///     primary_node: Remaining voter slot in `0..32` that leads the new configuration first.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` or either node slot is invalid.
    ///     IggyError: If the server refuses the removal or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn remove_metadata_voter<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        node: u8,
        primary_node: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let request =
            build_remove_metadata_voter(request_id, expected_revision, node, primary_node)?;
        let inner = self.inner.clone();

        cluster_mutation(
            py,
            async move { inner.remove_metadata_voter(&request).await },
        )
    }

    /// Start a coordinated release activation from `source_level` to `target_level`.
    ///
    /// Requires root or the global `manage_servers` permission. Reuse `request_id`
    /// and `expected_revision` on uncertain retries.
    ///
    /// Args:
    ///     request_id: Nonzero 32-hex-character request id.
    ///     expected_revision: Membership revision from `get_cluster_members_page`.
    ///     source_level: Expected current release level.
    ///     target_level: Release level to publish once every group crosses its barrier.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ClusterMutation`.
    ///
    /// Raises:
    ///     ValueError: If `request_id` is invalid.
    ///     IggyError: If the server refuses the activation or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ClusterMutation]", imports=("collections.abc")))]
    fn activate_release<'a>(
        &self,
        py: Python<'a>,
        request_id: &str,
        expected_revision: u64,
        source_level: u32,
        target_level: u32,
    ) -> PyResult<Bound<'a, PyAny>> {
        let request =
            build_activate_release(request_id, expected_revision, source_level, target_level)?;
        let inner = self.inner.clone();

        cluster_mutation(py, async move { inner.activate_release(&request).await })
    }

    /// Describe the option catalog for a resource scope.
    ///
    /// This is the discovery surface for the `options` argument on
    /// `create_topic`/`update_topic`: a key outside the catalog is refused at
    /// create, and the binary transports carry only the error code back.
    ///
    /// Args:
    ///     scope: One of `"topic"`, `"stream"`, `"user"`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `list[OptionSpec]`, empty for a scope
    ///     with no keys yet.
    ///
    /// Raises:
    ///     ValueError: If the scope name is not one of the three above.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[OptionSpec]]", imports=("collections.abc")))]
    fn describe_options<'a>(&self, py: Python<'a>, scope: &str) -> PyResult<Bound<'a, PyAny>> {
        let scope = crate::options::options_scope_from_str(scope)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let specs = inner
                .describe_options(scope)
                .await
                .map_err(to_runtime_error)?;
            Ok(specs
                .into_iter()
                .map(PyOptionSpec::from)
                .collect::<Vec<_>>())
        })
    }

    /// Reads one page of the metadata change log, or of the current state.
    ///
    /// Requires root or the global `manage_servers` permission. Keep the
    /// page's `next` cursor and send it back in `MetadataChangeStart.After`.
    ///
    /// Args:
    ///     start: Where to start, as `MetadataChangeStart`.
    ///     groups: The groups to read as `list[MetadataChangeGroup] | None`.
    ///         `None` or an empty list reads every group. A current state scan
    ///         needs the parent groups of each group, for example `Topics`
    ///         with `Streams`.
    ///     since: Keep records prepared at or after this Unix time in
    ///         microseconds. Only with `Earliest` and `After`.
    ///     until: Keep records prepared at or before this Unix time in
    ///         microseconds. Only with `Earliest` and `After`.
    ///     limit: Records or items per page, 1 to 1000. Defaults to 100.
    ///
    /// Returns:
    ///     An awaitable that resolves to `MetadataChanges`.
    ///
    /// Raises:
    ///     IggyError: With the invalid command code before anything is sent
    ///         when the query is refused, or when the request fails. A user
    ///         without the permission gets the unauthorized code.
    #[pyo3(signature = (start, *, groups=None, since=None, until=None, limit=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[MetadataChanges]", imports=("collections.abc")))]
    fn get_metadata_changes<'a>(
        &self,
        py: Python<'a>,
        start: &MetadataChangeStart,
        #[gen_stub(override_type(type_repr = "builtins.list[MetadataChangeGroup] | None"))]
        groups: Option<Vec<MetadataChangeGroup>>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] since: Option<u64>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] until: Option<u64>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let query = validated_query(start, groups, since, until, limit)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let changes = inner
                .get_metadata_changes(&query)
                .await
                .map_err(to_runtime_error)?;
            MetadataChanges::try_from(changes)
        })
    }

    /// Logs in the user with the given credentials.
    ///
    /// Returns:
    ///     An awaitable that resolves to `IdentityInfo`.
    ///     `access_token` is set only on HTTP; binary transports leave it `None`.
    ///
    /// Raises:
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[IdentityInfo]", imports=("collections.abc")))]
    fn login_user<'a>(
        &self,
        py: Python<'a>,
        username: String,
        password: String,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let identity = inner
                .login_user(&username, &password)
                .await
                .map_err(to_runtime_error)?;
            Ok(PyIdentityInfo::from(identity))
        })
    }

    /// Logs in with a personal access token created separately.
    ///
    /// Args:
    ///     token: Raw PAT string.
    ///
    /// Returns:
    ///     An awaitable that resolves to `IdentityInfo`.
    ///
    /// Raises:
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[IdentityInfo]", imports=("collections.abc")))]
    fn login_with_personal_access_token<'a>(
        &self,
        py: Python<'a>,
        token: String,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let identity = inner
                .login_with_personal_access_token(&token)
                .await
                .map_err(to_runtime_error)?;
            Ok(PyIdentityInfo::from(identity))
        })
    }

    /// Get the personal access tokens of the signed-in user.
    ///
    /// Returns:
    ///     An awaitable that resolves to `list[PersonalAccessTokenInfo]`.
    ///
    /// Raises:
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[PersonalAccessTokenInfo]]", imports=("collections.abc")))]
    fn get_personal_access_tokens<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let tokens = inner
                .get_personal_access_tokens()
                .await
                .map_err(to_runtime_error)?;
            Ok(tokens
                .into_iter()
                .map(|token| PyPersonalAccessTokenInfo {
                    name: token.name,
                    expiry: token.expiry_at.map(|expiry| expiry.as_micros()),
                })
                .collect::<Vec<_>>())
        })
    }

    /// Delete a personal access token of the signed-in user by name.
    ///
    /// Deleting the token this client signed in with ends its own session, and auto-login
    /// with that token cannot sign in again.
    ///
    /// Args:
    ///     name: Token name as `str`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the token is deleted.
    ///
    /// Raises:
    ///     RuntimeError: If no token has this name or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_personal_access_token<'a>(
        &self,
        py: Python<'a>,
        name: String,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .delete_personal_access_token(&name)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Get the info about a specific user by unique ID or username.
    ///
    /// Args:
    ///     user_id: User identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `UserInfoDetails` if the user exists,
    ///     or `None` otherwise.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[UserInfoDetails | None]", imports=("collections.abc")))]
    fn get_user<'a>(&self, py: Python<'a>, user_id: PyIdentifier) -> PyResult<Bound<'a, PyAny>> {
        let user_id = Identifier::try_from(user_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let user = inner.get_user(&user_id).await.map_err(to_runtime_error)?;
            Ok(user.map(PyUserInfoDetails::from))
        })
    }

    /// Get the info about all the users, in id order.
    ///
    /// The list is read in pages of 1,000, so it is not one consistent read.
    /// A user that someone creates or deletes during the read can appear or
    /// not appear. `get_users_page` reads one page.
    ///
    /// Returns:
    ///     An awaitable that resolves to `list[UserInfo]`.
    ///
    /// Raises:
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[UserInfo]]", imports=("collections.abc")))]
    fn get_users<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let users = inner.get_users().await.map_err(to_runtime_error)?;
            Ok(users.into_iter().map(PyUserInfo::from).collect::<Vec<_>>())
        })
    }

    /// Reads one page of the users. `name` matches the username.
    ///
    /// Takes the keyword arguments of `get_streams_page`, with the same
    /// cursor rules.
    ///
    /// Returns:
    ///     An awaitable that resolves to `UsersPage`.
    ///
    /// Raises:
    ///     OverflowError: If `limit` is outside the unsigned 32-bit range.
    ///     IggyError: As for `get_streams_page`. A user without the permission
    ///         to read the users gets the unauthorized code.
    #[pyo3(signature = (*, order=None, descending=false, limit=None, cursor=None, name=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[UsersPage]", imports=("collections.abc")))]
    fn get_users_page<'a>(
        &self,
        py: Python<'a>,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
        descending: bool,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] name: Option<String>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let query = validated_named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let page = inner
                .get_users_page(&query)
                .await
                .map_err(to_runtime_error)?;
            UsersPage::try_from(page)
        })
    }

    /// Create a new user.
    ///
    /// Args:
    ///     username: Username as `str`.
    ///     password: Password as `str`.
    ///     status: User status as `UserStatus | None`; defaults to `UserStatus.Active`.
    ///     permissions: Permissions as `Permissions | None`; the user has none when `None`.
    ///     options: User options as `UserOptions | None`.
    ///
    /// Returns:
    ///     An awaitable that resolves to the created `UserInfoDetails`.
    ///
    /// Raises:
    ///     RuntimeError: If an argument is invalid or the request fails.
    #[pyo3(signature = (username, password, status=None, permissions=None, options=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[UserInfoDetails]", imports=("collections.abc")))]
    fn create_user<'a>(
        &self,
        py: Python<'a>,
        username: String,
        password: String,
        #[gen_stub(override_type(type_repr = "UserStatus | None"))] status: Option<PyUserStatus>,
        #[gen_stub(override_type(type_repr = "Permissions | None"))] permissions: Option<
            PyPermissions,
        >,
        #[gen_stub(override_type(type_repr = "UserOptions | None"))] options: Option<UserOptions>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let status = status.map_or(UserStatus::Active, UserStatus::from);
        let permissions = permissions.map(|permissions| permissions.inner);
        let options = options.map(|options| options.inner).unwrap_or_default();
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let user = inner
                .create_user(&username, &password, status, permissions, &options)
                .await
                .map_err(to_runtime_error)?;
            Ok(PyUserInfoDetails::from(user))
        })
    }

    /// Update a user by unique ID or username.
    ///
    /// A patch: only the fields passed change, every other setting keeps its
    /// value. Renaming the user this client is signed in as also updates the
    /// credentials a reconnect replays.
    ///
    /// Args:
    ///     user_id: User identifier as `str | int`.
    ///     username: New username as `str | None`; unchanged when `None`.
    ///     status: New status as `UserStatus | None`; unchanged when `None`.
    ///         Deactivating a user ends its sessions.
    ///     reset: Keys to return to their defaults as `list[OptionKey] | None`.
    ///         No user key is resettable yet, so any key is refused.
    ///     options: Additional option keys as `dict[str, str] | None`,
    ///         forwarded to the server. No other user key exists yet, so a
    ///         current server rejects every key.
    ///     raw_reset: Additional reset names as `list[str] | None`, sent
    ///         verbatim so a key newer than this build can be reset. The
    ///         server decides them.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the user is updated.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     OptionError: A `RuntimeError` carrying the error `code` and
    ///         `kind` when the client or the server refuses an option.
    ///     RuntimeError: Before anything is sent, if the update changes
    ///         nothing, names a key both set and reset, or resets a key that
    ///         cannot be reset. Otherwise if the request fails.
    #[pyo3(signature = (user_id, username=None, status=None, reset=None, options=None, raw_reset=None))]
    #[allow(clippy::too_many_arguments)]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn update_user<'a>(
        &self,
        py: Python<'a>,
        user_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] username: Option<String>,
        #[gen_stub(override_type(type_repr = "UserStatus | None"))] status: Option<PyUserStatus>,
        #[gen_stub(override_type(type_repr = "builtins.list[OptionKey] | None"))] reset: Option<
            Vec<OptionKey>,
        >,
        #[gen_stub(override_type(type_repr = "builtins.dict[builtins.str, builtins.str] | None"))]
        options: Option<BTreeMap<String, String>>,
        #[gen_stub(override_type(type_repr = "builtins.list[builtins.str] | None"))]
        raw_reset: Option<Vec<String>>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let user_id = Identifier::try_from(user_id)?;
        let update_options = UserUpdateOptions {
            username,
            status: status.map(UserStatus::from),
            reset: reset_keys(reset),
            raw_reset: raw_reset.into_iter().flatten().collect(),
            raw: options.unwrap_or_default(),
        };
        update_options.to_patch().map_err(to_runtime_error)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .update_user(&user_id, &update_options)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Delete a user by unique ID or username.
    ///
    /// Args:
    ///     user_id: User identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the user is deleted.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_user<'a>(&self, py: Python<'a>, user_id: PyIdentifier) -> PyResult<Bound<'a, PyAny>> {
        let user_id = Identifier::try_from(user_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .delete_user(&user_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Update the permissions of a user by unique ID or username.
    ///
    /// This is a full replacement: the given permissions overwrite the previous
    /// ones, and `None` removes them entirely.
    ///
    /// Args:
    ///     user_id: User identifier as `str | int`.
    ///     permissions: New permissions as `Permissions | None`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the permissions are updated.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[pyo3(signature = (user_id, permissions))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn update_permissions<'a>(
        &self,
        py: Python<'a>,
        user_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "Permissions | None"))] permissions: Option<
            PyPermissions,
        >,
    ) -> PyResult<Bound<'a, PyAny>> {
        let user_id = Identifier::try_from(user_id)?;
        let permissions = permissions.map(|permissions| permissions.inner);
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .update_permissions(&user_id, permissions)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Change the password of a user by unique ID or username.
    ///
    /// Args:
    ///     user_id: User identifier as `str | int`.
    ///     current_password: Current password as `str`.
    ///     new_password: New password as `str`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the password is changed.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the current password is wrong or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn change_password<'a>(
        &self,
        py: Python<'a>,
        user_id: PyIdentifier,
        current_password: String,
        new_password: String,
    ) -> PyResult<Bound<'a, PyAny>> {
        let user_id = Identifier::try_from(user_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .change_password(&user_id, &current_password, &new_password)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Log out the currently authenticated user.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the user is logged out.
    ///
    /// Raises:
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn logout_user<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner.logout_user().await.map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Connects the IggyClient to its service and starts the heartbeat task.
    /// Raises `RuntimeError` if the connection fails. Over HTTP there is no
    /// connection to establish, so only the heartbeat starts and this call
    /// succeeds even against an unreachable server.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn connect<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner.connect().await.map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Closes the current connection. Repeated calls are safe. Call `connect`
    /// to use the client again. Over TCP and QUIC, that `connect` first waits
    /// for the rest of `reestablish_after` (5 s by default). The sign-in made
    /// with `login_user` is dropped, so it must be repeated after reconnecting.
    /// A client configured with auto-login credentials signs in again on
    /// `connect`. Until then, requests fail with `RuntimeError`, and nothing
    /// connects the client again in the background, even with auto-login
    /// credentials. Over HTTP there is no connection to close and this call
    /// does nothing.
    ///
    /// Raises:
    ///     RuntimeError: If the connection cannot be closed.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn disconnect<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner.disconnect().await.map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Replays the exact retained operation until its final result or the deadline.
    /// A committed rejection raises its original error and frees the lane.
    /// Uncertainty keeps the operation retained. HTTP does not support this operation.
    /// A fetch progress block raises code 14010 without replaying. Only explicit
    /// abandon_operation releases it, accepting the unknown server outcome.
    /// `timeout` must be a positive timedelta; omission or None uses 30 seconds.
    #[pyo3(signature = (operation_id, *, timeout=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn resolve_operation<'a>(
        &self,
        py: Python<'a>,
        operation_id: u64,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        timeout: Option<Py<PyDelta>>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let timeout = timeout
            .as_ref()
            .map(py_delta_to_iggy_duration)
            .transpose()?
            .map(|timeout| reject_zero(timeout, "timeout"))
            .transpose()?
            .map_or(DEFAULT_RESOLVE_TIMEOUT, |timeout| {
                timeout.get().get_duration()
            });
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| PyValueError::new_err("'timeout' is too large"))?;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .resolve_operation(operation_id, deadline)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Releases a retained operation without claiming whether it committed.
    /// For a fetch, this releases every affected partition without stopping the old request.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn abandon_operation<'a>(
        &self,
        py: Python<'a>,
        operation_id: u64,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .abandon_operation(operation_id)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Closes the connection. Shut down background producers with
    /// `IggyProducer.shutdown()` and stop iterating consumers before this call,
    /// because they share the connection. Otherwise background producers drop
    /// queued messages and consumer iterators hang. Later requests fail with
    /// `RuntimeError`. Repeated calls are safe. Over HTTP there is no
    /// connection to close, but the heartbeat that `connect` started keeps
    /// sending pings until the client is dropped.
    ///
    /// Raises:
    ///     RuntimeError: If the client cannot be shut down.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn shutdown<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner.shutdown().await.map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Create a new stream.
    ///
    /// On a server with encryption enabled every stream is stored under its
    /// own key: the one `options` carries, or one the server generates. The
    /// returned details report only the key's source and fingerprints.
    ///
    /// Args:
    ///     name: Stream name as `str`, between 1 and 255 UTF-8 bytes.
    ///     options: Stream options as `StreamOptions | None`.
    ///
    /// Returns:
    ///     An awaitable that resolves to the created `StreamDetails`.
    ///
    /// Raises:
    ///     RuntimeError: If the stream cannot be created, for example when
    ///         `options` carries a key and the server has no encryption key.
    #[pyo3(signature = (name, options=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[StreamDetails]", imports=("collections.abc")))]
    fn create_stream<'a>(
        &self,
        py: Python<'a>,
        name: String,
        #[gen_stub(override_type(type_repr = "StreamOptions | None"))] options: Option<
            StreamOptions,
        >,
    ) -> PyResult<Bound<'a, PyAny>> {
        let options = options.map(|options| options.inner).unwrap_or_default();
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let stream = inner
                .create_stream(&name, &options)
                .await
                .map_err(to_runtime_error)?;
            Ok(StreamDetails::from(stream))
        })
    }

    /// Gets stream by id.
    /// Returns the stream details, or `None` if the stream does not exist.
    /// Raises `RuntimeError` on failure. Over TCP, QUIC and WebSocket, a reply
    /// larger than the reply size limit raises `IggyError` with code 97
    /// (`ReplyTooLarge`). `get_topics_page` reads the topics in pages.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[StreamDetails | None]", imports=("collections.abc")))]
    fn get_stream<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let stream = inner
                .get_stream(&stream_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(stream.map(StreamDetails::from))
        })
    }

    /// Return the streams the user may read, in id order.
    ///
    /// The list is read in pages of 1,000, so it is not one consistent read.
    /// A stream that someone creates or deletes during the read can appear or
    /// not appear. `get_streams_page` reads one page.
    ///
    /// Returns:
    ///     A list of `Stream` summaries, the streams the user may read.
    ///
    /// Raises:
    ///     RuntimeError: If the client is not authenticated or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[Stream]]", imports=("collections.abc")))]
    fn get_streams<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let streams = inner.get_streams().await.map_err(to_runtime_error)?;
            Ok(streams.into_iter().map(Stream::from).collect::<Vec<_>>())
        })
    }

    /// Reads one page of the streams the user may read.
    ///
    /// Pass the page's `next` as `cursor`, with the same other arguments, to
    /// read the next page. The read ends at the first page whose `next` is
    /// `None`. A page can be empty and still have a `next`.
    ///
    /// Args:
    ///     order: `PageOrder.Id`, the default, or `PageOrder.Created`.
    ///     descending: Read from the last item to the first.
    ///     limit: Items per page, 1 to 1000. Defaults to 100.
    ///     cursor: The `next` of the previous page, `None` for the first page.
    ///     name: Keep only the items whose name holds this text, case-sensitive.
    ///         1 to 255 bytes.
    ///
    /// Returns:
    ///     An awaitable that resolves to `StreamsPage`.
    ///
    /// Raises:
    ///     OverflowError: If `limit` is outside the unsigned 32-bit range.
    ///     IggyError: If the request fails. A cursor or a query that breaks
    ///         the page rules raises it with the invalid command code before
    ///         anything is sent. The server refuses a cursor that it cannot
    ///         use, such as the cursor of another order, with the same code.
    ///         Over HTTP, a refusal from the server has code 300 (HTTP response
    ///         error), and its message holds the server error body. The page
    ///         holds the streams the user may read, so a user without a
    ///         grant gets an empty page.
    #[pyo3(signature = (*, order=None, descending=false, limit=None, cursor=None, name=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[StreamsPage]", imports=("collections.abc")))]
    fn get_streams_page<'a>(
        &self,
        py: Python<'a>,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
        descending: bool,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] name: Option<String>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let query = validated_named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let page = inner
                .get_streams_page(&query)
                .await
                .map_err(to_runtime_error)?;
            StreamsPage::try_from(page)
        })
    }

    /// Update a stream selected by name or numeric ID.
    ///
    /// A patch: only the fields passed change. The stream keeps its id, its
    /// encryption key and its data. `stream_id` accepts a stream name as `str`
    /// or numeric ID as `int`. A decimal-only string is interpreted as a
    /// numeric ID. Renaming a stream to its current name succeeds without
    /// changing it.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     name: New stream name as `str | None`, unique and between 1 and 255
    ///         UTF-8 bytes, unchanged when `None`.
    ///     reset: Keys to return to their defaults as `list[OptionKey] | None`.
    ///         No stream key is resettable, so any key is refused.
    ///     options: Additional option keys as `dict[str, str] | None`, forwarded
    ///         to the server. Current server versions reject all stream update
    ///         option keys.
    ///     raw_reset: Additional reset names as `list[str] | None`, sent
    ///         verbatim so a key newer than this build can be reset. The
    ///         server decides them.
    ///
    /// Returns:
    ///     None.
    ///
    /// Raises:
    ///     TypeError: If `stream_id` is not `str` or an integer in
    ///         `0..=2**32 - 1`, or `name` is not `str`.
    ///     ValueError: If a string identifier is empty or exceeds 255 UTF-8 bytes.
    ///     OptionError: A `RuntimeError` carrying the error `code` and
    ///         `kind` when the client or the server refuses an option.
    ///     RuntimeError: Before anything is sent, if the update changes
    ///         nothing, the name does not fit, or a reset key cannot be reset.
    ///         Otherwise if the client is not authenticated, the user lacks
    ///         global `manage_streams` or per-stream `manage_stream` permission,
    ///         the stream does not exist, the new name is already used, or the
    ///         request fails.
    #[pyo3(signature = (stream_id, name=None, reset=None, options=None, raw_reset=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn update_stream<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] name: Option<String>,
        #[gen_stub(override_type(type_repr = "builtins.list[OptionKey] | None"))] reset: Option<
            Vec<OptionKey>,
        >,
        #[gen_stub(override_type(type_repr = "builtins.dict[builtins.str, builtins.str] | None"))]
        options: Option<BTreeMap<String, String>>,
        #[gen_stub(override_type(type_repr = "builtins.list[builtins.str] | None"))]
        raw_reset: Option<Vec<String>>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let update_options = StreamUpdateOptions {
            name,
            reset: reset_keys(reset),
            raw_reset: raw_reset.into_iter().flatten().collect(),
            raw: options.unwrap_or_default(),
        };
        update_options.to_patch().map_err(to_runtime_error)?;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .update_stream(&stream_id, &update_options)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Delete a stream selected by name or numeric ID.
    ///
    /// Deletion removes the stream and all of its topics, partitions, and messages.
    /// `stream_id` accepts a stream name as `str` or numeric ID as `int`. A
    /// decimal-only string is interpreted as a numeric ID.
    ///
    /// Returns:
    ///     None.
    ///
    /// Raises:
    ///     TypeError: If `stream_id` is not `str` or an integer in
    ///         `0..=2**32 - 1`.
    ///     ValueError: If a string identifier is empty or exceeds 255 UTF-8 bytes.
    ///     RuntimeError: If the client is not authenticated, the user lacks global
    ///         `manage_streams` or per-stream `manage_stream` permission, the
    ///         stream does not exist, or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_stream<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .delete_stream(&stream_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Creates a new topic.
    ///
    /// Args:
    ///     stream: Stream identifier as `str | int`.
    ///     name: Topic name as `str`.
    ///     options: Topic options as `TopicOptions | None`. Without options the
    ///         topic gets one partition and every setting resolves against the
    ///         server default at admission.
    ///
    /// Returns:
    ///     An awaitable that resolves to the created `TopicDetails`.
    ///
    /// Raises:
    ///     RuntimeError: If an argument is invalid or the request fails.
    #[pyo3(signature = (stream, name, options=None))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[TopicDetails]", imports=("collections.abc")))]
    fn create_topic<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        name: String,
        #[gen_stub(override_type(type_repr = "TopicOptions | None"))] options: Option<TopicOptions>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let topic_options = options.map(|options| options.inner).unwrap_or_default();
        let stream = Identifier::try_from(stream)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let topic = inner
                .create_topic(&stream, &name, &topic_options)
                .await
                .map_err(to_runtime_error)?;
            Ok(TopicDetails::from(topic))
        })
    }

    /// Gets topic by stream and id.
    /// Returns the topic details, or `None` if the topic does not exist.
    /// Raises `RuntimeError` on failure. Over TCP, QUIC and WebSocket, a reply
    /// larger than the reply size limit raises `IggyError` with code 97
    /// (`ReplyTooLarge`). `get_partitions_page` reads the partitions in pages.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[TopicDetails | None]", imports=("collections.abc")))]
    fn get_topic<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let topic = inner
                .get_topic(&stream_id, &topic_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(topic.map(TopicDetails::from))
        })
    }

    /// Get the topics of a stream, in id order. The list holds only the
    /// topics the user may read.
    ///
    /// The list is read in pages of 1,000, so it is not one consistent read.
    /// A topic that someone creates or deletes during the read can appear or
    /// not appear. If the stream goes missing after the first page, the read
    /// fails for a user with a global read grant, and ends there for any other
    /// user. `get_topics_page` reads one page.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `list[Topic]`.
    ///
    /// Raises:
    ///     RuntimeError: If the identifier is invalid or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[Topic]]", imports=("collections.abc")))]
    fn get_topics<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let topics = inner
                .get_topics(&stream_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(topics.into_iter().map(Topic::from).collect::<Vec<_>>())
        })
    }

    /// Reads one page of the topics of a stream. A missing stream, or one the
    /// user may read no topic of, gives an empty page without `next`. For a
    /// user with a global read grant, a page read with a cursor raises
    /// `IggyError` instead, because the stream was deleted during the walk.
    ///
    /// Takes the keyword arguments of `get_streams_page`, with the same
    /// cursor rules.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `TopicsPage`.
    ///
    /// Raises:
    ///     ValueError: If the identifier is invalid.
    ///     OverflowError: If `limit` is outside the unsigned 32-bit range.
    ///     IggyError: As for `get_streams_page`. The page holds the topics
    ///         the user may read.
    #[pyo3(signature = (stream_id, *, order=None, descending=false, limit=None, cursor=None, name=None))]
    #[allow(clippy::too_many_arguments)]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[TopicsPage]", imports=("collections.abc")))]
    fn get_topics_page<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
        descending: bool,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] name: Option<String>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let query = validated_named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let page = inner
                .get_topics_page(&stream_id, &query)
                .await
                .map_err(to_runtime_error)?;
            TopicsPage::try_from(page)
        })
    }

    /// Update an existing topic.
    ///
    /// A patch, not a replacement: only the fields passed change, every other
    /// setting keeps its value. Settings fixed at creation, such as the
    /// compression algorithm, have no field here.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     name: New topic name as `str | None`, unchanged when `None`.
    ///     message_expiry: Message expiry as `IggyExpiry | None`, unchanged
    ///         when `None`. `IggyExpiry.ServerDefault()` changes nothing either,
    ///         reset `OptionKey.MessageExpiry` to return to the default.
    ///     max_topic_size: Maximum topic size as `MaxTopicSize | None`,
    ///         unchanged when `None`. `MaxTopicSize.ServerDefault()` changes
    ///         nothing either, reset `OptionKey.MaxTopicSize` to return to the
    ///         default.
    ///     reset: Keys to return to their defaults as `list[OptionKey] | None`:
    ///         `OptionKey.MessageExpiry`, `OptionKey.MaxTopicSize`,
    ///         `OptionKey.LocalRetentionAge` or `OptionKey.LocalRetentionSize`.
    ///     options: Additional option keys as `dict[str, str] | None`, sent
    ///         verbatim so an updatable server key can be set from this build.
    ///         A create-only key is refused by name.
    ///     raw_reset: Additional reset names as `list[str] | None`, sent
    ///         verbatim so a key newer than this build can be reset. The
    ///         server decides them.
    ///     tiered_storage: `True` turns tiered storage on, unchanged when
    ///         `None`. The server refuses `False`, an update never turns it
    ///         off, and refuses `True` with `FeatureUnavailable` until it
    ///         tiers topics.
    ///     local_retention_age: How long a tiered topic keeps an uploaded
    ///         segment on local disk as `IggyExpiry | None`, unchanged when
    ///         `None`. `IggyExpiry.ServerDefault()` changes nothing either,
    ///         reset `OptionKey.LocalRetentionAge` to return to the default.
    ///     local_retention_size: Topic-wide cap on the uploaded segments a
    ///         tiered topic keeps on local disk as `MaxTopicSize | None`,
    ///         unchanged when `None`. `MaxTopicSize.ServerDefault()` changes
    ///         nothing either, reset `OptionKey.LocalRetentionSize` to return
    ///         to the default.
    ///     fresh_upload_interval: A duration of a geo topic as
    ///         `datetime.timedelta | None`, unchanged when `None`. This and
    ///         the five durations below have the meaning and bounds
    ///         `TopicOptions` gives them, zero is a value, and none of them
    ///         can be reset. With `read_cache_size`, `read_ahead`,
    ///         `geo_mode` and the two local retention limits they are the
    ///         only options an update changes on a geo topic, and the server
    ///         refuses them on a normal topic.
    ///     consumer_offset_upload_interval: As `fresh_upload_interval`.
    ///     positions_publish_interval: As `fresh_upload_interval`.
    ///     tombstone_grace: As `fresh_upload_interval`.
    ///     positions_resume_timeout: As `fresh_upload_interval`.
    ///     long_term_rewrite_max_interval: As `fresh_upload_interval`.
    ///     read_cache_size: Read cache bytes of the topic as `int | None`,
    ///         unchanged when `None`. This and `read_ahead` have the meaning
    ///         and bounds `TopicOptions` gives them, zero is a value, and
    ///         neither can be reset. An update can change them on any topic.
    ///     read_ahead: As `read_cache_size`.
    ///     geo_mode: The mode to switch a geo topic to as `GeoMode | None`,
    ///         unchanged when `None`. The server switches only between
    ///         `GeoMode.Geo` and `GeoMode.GeoTiered`, and the topic stays
    ///         `Durability.PERSISTED`. It refuses any other change, and a mode
    ///         on a normal topic, with an `OptionError` of kind
    ///         `invalid_option_value`. A mode cannot be reset.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the topic is updated.
    ///
    /// Raises:
    ///     ValueError: If `message_expiry`, `max_topic_size`,
    ///         `local_retention_age` or `local_retention_size` is out of range,
    ///         or a duration is negative or longer than `2**64 - 1`
    ///         microseconds.
    ///     OptionError: A `RuntimeError` carrying the error `code` and
    ///         `kind` when the client or the server refuses an option.
    ///     RuntimeError: Before anything is sent, if the update changes
    ///         nothing, names a key both set and reset, the name does not fit,
    ///         or a reset key cannot be reset. Otherwise if the request fails.
    #[pyo3(
        signature = (stream_id, topic_id, name = None, message_expiry = None, max_topic_size = None, reset = None, options = None, raw_reset = None, tiered_storage = None, local_retention_age = None, local_retention_size = None, fresh_upload_interval = None, consumer_offset_upload_interval = None, positions_publish_interval = None, tombstone_grace = None, positions_resume_timeout = None, long_term_rewrite_max_interval = None, read_cache_size = None, read_ahead = None, geo_mode = None)
    )]
    #[allow(clippy::too_many_arguments)]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn update_topic<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] name: Option<String>,
        #[gen_stub(override_type(type_repr = "IggyExpiry | None"))] message_expiry: Option<
            &IggyExpiry,
        >,
        #[gen_stub(override_type(type_repr = "MaxTopicSize | None"))] max_topic_size: Option<
            &MaxTopicSize,
        >,
        #[gen_stub(override_type(type_repr = "builtins.list[OptionKey] | None"))] reset: Option<
            Vec<OptionKey>,
        >,
        #[gen_stub(override_type(type_repr = "builtins.dict[builtins.str, builtins.str] | None"))]
        options: Option<BTreeMap<String, String>>,
        #[gen_stub(override_type(type_repr = "builtins.list[builtins.str] | None"))]
        raw_reset: Option<Vec<String>>,
        #[gen_stub(override_type(type_repr = "builtins.bool | None"))] tiered_storage: Option<bool>,
        #[gen_stub(override_type(type_repr = "IggyExpiry | None"))] local_retention_age: Option<
            &IggyExpiry,
        >,
        #[gen_stub(override_type(type_repr = "MaxTopicSize | None"))] local_retention_size: Option<
            &MaxTopicSize,
        >,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        fresh_upload_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        consumer_offset_upload_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        positions_publish_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        tombstone_grace: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        positions_resume_timeout: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        long_term_rewrite_max_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] read_cache_size: Option<u64>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] read_ahead: Option<u64>,
        #[gen_stub(override_type(type_repr = "GeoMode | None"))] geo_mode: Option<GeoMode>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let update_options = TopicUpdateOptions {
            name,
            message_expiry: message_expiry.map(RustIggyExpiry::try_from).transpose()?,
            max_topic_size: max_topic_size.map(RustMaxTopicSize::try_from).transpose()?,
            tiered_storage,
            local_retention_age: local_retention_age
                .map(RustIggyExpiry::try_from)
                .transpose()?,
            local_retention_size: local_retention_size
                .map(RustMaxTopicSize::try_from)
                .transpose()?,
            geo_durations: geo_topic_durations([
                fresh_upload_interval,
                consumer_offset_upload_interval,
                positions_publish_interval,
                tombstone_grace,
                positions_resume_timeout,
                long_term_rewrite_max_interval,
            ])?,
            geo_mode: geo_mode.map(RustGeoMode::from),
            read_cache: topic_read_cache(read_cache_size, read_ahead),
            reset: reset_keys(reset),
            raw_reset: raw_reset.into_iter().flatten().collect(),
            raw: options.unwrap_or_default(),
        };
        update_options.to_patch().map_err(to_runtime_error)?;

        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .update_topic(&stream_id, &topic_id, &update_options)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Delete a topic from a stream.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the topic is deleted.
    ///
    /// Raises:
    ///     RuntimeError: If an identifier is invalid or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_topic<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .delete_topic(&stream_id, &topic_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Create partitions for a topic. New partition IDs continue from one past the
    /// current highest ID; IDs removed by deletion can be reused. Existing consumer
    /// groups are immediately rebalanced across all partitions, advancing their
    /// generation and dropping pending revocations.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     partitions_count: Number of partitions to create as `int`, between 1 and
    ///         1000 inclusive.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the partitions are committed;
    ///     storage materialization completes asynchronously.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     OverflowError: If `partitions_count` is outside the unsigned 32-bit range.
    ///     RuntimeError: If the client is not authenticated, lacks global
    ///         `manage_streams` or `manage_topics`, per-stream `manage_stream` or
    ///         `manage_topics`, or per-topic `manage_topic` permission, or the
    ///         request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn create_partitions<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        partitions_count: u32,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .create_partitions(&stream_id, &topic_id, partitions_count)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Delete the last partitions from a topic, including all messages stored in them.
    /// Existing consumer groups are immediately rebalanced across the remaining
    /// partitions, advancing their generation and dropping pending revocations.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     partitions_count: Number of partitions to delete as `int` from the end of
    ///         the topic; must be between 1 and 1000 inclusive and no greater than
    ///         its current count.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when deletion is accepted; storage
    ///     teardown completes asynchronously.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     OverflowError: If `partitions_count` is outside the unsigned 32-bit range.
    ///     RuntimeError: If the client is not authenticated, lacks global
    ///         `manage_streams` or `manage_topics`, per-stream `manage_stream` or
    ///         `manage_topics`, or per-topic `manage_topic` permission, or the
    ///         request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_partitions<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        partitions_count: u32,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .delete_partitions(&stream_id, &topic_id, partitions_count)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Reads one page of the partitions of a topic.
    ///
    /// Takes the keyword arguments of `get_streams_page` except `name`,
    /// because a partition has no name. The cursor rules are the same.
    /// Partition ids follow creation, so `PageOrder.Created` gives the id
    /// order too.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `PartitionsPage`.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     OverflowError: If `limit` is outside the unsigned 32-bit range.
    ///     IggyError: As for `get_streams_page`. A user without the permission
    ///         to read the topic gets the unauthorized code.
    #[pyo3(signature = (stream_id, topic_id, *, order=None, descending=false, limit=None, cursor=None))]
    #[allow(clippy::too_many_arguments)]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[PartitionsPage]", imports=("collections.abc")))]
    fn get_partitions_page<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
        descending: bool,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let query = validated_page_query(order, descending, limit, cursor)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let page = inner
                .get_partitions_page(&stream_id, &topic_id, &query)
                .await
                .map_err(to_runtime_error)?;
            PartitionsPage::try_from(page)
        })
    }

    /// Delete the oldest sealed segments of a partition, including all messages
    /// stored in them. The active segment is never deleted, and deletion stops at
    /// the lowest offset any consumer or consumer group has committed on the
    /// partition, so fewer than `segments_count` segments may be removed at first.
    /// The server keeps the request and removes the remaining segments later, up
    /// to the requested count, as consumers commit past them.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     partition_id: Partition ID as `int`.
    ///     segments_count: Maximum number of segments to delete as `int`, starting
    ///         from the oldest; `0` deletes nothing.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when deletion is accepted; segment
    ///     files are removed asynchronously.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     TypeError: If an integer identifier is outside the unsigned 32-bit range.
    ///     OverflowError: If `partition_id` or `segments_count` is outside the
    ///         unsigned 32-bit range.
    ///     RuntimeError: If the client is not authenticated, lacks global
    ///         `manage_streams` or `manage_topics`, per-stream `manage_stream` or
    ///         `manage_topics`, or per-topic `manage_topic` permission, the
    ///         stream, topic, or partition does not exist, or the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_segments<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        partition_id: u32,
        segments_count: u32,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .delete_segments(&stream_id, &topic_id, partition_id, segments_count)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Create a consumer group for a stream and topic.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     name: Consumer group name as `str`.
    ///
    /// Returns:
    ///     An awaitable that resolves to the created `ConsumerGroupDetails`.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ConsumerGroupDetails]", imports=("collections.abc")))]
    fn create_consumer_group<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        name: String,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let group = inner
                .create_consumer_group(&stream_id, &topic_id, &name)
                .await
                .map_err(to_runtime_error)?;
            Ok(PyConsumerGroupDetails::from(group))
        })
    }

    /// Retrieve details for a consumer group from the specified stream and topic.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     group_id: Consumer group identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ConsumerGroupDetails` if the consumer group exists,
    ///     or `None` otherwise.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ConsumerGroupDetails | None]", imports=("collections.abc")))]
    fn get_consumer_group<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        group_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let group_id = Identifier::try_from(group_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let group = inner
                .get_consumer_group(&stream_id, &topic_id, &group_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(group.map(PyConsumerGroupDetails::from))
        })
    }

    /// Get all consumer groups for the specified stream and topic, in id order.
    ///
    /// The list is read in pages of 1,000, so it is not one consistent read.
    /// A group that someone creates or deletes during the read can appear or
    /// not appear. `get_consumer_groups_page` reads one page.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `list[ConsumerGroup]`.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[ConsumerGroup]]", imports=("collections.abc")))]
    fn get_consumer_groups<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let groups = inner
                .get_consumer_groups(&stream_id, &topic_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(groups
                .into_iter()
                .map(PyConsumerGroup::from)
                .collect::<Vec<_>>())
        })
    }

    /// Reads one page of the consumer groups of a topic.
    ///
    /// Takes the keyword arguments of `get_streams_page`, with the same
    /// cursor rules. Group ids follow creation, so `PageOrder.Created` gives
    /// the id order too.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `ConsumerGroupsPage`.
    ///
    /// Raises:
    ///     ValueError: If an identifier is invalid.
    ///     OverflowError: If `limit` is outside the unsigned 32-bit range.
    ///     IggyError: As for `get_streams_page`. A user without the permission
    ///         to read the topic gets the unauthorized code.
    #[pyo3(signature = (stream_id, topic_id, *, order=None, descending=false, limit=None, cursor=None, name=None))]
    #[allow(clippy::too_many_arguments)]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ConsumerGroupsPage]", imports=("collections.abc")))]
    fn get_consumer_groups_page<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        #[gen_stub(override_type(type_repr = "PageOrder | None"))] order: Option<PageOrder>,
        descending: bool,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] limit: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] cursor: Option<&str>,
        #[gen_stub(override_type(type_repr = "builtins.str | None"))] name: Option<String>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let query = validated_named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let page = inner
                .get_consumer_groups_page(&stream_id, &topic_id, &query)
                .await
                .map_err(to_runtime_error)?;
            ConsumerGroupsPage::try_from(page)
        })
    }

    /// Delete a consumer group for a stream and topic.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     group_id: Consumer group identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the consumer group is deleted.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_consumer_group<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        group_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let group_id = Identifier::try_from(group_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .delete_consumer_group(&stream_id, &topic_id, &group_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Join a consumer group for a stream and topic.
    ///
    /// This method only registers the current client as a group member. To consume messages
    /// as a group, use `consumer_group()`, which enables auto-join by default.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     group_id: Consumer group identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the client joins the consumer group.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the request fails, including `Feature is unavailable` on HTTP transport.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn join_consumer_group<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        group_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let group_id = Identifier::try_from(group_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .join_consumer_group(&stream_id, &topic_id, &group_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Leave a consumer group for a stream and topic.
    ///
    /// Args:
    ///     stream_id: Stream identifier as `str | int`.
    ///     topic_id: Topic identifier as `str | int`.
    ///     group_id: Consumer group identifier as `str | int`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `None` when the client leaves the consumer group.
    ///
    /// Note:
    ///     Consumers created from this client for the same group share one server-side
    ///     membership. Leaving revokes that membership. Consumers with auto-join enabled
    ///     rejoin on their next poll.
    ///
    /// Raises:
    ///     ValueError: If a string identifier is invalid.
    ///     RuntimeError: If the request fails, including `Feature is unavailable` on HTTP transport.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn leave_consumer_group<'a>(
        &self,
        py: Python<'a>,
        stream_id: PyIdentifier,
        topic_id: PyIdentifier,
        group_id: PyIdentifier,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream_id = Identifier::try_from(stream_id)?;
        let topic_id = Identifier::try_from(topic_id)?;
        let group_id = Identifier::try_from(group_id)?;
        let inner = self.inner.clone();

        future_into_py(py, async move {
            inner
                .leave_consumer_group(&stream_id, &topic_id, &group_id)
                .await
                .map_err(to_runtime_error)?;
            Ok(())
        })
    }

    /// Sends a batch of messages to a topic using the selected partitioning strategy.
    ///
    /// Args:
    ///     stream: Stream identifier as `str | int`.
    ///     topic: Topic identifier as `str | int`.
    ///     partitioning: A `Partitioning` strategy or an integer partition ID.
    ///         Use `Partitioning.balanced()`, `Partitioning.partition_id(id)`, or
    ///         `Partitioning.messages_key(key)`. An integer is shorthand for
    ///         `Partitioning.partition_id(id)`.
    ///     messages: Messages to send as `list[SendMessage]`.
    ///
    /// Returns:
    ///     An awaitable that resolves to `SendMessagesResponse`. Its confirmations
    ///     report the committed partition and batch base offset. The list is empty
    ///     when the server reports no offsets.
    ///
    /// Raises:
    ///     ValueError: If a string stream or topic identifier is invalid.
    ///     TypeError: If `partitioning` or `messages` has an unsupported type.
    ///     OverflowError: If a numeric stream, topic, or partition ID is outside
    ///         the supported unsigned 32-bit range.
    ///     RuntimeError: If the request fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[SendMessagesResponse]", imports=("collections.abc")))]
    fn send_messages<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        #[gen_stub(override_type(type_repr = "Partitioning | builtins.int"))]
        partitioning: PyPartitioning,
        #[gen_stub(override_type(type_repr = "list[SendMessage]"))] messages: &Bound<'_, PyList>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let messages: Vec<SendMessage> = messages
            .iter()
            .map(|item| {
                let msg: PyRef<'_, SendMessage> = item.extract()?;
                Ok::<_, PyErr>(msg.clone())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut messages: Vec<RustMessage> = messages
            .into_iter()
            .map(|message| message.inner)
            .collect::<Vec<_>>();

        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let partitioning = RustPartitioning::from(partitioning);
        let inner = self.inner.clone();

        future_into_py(py, async move {
            let response = inner
                .send_messages(&stream, &topic, &partitioning, messages.as_mut())
                .await
                .map_err(to_runtime_error)?;
            Ok(PySendMessagesResponse::from(response))
        })
    }

    /// Creates and initializes a high-level producer bound to a stream and topic.
    ///
    /// This is a Python port of the Rust high-level producer API. For detailed
    /// producer semantics, see https://iggy.apache.org/docs/sdk/rust/high-level-sdk/.
    /// `None` selects direct mode. `BackgroundProducerConfig` starts background
    /// workers and makes successful sends mean queue acceptance rather than a
    /// server commit. Replicated topics accept producer writes. Set
    /// `topic_durability=Durability.PERSISTED` for an automatically created topic
    /// when sends require crash-safe retry receipts.
    ///
    /// Raises `ValueError` for invalid names or numeric ranges and `RuntimeError`
    /// when stream/topic initialization fails.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        stream,
        topic,
        partitioning=None,
        mode=None,
        create_stream_if_not_exists=true,
        create_topic_if_not_exists=true,
        topic_partitions_count=1,
        topic_message_expiry=None,
        topic_max_size=None,
        topic_durability=None,
    ))]
    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[IggyProducer]", imports=("collections.abc")))]
    fn producer<'a>(
        &self,
        py: Python<'a>,
        stream: &str,
        topic: &str,
        #[gen_stub(override_type(type_repr = "Partitioning | None"))] partitioning: Option<
            &crate::partitioning::Partitioning,
        >,
        #[gen_stub(override_type(
            type_repr = "DirectProducerConfig | BackgroundProducerConfig | None"
        ))]
        mode: Option<ProducerMode>,
        create_stream_if_not_exists: bool,
        create_topic_if_not_exists: bool,
        topic_partitions_count: i64,
        #[gen_stub(override_type(type_repr = "IggyExpiry | None"))] topic_message_expiry: Option<
            &IggyExpiry,
        >,
        #[gen_stub(override_type(type_repr = "MaxTopicSize | None"))] topic_max_size: Option<
            &MaxTopicSize,
        >,
        #[gen_stub(override_type(type_repr = "Durability | None"))] topic_durability: Option<
            &Bound<'_, PyAny>,
        >,
    ) -> PyResult<Bound<'a, PyAny>> {
        let mode = mode.unwrap_or_default();

        let topic_partitions_count =
            producer_u32_param(topic_partitions_count, "topic_partitions_count")?;
        let topic_message_expiry = topic_message_expiry
            .map(RustIggyExpiry::try_from)
            .transpose()?
            .unwrap_or(RustIggyExpiry::ServerDefault);
        let topic_max_size = topic_max_size
            .map(RustMaxTopicSize::try_from)
            .transpose()?
            .unwrap_or(RustMaxTopicSize::ServerDefault);
        let mut builder = self
            .inner
            .producer(stream, topic)
            .map_err(to_value_error)?
            .topic_durability(crate::durability::Durability::try_from(topic_durability)?.0);

        builder = match mode {
            ProducerMode::Direct(config) => builder.direct((&config).into()),
            ProducerMode::Background(config) => builder.background((&config).try_into()?),
        };

        if let Some(partitioning) = partitioning {
            builder = builder.partitioning(partitioning.inner.as_ref().clone());
        }
        if create_stream_if_not_exists {
            builder = builder.create_stream_if_not_exists();
        } else {
            builder = builder.do_not_create_stream_if_not_exists();
        }
        if create_topic_if_not_exists {
            builder = builder.create_topic_if_not_exists(
                topic_partitions_count,
                topic_message_expiry,
                topic_max_size,
            );
        } else {
            builder = builder.do_not_create_topic_if_not_exists();
        }

        future_into_py(py, async move {
            // A background build starts Tokio worker tasks, so it must happen
            // while this future is executing on the Rust runtime.
            let producer = builder.build();
            producer.init().await.map_err(to_runtime_error)?;
            Ok(IggyProducer::new(producer))
        })
    }

    /// Polls one batch of messages of a partition on behalf of the given consumer.
    ///
    /// `options` defaults to `PollOptions()`: at most 1000 messages and 1 MiB, answered at
    /// once, and no offset stored. With `CommitPolicy.OnRead()`, the server stores the
    /// offset of the last message as part of the reply. If that reply is lost, the poll raises
    /// `PendingOperationError` of kind `fetch_progress_uncertain`, and every later poll of the
    /// partition raises it of kind `lane_blocked` until `abandon_operation()` releases it. A
    /// cancelled `OnRead` poll that already sent its request blocks the partition the same way,
    /// so a cancel never loses a batch without a trace. `CommitPolicy.Auto` raises `IggyError`
    /// with `InvalidConfiguration` (2): a one-shot poll has nothing to count.
    ///
    /// To read on, pass `polled.continuation()` as the next `polling_strategy`. The poll is
    /// then refused with `HistoryUnavailable` (87) if the partition was deleted and created
    /// again, or if its consumer group owner changed, instead of reading the new partition at
    /// that offset. A continuation of another partition is refused with `InvalidCommand` (3).
    ///
    /// A consumer group member reads only the partitions assigned to it: another partition
    /// raises `ConsumerGroupPartitionNotOwned` (5009).
    /// Returns the batch, or raises `IggyError` on failure.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (stream, topic, *, partition_id, consumer, polling_strategy, options=None))]
    #[gen_stub(override_return_type(type_repr = "PolledMessages"))]
    async fn poll_messages(
        &self,
        stream: PyIdentifier,
        topic: PyIdentifier,
        partition_id: u32,
        consumer: PyConsumer,
        polling_strategy: PollingStrategy,
        #[gen_stub(override_type(type_repr = "PollOptions | None"))] options: Option<PollOptions>,
    ) -> PyResult<PolledBatch> {
        let consumer = RustConsumer::try_from(&consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let strategy = polling_strategy.inner;
        let options = options.map_or_else(RustPollOptions::default, |options| options.inner);
        // On the event loop a finished poll hands its batch to Python in the same step, so a
        // cancel never drops a batch whose offset the server stored.
        on_event_loop(async {
            let polled = self
                .inner
                .poll_messages(&stream, &topic, partition_id, &consumer, &strategy, options)
                .await
                .map_err(to_runtime_error)?;
            Ok(PolledBatch(polled))
        })
        .await
    }

    /// Stores the offset of `checkpoint` for `consumer`, under the partition history that
    /// delivered the checkpoint, which covers every earlier message of its partition.
    ///
    /// Raises `IggyError` with `HistoryUnavailable` (87) after the partition was deleted and
    /// created again, and `ConsumerGroupPartitionNotOwned` (5009) after its consumer group owner
    /// changed, instead of storing the offset on the new partition.
    #[pyo3(signature = (stream, topic, *, consumer, checkpoint))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn store_consumer_position<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        consumer: &PyConsumer,
        checkpoint: &Checkpoint,
    ) -> PyResult<Bound<'a, PyAny>> {
        let consumer = RustConsumer::try_from(consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let checkpoint = checkpoint.inner;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .store_consumer_position(&consumer, &stream, &topic, &checkpoint)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Stores `offset` for `consumer` on `partition_id`, under the partition history of its
    /// route. After another client deleted and created the partition again, it can fail once
    /// with `HistoryUnavailable` (87), and the next call routes again. Prefer
    /// `store_consumer_position()` with a checkpoint.
    #[pyo3(signature = (stream, topic, *, consumer, partition_id, offset))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn store_consumer_offset<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        consumer: &PyConsumer,
        partition_id: u32,
        offset: u64,
    ) -> PyResult<Bound<'a, PyAny>> {
        let consumer = RustConsumer::try_from(consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .store_consumer_offset(&consumer, &stream, &topic, Some(partition_id), offset)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Returns the offset stored for `consumer` on `partition_id`, or `None` when nothing is
    /// stored. In a cluster, the node of the connection answers from its own replica, which can
    /// lag a store that just returned.
    #[pyo3(signature = (stream, topic, *, consumer, partition_id))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[ConsumerOffsetInfo | None]", imports=("collections.abc")))]
    fn get_consumer_offset<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        consumer: &PyConsumer,
        partition_id: u32,
    ) -> PyResult<Bound<'a, PyAny>> {
        let consumer = RustConsumer::try_from(consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let offset = inner
                .get_consumer_offset(&consumer, &stream, &topic, Some(partition_id))
                .await
                .map_err(to_runtime_error)?;
            Ok(offset.map(|offset| ConsumerOffsetInfo {
                partition_id: offset.partition_id,
                current_offset: offset.current_offset,
                stored_offset: offset.stored_offset,
            }))
        })
    }

    /// Deletes the offset stored for `consumer` on `partition_id`, under the partition history
    /// of its route. Raises `IggyError` with `ConsumerOffsetNotFound` (3021) when nothing is
    /// stored. Prefer `delete_consumer_position()` with a checkpoint.
    #[pyo3(signature = (stream, topic, *, consumer, partition_id))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_consumer_offset<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        consumer: &PyConsumer,
        partition_id: u32,
    ) -> PyResult<Bound<'a, PyAny>> {
        let consumer = RustConsumer::try_from(consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .delete_consumer_offset(&consumer, &stream, &topic, Some(partition_id))
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Deletes the stored offset of the partition of `checkpoint` for `consumer`, under the
    /// partition history that delivered the checkpoint. The offset of the checkpoint is not
    /// used.
    ///
    /// Raises `IggyError` with `HistoryUnavailable` (87) after the partition was deleted and
    /// created again, `ConsumerGroupPartitionNotOwned` (5009) after its consumer group owner
    /// changed, and `ConsumerOffsetNotFound` (3021) when nothing is stored. HTTP sends no
    /// partition history, so there the server deletes the offset of the history it holds.
    #[pyo3(signature = (stream, topic, *, consumer, checkpoint))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_consumer_position<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        consumer: &PyConsumer,
        checkpoint: &Checkpoint,
    ) -> PyResult<Bound<'a, PyAny>> {
        let consumer = RustConsumer::try_from(consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let checkpoint = checkpoint.inner;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .delete_consumer_position(&consumer, &stream, &topic, &checkpoint)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Builds a `PartitionReader` of `topic` in `stream` that reads as `consumer`.
    ///
    /// A `Consumer.Single` reads `partitions`, which it requires. A `Consumer.Group` reads the
    /// assignment of its member, so `partitions` must be `None`: the reader joins the group
    /// here. Consumer groups are not available over HTTP.
    ///
    /// `start` is where a partition without a stored position starts, `PollingStrategy.Next()`
    /// by default. A continuation is refused, because it belongs to one partition. `options`
    /// sets each request, and defaults to `PollOptions(max_wait=timedelta(seconds=5))`: a
    /// reader without a wait polls an idle topic in a busy loop. `prefetch_bytes` (16 MiB by
    /// default) and `prefetch_messages` (16,000 by default) request budgets for reads in flight
    /// and queued batches. Each effective budget holds at least 32 reads at the configured
    /// count and byte limit, even if a smaller budget is requested. Larger budgets allow more
    /// queued batches; network requests have a separate per-consumer limit of 32.
    ///
    /// Raises `IggyError` with `InvalidCommand` (3) for partitions of a group, a
    /// `Consumer.Single` without partitions or a continuation as `start`,
    /// `FeatureUnavailable` for a consumer group over HTTP, the errors of `options`, and the
    /// error of the group join. A join with an unknown outcome raises `PendingOperationError`
    /// after `reader()` abandoned it on the client, so the next `reader()` joins again. A join
    /// that landed keeps its member in the group until the session ends.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        stream,
        topic,
        *,
        consumer,
        partitions=None,
        start=None,
        options=None,
        prefetch_bytes=None,
        prefetch_messages=None,
    ))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[PartitionReader]", imports=("collections.abc")))]
    fn reader<'a>(
        &self,
        py: Python<'a>,
        stream: PyIdentifier,
        topic: PyIdentifier,
        consumer: &PyConsumer,
        #[gen_stub(override_type(type_repr = "list[builtins.int] | None"))] partitions: Option<
            Vec<u32>,
        >,
        #[gen_stub(override_type(type_repr = "PollingStrategy | None"))] start: Option<
            PollingStrategy,
        >,
        #[gen_stub(override_type(type_repr = "PollOptions | None"))] options: Option<PollOptions>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] prefetch_bytes: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] prefetch_messages: Option<
            u32,
        >,
    ) -> PyResult<Bound<'a, PyAny>> {
        let consumer = RustConsumer::try_from(consumer)?;
        let stream = Identifier::try_from(stream)?;
        let topic = Identifier::try_from(topic)?;
        let mut builder = self.inner.reader(&stream, &topic, &consumer);
        if let Some(partitions) = partitions {
            builder = builder.partitions(partitions);
        }
        if let Some(start) = start {
            builder = builder.start(start.inner);
        }
        if let Some(options) = options {
            builder = builder.options(options.inner);
        }
        if let Some(prefetch_bytes) = prefetch_bytes {
            builder = builder.prefetch_bytes(prefetch_bytes);
        }
        if let Some(prefetch_messages) = prefetch_messages {
            builder = builder.prefetch_messages(prefetch_messages);
        }

        future_into_py(py, async move {
            // The reader starts Tokio tasks, so it must be built on the Rust runtime.
            let reader = builder.build().await.map_err(to_runtime_error)?;
            Ok(PartitionReader::new(reader))
        })
    }

    /// Creates a new consumer group consumer, which joins the group before it returns.
    /// The member reads the partitions the server assigns to it. `stream` and `topic` are an
    /// `int` id or a `str` name. A `str` of digits only is a name too, unlike in `reader()`.
    ///
    /// `polling_strategy` is where a partition without a stored offset starts,
    /// `PollingStrategy.Next()` by default. `poll_options` sets each request, and defaults to
    /// `PollOptions(max_wait=timedelta(seconds=5))`: a consumer without a wait polls an idle
    /// topic in a busy loop. Its `commit` says when offsets are stored: `CommitPolicy.Manual()`,
    /// the default, stores none, so commit checkpoints after processing, or each restart reads
    /// the same messages again. `CommitPolicy.OnRead()` makes the server store the offset of
    /// each reply, and `CommitPolicy.Auto(...)` makes the consumer store counted positions.
    /// `prefetch_bytes` (16 MiB by default) and `prefetch_messages` (16,000 by default) request
    /// budgets for reads in flight and queued batches. Each effective budget holds at least
    /// 32 reads at the configured poll count and byte limit, even if a smaller budget is
    /// requested. Larger budgets allow more queued batches; network requests have a separate
    /// per-consumer limit of 32.
    /// `offset_drain_timeout` controls how long shutdown waits for pending automatic offset
    /// stores before closing the reader. It defaults to five seconds; zero skips that wait.
    /// Call `shutdown()` before dropping the consumer.
    /// Returns the consumer or raises `IggyError` on failure, with `InvalidIdentifier` (6) for a
    /// name that is empty or longer than 255 bytes. Raises `ValueError` if
    /// `polling_retry_interval` or `init_retry_interval` is negative or zero, or if
    /// `offset_drain_timeout` is negative.
    ///
    /// Consumer groups are not available over HTTP: this call raises `FeatureUnavailable`.
    /// Use `Consumer.Single(...)` with `poll_messages(...)` or `reader(...)` there.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        name,
        stream,
        topic,
        *,
        polling_strategy=None,
        poll_options=None,
        prefetch_bytes=None,
        prefetch_messages=None,
        create_consumer_group_if_not_exists=true,
        polling_retry_interval=None,
        init_retries=None,
        init_retry_interval=None,
        offset_drain_timeout=None,
        allow_replay=false,
    ))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[IggyConsumer]", imports=("collections.abc")))]
    fn consumer_group<'a>(
        &self,
        py: Python<'a>,
        name: &str,
        stream: PyIdentifier,
        topic: PyIdentifier,
        #[gen_stub(override_type(type_repr = "PollingStrategy | None"))] polling_strategy: Option<
            &PollingStrategy,
        >,
        #[gen_stub(override_type(type_repr = "PollOptions | None"))] poll_options: Option<
            PollOptions,
        >,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] prefetch_bytes: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] prefetch_messages: Option<
            u32,
        >,
        create_consumer_group_if_not_exists: bool,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        polling_retry_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] init_retries: Option<u32>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        init_retry_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        offset_drain_timeout: Option<Py<PyDelta>>,
        allow_replay: bool,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream = stream.to_name_or_id().map_err(to_runtime_error)?;
        let topic = topic.to_name_or_id().map_err(to_runtime_error)?;
        // The Rust SDK takes the stream and the topic as names, so `stream()` and `topic()`
        // then set them as the caller gives them: an id stays an id.
        let mut builder = self
            .inner
            .consumer_group(name, &stream.to_string(), &topic.to_string())
            .map_err(to_runtime_error)?
            .stream(stream)
            .topic(topic)
            .without_encryptor();
        builder = if create_consumer_group_if_not_exists {
            builder.create_consumer_group_if_not_exists()
        } else {
            builder.do_not_create_consumer_group_if_not_exists()
        };
        if let Some(offset_drain_timeout) = offset_drain_timeout {
            builder =
                builder.offset_drain_timeout(py_delta_to_iggy_duration(&offset_drain_timeout)?);
        }
        let settings = ConsumerSettings {
            polling_strategy: polling_strategy.map(|strategy| strategy.inner),
            poll_options,
            prefetch_bytes,
            prefetch_messages,
            polling_retry_interval,
            init_retries,
            init_retry_interval,
            allow_replay,
        };
        initialized_consumer(py, settings.apply(builder)?)
    }

    /// Creates a standalone consumer of `partitions` of `topic`, identified by `name`: it
    /// stores its offsets as `Consumer.Single(name)` and joins no group. A partition without a
    /// stored offset starts at `polling_strategy`, `PollingStrategy.Next()` by default.
    ///
    /// The other arguments, `stream` and `topic` among them, are those of `consumer_group()`.
    /// Call `shutdown()` before dropping the consumer. Raises `IggyError` with
    /// `InvalidCommand` (3) without partitions, and the errors of `poll_options`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        name,
        stream,
        topic,
        *,
        partitions,
        polling_strategy=None,
        poll_options=None,
        prefetch_bytes=None,
        prefetch_messages=None,
        polling_retry_interval=None,
        init_retries=None,
        init_retry_interval=None,
        allow_replay=false,
    ))]
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[IggyConsumer]", imports=("collections.abc")))]
    fn consumer<'a>(
        &self,
        py: Python<'a>,
        name: &str,
        stream: PyIdentifier,
        topic: PyIdentifier,
        partitions: Vec<u32>,
        #[gen_stub(override_type(type_repr = "PollingStrategy | None"))] polling_strategy: Option<
            &PollingStrategy,
        >,
        #[gen_stub(override_type(type_repr = "PollOptions | None"))] poll_options: Option<
            PollOptions,
        >,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] prefetch_bytes: Option<u32>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] prefetch_messages: Option<
            u32,
        >,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        polling_retry_interval: Option<Py<PyDelta>>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] init_retries: Option<u32>,
        #[gen_stub(override_type(type_repr = "datetime.timedelta | None", imports=("datetime")))]
        init_retry_interval: Option<Py<PyDelta>>,
        allow_replay: bool,
    ) -> PyResult<Bound<'a, PyAny>> {
        let stream = stream.to_name_or_id().map_err(to_runtime_error)?;
        let topic = topic.to_name_or_id().map_err(to_runtime_error)?;
        let builder = self
            .inner
            .consumer(name, &stream.to_string(), &topic.to_string())
            .map_err(to_runtime_error)?
            .stream(stream)
            .topic(topic)
            .without_encryptor()
            .partitions(partitions);
        let settings = ConsumerSettings {
            polling_strategy: polling_strategy.map(|strategy| strategy.inner),
            poll_options,
            prefetch_bytes,
            prefetch_messages,
            polling_retry_interval,
            init_retries,
            init_retry_interval,
            allow_replay,
        };
        initialized_consumer(py, settings.apply(builder)?)
    }

    /// Send a command code with a payload and return the raw response bytes.
    ///
    /// Session-control codes are rejected client-side. HTTP transport does not
    /// support raw binary commands.
    ///
    /// Args:
    ///     code: Command code as `int`.
    ///     payload: Request payload as `bytes`.
    ///
    /// Returns:
    ///     An awaitable that resolves to the raw response `bytes`.
    ///
    /// Raises:
    ///     RuntimeError: If the command cannot be sent or the server returns an error.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[bytes]", imports=("collections.abc")))]
    fn send_binary_request<'a>(
        &self,
        py: Python<'a>,
        code: u32,
        #[gen_stub(override_type(type_repr = "builtins.bytes"))] payload: Vec<u8>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let response = inner
                .send_binary_request(code, Bytes::from(payload))
                .await
                .map_err(to_runtime_error)?;
            attach_unless_exiting(|py| Ok(PyBytes::new(py, &response).unbind()))
        })
    }

    /// Send a command code with a payload to the replica with the given id and
    /// return the raw response bytes.
    ///
    /// The replica id is the one cluster metadata names for the node. Every
    /// node answers non-replicated commands such as GetStats from its own
    /// state. Replicated commands, polls, consumer-offset reads and
    /// session-control codes are rejected client-side, and a replica id that
    /// cluster metadata does not name fails. HTTP transport does not support
    /// raw binary commands.
    ///
    /// Args:
    ///     code: Command code as `int`.
    ///     payload: Request payload as `bytes`.
    ///     replica_id: Replica id as `int`, as cluster metadata names it.
    ///
    /// Returns:
    ///     An awaitable that resolves to the raw response `bytes`.
    ///
    /// Raises:
    ///     RuntimeError: If the command cannot be sent or the replica returns an error.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[bytes]", imports=("collections.abc")))]
    fn send_binary_request_to_replica<'a>(
        &self,
        py: Python<'a>,
        code: u32,
        #[gen_stub(override_type(type_repr = "builtins.bytes"))] payload: Vec<u8>,
        replica_id: u8,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let response = inner
                .send_binary_request_to_replica(code, Bytes::from(payload), replica_id)
                .await
                .map_err(to_runtime_error)?;
            attach_unless_exiting(|py| Ok(PyBytes::new(py, &response).unbind()))
        })
    }
}

define_stub_info_gatherer!(stub_info);

/// The settings that a standalone consumer and a consumer group member share.
struct ConsumerSettings {
    polling_strategy: Option<RustPollingStrategy>,
    poll_options: Option<PollOptions>,
    prefetch_bytes: Option<u32>,
    prefetch_messages: Option<u32>,
    polling_retry_interval: Option<Py<PyDelta>>,
    init_retries: Option<u32>,
    init_retry_interval: Option<Py<PyDelta>>,
    allow_replay: bool,
}

impl ConsumerSettings {
    fn apply(self, mut builder: IggyConsumerBuilder) -> PyResult<IggyConsumerBuilder> {
        if let Some(polling_strategy) = self.polling_strategy {
            builder = builder.polling_strategy(polling_strategy);
        }
        if let Some(poll_options) = self.poll_options {
            builder = builder.poll_options(poll_options.inner);
        }
        if let Some(prefetch_bytes) = self.prefetch_bytes {
            builder = builder.prefetch_bytes(prefetch_bytes);
        }
        if let Some(prefetch_messages) = self.prefetch_messages {
            builder = builder.prefetch_messages(prefetch_messages);
        }
        if let Some(polling_retry_interval) = self.polling_retry_interval {
            builder = builder.polling_retry_interval(reject_zero(
                py_delta_to_iggy_duration(&polling_retry_interval)?,
                "polling_retry_interval",
            )?);
        }
        match (self.init_retries, self.init_retry_interval) {
            (Some(init_retries), Some(init_retry_interval)) => {
                builder = builder.init_retries(
                    init_retries,
                    reject_zero(
                        py_delta_to_iggy_duration(&init_retry_interval)?,
                        "init_retry_interval",
                    )?,
                );
            }
            (Some(_), None) => {
                return Err(PyRuntimeError::new_err(
                    "'init_retry_interval' is required if 'init_retries' is set",
                ));
            }
            (None, Some(_)) => {
                return Err(PyRuntimeError::new_err(
                    "'init_retries' is required if 'init_retry_interval' is set",
                ));
            }
            (None, None) => {}
        }
        if self.allow_replay {
            builder = builder.allow_replay();
        }
        Ok(builder)
    }
}

/// Builds the consumer and initializes it on the Rust runtime, which joins a group member.
fn initialized_consumer(
    py: Python<'_>,
    builder: IggyConsumerBuilder,
) -> PyResult<Bound<'_, PyAny>> {
    let mut consumer = builder.build();
    future_into_py(py, async move {
        consumer.init().await.map_err(to_runtime_error)?;
        let state = consumer.state();
        let name = consumer.name().to_string();
        let stream = PyIdentifier::try_from(consumer.stream())?;
        let topic = PyIdentifier::try_from(consumer.topic())?;
        Ok(IggyConsumer {
            inner: Arc::new(Mutex::new(consumer)),
            state,
            name,
            stream,
            topic,
            consuming: Arc::default(),
            stopping: Arc::new(watch::Sender::new(false)),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn given_root_policy_refusal_when_mapping_should_preserve_code_and_kind() {
        Python::initialize();
        Python::attach(|py| {
            let error = to_runtime_error(IggyError::CannotModifyRootUser);
            assert!(error.is_instance_of::<OptionError>(py));
            let value = error.value(py);
            assert_eq!(
                value.getattr("code").unwrap().extract::<u32>().unwrap(),
                4108
            );
            assert_eq!(
                value.getattr("kind").unwrap().extract::<String>().unwrap(),
                "cannot_modify_root_user"
            );
        });
    }

    #[test]
    fn given_replication_factor_refusal_when_mapping_should_raise_option_error_on_every_transport()
    {
        Python::initialize();
        Python::attach(|py| {
            let binary = to_runtime_error(IggyError::InvalidReplicationFactor);
            let http = to_runtime_error(IggyError::HttpResponseError(
                400,
                r#"{"id":2018,"code":"invalid_replication_factor","reason":"Invalid replication factor","field":null}"#
                    .to_owned(),
            ));
            for error in [binary, http] {
                assert!(error.is_instance_of::<OptionError>(py));
                let value = error.value(py);
                assert_eq!(
                    value.getattr("code").unwrap().extract::<u32>().unwrap(),
                    2018
                );
                assert_eq!(
                    value.getattr("kind").unwrap().extract::<String>().unwrap(),
                    "invalid_replication_factor"
                );
            }
        });
    }

    #[test]
    fn pending_operation_errors_preserve_exact_identity_and_kind() {
        Python::initialize();
        Python::attach(|py| {
            for operation_id in [(1u64 << 53) + 17, u64::MAX] {
                for (error, kind, partition_id) in [
                    (
                        IggyError::OperationUncertain(operation_id),
                        "uncertain",
                        None,
                    ),
                    (IggyError::LaneBlocked(operation_id), "lane_blocked", None),
                    (
                        IggyError::FetchProgressUncertain(operation_id),
                        "fetch_progress_uncertain",
                        None,
                    ),
                    (
                        IggyError::PartitionLaneBlocked(u32::MAX, operation_id),
                        "lane_blocked",
                        Some(u32::MAX),
                    ),
                    (
                        IggyError::OperationNotRetained(operation_id),
                        "not_retained",
                        None,
                    ),
                ] {
                    let code = error.as_code();
                    let error = to_runtime_error(error);
                    assert!(error.is_instance_of::<PendingOperationError>(py));
                    assert!(error.is_instance_of::<PyIggyError>(py));
                    assert!(error.is_instance_of::<PyRuntimeError>(py));
                    let value = error.value(py);
                    assert_eq!(
                        value
                            .getattr("operation_id")
                            .unwrap()
                            .extract::<u64>()
                            .unwrap(),
                        operation_id
                    );
                    assert_eq!(
                        value.getattr("code").unwrap().extract::<u32>().unwrap(),
                        code
                    );
                    assert_eq!(
                        value.getattr("kind").unwrap().extract::<String>().unwrap(),
                        kind
                    );
                    assert_eq!(
                        value
                            .getattr("partition_id")
                            .unwrap()
                            .extract::<Option<u32>>()
                            .unwrap(),
                        partition_id
                    );
                    assert!(value.setattr("operation_id", 0).is_err());
                    assert!(value.setattr("partition_id", 0).is_err());
                }
            }
        });
    }

    #[test]
    fn given_decode_diagnostics_when_mapping_read_error_should_preserve_original_bytes_and_offset()
    {
        Python::initialize();
        Python::attach(|py| {
            for offset in [None, Some(10)] {
                for record in [None, Some(Bytes::from_static(&[0, 255, 17, 128]))] {
                    let mut read_error = RustReadError::new(Some(7), IggyError::CannotReadMessage);
                    read_error.skip = Some(RustPollingStrategy::offset(11));
                    read_error.offset = offset;
                    read_error.record = record.clone();
                    let error = to_read_error(read_error);
                    let value = error.value(py);
                    assert_eq!(
                        value
                            .getattr("offset")
                            .unwrap()
                            .extract::<Option<u64>>()
                            .unwrap(),
                        offset
                    );
                    let bytes = value.getattr("record").unwrap();
                    match &record {
                        Some(record) => {
                            assert!(bytes.is_instance_of::<PyBytes>());
                            assert_eq!(bytes.extract::<Vec<u8>>().unwrap(), record.to_vec());
                        }
                        None => assert!(bytes.is_none()),
                    }
                    assert!(value.setattr("offset", 0).is_err());
                    assert!(value.setattr("record", py.None()).is_err());
                }
            }
        });
    }

    #[test]
    fn given_read_error_when_mapping_should_keep_partition_skip_and_cause() {
        const PARTITION_ID: u32 = 7;
        const OPERATION_ID: u64 = 42;
        const SKIP_OFFSET: u64 = 11;
        Python::initialize();
        Python::attach(|py| {
            let cause = IggyError::FetchProgressUncertain(OPERATION_ID);
            let code = cause.as_code();
            let mut read_error = RustReadError::new(Some(PARTITION_ID), cause);
            read_error.skip = Some(RustPollingStrategy::offset(SKIP_OFFSET));
            let message = read_error.to_string();

            let error = to_read_error(read_error);

            assert!(error.is_instance_of::<ReadError>(py));
            assert!(error.is_instance_of::<PyIggyError>(py));
            assert!(error.is_instance_of::<PyRuntimeError>(py));
            let value = error.value(py);
            assert_eq!(
                value.getattr("code").unwrap().extract::<u32>().unwrap(),
                code
            );
            assert_eq!(
                value
                    .getattr("partition_id")
                    .unwrap()
                    .extract::<Option<u32>>()
                    .unwrap(),
                Some(PARTITION_ID)
            );
            assert_eq!(value.str().unwrap().to_str().unwrap(), message);
            let skip = value.getattr("skip").unwrap();
            assert_eq!(
                skip.extract::<PollingStrategy>().unwrap().inner,
                RustPollingStrategy::offset(SKIP_OFFSET)
            );
            let cause = value.getattr("error").unwrap();
            assert!(cause.is_instance_of::<PendingOperationError>());
            assert_eq!(
                cause
                    .getattr("operation_id")
                    .unwrap()
                    .extract::<u64>()
                    .unwrap(),
                OPERATION_ID
            );
            assert_eq!(
                cause.getattr("code").unwrap().extract::<u32>().unwrap(),
                code
            );
        });
    }

    #[test]
    fn given_read_error_of_a_lasting_refusal_when_mapping_should_flag_only_the_stop() {
        Python::initialize();
        Python::attach(|py| {
            for (partition_id, error, flagged) in [
                (Some(1), IggyError::Unauthorized, true),
                (None, IggyError::Unauthorized, false),
                (Some(1), IggyError::HistoryUnavailable, false),
            ] {
                let error = to_read_error(RustReadError::new(partition_id, error));

                let value = error.value(py);
                assert_eq!(
                    value
                        .getattr("is_lasting_refusal")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap(),
                    flagged
                );
                assert!(value.setattr("is_lasting_refusal", false).is_err());
            }
        });
    }

    #[test]
    fn given_tiered_read_failure_when_mapping_should_keep_its_code_and_flag_the_stop() {
        const TIERED_READ_FAILED_CODE: u32 = 96;
        const PARTITION_ID: u32 = 1;
        Python::initialize();
        Python::attach(|py| {
            let raised = to_runtime_error(IggyError::TieredReadFailed);
            assert!(raised.is_instance_of::<PyIggyError>(py));
            assert!(!raised.is_instance_of::<OptionError>(py));
            assert!(!raised.is_instance_of::<PendingOperationError>(py));
            assert_eq!(
                raised
                    .value(py)
                    .getattr("code")
                    .unwrap()
                    .extract::<u32>()
                    .unwrap(),
                TIERED_READ_FAILED_CODE
            );

            let read = to_read_error(RustReadError::new(
                Some(PARTITION_ID),
                IggyError::TieredReadFailed,
            ));

            assert!(read.is_instance_of::<ReadError>(py));
            let value = read.value(py);
            assert_eq!(
                value.getattr("code").unwrap().extract::<u32>().unwrap(),
                TIERED_READ_FAILED_CODE
            );
            assert!(
                value
                    .getattr("is_lasting_refusal")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap(),
                "the first tiered read failure stops its partition"
            );
            let cause = value.getattr("error").unwrap();
            assert_eq!(
                cause.getattr("code").unwrap().extract::<u32>().unwrap(),
                TIERED_READ_FAILED_CODE
            );
        });
    }

    #[test]
    fn given_reply_too_large_when_mapping_should_keep_its_code() {
        const REPLY_TOO_LARGE_CODE: u32 = 97;
        Python::initialize();
        Python::attach(|py| {
            let raised = to_runtime_error(IggyError::ReplyTooLarge);
            assert!(raised.is_instance_of::<PyIggyError>(py));
            assert!(!raised.is_instance_of::<OptionError>(py));
            assert!(!raised.is_instance_of::<PendingOperationError>(py));
            assert_eq!(
                raised
                    .value(py)
                    .getattr("code")
                    .unwrap()
                    .extract::<u32>()
                    .unwrap(),
                REPLY_TOO_LARGE_CODE
            );
        });
    }

    // The Rust SDK returns 1021 without a retry, so the binding only has to keep its code.
    #[test]
    fn given_shadow_stream_refusal_when_mapping_should_keep_its_code_and_message() {
        const SHADOW_STREAM_READ_ONLY_CODE: u32 = 1021;
        Python::initialize();
        Python::attach(|py| {
            let raised = to_runtime_error(IggyError::ShadowStreamReadOnly);
            assert!(raised.is_instance_of::<PyIggyError>(py));
            assert!(!raised.is_instance_of::<OptionError>(py));
            assert!(!raised.is_instance_of::<PendingOperationError>(py));
            let value = raised.value(py);
            assert_eq!(
                value.getattr("code").unwrap().extract::<u32>().unwrap(),
                SHADOW_STREAM_READ_ONLY_CODE
            );
            assert_eq!(
                value.str().unwrap().to_str().unwrap(),
                IggyError::ShadowStreamReadOnly.to_string()
            );
        });
    }

    #[test]
    fn given_read_error_of_the_whole_reader_when_mapping_should_have_no_partition_or_skip() {
        Python::initialize();
        Python::attach(|py| {
            let error = to_read_error(RustReadError::new(None, IggyError::Disconnected));

            let value = error.value(py);
            assert!(value.getattr("partition_id").unwrap().is_none());
            assert!(value.getattr("skip").unwrap().is_none());
            assert!(value.getattr("lost").unwrap().is_none());
            let cause = value.getattr("error").unwrap();
            assert!(cause.is_instance_of::<PyIggyError>());
            assert!(!cause.is_instance_of::<PendingOperationError>());
        });
    }

    #[test]
    fn given_a_lost_range_when_mapping_read_error_should_expose_its_first_and_last_offset() {
        const PARTITION_ID: u32 = 7;
        const OPERATION_ID: u64 = 42;
        const FIRST: u64 = 4;
        const LAST: u64 = 9;
        Python::initialize();
        Python::attach(|py| {
            let mut read_error = RustReadError::new(
                Some(PARTITION_ID),
                IggyError::FetchProgressUncertain(OPERATION_ID),
            );
            read_error.lost = Some(FIRST..=LAST);

            let error = to_read_error(read_error);

            let value = error.value(py);
            assert!(value.getattr("skip").unwrap().is_none());
            assert_eq!(
                value
                    .getattr("lost")
                    .unwrap()
                    .extract::<Option<(u64, u64)>>()
                    .unwrap(),
                Some((FIRST, LAST))
            );
            assert!(value.setattr("lost", py.None()).is_err());
        });
    }

    #[test]
    fn given_the_gil_held_by_another_thread_when_mapping_errors_should_not_wait_for_it() {
        const BUILD_TIME_LIMIT: Duration = Duration::from_secs(5);
        const OPERATION_ID: u64 = 42;
        Python::initialize();
        Python::attach(|py| {
            let (built, received) = mpsc::channel();
            // The GIL stays with this thread until the errors arrive, as on a busy event loop.
            thread::spawn(move || {
                let errors = (
                    to_runtime_error(IggyError::FetchProgressUncertain(OPERATION_ID)),
                    to_runtime_error(IggyError::InvalidOptionValue("count".to_owned())),
                    to_read_error(RustReadError::new(None, IggyError::Disconnected)),
                );
                let _ = built.send(errors);
            });

            let (pending, option, read) = received
                .recv_timeout(BUILD_TIME_LIMIT)
                .expect("errors are built without the GIL");

            assert!(pending.is_instance_of::<PendingOperationError>(py));
            assert_eq!(
                pending
                    .value(py)
                    .getattr("operation_id")
                    .unwrap()
                    .extract::<u64>()
                    .unwrap(),
                OPERATION_ID
            );
            assert!(option.is_instance_of::<OptionError>(py));
            assert!(read.is_instance_of::<ReadError>(py));
        });
    }

    #[test]
    fn business_rejection_keeps_original_error_without_retained_identity() {
        Python::initialize();
        Python::attach(|py| {
            let rejection = IggyError::UserAlreadyExists;
            let code = rejection.as_code();
            let message = rejection.to_string();
            let error = to_runtime_error(rejection);
            assert!(error.is_instance_of::<PyIggyError>(py));
            assert!(error.is_instance_of::<PyRuntimeError>(py));
            assert!(!error.is_instance_of::<PendingOperationError>(py));
            let value = error.value(py);
            assert_eq!(
                value.getattr("code").unwrap().extract::<u32>().unwrap(),
                code
            );
            assert_eq!(value.str().unwrap().to_str().unwrap(), message);
        });
    }
}
