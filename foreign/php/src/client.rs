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

use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use ext_php_rs::{
    binary::Binary,
    exception::PhpResult,
    php_class, php_impl,
    types::{ZendHashTable, Zval},
};
use iggy::prelude::{
    ActivateRelease, AdmitClusterNode, CancelClusterOperation, Client, ClusterClient,
    ClusterRequestId, CompressionAlgorithm, Consumer as RustConsumer, ConsumerGroupClient,
    ConsumerOffsetClient, EvacuateClusterNode, GeoMode, GeoTopicDurations, Identifier,
    IggyByteSize, IggyClient as RustIggyClient, IggyClientBuilder, IggyConsumerBuilder,
    IggyDuration, IggyError, IggyExpiry, IggyMessage as RustMessage, IggyTimestamp,
    JoinGrantSecret, MaintainClusterNode, MaxTopicSize, MessageClient, MetadataChangesQuery,
    MoveClusterPartition, NonZeroIggyDuration, OptionKey, PartitionClient, PartitionResizePolicy,
    Partitioning, PollOptions as RustPollOptions, PollingStrategy as RustPollingStrategy,
    PromoteMetadataVoters, ReaderBuilder, RedistributeClusterNodes, RemoveMetadataVoter,
    ReplaceClusterNode, StreamClient, StreamCreateOptions, StreamEncryptionKey,
    StreamUpdateOptions, SystemClient, TopicClient, TopicCreateOptions, TopicReadCache, TopicType,
    TopicUpdateOptions, TransportProtocol, UserClient, UserCreateOptions, UserStatus,
    UserUpdateOptions,
};
use iggy_common::ConnectionStringUtils;
use tokio::sync::Mutex;

use crate::cluster::{self, ClusterIdentity, ClusterMetadata, ConnectionInfo};
use crate::consumer::{ConsumerOffsetInfo, IggyConsumer};
use crate::consumer_group::ConsumerGroupDetails;
use crate::durability::Durability as PhpDurability;
use crate::error::to_php_exception;
use crate::geo_consumer::{GeoSources, IggyGeoConsumer};
use crate::identifier::PhpIdentifier;
use crate::metadata_changes::{MetadataChangeGroup, MetadataChangeStart, MetadataChanges};
use crate::options::{OptionSpec, OptionsScope, StreamOptionKey, TopicOptionKey, reset_names};
use crate::page::{
    ConsumerGroupsPage, PageOrder, PartitionsPage, StreamsPage, TopicsPage, UsersPage,
    named_page_query, page_query,
};
use crate::pending_poll::PendingPoll;
use crate::permissions::permissions_from_array;
use crate::poll_options::PollOptions;
use crate::reader::PartitionReader;
use crate::receive_message::{Checkpoint, PolledMessages, PollingStrategy};
use crate::runtime::runtime;
use crate::send_message::{SendMessage, SendMessagesResponse};
use crate::stream::{Stream, StreamDetails};
use crate::topic::{Topic, TopicDetails};
use crate::user::{IdentityInfo, UserInfoDetails};

const DEFAULT_RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

/// Client-wide limits for active and retained mutation frames, including queued writer bytes.
#[php_class]
#[php(name = "Iggy\\PendingOperationsConfig")]
pub struct PendingOperationsConfig {
    inner: iggy::prelude::PendingOperationsConfig,
}

#[php_impl]
impl PendingOperationsConfig {
    /// Defaults to 256 operations and 64 MiB of headers and bodies.
    #[php(constructor)]
    pub fn __construct(max_operations: Option<&Zval>, max_bytes: Option<&Zval>) -> PhpResult<Self> {
        let defaults = iggy::prelude::PendingOperationsConfig::default();
        Ok(Self {
            inner: iggy::prelude::PendingOperationsConfig {
                max_operations: pending_limit(
                    max_operations,
                    defaults.max_operations,
                    "max_operations",
                )?,
                max_bytes: pending_limit(max_bytes, defaults.max_bytes, "max_bytes")?,
            },
        })
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn max_operations(&self) -> usize {
        self.inner.max_operations.get()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn max_bytes(&self) -> usize {
        self.inner.max_bytes.get()
    }
}

/// A PHP class representing the Iggy client.
#[php_class]
#[php(name = "Iggy\\Client")]
pub struct IggyClient {
    inner: Arc<RustIggyClient>,
    /// HTTP names a resource in a path segment, which the server reads as an id when it holds
    /// only digits.
    is_http: bool,
}

#[php_impl]
impl IggyClient {
    /// Constructs a new `IggyClient` from a TCP server address.
    ///
    /// `$client_rack` names the rack, or zone, of the client. A partition reader and a consumer
    /// without a group then read from an in-sync replica in this rack, unless they store offsets
    /// on read or start from a stored one, and balanced sends prefer the partitions whose primary
    /// is in it. The rack needs the `read_topic` permission to list the in-sync replicas.
    #[php(constructor)]
    pub fn __construct(
        conn: Option<String>,
        pending_operations: Option<&Zval>,
        client_rack: Option<String>,
    ) -> PhpResult<Self> {
        let pending_operations = pending_operations
            .filter(|value| !value.is_null())
            .map(|value| {
                value.extract::<&PendingOperationsConfig>().ok_or_else(|| {
                    to_php_exception(
                        "'pending_operations' must be a PendingOperationsConfig or null",
                    )
                })
            })
            .transpose()?;
        let server_address = conn
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "127.0.0.1:8090".to_string());
        let mut builder = IggyClientBuilder::new()
            .with_tcp()
            .with_server_address(server_address)
            .with_pending_operations(
                pending_operations.map_or_else(Default::default, |limits| limits.inner),
            );
        if let Some(client_rack) = client_rack {
            builder = builder.with_client_rack(client_rack);
        }
        let client = builder.build().map_err(to_php_exception)?;

        Ok(Self {
            inner: Arc::new(client),
            is_http: false,
        })
    }

    /// Constructs a new `IggyClient` from a connection string.
    ///
    /// The string is marked `#[\SensitiveParameter]`, so exception traces never hold it.
    pub fn from_connection_string(connection_string: &str) -> PhpResult<Self> {
        let client =
            RustIggyClient::from_connection_string(connection_string).map_err(to_php_exception)?;
        let protocol =
            ConnectionStringUtils::parse_protocol(connection_string).map_err(to_php_exception)?;

        Ok(Self {
            inner: Arc::new(client),
            is_http: protocol == TransportProtocol::Http,
        })
    }

    /// Sends a ping request to the server.
    pub fn ping(&self) -> PhpResult {
        let inner = self.inner.clone();
        runtime().block_on(async move { inner.ping().await.map_err(to_php_exception) })
    }

    /// Logs in the user with the given credentials and returns its identity.
    ///
    /// The password is marked `#[\SensitiveParameter]`, so exception traces never hold it.
    pub fn login_user(&self, username: String, password: String) -> PhpResult<IdentityInfo> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .login_user(&username, &password)
                .await
                .map(IdentityInfo::from)
                .map_err(to_php_exception)
        })
    }

    /// Logs out the user and keeps the connection. Until the next `loginUser()`, requests that need
    /// a user throw Unauthenticated (40).
    pub fn logout_user(&self) -> PhpResult {
        let inner = self.inner.clone();
        runtime().block_on(async move { inner.logout_user().await.map_err(to_php_exception) })
    }

    /// Connects the `IggyClient` to its service.
    pub fn connect(&self) -> PhpResult {
        let inner = self.inner.clone();
        runtime().block_on(async move { inner.connect().await.map_err(to_php_exception) })
    }

    /// Closes the current connection. Repeated calls are safe. Call `connect()` to use the client
    /// again, and `loginUser()` after it, because the sign-in is dropped. Until then requests
    /// fail, and nothing connects the client in the background. A poll with
    /// `CommitPolicy::onRead()` that waits throws `FetchProgressUncertain` (14010), and its partition
    /// stays blocked across the reconnect until `abandonOperation()`.
    pub fn disconnect(&self) -> PhpResult {
        let inner = self.inner.clone();
        runtime().block_on(async move { inner.disconnect().await.map_err(to_php_exception) })
    }

    /// The transport of the client and the address of the server that it talks to now. A client
    /// that connected to a follower moves to the metadata leader, and this is how to see where
    /// it went.
    pub fn get_connection_info(&self) -> ConnectionInfo {
        runtime().block_on(self.inner.get_connection_info()).into()
    }

    /// Reads the nodes of the cluster with their addresses, roles and states.
    pub fn get_cluster_metadata(&self) -> PhpResult<ClusterMetadata> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_cluster_metadata()
                .await
                .map(ClusterMetadata::from)
                .map_err(to_php_exception)
        })
    }

    /// Reads the name, the geo origin and the cluster uid of the cluster that the client talks
    /// to. Compare them with what you expect before you trust the cluster behind an address.
    pub fn get_cluster_identity(&self) -> PhpResult<ClusterIdentity> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_cluster_identity()
                .await
                .map(ClusterIdentity::from)
                .map_err(to_php_exception)
        })
    }

    /// Generates a nonzero request ID of 32 hexadecimal digits.
    pub fn generate_cluster_request_id() -> PhpResult<String> {
        ClusterRequestId::generate()
            .map(|id| id.to_string())
            .map_err(to_php_exception)
    }

    /// Generates a join secret. Call `exposeHex()` once to configure the joining node.
    pub fn generate_join_grant_secret() -> PhpResult<cluster::JoinGrantSecret> {
        JoinGrantSecret::generate()
            .map(|inner| cluster::JoinGrantSecret { inner })
            .map_err(to_php_exception)
    }

    /// Derives the verifier for a 32-digit hexadecimal cluster ID and a `JoinGrantSecret` or its 64-digit hexadecimal value.
    pub fn derive_join_grant_verifier(cluster_id: &str, secret: &Zval) -> PhpResult<String> {
        let id = iggy_common::parse_hex_u128(cluster_id)
            .ok_or_else(|| to_php_exception("'cluster_id' must contain 32 hexadecimal digits"))?;
        let verifier = if let Some(secret) = secret.extract::<&cluster::JoinGrantSecret>() {
            secret.inner.verifier(id)
        } else {
            let text = secret
                .str()
                .ok_or_else(|| to_php_exception(IggyError::InvalidFormat))?;
            JoinGrantSecret::from_str(text)
                .map_err(to_php_exception)?
                .verifier(id)
        };
        Ok(verifier.expose_hex())
    }

    /// Reads a page of members. Pass the returned revision as `$expected_revision` when changing membership.
    #[php(defaults(descending = false))]
    pub fn get_cluster_members_page(
        &self,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
    ) -> PhpResult<cluster::ClusterMembers> {
        let query = page_query(order, descending, limit, cursor)?;
        runtime()
            .block_on(self.inner.get_cluster_members_page(&query))
            .map(Into::into)
            .map_err(to_php_exception)
    }

    /// Reads one page of group progress. Pass `'active'`, `['operation' => $operation_id]` or `['request' => $request_id]` as `$selector`. An operation ID is an unsigned integer or a decimal string. A request ID has 32 hexadecimal digits.
    #[php(defaults(descending = false))]
    pub fn get_cluster_operation(
        &self,
        selector: &Zval,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
    ) -> PhpResult<cluster::ClusterOperation> {
        let query = page_query(order, descending, limit, cursor)?;
        let selector = cluster::selector(selector)?;
        runtime()
            .block_on(self.inner.get_cluster_operation(selector, &query))
            .map(Into::into)
            .map_err(to_php_exception)
    }

    /// Admits a learner. The `$endpoint` array requires strings `name` and `ip` and the `replica` port. Optional `tcp`, `quic`, `http` and `websocket` ports default to zero. Pass `$expires_at` as Unix microseconds, as an integer or a decimal string.
    /// Retry with the same request ID, expected revision and arguments.
    #[expect(
        clippy::too_many_arguments,
        reason = "one PHP argument per cluster request field"
    )]
    pub fn admit_cluster_node(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        endpoint: &ZendHashTable,
        grant_verifier: &str,
        expires_at: &Zval,
        requested_slot: Option<&Zval>,
        rack: Option<String>,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = AdmitClusterNode {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            endpoint: cluster::endpoint(endpoint)?,
            grant_verifier: grant_verifier.parse().map_err(|_| {
                to_php_exception("'grant_verifier' must contain 64 hexadecimal digits")
            })?,
            expires_at: IggyTimestamp::checked_from_micros(unsigned_argument(
                expires_at,
                "expires_at",
            )?)
            .ok_or_else(|| {
                to_php_exception("'expires_at' must be a valid Unix timestamp in microseconds")
            })?,
            requested_slot: requested_slot
                .filter(|value| !value.is_null())
                .map(|slot| cluster::node(slot, "requested_slot"))
                .transpose()?,
            rack,
        };
        cluster_mutation(self.inner.admit_cluster_node(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn cancel_cluster_operation(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        operation_id: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = CancelClusterOperation {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            operation_id: unsigned_argument(operation_id, "operation_id")?,
        };
        cluster_mutation(self.inner.cancel_cluster_operation(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    #[expect(
        clippy::too_many_arguments,
        reason = "one PHP argument per cluster request field"
    )]
    pub fn move_cluster_partition(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        stream_id: &Zval,
        topic_id: &Zval,
        partition_id: &Zval,
        target_nodes: &ZendHashTable,
        primary_node: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = MoveClusterPartition {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            stream_id: unsigned_argument(stream_id, "stream_id")?,
            topic_id: unsigned_argument(topic_id, "topic_id")?,
            partition_id: unsigned_argument(partition_id, "partition_id")?,
            target_nodes: cluster::nodes(target_nodes, "target_nodes")?,
            primary_node: cluster::node(primary_node, "primary_node")?,
        };
        cluster_mutation(self.inner.move_cluster_partition(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn evacuate_cluster_node(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        node_id: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = EvacuateClusterNode {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            node_id: cluster::node(node_id, "node_id")?,
        };
        cluster_mutation(self.inner.evacuate_cluster_node(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn redistribute_cluster_nodes(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        node_ids: &ZendHashTable,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = RedistributeClusterNodes {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            node_ids: cluster::nodes(node_ids, "node_ids")?,
        };
        cluster_mutation(self.inner.redistribute_cluster_nodes(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn replace_cluster_node(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        node_id: &Zval,
        spare_node_id: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = ReplaceClusterNode {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            node_id: cluster::node(node_id, "node_id")?,
            spare_node_id: cluster::node(spare_node_id, "spare_node_id")?,
        };
        cluster_mutation(self.inner.replace_cluster_node(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn maintain_cluster_node(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        node_id: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = MaintainClusterNode {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            node_id: cluster::node(node_id, "node_id")?,
        };
        cluster_mutation(self.inner.maintain_cluster_node(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn promote_metadata_voters(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        nodes: &ZendHashTable,
        primary_node: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = PromoteMetadataVoters {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            nodes: cluster::nodes(nodes, "nodes")?,
            primary_node: cluster::node(primary_node, "primary_node")?,
        };
        cluster_mutation(self.inner.promote_metadata_voters(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn remove_metadata_voter(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        node: &Zval,
        primary_node: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = RemoveMetadataVoter {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            node: cluster::node(node, "node")?,
            primary_node: cluster::node(primary_node, "primary_node")?,
        };
        cluster_mutation(self.inner.remove_metadata_voter(&request))
    }

    /// Retry with the same request ID, expected revision and arguments.
    pub fn activate_release(
        &self,
        request_id: &str,
        expected_revision: &Zval,
        source_level: &Zval,
        target_level: &Zval,
    ) -> PhpResult<cluster::ClusterMutation> {
        let request = ActivateRelease {
            request_id: cluster_request_id(request_id)?,
            expected_revision: unsigned_argument(expected_revision, "expected_revision")?,
            source_level: unsigned_argument(source_level, "source_level")?,
            target_level: unsigned_argument(target_level, "target_level")?,
        };
        cluster_mutation(self.inner.activate_release(&request))
    }

    /// Replays an exact retained operation. A committed rejection raises its original error
    /// and releases its lane; uncertainty keeps it retained. HTTP is unsupported.
    /// A fetch progress block raises code 14010 without replay. Only explicit
    /// abandonOperation releases it, accepting the unknown server outcome.
    /// Operation IDs use decimal strings to preserve the full unsigned 64-bit range.
    pub fn resolve_operation(
        &self,
        operation_id: &str,
        timeout_micros: Option<&Zval>,
    ) -> PhpResult {
        let operation_id = operation_id_from_decimal(operation_id)?;
        let timeout = match optional_integer(timeout_micros, "timeout_micros")? {
            Some(value) if value > 0 => Duration::from_micros(value.unsigned_abs()),
            Some(_) => {
                return Err(to_php_exception(
                    "'timeout_micros' must be greater than zero",
                ));
            }
            None => DEFAULT_RESOLVE_TIMEOUT,
        };
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| to_php_exception("'timeout_micros' is too large"))?;
        runtime()
            .block_on(self.inner.resolve_operation(operation_id, deadline))
            .map_err(to_php_exception)
    }

    /// Releases a retained operation without claiming whether it committed.
    pub fn abandon_operation(&self, operation_id: &str) -> PhpResult {
        let operation_id = operation_id_from_decimal(operation_id)?;
        runtime()
            .block_on(self.inner.abandon_operation(operation_id))
            .map_err(to_php_exception)
    }

    /// Creates a new stream and returns its details.
    ///
    /// `encryption_key` is the stream's own data key: 32 random bytes as canonical padded
    /// standard base64, for example `base64_encode(random_bytes(32))`. Raw bytes or any other
    /// text are refused before anything is sent. The key travels in the request, so protecting
    /// it in transit with TLS is the caller's responsibility. It is marked
    /// `#[\SensitiveParameter]`, so exception traces never hold it. The server stores it wrapped
    /// and never returns it, reads report only its source and fingerprints. Without a key, a
    /// server with encryption enabled generates one. `raw` sends string-valued keys this
    /// build does not know, and the server decides whether to accept them. It is marked
    /// `#[\SensitiveParameter]` too, because an unknown key may hold a secret.
    pub fn create_stream(
        &self,
        name: String,
        encryption_key: Option<Binary<u8>>,
        raw: Option<BTreeMap<String, String>>,
    ) -> PhpResult<StreamDetails> {
        let options = StreamCreateOptions {
            encryption_key: encryption_key.map(stream_key).transpose()?,
            raw: raw.unwrap_or_default(),
        };
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .create_stream(&name, &options)
                .await
                .map(StreamDetails::from)
                .map_err(to_php_exception)
        })
    }

    /// Renames a stream.
    ///
    /// A null name keeps the current one. No stream option is resettable, so a non-empty
    /// `reset` list, or an update that changes nothing, is refused before anything is sent.
    /// `raw` and `raw_reset` reach keys this build does not know, and the server decides
    /// whether each one may be set or reset. `raw` is marked `#[\SensitiveParameter]`,
    /// because an unknown key may hold a secret. Renaming keeps the stream's id, key and
    /// messages.
    #[php(defaults(reset = Vec::<StreamOptionKey>::new()))]
    pub fn update_stream(
        &self,
        stream: PhpIdentifier,
        name: Option<String>,
        reset: Vec<StreamOptionKey>,
        raw: Option<BTreeMap<String, String>>,
        raw_reset: Option<Vec<String>>,
    ) -> PhpResult {
        let stream = self.identifier(stream)?;
        let (reset, raw_reset) = reset_names(reset, raw_reset)?;
        let options = StreamUpdateOptions {
            name,
            reset,
            raw_reset,
            raw: raw.unwrap_or_default(),
        };
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .update_stream(&stream, &options)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Fingerprint of a stream key given as canonical padded standard base64 of 32 bytes, the
    /// value `StreamDetails::$encryption_key_fingerprint` reports for a stream created with it.
    /// The key is marked `#[\SensitiveParameter]`, so exception traces never hold it.
    pub fn encryption_key_fingerprint(key: Binary<u8>) -> PhpResult<String> {
        stream_key(key).map(|key| key.fingerprint())
    }

    /// Gets a stream by id or name.
    ///
    /// Over TCP, QUIC and WebSocket, a stream with too many topics for one reply throws
    /// `ReplyTooLarge` (97), and the connection stays usable. `getTopicsPage()` reads its topics
    /// page by page.
    pub fn get_stream(&self, stream_id: PhpIdentifier) -> PhpResult<Option<StreamDetails>> {
        let stream_id = self.identifier(stream_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_stream(&stream_id)
                .await
                .map(|stream| stream.map(StreamDetails::from))
                .map_err(to_php_exception)
        })
    }

    /// Reads all the streams the caller may read, in id order.
    ///
    /// The list is read page by page, so it is not one consistent read: a stream that someone
    /// creates or deletes during the read can appear or not appear. `getStreamsPage()` reads the
    /// list one page at a time.
    pub fn get_streams(&self) -> PhpResult<Vec<Stream>> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_streams()
                .await
                .map(|streams| streams.into_iter().map(Stream::from).collect())
                .map_err(to_php_exception)
        })
    }

    /// Creates a topic and returns its details.
    /// Every partition reports one empty segment, with its offset, size and message count at 0.
    ///
    /// Every option left null resolves against the server default at admission. The 64-bit
    /// sizes and durations take an int or a decimal string, so never-expire and unlimited
    /// (18446744073709551615) can be sent. `raw` sends string-valued keys this build does not
    /// know, and the server decides whether to accept them. It is marked
    /// `#[\SensitiveParameter]`, because an unknown key may hold a secret.
    ///
    /// `replication_factor` is how many nodes store each partition, 1 to 32 and at most the
    /// cluster's node count. Null lets the server's `[cluster] default_replication_factor` apply:
    /// every node unless an operator set a number. A write commits on a quorum of these nodes, so
    /// 2 keeps two copies but stops accepting writes while either node is down. The server
    /// rejects an out-of-range value with `InvalidReplicationFactor`.
    ///
    /// `segment_max_age_micros` starts a new segment once a batch arrives this long after the
    /// active segment's first batch, at least 10 minutes. 18446744073709551615 and null roll
    /// segments by size alone. The server refuses a duration together with
    /// `preallocate_segments`. It follows `raw`, so positional calls written before it existed
    /// keep their meaning, and so do the options below.
    ///
    /// `tiered_storage` moves sealed segments to the object store. Null leaves it off, and the
    /// server refuses true with `Feature is unavailable` until it tiers topics.
    /// `local_retention_age_micros` is how long a tiered topic keeps an uploaded segment on local
    /// disk, one day when null, and `local_retention_size` caps the uploaded segments it keeps
    /// there, unlimited when null. The server refuses an age above a finite message expiry and a
    /// size above a finite `max_topic_size`.
    ///
    /// `topic_type` is `normal` or `geo`, and null creates a normal topic. A geo topic's messages
    /// also become readable in the other datacenters through the object store. A geo topic needs
    /// an object store on every node of the cluster: while one is not ready, the server refuses
    /// `geo` with `Feature is unavailable`. A geo topic refuses an encrypted stream, and tiered
    /// storage outside the `geo_link` mode, keeps its name and every option but its mode, its
    /// local retention, the durations and the read cache settings below, and can add partitions
    /// but never delete one.
    /// `geo_mode` says how a geo topic writes its messages, `geo`, `geo_tiered` or `geo_link`,
    /// and null resolves to `geo` there. `geo_link` needs a `[geo] origin` on the cluster, and an
    /// object store only for `tiered_storage`. Every mode fixes both durabilities to `persisted`. A
    /// topic update switches a geo topic between `geo` and `geo_tiered`. The server refuses any
    /// mode on a normal topic.
    ///
    /// The six durations after `geo_mode` override, for a geo topic, the server settings of the
    /// same name on each node: `[tiered_storage] fresh_upload_interval` (at most 10 s) and the
    /// `[geo]` settings `consumer_offset_upload_interval` (at most 1 s, 0 answers an offset store
    /// at its local commit), `positions_publish_interval` and `tombstone_grace` (above 0),
    /// `positions_resume_timeout` (0 waits for no peer) and `long_term_rewrite_max_interval` (at
    /// least 1 s). Each takes an int or a decimal string of microseconds. 0 is sent as a value,
    /// and null leaves the server setting in force. The server refuses any of them on a normal
    /// topic with `Invalid option value`.
    ///
    /// `read_cache_size` and `read_ahead`, after the durations, go on any topic and override the
    /// `[tiered_storage]` settings of the same name on each node. `read_cache_size` is the memory
    /// each node keeps for what the topic's reads fetch from the object store, divided between
    /// its partitions: a limit within the read cache of each partition's shard, not a
    /// reservation. 0 keeps nothing they fetch, otherwise it is at least 512 KiB. `read_ahead` is
    /// the most bytes readahead fetches in front of a sequential reader of the topic. 0 turns
    /// readahead off, otherwise it is at least 128 KiB and at most an eighth of a
    /// `read_cache_size` above 0. Each takes an int or a decimal string of bytes. 0 is sent as a
    /// value, and null leaves the server setting in force. The server refuses a value out of
    /// range with `Invalid option value`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    pub fn create_topic(
        &self,
        stream: PhpIdentifier,
        name: String,
        partitions_count: u32,
        compression_algorithm: Option<String>,
        message_expiry_micros: Option<&Zval>,
        max_topic_size: Option<&Zval>,
        segment_size: Option<&Zval>,
        durability: Option<PhpDurability>,
        consumer_offset_durability: Option<PhpDurability>,
        messages_required_to_save: Option<&Zval>,
        size_of_messages_required_to_save: Option<&Zval>,
        preallocate_segments: Option<bool>,
        partition_resize_policy: Option<&str>,
        replication_factor: Option<&Zval>,
        raw: Option<BTreeMap<String, String>>,
        segment_max_age_micros: Option<&Zval>,
        tiered_storage: Option<bool>,
        local_retention_age_micros: Option<&Zval>,
        local_retention_size: Option<&Zval>,
        topic_type: Option<&str>,
        geo_mode: Option<&str>,
        fresh_upload_interval_micros: Option<&Zval>,
        consumer_offset_upload_interval_micros: Option<&Zval>,
        positions_publish_interval_micros: Option<&Zval>,
        tombstone_grace_micros: Option<&Zval>,
        positions_resume_timeout_micros: Option<&Zval>,
        long_term_rewrite_max_interval_micros: Option<&Zval>,
        read_cache_size: Option<&Zval>,
        read_ahead: Option<&Zval>,
    ) -> PhpResult<TopicDetails> {
        let options = topic_create_options(
            partitions_count,
            compression_algorithm,
            message_expiry_micros,
            max_topic_size,
            segment_size,
            durability,
            consumer_offset_durability,
            messages_required_to_save,
            size_of_messages_required_to_save,
            preallocate_segments,
            partition_resize_policy,
            replication_factor,
            raw,
            segment_max_age_micros,
            tiered_storage,
            local_retention_age_micros,
            local_retention_size,
            topic_type,
            geo_mode,
            fresh_upload_interval_micros,
            consumer_offset_upload_interval_micros,
            positions_publish_interval_micros,
            tombstone_grace_micros,
            positions_resume_timeout_micros,
            long_term_rewrite_max_interval_micros,
            read_cache_size,
            read_ahead,
        )?;
        let stream = self.identifier(stream)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .create_topic(&stream, &name, &options)
                .await
                .map(TopicDetails::from)
                .map_err(to_php_exception)
        })
    }

    /// Renames a topic or changes its message expiry and size cap.
    ///
    /// Null arguments keep the stored values. `message_expiry_micros` and `max_topic_size`
    /// take an int or a decimal string, 18446744073709551615 meaning never expire and
    /// unlimited, and 0 is refused: list the key in `reset` to return it to the server
    /// default. `raw` and `raw_reset` reach keys this build does not know, and the server
    /// decides whether each one may be set or reset. `raw` is marked
    /// `#[\SensitiveParameter]`, because an unknown key may hold a secret.
    ///
    /// `tiered_storage` set to true turns tiered storage on. The server refuses false, an update
    /// never turns it off, and refuses true with `Feature is unavailable` until it tiers topics.
    /// `local_retention_age_micros` and `local_retention_size` change how long and how much a
    /// tiered topic keeps on local disk after upload, with the same int or decimal string values
    /// and the same refusal of 0 as the expiry and the size cap.
    ///
    /// The six durations of a geo topic take the values `createTopic()` takes, 0 included. With
    /// the mode, the local retention and the read cache settings, they are the only options an
    /// update can change on a geo topic. A normal topic refuses them with `Invalid option value`,
    /// and they cannot be reset: a `reset` case or a `raw_reset` name of one is refused with
    /// `Option cannot be reset`.
    ///
    /// `read_cache_size` and `read_ahead` take the values `createTopic()` takes, 0 included, and
    /// an update can change them on any topic. They cannot be reset either.
    ///
    /// `geo_mode` switches a geo topic between `geo` and `geo_tiered`, and the topic stays
    /// `persisted`. The server refuses any other change of mode, and a mode on a normal topic,
    /// with `Invalid option value`. A mode cannot be reset either.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    #[php(defaults(reset = Vec::<TopicOptionKey>::new()))]
    pub fn update_topic(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        name: Option<String>,
        message_expiry_micros: Option<&Zval>,
        max_topic_size: Option<&Zval>,
        reset: Vec<TopicOptionKey>,
        raw: Option<BTreeMap<String, String>>,
        raw_reset: Option<Vec<String>>,
        tiered_storage: Option<bool>,
        local_retention_age_micros: Option<&Zval>,
        local_retention_size: Option<&Zval>,
        fresh_upload_interval_micros: Option<&Zval>,
        consumer_offset_upload_interval_micros: Option<&Zval>,
        positions_publish_interval_micros: Option<&Zval>,
        tombstone_grace_micros: Option<&Zval>,
        positions_resume_timeout_micros: Option<&Zval>,
        long_term_rewrite_max_interval_micros: Option<&Zval>,
        read_cache_size: Option<&Zval>,
        read_ahead: Option<&Zval>,
        geo_mode: Option<&str>,
    ) -> PhpResult {
        let options = topic_update_options(
            name,
            message_expiry_micros,
            max_topic_size,
            reset,
            raw,
            raw_reset,
            tiered_storage,
            local_retention_age_micros,
            local_retention_size,
            fresh_upload_interval_micros,
            consumer_offset_upload_interval_micros,
            positions_publish_interval_micros,
            tombstone_grace_micros,
            positions_resume_timeout_micros,
            long_term_rewrite_max_interval_micros,
            read_cache_size,
            read_ahead,
            geo_mode,
        )?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .update_topic(&stream, &topic, &options)
                .await
                .map_err(to_php_exception)
        })
    }

    /// The server's option catalog for one resource: each key's kind and whether an update
    /// may set or reset it, whether it is secret, read-only or critical.
    pub fn describe_options(&self, scope: OptionsScope) -> PhpResult<Vec<OptionSpec>> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .describe_options(scope.into())
                .await
                .map(|specs| specs.into_iter().map(OptionSpec::from).collect())
                .map_err(to_php_exception)
        })
    }

    /// Reads one page of the metadata change log, or of the current state.
    ///
    /// Needs root or the global `manage_servers` permission. `groups` takes
    /// `Iggy\MetadataChangeGroup` cases, empty for every group, and a current state scan
    /// needs the parent groups of each group. `since` and `until` are microseconds as an int
    /// or a decimal string, and only apply to `earliest` and `after`. `limit` is 1 to 1000,
    /// 100 when null. A query the server would refuse throws `Invalid command` (code 3)
    /// before anything is sent.
    #[php(defaults(groups = Vec::<MetadataChangeGroup>::new()))]
    pub fn get_metadata_changes(
        &self,
        start: &MetadataChangeStart,
        groups: Vec<MetadataChangeGroup>,
        since: Option<&Zval>,
        until: Option<&Zval>,
        limit: Option<&Zval>,
    ) -> PhpResult<MetadataChanges> {
        let timestamp = |micros: u64| {
            IggyTimestamp::checked_from_micros(micros)
                .ok_or_else(|| to_php_exception(IggyError::InvalidCommand))
        };
        let query = MetadataChangesQuery {
            start: start.inner.clone(),
            groups: groups.into_iter().map(Into::into).collect(),
            since: optional_u64(since, "since")?.map(timestamp).transpose()?,
            until: optional_u64(until, "until")?.map(timestamp).transpose()?,
            limit: optional_unsigned(limit, "limit")?
                .unwrap_or_else(|| MetadataChangesQuery::default().limit),
        };
        let _: iggy_common::MetadataChangeGroups = query.validate().map_err(to_php_exception)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_metadata_changes(&query)
                .await
                .map(MetadataChanges::from)
                .map_err(to_php_exception)
        })
    }

    /// Retires the geo origin of a datacenter that never returns.
    ///
    /// The cluster then follows nothing more of the origin: its shadow topics serve what they
    /// hold until their retention removes it, and a client may delete them. Retiring an origin
    /// that is retired already changes nothing. A datacenter that comes back needs another
    /// origin name. Needs root or the global `manage_servers` permission.
    pub fn retire_geo_origin(&self, origin: String) -> PhpResult {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .retire_geo_origin(&origin)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Gets a topic by stream and topic id/name.
    ///
    /// Over TCP, QUIC and WebSocket, a topic with too many partitions for one reply throws
    /// `ReplyTooLarge` (97), and the connection stays usable. `getPartitionsPage()` reads its
    /// partitions page by page.
    pub fn get_topic(
        &self,
        stream_id: PhpIdentifier,
        topic_id: PhpIdentifier,
    ) -> PhpResult<Option<TopicDetails>> {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_topic(&stream_id, &topic_id)
                .await
                .map(|topic| topic.map(TopicDetails::from))
                .map_err(to_php_exception)
        })
    }

    /// Reads all the topics the caller may read in a stream, in id order. A missing stream gives
    /// an empty list. The list is read page by page, as in `getStreams()`.
    pub fn get_topics(&self, stream_id: PhpIdentifier) -> PhpResult<Vec<Topic>> {
        let stream_id = self.identifier(stream_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_topics(&stream_id)
                .await
                .map(|topics| topics.into_iter().map(Topic::from).collect())
                .map_err(to_php_exception)
        })
    }

    /// Reads one page of the streams the caller may read.
    ///
    /// `order` is `Iggy\PageOrder::Id` when null, and `descending` reverses it. `limit` is 1 to
    /// 1000, 100 when null. `cursor` is the `next` of the previous page, null for the first
    /// page. `name` keeps the streams whose name holds the text, case-sensitive, and is 1 to
    /// 255 bytes. A query outside these ranges, or a cursor text that the client cannot read,
    /// throws `Invalid command` (code 3) before anything is sent. The server refuses a cursor
    /// that does not fit the query with the same error, which HTTP reports as code 300. A
    /// `limit` that is not an integer, or that does not fit an unsigned 32-bit integer, throws
    /// `IggyException` with code 0 from the argument check.
    #[php(defaults(descending = false))]
    pub fn get_streams_page(
        &self,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
        name: Option<String>,
    ) -> PhpResult<StreamsPage> {
        let query = named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_streams_page(&query)
                .await
                .map(StreamsPage::from)
                .map_err(to_php_exception)
        })
    }

    /// Reads one page of the topics the caller may read in a stream. A missing stream, or one the
    /// caller may read no topic of, gives an empty page without `next`. For a caller with a global
    /// read grant, a page read with a cursor throws code 1009 instead, which HTTP reports as code
    /// 20 (`ResourceNotFound`), because the stream was deleted during the walk. The other arguments are those of
    /// `getStreamsPage()`.
    #[php(defaults(descending = false))]
    pub fn get_topics_page(
        &self,
        stream_id: PhpIdentifier,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
        name: Option<String>,
    ) -> PhpResult<TopicsPage> {
        let stream_id = self.identifier(stream_id)?;
        let query = named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_topics_page(&stream_id, &query)
                .await
                .map(TopicsPage::from)
                .map_err(to_php_exception)
        })
    }

    /// Reads one page of the partitions of a topic. Partition ids follow creation, so both
    /// orders walk by id. The other arguments are those of `getStreamsPage()` except `name`,
    /// because a partition has no name.
    #[php(defaults(descending = false))]
    pub fn get_partitions_page(
        &self,
        stream_id: PhpIdentifier,
        topic_id: PhpIdentifier,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
    ) -> PhpResult<PartitionsPage> {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let query = page_query(order, descending, limit, cursor)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_partitions_page(&stream_id, &topic_id, &query)
                .await
                .map(PartitionsPage::from)
                .map_err(to_php_exception)
        })
    }

    /// Reads one page of the consumer groups of a topic. Group ids follow creation, so both
    /// orders walk by id. The other arguments are those of `getStreamsPage()`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    #[php(defaults(descending = false))]
    pub fn get_consumer_groups_page(
        &self,
        stream_id: PhpIdentifier,
        topic_id: PhpIdentifier,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
        name: Option<String>,
    ) -> PhpResult<ConsumerGroupsPage> {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let query = named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_consumer_groups_page(&stream_id, &topic_id, &query)
                .await
                .map(ConsumerGroupsPage::from)
                .map_err(to_php_exception)
        })
    }

    /// Reads one page of the users, and `name` matches the username. The other arguments are
    /// those of `getStreamsPage()`.
    #[php(defaults(descending = false))]
    pub fn get_users_page(
        &self,
        order: Option<PageOrder>,
        descending: bool,
        limit: Option<&Zval>,
        cursor: Option<&str>,
        name: Option<String>,
    ) -> PhpResult<UsersPage> {
        let query = named_page_query(order, descending, limit, cursor, name)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_users_page(&query)
                .await
                .map(UsersPage::from)
                .map_err(to_php_exception)
        })
    }

    /// Creates a consumer group and returns its details. `consumerGroup()` creates a missing group
    /// by itself.
    pub fn create_consumer_group(
        &self,
        stream_id: PhpIdentifier,
        topic_id: PhpIdentifier,
        name: String,
    ) -> PhpResult<ConsumerGroupDetails> {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .create_consumer_group(&stream_id, &topic_id, &name)
                .await
                .map(ConsumerGroupDetails::from)
                .map_err(to_php_exception)
        })
    }

    /// Gets a consumer group with its members by id or name, or null when it does not exist.
    pub fn get_consumer_group(
        &self,
        stream_id: PhpIdentifier,
        topic_id: PhpIdentifier,
        group_id: PhpIdentifier,
    ) -> PhpResult<Option<ConsumerGroupDetails>> {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let group_id = self.identifier(group_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_consumer_group(&stream_id, &topic_id, &group_id)
                .await
                .map(|group| group.map(ConsumerGroupDetails::from))
                .map_err(to_php_exception)
        })
    }

    /// Deletes a consumer group by id or name.
    pub fn delete_consumer_group(
        &self,
        stream_id: PhpIdentifier,
        topic_id: PhpIdentifier,
        group_id: PhpIdentifier,
    ) -> PhpResult {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let group_id = self.identifier(group_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .delete_consumer_group(&stream_id, &topic_id, &group_id)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Creates a user and returns its details.
    ///
    /// `status` is `active` or `inactive`, and null creates an active user. `permissions` are
    /// nested arrays in the shape of `UserInfoDetails::$permissions`, for example
    /// `['global' => ['read_streams' => true], 'streams' => [1 => ['send_messages' => true]]]`.
    /// The `streams` are keyed by stream id, and the `topics` of a stream by topic id. A flag that
    /// they leave out is false, an unknown name is refused, and null gives the user no
    /// permissions. A stream or a topic that they name must exist. `raw` sends string-valued keys
    /// this build does not know, and the server decides whether to accept them. The password and
    /// `raw` are marked `#[\SensitiveParameter]`, so exception traces never hold them.
    pub fn create_user(
        &self,
        username: String,
        password: String,
        status: Option<&str>,
        permissions: Option<&ZendHashTable>,
        raw: Option<BTreeMap<String, String>>,
    ) -> PhpResult<UserInfoDetails> {
        let status = user_status(status)?.unwrap_or_default();
        let permissions = permissions.map(permissions_from_array).transpose()?;
        let options = UserCreateOptions {
            raw: raw.unwrap_or_default(),
        };
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .create_user(&username, &password, status, permissions, &options)
                .await
                .map(UserInfoDetails::from)
                .map_err(to_php_exception)
        })
    }

    /// Gets a user with its permissions by id or username, or null when it does not exist. A
    /// caller that may not read users can read only itself.
    pub fn get_user(&self, user_id: PhpIdentifier) -> PhpResult<Option<UserInfoDetails>> {
        let user_id = self.identifier(user_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .get_user(&user_id)
                .await
                .map(|user| user.map(UserInfoDetails::from))
                .map_err(to_php_exception)
        })
    }

    /// Renames a user or changes its status, `active` or `inactive`. An inactive user cannot sign
    /// in, and its sessions end.
    ///
    /// Null arguments keep the stored values, and an update that changes nothing is refused
    /// before anything is sent. `raw` and `raw_reset` reach keys this build does not know, and the
    /// server decides whether each one may be set or reset. `raw` is marked
    /// `#[\SensitiveParameter]`, because an unknown key may hold a secret.
    pub fn update_user(
        &self,
        user_id: PhpIdentifier,
        username: Option<String>,
        status: Option<&str>,
        raw: Option<BTreeMap<String, String>>,
        raw_reset: Option<Vec<String>>,
    ) -> PhpResult {
        let user_id = self.identifier(user_id)?;
        let (reset, raw_reset) = reset_names(Vec::<OptionKey>::new(), raw_reset)?;
        let options = UserUpdateOptions {
            username,
            status: user_status(status)?,
            reset,
            raw_reset,
            raw: raw.unwrap_or_default(),
        };
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .update_user(&user_id, &options)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Deletes a user by id or username. Its sessions end.
    pub fn delete_user(&self, user_id: PhpIdentifier) -> PhpResult {
        let user_id = self.identifier(user_id)?;
        let inner = self.inner.clone();

        runtime()
            .block_on(async move { inner.delete_user(&user_id).await.map_err(to_php_exception) })
    }

    /// Sends messages to a topic and returns the commit confirmations, one per
    /// partition the batch landed in.
    pub fn send_messages(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        partition_id: u32,
        messages: Vec<&SendMessage>,
    ) -> PhpResult<SendMessagesResponse> {
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let partitioning = Partitioning::partition_id(partition_id);
        let mut messages: Vec<RustMessage> = messages
            .into_iter()
            .map(|message| (*message).clone().inner)
            .collect();
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .send_messages(&stream, &topic, &partitioning, messages.as_mut())
                .await
                .map(SendMessagesResponse::from)
                .map_err(to_php_exception)
        })
    }

    /// Polls messages from one partition of a topic, as the standalone consumer `consumer`.
    ///
    /// `PollingStrategy::next()` starts at the stored offset of `consumer`. `options` defaults to
    /// `new PollOptions()`: up to 1000 messages and no wait. With `CommitPolicy::onRead()`,
    /// the server stores the offset of the batch for `consumer`.
    ///
    /// To read on, pass `$polled->continuation()` as the next strategy. It keeps the partition
    /// history of the batch, so a read after the partition was recreated fails with
    /// `HistoryUnavailable` (87), and a read of another partition refuses it with `InvalidCommand`
    /// (3).
    ///
    /// A fresh strategy uses the context of its route. It can fail once with
    /// `HistoryUnavailable` (87) after another client deleted and recreated the partition. The
    /// failed route is dropped, and the next call routes again.
    ///
    /// `consumer` polls as a standalone consumer, or as a member of the consumer group of that
    /// id when `group` is true, which reads only the partitions assigned to it.
    ///
    /// Under `CommitPolicy::onRead()`, a lost reply throws `FetchProgressUncertain` (14010),
    /// because the server can still store the offset. The partition stays blocked, and the
    /// next poll of it throws `PartitionLaneBlocked` (14009), until `abandonOperation()`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    pub fn poll_messages(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        partition_id: u32,
        consumer: PhpIdentifier,
        polling_strategy: &PollingStrategy,
        options: Option<&PollOptions>,
        group: Option<bool>,
    ) -> PhpResult<PolledMessages> {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let strategy: RustPollingStrategy = polling_strategy.into();
        let options = options.map_or_else(RustPollOptions::default, |options| options.inner);
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .poll_messages(&stream, &topic, partition_id, &consumer, &strategy, options)
                .await
                .map(PolledMessages::from)
                .map_err(to_php_exception)
        })
    }

    /// Starts the poll of `pollMessages()` in the background and returns at once, so the caller
    /// can wait for its batch in steps with `PendingPoll::wait()` or cancel it with
    /// `PendingPoll::cancel()`. Invalid arguments throw here, a failed poll throws from `wait()`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    pub fn start_poll_messages(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        partition_id: u32,
        consumer: PhpIdentifier,
        polling_strategy: &PollingStrategy,
        options: Option<&PollOptions>,
        group: Option<bool>,
    ) -> PhpResult<PendingPoll> {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let strategy: RustPollingStrategy = polling_strategy.into();
        let options = options.map_or_else(RustPollOptions::default, |options| options.inner);
        let inner = self.inner.clone();

        let task = runtime().spawn(async move {
            inner
                .poll_messages(&stream, &topic, partition_id, &consumer, &strategy, options)
                .await
        });
        Ok(PendingPoll::from(task))
    }

    /// Deletes the stored offset of the partition of a checkpoint for a standalone consumer, or
    /// for a consumer group when `group` is true, under the partition history that delivered
    /// the checkpoint. The offset of the checkpoint is not used.
    ///
    /// Throws `HistoryUnavailable` (87) after the partition was deleted and created again,
    /// `ConsumerGroupPartitionNotOwned` (5009) after its consumer group owner changed, and
    /// `ConsumerOffsetNotFound` (3021) when no offset is stored. HTTP sends no partition history,
    /// so there the server deletes the offset of the history it holds.
    pub fn delete_consumer_position(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        consumer: PhpIdentifier,
        checkpoint: &Checkpoint,
        group: Option<bool>,
    ) -> PhpResult {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let checkpoint = checkpoint.inner;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .delete_consumer_position(&consumer, &stream, &topic, &checkpoint)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Stores the offset of a checkpoint for a standalone consumer, or for a consumer group
    /// when `group` is true, under the partition history that delivered the checkpoint, which
    /// covers every earlier message of its partition.
    ///
    /// Throws `HistoryUnavailable` (87) after the partition was deleted and created again, and
    /// `ConsumerGroupPartitionNotOwned` (5009) after its consumer group owner changed, instead of
    /// storing the offset on the new partition.
    pub fn store_consumer_position(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        consumer: PhpIdentifier,
        checkpoint: &Checkpoint,
        group: Option<bool>,
    ) -> PhpResult {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let checkpoint = checkpoint.inner;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .store_consumer_position(&consumer, &stream, &topic, &checkpoint)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Stores `offset` on `partition_id` for a standalone consumer, or for a consumer group
    /// when `group` is true, under the partition history of its route. After another client
    /// deleted and created the partition again, it can throw `HistoryUnavailable` (87) once, and
    /// the next call routes again. Prefer `storeConsumerPosition()` with a checkpoint.
    pub fn store_consumer_offset(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        consumer: PhpIdentifier,
        partition_id: u32,
        offset: u64,
        group: Option<bool>,
    ) -> PhpResult {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .store_consumer_offset(&consumer, &stream, &topic, Some(partition_id), offset)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Returns the offset stored on `partition_id` for a standalone consumer, or for a consumer
    /// group when `group` is true, or null when nothing is stored. In a cluster the node of the
    /// connection answers from its own replica, which can lag a store that just returned.
    pub fn get_consumer_offset(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        consumer: PhpIdentifier,
        partition_id: u32,
        group: Option<bool>,
    ) -> PhpResult<Option<ConsumerOffsetInfo>> {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            let offset = inner
                .get_consumer_offset(&consumer, &stream, &topic, Some(partition_id))
                .await
                .map_err(to_php_exception)?;
            Ok(offset.map(|offset| ConsumerOffsetInfo {
                partition_id: offset.partition_id,
                current_offset: offset.current_offset,
                stored_offset: offset.stored_offset,
            }))
        })
    }

    /// Deletes the offset stored on `partition_id` for a standalone consumer, or for a consumer
    /// group when `group` is true. Throws `ConsumerOffsetNotFound` (3021) when nothing is stored.
    /// Prefer `deleteConsumerPosition()` with a checkpoint.
    pub fn delete_consumer_offset(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        consumer: PhpIdentifier,
        partition_id: u32,
        group: Option<bool>,
    ) -> PhpResult {
        let consumer = self.consumer_identity(consumer, group)?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .delete_consumer_offset(&consumer, &stream, &topic, Some(partition_id))
                .await
                .map_err(to_php_exception)
        })
    }

    /// Builds a reader of chosen partitions as a standalone consumer.
    ///
    /// `partitions` must not be empty. `start` is the start of a partition without a stored
    /// offset, `PollingStrategy::next()` when null, and a continuation is refused. `options`
    /// defaults to a wait of 5 seconds for up to 1000 messages per request: a reader that waits
    /// 0 polls an idle topic in a busy loop. `prefetch_bytes`, 16 MiB when null, and
    /// `prefetch_messages`, 16000 when null, set the requested budgets for requests in flight and
    /// queued batches. Each effective budget holds at least 32 full batches so primary groups can
    /// wait independently: 32 MiB and 32000 messages with the default options. Larger budgets
    /// allow more queued batches.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    pub fn reader(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        consumer: PhpIdentifier,
        partitions: Vec<u32>,
        start: Option<&PollingStrategy>,
        options: Option<&PollOptions>,
        prefetch_bytes: Option<&Zval>,
        prefetch_messages: Option<&Zval>,
    ) -> PhpResult<PartitionReader> {
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let consumer = RustConsumer::new(self.identifier(consumer)?);
        let builder = self
            .inner
            .reader(&stream, &topic, &consumer)
            .partitions(partitions);

        build_reader(builder, start, options, prefetch_bytes, prefetch_messages)
    }

    /// Builds a reader of the partitions that a consumer group assigns to this member.
    ///
    /// The group must exist: the reader joins it, joins again after a session loss, and leaves
    /// it in `close()`. HTTP cannot join a group, so it throws `FeatureUnavailable`. The other
    /// arguments are those of `reader()`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    pub fn group_reader(
        &self,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        group: PhpIdentifier,
        start: Option<&PollingStrategy>,
        options: Option<&PollOptions>,
        prefetch_bytes: Option<&Zval>,
        prefetch_messages: Option<&Zval>,
    ) -> PhpResult<PartitionReader> {
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        let group = RustConsumer::group(self.identifier(group)?);
        let builder = self.inner.reader(&stream, &topic, &group);

        build_reader(builder, start, options, prefetch_bytes, prefetch_messages)
    }

    /// Deletes a stream by id or name.
    pub fn delete_stream(&self, stream_id: PhpIdentifier) -> PhpResult {
        let stream_id = self.identifier(stream_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .delete_stream(&stream_id)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Deletes a topic by stream and topic id/name.
    pub fn delete_topic(&self, stream_id: PhpIdentifier, topic_id: PhpIdentifier) -> PhpResult {
        let stream_id = self.identifier(stream_id)?;
        let topic_id = self.identifier(topic_id)?;
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .delete_topic(&stream_id, &topic_id)
                .await
                .map_err(to_php_exception)
        })
    }

    /// Creates and initializes a consumer group consumer.
    ///
    /// `stream` and `topic` are an int id or a string name. The member reads the partitions that
    /// the server assigns to it. `polling_strategy` is the start of a partition without a stored
    /// offset, `PollingStrategy::next()` when null, and a continuation is refused. `poll_options`
    /// defaults to a wait of 5 seconds for up to 1000 messages per request: a consumer that waits
    /// 0 polls an idle topic in a busy loop.
    /// The `commit` of `poll_options` says when offsets are stored. `CommitPolicy::manual()`, the
    /// default, stores nothing: commit checkpoints after processing, or each restart reads the
    /// same messages again. With `CommitPolicy::onRead()` the server stores the offset of each
    /// batch that it reads, and `CommitPolicy::auto()` stores counted positions.
    /// `prefetch_bytes` and `prefetch_messages` are those of `reader()`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    #[php(defaults(create_consumer_group_if_not_exists = true, allow_replay = false))]
    pub fn consumer_group(
        &self,
        name: &str,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        polling_strategy: Option<&PollingStrategy>,
        poll_options: Option<&PollOptions>,
        prefetch_bytes: Option<&Zval>,
        prefetch_messages: Option<&Zval>,
        create_consumer_group_if_not_exists: bool,
        polling_retry_interval_micros: Option<&Zval>,
        init_retries: Option<&Zval>,
        init_retry_interval_micros: Option<&Zval>,
        allow_replay: bool,
    ) -> PhpResult<IggyConsumer> {
        let settings = ConsumerSettings::new(
            polling_strategy,
            poll_options,
            prefetch_bytes,
            prefetch_messages,
            polling_retry_interval_micros,
            init_retries,
            init_retry_interval_micros,
            allow_replay,
        )?;
        let builder =
            self.group_builder(name, stream, topic, create_consumer_group_if_not_exists)?;
        initialized_consumer(settings.apply(builder))
    }

    /// Creates and initializes a consumer group that reads a geo topic together with its shadow
    /// topics, the topics in this cluster that serve the logs of the other datacenters.
    ///
    /// `stream` and `topic` name the topic in this cluster, and the consumer joins a group called
    /// `name` on each topic. `sources` says which of these topics it reads, `GeoSources::Both`
    /// when null, and `discovery_interval_micros` how often it looks for shadow topics that
    /// appeared or went away, 5 seconds when null. The other arguments are those of
    /// `consumerGroup()` and apply to the consumer of each topic. The call waits for the group of
    /// the topic in this cluster and not for those of the shadow topics. It always creates a
    /// missing group on a shadow topic. `create_consumer_group_if_not_exists` decides about the
    /// one on the topic in this cluster.
    ///
    /// It throws `InvalidConfiguration` (2) when it reads the topic in this cluster and that is
    /// not a geo topic or its stream is a shadow stream, and `FeatureUnavailable` (5) over HTTP.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    #[php(defaults(create_consumer_group_if_not_exists = true, allow_replay = false))]
    pub fn geo_consumer_group(
        &self,
        name: &str,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        sources: Option<GeoSources>,
        discovery_interval_micros: Option<&Zval>,
        polling_strategy: Option<&PollingStrategy>,
        poll_options: Option<&PollOptions>,
        prefetch_bytes: Option<&Zval>,
        prefetch_messages: Option<&Zval>,
        create_consumer_group_if_not_exists: bool,
        polling_retry_interval_micros: Option<&Zval>,
        init_retries: Option<&Zval>,
        init_retry_interval_micros: Option<&Zval>,
        allow_replay: bool,
    ) -> PhpResult<IggyGeoConsumer> {
        let discovery_interval =
            optional_unsigned::<u64>(discovery_interval_micros, "discovery_interval_micros")?
                .map(|micros| non_zero_duration_micros("discovery_interval_micros", micros))
                .transpose()?;
        let settings = ConsumerSettings::new(
            polling_strategy,
            poll_options,
            prefetch_bytes,
            prefetch_messages,
            polling_retry_interval_micros,
            init_retries,
            init_retry_interval_micros,
            allow_replay,
        )?;
        let builder =
            self.group_builder(name, stream, topic, create_consumer_group_if_not_exists)?;
        let mut builder = settings
            .apply(builder)
            .with_shadows()
            .sources(sources.unwrap_or(GeoSources::Both).into());
        if let Some(interval) = discovery_interval {
            builder = builder.discovery_interval(interval);
        }
        let mut consumer = builder.build();
        runtime()
            .block_on(consumer.init())
            .map_err(to_php_exception)?;
        Ok(IggyGeoConsumer::new(consumer))
    }

    /// Creates and initializes a standalone consumer of `partitions`, identified by `name`: it
    /// stores its offsets under that consumer name and joins no group. `partitions` must not be
    /// empty. The other arguments are those of `consumerGroup()`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    #[php(defaults(allow_replay = false))]
    pub fn consumer(
        &self,
        name: &str,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        partitions: Vec<u32>,
        polling_strategy: Option<&PollingStrategy>,
        poll_options: Option<&PollOptions>,
        prefetch_bytes: Option<&Zval>,
        prefetch_messages: Option<&Zval>,
        polling_retry_interval_micros: Option<&Zval>,
        init_retries: Option<&Zval>,
        init_retry_interval_micros: Option<&Zval>,
        allow_replay: bool,
    ) -> PhpResult<IggyConsumer> {
        let settings = ConsumerSettings::new(
            polling_strategy,
            poll_options,
            prefetch_bytes,
            prefetch_messages,
            polling_retry_interval_micros,
            init_retries,
            init_retry_interval_micros,
            allow_replay,
        )?;
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        // As in consumer_group(), an id stays an id.
        let builder = self
            .inner
            .consumer(name, &stream.to_string(), &topic.to_string())
            .map_err(to_php_exception)?
            .stream(stream)
            .topic(topic)
            .without_encryptor()
            .partitions(partitions);
        initialized_consumer(settings.apply(builder))
    }

    /// Sends a command code with a payload and returns the raw response bytes.
    /// Session-control codes return an invalid-command exception.
    pub fn send_binary_request(&self, code: u32, payload: Binary<u8>) -> PhpResult<Binary<u8>> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .send_binary_request(code, Bytes::from(Vec::<u8>::from(payload)))
                .await
                .map(|response| Binary::new(Vec::from(response)))
                .map_err(to_php_exception)
        })
    }

    /// Sends a command code with a payload to the replica with the given id, as
    /// cluster metadata names it, and returns the raw response bytes.
    /// Replicated commands, polls, consumer-offset reads and session-control
    /// codes return an invalid-command exception, and a replica that cluster
    /// metadata does not name returns an invalid-identifier exception.
    pub fn send_binary_request_to_replica(
        &self,
        code: u32,
        payload: Binary<u8>,
        replica_id: u8,
    ) -> PhpResult<Binary<u8>> {
        let inner = self.inner.clone();

        runtime().block_on(async move {
            inner
                .send_binary_request_to_replica(
                    code,
                    Bytes::from(Vec::<u8>::from(payload)),
                    replica_id,
                )
                .await
                .map(|response| Binary::new(Vec::from(response)))
                .map_err(to_php_exception)
        })
    }
}

impl IggyClient {
    /// The identifier of an argument: an int is an id and a string a name.
    ///
    /// HTTP carries both as text in the path, and the server reads text that parses as a `u32`,
    /// such as "7", as the id 7. Over HTTP such a name would reach the resource with that id, so
    /// it is refused until the transport keeps the kind of an identifier.
    fn identifier(&self, value: PhpIdentifier) -> PhpResult<Identifier> {
        if let PhpIdentifier::String(name) = &value
            && self.is_http
            && name.parse::<u32>().is_ok()
        {
            return Err(to_php_exception(format!(
                "HTTP reads the name '{name}' as an id, so pass the id of the resource"
            )));
        }
        value.try_into()
    }

    fn group_builder(
        &self,
        name: &str,
        stream: PhpIdentifier,
        topic: PhpIdentifier,
        create_if_not_exists: bool,
    ) -> PhpResult<IggyConsumerBuilder> {
        let stream = self.identifier(stream)?;
        let topic = self.identifier(topic)?;
        // The Rust SDK takes the stream and the topic as names, so `stream()` and `topic()` then
        // set them as the caller gives them: an id stays an id.
        let builder = self
            .inner
            .consumer_group(name, &stream.to_string(), &topic.to_string())
            .map_err(to_php_exception)?
            .stream(stream)
            .topic(topic)
            .without_encryptor();
        Ok(if create_if_not_exists {
            builder.create_consumer_group_if_not_exists()
        } else {
            builder.do_not_create_consumer_group_if_not_exists()
        })
    }

    /// The consumer identity of a client call: a consumer group when `group` is true.
    fn consumer_identity(
        &self,
        consumer: PhpIdentifier,
        group: Option<bool>,
    ) -> PhpResult<RustConsumer> {
        let id = self.identifier(consumer)?;
        Ok(if group.unwrap_or(false) {
            RustConsumer::group(id)
        } else {
            RustConsumer::new(id)
        })
    }
}

fn user_status(status: Option<&str>) -> PhpResult<Option<UserStatus>> {
    status
        .map(UserStatus::from_str)
        .transpose()
        .map_err(to_php_exception)
}

/// The options `createTopic()` sends for its arguments after the name.
#[expect(
    clippy::too_many_arguments,
    reason = "the PHP method exposes these arguments separately"
)]
fn topic_create_options(
    partitions_count: u32,
    compression_algorithm: Option<String>,
    message_expiry_micros: Option<&Zval>,
    max_topic_size: Option<&Zval>,
    segment_size: Option<&Zval>,
    durability: Option<PhpDurability>,
    consumer_offset_durability: Option<PhpDurability>,
    messages_required_to_save: Option<&Zval>,
    size_of_messages_required_to_save: Option<&Zval>,
    preallocate_segments: Option<bool>,
    partition_resize_policy: Option<&str>,
    replication_factor: Option<&Zval>,
    raw: Option<BTreeMap<String, String>>,
    segment_max_age_micros: Option<&Zval>,
    tiered_storage: Option<bool>,
    local_retention_age_micros: Option<&Zval>,
    local_retention_size: Option<&Zval>,
    topic_type: Option<&str>,
    geo_mode: Option<&str>,
    fresh_upload_interval_micros: Option<&Zval>,
    consumer_offset_upload_interval_micros: Option<&Zval>,
    positions_publish_interval_micros: Option<&Zval>,
    tombstone_grace_micros: Option<&Zval>,
    positions_resume_timeout_micros: Option<&Zval>,
    long_term_rewrite_max_interval_micros: Option<&Zval>,
    read_cache_size: Option<&Zval>,
    read_ahead: Option<&Zval>,
) -> PhpResult<TopicCreateOptions> {
    let message_expiry_micros = optional_u64(message_expiry_micros, "message_expiry_micros")?;
    let max_topic_size = optional_u64(max_topic_size, "max_topic_size")?;
    let segment_size = optional_u64(segment_size, "segment_size")?;
    let messages_required_to_save =
        optional_unsigned::<u32>(messages_required_to_save, "messages_required_to_save")?;
    let size_of_messages_required_to_save = optional_u64(
        size_of_messages_required_to_save,
        "size_of_messages_required_to_save",
    )?;
    let replication_factor = optional_unsigned::<u32>(replication_factor, "replication_factor")?;
    let segment_max_age_micros = optional_u64(segment_max_age_micros, "segment_max_age_micros")?;
    let local_retention_age_micros =
        optional_u64(local_retention_age_micros, "local_retention_age_micros")?;
    let local_retention_size = optional_u64(local_retention_size, "local_retention_size")?;
    let compression_algorithm = match compression_algorithm {
        Some(value) => CompressionAlgorithm::from_str(&value).map_err(to_php_exception)?,
        None => CompressionAlgorithm::default(),
    };
    let partition_resize_policy = partition_resize_policy
        .map(PartitionResizePolicy::from_str)
        .transpose()
        .map_err(|_| {
            to_php_exception(
                "'partition_resize_policy' must be 'mutable', 'fixed' or 'grow_only', the policy \
                 of every geo topic",
            )
        })?;
    let topic_type = topic_type
        .map(TopicType::from_str)
        .transpose()
        .map_err(|_| to_php_exception("'topic_type' must be 'normal' or 'geo'"))?;
    let geo_mode = geo_mode_argument(geo_mode)?;
    let geo_durations = geo_durations(
        fresh_upload_interval_micros,
        consumer_offset_upload_interval_micros,
        positions_publish_interval_micros,
        tombstone_grace_micros,
        positions_resume_timeout_micros,
        long_term_rewrite_max_interval_micros,
    )?;
    let read_cache = read_cache(read_cache_size, read_ahead)?;
    let expiry = message_expiry_micros.map_or(IggyExpiry::ServerDefault, IggyExpiry::from);
    let max_size = max_topic_size.map_or(MaxTopicSize::ServerDefault, MaxTopicSize::from);
    let segment_max_age =
        segment_max_age_micros.map_or(IggyExpiry::ServerDefault, IggyExpiry::from);
    let local_retention_age =
        local_retention_age_micros.map_or(IggyExpiry::ServerDefault, IggyExpiry::from);
    let local_retention_size =
        local_retention_size.map_or(MaxTopicSize::ServerDefault, MaxTopicSize::from);

    // `None` is what tells admission to resolve the server default, so the
    // sentinels above must collapse back to it.
    Ok(TopicCreateOptions {
        partitions_count: Some(partitions_count),
        compression_algorithm: (compression_algorithm != CompressionAlgorithm::default())
            .then_some(compression_algorithm),
        message_expiry: (expiry != IggyExpiry::ServerDefault).then_some(expiry),
        max_topic_size: (max_size != MaxTopicSize::ServerDefault).then_some(max_size),
        segment_size: segment_size.map(IggyByteSize::from),
        durability: durability.unwrap_or_default().into(),
        consumer_offset_durability: consumer_offset_durability.unwrap_or_default().into(),
        partition_resize_policy,
        messages_required_to_save,
        size_of_messages_required_to_save: size_of_messages_required_to_save
            .map(IggyByteSize::from),
        preallocate_segments,
        replication_factor,
        segment_max_age: (segment_max_age != IggyExpiry::ServerDefault).then_some(segment_max_age),
        tiered_storage,
        local_retention_age: (local_retention_age != IggyExpiry::ServerDefault)
            .then_some(local_retention_age),
        local_retention_size: (local_retention_size != MaxTopicSize::ServerDefault)
            .then_some(local_retention_size),
        topic_type,
        geo_mode,
        geo_durations,
        read_cache,
        raw: raw.unwrap_or_default(),
    })
}

/// The options `updateTopic()` sends for its arguments after the topic.
#[expect(
    clippy::too_many_arguments,
    reason = "the PHP method exposes these arguments separately"
)]
fn topic_update_options(
    name: Option<String>,
    message_expiry_micros: Option<&Zval>,
    max_topic_size: Option<&Zval>,
    reset: Vec<TopicOptionKey>,
    raw: Option<BTreeMap<String, String>>,
    raw_reset: Option<Vec<String>>,
    tiered_storage: Option<bool>,
    local_retention_age_micros: Option<&Zval>,
    local_retention_size: Option<&Zval>,
    fresh_upload_interval_micros: Option<&Zval>,
    consumer_offset_upload_interval_micros: Option<&Zval>,
    positions_publish_interval_micros: Option<&Zval>,
    tombstone_grace_micros: Option<&Zval>,
    positions_resume_timeout_micros: Option<&Zval>,
    long_term_rewrite_max_interval_micros: Option<&Zval>,
    read_cache_size: Option<&Zval>,
    read_ahead: Option<&Zval>,
    geo_mode: Option<&str>,
) -> PhpResult<TopicUpdateOptions> {
    let message_expiry = optional_u64(message_expiry_micros, "message_expiry_micros")?
        .map(|micros| positive_update(micros, "message_expiry_micros").map(IggyExpiry::from))
        .transpose()?;
    let max_topic_size = optional_u64(max_topic_size, "max_topic_size")?
        .map(|bytes| positive_update(bytes, "max_topic_size").map(MaxTopicSize::from))
        .transpose()?;
    let local_retention_age =
        optional_u64(local_retention_age_micros, "local_retention_age_micros")?
            .map(|micros| {
                positive_update(micros, "local_retention_age_micros").map(IggyExpiry::from)
            })
            .transpose()?;
    let local_retention_size = optional_u64(local_retention_size, "local_retention_size")?
        .map(|bytes| positive_update(bytes, "local_retention_size").map(MaxTopicSize::from))
        .transpose()?;
    let geo_durations = geo_durations(
        fresh_upload_interval_micros,
        consumer_offset_upload_interval_micros,
        positions_publish_interval_micros,
        tombstone_grace_micros,
        positions_resume_timeout_micros,
        long_term_rewrite_max_interval_micros,
    )?;
    let geo_mode = geo_mode_argument(geo_mode)?;
    let read_cache = read_cache(read_cache_size, read_ahead)?;
    let (reset, raw_reset) = reset_names(reset, raw_reset)?;
    Ok(TopicUpdateOptions {
        name,
        message_expiry,
        max_topic_size,
        tiered_storage,
        local_retention_age,
        local_retention_size,
        geo_durations,
        geo_mode,
        read_cache,
        reset,
        raw_reset,
        raw: raw.unwrap_or_default(),
    })
}

/// A geo topic's mode by its catalog name, the same on create and update.
fn geo_mode_argument(geo_mode: Option<&str>) -> PhpResult<Option<GeoMode>> {
    geo_mode
        .map(GeoMode::from_str)
        .transpose()
        .map_err(|_| to_php_exception("'geo_mode' must be 'geo', 'geo_tiered' or 'geo_link'"))
}

/// The durations of a geo topic, each an int or a decimal string of microseconds.
///
/// Zero is a duration of its own, such as no wait, so unlike the expiry and size sentinels it
/// is sent, and only null leaves a duration to the server setting.
fn geo_durations(
    fresh_upload_interval_micros: Option<&Zval>,
    consumer_offset_upload_interval_micros: Option<&Zval>,
    positions_publish_interval_micros: Option<&Zval>,
    tombstone_grace_micros: Option<&Zval>,
    positions_resume_timeout_micros: Option<&Zval>,
    long_term_rewrite_max_interval_micros: Option<&Zval>,
) -> PhpResult<GeoTopicDurations> {
    let duration = |value: Option<&Zval>, field: &str| {
        optional_u64(value, field).map(|micros| micros.map(IggyDuration::from))
    };
    Ok(GeoTopicDurations {
        fresh_upload_interval: duration(
            fresh_upload_interval_micros,
            "fresh_upload_interval_micros",
        )?,
        consumer_offset_upload_interval: duration(
            consumer_offset_upload_interval_micros,
            "consumer_offset_upload_interval_micros",
        )?,
        positions_publish_interval: duration(
            positions_publish_interval_micros,
            "positions_publish_interval_micros",
        )?,
        tombstone_grace: duration(tombstone_grace_micros, "tombstone_grace_micros")?,
        positions_resume_timeout: duration(
            positions_resume_timeout_micros,
            "positions_resume_timeout_micros",
        )?,
        long_term_rewrite_max_interval: duration(
            long_term_rewrite_max_interval_micros,
            "long_term_rewrite_max_interval_micros",
        )?,
    })
}

/// The read cache settings of a topic, each an int or a decimal string of bytes.
///
/// Zero turns a setting off, so like a zero duration it is sent, and only null leaves a setting
/// to the server.
fn read_cache(
    read_cache_size: Option<&Zval>,
    read_ahead: Option<&Zval>,
) -> PhpResult<TopicReadCache> {
    Ok(TopicReadCache {
        size: optional_u64(read_cache_size, "read_cache_size")?.map(IggyByteSize::from),
        read_ahead: optional_u64(read_ahead, "read_ahead")?.map(IggyByteSize::from),
    })
}

fn build_reader(
    mut builder: ReaderBuilder,
    start: Option<&PollingStrategy>,
    options: Option<&PollOptions>,
    prefetch_bytes: Option<&Zval>,
    prefetch_messages: Option<&Zval>,
) -> PhpResult<PartitionReader> {
    if let Some(start) = start {
        builder = builder.start(start.into());
    }
    if let Some(options) = options {
        builder = builder.options(options.inner);
    }
    let prefetch_bytes = optional_unsigned(prefetch_bytes, "prefetch_bytes")?;
    if let Some(bytes) = prefetch_bytes {
        builder = builder.prefetch_bytes(bytes);
    }
    let prefetch_messages = optional_unsigned(prefetch_messages, "prefetch_messages")?;
    if let Some(messages) = prefetch_messages {
        builder = builder.prefetch_messages(messages);
    }

    runtime()
        .block_on(builder.build())
        .map(PartitionReader::from)
        .map_err(to_php_exception)
}

/// The settings that a standalone consumer and a consumer group member share, checked before
/// the consumer is built.
struct ConsumerSettings {
    polling_strategy: Option<RustPollingStrategy>,
    poll_options: Option<RustPollOptions>,
    prefetch_bytes: Option<u32>,
    prefetch_messages: Option<u32>,
    polling_retry_interval: Option<NonZeroIggyDuration>,
    init_retries: Option<(u32, NonZeroIggyDuration)>,
    allow_replay: bool,
}

impl ConsumerSettings {
    #[expect(
        clippy::too_many_arguments,
        reason = "the PHP method exposes these arguments separately"
    )]
    fn new(
        polling_strategy: Option<&PollingStrategy>,
        poll_options: Option<&PollOptions>,
        prefetch_bytes: Option<&Zval>,
        prefetch_messages: Option<&Zval>,
        polling_retry_interval_micros: Option<&Zval>,
        init_retries: Option<&Zval>,
        init_retry_interval_micros: Option<&Zval>,
        allow_replay: bool,
    ) -> PhpResult<Self> {
        let polling_retry_interval = optional_unsigned::<u64>(
            polling_retry_interval_micros,
            "polling_retry_interval_micros",
        )?
        .map(|micros| non_zero_duration_micros("polling_retry_interval_micros", micros))
        .transpose()?;
        let init_retries = match (
            optional_unsigned::<u32>(init_retries, "init_retries")?,
            optional_unsigned::<u64>(init_retry_interval_micros, "init_retry_interval_micros")?,
        ) {
            (Some(retries), Some(micros)) => Some((
                retries,
                non_zero_duration_micros("init_retry_interval_micros", micros)?,
            )),
            (Some(_), None) => {
                return Err(to_php_exception(
                    "'init_retry_interval_micros' is required if 'init_retries' is set",
                ));
            }
            (None, Some(_)) => {
                return Err(to_php_exception(
                    "'init_retries' is required if 'init_retry_interval_micros' is set",
                ));
            }
            (None, None) => None,
        };
        Ok(Self {
            polling_strategy: polling_strategy.map(Into::into),
            poll_options: poll_options.map(|options| options.inner),
            prefetch_bytes: optional_unsigned(prefetch_bytes, "prefetch_bytes")?,
            prefetch_messages: optional_unsigned(prefetch_messages, "prefetch_messages")?,
            polling_retry_interval,
            init_retries,
            allow_replay,
        })
    }

    fn apply(self, mut builder: IggyConsumerBuilder) -> IggyConsumerBuilder {
        if let Some(polling_strategy) = self.polling_strategy {
            builder = builder.polling_strategy(polling_strategy);
        }
        if let Some(poll_options) = self.poll_options {
            builder = builder.poll_options(poll_options);
        }
        if let Some(bytes) = self.prefetch_bytes {
            builder = builder.prefetch_bytes(bytes);
        }
        if let Some(messages) = self.prefetch_messages {
            builder = builder.prefetch_messages(messages);
        }
        if let Some(interval) = self.polling_retry_interval {
            builder = builder.polling_retry_interval(interval);
        }
        if let Some((retries, interval)) = self.init_retries {
            builder = builder.init_retries(retries, interval);
        }
        if self.allow_replay {
            builder = builder.allow_replay();
        }
        builder
    }
}

/// Builds the consumer and initializes it, which joins a group member to its group.
fn initialized_consumer(builder: IggyConsumerBuilder) -> PhpResult<IggyConsumer> {
    let mut consumer = builder.build();
    runtime().block_on(async move {
        consumer.init().await.map_err(to_php_exception)?;
        let name = consumer.name().to_string();
        let stream = consumer.stream().to_string();
        let topic = consumer.topic().to_string();
        let state = consumer.state();
        Ok(IggyConsumer {
            inner: Arc::new(Mutex::new(consumer)),
            state,
            name,
            stream,
            topic,
        })
    })
}

pub fn non_zero_duration_micros(field: &str, micros: u64) -> PhpResult<NonZeroIggyDuration> {
    NonZeroIggyDuration::try_from(micros)
        .map_err(|_| to_php_exception(format!("'{field}' must be greater than 0 microseconds")))
}

fn pending_limit(
    value: Option<&Zval>,
    default: NonZeroUsize,
    field: &str,
) -> PhpResult<NonZeroUsize> {
    let Some(value) = optional_integer(value, field)? else {
        return Ok(default);
    };
    usize::try_from(value)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            to_php_exception(format!(
                "'{field}' must be a positive platform-sized integer"
            ))
        })
}

// u64 values above PHP_INT_MAX, such as the never-expire sentinel, only fit a decimal string.
fn optional_u64(value: Option<&Zval>, field: &str) -> PhpResult<Option<u64>> {
    value
        .filter(|value| !value.is_null())
        .map(|value| unsigned_argument(value, field))
        .transpose()
}

pub fn unsigned_argument<T: TryFrom<i64> + FromStr>(value: &Zval, field: &str) -> PhpResult<T> {
    integer_or_decimal(value).ok_or_else(|| {
        to_php_exception(format!(
            "'{field}' must be a non-negative integer or a decimal string"
        ))
    })
}

/// An int or a decimal string, for a number that can leave the range of a PHP int.
pub fn integer_or_decimal<T: TryFrom<i64> + FromStr>(value: &Zval) -> Option<T> {
    match (value.long(), value.str()) {
        (Some(number), _) => T::try_from(number).ok(),
        // The Rust parser also takes a plus sign.
        (None, Some(text)) if !text.starts_with('+') => text.parse().ok(),
        _ => None,
    }
}

fn positive_update(value: u64, field: &str) -> PhpResult<u64> {
    if value == 0 {
        return Err(to_php_exception(format!(
            "'{field}' must be greater than 0, reset it to return to the server default"
        )));
    }
    Ok(value)
}

fn stream_key(key: Binary<u8>) -> PhpResult<StreamEncryptionKey> {
    let bytes: Vec<u8> = key.into();
    str::from_utf8(&bytes)
        .map_err(|_| IggyError::InvalidEncryptionKey)
        .and_then(StreamEncryptionKey::from_str)
        .map_err(to_php_exception)
}

pub fn optional_unsigned<T: TryFrom<i64>>(
    value: Option<&Zval>,
    field: &str,
) -> PhpResult<Option<T>> {
    optional_integer(value, field)?
        .map(|value| {
            T::try_from(value).map_err(|_| {
                to_php_exception(format!(
                    "'{field}' must be non-negative and fit its integer range"
                ))
            })
        })
        .transpose()
}

// Option<i64> also maps a failed conversion to None in ext-php-rs. Validate the
// supplied value before applying defaults so overflow cannot silently reset a limit.
fn optional_integer(value: Option<&Zval>, field: &str) -> PhpResult<Option<i64>> {
    value
        .filter(|value| !value.is_null())
        .map(|value| {
            value
                .long()
                .ok_or_else(|| to_php_exception(format!("'{field}' must be an integer or null")))
        })
        .transpose()
}

fn operation_id_from_decimal(value: &str) -> PhpResult<u64> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(to_php_exception(
            "'operation_id' must contain decimal digits only",
        ));
    }
    value
        .parse::<u64>()
        .map_err(|_| to_php_exception("'operation_id' exceeds the unsigned 64-bit range"))
}

fn cluster_request_id(text: &str) -> PhpResult<ClusterRequestId> {
    text.parse().map_err(|_| {
        to_php_exception("'request_id' must contain 32 hexadecimal digits and cannot be all zero")
    })
}

fn cluster_mutation(
    mutation: impl Future<Output = Result<iggy::prelude::ClusterMutation, IggyError>>,
) -> PhpResult<cluster::ClusterMutation> {
    runtime()
        .block_on(mutation)
        .map(Into::into)
        .map_err(to_php_exception)
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "tests inspect the final state and stop at the first broken assumption"
)]
mod tests {
    use super::*;
    use iggy_binary_protocol::requests::system::{ResourceTarget, UpdateResourceRequest};
    use iggy_binary_protocol::requests::topics::CreateTopicRequest;
    use iggy_binary_protocol::{WireEncode, WireIdentifier, WireName};
    use iggy_common::create_topic::CreateTopic;
    use iggy_common::resource_options_json;
    use iggy_common::wire_conversions::{identifier_to_wire, resource_options_from_wire};
    use iggy_common::{DEFAULT_PARTITIONS_COUNT, HeaderKey, OptionInputMap, ResourceOptions};
    use serde_json::Value;
    use std::fmt::Write;

    const FIXTURE: &str = include_str!("../tests/fixtures/resource_options.json");

    #[test]
    fn given_create_topic_vectors_when_building_typed_arguments_should_match_wire_and_http_bodies()
    {
        for vector in vectors("create_topic") {
            let case = text(&vector["case"]);
            let input = &vector["input"];
            let message_expiry = long_argument(&input["message_expiry"]);
            let max_topic_size = long_argument(&input["max_topic_size"]);
            let segment_size = long_argument(&input["segment_size"]);
            let [fresh, consumer_offset, publish, tombstone, resume, rewrite] = durations(input);
            let [read_cache_size, read_ahead] = read_cache_settings(input);
            let options = topic_create_options(
                number(&input["partitions_count"]),
                input["compression_algorithm"].as_str().map(str::to_owned),
                message_expiry.as_ref(),
                max_topic_size.as_ref(),
                segment_size.as_ref(),
                input["durability"].as_str().map(durability),
                input["consumer_offset_durability"].as_str().map(durability),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                input["topic_type"].as_str(),
                None,
                fresh.as_ref(),
                consumer_offset.as_ref(),
                publish.as_ref(),
                tombstone.as_ref(),
                resume.as_ref(),
                rewrite.as_ref(),
                read_cache_size.as_ref(),
                read_ahead.as_ref(),
            )
            .expect("typed arguments convert");
            let stream_id = identifier(&input["stream_id"]);
            let name = text(&input["name"]);
            let partitions_count = options.partitions_count.unwrap_or(DEFAULT_PARTITIONS_COUNT);
            let request = CreateTopicRequest {
                stream_id: identifier_to_wire(&stream_id).expect("stream id encodes"),
                partitions_count,
                name: WireName::new(name).expect("name encodes"),
                options: options.to_wire().expect("options encode"),
            };

            assert_eq!(
                hex(&request.to_bytes()),
                text(&vector["body_hex"]),
                "{case}"
            );
            assert_eq!(
                resource_options_from_wire(&request.options, true).expect("options decode"),
                option_map(&vector["wire_options"]),
                "{case}"
            );
            let http_body = serde_json::to_string(&CreateTopic {
                stream_id,
                partitions_count,
                name: name.to_owned(),
                options: OptionInputMap(options.to_input_map().expect("options map")),
            })
            .expect("HTTP body encodes");
            assert_eq!(http_body, text(&vector["http_body"]), "{case}");
        }
    }

    #[test]
    fn given_topic_update_vectors_when_building_typed_arguments_should_match_wire_bodies() {
        for vector in vectors("update_resource") {
            if vector["scope"] != "topic" {
                continue;
            }
            let case = text(&vector["case"]);
            let input = &vector["input"];
            let message_expiry = long_argument(&input["message_expiry"]);
            let max_topic_size = long_argument(&input["max_topic_size"]);
            let reset = input["reset"]
                .as_array()
                .map_or_else(Vec::new, |names| names.iter().map(reset_case).collect());
            let [fresh, consumer_offset, publish, tombstone, resume, rewrite] = durations(input);
            let [read_cache_size, read_ahead] = read_cache_settings(input);
            let options = topic_update_options(
                input["name"].as_str().map(str::to_owned),
                message_expiry.as_ref(),
                max_topic_size.as_ref(),
                reset,
                None,
                None,
                None,
                None,
                None,
                fresh.as_ref(),
                consumer_offset.as_ref(),
                publish.as_ref(),
                tombstone.as_ref(),
                resume.as_ref(),
                rewrite.as_ref(),
                read_cache_size.as_ref(),
                read_ahead.as_ref(),
                None,
            )
            .expect("typed arguments convert");
            let patch = options.to_patch().expect("patch encodes");
            let target = &vector["target"];
            let request = UpdateResourceRequest {
                target: ResourceTarget::Topic {
                    stream_id: wire_identifier(&target["stream_id"]),
                    topic_id: wire_identifier(&target["topic_id"]),
                },
                reset: patch.reset,
                options: patch.set,
            };

            assert_eq!(
                hex(&request.to_bytes()),
                text(&vector["body_hex"]),
                "{case}"
            );
            assert_eq!(
                resource_options_from_wire(&request.options, true).expect("set block decodes"),
                option_map(&vector["wire_set"]),
                "{case}"
            );
            let reset: Vec<&str> = request.reset.iter().map(WireName::as_str).collect();
            let wire_reset: Vec<&str> = vector["wire_reset"]
                .as_array()
                .expect("reset list")
                .iter()
                .map(text)
                .collect();
            assert_eq!(reset, wire_reset, "{case}");
        }
    }

    #[test]
    fn given_zero_and_null_durations_when_building_options_should_send_zero_and_omit_null() {
        let zero = long(0);
        let created = topic_create_options(
            1,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("geo"),
            None,
            Some(&zero),
            None,
            None,
            None,
            Some(&zero),
            None,
            None,
            None,
        )
        .expect("zero converts")
        .to_wire()
        .expect("options encode");
        let updated = topic_update_options(
            None,
            None,
            None,
            Vec::new(),
            None,
            None,
            None,
            None,
            None,
            Some(&zero),
            None,
            None,
            None,
            Some(&zero),
            None,
            None,
            None,
            None,
        )
        .expect("zero converts")
        .to_patch()
        .expect("a zero duration alone is a change")
        .set;

        let expected = [Some(0), None, None, None, Some(0), None];
        for sent in [created, updated] {
            let sent = resource_options_from_wire(&sent, true).expect("options decode");
            for (key, micros) in GeoTopicDurations::KEYS.into_iter().zip(expected) {
                let value = sent
                    .get(&HeaderKey::from(key))
                    .map(|option| option.value.as_uint64().expect("uint64 micros"));
                assert_eq!(value, micros, "{key}");
            }
        }
    }

    #[test]
    fn given_negative_duration_when_building_options_should_refuse_before_sending() {
        let negative = long(-1);

        let created = topic_create_options(
            1,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("geo"),
            None,
            None,
            None,
            None,
            Some(&negative),
            None,
            None,
            None,
            None,
        );
        let updated = topic_update_options(
            None,
            None,
            None,
            Vec::new(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(&negative),
            None,
            None,
            None,
            None,
            None,
        );

        assert!(created.is_err());
        assert!(updated.is_err());
    }

    #[test]
    fn given_geo_mode_update_when_building_options_should_send_the_mode_and_refuse_a_reset() {
        let update = |reset: Vec<TopicOptionKey>, geo_mode: Option<&str>| {
            topic_update_options(
                None, None, None, reset, None, None, None, None, None, None, None, None, None,
                None, None, None, None, geo_mode,
            )
        };

        let set = update(Vec::new(), Some("geo_tiered"))
            .expect("mode converts")
            .to_patch()
            .expect("a mode alone is a change")
            .set;
        let options = resource_options_from_wire(&set, true).expect("options decode");
        assert_eq!(options.len(), 1);
        let mode = options
            .get(&HeaderKey::from(OptionKey::GeoMode))
            .map(|option| option.value.as_str().expect("string mode").to_owned());
        assert_eq!(mode.as_deref(), Some("geo_tiered"));

        let reset = update(vec![TopicOptionKey::GeoMode], None)
            .expect("reset converts")
            .to_patch()
            .expect_err("a mode cannot be reset");
        assert_eq!(reset, IggyError::OptionNotResettable("geo_mode".to_owned()));
        assert!(update(Vec::new(), Some("tiered")).is_err());
    }

    fn vectors(section: &str) -> Vec<Value> {
        let fixture: Value = serde_json::from_str(FIXTURE).expect("fixture parses");
        fixture[section].as_array().expect("vector list").clone()
    }

    /// The durations of a fixture input as the ints a PHP caller passes, in catalog order.
    fn durations(input: &Value) -> [Option<Zval>; 6] {
        GeoTopicDurations::KEYS.map(|key| {
            let name: &'static str = key.into();
            long_argument(&input[name])
        })
    }

    /// The read cache settings of a fixture input as the ints a PHP caller passes, in catalog
    /// order.
    fn read_cache_settings(input: &Value) -> [Option<Zval>; 2] {
        TopicReadCache::KEYS.map(|key| {
            let name: &'static str = key.into();
            long_argument(&input[name])
        })
    }

    /// A decimal fixture value as the int a PHP caller passes, none when the input omits it.
    fn long_argument(value: &Value) -> Option<Zval> {
        value
            .as_str()
            .map(|number| long(number.parse().expect("value fits a PHP int")))
    }

    fn long(value: i64) -> Zval {
        let mut zval = Zval::new();
        zval.set_long(value);
        zval
    }

    fn durability(name: &str) -> PhpDurability {
        match name {
            "replicated" => PhpDurability::Replicated,
            "persisted" => PhpDurability::Persisted,
            other => panic!("no durability {other}"),
        }
    }

    fn reset_case(name: &Value) -> TopicOptionKey {
        match text(name) {
            "message_expiry" => TopicOptionKey::MessageExpiry,
            "max_topic_size" => TopicOptionKey::MaxTopicSize,
            other => panic!("no reset case for {other}"),
        }
    }

    fn identifier(value: &Value) -> Identifier {
        value
            .as_u64()
            .map_or_else(
                || Identifier::named(text(value)),
                |id| Identifier::numeric(u32::try_from(id).expect("id fits u32")),
            )
            .expect("identifier")
    }

    fn wire_identifier(value: &Value) -> WireIdentifier {
        identifier_to_wire(&identifier(value)).expect("identifier encodes")
    }

    fn number(value: &Value) -> u32 {
        value
            .as_u64()
            .and_then(|number| u32::try_from(number).ok())
            .expect("u32 number")
    }

    fn option_map(value: &Value) -> ResourceOptions {
        resource_options_json::deserialize(value.clone()).expect("option map")
    }

    fn text(value: &Value) -> &str {
        value.as_str().expect("text")
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().fold(
            String::with_capacity(bytes.len() * 2),
            |mut encoded, byte| {
                write!(encoded, "{byte:02x}").expect("writing to a string succeeds");
                encoded
            },
        )
    }
}
