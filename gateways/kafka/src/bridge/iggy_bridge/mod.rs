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

//! The Iggy clients of the gateway, and the calls that the Kafka handlers make through them.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use iggy::prelude::{
    AutoLogin, Client, ClusterClient, Credentials, Identifier, IggyClient, IggyClientBuilder,
    IggyError, IggyMessage, MessageClient, OptionKey, OptionSpec, OptionsScope, Partitioning,
    SystemClient, TopicClient, TopicDetails, UserClient,
};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore, broadcast, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::auth::{AuthError, AuthenticatedPrincipal, PrincipalResolver, resolve_principal};
use crate::bridge::config::{IggyBridgeConfig, MAX_FETCH_SLOTS, MAX_RECORD_WAITS};
use crate::bridge::error::BridgeError;
use crate::bridge::nodes::{KnownNodes, is_unreachable};
use crate::bridge::sign_ins::SignIns;
use crate::bridge::topic_map::validate_kafka_topic_name;
use crate::bridge::topic_settings::TopicDefaults;

mod change_log;
mod cluster_id;
mod commit_topics;
mod consumer_offsets;
mod coordinator_log;
mod fetch;
mod group_index;
mod group_offsets;
mod offsets;
mod produce;
mod producer_ids;
mod reach;
mod record_waits;
mod shadows;
mod topics;

pub use change_log::{DeletedTopic, PermissionBoard, TopicShape, TopicShapes, UserAccess};
use change_log::{Follower, TOPIC_DELETIONS_CAPACITY};
pub use cluster_id::{CLUSTER_ID_TOPIC, ClusterIdCall, cluster_id_stream};
pub(crate) use commit_topics::CommitTopic;
use commit_topics::CommitTopics;
pub use coordinator_log::{
    COORDINATOR_LEASE_GROUP, COORDINATOR_LOG_TOPIC, COORDINATOR_OWNER_TOPIC, CoordinatorLink,
    CoordinatorLogCall, LoggedRecord,
};
pub(crate) use fetch::{
    FetchClient, FetchSlot, ONE_MESSAGE_MAX_BYTES, PartitionProbe, SeenEnd, TopicProbe,
};
use fetch::{FetchPool, LazyClient};
use group_index::GroupIndex;
pub use group_index::{OffsetGroupSource, OffsetGroups, ScannedGroups};
pub(crate) use group_offsets::LISTING_CALLS;
use group_offsets::OffsetPool;
pub use group_offsets::{OFFSET_GROUP_PREFIX, OffsetCalls, OffsetGroupListing, OffsetWrite};
pub(crate) use offsets::{LocatedRecord, PartitionEnd, RecordLookup};
use produce::ProducePool;
pub use produce::{PartitionBatch, ProduceTurn, Producer};
pub use producer_ids::{iggy_producer_id, kafka_producer_id};
pub use reach::Reach;
use reach::ReachProbe;
use record_waits::RecordWaits;
#[cfg(test)]
pub(crate) use record_waits::test_pages;
pub(crate) use record_waits::{Arrivals, WaitPage, WaitPlace};
use shadows::ShadowCatalog;
pub use topics::{
    DEFAULT_TOPIC_PARTITIONS, KafkaTopicMetadata, MAX_TOPIC_PARTITIONS, StreamTopicCache,
    TopicCreationOutcome, TopicLoad,
};

/// Passes attempted, after the first, before [`IggyBridge::connect`] gives up and returns `Err`.
///
/// Not the SDK's own default (`TcpClientReconnectionConfig::default()` is `max_retries: None` -
/// unlimited, one dial per second, forever). A Kafka client already retries at the wire-protocol
/// level once a handler maps a bridge failure to a retriable error code; the bridge blocking a
/// request task inside an unbounded internal reconnect loop would just add a second, invisible
/// retry layer underneath that one instead of surfacing the failure so the mapped code can be
/// sent.
///
/// This bounds the *count*, not the *wall-clock time*, of that inner retry loop - see
/// [`REQUEST_TIMEOUT`] for the latter.
const RECONNECTION_RETRIES: u32 = 3;

/// Wall-clock ceiling [`with_request_timeout`] applies uniformly: to the initial `client.connect()`
/// in [`IggyBridge::connect`] (including every attempt [`RECONNECTION_RETRIES`] makes internally),
/// and to every call made after it succeeds (`get_stream`, `create_stream`, `get_topic`,
/// `create_topic`, `shutdown`).
///
/// 15s covers a slow but live server's handshake and login.
///
/// A reconnect dial runs in the caller's future, so this timeout cancels a hung dial too.
///
/// Sends use the Produce deadline instead. See `send_records`.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Wraps a single Iggy client call in [`REQUEST_TIMEOUT`].
///
/// On expiry, a sent mutation can still commit and remains retained by the SDK.
/// Metadata writes recover such blockers through [`IggyBridge::metadata_write`].
async fn with_request_timeout<T>(
    op: impl Future<Output = Result<T, IggyError>>,
) -> Result<T, BridgeError> {
    tokio::time::timeout(REQUEST_TIMEOUT, op)
        .await
        .map_err(|_elapsed| BridgeError::Timeout)?
        .map_err(BridgeError::Iggy)
}

/// Signs `client` out, then shuts it down, each within [`REQUEST_TIMEOUT`].
///
/// A shutdown alone leaves the session in Iggy's client table until its lease runs out, 30 s by
/// default.
async fn sign_out_and_shut_down(client: &IggyClient) -> Result<(), BridgeError> {
    // Fails on a client that is not signed in. That one holds no session to end.
    if let Err(error) = with_request_timeout(client.logout_user()).await {
        debug!(%error, "Iggy client did not sign out before its shutdown");
    }
    with_request_timeout(client.shutdown()).await
}

/// How long a call may hold its slot: the SDK read deadline (30 s) plus a reconnect (15 s).
const SLOT_LIMIT: Duration = Duration::from_secs(45);

/// How much sooner than its caller the SDK stops a send or a poll. The SDK then ends the call
/// itself: it learns whether a send went out, and it marks the route of a poll that got no answer
/// as failed, before the caller gives up.
const SDK_STOP_ROOM: Duration = Duration::from_millis(50);

/// How often the bridge reads the roster again, so that new clients dial the current nodes.
const ROSTER_REFRESH: Duration = Duration::from_mins(1);

/// Runs `call` in a task that holds `slot` until `call` ends, then hands both back. `None` once
/// `deadline` passes.
///
/// A call given up on keeps its slot until it ends, so the next call waits for the slot, not in
/// the SDK queue. A `call` that stops itself sooner frees the slot while the SDK can still hold
/// its connection. An offset commit keeps it, so the next commit waits behind it in the SDK and
/// commits stay in order. A Produce send closes it before the slot frees (`LazyClient::retire`).
pub(crate) async fn in_slot<S: Send + 'static, T: Send + 'static>(
    slot: S,
    deadline: Instant,
    call: impl Future<Output = T> + Send + 'static,
) -> Option<(T, S)> {
    let (sender, receiver) = oneshot::channel();
    drop(tokio::spawn(async move {
        let done = call.await;
        // The caller may have stopped waiting. The slot then goes back here.
        let _: Option<()> = sender.send((done, slot)).ok();
    }));
    timeout_at(deadline, receiver).await.ok()?.ok()
}

/// A permit of `turn`. `None` if it is not free before `deadline`, so a call never starts late.
async fn permit_by(turn: &Arc<Semaphore>, deadline: Instant) -> Option<OwnedSemaphorePermit> {
    match timeout_at(deadline, Arc::clone(turn).acquire_owned()).await {
        Ok(Ok(permit)) if Instant::now() < deadline => Some(permit),
        _ => None,
    }
}

/// Owns the connected `IggyClient`s and resolves Kafka topics against them.
///
/// Each producer sends on a client of its own, one request at a time. Producers past the session
/// limit share one more. Metadata, `CreateTopics`, `DeleteTopics`, `CreatePartitions`,
/// `DescribeConfigs` and `AlterConfigs` share another. Topic probes, record waits, certificate user
/// lookups and `Metadata`'s auto topic creations each use a client of their own, Fetch polls one
/// per read slot, offset calls two per offset slot, the change log follower one, and the scan for
/// the groups that hold offsets one more.
///
/// Each client signs in at the metadata leader, and a view change or a refused call can move it to
/// another node. So in a cluster, two clients can read replicas that are not at the same offset.
pub struct IggyBridge {
    /// The client of Metadata, `CreateTopics`, `DeleteTopics`, `CreatePartitions`,
    /// `DescribeConfigs` and `AlterConfigs`.
    client: Arc<IggyClient>,
    config: IggyBridgeConfig,
    /// One Iggy session per producer. See `produce_turn`.
    produce_pool: Arc<ProducePool>,
    /// Fetch read slots, each with its own client. See `fetch_slot`.
    fetch_pool: Arc<FetchPool>,
    /// The client of every topic probe, Fetch's and `ListOffsets`'. See `probe`.
    probe_client: LazyClient,
    /// The waits in Iggy for the next record of a topic, on a client of their own. See
    /// `wait_for_records`.
    record_waits: RecordWaits,
    /// The client of every certificate user lookup. See `resolve`.
    lookup_client: LazyClient,
    /// The client of every auto topic creation. See `auto_create_kafka_topic`.
    auto_create_client: LazyClient,
    /// Group offset slots, each with a commit client and a read client. See `OffsetPool`.
    offset_pool: OffsetPool,
    /// The topics that commits went to, with their partitions. See `commit_topic`.
    commit_topics: CommitTopics,
    /// The Kafka groups that hold offsets. See `offset_groups`.
    group_index: GroupIndex,
    /// The client of the scan that finds those groups, so no offset call waits behind it.
    scan_client: LazyClient,
    /// The client that reads Iggy's metadata change log. See `change_log.rs`.
    change_client: LazyClient,
    follower: FollowerTask,
    /// Moves after each stream, topic or partition change the change log shows.
    topic_changes: Arc<watch::Sender<u64>>,
    /// The Kafka topics the change log shows. See [`IggyBridge::topic_shape`].
    topic_shapes: Arc<watch::Sender<Arc<TopicShapes>>>,
    /// The shadows the bridge last saw, which name resolution reads. See `iggy_names`.
    shadows: Arc<ShadowCatalog>,
    permissions: Arc<PermissionBoard>,
    /// Gets each topic that the change log shows deleted.
    topic_deletions: broadcast::Sender<DeletedTopic>,
    /// The client whose session hands out producer ids. See `next_producer_id`.
    id_client: LazyClient,
    /// The producer ids this gateway gave out, which Produce may key a session on.
    issued_producer_ids: producer_ids::IssuedProducerIds,
    /// The pings that say whether the bridge reaches Iggy. See [`IggyBridge::reach`].
    reach: ReachProbe,
    /// The writer of `__consumer_offsets`, once `prepare_consumer_offsets` started it.
    consumer_offsets: OnceCell<consumer_offsets::OffsetsFeed>,
}

/// The task that follows the change log. Dropping it stops the task.
#[derive(Default)]
struct FollowerTask {
    cancel: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl FollowerTask {
    /// Stops the task and waits for it to end, so it opens no client after this.
    async fn stop(&self) {
        self.cancel.cancel();
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task
            && let Err(error) = task.await
        {
            debug!(%error, "the change log follower ended with an error");
        }
    }
}

impl Drop for FollowerTask {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// The Iggy stream and topic one Kafka topic maps to. Resolve once per topic, use many times.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicTarget {
    stream_id: Identifier,
    topic_id: Identifier,
}

impl IggyBridge {
    /// Connects to Iggy using `config` and authenticates.
    ///
    /// Builds the client through the SDK's fluent TCP builder rather than hand-assembling an
    /// `iggy://user:pass@host` connection string: that string format splits on `@` then `:`, so a
    /// password containing either character (`p@ss:word`) would be misparsed into a garbled
    /// address instead of failing with a diagnosable config error. The fluent builder passes
    /// `username`/`password` as already-separated fields, sidestepping the ambiguity entirely.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidConfig`] if `config.address` is empty, if
    /// `config.fetch_slots` is above [`MAX_FETCH_SLOTS`], or if `config.record_waits` is above
    /// [`MAX_RECORD_WAITS`]. Returns
    /// [`BridgeError::Timeout`] if connecting takes longer than `REQUEST_TIMEOUT` (an
    /// unreachable-and-silently-dropping address, not just a refused one, is covered - see that
    /// constant's doc). Returns [`BridgeError::Iggy`] if the address is malformed, the TCP
    /// connection fails, or authentication is rejected - this is the boundary
    /// [`BridgeError::to_kafka_error_code`] exists for: a handler calling this must map the error
    /// to a wire response, never panic or unwrap, since an unreachable Iggy backend is an
    /// expected runtime condition, not a bug.
    pub async fn connect(config: IggyBridgeConfig) -> Result<Self, BridgeError> {
        // `from_env` checks the variable. A config built in code comes here unchecked.
        if config.fetch_slots.get() > MAX_FETCH_SLOTS {
            return Err(BridgeError::InvalidConfig(format!(
                "fetch_slots {} is above {MAX_FETCH_SLOTS}",
                config.fetch_slots
            )));
        }
        if config.record_waits > MAX_RECORD_WAITS {
            return Err(BridgeError::InvalidConfig(format!(
                "record_waits {} is above {MAX_RECORD_WAITS}",
                config.record_waits
            )));
        }
        let client = Arc::new(connect_client(&config).await?);
        info!("Iggy bridge connected to {}", config.address);
        if let Err(error) = learn_roster(&client, &config.nodes).await {
            warn!(%error, "could not read the Iggy roster; new clients dial only {}", config.address);
        }
        refresh_roster_in_background(&client, config.nodes.clone());
        let produce_pool = Arc::new(ProducePool::new(config.produce_sessions));
        produce_pool.sweep_in_background();

        let bridge = Self {
            client,
            fetch_pool: Arc::new(FetchPool::new(config.fetch_slots)),
            record_waits: RecordWaits::new(config.record_waits),
            config,
            produce_pool,
            probe_client: LazyClient::default(),
            lookup_client: LazyClient::default(),
            auto_create_client: LazyClient::default(),
            offset_pool: OffsetPool::new(),
            commit_topics: CommitTopics::default(),
            group_index: GroupIndex::following(),
            scan_client: LazyClient::default(),
            change_client: LazyClient::default(),
            follower: FollowerTask::default(),
            topic_changes: Arc::new(watch::Sender::new(0)),
            topic_shapes: Arc::new(watch::Sender::new(Arc::default())),
            shadows: Arc::default(),
            permissions: Arc::default(),
            topic_deletions: broadcast::Sender::new(TOPIC_DELETIONS_CAPACITY),
            id_client: LazyClient::default(),
            issued_producer_ids: producer_ids::IssuedProducerIds::default(),
            reach: ReachProbe::default(),
            consumer_offsets: OnceCell::new(),
        };
        bridge.follow_change_log().await;
        Ok(bridge)
    }

    /// Where the Kafka groups that hold offsets come from: Iggy's change log, or scans once the
    /// bridge user turned out not to be allowed to read that log.
    #[must_use]
    pub fn offset_group_source(&self) -> OffsetGroupSource {
        self.group_index.source()
    }

    /// Moves after each stream, topic or partition change that the change log shows, and after
    /// each read of the current state. A cache of topics drops what it holds when it moves.
    #[must_use]
    pub fn topic_changes(&self) -> watch::Receiver<u64> {
        self.topic_changes.subscribe()
    }

    /// What the change log last said of each Iggy user. A connection applies it to the
    /// permissions its principal authenticated with, and the SASL credential cache keeps a clone.
    #[must_use]
    pub const fn permission_board(&self) -> &Arc<PermissionBoard> {
        &self.permissions
    }

    /// Each topic that Iggy's change log shows deleted, as it reads them. Nothing arrives while
    /// the bridge user cannot read the change log.
    #[must_use]
    pub fn topic_deletions(&self) -> broadcast::Receiver<DeletedTopic> {
        self.topic_deletions.subscribe()
    }

    /// The Kafka topic `kafka_topic` as Iggy's change log last showed it, or `None` when it shows
    /// none of that name. The log lags Iggy by about a second, and shows nothing while the bridge
    /// user cannot read it.
    #[must_use]
    pub fn topic_shape(&self, kafka_topic: &str) -> Option<TopicShape> {
        self.topic_shapes.borrow().get(kafka_topic).copied()
    }

    /// Every Kafka topic as Iggy's change log last showed it. A read replaces them before it
    /// reports the topics it deleted, so they show each deletion that [`Self::topic_deletions`]
    /// has sent.
    #[must_use]
    pub fn topic_shapes(&self) -> watch::Receiver<Arc<TopicShapes>> {
        self.topic_shapes.subscribe()
    }

    /// Shows `shapes` as a read of the change log would.
    #[cfg(test)]
    pub(crate) fn show_topic_shapes(&self, shapes: TopicShapes) {
        let _: Arc<TopicShapes> = self.topic_shapes.send_replace(Arc::new(shapes));
    }

    /// Waits until the change log follower has read Iggy's change log once, or turned out not to
    /// be able to, at most until `deadline`. `Some(true)` once it read it, `Some(false)` when the
    /// bridge user may not read it or Iggy does not serve it, `None` at the deadline.
    pub async fn follows_change_log(&self, deadline: Instant) -> Option<bool> {
        self.group_index.followed_once(deadline).await
    }

    /// Ends once the change log follower stops for good, because the bridge user may no longer
    /// read Iggy's change log. Holds no borrow of the bridge.
    pub fn change_log_lost(&self) -> impl Future<Output = ()> + Send + 'static {
        self.group_index.fallen_back()
    }

    /// Starts the task that follows Iggy's metadata change log (`change_log.rs`).
    ///
    /// Its client connects here, before `connect` returns, so the bridge opens its connections
    /// in the same order each time. The task retries a connect that fails here.
    async fn follow_change_log(&self) {
        if let Err(error) = self.change_client.connected(&self.config).await {
            debug!(%error, "the change log client did not connect at once");
        }
        let follower = Follower {
            mapping: self.config.topic_mapping.clone(),
            groups: self.group_index.feed(),
            topics: Arc::clone(&self.topic_changes),
            shapes: Arc::clone(&self.topic_shapes),
            shadows: Arc::clone(&self.shadows),
            permissions: Arc::clone(&self.permissions),
            deletions: self.topic_deletions.clone(),
        };
        let run = follower.run(
            self.config.clone(),
            self.change_client.clone(),
            self.follower.cancel.clone(),
        );
        *self
            .follower
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(tokio::spawn(run));
    }

    /// Checks `kafka_topic` against Kafka's name rules and resolves its Iggy stream and topic, a
    /// shadow's among them. See `iggy_names`.
    ///
    /// Creates nothing. `Metadata` owns topic creation.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidKafkaTopicName`] if the name fails Kafka's own rules.
    /// [`BridgeError::ShadowsLoading`] for a name that can name a shadow, before the bridge read
    /// the shadows. [`BridgeError::Iggy`] if a mapped name is not a valid Iggy identifier.
    pub fn topic_target(&self, kafka_topic: &str) -> Result<TopicTarget, BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        let names = self.iggy_names(kafka_topic)?;
        Ok(TopicTarget {
            stream_id: Identifier::named(&names.stream).map_err(BridgeError::Iggy)?,
            topic_id: Identifier::named(&names.topic).map_err(BridgeError::Iggy)?,
        })
    }

    /// The Iggy topic that `target` names. `None` when the stream or the topic does not exist.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Iggy`] when the read fails. [`BridgeError::Timeout`] past `REQUEST_TIMEOUT`.
    pub async fn get_topic(
        &self,
        target: &TopicTarget,
    ) -> Result<Option<TopicDetails>, BridgeError> {
        with_request_timeout(self.client.get_topic(&target.stream_id, &target.topic_id)).await
    }

    /// Whether `kafka_topic` names a shadow, by the shadows the bridge last saw. `false` before
    /// it read them.
    #[must_use]
    pub fn is_shadow(&self, kafka_topic: &str) -> bool {
        self.iggy_names(kafka_topic)
            .is_ok_and(|names| names.origin.is_some())
    }

    /// Whether `kafka_topic` is no override's key yet resolves to an override's Iggy topic. See
    /// [`TopicMapping::aliases_an_override`](crate::bridge::TopicMapping::aliases_an_override).
    #[must_use]
    pub(crate) fn aliases_an_override(&self, kafka_topic: &str) -> bool {
        self.config.topic_mapping.aliases_an_override(kafka_topic)
    }

    /// The nodes of the last roster the bridge read. A SASL login dials them after the configured
    /// address, as each client of the bridge does.
    #[must_use]
    pub fn known_nodes(&self) -> KnownNodes {
        self.config.nodes.clone()
    }

    /// The gate of the bridge's sign-ins. A SASL login passes it too, so the gateway's sign-ins
    /// take turns.
    #[must_use]
    pub fn sign_ins(&self) -> SignIns {
        self.config.sign_ins.clone()
    }

    /// Settings of the topics the gateway creates, where the request names none.
    #[must_use]
    pub const fn topic_defaults(&self) -> &TopicDefaults {
        &self.config.topic_defaults
    }

    /// How many nodes the Iggy cluster had at the last roster read, or `None` before one.
    #[must_use]
    pub fn iggy_node_count(&self) -> Option<usize> {
        self.config.nodes.node_count()
    }

    /// Whether Iggy runs without a cluster. See [`KnownNodes::is_unclustered`].
    #[must_use]
    pub(crate) fn iggy_is_unclustered(&self) -> bool {
        self.config.nodes.is_unclustered()
    }

    /// The replication factor Iggy gives a topic that names none, or `None` before the bridge
    /// reads it.
    #[must_use]
    pub fn default_replication_factor(&self) -> Option<u32> {
        self.config.nodes.default_replication_factor()
    }

    /// Drops the auto topic creation client without signing it out, so [`Self::close`] does not
    /// wait behind a creation still running on it. Iggy ends its session when the lease runs out.
    pub(crate) fn discard_auto_create_client(&self) {
        self.auto_create_client.discard();
    }

    /// Whether the auto topic creation client is in its slot.
    #[cfg(test)]
    pub(crate) async fn holds_auto_create_client(&self) -> bool {
        self.auto_create_client.held().await.is_some()
    }

    /// Signs out and tears down every Iggy client, including its background heartbeat task.
    ///
    /// Not `IggyClient::disconnect`: that only tears down the transport
    /// (`TcpClient::disconnect_transport`) and never touches `heartbeat_handle` - only
    /// `IggyClient`'s own `Drop` aborts that task (`client.rs`). A `disconnect`ed-but-not-dropped
    /// bridge would keep heartbeating on a schedule, hit `NotConnected` (itself in the SDK's
    /// retriable set), and reconnect plus re-authenticate using the credentials `connect`
    /// configured, so the "closed" client silently comes back. `shutdown` sets
    /// `ClientState::Shutdown`, which the heartbeat loop's next `ping` observes as
    /// `IggyError::ClientShutdown` and self-terminates on, and which `sign_in_credentials` never
    /// dials past.
    ///
    /// Call it once nothing more is sent. `shutdown` is terminal for a client (no reconnect is
    /// coming back from it), but a later Produce, Fetch or offset call opens a new one. By
    /// reference, because the gateway shares the bridge through an `Arc` that a connection task
    /// can still hold at shutdown.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::Timeout`] if a client takes longer than `REQUEST_TIMEOUT`. Returns
    /// [`BridgeError::Iggy`] if the underlying client reports a shutdown failure (e.g. the socket
    /// was already in a state that rejects a clean shutdown). Every client is shut down even when
    /// one fails, and the error is the first one.
    pub async fn close(&self) -> Result<(), BridgeError> {
        // At once, so a client that is slow to close does not use up the time of the others.
        let change_client = async {
            // First, so the follower opens no client after this one closed.
            self.follower.stop().await;
            self.change_client.close().await
        };
        // The probe signs its own client out as it stops.
        let reach = self.reach.stop();
        let (
            produce_clients,
            fetch_clients,
            probe_client,
            record_wait_client,
            lookup_client,
            auto_create_client,
            offset_clients,
            scan_client,
            change_client,
            id_client,
            shared_client,
            feed_client,
            (),
        ) = tokio::join!(
            self.produce_pool.close(),
            self.fetch_pool.close(),
            self.probe_client.close(),
            self.record_waits.close(),
            self.lookup_client.close(),
            self.auto_create_client.close(),
            self.offset_pool.close(),
            self.scan_client.close(),
            change_client,
            self.id_client.close(),
            sign_out_and_shut_down(&self.client),
            self.close_consumer_offsets(),
            reach,
        );
        produce_clients
            .and(fetch_clients)
            .and(probe_client)
            .and(record_wait_client)
            .and(lookup_client)
            .and(auto_create_client)
            .and(offset_clients)
            .and(scan_client)
            .and(change_client)
            .and(id_client)
            .and(shared_client)
            .and(feed_client)
    }

    /// Recovers a canceled metadata write before submitting a later, unsent one.
    /// A timeout keeps the SDK's retained request and never retries it as a new mutation.
    async fn metadata_write<T, F: Future<Output = Result<T, IggyError>>>(
        &self,
        write: impl FnMut() -> F,
    ) -> Result<T, BridgeError> {
        metadata_write_on(&self.client, write).await
    }
}

/// [`IggyBridge::metadata_write`] on `client`, for the writes that run on the admin client or on
/// the auto topic creation client.
async fn metadata_write_on<T, F: Future<Output = Result<T, IggyError>>>(
    client: &IggyClient,
    mut write: impl FnMut() -> F,
) -> Result<T, BridgeError> {
    let deadline = (Instant::now() + REQUEST_TIMEOUT).into_std();
    with_request_timeout(write_with_recovery(client, deadline, &mut write)).await
}

async fn write_with_recovery<T, F: Future<Output = Result<T, IggyError>>>(
    client: &IggyClient,
    deadline: std::time::Instant,
    mut write: impl FnMut() -> F,
) -> Result<T, IggyError> {
    loop {
        match write().await {
            Err(IggyError::LaneBlocked(operation)) => {
                resolve_blocker(client, operation, deadline).await?;
            }
            result => return result,
        }
    }
}

/// What [`send_settled`] does with an earlier send that Iggy cannot settle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Unsettled {
    /// Fails the send, so nothing goes past the earlier one.
    Fail,
    /// Frees the lane and sends anyway. The earlier messages can then land late, or not at all.
    Abandon,
}

/// Sends `messages` to `partition` on `client`. A send of the client that timed out or ended in
/// doubt keeps its lane, and fails each later send there at once. So that send is settled first:
/// it lands or proves refused before these messages go, and their order holds. When Iggy cannot
/// tell how it ended, `unsettled` decides.
pub(super) async fn send_settled(
    client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
    partition: u32,
    messages: &mut [IggyMessage],
    unsettled: Unsettled,
) -> Result<(), BridgeError> {
    let deadline = (Instant::now() + REQUEST_TIMEOUT).into_std();
    let partitioning = Partitioning::partition_id(partition);
    with_request_timeout(async {
        loop {
            match client
                .send_messages(stream_id, topic_id, &partitioning, messages)
                .await
            {
                Err(IggyError::LaneBlocked(operation)) => {
                    let Err(unsettled_error) = resolve_blocker(client, operation, deadline).await
                    else {
                        continue;
                    };
                    if unsettled == Unsettled::Fail {
                        return Err(unsettled_error);
                    }
                    debug!(
                        error = %unsettled_error,
                        operation,
                        "abandoning a send that Iggy could not settle"
                    );
                    // A reconnect can have freed the lane already, so the send goes again
                    // either way.
                    if let Err(error) = client.abandon_operation(operation).await {
                        debug!(%error, operation, "the lane of the abandoned send was free");
                    }
                }
                sent => return sent,
            }
        }
    })
    .await
    .map(drop)
}

async fn resolve_blocker(
    client: &IggyClient,
    operation: u64,
    deadline: std::time::Instant,
) -> Result<(), IggyError> {
    match client.resolve_operation(operation, deadline).await {
        Err(error @ (IggyError::OperationUncertain(_) | IggyError::OperationNotRetained(_))) => {
            Err(error)
        }
        // A proved rejection belongs to the earlier call and releases its lane too.
        _ => Ok(()),
    }
}

#[cfg(test)]
impl IggyBridge {
    /// A bridge that never dialed, so a test needs no server. Each Iggy call on it fails at once.
    pub(crate) fn offline() -> Self {
        Self::offline_at("127.0.0.1:1")
    }

    /// [`Self::offline`], as a bridge that follows Iggy's change log. It shows the topics that
    /// [`Self::show_topic_shapes`] gives it.
    pub(crate) fn offline_following() -> Self {
        Self {
            group_index: GroupIndex::following(),
            ..Self::offline()
        }
    }

    /// [`Self::offline`], with clients that connect later dialing `address`.
    pub(crate) fn offline_at(address: &str) -> Self {
        let address = address.to_string();
        let client = IggyClientBuilder::new()
            .with_tcp()
            .with_server_address(address.clone())
            .build()
            .expect("building a client dials nothing");
        let config = IggyBridgeConfig {
            address,
            username: "iggy".to_string(),
            password: secrecy::SecretString::from("iggy"),
            topic_mapping: crate::bridge::TopicMapping::new(
                "kafka".to_string(),
                std::collections::HashMap::new(),
            )
            .expect("a valid mapping"),
            max_message_size: crate::bridge::DEFAULT_MAX_MESSAGE_SIZE,
            fetch_slots: crate::bridge::DEFAULT_FETCH_SLOTS,
            record_waits: crate::bridge::DEFAULT_RECORD_WAITS,
            produce_sessions: crate::bridge::ProduceSessionLimits::default(),
            tls: crate::bridge::IggyTls::default(),
            ipc_enabled: true,
            idempotent_producers: false,
            nodes: KnownNodes::default(),
            sign_ins: SignIns::default(),
            topic_defaults: TopicDefaults::default(),
        };
        let client = Arc::new(client);
        Self {
            // Held rather than lazy, so an auto topic creation fails at once instead of dialing.
            auto_create_client: LazyClient::holding(Arc::clone(&client)),
            // Held for the same reason, so a scan of the groups that hold offsets fails at once.
            scan_client: LazyClient::holding(Arc::clone(&client)),
            client,
            produce_pool: Arc::new(ProducePool::new(config.produce_sessions)),
            fetch_pool: Arc::new(FetchPool::new(config.fetch_slots)),
            record_waits: RecordWaits::new(config.record_waits),
            config,
            probe_client: LazyClient::default(),
            lookup_client: LazyClient::default(),
            offset_pool: OffsetPool::new(),
            commit_topics: CommitTopics::default(),
            group_index: GroupIndex::new(),
            change_client: LazyClient::default(),
            follower: FollowerTask::default(),
            topic_changes: Arc::new(watch::Sender::new(0)),
            topic_shapes: Arc::new(watch::Sender::new(Arc::default())),
            shadows: Arc::default(),
            permissions: Arc::default(),
            topic_deletions: broadcast::Sender::new(TOPIC_DELETIONS_CAPACITY),
            id_client: LazyClient::default(),
            issued_producer_ids: producer_ids::IssuedProducerIds::default(),
            reach: ReachProbe::default(),
            consumer_offsets: OnceCell::new(),
        }
    }
}

/// A client for `config`, connected and signed in. See [`IggyBridge::connect`].
///
/// Waits for a slot of the sign-in gate, `config.sign_ins`. Then it dials `config.address`, then
/// each node of the last roster, until one answers. A node that answers and refuses the sign-in
/// ends the dial, since every node would refuse it.
async fn connect_client(config: &IggyBridgeConfig) -> Result<IggyClient, BridgeError> {
    if config.address.trim().is_empty() {
        return Err(BridgeError::InvalidConfig(
            "Iggy address must not be empty".to_string(),
        ));
    }
    config.sign_ins.run(dial(config)).await
}

/// [`connect_client`] once its sign-in may start.
async fn dial(config: &IggyBridgeConfig) -> Result<IggyClient, BridgeError> {
    let mut failure = BridgeError::Iggy(IggyError::CannotEstablishConnection);
    for address in config.nodes.dial_order(&config.address) {
        match connect_client_to(config, &address).await {
            Ok(client) => {
                config.nodes.mark_reachable(&address);
                return Ok(client);
            }
            Err(error) if out_of_reach(&error) => {
                warn!(%address, %error, "Iggy node out of reach; dialing the next known node");
                config.nodes.mark_unreachable(&address);
                failure = error;
            }
            Err(error) => return Err(error),
        }
    }
    Err(failure)
}

/// Whether a dial that ended in `error` can still succeed on another node.
const fn out_of_reach(error: &BridgeError) -> bool {
    match error {
        BridgeError::Timeout => true,
        BridgeError::Iggy(error) => is_unreachable(error),
        BridgeError::InvalidConfig(_)
        | BridgeError::SendLost(_)
        | BridgeError::PartitionOutOfRange { .. }
        | BridgeError::PartitionLoading { .. }
        | BridgeError::PartitionCountMismatch { .. }
        | BridgeError::InvalidKafkaTopicName { .. }
        | BridgeError::InvalidPartitionCount { .. }
        | BridgeError::ShadowTopic { .. }
        | BridgeError::InternalTopic { .. }
        | BridgeError::ShadowsLoading { .. }
        | BridgeError::InvalidClusterId { .. }
        | BridgeError::ClusterIdCall { .. }
        | BridgeError::CoordinatorLogCall { .. } => false,
    }
}

/// A client for `config` that dials `address`, connected and signed in.
async fn connect_client_to(
    config: &IggyBridgeConfig,
    address: &str,
) -> Result<IggyClient, BridgeError> {
    let credentials =
        Credentials::UsernamePassword(config.username.clone(), config.password.clone());
    // A send over the SDK's 8 KiB write buffer leaves as two writes, header then payload. With
    // Nagle on, the payload waits for the server's delayed ACK of the header: about 40 ms a send.
    let mut builder = IggyClientBuilder::new()
        .with_tcp()
        .with_server_address(address.to_owned())
        .with_no_delay()
        .with_auto_sign_in(AutoLogin::Enabled(credentials))
        .with_reconnection_max_retries(Some(RECONNECTION_RETRIES))
        .with_ipc_enabled(config.ipc_enabled);
    if config.tls.enabled {
        builder = builder.with_tls_enabled(true);
        if !config.tls.domain.is_empty() {
            builder = builder.with_tls_domain(config.tls.domain.clone());
        }
        if let Some(ref ca_file) = config.tls.ca_file {
            builder = builder.with_tls_ca_file(ca_file.clone());
        }
    }
    let client = builder.build().map_err(BridgeError::Iggy)?;
    with_request_timeout(client.connect()).await?;
    Ok(client)
}

/// Reads the roster through `client` into `nodes`, and then the replication factor that Iggy gives
/// a topic by default. That factor can follow the roster, because Iggy keeps a topic on every
/// node unless an operator set a number. A failed read of it keeps the last one.
async fn learn_roster(client: &IggyClient, nodes: &KnownNodes) -> Result<(), BridgeError> {
    let roster = with_request_timeout(client.get_cluster_metadata()).await?;
    nodes.learn(&roster);
    match with_request_timeout(client.describe_options(OptionsScope::Topic)).await {
        Ok(specs) => {
            if let Some(factor) = default_replication_factor(&specs) {
                nodes.learn_default_replication_factor(factor);
            }
        }
        Err(error) => debug!(%error, "could not read the default replication factor of Iggy"),
    }
    Ok(())
}

/// The default of `replication_factor` among the topic option `specs` Iggy describes.
fn default_replication_factor(specs: &[OptionSpec]) -> Option<u32> {
    let spec = specs
        .iter()
        .find(|spec| spec.key == OptionKey::ReplicationFactor.to_string())?;
    let bytes: [u8; 4] = spec.default_value.as_slice().try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

/// Reads the roster through `client` every [`ROSTER_REFRESH`], until the bridge drops the client
/// or shuts it down.
fn refresh_roster_in_background(client: &Arc<IggyClient>, nodes: KnownNodes) {
    let client = Arc::downgrade(client);
    drop(tokio::spawn(async move {
        let mut tick = interval(ROSTER_REFRESH);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The first tick fires at once, and the connect has just read the roster.
        let _: Instant = tick.tick().await;
        loop {
            let _: Instant = tick.tick().await;
            let Some(client) = client.upgrade() else {
                return;
            };
            match learn_roster(&client, &nodes).await {
                Ok(()) => {}
                Err(BridgeError::Iggy(IggyError::ClientShutdown)) => return,
                Err(error) => {
                    debug!(%error, "could not read the Iggy roster; new clients keep the last one");
                }
            }
        }
    }));
}

impl std::fmt::Debug for IggyBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IggyBridge").finish_non_exhaustive()
    }
}

/// A session of the bridge's own answers for the users client certificates name. It runs as the
/// bridge's Iggy user, so that account needs `read_users` for any certificate to be admitted.
///
/// Not the lockstep client: a stuck Produce send would hold every new mTLS connection past its
/// handshake budget, and a burst of handshakes would queue ahead of Produce.
///
/// Detached because the caller's `pre_auth_timeout` can be shorter than `REQUEST_TIMEOUT`:
/// cancelling the lookup there would also cancel the deadline that drops a stuck client, and
/// every later lookup would queue behind it.
#[async_trait]
impl PrincipalResolver for IggyBridge {
    async fn resolve(&self, username: &str) -> Result<AuthenticatedPrincipal, AuthError> {
        let username = username.to_owned();
        let lookup = |connected: Arc<IggyClient>| async move {
            Ok(resolve_principal(connected.as_ref(), &username).await)
        };
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        let config = self.config.clone();
        match self
            .lookup_client
            .until_detached(config, deadline, lookup)
            .await
        {
            Ok(resolved) => resolved,
            Err(error) => {
                warn!(%error, "could not reach Iggy to look up the certificate's user");
                Err(AuthError::Unavailable)
            }
        }
    }
}
