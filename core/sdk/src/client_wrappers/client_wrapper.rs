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

use crate::clients::client::IggyClient;
use crate::clients::producer_sharding::Destination;
use crate::driver::{CallFailure, OperationDriver};
use crate::http::http_client::HttpClient;
use crate::http::http_transport::HttpTransport;
use crate::quic::quic_client::QuicClient;
use crate::session_owner::SessionOwner;
use crate::tcp::tcp_client::TcpClient;
use crate::websocket::websocket_client::WebSocketClient;
use async_dropper::AsyncDrop;
use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use iggy_binary_protocol::requests::messages::PollMessagesRequest;
use iggy_binary_protocol::responses::messages::PollMessagesResponse;
use iggy_common::locking::IggyRwLockFn;
use iggy_common::wire_conversions::{
    consumer_to_wire, identifier_to_wire, polling_strategy_to_wire,
};
use iggy_common::{
    AssignmentVersion, BinaryClient, BinaryOperationLineage, BinarySendPartitioning,
    BinaryTransport, ClientState, Consumer, DeferredPollOptions, FetchedSection, Identifier,
    IdleRoute, IggyError, IggyMessage, MessageClient, PartitionContext, Partitioning, PollOptions,
    PollingStrategy, RoutedCount, SendMessagesResponse, SystemClient, binary_operation_deadline,
    fetch_binary_messages, group_cache_key, look_up_partition_count, preferred_send_partitions,
    select_counted_partition, select_send_partition, send_binary_messages, sync_group_assignment,
};

// The types that the client traits' signatures name, for the impls that `whichever` writes.
use async_broadcast::Receiver;
use iggy_common::{
    ActivateRelease, AdmitClusterNode, AttestMigration, BatchProducer, BeginImport, BeginMigration,
    CancelClusterOperation, Checkpoint, Client, ClientInfo, ClientInfoDetails, ClusterClient,
    ClusterIdentity, ClusterMembers, ClusterMetadata, ClusterMutation, ClusterNodeId,
    ClusterOperation, ClusterOperationSelector, ConsumerGroup, ConsumerGroupAssignment,
    ConsumerGroupClient, ConsumerGroupDetails, ConsumerOffsetClient, ConsumerOffsetInfo,
    DecideMigration, DecodeError, DiagnosticEvent, EvacuateClusterNode, IdentityInfo,
    MaintainClusterNode, MetadataChanges, MetadataChangesQuery, MigrationAttestation,
    MoveClusterPartition, NamedPageQuery, NonZeroIggyDuration, OpenImport, OptionSpec,
    OptionsScope, Page, PageQuery, Partition, PartitionClient, Permissions,
    PersonalAccessTokenClient, PersonalAccessTokenExpiry, PersonalAccessTokenInfo, PolledMessages,
    PrepareImport, PromoteMetadataVoters, RawPersonalAccessToken, RedistributeClusterNodes,
    RemoveMetadataVoter, ReplaceClusterNode, SealMigration, SegmentClient, Snapshot,
    SnapshotCompression, Stats, Stream, StreamClient, StreamCreateOptions, StreamDetails,
    StreamUpdateOptions, SystemSnapshotType, Topic, TopicClient, TopicCreateOptions, TopicDetails,
    TopicUpdateOptions, UserClient, UserCreateOptions, UserInfo, UserInfoDetails, UserStatus,
    UserUpdateOptions,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;
use tokio::time::timeout;

// `whichever` writes `impl <Trait> for ClientWrapper` for each client trait: one `match` per
// method that calls the transport's own impl. Each trait carries `#[whichever::dispatchable]`
// in `iggy_common`, which hands its signatures to this crate.
/// A client of any transport. Each call of a client trait goes to the client inside.
#[derive(Debug)]
#[whichever::dispatch(Client, from = false)]
#[whichever::dispatch(ClusterClient)]
#[whichever::dispatch(ConsumerGroupClient)]
#[whichever::dispatch(ConsumerOffsetClient)]
#[whichever::dispatch(MessageClient)]
#[whichever::dispatch(PartitionClient)]
#[whichever::dispatch(PersonalAccessTokenClient)]
#[whichever::dispatch(SegmentClient)]
#[whichever::dispatch(StreamClient)]
#[whichever::dispatch(SystemClient)]
#[whichever::dispatch(TopicClient)]
#[whichever::dispatch(UserClient)]
pub enum ClientWrapper {
    /// An `IggyClient`, which wraps the client of a transport in turn.
    Iggy(IggyClient),
    /// The client of the HTTP REST API.
    Http(HttpClient),
    /// The client of the binary protocol over TCP.
    Tcp(TcpClient),
    /// The client of the binary protocol over QUIC.
    Quic(QuicClient),
    /// The client of the binary protocol over WebSocket.
    WebSocket(WebSocketClient),
}

/// How many identity lookups of one call run at once.
const IDENTITY_LOOKUPS_IN_FLIGHT: usize = 16;

/// What tells one topic of the cluster from another, however a request names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TopicIdentity {
    /// The incarnation of its first partition.
    Incarnation(u64),
    Numbers {
        stream: u32,
        topic: u32,
    },
}

/// A name of a topic, and what a lookup found under it.
pub(crate) type NamedIdentity = (Destination, Result<Option<TopicIdentity>, IggyError>);

/// Result of a non-committing context probe poll: the partition context and the offset of the
/// first retained message at or after the probed strategy, if any.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PollProbe {
    pub(crate) context: PartitionContext,
    pub(crate) first_offset: Option<u64>,
}

impl ClientWrapper {
    pub(crate) async fn operation_lineage(&self) -> Option<BinaryOperationLineage> {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.operation_lineage()).await,
            Self::Http(_) => None,
            Self::Tcp(client) => client.operation_lineage(),
            Self::Quic(client) => client.operation_lineage(),
            Self::WebSocket(client) => client.operation_lineage(),
        }
    }

    /// The session state that every link of the client shares, with the lineage of its
    /// sign-in, which rises at each login and logout. HTTP keeps no session.
    pub(crate) async fn session_lineage(&self) -> Option<(Arc<SessionOwner>, u64)> {
        let session = match self {
            Self::Iggy(client) => {
                return Box::pin(client.client.read().await.session_lineage()).await;
            }
            Self::Http(_) => return None,
            Self::Tcp(client) => client.driver.session(),
            Self::Quic(client) => client.driver.session(),
            Self::WebSocket(client) => client.driver.session(),
        };
        Some((Arc::clone(session), session.epoch().lineage))
    }

    /// The highest metadata op that a reply of the session showed. HTTP keeps no session.
    pub(crate) async fn metadata_watermark(&self) -> u64 {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.metadata_watermark()).await,
            Self::Http(_) => 0,
            Self::Tcp(client) => client.driver.session().metadata_watermark(),
            Self::Quic(client) => client.driver.session().metadata_watermark(),
            Self::WebSocket(client) => client.driver.session().metadata_watermark(),
        }
    }

    /// Whether the requests of the client go over HTTP.
    pub(crate) async fn is_http(&self) -> bool {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.is_http()).await,
            Self::Http(_) => true,
            Self::Tcp(_) | Self::Quic(_) | Self::WebSocket(_) => false,
        }
    }

    pub(crate) async fn send_messages_with_partitioning(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &mut BinarySendPartitioning<'_>,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        match self {
            Self::Iggy(client) => {
                Box::pin(client.send_messages_with_partitioning(
                    stream,
                    topic,
                    partitioning,
                    messages,
                ))
                .await
            }
            Self::Http(_) if partitioning.producer().is_some() => {
                Err(IggyError::FeatureUnavailable)
            }
            Self::Http(client) => {
                client
                    .send_messages(stream, topic, partitioning.original(), messages)
                    .await
            }
            Self::Tcp(client) => {
                send_binary_messages(client, stream, topic, partitioning, messages).await
            }
            Self::Quic(client) => {
                send_binary_messages(client, stream, topic, partitioning, messages).await
            }
            Self::WebSocket(client) => {
                send_binary_messages(client, stream, topic, partitioning, messages).await
            }
        }
    }

    /// Does to the messages what the client layers of a send do to them, without the send.
    pub(crate) async fn transform_messages(
        &self,
        partitioning: &mut BinarySendPartitioning<'_>,
        messages: &mut [IggyMessage],
    ) -> Result<(), IggyError> {
        match self {
            Self::Iggy(client) => Box::pin(client.transform_messages(partitioning, messages)).await,
            Self::Http(_) | Self::Tcp(_) | Self::Quic(_) | Self::WebSocket(_) => Ok(()),
        }
    }

    /// The partition that a send with `partitioning` goes to. See
    /// [`select_send_partition`].
    pub(crate) async fn select_send_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
        fresh: bool,
    ) -> Result<u32, IggyError> {
        match self {
            Self::Iggy(client) => {
                Box::pin(client.client.read().await.select_send_partition(
                    stream,
                    topic,
                    partitioning,
                    fresh,
                ))
                .await
            }
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Tcp(client) => {
                select_send_partition(client, stream, topic, partitioning, fresh).await
            }
            Self::Quic(client) => {
                select_send_partition(client, stream, topic, partitioning, fresh).await
            }
            Self::WebSocket(client) => {
                select_send_partition(client, stream, topic, partitioning, fresh).await
            }
        }
    }

    /// See [`look_up_partition_count`].
    pub(crate) async fn look_up_partition_count(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        idle: Option<IdleRoute>,
    ) -> Result<u32, IggyError> {
        match self {
            Self::Iggy(client) => {
                Box::pin(
                    client
                        .client
                        .read()
                        .await
                        .look_up_partition_count(stream, topic, idle),
                )
                .await
            }
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Tcp(client) => look_up_partition_count(client, stream, topic, idle).await,
            Self::Quic(client) => look_up_partition_count(client, stream, topic, idle).await,
            Self::WebSocket(client) => look_up_partition_count(client, stream, topic, idle).await,
        }
    }

    /// Monotonic count of topic incarnation changes observed in the binary route cache.
    pub(crate) async fn route_incarnation_changes(&self) -> u64 {
        match self {
            Self::Iggy(client) => {
                Box::pin(client.client.read().await.route_incarnation_changes()).await
            }
            Self::Http(_) => 0,
            Self::Tcp(client) => client.driver.incarnation_changes(),
            Self::Quic(client) => client.driver.incarnation_changes(),
            Self::WebSocket(client) => client.driver.incarnation_changes(),
        }
    }

    /// What the cached routes of the topic tell a send with `partitioning` about the partition
    /// count, without a request. HTTP has no routes, and its server picks the partition, so there
    /// it is [`IggyError::FeatureUnavailable`].
    pub(crate) async fn routed_partition_count(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
    ) -> Result<RoutedCount, IggyError> {
        match self {
            Self::Iggy(client) => {
                Box::pin(client.client.read().await.routed_partition_count(
                    stream,
                    topic,
                    partitioning,
                ))
                .await
            }
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Tcp(client) => Ok(client.routed_partition_count(stream, topic, partitioning)),
            Self::Quic(client) => Ok(client.routed_partition_count(stream, topic, partitioning)),
            Self::WebSocket(client) => {
                Ok(client.routed_partition_count(stream, topic, partitioning))
            }
        }
    }

    /// The identity of the topic of each name, `None` when there is no such topic.
    pub(crate) async fn topic_identities(&self, names: Vec<Destination>) -> Vec<NamedIdentity> {
        match self {
            Self::Iggy(client) => {
                Box::pin(client.client.read().await.topic_identities(names)).await
            }
            Self::Http(client) => topic_numbers(client, names).await,
            Self::Tcp(client) => topic_incarnations(&client.driver, names).await,
            Self::Quic(client) => topic_incarnations(&client.driver, names).await,
            Self::WebSocket(client) => topic_incarnations(&client.driver, names).await,
        }
    }

    /// The partition of `count` that a send with a balanced or keyed `partitioning` goes to.
    /// See [`select_counted_partition`].
    pub(crate) async fn select_counted_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
        count: u32,
    ) -> Result<u32, IggyError> {
        match self {
            Self::Iggy(client) => {
                Box::pin(client.client.read().await.select_counted_partition(
                    stream,
                    topic,
                    partitioning,
                    count,
                ))
                .await
            }
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Tcp(client) => {
                select_counted_partition(client, stream, topic, partitioning, count).await
            }
            Self::Quic(client) => {
                select_counted_partition(client, stream, topic, partitioning, count).await
            }
            Self::WebSocket(client) => {
                select_counted_partition(client, stream, topic, partitioning, count).await
            }
        }
    }

    /// The partitions of a topic of `count` that a balanced send prefers, or `None` to spread
    /// over every partition. See [`preferred_send_partitions`].
    pub(crate) async fn preferred_send_partitions(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        count: u32,
    ) -> Option<Arc<[u32]>> {
        match self {
            Self::Iggy(client) => {
                Box::pin(
                    client
                        .client
                        .read()
                        .await
                        .preferred_send_partitions(stream, topic, count),
                )
                .await
            }
            Self::Http(_) => None,
            Self::Tcp(client) => preferred_send_partitions(client, stream, topic, count).await,
            Self::Quic(client) => preferred_send_partitions(client, stream, topic, count).await,
            Self::WebSocket(client) => {
                preferred_send_partitions(client, stream, topic, count).await
            }
        }
    }

    pub(crate) async fn keepalive(&self) -> Result<bool, IggyError> {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.keepalive()).await,
            Self::Http(client) => timeout(client.heartbeat_interval.get_duration(), client.ping())
                .await
                .map_err(|_| IggyError::TaskTimeout)?
                .map(|()| true),
            Self::Tcp(client) => client.keepalive().await,
            Self::Quic(client) => client.keepalive().await,
            Self::WebSocket(client) => client.keepalive().await,
        }
    }

    pub(crate) async fn retains_operation(&self, op: u64) -> bool {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.retains_operation(op)).await,
            Self::Http(client) => client.retains_operation(op),
            Self::Tcp(client) => client.retains_operation(op),
            Self::Quic(client) => client.retains_operation(op),
            Self::WebSocket(client) => client.retains_operation(op),
        }
    }

    /// [`Client::resolve_operation`], which also tells what ended a replay that proved no
    /// outcome. Each wait ends by `deadline`, also when the operation deadline in force is later.
    pub(crate) async fn replay_operation(
        &self,
        op: u64,
        deadline: Instant,
    ) -> Result<(), CallFailure> {
        match self {
            Self::Iggy(client) => Box::pin(client.replay_until(op, deadline)).await,
            Self::Http(client) => Ok(client.resolve_operation(op, deadline).await?),
            Self::Tcp(client) => client.driver.replay(op, deadline.into()).await,
            Self::Quic(client) => client.driver.replay(op, deadline.into()).await,
            Self::WebSocket(client) => client.driver.replay(op, deadline.into()).await,
        }
    }

    pub(crate) async fn is_authenticated(&self) -> bool {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.is_authenticated()).await,
            Self::Http(client) => client.is_authenticated().await,
            Self::Tcp(client) => client.get_state().await == ClientState::Authenticated,
            Self::Quic(client) => client.get_state().await == ClientState::Authenticated,
            Self::WebSocket(client) => client.get_state().await == ClientState::Authenticated,
        }
    }

    /// Whether the client is up or comes back without the caller.
    pub(crate) async fn can_recover(&self) -> bool {
        match self {
            Self::Iggy(client) => Box::pin(client.client.read().await.can_recover()).await,
            // HTTP keeps no link state: each request connects on its own.
            Self::Http(_) => true,
            Self::Tcp(client) => client.can_recover(),
            Self::Quic(client) => client.can_recover(),
            Self::WebSocket(client) => client.can_recover(),
        }
    }

    pub(crate) async fn deferred_group_state(
        &self,
    ) -> Result<std::sync::Arc<iggy_common::ConsumerGroupClientState>, IggyError> {
        match self {
            Self::Tcp(client) => Ok(client.consumer_group_state()),
            Self::Quic(client) => Ok(client.consumer_group_state()),
            Self::WebSocket(client) => Ok(client.consumer_group_state()),
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Iggy(client) => Box::pin(client.client.read().await.deferred_group_state()).await,
        }
    }

    /// One `FetchMessages` (109) request for the `targets` of one readiness group, with the
    /// contract of [`fetch_binary_messages`]. The sections of a nested [`IggyClient`] decode
    /// with its encryptor. HTTP has no fetch and returns `FeatureUnavailable`.
    ///
    /// Public but hidden for the Kafka gateway, which waits in Iggy for the next record of a
    /// topic. Name the partitions of one group of [`Self::readiness_groups`].
    #[doc(hidden)]
    #[expect(
        clippy::too_many_arguments,
        reason = "the parameters of fetch_binary_messages, which it forwards to"
    )]
    pub async fn fetch_messages(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        targets: &[(u32, PollingStrategy)],
        consumer: &Consumer,
        count: u32,
        auto_commit: bool,
        options: DeferredPollOptions,
    ) -> Result<Vec<FetchedSection>, IggyError> {
        macro_rules! fetch {
            ($client:expr) => {
                fetch_binary_messages(
                    $client,
                    stream_id,
                    topic_id,
                    targets,
                    consumer,
                    count,
                    auto_commit,
                    options,
                )
                .await
            };
        }
        match self {
            Self::Tcp(client) => fetch!(client),
            Self::Quic(client) => fetch!(client),
            Self::WebSocket(client) => fetch!(client),
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Iggy(client) => {
                let sections = Box::pin(client.client.read().await.fetch_messages(
                    stream_id,
                    topic_id,
                    targets,
                    consumer,
                    count,
                    auto_commit,
                    options,
                ))
                .await?;
                Ok(sections
                    .into_iter()
                    .map(|section| section.with_encryptor(client.encryptor.clone()))
                    .collect())
            }
        }
    }

    /// The context of the reply to a poll that commits nothing, along with the offset of the first
    /// retained message when the reply carries one. Record payloads stay undecoded, so a message
    /// that does not decode cannot fail it. HTTP returns `FeatureUnavailable`.
    pub(crate) async fn poll_context(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: u32,
        consumer: &Consumer,
        strategy: &PollingStrategy,
        options: PollOptions,
    ) -> Result<PollProbe, IggyError> {
        let request = PollMessagesRequest {
            consumer: consumer_to_wire(consumer)?,
            stream_id: identifier_to_wire(stream_id)?,
            topic_id: identifier_to_wire(topic_id)?,
            partition_id: Some(partition_id),
            strategy: polling_strategy_to_wire(strategy),
            count: options.count,
            auto_commit: false,
        };
        macro_rules! poll {
            ($client:expr) => {
                $client
                    .send_poll_with_response_and_options(
                        &request,
                        strategy.context(),
                        Some(options.into()),
                    )
                    .await
            };
        }
        let reply = match self {
            Self::Tcp(client) => poll!(client),
            Self::Quic(client) => poll!(client),
            Self::WebSocket(client) => poll!(client),
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Iggy(client) => {
                return Box::pin(client.client.read().await.poll_context(
                    stream_id,
                    topic_id,
                    partition_id,
                    consumer,
                    strategy,
                    options,
                ))
                .await;
            }
        }?;
        let mut response =
            PollMessagesResponse::decode(&reply).map_err(|_| IggyError::InvalidNumberEncoding)?;
        let first_offset = response
            .messages
            .next()
            .and_then(Result::ok)
            .map(|msg| msg.offset);
        Ok(PollProbe {
            context: response.header.context,
            first_offset,
        })
    }

    /// The partitions grouped by primary endpoint and split to fit one request
    /// each, so that a consumer can keep one [`fetch_messages`](Self::fetch_messages)
    /// in flight per group. Each group keeps the order of `partitions`, and the first
    /// failed route lookup in that order is the error. HTTP has no groups and
    /// returns `FeatureUnavailable`.
    ///
    /// Public but hidden for the Kafka gateway, which waits in Iggy with
    /// [`Self::fetch_messages`].
    #[doc(hidden)]
    pub async fn readiness_groups(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitions: &[u32],
    ) -> Result<Vec<Vec<u32>>, IggyError> {
        self.readiness_groups_of(stream, topic, partitions, false)
            .await
    }

    /// [`Self::readiness_groups`] of a reader whose fetches all need the primary when
    /// `on_primary`, such as a consumer group's. It groups by primary alone, also with a client
    /// rack.
    pub(crate) async fn readiness_groups_of(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitions: &[u32],
        on_primary: bool,
    ) -> Result<Vec<Vec<u32>>, IggyError> {
        match self {
            Self::Tcp(client) => {
                client
                    .driver
                    .readiness_groups(stream, topic, partitions, on_primary)
                    .await
            }
            Self::Quic(client) => {
                client
                    .driver
                    .readiness_groups(stream, topic, partitions, on_primary)
                    .await
            }
            Self::WebSocket(client) => {
                client
                    .driver
                    .readiness_groups(stream, topic, partitions, on_primary)
                    .await
            }
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Iggy(client) => {
                Box::pin(
                    client
                        .client
                        .read()
                        .await
                        .readiness_groups_of(stream, topic, partitions, on_primary),
                )
                .await
            }
        }
    }

    pub(crate) async fn deferred_poll_partitions(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        group: &Identifier,
    ) -> Result<(AssignmentVersion, Vec<u32>), IggyError> {
        match self {
            Self::Tcp(client) => group_assignment(client, stream, topic, group).await,
            Self::Quic(client) => group_assignment(client, stream, topic, group).await,
            Self::WebSocket(client) => group_assignment(client, stream, topic, group).await,
            Self::Http(_) => Err(IggyError::FeatureUnavailable),
            Self::Iggy(client) => {
                Box::pin(
                    client
                        .client
                        .read()
                        .await
                        .deferred_poll_partitions(stream, topic, group),
                )
                .await
            }
        }
    }
}

#[async_trait]
impl AsyncDrop for ClientWrapper {
    async fn async_drop(&mut self) {
        // A drop has no caller to report a failed logout to.
        let _: Option<()> = UserClient::logout_user(self).await.ok();
    }
}

async fn topic_incarnations(
    driver: &OperationDriver,
    names: Vec<Destination>,
) -> Vec<NamedIdentity> {
    let deadline = binary_operation_deadline();
    stream::iter(names)
        .map(|name| async move {
            let incarnation = driver
                .topic_incarnation(&name.stream, &name.topic, deadline)
                .await;
            (
                name,
                incarnation.map(|known| known.map(TopicIdentity::Incarnation)),
            )
        })
        .buffer_unordered(IDENTITY_LOOKUPS_IN_FLIGHT)
        .collect()
        .await
}

/// Reads each stream once, whose details list all its topics.
async fn topic_numbers(client: &HttpClient, destinations: Vec<Destination>) -> Vec<NamedIdentity> {
    let mut by_stream: HashMap<Arc<Identifier>, Vec<Destination>> = HashMap::new();
    for destination in destinations {
        by_stream
            .entry(Arc::clone(&destination.stream))
            .or_default()
            .push(destination);
    }
    stream::iter(by_stream)
        .map(|(stream, names)| async move {
            match client.get_stream(&stream).await {
                Ok(details) => {
                    let topics = details.map(StreamTopics::from);
                    names
                        .into_iter()
                        .map(|name| {
                            let identity =
                                topics.as_ref().and_then(|topics| topics.find(&name.topic));
                            (name, Ok(identity))
                        })
                        .collect()
                }
                Err(error) => names
                    .into_iter()
                    .map(|name| (name, Err(error.clone())))
                    .collect::<Vec<_>>(),
            }
        })
        .buffer_unordered(IDENTITY_LOOKUPS_IN_FLIGHT)
        .concat()
        .await
}

/// The topics of one stream.
struct StreamTopics {
    stream: u32,
    ids: HashSet<u32>,
    by_name: HashMap<String, u32>,
}

impl From<StreamDetails> for StreamTopics {
    fn from(details: StreamDetails) -> Self {
        Self {
            stream: details.id,
            ids: details.topics.iter().map(|topic| topic.id).collect(),
            by_name: details
                .topics
                .into_iter()
                .map(|topic| (topic.name, topic.id))
                .collect(),
        }
    }
}

impl StreamTopics {
    /// The topic that a request path with `topic` in it means. A number there is always an id.
    fn find(&self, topic: &Identifier) -> Option<TopicIdentity> {
        let segment = topic.as_cow_str();
        let id = segment.parse().map_or_else(
            |_| self.by_name.get(segment.as_ref()),
            |id| self.ids.get(&id),
        )?;
        Some(TopicIdentity::Numbers {
            stream: self.stream,
            topic: *id,
        })
    }
}

/// Syncs the assignment, then reads it.
async fn group_assignment<B: BinaryClient>(
    client: &B,
    stream: &Identifier,
    topic: &Identifier,
    group: &Identifier,
) -> Result<(AssignmentVersion, Vec<u32>), IggyError> {
    sync_group_assignment(client, stream, topic, group).await?;
    let state = client.consumer_group_state();
    let key = group_cache_key(stream, topic, group);
    if !state.is_registered(&key) {
        return Err(IggyError::ConsumerGroupMemberNotFound(
            0,
            group.clone(),
            topic.clone(),
        ));
    }
    Ok(state.assignment_snapshot(&key))
}
