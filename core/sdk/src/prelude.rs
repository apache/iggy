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

//! Prelude module for the Iggy SDK.
//!
//! This module re-exports the most common types, traits, and functions
//! from the Iggy SDK to make them easier to import and use.
//!
//! # Examples
//!
//! ```
//! use iggy::prelude::*;
//! ```

pub use crate::client_provider;
pub use crate::client_provider::ClientProviderConfig;
pub use crate::client_wrappers::client_wrapper::ClientWrapper;
pub use crate::client_wrappers::connection_info::ConnectionInfo;
pub use crate::clients::client::{IggyClient, ReplayError};
pub use crate::clients::client_builder::IggyClientBuilder;
pub use crate::clients::consumer::{IggyConsumer, IggyConsumerState, ReceivedMessage};
pub use crate::clients::consumer_builder::IggyConsumerBuilder;
#[doc(hidden)]
pub use crate::clients::geo_consumer::GeoWaitHandle;
pub use crate::clients::geo_consumer::{
    GeoOrigin, GeoRead, GeoReadError, GeoReceivedMessage, GeoSources, IggyGeoConsumer,
};
pub use crate::clients::geo_consumer_builder::IggyGeoConsumerBuilder;
pub use crate::clients::producer::IggyProducer;
pub use crate::clients::producer_builder::IggyProducerBuilder;
pub use crate::clients::producer_config::{BackgroundConfig, DirectConfig};
pub use crate::clients::producer_sharding::{BalancedSharding, OrderedSharding, Sharding};
#[doc(hidden)]
pub use crate::clients::reader::PartitionReaderState;
pub use crate::clients::reader::{PartitionReader, ReadError};
pub use crate::clients::reader_builder::ReaderBuilder;
pub use crate::consumer_ext::IggyConsumerMessageExt;
pub use crate::http::http_client::HttpClient;
pub use crate::quic::quic_client::QuicClient;
pub use crate::stream_builder::IggyConsumerConfig;
pub use crate::stream_builder::IggyStreamConsumer;
pub use crate::stream_builder::{IggyProducerConfig, IggyStreamProducer};
pub use crate::stream_builder::{IggyStream, IggyStreamConfig};
pub use crate::tcp::tcp_client::TcpClient;
pub use crate::websocket::websocket_client::WebSocketClient;
#[expect(deprecated, reason = "retain the original request name in the prelude")]
pub use iggy_common::CancelClusterAdmission;
#[doc(hidden)]
pub use iggy_common::parse_hex_u128;
pub use iggy_common::{
    ActivateRelease, AdmitClusterNode, AdvertisedAddress, AdvertisedAddressError,
    CancelClusterOperation, ClusterActivationBlocker, ClusterActivationBlockerReason,
    ClusterActivationStatus, ClusterCommittedRole, ClusterGroupActivation, ClusterGroupMovePhase,
    ClusterGroupMovement, ClusterGroupProgress, ClusterIdentity, ClusterMember,
    ClusterMemberIntent, ClusterMembers, ClusterMetadataQuorum, ClusterMetadataTransition,
    ClusterMutation, ClusterNodeEndpoint, ClusterNodeId, ClusterNodeStop, ClusterObservation,
    ClusterObserverRole, ClusterOperation, ClusterOperationBlocker, ClusterOperationChoice,
    ClusterOperationKind, ClusterOperationSelector, ClusterOperationState, ClusterPlacementPhase,
    ClusterPlacementStatus, ClusterReachability, ClusterRequestId, ClusterStoreBlocker,
    EvacuateClusterNode, JoinGrantSecret, JoinGrantVerifier, MAX_ADMISSION_TTL_US,
    MaintainClusterNode, MemberObservation, MoveClusterPartition, PartitionStoreBlocker,
    PromoteMetadataVoters, RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode,
    ReplicaEndpoint, ReplicaEndpointError, StorageIncarnation,
};
pub use iggy_common::{
    Aes256GcmEncryptor, Args, ArgsOptional, AutoCommit, AutoLogin, BatchProducer, CacheMetrics,
    CacheMetricsKey, Checkpoint, ClientError, ClientInfo, ClientInfoDetails, ClusterMetadata,
    ClusterNode, ClusterNodeRole, ClusterNodeStatus, CommitAfter, CommitEvery, CommitPolicy,
    CompressionAlgorithm, Consumer, ConsumerGroup, ConsumerGroupAssignment, ConsumerGroupDetails,
    ConsumerGroupInfo, ConsumerGroupMember, ConsumerKind, Credentials, Durability, EncryptorKind,
    GeoMode, GeoTopicDurations, GlobalPermissions, HeaderField, HeaderFieldMarker, HeaderKey,
    HeaderKind, HeaderValue, HttpClientConfig, HttpClientConfigBuilder, HttpMethod, IdKind,
    Identifier, IdentityInfo, IggyByteSize, IggyDuration, IggyError, IggyExpiry, IggyIndexView,
    IggyMessage, IggyMessageHeader, IggyMessageHeaderView, IggyMessageView,
    IggyMessageViewIterator, IggyTimestamp, MaxTopicSize, NonZeroDurationError,
    NonZeroIggyDuration, OptionKey, OptionSpec, OptionValue, OptionsScope, Partition,
    PartitionContext, PartitionResizePolicy, Partitioner, Partitioning, PendingOperationsConfig,
    Permissions, PersonalAccessTokenExpiry, PollMessages, PollOptions, PolledMessages, PollingKind,
    PollingStrategy, QuicClientConfig, QuicClientConfigBuilder, QuicClientReconnectionConfig,
    ResourceOptions, SendMessages, SendMessagesConfirmationResponse, SendMessagesResponse,
    Sizeable, SnapshotCompression, Stats, Stream, StreamCreateOptions, StreamDetails,
    StreamEncryptionKey, StreamEncryptionSource, StreamPermissions, StreamUpdateOptions,
    SystemSnapshotType, TcpClientConfig, TcpClientConfigBuilder, TcpClientReconnectionConfig,
    Topic, TopicCreateOptions, TopicDetails, TopicPermissions, TopicReadCache,
    TopicResolvedOptions, TopicType, TopicUpdateOptions, TransportEndpoints, TransportProtocol,
    UndecodedRecord, UserCreateOptions, UserId, UserInfo, UserInfoDetails, UserStatus,
    UserUpdateOptions, Validatable, WebSocketClientConfig, WebSocketClientConfigBuilder,
    WebSocketClientReconnectionConfig, WebSocketConfig, defaults, locking, topic_option_keys,
};
pub use iggy_common::{
    AttestMigration, BeginImport, BeginMigration, ClusterMigrationBlocker,
    ClusterMigrationBlockerReason, ClusterMigrationDecision, ClusterMigrationPhase,
    ClusterMigrationStatus, ClusterUid, DecideMigration, MigrationAttestation, MigrationDecision,
    MigrationDigest, MigrationId, MigrationOpening, MigrationSignature, OpenImport, PrepareImport,
    SealMigration,
};
pub use iggy_common::{
    Client, ClusterClient, ConsumerGroupClient, ConsumerOffsetClient, MessageClient,
    PartitionClient, PersonalAccessTokenClient, SegmentClient, StreamClient, SystemClient,
    TopicClient, UserClient,
};
pub use iggy_common::{
    DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT, NamedPageQuery, PAGE_CURSOR_PREFIX, Page, PageCursor,
    PageOrder, PageQuery,
};
pub use iggy_common::{
    DEFAULT_POLL_MAX_BYTES, IGGY_MESSAGE_CHECKSUM_OFFSET_RANGE, IGGY_MESSAGE_HEADER_SIZE,
    IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE, IGGY_MESSAGE_ID_OFFSET_RANGE,
    IGGY_MESSAGE_OFFSET_OFFSET_RANGE, IGGY_MESSAGE_ORIGIN_TIMESTAMP_OFFSET_RANGE,
    IGGY_MESSAGE_PAYLOAD_LENGTH_OFFSET_RANGE, IGGY_MESSAGE_TIMESTAMP_OFFSET_RANGE, INDEX_SIZE,
    MAX_DEFERRED_POLL_WAIT_US, MAX_PAYLOAD_SIZE, MAX_USER_HEADERS_SIZE,
    MIN_DEFERRED_POLL_MAX_BYTES, RESYNC_REQUIRED_PARTITION_SENTINEL, SEC_IN_MICRO,
    defaults::{DEFAULT_ROOT_PASSWORD, DEFAULT_ROOT_USER_ID, DEFAULT_ROOT_USERNAME},
};
pub use iggy_common::{
    MAX_METADATA_CHANGES_LIMIT, MetadataChange, MetadataChangeCursor, MetadataChangeGroup,
    MetadataChangeKind, MetadataChangePhase, MetadataChangeRecord, MetadataChangeStart,
    MetadataChangeStatus, MetadataChanges, MetadataChangesQuery, MetadataConsumerGroupCreated,
    MetadataConsumerGroupDeleted, MetadataConsumerGroupItem, MetadataCurrentItem,
    MetadataCurrentPageToken, MetadataMemberItem, MetadataMemberJoined, MetadataMemberLeft,
    MetadataMemberLeftReason, MetadataOptions, MetadataPartitionHandedOver,
    MetadataPartitionsChanged, MetadataPartitionsItem, MetadataPermissionsUpdatedReason,
    MetadataRawJson, MetadataSession, MetadataSessionClosed, MetadataSessionClosedReason,
    MetadataStreamChange, MetadataStreamDeleted, MetadataTokenChange, MetadataTokenDeleted,
    MetadataTokenDeletedReason, MetadataTopicChange, MetadataTopicDeleted, MetadataTopicItem,
    MetadataUserChange, MetadataUserIdentity, MetadataUserPermissionsUpdated,
};
