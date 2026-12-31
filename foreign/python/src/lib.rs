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

//! Python bindings for the Apache Iggy client.

/// Python client, SDK exception types, and type stub metadata.
pub mod client;
mod client_info;
mod cluster;
mod config;
mod consumer;
mod durability;
mod duration;
mod event_loop;
mod geo_consumer;
mod identifier;
mod metadata_changes;
mod options;
mod page;
mod partitioning;
mod permissions;
mod poll_options;
mod producer;
mod reader;
mod receive_message;
mod resource_options;
mod send_message;
mod shutdown;
mod snapshot;
mod stats;
mod stream;
mod topic;
mod user;
mod user_headers;

use client::{
    ConnectionInfo, GeoReadError, IggyClient, OptionError, PendingOperationError, PyIggyError,
    ReadError,
};
use client_info::{ClientInfo, ClientInfoDetails, ConsumerGroupInfo};
use cluster::{
    ClusterActivationBlocker, ClusterActivationBlockerReason, ClusterActivationStatus,
    ClusterCommittedRole, ClusterGroupActivation, ClusterGroupMovePhase, ClusterGroupMovement,
    ClusterGroupProgress, ClusterIdentity, ClusterMember, ClusterMemberIntent, ClusterMembers,
    ClusterMetadata, ClusterMetadataTransition, ClusterMutation, ClusterNode, ClusterNodeEndpoint,
    ClusterNodeRole, ClusterNodeStatus, ClusterNodeStop, ClusterObservation, ClusterObserverRole,
    ClusterOperation, ClusterOperationBlocker, ClusterOperationChoice, ClusterOperationKind,
    ClusterOperationSelector, ClusterOperationState, ClusterPlacementPhase, ClusterPlacementStatus,
    ClusterReachability, ClusterStoreBlocker, JoinGrantSecret, JoinGrantVerifier,
    MemberObservation, PartitionStoreBlocker, TransportEndpoints, generate_cluster_request_id,
};
use config::{
    AutoLogin, HttpConfig, PendingOperationsConfig, QuicConfig, QuicReconnectionConfig, TcpConfig,
    TcpReconnectionConfig, WebSocketConfig, WebSocketFramingConfig, WebSocketReconnectionConfig,
};
use consumer::{
    Consumer, ConsumerGroup, ConsumerGroupDetails, ConsumerGroupMember, ConsumerOffsetInfo,
    IggyConsumer, ReceiveMessageIterator,
};
use geo_consumer::{
    GeoOrigin, GeoReceivedMessage, GeoReceivedMessageIterator, GeoSources, IggyGeoConsumer,
};
use metadata_changes::{
    MetadataChangeCursor, MetadataChangeGroup, MetadataChangeKind, MetadataChangePhase,
    MetadataChangeRecord, MetadataChangeStart, MetadataChangeStatus, MetadataChanges,
    MetadataConsumerGroupCreated, MetadataConsumerGroupDeleted, MetadataConsumerGroupItem,
    MetadataCurrentItem, MetadataCurrentPageToken, MetadataMemberItem, MetadataMemberJoined,
    MetadataMemberLeft, MetadataMemberLeftReason, MetadataPartitionHandedOver,
    MetadataPartitionsChanged, MetadataPartitionsItem, MetadataPermissionsUpdatedReason,
    MetadataSession, MetadataSessionClosed, MetadataSessionClosedReason, MetadataStreamChange,
    MetadataStreamDeleted, MetadataTokenChange, MetadataTokenDeleted, MetadataTokenDeletedReason,
    MetadataTopicChange, MetadataTopicDeleted, MetadataTopicItem, MetadataUnknownChange,
    MetadataUnknownItem, MetadataUserChange, MetadataUserIdentity, MetadataUserPermissionsUpdated,
};
use options::OptionSpec;
use page::{ConsumerGroupsPage, PageOrder, PartitionsPage, StreamsPage, TopicsPage, UsersPage};
use partitioning::Partitioning;
use permissions::{GlobalPermissions, Permissions, StreamPermissions, TopicPermissions};
use poll_options::{AutoCommit, CommitAfter, CommitEvery, CommitPolicy, PollOptions};
use producer::{
    BackgroundProducerConfig, BackpressureMode, DirectProducerConfig, IggyProducer,
    ProducerSendError, ProducerSharding,
};
use pyo3::prelude::*;
use reader::PartitionReader;
use receive_message::{
    Checkpoint, PartitionContext, PolledMessages, PollingStrategy, ReceiveMessage,
};
use resource_options::{
    GeoMode, OptionKey, PartitionResizePolicy, StreamOptions, TopicOptions, TopicType, UserOptions,
    encryption_key_fingerprint,
};
use send_message::{SendMessage, SendMessagesConfirmation, SendMessagesResponse};
use snapshot::{SnapshotCompression, SystemSnapshotType};
use stats::{CacheMetrics, CacheMetricsKey, Stats};
use stream::{Stream, StreamDetails};
use topic::{IggyExpiry, MaxTopicSize, Partition, Topic, TopicDetails};
use user::{
    IdentityInfo, PersonalAccessTokenInfo, TokenInfo, UserInfo, UserInfoDetails, UserStatus,
};
use user_headers::{HeaderKey, HeaderValue, UserHeaders};

/// Python client for Apache Iggy, the persistent message streaming platform.
#[pymodule]
fn apache_iggy(py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    event_loop::register_exit_gate(m)?;
    durability::Durability::register(py, m)?;
    m.add_class::<SendMessage>()?;
    m.add_class::<SendMessagesResponse>()?;
    m.add_class::<SendMessagesConfirmation>()?;
    m.add_class::<ReceiveMessage>()?;
    m.add_class::<PartitionContext>()?;
    m.add_class::<Checkpoint>()?;
    m.add_class::<PolledMessages>()?;
    m.add_class::<PollOptions>()?;
    m.add_class::<CommitPolicy>()?;
    m.add_class::<AutoCommit>()?;
    m.add_class::<CommitEvery>()?;
    m.add_class::<CommitAfter>()?;
    m.add_class::<IggyClient>()?;
    m.add_class::<ConnectionInfo>()?;
    m.add_class::<PyIggyError>()?;
    m.add_class::<PendingOperationError>()?;
    m.add_class::<OptionError>()?;
    m.add_class::<ReadError>()?;
    m.add_class::<GeoReadError>()?;
    m.add_class::<IggyProducer>()?;
    m.add_class::<ProducerSendError>()?;
    m.add_class::<DirectProducerConfig>()?;
    m.add_class::<BackgroundProducerConfig>()?;
    m.add_class::<ProducerSharding>()?;
    m.add_class::<BackpressureMode>()?;
    m.add_class::<AutoLogin>()?;
    m.add_class::<PendingOperationsConfig>()?;
    m.add_class::<TcpConfig>()?;
    m.add_class::<TcpReconnectionConfig>()?;
    m.add_class::<QuicConfig>()?;
    m.add_class::<QuicReconnectionConfig>()?;
    m.add_class::<HttpConfig>()?;
    m.add_class::<WebSocketConfig>()?;
    m.add_class::<WebSocketReconnectionConfig>()?;
    m.add_class::<WebSocketFramingConfig>()?;
    m.add_class::<StreamDetails>()?;
    m.add_class::<Stream>()?;
    m.add_class::<Stats>()?;
    m.add_class::<CacheMetrics>()?;
    m.add_class::<CacheMetricsKey>()?;
    m.add_class::<Topic>()?;
    m.add_class::<TopicDetails>()?;
    m.add_class::<IggyExpiry>()?;
    m.add_class::<MaxTopicSize>()?;
    m.add_class::<OptionSpec>()?;
    m.add_class::<OptionKey>()?;
    m.add_class::<StreamOptions>()?;
    m.add_class::<TopicOptions>()?;
    m.add_class::<UserOptions>()?;
    m.add_class::<PartitionResizePolicy>()?;
    m.add_class::<TopicType>()?;
    m.add_class::<GeoMode>()?;
    m.add_function(wrap_pyfunction!(encryption_key_fingerprint, m)?)?;
    m.add_class::<Partitioning>()?;
    m.add_class::<Partition>()?;
    m.add_class::<Consumer>()?;
    m.add_class::<ConsumerOffsetInfo>()?;
    m.add_class::<ConsumerGroup>()?;
    m.add_class::<ConsumerGroupDetails>()?;
    m.add_class::<ConsumerGroupMember>()?;
    m.add_class::<PollingStrategy>()?;
    m.add_class::<PartitionReader>()?;
    m.add_class::<IggyConsumer>()?;
    m.add_class::<ReceiveMessageIterator>()?;
    m.add_class::<GeoSources>()?;
    m.add_class::<GeoOrigin>()?;
    m.add_class::<GeoReceivedMessage>()?;
    m.add_class::<IggyGeoConsumer>()?;
    m.add_class::<GeoReceivedMessageIterator>()?;
    m.add_class::<IdentityInfo>()?;
    m.add_class::<TokenInfo>()?;
    m.add_class::<UserStatus>()?;
    m.add_class::<UserInfo>()?;
    m.add_class::<UserInfoDetails>()?;
    m.add_class::<PersonalAccessTokenInfo>()?;
    m.add_class::<UserHeaders>()?;
    m.add_class::<HeaderKey>()?;
    m.add_class::<HeaderValue>()?;
    m.add_class::<Permissions>()?;
    m.add_class::<GlobalPermissions>()?;
    m.add_class::<StreamPermissions>()?;
    m.add_class::<TopicPermissions>()?;
    m.add_class::<SnapshotCompression>()?;
    m.add_class::<SystemSnapshotType>()?;
    m.add_class::<PageOrder>()?;
    m.add_class::<StreamsPage>()?;
    m.add_class::<TopicsPage>()?;
    m.add_class::<PartitionsPage>()?;
    m.add_class::<ConsumerGroupsPage>()?;
    m.add_class::<UsersPage>()?;
    register_metadata(m)?;
    register_cluster(m)?;
    m.add_class::<ClientInfo>()?;
    m.add_class::<ClientInfoDetails>()?;
    m.add_class::<ConsumerGroupInfo>()?;
    Ok(())
}

fn register_metadata(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<MetadataChanges>()?;
    m.add_class::<MetadataChangeRecord>()?;
    m.add_class::<MetadataCurrentItem>()?;
    m.add_class::<MetadataChangeCursor>()?;
    m.add_class::<MetadataCurrentPageToken>()?;
    m.add_class::<MetadataChangeStart>()?;
    m.add_class::<MetadataChangeGroup>()?;
    m.add_class::<MetadataChangeKind>()?;
    m.add_class::<MetadataChangeStatus>()?;
    m.add_class::<MetadataChangePhase>()?;
    m.add_class::<MetadataMemberLeftReason>()?;
    m.add_class::<MetadataTokenDeletedReason>()?;
    m.add_class::<MetadataSessionClosedReason>()?;
    m.add_class::<MetadataPermissionsUpdatedReason>()?;
    m.add_class::<MetadataStreamChange>()?;
    m.add_class::<MetadataStreamDeleted>()?;
    m.add_class::<MetadataTopicChange>()?;
    m.add_class::<MetadataTopicItem>()?;
    m.add_class::<MetadataTopicDeleted>()?;
    m.add_class::<MetadataPartitionsChanged>()?;
    m.add_class::<MetadataPartitionsItem>()?;
    m.add_class::<MetadataConsumerGroupCreated>()?;
    m.add_class::<MetadataConsumerGroupDeleted>()?;
    m.add_class::<MetadataConsumerGroupItem>()?;
    m.add_class::<MetadataMemberJoined>()?;
    m.add_class::<MetadataMemberLeft>()?;
    m.add_class::<MetadataPartitionHandedOver>()?;
    m.add_class::<MetadataMemberItem>()?;
    m.add_class::<MetadataUserChange>()?;
    m.add_class::<MetadataUserIdentity>()?;
    m.add_class::<MetadataUserPermissionsUpdated>()?;
    m.add_class::<MetadataTokenChange>()?;
    m.add_class::<MetadataTokenDeleted>()?;
    m.add_class::<MetadataSession>()?;
    m.add_class::<MetadataSessionClosed>()?;
    m.add_class::<MetadataUnknownChange>()?;
    m.add_class::<MetadataUnknownItem>()?;
    Ok(())
}

fn register_cluster(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<TransportEndpoints>()?;
    m.add_class::<ClusterNodeRole>()?;
    m.add_class::<ClusterNodeStatus>()?;
    m.add_class::<ClusterNode>()?;
    m.add_class::<ClusterMetadata>()?;
    m.add_class::<ClusterIdentity>()?;
    m.add_class::<ClusterObserverRole>()?;
    m.add_class::<ClusterMemberIntent>()?;
    m.add_class::<ClusterCommittedRole>()?;
    m.add_class::<ClusterReachability>()?;
    m.add_class::<ClusterObservation>()?;
    m.add_class::<ClusterNodeEndpoint>()?;
    m.add_class::<MemberObservation>()?;
    m.add_class::<ClusterMember>()?;
    m.add_class::<ClusterMembers>()?;
    m.add_class::<ClusterOperationSelector>()?;
    m.add_class::<ClusterOperationKind>()?;
    m.add_class::<ClusterOperationState>()?;
    m.add_class::<ClusterPlacementPhase>()?;
    m.add_class::<ClusterGroupMovePhase>()?;
    m.add_class::<ClusterOperationChoice>()?;
    m.add_class::<ClusterOperationBlocker>()?;
    m.add_class::<ClusterActivationBlockerReason>()?;
    m.add_class::<ClusterActivationBlocker>()?;
    m.add_class::<ClusterActivationStatus>()?;
    m.add_class::<ClusterGroupActivation>()?;
    m.add_class::<PartitionStoreBlocker>()?;
    m.add_class::<ClusterStoreBlocker>()?;
    m.add_class::<ClusterGroupMovement>()?;
    m.add_class::<ClusterGroupProgress>()?;
    m.add_class::<ClusterNodeStop>()?;
    m.add_class::<ClusterPlacementStatus>()?;
    m.add_class::<ClusterMetadataTransition>()?;
    m.add_class::<ClusterOperation>()?;
    m.add_class::<ClusterMutation>()?;
    m.add_class::<JoinGrantSecret>()?;
    m.add_class::<JoinGrantVerifier>()?;
    m.add_function(wrap_pyfunction!(generate_cluster_request_id, m)?)?;
    Ok(())
}
