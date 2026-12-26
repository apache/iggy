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

//! PHP extension for the Apache Iggy client.

#![cfg_attr(
    debug_assertions,
    expect(
        missing_docs,
        reason = "ext-php-rs generates a public stub descriptor in debug builds"
    )
)]

mod client;
mod cluster;
mod consumer;
mod consumer_group;
mod durability;
mod error;
mod geo_consumer;
mod identifier;
mod message_iterator;
mod metadata_changes;
mod options;
mod page;
mod pending_poll;
mod permissions;
mod poll_options;
mod reader;
mod receive_message;
mod runtime;
mod send_message;
mod sensitive_parameters;
mod stream;
mod topic;
mod user;
mod user_header;

use ext_php_rs::prelude::*;

use crate::client::{IggyClient, PendingOperationsConfig};
use crate::cluster::{
    ClusterIdentity, ClusterMetadata, ClusterNode, ConnectionInfo, TransportEndpoints,
};
use crate::consumer::{ConsumerOffsetInfo, IggyConsumer};
use crate::consumer_group::{ConsumerGroup, ConsumerGroupDetails, ConsumerGroupMember};
use crate::error::{
    AuthenticationException, ConnectionException, GeoReadException, IggyException,
    NotFoundException, PendingOperationException, ReadException, TransientException,
};
use crate::geo_consumer::{
    GeoMessageIterator, GeoOrigin, GeoReceivedMessage, GeoSources, IggyGeoConsumer,
};
use crate::message_iterator::MessageIterator;
use crate::metadata_changes::{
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
use crate::options::{OptionSpec, OptionsScope, StreamOptionKey, TopicOptionKey};
use crate::page::{
    ConsumerGroupsPage, PageOrder, PartitionsPage, StreamsPage, TopicsPage, UsersPage,
};
use crate::pending_poll::PendingPoll;
use crate::poll_options::{AutoCommit, CommitAfter, CommitEvery, CommitPolicy, PollOptions};
use crate::reader::PartitionReader;
use crate::receive_message::{Checkpoint, PolledMessages, PollingStrategy, ReceiveMessage};
use crate::send_message::{SendMessage, SendMessagesConfirmation, SendMessagesResponse};
use crate::stream::{Stream, StreamDetails};
use crate::topic::{Partition, Topic, TopicDetails};
use crate::user::{IdentityInfo, UserInfo, UserInfoDetails};
use crate::user_header::UserHeader;

/// Registers the extension classes and request startup hook with PHP.
#[php_module]
pub fn get_module(module: ModuleBuilder) -> ModuleBuilder {
    module
        // PIE accepts the crate name (iggy_php), but rejects the package name's hyphen.
        .name(env!("CARGO_CRATE_NAME"))
        .request_startup_function(sensitive_parameters::mark_sensitive_parameters)
        .enumeration::<durability::Durability>()
        .enumeration::<StreamOptionKey>()
        .enumeration::<TopicOptionKey>()
        .enumeration::<OptionsScope>()
        .enumeration::<PageOrder>()
        .enumeration::<CommitAfter>()
        .enumeration::<GeoSources>()
        .class::<CommitPolicy>()
        .class::<AutoCommit>()
        .class::<CommitEvery>()
        .enumeration::<MetadataChangeGroup>()
        .enumeration::<MetadataChangeKind>()
        .enumeration::<MetadataChangeStatus>()
        .enumeration::<MetadataChangePhase>()
        .enumeration::<MetadataMemberLeftReason>()
        .enumeration::<MetadataTokenDeletedReason>()
        .enumeration::<MetadataSessionClosedReason>()
        .enumeration::<MetadataPermissionsUpdatedReason>()
        // Parent classes must be registered before subclasses because ext-php-rs resolves
        // the parent ClassEntry during child registration.
        .class::<IggyException>()
        .class::<ConnectionException>()
        .class::<AuthenticationException>()
        .class::<NotFoundException>()
        .class::<TransientException>()
        .class::<PendingOperationException>()
        .class::<ReadException>()
        .class::<GeoReadException>()
        .class::<PendingOperationsConfig>()
        .class::<IggyClient>()
        .class::<ConnectionInfo>()
        .class::<ClusterIdentity>()
        .class::<cluster::JoinGrantSecret>()
        .class::<cluster::ClusterNodeEndpoint>()
        .class::<cluster::ClusterObservation>()
        .class::<cluster::MemberObservation>()
        .class::<cluster::ClusterMember>()
        .class::<cluster::ClusterMemberPage>()
        .class::<cluster::ClusterMembers>()
        .class::<cluster::ClusterActivationBlocker>()
        .class::<cluster::ClusterActivationStatus>()
        .class::<cluster::ClusterNodeStop>()
        .class::<cluster::ClusterPlacementStatus>()
        .class::<cluster::ClusterMetadataTransition>()
        .class::<cluster::ClusterStoreBlocker>()
        .class::<cluster::ClusterGroupMovement>()
        .class::<cluster::ClusterGroupActivation>()
        .class::<cluster::ClusterGroupProgress>()
        .class::<cluster::ClusterGroupPage>()
        .class::<cluster::ClusterOperation>()
        .class::<cluster::ClusterMutation>()
        .class::<ClusterMetadata>()
        .class::<ClusterNode>()
        .class::<TransportEndpoints>()
        .class::<IggyConsumer>()
        .class::<ConsumerOffsetInfo>()
        .class::<MessageIterator>()
        .class::<IggyGeoConsumer>()
        .class::<GeoOrigin>()
        .class::<GeoReceivedMessage>()
        .class::<GeoMessageIterator>()
        .class::<PollOptions>()
        .class::<PollingStrategy>()
        .class::<Checkpoint>()
        .class::<ReceiveMessage>()
        .class::<PolledMessages>()
        .class::<PartitionReader>()
        .class::<PendingPoll>()
        .class::<UserHeader>()
        .class::<SendMessage>()
        .class::<SendMessagesConfirmation>()
        .class::<SendMessagesResponse>()
        .class::<StreamDetails>()
        .class::<TopicDetails>()
        .class::<Partition>()
        .class::<Stream>()
        .class::<Topic>()
        .class::<ConsumerGroup>()
        .class::<ConsumerGroupDetails>()
        .class::<ConsumerGroupMember>()
        .class::<IdentityInfo>()
        .class::<UserInfo>()
        .class::<UserInfoDetails>()
        .class::<StreamsPage>()
        .class::<TopicsPage>()
        .class::<PartitionsPage>()
        .class::<ConsumerGroupsPage>()
        .class::<UsersPage>()
        .class::<OptionSpec>()
        .class::<MetadataChanges>()
        .class::<MetadataChangeRecord>()
        .class::<MetadataCurrentItem>()
        .class::<MetadataChangeCursor>()
        .class::<MetadataCurrentPageToken>()
        .class::<MetadataChangeStart>()
        .class::<MetadataStreamChange>()
        .class::<MetadataStreamDeleted>()
        .class::<MetadataTopicChange>()
        .class::<MetadataTopicItem>()
        .class::<MetadataTopicDeleted>()
        .class::<MetadataPartitionsChanged>()
        .class::<MetadataPartitionsItem>()
        .class::<MetadataConsumerGroupCreated>()
        .class::<MetadataConsumerGroupDeleted>()
        .class::<MetadataConsumerGroupItem>()
        .class::<MetadataMemberJoined>()
        .class::<MetadataMemberLeft>()
        .class::<MetadataPartitionHandedOver>()
        .class::<MetadataMemberItem>()
        .class::<MetadataUserChange>()
        .class::<MetadataUserIdentity>()
        .class::<MetadataUserPermissionsUpdated>()
        .class::<MetadataTokenChange>()
        .class::<MetadataTokenDeleted>()
        .class::<MetadataSession>()
        .class::<MetadataSessionClosed>()
        .class::<MetadataUnknownChange>()
        .class::<MetadataUnknownItem>()
}
