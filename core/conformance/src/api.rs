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

//! The methods that test files call, with their arguments and result forms.
//!
//! A method name is the Rust SDK method name. The argument types reject
//! unknown fields, and the orchestrator checks the arguments of each call
//! before it sends the call, so a mistake in a test file never reaches an
//! agent. The result check decodes a result into its canonical type.

use crate::canonical::{
    ClientInfoDetailsResult, ClientInfoResult, ClusterMetadataResult, ConnectionInfoResult,
    ConsumerGroupResult, ConsumerGroupSummaryResult, ConsumerOffsetResult, IdentityResult,
    OptionSpecResult, PageResult, PartitionResult, PersonalAccessTokenResult, PolledMessagesResult,
    RawPersonalAccessTokenResult, RawResult, ReceivedMessageResult, SnapshotResult, StatsResult,
    StreamDetailsResult, StreamResult, TopicDetailsResult, TopicResult, UserDetailsResult,
    UserResult,
};
use crate::matcher;
use crate::protocol::EntityKind;
use crate::wire::{self, WireU64};
use iggy_common::{
    ClusterIdentity, ClusterMembers, ClusterMutation, ClusterOperation, HeaderKind, HeaderValue,
    MetadataChangeGroup, MetadataChanges, resource_options_json,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use strum::{EnumIter, EnumString, IntoStaticStr};

/// Arguments that do not decode into the argument type of their method.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ArgsError(#[from] serde_json::Error);

/// A result that is not the canonical form of its method.
#[derive(Debug, thiserror::Error)]
pub enum ResultError {
    #[error(transparent)]
    Decode(#[from] serde_json::Error),
    #[error("it encodes back as {0}")]
    RoundTrip(String),
}

/// A text argument that does not hold what its field needs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArgError {
    #[error("a message needs exactly one of payload and payload_hex")]
    Payload,
    #[error("{0:?} is not hex")]
    Hex(String),
    #[error("the message id {0:?} is not decimal text of a u128")]
    MessageId(String),
    #[error("{text:?} is not the text of a {kind:?} header")]
    HeaderText { kind: HeaderKind, text: String },
    #[error("the header key {0:?} comes twice")]
    DuplicateHeader(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumString, IntoStaticStr, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Method {
    Connect,
    Disconnect,
    Ping,
    LoginUser,
    LogoutUser,
    GetStream,
    GetStreams,
    GetStreamsPage,
    CreateStream,
    UpdateStream,
    DeleteStream,
    GetTopic,
    GetTopics,
    GetTopicsPage,
    CreateTopic,
    UpdateTopic,
    DeleteTopic,
    CreatePartitions,
    DeletePartitions,
    DeleteSegments,
    GetPartitionsPage,
    SendMessages,
    PollMessages,
    CreateConsumerGroup,
    GetConsumerGroup,
    DeleteConsumerGroup,
    StoreConsumerOffset,
    GetConsumerOffset,
    DeleteConsumerOffset,
    StoreConsumerPosition,
    DeleteConsumerPosition,
    GetConsumerGroups,
    GetConsumerGroupsPage,
    JoinConsumerGroup,
    LeaveConsumerGroup,
    BuildReader,
    BuildConsumer,
    ResolveOperation,
    AbandonOperation,
    SendBinaryRequest,
    SendBinaryRequestToReplica,
    DescribeOptions,
    GetMe,
    GetClient,
    GetClients,
    GetStats,
    Snapshot,
    CreateUser,
    GetUser,
    UpdateUser,
    DeleteUser,
    GetUsers,
    GetUsersPage,
    UpdatePermissions,
    ChangePassword,
    GetPersonalAccessTokens,
    CreatePersonalAccessToken,
    DeletePersonalAccessToken,
    LoginWithPersonalAccessToken,
    GetMetadataChanges,
    GetConnectionInfo,
    GetClusterMetadata,
    GetClusterIdentity,
    RetireGeoOrigin,
    GetClusterMembersPage,
    GetClusterOperation,
    AdmitClusterNode,
    CancelClusterOperation,
    MoveClusterPartition,
    EvacuateClusterNode,
    RedistributeClusterNodes,
    ReplaceClusterNode,
    MaintainClusterNode,
    PromoteMetadataVoters,
    RemoveMetadataVoter,
    ActivateRelease,
    /// The next batch of a reader, or the next message of a consumer.
    Next,
}

impl Method {
    #[must_use]
    pub fn name(self) -> &'static str {
        self.into()
    }

    /// The entity kinds that have the method.
    #[must_use]
    pub const fn targets(self) -> &'static [EntityKind] {
        match self {
            Self::Next => &[EntityKind::Reader, EntityKind::Consumer],
            Self::Connect
            | Self::Disconnect
            | Self::Ping
            | Self::LoginUser
            | Self::LogoutUser
            | Self::GetStream
            | Self::GetStreams
            | Self::CreateStream
            | Self::UpdateStream
            | Self::DeleteStream
            | Self::GetTopic
            | Self::GetTopics
            | Self::CreateTopic
            | Self::UpdateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::SendMessages
            | Self::PollMessages
            | Self::CreateConsumerGroup
            | Self::GetConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::StoreConsumerOffset
            | Self::GetConsumerOffset
            | Self::DeleteConsumerOffset
            | Self::StoreConsumerPosition
            | Self::DeleteConsumerPosition
            | Self::GetStreamsPage
            | Self::GetTopicsPage
            | Self::GetConsumerGroupsPage
            | Self::GetUsersPage
            | Self::GetPartitionsPage
            | Self::GetConsumerGroups
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::BuildReader
            | Self::BuildConsumer
            | Self::ResolveOperation
            | Self::AbandonOperation
            | Self::SendBinaryRequest
            | Self::SendBinaryRequestToReplica
            | Self::DescribeOptions
            | Self::GetMe
            | Self::GetClient
            | Self::GetClients
            | Self::GetStats
            | Self::Snapshot
            | Self::RetireGeoOrigin
            | Self::CreateUser
            | Self::GetUser
            | Self::UpdateUser
            | Self::DeleteUser
            | Self::GetUsers
            | Self::UpdatePermissions
            | Self::ChangePassword
            | Self::GetPersonalAccessTokens
            | Self::CreatePersonalAccessToken
            | Self::DeletePersonalAccessToken
            | Self::LoginWithPersonalAccessToken
            | Self::GetMetadataChanges
            | Self::GetConnectionInfo
            | Self::GetClusterMetadata
            | Self::GetClusterIdentity
            | Self::GetClusterMembersPage
            | Self::GetClusterOperation
            | Self::AdmitClusterNode
            | Self::CancelClusterOperation
            | Self::MoveClusterPartition
            | Self::EvacuateClusterNode
            | Self::RedistributeClusterNodes
            | Self::ReplaceClusterNode
            | Self::MaintainClusterNode
            | Self::PromoteMetadataVoters
            | Self::RemoveMetadataVoter
            | Self::ActivateRelease => &[EntityKind::Client],
        }
    }

    /// The kind of entity that the call creates, kept under `save_result_as`.
    #[must_use]
    pub const fn creates(self) -> Option<EntityKind> {
        match self {
            Self::BuildReader => Some(EntityKind::Reader),
            Self::BuildConsumer => Some(EntityKind::Consumer),
            Self::Connect
            | Self::Disconnect
            | Self::Ping
            | Self::LoginUser
            | Self::LogoutUser
            | Self::GetStream
            | Self::GetStreams
            | Self::CreateStream
            | Self::UpdateStream
            | Self::DeleteStream
            | Self::GetTopic
            | Self::GetTopics
            | Self::CreateTopic
            | Self::UpdateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::SendMessages
            | Self::PollMessages
            | Self::CreateConsumerGroup
            | Self::GetConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::StoreConsumerOffset
            | Self::GetConsumerOffset
            | Self::DeleteConsumerOffset
            | Self::StoreConsumerPosition
            | Self::DeleteConsumerPosition
            | Self::GetStreamsPage
            | Self::GetTopicsPage
            | Self::GetConsumerGroupsPage
            | Self::GetUsersPage
            | Self::GetPartitionsPage
            | Self::GetConsumerGroups
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::ResolveOperation
            | Self::AbandonOperation
            | Self::SendBinaryRequest
            | Self::SendBinaryRequestToReplica
            | Self::DescribeOptions
            | Self::GetMe
            | Self::GetClient
            | Self::GetClients
            | Self::GetStats
            | Self::Snapshot
            | Self::RetireGeoOrigin
            | Self::CreateUser
            | Self::GetUser
            | Self::UpdateUser
            | Self::DeleteUser
            | Self::GetUsers
            | Self::UpdatePermissions
            | Self::ChangePassword
            | Self::GetPersonalAccessTokens
            | Self::CreatePersonalAccessToken
            | Self::DeletePersonalAccessToken
            | Self::LoginWithPersonalAccessToken
            | Self::GetMetadataChanges
            | Self::GetConnectionInfo
            | Self::GetClusterMetadata
            | Self::GetClusterIdentity
            | Self::GetClusterMembersPage
            | Self::GetClusterOperation
            | Self::AdmitClusterNode
            | Self::CancelClusterOperation
            | Self::MoveClusterPartition
            | Self::EvacuateClusterNode
            | Self::RedistributeClusterNodes
            | Self::ReplaceClusterNode
            | Self::MaintainClusterNode
            | Self::PromoteMetadataVoters
            | Self::RemoveMetadataVoter
            | Self::ActivateRelease
            | Self::Next => None,
        }
    }

    /// The agent capability that a call of the method on `kind` needs.
    #[must_use]
    pub fn capability(self, kind: EntityKind) -> Option<&'static str> {
        match self {
            Self::BuildConsumer => Some("consumer"),
            Self::Next if kind == EntityKind::Consumer => Some("consumer"),
            Self::BuildReader | Self::Next => Some("reader"),
            Self::ResolveOperation => Some("resolve_operation"),
            Self::AbandonOperation => Some("abandon_operation"),
            Self::SendBinaryRequest => Some("raw_command"),
            Self::SendBinaryRequestToReplica => Some("raw_command_replica"),
            Self::DescribeOptions => Some("describe_options"),
            Self::GetMetadataChanges => Some("metadata_changes"),
            Self::GetConnectionInfo => Some("connection_info"),
            Self::GetClusterMetadata => Some("cluster_metadata"),
            Self::GetClusterIdentity
            | Self::GetClusterMembersPage
            | Self::GetClusterOperation
            | Self::AdmitClusterNode
            | Self::CancelClusterOperation
            | Self::MoveClusterPartition
            | Self::EvacuateClusterNode
            | Self::RedistributeClusterNodes
            | Self::ReplaceClusterNode
            | Self::MaintainClusterNode
            | Self::PromoteMetadataVoters
            | Self::RemoveMetadataVoter
            | Self::ActivateRelease => Some("cluster_scaling"),
            Self::Connect
            | Self::Disconnect
            | Self::Ping
            | Self::LoginUser
            | Self::LogoutUser
            | Self::GetStream
            | Self::GetStreams
            | Self::CreateStream
            | Self::UpdateStream
            | Self::DeleteStream
            | Self::GetTopic
            | Self::GetTopics
            | Self::CreateTopic
            | Self::UpdateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::SendMessages
            | Self::PollMessages
            | Self::CreateConsumerGroup
            | Self::GetConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::StoreConsumerOffset
            | Self::GetConsumerOffset
            | Self::DeleteConsumerOffset
            | Self::StoreConsumerPosition
            | Self::DeleteConsumerPosition
            | Self::GetStreamsPage
            | Self::GetTopicsPage
            | Self::GetConsumerGroupsPage
            | Self::GetUsersPage
            | Self::GetPartitionsPage
            | Self::GetConsumerGroups
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::CreateUser
            | Self::GetUser
            | Self::UpdateUser
            | Self::DeleteUser
            | Self::GetMe
            | Self::GetClient
            | Self::GetClients
            | Self::GetStats
            | Self::Snapshot
            | Self::RetireGeoOrigin
            | Self::GetUsers
            | Self::UpdatePermissions
            | Self::ChangePassword
            | Self::GetPersonalAccessTokens
            | Self::CreatePersonalAccessToken
            | Self::DeletePersonalAccessToken
            | Self::LoginWithPersonalAccessToken => None,
        }
    }

    /// Decodes the arguments into the method's argument type.
    ///
    /// # Errors
    ///
    /// Returns the decode error, which names the field.
    pub fn check_args(self, args: &Value) -> Result<(), ArgsError> {
        match self {
            Self::Connect
            | Self::Disconnect
            | Self::Ping
            | Self::LogoutUser
            | Self::GetStreams
            | Self::GetConnectionInfo
            | Self::GetClusterMetadata
            | Self::GetClusterIdentity
            | Self::GetMe
            | Self::GetClients
            | Self::GetStats
            | Self::GetUsers
            | Self::GetPersonalAccessTokens => decode_args::<NoArgs>(args),
            Self::GetClusterMembersPage => decode_args::<PageQueryArgs>(args),
            Self::GetClusterOperation => decode_args::<GetClusterOperationArgs>(args),
            Self::AdmitClusterNode => decode_args::<AdmitClusterNodeArgs>(args),
            Self::CancelClusterOperation => decode_args::<CancelClusterOperationArgs>(args),
            Self::MoveClusterPartition => decode_args::<MoveClusterPartitionArgs>(args),
            Self::EvacuateClusterNode => decode_args::<EvacuateClusterNodeArgs>(args),
            Self::RedistributeClusterNodes => decode_args::<RedistributeClusterNodesArgs>(args),
            Self::ReplaceClusterNode => decode_args::<ReplaceClusterNodeArgs>(args),
            Self::MaintainClusterNode => decode_args::<MaintainClusterNodeArgs>(args),
            Self::PromoteMetadataVoters => decode_args::<PromoteMetadataVotersArgs>(args),
            Self::RemoveMetadataVoter => decode_args::<RemoveMetadataVoterArgs>(args),
            Self::ActivateRelease => decode_args::<ActivateReleaseArgs>(args),
            Self::BuildConsumer => decode_args::<BuildConsumerArgs>(args),
            Self::SendBinaryRequest => decode_args::<BinaryRequestArgs>(args),
            Self::SendBinaryRequestToReplica => decode_args::<BinaryRequestToReplicaArgs>(args),
            Self::DescribeOptions => decode_args::<DescribeOptionsArgs>(args),
            Self::GetClient => decode_args::<ClientArgs>(args),
            Self::Snapshot => decode_args::<SnapshotArgs>(args),
            Self::RetireGeoOrigin => decode_args::<RetireGeoOriginArgs>(args),
            Self::CreateUser => decode_args::<CreateUserArgs>(args),
            Self::GetUser | Self::DeleteUser => decode_args::<UserArgs>(args),
            Self::UpdateUser => decode_args::<UpdateUserArgs>(args),
            Self::UpdatePermissions => decode_args::<UpdatePermissionsArgs>(args),
            Self::ChangePassword => decode_args::<ChangePasswordArgs>(args),
            Self::CreatePersonalAccessToken => decode_args::<CreatePersonalAccessTokenArgs>(args),
            Self::DeletePersonalAccessToken => decode_args::<PersonalAccessTokenArgs>(args),
            Self::LoginWithPersonalAccessToken => {
                decode_args::<LoginWithPersonalAccessTokenArgs>(args)
            }
            Self::GetMetadataChanges => decode_args::<MetadataChangesArgs>(args),
            Self::Next => decode_args::<NextArgs>(args),
            Self::LoginUser => decode_args::<LoginUserArgs>(args),
            Self::GetStream | Self::DeleteStream | Self::GetTopics => {
                decode_args::<StreamArgs>(args)
            }
            Self::CreateStream => decode_args::<CreateStreamArgs>(args),
            Self::UpdateStream => decode_args::<UpdateStreamArgs>(args),
            Self::GetTopic | Self::DeleteTopic | Self::GetConsumerGroups => {
                decode_args::<TopicArgs>(args)
            }
            Self::CreateTopic => decode_args::<CreateTopicArgs>(args),
            Self::UpdateTopic => decode_args::<UpdateTopicArgs>(args),
            Self::CreatePartitions | Self::DeletePartitions => decode_args::<PartitionsArgs>(args),
            Self::DeleteSegments => decode_args::<DeleteSegmentsArgs>(args),
            Self::SendMessages => decode_args::<SendMessagesArgs>(args),
            Self::PollMessages => decode_args::<PollMessagesArgs>(args),
            Self::CreateConsumerGroup => decode_args::<CreateConsumerGroupArgs>(args),
            Self::GetConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup => decode_args::<ConsumerGroupArgs>(args),
            Self::StoreConsumerOffset => decode_args::<StoreConsumerOffsetArgs>(args),
            Self::GetConsumerOffset | Self::DeleteConsumerOffset => {
                decode_args::<ConsumerOffsetArgs>(args)
            }
            Self::StoreConsumerPosition | Self::DeleteConsumerPosition => {
                decode_args::<ConsumerPositionArgs>(args)
            }
            Self::GetStreamsPage | Self::GetUsersPage => decode_args::<NamedPageArgs>(args),
            Self::GetTopicsPage => decode_args::<TopicsPageArgs>(args),
            Self::GetConsumerGroupsPage => decode_args::<ConsumerGroupsPageArgs>(args),
            Self::GetPartitionsPage => decode_args::<PartitionsPageArgs>(args),
            Self::BuildReader => decode_args::<BuildReaderArgs>(args),
            Self::ResolveOperation => decode_args::<ResolveOperationArgs>(args),
            Self::AbandonOperation => decode_args::<AbandonOperationArgs>(args),
        }
    }

    /// Whether a call of the method leaves the server and the SDK unchanged.
    /// `poll_messages` is a read only when it stores no offset, which its
    /// arguments decide.
    #[must_use]
    pub const fn is_read(self) -> bool {
        matches!(
            self,
            Self::Ping
                | Self::GetStream
                | Self::GetStreams
                | Self::GetTopic
                | Self::GetTopics
                | Self::PollMessages
                | Self::GetConsumerGroup
                | Self::GetConsumerOffset
                | Self::GetConsumerGroups
                | Self::GetStreamsPage
                | Self::GetTopicsPage
                | Self::GetConsumerGroupsPage
                | Self::GetUsersPage
                | Self::GetPartitionsPage
                | Self::DescribeOptions
                | Self::GetMe
                | Self::GetClient
                | Self::GetClients
                | Self::GetStats
                | Self::Snapshot
                | Self::GetUser
                | Self::GetUsers
                | Self::GetPersonalAccessTokens
                | Self::GetMetadataChanges
                | Self::GetConnectionInfo
                | Self::GetClusterMetadata
                | Self::GetClusterIdentity
                | Self::GetClusterMembersPage
                | Self::GetClusterOperation
        )
    }

    /// The u64 fields of the result form of the method, which travel as text.
    #[must_use]
    pub const fn result_fields(self) -> &'static [&'static str] {
        match self {
            Self::GetMetadataChanges => &wire::METADATA_FIELDS,
            Self::GetClusterIdentity
            | Self::GetClusterMembersPage
            | Self::GetClusterOperation
            | Self::AdmitClusterNode
            | Self::CancelClusterOperation
            | Self::MoveClusterPartition
            | Self::EvacuateClusterNode
            | Self::RedistributeClusterNodes
            | Self::ReplaceClusterNode
            | Self::MaintainClusterNode
            | Self::PromoteMetadataVoters
            | Self::RemoveMetadataVoter
            | Self::ActivateRelease => &wire::CLUSTER_SCALING_FIELDS,
            Self::Connect
            | Self::Disconnect
            | Self::Ping
            | Self::LoginUser
            | Self::LogoutUser
            | Self::GetStream
            | Self::GetStreams
            | Self::CreateStream
            | Self::UpdateStream
            | Self::DeleteStream
            | Self::GetTopic
            | Self::GetTopics
            | Self::CreateTopic
            | Self::UpdateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::SendMessages
            | Self::PollMessages
            | Self::CreateConsumerGroup
            | Self::GetConsumerGroup
            | Self::DeleteConsumerGroup
            | Self::StoreConsumerOffset
            | Self::GetConsumerOffset
            | Self::DeleteConsumerOffset
            | Self::StoreConsumerPosition
            | Self::DeleteConsumerPosition
            | Self::GetStreamsPage
            | Self::GetTopicsPage
            | Self::GetConsumerGroupsPage
            | Self::GetUsersPage
            | Self::GetPartitionsPage
            | Self::GetConsumerGroups
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::BuildReader
            | Self::BuildConsumer
            | Self::ResolveOperation
            | Self::AbandonOperation
            | Self::SendBinaryRequest
            | Self::SendBinaryRequestToReplica
            | Self::DescribeOptions
            | Self::GetMe
            | Self::GetClient
            | Self::GetClients
            | Self::GetStats
            | Self::Snapshot
            | Self::RetireGeoOrigin
            | Self::CreateUser
            | Self::GetUser
            | Self::UpdateUser
            | Self::DeleteUser
            | Self::GetUsers
            | Self::UpdatePermissions
            | Self::ChangePassword
            | Self::GetPersonalAccessTokens
            | Self::CreatePersonalAccessToken
            | Self::DeletePersonalAccessToken
            | Self::LoginWithPersonalAccessToken
            | Self::GetConnectionInfo
            | Self::GetClusterMetadata
            | Self::Next => &wire::RESULT_FIELDS,
        }
    }

    /// Decodes a result of a call on `kind` into its canonical type.
    ///
    /// # Errors
    ///
    /// Returns the decode error, which names a missing or unknown field.
    pub fn check_result(self, kind: EntityKind, result: &Value) -> Result<(), ResultError> {
        match self {
            Self::Next if kind == EntityKind::Consumer => {
                decode_result::<ReceivedMessageResult>(result)
            }
            Self::SendBinaryRequest | Self::SendBinaryRequestToReplica => {
                decode_result::<RawResult>(result)
            }
            Self::DescribeOptions => decode_result::<Vec<OptionSpecResult>>(result),
            Self::GetMe => decode_result::<ClientInfoDetailsResult>(result),
            Self::GetClient => decode_result::<Option<ClientInfoDetailsResult>>(result),
            Self::GetClients => decode_result::<Vec<ClientInfoResult>>(result),
            Self::GetStats => decode_result::<StatsResult>(result),
            Self::Snapshot => decode_result::<SnapshotResult>(result),
            Self::CreateUser => decode_result::<UserDetailsResult>(result),
            Self::GetUser => decode_result::<Option<UserDetailsResult>>(result),
            Self::GetUsers => decode_result::<Vec<UserResult>>(result),
            Self::GetPersonalAccessTokens => {
                decode_result::<Vec<PersonalAccessTokenResult>>(result)
            }
            Self::CreatePersonalAccessToken => {
                decode_result::<RawPersonalAccessTokenResult>(result)
            }
            Self::GetMetadataChanges => round_trip::<MetadataChanges>(result),
            Self::GetConnectionInfo => decode_result::<ConnectionInfoResult>(result),
            Self::GetClusterMetadata => decode_result::<ClusterMetadataResult>(result),
            Self::GetClusterIdentity => round_trip::<ClusterIdentity>(result),
            Self::GetClusterMembersPage => round_trip::<ClusterMembers>(result),
            Self::GetClusterOperation => round_trip::<ClusterOperation>(result),
            Self::AdmitClusterNode
            | Self::CancelClusterOperation
            | Self::MoveClusterPartition
            | Self::EvacuateClusterNode
            | Self::RedistributeClusterNodes
            | Self::ReplaceClusterNode
            | Self::MaintainClusterNode
            | Self::PromoteMetadataVoters
            | Self::RemoveMetadataVoter
            | Self::ActivateRelease => round_trip::<ClusterMutation>(result),
            Self::LoginUser | Self::LoginWithPersonalAccessToken => {
                decode_result::<IdentityResult>(result)
            }
            Self::GetStream => decode_result::<Option<StreamDetailsResult>>(result),
            Self::GetStreams => decode_result::<Vec<StreamResult>>(result),
            Self::CreateStream => decode_result::<StreamDetailsResult>(result),
            Self::GetTopic => decode_result::<Option<TopicDetailsResult>>(result),
            Self::GetTopics => decode_result::<Vec<TopicResult>>(result),
            Self::CreateTopic => decode_result::<TopicDetailsResult>(result),
            Self::PollMessages | Self::Next => decode_result::<PolledMessagesResult>(result),
            Self::CreateConsumerGroup => decode_result::<ConsumerGroupResult>(result),
            Self::GetConsumerGroup => decode_result::<Option<ConsumerGroupResult>>(result),
            Self::GetConsumerOffset => decode_result::<Option<ConsumerOffsetResult>>(result),
            Self::GetConsumerGroups => decode_result::<Vec<ConsumerGroupSummaryResult>>(result),
            Self::GetStreamsPage => decode_result::<PageResult<StreamResult>>(result),
            Self::GetTopicsPage => decode_result::<PageResult<TopicResult>>(result),
            Self::GetConsumerGroupsPage => {
                decode_result::<PageResult<ConsumerGroupSummaryResult>>(result)
            }
            Self::GetUsersPage => decode_result::<PageResult<UserResult>>(result),
            Self::GetPartitionsPage => decode_result::<PageResult<PartitionResult>>(result),
            Self::Connect
            | Self::Disconnect
            | Self::Ping
            | Self::LogoutUser
            | Self::UpdateStream
            | Self::DeleteStream
            | Self::UpdateTopic
            | Self::DeleteTopic
            | Self::CreatePartitions
            | Self::DeletePartitions
            | Self::DeleteSegments
            | Self::SendMessages
            | Self::DeleteConsumerGroup
            | Self::StoreConsumerOffset
            | Self::DeleteConsumerOffset
            | Self::StoreConsumerPosition
            | Self::DeleteConsumerPosition
            | Self::JoinConsumerGroup
            | Self::LeaveConsumerGroup
            | Self::BuildReader
            | Self::BuildConsumer
            | Self::ResolveOperation
            | Self::AbandonOperation
            | Self::UpdateUser
            | Self::DeleteUser
            | Self::RetireGeoOrigin
            | Self::UpdatePermissions
            | Self::ChangePassword
            | Self::DeletePersonalAccessToken => decode_result::<()>(result),
        }
    }
}

fn decode_args<T: DeserializeOwned>(value: &Value) -> Result<(), ArgsError> {
    T::deserialize(value).map(drop).map_err(ArgsError)
}

fn decode_result<T: DeserializeOwned>(value: &Value) -> Result<(), ResultError> {
    T::deserialize(value).map(drop).map_err(ResultError::Decode)
}

/// For a form that the SDK types define, such as the HTTP JSON of metadata
/// changes: the value must decode into the type and encode back to itself, so
/// a missing, misnamed or extra field fails.
fn round_trip<T: DeserializeOwned + Serialize>(value: &Value) -> Result<(), ResultError> {
    let decoded = T::deserialize(value)?;
    let encoded = serde_json::to_value(&decoded)?;
    if matcher::values_equal(&encoded, value) {
        Ok(())
    } else {
        Err(ResultError::RoundTrip(matcher::compact(&encoded)))
    }
}

/// A stream, topic, group or consumer: a JSON number is an id, and JSON text
/// is a name, also text of digits such as `"7"`. An agent passes a name to
/// its SDK as a name, never as an id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Id {
    Numeric(u32),
    Named(String),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoArgs {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NextArgs {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginUserArgs {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamArgs {
    pub stream_id: Id,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateStreamArgs {
    pub name: String,
    /// A stream key of 32 bytes. Without it the server generates one.
    pub encryption_key_hex: Option<Hex>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateStreamArgs {
    pub stream_id: Id,
    pub name: Option<String>,
    /// Option keys to reset to their server defaults.
    #[serde(default)]
    pub reset: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicArgs {
    pub stream_id: Id,
    pub topic_id: Id,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTopicArgs {
    pub stream_id: Id,
    pub name: String,
    pub partitions_count: Option<u32>,
    pub message_expiry: Option<Expiry>,
    pub max_topic_size: Option<TopicSize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateTopicArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub name: Option<String>,
    pub message_expiry: Option<Expiry>,
    pub max_topic_size: Option<TopicSize>,
    #[serde(default)]
    pub reset: Vec<String>,
}

/// `never`, `server_default`, or microseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Expiry {
    Keyword(ExpiryKeyword),
    Microseconds(WireU64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpiryKeyword {
    Never,
    ServerDefault,
}

/// `unlimited`, `server_default`, or bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum TopicSize {
    Keyword(TopicSizeKeyword),
    Bytes(WireU64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopicSizeKeyword {
    Unlimited,
    ServerDefault,
}

/// The number of partitions to add at the end of a topic, or to remove from
/// its end.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionsArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub partitions_count: u32,
}

/// The number of the oldest sealed segments of a partition to delete.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteSegmentsArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub partition_id: u32,
    pub segments_count: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendMessagesArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub partitioning: Partitioning,
    pub messages: Vec<MessageArg>,
}

/// `balanced`, `{partition_id: N}` or `{messages_key: text}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Partitioning {
    Balanced,
    PartitionId(u32),
    MessagesKey(String),
}

/// A message to send, checked when it decodes.
#[derive(Debug, Deserialize)]
#[serde(try_from = "MessageText")]
pub struct MessageArg {
    /// Without it the SDK picks the id.
    pub id: Option<u128>,
    pub payload: Vec<u8>,
    pub headers: Vec<HeaderEntryArg>,
}

/// A message as a test file writes it: the u128 id as decimal text, and the
/// payload as UTF-8 text in `payload` or as bytes in `payload_hex`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageText {
    id: Option<String>,
    payload: Option<String>,
    payload_hex: Option<String>,
    #[serde(default)]
    headers: Vec<HeaderEntryArg>,
}

impl TryFrom<MessageText> for MessageArg {
    type Error = ArgError;

    fn try_from(message: MessageText) -> Result<Self, ArgError> {
        let payload = match (message.payload, message.payload_hex) {
            (Some(text), None) => text.into_bytes(),
            (None, Some(text)) => Hex::try_from(text)?.0,
            _ => return Err(ArgError::Payload),
        };
        let id = message
            .id
            .map(|text| {
                let canonical = !text.is_empty()
                    && text.bytes().all(|byte| byte.is_ascii_digit())
                    && (text == "0" || !text.starts_with('0'));
                text.parse()
                    .ok()
                    .filter(|_| canonical)
                    .ok_or(ArgError::MessageId(text))
            })
            .transpose()?;
        let mut keys = BTreeSet::new();
        for header in &message.headers {
            let key = &header.key.0;
            if !keys.insert((key.kind().as_code(), key.as_bytes().to_vec())) {
                return Err(ArgError::DuplicateHeader(key.to_string()));
            }
        }
        Ok(Self {
            id,
            payload,
            headers: message.headers,
        })
    }
}

/// A user header of a message, with a key and a value of their own kinds.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderEntryArg {
    pub key: HeaderText,
    pub value: HeaderText,
}

/// A header key or value: its kind and its reversible text, as in an option.
/// A key holds the same kinds and sizes as a value.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawHeaderText")]
pub struct HeaderText(pub HeaderValue);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHeaderText {
    kind: HeaderKind,
    value: String,
}

impl TryFrom<RawHeaderText> for HeaderText {
    type Error = ArgError;

    fn try_from(raw: RawHeaderText) -> Result<Self, ArgError> {
        resource_options_json::decode_value(raw.kind, &raw.value)
            .map(Self)
            .map_err(|_| ArgError::HeaderText {
                kind: raw.kind,
                text: raw.value,
            })
    }
}

/// Bytes as hex text.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct Hex(pub Vec<u8>);

impl TryFrom<String> for Hex {
    type Error = ArgError;

    fn try_from(text: String) -> Result<Self, ArgError> {
        hex::decode(&text)
            .map(Self)
            .map_err(|_| ArgError::Hex(text))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PollMessagesArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub partition_id: u32,
    pub consumer: Option<ConsumerArg>,
    pub strategy: Strategy,
    pub count: u32,
    #[serde(default)]
    pub commit: Commit,
    pub max_wait_ms: Option<WireU64>,
    pub min_count: Option<u32>,
}

/// `{consumer: id}` or `{group: id}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsumerArg {
    Consumer(Id),
    Group(Id),
}

/// `first`, `last`, `next`, `{offset: N}` or `{timestamp: microseconds}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    First,
    Last,
    Next,
    Offset(WireU64),
    Timestamp(WireU64),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Commit {
    #[default]
    Manual,
    OnRead,
    /// The client commits each message once the caller takes the next one,
    /// and the last one when the caller closes the reader or the consumer.
    AfterProcessing,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateConsumerGroupArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "the field names are the argument keys of the test files and the agent protocol"
)]
pub struct ConsumerGroupArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub group_id: Id,
}

/// The offset of one partition for a consumer or a consumer group.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerOffsetArgs {
    pub consumer: ConsumerArg,
    pub stream_id: Id,
    pub topic_id: Id,
    pub partition_id: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreConsumerOffsetArgs {
    pub consumer: ConsumerArg,
    pub stream_id: Id,
    pub topic_id: Id,
    pub partition_id: u32,
    pub offset: WireU64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerPositionArgs {
    pub consumer: ConsumerArg,
    pub stream_id: Id,
    pub topic_id: Id,
    pub checkpoint: CheckpointArg,
}

/// The checkpoint of message `message`, counted from 0, of the last
/// `poll_messages` answer of the same client. An SDK builds a checkpoint only
/// from a read.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointArg {
    pub message: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildReaderArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    pub consumer: Option<ConsumerArg>,
    /// The partitions to read. A group reader reads its assignment without it,
    /// and a single consumer needs it.
    pub partitions: Option<Vec<u32>>,
    pub start: Option<Strategy>,
    pub max_wait_ms: Option<WireU64>,
    #[serde(default)]
    pub commit: Commit,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildConsumerArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    /// The name of the consumer group to join, which must exist. The
    /// consumer builders of the SDKs take a group by its name.
    pub group: String,
    pub max_wait_ms: Option<WireU64>,
    /// The most messages that one poll of the consumer reads.
    pub count: Option<u32>,
    #[serde(default)]
    pub commit: Commit,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BinaryRequestArgs {
    pub code: u32,
    #[serde(default)]
    pub payload_hex: Hex,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BinaryRequestToReplicaArgs {
    pub code: u32,
    #[serde(default)]
    pub payload_hex: Hex,
    pub replica: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DescribeOptionsArgs {
    pub scope: OptionsScope,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionsScope {
    Stream,
    Topic,
    User,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientArgs {
    pub client_id: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotArgs {
    pub compression: SnapshotCompressionArg,
    pub snapshot_types: Vec<SnapshotTypeArg>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotCompressionArg {
    Stored,
    Deflated,
    Bzip2,
    Zstd,
    Lzma,
    Xz,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotTypeArg {
    FilesystemOverview,
    ProcessList,
    ResourceUsage,
    Test,
    ServerLogs,
    ServerConfig,
    All,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetireGeoOriginArgs {
    pub origin: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateUserArgs {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub status: UserStatus,
    /// Without it the user has no permissions.
    pub permissions: Option<PermissionsArg>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserStatus {
    #[default]
    Active,
    Inactive,
}

/// Global permissions only. Stream permissions are not in format 1.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionsArg {
    #[serde(default)]
    pub global: GlobalPermissionsArg,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per global permission, as the argument form of the protocol has it"
)]
pub struct GlobalPermissionsArg {
    pub manage_servers: bool,
    pub read_servers: bool,
    pub manage_users: bool,
    pub read_users: bool,
    pub manage_streams: bool,
    pub read_streams: bool,
    pub manage_topics: bool,
    pub read_topics: bool,
    pub poll_messages: bool,
    pub send_messages: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserArgs {
    pub user_id: Id,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateUserArgs {
    pub user_id: Id,
    pub username: Option<String>,
    pub status: Option<UserStatus>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdatePermissionsArgs {
    pub user_id: Id,
    /// Without it the user has no permissions after the update.
    pub permissions: Option<PermissionsArg>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangePasswordArgs {
    pub user_id: Id,
    pub current_password: String,
    pub new_password: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePersonalAccessTokenArgs {
    pub name: String,
    pub expiry: Expiry,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonalAccessTokenArgs {
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginWithPersonalAccessTokenArgs {
    pub token: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataChangesArgs {
    pub start: MetadataStart,
    /// Groups such as `streams`. Empty means every group.
    #[serde(default)]
    pub groups: Vec<MetadataChangeGroup>,
    pub limit: Option<u32>,
}

/// `earliest`, `latest`, `{after: cursor}` or `{current: page token or null}`,
/// with the cursor and the token in their text forms.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataStart {
    Earliest,
    Latest,
    After(String),
    Current(Option<String>),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveOperationArgs {
    pub operation_id: WireU64,
    /// The budget of the resolution. Without it the SDK default applies.
    pub deadline_ms: Option<WireU64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AbandonOperationArgs {
    pub operation_id: WireU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PageOrderArg {
    #[default]
    Id,
    Created,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageQueryArgs {
    #[serde(default)]
    pub order: PageOrderArg,
    #[serde(default)]
    pub descending: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

/// One page of the streams or the users. `name` keeps the entries whose name
/// holds the text.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedPageArgs {
    #[serde(default)]
    pub order: PageOrderArg,
    #[serde(default)]
    pub descending: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicsPageArgs {
    pub stream_id: Id,
    #[serde(default)]
    pub order: PageOrderArg,
    #[serde(default)]
    pub descending: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerGroupsPageArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    #[serde(default)]
    pub order: PageOrderArg,
    #[serde(default)]
    pub descending: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub name: Option<String>,
}

/// A partition has no name, so its page takes no name filter.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionsPageArgs {
    pub stream_id: Id,
    pub topic_id: Id,
    #[serde(default)]
    pub order: PageOrderArg,
    #[serde(default)]
    pub descending: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

/// `active`, `{operation: id}` or `{request: 32-hex request id}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterOperationSelectorArg {
    Active,
    Operation(WireU64),
    Request(String),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetClusterOperationArgs {
    pub selector: ClusterOperationSelectorArg,
    #[serde(default)]
    pub order: PageOrderArg,
    #[serde(default)]
    pub descending: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterNodeEndpointArg {
    pub name: String,
    pub ip: String,
    #[serde(default)]
    pub tcp: u16,
    #[serde(default)]
    pub quic: u16,
    #[serde(default)]
    pub http: u16,
    #[serde(default)]
    pub websocket: u16,
    pub replica: u16,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmitClusterNodeArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub requested_slot: Option<u8>,
    pub endpoint: ClusterNodeEndpointArg,
    pub rack: Option<String>,
    pub grant_verifier: String,
    pub expires_at_us: WireU64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelClusterOperationArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub operation_id: WireU64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MoveClusterPartitionArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub stream_id: u32,
    pub topic_id: u32,
    pub partition_id: u32,
    pub target_nodes: Vec<u8>,
    pub primary_node: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvacuateClusterNodeArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub node_id: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedistributeClusterNodesArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub node_ids: Vec<u8>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceClusterNodeArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub node_id: u8,
    pub spare_node_id: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintainClusterNodeArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub node_id: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromoteMetadataVotersArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub nodes: Vec<u8>,
    pub primary_node: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveMetadataVoterArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub node: u8,
    pub primary_node: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivateReleaseArgs {
    pub request_id: String,
    pub expected_revision: WireU64,
    pub source_level: u32,
    pub target_level: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::WireDecode;
    use iggy_binary_protocol::responses::system::WireMetadataChangeRecord;
    use iggy_common::{MetadataChangePhase, MetadataChangeRecord, MetadataChangeStatus};
    use serde_json::json;
    use std::str::FromStr;

    #[test]
    fn given_rust_method_names_when_parsing_should_find_methods() {
        assert_eq!(Method::from_str("get_stream"), Ok(Method::GetStream));
        assert_eq!(Method::BuildReader.name(), "build_reader");
        assert!(Method::from_str("GetStream").is_err());
    }

    #[test]
    fn given_an_unknown_argument_when_checking_should_name_it() {
        let error = Method::GetStream
            .check_args(&json!({"stream_id": 1, "streamId": 1}))
            .unwrap_err();
        assert!(error.to_string().contains("streamId"), "{error}");
    }

    #[test]
    fn given_ids_and_names_when_checking_should_accept_both() {
        assert!(
            Method::GetStream
                .check_args(&json!({"stream_id": 1}))
                .is_ok()
        );
        assert!(
            Method::GetStream
                .check_args(&json!({"stream_id": "orders"}))
                .is_ok()
        );
    }

    #[test]
    fn given_a_result_with_a_misnamed_field_when_checking_should_fail() {
        let client = EntityKind::Client;
        let result = json!({"user_id": 1, "userId": 1});
        assert!(Method::LoginUser.check_result(client, &result).is_err());
        assert!(
            Method::LoginUser
                .check_result(client, &json!({"user_id": 1}))
                .is_ok()
        );
    }

    #[test]
    fn given_a_unit_method_when_checking_a_value_should_fail() {
        let client = EntityKind::Client;
        assert!(
            Method::DeleteStream
                .check_result(client, &Value::Null)
                .is_ok()
        );
        assert!(
            Method::DeleteStream
                .check_result(client, &json!({}))
                .is_err()
        );
    }

    #[test]
    fn given_metadata_starts_when_decoding_should_accept_each_form() {
        for start in [
            json!("latest"),
            json!({"after": "mc1_x"}),
            json!({"current": null}),
        ] {
            let args = json!({"start": start, "groups": ["streams"]});
            assert!(
                Method::GetMetadataChanges.check_args(&args).is_ok(),
                "{args}"
            );
        }
    }

    #[test]
    fn given_malformed_message_text_when_checking_should_fail() {
        let send = |message: Value| {
            Method::SendMessages.check_args(&json!({
                "stream_id": 0, "topic_id": 0, "partitioning": "balanced", "messages": [message]
            }))
        };
        assert!(send(json!({"id": "7", "payload": "a"})).is_ok());
        for message in [
            json!({"payload": "a", "payload_hex": "ff"}),
            json!({}),
            json!({"payload_hex": "zz"}),
            json!({"id": "07", "payload": "a"}),
            json!({"id": "+7", "payload": "a"}),
            json!({"id": "x", "payload": "a"}),
            json!({"payload": "a", "headers": [{"key": {"kind": "string", "value": "k"}, "value": {"kind": "uint32", "value": "-1"}}]}),
            json!({"payload": "a", "headers": [{"key": {"kind": "texts", "value": "k"}, "value": {"kind": "string", "value": "v"}}]}),
            json!({"payload": "a", "headers": [
                {"key": {"kind": "string", "value": "k"}, "value": {"kind": "string", "value": "v"}},
                {"key": {"kind": "string", "value": "k"}, "value": {"kind": "string", "value": "w"}},
            ]}),
        ] {
            assert!(send(message.clone()).is_err(), "{message}");
        }
        let raw_and_text_keys = json!({"payload": "a", "headers": [
            {"key": {"kind": "string", "value": "trace"}, "value": {"kind": "string", "value": "v"}},
            {"key": {"kind": "raw", "value": "dHJhY2U="}, "value": {"kind": "bool", "value": "true"}},
        ]});
        assert!(send(raw_and_text_keys).is_ok());
    }

    #[test]
    fn given_strategies_and_partitionings_when_decoding_should_accept_each_form() {
        let args = json!({
            "stream_id": 0, "topic_id": 0, "partition_id": 0,
            "consumer": {"group": "readers"}, "strategy": {"offset": 3}, "count": 10,
            "commit": "on_read", "max_wait_ms": 1000
        });
        assert!(Method::PollMessages.check_args(&args).is_ok());
        let send = json!({
            "stream_id": 0, "topic_id": 0, "partitioning": "balanced",
            "messages": [{"payload": "a"}, {"id": "7", "payload_hex": "ff"}]
        });
        assert!(Method::SendMessages.check_args(&send).is_ok());
    }
    /// The `large_values` vector of the shared fixture holds an op above 2^53,
    /// which no test server reaches.
    #[test]
    fn given_the_large_values_fixture_when_converting_the_metadata_form_should_keep_every_bit() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../common/fixtures/metadata_changes.json"))
                .unwrap();
        let vector = &fixture["large_values"];
        let bytes = hex::decode(vector["record_hex"].as_str().unwrap()).unwrap();
        let record =
            MetadataChangeRecord::try_from(WireMetadataChangeRecord::decode_from(&bytes).unwrap())
                .unwrap();
        let answer = MetadataChanges {
            status: MetadataChangeStatus::Ok,
            phase: MetadataChangePhase::Changes,
            log_id: Some(u128::MAX),
            oldest_op: record.op,
            retained_since: u64::MAX,
            head_op: record.op,
            next: None,
            has_more: false,
            records: vec![record],
            items: vec![],
            current_page_token: None,
        };
        let numbers = serde_json::to_value(&answer).unwrap();
        let mut text = numbers.clone();
        wire::to_text(&mut text, &wire::METADATA_FIELDS);
        assert_eq!(text["records"][0]["op"], vector["op"]);
        assert_eq!(text["records"][0]["session"], vector["session"]);
        assert_eq!(text["head_op"], vector["op"]);
        assert!(
            !has_number_above(&text, 1 << 53),
            "a u64 stays a number: {text}"
        );
        let mut back = text;
        wire::to_numbers(&mut back, &wire::METADATA_FIELDS).unwrap();
        assert_eq!(back, numbers);
        Method::GetMetadataChanges
            .check_result(EntityKind::Client, &back)
            .unwrap();
    }

    fn has_number_above(value: &Value, limit: u64) -> bool {
        match value {
            Value::Number(number) => number.as_u64().is_none_or(|number| number > limit),
            Value::Array(items) => items.iter().any(|item| has_number_above(item, limit)),
            Value::Object(map) => map.values().any(|item| has_number_above(item, limit)),
            Value::Null | Value::Bool(_) | Value::String(_) => false,
        }
    }

    #[test]
    fn given_cluster_scaling_fixtures_when_converting_wire_text_should_keep_every_bit() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../common/fixtures/cluster_scaling.json"))
                .unwrap();
        let cases = [
            (
                Method::GetClusterMembersPage,
                &fixture["members"]["http_json"],
            ),
            (
                Method::MaintainClusterNode,
                &fixture["mutations"]["response_http_json"],
            ),
            (
                Method::GetClusterOperation,
                &fixture["operations"]["admission_http_json"],
            ),
            (
                Method::GetClusterOperation,
                &fixture["operations"]["evacuation_removed_http_json"],
            ),
            (
                Method::GetClusterOperation,
                &fixture["operations"]["maintenance_assessed_http_json"],
            ),
            (
                Method::GetClusterOperation,
                &fixture["operations"]["metadata_transition_http_json"],
            ),
            (
                Method::GetClusterOperation,
                &fixture["operations"]["activation_nonempty_http_json"],
            ),
        ];
        for (method, numbers) in cases {
            let mut text = numbers.clone();
            wire::to_text(&mut text, method.result_fields());
            assert!(
                !has_number_above(&text, 1 << 53),
                "{}: a u64 stayed a number: {text}",
                method.name()
            );
            let mut back = text;
            wire::to_numbers(&mut back, method.result_fields()).unwrap();
            assert_eq!(&back, numbers, "{}", method.name());
            method.check_result(EntityKind::Client, &back).unwrap();
        }
    }

    #[test]
    fn given_cluster_scaling_methods_when_checking_args_should_enforce_strict_schemas() {
        let scaling_methods = [
            "get_cluster_identity",
            "get_cluster_members_page",
            "get_cluster_operation",
            "admit_cluster_node",
            "cancel_cluster_operation",
            "move_cluster_partition",
            "evacuate_cluster_node",
            "redistribute_cluster_nodes",
            "replace_cluster_node",
            "maintain_cluster_node",
            "promote_metadata_voters",
            "remove_metadata_voter",
            "activate_release",
        ];
        for name in scaling_methods {
            let method = Method::from_str(name).unwrap();
            assert_eq!(method.name(), name);
            assert_eq!(
                method.capability(EntityKind::Client),
                Some("cluster_scaling")
            );
        }
        assert!(Method::GetClusterMembersPage.check_args(&json!({})).is_ok());
        assert!(
            Method::GetClusterMembersPage
                .check_args(&json!({"descending": true, "limit": 1}))
                .is_ok()
        );
        assert!(
            Method::GetClusterMembersPage
                .check_args(&json!({"unknown": 1}))
                .is_err()
        );
        for selector in [
            json!("active"),
            json!({"operation": 7}),
            json!({"request": "0102030405060708090a0b0c0d0e0f10"}),
        ] {
            assert!(
                Method::GetClusterOperation
                    .check_args(&json!({"selector": selector}))
                    .is_ok()
            );
        }
        assert!(
            Method::AdmitClusterNode
                .check_args(&json!({
                    "request_id": "0102030405060708090a0b0c0d0e0f10",
                    "expected_revision": 1,
                    "requested_slot": 2,
                    "endpoint": {"name": "node-2", "ip": "127.0.0.1", "tcp": 8093, "replica": 8193},
                    "rack": "rack-a",
                    "grant_verifier": "0000000000000000000000000000000000000000000000000000000000000001",
                    "expires_at_us": 1_700_000_060_000_000_u64
                }))
                .is_ok()
        );
        assert!(
            Method::ActivateRelease
                .check_args(&json!({
                    "request_id": "0102030405060708090a0b0c0d0e0f10",
                    "expected_revision": 2,
                    "source_level": 1,
                    "target_level": 2
                }))
                .is_ok()
        );
    }
}
