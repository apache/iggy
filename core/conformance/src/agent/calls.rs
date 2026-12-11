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

//! The methods of the Rust agent: decode the arguments, call the SDK, and
//! return the canonical form of the result.

use super::forms::ConvertError;
use super::{RustAgent, sdk_error};
use crate::api::{
    AbandonOperationArgs, ActivateReleaseArgs, AdmitClusterNodeArgs, BinaryRequestArgs,
    BinaryRequestToReplicaArgs, BuildConsumerArgs, BuildReaderArgs, CancelClusterAdmissionArgs,
    ClusterNodeEndpointArg, ClusterOperationSelectorArg, Commit, ConsumerArg, ConsumerGroupArgs,
    CreateConsumerGroupArgs, CreateStreamArgs, CreateTopicArgs, CreateUserArgs,
    DescribeOptionsArgs, EvacuateClusterNodeArgs, Expiry, ExpiryKeyword, GetClusterOperationArgs,
    Id, LoginUserArgs, MaintainClusterNodeArgs, MessageArg, MetadataChangesArgs, MetadataStart,
    Method, MoveClusterPartitionArgs, NextArgs, NoArgs, OptionsScope, PageOrderArg, PageQueryArgs,
    Partitioning, PollMessagesArgs, PromoteMetadataVotersArgs, RedistributeClusterNodesArgs,
    RemoveMetadataVoterArgs, ReplaceClusterNodeArgs, ResolveOperationArgs, SendMessagesArgs,
    Strategy, StreamArgs, TopicArgs, TopicSize, TopicSizeKeyword, UpdateStreamArgs,
    UpdateTopicArgs, UpdateUserArgs, UserArgs, UserStatus,
};
use crate::canonical::{
    ClusterMetadataResult, ConnectionInfoResult, ConsumerGroupResult, IdentityResult,
    MessageResult, OptionSpecResult, PolledMessagesResult, RawResult, ReceivedMessageResult,
    StreamDetailsResult, StreamResult, TopicDetailsResult, TopicResult, UserDetailsResult,
};
use crate::protocol::Reply;
use crate::wire;
use bytes::Bytes;
use futures::StreamExt;
use iggy::prelude::{
    ActivateRelease, AdmitClusterNode, AutoCommit, CancelClusterAdmission, Client, ClusterClient,
    ClusterNodeEndpoint, ClusterNodeId, ClusterOperationSelector, ClusterRequestId, CommitAfter,
    CommitEvery, CommitPolicy, Consumer, ConsumerGroupClient, EvacuateClusterNode,
    GlobalPermissions, HeaderKey, Identifier, IggyByteSize, IggyClient, IggyConsumer, IggyDuration,
    IggyError, IggyExpiry, IggyMessage, IggyTimestamp, JoinGrantVerifier, MaintainClusterNode,
    MaxTopicSize, MessageClient, MetadataChangeCursor, MetadataChangeStart, MetadataChangesQuery,
    MetadataCurrentPageToken, MoveClusterPartition, OptionsScope as SdkOptionsScope, PageCursor,
    PageOrder, PageQuery, PartitionReader, Permissions, PollOptions, PollingStrategy,
    PromoteMetadataVoters, ReadError, RedistributeClusterNodes, RemoveMetadataVoter,
    ReplaceClusterNode, StreamClient, StreamCreateOptions, StreamEncryptionKey,
    StreamUpdateOptions, SystemClient, TopicClient, TopicCreateOptions, TopicUpdateOptions,
    UserClient, UserCreateOptions, UserStatus as SdkUserStatus, UserUpdateOptions,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// The budget of a resolution that does not name one, the SDK's own budget.
const DEFAULT_RESOLVE_DEADLINE: Duration = Duration::from_secs(30);

pub(super) async fn call(
    agent: &RustAgent,
    entity: &str,
    method_name: &str,
    args: Value,
    save_as: Option<String>,
) -> Reply {
    let Ok(method) = Method::from_str(method_name) else {
        return Reply::Unsupported(format!("the method {method_name}"));
    };
    let outcome = if let Some(client) = agent.client(entity) {
        client_call(agent, &client, method, args, save_as).await
    } else if let Some(reader) = agent.reader(entity) {
        reader_call(&reader, method, args).await
    } else if let Some(consumer) = agent.consumer(entity) {
        consumer_call(&consumer, method, args).await
    } else {
        Err(Reply::Failure(format!("no entity {entity:?}")))
    };
    match outcome.unwrap_or_else(|reply| reply) {
        Reply::Result(mut value) => {
            wire::to_text(&mut value, method.result_fields());
            Reply::Result(value)
        }
        other @ (Reply::Error(_) | Reply::Unsupported(_) | Reply::Failure(_)) => other,
    }
}

async fn consumer_call(
    consumer: &Mutex<IggyConsumer>,
    method: Method,
    args: Value,
) -> Result<Reply, Reply> {
    if method != Method::Next {
        return Err(Reply::Failure(format!(
            "{} is not a consumer method",
            method.name()
        )));
    }
    let NextArgs {} = decode(args)?;
    let mut consumer = consumer.lock().await;
    let received = consumer
        .next()
        .await
        .ok_or_else(|| Reply::Failure("the consumer stream ended".to_owned()))?
        .map_err(|failure| read_error(&failure))?;
    let message = MessageResult::try_from(&received.message)?;
    json(&ReceivedMessageResult {
        partition_id: received.partition_id,
        message,
    })
    .map(Reply::Result)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "the guard keeps the calls of one reader in order, and drops right after the batch converts"
)]
async fn reader_call(
    reader: &Mutex<PartitionReader>,
    method: Method,
    args: Value,
) -> Result<Reply, Reply> {
    if method != Method::Next {
        return Err(Reply::Failure(format!(
            "{} is not a reader method",
            method.name()
        )));
    }
    let NextArgs {} = decode(args)?;
    let mut reader = reader.lock().await;
    let polled = reader
        .next()
        .await
        .map_err(|failure| read_error(&failure))?;
    json(&PolledMessagesResult::try_from(&polled)?).map(Reply::Result)
}

/// The answer for a failed read, with the partition that the read names.
fn read_error(failure: &ReadError) -> Reply {
    let mut reply = sdk_error(&failure.error);
    if let Reply::Error(error) = &mut reply
        && error.partition_id.is_none()
    {
        error.partition_id = failure.partition_id;
    }
    reply
}

async fn client_call(
    agent: &RustAgent,
    client: &IggyClient,
    method: Method,
    args: Value,
    save_as: Option<String>,
) -> Result<Reply, Reply> {
    let value = match method {
        Method::Connect => connect(client, args).await?,
        Method::Disconnect => disconnect(client, args).await?,
        Method::Ping => ping(client, args).await?,
        Method::LoginUser => login_user(client, args).await?,
        Method::LogoutUser => logout_user(client, args).await?,
        Method::GetStream => get_stream(client, args).await?,
        Method::GetStreams => get_streams(client, args).await?,
        Method::CreateStream => create_stream(client, args).await?,
        Method::UpdateStream => update_stream(client, args).await?,
        Method::DeleteStream => delete_stream(client, args).await?,
        Method::GetTopic => get_topic(client, args).await?,
        Method::GetTopics => get_topics(client, args).await?,
        Method::CreateTopic => create_topic(client, args).await?,
        Method::UpdateTopic => update_topic(client, args).await?,
        Method::DeleteTopic => delete_topic(client, args).await?,
        Method::SendMessages => send_messages(client, args).await?,
        Method::PollMessages => poll_messages(client, args).await?,
        Method::CreateConsumerGroup => create_consumer_group(client, args).await?,
        Method::GetConsumerGroup => get_consumer_group(client, args).await?,
        Method::DeleteConsumerGroup => delete_consumer_group(client, args).await?,
        Method::BuildReader => build_reader(agent, client, args, save_as).await?,
        Method::ResolveOperation => resolve_operation(client, args).await?,
        Method::AbandonOperation => abandon_operation(client, args).await?,
        Method::BuildConsumer => build_consumer(agent, client, args, save_as).await?,
        Method::SendBinaryRequest => send_binary_request(client, args).await?,
        Method::SendBinaryRequestToReplica => send_binary_request_to_replica(client, args).await?,
        Method::DescribeOptions => describe_options(client, args).await?,
        Method::CreateUser => create_user(client, args).await?,
        Method::GetUser => get_user(client, args).await?,
        Method::UpdateUser => update_user(client, args).await?,
        Method::DeleteUser => delete_user(client, args).await?,
        Method::GetMetadataChanges => get_metadata_changes(client, args).await?,
        Method::GetConnectionInfo => get_connection_info(client, args).await?,
        Method::GetClusterMetadata => get_cluster_metadata(client, args).await?,
        Method::GetClusterIdentity => get_cluster_identity(client, args).await?,
        Method::GetClusterMembersPage => get_cluster_members_page(client, args).await?,
        Method::GetClusterOperation => get_cluster_operation(client, args).await?,
        Method::AdmitClusterNode => admit_cluster_node(client, args).await?,
        Method::CancelClusterAdmission => cancel_cluster_admission(client, args).await?,
        Method::MoveClusterPartition => move_cluster_partition(client, args).await?,
        Method::EvacuateClusterNode => evacuate_cluster_node(client, args).await?,
        Method::RedistributeClusterNodes => redistribute_cluster_nodes(client, args).await?,
        Method::ReplaceClusterNode => replace_cluster_node(client, args).await?,
        Method::MaintainClusterNode => maintain_cluster_node(client, args).await?,
        Method::PromoteMetadataVoters => promote_metadata_voters(client, args).await?,
        Method::RemoveMetadataVoter => remove_metadata_voter(client, args).await?,
        Method::ActivateRelease => activate_release(client, args).await?,
        Method::Next => {
            return Err(Reply::Failure(
                "next is a reader or consumer method".to_owned(),
            ));
        }
    };
    Ok(Reply::Result(value))
}

async fn connect(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    client.connect().await.map_err(sdk)?;
    Ok(Value::Null)
}

async fn disconnect(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    client.disconnect().await.map_err(sdk)?;
    Ok(Value::Null)
}

async fn ping(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    client.ping().await.map_err(sdk)?;
    Ok(Value::Null)
}

async fn login_user(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: LoginUserArgs = decode(args)?;
    let identity = client
        .login_user(&args.username, &args.password)
        .await
        .map_err(sdk)?;
    json(&IdentityResult::from(&identity))
}

async fn logout_user(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    client.logout_user().await.map_err(sdk)?;
    Ok(Value::Null)
}

async fn get_stream(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: StreamArgs = decode(args)?;
    let stream = client
        .get_stream(&identifier(&args.stream_id)?)
        .await
        .map_err(sdk)?;
    match stream {
        Some(stream) => json(&StreamDetailsResult::try_from(&stream)?),
        None => Ok(Value::Null),
    }
}

async fn get_streams(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    let streams = client.get_streams().await.map_err(sdk)?;
    let streams = streams
        .iter()
        .map(StreamResult::try_from)
        .collect::<Result<Vec<_>, ConvertError>>()?;
    json(&streams)
}

async fn create_stream(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: CreateStreamArgs = decode(args)?;
    let options = StreamCreateOptions {
        encryption_key: args
            .encryption_key_hex
            .map(|key| StreamEncryptionKey::try_from(key.0.as_slice()))
            .transpose()
            .map_err(sdk)?,
        ..StreamCreateOptions::default()
    };
    let stream = client
        .create_stream(&args.name, &options)
        .await
        .map_err(sdk)?;
    json(&StreamDetailsResult::try_from(&stream)?)
}

async fn update_stream(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: UpdateStreamArgs = decode(args)?;
    let options = StreamUpdateOptions {
        name: args.name,
        raw_reset: args.reset.into_iter().collect(),
        ..StreamUpdateOptions::default()
    };
    client
        .update_stream(&identifier(&args.stream_id)?, &options)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn delete_stream(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: StreamArgs = decode(args)?;
    client
        .delete_stream(&identifier(&args.stream_id)?)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn get_topic(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: TopicArgs = decode(args)?;
    let topic = client
        .get_topic(&identifier(&args.stream_id)?, &identifier(&args.topic_id)?)
        .await
        .map_err(sdk)?;
    match topic {
        Some(topic) => json(&TopicDetailsResult::try_from(&topic)?),
        None => Ok(Value::Null),
    }
}

async fn get_topics(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: StreamArgs = decode(args)?;
    let topics = client
        .get_topics(&identifier(&args.stream_id)?)
        .await
        .map_err(sdk)?;
    let topics = topics
        .iter()
        .map(TopicResult::try_from)
        .collect::<Result<Vec<_>, ConvertError>>()?;
    json(&topics)
}

async fn create_topic(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: CreateTopicArgs = decode(args)?;
    let options = TopicCreateOptions {
        partitions_count: args.partitions_count,
        message_expiry: args.message_expiry.map(expiry),
        max_topic_size: args.max_topic_size.map(topic_size),
        ..TopicCreateOptions::default()
    };
    let topic = client
        .create_topic(&identifier(&args.stream_id)?, &args.name, &options)
        .await
        .map_err(sdk)?;
    json(&TopicDetailsResult::try_from(&topic)?)
}

async fn update_topic(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: UpdateTopicArgs = decode(args)?;
    let options = TopicUpdateOptions {
        name: args.name,
        message_expiry: args.message_expiry.map(expiry),
        max_topic_size: args.max_topic_size.map(topic_size),
        raw_reset: args.reset.into_iter().collect(),
        ..TopicUpdateOptions::default()
    };
    client
        .update_topic(
            &identifier(&args.stream_id)?,
            &identifier(&args.topic_id)?,
            &options,
        )
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn delete_topic(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: TopicArgs = decode(args)?;
    client
        .delete_topic(&identifier(&args.stream_id)?, &identifier(&args.topic_id)?)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn send_messages(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: SendMessagesArgs = decode(args)?;
    let mut messages = args
        .messages
        .iter()
        .map(message)
        .collect::<Result<Vec<_>, _>>()?;
    let _receipt = client
        .send_messages(
            &identifier(&args.stream_id)?,
            &identifier(&args.topic_id)?,
            &partitioning(&args.partitioning)?,
            &mut messages,
        )
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn poll_messages(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: PollMessagesArgs = decode(args)?;
    let options = PollOptions {
        count: args.count,
        commit: commit_policy(args.commit),
        max_wait: IggyDuration::from(Duration::from_millis(
            args.max_wait_ms.map_or(0, |wait| wait.0),
        )),
        min_count: args.min_count.unwrap_or(1),
        ..PollOptions::default()
    };
    let polled = client
        .poll_messages(
            &identifier(&args.stream_id)?,
            &identifier(&args.topic_id)?,
            args.partition_id,
            &consumer(args.consumer.as_ref())?,
            &strategy(args.strategy),
            options,
        )
        .await
        .map_err(sdk)?;
    json(&PolledMessagesResult::try_from(&polled)?)
}

async fn create_consumer_group(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: CreateConsumerGroupArgs = decode(args)?;
    let group = client
        .create_consumer_group(
            &identifier(&args.stream_id)?,
            &identifier(&args.topic_id)?,
            &args.name,
        )
        .await
        .map_err(sdk)?;
    json(&ConsumerGroupResult::from(&group))
}

async fn get_consumer_group(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: ConsumerGroupArgs = decode(args)?;
    let group = client
        .get_consumer_group(
            &identifier(&args.stream_id)?,
            &identifier(&args.topic_id)?,
            &identifier(&args.group_id)?,
        )
        .await
        .map_err(sdk)?;
    group.map_or(Ok(Value::Null), |group| {
        json(&ConsumerGroupResult::from(&group))
    })
}

async fn delete_consumer_group(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: ConsumerGroupArgs = decode(args)?;
    client
        .delete_consumer_group(
            &identifier(&args.stream_id)?,
            &identifier(&args.topic_id)?,
            &identifier(&args.group_id)?,
        )
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "`reader` moves into the agent, so this function drops nothing"
)]
async fn build_reader(
    agent: &RustAgent,
    client: &IggyClient,
    args: Value,
    save_as: Option<String>,
) -> Result<Value, Reply> {
    let args: BuildReaderArgs = decode(args)?;
    let Some(entity) = save_as else {
        return Err(Reply::Failure(
            "build_reader needs save_result_as".to_owned(),
        ));
    };
    let mut builder = client.reader(
        &identifier(&args.stream_id)?,
        &identifier(&args.topic_id)?,
        &consumer(args.consumer.as_ref())?,
    );
    if let Some(partitions) = args.partitions {
        builder = builder.partitions(partitions);
    }
    if let Some(start) = args.start {
        builder = builder.start(strategy(start));
    }
    let mut options = PollOptions {
        commit: commit_policy(args.commit),
        ..PollOptions::default()
    };
    if let Some(max_wait_ms) = args.max_wait_ms {
        options.max_wait = IggyDuration::from(Duration::from_millis(max_wait_ms.0));
    }
    let reader = builder.options(options).build().await.map_err(sdk)?;
    agent.keep_reader(entity, reader);
    Ok(Value::Null)
}

async fn resolve_operation(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: ResolveOperationArgs = decode(args)?;
    let budget = args
        .deadline_ms
        .map_or(DEFAULT_RESOLVE_DEADLINE, |deadline| {
            Duration::from_millis(deadline.0)
        });
    client
        .resolve_operation(args.operation_id.0, Instant::now() + budget)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn abandon_operation(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: AbandonOperationArgs = decode(args)?;
    client
        .abandon_operation(args.operation_id.0)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "`consumer` moves into the agent, so this function drops nothing"
)]
async fn build_consumer(
    agent: &RustAgent,
    client: &IggyClient,
    args: Value,
    save_as: Option<String>,
) -> Result<Value, Reply> {
    let args: BuildConsumerArgs = decode(args)?;
    let Some(entity) = save_as else {
        return Err(Reply::Failure(
            "build_consumer needs save_result_as".to_owned(),
        ));
    };
    let mut options = PollOptions {
        commit: commit_policy(args.commit),
        ..PollOptions::default()
    };
    if let Some(count) = args.count {
        options.count = count;
    }
    if let Some(max_wait_ms) = args.max_wait_ms {
        options.max_wait = IggyDuration::from(Duration::from_millis(max_wait_ms.0));
    }
    // The builder takes the stream and the topic as names, so `stream`
    // and `topic` then set them as the test gives them: a number as
    // an id, text as a name.
    let mut consumer = client
        .consumer_group(
            &args.group,
            &identifier_text(&args.stream_id),
            &identifier_text(&args.topic_id),
        )
        .map_err(sdk)?
        .stream(identifier(&args.stream_id)?)
        .topic(identifier(&args.topic_id)?)
        .do_not_create_consumer_group_if_not_exists()
        .poll_options(options)
        .build();
    consumer.init().await.map_err(sdk)?;
    agent.keep_consumer(entity, consumer);
    Ok(Value::Null)
}

async fn send_binary_request(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: BinaryRequestArgs = decode(args)?;
    let payload = Bytes::from(args.payload_hex.0);
    let reply = client
        .send_binary_request(args.code, payload)
        .await
        .map_err(sdk)?;
    json(&RawResult {
        payload_hex: hex::encode(&reply),
    })
}

async fn send_binary_request_to_replica(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: BinaryRequestToReplicaArgs = decode(args)?;
    let payload = Bytes::from(args.payload_hex.0);
    let reply = client
        .send_binary_request_to_replica(args.code, payload, args.replica)
        .await
        .map_err(sdk)?;
    json(&RawResult {
        payload_hex: hex::encode(&reply),
    })
}

async fn describe_options(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: DescribeOptionsArgs = decode(args)?;
    let scope = match args.scope {
        OptionsScope::Stream => SdkOptionsScope::Stream,
        OptionsScope::Topic => SdkOptionsScope::Topic,
        OptionsScope::User => SdkOptionsScope::User,
    };
    let specs = client.describe_options(scope).await.map_err(sdk)?;
    let specs: Vec<OptionSpecResult> = specs.iter().map(OptionSpecResult::from).collect();
    json(&specs)
}

async fn create_user(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: CreateUserArgs = decode(args)?;
    let permissions = args.permissions.map(|permissions| {
        let global = permissions.global;
        Permissions {
            global: GlobalPermissions {
                manage_servers: global.manage_servers,
                read_servers: global.read_servers,
                manage_users: global.manage_users,
                read_users: global.read_users,
                manage_streams: global.manage_streams,
                read_streams: global.read_streams,
                manage_topics: global.manage_topics,
                read_topics: global.read_topics,
                poll_messages: global.poll_messages,
                send_messages: global.send_messages,
            },
            streams: None,
        }
    });
    let user = client
        .create_user(
            &args.username,
            &args.password,
            user_status(args.status),
            permissions,
            &UserCreateOptions::default(),
        )
        .await
        .map_err(sdk)?;
    json(&UserDetailsResult::try_from(&user)?)
}

async fn get_user(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: UserArgs = decode(args)?;
    let user = client
        .get_user(&identifier(&args.user_id)?)
        .await
        .map_err(sdk)?;
    match user {
        Some(user) => json(&UserDetailsResult::try_from(&user)?),
        None => Ok(Value::Null),
    }
}

async fn update_user(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: UpdateUserArgs = decode(args)?;
    let options = UserUpdateOptions {
        username: args.username,
        status: args.status.map(user_status),
        ..UserUpdateOptions::default()
    };
    client
        .update_user(&identifier(&args.user_id)?, &options)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn delete_user(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: UserArgs = decode(args)?;
    client
        .delete_user(&identifier(&args.user_id)?)
        .await
        .map_err(sdk)?;
    Ok(Value::Null)
}

async fn get_metadata_changes(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: MetadataChangesArgs = decode(args)?;
    let start = match args.start {
        MetadataStart::Earliest => MetadataChangeStart::Earliest,
        MetadataStart::Latest => MetadataChangeStart::Latest,
        MetadataStart::After(cursor) => {
            MetadataChangeStart::After(MetadataChangeCursor::from_str(&cursor).map_err(sdk)?)
        }
        MetadataStart::Current(token) => MetadataChangeStart::Current(
            token
                .as_deref()
                .map(MetadataCurrentPageToken::from_str)
                .transpose()
                .map_err(sdk)?,
        ),
    };
    let mut query = MetadataChangesQuery {
        start,
        groups: args.groups,
        ..MetadataChangesQuery::default()
    };
    if let Some(limit) = args.limit {
        query.limit = limit;
    }
    let changes = client.get_metadata_changes(&query).await.map_err(sdk)?;
    json(&changes)
}

async fn get_connection_info(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    let info = client.get_connection_info().await;
    json(&ConnectionInfoResult {
        server_address: info.server_address,
    })
}

async fn get_cluster_metadata(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    let metadata = client.get_cluster_metadata().await.map_err(sdk)?;
    json(&ClusterMetadataResult::from(&metadata))
}

async fn get_cluster_identity(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let NoArgs {} = decode(args)?;
    let identity = client.get_cluster_identity().await.map_err(sdk)?;
    json(&identity)
}

async fn get_cluster_members_page(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: PageQueryArgs = decode(args)?;
    let query = page_query(
        args.order,
        args.descending,
        args.limit,
        args.cursor.as_deref(),
    )?;
    let members = client.get_cluster_members_page(&query).await.map_err(sdk)?;
    json(&members)
}

async fn get_cluster_operation(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: GetClusterOperationArgs = decode(args)?;
    let selector = match args.selector {
        ClusterOperationSelectorArg::Active => ClusterOperationSelector::Active,
        ClusterOperationSelectorArg::Operation(id) => ClusterOperationSelector::Operation(id.0),
        ClusterOperationSelectorArg::Request(id) => {
            ClusterOperationSelector::Request(cluster_request_id(&id)?)
        }
    };
    let query = page_query(
        args.order,
        args.descending,
        args.limit,
        args.cursor.as_deref(),
    )?;
    let operation = client
        .get_cluster_operation(selector, &query)
        .await
        .map_err(sdk)?;
    json(&operation)
}

async fn admit_cluster_node(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: AdmitClusterNodeArgs = decode(args)?;
    let admission = AdmitClusterNode {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        requested_slot: args.requested_slot.map(cluster_node_id).transpose()?,
        endpoint: cluster_endpoint(args.endpoint),
        rack: args.rack,
        grant_verifier: join_grant_verifier(&args.grant_verifier)?,
        expires_at: IggyTimestamp::from(args.expires_at_us.0),
    };
    let mutation = client.admit_cluster_node(&admission).await.map_err(sdk)?;
    json(&mutation)
}

async fn cancel_cluster_admission(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: CancelClusterAdmissionArgs = decode(args)?;
    let cancellation = CancelClusterAdmission {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        operation_id: args.operation_id.0,
    };
    let mutation = client
        .cancel_cluster_admission(&cancellation)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn move_cluster_partition(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: MoveClusterPartitionArgs = decode(args)?;
    let movement = MoveClusterPartition {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        stream_id: args.stream_id,
        topic_id: args.topic_id,
        partition_id: args.partition_id,
        target_nodes: cluster_node_ids(&args.target_nodes)?,
        primary_node: cluster_node_id(args.primary_node)?,
    };
    let mutation = client
        .move_cluster_partition(&movement)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn evacuate_cluster_node(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: EvacuateClusterNodeArgs = decode(args)?;
    let evacuation = EvacuateClusterNode {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        node_id: cluster_node_id(args.node_id)?,
    };
    let mutation = client
        .evacuate_cluster_node(&evacuation)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn redistribute_cluster_nodes(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: RedistributeClusterNodesArgs = decode(args)?;
    let redistribution = RedistributeClusterNodes {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        node_ids: cluster_node_ids(&args.node_ids)?,
    };
    let mutation = client
        .redistribute_cluster_nodes(&redistribution)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn replace_cluster_node(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: ReplaceClusterNodeArgs = decode(args)?;
    let replacement = ReplaceClusterNode {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        node_id: cluster_node_id(args.node_id)?,
        spare_node_id: cluster_node_id(args.spare_node_id)?,
    };
    let mutation = client
        .replace_cluster_node(&replacement)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn maintain_cluster_node(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: MaintainClusterNodeArgs = decode(args)?;
    let maintenance = MaintainClusterNode {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        node_id: cluster_node_id(args.node_id)?,
    };
    let mutation = client
        .maintain_cluster_node(&maintenance)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn promote_metadata_voters(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: PromoteMetadataVotersArgs = decode(args)?;
    let request = PromoteMetadataVoters {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        nodes: cluster_node_ids(&args.nodes)?,
        primary_node: cluster_node_id(args.primary_node)?,
    };
    let mutation = client
        .promote_metadata_voters(&request)
        .await
        .map_err(sdk)?;
    json(&mutation)
}

async fn remove_metadata_voter(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: RemoveMetadataVoterArgs = decode(args)?;
    let request = RemoveMetadataVoter {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        node: cluster_node_id(args.node)?,
        primary_node: cluster_node_id(args.primary_node)?,
    };
    let mutation = client.remove_metadata_voter(&request).await.map_err(sdk)?;
    json(&mutation)
}

async fn activate_release(client: &IggyClient, args: Value) -> Result<Value, Reply> {
    let args: ActivateReleaseArgs = decode(args)?;
    let request = ActivateRelease {
        request_id: cluster_request_id(&args.request_id)?,
        expected_revision: args.expected_revision.0,
        source_level: args.source_level,
        target_level: args.target_level,
    };
    let mutation = client.activate_release(&request).await.map_err(sdk)?;
    json(&mutation)
}

fn page_query(
    order: PageOrderArg,
    descending: bool,
    limit: Option<u32>,
    cursor: Option<&str>,
) -> Result<PageQuery, Reply> {
    let mut query = PageQuery {
        order: match order {
            PageOrderArg::Id => PageOrder::Id,
            PageOrderArg::Created => PageOrder::Created,
        },
        descending,
        cursor: cursor.map(PageCursor::from_str).transpose().map_err(sdk)?,
        ..PageQuery::default()
    };
    if let Some(limit) = limit {
        query.limit = limit;
    }
    Ok(query)
}

fn cluster_request_id(text: &str) -> Result<ClusterRequestId, Reply> {
    ClusterRequestId::from_str(text).map_err(sdk)
}

fn cluster_node_id(slot: u8) -> Result<ClusterNodeId, Reply> {
    ClusterNodeId::try_from(slot).map_err(sdk)
}

fn cluster_node_ids(slots: &[u8]) -> Result<Vec<ClusterNodeId>, Reply> {
    slots.iter().copied().map(cluster_node_id).collect()
}

fn cluster_endpoint(endpoint: ClusterNodeEndpointArg) -> ClusterNodeEndpoint {
    ClusterNodeEndpoint {
        name: endpoint.name,
        ip: endpoint.ip,
        tcp: endpoint.tcp,
        quic: endpoint.quic,
        http: endpoint.http,
        websocket: endpoint.websocket,
        replica: endpoint.replica,
    }
}

fn join_grant_verifier(text: &str) -> Result<JoinGrantVerifier, Reply> {
    serde_json::from_value(Value::String(text.to_owned()))
        .map_err(|_| sdk(IggyError::InvalidFormat))
}

fn decode<T: DeserializeOwned>(args: Value) -> Result<T, Reply> {
    serde_json::from_value(args).map_err(|error| Reply::Failure(format!("arguments: {error}")))
}

fn json<T: Serialize>(value: &T) -> Result<Value, Reply> {
    serde_json::to_value(value).map_err(|error| Reply::Failure(format!("result: {error}")))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "`map_err` hands over the error by value"
)]
fn sdk(error: IggyError) -> Reply {
    sdk_error(&error)
}

/// A name for the consumer builder, which `stream` and `topic` replace.
fn identifier_text(id: &Id) -> String {
    match id {
        Id::Numeric(id) => id.to_string(),
        Id::Named(name) => name.clone(),
    }
}

const fn user_status(status: UserStatus) -> SdkUserStatus {
    match status {
        UserStatus::Active => SdkUserStatus::Active,
        UserStatus::Inactive => SdkUserStatus::Inactive,
    }
}

fn identifier(id: &Id) -> Result<Identifier, Reply> {
    match id {
        Id::Numeric(id) => Identifier::numeric(*id),
        Id::Named(name) => Identifier::named(name),
    }
    .map_err(sdk)
}

fn consumer(consumer: Option<&ConsumerArg>) -> Result<Consumer, Reply> {
    Ok(match consumer {
        None => Consumer::default(),
        Some(ConsumerArg::Consumer(id)) => Consumer::new(identifier(id)?),
        Some(ConsumerArg::Group(id)) => Consumer::group(identifier(id)?),
    })
}

fn strategy(strategy: Strategy) -> PollingStrategy {
    match strategy {
        Strategy::First => PollingStrategy::first(),
        Strategy::Last => PollingStrategy::last(),
        Strategy::Next => PollingStrategy::next(),
        Strategy::Offset(offset) => PollingStrategy::offset(offset.0),
        Strategy::Timestamp(micros) => PollingStrategy::timestamp(IggyTimestamp::from(micros.0)),
    }
}

const fn commit_policy(commit: Commit) -> CommitPolicy {
    match commit {
        Commit::Manual => CommitPolicy::Manual,
        Commit::OnRead => CommitPolicy::OnRead,
        // Each message, and no timer, as the contract of `after_processing`
        // states. The SDK also stores on close.
        Commit::AfterProcessing => CommitPolicy::Auto(AutoCommit {
            interval: None,
            every: Some(CommitEvery::Message),
            after: CommitAfter::Processing,
        }),
    }
}

fn expiry(expiry: Expiry) -> IggyExpiry {
    match expiry {
        Expiry::Keyword(ExpiryKeyword::Never) => IggyExpiry::NeverExpire,
        Expiry::Keyword(ExpiryKeyword::ServerDefault) => IggyExpiry::ServerDefault,
        Expiry::Microseconds(micros) => {
            IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_micros(micros.0)))
        }
    }
}

fn topic_size(size: TopicSize) -> MaxTopicSize {
    match size {
        TopicSize::Keyword(TopicSizeKeyword::Unlimited) => MaxTopicSize::Unlimited,
        TopicSize::Keyword(TopicSizeKeyword::ServerDefault) => MaxTopicSize::ServerDefault,
        TopicSize::Bytes(bytes) => MaxTopicSize::Custom(IggyByteSize::from(bytes.0)),
    }
}

fn partitioning(partitioning: &Partitioning) -> Result<iggy::prelude::Partitioning, Reply> {
    Ok(match partitioning {
        Partitioning::Balanced => iggy::prelude::Partitioning::balanced(),
        Partitioning::PartitionId(id) => iggy::prelude::Partitioning::partition_id(*id),
        Partitioning::MessagesKey(key) => {
            iggy::prelude::Partitioning::messages_key_str(key).map_err(sdk)?
        }
    })
}

fn message(message: &MessageArg) -> Result<IggyMessage, Reply> {
    let payload = Bytes::from(message.payload.clone());
    let id = message.id;
    let headers = message
        .headers
        .iter()
        .map(|header| {
            let key = &header.key.0;
            let key = HeaderKey::from_raw_bytes(key.kind(), key.value()).map_err(sdk)?;
            Ok((key, header.value.0.clone()))
        })
        .collect::<Result<BTreeMap<_, _>, Reply>>()?;
    let built = match (id, headers.is_empty()) {
        (Some(id), true) => IggyMessage::builder().id(id).payload(payload).build(),
        (None, true) => IggyMessage::builder().payload(payload).build(),
        (Some(id), false) => IggyMessage::builder()
            .id(id)
            .payload(payload)
            .user_headers(headers)
            .build(),
        (None, false) => IggyMessage::builder()
            .payload(payload)
            .user_headers(headers)
            .build(),
    };
    built.map_err(sdk)
}
