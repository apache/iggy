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

//! `iggy`, the command line client of the Iggy message streaming platform.

mod args;
mod credentials;
mod error;
mod logging;

use crate::args::permissions::stream::StreamGrantArg;
use crate::args::{
    Command, IggyConsoleArgs,
    client::ClientAction,
    cluster::{ClusterAction, ClusterMigrationAction},
    connector::{ConnectorAction, ConnectorConfigAction, ConnectorKind},
    consumer_group::ConsumerGroupAction,
    consumer_offset::ConsumerOffsetAction,
    permissions::PermissionsArgs,
    personal_access_token::PersonalAccessTokenAction,
    stream::StreamAction,
    topic::TopicAction,
};
use crate::credentials::IggyCredentials;
use crate::error::{CmdToolError, IggyCmdError};
use crate::logging::Logging;
use args::context::ContextAction;
use args::geo::GeoAction;
use args::message::MessageAction;
use args::metadata::MetadataAction;
use args::partition::PartitionAction;
use args::segment::SegmentAction;
use args::user::UserAction;
use args::{CliOptions, IggyMergedConsoleArgs};
use clap::Parser;
use iggy::client_provider::{self, ClientProviderConfig};
use iggy::clients::client::IggyClient;
use iggy::prelude::{
    Aes256GcmEncryptor, AttestMigration, ClientError, ClusterNodeEndpoint, EncryptorKind,
    MetadataChangesQuery, MigrationDecision, PersonalAccessTokenExpiry, StreamUpdateOptions,
    TopicUpdateOptions, TransportProtocol,
};
use iggy_cli::commands::binary_context::common::{
    ContextConfig, ContextManager, validate_transport,
};
use iggy_cli::commands::binary_context::create_context::CreateContextCmd;
use iggy_cli::commands::binary_context::delete_context::DeleteContextCmd;
use iggy_cli::commands::binary_context::show_context::ShowContextCmd;
use iggy_cli::commands::binary_context::use_context::UseContextCmd;
use iggy_cli::commands::binary_segments::delete_segments::DeleteSegmentsCmd;
use iggy_cli::commands::binary_system::metadata_changes::GetMetadataChangesCmd;
use iggy_cli::commands::binary_system::snapshot::GetSnapshotCmd;
#[cfg(feature = "login-session")]
use iggy_cli::commands::cli_command::DIAGNOSTIC_TARGET;
use iggy_cli::commands::cli_command::{CliCommand, PRINT_TARGET};
use iggy_cli::commands::{
    binary_client::{get_client::GetClientCmd, get_clients::GetClientsCmd},
    binary_cluster::{
        admit_cluster_node::{AdmissionRetry, AdmitClusterNodeCmd, JOIN_SECRET_ENV},
        cancel_cluster_admission::CancelClusterAdmissionCmd,
        get_cluster_members::GetClusterMembersCmd,
        get_cluster_metadata::GetClusterMetadataCmd,
        get_cluster_operation::GetClusterOperationCmd,
        migrate_cluster::{AttestClusterMigrationCmd, ClusterMigrationStep, MigrateClusterCmd},
        place_cluster_partitions::{ClusterPlacement, PlaceClusterPartitionsCmd},
    },
    binary_connectors::{
        client::{ConnectorEndpoint, ConnectorKind as ApiConnectorKind},
        config::{
            ActivateConnectorConfigCmd, CreateConnectorConfigCmd, DeleteConnectorConfigCmd,
            GetConnectorConfigCmd, GetConnectorConfigsCmd, GetConnectorPluginConfigCmd,
        },
        get_connector::GetConnectorCmd,
        get_connectors::GetConnectorsCmd,
        get_transforms::GetTransformsCmd,
        restart_connector::RestartConnectorCmd,
        stats::GetConnectorStatsCmd,
    },
    binary_consumer_groups::{
        create_consumer_group::CreateConsumerGroupCmd,
        delete_consumer_group::DeleteConsumerGroupCmd, get_consumer_group::GetConsumerGroupCmd,
        get_consumer_groups::GetConsumerGroupsCmd,
    },
    binary_consumer_offsets::{
        get_consumer_offset::GetConsumerOffsetCmd, set_consumer_offset::SetConsumerOffsetCmd,
    },
    binary_context::get_contexts::GetContextsCmd,
    binary_geo::retire_origin::RetireGeoOriginCmd,
    binary_message::{poll_messages::PollMessagesCmd, send_messages::SendMessagesCmd},
    binary_partitions::{
        create_partitions::CreatePartitionsCmd, delete_partitions::DeletePartitionsCmd,
        get_partitions::GetPartitionsCmd,
    },
    binary_personal_access_tokens::{
        create_personal_access_token::CreatePersonalAccessTokenCmd,
        delete_personal_access_tokens::DeletePersonalAccessTokenCmd,
        get_personal_access_tokens::GetPersonalAccessTokensCmd,
    },
    binary_streams::{
        create_stream::CreateStreamCmd, delete_stream::DeleteStreamCmd, get_stream::GetStreamCmd,
        get_streams::GetStreamsCmd, update_stream::UpdateStreamCmd,
    },
    binary_system::{me::GetMeCmd, options::DescribeOptionsCmd, ping::PingCmd, stats::GetStatsCmd},
    binary_topics::{
        create_topic::CreateTopicCmd, delete_topic::DeleteTopicCmd, get_topic::GetTopicCmd,
        get_topics::GetTopicsCmd, update_topic::UpdateTopicCmd,
    },
    binary_users::{
        change_password::ChangePasswordCmd,
        create_user::CreateUserCmd,
        delete_user::DeleteUserCmd,
        edit_permissions::{EditPermissionsCmd, PermissionsEdit},
        get_user::GetUserCmd,
        get_users::GetUsersCmd,
        update_permissions::UpdatePermissionsCmd,
        update_user::{UpdateUserCmd, UpdateUserType},
    },
};
use std::env;
use std::error::Error;
use std::str::FromStr;
use std::sync::Arc;
use tracing::{Level, event};

#[cfg(feature = "login-session")]
mod main_login_session {
    pub use crate::args::session::SessionAction;
    pub use iggy_cli::commands::binary_system::session::ensure_default_store;
    pub use iggy_cli::commands::binary_system::session_status::SessionStatusCmd;
    pub use iggy_cli::commands::binary_system::{login::LoginCmd, logout::LogoutCmd};
    pub use iggy_cli::commands::utils::login_session_expiry::LoginSessionExpiry;
}

#[cfg(feature = "login-session")]
use main_login_session::{
    LoginCmd, LoginSessionExpiry, LogoutCmd, SessionAction, SessionStatusCmd, ensure_default_store,
};

const fn connector_kind(kind: ConnectorKind) -> ApiConnectorKind {
    match kind {
        ConnectorKind::Sink => ApiConnectorKind::Sinks,
        ConnectorKind::Source => ApiConnectorKind::Sources,
    }
}

fn connector_endpoint(cli_options: &CliOptions) -> ConnectorEndpoint {
    ConnectorEndpoint {
        api_url: cli_options.connectors_api_url.clone(),
        api_key: cli_options.connectors_api_key.clone(),
        tls_ca_file: cli_options.connectors_tls_ca_file.clone(),
    }
}

fn get_command(
    command: Command,
    cli_options: &CliOptions,
    server_address: &str,
) -> Box<dyn CliCommand> {
    #[warn(clippy::let_and_return)]
    match command {
        Command::Stream(command) => stream_command(command),
        Command::Topic(command) => topic_command(command),
        Command::Partition(command) => partition_command(command),
        Command::Segment(command) => segment_command(command),
        Command::Ping(args) => Box::new(PingCmd::new(args.count)),
        Command::Me => Box::new(GetMeCmd::new()),
        Command::Options(args) => Box::new(DescribeOptionsCmd::new(args.scope)),
        Command::Stats(args) => Box::new(GetStatsCmd::new(cli_options.quiet, args.output.into())),
        Command::Snapshot(args) => Box::new(GetSnapshotCmd::new(
            args.compression,
            args.snapshot_types,
            args.out_dir,
        )),
        Command::Metadata(command) => metadata_command(command),
        Command::Pat(command) => {
            personal_access_token_command(command, cli_options, server_address)
        }
        Command::User(command) => user_command(command),
        Command::Client(command) => client_command(command),
        Command::Cluster(command) => cluster_command(command, cli_options),
        Command::Geo(command) => geo_command(command),
        Command::ConsumerGroup(command) => consumer_group_command(command),
        Command::Message(command) => message_command(command),
        Command::ConsumerOffset(command) => consumer_offset_command(command),
        Command::Context(command) => context_command(command),
        Command::Connector(command) => connector_command(command, cli_options),
        #[cfg(feature = "login-session")]
        Command::Login(login_args) => Box::new(LoginCmd::new(
            server_address.to_string(),
            LoginSessionExpiry::new(login_args.expiry),
        )),
        #[cfg(feature = "login-session")]
        Command::Logout => Box::new(LogoutCmd::new(server_address.to_string())),
        #[cfg(feature = "login-session")]
        Command::Session(command) => session_command(&command, server_address),
    }
}

fn stream_command(command: StreamAction) -> Box<dyn CliCommand> {
    match command {
        StreamAction::Create(args) => Box::new(CreateStreamCmd::new(
            args.name.clone(),
            args.stream_key_file,
        )),
        StreamAction::Delete(args) => Box::new(DeleteStreamCmd::new(args.stream_id)),
        StreamAction::Update(args) => Box::new(UpdateStreamCmd::new(
            args.stream_id.clone(),
            StreamUpdateOptions::from(&args),
        )),
        StreamAction::Get(args) => Box::new(GetStreamCmd::new(
            args.stream_id.clone(),
            args.output.into(),
        )),
        StreamAction::List(args) => Box::new(GetStreamsCmd::new(
            args.list_output.output().into(),
            args.page.into(),
        )),
    }
}

fn topic_command(command: TopicAction) -> Box<dyn CliCommand> {
    match command {
        TopicAction::Create(args) => Box::new(CreateTopicCmd::new(
            args.stream_id.clone(),
            args.partitions_count,
            args.compression_algorithm,
            args.name.clone(),
            args.message_expiry.clone().into(),
            args.max_topic_size,
            args.set.iter().cloned().collect(),
            args.durability,
            args.consumer_offset_durability,
        )),
        TopicAction::Delete(args) => {
            Box::new(DeleteTopicCmd::new(args.stream_id.clone(), args.topic_id))
        }
        TopicAction::Update(args) => Box::new(UpdateTopicCmd::new(
            args.stream_id.clone(),
            args.topic_id.clone(),
            TopicUpdateOptions::from(&args),
        )),
        TopicAction::Get(args) => Box::new(GetTopicCmd::new(
            args.stream_id.clone(),
            args.topic_id.clone(),
            args.output.into(),
        )),
        TopicAction::List(args) => Box::new(GetTopicsCmd::new(
            args.stream_id.clone(),
            args.list_output.output().into(),
            args.page.into(),
        )),
    }
}

fn partition_command(command: PartitionAction) -> Box<dyn CliCommand> {
    match command {
        PartitionAction::Create(args) => Box::new(CreatePartitionsCmd::new(
            args.stream_id.clone(),
            args.topic_id.clone(),
            args.partitions_count,
        )),
        PartitionAction::Delete(args) => Box::new(DeletePartitionsCmd::new(
            args.stream_id.clone(),
            args.topic_id.clone(),
            args.partitions_count,
        )),
        PartitionAction::List(args) => Box::new(GetPartitionsCmd::new(
            args.stream_id,
            args.topic_id,
            args.list_mode.into(),
            args.page.into(),
        )),
    }
}

fn segment_command(command: SegmentAction) -> Box<dyn CliCommand> {
    match command {
        SegmentAction::Delete(args) => Box::new(DeleteSegmentsCmd::new(
            args.stream_id.clone(),
            args.topic_id.clone(),
            args.partition_id,
            args.segments_count,
        )),
    }
}

fn metadata_command(command: MetadataAction) -> Box<dyn CliCommand> {
    match command {
        MetadataAction::Changes(args) => Box::new(GetMetadataChangesCmd::new(
            MetadataChangesQuery::from(&args),
            args.follow,
            args.interval,
        )),
    }
}

fn personal_access_token_command(
    command: PersonalAccessTokenAction,
    cli_options: &CliOptions,
    server_address: &str,
) -> Box<dyn CliCommand> {
    match command {
        PersonalAccessTokenAction::Create(pat_create_args) => {
            Box::new(CreatePersonalAccessTokenCmd::new(
                pat_create_args.name.clone(),
                PersonalAccessTokenExpiry::new(pat_create_args.expiry.clone()),
                cli_options.quiet,
                pat_create_args.store_token,
                server_address.to_string(),
            ))
        }
        PersonalAccessTokenAction::Delete(pat_delete_args) => Box::new(
            DeletePersonalAccessTokenCmd::new(pat_delete_args.name, server_address.to_string()),
        ),
        PersonalAccessTokenAction::List(pat_list_args) => Box::new(
            GetPersonalAccessTokensCmd::new(pat_list_args.list_mode.into()),
        ),
    }
}

fn user_command(command: UserAction) -> Box<dyn CliCommand> {
    match command {
        UserAction::Create(create_args) => Box::new(CreateUserCmd::new(
            create_args.username.clone(),
            create_args.password.clone(),
            create_args.user_status.clone().into(),
            PermissionsArgs::new(
                create_args.global_permissions.clone(),
                create_args.stream_permissions,
            )
            .into(),
        )),
        UserAction::Delete(delete_args) => Box::new(DeleteUserCmd::new(delete_args.user_id)),
        UserAction::Get(get_args) => Box::new(GetUserCmd::new(get_args.user_id)),
        UserAction::List(list_args) => Box::new(GetUsersCmd::new(
            list_args.list_mode.into(),
            list_args.page.into(),
        )),
        UserAction::Name(name_args) => Box::new(UpdateUserCmd::new(
            name_args.user_id.clone(),
            UpdateUserType::Name(name_args.username),
        )),
        UserAction::Status(status_args) => Box::new(UpdateUserCmd::new(
            status_args.user_id.clone(),
            UpdateUserType::Status(status_args.status.into()),
        )),
        UserAction::Password(change_pwd_args) => Box::new(ChangePasswordCmd::new(
            change_pwd_args.user_id,
            change_pwd_args.current_password,
            change_pwd_args.new_password,
        )),
        UserAction::Permissions(permissions_args) => Box::new(UpdatePermissionsCmd::new(
            permissions_args.user_id.clone(),
            PermissionsArgs::new(
                permissions_args.global_permissions.clone(),
                permissions_args.stream_permissions,
            )
            .into(),
        )),
        UserAction::Grant(grant_args) => Box::new(EditPermissionsCmd::new(
            PermissionsEdit::Grant,
            grant_args.user_id,
            grant_args.global_permissions.map(Into::into),
            grant_args
                .stream_permissions
                .unwrap_or_default()
                .into_iter()
                .map(|StreamGrantArg(stream)| (stream.stream_id, stream.permissions))
                .collect(),
        )),
        UserAction::Revoke(revoke_args) => Box::new(EditPermissionsCmd::new(
            PermissionsEdit::Revoke,
            revoke_args.user_id,
            revoke_args.global_permissions.map(Into::into),
            revoke_args
                .stream_permissions
                .unwrap_or_default()
                .into_iter()
                .map(|stream| (stream.stream_id, stream.permissions))
                .collect(),
        )),
    }
}

fn client_command(command: ClientAction) -> Box<dyn CliCommand> {
    match command {
        ClientAction::Get(get_args) => Box::new(GetClientCmd::new(get_args.client_id)),
        ClientAction::List(list_args) => Box::new(GetClientsCmd::new(list_args.list_mode.into())),
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "Cluster subcommands share one exhaustive dispatch table"
)]
fn cluster_command(command: ClusterAction, cli_options: &CliOptions) -> Box<dyn CliCommand> {
    match command {
        ClusterAction::Metadata(args) => {
            Box::new(GetClusterMetadataCmd::new(args.list_mode.into()))
        }
        ClusterAction::Members(args) => Box::new(GetClusterMembersCmd::new(
            args.list_mode.into(),
            args.page.into(),
        )),
        ClusterAction::Operation(args) => Box::new(GetClusterOperationCmd::new(
            args.operation_id,
            args.request_id,
            args.page.into(),
        )),
        ClusterAction::Admit(args) => Box::new(AdmitClusterNodeCmd::new(
            ClusterNodeEndpoint {
                name: args.name.clone(),
                ip: args.host,
                tcp: args.tcp_port,
                quic: args.quic_port,
                http: args.http_port,
                websocket: args.websocket_port,
                replica: args.replica_port,
            },
            args.slot,
            args.rack.clone(),
            args.ttl,
            args.request_id
                .zip(args.secret.clone())
                .zip(args.expires_at)
                .map(|((request_id, secret), expires_at)| AdmissionRetry {
                    request_id,
                    secret,
                    expires_at,
                }),
            cli_options.quiet,
        )),
        ClusterAction::Cancel(args) => Box::new(CancelClusterAdmissionCmd::new(
            args.operation_id,
            args.request_id,
            args.expected_revision,
            cli_options.quiet,
        )),
        ClusterAction::Move(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::Move {
                stream_id: args.stream_id,
                topic_id: args.topic_id,
                partition_id: args.partition_id,
                target_nodes: args.target_nodes.clone(),
                primary_node: args.primary,
            },
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::Evacuate(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::Evacuate(args.node_id),
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::Redistribute(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::Redistribute(args.node_ids.clone()),
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::Replace(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::Replace {
                node_id: args.node_id,
                spare_node_id: args.spare_node_id,
            },
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::Maintain(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::Maintain(args.node_id),
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::PromoteVoters(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::PromoteVoters {
                nodes: args.nodes.clone(),
                primary_node: args.primary,
            },
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::RemoveVoter(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::RemoveVoter {
                node: args.node,
                primary_node: args.primary,
            },
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::ActivateRelease(args) => Box::new(PlaceClusterPartitionsCmd::new(
            ClusterPlacement::ActivateRelease {
                source_level: args.source_level,
                target_level: args.target_level,
                expected_revision: args.expected_revision,
            },
            args.request_id,
            cli_options.quiet,
        )),
        ClusterAction::Migration(action) => migration_command(action, cli_options.quiet),
    }
}

fn migration_command(action: ClusterMigrationAction, quiet: bool) -> Box<dyn CliCommand> {
    let (step, retry) = match action {
        ClusterMigrationAction::Begin(args) => (
            ClusterMigrationStep::Begin {
                verifier: args.verifier,
                target_cluster: args.target_cluster,
                generation: args.generation,
                migration_id: args.migration_id,
            },
            args.retry,
        ),
        ClusterMigrationAction::Seal(args) => (
            ClusterMigrationStep::Seal {
                operation_id: args.operation_id,
                deadline_us: args.deadline_us,
            },
            args.retry,
        ),
        ClusterMigrationAction::Grant(args) => (
            ClusterMigrationStep::Decide {
                proof: Some(args.proof),
                operation_id: args.operation_id,
                decision: MigrationDecision::Grant {
                    evidence: args.evidence,
                    final_manifest: args.final_manifest,
                    target_root: args.target_root,
                },
            },
            args.retry,
        ),
        ClusterMigrationAction::Abort(args) => (
            ClusterMigrationStep::Decide {
                proof: None,
                operation_id: args.operation_id,
                decision: MigrationDecision::Abort,
            },
            args.retry,
        ),
        ClusterMigrationAction::Attest(args) => {
            return Box::new(AttestClusterMigrationCmd::new(
                args.node,
                AttestMigration {
                    operation_id: args.operation_id,
                    challenge: args.challenge,
                },
            ));
        }
    };
    Box::new(MigrateClusterCmd::new(
        step,
        retry.request_id,
        retry.expected_revision,
        quiet,
    ))
}

fn geo_command(command: GeoAction) -> Box<dyn CliCommand> {
    match command {
        GeoAction::Retire(args) => Box::new(RetireGeoOriginCmd::new(args.origin)),
    }
}

fn consumer_group_command(command: ConsumerGroupAction) -> Box<dyn CliCommand> {
    match command {
        ConsumerGroupAction::Create(create_args) => Box::new(CreateConsumerGroupCmd::new(
            create_args.stream_id.clone(),
            create_args.topic_id.clone(),
            create_args.name,
        )),
        ConsumerGroupAction::Delete(delete_args) => Box::new(DeleteConsumerGroupCmd::new(
            delete_args.stream_id.clone(),
            delete_args.topic_id.clone(),
            delete_args.group_id,
        )),
        ConsumerGroupAction::Get(get_args) => Box::new(GetConsumerGroupCmd::new(
            get_args.stream_id.clone(),
            get_args.topic_id.clone(),
            get_args.group_id,
        )),
        ConsumerGroupAction::List(list_args) => Box::new(GetConsumerGroupsCmd::new(
            list_args.stream_id.clone(),
            list_args.topic_id.clone(),
            list_args.list_mode.into(),
            list_args.page.into(),
        )),
    }
}

fn message_command(command: MessageAction) -> Box<dyn CliCommand> {
    match command {
        MessageAction::Send(send_args) => Box::new(SendMessagesCmd::new(
            send_args.stream_id.clone(),
            send_args.topic_id.clone(),
            send_args.partition_id,
            send_args.message_key.clone(),
            send_args.messages.clone(),
            send_args.headers.clone(),
            send_args.input_file,
        )),
        MessageAction::Poll(poll_args) => Box::new(PollMessagesCmd::new(
            poll_args.stream_id.clone(),
            poll_args.topic_id.clone(),
            poll_args.partition_id,
            poll_args.message_count,
            poll_args.auto_commit,
            poll_args.polling_strategy(),
            poll_args.consumer.clone(),
            poll_args.show_headers,
            poll_args.output_file.clone(),
            poll_args.consumer_group.clone(),
            poll_args.follow,
        )),
    }
}

fn consumer_offset_command(command: ConsumerOffsetAction) -> Box<dyn CliCommand> {
    match command {
        ConsumerOffsetAction::Get(get_args) => Box::new(GetConsumerOffsetCmd::new(
            get_args.consumer_id.clone(),
            get_args.stream_id.clone(),
            get_args.topic_id.clone(),
            get_args.partition_id,
            get_args.kind,
        )),
        ConsumerOffsetAction::Set(set_args) => Box::new(SetConsumerOffsetCmd::new(
            set_args.consumer_id.clone(),
            set_args.stream_id.clone(),
            set_args.topic_id.clone(),
            set_args.partition_id,
            set_args.offset,
            set_args.kind,
        )),
    }
}

fn context_command(command: ContextAction) -> Box<dyn CliCommand> {
    match command {
        ContextAction::List(list_args) => Box::new(GetContextsCmd::new(list_args.list_mode.into())),
        ContextAction::Use(use_args) => Box::new(UseContextCmd::new(use_args.context_name)),
        ContextAction::Create(create_args) => {
            let context_name = create_args.context_name.clone();
            let config: ContextConfig = (*create_args).into();
            Box::new(CreateContextCmd::new(context_name, config))
        }
        ContextAction::Delete(delete_args) => {
            Box::new(DeleteContextCmd::new(delete_args.context_name))
        }
        ContextAction::Show(show_args) => Box::new(ShowContextCmd::new(show_args.context_name)),
    }
}

fn connector_command(command: ConnectorAction, cli_options: &CliOptions) -> Box<dyn CliCommand> {
    match command {
        ConnectorAction::List(args) => Box::new(GetConnectorsCmd::new(
            connector_kind(args.kind),
            args.list_mode.into(),
            connector_endpoint(cli_options),
        )),
        ConnectorAction::Get(args) => Box::new(GetConnectorCmd::new(
            connector_kind(args.kind),
            args.key,
            connector_endpoint(cli_options),
        )),
        ConnectorAction::Transforms(args) => Box::new(GetTransformsCmd::new(
            connector_kind(args.kind),
            args.key,
            connector_endpoint(cli_options),
        )),
        ConnectorAction::Restart(args) => Box::new(RestartConnectorCmd::new(
            connector_kind(args.kind),
            args.key,
            connector_endpoint(cli_options),
        )),
        ConnectorAction::Stats => {
            Box::new(GetConnectorStatsCmd::new(connector_endpoint(cli_options)))
        }
        ConnectorAction::Config(action) => match action {
            ConnectorConfigAction::List(args) => Box::new(GetConnectorConfigsCmd::new(
                connector_kind(args.kind),
                args.key,
                connector_endpoint(cli_options),
            )),
            ConnectorConfigAction::Get(args) => Box::new(GetConnectorConfigCmd::new(
                connector_kind(args.kind),
                args.key,
                args.version,
                connector_endpoint(cli_options),
            )),
            ConnectorConfigAction::Plugin(args) => Box::new(GetConnectorPluginConfigCmd::new(
                connector_kind(args.kind),
                args.key,
                args.format,
                connector_endpoint(cli_options),
            )),
            ConnectorConfigAction::Create(args) => Box::new(CreateConnectorConfigCmd::new(
                connector_kind(args.kind),
                args.key,
                args.file,
                connector_endpoint(cli_options),
            )),
            ConnectorConfigAction::Delete(args) => Box::new(DeleteConnectorConfigCmd::new(
                connector_kind(args.kind),
                args.key,
                args.version,
                connector_endpoint(cli_options),
            )),
            ConnectorConfigAction::Activate(args) => Box::new(ActivateConnectorConfigCmd::new(
                connector_kind(args.kind),
                args.key,
                args.version,
                connector_endpoint(cli_options),
            )),
        },
    }
}

#[cfg(feature = "login-session")]
fn session_command(command: &SessionAction, server_address: &str) -> Box<dyn CliCommand> {
    match command {
        SessionAction::Status => Box::new(SessionStatusCmd::new(server_address.to_string())),
    }
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("Error: {err}");
        let mut source = err.source();
        while let Some(cause) = source {
            eprintln!("Caused by: {cause}");
            source = cause.source();
        }
        std::process::exit(1);
    }
}

async fn run() -> Result<(), IggyCmdError> {
    let args = IggyConsoleArgs::parse();

    if let Some(generator) = args.cli.generator {
        IggyConsoleArgs::generate_completion(generator);
        return Ok(());
    }

    let Some(mut command) = args.command.clone() else {
        IggyConsoleArgs::print_overview();
        return Ok(());
    };

    let mut logging = Logging::new();
    let _: &mut Logging = logging.init(args.cli.quiet, args.cli.debug.as_deref());

    // keyring-core 1.x has no implicit default backend. Register one up front
    // so any subcommand that touches `Entry::new` (login, PAT store/delete,
    // token-name lookup) sees the backend regardless of code-path ordering.
    #[cfg(feature = "login-session")]
    if let Err(e) = ensure_default_store() {
        tracing::warn!(target: DIAGNOSTIC_TARGET, "keyring backend unavailable: {e}");
    }

    let mut context_manager = ContextManager::default();
    let active_context = context_manager.get_active_context().await?;
    let merged_args = IggyMergedConsoleArgs::from_context(active_context, args);

    let iggy_args = merged_args.iggy;
    let cli_options = merged_args.cli;

    validate_transport(&iggy_args.transport)?;
    if let Command::Message(MessageAction::Poll(poll_args)) = &command {
        poll_args.validate()?;
        if poll_args.consumer_group.is_some()
            && TransportProtocol::from_str(&iggy_args.transport) == Ok(TransportProtocol::Http)
        {
            return Err(anyhow::anyhow!("--consumer-group is not supported over HTTP").into());
        }
    }
    if let Command::Cluster(ClusterAction::Operation(operation_args)) = &command {
        operation_args.validate()?;
    }
    if let Command::Cluster(ClusterAction::Admit(admit)) = &mut command
        && admit.request_id.is_some()
        && admit.secret.is_none()
    {
        let value = env::var(JOIN_SECRET_ENV)
            .map_err(|_| anyhow::anyhow!("a retry requires --secret or {JOIN_SECRET_ENV}"))?;
        admit.secret = Some(value.parse().map_err(anyhow::Error::from)?);
    }
    let server_address = iggy_args
        .get_server_address()
        .ok_or_else(|| ClientError::InvalidTransport(iggy_args.transport.clone()))?;

    // Get command based on command line arguments
    let mut command = get_command(command, &cli_options, &server_address);

    // Create credentials based on command line arguments and command
    let mut credentials = IggyCredentials::new(
        &cli_options,
        &server_address,
        command.login_required(),
        command.prefer_explicit_credentials(),
    )?;

    let encryptor = if iggy_args.encryption_key.is_empty() {
        None
    } else {
        let encryption_key = Aes256GcmEncryptor::from_base64_key(&iggy_args.encryption_key)
            .map_err(|_| {
                <IggyCmdError as Into<anyhow::Error>>::into(IggyCmdError::CmdToolError(
                    CmdToolError::InvalidEncryptionKey,
                ))
            })?;
        Some(Arc::new(EncryptorKind::Aes256Gcm(encryption_key)))
    };
    let client_provider_config = Arc::new(ClientProviderConfig::from_args_set_autologin(
        iggy_args.clone(),
        false,
    )?);

    let client =
        client_provider::get_raw_client(client_provider_config, command.connection_required())
            .await?;
    let client = IggyClient::create(client, None, encryptor);

    credentials.set_iggy_client(&client);
    credentials.login_user().await?;

    if command.stdout_is_data() {
        if !cli_options.quiet {
            eprintln!("Executing {}", command.explain());
        }
    } else if command.use_tracing() {
        event!(target: PRINT_TARGET, Level::INFO, "Executing {}", command.explain());
    } else {
        println!("Executing {}", command.explain());
    }
    command.execute_with_iggy_client(&client).await?;

    let deleted_token = command.deleted_token();
    tokio::select! {
        logout = credentials.logout_user(deleted_token.as_deref()) => logout?,
        _ = tokio::signal::ctrl_c() => std::process::exit(130),
    }

    Ok(())
}

#[cfg(test)]
mod connector_command_tests {
    use super::*;
    use std::path::PathBuf;

    fn explain(args: &[&str]) -> String {
        let args =
            IggyConsoleArgs::try_parse_from(std::iter::once("iggy").chain(args.iter().copied()))
                .unwrap();
        let command = args.command.unwrap();
        get_command(command, &args.cli, "").explain()
    }

    #[test]
    fn should_build_the_command_for_each_connector_subcommand() {
        let cases = [
            (
                vec!["connector", "list", "sink"],
                "list sinks in table mode",
            ),
            (
                vec!["connector", "list", "source", "-l", "list"],
                "list sources in list mode",
            ),
            (vec!["connector", "get", "sink", "k"], "get sink k"),
            (
                vec!["connector", "transforms", "source", "k"],
                "get transforms of source k",
            ),
            (vec!["connector", "restart", "sink", "k"], "restart sink k"),
            (
                vec!["connector", "stats"],
                "get connectors runtime statistics",
            ),
            (
                vec!["connector", "config", "list", "sink", "k"],
                "list configurations of sink k",
            ),
            (
                vec!["connector", "config", "get", "sink", "k"],
                "get active configuration of sink k",
            ),
            (
                vec!["connector", "config", "get", "source", "k", "-v", "2"],
                "get configuration version 2 of source k",
            ),
            (
                vec!["connector", "config", "plugin", "sink", "k"],
                "get plugin configuration of sink k",
            ),
            (
                vec!["connector", "config", "create", "sink", "k"],
                "create configuration for sink k",
            ),
            (
                vec!["connector", "config", "delete", "sink", "k", "-v", "3"],
                "delete configuration version 3 of sink k",
            ),
            (
                vec!["connector", "config", "activate", "source", "k", "-v", "3"],
                "activate configuration version 3 of source k",
            ),
        ];

        for (args, expected) in cases {
            assert_eq!(explain(&args), expected, "for {args:?}");
        }
    }

    #[test]
    fn should_take_endpoint_from_the_cli_options() {
        let args = IggyConsoleArgs::try_parse_from([
            "iggy",
            "--connectors-api-url",
            "https://runtime:8081",
            "--connectors-api-key",
            "secret",
            "--connectors-tls-ca-file",
            "ca.pem",
            "connector",
            "stats",
        ])
        .unwrap();

        let endpoint = connector_endpoint(&args.cli);

        assert_eq!(endpoint.api_url.as_deref(), Some("https://runtime:8081"));
        assert_eq!(endpoint.api_key.as_deref(), Some("secret"));
        assert_eq!(endpoint.tls_ca_file, Some(PathBuf::from("ca.pem")));
    }

    #[test]
    fn should_map_kinds_to_routes() {
        assert_eq!(connector_kind(ConnectorKind::Sink).path(), "sinks");
        assert_eq!(connector_kind(ConnectorKind::Source).path(), "sources");
    }
}
