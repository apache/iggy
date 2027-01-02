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

use std::path::PathBuf;

use clap::{Args, Command as ClapCommand};
use clap::{Parser, Subcommand};
use clap_complete::{Generator, Shell, generate};
use figlet_rs::FIGlet;

use iggy::prelude::{Args as IggyArgs, ArgsOptional as IggyArgsOptional};
use iggy_cli::commands::binary_context::common::ContextConfig;
use segment::SegmentAction;
use system::SnapshotArgs;

use crate::args::{
    client::ClientAction,
    cluster::ClusterAction,
    connector::ConnectorAction,
    consumer_group::ConsumerGroupAction,
    consumer_offset::ConsumerOffsetAction,
    context::ContextAction,
    geo::GeoAction,
    message::MessageAction,
    metadata::MetadataAction,
    partition::PartitionAction,
    personal_access_token::PersonalAccessTokenAction,
    stream::StreamAction,
    system::{OptionsArgs, PingArgs, StatsArgs},
    topic::TopicAction,
};

#[cfg(feature = "login-session")]
use crate::args::system::LoginArgs;

#[cfg(feature = "login-session")]
use crate::args::session::SessionAction;

use self::user::UserAction;

pub mod client;
pub mod cluster;
pub mod common;
pub mod connector;
pub mod consumer_group;
pub mod consumer_offset;
pub mod context;
pub mod geo;
pub mod message;
pub mod metadata;
pub mod partition;
pub mod permissions;
pub mod personal_access_token;
pub mod segment;
pub mod stream;
pub mod system;
pub mod topic;
pub mod user;

#[cfg(feature = "login-session")]
pub mod session;

static CARGO_BIN_NAME: &str = env!("CARGO_BIN_NAME");
static CARGO_PKG_HOMEPAGE: &str = env!("CARGO_PKG_HOMEPAGE");
static ENV_CONNECTORS_API_KEY: &str = "IGGY_CONNECTORS_API_KEY";

#[derive(Debug, Parser)]
#[command(author, version, about, long_about = None)]
pub struct IggyConsoleArgs {
    #[clap(flatten, verbatim_doc_comment)]
    pub(crate) iggy: IggyArgsOptional,

    #[clap(flatten, verbatim_doc_comment)]
    pub(crate) cli: CliOptions,

    #[clap(subcommand)]
    pub(crate) command: Option<Command>,
}

#[derive(Debug, Parser)]
#[command(author, version, about, long_about = None)]
#[expect(
    clippy::doc_markdown,
    reason = "clap prints these doc comments as help text, where backticks would show"
)]
pub struct CliOptions {
    /// Suppress logging output (command-specific output may remain)
    #[clap(short, long, default_value_t = false)]
    pub(crate) quiet: bool,

    /// Debug mode (verbose printing to given file)
    #[clap(short, long)]
    pub(crate) debug: Option<PathBuf>,

    /// Iggy server username
    ///
    /// When no credential flags are supplied, set both IGGY_USERNAME and
    /// IGGY_PASSWORD. This environment pair does not fill omitted flags.
    #[clap(short, long, group = "credentials", verbatim_doc_comment)]
    pub(crate) username: Option<String>,

    /// Iggy server password
    ///
    /// With --username and no --password, read the password from the terminal
    /// or stdin. IGGY_PASSWORD does not supply a password for --username.
    ///
    /// When no credential flags are supplied, set both IGGY_USERNAME and
    /// IGGY_PASSWORD. This environment pair does not fill omitted flags.
    #[clap(short, long, verbatim_doc_comment)]
    pub(crate) password: Option<String>,

    /// Iggy server personal access token
    ///
    /// Can also be provided with the IGGY_TOKEN environment variable.
    /// An empty IGGY_TOKEN is treated as unset.
    /// Command line credentials take precedence over the environment
    /// variables, and IGGY_TOKEN takes precedence over the IGGY_USERNAME and
    /// IGGY_PASSWORD pair.
    #[clap(short, long, group = "credentials", verbatim_doc_comment)]
    pub(crate) token: Option<String>,

    #[cfg(feature = "login-session")]
    /// Iggy server personal access token name
    ///
    /// When personal access token is created using command line tool and stored
    /// inside platform-specific secure storage its name can be used as a value
    /// for this option without revealing the token value.
    #[clap(short = 'n', long, group = "credentials", verbatim_doc_comment)]
    pub(crate) token_name: Option<String>,

    /// Shell completion generator for iggy command
    ///
    /// Option prints shell completion code on standard output for selected shell.
    /// Redirect standard output to file and follow and use selected shell means
    /// to enable completion for iggy command.
    /// Option cannot be combined with other options.
    ///
    /// Example:
    ///  source <(iggy --generate bash)
    /// or
    ///  iggy --generate bash > iggy_completion.bash
    ///  source iggy_completion.bash
    #[clap(verbatim_doc_comment)]
    #[clap(long = "generate", value_enum)]
    pub(crate) generator: Option<Shell>,

    /// Connectors runtime HTTP API base URL
    ///
    /// Used by the connector commands. Falls back to the active context,
    /// defaulting to http://localhost:8081.
    #[clap(long, verbatim_doc_comment)]
    pub(crate) connectors_api_url: Option<String>,

    /// Connectors runtime HTTP API key
    ///
    /// Sent as the api-key header. Falls back to IGGY_CONNECTORS_API_KEY,
    /// then to the active context. When no key is set and the runtime
    /// answers 401 on a terminal, the key is prompted for and the request
    /// retried once.
    #[clap(long, verbatim_doc_comment)]
    pub(crate) connectors_api_key: Option<String>,

    /// CA certificate file for a connectors runtime that uses TLS
    #[clap(long)]
    pub(crate) connectors_tls_ca_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// stream operations
    #[command(subcommand, visible_alias = "s")]
    Stream(StreamAction),
    /// topic operations
    #[command(subcommand, visible_alias = "t")]
    Topic(TopicAction),
    /// partition operations
    #[command(subcommand, visible_alias = "p")]
    Partition(PartitionAction),
    /// segments operations
    #[command(subcommand, visible_alias = "seg")]
    Segment(SegmentAction),
    /// ping iggy server
    ///
    /// Check if iggy server is up and running and what's the response ping response time
    #[clap(verbatim_doc_comment)]
    Ping(PingArgs),
    /// get current client info
    ///
    /// Command connects to Iggy server and collects client info like client ID, user ID
    /// client address as seen by the server and protocol type.
    #[clap(verbatim_doc_comment)]
    Me,
    /// list the option catalog of a resource scope
    ///
    /// Prints the server's option catalog for one scope (topic, stream, user):
    /// every key, the kind its default is reported in, that default, and what a
    /// client may do with it (create only, updatable, resettable, read only,
    /// secret, critical). Create-only keys go to `--set` on topic create,
    /// updatable keys to `--set` and `--reset` on topic and stream update.
    #[clap(verbatim_doc_comment)]
    Options(OptionsArgs),
    /// get iggy server statistics
    ///
    /// Collect basic Iggy server statistics like number of streams, topics, partitions, etc.
    /// Server OS name, version, etc. are also collected.
    #[clap(verbatim_doc_comment)]
    Stats(StatsArgs),
    /// collect iggy server troubleshooting data
    #[clap(verbatim_doc_comment)]
    Snapshot(SnapshotArgs),
    /// metadata change log operations
    #[command(subcommand, visible_alias = "md")]
    Metadata(MetadataAction),
    /// personal access token operations
    #[command(subcommand)]
    Pat(PersonalAccessTokenAction),
    /// user operations
    #[command(subcommand, visible_alias = "u")]
    User(UserAction),
    /// client operations
    #[command(subcommand, visible_alias = "c")]
    Client(ClientAction),
    /// cluster operations
    #[command(subcommand, visible_alias = "cl")]
    Cluster(ClusterAction),
    /// geo peer operations
    #[command(subcommand)]
    Geo(GeoAction),
    /// consumer group operations
    #[command(subcommand, visible_alias = "g")]
    ConsumerGroup(ConsumerGroupAction),
    /// consumer offset operations
    #[command(subcommand, visible_alias = "o")]
    ConsumerOffset(ConsumerOffsetAction),
    /// message operations
    #[command(subcommand, visible_alias = "m")]
    Message(MessageAction),
    /// context operations
    #[command(subcommand, visible_alias = "ctx")]
    Context(ContextAction),
    /// connectors runtime operations
    #[command(subcommand, visible_alias = "conn")]
    Connector(ConnectorAction),
    #[cfg(feature = "login-session")]
    /// login to Iggy server
    ///
    /// Command logs in to Iggy server using provided credentials and stores session token
    /// in platform-specific secure storage. Session token is used for authentication in
    /// subsequent commands until logout command is executed.
    #[clap(verbatim_doc_comment, visible_alias = "li")]
    Login(LoginArgs),
    #[cfg(feature = "login-session")]
    /// logout from Iggy server
    ///
    /// Command logs out from Iggy server and removes session token from platform-specific
    /// secure storage. After logout command is executed, user needs to log in again to
    /// execute any command that requires authentication.
    #[clap(verbatim_doc_comment, visible_alias = "lo")]
    Logout,
    #[cfg(feature = "login-session")]
    /// login session operations
    #[command(subcommand, visible_alias = "sess")]
    Session(SessionAction),
}

impl IggyConsoleArgs {
    pub(crate) fn generate_completion<G: Generator>(generator: G) {
        generate(
            generator,
            &mut Self::augment_args_for_update(
                ClapCommand::new(CARGO_BIN_NAME).bin_name(CARGO_BIN_NAME),
            ),
            CARGO_BIN_NAME,
            &mut std::io::stdout(),
        );
    }

    #[expect(
        clippy::unwrap_used,
        reason = "the root help always has an Options section, and the built-in standard font parses and draws every ASCII character"
    )]
    pub(crate) fn print_overview() {
        let mut cli = Self::augment_args_for_update(
            ClapCommand::new(CARGO_BIN_NAME).bin_name(CARGO_BIN_NAME),
        );

        let full_help = cli.render_help().to_string();
        let help = full_help.replace(
            &full_help[full_help.find("Options:").unwrap()..full_help.len()],
            "",
        );

        let standard_font = FIGlet::standard().unwrap();
        let figure = standard_font.convert("Iggy CLI").unwrap();

        println!("{figure}");
        println!("{help}");
        println!("Run '{CARGO_BIN_NAME} --help' for full help message.");
        println!("Run '{CARGO_BIN_NAME} COMMAND --help' for more information on a command.");
        println!();
        println!("For more help on what's Iggy and how to use it, head to {CARGO_PKG_HOMEPAGE}");
    }
}

pub struct IggyMergedConsoleArgs {
    pub iggy: IggyArgs,
    pub cli: CliOptions,
}

impl IggyMergedConsoleArgs {
    pub fn from_context(context: ContextConfig, args: IggyConsoleArgs) -> Self {
        let merged_cli_options = CliOptions {
            quiet: args.cli.quiet,
            debug: args.cli.debug,
            username: args.cli.username.or(context.username),
            password: args.cli.password.or(context.password),
            token: args.cli.token.or(context.token),
            #[cfg(feature = "login-session")]
            token_name: args.cli.token_name.or(context.token_name),
            generator: args.cli.generator,
            connectors_api_url: args.cli.connectors_api_url.or(context.connectors_api_url),
            connectors_api_key: resolve_connectors_api_key(
                args.cli.connectors_api_key,
                std::env::var(ENV_CONNECTORS_API_KEY).ok(),
                context.connectors_api_key,
            ),
            connectors_tls_ca_file: args
                .cli
                .connectors_tls_ca_file
                .or_else(|| context.connectors_tls_ca_file.map(PathBuf::from)),
        };

        Self {
            iggy: IggyArgs::from(vec![context.iggy, args.iggy]),
            cli: merged_cli_options,
        }
    }
}

#[cfg(test)]
mod output_tests {
    use super::IggyConsoleArgs;
    use clap::Parser;

    #[test]
    fn given_stream_and_topic_output_options_when_parsed_should_accept_supported_formats() {
        for args in [
            vec!["iggy", "stream", "get", "sample", "-o", "json"],
            vec![
                "iggy", "topic", "get", "sample", "topic", "--output", "json",
            ],
            vec!["iggy", "stream", "list", "--output", "table"],
            vec!["iggy", "stream", "list", "--output", "list"],
            vec!["iggy", "stream", "list", "--output", "json"],
            vec!["iggy", "stream", "list", "--list-mode", "list"],
            vec!["iggy", "topic", "list", "sample", "--output", "json"],
            vec!["iggy", "topic", "list", "sample", "-l", "table"],
        ] {
            assert!(IggyConsoleArgs::try_parse_from(&args).is_ok(), "{args:?}");
        }
    }

    #[test]
    fn given_conflicting_or_invalid_output_options_when_parsed_should_reject_them() {
        for args in [
            vec!["iggy", "stream", "list", "-l", "list", "-o", "json"],
            vec![
                "iggy", "topic", "list", "sample", "-l", "table", "-o", "json",
            ],
            vec!["iggy", "stream", "get", "sample", "-o", "list"],
            vec!["iggy", "topic", "get", "sample", "topic", "-o", "toml"],
        ] {
            assert!(IggyConsoleArgs::try_parse_from(&args).is_err(), "{args:?}");
        }
    }
}

/// Flag first, then the environment, then the saved context. An empty
/// value counts as unset.
fn resolve_connectors_api_key(
    flag: Option<String>,
    env: Option<String>,
    context: Option<String>,
) -> Option<String> {
    [flag, env, context]
        .into_iter()
        .flatten()
        .find(|key| !key.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;

    fn key(value: &str) -> String {
        value.to_string()
    }

    #[test]
    fn should_prefer_flag_over_env_over_context() {
        assert_eq!(
            resolve_connectors_api_key(Some(key("flag")), Some(key("env")), Some(key("context"))),
            Some(key("flag"))
        );
        assert_eq!(
            resolve_connectors_api_key(None, Some(key("env")), Some(key("context"))),
            Some(key("env"))
        );
        assert_eq!(
            resolve_connectors_api_key(None, None, Some(key("context"))),
            Some(key("context"))
        );
        assert_eq!(resolve_connectors_api_key(None, None, None), None);
    }

    #[test]
    fn should_ignore_empty_env_key() {
        assert_eq!(
            resolve_connectors_api_key(None, Some(key("")), Some(key("context"))),
            Some(key("context"))
        );
    }

    #[test]
    fn should_ignore_empty_flag_and_context_keys() {
        assert_eq!(
            resolve_connectors_api_key(Some(key("")), Some(key("env")), Some(key("context"))),
            Some(key("env"))
        );
        assert_eq!(resolve_connectors_api_key(None, None, Some(key(""))), None);
    }

    #[test]
    fn should_reject_removed_stream_and_topic_id_flags() {
        for args in [
            vec!["iggy", "stream", "create", "-s", "1", "prod"],
            vec!["iggy", "stream", "create", "--stream-id", "1", "prod"],
            vec![
                "iggy", "topic", "create", "-t", "1", "prod", "events", "2", "none",
            ],
            vec![
                "iggy",
                "topic",
                "create",
                "--topic-id",
                "1",
                "prod",
                "events",
                "2",
                "none",
            ],
        ] {
            let error = IggyConsoleArgs::try_parse_from(&args).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::UnknownArgument, "{args:?}");
        }
    }

    #[test]
    fn should_reject_grant_and_revoke_without_permissions() {
        for action in ["grant", "revoke"] {
            let error =
                IggyConsoleArgs::try_parse_from(["iggy", "user", action, "reader"]).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument, "{action}");
        }
    }
}
