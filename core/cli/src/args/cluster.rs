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

use crate::args::common::{ListMode, PageArgs};
use clap::{Args, Subcommand};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_common::{ClusterRequestId, IggyDuration, JoinGrantSecret, MAX_ADMISSION_TTL_US};
use std::net::IpAddr;

#[derive(Debug, Clone, Subcommand)]
pub(crate) enum ClusterAction {
    /// Get cluster metadata
    #[clap(visible_alias = "m")]
    Metadata(ClusterMetadataArgs),
    /// List the cluster's nodes and what the answering node observed of them
    ///
    /// Only the metadata primary holds fresh evidence. Any other node
    /// reports every peer as unknown. HTTP reads need the metadata primary or an active relay.
    ///
    /// Examples
    ///  iggy cluster members
    ///  iggy cluster members --limit 10 --after pg1_AQMAAAAAAAAA
    #[clap(verbatim_doc_comment, visible_alias = "mem")]
    Members(ClusterMembersArgs),
    /// Show a cluster operation, the one in progress by default
    ///
    /// The partition groups follow in ascending namespace order only,
    /// so --desc is refused. HTTP reads need the metadata primary or an active relay.
    ///
    /// Examples
    ///  iggy cluster operation
    ///  iggy cluster operation --operation-id 42 --limit 50
    ///  iggy cluster operation --request-id 0123456789abcdef0123456789abcdef
    #[clap(verbatim_doc_comment, visible_alias = "op")]
    Operation(ClusterOperationArgs),
    /// Admit a node absent from the static roster as a nonvoting learner
    ///
    /// Mints the join secret and prints it with the request id and the
    /// expiry before it sends the request, also with --quiet. The joining
    /// node reads the secret from its join settings. Repeat a lost request
    /// with the same request id, secret and expiry.
    ///
    /// Examples
    ///  iggy cluster admit joiner 10.0.0.9 8091 --tcp-port 8090
    #[clap(verbatim_doc_comment, visible_alias = "a")]
    Admit(ClusterAdmitArgs),
    /// Cancel a pending admission and revoke its grant
    ///
    /// Prints the request id before it sends the request. Repeat a lost
    /// request with the same request id.
    ///
    /// Examples
    ///  iggy cluster cancel 42
    #[clap(verbatim_doc_comment)]
    Cancel(ClusterCancelArgs),
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ClusterMetadataArgs {
    #[clap(short, long, value_enum, default_value_t = ListMode::Table)]
    pub(crate) list_mode: ListMode,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ClusterMembersArgs {
    /// List mode (table or list)
    #[clap(short, long, value_enum, default_value_t = ListMode::Table)]
    pub(crate) list_mode: ListMode,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ClusterOperationArgs {
    /// The operation with this id
    #[clap(long, conflicts_with = "request_id")]
    pub(crate) operation_id: Option<u64>,
    /// The operation this request started, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

impl ClusterOperationArgs {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        if self.page.desc {
            anyhow::bail!(
                "--desc is refused, the groups of a cluster operation follow in ascending namespace order only"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ClusterAdmitArgs {
    /// Name of the joining node
    pub(crate) name: String,
    /// Replica plane address of the joining node, a literal IP
    pub(crate) ip: IpAddr,
    /// Replica port of the joining node
    pub(crate) replica_port: u16,
    /// TCP client port, 0 when not served
    #[clap(long, default_value_t = 0)]
    pub(crate) tcp_port: u16,
    /// QUIC client port, 0 when not served
    #[clap(long, default_value_t = 0)]
    pub(crate) quic_port: u16,
    /// HTTP client port, 0 when not served
    #[clap(long, default_value_t = 0)]
    pub(crate) http_port: u16,
    /// WebSocket client port, 0 when not served
    #[clap(long, default_value_t = 0)]
    pub(crate) websocket_port: u16,
    /// Slot of the joining node, the lowest free one when absent
    #[clap(short, long, value_parser = clap::value_parser!(u8).range(..i64::from(CLUSTER_NODE_SLOTS)))]
    pub(crate) slot: Option<u8>,
    /// Failure domain of the joining node
    #[clap(long)]
    pub(crate) rack: Option<String>,
    /// How long the grant stays valid, for example 1h, at most 7 days
    #[clap(long, default_value = "1h", value_parser = admission_ttl)]
    pub(crate) ttl: IggyDuration,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(long, requires_all = ["secret", "expires_at"])]
    pub(crate) request_id: Option<ClusterRequestId>,
    /// Join secret of the earlier attempt, 64 hex characters
    #[clap(
        long,
        requires = "request_id",
        env = "IGGY_CLUSTER_JOIN_SECRET",
        hide_env_values = true
    )]
    pub(crate) secret: Option<JoinGrantSecret>,
    /// Expiry of the earlier attempt in microseconds since the epoch
    #[clap(long, requires = "request_id")]
    pub(crate) expires_at: Option<u64>,
}

fn admission_ttl(value: &str) -> Result<IggyDuration, String> {
    let ttl = value
        .parse::<IggyDuration>()
        .map_err(|error| error.to_string())?;
    if ttl.as_micros() == 0 || ttl.get_duration().as_micros() > u128::from(MAX_ADMISSION_TTL_US) {
        return Err("the admission TTL must be positive and at most 7 days".into());
    }
    Ok(ttl)
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ClusterCancelArgs {
    /// Id of the pending admission
    pub(crate) operation_id: u64,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::{Command, IggyConsoleArgs};
    use clap::Parser;
    use clap::error::ErrorKind;
    use iggy::prelude::{NamedPageQuery, PageCursor, PageQuery};
    use iggy_binary_protocol::primitives::page::WirePageCursor;
    use iggy_cli::commands::utils::list_rows::ListRows;

    const CURSOR: &str = "pg1_AQMAAAAAAAAA";
    const REQUEST_ID: &str = "0123456789abcdef0123456789abcdef";
    const SECRET: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

    #[test]
    fn given_page_flags_when_parsing_members_should_read_the_shared_page_flags() {
        let action = parse(&[
            "members", "-l", "list", "--desc", "--limit", "10", "--after", CURSOR,
        ])
        .expect("the shared page flags parse");
        let ClusterAction::Members(args) = action else {
            panic!("expected cluster members, got {action:?}");
        };

        assert!(matches!(args.list_mode, ListMode::List));
        let rows = ListRows::from(args.page);
        assert_eq!(
            rows.query,
            NamedPageQuery::from(PageQuery {
                descending: true,
                cursor: Some(PageCursor::from(WirePageCursor::Id(3))),
                ..PageQuery::default()
            })
        );
        assert_eq!(rows.row_limit, Some(10));
    }

    #[test]
    fn given_page_flags_when_parsing_operation_should_read_the_shared_page_flags() {
        let action = parse(&[
            "operation",
            "--operation-id",
            "42",
            "--limit",
            "50",
            "--after",
            CURSOR,
        ])
        .expect("the shared page flags parse");
        let ClusterAction::Operation(args) = action else {
            panic!("expected cluster operation, got {action:?}");
        };

        assert!(args.validate().is_ok());
        assert_eq!(args.operation_id, Some(42));
        assert_eq!(ListRows::from(args.page).row_limit, Some(50));
    }

    #[test]
    fn given_desc_when_validating_operation_should_fail() {
        let action = parse(&["operation", "--desc"]).expect("--desc parses");
        let ClusterAction::Operation(args) = action else {
            panic!("expected cluster operation, got {action:?}");
        };

        assert!(args.validate().is_err());
    }

    #[test]
    fn given_an_admission_ttl_when_parsing_should_enforce_the_seven_day_limit() {
        let admit = |ttl| parse(&["admit", "joiner", "10.0.0.9", "8091", "--ttl", ttl]);
        assert!(admit("7days").is_ok());
        for ttl in ["7days 1us", "0", "unlimited"] {
            assert!(
                admit(ttl)
                    .unwrap_err()
                    .to_string()
                    .contains("at most 7 days")
            );
        }
    }

    #[test]
    fn given_retry_flag_without_request_id_when_parsing_admit_should_fail() {
        for retry_flag in [["--secret", SECRET], ["--expires-at", "1"]] {
            let error = parse(
                &[
                    ["admit", "joiner", "10.0.0.9", "8091"].as_slice(),
                    retry_flag.as_slice(),
                ]
                .concat(),
            )
            .expect_err("a retry flag needs --request-id");

            assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        }
    }

    #[test]
    fn given_request_id_secret_and_expiry_when_parsing_admit_should_keep_the_retry() {
        let action = parse(&[
            "admit",
            "joiner",
            "10.0.0.9",
            "8091",
            "--request-id",
            REQUEST_ID,
            "--secret",
            SECRET,
            "--expires-at",
            "1",
        ])
        .expect("a full retry parses");
        let ClusterAction::Admit(args) = action else {
            panic!("expected cluster admit, got {action:?}");
        };

        assert_eq!(
            (
                args.request_id.map(|id| id.to_string()),
                args.secret.map(|secret| secret.expose_hex()),
                args.expires_at
            ),
            (
                Some(REQUEST_ID.to_owned()),
                Some(SECRET.to_owned()),
                Some(1)
            )
        );
    }

    #[test]
    fn given_invalid_admission_inputs_when_parsing_should_fail_before_login() {
        for args in [
            vec!["admit", "node", "host", "8091"],
            vec!["admit", "node", "127.0.0.1", "8091", "--slot", "32"],
            vec!["operation", "--request-id", "invalid"],
            vec!["cancel", "42", "--request-id", "invalid"],
            vec![
                "admit",
                "node",
                "127.0.0.1",
                "8091",
                "--request-id",
                REQUEST_ID,
                "--expires-at",
                "1",
                "--secret",
                "invalid",
            ],
        ] {
            assert!(parse(&args).is_err(), "{args:?}");
        }
    }

    fn parse(arguments: &[&str]) -> Result<ClusterAction, clap::Error> {
        let parsed = IggyConsoleArgs::try_parse_from(["iggy", "cluster"].iter().chain(arguments))?;
        match parsed.command {
            Some(Command::Cluster(action)) => Ok(action),
            other => panic!("expected a cluster command, got {other:?}"),
        }
    }
}
