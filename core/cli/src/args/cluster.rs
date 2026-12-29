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
use clap::{ArgGroup, Args, Subcommand};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_common::{
    AdvertisedAddress, ClusterNodeId, ClusterRequestId, ClusterUid, IggyDuration, JoinGrantSecret,
    MAX_ADMISSION_TTL_US, MigrationDigest, MigrationId, MigrationSignature, ReplicaEndpointError,
};
use std::net::IpAddr;

#[derive(Debug, Clone, Subcommand)]
#[expect(
    clippy::doc_markdown,
    reason = "clap prints these doc comments as help text, where backticks would show"
)]
pub enum ClusterAction {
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
    /// with every argument unchanged, including the request id, secret and expiry.
    ///
    /// Examples
    ///  iggy cluster admit joiner 10.0.0.9 8091 --tcp-port 8090
    #[clap(verbatim_doc_comment, visible_alias = "a")]
    Admit(ClusterAdmitArgs),
    /// Request to cancel a cluster operation that has not taken effect yet
    ///
    /// A cancelled admission loses its grant. A cancelled evacuation,
    /// redistribution or replacement starts no more moves, the moves it
    /// started run to completion. A cancelled maintenance window closes.
    /// A partition move or a change of the metadata voters can be cancelled
    /// until it cuts over, and a release activation until its dispatch is
    /// authorised.
    /// The server refuses to cancel a move that holds copies retained from an
    /// earlier move. A move can also still cut over after the server accepts
    /// its cancellation. Follow it with iggy cluster operation --operation-id
    /// until its state is final.
    /// Prints the request id before it sends the request. Repeat a lost
    /// request with the same request id.
    ///
    /// Examples
    ///  iggy cluster cancel 42
    #[clap(verbatim_doc_comment)]
    Cancel(ClusterCancelArgs),
    /// Move one partition to another ordered set of as many nodes
    ///
    /// Examples
    ///  iggy cluster move 0 0 1 0,1,3 --primary 3
    #[clap(verbatim_doc_comment)]
    Move(ClusterMoveArgs),
    /// Move every copy off a node, then retire it
    ///
    /// The operation completes once no partition stores the node. Its
    /// status then reports the removal, the proof that the disk may go.
    ///
    /// Examples
    ///  iggy cluster evacuate 2
    #[clap(verbatim_doc_comment)]
    Evacuate(ClusterNodeArgs),
    /// Spread copies onto nodes that joined with their disks recorded
    ///
    /// Examples
    ///  iggy cluster redistribute 3 4
    #[clap(verbatim_doc_comment)]
    Redistribute(ClusterRedistributeArgs),
    /// Move every copy of a node to a spare node that stores nothing
    ///
    /// Examples
    ///  iggy cluster replace 2 5
    #[clap(verbatim_doc_comment)]
    Replace(ClusterReplaceArgs),
    /// Open a maintenance window on a node and assess whether it may stop
    ///
    /// The node hands off its primaries and takes no new partition. The
    /// operation's stop status is a live assessment, read it again right
    /// before stopping the node. Cancel the operation to close the window.
    ///
    /// Examples
    ///  iggy cluster maintain 1
    #[clap(verbatim_doc_comment)]
    Maintain(ClusterNodeArgs),
    /// Make bound learners voters of the metadata group
    ///
    /// The learners join after the voters the group has. The primary node
    /// leads the new configuration first.
    ///
    /// Examples
    ///  iggy cluster promote-voters 3 4 --primary 0
    #[clap(verbatim_doc_comment)]
    PromoteVoters(ClusterPromoteVotersArgs),
    /// Take one node out of the voters of the metadata group
    ///
    /// The node stays a member of the cluster. The primary node, one of the
    /// voters that stay, leads the new configuration first.
    ///
    /// Examples
    ///  iggy cluster remove-voter 2 --primary 0
    #[clap(verbatim_doc_comment)]
    RemoveVoter(ClusterRemoveVoterArgs),
    /// Activate a release behavior level
    ActivateRelease(ClusterActivateReleaseArgs),
    /// Export this cluster to another cluster
    ///
    /// Examples
    ///  iggy cluster migration begin 000000000000000000000000000000bb 1 --verifier VERIFIER
    ///  iggy cluster migration seal 12 --deadline-us 1800000000000000
    ///  iggy cluster migration grant 12 --evidence DIGEST --final-manifest DIGEST --target-root DIGEST --proof SIGNATURE
    ///  iggy cluster migration abort 12
    ///  iggy cluster migration attest 12 CHALLENGE --node 1
    #[clap(verbatim_doc_comment, subcommand)]
    Migration(ClusterMigrationAction),
}

/// The steps of a migration export.
#[derive(Debug, Clone, Subcommand)]
pub enum ClusterMigrationAction {
    /// Freeze the catalog and start an export to the target cluster
    Begin(ClusterMigrationBeginArgs),
    /// Seal every partition of an export, stopping application writes
    Seal(ClusterMigrationSealArgs),
    /// Grant a sealed export to the prepared target cluster
    Grant(ClusterMigrationGrantArgs),
    /// Abort an export and unseal every partition
    Abort(ClusterMigrationStepArgs),
    /// Ask the replica selected by --node to attest the decision it applied
    Attest(ClusterMigrationAttestArgs),
}

/// Arguments for the start of an export.
#[derive(Debug, Clone, Args)]
#[command(group = ArgGroup::new("migration_retry").arg("request_id").requires("migration_id"))]
pub struct ClusterMigrationBeginArgs {
    /// Ed25519 public key for the preparation proof, 64 hex characters
    #[clap(long)]
    pub(crate) verifier: MigrationDigest,
    /// Uid of the target cluster, 32 hex characters
    pub(crate) target_cluster: ClusterUid,
    /// Attempt number, above every finished attempt of this cluster
    pub(crate) generation: u64,
    /// Identity of the migration, 32 hex characters, generated when absent
    #[clap(long)]
    pub(crate) migration_id: Option<MigrationId>,
    #[clap(flatten)]
    pub(crate) retry: ClusterMigrationRetryArgs,
}

/// Arguments for sealing an export.
#[derive(Debug, Clone, Args)]
pub struct ClusterMigrationSealArgs {
    /// Id of the export operation
    pub(crate) operation_id: u64,
    /// Absolute write-pause deadline in Unix microseconds
    #[clap(long)]
    pub(crate) deadline_us: Option<u64>,
    #[clap(flatten)]
    pub(crate) retry: ClusterMigrationRetryArgs,
}

/// Arguments for a step on one export.
#[derive(Debug, Clone, Args)]
pub struct ClusterMigrationStepArgs {
    /// Id of the export operation
    pub(crate) operation_id: u64,
    #[clap(flatten)]
    pub(crate) retry: ClusterMigrationRetryArgs,
}

/// Arguments for the grant of an export.
#[derive(Debug, Clone, Args)]
pub struct ClusterMigrationGrantArgs {
    /// Signature of the destination preparation, 128 hex characters
    #[clap(long)]
    pub(crate) proof: MigrationSignature,
    /// Id of the export operation
    pub(crate) operation_id: u64,
    /// Digest of the archived grant evidence, 64 hex characters
    #[clap(long)]
    pub(crate) evidence: MigrationDigest,
    /// Final manifest digest recorded when the export sealed, 64 hex characters
    #[clap(long)]
    pub(crate) final_manifest: MigrationDigest,
    /// Root the target recomputed from its readback, 64 hex characters
    #[clap(long)]
    pub(crate) target_root: MigrationDigest,
    #[clap(flatten)]
    pub(crate) retry: ClusterMigrationRetryArgs,
}

/// Arguments for an attestation request.
#[derive(Debug, Clone, Args)]
pub struct ClusterMigrationAttestArgs {
    /// Id of the export operation
    pub(crate) operation_id: u64,
    /// Fresh nonzero challenge of the verifier, 64 hex characters
    pub(crate) challenge: MigrationDigest,
    /// Node that attests, one of the metadata voters
    #[clap(long, value_parser = node_id)]
    pub(crate) node: ClusterNodeId,
}

/// The identity of an earlier attempt to repeat.
#[derive(Debug, Clone, Args)]
pub struct ClusterMigrationRetryArgs {
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long, requires = "expected_revision")]
    pub(crate) request_id: Option<ClusterRequestId>,
    /// Revision of that earlier attempt
    #[clap(long)]
    pub(crate) expected_revision: Option<u64>,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterMetadataArgs {
    #[clap(short, long, value_enum, default_value_t = ListMode::Table)]
    pub(crate) list_mode: ListMode,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterMembersArgs {
    /// List mode (table or list)
    #[clap(short, long, value_enum, default_value_t = ListMode::Table)]
    pub(crate) list_mode: ListMode,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterOperationArgs {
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

fn admission_host(text: &str) -> Result<String, ReplicaEndpointError> {
    let host = AdvertisedAddress::replica_host(text)?;
    // The request fingerprint includes the old CLI's IpAddr spelling, even
    // for IPv4-mapped IPv6. The server canonicalizes the stored endpoint.
    Ok(text
        .parse::<IpAddr>()
        .map_or_else(|_| host.to_string(), |ip| ip.to_string()))
}

#[derive(Debug, Clone, Args)]
pub struct ClusterAdmitArgs {
    /// Name of the joining node
    pub(crate) name: String,
    /// Replica plane host of the joining node, a literal IP or DNS name
    #[clap(value_parser = admission_host)]
    pub(crate) host: String,
    /// Replica port of the joining node
    #[clap(value_parser = clap::value_parser!(u16).range(1..))]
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
    #[clap(short, long, requires = "expires_at")]
    pub(crate) request_id: Option<ClusterRequestId>,
    /// Join secret of the earlier attempt, 64 hex characters
    #[clap(long, requires = "request_id")]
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
pub struct ClusterMoveArgs {
    /// Stream id of the partition
    pub(crate) stream_id: u32,
    /// Topic id of the partition
    pub(crate) topic_id: u32,
    /// Partition id
    pub(crate) partition_id: u32,
    /// Nodes that store the partition once the move completes, in member order
    #[clap(value_delimiter = ',', required = true, value_parser = node_id)]
    pub(crate) target_nodes: Vec<ClusterNodeId>,
    /// Target node that leads the target configuration first
    #[clap(long, value_parser = node_id)]
    pub(crate) primary: ClusterNodeId,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterNodeArgs {
    /// Node id
    #[clap(value_parser = node_id)]
    pub(crate) node_id: ClusterNodeId,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterRedistributeArgs {
    /// New nodes, each once
    #[clap(required = true, value_parser = node_id)]
    pub(crate) node_ids: Vec<ClusterNodeId>,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

#[derive(Debug, Clone, Args)]
#[expect(
    clippy::struct_field_names,
    reason = "clap derives operator-facing argument names from these fields"
)]
pub struct ClusterReplaceArgs {
    /// Node whose copies move
    #[clap(value_parser = node_id)]
    pub(crate) node_id: ClusterNodeId,
    /// Spare node that takes them
    #[clap(value_parser = node_id)]
    pub(crate) spare_node_id: ClusterNodeId,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterPromoteVotersArgs {
    /// Bound learners that become voters, each once
    #[clap(value_delimiter = ',', required = true, value_parser = node_id)]
    pub(crate) nodes: Vec<ClusterNodeId>,
    /// Voter that leads the new configuration first
    #[clap(long, value_parser = node_id)]
    pub(crate) primary: ClusterNodeId,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

#[derive(Debug, Clone, Args)]
pub struct ClusterRemoveVoterArgs {
    /// Voter that leaves the metadata group
    #[clap(value_parser = node_id)]
    pub(crate) node: ClusterNodeId,
    /// Voter that stays and leads the new configuration first
    #[clap(long, value_parser = node_id)]
    pub(crate) primary: ClusterNodeId,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

/// Arguments for a release activation request.
#[derive(Debug, Clone, Args)]
pub struct ClusterActivateReleaseArgs {
    pub(crate) source_level: u32,
    pub(crate) target_level: u32,
    #[clap(long)]
    pub(crate) expected_revision: u64,
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
}

fn node_id(value: &str) -> Result<ClusterNodeId, String> {
    let node = value.parse::<u8>().map_err(|error| error.to_string())?;
    ClusterNodeId::try_from(node).map_err(|_| format!("a node id is below {CLUSTER_NODE_SLOTS}"))
}

#[derive(Debug, Clone, Args)]
pub struct ClusterCancelArgs {
    /// Id of the operation to cancel
    pub(crate) operation_id: u64,
    /// Request id of an earlier attempt to repeat, 32 hex characters
    #[clap(short, long)]
    pub(crate) request_id: Option<ClusterRequestId>,
    #[clap(long)]
    pub(crate) expected_revision: Option<u64>,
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
    fn given_mapped_ipv6_when_retrying_admit_should_keep_the_original_wire_host() {
        let action = parse(&[
            "admit",
            "joiner",
            "::ffff:a00:9",
            "8091",
            "--request-id",
            REQUEST_ID,
            "--secret",
            SECRET,
            "--expires-at",
            "1",
        ])
        .unwrap();
        let ClusterAction::Admit(args) = action else {
            panic!("expected cluster admit");
        };
        assert_eq!(args.host, "::ffff:10.0.0.9");
    }

    #[test]
    fn given_request_id_secret_and_expiry_when_parsing_admit_should_keep_the_retry() {
        let action = parse(&[
            "admit",
            "joiner",
            "Joiner.Example.org",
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

        assert_eq!(args.host, "joiner.example.org");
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
            vec!["admit", "node", "bad..host", "8091"],
            vec!["admit", "node", "host", "0"],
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

    #[test]
    fn given_placement_commands_when_parsing_should_read_their_nodes() {
        let node = |id: u8| ClusterNodeId::try_from(id).expect("a node id below 32");
        let move_action =
            parse(&["move", "0", "1", "2", "0,1,3", "--primary", "3"]).expect("a move parses");
        let ClusterAction::Move(move_args) = move_action else {
            panic!("expected cluster move, got {move_action:?}");
        };
        assert_eq!(
            (
                move_args.stream_id,
                move_args.topic_id,
                move_args.partition_id
            ),
            (0, 1, 2)
        );
        assert_eq!(move_args.target_nodes, [node(0), node(1), node(3)]);
        assert_eq!(move_args.primary, node(3));

        let redistribute_action =
            parse(&["redistribute", "3", "4", "-r", REQUEST_ID]).expect("a redistribution parses");
        let ClusterAction::Redistribute(redistribute_args) = redistribute_action else {
            panic!("expected cluster redistribute, got {redistribute_action:?}");
        };
        assert_eq!(redistribute_args.node_ids, [node(3), node(4)]);
        assert!(redistribute_args.request_id.is_some());

        let replace_action = parse(&["replace", "2", "5"]).expect("a replacement parses");
        let ClusterAction::Replace(replace_args) = replace_action else {
            panic!("expected cluster replace, got {replace_action:?}");
        };
        assert_eq!(
            (replace_args.node_id, replace_args.spare_node_id),
            (node(2), node(5))
        );

        assert!(matches!(
            parse(&["maintain", "1"]),
            Ok(ClusterAction::Maintain(ClusterNodeArgs { .. }))
        ));
        for refused in [
            &["evacuate", "32"][..],
            &["redistribute"],
            &["move", "0", "0", "0", "0,1"],
        ] {
            assert!(parse(refused).is_err(), "{refused:?} must not parse");
        }
    }

    #[test]
    fn given_metadata_voter_commands_when_parsing_should_read_their_nodes_and_primary() {
        let node = |id: u8| ClusterNodeId::try_from(id).expect("a node id below 32");
        let promote_action = parse(&[
            "promote-voters",
            "3",
            "4",
            "--primary",
            "0",
            "-r",
            REQUEST_ID,
        ])
        .expect("a promotion parses");
        let ClusterAction::PromoteVoters(promote_args) = promote_action else {
            panic!("expected cluster promote-voters, got {promote_action:?}");
        };
        assert_eq!(
            (promote_args.nodes, promote_args.primary),
            (vec![node(3), node(4)], node(0))
        );
        assert!(promote_args.request_id.is_some());

        let delimited_action = parse(&["promote-voters", "3,4", "--primary", "1"])
            .expect("a comma separated promotion parses");
        let ClusterAction::PromoteVoters(delimited_args) = delimited_action else {
            panic!("expected cluster promote-voters, got {delimited_action:?}");
        };
        assert_eq!(delimited_args.nodes, [node(3), node(4)]);

        let remove_action =
            parse(&["remove-voter", "2", "--primary", "0"]).expect("a voter removal parses");
        let ClusterAction::RemoveVoter(remove_args) = remove_action else {
            panic!("expected cluster remove-voter, got {remove_action:?}");
        };
        assert_eq!((remove_args.node, remove_args.primary), (node(2), node(0)));
        assert!(remove_args.request_id.is_none());

        for refused in [
            &["promote-voters", "3"][..],
            &["promote-voters", "--primary", "0"],
            &["remove-voter", "2"],
            &["remove-voter", "32", "--primary", "0"],
        ] {
            assert!(parse(refused).is_err(), "{refused:?} must not parse");
        }
    }

    #[test]
    fn given_a_release_activation_retry_when_parsing_should_keep_its_request_and_revision() {
        let action = parse(&[
            "activate-release",
            "1",
            "2",
            "--request-id",
            REQUEST_ID,
            "--expected-revision",
            "42",
        ])
        .expect("activation retry");
        let ClusterAction::ActivateRelease(args) = action else {
            panic!("expected release activation, got {action:?}");
        };
        assert_eq!(
            (args.source_level, args.target_level, args.expected_revision),
            (1, 2, 42)
        );
        assert_eq!(args.request_id.expect("request ID").to_string(), REQUEST_ID);
        assert!(parse(&["activate-release", "1", "2", "--request-id", REQUEST_ID]).is_err());
    }

    #[test]
    fn given_a_migration_begin_retry_when_parsing_should_require_the_original_migration_id() {
        const TARGET: &str = "000000000000000000000000000000bb";
        const VERIFIER: &str = "0101010101010101010101010101010101010101010101010101010101010101";
        let retry = [
            "migration",
            "begin",
            TARGET,
            "1",
            "--verifier",
            VERIFIER,
            "--request-id",
            REQUEST_ID,
            "--expected-revision",
            "11",
        ];
        assert_eq!(
            parse(&retry).expect_err("missing migration id").kind(),
            ErrorKind::MissingRequiredArgument
        );
        assert!(parse(&[retry.as_slice(), &["--migration-id", REQUEST_ID]].concat()).is_ok());
        assert!(
            parse(
                &[
                    retry.as_slice(),
                    &["--migration-id", "00000000000000000000000000000000"]
                ]
                .concat()
            )
            .is_err()
        );
    }

    #[test]
    fn given_migration_steps_when_parsing_should_keep_the_operation_and_its_retry_identity() {
        const TARGET: &str = "000000000000000000000000000000bb";
        const DIGEST: &str = "0101010101010101010101010101010101010101010101010101010101010101";
        const PROOF: &str = "02020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202020202";
        let begin_action = parse(&["migration", "begin", TARGET, "3", "--verifier", DIGEST])
            .expect("a begin parses");
        let ClusterAction::Migration(ClusterMigrationAction::Begin(begin)) = begin_action else {
            panic!("expected migration begin, got {begin_action:?}");
        };
        assert_eq!(begin.target_cluster.to_string(), TARGET);
        assert_eq!(begin.verifier.to_string(), DIGEST);
        assert_eq!(begin.generation, 3);
        assert!(begin.migration_id.is_none());
        assert!(begin.retry.request_id.is_none());

        let seal_action = parse(&[
            "migration",
            "seal",
            "12",
            "--deadline-us",
            "1800000000000000",
            "--request-id",
            REQUEST_ID,
            "--expected-revision",
            "42",
        ])
        .expect("a seal retry parses");
        let ClusterAction::Migration(ClusterMigrationAction::Seal(seal)) = seal_action else {
            panic!("expected migration seal, got {seal_action:?}");
        };
        assert_eq!(
            (
                seal.operation_id,
                seal.deadline_us,
                seal.retry.expected_revision
            ),
            (12, Some(1_800_000_000_000_000), Some(42))
        );

        let grant_action = parse(&[
            "migration",
            "grant",
            "12",
            "--evidence",
            DIGEST,
            "--final-manifest",
            DIGEST,
            "--target-root",
            DIGEST,
            "--proof",
            PROOF,
        ])
        .expect("a grant parses");
        let ClusterAction::Migration(ClusterMigrationAction::Grant(grant)) = grant_action else {
            panic!("expected migration grant, got {grant_action:?}");
        };
        assert_eq!(grant.target_root.to_string(), DIGEST);
        assert_eq!(grant.proof.to_string(), PROOF);

        let attest_action = parse(&["migration", "attest", "12", DIGEST, "--node", "1"])
            .expect("an attestation parses");
        let ClusterAction::Migration(ClusterMigrationAction::Attest(attest)) = attest_action else {
            panic!("expected migration attest, got {attest_action:?}");
        };
        assert_eq!((attest.operation_id, u8::from(attest.node)), (12, 1));

        for refused in [
            &["migration", "begin", "bb", "3", "--verifier", DIGEST][..],
            &["migration", "begin", TARGET, "3"],
            &["migration", "seal", "12", "--request-id", REQUEST_ID],
            &["migration", "grant", "12", "--evidence", DIGEST],
            &[
                "migration",
                "grant",
                "12",
                "--evidence",
                DIGEST,
                "--final-manifest",
                DIGEST,
                "--target-root",
                DIGEST,
            ],
            &["migration", "attest", "12", "01", "--node", "1"],
            &["migration", "attest", "12", DIGEST],
        ] {
            assert!(parse(refused).is_err(), "{refused:?} must not parse");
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
