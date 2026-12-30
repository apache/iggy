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

//! Command codes: the `code` of a client request.
//!
//! [`COMMAND_TABLE`](crate::dispatch::COMMAND_TABLE) names each code, and the operation of each
//! replicated one. A retired code is never reused, because released clients still send some.

use crate::WireError;

// TODO: consider converting these constants into a `#[repr(u32)]` enum with `TryFrom<u32>`
// for type safety at conversion boundaries (see PR #2946 discussion).

// -- System --
/// Liveness check. Empty body.
pub const PING_CODE: u32 = 1;
/// Server statistics. Empty body.
pub const GET_STATS_CODE: u32 = 10;
/// A diagnostic snapshot archive of the server.
pub const GET_SNAPSHOT_FILE_CODE: u32 = 11;
/// The configured roster of the cluster. Empty body.
pub const GET_CLUSTER_METADATA_CODE: u32 = 12;
/// The option catalog of a resource scope: keys, value kinds, defaults and descriptions.
pub const DESCRIBE_OPTIONS_CODE: u32 = 13;
// Code 14 is retired.
/// Authenticates another connection for a retained session.
pub const BIND_SESSION_CODE: u32 = 15;
/// Patches the options of a stream, topic or user. Replicated.
pub const UPDATE_RESOURCE_CODE: u32 = 16;
/// A page of the metadata change log or of current state.
pub const GET_METADATA_CHANGES_CODE: u32 = 17;
/// Stops following a geo peer. Replicated.
pub const RETIRE_GEO_ORIGIN_CODE: u32 = 18;
/// The name, geo origin and change log id of this cluster. Empty body.
pub const GET_CLUSTER_IDENTITY_CODE: u32 = 19;
/// The client of this connection. Empty body.
pub const GET_ME_CODE: u32 = 20;
/// One client, by client id.
pub const GET_CLIENT_CODE: u32 = 21;
/// All clients. Empty body.
pub const GET_CLIENTS_CODE: u32 = 22;
/// Empty request. The UTF-8 reply is `<server key>:<connection id in hex>`,
/// or empty when the shared memory link is off.
pub const GET_IPC_KEY_CODE: u32 = 23;
/// The rack of each node that has one. Any signed-in client may read it, so
/// that a client which names its own rack can read and send inside it.
pub const GET_NODE_RACKS_CODE: u32 = 24;

// -- Users --
/// One user, by numeric id or by name.
pub const GET_USER_CODE: u32 = 31;
/// One page of the users.
pub const GET_USERS_CODE: u32 = 32;
/// Creates a user. Replicated.
pub const CREATE_USER_CODE: u32 = 33;
/// Deletes a user. Replicated.
pub const DELETE_USER_CODE: u32 = 34;
/// Replaces the permission set of a user. Replicated.
pub const UPDATE_PERMISSIONS_CODE: u32 = 36;
/// Changes the password of a user. Replicated.
pub const CHANGE_PASSWORD_CODE: u32 = 37;
/// The legacy password login.
pub const LOGIN_USER_CODE: u32 = 38;
/// Ends the session of the connection, committed as operation 3 (`Logout`).
pub const LOGOUT_USER_CODE: u32 = 39;
/// A password login that registers a session, committed as operation 1 (`Register`).
pub const LOGIN_REGISTER_CODE: u32 = 40;
/// A personal access token login that registers a session, committed as operation 1
/// (`Register`).
pub const LOGIN_REGISTER_WITH_PAT_CODE: u32 = 45;

// -- Personal Access Tokens --
/// The personal access tokens of the session's user. Empty body.
pub const GET_PERSONAL_ACCESS_TOKENS_CODE: u32 = 41;
/// Creates a personal access token. Replicated.
pub const CREATE_PERSONAL_ACCESS_TOKEN_CODE: u32 = 42;
/// Deletes a personal access token. Replicated.
pub const DELETE_PERSONAL_ACCESS_TOKEN_CODE: u32 = 43;
/// The legacy personal access token login.
pub const LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE: u32 = 44;

// -- Messages --
/// Reads messages from one partition.
pub const POLL_MESSAGES_CODE: u32 = 100;
/// Appends a batch of messages to one partition. Replicated.
pub const SEND_MESSAGES_CODE: u32 = 101;
// 102 was FLUSH_UNSAVED_BUFFER. Never reuse it: older clients still send it.
// 103 was GET_POLL_ROUTING. Never reuse it: released clients still send it.
// 104 was POLL_MESSAGES_ON_PRIMARY. Never reuse it: released clients still send it.
/// The route of one partition: its incarnation, the group view and the primary
/// of that view. Sends, polls and consumer offsets all route with it.
pub const GET_PARTITION_ROUTE_CODE: u32 = 105;
/// Reads messages from one partition, and waits for them when there are none yet.
pub const POLL_MESSAGES_DEFERRED_CODE: u32 = 106;
// 107 was WAIT_FOR_MESSAGES. Never reuse it: older clients still send it.
/// Cancels a deferred request on the same authenticated connection.
///
/// The body is empty, `request` identifies the original request, and no reply
/// is sent. A connection that is not authenticated gets an `Unauthenticated`
/// deny instead.
pub const CANCEL_DEFERRED_REQUEST_CODE: u32 = 108;
/// Waits on many partitions of one topic and reads them into one reply.
pub const FETCH_MESSAGES_CODE: u32 = 109;
/// Reads a partition route with its configuration epoch.
pub const GET_PARTITION_EPOCH_ROUTE_CODE: u32 = 110;
/// `FetchMessages` (109) that a backup may answer up to the commit it applied.
///
/// It refuses with `InvalidCommand` a fetch of a consumer group, one with
/// `auto_commit` and one with a `next` target, which need the group ownership
/// or the stored offsets that only the primary holds. A target that the node
/// cannot serve gets a `NotPrimary` section when the node is a backup, or a
/// `TransientNotAccepted` one when the partition is not in a normal state,
/// and the client reads it from the primary.
pub const FETCH_MESSAGES_FROM_REPLICA_CODE: u32 = 111;

// -- Consumer Offsets --
/// The stored offset of a consumer or consumer group in one partition.
pub const GET_CONSUMER_OFFSET_CODE: u32 = 120;
/// Stores the offset of a consumer or consumer group in one partition. Replicated.
pub const STORE_CONSUMER_OFFSET_CODE: u32 = 121;
/// Deletes the stored offset of a consumer or consumer group in one partition.
/// Replicated.
pub const DELETE_CONSUMER_OFFSET_CODE: u32 = 122;
// 123 was GET_CONSUMER_OFFSET_ROUTING. Never reuse it: released clients still send it.
// 124 was DELETE_CONSUMER_OFFSET_2. Never reuse it.
/// The consumer positions that a node holds of one log of a `geo_link`
/// topic, which a peer cluster reads over its link.
pub const GET_GEO_POSITIONS_CODE: u32 = 125;

// -- Streams --
/// One stream with its topics.
pub const GET_STREAM_CODE: u32 = 200;
/// One page of the streams.
pub const GET_STREAMS_CODE: u32 = 201;
/// Creates a stream. Replicated.
pub const CREATE_STREAM_CODE: u32 = 202;
/// Deletes a stream. Replicated.
pub const DELETE_STREAM_CODE: u32 = 203;
// 205 was PURGE_STREAM. Never reuse it.

// -- Topics --
/// One topic with its partitions.
pub const GET_TOPIC_CODE: u32 = 300;
/// One page of the topics of a stream.
pub const GET_TOPICS_CODE: u32 = 301;
/// Creates a topic. Replicated.
pub const CREATE_TOPIC_CODE: u32 = 302;
/// Deletes a topic. Replicated.
pub const DELETE_TOPIC_CODE: u32 = 303;
// 305 was PURGE_TOPIC. Never reuse it.

// -- Partitions --
/// Adds partitions to a topic. Replicated.
pub const CREATE_PARTITIONS_CODE: u32 = 402;
/// Deletes partitions of a topic, from the highest ids. Replicated.
pub const DELETE_PARTITIONS_CODE: u32 = 403;
/// One page of the partitions of a topic.
pub const GET_PARTITIONS_CODE: u32 = 404;
/// Where a cluster holds the linked shadow of one partition of a peer's
/// `geo_link` topic, which the peer reads over its link when it recovers.
pub const GET_SHADOW_PARTITION_CODE: u32 = 405;
/// Where the log of one partition ends, also when it holds no message, which
/// a peer cluster reads over its link.
pub const GET_PARTITION_END_CODE: u32 = 406;

// -- Segments --
/// Deletes the oldest sealed segments of a partition, never the active one. Replicated.
pub const DELETE_SEGMENTS_CODE: u32 = 503;

// -- Consumer Groups --
/// One consumer group with its members.
pub const GET_CONSUMER_GROUP_CODE: u32 = 600;
/// One page of the consumer groups of a topic.
pub const GET_CONSUMER_GROUPS_CODE: u32 = 601;
/// Creates a consumer group. Replicated.
pub const CREATE_CONSUMER_GROUP_CODE: u32 = 602;
/// Deletes a consumer group. Replicated.
pub const DELETE_CONSUMER_GROUP_CODE: u32 = 603;
/// Adds the client to a consumer group. Replicated.
pub const JOIN_CONSUMER_GROUP_CODE: u32 = 604;
/// Removes the client from a consumer group. Replicated.
pub const LEAVE_CONSUMER_GROUP_CODE: u32 = 605;
/// A member reads its partition assignment.
pub const SYNC_CONSUMER_GROUP_CODE: u32 = 606;

// -- Cluster --
/// One page of the cluster nodes.
pub const GET_CLUSTER_MEMBERS_CODE: u32 = 700;
/// One cluster operation with a page of its group progress.
pub const GET_CLUSTER_OPERATION_CODE: u32 = 701;
/// Admits a node to the cluster or cancels an admission. Replicated.
pub const MANAGE_CLUSTER_CODE: u32 = 702;
/// The receiving node attests an export decision it applied.
pub const ATTEST_MIGRATION_CODE: u32 = 703;
/// One step of a migration import for one partition, from root only.
pub const IMPORT_PARTITION_CODE: u32 = 704;

/// Lookup the human-readable name for a command code.
///
/// # Errors
/// Returns `WireError::UnknownCommand` if the code is not recognized.
pub const fn command_name(code: u32) -> Result<&'static str, WireError> {
    match crate::dispatch::lookup_command(code) {
        Some(meta) => Ok(meta.name),
        None => Err(WireError::UnknownCommand(code)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RETIRED_CODES: &[u32] = &[14, 35, 102, 103, 104, 107, 123, 124, 204, 205, 304, 305];

    const ALL_CODES: &[u32] = &[
        PING_CODE,
        GET_STATS_CODE,
        GET_SNAPSHOT_FILE_CODE,
        GET_CLUSTER_METADATA_CODE,
        DESCRIBE_OPTIONS_CODE,
        BIND_SESSION_CODE,
        UPDATE_RESOURCE_CODE,
        GET_METADATA_CHANGES_CODE,
        RETIRE_GEO_ORIGIN_CODE,
        GET_CLUSTER_IDENTITY_CODE,
        GET_ME_CODE,
        GET_CLIENT_CODE,
        GET_CLIENTS_CODE,
        GET_IPC_KEY_CODE,
        GET_NODE_RACKS_CODE,
        GET_USER_CODE,
        GET_USERS_CODE,
        CREATE_USER_CODE,
        DELETE_USER_CODE,
        UPDATE_PERMISSIONS_CODE,
        CHANGE_PASSWORD_CODE,
        LOGIN_USER_CODE,
        LOGOUT_USER_CODE,
        LOGIN_REGISTER_CODE,
        LOGIN_REGISTER_WITH_PAT_CODE,
        GET_PERSONAL_ACCESS_TOKENS_CODE,
        CREATE_PERSONAL_ACCESS_TOKEN_CODE,
        DELETE_PERSONAL_ACCESS_TOKEN_CODE,
        LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE,
        POLL_MESSAGES_CODE,
        GET_PARTITION_ROUTE_CODE,
        POLL_MESSAGES_DEFERRED_CODE,
        CANCEL_DEFERRED_REQUEST_CODE,
        FETCH_MESSAGES_CODE,
        GET_PARTITION_EPOCH_ROUTE_CODE,
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        SEND_MESSAGES_CODE,
        GET_CONSUMER_OFFSET_CODE,
        STORE_CONSUMER_OFFSET_CODE,
        DELETE_CONSUMER_OFFSET_CODE,
        GET_GEO_POSITIONS_CODE,
        GET_STREAM_CODE,
        GET_STREAMS_CODE,
        CREATE_STREAM_CODE,
        DELETE_STREAM_CODE,
        GET_TOPIC_CODE,
        GET_TOPICS_CODE,
        CREATE_TOPIC_CODE,
        DELETE_TOPIC_CODE,
        CREATE_PARTITIONS_CODE,
        DELETE_PARTITIONS_CODE,
        GET_PARTITIONS_CODE,
        GET_SHADOW_PARTITION_CODE,
        GET_PARTITION_END_CODE,
        DELETE_SEGMENTS_CODE,
        GET_CONSUMER_GROUP_CODE,
        GET_CONSUMER_GROUPS_CODE,
        CREATE_CONSUMER_GROUP_CODE,
        DELETE_CONSUMER_GROUP_CODE,
        JOIN_CONSUMER_GROUP_CODE,
        LEAVE_CONSUMER_GROUP_CODE,
        SYNC_CONSUMER_GROUP_CODE,
        GET_CLUSTER_MEMBERS_CODE,
        GET_CLUSTER_OPERATION_CODE,
        MANAGE_CLUSTER_CODE,
        ATTEST_MIGRATION_CODE,
        IMPORT_PARTITION_CODE,
    ];

    #[test]
    fn every_code_has_a_name() {
        assert_eq!(
            ALL_CODES.len(),
            crate::dispatch::COMMAND_TABLE.len(),
            "command-code tests must cover the complete dispatch registry"
        );
        for &code in ALL_CODES {
            assert!(
                command_name(code).is_ok(),
                "missing name for command code {code}"
            );
        }
    }

    #[test]
    fn no_duplicate_codes() {
        let mut seen = std::collections::HashSet::new();
        for &code in ALL_CODES {
            assert!(seen.insert(code), "duplicate command code: {code}");
        }
    }

    #[test]
    fn unknown_code_returns_error() {
        assert!(command_name(9999).is_err());
    }

    #[test]
    fn retired_codes_remain_unknown() {
        for &code in RETIRED_CODES {
            assert!(
                command_name(code).is_err(),
                "retired command code {code} must not be reused"
            );
        }
    }
}
