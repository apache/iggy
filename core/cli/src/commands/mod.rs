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

/// Commands that show the clients connected to the server.
pub mod binary_client;
/// Commands that show the cluster and admit or cancel a joining node.
pub mod binary_cluster;
/// Commands that call the connectors runtime HTTP API.
pub mod binary_connectors;
/// Commands that create, delete, show and list consumer groups.
pub mod binary_consumer_groups;
/// Commands that read and store the offset of a consumer.
pub mod binary_consumer_offsets;
/// Commands that manage the named contexts in the Iggy home directory.
pub mod binary_context;
/// Commands for the peers of geo replication.
pub mod binary_geo;
/// Commands that send and poll messages.
pub mod binary_message;
/// Commands that create, delete and list partitions.
pub mod binary_partitions;
/// Commands that create, delete and list personal access tokens.
pub mod binary_personal_access_tokens;
/// Commands that delete segments of a partition.
pub mod binary_segments;
/// Commands that create, delete, update, show and list streams.
pub mod binary_streams;
/// Commands for the server as a whole and for the login session.
pub mod binary_system;
/// Commands that create, delete, update, show and list topics.
pub mod binary_topics;
/// Commands that create, delete, change, show and list users.
pub mod binary_users;
/// The [`cli_command::CliCommand`] trait of every command, and the tracing targets of its output.
pub mod cli_command;
/// Helpers that several commands share.
pub mod utils;
