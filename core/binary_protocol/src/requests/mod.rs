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

//! Request bodies of the client commands and of the operations that the server proposes.
//!
//! Each type encodes and decodes the body that follows the frame header. A type that only the
//! server proposes says so.

/// Cluster membership: reads, admissions, and the server operations that apply them.
pub mod cluster;
/// Consumer groups: create, delete, read, join, leave and sync.
pub mod consumer_groups;
/// Consumer offsets: read, store and delete.
pub mod consumer_offsets;
/// Messages: send, poll, deferred poll, fetch and partition routes.
pub mod messages;
/// Partitions: create, delete, read, and the partition fences that the server proposes.
pub mod partitions;
/// Personal access tokens: create, delete, list and the legacy token login.
pub mod personal_access_tokens;
/// Segments: delete the oldest segments of a partition.
pub mod segments;
/// Streams: create, delete, read, and the resolved forms that the server proposes.
pub mod streams;
/// System commands: sessions, options, metadata changes, snapshots and clients.
pub mod system;
/// Topics: create, delete, read, and the resolved forms that the server proposes.
pub mod topics;
/// Users: create, delete, read, permissions, passwords and logins.
pub mod users;
