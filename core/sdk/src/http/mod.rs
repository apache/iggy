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

/// The cluster calls of `HttpClient`.
pub mod cluster;
/// The consumer group calls of `HttpClient`.
pub mod consumer_groups;
/// The consumer offset calls of `HttpClient`.
pub mod consumer_offsets;
/// `HttpClient`, the client of the HTTP REST API, and its sign-in, retries and errors.
pub mod http_client;
pub(crate) mod http_transport;
/// The message calls of `HttpClient`: send and poll.
pub mod messages;
/// The partition calls of `HttpClient`.
pub mod partitions;
pub(crate) mod path;
/// The personal access token calls of `HttpClient`.
pub mod personal_access_tokens;
#[cfg(test)]
pub(crate) mod scripted_server;
/// The segment calls of `HttpClient`.
pub mod segments;
/// The stream calls of `HttpClient`.
pub mod streams;
/// The system calls of `HttpClient`, such as ping, stats and snapshots.
pub mod system;
/// The topic calls of `HttpClient`.
pub mod topics;
/// The user calls of `HttpClient`, sign-in and sign-out included.
pub mod users;
