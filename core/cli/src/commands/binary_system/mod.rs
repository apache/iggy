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

/// `iggy login`: start a login session.
pub mod login;
/// `iggy logout`: end the login session.
pub mod logout;
/// `iggy me`: the client of this connection.
pub mod me;
/// `iggy metadata changes`: read the metadata change log.
pub mod metadata_changes;
/// `iggy options`: the option catalog of a scope.
pub mod options;
/// `iggy ping`.
pub mod ping;
/// The login session token in the OS keyring.
pub mod session;
/// `iggy session status`.
pub mod session_status;
/// `iggy snapshot`: collect troubleshooting data of the server.
pub mod snapshot;
/// `iggy stats`.
pub mod stats;
