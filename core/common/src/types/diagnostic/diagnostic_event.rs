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

use derive_more::Display;
use serde::{Deserialize, Serialize};

/// A change of a client's connection state, published to the listeners of
/// its diagnostic events.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Display, Copy, Clone)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticEvent {
    /// The client shut down.
    #[display("shutdown")]
    Shutdown,
    /// The client lost its connection.
    #[display("disconnected")]
    Disconnected,
    /// The client connected to the server.
    #[display("connected")]
    Connected,
    /// The client logged in.
    #[display("signed_in")]
    SignedIn,
    /// The client logged out.
    #[display("signed_out")]
    SignedOut,
}
