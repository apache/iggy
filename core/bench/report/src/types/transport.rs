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

use derive_more::derive::Display;
use serde::{Deserialize, Serialize};

/// The transport that the benchmark clients used to reach the server.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Display, Default, Hash)]
pub enum BenchmarkTransport {
    /// The binary protocol over TCP.
    #[default]
    #[display("TCP")]
    #[serde(rename = "tcp")]
    Tcp,
    /// The REST API over HTTP.
    #[display("HTTP")]
    #[serde(rename = "http")]
    Http,
    /// The binary protocol over QUIC.
    #[display("QUIC")]
    #[serde(rename = "quic")]
    Quic,
    /// The binary protocol over WebSocket.
    #[display("WEBSOCKET")]
    #[serde(rename = "websocket")]
    WebSocket,
}
