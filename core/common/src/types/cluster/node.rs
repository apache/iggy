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

use crate::types::cluster::{
    role::ClusterNodeRole, status::ClusterNodeStatus, transport_endpoints::TransportEndpoints,
};
use serde::{Deserialize, Serialize};
use std::fmt::Display;

/// One node of [`crate::ClusterMetadata`]: its identity, the address and
/// ports that clients connect to, and its role and health.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ClusterNode {
    /// The node's configured VSR replica id. Key nodes by it: the position in
    /// [`crate::ClusterMetadata::nodes`] is not an id. Required on
    /// deserialization, since a defaulted 0 would name the wrong replica.
    pub replica_id: u8,
    /// Node name.
    pub name: String,
    /// The host that clients connect to.
    pub ip: String,
    /// The client ports of each transport.
    pub endpoints: TransportEndpoints,
    /// Leader or follower.
    pub role: ClusterNodeRole,
    /// Health of the node.
    pub status: ClusterNodeStatus,
}

impl Display for ClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ClusterNode {{ replica_id: {}, name: {}, ip: {}, endpoints: {}, role: {}, status: {} }}",
            self.replica_id, self.name, self.ip, self.endpoints, self.role, self.status
        )
    }
}
