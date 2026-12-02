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

use crate::types::cluster::{ClusterNodeId, StorageIncarnation};
use crate::{IggyDuration, IggyTimestamp, Page};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
use strum::{Display as StrumDisplay, EnumString};

/// One page of the cluster's nodes, with who observed them and when. Missing
/// or stale evidence reads as [`ClusterReachability::Unknown`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMembers {
    /// The domain of the cluster's join grant verifiers.
    #[serde(with = "cluster_id_text")]
    pub cluster_id: u128,
    /// The revision a membership change names as its expected revision.
    pub revision: u64,
    pub observation: ClusterObservation,
    /// The operation in progress, if any.
    pub active_operation: Option<u64>,
    pub members: Page<ClusterMember>,
}

/// Who made the observations of a read, in which view, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterObservation {
    pub observer: ClusterNodeId,
    pub observer_role: ClusterObserverRole,
    pub metadata_view: u32,
    pub configuration_epoch: u64,
    /// Realtime of the observer, for display only.
    pub served_at: IggyTimestamp,
}

/// One node of the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMember {
    pub node_id: ClusterNodeId,
    pub endpoint: ClusterNodeEndpoint,
    pub rack: Option<String>,
    pub intent: ClusterMemberIntent,
    pub committed_role: ClusterCommittedRole,
    pub storage_incarnation: StorageIncarnation,
    pub observation: MemberObservation,
}

/// The addresses of a cluster node. A port of 0 is not served.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterNodeEndpoint {
    pub name: String,
    /// The replica plane address, a literal IP.
    pub ip: String,
    pub tcp: u16,
    pub quic: u16,
    pub http: u16,
    pub websocket: u16,
    pub replica: u16,
}

impl ClusterNodeEndpoint {
    #[must_use]
    pub fn replica_endpoint(&self) -> Option<SocketAddr> {
        let ip = self.ip.parse::<IpAddr>().ok()?.to_canonical();
        (self.replica != 0).then_some(SocketAddr::new(ip, self.replica))
    }
}

/// What the observer saw of one node in the metadata view of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberObservation {
    pub reachability: ClusterReachability,
    pub ready: bool,
    /// How long ago the node last answered, `None` without an answer in that view.
    pub answer_age: Option<IggyDuration>,
}

/// The membership a node is meant to have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterMemberIntent {
    Voter,
    Learner,
}

/// The membership the metadata group committed for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterCommittedRole {
    None,
    Voter,
    Learner,
}

/// Whether the observer heard from a node in its current view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterReachability {
    Unknown,
    Reachable,
    Unreachable,
}

/// The metadata role of the node that observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterObserverRole {
    Unknown,
    Primary,
    Backup,
    Learner,
}

/// A cluster id as 32 hex characters, which no JSON number reader rounds.
mod cluster_id_text {
    use crate::types::cluster::storage_incarnation::parse_hex_u128;
    use serde::de::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(value: &u128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{value:032x}"))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<u128, D::Error> {
        let text = String::deserialize(deserializer)?;
        parse_hex_u128(&text).ok_or_else(|| D::Error::custom("a cluster id is 32 hex characters"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::cluster::ClusterRequestId;
    use std::str::FromStr;

    #[test]
    fn given_a_plus_sign_and_31_hex_digits_when_parsing_an_id_should_refuse() {
        let signed = format!("+{}", "f".repeat(31));
        assert!(ClusterRequestId::from_str(&signed).is_err());
        let cluster_id = |text: &str| {
            cluster_id_text::deserialize(&mut serde_json::Deserializer::from_str(&format!(
                "\"{text}\""
            )))
            .ok()
        };
        assert_eq!(cluster_id(&signed), None);
        assert_eq!(cluster_id(&"f".repeat(32)), Some(u128::MAX));
    }
}
