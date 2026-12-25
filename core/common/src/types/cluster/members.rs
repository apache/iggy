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
use crate::{IggyDuration, IggyTimestamp, Page, ReplicaEndpoint};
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
    /// Who observed the nodes, in which metadata view, and when.
    pub observation: ClusterObservation,
    /// The operation in progress, if any.
    pub active_operation: Option<u64>,
    /// One page of the nodes, in node id order.
    pub members: Page<ClusterMember>,
}

/// Who made the observations of a read, in which view, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterObservation {
    /// The node that made the observations.
    pub observer: ClusterNodeId,
    /// Metadata role of the observer. Only the primary holds fresh peer
    /// evidence.
    pub observer_role: ClusterObserverRole,
    /// Metadata view in which the observer made the observations.
    pub metadata_view: u32,
    /// Configuration epoch of the metadata group as the observer knows it.
    pub configuration_epoch: u64,
    /// Realtime of the observer, for display only.
    pub served_at: IggyTimestamp,
}

/// One node of the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMember {
    /// The node's slot.
    pub node_id: ClusterNodeId,
    /// Addresses of the node.
    pub endpoint: ClusterNodeEndpoint,
    /// Rack of the node, `None` when it has none.
    pub rack: Option<String>,
    /// The membership the node is meant to have.
    pub intent: ClusterMemberIntent,
    /// The membership the metadata group committed for the node.
    pub committed_role: ClusterCommittedRole,
    /// The disk bound to the slot, zero for a static slot or an admitted
    /// node that no disk is bound to yet.
    pub storage_incarnation: StorageIncarnation,
    /// What the observer saw of the node.
    pub observation: MemberObservation,
}

/// The addresses of a cluster node. A port of 0 is not served.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterNodeEndpoint {
    /// Node name, 1 to 255 bytes.
    pub name: String,
    /// The replica plane host, a literal IP or DNS name.
    pub ip: String,
    /// TCP port for clients.
    pub tcp: u16,
    /// QUIC port for clients.
    pub quic: u16,
    /// HTTP port for clients.
    pub http: u16,
    /// WebSocket port for clients.
    pub websocket: u16,
    /// Replica plane port.
    pub replica: u16,
}

impl ClusterNodeEndpoint {
    /// The logical replica endpoint as recorded by the cluster. Replaying a
    /// committed admission uses the same label rules on every node.
    #[must_use]
    pub fn replica_target(&self) -> Option<ReplicaEndpoint> {
        ReplicaEndpoint::from_record(&self.ip, self.replica)
    }

    /// The replica plane address, `None` when `ip` is no literal IP or the
    /// replica port is 0. An IPv4-mapped IPv6 address becomes IPv4.
    /// Use [`Self::replica_target`] to retain DNS names.
    #[must_use]
    pub fn replica_endpoint(&self) -> Option<SocketAddr> {
        let ip = self.ip.parse::<IpAddr>().ok()?.to_canonical();
        (self.replica != 0).then_some(SocketAddr::new(ip, self.replica))
    }
}

/// What the observer saw of one node in the metadata view of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberObservation {
    /// Whether the observer heard from the node in its current view.
    pub reachability: ClusterReachability,
    /// The node is reachable and answered a recent probe of the metadata
    /// primary as ready to take partition primaries. Only the metadata
    /// primary reports `true`.
    pub ready: bool,
    /// How long ago the node last answered, `None` without an answer in that view.
    pub answer_age: Option<IggyDuration>,
}

/// The membership a node is meant to have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterMemberIntent {
    /// A voting member of the metadata group.
    Voter,
    /// A member that receives the metadata log but does not vote.
    Learner,
}

/// The membership the metadata group committed for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterCommittedRole {
    /// Not a committed member.
    None,
    /// Committed as a voter.
    Voter,
    /// Committed as a learner.
    Learner,
}

/// Whether the observer heard from a node in its current view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterReachability {
    /// No fresh evidence of the node in the observed metadata view.
    Unknown,
    /// Fresh evidence of the node in the observed metadata view.
    Reachable,
    /// The observer cannot reach the node.
    Unreachable,
}

/// The metadata role of the node that observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterObserverRole {
    /// The observer reports no metadata role.
    Unknown,
    /// The metadata primary, the only observer with fresh peer evidence.
    Primary,
    /// A metadata backup. It reports every node but itself as unknown.
    Backup,
    /// A learner. It reports every node but itself as unknown.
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
