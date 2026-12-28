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

use configs::ConfigurationError;
use configs::cluster::{AdvertisedAddress, ClusterConfig, ResolvedClusterNode, TransportPorts};
use iggy_common::{
    ClusterIdentity, ClusterMetadata, ClusterNode, ClusterNodeEndpoint, ClusterNodeRole,
    ClusterNodeStatus, ClusterUid, TransportEndpoints,
};
use metadata::stm::cluster::ClusterState;
use shard::{PeerObservation, PeerReachability};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};

/// Node name reported for the synthesized self node when no roster applies.
const SELF_NODE_NAME: &str = "iggy-node";

/// Cluster name reported when no roster is configured, matching the legacy
/// single-node label.
const SINGLE_NODE_CLUSTER_NAME: &str = "single-node";

/// Replica id of a cluster-disabled server: boot refuses any other
/// `--replica-id` in that mode, so the synthesized self node reports it too.
pub const SINGLE_NODE_REPLICA_ID: u8 = 0;

/// Client-facing host for the cluster-disabled single node, normalized the way
/// [`client_host`] normalizes the roster path so one address cannot publish in
/// two spellings. Normalizing matters beyond tidiness: an SDK that brackets an
/// IPv6 host before joining it to the port brackets a declared `[2001:db8::1]`
/// a second time unless it guards on a leading '[', yielding an address that no
/// longer parses. Go's `net.JoinHostPort` keys on the colon alone, so it is the
/// one that does.
///
/// `NodeConfig::validate` has already accepted `declared`, so the parse only
/// fails on a caller that skipped validation; such a value is passed through
/// rather than dropped.
pub fn self_advertised_address(declared: Option<&str>, bind: IpAddr) -> String {
    declared.map_or_else(
        || bind.to_string(),
        |declared| {
            declared
                .parse::<AdvertisedAddress>()
                .map_or_else(|_| declared.to_owned(), |address| address.to_string())
        },
    )
}

/// Resolve the roster a [`ClusterRoster`] serves, which is only the configured
/// one while the cluster is enabled. Gated on the same flag the config
/// validator gates itself on: a disabled cluster leaves `cluster.nodes`
/// unvalidated, and a stale entry left there must not fail a boot that never
/// consults it.
///
/// # Errors
///
/// Returns [`ConfigurationError`] when an enabled roster carries a node whose
/// address does not parse, which boot validation rejects first.
pub fn resolved_roster_nodes(
    cluster: &ClusterConfig,
) -> Result<Vec<ResolvedClusterNode>, ConfigurationError> {
    if !cluster.enabled {
        return Ok(Vec::new());
    }
    cluster
        .nodes
        .iter()
        .cloned()
        .map(ResolvedClusterNode::try_from)
        .collect()
}

/// Cluster topology reported by cluster-metadata reads.
///
/// Copied out of `ClusterConfig` at shard start so both handlers stay
/// synchronous and never borrow live config. `self_advertised` and the two
/// port sets describe this node and back the cluster-disabled self-synthesis
/// only.
pub struct ClusterRoster {
    pub enabled: bool,
    pub name: String,
    /// `geo.origin` of this node, empty when it sets none.
    pub geo_origin: String,
    /// Roster nodes with selectors parsed once at roster build, so the
    /// per-request address resolution never re-parses config strings.
    pub nodes: Vec<ResolvedClusterNode>,
    /// This node's own client-facing address, reported for the synthesized
    /// self node (see [`self_advertised_address`]).
    pub self_advertised: String,
    /// This node's own client ports for the same self node as configured
    /// (`None` = transport disabled), reported until the bound ones are
    /// published.
    pub configured_ports: TransportPorts,
    /// The same ports as the OS bound them, published by shard 0 once its
    /// listeners are up, so a configured `:0` port resolves for the
    /// self-synthesized node; cluster mode serves `cluster.nodes[*].ports`.
    pub bound_ports: Arc<BoundPorts>,
    /// The physical primary node published by shard 0.
    pub metadata_primary: Arc<AtomicU8>,
}

/// A node of the static roster as the membership reads list it: its replica
/// address, not the client-facing one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RosterMember {
    pub node_id: u8,
    pub endpoint: ClusterNodeEndpoint,
    pub rack: Option<String>,
}

/// Sentinel for "shard 0 has not published a view yet".
pub const METADATA_PRIMARY_UNKNOWN: u8 = u8::MAX;

/// Client ports as bound by shard 0's listeners. One cell per process, shared
/// by every shard's roster: blank from bootstrap until the last listener has
/// bound, then filled once, before the HTTP listener serves. A binary read
/// that lands in the bind window answers the configured ports instead.
#[derive(Default)]
pub struct BoundPorts(OnceLock<TransportPorts>);

impl BoundPorts {
    pub fn publish(&self, ports: TransportPorts) {
        let published = self.0.set(ports);
        debug_assert!(published.is_ok(), "listeners bind once per process");
    }
}

impl ClusterRoster {
    /// A cluster-disabled roster with no self address. The pre-bootstrap
    /// placeholder a [`crate::session_manager::SessionManager`] holds until
    /// bootstrap installs the real roster, which happens before any listener
    /// accepts, so its blank address is never served to a client.
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            name: String::new(),
            geo_origin: String::new(),
            nodes: Vec::new(),
            self_advertised: String::new(),
            configured_ports: TransportPorts::default(),
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(AtomicU8::new(METADATA_PRIMARY_UNKNOWN)),
        }
    }

    /// This node's own client ports: the bound ones once shard 0 has
    /// published them, the configured ones before.
    fn self_ports(&self) -> &TransportPorts {
        self.bound_ports.0.get().unwrap_or(&self.configured_ports)
    }

    pub fn current_primary_replica_id(&self) -> Option<u8> {
        let primary = self.metadata_primary.load(Ordering::Relaxed);
        (primary != METADATA_PRIMARY_UNKNOWN).then_some(primary)
    }

    /// Build the [`ClusterMetadata`] view. With a configured, non-empty roster
    /// emit one node per entry, marking the node at `primary_index` the leader
    /// and the rest followers; `None` (no on-shard consensus) leaves every node
    /// a follower. Otherwise synthesize the single self node as the sole
    /// leader. `client_ip` is the requesting client's transport-level peer
    /// address, used to pick each node's advertised address from its
    /// per-client-network selectors; `None` (unknown peer) serves the
    /// catch-all address.
    pub fn cluster_metadata(
        &self,
        primary_index: Option<u8>,
        client_ip: Option<IpAddr>,
    ) -> ClusterMetadata {
        if self.enabled && !self.nodes.is_empty() {
            let nodes = self
                .nodes
                .iter()
                .map(|node| ClusterNode {
                    replica_id: node.config().replica_id,
                    name: node.config().name.clone(),
                    ip: client_host(node, client_ip),
                    endpoints: ports_to_endpoints(&node.config().ports),
                    role: role_for(primary_index, node.config().replica_id),
                    status: ClusterNodeStatus::Healthy,
                })
                .collect();
            ClusterMetadata {
                name: self.name.clone(),
                nodes,
            }
        } else {
            self.self_metadata()
        }
    }

    /// What tells this cluster apart from every other one, under the name
    /// that [`Self::cluster_metadata`] reports. `cluster_uid` is the id of the
    /// metadata change log, which the roster does not hold.
    pub fn identity(&self, cluster_uid: Option<u128>) -> ClusterIdentity {
        let name = if self.enabled && !self.nodes.is_empty() {
            self.name.clone()
        } else {
            SINGLE_NODE_CLUSTER_NAME.to_owned()
        };
        ClusterIdentity {
            name,
            geo_origin: Some(self.geo_origin.clone()).filter(|origin| !origin.is_empty()),
            cluster_uid: cluster_uid.map(ClusterUid::from),
        }
    }

    pub fn voter_metadata(
        &self,
        cluster: &ClusterState,
        local_node: u8,
        primary: Option<u8>,
        local_normal: bool,
        observations: &[PeerObservation],
        client_ip: Option<IpAddr>,
    ) -> ClusterMetadata {
        let retired = cluster.removed_metadata_voter(local_node);
        let primary = retired.map(|record| record.primary_node).or(primary);
        let mut metadata = self.cluster_metadata(primary, client_ip);
        if let Some(voters) = retired
            .map(|record| &record.target)
            .or_else(|| cluster.metadata_configuration())
        {
            let released = cluster.released_slots();
            metadata.nodes.retain(|node| {
                voters.members.contains(&node.replica_id) && released & (1 << node.replica_id) == 0
            });
            for admission in cluster.bound_nodes() {
                let slot = admission.slot.get();
                if voters.members.contains(&slot)
                    && !metadata.nodes.iter().any(|node| node.replica_id == slot)
                {
                    let endpoint = crate::boot::rehearsal::advertised(slot, &admission.endpoint);
                    metadata.nodes.push(ClusterNode {
                        replica_id: slot,
                        name: endpoint.name.clone(),
                        ip: endpoint.ip.clone(),
                        endpoints: TransportEndpoints::new(
                            endpoint.tcp,
                            endpoint.quic,
                            endpoint.http,
                            endpoint.websocket,
                        ),
                        role: role_for(primary, slot),
                        status: ClusterNodeStatus::Unknown,
                    });
                }
            }
        }
        if self.enabled && !self.nodes.is_empty() {
            let maintained = cluster.maintained_nodes();
            for node in &mut metadata.nodes {
                node.status = node_status_for_discovery(
                    node.replica_id,
                    local_node,
                    primary,
                    local_normal,
                    maintained,
                    observations,
                );
            }
        }
        metadata
    }

    /// The static roster's nodes, or the single self node of a disabled
    /// cluster. Learners never come from here.
    pub fn roster_members(&self) -> Vec<RosterMember> {
        if self.enabled && !self.nodes.is_empty() {
            return self
                .nodes
                .iter()
                .map(|node| {
                    let config = node.config();
                    RosterMember {
                        node_id: config.replica_id,
                        endpoint: endpoint(
                            &config.name,
                            &node.replica_host().to_string(),
                            &config.ports,
                        ),
                        rack: config.rack.clone(),
                    }
                })
                .collect();
        }
        vec![RosterMember {
            node_id: SINGLE_NODE_REPLICA_ID,
            endpoint: endpoint(SELF_NODE_NAME, &self.self_advertised, self.self_ports()),
            rack: None,
        }]
    }

    /// The cluster-disabled single node, carrying the address
    /// [`self_advertised_address`] resolved.
    fn self_metadata(&self) -> ClusterMetadata {
        ClusterMetadata {
            name: SINGLE_NODE_CLUSTER_NAME.to_owned(),
            nodes: vec![ClusterNode {
                replica_id: SINGLE_NODE_REPLICA_ID,
                name: SELF_NODE_NAME.to_owned(),
                ip: self.self_advertised.clone(),
                endpoints: ports_to_endpoints(self.self_ports()),
                role: ClusterNodeRole::Leader,
                status: ClusterNodeStatus::Healthy,
            }],
        }
    }
}

/// Client-facing host in normalized form (lowercase hostname, canonical IP),
/// matching what boot validation compared and what redirect URLs render, so
/// textual config variants of one address publish identical metadata. The
/// per-client-network selectors, the catch-all `advertised_address`, and the
/// roster host are consulted in that order
/// ([`ResolvedClusterNode::advertised_for`]), which always resolves: a node
/// whose sources do not parse never becomes a [`ResolvedClusterNode`].
fn client_host(node: &ResolvedClusterNode, client_ip: Option<IpAddr>) -> String {
    node.advertised_for(client_ip).to_string()
}

const fn role_for(primary_index: Option<u8>, replica_id: u8) -> ClusterNodeRole {
    match primary_index {
        Some(primary) if primary == replica_id => ClusterNodeRole::Leader,
        _ => ClusterNodeRole::Follower,
    }
}

/// Only the metadata primary probes its peers, so a backup has no
/// observation of the primary. A backup stays normal only while the
/// heartbeats of that primary keep its view-change timer from firing, so
/// its own normal status is the evidence that the primary is alive. Clients
/// move to a leader only when it reads healthy, and a client of a backup
/// would otherwise never find one.
fn node_status_for_discovery(
    node_id: u8,
    local_node: u8,
    primary: Option<u8>,
    local_normal: bool,
    maintained_mask: u32,
    observations: &[PeerObservation],
) -> ClusterNodeStatus {
    let is_maintained = 1u32
        .checked_shl(u32::from(node_id))
        .is_some_and(|bit| maintained_mask & bit != 0);
    if node_id == local_node {
        return if is_maintained {
            ClusterNodeStatus::Maintenance
        } else if local_normal {
            ClusterNodeStatus::Healthy
        } else {
            ClusterNodeStatus::Starting
        };
    }
    if local_normal && primary == Some(node_id) && primary != Some(local_node) {
        return if is_maintained {
            ClusterNodeStatus::Maintenance
        } else {
            ClusterNodeStatus::Healthy
        };
    }
    if let Some(observation) = observations.iter().find(|obs| obs.node == node_id) {
        return match observation.reachability {
            PeerReachability::Reachable => {
                if is_maintained {
                    ClusterNodeStatus::Maintenance
                } else {
                    ClusterNodeStatus::Healthy
                }
            }
            PeerReachability::Unreachable => ClusterNodeStatus::Unreachable,
            PeerReachability::Unknown => ClusterNodeStatus::Unknown,
        };
    }
    ClusterNodeStatus::Unknown
}

fn endpoint(name: &str, ip: &str, ports: &TransportPorts) -> ClusterNodeEndpoint {
    ClusterNodeEndpoint {
        name: name.to_owned(),
        ip: ip.to_owned(),
        tcp: ports.tcp.unwrap_or(0),
        quic: ports.quic.unwrap_or(0),
        http: ports.http.unwrap_or(0),
        websocket: ports.websocket.unwrap_or(0),
        replica: ports.tcp_replica.unwrap_or(0),
    }
}

fn ports_to_endpoints(ports: &TransportPorts) -> TransportEndpoints {
    TransportEndpoints::new(
        ports.tcp.unwrap_or(0),
        ports.quic.unwrap_or(0),
        ports.http.unwrap_or(0),
        ports.websocket.unwrap_or(0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use configs::cluster::{AdvertisedAddressSelector, ClusterNodeConfig};
    use iggy_binary_protocol::WireEncode;
    use iggy_binary_protocol::responses::system::get_cluster_metadata::{
        ClusterMetadataResponse, ClusterNodeResponse,
    };

    fn node_config(advertised_address: Option<String>) -> ClusterNodeConfig {
        ClusterNodeConfig {
            rack: None,
            name: "node-0".to_owned(),
            ip: Some("10.0.0.1".to_owned()),
            hostname: None,
            advertised_address,
            advertised_addresses: Vec::new(),
            replica_id: 0,
            ports: TransportPorts::default(),
        }
    }

    fn roster_of(node: ClusterNodeConfig) -> ClusterRoster {
        ClusterRoster {
            enabled: true,
            name: "test-cluster".to_owned(),
            geo_origin: String::new(),
            nodes: vec![ResolvedClusterNode::try_from(node).expect("valid roster node")],
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts::default(),
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(AtomicU8::new(METADATA_PRIMARY_UNKNOWN)),
        }
    }

    fn roster(advertised_address: Option<String>) -> ClusterRoster {
        roster_of(node_config(advertised_address))
    }

    #[test]
    fn given_a_removed_voter_when_reporting_the_leader_should_name_the_surviving_node() {
        let roster = roster(None);
        roster.metadata_primary.store(4, Ordering::Relaxed);
        assert_eq!(roster.current_primary_replica_id(), Some(4));
    }

    #[test]
    fn cluster_metadata_reports_each_node_under_its_configured_replica_id() {
        // Listed out of replica-id order, so an id taken from the position
        // would name the wrong replica.
        let mut cluster_roster = roster(None);
        cluster_roster.nodes = [("node-a", 2), ("node-b", 0), ("node-c", 1)]
            .into_iter()
            .map(|(name, replica_id)| {
                let mut node = node_config(None);
                node.name = name.to_owned();
                node.replica_id = replica_id;
                ResolvedClusterNode::try_from(node).expect("valid roster node")
            })
            .collect();

        let metadata = cluster_roster.cluster_metadata(Some(0), None);

        let reported: Vec<_> = metadata
            .nodes
            .iter()
            .map(|node| (node.name.as_str(), node.replica_id, node.role))
            .collect();
        assert_eq!(
            reported,
            [
                ("node-a", 2, ClusterNodeRole::Follower),
                ("node-b", 0, ClusterNodeRole::Leader),
                ("node-c", 1, ClusterNodeRole::Follower),
            ]
        );
    }

    #[test]
    fn cluster_metadata_uses_advertised_address_when_configured() {
        let metadata = roster(Some("203.0.113.10".to_owned())).cluster_metadata(Some(0), None);

        assert_eq!(metadata.nodes[0].ip, "203.0.113.10");
    }

    #[test]
    fn cluster_metadata_falls_back_to_replica_ip() {
        let metadata = roster(None).cluster_metadata(Some(0), None);

        assert_eq!(metadata.nodes[0].ip, "10.0.0.1");
    }

    #[test]
    fn cluster_metadata_normalizes_advertised_hostname_to_lowercase() {
        let metadata =
            roster(Some("Broker.Example.COM".to_owned())).cluster_metadata(Some(0), None);

        assert_eq!(metadata.nodes[0].ip, "broker.example.com");
    }

    #[test]
    fn cluster_metadata_canonicalizes_advertised_ipv6_address() {
        for equivalent_address in ["2001:DB8::1", "[2001:db8::1]"] {
            let metadata =
                roster(Some(equivalent_address.to_owned())).cluster_metadata(Some(0), None);

            assert_eq!(
                metadata.nodes[0].ip, "2001:db8::1",
                "'{equivalent_address}' must publish canonical form"
            );
        }
    }

    #[test]
    fn cluster_metadata_serves_the_selector_address_to_a_matching_client() {
        let mut node = node_config(Some("203.0.113.10".to_owned()));
        node.advertised_addresses = vec![AdvertisedAddressSelector {
            client_cidr: "10.0.0.0/16".to_owned(),
            address: "10.0.0.1".to_owned(),
        }];
        let cluster_roster = roster_of(node);

        let in_network =
            cluster_roster.cluster_metadata(Some(0), Some("10.0.9.9".parse().unwrap()));
        assert_eq!(in_network.nodes[0].ip, "10.0.0.1");

        let out_of_network =
            cluster_roster.cluster_metadata(Some(0), Some("198.51.100.7".parse().unwrap()));
        assert_eq!(out_of_network.nodes[0].ip, "203.0.113.10");
    }

    // Unit-level pin for the hostname-selector flow: it cannot run end to
    // end because the leader-aware SDK client redials any advertised
    // hostname other than `localhost` on every fresh connect, wedging the
    // integration harness readiness probe on an unresolvable name (see
    // cluster_metadata_vsr.rs).
    #[test]
    fn cluster_metadata_serves_a_hostname_selector_normalized_to_lowercase() {
        let mut node = node_config(Some("203.0.113.10".to_owned()));
        node.advertised_addresses = vec![AdvertisedAddressSelector {
            client_cidr: "10.0.0.0/16".to_owned(),
            address: "Broker.Internal.Test".to_owned(),
        }];

        let metadata = roster_of(node).cluster_metadata(Some(0), Some("10.0.9.9".parse().unwrap()));

        assert_eq!(metadata.nodes[0].ip, "broker.internal.test");
    }

    #[test]
    fn resolved_roster_nodes_ignores_a_roster_a_disabled_cluster_never_reads() {
        // The shipped config carries a roster with the cluster off, so an
        // entry that stopped parsing must not fail a boot that never serves
        // it: the validator skips those entries for the same reason.
        let mut cluster = ClusterConfig {
            enabled: false,
            ..ClusterConfig::default()
        };
        cluster.nodes[0].ip = Some("iggy-server".to_owned());

        assert!(
            resolved_roster_nodes(&cluster)
                .expect("no roster to resolve")
                .is_empty()
        );
    }

    #[test]
    fn resolved_roster_nodes_refuses_an_enabled_roster_that_does_not_parse() {
        let mut cluster = ClusterConfig {
            enabled: true,
            ..ClusterConfig::default()
        };
        cluster.nodes[0].ip = Some("iggy-server".to_owned());

        assert!(resolved_roster_nodes(&cluster).is_err());
    }

    #[test]
    fn self_advertised_address_prefers_a_declared_address() {
        assert_eq!(
            self_advertised_address(Some("broker-1.example.com"), "192.0.2.10".parse().unwrap()),
            "broker-1.example.com"
        );
    }

    #[test]
    fn self_advertised_address_falls_back_to_the_bind_address() {
        assert_eq!(
            self_advertised_address(None, "192.0.2.10".parse().unwrap()),
            "192.0.2.10"
        );
        assert_eq!(
            self_advertised_address(None, "2001:db8::1".parse().unwrap()),
            "2001:db8::1"
        );
    }

    #[test]
    fn self_advertised_address_normalizes_a_declared_address() {
        let bind = "192.0.2.10".parse().unwrap();
        // The roster path renders through the same `Display`, so a config
        // variant must not publish differently depending on which path served
        // it.
        assert_eq!(
            self_advertised_address(Some("Broker.Example.COM"), bind),
            "broker.example.com"
        );
        // A client joins the published host to a port; leaving the brackets on
        // would bracket it twice into an address that no longer parses.
        assert_eq!(
            self_advertised_address(Some("[2001:db8::1]"), bind),
            "2001:db8::1"
        );
        assert_eq!(
            self_advertised_address(Some("2001:DB8::1"), bind),
            "2001:db8::1"
        );
    }

    #[test]
    fn given_a_roster_when_naming_the_cluster_should_report_what_the_metadata_read_names() {
        let mut cluster_roster = roster(None);
        cluster_roster.geo_origin = "dc-a".to_owned();
        assert_eq!(
            cluster_roster.identity(Some(7)),
            ClusterIdentity {
                name: "test-cluster".to_owned(),
                geo_origin: Some("dc-a".to_owned()),
                cluster_uid: Some(ClusterUid::from(7)),
            }
        );
        assert_eq!(
            cluster_roster.identity(Some(7)).name,
            cluster_roster.cluster_metadata(None, None).name
        );

        let single = ClusterRoster::disabled();
        assert_eq!(
            single.identity(None),
            ClusterIdentity {
                name: SINGLE_NODE_CLUSTER_NAME.to_owned(),
                geo_origin: None,
                cluster_uid: None,
            }
        );
        assert_eq!(
            single.identity(None).name,
            single.cluster_metadata(None, None).name
        );
    }

    #[test]
    fn given_no_current_probe_when_discovering_peers_should_only_report_local_health() {
        assert_eq!(
            node_status_for_discovery(1, 0, Some(0), true, 0, &[]),
            ClusterNodeStatus::Unknown
        );
        assert_eq!(
            node_status_for_discovery(0, 0, Some(0), false, 0, &[]),
            ClusterNodeStatus::Starting
        );
        assert_eq!(
            node_status_for_discovery(0, 0, Some(0), true, 1, &[]),
            ClusterNodeStatus::Maintenance
        );
        assert_eq!(
            node_status_for_discovery(0, 0, Some(0), true, 0, &[]),
            ClusterNodeStatus::Healthy
        );
    }

    #[test]
    fn given_a_normal_backup_when_discovering_peers_should_report_its_primary_healthy() {
        assert_eq!(
            node_status_for_discovery(0, 1, Some(0), true, 0, &[]),
            ClusterNodeStatus::Healthy
        );
        assert_eq!(
            node_status_for_discovery(0, 1, Some(0), true, 1, &[]),
            ClusterNodeStatus::Maintenance
        );
    }

    #[test]
    fn given_a_backup_outside_a_normal_view_when_discovering_peers_should_not_vouch_for_any_primary()
     {
        assert_eq!(
            node_status_for_discovery(0, 1, Some(0), false, 0, &[]),
            ClusterNodeStatus::Unknown
        );
        assert_eq!(
            node_status_for_discovery(0, 1, None, true, 0, &[]),
            ClusterNodeStatus::Unknown
        );
        assert_eq!(
            node_status_for_discovery(2, 1, Some(0), true, 0, &[]),
            ClusterNodeStatus::Unknown
        );
    }

    #[test]
    fn self_metadata_synthesizes_a_single_leader_node() {
        let roster = ClusterRoster {
            enabled: false,
            name: String::new(),
            geo_origin: String::new(),
            nodes: Vec::new(),
            self_advertised: "broker-1.example.com".to_owned(),
            configured_ports: TransportPorts {
                tcp: Some(8090),
                ..TransportPorts::default()
            },
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(AtomicU8::new(METADATA_PRIMARY_UNKNOWN)),
        };

        let metadata = roster.cluster_metadata(None, None);

        assert_eq!(metadata.nodes.len(), 1);
        assert_eq!(metadata.nodes[0].replica_id, 0);
        assert_eq!(metadata.nodes[0].ip, "broker-1.example.com");
        assert_eq!(metadata.nodes[0].endpoints.tcp, 8090);
        assert_eq!(metadata.nodes[0].role, ClusterNodeRole::Leader);
        assert_eq!(metadata.nodes[0].status, ClusterNodeStatus::Healthy);
    }

    #[test]
    fn self_metadata_reports_bound_ports_once_published() {
        let roster = ClusterRoster {
            enabled: false,
            name: String::new(),
            geo_origin: String::new(),
            nodes: Vec::new(),
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts {
                tcp: Some(0),
                http: Some(0),
                ..TransportPorts::default()
            },
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(AtomicU8::new(METADATA_PRIMARY_UNKNOWN)),
        };
        assert_eq!(
            roster.cluster_metadata(None, None).nodes[0].endpoints.tcp,
            0
        );

        roster.bound_ports.publish(TransportPorts {
            tcp: Some(45001),
            http: Some(45002),
            ..TransportPorts::default()
        });

        let endpoints = roster.cluster_metadata(None, None).nodes[0]
            .endpoints
            .clone();
        assert_eq!(endpoints.tcp, 45001);
        assert_eq!(endpoints.http, 45002);
    }

    /// The legacy read keeps its bytes and JSON for released clients.
    #[test]
    fn given_a_roster_when_building_the_legacy_metadata_should_keep_its_bytes_and_json() {
        let mut node = node_config(None);
        node.ports = TransportPorts {
            tcp: Some(8090),
            http: Some(3000),
            tcp_replica: Some(8091),
            ..TransportPorts::default()
        };
        let metadata = roster_of(node).cluster_metadata(Some(0), None);
        let nodes = metadata.nodes.iter().cloned();
        let response = ClusterMetadataResponse {
            name: metadata.name.clone(),
            nodes: nodes.map(ClusterNodeResponse::from).collect(),
        };
        let mut expected = vec![12, 0, 0, 0];
        expected.extend_from_slice(b"test-cluster");
        expected.extend_from_slice(&[1, 0, 0, 0, 0, 6, 0, 0, 0]);
        expected.extend_from_slice(b"node-0");
        expected.extend_from_slice(&[8, 0, 0, 0]);
        expected.extend_from_slice(b"10.0.0.1");
        expected.extend_from_slice(&[0x9a, 0x1f, 0, 0, 0xb8, 0x0b, 0, 0, 0, 0]);
        assert_eq!(&response.to_bytes()[..], &expected[..]);
        assert_eq!(
            serde_json::to_string(&metadata).unwrap(),
            r#"{"name":"test-cluster","nodes":[{"replica_id":0,"name":"node-0","ip":"10.0.0.1","endpoints":{"tcp":8090,"quic":0,"http":3000,"websocket":0},"role":"leader","status":"healthy"}]}"#
        );
    }
}
