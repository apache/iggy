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

//! `GetNodeRacks` (24): the rack of each node that has one, from the same
//! roster and admissions as `GetClusterMembers`, for any signed-in client.

use crate::cluster_meta::ClusterRoster;
use crate::shell::{ShellBus, ShellShard};
use consensus::MetadataHandle;
use iggy_binary_protocol::responses::system::{NodeRackResponse, NodeRacksResponse};
use iggy_binary_protocol::{PrepareHeader, WireName};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::{ClusterState, node_mask};
use server_common::Message;
use std::collections::BTreeMap;
use std::rc::Rc;

/// The racks of the nodes as this shard's metadata knows them.
pub fn node_racks_from_shard<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    roster: &ClusterRoster,
) -> NodeRacksResponse
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let now_us = shard.bus.realtime_micros();
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| node_racks(roster, &inner.cluster, now_us))
}

/// The roster nodes that kept their slot and the admitted nodes, each with
/// the rack it named. A rack that is no wire name is left out, so the
/// client reads that node as one in no rack.
fn node_racks(roster: &ClusterRoster, cluster: &ClusterState, now_us: u64) -> NodeRacksResponse {
    let released = cluster.released_slots();
    let roster_racks = roster
        .roster_members()
        .into_iter()
        .filter(|member| released & node_mask(&[member.node_id]) == 0)
        .filter_map(|member| Some((member.node_id, WireName::new(member.rack?).ok()?)));
    let admitted_racks = cluster.admitted_nodes(now_us).filter_map(|admission| {
        Some((
            admission.slot.get(),
            WireName::new(admission.rack.clone()?).ok()?,
        ))
    });
    let racks: BTreeMap<u8, WireName> = roster_racks.chain(admitted_racks).collect();
    NodeRacksResponse {
        racks: racks
            .into_iter()
            .map(|(node_id, rack)| NodeRackResponse { node_id, rack })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use configs::cluster::{ClusterNodeConfig, ResolvedClusterNode, TransportPorts};
    use std::sync::Arc;
    use std::sync::atomic::AtomicU8;

    fn roster(racks: &[Option<&str>]) -> ClusterRoster {
        let node = |replica_id: u8, rack: Option<&str>| {
            ResolvedClusterNode::try_from(ClusterNodeConfig {
                name: format!("node-{replica_id}"),
                ip: Some(format!("10.0.0.{}", replica_id + 1)),
                hostname: None,
                advertised_address: None,
                advertised_addresses: Vec::new(),
                replica_id,
                ports: TransportPorts {
                    tcp: Some(8090),
                    tcp_replica: Some(8091),
                    ..TransportPorts::default()
                },
                rack: rack.map(str::to_owned),
            })
            .expect("valid roster node")
        };
        ClusterRoster {
            enabled: true,
            name: "test-cluster".to_owned(),
            geo_origin: String::new(),
            nodes: racks
                .iter()
                .zip(0..)
                .map(|(rack, replica_id)| node(replica_id, *rack))
                .collect(),
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts::default(),
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(AtomicU8::new(0)),
        }
    }

    #[test]
    fn given_a_roster_with_racks_on_some_nodes_when_listed_should_name_only_those_in_id_order() {
        let response = node_racks(
            &roster(&[Some("zone-a"), None, Some("zone-c")]),
            &ClusterState::default(),
            0,
        );
        let listed: Vec<(u8, &str)> = response
            .racks
            .iter()
            .map(|entry| (entry.node_id, entry.rack.as_str()))
            .collect();
        assert_eq!(listed, vec![(0, "zone-a"), (2, "zone-c")]);
    }

    #[test]
    fn given_a_roster_without_racks_when_listed_should_be_empty() {
        let response = node_racks(&roster(&[None, None, None]), &ClusterState::default(), 0);
        assert_eq!(response, NodeRacksResponse::default());
    }
}
