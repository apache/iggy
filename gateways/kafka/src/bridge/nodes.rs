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

//! The Iggy nodes that a new client of the gateway can dial.
//!
//! A new SDK client knows only the address it is given, until it signs in and reads the roster.
//! The gateway opens new clients all the time: for each producer session, each SASL login, and
//! each read or offset client that a timeout dropped. Beside a stopped node, the configured
//! address is down, so a new client also tries the nodes of the last roster that the bridge read.
//! That roster comes from the cluster itself, so a new client never reaches another cluster.
//!
//! The roster also names the metadata primary. It knows every user, so it is the first node that a
//! SASL login asks after another node refused.
//!
//! With the roster, the bridge reads the size of the cluster and the replication factor that Iggy
//! gives a topic by default. Kafka requests that create topics report both.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use iggy::prelude::{ClusterMetadata, ClusterNodeRole, IggyError};

/// How long an address that a dial could not reach stays at the back of the dial order.
const UNREACHABLE_FOR: Duration = Duration::from_secs(30);

/// The cluster name that a server without a cluster reports in its roster.
const UNCLUSTERED_NAME: &str = "single-node";

/// The nodes of the last roster that the bridge read. Clones share one list.
#[derive(Debug, Clone, Default)]
pub struct KnownNodes(Arc<Mutex<Known>>);

#[derive(Debug, Default)]
struct Known {
    /// The TCP address of each node, in roster order.
    roster: Vec<String>,
    /// The TCP address of the metadata primary, if the last roster named one.
    primary: Option<String>,
    /// How many nodes the last roster listed, the ones without an address among them. 0 until
    /// the bridge reads one.
    node_count: usize,
    /// Whether the last roster came from a server without a cluster.
    unclustered: bool,
    /// The replication factor Iggy gives a topic that names none, from its last answer.
    default_replication_factor: Option<u32>,
    /// Until when each address that a dial could not reach stays at the back.
    unreachable: HashMap<String, Instant>,
}

/// The nodes to ask after another node refused a sign-in. See [`KnownNodes::second_opinion`].
#[derive(Debug, PartialEq, Eq)]
pub struct SecondOpinion {
    /// The TCP address of each node, in the order to ask them.
    pub nodes: Vec<String>,
    /// How many of `nodes` have to refuse the sign-in too: one, or two when the roster does not
    /// list the address that refused it. Such an address, for example a load balancer, can lead to
    /// any of `nodes`, so its refusal does not count beside theirs.
    pub refusals_needed: usize,
}

impl KnownNodes {
    /// Replaces the roster with the TCP address of each node in `metadata`. A node without a TCP
    /// port, or one that advertises a wildcard address, cannot be dialed, so it is left out.
    pub fn learn(&self, metadata: &ClusterMetadata) {
        let roster = metadata
            .nodes
            .iter()
            .filter_map(|node| tcp_address(&node.ip, node.endpoints.tcp))
            .collect();
        let primary = metadata
            .nodes
            .iter()
            .find(|node| node.role == ClusterNodeRole::Leader)
            .and_then(|node| tcp_address(&node.ip, node.endpoints.tcp));
        let mut known = self.known();
        known.roster = roster;
        known.primary = primary;
        known.node_count = metadata.nodes.len();
        known.unclustered = metadata.nodes.len() == 1 && metadata.name == UNCLUSTERED_NAME;
    }

    /// How many nodes the last roster listed, or `None` before the bridge reads one.
    #[must_use]
    pub fn node_count(&self) -> Option<usize> {
        Some(self.known().node_count).filter(|count| *count > 0)
    }

    /// Whether Iggy runs without a cluster, so one node takes every write. `false` before the
    /// bridge reads a roster. Also `false` for a cluster of one node, because it can grow long
    /// before the bridge reads the next roster.
    #[must_use]
    pub fn is_unclustered(&self) -> bool {
        self.known().unclustered
    }

    /// Records the replication factor Iggy gives a topic that names none.
    pub fn learn_default_replication_factor(&self, factor: u32) {
        self.known().default_replication_factor = Some(factor);
    }

    /// The replication factor Iggy gives a topic that names none, or `None` before the bridge
    /// reads it.
    #[must_use]
    pub fn default_replication_factor(&self) -> Option<u32> {
        self.known().default_replication_factor
    }

    /// The addresses a new client tries in turn: `configured` first, then each node of the
    /// roster. An address that a dial could not reach in the last 30 s goes to the back.
    #[must_use]
    pub fn dial_order(&self, configured: &str) -> Vec<String> {
        let known = self.known();
        let mut order = vec![configured.to_owned()];
        for address in &known.roster {
            if !order.iter().any(|listed| same_address(listed, address)) {
                order.push(address.clone());
            }
        }
        let (mut reachable, unreachable): (Vec<String>, Vec<String>) = order
            .into_iter()
            .partition(|address| !known.is_unreachable(address));
        drop(known);
        reachable.extend(unreachable);
        reachable
    }

    /// Who can confirm that the node at `refusing` was right to refuse a sign-in: every other node
    /// of the roster, the metadata primary first. An address that a dial could not reach lately
    /// comes last. `None` without a roster of several nodes, so that refusal decides alone.
    #[must_use]
    pub fn second_opinion(&self, refusing: &str) -> Option<SecondOpinion> {
        let known = self.known();
        if known.node_count < 2 {
            return None;
        }
        let mut nodes: Vec<String> = Vec::with_capacity(known.roster.len());
        for address in &known.roster {
            let taken = |other: &str| same_address(other, address);
            if !taken(refusing) && !nodes.iter().any(|node| taken(node)) {
                nodes.push(address.clone());
            }
        }
        nodes.sort_by_cached_key(|address| {
            (known.is_unreachable(address), !known.is_primary(address))
        });
        let is_listed = known
            .roster
            .iter()
            .any(|address| same_address(address, refusing));
        drop(known);
        Some(SecondOpinion {
            nodes,
            refusals_needed: if is_listed { 1 } else { 2 },
        })
    }

    /// Moves `address` to the back of the dial order for a while.
    pub fn mark_unreachable(&self, address: &str) {
        let _: Option<Instant> = self
            .known()
            .unreachable
            .insert(address.to_owned(), Instant::now() + UNREACHABLE_FOR);
    }

    /// Puts `address` back in its place in the dial order.
    pub fn mark_reachable(&self, address: &str) {
        let _: Option<Instant> = self.known().unreachable.remove(address);
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Known {
    /// Whether a dial could not reach `address` in the last 30 s.
    fn is_unreachable(&self, address: &str) -> bool {
        self.unreachable
            .get(address)
            .is_some_and(|until| *until > Instant::now())
    }

    fn is_primary(&self, address: &str) -> bool {
        self.primary
            .as_deref()
            .is_some_and(|primary| same_address(primary, address))
    }
}

/// Whether `error` says that a client could not reach its node, so that another node can still
/// answer.
#[must_use]
pub const fn is_unreachable(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::CannotEstablishConnection
            | IggyError::Disconnected
            | IggyError::NotConnected
            | IggyError::TcpError
    )
}

/// `ip:port`, with a literal IPv6 address in brackets. `None` for port 0 or a wildcard address.
fn tcp_address(raw_ip: &str, port: u16) -> Option<String> {
    let host = raw_ip.trim_start_matches('[').trim_end_matches(']');
    if port == 0 || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_unspecified()) {
        return None;
    }
    if host.contains(':') {
        Some(format!("[{host}]:{port}"))
    } else {
        Some(format!("{host}:{port}"))
    }
}

/// Whether two addresses name the same socket, comparing literal addresses as addresses.
fn same_address(first: &str, second: &str) -> bool {
    match (first.parse::<SocketAddr>(), second.parse::<SocketAddr>()) {
        (Ok(first), Ok(second)) => first == second,
        _ => first == second,
    }
}

#[cfg(test)]
mod tests {
    use iggy::prelude::{ClusterNode, ClusterNodeStatus, TransportEndpoints};

    use super::*;

    fn node(replica_id: u8, ip: &str, tcp: u16) -> ClusterNode {
        ClusterNode {
            replica_id,
            name: format!("iggy-node-{replica_id}"),
            ip: ip.to_string(),
            endpoints: TransportEndpoints {
                tcp,
                quic: 8080,
                http: 3000,
                websocket: 8092,
            },
            role: ClusterNodeRole::Follower,
            status: ClusterNodeStatus::Healthy,
        }
    }

    fn roster(nodes: Vec<ClusterNode>) -> ClusterMetadata {
        ClusterMetadata {
            name: "iggy-cluster".to_string(),
            nodes,
        }
    }

    #[test]
    fn given_a_roster_when_dialing_should_try_the_configured_address_then_each_other_node() {
        let known = KnownNodes::default();
        known.learn(&roster(vec![
            node(0, "10.0.0.1", 8090),
            node(1, "10.0.0.2", 8090),
            node(2, "10.0.0.3", 8090),
        ]));

        assert_eq!(
            known.dial_order("10.0.0.2:8090"),
            ["10.0.0.2:8090", "10.0.0.1:8090", "10.0.0.3:8090"]
        );
    }

    #[test]
    fn given_nodes_that_cannot_be_dialed_when_learning_should_leave_them_out() {
        let known = KnownNodes::default();
        known.learn(&roster(vec![
            node(0, "0.0.0.0", 8090),
            node(1, "::", 8090),
            node(2, "10.0.0.3", 0),
            node(3, "fd00::4", 8090),
        ]));

        assert_eq!(
            known.dial_order("iggy:8090"),
            ["iggy:8090", "[fd00::4]:8090"]
        );
        assert_eq!(known.node_count(), Some(4), "every node counts");
    }

    #[test]
    fn given_no_roster_yet_should_know_no_node_count() {
        assert_eq!(KnownNodes::default().node_count(), None);
        assert!(!KnownNodes::default().is_unclustered());
    }

    #[test]
    fn given_one_node_when_learning_should_tell_a_server_without_a_cluster_from_a_cluster() {
        let known = KnownNodes::default();
        let of_one = |name: &str| ClusterMetadata {
            name: name.to_string(),
            nodes: vec![node(0, "10.0.0.1", 8090)],
        };

        known.learn(&of_one(UNCLUSTERED_NAME));
        assert!(known.is_unclustered());

        known.learn(&of_one("iggy-cluster"));
        assert!(!known.is_unclustered(), "a cluster of one node can grow");
        assert_eq!(known.node_count(), Some(1));
    }

    #[test]
    fn given_a_node_that_a_dial_could_not_reach_should_try_it_last_until_it_answers() {
        let known = KnownNodes::default();
        known.learn(&roster(vec![
            node(0, "10.0.0.1", 8090),
            node(1, "10.0.0.2", 8090),
        ]));

        known.mark_unreachable("10.0.0.1:8090");
        assert_eq!(
            known.dial_order("10.0.0.1:8090"),
            ["10.0.0.2:8090", "10.0.0.1:8090"]
        );

        known.mark_reachable("10.0.0.1:8090");
        assert_eq!(
            known.dial_order("10.0.0.1:8090"),
            ["10.0.0.1:8090", "10.0.0.2:8090"]
        );
    }

    #[test]
    fn given_no_roster_when_dialing_should_try_the_configured_address_alone() {
        assert_eq!(
            KnownNodes::default().dial_order("127.0.0.1:8090"),
            ["127.0.0.1:8090"]
        );
    }

    fn asking(nodes: &[&str], refusals_needed: usize) -> SecondOpinion {
        SecondOpinion {
            nodes: nodes.iter().map(|node| (*node).to_string()).collect(),
            refusals_needed,
        }
    }

    /// Three nodes, and the second one is the metadata primary.
    fn led_by_the_second() -> KnownNodes {
        let known = KnownNodes::default();
        let mut primary = node(1, "10.0.0.2", 8090);
        primary.role = ClusterNodeRole::Leader;
        known.learn(&roster(vec![
            node(0, "10.0.0.1", 8090),
            primary,
            node(2, "10.0.0.3", 8090),
        ]));
        known
    }

    #[test]
    fn given_a_node_that_refuses_when_another_is_asked_should_take_the_primary() {
        let known = led_by_the_second();

        assert_eq!(
            known.second_opinion("10.0.0.3:8090"),
            Some(asking(&["10.0.0.2:8090", "10.0.0.1:8090"], 1))
        );
    }

    #[test]
    fn given_the_primary_refuses_when_another_is_asked_should_take_the_next_node() {
        let known = led_by_the_second();

        assert_eq!(
            known.second_opinion("10.0.0.2:8090"),
            Some(asking(&["10.0.0.1:8090", "10.0.0.3:8090"], 1))
        );
    }

    /// A load balancer can lead to any node, so its refusal can come from one of the three.
    #[test]
    fn given_an_address_outside_the_roster_when_it_refuses_should_need_two_nodes_of_the_roster() {
        let known = led_by_the_second();

        assert_eq!(
            known.second_opinion("iggy.internal:8090"),
            Some(asking(
                &["10.0.0.2:8090", "10.0.0.1:8090", "10.0.0.3:8090"],
                2
            ))
        );
    }

    /// The second node has no address that a client can dial, so nothing confirms the refusal.
    #[test]
    fn given_one_node_that_can_be_dialed_when_it_refuses_should_name_no_node_to_confirm_it() {
        let known = KnownNodes::default();
        known.learn(&roster(vec![
            node(0, "10.0.0.1", 8090),
            node(1, "0.0.0.0", 8090),
        ]));

        assert_eq!(known.second_opinion("10.0.0.1:8090"), Some(asking(&[], 1)));
        assert_eq!(
            known.second_opinion("iggy.internal:8090"),
            Some(asking(&["10.0.0.1:8090"], 2))
        );
    }

    #[test]
    fn given_two_nodes_that_advertise_one_address_when_another_is_asked_should_take_it_once() {
        let known = KnownNodes::default();
        known.learn(&roster(vec![
            node(0, "10.0.0.1", 8090),
            node(1, "10.0.0.2", 8090),
            node(2, "10.0.0.2", 8090),
        ]));

        assert_eq!(
            known.second_opinion("iggy.internal:8090"),
            Some(asking(&["10.0.0.1:8090", "10.0.0.2:8090"], 2))
        );
    }

    #[test]
    fn given_the_primary_is_out_of_reach_when_another_is_asked_should_take_a_node_in_reach() {
        let known = led_by_the_second();
        known.mark_unreachable("10.0.0.2:8090");

        assert_eq!(
            known.second_opinion("10.0.0.1:8090"),
            Some(asking(&["10.0.0.3:8090", "10.0.0.2:8090"], 1))
        );
        known.mark_unreachable("10.0.0.3:8090");
        assert_eq!(
            known.second_opinion("10.0.0.1:8090"),
            Some(asking(&["10.0.0.2:8090", "10.0.0.3:8090"], 1)),
            "with every other node out of reach, the primary can be back first"
        );
    }

    #[test]
    fn given_one_node_when_it_refuses_should_name_no_other() {
        let known = KnownNodes::default();
        assert_eq!(known.second_opinion("iggy:8090"), None);

        known.learn(&roster(vec![node(0, "10.0.0.1", 8090)]));
        assert_eq!(
            known.second_opinion("iggy:8090"),
            None,
            "both addresses name the only node"
        );
    }

    #[test]
    fn given_errors_when_classifying_should_move_on_only_from_a_node_out_of_reach() {
        assert!(is_unreachable(&IggyError::CannotEstablishConnection));
        assert!(is_unreachable(&IggyError::Disconnected));
        assert!(!is_unreachable(&IggyError::InvalidCredentials));
        assert!(!is_unreachable(&IggyError::Unauthenticated));
    }
}
