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

//! Normal replica links to nodes outside the static roster over loopback
//! TCP. Voters 0 and 1 form the roster. Nodes above it are directory peers
//! that a voter links to from committed directory facts.

#![expect(
    clippy::future_not_send,
    reason = "compio runs each test on one thread, and the buses it drives hold `Rc` and `RefCell` state"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    unused_results,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]

mod common;

use async_channel::Receiver;
use aws_lc_rs::digest::{SHA256, digest};
use common::{
    header_only, install_dialed_replicas_locally, install_replicas_locally, loopback,
    set_replica_ctx, set_replica_ctx_with_tls,
};
use iggy_binary_protocol::Command;
use iggy_common::{ReplicaEndpoint, StorageIncarnation};
use message_bus::connector::start as start_connector;
use message_bus::replica::auth::ReplicaAuth;
use message_bus::replica::handshake::ReplicaTlsCtx;
use message_bus::replica::listener::{MessageHandler, bind, run};
use message_bus::transports::tls::{
    REPLICA_ALPN, TlsServerCredentials, client_config_builder, default_crypto_provider,
    install_default_crypto_provider, self_signed_for_loopback, server_config_builder,
};
use message_bus::{DirectoryPeer, IggyMessageBus, MessageBus};
use rustls::RootCertStore;
use rustls::server::WebPkiClientVerifier;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

const CLUSTER: u128 = 0xD1EC;
const CLUSTER_SECRET: &[u8] = b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROSTER: u8 = 2;
const VOTER: u8 = 0;
const LEARNER: u8 = 5;
const OTHER_LEARNER: u8 = 6;
const INCARNATION: u128 = 0x0bad_cafe_0000_0001;
const OTHER_INCARNATION: u128 = 0x0bad_cafe_0000_0002;
const STALE_INCARNATION: u128 = 0x0bad_cafe_0000_0003;
const PERIOD: Duration = Duration::from_millis(100);
const LINK_TIMEOUT: Duration = Duration::from_secs(5);
/// Enough sweeps for a refused link to have been retried several times.
const REFUSED_WINDOW: Duration = Duration::from_millis(600);

/// A node that holds the cluster secret and a CA-trusted certificate, but not
/// the one pinned for the voter ID it announces, is refused by the acceptor.
#[compio::test]
async fn given_mutual_tls_when_a_voter_connects_its_certificate_must_match_its_slot() {
    install_default_crypto_provider();
    let [voter_key, learner_key, impostor_key] = [(); 3].map(|()| self_signed_for_loopback());
    let roots = trusted_roots([&voter_key, &learner_key, &impostor_key]);
    let mut pins = vec![None; usize::from(VOTER) + 1];
    pins[usize::from(VOTER)] = Some(fingerprint(&voter_key));
    for (dialer_key, accepted) in [(&voter_key, true), (&impostor_key, false)] {
        let voter = spawn_node(
            VOTER,
            Some(cluster_auth()),
            Some(mutual_tls(&roots, dialer_key, pins.clone())),
        )
        .await;
        let learner = spawn_learner(
            LEARNER,
            INCARNATION,
            Some(cluster_auth()),
            Some(mutual_tls(&roots, &learner_key, pins.clone())),
        )
        .await;
        if accepted {
            // The learner's DNS-only certificate cannot authenticate its IP,
            // even though the static slot name would match that certificate.
            set_peer(&voter, LEARNER, &learner, INCARNATION);
            compio::time::sleep(REFUSED_WINDOW).await;
            assert!(!linked(&voter, LEARNER));
        }
        set_dns_learner(&voter, &learner, None);
        if accepted {
            wait_until(|| linked(&voter, LEARNER) && linked(&learner, VOTER)).await;
            send(&voter, LEARNER, Command::Commit).await;
            assert_eq!(receive(&learner).await, (VOTER, Command::Commit));
        } else {
            compio::time::sleep(REFUSED_WINDOW).await;
            assert!(!linked(&learner, VOTER));
            assert!(!linked(&voter, LEARNER));
        }
        shutdown([voter, learner]).await;
    }
}

/// The acceptor pins nothing, so only the dialer's check can refuse a learner
/// slot that presents the certificate pinned for a voter.
#[compio::test]
async fn given_mutual_tls_when_a_directory_peer_presents_a_voter_certificate_should_be_refused_by_the_dialer()
 {
    install_default_crypto_provider();
    let [voter_key, learner_key, former_key] = [(); 3].map(|()| self_signed_for_loopback());
    let roots = trusted_roots([&voter_key, &learner_key, &former_key]);
    let mut pins = vec![None; usize::from(VOTER) + 1];
    pins[usize::from(VOTER)] = Some(fingerprint(&voter_key));
    for (acceptor_key, accepted) in [
        (&learner_key, true),
        (&voter_key, false),
        (&former_key, false),
    ] {
        let voter = spawn_node(
            VOTER,
            Some(cluster_auth()),
            Some(mutual_tls(&roots, &voter_key, pins.clone())),
        )
        .await;
        let learner = spawn_learner(
            LEARNER,
            INCARNATION,
            Some(cluster_auth()),
            Some(mutual_tls(&roots, acceptor_key, Vec::new())),
        )
        .await;
        set_dns_learner(&voter, &learner, Some(fingerprint(&learner_key)));
        if accepted {
            wait_until(|| linked(&voter, LEARNER) && linked(&learner, VOTER)).await;
        } else {
            compio::time::sleep(REFUSED_WINDOW).await;
            assert!(!linked(&voter, LEARNER));
            assert!(!linked(&learner, VOTER));
        }
        shutdown([voter, learner]).await;
    }
}

/// The first learner slot sits right past the roster. Both ends bind its
/// incarnation into the link, as for any higher slot, or the MACs differ.
#[compio::test]
async fn given_learner_at_the_first_slot_past_the_roster_when_a_voter_dials_should_link() {
    let voter = spawn_node(VOTER, Some(cluster_auth()), None).await;
    let learner = spawn_learner(ROSTER, INCARNATION, Some(cluster_auth()), None).await;
    set_peer(&voter, ROSTER, &learner, INCARNATION);
    wait_until(|| linked(&voter, ROSTER) && linked(&learner, VOTER)).await;
    send(&voter, ROSTER, Command::Commit).await;
    assert_eq!(receive(&learner).await, (VOTER, Command::Commit));
    shutdown([voter, learner]).await;
}

#[compio::test]
async fn given_directory_peer_below_self_when_it_dials_should_accept_it() {
    let lower = spawn_learner(LEARNER, INCARNATION, Some(cluster_auth()), None).await;
    let higher = spawn_learner(OTHER_LEARNER, OTHER_INCARNATION, Some(cluster_auth()), None).await;

    set_peer(&higher, LEARNER, &lower, INCARNATION);
    set_peer(&lower, OTHER_LEARNER, &higher, OTHER_INCARNATION);

    wait_until(|| linked(&lower, OTHER_LEARNER) && linked(&higher, LEARNER)).await;
    send(&lower, OTHER_LEARNER, Command::Prepare).await;
    assert_eq!(receive(&higher).await, (LEARNER, Command::Prepare));
    send(&higher, LEARNER, Command::PrepareOk).await;
    assert_eq!(receive(&lower).await, (OTHER_LEARNER, Command::PrepareOk));
    shutdown([lower, higher]).await;
}

#[compio::test]
async fn given_a_directory_peer_when_using_tls_should_deliver_frames_at_its_admitted_endpoint() {
    install_default_crypto_provider();
    let (certificates, key) =
        server_common::generate_self_signed_certificate(&loopback().ip().to_string())
            .expect("certificate for the admitted address");
    let mut roots = RootCertStore::empty();
    roots
        .add(certificates[0].clone())
        .expect("trust the test certificate");
    let mut client = rustls::ClientConfig::builder_with_provider(default_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3 protocol version")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut server = rustls::ServerConfig::builder_with_provider(default_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3 protocol version")
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .expect("server credentials");
    client.alpn_protocols = vec![REPLICA_ALPN.to_vec()];
    server.alpn_protocols.clone_from(&client.alpn_protocols);
    let tls = Rc::new(ReplicaTlsCtx {
        voter_certificates: Vec::new(),
        server: Arc::new(server),
        client: Arc::new(client),
        peer_names: HashMap::new(),
    });
    let voter = spawn_node(VOTER, Some(cluster_auth()), Some(Rc::clone(&tls))).await;
    let learner = spawn_learner(LEARNER, INCARNATION, Some(cluster_auth()), Some(tls)).await;
    set_peer(&voter, LEARNER, &learner, INCARNATION);
    wait_until(|| linked(&voter, LEARNER) && linked(&learner, VOTER)).await;
    send(&voter, LEARNER, Command::Commit).await;
    assert_eq!(receive(&learner).await, (VOTER, Command::Commit));
    shutdown([voter, learner]).await;
}

#[compio::test]
async fn given_peer_neither_roster_nor_directory_when_it_dials_should_be_refused() {
    let dialer = spawn_learner(LEARNER, INCARNATION, Some(cluster_auth()), None).await;
    let acceptor =
        spawn_learner(OTHER_LEARNER, OTHER_INCARNATION, Some(cluster_auth()), None).await;

    set_peer(&dialer, OTHER_LEARNER, &acceptor, OTHER_INCARNATION);

    compio::time::sleep(REFUSED_WINDOW).await;
    assert!(!dialer.bus.replicas().contains(OTHER_LEARNER));
    assert!(!acceptor.bus.replicas().contains(LEARNER));
    assert!(
        acceptor.bus.take_replica_link_stats().preamble_refusals > 0,
        "the acceptor refused the dialer at its preamble"
    );
    shutdown([dialer, acceptor]).await;
}

#[compio::test]
async fn given_stale_incarnation_for_a_directory_slot_when_it_links_should_be_refused() {
    let voter = spawn_node(VOTER, Some(cluster_auth()), None).await;
    let stale_disk = spawn_learner(LEARNER, STALE_INCARNATION, Some(cluster_auth()), None).await;

    set_peer(&voter, LEARNER, &stale_disk, INCARNATION);

    compio::time::sleep(REFUSED_WINDOW).await;
    assert!(!voter.bus.replicas().contains(LEARNER));
    assert!(!stale_disk.bus.replicas().contains(VOTER));
    assert!(
        voter.bus.take_replica_link_stats().handshake_failures > 0,
        "the voter dialed the slot and its handshake failed"
    );

    // The same node links once the directory names its incarnation.
    set_peer(&voter, LEARNER, &stale_disk, STALE_INCARNATION);
    wait_until(|| linked(&voter, LEARNER) && linked(&stale_disk, VOTER)).await;
    shutdown([voter, stale_disk]).await;
}

#[compio::test]
async fn given_linked_directory_peer_when_removed_should_close_its_links() {
    let voter = spawn_node(VOTER, Some(cluster_auth()), None).await;
    let learner = spawn_learner(LEARNER, INCARNATION, Some(cluster_auth()), None).await;
    set_peer(&voter, LEARNER, &learner, INCARNATION);
    wait_until(|| linked(&voter, LEARNER) && linked(&learner, VOTER)).await;

    voter.bus.set_directory_peers(Vec::new());

    wait_until(|| {
        !voter.bus.replicas().contains(LEARNER) && !learner.bus.replicas().contains(VOTER)
    })
    .await;
    compio::time::sleep(REFUSED_WINDOW).await;
    assert!(
        !voter.bus.replicas().contains(LEARNER),
        "a removed peer is not dialed again"
    );
    shutdown([voter, learner]).await;
}

#[compio::test]
async fn given_directory_peer_above_self_when_its_endpoint_changes_should_dial_the_new_endpoint_and_deliver_frames_with_its_slot()
 {
    let voter = spawn_node(VOTER, Some(cluster_auth()), None).await;
    let old_endpoint = spawn_learner(LEARNER, INCARNATION, Some(cluster_auth()), None).await;
    set_peer(&voter, LEARNER, &old_endpoint, INCARNATION);
    wait_until(|| linked(&voter, LEARNER) && linked(&old_endpoint, VOTER)).await;
    let new_endpoint = spawn_learner(LEARNER, INCARNATION, Some(cluster_auth()), None).await;

    set_peer(&voter, LEARNER, &new_endpoint, INCARNATION);

    wait_until(|| {
        linked(&voter, LEARNER)
            && linked(&new_endpoint, VOTER)
            && !old_endpoint.bus.replicas().contains(VOTER)
    })
    .await;
    send(&new_endpoint, VOTER, Command::Prepare).await;
    assert_eq!(receive(&voter).await, (LEARNER, Command::Prepare));
    send(&voter, LEARNER, Command::Commit).await;
    assert_eq!(receive(&new_endpoint).await, (VOTER, Command::Commit));
    shutdown([voter, old_endpoint, new_endpoint]).await;
}

#[compio::test]
async fn given_replica_auth_off_when_a_directory_peer_is_dialed_should_refuse_the_link() {
    let voter = spawn_node(VOTER, None, None).await;
    let learner = spawn_learner(LEARNER, INCARNATION, None, None).await;

    set_peer(&voter, LEARNER, &learner, INCARNATION);

    compio::time::sleep(REFUSED_WINDOW).await;
    assert!(!voter.bus.replicas().contains(LEARNER));
    assert!(!learner.bus.replicas().contains(VOTER));
    assert!(voter.bus.take_replica_link_stats().handshake_failures > 0);
    shutdown([voter, learner]).await;
}

struct Node {
    bus: Rc<IggyMessageBus>,
    addr: SocketAddr,
    self_id: u8,
    frames: Receiver<(u8, Command)>,
}

/// A node of the roster `0..ROSTER` cluster with its listener and connector running.
async fn spawn_node(
    self_id: u8,
    auth: Option<ReplicaAuth>,
    tls: Option<Rc<ReplicaTlsCtx>>,
) -> Node {
    let bus = Rc::new(IggyMessageBus::new(0));
    if let Some(tls) = tls {
        set_replica_ctx_with_tls(&bus, CLUSTER, self_id, ROSTER, auth, tls);
    } else {
        set_replica_ctx(&bus, CLUSTER, self_id, ROSTER, auth);
    }
    let (sender, frames) = async_channel::unbounded();
    let on_message: MessageHandler = Rc::new(move |replica, message| {
        sender
            .try_send((replica.replica, message.header().command))
            .ok();
    });
    let (listener, addr) = bind(loopback()).await.expect("bind the replica port");
    let token = bus.token();
    let accept = install_replicas_locally(Rc::clone(&bus), on_message.clone());
    bus.track_background(compio::runtime::spawn(async move {
        run(listener, token, accept).await;
    }));
    let dial = install_dialed_replicas_locally(Rc::clone(&bus), on_message);
    start_connector(&bus, self_id, Vec::new(), dial, PERIOD).await;
    Node {
        bus,
        addr,
        self_id,
        frames,
    }
}

/// A node outside the roster whose disk has `incarnation`.
async fn spawn_learner(
    slot: u8,
    incarnation: u128,
    auth: Option<ReplicaAuth>,
    tls: Option<Rc<ReplicaTlsCtx>>,
) -> Node {
    let node = spawn_node(slot, auth, tls).await;
    node.bus
        .set_self_incarnation(StorageIncarnation::from(incarnation));
    node
}

fn cluster_auth() -> ReplicaAuth {
    ReplicaAuth::new(CLUSTER_SECRET)
}

fn trusted_roots<const N: usize>(keys: [&TlsServerCredentials; N]) -> Arc<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for key in keys {
        roots
            .add(key.cert_chain[0].clone())
            .expect("trust the test certificate");
    }
    Arc::new(roots)
}

fn fingerprint(key: &TlsServerCredentials) -> [u8; 32] {
    digest(&SHA256, key.cert_chain[0].as_ref())
        .as_ref()
        .try_into()
        .expect("a SHA-256 digest")
}

/// Mutual TLS trusting `roots`, presenting `key` on both sides and checking
/// peers against the voter `pins`.
fn mutual_tls(
    roots: &Arc<RootCertStore>,
    key: &TlsServerCredentials,
    pins: Vec<Option<[u8; 32]>>,
) -> Rc<ReplicaTlsCtx> {
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::clone(roots), default_crypto_provider())
            .build()
            .expect("client verifier");
    let mut server = server_config_builder()
        .expect("server config builder")
        .with_client_cert_verifier(verifier)
        .with_single_cert(key.cert_chain.clone(), key.key_der.clone_key())
        .expect("server credentials");
    let mut client = client_config_builder()
        .expect("client config builder")
        .with_root_certificates(Arc::clone(roots))
        .with_client_auth_cert(key.cert_chain.clone(), key.key_der.clone_key())
        .expect("client credentials");
    server.alpn_protocols = vec![REPLICA_ALPN.to_vec()];
    client.alpn_protocols.clone_from(&server.alpn_protocols);
    Rc::new(ReplicaTlsCtx {
        server: Arc::new(server),
        client: Arc::new(client),
        peer_names: HashMap::from([(LEARNER, "localhost".try_into().expect("server name"))]),
        voter_certificates: pins,
    })
}

fn set_dns_learner(voter: &Node, learner: &Node, certificate: Option<[u8; 32]>) {
    static DNS: LazyLock<message_bus::resolver::ResolverGuard> =
        LazyLock::new(|| message_bus::resolver::start().unwrap());
    LazyLock::force(&DNS);
    voter.bus.set_directory_peers(vec![DirectoryPeer {
        slot: LEARNER,
        endpoint: ReplicaEndpoint::new("localhost", learner.addr.port()).unwrap(),
        storage_incarnation: StorageIncarnation::from(INCARNATION),
        certificate,
    }]);
}

/// Make `peer`, at its own address, the only directory peer of `node`.
fn set_peer(node: &Node, slot: u8, peer: &Node, incarnation: u128) {
    node.bus.set_directory_peers(vec![DirectoryPeer {
        certificate: None,
        slot,
        endpoint: peer.addr.try_into().unwrap(),
        storage_incarnation: StorageIncarnation::from(incarnation),
    }]);
}

fn linked(node: &Node, peer: u8) -> bool {
    node.bus.owner_table().is_up(peer)
}

async fn send(node: &Node, peer: u8, command: Command) {
    node.bus
        .send_to_replica(
            peer,
            header_only(command, CLUSTER, node.self_id).into_frozen(),
        )
        .await
        .expect("queue the frame");
}

async fn receive(node: &Node) -> (u8, Command) {
    compio::time::timeout(LINK_TIMEOUT, node.frames.recv())
        .await
        .expect("a frame within the timeout")
        .expect("frame channel open")
}

async fn wait_until(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + LINK_TIMEOUT;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "condition not met within {LINK_TIMEOUT:?}"
        );
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn shutdown<const N: usize>(nodes: [Node; N]) {
    for node in nodes {
        node.bus.shutdown(Duration::from_secs(2)).await;
    }
}
