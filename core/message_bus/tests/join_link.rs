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

//! Join links end to end over loopback TCP. The fake authority binds an
//! operation once: the first valid bind is answered `Pending`, a later one
//! with the same incarnation gets the committed slot.

#![expect(
    clippy::future_not_send,
    reason = "compio runs each test on one thread, and the buses it drives hold `Rc` and `RefCell` state"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]

mod common;

use common::{
    TestRelease, compatible_release, header_only, install_dialed_replicas_locally,
    install_replicas_locally, loopback, release_identity, self_signed_replica_tls_ctx,
    set_replica_ctx, set_replica_ctx_of_release, set_replica_ctx_with_tls,
};
use compio::io::AsyncReadExt;
use compio::net::{TcpListener, TcpStream};
use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
use iggy_common::{IggyError, StorageIncarnation};
use message_bus::connector::start as start_connector;
use message_bus::framing;
use message_bus::replica::auth::{
    self, ChannelBinding, HandshakeStatus, HeartbeatTimings, JoinFrameSender, LinkExtension,
    LinkPlacement, ReplicaAuth, Transcript,
};
use message_bus::replica::handshake::{MAX_COMPATIBLE_RELEASES, ReplicaTlsCtx};
use message_bus::replica::join::{
    DirectoryMember, JOIN_BLOCK_LEN, JOIN_DIALER_ID, JoinAcceptance, JoinAuthority, JoinDecision,
    JoinHello, JoinRefusal, JoinRequest,
};
use message_bus::replica::join_handshake::{JoinRequestError, JoinerCtx, join_seed};
use message_bus::replica::listener::{MessageHandler, bind, run};
use message_bus::replica::preamble::{JOIN_PREAMBLE, read_preamble};
use message_bus::{IggyMessageBus, MAX_INFLIGHT_JOINS, MessageBusConfig};
use server_common::Message;
use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CLUSTER: u128 = 0xCAFE;
const CLUSTER_SECRET: &[u8] = b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const OTHER_CLUSTER_SECRET: &[u8] = b"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";
const OPERATION: u64 = 41;
const SLOT: u8 = 3;
const INCARNATION: u128 = 0x0bad_cafe_0000_0001;
const REPLACEMENT_INCARNATION: u128 = 0x0bad_cafe_0000_0002;
const SEED_ID: u8 = 2;
const ROSTER: u8 = 3;
const JOIN_TIMEOUT: Duration = Duration::from_secs(5);
/// The build identity `set_replica_ctx` gives a test node.
const TEST_IDENTITY: [u8; 32] = [0x5a; 32];
const JOIN_HELLO: JoinHello = JoinHello {
    operation_id: OPERATION,
    storage_incarnation: INCARNATION,
};
/// A join link has no link placement, so both ends bind these zero values.
const JOIN_PLACEMENT: LinkPlacement = LinkPlacement { links: 0, link: 0 };
const OTHER_CLUSTER: u128 = 0xDEAD;
/// Long enough for a refused link to be closed, short enough that waiting it
/// out on an admitted link keeps the test fast.
const CLOSE_WAIT: Duration = Duration::from_millis(500);
const OLDER_RELEASE: &str = "1.0.0";
const NEWER_RELEASE: &str = "1.0.1";

/// The seed, its replica port, its authority and the frames that reached dispatch.
type Seed = (
    Rc<IggyMessageBus>,
    SocketAddr,
    Rc<FakeAuthority>,
    Rc<Cell<usize>>,
);
/// Whether a join error is the expected refusal.
type Refused = fn(&JoinRequestError) -> bool;

#[compio::test]
async fn given_admitted_operation_when_joiner_binds_should_answer_pending_then_the_slot_and_install_nothing()
 {
    let (seed, addr, authority, frames) = spawn_seed(Some(cluster_auth()), None).await;
    let ctx = joiner_ctx(CLUSTER_SECRET);
    let answer = join(addr, &ctx, &request(INCARNATION)).await;
    assert_eq!(answer.expect("answer"), JoinDecision::Pending);
    // The second bind is a retry after a lost answer and gets the same slot.
    for _ in 0..2 {
        let answer = join(addr, &ctx, &request(INCARNATION)).await;
        let JoinDecision::Accepted(acceptance) = answer.expect("answer") else {
            panic!("a committed binding is accepted");
        };
        assert_eq!(acceptance.slot, SLOT);
        assert_eq!(acceptance.members, members());
    }

    wait_until(|| seed.inflight_joins() == 0).await;
    assert_eq!(frames.get(), 0, "no join frame reaches consensus dispatch");
    for node in 0..=u8::MAX {
        assert!(!seed.replicas().contains(node), "node {node} registered");
        assert_eq!(
            seed.owner_table().claim(node, 0),
            None,
            "node {node} claimed"
        );
    }
    assert_eq!(authority.calls.get(), 3);
    seed.shutdown(Duration::from_secs(2)).await;
}

#[compio::test]
async fn given_refused_bind_request_when_binding_should_answer_the_refusal_and_bind_nothing() {
    let (seed, addr, authority, _) = spawn_seed(Some(cluster_auth()), None).await;
    let ctx = joiner_ctx(CLUSTER_SECRET);
    let mut wrong_secret = request(INCARNATION);
    wrong_secret.secret = iggy_common::JoinGrantSecret::from(&[0x77; 32]);
    let mut unknown_operation = request(INCARNATION);
    unknown_operation.operation_id += 1;
    let mut other_slot = request(INCARNATION);
    other_slot.slot += 1;
    for (request, refusal) in [
        (wrong_secret, JoinRefusal::SecretMismatch),
        (unknown_operation, JoinRefusal::UnknownOperation),
        (other_slot, JoinRefusal::SlotMismatch { admitted: SLOT }),
    ] {
        let answer = join(addr, &ctx, &request).await.expect("answer");
        assert_eq!(answer, JoinDecision::Refused(refusal));
    }
    assert_eq!(authority.calls.get(), 3);
    assert_eq!(*authority.bound.borrow(), None);

    *authority.bound.borrow_mut() = Some(REPLACEMENT_INCARNATION);
    let answer = join(addr, &ctx, &request(INCARNATION)).await;
    assert_eq!(
        answer.expect("answer"),
        JoinDecision::Refused(JoinRefusal::Consumed),
        "the operation is bound to another disk"
    );
    assert_eq!(*authority.bound.borrow(), Some(REPLACEMENT_INCARNATION));
    seed.shutdown(Duration::from_secs(2)).await;
}

#[compio::test]
async fn given_joiner_the_seed_cannot_authenticate_when_joining_should_refuse_before_the_authority()
{
    let (open, open_addr, open_authority, _) = spawn_seed(None, None).await;
    let (seed, addr, authority, _) = spawn_seed(Some(cluster_auth()), None).await;
    let other_heartbeats = JoinerCtx {
        heartbeat: HeartbeatTimings {
            grid_ms: 20,
            ..HeartbeatTimings::default()
        },
        ..joiner_ctx(CLUSTER_SECRET)
    };
    let cases: [(_, _, Refused); 3] = [
        (open_addr, joiner_ctx(CLUSTER_SECRET), |error| {
            matches!(
                error,
                JoinRequestError::Rejected(HandshakeStatus::JoinRequiresAuth)
            )
        }),
        (addr, joiner_ctx(OTHER_CLUSTER_SECRET), |error| {
            matches!(error, JoinRequestError::SeedMacMismatch)
        }),
        (addr, other_heartbeats, |error| {
            error.to_string().contains("cluster.commit_heartbeat_grid")
        }),
    ];
    for (addr, ctx, expected) in cases {
        let refused = join(addr, &ctx, &request(INCARNATION)).await;
        let refused = refused.expect_err("the seed refuses before the bind request");
        assert!(expected(&refused), "{refused}");
    }
    wait_until(|| open.inflight_joins() + seed.inflight_joins() == 0).await;
    assert_eq!(open_authority.calls.get() + authority.calls.get(), 0);
    open.shutdown(Duration::from_secs(2)).await;
    seed.shutdown(Duration::from_secs(2)).await;
}

#[compio::test]
async fn given_join_hello_without_a_nonce_when_the_seed_runs_auth_should_close_without_a_frame() {
    let (seed, addr, authority, _) = spawn_seed(Some(cluster_auth()), None).await;

    let mut stream = open_join_link(addr).await;
    framing::write_message(&mut stream, join_hello(None, 0))
        .await
        .expect("hello");
    let compio::BufResult(read, answer) = stream.read_to_end(Vec::new()).await;
    read.expect("the seed closes the link");
    assert!(
        answer.is_empty(),
        "the seed answered a hello without a nonce with {} bytes",
        answer.len()
    );
    wait_until(|| seed.inflight_joins() == 0).await;
    assert_eq!(authority.calls.get(), 0);
    seed.shutdown(Duration::from_secs(2)).await;
}

#[compio::test]
async fn given_seed_without_an_authority_when_joining_should_refuse_unavailable() {
    let seed = Rc::new(IggyMessageBus::new(0));
    set_replica_ctx(&seed, CLUSTER, SEED_ID, ROSTER, Some(cluster_auth()));
    let addr = spawn_listener(&seed, Rc::new(|_, _| {})).await;

    let answer = join(addr, &joiner_ctx(CLUSTER_SECRET), &request(INCARNATION)).await;
    assert_eq!(
        answer.expect("answer"),
        JoinDecision::Refused(JoinRefusal::Unavailable)
    );
    seed.shutdown(Duration::from_secs(2)).await;
}

#[compio::test]
async fn given_listener_without_the_cluster_secret_when_joiner_dials_should_receive_no_secret() {
    let listener = TcpListener::bind(loopback()).await.expect("bind");
    let addr = listener.local_addr().expect("address");
    let impostor = compio::runtime::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        read_preamble(&mut stream, JOIN_TIMEOUT)
            .await
            .expect("preamble");
        let hello = framing::read_message(&mut stream, 64 * 1024)
            .await
            .expect("hello");
        let challenge = seed_challenge(CLUSTER, &[0x33; auth::NONCE_LEN], &[0x44; auth::MAC_LEN]);
        framing::write_message(&mut stream, challenge)
            .await
            .expect("challenge");
        let compio::BufResult(_, rest) = stream.read_to_end(Vec::new()).await;
        (hello.as_slice().to_vec(), rest)
    });

    let refused = join(addr, &joiner_ctx(CLUSTER_SECRET), &request(INCARNATION))
        .await
        .expect_err("an impostor seed fails the MAC");
    assert!(
        matches!(refused, JoinRequestError::SeedMacMismatch),
        "{refused}"
    );
    let (hello, after_challenge) = impostor.await.expect("impostor task");
    let secret = request(INCARNATION).secret.expose_bytes().to_vec();
    assert!(
        after_challenge.is_empty(),
        "the joiner sent {} bytes after a challenge it could not verify",
        after_challenge.len()
    );
    assert!(!hello.windows(secret.len()).any(|window| window == secret));
}

#[compio::test]
async fn given_full_join_cap_when_one_more_joiner_dials_should_close_it_and_still_admit_static_links()
 {
    let config = MessageBusConfig {
        handshake_grace: Duration::from_secs(30),
        ..MessageBusConfig::default()
    };
    let seed = Rc::new(IggyMessageBus::with_tunables(0, config));
    set_replica_ctx(&seed, CLUSTER, SEED_ID, ROSTER, Some(cluster_auth()));
    seed.set_join_authority(Rc::new(FakeAuthority::default()));
    let addr = spawn_listener(&seed, Rc::new(|_, _| {})).await;

    let mut stalled = Vec::new();
    for _ in 0..MAX_INFLIGHT_JOINS {
        stalled.push(open_join_link(addr).await);
    }
    wait_until(|| seed.inflight_joins() == MAX_INFLIGHT_JOINS).await;

    let started = Instant::now();
    let refused = join(addr, &joiner_ctx(CLUSTER_SECRET), &request(INCARNATION))
        .await
        .expect_err("a join over the cap is dropped");
    assert!(
        matches!(refused, JoinRequestError::Transport(_)),
        "{refused}"
    );
    assert!(
        started.elapsed() < JOIN_TIMEOUT,
        "closed at once, not timed out"
    );

    let dialer = Rc::new(IggyMessageBus::new(0));
    set_replica_ctx(&dialer, CLUSTER, 0, ROSTER, Some(cluster_auth()));
    start_connector(
        &dialer,
        0,
        vec![(SEED_ID, addr.try_into().unwrap())],
        install_dialed_replicas_locally(dialer.clone(), Rc::new(|_, _| {})),
        Duration::from_secs(30),
    )
    .await;
    wait_until(|| seed.replicas().contains(0)).await;
    assert_eq!(seed.inflight_joins(), MAX_INFLIGHT_JOINS);

    drop(stalled);
    dialer.shutdown(Duration::from_secs(2)).await;
    seed.shutdown(Duration::from_secs(2)).await;
}

#[compio::test]
async fn given_tls_seed_when_joining_should_bind_over_the_same_session() {
    let tls = self_signed_replica_tls_ctx(ROSTER);
    let (seed, addr, authority, frames) =
        spawn_seed(Some(cluster_auth()), Some(Rc::clone(&tls))).await;
    *authority.bound.borrow_mut() = Some(INCARNATION);

    let ctx = JoinerCtx {
        tls: Some(Arc::clone(&tls.client)),
        ..joiner_ctx(CLUSTER_SECRET)
    };
    let decision = join(addr, &ctx, &request(INCARNATION)).await;
    assert!(
        matches!(decision, Ok(JoinDecision::Accepted(_))),
        "{decision:?}"
    );

    let plaintext = join(addr, &joiner_ctx(CLUSTER_SECRET), &request(INCARNATION))
        .await
        .expect_err("a plaintext joiner cannot talk to a TLS seed");
    assert!(
        !matches!(plaintext, JoinRequestError::Rejected(_)),
        "{plaintext}"
    );
    assert_eq!(frames.get(), 0);
    seed.shutdown(Duration::from_secs(2)).await;
}

/// A seed reads a join hello before it authenticates the joiner, so it reads
/// at most `MAX_COMPATIBLE_RELEASES` listed identities and closes a longer
/// hello without a frame.
#[compio::test]
async fn given_join_hello_at_or_past_the_identity_limit_when_read_should_answer_only_the_one_at_the_limit()
 {
    let (seed, addr, authority, _) = spawn_seed(Some(cluster_auth()), None).await;
    for (listed, answered) in [
        (MAX_COMPATIBLE_RELEASES, true),
        (MAX_COMPATIBLE_RELEASES + 1, false),
    ] {
        let mut stream = open_join_link(addr).await;
        let nonce = auth::random_nonce().expect("nonce");
        framing::write_message(&mut stream, join_hello(Some(&nonce), listed))
            .await
            .expect("hello");
        let response =
            compio::time::timeout(CLOSE_WAIT, framing::read_message(&mut stream, HEADER_SIZE))
                .await
                .expect("the seed answers or closes at once");
        if answered {
            let challenge = response.expect("challenge");
            let header = challenge.header();
            assert_eq!(header.command, Command::ReplicaChallenge);
            assert_eq!(
                auth::read_status(&header.reserved_command),
                HandshakeStatus::Ok
            );
        } else {
            // The seed closes with the rest of the hello unread, so the
            // joiner sees the end of the stream or a reset, never a frame.
            let closed = response.err();
            assert!(
                matches!(
                    closed,
                    Some(IggyError::ConnectionClosed | IggyError::TcpError)
                ),
                "{closed:?}"
            );
        }
    }
    assert_eq!(authority.calls.get(), 0);
    seed.shutdown(Duration::from_secs(2)).await;
}

/// The MAC does not cover the header of the finish, so the seed checks that
/// header itself. Each refused finish carries a valid MAC and differs from the
/// admitted one in one field. Only after a finish it admits does the seed read
/// the bind request and ask the authority.
#[compio::test]
async fn given_join_finish_that_differs_in_one_field_when_read_should_close_the_link() {
    const OTHER_IDENTITY: [u8; auth::IDENTITY_LEN] = [0xa5; auth::IDENTITY_LEN];
    for (case, command, cluster, replica, identity, admitted) in [
        (
            "valid",
            Command::ReplicaFinish,
            CLUSTER,
            JOIN_DIALER_ID,
            TEST_IDENTITY,
            true,
        ),
        (
            "command",
            Command::Prepare,
            CLUSTER,
            JOIN_DIALER_ID,
            TEST_IDENTITY,
            false,
        ),
        (
            "cluster",
            Command::ReplicaFinish,
            OTHER_CLUSTER,
            JOIN_DIALER_ID,
            TEST_IDENTITY,
            false,
        ),
        (
            "replica",
            Command::ReplicaFinish,
            CLUSTER,
            SLOT,
            TEST_IDENTITY,
            false,
        ),
        (
            "identity",
            Command::ReplicaFinish,
            CLUSTER,
            JOIN_DIALER_ID,
            OTHER_IDENTITY,
            false,
        ),
    ] {
        // A seed per row keeps the rows under the join rate limit.
        let (seed, addr, authority, _) = spawn_seed(Some(cluster_auth()), None).await;
        let mut stream = open_join_link(addr).await;
        let nonce = auth::random_nonce().expect("nonce");
        let hello = join_hello(Some(&nonce), 0);
        let mut transcript = join_transcript(&hello, [0; auth::NONCE_LEN]);
        framing::write_message(&mut stream, hello)
            .await
            .expect("hello");
        let challenge = framing::read_message(&mut stream, HEADER_SIZE)
            .await
            .expect("challenge");
        transcript.nonce_a = auth::read_nonce(&challenge.header().reserved_command);
        let mac = cluster_auth().dialer_mac(&transcript);
        let finish = with_mac(header_only(command, cluster, replica), &identity, &mac);
        framing::write_message(&mut stream, finish)
            .await
            .expect("finish");
        if admitted {
            compio::io::AsyncWriteExt::write_all(&mut stream, bind_request_frame(&transcript))
                .await
                .0
                .expect("bind request");
            wait_until(|| authority.calls.get() == 1).await;
        } else {
            let closed = compio::time::timeout(CLOSE_WAIT, stream.read_to_end(Vec::new()))
                .await
                .is_ok();
            assert!(closed, "{case}");
            assert_eq!(authority.calls.get(), 0, "{case}");
        }
        drop(stream);
        seed.shutdown(Duration::from_secs(2)).await;
    }
}

/// A joiner links only with a seed of its own cluster. The refused seed signs
/// the challenge with the cluster secret as the admitted one does.
#[compio::test]
async fn given_seed_that_answers_from_another_cluster_when_joining_should_refuse_it() {
    for (case, cluster, finished) in [
        ("own cluster", CLUSTER, true),
        ("other cluster", OTHER_CLUSTER, false),
    ] {
        let listener = TcpListener::bind(loopback()).await.expect("bind");
        let addr = listener.local_addr().expect("address");
        let seed = compio::runtime::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            read_preamble(&mut stream, JOIN_TIMEOUT)
                .await
                .expect("preamble");
            let hello = framing::read_message(&mut stream, 64 * 1024)
                .await
                .expect("hello");
            let nonce_a = [0x33; auth::NONCE_LEN];
            let mac_a = cluster_auth().acceptor_mac(&join_transcript(&hello, nonce_a));
            framing::write_message(&mut stream, seed_challenge(cluster, &nonce_a, &mac_a))
                .await
                .expect("challenge");
            framing::read_message(&mut stream, HEADER_SIZE)
                .await
                .is_ok_and(|finish| finish.header().command == Command::ReplicaFinish)
        });
        let refused = join(addr, &joiner_ctx(CLUSTER_SECRET), &request(INCARNATION))
            .await
            .expect_err("the seed never answers the bind request");
        assert_eq!(seed.await.expect("seed task"), finished, "{case}");
        assert_eq!(
            matches!(refused, JoinRequestError::IncompatibleSeed),
            !finished,
            "{case}: {refused}"
        );
    }
}

/// A joiner of a newer release lists the release of the seed in its hello, so
/// a seed that does not know the newer release still answers it.
#[compio::test]
async fn given_joiner_of_a_newer_release_when_it_lists_the_release_of_the_seed_should_be_answered()
{
    let seed = Rc::new(IggyMessageBus::new(0));
    set_replica_ctx_of_release(
        &seed,
        CLUSTER,
        SEED_ID,
        ROSTER,
        Some(cluster_auth()),
        None,
        TestRelease {
            release: OLDER_RELEASE,
            compatible_with: &[],
        },
    );
    seed.set_join_authority(Rc::new(FakeAuthority::default()));
    let addr = spawn_listener(&seed, Rc::new(|_, _| {})).await;
    for (listed, refusal) in [
        (&[OLDER_RELEASE][..], None),
        (&[][..], Some(HandshakeStatus::IncompatibleBuild)),
    ] {
        let ctx = JoinerCtx {
            binary_identity: release_identity(NEWER_RELEASE),
            compatible_releases: listed.iter().copied().map(compatible_release).collect(),
            ..joiner_ctx(CLUSTER_SECRET)
        };
        let answer = join(addr, &ctx, &request(INCARNATION)).await;
        match refusal {
            None => assert_eq!(answer.expect("answer"), JoinDecision::Pending),
            Some(status) => assert!(
                matches!(answer, Err(JoinRequestError::Rejected(refused)) if refused == status),
                "{listed:?}: {answer:?}"
            ),
        }
    }
    seed.shutdown(Duration::from_secs(2)).await;
}

/// One admission of [`OPERATION`] for [`SLOT`], bound to the first incarnation presenting it.
#[derive(Default)]
struct FakeAuthority {
    bound: RefCell<Option<u128>>,
    calls: Cell<usize>,
}

impl JoinAuthority for FakeAuthority {
    fn decide(&self, request: &JoinRequest, _certificate: Option<[u8; 32]>) -> JoinDecision {
        self.calls.set(self.calls.get() + 1);
        let verifier = secret().verifier(CLUSTER);
        if request.operation_id != OPERATION {
            return JoinDecision::Refused(JoinRefusal::UnknownOperation);
        }
        if request.secret.verifier(CLUSTER) != verifier {
            return JoinDecision::Refused(JoinRefusal::SecretMismatch);
        }
        if request.slot != SLOT {
            return JoinDecision::Refused(JoinRefusal::SlotMismatch { admitted: SLOT });
        }
        let presented = u128::from(request.storage_incarnation);
        let bound = *self.bound.borrow();
        match bound {
            None => {
                *self.bound.borrow_mut() = Some(presented);
                JoinDecision::Pending
            }
            Some(incarnation) if incarnation == presented => {
                JoinDecision::Accepted(JoinAcceptance {
                    configuration: None,
                    slot: SLOT,
                    endpoint: request.endpoint.clone(),
                    directory_revision: 9,
                    members: members(),
                })
            }
            Some(_) => JoinDecision::Refused(JoinRefusal::Consumed),
        }
    }
}

fn secret() -> iggy_common::JoinGrantSecret {
    iggy_common::JoinGrantSecret::from(&[0x42; 32])
}

fn request(storage_incarnation: u128) -> JoinRequest {
    JoinRequest {
        operation_id: OPERATION,
        slot: SLOT,
        secret: secret(),
        storage_incarnation: StorageIncarnation::from(storage_incarnation),
        endpoint: "127.0.0.1:18073".parse().expect("endpoint"),
    }
}

fn members() -> Vec<DirectoryMember> {
    (0..ROSTER)
        .map(|slot| DirectoryMember {
            slot,
            storage_incarnation: StorageIncarnation::UNBOUND,
            endpoint: SocketAddr::from(([127, 0, 0, 1], 18070 + u16::from(slot)))
                .try_into()
                .unwrap(),
        })
        .collect()
}

fn cluster_auth() -> ReplicaAuth {
    ReplicaAuth::new(CLUSTER_SECRET)
}

fn joiner_ctx(cluster_secret: &[u8]) -> JoinerCtx {
    JoinerCtx {
        cluster_id: CLUSTER,
        binary_identity: TEST_IDENTITY,
        compatible_releases: Rc::default(),
        heartbeat: HeartbeatTimings::default(),
        auth: Rc::new(ReplicaAuth::new(cluster_secret)),
        tls: None,
    }
}

async fn join(
    addr: SocketAddr,
    ctx: &JoinerCtx,
    request: &JoinRequest,
) -> Result<JoinDecision, JoinRequestError> {
    join_seed(&addr.try_into().unwrap(), ctx, request, JOIN_TIMEOUT).await
}

async fn spawn_seed(auth: Option<ReplicaAuth>, tls: Option<Rc<ReplicaTlsCtx>>) -> Seed {
    let seed = Rc::new(IggyMessageBus::new(0));
    match tls {
        Some(tls) => set_replica_ctx_with_tls(&seed, CLUSTER, SEED_ID, ROSTER, auth, tls),
        None => set_replica_ctx(&seed, CLUSTER, SEED_ID, ROSTER, auth),
    }
    let authority = Rc::new(FakeAuthority::default());
    seed.set_join_authority(authority.clone());
    let frames = Rc::new(Cell::new(0));
    let counter = Rc::clone(&frames);
    let addr = spawn_listener(&seed, Rc::new(move |_, _| counter.set(counter.get() + 1))).await;
    (seed, addr, authority, frames)
}

async fn spawn_listener(bus: &Rc<IggyMessageBus>, on_message: MessageHandler) -> SocketAddr {
    let (listener, addr) = bind(loopback()).await.expect("bind seed");
    let token = bus.token();
    let delegate = install_replicas_locally(bus.clone(), on_message);
    let handle = compio::runtime::spawn(async move {
        run(listener, token, delegate).await;
    });
    bus.track_background(handle);
    addr
}

/// The challenge of the seed of `cluster`, under the test identity.
fn seed_challenge(
    cluster: u128,
    nonce_a: &[u8; auth::NONCE_LEN],
    mac_a: &[u8; auth::MAC_LEN],
) -> Message<GenericHeader> {
    let challenge = header_only(Command::ReplicaChallenge, cluster, SEED_ID);
    with_mac(challenge, &TEST_IDENTITY, mac_a).transmute_header(
        |old, header: &mut GenericHeader| {
            *header = old;
            header.reserved_command[..auth::NONCE_LEN].copy_from_slice(nonce_a);
        },
    )
}

/// `frame` with `mac` and `identity` where a challenge and a finish carry them.
fn with_mac(
    frame: Message<GenericHeader>,
    identity: &[u8; auth::IDENTITY_LEN],
    mac: &[u8; auth::MAC_LEN],
) -> Message<GenericHeader> {
    frame.transmute_header(|old, header: &mut GenericHeader| {
        *header = old;
        header.reserved_command[auth::NONCE_LEN..auth::NONCE_LEN + auth::MAC_LEN]
            .copy_from_slice(mac);
        header.reserved_command[auth::IDENTITY_OFFSET..auth::IDENTITY_OFFSET + auth::IDENTITY_LEN]
            .copy_from_slice(identity);
    })
}

/// The transcript of a join link between a joiner and the seed, both ends
/// on the test identity.
fn join_transcript(hello: &Message<GenericHeader>, nonce_a: [u8; auth::NONCE_LEN]) -> Transcript {
    Transcript {
        hello_hash: blake3::hash(hello.as_slice()),
        binary_identity: TEST_IDENTITY,
        placement: JOIN_PLACEMENT,
        cluster_id: CLUSTER,
        dialer_id: JOIN_DIALER_ID,
        acceptor_id: SEED_ID,
        nonce_d: auth::read_nonce(&hello.header().reserved_command),
        nonce_a,
        binding: ChannelBinding::Plaintext,
        extension: Some(LinkExtension::Join(JOIN_HELLO)),
    }
}

/// The bind request of [`request`] as a joiner frames it after its finish:
/// the length, the body and the MAC of the joiner over the body.
fn bind_request_frame(transcript: &Transcript) -> Vec<u8> {
    let request = request(INCARNATION);
    let mut body = request.secret.expose_bytes().to_vec();
    body.push(request.slot);
    server_common::replica_endpoint::encode_endpoint(&mut body, &request.endpoint);
    let mac = cluster_auth().join_frame_mac(transcript, JoinFrameSender::Joiner, &body);
    let mut frame = u32::try_from(body.len())
        .expect("body length")
        .to_le_bytes()
        .to_vec();
    frame.extend_from_slice(&body);
    frame.extend_from_slice(&mac);
    frame
}

/// Connect to the replica port at `addr` and open a join link on it.
async fn open_join_link(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    compio::io::AsyncWriteExt::write_all(&mut stream, JOIN_PREAMBLE.to_vec())
        .await
        .0
        .expect("preamble");
    stream
}

/// A join hello as a joiner sends it, with `nonce` when it opens the MAC
/// exchange and `listed` identities of other releases after the join block.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a hello lists at most `MAX_COMPATIBLE_RELEASES` + 1 identities, 4,416 bytes"
)]
fn join_hello(nonce: Option<&[u8; auth::NONCE_LEN]>, listed: usize) -> Message<GenericHeader> {
    let size = HEADER_SIZE + JOIN_BLOCK_LEN + listed * auth::IDENTITY_LEN;
    let mut hello =
        Message::<GenericHeader>::new(size).transmute_header(|_, header: &mut GenericHeader| {
            header.command = Command::ReplicaHello;
            header.cluster = CLUSTER;
            header.replica = JOIN_DIALER_ID;
            header.size = size as u32;
            header.reserved_command
                [auth::IDENTITY_OFFSET..auth::IDENTITY_OFFSET + auth::IDENTITY_LEN]
                .copy_from_slice(&TEST_IDENTITY);
            if let Some(nonce) = nonce {
                header.reserved_command[..auth::NONCE_LEN].copy_from_slice(nonce);
            }
        });
    hello.as_mut_slice()[HEADER_SIZE..HEADER_SIZE + JOIN_BLOCK_LEN]
        .copy_from_slice(&JOIN_HELLO.encode());
    hello
}

async fn wait_until(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "condition not met within 5s");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}
