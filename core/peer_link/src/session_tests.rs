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

//! The session of a link whose addresses reach two clusters, against peers
//! that keep the session rules of the server's client table.

use crate::testing::{Answer, FakePeer, Request, TEST_USER, peer_session, roster};
use crate::tests::settings;
use crate::{LinkError, PeerLink};
use bytes::{BufMut, BytesMut};
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, GET_GEO_POSITIONS_CODE, PING_CODE,
};
use iggy_binary_protocol::consensus::Operation;
use iggy_binary_protocol::responses::users::login_register::LoginRegisterResponse;
use iggy_binary_protocol::version::IGGY_PROTOCOL_VERSION;
use iggy_binary_protocol::{WireDecode, WireEncode, WireError, WireName};
use iggy_common::IggyError;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

/// Past the first reconnect backoff of [`settings`].
const RECONNECT_BACKOFF: Duration = Duration::from_millis(350);

/// The sessions of one scripted cluster: each registration commits at the
/// next metadata op, which numbers the session, and a retry of the same
/// registration gets the same session.
#[derive(Default)]
struct ClusterSessions {
    next_op: u64,
    by_identifier: HashMap<u128, u64>,
    by_client: HashMap<u128, u64>,
    registered: Vec<u128>,
    roster: Vec<SocketAddr>,
}

impl ClusterSessions {
    fn answer(&mut self, name: &'static str, request: &Request) -> Option<Answer> {
        let header = request.header;
        if header.operation == Operation::Register {
            let next_op = &mut self.next_op;
            let session = *self
                .by_identifier
                .entry(header.request_checksum)
                .or_insert_with(|| {
                    let op = *next_op;
                    *next_op += 1;
                    op
                });
            let _: Option<u64> = self.by_client.insert(header.client, session);
            self.registered.push(header.client);
            return Some(Answer::Payload(signed_in(session)));
        }
        let known = self.by_client.get(&header.client).copied();
        match (request.code, known) {
            (GET_CLUSTER_METADATA_CODE, _) => Some(Answer::Payload(roster(&self.roster, 0))),
            (_, None) => Some(Answer::Status(IggyError::Unauthenticated)),
            (_, Some(session)) if session != header.session => {
                Some(Answer::Status(IggyError::InvalidSession(header.session)))
            }
            (BIND_SESSION_CODE, Some(session)) => Some(Answer::Payload(signed_in(session))),
            (GET_GEO_POSITIONS_CODE, Some(_)) => Some(Answer::Payload(name.as_bytes().to_vec())),
            _ => None,
        }
    }
}

fn signed_in(session: u64) -> Vec<u8> {
    LoginRegisterResponse {
        user_id: TEST_USER,
        session,
        server_protocol_version: IGGY_PROTOCOL_VERSION,
        server_version: WireName::new("test").unwrap(),
    }
    .to_bytes()
    .to_vec()
}

/// The peer cluster X that the link should reach, and a cluster Y that one
/// of the addresses in X's roster reaches instead, each of one node.
struct TwoClusters {
    x: FakePeer,
    y: FakePeer,
    x_sessions: Rc<RefCell<ClusterSessions>>,
    y_sessions: Rc<RefCell<ClusterSessions>>,
}

impl TwoClusters {
    /// X registers its next session at `x_op`, Y at `y_op`.
    async fn start(x_op: u64, y_op: u64) -> Self {
        let x_sessions = Rc::new(RefCell::new(ClusterSessions {
            next_op: x_op,
            ..ClusterSessions::default()
        }));
        let y_sessions = Rc::new(RefCell::new(ClusterSessions {
            next_op: y_op,
            ..ClusterSessions::default()
        }));
        let x = FakePeer::start({
            let sessions = Rc::clone(&x_sessions);
            move |request| sessions.borrow_mut().answer("x", request)
        })
        .await;
        let y = FakePeer::start({
            let sessions = Rc::clone(&y_sessions);
            move |request| sessions.borrow_mut().answer("y", request)
        })
        .await;
        let both = vec![x.address, y.address];
        x_sessions.borrow_mut().roster.clone_from(&both);
        y_sessions.borrow_mut().roster = both;
        Self {
            x,
            y,
            x_sessions,
            y_sessions,
        }
    }

    fn link(&self) -> PeerLink {
        PeerLink::new(settings(vec![self.x.address])).unwrap()
    }

    /// X ends every session it holds, as at the end of a lease.
    fn x_ends_its_sessions(&self) {
        self.x_sessions.borrow_mut().by_client.clear();
    }

    /// The client ids that registered on both clusters.
    fn registered_on_both(&self) -> Vec<u128> {
        let on_x: HashSet<u128> = self
            .x_sessions
            .borrow()
            .registered
            .iter()
            .copied()
            .collect();
        self.y_sessions
            .borrow()
            .registered
            .iter()
            .copied()
            .filter(|client| on_x.contains(client))
            .collect()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Text(Vec<u8>);

impl WireEncode for Text {
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_slice(&self.0);
    }

    fn encoded_size(&self) -> usize {
        self.0.len()
    }
}

impl WireDecode for Text {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((Self(buf.to_vec()), buf.len()))
    }
}

/// The link of `clusters` after X ended its first session and the link
/// called both nodes at once, with no session bound.
async fn split_registration(clusters: &TwoClusters) -> PeerLink {
    let link = clusters.link();
    link.connect().await.unwrap();
    clusters.x_ends_its_sessions();
    let refused = link
        .call_node::<_, Text>(
            GET_GEO_POSITIONS_CODE,
            clusters.x.address,
            &Text(Vec::new()),
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(LinkError::Permission(IggyError::Unauthenticated))
        ),
        "{refused:?}"
    );
    assert_eq!(link.session(), None, "the link let go of the ended session");
    let _: Vec<(SocketAddr, Result<Text, LinkError>)> = link
        .call_each_node(GET_GEO_POSITIONS_CODE, |_| Text(Vec::new()))
        .await
        .unwrap();
    link
}

#[compio::test]
async fn given_two_clusters_at_the_same_op_when_both_nodes_register_at_once_should_not_bind_one_session_on_both()
 {
    let clusters = TwoClusters::start(100, 101).await;

    let link = split_registration(&clusters).await;

    assert_eq!(
        clusters.registered_on_both(),
        Vec::<u128>::new(),
        "one client registered on both clusters"
    );
    let session = link.session().unwrap();
    let bound = link.bound_to(session);
    let mut answered = Vec::new();
    for address in [clusters.x.address, clusters.y.address] {
        if let Ok(answer) = bound
            .call_node::<_, Text>(GET_GEO_POSITIONS_CODE, address, &Text(Vec::new()))
            .await
        {
            answered.push(answer);
        }
    }
    assert!(
        answered.len() < 2,
        "both clusters answered in one session: {answered:?}"
    );
}

#[compio::test]
async fn given_one_cluster_of_two_nodes_when_both_nodes_register_at_once_should_register_once_and_bind_it_on_both()
 {
    let sessions = Rc::new(RefCell::new(ClusterSessions {
        next_op: 100,
        ..ClusterSessions::default()
    }));
    let node = |name: &'static str| {
        let sessions = Rc::clone(&sessions);
        move |request: &Request| sessions.borrow_mut().answer(name, request)
    };
    let nodes = [
        FakePeer::start(node("a")).await,
        FakePeer::start(node("b")).await,
    ];
    sessions.borrow_mut().roster = vec![nodes[0].address, nodes[1].address];
    let link = PeerLink::new(settings(vec![nodes[0].address])).unwrap();
    link.connect().await.unwrap();
    sessions.borrow_mut().by_client.clear();
    let refused: Result<Text, LinkError> = link
        .call_node(GET_GEO_POSITIONS_CODE, nodes[0].address, &Text(Vec::new()))
        .await;
    assert!(refused.is_err(), "{refused:?}");

    let answers: Vec<Result<Text, LinkError>> = link
        .call_each_node(GET_GEO_POSITIONS_CODE, |_| Text(Vec::new()))
        .await
        .unwrap()
        .into_iter()
        .map(|(_, answer)| answer)
        .collect();

    assert_eq!(
        answers.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
        [Text(b"a".to_vec()), Text(b"b".to_vec())]
    );
    let registered = sessions.borrow().registered.clone();
    assert_eq!(registered.len(), 2, "the first session and the new one");
    assert_eq!(
        nodes[0].with_operation(Operation::Register).len()
            + nodes[1].with_operation(Operation::Register).len(),
        2
    );
}

#[compio::test]
async fn given_a_registration_that_lost_its_connection_when_registering_again_should_register_another_client()
 {
    let closed = Rc::new(RefCell::new(false));
    let first = Rc::clone(&closed);
    let peer = FakePeer::start(move |request| {
        (request.header.operation == Operation::Register && !first.replace(true))
            .then_some(Answer::Close)
    })
    .await;
    let link = PeerLink::new(settings(vec![peer.address])).unwrap();

    let lost = link.connect().await;
    compio::time::sleep(RECONNECT_BACKOFF).await;
    link.connect().await.unwrap();

    assert!(lost.is_err(), "{lost:?}");
    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 2);
    assert_ne!(
        registrations[0].header.client, registrations[1].header.client,
        "a cluster may have committed the lost registration"
    );
}

#[compio::test]
async fn given_two_clusters_at_other_ops_when_both_nodes_register_at_once_should_reach_the_peer_again()
 {
    let clusters = TwoClusters::start(100, 500).await;
    let link = split_registration(&clusters).await;

    let mut answer = None;
    for _ in 0..CALLS_TO_REACH_THE_PEER {
        if let Ok(reached) = link
            .call_node::<_, Text>(
                GET_GEO_POSITIONS_CODE,
                clusters.x.address,
                &Text(Vec::new()),
            )
            .await
        {
            answer = Some(reached);
            break;
        }
        compio::time::sleep(RECONNECT_BACKOFF).await;
    }

    assert_eq!(
        answer,
        Some(Text(b"x".to_vec())),
        "the session is {:?}",
        link.session()
    );
}

/// Calls to the peer after a split registration: each may find the session
/// of the other cluster, and one more starts a session of its own.
const CALLS_TO_REACH_THE_PEER: usize = 4;

/// One cluster of two nodes that share their sessions.
async fn one_cluster_of_two(
    sessions: &Rc<RefCell<ClusterSessions>>,
    second: impl FnMut(&Request) -> Option<Answer> + 'static,
) -> [FakePeer; 2] {
    let first = FakePeer::start({
        let sessions = Rc::clone(sessions);
        move |request| sessions.borrow_mut().answer("a", request)
    })
    .await;
    let second = FakePeer::start({
        let sessions = Rc::clone(sessions);
        let mut second = second;
        move |request| second(request).or_else(|| sessions.borrow_mut().answer("b", request))
    })
    .await;
    sessions.borrow_mut().roster = vec![first.address, second.address];
    [first, second]
}

#[compio::test]
async fn given_a_registration_that_stalls_on_one_node_when_another_node_waits_for_it_should_connect_that_node_in_its_own_time()
 {
    let sessions = Rc::new(RefCell::new(ClusterSessions {
        next_op: 100,
        ..ClusterSessions::default()
    }));
    let stalls = Rc::new(Cell::new(false));
    let uncommitted = Rc::new(Cell::new(0_u32));
    let stalled_node = FakePeer::start({
        let (sessions, stalls) = (Rc::clone(&sessions), Rc::clone(&stalls));
        move |request: &Request| {
            if stalls.get() && request.header.operation == Operation::Register {
                return Some(Answer::Silent);
            }
            sessions.borrow_mut().answer("a", request)
        }
    })
    .await;
    let healthy_node = FakePeer::start({
        let (sessions, uncommitted) = (Rc::clone(&sessions), Rc::clone(&uncommitted));
        move |request: &Request| {
            if request.header.operation == Operation::Register && uncommitted.get() > 0 {
                uncommitted.set(uncommitted.get() - 1);
                return Some(Answer::Status(IggyError::TransientNotCommitted));
            }
            sessions.borrow_mut().answer("b", request)
        }
    })
    .await;
    sessions.borrow_mut().roster = vec![stalled_node.address, healthy_node.address];
    let mut link_settings = settings(vec![healthy_node.address]);
    link_settings.connect_timeout = CONNECT_TIMEOUT;
    link_settings.request_timeout = CONNECT_TIMEOUT * 4;
    let link = PeerLink::new(link_settings).unwrap();
    link.connect().await.unwrap();
    sessions.borrow_mut().by_client.clear();
    let refused = link
        .call_node::<_, Text>(
            GET_GEO_POSITIONS_CODE,
            healthy_node.address,
            &Text(Vec::new()),
        )
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(link.session(), None, "the link let go of the ended session");
    stalls.set(true);
    // The healthy node commits the registration only on the third try, which
    // takes longer than is left of a connect timeout that the wait shared.
    uncommitted.set(2);
    let empty = Text(Vec::new());

    let (stalled, waited) = futures::join!(
        link.call_node::<_, Text>(GET_GEO_POSITIONS_CODE, stalled_node.address, &empty),
        async {
            while stalled_node.with_operation(Operation::Register).is_empty() {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
            link.call_node::<_, Text>(GET_GEO_POSITIONS_CODE, healthy_node.address, &empty)
                .await
        },
    );

    assert!(
        matches!(stalled, Err(LinkError::Unreachable)),
        "{stalled:?}"
    );
    assert_eq!(
        waited.ok(),
        Some(Text(b"b".to_vec())),
        "the healthy node timed out while it waited for the stalled registration"
    );
}

/// The connect timeout of a link whose registration stalls on one node.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(400);

#[compio::test]
async fn given_a_reset_session_when_an_old_connection_pings_should_name_the_session_it_bound() {
    let sessions = Rc::new(RefCell::new(ClusterSessions {
        next_op: 100,
        ..ClusterSessions::default()
    }));
    let nodes = one_cluster_of_two(&sessions, |_| None).await;
    let link = PeerLink::new(settings(vec![nodes[0].address])).unwrap();
    let _: Vec<(SocketAddr, Result<Text, LinkError>)> = link
        .call_each_node(GET_GEO_POSITIONS_CODE, |_| Text(Vec::new()))
        .await
        .unwrap();
    let bound = link.session().unwrap();
    sessions.borrow_mut().by_client.clear();

    let refused = link
        .call_node::<_, Text>(GET_GEO_POSITIONS_CODE, nodes[0].address, &Text(Vec::new()))
        .await;
    let pinged_from = nodes[1].with_code(PING_CODE).len();
    compio::time::sleep(PINGS).await;

    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(link.session(), None, "the link let go of the ended session");
    let pings = nodes[1].with_code(PING_CODE).split_off(pinged_from);
    assert!(!pings.is_empty(), "the old connection kept pinging");
    for ping in pings {
        assert_eq!(
            peer_session(ping.header.client, ping.header.session),
            bound,
            "a ping on the old connection names another session than it bound"
        );
    }
}

#[compio::test]
async fn given_a_reset_session_when_a_call_queued_on_an_old_connection_goes_out_should_name_the_session_it_bound()
 {
    let sessions = Rc::new(RefCell::new(ClusterSessions {
        next_op: 100,
        ..ClusterSessions::default()
    }));
    let nodes = one_cluster_of_two(&sessions, |request| {
        (request.code == GET_GEO_POSITIONS_CODE && request.payload == b"held")
            .then_some(Answer::Silent)
    })
    .await;
    let mut link_settings = settings(vec![nodes[0].address]);
    link_settings.max_in_flight = 1;
    link_settings.request_timeout = HELD;
    let link = PeerLink::new(link_settings).unwrap();
    let _: Vec<(SocketAddr, Result<Text, LinkError>)> = link
        .call_each_node(GET_GEO_POSITIONS_CODE, |_| Text(Vec::new()))
        .await
        .unwrap();
    let bound = link.session().unwrap();

    let (first, second, empty) = (
        Text(b"held".to_vec()),
        Text(b"queued".to_vec()),
        Text(Vec::new()),
    );
    // The queued call takes the old connection while the held one fills
    // its slot, the session resets, and the queued call goes out once the
    // held one timed out.
    let (held, queued, refused) = futures::join!(
        link.call_node::<_, Text>(GET_GEO_POSITIONS_CODE, nodes[1].address, &first),
        async {
            compio::time::sleep(HELD / 3).await;
            link.call_node::<_, Text>(GET_GEO_POSITIONS_CODE, nodes[1].address, &second)
                .await
        },
        async {
            compio::time::sleep(HELD * 2 / 3).await;
            sessions.borrow_mut().by_client.clear();
            link.call_node::<_, Text>(GET_GEO_POSITIONS_CODE, nodes[0].address, &empty)
                .await
        },
    );

    assert!(held.is_err() && refused.is_err(), "{held:?} {refused:?}");
    let sent: Vec<Request> = nodes[1]
        .with_code(GET_GEO_POSITIONS_CODE)
        .into_iter()
        .filter(|request| request.payload == b"queued")
        .collect();
    assert_eq!(sent.len(), 1, "the queued call went out: {queued:?}");
    assert_eq!(
        peer_session(sent[0].header.client, sent[0].header.session),
        bound,
        "the queued call names another session than its connection bound"
    );
}

/// Several keepalive intervals of [`settings`].
const PINGS: Duration = Duration::from_millis(350);
/// How long the peer holds the call that takes the only slot.
const HELD: Duration = Duration::from_millis(300);

#[compio::test]
async fn given_a_node_that_holds_another_session_of_the_client_when_binding_should_sign_in_again() {
    let closed = Cell::new(false);
    let peer = FakePeer::start(move |request| match request.code {
        GET_GEO_POSITIONS_CODE if !closed.replace(true) => Some(Answer::Close),
        // The bind of the next connection, not the one of the sign-in.
        BIND_SESSION_CODE if request.connection == 1 && request.header.session == 100 => {
            Some(Answer::Status(IggyError::InvalidSession(100)))
        }
        GET_GEO_POSITIONS_CODE => Some(Answer::Payload(Vec::new())),
        _ => None,
    })
    .await;
    let link = PeerLink::new(settings(vec![peer.address])).unwrap();

    let sent = link.send(GET_GEO_POSITIONS_CODE, &Text(Vec::new())).await;

    assert!(sent.is_ok(), "{sent:?}");
    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 2);
    assert_ne!(
        registrations[0].header.client,
        registrations[1].header.client
    );
    let calls = peer.with_code(GET_GEO_POSITIONS_CODE);
    assert_eq!(calls.last().unwrap().header.session, 101);
}

#[compio::test]
async fn given_a_bound_connection_when_the_node_answers_that_it_holds_another_session_should_start_a_new_one()
 {
    let refused = Cell::new(false);
    let peer = FakePeer::start(move |request| match request.code {
        GET_GEO_POSITIONS_CODE if !refused.replace(true) => {
            Some(Answer::Status(IggyError::InvalidSession(100)))
        }
        GET_GEO_POSITIONS_CODE => Some(Answer::Payload(Vec::new())),
        _ => None,
    })
    .await;
    let link = PeerLink::new(settings(vec![peer.address])).unwrap();
    link.connect().await.unwrap();
    let first = link.session().unwrap();

    let refusal = link.send(GET_GEO_POSITIONS_CODE, &Text(Vec::new())).await;
    let lost = link.session();
    link.send(GET_GEO_POSITIONS_CODE, &Text(Vec::new()))
        .await
        .unwrap();

    assert!(refusal.is_err(), "{refusal:?}");
    assert_eq!(
        lost, None,
        "the link kept the session that the node refused"
    );
    assert_eq!(peer.with_operation(Operation::Register).len(), 2);
    assert_ne!(link.session(), Some(first));
}
