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

use crate::testing::{Answer, FakePeer, Request, TEST_USER, roster};
use crate::tests::settings;
use crate::{LinkError, PeerLink};
use bytes::{BufMut, BytesMut};
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, GET_GEO_POSITIONS_CODE,
};
use iggy_binary_protocol::consensus::Operation;
use iggy_binary_protocol::responses::users::login_register::LoginRegisterResponse;
use iggy_binary_protocol::version::IGGY_PROTOCOL_VERSION;
use iggy_binary_protocol::{WireDecode, WireEncode, WireError, WireName};
use iggy_common::IggyError;
use std::cell::RefCell;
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
