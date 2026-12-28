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

//! A sweep that signs in on the next endpoint when one leaves the sign-in unanswered.

use super::*;
use crate::links::fake_cluster::{Answer, FakeCluster, endpoint, eventually, links, policy};
use iggy_binary_protocol::codes::LOGIN_REGISTER_CODE;
use iggy_common::without_transient_retries;

/// More refusals than a sign-in retries before its deadline.
const REFUSALS: usize = 200;

#[tokio::test(start_paused = true)]
async fn given_seed_endpoints_when_the_first_leaves_the_sign_in_unanswered_should_sign_in_on_the_next()
 {
    let cluster = FakeCluster::new(2);
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
    let links = links(
        &cluster,
        &format!("{},{}", endpoint(0), endpoint(1)),
        policy(),
    );
    let started = Instant::now();

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.codes(&endpoint(1))[0], LOGIN_REGISTER_CODE);
    assert!(
        started.elapsed() < OPERATION_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_seed_endpoints_when_the_first_refuses_the_sign_in_should_sign_in_on_the_next() {
    let cluster = FakeCluster::new(2);
    let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, refusals.take(REFUSALS));
    let links = links(
        &cluster,
        &format!("{}, {}", endpoint(0), endpoint(1)),
        policy(),
    );

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.codes(&endpoint(1))[0], LOGIN_REGISTER_CODE);
}

#[tokio::test(start_paused = true)]
async fn given_a_known_roster_when_the_configured_endpoint_leaves_the_sign_in_unanswered_should_sign_in_on_a_roster_node()
 {
    let cluster = FakeCluster::new(2);
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
    let links = links(&cluster, &endpoint(0), policy());
    links.shared.table().roster = vec![endpoint(0), endpoint(1)];

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.codes(&endpoint(1))[0], LOGIN_REGISTER_CODE);
}

#[tokio::test(start_paused = true)]
async fn given_one_endpoint_when_it_refuses_the_sign_in_until_its_deadline_should_end_the_sweep_with_the_refusal()
 {
    let cluster = FakeCluster::new(1);
    let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, refusals.take(REFUSALS));
    let links = links(&cluster, &endpoint(0), policy());
    let started = Instant::now();

    let connected = links.connect().await;

    assert_eq!(connected.unwrap_err(), IggyError::TransientNotAccepted);
    assert_eq!(links.state(), ClientState::Connected);
    assert!(started.elapsed() >= OPERATION_TIMEOUT.saturating_sub(Duration::from_secs(1)));
}

#[tokio::test(start_paused = true)]
async fn given_one_endpoint_refusing_first_connect_when_connecting_again_should_sign_in() {
    let cluster = FakeCluster::new(1);
    let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, refusals.take(REFUSALS));
    let links = links(&cluster, &endpoint(0), policy());

    assert_eq!(links.connect().await, Err(IggyError::TransientNotAccepted));
    assert!(!links.shared.session.epoch().bound);
    let registers_before = cluster.count(LOGIN_REGISTER_CODE);

    cluster.unscript(&endpoint(0), LOGIN_REGISTER_CODE);
    links.connect().await.unwrap();

    assert!(cluster.count(LOGIN_REGISTER_CODE) > registers_before);
    assert!(links.shared.session.epoch().bound);
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_retries_turned_off_when_the_endpoint_refuses_the_sign_in_should_send_it_once() {
    let cluster = FakeCluster::new(1);
    cluster.script(
        &endpoint(0),
        LOGIN_REGISTER_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    let links = links(&cluster, &endpoint(0), policy());

    let connected = without_transient_retries(links.connect()).await;

    assert_eq!(connected.unwrap_err(), IggyError::TransientNotAccepted);
    assert_eq!(cluster.codes(&endpoint(0)), [LOGIN_REGISTER_CODE]);
}

#[tokio::test(start_paused = true)]
async fn given_seed_endpoints_when_only_the_second_reaches_a_single_node_should_redial_the_second()
{
    // A port map in front of the node, which advertises an address that the
    // client cannot reach, behind a first seed that is down.
    const DOWN: &str = "127.0.0.1:18089";
    const MAPPED: &str = "127.0.0.1:18090";
    let cluster = FakeCluster::new(1);
    cluster
        .down
        .lock()
        .unwrap()
        .extend([endpoint(0), DOWN.to_owned()]);
    let links = links(&cluster, &format!("{DOWN},{MAPPED}"), policy());
    links.connect().await.unwrap();

    cluster.drop_connections(MAPPED);
    eventually("the slot redials the second seed", || {
        cluster.dials_to(MAPPED).len() == 2 && links.ready_replicas() == [0]
    })
    .await;
    let link = links.link(Target::Replica(0)).unwrap();
    links.refresh_roster(&link).await.unwrap();

    assert_eq!(cluster.dials_to(DOWN).len(), 1);
    assert_eq!(cluster.dials_to(&endpoint(0)), Vec::<Instant>::new());
    let slots: Vec<(u8, String)> = links
        .shared
        .table()
        .slots
        .iter()
        .map(|(id, slot)| (*id, slot.endpoint.clone()))
        .collect();
    assert_eq!(slots, [(0, MAPPED.to_owned())]);
    assert_eq!(links.connection_address(), MAPPED);
}
