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
use crate::links::fake_cluster::{Answer, FakeCluster, endpoint, links, policy};
use iggy_binary_protocol::codes::LOGIN_REGISTER_CODE;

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
