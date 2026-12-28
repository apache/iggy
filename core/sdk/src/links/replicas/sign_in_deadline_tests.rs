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

//! A sweep whose sign-in ends at one deadline, started when the first endpoint accepts.

use super::*;
use crate::links::fake_cluster::{Answer, FakeCluster, connected, endpoint, links, policy};
use iggy_binary_protocol::codes::LOGIN_REGISTER_CODE;

#[tokio::test(start_paused = true)]
async fn given_a_register_without_a_reply_when_connecting_should_fail_at_the_operation_deadline() {
    let cluster = FakeCluster::new(1);
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
    let links = links(&cluster, &endpoint(0), policy());
    let started = Instant::now();

    assert_eq!(links.connect().await, Err(IggyError::TransientNotAccepted));

    assert_eq!(Instant::now(), started + OPERATION_TIMEOUT);
    assert_eq!(links.state(), ClientState::Disconnected);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    assert!(!links.session().epoch().bound);

    links.connect().await.unwrap();
    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_an_endpoint_that_hangs_up_on_each_register_when_connecting_should_fail_at_the_operation_deadline()
 {
    let cluster = FakeCluster::new(1);
    cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(0));
    let links = links(&cluster, &endpoint(0), policy());
    let started = Instant::now();

    assert_eq!(links.connect().await, Err(IggyError::TransientNotAccepted));

    assert_eq!(Instant::now(), started + OPERATION_TIMEOUT);
    assert!(cluster.count(LOGIN_REGISTER_CODE) > 1);
    assert_eq!(links.state(), ClientState::Disconnected);
}

#[tokio::test(start_paused = true)]
async fn given_a_caller_deadline_when_a_register_gets_no_reply_should_end_the_connect_by_it() {
    let cluster = FakeCluster::new(1);
    cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
    let links = links(&cluster, &endpoint(0), policy());
    let deadline = Instant::now() + Duration::from_secs(1);

    let result = with_binary_deadline(deadline, links.connect()).await;

    assert_eq!(result, Err(IggyError::TransientNotAccepted));
    assert_eq!(Instant::now(), deadline);
}

#[tokio::test(start_paused = true)]
async fn given_a_bound_session_when_its_bind_gets_no_reply_should_fail_at_the_operation_deadline_and_keep_it()
 {
    let cluster = FakeCluster::new(1);
    let links = connected(&cluster, 1).await;
    let fence = links.session().epoch().fence;
    links.disconnect();
    cluster.script(
        &endpoint(0),
        BIND_SESSION_CODE,
        std::iter::repeat_with(|| Answer::Silence).take(8),
    );
    let started = Instant::now();

    assert_eq!(links.connect().await, Err(IggyError::TransientNotAccepted));

    assert_eq!(Instant::now(), started + OPERATION_TIMEOUT);
    assert!(links.session().epoch().bound);
    assert_eq!(links.session().epoch().fence, fence);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_down_endpoint_when_connecting_should_keep_dialing_past_the_operation_deadline() {
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let links = links(&cluster, &endpoint(0), policy());

    let connecting = timeout_at(Instant::now() + OPERATION_TIMEOUT * 2, links.connect()).await;

    assert!(connecting.is_err(), "the sweep still dials");
    assert!(cluster.dials_to(&endpoint(0)).len() > 1);
    cluster.down.lock().unwrap().clear();
    links.connect().await.unwrap();
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_two_known_replicas_when_the_seed_leaves_the_roster_read_unanswered_should_resume_on_the_other()
 {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;
    links.disconnect();
    cluster.script(
        &endpoint(0),
        GET_CLUSTER_METADATA_CODE,
        std::iter::repeat_with(|| Answer::Silence).take(8),
    );
    let started = Instant::now();

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(
        cluster.codes(&endpoint(1)).last(),
        Some(&GET_CLUSTER_METADATA_CODE)
    );
    assert!(
        started.elapsed() < OPERATION_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_started_sign_in_when_the_next_endpoint_never_finishes_its_dial_should_end_the_connect_at_the_deadline()
 {
    let cluster = FakeCluster::new(2);
    cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(0));
    cluster.silent.lock().unwrap().insert(endpoint(1));
    let links = links(
        &cluster,
        &format!("{},{}", endpoint(0), endpoint(1)),
        policy(),
    );
    let deadline = Instant::now() + Duration::from_millis(500);

    let result = with_binary_deadline(deadline, links.connect()).await;

    assert_eq!(result, Err(IggyError::TransientNotAccepted));
    assert_eq!(Instant::now(), deadline);
    assert_eq!(cluster.dials_to(&endpoint(1)).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_seven_seeds_when_six_leave_the_register_unanswered_should_sign_in_on_the_seventh() {
    let cluster = FakeCluster::new(7);
    for id in 0..6 {
        cluster.script(&endpoint(id), LOGIN_REGISTER_CODE, [Answer::Silence]);
    }
    let seeds: Vec<String> = (0..7).map(endpoint).collect();
    let links = links(&cluster, &seeds.join(","), policy());
    let started = Instant::now();

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    for seed in &seeds {
        assert_eq!(cluster.codes(seed)[0], LOGIN_REGISTER_CODE, "{seed}");
    }
    assert!(
        started.elapsed() < OPERATION_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_two_seeds_when_the_first_leaves_the_register_unanswered_should_give_it_the_endpoint_timeout()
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
    assert_eq!(
        cluster.dials_to(&endpoint(1)),
        [started + ENDPOINT_SIGN_IN_TIMEOUT]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_started_sign_in_when_fifteen_dials_stall_should_sign_in_on_the_seventeenth_seed() {
    let cluster = FakeCluster::new(17);
    cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(0));
    cluster.silent.lock().unwrap().extend((1..16).map(endpoint));
    let seeds: Vec<String> = (0..17).map(endpoint).collect();
    let links = links(&cluster, &seeds.join(","), policy());
    let started = Instant::now();

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.codes(&endpoint(16))[0], LOGIN_REGISTER_CODE);
    for seed in &seeds[1..16] {
        assert_eq!(cluster.dials_to(seed).len(), 1, "{seed}");
    }
    assert!(
        started.elapsed() < OPERATION_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
}
