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

use super::*;
use crate::links::dial::DIAL_TIMEOUT;
use crate::links::fake_cluster::{
    Answer, FakeCluster, INTERVAL, PORT, REESTABLISH_AFTER, TEST_BUDGET, UNANSWERED_CODE,
    connected, endpoint, eventually, ip, links, node, policy,
};
use bytes::Bytes;
use iggy_binary_protocol::codes::LOGIN_REGISTER_CODE;
use iggy_binary_protocol::version::IGGY_PROTOCOL_VERSION_MIN;
use std::fmt::Debug;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// A load balancer in front of the cluster, outside its roster.
pub(super) const BALANCER: &str = "10.0.9.9:8090";
/// A name with an address for each replica.
const CLUSTER_NAME: &str = "cluster.invalid:8090";

fn slot_endpoints(links: &ReplicaLinks) -> Vec<(u8, String)> {
    links
        .shared
        .table()
        .slots
        .iter()
        .map(|(id, slot)| (*id, slot.endpoint.clone()))
        .collect()
}

pub(super) fn slot_task_runs(links: &ReplicaLinks, id: u8) -> bool {
    links.shared.table().slots[&id].task.is_some()
}

#[tokio::test(start_paused = true)]
async fn given_cluster_metadata_when_building_slots_should_key_by_replica_id_and_skip_port_zero() {
    let cluster = FakeCluster::new(0);
    *cluster.nodes.lock().unwrap() = vec![
        node(2, &ip(2), PORT, false),
        node(0, &ip(0), PORT, true),
        node(1, &ip(1), 0, false),
    ];
    let links = links(&cluster, &endpoint(0), policy());

    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 2]).await;

    assert_eq!(slot_endpoints(&links), [(0, endpoint(0)), (2, endpoint(2))]);
    assert_eq!(
        cluster.dials_to(&format!("{}:0", ip(1))),
        Vec::<Instant>::new()
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_duplicate_replica_id_when_building_slots_should_keep_the_previous_table() {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;
    cluster
        .nodes
        .lock()
        .unwrap()
        .push(node(1, "10.0.0.9", PORT, false));
    let link = links.link(Target::MetadataPrimary).unwrap();

    let refreshed = links.refresh_roster(&link).await;

    assert_eq!(refreshed.unwrap_err(), IggyError::InvalidFormat);
    assert_eq!(slot_endpoints(&links), [(0, endpoint(0)), (1, endpoint(1))]);
    assert_eq!(links.ready_replicas(), [0, 1]);
}

#[tokio::test(start_paused = true)]
async fn given_a_refused_initial_roster_when_connecting_should_install_managed_slots() {
    let cluster = FakeCluster::new(1);
    cluster.script(
        &endpoint(0),
        GET_CLUSTER_METADATA_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    let links = links(&cluster, &endpoint(0), policy());

    links.connect().await.unwrap();

    assert_eq!(links.ready_replicas(), [0]);
    assert!(slot_task_runs(&links, 0));
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_stale_client_reply_to_the_initial_roster_when_connecting_should_sign_in_again() {
    let cluster = FakeCluster::new(1);
    cluster.script(
        &endpoint(0),
        GET_CLUSTER_METADATA_CODE,
        [Answer::Refuse(IggyError::StaleClient)],
    );
    let links = links(&cluster, &endpoint(0), policy());

    links.connect().await.unwrap();

    assert_eq!(links.ready_replicas(), [0]);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_single_node_roster_when_its_address_differs_should_adopt_the_bootstrap_link() {
    let cluster = FakeCluster::new(0);
    *cluster.nodes.lock().unwrap() = vec![node(0, "0.0.0.0", PORT, true)];
    let links = links(&cluster, "127.0.0.1:8090", policy());

    links.connect().await.unwrap();
    sleep(RECONNECT_BACKOFF_MAX).await;

    assert_eq!(links.ready_replicas(), [0]);
    assert!(links.shared.table().bootstrap.is_none());
    assert_eq!(cluster.dials.lock().unwrap().len(), 1, "no dial to 0.0.0.0");
}

#[tokio::test(start_paused = true)]
async fn given_a_single_node_roster_when_its_link_drops_should_redial_the_configured_endpoint() {
    // A port map in front of the node, which advertises an address that
    // the client cannot reach.
    const MAPPED: &str = "127.0.0.1:18090";
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let links = links(&cluster, MAPPED, policy());
    links.connect().await.unwrap();

    cluster.drop_connections(MAPPED);
    eventually("the slot redials the configured endpoint", || {
        cluster.dials_to(MAPPED).len() == 2 && links.ready_replicas() == [0]
    })
    .await;
    let link = links.link(Target::Replica(0)).unwrap();
    links.refresh_roster(&link).await.unwrap();

    assert_eq!(cluster.dials_to(&endpoint(0)), Vec::<Instant>::new());
    assert_eq!(slot_endpoints(&links), [(0, MAPPED.to_owned())]);
    assert!(Arc::ptr_eq(&links.link(Target::Replica(0)).unwrap(), &link));
    assert_eq!(links.connection_address(), MAPPED);
}

#[tokio::test(start_paused = true)]
async fn given_a_bootstrap_endpoint_outside_the_roster_when_the_primary_slot_is_ready_should_close_the_bootstrap_link()
 {
    let cluster = FakeCluster::new(2);
    let links = links(&cluster, BALANCER, policy());

    links.connect().await.unwrap();
    eventually("the primary slot is ready", || {
        links.ready_replicas().contains(&0)
    })
    .await;

    assert!(links.shared.table().bootstrap.is_none());
    eventually("the balancer connection closes", || {
        cluster.open_connections(BALANCER) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_name_of_every_replica_when_it_reaches_a_follower_should_adopt_the_link_for_that_follower()
 {
    let cluster = FakeCluster::new(3);
    cluster
        .aliases
        .lock()
        .unwrap()
        .insert(CLUSTER_NAME.to_owned(), endpoint(1));
    let links = links(&cluster, CLUSTER_NAME, policy());

    links.connect().await.unwrap();
    eventually("every slot is ready", || {
        links.ready_replicas() == [0, 1, 2]
    })
    .await;

    assert!(cluster.dials_to(&endpoint(1)).is_empty(), "slot 1 adopted");
    assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
    assert_eq!(cluster.codes(&endpoint(0)), [BIND_SESSION_CODE]);
    let primary = links.link(Target::MetadataPrimary).unwrap();
    assert_eq!(primary.peer().to_string(), endpoint(0));
}

#[tokio::test(start_paused = true)]
async fn given_two_replicas_that_advertise_one_address_when_both_links_are_ready_should_warn_that_they_reach_one_node()
 {
    let cluster = FakeCluster::new(3);
    // Two spellings of one socket reach one node, as two names that
    // resolve to it do, and the roster match needs no name lookup.
    cluster.nodes.lock().unwrap()[0].ip = format!("::ffff:{}", ip(1));
    let warnings = Arc::new(Mutex::new(Vec::new()));
    crate::test_logs::keep_callsites_recordable();
    let _capture = tracing::subscriber::set_default(CaptureWarnings(Arc::clone(&warnings)));
    tracing::callsite::rebuild_interest_cache();
    let links = links(&cluster, &endpoint(1), policy());

    links.connect().await.unwrap();
    eventually("every slot is ready", || {
        links.ready_replicas() == [0, 1, 2]
    })
    .await;

    let reached = |target| {
        let peer = links.link(target).unwrap().peer();
        (peer.ip().to_canonical(), peer.port())
    };
    assert_eq!(
        reached(Target::MetadataPrimary),
        reached(Target::Replica(1))
    );
    let warnings = warnings.lock().unwrap();
    let shared = warnings
        .iter()
        .filter(|warning| warning.starts_with("The links to replicas [0, 1] reach one address"))
        .count();
    assert_eq!(shared, 1, "warnings: {warnings:?}");
}

#[tokio::test(start_paused = true)]
async fn given_extra_links_when_bound_should_send_bind_session_and_never_register() {
    let cluster = FakeCluster::new(3);

    let _links = connected(&cluster, 3).await;

    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    assert_eq!(cluster.codes(&endpoint(0))[0], LOGIN_REGISTER_CODE);
    for id in 1..3 {
        assert_eq!(cluster.codes(&endpoint(id)), [BIND_SESSION_CODE]);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_that_never_answers_a_bind_when_its_deadline_passes_should_redial_and_bind()
{
    let cluster = FakeCluster::new(2);
    cluster.script(&endpoint(1), BIND_SESSION_CODE, [Answer::Silence]);

    let links = connected(&cluster, 2).await;

    let dials = cluster.dials_to(&endpoint(1));
    let pause = backoff(1, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
    assert_eq!(dials.len(), 2);
    assert_eq!(dials[1], dials[0] + BIND_TIMEOUT + pause);
    assert_eq!(
        cluster.codes(&endpoint(1)),
        [BIND_SESSION_CODE, BIND_SESSION_CODE]
    );
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_six_silent_replicas_when_dialing_should_keep_four_dials_and_cut_each_at_two_seconds()
{
    let cluster = FakeCluster::new(7);
    cluster.silent.lock().unwrap().extend((1..7).map(endpoint));
    let links = links(&cluster, &endpoint(0), policy());

    links.connect().await.unwrap();
    sleep(DIAL_TIMEOUT * 3).await;

    let cut_dials = cluster.cut_dials.lock().unwrap().clone();
    assert_eq!(cluster.max_open_dials.load(Ordering::SeqCst), 4);
    assert!(cut_dials.len() >= 6, "every silent replica was dialed");
    assert!(cut_dials.iter().all(|lasted| *lasted == DIAL_TIMEOUT));
}

#[tokio::test(start_paused = true)]
async fn given_a_stable_link_when_it_drops_should_jitter_its_first_redial() {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;
    sleep(REESTABLISH_AFTER).await;

    let dropped_at = Instant::now();
    cluster.drop_connections(&endpoint(1));
    eventually("replica 1 is ready again", || {
        cluster.dials_to(&endpoint(1)).len() == 2 && links.ready_replicas().len() == 2
    })
    .await;

    let delay = backoff(0, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
    assert_eq!(cluster.dials_to(&endpoint(1))[1], dropped_at + delay);
}

#[tokio::test(start_paused = true)]
async fn given_a_new_client_when_connecting_should_dial_the_bootstrap_without_backoff() {
    let cluster = FakeCluster::new(1);
    let links = links(&cluster, &endpoint(0), policy());
    let started = Instant::now();

    links.connect().await.unwrap();

    assert_eq!(cluster.dials_to(&endpoint(0)), [started]);
}

#[tokio::test(start_paused = true)]
async fn given_a_new_roster_when_connecting_should_dial_each_replica_at_once() {
    let cluster = FakeCluster::new(3);
    let links = links(&cluster, &endpoint(0), policy());
    let started = Instant::now();

    links.connect().await.unwrap();
    eventually("every replica is ready", || {
        links.ready_replicas().len() == 3
    })
    .await;

    for replica in 1..3 {
        assert_eq!(
            cluster.dials_to(&endpoint(replica)),
            [started],
            "replica {replica}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_reconnection_disabled_when_a_link_drops_should_not_redial() {
    let cluster = FakeCluster::new(2);
    let disabled = ReconnectPolicy {
        enabled: false,
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), disabled);
    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas().len() == 2).await;
    // A stable link resets its retry count, but still honors the switch.
    sleep(REESTABLISH_AFTER).await;

    cluster.drop_connections(&endpoint(1));
    sleep(RECONNECT_BACKOFF_MAX * 2).await;
    assert!(links.keepalive().await.unwrap());

    assert_eq!(cluster.dials_to(&endpoint(1)).len(), 1);
    assert_eq!(links.ready_replicas(), [0]);
    assert!(!slot_task_runs(&links, 1));
}

#[tokio::test(start_paused = true)]
async fn given_max_retries_when_a_slot_keeps_failing_should_stop_after_that_many_attempts() {
    const MAX_RETRIES: u32 = 3;
    let cluster = FakeCluster::new(2);
    cluster.down.lock().unwrap().insert(endpoint(1));
    let limited = ReconnectPolicy {
        max_retries: Some(MAX_RETRIES),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);

    links.connect().await.unwrap();
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;

    assert_eq!(
        cluster.dials_to(&endpoint(1)).len(),
        1 + MAX_RETRIES as usize
    );
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_a_slot_out_of_retries_when_keepalive_ticks_should_restart_it_with_a_fresh_budget() {
    const MAX_RETRIES: u32 = 1;
    let cluster = FakeCluster::new(2);
    cluster.down.lock().unwrap().insert(endpoint(1));
    let limited = ReconnectPolicy {
        max_retries: Some(MAX_RETRIES),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);
    links.connect().await.unwrap();
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;

    assert!(links.keepalive().await.unwrap());
    eventually("slot 1 stops again", || !slot_task_runs(&links, 1)).await;
    assert_eq!(
        cluster.dials_to(&endpoint(1)).len(),
        2 * (1 + MAX_RETRIES as usize)
    );

    cluster.down.lock().unwrap().clear();
    assert!(links.keepalive().await.unwrap());
    eventually("slot 1 is ready", || links.ready_replicas() == [0, 1]).await;
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_every_slot_out_of_retries_when_keepalive_ticks_should_resume_the_session() {
    let cluster = FakeCluster::new(1);
    let limited = ReconnectPolicy {
        max_retries: Some(1),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);
    links.connect().await.unwrap();
    cluster.down.lock().unwrap().insert(endpoint(0));
    cluster.drop_connections(&endpoint(0));
    eventually("the client is disconnected", || {
        links.state() == ClientState::Disconnected
    })
    .await;

    assert!(!links.keepalive().await.unwrap());
    assert_eq!(links.state(), ClientState::Disconnected);
    cluster.down.lock().unwrap().clear();
    assert!(links.keepalive().await.unwrap());

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(links.ready_replicas(), [0]);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_slot_that_owes_the_sign_in_when_it_runs_out_of_retries_should_sign_in_on_the_next_keepalive()
 {
    let cluster = FakeCluster::new(1);
    let limited = ReconnectPolicy {
        max_retries: Some(1),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);
    links.connect().await.unwrap();
    // The bind finds the session gone, so the slot resets it, and the
    // sign-in that the slot owes loses its link.
    *cluster.session.lock().unwrap() = None;
    cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(0));
    cluster.drop_connections(&endpoint(0));
    eventually("the client is disconnected", || {
        links.state() == ClientState::Disconnected
    })
    .await;
    assert!(!links.shared.session.epoch().bound);

    cluster.hang_up_on_register.lock().unwrap().clear();
    assert!(links.keepalive().await.unwrap());

    assert_eq!(links.state(), ClientState::Authenticated);
    assert!(links.shared.session.epoch().bound);
    assert_eq!(links.ready_replicas(), [0]);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 3);
}

#[tokio::test(start_paused = true)]
async fn given_a_live_primary_link_when_the_slot_that_owes_the_sign_in_stops_should_sign_in_on_the_next_keepalive()
 {
    let cluster = FakeCluster::new(2);
    let limited = ReconnectPolicy {
        max_retries: Some(1),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);
    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
    *cluster.session.lock().unwrap() = None;
    cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(1));
    cluster.drop_connections(&endpoint(1));
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;
    assert!(!links.shared.session.epoch().bound);

    cluster.hang_up_on_register.lock().unwrap().clear();
    assert!(links.keepalive().await.unwrap());

    eventually("both slots serve a new session", || {
        links.shared.session.epoch().bound && links.ready_replicas() == [0, 1]
    })
    .await;
    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 3);
}

#[tokio::test(start_paused = true)]
async fn given_a_rejected_sign_in_after_the_session_was_lost_when_keepalive_ticks_should_not_sign_in_again()
 {
    let cluster = FakeCluster::new(1);
    let limited = ReconnectPolicy {
        max_retries: Some(1),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);
    links.connect().await.unwrap();
    cluster.down.lock().unwrap().insert(endpoint(0));
    cluster.drop_connections(&endpoint(0));
    eventually("the client is disconnected", || {
        links.state() == ClientState::Disconnected
    })
    .await;
    *cluster.session.lock().unwrap() = None;
    *cluster.reject_credentials.lock().unwrap() = true;
    cluster.down.lock().unwrap().clear();
    links.keepalive().await.unwrap();
    assert_eq!(links.state(), ClientState::Connected);
    cluster.drop_connections(&endpoint(0));
    eventually("the client is disconnected", || {
        links.state() == ClientState::Disconnected
    })
    .await;

    let pinged = links.keepalive().await.unwrap();

    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    assert!(!pinged);
    assert_eq!(links.state(), ClientState::Disconnected);
}

#[tokio::test(start_paused = true)]
async fn given_ready_links_when_keepalive_ticks_should_ping_each_one() {
    let cluster = FakeCluster::new(3);
    let links = connected(&cluster, 3).await;

    assert!(links.keepalive().await.unwrap());

    for id in 0..3 {
        let pings = cluster
            .codes(&endpoint(id))
            .into_iter()
            .filter(|code| *code == PING_CODE)
            .count();
        assert_eq!(pings, 1, "replica {id}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_silent_links_when_keepalive_expires_should_rebind_the_same_session() {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;
    let fence = links.shared.session.fence();
    for id in 0..2 {
        cluster.script(&endpoint(id), PING_CODE, [Answer::Silence]);
    }

    assert!(!links.keepalive().await.unwrap());
    eventually("both silent links rebind", || {
        (0..2).all(|id| cluster.dials_to(&endpoint(id)).len() == 2)
            && links.ready_replicas().len() == 2
    })
    .await;
    assert_eq!(links.shared.session.fence(), fence);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    assert!(links.keepalive().await.unwrap());

    // As `Client::disconnect` does, so the keepalive does not reconnect.
    links.disconnect();
    links.shared.session.reset().unwrap();
    assert!(!links.keepalive().await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn given_one_of_three_links_lost_when_others_are_ready_should_publish_no_event() {
    let cluster = FakeCluster::new(3);
    let links = connected(&cluster, 3).await;
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}

    cluster.drop_connections(&endpoint(2));
    eventually("replica 2 is ready again", || {
        cluster.dials_to(&endpoint(2)).len() == 2 && links.ready_replicas().len() == 3
    })
    .await;

    assert!(events.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn given_every_link_lost_when_a_slot_binds_the_session_again_should_publish_signed_in() {
    let cluster = FakeCluster::new(3);
    let links = connected(&cluster, 3).await;
    let fence = links.shared.session.fence();
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}

    // Refused dials keep every slot down until the last link closed.
    cluster.down.lock().unwrap().extend((0..3).map(endpoint));
    for id in 0..3 {
        cluster.drop_connections(&endpoint(id));
    }
    eventually("every link is down", || links.ready_replicas().is_empty()).await;
    assert_eq!(links.state(), ClientState::Authenticated);
    cluster.down.lock().unwrap().clear();
    eventually("every slot is ready again", || {
        links.ready_replicas().len() == 3
    })
    .await;

    let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    assert_eq!(
        published,
        [
            DiagnosticEvent::Disconnected,
            DiagnosticEvent::Connected,
            DiagnosticEvent::SignedIn
        ]
    );
    assert_eq!(links.shared.session.fence(), fence);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_session_reset_when_links_are_ready_should_close_all_but_the_sign_in_link() {
    let cluster = FakeCluster::new(3);
    let links = connected(&cluster, 3).await;
    let sign_in_link = links.link(Target::Replica(1)).unwrap();
    let old_links = [0, 2].map(|id| links.link(Target::Replica(id)).unwrap());

    links.shared.session.reset().unwrap();
    links.shared.sign_in(&sign_in_link).await.unwrap();
    eventually("every slot serves the new session", || {
        links.ready_replicas().len() == 3
    })
    .await;

    assert!(Arc::ptr_eq(
        &links.link(Target::Replica(1)).unwrap(),
        &sign_in_link
    ));
    for (id, old_link) in [0, 2].into_iter().zip(old_links) {
        let link = links.link(Target::Replica(id)).unwrap();
        assert!(!Arc::ptr_eq(&link, &old_link), "replica {id}");
    }
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_disconnect_when_slot_tasks_run_should_abort_them_and_fail_pending_requests() {
    let cluster = FakeCluster::new(3);
    cluster.down.lock().unwrap().insert(endpoint(2));
    let links = links(&cluster, &endpoint(0), policy());
    links.connect().await.unwrap();
    eventually("replica 1 is ready", || links.ready_replicas() == [0, 1]).await;
    let link = links.link(Target::Replica(1)).unwrap();
    let pending = exchange(
        &links.shared.session,
        &link,
        UNANSWERED_CODE,
        Bytes::new(),
        Instant::now() + TEST_BUDGET,
    );

    let (result, ()) = tokio::join!(pending, async {
        eventually("the request reaches replica 1", || {
            cluster.codes(&endpoint(1)).contains(&UNANSWERED_CODE)
        })
        .await;
        links.disconnect();
    });
    let dials = cluster.dials.lock().unwrap().len();
    sleep(RECONNECT_BACKOFF_MAX * 2).await;

    assert_eq!(result.unwrap_err(), IggyError::Disconnected);
    assert_eq!(cluster.dials.lock().unwrap().len(), dials);
    assert_eq!(links.state(), ClientState::Disconnected);
}

#[tokio::test(start_paused = true)]
async fn given_a_request_in_flight_on_a_link_that_the_roster_retired_when_disconnecting_should_fail_it_at_once_and_close_the_link()
 {
    let cluster = FakeCluster::new(3);
    let links = connected(&cluster, 3).await;
    // Held to the end, so only a close can end the TCP connection.
    let retired = links.link(Target::Replica(2)).unwrap();
    let pending = exchange(
        &links.shared.session,
        &retired,
        UNANSWERED_CODE,
        Bytes::new(),
        Instant::now() + TEST_BUDGET,
    );

    let (result, disconnected_at) = tokio::join!(pending, async {
        eventually("the request reaches replica 2", || {
            cluster.codes(&endpoint(2)).contains(&UNANSWERED_CODE)
        })
        .await;
        cluster
            .nodes
            .lock()
            .unwrap()
            .retain(|node| node.replica_id != 2);
        let primary = links.link(Target::Replica(0)).unwrap();
        links.refresh_roster(&primary).await.unwrap();
        assert_eq!(
            links.ready_replicas(),
            [0, 1],
            "the roster retired replica 2"
        );
        links.disconnect();
        Instant::now()
    });

    assert_eq!(
        Instant::now(),
        disconnected_at,
        "the request waited for its deadline"
    );
    assert_eq!(result.unwrap_err(), IggyError::Disconnected);
    eventually("the TCP link to replica 2 closes", || {
        cluster.open_connections(&endpoint(2)) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_request_in_flight_on_a_bootstrap_link_that_the_primary_slot_retired_when_disconnecting_should_fail_it_at_once_and_close_the_link()
 {
    let cluster = FakeCluster::new(2);
    // At the base protocol the sign-in needs no second bind, so only the
    // binds of the slots wait for the release.
    cluster
        .protocol_version
        .store(IGGY_PROTOCOL_VERSION_MIN, Ordering::Release);
    // No slot is ready before the release, so the metadata target is the bootstrap link.
    cluster.hold(BIND_SESSION_CODE);
    let links = links(&cluster, BALANCER, policy());
    links.connect().await.unwrap();
    // Held to the end, so only a close can end the balancer connection.
    let bootstrap = links.link(Target::MetadataPrimary).unwrap();
    let pending = exchange(
        &links.shared.session,
        &bootstrap,
        UNANSWERED_CODE,
        Bytes::new(),
        Instant::now() + TEST_BUDGET,
    );

    let (result, disconnected_at) = tokio::join!(pending, async {
        eventually("the request reaches the balancer", || {
            cluster.codes(BALANCER).contains(&UNANSWERED_CODE)
        })
        .await;
        cluster.release(BIND_SESSION_CODE);
        eventually("the primary slot retires the bootstrap link", || {
            links.shared.table().bootstrap.is_none()
        })
        .await;
        links.disconnect();
        Instant::now()
    });

    assert_eq!(
        Instant::now(),
        disconnected_at,
        "the request waited for its deadline"
    );
    assert_eq!(result.unwrap_err(), IggyError::Disconnected);
    eventually("the balancer connection closes", || {
        cluster.open_connections(BALANCER) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_completed_disconnect_when_automatic_sign_in_finishes_should_keep_credentials_forgotten()
 {
    let cluster = FakeCluster::new(1);
    let session = Arc::new(SessionOwner::new(iggy_common::AutoLogin::Disabled));
    let credentials = Credentials::UsernamePassword("iggy".to_owned(), "iggy".into());
    session.remember(credentials.clone(), 1);
    let links = ReplicaLinks::new(
        cluster.dialer(),
        endpoint(0),
        policy(),
        Arc::clone(&session),
    );
    links.connect().await.unwrap();
    let link = links.link(Target::MetadataPrimary).unwrap();
    let fence = session.fence();
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}
    links.disconnect();
    session.forget();
    session.reset().unwrap();

    assert!(links.shared.finish_sign_in(&link, fence, 1).is_err());

    assert!(session.sign_in_credentials().is_none());
    assert_eq!(events.try_recv().unwrap(), DiagnosticEvent::Disconnected);
    assert!(events.try_recv().is_err());
    links.connect().await.unwrap();
    assert_eq!(links.state(), ClientState::Connected);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_an_interrupted_dial_when_connecting_after_disconnect_should_start_a_new_dial() {
    let cluster = FakeCluster::new(1);
    cluster.silent.lock().unwrap().insert(endpoint(0));
    let links = links(&cluster, &endpoint(0), policy());
    let mut first = Box::pin(links.connect());
    assert!(futures_util::poll!(&mut first).is_pending());
    links.disconnect();
    cluster.silent.lock().unwrap().clear();

    let (interrupted, reconnected) = tokio::join!(first, links.connect());

    assert!(interrupted.is_err());
    assert_eq!(reconnected, Ok(()));
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_disconnect_when_late_sign_in_steps_run_should_keep_the_client_disconnected() {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}
    links.disconnect();
    links.set_state(ClientState::Authenticated);
    links.publish(DiagnosticEvent::SignedIn);
    assert_eq!(links.state(), ClientState::Disconnected);
    assert_eq!(events.try_recv().unwrap(), DiagnosticEvent::Disconnected);
    assert!(events.try_recv().is_err());
    links.connect().await.unwrap();
    assert_eq!(links.state(), ClientState::Authenticated);
    links.shutdown().await;
    links.set_state(ClientState::Connected);
    assert_eq!(links.state(), ClientState::Shutdown);
}

#[tokio::test(start_paused = true)]
async fn given_disconnect_after_resume_bind_reply_when_connect_finishes_should_not_publish_signed_in_or_return_ok()
 {
    let cluster = FakeCluster::new(1);
    let links = connected(&cluster, 1).await;
    // Dial a fresh link representing the bootstrap link whose BindSession reply arrived
    // right as disconnect() cleared the table.
    let link = Arc::new(cluster.dialer().dial(&endpoint(0)).await.unwrap());
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}
    links.disconnect();

    let resumed = links.shared.resume_or_sign_in(&link, true).await;

    assert!(resumed.is_err(), "resume returned Ok after disconnect");
    let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    assert_eq!(published, [DiagnosticEvent::Disconnected]);
}

#[tokio::test(start_paused = true)]
async fn given_a_reconnect_sweep_when_shutdown_should_stop_before_the_next_dial() {
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let links = links(&cluster, &endpoint(0), policy());

    let (result, stopped_at) = tokio::join!(links.connect(), async {
        eventually("the first dial fails", || {
            cluster.dials_to(&endpoint(0)).len() == 1
        })
        .await;
        let stopped_at = Instant::now();
        links.shutdown().await;
        cluster.down.lock().unwrap().clear();
        stopped_at
    });

    assert_eq!(result.unwrap_err(), IggyError::ClientShutdown);
    assert_eq!(
        stopped_at.elapsed(),
        Duration::ZERO,
        "the sweep waited out its pause after the shutdown"
    );
    assert_eq!(links.state(), ClientState::Shutdown);
    assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
    assert_eq!(links.ready_replicas(), Vec::<u8>::new());
}

#[tokio::test(start_paused = true)]
async fn given_a_sweep_in_its_pause_when_disconnecting_should_end_it_at_once() {
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let links = links(
        &cluster,
        &endpoint(0),
        ReconnectPolicy {
            interval: RECONNECT_BACKOFF_MAX,
            ..policy()
        },
    );

    let (interrupted, (waited, reconnected)) = tokio::join!(links.connect(), async {
        eventually("the first dial fails", || {
            cluster.dials_to(&endpoint(0)).len() == 1
        })
        .await;
        // Well inside the pause before the next pass.
        sleep(Duration::from_secs(1)).await;
        links.disconnect();
        cluster.down.lock().unwrap().clear();
        let started = Instant::now();
        let reconnected = links.connect().await;
        (started.elapsed(), reconnected)
    });

    assert_eq!(interrupted.unwrap_err(), IggyError::Disconnected);
    assert_eq!(reconnected, Ok(()));
    assert_eq!(
        waited,
        Duration::ZERO,
        "a connect after the disconnect waited out the pause of the old sweep"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_second_disconnect_during_a_new_sweep_when_connecting_should_not_wait_or_redial() {
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let links = links(
        &cluster,
        &endpoint(0),
        ReconnectPolicy {
            interval: RECONNECT_BACKOFF_MAX,
            ..policy()
        },
    );

    let (first, (second, dials_before_second_stop, waited, third)) =
        tokio::join!(links.connect(), async {
            eventually("the first dial fails", || {
                cluster.dials_to(&endpoint(0)).len() == 1
            })
            .await;
            sleep(Duration::from_secs(1)).await;
            links.disconnect();
            let (second, dials_before_second_stop) = tokio::join!(links.connect(), async {
                eventually("the second dial fails", || {
                    cluster.dials_to(&endpoint(0)).len() == 2
                })
                .await;
                // A stale wake from the first stop would have skipped
                // this pause and dialed again.
                sleep(Duration::from_secs(1)).await;
                let dials = cluster.dials_to(&endpoint(0)).len();
                links.disconnect();
                dials
            });
            cluster.down.lock().unwrap().clear();
            let started = Instant::now();
            let third = links.connect().await;
            (second, dials_before_second_stop, started.elapsed(), third)
        });

    assert_eq!(first.unwrap_err(), IggyError::Disconnected);
    assert_eq!(second.unwrap_err(), IggyError::Disconnected);
    assert_eq!(dials_before_second_stop, 2);
    assert_eq!(third, Ok(()));
    assert_eq!(
        waited,
        Duration::ZERO,
        "a connect after the second disconnect waited out a pause"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_stop_between_the_state_read_and_the_wait_when_pausing_should_still_wake_it() {
    // Another test thread that registers the log line while this test
    // installs its subscriber can cache that no one listens to it. Then
    // the subscriber does not fire, and the next attempt, after a rebuild
    // of the interest cache, sees the line.
    for _ in 0..3 {
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let links = links(
            &cluster,
            &endpoint(0),
            ReconnectPolicy {
                interval: RECONNECT_BACKOFF_MAX,
                // The sweep ends after its second pass, so an attempt
                // ends even when the subscriber does not fire.
                max_retries: Some(1),
                ..policy()
            },
        );
        let fired = Arc::new(AtomicBool::new(false));
        crate::test_logs::keep_callsites_recordable();
        let _stop_at_pause_log = tracing::subscriber::set_default(StopAtPauseLog {
            links: Arc::clone(&links.shared),
            fired: Arc::clone(&fired),
        });
        tracing::callsite::rebuild_interest_cache();
        let started = Instant::now();

        let result = links.connect().await;

        if !fired.load(Ordering::SeqCst) {
            continue;
        }
        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "the stop did not wake the pause"
        );
        return;
    }
    panic!("the log line of the sweep pause never reached the subscriber");
}

/// Disconnects at the log line of the sweep pause, which sits after the
/// state read and before the wait.
struct StopAtPauseLog {
    links: Arc<LinksShared>,
    fired: Arc<AtomicBool>,
}

impl Subscriber for StopAtPauseLog {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut message = LogMessage::default();
        event.record(&mut message);
        if message.0.starts_with("No endpoint signed in.")
            && !self.fired.swap(true, Ordering::SeqCst)
        {
            self.links.disconnect();
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[derive(Default)]
struct LogMessage(String);

impl Visit for LogMessage {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// Keeps the message of each warning.
struct CaptureWarnings(Arc<Mutex<Vec<String>>>);

impl Subscriber for CaptureWarnings {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if *event.metadata().level() == Level::WARN {
            let mut message = LogMessage::default();
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[tokio::test(start_paused = true)]
async fn given_shutdown_during_the_last_dial_when_it_fails_should_skip_retry_backoff() {
    let cluster = FakeCluster::new(1);
    cluster.silent.lock().unwrap().insert(endpoint(0));
    let links = links(
        &cluster,
        &endpoint(0),
        ReconnectPolicy {
            interval: RECONNECT_BACKOFF_MAX,
            ..policy()
        },
    );
    let started = Instant::now();

    let (result, ()) = tokio::join!(links.connect(), async {
        eventually("the dial starts", || {
            !cluster.dials_to(&endpoint(0)).is_empty()
        })
        .await;
        links.shutdown().await;
    });

    assert_eq!(result.unwrap_err(), IggyError::ClientShutdown);
    assert_eq!(started.elapsed(), DIAL_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn given_connection_info_when_slots_change_should_name_the_metadata_primary() {
    let cluster = FakeCluster::new(2);
    let links = links(&cluster, BALANCER, policy());
    assert_eq!(links.connection_address(), BALANCER);

    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas().len() == 2).await;
    assert_eq!(links.connection_address(), endpoint(0));

    {
        let mut nodes = cluster.nodes.lock().unwrap();
        nodes[0].role = ClusterNodeRole::Follower as u8;
        nodes[1].role = ClusterNodeRole::Leader as u8;
    }
    let link = links.link(Target::Replica(1)).unwrap();
    links.refresh_roster(&link).await.unwrap();

    assert_eq!(links.connection_address(), endpoint(1));
    assert_eq!(links.metadata_primary(), Some(1));
}

#[tokio::test(start_paused = true)]
async fn given_a_cluster_that_shrinks_when_only_a_non_seed_voter_remains_should_keep_its_link() {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;
    let survivor = links.link(Target::Replica(1)).unwrap();
    *cluster.nodes.lock().unwrap() = vec![node(1, &ip(1), PORT, true)];
    for _ in 0..2 {
        links.refresh_roster(&survivor).await.unwrap();
        assert_eq!(links.connection_address(), endpoint(1));
        assert_eq!(links.ready_replicas(), [1]);
        assert!(Arc::ptr_eq(
            &survivor,
            &links.link(Target::Replica(1)).unwrap()
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_session_when_the_slots_bind_again_should_register_one_new_session() {
    let cluster = FakeCluster::new(3);
    let links = connected(&cluster, 3).await;
    let fence = links.shared.session.fence();
    // Each slot waits its initial jitter, then its bind finds the session gone.
    sleep(REESTABLISH_AFTER).await;
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}

    *cluster.session.lock().unwrap() = None;
    for id in 0..3 {
        cluster.drop_connections(&endpoint(id));
    }
    eventually("every slot serves a new session", || {
        links.shared.session.fence() > fence && links.ready_replicas().len() == 3
    })
    .await;

    assert_eq!(links.shared.session.fence(), fence + 1);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    assert_eq!(links.state(), ClientState::Authenticated);
    let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    assert_eq!(
        published,
        [
            DiagnosticEvent::Disconnected,
            DiagnosticEvent::Connected,
            DiagnosticEvent::SignedOut,
            DiagnosticEvent::SignedIn
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_no_endpoint_when_connecting_should_make_one_pass_more_than_max_retries() {
    const MAX_RETRIES: u32 = 2;
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let limited = ReconnectPolicy {
        max_retries: Some(MAX_RETRIES),
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), limited);

    let connected = links.connect().await;

    assert_eq!(connected.unwrap_err(), IggyError::CannotEstablishConnection);
    assert_eq!(
        cluster.dials_to(&endpoint(0)).len(),
        1 + MAX_RETRIES as usize
    );
    assert_eq!(links.state(), ClientState::Disconnected);
}

#[tokio::test(start_paused = true)]
async fn given_reconnection_disabled_when_no_endpoint_answers_should_make_one_pass() {
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let disabled = ReconnectPolicy {
        enabled: false,
        ..policy()
    };
    let links = links(&cluster, &endpoint(0), disabled);
    links.shared.table().roster = vec![endpoint(0), BALANCER.to_owned()];
    cluster.down.lock().unwrap().insert(BALANCER.to_owned());

    let connected = links.connect().await;

    assert_eq!(connected.unwrap_err(), IggyError::CannotEstablishConnection);
    assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
    assert_eq!(cluster.dials_to(BALANCER).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_sign_in_that_loses_its_link_when_sweeping_should_sign_in_on_the_next_endpoint() {
    let cluster = FakeCluster::new(2);
    cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(0));
    let links = links(&cluster, &endpoint(0), policy());
    links.shared.table().roster = vec![endpoint(0), endpoint(1)];

    links.connect().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
    assert_eq!(cluster.codes(&endpoint(1))[0], LOGIN_REGISTER_CODE);
}

#[tokio::test(start_paused = true)]
async fn given_rejected_credentials_when_sweeping_should_stop_and_keep_the_link() {
    let cluster = FakeCluster::new(2);
    *cluster.reject_credentials.lock().unwrap() = true;
    let links = links(&cluster, &endpoint(0), policy());
    links.shared.table().roster = vec![endpoint(0), endpoint(1)];

    let connected = links.connect().await;

    assert_eq!(connected.unwrap_err(), IggyError::InvalidCredentials);
    assert_eq!(links.state(), ClientState::Connected);
    assert!(links.link(Target::MetadataPrimary).is_ok());
    assert_eq!(cluster.dials_to(&endpoint(1)), Vec::<Instant>::new());
}

#[tokio::test(start_paused = true)]
async fn given_a_sweep_owner_cancelled_in_its_pause_when_keepalive_ticks_should_restart_the_links()
{
    let cluster = FakeCluster::new(1);
    let links = connected(&cluster, 1).await;
    links.disconnect();
    cluster.down.lock().unwrap().insert(endpoint(0));

    assert!(
        tokio::time::timeout(Duration::from_millis(500), links.connect())
            .await
            .is_err()
    );
    cluster.down.lock().unwrap().clear();

    links.keepalive().await.unwrap();

    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_a_cancelled_first_connect_when_dropped_should_be_disconnected_and_not_recoverable() {
    let cluster = FakeCluster::new(1);
    cluster.down.lock().unwrap().insert(endpoint(0));
    let links = links(&cluster, &endpoint(0), policy());

    assert!(
        tokio::time::timeout(Duration::from_millis(500), links.connect())
            .await
            .is_err()
    );

    assert_eq!(links.state(), ClientState::Disconnected);
    assert!(!links.can_recover());
}

#[tokio::test(start_paused = true)]
async fn given_two_connect_callers_when_the_owner_is_cancelled_should_let_the_waiter_connect() {
    let cluster = FakeCluster::new(1);
    cluster
        .held_registers
        .lock()
        .unwrap()
        .insert("iggy".to_owned());
    let links = Arc::new(links(&cluster, &endpoint(0), policy()));

    let owner = tokio::spawn({
        let links = Arc::clone(&links);
        async move { tokio::time::timeout(Duration::from_millis(500), links.connect()).await }
    });
    eventually("first connect sent Register", || {
        cluster.count(LOGIN_REGISTER_CODE) == 1
    })
    .await;
    let waiter = tokio::spawn({
        let links = Arc::clone(&links);
        async move { links.connect().await }
    });
    tokio::task::yield_now().await;
    sleep(Duration::from_millis(600)).await;
    assert!(owner.await.unwrap().is_err());

    cluster.held_registers.lock().unwrap().clear();
    let waiter_result = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter should complete its own connect")
        .unwrap();
    assert_eq!(waiter_result, Ok(()));
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_a_registered_bootstrap_when_cancelled_during_roster_lookup_should_close_and_reconnect()
 {
    let cluster = FakeCluster::new(1);
    let links = links(&cluster, &endpoint(0), policy());
    cluster.hold(GET_CLUSTER_METADATA_CODE);
    let mut connecting = Box::pin(links.connect());
    tokio::select! {
        result = &mut connecting => panic!("connect finished before the roster: {result:?}"),
        () = eventually("roster requested", || cluster.count(GET_CLUSTER_METADATA_CODE) == 1) => {}
    }
    assert!(links.session().epoch().bound);
    drop(connecting);
    assert_eq!(links.state(), ClientState::Disconnected);
    assert!(links.shared.table().bootstrap.is_none());
    cluster.release(GET_CLUSTER_METADATA_CODE);
    links.connect().await.unwrap();
    assert_eq!(links.ready_replicas(), [0]);
}
