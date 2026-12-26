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

#[cfg(target_os = "linux")]
use super::common_move::expect_offset;
use super::common_move::{MOVE_BUDGET, POLL_INTERVAL, create_topic, expect_messages, send};
use super::membership_admin::assert_unauthorized;
#[cfg(target_os = "linux")]
use super::metadata_changes::node_reader;
use super::metadata_membership::metadata_primary;
#[cfg(target_os = "linux")]
use super::metadata_membership::refused_boot;
use super::register_forwarding::connect_without_login;
#[cfg(target_os = "linux")]
use super::release_compatibility::{ServerBuild, assert_stopped_cleanly};
use crate::server::raw_tcp;
use iggy::prelude::defaults::{DEFAULT_ROOT_PASSWORD, DEFAULT_ROOT_USERNAME};
use iggy::prelude::*;
use iggy_binary_protocol::consensus::{GenericHeader, PrepareHeader};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ReportClusterTransitionRequest, WireActivationReadiness,
};
use iggy_binary_protocol::{Command, HEADER_SIZE, Operation, WireDecode, WireEncode};
use integration::harness::disk::{
    drop_unpublished_partition_command_wal_tail, drop_unpublished_partition_wal_tail,
};
use integration::harness::{ServerHandle, TestHarness, TestServerConfig, cargo_bin_path};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
#[cfg(target_os = "linux")]
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::{Instant, sleep, timeout};

const VOTERS: [u8; 3] = [0, 1, 2];
const STREAM_NAME: &str = "release-activation-stream";
const TOPIC_NAME: &str = "release-activation-topic";

#[tokio::test]
async fn given_a_held_readiness_reply_when_retrying_cli_activation_should_show_the_same_operation_and_its_crossings()
 {
    let hold = Arc::new(AtomicBool::new(true));
    let blocked = Arc::clone(&hold);
    let harness = activation_cluster(move |frame| {
        !blocked.load(Ordering::Acquire) || readiness_response(frame).is_none()
    })
    .await;
    let primary = usize::from(metadata_primary(&harness, &VOTERS).await);
    let client = harness.root_client_for_node(primary).await.unwrap();
    let address = harness.node(primary).tcp_addr().unwrap().to_string();
    let revision = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .unwrap()
        .revision
        .to_string();
    let request_id = ClusterRequestId::generate().unwrap().to_string();
    let start = [
        "activate-release",
        "1",
        "2",
        "--request-id",
        &request_id,
        "--expected-revision",
        &revision,
    ];
    let cli = async |args: &[&str]| {
        let output = tokio::process::Command::new(cargo_bin_path("iggy").unwrap())
            .args(["--tcp-server-address", &address, "cluster"])
            .args(args)
            .env("IGGY_TOKEN", "")
            .env("IGGY_USERNAME", DEFAULT_ROOT_USERNAME)
            .env("IGGY_PASSWORD", DEFAULT_ROOT_PASSWORD)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let started = cli(&start).await;
    assert!(started.contains(&format!(
        "--request-id {request_id} --expected-revision {revision}"
    )));
    let active = client
        .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
        .await
        .unwrap();
    let operation = active.operation_id;
    let retry = cli(&start).await;
    assert!(retry.contains(&format!("Cluster operation {operation} started")));
    assert!(retry.contains("started before"));
    await_operation(&client, operation, |status| {
        status
            .activation
            .is_some_and(|activation| activation.blocker.is_some())
    })
    .await;
    let read = ["operation", "--request-id", &request_id];
    let pending = cli(&read).await;
    assert!(
        pending.contains("groups crossed 0 of 3, cancellable true"),
        "{pending}"
    );
    assert!(
        pending.contains("Waiting for authenticated readiness"),
        "{pending}"
    );
    assert_eq!(
        pending
            .matches("barrier op 0, awaiting durable crossing")
            .count(),
        3
    );

    hold.store(false, Ordering::Release);
    let completed = await_operation(&client, operation, |status| {
        status.state == ClusterOperationState::Completed
    })
    .await;
    let printed = cli(&read).await;
    assert!(
        printed.contains("groups crossed 3 of 3, cancellable false"),
        "{printed}"
    );
    for group in completed.groups.items {
        let barrier = group.activation.unwrap().barrier_op;
        assert!(
            printed.contains(&format!(
                "Group {}: created revision {}, barrier op {barrier}, crossed",
                group.namespace, group.created_revision
            )),
            "{printed}"
        );
    }
}

#[tokio::test]
async fn given_stale_readiness_from_a_previous_boot_when_a_voter_returns_should_require_its_new_reply()
 {
    let responses = Arc::new(Mutex::new(BTreeMap::new()));
    let observed = Arc::clone(&responses);
    let held = Arc::new(AtomicU32::new(0));
    let blocked = Arc::clone(&held);
    let mut harness = activation_cluster(move |frame| {
        let Some((node, readiness)) = readiness_response(frame) else {
            return true;
        };
        observed
            .lock()
            .expect("lock captured readiness")
            .insert(node, readiness);
        blocked.load(Ordering::Acquire) & (1 << node) == 0
    })
    .await;
    let primary = metadata_primary(&harness, &VOTERS).await;
    let [rebooting, other] = VOTERS
        .into_iter()
        .filter(|&node| node != primary)
        .collect::<Vec<_>>()
        .try_into()
        .expect("two backups");
    held.store(1 << other, Ordering::Release);
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("primary client");
    let (_, first) = submit_activation(&client).await;
    let old = await_readiness(&responses, rebooting, |frame| {
        frame.generation == first.operation_id
    })
    .await;
    held.store((1 << rebooting) | (1 << other), Ordering::Release);
    harness
        .kill_node(usize::from(rebooting))
        .expect("lose the process that answered");
    harness
        .start_node(usize::from(rebooting))
        .expect("reopen the same disk");
    let refreshed = await_readiness(&responses, rebooting, |frame| {
        frame.generation == old.generation && frame.boot != old.boot
    })
    .await;
    assert_eq!(refreshed.disk, old.disk);
    assert_eq!(refreshed.inventory_digest, old.inventory_digest);
    held.store(1 << rebooting, Ordering::Release);
    let pending = await_operation(&client, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Pending
            && operation
                .activation
                .and_then(|status| status.blocker)
                .is_some_and(|blocker| {
                    blocker.node_id.get() == rebooting
                        && u128::from(blocker.storage_incarnation) == old.disk
                })
    })
    .await;
    assert_eq!(
        pending
            .activation
            .expect("activation status")
            .groups_crossed,
        0
    );
    held.store(0, Ordering::Release);
    let complete = await_operation(&client, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    assert_eq!(
        complete
            .activation
            .expect("activation status")
            .groups_crossed,
        3
    );
}

#[tokio::test]
async fn given_a_cancelled_activation_when_starting_again_should_require_fresh_readiness_from_the_same_boot()
 {
    let responses = Arc::new(Mutex::new(BTreeMap::new()));
    let observed = Arc::clone(&responses);
    let held = Arc::new(AtomicU32::new(0));
    let blocked = Arc::clone(&held);
    let harness = activation_cluster(move |frame| {
        let Some((node, readiness)) = readiness_response(frame) else {
            return true;
        };
        observed.lock().unwrap().insert(node, readiness);
        blocked.load(Ordering::Acquire) & (1 << node) == 0
    })
    .await;
    let primary = metadata_primary(&harness, &VOTERS).await;
    let [first_ready, first_blocked] = VOTERS
        .into_iter()
        .filter(|&node| node != primary)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .unwrap();
    held.store(1 << first_blocked, Ordering::Release);
    let (original, first) = submit_activation(&client).await;
    let old = await_readiness(&responses, first_ready, |frame| {
        frame.generation == first.operation_id
    })
    .await;
    let waiting = |status: &ClusterOperation, node| {
        status.state == ClusterOperationState::Pending
            && status
                .activation
                .and_then(|activation| activation.blocker)
                .is_some_and(|blocker| blocker.node_id.get() == node)
    };
    await_operation(&client, first.operation_id, |status| {
        waiting(status, first_blocked)
    })
    .await;
    cancel_activation(&client, first.operation_id)
        .await
        .unwrap();

    held.store(1 << first_ready, Ordering::Release);
    let (_, second) = submit_activation(&client).await;
    assert_ne!(first.operation_id, second.operation_id);
    let fresh = await_readiness(&responses, first_ready, |frame| {
        frame.generation == second.operation_id
    })
    .await;
    assert_eq!((old.boot, old.disk), (fresh.boot, fresh.disk));
    assert_ne!(old.inventory_digest, fresh.inventory_digest);
    assert_ne!(old.challenge, fresh.challenge);
    let pending = await_operation(&client, second.operation_id, |status| {
        waiting(status, first_ready)
    })
    .await;
    assert_eq!(pending.activation.unwrap().groups_crossed, 0);
    let replay = client.activate_release(&original).await.unwrap();
    assert!(replay.existing);
    assert_eq!(replay.operation_id, first.operation_id);
    assert_eq!(
        client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .unwrap()
            .active_operation,
        Some(second.operation_id)
    );

    held.store(0, Ordering::Release);
    let completed = await_operation(&client, second.operation_id, |status| {
        status.state == ClusterOperationState::Completed
    })
    .await;
    assert_eq!(completed.activation.unwrap().groups_crossed, 3);
    let cancelled = client
        .get_cluster_operation(
            ClusterOperationSelector::Operation(first.operation_id),
            &PageQuery::default(),
        )
        .await
        .unwrap();
    assert_eq!(cancelled.state, ClusterOperationState::Cancelled);
    assert_eq!(cancelled.activation.unwrap().groups_crossed, 0);
}

fn readiness_response(frame: &[u8]) -> Option<(u8, WireActivationReadiness)> {
    if frame.get(std::mem::offset_of!(GenericHeader, command))
        != Some(&(Command::ActivationReadiness as u8))
    {
        return None;
    }
    let node = *frame.get(std::mem::offset_of!(GenericHeader, replica))?;
    let readiness = WireActivationReadiness::decode_from(frame.get(HEADER_SIZE..)?).ok()?;
    (readiness.boot != 0).then_some((node, readiness))
}

async fn await_readiness(
    responses: &Mutex<BTreeMap<u8, WireActivationReadiness>>,
    node: u8,
    matches: impl Fn(&WireActivationReadiness) -> bool,
) -> WireActivationReadiness {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let observed = responses
            .lock()
            .expect("lock captured readiness")
            .get(&node)
            .copied();
        if let Some(frame) = observed
            && matches(&frame)
        {
            return frame;
        }
        assert!(
            Instant::now() < deadline,
            "the relay never saw the required readiness response from slot {node}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn given_a_revoked_manager_when_retrying_the_original_activation_should_refuse_status_and_retry()
 {
    let harness = activation_cluster(|_| true).await;
    let primary = metadata_primary(&harness, &VOTERS).await;
    let [blocked, backup] = VOTERS
        .into_iter()
        .filter(|&node| node != primary)
        .collect::<Vec<_>>()
        .try_into()
        .expect("two backups");
    let root = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("root client");
    let operator_name = "activation-manager";
    let password = "activation-manager-password";
    root.create_user(
        operator_name,
        password,
        UserStatus::Active,
        Some(Permissions {
            global: GlobalPermissions {
                read_servers: true,
                manage_servers: true,
                ..GlobalPermissions::default()
            },
            streams: None,
        }),
        &UserCreateOptions::default(),
    )
    .await
    .expect("grant an operator management permission");
    harness
        .isolate_node(usize::from(blocked))
        .expect("hold activation before dispatch");
    let connect_operator = async |slot| {
        let endpoint = harness
            .node(usize::from(slot))
            .tcp_addr()
            .expect("TCP endpoint");
        let client = connect_without_login(endpoint).await;
        client
            .login_user(operator_name, password)
            .await
            .expect("operator login");
        client
    };
    let operator = connect_operator(primary).await;
    let (request, first) = submit_activation(&operator).await;
    drop(operator);
    root.update_permissions(
        &Identifier::named(operator_name).expect("operator identity"),
        Some(Permissions {
            global: GlobalPermissions {
                read_servers: true,
                ..GlobalPermissions::default()
            },
            streams: None,
        }),
    )
    .await
    .expect("revoke management permission while the activation remains pending");
    for slot in [primary, backup] {
        let operator = connect_operator(slot).await;
        assert_unauthorized(
            operator
                .get_cluster_operation(
                    ClusterOperationSelector::Request(request.request_id),
                    &PageQuery::default(),
                )
                .await
                .map(|_| ()),
            "activation status after revocation",
        );
        assert_unauthorized(
            operator.activate_release(&request).await.map(|_| ()),
            "original activation retry after revocation",
        );
    }
    let operation = await_operation(&root, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Pending
    })
    .await;
    assert_eq!(operation.request_id, request.request_id);
    cancel_activation(&root, first.operation_id)
        .await
        .expect("root can still cancel the original intent");
    harness
        .heal_node(usize::from(blocked))
        .expect("restore the held voter");
}

#[tokio::test]
async fn given_an_offline_required_voter_when_the_coordinator_dies_before_dispatch_should_cancel() {
    let mut harness = activation_cluster(|_| true).await;
    let primary = metadata_primary(&harness, &VOTERS).await;
    let missing_voter = VOTERS
        .into_iter()
        .find(|&node| node != primary)
        .expect("a backup");
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("primary client");
    harness
        .isolate_node(usize::from(missing_voter))
        .expect("disconnect a required voter's authenticated replica links");
    let (request, first) = submit_activation(&client).await;
    let pending = await_operation(&client, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Pending
            && operation
                .activation
                .and_then(|status| status.blocker)
                .is_some_and(|blocker| {
                    blocker.node_id.get() == missing_voter && blocker.storage_incarnation.is_bound()
                })
    })
    .await;
    assert_eq!(
        pending
            .activation
            .expect("activation status")
            .groups_crossed,
        0
    );
    drop(client);

    harness
        .kill_node(usize::from(primary))
        .expect("kill the coordinator before dispatch");
    harness
        .heal_node(usize::from(missing_voter))
        .expect("restore the surviving quorum without the old coordinator");
    let (coordinator, survivor) = successor(&harness, primary).await;
    assert_ne!(coordinator, primary);
    assert_eq!(
        cancel_activation(&survivor, first.operation_id)
            .await
            .expect("cancel the undispatched intent")
            .operation_id,
        first.operation_id
    );
    harness
        .start_node(usize::from(primary))
        .expect("bring the original coordinator back");
    let returned = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("client through the returning coordinator");
    let cancelled = await_operation(&returned, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Cancelled
    })
    .await;
    assert_eq!(
        cancelled
            .activation
            .expect("activation status")
            .groups_crossed,
        0
    );
    let retry = returned
        .activate_release(&request)
        .await
        .expect("retry the original request");
    assert!(retry.existing);
    assert_eq!(retry.operation_id, first.operation_id);
}

#[tokio::test]
async fn given_an_authorized_dispatch_when_the_coordinator_dies_before_receipt_should_refuse_cancellation_and_resume()
 {
    let hold = Arc::new(AtomicBool::new(false));
    let blocked = Arc::clone(&hold);
    let order_seen = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&order_seen);
    let mut harness = activation_cluster(move |frame| {
        if !blocked.load(Ordering::Acquire) {
            return true;
        }
        if matches!(
            transition(frame),
            Some(ReportClusterTransitionRequest::OrderMetadataActivationBarrier { .. })
        ) {
            observed.store(true, Ordering::Release);
            return false;
        }
        !is_prepare(frame, Operation::StateMachineCommand)
    })
    .await;
    hold.store(true, Ordering::Release);
    let primary = metadata_primary(&harness, &VOTERS).await;
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("primary client");
    let (request, first) = submit_activation(&client).await;
    let dispatched = await_operation(&client, first.operation_id, |operation| {
        operation.state == ClusterOperationState::InProgress
    })
    .await;
    assert_eq!(
        dispatched
            .activation
            .expect("activation status")
            .groups_crossed,
        0
    );
    let deadline = Instant::now() + MOVE_BUDGET;
    while !order_seen.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "the relay never held the ordered metadata barrier"
        );
        sleep(POLL_INTERVAL).await;
    }
    drop(client);

    harness
        .kill_node(usize::from(primary))
        .expect("kill the coordinator after authorization");
    hold.store(false, Ordering::Release);
    let (_, survivor) = successor(&harness, primary).await;
    assert_eq!(
        cancel_activation(&survivor, first.operation_id).await,
        Err(IggyError::ClusterActivationCancellationClosed)
    );
    harness
        .start_node(usize::from(primary))
        .expect("restore the required voter");
    let complete = await_operation(&survivor, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    let status = complete.activation.expect("activation status");
    assert_eq!((status.groups_total, status.groups_crossed), (3, 3));
    let retry = survivor
        .activate_release(&request)
        .await
        .expect("retry the original request");
    assert!(retry.existing);
    assert_eq!(retry.operation_id, first.operation_id);
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    expect_messages(&survivor, &stream, &topic, 0, 8).await;
    send(&survivor, &stream, &topic, 0, 8..9).await;
    expect_messages(&survivor, &stream, &topic, 0, 9).await;
    let http = harness.http_root_client().await.expect("HTTP client");
    let observed = await_operation(&http, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    let crossings = |operation: &ClusterOperation| {
        operation
            .groups
            .items
            .iter()
            .map(|group| (group.namespace, group.activation))
            .collect::<Vec<_>>()
    };
    assert_eq!(crossings(&observed), crossings(&complete));
    let metadata = observed
        .groups
        .items
        .iter()
        .find(|group| group.namespace == METADATA_GROUP)
        .unwrap();
    assert!(metadata.stale);
    assert_eq!(metadata.commit, 0);
    send(&survivor, &stream, &topic, 1, 0..1).await;
    expect_messages(&survivor, &stream, &topic, 1, 1).await;
}

#[tokio::test]
async fn given_a_quiet_partition_with_a_held_barrier_when_the_coordinator_dies_should_keep_partial_crossing()
 {
    let held = Arc::new(AtomicU64::new(u64::MAX));
    let quiet = Arc::clone(&held);
    let mut harness = activation_cluster(move |frame| {
        !is_prepare(frame, Operation::StateMachineCommand)
            || prepare_group(frame) != Some(quiet.load(Ordering::Acquire))
    })
    .await;
    let primary = metadata_primary(&harness, &VOTERS).await;
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("primary client");
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    let (stream_id, topic_id) = activation_topic_ids(&client, &stream, &topic).await;
    let quiet_namespace = IggyNamespace::new(stream_id as usize, topic_id as usize, 1).inner();
    held.store(quiet_namespace, Ordering::Release);
    let (_, first) = submit_activation(&client).await;
    let two_crossed = |operation: &ClusterOperation| {
        operation.state == ClusterOperationState::InProgress
            && operation
                .activation
                .is_some_and(|status| status.groups_crossed == 2)
    };
    let partial = await_operation(&client, first.operation_id, two_crossed).await;
    let quiet_group = partial
        .groups
        .items
        .iter()
        .find(|group| group.namespace == quiet_namespace)
        .expect("quiet group in the frozen inventory");
    let crossing = quiet_group.activation.expect("quiet group activation");
    assert!(!crossing.crossed);
    assert_eq!(crossing.barrier_op, 0);
    let future_topic = "after-release-activation";
    let future_options = TopicCreateOptions {
        partitions_count: Some(1),
        replication_factor: Some(3),
        durability: Durability::Persisted,
        ..TopicCreateOptions::default()
    };
    let blocked_change = client
        .create_topic(&stream, future_topic, &future_options)
        .await;
    assert!(
        matches!(blocked_change, Err(IggyError::ClusterOperationActive)),
        "catalog changes must remain fenced while the quiet group has not crossed: {blocked_change:?}"
    );
    drop(client);

    harness
        .kill_node(usize::from(primary))
        .expect("kill the coordinator after two groups crossed");
    let (_, survivor) = successor(&harness, primary).await;
    let recovered = await_operation(&survivor, first.operation_id, two_crossed).await;
    assert_eq!(recovered.request_id, partial.request_id);
    assert_eq!(
        recovered
            .activation
            .expect("restored activation")
            .groups_total,
        partial.activation.expect("earlier activation").groups_total
    );
    assert!(recovered.groups.items.iter().any(|group| {
        group.namespace == quiet_namespace
            && group
                .activation
                .is_some_and(|activation| !activation.crossed)
    }));
    harness
        .start_node(usize::from(primary))
        .expect("restore the failed voter");
    held.store(u64::MAX, Ordering::Release);
    let complete = await_operation(&survivor, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    assert_eq!(
        complete
            .activation
            .expect("activation status")
            .groups_crossed,
        3
    );
    assert!(complete.groups.items.iter().all(|group| {
        group
            .activation
            .is_some_and(|activation| activation.crossed && activation.barrier_op > 0)
    }));
    send(&survivor, &stream, &topic, 1, 0..1).await;
    expect_messages(&survivor, &stream, &topic, 1, 1).await;
    survivor
        .create_topic(&stream, future_topic, &future_options)
        .await
        .expect("create a new group at the published level");
    let future_topic = Identifier::named(future_topic).expect("new topic");
    send(&survivor, &stream, &future_topic, 0, 0..1).await;
    expect_messages(&survivor, &stream, &future_topic, 0, 1).await;
}

#[tokio::test]
async fn given_a_published_activation_when_every_voter_restarts_should_report_completion_to_an_original_retry()
 {
    restart_published_activation(false).await;
}

#[tokio::test]
async fn given_a_published_activation_when_unpublished_wal_tails_are_lost_should_recover_completion()
 {
    restart_published_activation(true).await;
}

async fn restart_published_activation(lose_wal_tails: bool) {
    let mut harness = activation_cluster(|_| true).await;
    let caller = harness.tcp_root_client().await.expect("submitter");
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    let (stream_id, topic_id) = activation_topic_ids(&caller, &stream, &topic).await;
    let (request, first) = submit_activation(&caller).await;
    drop(caller);
    let observer = harness
        .root_client_for_node(1)
        .await
        .expect("status observer");
    let complete = await_operation(&observer, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    let status = complete.activation.expect("activation status");
    assert_eq!((status.groups_total, status.groups_crossed), (3, 3));
    drop(observer);

    if !lose_wal_tails {
        let primary = metadata_primary(&harness, &VOTERS).await;
        let endpoint = harness
            .node(usize::from(primary))
            .tcp_addr()
            .expect("TCP endpoint");
        let client_id = u128::from(request.request_id);
        let mut original = raw_tcp::connect_to(endpoint).await;
        let session = raw_tcp::register_root(&mut original, client_id).await;
        let body = ManageClusterRequest::from(&request).to_bytes();
        let frame =
            raw_tcp::request_header(Operation::ManageCluster, client_id, session, 1, body.len());
        raw_tcp::write_frame(&mut original, &frame, &body).await;
        let mut reply = [0; HEADER_SIZE];
        timeout(MOVE_BUDGET, async {
            loop {
                let available = original
                    .peek(&mut reply)
                    .await
                    .expect("readable reply socket");
                assert_ne!(
                    available, 0,
                    "peer closed without replying to the original retry"
                );
                if available == HEADER_SIZE {
                    break;
                }
                sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .expect("the retry receives a frame");
        assert_eq!(raw_tcp::frame_command(&reply), Command::Reply as u8);
        assert_eq!(raw_tcp::reply_status(&reply), 0);
        drop(original);
    }

    for node in VOTERS {
        harness
            .kill_node(usize::from(node))
            .expect("crash the voter");
    }
    if lose_wal_tails {
        for node in VOTERS {
            let data_path = harness.node(usize::from(node)).data_path();
            for partition in 0..2 {
                let path = data_path.join(format!(
                    "streams/{stream_id}/topics/{topic_id}/partitions/{partition}"
                ));
                drop_unpublished_partition_wal_tail(&path)
                    .expect("cut the message WAL to its published frontier");
                drop_unpublished_partition_command_wal_tail(&path)
                    .expect("cut the command WAL to its published frontier");
            }
        }
    }
    harness.stop_all_at_once().await.expect("stop every voter");
    harness
        .start()
        .await
        .expect("reopen the completed generation");
    let caller = harness.tcp_root_client().await.expect("new session");
    let retry = caller
        .activate_release(&request)
        .await
        .expect("retry without learning completion");
    assert_eq!(retry.operation_id, first.operation_id);
    assert!(retry.existing);
    let restored = await_operation(&caller, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    assert_eq!(
        restored.updated_op, complete.updated_op,
        "the completion was not repeated"
    );
    assert_eq!(restored.activation, Some(status));
    expect_messages(&caller, &stream, &topic, 0, 8).await;
    send(&caller, &stream, &topic, 0, 8..9).await;
    expect_messages(&caller, &stream, &topic, 0, 9).await;
}

async fn activation_topic_ids(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
) -> (u32, u32) {
    let stream_id = client
        .get_stream(stream)
        .await
        .expect("read stream")
        .expect("stream")
        .id;
    let topic_id = client
        .get_topic(stream, topic)
        .await
        .expect("read topic")
        .expect("topic")
        .id;
    (stream_id, topic_id)
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires a pinned previous release and the candidate server"]
async fn given_candidate_source_level_writes_when_the_previous_build_reopens_should_keep_the_acknowledged_history()
 {
    let old = ServerBuild::from_env("OLD");
    let candidate = ServerBuild::from_env("NEW");
    old.assert_distinct(&candidate);
    let mut harness = activation_cluster(|_| true).await;
    for (node, server) in harness.all_servers().iter().enumerate() {
        candidate.assert_running(server, node);
    }
    let writer = harness.tcp_root_client().await.expect("candidate client");
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    let consumer = Consumer::new(Identifier::numeric(7).expect("consumer id"));
    writer
        .store_consumer_offset(&consumer, &stream, &topic, Some(0), 6)
        .await
        .expect("store a candidate offset");
    for index in 0..140 {
        writer
            .create_stream(
                &format!("source-level-checkpoint-{index}"),
                &StreamCreateOptions::default(),
            )
            .await
            .expect("fill the candidate journal");
    }
    let deadline = Instant::now() + MOVE_BUDGET;
    while !harness
        .all_servers()
        .iter()
        .all(|server| server.stdout_contains("forced checkpoint completed"))
    {
        assert!(
            Instant::now() < deadline,
            "all candidates must persist their own checkpoint"
        );
        sleep(POLL_INTERVAL).await;
    }
    harness
        .stop_all_at_once()
        .await
        .expect("stop the candidate cluster");
    for slot in 0..harness.cluster_size() {
        let server = harness.node_mut(slot);
        assert_stopped_cleanly(server);
        assert!(server.data_path().join("metadata/snapshot.bin").is_file());
        old.select(server);
    }
    harness
        .start()
        .await
        .expect("reopen the candidate's source-level writes");
    for (node, server) in harness.all_servers().iter().enumerate() {
        old.assert_running(server, node);
    }
    let reader = harness
        .tcp_root_client()
        .await
        .expect("previous-release client");
    expect_messages(&reader, &stream, &topic, 0, 8).await;
    expect_offset(&reader, &consumer, (&stream, &topic), 0, 6).await;
    assert!(
        reader
            .get_stream(&Identifier::named("source-level-checkpoint-139").expect("tail stream"))
            .await
            .expect("read the tail stream")
            .is_some()
    );
    send(&writer, &stream, &topic, 0, 8..9).await;
    expect_messages(&reader, &stream, &topic, 0, 9).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires a pinned previous release and the candidate server"]
async fn given_an_activated_candidate_checkpoint_when_the_previous_build_reopens_should_refuse_the_snapshot_floor()
 {
    let old = ServerBuild::from_env("OLD");
    let candidate = ServerBuild::from_env("NEW");
    old.assert_distinct(&candidate);
    let mut harness = activation_cluster(|_| true).await;
    for (node, server) in harness.all_servers().iter().enumerate() {
        candidate.assert_running(server, node);
    }
    let writer = harness.tcp_root_client().await.expect("candidate client");
    let (_, first) = submit_activation(&writer).await;
    await_operation(&writer, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    drop(writer);
    harness
        .stop_all_at_once()
        .await
        .expect("stop the activated candidate");
    for slot in 0..harness.cluster_size() {
        let server = harness.node_mut(slot);
        assert_stopped_cleanly(server);
        let data = server.data_path();
        assert!(data.join("metadata/snapshot.bin").is_file());
        let scratch = tempfile::tempdir_in(data.parent().expect("data directory has a parent"))
            .expect("a scratch directory on the same filesystem");
        let original = scratch.path().join("candidate-data");
        fs::rename(&data, &original).expect("isolate the stopped candidate disk");
        copy_stopped_disk(&original, &data);
        old.select(server);
        let refusal = refused_boot(&mut harness, slot);
        fs::rename(&data, scratch.path().join("previous-reader-data"))
            .expect("take the attempted downgrade copy aside");
        fs::rename(&original, &data).expect("restore the original candidate files");
        candidate.select(harness.node_mut(slot));
        assert!(
            refusal.contains(
                "snapshot format version 29 is incompatible with this build, which reads version 25"
            ),
            "the previous reader refused for an unexpected reason: {refusal}"
        );
    }
    harness
        .start()
        .await
        .expect("reopen the untouched candidate disks");
    for (node, server) in harness.all_servers().iter().enumerate() {
        candidate.assert_running(server, node);
    }
    let restored = harness
        .tcp_root_client()
        .await
        .expect("restored candidate client");
    let complete = await_operation(&restored, first.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    assert_eq!(
        complete
            .activation
            .expect("restored activation")
            .groups_crossed,
        3
    );
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    expect_messages(&restored, &stream, &topic, 0, 8).await;
    send(&restored, &stream, &topic, 0, 8..9).await;
    expect_messages(&restored, &stream, &topic, 0, 9).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn given_an_open_readiness_obligation_when_another_disk_takes_the_slot_should_keep_it_until_the_original_disk_returns()
 {
    let responses = Arc::new(Mutex::new(BTreeMap::new()));
    let observed = Arc::clone(&responses);
    let held = Arc::new(AtomicU32::new(0));
    let blocked = Arc::clone(&held);
    let mut harness = activation_cluster(move |frame| {
        let Some((node, readiness)) = readiness_response(frame) else {
            return true;
        };
        observed
            .lock()
            .expect("lock captured readiness")
            .insert(node, readiness);
        blocked.load(Ordering::Acquire) & (1 << node) == 0
    })
    .await;
    let primary = metadata_primary(&harness, &VOTERS).await;
    let replaced = VOTERS
        .into_iter()
        .find(|&node| node != primary)
        .expect("a backup");
    held.store(1 << replaced, Ordering::Release);
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("primary client");
    let (_, operation) = submit_activation(&client).await;
    let original = await_readiness(&responses, replaced, |frame| {
        frame.generation == operation.operation_id
    })
    .await;
    harness
        .kill_node(usize::from(replaced))
        .expect("stop the voter that owes readiness");
    let disk = harness.node(usize::from(replaced)).data_path();
    let aside = disk.with_extension("original");
    fs::rename(&disk, &aside).expect("move the stopped disk aside");
    fs::create_dir(&disk).expect("put an empty disk in its place");
    held.store(0, Ordering::Release);
    let replacement = usize::from(replaced);
    if let Err(error) = harness.start_node(replacement) {
        harness
            .kill_node(replacement)
            .expect("stop any surviving process after the start failure");
        panic!("start the replacement disk: {error}");
    }
    let reader = node_reader(&harness, replacement).await;
    let stats = reader
        .get_stats()
        .await
        .expect("read fresh local stats from the replacement");
    assert_eq!(
        Some(stats.process_id),
        harness.node(replacement).process_id()
    );
    let pending = await_operation(&client, operation.operation_id, |state| {
        state.state == ClusterOperationState::Pending
            && state
                .activation
                .and_then(|status| status.blocker)
                .is_some_and(|blocker| {
                    blocker.node_id.get() == replaced
                        && u128::from(blocker.storage_incarnation) == original.disk
                })
    })
    .await;
    harness
        .kill_node(replacement)
        .expect("stop the voter on the other disk");
    let before_return = await_operation(&client, operation.operation_id, |_| true).await;
    fs::remove_dir_all(&disk).expect("remove the other disk");
    fs::rename(&aside, &disk).expect("return the original disk");
    harness
        .start_node(usize::from(replaced))
        .expect("reopen the original disk");
    let complete = await_operation(&client, operation.operation_id, |state| {
        state.state == ClusterOperationState::Completed
    })
    .await;

    assert_eq!(
        pending
            .activation
            .expect("activation status")
            .groups_crossed,
        0
    );
    assert_eq!(before_return.state, ClusterOperationState::Pending);
    assert_eq!(
        complete
            .activation
            .expect("activation status")
            .groups_crossed,
        3
    );
}

#[cfg(target_os = "linux")]
fn copy_stopped_disk(source: &Path, destination: &Path) {
    fs::create_dir(destination).expect("create the copy");
    for entry in fs::read_dir(source).expect("read the stopped disk") {
        let entry = entry.expect("disk entry");
        let target = destination.join(entry.file_name());
        let kind = entry.file_type().expect("disk entry type");
        if kind.is_dir() {
            copy_stopped_disk(&entry.path(), &target);
        } else {
            assert!(
                kind.is_file(),
                "unexpected disk entry: {}",
                entry.path().display()
            );
            fs::copy(entry.path(), target).expect("copy the file without shared links");
        }
    }
}

async fn activation_cluster(filter: impl Fn(&[u8]) -> bool + Send + Sync + 'static) -> TestHarness {
    let settings = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "256".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            "release-activation-test-secret-0123456789abcdef".to_owned(),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .cluster_nodes(VOTERS.len())
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .filter_peer_frames(filter)
        .build()
        .expect("activation harness");
    harness.start().await.expect("start the voters");
    let client = harness.tcp_root_client().await.expect("root client");
    await_registered_disks(&harness, &client).await;
    create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(2),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    send(&client, &stream, &topic, 0, 0..8).await;
    harness
}

pub(super) async fn await_registered_disks(
    harness: &TestHarness,
    client: &IggyClient,
) -> ClusterMembers {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read members");
        if members.members.items.len() == VOTERS.len()
            && harness.all_servers().iter().all(|server| {
                registered_disks(server, members.revision)
                    .into_iter()
                    .eq(VOTERS)
            })
        {
            return members;
        }
        assert!(
            Instant::now() < deadline,
            "all required votes must have a bound disk"
        );
        sleep(POLL_INTERVAL).await;
    }
}

pub(super) fn registered_disks(server: &ServerHandle, revision: u64) -> BTreeSet<u8> {
    let data = fs::read(server.data_path().join("metadata/journal.wal"))
        .expect("read the new cluster's metadata journal");
    let size_offset = std::mem::offset_of!(GenericHeader, size);
    let op_offset = std::mem::offset_of!(PrepareHeader, op);
    let mut remaining = data.as_slice();
    let mut slots = BTreeSet::new();
    while remaining.len() >= HEADER_SIZE {
        let size = u32::from_ne_bytes(
            remaining[size_offset..size_offset + size_of::<u32>()]
                .try_into()
                .expect("frame size"),
        ) as usize;
        if size < HEADER_SIZE || size > remaining.len() {
            break;
        }
        let (frame, tail) = remaining.split_at(size);
        remaining = tail;
        let op = u64::from_ne_bytes(
            frame[op_offset..op_offset + size_of::<u64>()]
                .try_into()
                .expect("prepare op"),
        );
        if op <= revision
            && let Some(ReportClusterTransitionRequest::BindStaticDisk { slot, .. }) =
                transition(frame)
        {
            slots.insert(slot);
        }
    }
    slots
}

fn transition(frame: &[u8]) -> Option<ReportClusterTransitionRequest> {
    if !is_prepare(frame, Operation::ReportClusterTransition) {
        return None;
    }
    ReportClusterTransitionRequest::decode_from(frame.get(HEADER_SIZE..)?).ok()
}

fn is_prepare(frame: &[u8], operation: Operation) -> bool {
    let command = frame.get(std::mem::offset_of!(GenericHeader, command));
    let frame_operation = frame.get(std::mem::offset_of!(PrepareHeader, operation));
    matches!(command, Some(value) if [Command::Prepare as u8, Command::RepairPrepare as u8].contains(value))
        && frame_operation == Some(&(operation as u8))
}

fn prepare_group(frame: &[u8]) -> Option<u64> {
    let start = std::mem::offset_of!(PrepareHeader, group);
    Some(u64::from_ne_bytes(
        frame
            .get(start..start + size_of::<u64>())?
            .try_into()
            .ok()?,
    ))
}

pub(super) async fn submit_activation(client: &impl Client) -> (ActivateRelease, ClusterMutation) {
    let request_id = ClusterRequestId::generate().expect("activation id");
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let expected_revision = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read members")
            .revision;
        let request = ActivateRelease {
            request_id,
            expected_revision,
            source_level: 1,
            target_level: 2,
        };
        match client.activate_release(&request).await {
            Ok(receipt) => {
                assert!(!receipt.existing);
                return (request, receipt);
            }
            Err(IggyError::ClusterRevisionChanged) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("activation refused: {error}"),
        }
    }
}

pub(super) async fn await_operation(
    client: &IggyClient,
    operation_id: u64,
    ready: impl Fn(&ClusterOperation) -> bool,
) -> ClusterOperation {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await;
        if let Ok(operation) = &operation {
            assert_eq!(operation.kind, ClusterOperationKind::ReleaseActivation);
            if ready(operation) {
                return operation.clone();
            }
        }
        assert!(
            Instant::now() < deadline,
            "activation did not reach the required state: {operation:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn cancel_activation(
    client: &IggyClient,
    operation_id: u64,
) -> Result<ClusterMutation, IggyError> {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let expected_revision = client
            .get_cluster_members_page(&PageQuery::default())
            .await?
            .revision;
        let request = CancelClusterOperation {
            request_id: ClusterRequestId::generate()?,
            expected_revision,
            operation_id,
        };
        match client.cancel_cluster_operation(&request).await {
            Err(IggyError::ClusterRevisionChanged) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            result => return result,
        }
    }
}

async fn successor(harness: &TestHarness, victim: u8) -> (u8, IggyClient) {
    let healthy: Vec<_> = VOTERS.into_iter().filter(|&node| node != victim).collect();
    let primary = metadata_primary(harness, &healthy).await;
    let client = harness
        .root_client_for_node(usize::from(primary))
        .await
        .expect("new primary client");
    (primary, client)
}
