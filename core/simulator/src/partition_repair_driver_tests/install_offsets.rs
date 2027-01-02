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

use iggy_binary_protocol::{
    AckLevel, KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, Operation,
};
use iggy_common::{ConsumerKind, Durability, PollingStrategy};
use message_bus::AUTO_COMMIT_CLIENT_ID;
use partitions::{PollingArgs, PollingConsumer};

use super::transfer::grant_primary;
use super::*;
use crate::stale_prepare_commit_tests::{poll_once, primary_of};

const SECOND_CLIENT_ID: u128 = 2;

fn persisted_cluster(
    seed: u64,
    namespace: IggyNamespace,
    evicted_ring_capacity: usize,
) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        segment_size: IggyByteSize::from(256 * 1024u64),
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = evicted_ring_capacity;
    config.partition.repair_memory_bytes_max = IggyByteSize::from(1u64);
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(seed, CLUSTER_REPLICAS),
        true,
        config,
    );
    sim.set_partition_durability(namespace, Durability::Persisted);
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..CLUSTER_REPLICAS)
                .all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica opened its partition"
    );
    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    tests::join_disconnect_group(&mut sim, &client);
    sim.discover_partition_contexts(&client);
    (sim, client)
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end offset delete, install, and power-loss scenario"
)]
fn run_deleted_offset_install_power_loss(with_group_offset: bool) {
    const CONSUMER_ID: u32 = 1;
    const GROUP_ID: u32 = 0;
    let namespace = IggyNamespace::new(0, 0, 0);
    let seed = if with_group_offset {
        0x5EED_1636
    } else {
        0x5EED_1635
    };
    let (mut sim, client) = persisted_cluster(seed, namespace, 1);
    for idx in 0..3u8 {
        let _: Acknowledged = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(vec![idx; 64]),
            None,
        );
    }
    let store_req =
        client.store_consumer_offset(namespace, KIND_CONSUMER, CONSUMER_ID, 2, AckLevel::Quorum);
    let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, store_req);
    assert_eq!(reply.header().status, 0);
    let checkpoint_target = reply.header().op;
    assert!(
        step_until_true(&mut sim, 60_000, |sim| {
            (0..CLUSTER_REPLICAS).all(|replica| {
                partition_copy(sim, replica, namespace).simulated_checkpoint_op()
                    >= checkpoint_target
            })
        }),
        "replicas did not checkpoint stored offset"
    );
    let del_req =
        client.delete_consumer_offset(namespace, KIND_CONSUMER, CONSUMER_ID, AckLevel::Quorum);
    let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, del_req);
    assert_eq!(reply.header().status, 0);
    let delete_op = reply.header().op;
    assert!(step_until_committed(
        &mut sim,
        LAGGING,
        namespace,
        delete_op,
        SETUP_TOTAL_STEPS
    ));
    assert!((0..CLUSTER_REPLICAS).all(|replica| {
        partition_copy(&sim, replica, namespace)
            .durable_consumer_offset_count(ConsumerKind::Consumer)
            == 0
    }));
    for peer in 0..LAGGING {
        *sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) -=
            Command::Prepare | Command::Commit;
    }
    if with_group_offset {
        let group_req = client.store_consumer_offset(
            namespace,
            KIND_CONSUMER_GROUP,
            GROUP_ID,
            1,
            AckLevel::Quorum,
        );
        let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, group_req);
        assert_eq!(reply.header().status, 0);
    }
    let big = Bytes::from(vec![b'x'; 256 * 1024]);
    let mut head = delete_op;
    for _ in 0..8 {
        head = send_one(&mut sim, &client, namespace, big.clone(), None).op;
    }
    assert!(step_until_true(&mut sim, 10_000, |sim| {
        partition_copy(sim, 0, namespace)
            .log
            .journal()
            .inner
            .evicted_through()
            > delete_op
    }));
    sim.network.heal();
    assert!(
        step_until_true(&mut sim, 40_000, |sim| {
            sim.transfer_history
                .partition(namespace, LAGGING)
                .iter()
                .any(|record| matches!(record.install, Some(InstallResult::Installed)))
                && group_state(sim, LAGGING, namespace).2 >= head
        }),
        "lagging replica did not finish state transfer install: r2={:?} history={:?}",
        group_state(&sim, LAGGING, namespace),
        sim.transfer_history.partition(namespace, LAGGING)
    );
    for _ in 0..200 {
        sim.step();
    }
    sim.replica_crash(LAGGING);
    sim.replica_restart(LAGGING);
    assert!(step_until_committed(
        &mut sim, LAGGING, namespace, head, 10_000
    ));
    for replica in 0..CLUSTER_REPLICAS {
        assert_eq!(
            partition_copy(&sim, replica, namespace)
                .durable_consumer_offset_count(ConsumerKind::Consumer),
            0,
            "deleted consumer offset returned on replica {replica} after install and power loss"
        );
    }
    make_primary(&mut sim, namespace, LAGGING);
    let consumer = PollingConsumer::Consumer(CONSUMER_ID as usize, 0);
    let args = PollingArgs::new(PollingStrategy::next(), 1, false);
    let polled = poll_once(&mut sim, LAGGING, namespace, consumer, &args).unwrap();
    assert_eq!(polled.first().map(|(offset, _)| *offset), Some(0));
}

fn make_primary(sim: &mut Simulator, namespace: IggyNamespace, target: u8) {
    for _ in 0..10 {
        let (status, view, ..) = group_state(sim, target, namespace);
        if status == Status::Normal
            && primary_of(sim, target, namespace, view) == target
            && partition_copy(sim, target, namespace)
                .consensus()
                .applied_view_start()
        {
            return;
        }
        if let Some(source) = sim.primary_index(namespace)
            && source != target
        {
            grant_primary(sim, namespace, target);
        }
        if step_until_true(sim, 2_000, |sim| {
            let (status, view, ..) = group_state(sim, target, namespace);
            status == Status::Normal
                && primary_of(sim, target, namespace, view) == target
                && partition_copy(sim, target, namespace)
                    .consensus()
                    .applied_view_start()
        }) {
            return;
        }
    }
    panic!("replica {target} never became primary");
}

#[test]
fn given_deleted_consumer_offset_when_install_and_power_loss_occur_should_stay_deleted() {
    run_deleted_offset_install_power_loss(false);
}

#[test]
fn given_deleted_consumer_offset_with_group_offset_when_install_and_power_loss_occur_should_stay_deleted()
 {
    run_deleted_offset_install_power_loss(true);
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end missed delete, crash replay, and transfer scenario"
)]
fn run_missed_offset_delete_transfer(restart_primary_without_write: bool) {
    let namespace = IggyNamespace::new(0, 0, 0);
    let seed = if restart_primary_without_write {
        0x5EED_1673
    } else {
        0x5EED_1672
    };
    let mut config = FileBackedConfig::default();
    config.partition.checkpoint_idle_delay = IggyDuration::new(Duration::from_secs(1));
    config.partition.checkpoint_max_delay = IggyDuration::new(Duration::from_secs(2));
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        [CLIENT_ID, SECOND_CLIENT_ID].into_iter(),
        PacketSimulatorOptions {
            node_count: CLUSTER_REPLICAS,
            client_count: 2,
            seed,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
        false,
        config,
    );
    sim.init_partition(namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
    }));
    let client = SimClient::new(CLIENT_ID);
    let client2 = SimClient::new(SECOND_CLIENT_ID);
    sim.register_client_with_primary(&client);
    sim.register_client_with_primary(&client2);

    let g0 = client.store_consumer_offset(namespace, KIND_EXTERNAL_GROUP, 0, 1, AckLevel::Quorum);
    let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, g0);
    assert_eq!(reply.header().status, 0);
    let g0_op = reply.header().op;
    assert!(step_until_true(&mut sim, 60_000, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| {
            partition_copy(sim, replica, namespace).simulated_checkpoint_op() >= g0_op
        })
    }));

    let g1 = client.store_consumer_offset(namespace, KIND_EXTERNAL_GROUP, 1, 2, AckLevel::Quorum);
    assert_eq!(
        tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, g1)
            .header()
            .status,
        0
    );
    let del_g1 = client.delete_consumer_offset(namespace, KIND_EXTERNAL_GROUP, 1, AckLevel::Quorum);
    let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, del_g1);
    assert_eq!(reply.header().status, 0);
    assert!(step_until_committed(
        &mut sim,
        LAGGING,
        namespace,
        reply.header().op,
        SETUP_TOTAL_STEPS
    ));

    for peer in 0..LAGGING {
        *sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) -=
            Command::Prepare | Command::Commit;
    }
    let del_g0 = client.delete_consumer_offset(namespace, KIND_EXTERNAL_GROUP, 0, AckLevel::Quorum);
    let del_reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, del_g0);
    assert_eq!(del_reply.header().status, 0);
    // Submit one more partition op that does not touch offsets so the donor's
    // WAL checkpoint advances past `del_g0` and drops it from repair history.
    let head_on_donor = submit_roll_segment_op(&mut sim, namespace, 1, del_reply.header().op);
    assert!(step_until_committed(
        &mut sim,
        1,
        namespace,
        head_on_donor,
        SETUP_TOTAL_STEPS
    ));

    sim.replica_kill(1);
    sim.replica_restart(1);
    assert!(
        step_until_true(&mut sim, 60_000, |sim| {
            partition_copy(sim, 1, namespace).simulated_checkpoint_op() >= head_on_donor
        }),
        "donor never checkpointed past {head_on_donor}: state={:?} cp={}",
        group_state(&sim, 1, namespace),
        partition_copy(&sim, 1, namespace).simulated_checkpoint_op()
    );
    sim.replica_kill(1);
    sim.replica_restart(1);
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            let (status, _, commit, ..) = group_state(sim, 1, namespace);
            status == Status::Normal && commit >= head_on_donor
        }),
        "donor never returned to Normal after second restart: {:?}",
        group_state(&sim, 1, namespace)
    );

    sim.replica_kill(0);
    sim.network.heal();
    assert!(
        step_until_true(&mut sim, 60_000, |sim| {
            let (status, view, commit, ..) = group_state(sim, 1, namespace);
            status == Status::Normal
                && primary_of(sim, 1, namespace, view) == 1
                && commit >= head_on_donor
                && group_state(sim, LAGGING, namespace).2 >= head_on_donor
        }),
        "lagging replica refused transfer from restarted donor: r1={:?} r2={:?} history={:?}",
        group_state(&sim, 1, namespace),
        group_state(&sim, LAGGING, namespace),
        sim.transfer_history.partition(namespace, LAGGING)
    );

    if restart_primary_without_write {
        sim.replica_restart(0);
        assert!(
            step_until_true(&mut sim, 40_000, |sim| {
                group_state(sim, 0, namespace).0 == Status::Normal
                    && group_state(sim, 0, namespace).2 >= head_on_donor
                    && partition_copy(sim, 0, namespace)
                        .durable_consumer_offset_count(ConsumerKind::ExternalGroup)
                        == 0
                    && group_state(sim, LAGGING, namespace).2 >= head_on_donor
                    && partition_copy(sim, LAGGING, namespace)
                        .durable_consumer_offset_count(ConsumerKind::ExternalGroup)
                        == 0
            }),
            "restarted replica 0 did not converge without a new store: r0={:?} r2={:?}",
            group_state(&sim, 0, namespace),
            group_state(&sim, LAGGING, namespace)
        );
    } else {
        assert!(step_until_true(&mut sim, 10_000, |sim| {
            partition_copy(sim, 1, namespace)
                .consensus()
                .applied_view_start()
        }));
        let g2 =
            client.store_consumer_offset(namespace, KIND_EXTERNAL_GROUP, 2, 5, AckLevel::Quorum);
        let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 1, g2);
        assert_eq!(reply.header().status, 0);
        assert!(step_until_committed(
            &mut sim,
            LAGGING,
            namespace,
            reply.header().op,
            10_000
        ));
    }
}

#[test]
fn given_donor_replayed_earlier_offset_delete_when_lagging_replica_transfers_should_catch_up_and_commit()
 {
    run_missed_offset_delete_transfer(false);
}

#[test]
fn given_donor_replayed_earlier_offset_delete_when_primary_restarts_idle_should_still_catch_up() {
    run_missed_offset_delete_transfer(true);
}

fn submit_roll_segment_request(sim: &Simulator, namespace: IggyNamespace, request_num: u64) {
    let shard = sim.replicas[0].partition_shard(namespace);
    let incarnation = shard
        .plane
        .partitions()
        .with_partition(&namespace, partitions::IggyPartition::created_revision)
        .expect("primary hosts partition");
    let header_size = std::mem::size_of::<iggy_binary_protocol::RoutedRequestHeader>();
    let request = Message::<iggy_binary_protocol::RoutedRequestHeader>::new(header_size)
        .transmute_header(
            |_, header: &mut iggy_binary_protocol::RoutedRequestHeader| {
                *header = iggy_binary_protocol::RoutedRequestHeader {
                    command: Command::Request,
                    operation: Operation::RollSegment,
                    size: u32::try_from(header_size).expect("header fits"),
                    client: AUTO_COMMIT_CLIENT_ID,
                    session: 1,
                    request: request_num,
                    group: namespace.inner(),
                    partition_incarnation: incarnation,
                    minimum_metadata_op: 0,
                    metadata_watermark: 0,
                    ..Default::default()
                };
            },
        );
    let _ticket = shard
        .partition_submit(namespace, request)
        .expect("primary accepts roll");
}

fn submit_roll_segment_op(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    request_num: u64,
    prev_op: u64,
) -> u64 {
    submit_roll_segment_request(sim, namespace, request_num);
    assert!(step_until_true(sim, 10_000, |sim| {
        group_state(sim, 0, namespace).2 > prev_op
    }));
    group_state(sim, 0, namespace).2
}

fn roll_segment_on_primary(sim: &mut Simulator, namespace: IggyNamespace, request_num: u64) {
    submit_roll_segment_request(sim, namespace, request_num);
    assert!(step_until_true(sim, 10_000, |sim| {
        (0..CLUSTER_REPLICAS)
            .all(|replica| partition_copy(sim, replica, namespace).log.segments().len() >= 2)
    }));
}

#[test]
fn given_sealed_deleted_segment_before_transfer_when_receiver_installs_should_trim_deleted_messages()
 {
    const CONSUMER_ID: u32 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 1;
    let (mut sim, client) = file_cluster(0x5EED_1625, CLUSTER_REPLICAS, namespace, true, config);
    tests::join_disconnect_group(&mut sim, &client);
    sim.discover_partition_contexts(&client);

    for idx in 0..3u8 {
        let _: Acknowledged = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(vec![b'a' + idx; 32]),
            None,
        );
    }
    roll_segment_on_primary(&mut sim, namespace, 1);

    let store0 =
        client.store_consumer_offset(namespace, KIND_CONSUMER, CONSUMER_ID, 0, AckLevel::Quorum);
    assert_eq!(
        tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, store0)
            .header()
            .status,
        0
    );
    let delete_req = client.delete_segments("test-stream", "test-topic", 0, 1);
    let del_reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, delete_req);
    assert_eq!(del_reply.header().status, 0);

    sim.replica_crash(LAGGING);
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    assert!(step_until_true(&mut sim, 20_000, |sim| {
        sim.transfer_history
            .partition(namespace, LAGGING)
            .iter()
            .any(|record| matches!(record.install, Some(InstallResult::Installed)))
    }));

    let store2 =
        client.store_consumer_offset(namespace, KIND_CONSUMER, CONSUMER_ID, 2, AckLevel::Quorum);
    let store2_reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, store2);
    assert_eq!(store2_reply.header().status, 0);
    assert!(step_until_committed(
        &mut sim,
        LAGGING,
        namespace,
        store2_reply.header().op,
        10_000
    ));

    for replica in 0..CLUSTER_REPLICAS {
        let shard = sim.replicas[usize::from(replica)].partition_shard(namespace);
        let revision = partition_copy(&sim, replica, namespace).created_revision();
        shard.request_truncate_partition(namespace, revision, 2);
    }
    for _ in 0..1_000 {
        sim.step();
    }

    for idx in 0..3u8 {
        let _: Acknowledged = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(vec![b'x' + idx; 32]),
            None,
        );
    }
    let head = group_state(&sim, 0, namespace).2;
    assert!(step_until_committed(
        &mut sim, LAGGING, namespace, head, 10_000
    ));

    let first_offsets: Vec<Option<u64>> = (0..CLUSTER_REPLICAS)
        .map(|replica| {
            partition_copy(&sim, replica, namespace)
                .log
                .segments()
                .first()
                .map(|seg| seg.start_offset)
        })
        .collect();
    assert_eq!(
        first_offsets,
        vec![Some(3), Some(3), Some(3)],
        "receiver kept deleted sealed segment open and failed to trim it"
    );

    grant_primary(&sim, namespace, LAGGING);
    assert!(step_until_true(&mut sim, 10_000, |sim| {
        let (status, view, ..) = group_state(sim, LAGGING, namespace);
        status == Status::Normal
            && primary_of(sim, LAGGING, namespace, view) == LAGGING
            && partition_copy(sim, LAGGING, namespace)
                .consensus()
                .applied_view_start()
    }));
    let consumer = PollingConsumer::Consumer(CONSUMER_ID as usize, 0);
    let args = PollingArgs::new(PollingStrategy::offset(0), 10, false);
    let polled = poll_once(&mut sim, LAGGING, namespace, consumer, &args).unwrap();
    let offsets: Vec<u64> = polled.into_iter().map(|(offset, _)| offset).collect();
    assert_eq!(offsets, vec![3, 4, 5]);
}
