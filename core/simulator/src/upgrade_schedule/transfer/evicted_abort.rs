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

use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::requests::cluster::{WireClusterAction, WireMigrationDecision};
use iggy_common::MigrationOpening;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::migration::{ExportPhase, MIGRATION_HISTORY};
use server_common::sharding::IggyNamespace;

use super::{Delivery, MIGRATION, OPENING_SEED, Transfer, Winner};
use crate::partition_repair_driver_tests::wait_for_install_on;
use crate::storage::SimStorage;
use crate::upgrade_schedule::{Cluster, NODES, SETTLE_STEPS, live_partition_primary, step_until};

#[test]
fn given_an_evicted_abort_when_rebuilding_a_backup_should_repair_without_state_transfer() {
    recover_evicted_abort(BackupDisk::BeforeSeal);
}

#[test]
fn given_an_evicted_abort_when_the_backup_loses_its_files_should_install_the_unseal() {
    recover_evicted_abort(BackupDisk::Lost);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackupDisk {
    BeforeSeal,
    Lost,
}

fn recover_evicted_abort(disk: BackupDisk) {
    let mut world = Transfer::new(0x5EED_0963);
    world.copy();
    let namespace = world.namespace;
    world.source.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let before_seal = if disk == BackupDisk::BeforeSeal {
        let primary = live_partition_primary(&world.source.sim, namespace).expect("primary");
        let backup = (primary + 1) % NODES;
        Some((
            backup,
            world.source.sim.replicas[usize::from(backup)]
                .partition_storage
                .fork(),
        ))
    } else {
        None
    };
    world.seal();
    world.prepare();
    if disk == BackupDisk::BeforeSeal {
        // Keep the durable view unchanged so the old WAL remains a valid
        // repair base. A newer view certificate would require a transfer.
        world.to_source.push_back(Delivery::Abort);
        assert!(world.deliver_source());
        world
            .source
            .await_export(world.export, ExportPhase::Aborted);
    } else {
        world.decide(Winner::Abort);
    }
    let source = &mut world.source;
    let operation = source.operation(world.export);
    let (&key, group) = operation
        .export()
        .expect("export")
        .groups
        .first_key_value()
        .expect("group");
    let seal = group.seal.expect("seal");
    let unseal_op = group.unsealed_op.expect("unseal");
    let verifier = MigrationOpening::verification_key(&OPENING_SEED).expect("verifier");
    let mut last = world.export;
    for generation in 2..=MIGRATION_HISTORY as u64 + 1 {
        last = source.begin_transfer(&WireClusterAction::BeginMigration {
            verifier: Some(verifier.into()),
            migration_id: MIGRATION + u128::from(generation),
            generation,
            target_cluster: operation.peer_cluster,
        });
        let request = source.request_id();
        source
            .manage(
                request,
                &WireClusterAction::DecideMigration {
                    proof: None,
                    operation_id: last,
                    decision: WireMigrationDecision::Abort,
                },
                "abort",
            )
            .expect("later abort");
        source.await_export(last, ExportPhase::Aborted);
    }
    let primary = live_partition_primary(&source.sim, namespace).expect("primary");
    let backup = (primary + 1) % NODES;
    let index = usize::from(backup);
    assert!(
        step_until(&mut source.sim, SETTLE_STEPS, |sim| {
            sim.replicas[index].shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|state| {
                    let migration = &state.cluster.migration;
                    migration.operation(world.export).is_none()
                        && !migration.issued_seal(world.export, key)
                        && !migration.issued_unseal(world.export, key)
                })
        }),
        "all participants acknowledged the evicted abort"
    );
    rebuild_after_abort(source, namespace, backup, before_seal, unseal_op);
    let shard = source.sim.replicas[index].partition_shard(namespace);
    let partition = shard
        .plane
        .partitions()
        .peek_by_ns(&namespace)
        .expect("recovered backup");
    assert!(!partition.requires_state_transfer());
    assert!(partition.migration_seal().is_none());
    assert_eq!(
        partition.migration_unsealed().expect("unseal").operation_id,
        last
    );
    if disk == BackupDisk::BeforeSeal {
        assert_eq!(source.sim.transfer_history.partition(namespace, backup), []);
        let journal = &partition.log.journal().inner;
        assert!(journal.repair_entry(seal.op).is_some());
        assert!(journal.repair_entry(unseal_op).is_some());
    }
}

fn rebuild_after_abort(
    source: &mut Cluster,
    namespace: IggyNamespace,
    backup: u8,
    before_seal: Option<(u8, SimStorage)>,
    unseal_op: u64,
) {
    source.sim.replica_crash(backup);
    if let Some((node, storage)) = before_seal {
        assert_eq!(node, backup);
        let index = usize::from(backup);
        source.sim.replicas[index].partition_storage = storage;
        source.sim.replica_restart(backup);
        assert!(
            step_until(&mut source.sim, SETTLE_STEPS, |sim| {
                let shard = sim.replicas[index].partition_shard(namespace);
                let Some(partition) = shard.plane.partitions().get_by_ns(&namespace) else {
                    return false;
                };
                assert!(
                    partition.transfer().is_none(),
                    "repair escalated to a transfer"
                );
                partition.repair().is_some()
            }),
            "backup never requested a repair"
        );
    } else {
        source
            .sim
            .replica_restart_losing_partitions(backup, &[namespace]);
        let installed = wait_for_install_on(&mut source.sim, namespace, backup);
        assert!(installed.applied_op.is_some_and(|op| op >= unseal_op));
    }
    source.await_caught_up(&[], SETTLE_STEPS).unwrap();
}
