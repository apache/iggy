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
use crate::MetadataSubmit;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::{IggyError, StorageIncarnation};
use message_bus::replica::auth::{HeartbeatTimings, IDENTITY_LEN, ReplicaAuth};
use message_bus::replica::handshake::ReplicaHandshakeCtx;
use metadata::stm::activation::{ActivationBinding, ActivationGroupKey, ActivationRole};
use metadata::stm::migration::{
    ExportPhase, ExportRecord, FrozenGroup, FrozenMetadata, MigrationOperation, MigrationRequest,
    MigrationRole,
};
use partitions::migration_seal::{MIGRATION_SEAL, MIGRATION_UNSEAL};
use partitions::state_machine::{CommandKind, MACHINE_COMMAND_HEADER_SIZE};

const EXPORT: u64 = 40;

#[compio::test]
async fn given_a_seal_outside_the_frozen_inventory_when_a_backup_replicates_it_should_stay_writable()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let frozen = IggyNamespace::new(0, 0, 0);
    let outside = IggyNamespace::new(0, 0, 1);
    let sealed = seal_prepare(&bus, frozen, EXPORT).await;
    let stale = seal_prepare(&bus, frozen, EXPORT - 1).await;
    let unfrozen = seal_prepare(&bus, outside, EXPORT).await;
    let header = sealed.header();
    let group = ActivationGroupKey {
        namespace: header.group,
        incarnation: header.partition_incarnation,
        configuration_epoch: header.configuration_epoch,
    };
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        inner.cluster.migration.seed_active(sealing_export(group));
    });
    for namespace in [frozen, outside] {
        let mut backup = repairing_backup(&bus, namespace, 0, 0);
        backup.set_repair(None);
        backup
            .register_builtin_state_machines()
            .expect("register machines");
        let _index = owner.plane.partitions().insert(namespace, backup);
    }

    for (namespace, prepare, case) in [
        (outside, unfrozen, "a partition the export did not freeze"),
        (frozen, stale, "an export of another generation"),
    ] {
        owner.on_replicate(prepare).await;
        commit_through(&owner, namespace, 1).await;
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(
            partition.log.journal().inner.repair_entry(1).is_none(),
            "{case} journals nothing"
        );
        assert!(
            partition.migration_seal().is_none(),
            "{case} stays writable"
        );
    }

    owner.on_replicate(sealed).await;
    commit_through(&owner, frozen, 1).await;
    let partition = owner.plane.partitions().get_by_ns(&frozen).unwrap();
    assert_eq!(
        partition
            .migration_seal()
            .map(|seal| seal.target.operation_id),
        Some(EXPORT)
    );
}

#[compio::test]
async fn given_an_evicted_abort_when_repairing_should_commit_the_seal_and_unseal() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |_| {});
    let mut backup = repairing_backup(&bus, namespace, 0, 2);
    backup
        .register_builtin_state_machines()
        .expect("backup machines");
    let _index = owner.plane.partitions().insert(namespace, backup);
    let (mut origin, _) = journaling_primary(&bus, namespace, 0, 1).await;
    origin
        .register_builtin_state_machines()
        .expect("primary machines");
    for (op, kind) in [(1, MIGRATION_SEAL), (2, MIGRATION_UNSEAL)] {
        let prepare = migration_prepare(&mut origin, kind, EXPORT, op).await;
        owner
            .on_repair_prepare(as_repair_prepare(prepare.deep_copy()))
            .await;
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).expect("backup");
        partition.commit_journal(partitions.config()).await;
        assert_eq!(partition.consensus().commit_min(), op);
        assert_eq!(
            partition
                .log
                .journal()
                .inner
                .repair_entry(op)
                .expect("repaired")
                .as_slice(),
            prepare.as_slice()
        );
        if kind == MIGRATION_SEAL {
            assert_eq!(
                partition
                    .migration_seal()
                    .expect("sealed")
                    .target
                    .operation_id,
                EXPORT
            );
        } else {
            assert!(partition.migration_seal().is_none());
            assert_eq!(
                partition
                    .migration_unsealed()
                    .expect("unsealed")
                    .operation_id,
                EXPORT
            );
        }
    }
}

#[compio::test]
async fn given_a_disk_replaced_after_an_aborted_export_when_ticking_should_report_the_unseal_ack() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut origin, _) = journaling_primary(&bus, namespace, 0, 1).await;
    origin
        .register_builtin_state_machines()
        .expect("primary machines");
    let seal = migration_prepare(&mut origin, MIGRATION_SEAL, EXPORT, 1).await;
    let unseal = migration_prepare(&mut origin, MIGRATION_UNSEAL, EXPORT, 2).await;
    let header = seal.header();
    let group = ActivationGroupKey {
        namespace: header.group,
        incarnation: header.partition_incarnation,
        configuration_epoch: header.configuration_epoch,
    };
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        let mut operation = sealing_export(group);
        let MigrationRole::Export(export) = &mut operation.role else {
            panic!("export")
        };
        export.phase = ExportPhase::Aborted;
        inner.cluster.migration.seed_active(operation);
    });
    let mut backup = repairing_backup(&bus, namespace, 0, 2);
    backup
        .register_builtin_state_machines()
        .expect("backup machines");
    let _index = owner.plane.partitions().insert(namespace, backup);
    for prepare in [seal, unseal] {
        owner.on_repair_prepare(as_repair_prepare(prepare)).await;
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).expect("backup");
        partition.commit_journal(partitions.config()).await;
    }
    let unsealed = owner
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("backup")
        .migration_unsealed()
        .expect("unsealed");
    assert_eq!(unsealed.operation_id, EXPORT);

    // Release activation reads the disk only over authenticated replica links.
    bus.set_replica_handshake_ctx(ReplicaHandshakeCtx {
        binary_identity: [0; IDENTITY_LEN],
        compatible_releases: Rc::default(),
        cluster_id: 1,
        self_id: owner.partition_consensus.self_replica_id,
        replica_count: 3,
        heartbeat: HeartbeatTimings::default(),
        auth: Some(Rc::new(ReplicaAuth::new(b"cluster secret"))),
        tls: None,
    });
    // No participant froze this disk: the node replaced the one its slot froze.
    bus.set_release_activation_disk(StorageIncarnation::from(0xD15C));
    while owner.inbox.try_recv().is_ok() {}

    owner.tick_migration_seal_partitions().await;

    let reports: Vec<ReportClusterTransitionRequest> =
        std::iter::from_fn(|| owner.inbox.try_recv().ok())
            .filter_map(|frame| {
                if let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(
                    MetadataSubmit::ReportClusterTransition(report),
                )) = frame
                {
                    Some(report)
                } else {
                    None
                }
            })
            .collect();
    assert_eq!(
        reports,
        vec![ReportClusterTransitionRequest::MigrationUnsealed {
            operation_id: EXPORT,
            namespace: group.namespace,
            incarnation: group.incarnation,
            configuration_epoch: group.configuration_epoch,
            node: owner.partition_consensus.self_replica_id,
            unseal_op: unsealed.op,
        }]
    );
}

#[compio::test]
async fn given_no_export_record_when_receiving_a_seal_should_require_committed_repair() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |_| {});
    let mut backup = repairing_backup(&bus, namespace, 0, 1);
    backup
        .register_builtin_state_machines()
        .expect("backup machines");
    let _index = owner.plane.partitions().insert(namespace, backup);
    let seal = seal_prepare(&bus, namespace, EXPORT).await;
    owner.on_replicate(seal.deep_copy()).await;
    let wrong_epoch = seal
        .deep_copy()
        .transmute_header(|old, new: &mut PrepareHeader| {
            *new = old;
            new.configuration_epoch += 1;
            new.checksum = new.identity_checksum();
        });
    owner
        .on_repair_prepare(as_repair_prepare(wrong_epoch))
        .await;
    let mut corrupt = seal.deep_copy();
    corrupt.as_mut_slice()[HEADER_SIZE + MACHINE_COMMAND_HEADER_SIZE] ^= 1;
    owner.on_repair_prepare(as_repair_prepare(corrupt)).await;
    let partition = owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .expect("backup");
    assert!(partition.log.journal().inner.repair_entry(1).is_none());
    partition.repair_mut().expect("repair").commit_to_op = 0;
    owner.on_repair_prepare(as_repair_prepare(seal)).await;
    let partition = owner
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("backup");
    assert!(partition.log.journal().inner.repair_entry(1).is_none());
}

#[compio::test]
async fn given_a_seal_command_when_admitting_should_require_the_frozen_generation_and_its_issue() {
    const INCARNATION: u64 = 1;
    const EPOCH: u64 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        inner
            .cluster
            .migration
            .seed_active(sealing_export(ActivationGroupKey {
                namespace: namespace.inner(),
                incarnation: INCARNATION,
                configuration_epoch: EPOCH,
            }));
    });
    let admits = |kind: CommandKind, incarnation: u64, header_epoch: u64, named_epoch: u64| {
        let body = seal_command(kind, EXPORT, namespace.inner(), incarnation, named_epoch);
        owner.admits_partition_activation(
            Operation::StateMachineCommand,
            namespace.inner(),
            incarnation,
            Some(header_epoch),
            &body,
        )
    };

    assert!(admits(MIGRATION_SEAL, INCARNATION, EPOCH, EPOCH));
    assert!(
        !admits(MIGRATION_SEAL, INCARNATION + 1, EPOCH, EPOCH),
        "a later incarnation of the partition"
    );
    assert!(
        !admits(MIGRATION_SEAL, INCARNATION, EPOCH + 1, EPOCH + 1),
        "a configuration the export did not freeze"
    );
    assert!(
        !admits(MIGRATION_SEAL, INCARNATION, EPOCH + 1, EPOCH),
        "a prepare of another configuration"
    );
    assert!(
        !admits(MIGRATION_UNSEAL, INCARNATION, EPOCH, EPOCH),
        "an unseal before any abort"
    );
}

/// Commit `namespace` through `op` on its backup.
async fn commit_through(owner: &IoTestShard, namespace: IggyNamespace, op: u64) {
    let partitions = owner.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.consensus().advance_commit_max(op);
    partition.commit_journal(partitions.config()).await;
}

/// The first prepare of the primary of [`REPAIR_VIEW`] for `namespace`, a
/// seal of its current generation for export `operation_id`.
async fn seal_prepare(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    operation_id: u64,
) -> Message<PrepareHeader> {
    let (mut origin, _) = journaling_primary(bus, namespace, 0, 1).await;
    origin
        .register_builtin_state_machines()
        .expect("register machines");
    migration_prepare(&mut origin, MIGRATION_SEAL, operation_id, 1).await
}

async fn migration_prepare(
    origin: &mut IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    kind: CommandKind,
    operation_id: u64,
    op: u64,
) -> Message<PrepareHeader> {
    let body = seal_command(
        kind,
        operation_id,
        origin.consensus().group(),
        origin.created_revision(),
        origin.consensus().configuration_epoch(),
    );
    let request = origin
        .command_request(kind, &body[MACHINE_COMMAND_HEADER_SIZE..], op)
        .expect("migration request");
    Box::pin(origin.on_request(request, None)).await;
    let frozen = origin
        .log
        .journal()
        .inner
        .repair_entry(op)
        .expect("primary prepare");
    let mut prepare = Message::<PrepareHeader>::new(frozen.len());
    prepare.as_mut_slice().copy_from_slice(frozen.as_slice());
    prepare
}

/// The prepare body of a seal or unseal command naming one generation.
fn seal_command(
    kind: CommandKind,
    operation_id: u64,
    namespace: u64,
    incarnation: u64,
    configuration_epoch: u64,
) -> Vec<u8> {
    let mut body = vec![0; MACHINE_COMMAND_HEADER_SIZE];
    body[..size_of::<u16>()].copy_from_slice(&kind.0.to_le_bytes());
    for word in [operation_id, namespace, incarnation, configuration_epoch] {
        body.extend_from_slice(&word.to_le_bytes());
    }
    body
}

/// Export [`EXPORT`], which froze only `group` and asked it to seal.
fn sealing_export(group: ActivationGroupKey) -> MigrationOperation {
    let participants: Vec<ActivationBinding> = (0..3)
        .map(|slot| ActivationBinding {
            slot,
            disk: StorageIncarnation::from(u128::from(slot) + 1),
            role: ActivationRole::Voter,
        })
        .collect();
    MigrationOperation {
        operation_id: EXPORT,
        migration_id: 0x11,
        generation: 2,
        peer_cluster: 0x33,
        request: MigrationRequest {
            request_id: 1,
            expected_revision: EXPORT - 1,
        },
        subject_node: 0,
        created_at_us: 0,
        updated_op: EXPORT + 1,
        role: MigrationRole::Export(ExportRecord {
            deadline_us: None,
            verifier: None,
            proof: None,
            phase: ExportPhase::Sealing,
            catalog_revision: EXPORT - 1,
            metadata: FrozenMetadata {
                configuration_epoch: 1,
                voters: participants.clone(),
            },
            groups: BTreeMap::from([(
                group,
                FrozenGroup {
                    participants,
                    seal: None,
                    sealed_slots: 0,
                    producer_slots: 0,
                    range_conflict_slots: 0,
                    range_conflicts: BTreeMap::new(),
                    unsealed_op: None,
                    unsealed_slots: 0,
                },
            )]),
            sealed_groups: 0,
            unsealed_groups: 0,
            unseal_acked_groups: 0,
            seal_request: Some(MigrationRequest {
                request_id: 2,
                expected_revision: EXPORT,
            }),
            final_manifest: None,
            decision: None,
        }),
    }
}

#[compio::test]
async fn given_an_abort_when_a_late_seal_arrives_should_admit_only_repairs() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let group = ActivationGroupKey {
        namespace: IggyNamespace::new(0, 0, 0).inner(),
        incarnation: 1,
        configuration_epoch: 3,
    };
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        let mut operation = sealing_export(group);
        let MigrationRole::Export(export) = &mut operation.role else {
            panic!("export")
        };
        export.phase = ExportPhase::Aborting;
        inner.cluster.migration.seed_active(operation);
    });
    let body = seal_command(
        MIGRATION_SEAL,
        EXPORT,
        group.namespace,
        group.incarnation,
        group.configuration_epoch,
    );
    let admits = |epoch| {
        owner.admits_partition_activation(
            Operation::StateMachineCommand,
            group.namespace,
            group.incarnation,
            epoch,
            &body,
        )
    };
    assert!(!admits(None));
    assert!(admits(Some(group.configuration_epoch)));
}

#[compio::test]
async fn given_an_uncached_route_when_looking_up_a_migration_receipt_should_route_by_hash() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |_| {});
    let with_incarnation = |request: Message<RoutedRequestHeader>| {
        request.transmute_header(|mut header, next: &mut RoutedRequestHeader| {
            header.partition_incarnation = 1;
            *next = header;
        })
    };
    let committed = with_incarnation(send_request(namespace, 7));
    {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).expect("partition");
        partition.set_created_revision(1);
        Box::pin(partition.on_request(committed.deep_copy(), None)).await;
    }
    commit_through(&owner, namespace, 1).await;
    let _ = owner.shards_table.remove(&namespace);
    assert!(owner.shards_table.shard_for(namespace).is_none());

    let run = |request| async {
        let lookup = owner.migration_receipt(request, None, Duration::from_secs(1));
        let serve = async {
            let frame = owner.inbox.recv().await.expect("receipt frame");
            let ShardFrame::Lifecycle(LifecycleFrame::MigrationReceipt(receipt)) = frame else {
                panic!("expected MigrationReceipt frame");
            };
            let answer = owner
                .on_migration_receipt(receipt.request, receipt.attachment)
                .await;
            receipt.reply.send(answer).expect("send reply");
        };
        let (result, ()) = futures::future::join(lookup, serve).await;
        result
    };

    let reply = run(committed).await.expect("cached receipt");
    assert_eq!(reply.header().status, 0);
    assert_eq!(reply.header().request, 1);

    let miss = run(with_incarnation(send_request(namespace, 8))).await;
    assert!(matches!(miss, Err(IggyError::ClusterOperationActive)));
}
