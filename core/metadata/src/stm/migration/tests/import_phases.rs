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
use crate::change_log::ChangeLogCapacities;
use crate::impls::metadata::StreamsFrontend;
use crate::impls::recovery::{ReplicaIdentity, recover};
use consensus::{CLIENTS_TABLE_MAX, ClientTable};
use journal::Journal;
use journal::prepare_journal::{DEFAULT_SLOT_COUNT, PrepareJournal};
use tempfile::tempdir;

const TARGET_ROOT: MigrationDigest = [8; MIGRATION_DIGEST_SIZE];
const EVIDENCE: MigrationDigest = [9; MIGRATION_DIGEST_SIZE];
const NEXT_OFFSET: u64 = 12;

#[test]
fn given_a_fenced_import_when_opening_with_unverified_evidence_should_remain_closed() {
    let (mut inner, op, import) = closed_import();
    let op = prepare_and_fence(&mut inner, import, op);
    let statement = signed_statement(&inner, import, EVIDENCE);
    for signature in [
        statement.sign(&[99; 32]),
        MigrationOpening {
            fence_root: MigrationOpening::fence_root([]),
            ..statement
        }
        .sign(&SIGNING_SEED),
        MigrationOpening {
            manifest: [7; 32].into(),
            ..statement
        }
        .sign(&SIGNING_SEED),
        MigrationOpening {
            target_root: [7; 32].into(),
            ..statement
        }
        .sign(&SIGNING_SEED),
        MigrationOpening {
            evidence: [7; 32].into(),
            ..statement
        }
        .sign(&SIGNING_SEED),
    ] {
        let request = resolved_request(
            3,
            inner.cluster.revision,
            WireClusterAction::OpenImport {
                operation_id: import,
                evidence: EVIDENCE,
                signature: signature.expect("signature").into(),
            },
        );
        assert_refused(
            &apply_at(&mut inner, &request, client(op)),
            ManageClusterResult::ImportSignatureInvalid,
        );
    }
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::ImportClosed);
}

#[test]
fn given_an_opened_import_when_recovering_should_reject_an_altered_authorization() {
    let (mut inner, op, import) = closed_import();
    let op = prepare_and_fence(&mut inner, import, op);
    let open = open_request(&inner, 3, import, EVIDENCE);
    committed(&apply_at(&mut inner, &open, client(op)));
    let streams: Streams = inner.into();
    let mut snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
    snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
    let mut decoded =
        MetadataSnapshot::decode(&snapshot.encode().expect("encode")).expect("decode");
    let migration = &mut decoded.streams.as_mut().expect("streams").cluster.migration;
    assert_eq!(migration.gate(), MigrationGate::Open);
    let operation = migration.operations.get_mut(&import).expect("import");
    let MigrationRole::Import(record) = &mut operation.role else {
        panic!("expected import")
    };
    record.opened.as_mut().expect("authorization").2 = [42; 64].into();
    assert!(matches!(
        MetadataSnapshot::decode(&decoded.encode().expect("encode")),
        Err(SnapshotError::InvalidState(_))
    ));
}

#[test]
fn given_an_opened_import_when_recovering_should_reject_an_altered_start_offset() {
    let (mut inner, op, import) = closed_import();
    let op = prepare_and_fence(&mut inner, import, op);
    let open = open_request(&inner, 3, import, EVIDENCE);
    committed(&apply_at(&mut inner, &open, client(op)));
    let streams: Streams = inner.into();
    let mut snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
    snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
    let mut decoded =
        MetadataSnapshot::decode(&snapshot.encode().expect("encode")).expect("decode");
    let migration = &mut decoded.streams.as_mut().expect("streams").cluster.migration;
    let operation = migration.operations.get_mut(&import).expect("import");
    let MigrationRole::Import(record) = &mut operation.role else {
        panic!("expected import")
    };
    let group = record.groups.values_mut().next().expect("fenced group");
    group.seal.as_mut().expect("receipt").start_offset = 1;
    assert!(matches!(
        MetadataSnapshot::decode(&decoded.encode().expect("encode")),
        Err(SnapshotError::InvalidState(_))
    ));
}

#[test]
fn given_a_closed_import_when_root_creates_a_stream_outside_import_catalog_should_refuse_it() {
    let (inner, op, _) = closed_import();
    let users = Users::default();
    users.ensure_root_user("iggy", "hash");
    let streams: Streams = inner.into();
    let mux = MuxStateMachine::new(variadic!(users, streams));
    let body = CreateStreamRequest {
        name: WireName::new("outside-import").expect("name"),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let refused = mux
        .gated_update(prepare(op + 1, Operation::CreateStream, &body))
        .expect("apply an ordinary create");
    assert_eq!(refused.code, IggyError::ClusterImportClosed.as_code());
}

#[test]
fn given_imported_topics_when_export_history_fills_should_keep_the_import_runtime() {
    let (mut inner, op, import) = closed_import();
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0];
    topic.created_op = op + 1;
    topic.partitions[0].created_op = op + 1;
    let mut op = prepare_and_fence(&mut inner, import, op + 1);
    let open = open_request(&inner, 3, import, EVIDENCE);
    committed(&apply_at(&mut inner, &open, client(op)));
    let topic = &inner.items.get(0).expect("stream").topics[0];
    assert!(
        inner
            .partition_runtime(topic, &topic.partitions[0])
            .migration_import
    );
    let mut later = topic.partitions[0].clone();
    later.created_op = op + 1;
    assert!(!inner.partition_runtime(topic, &later).migration_import);
    op += 1;
    for generation in 2..=MIGRATION_HISTORY as u64 + 2 {
        let request = u128::from(generation) * 100;
        let export = begin(&mut inner, request, generation, op);
        op = abort_and_unseal(&mut inner, export, request + 1, op + 1);
    }
    assert!(inner.cluster.validate().is_ok());
    let topic = &inner.items.get(0).expect("stream").topics[0];
    assert!(
        inner
            .partition_runtime(topic, &topic.partitions[0])
            .migration_import
    );
}

#[test]
fn given_a_pruned_export_when_replaying_its_generation_or_requests_should_refuse_every_replay() {
    let (mut inner, mut op) = activated();
    let first_revision = inner.cluster.revision;
    let first = begin(&mut inner, 100, 1, op);
    op = abort_and_unseal(&mut inner, first, 101, op + 1);
    for generation in 2..=MIGRATION_HISTORY as u64 + 1 {
        let request_id = u128::from(generation) * 100;
        let export = begin(&mut inner, request_id, generation, op);
        op = abort_and_unseal(&mut inner, export, request_id + 1, op + 1);
    }
    assert!(inner.cluster.migration.operation(first).is_none());
    assert_eq!(
        inner.cluster.migration.generation_floor(),
        MIGRATION_HISTORY as u64 + 1
    );

    let before = inner.cluster.migration.clone();
    let original = resolved_request(100, first_revision, begin_action(1));
    assert_refused(
        &apply_at(&mut inner, &original, client(op)),
        ManageClusterResult::RevisionChanged,
    );
    for request_id in [100, 0x900] {
        let replay = resolved_request(request_id, inner.cluster.revision, begin_action(1));
        assert_refused(
            &apply_at(&mut inner, &replay, client(op)),
            ManageClusterResult::OperationFinished,
        );
    }
    let grant_pruned = decide_request(0x901, &inner, first, grant([3; MIGRATION_DIGEST_SIZE]));
    assert_refused(
        &apply_at(&mut inner, &grant_pruned, checksummed(op)),
        ManageClusterResult::OperationNotFound,
    );
    assert_eq!(inner.cluster.migration, before);

    let streams: Streams = inner.clone().into();
    let mut snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
    snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
    let decoded = MetadataSnapshot::decode(&snapshot.encode().expect("encode")).expect("decode");
    let restored = &decoded.streams.as_ref().expect("streams").cluster.migration;
    assert_eq!(restored, &before);
    assert!(restored.operation(first).is_none());
}

#[test]
fn given_an_aborted_or_pruned_export_when_a_stale_seal_arrives_should_refuse_it_without_change() {
    let (mut inner, mut op) = activated();
    let first = begin(&mut inner, 100, 1, op);
    let (key, group) = first_group(&inner, first);
    let member = group.participants[0];
    op = abort_and_unseal(&mut inner, first, 101, op + 1);
    for pruned in [false, true] {
        if pruned {
            for generation in 2..=MIGRATION_HISTORY as u64 + 1 {
                let request_id = u128::from(generation) * 100;
                let export = begin(&mut inner, request_id, generation, op);
                op = abort_and_unseal(&mut inner, export, request_id + 1, op + 1);
            }
            assert!(inner.cluster.migration.operation(first).is_none());
        }
        let before = inner.cluster.migration.clone();
        op += 1;
        let stale = seal_request(0x700 + u128::from(pruned), &inner, first);
        assert_ne!(apply_at(&mut inner, &stale, client(op)).code, 0);
        op += 1;
        let receipt = sealed(first, key, member.slot, u128::from(member.disk), 9);
        assert_ne!(report(&mut inner, receipt, op).code, 0);
        assert_eq!(inner.cluster.migration, before);
    }
}

#[test]
fn given_an_import_when_beginning_again_or_retrying_with_another_manifest_should_refuse_both() {
    let (mut inner, op) = activated();
    let catalog = std::mem::take(&mut inner.items);
    let revision = inner.cluster.revision;
    let begin = resolved_request(1, revision, import_action());
    let import = reply(&apply_at(&mut inner, &begin, client(op))).operation_id;
    inner.items = catalog;
    let before = inner.cluster.migration.clone();

    let same = resolved_request(1, revision, import_action());
    let receipt = reply(&apply_at(&mut inner, &same, client(op)));
    assert!(receipt.existing);
    assert_eq!(receipt.operation_id, import);
    let other_manifest = resolved_request(
        1,
        revision,
        WireClusterAction::BeginImport {
            migration_id: MIGRATION_ID,
            generation: 1,
            source_cluster: TARGET_CLUSTER,
            manifest: [5; MIGRATION_DIGEST_SIZE],
            verification_key: MigrationOpening::verification_key(&SIGNING_SEED)
                .expect("key")
                .into(),
        },
    );
    assert_refused(
        &apply_at(&mut inner, &other_manifest, client(op)),
        ManageClusterResult::RequestMismatch,
    );
    let second = resolved_request(2, inner.cluster.revision, import_action());
    assert_refused(
        &apply_at(&mut inner, &second, client(op)),
        ManageClusterResult::OperationActive,
    );
    assert_eq!(inner.cluster.migration, before);
}

#[test]
fn given_an_import_when_preparing_or_opening_out_of_order_should_refuse_without_change() {
    let (mut inner, mut op, import) = closed_import();
    let open_early = open_request(&inner, 2, import, EVIDENCE);
    assert_refused(
        &apply_at(&mut inner, &open_early, client(op)),
        ManageClusterResult::OperationActive,
    );
    let empty_root = prepare_request(&inner, 3, import, [0; MIGRATION_DIGEST_SIZE]);
    assert_refused(
        &apply_at(&mut inner, &empty_root, client(op)),
        ManageClusterResult::InvalidCommand,
    );
    assert_eq!(import_phase(&inner, import), ImportPhase::Closed);

    op += 1;
    let prepare = prepare_request(&inner, 4, import, TARGET_ROOT);
    committed(&apply_at(&mut inner, &prepare, client(op)));
    assert_eq!(import_phase(&inner, import), ImportPhase::Prepared);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::ImportClosed);
    let prepare_again = prepare_request(&inner, 5, import, TARGET_ROOT);
    assert_refused(
        &apply_at(&mut inner, &prepare_again, client(op + 1)),
        ManageClusterResult::OperationActive,
    );
    let empty_evidence = open_request(&inner, 6, import, [0; MIGRATION_DIGEST_SIZE]);
    assert_refused(
        &apply_at(&mut inner, &empty_evidence, client(op + 1)),
        ManageClusterResult::InvalidCommand,
    );
    assert_eq!(import_phase(&inner, import), ImportPhase::Prepared);
}

#[test]
fn given_an_opened_import_when_opening_again_or_retrying_with_other_evidence_should_refuse_both() {
    let (mut inner, mut op, import) = closed_import();
    op = prepare_and_fence(&mut inner, import, op);
    let open = open_request(&inner, 3, import, EVIDENCE);
    committed(&apply_at(&mut inner, &open, client(op)));
    assert_eq!(import_phase(&inner, import), ImportPhase::Opened);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::Open);
    let before = inner.cluster.migration.clone();

    op += 1;
    let retry = reply(&apply_at(&mut inner, &open, client(op)));
    assert!(retry.existing);
    let other_evidence = resolved_request(
        3,
        inner.cluster.revision,
        WireClusterAction::OpenImport {
            operation_id: import,
            evidence: [7; MIGRATION_DIGEST_SIZE],
            signature: signed_opening(import, EVIDENCE),
        },
    );
    assert_refused(
        &apply_at(&mut inner, &other_evidence, client(op)),
        ManageClusterResult::RequestMismatch,
    );
    let open_again = open_request(&inner, 4, import, EVIDENCE);
    assert_refused(
        &apply_at(&mut inner, &open_again, client(op)),
        ManageClusterResult::OperationActive,
    );
    let prepare_after_open = prepare_request(&inner, 5, import, TARGET_ROOT);
    assert_refused(
        &apply_at(&mut inner, &prepare_after_open, client(op)),
        ManageClusterResult::OperationActive,
    );
    assert_eq!(inner.cluster.migration, before);
}

#[test]
fn given_a_prepared_import_when_opening_before_every_partition_fenced_should_refuse_until_the_last_receipt()
 {
    let (mut inner, mut op, import) = closed_import();
    op += 1;
    let prepare = prepare_request(&inner, 2, import, TARGET_ROOT);
    committed(&apply_at(&mut inner, &prepare, client(op)));
    let groups = import_groups(&inner, import);
    assert!(!groups.is_empty());
    let receipts = groups
        .iter()
        .flat_map(|(key, group)| {
            group.participants.iter().map(move |member| {
                fenced(
                    import,
                    *key,
                    member.slot,
                    u128::from(member.disk),
                    NEXT_OFFSET,
                )
            })
        })
        .collect::<Vec<_>>();
    let (last, every_other) = receipts.split_last().expect("a receipt");
    for receipt in every_other {
        op += 1;
        assert_eq!(report(&mut inner, *receipt, op).code, 0);
    }
    op += 1;
    let open_unfenced = open_request(&inner, 3, import, EVIDENCE);
    assert_refused(
        &apply_at(&mut inner, &open_unfenced, client(op)),
        ManageClusterResult::OperationActive,
    );
    assert_eq!(import_phase(&inner, import), ImportPhase::Prepared);

    op += 1;
    assert_eq!(report(&mut inner, *last, op).code, 0);
    op += 1;
    let open = open_request(&inner, 4, import, EVIDENCE);
    committed(&apply_at(&mut inner, &open, client(op)));
    assert_eq!(import_phase(&inner, import), ImportPhase::Opened);
    assert!(inner.cluster.validate().is_ok());
}

#[test]
fn given_a_fence_receipt_when_the_import_is_closed_or_the_receipt_diverges_should_refuse_it() {
    let (mut inner, mut op, import) = closed_import();
    let unfrozen = ActivationGroupKey {
        namespace: 1,
        incarnation: 1,
        configuration_epoch: 1,
    };
    op += 1;
    assert_eq!(
        report(&mut inner, fenced(import, unfrozen, 0, 1, NEXT_OFFSET), op).code,
        u32::from(ReportClusterTransitionResult::TransitionOutOfOrder)
    );

    op += 1;
    let prepare = prepare_request(&inner, 2, import, TARGET_ROOT);
    committed(&apply_at(&mut inner, &prepare, client(op)));
    let (key, group) = import_groups(&inner, import)
        .into_iter()
        .next()
        .expect("a group");
    let member = group.participants[0];
    op += 1;
    assert_eq!(
        report(
            &mut inner,
            fenced(import, key, member.slot, 0xdead, NEXT_OFFSET),
            op
        )
        .code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
    let disk = u128::from(member.disk);
    assert_eq!(
        report(
            &mut inner,
            fenced(import, key, member.slot, disk, NEXT_OFFSET),
            op
        )
        .code,
        0
    );
    let other = group.participants[1];
    let mut missing_head = fenced(import, key, other.slot, u128::from(other.disk), NEXT_OFFSET);
    let ReportClusterTransitionRequest::MigrationSealed { start_offset, .. } = &mut missing_head
    else {
        panic!("a seal receipt");
    };
    *start_offset = 1;
    op += 1;
    assert_eq!(
        report(&mut inner, missing_head, op).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
    let diverging = fenced(
        import,
        key,
        other.slot,
        u128::from(other.disk),
        NEXT_OFFSET + 1,
    );
    op += 1;
    assert_eq!(
        report(&mut inner, diverging, op).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
}

fn closed_import() -> (StreamsInner, u64, u64) {
    let (mut inner, op) = activated();
    let catalog = std::mem::take(&mut inner.items);
    let request = resolved_request(1, inner.cluster.revision, import_action());
    let import = reply(&apply_at(&mut inner, &request, client(op))).operation_id;
    inner.items = catalog;
    (inner, op, import)
}

fn abort_and_unseal(inner: &mut StreamsInner, export: u64, request_id: u128, mut op: u64) -> u64 {
    let abort = decide_request(request_id, inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(inner, &abort, checksummed(op)));
    for key in frozen_groups(inner, export) {
        op += 1;
        assert_eq!(report(inner, unseal(export, key, op), op).code, 0);
    }
    op + 1
}

fn prepare_and_fence(inner: &mut StreamsInner, import: u64, mut op: u64) -> u64 {
    op += 1;
    let prepare = prepare_request(inner, 2, import, TARGET_ROOT);
    committed(&apply_at(inner, &prepare, client(op)));
    for (key, group) in import_groups(inner, import) {
        for member in group.participants {
            op += 1;
            let receipt = fenced(
                import,
                key,
                member.slot,
                u128::from(member.disk),
                NEXT_OFFSET,
            );
            assert_eq!(report(inner, receipt, op).code, 0);
        }
    }
    op + 1
}

fn prepare_request(
    inner: &StreamsInner,
    request_id: u128,
    import: u64,
    target_root: MigrationDigest,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        inner.cluster.revision,
        WireClusterAction::PrepareImport {
            operation_id: import,
            target_root,
        },
    )
}

fn signed_statement(
    inner: &StreamsInner,
    import: u64,
    evidence: MigrationDigest,
) -> MigrationOpening {
    MigrationOpening {
        fence_root: MigrationOpening::fence_root(
            import_groups(inner, import)
                .keys()
                .map(|key| (key.namespace, 0, NEXT_OFFSET)),
        ),
        ..opening(import, evidence)
    }
}

fn open_request(
    inner: &StreamsInner,
    request_id: u128,
    import: u64,
    evidence: MigrationDigest,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        inner.cluster.revision,
        WireClusterAction::OpenImport {
            operation_id: import,
            evidence,
            signature: signed_statement(inner, import, evidence)
                .sign(&SIGNING_SEED)
                .expect("signature")
                .into(),
        },
    )
}

const fn fenced(
    import: u64,
    key: ActivationGroupKey,
    node: u8,
    disk: u128,
    end_offset: u64,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::MigrationSealed {
        operation_id: import,
        namespace: key.namespace,
        incarnation: key.incarnation,
        configuration_epoch: key.configuration_epoch,
        node,
        disk,
        seal_op: 9,
        seal_checksum: SEAL_CHECKSUM,
        start_offset: 0,
        end_offset,
    }
}

fn import_phase(inner: &StreamsInner, import: u64) -> ImportPhase {
    inner
        .cluster
        .migration
        .operation(import)
        .and_then(MigrationOperation::import)
        .expect("import")
        .phase
}

fn import_groups(inner: &StreamsInner, import: u64) -> BTreeMap<ActivationGroupKey, FrozenGroup> {
    inner
        .cluster
        .migration
        .operation(import)
        .and_then(MigrationOperation::import)
        .expect("import")
        .groups
        .clone()
}

#[test]
fn given_two_prepared_imports_when_opening_should_accept_only_the_signed_destination() {
    let (mut inner, op, import) = closed_import();
    let op = prepare_and_fence(&mut inner, import, op);
    let open = open_request(&inner, 3, import, EVIDENCE);
    for uid in [None, Some(0), Some(LOCAL_CLUSTER + 1), Some(TARGET_CLUSTER)] {
        let mut other = inner.clone();
        other.cluster.migration.local_cluster = uid;
        assert_refused(
            &apply_at(&mut other, &open, client(op)),
            ManageClusterResult::ImportSignatureInvalid,
        );
        assert_eq!(other.cluster.migration.gate(), MigrationGate::ImportClosed);
    }
    committed(&apply_at(&mut inner, &open, client(op)));
    assert!(reply(&apply_at(&mut inner, &open, client(op + 1))).existing);
    let mut other = inner.clone();
    other.cluster.migration.local_cluster = Some(LOCAL_CLUSTER + 1);
    assert_refused(
        &apply_at(&mut other, &open, client(op + 1)),
        ManageClusterResult::RequestMismatch,
    );
    let streams: Streams = inner.into();
    let mut snapshot = IggySnapshot::create(&streams, op, 0).unwrap();
    for uid in [None, Some(0), Some(LOCAL_CLUSTER + 1), Some(LOCAL_CLUSTER)] {
        snapshot.snapshot_mut().change_log.log_id = uid;
        assert_eq!(
            MetadataSnapshot::decode(&snapshot.encode().unwrap()).is_ok(),
            uid == Some(LOCAL_CLUSTER)
        );
    }
}

#[test]
fn given_no_distinct_peer_when_beginning_should_leave_both_clusters_open() {
    for uid in [None, Some(0), Some(TARGET_CLUSTER)] {
        for action in [begin_action(1), import_action()] {
            let (mut inner, op) = activated();
            inner.cluster.migration.local_cluster = uid;
            let request = resolved_request(1, inner.cluster.revision, action);
            assert_refused(
                &apply_at(&mut inner, &request, client(op)),
                ManageClusterResult::InvalidCommand,
            );
            assert!(inner.cluster.migration.is_empty());
        }
    }
}

#[compio::test]
async fn given_an_import_in_the_wal_when_replaying_should_open_only_on_the_signed_log() {
    let (mut inner, import) = activated();
    inner.items = StampedSlab::default();
    let requests = [
        resolved_request(1, inner.cluster.revision, import_action()),
        resolved_request(
            2,
            import,
            WireClusterAction::PrepareImport {
                operation_id: import,
                target_root: TARGET_ROOT,
            },
        ),
        resolved_request(
            3,
            import + 1,
            WireClusterAction::OpenImport {
                operation_id: import,
                evidence: EVIDENCE,
                signature: signed_opening(import, EVIDENCE),
            },
        ),
    ];
    let users = Users::default();
    users.ensure_root_user("iggy", "hash");
    let streams: Streams = inner.into();
    let mux = MuxStateMachine::new(variadic!(users, streams));
    let mut snapshot = IggySnapshot::create(&mux, import - 1, 0).unwrap();
    snapshot.snapshot_mut().client_table = Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());
    for (uid, expected) in [
        (LOCAL_CLUSTER, ImportPhase::Opened),
        (LOCAL_CLUSTER + 1, ImportPhase::Prepared),
    ] {
        let dir = tempdir().unwrap();
        let metadata = dir.path().join("metadata");
        std::fs::create_dir(&metadata).unwrap();
        snapshot.snapshot_mut().change_log.log_id = Some(uid);
        snapshot
            .persist(&metadata.join("snapshot.bin"))
            .await
            .unwrap();
        {
            let journal = PrepareJournal::open(&metadata.join("journal.wal"), import - 1)
                .await
                .unwrap();
            for (op, request) in (import..).zip(&requests) {
                let entry = prepare(op, Operation::ManageClusterResolved, &request.to_bytes());
                journal.append(entry).await.unwrap();
            }
            journal.storage_ref().fsync().await.unwrap();
        }
        let recovered = recover::<MuxStateMachine<variadic!(Users, Streams)>>(
            dir.path(),
            ReplicaIdentity {
                cluster: 1,
                replica_id: 0,
                replica_count: 1,
            },
            DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.last_applied_op, Some(import + 2));
        let restored = recovered.mux_stm.streams().read(|state| {
            (
                state.cluster.migration.local_cluster,
                import_phase(state, import),
            )
        });
        assert_eq!(restored, (Some(uid), expected));
    }
}

fn compare_migration_after_snapshot(inner: &mut StreamsInner, op: u64) {
    let streams: Streams = inner.clone().into();
    let mut snapshot = IggySnapshot::create(&streams, op, 0).unwrap();
    snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
    let restored = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    let state = restored.streams.unwrap().cluster.migration;
    assert_eq!(state, inner.cluster.migration);
    inner.cluster.migration = state;
}

#[test]
fn given_each_migration_phase_when_snapshotting_should_restore_the_gate_and_finish() {
    for should_abort in [false, true] {
        let (mut inner, mut op) = activated();
        let export = begin(&mut inner, 1, 1, op);
        compare_migration_after_snapshot(&mut inner, op);
        op += 1;
        seal(&mut inner, 2, export, op);
        compare_migration_after_snapshot(&mut inner, op);
        let (key, group) = first_group(&inner, export);
        let member = group.participants[0];
        let first = sealed(export, key, member.slot, u128::from(member.disk), 9);
        op += 1;
        assert_eq!(report(&mut inner, first, op).code, 0);
        compare_migration_after_snapshot(&mut inner, op);
        op = seal_every_group(&mut inner, export, op);
        compare_migration_after_snapshot(&mut inner, op);
        let decision = if should_abort {
            WireMigrationDecision::Abort
        } else {
            grant(final_manifest(&inner, export))
        };
        let request = decide_request(3, &inner, export, decision);
        op += 1;
        committed(&apply_at(&mut inner, &request, checksummed(op)));
        compare_migration_after_snapshot(&mut inner, op);
        if should_abort {
            for group in frozen_groups(&inner, export) {
                op += 1;
                assert_eq!(report(&mut inner, unseal(export, group, op), op).code, 0);
                compare_migration_after_snapshot(&mut inner, op);
            }
            assert_eq!(phase(&inner, export), ExportPhase::Aborted);
        } else {
            assert_eq!(phase(&inner, export), ExportPhase::Granted);
        }
    }
    let (mut inner, mut op, import) = closed_import();
    compare_migration_after_snapshot(&mut inner, op);
    op += 1;
    let prepare = prepare_request(&inner, 2, import, TARGET_ROOT);
    committed(&apply_at(&mut inner, &prepare, client(op)));
    compare_migration_after_snapshot(&mut inner, op);
    for (key, group) in import_groups(&inner, import) {
        for member in group.participants {
            op += 1;
            let receipt = fenced(
                import,
                key,
                member.slot,
                u128::from(member.disk),
                NEXT_OFFSET,
            );
            assert_eq!(report(&mut inner, receipt, op).code, 0);
            compare_migration_after_snapshot(&mut inner, op);
        }
    }
    op += 1;
    let open = open_request(&inner, 3, import, EVIDENCE);
    committed(&apply_at(&mut inner, &open, client(op)));
    compare_migration_after_snapshot(&mut inner, op);
    assert_eq!(import_phase(&inner, import), ImportPhase::Opened);
}

#[test]
fn given_an_old_unseal_when_its_export_is_evicted_should_keep_the_authority_to_repair_it() {
    for sealed in [true, false] {
        let (mut inner, mut op) = activated();
        let first = begin(&mut inner, 100, 1, op);
        let key = first_group(&inner, first).0;
        if sealed {
            op += 1;
            seal(&mut inner, 99, first, op);
        }
        op = abort_and_unseal(&mut inner, first, 101, op + 1);
        assert!(inner.cluster.migration.issued_unseal(first, key));
        for generation in 2..=MIGRATION_HISTORY as u64 + 1 {
            let request_id = u128::from(generation) * 100;
            let export = begin(&mut inner, request_id, generation, op);
            op = abort_and_unseal(&mut inner, export, request_id + 1, op + 1);
        }
        assert!(inner.cluster.migration.operation(first).is_none());
        assert!(
            inner.cluster.migration.issued_unseal(first, key),
            "the metadata check for a historical repair must keep admitting the issued unseal"
        );
        assert_eq!(inner.cluster.migration.issued_seal(first, key), sealed);
        compare_migration_after_snapshot(&mut inner, op);
        assert_eq!(inner.cluster.migration.issued_seal(first, key), sealed);
        assert!(inner.cluster.migration.issued_unseal(first, key));

        // Once every participant unseals the evicted group, its repair entry is removed.
        for slot in [1_u8, 2] {
            op += 1;
            let unseal_report = ReportClusterTransitionRequest::MigrationUnsealed {
                operation_id: first,
                namespace: key.namespace,
                incarnation: key.incarnation,
                configuration_epoch: key.configuration_epoch,
                node: slot,
                unseal_op: 70 + u64::from(slot),
            };
            assert_eq!(report(&mut inner, unseal_report, op).code, 0);
        }
        assert!(
            !inner.cluster.migration.issued_unseal(first, key),
            "evicted aborted group must be removed once every replica unseals it"
        );
    }

    // Deleting the partition also removes its evicted aborted group entries.
    let (mut inner, mut op) = activated();
    let first = begin(&mut inner, 100, 1, op);
    let key = first_group(&inner, first).0;
    op = abort_and_unseal(&mut inner, first, 101, op + 1);
    for generation in 2..=MIGRATION_HISTORY as u64 + 1 {
        let request_id = u128::from(generation) * 100;
        let export = begin(&mut inner, request_id, generation, op);
        op = abort_and_unseal(&mut inner, export, request_id + 1, op + 1);
    }
    assert!(inner.cluster.migration.issued_unseal(first, key));
    inner
        .cluster
        .migration
        .retire_partition(key.namespace, key.incarnation);
    assert!(
        !inner.cluster.migration.issued_unseal(first, key),
        "deleting a partition must prune its evicted aborted repair entries"
    );
}

#[test]
fn given_a_revoked_import_when_replaying_a_saved_opening_should_keep_the_target_closed() {
    let (mut inner, op, import) = closed_import();
    let op = prepare_and_fence(&mut inner, import, op);
    let statement = MigrationOpening::revocation(
        MIGRATION_ID.try_into().unwrap(),
        1,
        TARGET_CLUSTER.into(),
        LOCAL_CLUSTER.into(),
        import,
        [4; 32].into(),
    );
    let abort = resolved_request(
        52,
        inner.cluster.revision,
        WireClusterAction::DecideMigration {
            operation_id: import,
            decision: WireMigrationDecision::Abort,
            proof: Some(
                MigrationSignature::sign_preparation(&SIGNING_SEED, &statement)
                    .unwrap()
                    .into(),
            ),
        },
    );
    committed(&apply_at(&mut inner, &abort, client(op)));
    assert_eq!(import_phase(&inner, import), ImportPhase::Aborted);
    assert_eq!(inner.cluster.migration.generation_floor(), 1);
    compare_migration_after_snapshot(&mut inner, op);
    let open = open_request(&inner, 53, import, EVIDENCE);
    assert_ne!(apply_at(&mut inner, &open, client(op + 1)).code, 0);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::ImportClosed);
    assert_eq!(apply_at(&mut inner, &abort, client(op + 2)).code, 0);
}
