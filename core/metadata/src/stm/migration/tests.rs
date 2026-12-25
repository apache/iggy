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
use crate::MuxStateMachine;
use crate::impls::metadata::IggySnapshot;
use crate::stm::activation::{ActivationBarrier, ActivationRole};
use crate::stm::authz::GatedApply;
use crate::stm::cluster::tests::{
    apply_at, assert_refused, client as non_root_client, learner_fixture, reply, report,
    resolved_request,
};
use crate::stm::consumer_group::ConsumerGroup;
use crate::stm::retention_floor::RetentionFloor;
use crate::stm::snapshot::{
    ACTIVATED_SNAPSHOT_FORMAT_VERSION, MIGRATION_SNAPSHOT_FORMAT_VERSION, MetadataSnapshot,
    Snapshot,
};
use crate::stm::stamped_slab::{StampedSlab, WITHOUT_OP};
use crate::stm::stream::Streams;
use crate::stm::user::Users;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::{Command, PrepareHeader, WireEncode, WireName, WireOptions};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{
    ClusterMigrationBlockerReason, ClusterMigrationStatus, Durability, IggyByteSize, IggyDuration,
    IggyError, IggyExpiry, MaxTopicSize, TopicCreateOptions, TopicResolvedOptions,
    TopicRuntimeOptions, variadic,
};
use server_common::Message;
use server_common::iobuf::Owned;
use std::sync::Arc;

mod import_phases;

const MIGRATION_ID: u128 = 0x11;
const SIGNING_SEED: [u8; 32] = [13; 32];
const TARGET_CLUSTER: u128 = 0x33;
const LOCAL_CLUSTER: u128 = 0x44;
const SEAL_CHECKSUM: u128 = 0x5ea1;

fn client(op: u64) -> ApplyContext {
    ApplyContext {
        user_id: DEFAULT_ROOT_USER_ID,
        ..non_root_client(op)
    }
}
const PREPARE_HEADER_SIZE: usize = size_of::<PrepareHeader>();
const CHALLENGE: MigrationDigest = [9; MIGRATION_DIGEST_SIZE];
const NODE: AttestingNode = AttestingNode {
    slot: 1,
    disk: StorageIncarnation::UNBOUND,
    boot: 0xb007,
    configuration_epoch: 4,
};

#[test]
fn given_an_export_when_sealing_and_granting_should_walk_every_phase_and_bind_the_manifest() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    assert_eq!(phase(&inner, export), ExportPhase::Capturing);

    op += 1;
    seal(&mut inner, 2, export, op);
    assert_eq!(phase(&inner, export), ExportPhase::Sealing);
    op = seal_every_group(&mut inner, export, op);
    assert_eq!(phase(&inner, export), ExportPhase::Sealed);
    let manifest = final_manifest(&inner, export);
    assert_ne!(manifest, NO_DIGEST);

    op += 1;
    let grant = decide_request(3, &inner, export, grant(manifest));
    let committed = reply(&apply_at(&mut inner, &grant, checksummed(op)));
    assert!(!committed.existing);
    assert_eq!(phase(&inner, export), ExportPhase::Granted);
    let operation = inner.cluster.migration.operation(export).expect("export");
    assert_eq!(
        operation
            .export()
            .expect("record")
            .decision
            .expect("decision")
            .op,
        op
    );
    assert!(operation.decision_digest().is_some());
    assert_eq!(inner.cluster.migration.generation_floor(), 1);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::Sealed);
    assert!(inner.cluster.validate().is_ok());
    for (id, action) in [
        (4, WireClusterAction::CancelAdmission { operation_id: 1 }),
        (
            5,
            WireClusterAction::ActivateRelease {
                source_level: 1,
                target_level: 2,
            },
        ),
        (6, begin_action(2)),
    ] {
        let request = resolved_request(id, inner.cluster.revision, action);
        assert_eq!(
            apply_at(&mut inner, &request, client(op + 1)).code,
            IggyError::ClusterMigrated.as_code()
        );
    }
}

#[test]
fn given_an_export_when_aborting_should_unseal_every_group_before_reaching_aborted() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    op += 1;
    let abort = decide_request(3, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    assert_eq!(phase(&inner, export), ExportPhase::Aborting);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::Sealed);

    let groups = frozen_groups(&inner, export);
    let (last, first) = groups.split_last().expect("two frozen groups");
    for key in first {
        op += 1;
        assert_eq!(report(&mut inner, unseal(export, *key, op), op).code, 0);
        assert_eq!(phase(&inner, export), ExportPhase::Aborting);
    }
    op += 1;
    assert_eq!(report(&mut inner, unseal(export, *last, op), op).code, 0);
    assert_eq!(phase(&inner, export), ExportPhase::Aborted);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::Open);
    assert!(inner.cluster.migration.active().is_none());
    assert_eq!(inner.cluster.migration.generation_floor(), 1);
    assert_eq!(inner.cluster.revision, op);
    assert!(inner.cluster.validate().is_ok());
}

#[test]
fn given_an_export_without_a_seal_when_aborting_should_keep_serving_traffic() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    let abort = decide_request(2, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    assert_eq!(phase(&inner, export), ExportPhase::Aborting);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::CatalogFrozen);
    assert!(!inner.cluster.migration.refuses(Operation::SendMessages));
    assert!(inner.cluster.migration.refuses(Operation::CreateStream));
    for key in frozen_groups(&inner, export) {
        op += 1;
        assert_eq!(report(&mut inner, unseal(export, key, op), op).code, 0);
    }
    assert_eq!(phase(&inner, export), ExportPhase::Aborted);
}

#[test]
fn given_an_export_when_admitting_partition_commands_should_require_their_issue_and_a_frozen_group()
{
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    let frozen = frozen_groups(&inner, export)[0];
    let outside = ActivationGroupKey {
        namespace: u64::MAX,
        ..frozen
    };
    let moved = ActivationGroupKey {
        configuration_epoch: frozen.configuration_epoch + 1,
        ..frozen
    };
    assert!(!inner.cluster.migration.issued_seal(export, frozen));
    assert!(!inner.cluster.migration.issued_unseal(export, frozen));

    op += 1;
    seal(&mut inner, 2, export, op);
    let migration = &inner.cluster.migration;
    assert!(migration.issued_seal(export, frozen));
    assert!(!migration.issued_seal(export, outside));
    assert!(!migration.issued_seal(export, moved));
    assert!(!migration.issued_seal(export + 1, frozen));
    assert!(!migration.issued_unseal(export, frozen));

    op += 1;
    let abort = decide_request(3, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    let migration = &inner.cluster.migration;
    assert!(migration.issued_unseal(export, frozen));
    assert!(!migration.issued_unseal(export, outside));
    assert!(
        migration.issued_seal(export, frozen),
        "a committed seal stays admissible for repair after the abort"
    );
}

#[test]
fn given_committed_actions_when_retrying_with_the_same_request_should_return_the_committed_result()
{
    let (mut inner, mut op) = activated();
    let first_revision = inner.cluster.revision;
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    let retry = resolved_request(1, first_revision, begin_action(1));
    let receipt = reply(&apply_at(&mut inner, &retry, client(op)));
    assert!(receipt.existing);
    assert_eq!(receipt.operation_id, export);

    let sealing = seal_request(2, &inner, export);
    op += 1;
    committed(&apply_at(&mut inner, &sealing, client(op)));
    op += 1;
    assert!(reply(&apply_at(&mut inner, &sealing, client(op))).existing);

    op += 1;
    let abort = decide_request(3, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    let revision = inner.cluster.revision;
    op += 1;
    let receipt = reply(&apply_at(&mut inner, &abort, checksummed(op)));
    assert!(receipt.existing);
    assert_eq!(inner.cluster.revision, revision);
}

#[test]
fn given_a_reused_request_id_or_a_stale_revision_when_managing_should_refuse_without_change() {
    let (mut inner, op) = activated();
    let revision = inner.cluster.revision;
    let export = begin(&mut inner, 1, 1, op);
    let before = inner.cluster.migration.clone();

    let other_action = resolved_request(1, revision, begin_action(2));
    assert_refused(
        &apply_at(&mut inner, &other_action, client(op + 1)),
        ManageClusterResult::RequestMismatch,
    );
    let stale = resolved_request(
        0x509,
        revision,
        WireClusterAction::SealMigration {
            deadline_us: None,
            operation_id: export,
        },
    );
    assert_refused(
        &apply_at(&mut inner, &stale, client(op + 1)),
        ManageClusterResult::RevisionChanged,
    );
    let second = resolved_request(0x510, inner.cluster.revision, begin_action(2));
    assert_refused(
        &apply_at(&mut inner, &second, client(op + 1)),
        ManageClusterResult::OperationActive,
    );
    assert_eq!(inner.cluster.migration, before);
}

#[test]
fn given_a_decision_when_another_decision_arrives_should_keep_the_first() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    op = seal_every_group(&mut inner, export, op);
    let manifest = final_manifest(&inner, export);
    op += 1;
    let abort = decide_request(3, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    op += 1;
    let late_grant = decide_request(4, &inner, export, grant(manifest));
    assert_refused(
        &apply_at(&mut inner, &late_grant, checksummed(op)),
        ManageClusterResult::OperationFinished,
    );
    assert_eq!(phase(&inner, export), ExportPhase::Aborting);

    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    op = seal_every_group(&mut inner, export, op) + 1;
    let manifest = final_manifest(&inner, export);
    let request = decide_request(3, &inner, export, grant(manifest));
    committed(&apply_at(&mut inner, &request, checksummed(op)));
    let late_abort = decide_request(4, &inner, export, WireMigrationDecision::Abort);
    assert_refused(
        &apply_at(&mut inner, &late_abort, checksummed(op + 1)),
        ManageClusterResult::OperationFinished,
    );
    assert_eq!(phase(&inner, export), ExportPhase::Granted);
}

#[test]
fn given_an_unsealed_export_when_granting_should_refuse_until_sealed_with_the_same_manifest() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    let early = decide_request(2, &inner, export, grant([7; MIGRATION_DIGEST_SIZE]));
    assert_refused(
        &apply_at(&mut inner, &early, checksummed(op)),
        ManageClusterResult::OperationActive,
    );
    seal(&mut inner, 3, export, op);
    op += 1;
    let sealing = decide_request(4, &inner, export, grant([7; MIGRATION_DIGEST_SIZE]));
    assert_refused(
        &apply_at(&mut inner, &sealing, checksummed(op)),
        ManageClusterResult::OperationActive,
    );
    op = seal_every_group(&mut inner, export, op) + 1;
    let wrong = decide_request(5, &inner, export, grant([7; MIGRATION_DIGEST_SIZE]));
    assert_refused(
        &apply_at(&mut inner, &wrong, checksummed(op)),
        ManageClusterResult::MigrationReceiptMismatch,
    );
    assert_eq!(phase(&inner, export), ExportPhase::Sealed);
}

#[test]
fn given_a_finished_generation_when_beginning_at_or_below_it_should_refuse_as_stale() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 5, op);
    op += 1;
    let abort = decide_request(2, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    for key in frozen_groups(&inner, export) {
        op += 1;
        assert_eq!(report(&mut inner, unseal(export, key, op), op).code, 0);
    }
    assert_eq!(inner.cluster.migration.generation_floor(), 5);
    for generation in [4, 5] {
        let request = resolved_request(
            10 + u128::from(generation),
            inner.cluster.revision,
            begin_action(generation),
        );
        assert_refused(
            &apply_at(&mut inner, &request, client(op + 1)),
            ManageClusterResult::OperationFinished,
        );
    }
    let next = begin(&mut inner, 20, 6, op + 1);
    assert_eq!(phase(&inner, next), ExportPhase::Capturing);
}

#[test]
fn given_a_full_history_when_beginning_should_drop_the_oldest_finished_attempt() {
    let (mut inner, mut op) = activated();
    let mut first = None;
    for generation in 1..=MIGRATION_HISTORY as u64 + 1 {
        let export = begin(&mut inner, u128::from(generation) * 100, generation, op);
        if first.is_none() {
            first = Some(export);
        }
        op += 1;
        let request_id = u128::from(generation) * 100 + 1;
        let abort = decide_request(request_id, &inner, export, WireMigrationDecision::Abort);
        committed(&apply_at(&mut inner, &abort, checksummed(op)));
        for key in frozen_groups(&inner, export) {
            op += 1;
            assert_eq!(report(&mut inner, unseal(export, key, op), op).code, 0);
        }
        op += 1;
    }
    assert_eq!(
        inner.cluster.migration.operations().count(),
        MIGRATION_HISTORY
    );
    assert!(
        inner
            .cluster
            .migration
            .operation(first.expect("first export"))
            .is_none()
    );
    assert!(inner.cluster.validate().is_ok());
}

#[test]
fn given_a_full_group_budget_when_beginning_should_evict_finished_exports_before_the_count_limit() {
    let (mut inner, mut op) = activated();
    let first = begin(&mut inner, 1, 1, op);
    op += 1;
    let abort = decide_request(2, &inner, first, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    for key in frozen_groups(&inner, first) {
        op += 1;
        assert_eq!(report(&mut inner, unseal(first, key, op), op).code, 0);
    }
    let previous = inner.cluster.migration.operations.get_mut(&first).unwrap();
    let MigrationRole::Export(export) = &mut previous.role else {
        panic!("export")
    };
    let (&key, group) = export.groups.first_key_value().unwrap();
    let group = group.clone();
    export.groups = (0..MAX_FROZEN_GROUPS)
        .map(|index| {
            (
                ActivationGroupKey {
                    namespace: IggyNamespace::new(0, 0, index).inner(),
                    ..key
                },
                group.clone(),
            )
        })
        .collect();
    export.unsealed_groups = export.groups.len();
    let mut over_budget = inner.cluster.migration.clone();
    let second = begin(&mut inner, 3, 2, op + 1);
    let next = inner.cluster.migration.operation(second).unwrap().clone();
    assert!(inner.cluster.migration.operation(first).is_none());
    assert_eq!(inner.cluster.migration.generation_floor(), 1);
    assert_eq!(inner.cluster.migration.active(), Some(&next));
    assert!(inner.cluster.validate().is_ok());
    over_budget.active = Some(second);
    let _old = over_budget.operations.insert(second, next);
    assert!(over_budget.validate(op + 1).is_err());
}

#[test]
fn given_partial_seal_receipts_when_recovering_should_count_each_group_once() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    let (key, group) = first_group(&inner, export);
    for member in group.participants {
        op += 1;
        let receipt = sealed(export, key, member.slot, u128::from(member.disk), 9);
        assert_eq!(report(&mut inner, receipt, op).code, 0);
    }
    assert_eq!(phase(&inner, export), ExportPhase::Sealing);
    let snapshot = rmp_serde::to_vec(&inner.cluster.migration).expect("snapshot");
    let mut restored = rmp_serde::from_slice::<MigrationState>(&snapshot).expect("restore");
    restored.local_cluster = Some(LOCAL_CLUSTER);
    assert_eq!(restored, inner.cluster.migration);
    inner.cluster.migration = restored;
    op = seal_every_group(&mut inner, export, op);
    assert_eq!(phase(&inner, export), ExportPhase::Sealed);
    assert_ne!(final_manifest(&inner, export), NO_DIGEST);
    assert_eq!(inner.cluster.revision, op);
    assert!(inner.cluster.validate().is_ok());
}

#[test]
fn given_a_seal_receipt_when_it_names_another_disk_or_seal_should_refuse_it() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    let (key, group) = first_group(&inner, export);
    let member = group.participants[0];
    op += 1;
    let foreign_disk = sealed(export, key, member.slot, 0xdead, 9);
    assert_eq!(
        report(&mut inner, foreign_disk, op).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
    let disk = u128::from(member.disk);
    assert_eq!(
        report(&mut inner, sealed(export, key, member.slot, disk, 9), op).code,
        0
    );
    op += 1;
    let other = group.participants[1];
    let diverging = sealed(export, key, other.slot, u128::from(other.disk), 10);
    assert_eq!(
        report(&mut inner, diverging, op).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
}

#[test]
fn given_an_export_when_the_catalog_lacks_the_transfer_profile_should_refuse_to_begin() {
    let supported = activated().0.items.get(0).expect("stream").topics[0].resolved;
    let cases = [
        (
            "replicated durability",
            TopicResolvedOptions {
                runtime: TopicRuntimeOptions {
                    durability: Durability::Replicated,
                    ..supported.runtime
                },
                ..supported
            },
        ),
        (
            "message expiry",
            TopicResolvedOptions {
                message_expiry: IggyExpiry::ExpireDuration(IggyDuration::from(60_000_000)),
                ..supported
            },
        ),
        (
            "size limit",
            TopicResolvedOptions {
                max_topic_size: MaxTopicSize::Custom(IggyByteSize::from(1 << 30)),
                ..supported
            },
        ),
    ];
    for (case, unsupported) in cases {
        let (mut inner, op) = activated();
        inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0].resolved = unsupported;
        let request = resolved_request(1, inner.cluster.revision, begin_action(1));
        assert_eq!(
            apply_at(&mut inner, &request, client(op)).code,
            u32::from(ManageClusterResult::MigrationUnsupportedProfile),
            "{case}"
        );
        assert!(inner.cluster.migration.is_empty(), "{case}");
    }
}

#[test]
fn given_a_topic_with_a_retention_limit_when_replaying_a_legacy_begin_should_keep_its_original_result()
 {
    let supported = activated().0.items.get(0).expect("stream").topics[0].resolved;
    let cases = [
        (
            "message expiry",
            TopicResolvedOptions {
                message_expiry: IggyExpiry::ExpireDuration(IggyDuration::from(60_000_000)),
                ..supported
            },
        ),
        (
            "size limit",
            TopicResolvedOptions {
                max_topic_size: MaxTopicSize::Custom(IggyByteSize::from(1 << 30)),
                ..supported
            },
        ),
    ];
    for (case, limited) in cases {
        let (mut inner, op) = activated();
        inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0].resolved = limited;
        let revision = inner.cluster.revision;
        let untrimmed = resolved_request(1, revision, begin_action(1));
        assert_eq!(
            apply_at(&mut inner, &untrimmed, client(op)).code,
            u32::from(ManageClusterResult::MigrationUnsupportedProfile),
            "{case}"
        );
        assert!(inner.cluster.migration.is_empty(), "{case}");

        let legacy = resolved_request(2, revision, legacy_begin_action(1));
        let export = reply(&apply_at(&mut inner, &legacy, client(op))).operation_id;
        assert_eq!(export, op, "{case}");
        assert_eq!(phase(&inner, export), ExportPhase::Capturing, "{case}");
        let partitions = inner.items.get(0).expect("stream").topics[0]
            .partitions
            .len();
        assert_eq!(frozen_groups(&inner, export).len(), partitions, "{case}");

        // A retry reaches the primary as a legacy begin, or as the untrimmed
        // kind once the primary rewrites it, and matches the stored export.
        for action in [legacy_begin_action(1), begin_action(1)] {
            let retry = resolved_request(2, revision, action);
            let receipt = reply(&apply_at(&mut inner, &retry, client(op + 1)));
            assert!(receipt.existing, "{case}");
            assert_eq!(receipt.operation_id, export, "{case}");
        }
    }
}

#[test]
fn given_an_empty_topic_with_one_replica_when_exporting_should_refuse_before_freezing() {
    let (mut inner, op) = activated();
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0];
    topic.partitions.clear();
    topic.options = TopicCreateOptions {
        replication_factor: Some(1),
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Persisted,
        ..TopicCreateOptions::default()
    }
    .to_option_map()
    .unwrap();
    let request = resolved_request(1, inner.cluster.revision, begin_action(1));
    assert_refused(
        &apply_at(&mut inner, &request, client(op)),
        ManageClusterResult::InvalidReplicationFactor,
    );
    assert!(inner.cluster.migration.is_empty());
}

#[test]
fn given_a_sparse_stream_when_exporting_should_apply_the_destination_slot_limit() {
    for gap in [MAX_IMPORT_SLOT_GAP, MAX_IMPORT_SLOT_GAP + 1] {
        let (mut inner, op) = activated();
        let mut stream = inner.items.remove(0, WITHOUT_OP);
        Arc::make_mut(&mut stream).id = gap;
        assert!(inner.items.insert_at(gap, stream, WITHOUT_OP));
        let request = resolved_request(1, inner.cluster.revision, begin_action(1));
        let result = apply_at(&mut inner, &request, client(op));
        if gap == MAX_IMPORT_SLOT_GAP {
            assert_eq!(result.code, 0);
        } else {
            assert_refused(&result, ManageClusterResult::MigrationUnsupportedProfile);
            assert!(inner.cluster.migration.is_empty());
        }
    }
}

#[test]
fn given_too_many_partitions_in_a_topic_when_beginning_should_leave_the_catalog_open() {
    let (mut inner, op) = activated();
    let partitions = &mut inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0].partitions;
    let first = partitions[0].clone();
    let count = iggy_binary_protocol::MAX_PARTITIONS_PER_REQUEST as usize + 1;
    partitions.resize(count, first);
    for (id, partition) in partitions.iter_mut().enumerate() {
        partition.id = id;
    }
    let request = resolved_request(1, inner.cluster.revision, begin_action(1));
    assert_refused(
        &apply_at(&mut inner, &request, client(op)),
        ManageClusterResult::MigrationUnsupportedProfile,
    );
    assert!(inner.cluster.migration.is_empty());
}

#[test]
fn given_no_published_activation_when_beginning_should_refuse() {
    let mut inner = persisted(learner_fixture());
    let request = resolved_request(1, inner.cluster.revision, begin_action(1));
    assert_refused(
        &apply_at(&mut inner, &request, client(20)),
        ManageClusterResult::ActivationLevelMismatch,
    );
    assert!(inner.cluster.migration.is_empty());
}

#[test]
fn given_an_import_when_preparing_and_opening_should_walk_its_phases_on_an_empty_cluster() {
    let (mut inner, mut op) = activated();
    let request = resolved_request(1, inner.cluster.revision, import_action());
    assert_refused(
        &apply_at(&mut inner, &request, client(op)),
        ManageClusterResult::ImportNotEmpty,
    );
    inner.items = StampedSlab::default();
    let import = reply(&apply_at(&mut inner, &request, client(op))).operation_id;
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::ImportClosed);
    op += 1;
    let open_early = resolved_request(
        2,
        inner.cluster.revision,
        WireClusterAction::OpenImport {
            operation_id: import,
            evidence: [9; MIGRATION_DIGEST_SIZE],
            signature: signed_opening(import, [9; MIGRATION_DIGEST_SIZE]),
        },
    );
    assert_refused(
        &apply_at(&mut inner, &open_early, client(op)),
        ManageClusterResult::OperationActive,
    );
    let prepare = resolved_request(
        3,
        inner.cluster.revision,
        WireClusterAction::PrepareImport {
            operation_id: import,
            target_root: [8; MIGRATION_DIGEST_SIZE],
        },
    );
    committed(&apply_at(&mut inner, &prepare, client(op)));
    op += 1;
    let open = resolved_request(
        4,
        inner.cluster.revision,
        WireClusterAction::OpenImport {
            operation_id: import,
            evidence: [9; MIGRATION_DIGEST_SIZE],
            signature: signed_opening(import, [9; MIGRATION_DIGEST_SIZE]),
        },
    );
    committed(&apply_at(&mut inner, &open, client(op)));
    let operation = inner.cluster.migration.operation(import).expect("import");
    assert_eq!(
        operation.import().expect("record").phase,
        ImportPhase::Opened
    );
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::Open);
    assert_eq!(inner.cluster.migration.generation_floor(), 1);
    assert!(inner.cluster.validate().is_ok());
}

#[test]
fn given_each_gate_when_classifying_catalog_operations_should_refuse_them_from_capture_on() {
    let catalog = [
        Operation::CreateStream,
        Operation::UpdateStreamResolved,
        Operation::DeleteStream,
        Operation::CreateTopic,
        Operation::CreateTopicWithAssignments,
        Operation::UpdateTopicResolved,
        Operation::DeleteTopic,
        Operation::CreatePartitions,
        Operation::CreatePartitionsWithAssignments,
        Operation::DeletePartitions,
        Operation::BindClusterNode,
        Operation::CompleteLifecycle,
        Operation::ShadowTopic,
        Operation::RetireGeoOrigin,
        Operation::UpdateResource,
        Operation::RewrapStreamKeys,
        Operation::ChangePassword,
        Operation::CreateUser,
        Operation::DeleteUser,
        Operation::UpdateUserResolved,
        Operation::UpdatePermissions,
        Operation::CreatePersonalAccessToken,
        Operation::DeletePersonalAccessToken,
        Operation::CreateConsumerGroup,
        Operation::DeleteConsumerGroup,
        Operation::TruncatePartition,
        Operation::DeleteSegments,
        Operation::TransitionPartitionHistory,
        Operation::RetireConsumerGroupOwners,
    ];
    for operation in catalog {
        assert_eq!(
            migration_class(operation),
            MigrationClass::Catalog,
            "{operation:?}"
        );
        for gate in [MigrationGate::CatalogFrozen, MigrationGate::Sealed] {
            assert!(gate.refuses(MigrationClass::Catalog));
        }
        assert!(!MigrationGate::Open.refuses(migration_class(operation)));
    }
}

#[test]
fn given_each_gate_when_classifying_traffic_should_refuse_it_only_once_sealed() {
    let traffic = [
        Operation::SendMessages,
        Operation::StoreConsumerOffset,
        Operation::DeleteConsumerOffset,
        Operation::JoinConsumerGroup,
        Operation::LeaveConsumerGroup,
        Operation::RemoveConsumerGroupMember,
        Operation::CompleteConsumerGroupRevocation,
        Operation::InstallConsumerGroupOwner,
        Operation::RollSegment,
    ];
    for operation in traffic {
        let class = migration_class(operation);
        assert_eq!(class, MigrationClass::Traffic, "{operation:?}");
        assert!(!MigrationGate::Open.refuses(class));
        assert!(!MigrationGate::CatalogFrozen.refuses(class));
        assert!(MigrationGate::Sealed.refuses(class));
        assert!(MigrationGate::ImportClosed.refuses(class));
    }
}

#[test]
fn given_each_gate_when_classifying_control_should_never_refuse_it() {
    let control = [
        Operation::Reserved,
        Operation::Register,
        Operation::NonReplicated,
        Operation::Logout,
        Operation::FinalizeSession,
        Operation::ManageCluster,
        Operation::ManageClusterResolved,
        Operation::ReportClusterTransition,
        Operation::RetireSession,
        Operation::StateMachineCommand,
    ];
    for operation in control {
        assert_eq!(
            migration_class(operation),
            MigrationClass::Control,
            "{operation:?}"
        );
        for gate in [
            MigrationGate::Open,
            MigrationGate::CatalogFrozen,
            MigrationGate::Sealed,
            MigrationGate::ImportClosed,
        ] {
            assert!(!gate.refuses(MigrationClass::Control));
        }
    }
}

#[test]
fn given_no_migration_when_gating_should_refuse_nothing() {
    let state = MigrationState::default();
    assert_eq!(state.gate(), MigrationGate::Open);
    for code in 0..=u8::MAX {
        if let Ok(operation) = bytemuck::checked::try_cast::<u8, Operation>(code) {
            assert!(!state.refuses(operation), "{operation:?}");
        }
    }
}

#[test]
fn given_a_capturing_export_when_applying_should_refuse_a_catalog_change_and_admit_a_join() {
    let (mut inner, op) = activated();
    assert_eq!(begin(&mut inner, 1, 1, op), op);
    let users = Users::default();
    users.ensure_root_user("iggy", "hash");
    let streams: Streams = inner.into();
    let mux = MuxStateMachine::new(variadic!(users, streams));
    let body = CreateStreamRequest {
        name: WireName::new("late").expect("name"),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let refused = mux
        .gated_update(prepare(op + 1, Operation::CreateStream, &body))
        .expect("apply");
    assert_eq!(refused.code, IggyError::ClusterOperationActive.as_code());
    assert!(crate::stm::result::result_code_recognized(
        Operation::CreateStream,
        refused.code
    ));
    assert!(crate::stm::result::result_code_recognized(
        Operation::JoinConsumerGroup,
        refused.code
    ));
}

#[test]
fn given_a_capturing_export_when_reading_ready_retention_floors_should_hold_every_floor() {
    let (mut inner, op) = activated();
    let partition = &inner.items[0].topics[0].partitions[0];
    let (incarnation, configuration_epoch) =
        (partition.created_revision, partition.configuration_epoch);
    for node in 0..3 {
        let start = ReportClusterTransitionRequest::RetentionStart {
            namespace: IggyNamespace::new(0, 0, 0).inner(),
            incarnation,
            configuration_epoch,
            node,
            start_offset: 20,
        };
        assert_eq!(report(&mut inner, start, op + u64::from(node)).code, 0);
    }
    assert_eq!(inner.ready_retention_floors(3).len(), 1);

    let _export = begin(&mut inner, 1, 1, op + 3);
    assert_eq!(
        inner.ready_retention_floors(3),
        Vec::<RetentionFloor>::new()
    );
}

#[test]
fn given_an_active_export_when_changing_source_membership_should_refuse_without_change() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    for sealed in [false, true] {
        if sealed {
            op += 1;
            seal(&mut inner, 2, export, op);
        }
        for (request_id, action) in [
            WireClusterAction::EvacuateNode { node: 2 },
            WireClusterAction::MaintainNode { node: 1 },
            WireClusterAction::ReplaceNode { node: 1, spare: 3 },
            WireClusterAction::RedistributeNodes {
                nodes: vec![0, 1, 2],
            },
            WireClusterAction::RemoveMetadataVoter {
                node: 2,
                primary_node: 0,
            },
        ]
        .into_iter()
        .zip(0x500 + u128::from(sealed) * 0x10..)
        .map(|(action, request_id)| (request_id, action))
        {
            let migration = inner.cluster.migration.clone();
            let revision = inner.cluster.revision;
            let request = resolved_request(request_id, revision, action);
            assert_refused(
                &apply_at(&mut inner, &request, client(op + 1)),
                ManageClusterResult::OperationActive,
            );
            assert_eq!(inner.cluster.migration, migration);
            assert_eq!(inner.cluster.revision, revision);
        }
    }
}

#[test]
fn given_migration_state_when_snapshotting_should_stamp_format_30_and_round_trip() {
    let (mut inner, op) = activated();
    let before: Streams = inner.clone().into();
    let activated_snapshot = IggySnapshot::create(&before, op - 1, 0).expect("snapshot");
    assert_eq!(
        activated_snapshot.snapshot().version,
        ACTIVATED_SNAPSHOT_FORMAT_VERSION
    );
    assert_eq!(begin(&mut inner, 1, 1, op), op);
    let expected = inner.cluster.migration.clone();
    let streams: Streams = inner.into();
    let mut snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
    snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
    assert_eq!(
        snapshot.snapshot().version,
        MIGRATION_SNAPSHOT_FORMAT_VERSION
    );
    let decoded = MetadataSnapshot::decode(&snapshot.encode().expect("encode")).expect("decode");
    assert_eq!(
        decoded.streams.as_ref().expect("streams").cluster.migration,
        expected
    );
    let mut unstamped = decoded.clone();
    unstamped.version = ACTIVATED_SNAPSHOT_FORMAT_VERSION;
    assert!(matches!(
        MetadataSnapshot::decode(&unstamped.encode().expect("encode")),
        Err(SnapshotError::InvalidState(_))
    ));
    let mut missing = decoded;
    missing.streams.as_mut().expect("streams").cluster.migration = MigrationState::default();
    assert!(matches!(
        MetadataSnapshot::decode(&missing.encode().expect("encode")),
        Err(SnapshotError::InvalidState(_))
    ));
}

#[test]
fn given_a_fixed_attestation_when_authenticating_should_match_the_keyed_blake3_vector() {
    let proof = MigrationAttestationResponse {
        operation_id: 9,
        slot: 2,
        disk: 3,
        boot: 4,
        decision_op: 5,
        decision_checksum: 6,
        configuration_epoch: 7,
        decision_digest: [8; 32],
        challenge: [31; 32],
        mac: [
            199, 2, 228, 221, 238, 131, 163, 85, 241, 210, 169, 188, 26, 173, 153, 22, 200, 45, 46,
            96, 53, 152, 16, 135, 229, 158, 118, 193, 103, 156, 110, 2,
        ],
    };
    assert_eq!(
        *blake3::keyed_hash(&[3; 32], &proof.signed_bytes()).as_bytes(),
        proof.mac
    );
}

#[test]
fn given_an_undecided_export_when_attesting_should_refuse_until_the_decision_applies() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    assert_eq!(
        inner
            .cluster
            .migration
            .attest(export + 1, NODE, CHALLENGE, &[7; 32]),
        Err(MigrationError::OperationNotFound)
    );
    assert_eq!(
        inner
            .cluster
            .migration
            .attest(export, NODE, CHALLENGE, &[7; 32]),
        Err(MigrationError::OutOfOrder)
    );
    op += 1;
    let abort = decide_request(2, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    let attestation = inner
        .cluster
        .migration
        .attest(export, NODE, CHALLENGE, &[7; 32])
        .expect("decided");
    assert_eq!(attestation.decision_op, op);
    assert_eq!(attestation.challenge, CHALLENGE);
    assert_eq!(
        Some(attestation.decision_digest),
        inner
            .cluster
            .migration
            .operation(export)
            .and_then(MigrationOperation::decision_digest)
    );
    assert_eq!(
        attestation.mac,
        *blake3::keyed_hash(&[7; 32], &attestation.signed_bytes()).as_bytes()
    );
}

#[test]
fn given_a_decision_when_attesting_with_other_keys_or_challenges_should_bind_both() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    let abort = decide_request(2, &inner, export, WireMigrationDecision::Abort);
    committed(&apply_at(&mut inner, &abort, checksummed(op)));
    let migration = &inner.cluster.migration;
    let first = migration
        .attest(export, NODE, CHALLENGE, &[7; 32])
        .expect("decided");
    let other_key = migration
        .attest(export, NODE, CHALLENGE, &[8; 32])
        .expect("decided");
    let other_challenge = migration
        .attest(export, NODE, [10; MIGRATION_DIGEST_SIZE], &[7; 32])
        .expect("decided");
    let other_node = migration
        .attest(
            export,
            AttestingNode { slot: 2, ..NODE },
            CHALLENGE,
            &[7; 32],
        )
        .expect("decided");
    assert_ne!(first.mac, other_key.mac);
    assert_ne!(first.mac, other_challenge.mac);
    assert_ne!(first.mac, other_node.mac);
    assert_eq!(first.decision_digest, other_node.decision_digest);
}

/// [`learner_fixture`] with persisted durability and release level 2
/// published, and the next free op.
fn activated() -> (StreamsInner, u64) {
    let mut inner = persisted(learner_fixture());
    let activate = resolved_request(
        91,
        inner.cluster.revision,
        WireClusterAction::ActivateRelease {
            source_level: 1,
            target_level: TARGET_RELEASE_LEVEL,
        },
    );
    let generation = reply(&apply_at(&mut inner, &activate, client(20))).operation_id;
    let operation = inner
        .cluster
        .activation
        .active()
        .expect("activation")
        .clone();
    let authorize = ReportClusterTransitionRequest::AuthorizeActivation {
        generation,
        inventory_digest: operation.inventory_digest(),
    };
    assert_eq!(report(&mut inner, authorize, 21).code, 0);
    let metadata_barrier = ActivationBarrier {
        op: 22,
        checksum: 19,
    };
    let order = ReportClusterTransitionRequest::OrderMetadataActivationBarrier { generation };
    let context = ApplyContext {
        metadata_op: metadata_barrier.op,
        prepare_checksum: metadata_barrier.checksum,
        ..ApplyContext::default()
    };
    assert_eq!(apply_at(&mut inner, &order, context).code, 0);
    let mut op = metadata_barrier.op;
    for (key, group) in operation.groups {
        let barrier = if key.namespace == METADATA_GROUP {
            metadata_barrier
        } else {
            ActivationBarrier { op: 5, checksum: 7 }
        };
        for member in group.participants {
            op += 1;
            let crossed = ReportClusterTransitionRequest::ActivationCrossed {
                generation,
                namespace: key.namespace,
                incarnation: key.incarnation,
                configuration_epoch: key.configuration_epoch,
                node: member.slot,
                disk: u128::from(member.disk),
                barrier_op: barrier.op,
                barrier_checksum: barrier.checksum,
            };
            assert_eq!(report(&mut inner, crossed, op).code, 0, "{:?}", member.role);
        }
    }
    op += 1;
    let finish = ReportClusterTransitionRequest::FinishActivation { generation };
    assert_eq!(report(&mut inner, finish, op).code, 0);
    assert_eq!(inner.cluster.activation.level(), TARGET_RELEASE_LEVEL);
    let _: ActivationRole = ActivationRole::Voter;
    (inner, op + 1)
}

fn persisted(mut inner: StreamsInner) -> StreamsInner {
    inner.cluster.migration.local_cluster = Some(LOCAL_CLUSTER);
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0];
    topic.resolved.runtime.durability = Durability::Persisted;
    topic.resolved.runtime.consumer_offset_durability = Durability::Persisted;
    inner
}

fn begin(inner: &mut StreamsInner, request_id: u128, generation: u64, op: u64) -> u64 {
    let request = resolved_request(request_id, inner.cluster.revision, begin_action(generation));
    let export = reply(&apply_at(inner, &request, client(op))).operation_id;
    assert_eq!(export, op);
    export
}

fn begin_action(generation: u64) -> WireClusterAction {
    WireClusterAction::BeginUntrimmedMigration {
        verifier: Some(
            MigrationOpening::verification_key(&SIGNING_SEED)
                .unwrap()
                .into(),
        ),
        migration_id: MIGRATION_ID,
        generation,
        target_cluster: TARGET_CLUSTER,
    }
}

fn legacy_begin_action(generation: u64) -> WireClusterAction {
    WireClusterAction::BeginMigration {
        verifier: Some(
            MigrationOpening::verification_key(&SIGNING_SEED)
                .unwrap()
                .into(),
        ),
        migration_id: MIGRATION_ID,
        generation,
        target_cluster: TARGET_CLUSTER,
    }
}

fn opening(operation_id: u64, evidence: MigrationDigest) -> MigrationOpening {
    MigrationOpening {
        migration_id: MigrationId::try_from(MIGRATION_ID).expect("migration"),
        generation: 1,
        source_cluster: TARGET_CLUSTER.into(),
        target_cluster: LOCAL_CLUSTER.into(),
        manifest: [4; MIGRATION_DIGEST_SIZE].into(),
        operation_id,
        target_root: [8; MIGRATION_DIGEST_SIZE].into(),
        fence_root: MigrationOpening::fence_root([]),
        evidence: evidence.into(),
    }
}

fn signed_opening(operation_id: u64, evidence: MigrationDigest) -> [u8; 64] {
    opening(operation_id, evidence)
        .sign(&SIGNING_SEED)
        .expect("sign")
        .into()
}

fn import_action() -> WireClusterAction {
    WireClusterAction::BeginImport {
        migration_id: MIGRATION_ID,
        generation: 1,
        source_cluster: TARGET_CLUSTER,
        manifest: [4; MIGRATION_DIGEST_SIZE],
        verification_key: MigrationOpening::verification_key(&SIGNING_SEED)
            .expect("public key")
            .into(),
    }
}

#[track_caller]
fn committed(reply: &ApplyReply) {
    assert_eq!(reply.code, 0, "refused with {}", reply.code);
}

fn seal(inner: &mut StreamsInner, request_id: u128, operation_id: u64, op: u64) {
    let request = seal_request(request_id, inner, operation_id);
    committed(&apply_at(inner, &request, client(op)));
}

fn seal_request(
    request_id: u128,
    inner: &StreamsInner,
    operation_id: u64,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        inner.cluster.revision,
        WireClusterAction::SealMigration {
            deadline_us: None,
            operation_id,
        },
    )
}

fn decide_request(
    request_id: u128,
    inner: &StreamsInner,
    operation_id: u64,
    decision: WireMigrationDecision,
) -> ManageClusterResolvedRequest {
    resolved_request(
        request_id,
        inner.cluster.revision,
        WireClusterAction::DecideMigration {
            operation_id,
            proof: if let WireMigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            } = decision
                && let Some(operation) = inner.cluster.migration.operation(operation_id)
                && let Some(export) = operation.export()
            {
                let groups = &export.groups;
                Some(
                    MigrationSignature::sign_preparation(
                        &SIGNING_SEED,
                        &MigrationOpening {
                            migration_id: MigrationId::try_from(operation.migration_id).unwrap(),
                            generation: operation.generation,
                            source_cluster: LOCAL_CLUSTER.into(),
                            target_cluster: TARGET_CLUSTER.into(),
                            manifest: final_manifest.into(),
                            operation_id,
                            target_root: target_root.into(),
                            fence_root: MigrationOpening::fence_root(groups.iter().filter_map(
                                |(key, group)| {
                                    group.seal.map(|seal| {
                                        (key.namespace, seal.start_offset, seal.end_offset)
                                    })
                                },
                            )),
                            evidence: evidence.into(),
                        },
                    )
                    .unwrap()
                    .into(),
                )
            } else {
                None
            },
            decision,
        },
    )
}

const fn grant(final_manifest: MigrationDigest) -> WireMigrationDecision {
    WireMigrationDecision::Grant {
        evidence: [1; MIGRATION_DIGEST_SIZE],
        final_manifest,
        target_root: [2; MIGRATION_DIGEST_SIZE],
    }
}

fn checksummed(op: u64) -> ApplyContext {
    ApplyContext {
        prepare_checksum: 0xdec1_5100,
        ..client(op)
    }
}

fn seal_every_group(inner: &mut StreamsInner, export: u64, mut op: u64) -> u64 {
    let groups = inner
        .cluster
        .migration
        .operation(export)
        .and_then(MigrationOperation::export)
        .expect("export")
        .groups
        .clone();
    for (key, group) in groups {
        for member in group.participants {
            op += 1;
            let receipt = sealed(export, key, member.slot, u128::from(member.disk), 9);
            assert_eq!(report(inner, receipt, op).code, 0);
        }
    }
    op
}

const fn sealed(
    operation_id: u64,
    key: ActivationGroupKey,
    node: u8,
    disk: u128,
    seal_op: u64,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::MigrationSealed {
        operation_id,
        namespace: key.namespace,
        incarnation: key.incarnation,
        configuration_epoch: key.configuration_epoch,
        node,
        disk,
        seal_op,
        seal_checksum: SEAL_CHECKSUM,
        start_offset: 0,
        end_offset: 0,
    }
}

const fn unseal(
    operation_id: u64,
    key: ActivationGroupKey,
    unseal_op: u64,
) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::MigrationUnsealed {
        operation_id,
        namespace: key.namespace,
        incarnation: key.incarnation,
        configuration_epoch: key.configuration_epoch,
        node: 0,
        unseal_op,
    }
}

fn phase(inner: &StreamsInner, export: u64) -> ExportPhase {
    inner
        .cluster
        .migration
        .operation(export)
        .and_then(MigrationOperation::export)
        .expect("export")
        .phase
}

fn final_manifest(inner: &StreamsInner, export: u64) -> MigrationDigest {
    inner
        .cluster
        .migration
        .operation(export)
        .and_then(MigrationOperation::export)
        .and_then(|record| record.final_manifest)
        .expect("final manifest")
}

fn frozen_groups(inner: &StreamsInner, export: u64) -> Vec<ActivationGroupKey> {
    inner
        .cluster
        .migration
        .operation(export)
        .and_then(MigrationOperation::export)
        .expect("export")
        .groups
        .keys()
        .copied()
        .collect()
}

fn first_group(inner: &StreamsInner, export: u64) -> (ActivationGroupKey, FrozenGroup) {
    let groups = &inner
        .cluster
        .migration
        .operation(export)
        .and_then(MigrationOperation::export)
        .expect("export")
        .groups;
    let (key, group) = groups.first_key_value().expect("a frozen group");
    (*key, group.clone())
}

fn prepare(op: u64, operation: Operation, body: &[u8]) -> Message<PrepareHeader> {
    let total = PREPARE_HEADER_SIZE + body.len();
    let mut buffer = Owned::<4096>::zeroed(total);
    {
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..PREPARE_HEADER_SIZE],
        );
        header.command = Command::Prepare;
        header.operation = operation;
        header.op = op;
        header.commit = op.saturating_sub(1);
        header.retry_capacity = u32::try_from(consensus::CLIENTS_TABLE_MAX).unwrap();
        header.checksum_body = u128::from(iggy_common::calculate_checksum(body));
        header.size = u32::try_from(total).expect("size");
    }
    buffer.as_mut_slice()[PREPARE_HEADER_SIZE..].copy_from_slice(body);
    Message::try_from(buffer).expect("prepare")
}

#[test]
fn given_producer_history_when_reporting_a_frozen_copy_should_name_it_after_snapshot_restore() {
    let (mut inner, op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    seal(&mut inner, 2, export, op + 1);
    let operation = inner.cluster.migration.operation(export).expect("export");
    let (key, group) = operation
        .export()
        .expect("record")
        .groups
        .last_key_value()
        .expect("group");
    let key = *key;
    let member = group.participants[2];
    let disk = u128::from(member.disk);
    let producer = |disk| ReportClusterTransitionRequest::MigrationProducerState {
        operation_id: export,
        namespace: key.namespace,
        incarnation: key.incarnation,
        configuration_epoch: key.configuration_epoch,
        node: member.slot,
        disk,
    };
    assert_eq!(
        report(&mut inner, producer(0xdead), op + 2).code,
        u32::from(ReportClusterTransitionResult::TransitionMismatch)
    );
    assert_eq!(report(&mut inner, producer(disk), op + 3).code, 0);
    assert_eq!(report(&mut inner, producer(disk), op + 4).code, 0);
    assert_eq!(inner.cluster.revision, op + 3);
    assert!(inner.cluster.validate().is_ok());
    let streams: Streams = inner.clone().into();
    let mut snapshot = IggySnapshot::create(&streams, op + 4, 0).expect("snapshot");
    snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
    let decoded = MetadataSnapshot::decode(&snapshot.encode().expect("encode")).expect("decode");
    assert_eq!(decoded.version, MIGRATION_SNAPSHOT_FORMAT_VERSION);
    let state = decoded.streams.expect("streams").cluster.migration;
    let status = WireMigrationStatus::from(state.operation(export).expect("restored export"));
    assert_eq!(status.receipts_present, 0);
    assert_eq!(
        status.blocker,
        Some(WireMigrationBlocker {
            reason: WireMigrationBlockerReason::ProducerState,
            namespace: key.namespace,
            incarnation: key.incarnation,
            configuration_epoch: key.configuration_epoch,
            node_id: member.slot,
            disk,
        })
    );
    let client = ClusterMigrationStatus::try_from(status).expect("SDK status");
    assert_eq!(
        client.blocker.expect("client blocker").reason,
        ClusterMigrationBlockerReason::ProducerState
    );
    inner.cluster.migration = state;
    let receipt = sealed(export, key, member.slot, disk, 9);
    assert_eq!(report(&mut inner, receipt, op + 5).code, 0);
    assert_eq!(report(&mut inner, producer(disk), op + 6).code, 0);
    let status =
        WireMigrationStatus::from(inner.cluster.migration.operation(export).expect("export"));
    assert_eq!(status.receipts_present, 1);
    assert_eq!(
        status.blocker.expect("another copy").reason,
        WireMigrationBlockerReason::Seal
    );
}

#[test]
fn given_frozen_groups_before_producer_reports_when_restoring_should_default_to_no_blockers() {
    let (mut inner, op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    let (_, group) = first_group(&inner, export);
    let bytes = rmp_serde::to_vec(&(
        &group.participants,
        group.seal,
        group.sealed_slots,
        group.unsealed_op,
    ))
    .expect("encode");
    assert_eq!(
        rmp_serde::from_slice::<FrozenGroup>(&bytes).expect("earlier group"),
        group
    );
    let mut inconsistent = group;
    inconsistent.producer_slots = 1 << 31;
    assert!(!inconsistent.is_valid());
}

#[test]
fn given_too_many_groups_on_a_topic_when_beginning_export_should_keep_the_catalog_open() {
    let (mut inner, op) = activated();
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0];
    for id in 0..=u64::try_from(MAX_IMPORTED_CONSUMER_GROUPS).expect("limit") {
        let _previous = topic.consumer_groups.insert(
            id,
            Box::new(ConsumerGroup::new(id, format!("group-{id}").into())),
        );
    }
    let request = resolved_request(1, inner.cluster.revision, begin_action(1));
    assert_refused(
        &apply_at(&mut inner, &request, client(op)),
        ManageClusterResult::MigrationUnsupportedProfile,
    );
    assert!(inner.cluster.migration.is_empty());
}

#[test]
fn given_unequal_local_starts_when_reporting_the_same_seal_should_expose_the_range_conflict() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    let (key, group) = first_group(&inner, export);
    for (index, member) in group.participants.iter().enumerate() {
        op += 1;
        let mut receipt = sealed(export, key, member.slot, u128::from(member.disk), 9);
        let ReportClusterTransitionRequest::MigrationSealed {
            start_offset,
            end_offset,
            ..
        } = &mut receipt
        else {
            panic!("seal receipt");
        };
        *start_offset = if index == 1 { 10 } else { 0 };
        *end_offset = 20;
        let expected = if index == 1 {
            u32::from(ReportClusterTransitionResult::TransitionMismatch)
        } else {
            0
        };
        assert_eq!(report(&mut inner, receipt, op).code, expected);
    }
    let status = WireMigrationStatus::from(inner.cluster.migration.operation(export).unwrap());
    assert_eq!(phase(&inner, export), ExportPhase::Sealing);
    assert_eq!(inner.cluster.migration.gate(), MigrationGate::Sealed);
    assert_eq!(status.receipts_present, 2);
    let blocker = status.blocker.expect("range conflict blocker");
    assert_eq!(blocker.reason, WireMigrationBlockerReason::RangeConflict);
    assert_eq!(blocker.node_id, group.participants[1].slot);
}

#[test]
fn given_non_root_user_committed_entry_when_replaying_migration_should_apply_deterministically() {
    let (mut inner, op) = activated();
    let request = resolved_request(1, inner.cluster.revision, begin_action(1));
    committed(&apply_at(&mut inner, &request, non_root_client(op)));
    assert_eq!(phase(&inner, op), ExportPhase::Capturing);

    let seal_req = resolved_request(
        2,
        inner.cluster.revision,
        WireClusterAction::SealMigration {
            deadline_us: None,
            operation_id: op,
        },
    );
    committed(&apply_at(&mut inner, &seal_req, non_root_client(op + 1)));
    assert_eq!(phase(&inner, op), ExportPhase::Sealing);
}

#[test]
fn given_a_sealed_export_when_expiring_should_require_its_deadline_and_every_unseal() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    let deadline = 2_000_000;
    let request = resolved_request(
        2,
        inner.cluster.revision,
        WireClusterAction::SealMigration {
            operation_id: export,
            deadline_us: Some(deadline),
        },
    );
    committed(&apply_at(&mut inner, &request, client(op)));
    assert!(
        inner
            .cluster
            .migration
            .expired_export(deadline - 1)
            .is_none()
    );
    let expiry = inner
        .cluster
        .migration
        .expired_export(deadline)
        .expect("due");
    let context = ApplyContext {
        metadata_op: op + 1,
        prepare_checksum: 44,
        ..ApplyContext::default()
    };
    assert!(
        inner
            .cluster
            .expire_migration(&expiry, &context, deadline - 1)
            .is_err()
    );
    let mut stale = expiry;
    if let ReportClusterTransitionRequest::MigrationExpired { generation, .. } = &mut stale {
        *generation += 1;
    }
    assert!(
        inner
            .cluster
            .expire_migration(&stale, &context, deadline)
            .is_err()
    );
    inner
        .cluster
        .expire_migration(&expiry, &context, deadline)
        .expect("abort");
    assert!(
        inner
            .cluster
            .expire_migration(&expiry, &context, deadline)
            .is_err()
    );
    op += 1;
    for key in frozen_groups(&inner, export) {
        assert_eq!(phase(&inner, export), ExportPhase::Aborting);
        assert_eq!(inner.cluster.migration.gate(), MigrationGate::Sealed);
        op += 1;
        assert_eq!(report(&mut inner, unseal(export, key, op), op).code, 0);
    }
    assert_eq!(phase(&inner, export), ExportPhase::Aborted);
}

#[test]
fn given_a_sealed_export_when_granting_without_the_bound_proof_should_keep_the_source_sealed() {
    let (mut inner, op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    seal(&mut inner, 2, export, op + 1);
    let next = seal_every_group(&mut inner, export, op + 1) + 1;
    let valid = decide_request(3, &inner, export, grant(final_manifest(&inner, export)));
    for replacement in [None, Some([0; 64]), Some([4; 64])] {
        let mut request = valid.clone();
        let WireClusterAction::DecideMigration { proof, .. } = &mut request.request.action else {
            panic!("grant")
        };
        *proof = replacement;
        assert_refused(
            &apply_at(&mut inner, &request, checksummed(next)),
            ManageClusterResult::ImportSignatureInvalid,
        );
        assert_eq!(phase(&inner, export), ExportPhase::Sealed);
    }
    committed(&apply_at(&mut inner, &valid, checksummed(next + 1)));
    assert_eq!(phase(&inner, export), ExportPhase::Granted);
}

#[test]
fn given_a_legacy_unsigned_decide_migration_when_replaying_without_verifier_should_grant_while_signed_kind_refuses()
 {
    let (mut inner, op) = activated();
    let begin_unsigned = resolved_request(
        30,
        inner.cluster.revision,
        WireClusterAction::BeginMigration {
            verifier: None,
            migration_id: MIGRATION_ID,
            generation: 1,
            target_cluster: TARGET_CLUSTER,
        },
    );
    let export = op;
    committed(&apply_at(&mut inner, &begin_unsigned, client(export)));
    seal(&mut inner, 31, export, export + 1);
    let next = seal_every_group(&mut inner, export, export + 1) + 1;
    let manifest = final_manifest(&inner, export);
    let decision = WireMigrationDecision::Grant {
        evidence: [1; 32],
        final_manifest: manifest,
        target_root: [3; 32],
    };

    let signed_without_proof = resolved_request(
        32,
        inner.cluster.revision,
        WireClusterAction::DecideSignedMigration {
            proof: None,
            operation_id: export,
            decision,
        },
    );
    assert_refused(
        &apply_at(&mut inner, &signed_without_proof, checksummed(next)),
        ManageClusterResult::ImportSignatureInvalid,
    );
    assert_eq!(phase(&inner, export), ExportPhase::Sealed);

    let legacy_unsigned = resolved_request(
        33,
        inner.cluster.revision,
        WireClusterAction::DecideMigration {
            proof: None,
            operation_id: export,
            decision,
        },
    );
    committed(&apply_at(
        &mut inner,
        &legacy_unsigned,
        checksummed(next + 1),
    ));
    assert_eq!(phase(&inner, export), ExportPhase::Granted);
}

#[test]
fn given_aborted_export_when_copy_moves_away_or_unseals_should_clear_pending_unseal_acks() {
    let (mut inner, mut op) = activated();
    let export = begin(&mut inner, 1, 1, op);
    op += 1;
    seal(&mut inner, 2, export, op);
    op += 1;
    let abort_req = resolved_request(
        3,
        inner.cluster.revision,
        WireClusterAction::DecideSignedMigration {
            proof: None,
            operation_id: export,
            decision: WireMigrationDecision::Abort,
        },
    );
    committed(&apply_at(&mut inner, &abort_req, checksummed(op)));
    op += 1;
    let groups: Vec<(ActivationGroupKey, Vec<ActivationBinding>)> = inner
        .cluster
        .migration
        .operation(export)
        .expect("export")
        .export()
        .expect("export")
        .groups
        .iter()
        .map(|(&key, group)| (key, group.participants.clone()))
        .collect();
    assert_ne!(groups.len(), 0);
    let unseal_for =
        |key: ActivationGroupKey, slot: u8| ReportClusterTransitionRequest::MigrationUnsealed {
            operation_id: export,
            namespace: key.namespace,
            incarnation: key.incarnation,
            configuration_epoch: key.configuration_epoch,
            node: slot,
            unseal_op: 40,
        };
    for &(key, ref participants) in &groups {
        assert_eq!(
            report(&mut inner, unseal_for(key, participants[0].slot), op).code,
            0
        );
        op += 1;
    }
    assert_eq!(phase(&inner, export), ExportPhase::Aborted);
    assert!(inner.cluster.migration.has_pending_unseal_acks());

    let (first_key, ref first_participants) = groups[0];
    let backup = first_participants[1];
    let local = [LocalUnseal {
        namespace: first_key.namespace,
        incarnation: first_key.incarnation,
        operation_id: export,
        op: 40,
    }];
    // The backup froze a disk the primary later replaced, so its participant
    // disk no longer matches the node reporting the unseal. Matching by slot
    // keeps the pending ack visible, where matching the frozen disk hid it.
    assert_ne!(backup.disk, first_participants[0].disk);
    assert_eq!(
        inner
            .cluster
            .migration
            .pending_unseal_acks_for(backup.slot, &local, 1),
        vec![(export, first_key, 40)]
    );
    assert_eq!(
        inner
            .cluster
            .migration
            .pending_unseal_acks_for(backup.slot, &local, 0),
        Vec::new()
    );

    // Every remaining participant either reports its unseal or releases its copy on move.
    for &(key, ref participants) in &groups {
        assert_eq!(
            report(&mut inner, unseal_for(key, participants[1].slot), op).code,
            0
        );
        op += 1;
        inner.cluster.migration.release_partition_copy(
            key.namespace,
            key.incarnation,
            participants[2].slot,
        );
    }
    assert!(!inner.cluster.migration.has_pending_unseal_acks());
    let moved = first_participants[2];
    assert_eq!(
        inner
            .cluster
            .migration
            .pending_unseal_acks_for(moved.slot, &local, 16),
        Vec::new()
    );
}
