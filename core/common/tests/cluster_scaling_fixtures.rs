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

//! Cross-language contract vectors for horizontal scaling: binary 105/110/700/701/702,
//! protocol 0.12.3/0.12.4/0.12.5/0.12.6 status gating, HTTP JSON, BLAKE3 join grant derivation,
//! migration status that older readers treat as unknown, and numeric boundary values
//! (`2^53 + 1`, `2^63`, `u64::MAX`, upper-bit `u128`, slot 31).

#![expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "integration test builds fixed golden vectors and stops on any invariant failure"
)]

use iggy_binary_protocol::codes::{
    ATTEST_MIGRATION_CODE, GET_CLUSTER_MEMBERS_CODE, GET_CLUSTER_OPERATION_CODE,
    GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE, IMPORT_PARTITION_CODE,
    MANAGE_CLUSTER_CODE,
};
use iggy_binary_protocol::primitives::cluster::{
    CLUSTER_NODE_SLOTS, WireClusterBlocker, WireClusterObservation, WireClusterOperationKind,
    WireClusterOperationState, WireCommittedRole, WireGroupMovePhase, WireMemberIntent,
    WireMigrationPhase, WireNodeEndpoint, WireNodeStopKind, WireObserverRole, WirePlacementPhase,
    WireReachability, choices,
};
use iggy_binary_protocol::primitives::page::{WirePageCursor, WirePageQuery};
use iggy_binary_protocol::requests::cluster::{
    GetClusterMembersRequest, GetClusterOperationRequest, ManageClusterRequest,
    WireClusterOperationSelector,
};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::cluster::{
    ClusterGroupProgressResponse, ClusterMemberResponse, ClusterMembersResponse,
    ClusterOperationResponse, ManageClusterResponse, WireActivationBlocker,
    WireActivationBlockerReason, WireActivationStatus, WireGroupMovement,
    WireMetadataTransitionStatus, WireMigrationBlocker, WireMigrationBlockerReason,
    WireMigrationDecisionRecord, WireMigrationStatus, WireNodeStop, WireOperationGroup,
    WirePlacementStatus,
};
use iggy_binary_protocol::responses::messages::partition_route::{
    PartitionEpochRouteResponse, PartitionRouteResponse,
};
use iggy_binary_protocol::version::{
    IGGY_PROTOCOL_VERSION_MIN, MIGRATION_PROTOCOL, PLACEMENT_STATUS_PROTOCOL,
    RELEASE_ACTIVATION_PROTOCOL, ROUTES_BY_EPOCH, is_protocol_compatible, routes_by_epoch,
};
use iggy_binary_protocol::{WireDecode, WireEncode, WireName};
use iggy_common::{
    ActivateRelease, AdmitClusterNode, CancelClusterOperation, ClusterMembers, ClusterMutation,
    ClusterNodeEndpoint, ClusterNodeId, ClusterOperation, ClusterRequestId, EvacuateClusterNode,
    IggyError, IggyTimestamp, JoinGrantSecret, MaintainClusterNode, MoveClusterPartition,
    PromoteMetadataVoters, RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode,
};
use serde_json::{Value, json};
use std::str::FromStr;

const JS_UNSAFE_U64: u64 = 9_007_199_254_740_993; // 2^53 + 1
const I64_HIGH_BIT_U64: u64 = 9_223_372_036_854_775_808; // 2^63
const MAX_U64: u64 = u64::MAX;
const HIGH_BIT_U128: u128 = 0xfedc_ba98_7654_3210_0123_4567_89ab_cdef;
const MIGRATION_ID: u128 = 0x8000_0000_0000_0000_0000_0000_0000_0011;
const GRANT_SECRET_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
// A kind and a phase that no release defines, which readers must not mistake for known ones.
const FUTURE_KIND_CODE: u8 = 21;
const FUTURE_PHASE_CODE: u8 = 7;
const FUTURE_KIND: &str = "future_operation";
const FUTURE_PHASE: &str = "future_phase";

fn node_id(slot: u8) -> ClusterNodeId {
    ClusterNodeId::try_from(slot).expect("valid slot")
}

fn req_id() -> ClusterRequestId {
    ClusterRequestId::try_from(HIGH_BIT_U128).expect("nonzero request id")
}

fn migration_operation(
    kind: WireClusterOperationKind,
    state: WireClusterOperationState,
    observation: WireClusterObservation,
    migration: &WireMigrationStatus,
) -> ClusterOperationResponse {
    let (operation_id, node_id) = if kind == WireClusterOperationKind::MigrationImport {
        (JS_UNSAFE_U64 + 50, 31)
    } else {
        (JS_UNSAFE_U64 + 40, 4)
    };
    ClusterOperationResponse {
        operation_id,
        request_id: HIGH_BIT_U128,
        kind,
        state,
        revision: JS_UNSAFE_U64 + 45,
        node_id,
        created_at_us: 1_700_000_000_000_000,
        expires_at_us: 0,
        updated_op: JS_UNSAFE_U64 + 45,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation,
        placement: None,
        metadata: None,
        activation: None,
        migration: Some(*migration),
        groups: PageResponse {
            items: Vec::new(),
            next: None,
        },
    }
}

fn migration_hex(status: &ClusterOperationResponse) -> String {
    hex::encode(
        status
            .to_bytes_for_protocol(MIGRATION_PROTOCOL)
            .expect("0.12.6 migration"),
    )
}

fn migration_json(status: &ClusterOperationResponse) -> Value {
    serde_json::to_value(ClusterOperation::try_from(status.clone()).expect("common")).expect("json")
}

fn build_fixture() -> Value {
    let secret = JoinGrantSecret::from_str(GRANT_SECRET_HEX).expect("valid secret");
    let verifier_high = secret.verifier(HIGH_BIT_U128);
    let verifier_seven = secret.verifier(7);

    let legacy_route = PartitionRouteResponse {
        incarnation: JS_UNSAFE_U64,
        metadata_op: I64_HIGH_BIT_U64,
        view: 7,
        partitions_count: 16,
        primary_replica: 31,
    };
    let epoch_route = PartitionEpochRouteResponse {
        incarnation: JS_UNSAFE_U64,
        metadata_op: I64_HIGH_BIT_U64,
        view: 0,
        partitions_count: 16,
        primary_replica: 31,
        configuration_epoch: MAX_U64,
    };

    let members_req = GetClusterMembersRequest {
        page: WirePageQuery::default(),
    };
    let members_resp = ClusterMembersResponse {
        cluster_id: HIGH_BIT_U128,
        revision: JS_UNSAFE_U64,
        observation: WireClusterObservation {
            observer: 0,
            observer_role: WireObserverRole::Primary,
            metadata_view: 5,
            configuration_epoch: I64_HIGH_BIT_U64,
            served_at_us: 1_700_000_000_000_000,
        },
        active_operation: JS_UNSAFE_U64 + 1,
        members: PageResponse {
            items: vec![
                ClusterMemberResponse {
                    node_id: 0,
                    endpoint: WireNodeEndpoint {
                        name: WireName::new("node-0").expect("name"),
                        ip: WireName::new("10.0.0.1").expect("ip"),
                        tcp: 8090,
                        quic: 8080,
                        http: 3000,
                        websocket: 8092,
                        replica: 8091,
                    },
                    rack: Some(WireName::new("rack-a").expect("rack")),
                    intent: WireMemberIntent::Voter,
                    committed_role: WireCommittedRole::Voter,
                    storage_incarnation: HIGH_BIT_U128,
                    reachability: WireReachability::Reachable,
                    ready: true,
                    answer_age_us: 0,
                },
                ClusterMemberResponse {
                    node_id: 31,
                    endpoint: WireNodeEndpoint {
                        name: WireName::new("node-31").expect("name"),
                        ip: WireName::new("10.0.0.31").expect("ip"),
                        tcp: 8190,
                        quic: 0,
                        http: 3100,
                        websocket: 0,
                        replica: 8191,
                    },
                    rack: None,
                    intent: WireMemberIntent::Learner,
                    committed_role: WireCommittedRole::Learner,
                    storage_incarnation: u128::MAX - 1,
                    reachability: WireReachability::Unknown,
                    ready: false,
                    answer_age_us: u64::MAX,
                },
            ],
            next: Some(WirePageCursor::Id(31)),
        },
    };
    let members_common = ClusterMembers::try_from(members_resp.clone()).expect("members common");

    let op_req_active = GetClusterOperationRequest {
        selector: WireClusterOperationSelector::Active,
        page: WirePageQuery::default(),
    };
    let op_req_id = GetClusterOperationRequest {
        selector: WireClusterOperationSelector::Operation(JS_UNSAFE_U64),
        page: WirePageQuery::default(),
    };
    let op_req_request = GetClusterOperationRequest {
        selector: WireClusterOperationSelector::Request(HIGH_BIT_U128),
        page: WirePageQuery::default(),
    };

    let obs = WireClusterObservation {
        observer: 0,
        observer_role: WireObserverRole::Primary,
        metadata_view: 4,
        configuration_epoch: 2,
        served_at_us: 1_700_000_000_000_500,
    };

    let admission_status = ClusterOperationResponse {
        operation_id: JS_UNSAFE_U64,
        request_id: HIGH_BIT_U128,
        kind: WireClusterOperationKind::Admission,
        state: WireClusterOperationState::Pending,
        revision: JS_UNSAFE_U64,
        node_id: 31,
        created_at_us: 1_700_000_000_000_000,
        expires_at_us: 1_700_000_060_000_000,
        updated_op: JS_UNSAFE_U64,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::AwaitingJoiner,
        observation: obs,
        placement: None,
        metadata: None,
        activation: None,
        migration: None,
        groups: PageResponse {
            items: Vec::new(),
            next: None,
        },
    };

    let evacuation_removed_status = ClusterOperationResponse {
        operation_id: I64_HIGH_BIT_U64,
        request_id: HIGH_BIT_U128,
        kind: WireClusterOperationKind::Evacuation,
        state: WireClusterOperationState::Completed,
        revision: I64_HIGH_BIT_U64 + 5,
        node_id: 2,
        created_at_us: 1_700_000_000_000_000,
        expires_at_us: 0,
        updated_op: I64_HIGH_BIT_U64 + 5,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation: obs,
        placement: Some(WirePlacementStatus {
            phase: WirePlacementPhase::Completed,
            operation_revision: I64_HIGH_BIT_U64 + 5,
            subject_nodes: 1 << 2,
            awaiting_voters: 0,
            groups_remaining: 0,
            moves_in_flight: 0,
            moves_started: 2,
            moves_completed: 2,
            moves_abandoned: 0,
            last_progress_op: I64_HIGH_BIT_U64 + 5,
            blocked_group: None,
            blocked_node: u8::MAX,
            choices: 0,
            cancellable: false,
            stop: WireNodeStop {
                kind: WireNodeStopKind::Removed,
                node: 2,
                safe: true,
                incarnation: HIGH_BIT_U128,
                primaries: 0,
                decided_op: I64_HIGH_BIT_U64 + 5,
            },
        }),
        metadata: None,
        activation: None,
        migration: None,
        groups: PageResponse {
            items: Vec::new(),
            next: None,
        },
    };

    let maintenance_assessed_status = ClusterOperationResponse {
        operation_id: JS_UNSAFE_U64 + 10,
        request_id: HIGH_BIT_U128,
        kind: WireClusterOperationKind::Maintenance,
        state: WireClusterOperationState::InProgress,
        revision: JS_UNSAFE_U64 + 12,
        node_id: 1,
        created_at_us: 1_700_000_000_000_000,
        expires_at_us: 0,
        updated_op: JS_UNSAFE_U64 + 12,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation: obs,
        placement: Some(WirePlacementStatus {
            phase: WirePlacementPhase::Maintaining,
            operation_revision: JS_UNSAFE_U64 + 12,
            subject_nodes: 1 << 1,
            awaiting_voters: 0,
            groups_remaining: 0,
            moves_in_flight: 0,
            moves_started: 0,
            moves_completed: 0,
            moves_abandoned: 0,
            last_progress_op: JS_UNSAFE_U64 + 12,
            blocked_group: None,
            blocked_node: u8::MAX,
            choices: choices::CANCEL,
            cancellable: true,
            stop: WireNodeStop {
                kind: WireNodeStopKind::Assessed,
                node: 1,
                safe: true,
                incarnation: 0,
                primaries: 0,
                decided_op: JS_UNSAFE_U64 + 12,
            },
        }),
        metadata: None,
        activation: None,
        migration: None,
        groups: PageResponse {
            items: Vec::new(),
            next: None,
        },
    };

    let metadata_transition_status = ClusterOperationResponse {
        operation_id: JS_UNSAFE_U64 + 20,
        request_id: HIGH_BIT_U128,
        kind: WireClusterOperationKind::MetadataMembership,
        state: WireClusterOperationState::InProgress,
        revision: JS_UNSAFE_U64 + 21,
        node_id: 31,
        created_at_us: 1_700_000_000_000_000,
        expires_at_us: 0,
        updated_op: JS_UNSAFE_U64 + 21,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation: obs,
        placement: None,
        metadata: Some(WireMetadataTransitionStatus {
            phase: WireGroupMovePhase::Staging,
            target_epoch: 3,
            source_voters: 0b0111,
            target_voters: 0b0111 | (1 << 31),
            primary_node: 31,
            staged_nodes: 1 << 31,
            cut_op: 0,
            confirm_op: 0,
            required_voters: 0,
            missing_voters: 0,
        }),
        activation: None,
        migration: None,
        groups: PageResponse {
            items: Vec::new(),
            next: None,
        },
    };

    let activation_nonempty_status = ClusterOperationResponse {
        operation_id: JS_UNSAFE_U64 + 30,
        request_id: HIGH_BIT_U128,
        kind: WireClusterOperationKind::ReleaseActivation,
        state: WireClusterOperationState::InProgress,
        revision: JS_UNSAFE_U64 + 35,
        node_id: 0,
        created_at_us: 1_700_000_000_000_000,
        expires_at_us: 0,
        updated_op: JS_UNSAFE_U64 + 35,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation: obs,
        placement: None,
        metadata: None,
        activation: Some(WireActivationStatus {
            source_level: 1,
            target_level: 2,
            groups_total: 2,
            groups_crossed: 1,
            used_entries: 10,
            reserved_entries: 20,
            remaining_entries: 32_738,
            used_bytes: 4096,
            reserved_bytes: 8192,
            remaining_bytes: 16_384,
            blocker: Some(WireActivationBlocker {
                reason: WireActivationBlockerReason::DurableCrossing,
                namespace: 42,
                incarnation: 9,
                configuration_epoch: 3,
                node_id: 31,
                storage_incarnation: HIGH_BIT_U128,
            }),
        }),
        migration: None,
        groups: PageResponse {
            items: vec![
                WireOperationGroup::Activation {
                    progress: ClusterGroupProgressResponse {
                        namespace: 7,
                        created_revision: 3,
                        view: 2,
                        commit: 99,
                        age_us: 500,
                        stale: false,
                        movement: WireGroupMovement::NONE,
                    },
                    barrier_op: 101,
                    crossed: true,
                },
                WireOperationGroup::Activation {
                    progress: ClusterGroupProgressResponse {
                        namespace: 42,
                        created_revision: 9,
                        view: 1,
                        commit: 12,
                        age_us: 1_000,
                        stale: false,
                        movement: WireGroupMovement::NONE,
                    },
                    barrier_op: 0,
                    crossed: false,
                },
            ],
            next: Some(WirePageCursor::Id(42)),
        },
    };

    let capturing = WireMigrationStatus {
        migration_id: MIGRATION_ID,
        generation: I64_HIGH_BIT_U64,
        peer_cluster: HIGH_BIT_U128,
        phase: WireMigrationPhase::Capturing,
        catalog_revision: JS_UNSAFE_U64 + 44,
        groups_total: 3,
        groups_sealed: 0,
        groups_unsealed: 0,
        receipts_total: 9,
        receipts_present: 0,
        manifest: [0; 32],
        target_root: [0; 32],
        evidence: [0; 32],
        decision: None,
        blocker: None,
    };
    let sealing = WireMigrationStatus {
        phase: WireMigrationPhase::Sealing,
        groups_sealed: 1,
        receipts_present: 5,
        blocker: Some(WireMigrationBlocker {
            reason: WireMigrationBlockerReason::Seal,
            namespace: JS_UNSAFE_U64,
            incarnation: I64_HIGH_BIT_U64,
            configuration_epoch: MAX_U64,
            node_id: 31,
            disk: HIGH_BIT_U128,
        }),
        ..capturing
    };
    let sealed = WireMigrationStatus {
        phase: WireMigrationPhase::Sealed,
        groups_sealed: 3,
        receipts_present: 9,
        manifest: [0x11; 32],
        ..capturing
    };
    let granted = WireMigrationStatus {
        phase: WireMigrationPhase::Granted,
        target_root: [0x22; 32],
        evidence: [0x33; 32],
        decision: Some(WireMigrationDecisionRecord {
            grant: true,
            op: JS_UNSAFE_U64 + 45,
            checksum: HIGH_BIT_U128,
            digest: [0x44; 32],
        }),
        ..sealed
    };
    let aborting = WireMigrationStatus {
        phase: WireMigrationPhase::Aborting,
        groups_unsealed: 1,
        decision: Some(WireMigrationDecisionRecord {
            grant: false,
            op: JS_UNSAFE_U64 + 45,
            checksum: u128::MAX,
            digest: [0x55; 32],
        }),
        blocker: Some(WireMigrationBlocker {
            reason: WireMigrationBlockerReason::Unseal,
            namespace: JS_UNSAFE_U64 + 1,
            incarnation: 9,
            configuration_epoch: 3,
            node_id: 17,
            disk: u128::MAX - 1,
        }),
        ..sealed
    };
    let aborted = WireMigrationStatus {
        phase: WireMigrationPhase::Aborted,
        groups_unsealed: 3,
        blocker: None,
        ..aborting
    };
    let closed = WireMigrationStatus {
        phase: WireMigrationPhase::Closed,
        catalog_revision: 0,
        groups_total: 0,
        receipts_total: 0,
        manifest: [0x66; 32],
        ..capturing
    };
    let prepared = WireMigrationStatus {
        phase: WireMigrationPhase::Prepared,
        target_root: [0x77; 32],
        ..closed
    };
    let opened = WireMigrationStatus {
        phase: WireMigrationPhase::Opened,
        evidence: [0x88; 32],
        ..prepared
    };
    let export = |state, status| {
        migration_operation(
            WireClusterOperationKind::MigrationExport,
            state,
            obs,
            status,
        )
    };
    let import = |state, status| {
        migration_operation(
            WireClusterOperationKind::MigrationImport,
            state,
            obs,
            status,
        )
    };
    let migrations = [
        (
            "migration_export_capturing",
            export(WireClusterOperationState::InProgress, &capturing),
        ),
        (
            "migration_export_sealing",
            export(WireClusterOperationState::InProgress, &sealing),
        ),
        (
            "migration_export_sealed",
            export(WireClusterOperationState::InProgress, &sealed),
        ),
        (
            "migration_export_granted",
            export(WireClusterOperationState::Completed, &granted),
        ),
        (
            "migration_export_aborting",
            export(WireClusterOperationState::InProgress, &aborting),
        ),
        (
            "migration_export_aborted",
            export(WireClusterOperationState::Cancelled, &aborted),
        ),
        (
            "migration_import_closed",
            import(WireClusterOperationState::InProgress, &closed),
        ),
        (
            "migration_import_prepared",
            import(WireClusterOperationState::InProgress, &prepared),
        ),
        (
            "migration_import_opened",
            import(WireClusterOperationState::Completed, &opened),
        ),
    ];
    let sealing_status = &migrations[1].1;
    let sealing_bytes = sealing_status
        .to_bytes_for_protocol(MIGRATION_PROTOCOL)
        .expect("0.12.6 migration");
    let sealing_section = sealing.to_bytes();
    let status_at = sealing_bytes
        .windows(sealing_section.len())
        .position(|window| window == sealing_section.as_ref())
        .expect("migration section");
    let mut future_bytes = sealing_bytes.to_vec();
    future_bytes[24] = FUTURE_KIND_CODE;
    future_bytes[status_at + 40] = FUTURE_PHASE_CODE;
    let mut future_json = migration_json(sealing_status);
    future_json["kind"] = json!(FUTURE_KIND);
    future_json["migration"]["phase"] = json!(FUTURE_PHASE);
    let truncated_bytes = &sealing_bytes[..status_at + sealing_section.len() - 1];
    let mut operations = json!({
        "selectors": {
            "active_hex": hex::encode(op_req_active.to_bytes()),
            "operation_hex": hex::encode(op_req_id.to_bytes()),
            "request_hex": hex::encode(op_req_request.to_bytes())
        },
        "admission_0_12_3_hex": hex::encode(admission_status.to_bytes_for_protocol(IGGY_PROTOCOL_VERSION_MIN).expect("0.12.3 admission")),
        "admission_0_12_5_hex": hex::encode(admission_status.to_bytes_for_protocol(RELEASE_ACTIVATION_PROTOCOL).expect("0.12.5 admission")),
        "admission_http_json": serde_json::to_value(ClusterOperation::try_from(admission_status).expect("common")).expect("json"),
        "evacuation_removed_0_12_4_hex": hex::encode(evacuation_removed_status.to_bytes_for_protocol(PLACEMENT_STATUS_PROTOCOL).expect("0.12.4 evac")),
        "evacuation_removed_0_12_5_hex": hex::encode(evacuation_removed_status.to_bytes_for_protocol(RELEASE_ACTIVATION_PROTOCOL).expect("0.12.5 evac")),
        "evacuation_removed_http_json": serde_json::to_value(ClusterOperation::try_from(evacuation_removed_status).expect("common")).expect("json"),
        "maintenance_assessed_0_12_4_hex": hex::encode(maintenance_assessed_status.to_bytes_for_protocol(PLACEMENT_STATUS_PROTOCOL).expect("0.12.4 maint")),
        "maintenance_assessed_http_json": serde_json::to_value(ClusterOperation::try_from(maintenance_assessed_status).expect("common")).expect("json"),
        "metadata_transition_0_12_4_hex": hex::encode(metadata_transition_status.to_bytes_for_protocol(PLACEMENT_STATUS_PROTOCOL).expect("0.12.4 meta")),
        "metadata_transition_http_json": serde_json::to_value(ClusterOperation::try_from(metadata_transition_status).expect("common")).expect("json"),
        "activation_nonempty_0_12_5_hex": hex::encode(activation_nonempty_status.to_bytes_for_protocol(RELEASE_ACTIVATION_PROTOCOL).expect("0.12.5 act")),
        "activation_nonempty_http_json": serde_json::to_value(ClusterOperation::try_from(activation_nonempty_status).expect("common")).expect("json"),
        "migration_future_kind_0_12_6_hex": hex::encode(&future_bytes),
        "migration_future_kind_http_json": future_json,
        "migration_export_truncated_0_12_6_hex": hex::encode(truncated_bytes)
    });
    for (name, status) in &migrations {
        operations[format!("{name}_0_12_6_hex")] = json!(migration_hex(status));
        operations[format!("{name}_http_json")] = migration_json(status);
    }

    let admit = AdmitClusterNode {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        requested_slot: Some(node_id(31)),
        endpoint: ClusterNodeEndpoint {
            name: "joiner-31".to_owned(),
            ip: "10.0.0.31".to_owned(),
            tcp: 8090,
            quic: 8080,
            http: 3000,
            websocket: 8092,
            replica: 8091,
        },
        rack: Some("rack-z".to_owned()),
        grant_verifier: verifier_high,
        expires_at: IggyTimestamp::from(1_700_000_060_000_000u64),
    };
    let cancel = CancelClusterOperation {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        operation_id: I64_HIGH_BIT_U64,
    };
    let move_part = MoveClusterPartition {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        stream_id: 3,
        topic_id: 4,
        partition_id: 5,
        target_nodes: vec![node_id(31), node_id(1), node_id(2)],
        primary_node: node_id(31),
    };
    let evacuate = EvacuateClusterNode {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        node_id: node_id(2),
    };
    let redistribute = RedistributeClusterNodes {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        node_ids: vec![node_id(3), node_id(31)],
    };
    let all_slots = RedistributeClusterNodes {
        node_ids: (0..CLUSTER_NODE_SLOTS).map(node_id).collect(),
        ..redistribute
    };
    let replace = ReplaceClusterNode {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        node_id: node_id(2),
        spare_node_id: node_id(31),
    };
    let maintain = MaintainClusterNode {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        node_id: node_id(1),
    };
    let promote = PromoteMetadataVoters {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        nodes: vec![node_id(31), node_id(4)],
        primary_node: node_id(31),
    };
    let remove_voter = RemoveMetadataVoter {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        node: node_id(2),
        primary_node: node_id(0),
    };
    let activate = ActivateRelease {
        request_id: req_id(),
        expected_revision: JS_UNSAFE_U64,
        source_level: 1,
        target_level: 2,
    };
    let mutation_resp = ManageClusterResponse {
        operation_id: MAX_U64,
        revision: I64_HIGH_BIT_U64,
        node_id: 31,
        existing: true,
    };

    let errors = json!({
        "epoch_routes_required": IggyError::EpochRoutesRequired.as_code(),
        "reply_needs_newer_protocol": IggyError::ReplyNeedsNewerProtocol.as_code(),
        "revision_changed": IggyError::ClusterRevisionChanged.as_code(),
        "request_mismatch": IggyError::ClusterRequestMismatch.as_code(),
        "operation_active": IggyError::ClusterOperationActive.as_code(),
        "operation_not_found": IggyError::ClusterOperationNotFound.as_code(),
        "node_conflict": IggyError::ClusterNodeConflict.as_code(),
        "history_full": IggyError::ClusterHistoryFull.as_code(),
        "admission_refused": IggyError::ClusterAdmissionRefused.as_code(),
        "invalid_admission_expiry": IggyError::ClusterInvalidAdmissionExpiry.as_code(),
        "move_target_unchanged": IggyError::ClusterMoveTargetUnchanged.as_code(),
        "move_primary_not_in_target": IggyError::ClusterMovePrimaryNotInTarget.as_code(),
        "node_storage_unknown": IggyError::ClusterNodeStorageUnknown.as_code(),
        "configuration_epoch_exhausted": IggyError::ClusterConfigurationEpochExhausted.as_code(),
        "placement_stale": IggyError::ClusterPlacementStale.as_code(),
        "node_unknown": IggyError::ClusterNodeUnknown.as_code(),
        "placement_refused": IggyError::ClusterPlacementRefused.as_code(),
        "spare_in_use": IggyError::ClusterSpareInUse.as_code(),
        "operation_finished": IggyError::ClusterOperationFinished.as_code(),
        "not_metadata_voter": IggyError::ClusterNotMetadataVoter.as_code(),
        "not_bound_learner": IggyError::ClusterNotBoundLearner.as_code(),
        "metadata_group_too_small": IggyError::ClusterMetadataGroupTooSmall.as_code(),
        "metadata_primary_not_in_target": IggyError::ClusterMetadataPrimaryNotInTarget.as_code(),
        "node_holds_copies": IggyError::ClusterNodeHoldsCopies.as_code(),
        "metadata_quorum_unavailable": IggyError::ClusterMetadataQuorumUnavailable.as_code(),
        "cut_committed": IggyError::ClusterCutCommitted.as_code(),
        "metadata_voter_removed": IggyError::ClusterMetadataVoterRemoved.as_code(),
        "store_claim_held": IggyError::ClusterStoreClaimHeld.as_code(),
        "store_objects_held": IggyError::ClusterStoreObjectsHeld.as_code(),
        "activation_level_mismatch": IggyError::ClusterActivationLevelMismatch.as_code(),
        "activation_cancellation_closed": IggyError::ClusterActivationCancellationClosed.as_code(),
        "store_authority_unknown": IggyError::ClusterStoreAuthorityUnknown.as_code(),
        "migrated": IggyError::ClusterMigrated.as_code(),
        "import_closed": IggyError::ClusterImportClosed.as_code(),
        "migration_producer_state": IggyError::ClusterMigrationProducerState.as_code(),
        "attestation_mismatch": IggyError::ClusterAttestationMismatch.as_code(),
        "migration_unsupported_profile": IggyError::ClusterMigrationUnsupportedProfile.as_code(),
        "import_not_empty": IggyError::ClusterImportNotEmpty.as_code(),
        "migration_receipt_mismatch": IggyError::ClusterMigrationReceiptMismatch.as_code(),
        "import_signature_invalid": IggyError::ClusterImportSignatureInvalid.as_code()
    });
    json!({
        "protocol": {
            "min": IGGY_PROTOCOL_VERSION_MIN,
            "placement": PLACEMENT_STATUS_PROTOCOL,
            "activation": RELEASE_ACTIVATION_PROTOCOL,
            "migration": MIGRATION_PROTOCOL,
            "routes_by_epoch_bit": ROUTES_BY_EPOCH,
            "commands": {
                "legacy_route": GET_PARTITION_ROUTE_CODE,
                "epoch_route": GET_PARTITION_EPOCH_ROUTE_CODE,
                "cluster_members": GET_CLUSTER_MEMBERS_CODE,
                "cluster_operation": GET_CLUSTER_OPERATION_CODE,
                "manage_cluster": MANAGE_CLUSTER_CODE,
                "attest_migration": ATTEST_MIGRATION_CODE,
                "import_partition": IMPORT_PARTITION_CODE
            },
            "errors": errors
        },
        "join_grant": {
            "context": "apache.iggy join grant v1",
            "secret_hex": GRANT_SECRET_HEX,
            "cases": [
                {
                    "cluster_id_hex": format!("{:032x}", 7u128),
                    "verifier_hex": hex::encode(verifier_seven.as_bytes())
                },
                {
                    "cluster_id_hex": format!("{HIGH_BIT_U128:032x}"),
                    "verifier_hex": hex::encode(verifier_high.as_bytes())
                }
            ]
        },
        "routes": {
            "legacy_105_hex": hex::encode(legacy_route.to_bytes()),
            "legacy_105_len": legacy_route.to_bytes().len(),
            "epoch_110_hex": hex::encode(epoch_route.to_bytes()),
            "epoch_110_len": epoch_route.to_bytes().len()
        },
        "members": {
            "request_hex": hex::encode(members_req.to_bytes()),
            "response_hex": hex::encode(members_resp.to_bytes()),
            "http_json": serde_json::to_value(&members_common).expect("members json")
        },
        "operations": operations,
        "mutations": {
            "admit_hex": hex::encode(ManageClusterRequest::try_from(&admit).expect("admit").to_bytes()),
            "cancel_hex": hex::encode(ManageClusterRequest::from(&cancel).to_bytes()),
            "move_partition_hex": hex::encode(ManageClusterRequest::from(&move_part).to_bytes()),
            "evacuate_hex": hex::encode(ManageClusterRequest::from(&evacuate).to_bytes()),
            "redistribute_hex": hex::encode(ManageClusterRequest::from(&redistribute).to_bytes()),
            "redistribute_all_slots_hex": hex::encode(ManageClusterRequest::from(&all_slots).to_bytes()),
            "replace_hex": hex::encode(ManageClusterRequest::from(&replace).to_bytes()),
            "maintain_hex": hex::encode(ManageClusterRequest::from(&maintain).to_bytes()),
            "promote_voters_hex": hex::encode(ManageClusterRequest::from(&promote).to_bytes()),
            "remove_voter_hex": hex::encode(ManageClusterRequest::from(&remove_voter).to_bytes()),
            "activate_release_hex": hex::encode(ManageClusterRequest::from(&activate).to_bytes()),
            "response_hex": hex::encode(mutation_resp.to_bytes()),
            "response_http_json": serde_json::to_value(ClusterMutation::try_from(mutation_resp).expect("mutation")).expect("json")
        }
    })
}

#[test]
fn given_scaling_fixtures_when_checking_protocol_and_wire_vectors_should_match_the_saved_contract()
{
    assert!(is_protocol_compatible(
        RELEASE_ACTIVATION_PROTOCOL | ROUTES_BY_EPOCH
    ));
    assert!(routes_by_epoch(
        RELEASE_ACTIVATION_PROTOCOL | ROUTES_BY_EPOCH
    ));
    assert!(!is_protocol_compatible(
        RELEASE_ACTIVATION_PROTOCOL | (1u32 << 31)
    ));
    assert!(is_protocol_compatible(MIGRATION_PROTOCOL | ROUTES_BY_EPOCH));

    let computed = build_fixture();
    let expected: Value =
        serde_json::from_str(include_str!("../fixtures/cluster_scaling.json")).expect("parse");
    assert_eq!(computed, expected);

    // Pin exact route byte widths (25 vs 33) and decode round-trips.
    let legacy_bytes =
        hex::decode(expected["routes"]["legacy_105_hex"].as_str().expect("hex")).expect("decode");
    assert_eq!(legacy_bytes.len(), 25);
    let legacy_decoded = PartitionRouteResponse::decode_from(&legacy_bytes).expect("105 decode");
    assert_eq!(legacy_decoded.primary_replica, 31);

    let epoch_bytes =
        hex::decode(expected["routes"]["epoch_110_hex"].as_str().expect("hex")).expect("decode");
    assert_eq!(epoch_bytes.len(), 33);
    let epoch_decoded = PartitionEpochRouteResponse::decode_from(&epoch_bytes).expect("110 decode");
    assert_eq!(epoch_decoded.configuration_epoch, MAX_U64);
    assert_eq!(epoch_decoded.view, 0);

    // Pin protocol-gated refusal of activation status on 0.12.4 and placement status on 0.12.3.
    let evac_bytes = hex::decode(
        expected["operations"]["evacuation_removed_0_12_4_hex"]
            .as_str()
            .expect("hex"),
    )
    .expect("decode");
    let evac_decoded =
        ClusterOperationResponse::decode_for_protocol(&evac_bytes, PLACEMENT_STATUS_PROTOCOL)
            .expect("0.12.4 decode");
    assert!(
        evac_decoded
            .to_bytes_for_protocol(IGGY_PROTOCOL_VERSION_MIN)
            .is_none(),
        "placement status is unrepresentable on 0.12.3 (error 99)"
    );

    let act_bytes = hex::decode(
        expected["operations"]["activation_nonempty_0_12_5_hex"]
            .as_str()
            .expect("hex"),
    )
    .expect("decode");
    let act_decoded =
        ClusterOperationResponse::decode_for_protocol(&act_bytes, RELEASE_ACTIVATION_PROTOCOL)
            .expect("0.12.5 decode");
    assert!(
        act_decoded
            .to_bytes_for_protocol(PLACEMENT_STATUS_PROTOCOL)
            .is_none(),
        "activation status is unrepresentable on 0.12.4 (error 99)"
    );
    assert_eq!(act_decoded.groups.items.len(), 2);

    let operation_bytes =
        |key: &str| hex::decode(expected["operations"][key].as_str().expect("hex")).expect("hex");
    for (name, kind) in [
        (
            "export_capturing",
            WireClusterOperationKind::MigrationExport,
        ),
        ("export_sealing", WireClusterOperationKind::MigrationExport),
        ("export_sealed", WireClusterOperationKind::MigrationExport),
        ("export_granted", WireClusterOperationKind::MigrationExport),
        ("export_aborting", WireClusterOperationKind::MigrationExport),
        ("export_aborted", WireClusterOperationKind::MigrationExport),
        ("import_closed", WireClusterOperationKind::MigrationImport),
        ("import_prepared", WireClusterOperationKind::MigrationImport),
        ("import_opened", WireClusterOperationKind::MigrationImport),
    ] {
        let bytes = operation_bytes(&format!("migration_{name}_0_12_6_hex"));
        let decoded = ClusterOperationResponse::decode_for_protocol(
            &bytes,
            MIGRATION_PROTOCOL | ROUTES_BY_EPOCH,
        )
        .expect("0.12.6 decode");
        assert_eq!(decoded.kind, kind, "{name}");
        assert!(
            decoded
                .to_bytes_for_protocol(RELEASE_ACTIVATION_PROTOCOL | ROUTES_BY_EPOCH)
                .is_none(),
            "{name}: a 0.12.5 reader gets error 99, never migration status"
        );
        assert!(
            ClusterOperationResponse::decode_for_protocol(&bytes, RELEASE_ACTIVATION_PROTOCOL)
                .is_err(),
            "{name}"
        );
        let json = expected["operations"][format!("migration_{name}_http_json")].clone();
        let operation: ClusterOperation = serde_json::from_value(json).expect("http json");
        assert_eq!(
            ClusterOperation::try_from(decoded).expect("common"),
            operation
        );
    }

    // The reference reader refuses a kind or phase it does not define, both in binary and JSON.
    let mut future = operation_bytes("migration_future_kind_0_12_6_hex");
    assert_eq!(future[24], FUTURE_KIND_CODE);
    assert!(ClusterOperationResponse::decode_for_protocol(&future, MIGRATION_PROTOCOL).is_err());
    let mut future_json = expected["operations"]["migration_future_kind_http_json"].clone();
    assert_eq!(future_json["kind"], FUTURE_KIND);
    assert_eq!(future_json["migration"]["phase"], FUTURE_PHASE);
    assert!(serde_json::from_value::<ClusterOperation>(future_json.clone()).is_err());
    future[24] = operation_bytes("migration_export_sealing_0_12_6_hex")[24];
    future_json["kind"] = json!("migration_export");
    assert!(ClusterOperationResponse::decode_for_protocol(&future, MIGRATION_PROTOCOL).is_err());
    assert!(serde_json::from_value::<ClusterOperation>(future_json).is_err());

    let truncated = operation_bytes("migration_export_truncated_0_12_6_hex");
    assert!(
        operation_bytes("migration_export_sealing_0_12_6_hex").starts_with(&truncated),
        "the truncated vector is a prefix of the sealing export"
    );
    assert!(ClusterOperationResponse::decode_for_protocol(&truncated, MIGRATION_PROTOCOL).is_err());
}
