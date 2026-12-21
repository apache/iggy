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

use crate::{RUNTIME, client::Client, ffi};
use iggy::prelude::*;
use iggy_common::{Page, parse_hex_u128};
use std::future::Future;
use std::str::FromStr;

pub fn generate_cluster_request_id() -> Result<String, String> {
    ClusterRequestId::generate()
        .map(|id| id.to_string())
        .map_err(|error| error.to_string())
}

pub struct JoinGrantSecret(iggy_common::JoinGrantSecret);

impl JoinGrantSecret {
    pub fn expose_hex(&self) -> String {
        self.0.expose_hex()
    }
}

pub fn generate_join_grant_secret() -> Result<Box<JoinGrantSecret>, String> {
    iggy_common::JoinGrantSecret::generate()
        .map(|secret| Box::new(JoinGrantSecret(secret)))
        .map_err(|error| error.to_string())
}

pub fn derive_join_grant_verifier(cluster_id: &str, secret: &str) -> Result<String, String> {
    let secret = JoinGrantSecret(
        iggy_common::JoinGrantSecret::from_str(secret).map_err(|error| error.to_string())?,
    );
    derive_join_grant_verifier_from_secret(cluster_id, &secret)
}

pub fn derive_join_grant_verifier_from_secret(
    cluster_id: &str,
    secret: &JoinGrantSecret,
) -> Result<String, String> {
    let id = parse_hex_u128(cluster_id).ok_or_else(|| IggyError::InvalidFormat.to_string())?;
    Ok(secret.0.verifier(id).expose_hex())
}

fn optional<T>(mut values: Vec<T>) -> Result<Option<T>, IggyError> {
    if values.len() > 1 {
        return Err(IggyError::InvalidCommand);
    }
    Ok(values.pop())
}

fn execute<T>(
    operation: &str,
    info: &mut ffi::ErrorInfo,
    call: impl Future<Output = Result<T, IggyError>>,
) -> Result<T, String> {
    *info = ffi::ErrorInfo::default();
    RUNTIME
        .block_on(call)
        .inspect_err(|error| info.record(error))
        .map_err(|error| format!("Could not {operation}: {error}"))
}

impl Client {
    pub fn get_cluster_members_page(
        &self,
        query: ffi::PageQuery,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMembers, String> {
        execute("get cluster members page", info, async {
            let query = PageQuery::try_from(query)?;
            self.inner
                .get_cluster_members_page(&query)
                .await
                .map(Into::into)
        })
    }

    pub fn get_cluster_operation(
        &self,
        selector: &ffi::ClusterOperationSelector,
        query: ffi::PageQuery,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterOperation, String> {
        execute("get cluster operation", info, async {
            let query = PageQuery::try_from(query)?;
            let selector = match selector.kind {
                ffi::ClusterSelectorKind::Active => ClusterOperationSelector::Active,
                ffi::ClusterSelectorKind::Operation => {
                    ClusterOperationSelector::Operation(selector.operation_id)
                }
                ffi::ClusterSelectorKind::Request => {
                    ClusterOperationSelector::Request(selector.request_id.parse()?)
                }
                _ => return Err(IggyError::InvalidCommand),
            };
            self.inner
                .get_cluster_operation(selector, &query)
                .await
                .map(Into::into)
        })
    }

    pub fn admit_cluster_node(
        &self,
        request: ffi::AdmitClusterNode,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("admit cluster node", info, async {
            let request = AdmitClusterNode {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                requested_slot: optional(request.requested_slot)?
                    .map(ClusterNodeId::try_from)
                    .transpose()?,
                endpoint: request.endpoint.into(),
                rack: optional(request.rack)?,
                grant_verifier: request.grant_verifier.parse()?,
                expires_at: IggyTimestamp::checked_from_micros(request.expires_at)
                    .ok_or(IggyError::InvalidCommand)?,
            };
            self.inner
                .admit_cluster_node(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn cancel_cluster_operation(
        &self,
        request: &ffi::CancelClusterOperation,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("cancel cluster operation", info, async {
            let request = CancelClusterOperation {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                operation_id: request.operation_id,
            };
            self.inner
                .cancel_cluster_operation(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn move_cluster_partition(
        &self,
        request: ffi::MoveClusterPartition,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("move cluster partition", info, async {
            let request = MoveClusterPartition {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                stream_id: request.stream_id,
                topic_id: request.topic_id,
                partition_id: request.partition_id,
                target_nodes: request
                    .target_nodes
                    .into_iter()
                    .map(ClusterNodeId::try_from)
                    .collect::<Result<_, _>>()?,
                primary_node: ClusterNodeId::try_from(request.primary_node)?,
            };
            self.inner
                .move_cluster_partition(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn evacuate_cluster_node(
        &self,
        request: &ffi::EvacuateClusterNode,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("evacuate cluster node", info, async {
            let request = EvacuateClusterNode {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                node_id: ClusterNodeId::try_from(request.node_id)?,
            };
            self.inner
                .evacuate_cluster_node(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn redistribute_cluster_nodes(
        &self,
        request: ffi::RedistributeClusterNodes,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("redistribute cluster nodes", info, async {
            let request = RedistributeClusterNodes {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                node_ids: request
                    .node_ids
                    .into_iter()
                    .map(ClusterNodeId::try_from)
                    .collect::<Result<_, _>>()?,
            };
            self.inner
                .redistribute_cluster_nodes(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn replace_cluster_node(
        &self,
        request: &ffi::ReplaceClusterNode,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("replace cluster node", info, async {
            let request = ReplaceClusterNode {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                node_id: ClusterNodeId::try_from(request.node_id)?,
                spare_node_id: ClusterNodeId::try_from(request.spare_node_id)?,
            };
            self.inner
                .replace_cluster_node(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn maintain_cluster_node(
        &self,
        request: &ffi::MaintainClusterNode,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("maintain cluster node", info, async {
            let request = MaintainClusterNode {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                node_id: ClusterNodeId::try_from(request.node_id)?,
            };
            self.inner
                .maintain_cluster_node(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn promote_metadata_voters(
        &self,
        request: ffi::PromoteMetadataVoters,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("promote metadata voters", info, async {
            let request = PromoteMetadataVoters {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                nodes: request
                    .nodes
                    .into_iter()
                    .map(ClusterNodeId::try_from)
                    .collect::<Result<_, _>>()?,
                primary_node: ClusterNodeId::try_from(request.primary_node)?,
            };
            self.inner
                .promote_metadata_voters(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn remove_metadata_voter(
        &self,
        request: &ffi::RemoveMetadataVoter,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("remove metadata voter", info, async {
            let request = RemoveMetadataVoter {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                node: ClusterNodeId::try_from(request.node)?,
                primary_node: ClusterNodeId::try_from(request.primary_node)?,
            };
            self.inner
                .remove_metadata_voter(&request)
                .await
                .map(Into::into)
        })
    }

    pub fn activate_release(
        &self,
        request: &ffi::ActivateRelease,
        info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMutation, String> {
        execute("activate release", info, async {
            let request = ActivateRelease {
                request_id: request.request_id.parse()?,
                expected_revision: request.expected_revision,
                source_level: request.source_level,
                target_level: request.target_level,
            };
            self.inner.activate_release(&request).await.map(Into::into)
        })
    }
}

macro_rules! cluster_enum {
    ($name:ident, $($variant:ident),+ $(,)?) => {
        impl From<$name> for ffi::$name {
            fn from(value: $name) -> Self {
                match value {
                    $($name::$variant => Self::$variant,)+
                }
            }
        }
    };
}

cluster_enum!(ClusterObserverRole, Unknown, Primary, Backup, Learner);
cluster_enum!(ClusterReachability, Unknown, Reachable, Unreachable);
cluster_enum!(ClusterActivationBlockerReason, Readiness, DurableCrossing);
cluster_enum!(
    ClusterPlacementPhase,
    AwaitingMetadataMembership,
    Moving,
    Completed,
    Cancelled,
    Maintaining
);
cluster_enum!(ClusterOperationChoice, Cancel, Wait, AddNode, RestoreNode);
cluster_enum!(
    ClusterGroupMovePhase,
    Planned,
    Staging,
    CutCommitted,
    Confirmed,
    Completed,
    Abandoned
);
cluster_enum!(
    ClusterOperationBlocker,
    None,
    AwaitingJoiner,
    Expired,
    NoEligibleDestination,
    FailureBudget,
    GroupBusy,
    AwaitingMetadataMembership,
    AwaitingMoves,
    StorageUnknown,
    HistoryFull,
    PrimaryDuties,
    UnavailableVoter,
    RackLoss,
    UniqueRepairSource,
    StoreDuty,
    ConfigurationEpochExhausted
);
cluster_enum!(ClusterMemberIntent, Voter, Learner);
cluster_enum!(ClusterCommittedRole, None, Voter, Learner);
impl From<ClusterOperationKind> for ffi::ClusterOperationKind {
    fn from(value: ClusterOperationKind) -> Self {
        match value {
            ClusterOperationKind::Admission => Self::Admission,
            ClusterOperationKind::PartitionMove => Self::PartitionMove,
            ClusterOperationKind::Evacuation => Self::Evacuation,
            ClusterOperationKind::Redistribution => Self::Redistribution,
            ClusterOperationKind::Replacement => Self::Replacement,
            ClusterOperationKind::Maintenance => Self::Maintenance,
            ClusterOperationKind::MetadataMembership => Self::MetadataMembership,
            ClusterOperationKind::ReleaseActivation => Self::ReleaseActivation,
            ClusterOperationKind::MigrationExport
            | ClusterOperationKind::MigrationImport
            | ClusterOperationKind::Unknown => Self::Unknown,
        }
    }
}

cluster_enum!(
    ClusterOperationState,
    Pending,
    Bound,
    Cancelled,
    Expired,
    InProgress,
    Completed,
    Abandoned
);

impl From<ffi::ClusterNodeEndpoint> for ClusterNodeEndpoint {
    fn from(value: ffi::ClusterNodeEndpoint) -> Self {
        Self {
            name: value.name,
            ip: value.ip,
            tcp: value.tcp,
            quic: value.quic,
            http: value.http,
            websocket: value.websocket,
            replica: value.replica,
        }
    }
}

impl From<ClusterNodeStop> for ffi::ClusterNodeStop {
    fn from(value: ClusterNodeStop) -> Self {
        match value {
            ClusterNodeStop::Removed {
                node_id,
                incarnation,
                decided_op,
            } => Self {
                kind: ffi::ClusterNodeStopKind::Removed,
                node_id: node_id.get(),
                incarnation: incarnation.to_string(),
                decided_op,
                safe: false,
                primaries: 0,
                revision: 0,
            },
            ClusterNodeStop::Assessed {
                node_id,
                safe,
                primaries,
                revision,
            } => Self {
                kind: ffi::ClusterNodeStopKind::Assessed,
                node_id: node_id.get(),
                incarnation: String::new(),
                decided_op: 0,
                safe,
                primaries,
                revision,
            },
        }
    }
}

impl From<ClusterStoreBlocker> for ffi::ClusterStoreBlocker {
    fn from(value: ClusterStoreBlocker) -> Self {
        let (reason, start_offset) = match value.reason {
            PartitionStoreBlocker::UnverifiedRoot => {
                (ffi::ClusterStoreBlockerReason::UnverifiedRoot, vec![])
            }
            PartitionStoreBlocker::UnreadableSegment { start_offset } => (
                ffi::ClusterStoreBlockerReason::UnreadableSegment,
                vec![start_offset],
            ),
        };
        Self {
            node: value.node.get(),
            reason,
            start_offset,
        }
    }
}

impl From<ClusterNodeEndpoint> for ffi::ClusterNodeEndpoint {
    fn from(value: ClusterNodeEndpoint) -> Self {
        Self {
            name: value.name,
            ip: value.ip,
            tcp: value.tcp,
            quic: value.quic,
            http: value.http,
            websocket: value.websocket,
            replica: value.replica,
        }
    }
}

impl From<ClusterObservation> for ffi::ClusterObservation {
    fn from(value: ClusterObservation) -> Self {
        Self {
            observer: value.observer.get(),
            observer_role: value.observer_role.into(),
            metadata_view: value.metadata_view,
            configuration_epoch: value.configuration_epoch,
            served_at: value.served_at.as_micros(),
        }
    }
}

impl From<MemberObservation> for ffi::MemberObservation {
    fn from(value: MemberObservation) -> Self {
        Self {
            reachability: value.reachability.into(),
            ready: value.ready,
            answer_age: value
                .answer_age
                .into_iter()
                .map(|item| item.as_micros())
                .collect(),
        }
    }
}

impl From<ClusterMember> for ffi::ClusterMember {
    fn from(value: ClusterMember) -> Self {
        Self {
            node_id: value.node_id.get(),
            endpoint: value.endpoint.into(),
            rack: value.rack.into_iter().collect(),
            intent: value.intent.into(),
            committed_role: value.committed_role.into(),
            storage_incarnation: value.storage_incarnation.to_string(),
            observation: value.observation.into(),
        }
    }
}

impl From<Page<ClusterMember>> for ffi::ClusterMemberPage {
    fn from(value: Page<ClusterMember>) -> Self {
        Self {
            items: value.items.into_iter().map(Into::into).collect(),
            next: value
                .next
                .into_iter()
                .map(|cursor| cursor.to_string())
                .collect(),
        }
    }
}

impl From<ClusterMembers> for ffi::ClusterMembers {
    fn from(value: ClusterMembers) -> Self {
        Self {
            cluster_id: format!("{:032x}", value.cluster_id),
            revision: value.revision,
            observation: value.observation.into(),
            active_operation: value.active_operation.into_iter().collect(),
            members: value.members.into(),
        }
    }
}

impl From<ClusterActivationBlocker> for ffi::ClusterActivationBlocker {
    fn from(value: ClusterActivationBlocker) -> Self {
        Self {
            reason: value.reason.into(),
            namespace_id: value.namespace,
            incarnation: value.incarnation,
            configuration_epoch: value.configuration_epoch,
            node_id: value.node_id.get(),
            storage_incarnation: value.storage_incarnation.to_string(),
        }
    }
}

impl From<ClusterActivationStatus> for ffi::ClusterActivationStatus {
    fn from(value: ClusterActivationStatus) -> Self {
        Self {
            source_level: value.source_level,
            target_level: value.target_level,
            groups_total: value.groups_total,
            groups_crossed: value.groups_crossed,
            used_entries: value.used_entries,
            reserved_entries: value.reserved_entries,
            remaining_entries: value.remaining_entries,
            used_bytes: value.used_bytes,
            reserved_bytes: value.reserved_bytes,
            remaining_bytes: value.remaining_bytes,
            blocker: value.blocker.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<ClusterPlacementStatus> for ffi::ClusterPlacementStatus {
    fn from(value: ClusterPlacementStatus) -> Self {
        Self {
            phase: value.phase.into(),
            operation_revision: value.operation_revision,
            subject_nodes: slots(value.subject_nodes),
            awaiting_voters: slots(value.awaiting_voters),
            groups_remaining: value.groups_remaining,
            moves_in_flight: value.moves_in_flight,
            moves_started: value.moves_started,
            moves_completed: value.moves_completed,
            moves_abandoned: value.moves_abandoned,
            last_progress_op: value.last_progress_op,
            blocked_group: value.blocked_group.into_iter().collect(),
            blocked_node: slots(value.blocked_node),
            choices: value.choices.into_iter().map(Into::into).collect(),
            cancellable: value.cancellable,
            stop: value.stop.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<ClusterMetadataTransition> for ffi::ClusterMetadataTransition {
    fn from(value: ClusterMetadataTransition) -> Self {
        Self {
            phase: value.phase.into(),
            target_epoch: value.target_epoch,
            source_voters: slots(value.source_voters),
            target_voters: slots(value.target_voters),
            primary_node: value.primary_node.get(),
            staged_nodes: slots(value.staged_nodes),
            cut_op: value.cut_op,
            confirm_op: value.confirm_op,
        }
    }
}

impl From<ClusterGroupMovement> for ffi::ClusterGroupMovement {
    fn from(value: ClusterGroupMovement) -> Self {
        Self {
            phase: value.phase.into(),
            operation_id: value.operation_id,
            target_epoch: value.target_epoch,
            target_nodes: slots(value.target_nodes),
            primary_node: slots(value.primary_node),
            cut_op: value.cut_op,
            confirm_op: value.confirm_op,
            witnesses_needed: value.witnesses_needed,
            witnesses_present: slots(value.witnesses_present),
            missing_nodes: slots(value.missing_nodes),
            released_nodes: slots(value.released_nodes),
            store_blocker: value.store_blocker.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<ClusterGroupActivation> for ffi::ClusterGroupActivation {
    fn from(value: ClusterGroupActivation) -> Self {
        Self {
            barrier_op: value.barrier_op,
            crossed: value.crossed,
        }
    }
}

impl From<ClusterGroupProgress> for ffi::ClusterGroupProgress {
    fn from(value: ClusterGroupProgress) -> Self {
        Self {
            namespace_id: value.namespace,
            created_revision: value.created_revision,
            view: value.view,
            commit: value.commit,
            age: value.age.as_micros(),
            stale: value.stale,
            movement: value.movement.into_iter().map(Into::into).collect(),
            activation: value.activation.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<Page<ClusterGroupProgress>> for ffi::ClusterGroupPage {
    fn from(value: Page<ClusterGroupProgress>) -> Self {
        Self {
            items: value.items.into_iter().map(Into::into).collect(),
            next: value
                .next
                .into_iter()
                .map(|cursor| cursor.to_string())
                .collect(),
        }
    }
}

impl From<ClusterOperation> for ffi::ClusterOperation {
    fn from(value: ClusterOperation) -> Self {
        Self {
            operation_id: value.operation_id,
            request_id: value.request_id.to_string(),
            kind: value.kind.into(),
            state: value.state.into(),
            revision: value.revision,
            node_id: value.node_id.get(),
            created_at: value.created_at.as_micros(),
            expires_at: value.expires_at.as_micros(),
            updated_op: value.updated_op,
            bound_incarnation: value.bound_incarnation.to_string(),
            blocker: value.blocker.into(),
            observation: value.observation.into(),
            placement: value.placement.into_iter().map(Into::into).collect(),
            metadata: value.metadata.into_iter().map(Into::into).collect(),
            activation: value.activation.into_iter().map(Into::into).collect(),
            groups: value.groups.into(),
        }
    }
}

impl From<ClusterMutation> for ffi::ClusterMutation {
    fn from(value: ClusterMutation) -> Self {
        Self {
            operation_id: value.operation_id,
            revision: value.revision,
            node_id: value.node_id.get(),
            existing: value.existing,
        }
    }
}

fn slots(nodes: impl IntoIterator<Item = ClusterNodeId>) -> Vec<u8> {
    nodes.into_iter().map(ClusterNodeId::get).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_local_validation_failure_when_executing_should_name_the_operation_and_preserve_the_code()
     {
        let mut info = ffi::ErrorInfo::default();
        let error = execute("replace cluster node", &mut info, async {
            Err::<(), _>(IggyError::InvalidCommand)
        })
        .unwrap_err();
        assert_eq!(
            error,
            format!(
                "Could not replace cluster node: {}",
                IggyError::InvalidCommand
            )
        );
        assert_eq!(info.code, IggyError::InvalidCommand.as_code());
        assert_eq!(info.kind, "invalid_command");
    }

    #[test]
    fn scaling_vectors_keep_grants_and_full_width_fields() {
        let shared = include_str!("../../../core/common/fixtures/cluster_scaling.json");
        assert_eq!(
            include_str!("../tests/fixtures/cluster_scaling.json"),
            shared
        );
        let fixture: serde_json::Value = serde_json::from_str(shared).unwrap();
        let grants = &fixture["join_grant"];
        for case in grants["cases"].as_array().unwrap() {
            assert_eq!(
                derive_join_grant_verifier(
                    case["cluster_id_hex"].as_str().unwrap(),
                    grants["secret_hex"].as_str().unwrap()
                )
                .unwrap(),
                case["verifier_hex"]
            );
        }
        let members = ffi::ClusterMembers::from(
            serde_json::from_value::<ClusterMembers>(fixture["members"]["http_json"].clone())
                .unwrap(),
        );
        assert_eq!(members.members.items[1].node_id, 31);
        assert_eq!(members.active_operation, [9_007_199_254_740_994]);
        let operation = ffi::ClusterOperation::from(
            serde_json::from_value::<ClusterOperation>(
                fixture["operations"]["activation_nonempty_http_json"].clone(),
            )
            .unwrap(),
        );
        assert_eq!(operation.groups.items.len(), 2);
        assert_eq!(operation.activation[0].blocker.len(), 1);
    }

    #[test]
    fn given_migration_status_when_converting_should_keep_the_receipt_and_report_unknown_kind() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/cluster_scaling.json")).unwrap();
        let mut count = 0;
        for (name, status) in fixture["operations"].as_object().unwrap() {
            if !(name.starts_with("migration_export_") || name.starts_with("migration_import_"))
                || !name.ends_with("_http_json")
            {
                continue;
            }
            let value: ClusterOperation = serde_json::from_value(status.clone()).unwrap();
            let operation = ffi::ClusterOperation::from(value);
            assert_eq!(operation.kind, ffi::ClusterOperationKind::Unknown, "{name}");
            assert_eq!(
                Some(operation.operation_id),
                status["operation_id"].as_u64()
            );
            assert_eq!(operation.request_id, "fedcba98765432100123456789abcdef");
            assert!(operation.placement.is_empty() && operation.metadata.is_empty());
            assert!(operation.activation.is_empty() && operation.groups.items.is_empty());
            count += 1;
        }
        assert_eq!(count, 9);
    }

    #[test]
    fn given_placement_replies_when_converted_should_preserve_stop_and_voter_details() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/cluster_scaling.json")).unwrap();
        let operation = |key: &str| {
            let value: ClusterOperation =
                serde_json::from_value(fixture["operations"][key].clone()).unwrap();
            ffi::ClusterOperation::from(value)
        };
        let evacuation = operation("evacuation_removed_http_json");
        let removed = &evacuation.placement[0].stop[0];
        assert_eq!(removed.kind, ffi::ClusterNodeStopKind::Removed);
        assert_eq!(removed.decided_op, (1 << 63) + 5);
        assert_eq!(removed.incarnation, "fedcba98765432100123456789abcdef");
        let maintenance = operation("maintenance_assessed_http_json");
        let assessed = &maintenance.placement[0].stop[0];
        assert_eq!(assessed.kind, ffi::ClusterNodeStopKind::Assessed);
        assert!(assessed.safe);
        assert_eq!(assessed.revision, 9_007_199_254_741_005);
        let transition = operation("metadata_transition_http_json");
        let metadata = &transition.metadata[0];
        assert_eq!(metadata.source_voters, [0, 1, 2]);
        assert_eq!(metadata.target_voters, [0, 1, 2, 31]);
        assert_eq!(metadata.staged_nodes, [31]);
        assert_eq!(metadata.primary_node, 31);
        let receipt: ClusterMutation =
            serde_json::from_value(fixture["mutations"]["response_http_json"].clone()).unwrap();
        let receipt = ffi::ClusterMutation::from(receipt);
        assert_eq!(receipt.operation_id, u64::MAX);
        assert_eq!(receipt.revision, 1 << 63);
        assert!(receipt.existing);
    }

    #[test]
    fn given_a_blocked_move_when_converted_should_distinguish_zero_offset_from_absence() {
        let node = ClusterNodeId::try_from(31).unwrap();
        for (reason, name, offsets) in [
            (
                PartitionStoreBlocker::UnverifiedRoot,
                ffi::ClusterStoreBlockerReason::UnverifiedRoot,
                vec![],
            ),
            (
                PartitionStoreBlocker::UnreadableSegment { start_offset: 0 },
                ffi::ClusterStoreBlockerReason::UnreadableSegment,
                vec![0],
            ),
        ] {
            let movement = ffi::ClusterGroupMovement::from(ClusterGroupMovement {
                phase: ClusterGroupMovePhase::Staging,
                operation_id: 17,
                target_epoch: 3,
                target_nodes: vec![node],
                primary_node: Some(node),
                cut_op: 0,
                confirm_op: 0,
                witnesses_needed: 1,
                witnesses_present: vec![],
                missing_nodes: vec![node],
                released_nodes: vec![],
                store_blocker: Some(ClusterStoreBlocker { node, reason }),
            });
            assert_eq!(movement.phase, ffi::ClusterGroupMovePhase::Staging);
            assert_eq!(movement.primary_node, [31]);
            assert_eq!(movement.missing_nodes, [31]);
            assert_eq!(movement.store_blocker[0].reason, name);
            assert_eq!(movement.store_blocker[0].start_offset, offsets);
        }
    }
}
