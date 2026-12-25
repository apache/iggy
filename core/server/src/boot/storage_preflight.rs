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

use super::partition_preflight::inspect_partition_copies;
use super::topology::resolve_tcp_topology;
use super::{
    check_recovered_roster, load_boot_config, metadata_recovery_identity, metadata_voters,
    resolve_metadata_group, validate_storage_format,
};
use crate::join::inspect_join_record;
use crate::partition_helpers::{STORAGE_REVISION_PENDING, StorageDates};
use crate::server_error::{PartitionCopy, ServerError};
use crate::shell::ServerMuxStateMachine;
use crate::{metadata_bootstrap, storage_identity, tiered_storage};
use configs::server::ServerConfig;
use configs::tiered_storage::{TieredStorageBackend, TieredStorageConfig};
use iggy_common::StorageIncarnation;
use iggy_object_store::{FsStore, IdentityRead, StoreIdentity};
use metadata::change_log::ChangeLogCapacities;
use metadata::impls::metadata::StreamsFrontend;
use metadata::impls::recovery::{UnprovenAssignments, inspect_recovery};
use metadata::stm::cluster::{AdmissionState, ClusterState};
use metadata::stm::placement_operation::{PlacementKind, PlacementPhase};
use metadata::stm::snapshot::Snapshot;
use metadata::stm::stream::StreamsInner;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Check a stopped replica's metadata, disk binding, filesystem store claim and
/// assigned partition copies without modifying storage.
///
/// # Errors
/// Returns the first invalid local storage prerequisite.
pub async fn storage_preflight(replica_id: Option<u8>) -> Result<String, ServerError> {
    let config = load_boot_config(replica_id, false).await?;
    inspect_stopped_replica(config, replica_id).await
}

async fn inspect_stopped_replica(
    mut config: ServerConfig,
    replica_id: Option<u8>,
) -> Result<String, ServerError> {
    let path = PathBuf::from(config.get_system_path());
    let marker = validate_storage_format(&path)?
        .ok_or_else(|| ServerError::StoragePreflightUnmarked { path: path.clone() })?;
    let admission = inspect_join_record(&config, replica_id).await?;
    if let Some(record) = &admission {
        record.restore_formation(&mut config)?;
    }
    let topology = resolve_tcp_topology(&config, replica_id, admission)?;
    let disk = storage_identity::load(&path, topology.cluster_id, topology.self_replica_id)
        .await?
        .map_or(StorageIncarnation::UNBOUND, |record| {
            record.storage_incarnation
        });
    let bootstrap =
        metadata_bootstrap::load(&path, topology.cluster_id, topology.self_replica_id).await?;
    let transition_source = bootstrap.as_ref().map(|record| record.source);
    let recovery_identity = metadata_recovery_identity(&topology, disk, bootstrap)?;
    let inspection = Box::pin(inspect_recovery::<ServerMuxStateMachine>(
        &path,
        recovery_identity,
        config.metadata.journal_slots,
        config.metadata.clients_table_max,
        ChangeLogCapacities {
            resource: config.metadata.change_log_resource_capacity,
            activity: config.metadata.change_log_activity_capacity,
        },
    ))
    .await
    .map_err(ServerError::MetadataRecovery)?;
    check_recovered_roster(&inspection.mux_stm, topology.replica_count)?;
    let voters = metadata_voters(
        &topology,
        resolve_metadata_group(&topology, &inspection.restore, transition_source.as_ref())?
            .as_ref(),
    );
    inspection.mux_stm.streams().read(|inner| {
        check_disk_binding(
            &inner.cluster,
            topology.self_replica_id,
            disk,
            topology
                .admission
                .as_ref()
                .map(|record| record.operation_id),
            &path,
        )
    })?;
    let available =
        fs2::available_space(&path).map_err(|source| ServerError::StoragePreflightCapacity {
            path: path.clone(),
            source,
        })?;
    let external = inspect_external_store(&config, inspection.log_id).await?;
    let streams = inspection.mux_stm.streams();
    let hints = metadata_report(
        streams.read(|inner| unproven_report(inspection.unproven, inner)),
        inspection.wal_repair.as_deref(),
        inspection.truncate_from,
        &inspection.unlisted_segments,
    );
    let mut dates = StorageDates::read(&config.get_system_path()).await?;
    dates.incarnation = Some(disk);
    dates.revision = inspection_revision(dates.revision, voters, inspection.applied_op);
    let partitions = Box::pin(inspect_partition_copies(&config, &topology, streams, dates))
        .await
        .inspect_err(|_| {
            if !hints.is_empty() {
                eprintln!("{hints}");
            }
        })?;

    let checkpoint = inspection
        .snapshot
        .as_ref()
        .map_or(0, Snapshot::sequence_number);
    let applied = inspection.applied_op;
    let unproven = unproven_range(inspection.last_journaled_op, applied);
    let evidence = serde_json::json!({
        "schema":1,"slot":topology.self_replica_id,"disk":u128::from(disk).to_string(),
        "wire":iggy_binary_protocol::REPLICA_WIRE_REVISION,"build":env!("CARGO_PKG_VERSION"),
        "checkpoint":checkpoint,"applied":applied,"copies":partitions.copies
    });
    Ok(format!(
        "Local storage preflight passed. Replica {}, storage marker {}, checkpoint op {checkpoint}, applied op {applied}{unproven}, available bytes {available}, external-store authority {external}.{hints}\n{partitions}\nIGGY_PREFLIGHT {evidence}",
        topology.self_replica_id,
        String::from_utf8_lossy(marker).trim_end(),
    ))
}

async fn inspect_external_store(
    config: &ServerConfig,
    log_id: Option<u128>,
) -> Result<&'static str, ServerError> {
    Ok(match config.tiered_storage.backend {
        TieredStorageBackend::Fs => {
            let cluster = log_id.ok_or(ServerError::StoragePreflightStoreCheckpoint)?;
            inspect_fs_claim(&config.tiered_storage, cluster).await?;
            "filesystem claim verified"
        }
        TieredStorageBackend::None
            if config.geo.peers.is_empty() && config.geo.origin.is_empty() =>
        {
            "not configured"
        }
        TieredStorageBackend::None
        | TieredStorageBackend::S3
        | TieredStorageBackend::Gcs
        | TieredStorageBackend::MockS3 => "unverified",
    })
}

fn inspection_revision(recorded: Option<u64>, voters: Option<u8>, applied: u64) -> Option<u64> {
    // The reconciler waits for a new proof covering the recovered metadata
    // before loading copies. A sole voter settles only a pending proof.
    match voters {
        None => recorded,
        Some(1) if recorded != Some(STORAGE_REVISION_PENDING) => recorded,
        Some(_) => Some(applied),
    }
}

fn metadata_report(
    mut hints: String,
    wal_repair: Option<&str>,
    truncate_from: Option<u64>,
    unlisted: &[PathBuf],
) -> String {
    if let Some(repair) = wal_repair {
        hints.push('\n');
        hints.push_str(repair);
    }
    if let Some(from) = truncate_from {
        let _written = write!(
            hints,
            "\nBoot would truncate the metadata WAL from op {from}."
        );
    }
    for path in unlisted {
        let _written = write!(
            hints,
            "\nBoot would remove unlisted metadata segment {}.",
            path.display()
        );
    }
    hints
}

fn unproven_range(last_journaled_op: Option<u64>, applied: u64) -> String {
    last_journaled_op
        .filter(|last| *last > applied)
        .map_or_else(String::new, |last| {
            format!(
                ", unproven WAL ops {} through {last} not applied",
                applied + 1
            )
        })
}

fn unproven_report(hints: UnprovenAssignments, state: &StreamsInner) -> String {
    let (namespaces, unresolved) = hints.local(state);
    let mut report = String::new();
    for op in unresolved {
        let _written = write!(
            report,
            "\nUnproven WAL op {op} has partition assignments that could not be resolved against committed metadata."
        );
    }
    for (namespace, op) in namespaces {
        let _written = write!(
            report,
            "\nUnproven WAL op {op} may assign {} to this replica. This assignment was not inspected.",
            PartitionCopy(namespace)
        );
    }
    report
}

/// Refuse a disk that metadata retired from slot `node` or that differs from its bound disk.
fn check_disk_binding(
    cluster: &ClusterState,
    node: u8,
    disk: StorageIncarnation,
    admitted_by: Option<u64>,
    path: &Path,
) -> Result<(), ServerError> {
    if let Some(error) = retirement(cluster, node, disk, path) {
        return Err(error);
    }
    // The join record proves a bind that this disk has not applied yet.
    let lagging = admitted_by.is_some_and(|operation_id| {
        cluster
            .admissions
            .get(&operation_id)
            .map_or(cluster.revision < operation_id, |admission| {
                admission.state == AdmissionState::Pending
            })
    });
    if lagging {
        return Ok(());
    }
    if let Some(expected) = cluster.node_disk(node).filter(|expected| *expected != disk) {
        return Err(ServerError::StoragePreflightDiskBinding {
            path: path.to_owned(),
            node,
            expected,
            found: disk,
        });
    }
    Ok(())
}

/// A retained placement names its operation. After pruning, the released
/// admission and the metadata position of its release remain, and after that
/// only the record that the slot released the disk.
fn retirement(
    cluster: &ClusterState,
    node: u8,
    disk: StorageIncarnation,
    path: &Path,
) -> Option<ServerError> {
    if !disk.is_bound() {
        return None;
    }
    let retired = |operation_id, reason| ServerError::StoragePreflightDiskRetired {
        path: path.to_owned(),
        node,
        disk,
        operation_id,
        reason,
    };
    let removed = cluster.removed_metadata_voter(node).filter(|record| {
        let source = &record.source;
        let departed = source
            .members
            .iter()
            .position(|member| *member == node)
            .and_then(|index| source.incarnations.get(index).copied())
            .or_else(|| cluster.static_binding(node));
        departed == Some(disk)
    });
    if let Some(record) = removed {
        return Some(retired(
            record.operation_id,
            "the node left the metadata group",
        ));
    }
    if let Some(record) = cluster.placements.values().find(|record| {
        record.phase == PlacementPhase::Completed
            && record.kind.leaving_disk() == Some((node, disk))
    }) {
        let reason = if matches!(record.kind, PlacementKind::Evacuate { .. }) {
            "an evacuation of the node completed"
        } else {
            "a replacement of the node completed"
        };
        return Some(retired(record.operation_id, reason));
    }
    if cluster.node_disk(node) == Some(disk) {
        return None;
    }
    cluster
        .admissions
        .values()
        .find(|admission| {
            admission.slot.get() == node
                && admission.bound_incarnation == disk
                && admission.state == AdmissionState::Released
        })
        .map(|admission| ServerError::StoragePreflightReleasedAdmission {
            path: path.to_owned(),
            node,
            disk,
            retired_at: admission.updated_op,
            admission_id: admission.operation_id,
        })
        .or_else(|| {
            (cluster.node_disk(node).is_none() && cluster.is_released_disk(node, disk)).then(|| {
                ServerError::StoragePreflightReleasedDisk {
                    path: path.to_owned(),
                    node,
                    disk,
                }
            })
        })
}

async fn inspect_fs_claim(
    config: &TieredStorageConfig,
    cluster_uid: u128,
) -> Result<(), ServerError> {
    let layout = tiered_storage::layout(config)?;
    let store = FsStore::foreign(PathBuf::from(&config.path));
    let identity = compio::time::timeout(
        tiered_storage::identity_timeout(config),
        StoreIdentity::read(&store, &layout),
    )
    .await
    .map_err(|_| ServerError::StoragePreflightStoreTimeout {
        key: layout.identity_key(),
    })?
    .map_err(|source| ServerError::StoragePreflightStoreRead {
        key: layout.identity_key(),
        source,
    })?;
    let reason = match identity {
        IdentityRead::Found(found) if found.cluster_uid == cluster_uid => return Ok(()),
        IdentityRead::Found(_) => "the root is claimed by another cluster",
        IdentityRead::Invalid => "the claim is unreadable",
        IdentityRead::Missing => "the root has no claim",
    };
    Err(ServerError::StoragePreflightStoreIdentity {
        key: layout.identity_key(),
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::STORAGE_FORMAT;
    use crate::boot::STORAGE_FORMAT_FILE;
    use bytes::Bytes;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::cluster::{
        ManageClusterRequest, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
        WireClusterAction, WireMovePartition, WirePlacementStep,
    };
    use iggy_binary_protocol::requests::partitions::{
        CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest,
    };
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{
        Command, Operation, PrepareHeader, WireEncode, WireIdentifier, WireName, WireOptions,
    };
    use iggy_common::{ClusterNodeEndpoint, ClusterNodeId};
    use journal::Journal as _;
    use journal::prepare_journal::PrepareJournal;
    use message_bus::replica::auth::cluster_domain_id;
    use metadata::impls::METADATA_DIR;
    use metadata::impls::recovery::METADATA_JOURNAL_FILE;
    use metadata::stm::cluster::{
        AdmissionRecord, AdmissionState, BootstrapPhase, MetadataTransitionRecord,
        StoredConfiguration,
    };
    use metadata::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
    use server_common::Message;
    use server_common::sharding::{IggyNamespace, METADATA_GROUP};
    use std::collections::{BTreeMap, BTreeSet};

    const DISK_0: u128 = 0x10;
    const DISK_1: u128 = 0x11;
    const DISK_2: u128 = 0x12;
    const DISK_3: u128 = 0x13;
    const NEW_DISK: u128 = 0x20;
    const CONFIRMED: BootstrapPhase = BootstrapPhase::Confirmed {
        cut_op: 13,
        target_view: 2,
        confirm_op: 14,
    };

    #[test]
    fn given_a_stale_disk_revision_when_inspecting_should_follow_the_opening_voters() {
        assert_eq!(inspection_revision(Some(8), Some(2), 9), Some(9));
        assert_eq!(inspection_revision(Some(8), Some(1), 9), Some(8));
        assert_eq!(
            inspection_revision(Some(STORAGE_REVISION_PENDING), Some(1), 9),
            Some(9)
        );
        assert_eq!(inspection_revision(Some(8), None, 9), Some(8));
    }

    #[test]
    fn given_a_reused_static_slot_when_preflighting_should_require_the_current_disk() {
        let mut cluster = ClusterState::default();
        let old_disk = StorageIncarnation::from(11);
        let new_disk = StorageIncarnation::from(12);
        let path = Path::new("replica");
        let _: Option<StorageIncarnation> = cluster.static_bindings.insert(1, old_disk);
        check_disk_binding(&cluster, 1, old_disk, None, path).unwrap();
        let _: Option<AdmissionRecord> = cluster
            .admissions
            .insert(20, admission(20, 1, AdmissionState::Bound, 12));
        check_disk_binding(&cluster, 1, new_disk, Some(20), path).unwrap();
        assert!(matches!(
            check_disk_binding(&cluster, 1, old_disk, None, path),
            Err(ServerError::StoragePreflightDiskBinding { expected, found, .. })
                if expected == new_disk && found == old_disk
        ));
    }

    #[test]
    fn given_a_removed_static_voter_when_preflighting_its_disk_should_refuse_the_departed_incarnation()
     {
        let path = Path::new("replica");
        let mut cluster = static_cluster(&[DISK_0, DISK_1, DISK_2]);
        let target = voters(1, &[0, 1], &[DISK_0, DISK_1]);
        let mut removal = transition(10, voters(0, &[0, 1, 2], &[]), target.clone());
        removal.phase = BootstrapPhase::Authorized;
        let _: Option<MetadataTransitionRecord> =
            cluster.metadata_transitions.insert(10, removal.clone());
        check_disk_binding(&cluster, 2, StorageIncarnation::from(DISK_2), None, path).unwrap();

        for phase in [
            BootstrapPhase::Cut {
                cut_op: 13,
                cut_view: 1,
                target_view: 2,
            },
            CONFIRMED,
        ] {
            removal.phase = phase;
            let _: Option<MetadataTransitionRecord> =
                cluster.metadata_transitions.insert(10, removal.clone());
            cluster.metadata_configuration =
                matches!(phase, BootstrapPhase::Confirmed { .. }).then(|| target.clone());
            assert_eq!(
                cluster.node_disk(2),
                Some(StorageIncarnation::from(DISK_2)),
                "the static binding outlives the removal"
            );
            assert!(matches!(
                check_disk_binding(&cluster, 2, StorageIncarnation::from(DISK_2), None, path),
                Err(ServerError::StoragePreflightDiskRetired {
                    node: 2,
                    disk,
                    operation_id: 10,
                    reason: "the node left the metadata group",
                    ..
                }) if disk == StorageIncarnation::from(DISK_2)
            ));
            check_disk_binding(&cluster, 0, StorageIncarnation::from(DISK_0), None, path).unwrap();
        }
    }

    #[test]
    fn given_a_removed_admitted_voter_when_preflighting_its_disk_should_refuse_it_although_its_admission_stays_bound()
     {
        let path = Path::new("replica");
        let mut cluster = static_cluster(&[DISK_0, DISK_1, DISK_2]);
        let _: Option<AdmissionRecord> = cluster
            .admissions
            .insert(5, admission(5, 3, AdmissionState::Bound, DISK_3));
        let grown = voters(1, &[0, 1, 2, 3], &[DISK_0, DISK_1, DISK_2, DISK_3]);
        let shrunk = voters(2, &[0, 1, 2], &[DISK_0, DISK_1, DISK_2]);
        let _: Option<MetadataTransitionRecord> = cluster
            .metadata_transitions
            .insert(6, transition(6, voters(0, &[0, 1, 2], &[]), grown.clone()));
        let _: Option<MetadataTransitionRecord> = cluster
            .metadata_transitions
            .insert(10, transition(10, grown, shrunk.clone()));
        cluster.metadata_configuration = Some(shrunk);
        assert_eq!(cluster.node_disk(3), Some(StorageIncarnation::from(DISK_3)));

        assert!(matches!(
            check_disk_binding(&cluster, 3, StorageIncarnation::from(DISK_3), Some(5), path),
            Err(ServerError::StoragePreflightDiskRetired {
                node: 3,
                operation_id: 10,
                reason: "the node left the metadata group",
                ..
            })
        ));
    }

    #[test]
    fn given_a_completed_evacuation_when_preflighting_the_released_disk_should_refuse_it_without_a_slot_binding()
     {
        let path = Path::new("replica");
        let disk = StorageIncarnation::from(DISK_3);
        let mut cluster = static_cluster(&[DISK_0, DISK_1, DISK_2]);
        let mut released = admission(5, 3, AdmissionState::Released, DISK_3);
        released.updated_op = 9;
        let _: Option<AdmissionRecord> = cluster.admissions.insert(5, released);
        let _: Option<PlacementRecord> = cluster.placements.insert(
            8,
            completed(
                8,
                PlacementKind::Evacuate {
                    node: 3,
                    incarnation: disk,
                },
            ),
        );
        assert_eq!(cluster.node_disk(3), None);

        assert!(matches!(
            check_disk_binding(&cluster, 3, disk, Some(5), path),
            Err(ServerError::StoragePreflightDiskRetired {
                node: 3,
                operation_id: 8,
                reason: "an evacuation of the node completed",
                ..
            })
        ));
        let _: Option<PlacementRecord> = cluster.placements.remove(&8);
        let error = check_disk_binding(&cluster, 3, disk, Some(5), path).unwrap_err();
        assert!(matches!(
            error,
            ServerError::StoragePreflightReleasedAdmission {
                node: 3,
                retired_at: 9,
                admission_id: 5,
                ..
            }
        ));
        assert!(
            error
                .to_string()
                .contains("retired at metadata op 9, admitted by operation 5")
        );

        let _: Option<AdmissionRecord> = cluster.admissions.remove(&5);
        assert!(check_disk_binding(&cluster, 3, disk, None, path).is_ok());
        let _: bool = cluster.released_disks.insert((3, disk));
        assert!(matches!(
            check_disk_binding(&cluster, 3, disk, None, path),
            Err(ServerError::StoragePreflightReleasedDisk { node: 3, .. })
        ));
    }

    #[test]
    fn given_a_released_slot_when_a_later_learner_or_promoted_voter_holds_it_should_accept_only_its_disk()
     {
        let path = Path::new("replica");
        let new_disk = StorageIncarnation::from(NEW_DISK);
        let mut replaced = static_cluster(&[DISK_0, DISK_1, DISK_2]);
        let _: Option<PlacementRecord> = replaced.placements.insert(
            8,
            completed(
                8,
                PlacementKind::Replace {
                    node: 1,
                    incarnation: StorageIncarnation::from(DISK_1),
                    spare: 3,
                },
            ),
        );
        let _: Option<AdmissionRecord> = replaced
            .admissions
            .insert(20, admission(20, 1, AdmissionState::Bound, NEW_DISK));
        assert_ne!(replaced.released_slots() & (1 << 1), 0);
        check_disk_binding(&replaced, 1, new_disk, Some(20), path).unwrap();
        assert!(matches!(
            check_disk_binding(&replaced, 1, StorageIncarnation::from(DISK_1), None, path),
            Err(ServerError::StoragePreflightDiskRetired {
                node: 1,
                operation_id: 8,
                reason: "a replacement of the node completed",
                ..
            })
        ));

        let mut removed = static_cluster(&[DISK_0, DISK_1, DISK_2]);
        let shrunk = voters(1, &[0, 1], &[DISK_0, DISK_1]);
        let _: Option<MetadataTransitionRecord> = removed.metadata_transitions.insert(
            10,
            transition(10, voters(0, &[0, 1, 2], &[]), shrunk.clone()),
        );
        removed.metadata_configuration = Some(shrunk.clone());
        let _: Option<AdmissionRecord> = removed
            .admissions
            .insert(20, admission(20, 2, AdmissionState::Bound, NEW_DISK));
        check_disk_binding(&removed, 2, new_disk, Some(20), path).unwrap();
        let grown = voters(2, &[0, 1, 2], &[DISK_0, DISK_1, NEW_DISK]);
        let _: Option<MetadataTransitionRecord> = removed
            .metadata_transitions
            .insert(25, transition(25, shrunk, grown.clone()));
        removed.metadata_configuration = Some(grown);
        check_disk_binding(&removed, 2, new_disk, Some(20), path).unwrap();
        assert!(matches!(
            check_disk_binding(&removed, 2, StorageIncarnation::from(DISK_2), None, path),
            Err(ServerError::StoragePreflightDiskBinding { node: 2, expected, .. })
                if expected == new_disk
        ));
    }

    #[test]
    fn given_an_original_unbound_slot_when_preflighting_should_pass_any_disk_and_refuse_an_unknown_one_of_a_bound_slot()
     {
        let path = Path::new("replica");
        let mut cluster = ClusterState::default();
        let _: Option<StorageIncarnation> = cluster
            .static_bindings
            .insert(0, StorageIncarnation::from(DISK_0));
        for disk in [
            StorageIncarnation::UNBOUND,
            StorageIncarnation::from(NEW_DISK),
        ] {
            check_disk_binding(&cluster, 1, disk, None, path).unwrap();
            assert!(matches!(
                check_disk_binding(&cluster, 0, disk, None, path),
                Err(ServerError::StoragePreflightDiskBinding { node: 0, expected, found, .. })
                    if expected == StorageIncarnation::from(DISK_0) && found == disk
            ));
        }
    }

    #[test]
    fn given_a_learner_whose_state_lags_its_admission_when_preflighting_should_accept_the_admitted_disk()
     {
        let path = Path::new("replica");
        let new_disk = StorageIncarnation::from(NEW_DISK);
        let mut cluster = static_cluster(&[DISK_0, DISK_1, DISK_2]);
        let _: Option<PlacementRecord> = cluster.placements.insert(
            8,
            completed(
                8,
                PlacementKind::Replace {
                    node: 1,
                    incarnation: StorageIncarnation::from(DISK_1),
                    spare: 3,
                },
            ),
        );
        cluster.revision = 9;
        check_disk_binding(&cluster, 1, new_disk, Some(20), path).unwrap();
        let mut pending = admission(20, 1, AdmissionState::Pending, 0);
        pending.bound_incarnation = StorageIncarnation::UNBOUND;
        let _: Option<AdmissionRecord> = cluster.admissions.insert(20, pending);
        cluster.revision = 20;
        check_disk_binding(&cluster, 1, new_disk, Some(20), path).unwrap();
        for unproven in [None, Some(5)] {
            assert!(matches!(
                check_disk_binding(&cluster, 1, new_disk, unproven, path),
                Err(ServerError::StoragePreflightDiskBinding { node: 1, expected, .. })
                    if expected == StorageIncarnation::from(DISK_1)
            ));
        }
    }

    #[compio::test]
    async fn given_bindings_committed_only_in_the_wal_when_the_disk_lost_its_identity_should_refuse_it_read_only()
     {
        let (directory, config, disk) = stopped_node().await;
        journal_reports(
            directory.path(),
            &[
                (
                    0,
                    ReportClusterTransitionRequest::BindStaticDisk {
                        slot: 0,
                        incarnation: u128::from(disk),
                    },
                ),
                (
                    1,
                    ReportClusterTransitionRequest::BindStaticDisk {
                        slot: 1,
                        incarnation: DISK_1,
                    },
                ),
                (
                    2,
                    ReportClusterTransitionRequest::BindStaticDisk {
                        slot: 0,
                        incarnation: u128::from(disk),
                    },
                ),
            ],
        )
        .await;
        let identity = directory.path().join("storage.identity");
        let identity_bytes = std::fs::read(&identity).unwrap();
        std::fs::remove_file(&identity).unwrap();
        let before_refusal = every_file(directory.path());
        let refusal = inspect_stopped_replica(config.clone(), Some(0)).await;
        assert!(
            matches!(
                &refusal,
                Err(ServerError::StoragePreflightDiskBinding { node: 0, expected, found, .. })
                    if *expected == disk && *found == StorageIncarnation::UNBOUND
            ),
            "{refusal:?}"
        );
        assert_eq!(every_file(directory.path()), before_refusal);

        std::fs::write(&identity, identity_bytes).unwrap();
        let orphan = directory
            .path()
            .join("metadata/streams-00000000000000ab.seg");
        std::fs::write(&orphan, b"unlisted").unwrap();
        let before_report = every_file(directory.path());
        let report = inspect_stopped_replica(config, Some(0)).await.unwrap();
        assert!(
            report.contains(
                "checkpoint op 0, applied op 2, unproven WAL ops 3 through 3 not applied"
            ),
            "{report}"
        );
        assert!(
            report.contains("Boot would remove unlisted metadata segment"),
            "{report}"
        );
        assert!(report.contains("streams-00000000000000ab.seg"), "{report}");
        assert!(
            report.contains("Learner copies staged by open moves"),
            "{report}"
        );
        assert_eq!(every_file(directory.path()), before_report);
    }

    #[compio::test]
    async fn given_a_binding_only_prepared_in_the_wal_when_the_disk_lost_its_identity_should_pass_and_report_the_unproven_op()
     {
        let (directory, config, disk) = stopped_node().await;
        journal_reports(
            directory.path(),
            &[(
                0,
                ReportClusterTransitionRequest::BindStaticDisk {
                    slot: 0,
                    incarnation: u128::from(disk),
                },
            )],
        )
        .await;
        std::fs::remove_file(directory.path().join("storage.identity")).unwrap();
        let before = every_file(directory.path());
        let report = inspect_stopped_replica(config, Some(0)).await.unwrap();
        assert!(
            report.contains(
                "checkpoint op 0, applied op 0, unproven WAL ops 1 through 1 not applied"
            ),
            "{report}"
        );
        assert_eq!(every_file(directory.path()), before);
    }

    #[compio::test]
    async fn given_unproven_creates_and_moves_when_preflighting_should_report_only_local_hints() {
        let (directory, config, _disk) = stopped_node().await;
        let assignment = |partition, members| CreatedPartitionAssignment {
            partition_id: partition,
            consensus_group_id: 700 + u64::from(partition),
            initial_view: 0,
            members,
        };
        let create = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(1),
                partitions_count: 2,
                name: WireName::new("prepared").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![assignment(0, vec![0]), assignment(1, vec![1])],
            initial_segments_count: 1,
        };
        let add = CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(2),
                partitions_count: 1,
            },
            partitions: vec![assignment(0, Vec::new())],
        };
        let movement = ManageClusterResolvedRequest {
            static_roster: 3,
            request: ManageClusterRequest {
                request_id: 7,
                expected_revision: 1,
                action: WireClusterAction::MovePartition(WireMovePartition {
                    stream_id: 1,
                    topic_id: 2,
                    partition_id: 3,
                    target_nodes: vec![0],
                    primary_node: 0,
                }),
            },
        };
        let placement = ReportClusterTransitionRequest::AdvancePlacement {
            operation_id: 9,
            expected_revision: 1,
            step: WirePlacementStep::Move {
                namespace: IggyNamespace::new(1, 2, 4).inner(),
                partition_incarnation: 7,
                from: 1,
                to: 0,
                primary: 0,
            },
        };
        journal_prepares(
            directory.path(),
            &[
                (0, Operation::CreateTopicWithAssignments, create.to_bytes()),
                (
                    0,
                    Operation::CreatePartitionsWithAssignments,
                    add.to_bytes(),
                ),
                (0, Operation::ManageClusterResolved, movement.to_bytes()),
                (0, Operation::ReportClusterTransition, placement.to_bytes()),
                (
                    0,
                    Operation::CreatePartitionsWithAssignments,
                    add.to_bytes(),
                ),
            ],
        )
        .await;
        let before = every_file(directory.path());
        let report = inspect_stopped_replica(config, Some(0)).await.unwrap();
        assert!(
            report.contains("applied op 0, unproven WAL ops 1 through 5 not applied"),
            "{report}"
        );
        for partition in [3, 4] {
            let namespace = IggyNamespace::new(1, 2, partition).inner();
            assert!(
                report.contains(&format!("partition {partition} (namespace {namespace})")),
                "{report}"
            );
        }
        assert!(
            report
                .contains("Unproven WAL op 1 has partition assignments that could not be resolved"),
            "{report}"
        );
        assert!(!report.contains("namespace 700"), "{report}");
        assert_eq!(
            report.matches("This assignment was not inspected.").count(),
            2,
            "{report}"
        );
        assert!(report.contains("Partition copies assigned: 0."), "{report}");
        assert_eq!(every_file(directory.path()), before);
    }

    #[compio::test]
    async fn given_a_filesystem_store_claim_when_preflighting_should_check_its_owner_read_only() {
        let directory = tempfile::tempdir().unwrap();
        let config = TieredStorageConfig {
            path: directory.path().display().to_string(),
            backend: TieredStorageBackend::Fs,
            ..TieredStorageConfig::default()
        };
        assert!(matches!(
            inspect_fs_claim(&config, 1).await,
            Err(ServerError::StoragePreflightStoreIdentity {
                reason: "the root has no claim",
                ..
            })
        ));
        let layout = tiered_storage::layout(&config).unwrap();
        let store = FsStore::new(directory.path());
        assert!(
            StoreIdentity { cluster_uid: 1 }
                .claim(&store, &layout)
                .await
                .unwrap()
        );
        let claim = directory.path().join(layout.identity_key());
        let before = std::fs::read(&claim).unwrap();
        inspect_fs_claim(&config, 1).await.unwrap();
        assert!(matches!(
            inspect_fs_claim(&config, 2).await,
            Err(ServerError::StoragePreflightStoreIdentity {
                reason: "the root is claimed by another cluster",
                ..
            })
        ));
        assert_eq!(std::fs::read(&claim).unwrap(), before);
    }

    /// Node 0 of the shipped two-node roster, stopped, with a marker and a minted disk.
    async fn stopped_node() -> (tempfile::TempDir, ServerConfig, StorageIncarnation) {
        let directory = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = directory.path().display().to_string();
        std::fs::write(directory.path().join(STORAGE_FORMAT_FILE), STORAGE_FORMAT).unwrap();
        let disk = storage_identity::load_or_mint(
            directory.path(),
            cluster_domain_id(&config.cluster.name),
            0,
        )
        .await
        .unwrap()
        .identity
        .storage_incarnation;
        (directory, config, disk)
    }

    /// Journal `reports` as chained ops 1 and up, each with its commit stamp.
    async fn journal_reports(directory: &Path, reports: &[(u64, ReportClusterTransitionRequest)]) {
        let prepares: Vec<_> = reports
            .iter()
            .map(|(commit, report)| {
                (
                    *commit,
                    Operation::ReportClusterTransition,
                    report.to_bytes(),
                )
            })
            .collect();
        journal_prepares(directory, &prepares).await;
    }

    async fn journal_prepares(directory: &Path, prepares: &[(u64, Operation, Bytes)]) {
        let metadata = directory.join(METADATA_DIR);
        std::fs::create_dir_all(&metadata).unwrap();
        let journal = PrepareJournal::open(&metadata.join(METADATA_JOURNAL_FILE), 0)
            .await
            .unwrap();
        let header_size = size_of::<PrepareHeader>();
        let mut parent = 0;
        for (op, (commit, operation, body)) in (1..).zip(prepares) {
            let size = header_size + body.len();
            let mut message = Message::<PrepareHeader>::new(size);
            message.as_mut_slice()[header_size..].copy_from_slice(body);
            *bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut message.as_mut_slice()[..header_size],
            ) = PrepareHeader {
                command: Command::Prepare,
                operation: *operation,
                size: u32::try_from(size).unwrap(),
                op,
                commit: *commit,
                parent,
                timestamp: op,
                retry_capacity: u32::try_from(consensus::CLIENTS_TABLE_MAX).unwrap(),
                group: METADATA_GROUP,
                checksum_body: u128::from(iggy_common::calculate_checksum(body)),
                ..PrepareHeader::default()
            };
            let message = consensus::seal_prepare_checksum(message);
            parent = message.header().checksum;
            journal.append(message).await.unwrap();
        }
        journal.storage_ref().fsync().await.unwrap();
    }

    /// Every directory and file under `directory`, each file with its bytes.
    fn every_file(directory: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        let mut entries = BTreeMap::new();
        let mut pending = vec![directory.to_owned()];
        while let Some(next) = pending.pop() {
            for entry in std::fs::read_dir(&next).unwrap() {
                let path = entry.unwrap().path();
                let contents = if path.is_dir() {
                    pending.push(path.clone());
                    None
                } else {
                    Some(std::fs::read(&path).unwrap())
                };
                let _: Option<Option<Vec<u8>>> = entries.insert(path, contents);
            }
        }
        entries
    }

    /// Static nodes `0..disks.len()`, each bound to its disk.
    fn static_cluster(disks: &[u128]) -> ClusterState {
        let mut cluster = ClusterState::default();
        for (slot, disk) in (0..).zip(disks) {
            let _: Option<StorageIncarnation> = cluster
                .static_bindings
                .insert(slot, StorageIncarnation::from(*disk));
        }
        cluster
    }

    fn voters(epoch: u64, members: &[u8], disks: &[u128]) -> StoredConfiguration {
        StoredConfiguration {
            epoch,
            members: members.to_vec(),
            incarnations: disks
                .iter()
                .copied()
                .map(StorageIncarnation::from)
                .collect(),
        }
    }

    /// A confirmed change of the metadata voters from `source` to `target`.
    fn transition(
        operation_id: u64,
        source: StoredConfiguration,
        target: StoredConfiguration,
    ) -> MetadataTransitionRecord {
        MetadataTransitionRecord {
            operation_id,
            request_id: u128::from(operation_id),
            source,
            target,
            primary_node: 0,
            staged_nodes: 0,
            phase: CONFIRMED,
            created_at_us: 1,
            updated_op: operation_id,
        }
    }

    fn admission(
        operation_id: u64,
        slot: u8,
        state: AdmissionState,
        disk: u128,
    ) -> AdmissionRecord {
        AdmissionRecord {
            operation_id,
            request_id: u128::from(operation_id),
            slot: ClusterNodeId::try_from(slot).unwrap(),
            endpoint: ClusterNodeEndpoint {
                name: "replacement".into(),
                ip: "127.0.0.1".into(),
                tcp: 0,
                quic: 0,
                http: 0,
                websocket: 0,
                replica: 8101,
            },
            rack: None,
            verifier: None,
            bound_incarnation: StorageIncarnation::from(disk),
            created_at_us: 1,
            expires_at_op_timestamp: 2,
            updated_op: operation_id + 1,
            state,
            certificate: None,
        }
    }

    fn completed(operation_id: u64, kind: PlacementKind) -> PlacementRecord {
        PlacementRecord {
            operation_id,
            request_id: u128::from(operation_id),
            static_roster: 0b111,
            kind,
            phase: PlacementPhase::Completed,
            revision: operation_id,
            inflight: BTreeSet::new(),
            moves_started: 0,
            moves_completed: 0,
            moves_abandoned: 0,
            created_at_us: 1,
        }
    }
}
