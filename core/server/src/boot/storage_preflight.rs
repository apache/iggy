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

use super::topology::resolve_tcp_topology;
use super::{load_boot_config, metadata_recovery_identity, validate_storage_format};
use crate::join::inspect_join_record;
use crate::server_error::ServerError;
use crate::{metadata_bootstrap, storage_identity, tiered_storage};
use configs::tiered_storage::{TieredStorageBackend, TieredStorageConfig};
use iggy_common::StorageIncarnation;
use iggy_object_store::{FsStore, IdentityRead, StoreIdentity};
use metadata::ReplicaIdentity;
use metadata::impls::recovery::inspect_recovery;
use metadata::stm::cluster::ClusterState;
use metadata::stm::snapshot::Snapshot;
use std::path::{Path, PathBuf};

/// Check the local metadata of a stopped replica and report its observed boundary.
///
/// # Errors
/// Returns the first invalid local storage prerequisite.
pub async fn storage_preflight(replica_id: Option<u8>) -> Result<String, ServerError> {
    let mut config = load_boot_config(replica_id, false).await?;
    let path = PathBuf::from(config.get_system_path());
    let marker = validate_storage_format(&path)?
        .ok_or_else(|| ServerError::StoragePreflightUnmarked { path: path.clone() })?;
    let admission = inspect_join_record(&config, replica_id).await?;
    if let Some(record) = &admission {
        record.restore_formation(&mut config)?;
    }
    let topology = resolve_tcp_topology(&config, replica_id, admission)?;
    let identity = ReplicaIdentity {
        cluster: topology.cluster_id,
        replica_id: topology.self_replica_id,
        replica_count: topology.replica_count,
    };
    let disk = storage_identity::load(&path, identity.cluster, identity.replica_id)
        .await?
        .map_or(StorageIncarnation::UNBOUND, |record| {
            record.storage_incarnation
        });
    let bootstrap = metadata_bootstrap::load(&path, identity.cluster, identity.replica_id).await?;
    let recovery_identity =
        metadata_recovery_identity(identity, disk, bootstrap, topology.admission.as_ref())?;
    let inspection = inspect_recovery(&path, recovery_identity, config.metadata.journal_slots)
        .await
        .map_err(ServerError::MetadataRecovery)?;
    let snapshot = inspection.snapshot;
    if let Some(cluster) = snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.snapshot().streams.as_ref())
        .map(|streams| &streams.cluster)
    {
        if let Some(formed) = cluster
            .static_roster_size()
            .filter(|formed| *formed != usize::from(identity.replica_count))
        {
            return Err(ServerError::StaticRosterChanged {
                configured: identity.replica_count,
                formed,
            });
        }
        check_disk_binding(cluster, identity.replica_id, disk, &path)?;
    }

    let available =
        fs2::available_space(&path).map_err(|source| ServerError::StoragePreflightCapacity {
            path: path.clone(),
            source,
        })?;
    let external = match config.tiered_storage.backend {
        TieredStorageBackend::Fs => {
            let cluster = inspection
                .log_id
                .ok_or(ServerError::StoragePreflightStoreCheckpoint)?;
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
    };
    let checkpoint = snapshot.as_ref().map_or(0, Snapshot::sequence_number);
    Ok(format!(
        "Local metadata preflight passed. Replica {}, storage marker {}, checkpoint op {checkpoint}, available bytes {available}, external-store authority {external}.",
        identity.replica_id,
        String::from_utf8_lossy(marker).trim_end(),
    ))
}

fn check_disk_binding(
    cluster: &ClusterState,
    node: u8,
    disk: StorageIncarnation,
    path: &Path,
) -> Result<(), ServerError> {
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
    use iggy_common::{ClusterNodeEndpoint, ClusterNodeId};
    use metadata::stm::cluster::{AdmissionRecord, AdmissionState};

    #[test]
    fn given_a_reused_static_slot_when_preflighting_should_require_the_current_disk() {
        let mut cluster = ClusterState::default();
        let old_disk = StorageIncarnation::from(11);
        let new_disk = StorageIncarnation::from(12);
        let path = Path::new("replica");
        let _: Option<StorageIncarnation> = cluster.static_bindings.insert(1, old_disk);
        check_disk_binding(&cluster, 1, old_disk, path).unwrap();
        let _: Option<AdmissionRecord> = cluster.admissions.insert(
            20,
            AdmissionRecord {
                operation_id: 20,
                request_id: 42,
                slot: ClusterNodeId::try_from(1).unwrap(),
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
                bound_incarnation: new_disk,
                created_at_us: 1,
                expires_at_op_timestamp: 2,
                updated_op: 21,
                state: AdmissionState::Bound,
                certificate: None,
            },
        );
        check_disk_binding(&cluster, 1, new_disk, path).unwrap();
        assert!(matches!(
            check_disk_binding(&cluster, 1, old_disk, path),
            Err(ServerError::StoragePreflightDiskBinding { expected, found, .. })
                if expected == new_disk && found == old_disk
        ));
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
}
