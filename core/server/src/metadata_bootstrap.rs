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

use crate::storage_identity::publish_file;
use compio::io::AsyncReadAtExt;
use configs::cluster::{AdvertisedAddressSelector, ClusterNodeConfig, TransportPorts};
use consensus::{BootstrapPhase, MetadataBootstrap, MetadataBootstrapError};
use iggy_common::{StorageIncarnation, calculate_checksum};
use serde::{Deserialize, Serialize};
use server_common::fatal::NoteDescriptorExhaustion;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// File name of the metadata bootstrap record, in the data directory
/// (`path` of the server config).
pub const METADATA_BOOTSTRAP_FILE: &str = "metadata.bootstrap";
const METADATA_BOOTSTRAP_TEMPORARY_FILE: &str = "metadata.bootstrap.tmp";

/// Why the metadata bootstrap record or the formation record could not be
/// read or written.
#[derive(Debug, Error)]
pub enum MetadataBootstrapFileError {
    /// The file system refused a read, a write or the publish of the record,
    /// or the formation record could not be encoded.
    #[error("cannot read or write the metadata bootstrap record at {path}: {source}")]
    Io {
        /// The record file.
        path: PathBuf,
        /// The error of the failed operation.
        #[source]
        source: std::io::Error,
    },
    /// A record is present but does not verify, or belongs to another
    /// cluster, node or format version. Boot stops and the file stays.
    #[error(
        "the metadata bootstrap record at {path} cannot be used: {reason}. Boot is refused, as this node could vote in a metadata group it left. Restore the file from a backup of this node"
    )]
    Refused {
        /// The record file.
        path: PathBuf,
        /// What the check found wrong with the stored bytes.
        reason: MetadataBootstrapError,
    },
    /// The new record would move the stored one back to an earlier
    /// operation, phase or directory revision, or names another source,
    /// target or primary under the same operation id.
    #[error(
        "the metadata bootstrap record at {path} holds operation {stored_operation} in phase {stored_phase}, which a record of operation {operation} in phase {phase} would roll back"
    )]
    Regressed {
        /// The record file.
        path: PathBuf,
        /// Operation id of the record on disk.
        stored_operation: u64,
        /// Phase name of the record on disk.
        stored_phase: &'static str,
        /// Operation id of the refused record.
        operation: u64,
        /// Phase name of the refused record.
        phase: &'static str,
    },
}

const FORMATION: &str = "metadata.formation";
const IP_FORMATION_VERSION: u16 = 1;
const FORMATION_VERSION: u16 = 2;
const FORMATION_CHECKSUM_LEN: usize = size_of::<u64>();
const MAX_FORMATION_LEN: usize = iggy_binary_protocol::MAX_RECORD_SIZE + FORMATION_CHECKSUM_LEN;

/// The formed roster, in its own types so a later node config change still reads it.
#[derive(Serialize, Deserialize)]
struct FormationRecord {
    version: u16,
    cluster: u128,
    node: u8,
    disk: StorageIncarnation,
    nodes: Vec<FormationNode>,
}

#[derive(Deserialize)]
struct FormationVersion {
    version: u16,
}

#[derive(Serialize, Deserialize)]
struct FormationNode {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hostname: Option<String>,
    advertised_address: Option<String>,
    advertised_addresses: Vec<FormationAddress>,
    replica_id: u8,
    ports: FormationPorts,
    rack: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct FormationAddress {
    client_cidr: String,
    address: String,
}

#[derive(Serialize, Deserialize)]
struct FormationPorts {
    tcp: Option<u16>,
    quic: Option<u16>,
    http: Option<u16>,
    websocket: Option<u16>,
    tcp_replica: Option<u16>,
}

impl From<&ClusterNodeConfig> for FormationNode {
    fn from(node: &ClusterNodeConfig) -> Self {
        Self {
            name: node.name.clone(),
            ip: node.ip.clone(),
            hostname: node.hostname.clone(),
            advertised_address: node.advertised_address.clone(),
            advertised_addresses: node
                .advertised_addresses
                .iter()
                .map(|selector| FormationAddress {
                    client_cidr: selector.client_cidr.clone(),
                    address: selector.address.clone(),
                })
                .collect(),
            replica_id: node.replica_id,
            ports: FormationPorts {
                tcp: node.ports.tcp,
                quic: node.ports.quic,
                http: node.ports.http,
                websocket: node.ports.websocket,
                tcp_replica: node.ports.tcp_replica,
            },
            rack: node.rack.clone(),
        }
    }
}

impl From<FormationNode> for ClusterNodeConfig {
    fn from(node: FormationNode) -> Self {
        Self {
            name: node.name,
            ip: node.ip,
            hostname: node.hostname,
            advertised_address: node.advertised_address,
            advertised_addresses: node
                .advertised_addresses
                .into_iter()
                .map(|selector| AdvertisedAddressSelector {
                    client_cidr: selector.client_cidr,
                    address: selector.address,
                })
                .collect(),
            replica_id: node.replica_id,
            ports: TransportPorts {
                tcp: node.ports.tcp,
                quic: node.ports.quic,
                http: node.ports.http,
                websocket: node.ports.websocket,
                tcp_replica: node.ports.tcp_replica,
            },
            rack: node.rack,
        }
    }
}

pub(crate) async fn record_formation(
    directory: &Path,
    cluster: u128,
    node: u8,
    disk: StorageIncarnation,
    nodes: &[ClusterNodeConfig],
) -> Result<(), MetadataBootstrapFileError> {
    let path = directory.join(FORMATION);
    let record = FormationRecord {
        version: if nodes.iter().any(|member| member.hostname.is_some()) {
            FORMATION_VERSION
        } else {
            IP_FORMATION_VERSION
        },
        cluster,
        node,
        disk,
        nodes: nodes.iter().map(FormationNode::from).collect(),
    };
    let mut bytes =
        serde_json::to_vec(&record).map_err(|error| MetadataBootstrapFileError::Io {
            path: path.clone(),
            source: error.into(),
        })?;
    if bytes.len() > iggy_binary_protocol::MAX_RECORD_SIZE {
        return Err(MetadataBootstrapFileError::Io {
            path,
            source: std::io::Error::new(
                ErrorKind::InvalidData,
                "cluster formation exceeds the join record limit",
            ),
        });
    }
    bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());
    publish_file(directory, FORMATION, "metadata.formation.tmp", bytes)
        .await
        .map_err(|source| MetadataBootstrapFileError::Io { path, source })
}

pub(crate) fn formation(
    directory: &Path,
    cluster: u128,
    node: u8,
    disk: StorageIncarnation,
) -> Result<Vec<ClusterNodeConfig>, MetadataBootstrapFileError> {
    let path = directory.join(FORMATION);
    let io_error = |source| MetadataBootstrapFileError::Io {
        path: path.clone(),
        source,
    };
    let corrupt = || MetadataBootstrapFileError::Refused {
        path: path.clone(),
        reason: MetadataBootstrapError::Corrupt,
    };
    let length = std::fs::metadata(&path).map_err(io_error)?.len();
    if !usize::try_from(length).is_ok_and(|len| len <= MAX_FORMATION_LEN) {
        return Err(corrupt());
    }
    let bytes = std::fs::read(&path).map_err(io_error)?;
    let (body, checksum) = bytes
        .split_at_checked(
            bytes
                .len()
                .checked_sub(FORMATION_CHECKSUM_LEN)
                .ok_or_else(corrupt)?,
        )
        .ok_or_else(corrupt)?;
    if checksum != calculate_checksum(body).to_le_bytes() {
        return Err(corrupt());
    }
    let version = serde_json::from_slice::<FormationVersion>(body)
        .map_err(|_| corrupt())?
        .version;
    if !matches!(version, IP_FORMATION_VERSION | FORMATION_VERSION) {
        return Err(MetadataBootstrapFileError::Refused {
            path: path.clone(),
            reason: MetadataBootstrapError::UnsupportedVersion { version },
        });
    }
    let record: FormationRecord = serde_json::from_slice(body).map_err(|_| corrupt())?;
    if (record.cluster, record.node, record.disk) != (cluster, node, disk)
        || !disk.is_bound()
        || record.nodes.iter().any(|member| {
            member.ip.is_some() == member.hostname.is_some()
                || (version == IP_FORMATION_VERSION && member.hostname.is_some())
        })
    {
        return Err(corrupt());
    }
    Ok(record
        .nodes
        .into_iter()
        .map(ClusterNodeConfig::from)
        .collect())
}

/// The bootstrap record on this node's disk, `None` when no transition of
/// the metadata group ever reached it.
///
/// # Errors
/// A present record that does not verify or belongs to another cluster or
/// node refuses boot. It is never replaced.
pub async fn load(
    directory: &Path,
    cluster: u128,
    node: u8,
) -> Result<Option<MetadataBootstrap>, MetadataBootstrapFileError> {
    let path = directory.join(METADATA_BOOTSTRAP_FILE);
    let io_error = |source| MetadataBootstrapFileError::Io {
        path: path.clone(),
        source,
    };
    let refused = |reason| MetadataBootstrapFileError::Refused {
        path: path.clone(),
        reason,
    };
    let file = match compio::fs::File::open(&path)
        .await
        .note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(error)),
    };
    let length = file.metadata().await.map_err(io_error)?.len();
    let Some(length) = usize::try_from(length)
        .ok()
        .filter(|length| *length <= MetadataBootstrap::MAX_ENCODED_LEN)
    else {
        return Err(refused(MetadataBootstrapError::Corrupt));
    };
    let (result, bytes) = file.read_exact_at(vec![0; length], 0).await.into();
    result.map_err(io_error)?;
    let mut record = MetadataBootstrap::decode(&bytes).map_err(refused)?;
    if record.cluster != cluster {
        return Err(refused(MetadataBootstrapError::Cluster {
            expected: cluster,
            found: record.cluster,
        }));
    }
    if record.node != node {
        return Err(refused(MetadataBootstrapError::Node {
            expected: node,
            found: record.node,
        }));
    }
    for peer in &mut record.endpoints {
        peer.endpoint = crate::boot::rehearsal::replica(peer.slot, peer.endpoint.clone())
            .ok_or_else(|| refused(MetadataBootstrapError::Corrupt))?;
    }
    Ok(Some(record))
}

/// Durably replace the bootstrap record with `record`, unless it would roll
/// the stored one back to an earlier transition, phase or directory.
///
/// # Errors
/// The refusals of [`load`], a regression, or an I/O error while publishing,
/// after which the previous record stands.
pub async fn record(
    directory: &Path,
    record: &MetadataBootstrap,
) -> Result<(), MetadataBootstrapFileError> {
    let path = directory.join(METADATA_BOOTSTRAP_FILE);
    if let Some(stored) = load(directory, record.cluster, record.node).await? {
        if stored == *record {
            return Ok(());
        }
        let order = |bootstrap: &MetadataBootstrap| {
            (
                bootstrap.operation_id,
                phase_rank(bootstrap.phase),
                bootstrap.directory_revision,
            )
        };
        let advances = order(record) > order(&stored);
        let same_transition = record.operation_id != stored.operation_id
            || (record.source == stored.source
                && record.target == stored.target
                && record.primary == stored.primary);
        if !advances || !same_transition {
            return Err(MetadataBootstrapFileError::Regressed {
                path,
                stored_operation: stored.operation_id,
                stored_phase: stored.phase.into(),
                operation: record.operation_id,
                phase: record.phase.into(),
            });
        }
    }
    publish_file(
        directory,
        METADATA_BOOTSTRAP_FILE,
        METADATA_BOOTSTRAP_TEMPORARY_FILE,
        record.to_bytes(),
    )
    .await
    .map_err(|source| MetadataBootstrapFileError::Io { path, source })
}

const fn phase_rank(phase: BootstrapPhase) -> u8 {
    match phase {
        BootstrapPhase::Authorized => 0,
        BootstrapPhase::Cut { .. } | BootstrapPhase::Cancelled => 1,
        BootstrapPhase::Confirmed { .. } => 2,
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]
mod tests {
    use super::*;
    use consensus::{BootstrapEndpoint, ConfigurationEpoch, GroupConfiguration, ReplicaSet};
    use iggy_common::StorageIncarnation;
    use std::net::SocketAddr;
    use tempfile::tempdir;

    const CLUSTER: u128 = 0x00C0_FFEE;
    const NODE: u8 = 7;

    #[test]
    fn given_a_v1_formation_when_reopened_should_retain_the_literal_roster() {
        let directory = tempdir().unwrap();
        let mut bytes = br#"{"version":1,"cluster":12648430,"node":7,
            "disk":"0000000000000000000000000000004d","nodes":[
            {"name":"n7","ip":"10.0.0.7","advertised_addresses":[],
             "replica_id":7,"ports":{"tcp_replica":9090}}]}"#
            .to_vec();
        bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());
        std::fs::write(directory.path().join(FORMATION), bytes).unwrap();
        let nodes = formation(
            directory.path(),
            CLUSTER,
            NODE,
            StorageIncarnation::from(77),
        )
        .unwrap();
        assert_eq!(
            nodes[0].replica_target().unwrap().to_string(),
            "10.0.0.7:9090"
        );
    }

    #[compio::test]
    async fn given_a_formation_record_when_the_disk_changes_or_the_file_tears_should_refuse_it() {
        let directory = tempdir().unwrap();
        let config: configs::server::ServerConfig =
            toml::from_str(include_str!("../config.toml")).unwrap();
        let disk = StorageIncarnation::from(77);
        record_formation(directory.path(), CLUSTER, NODE, disk, &config.cluster.nodes)
            .await
            .unwrap();
        let restored = formation(directory.path(), CLUSTER, NODE, disk).unwrap();
        assert_eq!(
            serde_json::to_vec(&restored).unwrap(),
            serde_json::to_vec(&config.cluster.nodes).unwrap()
        );
        assert!(
            formation(
                directory.path(),
                CLUSTER,
                NODE,
                StorageIncarnation::from(78)
            )
            .is_err()
        );
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(directory.path().join(FORMATION))
            .unwrap();
        file.set_len(7).unwrap();
        assert!(formation(directory.path(), CLUSTER, NODE, disk).is_err());
    }

    #[compio::test]
    async fn given_a_formation_record_with_a_node_field_this_release_dropped_when_reading_should_restore_the_roster()
     {
        let directory = tempdir().expect("temporary directory");
        let config: configs::server::ServerConfig =
            toml::from_str(include_str!("../config.toml")).expect("default config");
        let disk = StorageIncarnation::from(77);
        record_formation(directory.path(), CLUSTER, NODE, disk, &config.cluster.nodes)
            .await
            .expect("recorded formation");
        rewrite_formation(directory.path(), add_dropped_node_field);

        let restored = formation(directory.path(), CLUSTER, NODE, disk).expect("restored roster");

        assert_eq!(
            serde_json::to_vec(&restored).expect("roster json"),
            serde_json::to_vec(&config.cluster.nodes).expect("roster json")
        );
    }

    #[compio::test]
    async fn given_a_formation_record_of_a_later_version_when_reading_should_refuse_it_as_unsupported()
     {
        let directory = tempdir().expect("temporary directory");
        let config: configs::server::ServerConfig =
            toml::from_str(include_str!("../config.toml")).expect("default config");
        let disk = StorageIncarnation::from(77);
        record_formation(directory.path(), CLUSTER, NODE, disk, &config.cluster.nodes)
            .await
            .expect("recorded formation");
        rewrite_formation(directory.path(), |record| {
            record["version"] = serde_json::Value::from(FORMATION_VERSION + 1);
        });

        let refused = formation(directory.path(), CLUSTER, NODE, disk);

        assert!(matches!(
            refused,
            Err(MetadataBootstrapFileError::Refused {
                reason: MetadataBootstrapError::UnsupportedVersion { version },
                ..
            }) if version == FORMATION_VERSION + 1
        ));
    }

    #[compio::test]
    async fn given_no_record_when_loading_should_find_none() {
        let directory = tempdir().expect("temporary directory");

        assert_eq!(
            load(directory.path(), CLUSTER, NODE)
                .await
                .expect("readable"),
            None
        );
    }

    #[compio::test]
    async fn given_records_in_phase_order_when_recording_should_load_the_last_and_refuse_a_rollback()
     {
        let directory = tempdir().expect("temporary directory");
        let authorized = growth(BootstrapPhase::Authorized, 35);
        let cut = growth(cut_phase(), 35);
        let moved = growth(cut_phase(), 36);
        for step in [&authorized, &authorized, &cut, &moved] {
            record(directory.path(), step).await.expect("recorded");
        }
        assert_eq!(
            load(directory.path(), CLUSTER, NODE)
                .await
                .expect("readable"),
            Some(moved.clone())
        );

        for stale in [&authorized, &cut] {
            assert!(matches!(
                record(directory.path(), stale).await,
                Err(MetadataBootstrapFileError::Regressed {
                    stored_phase: "cut",
                    ..
                })
            ));
        }
        let rebound = MetadataBootstrap {
            primary: 0,
            directory_revision: 37,
            ..moved.clone()
        };
        assert!(
            matches!(
                record(directory.path(), &rebound).await,
                Err(MetadataBootstrapFileError::Regressed { .. })
            ),
            "one transition never changes its target"
        );
        assert_eq!(
            load(directory.path(), CLUSTER, NODE)
                .await
                .expect("readable"),
            Some(moved)
        );
    }

    #[compio::test]
    async fn given_a_corrupt_or_foreign_record_when_loading_should_refuse_and_leave_it() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join(METADATA_BOOTSTRAP_FILE);
        let intact = growth(cut_phase(), 35);
        record(directory.path(), &intact).await.expect("recorded");
        assert!(matches!(
            load(directory.path(), CLUSTER + 1, NODE).await,
            Err(MetadataBootstrapFileError::Refused {
                reason: MetadataBootstrapError::Cluster { .. },
                ..
            })
        ));
        assert!(matches!(
            load(directory.path(), CLUSTER, NODE + 1).await,
            Err(MetadataBootstrapFileError::Refused {
                reason: MetadataBootstrapError::Node { .. },
                ..
            })
        ));

        let bytes = intact.to_bytes();
        let mut corruptions = vec![
            bytes[..bytes.len() - 1].to_vec(),
            [bytes.as_slice(), &[0]].concat(),
            vec![0; MetadataBootstrap::MAX_ENCODED_LEN + 1],
        ];
        let mut flipped = bytes.clone();
        flipped[40] ^= 0x01;
        corruptions.push(flipped);
        for (case, corrupt) in corruptions.into_iter().enumerate() {
            std::fs::write(&path, &corrupt).expect("write corruption");
            assert!(
                matches!(
                    load(directory.path(), CLUSTER, NODE).await,
                    Err(MetadataBootstrapFileError::Refused {
                        reason: MetadataBootstrapError::Corrupt,
                        ..
                    })
                ),
                "case {case}"
            );
            assert!(
                record(directory.path(), &intact).await.is_err(),
                "case {case} is never written over"
            );
            assert_eq!(std::fs::read(&path).expect("still there"), corrupt);
        }
    }

    #[compio::test]
    async fn given_a_crash_at_each_publish_boundary_when_loading_should_see_the_old_or_the_whole_new_record()
     {
        // Before the rename only the temporary file holds the new record.
        let torn = tempdir().expect("temporary directory");
        let authorized = growth(BootstrapPhase::Authorized, 35);
        record(torn.path(), &authorized).await.expect("recorded");
        let cut = growth(cut_phase(), 35).to_bytes();
        std::fs::write(
            torn.path().join(METADATA_BOOTSTRAP_TEMPORARY_FILE),
            &cut[..cut.len() / 2],
        )
        .expect("torn temporary file");
        assert_eq!(
            load(torn.path(), CLUSTER, NODE).await.expect("readable"),
            Some(authorized)
        );

        // After the rename the new record is whole, synced directory or not.
        let renamed = tempdir().expect("temporary directory");
        std::fs::write(renamed.path().join(METADATA_BOOTSTRAP_FILE), &cut).expect("renamed");
        std::fs::write(
            renamed.path().join(METADATA_BOOTSTRAP_TEMPORARY_FILE),
            [1; 3],
        )
        .expect("stale temporary file");
        assert_eq!(
            load(renamed.path(), CLUSTER, NODE).await.expect("readable"),
            Some(growth(cut_phase(), 35))
        );
        let confirmed = growth(
            BootstrapPhase::Confirmed {
                cut_op: 40,
                target_view: 9,
                confirm_op: 41,
            },
            35,
        );
        record(renamed.path(), &confirmed)
            .await
            .expect("publishes over a stale temporary file");
        assert_eq!(
            load(renamed.path(), CLUSTER, NODE).await.expect("readable"),
            Some(confirmed)
        );
    }

    fn growth(phase: BootstrapPhase, directory_revision: u64) -> MetadataBootstrap {
        MetadataBootstrap {
            cluster: CLUSTER,
            node: NODE,
            operation_id: 30,
            source: configuration(1, &[0, 1, 31]),
            target: configuration(2, &[0, 1, 31, 7]),
            primary: 7,
            phase,
            directory_revision,
            endpoints: [0, 1, 7, 31]
                .into_iter()
                .map(|slot| BootstrapEndpoint {
                    slot,
                    endpoint: SocketAddr::from(([10, 0, 0, slot], 8090))
                        .try_into()
                        .unwrap(),
                    storage_incarnation: StorageIncarnation::from(0x10 + u128::from(slot)),
                    certificate: None,
                })
                .collect(),
        }
    }

    const fn cut_phase() -> BootstrapPhase {
        BootstrapPhase::Cut {
            cut_op: 40,
            cut_view: 6,
            target_view: 9,
        }
    }

    fn configuration(epoch: u64, nodes: &[u8]) -> GroupConfiguration {
        let incarnations: Vec<StorageIncarnation> = nodes
            .iter()
            .map(|node| StorageIncarnation::from(0x10 + u128::from(*node)))
            .collect();
        GroupConfiguration::new(
            ConfigurationEpoch::from(epoch),
            ReplicaSet::new(nodes).expect("valid replica set"),
            &incarnations,
        )
        .expect("valid configuration")
    }

    fn rewrite_formation(directory: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
        let path = directory.join(FORMATION);
        let bytes = std::fs::read(&path).expect("formation record");
        let body = &bytes[..bytes.len() - 8];
        let mut record: serde_json::Value = serde_json::from_slice(body).expect("formation json");
        edit(&mut record);
        let mut body = serde_json::to_vec(&record).expect("formation json");
        body.extend_from_slice(&calculate_checksum(&body).to_le_bytes());
        std::fs::write(&path, body).expect("rewritten formation record");
    }

    fn add_dropped_node_field(record: &mut serde_json::Value) {
        match record {
            serde_json::Value::Object(fields) => {
                if fields.contains_key("replica_id") {
                    fields.insert("dropped_option".to_owned(), serde_json::Value::Bool(true));
                }
                fields.values_mut().for_each(add_dropped_node_field);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(add_dropped_node_field),
            serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::String(_) => {}
        }
    }
}
