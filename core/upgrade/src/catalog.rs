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

use crate::matrix::{
    Interruption, MatrixError, MigrationStep, Qualification, Rollback, StepConditions, StepMode,
    SupportMatrix,
};
use crate::release::{
    ActivationLevel, CheckpointFormats, ProtocolRange, ReleaseIdentity, ReleaseKey,
    SnapshotFormats, StorageMarker, WireRevision,
};
use iggy_binary_protocol::version::{
    IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN, REPLICA_WIRE_REVISION, pack_protocol_version,
};
use std::collections::BTreeSet;

/// The edge.16 tag is wire 22. Its development builds also ran wires 23 and 26.
const EDGE_16_SERVER_RELEASE: &str = "0.10.1-edge.16";
const EDGE_17_SERVER_RELEASE: &str = "0.10.1-edge.17";
const EDGE_18_SERVER_RELEASE: &str = "0.10.1-edge.18";
const EDGE_19_SERVER_RELEASE: &str = "0.10.1-edge.19";
const EDGE_20_SERVER_RELEASE: &str = "0.10.1-edge.20";

/// The server version of this build.
///
/// Before changing the release key, preserve the published candidate in
/// [`historical_identities`]. Qualify each supported restart with the exact
/// source and destination builds and configurations in the compatibility tests.
pub const CANDIDATE_SERVER_RELEASE: &str = "0.10.1-edge.20";
/// The storage marker every build line in the catalog writes.
pub const METADATA_SEGMENTS_MARKER: &str = "IGGY-METADATA-SEGMENTS-1";
/// The metadata snapshot formats this build reads and writes.
pub const CANDIDATE_SNAPSHOTS: SnapshotFormats = SnapshotFormats {
    min_readable: 21,
    written: 25,
    activated: 29,
    migration: 30,
};
/// The partition checkpoint formats this build reads and writes.
pub const CANDIDATE_CHECKPOINTS: CheckpointFormats = CheckpointFormats {
    min_readable: 8,
    written: 9,
    activated: 12,
    linked: 18,
};
/// The release level this build activates.
pub const CANDIDATE_ACTIVATION_LEVEL: ActivationLevel = ActivationLevel(2);

/// Preflight and restart of three stopped voters on the selected destination build.
pub const STOPPED_VOTERS_EVIDENCE: &str = "cluster::partition_move_storage::given_stopped_voters_when_preflighting_should_reopen_all_three_disks";
/// The test that rolls three voters of one build through the supervisor.
pub const SAME_BUILD_ROLL_EVIDENCE: &str = "cluster::rolling::given_three_voters_of_one_build_when_rolling_every_order_should_return_each_to_service";
/// The test that restarts three voters of one build together through the supervisor.
pub const SAME_BUILD_RESTART_EVIDENCE: &str = "upgrade::restart::given_three_voters_of_one_build_when_restarting_together_should_back_up_rehearse_select_and_verify";
/// The test that hands one cluster's application state to an independent cluster.
pub const ONLINE_TRANSFER_EVIDENCE: &str =
    "cluster::migration::given_two_clusters_when_handing_over_should_open_the_destination_once";

/// The candidate build as this source tree defines it.
///
/// # Errors
/// Returns the parse error of a malformed server version.
pub fn candidate_identity() -> Result<ReleaseIdentity, semver::Error> {
    Ok(ReleaseIdentity {
        key: ReleaseKey::parse(CANDIDATE_SERVER_RELEASE, REPLICA_WIRE_REVISION)?,
        protocol: ProtocolRange {
            minimum: IGGY_PROTOCOL_VERSION_MIN,
            maximum: IGGY_PROTOCOL_VERSION,
        },
        storage_marker: StorageMarker(METADATA_SEGMENTS_MARKER.to_owned()),
        snapshots: CANDIDATE_SNAPSHOTS,
        checkpoints: CANDIDATE_CHECKPOINTS,
        compatible_releases: BTreeSet::new(),
        client_table_magic: "ICT6".to_owned(),
        state_manifest_magic: "ISM1".to_owned(),
        activation_level: CANDIDATE_ACTIVATION_LEVEL,
        exporter: true,
        importer: true,
    })
}

/// The historical build lines this catalog knows, oldest first.
///
/// # Errors
/// Returns the parse error of a malformed server version.
pub fn historical_identities() -> Result<Vec<ReleaseIdentity>, semver::Error> {
    let v0_12_3 = pack_protocol_version(0, 12, 3);
    let v0_12_4 = pack_protocol_version(0, 12, 4);
    let v0_12_5 = pack_protocol_version(0, 12, 5);
    let v0_12_6 = pack_protocol_version(0, 12, 6);
    let v0_12_7 = pack_protocol_version(0, 12, 7);
    let v0_12_8 = pack_protocol_version(0, 12, 8);
    let historical = |server: &str, wire, maximum, written, activated, level| {
        Ok(ReleaseIdentity {
            key: ReleaseKey::parse(server, wire)?,
            protocol: ProtocolRange {
                minimum: v0_12_3,
                maximum,
            },
            storage_marker: StorageMarker(METADATA_SEGMENTS_MARKER.to_owned()),
            snapshots: SnapshotFormats {
                min_readable: 21,
                written,
                activated,
                migration: 0,
            },
            checkpoints: CheckpointFormats {
                min_readable: 8,
                written: 9,
                activated: if level == 1 { 9 } else { 10 },
                linked: 0,
            },
            compatible_releases: BTreeSet::new(),
            client_table_magic: "ICT6".to_owned(),
            state_manifest_magic: "ISM1".to_owned(),
            activation_level: ActivationLevel(level),
            exporter: false,
            importer: false,
        })
    };
    let migrating = |server: &str, wire, maximum, activated, migration, checkpoint_activated| {
        historical(server, wire, maximum, 25, activated, 2).map(|identity| ReleaseIdentity {
            snapshots: SnapshotFormats {
                migration,
                ..identity.snapshots
            },
            checkpoints: CheckpointFormats {
                activated: checkpoint_activated,
                ..identity.checkpoints
            },
            exporter: true,
            importer: true,
            ..identity
        })
    };
    let linking = |server: &str, wire| {
        migrating(server, wire, v0_12_8, 29, 30, 12).map(|identity| ReleaseIdentity {
            checkpoints: CheckpointFormats {
                linked: 18,
                ..identity.checkpoints
            },
            ..identity
        })
    };
    [
        historical("0.10.1-edge.3", 10, v0_12_3, 23, 23, 1),
        historical("0.10.1-edge.4", 12, v0_12_4, 24, 24, 1),
        historical("0.10.1-edge.4", 13, v0_12_4, 25, 25, 1),
        historical("0.10.1-edge.4", 14, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.4", 15, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.4", 16, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.4", 17, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.9", 17, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.10", 17, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.11", 18, v0_12_5, 25, 26, 2),
        historical("0.10.1-edge.12", 18, v0_12_6, 25, 26, 2),
        migrating("0.10.1-edge.13", 19, v0_12_6, 26, 27, 10),
        migrating("0.10.1-edge.14", 20, v0_12_7, 29, 30, 12),
        migrating("0.10.1-edge.15", 21, v0_12_7, 29, 30, 12),
        migrating(EDGE_16_SERVER_RELEASE, 22, v0_12_7, 29, 30, 12),
        migrating(EDGE_16_SERVER_RELEASE, 23, v0_12_7, 29, 30, 12),
        migrating(EDGE_16_SERVER_RELEASE, 24, v0_12_7, 29, 30, 12),
        migrating(EDGE_16_SERVER_RELEASE, 25, v0_12_7, 29, 30, 12),
        migrating(EDGE_16_SERVER_RELEASE, 26, v0_12_7, 29, 30, 12),
        migrating(EDGE_16_SERVER_RELEASE, 27, v0_12_7, 29, 30, 12),
        // Omit edge.16/28: two different transfer formats share that release key.
        migrating(EDGE_16_SERVER_RELEASE, 29, v0_12_7, 29, 30, 12),
        migrating(EDGE_17_SERVER_RELEASE, 27, v0_12_7, 29, 30, 12),
        migrating(EDGE_17_SERVER_RELEASE, 28, v0_12_7, 29, 30, 12),
        migrating(EDGE_17_SERVER_RELEASE, 30, v0_12_7, 29, 30, 12),
        migrating(EDGE_17_SERVER_RELEASE, 31, v0_12_7, 29, 30, 12),
        migrating(EDGE_17_SERVER_RELEASE, 32, v0_12_7, 29, 30, 12),
        linking(EDGE_18_SERVER_RELEASE, 33),
        linking(EDGE_19_SERVER_RELEASE, 34),
        linking(EDGE_20_SERVER_RELEASE, 35),
        linking(EDGE_20_SERVER_RELEASE, 36),
    ]
    .into_iter()
    .collect()
}

/// The directed steps this build knows, with the evidence behind each.
///
/// # Errors
/// Returns the release parse error or a conflicting catalog entry.
pub fn compiled_matrix() -> Result<SupportMatrix, MatrixError> {
    let candidate = candidate_identity()?;
    let candidate_key = candidate.key.clone();
    let historical = historical_identities()?;
    let mut steps = migration_restarts()?;
    steps.extend(edge_20_wire_35_restarts()?);
    for identity in &historical {
        let from = &identity.key;
        // Pre-0.11 edge transitions are retained in the catalog as unqualified
        // historical records because CI no longer runs edge-to-edge evidence.
        let next = match from.wire {
            WireRevision(10) => Some(12),
            WireRevision(12) => Some(13),
            WireRevision(13) => Some(14),
            WireRevision(14..=16) => Some(from.wire.0 + 1),
            _ => None,
        };
        if let Some(revision) = next
            && let Some(to) = historical
                .iter()
                .find(|build| build.key.wire == WireRevision(revision))
        {
            steps.push(coordinated_restart(from.clone(), to.key.clone(), 1, &[]));
        }
    }
    let edge_20_wire_35 = ReleaseKey::parse(EDGE_20_SERVER_RELEASE, 35)?;
    if edge_20_wire_35 != candidate_key {
        steps.push(coordinated_restart(
            edge_20_wire_35,
            candidate_key.clone(),
            1,
            &[STOPPED_VOTERS_EVIDENCE],
        ));
    }
    steps.push(coordinated_restart(
        candidate_key.clone(),
        candidate_key.clone(),
        CANDIDATE_ACTIVATION_LEVEL.0,
        &[SAME_BUILD_RESTART_EVIDENCE],
    ));
    steps.push(MigrationStep {
        from: candidate_key.clone(),
        to: candidate_key.clone(),
        mode: StepMode::Rolling,
        conditions: StepConditions {
            requires_replica_auth: false,
            max_source_level: CANDIDATE_ACTIVATION_LEVEL,
            interruption: Interruption::ConnectionResets,
            rollback: Rollback::PreviousBinary,
        },
        qualification: Qualification::Qualified {
            evidence: vec![SAME_BUILD_ROLL_EVIDENCE.to_owned()],
        },
    });
    steps.push(online_transfer(candidate_key));
    let mut identities = historical;
    identities.retain(|identity| identity.key != candidate.key);
    identities.push(candidate);
    SupportMatrix::new(steps, identities)
}

fn migration_restarts() -> Result<Vec<MigrationStep>, MatrixError> {
    // Pre-0.11 edge restarts are recorded as unqualified steps since CI no
    // longer executes historical edge-to-edge compatibility evidence.
    let wire_23 = ReleaseKey::parse(EDGE_16_SERVER_RELEASE, 23)?;
    let mut steps = vec![coordinated_restart(
        ReleaseKey::parse("0.10.1-edge.11", 18)?,
        ReleaseKey::parse("0.10.1-edge.12", 18)?,
        1,
        &[],
    )];
    let stopped_restarts: &[(&str, u32)] = &[
        ("0.10.1-edge.3", 10),
        ("0.10.1-edge.4", 12),
        ("0.10.1-edge.4", 17),
        ("0.10.1-edge.9", 17),
        ("0.10.1-edge.10", 17),
        ("0.10.1-edge.11", 18),
        ("0.10.1-edge.12", 18),
        ("0.10.1-edge.13", 19),
        ("0.10.1-edge.14", 20),
        ("0.10.1-edge.15", 21),
    ];
    for &(server, wire) in stopped_restarts {
        steps.push(coordinated_restart(
            ReleaseKey::parse(server, wire)?,
            wire_23.clone(),
            1,
            &[],
        ));
    }
    steps.push(coordinated_restart(
        ReleaseKey::parse(EDGE_16_SERVER_RELEASE, 22)?,
        ReleaseKey::parse(EDGE_17_SERVER_RELEASE, 28)?,
        1,
        &[],
    ));
    Ok(steps)
}

/// Historical coordinated restarts from pre-0.11 edge builds to edge.20 at wire
/// 35, kept unqualified now that pre-0.11 edge evidence is retired from CI.
fn edge_20_wire_35_restarts() -> Result<Vec<MigrationStep>, MatrixError> {
    let target = ReleaseKey::parse(EDGE_20_SERVER_RELEASE, 35)?;
    let published: &[(&str, u32)] = &[
        ("0.10.1-edge.4", 17),
        ("0.10.1-edge.9", 17),
        ("0.10.1-edge.10", 17),
        ("0.10.1-edge.11", 18),
        ("0.10.1-edge.12", 18),
        ("0.10.1-edge.13", 19),
        ("0.10.1-edge.14", 20),
        ("0.10.1-edge.15", 21),
        (EDGE_16_SERVER_RELEASE, 22),
    ];
    published
        .iter()
        .map(|&(server, wire)| {
            Ok(coordinated_restart(
                ReleaseKey::parse(server, wire)?,
                target.clone(),
                1,
                &[],
            ))
        })
        .collect()
}

/// A coordinated restart step, qualified by the tests that ran it when there are any.
fn coordinated_restart(
    from: ReleaseKey,
    to: ReleaseKey,
    max_level: u32,
    evidence: &[&str],
) -> MigrationStep {
    MigrationStep {
        from,
        to,
        mode: StepMode::CoordinatedRestart,
        conditions: StepConditions {
            requires_replica_auth: false,
            max_source_level: ActivationLevel(max_level),
            interruption: Interruption::FullStop,
            rollback: Rollback::CoordinatedRestore,
        },
        qualification: if evidence.is_empty() {
            Qualification::Unqualified
        } else {
            Qualification::Qualified {
                evidence: evidence.iter().map(|&test| test.to_owned()).collect(),
            }
        },
    }
}

fn online_transfer(candidate_key: ReleaseKey) -> MigrationStep {
    MigrationStep {
        from: candidate_key.clone(),
        to: candidate_key,
        mode: StepMode::OnlineTransfer,
        conditions: StepConditions {
            requires_replica_auth: true,
            max_source_level: CANDIDATE_ACTIVATION_LEVEL,
            interruption: Interruption::FinalPause,
            rollback: Rollback::ForwardOnly,
        },
        qualification: Qualification::Qualified {
            evidence: vec![ONLINE_TRANSFER_EVIDENCE.to_owned()],
        },
    }
}

/// Test fixture copy of [`compiled_matrix`] that qualifies historical
/// coordinated-restart steps so supervisor and assessment unit tests can
/// exercise cross-revision planning without marking pre-0.11 edge steps
/// qualified in production.
#[cfg(test)]
pub(crate) fn qualified_history_test_matrix() -> SupportMatrix {
    let base = compiled_matrix().expect("catalog");
    let steps = base
        .steps()
        .iter()
        .cloned()
        .map(|mut step| {
            if step.qualification == Qualification::Unqualified {
                step.qualification = Qualification::Qualified {
                    evidence: vec!["test-fixture".to_owned()],
                };
            }
            step
        })
        .collect();
    let candidate = candidate_identity().expect("candidate");
    let mut identities = historical_identities().expect("historical");
    identities.retain(|identity| identity.key != candidate.key);
    identities.push(candidate);
    SupportMatrix::new(steps, identities).expect("test matrix")
}
