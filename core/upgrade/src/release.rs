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

use iggy_binary_protocol::version::ProtocolVersion;
use semver::Version;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;

/// A replica wire revision, which only identical revisions share on a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WireRevision(pub u32);

/// A release behavior level that release activation crosses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ActivationLevel(pub u32);

/// The storage marker a data directory carries, without its trailing newline.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StorageMarker(pub String);

/// One build line: the server package version and its replica wire revision.
///
/// Edge builds share package versions across wire revisions, so the version
/// alone never names a build line.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReleaseKey {
    /// The version in `core/server/Cargo.toml` of the build.
    pub server: Version,
    /// The replica wire revision of the build.
    pub wire: WireRevision,
}

impl ReleaseKey {
    /// A key for server version `server` on wire revision `wire`.
    ///
    /// # Errors
    /// Returns the parse error when `server` is not a semantic version.
    pub fn parse(server: &str, wire: u32) -> Result<Self, semver::Error> {
        Ok(Self {
            server: Version::parse(server)?,
            wire: WireRevision(wire),
        })
    }

    /// Whether the build is a stable release that a compatibility row can list.
    #[must_use]
    pub fn is_stable(&self) -> bool {
        self.server.pre.is_empty() && self.server.build.is_empty()
    }
}

impl fmt::Display for ReleaseKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} (wire {})", self.server, self.wire.0)
    }
}

/// The client protocol versions a build serves, packed like
/// [`iggy_binary_protocol::version::pack_protocol_version`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProtocolRange {
    /// The oldest client protocol the build accepts.
    pub minimum: u32,
    /// The newest client protocol the build speaks.
    pub maximum: u32,
}

impl ProtocolRange {
    /// The protocols that both ranges accept, if any.
    #[must_use]
    pub fn intersection(self, other: Self) -> Option<Self> {
        let minimum = self.minimum.max(other.minimum);
        let maximum = self.maximum.min(other.maximum);
        (minimum <= maximum).then_some(Self { minimum, maximum })
    }

    /// Whether a client speaking `protocol` can use this build.
    #[must_use]
    pub const fn accepts(self, protocol: u32) -> bool {
        self.minimum <= protocol && protocol <= self.maximum
    }
}

impl fmt::Display for ProtocolRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} to {}",
            ProtocolVersion(self.minimum),
            ProtocolVersion(self.maximum)
        )
    }
}

/// The metadata snapshot formats of a build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SnapshotFormats {
    /// The oldest format the build reads.
    pub min_readable: u32,
    /// The format the build writes before any activation.
    pub written: u32,
    /// The format the build writes once a release level is activated.
    pub activated: u32,
    /// The format the build writes while it holds a migration record, zero without one.
    #[serde(default)]
    pub migration: u32,
}

impl SnapshotFormats {
    /// Whether this build reads a snapshot of `format`.
    #[must_use]
    pub const fn reads(self, format: u32) -> bool {
        self.min_readable <= format && format <= self.newest()
    }

    /// The newest format the build may have written.
    #[must_use]
    pub const fn newest(self) -> u32 {
        let mut newest = self.written;
        if self.activated > newest {
            newest = self.activated;
        }
        if self.migration > newest {
            newest = self.migration;
        }
        newest
    }
}

/// Partition consumer-offset checkpoint versions in the ICO1 format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CheckpointFormats {
    /// Oldest checkpoint this build reads.
    pub min_readable: u8,
    /// Checkpoint written before activation.
    pub written: u8,
    /// Checkpoint written after activation.
    pub activated: u8,
    /// Checkpoint written while an external group's offset holds a link
    /// generation, before or after activation, zero without one.
    #[serde(default)]
    pub linked: u8,
}

impl CheckpointFormats {
    /// Whether this build reads a checkpoint of this version.
    #[must_use]
    pub fn reads(self, version: u8) -> bool {
        (self.min_readable..=self.written.max(self.activated).max(self.linked)).contains(&version)
    }
}

/// What a build is, as its own executable reports it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReleaseIdentity {
    /// The build line.
    pub key: ReleaseKey,
    /// The client protocols the build serves.
    pub protocol: ProtocolRange,
    /// The storage marker the build writes and accepts.
    pub storage_marker: StorageMarker,
    /// The metadata snapshot formats.
    pub snapshots: SnapshotFormats,
    /// The partition checkpoint formats.
    pub checkpoints: CheckpointFormats,
    /// Stable releases listed by this executable's compatibility row.
    pub compatible_releases: BTreeSet<Version>,
    /// The magic of the client table the build writes.
    pub client_table_magic: String,
    /// The magic of the state manifest the build writes.
    pub state_manifest_magic: String,
    /// The highest release behavior level the build can activate.
    pub activation_level: ActivationLevel,
    /// Whether the build can export and fence a source for an online transfer.
    pub exporter: bool,
    /// Whether the build can import into a closed destination.
    pub importer: bool,
}

/// What two builds do when they meet on a replica link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkVerdict {
    /// Identical identities link.
    SameIdentity,
    /// Two stable releases that a compatibility row lists link.
    Listed,
    /// The builds refuse each other with `incompatible_build`.
    Incompatible(LinkRefusal),
}

/// Why two builds refuse each other's replica links.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum LinkRefusal {
    /// The wire revisions differ.
    WireRevision,
    /// The storage markers differ.
    StorageMarker,
    /// The newest client protocols differ.
    ClientProtocol,
    /// One of the builds is an edge build, which no row can list.
    EdgeBuild,
    /// Neither stable release lists the other.
    NotListed,
}

impl ReleaseIdentity {
    /// Whether `self` and `other` can share a cluster, as the replica
    /// handshake decides from each executable's reported compatibility row.
    #[must_use]
    pub fn link(&self, other: &Self) -> LinkVerdict {
        let same_inputs = self.key == other.key
            && self.protocol.maximum == other.protocol.maximum
            && self.storage_marker == other.storage_marker;
        if same_inputs {
            return LinkVerdict::SameIdentity;
        }
        let refusal = if self.key.wire != other.key.wire {
            Some(LinkRefusal::WireRevision)
        } else if self.storage_marker != other.storage_marker {
            Some(LinkRefusal::StorageMarker)
        } else if self.protocol.maximum != other.protocol.maximum {
            Some(LinkRefusal::ClientProtocol)
        } else if !self.key.is_stable() || !other.key.is_stable() {
            Some(LinkRefusal::EdgeBuild)
        } else if !self.compatible_releases.contains(&other.key.server)
            && !other.compatible_releases.contains(&self.key.server)
        {
            Some(LinkRefusal::NotListed)
        } else {
            None
        };
        refusal.map_or(LinkVerdict::Listed, LinkVerdict::Incompatible)
    }
}

/// The JSON line `iggy-server --build-identity` prints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportedIdentity {
    /// Version of the build identity JSON.
    pub format: u8,
    /// Server version.
    pub server: String,
    /// Replica wire revision.
    pub replica_wire_revision: u32,
    /// Oldest packed client protocol.
    pub protocol_minimum: u32,
    /// Newest packed client protocol.
    pub protocol_maximum: u32,
    /// Storage marker.
    pub storage_marker: String,
    /// Oldest readable metadata snapshot format.
    pub snapshot_min_readable: u32,
    /// Snapshot format before activation.
    pub snapshot_written: u32,
    /// Snapshot format after activation.
    pub snapshot_activated: u32,
    /// Snapshot format while a migration record is held. Older builds omit it.
    #[serde(default)]
    pub snapshot_migration: u32,
    /// Oldest readable partition checkpoint.
    pub checkpoint_min_readable: u8,
    /// Partition checkpoint written before activation.
    pub checkpoint_written: u8,
    /// Partition checkpoint written after activation.
    pub checkpoint_activated: u8,
    /// Partition checkpoint written while an external group's offset holds a
    /// link generation. Older builds omit it.
    #[serde(default)]
    pub checkpoint_linked: u8,
    /// The server's compiled compatibility row.
    pub compatible_releases: BTreeSet<Version>,
    /// Highest activatable release level.
    pub activation_level: u32,
    /// Client table magic.
    pub client_table_magic: String,
    /// State manifest magic.
    pub state_manifest_magic: String,
    /// Explicit source capability when reported separately.
    #[serde(default)]
    pub exporter: bool,
    /// Explicit destination capability when reported separately.
    #[serde(default)]
    pub importer: bool,
}

/// Why a server's build identity cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    /// The report does not match the advertised schema.
    #[error("invalid build identity JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// An unsupported build identity schema.
    #[error("unsupported build identity format {0}")]
    Format(u8),
    /// A malformed server version and the parser error.
    #[error("invalid build identity server field {0:?}: {1}")]
    Server(String, #[source] semver::Error),
}

impl std::str::FromStr for ReleaseIdentity {
    type Err = IdentityError;

    fn from_str(line: &str) -> Result<Self, Self::Err> {
        #[derive(Deserialize)]
        struct Schema {
            format: u8,
        }

        let schema: Schema = serde_json::from_str(line)?;
        if !matches!(schema.format, 1..=3) {
            return Err(IdentityError::Format(schema.format));
        }
        Self::try_from(serde_json::from_str::<ReportedIdentity>(line)?)
    }
}

impl TryFrom<ReportedIdentity> for ReleaseIdentity {
    type Error = IdentityError;

    fn try_from(reported: ReportedIdentity) -> Result<Self, Self::Error> {
        if !matches!(reported.format, 1..=3) {
            return Err(IdentityError::Format(reported.format));
        }
        Ok(Self {
            key: ReleaseKey::parse(&reported.server, reported.replica_wire_revision)
                .map_err(|error| IdentityError::Server(reported.server, error))?,
            protocol: ProtocolRange {
                minimum: reported.protocol_minimum,
                maximum: reported.protocol_maximum,
            },
            storage_marker: StorageMarker(reported.storage_marker),
            snapshots: SnapshotFormats {
                min_readable: reported.snapshot_min_readable,
                written: reported.snapshot_written,
                activated: reported.snapshot_activated,
                migration: reported.snapshot_migration,
            },
            checkpoints: CheckpointFormats {
                min_readable: reported.checkpoint_min_readable,
                written: reported.checkpoint_written,
                activated: reported.checkpoint_activated,
                linked: reported.checkpoint_linked,
            },
            compatible_releases: reported.compatible_releases,
            client_table_magic: reported.client_table_magic,
            state_manifest_magic: reported.state_manifest_magic,
            activation_level: ActivationLevel(reported.activation_level),
            exporter: reported.exporter,
            importer: reported.importer,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_an_earlier_journal_identity_when_replaying_should_read_the_original_snapshot_formats()
    {
        let identity = stable("0.10.1-edge.4", 17);
        let mut previous = serde_json::to_value(&identity).expect("journal identity");
        assert_eq!(
            previous["snapshots"]
                .as_object_mut()
                .expect("formats")
                .remove("migration"),
            Some(0.into())
        );
        assert_eq!(
            serde_json::from_value::<ReleaseIdentity>(previous).expect("previous identity"),
            identity
        );
    }

    #[test]
    fn given_an_earlier_journal_identity_when_replaying_should_read_no_linked_checkpoint() {
        let mut identity = stable("0.10.1-edge.14", 20);
        identity.checkpoints.linked = 0;
        let mut previous = serde_json::to_value(&identity).expect("journal identity");
        assert_eq!(
            previous["checkpoints"]
                .as_object_mut()
                .expect("formats")
                .remove("linked"),
            Some(0.into())
        );
        assert_eq!(
            serde_json::from_value::<ReleaseIdentity>(previous).expect("previous identity"),
            identity
        );
    }

    #[test]
    fn given_an_export_only_build_when_reading_identity_should_keep_import_disabled() {
        let line = r#"{"format":2,"snapshot_migration":27,"checkpoint_min_readable":8,"checkpoint_written":9,"checkpoint_activated":10,"compatible_releases":[],"server":"0.10.1-edge.13","replica_wire_revision":19,"protocol_minimum":12291,"protocol_maximum":12294,"storage_marker":"IGGY-METADATA-SEGMENTS-1","snapshot_min_readable":21,"snapshot_written":25,"snapshot_activated":26,"activation_level":2,"client_table_magic":"ICT6","state_manifest_magic":"ISM1","exporter":true,"importer":false}"#;
        let reported: ReportedIdentity = serde_json::from_str(line).expect("reported identity");
        let identity = ReleaseIdentity::try_from(reported).expect("identity");
        assert!(identity.exporter);
        assert!(!identity.importer);
    }

    #[test]
    fn given_an_unknown_format_when_fields_changed_should_report_the_unsupported_version_first() {
        let result = r#"{"format":4,"version":"future"}"#.parse::<ReleaseIdentity>();
        assert!(matches!(result, Err(IdentityError::Format(4))));
    }

    #[test]
    fn given_a_reported_build_identity_when_converting_should_keep_every_format() {
        let line = r#"{"format":1,"server":"0.10.1-edge.4","replica_wire_revision":17,"protocol_minimum":12291,"protocol_maximum":12293,"storage_marker":"IGGY-METADATA-SEGMENTS-1","snapshot_min_readable":21,"snapshot_written":25,"snapshot_activated":26,"checkpoint_min_readable":8,"checkpoint_written":9,"checkpoint_activated":10,"compatible_releases":[],"activation_level":2,"client_table_magic":"ICT6","state_manifest_magic":"ISM1"}"#;
        let reported: ReportedIdentity = serde_json::from_str(line).expect("reported identity");

        let identity = ReleaseIdentity::try_from(reported).expect("identity");

        assert_eq!(
            identity,
            ReleaseIdentity {
                key: ReleaseKey::parse("0.10.1-edge.4", 17).expect("key"),
                protocol: ProtocolRange {
                    minimum: 12291,
                    maximum: 12293
                },
                storage_marker: StorageMarker("IGGY-METADATA-SEGMENTS-1".to_owned()),
                snapshots: SnapshotFormats {
                    min_readable: 21,
                    written: 25,
                    activated: 26,
                    migration: 0,
                },
                checkpoints: CheckpointFormats {
                    min_readable: 8,
                    written: 9,
                    activated: 10,
                    linked: 0,
                },
                compatible_releases: BTreeSet::new(),
                client_table_magic: "ICT6".to_owned(),
                state_manifest_magic: "ISM1".to_owned(),
                activation_level: ActivationLevel(2),
                exporter: false,
                importer: false,
            }
        );
    }

    #[test]
    fn given_a_build_that_writes_migration_records_when_checking_reads_should_need_that_format() {
        let previous = SnapshotFormats {
            min_readable: 21,
            written: 25,
            activated: 26,
            migration: 0,
        };
        let migrating = SnapshotFormats {
            migration: 27,
            ..previous
        };

        assert_eq!(previous.newest(), 26);
        assert_eq!(migrating.newest(), 27);
        assert!(migrating.reads(27));
        assert!(!previous.reads(27));
    }

    #[test]
    fn given_a_build_that_writes_link_generations_when_checking_reads_should_need_that_format() {
        let previous = CheckpointFormats {
            min_readable: 8,
            written: 9,
            activated: 12,
            linked: 0,
        };
        let linked = CheckpointFormats {
            linked: 13,
            ..previous
        };

        assert!(linked.reads(13));
        assert!(!previous.reads(13));
    }

    #[test]
    fn given_a_row_on_either_side_when_linking_stable_releases_should_list_them() {
        let older = stable("1.2.0", 17);
        let mut newer = stable("1.2.1", 17);
        assert_eq!(
            older.link(&newer),
            LinkVerdict::Incompatible(LinkRefusal::NotListed)
        );
        assert!(newer.compatible_releases.insert(older.key.server.clone()));
        assert_eq!(newer.link(&older), LinkVerdict::Listed);
        assert_eq!(older.link(&newer), LinkVerdict::Listed);
        assert_eq!(older.link(&older), LinkVerdict::SameIdentity);
    }

    #[test]
    fn given_builds_that_differ_in_a_hello_input_when_linking_should_name_the_first_refusal() {
        let mut base = stable("1.2.0", 17);
        assert!(base.compatible_releases.insert(Version::new(1, 2, 1)));
        let other_wire = ReleaseIdentity {
            key: ReleaseKey::parse("1.2.1", 18).expect("key"),
            ..base.clone()
        };
        let other_marker = ReleaseIdentity {
            key: ReleaseKey::parse("1.2.1", 17).expect("key"),
            storage_marker: StorageMarker("OTHER".to_owned()),
            ..base.clone()
        };
        let other_protocol = ReleaseIdentity {
            key: ReleaseKey::parse("1.2.1", 17).expect("key"),
            protocol: ProtocolRange {
                minimum: base.protocol.minimum,
                maximum: base.protocol.maximum + 1,
            },
            ..base.clone()
        };
        let edge = ReleaseIdentity {
            key: ReleaseKey::parse("1.2.1-edge.1", 17).expect("key"),
            ..base.clone()
        };

        for (other, refusal) in [
            (other_wire, LinkRefusal::WireRevision),
            (other_marker, LinkRefusal::StorageMarker),
            (other_protocol, LinkRefusal::ClientProtocol),
            (edge, LinkRefusal::EdgeBuild),
        ] {
            assert_eq!(base.link(&other), LinkVerdict::Incompatible(refusal));
        }
    }

    fn stable(server: &str, wire: u32) -> ReleaseIdentity {
        ReleaseIdentity {
            key: ReleaseKey::parse(server, wire).expect("key"),
            protocol: ProtocolRange {
                minimum: 12291,
                maximum: 12293,
            },
            storage_marker: StorageMarker("IGGY-METADATA-SEGMENTS-1".to_owned()),
            snapshots: SnapshotFormats {
                min_readable: 21,
                written: 25,
                activated: 26,
                migration: 0,
            },
            checkpoints: crate::catalog::CANDIDATE_CHECKPOINTS,
            compatible_releases: BTreeSet::new(),
            client_table_magic: "ICT6".to_owned(),
            state_manifest_magic: "ISM1".to_owned(),
            activation_level: ActivationLevel(2),
            exporter: false,
            importer: false,
        }
    }

    #[test]
    fn given_an_unparsable_version_when_converting_should_refuse() {
        let reported = ReportedIdentity {
            format: 2,
            server: "not a version".to_owned(),
            replica_wire_revision: 17,
            protocol_minimum: 0,
            protocol_maximum: 0,
            storage_marker: String::new(),
            snapshot_min_readable: 0,
            snapshot_written: 0,
            snapshot_activated: 0,
            snapshot_migration: 0,
            checkpoint_min_readable: 0,
            checkpoint_written: 0,
            checkpoint_activated: 0,
            checkpoint_linked: 0,
            compatible_releases: BTreeSet::new(),
            activation_level: 0,
            client_table_magic: String::new(),
            state_manifest_magic: String::new(),
            exporter: false,
            importer: false,
        };

        assert!(ReleaseIdentity::try_from(reported).is_err());
    }
}
