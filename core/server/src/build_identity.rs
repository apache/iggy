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

use consensus::client_table::CLIENT_TABLE_MAGIC;
use consensus::state_manifest::STATE_MANIFEST_MAGIC;
use iggy_binary_protocol::version::{
    IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN, REPLICA_WIRE_REVISION,
};
use metadata::stm::activation::TARGET_RELEASE_LEVEL;
use metadata::stm::snapshot::{
    ACTIVATED_SNAPSHOT_FORMAT_VERSION, MIGRATION_SNAPSHOT_FORMAT_VERSION,
    MIN_READABLE_SNAPSHOT_FORMAT_VERSION, SNAPSHOT_FORMAT_VERSION,
};
use partitions::state_transfer::{
    CONSUMER_OFFSETS_ACTIVATED_VERSION, CONSUMER_OFFSETS_LINKED_VERSION, CONSUMER_OFFSETS_VERSION,
    CONSUMER_OFFSETS_VERSION_MIN,
};
use serde::Serialize;
use std::fmt;

use crate::release_compatibility::RELEASE_COMPATIBILITY;

/// The formats and revisions this build reads and writes, printed by `--build-identity`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BuildIdentity {
    /// Version of the build identity JSON.
    pub format: u8,
    /// Server version from `Cargo.toml`.
    pub server: &'static str,
    /// Replica wire revision that peers must match.
    pub replica_wire_revision: u32,
    /// Oldest packed client protocol accepted at login.
    pub protocol_minimum: u32,
    /// Newest packed client protocol this build speaks.
    pub protocol_maximum: u32,
    /// Storage format marker written into the data directory.
    pub storage_marker: String,
    /// Oldest metadata snapshot format this build reads.
    pub snapshot_min_readable: u32,
    /// Metadata snapshot format written before activation.
    pub snapshot_written: u32,
    /// Metadata snapshot format written after activation.
    pub snapshot_activated: u32,
    /// Metadata snapshot format written while a migration record is held.
    pub snapshot_migration: u32,
    /// Oldest partition checkpoint version this build reads.
    pub checkpoint_min_readable: u8,
    /// Partition checkpoint version written before activation.
    pub checkpoint_written: u8,
    /// Partition checkpoint version written after activation.
    pub checkpoint_activated: u8,
    /// Partition checkpoint version of a checkpoint that carries the link
    /// generation of an external group's offset.
    pub checkpoint_linked: u8,
    /// Releases the compiled compatibility row allows this build to join.
    pub compatible_releases: &'static [&'static str],
    /// Highest release level this build can activate.
    pub activation_level: u32,
    /// Magic of the persisted client table.
    pub client_table_magic: String,
    /// Magic of the persisted state manifest.
    pub state_manifest_magic: String,
    /// Whether this build can export data to another cluster.
    pub exporter: bool,
    /// Whether this build can import another cluster's data.
    pub importer: bool,
}

impl BuildIdentity {
    /// The identity of the running build.
    #[must_use]
    pub fn current() -> Self {
        Self {
            format: 3,
            server: crate::VERSION,
            replica_wire_revision: REPLICA_WIRE_REVISION,
            protocol_minimum: IGGY_PROTOCOL_VERSION_MIN,
            protocol_maximum: IGGY_PROTOCOL_VERSION,
            storage_marker: String::from_utf8_lossy(crate::STORAGE_FORMAT)
                .trim_end()
                .to_owned(),
            snapshot_min_readable: MIN_READABLE_SNAPSHOT_FORMAT_VERSION,
            snapshot_written: SNAPSHOT_FORMAT_VERSION,
            snapshot_activated: ACTIVATED_SNAPSHOT_FORMAT_VERSION,
            snapshot_migration: MIGRATION_SNAPSHOT_FORMAT_VERSION,
            checkpoint_min_readable: CONSUMER_OFFSETS_VERSION_MIN,
            checkpoint_written: CONSUMER_OFFSETS_VERSION,
            checkpoint_activated: CONSUMER_OFFSETS_ACTIVATED_VERSION,
            checkpoint_linked: CONSUMER_OFFSETS_LINKED_VERSION,
            compatible_releases: RELEASE_COMPATIBILITY.compatible_with(crate::VERSION),
            activation_level: TARGET_RELEASE_LEVEL,
            client_table_magic: String::from_utf8_lossy(&CLIENT_TABLE_MAGIC).into_owned(),
            state_manifest_magic: String::from_utf8_lossy(&STATE_MANIFEST_MAGIC).into_owned(),
            exporter: true,
            importer: true,
        }
    }
}

impl fmt::Display for BuildIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let json = serde_json::to_string(self).map_err(|_| fmt::Error)?;
        formatter.write_str(&json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_this_build_when_reporting_identity_should_name_the_live_formats() {
        let identity = BuildIdentity::current();

        assert_eq!(identity.server, crate::VERSION);
        assert!(identity.exporter && identity.importer);
        assert!(
            serde_json::to_value(&identity)
                .unwrap()
                .get("transfer")
                .is_none()
        );
        assert_eq!(identity.replica_wire_revision, REPLICA_WIRE_REVISION);
        assert_eq!(identity.storage_marker, "IGGY-METADATA-SEGMENTS-1");
        assert_eq!(identity.client_table_magic, "ICT6");
        assert_eq!(identity.state_manifest_magic, "ISM1");
        assert_eq!(
            identity.snapshot_migration,
            MIGRATION_SNAPSHOT_FORMAT_VERSION
        );
        assert_eq!(identity.checkpoint_linked, CONSUMER_OFFSETS_LINKED_VERSION);
        assert_eq!(identity.format, 3);
        let report = serde_json::to_value(identity).expect("build identity");
        let mut keys: Vec<_> = report
            .as_object()
            .expect("JSON object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "activation_level",
                "checkpoint_activated",
                "checkpoint_linked",
                "checkpoint_min_readable",
                "checkpoint_written",
                "client_table_magic",
                "compatible_releases",
                "exporter",
                "format",
                "importer",
                "protocol_maximum",
                "protocol_minimum",
                "replica_wire_revision",
                "server",
                "snapshot_activated",
                "snapshot_migration",
                "snapshot_min_readable",
                "snapshot_written",
                "state_manifest_magic",
                "storage_marker",
            ]
        );
    }
}
