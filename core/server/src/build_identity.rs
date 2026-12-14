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
use serde::Serialize;
use std::fmt;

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
            format: 1,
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
        assert!(identity.to_string().contains("\"replica_wire_revision\""));
    }
}
