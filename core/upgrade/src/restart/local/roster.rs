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

use super::{ExecutorError, RosterNode, SlotLaunch, read_root_identity, unavailable};
use serde::Deserialize;
use std::fs;
use std::io;
use std::path::Path;

pub(super) fn has_stored_roster(directory: &Path) -> bool {
    ["metadata.formation", "metadata.bootstrap", "join.record"]
        .iter()
        .any(|name| directory.join(name).exists())
}

#[derive(Deserialize)]
struct StoredFormation {
    version: u16,
    node: u8,
    disk: iggy_common::StorageIncarnation,
    cluster: u128,
    nodes: Vec<RosterNode>,
}

pub(super) fn stored_roster(launch: &SlotLaunch) -> Result<Option<Vec<RosterNode>>, ExecutorError> {
    let mut formation = None;
    let mut bootstrap = false;
    for name in ["metadata.formation", "metadata.bootstrap", "join.record"] {
        let path = launch.data_directory.join(name);
        let invalid = || {
            unavailable(format!(
                "cannot verify stored cluster roster in {}",
                path.display()
            ))
        };
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => return Err(invalid()),
        };
        if !metadata.is_file() || metadata.len() > 2 * 1024 * 1024 {
            return Err(invalid());
        }
        let bytes = fs::read(&path).map_err(|_| invalid())?;
        let (body, checksum) = bytes.split_last_chunk::<8>().ok_or_else(invalid)?;
        if iggy_common::calculate_checksum(body).to_le_bytes() != *checksum {
            return Err(invalid());
        }
        let root = read_root_identity(&launch.data_directory).map_err(|_| invalid())?;
        if root.node != launch.slot.0 {
            return Err(invalid());
        }
        if name == "metadata.formation" {
            let record: StoredFormation = serde_json::from_slice(body).map_err(|_| invalid())?;
            if !matches!(record.version, 1 | 2)
                || record.node != root.node
                || record.cluster != root.cluster
                || u128::from(record.disk) != root.disk.0
            {
                return Err(invalid());
            }
            formation = Some(record.nodes);
        } else {
            let (magic, slot_at) = if name == "metadata.bootstrap" {
                bootstrap = true;
                (0x4D42_5354_u32, 22)
            } else {
                if body.get(31..47) != Some(&root.disk.0.to_le_bytes()[..]) {
                    return Err(invalid());
                }
                (0x494A_4E52_u32, 30)
            };
            if body.get(..4) != Some(&magic.to_le_bytes()[..])
                || !matches!(body.get(4..6), Some([1 | 2, 0]))
                || body.get(6..22) != Some(&root.cluster.to_le_bytes()[..])
                || body.get(slot_at) != Some(&root.node)
            {
                return Err(invalid());
            }
        }
    }
    if bootstrap && formation.is_none() {
        return Err(unavailable(
            "metadata.bootstrap requires metadata.formation".to_owned(),
        ));
    }
    Ok(formation)
}
