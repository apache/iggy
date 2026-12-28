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

use configs::cluster::ClusterNodeConfig;
use configs::server::ServerConfig;
use iggy_common::{ClusterNodeEndpoint, ReplicaEndpoint};
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::OnceLock;

const DIRECTORY: &str = "__IGGY_REHEARSAL_PORTS";
const SLOTS: u8 = 32;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ports {
    tcp: u16,
    http: u16,
    replica: u16,
}

type Directory = BTreeMap<u8, Ports>;

static ENDPOINTS: OnceLock<Directory> = OnceLock::new();

pub(super) fn configure(
    config: &mut ServerConfig,
    node: u8,
) -> Result<(), configs::ConfigurationError> {
    let invalid = || configs::ConfigurationError::InvalidConfigurationValue;
    let Some(path) = std::env::var_os(DIRECTORY) else {
        return Ok(());
    };
    let path = Path::new(&path);
    let parent = path.parent().ok_or_else(invalid)?;
    if !path.is_absolute()
        || path.is_symlink()
        || path != parent.join("ports.json")
        || Path::new(&config.path) != parent.join(format!("node-{node}"))
        || !std::fs::symlink_metadata(path)
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() <= 16 * 1024)
    {
        return Err(invalid());
    }
    let bytes = std::fs::read(path).map_err(|_| invalid())?;
    let directory = parse_directory(&bytes)?;
    let own = directory.get(&node).ok_or_else(invalid)?;
    if config.cluster.join.enabled {
        if !Path::new(&config.path).join("join.record").is_file() {
            return Err(invalid());
        }
        config.cluster.join.endpoint = format!("127.0.0.1:{}", own.replica);
        config.cluster.join.seeds = directory
            .iter()
            .filter(|(slot, _)| **slot != node)
            .take(1)
            .map(|(_, ports)| format!("127.0.0.1:{}", ports.replica))
            .collect();
    }
    ENDPOINTS.set(directory).map_err(|_| invalid())?;
    remap_nodes(&mut config.cluster.nodes)
}

fn parse_directory(bytes: &[u8]) -> Result<Directory, configs::ConfigurationError> {
    let invalid = || configs::ConfigurationError::InvalidConfigurationValue;
    let directory: Directory = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let mut assigned = BTreeSet::new();
    if directory.keys().copied().ne(0..SLOTS)
        || directory
            .values()
            .flat_map(|ports| [ports.tcp, ports.http, ports.replica])
            .any(|port| port == 0 || !assigned.insert(port))
    {
        return Err(invalid());
    }
    Ok(directory)
}

pub fn remap_nodes(nodes: &mut [ClusterNodeConfig]) -> Result<(), configs::ConfigurationError> {
    let Some(directory) = ENDPOINTS.get() else {
        return Ok(());
    };
    for node in nodes {
        let ports = directory
            .get(&node.replica_id)
            .ok_or(configs::ConfigurationError::InvalidConfigurationValue)?;
        node.ip = Some("127.0.0.1".to_owned());
        node.hostname = None;
        node.advertised_address = None;
        node.advertised_addresses.clear();
        node.ports.tcp = Some(ports.tcp);
        node.ports.http = Some(ports.http);
        node.ports.tcp_replica = Some(ports.replica);
        node.ports.quic = None;
        node.ports.websocket = None;
    }
    Ok(())
}

pub fn replica(slot: u8, original: ReplicaEndpoint) -> Option<ReplicaEndpoint> {
    let Some(directory) = ENDPOINTS.get() else {
        return Some(original);
    };
    ReplicaEndpoint::new("127.0.0.1", directory.get(&slot)?.replica).ok()
}

pub fn advertised(slot: u8, original: &ClusterNodeEndpoint) -> Cow<'_, ClusterNodeEndpoint> {
    let Some(directory) = ENDPOINTS.get() else {
        return Cow::Borrowed(original);
    };
    let mapped = directory.get(&slot);
    Cow::Owned(ClusterNodeEndpoint {
        name: original.name.clone(),
        ip: "127.0.0.1".to_owned(),
        tcp: mapped.map_or(0, |ports| ports.tcp),
        http: mapped.map_or(0, |ports| ports.http),
        replica: mapped.map_or(0, |ports| ports.replica),
        quic: 0,
        websocket: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::{SLOTS, parse_directory};
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn given_a_rehearsal_directory_when_a_slot_is_missing_or_ports_overlap_should_refuse() {
        let mut ports: BTreeMap<_, _> = (0..SLOTS)
            .map(|slot| {
                let base = 1000 + 3 * u16::from(slot);
                (slot, json!({"tcp":base,"http":base+1,"replica":base+2}))
            })
            .collect();
        let encode = |directory: &BTreeMap<_, _>| serde_json::to_vec(directory).unwrap();
        assert!(parse_directory(&encode(&ports)).is_ok());
        let Some(last) = ports.remove(&31) else {
            unreachable!()
        };
        assert!(parse_directory(&encode(&ports)).is_err());
        assert_eq!(ports.insert(31, last), None);
        ports.get_mut(&31).unwrap()["replica"] = json!(1000);
        assert!(parse_directory(&encode(&ports)).is_err());
    }
}
