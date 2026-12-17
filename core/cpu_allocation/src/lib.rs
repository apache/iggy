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

//! `cpu_allocation`: tiny config types that say how many CPU cores the
//! server should grab for its shards, and how.
//!
//! These two types ([`CpuAllocation`] and [`NumaConfig`]) are read from
//! the server config (TOML). The config crate re-exports them, and the
//! `shard_allocator` crate turns them into a real plan. Kept in their
//! own little crate so neither side has to pull in the other's heavy
//! dependencies just to share two small enums. Also home to
//! [`allowed_cpus`], the probe for the process's allowed CPU set, which
//! both sides consult when validating and pinning cores.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::str::FromStr;

mod allowed_cpus;

pub use allowed_cpus::allowed_cpus;

/// Tell server how many CPU cores to grab for shards, and how.
///
/// Server make one shard per core. This say which cores.
///
/// Parse from a string in TOML, e.g. `"all"`, `4`, `"2..8"`,
/// `"numa:auto"`, or `"numa:nodes=0,1;cores=4;no_ht=true"`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum CpuAllocation {
    /// Use the parallelism available to the process.
    #[default]
    All,
    /// Use this many shards, pinned within the allowed CPU set when enabled.
    Count(usize),
    /// Take the cores from the first id up to (not including) the second.
    Range(usize, usize),
    /// Smart pick by NUMA node, keep memory close to core.
    NumaAware(NumaConfig),
}

/// Knobs for NUMA-aware core picking.
///
/// NUMA = machine split into groups (nodes). Each node have own cores
/// and own memory. Memory of same node is fast; far node is slow. This
/// struct say which nodes to use and how many cores from each.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NumaConfig {
    /// Which NUMA nodes to use. Empty means: use all of them.
    pub nodes: Vec<usize>,
    /// How many cores to take from each node. With `0`, use the first
    /// selected node's core count for every selected node.
    pub cores_per_node: usize,
    /// `true` means skip hyperthread twins, use only one thread per core.
    pub avoid_hyperthread: bool,
}

impl CpuAllocation {
    fn parse_numa(s: &str) -> Result<Self, String> {
        let params = s
            .strip_prefix("numa:")
            .ok_or_else(|| "Numa config must start with 'numa:'".to_string())?;

        if params == "auto" {
            return Ok(Self::NumaAware(NumaConfig {
                nodes: vec![],
                cores_per_node: 0,
                avoid_hyperthread: true,
            }));
        }

        let mut nodes = Vec::new();
        let mut cores_per_node = 0;
        let mut avoid_hyperthread = true;

        for param in params.split(';') {
            let kv: Vec<&str> = param.split('=').collect();
            if kv.len() != 2 {
                return Err(format!(
                    "Invalid NUMA parameter: '{param}', only available: 'auto'"
                ));
            }

            match kv[0] {
                "nodes" => {
                    nodes = kv[1]
                        .split(',')
                        .map(|n| {
                            n.parse::<usize>()
                                .map_err(|_| format!("Invalid node number: {n}"))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                }
                "cores" => {
                    cores_per_node = kv[1]
                        .parse::<usize>()
                        .map_err(|_| format!("Invalid cores value: {}", kv[1]))?;
                }
                "no_ht" => {
                    avoid_hyperthread = kv[1]
                        .parse::<bool>()
                        .map_err(|_| format!("Invalid no ht value: {}", kv[1]))?;
                }
                _ => {
                    return Err(format!(
                        "Unknown NUMA parameter: {}, example: numa:nodes=0;cores=4;no_ht=true",
                        kv[0]
                    ));
                }
            }
        }

        Ok(Self::NumaAware(NumaConfig {
            nodes,
            cores_per_node,
            avoid_hyperthread,
        }))
    }
}

impl FromStr for CpuAllocation {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "all" => Ok(Self::All),
            s if s.starts_with("numa:") => Self::parse_numa(s),
            s if s.contains("..") => {
                let parts: Vec<&str> = s.split("..").collect();
                if parts.len() != 2 {
                    return Err(format!("Invalid range format: {s}. Expected 'start..end'"));
                }
                let start = parts[0]
                    .parse::<usize>()
                    .map_err(|_| format!("Invalid start value: {}", parts[0]))?;
                let end = parts[1]
                    .parse::<usize>()
                    .map_err(|_| format!("Invalid end value: {}", parts[1]))?;
                Ok(Self::Range(start, end))
            }
            s => {
                let count = s
                    .parse::<usize>()
                    .map_err(|_| format!("Invalid shard count: {s}"))?;
                Ok(Self::Count(count))
            }
        }
    }
}

impl Serialize for CpuAllocation {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::All => serializer.serialize_str("all"),
            Self::Count(n) => serializer.serialize_u64(*n as u64),
            Self::Range(start, end) => serializer.serialize_str(&format!("{start}..{end}")),
            Self::NumaAware(numa) => {
                let cores = numa.cores_per_node;
                let no_ht = numa.avoid_hyperthread;
                if numa.nodes.is_empty() {
                    if cores == 0 && no_ht {
                        return serializer.serialize_str("numa:auto");
                    }
                    return serializer.serialize_str(&format!("numa:cores={cores};no_ht={no_ht}"));
                }

                let nodes = numa
                    .nodes
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                serializer.serialize_str(&format!("numa:nodes={nodes};cores={cores};no_ht={no_ht}"))
            }
        }
    }
}

impl<'de> Deserialize<'de> for CpuAllocation {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum CpuAllocationHelper {
            String(String),
            Number(usize),
        }

        match CpuAllocationHelper::deserialize(deserializer)? {
            CpuAllocationHelper::String(s) => Self::from_str(&s).map_err(serde::de::Error::custom),
            CpuAllocationHelper::Number(n) => Ok(Self::Count(n)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_all() {
        assert_eq!(CpuAllocation::from_str("all").unwrap(), CpuAllocation::All);
    }

    #[test]
    fn test_parse_count() {
        assert_eq!(
            CpuAllocation::from_str("4").unwrap(),
            CpuAllocation::Count(4)
        );
    }

    #[test]
    fn test_parse_range() {
        assert_eq!(
            CpuAllocation::from_str("2..8").unwrap(),
            CpuAllocation::Range(2, 8)
        );
    }

    #[test]
    fn test_parse_numa_auto() {
        assert_eq!(
            CpuAllocation::from_str("numa:auto").unwrap(),
            CpuAllocation::NumaAware(NumaConfig {
                nodes: vec![],
                cores_per_node: 0,
                avoid_hyperthread: true,
            })
        );
    }

    #[test]
    fn test_parse_numa_explicit() {
        assert_eq!(
            CpuAllocation::from_str("numa:nodes=0,1;cores=4;no_ht=true").unwrap(),
            CpuAllocation::NumaAware(NumaConfig {
                nodes: vec![0, 1],
                cores_per_node: 4,
                avoid_hyperthread: true,
            })
        );
    }

    #[test]
    fn test_numa_explicit_serde_roundtrip() {
        let original = CpuAllocation::NumaAware(NumaConfig {
            nodes: vec![0, 1],
            cores_per_node: 4,
            avoid_hyperthread: true,
        });
        let serialized = serde_json::to_string(&original).unwrap();
        let deserialized: CpuAllocation = serde_json::from_str(&serialized).unwrap();
        assert_eq!(original, deserialized);
    }

    #[test]
    fn test_numa_cores_without_nodes_serde_roundtrip() {
        let original: CpuAllocation = "numa:cores=4".parse().unwrap();
        let serialized = serde_json::to_string(&original).unwrap();
        let deserialized: CpuAllocation = serde_json::from_str(&serialized).unwrap();
        assert_eq!(original, deserialized);
    }

    #[test]
    fn test_numa_hyperthreads_without_nodes_serde_roundtrip() {
        let original: CpuAllocation = "numa:no_ht=false".parse().unwrap();
        let serialized = serde_json::to_string(&original).unwrap();
        let deserialized: CpuAllocation = serde_json::from_str(&serialized).unwrap();
        assert_eq!(original, deserialized);
    }

    #[test]
    fn test_parse_invalid_range_too_many_parts() {
        assert!(CpuAllocation::from_str("1..2..3").is_err());
    }

    #[test]
    fn test_parse_invalid_range_start() {
        assert!(CpuAllocation::from_str("x..8").is_err());
    }

    #[test]
    fn test_parse_invalid_range_end() {
        assert!(CpuAllocation::from_str("2..y").is_err());
    }

    #[test]
    fn test_parse_invalid_count() {
        assert!(CpuAllocation::from_str("abc").is_err());
    }

    #[test]
    fn test_parse_numa_missing_prefix() {
        assert!(CpuAllocation::parse_numa("nodes=0").is_err());
    }

    #[test]
    fn test_parse_numa_param_without_equals() {
        assert!(CpuAllocation::from_str("numa:nodes").is_err());
    }

    #[test]
    fn test_parse_numa_invalid_node_number() {
        assert!(CpuAllocation::from_str("numa:nodes=a").is_err());
    }

    #[test]
    fn test_parse_numa_invalid_cores() {
        assert!(CpuAllocation::from_str("numa:cores=x").is_err());
    }

    #[test]
    fn test_parse_numa_invalid_no_ht() {
        assert!(CpuAllocation::from_str("numa:no_ht=maybe").is_err());
    }

    #[test]
    fn test_parse_numa_unknown_param() {
        assert!(CpuAllocation::from_str("numa:foo=1").is_err());
    }

    #[test]
    fn test_serialize_all() {
        assert_eq!(
            serde_json::to_string(&CpuAllocation::All).unwrap(),
            "\"all\""
        );
    }

    #[test]
    fn test_serialize_count() {
        assert_eq!(
            serde_json::to_string(&CpuAllocation::Count(4)).unwrap(),
            "4"
        );
    }

    #[test]
    fn test_serialize_range() {
        assert_eq!(
            serde_json::to_string(&CpuAllocation::Range(2, 8)).unwrap(),
            "\"2..8\""
        );
    }

    #[test]
    fn test_serialize_numa_auto() {
        let auto = CpuAllocation::NumaAware(NumaConfig {
            nodes: vec![],
            cores_per_node: 0,
            avoid_hyperthread: true,
        });
        assert_eq!(serde_json::to_string(&auto).unwrap(), "\"numa:auto\"");
    }

    #[test]
    fn test_deserialize_number() {
        assert_eq!(
            serde_json::from_str::<CpuAllocation>("4").unwrap(),
            CpuAllocation::Count(4)
        );
    }

    #[test]
    fn test_deserialize_string() {
        assert_eq!(
            serde_json::from_str::<CpuAllocation>("\"all\"").unwrap(),
            CpuAllocation::All
        );
    }
}
