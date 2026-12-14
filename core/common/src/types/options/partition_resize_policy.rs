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

use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display, EnumString};

/// Immutable topic policy for adding and deleting partitions.
/// Retention and deletion of the topic remain destructive under every policy.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Display,
    EnumString,
    AsRefStr,
)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase", ascii_case_insensitive)]
pub enum PartitionResizePolicy {
    /// Resize is allowed without a bounded cutover or per-key ordering across layouts.
    #[default]
    Mutable,
    /// The partition set is fixed at topic creation.
    Fixed,
    /// Partitions can be added and never deleted. Every geo topic has it.
    #[serde(rename = "grow_only")]
    #[strum(serialize = "grow_only")]
    GrowOnly,
}

impl PartitionResizePolicy {
    /// Whether the topic may add partitions.
    #[must_use]
    pub const fn allows_growth(self) -> bool {
        matches!(self, Self::Mutable | Self::GrowOnly)
    }

    /// Whether the topic may delete partitions.
    #[must_use]
    pub const fn allows_shrink(self) -> bool {
        matches!(self, Self::Mutable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn given_each_policy_when_named_should_parse_back_and_allow_only_its_resizes() {
        for (policy, name, grows, shrinks) in [
            (PartitionResizePolicy::Mutable, "mutable", true, true),
            (PartitionResizePolicy::Fixed, "fixed", false, false),
            (PartitionResizePolicy::GrowOnly, "grow_only", true, false),
        ] {
            assert_eq!(policy.to_string(), name);
            assert_eq!(PartitionResizePolicy::from_str(name), Ok(policy));
            assert_eq!(
                serde_json::to_string(&policy).unwrap(),
                format!("\"{name}\"")
            );
            assert_eq!(
                serde_json::from_str::<PartitionResizePolicy>(&format!("\"{name}\"")).unwrap(),
                policy
            );
            assert_eq!(
                (policy.allows_growth(), policy.allows_shrink()),
                (grows, shrinks)
            );
        }
    }
}
