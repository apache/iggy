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

use crate::IggyError;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};

/// The slot of a node in its cluster. A static node keeps the replica id of
/// its roster entry, an admitted node takes a free slot. Slots are below
/// [`CLUSTER_NODE_SLOTS`] and can be sparse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub struct ClusterNodeId(u8);

impl ClusterNodeId {
    /// The slot number.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl TryFrom<u8> for ClusterNodeId {
    type Error = IggyError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        if value >= CLUSTER_NODE_SLOTS {
            return Err(IggyError::InvalidCommand);
        }
        Ok(Self(value))
    }
}

impl From<ClusterNodeId> for u8 {
    fn from(node_id: ClusterNodeId) -> Self {
        node_id.0
    }
}

impl Display for ClusterNodeId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_slot_of_32_when_converting_should_refuse() {
        assert_eq!(ClusterNodeId::try_from(31).map(u8::from), Ok(31));
        assert!(ClusterNodeId::try_from(32).is_err());
        assert!(serde_json::from_str::<ClusterNodeId>("32").is_err());
        assert_eq!(serde_json::to_string(&ClusterNodeId(4)).unwrap(), "4");
    }
}
