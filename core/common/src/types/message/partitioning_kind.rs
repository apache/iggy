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

use crate::error::IggyError;
use serde::{Deserialize, Serialize};
use std::{
    fmt::Display,
    hash::{Hash, Hasher},
};

/// `PartitioningKind` is an enum which specifies the kind of partitioning and is used by `Partitioning`.
#[derive(Debug, Serialize, Deserialize, Eq, PartialEq, Default, Copy, Clone)]
#[serde(rename_all = "snake_case")]
pub enum PartitioningKind {
    /// Select a partition using round-robin.
    #[default]
    Balanced,
    /// The partition ID is provided by the client.
    PartitionId,
    /// Hash the messages key modulo the topic partition count.
    MessagesKey,
}

impl Hash for PartitioningKind {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_code().hash(state);
    }
}

impl PartitioningKind {
    /// Get the code of the partitioning kind.
    #[must_use]
    pub const fn as_code(&self) -> u8 {
        match self {
            Self::Balanced => 1,
            Self::PartitionId => 2,
            Self::MessagesKey => 3,
        }
    }

    /// Get the partitioning kind from the provided code.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] for a code outside 1 to 3.
    pub const fn from_code(code: u8) -> Result<Self, IggyError> {
        match code {
            1 => Ok(Self::Balanced),
            2 => Ok(Self::PartitionId),
            3 => Ok(Self::MessagesKey),
            _ => Err(IggyError::InvalidCommand),
        }
    }
}

impl Display for PartitioningKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Balanced => write!(f, "balanced"),
            Self::PartitionId => write!(f, "partition_id"),
            Self::MessagesKey => write!(f, "messages_key"),
        }
    }
}
