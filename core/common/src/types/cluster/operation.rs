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

use crate::types::cluster::storage_incarnation::parse_hex_u128;
use crate::types::cluster::{
    ClusterNodeEndpoint, ClusterNodeId, ClusterObservation, JoinGrantVerifier, StorageIncarnation,
};
use crate::{IggyDuration, IggyError, IggyTimestamp, Page};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use strum::{Display as StrumDisplay, EnumString};

/// The identity of one membership change across retries, reconnects and
/// logins. A retry with it returns the operation the first attempt started. Never 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClusterRequestId(u128);

impl ClusterRequestId {
    /// # Errors
    /// `InvalidConfiguration` when the system random source fails.
    pub fn generate() -> Result<Self, IggyError> {
        let random = ring::rand::SystemRandom::new();
        loop {
            let mut bytes = [0u8; 16];
            ring::rand::SecureRandom::fill(&random, &mut bytes)
                .map_err(|_| IggyError::InvalidConfiguration)?;
            let identifier = u128::from_le_bytes(bytes);
            if identifier != 0 {
                return Ok(Self(identifier));
            }
        }
    }
}

impl TryFrom<u128> for ClusterRequestId {
    type Error = IggyError;

    fn try_from(value: u128) -> Result<Self, Self::Error> {
        if value == 0 {
            return Err(IggyError::InvalidCommand);
        }
        Ok(Self(value))
    }
}

impl From<ClusterRequestId> for u128 {
    fn from(request_id: ClusterRequestId) -> Self {
        request_id.0
    }
}

impl Display for ClusterRequestId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

impl FromStr for ClusterRequestId {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_hex_u128(text)
            .ok_or(IggyError::InvalidFormat)
            .and_then(Self::try_from)
    }
}

impl Serialize for ClusterRequestId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ClusterRequestId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::from_str(&text).map_err(|_| D::Error::custom("a request id is 32 hex characters"))
    }
}

/// Admit a node absent from the static roster. It joins as a nonvoting
/// learner once it presents the grant that `grant_verifier` verifies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmitClusterNode {
    pub request_id: ClusterRequestId,
    /// The `revision` of the membership read this request follows.
    pub expected_revision: u64,
    /// `None` takes the lowest free slot.
    pub requested_slot: Option<ClusterNodeId>,
    pub endpoint: ClusterNodeEndpoint,
    pub rack: Option<String>,
    pub grant_verifier: JoinGrantVerifier,
    /// After this time the grant binds no disk.
    pub expires_at: IggyTimestamp,
}

/// Cancel a pending admission and revoke its grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelClusterAdmission {
    pub request_id: ClusterRequestId,
    pub expected_revision: u64,
    /// Named by the HTTP route, not by the body.
    #[serde(skip)]
    pub operation_id: u64,
}

/// What a membership change committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMutation {
    pub operation_id: u64,
    /// The membership revision after the change.
    pub revision: u64,
    pub node_id: ClusterNodeId,
    /// The request was applied before, and this is the operation it started.
    pub existing: bool,
}

/// Which operation a read names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterOperationSelector {
    /// The operation in progress.
    Active,
    Operation(u64),
    /// The operation a request started, found from any login.
    Request(ClusterRequestId),
}

/// One cluster operation: its durable record, then what was observed of it.
/// No grant, verifier or secret is part of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterOperation {
    pub operation_id: u64,
    pub request_id: ClusterRequestId,
    pub kind: ClusterOperationKind,
    pub state: ClusterOperationState,
    /// The membership revision now.
    pub revision: u64,
    pub node_id: ClusterNodeId,
    pub created_at: IggyTimestamp,
    pub expires_at: IggyTimestamp,
    /// The metadata op of the operation's last change.
    pub updated_op: u64,
    pub bound_incarnation: StorageIncarnation,
    pub blocker: ClusterOperationBlocker,
    pub observation: ClusterObservation,
    pub groups: Page<ClusterGroupProgress>,
}

/// What the observer last heard of one partition group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGroupProgress {
    pub namespace: u64,
    pub created_revision: u64,
    pub view: u32,
    pub commit: u64,
    /// How long ago the observer received the report.
    pub age: IggyDuration,
    pub stale: bool,
}

/// What a cluster operation does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationKind {
    Admission,
}

/// Where a cluster operation stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationState {
    Pending,
    Bound,
    Cancelled,
    Expired,
}

/// The first thing an operation waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterOperationBlocker {
    None,
    AwaitingJoiner,
    Expired,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_generated_request_id_when_converting_should_never_be_zero() {
        let request_id = ClusterRequestId::generate().unwrap();
        assert_ne!(u128::from(request_id), 0);
        assert_eq!(
            ClusterRequestId::try_from(u128::from(request_id)),
            Ok(request_id)
        );
        assert!(ClusterRequestId::try_from(0).is_err());
        let json = serde_json::to_string(&request_id).unwrap();
        assert_eq!(json.len(), 2 + 32);
        assert_eq!(
            serde_json::from_str::<ClusterRequestId>(&json).unwrap(),
            request_id
        );
        assert!(ClusterRequestId::from_str(&"0".repeat(32)).is_err());
    }
}
