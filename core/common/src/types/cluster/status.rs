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
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display as StrumDisplay, EnumString};

/// Current status of a node
#[derive(
    Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Copy, AsRefStr, StrumDisplay, EnumString,
)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
#[repr(u8)]
pub enum ClusterNodeStatus {
    /// Node is healthy and responsive
    Healthy,
    /// Node is starting up
    Starting,
    /// Node is shutting down
    Stopping,
    /// Node is unreachable
    Unreachable,
    /// Node is in maintenance mode
    Maintenance,
    /// Node is unknown
    Unknown,
}

impl TryFrom<u8> for ClusterNodeStatus {
    type Error = IggyError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            v if v == Self::Healthy as u8 => Ok(Self::Healthy),
            v if v == Self::Starting as u8 => Ok(Self::Starting),
            v if v == Self::Stopping as u8 => Ok(Self::Stopping),
            v if v == Self::Unreachable as u8 => Ok(Self::Unreachable),
            v if v == Self::Maintenance as u8 => Ok(Self::Maintenance),
            v if v == Self::Unknown as u8 => Ok(Self::Unknown),
            _ => Err(IggyError::InvalidCommand),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_every_status_code_when_converting_should_read_its_status_and_refuse_others() {
        let statuses = [
            ClusterNodeStatus::Healthy,
            ClusterNodeStatus::Starting,
            ClusterNodeStatus::Stopping,
            ClusterNodeStatus::Unreachable,
            ClusterNodeStatus::Maintenance,
            ClusterNodeStatus::Unknown,
        ];
        for (code, status) in (0_u8..).zip(statuses) {
            assert_eq!(
                ClusterNodeStatus::try_from(code).expect("known code"),
                status
            );
        }
        assert_eq!(
            ClusterNodeStatus::try_from(6).expect_err("unknown code"),
            IggyError::InvalidCommand
        );
    }
}
