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
use crate::types::cluster::storage_incarnation::parse_hex_u128;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Display, Formatter};
use std::str::FromStr;

/// What tells one cluster apart from every other one, as any of its nodes
/// reports it.
///
/// A caller that was given an address and a name checks them against this
/// answer before it trusts the cluster behind the address: `geo_origin` is the
/// name an operator gave the cluster, and `cluster_uid` is the one value that
/// two clusters with the same names cannot share.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterIdentity {
    /// `cluster.name` of the answering node.
    pub name: String,
    /// `geo.origin` of the answering node, `None` when it sets none.
    pub geo_origin: Option<String>,
    /// `None` until the first metadata operation of the cluster committed,
    /// which a cluster that serves requests has long passed.
    pub cluster_uid: Option<ClusterUid>,
}

impl Display for ClusterIdentity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{{ name: {}, geo_origin: ", self.name)?;
        match &self.geo_origin {
            Some(origin) => write!(formatter, "{origin}")?,
            None => formatter.write_str("none")?,
        }
        formatter.write_str(", cluster_uid: ")?;
        match self.cluster_uid {
            Some(cluster_uid) => write!(formatter, "{cluster_uid}")?,
            None => formatter.write_str("unknown")?,
        }
        formatter.write_str(" }")
    }
}

/// The id of a cluster: the id of its metadata change log.
///
/// Every replica holds it with the same value, and it survives restarts. It
/// is the `cluster_uid` that the cluster writes into the objects of its store.
///
/// Serialized as 32 hex characters, which no JSON number reader rounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClusterUid(u128);

impl From<u128> for ClusterUid {
    fn from(value: u128) -> Self {
        Self(value)
    }
}

impl From<ClusterUid> for u128 {
    fn from(cluster_uid: ClusterUid) -> Self {
        cluster_uid.0
    }
}

impl Display for ClusterUid {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

impl FromStr for ClusterUid {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_hex_u128(text)
            .map(Self)
            .ok_or(IggyError::InvalidFormat)
    }
}

impl Serialize for ClusterUid {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ClusterUid {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse()
            .map_err(|_| D::Error::custom("a cluster uid is 32 hex characters"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_an_identity_when_serializing_should_write_the_uid_as_hex_text() {
        let identity = ClusterIdentity {
            name: "iggy-cluster".to_owned(),
            geo_origin: Some("dc-a".to_owned()),
            cluster_uid: Some(ClusterUid::from(u128::MAX - 2)),
        };
        let json = serde_json::to_string(&identity).expect("serializes");
        assert_eq!(
            json,
            format!(
                r#"{{"name":"iggy-cluster","geo_origin":"dc-a","cluster_uid":"{:032x}"}}"#,
                u128::MAX - 2
            )
        );
        assert_eq!(
            serde_json::from_str::<ClusterIdentity>(&json).expect("deserializes"),
            identity
        );
    }

    #[test]
    fn given_a_cluster_without_origin_or_uid_when_serializing_should_write_nulls() {
        let identity = ClusterIdentity {
            name: "iggy-cluster".to_owned(),
            geo_origin: None,
            cluster_uid: None,
        };
        let json = serde_json::to_string(&identity).expect("serializes");
        assert_eq!(
            json,
            r#"{"name":"iggy-cluster","geo_origin":null,"cluster_uid":null}"#
        );
        assert_eq!(
            serde_json::from_str::<ClusterIdentity>(&json).expect("deserializes"),
            identity
        );
        assert_eq!(
            identity.to_string(),
            "{ name: iggy-cluster, geo_origin: none, cluster_uid: unknown }"
        );
    }

    #[test]
    fn given_a_cluster_uid_when_parsing_should_match_the_json_and_display_forms() {
        for value in [0, 0xab, u128::MAX] {
            let uid = ClusterUid::from(value);
            let text = uid.to_string();
            assert_eq!(text.parse::<ClusterUid>(), Ok(uid));
            assert_eq!(text.to_ascii_uppercase().parse::<ClusterUid>(), Ok(uid));
        }
        for input in [
            "7",
            "+0000000000000000000000000000007",
            "0000000000000000000000000000000g",
        ] {
            assert_eq!(input.parse::<ClusterUid>(), Err(IggyError::InvalidFormat));
        }
    }

    #[test]
    fn given_a_uid_that_is_not_32_hex_characters_when_deserializing_should_refuse() {
        for refused in ["\"7\"", "7", "\"+0000000000000000000000000000007\""] {
            assert!(serde_json::from_str::<ClusterUid>(refused).is_err());
        }
    }
}
