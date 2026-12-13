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

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Display, Formatter};

/// Durable identity of one node's disk, minted once when the disk is first
/// used and kept across process restarts.
///
/// Zero is a static roster slot that no disk is bound to yet. A minted disk is
/// never zero. Serialized as 32 hex characters, which no JSON number reader
/// rounds.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorageIncarnation(u128);

impl StorageIncarnation {
    /// The identity of a static roster slot that no disk is bound to yet.
    pub const UNBOUND: Self = Self(0);

    /// Whether a minted disk is bound to this identity.
    #[must_use]
    pub const fn is_bound(self) -> bool {
        self.0 != 0
    }
}

impl From<u128> for StorageIncarnation {
    fn from(value: u128) -> Self {
        Self(value)
    }
}

impl From<StorageIncarnation> for u128 {
    fn from(incarnation: StorageIncarnation) -> Self {
        incarnation.0
    }
}

impl Display for StorageIncarnation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

impl Serialize for StorageIncarnation {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for StorageIncarnation {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        parse_hex_u128(&text)
            .map(Self)
            .ok_or_else(|| D::Error::custom("a storage incarnation is 32 hex characters"))
    }
}

/// Exactly 32 hex digits, without the sign `u128::from_str_radix` accepts.
#[must_use]
pub fn parse_hex_u128(text: &str) -> Option<u128> {
    if text.len() != 32 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    u128::from_str_radix(text, 16).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_zero_when_checking_binding_should_be_an_unbound_static_slot() {
        assert!(!StorageIncarnation::UNBOUND.is_bound());
        assert_eq!(StorageIncarnation::default(), StorageIncarnation::UNBOUND);
        let minted = StorageIncarnation::from(7);
        assert!(minted.is_bound());
        assert_eq!(u128::from(minted), 7);
        assert_eq!(minted.to_string(), format!("{:032x}", 7));
    }

    #[test]
    fn given_a_random_incarnation_when_serializing_to_json_should_write_32_hex_characters() {
        let minted = StorageIncarnation::from(u128::MAX - 2);
        let json = serde_json::to_string(&minted).expect("serializes");
        assert_eq!(json, format!("\"{:032x}\"", u128::MAX - 2));
        assert_eq!(
            serde_json::from_str::<StorageIncarnation>(&json).expect("deserializes"),
            minted
        );
        assert_eq!(
            serde_json::to_string(&StorageIncarnation::UNBOUND).expect("serializes"),
            format!("\"{}\"", "0".repeat(32))
        );
        for refused in [
            "340282366920938463463374607431768211453",
            "\"ff\"",
            "\"zz000000000000000000000000000000\"",
            "\"+fffffffffffffffffffffffffffffff\"",
        ] {
            assert!(serde_json::from_str::<StorageIncarnation>(refused).is_err());
        }
    }
}
