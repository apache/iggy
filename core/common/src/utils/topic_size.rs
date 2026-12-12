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

use core::fmt;
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, Visitor},
};
use std::str::FromStr;

use super::byte_size::IggyByteSize;

/// The size cap of a topic.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum MaxTopicSize {
    #[default]
    /// Use the default size set by the server
    ServerDefault,
    /// Best-effort cap on the SEALED bytes a topic retains, enforced per
    /// partition (the cap divided by the partition count) and raised to one
    /// sealed segment when set below it, which the server logs. A sealed
    /// segment can run one maximum message past the topic's `segment_size`, so
    /// the cap is never a hard disk bound: the active segment is never trimmed
    /// and a lagging committed consumer pins the sealed ones behind it.
    Custom(IggyByteSize),
    /// Use an unlimited size
    Unlimited,
}

impl MaxTopicSize {
    /// The cap for `value`: a size of 0 is [`Self::ServerDefault`], and
    /// `u64::MAX` or `None` is [`Self::Unlimited`].
    #[must_use]
    pub const fn new(value: Option<IggyByteSize>) -> Self {
        match value {
            Some(value) => match value.as_bytes_u64() {
                0 => Self::ServerDefault,
                u64::MAX => Self::Unlimited,
                _ => Self::Custom(value),
            },
            None => Self::Unlimited,
        }
    }

    /// The cap in bytes: 0 for [`Self::ServerDefault`], and `u64::MAX` for
    /// [`Self::Unlimited`].
    #[must_use]
    pub const fn as_bytes_u64(&self) -> u64 {
        match self {
            Self::ServerDefault => 0,
            Self::Unlimited => u64::MAX,
            Self::Custom(iggy_byte_size) => iggy_byte_size.as_bytes_u64(),
        }
    }

    /// The cap in bytes with `ServerDefault` resolved against `default`, or
    /// `None` for "no cap".
    ///
    /// For `ServerDefault`, a `default` of 0 or `u64::MAX` yields `None`: 0
    /// means "no cap", never a budget that trims everything. `ServerDefault`
    /// therefore never comes back as `Some(0)`, so a caller can size against
    /// any returned value directly.
    #[must_use]
    pub fn resolve(self, default: u64) -> Option<u64> {
        let resolved = match self {
            Self::ServerDefault => Self::from(default),
            Self::Custom(_) | Self::Unlimited => self,
        };
        match resolved {
            Self::Custom(size) => Some(size.as_bytes_u64()),
            Self::Unlimited | Self::ServerDefault => None,
        }
    }
}

impl From<IggyByteSize> for MaxTopicSize {
    fn from(value: IggyByteSize) -> Self {
        match value.as_bytes_u64() {
            0 => Self::ServerDefault,
            u64::MAX => Self::Unlimited,
            _ => Self::Custom(value),
        }
    }
}

impl From<u64> for MaxTopicSize {
    fn from(value: u64) -> Self {
        match value {
            0 => Self::ServerDefault,
            u64::MAX => Self::Unlimited,
            _ => Self::Custom(IggyByteSize::from(value)),
        }
    }
}

impl From<MaxTopicSize> for u64 {
    fn from(value: MaxTopicSize) -> Self {
        match value {
            MaxTopicSize::ServerDefault => 0,
            MaxTopicSize::Unlimited => Self::MAX,
            MaxTopicSize::Custom(iggy_byte_size) => iggy_byte_size.as_bytes_u64(),
        }
    }
}

impl From<Option<IggyByteSize>> for MaxTopicSize {
    fn from(value: Option<IggyByteSize>) -> Self {
        value.map_or(Self::ServerDefault, Self::from)
    }
}

impl FromStr for MaxTopicSize {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let result = match s {
            "unlimited" => Self::Unlimited,
            "0" | "server_default" => Self::ServerDefault,
            value => {
                let size = value.parse::<IggyByteSize>().map_err(|e| format!("{e}"))?;
                match size.as_bytes_u64() {
                    0 => Self::ServerDefault,
                    u64::MAX => Self::Unlimited,
                    _ => Self::Custom(size),
                }
            }
        };

        Ok(result)
    }
}

impl Serialize for MaxTopicSize {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let value = match *self {
            Self::ServerDefault => 0,
            Self::Unlimited => u64::MAX,
            Self::Custom(ref iggy_byte_size) => iggy_byte_size.as_bytes_u64(),
        };
        serializer.serialize_u64(value)
    }
}

struct MaxTopicSizeVisitor;

impl Visitor<'_> for MaxTopicSizeVisitor {
    type Value = MaxTopicSize;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a u64 bytes representing a MaxTopicSize")
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        let result = match value {
            0 => MaxTopicSize::ServerDefault,
            u64::MAX => MaxTopicSize::Unlimited,
            _ => MaxTopicSize::Custom(IggyByteSize::from(value)),
        };
        Ok(result)
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        MaxTopicSize::from_str(value)
            .map_err(|e| de::Error::custom(format!("Invalid MaxTopicSize: {e}")))
    }
}

impl<'de> Deserialize<'de> for MaxTopicSize {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_u64(MaxTopicSizeVisitor)
    }
}

impl fmt::Display for MaxTopicSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Custom(value) => write!(f, "{value}"),
            Self::Unlimited => write!(f, "unlimited"),
            Self::ServerDefault => write!(f, "server_default"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::MaxTopicSize;

    #[test]
    fn given_max_topic_size_variants_when_resolving_should_yield_only_a_finite_cap() {
        assert_eq!(MaxTopicSize::from(1024).resolve(u64::MAX), Some(1024));
        assert_eq!(MaxTopicSize::Unlimited.resolve(4096), None);
        assert_eq!(MaxTopicSize::ServerDefault.resolve(4096), Some(4096));
        assert_eq!(MaxTopicSize::ServerDefault.resolve(u64::MAX), None);
        assert_eq!(MaxTopicSize::ServerDefault.resolve(0), None);
    }
}
