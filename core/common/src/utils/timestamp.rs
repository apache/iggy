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

use chrono::{DateTime, Local, Utc};
use core::fmt;
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, Visitor},
};
use std::{
    ops::{Add, Sub},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::IggyDuration;

/// A struct that represents a timestamp.
///
/// This struct uses `SystemTime` from `std::time` crate.
///
/// # Example
///
/// ```
/// use iggy_common::IggyTimestamp;
///
/// let timestamp = IggyTimestamp::from(1694968446131680);
/// assert_eq!(timestamp.to_utc_string("%Y-%m-%d %H:%M:%S"), "2023-09-17 16:34:06");
/// assert_eq!(timestamp.as_micros(), 1694968446131680);
/// ```
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct IggyTimestamp(SystemTime);

/// The `strftime` format of `Display`: the UTC date and time to the second.
pub const UTC_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

impl IggyTimestamp {
    /// The current system time.
    #[must_use]
    pub fn now() -> Self {
        Self::default()
    }

    /// The Unix epoch.
    #[must_use]
    pub const fn zero() -> Self {
        Self(UNIX_EPOCH)
    }

    /// `micros` after the Unix epoch, `None` past what this platform's clock
    /// holds, for example above year 30828 on Windows.
    pub fn checked_from_micros(micros: u64) -> Option<Self> {
        UNIX_EPOCH
            .checked_add(Duration::from_micros(micros))
            .map(IggyTimestamp)
    }

    /// Whole seconds since the Unix epoch.
    ///
    /// # Panics
    ///
    /// For a time before the Unix epoch.
    #[must_use]
    #[expect(
        clippy::unwrap_used,
        reason = "a time before the Unix epoch has no unsigned value, and the public signature has no error path"
    )]
    pub fn to_secs(&self) -> u64 {
        self.0.duration_since(UNIX_EPOCH).unwrap().as_secs()
    }

    /// Microseconds since the Unix epoch, the unit of the wire and of serde.
    ///
    /// # Panics
    ///
    /// For a time before the Unix epoch.
    #[must_use]
    #[expect(
        clippy::unwrap_used,
        reason = "a time before the Unix epoch has no unsigned value, and the public signature has no error path"
    )]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "u64 holds the time since the Unix epoch in this unit until long after the year 500000"
    )]
    pub fn as_micros(&self) -> u64 {
        self.0.duration_since(UNIX_EPOCH).unwrap().as_micros() as u64
    }

    /// Milliseconds since the Unix epoch.
    ///
    /// # Panics
    ///
    /// For a time before the Unix epoch.
    #[must_use]
    #[expect(
        clippy::unwrap_used,
        reason = "a time before the Unix epoch has no unsigned value, and the public signature has no error path"
    )]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "u64 holds the time since the Unix epoch in this unit until long after the year 500000"
    )]
    pub fn as_millis(&self) -> u64 {
        self.0.duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
    }

    /// Nanoseconds since the Unix epoch.
    ///
    /// # Panics
    ///
    /// For a time before the Unix epoch.
    #[must_use]
    #[expect(
        clippy::unwrap_used,
        reason = "a time before the Unix epoch has no unsigned value, and the public signature has no error path"
    )]
    pub fn as_nanos(&self) -> u128 {
        self.0.duration_since(UNIX_EPOCH).unwrap().as_nanos()
    }

    /// The time in UTC as RFC 3339 text.
    #[must_use]
    pub fn to_rfc3339_string(&self) -> String {
        DateTime::<Utc>::from(self.0).to_rfc3339()
    }

    /// The time in UTC, formatted with a chrono `strftime` format such as
    /// [`UTC_TIME_FORMAT`].
    #[must_use]
    pub fn to_utc_string(&self, format: &str) -> String {
        DateTime::<Utc>::from(self.0).format(format).to_string()
    }

    /// The time in the local time zone of the process, formatted as
    /// [`Self::to_utc_string`] does.
    #[must_use]
    pub fn to_local_string(&self, format: &str) -> String {
        DateTime::<Local>::from(self.0).format(format).to_string()
    }
}

impl From<u64> for IggyTimestamp {
    fn from(timestamp: u64) -> Self {
        Self(UNIX_EPOCH + Duration::from_micros(timestamp))
    }
}

impl From<IggyTimestamp> for u64 {
    fn from(timestamp: IggyTimestamp) -> Self {
        timestamp.as_micros()
    }
}

impl From<SystemTime> for IggyTimestamp {
    fn from(timestamp: SystemTime) -> Self {
        Self(timestamp)
    }
}

impl From<IggyTimestamp> for SystemTime {
    fn from(timestamp: IggyTimestamp) -> Self {
        timestamp.0
    }
}

impl Add<SystemTime> for IggyTimestamp {
    type Output = Self;

    #[expect(
        clippy::unwrap_used,
        reason = "a time before the Unix epoch has no offset to add, and `Add` has no error path"
    )]
    fn add(self, other: SystemTime) -> Self {
        Self(self.0 + other.duration_since(UNIX_EPOCH).unwrap())
    }
}

impl Sub<SystemTime> for IggyTimestamp {
    type Output = Self;

    #[expect(
        clippy::unwrap_used,
        reason = "a time before the Unix epoch has no offset to subtract, and `Sub` has no error path"
    )]
    fn sub(self, rhs: SystemTime) -> Self::Output {
        Self(self.0 - rhs.duration_since(UNIX_EPOCH).unwrap())
    }
}

impl Add<IggyDuration> for IggyTimestamp {
    type Output = Self;

    fn add(self, other: IggyDuration) -> Self::Output {
        Self(self.0 + other.get_duration())
    }
}

impl Sub for IggyTimestamp {
    type Output = Duration;

    #[expect(
        clippy::expect_used,
        reason = "callers subtract an earlier timestamp from a later one, and `Duration` cannot be negative"
    )]
    fn sub(self, rhs: Self) -> Self::Output {
        self.0
            .duration_since(rhs.0)
            .expect("Failed to subtract timestamps rhs < self")
    }
}

impl Default for IggyTimestamp {
    fn default() -> Self {
        Self(SystemTime::now())
    }
}

impl fmt::Display for IggyTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_utc_string(UTC_TIME_FORMAT))
    }
}

impl Serialize for IggyTimestamp {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let timestamp = self.as_micros();
        serializer.serialize_u64(timestamp)
    }
}

impl<'de> Deserialize<'de> for IggyTimestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_u64(IggyTimestampVisitor)
    }
}
struct IggyTimestampVisitor;

impl Visitor<'_> for IggyTimestampVisitor {
    type Value = IggyTimestamp;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a microsecond timestamp as a u64")
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(IggyTimestamp::from(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_timestamp_get() {
        let timestamp = IggyTimestamp::now();
        assert!(timestamp.as_micros() > 0);
    }

    #[test]
    fn test_timestamp_to_micros() {
        let timestamp = IggyTimestamp::from(1_663_472_051_111);
        assert_eq!(timestamp.as_micros(), 1_663_472_051_111);
    }

    #[test]
    fn test_timestamp_to_string() {
        let timestamp = IggyTimestamp::from(1_694_968_446_131_680);
        assert_eq!(
            timestamp.to_utc_string("%Y-%m-%d %H:%M:%S"),
            "2023-09-17 16:34:06"
        );
    }

    #[test]
    fn test_timestamp_from_u64() {
        let timestamp = IggyTimestamp::from(1_663_472_051_111);
        assert_eq!(timestamp.as_micros(), 1_663_472_051_111);
    }
}
