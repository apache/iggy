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

//! Names of the iceoryx2 services of one server and of one connection.

use std::fmt::{self, Display, Formatter};
use std::str::FromStr;
use thiserror::Error;

/// Longest service name that iceoryx2 accepts, in bytes.
pub const MAX_SERVICE_NAME_LENGTH: usize = 255;

/// Bytes that the longest derived name adds to a server key:
/// `/<boot>/wake/<shard>` with 16 hex digits and at most 5 decimal digits.
const LONGEST_SUFFIX_LENGTH: usize = 28;

/// A cluster name or an instance name that cannot form the service names
/// of a server.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum NameError {
    /// A server key needs a cluster name with at least one byte.
    #[error("the cluster name is empty")]
    EmptyClusterName,
    /// The instance name is empty, or it holds a byte other than an ASCII
    /// letter, a digit, `-` or `_`. The variant carries the name.
    #[error("IPC name '{0}' must hold only ASCII letters, digits, '-' and '_'")]
    InvalidInstanceName(String),
    /// A service name of the key, or the cluster name of a request, is
    /// longer than [`MAX_SERVICE_NAME_LENGTH`] bytes.
    #[error(
        "the IPC service name needs {needed} bytes, and the limit is {MAX_SERVICE_NAME_LENGTH}"
    )]
    TooLong {
        /// Length of that name, in bytes.
        needed: usize,
    },
}

/// Operator name that replaces the TCP port in a server key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceName(String);

impl FromStr for InstanceName {
    type Err = NameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let valid = !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
        if valid {
            Ok(Self(name.to_owned()))
        } else {
            Err(NameError::InvalidInstanceName(name.to_owned()))
        }
    }
}

/// The part of a server key that tells two servers with one cluster name
/// and one replica id apart on a host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Instance {
    /// The TCP port of the server. [`Instance::new`] picks it when the
    /// operator sets no name.
    Port(u16),
    /// A name that the operator sets. A server whose TCP port the OS picks
    /// needs one.
    Name(InstanceName),
}

impl Instance {
    /// An empty `name` selects the TCP port.
    ///
    /// # Errors
    ///
    /// Returns an error if `name` holds a character outside the allowed set.
    pub fn new(name: &str, port: u16) -> Result<Self, NameError> {
        if name.is_empty() {
            Ok(Self::Port(port))
        } else {
            name.parse().map(Self::Name)
        }
    }
}

impl Display for Instance {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Port(port) => write!(f, "{port}"),
            Self::Name(name) => f.write_str(&name.0),
        }
    }
}

/// `<cluster name>/<replica id>/<instance>`: the key of one server on a host.
///
/// A client builds the same key from the roster and from the endpoint that
/// it dialed, so both sides agree on the service names without a lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerKey(String);

impl ServerKey {
    /// # Errors
    ///
    /// Returns an error if the cluster name is empty, or if the longest
    /// service name of this key exceeds the iceoryx2 limit.
    pub fn new(cluster_name: &str, replica_id: u8, instance: &Instance) -> Result<Self, NameError> {
        if cluster_name.is_empty() {
            return Err(NameError::EmptyClusterName);
        }
        let key = format!("{cluster_name}/{replica_id}/{instance}");
        let needed = key.len() + LONGEST_SUFFIX_LENGTH;
        if needed > MAX_SERVICE_NAME_LENGTH {
            return Err(NameError::TooLong { needed });
        }
        Ok(Self(key))
    }

    /// Request-response service of the handshake, served by shard 0.
    #[must_use]
    pub fn connect(&self) -> String {
        format!("{}/connect", self.0)
    }

    /// Event service that wakes shard 0 for a handshake request.
    #[must_use]
    pub fn connect_wake(&self) -> String {
        format!("{}/connect/wake", self.0)
    }

    /// Event service that wakes one shard for all its connections. `boot`
    /// is in the name, so each server start makes new services.
    #[must_use]
    pub fn shard_wake(&self, boot: u64, shard: u16) -> String {
        format!("{}/{boot:016x}/wake/{shard}", self.0)
    }
}

impl Display for ServerKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Names of the three services of one connection. `nonce` is a random
/// value that the client makes for each upgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionNames {
    nonce: u128,
}

impl ConnectionNames {
    /// The names of the connection that `nonce` identifies.
    #[must_use]
    pub const fn new(nonce: u128) -> Self {
        Self { nonce }
    }

    /// The nonce of the connection. The connect request carries it to the
    /// server.
    #[must_use]
    pub const fn nonce(&self) -> u128 {
        self.nonce
    }

    /// Event service that wakes the client.
    #[must_use]
    pub fn wake(&self) -> String {
        format!("c/{:032x}/wake", self.nonce)
    }

    /// Chunks from the client to the server.
    #[must_use]
    pub fn up(&self) -> String {
        format!("c/{:032x}/up", self.nonce)
    }

    /// Chunks from the server to the client.
    #[must_use]
    pub fn down(&self) -> String {
        format!("c/{:032x}/down", self.nonce)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server_key(cluster_name: &str, instance: &Instance) -> Result<ServerKey, NameError> {
        ServerKey::new(cluster_name, 3, instance)
    }

    #[test]
    fn server_key_uses_the_port_without_a_name() {
        let instance = Instance::new("", 8090).unwrap();
        let key = server_key("prod", &instance).unwrap();

        assert_eq!(key.to_string(), "prod/3/8090");
        assert_eq!(key.connect(), "prod/3/8090/connect");
        assert_eq!(key.connect_wake(), "prod/3/8090/connect/wake");
    }

    #[test]
    fn name_replaces_only_the_port() {
        let instance = Instance::new("blue_1-a", 8090).unwrap();

        assert_eq!(
            server_key("prod", &instance).unwrap().to_string(),
            "prod/3/blue_1-a"
        );
    }

    #[test]
    fn name_rejects_other_characters() {
        for name in ["a/b", "a b", "ä", "a.b", "a&b", "a=b"] {
            assert_eq!(
                Instance::new(name, 1),
                Err(NameError::InvalidInstanceName(name.to_owned()))
            );
        }
    }

    #[test]
    fn empty_cluster_name_is_rejected() {
        assert_eq!(
            server_key("", &Instance::Port(1)),
            Err(NameError::EmptyClusterName)
        );
    }

    #[test]
    fn longest_derived_name_fits_exactly_at_the_limit() {
        let instance = Instance::Port(u16::MAX);
        // "<cluster>/3/65535" plus the longest suffix
        let fits = "c".repeat(MAX_SERVICE_NAME_LENGTH - LONGEST_SUFFIX_LENGTH - "/3/65535".len());
        let key = server_key(&fits, &instance).unwrap();

        assert_eq!(
            key.shard_wake(u64::MAX, u16::MAX).len(),
            MAX_SERVICE_NAME_LENGTH
        );
        assert!(key.connect_wake().len() <= MAX_SERVICE_NAME_LENGTH);

        let too_long = format!("{fits}c");
        assert_eq!(
            server_key(&too_long, &instance),
            Err(NameError::TooLong {
                needed: MAX_SERVICE_NAME_LENGTH + 1
            })
        );
    }

    #[test]
    fn shard_wake_has_a_fixed_width_boot_part() {
        let key = server_key("prod", &Instance::Port(1)).unwrap();

        assert_eq!(
            key.shard_wake(0xab, 12),
            "prod/3/1/00000000000000ab/wake/12"
        );
    }

    #[test]
    fn connection_names_share_the_nonce() {
        let names = ConnectionNames::new(0x1f);

        assert_eq!(names.nonce(), 0x1f);
        assert_eq!(names.wake(), "c/0000000000000000000000000000001f/wake");
        assert_eq!(names.up(), "c/0000000000000000000000000000001f/up");
        assert_eq!(names.down(), "c/0000000000000000000000000000001f/down");
    }
}
