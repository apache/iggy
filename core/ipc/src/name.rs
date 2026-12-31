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

/// Bytes that the longest derived name adds to a server key. A shard wake
/// name adds at most `/wake/65535`, which is shorter.
const LONGEST_SUFFIX_LENGTH: usize = "/connect/wake".len();

/// A server key that cannot form the service names of a server.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum NameError {
    /// The key is empty, or it holds a byte other than an ASCII letter, a
    /// digit, `/`, `-` or `_`. The variant carries the key.
    #[error("the shared memory key '{0}' must hold only ASCII letters, digits, '/', '-' and '_'")]
    InvalidKey(String),
    /// A service name of the key is longer than
    /// [`MAX_SERVICE_NAME_LENGTH`] bytes.
    #[error(
        "the IPC service name needs {needed} bytes, and the limit is {MAX_SERVICE_NAME_LENGTH}"
    )]
    TooLong {
        /// Length of that name, in bytes.
        needed: usize,
    },
}

/// `<replica id>/<boot>`: the key of one server on a host.
///
/// The server makes it from a random boot value at each start, and sends it
/// to a client over the TCP connection that the client moves. So two servers
/// on a host never share a key, and each start makes new services.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerKey(String);

impl ServerKey {
    /// The key of replica `replica_id` for the boot value `boot`.
    #[must_use]
    pub fn new(replica_id: u8, boot: u64) -> Self {
        Self(format!("{replica_id}/{boot:016x}"))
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

    /// Event service that wakes one shard for all its connections.
    #[must_use]
    pub fn shard_wake(&self, shard: u16) -> String {
        format!("{}/wake/{shard}", self.0)
    }
}

/// A key that a server sent. Any key that forms valid service names passes,
/// so a later server can change the form of its keys.
impl FromStr for ServerKey {
    type Err = NameError;

    fn from_str(key: &str) -> Result<Self, Self::Err> {
        let valid = !key.is_empty()
            && key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_'));
        if !valid {
            return Err(NameError::InvalidKey(key.to_owned()));
        }
        let needed = key.len() + LONGEST_SUFFIX_LENGTH;
        if needed > MAX_SERVICE_NAME_LENGTH {
            return Err(NameError::TooLong { needed });
        }
        Ok(Self(key.to_owned()))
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

    #[test]
    fn server_key_names_the_replica_and_the_boot() {
        let key = ServerKey::new(3, 0xab);

        assert_eq!(key.to_string(), "3/00000000000000ab");
        assert_eq!(key.connect(), "3/00000000000000ab/connect");
        assert_eq!(key.connect_wake(), "3/00000000000000ab/connect/wake");
        assert_eq!(key.shard_wake(12), "3/00000000000000ab/wake/12");
    }

    #[test]
    fn a_key_that_a_server_made_parses_back() {
        for key in [ServerKey::new(0, 0), ServerKey::new(u8::MAX, u64::MAX)] {
            assert_eq!(key.to_string().parse(), Ok(key));
        }
    }

    #[test]
    fn a_key_with_another_byte_is_rejected() {
        for key in ["", "a b", "ä", "a.b", "a\nb", "a=b"] {
            assert_eq!(
                key.parse::<ServerKey>(),
                Err(NameError::InvalidKey(key.to_owned()))
            );
        }
    }

    #[test]
    fn the_longest_key_fits_exactly_at_the_limit() {
        let fits = "k".repeat(MAX_SERVICE_NAME_LENGTH - LONGEST_SUFFIX_LENGTH);
        let key: ServerKey = fits.parse().unwrap();

        assert_eq!(key.connect_wake().len(), MAX_SERVICE_NAME_LENGTH);
        assert!(key.shard_wake(u16::MAX).len() <= MAX_SERVICE_NAME_LENGTH);
        assert_eq!(
            format!("{fits}k").parse::<ServerKey>(),
            Err(NameError::TooLong {
                needed: MAX_SERVICE_NAME_LENGTH + 1
            })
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
