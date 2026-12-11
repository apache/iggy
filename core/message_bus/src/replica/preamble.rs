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

//! Placement preamble of a replica link.
//!
//! The owner shard of the dialer writes these bytes on the raw socket,
//! before TLS and before the hello. Shard 0 of the acceptor reads exactly
//! them, so the owner shard it delegates to still finds the TLS
//! `ClientHello` (or the plaintext hello) first in the stream. No TLS
//! session ever moves between shards.
//!
//! The bytes are not authenticated. They only pick a shard; the hello that
//! follows names the same peer and link, and the owner shard refuses a
//! mismatch.
//!
//! Version 2 opens a join link, which shard 0 of the seed serves itself. An
//! older build refuses it as [`PreambleError::BadVersion`].

use crate::replica::directory::PeerDirectory;
use compio::BufResult;
use compio::buf::{IntoInner, IoBuf};
use compio::io::{AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use std::io;
use std::time::Duration;
use thiserror::Error;

/// Length of every preamble, in bytes.
pub const PREAMBLE_LEN: usize = 8;
const PREAMBLE_MAGIC: u32 = u32::from_le_bytes(*b"IGRL");
const PREAMBLE_VERSION: u8 = 1;
const JOIN_PREAMBLE_VERSION: u8 = 2;

/// Preamble of a join link: version 2 with the dialer and link bytes zero.
pub const JOIN_PREAMBLE: [u8; PREAMBLE_LEN] = {
    let [m0, m1, m2, m3] = PREAMBLE_MAGIC.to_le_bytes();
    [m0, m1, m2, m3, JOIN_PREAMBLE_VERSION, 0, 0, 0]
};

/// Wire layout, little-endian like the rest of the wire format:
/// magic `u32`, version `u8`, dialer replica id `u8`, link index `u16`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Preamble {
    /// Replica id of the dialer, lower than the acceptor's.
    pub dialer: u8,
    /// Index of the link the connection carries.
    pub link: u16,
}

/// What an accepted socket opens: a static replica link or a join link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundPreamble {
    /// A replica link of a roster or directory peer.
    Link(Preamble),
    /// A join link, which shard 0 serves itself.
    Join,
}

/// Why an acceptor closed a connection before delegating it.
#[derive(Debug, Error)]
pub enum PreambleError {
    /// Shard 0 has no handshake context yet, so it cannot place a link.
    #[error("replica handshake context not installed on shard 0")]
    NoHandshakeContext,
    /// Reading the preamble bytes failed.
    #[error("preamble read failed: {0}")]
    Read(#[source] io::Error),
    /// The preamble did not arrive within the given time.
    #[error("no preamble within {0:?}")]
    TimedOut(Duration),
    /// The first four bytes are not the preamble magic.
    #[error("not a replica link preamble (magic {0:#010x}), likely a peer on an older build")]
    BadMagic(u32),
    /// The version byte is neither 1 nor, on the join path, 2.
    #[error("unsupported preamble version {0}")]
    BadVersion(u8),
    /// A version 2 preamble with nonzero dialer or link bytes.
    #[error("join preamble contains nonzero dialer or link bytes")]
    InvalidJoinPreamble,
    /// The dialer id is not lower than this node's, or is not a known peer.
    #[error(
        "dialer {dialer} is not a lower replica id of this {replica_count}-node cluster \
         (own id {self_id})"
    )]
    UnknownDialer {
        /// Dialer id the preamble names.
        dialer: u8,
        /// Replica id of this node.
        self_id: u8,
        /// Upper bound of the admitted dialer ids.
        replica_count: u8,
    },
    /// The link index is at or above the link count of this node.
    #[error("link {link} out of range, this node runs {links} links per peer")]
    LinkOutOfRange {
        /// Link index the preamble names.
        link: u16,
        /// Links per peer of this node.
        links: u16,
    },
}

impl Preamble {
    /// The version 1 bytes the owner shard of the dialer writes.
    #[must_use]
    pub fn encode(self) -> [u8; PREAMBLE_LEN] {
        let mut bytes = [0u8; PREAMBLE_LEN];
        bytes[..4].copy_from_slice(&PREAMBLE_MAGIC.to_le_bytes());
        bytes[4] = PREAMBLE_VERSION;
        bytes[5] = self.dialer;
        bytes[6..].copy_from_slice(&self.link.to_le_bytes());
        bytes
    }

    /// Decode `bytes` for the acceptor `self_id` of a `replica_count`-node
    /// cluster with `links` links per peer. Only a lower id dials.
    ///
    /// # Errors
    ///
    /// Refuses another magic or version, a dialer that is not a lower
    /// replica id, and a link at or above `links`.
    pub const fn admit(
        bytes: [u8; PREAMBLE_LEN],
        self_id: u8,
        replica_count: u8,
        links: u16,
    ) -> Result<Self, PreambleError> {
        let magic = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        if magic != PREAMBLE_MAGIC {
            return Err(PreambleError::BadMagic(magic));
        }
        if bytes[4] != PREAMBLE_VERSION {
            return Err(PreambleError::BadVersion(bytes[4]));
        }
        let dialer = bytes[5];
        if dialer >= self_id || dialer >= replica_count {
            return Err(PreambleError::UnknownDialer {
                dialer,
                self_id,
                replica_count,
            });
        }
        let link = u16::from_le_bytes([bytes[6], bytes[7]]);
        if link >= links {
            return Err(PreambleError::LinkOutOfRange { link, links });
        }
        Ok(Self { dialer, link })
    }
}

impl InboundPreamble {
    /// Classify `bytes` for the acceptor `self_id`. A join link has no dialer
    /// id yet. Version 1 goes through [`Preamble::admit`], which also admits a
    /// lower `directory` peer outside the roster.
    pub(crate) fn read(
        bytes: [u8; PREAMBLE_LEN],
        self_id: u8,
        replica_count: u8,
        links: u16,
        directory: &PeerDirectory,
    ) -> Result<Self, PreambleError> {
        let magic = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        if magic == PREAMBLE_MAGIC && bytes[4] == JOIN_PREAMBLE_VERSION {
            return if bytes == JOIN_PREAMBLE {
                Ok(Self::Join)
            } else {
                Err(PreambleError::InvalidJoinPreamble)
            };
        }
        let dialer = bytes[5];
        // Outside the roster only the lower-id rule bounds the dialer.
        let bound =
            if (replica_count..self_id).contains(&dialer) && directory.peer(dialer).is_some() {
                self_id
            } else {
                replica_count
            };
        Preamble::admit(bytes, self_id, bound, links).map(Self::Link)
    }
}

/// Write `preamble` on the raw socket of a dialed link.
///
/// # Errors
///
/// Returns the socket error.
pub async fn write_preamble(stream: &mut TcpStream, preamble: Preamble) -> io::Result<()> {
    stream.write_all(preamble.encode().to_vec()).await.0
}

/// Read exactly [`PREAMBLE_LEN`] bytes from an accepted socket.
///
/// The read buffer holds exactly that many bytes, so no byte of the TLS
/// `ClientHello` or of the hello leaves the kernel buffer here, and no read
/// stays in flight on the socket once this returns.
///
/// # Errors
///
/// Returns [`PreambleError::TimedOut`] past `timeout` and
/// [`PreambleError::Read`] on a socket error or an early EOF.
pub async fn read_preamble(
    stream: &mut TcpStream,
    timeout: Duration,
) -> Result<[u8; PREAMBLE_LEN], PreambleError> {
    let buf = Vec::<u8>::with_capacity(PREAMBLE_LEN).slice(..PREAMBLE_LEN);
    let BufResult(result, buf) = compio::time::timeout(timeout, stream.read_exact(buf))
        .await
        .map_err(|_| PreambleError::TimedOut(timeout))?;
    result.map_err(PreambleError::Read)?;
    let mut bytes = [0u8; PREAMBLE_LEN];
    bytes.copy_from_slice(&buf.into_inner());
    Ok(bytes)
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]
mod tests {
    use super::*;
    use crate::replica::directory::DirectoryPeer;
    use iggy_common::StorageIncarnation;
    use std::net::SocketAddr;

    const SELF_ID: u8 = 2;
    const REPLICAS: u8 = 3;
    const LINKS: u16 = 4;

    #[test]
    fn preamble_round_trips() {
        let preamble = Preamble { dialer: 1, link: 3 };
        assert_eq!(
            Preamble::admit(preamble.encode(), SELF_ID, REPLICAS, LINKS).unwrap(),
            preamble
        );
    }

    #[test]
    fn preamble_is_little_endian() {
        let bytes = Preamble {
            dialer: 7,
            link: 0x0102,
        }
        .encode();
        assert_eq!(bytes, [b'I', b'G', b'R', b'L', 1, 7, 0x02, 0x01]);
    }

    #[test]
    fn acceptor_refuses_a_foreign_magic_or_version() {
        let mut bytes = Preamble { dialer: 0, link: 0 }.encode();
        bytes[0] = 0x16; // a TLS record type: a dialer that sent no preamble
        assert!(matches!(
            Preamble::admit(bytes, SELF_ID, REPLICAS, LINKS),
            Err(PreambleError::BadMagic(_))
        ));
        let mut bytes = Preamble { dialer: 0, link: 0 }.encode();
        bytes[4] = 2;
        assert!(matches!(
            Preamble::admit(bytes, SELF_ID, REPLICAS, LINKS),
            Err(PreambleError::BadVersion(2))
        ));
    }

    #[test]
    fn acceptor_refuses_a_dialer_that_is_not_a_lower_id() {
        for dialer in [SELF_ID, SELF_ID + 1, u8::MAX] {
            let bytes = Preamble { dialer, link: 0 }.encode();
            assert!(
                matches!(
                    Preamble::admit(bytes, SELF_ID, REPLICAS, LINKS),
                    Err(PreambleError::UnknownDialer { .. })
                ),
                "dialer {dialer}"
            );
        }
    }

    #[test]
    fn given_join_preamble_when_encoding_should_write_version_two_and_zero_placement() {
        assert_eq!(JOIN_PREAMBLE, [b'I', b'G', b'R', b'L', 2, 0, 0, 0]);
    }

    #[test]
    fn given_join_preamble_when_reading_should_require_zero_placement() {
        let directory = PeerDirectory::default();
        assert_eq!(
            read(JOIN_PREAMBLE, 0, &directory).unwrap(),
            InboundPreamble::Join
        );
        for offset in 5..PREAMBLE_LEN {
            let mut bytes = JOIN_PREAMBLE;
            bytes[offset] = 1;
            assert!(matches!(
                read(bytes, 0, &directory),
                Err(PreambleError::InvalidJoinPreamble)
            ));
        }
    }

    #[test]
    fn given_static_preamble_when_reading_should_apply_every_version_one_rule() {
        let empty = PeerDirectory::default();
        let preamble = Preamble { dialer: 1, link: 3 };
        let placed = read(preamble.encode(), SELF_ID, &empty);
        assert_eq!(placed.unwrap(), InboundPreamble::Link(preamble));
        let mut higher = preamble.encode();
        higher[5] = SELF_ID;
        assert!(matches!(
            read(higher, SELF_ID, &empty),
            Err(PreambleError::UnknownDialer { .. })
        ));
        let mut foreign = preamble.encode();
        foreign[4] = 3;
        assert!(matches!(
            read(foreign, SELF_ID, &empty),
            Err(PreambleError::BadVersion(3))
        ));
        foreign[0] = 0x16;
        assert!(matches!(
            read(foreign, SELF_ID, &empty),
            Err(PreambleError::BadMagic(_))
        ));
    }

    #[test]
    fn given_directory_peer_when_reading_should_admit_it_below_self_only() {
        const LEARNER_ID: u8 = 6;
        let directory = PeerDirectory::default();
        directory.replace([5, 7].map(|slot| DirectoryPeer {
            certificate: None,
            slot,
            endpoint: SocketAddr::from(([127, 0, 0, 1], 1)).try_into().unwrap(),
            storage_incarnation: StorageIncarnation::from(7),
        }));
        let lower = Preamble { dialer: 5, link: 1 };
        let placed = read(lower.encode(), LEARNER_ID, &directory);
        assert_eq!(placed.unwrap(), InboundPreamble::Link(lower));
        for dialer in [4, 7] {
            let mut bytes = lower.encode();
            bytes[5] = dialer;
            let placed = read(bytes, LEARNER_ID, &directory);
            assert!(
                matches!(placed, Err(PreambleError::UnknownDialer { .. })),
                "dialer {dialer}"
            );
        }
        let mut out_of_range = lower.encode();
        out_of_range[6..].copy_from_slice(&LINKS.to_le_bytes());
        assert!(matches!(
            read(out_of_range, LEARNER_ID, &directory),
            Err(PreambleError::LinkOutOfRange { .. })
        ));
    }

    #[test]
    fn acceptor_refuses_a_link_out_of_range() {
        let bytes = Preamble {
            dialer: 0,
            link: LINKS,
        }
        .encode();
        assert!(matches!(
            Preamble::admit(bytes, SELF_ID, REPLICAS, LINKS),
            Err(PreambleError::LinkOutOfRange { link: LINKS, .. })
        ));
    }

    fn read(
        bytes: [u8; PREAMBLE_LEN],
        self_id: u8,
        directory: &PeerDirectory,
    ) -> Result<InboundPreamble, PreambleError> {
        InboundPreamble::read(bytes, self_id, REPLICAS, LINKS, directory)
    }
}
