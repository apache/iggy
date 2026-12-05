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

//! Request and reply of the connect service.
//!
//! Both types travel through shared memory as plain bytes, so they have a
//! fixed `#[repr(C)]` layout and hold no pointer.

use crate::name::{ConnectionNames, MAX_SERVICE_NAME_LENGTH, NameError};
use iceoryx2::identifiers::UniqueNodeId;
use iceoryx2::prelude::ZeroCopySend;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Version of the chunk and credit rules. A server answers
/// [`ConnectStatus::VersionMismatch`] to any other value.
pub const IPC_VERSION: u32 = 1;

/// Socket address with a fixed layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ZeroCopySend)]
#[repr(C)]
pub struct PeerAddr {
    /// An IPv4 address is stored in its IPv6-mapped form.
    ip: [u8; 16],
    port: u16,
}

impl From<SocketAddr> for PeerAddr {
    fn from(address: SocketAddr) -> Self {
        let ip = match address.ip() {
            IpAddr::V4(ip) => ip.to_ipv6_mapped(),
            IpAddr::V6(ip) => ip,
        };
        Self {
            ip: ip.octets(),
            port: address.port(),
        }
    }
}

impl From<PeerAddr> for SocketAddr {
    fn from(address: PeerAddr) -> Self {
        let ip = Ipv6Addr::from(address.ip);
        let ip = ip
            .to_ipv4_mapped()
            .map_or(IpAddr::V6(ip), |ip: Ipv4Addr| IpAddr::V4(ip));
        Self::new(ip, address.port)
    }
}

/// First message of an upgrade, from the slot of a replica to shard 0.
#[derive(Debug, Clone, Copy, ZeroCopySend)]
#[repr(C)]
pub struct ConnectRequest {
    /// Random value of this upgrade. It names the services of the connection.
    pub nonce: u128,
    /// Consensus client id of the SDK. Shard 0 refuses an id that its
    /// client table does not hold.
    pub client_id: u128,
    /// iceoryx2 node of the client process. The server watches it to find
    /// a client that stopped without a close.
    pub node_id: UniqueNodeId,
    /// [`IPC_VERSION`] of the client. Shard 0 answers
    /// [`ConnectStatus::VersionMismatch`] if it differs from its own.
    pub ipc_version: u32,
    /// Local address of the TCP link of the slot. The server stores it as
    /// the peer address, so both link types get the same roster answer.
    pub peer_addr: PeerAddr,
    /// Replica that the slot dialed. Shard 0 answers
    /// [`ConnectStatus::WrongServer`] if it differs from its own id.
    pub replica_id: u8,
    cluster_name_len: u8,
    cluster_name: [u8; MAX_SERVICE_NAME_LENGTH],
}

impl ConnectRequest {
    /// # Errors
    ///
    /// Returns an error if the cluster name is longer than a service name.
    /// A server key with such a name does not exist.
    pub fn new(
        names: &ConnectionNames,
        client_id: u128,
        node_id: UniqueNodeId,
        peer_addr: SocketAddr,
        cluster_name: &str,
        replica_id: u8,
    ) -> Result<Self, NameError> {
        let too_long = || NameError::TooLong {
            needed: cluster_name.len(),
        };
        let mut name = [0; MAX_SERVICE_NAME_LENGTH];
        name.get_mut(..cluster_name.len())
            .ok_or_else(too_long)?
            .copy_from_slice(cluster_name.as_bytes());
        let cluster_name_len = u8::try_from(cluster_name.len()).map_err(|_| too_long())?;
        Ok(Self {
            nonce: names.nonce(),
            client_id,
            node_id,
            ipc_version: IPC_VERSION,
            peer_addr: peer_addr.into(),
            replica_id,
            cluster_name_len,
            cluster_name: name,
        })
    }

    /// Returns `None` if the bytes are not UTF-8.
    #[must_use]
    pub fn cluster_name(&self) -> Option<&str> {
        let name = self
            .cluster_name
            .get(..usize::from(self.cluster_name_len))?;
        std::str::from_utf8(name).ok()
    }
}

/// Result of a connect request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ConnectStatus {
    /// The target shard accepts the connection, and the reply carries its
    /// values.
    Ok = 0,
    /// Another cluster name, another replica id, or an unknown client id.
    WrongServer = 1,
    /// The server does not support `ipc_version` of the request.
    VersionMismatch = 2,
    /// No permit, a full shard, a full shard queue, or no memory for the
    /// pool. The client can try again later.
    Busy = 3,
    /// The server cannot create the connection for a reason that
    /// [`Self::Busy`] does not cover.
    Failed = 4,
}

impl TryFrom<u8> for ConnectStatus {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Ok),
            1 => Ok(Self::WrongServer),
            2 => Ok(Self::VersionMismatch),
            3 => Ok(Self::Busy),
            4 => Ok(Self::Failed),
            other => Err(other),
        }
    }
}

/// Answer of shard 0. All fields except `status` and `node_id` are zero
/// unless the status is [`ConnectStatus::Ok`].
/// [`ConnectReply::accepted_values`] reads them.
#[derive(Debug, Clone, Copy, ZeroCopySend)]
#[repr(C)]
pub struct ConnectReply {
    /// Boot nonce of the server. It names the wake service of the shard.
    boot: u64,
    /// iceoryx2 node of the shard that owns the connection. The client
    /// watches it to find a server that stopped without a close.
    pub node_id: UniqueNodeId,
    /// Largest payload of one chunk, in bytes.
    chunk: u32,
    /// Credit window, in chunks.
    window: u32,
    /// Samples of the `down` service that the client can hold at one time.
    borrow: u32,
    /// Event id of the connection on the wake service of the shard.
    slot: u32,
    /// Shard that owns the connection. With `boot`, it names the wake
    /// service of that shard.
    shard: u16,
    status: u8,
}

/// Values of an accepted connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Accepted {
    /// Boot nonce of the server. It names the wake service of the shard.
    pub boot: u64,
    /// Shard that owns the connection.
    pub shard: u16,
    /// Event id of the connection on the wake service of the shard.
    pub slot: u32,
    /// Largest payload of one chunk, in bytes.
    pub chunk: u32,
    /// Credit window, in chunks.
    pub window: u32,
    /// Samples of the `down` service that the client can hold at one time.
    pub borrow: u32,
}

impl ConnectReply {
    /// A reply with [`ConnectStatus::Ok`]. `node_id` is the iceoryx2 node
    /// of the shard that owns the connection.
    #[must_use]
    pub const fn accepted(node_id: UniqueNodeId, accepted: Accepted) -> Self {
        Self {
            boot: accepted.boot,
            node_id,
            chunk: accepted.chunk,
            window: accepted.window,
            borrow: accepted.borrow,
            slot: accepted.slot,
            shard: accepted.shard,
            status: ConnectStatus::Ok as u8,
        }
    }

    /// A reply with a status other than [`ConnectStatus::Ok`].
    #[must_use]
    pub const fn refused(node_id: UniqueNodeId, status: ConnectStatus) -> Self {
        Self {
            boot: 0,
            node_id,
            chunk: 0,
            window: 0,
            borrow: 0,
            slot: 0,
            shard: 0,
            status: status as u8,
        }
    }

    /// # Errors
    ///
    /// Returns the raw byte if it names no known status.
    pub fn status(&self) -> Result<ConnectStatus, u8> {
        ConnectStatus::try_from(self.status)
    }

    /// The values of the accepted connection. `None` for every status
    /// other than [`ConnectStatus::Ok`].
    #[must_use]
    pub const fn accepted_values(&self) -> Option<Accepted> {
        if self.status != ConnectStatus::Ok as u8 {
            return None;
        }
        Some(Accepted {
            boot: self.boot,
            shard: self.shard,
            slot: self.slot,
            chunk: self.chunk,
            window: self.window,
            borrow: self.borrow,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::remove_prefix_files;
    use iceoryx2::prelude::{
        Config, FileName, NodeBuilder, SemanticString, SignalHandlingMode, ipc,
    };
    use std::sync::atomic::{AtomicU32, Ordering};

    static NEXT_PREFIX: AtomicU32 = AtomicU32::new(0);

    /// The id of a node that lives only for this call, under a prefix of
    /// its own.
    fn node_id() -> UniqueNodeId {
        let mut config = Config::default();
        let prefix = format!(
            "iggyt_{}_handshake_{}_",
            std::process::id(),
            NEXT_PREFIX.fetch_add(1, Ordering::Relaxed)
        );
        config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
        let node = NodeBuilder::new()
            .config(&config)
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<ipc::Service>()
            .unwrap();
        let id = *node.id();
        drop(node);
        remove_prefix_files(&prefix).unwrap();
        id
    }

    #[test]
    fn peer_addr_round_trips_both_families() {
        for address in ["127.0.0.1:8090", "[::1]:8090", "[2001:db8::7]:1"] {
            let address: SocketAddr = address.parse().unwrap();

            assert_eq!(SocketAddr::from(PeerAddr::from(address)), address);
        }
    }

    #[test]
    fn request_keeps_the_nonce_and_the_cluster_name() {
        let address = "127.0.0.1:8090".parse().unwrap();
        let request =
            ConnectRequest::new(&ConnectionNames::new(1), 2, node_id(), address, "prod-ä", 3)
                .unwrap();

        assert_eq!(request.nonce, 1);
        assert_eq!(request.cluster_name(), Some("prod-ä"));
        assert_eq!(request.ipc_version, IPC_VERSION);
        assert_eq!(SocketAddr::from(request.peer_addr), address);
    }

    #[test]
    fn request_keeps_a_cluster_name_as_long_as_a_service_name() {
        let address = "127.0.0.1:8090".parse().unwrap();
        let name = "c".repeat(MAX_SERVICE_NAME_LENGTH);
        let request =
            ConnectRequest::new(&ConnectionNames::new(1), 2, node_id(), address, &name, 3).unwrap();

        assert_eq!(request.cluster_name(), Some(name.as_str()));
    }

    #[test]
    fn request_rejects_a_name_longer_than_a_service_name() {
        let address = "127.0.0.1:8090".parse().unwrap();
        let name = "c".repeat(MAX_SERVICE_NAME_LENGTH + 1);

        assert_eq!(
            ConnectRequest::new(&ConnectionNames::new(1), 2, node_id(), address, &name, 3)
                .unwrap_err(),
            NameError::TooLong {
                needed: MAX_SERVICE_NAME_LENGTH + 1
            }
        );
    }

    #[test]
    fn only_an_accepted_reply_gives_its_values() {
        let node = node_id();
        let accepted = Accepted {
            boot: 0xB007,
            shard: 3,
            slot: 17,
            chunk: 4096,
            window: 8,
            borrow: 4,
        };

        assert_eq!(
            ConnectReply::accepted(node, accepted).accepted_values(),
            Some(accepted)
        );
        for status in [
            ConnectStatus::WrongServer,
            ConnectStatus::VersionMismatch,
            ConnectStatus::Busy,
            ConnectStatus::Failed,
        ] {
            let reply = ConnectReply::refused(node, status);
            assert_eq!(reply.accepted_values(), None, "{status:?}");
        }
    }

    #[test]
    fn reply_reports_an_unknown_status_byte() {
        let mut reply = ConnectReply::refused(node_id(), ConnectStatus::Busy);
        assert_eq!(reply.status(), Ok(ConnectStatus::Busy));

        reply.status = 200;
        assert_eq!(reply.status(), Err(200));
    }
}
