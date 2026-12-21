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

use crate::WireError;
use crate::codec::{WireDecode, WireEncode, read_str, read_u8, read_u16_le, read_u32_le};
use crate::version::{ROUTES_BY_EPOCH, SUPERVISED_MIGRATION_PROTOCOL};
use bytes::{BufMut, Bytes, BytesMut};

/// Node status `Healthy`, which every node reported before observed status.
const STATUS_HEALTHY: u8 = 0;
/// Node status `Unknown`, which clients before observed status cannot decode.
const STATUS_UNKNOWN: u8 = 5;

/// `GetClusterMetadata` response: cluster name and list of nodes.
///
/// Wire format:
/// ```text
/// [name_len:4 LE][name:N][nodes_count:4 LE][ClusterNodeResponse]*
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterMetadataResponse {
    /// Cluster name from the configuration.
    pub name: String,
    /// The configured roster, or the single node itself when clustering is off.
    pub nodes: Vec<ClusterNodeResponse>,
}

impl ClusterMetadataResponse {
    /// Encode for the negotiated protocol, reporting an unknown node as healthy to older clients.
    #[must_use]
    pub fn to_bytes_for_protocol(&self, version: u32) -> Bytes {
        let supports_unknown = version & !ROUTES_BY_EPOCH >= SUPERVISED_MIGRATION_PROTOCOL;
        let mut buf = BytesMut::with_capacity(self.encoded_size());
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the server fills `name` and `nodes` from the cluster configuration, and a \
                      decoded response came with u32 lengths"
        )]
        {
            buf.put_u32_le(self.name.len() as u32);
            buf.put_slice(self.name.as_bytes());
            buf.put_u32_le(self.nodes.len() as u32);
        }
        for node in &self.nodes {
            let status = if !supports_unknown && node.status == STATUS_UNKNOWN {
                STATUS_HEALTHY
            } else {
                node.status
            };
            node.encode_with_status(status, &mut buf);
        }
        buf.freeze()
    }
}

/// A single node within the cluster metadata.
///
/// Wire format:
/// ```text
/// [replica_id:1][name_len:4 LE][name:N][ip_len:4 LE][ip:N]
/// [tcp:2 LE][quic:2 LE][http:2 LE][websocket:2 LE]
/// [role:1][status:1]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterNodeResponse {
    /// The node's configured VSR replica id. Clients key nodes by it: the
    /// position in the node list is not an id.
    pub replica_id: u8,
    /// Node name from the configuration.
    pub name: String,
    /// Address of the node for the requesting client, picked by the network of the client.
    pub ip: String,
    /// Port of the TCP transport, 0 when the node does not serve it.
    pub tcp_port: u16,
    /// Port of the QUIC transport, 0 when the node does not serve it.
    pub quic_port: u16,
    /// Port of the HTTP transport, 0 when the node does not serve it.
    pub http_port: u16,
    /// Port of the WebSocket transport, 0 when the node does not serve it.
    pub websocket_port: u16,
    /// Role code: 0 leader, the metadata primary, 1 follower.
    pub role: u8,
    /// Status code: 0 healthy, 1 starting, 2 stopping, 3 unreachable, 4 maintenance, 5 unknown.
    pub status: u8,
}

// replica_id + name_len + ip_len + ports + role + status
const NODE_FIXED_SIZE: usize = 1 + 4 + 4 + 8 + 1 + 1;

impl ClusterNodeResponse {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the server fills `name` and `ip` from the node configuration, a few dozen \
                  bytes, and a decoded node came with u32 lengths"
    )]
    fn encode_with_status(&self, status: u8, buf: &mut BytesMut) {
        buf.put_u8(self.replica_id);
        buf.put_u32_le(self.name.len() as u32);
        buf.put_slice(self.name.as_bytes());
        buf.put_u32_le(self.ip.len() as u32);
        buf.put_slice(self.ip.as_bytes());
        buf.put_u16_le(self.tcp_port);
        buf.put_u16_le(self.quic_port);
        buf.put_u16_le(self.http_port);
        buf.put_u16_le(self.websocket_port);
        buf.put_u8(self.role);
        buf.put_u8(status);
    }
}

impl WireEncode for ClusterNodeResponse {
    fn encoded_size(&self) -> usize {
        NODE_FIXED_SIZE + self.name.len() + self.ip.len()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.encode_with_status(self.status, buf);
    }
}

impl WireDecode for ClusterNodeResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let replica_id = read_u8(buf, 0)?;
        let pos = 1;

        let name_len = read_u32_le(buf, pos)? as usize;
        let name = read_str(buf, pos + 4, name_len)?;
        let pos = pos + 4 + name_len;

        let ip_len = read_u32_le(buf, pos)? as usize;
        let ip = read_str(buf, pos + 4, ip_len)?;
        let pos = pos + 4 + ip_len;

        let tcp_port = read_u16_le(buf, pos)?;
        let quic_port = read_u16_le(buf, pos + 2)?;
        let http_port = read_u16_le(buf, pos + 4)?;
        let websocket_port = read_u16_le(buf, pos + 6)?;
        let role = read_u8(buf, pos + 8)?;
        let status = read_u8(buf, pos + 9)?;

        Ok((
            Self {
                replica_id,
                name,
                ip,
                tcp_port,
                quic_port,
                http_port,
                websocket_port,
                role,
                status,
            },
            pos + 10,
        ))
    }
}

impl WireEncode for ClusterMetadataResponse {
    fn encoded_size(&self) -> usize {
        4 + self.name.len()
            + 4
            + self
                .nodes
                .iter()
                .map(WireEncode::encoded_size)
                .sum::<usize>()
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "the server fills the name from its configuration and lists one node per \
                  configured replica, and a decoded reply came with a u32 length and count"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.name.len() as u32);
        buf.put_slice(self.name.as_bytes());
        buf.put_u32_le(self.nodes.len() as u32);
        for node in &self.nodes {
            node.encode(buf);
        }
    }
}

impl WireDecode for ClusterMetadataResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let name_len = read_u32_le(buf, 0)? as usize;
        let name = read_str(buf, 4, name_len)?;
        let mut pos = 4 + name_len;

        let nodes_count = read_u32_le(buf, pos)? as usize;
        pos += 4;

        let remaining = buf.len().saturating_sub(pos);
        let mut nodes = Vec::with_capacity(crate::codec::bounded_capacity(
            nodes_count,
            remaining,
            NODE_FIXED_SIZE,
        ));
        for _ in 0..nodes_count {
            let (node, consumed) = ClusterNodeResponse::decode(&buf[pos..])?;
            pos += consumed;
            nodes.push(node);
        }

        Ok((Self { name, nodes }, pos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version::MIGRATION_PROTOCOL;

    fn sample_node(replica_id: u8, name: &str, ip: &str) -> ClusterNodeResponse {
        ClusterNodeResponse {
            replica_id,
            name: name.to_string(),
            ip: ip.to_string(),
            tcp_port: 8090,
            quic_port: 8091,
            http_port: 3000,
            websocket_port: 3001,
            role: 1,
            status: 1,
        }
    }

    #[test]
    fn given_an_unknown_node_when_encoding_for_a_client_before_observed_status_should_report_healthy()
     {
        let mut unknown = sample_node(2, "node-2", "10.0.0.2");
        unknown.status = STATUS_UNKNOWN;
        let mut unreachable = sample_node(3, "node-3", "10.0.0.3");
        unreachable.status = 3;
        let response = ClusterMetadataResponse {
            name: "cluster".to_string(),
            nodes: vec![unknown.clone(), unreachable.clone()],
        };

        let (decoded, _) =
            ClusterMetadataResponse::decode(&response.to_bytes_for_protocol(MIGRATION_PROTOCOL))
                .expect("legacy layout decodes");

        unknown.status = STATUS_HEALTHY;
        assert_eq!(
            decoded,
            ClusterMetadataResponse {
                name: "cluster".to_string(),
                nodes: vec![unknown, unreachable],
            }
        );
    }

    #[test]
    fn given_an_unknown_node_when_encoding_for_a_current_client_should_keep_unknown() {
        let mut unknown = sample_node(2, "node-2", "10.0.0.2");
        unknown.status = STATUS_UNKNOWN;
        let response = ClusterMetadataResponse {
            name: "cluster".to_string(),
            nodes: vec![unknown],
        };

        for version in [
            SUPERVISED_MIGRATION_PROTOCOL,
            SUPERVISED_MIGRATION_PROTOCOL | ROUTES_BY_EPOCH,
        ] {
            let (decoded, _) =
                ClusterMetadataResponse::decode(&response.to_bytes_for_protocol(version))
                    .expect("current layout decodes");
            assert_eq!(decoded, response);
        }
    }

    #[test]
    fn node_roundtrip() {
        let node = sample_node(7, "node-1", "192.168.1.1");
        let bytes = node.to_bytes();
        assert_eq!(bytes.len(), node.encoded_size());
        assert_eq!(bytes[0], 7, "a node must start with its replica id");
        let (decoded, consumed) = ClusterNodeResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, node);
    }

    #[test]
    fn truncated_node_returns_error() {
        let bytes = sample_node(2, "n", "1.2.3.4").to_bytes();
        for end in 0..bytes.len() {
            assert!(
                ClusterNodeResponse::decode(&bytes[..end]).is_err(),
                "expected error for node truncation at byte {end}"
            );
        }
    }

    #[test]
    fn roundtrip_no_nodes() {
        let resp = ClusterMetadataResponse {
            name: "test-cluster".to_string(),
            nodes: vec![],
        };
        let bytes = resp.to_bytes();
        let (decoded, consumed) = ClusterMetadataResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, resp);
    }

    #[test]
    fn roundtrip_with_nodes() {
        let resp = ClusterMetadataResponse {
            name: "prod-cluster".to_string(),
            nodes: vec![
                sample_node(0, "node-1", "10.0.0.1"),
                sample_node(1, "node-2", "10.0.0.2"),
                sample_node(2, "node-3", "10.0.0.3"),
            ],
        };
        let bytes = resp.to_bytes();
        let (decoded, consumed) = ClusterMetadataResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, resp);
    }

    #[test]
    fn truncated_returns_error() {
        let resp = ClusterMetadataResponse {
            name: "c".to_string(),
            nodes: vec![sample_node(0, "n", "1.2.3.4")],
        };
        let bytes = resp.to_bytes();
        for i in 0..bytes.len() {
            assert!(
                ClusterMetadataResponse::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }

    #[test]
    fn empty_cluster_name() {
        let resp = ClusterMetadataResponse {
            name: String::new(),
            nodes: vec![],
        };
        let bytes = resp.to_bytes();
        let (decoded, _) = ClusterMetadataResponse::decode(&bytes).unwrap();
        assert_eq!(decoded.name, "");
    }

    #[test]
    fn bogus_node_count_does_not_oom() {
        let mut buf = BytesMut::new();
        buf.put_u32_le(4);
        buf.put_slice(b"test");
        buf.put_u32_le(u32::MAX);
        assert!(ClusterMetadataResponse::decode(&buf).is_err());
    }
}
