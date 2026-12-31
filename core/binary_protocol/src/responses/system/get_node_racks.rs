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
use crate::codec::{WireDecode, WireEncode, read_u8};
use crate::primitives::cluster::{CLUSTER_NODE_SLOTS, check_node_id};
use crate::primitives::identifier::WireName;
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// `GetNodeRacks` response: the rack of each node that has one, in node id
/// order. A client that names its own rack reads and sends inside it.
///
/// Wire format:
/// ```text
/// [count:1] count x [node_id:1][rack_len:1][rack]
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NodeRacksResponse {
    /// The nodes with a rack, in ascending node id order, each once.
    pub racks: Vec<NodeRackResponse>,
}

/// One node and its rack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRackResponse {
    /// Node id, below [`CLUSTER_NODE_SLOTS`].
    pub node_id: u8,
    /// Rack of the node.
    pub rack: WireName,
}

impl WireEncode for NodeRacksResponse {
    fn encoded_size(&self) -> usize {
        1 + self
            .racks
            .iter()
            .map(|entry| 1 + entry.rack.encoded_size())
            .sum::<usize>()
    }

    fn encode(&self, buf: &mut BytesMut) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "decode refuses more than CLUSTER_NODE_SLOTS entries, and the server has no \
                      more nodes"
        )]
        buf.put_u8(self.racks.len() as u8);
        for entry in &self.racks {
            buf.put_u8(entry.node_id);
            entry.rack.encode(buf);
        }
    }
}

impl WireDecode for NodeRacksResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let count = read_u8(buf, 0)?;
        if count > CLUSTER_NODE_SLOTS {
            return Err(WireError::Validation(Cow::Owned(format!(
                "{count} node racks, more than the {CLUSTER_NODE_SLOTS} node slots"
            ))));
        }
        let mut racks = Vec::with_capacity(usize::from(count));
        let mut position = 1;
        for _ in 0..count {
            let node_id = check_node_id(read_u8(buf, position)?, position)?;
            if racks
                .last()
                .is_some_and(|last: &NodeRackResponse| last.node_id >= node_id)
            {
                return Err(WireError::Validation(Cow::Owned(format!(
                    "node id {node_id} at offset {position} is not above the one before it"
                ))));
            }
            let (rack, consumed) = WireName::decode(buf.get(position + 1..).unwrap_or_default())?;
            racks.push(NodeRackResponse { node_id, rack });
            position += 1 + consumed;
        }
        Ok((Self { racks }, position))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rack(node_id: u8, name: &str) -> NodeRackResponse {
        NodeRackResponse {
            node_id,
            rack: WireName::new(name).unwrap(),
        }
    }

    #[test]
    fn given_racks_when_encoded_should_decode_the_same_racks() {
        let response = NodeRacksResponse {
            racks: vec![rack(0, "zone-a"), rack(2, "zone-b")],
        };
        let bytes = response.to_bytes();
        assert_eq!(bytes.len(), response.encoded_size());
        let (decoded, consumed) = NodeRacksResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, response);
    }

    #[test]
    fn given_no_racks_when_encoded_should_be_one_zero_byte() {
        let bytes = NodeRacksResponse::default().to_bytes();
        assert_eq!(&bytes[..], &[0]);
        assert_eq!(
            NodeRacksResponse::decode(&bytes).unwrap().0,
            NodeRacksResponse::default()
        );
    }

    #[test]
    fn given_node_ids_out_of_order_when_decoded_should_refuse() {
        let bytes = NodeRacksResponse {
            racks: vec![rack(2, "zone-b"), rack(1, "zone-a")],
        }
        .to_bytes();
        assert!(NodeRacksResponse::decode(&bytes).is_err());
    }

    #[test]
    fn given_a_node_id_past_the_slots_when_decoded_should_refuse() {
        let bytes = NodeRacksResponse {
            racks: vec![rack(CLUSTER_NODE_SLOTS, "zone-a")],
        }
        .to_bytes();
        assert!(NodeRacksResponse::decode(&bytes).is_err());
    }

    #[test]
    fn given_a_cut_reply_when_decoded_should_refuse() {
        let bytes = NodeRacksResponse {
            racks: vec![rack(1, "zone-a")],
        }
        .to_bytes();
        assert!(NodeRacksResponse::decode(&bytes[..bytes.len() - 1]).is_err());
    }
}
