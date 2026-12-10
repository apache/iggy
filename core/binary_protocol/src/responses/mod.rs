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

//! Reply bodies of the client commands.
//!
//! Each type encodes and decodes the body that follows the reply header. A command whose reply
//! is empty has a type alias of [`EmptyResponse`].

/// Clients: one client with its consumer groups, and the list of clients.
pub mod clients;
/// Cluster membership: the nodes, one cluster operation, and the result of `ManageCluster`.
pub mod cluster;
/// Consumer groups: one group with its members, and the assignment of a member.
pub mod consumer_groups;
/// Consumer offsets: the stored offset of a consumer or group.
pub mod consumer_offsets;
/// Messages: send confirmations, polled and fetched records, and partition routes.
pub mod messages;
/// The page block that ends the reply of a list command.
pub mod page;
/// Partitions: where a cluster holds the linked shadow of one partition.
pub mod partitions;
/// Personal access tokens: a new token, the list of tokens, and the legacy token login.
pub mod personal_access_tokens;
/// Streams: one stream with its topics.
pub mod streams;
/// System replies: stats, snapshots, cluster metadata, options and metadata changes.
pub mod system;
/// Topics: one topic with its partitions.
pub mod topics;
/// Users: one user with its permissions, and the logins.
pub mod users;

pub use page::PageResponse;

use crate::WireError;
use crate::codec::{WireDecode, WireEncode};
use bytes::BytesMut;

/// Marker type for commands that return an empty response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmptyResponse;

impl WireEncode for EmptyResponse {
    fn encoded_size(&self) -> usize {
        0
    }

    fn encode(&self, _buf: &mut BytesMut) {}
}

impl WireDecode for EmptyResponse {
    fn decode(_buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((Self, 0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_an_empty_response_when_encoding_or_decoding_should_take_no_bytes() {
        assert_eq!(EmptyResponse.encoded_size(), 0);
        assert!(EmptyResponse.to_bytes().is_empty());
        assert_eq!(EmptyResponse::decode(&[]), Ok((EmptyResponse, 0)));
    }
}
