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
use crate::codec::{WireDecode, WireEncode};
use crate::primitives::page::{WirePageQuery, decode_trailing_page};
use bytes::BytesMut;

/// `GetClusterMembers` request: one page of the cluster's nodes in node id
/// order.
///
/// Wire format: `[page]`
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GetClusterMembersRequest {
    /// Page block in node id order. The server refuses a creation order, a name filter and a
    /// creation cursor.
    pub page: WirePageQuery,
}

impl WireEncode for GetClusterMembersRequest {
    fn encoded_size(&self) -> usize {
        self.page.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.page.encode(buf);
    }
}

impl WireDecode for GetClusterMembersRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (page, consumed) = decode_trailing_page(buf, 0)?;
        Ok((Self { page }, consumed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::page::WirePageCursor;

    #[test]
    fn given_a_first_page_when_encoding_should_pin_the_bytes() {
        let request = GetClusterMembersRequest::default();
        assert_eq!(&request.to_bytes()[..], &[0, 0, 100, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn given_a_cursor_when_round_tripping_should_keep_it() {
        let request = GetClusterMembersRequest {
            page: WirePageQuery {
                limit: 2,
                cursor: Some(WirePageCursor::Id(3)),
                ..WirePageQuery::default()
            },
        };
        let bytes = request.to_bytes();
        assert_eq!(bytes.len(), request.encoded_size());
        assert_eq!(
            GetClusterMembersRequest::decode(&bytes).unwrap(),
            (request, bytes.len())
        );
    }

    #[test]
    fn given_a_truncated_or_padded_request_when_decoding_should_refuse() {
        let mut bytes = GetClusterMembersRequest::default().to_bytes().to_vec();
        for length in 0..bytes.len() {
            assert!(GetClusterMembersRequest::decode(&bytes[..length]).is_err());
        }
        bytes.push(0);
        assert!(GetClusterMembersRequest::decode(&bytes).is_err());
    }
}
