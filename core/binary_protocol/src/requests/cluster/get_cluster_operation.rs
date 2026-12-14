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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u64_le, read_u128_le};
use crate::primitives::page::{WirePageQuery, decode_trailing_page};
use bytes::{BufMut, BytesMut};

const ACTIVE_KIND: u8 = 0;
const OPERATION_KIND: u8 = 1;
const REQUEST_KIND: u8 = 2;

/// Which cluster operation a read names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireClusterOperationSelector {
    /// The operation still in progress, if any.
    Active,
    /// Kind 1: the operation with this id.
    Operation(u64),
    /// The operation a request started, found from any login.
    Request(u128),
}

impl WireEncode for WireClusterOperationSelector {
    fn encoded_size(&self) -> usize {
        match self {
            Self::Active => 1,
            Self::Operation(_) => 1 + 8,
            Self::Request(_) => 1 + 16,
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match *self {
            Self::Active => buf.put_u8(ACTIVE_KIND),
            Self::Operation(operation_id) => {
                buf.put_u8(OPERATION_KIND);
                buf.put_u64_le(operation_id);
            }
            Self::Request(request_id) => {
                buf.put_u8(REQUEST_KIND);
                buf.put_u128_le(request_id);
            }
        }
    }
}

impl WireDecode for WireClusterOperationSelector {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        match read_u8(buf, 0)? {
            ACTIVE_KIND => Ok((Self::Active, 1)),
            OPERATION_KIND => Ok((Self::Operation(read_u64_le(buf, 1)?), 1 + 8)),
            REQUEST_KIND => Ok((Self::Request(read_u128_le(buf, 1)?), 1 + 16)),
            value => Err(WireError::UnknownDiscriminant {
                type_name: "WireClusterOperationSelector",
                value,
                offset: 0,
            }),
        }
    }
}

/// `GetClusterOperation` request: one cluster operation with one page of the
/// group progress observed for it, in namespace order.
///
/// Wire format: `[selector_kind:1][selector][page]`, where the selector is
/// empty for kind 0 (active), an `operation_id:8` for kind 1 and a
/// `request_id:16` for kind 2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetClusterOperationRequest {
    /// Which operation to read.
    pub selector: WireClusterOperationSelector,
    /// Page block over the observed group progress, in namespace order. The server refuses a
    /// creation order, a name filter, a creation cursor and a descending page.
    pub page: WirePageQuery,
}

impl WireEncode for GetClusterOperationRequest {
    fn encoded_size(&self) -> usize {
        self.selector.encoded_size() + self.page.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.selector.encode(buf);
        self.page.encode(buf);
    }
}

impl WireDecode for GetClusterOperationRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (selector, selector_size) = WireClusterOperationSelector::decode(buf)?;
        let (page, consumed) = decode_trailing_page(buf, selector_size)?;
        Ok((Self { selector, page }, consumed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_each_selector_when_encoding_should_pin_the_bytes() {
        let page = [0, 0, 100, 0, 0, 0, 0, 0];
        for (selector, head) in [
            (WireClusterOperationSelector::Active, vec![0]),
            (
                WireClusterOperationSelector::Operation(0x0102),
                vec![1, 2, 1, 0, 0, 0, 0, 0, 0],
            ),
            (
                WireClusterOperationSelector::Request(7),
                [&[2, 7][..], &[0; 15]].concat(),
            ),
        ] {
            let request = GetClusterOperationRequest {
                selector,
                page: WirePageQuery::default(),
            };
            let expected = [&head[..], &page].concat();
            assert_eq!(&request.to_bytes()[..], &expected[..]);
            assert_eq!(
                GetClusterOperationRequest::decode(&expected).unwrap(),
                (request, expected.len())
            );
        }
    }

    #[test]
    fn given_a_truncated_or_padded_request_when_decoding_should_refuse() {
        let mut bytes = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Request(u128::MAX),
            page: WirePageQuery::default(),
        }
        .to_bytes()
        .to_vec();
        for length in 0..bytes.len() {
            assert!(GetClusterOperationRequest::decode(&bytes[..length]).is_err());
        }
        bytes.push(0);
        assert!(GetClusterOperationRequest::decode(&bytes).is_err());
        let mut unknown = GetClusterOperationRequest {
            selector: WireClusterOperationSelector::Active,
            page: WirePageQuery::default(),
        }
        .to_bytes()
        .to_vec();
        unknown[0] = 3;
        assert!(GetClusterOperationRequest::decode(&unknown).is_err());
    }
}
