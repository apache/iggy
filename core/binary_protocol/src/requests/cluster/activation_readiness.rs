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
use crate::codec::{WireDecode, WireEncode, read_u32_le, read_u64_le, read_u128_le};
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// An authenticated readiness challenge or answer for a frozen release inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireActivationReadiness {
    /// Metadata operation that created the activation.
    pub generation: u64,
    /// Challenge unique to this coordinator boot and round.
    pub challenge: u128,
    /// Digest that commits to group incarnations, configurations and disks.
    pub inventory_digest: [u8; 32],
    /// Required behavior level.
    pub target_level: u32,
    /// Answering process's boot identity. Zero in a challenge.
    pub boot: u128,
    /// Answering process's durable disk identity. Zero in a challenge.
    pub disk: u128,
}

impl WireActivationReadiness {
    /// Encoded size in bytes.
    pub const SIZE: usize = 92;
}

impl WireEncode for WireActivationReadiness {
    fn encoded_size(&self) -> usize {
        Self::SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.generation);
        buf.put_u128_le(self.challenge);
        buf.put_slice(&self.inventory_digest);
        buf.put_u32_le(self.target_level);
        buf.put_u128_le(self.boot);
        buf.put_u128_le(self.disk);
    }
}

impl WireDecode for WireActivationReadiness {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let block = Self {
            generation: read_u64_le(buf, 0)?,
            challenge: read_u128_le(buf, 8)?,
            inventory_digest: buf
                .get(24..56)
                .and_then(|bytes| bytes.try_into().ok())
                .ok_or_else(|| WireError::UnexpectedEof {
                    offset: 24,
                    need: 32,
                    have: buf.len().saturating_sub(24),
                })?,
            target_level: read_u32_le(buf, 56)?,
            boot: read_u128_le(buf, 60)?,
            disk: read_u128_le(buf, 76)?,
        };
        if block.generation == 0
            || block.challenge == 0
            || block.target_level == 0
            || (block.boot == 0) != (block.disk == 0)
        {
            return Err(WireError::Validation(Cow::Borrowed(
                "invalid release activation readiness",
            )));
        }
        Ok((block, Self::SIZE))
    }
}
