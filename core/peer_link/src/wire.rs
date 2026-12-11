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

use crate::error::LinkError;
use bytes::{BufMut, BytesMut};
use iggy_binary_protocol::consensus::{
    Command, EvictionHeader, EvictionReason, GenericHeader, HEADER_SIZE, Operation, ReplyHeader,
    read_size_field, result_code, result_section_len,
};
use iggy_binary_protocol::{RequestHeader, WireEncode};
use iggy_common::{IggyError, eviction_reason_to_error};
use std::mem::offset_of;
use std::ops::Range;

/// The fields of a reply header that the link acts on, read by wire offset
/// because a receive buffer need not be aligned for the header struct.
#[derive(Debug, Clone, Copy)]
pub struct ReplyHead {
    pub(crate) command: Command,
    pub(crate) size: usize,
    pub(crate) request: u64,
    pub(crate) status: u32,
    pub(crate) commit: u64,
    operation: Option<Operation>,
}

impl ReplyHead {
    pub(crate) fn parse(header: &[u8]) -> Result<Self, LinkError> {
        if header.len() < HEADER_SIZE {
            return Err(LinkError::malformed("reply header is truncated"));
        }
        let command = match header[offset_of!(GenericHeader, command)] {
            byte if byte == Command::Reply as u8 => Command::Reply,
            byte if byte == Command::Eviction as u8 => Command::Eviction,
            _ => return Err(LinkError::malformed("frame is not a reply")),
        };
        let size = read_size_field(header)
            .map(|size| size as usize)
            .filter(|size| *size >= HEADER_SIZE)
            .ok_or_else(|| LinkError::malformed("reply size is below the header size"))?;
        let operation_offset = offset_of!(ReplyHeader, operation);
        let operation = bytemuck::checked::try_from_bytes::<Operation>(
            &header[operation_offset..=operation_offset],
        )
        .ok()
        .copied();
        Ok(Self {
            command,
            size,
            request: read_u64(header, offset_of!(ReplyHeader, request)),
            status: read_u32(header, offset_of!(ReplyHeader, status)),
            commit: read_u64(header, offset_of!(ReplyHeader, commit)),
            operation,
        })
    }

    pub(crate) const fn body_len(&self) -> usize {
        self.size - HEADER_SIZE
    }

    /// The commit of a reply to a metadata operation. A later read carries
    /// the highest one, so no node answers it from older metadata.
    pub(crate) fn metadata_commit(&self) -> Option<u64> {
        let operation = self.operation?;
        (operation != Operation::NonReplicated && !operation.is_partition()).then_some(self.commit)
    }

    /// Where the payload of a reply sits in its frame, or the error the reply
    /// carries in its status or in its result section.
    pub(crate) fn payload(&self, frame: &[u8]) -> Result<Range<usize>, LinkError> {
        if frame.len() != self.size {
            return Err(LinkError::malformed("reply body does not match its size"));
        }
        if self.status != 0 {
            return Err(IggyError::from_code(self.status).into());
        }
        let operation = self
            .operation
            .ok_or_else(|| LinkError::malformed("reply names no known operation"))?;
        let body = &frame[HEADER_SIZE..];
        // A terminal Register failure ships an empty body, which then fails
        // the typed decode of the caller.
        let result_framed =
            operation.is_result_framed() || (operation == Operation::Register && !body.is_empty());
        if !result_framed {
            return Ok(HEADER_SIZE..frame.len());
        }
        match result_code(body) {
            Some(0) => result_section_len(body)
                .map(|section| HEADER_SIZE + section..frame.len())
                .ok_or_else(|| LinkError::malformed("reply result section is truncated")),
            Some(code) => Err(IggyError::from_code(code).into()),
            None => Err(LinkError::malformed("reply result section is truncated")),
        }
    }
}

/// The error an eviction frame ends the session with.
pub fn eviction_error(header: &[u8]) -> IggyError {
    let reason_offset = offset_of!(EvictionHeader, reason);
    let Some(reason) = header
        .get(reason_offset..=reason_offset)
        .and_then(|byte| bytemuck::checked::try_from_bytes::<EvictionReason>(byte).ok())
    else {
        return IggyError::Unauthenticated;
    };
    eviction_reason_to_error(
        *reason,
        read_u32(header, offset_of!(EvictionHeader, server_protocol_version)),
        read_u32(
            header,
            offset_of!(EvictionHeader, server_protocol_version_min),
        ),
    )
}

/// A request frame with an empty header in front of the encoded `request`.
pub fn request_frame<R: WireEncode>(request: &R) -> BytesMut {
    let mut frame = BytesMut::with_capacity(HEADER_SIZE + request.encoded_size());
    frame.put_bytes(0, HEADER_SIZE);
    request.encode(&mut frame);
    frame
}

/// [`request_frame`] for a payload that is already encoded.
pub fn payload_frame(payload: &[u8]) -> BytesMut {
    let mut frame = BytesMut::with_capacity(HEADER_SIZE + payload.len());
    frame.put_bytes(0, HEADER_SIZE);
    frame.put_slice(payload);
    frame
}

pub fn stamp_header(frame: &mut [u8], header: &RequestHeader) {
    frame[..HEADER_SIZE].copy_from_slice(bytemuck::bytes_of(header));
}

fn read_u64(header: &[u8], offset: usize) -> u64 {
    let mut value = [0_u8; size_of::<u64>()];
    value.copy_from_slice(&header[offset..offset + size_of::<u64>()]);
    u64::from_le_bytes(value)
}

fn read_u32(header: &[u8], offset: usize) -> u32 {
    let mut value = [0_u8; size_of::<u32>()];
    value.copy_from_slice(&header[offset..offset + size_of::<u32>()]);
    u32::from_le_bytes(value)
}
