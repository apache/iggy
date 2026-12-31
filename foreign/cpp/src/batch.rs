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

//! Fast batch message construction and ID generation for the C++ bridge.

use std::cell::Cell;
use std::collections::BTreeMap;
#[cfg(feature = "test-util")]
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use iggy::prelude::{IggyMessage, Partitioning};
use iggy_common::random_id::get_uuid;
use iggy_common::wire_conversions::user_headers_to_wire;
use iggy_common::{
    HeaderEntry as RustHeaderEntry, IggyError, IggyMessageHeader, IggyTimestamp, MAX_PAYLOAD_SIZE,
    MAX_USER_HEADERS_SIZE,
};

use crate::ffi;
use crate::type_conversion::{convert_legacy_message, decode_field_slice};

#[cfg(feature = "test-util")]
/// Counts allocations made by [`new_send_payload_buffer`] so tests can assert early rejection
/// of oversized payloads performs zero buffer allocations.
static SEND_PAYLOAD_BUFFER_ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

/// Weyl-sequence increment used when the low 64-bit message ID half wraps.
const HI_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

thread_local! {
    /// Per-thread 128-bit state seeded once from the OS CSPRNG so binary sends mint
    /// non-zero, collision-resistant message IDs without a per-message RNG syscall.
    static MESSAGE_ID_STATE: Cell<(u64, u64)> = {
        let seed = get_uuid();
        let hi = ((seed >> 64) as u64).max(1);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "splitting a u128 seed into its high and low 64-bit halves"
        )]
        let lo = seed as u64;
        Cell::new((hi, lo))
    };
}

/// Mints a non-zero 128-bit message ID from the current thread's CSPRNG-seeded sequence.
pub fn mint_message_id() -> u128 {
    MESSAGE_ID_STATE.with(|cell| {
        let (mut hi, mut lo) = cell.get();
        lo = lo.wrapping_add(1);
        if lo == 0 {
            hi = hi.wrapping_add(HI_STEP);
            if hi == 0 {
                hi = 1;
            }
        }
        cell.set((hi, lo));
        (u128::from(hi) << 64) | u128::from(lo)
    })
}

/// Parses C++ partitioning arguments into a Rust [`Partitioning`].
pub fn parse_partitioning(kind: &str, value: &[u8]) -> Result<Partitioning, String> {
    match kind {
        "balanced" => Ok(Partitioning::balanced()),
        "partition_id" => {
            if value.len() != 4 {
                return Err(format!(
                    "Could not send messages: partition_id requires exactly 4 bytes, got {}",
                    value.len()
                ));
            }
            let id =
                u32::from_le_bytes(value.try_into().map_err(|_| {
                    "Could not send messages: invalid partition_id value".to_owned()
                })?);
            Ok(Partitioning::partition_id(id))
        }
        "messages_key" => {
            if value.is_empty() {
                return Err(
                    "Could not send messages: messages_key requires a non-empty value".to_owned(),
                );
            }
            Partitioning::messages_key(value)
                .map_err(|error| format!("Could not send messages: invalid messages key: {error}"))
        }
        _ => Err(format!(
            "Could not send messages: invalid partitioning kind: {kind}"
        )),
    }
}

/// Single-allocation payload buffer filled directly from C++ in one pass and frozen with zero
/// copy into shared `Bytes` slices when sending a batch.
pub struct SendPayloadBuffer {
    bytes: Vec<u8>,
}

/// Maximum message payload size in bytes enforced by the SDK.
pub const fn max_payload_size() -> usize {
    MAX_PAYLOAD_SIZE as usize
}

/// Validates a single message payload length against the SDK limit before any batch buffer is
/// allocated, returning the exact SDK conversion error on overflow.
pub fn validate_payload_size(len: usize) -> Result<(), String> {
    if len > MAX_PAYLOAD_SIZE as usize {
        return Err(format!(
            "Could not convert message: {}",
            IggyError::TooBigMessagePayload
        ));
    }
    Ok(())
}

#[cfg(feature = "test-util")]
/// Returns how many times [`new_send_payload_buffer`] has been called in this process.
pub fn send_payload_buffer_allocations() -> u64 {
    SEND_PAYLOAD_BUFFER_ALLOCATIONS.load(Ordering::Relaxed)
}

/// Allocates a contiguous payload buffer of `total_payload_bytes` owned by Rust so C++ can write
/// message payloads directly into it without an intermediate C++ staging copy.
pub fn new_send_payload_buffer(total_payload_bytes: usize) -> Box<SendPayloadBuffer> {
    #[cfg(feature = "test-util")]
    {
        let _: u64 = SEND_PAYLOAD_BUFFER_ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
    }
    Box::new(SendPayloadBuffer {
        bytes: vec![0u8; total_payload_bytes],
    })
}

impl SendPayloadBuffer {
    /// Returns the mutable slice C++ writes contiguous message payloads into.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.bytes
    }

    /// Freezes the owned buffer into `Bytes` with zero copy and builds the [`IggyMessage`] batch.
    pub fn into_messages(
        self,
        metas: &[ffi::FlatMessageMeta],
        headers: &[ffi::FlatHeaderMeta],
        header_bytes: &[u8],
        mint_zero_ids: bool,
    ) -> Result<Vec<IggyMessage>, String> {
        let max_payload = MAX_PAYLOAD_SIZE as usize;
        for meta in metas {
            if meta.payload_len > max_payload {
                return Err(format!(
                    "Could not convert message: {}",
                    IggyError::TooBigMessagePayload
                ));
            }
            let payload_end = meta
                .payload_offset
                .checked_add(meta.payload_len)
                .ok_or_else(|| "Could not convert message: payload slice overflow".to_owned())?;
            if payload_end > self.bytes.len() {
                return Err("Could not convert message: payload slice out of bounds".to_owned());
            }
            let headers_end = meta
                .headers_offset
                .checked_add(meta.headers_count)
                .ok_or_else(|| "Could not convert message: headers slice overflow".to_owned())?;
            if headers_end > headers.len() {
                return Err("Could not convert message: headers slice out of bounds".to_owned());
            }
        }

        let shared_payloads = Bytes::from(self.bytes);
        let origin_timestamp = IggyTimestamp::now().as_micros();
        let mut messages = Vec::with_capacity(metas.len());

        for meta in metas {
            let raw_id = (u128::from(meta.id_hi) << 64) | u128::from(meta.id_lo);
            let id = if raw_id == 0 && mint_zero_ids {
                mint_message_id()
            } else {
                raw_id
            };
            let payload =
                shared_payloads.slice(meta.payload_offset..meta.payload_offset + meta.payload_len);
            let payload_length = u32::try_from(meta.payload_len).map_err(|_| {
                format!(
                    "Could not convert message: {}",
                    IggyError::TooBigMessagePayload
                )
            })?;

            let (user_headers, user_headers_length) = if meta.headers_count == 0 {
                (None, 0)
            } else {
                encode_flat_headers(
                    &headers[meta.headers_offset..meta.headers_offset + meta.headers_count],
                    header_bytes,
                )?
            };

            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    checksum: 0,
                    id,
                    offset: 0,
                    timestamp: 0,
                    origin_timestamp,
                    user_headers_length,
                    payload_length,
                    reserved: 0,
                },
                payload,
                user_headers,
            });
        }

        Ok(messages)
    }
}

/// Converts legacy per-message FFI structs using the same single-timestamp and fast-ID rules.
pub fn build_legacy_messages(
    messages: Vec<ffi::IggyMessageToSend>,
    mint_zero_ids: bool,
) -> Result<Vec<IggyMessage>, String> {
    let origin_timestamp = IggyTimestamp::now().as_micros();
    let mut out = Vec::with_capacity(messages.len());
    for message in messages {
        let mut built = convert_legacy_message(message, origin_timestamp)?;
        if built.header.id == 0 && mint_zero_ids {
            built.header.id = mint_message_id();
        }
        out.push(built);
    }
    Ok(out)
}

fn encode_flat_headers(
    entries: &[ffi::FlatHeaderMeta],
    header_bytes: &[u8],
) -> Result<(Option<Bytes>, u32), String> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let key_end = entry.key_offset.checked_add(entry.key_len).ok_or_else(|| {
            "Could not convert message user headers: key slice overflow".to_owned()
        })?;
        let key_slice = header_bytes.get(entry.key_offset..key_end).ok_or_else(|| {
            "Could not convert message user headers: key slice out of bounds".to_owned()
        })?;
        let val_end = entry
            .value_offset
            .checked_add(entry.value_len)
            .ok_or_else(|| {
                "Could not convert message user headers: value slice overflow".to_owned()
            })?;
        let val_slice = header_bytes
            .get(entry.value_offset..val_end)
            .ok_or_else(|| {
                "Could not convert message user headers: value slice out of bounds".to_owned()
            })?;

        let header_entry = RustHeaderEntry {
            key: decode_field_slice(entry.key_kind, key_slice)
                .map_err(|error| format!("Could not convert message user headers: {error}"))?,
            value: decode_field_slice(entry.value_kind, val_slice)
                .map_err(|error| format!("Could not convert message user headers: {error}"))?,
        };
        if map.insert(header_entry.key, header_entry.value).is_some() {
            return Err("Could not convert message user headers: duplicate header key".to_owned());
        }
    }
    let wire = user_headers_to_wire(&map);
    let len = u32::try_from(wire.as_bytes().len())
        .ok()
        .filter(|len| *len <= MAX_USER_HEADERS_SIZE)
        .ok_or_else(|| {
            format!(
                "Could not convert message: {}",
                IggyError::TooBigUserHeaders
            )
        })?;
    Ok((Some(wire.into_bytes()), len))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::thread;

    #[test]
    fn given_mint_message_id_when_called_across_threads_should_produce_unique_non_zero_ids() {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                thread::spawn(|| {
                    let mut ids = Vec::with_capacity(256);
                    for _ in 0..256 {
                        let id = mint_message_id();
                        assert_ne!(id, 0);
                        ids.push(id);
                    }
                    ids
                })
            })
            .collect();
        let mut all = HashSet::new();
        for handle in handles {
            for id in handle.join().unwrap() {
                assert!(all.insert(id), "duplicate message id generated: {id}");
            }
        }
        assert_eq!(all.len(), 1024);
    }

    #[test]
    fn given_send_payload_buffer_when_built_should_match_payload_headers_and_id_policy() {
        let header_bytes = b"k1v1";
        let metas = [
            ffi::FlatMessageMeta {
                id_lo: 0,
                id_hi: 0,
                payload_offset: 0,
                payload_len: 5,
                headers_offset: 0,
                headers_count: 1,
            },
            ffi::FlatMessageMeta {
                id_lo: 0x2a,
                id_hi: 7,
                payload_offset: 5,
                payload_len: 4,
                headers_offset: 1,
                headers_count: 0,
            },
        ];
        let headers = [ffi::FlatHeaderMeta {
            key_kind: 2,
            key_offset: 0,
            key_len: 2,
            value_kind: 2,
            value_offset: 2,
            value_len: 2,
        }];

        let mut bin_buf = new_send_payload_buffer(9);
        bin_buf.as_mut_slice().copy_from_slice(b"helloiggy");
        let binary = bin_buf
            .into_messages(&metas, &headers, header_bytes, true)
            .unwrap();
        assert_eq!(binary.len(), 2);
        assert_ne!(binary[0].header.id, 0);
        assert_eq!(binary[0].payload.as_ref(), b"hello");
        assert!(binary[0].user_headers.is_some());
        assert_eq!(binary[1].header.id, (7u128 << 64) | 0x2a);
        assert_eq!(binary[1].payload.as_ref(), b"iggy");
        assert!(binary[1].user_headers.is_none());

        let mut http_buf = new_send_payload_buffer(9);
        http_buf.as_mut_slice().copy_from_slice(b"helloiggy");
        let http = http_buf
            .into_messages(&metas, &headers, header_bytes, false)
            .unwrap();
        assert_eq!(http[0].header.id, 0);
        assert_eq!(http[1].header.id, (7u128 << 64) | 0x2a);
        assert_eq!(binary[0].user_headers, http[0].user_headers);
    }

    #[test]
    fn given_duplicate_flat_headers_when_built_should_reject_duplicate_key() {
        let header_bytes = b"k1v1k1v2";
        let metas = [ffi::FlatMessageMeta {
            id_lo: 1,
            id_hi: 0,
            payload_offset: 0,
            payload_len: 0,
            headers_offset: 0,
            headers_count: 2,
        }];
        let headers = [
            ffi::FlatHeaderMeta {
                key_kind: 2,
                key_offset: 0,
                key_len: 2,
                value_kind: 2,
                value_offset: 2,
                value_len: 2,
            },
            ffi::FlatHeaderMeta {
                key_kind: 2,
                key_offset: 4,
                key_len: 2,
                value_kind: 2,
                value_offset: 6,
                value_len: 2,
            },
        ];
        let buf = new_send_payload_buffer(0);
        let error = buf
            .into_messages(&metas, &headers, header_bytes, true)
            .unwrap_err();
        assert_eq!(
            error,
            "Could not convert message user headers: duplicate header key"
        );
    }
}
