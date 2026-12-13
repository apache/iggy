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

//! Pre-decode bounds guard against unbounded allocation in `kafka_protocol`'s decode path.
//!
//! `kafka_protocol` 0.17 validates every wire-declared array/string/bytes length against zero
//! but never against what remains in the frame (`kafka-protocol-0.17.0/src/protocol/types.rs:988`
//! `Vec::with_capacity(n as usize)` from a wire `Int32`, `:1096` the same from an unsigned
//! varint). A tiny frame that declares a huge count reaches `handle_alloc_error`, which calls
//! `abort()` - not a panic, not catchable, and it takes down every connection on the process, not
//! just the one that sent it. Reproduced: a 20-byte `CreateTopics` v5 frame claiming a huge
//! topics count requests ~481 GB; a 4-byte Metadata v0 frame requests ~143 GiB. No SASL/TLS gates
//! any of `SUPPORTED_RANGES`, so this is reachable by anyone who can `connect()`.
//!
//! This module walks the same field shape `kafka_protocol`'s real decode walks for each accepted
//! message type, but only to validate every length-prefixed field (array count,
//! string length, bytes length, tagged-field size) against what could still fit in the bytes
//! remaining in the frame - it never materializes a value or allocates a collection. Call the
//! matching `validate_*_shape` function before handing the body to `kafka_protocol`.
//!
//! Kept independent of `kafka_protocol`'s own type decoders on purpose, so this walker doesn't
//! inherit a bug from the thing it's guarding against. That independence only delivers a
//! false-positive-only guarantee (a legitimate request gets rejected - caught immediately by the
//! wire-fixture round-trip tests - rather than an oversized count sneaking through) if every
//! primitive reader here consumes the *exact same byte count* the real decoder would for the
//! same field, not merely fields in the same order: a reader that eats more or fewer bytes than
//! the crate's for one field desyncs every field after it, so a small value validated here can
//! correspond to a huge one at the decoder's real (different) position. `read_varint` below
//! documents a real instance of this class of bug and how it's avoided.

use bytes::{Buf, Bytes};

use crate::api::{
    API_KEY_ALTER_CONFIGS, API_KEY_API_VERSIONS, API_KEY_CREATE_PARTITIONS, API_KEY_CREATE_TOPICS,
    API_KEY_DELETE_GROUPS, API_KEY_DELETE_TOPICS, API_KEY_DESCRIBE_ACLS, API_KEY_DESCRIBE_CLUSTER,
    API_KEY_DESCRIBE_CONFIGS, API_KEY_DESCRIBE_GROUPS, API_KEY_DESCRIBE_LOG_DIRS, API_KEY_FETCH,
    API_KEY_FIND_COORDINATOR, API_KEY_HEARTBEAT, API_KEY_INCREMENTAL_ALTER_CONFIGS,
    API_KEY_INIT_PRODUCER_ID, API_KEY_JOIN_GROUP, API_KEY_LEAVE_GROUP, API_KEY_LIST_GROUPS,
    API_KEY_LIST_OFFSETS, API_KEY_METADATA, API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_DELETE,
    API_KEY_OFFSET_FETCH, API_KEY_PRODUCE, API_KEY_SASL_AUTHENTICATE, API_KEY_SASL_HANDSHAKE,
    API_KEY_SYNC_GROUP, ApiVersionRange,
};
use crate::error::{KafkaWireError, Result};

/// Per-array cap: large enough that no single legitimate array (e.g. a topic list) is rejected,
/// small enough that a `Vec::with_capacity` sized from it is trivial memory regardless of element
/// type.
const MAX_COLLECTION_LEN: usize = 65_536;

/// Cumulative cap on the total array elements this guard will walk across one request.
///
/// Deliberately much smaller than `MAX_COLLECTION_LEN`. A single array's count is capped by
/// `MAX_COLLECTION_LEN`, but not the *product* across nested arrays (`topics` x `partitions`),
/// and it was that product - not any single array - that let a 393 KB Produce v9 request
/// (1 topic x 65,535 partitions, all within the old 65,536 cumulative budget) produce a
/// 2.16 MB response (5.5x) built by a single synchronous, non-yielding call with no `.await`
/// anywhere in the decode-then-encode path. That's not a crash: it's 10+ ms of one tokio worker
/// thread fully occupied per request, and every worker can be saturated with as few connections
/// as there are worker threads (default = core count), stalling every other connection's I/O
/// while it happens. 4,096 keeps the same request's response under ~135 KB - a small fraction of
/// the default 8 MiB `max_frame_size` - while remaining generous for any real client (a single
/// request with 4,096 total array elements across every nested array combined is already an
/// unusually large batch).
pub const MAX_REQUEST_ELEMENTS: usize = 4_096;

/// Conservative per-element upper bound on how many bytes one array entry can add to the
/// response, used only to reject before decode when the *projected* response size would exceed
/// the connection's `max_frame_size` - a second, independent bound from [`MAX_REQUEST_ELEMENTS`]
/// alone, since [`MAX_REQUEST_ELEMENTS`] bounds element *count*, not response *bytes*, and a
/// request with few elements but very long echoed strings (e.g. topic names, each individually
/// valid up to [`MAX_COLLECTION_LEN`]) could still be small in count and large in bytes.
/// Measured: `encode_produce_response`'s largest fixed per-partition response entry is ~33 bytes
/// (`index` + `error_code` + `base_offset` + `log_append_time` + `log_start_offset` + empty
/// `record_errors`/`error_message` + tagged field); 64 stays comfortably above every message
/// type's fixed per-element cost without needing a bespoke weight per type.
const RESPONSE_BYTES_PER_ELEMENT: usize = 64;

/// The versions each validator walks, per API key.
///
/// A validator refuses any other version outright: a walk written for one wire layout and run
/// against another reads the wrong bytes, and could clear a frame the decoder then allocates
/// from. A host must advertise nothing outside these ranges.
pub const GUARDED_RANGES: &[ApiVersionRange] = &[
    range(API_KEY_PRODUCE, 3, 9),
    range(API_KEY_FETCH, 4, 12),
    range(API_KEY_LIST_OFFSETS, 1, 7),
    range(API_KEY_METADATA, 0, 9),
    range(API_KEY_OFFSET_COMMIT, 2, 9),
    range(API_KEY_OFFSET_FETCH, 1, 9),
    range(API_KEY_FIND_COORDINATOR, 0, 4),
    range(API_KEY_JOIN_GROUP, 0, 9),
    range(API_KEY_HEARTBEAT, 0, 4),
    range(API_KEY_LEAVE_GROUP, 0, 5),
    range(API_KEY_SYNC_GROUP, 0, 5),
    range(API_KEY_DESCRIBE_GROUPS, 0, 6),
    range(API_KEY_LIST_GROUPS, 0, 5),
    range(API_KEY_SASL_HANDSHAKE, 0, 1),
    range(API_KEY_API_VERSIONS, 0, 5),
    range(API_KEY_CREATE_TOPICS, 2, 5),
    range(API_KEY_DELETE_TOPICS, 1, 5),
    range(API_KEY_INIT_PRODUCER_ID, 0, 5),
    range(API_KEY_DESCRIBE_ACLS, 1, 3),
    range(API_KEY_DESCRIBE_CONFIGS, 1, 4),
    range(API_KEY_ALTER_CONFIGS, 0, 2),
    range(API_KEY_DESCRIBE_LOG_DIRS, 1, 5),
    range(API_KEY_SASL_AUTHENTICATE, 0, 2),
    range(API_KEY_CREATE_PARTITIONS, 0, 3),
    range(API_KEY_DELETE_GROUPS, 0, 2),
    range(API_KEY_INCREMENTAL_ALTER_CONFIGS, 0, 1),
    range(API_KEY_OFFSET_DELETE, 0, 0),
    range(API_KEY_DESCRIBE_CLUSTER, 0, 2),
];

/// The entry of [`GUARDED_RANGES`] for `api_key`, if the guard walks that API at all.
#[must_use]
pub fn guarded_range(api_key: i16) -> Option<ApiVersionRange> {
    GUARDED_RANGES
        .iter()
        .copied()
        .find(|range| range.api_key == api_key)
}

const fn range(api_key: i16, min_version: i16, max_version: i16) -> ApiVersionRange {
    ApiVersionRange {
        api_key,
        min_version,
        max_version,
    }
}

fn guard_version(api_key: i16, version: i16) -> Result<()> {
    match guarded_range(api_key) {
        Some(range) if version >= range.min_version && version <= range.max_version => Ok(()),
        _ => Err(KafkaWireError::Malformed(format!(
            "api key {api_key} version {version} is outside the guarded range"
        ))),
    }
}

struct ShapeCursor {
    bytes: Bytes,
    element_budget: usize,
    /// Running total of estimated response bytes this request could produce, charged as the
    /// walk encounters elements (`charge_elements`) and echoed strings (`compact_string`/
    /// `legacy_string` - never bytes fields, since `records`/config values are never echoed back
    /// but can legitimately be large). Never decreases; checked against `max_response_bytes`
    /// on every charge so an oversized projection fails fast instead of finishing the walk.
    estimated_response_bytes: usize,
    max_response_bytes: usize,
}

impl ShapeCursor {
    const fn new(body: Bytes, max_response_bytes: usize) -> Self {
        Self {
            bytes: body,
            element_budget: MAX_REQUEST_ELEMENTS,
            estimated_response_bytes: 0,
            max_response_bytes,
        }
    }

    fn remaining(&self) -> usize {
        self.bytes.remaining()
    }

    fn ensure(&self, needed: usize) -> Result<()> {
        let remaining = self.bytes.remaining();
        if remaining < needed {
            return Err(KafkaWireError::BufferUnderflow { needed, remaining });
        }
        Ok(())
    }

    fn read_i8(&mut self) -> Result<i8> {
        self.ensure(1)?;
        Ok(self.bytes.get_i8())
    }

    fn read_bool(&mut self) -> Result<bool> {
        Ok(self.read_i8()? != 0)
    }

    fn read_i16(&mut self) -> Result<i16> {
        self.ensure(2)?;
        Ok(self.bytes.get_i16())
    }

    fn read_i32(&mut self) -> Result<i32> {
        self.ensure(4)?;
        Ok(self.bytes.get_i32())
    }

    fn read_i64(&mut self) -> Result<i64> {
        self.ensure(8)?;
        Ok(self.bytes.get_i64())
    }

    /// Byte-for-byte the same algorithm `kafka_protocol`'s `UnsignedVarInt::decode` uses
    /// (`kafka-protocol-0.17.0/src/protocol/types.rs:119-130`): exactly 5 bytes, `u32`
    /// arithmetic, and no error if the 5th byte still has its continuation bit set - the crate
    /// silently stops and returns whatever accumulated in those 5 bytes.
    ///
    /// This is not a stylistic match, it's load-bearing: an earlier version of this cursor read
    /// up to 10 bytes with a `shift >= 64` overflow check, which is the textbook-correct general
    /// LEB128 reader but *reads more bytes than the real decoder does* for any varint with 6-10
    /// continuation-bit bytes. That desyncs this cursor's position from the crate's for every
    /// field after it - the crate reads its own (differently-positioned) bytes for the next
    /// count field, so a small value validated here can correspond to a huge one there. That
    /// class of bug is exactly the false negative this module's doc claims can't happen; the
    /// guarantee only holds if every field here consumes the identical byte count the real
    /// decoder would.
    fn read_varint(&mut self) -> Result<u64> {
        let mut value: u32 = 0;
        for i in 0..5 {
            self.ensure(1)?;
            let byte = self.bytes.get_u8();
            value |= u32::from(byte & 0x7F) << (i * 7);
            if byte < 0x80 {
                break;
            }
        }
        Ok(u64::from(value))
    }

    fn skip(&mut self, len: usize) -> Result<()> {
        self.ensure(len)?;
        self.bytes.advance(len);
        Ok(())
    }

    fn charge_elements(&mut self, count: usize) -> Result<()> {
        self.element_budget =
            self.element_budget
                .checked_sub(count)
                .ok_or(KafkaWireError::TooManyElements {
                    requested: count,
                    remaining: self.element_budget,
                })?;
        self.charge_response_bytes(count.saturating_mul(RESPONSE_BYTES_PER_ELEMENT))
    }

    /// Adds `bytes` to the running projected-response-size estimate, rejecting once it would
    /// exceed `max_response_bytes`. See [`RESPONSE_BYTES_PER_ELEMENT`]'s doc for why this exists
    /// alongside, not instead of, the element-count budget.
    fn charge_response_bytes(&mut self, bytes: usize) -> Result<()> {
        self.estimated_response_bytes = self.estimated_response_bytes.saturating_add(bytes);
        if self.estimated_response_bytes > self.max_response_bytes {
            return Err(KafkaWireError::Malformed(format!(
                "projected response size {} exceeds max_frame_size {}",
                self.estimated_response_bytes, self.max_response_bytes
            )));
        }
        Ok(())
    }

    /// Bounds a just-read array count against [`MAX_COLLECTION_LEN`] and against what could
    /// possibly fit in the remaining bytes - every element needs at least one more byte on the
    /// wire, so `count > remaining()` is already an impossible claim - then debits the cumulative
    /// element budget.
    fn bound_count(&mut self, count: u64) -> Result<usize> {
        let count = usize::try_from(count).map_err(|_| {
            KafkaWireError::Malformed(format!(
                "collection length {count} exceeds maximum {MAX_COLLECTION_LEN}"
            ))
        })?;
        if count > MAX_COLLECTION_LEN || count > self.remaining() {
            return Err(KafkaWireError::Malformed(format!(
                "collection length {count} exceeds maximum {MAX_COLLECTION_LEN} or remaining {} bytes",
                self.remaining()
            )));
        }
        self.charge_elements(count)?;
        Ok(count)
    }

    fn legacy_array_count(&mut self) -> Result<usize> {
        let n = self.read_i32()?;
        if n < 0 {
            return Err(KafkaWireError::Malformed(format!(
                "invalid array length: {n}"
            )));
        }
        self.bound_count(u64::from(n.unsigned_abs()))
    }

    fn legacy_array_count_nullable(&mut self) -> Result<usize> {
        let n = self.read_i32()?;
        if n == -1 {
            return Ok(0);
        }
        if n < 0 {
            return Err(KafkaWireError::Malformed(format!(
                "invalid array length: {n}"
            )));
        }
        self.bound_count(u64::from(n.unsigned_abs()))
    }

    fn compact_array_count(&mut self) -> Result<usize> {
        let n = self.read_varint()?;
        if n == 0 {
            return Err(KafkaWireError::Malformed(
                "null compact array where a non-null array is required".to_string(),
            ));
        }
        self.bound_count(n - 1)
    }

    fn compact_array_count_nullable(&mut self) -> Result<usize> {
        let n = self.read_varint()?;
        if n == 0 {
            return Ok(0);
        }
        self.bound_count(n - 1)
    }

    /// Legacy string/bytes length caps at `i16`/`i32`, but a non-nullable field with `-1` (or a
    /// nullable field encoded non-null-but-negative) is malformed either way.
    /// Charges the string's own length against the projected-response-size budget, not just its
    /// element slot: every message type this guard covers echoes request strings back in its
    /// response somewhere (topic names, at minimum), so a request with few array elements but
    /// very long strings could still bypass the count-only [`Self::charge_elements`] check.
    /// Deliberately blanket - it also charges strings that are never echoed (e.g. `CreateTopics`
    /// config values), which can only ever reject a legitimate request more eagerly than
    /// necessary, never let an amplifying one through.
    fn legacy_string(&mut self, nullable: bool) -> Result<()> {
        let len = self.read_i16()?;
        if len < 0 {
            return if nullable {
                Ok(())
            } else {
                Err(KafkaWireError::Malformed(
                    "null string where a non-null string is required".to_string(),
                ))
            };
        }
        // Safe: len is in [0, i16::MAX], checked above.
        let len: usize = len.unsigned_abs().into();
        self.charge_response_bytes(len)?;
        self.skip(len)
    }

    /// Compact string length is otherwise bounded only by the frame; cap it at
    /// `MAX_COLLECTION_LEN` for parity with the legacy `i16`-length form.
    fn compact_string(&mut self, nullable: bool) -> Result<()> {
        let n = self.read_varint()?;
        if n == 0 {
            return if nullable {
                Ok(())
            } else {
                Err(KafkaWireError::Malformed(
                    "null compact string where a non-null string is required".to_string(),
                ))
            };
        }
        let len = usize::try_from(n - 1).map_err(|_| {
            KafkaWireError::Malformed(format!(
                "collection length {n} exceeds maximum {MAX_COLLECTION_LEN}"
            ))
        })?;
        if len > MAX_COLLECTION_LEN || len > self.remaining() {
            return Err(KafkaWireError::Malformed(format!(
                "collection length {len} exceeds maximum {MAX_COLLECTION_LEN} or remaining {} bytes",
                self.remaining()
            )));
        }
        self.charge_response_bytes(len)?;
        self.skip(len)
    }

    /// Raw bytes (Produce `records`) can legitimately be large - bounded only by what remains in
    /// the frame, not `MAX_COLLECTION_LEN`.
    fn legacy_bytes(&mut self, nullable: bool) -> Result<()> {
        let len = self.read_i32()?;
        if len < 0 {
            return if nullable {
                Ok(())
            } else {
                Err(KafkaWireError::Malformed(
                    "null bytes where non-null bytes are required".to_string(),
                ))
            };
        }
        // Safe: len is in [0, i32::MAX], checked above.
        self.skip(len.unsigned_abs() as usize)
    }

    fn compact_bytes(&mut self, nullable: bool) -> Result<()> {
        let n = self.read_varint()?;
        if n == 0 {
            return if nullable {
                Ok(())
            } else {
                Err(KafkaWireError::Malformed(
                    "null bytes where non-null bytes are required".to_string(),
                ))
            };
        }
        let len = usize::try_from(n - 1).map_err(|_| {
            KafkaWireError::Malformed(format!(
                "collection length {n} exceeds remaining {} bytes",
                self.remaining()
            ))
        })?;
        self.skip(len)
    }

    /// Bytes the response hands back to a client: `JoinGroup` subscription metadata (relayed to
    /// the leader) and `SyncGroup` assignments (relayed to each member). Produce's `records` are
    /// deliberately not charged because nothing echoes them; these are, so they have to be.
    fn echoed_bytes(&mut self, nullable: bool, flexible: bool) -> Result<()> {
        let len = if flexible {
            let n = self.read_varint()?;
            if n == 0 {
                return if nullable {
                    Ok(())
                } else {
                    Err(KafkaWireError::Malformed(
                        "null bytes where non-null bytes are required".to_string(),
                    ))
                };
            }
            usize::try_from(n - 1).map_err(|_| {
                KafkaWireError::Malformed(format!(
                    "collection length {n} exceeds remaining {} bytes",
                    self.remaining()
                ))
            })?
        } else {
            let n = self.read_i32()?;
            if n < 0 {
                return if nullable {
                    Ok(())
                } else {
                    Err(KafkaWireError::Malformed(
                        "null bytes where non-null bytes are required".to_string(),
                    ))
                };
            }
            // Safe: n is in [0, i32::MAX], checked above.
            n.unsigned_abs() as usize
        };
        self.charge_response_bytes(len)?;
        self.skip(len)
    }

    fn tagged_fields(&mut self) -> Result<()> {
        let count = self.read_varint()?;
        let count = usize::try_from(count).map_err(|_| {
            KafkaWireError::Malformed(format!(
                "collection length {count} exceeds maximum {MAX_COLLECTION_LEN}"
            ))
        })?;
        if count > MAX_COLLECTION_LEN {
            return Err(KafkaWireError::Malformed(format!(
                "collection length {count} exceeds maximum {MAX_COLLECTION_LEN}"
            )));
        }
        for _ in 0..count {
            let _tag = self.read_varint()?;
            let size = self.read_varint()?;
            let size = usize::try_from(size).map_err(|_| {
                KafkaWireError::Malformed(format!(
                    "tagged field size {size} exceeds remaining {} bytes",
                    self.remaining()
                ))
            })?;
            self.skip(size)?;
        }
        Ok(())
    }
}

/// Mirrors the field order `ProduceRequest::decode` walks for v3+ (the only versions this guard
/// is called for - v0-2 never reach `kafka_protocol` decode, see `api::handle_produce_request`).
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_produce_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_PRODUCE, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 9;

    if flexible {
        c.compact_string(true)?;
    } else {
        c.legacy_string(true)?;
    }
    let _acks = c.read_i16()?;
    let _timeout_ms = c.read_i32()?;

    let topics_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topics_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let partitions_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..partitions_count {
            let _partition = c.read_i32()?;
            if flexible {
                c.compact_bytes(true)?;
            } else {
                c.legacy_bytes(true)?;
            }
            if flexible {
                c.tagged_fields()?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `FetchRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_fetch_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_FETCH, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 12;

    let _replica_id = c.read_i32()?;
    let _max_wait_ms = c.read_i32()?;
    let _min_bytes = c.read_i32()?;
    if version >= 3 {
        let _max_bytes = c.read_i32()?;
    }
    if version >= 4 {
        let _isolation_level = c.read_i8()?;
    }
    if version >= 7 {
        let _session_id = c.read_i32()?;
        let _session_epoch = c.read_i32()?;
    }

    let topics_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topics_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let partitions_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..partitions_count {
            let _partition = c.read_i32()?;
            if version >= 9 {
                let _current_leader_epoch = c.read_i32()?;
            }
            let _fetch_offset = c.read_i64()?;
            if version >= 12 {
                let _last_fetched_epoch = c.read_i32()?;
            }
            if version >= 5 {
                let _log_start_offset = c.read_i64()?;
            }
            let _partition_max_bytes = c.read_i32()?;
            if flexible {
                c.tagged_fields()?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }

    if version >= 7 {
        let forgotten_count = if flexible {
            c.compact_array_count_nullable()?
        } else {
            c.legacy_array_count_nullable()?
        };
        for _ in 0..forgotten_count {
            if flexible {
                c.compact_string(true)?;
                let partitions_count = c.compact_array_count()?;
                for _ in 0..partitions_count {
                    let _partition = c.read_i32()?;
                }
                c.tagged_fields()?;
            } else {
                c.legacy_string(true)?;
                let partitions_count = c.legacy_array_count()?;
                for _ in 0..partitions_count {
                    let _partition = c.read_i32()?;
                }
            }
        }
    }

    if version >= 11 {
        if flexible {
            c.compact_string(true)?;
        } else {
            c.legacy_string(true)?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `ListOffsetsRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_list_offsets_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_LIST_OFFSETS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 6;

    let _replica_id = c.read_i32()?;
    if version >= 2 {
        let _isolation_level = c.read_i8()?;
    }

    let topics_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topics_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let partitions_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..partitions_count {
            let _partition = c.read_i32()?;
            if version >= 4 {
                let _current_leader_epoch = c.read_i32()?;
            }
            let _timestamp = c.read_i64()?;
            if version == 0 {
                let _max_num_offsets = c.read_i32()?;
            }
            if flexible {
                c.tagged_fields()?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `CreateTopicsRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_create_topics_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_CREATE_TOPICS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 5;

    let topics_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topics_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let _num_partitions = c.read_i32()?;
        let _replication_factor = c.read_i16()?;

        let assignments_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..assignments_count {
            let _partition_index = c.read_i32()?;
            let replicas_count = if flexible {
                c.compact_array_count()?
            } else {
                c.legacy_array_count()?
            };
            for _ in 0..replicas_count {
                let _broker_id = c.read_i32()?;
            }
            if flexible {
                c.tagged_fields()?;
            }
        }

        let configs_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..configs_count {
            if flexible {
                c.compact_string(true)?;
                c.compact_string(true)?;
                c.tagged_fields()?;
            } else {
                c.legacy_string(true)?;
                c.legacy_string(true)?;
            }
        }

        if flexible {
            c.tagged_fields()?;
        }
    }

    let _timeout_ms = c.read_i32()?;
    if version >= 1 {
        let _validate_only = c.read_bool()?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `DeleteTopicsRequest::decode` walks, for the `topic_names`-based
/// shape (v1-v5) only.
///
/// This bridge's `RANGE` never advertises v6, the `topics: Vec<DeleteTopicState>`
/// (topic-id-based) shape, so that branch is never reached and isn't walked here.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_delete_topics_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_DELETE_TOPICS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 4;

    let topic_names_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topic_names_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
    }

    let _timeout_ms = c.read_i32()?;
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `CreatePartitionsRequest::decode` walks.
///
/// Each topic's `assignments` array is nullable (a client that names no replicas sends null),
/// and each assignment's `broker_ids` array is not.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_create_partitions_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_CREATE_PARTITIONS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 2;

    let topics_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topics_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let _count = c.read_i32()?;

        let assignments_count = if flexible {
            c.compact_array_count_nullable()?
        } else {
            c.legacy_array_count_nullable()?
        };
        for _ in 0..assignments_count {
            let broker_ids_count = if flexible {
                c.compact_array_count()?
            } else {
                c.legacy_array_count()?
            };
            for _ in 0..broker_ids_count {
                let _broker_id = c.read_i32()?;
            }
            if flexible {
                c.tagged_fields()?;
            }
        }

        if flexible {
            c.tagged_fields()?;
        }
    }

    let _timeout_ms = c.read_i32()?;
    let _validate_only = c.read_bool()?;
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `MetadataRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_metadata_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_METADATA, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 9;

    let topics_count = if flexible {
        c.compact_array_count_nullable()?
    } else {
        c.legacy_array_count_nullable()?
    };
    for _ in 0..topics_count {
        if flexible && version >= 10 {
            c.skip(16)?; // topic_id: 16-byte UUID before name
        }
        if flexible {
            c.compact_string(true)?;
        } else {
            c.legacy_string(true)?;
        }
        if flexible {
            c.tagged_fields()?;
        }
    }

    if version >= 4 {
        let _allow_auto_topic_creation = c.read_bool()?;
    }
    if (8..=10).contains(&version) {
        let _include_cluster_authorized_operations = c.read_bool()?;
    }
    if version >= 8 {
        let _include_topic_authorized_operations = c.read_bool()?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `InitProducerIdRequest::decode` walks.
///
/// No response-size guard needed: the response is four fixed-width fields and echoes nothing
/// from the request, so `usize::MAX` disables that check rather than plumbing `max_frame_size`
/// through for no effect (same as [`validate_api_versions_shape`]).
///
/// # Errors
///
/// Returns an error when the declared `transactional_id` length cannot fit in the bytes
/// remaining in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_init_producer_id_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_INIT_PRODUCER_ID, version)?;
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    let flexible = version >= 2;

    if flexible {
        c.compact_string(true)?;
    } else {
        c.legacy_string(true)?;
    }
    let _transaction_timeout_ms = c.read_i32()?;
    if version >= 3 {
        let _producer_id = c.read_i64()?;
        let _producer_epoch = c.read_i16()?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `ApiVersionsRequest::decode` walks. v0-2 have an empty body (no
/// length-prefixed fields to bound), so this is a no-op below v3.
///
/// For v5 it follows [`crate::api_versions::decode_request`], because the codec stops at v4.
///
/// # Errors
///
/// Returns an error when a declared string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_api_versions_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_API_VERSIONS, version)?;
    if version < 3 {
        return Ok(());
    }
    // No response-size guard needed: `encode_api_versions_response` takes only
    // `(api_version, error_code)` - the decoded `client_software_name`/`_version` never reach
    // the response, so nothing here can amplify. `usize::MAX` disables the (harmless but
    // pointless) check rather than plumbing `max_frame_size` through for no effect.
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    c.compact_string(false)?;
    c.compact_string(false)?;
    if version >= 5 {
        // `ClusterId` and `NodeId` (KIP-1242).
        c.compact_string(true)?;
        let _node_id = c.read_i32()?;
    }
    c.tagged_fields()?;
    Ok(())
}

/// Mirrors the field order `FindCoordinatorRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_find_coordinator_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_FIND_COORDINATOR, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 3;

    if version <= 3 {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
    }
    if version >= 1 {
        let _key_type = c.read_i8()?;
    }
    if version >= 4 {
        let keys_count = c.compact_array_count()?;
        for _ in 0..keys_count {
            c.compact_string(false)?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `JoinGroupRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_join_group_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_JOIN_GROUP, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 6;

    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    let _session_timeout_ms = c.read_i32()?;
    if version >= 1 {
        let _rebalance_timeout_ms = c.read_i32()?;
    }
    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    if version >= 5 {
        if flexible {
            c.compact_string(true)?;
        } else {
            c.legacy_string(true)?;
        }
    }
    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }

    let protocols_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..protocols_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        c.echoed_bytes(false, flexible)?;
        if flexible {
            c.tagged_fields()?;
        }
    }

    if version >= 8 {
        c.compact_string(true)?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `HeartbeatRequest::decode` walks.
///
/// No response-size guard is needed: a Heartbeat response is a throttle time and an error code,
/// so nothing in the request can amplify it (same reasoning as `validate_api_versions_shape`).
///
/// # Errors
///
/// Returns an error when a declared string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_heartbeat_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_HEARTBEAT, version)?;
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    let flexible = version >= 4;

    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    let _generation_id = c.read_i32()?;
    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    if version >= 3 {
        if flexible {
            c.compact_string(true)?;
        } else {
            c.legacy_string(true)?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `LeaveGroupRequest::decode` walks.
///
/// Unlike Heartbeat this is bounded by `max_frame_size`: a v3+ response echoes every identity's
/// `member_id` and `group_instance_id`.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_leave_group_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_LEAVE_GROUP, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 4;

    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    if version <= 2 {
        c.legacy_string(false)?;
    } else {
        let members_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..members_count {
            if flexible {
                c.compact_string(false)?;
                c.compact_string(true)?;
            } else {
                c.legacy_string(false)?;
                c.legacy_string(true)?;
            }
            if version >= 5 {
                c.compact_string(true)?;
            }
            if flexible {
                c.tagged_fields()?;
            }
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `SyncGroupRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array/string/bytes length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_sync_group_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_SYNC_GROUP, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 4;

    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    let _generation_id = c.read_i32()?;
    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    if version >= 3 {
        if flexible {
            c.compact_string(true)?;
        } else {
            c.legacy_string(true)?;
        }
    }
    if version >= 5 {
        c.compact_string(true)?;
        c.compact_string(true)?;
    }

    let assignments_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..assignments_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        c.echoed_bytes(false, flexible)?;
        if flexible {
            c.tagged_fields()?;
        }
    }

    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `DescribeGroupsRequest::decode` , `OffsetCommitRequest::decode` walks.
///
/// Group ids are echoed, so their lengths count toward the projected response.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_offset_commit_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_OFFSET_COMMIT, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 8;

    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    let _generation_id_or_member_epoch = c.read_i32()?;
    if flexible {
        c.compact_string(false)?;
    } else {
        c.legacy_string(false)?;
    }
    if version >= 7 {
        if flexible {
            c.compact_string(true)?;
        } else {
            c.legacy_string(true)?;
        }
    }
    if version <= 4 {
        let _retention_time_ms = c.read_i64()?;
    }

    let topics_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..topics_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let partitions_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..partitions_count {
            let _partition_index = c.read_i32()?;
            let _committed_offset = c.read_i64()?;
            if version >= 6 {
                let _committed_leader_epoch = c.read_i32()?;
            }
            if flexible {
                c.compact_string(true)?;
                c.tagged_fields()?;
            } else {
                c.legacy_string(true)?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `OffsetFetchRequest::decode` walks: one group up to v7, a `groups`
/// array from v8.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_offset_fetch_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_OFFSET_FETCH, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 6;

    if version <= 7 {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let topics_count = if flexible {
            c.compact_array_count_nullable()?
        } else if version >= 2 {
            c.legacy_array_count_nullable()?
        } else {
            c.legacy_array_count()?
        };
        walk_offset_fetch_topics(&mut c, topics_count, flexible)?;
    } else {
        let groups_count = c.compact_array_count()?;
        for _ in 0..groups_count {
            c.compact_string(false)?;
            if version >= 9 {
                c.compact_string(true)?;
                let _member_epoch = c.read_i32()?;
            }
            let topics_count = c.compact_array_count_nullable()?;
            walk_offset_fetch_topics(&mut c, topics_count, flexible)?;
            c.tagged_fields()?;
        }
    }
    if version >= 7 {
        let _require_stable = c.read_bool()?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `DescribeGroupsRequest::decode` walks.
///
/// Group ids are echoed, so their lengths count toward the projected response.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_describe_groups_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_DESCRIBE_GROUPS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 5;
    let groups_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..groups_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
    }
    if version >= 3 {
        let _include_authorized_operations = c.read_bool()?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}
/// Mirrors the field order `ListGroupsRequest::decode` walks.
///
/// The response is the coordinator's group list, not an echo of this body, so filter strings are
/// walked only to reject a length that cannot fit the frame.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_list_groups_shape(version: i16, body: &Bytes, max_frame_size: usize) -> Result<()> {
    guard_version(API_KEY_LIST_GROUPS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    if version >= 4 {
        let states_count = c.compact_array_count()?;
        for _ in 0..states_count {
            c.compact_string(false)?;
        }
    }
    if version >= 5 {
        let types_count = c.compact_array_count()?;
        for _ in 0..types_count {
            c.compact_string(false)?;
        }
    }
    if version >= 3 {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `DeleteGroupsRequest::decode` walks.
///
/// Group ids are echoed, so their lengths count toward the projected response.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_delete_groups_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_DELETE_GROUPS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 2;
    let groups_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..groups_count {
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `OffsetDeleteRequest::decode` walks at v0, the only version this
/// gateway advertises.
///
/// Topic names are echoed, so their lengths count toward the projected response.
///
/// # Errors
///
/// Returns an error when a declared array/string length cannot fit in the bytes remaining in the
/// frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_offset_delete_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_OFFSET_DELETE, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    c.legacy_string(false)?;
    let topics_count = c.legacy_array_count()?;
    for _ in 0..topics_count {
        c.legacy_string(false)?;
        let partitions_count = c.legacy_array_count()?;
        for _ in 0..partitions_count {
            let _partition_index = c.read_i32()?;
        }
    }
    Ok(())
}

/// Cap on a whole `SaslAuthenticate` body.
///
/// The body is one length-prefixed blob, so capping it is the same as capping `auth_bytes`.
/// PLAIN credentials are a couple of hundred bytes at the outside (Iggy caps a username at 50 and
/// a password at 100), and this is the one frame an *unauthenticated* connection can send
/// repeatedly. Generous enough to leave room for a future multi-round mechanism.
///
/// This is not a memory bound on the connection. `read_frame` buffers the whole frame, up to
/// `max_frame_size`, before a header is even decoded, so an unauthenticated peer can still make
/// the gateway hold that much. What this cap bounds is everything downstream of the guard: what
/// reaches `parse_plain`, and what a future mechanism would carry into a credential exchange.
///
/// A bare token after a `SaslHandshake` v0 gets the same cap. There the frame reader applies it,
/// so such a token is never buffered past it.
pub const MAX_SASL_AUTH_BYTES: usize = 4096;

/// Mirrors the field order `DescribeConfigsRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array or string length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_describe_configs_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_DESCRIBE_CONFIGS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 4;

    let resources_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..resources_count {
        let _resource_type = c.read_i8()?;
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let keys_count = if flexible {
            c.compact_array_count_nullable()?
        } else {
            c.legacy_array_count_nullable()?
        };
        for _ in 0..keys_count {
            if flexible {
                c.compact_string(false)?;
            } else {
                c.legacy_string(false)?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    let _include_synonyms = c.read_bool()?;
    if version >= 3 {
        let _include_documentation = c.read_bool()?;
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `AlterConfigsRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array or string length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_alter_configs_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_ALTER_CONFIGS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 2;

    let resources_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..resources_count {
        let _resource_type = c.read_i8()?;
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let configs_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..configs_count {
            if flexible {
                c.compact_string(false)?;
                c.compact_string(true)?;
                c.tagged_fields()?;
            } else {
                c.legacy_string(false)?;
                c.legacy_string(true)?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    let _validate_only = c.read_bool()?;
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `IncrementalAlterConfigsRequest::decode` walks.
///
/// # Errors
///
/// Returns an error when a declared array or string length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_incremental_alter_configs_shape(
    version: i16,
    body: &Bytes,
    max_frame_size: usize,
) -> Result<()> {
    guard_version(API_KEY_INCREMENTAL_ALTER_CONFIGS, version)?;
    let mut c = ShapeCursor::new(body.clone(), max_frame_size);
    let flexible = version >= 1;

    let resources_count = if flexible {
        c.compact_array_count()?
    } else {
        c.legacy_array_count()?
    };
    for _ in 0..resources_count {
        let _resource_type = c.read_i8()?;
        if flexible {
            c.compact_string(false)?;
        } else {
            c.legacy_string(false)?;
        }
        let configs_count = if flexible {
            c.compact_array_count()?
        } else {
            c.legacy_array_count()?
        };
        for _ in 0..configs_count {
            if flexible {
                c.compact_string(false)?;
                let _config_operation = c.read_i8()?;
                c.compact_string(true)?;
                c.tagged_fields()?;
            } else {
                c.legacy_string(false)?;
                let _config_operation = c.read_i8()?;
                c.legacy_string(true)?;
            }
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    let _validate_only = c.read_bool()?;
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// `DescribeAcls` carries a fixed-shape filter: four enums and three nullable strings.
///
/// No arrays and nothing echoed into the response, so there is no amplification to project. The
/// walk exists to reject a truncated filter before `kafka_protocol` reads past the frame.
///
/// # Errors
///
/// Returns an error when a declared string length does not fit the remaining frame.
pub fn validate_describe_acls_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_DESCRIBE_ACLS, version)?;
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    let flexible = version >= 2;
    let _resource_type_filter = c.read_i8()?;
    if flexible {
        c.compact_string(true)?;
    } else {
        c.legacy_string(true)?;
    }
    let _pattern_type_filter = c.read_i8()?;
    if flexible {
        c.compact_string(true)?;
        c.compact_string(true)?;
    } else {
        c.legacy_string(true)?;
        c.legacy_string(true)?;
    }
    let _operation = c.read_i8()?;
    let _permission_type = c.read_i8()?;
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// Mirrors the field order `DescribeClusterRequest::decode` walks. Every version is flexible.
///
/// Fixed-width fields only, and the response echoes none of them, so the walk exists to bound
/// the tagged fields before `kafka_protocol` reads them.
///
/// # Errors
///
/// Returns an error when a tagged field's declared length does not fit the remaining frame.
pub fn validate_describe_cluster_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_DESCRIBE_CLUSTER, version)?;
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    let _include_cluster_authorized_operations = c.read_bool()?;
    if version >= 1 {
        let _endpoint_type = c.read_i8()?;
    }
    if version >= 2 {
        let _include_fenced_brokers = c.read_bool()?;
    }
    c.tagged_fields()?;
    Ok(())
}

/// Mirrors the field order `DescribeLogDirsRequest::decode` walks. v5 has the v4 layout.
///
/// `Topics` is nullable: null asks for every topic. The response lists only the partitions that
/// exist, so its size follows the catalog and not this body, and no response budget applies.
///
/// # Errors
///
/// Returns an error when a declared array or string length cannot fit in the bytes remaining
/// in the frame, or the body is truncated or malformed in a way that cannot be walked.
pub fn validate_describe_log_dirs_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_DESCRIBE_LOG_DIRS, version)?;
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    let flexible = version >= 2;
    let topics_count = if flexible {
        c.compact_array_count_nullable()?
    } else {
        c.legacy_array_count_nullable()?
    };
    for _ in 0..topics_count {
        let partitions_count = if flexible {
            c.compact_string(false)?;
            c.compact_array_count()?
        } else {
            c.legacy_string(false)?;
            c.legacy_array_count()?
        };
        for _ in 0..partitions_count {
            let _partition = c.read_i32()?;
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    if flexible {
        c.tagged_fields()?;
    }
    Ok(())
}

/// `SaslHandshake` carries one non-nullable string, the mechanism name.
///
/// The message is never flexible, so v0 and v1 share this shape. The connection loop reads the
/// mechanism name out of every handshake body before the SASL state machine decides.
///
/// # Errors
///
/// Returns an error when the declared string length does not fit the remaining frame.
pub fn validate_sasl_handshake_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_SASL_HANDSHAKE, version)?;
    // No response-size guard: the response echoes a fixed mechanism list, never anything decoded
    // from this body, so nothing here can amplify.
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    c.legacy_string(false)?;
    Ok(())
}

/// `SaslAuthenticate` carries one non-nullable bytes field, the mechanism token.
///
/// # Errors
///
/// Returns [`KafkaWireError::FrameTooLarge`] when the body exceeds this module's
/// `MAX_SASL_AUTH_BYTES` cap, or an error when the declared length does not fit the remaining
/// frame.
pub fn validate_sasl_authenticate_shape(version: i16, body: &Bytes) -> Result<()> {
    guard_version(API_KEY_SASL_AUTHENTICATE, version)?;
    if body.len() > MAX_SASL_AUTH_BYTES {
        return Err(KafkaWireError::FrameTooLarge {
            max_bytes: MAX_SASL_AUTH_BYTES,
            actual_bytes: body.len(),
        });
    }
    let mut c = ShapeCursor::new(body.clone(), usize::MAX);
    if version >= 2 {
        c.compact_bytes(false)?;
        c.tagged_fields()?;
    } else {
        c.legacy_bytes(false)?;
    }
    Ok(())
}

/// One `OffsetFetch` topic list: each topic's name and its partition indexes.
fn walk_offset_fetch_topics(
    c: &mut ShapeCursor,
    topics_count: usize,
    flexible: bool,
) -> Result<()> {
    for _ in 0..topics_count {
        let partitions_count = if flexible {
            c.compact_string(false)?;
            c.compact_array_count()?
        } else {
            c.legacy_string(false)?;
            c.legacy_array_count()?
        };
        for _ in 0..partitions_count {
            let _partition_index = c.read_i32()?;
        }
        if flexible {
            c.tagged_fields()?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code decodes a body only to prove that kafka_protocol accepts it"
)]
mod tests {
    use bytes::BytesMut;
    use kafka_protocol::messages::{
        DeleteGroupsRequest, DescribeGroupsRequest, LeaveGroupRequest, ListGroupsRequest,
        OffsetCommitRequest, OffsetDeleteRequest, OffsetFetchRequest,
    };

    use super::*;
    use crate::codec::decode_exhaustive;
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use kafka_protocol::messages::{ProduceRequest, TopicName};
    use kafka_protocol::protocol::{Encodable, StrBytes};

    const TEST_MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

    #[test]
    fn describe_acls_v1_with_all_strings_present_accepted() {
        // Both wire fixtures null every string, so without this the walk's string readers ran in
        // no test, which is exactly where a byte-count desync hides.
        let body = Bytes::from_static(&[
            0x02, // resource_type_filter
            0x00, 0x01, b'x', // resource_name_filter
            0x03, // pattern_type_filter
            0x00, 0x04, b'U', b's', b'e', b'r', // principal_filter
            0x00, 0x01, b'*', // host_filter
            0x03, // operation
            0x03, // permission_type
        ]);
        assert!(validate_describe_acls_shape(1, &body).is_ok());
    }

    #[test]
    fn describe_acls_v3_compact_strings_accepted() {
        let body = Bytes::from_static(&[
            0x02, // resource_type_filter
            0x02, b'x', // compact name, len + 1
            0x03, // pattern_type_filter
            0x05, b'U', b's', b'e', b'r', // compact principal
            0x02, b'*', // compact host
            0x03, // operation
            0x03, // permission_type
            0x00, // tagged fields
        ]);
        assert!(validate_describe_acls_shape(3, &body).is_ok());
    }

    #[test]
    fn describe_acls_declared_string_past_the_frame_rejected() {
        let body = Bytes::from_static(&[0x02, 0x00, 0x40, b'x', b'y']);
        assert!(validate_describe_acls_shape(1, &body).is_err());
    }

    #[test]
    fn describe_acls_truncated_after_the_filter_rejected() {
        // Every string null, then nothing where the two trailing enums belong.
        let body = Bytes::from_static(&[0x02, 0xFF, 0xFF, 0x03, 0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(validate_describe_acls_shape(1, &body).is_err());
    }

    #[test]
    fn sasl_handshake_well_formed_mechanism_accepted() {
        let body = Bytes::from_static(&[0x00, 0x05, b'P', b'L', b'A', b'I', b'N']);
        assert!(validate_sasl_handshake_shape(1, &body).is_ok());
    }

    #[test]
    fn sasl_handshake_declared_length_past_the_frame_rejected() {
        // Claims a 16-byte mechanism name in a 2-byte body.
        let body = Bytes::from_static(&[0x00, 0x10, b'P', b'L']);
        assert!(validate_sasl_handshake_shape(1, &body).is_err());
    }

    #[test]
    fn sasl_handshake_null_mechanism_rejected() {
        // -1 is the null marker, and the field is not nullable.
        let body = Bytes::from_static(&[0xFF, 0xFF]);
        assert!(validate_sasl_handshake_shape(1, &body).is_err());
    }

    #[test]
    fn sasl_authenticate_well_formed_token_accepted() {
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x03, 0x00, b'a', 0x00]);
        assert!(validate_sasl_authenticate_shape(1, &body).is_ok());
    }

    #[test]
    fn sasl_authenticate_v2_compact_token_accepted() {
        // Compact bytes: varint(len + 1), then the token, then the tagged-fields byte.
        let body = Bytes::from_static(&[0x04, 0x00, b'a', 0x00, 0x00]);
        assert!(validate_sasl_authenticate_shape(2, &body).is_ok());
    }

    #[test]
    fn sasl_authenticate_declared_length_past_the_frame_rejected() {
        let body = Bytes::from_static(&[0x00, 0x00, 0x10, 0x00, 0x01]);
        assert!(validate_sasl_authenticate_shape(1, &body).is_err());
    }

    /// The cap exists because this is the one frame an unauthenticated connection can send
    /// repeatedly. It must be refused on the body length alone, before any field is walked.
    #[test]
    fn sasl_authenticate_oversized_body_rejected_before_walking_it() {
        let mut oversized = BytesMut::with_capacity(MAX_SASL_AUTH_BYTES + 8);
        oversized.extend_from_slice(&u32::try_from(MAX_SASL_AUTH_BYTES).unwrap().to_be_bytes());
        oversized.resize(MAX_SASL_AUTH_BYTES + 8, b'A');
        let body = oversized.freeze();
        assert!(matches!(
            validate_sasl_authenticate_shape(1, &body),
            Err(KafkaWireError::FrameTooLarge { .. })
        ));
    }

    #[test]
    fn sasl_authenticate_at_the_cap_is_still_walked_not_rejected_on_size() {
        // Exactly at the cap must not trip the size guard, or the boundary is off by one.
        let mut at_cap = BytesMut::with_capacity(MAX_SASL_AUTH_BYTES);
        let token_len = MAX_SASL_AUTH_BYTES - 4;
        at_cap.extend_from_slice(&u32::try_from(token_len).unwrap().to_be_bytes());
        at_cap.resize(MAX_SASL_AUTH_BYTES, b'A');
        let body = at_cap.freeze();
        assert_eq!(body.len(), MAX_SASL_AUTH_BYTES);
        assert!(validate_sasl_authenticate_shape(1, &body).is_ok());
    }

    /// The two payloads reproduced in review, verbatim: both must be rejected before reaching
    /// `kafka_protocol`, not merely rejected eventually.
    #[test]
    fn create_topics_v5_huge_topics_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_create_topics_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn metadata_v0_huge_topics_count_rejected() {
        let body = Bytes::from_static(&[0x7F, 0xFF, 0xFF, 0xFF]);
        assert!(validate_metadata_shape(0, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Every sibling guard carries a rejection POC; without one, short-circuiting this guard to
    /// `Ok(())` leaves the whole suite green, so nothing proved it rejected a hostile frame.
    #[test]
    fn init_producer_id_v5_huge_compact_string_rejected() {
        // Compact string length varint far past the frame: nothing follows it to read.
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_init_producer_id_shape(5, &body).is_err());
    }

    #[test]
    fn init_producer_id_v0_truncated_legacy_string_rejected() {
        // Declares 32767 bytes of transactional id, supplies none.
        let body = Bytes::from_static(&[0x7F, 0xFF]);
        assert!(validate_init_producer_id_shape(0, &body).is_err());
    }

    #[test]
    fn init_producer_id_v5_null_transactional_id_accepted() {
        // Null compact string, transaction_timeout_ms, then the v3+ producer id/epoch pair
        // (both -1, "no producer id"), then tagged fields.
        let body = Bytes::from_static(&[
            0x00, // transactional_id: null compact string
            0x00, 0x00, 0x75, 0x30, // transaction_timeout_ms: 30000
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // producer_id: -1
            0xFF, 0xFF, // producer_epoch: -1
            0x00, // tagged fields
        ]);
        assert!(validate_init_producer_id_shape(5, &body).is_ok());
    }

    #[test]
    fn metadata_v0_null_array_all_topics_accepted() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF]); // -1: all topics
        assert!(validate_metadata_shape(0, &body, TEST_MAX_FRAME_SIZE).is_ok());
    }

    /// Reviewed POC: a 5-byte varint whose first byte is a 10-byte-reader-only artifact (`0x81`
    /// followed by eight `0x80` continuation bytes then a `0x00` terminator) used to desync this
    /// cursor from `kafka_protocol`'s actual 5-byte-max `UnsignedVarInt::decode` - this guard
    /// would consume all 10 bytes as one (small) varint while the crate consumes only the first
    /// 5, leaving the crate to read `FF FF FF FF 0F` (`u32::MAX`) as the real topics count a few
    /// bytes later, an allocation the guard never saw coming because it was validating the wrong
    /// bytes. `read_varint` now reads at most 5 bytes, exactly matching the crate, so this frame
    /// must be rejected here - not accepted here and crash 5 bytes further into the real decode.
    #[test]
    fn produce_v9_desync_varint_poc_rejected() {
        let body = Bytes::from_static(&[
            0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
            0x00, // 10-byte over-long varint
            0x00, // acks high byte (never reached by the fixed reader)
            0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // u32::MAX topics count, 5-byte varint
            0x01, 0x00,
        ]);
        assert!(validate_produce_shape(9, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Same desync class as `produce_v9_desync_varint_poc_rejected`, via `CreateTopics`'s own
    /// `compact_string`/`compact_array_count` path.
    #[test]
    fn create_topics_v5_desync_varint_poc_rejected() {
        let body = Bytes::from_static(&[
            0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
            0x00, // 10-byte over-long varint
            0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // u32::MAX topics count, 5-byte varint
        ]);
        assert!(validate_create_topics_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Same POC class as `create_topics_v5_huge_topics_count_rejected`, against
    /// `validate_delete_topics_shape`'s own `topic_names` compact array count.
    #[test]
    fn delete_topics_v5_huge_topic_names_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_delete_topics_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Same desync class as `create_topics_v5_desync_varint_poc_rejected`: a 5-byte over-long
    /// varint consumed as the (empty) `topic_names` count, matching `kafka_protocol`'s own 5-byte
    /// cap. `DeleteTopics` has one fewer field than `CreateTopics` between the array and the
    /// request's tagged fields (`timeout_ms` only, no `validate_only`), so the padding here is
    /// four bytes, not five, to land the huge trailing varint on the tagged-fields count instead.
    #[test]
    fn delete_topics_v5_desync_varint_poc_rejected() {
        let body = Bytes::from_static(&[
            0x81, 0x80, 0x80, 0x80, 0x80, // 5-byte over-long varint, decodes to count 0
            0x00, 0x00, 0x00, 0x00, // timeout_ms
            0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // u32::MAX read as the tagged-fields count
        ]);
        assert!(validate_delete_topics_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Legacy (non-flexible) shape: a declared topic-name length with nothing behind it. Covers
    /// the `legacy_string` branch `validate_delete_topics_shape` walks below v4, which the two
    /// flexible-only POCs above never reach.
    #[test]
    fn delete_topics_v1_truncated_legacy_topic_name_rejected() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // topic_names: legacy array count = 1
            0x03, 0xE8, // first name's declared length: 1000, no bytes follow
        ]);
        assert!(validate_delete_topics_shape(1, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Same POC class as `delete_topics_v5_huge_topic_names_count_rejected`, against
    /// `validate_create_partitions_shape`'s own `topics` compact array count.
    #[test]
    fn create_partitions_v3_huge_topics_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_create_partitions_shape(3, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// The nested `broker_ids` count: one topic with one assignment whose replica list claims
    /// more entries than the frame holds.
    #[test]
    fn create_partitions_v3_huge_broker_ids_count_rejected() {
        let body = Bytes::from_static(&[
            0x02, // topics: one entry
            0x07, b'o', b'r', b'd', b'e', b'r', b's', // name
            0x00, 0x00, 0x00, 0x02, // count
            0x02, // assignments: one entry
            0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // u32::MAX broker ids
        ]);
        assert!(validate_create_partitions_shape(3, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Legacy shape: a declared topic-name length with nothing behind it, the `legacy_string`
    /// branch below v2.
    #[test]
    fn create_partitions_v0_truncated_legacy_topic_name_rejected() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // topics: legacy array count = 1
            0x03, 0xE8, // first name's declared length: 1000, no bytes follow
        ]);
        assert!(validate_create_partitions_shape(0, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// The shape every client sends for `NewPartitions.increaseTo(n)`: one topic, a null
    /// assignments array, at both wire encodings.
    #[test]
    fn create_partitions_well_formed_requests_accepted() {
        let flexible = Bytes::from_static(&[
            0x02, // topics: one entry
            0x07, b'o', b'r', b'd', b'e', b'r', b's', // name
            0x00, 0x00, 0x00, 0x03, // count
            0x00, // assignments: null
            0x00, // topic tagged fields
            0x00, 0x00, 0x13, 0x88, // timeout_ms
            0x00, // validate_only
            0x00, // request tagged fields
        ]);
        assert!(validate_create_partitions_shape(3, &flexible, TEST_MAX_FRAME_SIZE).is_ok());

        let legacy = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // topics: one entry
            0x00, 0x06, b'o', b'r', b'd', b'e', b'r', b's', // name
            0x00, 0x00, 0x00, 0x03, // count
            0xFF, 0xFF, 0xFF, 0xFF, // assignments: null
            0x00, 0x00, 0x13, 0x88, // timeout_ms
            0x00, // validate_only
        ]);
        assert!(validate_create_partitions_shape(0, &legacy, TEST_MAX_FRAME_SIZE).is_ok());
    }

    /// A present assignment list, so the nested `broker_ids` walk and its tagged fields are
    /// consumed at the right offsets and the trailer still lines up.
    #[test]
    fn create_partitions_v3_with_an_assignment_accepted() {
        let body = Bytes::from_static(&[
            0x02, // topics: one entry
            0x07, b'o', b'r', b'd', b'e', b'r', b's', // name
            0x00, 0x00, 0x00, 0x02, // count
            0x02, // assignments: one entry
            0x02, // broker_ids: one entry
            0x00, 0x00, 0x00, 0x01, // broker id 1
            0x00, // assignment tagged fields
            0x00, // topic tagged fields
            0x00, 0x00, 0x13, 0x88, // timeout_ms
            0x01, // validate_only
            0x00, // request tagged fields
        ]);
        assert!(validate_create_partitions_shape(3, &body, TEST_MAX_FRAME_SIZE).is_ok());
    }

    /// Reviewed POC (C2): 1 topic x 65,535 partitions was within the *old* 65,536 cumulative
    /// budget - no single array count exceeded `MAX_COLLECTION_LEN`, only their product did -
    /// and drove a 393 KB request to a 2.16 MB response built by one synchronous,
    /// non-yielding call. Pins the fix: the same shape, sized to exceed the new 4,096 budget by
    /// one, must be rejected by the cumulative element charge specifically - filler bytes are
    /// present so the earlier "count exceeds remaining bytes" check can't short-circuit before
    /// the budget check runs.
    #[test]
    fn element_budget_rejects_cumulative_amplification_poc() {
        let mut body = Vec::new();
        body.push(0x00); // compact null transactional_id
        body.extend_from_slice(&1i16.to_be_bytes()); // acks
        body.extend_from_slice(&1000i32.to_be_bytes()); // timeout_ms
        body.push(0x02); // one topic (N+1=2)
        body.push(0x02); // topic name length 1 (N+1=2)
        body.push(b't');
        // partitions count varint(4098) = 4097 partitions: one more than the whole request's
        // remaining budget (4096 - 1 already charged for the topic = 4095).
        body.extend_from_slice(&[0x82, 0x20]);
        body.extend(std::iter::repeat_n(0u8, 4097)); // filler, not parsed as elements
        assert!(validate_produce_shape(9, &Bytes::from(body), TEST_MAX_FRAME_SIZE).is_err());
    }

    /// Companion to the element-budget POC above: few elements (well within 4,096) but one
    /// echoed string long enough alone to blow a small `max_frame_size` - the element-count
    /// budget has nothing to say about this shape, only the response-size projection catches
    /// it. Confirms the two guards are covering genuinely different amplification vectors, not
    /// duplicating each other.
    #[test]
    fn response_size_guard_rejects_long_echoed_string_within_element_budget() {
        let mut body = Vec::new();
        body.push(0x02); // one topic (N+1=2)
        let name_len = 2000usize;
        body.extend_from_slice(&[0xD1, 0x0F]); // compact string length varint(2001) = 2000 bytes
        body.extend(std::iter::repeat_n(b'x', name_len));
        body.extend_from_slice(&3i32.to_be_bytes()); // num_partitions
        body.extend_from_slice(&1i16.to_be_bytes()); // replication_factor
        body.push(0x01); // empty assignments (N+1=1)
        body.push(0x01); // empty configs (N+1=1)
        body.push(0x00); // topic tagged fields (empty)
        body.extend_from_slice(&5000i32.to_be_bytes()); // timeout_ms
        body.push(0x01); // validate_only = true
        body.push(0x00); // request tagged fields (empty)

        let small_max_frame = 1000; // smaller than the 2,000-byte topic name alone
        assert!(validate_create_topics_shape(5, &Bytes::from(body), small_max_frame).is_err());
    }

    /// `read_varint` must stop after exactly 5 bytes even when the 5th byte still has its
    /// continuation bit set (`kafka_protocol`'s own behavior - see `read_varint`'s doc) rather
    /// than erroring or reading further; the 6th+ bytes belong to whatever field comes next.
    #[test]
    fn read_varint_stops_at_five_bytes_matching_kafka_protocol() {
        let mut c = ShapeCursor::new(
            Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x2A]),
            TEST_MAX_FRAME_SIZE,
        );
        let value = c
            .read_varint()
            .expect("5-byte varint with trailing continuation bit");
        assert_eq!(
            value, 0xFFFF_FFFF,
            "must match kafka_protocol's own u32 truncation"
        );
        assert_eq!(
            c.remaining(),
            1,
            "must consume exactly 5 bytes, leaving the 6th for the next field"
        );
    }

    #[test]
    fn produce_v3_well_formed_empty_topics_accepted() {
        let mut body = Vec::new();
        body.extend_from_slice(&(-1i16).to_be_bytes()); // null transactional_id
        body.extend_from_slice(&1i16.to_be_bytes()); // acks
        body.extend_from_slice(&1000i32.to_be_bytes()); // timeout_ms
        body.extend_from_slice(&0i32.to_be_bytes()); // empty topics
        assert!(validate_produce_shape(3, &Bytes::from(body), TEST_MAX_FRAME_SIZE).is_ok());
    }

    #[test]
    fn fetch_v4_huge_topics_count_rejected() {
        let mut body = Vec::new();
        body.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
        body.extend_from_slice(&100i32.to_be_bytes()); // max_wait_ms
        body.extend_from_slice(&1i32.to_be_bytes()); // min_bytes
        body.extend_from_slice(&1024i32.to_be_bytes()); // max_bytes (v3+)
        body.push(0); // isolation_level (v4+)
        body.extend_from_slice(&i32::MAX.to_be_bytes()); // topics count: impossible
        assert!(validate_fetch_shape(4, &Bytes::from(body), TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn list_offsets_v6_flexible_huge_topics_count_rejected() {
        let mut body = Vec::new();
        body.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
        body.push(0); // isolation_level
        body.push(0xFF); // varint continuation bytes claiming a huge count
        body.push(0xFF);
        body.push(0xFF);
        body.push(0xFF);
        body.push(0x0F);
        assert!(validate_list_offsets_shape(6, &Bytes::from(body), TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn api_versions_v0_empty_body_accepted() {
        assert!(validate_api_versions_shape(0, &Bytes::new()).is_ok());
    }

    #[test]
    fn api_versions_v3_truncated_rejected() {
        assert!(validate_api_versions_shape(3, &Bytes::new()).is_err());
    }

    // ── Consumer group coordination validators ──────────────────────────────

    /// A `JoinGroup` v6 body carrying one protocol with `metadata` bytes of `metadata_len`.
    fn join_group_v6_body(metadata_len: usize) -> Bytes {
        let mut body = vec![
            0x02, b'g', // group_id "g"
            0x00, 0x00, 0x27, 0x10, // session_timeout_ms
            0x00, 0x00, 0x4E, 0x20, // rebalance_timeout_ms
            0x01, // member_id ""
            0x00, // group_instance_id null
            0x09, b'c', b'o', b'n', b's', b'u', b'm', b'e', b'r', // protocol_type
            0x02, // protocols count 1
            0x06, b'r', b'a', b'n', b'g', b'e', // protocol name
        ];
        let mut length = metadata_len + 1;
        while length >= 0x80 {
            body.push(u8::try_from(length & 0x7F).expect("masked to 7 bits") | 0x80);
            length >>= 7;
        }
        body.push(u8::try_from(length).expect("below 0x80 after the loop"));
        body.extend(std::iter::repeat_n(0xAB, metadata_len));
        body.push(0x00); // protocol tagged fields
        body.push(0x00); // request tagged fields
        Bytes::from(body)
    }

    #[test]
    fn find_coordinator_v4_huge_key_count_rejected() {
        let body = Bytes::from_static(&[0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_find_coordinator_shape(4, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn find_coordinator_v4_single_key_accepted() {
        let body = Bytes::from_static(&[0x00, 0x02, 0x02, b'g', 0x00]);
        assert!(validate_find_coordinator_shape(4, &body, TEST_MAX_FRAME_SIZE).is_ok());
    }

    #[test]
    fn join_group_v6_huge_group_id_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_join_group_shape(6, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn join_group_v6_minimal_body_accepted() {
        let body = join_group_v6_body(2);
        assert!(validate_join_group_shape(6, &body, TEST_MAX_FRAME_SIZE).is_ok());
    }

    /// Subscription metadata is echoed to the group leader, so unlike Produce's `records` it has
    /// to count against the projected response size. Charging it is the only thing separating
    /// this frame from the accepted one above.
    #[test]
    fn join_group_metadata_is_charged_against_the_response_budget() {
        let body = join_group_v6_body(4_096);
        assert!(validate_join_group_shape(6, &body, 8 * 1024 * 1024).is_ok());
        assert!(validate_join_group_shape(6, &body, 1_024).is_err());
    }

    #[test]
    fn heartbeat_v4_huge_group_id_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_heartbeat_shape(4, &body).is_err());
    }

    #[test]
    fn heartbeat_v4_minimal_body_accepted() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // generation_id
            0x02, b'm', // member_id
            0x00, // group_instance_id null
            0x00, // tagged fields
        ]);
        assert!(validate_heartbeat_shape(4, &body).is_ok());
    }

    #[test]
    fn sync_group_v5_huge_assignment_count_rejected() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // generation_id
            0x02, b'm', // member_id
            0x00, // group_instance_id null
            0x00, // protocol_type null
            0x00, // protocol_name null
            0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // assignments count
        ]);
        assert!(validate_sync_group_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn sync_group_v5_minimal_body_accepted() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // generation_id
            0x02, b'm', // member_id
            0x00, // group_instance_id null
            0x00, // protocol_type null
            0x00, // protocol_name null
            0x02, // assignments count 1
            0x02, b'm', // assignment member_id
            0x03, 0x01, 0x02, // assignment bytes
            0x00, // entry tagged fields
            0x00, // request tagged fields
        ]);
        assert!(validate_sync_group_shape(5, &body, TEST_MAX_FRAME_SIZE).is_ok());
    }

    fn leave_group_v4_body(member_id_len: usize) -> Bytes {
        let mut body = vec![0x02, b'g', 0x02]; // group_id, members: 1
        let mut length = member_id_len + 1;
        while length >= 0x80 {
            body.push(u8::try_from(length & 0x7F).expect("masked to 7 bits") | 0x80);
            length >>= 7;
        }
        body.push(u8::try_from(length).expect("below 0x80 after the loop"));
        body.extend(std::iter::repeat_n(b'm', member_id_len));
        body.push(0x00); // group_instance_id null
        body.push(0x00); // member tagged fields
        body.push(0x00); // request tagged fields
        Bytes::from(body)
    }

    fn assert_decodes(version: i16, body: &Bytes) {
        decode_exhaustive::<LeaveGroupRequest>(version, body.clone())
            .expect("kafka_protocol must agree the body is well formed");
    }

    #[test]
    fn leave_group_v5_huge_members_count_rejected() {
        let body = Bytes::from_static(&[0x02, b'g', 0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_leave_group_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn leave_group_v0_minimal_body_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x01, b'g', // group_id
            0x00, 0x01, b'm', // member_id
        ]);
        assert!(validate_leave_group_shape(0, &body, TEST_MAX_FRAME_SIZE).is_ok());
        assert_decodes(0, &body);
    }

    #[test]
    fn leave_group_v3_null_group_instance_id_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x01, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // members: 1
            0x00, 0x01, b'm', // member_id
            0xFF, 0xFF, // group_instance_id null
        ]);
        assert!(validate_leave_group_shape(3, &body, TEST_MAX_FRAME_SIZE).is_ok());
        assert_decodes(3, &body);
    }

    /// `reason` arrives at v5. Reading it at v4 would swallow each member's tagged-fields byte
    /// and walk the rest of the frame out of step with the decoder.
    #[test]
    fn leave_group_v4_two_members_accepted() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x03, // members: 2
            0x02, b'a', 0x00, 0x00, // member_id, group_instance_id null, tagged fields
            0x02, b'b', 0x00, 0x00, // member_id, group_instance_id null, tagged fields
            0x00, // request tagged fields
        ]);
        assert!(validate_leave_group_shape(4, &body, TEST_MAX_FRAME_SIZE).is_ok());
        assert_decodes(4, &body);
    }

    /// From v3 every member id is echoed back, so it has to count against the response size.
    #[test]
    fn leave_group_member_strings_are_charged_against_the_response_budget() {
        let body = leave_group_v4_body(4_096);
        assert_decodes(4, &body);
        assert!(validate_leave_group_shape(4, &body, 8 * 1024 * 1024).is_ok());
        assert!(validate_leave_group_shape(4, &body, 1_024).is_err());
    }

    /// `validate_describe_configs_shape` and `validate_alter_configs_shape` had no POC of their
    /// own before this - every sibling guard above pins a rejection for both the legacy
    /// (`i32`) and flexible (compact varint) count forms, and these two never did.
    #[test]
    fn describe_configs_v1_huge_legacy_count_rejected() {
        let body = Bytes::from_static(&[0x7F, 0xFF, 0xFF, 0xFF]);
        assert!(validate_describe_configs_shape(1, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// The flexible (v4+) sibling of the legacy test above: a huge compact-array-count varint
    /// for `resources` on its own, exceeding `MAX_COLLECTION_LEN` regardless of what bytes
    /// remain in the frame.
    #[test]
    fn describe_configs_v4_huge_compact_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]); // u32::MAX, 5-byte varint
        assert!(validate_describe_configs_shape(4, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn alter_configs_v0_huge_legacy_count_rejected() {
        let body = Bytes::from_static(&[0x7F, 0xFF, 0xFF, 0xFF]);
        assert!(validate_alter_configs_shape(0, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// The flexible (v2+) sibling of the legacy test above: a huge compact-array-count varint
    /// for `resources` on its own, exceeding `MAX_COLLECTION_LEN` regardless of what bytes
    /// remain in the frame.
    #[test]
    fn alter_configs_v2_huge_compact_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]); // u32::MAX, 5-byte varint
        assert!(validate_alter_configs_shape(2, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn incremental_alter_configs_v0_huge_legacy_count_rejected() {
        let body = Bytes::from_static(&[0x7F, 0xFF, 0xFF, 0xFF]);
        assert!(validate_incremental_alter_configs_shape(0, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn incremental_alter_configs_v1_huge_compact_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]); // u32::MAX, 5-byte varint
        assert!(validate_incremental_alter_configs_shape(1, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    /// A config entry declaring a value longer than the frame is caught by the walk, at the
    /// nullable-string position that only this request has after the operation byte.
    #[test]
    fn incremental_alter_configs_v0_overlong_value_rejected() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // one resource
            0x02, // resource_type
            0x00, 0x01, b'a', // resource_name
            0x00, 0x00, 0x00, 0x01, // one config
            0x00, 0x01, b'k', // name
            0x00, // config_operation
            0x7F, 0xFF, // value length past the frame
        ]);
        assert!(validate_incremental_alter_configs_shape(0, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn describe_groups_v5_huge_group_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_describe_groups_shape(5, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn describe_groups_v0_one_group_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // groups: 1
            0x00, 0x01, b'g', // group id
        ]);
        assert!(validate_describe_groups_shape(0, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<DescribeGroupsRequest>(0, body).expect("body matches the schema");
    }

    #[test]
    fn describe_groups_v5_one_group_accepted() {
        let body = Bytes::from_static(&[
            0x02, // groups: 1
            0x02, b'g', // group id
            0x00, // include_authorized_operations
            0x00, // tagged fields
        ]);
        assert!(validate_describe_groups_shape(5, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<DescribeGroupsRequest>(5, body).expect("body matches the schema");
    }

    #[test]
    fn list_groups_v0_empty_body_accepted() {
        let body = Bytes::new();
        assert!(validate_list_groups_shape(0, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<ListGroupsRequest>(0, body).expect("body matches the schema");
    }

    #[test]
    fn list_groups_v5_empty_filters_accepted() {
        let body = Bytes::from_static(&[
            0x01, // states_filter: empty
            0x01, // types_filter: empty
            0x00, // tagged fields
        ]);
        assert!(validate_list_groups_shape(5, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<ListGroupsRequest>(5, body).expect("body matches the schema");
    }

    #[test]
    fn list_groups_v4_huge_states_filter_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_list_groups_shape(4, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn delete_groups_v0_two_groups_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x02, // groups_names: 2
            0x00, 0x01, b'g', // first
            0x00, 0x02, b'g', b'2', // second
        ]);
        assert!(validate_delete_groups_shape(0, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<DeleteGroupsRequest>(0, body).expect("body matches the schema");
    }

    #[test]
    fn delete_groups_v2_one_group_accepted() {
        let body = Bytes::from_static(&[
            0x02, // groups_names: 1
            0x02, b'g', // group id
            0x00, // tagged fields
        ]);
        assert!(validate_delete_groups_shape(2, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<DeleteGroupsRequest>(2, body).expect("body matches the schema");
    }

    #[test]
    fn delete_groups_v2_huge_group_count_rejected() {
        let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_delete_groups_shape(2, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn offset_delete_v0_topic_with_partitions_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x01, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // topics: 1
            0x00, 0x01, b't', // name
            0x00, 0x00, 0x00, 0x02, // partitions: 2
            0x00, 0x00, 0x00, 0x00, // 0
            0x00, 0x00, 0x00, 0x01, // 1
        ]);
        assert!(validate_offset_delete_shape(0, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<OffsetDeleteRequest>(0, body).expect("body matches the schema");
    }

    #[test]
    fn offset_delete_v0_huge_partitions_count_rejected() {
        let body = Bytes::from_static(&[
            0x00, 0x01, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // topics: 1
            0x00, 0x01, b't', // name
            0x7F, 0xFF, 0xFF, 0xFF, // partitions count
        ]);
        assert!(validate_offset_delete_shape(0, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn offset_commit_v2_null_metadata_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x01, b'g', // group_id
            0xFF, 0xFF, 0xFF, 0xFF, // generation_id
            0x00, 0x00, // member_id
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // retention_time_ms
            0x00, 0x00, 0x00, 0x01, // topics: 1
            0x00, 0x01, b't', // name
            0x00, 0x00, 0x00, 0x01, // partitions: 1
            0x00, 0x00, 0x00, 0x00, // partition_index
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // committed_offset
            0xFF, 0xFF, // committed_metadata null
        ]);
        assert!(validate_offset_commit_shape(2, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<OffsetCommitRequest>(2, body).expect("kafka_protocol agrees");
    }

    #[test]
    fn offset_commit_v8_flexible_body_accepted() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // generation_id
            0x02, b'm', // member_id
            0x00, // group_instance_id null
            0x02, // topics: 1
            0x02, b't', // name
            0x02, // partitions: 1
            0x00, 0x00, 0x00, 0x00, // partition_index
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // committed_offset
            0xFF, 0xFF, 0xFF, 0xFF, // committed_leader_epoch
            0x01, // committed_metadata ""
            0x00, // partition tagged fields
            0x00, // topic tagged fields
            0x00, // request tagged fields
        ]);
        assert!(validate_offset_commit_shape(8, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<OffsetCommitRequest>(8, body).expect("kafka_protocol agrees");
    }

    #[test]
    fn offset_commit_v9_huge_partitions_count_rejected() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // generation_id
            0x02, b'm', // member_id
            0x00, // group_instance_id null
            0x02, // topics: 1
            0x02, b't', // name
            0xFF, 0xFF, 0xFF, 0xFF, 0x0F, // partitions count
        ]);
        assert!(validate_offset_commit_shape(9, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn offset_fetch_v1_partition_indexes_accepted() {
        let body = Bytes::from_static(&[
            0x00, 0x01, b'g', // group_id
            0x00, 0x00, 0x00, 0x01, // topics: 1
            0x00, 0x01, b't', // name
            0x00, 0x00, 0x00, 0x02, // partition_indexes: 2
            0x00, 0x00, 0x00, 0x00, // 0
            0x00, 0x00, 0x00, 0x01, // 1
        ]);
        assert!(validate_offset_fetch_shape(1, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<OffsetFetchRequest>(1, body).expect("kafka_protocol agrees");
    }

    #[test]
    fn offset_fetch_v7_null_topics_accepted() {
        let body = Bytes::from_static(&[
            0x02, b'g', // group_id
            0x00, // topics null: every committed offset
            0x01, // require_stable
            0x00, // tagged fields
        ]);
        assert!(validate_offset_fetch_shape(7, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<OffsetFetchRequest>(7, body).expect("kafka_protocol agrees");
    }

    #[test]
    fn offset_fetch_v9_group_with_member_accepted() {
        let body = Bytes::from_static(&[
            0x02, // groups: 1
            0x02, b'g', // group_id
            0x00, // member_id null
            0xFF, 0xFF, 0xFF, 0xFF, // member_epoch
            0x02, // topics: 1
            0x02, b't', // name
            0x02, // partition_indexes: 1
            0x00, 0x00, 0x00, 0x00, // 0
            0x00, // topic tagged fields
            0x00, // group tagged fields
            0x00, // require_stable
            0x00, // tagged fields
        ]);
        assert!(validate_offset_fetch_shape(9, &body, TEST_MAX_FRAME_SIZE).is_ok());
        decode_exhaustive::<OffsetFetchRequest>(9, body).expect("kafka_protocol agrees");
    }

    #[test]
    fn offset_fetch_v6_huge_topics_count_rejected() {
        let body = Bytes::from_static(&[0x02, b'g', 0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        assert!(validate_offset_fetch_shape(6, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn offset_fetch_v1_null_topics_rejected() {
        let body = Bytes::from_static(&[0x00, 0x01, b'g', 0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(validate_offset_fetch_shape(1, &body, TEST_MAX_FRAME_SIZE).is_err());
    }

    fn produce_v9_with_partitions(count: i32) -> Bytes {
        let partitions = (0..count)
            .map(|index| PartitionProduceData::default().with_index(index))
            .collect();
        let request = ProduceRequest::default()
            .with_acks(1)
            .with_timeout_ms(1000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("t")))
                    .with_partition_data(partitions),
            ]);
        let mut buf = BytesMut::new();
        request.encode(&mut buf, 9).unwrap();
        buf.freeze()
    }

    /// Pins [`MAX_REQUEST_ELEMENTS`] itself. The POC above also fails on a byte underflow once
    /// the budget check is gone, so only a well-formed body on each side of the budget proves
    /// the charge is what rejects it. One topic plus the partitions is the whole element count.
    #[test]
    fn element_budget_admits_the_cap_and_rejects_one_more() {
        let cap = i32::try_from(MAX_REQUEST_ELEMENTS).unwrap();
        let within = produce_v9_with_partitions(cap - 1);
        assert!(validate_produce_shape(9, &within, TEST_MAX_FRAME_SIZE).is_ok());
        let over = produce_v9_with_partitions(cap);
        let error = validate_produce_shape(9, &over, TEST_MAX_FRAME_SIZE).unwrap_err();
        assert!(
            matches!(error, KafkaWireError::TooManyElements { .. }),
            "{error}"
        );
        assert!(error.to_string().contains("element budget"), "{error}");
    }
}
