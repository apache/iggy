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

//! Consensus group-id packing constants.
//!
//! Clients send no group or namespace at all -- the server derives the
//! target from the operation and the request payload, stamps it into
//! `RoutedRequestHeader.group` at the dispatch boundary, and every internal
//! layer (sharding hash, consensus demux, repair replay) routes on that
//! stamped value. How stream/topic/partition triples pack into the `u64`
//! is therefore a server-side agreement between the resolver and the
//! sharding layer; the single source of truth lives here in the wire-format
//! crate both already depend on.

/// Only the HIGHEST field widens for free.
///
/// `STREAM_SHIFT` derives from `TOPIC_SHIFT + TOPIC_BITS`, so growing
/// `MAX_STREAMS` leaves packed values bit-identical. Growing the others shifts
/// the fields above them and rewrites every group id on the wire, needing a
/// version fence and a re-shard.
pub const MAX_STREAMS: usize = 1 << 20;
/// Topic ids of a stream are below this value.
pub const MAX_TOPICS: usize = 4096;
/// Partition ids of a topic are below this value.
pub const MAX_PARTITIONS: usize = 1_000_000;

/// Bits needed to write `n` in binary, at least 1.
#[must_use]
pub const fn bits_required(mut n: u64) -> u32 {
    if n == 0 {
        return 1;
    }
    let mut b = 0;
    while n > 0 {
        b += 1;
        n >>= 1;
    }
    b
}

/// Width of the stream id field of a packed group id: 20 bits.
pub const STREAM_BITS: u32 = bits_required((MAX_STREAMS - 1) as u64);
/// Width of the topic id field of a packed group id: 12 bits.
pub const TOPIC_BITS: u32 = bits_required((MAX_TOPICS - 1) as u64);
/// Width of the partition id field of a packed group id: 20 bits.
pub const PARTITION_BITS: u32 = bits_required((MAX_PARTITIONS - 1) as u64);

/// Bit position of the partition id field: the lowest bits.
pub const PARTITION_SHIFT: u32 = 0;
/// Bit position of the topic id field, above the partition id.
pub const TOPIC_SHIFT: u32 = PARTITION_SHIFT + PARTITION_BITS;
/// Bit position of the stream id field, above the topic id.
pub const STREAM_SHIFT: u32 = TOPIC_SHIFT + TOPIC_BITS;

/// Mask of the partition id field after the shift. It admits ids up to `2^20 - 1`, more than
/// [`MAX_PARTITIONS`] allows, so bound checks compare against [`MAX_PARTITIONS`].
pub const PARTITION_MASK: u64 = (1u64 << PARTITION_BITS) - 1;
/// Mask of the topic id field after the shift.
pub const TOPIC_MASK: u64 = (1u64 << TOPIC_BITS) - 1;
/// Mask of the stream id field after the shift.
pub const STREAM_MASK: u64 = (1u64 << STREAM_BITS) - 1;

/// Pack a valid stream, topic and partition into the namespace used for migration fences.
/// Returns `None` if any id exceeds its supported range.
#[must_use]
pub const fn partition_namespace(stream_id: u32, topic_id: u32, partition_id: u32) -> Option<u64> {
    if stream_id as usize >= MAX_STREAMS
        || topic_id as usize >= MAX_TOPICS
        || partition_id as usize >= MAX_PARTITIONS
    {
        return None;
    }
    Some(
        ((stream_id as u64) << STREAM_SHIFT)
            | ((topic_id as u64) << TOPIC_SHIFT)
            | ((partition_id as u64) << PARTITION_SHIFT),
    )
}

/// Total bits used by the packed namespace layout (stream | topic | partition).
/// Any `u64` whose set bits all sit within this range is a legal packable namespace.
pub const PACKED_NAMESPACE_BITS: u32 = STREAM_BITS + TOPIC_BITS + PARTITION_BITS;

/// Largest `u64` value producible by the packed layout.
/// Equivalent to `(1 << PACKED_NAMESPACE_BITS) - 1`.
pub const PACKED_NAMESPACE_MAX: u64 = (1u64 << PACKED_NAMESPACE_BITS) - 1;

/// Reserved consensus GROUP id for the cluster's metadata plane.
///
/// The group-id space is not a free namespace: values inside the packed
/// range are partition groups (the packed stream-topic-partition key), the
/// top bit is the control plane, and 0 is "unset", legal only on client
/// request headers. The packed layout uses only bits
/// `0..PACKED_NAMESPACE_BITS` (compile-asserted below), so the top bit is
/// unreachable from any packed value and routers distinguish metadata's
/// single global consensus group from per-partition groups by value alone.
/// Reserving the BOTTOM of the range instead (Redpanda's raft group 0)
/// only works for allocated ids; ours are derived, and packed 0 is the
/// legal partition `(0, 0, 0)`.
pub const METADATA_GROUP: u64 = 1u64 << 63;

// Compile-time invariants. Bumping `MAX_STREAMS`/`MAX_TOPICS`/`MAX_PARTITIONS`
// past the values here would silently collapse the sentinel-above-packed-range
// guarantee and route writes to the wrong shard; the assertions guard against
// that in every build (release included), not only under `cargo test`.
const _: () = {
    assert!(METADATA_GROUP > PACKED_NAMESPACE_MAX);
    assert!(PACKED_NAMESPACE_BITS == STREAM_BITS + TOPIC_BITS + PARTITION_BITS);
    assert!(PACKED_NAMESPACE_MAX == (1u64 << PACKED_NAMESPACE_BITS) - 1);
    // Guards the ENCODING: any width change re-encodes every group id on the wire.
    assert!(STREAM_BITS == 20 && TOPIC_BITS == 12 && PARTITION_BITS == 20);
    // Guards the ADMITTED SET. `bits_required` rounds up, so narrowing a maximum
    // inside its current width keeps the widths (and the assert above) intact
    // while turning already-committed ids above the new ceiling into a panic.
    assert!(MAX_STREAMS == 1 << 20 && MAX_TOPICS == 4096 && MAX_PARTITIONS == 1_000_000);
};

// `PARTITION_MASK` admits 48,576 ids `MAX_PARTITIONS` forbids, since only the
// former rounds to a power of two. Bound checks compare against the `MAX_*`
// constants: a mask is the looser bound and re-opens the aliasing.

#[cfg(test)]
mod tests {
    use super::*;

    /// Group ids ride the wire and pick the shard, so every bit position is
    /// part of the protocol: partition in bits 0..20, topic in 20..32 and
    /// stream in 32..52.
    #[test]
    fn given_partition_ids_when_packing_a_fence_should_refuse_overflowing_fields() {
        assert_eq!(
            partition_namespace(3, 5, 7),
            Some((3_u64 << 32) | (5 << 20) | 7)
        );
        assert_eq!(partition_namespace(1 << 20, 0, 0), None);
        assert_eq!(partition_namespace(0, 4096, 0), None);
        assert_eq!(partition_namespace(0, 0, 1_000_000), None);
    }

    #[test]
    fn given_the_packed_layout_when_reading_shifts_and_masks_should_place_each_field_in_its_bits() {
        assert_eq!((PARTITION_SHIFT, TOPIC_SHIFT, STREAM_SHIFT), (0, 20, 32));
        assert_eq!(PARTITION_MASK, 0xF_FFFF);
        assert_eq!(TOPIC_MASK, 0xFFF);
        assert_eq!(STREAM_MASK, 0xF_FFFF);
    }
}
