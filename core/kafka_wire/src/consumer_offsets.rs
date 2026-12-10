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

//! The records of Kafka's internal `__consumer_offsets` topic that carry offset commits.
//!
//! Kafka's group coordinator writes one record per committed partition: an `OffsetCommitKey`
//! (group, topic, partition) and an `OffsetCommitValue`. A record without a value deletes the
//! commit. A deleted group also gets a `GroupMetadataKey` record without a value. Each key and
//! value starts with a big-endian `int16` version, and their strings are `int16`-length prefixed.
//! Burrow and kminion's `offsetsTopic` mode read these records: kminion drops an offset on its
//! commit key without a value, and Burrow drops a group only on its group key without one.
//!
//! The key is version 1 and the value version 3, which Kafka 4.0 writes too. Burrow refuses value
//! version 2 and reads the compact metadata of version 4 with a one-byte length, so neither fits.

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::records::Record;

use crate::error::{KafkaWireError, Result};
use crate::records::record;

/// The `OffsetCommitKey` version written: group, topic and partition.
pub const OFFSET_COMMIT_KEY_VERSION: i16 = 1;
/// The `OffsetCommitValue` version written: offset, leader epoch, metadata and commit time.
pub const OFFSET_COMMIT_VALUE_VERSION: i16 = 3;
/// The `GroupMetadataKey` version, the only one Kafka defines: the group.
pub const GROUP_METADATA_KEY_VERSION: i16 = 2;

/// One committed offset, as `OffsetCommitValue` v3 carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommit<'a> {
    /// The next offset the group reads, as `OffsetFetch` answers it.
    pub offset: i64,
    /// The leader epoch the client committed with, or `-1` when it sent none.
    pub leader_epoch: i32,
    /// The free-form string the client committed with the offset.
    pub metadata: &'a str,
    /// Milliseconds since the epoch.
    pub commit_timestamp_ms: i64,
}

/// The record of the offset of `partition` of `topic` that `group` committed at `timestamp_ms`,
/// milliseconds since the epoch: `value` from [`offset_commit_value`], or `None` to delete it.
///
/// # Errors
///
/// As [`offset_commit_key`].
pub fn offset_commit_record(
    group: &str,
    topic: &str,
    partition: i32,
    value: Option<Bytes>,
    timestamp_ms: i64,
) -> Result<Record> {
    let key = offset_commit_key(group, topic, partition)?;
    Ok(record(Some(key), value, IndexMap::new(), 0, timestamp_ms))
}

/// The record that deletes `group` at `timestamp_ms`, milliseconds since the epoch.
///
/// # Errors
///
/// As [`group_metadata_key`].
pub fn group_deletion_record(group: &str, timestamp_ms: i64) -> Result<Record> {
    let key = group_metadata_key(group)?;
    Ok(record(Some(key), None, IndexMap::new(), 0, timestamp_ms))
}

/// The `OffsetCommitKey` v1 of `partition` of `topic` for `group`.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when `group` or `topic` is longer than an `int16` length holds.
pub fn offset_commit_key(group: &str, topic: &str, partition: i32) -> Result<Bytes> {
    let mut buf = BytesMut::with_capacity(2 + 2 + group.len() + 2 + topic.len() + 4);
    buf.put_i16(OFFSET_COMMIT_KEY_VERSION);
    put_string(&mut buf, group)?;
    put_string(&mut buf, topic)?;
    buf.put_i32(partition);
    Ok(buf.freeze())
}

/// The `GroupMetadataKey` v2 of `group`. With no value, the record deletes the group.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when `group` is longer than an `int16` length holds.
pub fn group_metadata_key(group: &str) -> Result<Bytes> {
    let mut buf = BytesMut::with_capacity(2 + 2 + group.len());
    buf.put_i16(GROUP_METADATA_KEY_VERSION);
    put_string(&mut buf, group)?;
    Ok(buf.freeze())
}

/// The `OffsetCommitValue` v3 of `commit`.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when the metadata is longer than an `int16` length holds.
pub fn offset_commit_value(commit: &OffsetCommit<'_>) -> Result<Bytes> {
    let mut buf = BytesMut::with_capacity(2 + 8 + 4 + 2 + commit.metadata.len() + 8);
    buf.put_i16(OFFSET_COMMIT_VALUE_VERSION);
    buf.put_i64(commit.offset);
    buf.put_i32(commit.leader_epoch);
    put_string(&mut buf, commit.metadata)?;
    buf.put_i64(commit.commit_timestamp_ms);
    Ok(buf.freeze())
}

/// A non-null `string`: its byte length as `int16`, then its bytes.
fn put_string(buf: &mut BytesMut, value: &str) -> Result<()> {
    let len = i16::try_from(value.len()).map_err(|_| {
        KafkaWireError::Malformed(format!(
            "a {}-byte string does not fit an int16 length",
            value.len()
        ))
    })?;
    buf.put_i16(len);
    buf.put_slice(value.as_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NO_LEADER_EPOCH: i32 = -1;

    /// The bytes that Kafka 4.0 writes for `my-group` committing offset 42 of `orders` partition 3
    /// at 1764681600000 ms, with no epoch and no metadata.
    #[test]
    fn given_a_commit_when_encoded_should_match_the_bytes_kafka_writes() {
        let key = offset_commit_key("my-group", "orders", 3).expect("key");
        assert_eq!(
            key.as_ref(),
            [
                0x00, 0x01, 0x00, 0x08, b'm', b'y', b'-', b'g', b'r', b'o', b'u', b'p', 0x00, 0x06,
                b'o', b'r', b'd', b'e', b'r', b's', 0x00, 0x00, 0x00, 0x03,
            ]
        );
        let value = offset_commit_value(&OffsetCommit {
            offset: 42,
            leader_epoch: NO_LEADER_EPOCH,
            metadata: "",
            commit_timestamp_ms: 1_764_681_600_000,
        })
        .expect("value");
        assert_eq!(
            value.as_ref(),
            [
                0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a, 0xff, 0xff, 0xff, 0xff,
                0x00, 0x00, 0x00, 0x00, 0x01, 0x9a, 0xdf, 0x38, 0x4c, 0x00,
            ]
        );
    }

    #[test]
    fn given_metadata_when_encoded_should_carry_it_with_its_length() {
        let value = offset_commit_value(&OffsetCommit {
            offset: 7,
            leader_epoch: 5,
            metadata: "hi",
            commit_timestamp_ms: 1,
        })
        .expect("value");
        assert_eq!(&value[10..14], &5_i32.to_be_bytes());
        assert_eq!(&value[14..18], &[0x00, 0x02, b'h', b'i']);
        assert_eq!(value.len(), 2 + 8 + 4 + 4 + 8);
    }

    #[test]
    fn given_a_group_when_encoding_its_metadata_key_should_carry_version_2_and_the_name() {
        let key = group_metadata_key("my-group").expect("key");
        assert_eq!(
            key.as_ref(),
            [
                0x00, 0x02, 0x00, 0x08, b'm', b'y', b'-', b'g', b'r', b'o', b'u', b'p'
            ]
        );
    }

    #[test]
    fn given_a_deletion_when_built_should_carry_the_key_and_no_value() {
        let offset = offset_commit_record("g", "t", 2, None, 9).expect("record");
        assert_eq!(
            offset.key,
            Some(offset_commit_key("g", "t", 2).expect("key"))
        );
        assert_eq!((offset.value, offset.timestamp), (None, 9));
        let group = group_deletion_record("g", 9).expect("record");
        assert_eq!(group.key, Some(group_metadata_key("g").expect("key")));
        assert_eq!(group.value, None);
    }

    #[test]
    fn given_a_name_past_an_int16_length_when_encoded_should_refuse() {
        let long = "g".repeat(usize::try_from(i16::MAX).expect("fits") + 1);
        assert!(offset_commit_key(&long, "t", 0).is_err());
        assert!(offset_commit_key("g", "t", 0).is_ok());
    }
}
