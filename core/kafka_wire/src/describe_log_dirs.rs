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

//! `DescribeLogDirs` up to v5, one version past what `kafka-protocol` encodes.
//!
//! `kafka-protocol` 0.18 stops at v4. v5 leaves the request as it is, and adds `IsCordoned` to
//! each log directory of the response, after `UsableBytes`. The Kafka 4.4 clients send v5.

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::describe_log_dirs_response::DescribeLogDirsResult;
use kafka_protocol::messages::{DescribeLogDirsRequest, DescribeLogDirsResponse};
use kafka_protocol::protocol::Encodable;

use crate::bounds_guard::validate_describe_log_dirs_shape;
use crate::codec::{decode_exhaustive, encode_message};
use crate::error::{KafkaWireError, Result};

/// Highest `DescribeLogDirs` version that `kafka-protocol` decodes and encodes.
pub const CODEC_MAX_VERSION: i16 = 4;

/// Decodes a `DescribeLogDirs` request at `version`, v1 to v5.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when the body fails the bounds guard or does not decode at
/// `version`.
pub fn decode_request(version: i16, body: Bytes) -> Result<DescribeLogDirsRequest> {
    validate_describe_log_dirs_shape(version, &body)?;
    decode_exhaustive(version.min(CODEC_MAX_VERSION), body)
}

/// Encodes `response` at `version`, v1 to v5. Every log directory of a v5 response is not
/// cordoned, the schema default.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when `kafka-protocol` refuses a field at `version`, or when a
/// v5 response carries tagged fields that this encoder has no place for.
pub fn encode_response(version: i16, response: &DescribeLogDirsResponse) -> Result<Bytes> {
    if version <= CODEC_MAX_VERSION {
        return encode_message(response, version, 256);
    }
    if version != 5 {
        return Err(KafkaWireError::Malformed(format!(
            "DescribeLogDirs v{version} has no encoder"
        )));
    }
    ensure_no_tagged_fields(response.unknown_tagged_fields.is_empty())?;
    let mut buf = BytesMut::with_capacity(256);
    buf.put_i32(response.throttle_time_ms);
    buf.put_i16(response.error_code);
    put_compact_len(&mut buf, response.results.len())?;
    for result in &response.results {
        put_result_v5(&mut buf, result)?;
    }
    put_unsigned_varint(&mut buf, 0)?;
    Ok(buf.freeze())
}

/// One log directory at v5: the v4 fields, then `IsCordoned`, then the tagged fields.
fn put_result_v5(buf: &mut BytesMut, result: &DescribeLogDirsResult) -> Result<()> {
    ensure_no_tagged_fields(result.unknown_tagged_fields.is_empty())?;
    buf.put_i16(result.error_code);
    put_compact_len(buf, result.log_dir.len())?;
    buf.put_slice(result.log_dir.as_bytes());
    put_compact_len(buf, result.topics.len())?;
    for topic in &result.topics {
        // A topic has the same layout at v4 and v5.
        topic
            .encode(buf, CODEC_MAX_VERSION)
            .map_err(|error| KafkaWireError::Malformed(error.to_string()))?;
    }
    buf.put_i64(result.total_bytes);
    buf.put_i64(result.usable_bytes);
    buf.put_u8(u8::from(false));
    put_unsigned_varint(buf, 0)
}

/// The error codes of a v5 response, which `kafka-protocol` does not decode: the top-level code,
/// then the code of each log directory.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when `body` ends early or leaves bytes behind.
pub fn v5_error_codes(body: &Bytes) -> Result<Vec<i16>> {
    let mut reader = Reader(body);
    reader.skip(4)?;
    let mut codes = vec![reader.i16()?];
    for _ in 0..reader.compact_len()? {
        codes.push(reader.i16()?);
        let log_dir = reader.compact_len()?;
        reader.skip(log_dir)?;
        for _ in 0..reader.compact_len()? {
            let name = reader.compact_len()?;
            reader.skip(name)?;
            for _ in 0..reader.compact_len()? {
                // PartitionIndex, PartitionSize, OffsetLag, IsFutureKey.
                reader.skip(4 + 8 + 8 + 1)?;
                reader.tagged_fields()?;
            }
            reader.tagged_fields()?;
        }
        // TotalBytes, UsableBytes, IsCordoned.
        reader.skip(8 + 8 + 1)?;
        reader.tagged_fields()?;
    }
    reader.tagged_fields()?;
    if !reader.0.is_empty() {
        return Err(KafkaWireError::Malformed(
            "unexpected trailing bytes in a DescribeLogDirs v5 response".to_string(),
        ));
    }
    Ok(codes)
}

/// A forward-only walk over a response body.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn skip(&mut self, len: usize) -> Result<()> {
        if len > self.0.len() {
            return Err(KafkaWireError::Malformed(
                "a DescribeLogDirs v5 response ends early".to_string(),
            ));
        }
        self.0 = &self.0[len..];
        Ok(())
    }

    fn i16(&mut self) -> Result<i16> {
        let bytes = self.0.get(..2).ok_or_else(|| {
            KafkaWireError::Malformed("a DescribeLogDirs v5 response ends early".to_string())
        })?;
        let value = i16::from_be_bytes([bytes[0], bytes[1]]);
        self.skip(2)?;
        Ok(value)
    }

    fn unsigned_varint(&mut self) -> Result<usize> {
        let mut value = 0_u32;
        for shift in [0, 7, 14, 21, 28] {
            let byte = *self.0.first().ok_or_else(|| {
                KafkaWireError::Malformed("a DescribeLogDirs v5 response ends early".to_string())
            })?;
            self.skip(1)?;
            value |= u32::from(byte & 0x7F) << shift;
            if byte < 0x80 {
                break;
            }
        }
        usize::try_from(value).map_err(|_| KafkaWireError::Malformed("varint".to_string()))
    }

    /// A compact array or string length. Null, which no field read here allows, reads as empty.
    fn compact_len(&mut self) -> Result<usize> {
        Ok(self.unsigned_varint()?.saturating_sub(1))
    }

    fn tagged_fields(&mut self) -> Result<()> {
        for _ in 0..self.unsigned_varint()? {
            let _tag = self.unsigned_varint()?;
            let size = self.unsigned_varint()?;
            self.skip(size)?;
        }
        Ok(())
    }
}

fn ensure_no_tagged_fields(empty: bool) -> Result<()> {
    if empty {
        Ok(())
    } else {
        Err(KafkaWireError::Malformed(
            "DescribeLogDirs v5 encoder writes no unknown tagged fields".to_string(),
        ))
    }
}

/// A compact array or string length: the count plus one, as an unsigned varint.
fn put_compact_len(buf: &mut BytesMut, len: usize) -> Result<()> {
    let len = len
        .checked_add(1)
        .ok_or_else(|| KafkaWireError::Malformed("compact length overflows".to_string()))?;
    put_unsigned_varint(buf, len)
}

/// Kafka's `ByteUtils.writeUnsignedVarint`: 7 bits a byte, low bits first.
fn put_unsigned_varint(buf: &mut BytesMut, value: usize) -> Result<()> {
    let mut value = u32::try_from(value)
        .map_err(|_| KafkaWireError::Malformed(format!("varint {value} exceeds u32")))?;
    while value >= 0x80 {
        buf.put_u8(((value & 0x7F) | 0x80).to_le_bytes()[0]);
        value >>= 7;
    }
    buf.put_u8(value.to_le_bytes()[0]);
    Ok(())
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::TopicName;
    use kafka_protocol::messages::describe_log_dirs_response::{
        DescribeLogDirsPartition, DescribeLogDirsTopic,
    };
    use kafka_protocol::protocol::StrBytes;

    use super::*;

    fn response() -> DescribeLogDirsResponse {
        let topic = DescribeLogDirsTopic::default()
            .with_name(TopicName(StrBytes::from_static_str("orders")))
            .with_partitions(vec![
                DescribeLogDirsPartition::default()
                    .with_partition_index(0)
                    .with_partition_size(4096),
                DescribeLogDirsPartition::default()
                    .with_partition_index(1)
                    .with_partition_size(0),
            ]);
        let result = DescribeLogDirsResult::default()
            .with_log_dir(StrBytes::from_static_str("/iggy"))
            .with_topics(vec![topic])
            .with_total_bytes(-1)
            .with_usable_bytes(-1);
        DescribeLogDirsResponse::default()
            .with_throttle_time_ms(7)
            .with_results(vec![result.clone(), result])
    }

    /// v5 is the v4 body with one `false` byte before each log directory's tagged fields.
    #[test]
    fn given_a_response_when_encoded_at_v5_should_be_v4_with_a_cordoned_flag_per_log_dir() {
        let response = response();
        let v4 = encode_response(4, &response).expect("v4 encodes");
        let v5 = encode_response(5, &response).expect("v5 encodes");

        let result_v4 = {
            let mut buf = BytesMut::new();
            response.results[0]
                .encode(&mut buf, 4)
                .expect("a v4 result encodes");
            buf.freeze()
        };
        // throttle (4) + error code (2) + results length (1) precede the first result.
        let header = 7;
        let (fields, tagged) = result_v4.split_at(result_v4.len() - 1);
        let mut expected = BytesMut::new();
        expected.put_slice(&v4[..header]);
        for _ in &response.results {
            expected.put_slice(fields);
            expected.put_u8(0);
            expected.put_slice(tagged);
        }
        expected.put_slice(&v4[v4.len() - 1..]);
        assert_eq!(v5, expected.freeze());
    }

    #[test]
    fn given_v1_to_v4_when_encoded_should_match_kafka_protocol() {
        let response = response();
        for version in 1..=CODEC_MAX_VERSION {
            assert_eq!(
                encode_response(version, &response).expect("encodes"),
                encode_message(&response, version, 0).expect("kafka-protocol encodes"),
                "v{version}"
            );
        }
    }

    #[test]
    fn given_a_v5_response_when_reading_its_error_codes_should_find_each_log_dir_code() {
        let mut response = response().with_error_code(31);
        response.results[1].error_code = 7;
        let body = encode_response(5, &response).expect("v5 encodes");
        assert_eq!(v5_error_codes(&body).expect("walks"), vec![31, 0, 7]);
        assert!(v5_error_codes(&body.slice(..body.len() - 1)).is_err());
        let mut longer = BytesMut::from(&body[..]);
        longer.put_u8(0);
        assert!(v5_error_codes(&longer.freeze()).is_err());
    }

    #[test]
    fn given_a_version_past_v5_when_encoded_should_refuse() {
        assert!(encode_response(6, &response()).is_err());
    }

    #[test]
    fn given_unknown_tagged_fields_when_encoded_at_v5_should_refuse() {
        let response = response().with_unknown_tagged_field(9, Bytes::from_static(b"x"));
        assert!(encode_response(5, &response).is_err());
    }

    #[test]
    fn given_a_v5_request_when_decoded_should_read_the_v4_layout() {
        // Null topics (compact array 0) and no tagged fields.
        let all = decode_request(5, Bytes::from_static(&[0x00, 0x00])).expect("decodes");
        assert!(all.topics.is_none());

        // One topic "t" with partitions [3], then the topic's and the request's tagged fields.
        let body = Bytes::from_static(&[0x02, 0x02, b't', 0x02, 0, 0, 0, 3, 0x00, 0x00]);
        let named = decode_request(5, body).expect("decodes");
        let topics = named.topics.expect("named topics");
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].topic.0.as_str(), "t");
        assert_eq!(topics[0].partitions, vec![3]);
    }

    #[test]
    fn given_trailing_bytes_when_decoded_should_refuse() {
        assert!(decode_request(5, Bytes::from_static(&[0x00, 0x00, 0x00])).is_err());
    }
}
