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

use std::collections::BTreeMap;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{DescribeLogDirsRequest, DescribeLogDirsResponse};
use kafka_protocol::protocol::buf::ByteBuf;
use kafka_protocol::protocol::{Decodable, Encodable};

use crate::api_versions::{skip_tagged_fields, unsigned_varint};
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
/// v5 response carries tagged fields, which this encoder has no place for.
pub fn encode_response(version: i16, response: &DescribeLogDirsResponse) -> Result<Bytes> {
    if version <= CODEC_MAX_VERSION {
        return encode_message(response, version, 256);
    }
    if version != 5 {
        return Err(KafkaWireError::Malformed(format!(
            "DescribeLogDirs v{version} has no encoder"
        )));
    }
    ensure_no_tagged_fields(&response.unknown_tagged_fields)?;
    let mut sizes = Vec::with_capacity(response.results.len());
    for result in &response.results {
        ensure_no_tagged_fields(&result.unknown_tagged_fields)?;
        let size = result
            .compute_size(CODEC_MAX_VERSION)
            .map_err(|error| KafkaWireError::Malformed(error.to_string()))?;
        sizes.push(size);
    }
    let v4 = encode_message(response, CODEC_MAX_VERSION, 256)?;
    // A v4 log directory ends with its tagged field count, a zero byte, and v5 puts `IsCordoned`,
    // also a zero byte, just before it. So one zero byte after each v4 log directory makes v5.
    // The tagged field count of the response, one byte, follows the last log directory.
    let mut start = v4.len() - 1 - sizes.iter().sum::<usize>();
    let mut v5 = BytesMut::with_capacity(v4.len() + sizes.len());
    v5.put_slice(&v4[..start]);
    for size in sizes {
        v5.put_slice(&v4[start..start + size]);
        v5.put_u8(0);
        start += size;
    }
    v5.put_slice(&v4[start..]);
    Ok(v5.freeze())
}

/// The error codes of a v5 response, which `kafka-protocol` does not decode: the top-level code,
/// then the code of each log directory.
///
/// # Errors
///
/// [`KafkaWireError::Malformed`] when `body` ends early or leaves bytes behind.
pub fn v5_error_codes(body: &Bytes) -> Result<Vec<i16>> {
    decode_exhaustive::<ErrorCodesV5>(5, body.clone()).map(|codes| codes.0)
}

/// The error codes of a v5 response, read on a walk that skips every other field.
struct ErrorCodesV5(Vec<i16>);

impl Decodable for ErrorCodesV5 {
    fn decode<B: ByteBuf>(buf: &mut B, _version: i16) -> anyhow::Result<Self> {
        let _throttle_time_ms = buf.try_get_i32()?;
        let mut codes = vec![buf.try_get_i16()?];
        for _ in 0..compact_len(buf)? {
            codes.push(buf.try_get_i16()?);
            let log_dir = compact_len(buf)?;
            skip(buf, log_dir)?;
            for _ in 0..compact_len(buf)? {
                let name = compact_len(buf)?;
                skip(buf, name)?;
                for _ in 0..compact_len(buf)? {
                    // PartitionIndex, PartitionSize, OffsetLag, IsFutureKey.
                    skip(buf, 4 + 8 + 8 + 1)?;
                    skip_tagged_fields(buf)?;
                }
                skip_tagged_fields(buf)?;
            }
            // TotalBytes, UsableBytes, IsCordoned.
            skip(buf, 8 + 8 + 1)?;
            skip_tagged_fields(buf)?;
        }
        skip_tagged_fields(buf)?;
        Ok(Self(codes))
    }
}

/// A compact array or string length. Null, which no field read here allows, reads as empty.
fn compact_len<B: ByteBuf>(buf: &mut B) -> anyhow::Result<u32> {
    Ok(unsigned_varint(buf)?.saturating_sub(1))
}

fn skip<B: ByteBuf>(buf: &mut B, len: u32) -> anyhow::Result<()> {
    let _: Bytes = buf.try_get_bytes(usize::try_from(len)?)?;
    Ok(())
}

fn ensure_no_tagged_fields(fields: &BTreeMap<i32, Bytes>) -> Result<()> {
    if fields.is_empty() {
        Ok(())
    } else {
        Err(KafkaWireError::Malformed(
            "DescribeLogDirs v5 encoder writes no unknown tagged fields".to_string(),
        ))
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code edits fixtures in place and stops at the first broken assumption"
)]
mod tests {
    use kafka_protocol::messages::TopicName;
    use kafka_protocol::messages::describe_log_dirs_response::{
        DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
    };
    use kafka_protocol::protocol::StrBytes;

    use super::*;

    fn log_dir() -> DescribeLogDirsResult {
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
        DescribeLogDirsResult::default()
            .with_log_dir(StrBytes::from_static_str("/iggy"))
            .with_topics(vec![topic])
            .with_total_bytes(-1)
            .with_usable_bytes(-1)
    }

    fn response() -> DescribeLogDirsResponse {
        DescribeLogDirsResponse::default()
            .with_throttle_time_ms(7)
            .with_results(vec![log_dir(), log_dir()])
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

    /// A refusal carries no log directory, so its v5 body is its v4 body. With one log directory,
    /// the one zero byte of `IsCordoned` comes right before the last byte, also a zero.
    #[test]
    fn given_zero_or_one_log_dir_when_encoded_at_v5_should_add_one_byte_per_log_dir() {
        let refusal = DescribeLogDirsResponse::default().with_error_code(31);
        assert_eq!(
            encode_response(5, &refusal).expect("v5 encodes"),
            encode_response(4, &refusal).expect("v4 encodes")
        );

        let one = DescribeLogDirsResponse::default().with_results(vec![log_dir()]);
        let mut expected = BytesMut::from(&encode_response(4, &one).expect("v4 encodes")[..]);
        expected.put_u8(0);
        assert_eq!(
            encode_response(5, &one).expect("v5 encodes"),
            expected.freeze()
        );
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

    /// A refusal, with no log directory, has only the top-level code.
    #[test]
    fn given_a_v5_refusal_when_reading_its_error_codes_should_find_the_top_level_code() {
        let refusal = DescribeLogDirsResponse::default().with_error_code(31);
        let body = encode_response(5, &refusal).expect("v5 encodes");
        assert_eq!(v5_error_codes(&body).expect("walks"), vec![31]);
    }

    #[test]
    fn given_a_version_past_v5_when_encoded_should_refuse() {
        assert!(encode_response(6, &response()).is_err());
    }

    #[test]
    fn given_unknown_tagged_fields_when_encoded_at_v5_should_refuse() {
        let response = response().with_unknown_tagged_field(9, Bytes::from_static(b"x"));
        assert!(encode_response(5, &response).is_err());
        let mut response = self::response();
        response.results[0]
            .unknown_tagged_fields
            .insert(9, Bytes::from_static(b"x"));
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
