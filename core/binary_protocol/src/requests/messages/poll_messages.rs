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
use crate::WireIdentifier;
use crate::codec::{WireDecode, WireEncode, read_u8, read_u32_le, read_u64_le};
use crate::primitives::consumer::WireConsumer;
use crate::primitives::polling_strategy::WirePollingStrategy;
use crate::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use bytes::{BufMut, BytesMut};

/// `PollMessages` request.
///
/// Wire format:
/// ```text
/// [consumer][stream_id][topic_id][partition_flag:1][partition_id:4 LE]
/// [strategy:9][count:4 LE][auto_commit:1]
/// ```
///
/// `partition_id` encoding: a u8 flag (1=Some, 0=None) followed by 4 bytes
/// for the u32 value (0 when None).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollMessagesRequest {
    /// Consumer or group, see [`WireConsumer`].
    pub consumer: WireConsumer,
    /// Stream, by numeric id or by name.
    pub stream_id: WireIdentifier,
    /// Topic within the stream, by numeric id or by name.
    pub topic_id: WireIdentifier,
    /// Partition id, `Some` only when the flag byte is 1. A consumer group poll requires it, and
    /// the server reads `None` of a single consumer as partition 0.
    pub partition_id: Option<u32>,
    /// Where the poll starts.
    pub strategy: WirePollingStrategy,
    /// Most messages to return.
    pub count: u32,
    /// Store the offset of the last returned message. Wire byte 0 for false, any other for true.
    pub auto_commit: bool,
}

const PARTITION_FLAG_SIZE: usize = 1;
const PARTITION_VALUE_SIZE: usize = 4;
pub(crate) const STRATEGY_SIZE: usize = 9;
const COUNT_SIZE: usize = 4;
const AUTO_COMMIT_SIZE: usize = 1;

/// Finite protocol ceiling; servers may configure a lower admission limit.
pub const MAX_DEFERRED_POLL_WAIT_US: u64 = 600_000_000;
/// Request timeout room above the longest wait.
const DEFERRED_POLL_TIMEOUT_HEADROOM_US: u64 = 30_000_000;
/// Finite ceiling of a deferred request timeout: the longest wait plus headroom.
pub const MAX_DEFERRED_POLL_TIMEOUT_US: u64 =
    MAX_DEFERRED_POLL_WAIT_US + DEFERRED_POLL_TIMEOUT_HEADROOM_US;
/// Least time a waiting request leaves between the end of its wait and its request timeout.
///
/// The server spends it on the final read and the reply, so an idle wait answers before the
/// client gives up. A zero wait of a 106 answers at once and needs no margin. A 109
/// needs it at any wait.
pub const MIN_DEFERRED_POLL_REPLY_MARGIN_US: u64 = 1_000_000;
/// Reply margin of a `FetchMessages` request.
///
/// The server gives each partition read of a 109 the deadline `timeout - 2 x margin` and
/// replies by `timeout - margin`, so a read that committed always has one margin to reach the
/// reply.
pub const FETCH_REPLY_MARGIN_US: u64 = 200_000;
// A 109 timeout leaves the reply margin after the wait, so every read deadline falls after
// the wait.
const _: () = assert!(2 * FETCH_REPLY_MARGIN_US < MIN_DEFERRED_POLL_REPLY_MARGIN_US);
/// Smallest byte limit that can return a message: the reply header, one batch
/// header and one message header.
pub const MIN_DEFERRED_POLL_MAX_BYTES: usize = POLL_RESPONSE_HEADER_SIZE
    + crate::batch::BATCH_HEADER_SIZE
    + crate::batch::BATCH_MESSAGE_HEADER_SIZE;

/// Whether `request_timeout_us` covers a wait of `wait_us` and its reply margin.
#[must_use]
pub const fn deferred_timeout_covers_wait(wait_us: u64, request_timeout_us: u64) -> bool {
    wait_us == 0 || request_timeout_us >= wait_us.saturating_add(MIN_DEFERRED_POLL_REPLY_MARGIN_US)
}

impl PollMessagesRequest {
    /// Read the strategy and auto-commit flag without allocating identifiers.
    ///
    /// # Errors
    /// Validates the same request bytes as [`WireDecode::decode_from`], including
    /// the fields before the flags. Trailing bytes are accepted by both paths.
    pub fn peek_progress(buf: &[u8]) -> Result<(WirePollingStrategy, bool), WireError> {
        let mut pos = WireConsumer::skip(buf)?;
        pos += WireIdentifier::skip(&buf[pos..])?;
        pos += WireIdentifier::skip(&buf[pos..])?;
        let _: u8 = read_u8(buf, pos)?;
        pos += PARTITION_FLAG_SIZE;
        let _: u32 = read_u32_le(buf, pos)?;
        pos += PARTITION_VALUE_SIZE;
        let (strategy, consumed) = WirePollingStrategy::decode(&buf[pos..])?;
        pos += consumed;
        let _: u32 = read_u32_le(buf, pos)?;
        pos += COUNT_SIZE;
        let auto_commit = read_u8(buf, pos)? != 0;
        Ok((strategy, auto_commit))
    }
}

impl WireEncode for PollMessagesRequest {
    fn encoded_size(&self) -> usize {
        self.consumer.encoded_size()
            + self.stream_id.encoded_size()
            + self.topic_id.encoded_size()
            + PARTITION_FLAG_SIZE
            + PARTITION_VALUE_SIZE
            + STRATEGY_SIZE
            + COUNT_SIZE
            + AUTO_COMMIT_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.consumer.encode(buf);
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        if let Some(pid) = self.partition_id {
            buf.put_u8(1);
            buf.put_u32_le(pid);
        } else {
            buf.put_u8(0);
            buf.put_u32_le(0);
        }
        self.strategy.encode(buf);
        buf.put_u32_le(self.count);
        buf.put_u8(u8::from(self.auto_commit));
    }
}

impl WireDecode for PollMessagesRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let mut pos = 0;
        let (consumer, consumer_size) = WireConsumer::decode(&buf[pos..])?;
        pos += consumer_size;
        let (stream_id, stream_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += stream_id_size;
        let (topic_id, topic_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_size;

        let partition_flag = read_u8(buf, pos)?;
        pos += 1;
        let partition_raw = read_u32_le(buf, pos)?;
        pos += 4;
        let partition_id = if partition_flag == 1 {
            Some(partition_raw)
        } else {
            None
        };

        let (strategy, strategy_size) = WirePollingStrategy::decode(&buf[pos..])?;
        pos += strategy_size;
        let count = read_u32_le(buf, pos)?;
        pos += 4;
        let auto_commit = read_u8(buf, pos)? != 0;
        pos += 1;

        Ok((
            Self {
                consumer,
                stream_id,
                topic_id,
                partition_id,
                strategy,
                count,
                auto_commit,
            },
            pos,
        ))
    }
}

/// Readiness-based polling with explicit message and response-byte limits.
/// New command codes prevent older servers from silently ignoring the wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredPollMessagesRequest {
    /// The poll: consumer, partition, start, `count` and `auto_commit`.
    pub poll: PollMessagesRequest,
    /// Longest wait for `min_count` messages in microseconds, at most
    /// [`MAX_DEFERRED_POLL_WAIT_US`]. Zero answers at once.
    pub wait_us: u64,
    /// The wait ends once the partition holds this many messages, 1 to `poll.count`.
    pub min_count: u32,
    /// Caps the reply in bytes, at least [`MIN_DEFERRED_POLL_MAX_BYTES`].
    pub max_bytes: u32,
    /// Request deadline in microseconds, nonzero and at most [`MAX_DEFERRED_POLL_TIMEOUT_US`]. A
    /// nonzero wait needs [`MIN_DEFERRED_POLL_REPLY_MARGIN_US`] between its end and the deadline.
    pub request_timeout_us: u64,
}

impl WireEncode for DeferredPollMessagesRequest {
    fn encoded_size(&self) -> usize {
        self.poll.encoded_size() + 2 * size_of::<u64>() + 2 * size_of::<u32>()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.poll.encode(buf);
        buf.put_u64_le(self.wait_us);
        buf.put_u32_le(self.min_count);
        buf.put_u32_le(self.max_bytes);
        buf.put_u64_le(self.request_timeout_us);
    }
}

impl WireDecode for DeferredPollMessagesRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (poll, consumed) = PollMessagesRequest::decode(buf)?;
        if buf.len() - consumed != 2 * size_of::<u64>() + 2 * size_of::<u32>() {
            return Err(WireError::Validation(
                "deferred poll requires wait, minimum count, byte limit and request timeout".into(),
            ));
        }
        let wait_us = read_u64_le(buf, consumed)?;
        let min_count = read_u32_le(buf, consumed + size_of::<u64>())?;
        let max_bytes = read_u32_le(buf, consumed + size_of::<u64>() + size_of::<u32>())?;
        let request_timeout_us =
            read_u64_le(buf, consumed + size_of::<u64>() + 2 * size_of::<u32>())?;
        if wait_us > MAX_DEFERRED_POLL_WAIT_US
            || min_count == 0
            || min_count > poll.count
            || request_timeout_us == 0
            || !deferred_timeout_covers_wait(wait_us, request_timeout_us)
            || request_timeout_us > MAX_DEFERRED_POLL_TIMEOUT_US
            || (max_bytes as usize) < MIN_DEFERRED_POLL_MAX_BYTES
        {
            return Err(WireError::Validation(
                "invalid deferred poll wait, message counts or byte limit".into(),
            ));
        }
        Ok((
            Self {
                poll,
                wait_us,
                min_count,
                max_bytes,
                request_timeout_us,
            },
            buf.len(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_with_partition() {
        let req = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(10),
            topic_id: WireIdentifier::numeric(20),
            partition_id: Some(5),
            strategy: WirePollingStrategy::offset(100),
            count: 50,
            auto_commit: true,
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = PollMessagesRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_without_partition() {
        let req = PollMessagesRequest {
            consumer: WireConsumer::consumer_group(WireIdentifier::numeric(3)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: None,
            strategy: WirePollingStrategy::first(),
            count: 10,
            auto_commit: false,
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = PollMessagesRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_named_identifiers() {
        let req = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::named("my-consumer").unwrap()),
            stream_id: WireIdentifier::named("stream-1").unwrap(),
            topic_id: WireIdentifier::named("topic-1").unwrap(),
            partition_id: Some(0),
            strategy: WirePollingStrategy::offset(0),
            count: 1,
            auto_commit: false,
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = PollMessagesRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn partition_none_encodes_zero_bytes() {
        let req = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: None,
            strategy: WirePollingStrategy::first(),
            count: 1,
            auto_commit: false,
        };
        let bytes = req.to_bytes();
        // After consumer(7) + stream_id(6) + topic_id(6) = offset 19
        let partition_offset = req.consumer.encoded_size()
            + req.stream_id.encoded_size()
            + req.topic_id.encoded_size();
        assert_eq!(bytes[partition_offset], 0); // flag = 0
        assert_eq!(
            &bytes[partition_offset + 1..partition_offset + 5],
            &[0, 0, 0, 0]
        );
    }

    #[test]
    fn truncated_returns_error() {
        let req = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: Some(1),
            strategy: WirePollingStrategy::offset(0),
            count: 1,
            auto_commit: false,
        };
        let bytes = req.to_bytes();
        for i in 0..bytes.len() {
            assert!(
                PollMessagesRequest::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }
    #[test]
    fn given_requests_when_peeking_progress_should_return_strategy_and_auto_commit() {
        // Each row's auto-commit flag differs from the partition flag and from
        // the fifth strategy value byte, so a misplaced read cannot match.
        for request in [
            PollMessagesRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                stream_id: WireIdentifier::numeric(10),
                topic_id: WireIdentifier::numeric(20),
                partition_id: Some(5),
                strategy: WirePollingStrategy::offset(0x0102_0304_0506_0708),
                count: 50,
                auto_commit: false,
            },
            PollMessagesRequest {
                consumer: WireConsumer::consumer_group(WireIdentifier::named("group").unwrap()),
                stream_id: WireIdentifier::named("stream-1").unwrap(),
                topic_id: WireIdentifier::named("topic-1").unwrap(),
                partition_id: None,
                strategy: WirePollingStrategy::offset(100),
                count: 1,
                auto_commit: true,
            },
        ] {
            assert_eq!(
                PollMessagesRequest::peek_progress(&request.to_bytes()).unwrap(),
                (request.strategy.clone(), request.auto_commit),
                "{request:?}"
            );
        }
    }

    fn deferred_request() -> DeferredPollMessagesRequest {
        DeferredPollMessagesRequest {
            poll: PollMessagesRequest {
                consumer: WireConsumer::consumer_group(WireIdentifier::named("group").unwrap()),
                stream_id: WireIdentifier::named("stream").unwrap(),
                topic_id: WireIdentifier::numeric(2),
                partition_id: Some(3),
                strategy: WirePollingStrategy::offset(42),
                count: 5,
                auto_commit: true,
            },
            wait_us: MAX_DEFERRED_POLL_WAIT_US,
            min_count: 1,
            max_bytes: 1024,
            request_timeout_us: MAX_DEFERRED_POLL_TIMEOUT_US,
        }
    }

    #[test]
    fn deferred_preserves_legacy_prefix_and_validates_limits() {
        let request = deferred_request();
        for wait_us in [0, 1, MAX_DEFERRED_POLL_WAIT_US] {
            let request = DeferredPollMessagesRequest {
                wait_us,
                ..request.clone()
            };
            let bytes = request.to_bytes();
            let prefix = request.poll.to_bytes();
            assert_eq!(&bytes[..prefix.len()], prefix.as_ref());
            assert_eq!(bytes.len(), prefix.len() + 24);
            assert_eq!(
                &bytes[prefix.len()..prefix.len() + 8],
                &wait_us.to_le_bytes()
            );
            assert_eq!(
                DeferredPollMessagesRequest::decode(&bytes).unwrap(),
                (request, bytes.len())
            );
            for end in 0..bytes.len() {
                assert!(DeferredPollMessagesRequest::decode(&bytes[..end]).is_err());
            }
            let mut extra = bytes.to_vec();
            extra.push(0);
            assert!(DeferredPollMessagesRequest::decode(&extra).is_err());
        }
        for invalid in [
            DeferredPollMessagesRequest {
                wait_us: MAX_DEFERRED_POLL_WAIT_US + 1,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                min_count: 0,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                min_count: 6,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                max_bytes: 15,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                request_timeout_us: 0,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                request_timeout_us: MAX_DEFERRED_POLL_WAIT_US - 1,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                request_timeout_us: MAX_DEFERRED_POLL_TIMEOUT_US + 1,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                wait_us: 1,
                request_timeout_us: MIN_DEFERRED_POLL_REPLY_MARGIN_US,
                ..request.clone()
            },
            DeferredPollMessagesRequest {
                max_bytes: u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap() - 1,
                ..request.clone()
            },
        ] {
            assert!(
                DeferredPollMessagesRequest::decode(&invalid.to_bytes()).is_err(),
                "accepted {invalid:?}"
            );
        }
        for (wait_us, request_timeout_us) in [(0, 1), (1, 1 + MIN_DEFERRED_POLL_REPLY_MARGIN_US)] {
            let valid = DeferredPollMessagesRequest {
                wait_us,
                request_timeout_us,
                max_bytes: u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap(),
                ..request.clone()
            };
            assert!(
                DeferredPollMessagesRequest::decode(&valid.to_bytes()).is_ok(),
                "rejected {valid:?}"
            );
        }
    }

    #[test]
    fn given_deferred_limits_at_their_protocol_bounds_when_decoding_should_split_exactly_there() {
        // The protocol pins a 630 s timeout ceiling and a 344-byte least limit:
        // a 40-byte reply header, a 256-byte batch header and a 48-byte message header.
        let request = deferred_request();
        for (row, valid) in [
            (
                DeferredPollMessagesRequest {
                    min_count: request.poll.count,
                    ..request.clone()
                },
                true,
            ),
            (
                DeferredPollMessagesRequest {
                    request_timeout_us: 630_000_000,
                    ..request.clone()
                },
                true,
            ),
            (
                DeferredPollMessagesRequest {
                    request_timeout_us: 630_000_001,
                    ..request.clone()
                },
                false,
            ),
            (
                DeferredPollMessagesRequest {
                    max_bytes: 344,
                    ..request.clone()
                },
                true,
            ),
            (
                DeferredPollMessagesRequest {
                    max_bytes: 343,
                    ..request
                },
                false,
            ),
        ] {
            let bytes = row.to_bytes();
            let decoded = DeferredPollMessagesRequest::decode(&bytes);
            if valid {
                assert_eq!(decoded, Ok((row, bytes.len())));
            } else {
                assert!(decoded.is_err(), "accepted {row:?}");
            }
        }
    }
}
