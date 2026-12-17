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

//! HTTP -> wire request mappers: produce/poll/consumer-offset encoders and
//! the control-plane [`Message<RoutedRequestHeader>`] builder shared by the write path.

use bytes::{Bytes, BytesMut};
use iggy_binary_protocol::consensus::{Command, HEADER_SIZE};
use iggy_binary_protocol::primitives::consumer::WireConsumer;
use iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy;
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, GetConsumerOffsetRequest, StoreConsumerOffsetRequest,
};
use iggy_binary_protocol::requests::messages::{
    PollMessagesRequest, RawMessage, SendMessagesEncoder,
};
use iggy_binary_protocol::{AckLevel, Operation, RoutedRequestHeader, WireError};
use iggy_common::get_consumer_offset::GetConsumerOffset;
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::store_consumer_offset::StoreConsumerOffset;
use iggy_common::wire_conversions::{consumer_to_wire, identifier_to_wire, partitioning_to_wire};
use iggy_common::{
    Consumer, ConsumerKind, Identifier, IggyError, IggyMessageView, PollMessages, SendMessages,
};
use serde::Deserialize;
use server_common::Message;

/// Encode a validated HTTP `SendMessages` into the `SendMessagesRequest` wire
/// body, mirroring the SDK's TCP produce encode: identifier + partitioning
/// wire conversion, then `RawMessage` borrows into [`SendMessagesEncoder`].
/// Balanced / messages-key partitioning passes through untouched; the
/// dispatch gates resolve it to a concrete partition server-side.
pub(in crate::http) fn encode_send_messages(
    stream_id: &Identifier,
    topic_id: &Identifier,
    command: &SendMessages,
) -> Result<Bytes, IggyError> {
    let wire_stream_id = identifier_to_wire(stream_id)?;
    let wire_topic_id = identifier_to_wire(topic_id)?;
    let wire_partitioning = partitioning_to_wire(&command.partitioning)?;
    // Two passes because the view accessors' return borrows are tied to the
    // view value, not the batch buffer, so the views must outlive the borrows.
    let views: Vec<IggyMessageView<'_>> = command.batch.iter().collect();
    let raw_messages: Vec<RawMessage<'_>> = views
        .iter()
        .map(|view| RawMessage {
            // HTTP producers send no id; the producer side owns minting now
            // (the id sits under the frame checksum), and for JSON bodies
            // this handler IS the producer encoder.
            id: if view.header().id() == 0 {
                iggy_common::random_id::get_uuid()
            } else {
                view.header().id()
            },
            origin_timestamp: view.header().origin_timestamp(),
            headers: view.user_headers(),
            payload: view.payload(),
        })
        .collect();
    let size = SendMessagesEncoder::encoded_size(
        &wire_stream_id,
        &wire_topic_id,
        &wire_partitioning,
        &raw_messages,
    );
    let mut buf = BytesMut::with_capacity(size);
    SendMessagesEncoder::encode(
        &mut buf,
        &wire_stream_id,
        &wire_topic_id,
        &wire_partitioning,
        &raw_messages,
    )
    .map_err(|error| match error {
        WireError::InvalidMessageTimestampDelta(delta) => {
            IggyError::InvalidMessageTimestampDelta(delta)
        }
        WireError::UnexpectedEof { .. }
        | WireError::InvalidUtf8 { .. }
        | WireError::UnknownCommand(_)
        | WireError::UnknownDiscriminant { .. }
        | WireError::PayloadTooLarge { .. }
        | WireError::RandomSourceUnavailable
        | WireError::Validation(_)
        | WireError::InvalidBatchChecksum { .. }
        | WireError::InvalidMessageChecksum { .. } => IggyError::InvalidCommand,
    })?;
    Ok(buf.freeze())
}

/// Map a validated HTTP poll query onto the wire `PollMessagesRequest` the
/// shared TCP resolver consumes, so both transports resolve one request shape.
/// Rejects `consumer_kind=consumer_group` since HTTP has no persistent connection.
pub(in crate::http) fn poll_wire_request(
    stream_id: &Identifier,
    topic_id: &Identifier,
    query: &PollMessages,
) -> Result<PollMessagesRequest, IggyError> {
    refuse_consumer_group(query.consumer.kind)?;

    Ok(PollMessagesRequest {
        consumer: WireConsumer {
            kind: query.consumer.kind.as_code(),
            id: identifier_to_wire(&query.consumer.id)?,
        },
        stream_id: identifier_to_wire(stream_id)?,
        topic_id: identifier_to_wire(topic_id)?,
        partition_id: query.partition_id,
        strategy: WirePollingStrategy {
            kind: query.strategy.kind.as_code(),
            value: query.strategy.value,
        },
        count: query.count,
        auto_commit: query.auto_commit,
    })
}

/// The limits of `GET .../messages/deferred`. An omitted field takes the default of
/// [`iggy_common::DeferredPollOptions`].
#[derive(Debug, Deserialize)]
#[serde(default)]
pub(in crate::http) struct DeferredPollQuery {
    pub wait_us: u64,
    pub min_count: u32,
    pub max_bytes: u32,
    pub request_timeout_us: u64,
}

impl Default for DeferredPollQuery {
    fn default() -> Self {
        let options = iggy_common::DeferredPollOptions::default();
        Self {
            wait_us: options.max_wait.as_micros(),
            min_count: options.min_count,
            max_bytes: options.max_bytes,
            request_timeout_us: options.request_timeout.as_micros(),
        }
    }
}

impl From<DeferredPollQuery> for iggy_common::DeferredPollOptions {
    fn from(query: DeferredPollQuery) -> Self {
        Self {
            max_wait: query.wait_us.into(),
            min_count: query.min_count,
            max_bytes: query.max_bytes,
            request_timeout: query.request_timeout_us.into(),
        }
    }
}

/// Map a validated HTTP consumer-offset query onto the wire
/// `GetConsumerOffsetRequest` the shared TCP resolver consumes. An omitted
/// `partition_id` defaults to partition 0, matching the legacy server's
/// `resolve_consumer_with_partition_id` (`partition_id.unwrap_or(0)`).
pub(in crate::http) fn consumer_offset_wire_request(
    stream_id: &Identifier,
    topic_id: &Identifier,
    query: &GetConsumerOffset,
) -> Result<GetConsumerOffsetRequest, IggyError> {
    Ok(GetConsumerOffsetRequest {
        consumer: WireConsumer {
            kind: query.consumer.kind.as_code(),
            id: identifier_to_wire(&query.consumer.id)?,
        },
        stream_id: identifier_to_wire(stream_id)?,
        topic_id: identifier_to_wire(topic_id)?,
        partition_id: Some(query.partition_id.unwrap_or(DEFAULT_PARTITION_ID)),
    })
}

/// Map a validated HTTP store-offset body onto the wire request
/// (`StoreConsumerOffsetRequest`), `ack` pinned to `Quorum` so the route can
/// await the committed reply. `partition_id` passes through as the wire
/// `Option` (flag byte + u32) for the server-side resolvers to ground.
/// Rejects `consumer_kind=consumer_group` since HTTP has no persistent
/// connection to hold group membership, so the write would always be fenced.
pub(in crate::http) fn store_offset_wire_request(
    stream_id: &Identifier,
    topic_id: &Identifier,
    command: &StoreConsumerOffset,
) -> Result<StoreConsumerOffsetRequest, IggyError> {
    refuse_consumer_group(command.consumer.kind)?;

    Ok(StoreConsumerOffsetRequest {
        consumer: consumer_to_wire(&command.consumer)?,
        stream_id: identifier_to_wire(stream_id)?,
        topic_id: identifier_to_wire(topic_id)?,
        partition_id: command.partition_id,
        offset: command.offset,
        ack: AckLevel::Quorum,
    })
}

/// Map a validated HTTP delete-offset request onto the wire request
/// (`DeleteConsumerOffsetRequest`), `ack` pinned to `Quorum` like
/// [`store_offset_wire_request`]. Rejects `consumer_kind=consumer_group` for
/// the same reason [`store_offset_wire_request`] does.
pub(in crate::http) fn delete_offset_wire_request(
    stream_id: &Identifier,
    topic_id: &Identifier,
    consumer: &Consumer,
    partition_id: Option<u32>,
) -> Result<DeleteConsumerOffsetRequest, IggyError> {
    refuse_consumer_group(consumer.kind)?;

    Ok(DeleteConsumerOffsetRequest {
        consumer: consumer_to_wire(consumer)?,
        stream_id: identifier_to_wire(stream_id)?,
        topic_id: identifier_to_wire(topic_id)?,
        partition_id,
        ack: AckLevel::Quorum,
    })
}

/// Build a `Message<RoutedRequestHeader>` for a control-plane write by filling a zeroed
/// `#[repr(C)]` header, mirroring `wire::rewrite_request_body` and the partition
/// reconciler's prepare builder. `body` is the already-encoded wire request,
/// copied in after the header.
pub(in crate::http) fn build_request_message(
    operation: Operation,
    client_id: u128,
    session_id: u64,
    request_id: u64,
    body: &[u8],
) -> Message<RoutedRequestHeader> {
    let total = HEADER_SIZE + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    message.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
    #[expect(
        clippy::expect_used,
        reason = "`Message::new` zeroes a buffer aligned to `MESSAGE_ALIGN`, the slice is exactly one `RoutedRequestHeader`, and zero is a valid value of each field, `Command::Reserved` and `Operation::Reserved` included"
    )]
    let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
        &mut message.as_mut_slice()[..HEADER_SIZE],
    )
    .expect("zeroed bytes form a valid RoutedRequestHeader");
    header.command = Command::Request;
    header.operation = operation;
    header.client = client_id;
    header.session = session_id;
    header.request = request_id;
    #[expect(
        clippy::expect_used,
        reason = "the u32 `size` of a request header states the whole frame, so a body that does not fit stops the build; each body is encoded from one HTTP request, whose body `http.max_request_size` caps at 256 MiB, and the widest growth found, a 48-byte message frame for the 15 bytes of a `{\"payload\":\"\"},` entry, keeps it far below 4 GiB"
    )]
    let size = u32::try_from(total).expect("control-plane message size fits u32");
    header.size = size;
    message
}

fn refuse_consumer_group(kind: ConsumerKind) -> Result<(), IggyError> {
    if kind == ConsumerKind::ConsumerGroup {
        return Err(IggyError::FeatureUnavailable);
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]
mod tests {
    use super::*;
    use axum::extract::Query;
    use axum::http::Uri;

    use iggy_binary_protocol::WireDecode;
    use iggy_binary_protocol::WireEncode;
    use iggy_common::delete_consumer_offset::DeleteConsumerOffset;
    use iggy_common::wire_conversions::user_headers_to_wire;
    use iggy_common::{
        IggyMessagesBatch, IggyTimestamp, Partitioning, PartitioningKind, PolledMessages,
        PollingKind, PollingStrategy, Validatable,
    };
    use partitions::{Fragment, PollFragments};
    use server_common::MESSAGE_ALIGN;
    use server_common::iobuf::Owned;
    use server_common::send_messages::{
        BatchHeader, COMMAND_HEADER_SIZE, IggyMessage, IggyMessageHeader, IggyMessages,
        SendMessagesOwned,
    };

    use crate::http::error::{Consistency, ConsistencyQuery};
    use crate::reply_frame::build_polled_messages_body;

    fn produce_command(partitioning: Partitioning) -> SendMessages {
        let first = iggy_common::IggyMessage::builder()
            .id(7)
            .payload(Bytes::from_static(b"first"))
            .build()
            .expect("valid message");
        // Raw pre-encoded user headers, mirroring the HTTP deserializer's
        // base64 branch.
        let mut second = iggy_common::IggyMessage::builder()
            .id(8)
            .payload(Bytes::from_static(b"second"))
            .build()
            .expect("valid message");
        let raw_headers = Bytes::from_static(b"raw-header-bytes");
        second.header.user_headers_length =
            u32::try_from(raw_headers.len()).expect("test headers fit u32");
        second.user_headers = Some(raw_headers);
        let messages = vec![first, second];
        SendMessages {
            partitioning,
            batch: IggyMessagesBatch::from(&messages),
            ..Default::default()
        }
    }

    #[test]
    fn encode_send_messages_round_trips_through_wire_decoders() {
        let stream_id = Identifier::from_str_value("1").expect("valid stream id");
        let topic_id = Identifier::from_str_value("orders").expect("valid topic id");
        let command = produce_command(Partitioning::partition_id(3));
        let origin_timestamps: Vec<u64> = command
            .batch
            .iter()
            .map(|view| view.header().origin_timestamp())
            .collect();

        let bytes = encode_send_messages(&stream_id, &topic_id, &command).expect("encodes");

        let metadata_length =
            u32::from_le_bytes(bytes[..4].try_into().expect("length prefix")) as usize;
        let (header, consumed) =
            iggy_binary_protocol::requests::messages::SendMessagesHeader::decode(
                &bytes[4..4 + metadata_length],
            )
            .expect("valid metadata");
        assert_eq!(consumed, metadata_length);
        assert_eq!(header.stream_id, identifier_to_wire(&stream_id).unwrap());
        assert_eq!(header.topic_id, identifier_to_wire(&topic_id).unwrap());
        assert_eq!(
            header.partitioning,
            partitioning_to_wire(&command.partitioning).unwrap()
        );
        assert_eq!(header.messages_count, 2);

        let batch = iggy_binary_protocol::batch::decode_batch_slice(&bytes[4 + metadata_length..])
            .expect("valid producer batch");
        assert_eq!(batch.header.partition_id, 0);
        assert_eq!(batch.message_count(), 2);
        let views: Vec<_> = batch.iter().collect();
        let batch_origin = batch.header.origin_timestamp;
        assert_eq!(views[0].header.id, 7);
        assert_eq!(views[0].payload, b"first");
        assert_eq!(views[0].user_headers, b"");
        assert_eq!(
            batch_origin + u64::from(views[0].header.timestamp_delta),
            origin_timestamps[0]
        );
        assert_eq!(views[1].header.id, 8);
        assert_eq!(views[1].payload, b"second");
        assert_eq!(views[1].user_headers, b"raw-header-bytes");
        assert_eq!(
            batch_origin + u64::from(views[1].header.timestamp_delta),
            origin_timestamps[1]
        );
    }

    #[test]
    fn encode_send_messages_mints_ids_for_zero_id_messages() {
        // JSON producers send no id; the frame checksum covers the id field,
        // so this handler must mint before encoding - the server no longer
        // assigns ids at admission.
        let stream_id = Identifier::from_str_value("1").expect("valid stream id");
        let topic_id = Identifier::from_str_value("orders").expect("valid topic id");
        let message = iggy_common::IggyMessage::builder()
            .payload(Bytes::from_static(b"no-id"))
            .build()
            .expect("valid message");
        assert_eq!(message.header.id, 0, "builder default id must be zero");
        let command = SendMessages {
            partitioning: Partitioning::partition_id(1),
            batch: IggyMessagesBatch::from(&vec![message]),
            ..Default::default()
        };

        let bytes = encode_send_messages(&stream_id, &topic_id, &command).expect("encodes");
        let metadata_length =
            u32::from_le_bytes(bytes[..4].try_into().expect("length prefix")) as usize;
        let batch = iggy_binary_protocol::batch::decode_batch_slice(&bytes[4 + metadata_length..])
            .expect("valid producer batch");
        let views: Vec<_> = batch.iter().collect();
        assert_ne!(views[0].header.id, 0, "zero id must be minted at encode");
    }

    #[test]
    fn send_messages_validate_rejects_oversized_partitioning_key() {
        let command = produce_command(Partitioning {
            kind: PartitioningKind::MessagesKey,
            length: 0,
            value: vec![0u8; 256],
        });
        assert!(command.validate().is_err());
    }

    #[test]
    fn poll_query_parses_with_documented_defaults() {
        let uri: Uri = "/streams/1/topics/1/messages?consumer_id=42"
            .parse()
            .expect("valid uri");
        let Query(query) = Query::<PollMessages>::try_from_uri(&uri).expect("parses");
        assert_eq!(query.consumer.kind, ConsumerKind::Consumer);
        assert_eq!(
            query.consumer.id,
            Identifier::numeric(42).expect("valid id")
        );
        assert_eq!(query.partition_id, Some(0));
        assert_eq!(query.strategy, PollingStrategy::offset(0));
        assert_eq!(query.count, 10);
        assert!(!query.auto_commit);
    }

    #[test]
    fn poll_query_parses_explicit_strategy_count_and_tolerates_consistency_param() {
        let uri: Uri = "/x?consumer_id=app&partition_id=3&kind=timestamp&value=42&count=5&auto_commit=true&consistency=linearizable"
            .parse()
            .expect("valid uri");
        let Query(query) = Query::<PollMessages>::try_from_uri(&uri).expect("parses");
        assert_eq!(
            query.consumer.id,
            Identifier::named("app").expect("valid id")
        );
        assert_eq!(query.partition_id, Some(3));
        assert_eq!(
            query.strategy,
            PollingStrategy::timestamp(IggyTimestamp::from(42))
        );
        assert_eq!(query.count, 5);
        assert!(query.auto_commit);
        let Query(consistency) = Query::<ConsistencyQuery>::try_from_uri(&uri).expect("parses");
        assert!(consistency.consistency == Consistency::Linearizable);
    }

    #[test]
    fn poll_wire_request_maps_query_onto_tcp_request_shape() {
        let stream_id = Identifier::from_str_value("orders").expect("valid stream id");
        let topic_id = Identifier::from_str_value("1").expect("valid topic id");
        let query = PollMessages {
            consumer: Consumer {
                kind: ConsumerKind::Consumer,
                id: Identifier::numeric(9).expect("valid id"),
            },
            partition_id: Some(4),
            strategy: PollingStrategy::next(),
            count: 25,
            auto_commit: true,
            ..Default::default()
        };
        let wire = poll_wire_request(&stream_id, &topic_id, &query).expect("maps");
        assert_eq!(wire.consumer.kind, 1);
        assert_eq!(
            wire.consumer.id,
            identifier_to_wire(&query.consumer.id).unwrap()
        );
        assert_eq!(wire.stream_id, identifier_to_wire(&stream_id).unwrap());
        assert_eq!(wire.topic_id, identifier_to_wire(&topic_id).unwrap());
        assert_eq!(wire.partition_id, Some(4));
        assert_eq!(wire.strategy.kind, PollingKind::Next.as_code());
        assert_eq!(wire.strategy.value, 0);
        assert_eq!(wire.count, 25);
        assert!(wire.auto_commit);
    }

    #[test]
    fn poll_wire_request_rejects_consumer_group_kind() {
        let stream_id = Identifier::from_str_value("orders").expect("valid stream id");
        let topic_id = Identifier::from_str_value("1").expect("valid topic id");
        let query = PollMessages {
            consumer: Consumer::group(Identifier::numeric(9).expect("valid id")),
            ..Default::default()
        };
        let error = poll_wire_request(&stream_id, &topic_id, &query).expect_err("must reject");
        assert!(matches!(error, IggyError::FeatureUnavailable));
    }

    #[test]
    fn consumer_offset_wire_request_defaults_omitted_partition_to_zero() {
        let stream_id = Identifier::numeric(1).expect("valid stream id");
        let topic_id = Identifier::numeric(1).expect("valid topic id");
        let query = GetConsumerOffset {
            consumer: Consumer::new(Identifier::numeric(7).expect("valid id")),
            partition_id: None,
        };
        let wire = consumer_offset_wire_request(&stream_id, &topic_id, &query).expect("maps");
        assert_eq!(wire.partition_id, Some(DEFAULT_PARTITION_ID));
        assert_eq!(wire.consumer.kind, 1);
    }

    #[test]
    fn consumer_offset_wire_request_maps_consumer_group_kind() {
        let stream_id = Identifier::numeric(1).expect("valid stream id");
        let topic_id = Identifier::numeric(1).expect("valid topic id");
        let query = GetConsumerOffset {
            consumer: Consumer::group(Identifier::numeric(7).expect("valid id")),
            partition_id: Some(2),
        };
        let wire = consumer_offset_wire_request(&stream_id, &topic_id, &query).expect("maps");
        assert_eq!(wire.consumer.kind, 2);
        assert_eq!(wire.partition_id, Some(2));
    }

    #[test]
    fn get_consumer_offset_query_parses_consumer_kind_param() {
        let uri: Uri = "/streams/1/topics/1/consumer-offsets?consumer_id=my-group&consumer_kind=consumer_group&partition_id=0"
            .parse()
            .expect("valid uri");
        let Query(query) = Query::<GetConsumerOffset>::try_from_uri(&uri).expect("parses");
        assert_eq!(query.consumer.kind, ConsumerKind::ConsumerGroup);
        assert_eq!(
            query.consumer.id,
            Identifier::named("my-group").expect("valid id")
        );
    }

    #[test]
    fn get_consumer_offset_query_defaults_consumer_kind_when_omitted() {
        let uri: Uri = "/streams/1/topics/1/consumer-offsets?consumer_id=42"
            .parse()
            .expect("valid uri");
        let Query(query) = Query::<GetConsumerOffset>::try_from_uri(&uri).expect("parses");
        assert_eq!(query.consumer.kind, ConsumerKind::Consumer);
    }

    #[test]
    fn store_consumer_offset_json_body_round_trips_consumer_group_kind() {
        let json = serde_json::json!({
            "consumer_id": "my-group",
            "consumer_kind": "consumer_group",
            "partition_id": 0,
            "offset": 42,
        });
        let command: StoreConsumerOffset =
            serde_json::from_value(json).expect("valid StoreConsumerOffset body");
        assert_eq!(command.consumer.kind, ConsumerKind::ConsumerGroup);
    }

    #[test]
    fn store_offset_wire_request_round_trips_with_quorum_ack() {
        let stream_id = Identifier::numeric(1).expect("valid stream id");
        let topic_id = Identifier::named("orders").expect("valid topic id");
        let command = StoreConsumerOffset {
            context: None,
            consumer: Consumer::new(Identifier::named("c1").expect("valid id")),
            partition_id: Some(1),
            offset: 42,
        };
        let request = store_offset_wire_request(&stream_id, &topic_id, &command).expect("maps");
        let bytes = request.to_bytes();
        assert_eq!(*bytes.last().expect("non-empty"), AckLevel::Quorum.as_u8());
        let (decoded, consumed) =
            StoreConsumerOffsetRequest::decode(&bytes).expect("decodes as the server does");
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, request);
        assert_eq!(decoded.consumer.kind, 1);
        assert_eq!(decoded.partition_id, Some(1));
        assert_eq!(decoded.offset, 42);
        assert_eq!(decoded.ack, AckLevel::Quorum);
    }

    #[test]
    fn store_offset_wire_request_passes_omitted_partition_through() {
        let stream_id = Identifier::numeric(1).expect("valid stream id");
        let topic_id = Identifier::numeric(2).expect("valid topic id");
        let command = StoreConsumerOffset {
            context: None,
            consumer: Consumer::new(Identifier::numeric(7).expect("valid id")),
            partition_id: None,
            offset: u64::MAX,
        };
        let request = store_offset_wire_request(&stream_id, &topic_id, &command).expect("maps");
        let bytes = request.to_bytes();
        let (decoded, consumed) =
            StoreConsumerOffsetRequest::decode(&bytes).expect("decodes as the server does");
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded.partition_id, None);
        assert_eq!(decoded.offset, u64::MAX);
        assert_eq!(decoded.ack, AckLevel::Quorum);
    }

    #[test]
    fn delete_offset_wire_request_round_trips_partition_variants() {
        let stream_id = Identifier::named("stream-1").expect("valid stream id");
        let topic_id = Identifier::numeric(2).expect("valid topic id");
        for partition_id in [Some(1), None] {
            let request = delete_offset_wire_request(
                &stream_id,
                &topic_id,
                &Consumer::new(Identifier::named("c1").expect("valid id")),
                partition_id,
            )
            .expect("maps");
            let bytes = request.to_bytes();
            assert_eq!(*bytes.last().expect("non-empty"), AckLevel::Quorum.as_u8());
            let (decoded, consumed) =
                DeleteConsumerOffsetRequest::decode(&bytes).expect("decodes as the server does");
            assert_eq!(consumed, bytes.len());
            assert_eq!(decoded, request);
            assert_eq!(decoded.consumer.kind, 1);
            assert_eq!(decoded.partition_id, partition_id);
            assert_eq!(decoded.ack, AckLevel::Quorum);
        }
    }

    #[test]
    fn delete_offset_query_parses_optional_partition_id() {
        let uri: Uri = "/x?partition_id=3".parse().expect("valid uri");
        let Query(query) = Query::<DeleteConsumerOffset>::try_from_uri(&uri).expect("parses");
        assert_eq!(query.partition_id, Some(3));
        let bare: Uri = "/x".parse().expect("valid uri");
        let Query(query) = Query::<DeleteConsumerOffset>::try_from_uri(&bare).expect("parses");
        assert_eq!(query.partition_id, None);
    }

    #[test]
    fn delete_offset_query_parses_consumer_kind_param() {
        let uri: Uri = "/x?consumer_kind=consumer_group&partition_id=3"
            .parse()
            .expect("valid uri");
        let Query(query) = Query::<DeleteConsumerOffset>::try_from_uri(&uri).expect("parses");
        assert_eq!(query.consumer_kind, ConsumerKind::ConsumerGroup);
        let bare: Uri = "/x".parse().expect("valid uri");
        let Query(query) = Query::<DeleteConsumerOffset>::try_from_uri(&bare).expect("parses");
        assert_eq!(query.consumer_kind, ConsumerKind::Consumer);
    }

    #[test]
    fn store_offset_wire_request_rejects_consumer_group_kind() {
        let stream_id = Identifier::numeric(1).expect("valid stream id");
        let topic_id = Identifier::named("orders").expect("valid topic id");
        let command = StoreConsumerOffset {
            context: None,
            consumer: Consumer::group(Identifier::numeric(9).expect("valid id")),
            partition_id: Some(1),
            offset: 42,
        };
        let error =
            store_offset_wire_request(&stream_id, &topic_id, &command).expect_err("must reject");
        assert!(matches!(error, IggyError::FeatureUnavailable));
    }

    #[test]
    fn refuse_consumer_group_rejects_group_kind() {
        let error = refuse_consumer_group(ConsumerKind::ConsumerGroup).expect_err("must reject");
        assert!(matches!(error, IggyError::FeatureUnavailable));
    }

    #[test]
    fn refuse_consumer_group_passes_non_group_kinds() {
        assert!(refuse_consumer_group(ConsumerKind::Consumer).is_ok());
        assert!(refuse_consumer_group(ConsumerKind::ExternalGroup).is_ok());
    }

    #[test]
    fn delete_offset_wire_request_rejects_consumer_group_kind() {
        let stream_id = Identifier::named("stream-1").expect("valid stream id");
        let topic_id = Identifier::numeric(2).expect("valid topic id");
        let error = delete_offset_wire_request(
            &stream_id,
            &topic_id,
            &Consumer::group(Identifier::numeric(9).expect("valid id")),
            Some(1),
        )
        .expect_err("must reject");
        assert!(matches!(error, IggyError::FeatureUnavailable));
    }

    /// Wrap one stored `SendMessages` batch (`[256B header][blob]`) as the
    /// poll fragment the owning shard replies, the shape
    /// `build_polled_messages_body` consumes.
    fn fragment_from_stored_batch(header: &BatchHeader, blob: &[u8]) -> PollFragments {
        let mut buffer = Owned::<MESSAGE_ALIGN>::zeroed(COMMAND_HEADER_SIZE + blob.len());
        header.encode_into(buffer.as_mut_slice());
        buffer.as_mut_slice()[COMMAND_HEADER_SIZE..].copy_from_slice(blob);
        let mut fragments = PollFragments::new();
        fragments.push(Fragment::whole(buffer.into()));
        fragments
    }

    #[test]
    fn streamed_poll_json_matches_serde_and_rejects_a_truncated_batch_before_streaming() {
        const HEADER_COUNT: u16 = 7_000;
        let headers = (0..HEADER_COUNT)
            .map(|key| (key.into(), 1u8.into()))
            .collect();
        let mut messages = IggyMessages::with_capacity(4);
        for (payload, user_headers) in [
            (Bytes::from_static(b"first"), None),
            (
                Bytes::from(vec![0xff; 1_000_001]),
                Some(user_headers_to_wire(&headers).into_bytes()),
            ),
            (Bytes::new(), Some(Bytes::from(vec![0xff; 99_999]))),
            (
                Bytes::from_static(b"last"),
                Some(Bytes::from_static(b"raw-header-bytes")),
            ),
        ] {
            messages.push(IggyMessage {
                header: IggyMessageHeader::default(),
                payload,
                user_headers,
            });
        }
        let namespace = server_common::sharding::IggyNamespace::new(0, 0, 3);
        let stored = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
        let body = build_polled_messages_body(
            3,
            3,
            iggy_common::PartitionContext::default(),
            fragment_from_stored_batch(&stored.header, &stored.blob),
            None,
        )
        .unwrap();
        assert!(PolledMessages::json_chunks_from_bytes(body.slice(..body.len() - 1)).is_err());
        let reply = PolledMessages::from_bytes(body.clone(), &PollingStrategy::first()).unwrap();
        let mut actual = Vec::new();
        for chunk in PolledMessages::json_chunks_from_bytes(body).unwrap() {
            let chunk = chunk.unwrap();
            assert!(chunk.len() < 128 * 1024, "chunk length {}", chunk.len());
            actual.extend(chunk);
        }
        assert_eq!(actual, serde_json::to_vec(&reply).unwrap());
    }

    /// Round-trip the poll route's encode/decode seam: the store's own batch
    /// writer (`SendMessagesOwned::from_messages`) is the encoder oracle,
    /// `build_polled_messages_body` re-encodes to the legacy wire body, and
    /// the SDK's `PolledMessages::from_bytes` must read back every field.
    #[test]
    fn polled_messages_body_decodes_into_common_polled_messages() {
        let mut messages = IggyMessages::with_capacity(2);
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                id: 7,
                origin_timestamp: 1_000,
                ..Default::default()
            },
            payload: Bytes::from_static(b"first"),
            user_headers: None,
        });
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                id: 8,
                origin_timestamp: 1_050,
                ..Default::default()
            },
            payload: Bytes::from_static(b"second"),
            user_headers: Some(Bytes::from_static(b"raw-header-bytes")),
        });
        let namespace = server_common::sharding::IggyNamespace::new(0, 0, 3);
        let stored =
            SendMessagesOwned::from_messages(namespace, &messages).expect("encodes stored batch");
        // The store stamps these on append; `from_messages` leaves them zero.
        let mut header = stored.header;
        header.base_offset = 41;
        header.base_timestamp = 999_999;

        let body = build_polled_messages_body(
            3,
            42,
            iggy_common::PartitionContext::default(),
            fragment_from_stored_batch(&header, &stored.blob),
            None,
        )
        .expect("re-encodes wire body");
        let polled = PolledMessages::from_bytes(body, &PollingStrategy::offset(41))
            .expect("decodes as the SDK does");

        assert_eq!(polled.partition_id, 3);
        assert_eq!(polled.current_offset, 42);
        assert_eq!(polled.count, 2);
        assert_eq!(polled.messages.len(), 2);
        assert_eq!(polled.messages[0].header.id, 7);
        assert_eq!(polled.messages[0].header.offset, 41);
        assert_eq!(polled.messages[0].header.timestamp, 999_999);
        assert_eq!(polled.messages[0].header.origin_timestamp, 1_000);
        assert_eq!(polled.messages[0].payload.as_ref(), b"first");
        assert!(polled.messages[0].user_headers.is_none());
        assert_eq!(polled.messages[1].header.id, 8);
        assert_eq!(polled.messages[1].header.offset, 42);
        assert_eq!(polled.messages[1].header.origin_timestamp, 1_050);
        assert_eq!(polled.messages[1].payload.as_ref(), b"second");
        assert_eq!(
            polled.messages[1].user_headers.as_deref(),
            Some(b"raw-header-bytes".as_ref())
        );
    }
}
