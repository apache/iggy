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

use super::*;

#[tokio::test(start_paused = true)]
async fn given_raw_send_metadata_when_validating_should_reject_malformed_and_unresolved_before_wire()
 {
    let f = Fixture::new().await;
    for partitioning in [
        WirePartitioning::Balanced,
        WirePartitioning::MessagesKey(b"key".to_vec()),
    ] {
        let payload = encoded_send(&partitioning);
        assert_eq!(
            f.driver.send_raw(SEND_MESSAGES_CODE, payload, None).await,
            Err(IggyError::FeatureUnavailable)
        );
    }
    let mut invalid = encoded_send(&WirePartitioning::PartitionId(PARTITION_ID)).to_vec();
    invalid[..size_of::<u32>()].copy_from_slice(&u32::MAX.to_le_bytes());
    for payload in [Bytes::new(), Bytes::from(invalid)] {
        assert_eq!(
            f.driver.send_raw(SEND_MESSAGES_CODE, payload, None).await,
            Err(IggyError::InvalidCommand)
        );
    }
    assert!(f.sends().is_empty());
    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_raw_cancel_when_sent_should_refuse_it_before_the_wire() {
    let f = Fixture::new().await;
    assert_eq!(
        f.driver
            .send_raw(CANCEL_DEFERRED_REQUEST_CODE, Bytes::new(), None)
            .await,
        Err(IggyError::InvalidCommand)
    );
    assert!(f.sends().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_raw_send_with_length_prefixed_metadata_when_sent_should_route_the_unchanged_frame() {
    let f = Fixture::new().await;
    let payload = encoded_send(&WirePartitioning::PartitionId(PARTITION_ID));
    f.driver
        .send_raw(SEND_MESSAGES_CODE, payload.clone(), None)
        .await
        .unwrap();
    let sends = f.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].endpoint, endpoint(PRIMARY));
    assert_eq!(sends[0].body, payload);
    assert_eq!(sends[0].header.partition_incarnation, ROUTE.incarnation);
}

#[tokio::test(start_paused = true)]
async fn given_balanced_send_when_partition_disappears_should_refresh_count_and_reselect_only_once()
{
    for rejected_again in [false, true] {
        let f = Fixture::new().await;
        let route = PartitionEpochRouteResponse {
            partitions_count: 2,
            ..ROUTE
        };
        *f.cluster.route.lock().unwrap() = Some(route);
        f.cluster.script(
            &endpoint(0),
            GET_TOPIC_CODE,
            [Answer::Body(topic_body(2)), Answer::Body(topic_body(1))],
        );
        let missing = IggyError::PartitionNotFound(1, f.topic_id.clone(), f.stream_id.clone());
        // The metadata primary confirms each miss of the partition primary.
        f.cluster.script(
            &endpoint(0),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            [
                route_body(route),
                route_body(route),
                Answer::Refuse(missing.clone()),
                route_body(PartitionEpochRouteResponse {
                    partitions_count: 1,
                    metadata_op: 11,
                    ..route
                }),
                Answer::Refuse(missing.clone()),
            ],
        );
        let final_answer = if rejected_again {
            Answer::Refuse(missing.clone())
        } else {
            Answer::Commit(COMMIT)
        };
        f.script_sends([
            Answer::Commit(COMMIT),
            Answer::Refuse(missing.clone()),
            final_answer,
        ]);
        let client = TcpClient::from_links(f.driver.links);
        let mut messages = [IggyMessage::from_str("payload").unwrap()];
        client
            .send_messages(
                &f.stream_id,
                &f.topic_id,
                &Partitioning::balanced(),
                &mut messages,
            )
            .await
            .unwrap();
        let result = client
            .send_messages(
                &f.stream_id,
                &f.topic_id,
                &Partitioning::balanced(),
                &mut messages,
            )
            .await;
        if rejected_again {
            assert_eq!(result.unwrap_err(), missing);
        } else {
            result.unwrap();
        }
        let sent = f.cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(
            sent.iter().map(sent_partition).collect::<Vec<_>>(),
            [0, 1, 0]
        );
        assert_ne!(sent[1].header.request, sent[2].header.request);
        assert_eq!(
            f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE),
            if rejected_again { 5 } else { 4 }
        );
        assert_eq!(f.cluster.count(GET_TOPIC_CODE), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_balanced_send_when_history_changes_twice_should_reselect_only_once() {
    let fixture = Fixture::new().await;
    fixture.cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        [Answer::Body(topic_body(1)), Answer::Body(topic_body(2))],
    );
    fixture.script_sends(repeat_n(Answer::Refuse(IggyError::HistoryUnavailable), 2));
    let client = TcpClient::from_links(fixture.driver.links);
    let mut messages = [IggyMessage::from_str("payload").unwrap()];
    let result = client
        .send_messages(
            &fixture.stream_id,
            &fixture.topic_id,
            &Partitioning::balanced(),
            &mut messages,
        )
        .await;

    assert_eq!(result.unwrap_err(), IggyError::HistoryUnavailable);
    let sends = fixture.cluster.received(SEND_MESSAGES_CODE);
    assert_eq!(sends.iter().map(sent_partition).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(fixture.cluster.count(GET_TOPIC_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_keyed_send_when_history_changes_should_keep_the_original_operation() {
    let fixture = Fixture::new().await;
    fixture
        .cluster
        .script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(4))]);
    fixture.script_sends([
        Answer::Refuse(IggyError::TransientNotCommitted),
        Answer::Refuse(IggyError::HistoryUnavailable),
    ]);
    let client = TcpClient::from_links(fixture.driver.links);
    let mut messages = [IggyMessage::from_str("payload").unwrap()];
    let result = client
        .send_messages(
            &fixture.stream_id,
            &fixture.topic_id,
            &Partitioning::messages_key_str("abc").unwrap(),
            &mut messages,
        )
        .await;

    let sends = fixture.cluster.received(SEND_MESSAGES_CODE);
    assert_eq!(sends.len(), 2);
    let operation = sends[0].header.request;
    assert_eq!(
        result.unwrap_err(),
        IggyError::OperationUncertain(operation)
    );
    assert!(client.retains_operation(operation));
    assert_eq!(sends[0].body, sends[1].body);
    assert_eq!(
        bytemuck::bytes_of(&sends[0].header),
        bytemuck::bytes_of(&sends[1].header)
    );
    assert_eq!(fixture.cluster.count(GET_TOPIC_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_explicit_or_uncertain_send_when_partition_is_missing_should_never_choose_another() {
    for uncertain in [false, true] {
        let f = Fixture::new().await;
        f.cluster
            .script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(2))]);
        let missing = IggyError::PartitionNotFound(1, f.topic_id.clone(), f.stream_id.clone());
        let mut answers = Vec::new();
        if uncertain {
            answers.push(Answer::Refuse(IggyError::TransientNotCommitted));
        }
        answers.push(Answer::Refuse(missing.clone()));
        f.script_sends(answers);
        // The metadata primary confirms the miss of the partition primary.
        f.cluster.script(
            &endpoint(0),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            [route_body(ROUTE), Answer::Refuse(missing.clone())],
        );
        let client = TcpClient::from_links(f.driver.links);
        let partitioning = if uncertain {
            Partitioning::balanced()
        } else {
            Partitioning::partition_id(PARTITION_ID)
        };
        let mut messages = [IggyMessage::from_str("payload").unwrap()];
        let result = client
            .send_messages(&f.stream_id, &f.topic_id, &partitioning, &mut messages)
            .await;
        let sent = f.cluster.received(SEND_MESSAGES_CODE);
        if uncertain {
            assert_eq!(
                result.unwrap_err(),
                IggyError::OperationUncertain(sent[0].header.request)
            );
            assert_eq!(sent.len(), 2);
            assert_eq!(
                bytemuck::bytes_of(&sent[0].header),
                bytemuck::bytes_of(&sent[1].header)
            );
            assert_eq!(f.cluster.count(GET_TOPIC_CODE), 1);
        } else {
            assert_eq!(result.unwrap_err(), missing);
            assert_eq!(sent.len(), 1);
            assert_eq!(f.cluster.count(GET_TOPIC_CODE), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_balanced_send_when_its_topic_is_gone_at_the_refresh_should_fail_with_topic_not_found()
 {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        [Answer::Body(topic_body(2)), Answer::Body(Vec::new())],
    );
    let missing = IggyError::PartitionNotFound(0, f.topic_id.clone(), f.stream_id.clone());
    // The metadata primary confirms the miss of the partition primary.
    f.cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(ROUTE), Answer::Refuse(missing.clone())],
    );
    f.script_sends([Answer::Refuse(missing)]);
    let client = TcpClient::from_links(f.driver.links);
    let mut messages = [IggyMessage::from_str("payload").unwrap()];

    let result = client
        .send_messages(
            &f.stream_id,
            &f.topic_id,
            &Partitioning::balanced(),
            &mut messages,
        )
        .await;

    assert_eq!(
        result.unwrap_err(),
        IggyError::TopicIdNotFound(f.topic_id.clone(), f.stream_id.clone())
    );
    assert_eq!(f.cluster.count(GET_TOPIC_CODE), 2);
    assert_eq!(f.cluster.count(SEND_MESSAGES_CODE), 1);
}

fn sent_partition(sent: &Received) -> u32 {
    let (length, body) = sent.body.split_first_chunk().unwrap();
    let header =
        SendMessagesHeader::decode_from(&body[..u32::from_le_bytes(*length) as usize]).unwrap();
    let WirePartitioning::PartitionId(partition) = header.partitioning else {
        panic!("wire send must name a partition");
    };
    partition
}

fn encoded_send(partitioning: &WirePartitioning) -> Bytes {
    let mut payload = BytesMut::new();
    SendMessagesEncoder::encode(
        &mut payload,
        &WireIdentifier::numeric(1),
        &WireIdentifier::numeric(2),
        partitioning,
        &[RawMessage {
            id: 1,
            origin_timestamp: 0,
            headers: None,
            payload: PAYLOAD,
        }],
    )
    .unwrap();
    payload.freeze()
}
