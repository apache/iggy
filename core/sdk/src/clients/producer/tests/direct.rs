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

//! Direct producer regression tests for encryption, linger timing, and idempotent send errors.

use super::*;
use crate::clients::ORDERING;
use crate::http::scripted_server::{Reply, ScriptedServer};

#[tokio::test(start_paused = true)]
async fn given_an_encrypting_inner_client_when_a_multi_chunk_direct_send_fails_should_return_all_failed_messages_encrypted_once()
 {
    for second_answer in [Answer::Refuse(IggyError::Unauthorized), Answer::Silence] {
        let cluster = FakeCluster::new(1);
        *cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
            incarnation: 7,
            configuration_epoch: 0,
            metadata_op: 11,
            view: 0,
            partitions_count: 1,
            primary_replica: 0,
        });
        let tcp = TcpClient::from_links(connected(&cluster, 1).await);
        let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
            Aes256GcmEncryptor::new(&[7; 32]).unwrap(),
        ));
        let inner = IggyClient::builder()
            .with_client(ClientWrapper::Tcp(tcp))
            .with_encryptor(Arc::clone(&encryptor))
            .build()
            .unwrap();
        let producer = producer_batching(Arc::new(ClientWrapper::Iggy(inner)), 1);
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation(0), second_answer],
        );

        let Err(IggyError::ProducerSendFailed {
            failed, committed, ..
        }) = producer
            .send(vec![message(b"m1"), message(b"m2"), message(b"m3")])
            .await
        else {
            panic!("the second chunk must fail");
        };

        assert_eq!(committed.len(), 1);
        assert_eq!(failed.len(), 2);
        let decrypted: Vec<Vec<u8>> = failed
            .iter()
            .map(|msg| {
                encryptor
                    .decrypt(&msg.payload)
                    .expect("every failed message must be encrypted exactly once")
            })
            .collect();
        assert_eq!(decrypted, vec![b"m2".to_vec(), b"m3".to_vec()]);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_last_sent_at_ahead_of_now_when_lingering_should_wait_the_full_linger_time() {
    const LINGER: Duration = Duration::from_millis(500);
    let (cluster, plain) = connected_producer().await;
    let producer = IggyProducerBuilder::new(
        plain.core.client.clone(),
        Identifier::numeric(1).unwrap(),
        "stream".to_owned(),
        Identifier::numeric(1).unwrap(),
        "topic".to_owned(),
        None,
        None,
    )
    .partitioning(Partitioning::partition_id(0))
    .direct(
        DirectConfig::builder()
            .batch_length(1)
            .linger_time(IggyDuration::new(LINGER))
            .build(),
    )
    .build();
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [confirmation(0), confirmation(1)],
    );
    // Simulate a previous send timestamp far ahead of the current reading.
    producer.core.last_sent_at.store(u64::MAX / 2, ORDERING);
    let started = Instant::now();

    producer.send(vec![message(b"first")]).await.unwrap();

    assert!(
        started.elapsed() >= LINGER,
        "expected full linger wait, elapsed={:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_two_producers_when_idempotent_resend_hits_other_blocker_should_report_lane_blocked()
{
    let (cluster, plain) = connected_producer().await;
    let idempotent = Arc::new(idempotent_producer(
        plain.core.client.clone(),
        Partitioning::partition_id(0),
    ));
    let other = Arc::new(producer_on(plain.core.client.clone()));
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [Answer::Silence, Answer::Silence],
    );

    // First send from idempotent producer times out and abandons op1;
    // while its resend is about to run, hold nothing and let `other` seize the lane first.
    let first = tokio::spawn({
        let idempotent = Arc::clone(&idempotent);
        async move { idempotent.send(vec![message(b"idem")]).await }
    });
    eventually("first idempotent attempt sent", || {
        cluster.count(SEND_MESSAGES_CODE) == 1
    })
    .await;
    let op1 = cluster.received(SEND_MESSAGES_CODE)[0].header.request;
    // Start `other` while op1 still blocks partition 0; `other` fails with LaneBlocked(op1)
    // unless `other` runs right after op1 is abandoned. Hold `SEND_MESSAGES_CODE` so `other`
    // grabs the lane after `idempotent` abandons op1 and before `idempotent`'s resend enters it.
    let second = tokio::spawn({
        let other = Arc::clone(&other);
        async move {
            loop {
                match other.send(vec![message(b"other")]).await {
                    Err(IggyError::ProducerSendFailed { cause, .. })
                        if *cause == IggyError::LaneBlocked(op1) =>
                    {
                        tokio::task::yield_now().await;
                    }
                    result => return result,
                }
            }
        }
    });

    let result = first.await.unwrap();
    let other_result = second.await.unwrap();
    let Err(IggyError::ProducerSendFailed {
        cause: other_cause, ..
    }) = other_result
    else {
        panic!("other producer must also end uncertain: {other_result:?}");
    };
    let IggyError::OperationUncertain(other_op) = *other_cause else {
        panic!("expected other producer to leave OperationUncertain: {other_cause:?}");
    };
    let Err(IggyError::ProducerSendFailed {
        cause, uncertain, ..
    }) = result
    else {
        panic!("idempotent send must fail: {result:?}");
    };
    assert_eq!(*cause, IggyError::LaneBlocked(other_op));
    assert_eq!(uncertain, 1);
}

#[tokio::test(start_paused = true)]
async fn given_an_idempotent_producer_at_epoch_max_when_its_id_is_cleared_before_send_should_fetch_a_new_id()
 {
    let (cluster, plain) = connected_producer().await;
    cluster
        .route
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .partitions_count = 2;
    let producer_under_test =
        idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
    let idempotence = producer_under_test.core.idempotence.as_ref().unwrap();
    let topic_producer =
        idempotence.topic_producer(producer_under_test.stream(), producer_under_test.topic());
    topic_producer.set_producer_id(42);
    // Advance to EPOCH_MAX so the next unwritten drop clears producer_id to None.
    let seq_lock = topic_producer.sequence(0);
    {
        let mut seq = seq_lock.lock().await;
        for _ in 0..BatchProducer::EPOCH_MAX {
            let p = idempotence
                .next_producer(&topic_producer, &mut seq)
                .unwrap();
            topic_producer.next_epoch(p);
        }
    }
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [Answer::Refuse(IggyError::ProducerUnknown), confirmation(0)],
    );
    // Sending at EPOCH_MAX gets ProducerUnknown -> next_epoch clears producer_id -> fetches a
    // fresh producer_id and succeeds.
    producer_under_test
        .send(vec![message(b"at-max")])
        .await
        .unwrap();

    let sent = sent_producers(&cluster);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], producer(42, BatchProducer::EPOCH_MAX, 0));
    assert_ne!(sent[1].producer_id(), 42);
    assert_eq!(sent[1].epoch(), 0);
    assert_eq!(sent[1].base_sequence(), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_missing_chosen_partition_when_sending_should_refresh_and_reselect_once() {
    for succeeds in [true, false] {
        let (cluster, producer) = connected_producer().await;
        cluster
            .route
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .partitions_count = 2;
        cluster.script(
            &endpoint(0),
            GET_TOPIC_CODE,
            [Answer::Body(topic_body(1)), Answer::Body(topic_body(2))],
        );
        let missing = IggyError::PartitionNotFound(
            0,
            Identifier::numeric(1).unwrap(),
            Identifier::numeric(1).unwrap(),
        );
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Refuse(missing.clone()),
                if succeeds {
                    confirmation_on(1, 0)
                } else {
                    Answer::Refuse(missing)
                },
            ],
        );

        let result = producer
            .send_with_partitioning(
                vec![message(b"new")],
                Some(Arc::new(Partitioning::balanced())),
            )
            .await;

        assert_eq!(result.is_ok(), succeeds, "{result:?}");
        if let Err(IggyError::ProducerSendFailed { cause, .. }) = result {
            assert!(matches!(*cause, IggyError::PartitionNotFound(..)));
        }
        assert_eq!(cluster.count(GET_TOPIC_CODE), 2);
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 2);
        assert_eq!(
            sent_partition(&sends[0].body),
            WirePartitioning::PartitionId(0)
        );
        assert_eq!(
            sent_partition(&sends[1].body),
            WirePartitioning::PartitionId(1)
        );
        assert_ne!(sends[0].header.request, sends[1].header.request);
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_explicit_idempotent_send_when_history_changes_should_retry_the_same_partition() {
    let (cluster, plain) = connected_producer().await;
    let sender = idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(3));
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [
            Answer::Refuse(IggyError::HistoryUnavailable),
            confirmation_on(3, 0),
        ],
    );

    sender.send(vec![message(b"one")]).await.unwrap();

    let sends = cluster.received(SEND_MESSAGES_CODE);
    assert_eq!(sends.len(), 2);
    assert_eq!(
        sent_partition(&sends[0].body),
        WirePartitioning::PartitionId(3)
    );
    assert!(sent_producer(&sends[0].body).is_some());
    assert_eq!(sends[0].body, sends[1].body);
    assert_ne!(sends[0].header.request, sends[1].header.request);
    assert_eq!(cluster.count(GET_TOPIC_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_idempotent_keyed_send_when_history_changes_should_not_repartition() {
    let (cluster, plain) = connected_producer().await;
    let sender = idempotent_producer(
        plain.core.client.clone(),
        Partitioning::messages_key_str("abc").unwrap(),
    );
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        [Answer::Body(topic_body(4)), Answer::Body(topic_body(8))],
    );
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [
            Answer::Silence,
            Answer::Refuse(IggyError::HistoryUnavailable),
        ],
    );

    let Err(IggyError::ProducerSendFailed {
        cause, uncertain, ..
    }) = sender.send(vec![message(b"one")]).await
    else {
        panic!("a new history cannot prove the previous send");
    };
    assert_eq!(*cause, IggyError::TransientNotCommitted);
    assert_eq!(uncertain, 1);
    assert_eq!(cluster.count(GET_TOPIC_CODE), 1);
    let sends = cluster.received(SEND_MESSAGES_CODE);
    assert_eq!(sends.len(), 2);
    assert_eq!(
        sent_partition(&sends[0].body),
        WirePartitioning::PartitionId(3)
    );
    assert_eq!(sends[0].body, sends[1].body);
}

#[tokio::test(start_paused = true)]
async fn given_a_direct_http_send_when_created_has_unreadable_confirmations_should_keep_the_commit()
{
    for reply in [
        Reply::text(201, "invalid json"),
        Reply::text(201, "{}").stalled_body(),
    ] {
        let server = ScriptedServer::start(vec![reply]).await;
        let producer = producer_on(Arc::new(ClientWrapper::Http(server.client())));
        let result = tokio::time::timeout(
            OPERATION_TIMEOUT * 2,
            producer.send_with_partitioning(
                vec![message(b"committed")],
                Some(Arc::new(Partitioning::balanced())),
            ),
        )
        .await
        .expect("a committed chunk must not wait indefinitely for confirmations");
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].line.starts_with("POST "));
        assert_eq!(result.unwrap().confirmations, []);
    }
}

#[tokio::test]
async fn given_a_passed_caller_deadline_when_sending_over_http_in_a_tight_loop_should_let_another_task_run()
 {
    const MAX_ATTEMPTS: usize = 10_000;
    let server = ScriptedServer::start(Vec::new()).await;
    let producer = producer_on(Arc::new(ClientWrapper::Http(server.client())));
    let other = tokio::spawn(async {});

    let attempts = iggy_common::with_binary_deadline(Instant::now(), async {
        let mut attempts = 0;
        while !other.is_finished() {
            let result = producer.send(vec![message(b"late")]).await;
            assert!(
                matches!(result, Err(IggyError::ProducerSendFailed {
                ref cause, uncertain: 0, ..
            }) if **cause == IggyError::TransientNotAccepted),
                "{result:?}"
            );
            attempts += 1;
            assert!(attempts < MAX_ATTEMPTS, "the other task never ran");
        }
        attempts
    })
    .await;

    assert!(attempts > 0, "the send must be refused at least once");
    assert!(server.requests().is_empty());
}

/// Refuses every batch with an error that the caller may retry.
#[derive(Debug)]
struct RefusingPartitioner;

impl Partitioner for RefusingPartitioner {
    fn calculate_partition_id(
        &self,
        _stream_id: &Identifier,
        _topic_id: &Identifier,
        _messages: &[IggyMessage],
    ) -> Result<u32, IggyError> {
        Err(IggyError::TransientNotAccepted)
    }
}

#[tokio::test]
async fn given_a_partitioner_that_refuses_when_sending_in_a_tight_loop_should_let_another_task_run()
{
    const MAX_ATTEMPTS: usize = 10_000;
    let (cluster, plain) = connected_producer().await;
    let producer = IggyProducerBuilder::new(
        plain.core.client.clone(),
        Identifier::numeric(1).unwrap(),
        "stream".to_owned(),
        Identifier::numeric(1).unwrap(),
        "topic".to_owned(),
        None,
        None,
    )
    .partitioner(Arc::new(RefusingPartitioner))
    .direct(DirectConfig::builder().build())
    .build();
    let other = tokio::spawn(async {});

    let mut attempts = 0;
    while !other.is_finished() {
        let result = producer.send(vec![message(b"refused")]).await;
        assert!(
            matches!(result, Err(IggyError::ProducerSendFailed {
                ref cause, uncertain: 0, ..
            }) if **cause == IggyError::TransientNotAccepted),
            "{result:?}"
        );
        attempts += 1;
        assert!(attempts < MAX_ATTEMPTS, "the other task never ran");
    }

    assert!(attempts > 0, "the send must be refused at least once");
    assert!(cluster.received(SEND_MESSAGES_CODE).is_empty());
}

#[tokio::test]
async fn given_a_signed_in_producer_when_another_user_signs_in_before_a_direct_send_starts_should_refuse_the_send()
 {
    let (cluster, producer) = connected_producer().await;
    let mut send = Box::pin(producer.send(vec![message(b"first user")]));

    // Force the next budget check to suspend the send before it starts.
    while tokio::task::coop::has_budget_remaining() {
        tokio::task::coop::consume_budget().await;
    }
    assert!(futures::poll!(&mut send).is_pending());
    let client = &producer.core.client;
    client.logout_user().await.unwrap();
    client.login_user("other", "other").await.unwrap();

    let result = send.await;
    assert!(
        matches!(result, Err(IggyError::ProducerSendFailed {
            ref cause, uncertain: 0, ..
        }) if **cause == IggyError::Unauthenticated),
        "{result:?}"
    );
    assert!(cluster.received(SEND_MESSAGES_CODE).is_empty());
}

#[tokio::test]
async fn given_a_proxy_success_when_status_is_not_created_should_report_an_uncertain_send() {
    for reply in [
        Reply::text(200, "<html>proxy</html>"),
        Reply::text(202, r#"{"confirmations":[]}"#),
        Reply::text(204, ""),
    ] {
        let server = ScriptedServer::start(vec![reply]).await;
        let producer = producer_on(Arc::new(ClientWrapper::Http(server.client())));
        let result = producer
            .send_with_partitioning(
                vec![message(b"unknown")],
                Some(Arc::new(Partitioning::balanced())),
            )
            .await;
        assert!(
            matches!(result, Err(IggyError::ProducerSendFailed {
            ref cause, uncertain: 1, ..
        }) if **cause == IggyError::TransientNotCommitted),
            "{result:?}"
        );
        assert_eq!(server.requests().len(), 1);
    }
}

#[tokio::test]
async fn given_a_multi_chunk_http_send_when_a_chunk_loses_its_confirmation_body_should_return_only_confirmations_before_first_gap()
 {
    let confirmed_reply = |base_offset: u64| {
        Reply::text(
            201,
            &format!(
                r#"{{"confirmations":[{{"stream_id":1,"topic_id":1,"partition_id":0,"base_offset":{base_offset}}}]}}"#
            ),
        )
    };
    // First chunk loses its confirmation body, second chunk succeeds: must return empty instead
    // of placing the second chunk's confirmation at index 0.
    {
        let server =
            ScriptedServer::start(vec![Reply::text(201, "invalid json"), confirmed_reply(10)])
                .await;
        let producer = producer_batching(Arc::new(ClientWrapper::Http(server.client())), 1);
        let response = producer
            .send_with_partitioning(
                vec![message(b"c0"), message(b"c1")],
                Some(Arc::new(Partitioning::balanced())),
            )
            .await
            .unwrap();
        assert_eq!(response.confirmations, []);
    }

    // First chunk confirms, second loses body, third confirms, fourth fails:
    // error carries only chunk 0's confirmation before the first gap.
    {
        let server = ScriptedServer::start(vec![
            confirmed_reply(0),
            Reply::text(201, "invalid json"),
            confirmed_reply(2),
            Reply::text(401, r#"{"code":"unauthorized","reason":"denied"}"#),
        ])
        .await;
        let producer = producer_batching(Arc::new(ClientWrapper::Http(server.client())), 1);
        let Err(IggyError::ProducerSendFailed {
            committed, failed, ..
        }) = producer
            .send_with_partitioning(
                vec![
                    message(b"c0"),
                    message(b"c1"),
                    message(b"c2"),
                    message(b"c3"),
                ],
                Some(Arc::new(Partitioning::balanced())),
            )
            .await
        else {
            panic!("fourth chunk must fail");
        };
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].base_offset, 0);
        assert_eq!(failed.len(), 1);
    }
}
