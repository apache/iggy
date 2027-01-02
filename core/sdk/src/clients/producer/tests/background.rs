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

//! Writes of a background worker: the partition it targets and the retries of a write.

use super::*;
use crate::clients::producer_sharding::{QUEUE_CAPACITY, ShardMessage};
use crate::http::scripted_server::{Reply, ScriptedServer};
use futures::future::join_all;
use iggy_common::{SendMessagesResponse, calculate_32};
use std::collections::HashSet;

fn partitioned_producer(
    client: Arc<ClientWrapper>,
    partitioner: Arc<CountingPartitioner>,
) -> IggyProducerBuilder {
    IggyProducerBuilder::new(
        client,
        Identifier::numeric(1).unwrap(),
        "stream".to_owned(),
        Identifier::numeric(1).unwrap(),
        "topic".to_owned(),
        None,
        None,
    )
    .partitioner(partitioner)
}

/// Picks partition 1 and counts its calls.
#[derive(Debug, Default)]
struct CountingPartitioner(AtomicUsize);

impl Partitioner for CountingPartitioner {
    fn calculate_partition_id(
        &self,
        _stream_id: &Identifier,
        _topic_id: &Identifier,
        _messages: &[IggyMessage],
    ) -> Result<u32, IggyError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }
}

#[tokio::test(start_paused = true)]
async fn given_each_partitioning_when_a_worker_asks_for_the_target_should_name_its_partition() {
    let (cluster, producer) = connected_producer().await;
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        (0..4).map(|_| Answer::Body(topic_body(2))),
    );
    let target = |partitioning: Partitioning| {
        producer.core.target_partition(
            producer.stream(),
            producer.topic(),
            &[],
            Some(Arc::new(partitioning)),
        )
    };

    assert_eq!(
        target(Partitioning::balanced()).await.unwrap(),
        SendTarget::Picked {
            partition_id: 0,
            partitions_count: 2
        }
    );
    assert_eq!(
        target(Partitioning::balanced()).await.unwrap(),
        SendTarget::Picked {
            partition_id: 1,
            partitions_count: 2
        }
    );
    assert_eq!(
        target(Partitioning::partition_id(1)).await.unwrap(),
        SendTarget::Partition(1)
    );
    let keyed = target(Partitioning::messages_key_str("order-42").unwrap())
        .await
        .unwrap();
    assert!(
        matches!(
            keyed,
            SendTarget::Keyed {
                partition_id: 0 | 1,
                partitions_count: 2
            }
        ),
        "{keyed:?}"
    );
    assert_eq!(
        target(Partitioning::messages_key_str("order-42").unwrap())
            .await
            .unwrap(),
        keyed
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_picked_partition_that_is_gone_when_a_worker_writes_to_it_should_return_the_batch_for_another()
 {
    const PAYLOAD: &[u8] = b"plaintext of the record";
    for idempotent in [false, true] {
        let (cluster, plain) = connected_producer().await;
        let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
            Aes256GcmEncryptor::new(&[1; 32]).unwrap(),
        ));
        let mut builder = background_builder(plain.core.client.clone()).encryptor(encryptor);
        if idempotent {
            builder = builder.idempotent();
        }
        let producer = builder.build();
        let balanced = Some(Arc::new(Partitioning::balanced()));
        cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(1))]);
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Refuse(missing_partition(1)), confirmation_on(0, 0)],
        );

        let gone = producer
            .core
            .send_to_partition(
                producer.stream(),
                producer.topic(),
                PartitionBatch::new(vec![message(PAYLOAD)]),
                balanced.clone(),
                1,
            )
            .await;

        let Err(PartitionSendError::Missing { batch, error }) = gone else {
            panic!("idempotent={idempotent}: {gone:?}");
        };
        assert_eq!(cause_of(Err(error)), missing_partition(1));
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
        assert_eq!(cluster.count(GET_TOPIC_CODE), 0);

        let target = producer
            .core
            .retarget_partition(
                producer.stream(),
                producer.topic(),
                batch.messages(),
                balanced.clone(),
            )
            .await;
        let written = producer
            .core
            .send_to_partition(producer.stream(), producer.topic(), batch, balanced, 0)
            .await;

        assert_eq!(
            target.unwrap(),
            SendTarget::Picked {
                partition_id: 0,
                partitions_count: 1
            }
        );
        assert!(written.is_ok(), "idempotent={idempotent}: {written:?}");
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(
            sent_partition(&sends[1].body),
            WirePartitioning::PartitionId(0)
        );
        assert_eq!(
            sends[0].body.len(),
            sends[1].body.len(),
            "idempotent={idempotent}: the messages are encrypted once"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_topic_that_is_gone_when_a_worker_asks_for_another_target_should_fail_the_batch() {
    let (cluster, producer) = connected_producer().await;
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );

    let target = producer
        .core
        .retarget_partition(
            producer.stream(),
            producer.topic(),
            &[],
            Some(Arc::new(Partitioning::balanced())),
        )
        .await;

    assert_eq!(
        cause_of(target.map(|target| panic!("{target:?}"))),
        IggyError::Unauthorized
    );
}

#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_picked_partition_is_gone_should_fail_the_batch() {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [Answer::Refuse(missing_partition(1))],
    );
    producer.core.end_write_retries();

    let result = producer
        .core
        .send_to_partition(
            producer.stream(),
            producer.topic(),
            PartitionBatch::new(vec![message(b"new")]),
            Some(Arc::new(Partitioning::balanced())),
            1,
        )
        .await;

    let Err(PartitionSendError::Failed(error)) = result else {
        panic!("{result:?}");
    };
    assert_eq!(cause_of(Err(error)), missing_partition(1));
}

/// Two names of one topic have one producer each, so nothing but the worker keeps their order.
#[tokio::test(start_paused = true)]
async fn given_a_topic_named_in_two_ways_when_the_first_write_is_refused_should_write_in_send_order()
 {
    let named = |name: &str| Identifier::named(name).unwrap();
    let read_by_serde = |name: &str| -> Identifier {
        serde_json::from_str(&serde_json::to_string(&named(name)).unwrap()).unwrap()
    };
    let numbered = || Identifier::numeric(1).unwrap();
    for (stream, topic) in [
        (numbered(), numbered()),
        (read_by_serde("stream"), read_by_serde("topic")),
    ] {
        let (cluster, plain) = connected_producer().await;
        let producer = background_producer(plain.core.client.clone());
        let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            refusals
                .take(REFUSALS)
                .chain([confirmation(0), confirmation(1)]),
        );
        let second = format!("{stream:?}");

        producer
            .send_to(
                Arc::new(named("stream")),
                Arc::new(named("topic")),
                vec![message(b"first")],
                None,
            )
            .await
            .unwrap();
        producer
            .send_to(
                Arc::new(stream),
                Arc::new(topic),
                vec![message(b"second")],
                None,
            )
            .await
            .unwrap();
        tokio::time::timeout(100 * OPERATION_TIMEOUT, async {
            while cluster.count(SEND_MESSAGES_CODE) < REFUSALS + 2 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("both are written");
        producer.shutdown().await;

        let sends = cluster.received(SEND_MESSAGES_CODE);
        let carries = |payload: &[u8], body: &[u8]| {
            body.windows(payload.len()).any(|window| window == payload)
        };
        let (last, earlier) = sends.split_last().unwrap();
        assert!(
            earlier.iter().all(|sent| carries(b"first", &sent.body)),
            "{second}"
        );
        assert!(carries(b"second", &last.body), "{second}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_waiting_batches_when_another_name_of_their_topic_comes_should_share_their_order() {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let named = Arc::new(Identifier::named("topic").unwrap());
    let other = Arc::new(Identifier::numeric(2).unwrap());
    let topic = producer.core.topic_id.clone();
    let stream = producer.core.stream_id.clone();

    let waiting = producer.core.topic_order(&stream, &topic).await.unwrap();
    let same_kind = producer.core.topic_order(&stream, &other).await.unwrap();
    assert!(!Arc::ptr_eq(&same_kind.key, &waiting.key));
    assert_eq!(cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 0);
    drop(same_kind);
    let shared = producer.core.topic_order(&stream, &named).await.unwrap();

    assert!(Arc::ptr_eq(&shared.key, &waiting.key));
}

#[tokio::test(start_paused = true)]
async fn given_batches_of_another_topic_when_a_name_of_the_other_kind_comes_should_keep_its_own_order()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let named = Arc::new(Identifier::named("other").unwrap());
    let topic = producer.core.topic_id.clone();
    let stream = producer.core.stream_id.clone();
    let waiting = producer.core.topic_order(&stream, &topic).await.unwrap();
    let route = cluster.route.lock().unwrap().unwrap();
    let other_topic = PartitionEpochRouteResponse {
        incarnation: route.incarnation + 1,
        ..route
    };
    cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [other_topic, route].map(|route| Answer::Body(route.to_bytes().to_vec())),
    );

    let own = producer.core.topic_order(&stream, &named).await.unwrap();

    assert!(!Arc::ptr_eq(&own.key, &waiting.key));
}

#[tokio::test(start_paused = true)]
async fn given_no_answer_about_another_name_when_its_batches_are_written_should_stop_waiting() {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let named = Arc::new(Identifier::named("topic").unwrap());
    let topic = producer.core.topic_id.clone();
    let stream = producer.core.stream_id.clone();
    let waiting = producer.core.topic_order(&stream, &topic).await.unwrap();
    *cluster.route.lock().unwrap() = None;
    let started = Instant::now();

    let blocked = producer.core.topic_order(&stream, &named).await;
    assert_eq!(blocked.unwrap_err(), IggyError::TransientNotAccepted);
    assert_eq!(started.elapsed(), OPERATION_TIMEOUT);

    let written = async {
        tokio::time::sleep(OPERATION_TIMEOUT / 2).await;
        drop(waiting);
    };
    let (own, ()) = tokio::join!(producer.core.topic_order(&stream, &named), written);

    assert_eq!(own.unwrap().key.topic, named);
    assert!(started.elapsed() < 2 * OPERATION_TIMEOUT);
}

/// Without a ready link, a signed-out client refuses the lookup of the other name without a wait.
#[tokio::test(start_paused = true)]
async fn given_a_signed_out_client_without_a_link_when_retrying_another_name_in_a_tight_loop_should_let_the_waiting_batches_end()
 {
    const MAX_ATTEMPTS: usize = 10_000;
    let (cluster, plain) = connected_producer().await;
    let client = plain.core.client.clone();
    let producer = background_producer(client.clone());
    let named = Arc::new(Identifier::named("topic").unwrap());
    let topic = producer.core.topic_id.clone();
    let stream = producer.core.stream_id.clone();
    let waiting = producer.core.topic_order(&stream, &topic).await.unwrap();
    client.logout_user().await.unwrap();
    cluster.down.lock().unwrap().insert(endpoint(0));
    cluster.drop_connections(&endpoint(0));
    let ClientWrapper::Tcp(tcp) = &*client else {
        unreachable!("the producer runs on TCP")
    };
    eventually("the client has no ready link", || {
        tcp.driver.links().ready_replicas().is_empty()
    })
    .await;
    let written = tokio::spawn(async move { drop(waiting) });

    let mut refusals = 0;
    let own = loop {
        match producer.core.topic_order(&stream, &named).await {
            Ok(own) => break own,
            Err(error) => assert_eq!(error, IggyError::Unauthenticated),
        }
        refusals += 1;
        assert!(refusals < MAX_ATTEMPTS, "the other task never ran");
    };

    assert!(refusals > 0, "the lookup must be refused at first");
    assert_eq!(own.key.topic, named);
    written.await.unwrap();
}

/// On one thread the worker empties its queue only after the sender yields, so a sender that yields
/// before the queue is full does not yield because of the queue.
#[tokio::test]
async fn given_room_in_the_queue_when_sending_in_a_tight_loop_should_let_another_task_run() {
    let (_cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let other = tokio::spawn(async {});

    let mut sends = 0;
    while !other.is_finished() {
        producer.send(vec![message(b"new")]).await.unwrap();
        sends += 1;
        assert!(
            sends < QUEUE_CAPACITY,
            "only a full queue let the other task run"
        );
    }

    assert!(sends > 0, "the other task ran before the first send");
}

/// The clock stands still until everything waits, so it goes straight to the deadline.
#[tokio::test(start_paused = true)]
async fn given_an_http_server_that_stalls_when_another_name_of_a_waiting_topic_comes_should_give_up_at_the_deadline()
 {
    let server = ScriptedServer::start(vec![Reply::stall()]).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    let named = Arc::new(Identifier::named("topic").unwrap());
    let topic = producer.core.topic_id.clone();
    let stream = producer.core.stream_id.clone();
    let _waiting = producer.core.topic_order(&stream, &topic).await.unwrap();
    let started = Instant::now();

    let blocked = tokio::time::timeout(
        2 * OPERATION_TIMEOUT,
        producer.core.topic_order(&stream, &named),
    )
    .await
    .expect("the lookup ends with the deadline of the send");

    assert_eq!(blocked.unwrap_err(), IggyError::TransientNotAccepted);
    assert_eq!(started.elapsed(), OPERATION_TIMEOUT);
}

#[tokio::test]
async fn given_many_waiting_topics_of_one_stream_when_a_name_comes_over_http_should_read_the_stream_once()
 {
    const TOPICS: u32 = 100;
    const NAMED: u32 = 42;
    let topics: Vec<_> = (0..TOPICS).map(|id| format!("topic-{id}")).collect();
    let server = ScriptedServer::start(vec![Reply::stream_of(&topics)]).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    let stream = producer.core.stream_id.clone();
    let mut waiting = Vec::new();
    for id in 0..TOPICS {
        let topic = Arc::new(Identifier::numeric(id).unwrap());
        waiting.push(producer.core.topic_order(&stream, &topic).await.unwrap());
    }
    let named = Arc::new(Identifier::named(&topics[NAMED as usize]).unwrap());

    let shared = producer.core.topic_order(&stream, &named).await.unwrap();

    assert!(Arc::ptr_eq(&shared.key, &waiting[NAMED as usize].key));
    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0].line.starts_with("GET /streams/1 "),
        "{requests:?}"
    );
}

#[tokio::test]
async fn given_a_number_as_a_name_when_its_topic_has_waiting_batches_should_share_their_order_only_over_http()
 {
    let server = ScriptedServer::start(Vec::new()).await;
    let (cluster, plain) = connected_producer().await;
    let one = Arc::new(Identifier::numeric(1).unwrap());
    let spellings = [["1", "1"], ["01", "1"], ["1", "01"], ["+1", "001"]]
        .map(|names| names.map(|name| Arc::new(Identifier::named(name).unwrap())));
    let http = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    let waiting = http.core.topic_order(&one, &one).await.unwrap();

    for [stream, topic] in &spellings {
        let shared = http.core.topic_order(stream, topic).await.unwrap();

        assert!(Arc::ptr_eq(&shared.key, &waiting.key), "{stream}/{topic}");
    }
    assert!(server.requests().is_empty());

    let binary = background_producer(plain.core.client.clone());
    let mut orders = HashSet::new();
    for [stream, topic] in &spellings {
        orders.insert(Arc::clone(
            &binary.core.topic_order(stream, topic).await.unwrap().key,
        ));
    }
    assert_eq!(orders.len(), spellings.len());
    assert_eq!(cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 0);
}

/// The batch behind was never sent, so it fails with `TransientNotAccepted` whatever refused the
/// first one.
#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_server_refused_a_topic_should_not_ask_again_under_another_name()
 {
    for (status, refused) in [
        (503, IggyError::TransientNotAccepted),
        (507, IggyError::FreeSpaceReserveReached),
    ] {
        let replies = (0..1000).map(|_| Reply::error(status, &refused)).collect();
        let server = ScriptedServer::start(replies).await;
        let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
        let [first, second] = ["1", "01"].map(|name| Arc::new(Identifier::named(name).unwrap()));
        let _waiting = producer.core.topic_order(&first, &first).await.unwrap();
        producer.core.end_write_retries();
        assert_eq!(
            cause_of(write_unrouted_to(&producer, &first, &first).await),
            refused
        );
        assert!(!server.requests().is_empty(), "{refused:?}");
        tokio::time::sleep(OPERATION_TIMEOUT).await;

        let behind = write_unrouted_to(&producer, &second, &second).await;

        assert_eq!(
            cause_of(behind),
            IggyError::TransientNotAccepted,
            "{refused:?}"
        );
        assert!(server.requests().is_empty(), "{refused:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_partitioner_when_a_worker_writes_to_its_target_should_call_it_once() {
    let (cluster, plain) = connected_producer().await;
    let partitioner = Arc::new(CountingPartitioner::default());
    let producer = partitioned_producer(plain.core.client.clone(), partitioner.clone()).build();
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation_on(1, 0)]);
    let batch = PartitionBatch::new(vec![message(b"new")]);

    let target = producer
        .core
        .target_partition(producer.stream(), producer.topic(), batch.messages(), None)
        .await;
    let result = producer
        .core
        .send_to_partition(producer.stream(), producer.topic(), batch, None, 1)
        .await;

    assert_eq!(target.unwrap(), SendTarget::Partition(1));
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(partitioner.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        sent_partition(&cluster.received(SEND_MESSAGES_CODE)[0].body),
        WirePartitioning::PartitionId(1)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_partitioner_and_an_encryptor_when_a_worker_asks_for_the_target_should_leave_the_pick_to_the_send()
 {
    let (_cluster, plain) = connected_producer().await;
    let partitioner = Arc::new(CountingPartitioner::default());
    let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
        Aes256GcmEncryptor::new(&[1; 32]).unwrap(),
    ));
    let producer = partitioned_producer(plain.core.client.clone(), partitioner.clone())
        .encryptor(encryptor)
        .build();

    let target = producer
        .core
        .target_partition(
            producer.stream(),
            producer.topic(),
            &[message(b"new")],
            None,
        )
        .await;

    assert_eq!(target.unwrap(), SendTarget::Unknown);
    assert_eq!(partitioner.0.load(Ordering::SeqCst), 0);
}

/// Fails its first call and picks partition 0 after it.
#[derive(Debug, Default)]
struct FailingOncePartitioner(AtomicUsize);

impl Partitioner for FailingOncePartitioner {
    fn calculate_partition_id(
        &self,
        _stream_id: &Identifier,
        _topic_id: &Identifier,
        _messages: &[IggyMessage],
    ) -> Result<u32, IggyError> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(IggyError::InvalidCommand)
        } else {
            Ok(0)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_partitioner_that_fails_when_a_worker_targets_a_batch_should_report_it_without_another_call()
 {
    let (cluster, plain) = connected_producer().await;
    let partitioner = Arc::new(FailingOncePartitioner::default());
    let (failures, failed) = flume::unbounded();
    let producer = IggyProducerBuilder::new(
        plain.core.client.clone(),
        Identifier::numeric(1).unwrap(),
        "stream".to_owned(),
        Identifier::numeric(1).unwrap(),
        "topic".to_owned(),
        None,
        None,
    )
    .partitioner(partitioner.clone())
    .background(
        BackgroundConfig::builder()
            .error_callback(Arc::new(Box::new(FailedBatches(failures))))
            .build(),
    )
    .build();

    producer.send(vec![message(b"new")]).await.unwrap();
    producer.shutdown().await;

    let failure = failed.try_recv().expect("the batch fails");
    assert_eq!(*failure.cause, IggyError::InvalidCommand);
    assert_eq!(failure.messages.len(), 1);
    assert_eq!(failure.messages[0].payload, Bytes::from_static(b"new"));
    assert_eq!(partitioner.0.load(Ordering::SeqCst), 1);
    assert!(cluster.received(SEND_MESSAGES_CODE).is_empty());
}

#[tokio::test]
async fn given_an_http_client_when_a_worker_asks_for_an_explicit_target_should_name_the_partition()
{
    let client = HttpClient::create(Arc::new(HttpClientConfig::default())).unwrap();
    let producer = background_producer(Arc::new(ClientWrapper::Http(client)));

    let target = producer
        .core
        .target_partition(
            producer.stream(),
            producer.topic(),
            &[],
            Some(Arc::new(Partitioning::partition_id(3))),
        )
        .await;

    assert_eq!(target.unwrap(), SendTarget::Partition(3));
}

#[tokio::test]
async fn given_an_http_client_when_a_server_picks_the_partition_should_not_look_for_its_count() {
    let client = HttpClient::create(Arc::new(HttpClientConfig::default())).unwrap();
    let http = Arc::new(ClientWrapper::Http(client));
    let nested = IggyClient::create(
        ClientWrapper::Http(HttpClient::create(Arc::new(HttpClientConfig::default())).unwrap()),
        None,
        None,
    );
    for client in [http, Arc::new(ClientWrapper::Iggy(nested))] {
        let producer = background_producer(client);
        let (stream, topic) = (producer.stream(), producer.topic());
        let partitioning = Partitioning::balanced();

        let routed = producer
            .core
            .client
            .routed_partition_count(stream, topic, &partitioning);
        let target = producer
            .core
            .target_partition(stream, topic, &[], Some(Arc::new(partitioning)))
            .await;

        assert_eq!(routed, Err(IggyError::FeatureUnavailable));
        assert_eq!(target.unwrap(), SendTarget::Unknown);
    }
}

#[tokio::test(start_paused = true)]
async fn given_no_cached_route_when_a_worker_targets_batches_of_several_keys_should_look_up_the_topic_once()
 {
    let (cluster, plain) = connected_producer().await;
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        (0..4).map(|_| Answer::Body(topic_body(2))),
    );
    let producer = background_builder(plain.core.client.clone())
        .background(
            BackgroundConfig::builder()
                .batch_length(4)
                .linger_time(IggyDuration::new_from_secs(60))
                .build(),
        )
        .build();

    for key in ["a", "b", "c", "d"] {
        let partitioning = Partitioning::messages_key_str(key).unwrap();
        producer
            .send_with_partitioning(vec![message(b"new")], Some(Arc::new(partitioning)))
            .await
            .unwrap();
    }
    producer.shutdown().await;

    assert_eq!(cluster.received(GET_TOPIC_CODE).len(), 1);
    assert_eq!(cluster.received(SEND_MESSAGES_CODE).len(), 4);
}

#[tokio::test(start_paused = true)]
async fn given_a_count_lookup_in_flight_when_a_caller_signs_in_again_should_look_up_for_the_new_session()
 {
    let (cluster, plain) = connected_producer().await;
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        (0..2).map(|_| Answer::Body(topic_body(1))),
    );
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation(0)]);
    cluster.hold(GET_TOPIC_CODE);
    let (failures, failed) = flume::unbounded();
    let producer = background_builder(plain.core.client.clone())
        .partitioning(Partitioning::balanced())
        .background(
            BackgroundConfig::builder()
                .batch_size(1)
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        )
        .build();
    producer.send(vec![message(b"old")]).await.unwrap();
    eventually("the first lookup arrives", || {
        cluster.count(GET_TOPIC_CODE) == 1
    })
    .await;
    plain.core.client.login_user("iggy", "iggy").await.unwrap();

    producer.send(vec![message(b"new")]).await.unwrap();
    eventually("the new session looks up for itself", || {
        cluster.count(GET_TOPIC_CODE) == 2
    })
    .await;
    cluster.release(GET_TOPIC_CODE);
    producer.shutdown().await;

    let failed: Vec<_> = failed.drain().collect();
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(*failed[0].cause, IggyError::Unauthenticated);
    assert_eq!(failed[0].messages[0].payload, Bytes::from_static(b"old"));
    assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_count_lookup_in_flight_when_a_route_tells_the_count_should_target_without_it() {
    let (cluster, plain) = connected_producer().await;
    cluster
        .route
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .partitions_count = 2;
    cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Silence]);
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation(0)]);
    let producer = background_producer(plain.core.client.clone());
    let target = || {
        producer.core.target_partition(
            producer.stream(),
            producer.topic(),
            &[],
            Some(Arc::new(Partitioning::balanced())),
        )
    };
    let mut unanswered = Box::pin(target());
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut unanswered)
            .await
            .is_err(),
        "no route tells the count yet"
    );
    write(&producer, b"caches the route").await.unwrap();

    let routed = tokio::time::timeout(Duration::from_secs(1), target())
        .await
        .expect("the cached count needs no lookup");

    assert_eq!(
        routed.unwrap(),
        SendTarget::Picked {
            partition_id: 0,
            partitions_count: 2
        }
    );
    drop(unanswered);
}

#[tokio::test(start_paused = true)]
async fn given_a_key_when_history_changes_should_retry_in_the_new_partition_before_the_next_batch()
{
    for (background, idempotent) in [(false, false), (false, true), (true, false), (true, true)] {
        let (cluster, plain) = connected_producer().await;
        let mut builder = background_builder(plain.core.client.clone())
            .partitioning(Partitioning::messages_key_str("abc").unwrap());
        if idempotent {
            builder = builder.idempotent();
        }
        let producer = if background {
            builder
                .background(BackgroundConfig::builder().batch_length(1).build())
                .build()
        } else {
            builder.direct(DirectConfig::builder().build()).build()
        };
        topic_is(&cluster, 0, 4);
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                confirmation_on(3, 0),
                Answer::Refuse(IggyError::HistoryUnavailable),
                confirmation_on(7, 0),
                confirmation_on(7, 1),
            ],
        );
        producer.send(vec![message(b"warm")]).await.unwrap();
        eventually("the first send warms the route", || {
            cluster.count(SEND_MESSAGES_CODE) == 1
        })
        .await;
        topic_is(&cluster, 0, 8);
        cluster.route.lock().unwrap().as_mut().unwrap().incarnation += 1;
        producer.send(vec![message(b"first")]).await.unwrap();
        eventually("the refused batch is retried", || {
            cluster.count(SEND_MESSAGES_CODE) == 3
        })
        .await;
        producer.send(vec![message(b"second")]).await.unwrap();
        producer.shutdown().await;

        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(
            sends
                .iter()
                .map(|sent| sent_partition(&sent.body))
                .collect::<Vec<_>>(),
            [3, 3, 7, 7].map(WirePartitioning::PartitionId),
            "background={background}, idempotent={idempotent}"
        );
        assert_ne!(sends[1].header.request, sends[2].header.request);
        assert_eq!(sends[1].header.partition_incarnation, 7);
        assert_eq!(sends[2].header.partition_incarnation, 8);
        assert_eq!(cluster.count(GET_TOPIC_CODE), 2);
        if idempotent {
            let sections = sent_producers(&cluster);
            assert_eq!(sections[0].producer_id(), sections[2].producer_id());
            assert_eq!(sections[1].base_sequence(), 1);
            assert_eq!(sections[2].base_sequence(), 0);
            assert_eq!(sections[3], sections[2].next(1));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_topic_that_grew_while_idle_when_writing_one_key_should_pick_the_same_partition_for_each_write()
 {
    const OLD_COUNT: u32 = 2;
    const NEW_COUNT: u32 = 3;
    let key = (0..100)
        .map(|id| format!("key-{id}"))
        .find(|key| {
            let hash = calculate_32(key.as_bytes());
            hash % OLD_COUNT != hash % NEW_COUNT
        })
        .unwrap();
    let (cluster, producer) = connected_producer().await;
    let grow = |partitions_count| {
        let mut route = cluster.route.lock().unwrap();
        route.as_mut().unwrap().partitions_count = partitions_count;
        drop(route);
        cluster.script(
            &endpoint(0),
            GET_TOPIC_CODE,
            [Answer::Body(topic_body(partitions_count))],
        );
    };
    let write = || {
        let partitioning = Arc::new(Partitioning::messages_key_str(&key).unwrap());
        producer.send_with_partitioning(vec![message(b"new")], Some(partitioning))
    };
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, (0..3).map(confirmation));
    grow(OLD_COUNT);
    write().await.unwrap();
    grow(NEW_COUNT);
    tokio::time::sleep(OPERATION_TIMEOUT).await;

    write().await.unwrap();
    write().await.unwrap();

    let hash = calculate_32(key.as_bytes());
    let sent: Vec<_> = cluster
        .received(SEND_MESSAGES_CODE)
        .iter()
        .map(|sent| sent_partition(&sent.body))
        .collect();
    assert_eq!(
        sent,
        [OLD_COUNT, NEW_COUNT, NEW_COUNT].map(|count| WirePartitioning::PartitionId(hash % count))
    );
}

/// What the route cache knows about the partition of a key when the topic grows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyRoute {
    Idle,
    Stale,
    Missing,
    /// Idle, and every replica refuses its lookup.
    Refused,
}

const REPLICAS: u8 = 3;
const BUSY: u32 = 0;
/// The partition of the key while the topic has 2 partitions.
const OLD_PARTITION: u32 = 1;
/// The partition of the key once the topic has 3 partitions.
const NEW_PARTITION: u32 = 2;

fn topic_is(cluster: &FakeCluster, primary_replica: u8, partitions_count: u32) {
    *cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
        incarnation: 7,
        configuration_epoch: 0,
        metadata_op: 9 + u64::from(partitions_count),
        view: 0,
        partitions_count,
        primary_replica,
    });
    for replica in 0..REPLICAS {
        cluster.unscript(&endpoint(replica), GET_TOPIC_CODE);
        cluster.script(
            &endpoint(replica),
            GET_TOPIC_CODE,
            (0..4).map(|_| Answer::Body(topic_body(partitions_count))),
        );
    }
}

fn refuse_route_lookups(cluster: &FakeCluster, times: usize) {
    for replica in 0..REPLICAS {
        cluster.script(
            &endpoint(replica),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            (0..times).map(|_| Answer::Refuse(IggyError::TransientNotAccepted)),
        );
    }
}

async fn write_to(producer: &IggyProducer, partition_id: u32) -> Result<(), IggyError> {
    let partitioning = Arc::new(Partitioning::partition_id(partition_id));
    producer
        .send_with_partitioning(vec![message(b"new")], Some(partitioning))
        .await
        .map(drop)
}

/// Leaves the old partition with `route` and the busy one with a primary that answered lately.
async fn prepare_routes(cluster: &FakeCluster, producer: &IggyProducer, route: KeyRoute) {
    topic_is(cluster, 1, 2);
    if route != KeyRoute::Missing {
        cluster.script(&endpoint(1), SEND_MESSAGES_CODE, [confirmation(0)]);
        write_to(producer, OLD_PARTITION).await.unwrap();
    }
    if route == KeyRoute::Stale {
        cluster.script(
            &endpoint(1),
            SEND_MESSAGES_CODE,
            [Answer::RefuseInView(IggyError::TransientNotAccepted, 1)],
        );
        refuse_route_lookups(cluster, REFUSALS * 100);
        write_to(producer, OLD_PARTITION).await.unwrap_err();
        for replica in 0..REPLICAS {
            cluster.unscript(&endpoint(replica), GET_PARTITION_EPOCH_ROUTE_CODE);
        }
    }
    topic_is(cluster, 0, 2);
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, (0..4).map(confirmation));
    write_to(producer, BUSY).await.unwrap();
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(3)).await;
        write_to(producer, BUSY).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_topic_that_grew_when_the_route_of_a_key_is_not_in_use_should_count_again_before_the_pick()
 {
    let key = (0..100)
        .map(|id| format!("key-{id}"))
        .find(|key| {
            let hash = calculate_32(key.as_bytes());
            hash % 2 == OLD_PARTITION && hash % 3 == NEW_PARTITION
        })
        .unwrap();
    let keyed = || Some(Arc::new(Partitioning::messages_key_str(&key).unwrap()));
    for (route, topic_reads) in [
        (KeyRoute::Idle, 0),
        (KeyRoute::Stale, 1),
        (KeyRoute::Missing, 0),
        (KeyRoute::Refused, 2),
    ] {
        let cluster = FakeCluster::new(REPLICAS);
        let client = TcpClient::from_links(connected(&cluster, REPLICAS.into()).await);
        let producer = producer_on(Arc::new(ClientWrapper::Tcp(client)));
        prepare_routes(&cluster, &producer, route).await;
        topic_is(&cluster, 1, 3);
        cluster.script(&endpoint(1), SEND_MESSAGES_CODE, (0..2).map(confirmation));
        if route == KeyRoute::Refused {
            refuse_route_lookups(&cluster, 2);
        }
        let reads = cluster.count(GET_TOPIC_CODE);

        let target = producer
            .core
            .target_partition(producer.stream(), producer.topic(), &[], keyed())
            .await;
        for _ in 0..2 {
            producer
                .send_with_partitioning(vec![message(b"new")], keyed())
                .await
                .unwrap();
        }

        assert_eq!(
            target.unwrap(),
            SendTarget::Keyed {
                partition_id: NEW_PARTITION,
                partitions_count: 3
            },
            "{route:?}"
        );
        assert_eq!(
            cluster.count(GET_TOPIC_CODE) - reads,
            topic_reads,
            "{route:?}"
        );
        let sends = cluster.received(SEND_MESSAGES_CODE);
        for sent in &sends[sends.len() - 2..] {
            assert_eq!(
                sent_partition(&sent.body),
                WirePartitioning::PartitionId(NEW_PARTITION),
                "{route:?}"
            );
        }
    }
}

/// More refusals than one operation deadline retries.
const REFUSALS: usize = 120;

/// The refusals that prove that the partition committed nothing of a write.
const WROTE_NOTHING: [IggyError; 2] = [
    IggyError::TransientNotAccepted,
    IggyError::FreeSpaceReserveReached,
];

#[tokio::test(start_paused = true)]
async fn given_a_background_write_refused_past_its_deadline_when_the_partition_accepts_should_deliver_it()
 {
    for refusal in WROTE_NOTHING {
        let (cluster, plain) = connected_producer().await;
        let producer = background_producer(plain.core.client.clone());
        let refusals = std::iter::repeat_with(|| Answer::Refuse(refusal.clone()));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            refusals.take(REFUSALS).chain([confirmation(0)]),
        );
        let started = Instant::now();

        let result = producer
            .core
            .send_to_partition(
                producer.stream(),
                producer.topic(),
                PartitionBatch::new(vec![message(b"new")]),
                None,
                0,
            )
            .await
            .map_err(PartitionSendError::into_error);

        assert!(result.is_ok(), "{refusal:?}: {result:?}");
        assert!(started.elapsed() > OPERATION_TIMEOUT, "{refusal:?}");
        assert_eq!(
            cluster.received(SEND_MESSAGES_CODE).len(),
            REFUSALS + 1,
            "{refusal:?}"
        );
    }
}

/// The idempotent loop resends a refused chunk itself, with the same producer section. A resend
/// from the plain loop would start a new epoch.
#[tokio::test(start_paused = true)]
async fn given_an_idempotent_background_write_refused_past_its_deadline_when_the_partition_accepts_should_deliver_it()
 {
    for refusal in WROTE_NOTHING {
        let (cluster, plain) = connected_producer().await;
        let producer = background_builder(plain.core.client.clone())
            .idempotent()
            .build();
        let refusals = std::iter::repeat_with(|| Answer::Refuse(refusal.clone()));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            refusals.take(REFUSALS).chain([confirmation(0)]),
        );
        let started = Instant::now();

        let result = write(&producer, b"new").await;

        assert!(result.is_ok(), "{refusal:?}: {result:?}");
        assert!(started.elapsed() > OPERATION_TIMEOUT, "{refusal:?}");
        let sections = sent_producers(&cluster);
        assert_eq!(sections.len(), REFUSALS + 1, "{refusal:?}");
        let first = super::producer(sections[0].producer_id(), 0, 0);
        assert_eq!(
            sections.iter().find(|section| **section != first),
            None,
            "{refusal:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_background_write_with_an_unknown_outcome_when_a_replay_proves_the_commit_should_not_send_it_again()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [Answer::Silence, confirmation(0)],
    );

    let result = producer
        .core
        .send_to_partition(
            producer.stream(),
            producer.topic(),
            PartitionBatch::new(vec![message(b"new")]),
            None,
            0,
        )
        .await
        .map_err(PartitionSendError::into_error);

    assert!(result.is_ok(), "{result:?}");
    let requests: Vec<_> = cluster
        .received(SEND_MESSAGES_CODE)
        .iter()
        .map(|sent| sent.header.request)
        .collect();
    assert!(requests.len() >= 2, "{requests:?}");
    assert!(requests.iter().all(|request| *request == requests[0]));
}

#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_background_write_is_refused_should_report_it() {
    for refusal in WROTE_NOTHING {
        let (cluster, plain) = connected_producer().await;
        let producer = background_producer(plain.core.client.clone());
        let refusals = std::iter::repeat_with(|| Answer::Refuse(refusal.clone()));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            refusals.take(REFUSALS).chain([confirmation(0)]),
        );
        producer.core.end_write_retries();

        let result = producer
            .core
            .send_to_partition(
                producer.stream(),
                producer.topic(),
                PartitionBatch::new(vec![message(b"new")]),
                None,
                0,
            )
            .await
            .map_err(PartitionSendError::into_error);

        let Err(IggyError::ProducerSendFailed { cause, .. }) = result else {
            panic!("{refusal:?}: expected a failed send, got {result:?}");
        };
        assert_eq!(*cause, refusal);
        assert!(
            cluster.received(SEND_MESSAGES_CODE).len() < REFUSALS,
            "{refusal:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_idempotent_background_write_with_an_unknown_outcome_when_retries_end_should_keep_the_operation_without_a_resend()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_builder(plain.core.client.clone())
        .idempotent()
        .build();
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        std::iter::repeat_n(Answer::Silence, 8),
    );
    let end_retries = async {
        eventually("the write is sent", || {
            cluster.received(SEND_MESSAGES_CODE).len() == 1
        })
        .await;
        producer.core.end_write_retries();
    };

    let (result, ()) = tokio::join!(
        producer.core.send_to_partition(
            producer.stream(),
            producer.topic(),
            PartitionBatch::new(vec![message(b"new")]),
            None,
            0,
        ),
        end_retries
    );

    let cause = cause_of(result.map_err(PartitionSendError::into_error));
    let IggyError::OperationUncertain(op) = cause else {
        panic!("expected an unknown outcome, got {cause:?}");
    };
    assert_eq!(cluster.received(SEND_MESSAGES_CODE).len(), 1);
    assert!(producer.core.client.retains_operation(op));
}

/// A background write to partition 0 of the topic of `producer`.
async fn write(
    producer: &IggyProducer,
    payload: &'static [u8],
) -> Result<SendMessagesResponse, IggyError> {
    producer
        .core
        .send_to_partition(
            producer.stream(),
            producer.topic(),
            PartitionBatch::new(vec![message(payload)]),
            None,
            0,
        )
        .await
        .map_err(PartitionSendError::into_error)
}

fn missing_partition(partition_id: u32) -> IggyError {
    IggyError::PartitionNotFound(
        partition_id as usize,
        Identifier::numeric(1).unwrap(),
        Identifier::numeric(1).unwrap(),
    )
}

fn cause_of(result: Result<SendMessagesResponse, IggyError>) -> IggyError {
    match result {
        Err(IggyError::ProducerSendFailed { cause, .. }) => *cause,
        other => panic!("expected a failed send, got {other:?}"),
    }
}

fn sent_requests(cluster: &FakeCluster) -> Vec<u64> {
    cluster
        .received(SEND_MESSAGES_CODE)
        .iter()
        .map(|sent| sent.header.request)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn given_an_idempotent_background_write_with_an_unknown_outcome_when_its_replay_is_refused_should_replay_it_until_it_commits()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_builder(plain.core.client.clone())
        .idempotent()
        .build();
    let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        std::iter::once(Answer::Silence)
            .chain(refusals.take(REFUSALS))
            .chain([confirmation(0), confirmation(1)]),
    );

    write(&producer, b"1").await.unwrap();
    write(&producer, b"2").await.unwrap();

    let requests = sent_requests(&cluster);
    let (first, second) = requests.split_at(requests.len() - 1);
    assert_eq!(first.len(), REFUSALS + 2);
    assert!(
        first.iter().all(|request| *request == first[0]),
        "{first:?}"
    );
    assert_ne!(second[0], first[0]);
    let sections = sent_producers(&cluster);
    let id = sections[0].producer_id();
    assert_eq!(sections[0], super::producer(id, 0, 0));
    assert_eq!(
        *sections.last().unwrap(),
        super::producer(id, 0, 1),
        "the next chunk follows the replayed one"
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_idempotent_background_write_with_an_unknown_outcome_when_the_session_is_replaced_should_resend_the_same_section()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_builder(plain.core.client.clone())
        .idempotent()
        .build();
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [
            Answer::Silence,
            Answer::Refuse(IggyError::StaleClient),
            Answer::Refuse(IggyError::TransientNotAccepted),
            confirmation(0),
        ],
    );

    let result = write(&producer, b"1").await;

    assert!(result.is_ok(), "{result:?}");
    let requests = sent_requests(&cluster);
    assert_eq!(requests.len(), 4, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    assert_ne!(
        requests[1], requests[2],
        "the new session has a new request"
    );
    let sections = sent_producers(&cluster);
    assert!(
        sections.iter().all(|section| *section == sections[0]),
        "{sections:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_background_write_with_an_unknown_outcome_when_its_replay_is_refused_for_good_should_report_it()
 {
    for (idempotent, refusal) in [
        (false, IggyError::Unauthorized),
        (true, IggyError::ProducerEpochFenced),
    ] {
        let (cluster, plain) = connected_producer().await;
        let mut builder = background_builder(plain.core.client.clone());
        if idempotent {
            builder = builder.idempotent();
        }
        let producer = builder.build();
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Silence, Answer::Refuse(refusal.clone())],
        );

        let failed = cause_of(write(&producer, b"1").await);
        let next = cause_of(write(&producer, b"2").await);

        let requests = sent_requests(&cluster);
        assert_eq!(requests.len(), 2, "{refusal}: {requests:?}");
        assert_eq!(failed, IggyError::OperationUncertain(requests[0]));
        assert_eq!(
            next,
            if idempotent {
                IggyError::ProducerEpochFenced
            } else {
                IggyError::LaneBlocked(requests[0])
            }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_an_uncertain_write_blocks_the_next_one_should_report_the_blocker_without_a_replay()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        std::iter::repeat_n(Answer::Silence, 8),
    );
    producer.core.end_write_retries();
    let uncertain = cause_of(write(&producer, b"1").await);
    let sends = sent_requests(&cluster);
    assert_eq!(uncertain, IggyError::OperationUncertain(sends[0]));
    let started = Instant::now();

    let blocked = cause_of(write(&producer, b"2").await);

    assert_eq!(blocked, IggyError::LaneBlocked(sends[0]));
    assert!(started.elapsed() < OPERATION_TIMEOUT);
    assert_eq!(sent_requests(&cluster), sends);
}

#[tokio::test(start_paused = true)]
async fn given_a_pause_before_a_rewrite_when_the_retries_end_should_stop_waiting_and_not_write() {
    /// Deep enough into the backoff for a pause of up to its cap.
    const RETRY: u32 = 16;

    let (_cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let started = Instant::now();

    let (writes_again, ()) = tokio::join!(producer.core.pause_before_rewrite(RETRY), async {
        producer.core.end_write_retries();
    });

    assert!(!writes_again);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert!(!producer.core.pause_before_rewrite(0).await);
}

#[tokio::test(start_paused = true)]
async fn given_a_send_waiting_for_the_space_of_a_refused_write_when_retries_end_should_queue_it_and_shut_down()
 {
    let (cluster, plain) = connected_producer().await;
    let batch_bytes = ShardMessage {
        stream: Arc::new(Identifier::numeric(1).unwrap()),
        topic: Arc::new(Identifier::numeric(1).unwrap()),
        messages: vec![message(b"a")],
        partitioning: None,
    }
    .get_size_bytes();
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
    .background(
        BackgroundConfig::builder()
            .max_buffer_size(batch_bytes)
            .build(),
    )
    .build();
    let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        refusals.take(100 * REFUSALS),
    );
    producer.send(vec![message(b"a")]).await.unwrap();
    eventually("the write is refused", || {
        !cluster.received(SEND_MESSAGES_CODE).is_empty()
    })
    .await;
    let end_retries = async {
        tokio::time::sleep(OPERATION_TIMEOUT).await;
        producer.end_write_retries();
    };

    let started = Instant::now();

    let (queued, ()) = tokio::join!(producer.send(vec![message(b"b")]), end_retries);

    queued.unwrap();
    assert!(
        started.elapsed() < 3 * OPERATION_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
    tokio::time::timeout(OPERATION_TIMEOUT, producer.shutdown())
        .await
        .expect("the shutdown ends within one deadline");
}

#[tokio::test(start_paused = true)]
async fn given_a_client_that_encrypts_when_a_worker_picks_the_partition_and_resends_should_encrypt_once()
 {
    const PAYLOAD: &[u8] = b"plaintext of the record";
    for idempotent in [false, true] {
        let (cluster, _plain) = connected_producer().await;
        let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
            Aes256GcmEncryptor::new(&[1; 32]).unwrap(),
        ));
        let encrypting = IggyClient::create(
            ClientWrapper::Tcp(TcpClient::from_links(connected(&cluster, 1).await)),
            None,
            Some(encryptor),
        );
        cluster.script(
            &endpoint(0),
            GET_TOPIC_CODE,
            (0..4).map(|_| Answer::Body(topic_body(1))),
        );
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Refuse(IggyError::TransientNotAccepted),
                confirmation(0),
            ],
        );
        let mut builder = background_builder(Arc::new(ClientWrapper::Iggy(encrypting)))
            .partitioning(Partitioning::balanced());
        if idempotent {
            builder = builder.idempotent();
        }
        let producer = builder.build();

        producer.send(vec![message(PAYLOAD)]).await.unwrap();
        producer.shutdown().await;

        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 2, "idempotent={idempotent}");
        assert!(
            !sends[0]
                .body
                .windows(PAYLOAD.len())
                .any(|window| window == PAYLOAD),
            "idempotent={idempotent}"
        );
        assert_eq!(
            sends[0].body.len(),
            sends[1].body.len(),
            "idempotent={idempotent}"
        );
    }
}

/// Shuts a producer down whose batches the cluster refuses, and returns what each failed with.
async fn shut_down_refused(
    cluster: &FakeCluster,
    refused: u32,
    producer: IggyProducerBuilder,
) -> Vec<ErrorCtx> {
    const BATCHES: usize = 3;
    cluster.script(
        &endpoint(0),
        refused,
        std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
            .take(REFUSALS * 100),
    );
    let (failures, failed) = flume::unbounded();
    let producer = producer
        .background(
            BackgroundConfig::builder()
                .batch_size(1)
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        )
        .build();
    for _ in 0..BATCHES {
        producer.send(vec![message(b"new")]).await.unwrap();
    }
    // The worker takes the sends one by one, since the stop would merge them.
    tokio::time::sleep(Duration::from_secs(1)).await;
    producer.shutdown().await;
    let failed: Vec<_> = failed.drain().collect();
    assert_eq!(failed.len(), BATCHES);
    failed
}

#[tokio::test(start_paused = true)]
async fn given_senders_that_wait_for_buffer_room_when_the_retries_end_should_wait_for_one_refusal()
{
    const SENDERS: usize = 4;
    let (cluster, plain) = connected_producer().await;
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
            .take(REFUSALS * 100),
    );
    let one_batch = ShardMessage {
        stream: plain.core.stream_id.clone(),
        topic: plain.core.topic_id.clone(),
        messages: vec![message(b"new")],
        partitioning: None,
    };
    let (failures, failed) = flume::unbounded();
    let producer = background_builder(plain.core.client.clone())
        .background(
            BackgroundConfig::builder()
                .batch_size(1)
                .max_buffer_size(one_batch.get_size_bytes())
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        )
        .build();
    let sends = join_all((0..SENDERS).map(|_| producer.send(vec![message(b"new")])));
    let started = Instant::now();

    let (sent, ()) = tokio::join!(sends, async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        producer.end_write_retries();
    });
    producer.shutdown().await;

    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
    assert_eq!(failed.drain().count(), SENDERS);
    let elapsed = started.elapsed();
    assert!(elapsed < 2 * OPERATION_TIMEOUT, "{elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn given_an_encryptor_when_a_shutdown_ends_unsent_batches_should_hand_all_of_them_back_encrypted_once()
 {
    let key = EncryptorKind::Aes256Gcm(Aes256GcmEncryptor::new(&[1; 32]).unwrap());
    let encryptor = Arc::new(key);
    for in_the_client in [false, true] {
        for (refused, partitioning) in [
            (SEND_MESSAGES_CODE, Partitioning::partition_id(0)),
            (GET_TOPIC_CODE, Partitioning::balanced()),
        ] {
            let (cluster, plain) = connected_producer().await;
            let builder = if in_the_client {
                let encrypting = IggyClient::create(
                    ClientWrapper::Tcp(TcpClient::from_links(connected(&cluster, 1).await)),
                    None,
                    Some(encryptor.clone()),
                );
                background_builder(Arc::new(ClientWrapper::Iggy(encrypting)))
            } else {
                background_builder(plain.core.client.clone()).encryptor(encryptor.clone())
            };

            let failed =
                shut_down_refused(&cluster, refused, builder.partitioning(partitioning)).await;

            for failure in failed {
                assert_eq!(*failure.cause, IggyError::TransientNotAccepted);
                let payload = encryptor.decrypt(&failure.messages[0].payload);
                assert_eq!(
                    payload,
                    Ok(b"new".to_vec()),
                    "in_the_client={in_the_client}, refused={refused}"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_client_that_encrypts_when_a_batch_fails_behind_a_refusal_should_hand_it_back_encrypted_once()
 {
    let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
        Aes256GcmEncryptor::new(&[1; 32]).unwrap(),
    ));
    let refused = IggyError::TransientNotAccepted;
    let replies = (0..1000).map(|_| Reply::error(503, &refused)).collect();
    let server = ScriptedServer::start(replies).await;
    let client = IggyClient::create(
        ClientWrapper::Http(server.client()),
        None,
        Some(encryptor.clone()),
    );
    let producer = background_producer(Arc::new(ClientWrapper::Iggy(client)));
    producer.core.end_write_retries();
    let sent = write_unrouted(&producer).await;
    tokio::time::sleep(OPERATION_TIMEOUT).await;
    assert!(!server.requests().is_empty());

    let behind = write_unrouted(&producer).await;

    assert!(server.requests().is_empty());
    for failure in [sent, behind] {
        let Err(IggyError::ProducerSendFailed { failed, .. }) = failure else {
            panic!("{failure:?}");
        };
        let payload = encryptor.decrypt(&failed[0].payload);
        assert_eq!(payload, Ok(b"payload".to_vec()));
    }
}

fn background_producer(client: Arc<ClientWrapper>) -> IggyProducer {
    background_builder(client).build()
}

fn background_builder(client: Arc<ClientWrapper>) -> IggyProducerBuilder {
    IggyProducerBuilder::new(
        client,
        Identifier::numeric(1).unwrap(),
        "stream".to_owned(),
        Identifier::numeric(1).unwrap(),
        "topic".to_owned(),
        None,
        None,
    )
    .partitioning(Partitioning::partition_id(0))
    .background(BackgroundConfig::builder().build())
}

#[tokio::test(start_paused = true)]
async fn given_idempotent_writes_of_many_workers_when_their_partition_refuses_at_the_stop_should_not_wait_for_each_other()
 {
    const WORKERS: usize = 5;
    let (cluster, plain) = connected_producer().await;
    let producer = background_builder(plain.core.client.clone())
        .idempotent()
        .build();
    let refusals = std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted));
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        refusals.take(WORKERS * REFUSALS * 100),
    );
    let started = Instant::now();
    producer.end_write_retries();

    let writes = (0..WORKERS).map(|_| write(&producer, b"payload"));
    let results = join_all(writes).await;

    for result in results {
        assert_eq!(cause_of(result), IggyError::TransientNotAccepted);
    }
    assert!(
        started.elapsed() <= 2 * OPERATION_TIMEOUT + Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_partition_refused_an_unrouted_batch_should_write_to_the_others_only()
 {
    let (cluster, plain) = connected_producer().await;
    two_partitions(&cluster);
    for idempotent in [false, true] {
        let mut builder = background_builder(plain.core.client.clone());
        if idempotent {
            builder = builder.idempotent();
        }
        let producer = builder.build();
        producer.core.end_write_retries();
        let started = Instant::now();
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
                .take(REFUSALS * 100),
        );

        let refused = write_unrouted(&producer).await;
        cluster.unscript(&endpoint(0), SEND_MESSAGES_CODE);
        let attempts = cluster.count(SEND_MESSAGES_CODE);
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation_on(1, 0), confirmation_on(1, 1)],
        );
        let others = [
            write_unrouted(&producer).await,
            write_unrouted(&producer).await,
            write_unrouted(&producer).await,
        ];

        assert_eq!(cause_of(refused), IggyError::TransientNotAccepted);
        let [written, behind, next_written] = others;
        assert!(written.is_ok(), "idempotent={idempotent}: {written:?}");
        assert_eq!(cause_of(behind), IggyError::TransientNotAccepted);
        assert!(next_written.is_ok(), "{next_written:?}");
        let sent: Vec<_> = cluster.received(SEND_MESSAGES_CODE)[attempts - 1..]
            .iter()
            .map(|sent| sent_partition(&sent.body))
            .collect();
        assert_eq!(
            sent,
            [0, 1, 1].map(WirePartitioning::PartitionId),
            "idempotent={idempotent}"
        );
        assert!(started.elapsed() <= OPERATION_TIMEOUT + Duration::from_secs(1));
    }
}

#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_topic_does_not_tell_its_partitions_should_ask_for_one_deadline()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
            .take(REFUSALS * 100),
    );
    producer.core.end_write_retries();
    let started = Instant::now();

    for _ in 0..3 {
        let unsent = write_unrouted(&producer).await;

        assert_eq!(cause_of(unsent), IggyError::TransientNotAccepted);
    }

    assert_eq!(cluster.count(SEND_MESSAGES_CODE), 0);
    assert!(started.elapsed() <= OPERATION_TIMEOUT + Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn given_no_cached_route_when_the_count_lookup_is_refused_at_a_shutdown_should_take_one_deadline()
 {
    const BATCHES: usize = 3;
    for partitioning in [
        Partitioning::balanced(),
        Partitioning::messages_key_str("key").unwrap(),
    ] {
        let (cluster, plain) = connected_producer().await;
        cluster.script(
            &endpoint(0),
            GET_TOPIC_CODE,
            std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
                .take(REFUSALS * 100),
        );
        let (failures, failed) = flume::unbounded();
        let producer = background_builder(plain.core.client.clone())
            .partitioning(partitioning)
            .background(
                BackgroundConfig::builder()
                    .batch_size(1)
                    .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                    .build(),
            )
            .build();
        for _ in 0..BATCHES {
            producer.send(vec![message(b"new")]).await.unwrap();
        }
        // The worker takes the sends one by one, since the stop would merge them.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let stopped = Instant::now();

        producer.shutdown().await;

        assert!(
            stopped.elapsed() <= OPERATION_TIMEOUT + Duration::from_secs(1),
            "{:?}",
            stopped.elapsed()
        );
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 0);
        let failed: Vec<_> = failed.drain().collect();
        assert_eq!(failed.len(), BATCHES);
        for failure in failed {
            assert_eq!(*failure.cause, IggyError::TransientNotAccepted);
            assert_eq!(failure.messages[0].payload, Bytes::from_static(b"new"));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_count_lookup_refused_past_its_deadline_when_the_topic_answers_should_write_the_batch()
 {
    let (cluster, plain) = connected_producer().await;
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
            .take(REFUSALS * 100),
    );
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation(0)]);
    let producer = background_builder(plain.core.client.clone())
        .partitioning(Partitioning::balanced())
        .build();
    producer.send(vec![message(b"new")]).await.unwrap();
    tokio::time::sleep(2 * OPERATION_TIMEOUT).await;
    assert_eq!(cluster.count(SEND_MESSAGES_CODE), 0);

    cluster.unscript(&endpoint(0), GET_TOPIC_CODE);
    cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(1))]);
    tokio::time::sleep(OPERATION_TIMEOUT).await;

    assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    producer.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_no_batch_waits_behind_a_refusal_should_ask_its_partition_again()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let (stream, topic) = (
        producer.core.stream_id.clone(),
        producer.core.topic_id.clone(),
    );
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        std::iter::repeat_with(|| Answer::Body(topic_body(1))).take(REFUSALS),
    );
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        std::iter::repeat_with(|| Answer::Refuse(IggyError::TransientNotAccepted))
            .take(REFUSALS * 100),
    );
    producer.core.end_write_retries();
    let waiting = producer.core.topic_order(&stream, &topic).await.unwrap();
    let refused = write_unrouted(&producer).await;
    assert_eq!(cause_of(refused), IggyError::TransientNotAccepted);
    let attempts = cluster.count(SEND_MESSAGES_CODE);
    let behind = write_unrouted(&producer).await;
    assert_eq!(cause_of(behind), IggyError::TransientNotAccepted);
    assert_eq!(cluster.count(SEND_MESSAGES_CODE), attempts);
    cluster.unscript(&endpoint(0), SEND_MESSAGES_CODE);
    cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation(0)]);

    drop(waiting);
    let later = write_unrouted(&producer).await;

    assert!(later.is_ok(), "{later:?}");
}

/// The server picks the partition of each batch, so a refusal says nothing about the next one.
#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_server_refuses_the_batches_it_places_should_stop_after_one_more_deadline()
 {
    let refused = IggyError::TransientNotAccepted;
    let replies = (0..1000).map(|_| Reply::error(503, &refused)).collect();
    let server = ScriptedServer::start(replies).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    producer.core.end_write_retries();
    assert_eq!(cause_of(write_unrouted(&producer).await), refused);
    assert!(!server.requests().is_empty());
    let started = Instant::now();

    assert_eq!(cause_of(write_unrouted(&producer).await), refused);
    assert!(
        !server.requests().is_empty(),
        "the server can place this one in another partition"
    );
    tokio::time::sleep_until(started + OPERATION_TIMEOUT).await;
    assert_eq!(cause_of(write_unrouted(&producer).await), refused);

    assert!(server.requests().is_empty(), "the deadline passed");
}

/// The clock stands still until everything waits, so it goes straight to the deadline.
#[tokio::test(start_paused = true)]
async fn given_ended_write_retries_when_a_server_never_answers_should_report_unknown_outcomes_until_one_more_deadline()
 {
    let server = ScriptedServer::start((0..3).map(|_| Reply::stall()).collect()).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    producer.core.end_write_retries();
    let started = Instant::now();

    for deadlines in 1..=2 {
        let unanswered = tokio::time::timeout(2 * OPERATION_TIMEOUT, write_unrouted(&producer))
            .await
            .expect("the write ends with its deadline");

        assert!(
            matches!(
                &unanswered,
                Err(IggyError::ProducerSendFailed { cause, uncertain: 1, .. })
                    if **cause == IggyError::TransientNotCommitted
            ),
            "{unanswered:?}"
        );
        assert_eq!(started.elapsed(), deadlines * OPERATION_TIMEOUT);
    }
    let behind = write_unrouted(&producer).await;

    assert_eq!(cause_of(behind), IggyError::TransientNotAccepted);
    assert_eq!(started.elapsed(), 2 * OPERATION_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn given_an_unanswered_batch_that_a_server_places_when_a_later_one_starts_late_should_end_it_with_the_same_deadline()
 {
    let server = ScriptedServer::start((0..2).map(|_| Reply::stall()).collect()).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    producer.core.end_write_retries();
    let started = Instant::now();
    let first = write_unrouted(&producer).await;
    assert_eq!(cause_of(first), IggyError::TransientNotCommitted);
    let late = OPERATION_TIMEOUT
        .checked_sub(Duration::from_secs(1))
        .unwrap();
    tokio::time::sleep(late).await;

    let cut = write_unrouted(&producer).await;

    assert_eq!(cause_of(cut), IggyError::TransientNotCommitted);
    assert_eq!(server.requests().len(), 2);
    assert_eq!(started.elapsed(), 2 * OPERATION_TIMEOUT);
}

#[tokio::test]
async fn given_an_unanswered_http_write_when_the_producer_shuts_down_should_end_within_one_deadline_after_it()
 {
    for (partitioning, mut causes) in [
        (
            Partitioning::partition_id(0),
            vec![IggyError::TransientNotAccepted],
        ),
        (
            Partitioning::balanced(),
            vec![
                IggyError::TransientNotCommitted,
                IggyError::TransientNotAccepted,
            ],
        ),
    ] {
        causes.insert(0, IggyError::TransientNotCommitted);
        let mut replies = Vec::new();
        if partitioning.kind == PartitioningKind::PartitionId {
            replies.push(Reply::topic(&[(0, PartitionContext::default())]));
        }
        replies.extend((0..3).map(|_| Reply::stall()));
        let server = ScriptedServer::start(replies).await;
        let (failures, failed) = flume::unbounded();
        let producer = background_builder(Arc::new(ClientWrapper::Http(server.client())))
            .partitioning(partitioning)
            .background(
                BackgroundConfig::builder()
                    .linger_time(IggyDuration::from(0))
                    .batch_size(1)
                    .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                    .build(),
            )
            .build();
        for _ in 0..causes.len() {
            producer.send(vec![message(b"new")]).await.unwrap();
        }
        while !server
            .requests()
            .iter()
            .any(|request| request.line.starts_with("POST "))
        {
            server.request_arrived().await;
        }
        tokio::time::pause();
        tokio::time::advance(2 * OPERATION_TIMEOUT).await;
        let stopped = Instant::now();
        let deadlines = u32::try_from(causes.len() - 1).unwrap();

        tokio::time::timeout(10 * OPERATION_TIMEOUT, producer.shutdown())
            .await
            .expect("the shutdown ends");

        let late = stopped.elapsed().checked_sub(deadlines * OPERATION_TIMEOUT);
        assert!(
            late.is_some_and(|late| late < Duration::from_secs(1)),
            "{:?}",
            stopped.elapsed()
        );
        for cause in causes {
            assert_eq!(*failed.recv_async().await.unwrap().cause, cause);
        }
        tokio::time::resume();
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_context_that_never_comes_over_http_when_writing_should_report_a_known_outcome()
 {
    let server = ScriptedServer::start(vec![Reply::stall()]).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    producer.core.end_write_retries();

    let unsent = tokio::time::timeout(2 * OPERATION_TIMEOUT, write(&producer, b"payload"))
        .await
        .expect("the read of the context ends with the deadline");

    assert_eq!(cause_of(unsent), IggyError::TransientNotAccepted);
    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(requests[0].line.starts_with("GET "), "{requests:?}");
}

/// Writes a balanced batch that the worker found no partition for.
async fn write_unrouted(producer: &IggyProducer) -> Result<SendMessagesResponse, IggyError> {
    write_unrouted_to(producer, producer.stream(), producer.topic()).await
}

async fn write_unrouted_to(
    producer: &IggyProducer,
    stream: &Identifier,
    topic: &Identifier,
) -> Result<SendMessagesResponse, IggyError> {
    producer
        .core
        .send_internal(
            stream,
            topic,
            vec![message(b"payload")],
            Some(Arc::new(Partitioning::balanced())),
        )
        .await
}

fn two_partitions(cluster: &FakeCluster) {
    let mut route = cluster.route.lock().unwrap();
    route.as_mut().unwrap().partitions_count = 2;
    drop(route);
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        std::iter::repeat_with(|| Answer::Body(topic_body(2))).take(REFUSALS),
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_topic_that_grew_when_sending_one_key_by_name_and_by_number_should_keep_using_the_new_partition()
 {
    for added_partition in [false, true] {
        send_after_growth(added_partition).await;
    }
}

async fn send_after_growth(added_partition: bool) {
    let (cluster, plain) = connected_producer().await;
    two_partitions(&cluster);
    let producer = background_builder(plain.core.client.clone())
        .background(
            BackgroundConfig::builder()
                .linger_time(IggyDuration::from(0))
                .batch_length(1)
                .build(),
        )
        .build();
    let stream = producer.core.stream_id.clone();
    let by_name = Arc::new(Identifier::named("topic").unwrap());
    let by_number = producer.core.topic_id.clone();
    // Pick a key that hashes to a different partition under 2 vs 3 partitions.
    let key_str = (0u32..10_000)
        .map(|i| format!("key-{i}"))
        .find(|candidate| {
            let hash = calculate_32(candidate.as_bytes());
            hash % 2 != hash % 3 && (hash % 3 == 2) == added_partition
        })
        .unwrap();
    let expected_new_partition = calculate_32(key_str.as_bytes()) % 3;
    let key = Arc::new(Partitioning::messages_key_str(&key_str).unwrap());

    producer
        .send_to(
            Arc::clone(&stream),
            Arc::clone(&by_name),
            vec![message(b"before")],
            Some(Arc::clone(&key)),
        )
        .await
        .unwrap();
    eventually("first send lands", || {
        cluster.count(SEND_MESSAGES_CODE) == 1
    })
    .await;

    // Another client adds a 3rd partition.
    {
        let mut route = cluster.route.lock().unwrap();
        let entry = route.as_mut().unwrap();
        entry.partitions_count = 3;
        entry.metadata_op += 1;
        if added_partition {
            entry.incarnation += 1;
        }
    }
    cluster.unscript(&endpoint(0), GET_TOPIC_CODE);
    cluster.script(
        &endpoint(0),
        GET_TOPIC_CODE,
        std::iter::repeat_with(|| Answer::Body(topic_body(3))).take(REFUSALS),
    );

    producer
        .send_to(
            Arc::clone(&stream),
            Arc::clone(&by_number),
            vec![message(b"by-number")],
            Some(Arc::clone(&key)),
        )
        .await
        .unwrap();
    eventually("numbered send lands", || {
        cluster.count(SEND_MESSAGES_CODE) == 2
    })
    .await;
    producer
        .send_to(
            Arc::clone(&stream),
            Arc::clone(&by_name),
            vec![message(b"by-name")],
            Some(Arc::clone(&key)),
        )
        .await
        .unwrap();
    producer.shutdown().await;

    let sends = cluster.received(SEND_MESSAGES_CODE);
    assert_eq!(sends.len(), 3);
    assert_eq!(
        sent_partition(&sends[1].body),
        WirePartitioning::PartitionId(expected_new_partition)
    );
    assert_eq!(
        sent_partition(&sends[2].body),
        WirePartitioning::PartitionId(expected_new_partition),
        "named spelling must observe the newer partition count learned by numeric spelling"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_recreated_topic_with_a_cached_route_when_sending_by_name_and_then_by_number_should_keep_send_order()
 {
    let (cluster, plain) = connected_producer().await;
    let producer = background_builder(plain.core.client.clone())
        .partitioning(Partitioning::partition_id(0))
        .background(
            BackgroundConfig::builder()
                .linger_time(IggyDuration::from(0))
                .batch_length(1)
                .build(),
        )
        .build();
    let stream = producer.core.stream_id.clone();
    let by_name = Arc::new(Identifier::named("topic").unwrap());
    let by_number = producer.core.topic_id.clone();

    // Warm the route cache for `by_name` at incarnation 7.
    producer
        .send_to(
            Arc::clone(&stream),
            Arc::clone(&by_name),
            vec![message(b"warm")],
            None,
        )
        .await
        .unwrap();
    eventually("warm send lands", || cluster.count(SEND_MESSAGES_CODE) == 1).await;

    // Another client deletes and recreates the topic (incarnation 8, metadata_op + 1).
    {
        let mut route = cluster.route.lock().unwrap();
        let entry = route.as_mut().unwrap();
        entry.incarnation += 1;
        entry.metadata_op += 1;
    }
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        [
            Answer::Refuse(IggyError::HistoryUnavailable),
            confirmation(0),
            confirmation(1),
        ],
    );
    cluster.hold(SEND_MESSAGES_CODE);

    // Send A by name (uses cached old route first, hits HistoryUnavailable), then B by number.
    producer
        .send_to(
            Arc::clone(&stream),
            Arc::clone(&by_name),
            vec![message(b"A")],
            None,
        )
        .await
        .unwrap();
    eventually("A arrives at server", || {
        cluster.count(SEND_MESSAGES_CODE) == 2
    })
    .await;
    producer
        .send_to(
            Arc::clone(&stream),
            Arc::clone(&by_number),
            vec![message(b"B")],
            None,
        )
        .await
        .unwrap();
    cluster.release(SEND_MESSAGES_CODE);
    producer.shutdown().await;

    let sends = cluster.received(SEND_MESSAGES_CODE);
    let committed: Vec<String> = sends
        .iter()
        .skip(2)
        .map(|req| String::from_utf8_lossy(&req.body).into_owned())
        .collect();
    assert_eq!(committed.len(), 2, "{committed:?}");
    assert!(
        committed[0].contains('A'),
        "A must commit before B: {committed:?}"
    );
    assert!(
        committed[1].contains('B'),
        "B must commit after A: {committed:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_new_alias_when_claimed_concurrently_should_share_the_identity_lookups() {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let stream = &producer.core.stream_id;
    let number = &producer.core.topic_id;
    let name = Arc::new(Identifier::named("topic").unwrap());
    let live = producer.core.topic_order(stream, number).await.unwrap();

    let orders = join_all((0..8).map(|_| producer.core.topic_order(stream, &name))).await;

    for order in orders {
        assert!(Arc::ptr_eq(&live.key, &order.unwrap().key));
    }
    // Discovering the second spelling changes the route epoch once.
    assert_eq!(cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 4);
}

#[tokio::test(start_paused = true)]
async fn given_an_expired_shared_order_when_both_names_send_should_verify_only_once() {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let stream = &producer.core.stream_id;
    let number = &producer.core.topic_id;
    let name = Arc::new(Identifier::named("topic").unwrap());
    let live = producer.core.topic_order(stream, number).await.unwrap();
    let shared = producer.core.topic_order(stream, &name).await.unwrap();
    assert!(Arc::ptr_eq(&live.key, &shared.key));
    drop(producer.core.topic_order(stream, number).await.unwrap());
    tokio::time::advance(crate::driver::ROUTE_IDLE_MAX).await;
    let before = cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE);

    let orders = tokio::join!(
        producer.core.topic_order(stream, &name),
        producer.core.topic_order(stream, number),
        producer.core.topic_order(stream, &name),
    );

    for order in <[_; 3]>::from(orders) {
        assert!(Arc::ptr_eq(&live.key, &order.unwrap().key));
    }
    producer.core.topic_orders.wait_for_refresh().await;
    assert_eq!(cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) - before, 2);
}

#[tokio::test(start_paused = true)]
async fn given_an_expired_shared_order_when_verification_times_out_should_keep_the_live_order() {
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let stream = &producer.core.stream_id;
    let number = &producer.core.topic_id;
    let name = Arc::new(Identifier::named("topic").unwrap());
    let live = producer.core.topic_order(stream, number).await.unwrap();
    let shared = producer.core.topic_order(stream, &name).await.unwrap();
    assert!(Arc::ptr_eq(&live.key, &shared.key));
    drop(producer.core.topic_order(stream, number).await.unwrap());
    tokio::time::advance(crate::driver::ROUTE_IDLE_MAX).await;
    *cluster.route.lock().unwrap() = None;
    let started = Instant::now();

    let order = producer.core.topic_order(stream, &name).await.unwrap();

    assert_eq!(started.elapsed(), Duration::ZERO);
    assert!(Arc::ptr_eq(&live.key, &order.key));
}

#[tokio::test(start_paused = true)]
async fn given_a_shared_topic_order_when_the_named_topic_is_recreated_should_give_the_name_its_own_order()
 {
    // Test HTTP (where topic 0 is initially T, then X takes 0 and T becomes 1) in both directions.
    for name_first in [false, true] {
        let server = ScriptedServer::start(vec![
            Reply::stream_of(&["T".to_owned()]),
            Reply::stream_of(&["X".to_owned(), "T".to_owned()]),
            Reply::stream_of(&["X".to_owned(), "T".to_owned()]),
        ])
        .await;
        let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
        let stream = Arc::new(Identifier::numeric(1).unwrap());
        let num_zero = Arc::new(Identifier::numeric(0).unwrap());
        let name_t = Arc::new(Identifier::named("T").unwrap());

        let (first_order, shared_order) = if name_first {
            let a = producer.core.topic_order(&stream, &name_t).await.unwrap();
            let b = producer.core.topic_order(&stream, &num_zero).await.unwrap();
            (a, b)
        } else {
            let a = producer.core.topic_order(&stream, &num_zero).await.unwrap();
            let b = producer.core.topic_order(&stream, &name_t).await.unwrap();
            (a, b)
        };
        assert!(Arc::ptr_eq(&first_order.key, &shared_order.key));

        // Within ROUTE_IDLE_MAX, another claim reuses the cached shared order with zero lookups.
        let cached = producer.core.topic_order(&stream, &name_t).await.unwrap();
        assert!(Arc::ptr_eq(&cached.key, &first_order.key));
        assert_eq!(server.requests().len(), 1);

        // Once ROUTE_IDLE_MAX passes, topic 0 is X and topic 1 is T while the old order is live.
        tokio::time::advance(crate::driver::ROUTE_IDLE_MAX).await;
        let (by_name, by_number) = if name_first {
            (first_order, shared_order)
        } else {
            (shared_order, first_order)
        };
        let refreshing = producer.core.topic_order(&stream, &name_t).await.unwrap();
        assert!(Arc::ptr_eq(&refreshing.key, &by_number.key));
        drop(refreshing);
        producer.core.topic_orders.wait_for_refresh().await;
        let mut next = Box::pin(producer.core.topic_order(&stream, &name_t));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut next)
                .await
                .is_err()
        );
        assert_eq!(server.requests().len(), 2);
        drop(by_name);
        assert!(futures::poll!(&mut next).is_pending());
        drop(cached);
        let detached = next.await.unwrap();
        assert!(
            !Arc::ptr_eq(&detached.key, &by_number.key),
            "name_first={name_first}: recreated topic must detach from the old shared order"
        );
        assert_ne!(
            detached.key, by_number.key,
            "name_first={name_first}: detached order must not collide in PartitionLanes"
        );
    }

    // Test binary (TCP) as well.
    let (cluster, plain) = connected_producer().await;
    let producer = background_producer(plain.core.client.clone());
    let stream = producer.core.stream_id.clone();
    let num_one = producer.core.topic_id.clone();
    let name_t = Arc::new(Identifier::named("T").unwrap());
    let first_order = producer.core.topic_order(&stream, &num_one).await.unwrap();
    let shared_order = producer.core.topic_order(&stream, &name_t).await.unwrap();
    assert!(Arc::ptr_eq(&first_order.key, &shared_order.key));
    drop(producer.core.topic_order(&stream, &name_t).await.unwrap());
    let lookups_before = cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE);

    // Within ROUTE_IDLE_MAX, dual-spelling claims reuse the verified alias with zero lookups.
    let cached = producer.core.topic_order(&stream, &name_t).await.unwrap();
    assert!(Arc::ptr_eq(&cached.key, &first_order.key));
    assert_eq!(
        cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE),
        lookups_before,
        "cached shared order must not issue extra route lookups within ROUTE_IDLE_MAX"
    );

    let old_route = cluster.route.lock().unwrap().unwrap();
    let new_t_route = PartitionEpochRouteResponse {
        incarnation: old_route.incarnation + 1,
        metadata_op: old_route.metadata_op + 1,
        ..old_route
    };
    // Invalidation (e.g. from PartitionNotFound or a route incarnation change) triggers immediate
    // re-verification: `claim` asks for `[num_one, name_t]` -> num_one stays old_route, name_t is new_t_route.
    producer.core.topic_orders.invalidate(&stream, &name_t);
    cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [old_route, new_t_route].map(|r| Answer::Body(r.to_bytes().to_vec())),
    );
    drop(cached);
    drop(shared_order);
    let detached = producer.core.topic_order(&stream, &name_t).await.unwrap();
    assert!(!Arc::ptr_eq(&detached.key, &first_order.key));
}

#[tokio::test(start_paused = true)]
async fn given_max_in_flight_and_silent_partitions_when_shutting_down_should_end_within_one_deadline()
 {
    let (cluster, plain) = connected_producer().await;
    cluster
        .route
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .partitions_count = 4;
    cluster.script(
        &endpoint(0),
        SEND_MESSAGES_CODE,
        std::iter::repeat_with(|| Answer::Silence).take(32),
    );
    let (failures, failed) = flume::unbounded();
    let producer = background_builder(plain.core.client.clone())
        .background(
            BackgroundConfig::builder()
                .linger_time(IggyDuration::from(0))
                .batch_length(1)
                .max_in_flight(1)
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        )
        .build();

    for partition_id in 0..4 {
        producer
            .send_with_partitioning(
                vec![message(b"m")],
                Some(Arc::new(Partitioning::partition_id(partition_id))),
            )
            .await
            .unwrap();
    }
    eventually("first silent write arrives", || {
        cluster.count(SEND_MESSAGES_CODE) == 1
    })
    .await;
    let stopped = Instant::now();

    producer.shutdown().await;

    assert!(
        stopped.elapsed() <= OPERATION_TIMEOUT + Duration::from_secs(1),
        "shutdown took {:?}, expected at most one deadline",
        stopped.elapsed()
    );
    let reported: Vec<_> = failed.drain().collect();
    assert_eq!(reported.len(), 4);
    assert!(
        reported
            .iter()
            .filter(|ctx| matches!(*ctx.cause, IggyError::TransientNotAccepted))
            .count()
            >= 2,
        "waiting writes that never got a slot must fail as TransientNotAccepted: {reported:?}"
    );
}

#[tokio::test]
async fn given_a_committed_http_write_when_confirmations_are_invalid_should_keep_success() {
    let server = ScriptedServer::start(vec![Reply::text(201, "invalid json")]).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    let sent = write_unrouted(&producer).await.unwrap();
    assert_eq!(sent.confirmations.len(), 0);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_committed_http_write_when_confirmations_stall_should_keep_success() {
    let server = ScriptedServer::start(vec![Reply::text(201, "{}").stalled_body()]).await;
    let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
    producer.core.end_write_retries();
    let sent = write_unrouted(&producer).await.unwrap();
    assert_eq!(sent.confirmations.len(), 0);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn given_a_stalled_tls_handshake_when_retries_end_should_report_an_unsent_write() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HttpClient::create(Arc::new(HttpClientConfig {
        api_url: format!("https://{}", listener.local_addr().unwrap()),
        jwt: Some("token".to_owned()),
        ..Default::default()
    }))
    .unwrap();
    let producer = background_producer(Arc::new(ClientWrapper::Http(client)));
    producer.core.end_write_retries();
    let mut write = Box::pin(write_unrouted(&producer));
    let (mut socket, _) = tokio::select! {
        connection = listener.accept() => connection.unwrap(),
        sent = &mut write => panic!("write finished before connect: {sent:?}"),
    };
    tokio::select! {
        handshake = socket.read_u8() => {handshake.unwrap();},
        sent = &mut write => panic!("write finished before handshake: {sent:?}"),
    }
    tokio::time::pause();
    assert_eq!(cause_of(write.await), IggyError::TransientNotAccepted);
}

#[tokio::test(start_paused = true)]
async fn given_a_closed_http_port_with_many_retries_when_retries_end_should_report_a_known_outcome()
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let client = HttpClient::create(Arc::new(HttpClientConfig {
        api_url: closed_url,
        retries: 30,
        jwt: Some("token".to_owned()),
        ..Default::default()
    }))
    .unwrap();
    let producer = background_producer(Arc::new(ClientWrapper::Http(client)));
    producer.core.end_write_retries();

    let result = tokio::time::timeout(2 * OPERATION_TIMEOUT, write_unrouted(&producer))
        .await
        .expect("write ends at the last deadline");

    let Err(IggyError::ProducerSendFailed {
        cause, uncertain, ..
    }) = result
    else {
        panic!("closed port write must fail: {result:?}");
    };
    assert_eq!(uncertain, 0, "never left client, cause={cause:?}");
    assert_ne!(*cause, IggyError::TransientNotCommitted);
    assert_eq!(*cause, IggyError::TransientNotAccepted);
}

#[tokio::test(start_paused = true)]
async fn given_a_pending_order_refresh_when_dropped_or_shut_down_should_release_the_producer() {
    for shutdown in [true, false] {
        let server = ScriptedServer::start(vec![
            Reply::stream_of(&["orders".to_owned()]),
            Reply::stall(),
        ])
        .await;
        let producer = background_producer(Arc::new(ClientWrapper::Http(server.client())));
        let core = Arc::downgrade(&producer.core);
        let stream = Arc::new(Identifier::numeric(1).unwrap());
        let number = Arc::new(Identifier::numeric(0).unwrap());
        let name = Arc::new(Identifier::named("orders").unwrap());
        let first = producer.core.topic_order(&stream, &number).await.unwrap();
        let alias = producer.core.topic_order(&stream, &name).await.unwrap();
        server.request_arrived().await;
        tokio::time::advance(crate::driver::ROUTE_IDLE_MAX).await;
        let refreshed = producer.core.topic_order(&stream, &name).await.unwrap();
        server.request_arrived().await;
        assert!(Arc::ptr_eq(&first.key, &alias.key));
        assert!(Arc::ptr_eq(&first.key, &refreshed.key));
        if shutdown {
            producer.shutdown().await;
        } else {
            drop(producer);
        }
        for _ in 0..20 {
            if core.strong_count() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(core.strong_count(), 0, "shutdown={shutdown}");
    }
}
