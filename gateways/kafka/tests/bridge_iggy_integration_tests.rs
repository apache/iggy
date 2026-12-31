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

//! Integration tests for `IggyBridge` against a real `iggy-server` process - not the
//! `KafkaGateway` under test elsewhere in this suite. `#3533` acceptance criteria this file
//! exercises directly: `ensure_stream_and_topic` idempotent on repeated calls, and the bridge
//! module invoked from a real (non-unit) test rather than only compiled.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

use iggy::prelude::StreamCreateOptions;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use iggy::prelude::{
    ClusterMetadata, ClusterNode, ClusterNodeRole, ClusterNodeStatus, Identifier, IggyError,
    IggyMessage, MessageClient, Partitioning, StreamClient, TopicClient, TransportEndpoints,
    UserClient, UserCreateOptions, UserStatus,
};
use secrecy::SecretString;
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use iggy_gateway_kafka::auth::{
    AuthError, AuthenticatedPrincipal, IggyAuthenticator, SaslAuthenticator,
};
use iggy_gateway_kafka::bridge::{
    BridgeError, DEFAULT_FETCH_SLOTS, DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_RECORD_WAITS, IggyBridge,
    IggyBridgeConfig, IggyTls, KnownNodes, OffsetCalls, OffsetWrite, PartitionBatch,
    ProduceSessionLimits, Producer, Reach, SignIns, TopicCreationOutcome, TopicDefaults,
    TopicMapping, TopicOverride,
};
use iggy_gateway_kafka::protocol::api::ERROR_REQUEST_TIMED_OUT;
use iggy_gateway_kafka::protocol::sasl::PlainCredentials;

#[path = "common/certs.rs"]
mod certs;
#[path = "common/iggy_server.rs"]
mod iggy_server;

use certs::TestPki;
use iggy_server::{PortGuard, TestServer, raw_client};

// Wait for an actual server reply before advancing the client clock. Otherwise
// a slow socket could time out before the write even reached Iggy.
async fn with_reply_gate<T>(
    replies: &watch::Sender<Option<Arc<Notify>>>,
    hold: bool,
    request: impl Future<Output = T>,
) -> T {
    if !hold {
        replies.send(None).expect("resume replies");
        return request.await;
    }

    let reply_ready = Arc::new(Notify::new());
    replies
        .send(Some(Arc::clone(&reply_ready)))
        .expect("hold replies");
    tokio::pin!(request);
    tokio::select! {
        () = reply_ready.notified() => {}
        _ = &mut request => panic!("write ended before the relay held a reply"),
    }
    tokio::time::pause();
    let result = request.await;
    tokio::time::resume();
    result
}

#[tokio::test]
#[serial]
async fn given_timed_out_writes_when_writing_again_should_resolve_all_client_lanes() {
    const RELAY_BUFFER_SIZE: usize = 8192;
    const RECOVERY_CANCEL_DELAY: Duration = Duration::from_millis(100);
    const CALL_DEADLINE: Duration = Duration::from_secs(60);

    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("relay");
    let mut config = server.test_config();
    let upstream = config.address.clone();
    config.address = listener.local_addr().expect("relay address").to_string();
    // The shared memory link would take the bridge past the relay.
    config.ipc_enabled = false;
    let (replies, gate) = watch::channel(None::<Arc<Notify>>);
    let mut relays = JoinSet::new();
    relays.spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((inbound, _)) = listener.accept().await {
            let outbound = TcpStream::connect(&upstream).await.expect("upstream");
            let mut gate = gate.clone();
            connections.spawn(async move {
                let (mut requests, mut replies) = inbound.into_split();
                let (mut responses, mut writes) = outbound.into_split();
                tokio::select! {
                    _ = copy(&mut requests, &mut writes) => {}
                    () = async {
                        let mut buffer = [0; RELAY_BUFFER_SIZE];
                        while let Ok(count) = responses.read(&mut buffer).await {
                            if count == 0 {
                                break;
                            }
                            if let Some(held) = gate.borrow().as_ref() {
                                held.notify_one();
                            }
                            if gate.wait_for(Option::is_none).await.is_err() {
                                break;
                            }
                            if replies.write_all(&buffer[..count]).await.is_err() {
                                break;
                            }
                        }
                    } => {}
                }
            });
        }
    });
    let bridge = IggyBridge::connect(config).await.expect("bridge");
    let raw = raw_client(&server).await;
    let stream = Identifier::named("kafka").expect("stream name");
    bridge
        .ensure_stream_and_topic("rejected", 1)
        .await
        .expect("seed the topic the second write is refused for");
    // The first topic write commits successfully; the second commits an already-exists rejection.
    for (delayed, next) in [("delayed", "next"), ("rejected", "after_rejection")] {
        let result = with_reply_gate(&replies, true, bridge.create_kafka_topic(delayed, 1)).await;
        assert!(matches!(result, Err(BridgeError::Timeout)), "{result:?}");
        assert!(
            raw.get_topic(&stream, &Identifier::named(delayed).expect("topic name"))
                .await
                .expect("topic lookup")
                .is_some(),
            "the canceled write committed before its reply was released"
        );
        assert!(
            tokio::time::timeout(
                RECOVERY_CANCEL_DELAY,
                bridge.create_kafka_topic("blocked", 1)
            )
            .await
            .is_err(),
            "recovery must wait for proof while replies are withheld"
        );
        if delayed == "delayed" {
            tokio::time::pause();
            let recovery = bridge
                .create_kafka_topic("blocked_deadline", 1)
                .await
                .unwrap_err();
            tokio::time::resume();
            assert_eq!(
                recovery.to_kafka_error_code(),
                ERROR_REQUEST_TIMED_OUT,
                "{recovery:?}"
            );
        }
        replies.send(None).expect("resume replies");
        assert!(matches!(
            bridge
                .create_kafka_topic(next, 1)
                .await
                .expect("next create"),
            TopicCreationOutcome::Created { .. }
        ));
        assert!(
            bridge
                .get_kafka_topic(next)
                .await
                .expect("next topic")
                .is_some()
        );
        for unsent in ["blocked", "blocked_deadline"] {
            assert!(
                bridge
                    .get_kafka_topic(unsent)
                    .await
                    .expect("unsent topic")
                    .is_none()
            );
        }
    }

    let target = bridge.topic_target("next").expect("topic target");
    for (payload, hold) in [("warm", false), ("uncertain", true), ("recovered", false)] {
        let deadline = Instant::now() + CALL_DEADLINE;
        let (result, returned) = {
            let turn = bridge
                .produce_turn(Producer::Connection(1), deadline)
                .await
                .expect("produce turn");
            with_reply_gate(
                &replies,
                hold,
                bridge.send_records(
                    turn,
                    (),
                    &target,
                    PartitionBatch {
                        partition: 0,
                        producer: None,
                        messages: vec![IggyMessage::from_str(payload).expect("message")],
                    },
                    deadline,
                ),
            )
            .await
        };
        assert!(
            returned.is_some(),
            "the retained operation must keep its client"
        );
        drop(returned);
        if hold {
            assert!(
                matches!(
                    result,
                    Err(BridgeError::Iggy(IggyError::OperationUncertain(_)))
                ),
                "{result:?}"
            );
        } else {
            result.expect("produce recovers the prior retained send");
        }
    }
    assert_eq!(
        bridge.sends_in_doubt(),
        1,
        "the held send may have landed although the client got an error"
    );
    for (offset, hold) in [(0, false), (1, true), (2, false)] {
        let calls = OffsetCalls::new(Instant::now() + CALL_DEADLINE);
        let result = with_reply_gate(
            &replies,
            hold,
            bridge.commit_group_offsets(
                "recovery",
                &[OffsetWrite::new(&target, 0, offset)],
                &calls,
            ),
        )
        .await
        .remove(0);
        if hold {
            assert!(
                matches!(
                    result,
                    Err(BridgeError::Iggy(IggyError::OperationUncertain(_)))
                ),
                "{result:?}"
            );
        } else {
            result.expect("offset commit recovers the prior retained store");
        }
    }
    let calls = OffsetCalls::new(Instant::now() + CALL_DEADLINE);
    let stored = bridge
        .fetch_group_offsets("recovery", &[(&target, 0)], &calls)
        .await;
    assert!(matches!(stored.as_slice(), [Ok(Some(2))]), "{stored:?}");
    let topic = raw
        .get_topic(&stream, &Identifier::named("next").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        topic.messages_count, 3,
        "recovery must not duplicate the retained send"
    );
    bridge.close().await.expect("close bridge");
}

/// The bridge's own hop to Iggy encrypted: a server that speaks only TLS on its TCP port, and
/// a bridge told to trust the CA that signed it. Produce and Fetch go through this client, so
/// a bridge that silently stayed in the clear would fail to connect at all.
#[tokio::test]
#[serial]
async fn given_a_tls_only_server_when_the_bridge_dials_over_tls_should_provision_topics() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let certs_dir = tempfile::tempdir().expect("certs dir");
    let pki = TestPki::new();
    let (cert_file, key_file) = pki.server_cert("iggy").write(certs_dir.path(), "server");
    let ca_file = pki.write_ca(certs_dir.path());
    let server = TestServer::spawn_with_tls(data_dir.path(), &cert_file, &key_file).await;

    let mut config = server.test_config();
    config.tls = IggyTls {
        enabled: true,
        domain: String::new(),
        ca_file: Some(ca_file.display().to_string()),
    };
    let bridge = IggyBridge::connect(config)
        .await
        .expect("the bridge connects to a TLS-only server over TLS");
    bridge
        .ensure_stream_and_topic("orders", 2)
        .await
        .expect("a call on the TLS session succeeds");
    bridge.close().await.expect("clean close");
}

#[tokio::test]
#[serial]
async fn ensure_stream_and_topic_is_idempotent_on_repeated_calls() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("first call creates the stream and topic");
    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("second call is a no-op against the now-existing stream and topic");
    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("third call is still a no-op");

    // Read back real state, not just three Oks: proves the second and third calls were actually
    // no-ops against the one topic the first call created, not e.g. three independent topics
    // that all happen to satisfy Ok(()) individually.
    let raw = raw_client(&server).await;
    let topics = raw
        .get_topics(&Identifier::named("kafka").expect("valid stream name"))
        .await
        .expect("get_topics call");
    assert_eq!(topics.len(), 1, "must be exactly one topic, not three");
    assert_eq!(topics[0].name, "orders");
    assert_eq!(topics[0].partitions_count, 3);
}

/// Regression test for coverage: nothing previously exercised `PartitionCountMismatch` on a real
/// server - only unit tests constructed the variant directly.
#[tokio::test]
#[serial]
async fn ensure_stream_and_topic_rejects_a_second_call_with_a_different_partition_count() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("first call creates the topic with 3 partitions");

    let err = bridge
        .ensure_stream_and_topic("orders", 5)
        .await
        .expect_err(
            "a different partition count against an existing topic must not silently succeed",
        );
    let BridgeError::PartitionCountMismatch {
        topic,
        existing,
        requested,
    } = err
    else {
        panic!("expected PartitionCountMismatch, got {err:?}");
    };
    assert_eq!(topic, "orders", "must report the Kafka-side name");
    assert_eq!(existing, 3);
    assert_eq!(requested, 5);
}

/// Regression test for coverage: every other test uses an empty `TopicMapping` (`HashMap::new()`),
/// so the Kafka-name-vs-Iggy-name distinction `ensure_topic`/`high_watermark` deliberately
/// maintain in their error paths (`kafka_topic`, not the resolved `topic_name`) can never actually
/// differ and so can never be caught wrong. This test maps a Kafka topic to a differently-named
/// Iggy stream/topic and checks both the happy path and the error paths report the Kafka-side
/// name a real caller (a future handler) would recognize.
#[tokio::test]
#[serial]
async fn bridge_operations_report_the_kafka_side_name_through_a_real_topic_mapping_override() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let mut config = server.test_config();
    let mut topics = HashMap::new();
    topics.insert(
        "orders".to_string(),
        TopicOverride {
            stream: "billing".to_string(),
            topic: "orders_v2".to_string(),
        },
    );
    config.topic_mapping = TopicMapping::new("kafka".to_string(), topics)
        .expect("valid mapping for this test's fixture data");
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("must create the mapped Iggy stream/topic, not one named after the Kafka topic");

    // The Iggy-side resources are named differently from the Kafka topic - confirms the mapping
    // actually took effect, not that resolve() was a no-op that happened to pass either way.
    let raw = raw_client(&server).await;
    let billing_topics = raw
        .get_topics(&Identifier::named("billing").expect("valid stream name"))
        .await
        .expect("get_topics call");
    assert_eq!(billing_topics.len(), 1);
    assert_eq!(billing_topics[0].name, "orders_v2");

    let watermark = bridge
        .high_watermark("orders", 0)
        .await
        .expect("must resolve through the mapping, not fail looking for a stream named 'orders'");
    assert_eq!(watermark, 0);

    let out_of_range = bridge
        .high_watermark("orders", 5)
        .await
        .expect_err("partition 5 does not exist on a 1-partition topic");
    assert!(
        matches!(
            &out_of_range,
            BridgeError::PartitionOutOfRange { topic, .. } if topic == "orders"
        ),
        "error must quote the Kafka topic name 'orders', not the Iggy name 'orders_v2': \
         {out_of_range:?}"
    );

    let mismatch = bridge
        .ensure_stream_and_topic("orders", 2)
        .await
        .expect_err("different partition count against the mapped topic must not silently succeed");
    assert!(
        matches!(
            &mismatch,
            BridgeError::PartitionCountMismatch { topic, .. } if topic == "orders"
        ),
        "error must quote the Kafka topic name 'orders', not the Iggy name 'orders_v2': \
         {mismatch:?}"
    );
}

#[tokio::test]
#[serial]
async fn high_watermark_is_zero_for_a_fresh_empty_partition() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("stream and topic must exist before checking the watermark");

    let watermark = bridge
        .high_watermark("orders", 0)
        .await
        .expect("fresh topic must report a watermark, not an error");
    assert_eq!(
        watermark, 0,
        "a freshly created, empty partition's high watermark must be 0"
    );
}

/// Pins the exact semantics of `Iggy::Partition::current_offset` (offset of the *last written*
/// message, not Kafka's "next offset to produce") against a real server - a test that only
/// checked the empty-topic case would pass under either interpretation and hide an off-by-one.
#[tokio::test]
#[serial]
async fn high_watermark_reflects_produced_messages() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("stream and topic must exist before producing");

    let stream_id = Identifier::named("kafka").expect("valid stream name");
    let topic_id = Identifier::named("orders").expect("valid topic name");
    let mut messages: Vec<IggyMessage> = (0..3)
        .map(|i| IggyMessage::from(format!("message-{i}")))
        .collect();
    let client = raw_client(&server).await;
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send 3 messages");

    let watermark = bridge
        .high_watermark("orders", 0)
        .await
        .expect("topic must report a watermark after producing");
    assert_eq!(
        watermark, 3,
        "high watermark after 3 messages (offsets 0, 1, 2) must be 3, not the last offset (2)"
    );
}

#[tokio::test]
#[serial]
async fn high_watermark_rejects_out_of_range_partition() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("stream and topic must exist before checking the watermark");

    let err = bridge
        .high_watermark("orders", 5)
        .await
        .expect_err("partition 5 does not exist on a 1-partition topic");
    assert!(matches!(err, BridgeError::PartitionOutOfRange { .. }));
}

#[tokio::test]
#[serial]
async fn ensure_stream_and_topic_is_idempotent_for_a_numeric_topic_name() {
    // Regression test: Identifier::try_from/FromStr parses an all-digit string as a numeric ID,
    // not a name - a second call for the same numeric-named topic would look it up by the wrong
    // resource kind and fail with StreamIdNotFound/TopicIdNotFound despite the topic existing.
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("2024", 1)
        .await
        .expect("first call creates the numeric-named stream and topic");
    bridge
        .ensure_stream_and_topic("2024", 1)
        .await
        .expect("second call must still find the numeric-named topic by name, not by ID");
}

/// Regression test: `ensure_stream` used to hand `ensure_topic` the stream's *numeric* id
/// (`Identifier::numeric`), and streams are backed by a recycled slab (freed keys are reused by
/// the next created stream) - a stream deleted and recreated *between* `ensure_stream`'s own
/// `get_stream`/`create_stream` call and `ensure_topic`'s use of the id it returned would leave
/// `ensure_topic` writing into whatever stream now holds that recycled numeric key, not the one
/// `ensure_stream_and_topic`'s caller actually resolved. The fix threads the *named* `Identifier`
/// through instead.
///
/// What this test actually proves, and what it does not: `ensure_stream` and `ensure_topic` are
/// both private, called back-to-back inside one `ensure_stream_and_topic` invocation with no
/// `await` point this black-box test can land a delete-and-recreate inside - the exact race the
/// bug lived in is not reproducible from here, full stop, not just "hard." What this test does
/// verify is the weaker, but real, precondition: `ensure_stream_and_topic` has no bridge-level
/// cache, so its *second*, wholly separate invocation always resolves the stream fresh, by name.
/// A hypothetical regression back to `Identifier::numeric(...)` would still pass every assertion
/// below, because the numeric id that build would return comes from this call's own fresh,
/// by-name lookup - already correct by construction, not a stale value carried over from the
/// first call. Delete-and-recreate before the second call is not exercising the TOCTOU window at
/// all; it is here only to document (via the id-collision check right below) that the metadata
/// slab does in fact recycle freed keys, which is the premise the original bug depended on.
#[tokio::test]
#[serial]
async fn ensure_topic_targets_the_streams_live_incarnation_after_a_delete_and_recreate() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("first call creates the default stream and topic");

    let raw = raw_client(&server).await;
    let stream_name = Identifier::named("kafka").expect("valid stream name");
    let original = raw
        .get_stream(&stream_name)
        .await
        .expect("get_stream call")
        .expect("stream exists after ensure_stream_and_topic");
    raw.delete_stream(&Identifier::numeric(original.id).expect("numeric id"))
        .await
        .expect("delete the stream (and its topic with it)");
    let recreated = raw
        .create_stream("kafka", &StreamCreateOptions::default())
        .await
        .expect("recreate a stream under the same name");
    if recreated.id == original.id {
        // Not guaranteed by any API contract, but the metadata slab does reuse freed low
        // indices - confirms this run actually exercised the recycled-key scenario, not just a
        // coincidentally-fresh one.
        eprintln!(
            "recreated stream reused the original numeric id {}",
            recreated.id
        );
    }

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("must create the topic under the live stream, not a stale numeric id");

    let topic = raw
        .get_topic(
            &stream_name,
            &Identifier::named("orders").expect("valid topic name"),
        )
        .await
        .expect("get_topic call")
        .expect("topic exists under the recreated stream");
    assert_eq!(topic.partitions_count, 1);
}

/// Finding: the SDK's connection-string parser splits on `@` then `:`, so a password containing
/// either character breaks unless credentials are passed as already-separated fields.
#[tokio::test]
#[serial]
async fn connect_succeeds_with_password_containing_special_characters() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn_with_password(data_dir.path(), "p@ss:word").await;

    IggyBridge::connect(server.test_config())
        .await
        .expect("bridge must connect with a password containing '@' and ':'");
}

/// Acceptance criterion: "no panics on Iggy unreachable at handler boundary." Connects to a port
/// nothing is listening on and asserts a plain `Err`, not a panic - the strongest way to fail this
/// assertion is exactly the failure mode being guarded against.
#[tokio::test]
async fn connect_to_unreachable_iggy_returns_err_not_panic() {
    let port_guard = PortGuard::acquire(); // locked but never bound - nothing listens on it
    let config = IggyBridgeConfig {
        address: format!("127.0.0.1:{}", port_guard.port),
        username: "iggy".to_string(),
        password: SecretString::from("iggy"),
        topic_mapping: TopicMapping::new("kafka".to_string(), HashMap::new())
            .expect("valid mapping for this test's fixture data"),
        max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        fetch_slots: DEFAULT_FETCH_SLOTS,
        record_waits: DEFAULT_RECORD_WAITS,
        tls: IggyTls::default(),
        ipc_enabled: true,
        produce_sessions: ProduceSessionLimits::default(),
        idempotent_producers: false,
        nodes: KnownNodes::default(),
        sign_ins: SignIns::default(),
        topic_defaults: TopicDefaults::default(),
    };

    let result = IggyBridge::connect(config).await;
    assert!(matches!(result, Err(BridgeError::Iggy(_))));
}

/// Regression test for the missing dial timeout: the SDK once bounded a dial only when at least
/// two failover candidates were configured, which a bridge (always exactly one address) never
/// has, so the underlying `TcpStream::connect` had no deadline at all against an address that
/// drops packets instead of refusing them. 192.0.2.1 is RFC 5737 TEST-NET-1 - reserved for
/// documentation, routed nowhere, so the connect attempt hangs on the kernel's own SYN-retry
/// timeout (confirmed against this exact address before writing this test: over the sandbox's
/// real network stack, a bare `connect()` past 3s had not yet failed). Before `REQUEST_TIMEOUT`,
/// this test would have hung for minutes; now it must fail within a bounded window.
#[tokio::test]
async fn connect_to_a_black_hole_address_times_out_instead_of_hanging() {
    let config = IggyBridgeConfig {
        address: "192.0.2.1:1234".to_string(),
        username: "iggy".to_string(),
        password: SecretString::from("iggy"),
        topic_mapping: TopicMapping::new("kafka".to_string(), HashMap::new())
            .expect("valid mapping for this test's fixture data"),
        max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        fetch_slots: DEFAULT_FETCH_SLOTS,
        record_waits: DEFAULT_RECORD_WAITS,
        tls: IggyTls::default(),
        ipc_enabled: true,
        produce_sessions: ProduceSessionLimits::default(),
        idempotent_producers: false,
        nodes: KnownNodes::default(),
        sign_ins: SignIns::default(),
        topic_defaults: TopicDefaults::default(),
    };

    let start = tokio::time::Instant::now();
    // Outer safety net, not the behavior under test: if REQUEST_TIMEOUT regresses to "none"
    // again, this fails the test in bounded time instead of hanging the whole suite.
    let result = tokio::time::timeout(Duration::from_secs(30), IggyBridge::connect(config))
        .await
        .expect("IggyBridge::connect must return on its own, not hang past a generous margin");

    assert!(
        start.elapsed() < Duration::from_secs(20),
        "connect took {:?}, longer than REQUEST_TIMEOUT (15s) should allow",
        start.elapsed()
    );
    // Either bound can end the attempt first. The SDK cuts every dial at its own timeout and
    // returns CannotEstablishConnection after its last reconnect pass, which is safe because no
    // link ever came up. Otherwise with_request_timeout's own elapsed branch maps to
    // BridgeError::Timeout (see that function's doc for why an unknown outcome must not borrow
    // CannotEstablishConnection's known-safe code).
    assert!(
        matches!(
            result,
            Err(BridgeError::Timeout | BridgeError::Iggy(IggyError::CannotEstablishConnection))
        ),
        "unexpected connect result: {:?}",
        result.as_ref().err()
    );
}

/// Regression test: `IggyClient::disconnect` (what `close` used to call) never touches
/// `heartbeat_handle`, so a bridge that called it kept heartbeating on a schedule and would
/// silently reconnect. `close` now calls `shutdown`, which this test only asserts succeeds against
/// a live connection - the heartbeat task's actual termination isn't observable from outside the
/// SDK, but a `close` that itself errored or hung would be a regression this catches directly.
#[tokio::test]
#[serial]
async fn close_succeeds_against_a_live_connection() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge.close().await.expect("close must succeed");
}

/// Kafka-client-observable regression test for the auth-mapping fix: a wrong bridge password is
/// the *bridge's own* misconfiguration (`IGGY_KAFKA_IGGY_PASSWORD`), not anything the Kafka client
/// did - the SDK's own sign-in path raises `InvalidPassword`/`InvalidCredentials` for this, not
/// `Unauthorized` (that one means a real, authenticated-but-forbidden ACL problem). Mapping this
/// to `TOPIC_AUTHORIZATION_FAILED` (29) would hand a real Kafka client library a fatal,
/// non-retriable "Not authorized to access topics" it has no way to act on. Asserts the actual
/// wire code a handler would send, not just the `BridgeError` variant - that number is what a real
/// Kafka client's error-handling logic branches on.
#[tokio::test]
#[serial]
async fn connect_with_wrong_password_maps_to_unknown_server_error_not_authorization_failed() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn_with_password(data_dir.path(), "the-real-password").await;

    let mut config = server.test_config();
    config.password = SecretString::from("a-completely-wrong-password");
    // `IggyBridge` derives no `Debug`, so `expect_err`/`unwrap_err` (which require `T: Debug` on
    // the `Ok` side too) don't apply here - match it out by hand instead.
    let Err(err) = IggyBridge::connect(config).await else {
        panic!("wrong password must not connect")
    };

    assert_eq!(
        err.to_kafka_error_code(),
        iggy_gateway_kafka::protocol::api::ERROR_UNKNOWN_SERVER_ERROR,
        "a bridge-side credential error must not surface as the Kafka client's own \
         TOPIC_AUTHORIZATION_FAILED (29): {err:?}"
    );
    assert_ne!(
        err.to_kafka_error_code(),
        iggy_gateway_kafka::protocol::api::ERROR_TOPIC_AUTHORIZATION_FAILED,
        "must not blame the Kafka client's ACLs for the bridge's own wrong password: {err:?}"
    );
}

/// End-to-end regression test for the batch high-watermark API: creates a 3-partition topic,
/// produces a different message count to each partition, and confirms one `high_watermarks` call
/// reports all three correctly and in the order requested - not just that a single-partition call
/// still works (that's `high_watermark_reflects_produced_messages`), but that the batching itself
/// keeps each partition's own count separate rather than conflating them.
#[tokio::test]
#[serial]
async fn high_watermarks_reports_every_requested_partition_from_one_round_trip() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("stream and topic must exist before producing");

    let stream_id = Identifier::named("kafka").expect("valid stream name");
    let topic_id = Identifier::named("orders").expect("valid topic name");
    let client = raw_client(&server).await;
    for (partition, count) in [(0u32, 1usize), (1, 3), (2, 0)] {
        if count == 0 {
            continue;
        }
        let mut messages: Vec<IggyMessage> = (0..count)
            .map(|i| IggyMessage::from(format!("partition-{partition}-message-{i}")))
            .collect();
        client
            .send_messages(
                &stream_id,
                &topic_id,
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .expect("send messages to this partition");
    }

    let watermarks: Vec<(u32, i64)> = bridge
        .high_watermarks("orders", &[0, 1, 2])
        .await
        .expect("all three partitions exist on this topic")
        .into_iter()
        .map(|(partition, watermark)| {
            (
                partition,
                watermark.expect("every requested partition exists on this topic"),
            )
        })
        .collect();

    assert_eq!(
        watermarks,
        vec![(0, 1), (1, 3), (2, 0)],
        "must report each partition's own watermark, in the order requested"
    );
}

/// Regression test: an earlier version of `high_watermarks` collected the whole batch into one
/// `Result`, so the first out-of-range partition discarded every watermark already resolved for
/// the call. Mixes a valid and an out-of-range partition in one call and asserts the valid one's
/// watermark still comes back.
#[tokio::test]
#[serial]
async fn high_watermarks_keeps_resolved_partitions_when_another_is_out_of_range() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("stream and topic must exist before checking watermarks");

    let results = bridge
        .high_watermarks("orders", &[0, 5])
        .await
        .expect("the call itself succeeds - only partition 5 is out of range, not the topic");

    assert_eq!(
        results.len(),
        2,
        "must report one entry per requested partition"
    );
    // BridgeError has no PartialEq (it wraps IggyError, itself not comparable), so the per-partition
    // Results are checked by hand rather than via assert_eq! on the whole tuple.
    let (partition0, watermark0) = &results[0];
    assert_eq!(*partition0, 0);
    assert_eq!(
        *watermark0
            .as_ref()
            .expect("partition 0 exists and must not be discarded by partition 5's error"),
        0
    );
    let (partition5, watermark5) = &results[1];
    assert_eq!(*partition5, 5);
    assert!(
        matches!(watermark5, Err(BridgeError::PartitionOutOfRange { .. })),
        "partition 5 does not exist on a 1-partition topic: {watermark5:?}"
    );
}

/// Kafka-client-observable regression test for topic-name validation: a whitespace-padded name is
/// not just unlikely for a real Kafka client to send, it's impossible - `Topic.legalChars` has no
/// space in it - so this exercises the defense-in-depth path a non-conformant client could still
/// reach, and asserts the wire code (`INVALID_TOPIC_EXCEPTION`, 17) a real client library would
/// recognize as "the topic name itself is the problem," not a generic server error.
#[tokio::test]
#[serial]
async fn ensure_stream_and_topic_rejects_a_padded_kafka_topic_name() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    let err = bridge
        .ensure_stream_and_topic(" orders ", 1)
        .await
        .expect_err("a padded Kafka topic name must not silently create a padded Iggy topic");

    assert!(
        matches!(err, BridgeError::InvalidKafkaTopicName { .. }),
        "expected InvalidKafkaTopicName, got {err:?}"
    );
    assert_eq!(
        err.to_kafka_error_code(),
        iggy_gateway_kafka::protocol::api::ERROR_INVALID_TOPIC_EXCEPTION
    );
}

#[tokio::test]
#[serial]
async fn high_watermark_rejects_a_padded_kafka_topic_name() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    let err = bridge
        .high_watermark(" orders ", 0)
        .await
        .expect_err("a padded Kafka topic name must be rejected before any Iggy lookup");
    assert!(matches!(err, BridgeError::InvalidKafkaTopicName { .. }));
}

#[tokio::test]
#[serial]
async fn get_kafka_topic_returns_none_when_neither_stream_nor_topic_exists() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    let found = bridge
        .get_kafka_topic("orders")
        .await
        .expect("lookup against a nonexistent stream must not error");
    assert!(found.is_none());
}

#[tokio::test]
#[serial]
async fn get_kafka_topic_returns_none_when_the_stream_exists_but_the_topic_does_not() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    // Creates the mapped stream ("kafka", the default) without the "orders" topic in it, so the
    // stream-exists / topic-missing branch is reachable independently of the neither-exists one.
    bridge
        .ensure_stream_and_topic("different-topic", 1)
        .await
        .expect("seed a different topic under the same default stream");

    let found = bridge
        .get_kafka_topic("orders")
        .await
        .expect("lookup against an existing stream with no matching topic must not error");
    assert!(found.is_none());
}

#[tokio::test]
#[serial]
async fn get_kafka_topic_finds_a_topic_created_through_ensure_stream_and_topic() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("seed the topic this lookup should find");

    let found = bridge
        .get_kafka_topic("orders")
        .await
        .expect("lookup call")
        .expect("topic was just created, must be found");
    assert_eq!(found.name, "orders");
    assert_eq!(found.partitions_count, 3);
}

#[tokio::test]
#[serial]
async fn get_kafka_topic_reports_the_kafka_side_name_through_a_real_topic_mapping_override() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let mut config = server.test_config();
    let mut topics = HashMap::new();
    topics.insert(
        "orders".to_string(),
        TopicOverride {
            stream: "commerce".to_string(),
            topic: "orders-v2".to_string(),
        },
    );
    config.topic_mapping = TopicMapping::new("kafka".to_string(), topics)
        .expect("valid mapping for this test's fixture data");
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 2)
        .await
        .expect("seed the mapped stream/topic");

    let found = bridge
        .get_kafka_topic("orders")
        .await
        .expect("lookup call")
        .expect("resolves through the override to the real Iggy topic");
    // The Iggy-side name under the override ("orders-v2"), not the Kafka-side name asked about -
    // TopicDetails carries only what the server itself knows the topic as.
    assert_eq!(found.name, "orders-v2");
}

#[tokio::test]
#[serial]
async fn ensure_stream_and_topic_rejects_zero_partitions() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    let err = bridge
        .ensure_stream_and_topic("orders", 0)
        .await
        .expect_err("zero partitions must not provision an unproducible topic");

    assert_eq!(
        err.to_kafka_error_code(),
        iggy_gateway_kafka::protocol::api::ERROR_INVALID_PARTITIONS
    );
    let BridgeError::InvalidPartitionCount { kafka_topic } = err else {
        panic!("expected InvalidPartitionCount, got {err:?}");
    };
    assert_eq!(kafka_topic, "orders");

    // No stream must have been created either - rejected before ensure_stream runs.
    let raw = raw_client(&server).await;
    let streams = raw.get_streams().await.expect("get_streams call");
    assert!(
        streams.is_empty(),
        "zero-partition request must not leave a dangling stream behind"
    );
}

#[tokio::test]
#[serial]
async fn list_kafka_topics_is_empty_when_nothing_exists() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    let topics = bridge
        .list_kafka_topics()
        .await
        .expect("listing against a nonexistent default stream must not error");
    assert_eq!(topics, []);
}

#[tokio::test]
#[serial]
async fn list_kafka_topics_lists_every_default_stream_topic() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 3)
        .await
        .expect("seed orders");
    bridge
        .ensure_stream_and_topic("payments", 1)
        .await
        .expect("seed payments");

    let mut topics = bridge.list_kafka_topics().await.expect("list call");
    topics.sort_by(|a, b| a.kafka_topic.cmp(&b.kafka_topic));
    assert_eq!(topics.len(), 2);
    assert_eq!(topics[0].kafka_topic, "orders");
    assert_eq!(topics[0].partitions_count, 3);
    assert_eq!(topics[1].kafka_topic, "payments");
    assert_eq!(topics[1].partitions_count, 1);
}

/// Regression test: an override's target Iggy topic, when it lives in the default stream, must
/// be listed exactly once - under its Kafka-side (override) name - not a second time under its
/// raw Iggy name when the default stream's topics are enumerated.
#[tokio::test]
#[serial]
async fn list_kafka_topics_does_not_duplicate_an_override_target_living_in_the_default_stream() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let mut config = server.test_config();
    let default_stream = config.topic_mapping.default_stream().to_string();
    let mut overrides = HashMap::new();
    overrides.insert(
        "orders".to_string(),
        TopicOverride {
            stream: default_stream.clone(),
            topic: "orders_internal".to_string(),
        },
    );
    // Required by `TopicMapping::new`'s own anti-aliasing check: an override targeting the
    // default stream must not leave its own target name `over.topic` free for an unmapped Kafka
    // topic of that literal name to alias by accident. Never fires in this test - it exists only
    // to satisfy that check, since no Kafka topic literally named "orders_internal" is ever used.
    overrides.insert(
        "orders_internal".to_string(),
        TopicOverride {
            stream: "elsewhere".to_string(),
            topic: "orders_internal".to_string(),
        },
    );
    config.topic_mapping = TopicMapping::new(default_stream, overrides)
        .expect("valid mapping for this test's fixture data");
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 2)
        .await
        .expect("seed the mapped topic");

    let topics = bridge.list_kafka_topics().await.expect("list call");
    assert_eq!(
        topics.len(),
        1,
        "must list the override's target exactly once, not once per (override name, raw Iggy \
         name): {topics:?}"
    );
    assert_eq!(topics[0].kafka_topic, "orders");
    assert_eq!(topics[0].partitions_count, 2);
}

/// An override targeting a non-default stream is listed under its Kafka-side name, alongside
/// whatever the default stream itself holds - the two enumeration sources don't interfere.
#[tokio::test]
#[serial]
async fn list_kafka_topics_lists_an_override_target_in_a_non_default_stream_alongside_default_stream_topics()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let mut config = server.test_config();
    let mut overrides = HashMap::new();
    overrides.insert(
        "orders".to_string(),
        TopicOverride {
            stream: "billing".to_string(),
            topic: "orders_v2".to_string(),
        },
    );
    config.topic_mapping =
        TopicMapping::new(config.topic_mapping.default_stream().to_string(), overrides)
            .expect("valid mapping for this test's fixture data");
    let bridge = IggyBridge::connect(config)
        .await
        .expect("bridge should connect to a ready server");

    bridge
        .ensure_stream_and_topic("orders", 2)
        .await
        .expect("seed the overridden topic in the billing stream");
    bridge
        .ensure_stream_and_topic("payments", 1)
        .await
        .expect("seed a plain default-stream topic");

    let mut topics = bridge.list_kafka_topics().await.expect("list call");
    topics.sort_by(|a, b| a.kafka_topic.cmp(&b.kafka_topic));
    assert_eq!(topics.len(), 2);
    assert_eq!(topics[0].kafka_topic, "orders");
    assert_eq!(topics[0].partitions_count, 2);
    assert_eq!(topics[1].kafka_topic, "payments");
    assert_eq!(topics[1].partitions_count, 1);
}

/// A roster of one node: the server at `address`.
fn roster_at(address: &str) -> ClusterMetadata {
    roster_of(&[(address, ClusterNodeRole::Leader)])
}

/// A roster of the servers at the addresses in `nodes`, each with its role.
fn roster_of(nodes: &[(&str, ClusterNodeRole)]) -> ClusterMetadata {
    let nodes = (0..).zip(nodes).map(|(replica_id, (address, role))| {
        let socket: SocketAddr = address
            .parse()
            .expect("the test server listens on an IP address");
        ClusterNode {
            replica_id,
            name: format!("iggy-node-{replica_id}"),
            ip: socket.ip().to_string(),
            endpoints: TransportEndpoints::new(socket.port(), 0, 0, 0),
            role: *role,
            status: ClusterNodeStatus::Healthy,
        }
    });
    ClusterMetadata {
        name: "iggy-cluster".to_string(),
        nodes: nodes.collect(),
    }
}

/// Beside a stopped node, the configured address is down. A new client then dials the nodes of
/// the last roster the bridge read, so the gateway still opens clients through the other nodes.
#[tokio::test]
#[serial]
async fn given_a_stopped_configured_node_when_connecting_should_dial_the_next_known_node() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let live = server.test_config();
    let stopped = PortGuard::acquire(); // locked but never bound, like a stopped node
    let config = IggyBridgeConfig {
        address: format!("127.0.0.1:{}", stopped.port),
        ..live.clone()
    };
    config.nodes.learn(&roster_at(&live.address));

    let bridge = IggyBridge::connect(config)
        .await
        .expect("the bridge connects through the next known node");
    bridge
        .ensure_stream_and_topic("orders", 1)
        .await
        .expect("the bridge serves through that node");
}

/// The readiness probe dials every known node at once after a failed ping. So when the
/// configured node stops and another answers, the gateway stays ready: a dial of the stopped node
/// alone outlasts two checks.
#[tokio::test]
#[serial]
async fn given_the_configured_node_stops_when_another_answers_should_stay_reachable() {
    let first_dir = tempfile::tempdir().expect("tempdir");
    let first = TestServer::spawn(first_dir.path()).await;
    let second_dir = tempfile::tempdir().expect("tempdir");
    let second = TestServer::spawn(second_dir.path()).await;
    let config = first.test_config();
    let nodes = config.nodes.clone();
    let bridge = IggyBridge::connect(config).await.expect("bridge");
    // After the connect, which reads the first node's own roster.
    nodes.learn(&roster_at(&second.test_config().address));
    let mut reach = bridge.reach();
    tokio::time::timeout(
        Duration::from_secs(10),
        reach.wait_for(|reach| *reach == Reach::Reachable),
    )
    .await
    .expect("the probe reaches the first node")
    .expect("the probe runs");

    let _stopped = first.stop();

    let turned_unreachable = tokio::time::timeout(
        Duration::from_secs(8),
        reach.wait_for(|reach| matches!(reach, Reach::Unreachable(_))),
    )
    .await
    .is_ok();
    assert!(
        !turned_unreachable,
        "the second node answers: {:?}",
        *reach.borrow()
    );
    assert_eq!(*reach.borrow(), Reach::Reachable);
    bridge.close().await.ok();
}

/// A SASL login dials the same known nodes, so it is checked beside a stopped node too.
#[tokio::test]
#[serial]
async fn given_a_stopped_configured_node_when_checking_a_login_should_verify_it_on_the_next_node() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let root = server.test_config();
    let stopped = PortGuard::acquire();
    let nodes = KnownNodes::default();
    nodes.learn(&roster_at(&root.address));
    let authenticator =
        IggyAuthenticator::new(format!("127.0.0.1:{}", stopped.port)).with_nodes(nodes);
    let credentials = PlainCredentials {
        username: root.username.clone(),
        password: root.password.clone(),
    };
    let slots = Semaphore::new(1);

    let principal = authenticator
        .authenticate(
            &credentials,
            slots.acquire().await.expect("an open semaphore"),
        )
        .await
        .expect("the login is verified on the next known node");
    assert_eq!(principal.username, root.username);
}

/// What the credential check says about a login of `alice` with `password`. It dials the first of
/// `nodes` first, and knows them all from the last roster.
async fn check_alice(
    nodes: &[(&str, ClusterNodeRole)],
    password: &str,
) -> Result<AuthenticatedPrincipal, AuthError> {
    check_alice_at(nodes[0].0, nodes, password).await
}

/// What the credential check of a gateway with `configured` as its Iggy address says about a login
/// of `alice` with `password`. It knows `nodes` from the last roster.
async fn check_alice_at(
    configured: &str,
    nodes: &[(&str, ClusterNodeRole)],
    password: &str,
) -> Result<AuthenticatedPrincipal, AuthError> {
    let known = KnownNodes::default();
    known.learn(&roster_of(nodes));
    let slots = Semaphore::new(1);
    IggyAuthenticator::new(configured.to_string())
        .with_nodes(known)
        .authenticate(
            &PlainCredentials {
                username: "alice".to_string(),
                password: SecretString::from(password.to_string()),
            },
            slots.acquire().await.expect("an open semaphore"),
        )
        .await
}

/// The roles of two nodes. The first node is a backup, or it was the metadata primary when the
/// bridge read the roster.
const ROLES: [(ClusterNodeRole, ClusterNodeRole); 2] = [
    (ClusterNodeRole::Follower, ClusterNodeRole::Leader),
    (ClusterNodeRole::Leader, ClusterNodeRole::Follower),
];

/// A node that is behind the others refuses the login of a user that it does not know yet. The
/// next node knows the user, so the login succeeds there. Both refuse a wrong password.
#[tokio::test]
#[serial]
async fn given_a_node_that_is_behind_when_it_refuses_a_login_should_ask_another_node() {
    let behind_dir = tempfile::tempdir().expect("tempdir");
    let behind = TestServer::spawn(behind_dir.path()).await;
    let ahead_dir = tempfile::tempdir().expect("tempdir");
    let ahead = TestServer::spawn(ahead_dir.path()).await;
    raw_client(&ahead)
        .await
        .create_user(
            "alice",
            "alice-password",
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .expect("create the user on one node only");
    let behind_at = behind.test_config().address;
    let ahead_at = ahead.test_config().address;

    for (behind_role, ahead_role) in ROLES {
        let nodes = [
            (behind_at.as_str(), behind_role),
            (ahead_at.as_str(), ahead_role),
        ];
        let principal = check_alice(&nodes, "alice-password")
            .await
            .unwrap_or_else(|error| panic!("{behind_role:?} is behind: {error:?}"));
        assert_eq!(principal.username, "alice");
        assert!(principal.permissions_known);

        let refused = check_alice(&nodes, "wrong-password").await;
        assert!(
            matches!(refused, Err(AuthError::Rejected)),
            "both nodes refuse a wrong password: {refused:?}"
        );
    }
}

/// While no second node answers, the first one can be behind, so the client must try again.
#[tokio::test]
#[serial]
async fn given_no_second_node_in_reach_when_a_node_refuses_a_login_should_not_reject_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let live_at = server.test_config().address;
    let stopped = PortGuard::acquire();
    let stopped_at = format!("127.0.0.1:{}", stopped.port);

    for (live_role, stopped_role) in ROLES {
        let nodes = [
            (live_at.as_str(), live_role),
            (stopped_at.as_str(), stopped_role),
        ];
        let checked = check_alice(&nodes, "alice-password").await;
        assert!(
            matches!(checked, Err(AuthError::Unconfirmed)),
            "{live_role:?} refused, and no other node answers: {checked:?}"
        );
    }
}

/// A load balancer as the configured address can lead to a node of the roster, here the first one.
/// That node refuses at both addresses, and it is still one node.
#[tokio::test]
#[serial]
async fn given_another_address_of_a_node_when_it_refuses_a_login_should_not_count_the_node_twice() {
    let first_dir = tempfile::tempdir().expect("tempdir");
    let first = TestServer::spawn(first_dir.path()).await;
    let second_dir = tempfile::tempdir().expect("tempdir");
    let second = TestServer::spawn(second_dir.path()).await;
    let first_at = first.test_config().address;
    let second_at = second.test_config().address;
    let (_, port) = first_at.rsplit_once(':').expect("host:port");
    let alias = format!("localhost:{port}");
    let stopped = PortGuard::acquire();
    let stopped_at = format!("127.0.0.1:{}", stopped.port);

    for (other_at, confirmed) in [(&stopped_at, false), (&second_at, true)] {
        let nodes = [
            (first_at.as_str(), ClusterNodeRole::Leader),
            (other_at.as_str(), ClusterNodeRole::Follower),
        ];
        let checked = check_alice_at(&alias, &nodes, "alice-password").await;
        if confirmed {
            assert!(
                matches!(checked, Err(AuthError::Rejected)),
                "two nodes refused: {checked:?}"
            );
        } else {
            assert!(
                matches!(checked, Err(AuthError::Unconfirmed)),
                "one node refused at two addresses: {checked:?}"
            );
        }
    }
}

/// With an external authentication service, only the metadata primary checks a user that Iggy does
/// not know. Every other node asks the client to try again. So does a node with a full prepare
/// queue, and a primary that lost its role can be behind. The client must try again then, unless
/// another node confirms the refusal.
#[tokio::test]
#[serial]
async fn given_a_node_that_cannot_tell_when_another_refuses_a_login_should_ask_the_third_one() {
    let refusing_dir = tempfile::tempdir().expect("tempdir");
    let refusing = TestServer::spawn(refusing_dir.path()).await;
    let refusing_at = refusing.test_config().address;
    let third_dir = tempfile::tempdir().expect("tempdir");
    let third = TestServer::spawn(third_dir.path()).await;
    let third_at = third.test_config().address;
    // A node whose service is down asks the client to try again too.
    let service = PortGuard::acquire();
    let service_url = format!("http://127.0.0.1:{}/verify", service.port);
    let unsure_dir = tempfile::tempdir().expect("tempdir");
    let unsure = TestServer::spawn_with_env(
        unsure_dir.path(),
        &[
            ("IGGY_EXTERNAL_AUTH_ENABLED", "true"),
            ("IGGY_EXTERNAL_AUTH_URL", &service_url),
        ],
    )
    .await;
    let unsure_at = unsure.test_config().address;

    for (refusing_role, unsure_role) in ROLES {
        let nodes = [
            (refusing_at.as_str(), refusing_role),
            (unsure_at.as_str(), unsure_role),
            (third_at.as_str(), ClusterNodeRole::Follower),
        ];
        let checked = check_alice(&nodes[..2], "alice-password").await;
        assert!(
            matches!(checked, Err(AuthError::Unconfirmed)),
            "{refusing_role:?} refused, and the only other node cannot tell: {checked:?}"
        );
        let checked = check_alice(&nodes, "alice-password").await;
        assert!(
            matches!(checked, Err(AuthError::Rejected)),
            "{refusing_role:?} refused, and the third node confirms it: {checked:?}"
        );
    }
}
