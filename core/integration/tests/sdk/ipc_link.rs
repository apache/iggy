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

//! A TCP client with the shared memory link and a server on the same host.

use bytes::Bytes;
use iggy::prelude::*;
use iggy_binary_protocol::codes::GET_IPC_KEY_CODE;
use integration::harness::{ClientConfig, ClientHandle, TestHarness, TestServerConfig};
use integration::iggy_harness;
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// The longest wait for the move to the link. It covers one attempt with
/// its own limits: 2 s for the answer of the server to the handshake and
/// 10 s for the bind of the session. A failed attempt tries again only
/// after 30 s on the same TCP link, so only the first attempt can pass
/// within this wait.
pub(super) const MOVE_TIMEOUT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const STREAM_NAME: &str = "ipc-link";
const TOPIC_NAME: &str = "ipc-link";
pub(super) const PARTITION_ID: u32 = 0;
const MESSAGES_COUNT: u32 = 100;
/// The messages of one send, and the reply of one poll, fill more than one
/// chunk of the link, which is 64 KiB by default.
const PAYLOAD_SIZE: usize = 1024;
const IPC_TRANSPORT: &str = "IPC";
/// The log line of a server for each client that it moves to the link.
const ACCEPTED_LOG: &str = "shared memory client accepted";

#[iggy_harness(serial, cluster_nodes = [1, 3], server(logging.level = "info"))]
async fn given_a_server_with_the_link_when_the_client_asks_for_it_should_send_and_poll_over_it(
    harness: &TestHarness,
) {
    let client = link_client(harness).await;
    let tcp = tcp_client(&client);

    assert!(
        moves_to_the_link(tcp).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );
    send_and_poll(&client).await;

    assert!(tcp.uses_ipc(), "a request moved the client back to TCP");
    // Every server of the cluster runs on this host, and only one of them
    // may take the client.
    let accepted = |node: usize| {
        harness
            .node(node)
            .stdout_plain()
            .matches(ACCEPTED_LOG)
            .count()
    };
    assert!(
        holds_within(MOVE_TIMEOUT, || (0..harness.cluster_size())
            .any(|node| accepted(node) > 0))
        .await,
        "no server logged the move"
    );
    let per_node: Vec<usize> = (0..harness.cluster_size()).map(accepted).collect();
    assert_eq!(
        per_node.iter().sum::<usize>(),
        1,
        "moves per server: {per_node:?}"
    );
    client.shutdown().await.unwrap();
}

#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = false))]
async fn given_a_server_without_the_link_when_the_client_asks_for_it_should_stay_on_tcp(
    harness: &TestHarness,
) {
    let client = link_client(harness).await;
    let tcp = tcp_client(&client);

    assert!(
        !moves_to_the_link(tcp).await,
        "the client reports the link, but the server has it off"
    );
    send_and_poll(&client).await;

    client.shutdown().await.unwrap();
}

#[iggy_harness(serial, cluster_nodes = 1)]
async fn given_a_client_on_the_link_when_reading_client_details_should_report_the_ipc_transport(
    harness: &TestHarness,
) {
    let client = link_client(harness).await;

    assert!(
        moves_to_the_link(tcp_client(&client)).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );
    let me = client.get_me().await.unwrap();
    let listed = client
        .get_clients()
        .await
        .unwrap()
        .into_iter()
        .find(|listed| listed.client_id == me.client_id)
        .expect("the client list holds the client of the caller");

    assert_eq!(me.transport, IPC_TRANSPORT);
    assert_eq!(listed.transport, IPC_TRANSPORT);
    client.shutdown().await.unwrap();
}

/// A client next to a backup asks that backup for the key, so a backup must
/// answer with its own key, as the primary does.
#[iggy_harness(serial, cluster_nodes = 3, server(logging.level = "info"))]
async fn given_a_cluster_when_a_client_asks_each_replica_for_the_key_should_get_the_key_of_that_replica(
    harness: &TestHarness,
) {
    let client = harness.new_client().await.expect("client");
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .expect("login");
    let replicas: Vec<u8> = client
        .get_cluster_metadata()
        .await
        .expect("cluster metadata")
        .nodes
        .iter()
        .map(|node| node.replica_id)
        .collect();
    assert_eq!(replicas.len(), harness.cluster_size());

    for replica in replicas {
        let reply = client
            .send_binary_request_to_replica(GET_IPC_KEY_CODE, Bytes::new(), replica)
            .await
            .unwrap_or_else(|error| panic!("replica {replica} refused the key request: {error}"));
        let (key, connection) = std::str::from_utf8(&reply)
            .expect("the key is UTF-8")
            .rsplit_once(':')
            .expect("the reply includes the TCP connection id");
        assert_eq!(connection.len(), 2 * size_of::<u128>());
        assert_ne!(u128::from_str_radix(connection, 16).unwrap(), 0);
        let boot = key
            .strip_prefix(&format!("{replica}/"))
            .unwrap_or_else(|| panic!("replica {replica} answered the key {key:?}"));
        assert!(
            u64::from_str_radix(boot, 16).is_ok(),
            "replica {replica} answered a key without a boot id: {key:?}"
        );
    }
    client.shutdown().await.unwrap();
}

/// The key of the link has no TCP port, so a port that the OS picks keeps
/// the link on. One node with clustering off, because a cluster roster names
/// every port before the boot.
#[tokio::test]
#[serial_test::serial]
async fn given_a_tcp_port_of_0_when_a_client_asks_should_move_it_to_the_link() {
    let mut harness = TestHarness::builder()
        .server(
            TestServerConfig::builder()
                .ephemeral_ports(true)
                .extra_envs(HashMap::from([(
                    "IGGY_CLUSTER_ENABLED".to_owned(),
                    "false".to_owned(),
                )]))
                .build(),
        )
        .cluster_nodes(1)
        .build()
        .unwrap();

    harness.start().await.expect("the server boots");

    let client = link_client(&harness).await;
    assert!(
        moves_to_the_link(tcp_client(&client)).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );
    client.shutdown().await.unwrap();
}

/// A TCP client that asks for the link, signed in as root.
pub(super) async fn link_client(harness: &TestHarness) -> ClientHandle {
    connected_client(harness, ClientConfig::root_tcp().with_ipc()).await
}

pub(super) async fn connected_client(harness: &TestHarness, config: ClientConfig) -> ClientHandle {
    let address = harness
        .server()
        .tcp_addr()
        .expect("the server listens on TCP");
    let mut client = ClientHandle::new(config, address);
    client.connect().await.unwrap();
    client
}

pub(super) fn tcp_client(client: &ClientWrapper) -> &TcpClient {
    let ClientWrapper::Tcp(tcp) = client else {
        panic!("a TCP client configuration gives a TCP client");
    };
    tcp
}

/// Whether the client uses the link within [`MOVE_TIMEOUT`].
pub(super) async fn moves_to_the_link(client: &TcpClient) -> bool {
    uses_ipc_within(client, true, MOVE_TIMEOUT).await
}

/// Whether [`TcpClient::uses_ipc`] gives `expected` within `timeout`.
pub(super) async fn uses_ipc_within(client: &TcpClient, expected: bool, timeout: Duration) -> bool {
    holds_within(timeout, || client.uses_ipc() == expected).await
}

/// Whether `condition` holds within `timeout`. It yields between two
/// checks, so the clients of the test go on.
pub(super) async fn holds_within(timeout: Duration, condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while !condition() && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
    }
    condition()
}

/// Creates a topic, sends messages to it and polls them back.
pub(super) async fn send_and_poll(client: &ClientWrapper) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    client
        .create_topic(
            &stream,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let payloads: Vec<Bytes> = (0..MESSAGES_COUNT)
        .map(|index| Bytes::from(format!("{index:04}").repeat(PAYLOAD_SIZE / 4)))
        .collect();
    let mut messages: Vec<IggyMessage> = payloads
        .iter()
        .map(|payload| {
            IggyMessage::builder()
                .payload(payload.clone())
                .build()
                .unwrap()
        })
        .collect();

    client
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .unwrap();
    let polled = client
        .poll_messages(
            &stream,
            &topic,
            PARTITION_ID,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: MESSAGES_COUNT,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();

    let polled: Vec<Bytes> = polled
        .messages
        .into_iter()
        .map(|message| message.payload)
        .collect();
    assert_eq!(
        polled, payloads,
        "the poll from offset 0 did not return the sent messages in order"
    );
}
