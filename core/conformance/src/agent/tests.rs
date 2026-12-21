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

use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use iggy_common::{IggyError, IggyMessage};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use super::{RustAgent, hello};
use crate::api::Method;
use crate::format::Transport;
use crate::protocol::{EntityKind, Reply, Request};
use crate::sync::Unpoisoned;

const REQUEST_ID: &str = "fedcba98765432100123456789abcdef";
const VECTORS: &str = include_str!("../../../common/fixtures/cluster_scaling.json");

#[tokio::test]
async fn given_cluster_reads_when_called_should_forward_selectors_and_preserve_wide_fields() {
    let hello = hello();
    assert!(
        hello
            .capabilities
            .iter()
            .any(|name| name == "cluster_scaling")
    );
    for transport in [
        Transport::Http,
        Transport::Tcp,
        Transport::Quic,
        Transport::Websocket,
    ] {
        assert!(hello.transports.contains(&transport));
    }
    let fixture: Value = serde_json::from_str(VECTORS).unwrap();
    let (agent, listener) = signed_in().await;
    let identity = json!({"name":"cluster","cluster_uid":REQUEST_ID,"geo_origin":null});
    let (identity_reply, _, _) = exchange(
        &listener,
        "GET /cluster/identity",
        &identity,
        agent.call("client", "get_cluster_identity", json!({}), None),
    )
    .await;
    Method::GetClusterIdentity
        .check_result(EntityKind::Client, &identity)
        .unwrap();
    assert_eq!(identity_reply, Reply::Result(identity));

    let page_args =
        json!({"order":"created","descending":true,"limit":2,"cursor":"pg1_AR8AAAAAAAAA"});
    let (members_reply, line, _) = exchange(
        &listener,
        "GET /cluster/members",
        &fixture["members"]["http_json"],
        agent.call("client", "get_cluster_members_page", page_args, None),
    )
    .await;
    for parameter in [
        "order=created",
        "descending=true",
        "limit=2",
        "cursor=pg1_AR8AAAAAAAAA",
        "consistency=linearizable",
    ] {
        assert!(line.contains(parameter), "{line}");
    }
    let members = result(members_reply);
    assert_eq!(members["revision"], "9007199254740993");
    assert_eq!(
        members["observation"]["configuration_epoch"],
        "9223372036854775808"
    );
    assert_eq!(members["members"]["items"][1]["node_id"], 31);
    for (selector, path) in [
        (json!("active"), "active".to_owned()),
        (
            json!({"operation":u64::MAX.to_string()}),
            u64::MAX.to_string(),
        ),
        (
            json!({"request":REQUEST_ID}),
            format!("requests/{REQUEST_ID}"),
        ),
    ] {
        let args = json!({"selector":selector, "limit":2});
        let (reply, _, _) = exchange(
            &listener,
            &format!("GET /cluster/operations/{path}"),
            &fixture["operations"]["activation_nonempty_http_json"],
            agent.call("client", "get_cluster_operation", args, None),
        )
        .await;
        let operation = result(reply);
        assert_eq!(operation["request_id"], REQUEST_ID);
        assert_eq!(
            operation["groups"]["items"][0]["activation"]["barrier_op"],
            "101"
        );
        assert_eq!(operation["activation"]["blocker"]["node_id"], 31);
    }
    agent.reset().await;
}

#[tokio::test]
async fn given_cluster_changes_when_called_should_forward_the_payload_and_return_the_receipt() {
    let fixture: Value = serde_json::from_str(VECTORS).unwrap();
    let (agent, listener) = signed_in().await;
    let cases = [
        (
            "admit_cluster_node",
            "members",
            json!({
                "requested_slot":31,"rack":"rack-z","grant_verifier":"a".repeat(64),"expires_at_us":"1700000060000000",
                "endpoint":{"name":"joiner","ip":"10.0.0.31","tcp":8090,"quic":8080,"http":3000,"websocket":8092,"replica":8091}
            }),
        ),
        (
            "cancel_cluster_operation",
            "operations/9223372036854775808/cancel",
            json!({"operation_id":"9223372036854775808"}),
        ),
        (
            "move_cluster_partition",
            "moves",
            json!({"stream_id":3,"topic_id":4,"partition_id":5,"target_nodes":[31,1,2],"primary_node":31}),
        ),
        ("evacuate_cluster_node", "evacuations", json!({"node_id":2})),
        (
            "redistribute_cluster_nodes",
            "redistributions",
            json!({"node_ids":[3,31]}),
        ),
        (
            "replace_cluster_node",
            "replacements",
            json!({"node_id":2,"spare_node_id":31}),
        ),
        ("maintain_cluster_node", "maintenance", json!({"node_id":1})),
        (
            "promote_metadata_voters",
            "metadata/voters",
            json!({"nodes":[31,4],"primary_node":31}),
        ),
        (
            "remove_metadata_voter",
            "metadata/voters/remove",
            json!({"node":2,"primary_node":0}),
        ),
        (
            "activate_release",
            "activations",
            json!({"source_level":1,"target_level":2}),
        ),
    ];
    for (method, path, mut args) in cases {
        args["request_id"] = json!(REQUEST_ID);
        args["expected_revision"] = json!("9007199254740993");
        method.parse::<Method>().unwrap().check_args(&args).unwrap();
        let (reply, _, body) = exchange(
            &listener,
            &format!("POST /cluster/{path}"),
            &fixture["mutations"]["response_http_json"],
            agent.call("client", method, args.clone(), None),
        )
        .await;
        args["expected_revision"] = json!(9_007_199_254_740_993_u64);
        if method == "admit_cluster_node" {
            let removed = args.as_object_mut().unwrap().remove("expires_at_us");
            assert!(removed.is_some());
            args["expires_at"] = json!(1_700_000_060_000_000_u64);
        } else if method == "cancel_cluster_operation" {
            assert!(
                args.as_object_mut()
                    .unwrap()
                    .remove("operation_id")
                    .is_some()
            );
        }
        assert_eq!(body, args, "{method}");
        assert_eq!(
            result(reply),
            json!({"existing":true,"node_id":31,"revision":"9223372036854775808","operation_id":u64::MAX.to_string()}),
            "{method}"
        );
    }
    agent.reset().await;
}

#[tokio::test]
async fn given_invalid_cluster_arguments_when_called_should_return_sdk_error_codes() {
    let (agent, listener) = signed_in().await;
    drop(listener);
    let invalid_grant = json!({
        "request_id": REQUEST_ID,
        "expected_revision": "1",
        "endpoint": {"name": "joiner", "ip": "10.0.0.31", "replica": 8091},
        "grant_verifier": "z".repeat(64),
        "expires_at_us": "1700000060000000"
    });
    let cases = [
        (
            "admit_cluster_node",
            invalid_grant,
            IggyError::InvalidFormat,
        ),
        (
            "get_cluster_members_page",
            json!({"limit": 0}),
            IggyError::InvalidCommand,
        ),
        (
            "maintain_cluster_node",
            json!({"request_id": REQUEST_ID, "expected_revision": "1", "node_id": 32}),
            IggyError::InvalidCommand,
        ),
    ];
    for (method, args, expected) in cases {
        let reply = agent.call("client", method, args, None).await;
        assert!(
            matches!(reply, Reply::Error(ref error) if error.code == expected.as_code()),
            "{method}: {reply}"
        );
    }
    agent.reset().await;
}

#[tokio::test]
async fn given_a_background_poll_when_cancelled_should_leave_no_checkpoint_until_one_is_awaited() {
    let (agent, listener) = signed_in().await;
    let poll = || Request::Start {
        task: "poll".to_owned(),
        entity: "client".to_owned(),
        method: "poll_messages".to_owned(),
        args: json!({"stream_id": "orders", "topic_id": "events", "partition_id": 0, "strategy": "first", "count": 1}),
    };
    let message = IggyMessage::from_str("first").unwrap();
    let context = json!({"incarnation": 1, "owner_generation": 1, "metadata_op": 1});
    let batch = json!({"context": context, "partition_id": 0, "current_offset": 0, "count": 1, "messages": [message]});
    let messages = "GET /streams/orders/topics/events/messages/deferred";

    let (cancelled_start, _, _) = exchange(&listener, messages, &batch, async {
        agent.handle(poll()).await.reply
    })
    .await;
    assert_eq!(cancelled_start, Reply::Result(Value::Null));
    while !agent.state.tasks.locked()["poll"].is_finished() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let cancelled = agent
        .handle(Request::Cancel {
            task: "poll".to_owned(),
        })
        .await;
    assert_eq!(cancelled.reply, Reply::Result(Value::Null));
    assert!(agent.client("client").unwrap().checkpoint(0).is_none());

    let (awaited_start, _, _) = exchange(&listener, messages, &batch, async {
        agent.handle(poll()).await.reply
    })
    .await;
    assert_eq!(awaited_start, Reply::Result(Value::Null));
    let awaited = agent
        .handle(Request::Await {
            task: "poll".to_owned(),
        })
        .await;
    assert!(
        matches!(awaited.reply, Reply::Result(_)),
        "{}",
        awaited.reply
    );
    assert!(agent.client("client").unwrap().checkpoint(0).is_some());
    agent.reset().await;
}

async fn signed_in() -> (RustAgent, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let agent = RustAgent::default();
    let args = json!({"transport":"http","address":listener.local_addr().unwrap().to_string(),"login":{"username":"iggy","password":"iggy"}});
    let login = json!({"user_id":0,"access_token":{"token":"test","expiry":u64::MAX}});
    let (reply, _, _) = exchange(
        &listener,
        "POST /users/login",
        &login,
        agent.create_client("client".to_owned(), args),
    )
    .await;
    assert_eq!(reply, Reply::Result(Value::Null));
    (agent, listener)
}

fn result(reply: Reply) -> Value {
    if let Reply::Result(value) = reply {
        return value;
    }
    panic!("expected a result, got {reply}");
}

async fn exchange(
    listener: &TcpListener,
    expected: &str,
    response: &Value,
    call: impl Future<Output = Reply>,
) -> (Reply, String, Value) {
    let respond = async {
        let (mut reader, line) = loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            let _bytes = reader.read_line(&mut line).await.unwrap();
            if !line.starts_with("GET /ping ") {
                break (reader, line);
            }
            reader
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        };
        let request = line.split_once(" HTTP/").unwrap().0;
        assert_eq!(request.split('?').next(), Some(expected));
        let mut length = 0;
        loop {
            let mut header = String::new();
            let bytes = reader.read_line(&mut header).await.unwrap();
            assert_ne!(bytes, 0);
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        let _body_length = reader.read_exact(&mut body).await.unwrap();
        let text = response.to_string();
        let message = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
            text.len()
        );
        reader
            .get_mut()
            .write_all(message.as_bytes())
            .await
            .unwrap();
        let payload = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        };
        (line, payload)
    };
    let (reply, (line, body)) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(call, respond)
    })
    .await
    .unwrap();
    (reply, line, body)
}

#[tokio::test]
async fn given_a_tcp_client_without_login_when_connected_should_report_the_dialed_address() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let agent = RustAgent::default();
    let args = json!({"transport": "tcp", "address": address});
    let (reply, accepted) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            agent.create_client("client".to_owned(), args),
            listener.accept()
        )
    })
    .await
    .unwrap();
    let (_socket, _) = accepted.unwrap();
    assert_eq!(reply, Reply::Result(Value::Null));
    let info = agent
        .call("client", "get_connection_info", json!({}), None)
        .await;
    assert_eq!(result(info)["server_address"], address);
    agent.reset().await;
    drop(agent);
}

#[tokio::test]
async fn given_a_websocket_client_when_connecting_should_request_an_http_upgrade() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let agent = RustAgent::default();
    let args =
        json!({"transport": "websocket", "address": listener.local_addr().unwrap().to_string()});
    let upgrade = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut lines = BufReader::new(socket).lines();
        let request = lines.next_line().await.unwrap().unwrap();
        assert!(request.starts_with("GET "));
        while let Some(header) = lines.next_line().await.unwrap() {
            if header.eq_ignore_ascii_case("upgrade: websocket") {
                return;
            }
            assert!(!header.is_empty(), "no upgrade in {request}");
        }
        panic!("no upgrade in {request}");
    };
    tokio::select! {
        () = upgrade => {},
        reply = agent.create_client("client".to_owned(), args) => panic!("client completed before the upgrade: {reply}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("no WebSocket upgrade request"),
    }
    drop(agent);
}

#[tokio::test]
async fn given_invalid_transport_addresses_when_creating_clients_should_report_sdk_errors() {
    let agent = RustAgent::default();
    for (transport, address, error) in [
        (
            "quic",
            "127.0.0.1:0",
            IggyError::InvalidIpAddress("127.0.0.1".to_owned(), "0".to_owned()),
        ),
        (
            "http",
            "http://127.0.0.1:0",
            IggyError::InvalidApiUrl("http://127.0.0.1:0".to_owned()),
        ),
    ] {
        let args = json!({"transport": transport, "address": address});
        let reply = agent.create_client("client".to_owned(), args).await;
        assert!(
            matches!(reply, Reply::Error(ref failure) if failure.code == error.as_code()),
            "{transport}: {reply}"
        );
        assert!(agent.client("client").is_none());
    }
    drop(agent);
}
