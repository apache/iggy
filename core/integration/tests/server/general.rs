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

use crate::server::scenarios::{
    authentication_scenario, consumer_timestamp_polling_scenario, delete_stats_rollback_scenario,
    empty_payload_scenario, invalid_consumer_offset_scenario, list_pages_scenario,
    message_headers_scenario, permissions_scenario, snapshot_scenario,
    stream_size_validation_scenario, system_scenario, user_scenario,
};
use integration::iggy_harness;

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn authentication(harness: &TestHarness) {
    authentication_scenario::run(harness).await;
}

// Placement spreads partition primaries over the nodes. The node the HTTP
// client calls relays a request for another node's partition only when every
// node verifies its bearer.
#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        config_path = "tests/server/shared_jwt_secrets.toml",
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn system(harness: &TestHarness) {
    system_scenario::run(harness).await;
}

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn user(harness: &TestHarness) {
    user_scenario::run(harness).await;
}

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn list_pages(harness: &TestHarness) {
    list_pages_scenario::run(harness).await;
}

// Same HTTP relay requirement as `system`.
#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        config_path = "tests/server/shared_jwt_secrets.toml",
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn permissions(harness: &TestHarness) {
    permissions_scenario::run(harness).await;
}

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn message_headers(harness: &TestHarness) {
    message_headers_scenario::run(harness).await;
}

// Same HTTP relay requirement as `system`: the restart can move the
// partition primary off the node the HTTP client calls.
#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        config_path = "tests/server/shared_jwt_secrets.toml",
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn empty_payload(harness: &mut TestHarness) {
    empty_payload_scenario::run(harness).await;
}

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn stream_size_validation(harness: &TestHarness) {
    stream_size_validation_scenario::run(harness).await;
}

// One transport: the scenario asserts server-side rollback arithmetic, and
// every call it makes (`get_stream`, `get_topic`, `get_stats`) is already
// exercised on all four transports by the scenarios above.
#[iggy_harness(test_client_transport = [Tcp])]
async fn delete_stats_rollback(harness: &TestHarness) {
    delete_stats_rollback_scenario::run(harness).await;
}

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn consumer_timestamp_polling(harness: &TestHarness) {
    consumer_timestamp_polling_scenario::run(harness).await;
}

#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn snapshot(harness: &TestHarness) {
    snapshot_scenario::run(harness).await;
}

// Under vsr the partition plane validates the stored offset at admission and
// replies with a terminal, result-framed `InvalidOffset` (see
// `store_consumer_offset` handling in `iggy_partition::on_request`). HTTP is
// auto-dropped by the harness macro, so this runs over [Tcp, Quic, WebSocket].
#[iggy_harness(
    test_client_transport = [Tcp, Http, Quic, WebSocket],
    server(
        quic.max_idle_timeout = "500s",
        quic.keep_alive_interval = "15s"
    )
)]
async fn invalid_consumer_offset(harness: &TestHarness) {
    invalid_consumer_offset_scenario::run(harness).await;
}
