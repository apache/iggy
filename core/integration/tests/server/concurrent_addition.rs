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

use crate::server::scenarios::concurrent_scenario::{
    self, ResourceType, ScenarioType, barrier_off, barrier_on,
};
use iggy_common::TransportProtocol;
use integration::iggy_harness;
use test_case::test_matrix;

#[iggy_harness(server(
    quic.max_idle_timeout = "500s",
    quic.keep_alive_interval = "15s"
))]
#[test_matrix(
    [tcp(), http(), quic(), websocket()],
    [
        (user(), hot()),
        (user(), cold()),
        (stream(), hot()),
        (stream(), cold()),
        (topic(), hot()),
        (topic(), cold()),
        (partition(), hot()),
        (consumer_group(), hot()),
        (consumer_group(), cold()),
    ],
    [barrier_on(), barrier_off()]
)]
async fn matrix(
    harness: &TestHarness,
    transport: TransportProtocol,
    scenario: (ResourceType, ScenarioType),
    use_barrier: bool,
) {
    let (resource_type, path_type) = scenario;
    concurrent_scenario::run(harness, transport, resource_type, path_type, use_barrier).await;
}

// Sign-in matrix: Transport (4) × Path (2) × Barrier (2) = 16 test cases.
// A metadata prepare queue of one slot, with its waiting queue of two, holds
// three requests at once. A burst of sign-ins overflows it, and the SDK must
// send each refused sign-in again. The test counts the refusal warnings, so
// the log level is fixed: the harness then ignores the caller's `RUST_LOG`.
#[iggy_harness(server(metadata.prepare_queue_depth = "1", logging.level = "info"))]
#[test_matrix(
    [tcp(), http(), quic(), websocket()],
    [hot(), cold()],
    [barrier_on(), barrier_off()]
)]
async fn login_matrix(
    harness: &TestHarness,
    transport: TransportProtocol,
    path_type: ScenarioType,
    use_barrier: bool,
) {
    concurrent_scenario::run_login(harness, transport, path_type, use_barrier).await;
}

const fn tcp() -> TransportProtocol {
    TransportProtocol::Tcp
}

const fn http() -> TransportProtocol {
    TransportProtocol::Http
}

const fn quic() -> TransportProtocol {
    TransportProtocol::Quic
}

const fn websocket() -> TransportProtocol {
    TransportProtocol::WebSocket
}

const fn user() -> ResourceType {
    ResourceType::User
}

const fn stream() -> ResourceType {
    ResourceType::Stream
}

const fn topic() -> ResourceType {
    ResourceType::Topic
}

const fn partition() -> ResourceType {
    ResourceType::Partition
}

const fn consumer_group() -> ResourceType {
    ResourceType::ConsumerGroup
}

const fn hot() -> ScenarioType {
    ScenarioType::Hot
}

const fn cold() -> ScenarioType {
    ScenarioType::Cold
}
