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

//! `/cluster/nodes/{replica_id}/metrics`: the scrape of a named node through
//! any node of the cluster, so a client behind a load balancer knows whose
//! numbers it reads.

use std::time::{Duration, Instant};

use iggy::prelude::*;
use integration::iggy_harness;
use reqwest::StatusCode;

use crate::server::http_client::{HttpClient, node_url, until_primary_resolved};

const NODES: usize = 3;
const READER: &str = "node-metrics-reader";
const READER_PASSWORD: &str = "node-metrics-reader-pass";
const DISK_COUNTER: &str = "disk_allocated_bytes_total ";
const REQUESTS_COUNTER: &str = "http_requests_total ";
/// More requests than the test itself sends to any other node.
const EXTRA_REQUESTS: u64 = 200;
/// The relay gives up on a node after 3 seconds.
const DOWN_NODE_BUDGET: Duration = Duration::from_secs(10);

fn node_metrics(replica: usize) -> String {
    format!("/cluster/nodes/{replica}/metrics")
}

async fn scrape(http: &HttpClient, replica: usize) -> String {
    let path = node_metrics(replica);
    let response = until_primary_resolved(|| http.get(&path)).await;
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    response.text().await.expect("exposition")
}

fn requests(exposition: &str) -> u64 {
    exposition
        .lines()
        .find_map(|line| line.strip_prefix(REQUESTS_COUNTER))
        .and_then(|value| value.trim().parse().ok())
        .expect("the request counter")
}

fn has_disk_series(exposition: &str) -> bool {
    exposition
        .lines()
        .any(|line| line.starts_with(DISK_COUNTER))
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
        http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
    )
)]
async fn given_a_named_node_when_scraped_through_any_node_should_answer_for_that_node(
    harness: &mut TestHarness,
) {
    let mut nodes = Vec::with_capacity(NODES);
    for node in 0..NODES {
        nodes.push(HttpClient::login_root_no_redirect(node_url(harness, node)).await);
    }
    // Only node 1 counts these, which tells its scrape from the others.
    for _ in 0..EXTRA_REQUESTS {
        let _ = nodes[1].get_anonymous("/ping").await;
    }
    for http in &nodes {
        assert!(requests(&scrape(http, 1).await) >= EXTRA_REQUESTS);
        for other in [0, 2] {
            assert!(requests(&scrape(http, other).await) < EXTRA_REQUESTS);
        }
        let unknown = http.get(&node_metrics(NODES)).await;
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
        let anonymous = http.get_anonymous(&node_metrics(1)).await;
        assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
    }

    // The node that is scraped applies the permission rule, not the relay.
    let client = harness.tcp_root_client().await.expect("root client");
    client
        .create_user(
            READER,
            READER_PASSWORD,
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .expect("create reader");
    let reader = nodes[0].login(READER, READER_PASSWORD).await;
    for replica in 0..NODES {
        assert!(has_disk_series(&scrape(&nodes[0], replica).await));
        assert!(!has_disk_series(&scrape(&reader, replica).await));
    }

    harness.stop_node(2).expect("stop node 2");
    let started = Instant::now();
    let down = nodes[0].get(&node_metrics(2)).await;
    assert_eq!(down.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(started.elapsed() < DOWN_NODE_BUDGET);
    // The nodes that are up still answer.
    assert!(requests(&scrape(&nodes[0], 1).await) >= EXTRA_REQUESTS);
}

/// Without shared key material a node only answers for itself.
#[iggy_harness(cluster_nodes = 3, server(sharding.cpu_allocation = "0..1"))]
async fn given_no_shared_key_material_when_scraping_another_node_should_say_that_relaying_is_off(
    harness: &TestHarness,
) {
    let http = HttpClient::login_root_no_redirect(node_url(harness, 0)).await;

    assert_eq!(http.get(&node_metrics(0)).await.status(), StatusCode::OK);
    let other = http.get(&node_metrics(1)).await;

    assert_eq!(other.status(), StatusCode::SERVICE_UNAVAILABLE);
    let error: serde_json::Value = other.json().await.expect("error body");
    assert_eq!(error["code"], "relay_unavailable");
}

#[iggy_harness(cluster_nodes = 1, server(http.metrics.enabled = false))]
async fn given_metrics_off_when_scraping_a_node_should_answer_not_found(harness: &TestHarness) {
    let http = HttpClient::login_root(harness).await;

    let response = http.get(&node_metrics(0)).await;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
