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

#![expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]

use super::*;
use crate::gcs::json::encode_crc32c;
use crate::gcs::{GcsAuth, GcsConfig};
use crate::http::test_endpoints::{Answer, Recorded, Recorder};
use crate::store::ObjectStore;

const TO: &str = "dc-b/peers/dc-a/00000000000000000000-00000000000000000019.log";
const ENCODED_TO: &str = "dc-b%2Fpeers%2Fdc-a%2F00000000000000000000-00000000000000000019.log";
const LEN: u64 = 12;
const CRC32C: u32 = 0xdead_beef;

fn store(endpoint: &str) -> GcsStore {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    GcsStore::new(GcsConfig {
        endpoint: endpoint.to_owned(),
        bucket: "dc-b".to_owned(),
        auth: GcsAuth::Anonymous,
    })
    .unwrap()
}

fn run<T>(call: impl std::future::Future<Output = T>) -> T {
    crate::contract::shard_runtime().block_on(call)
}

fn sources(count: usize) -> Vec<ComposeSource> {
    (0..count)
        .map(|at| ComposeSource {
            key: format!("dc-b/peers/dc-a/{at:020}.log"),
            size: 6,
            crc32c: u32::try_from(at).unwrap(),
        })
        .collect()
}

fn composed(size: u64, crc32c: u32) -> Answer {
    let body = format!(
        r#"{{"name":"{TO}","size":"{size}","generation":"7",
            "timeCreated":"2026-12-15T10:00:00Z","crc32c":"{}"}}"#,
        encode_crc32c(crc32c)
    );
    (200, Vec::new(), body.into_bytes())
}

fn compose_path() -> String {
    format!("/storage/v1/b/dc-b/o/{ENCODED_TO}/compose")
}

#[test]
fn given_sources_of_the_bucket_when_composing_should_join_them_in_order_at_their_current_generation()
 {
    let fake = Recorder::start(|_| composed(LEN, CRC32C));
    let store = store(&fake.endpoint);

    run(store.compose(&sources(2), TO, LEN, CRC32C)).unwrap();

    let requests = fake.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].method, "POST");
    assert_eq!(
        requests[0].target,
        compose_path(),
        "no condition: it replaces"
    );
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body["sourceObjects"],
        serde_json::json!([
            { "name": "dc-b/peers/dc-a/00000000000000000000.log" },
            { "name": "dc-b/peers/dc-a/00000000000000000001.log" },
        ])
    );
}

/// A compose checks nothing itself, so a composite of other bytes is
/// deleted at the generation the store reported.
#[test]
fn given_a_composite_of_another_crc32c_or_size_when_composing_should_delete_it_and_fail() {
    // Two sources come back with another size, one with another CRC32C.
    fn answers(request: &Recorded) -> Answer {
        if request.method == "DELETE" {
            return (204, Vec::new(), Vec::new());
        }
        if request.body.windows(5).any(|window| window == b"00001") {
            composed(LEN + 1, CRC32C)
        } else {
            composed(LEN, CRC32C ^ 1)
        }
    }
    for count in [1, 2] {
        let fake = Recorder::start(answers);
        let store = store(&fake.endpoint);

        let refused = run(store.compose(&sources(count), TO, LEN, CRC32C));

        assert!(
            matches!(refused, Err(ObjectStoreError::ChecksumMismatch { ref key }) if key == TO),
            "{refused:?}"
        );
        let requests = fake.requests();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert_eq!(requests[1].method, "DELETE");
        assert_eq!(
            requests[1].target,
            format!("/storage/v1/b/dc-b/o/{ENCODED_TO}?generation=7")
        );
    }
}

#[test]
fn given_more_sources_than_one_compose_takes_when_composing_should_send_nothing() {
    let fake = Recorder::start(|_| composed(LEN, CRC32C));
    let store = store(&fake.endpoint);

    let refused = run(store.compose(&sources(MAX_COMPOSE_SOURCES as usize + 1), TO, LEN, CRC32C));

    assert!(
        matches!(refused, Err(ObjectStoreError::Unsupported(_))),
        "{refused:?}"
    );
    assert!(fake.requests().is_empty());
}

#[test]
fn given_a_source_that_is_gone_when_composing_should_find_nothing() {
    let fake = Recorder::start(|_| {
        let body = br#"{"error":{"code":404,"message":"m","errors":[{"reason":"notFound"}]}}"#;
        (404, Vec::new(), body.to_vec())
    });
    let store = store(&fake.endpoint);

    let refused = run(store.compose(&sources(2), TO, LEN, CRC32C));

    assert!(
        matches!(refused, Err(ObjectStoreError::NotFound { .. })),
        "{refused:?}"
    );
}
