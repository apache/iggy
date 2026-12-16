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
use crate::http::test_endpoints::{Answer, Recorded, Recorder, run};
use crate::layout::KeyLayout;
use crate::store::{ObjectStore, PutOptions};

const TO: &str = "dc-b/peers/dc-a/00000000000000000000-00000000000000000019.log";
/// The bytes of each source.
const SOURCE: &[u8] = b"source";

fn store(endpoint: &str) -> GcsStore {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    GcsStore::new(GcsConfig {
        endpoint: endpoint.to_owned(),
        bucket: "dc-b".to_owned(),
        auth: GcsAuth::Anonymous,
    })
    .unwrap()
}

fn sources(count: usize) -> Vec<ComposeSource> {
    (0..count)
        .map(|at| ComposeSource {
            key: format!("dc-b/peers/dc-a/{at:020}.log"),
            size: SOURCE.len() as u64,
            crc32c: crc32c::crc32c(SOURCE),
        })
        .collect()
}

/// One upload in parts that joins `sources` into [`TO`], which hold
/// [`SOURCE`] back to back.
async fn join(store: &GcsStore, sources: &[ComposeSource]) -> Result<(), ObjectStoreError> {
    let joined = SOURCE.repeat(sources.len());
    let options = PutOptions {
        crc32c: Some(crc32c::crc32c(&joined)),
        ..PutOptions::default()
    };
    let layout = KeyLayout::new("dc-b").unwrap();
    let upload = store.begin_parts(TO, &options, &layout).await?;
    let mut parts = Vec::new();
    for (number, part) in (1..).zip(store.compose_parts(sources)?) {
        parts.push(store.copy_part(&upload, number, part).await?);
    }
    store
        .complete_parts(&upload, &parts, &options, joined.len() as u64)
        .await
}

/// The name of the object that `request` composes.
fn composes_into(request: &Recorded) -> String {
    let encoded = request
        .target
        .strip_prefix("/storage/v1/b/dc-b/o/")
        .and_then(|rest| rest.strip_suffix("/compose"))
        .unwrap();
    percent_encoding::percent_decode_str(encoded)
        .decode_utf8()
        .unwrap()
        .into_owned()
}

fn source_objects(request: &Recorded) -> serde_json::Value {
    let mut body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    body["sourceObjects"].take()
}

fn object(name: &str, generation: u64, size: usize, crc32c: u32) -> Answer {
    let body = serde_json::json!({
        "name": name,
        "size": size.to_string(),
        "generation": generation.to_string(),
        "timeCreated": "2026-12-15T10:00:00Z",
        "crc32c": encode_crc32c(crc32c),
    });
    (200, Vec::new(), body.to_string().into_bytes())
}

/// The store composes two sources into generation 7, and that into
/// generation 8 of [`TO`].
fn composed(request: &Recorded) -> Answer {
    let name = composes_into(request);
    let generation = if name == TO { 8 } else { 7 };
    let joined = SOURCE.repeat(2);
    object(&name, generation, joined.len(), crc32c::crc32c(&joined))
}

fn error_answer(status: u16, reason: &str) -> Answer {
    let body = serde_json::json!({
        "error": { "code": status, "message": "m", "errors": [{ "reason": reason }] },
    });
    (status, Vec::new(), body.to_string().into_bytes())
}

/// The emulator of these tests is no endpoint of Google, which an overwrite
/// does not need: it has no condition that could be ignored.
#[test]
fn given_sources_of_the_bucket_when_composing_should_publish_the_generation_it_checked_under_a_temporary_key()
 {
    let fake = Recorder::start(composed);
    let store = store(&fake.endpoint);

    run(join(&store, &sources(2))).unwrap();

    let [into_temporary, into_object] = fake.requests().try_into().unwrap();
    assert_eq!(into_temporary.method, "POST");
    let temporary = composes_into(&into_temporary);
    let (_, number) = KeyLayout::new("dc-b")
        .unwrap()
        .parse_upload_part_key(&temporary)
        .expect("a key that the sweep of abandoned uploads takes");
    assert_eq!(number, 1);
    assert_eq!(
        source_objects(&into_temporary),
        serde_json::json!([
            { "name": "dc-b/peers/dc-a/00000000000000000000.log" },
            { "name": "dc-b/peers/dc-a/00000000000000000001.log" },
        ])
    );
    assert_eq!(composes_into(&into_object), TO, "no condition: it replaces");
    assert_eq!(
        source_objects(&into_object),
        serde_json::json!([{ "name": temporary, "generation": "7" }])
    );
}

/// A source can be damaged after the copy manifest listed it, and another
/// primary can have published the object since.
#[test]
fn given_a_composite_of_another_crc32c_or_size_when_composing_should_never_touch_the_object() {
    let answers: [fn(&Recorded) -> Answer; 2] = [
        |request| object(&composes_into(request), 7, 12, 99),
        |request| {
            let crc32c = crc32c::crc32c(&SOURCE.repeat(2));
            object(&composes_into(request), 7, 13, crc32c)
        },
    ];
    for answer in answers {
        let fake = Recorder::start(answer);
        let store = store(&fake.endpoint);

        let refused = run(join(&store, &sources(2)));

        assert!(
            matches!(refused, Err(ObjectStoreError::ChecksumMismatch { ref key }) if key == TO),
            "{refused:?}"
        );
        let [only] = fake.requests().try_into().unwrap();
        assert_ne!(composes_into(&only), TO);
    }
}

/// The manifest of another primary may name the key already, so only a read
/// that shows other bytes in the generation of this upload lets it go.
#[test]
fn given_a_publish_that_reports_no_crc32c_when_composing_should_delete_only_what_it_read() {
    /// The publish of generation 8, and `live` to a read of the object.
    fn answer(request: &Recorded, live: fn() -> Answer) -> Answer {
        match request.method.as_str() {
            "GET" => live(),
            "POST" if composes_into(request) == TO => {
                let body = serde_json::json!({
                    "name": TO,
                    "size": (SOURCE.len() * 2).to_string(),
                    "generation": "8",
                    "timeCreated": "2026-12-15T10:00:00Z",
                });
                (200, Vec::new(), body.to_string().into_bytes())
            }
            "POST" => composed(request),
            _ => (204, Vec::new(), Vec::new()),
        }
    }
    fn live(generation: u64, crc32c: u32) -> Answer {
        object(TO, generation, SOURCE.len() * 2, crc32c)
    }
    type Expected = fn(&Result<(), ObjectStoreError>) -> bool;
    type Case = (fn(&Recorded) -> Answer, Expected, usize);
    fn joined() -> u32 {
        crc32c::crc32c(&SOURCE.repeat(2))
    }
    let cases: [Case; 4] = [
        (
            |request| answer(request, || live(8, joined())),
            Result::is_ok,
            0,
        ),
        (
            |request| answer(request, || live(9, 99)),
            |ended| matches!(ended, Err(ObjectStoreError::Unavailable(_))),
            0,
        ),
        (
            |request| answer(request, || error_answer(503, "backendError")),
            |ended| matches!(ended, Err(ObjectStoreError::Throttled(_))),
            0,
        ),
        (
            |request| answer(request, || live(8, 99)),
            |ended| matches!(ended, Err(ObjectStoreError::ChecksumMismatch { .. })),
            1,
        ),
    ];
    for (answer, expected, deleted) in cases {
        let fake = Recorder::start(answer);
        let store = store(&fake.endpoint);

        let ended = run(join(&store, &sources(2)));

        assert!(expected(&ended), "{ended:?}");
        let deletes: Vec<String> = fake
            .requests()
            .into_iter()
            .filter(|request| request.method == "DELETE")
            .map(|request| request.target)
            .collect();
        assert_eq!(deletes.len(), deleted, "{deletes:?}");
        assert!(
            deletes
                .iter()
                .all(|target| target.ends_with("generation=8"))
        );
    }
}

#[test]
fn given_sources_whose_sizes_overflow_when_composing_should_send_nothing() {
    let fake = Recorder::start(composed);
    let store = store(&fake.endpoint);
    let mut wrapping = sources(2);
    (wrapping[0].size, wrapping[1].size) = (u64::MAX, 1);

    let refused = run(join(&store, &wrapping));

    assert!(
        matches!(refused, Err(ObjectStoreError::InvalidRequest(_))),
        "{refused:?}"
    );
    assert_eq!(fake.requests().len(), 0);
}

#[test]
fn given_more_sources_than_one_compose_takes_when_composing_should_refuse() {
    let store = store("http://localhost:4443");
    let most = sources(MAX_COMPOSE_SOURCES as usize);
    let more = sources(most.len() + 1);

    assert_eq!(store.compose_parts(&most).unwrap(), [&most[..]]);
    for refused in [&more[..], &[]] {
        assert!(matches!(
            store.compose_parts(refused),
            Err(ObjectStoreError::Unsupported(_))
        ));
    }
}

/// Another primary can have published the merged object meanwhile, so the
/// error must not say that it is missing.
#[test]
fn given_a_source_that_is_gone_when_composing_should_name_it() {
    let names_it: fn(&Recorded) -> Answer = |_| {
        let gone = &sources(2)[1].key;
        let message = format!("Object dc-b/{gone} (generation: 0) not found.");
        let body = serde_json::json!({
            "error": { "message": message, "errors": [{ "reason": "notFound" }] },
        });
        (404, Vec::new(), body.to_string().into_bytes())
    };
    let cases = [
        (names_it, sources(2)[1].key.clone()),
        (
            |_| error_answer(404, "notFound"),
            format!("a source of {TO}"),
        ),
    ];
    for (answer, named) in cases {
        let fake = Recorder::start(answer);
        let store = store(&fake.endpoint);

        let refused = run(join(&store, &sources(2)));

        assert!(
            matches!(refused, Err(ObjectStoreError::NotFound { ref key }) if *key == named),
            "{refused:?}"
        );
    }
}

/// The copy pass then takes the bytes from the peer, where a transient error
/// would have it compose again and again.
#[test]
fn given_a_store_that_does_not_implement_the_compose_when_composing_should_be_unsupported() {
    let answers: [fn(&Recorded) -> Answer; 2] = [
        |_| error_answer(501, ""),
        |_| error_answer(400, "notImplemented"),
    ];
    for answer in answers {
        let fake = Recorder::start(answer);
        let store = store(&fake.endpoint);

        let refused = run(join(&store, &sources(2)));

        assert!(
            matches!(refused, Err(ObjectStoreError::Unsupported(_))),
            "{refused:?}"
        );
        assert_eq!(fake.requests().len(), 1);
    }
}

/// The generation in such an answer is one of the other object, so neither a
/// publish nor a delete may name it.
#[test]
fn given_an_answer_about_another_object_when_composing_should_be_malformed_and_send_no_more() {
    let answers: [fn(&Recorded) -> Answer; 2] = [
        |_| object("dc-b/other", 7, 12, 99),
        |request| {
            if composes_into(request) == TO {
                object("dc-b/other", 8, 12, 99)
            } else {
                composed(request)
            }
        },
    ];
    for (answer, sent) in answers.into_iter().zip([1, 2]) {
        let fake = Recorder::start(answer);
        let store = store(&fake.endpoint);

        let refused = run(join(&store, &sources(2)));

        assert!(
            matches!(refused, Err(ObjectStoreError::Malformed(_))),
            "{refused:?}"
        );
        assert_eq!(fake.requests().len(), sent);
    }
}
