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

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::error::ErrorClass;
use crate::gcs::{GcsAuth, GcsConfig};
use crate::http::test_endpoints::{Answer, Recorded, Recorder};
use crate::store::ObjectStore;

/// Whether an error is the one that a case expects.
type Expected = fn(&ObjectStoreError) -> bool;

/// What a fake store answers to the request of a case.
type Answers = fn(&Recorded) -> Answer;

const TO: &str = "dc-b/peers/dc-a/00000000000000000009.log";
const FROM: &str = "dc-a/x y+z.log";
const ENCODED_FROM: &str = "dc-a%2Fx%20y%2Bz.log";
const ENCODED_TO: &str = "dc-b%2Fpeers%2Fdc-a%2F00000000000000000009.log";

fn store(endpoint: &str) -> GcsStore {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    GcsStore::new(GcsConfig {
        endpoint: endpoint.to_owned(),
        bucket: "dc-b".to_owned(),
        auth: GcsAuth::Anonymous,
    })
    .unwrap()
}

fn source(endpoint: &str) -> CopySource {
    CopySource::Gcs {
        endpoint: endpoint.to_owned(),
        bucket: "dc-a".to_owned(),
    }
}

fn run<T>(call: impl std::future::Future<Output = T>) -> T {
    crate::contract::shard_runtime().block_on(call)
}

fn rewrite_path() -> String {
    format!("/storage/v1/b/dc-a/o/{ENCODED_FROM}/rewriteTo/b/dc-b/o/{ENCODED_TO}")
}

fn finished(crc32c: &str) -> Vec<u8> {
    format!(
        r#"{{"kind":"storage#rewriteResponse","totalBytesRewritten":"12","objectSize":"12",
            "done":true,"resource":{{"name":"{TO}","size":"12","generation":"5",
            "timeCreated":"2026-12-03T16:01:29Z","crc32c":"{crc32c}"}}}}"#
    )
    .into_bytes()
}

fn unfinished(token: &str) -> Vec<u8> {
    format!(
        r#"{{"kind":"storage#rewriteResponse","totalBytesRewritten":"4","objectSize":"12",
            "done":false,"rewriteToken":"{token}"}}"#
    )
    .into_bytes()
}

/// Three calls: the first, then one with each token the store handed out.
fn in_three_calls(request: &Recorded) -> Answer {
    let body = if request.target.ends_with("rewriteToken=t%2B2") {
        finished(&crate::gcs::json::encode_crc32c(0xdead_beef))
    } else if request.target.ends_with("rewriteToken=t1") {
        unfinished("t+2")
    } else {
        unfinished("t1")
    };
    (200, Vec::new(), body)
}

fn error_answer(status: u16, reason: &str) -> Answer {
    let body = format!(
        r#"{{"error":{{"code":{status},"message":"m","errors":[{{"reason":"{reason}"}}]}}}}"#
    );
    (status, Vec::new(), body.into_bytes())
}

#[test]
fn given_a_rewrite_that_takes_several_calls_when_copying_should_follow_each_token_and_read_the_crc32c()
 {
    let fake = Recorder::start(in_three_calls);
    let store = store(&fake.endpoint);

    let copied = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12));

    assert_eq!(
        copied.unwrap(),
        CopiedObject {
            crc32c: Some(0xdead_beef)
        }
    );
    let targets: Vec<String> = fake
        .requests()
        .into_iter()
        .map(|request| {
            assert_eq!(request.method, "POST");
            assert_eq!(request.body, b"{}");
            request.target
        })
        .collect();
    assert_eq!(
        targets,
        [
            rewrite_path(),
            format!("{}?rewriteToken=t1", rewrite_path()),
            format!("{}?rewriteToken=t%2B2", rewrite_path()),
        ]
    );
}

#[test]
fn given_a_finished_rewrite_without_a_crc32c_when_copying_should_report_none() {
    let fake = Recorder::start(|_| {
        let body = format!(
            r#"{{"done":true,"resource":{{"name":"{TO}","size":"1","generation":"5",
                "timeCreated":"2026-12-03T16:01:29Z"}}}}"#
        );
        (200, Vec::new(), body.into_bytes())
    });
    let store = store(&fake.endpoint);

    let copied = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 1));

    assert_eq!(copied.unwrap(), CopiedObject { crc32c: None });
}

#[test]
fn given_answers_to_a_rewrite_when_classifying_should_tell_a_refusal_from_an_outage() {
    let cases: [(Answers, Expected); 7] = [
        (
            |_| error_answer(403, "forbidden"),
            |error| matches!(error, ObjectStoreError::Auth(_)),
        ),
        (
            |_| error_answer(501, "notImplemented"),
            |error| matches!(error, ObjectStoreError::Unsupported(_)),
        ),
        (
            |_| error_answer(400, "notImplemented"),
            |error| matches!(error, ObjectStoreError::Unsupported(_)),
        ),
        (
            |_| error_answer(503, "backendError"),
            |error| matches!(error, ObjectStoreError::Throttled(_)),
        ),
        (
            |_| error_answer(404, "notFound"),
            |error| matches!(error, ObjectStoreError::NotFound { key } if key == FROM),
        ),
        (
            |_| (200, Vec::new(), br#"{"done":false}"#.to_vec()),
            |error| matches!(error, ObjectStoreError::Malformed(_)),
        ),
        (
            |_| (200, Vec::new(), br#"{"done":true}"#.to_vec()),
            |error| matches!(error, ObjectStoreError::Malformed(_)),
        ),
    ];
    for (answer, expected) in cases {
        let fake = Recorder::start(answer);
        let store = store(&fake.endpoint);

        let error = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12)).unwrap_err();

        assert!(expected(&error), "{error:?}");
    }
}

/// The store names another object, or another size, than the one it was
/// asked to copy. No checksum covers an `.index`, so the answer itself must.
#[test]
fn given_a_finished_rewrite_of_another_object_or_size_when_copying_should_refuse_it() {
    let crc32c = crate::gcs::json::encode_crc32c(0xdead_beef);
    for (name, size) in [("dc-b/other.log", 12), (TO, 11), (TO, 13)] {
        let answer = json::parse_rewrite(
            format!(
                r#"{{"done":true,"resource":{{"name":"{name}","size":"{size}",
                    "generation":"5","timeCreated":"2026-12-03T16:01:29Z","crc32c":"{crc32c}"}}}}"#
            )
            .as_bytes(),
        )
        .unwrap();

        let error = finished_copy(answer, TO, 12).unwrap_err();

        assert!(
            matches!(error, ObjectStoreError::Malformed(_)),
            "{name} {size}: {error:?}"
        );
    }
    let fake = Recorder::start(|_| (200, Vec::new(), finished("AAAAAA==")));
    let store = store(&fake.endpoint);
    let error = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 13)).unwrap_err();
    assert!(matches!(error, ObjectStoreError::Malformed(_)), "{error:?}");
}

static STEP_FAILED: AtomicBool = AtomicBool::new(false);

/// The second call fails once for a moment, then takes its token again.
fn second_call_fails_once(request: &Recorded) -> Answer {
    if request.target.ends_with("rewriteToken=t1") {
        if !STEP_FAILED.swap(true, Ordering::SeqCst) {
            return error_answer(503, "backendError");
        }
        return (
            200,
            Vec::new(),
            finished(&crate::gcs::json::encode_crc32c(0xdead_beef)),
        );
    }
    (200, Vec::new(), unfinished("t1"))
}

#[test]
fn given_a_step_of_a_rewrite_that_fails_for_a_moment_when_retrying_should_resume_with_its_token() {
    let fake = Recorder::start(second_call_fails_once);
    let store = store(&fake.endpoint);
    let source = source(&fake.endpoint);

    let failed = run(store.copy_from(&source, FROM, TO, 12)).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Transient, "{failed:?}");
    let copied = run(store.copy_from(&source, FROM, TO, 12)).unwrap();

    assert_eq!(copied.crc32c, Some(0xdead_beef));
    let targets: Vec<String> = fake
        .requests()
        .into_iter()
        .map(|request| request.target)
        .collect();
    let resumed = format!("{}?rewriteToken=t1", rewrite_path());
    assert_eq!(targets, [rewrite_path(), resumed.clone(), resumed]);
    assert!(
        store.rewrites.borrow().is_empty(),
        "a finished rewrite keeps no token"
    );
}

/// A token the store refuses, such as an expired one, ends in a new rewrite.
fn kept_token_refused(request: &Recorded) -> Answer {
    if request.target.ends_with("rewriteToken=old") {
        return error_answer(400, "invalid");
    }
    (
        200,
        Vec::new(),
        finished(&crate::gcs::json::encode_crc32c(0xdead_beef)),
    )
}

#[test]
fn given_a_kept_token_the_store_refuses_when_copying_should_start_the_rewrite_over_once() {
    let fake = Recorder::start(kept_token_refused);
    let store = store(&fake.endpoint);
    store
        .rewrites
        .borrow_mut()
        .keep(&("dc-a".to_owned(), FROM.to_owned(), TO.to_owned()), "old");

    let copied = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12)).unwrap();

    assert_eq!(copied.crc32c, Some(0xdead_beef));
    let targets: Vec<String> = fake
        .requests()
        .into_iter()
        .map(|request| request.target)
        .collect();
    assert_eq!(
        targets,
        [
            format!("{}?rewriteToken=old", rewrite_path()),
            rewrite_path()
        ]
    );
    assert!(store.rewrites.borrow().is_empty());
}

#[test]
fn given_a_rewrite_that_never_finishes_when_copying_should_stop_after_its_calls_as_an_outage() {
    let fake = Recorder::start(|_| (200, Vec::new(), unfinished("again")));
    let store = store(&fake.endpoint);

    let error = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12)).unwrap_err();

    assert_eq!(error.class(), ErrorClass::Transient, "{error:?}");
    assert_eq!(fake.requests().len(), MAX_REWRITE_CALLS);
}

#[test]
fn given_a_source_the_store_cannot_reach_when_copying_should_refuse_it_before_any_request() {
    let fake = Recorder::start(in_three_calls);
    let store = store(&fake.endpoint);
    let s3 = CopySource::S3 {
        endpoint: fake.endpoint.clone(),
        bucket: "dc-a".to_owned(),
    };

    for source in [source("http://127.0.0.1:1"), s3] {
        let error = run(store.copy_from(&source, FROM, TO, 12)).unwrap_err();
        assert!(
            matches!(error, ObjectStoreError::Unsupported(_)),
            "{source:?}: {error:?}"
        );
    }
    assert!(fake.requests().is_empty());
}

#[test]
fn given_endpoints_of_google_when_asking_whether_a_store_reaches_them_should_take_any_of_them() {
    let google = store("https://storage.googleapis.com");

    assert!(google.reaches("https://storage.googleapis.com"));
    assert!(google.reaches("https://storage.europe-west3.rep.googleapis.com"));
    assert!(!google.reaches("http://localhost:4443"));
}

/// The peer retires after the first call of a rewrite that takes three.
/// The calls after it would read its bucket for a peer the node no longer
/// serves.
#[test]
fn given_a_check_that_refuses_after_the_first_call_when_rewriting_should_send_no_further_call() {
    let fake = Recorder::start(in_three_calls);
    let store = store(&fake.endpoint);
    let asked = Cell::new(0);
    let admits = || {
        asked.set(asked.get() + 1);
        if asked.get() == 1 {
            Ok(())
        } else {
            Err(ObjectStoreError::Unavailable("peer retired".to_owned()))
        }
    };

    let error =
        run(store.copy_from_admitted(&source(&fake.endpoint), FROM, TO, 12, &admits)).unwrap_err();

    assert!(
        matches!(&error, ObjectStoreError::Unavailable(reason) if reason == "peer retired"),
        "{error:?}"
    );
    assert_eq!(asked.get(), 2, "asked before each call");
    assert_eq!(fake.requests().len(), 1);
}

fn rewrite_key(index: usize) -> RewriteKey {
    (
        "dc-a".to_owned(),
        format!("{index}.log"),
        format!("{index}.copy"),
    )
}

/// Rewrites whose retries never came fill the tokens. A new one replaces
/// the token kept longest ago, not one that a rewrite still renews.
#[test]
fn given_full_tokens_when_keeping_another_should_replace_the_one_kept_longest_ago() {
    let mut tokens = RewriteTokens::default();
    for index in 0..MAX_RESUMABLE_REWRITES {
        tokens.keep(&rewrite_key(index), "abandoned");
    }
    tokens.keep(&rewrite_key(0), "renewed");

    tokens.keep(&rewrite_key(MAX_RESUMABLE_REWRITES), "new");

    assert_eq!(tokens.len(), MAX_RESUMABLE_REWRITES);
    assert_eq!(
        tokens.get(&rewrite_key(MAX_RESUMABLE_REWRITES)).as_deref(),
        Some("new")
    );
    assert_eq!(tokens.get(&rewrite_key(0)).as_deref(), Some("renewed"));
    assert_eq!(tokens.get(&rewrite_key(1)), None, "kept longest ago");
    assert_eq!(tokens.get(&rewrite_key(2)).as_deref(), Some("abandoned"));
}
