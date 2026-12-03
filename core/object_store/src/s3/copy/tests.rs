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

use chrono::TimeZone;

use super::*;
use crate::error::ErrorClass;
use crate::http::test_endpoints::{Answer, Recorded, Recorder};
use crate::s3::sigv4::Credentials;
use crate::s3::{S3Config, UrlStyle, encode_crc32c};

/// Whether an error is the one that a case expects.
type Expected = fn(&ObjectStoreError) -> bool;

/// What a fake store answers to the request of a case.
type Answers = fn(&Recorded) -> Answer;

const TO: &str = "dc-b/peers/dc-a/00000000000000000009.log";
const FROM: &str = "dc-a/x y+z.log";

fn store(endpoint: &str, region: &str, bucket: &str, url_style: UrlStyle) -> S3Store {
    let _ = rustls::crypto::ring::default_provider().install_default();
    S3Store::new(S3Config {
        endpoint: endpoint.to_owned(),
        region: region.to_owned(),
        bucket: bucket.to_owned(),
        url_style,
        credentials: Credentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_owned(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned(),
            session_token: Some("session-token".to_owned()),
        }
        .into(),
    })
    .unwrap()
}

fn local(endpoint: &str) -> S3Store {
    store(endpoint, "us-east-1", "dc-b", UrlStyle::Path)
}

fn source(endpoint: &str) -> CopySource {
    CopySource::S3 {
        endpoint: endpoint.to_owned(),
        bucket: "dc-a".to_owned(),
    }
}

fn run<T>(call: impl std::future::Future<Output = T>) -> T {
    crate::contract::shard_runtime().block_on(call)
}

fn copied(_: &Recorded) -> Answer {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><LastModified>\
         2026-12-03T16:01:29Z</LastModified><ETag>&quot;8a89&quot;</ETag><ChecksumCRC32C>{}\
         </ChecksumCRC32C><ChecksumType>FULL_OBJECT</ChecksumType></CopyObjectResult>",
        encode_crc32c(0xdead_beef)
    );
    (200, Vec::new(), body.into_bytes())
}

fn error_answer(status: u16, code: &str) -> Answer {
    let body = format!("<Error><Code>{code}</Code><Message>m</Message></Error>");
    (status, Vec::new(), body.into_bytes())
}

/// The signature was computed apart from this crate, with Python's
/// `hashlib` and `hmac`, over the canonical request of AWS's `SigV4`.
#[test]
fn given_a_copy_when_signing_should_cover_the_encoded_source_and_the_checksum_algorithm() {
    let store = store(
        "https://s3.eu-central-1.amazonaws.com",
        "eu-central-1",
        "iggy-dc-b",
        UrlStyle::VirtualHosted,
    );
    let credentials = store.credentials.current().unwrap();
    let time = Utc.with_ymd_and_hms(2013, 5, 24, 0, 0, 0).unwrap();

    let signed = store.sign(
        store.copy_request("iggy-dc-a", FROM, TO),
        &credentials,
        time,
    );

    assert_eq!(signed.method, Method::PUT);
    assert_eq!(
        signed.url,
        format!("https://iggy-dc-b.s3.eu-central-1.amazonaws.com/{TO}")
    );
    let header = |name: &str| {
        signed
            .headers
            .iter()
            .find(|(header, _)| header == name)
            .map(|(_, value)| value.as_str())
    };
    assert_eq!(
        header("x-amz-copy-source"),
        Some("/iggy-dc-a/dc-a/x%20y%2Bz.log")
    );
    assert_eq!(header("x-amz-checksum-algorithm"), Some("CRC32C"));
    assert_eq!(
        signed.authorization,
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/eu-central-1/s3/aws4_request, \
         SignedHeaders=host;x-amz-checksum-algorithm;x-amz-content-sha256;x-amz-copy-source;\
         x-amz-date;x-amz-security-token, \
         Signature=17e82af888a7c9c46e913c0e72d32e284e3441d7fa99edb14edd0c249a9aed8a"
    );
}

#[test]
fn given_a_copy_when_the_store_copies_should_send_one_put_and_read_the_crc32c_of_the_result() {
    let fake = Recorder::start(copied);
    let store = local(&fake.endpoint);

    let result = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12));

    assert_eq!(
        result.unwrap(),
        CopiedObject {
            crc32c: Some(0xdead_beef)
        }
    );
    let [request] = fake.requests().try_into().unwrap();
    assert_eq!(request.method, "PUT");
    assert_eq!(request.target, format!("/dc-b/{TO}"));
    assert_eq!(
        request.headers["x-amz-copy-source"],
        "/dc-a/dc-a/x%20y%2Bz.log"
    );
    assert_eq!(request.headers["x-amz-checksum-algorithm"], "CRC32C");
    assert_eq!(request.headers["content-length"], "0");
    assert_eq!(request.body, Vec::<u8>::new());
}

#[test]
fn given_a_result_without_a_crc32c_when_copying_should_take_it_from_a_head_of_the_copy() {
    let fake = Recorder::start(|request| {
        if request.method == "HEAD" {
            return (
                200,
                vec![
                    ("etag", "\"8a89\"".to_owned()),
                    ("last-modified", "Thu, 03 Dec 2026 16:01:29 GMT".to_owned()),
                    ("x-amz-checksum-crc32c", encode_crc32c(7)),
                ],
                Vec::new(),
            );
        }
        (
            200,
            Vec::new(),
            b"<CopyObjectResult><ETag>\"8a89\"</ETag></CopyObjectResult>".to_vec(),
        )
    });
    let store = local(&fake.endpoint);

    let result = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12));

    assert_eq!(result.unwrap(), CopiedObject { crc32c: Some(7) });
    let methods: Vec<String> = fake
        .requests()
        .into_iter()
        .map(|request| request.method)
        .collect();
    assert_eq!(methods, ["PUT", "HEAD"]);
}

/// A refusal that no retry changes is permanent, so the caller copies
/// another way, and an outage stays transient.
#[test]
fn given_answers_to_a_copy_when_classifying_should_tell_a_refusal_from_an_outage() {
    let cases: [(Answers, Expected); 9] = [
        (
            |_| error_answer(403, "AccessDenied"),
            |error| matches!(error, ObjectStoreError::Auth(_)),
        ),
        (
            |_| error_answer(501, "NotImplemented"),
            |error| matches!(error, ObjectStoreError::Unsupported(_)),
        ),
        (
            |_| error_answer(400, "NotImplemented"),
            |error| matches!(error, ObjectStoreError::Unsupported(_)),
        ),
        (
            |_| error_answer(500, "InternalError"),
            |error| matches!(error, ObjectStoreError::Unavailable(_)),
        ),
        (
            |_| error_answer(503, "SlowDown"),
            |error| matches!(error, ObjectStoreError::Throttled(_)),
        ),
        (
            |_| error_answer(404, "NoSuchKey"),
            |error| matches!(error, ObjectStoreError::NotFound { key } if key == FROM),
        ),
        (
            |_| error_answer(404, "NoSuchBucket"),
            |error| matches!(error, ObjectStoreError::BucketNotFound(name) if name == "dc-a or dc-b"),
        ),
        (
            |_| error_answer(200, "AccessDenied"),
            |error| matches!(error, ObjectStoreError::Auth(_)),
        ),
        (
            |_| {
                let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\n   \
                            <Error><Code>InternalError</Code></Error>";
                (200, Vec::new(), body.as_bytes().to_vec())
            },
            |error| matches!(error, ObjectStoreError::Unavailable(_)),
        ),
    ];
    for (answer, expected) in cases {
        let fake = Recorder::start(answer);
        let store = local(&fake.endpoint);

        let error = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12)).unwrap_err();

        assert!(expected(&error), "{error:?}");
    }
}

#[test]
fn given_a_200_without_a_result_when_copying_should_fail_as_an_outage() {
    let fake = Recorder::start(|_| (200, Vec::new(), b"<html>bad gateway</html>".to_vec()));
    let store = local(&fake.endpoint);

    let error = run(store.copy_from(&source(&fake.endpoint), FROM, TO, 12)).unwrap_err();

    assert!(
        matches!(error, ObjectStoreError::Unavailable(_)),
        "{error:?}"
    );
    assert_eq!(error.class(), ErrorClass::Transient);
}

#[test]
fn given_a_copy_the_store_cannot_make_when_copying_should_refuse_it_before_any_request() {
    let fake = Recorder::start(copied);
    let store = local(&fake.endpoint);
    let gcs = CopySource::Gcs {
        endpoint: fake.endpoint.clone(),
        bucket: "dc-a".to_owned(),
    };

    let cases = [
        (source(&fake.endpoint), MAX_COPY_LEN + 1),
        (source("http://127.0.0.1:1"), 12),
        (source("not a url"), 12),
        (gcs, 12),
    ];
    for (source, size) in cases {
        let error = run(store.copy_from(&source, FROM, TO, size)).unwrap_err();
        assert!(
            matches!(error, ObjectStoreError::Unsupported(_)),
            "{source:?}: {error:?}"
        );
    }
    assert!(fake.requests().is_empty());
}

#[test]
fn given_endpoints_of_aws_when_asking_whether_a_store_reaches_them_should_take_any_region() {
    let aws = store(
        "https://s3.eu-central-1.amazonaws.com",
        "eu-central-1",
        "dc-b",
        UrlStyle::VirtualHosted,
    );
    let minio = local("http://minio.local:9000");

    assert!(aws.reaches("https://s3.us-east-1.amazonaws.com"));
    assert!(!aws.reaches("http://minio.local:9000"));
    assert!(minio.reaches("http://minio.local:9000"));
    assert!(!minio.reaches("http://minio.local:9001"));
    assert!(!minio.reaches("https://s3.us-east-1.amazonaws.com"));
}
