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
use crate::http::test_endpoints::{Answer, Recorded, Recorder};
use crate::s3::sigv4::Credentials;
use crate::s3::{S3Config, UrlStyle, encode_crc32c};

const TO: &str = "dc-b/peers/dc-a/00000000000000000000-00000000000000000019.log";
const UPLOAD: &str = "upload-1";
const CRC32C: u32 = 0xdead_beef;
const MIB: u64 = 1024 * 1024;

fn store(endpoint: &str) -> S3Store {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    S3Store::new(S3Config {
        endpoint: endpoint.to_owned(),
        region: "us-east-1".to_owned(),
        bucket: "dc-b".to_owned(),
        url_style: UrlStyle::Path,
        credentials: Credentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_owned(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned(),
            session_token: None,
        }
        .into(),
    })
    .unwrap()
}

fn run<T>(call: impl std::future::Future<Output = T>) -> T {
    crate::contract::shard_runtime().block_on(call)
}

/// Sources of `sizes`, whose CRC32C is their number from 1.
fn sources(sizes: &[u64]) -> Vec<ComposeSource> {
    (1..)
        .zip(sizes)
        .map(|(number, size)| ComposeSource {
            key: format!("dc-b/peers/dc-a/{number:020}.log"),
            size: *size,
            crc32c: number,
        })
        .collect()
}

fn len(sources: &[ComposeSource]) -> u64 {
    sources.iter().map(|source| source.size).sum()
}

/// A store that creates the upload, copies every part with the CRC32C of
/// the source of its number, and completes it.
fn composes(request: &Recorded) -> Answer {
    if request.method == "POST" && request.target.ends_with("?uploads=") {
        let body = format!(
            "<InitiateMultipartUploadResult><Bucket>dc-b</Bucket><Key>{TO}</Key>\
             <UploadId>{UPLOAD}</UploadId></InitiateMultipartUploadResult>"
        );
        return (200, Vec::new(), body.into_bytes());
    }
    if request.method == "PUT" {
        let number: u32 = part_number(request);
        return copied_part(number, number);
    }
    if request.method == "POST" {
        let body = "<CompleteMultipartUploadResult><ETag>\"x-2\"</ETag>\
                    </CompleteMultipartUploadResult>";
        return (200, Vec::new(), body.as_bytes().to_vec());
    }
    (204, Vec::new(), Vec::new())
}

fn part_number(request: &Recorded) -> u32 {
    request
        .target
        .split(['?', '&'])
        .find_map(|pair| pair.strip_prefix("partNumber="))
        .and_then(|number| number.parse().ok())
        .unwrap()
}

fn copied_part(number: u32, crc32c: u32) -> Answer {
    let body = format!(
        "<CopyPartResult><LastModified>2026-12-15T10:00:00Z</LastModified>\
         <ETag>&quot;e{number}&quot;</ETag><ChecksumCRC32C>{}</ChecksumCRC32C></CopyPartResult>",
        encode_crc32c(crc32c)
    );
    (200, Vec::new(), body.into_bytes())
}

fn error_answer(status: u16, code: &str) -> Answer {
    let body = format!("<Error><Code>{code}</Code><Message>m</Message></Error>");
    (status, Vec::new(), body.into_bytes())
}

fn aborted(requests: &[Recorded]) -> bool {
    requests.last().is_some_and(|last| {
        last.method == "DELETE" && last.target.ends_with(&format!("?uploadId={UPLOAD}"))
    })
}

#[test]
fn given_sources_of_the_bucket_when_composing_should_copy_each_as_a_part_and_complete_with_the_size_and_crc32c()
 {
    let fake = Recorder::start(composes);
    let store = store(&fake.endpoint);
    let sources = sources(&[6 * MIB, 5 * MIB, MIB]);

    run(store.compose(&sources, TO, len(&sources), CRC32C)).unwrap();

    let requests = fake.requests();
    assert_eq!(requests.len(), 5, "{requests:?}");
    assert_eq!(requests[0].headers["x-amz-checksum-type"], "FULL_OBJECT");
    let mut copies: Vec<(u32, &str)> = requests[1..4]
        .iter()
        .map(|request| {
            assert_eq!(request.method, "PUT");
            assert!(request.target.contains(&format!("uploadId={UPLOAD}")));
            (
                part_number(request),
                request.headers["x-amz-copy-source"].as_str(),
            )
        })
        .collect();
    copies.sort_unstable();
    assert_eq!(
        copies,
        [
            (1, "/dc-b/dc-b/peers/dc-a/00000000000000000001.log"),
            (2, "/dc-b/dc-b/peers/dc-a/00000000000000000002.log"),
            (3, "/dc-b/dc-b/peers/dc-a/00000000000000000003.log"),
        ]
    );
    let completion = &requests[4];
    assert_eq!(completion.method, "POST");
    assert_eq!(
        completion.headers["x-amz-checksum-crc32c"],
        encode_crc32c(CRC32C)
    );
    assert_eq!(
        completion.headers["x-amz-mp-object-size"],
        (12 * MIB).to_string()
    );
    let body = String::from_utf8(completion.body.clone()).unwrap();
    for number in 1..=3 {
        assert!(
            body.contains(&format!(
                "<PartNumber>{number}</PartNumber><ETag>\"e{number}\"</ETag><ChecksumCRC32C>{}",
                encode_crc32c(number)
            )),
            "{body}"
        );
    }
}

#[test]
fn given_a_source_below_the_part_size_that_is_not_the_last_when_composing_should_send_nothing() {
    let fake = Recorder::start(composes);
    let store = store(&fake.endpoint);

    for sizes in [&[MIB, 6 * MIB][..], &[6 * MIB, MIB, MIB], &[]] {
        let sources = sources(sizes);

        let refused = run(store.compose(&sources, TO, len(&sources), CRC32C));

        assert!(
            matches!(refused, Err(ObjectStoreError::Unsupported(_))),
            "{sizes:?}: {refused:?}"
        );
    }
    assert!(fake.requests().is_empty());
}

#[test]
fn given_a_part_of_another_crc32c_when_composing_should_abort_the_upload() {
    let fake = Recorder::start(|request| {
        if request.method == "PUT" && part_number(request) == 2 {
            return copied_part(2, 99);
        }
        composes(request)
    });
    let store = store(&fake.endpoint);
    let sources = sources(&[6 * MIB, MIB]);

    let refused = run(store.compose(&sources, TO, len(&sources), CRC32C));

    assert!(
        matches!(refused, Err(ObjectStoreError::ChecksumMismatch { ref key }) if *key == sources[1].key),
        "{refused:?}"
    );
    let requests = fake.requests();
    assert!(aborted(&requests), "{requests:?}");
    assert!(
        !requests
            .iter()
            .any(|request| { request.method == "POST" && request.target.contains("uploadId=") })
    );
}

#[test]
fn given_a_completion_that_the_store_refuses_for_its_crc32c_when_composing_should_abort_the_upload()
{
    let fake = Recorder::start(|request| {
        if request.method == "POST" && request.target.contains("uploadId=") {
            return error_answer(400, "BadDigest");
        }
        composes(request)
    });
    let store = store(&fake.endpoint);
    let sources = sources(&[6 * MIB, MIB]);

    let refused = run(store.compose(&sources, TO, len(&sources), CRC32C));

    assert!(
        matches!(refused, Err(ObjectStoreError::ChecksumMismatch { .. })),
        "{refused:?}"
    );
    assert!(aborted(&fake.requests()));
}

#[test]
fn given_a_source_that_is_gone_when_composing_should_name_it_and_abort_the_upload() {
    let fake = Recorder::start(|request| {
        if request.method == "PUT" {
            return error_answer(404, "NoSuchKey");
        }
        composes(request)
    });
    let store = store(&fake.endpoint);
    let sources = sources(&[6 * MIB, MIB]);

    let refused = run(store.compose(&sources, TO, len(&sources), CRC32C));

    assert!(
        matches!(refused, Err(ObjectStoreError::NotFound { ref key })
            if sources.iter().any(|source| source.key == *key)),
        "{refused:?}"
    );
    assert!(aborted(&fake.requests()));
}

#[test]
fn given_a_part_copy_that_fails_inside_a_200_when_composing_should_take_the_embedded_error() {
    let fake = Recorder::start(|request| {
        if request.method == "PUT" {
            return error_answer(200, "SlowDown");
        }
        composes(request)
    });
    let store = store(&fake.endpoint);
    let sources = sources(&[6 * MIB, MIB]);

    let refused = run(store.compose(&sources, TO, len(&sources), CRC32C));

    assert!(
        matches!(refused, Err(ObjectStoreError::Throttled(_))),
        "{refused:?}"
    );
    assert!(aborted(&fake.requests()));
}
