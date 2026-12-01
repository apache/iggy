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

use super::*;

/// The oldest Kafka 4 release, for the one test that runs both ends of the Kafka 4 range.
const KAFKA_4_0_IMAGE: &str = "apache/kafka:4.0.2";

/// The newest Kafka 3 release, for the one test of a Kafka 3 client.
const KAFKA_3_9_IMAGE: &str = "apache/kafka:3.9.2";

/// Java clients 4.0 to 4.3 open `ApiVersions` at v4, and 4.4 clients at v5 (KIP-1242). Each finds
/// its version in the advertisement, so neither asks again at v3 (KIP-511). The oldest Kafka 4
/// client then produces and reads back in a group, as the newest one does in the other tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_4_0_and_4_4_clients_should_use_their_own_api_versions_and_serve_records() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    if image_missing(KAFKA_4_0_IMAGE) {
        return;
    }
    let bootstrap = gateway.to_string();
    for (image, usable) in [(KAFKA_4_0_IMAGE, 4), (KAFKA_IMAGE, 5)] {
        assert_usable_api_versions(image, &bootstrap, usable);
    }
    produce_and_read_back_in_a_group(KAFKA_4_0_IMAGE, &bootstrap, "kafka-4-0");
}

/// Java clients 3.0 to 3.8 open `ApiVersions` at v3, and 3.9 clients at v4, as 4.0 to 4.3 do. The
/// newest Kafka 3 client finds v4 in the advertisement, then produces and reads back in a group.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_kafka_3_9_client_should_use_api_versions_v4_and_serve_records() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    if image_missing(KAFKA_3_9_IMAGE) {
        return;
    }
    let bootstrap = gateway.to_string();
    assert_usable_api_versions(KAFKA_3_9_IMAGE, &bootstrap, 4);
    produce_and_read_back_in_a_group(KAFKA_3_9_IMAGE, &bootstrap, "kafka-3-9");
}

/// Whether to skip because `image` is not pulled. [`ready_server`] checks the images that every
/// test needs, and this one the image of a single test.
fn image_missing(image: &str) -> bool {
    !image_present(image)
        && skip(&format!(
            "client image {image} is not pulled; run `docker pull {image}`"
        ))
}

/// The Java client of `image` lists the gateway's `ApiVersions` range and uses v`usable` of it.
fn assert_usable_api_versions(image: &str, bootstrap: &str, usable: i16) {
    let versions = run_client(
        image,
        &[
            "/opt/kafka/bin/kafka-broker-api-versions.sh",
            "--bootstrap-server",
            bootstrap,
        ],
        &[],
    )
    .expect_ran("java client api-versions");
    assert!(
        versions.contains(&format!("ApiVersions(18): 0 to 5 [usable: {usable}]")),
        "{image} must use ApiVersions v{usable}, got: {versions}"
    );
}

/// Writes two records to `TOPIC` with the console producer of `image`, and reads them back with
/// its console consumer in `group`.
fn produce_and_read_back_in_a_group(image: &str, bootstrap: &str, group: &str) {
    let produce = format!(
        "printf 'k1:alpha\\nk2:beta\\n' | /opt/kafka/bin/kafka-console-producer.sh \
         --bootstrap-server {bootstrap} --topic {TOPIC} --property parse.key=true \
         --property key.separator=: --producer-property max.block.ms=20000"
    );
    let produced =
        run_client(image, &["sh", "-c", &produce], &[]).expect_ran("java console producer");
    assert!(
        !produced.contains("ERROR"),
        "the producer of {image} must send, got: {produced}"
    );
    let consumed = run_client(
        image,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            bootstrap,
            "--topic",
            TOPIC,
            "--group",
            group,
            "--from-beginning",
            "--max-messages",
            "2",
            "--timeout-ms",
            "20000",
            "--property",
            "print.key=true",
        ],
        &[],
    )
    .expect_ran("java console consumer in a group");
    assert!(
        consumed.contains("k1\talpha") && consumed.contains("k2\tbeta"),
        "the consumer of {image} must read both records, got: {consumed}"
    );
}
