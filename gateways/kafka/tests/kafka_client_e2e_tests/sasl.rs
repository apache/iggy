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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_valid_credentials_when_a_real_client_connects_should_serve_metadata() {
    let Some((_server, gateway)) = stack().await else {
        return;
    };
    let output = kcat(gateway, ROOT_USER, ROOT_PASSWORD, "PLAIN").expect_ran("valid credentials");
    assert!(
        output.contains("Metadata for all topics"),
        "librdkafka must authenticate and receive metadata, got: {output}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_wrong_password_when_a_real_client_connects_should_report_an_auth_failure() {
    let Some((_server, gateway)) = stack().await else {
        return;
    };
    // kcat exits non-zero here by design, so only its output is asserted.
    let output = kcat(gateway, ROOT_USER, "definitely-not-the-password", "PLAIN").text();
    assert!(
        output.contains("Authentication failed"),
        "a rejected credential must reach the client as an auth failure, got: {output}"
    );
    assert!(
        !output.contains("Metadata for all topics"),
        "nothing may be served to a rejected client"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_an_unsupported_mechanism_should_name_the_supported_one_back() {
    let Some((_server, gateway)) = stack().await else {
        return;
    };
    let output = kcat(gateway, ROOT_USER, ROOT_PASSWORD, "SCRAM-SHA-256").text();
    assert!(
        output.contains("PLAIN"),
        "the refusal must name what is supported or an operator cannot act on it, got: {output}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_no_credentials_when_a_real_client_connects_should_be_refused() {
    let Some((_server, gateway)) = stack().await else {
        return;
    };
    // kcat exits non-zero here by design, so only its output is asserted, and the assertion has
    // to be a positive one: a container that never started also fails to print the metadata this
    // test forbids, which would pass over nothing. librdkafka only reports this particular
    // diagnosis after it connected and the broker then dropped it before authenticating, so it
    // stands in for the refusal itself.
    let output = run_client(KCAT_IMAGE, &["-b", &gateway.to_string(), "-L"], &[]).text();
    assert!(
        output.contains("broker might require SASL authentication"),
        "an unauthenticated client must be disconnected by the broker, got: {output}"
    );
    assert!(
        !output.contains("Metadata for all topics"),
        "an unauthenticated client must not be served, got: {output}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_the_java_client_should_authenticate_and_list_the_sasl_apis() {
    // The Java client is the one that negotiates `SaslAuthenticate` v2 and sends `ApiVersions`
    // both before and after authenticating, none of which kcat exercises identically.
    let Some((_server, gateway)) = stack().await else {
        return;
    };
    let (_dir, config) = java_client_config(ROOT_USER, ROOT_PASSWORD);
    let output = run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-broker-api-versions.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--command-config",
            "/tmp/client.properties",
        ],
        &[(
            config.to_str().expect("config path is utf-8"),
            "/tmp/client.properties",
        )],
    )
    .expect_ran("java client api-versions");
    assert!(
        output.contains("SaslHandshake(17)"),
        "the Java client must authenticate and read the advertisement, got: {output}"
    );
    assert!(
        output.contains("SaslAuthenticate(36)"),
        "both SASL keys must be advertised while the feature is on, got: {output}"
    );
}
