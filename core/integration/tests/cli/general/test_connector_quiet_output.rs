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

use integration::harness::cargo_bin_path;
use serde_json::{Value, json};
use serial_test::parallel;
use std::process::{Command, Output};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const KEY: &str = "secret";

/// Runs `iggy --quiet connector ...` against the mock runtime. No Iggy server
/// is needed because connector commands never connect to one.
fn run_quiet(server: &MockServer, args: &[&str]) -> Output {
    Command::new(cargo_bin_path("iggy").unwrap())
        .args(["--quiet", "--connectors-api-url", &server.uri()])
        .args(["--connectors-api-key", KEY])
        .arg("connector")
        .args(args)
        .output()
        .unwrap()
}

fn assert_succeeded(output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn mount(server: &MockServer, verb: &str, route: &str, response: ResponseTemplate) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(response)
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
#[parallel]
async fn should_print_config_json_when_quiet() {
    let server = MockServer::start().await;
    let config = json!({ "version": 2, "enabled": true });
    mount(
        &server,
        "GET",
        "/sinks/orders-sink/configs/active",
        ResponseTemplate::new(200).set_body_json(&config),
    )
    .await;

    let output = run_quiet(&server, &["config", "get", "sink", "orders-sink"]);

    assert_succeeded(&output);
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        config
    );
}

#[tokio::test]
#[parallel]
async fn should_print_plugin_config_when_quiet() {
    let server = MockServer::start().await;
    mount(
        &server,
        "GET",
        "/sinks/orders-sink/configs/plugin",
        ResponseTemplate::new(200).set_body_string("url = \"db\""),
    )
    .await;

    let output = run_quiet(&server, &["config", "plugin", "sink", "orders-sink"]);

    assert_succeeded(&output);
    assert_eq!(String::from_utf8_lossy(&output.stdout), "url = \"db\"\n");
}

#[tokio::test]
#[parallel]
async fn should_print_created_config_json_when_quiet() {
    let server = MockServer::start().await;
    let created = json!({ "version": 4 });
    mount(
        &server,
        "POST",
        "/sinks/orders-sink/configs",
        ResponseTemplate::new(200).set_body_json(&created),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("config.json");
    std::fs::write(&file, "{}").unwrap();

    let output = run_quiet(
        &server,
        &[
            "config",
            "create",
            "sink",
            "orders-sink",
            "--file",
            file.to_str().unwrap(),
        ],
    );

    assert_succeeded(&output);
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        created
    );
}
