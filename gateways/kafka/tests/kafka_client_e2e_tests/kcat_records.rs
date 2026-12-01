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

/// As [`bridged_stack`], with SASL on, so every client has to authenticate before the bridge
/// serves it.
async fn sasl_bridged_stack() -> Option<(TestServer, SocketAddr)> {
    let server = ready_server()?;
    let gateway = start_gateway(&server, &[(TOPIC, 1)], true, GatewayConfig::default()).await;
    // Held for the test's lifetime: dropping the sender shuts the gateway down mid-exchange.
    std::mem::forget(gateway.shutdown);
    Some((server, gateway.addr))
}

/// The kcat properties that authenticate as `username` with SASL/PLAIN.
fn sasl_plain_args(username: &str, password: &str) -> Vec<String> {
    [
        "security.protocol=SASL_PLAINTEXT".to_string(),
        "sasl.mechanisms=PLAIN".to_string(),
        format!("sasl.username={username}"),
        format!("sasl.password={password}"),
    ]
    .into_iter()
    .flat_map(|property| ["-X".to_string(), property])
    .collect()
}

/// Reads partition 0 of `TOPIC` from the beginning to the high watermark with kcat's consumer,
/// with `auth` prepended to kcat's arguments. One `record <offset> <key>=<value> <headers>` line
/// per record.
fn kcat_consume(gateway: SocketAddr, auth: &[String]) -> ClientRun {
    let bootstrap = gateway.to_string();
    let mut args: Vec<&str> = vec!["-b", &bootstrap];
    args.extend(auth.iter().map(String::as_str));
    // `-e` stops at the end of the partition, which kcat takes from the high watermark that Fetch
    // sends. A wrong watermark stops it early or holds it until the container timeout.
    args.extend([
        "-C",
        "-t",
        TOPIC,
        "-p",
        "0",
        "-o",
        "beginning",
        "-e",
        "-f",
        "record %o %k=%s %h\n",
    ]);
    run_client(KCAT_IMAGE, &args, &[])
}

/// Asserts `output` holds exactly `records`, in order from offset 0, and that kcat stopped at the
/// high watermark after them.
fn assert_read_in_order(output: &str, records: &[(&str, &str)]) {
    let read: Vec<&str> = output
        .lines()
        .filter(|line| line.starts_with("record "))
        .collect();
    let expected: Vec<String> = records
        .iter()
        .enumerate()
        .map(|(offset, (key, value))| format!("record {offset} {key}={value} trace=e2e"))
        .collect();
    assert_eq!(
        read, expected,
        "librdkafka must read every record in order, with its key and header, got: {output}"
    );
    assert!(
        output.contains(&format!(
            "Reached end of topic {TOPIC} [0] at offset {}",
            records.len()
        )),
        "kcat must stop at the high watermark, got: {output}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_records_produced_by_kcat_when_kcat_consumes_should_read_them_back_in_order() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    produce_with_kcat(gateway, &RECORDS);
    let output = kcat_consume(gateway, &[]).expect_ran("kcat consume");
    assert_read_in_order(&output, &RECORDS);
}

/// #4340: SASL and the bridge together. Every other SASL test stops at Metadata on a gateway with
/// no bridge, and every produce and consume test runs with SASL off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_sasl_and_the_bridge_when_kcat_produces_and_consumes_should_read_back_in_order() {
    let Some((_server, gateway)) = sasl_bridged_stack().await else {
        return;
    };
    let auth = sasl_plain_args(ROOT_USER, ROOT_PASSWORD);
    kcat_produce(gateway, TOPIC, 0, &RECORDS, &auth).expect_ran("kcat produce over SASL");
    let output = kcat_consume(gateway, &auth).expect_ran("kcat consume over SASL");
    assert_read_in_order(&output, &RECORDS);
}

/// The other half of the same path: a client the gateway refuses must not reach the bridge. kcat
/// exits non-zero here by design, so only its output and what the partition holds are asserted.
///
/// What the partition holds is read from Iggy, not through the gateway. Every container shares
/// the host's address, so the rejected logins put that address in the gateway's failed-login
/// delay, and a SASL read-back right after could be refused for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_sasl_and_the_bridge_when_a_rejected_client_produces_should_write_nothing() {
    let Some((server, gateway)) = sasl_bridged_stack().await else {
        return;
    };
    let auth = sasl_plain_args(ROOT_USER, ROOT_PASSWORD);
    kcat_produce(gateway, TOPIC, 0, &RECORDS, &auth).expect_ran("kcat produce over SASL");

    let rejected = kcat_produce(
        gateway,
        TOPIC,
        0,
        &[("k4", "delta")],
        &sasl_plain_args(ROOT_USER, "definitely-not-the-password"),
    )
    .text();
    assert!(
        rejected.contains("Authentication failed"),
        "a rejected credential must reach the producer as an auth failure, got: {rejected}"
    );
    // A client that never authenticates is cut off before Produce; the read-back below is what
    // proves its record never landed.
    kcat_produce(gateway, TOPIC, 0, &[("k5", "epsilon")], &[]);

    let watermark = root_bridge(&server)
        .await
        .high_watermark(TOPIC, 0)
        .await
        .expect("read the partition's high watermark");
    assert_eq!(
        watermark,
        i64::try_from(RECORDS.len()).expect("record count fits i64"),
        "only the authenticated producer's records may land"
    );
}
