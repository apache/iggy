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

/// The topic the producer writes while one of two gateways stops.
const FAILOVER_TOPIC: &str = "failover";

/// The topic of the consumer group that moves to another gateway.
const GROUP_FAILOVER_TOPIC: &str = "group-failover";

/// Records of each batch that the moving group reads.
const GROUP_FAILOVER_BATCH: usize = 100;

/// Records the producer writes there, at [`FAILOVER_RATE`] a second.
const FAILOVER_RECORDS: u32 = 600;

const FAILOVER_RATE: u32 = 60;

/// Two bridged gateways that list each other in `IGGY_KAFKA_BROKERS`, as nodes 1 and 2. A short
/// drain lets a stop take effect at once. With `coordinator_log`, they share their groups.
async fn start_listed_gateways(
    server: &TestServer,
    coordinator_log: CoordinatorLog,
) -> (BridgedGateway, BridgedGateway) {
    let sockets = [
        bind_listener("127.0.0.1:0").expect("bind ephemeral port"),
        bind_listener("127.0.0.1:0").expect("bind ephemeral port"),
    ];
    let addrs = sockets
        .each_ref()
        .map(|socket| socket.local_addr().expect("local addr"));
    let brokers =
        parse_brokers(&format!("1@{},2@{}", addrs[0], addrs[1])).expect("two listed gateways");
    let mut gateways = Vec::with_capacity(2);
    for ((node_id, socket), addr) in (1_u16..).zip(sockets).zip(addrs) {
        let config = GatewayConfig {
            node_id,
            brokers: brokers.clone(),
            shutdown_drain_timeout: Duration::from_secs(1),
            coordinator_log,
            ..GatewayConfig::default()
        };
        let listener = BoundListener::new(
            ListenerConfig::new(SecurityProtocol::Plaintext, addr.to_string()),
            socket,
        );
        let bridge = Arc::new(root_bridge(server).await);
        let gateway = KafkaGateway::new(config).with_bridge(Some(bridge));
        let (shutdown, receiver) = broadcast::channel(1);
        let task = tokio::spawn(async move {
            let _ = gateway.run(vec![listener], receiver).await;
        });
        gateways.push(BridgedGateway {
            addr,
            shutdown,
            task,
        });
    }
    let second = gateways.pop().expect("the second gateway");
    let first = gateways.pop().expect("the first gateway");
    (first, second)
}

/// A Java producer that knows only the first gateway learns the second from Metadata. When the
/// first stops, the producer goes on through the second. It is idempotent by default, so each
/// record lands once, also the ones it sends again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_two_listed_gateways_when_the_first_stops_should_write_each_record_once_through_the_second()
 {
    let Some(server) = ready_server() else {
        return;
    };
    root_bridge(&server)
        .await
        .ensure_stream_and_topic(FAILOVER_TOPIC, 1)
        .await
        .expect("create the topic");
    let (first, second) = start_listed_gateways(&server, CoordinatorLog::Off).await;
    let (first_addr, second_addr) = (first.addr.to_string(), second.addr.to_string());

    let listing = run_client(KCAT_IMAGE, &["-b", &first_addr, "-L"], &[]).expect_ran("kcat -L");
    assert!(
        listing.contains(&format!("broker 1 at {first_addr}"))
            && listing.contains(&format!("broker 2 at {second_addr}")),
        "the first gateway must list both gateways: {listing}"
    );

    let bootstrap = format!("bootstrap.servers={first_addr}");
    let (records, rate) = (FAILOVER_RECORDS.to_string(), FAILOVER_RATE.to_string());
    let mut producer = RunningClient::start(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-producer-perf-test.sh",
            "--topic",
            FAILOVER_TOPIC,
            "--num-records",
            &records,
            "--throughput",
            &rate,
            "--record-size",
            "64",
            "--producer-props",
            &bootstrap,
            "acks=all",
            "request.timeout.ms=10000",
            "delivery.timeout.ms=60000",
        ],
    );
    producer.wait_for("the producer reports progress", |line| {
        line.contains("records sent").then_some(())
    });
    first.stop().await;

    let output = producer.wait_exit("the producer finishes");
    assert!(
        output
            .iter()
            .any(|line| line.starts_with(&format!("{FAILOVER_RECORDS} records sent"))),
        "every record must be acknowledged: {output:#?}"
    );
    assert!(
        !output.iter().any(|line| line.contains("Exception")),
        "no send may fail: {output:#?}"
    );
    let read = run_client(
        KCAT_IMAGE,
        &[
            "-b",
            &second_addr,
            "-C",
            "-t",
            FAILOVER_TOPIC,
            "-p",
            "0",
            "-o",
            "beginning",
            "-e",
            "-f",
            "%o\n",
        ],
        &[],
    )
    .expect_ran("kcat reads the topic through the second gateway");
    let stored = read
        .lines()
        .filter(|line| line.parse::<u64>().is_ok())
        .count();
    assert_eq!(
        stored, FAILOVER_RECORDS as usize,
        "{stored} of {FAILOVER_RECORDS} records stored"
    );
}

/// A Java consumer group reads through two gateways that share their groups through the
/// coordinator log. The gateway that coordinates the group stops between two batches. The
/// consumer finds the group at the other gateway and reads every record of the second batch,
/// with no record read twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_two_gateways_with_the_coordinator_log_when_the_coordinator_stops_should_keep_the_group_reading()
 {
    const GROUP: &str = "e2e-moving";
    let Some(server) = ready_server() else {
        return;
    };
    root_bridge(&server)
        .await
        .ensure_stream_and_topic(GROUP_FAILOVER_TOPIC, 2)
        .await
        .expect("create the topic");
    let (first, second) = start_listed_gateways(&server, CoordinatorLog::Required).await;
    let bootstrap = format!("{},{}", first.addr, second.addr);
    let coordinator = gateways::eventually(gateways::SETTLE, "a coordinator", || async {
        let named = gateways::coordinators(first.addr, &[GROUP.to_string()]).await?;
        Some(named[0])
    })
    .await;

    produce_batch(&bootstrap);
    let total = (2 * GROUP_FAILOVER_BATCH).to_string();
    let mut consumer = RunningClient::start(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            &bootstrap,
            "--topic",
            GROUP_FAILOVER_TOPIC,
            "--group",
            GROUP,
            "--from-beginning",
            "--max-messages",
            &total,
            "--timeout-ms",
            "60000",
            "--property",
            "print.partition=true",
            "--property",
            "print.offset=true",
        ],
    );
    let mut read = 0;
    consumer.wait_for("the first batch", |line| {
        read += usize::from(line.starts_with("Partition:"));
        (read == GROUP_FAILOVER_BATCH).then_some(())
    });

    let (stopped, survivor) = if coordinator == 1 {
        (first, second)
    } else {
        (second, first)
    };
    stopped.stop().await;
    produce_batch(&survivor.addr.to_string());

    let output = consumer.wait_exit("the consumer reads the second batch");
    let records: Vec<&String> = output
        .iter()
        .filter(|line| line.starts_with("Partition:"))
        .collect();
    let distinct: std::collections::BTreeSet<(&str, &str)> = records
        .iter()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            Some((fields.next()?, fields.next()?))
        })
        .collect();
    assert_eq!(
        distinct.len(),
        2 * GROUP_FAILOVER_BATCH,
        "every record must be read once through the moved group: {output:#?}"
    );
    survivor.stop().await;
}

/// Writes one batch of `GROUP_FAILOVER_BATCH` records to `GROUP_FAILOVER_TOPIC` through
/// `bootstrap`.
fn produce_batch(bootstrap: &str) {
    let records = GROUP_FAILOVER_BATCH.to_string();
    let servers = format!("bootstrap.servers={bootstrap}");
    run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-producer-perf-test.sh",
            "--topic",
            GROUP_FAILOVER_TOPIC,
            "--num-records",
            &records,
            "--throughput",
            "-1",
            "--record-size",
            "16",
            "--producer-props",
            &servers,
            "acks=all",
        ],
        &[],
    )
    .expect_ran("the batch is produced");
}
