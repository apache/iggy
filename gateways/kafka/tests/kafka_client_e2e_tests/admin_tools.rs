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
async fn given_distinct_principals_when_listing_acls_should_describe_each_differently() {
    // The spec's category T procedure. Root alone proves nothing about the mapping, because it
    // holds every flag: a fixed set would satisfy it. Each of the others is chosen to fail
    // differently if the projection is wrong. The consume-only principal shows the projection
    // distinguishes principals and applies Iggy's inheritance; the poll-only one is the single
    // case that separates the group binding's real source from `poll_messages`; the produce-only
    // one shows a write grant drags in neither a read nor a group; and the ungranted one shows an
    // empty view is a successful answer rather than a failure.
    let Some((server, gateway)) = stack().await else {
        return;
    };
    let token = root_token(&server.http_address);
    create_user(
        &server.http_address,
        &token,
        "consumer-only",
        r#"{"global":{"manage_servers":false,"read_servers":false,"manage_users":false,
           "read_users":false,"manage_streams":false,"read_streams":false,"manage_topics":false,
           "read_topics":true,"poll_messages":false,"send_messages":false},"streams":null}"#,
    );
    create_user(&server.http_address, &token, "no-grants", "null");
    // Discriminates the group-derivation fix. `poll_messages` alone leaves the projected topic
    // read false, so Iggy would refuse this principal a consumer group, yet the old derivation
    // rendered one from polling. Reverting that fix makes this principal's listing grow a GROUP
    // section, which the assertion below catches.
    create_user(
        &server.http_address,
        &token,
        "poller-only",
        r#"{"global":{"manage_servers":false,"read_servers":false,"manage_users":false,
           "read_users":false,"manage_streams":false,"read_streams":false,"manage_topics":false,
           "read_topics":false,"poll_messages":true,"send_messages":false},"streams":null}"#,
    );
    create_user(
        &server.http_address,
        &token,
        "producer-only",
        r#"{"global":{"manage_servers":false,"read_servers":false,"manage_users":false,
           "read_users":false,"manage_streams":false,"read_streams":false,"manage_topics":false,
           "read_topics":false,"poll_messages":false,"send_messages":true},"streams":null}"#,
    );

    let root = list_acls(gateway, ROOT_USER, ROOT_PASSWORD);
    assert!(
        root.contains(&format!("principal=User:{ROOT_USER}")),
        "every rendered binding names the authenticated principal, got: {root}"
    );
    assert!(
        grants(&root, "TOPIC", "WRITE"),
        "root holds every permission, so it must be described as able to write, got: {root}"
    );
    assert!(
        grants(&root, "CLUSTER", "DESCRIBE"),
        "root holds the server flags, so the cluster must render as describable, got: {root}"
    );
    assert!(
        !grants(&root, "CLUSTER", "ALTER"),
        "no Iggy flag gates a cluster mutation, so even root must not be shown one, got: {root}"
    );

    let consumer = list_acls(gateway, "consumer-only", USER_PASSWORD);
    // Paired assertions: which operation sits under which resource is the whole claim.
    assert!(
        grants(&consumer, "TOPIC", "READ"),
        "read_topics grants polling in Iggy, so a topic read must render, got: {consumer}"
    );
    assert!(
        grants(&consumer, "TOPIC", "DESCRIBE"),
        "a read grant must also describe, got: {consumer}"
    );
    assert!(
        grants(&consumer, "GROUP", "READ"),
        "a principal Iggy admits to consumer groups needs the derived group binding, got: \
         {consumer}"
    );
    assert!(
        !grants(&consumer, "TOPIC", "WRITE"),
        "it may not write, and describing it as able to would over-report, got: {consumer}"
    );
    assert!(
        !consumer.contains("resourceType=CLUSTER"),
        "it holds no server permission, got: {consumer}"
    );

    let poller = list_acls(gateway, "poller-only", USER_PASSWORD);
    assert!(
        grants(&poller, "TOPIC", "READ"),
        "poll_messages must still render a topic read, got: {poller}"
    );
    assert!(
        !poller.contains("resourceType=GROUP"),
        "polling alone grants no topic read, so Iggy would refuse this principal a consumer \
         group; rendering one over-reports, got: {poller}"
    );

    let producer = list_acls(gateway, "producer-only", USER_PASSWORD);
    assert!(
        grants(&producer, "TOPIC", "WRITE"),
        "send_messages must render a topic write, got: {producer}"
    );
    assert!(
        !producer.contains("resourceType=GROUP"),
        "a principal with no topic read grant must get no group binding, because Iggy would \
         refuse it one, got: {producer}"
    );

    let none = list_acls(gateway, "no-grants", USER_PASSWORD);
    assert!(
        !none.contains("principal=User:"),
        "a principal with no grants must be described with no bindings, got: {none}"
    );
    assert!(
        !none.to_lowercase().contains("error"),
        "an empty view is a successful answer, not a failure, got: {none}"
    );
}

/// Lists a principal's ACLs with the real Kafka admin client.
fn list_acls(gateway: SocketAddr, username: &str, password: &str) -> String {
    let (_dir, config) = java_client_config(username, password);
    run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-acls.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--command-config",
            "/tmp/client.properties",
            "--list",
        ],
        &[(
            config.to_str().expect("config path is utf-8"),
            "/tmp/client.properties",
        )],
    )
    .expect_ran(&format!("listing ACLs as {username}"))
}

/// Runs `kafka-topics.sh` with `args` against `gateway`. No `--command-config`: the bridged
/// stack this test uses runs with SASL off, same as the kcat calls against it above.
fn kafka_topics(gateway: SocketAddr, args: &[&str]) -> ClientRun {
    let bootstrap = gateway.to_string();
    let mut full_args: Vec<&str> = vec![
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        &bootstrap,
    ];
    full_args.extend_from_slice(args);
    run_client(KAFKA_IMAGE, &full_args, &[])
}

/// Runs `kafka-configs.sh` with `args` against `gateway`, with SASL off like [`kafka_topics`].
fn kafka_configs(gateway: SocketAddr, args: &[&str]) -> ClientRun {
    let bootstrap = gateway.to_string();
    let mut full_args: Vec<&str> = vec![
        "/opt/kafka/bin/kafka-configs.sh",
        "--bootstrap-server",
        &bootstrap,
    ];
    full_args.extend_from_slice(args);
    run_client(KAFKA_IMAGE, &full_args, &[])
}

/// Runs `kafka-log-dirs.sh --describe` with `args` against `gateway`, with SASL off like
/// [`kafka_topics`]. The Kafka 4.4 tool asks each broker that `DescribeCluster` lists, with
/// `DescribeLogDirs` v5.
fn kafka_log_dirs(gateway: SocketAddr, args: &[&str]) -> ClientRun {
    let bootstrap = gateway.to_string();
    let mut full_args: Vec<&str> = vec![
        "/opt/kafka/bin/kafka-log-dirs.sh",
        "--bootstrap-server",
        &bootstrap,
        "--describe",
    ];
    full_args.extend_from_slice(args);
    run_client(KAFKA_IMAGE, &full_args, &[])
}

/// The partitions of the one log dir that `kafka-log-dirs.sh` printed, as `(name-index, size)`.
fn log_dir_partitions(output: &str) -> Vec<(String, u64)> {
    let json = output
        .lines()
        .find(|line| line.starts_with('{'))
        .unwrap_or_else(|| panic!("kafka-log-dirs.sh prints a JSON line, got: {output}"));
    let parsed: serde_json::Value = serde_json::from_str(json).expect("the JSON line parses");
    let brokers = parsed["brokers"].as_array().expect("brokers");
    assert_eq!(brokers.len(), 1, "one gateway answers: {json}");
    let log_dirs = brokers[0]["logDirs"].as_array().expect("logDirs");
    assert_eq!(log_dirs.len(), 1, "a gateway has one log dir: {json}");
    assert_eq!(log_dirs[0]["logDir"], "/iggy", "{json}");
    assert!(log_dirs[0]["error"].is_null(), "{json}");
    log_dirs[0]["partitions"]
        .as_array()
        .expect("partitions")
        .iter()
        .map(|partition| {
            (
                partition["partition"].as_str().expect("name").to_string(),
                partition["size"].as_u64().expect("size"),
            )
        })
        .collect()
}

/// `kafka-log-dirs.sh --describe` reports each partition with the bytes Iggy stores for it, as
/// kminion reads them for its topic sizes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_log_dirs_sh_should_report_the_bytes_of_each_partition() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    kafka_topics(
        gateway,
        &["--create", "--topic", "idle", "--partitions", "2"],
    )
    .expect_ran("kafka-topics.sh --create");
    let bootstrap = format!("bootstrap.servers={gateway}");
    run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-producer-perf-test.sh",
            "--topic",
            TOPIC,
            "--num-records",
            "20",
            "--record-size",
            "100",
            "--throughput",
            "-1",
            "--producer-props",
            &bootstrap,
        ],
        &[],
    )
    .expect_ran("kafka-producer-perf-test.sh");

    let all = log_dir_partitions(&kafka_log_dirs(gateway, &[]).expect_ran("kafka-log-dirs.sh"));
    let size = |name: &str| {
        all.iter()
            .find(|(partition, _)| partition == name)
            .unwrap_or_else(|| panic!("{name} is listed: {all:?}"))
            .1
    };
    assert!(size(&format!("{TOPIC}-0")) > 0, "{all:?}");
    assert_eq!(size("idle-0"), 0, "{all:?}");
    assert_eq!(size("idle-1"), 0, "{all:?}");

    let filtered = log_dir_partitions(
        &kafka_log_dirs(gateway, &["--topic-list", "idle"])
            .expect_ran("kafka-log-dirs.sh --topic-list"),
    );
    let mut names: Vec<&str> = filtered.iter().map(|(name, _)| name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["idle-0", "idle-1"]);
}

/// `kafka-configs.sh --alter` on a topic sends only `IncrementalAlterConfigs` (44): a `SET` for
/// `--add-config` and a `DELETE` for `--delete-config`, after a describe of the topic's dynamic
/// configs. This is the real-tool round trip for that key through the bridge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_configs_sh_when_adding_then_deleting_retention_should_round_trip_through_the_bridge()
 {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    let completed = format!("Completed updating config for topic {TOPIC}.");

    let added = kafka_configs(
        gateway,
        &[
            "--alter",
            "--entity-type",
            "topics",
            "--entity-name",
            TOPIC,
            "--add-config",
            "retention.ms=8000",
        ],
    )
    .expect_ran("kafka-configs.sh --add-config");
    assert!(
        added.contains(&completed),
        "kafka-configs.sh must report the alter completed, got: {added}"
    );

    let described = kafka_configs(
        gateway,
        &[
            "--describe",
            "--entity-type",
            "topics",
            "--entity-name",
            TOPIC,
        ],
    )
    .expect_ran("kafka-configs.sh --describe after --add-config");
    assert!(
        described.contains("retention.ms=8000 sensitive=false"),
        "the describe must show the stored retention.ms, got: {described}"
    );

    let deleted = kafka_configs(
        gateway,
        &[
            "--alter",
            "--entity-type",
            "topics",
            "--entity-name",
            TOPIC,
            "--delete-config",
            "retention.ms",
        ],
    )
    .expect_ran("kafka-configs.sh --delete-config");
    assert!(
        deleted.contains(&completed),
        "kafka-configs.sh must report the delete completed, got: {deleted}"
    );

    let described_after = kafka_configs(
        gateway,
        &[
            "--describe",
            "--entity-type",
            "topics",
            "--entity-name",
            TOPIC,
        ],
    )
    .expect_ran("kafka-configs.sh --describe after --delete-config");
    assert!(
        described_after.contains(&format!("Dynamic configs for topic {TOPIC} are:")),
        "kafka-configs.sh must describe the topic, got: {described_after}"
    );
    assert!(
        !described_after.contains("retention.ms="),
        "a deleted retention.ms is back at its default, which is not a dynamic config, got: \
         {described_after}"
    );
}

/// `kafka-topics.sh --create --config` sends the configs on `CreateTopics`. Iggy stores
/// `retention.ms`, `retention.bytes` and `segment.bytes`, the gateway accepts the other keys at
/// the values it reports, and `retention.bytes` stays per partition when the topic grows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_topics_sh_when_creating_with_configs_should_store_them_per_partition() {
    const CONFIGURED: &str = "configured-topic";
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };

    let created = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            CONFIGURED,
            "--partitions",
            "2",
            "--config",
            "retention.ms=60000",
            "--config",
            "retention.bytes=134217728",
            "--config",
            "segment.bytes=67108864",
            "--config",
            "cleanup.policy=delete",
            "--config",
            "min.insync.replicas=1",
        ],
    )
    .expect_ran("kafka-topics.sh --create --config");
    assert!(
        created.contains(&format!("Created topic {CONFIGURED}.")),
        "kafka-topics.sh must create the topic, got: {created}"
    );

    let describe_topic = || {
        kafka_configs(
            gateway,
            &[
                "--describe",
                "--entity-type",
                "topics",
                "--entity-name",
                CONFIGURED,
            ],
        )
        .expect_ran("kafka-configs.sh --describe")
    };
    let described = describe_topic();
    for stored in [
        "retention.ms=60000 sensitive=false",
        "retention.bytes=134217728 sensitive=false",
        "segment.bytes=67108864 sensitive=false",
    ] {
        assert!(
            described.contains(stored),
            "the describe must show {stored}, got: {described}"
        );
    }
    assert!(
        !described.contains("min.insync.replicas="),
        "a key at its default is not a dynamic config, got: {described}"
    );

    let grown = kafka_topics(
        gateway,
        &["--alter", "--topic", CONFIGURED, "--partitions", "4"],
    )
    .expect_ran("kafka-topics.sh --alter --partitions");
    assert!(
        !grown.to_lowercase().contains("error"),
        "the topic must grow, got: {grown}"
    );
    let described_after = describe_topic();
    assert!(
        described_after.contains("retention.bytes=134217728 sensitive=false"),
        "each new partition keeps the same retention.bytes, got: {described_after}"
    );

    let under_min_isr = kafka_topics(gateway, &["--describe", "--under-min-isr-partitions"])
        .expect_ran("kafka-topics.sh --describe --under-min-isr-partitions");
    assert!(
        !under_min_isr.contains("Exception"),
        "the tool reads min.insync.replicas of every topic, got: {under_min_isr}"
    );
}

/// Kafka accepts a `retention.bytes` below one segment, and so does the gateway. Iggy keeps the
/// newest sealed segment of each partition and refuses a topic cap below one segment, so the
/// topic of one partition reports one segment of 1 GiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_topics_sh_when_creating_with_a_retention_below_one_segment_should_keep_one() {
    const SMALL: &str = "small-retention-topic";
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };

    let created = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            SMALL,
            "--config",
            "retention.bytes=1048576",
        ],
    )
    .expect_ran("kafka-topics.sh --create --config retention.bytes=1048576");
    assert!(
        created.contains(&format!("Created topic {SMALL}.")),
        "kafka-topics.sh must create the topic, got: {created}"
    );
    let described = kafka_configs(
        gateway,
        &[
            "--describe",
            "--entity-type",
            "topics",
            "--entity-name",
            SMALL,
        ],
    )
    .expect_ran("kafka-configs.sh --describe");
    assert!(
        described.contains("retention.bytes=1073741824 sensitive=false"),
        "Iggy keeps one segment of the partition, got: {described}"
    );
}

/// `kafka-topics.sh --create --config cleanup.policy=compact`, as Kafka Connect and Schema
/// Registry create their topics. Iggy does not compact, so the topic keeps every record, and the
/// gateway does not report the policy. Keys that change nothing a client sees are accepted, while
/// a replication factor above the one Iggy node and `LogAppendTime` are refused with the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_topics_sh_when_creating_a_compacted_topic_should_keep_every_record() {
    const COMPACTED: &str = "compacted-topic";
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };

    let created = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            COMPACTED,
            "--partitions",
            "1",
            "--replication-factor",
            "1",
            "--config",
            "cleanup.policy=compact",
            "--config",
            "retention.ms=60000",
            "--config",
            "min.insync.replicas=1",
            "--config",
            "compression.type=lz4",
        ],
    )
    .expect_ran("kafka-topics.sh --create --config cleanup.policy=compact");
    assert!(
        created.contains(&format!("Created topic {COMPACTED}.")),
        "kafka-topics.sh must create the topic, got: {created}"
    );

    let described = kafka_topics(gateway, &["--describe", "--topic", COMPACTED])
        .expect_ran("kafka-topics.sh --describe");
    assert!(
        described.contains("ReplicationFactor: 1"),
        "the describe must show the stored factor, got: {described}"
    );
    let configs = kafka_configs(
        gateway,
        &[
            "--describe",
            "--entity-type",
            "topics",
            "--entity-name",
            COMPACTED,
        ],
    )
    .expect_ran("kafka-configs.sh --describe");
    assert!(
        configs.contains("retention.ms=-1 sensitive=false"),
        "a compacted topic never expires, got: {configs}"
    );
    assert!(
        !configs.contains("cleanup.policy") && !configs.contains("min.insync.replicas"),
        "the policy is not stored, and min.insync.replicas reports the majority as a default, \
         got: {configs}"
    );

    let refused_factor = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            "refused-factor",
            "--replication-factor",
            "2",
        ],
    )
    .text();
    assert!(
        refused_factor.contains("only 1 Iggy node(s) are in the cluster"),
        "a factor above the node count must be refused with its reason, got: {refused_factor}"
    );
    let refused_timestamps = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            "refused-timestamps",
            "--config",
            "message.timestamp.type=LogAppendTime",
        ],
    )
    .text();
    assert!(
        refused_timestamps.contains("accepts only CreateTime"),
        "LogAppendTime must be refused with its reason, got: {refused_timestamps}"
    );
    let refused_min_isr = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            "refused-min-isr",
            "--config",
            "min.insync.replicas=2",
        ],
    )
    .text();
    assert!(
        refused_min_isr.contains("accepts at most 1"),
        "Iggy commits on a majority of one node, got: {refused_min_isr}"
    );
}

/// `kafka-configs.sh --describe --entity-type brokers` reads a BROKER resource, as the Strimzi
/// Topic Operator does at startup for `auto.create.topics.enable` and `min.insync.replicas`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_configs_sh_when_describing_the_broker_should_report_the_gateway_settings() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };

    let described = kafka_configs(
        gateway,
        &[
            "--describe",
            "--entity-type",
            "brokers",
            "--entity-name",
            "1",
            "--all",
        ],
    )
    .expect_ran("kafka-configs.sh --describe --entity-type brokers --all");
    for setting in [
        "auto.create.topics.enable=false",
        "min.insync.replicas=1",
        "log.retention.ms=-1",
        "num.partitions=1",
        "default.replication.factor=1",
    ] {
        assert!(
            described.contains(setting),
            "the broker describe must show {setting}, got: {described}"
        );
    }
}

/// #3546's own acceptance criterion: `kafka-topics.sh` must work against the gateway for create
/// and delete. (`--describe` needs `DescribeConfigs`, not yet implemented, so it is not covered
/// here.) Runs against the bridged stack, since this exercises the real `CreateTopics`/
/// `DeleteTopics` bridge path, not authentication - the other Java-client tests above already
/// cover SASL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_topics_sh_when_creating_then_deleting_a_topic_should_round_trip_through_the_bridge()
 {
    const NEW_TOPIC: &str = "kafka-topics-roundtrip";
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };

    let created = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            NEW_TOPIC,
            "--partitions",
            "3",
            "--replication-factor",
            "1",
        ],
    )
    .expect_ran("kafka-topics.sh --create");
    assert!(
        created.contains(&format!("Created topic {NEW_TOPIC}")),
        "kafka-topics.sh must report the topic created, got: {created}"
    );

    let listed =
        kafka_topics(gateway, &["--list"]).expect_ran("kafka-topics.sh --list after create");
    assert!(
        listed.lines().any(|line| line.trim() == NEW_TOPIC),
        "the created topic must appear in the listing, got: {listed}"
    );

    let deleted = kafka_topics(gateway, &["--delete", "--topic", NEW_TOPIC])
        .expect_ran("kafka-topics.sh --delete");
    assert!(
        !deleted.to_lowercase().contains("error"),
        "kafka-topics.sh --delete must succeed, got: {deleted}"
    );

    let listed_after =
        kafka_topics(gateway, &["--list"]).expect_ran("kafka-topics.sh --list after delete");
    assert!(
        !listed_after.lines().any(|line| line.trim() == NEW_TOPIC),
        "the deleted topic must no longer appear in the listing, got: {listed_after}"
    );
    assert!(
        listed_after.lines().any(|line| line.trim() == TOPIC),
        "deleting one topic must not take the shared default stream, and `{TOPIC}`, with it, got: \
         {listed_after}"
    );
}

/// `kafka-topics.sh --alter --partitions N` grows a topic through
/// the bridge and `--describe` (Metadata) reports the new count, while a smaller count fails
/// with `INVALID_PARTITIONS` and leaves the count alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_kafka_topics_sh_when_altering_the_partition_count_should_grow_the_topic_through_the_bridge()
 {
    const NEW_TOPIC: &str = "kafka-topics-grow";
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };

    let created = kafka_topics(
        gateway,
        &[
            "--create",
            "--topic",
            NEW_TOPIC,
            "--partitions",
            "1",
            "--replication-factor",
            "1",
        ],
    )
    .expect_ran("kafka-topics.sh --create");
    assert!(
        created.contains(&format!("Created topic {NEW_TOPIC}")),
        "kafka-topics.sh must report the topic created, got: {created}"
    );

    let altered = kafka_topics(
        gateway,
        &["--alter", "--topic", NEW_TOPIC, "--partitions", "3"],
    )
    .expect_ran("kafka-topics.sh --alter --partitions 3");
    assert!(
        !altered.to_lowercase().contains("error"),
        "kafka-topics.sh --alter must succeed, got: {altered}"
    );

    let described = kafka_topics(gateway, &["--describe", "--topic", NEW_TOPIC])
        .expect_ran("kafka-topics.sh --describe after the grow");
    assert!(
        described.contains("PartitionCount: 3"),
        "Metadata must report the grown count, got: {described}"
    );

    let shrunk = kafka_topics(
        gateway,
        &["--alter", "--topic", NEW_TOPIC, "--partitions", "2"],
    )
    .text();
    assert!(
        shrunk.contains("InvalidPartitionsException"),
        "a smaller count must fail with INVALID_PARTITIONS, got: {shrunk}"
    );

    let described_after = kafka_topics(gateway, &["--describe", "--topic", NEW_TOPIC])
        .expect_ran("kafka-topics.sh --describe after the refused shrink");
    assert!(
        described_after.contains("PartitionCount: 3"),
        "a refused shrink must leave the count alone, got: {described_after}"
    );
}
