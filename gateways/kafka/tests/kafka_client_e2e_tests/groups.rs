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

/// The topic the group member test shares. Two partitions, so two members get one each.
const GROUP_TOPIC: &str = "payments";

const GROUP_TOPIC_PARTITIONS: u32 = 2;

/// The topic of the group whose member carries large user data.
const LARGE_ASSIGNMENT_TOPIC: &str = "large-assignment";
/// The user data in that member's subscription and in its assignment: over the default member
/// cap of 64 KiB, as a large Kafka Streams assignment can be.
const LARGE_USER_DATA_BYTES: usize = 80 * 1024;

/// G9 of `docs/MANUAL_TESTING.md`, with a real client on both offset APIs. The first run reads
/// every record and commits as it closes. `--from-beginning` applies only to a group with no
/// committed offset, so the second run must print only the record written in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_group_that_committed_when_the_java_consumer_runs_again_should_resume_after_it() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    produce_with_kcat(gateway, &RECORDS);
    let expected: Vec<String> = RECORDS
        .iter()
        .enumerate()
        .map(|(offset, (key, value))| format!("Offset:{offset}\t{key}\t{value}"))
        .collect();
    let first = consume_as_group(gateway, RECORDS.len());
    assert_eq!(
        records_read(&first),
        expected,
        "a group with no offset must start from the beginning, got: {first}"
    );

    produce_with_kcat(gateway, &[("k4", "delta")]);
    let second = consume_as_group(gateway, 1);
    assert_eq!(
        records_read(&second),
        vec![format!("Offset:{}\tk4\tdelta", RECORDS.len())],
        "the group must resume after its commit, got: {second}"
    );
}

/// Reads `count` records of `TOPIC` with the Java console consumer in group `e2e-resume`, from
/// the group's committed offset, or from the beginning when it has none. It commits as it closes.
fn consume_as_group(gateway: SocketAddr, count: usize) -> String {
    let count = count.to_string();
    run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--topic",
            TOPIC,
            "--group",
            "e2e-resume",
            "--from-beginning",
            "--max-messages",
            &count,
            "--timeout-ms",
            "20000",
            "--property",
            "print.offset=true",
            "--property",
            "print.key=true",
        ],
        &[],
    )
    .expect_ran("java console consumer in a group")
}

/// KIP-345 with the Java client. A static consumer sends no `LeaveGroup` on close, so its
/// member stays in the group, holding the only partition, for its whole session. The second run
/// comes back under the same `group.instance.id` and must take that member over at once. Without
/// replacement it would join as a new member, wait out a rebalance its old incarnation never
/// rejoins, and exit after `--timeout-ms` with nothing read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_static_java_consumer_when_it_restarts_within_its_session_should_resume_at_once() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    produce_with_kcat(gateway, &RECORDS);
    let first = consume_as_static_member(gateway, RECORDS.len());
    assert_eq!(
        records_read(&first).len(),
        RECORDS.len(),
        "the first run must read every record, got: {first}"
    );

    produce_with_kcat(gateway, &[("k4", "delta")]);
    let second = consume_as_static_member(gateway, 1);
    assert_eq!(
        records_read(&second),
        vec![format!("Offset:{}\tk4\tdelta", RECORDS.len())],
        "the returning static member must take its partition back, got: {second}"
    );
}

/// [`consume_as_group`] as static member `e2e-static-0` of group `e2e-static`, with a session long
/// enough that its previous incarnation is still a member when it returns.
fn consume_as_static_member(gateway: SocketAddr, count: usize) -> String {
    let count = count.to_string();
    run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--topic",
            TOPIC,
            "--group",
            "e2e-static",
            "--consumer-property",
            "group.instance.id=e2e-static-0",
            "--consumer-property",
            "session.timeout.ms=60000",
            "--from-beginning",
            "--max-messages",
            &count,
            "--timeout-ms",
            "20000",
            "--property",
            "print.offset=true",
            "--property",
            "print.key=true",
        ],
        &[],
    )
    .expect_ran("java console consumer as a static member")
}

/// `kafka-consumer-groups --describe --members` shows the client id and host of each member, as
/// Kafka does (#4511). A static member stays in its group for its whole session after its
/// consumer exits, so the tool still finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_java_consumer_when_describing_the_members_should_show_its_client_id_and_host() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    produce_with_kcat(gateway, &RECORDS);
    let consumed = run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--topic",
            TOPIC,
            "--group",
            "e2e-members",
            "--consumer-property",
            "group.instance.id=e2e-members-0",
            "--consumer-property",
            "client.id=e2e-members-client",
            "--consumer-property",
            "session.timeout.ms=60000",
            "--from-beginning",
            "--max-messages",
            &RECORDS.len().to_string(),
            "--timeout-ms",
            "20000",
            "--property",
            "print.offset=true",
            "--property",
            "print.key=true",
        ],
        &[],
    )
    .expect_ran("java console consumer with a client id");
    assert_eq!(
        records_read(&consumed).len(),
        RECORDS.len(),
        "the consumer must join the group and read every record, got: {consumed}"
    );

    let described = run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--describe",
            "--group",
            "e2e-members",
            "--members",
        ],
        &[],
    )
    .expect_ran("kafka-consumer-groups --describe --members");
    // GROUP, CONSUMER-ID, GROUP-INSTANCE-ID, HOST, CLIENT-ID, then #PARTITIONS. Matched as a
    // run of fields, as the reset test above does.
    let fields: Vec<&str> = described.split_whitespace().collect();
    let shown = fields.windows(5).any(|row| {
        row[0] == "e2e-members"
            && row[1].starts_with("e2e-members-0-")
            && row[2] == "e2e-members-0"
            && row[3] == "/127.0.0.1"
            && row[4] == "e2e-members-client"
    });
    assert!(
        shown,
        "the member must show its client id and host, got: {described}"
    );
}

/// KIP-345 with librdkafka, which sends `JoinGroup` below v9: the returning member is told the
/// previous leader, acts as a follower, and gets its old assignment back through `SyncGroup`.
/// Without replacement the second run would wait on a rebalance its old incarnation never rejoins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_static_kcat_consumer_when_it_restarts_within_its_session_should_resume_at_once() {
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    produce_with_kcat(gateway, &RECORDS);
    let first = consume_as_static_kcat(gateway);
    assert_eq!(
        kcat_records_read(&first).len(),
        RECORDS.len(),
        "the first run must read every record, got: {first}"
    );

    produce_with_kcat(gateway, &[("k4", "delta")]);
    let second = consume_as_static_kcat(gateway);
    assert_eq!(
        kcat_records_read(&second),
        vec![format!("record {} k4=delta", RECORDS.len())],
        "the returning static member must take its partition back, got: {second}"
    );
}

/// kcat in balanced mode as static member `e2e-kcat-0` of group `e2e-kcat-static`, reading to
/// the end of its partitions. It commits as it closes and sends no `LeaveGroup`.
fn consume_as_static_kcat(gateway: SocketAddr) -> String {
    run_client(
        KCAT_IMAGE,
        &[
            "-b",
            &gateway.to_string(),
            "-G",
            "e2e-kcat-static",
            "-X",
            "group.instance.id=e2e-kcat-0",
            "-X",
            "session.timeout.ms=60000",
            "-X",
            "auto.offset.reset=earliest",
            "-e",
            "-f",
            "record %o %k=%s\n",
            TOPIC,
        ],
        &[],
    )
    .expect_ran("kcat as a static member")
}

fn kcat_records_read(output: &str) -> Vec<&str> {
    output
        .lines()
        .filter(|line| line.starts_with("record "))
        .collect()
}

/// With auto topic creation on, a stock Java producer sends to a topic nobody created and succeeds.
/// Its first `Metadata` is answered `UNKNOWN_TOPIC_OR_PARTITION` while the gateway creates the
/// topic, and it retries until the topic appears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_auto_topic_creation_when_the_java_producer_sends_to_a_new_topic_should_succeed() {
    const NEW_TOPIC: &str = "auto-created";
    let Some(server) = ready_server() else {
        return;
    };
    let gateway = start_bridged_gateway_with(
        &server,
        &[],
        GatewayConfig {
            auto_topic_creation: AutoTopicCreationConfig {
                enabled: true,
                partitions: 1,
            },
            ..GatewayConfig::default()
        },
    )
    .await;
    let bootstrap = gateway.addr.to_string();

    let produce = format!(
        "printf 'k1:alpha\\n' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server \
         {bootstrap} --topic {NEW_TOPIC} --property parse.key=true --property key.separator=: \
         --producer-property max.block.ms=20000"
    );
    let produced =
        run_client(KAFKA_IMAGE, &["sh", "-c", &produce], &[]).expect_ran("java console producer");
    assert!(
        !produced.contains("ERROR"),
        "the producer must send to the new topic, got: {produced}"
    );

    let consumed = run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            &bootstrap,
            "--topic",
            NEW_TOPIC,
            "--partition",
            "0",
            "--offset",
            "earliest",
            "--max-messages",
            "1",
            "--timeout-ms",
            "20000",
            "--property",
            "print.offset=true",
            "--property",
            "print.key=true",
        ],
        &[],
    )
    .expect_ran("java console consumer");
    assert_eq!(
        records_read(&consumed),
        vec!["Offset:0\tk1\talpha"],
        "the auto-created topic must hold the record, got: {consumed}"
    );
    gateway.stop().await;
}

/// The records a console consumer printed, as `Offset:<offset>\t<key>\t<value>`.
fn records_read(output: &str) -> Vec<&str> {
    output
        .lines()
        .filter(|line| line.starts_with("Offset:"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_records_when_the_java_consumer_reads_the_partition_should_get_them_in_order() {
    // A second Fetch client with its own code: the Java consumer resolves `earliest` through
    // ListOffsets, then fetches. `--partition` makes it assign the partition, with no group
    // offsets to load or commit.
    let Some((_server, gateway)) = bridged_stack().await else {
        return;
    };
    produce_with_kcat(gateway, &RECORDS);
    let count = RECORDS.len().to_string();
    let output = run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--topic",
            TOPIC,
            "--partition",
            "0",
            "--offset",
            "earliest",
            "--max-messages",
            &count,
            "--timeout-ms",
            "20000",
            "--property",
            "print.offset=true",
            "--property",
            "print.key=true",
        ],
        &[],
    )
    .expect_ran("java console consumer");
    let read: Vec<&str> = output
        .lines()
        .filter(|line| line.starts_with("Offset:"))
        .collect();
    let expected: Vec<String> = RECORDS
        .iter()
        .enumerate()
        .map(|(offset, (key, value))| format!("Offset:{offset}\t{key}\t{value}"))
        .collect();
    assert_eq!(
        read, expected,
        "the Java consumer must read every record in order, with its key, got: {output}"
    );
    assert!(
        output.contains(&format!("Processed a total of {count} messages")),
        "the Java consumer must stop after the records it asked for, got: {output}"
    );
}

/// G10 of `docs/MANUAL_TESTING.md`. The second gateway has a new bridge and an empty coordinator,
/// as a restart leaves it, so the group's offset can only come from Iggy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_group_that_committed_when_the_gateway_restarts_should_resume_after_it() {
    let Some(server) = ready_server() else {
        return;
    };
    let gateway = start_bridged_gateway(&server, &[(TOPIC, 1)]).await;
    produce_with_kcat(gateway.addr, &RECORDS);
    let first = consume_as_group(gateway.addr, RECORDS.len());
    assert_eq!(
        records_read(&first).len(),
        RECORDS.len(),
        "the first run must read every record, got: {first}"
    );
    gateway.stop().await;

    let restarted = start_bridged_gateway(&server, &[(TOPIC, 1)]).await;
    produce_with_kcat(restarted.addr, &[("k4", "delta")]);
    let second = consume_as_group(restarted.addr, 1);
    assert_eq!(
        records_read(&second),
        vec![format!("Offset:{}\tk4\tdelta", RECORDS.len())],
        "the group must resume after its commit on a gateway that never saw it, got: {second}"
    );
}

/// The id `kafka-cluster.sh cluster-id` prints, which it reads through `DescribeCluster`.
fn cluster_id(gateway: SocketAddr) -> String {
    let bootstrap = gateway.to_string();
    let output = run_client(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-cluster.sh",
            "cluster-id",
            "--bootstrap-server",
            &bootstrap,
        ],
        &[],
    )
    .expect_ran("kafka-cluster.sh cluster-id");
    output
        .lines()
        .find_map(|line| line.strip_prefix("Cluster ID: "))
        .unwrap_or_else(|| panic!("no cluster id printed, got: {output}"))
        .trim()
        .to_string()
}

/// The Java tool prints the same id before and after a gateway restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_a_gateway_restart_when_kafka_cluster_prints_the_id_should_print_the_same_one() {
    let Some(server) = ready_server() else {
        return;
    };
    let gateway = start_bridged_gateway(&server, &[]).await;
    let before = cluster_id(gateway.addr);
    gateway.stop().await;

    let restarted = start_bridged_gateway(&server, &[]).await;
    let after = cluster_id(restarted.addr);
    assert_eq!(before, after, "the id must survive a restart");
    assert_ne!(before, "None", "a null id prints as None");
}

/// G11 of `docs/MANUAL_TESTING.md`. Two members split the topic. When one leaves, the other
/// resumes its partition at the offset it committed: an earlier offset reads records twice, a
/// later one skips them. Records are written only once both members hold a partition, so each
/// reads only its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_two_members_of_one_group_when_one_leaves_should_let_the_other_resume_its_partition()
{
    let Some(server) = ready_server() else {
        return;
    };
    let gateway = start_bridged_gateway(&server, &[(GROUP_TOPIC, GROUP_TOPIC_PARTITIONS)]).await;
    let round = i64::try_from(RECORDS.len()).expect("a handful of records");

    // One round on its own partition, then one on each.
    let mut survivor = group_member(gateway.addr, 3 * round);
    let alone = survivor.wait_for("the first member's assignment", assigned);
    assert_eq!(alone, [0, 1], "a lone member must hold every partition");

    let mut leaver = group_member(gateway.addr, round);
    let handed_over = leaver.wait_for("the second member's assignment", assigned_one);
    let kept = survivor.wait_for("the first member's new assignment", assigned_one);
    assert_ne!(
        kept, handed_over,
        "two members of one group must hold different partitions"
    );

    produce_round(gateway.addr);
    let leaver_output = leaver.wait_exit("the leaving member");
    assert_eq!(
        records_by_partition(&leaver_output),
        BTreeMap::from([(handed_over, (0..round).collect::<Vec<_>>())]),
        "the leaver must read its own partition and nothing else, got:\n{}",
        leaver_output.join("\n")
    );

    survivor.wait_for("the survivor taking every partition", |line| {
        assigned(line).filter(|partitions| *partitions == [0, 1])
    });
    produce_round(gateway.addr);
    let survivor_output = survivor.wait_exit("the surviving member");
    let read = records_by_partition(&survivor_output);
    assert_eq!(
        read.get(&handed_over),
        Some(&(round..2 * round).collect::<Vec<_>>()),
        "the survivor must resume partition {handed_over} at the leaver's commit, offset {round}, \
         got:\n{}",
        survivor_output.join("\n")
    );
    assert_eq!(
        read.get(&kept),
        Some(&(0..2 * round).collect::<Vec<_>>()),
        "the survivor must read all of partition {kept}, got:\n{}",
        survivor_output.join("\n")
    );
}

/// Starts `kafka-verifiable-consumer.sh` as a member of group `e2e-members` on `GROUP_TOPIC`. It
/// commits each batch synchronously after reading it, prints a JSON event for each step, and one
/// for each record with `--verbose`. It leaves the group after `count` records.
fn group_member(gateway: SocketAddr, count: i64) -> RunningClient {
    RunningClient::start(
        KAFKA_IMAGE,
        &[
            "/opt/kafka/bin/kafka-verifiable-consumer.sh",
            "--bootstrap-server",
            &gateway.to_string(),
            "--topic",
            GROUP_TOPIC,
            "--group-id",
            "e2e-members",
            "--max-messages",
            &count.to_string(),
            "--verbose",
        ],
    )
}

/// Writes `RECORDS` to every partition of `GROUP_TOPIC`.
fn produce_round(gateway: SocketAddr) {
    for partition in 0..GROUP_TOPIC_PARTITIONS {
        produce_to_partition(gateway, GROUP_TOPIC, partition, &RECORDS);
    }
}

/// The partitions a `partitions_assigned` event hands out, sorted.
fn assigned(line: &str) -> Option<Vec<i64>> {
    let assignment = event(line, "partitions_assigned")?;
    let mut partitions: Vec<i64> = assignment["partitions"]
        .as_array()?
        .iter()
        .filter_map(|partition| partition["partition"].as_i64())
        .collect();
    partitions.sort_unstable();
    Some(partitions)
}

/// The partition a `partitions_assigned` event hands out, when it hands out exactly one.
fn assigned_one(line: &str) -> Option<i64> {
    match assigned(line)?.as_slice() {
        [partition] => Some(*partition),
        _ => None,
    }
}

/// The offset of every record a verifiable consumer printed, by partition, in the order read.
fn records_by_partition(output: &[String]) -> BTreeMap<i64, Vec<i64>> {
    let mut read: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for record in output.iter().filter_map(|line| event(line, "record_data")) {
        if let (Some(partition), Some(offset)) =
            (record["partition"].as_i64(), record["offset"].as_i64())
        {
            read.entry(partition).or_default().push(offset);
        }
    }
    read
}

/// #4530 acceptance: a member whose subscription and assignment carry more user data than the
/// default member cap, as a large Kafka Streams assignment does, fails to join on the defaults.
/// With a small subscription it joins, and the cap refuses its assignment in the `SyncGroup` of
/// the leader. It joins and receives its assignment once `IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES` raises
/// the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_member_user_data_over_the_default_cap_when_the_cap_is_raised_should_join() {
    let Some(server) = ready_server() else {
        return;
    };
    let Some(probe) = compile_probe("LargeAssignmentProbe") else {
        return;
    };
    let probe_dir = probe.path().to_str().expect("probe path is utf-8");
    let assignment = LARGE_USER_DATA_BYTES.to_string();
    let join = |gateway: SocketAddr, group: &str, subscription_bytes: usize| {
        run_client(
            KAFKA_IMAGE,
            &[
                "java",
                "-cp",
                "/opt/kafka/libs/*:/probe",
                "LargeAssignmentProbe",
                &gateway.to_string(),
                LARGE_ASSIGNMENT_TOPIC,
                group,
                &subscription_bytes.to_string(),
                &assignment,
            ],
            &[(probe_dir, "/probe")],
        )
        .expect_ran(&format!("java consumer in {group}"))
    };

    let defaults = start_bridged_gateway(&server, &[(LARGE_ASSIGNMENT_TOPIC, 1)]).await;
    let refused = join(defaults.addr, "e2e-large-defaults", LARGE_USER_DATA_BYTES);
    assert!(
        refused.contains("JOIN_FAILED") && refused.contains("join group"),
        "the default cap must refuse the subscription, got: {refused}"
    );
    let refused = join(defaults.addr, "e2e-large-assignment", 0);
    assert!(
        refused.contains("JOIN_FAILED") && refused.contains("Unexpected error from SyncGroup"),
        "the default cap must refuse the assignment, got: {refused}"
    );
    defaults.stop().await;

    let mut config = GatewayConfig::default();
    config.group.max_member_blob_bytes = 2 * LARGE_USER_DATA_BYTES;
    let raised = start_bridged_gateway_with(&server, &[], config).await;
    let joined = join(raised.addr, "e2e-large-raised", LARGE_USER_DATA_BYTES);
    let expected = format!("JOINED partitions=1 assignment_user_data={LARGE_USER_DATA_BYTES}");
    assert!(
        joined.lines().any(|line| line.trim() == expected),
        "a raised cap must admit the member and its assignment, got: {joined}"
    );
    raised.stop().await;
}
