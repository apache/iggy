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

use std::str::FromStr;
use std::time::Duration;

use iggy::prelude::*;
use integration::harness::TestHarness;
use integration::harness::disk::{leader_node_index_via, read_metadata_superblock_state};
use integration::iggy_harness;
use tokio::time::{Instant, sleep};

const STREAM_NAME: &str = "staggered-bootstrap-stream";
const TOPIC_NAME: &str = "staggered-bootstrap-topic";
const PARTITION_ID: u32 = 0;

/// Under the SDK's own `RESPONSE_READ_TIMEOUT` (30s), so this fires first and
/// names the failure rather than being shadowed by it.
const SEND_BUDGET: Duration = Duration::from_secs(20);
/// How long the late replica gets to show it has caught up.
const CONVERGE_BUDGET: Duration = Duration::from_secs(30);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);
const CONVERGENCE_POLL: Duration = Duration::from_millis(250);

fn message(payload: &str) -> IggyMessage {
    IggyMessage::from_str(payload).expect("build message")
}

#[iggy_harness(cluster_nodes = 3, manual_start)]
async fn given_blank_disks_when_replica_zero_starts_last_should_wait_for_it_then_reach_the_advertised_leader(
    harness: &mut TestHarness,
) {
    let stalled = harness
        .start_nodes(&[1, 2])
        .await
        .expect_err("blank disks need every voter");
    assert!(
        stalled
            .to_string()
            .contains("Timed out waiting for VSR cluster readiness"),
        "{stalled}"
    );
    for node in [1, 2] {
        assert!(
            read_metadata_superblock_state(&harness.node(node).data_path())
                .is_none_or(|state| state.commit_max == 0)
        );
    }
    harness.start_node(0).expect("start the final voter");
    await_login(harness, 1).await;
    let leader = leader_node_index_via(harness, 1).await;

    let setup = harness
        .root_client_for_node(leader)
        .await
        .expect("root client on the metadata leader");
    let created_stream = setup
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    let stream_id = Identifier::named(STREAM_NAME).expect("stream identifier");
    let created_topic = setup
        .create_topic(
            &stream_id,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    let topic_id = Identifier::named(TOPIC_NAME).expect("topic identifier");
    let partitioning = Partitioning::partition_id(PARTITION_ID);

    // The session follows metadata leadership; partition writes must reach
    // the independently assigned owner.
    let mut messages = vec![message("probe")];
    let accepted = tokio::time::timeout(
        SEND_BUDGET,
        setup.send_messages(&stream_id, &topic_id, &partitioning, &mut messages),
    )
    .await;
    assert!(
        matches!(accepted, Ok(Ok(_))),
        "node {leader} is advertised as the cluster leader, so a partition write sent there must \
         be accepted, got {accepted:?}"
    );

    // Local materialization requires applying CreateTopic and every preceding
    // metadata op. Normal commit processing can finish catch-up without a
    // repair-completion log, and an SDK read could redirect to another node.
    let late_data_path = harness.node(0).data_path();
    let partition_path = late_data_path.join(format!(
        "streams/{}/topics/{}/partitions/{PARTITION_ID}",
        created_stream.id, created_topic.id
    ));
    let deadline = Instant::now() + CONVERGE_BUDGET;
    loop {
        let adopted_view =
            read_metadata_superblock_state(&late_data_path).is_some_and(|state| state.view > 0);
        let caught_up = partition_path.is_dir();
        if adopted_view && caught_up {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the final voter did not adopt the view and materialize the partition"
        );
        sleep(CONVERGENCE_POLL).await;
    }
    harness.kill_node(leader).expect("stop the first primary");
    await_login(harness, (leader + 1) % harness.cluster_size()).await;
}

async fn await_login(harness: &TestHarness, node: usize) {
    let deadline = Instant::now() + CONVERGE_BUDGET;
    while !matches!(
        tokio::time::timeout(ATTEMPT_TIMEOUT, harness.root_client_for_node(node)).await,
        Ok(Ok(_))
    ) {
        assert!(
            Instant::now() < deadline,
            "node {node} cannot commit a login"
        );
        sleep(CONVERGENCE_POLL).await;
    }
}
