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

use super::metadata_membership::metadata_primary;
use super::release_activation::{await_operation, registered_disks, submit_activation};
use std::collections::BTreeSet;
use std::ops::Range;
use std::str::FromStr;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::{ClusterNodeId, ClusterRequestId, MoveClusterPartition};
use integration::harness::TestHarness;
use tokio::time::{Instant, sleep};

pub(super) const MOVE_BUDGET: Duration = Duration::from_secs(90);
pub(super) const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Which node leads the target configuration first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FirstPrimary {
    /// The source primary, which the target keeps.
    Kept,
    /// The node the move adds, which stages the history as a learner first.
    Incoming,
}

/// One copy of a partition leaving `outgoing` for `incoming`.
#[derive(Debug, Clone)]
pub(super) struct PlannedMove {
    pub(super) request: MoveClusterPartition,
    pub(super) outgoing: u8,
    pub(super) incoming: u8,
    pub(super) target: BTreeSet<u8>,
    /// The partition directory under a node's data path.
    pub(super) directory: String,
}

pub(super) async fn create_topic(
    client: &impl Client,
    stream_name: &str,
    topic_name: &str,
    options: &TopicCreateOptions,
) -> (u32, u32) {
    let stream = Identifier::named(stream_name).expect("stream name");
    let topic = Identifier::named(topic_name).expect("topic name");
    if client
        .get_stream(&stream)
        .await
        .expect("read the stream")
        .is_none()
    {
        client
            .create_stream(stream_name, &StreamCreateOptions::default())
            .await
            .expect("create the stream");
    }
    client
        .create_topic(&stream, topic_name, options)
        .await
        .expect("create the topic");
    let stream_id = client
        .get_stream(&stream)
        .await
        .expect("read the stream")
        .expect("the stream exists")
        .id;
    let topic_id = client
        .get_topic(&stream, &topic)
        .await
        .expect("read the topic")
        .expect("the topic exists")
        .id;
    (stream_id, topic_id)
}

/// Selects an outgoing backup when the source has multiple copies.
pub(super) fn plan_move(
    harness: &TestHarness,
    (stream_id, topic_id): (u32, u32),
    partition_id: u32,
    copies: usize,
    primary: u8,
    first_primary: FirstPrimary,
) -> PlannedMove {
    let directory = format!("streams/{stream_id}/topics/{topic_id}/partitions/{partition_id}");
    let holders: BTreeSet<u8> = (0..harness.cluster_size())
        .filter(|node| harness.node(*node).data_path().join(&directory).exists())
        .map(|node| u8::try_from(node).expect("node id"))
        .collect();
    assert_eq!(
        holders.len(),
        copies,
        "partition {partition_id} lives on {holders:?}"
    );
    let cluster_size = u8::try_from(harness.cluster_size()).expect("cluster size");
    let incoming = (0..cluster_size)
        .find(|node| !holders.contains(node))
        .expect("one node holds no copy");
    let outgoing = holders
        .iter()
        .copied()
        .find(|node| *node != primary)
        .unwrap_or(primary);
    let target: BTreeSet<u8> = holders
        .iter()
        .copied()
        .filter(|node| *node != outgoing)
        .chain([incoming])
        .collect();
    let node_id = |node: u8| ClusterNodeId::try_from(node).expect("node id");
    PlannedMove {
        request: MoveClusterPartition {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: 0,
            stream_id,
            topic_id,
            partition_id,
            target_nodes: target.iter().copied().map(node_id).collect(),
            primary_node: node_id(match first_primary {
                FirstPrimary::Kept => primary,
                FirstPrimary::Incoming => incoming,
            }),
        },
        outgoing,
        incoming,
        target,
        directory,
    }
}

pub(super) async fn admit_move(
    client: &impl Client,
    request: &MoveClusterPartition,
) -> ClusterMutation {
    admitted(client, MOVE_BUDGET, async |revision| {
        client
            .move_cluster_partition(&MoveClusterPartition {
                expected_revision: revision,
                ..request.clone()
            })
            .await
    })
    .await
}

pub(super) async fn admitted<F, Attempt>(
    client: &impl Client,
    budget: Duration,
    attempt: F,
) -> ClusterMutation
where
    F: Fn(u64) -> Attempt,
    Attempt: Future<Output = Result<ClusterMutation, IggyError>>,
{
    let deadline = Instant::now() + budget;
    loop {
        let revision = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read the members")
            .revision;
        match attempt(revision).await {
            Ok(mutation) => return mutation,
            Err(IggyError::ClusterNodeStorageUnknown | IggyError::ClusterRevisionChanged) => {
                assert!(Instant::now() < deadline, "the change was never admitted");
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("change refused: {error}"),
        }
    }
}

pub(super) async fn await_move(harness: &TestHarness, planned: &PlannedMove) {
    let path = |node: u8| {
        harness
            .node(usize::from(node))
            .data_path()
            .join(&planned.directory)
    };
    let deadline = Instant::now() + MOVE_BUDGET;
    while path(planned.outgoing).exists() || !path(planned.incoming).exists() {
        assert!(
            Instant::now() < deadline,
            "partition {} never left node {} for node {}",
            planned.request.partition_id,
            planned.outgoing,
            planned.incoming
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Payloads contain the partition id and sequence number for independent readback.
pub(super) async fn send(
    client: &impl Client,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    payloads: Range<u32>,
) {
    let mut messages: Vec<IggyMessage> = payloads
        .map(|index| IggyMessage::from_str(&format!("{partition_id}-{index}")).expect("message"))
        .collect();
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        match client
            .send_messages(
                stream,
                topic,
                &Partitioning::partition_id(partition_id),
                &mut messages,
            )
            .await
        {
            Ok(_) => return,
            Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("send to partition {partition_id}: {error}"),
        }
    }
}

pub(super) async fn expect_messages(
    client: &impl Client,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    count: u32,
) {
    let deadline = Instant::now() + MOVE_BUDGET;
    let mut strategy = PollingStrategy::offset(0);
    let mut received = 0;
    loop {
        let polled = client
            .poll_messages(
                stream,
                topic,
                partition_id,
                &Consumer::default(),
                &strategy,
                PollOptions {
                    count: count - received + 1,
                    ..PollOptions::default()
                },
            )
            .await;
        if let Ok(polled) = polled
            && !polled.messages.is_empty()
        {
            for message in &polled.messages {
                assert_eq!(message.header.offset, u64::from(received));
                assert_eq!(
                    message.payload.as_ref(),
                    format!("{partition_id}-{received}").as_bytes()
                );
                received += 1;
            }
            assert!(
                received <= count && polled.current_offset < u64::from(count),
                "partition {partition_id} holds more messages than sent"
            );
            if received == count {
                return;
            }
            // A byte-limited reply can end before the committed offset.
            strategy = polled.continuation();
            continue;
        }
        assert!(
            Instant::now() < deadline,
            "partition {partition_id} served {received} of {count} messages"
        );
        sleep(POLL_INTERVAL).await;
    }
}

pub(super) async fn expect_offset(
    client: &impl Client,
    consumer: &Consumer,
    (stream, topic): (&Identifier, &Identifier),
    partition_id: u32,
    stored_offset: u64,
) {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        if let Ok(Some(offset)) = client
            .get_consumer_offset(consumer, stream, topic, Some(partition_id))
            .await
            && offset.stored_offset == stored_offset
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the stored consumer offset of partition {partition_id} never came back"
        );
        sleep(POLL_INTERVAL).await;
    }
}

pub(super) async fn movement(client: &impl Client, operation_id: u64) -> ClusterGroupMovement {
    let operation = client
        .get_cluster_operation(
            ClusterOperationSelector::Operation(operation_id),
            &PageQuery::default(),
        )
        .await
        .expect("read the move");
    let [group] = operation.groups.items.as_slice() else {
        panic!(
            "move {operation_id} pages one group: {:?}",
            operation.groups
        );
    };
    group.movement.clone().expect("the move's group movement")
}

pub(super) async fn expect_single_move(client: &impl Client, operation_id: u64) {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let moved = movement(client, operation_id).await;
        if moved.phase == ClusterGroupMovePhase::Completed {
            assert_eq!(moved.target_epoch, 1, "move {operation_id}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "move {operation_id} never completed on this node: {moved:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
    let operation = client
        .get_cluster_operation(
            ClusterOperationSelector::Operation(operation_id),
            &PageQuery::default(),
        )
        .await
        .expect("read the move");
    assert_eq!(operation.kind, ClusterOperationKind::PartitionMove);
    assert_eq!(operation.state, ClusterOperationState::Completed);
    let namespace = operation.groups.items[0].namespace;
    let mut moves_of_group = Vec::new();
    for candidate in 1..=operation.revision {
        if let Ok(other) = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(candidate),
                &PageQuery::default(),
            )
            .await
            && other.kind == ClusterOperationKind::PartitionMove
            && other
                .groups
                .items
                .iter()
                .any(|group| group.namespace == namespace)
        {
            moves_of_group.push(candidate);
        }
    }
    assert_eq!(
        moves_of_group,
        [operation_id],
        "group {namespace} has one move record"
    );
}

pub(super) async fn activated_client(harness: &TestHarness) -> IggyClient {
    const VOTERS: [u8; 3] = [0, 1, 2];
    let client = harness.tcp_root_client().await.expect("root client");
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read members");
        if members.members.items.len() == VOTERS.len()
            && harness.all_servers().iter().all(|server| {
                registered_disks(server, members.revision)
                    .into_iter()
                    .eq(VOTERS)
            })
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "every voter must have a bound disk"
        );
        sleep(POLL_INTERVAL).await;
    }
    let primary = usize::from(metadata_primary(harness, &VOTERS).await);
    let client = harness
        .root_client_for_node(primary)
        .await
        .expect("primary client");
    let (_, activation) = submit_activation(&client).await;
    let _: ClusterOperation = await_operation(&client, activation.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    client
}
