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

use super::common_move::{self, FirstPrimary, PlannedMove, admit_move, create_topic, send};
use iggy::prelude::*;
use integration::harness::{TestHarness, partition_primary};
use integration::iggy_harness;
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const STREAM_NAME: &str = "partition-release-stream";
const TOPIC_NAME: &str = "partition-release-topic";
const PARTITION_ID: u32 = 0;
const COPIES: usize = 3;
const MESSAGES: u32 = 20;
const BUDGET: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(200);

/// A confirmed move drops the donor from the committed assignment before the
/// donor releases its copy. On a single-shard donor the released copy must
/// reach the boot work set so the donor tears its files down and reports the
/// release; otherwise the move never completes.
#[iggy_harness(cluster_nodes = 4, server(sharding.cpu_allocation = "0..1"))]
async fn given_a_confirmed_move_when_the_donor_restarts_holding_its_released_copy_should_tear_it_down_and_report_the_release(
    harness: &mut TestHarness,
) {
    assert_donor_repairs_its_released_copy(harness).await;
}

/// The same repair on a donor with two shards. The partition directory is
/// shared across a node's shards, so only the shard that owns the namespace may
/// tear it down and report the release: a peer shard must not report first and
/// complete the move while the files are still on disk.
#[iggy_harness(cluster_nodes = 4, server(sharding.cpu_allocation = "2"))]
async fn given_a_two_shard_donor_when_it_restarts_holding_a_released_copy_should_release_only_from_the_owning_shard(
    harness: &mut TestHarness,
) {
    assert_donor_repairs_its_released_copy(harness).await;
}

async fn assert_donor_repairs_its_released_copy(harness: &mut TestHarness) {
    let setup = harness.tcp_root_client().await.expect("tcp root client");
    let (stream_id, topic_id) = create_topic(
        &setup,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(u32::try_from(COPIES).expect("copies fit u32")),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    send(&setup, &stream, &topic, PARTITION_ID, 0..MESSAGES).await;

    let directory = format!("streams/{stream_id}/topics/{topic_id}/partitions/{PARTITION_ID}");
    await_holders(harness, &directory).await;
    let primary = partition_primary(&setup, &stream, &topic, PARTITION_ID)
        .await
        .expect("route the partition");
    let planned = common_move::plan_move(
        harness,
        (stream_id, topic_id),
        PARTITION_ID,
        COPIES,
        primary,
        FirstPrimary::Kept,
    );
    let donor = planned.outgoing;
    let donor_dir = harness
        .node(usize::from(donor))
        .data_path()
        .join(&planned.directory);
    drop(setup);

    // With the donor down it cannot release its copy, so the move confirms,
    // settles every target, and then waits for a source release that never
    // comes while the donor is stopped.
    harness
        .stop_node(usize::from(donor))
        .expect("stop the donor before it releases its copy");
    let control = harness
        .root_client_for_node(usize::from(planned.incoming))
        .await
        .expect("a client of a node that stays up");
    let operation_id = admit_move(&control, &planned.request).await.operation_id;
    await_targets_settled(&control, operation_id, &planned).await;

    // The donor still holds its copy, so the cluster refuses to drop it as a
    // metadata voter and refuses to move the same partition again.
    assert!(
        donor_dir.exists(),
        "the donor lost its copy before it restarted"
    );
    expect_node_holds_copies(&control, donor, planned.incoming).await;
    expect_operation_active(&control, &planned).await;

    // The donor boots with the released copy still on disk. It must tear the
    // files down and only then report the release so the move completes.
    harness
        .restart_node(usize::from(donor))
        .expect("restart the donor so it boot-reconciles");
    await_release_repair(&control, operation_id, donor, &donor_dir).await;
}

/// Waits until `COPIES` nodes hold the partition directory, so the move planner
/// finds a stable set of holders.
async fn await_holders(harness: &TestHarness, directory: &str) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let held = (0..harness.cluster_size())
            .filter(|node| harness.node(*node).data_path().join(directory).exists())
            .count();
        if held == COPIES {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "only {held} of {COPIES} nodes hold the partition directory"
        );
        sleep(POLL).await;
    }
}

/// Waits for the move to confirm with every target settled while the donor has
/// not released, the state a boot reconcile must repair.
async fn await_targets_settled(control: &IggyClient, operation_id: u64, planned: &PlannedMove) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let moved = common_move::movement(control, operation_id).await;
        let witnesses: BTreeSet<u8> = moved
            .witnesses_present
            .iter()
            .map(|node| node.get())
            .collect();
        let released = moved
            .released_nodes
            .iter()
            .any(|node| node.get() == planned.outgoing);
        if moved.phase == ClusterGroupMovePhase::Confirmed
            && planned.target.iter().all(|node| witnesses.contains(node))
            && !released
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the move never confirmed with its targets settled: {moved:?}"
        );
        sleep(POLL).await;
    }
}

/// Asserts that removing the donor as a metadata voter is refused because it
/// still holds a copy of the moved partition.
async fn expect_node_holds_copies(control: &IggyClient, donor: u8, primary: u8) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let revision = members_revision(control).await;
        let removal = control
            .remove_metadata_voter(&RemoveMetadataVoter {
                request_id: ClusterRequestId::generate().expect("request id"),
                expected_revision: revision,
                node: node_id(donor),
                primary_node: node_id(primary),
            })
            .await;
        match removal {
            Err(IggyError::ClusterNodeHoldsCopies) => return,
            Err(IggyError::ClusterRevisionChanged | IggyError::ClusterNodeStorageUnknown) => {}
            other => panic!("removing the donor while it holds its copy returned {other:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "the donor was never reported as holding copies"
        );
        sleep(POLL).await;
    }
}

/// Asserts that a second move of the same partition is refused while the first
/// move is still active.
async fn expect_operation_active(control: &IggyClient, planned: &PlannedMove) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let revision = members_revision(control).await;
        let again = control
            .move_cluster_partition(&MoveClusterPartition {
                request_id: ClusterRequestId::generate().expect("request id"),
                expected_revision: revision,
                ..planned.request.clone()
            })
            .await;
        match again {
            Err(IggyError::ClusterOperationActive) => return,
            Err(IggyError::ClusterRevisionChanged | IggyError::ClusterNodeStorageUnknown) => {}
            other => panic!("a second move of the partition returned {other:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "the second move of the partition was never refused as active"
        );
        sleep(POLL).await;
    }
}

/// Waits for the restarted donor to repair, checking throughout that the
/// release is never reported while the released files are still on disk.
async fn await_release_repair(
    control: &IggyClient,
    operation_id: u64,
    donor: u8,
    donor_dir: &Path,
) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let moved = common_move::movement(control, operation_id).await;
        let released = moved.released_nodes.iter().any(|node| node.get() == donor);
        let present = donor_dir.exists();
        assert!(
            !(released && present),
            "the donor reported its release while its released files were still on disk"
        );
        if moved.phase == ClusterGroupMovePhase::Completed {
            assert!(
                !present,
                "the move completed but the released files remain on the donor"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the donor never repaired its released copy: {moved:?}, files present: {present}"
        );
        sleep(POLL).await;
    }
}

async fn members_revision(control: &IggyClient) -> u64 {
    control
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the members")
        .revision
}

fn node_id(node: u8) -> ClusterNodeId {
    ClusterNodeId::try_from(node).expect("node id")
}
