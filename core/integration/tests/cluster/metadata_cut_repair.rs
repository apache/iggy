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

//! A voter that missed a metadata voter change catches up across the cut
//! through cut repair: it pulls the ops out of its epoch one at a time from a
//! node of the newer epoch, or installs that node's snapshot when the op left
//! its WAL.

use super::metadata_membership::{
    RECOVERY_BOUND, await_output, await_voters, bind_learner, create_stream, logged_in,
    metadata_primary, promote,
};
use integration::iggy_harness;

const STATIC_NODES: [u8; 3] = [0, 1, 2];
const GROWN_NODES: [u8; 5] = [0, 1, 2, 3, 4];
/// With `metadata.journal_slots = 256`, a node starts a checkpoint once its
/// commit is this many ops past its last one.
const CHECKPOINT_EVERY: u64 = 128;

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-cut-repair-test-secret-0123456789abcdef",
        metadata.journal_slots = "256"
    )
)]
async fn given_a_voter_behind_a_checkpoint_when_the_cut_lands_above_it_should_enter_the_target_epoch(
    harness: &mut TestHarness,
) {
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let writer = logged_in(harness, usize::from(primary)).await;
    bind_learner(harness, &writer, 3).await;
    bind_learner(harness, &writer, 4).await;
    let returning = (primary + 1) % 3;
    harness
        .stop_node(usize::from(returning))
        .expect("stop a voter");
    // The donors checkpoint below the voter change and keep the ops above
    // the checkpoint, so the returning voter installs a snapshot and then
    // pulls the op right above it.
    for op in 0..CHECKPOINT_EVERY + 16 {
        create_stream(&writer, &format!("below-cut-{op}")).await;
    }
    promote(&writer, &[3, 4], primary).await;
    await_voters(&writer, &GROWN_NODES).await;
    let before = harness.node(usize::from(returning)).stdout_plain();
    harness
        .start_node(usize::from(returning))
        .expect("boot the returning voter");
    await_output(
        harness,
        returning,
        &before,
        "metadata state transfer installed",
    )
    .await;
    await_output(
        harness,
        returning,
        &before,
        "entered metadata configuration epoch",
    )
    .await;
    await_output(harness, returning, &before, RECOVERY_BOUND).await;
    for node in [3, 4] {
        harness.stop_node(node).expect("stop a promoted voter");
    }
    create_stream(&writer, "with-the-returned-voter").await;
}
