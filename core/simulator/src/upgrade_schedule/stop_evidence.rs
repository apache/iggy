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

use iggy_binary_protocol::primitives::cluster::WireClusterBlocker;

use super::{
    Cluster, NODES, Patience, ROLLING_SEEDS, SETTLE_STEPS, Topology, Violation,
    live_partition_primary,
};

/// Two persisted sends a second for 40 s, past the 30 s in-sync lag limit.
const SENDS: usize = 80;
const STEPS_BETWEEN_SENDS: usize = 50;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stall {
    Healthy,
    /// The partition logs of the copy cannot sync, its metadata log can.
    PartitionLog,
    /// Neither log of the copy can sync.
    WholeDisk,
}

#[test]
fn given_a_partition_log_that_cannot_sync_when_assessed_should_refuse_the_stop() {
    let (mut cluster, stopped) = sent_through(Stall::PartitionLog);
    let violation = assessed_stop(&mut cluster, stopped)
        .expect_err("a copy that cannot persist its sends must hold the stop");
    assert_refused(&cluster, stopped, &violation);
}

#[test]
fn given_healthy_partition_logs_when_assessed_should_allow_the_stop_and_keep_committing() {
    let (mut cluster, stopped) = sent_through(Stall::Healthy);
    assessed_stop(&mut cluster, stopped).unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .stop(stopped)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let namespace = cluster.namespaces[0];
    cluster
        .send(namespace)
        .unwrap_or_else(|violation| cluster.fail(&violation));
}

#[test]
fn given_a_copy_whose_whole_disk_cannot_sync_when_assessed_should_refuse_the_stop() {
    let (mut cluster, stopped) = sent_through(Stall::WholeDisk);
    let violation = assessed_stop(&mut cluster, stopped)
        .expect_err("a copy that cannot sync its metadata log must hold the stop");
    assert_refused(&cluster, stopped, &violation);
}

/// Stall the third copy of the first partition as `stall` says and send to
/// that partition for longer than the in-sync lag limit. Returns the copy
/// that is neither the primary nor stalled, the node the test stops.
fn sent_through(stall: Stall) -> (Cluster, u8) {
    let mut cluster = Cluster::build(ROLLING_SEEDS[4], Patience::Settle, Topology::Checkpointing);
    cluster
        .await_caught_up(&[], SETTLE_STEPS)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let namespace = cluster.namespaces[0];
    let primary = live_partition_primary(&cluster.sim, namespace).expect("partition primary");
    let stopped = (primary + 1) % NODES;
    let stalled = &cluster.sim.replicas[usize::from((primary + 2) % NODES)];
    if stall != Stall::Healthy {
        stalled.partition_storage.pause_file_syncs();
    }
    if stall == Stall::WholeDisk {
        stalled.metadata_journal.hold_syncs();
    }
    for _ in 0..SENDS {
        cluster
            .send(namespace)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        for _ in 0..STEPS_BETWEEN_SENDS {
            cluster.sim.step();
        }
    }
    (cluster, stopped)
}

fn assessed_stop(cluster: &mut Cluster, node: u8) -> Result<(), Violation> {
    let window = cluster.open_window(node)?;
    cluster.patience = Patience::Refusal;
    cluster.await_safe_stop(node, window)
}

fn assert_refused(cluster: &Cluster, stopped: u8, violation: &Violation) {
    assert!(
        matches!(
            violation,
            Violation::StopNeverSafe {
                node,
                assessment: Some((_, WireClusterBlocker::UnavailableVoter)),
            } if *node == stopped
        ),
        "{violation:?}: {}",
        cluster.describe()
    );
}
