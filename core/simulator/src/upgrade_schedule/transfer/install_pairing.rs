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

use consensus::{MetadataHandle, StateTransferStage};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::activation::{ActivationPhase, TARGET_RELEASE_LEVEL};

use crate::Simulator;
use crate::upgrade_schedule::{
    Cluster, NODES, SETTLE_STEPS, Topology, Violation, isolate, metadata_primary, step_until,
};

/// The ops a quiet group may commit past the barrier while the cut-off
/// backup waits, before the test gives up on a checkpoint at the last op.
const FILLER_OPS: usize = 300;

/// Large enough that a checkpoint job, which captures at the op that
/// starts it, runs before the journal reaches its margin.
const JOURNAL_SLOTS: usize = 256;

/// A backup that missed the metadata barrier installs a state transfer whose
/// superblock write fails once. The install accepts that failure, so the
/// pairing is owed. With no metadata op after the install, only the
/// activation's forced checkpoint job can write it, and that job must retry
/// the pairing rather than count itself failed forever.
#[test]
fn given_an_install_with_one_failed_superblock_write_when_the_group_is_quiet_should_finish_the_activation()
 {
    let mut cluster = Cluster::start_ordered_activation(0x5EED_1661, Topology::Checkpointing);
    let primary = metadata_primary(&cluster.sim).expect("activation coordinator");
    let backup = (primary + 1) % NODES;

    assert!(
        step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
            activation_phase(sim, primary) == Some(ActivationPhase::DispatchAuthorized)
        }),
        "the activation never authorized its dispatch: {}",
        cluster.describe()
    );
    isolate(&mut cluster.sim, backup, true);
    cluster.sim.set_metadata_journal_slots(JOURNAL_SLOTS);

    // Each refused catalog change still commits an op. Stop once the donor's
    // durable checkpoint sits at its last op and past the backup's repair
    // range, so the install leaves nothing to repair above it.
    let mut quiet = false;
    for _ in 0..FILLER_OPS {
        if donor_checkpoint_at_head(&cluster.sim, primary, backup) {
            quiet = true;
            break;
        }
        let request = cluster.client.create_stream("quiet-activation");
        let _: Result<_, Violation> = cluster.submit(None, &request, "filler op");
        for _ in 0..200 {
            cluster.sim.step();
        }
    }
    assert!(
        quiet,
        "the donor never checkpointed at its last op: {}",
        cluster.describe()
    );

    isolate(&mut cluster.sim, backup, false);
    let receiver = usize::from(backup);
    assert!(
        step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
            sim.metadata_consensus(receiver).is_some_and(|consensus| {
                consensus.state_transfer_stage() != StateTransferStage::Idle
            })
        }),
        "the cut-off backup never started a state transfer: {}",
        cluster.describe()
    );
    cluster.sim.replicas[receiver].superblock.set_fail_writes();
    assert!(
        step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
            sim.metadata_consensus(receiver).is_some_and(|consensus| {
                consensus.state_transfer_stage() == StateTransferStage::Idle
            })
        }),
        "the state transfer never ended: {}",
        cluster.describe()
    );
    cluster.sim.replicas[receiver]
        .superblock
        .clear_fail_writes();
    assert_eq!(
        cluster
            .sim
            .transfer_history
            .metadata_counts(backup)
            .nonempty_completions,
        1,
        "the install must accept the failed superblock write: {}",
        cluster.describe()
    );

    assert!(
        step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
            sim.replicas.iter().all(|replica| {
                replica.shards[0]
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .read(|state| state.cluster.activation.level() == TARGET_RELEASE_LEVEL)
            })
        }),
        "the activation stayed open after the install: {}",
        cluster.describe()
    );
}

fn activation_phase(sim: &Simulator, node: u8) -> Option<ActivationPhase> {
    sim.replicas[usize::from(node)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|state| {
            state
                .cluster
                .activation
                .active()
                .map(|activation| activation.phase)
        })
}

/// Whether `donor` committed nothing past its durable checkpoint and the
/// checkpoint evicted the op that `receiver` needs next.
fn donor_checkpoint_at_head(sim: &Simulator, donor: u8, receiver: u8) -> bool {
    let (Some(donor_consensus), Some(receiver_consensus)) = (
        sim.metadata_consensus(usize::from(donor)),
        sim.metadata_consensus(usize::from(receiver)),
    ) else {
        return false;
    };
    let Some(record) = sim.replicas[usize::from(donor)]
        .superblock
        .read_latest_sync()
    else {
        return false;
    };
    let Ok(state) = consensus::VsrState::try_from(record.as_slice()) else {
        return false;
    };
    let donor_metadata = sim.replicas[usize::from(donor)].shards[0].plane.metadata();
    state.checkpoint_op == donor_consensus.commit_min()
        && state.checkpoint_op > receiver_consensus.commit_min() + 1
        && !donor_metadata.checkpoint_running()
}
