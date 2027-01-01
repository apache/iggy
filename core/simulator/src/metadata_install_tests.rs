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

//! Metadata state transfer installs that a fault cuts short or that meet a
//! log of an older view, each driven through a real cluster.

use super::partition_repair_driver_tests::step_until_true;
use super::stale_prepare_commit_tests::isolate;
use super::*;
use consensus::{StateTransferStage, Status};
use journal::Journal;

const STEPS_PER_CREATE: usize = 40;
const RECOVERY_STEPS: u32 = 20_000;

/// A primary cut off with requests in flight installs a checkpoint that
/// falls inside its stale suffix. The WAL rewrite that drops that suffix
/// fails after the pairing of the root is durable, which leaves the root
/// above the live state. Its donor then stops, and the only donor left
/// checkpointed below that root. The receiver must still catch up.
#[test]
fn given_a_failed_install_when_only_an_older_checkpoint_is_offered_should_catch_up() {
    const RECEIVER: u8 = 0;
    const DONOR: u8 = 1;
    const SURVIVOR: u8 = 2;
    const IN_FLIGHT: u128 = 16;
    /// More than the donor's 80, so that the survivor checkpoints at 26 and
    /// 51 while the donor does at 31 and 46.
    const SURVIVOR_JOURNAL_SLOTS: usize = 90;
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let mut sim = Simulator::with_checkpoints(
        3,
        1..=IN_FLIGHT + 1,
        packet::PacketSimulatorOptions {
            node_count: 3,
            client_count: u8::try_from(IN_FLIGHT + 1).expect("a client count"),
            seed: 0x5EED_1660,
            ..packet::PacketSimulatorOptions::default()
        },
        false,
        directory.path(),
    );
    sim.set_metadata_journal_slots(80);
    // Checkpoints are node-local. Another journal length on the survivor
    // places its checkpoints at other ops than the donor's.
    sim.replicas[usize::from(SURVIVOR)]
        .metadata_journal
        .set_slot_count(SURVIVOR_JOURNAL_SLOTS);
    let clients: Vec<SimClient> = (1..=IN_FLIGHT + 1).map(SimClient::new).collect();
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    let (client, writers) = clients.split_first().expect("clients");
    for sequence in 0..3 {
        create_stream(&mut sim, client, RECEIVER, &format!("warm-{sequence}"));
    }

    isolate(&mut sim, RECEIVER, true);
    submit_creates(&mut sim, RECEIVER, writers, "lost");
    for _ in 0..STEPS_PER_CREATE {
        sim.step();
    }
    let receiver_commit = metadata_commit(&sim, RECEIVER);
    let receiver_head = sim.replicas[usize::from(RECEIVER)]
        .metadata_journal
        .last_op()
        .expect("the stale suffix");
    assert!(receiver_head > receiver_commit + 1, "no stale suffix");
    let mut sequence = 0;
    while !(receiver_commit < checkpoint_op(&sim, DONOR)
        && checkpoint_op(&sim, DONOR) <= receiver_head
        && checkpoint_op(&sim, SURVIVOR) < checkpoint_op(&sim, DONOR)
        && snapshot_floor(&sim, SURVIVOR) > receiver_commit + 1)
    {
        assert!(
            sequence < 200,
            "no checkpoint of the donor fell inside the stale suffix above one of the survivor"
        );
        let primary = normal_primary(&sim, &[DONOR, SURVIVOR]).unwrap_or(DONOR);
        create_stream(&mut sim, client, primary, &format!("lag-{sequence}"));
        sequence += 1;
    }
    let donor_checkpoint = checkpoint_op(&sim, DONOR);

    isolate(&mut sim, RECEIVER, false);
    assert!(
        step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
            transfer_stage(sim, RECEIVER) == StateTransferStage::Fetching
        }),
        "the receiver never fetched a state transfer"
    );
    // The install drops an entry that the log of the receiver does not vouch
    // for, so it rewrites the WAL, and that rewrite fails.
    sim.replicas[usize::from(RECEIVER)]
        .metadata_journal
        .fail_next_truncate();
    assert!(
        step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
            transfer_stage(sim, RECEIVER) == StateTransferStage::Idle
                || transfer_stage(sim, RECEIVER) == StateTransferStage::AwaitingTarget
        }),
        "the install never ended"
    );
    sim.replica_crash(DONOR);
    assert!(
        metadata_commit(&sim, RECEIVER) < donor_checkpoint
            && checkpoint_op(&sim, RECEIVER) == donor_checkpoint,
        "the install did not stop between its durable root and its WAL cut"
    );

    assert!(
        step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
            sim.metadata_consensus(usize::from(SURVIVOR))
                .is_some_and(|consensus| consensus.status() == Status::Normal)
                && metadata_commit(sim, RECEIVER) >= metadata_commit(sim, SURVIVOR)
        }),
        "the receiver stayed at op {} below the survivor's {}",
        metadata_commit(&sim, RECEIVER),
        metadata_commit(&sim, SURVIVOR)
    );
    assert!(
        create_replies(
            &mut sim,
            client,
            &[RECEIVER, SURVIVOR],
            "after-the-failed-install"
        ),
        "a create after the failed install got no reply"
    );
}

/// The replica of `replicas` that leads a view in normal status.
fn normal_primary(sim: &Simulator, replicas: &[u8]) -> Option<u8> {
    replicas.iter().copied().find(|replica| {
        sim.metadata_consensus(usize::from(*replica))
            .is_some_and(|consensus| consensus.is_primary() && consensus.status() == Status::Normal)
    })
}

/// Whether a create of stream `name` from `client` gets a reply. The request
/// goes again to the running primary of `replicas` every 500 steps, since a
/// view change can drop it.
fn create_replies(sim: &mut Simulator, client: &SimClient, replicas: &[u8], name: &str) -> bool {
    let request = client.create_stream(name);
    let request_id = request.header().request;
    for _ in 0..RECOVERY_STEPS / 500 {
        if let Some(primary) = normal_primary(sim, replicas) {
            sim.submit_request(
                client.client_id(),
                primary,
                request.deep_copy().into_generic(),
            );
        }
        if (0..500).any(|_| {
            sim.step().iter().any(|reply| {
                reply.header().client == client.client_id() && reply.header().request == request_id
            })
        }) {
            return true;
        }
    }
    false
}

fn create_stream(sim: &mut Simulator, client: &SimClient, via: u8, name: &str) {
    sim.submit_request(
        client.client_id(),
        via,
        client.create_stream(name).into_generic(),
    );
    for _ in 0..STEPS_PER_CREATE {
        sim.step();
    }
}

/// One create of a stream named after `prefix` from each of `writers`,
/// submitted through `via` without waiting.
fn submit_creates(sim: &mut Simulator, via: u8, writers: &[SimClient], prefix: &str) {
    for (index, writer) in writers.iter().enumerate() {
        sim.submit_request(
            writer.client_id(),
            via,
            writer
                .create_stream(&format!("{prefix}-{index}"))
                .into_generic(),
        );
    }
}

fn metadata_commit(sim: &Simulator, replica: u8) -> u64 {
    sim.metadata_consensus(usize::from(replica))
        .map_or(0, consensus::VsrConsensus::commit_min)
}

fn snapshot_floor(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .snapshot_op()
}

fn transfer_stage(sim: &Simulator, replica: u8) -> StateTransferStage {
    sim.metadata_consensus(usize::from(replica))
        .map_or(StateTransferStage::Idle, |consensus| {
            consensus.state_transfer_stage()
        })
}

/// The op of the checkpoint that `replica`'s superblock pairs, `0` before
/// one is durable.
fn checkpoint_op(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)]
        .superblock
        .read_latest_sync()
        .and_then(|record| consensus::VsrState::try_from(record.as_slice()).ok())
        .map_or(0, |state| state.checkpoint_op)
}
