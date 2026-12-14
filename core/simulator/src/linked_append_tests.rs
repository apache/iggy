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

//! Three replicas of a partition whose log a link feeds.
//!
//! The node hands the partition the batches another cluster stored, and
//! every replica must end with exactly those: the same offsets, timestamps
//! and checksums, each batch once, whatever the link delivers twice and
//! whichever replica leads.
//!
//! Nothing in a topic's metadata says that a link feeds its partitions yet,
//! so the simulator is told which ones it feeds and builds them so each
//! time, as boot does from a topic's options.
//!
//! No scenario ends in a state transfer: the simulator's partitions keep
//! their log in memory, and a transfer copies segment files.

use std::cell::Cell;
use std::rc::Rc;

use bytes::Bytes;
use consensus::{MetadataHandle, PartitionsHandle};
use futures::FutureExt;
use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
use iggy_common::PollingStrategy;
use partitions::{LinkedAppendError, LinkedGap, PollingArgs, PollingConsumer, linked_request};
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned, decode_batch_slice,
};
use server_common::sharding::IggyNamespace;

use crate::Simulator;
use crate::packet::PacketSimulatorOptions;
use crate::partition_repair_driver_tests::group_state;
use crate::stale_prepare_commit_tests::{isolate, primary_of};

const REPLICAS: u8 = 3;
/// Leads view 0.
const PRIMARY: u8 = 0;
const CLIENT_ID: u128 = 1;
/// Ticks the replicas get to elect a primary, or to all commit what one did.
const SETTLE_TICKS: usize = 5000;
/// The other cluster stamped its batches long before this one proposes them.
const ORIGIN_TIMESTAMP: u64 = 1_700_000_000_000_000;

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// Three replicas whose partition [`namespace`] a link feeds.
fn linked_cluster(seed: u64) -> Simulator {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::with_shards(
        usize::from(REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        PacketSimulatorOptions {
            node_count: REPLICAS,
            client_count: 1,
            seed,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.init_partition(namespace());
    sim.link_partition(namespace());
    sim
}

/// A batch of `count` messages as the other cluster stored it at
/// `base_offset`.
fn origin_batch(base_offset: u64, count: u32) -> Vec<u8> {
    let mut messages = IggyMessages::with_capacity(count as usize);
    for index in 0..count {
        let payload = Bytes::from(format!("origin-{base_offset}-{index}"));
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: u32::try_from(payload.len()).expect("a short payload"),
                ..Default::default()
            },
            payload,
            user_headers: None,
        });
    }
    let mut owned =
        SendMessagesOwned::from_messages(namespace(), &messages).expect("a valid batch");
    owned.header.base_offset = base_offset;
    owned.header.base_timestamp = ORIGIN_TIMESTAMP + base_offset;
    owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
    let mut batch = vec![0; BATCH_HEADER_SIZE];
    owned.header.encode_into(&mut batch);
    batch.extend_from_slice(&owned.blob);
    batch
}

/// Hand `batch` to `replica`, as its node does for the link, and return
/// what the entry answers at once.
fn hand_over(
    sim: &mut Simulator,
    replica: u8,
    batch: &[u8],
    gap: LinkedGap,
) -> Result<(), LinkedAppendError> {
    let shard = Rc::clone(sim.replicas[usize::from(replica)].partition_shard(namespace()));
    let incarnation = shard
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .expect("the replica hosts the group")
        .created_revision();
    let metadata_op = shard.plane.metadata().applied_frontier().get();
    let request =
        linked_request(namespace(), incarnation, metadata_op, batch).expect("a whole batch");
    let answer = Rc::new(Cell::new(None));
    let arrived = Rc::clone(&answer);
    sim.executor.spawn(async move {
        let outcome = shard
            .plane
            .partitions()
            .on_linked_request_with_reply(request, gap, None)
            .await;
        arrived.set(Some(outcome));
    });
    sim.run_pumps();
    answer
        .take()
        .expect("the entry answers without waiting for a commit")
}

fn settle(sim: &mut Simulator) {
    for _ in 0..SETTLE_TICKS {
        sim.step();
    }
}

/// Every byte a consumer can poll from `replica`, from offset 0 on. The
/// checksums of each batch are verified on the way.
fn log_of(sim: &mut Simulator, replica: u8) -> Vec<u8> {
    let mut log = Vec::new();
    let mut next_offset = 0;
    loop {
        let args = PollingArgs::new(PollingStrategy::offset(next_offset), 1_000, false);
        let poll = sim.poll_messages(
            usize::from(replica),
            namespace(),
            PollingConsumer::Consumer(1, 0),
            &args,
        );
        let (sender, receiver) = shard::channel(1);
        sim.executor.spawn(async move {
            let _: Result<(), _> = sender.try_send(poll.await);
        });
        sim.run_pumps();
        let fragments = receiver
            .recv()
            .now_or_never()
            .expect("poll completes")
            .expect("reply channel open")
            .expect("poll accepted");
        let polled: Vec<u8> = fragments
            .iter()
            .flat_map(|fragment| fragment.as_slice().iter().copied())
            .collect();
        let mut rest = polled.as_slice();
        let mut last_offset = None;
        while !rest.is_empty() {
            let batch = decode_batch_slice(rest).expect("a poll returns whole, valid batches");
            last_offset =
                Some(batch.header.base_offset + u64::from(batch.header.message_count) - 1);
            rest = &rest[batch.header.total_size()..];
        }
        let Some(last_offset) = last_offset else {
            return log;
        };
        log.extend_from_slice(&polled);
        next_offset = last_offset + 1;
    }
}

fn next_offset_of(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace())
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .expect("the replica hosts the group")
        .linked_next_offset()
}

/// Every replica holds exactly `batches`, as the other cluster stored them.
fn assert_all_hold(sim: &mut Simulator, batches: &[Vec<u8>]) {
    let expected = batches.concat();
    let last = decode_batch_slice(batches.last().expect("a batch")).expect("a valid batch");
    let next_offset = last.header.base_offset + u64::from(last.header.message_count);
    for replica in 0..REPLICAS {
        assert!(
            log_of(sim, replica) == expected,
            "replica {replica} does not hold the batches of the origin"
        );
        assert_eq!(
            next_offset_of(sim, replica),
            next_offset,
            "replica {replica}"
        );
    }
}

/// The replica that leads the view the majority reached without `absent`.
fn elected_without(sim: &Simulator, absent: u8) -> u8 {
    let witness = (0..REPLICAS)
        .find(|replica| *replica != absent)
        .expect("a group of three");
    let (_, view, ..) = group_state(sim, witness, namespace());
    assert!(view > 0, "the majority must have left view 0");
    let primary = primary_of(sim, witness, namespace(), view);
    assert_ne!(primary, absent);
    primary
}

#[test]
fn given_a_primary_change_when_the_link_hands_batches_over_again_should_append_each_once() {
    let mut sim = linked_cluster(0x11A4_0001);
    let batches = [
        origin_batch(0, 2),
        origin_batch(2, 3),
        origin_batch(5, 1),
        origin_batch(6, 2),
    ];
    for batch in &batches[..2] {
        assert_eq!(
            hand_over(&mut sim, PRIMARY, batch, LinkedGap::Refuse),
            Ok(())
        );
    }
    settle(&mut sim);

    // The primary takes a batch that no backup gets, and loses the group.
    isolate(&mut sim, PRIMARY, true);
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[2], LinkedGap::Refuse),
        Ok(())
    );
    settle(&mut sim);
    let primary = elected_without(&sim, PRIMARY);

    // The link cannot know what committed, so it starts over from a batch
    // the group holds. The new primary refuses that one and takes the rest.
    assert_eq!(
        hand_over(&mut sim, primary, &batches[1], LinkedGap::Refuse),
        Err(LinkedAppendError::RepeatsOffsets {
            base_offset: 2,
            next_offset: 5
        })
    );
    for batch in &batches[2..] {
        assert_eq!(
            hand_over(&mut sim, primary, batch, LinkedGap::Refuse),
            Ok(())
        );
    }
    isolate(&mut sim, PRIMARY, false);
    settle(&mut sim);

    assert_all_hold(&mut sim, &batches);
    assert_eq!(
        hand_over(&mut sim, primary, &batches[3], LinkedGap::Continue),
        Err(LinkedAppendError::RepeatsOffsets {
            base_offset: 6,
            next_offset: 8
        })
    );
}

#[test]
fn given_a_backup_that_crashed_when_it_rejoins_should_repair_to_the_batches_of_the_origin() {
    const BACKUP: u8 = 2;
    let mut sim = linked_cluster(0x11A4_0002);
    let batches = [
        origin_batch(0, 2),
        origin_batch(2, 1),
        origin_batch(100, 2),
        origin_batch(102, 3),
    ];
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[0], LinkedGap::Refuse),
        Ok(())
    );
    settle(&mut sim);

    sim.replica_crash(BACKUP);
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[1], LinkedGap::Refuse),
        Ok(())
    );
    // The origin dropped the offsets between, so the log continues above
    // them, which only the caller can allow.
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[2], LinkedGap::Refuse),
        Err(LinkedAppendError::SkipsOffsets {
            base_offset: 100,
            next_offset: 3
        })
    );
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[2], LinkedGap::Continue),
        Ok(())
    );
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[3], LinkedGap::Refuse),
        Ok(())
    );
    settle(&mut sim);
    sim.replica_restart(BACKUP);
    settle(&mut sim);

    assert_all_hold(&mut sim, &batches);
}

#[test]
fn given_a_log_that_starts_above_zero_when_its_primary_crashes_should_continue_it_on_every_replica()
{
    let mut sim = linked_cluster(0x11A4_0003);
    let batches = [
        origin_batch(1_000, 2),
        origin_batch(1_002, 1),
        origin_batch(1_003, 2),
    ];
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[0], LinkedGap::Refuse),
        Err(LinkedAppendError::SkipsOffsets {
            base_offset: 1_000,
            next_offset: 0
        })
    );
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[0], LinkedGap::Continue),
        Ok(())
    );
    assert_eq!(
        hand_over(&mut sim, PRIMARY, &batches[1], LinkedGap::Refuse),
        Ok(())
    );
    settle(&mut sim);
    assert_all_hold(&mut sim, &batches[..2]);

    sim.replica_crash(PRIMARY);
    settle(&mut sim);
    let primary = elected_without(&sim, PRIMARY);
    assert_eq!(
        hand_over(&mut sim, primary, &batches[0], LinkedGap::Continue),
        Err(LinkedAppendError::RepeatsOffsets {
            base_offset: 1_000,
            next_offset: 1_003
        })
    );
    assert_eq!(
        hand_over(&mut sim, primary, &batches[2], LinkedGap::Refuse),
        Ok(())
    );
    settle(&mut sim);
    sim.replica_restart(PRIMARY);
    settle(&mut sim);

    assert_all_hold(&mut sim, &batches);
}
