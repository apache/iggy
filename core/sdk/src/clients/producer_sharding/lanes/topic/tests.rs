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

use super::{Numbered, Start, TopicLanes};
use crate::clients::producer::SendTarget;
use crate::clients::producer_sharding::{ShardMessage, ShardMessageWithPermit};
use iggy_binary_protocol::batch::MAX_TIMESTAMP_DELTA_MICROS;
use iggy_common::{Identifier, IggyMessage, Partitioning, SendTransforms};
use std::sync::Arc;

/// Where the model of a [`TopicLanes`] has a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    LookedUp,
    Waiting(SendTarget),
    Writing(SendTarget),
    Written,
}

/// Routes, looks up, writes and moves batches of one topic in a random order, and checks each
/// start against the order that the batches must keep.
struct Model {
    lanes: TopicLanes,
    stages: Vec<Stage>,
    lookups: Vec<Numbered>,
    ready: Vec<Start>,
    writes: Vec<(Start, Vec<Numbered>)>,
    /// How many batches joined the write of an earlier one.
    merged: usize,
    random: u64,
}

impl Model {
    const PARTITIONS: u32 = 3;

    /// Returns how many batches joined the write of an earlier one.
    fn run(mut self, seed: u64) -> usize {
        const BATCHES: usize = 200;
        let mut steps = 0;
        while self.stages.len() < BATCHES
            || self.stages.iter().any(|stage| *stage != Stage::Written)
        {
            match self.random(4) {
                0 if self.stages.len() < BATCHES => self.route(),
                0 | 1 => self.look_up(),
                2 => self.start(),
                _ => self.end_write(),
            }
            steps += 1;
            assert!(steps < 200 * BATCHES, "seed {seed}: {:?}", self.stages);
        }
        assert!(self.lanes.is_empty(), "seed {seed}");
        self.merged
    }

    fn random(&mut self, bound: usize) -> usize {
        // xorshift64, so a failed seed fails again.
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        usize::try_from(self.random >> 32).unwrap() % bound
    }

    fn target(&mut self) -> SendTarget {
        let partitions_count = 2 + u32::try_from(self.random(2)).unwrap();
        let partition_id = u32::try_from(self.random(Self::PARTITIONS as usize)).unwrap();
        match self.random(10) {
            0 => SendTarget::Unknown,
            1..=3 => SendTarget::Partition(partition_id),
            4..=6 => SendTarget::Keyed {
                partition_id: partition_id % partitions_count,
                partitions_count,
            },
            _ => SendTarget::Picked {
                partition_id: partition_id % partitions_count,
                partitions_count,
            },
        }
    }

    fn route(&mut self) {
        let seq = self.stages.len() as u64;
        self.stages.push(Stage::LookedUp);
        self.lanes.arrive(seq);
        self.lookups.push(numbered(seq));
    }

    fn look_up(&mut self) {
        if self.lookups.is_empty() {
            return;
        }
        let index = self.random(self.lookups.len());
        let numbered = self.lookups.swap_remove(index);
        let target = self.target();
        *self.stage(&numbered) = Stage::Waiting(target);
        self.lanes.targeted(numbered, target);
    }

    fn start(&mut self) {
        self.ready.extend(self.lanes.take_ready());
        if self.ready.is_empty() {
            return;
        }
        let index = self.random(self.ready.len());
        let start = self.ready.swap_remove(index);
        let two_batches = 2 * numbered(0).batch.extent.size_bytes;
        let (merge_bytes_max, batches_max) =
            [(0, 1), (two_batches, 2), (u64::MAX, usize::MAX)][self.random(3)];
        let Some(batches) = self.lanes.start(start, merge_bytes_max) else {
            return;
        };
        assert!(batches.len() <= batches_max, "{} batches", batches.len());
        self.merged += batches.len() - 1;
        let first = *self.stage(&batches[0]);
        for numbered in &batches {
            self.check_start(start, numbered.seq);
            let Stage::Waiting(target) = *self.stage(numbered) else {
                panic!("batch {} started twice", numbered.seq);
            };
            assert_eq!(first, Stage::Waiting(target), "one write, two targets");
            *self.stage(numbered) = Stage::Writing(target);
        }
        self.writes.push((start, batches));
    }

    fn end_write(&mut self) {
        if self.writes.is_empty() {
            return;
        }
        let index = self.random(self.writes.len());
        let (start, batches) = self.writes.swap_remove(index);
        let counted = matches!(
            *self.stage(&batches[0]),
            Stage::Writing(SendTarget::Keyed { .. } | SendTarget::Picked { .. })
        );
        if let Start::Partition(partition_id) = start
            && counted
            && self.random(4) == 0
        {
            let moved = self.lanes.reroute(partition_id, batches);
            for numbered in &moved {
                *self.stage(numbered) = Stage::LookedUp;
            }
            self.lookups.extend(moved);
        } else {
            for numbered in &batches {
                *self.stage(numbered) = Stage::Written;
            }
            self.lanes.finish(start);
        }
    }

    fn stage(&mut self, numbered: &Numbered) -> &mut Stage {
        &mut self.stages[usize::try_from(numbered.seq).unwrap()]
    }

    fn check_start(&self, start: Start, seq: u64) {
        let seq = usize::try_from(seq).unwrap();
        let Stage::Waiting(target) = self.stages[seq] else {
            panic!("batch {seq} is not waiting");
        };
        let in_flight =
            |other: &(Start, Vec<Numbered>)| other.0 == start || other.0 == Start::Alone;
        assert!(!self.writes.iter().any(in_flight), "{start:?} is busy");
        for (earlier, stage) in self.stages[..seq].iter().enumerate() {
            let passes = match *stage {
                Stage::Written => true,
                Stage::LookedUp => false,
                Stage::Waiting(other) => !holds(other, target),
                Stage::Writing(other) => !holds(other, target) || same_lane(other, target),
            };
            let passes = passes
                && match (*stage, start) {
                    (Stage::Waiting(other), Start::Partition(id)) => !goes_to(other, id),
                    _ => true,
                };
            assert!(passes, "{target:?} of {seq} passed {stage:?} of {earlier}");
        }
    }
}

/// Whether a batch with `target` can be written to `partition_id` only.
const fn goes_to(target: SendTarget, partition_id: u32) -> bool {
    match target {
        SendTarget::Partition(id)
        | SendTarget::Keyed {
            partition_id: id, ..
        } => id == partition_id,
        SendTarget::Picked { .. } | SendTarget::Unknown => false,
    }
}

/// Whether a batch with `target` must not start before an earlier batch with `other`.
fn holds(other: SendTarget, target: SendTarget) -> bool {
    match (other, target) {
        (SendTarget::Unknown, _) | (_, SendTarget::Unknown) => true,
        (SendTarget::Picked { .. }, _) | (_, SendTarget::Picked { .. }) => false,
        (
            SendTarget::Keyed {
                partitions_count: one,
                ..
            },
            SendTarget::Keyed {
                partitions_count: two,
                ..
            },
        ) if one != two => true,
        _ => same_lane(other, target),
    }
}

fn same_lane(one: SendTarget, other: SendTarget) -> bool {
    let lane = |target| match target {
        SendTarget::Partition(partition_id) | SendTarget::Keyed { partition_id, .. } => {
            Some(partition_id)
        }
        SendTarget::Unknown | SendTarget::Picked { .. } => None,
    };
    lane(one).is_some() && lane(one) == lane(other)
}

#[test]
fn given_batches_in_any_order_of_events_when_they_are_scheduled_should_write_each_once_in_order() {
    let mut merged = 0;
    for seed in 1..=200_u64 {
        let model = Model {
            lanes: TopicLanes::default(),
            stages: Vec::new(),
            lookups: Vec::new(),
            ready: Vec::new(),
            writes: Vec::new(),
            merged: 0,
            random: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        };
        merged += model.run(seed);
    }
    assert!(merged > 0, "no seed merged batches");
}

#[test]
fn given_a_keyed_batch_that_waits_for_an_older_count_when_a_balanced_batch_comes_should_not_pass_it()
 {
    const KEYED: u64 = 1;
    let mut lanes = TopicLanes::default();
    let targets = [
        keyed(0, 1),
        keyed(1, 2),
        SendTarget::Picked {
            partition_id: 1,
            partitions_count: 2,
        },
    ];

    assert_eq!(route(&mut lanes, 0, targets[0]), [Start::Partition(0)]);
    assert_eq!(started(&mut lanes, 0), [0]);
    assert_eq!(route(&mut lanes, KEYED, targets[1]), []);
    assert_eq!(route(&mut lanes, 2, targets[2]), []);
    lanes.finish(Start::Partition(0));

    let mut ready = lanes.take_ready();
    ready.sort_unstable_by_key(|start| *start == Start::Partition(0));
    assert_eq!(ready, [Start::Partition(1), Start::Partition(0)]);
    let writes = [started(&mut lanes, 1), started(&mut lanes, 0)];
    drop(lanes);
    assert_eq!(writes, [[KEYED], [2]]);
}

/// The writes that can start once batch `seq` goes to `target`.
fn route(lanes: &mut TopicLanes, seq: u64, target: SendTarget) -> Vec<Start> {
    lanes.arrive(seq);
    lanes.targeted(numbered(seq), target);
    lanes.take_ready()
}

// A batch out of reroutes would prevent the others from retrying.
#[test]
fn given_keys_of_one_partition_when_their_reroutes_differ_should_not_share_a_write() {
    for (counts, writes) in [([1, 1], vec![vec![0, 1]]), ([2, 1], vec![vec![0], vec![1]])] {
        let batches = (0..).zip([("a", counts[0]), ("b", counts[1])]);
        let batches = batches.map(|(seq, (key, reroutes))| {
            let mut numbered = numbered(seq);
            numbered.batch.inner.partitioning =
                Some(Arc::new(Partitioning::messages_key_str(key).unwrap()));
            numbered.batch.reroutes = reroutes;
            numbered
        });
        assert_eq!(merged_writes(batches, u64::MAX), writes);
    }
}

// One of them would be encrypted twice, or not at all.
#[test]
fn given_keys_of_one_partition_when_only_one_was_transformed_should_not_share_a_write() {
    let transforms = [Some(SendTransforms::default()), None];
    let batches = (0..).zip(transforms).map(|(seq, transforms)| {
        let mut numbered = numbered(seq);
        numbered.batch.transforms = transforms;
        numbered
    });

    assert_eq!(merged_writes(batches, u64::MAX), [vec![0], vec![1]]);
}

#[test]
fn given_keys_of_one_partition_when_their_timestamps_lie_too_far_apart_should_not_share_a_write() {
    const OLD: u64 = 1_000;
    const LAST: u64 = OLD + MAX_TIMESTAMP_DELTA_MICROS;
    for (timestamps, writes) in [
        (vec![OLD, LAST], vec![vec![0, 1]]),
        (vec![OLD, LAST + 1], vec![vec![0], vec![1]]),
        (vec![LAST + 1, OLD], vec![vec![0], vec![1]]),
        // Each is close enough to the first, but the last two are not to each other.
        (vec![LAST, OLD, LAST + 1], vec![vec![0, 1], vec![2]]),
    ] {
        let batches = (0..).zip(timestamps).map(|(seq, timestamp)| {
            let mut message = IggyMessage::from("x");
            message.header.origin_timestamp = timestamp;
            let batch = ShardMessage {
                messages: vec![message],
                ..numbered(seq).batch.inner
            };
            Numbered {
                seq,
                batch: ShardMessageWithPermit::new(batch, None),
            }
        });
        assert_eq!(merged_writes(batches, u64::MAX), writes);
    }
}

#[test]
fn given_keys_of_one_partition_when_a_write_reaches_the_size_limit_should_leave_the_rest_for_the_next()
 {
    let two_batches = 2 * numbered(0).batch.extent.size_bytes;
    for (merge_bytes_max, writes) in [
        (two_batches, vec![vec![0, 1], vec![2]]),
        (two_batches - 1, vec![vec![0], vec![1], vec![2]]),
    ] {
        let batches = (0..3).map(numbered);
        assert_eq!(merged_writes(batches, merge_bytes_max), writes);
    }
}

/// The batches of each write when keys send all `batches` to partition 0, with merges of up to
/// `merge_bytes_max` bytes.
fn merged_writes(batches: impl Iterator<Item = Numbered>, merge_bytes_max: u64) -> Vec<Vec<u64>> {
    let mut lanes = TopicLanes::default();
    for numbered in batches {
        lanes.arrive(numbered.seq);
        lanes.targeted(numbered, keyed(0, 1));
    }
    let mut writes = Vec::new();
    while let Some(write) = lanes.start(Start::Partition(0), merge_bytes_max) {
        writes.push(write.iter().map(|numbered| numbered.seq).collect());
        lanes.finish(Start::Partition(0));
    }
    drop(lanes);
    writes
}

/// The batches of the write that starts in `partition_id`.
fn started(lanes: &mut TopicLanes, partition_id: u32) -> Vec<u64> {
    lanes
        .start(Start::Partition(partition_id), 0)
        .unwrap()
        .into_iter()
        .map(|numbered| numbered.seq)
        .collect()
}

const fn keyed(partition_id: u32, partitions_count: u32) -> SendTarget {
    SendTarget::Keyed {
        partition_id,
        partitions_count,
    }
}

fn numbered(seq: u64) -> Numbered {
    let batch = ShardMessage {
        stream: Arc::new(Identifier::numeric(1).unwrap()),
        topic: Arc::new(Identifier::numeric(1).unwrap()),
        messages: Vec::new(),
        partitioning: None,
    };
    Numbered {
        seq,
        batch: ShardMessageWithPermit::new(batch, None),
    }
}
