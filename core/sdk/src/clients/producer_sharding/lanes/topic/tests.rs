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
use iggy_common::Identifier;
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
    random: u64,
}

impl Model {
    const PARTITIONS: u32 = 3;

    fn run(mut self, seed: u64) {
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
        let batch = ShardMessage {
            stream: Arc::new(Identifier::numeric(1).unwrap()),
            topic: Arc::new(Identifier::numeric(1).unwrap()),
            messages: Vec::new(),
            partitioning: None,
        };
        self.lookups.push(Numbered {
            seq,
            batch: ShardMessageWithPermit::new(batch, None),
        });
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
        let Some(batches) = self.lanes.start(start, 0) else {
            return;
        };
        for numbered in &batches {
            self.check_start(start, numbered.seq);
            let Stage::Waiting(target) = *self.stage(numbered) else {
                panic!("batch {} started twice", numbered.seq);
            };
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
            assert!(passes, "{target:?} of {seq} passed {stage:?} of {earlier}");
        }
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
    for seed in 1..=200_u64 {
        let model = Model {
            lanes: TopicLanes::default(),
            stages: Vec::new(),
            lookups: Vec::new(),
            ready: Vec::new(),
            writes: Vec::new(),
            random: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        };
        model.run(seed);
    }
}
