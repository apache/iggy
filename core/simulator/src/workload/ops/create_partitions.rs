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

//! `CreatePartitions` op.
//!
//! Targets `Ok` (live topic), `StreamNotFound` (fabricated parent stream), or
//! `TopicNotFound` (live stream, fabricated topic). `InvalidPartitionsCount`
//! not targeted (only reachable through partition-id overflow), and
//! `PartitionIdSpaceExhausted` needs `MAX_PARTITIONS` ids consumed under one
//! topic. A committed `Ok` grows the shadow's per-topic partition count, which
//! `delete_partitions` samples against.

use iggy_binary_protocol::RoutedRequestHeader;
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

pub use metadata::stm::result::CreatePartitionsResult as Outcome;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) stream: String,
    pub(crate) topic: String,
    pub(crate) partitions_count: u32,
}

pub(crate) const OUTCOMES: &[Outcome] =
    &[Outcome::Ok, Outcome::StreamNotFound, Outcome::TopicNotFound];

pub(crate) fn sample(
    shadow: &mut Shadow,
    outcome: Outcome,
    prng: &mut Xoshiro256PlusPlus,
    _options: &WorkloadOptions,
) -> Option<Input> {
    match outcome {
        Outcome::Ok => {
            let (stream, topic) = shadow.pick_topic_pair(prng)?;
            let partitions_count = 1 + prng.random_range(0..4u32);
            Some(Input {
                stream,
                topic,
                partitions_count,
            })
        }
        Outcome::StreamNotFound => {
            let stream = shadow.fabricate_absent_name("stream");
            let topic = shadow.fabricate_absent_name("topic");
            let partitions_count = 1 + prng.random_range(0..4u32);
            Some(Input {
                stream,
                topic,
                partitions_count,
            })
        }
        Outcome::TopicNotFound => {
            let stream = shadow.pick_stream_name(prng)?;
            let topic = shadow.fabricate_absent_name("topic");
            let partitions_count = 1 + prng.random_range(0..4u32);
            Some(Input {
                stream,
                topic,
                partitions_count,
            })
        }
        Outcome::InvalidPartitionsCount => {
            unreachable!("create_partitions does not target InvalidPartitionsCount")
        }
        Outcome::PartitionIdSpaceExhausted => {
            unreachable!("create_partitions does not target PartitionIdSpaceExhausted")
        }
        // The sim client never sets a replication factor, so admission and
        // apply agree on the member count.
        Outcome::PartitionResizeDisabled
        | Outcome::InvalidReplicationFactor
        // The sim cluster has no geo peers, so it holds no shadow stream.
        | Outcome::ShadowStreamReadOnly => None,
    }
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.create_partitions(&input.stream, &input.topic, input.partitions_count)
}

/// Decode committed `code` into this op's outcome.
///
/// # Panics
/// On an undeclared code; `on_reply` rejects unrecognized codes first.
#[must_use]
pub const fn classify_reply(code: u32) -> Outcome {
    Outcome::from_u32(code).expect("on_reply rejects unrecognized result codes before classify")
}

#[must_use]
pub(crate) fn predicted_effect(input: &Input, outcome: Outcome) -> Effect {
    match outcome {
        Outcome::Ok => Effect::AddPartitions {
            stream: input.stream.clone(),
            topic: input.topic.clone(),
            count: input.partitions_count,
        },
        Outcome::StreamNotFound
        | Outcome::ShadowStreamReadOnly
        | Outcome::TopicNotFound
        | Outcome::InvalidReplicationFactor
        | Outcome::InvalidPartitionsCount
        | Outcome::PartitionResizeDisabled
        | Outcome::PartitionIdSpaceExhausted => Effect::None,
    }
}
