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

//! `StoreConsumerOffset` op. Samples only `Success`. PRNG draw order:
//!
//! 1. namespace pick
//! 2. `consumer_kind` range draw
//! 3. `consumer_id` range draw
//! 4. `offset` range draw
//! 5. `ack` ratio draw

use iggy_binary_protocol::{AckLevel, RoutedRequestHeader};
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::ops::sample_consumer_kind;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) ns: IggyNamespace,
    pub(crate) consumer_kind: u8,
    pub(crate) consumer_id: u32,
    pub(crate) offset: u64,
    pub(crate) ack: AckLevel,
}

#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Outcome {
    Success,
}

pub(crate) const OUTCOMES: &[Outcome] = &[Outcome::Success];

pub(crate) fn sample(
    shadow: &Shadow,
    outcome: Outcome,
    prng: &mut Xoshiro256PlusPlus,
    options: &WorkloadOptions,
) -> Option<Input> {
    match outcome {
        Outcome::Success => {
            let ns = shadow.pick_namespace(prng)?;
            let consumer_kind = sample_consumer_kind(prng);
            let consumer_id: u32 = prng.random_range(0..options.consumer_pool_size.max(1));
            // Draw against the configured ceiling, then clamp to committed
            // reality so the offset is reachable. Clamping post-draw keeps
            // the PRNG draw order (and determinism hash baseline) intact
            // while staying valid once the server validates offsets.
            let raw: u64 = prng.random_range(0..options.max_offset.max(1));
            let high = shadow.sends_committed(ns).max(1);
            let offset = raw % high;
            let f: f32 = prng.random();
            let ack = if f < options.ack_quorum_ratio {
                AckLevel::Quorum
            } else {
                AckLevel::NoAck
            };
            Some(Input {
                ns,
                consumer_kind,
                consumer_id,
                offset,
                ack,
            })
        }
    }
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.store_consumer_offset(
        input.ns,
        input.consumer_kind,
        input.consumer_id,
        input.offset,
        input.ack,
    )
}

#[must_use]
pub(crate) const fn classify_reply(_code: u32) -> Outcome {
    Outcome::Success
}

#[must_use]
pub(crate) const fn predicted_effect(input: &Input, outcome: Outcome) -> Effect {
    match outcome {
        Outcome::Success => Effect::OffsetStored {
            key: (input.ns, input.consumer_kind, input.consumer_id),
            value: input.offset,
        },
    }
}
