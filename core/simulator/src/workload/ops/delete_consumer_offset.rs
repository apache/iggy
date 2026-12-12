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

//! `DeleteConsumerOffset` op. Namespace-routed with `AckLevel`.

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
                ack,
            })
        }
    }
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.delete_consumer_offset(input.ns, input.consumer_kind, input.consumer_id, input.ack)
}

#[must_use]
pub(crate) const fn classify_reply(_code: u32) -> Outcome {
    Outcome::Success
}

#[must_use]
pub(crate) const fn predicted_effect(input: &Input, outcome: Outcome) -> Effect {
    match outcome {
        Outcome::Success => Effect::OffsetDeleted {
            key: (input.ns, input.consumer_kind, input.consumer_id),
        },
    }
}
