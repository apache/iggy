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

//! `DeleteTopic` op. Targets `Ok` (a live topic), `StreamNotFound` (a
//! fabricated parent stream), or `TopicNotFound` (a live stream with a
//! fabricated topic).

use iggy_binary_protocol::RoutedRequestHeader;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

pub use metadata::stm::result::DeleteTopicResult as Outcome;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) stream: String,
    pub(crate) topic: String,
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
        Outcome::Ok => shadow
            .pick_topic_pair(prng)
            .map(|(stream, topic)| Input { stream, topic }),
        Outcome::StreamNotFound => Some(Input {
            stream: shadow.fabricate_absent_name("stream"),
            topic: shadow.fabricate_absent_name("topic"),
        }),
        Outcome::TopicNotFound => {
            let stream = shadow.pick_stream_name(prng)?;
            Some(Input {
                stream,
                topic: shadow.fabricate_absent_name("topic"),
            })
        }
        // The sim cluster has no geo peers, so it holds no shadow stream.
        Outcome::ShadowStreamReadOnly => None,
    }
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.delete_topic(&input.stream, &input.topic)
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
        Outcome::Ok => Effect::RemoveTopic {
            stream: input.stream.clone(),
            name: input.topic.clone(),
        },
        Outcome::StreamNotFound | Outcome::ShadowStreamReadOnly | Outcome::TopicNotFound => {
            Effect::None
        }
    }
}
