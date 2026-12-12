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

//! `UpdateTopic` op.
//!
//! Targets `Ok` (rename live topic to fresh name, sometimes also setting or
//! resetting the updatable options), `StreamNotFound` (fabricated parent
//! stream), or `TopicNotFound` (live stream, fabricated topic).
//! `NameAlreadyExists` not targeted.

use std::collections::BTreeSet;
use std::time::Duration;

use iggy_binary_protocol::RoutedRequestHeader;
use iggy_common::{IggyDuration, IggyExpiry, OptionKey, TopicUpdateOptions};
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

pub use metadata::stm::result::UpdateTopicResult as Outcome;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) stream: String,
    pub(crate) topic: String,
    pub(crate) new_name: String,
    /// Set beside the rename so replicas must agree on the canonical value.
    pub message_expiry: Option<IggyExpiry>,
    /// Reset beside the rename so replicas must agree on the default resolved at prepare.
    pub reset: BTreeSet<OptionKey>,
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
            let new_name = shadow.fresh_name("topic");
            let (message_expiry, reset) = match prng.random_range(0..3u8) {
                0 => (None, BTreeSet::new()),
                1 => {
                    let minutes = 1 + prng.random_range(0..60u64);
                    let expiry = IggyDuration::from(Duration::from_secs(minutes * 60));
                    (Some(IggyExpiry::ExpireDuration(expiry)), BTreeSet::new())
                }
                _ => (
                    None,
                    BTreeSet::from([OptionKey::MessageExpiry, OptionKey::MaxTopicSize]),
                ),
            };
            Some(Input {
                stream,
                topic,
                new_name,
                message_expiry,
                reset,
            })
        }
        Outcome::StreamNotFound => Some(Input {
            stream: shadow.fabricate_absent_name("stream"),
            topic: shadow.fabricate_absent_name("topic"),
            new_name: shadow.fresh_name("topic"),
            message_expiry: None,
            reset: BTreeSet::new(),
        }),
        Outcome::TopicNotFound => {
            let stream = shadow.pick_stream_name(prng)?;
            Some(Input {
                stream,
                topic: shadow.fabricate_absent_name("topic"),
                new_name: shadow.fresh_name("topic"),
                message_expiry: None,
                reset: BTreeSet::new(),
            })
        }
        Outcome::NameAlreadyExists => {
            unreachable!("update_topic does not target NameAlreadyExists")
        }
        Outcome::InvalidOptionValue | Outcome::OptionsBlockTooLarge => {
            unreachable!("the simulator only sends valid option values")
        }
        Outcome::InvalidTopicSize => {
            unreachable!("the simulator never sets an explicit max topic size")
        }
        Outcome::OptionNotUpdatable => {
            unreachable!("the simulator creates no geo topic, the one that refuses an update")
        }
        Outcome::ShadowStreamReadOnly => {
            unreachable!("the simulator has no geo peers, so it holds no shadow stream")
        }
    }
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.update_topic(
        &input.stream,
        &input.topic,
        &TopicUpdateOptions {
            name: Some(input.new_name.clone()),
            message_expiry: input.message_expiry,
            reset: input.reset.clone(),
            ..TopicUpdateOptions::default()
        },
    )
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
        Outcome::Ok => Effect::RenameTopic {
            stream: input.stream.clone(),
            old: input.topic.clone(),
            new: input.new_name.clone(),
        },
        Outcome::StreamNotFound
        | Outcome::InvalidTopicSize
        | Outcome::ShadowStreamReadOnly
        | Outcome::TopicNotFound
        | Outcome::NameAlreadyExists
        | Outcome::InvalidOptionValue
        | Outcome::OptionsBlockTooLarge
        | Outcome::OptionNotUpdatable => Effect::None,
    }
}
