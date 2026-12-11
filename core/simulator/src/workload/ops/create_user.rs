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

//! `CreateUser` op. Targets `Ok` (fresh username) or `UserAlreadyExists` (a
//! live username from the shadow). Status fixed at 1 (Active).

use iggy_binary_protocol::RoutedRequestHeader;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

pub use metadata::stm::result::CreateUserResult as Outcome;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) status: u8,
}

pub(crate) const OUTCOMES: &[Outcome] = &[Outcome::Ok, Outcome::UserAlreadyExists];

pub(crate) fn sample(
    shadow: &mut Shadow,
    outcome: Outcome,
    prng: &mut Xoshiro256PlusPlus,
    _options: &WorkloadOptions,
) -> Option<Input> {
    let username = match outcome {
        Outcome::Ok => shadow.fresh_name("user"),
        Outcome::UserAlreadyExists => shadow.pick_user_name(prng)?,
        // Not targeted outcomes (absent from `OUTCOMES`); the shadow only ever
        // mints in-bounds names, and the sim client never sends an options
        // or a permissions block.
        Outcome::InvalidUsername
        | Outcome::StreamNotFound
        | Outcome::TopicNotFound
        | Outcome::InvalidOptionValue => return None,
    };
    Some(Input {
        password: format!("pw-{username}"),
        username,
        status: 1,
    })
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.create_user(&input.username, &input.password, input.status)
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
        Outcome::Ok => Effect::AddUser {
            name: input.username.clone(),
        },
        Outcome::UserAlreadyExists
        | Outcome::InvalidUsername
        | Outcome::StreamNotFound
        | Outcome::TopicNotFound
        | Outcome::InvalidOptionValue => Effect::None,
    }
}
