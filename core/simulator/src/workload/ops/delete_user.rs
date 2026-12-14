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

//! `DeleteUser` op. Targets `Ok` (a live user) or `UserNotFound` (a fabricated
//! username).

use iggy_binary_protocol::RoutedRequestHeader;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

pub use metadata::stm::result::DeleteUserResult as Outcome;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) user: String,
}

pub(crate) const OUTCOMES: &[Outcome] = &[Outcome::Ok, Outcome::UserNotFound];

pub(crate) fn sample(
    shadow: &mut Shadow,
    outcome: Outcome,
    prng: &mut Xoshiro256PlusPlus,
    _options: &WorkloadOptions,
) -> Option<Input> {
    match outcome {
        Outcome::Ok => shadow.pick_user_name(prng).map(|user| Input { user }),
        Outcome::UserNotFound => Some(Input {
            user: shadow.fabricate_absent_name("user"),
        }),
        // Not a targeted outcome (absent from `OUTCOMES`); never sampled.
        Outcome::CannotDeleteUser => None,
    }
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.delete_user(&input.user)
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
        Outcome::Ok => Effect::RemoveUser {
            name: input.user.clone(),
        },
        // `CannotDeleteUser` is never targeted (the workload's users live at
        // slab id 1+, never root), but effects dispatch on the committed
        // outcome, so the arm is required: a rejected delete removes nothing.
        Outcome::UserNotFound | Outcome::CannotDeleteUser => Effect::None,
    }
}
