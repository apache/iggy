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

//! `DeleteSegments` op. Disabled at sample time.
//!
//! A partition op (`Operation::is_partition() == true`, see
//! `core/binary_protocol/src/consensus/operation.rs`), but the name-keyed
//! `Shadow` has no `(stream, topic) -> IggyNamespace` binding, so the
//! request can't route to a partition (wire namespace defaults to 0, the
//! metadata plane, which has no partition handler). Sampling returns
//! `None` until the shadow grows a topic-to-namespace index. The op stays
//! in `Action` and the dispatch table so the surface compiles and the v2.4
//! outcome expansion lands cleanly post-upgrade.

use iggy_binary_protocol::RoutedRequestHeader;
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;

use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub(crate) stream: String,
    pub(crate) topic: String,
    pub(crate) partition_id: u32,
    pub(crate) segments_count: u32,
}

#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Outcome {
    Success,
}

pub(crate) const OUTCOMES: &[Outcome] = &[Outcome::Success];

pub(crate) const fn sample(
    _shadow: &mut Shadow,
    _outcome: Outcome,
    _prng: &mut Xoshiro256PlusPlus,
    _options: &WorkloadOptions,
) -> Option<Input> {
    // Disabled until shadow grows a topic-to-namespace index. See module docs.
    None
}

#[must_use]
pub(crate) fn build_message(client: &SimClient, input: &Input) -> Message<RoutedRequestHeader> {
    client.delete_segments(
        &input.stream,
        &input.topic,
        input.partition_id,
        input.segments_count,
    )
}

#[must_use]
pub(crate) const fn classify_reply(_code: u32) -> Outcome {
    Outcome::Success
}

#[must_use]
pub(crate) const fn predicted_effect(_input: &Input, outcome: Outcome) -> Effect {
    match outcome {
        Outcome::Success => Effect::None,
    }
}
