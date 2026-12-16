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

//! What a pass leaves behind for each way it can end early.

use super::*;

/// A removal may start and end while the store does not answer, and a
/// version stored after that brings the copy back.
#[test]
fn given_a_marker_read_without_an_answer_when_the_bound_passes_should_stop_the_pass_at_once() {
    let mut pass = WaitingPass::start();
    let last_moment = Duration::from_micros(1);
    pass.own.hung.set(true);

    assert!(pass.after(REMOVAL_CHECK_INTERVAL).is_none());
    let rest = REMOVAL_CHECK_BOUND.saturating_sub(REMOVAL_CHECK_INTERVAL + last_moment);
    assert!(pass.after(rest).is_none());
    let outcome = pass
        .after(last_moment)
        .expect("the pass waited for the read");

    assert!(!outcome.removing);
    assert!(outcome.error.is_some());
    assert_eq!(outcome.held, None, "the next pass reads the copy manifest");
    assert_eq!(
        outcome.removal_checked_at,
        Some(WaitingPass::STARTS_AT),
        "the partition stops reading the copy"
    );
}

/// The shard takes the end of a pass only with its next frame, which a full
/// inbox can hold back.
#[test]
fn given_a_job_that_queues_when_its_pass_stops_early_should_cancel_it_at_once() {
    for (ending, time) in [
        ("marker found", REMOVAL_CHECK_INTERVAL),
        ("no answer in time", REMOVAL_CHECK_BOUND),
        ("cancelled", Duration::ZERO),
    ] {
        let mut pass = WaitingPass::start();
        match ending {
            "marker found" => mark_removal(&pass.own),
            "no answer in time" => pass.own.hung.set(true),
            _ => pass.scope.cancel(),
        }
        let queued = pass.own.queued_scopes.take();
        assert_eq!(queued.len(), 1, "{ending}");

        let outcome = pass.after(time);

        assert!(
            outcome.is_some_and(|outcome| outcome.held.is_none()),
            "{ending}"
        );
        assert!(queued[0].is_cancelled(), "{ending}");
    }
}
