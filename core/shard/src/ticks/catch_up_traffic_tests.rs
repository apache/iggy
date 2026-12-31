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

use super::backed_off_retry_ticks;
use partitions::{REPAIR_RETRY_BACKOFF_SHIFT_MAX, REPAIR_RETRY_TICKS};

#[test]
fn given_silent_retries_to_a_peer_that_is_up_should_double_the_wait_up_to_the_cap() {
    let waits: Vec<u32> = (0..=REPAIR_RETRY_BACKOFF_SHIFT_MAX)
        .map(|shift| backed_off_retry_ticks(REPAIR_RETRY_TICKS, shift, 0, true))
        .collect();

    assert_eq!(
        waits,
        [
            REPAIR_RETRY_TICKS,
            2 * REPAIR_RETRY_TICKS,
            4 * REPAIR_RETRY_TICKS,
            8 * REPAIR_RETRY_TICKS
        ]
    );
}

#[test]
fn given_silent_retries_to_a_peer_that_is_down_should_keep_the_base_wait() {
    for shift in 0..=REPAIR_RETRY_BACKOFF_SHIFT_MAX {
        assert_eq!(
            backed_off_retry_ticks(REPAIR_RETRY_TICKS, shift, 0, false),
            REPAIR_RETRY_TICKS
        );
    }
}

#[test]
fn given_a_huge_wait_when_backing_off_should_saturate() {
    assert_eq!(backed_off_retry_ticks(u32::MAX / 2, 3, 0, true), u32::MAX);
    assert_eq!(backed_off_retry_ticks(1, 40, 0, true), u32::MAX);
}

#[test]
fn given_answers_that_arrived_late_from_a_peer_that_is_up_should_wait_at_least_as_long() {
    let answer_wait = 5 * REPAIR_RETRY_TICKS;

    assert_eq!(
        backed_off_retry_ticks(REPAIR_RETRY_TICKS, 0, answer_wait, true),
        answer_wait
    );
    assert_eq!(
        backed_off_retry_ticks(
            REPAIR_RETRY_TICKS,
            REPAIR_RETRY_BACKOFF_SHIFT_MAX,
            answer_wait,
            true
        ),
        8 * REPAIR_RETRY_TICKS
    );
}

#[test]
fn given_answers_that_arrived_late_when_the_peer_is_down_should_keep_the_base_wait() {
    assert_eq!(
        backed_off_retry_ticks(REPAIR_RETRY_TICKS, 0, 5 * REPAIR_RETRY_TICKS, false),
        REPAIR_RETRY_TICKS
    );
}
