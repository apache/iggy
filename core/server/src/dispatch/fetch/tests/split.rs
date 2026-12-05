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

use super::*;

#[test]
fn given_ready_targets_with_backlogs_when_split_should_give_the_first_its_whole_read() {
    // Each backlog got an equal share, so each read loaded whole batches
    // from disk to return a fraction of one, and the next fetch loaded
    // them again.
    let mib = 1024 * 1024;
    let wants = [0, 1, 2].map(|index| ReadWant {
        index,
        available: 10_000,
        bytes: 4 * mib,
    });

    let planned = split_fetch(&wants, (900, 4 * mib), false);

    assert_eq!(
        planned,
        vec![PlannedRead {
            index: 0,
            count: 900,
            max_bytes: 4 * mib,
        }]
    );
}

#[test]
fn given_a_count_below_the_targets_when_split_should_read_it_from_one_backlog() {
    // The count went one message per target, so ten reads loaded a batch
    // each to return one message.
    const TARGETS: usize = 24;
    let mib = 1024 * 1024;
    let wants: Vec<_> = (0..TARGETS)
        .map(|index| ReadWant {
            index,
            available: 10_000,
            bytes: mib,
        })
        .collect();

    let planned = split_fetch(&wants, (10, mib), false);

    assert_eq!(
        planned,
        vec![PlannedRead {
            index: 0,
            count: 10,
            max_bytes: mib,
        }]
    );
}

#[test]
fn given_small_backlogs_when_split_should_give_each_the_bytes_of_the_messages_it_takes() {
    // A backlog of a few messages without known bytes took every byte, so
    // the next backlog read nothing although the count had room for it.
    let mib = 1024 * 1024;
    let wants = [0, 1, 2].map(|index| ReadWant {
        index,
        available: 5,
        bytes: mib,
    });

    let planned = split_fetch(&wants, (10, mib), false);

    assert_eq!(
        planned,
        vec![
            PlannedRead {
                index: 0,
                count: 5,
                max_bytes: mib / 2,
            },
            PlannedRead {
                index: 1,
                count: 5,
                max_bytes: mib / 2,
            },
        ]
    );
}

#[test]
fn given_backlogs_sent_least_recently_read_first_when_split_across_fetches_should_give_each_a_turn()
{
    const TARGETS: usize = 24;
    let mib = 1024 * 1024;
    let mut order: Vec<usize> = (0..TARGETS).collect();
    let mut turns = [0_u32; TARGETS];
    for _ in 0..TARGETS {
        let wants: Vec<_> = order
            .iter()
            .map(|&index| ReadWant {
                index,
                available: 10_000,
                bytes: mib,
            })
            .collect();

        let planned = split_fetch(&wants, (1000, mib), false);

        assert_eq!(planned.len(), 1, "a whole read takes the fetch");
        turns[planned[0].index] += 1;
        // A reader sends the targets that it read last at the end.
        order.rotate_left(1);
    }
    assert_eq!(
        turns, [1; TARGETS],
        "every target reads once in as many fetches as there are targets"
    );
}

#[test]
fn given_a_backlog_before_a_small_target_when_split_should_read_the_small_one_first() {
    let mib = 1024 * 1024;
    let wants = [
        ReadWant {
            index: 0,
            available: 10_000,
            bytes: 4 * mib,
        },
        ReadWant {
            index: 1,
            available: 5,
            bytes: MIN_READ_BYTES,
        },
    ];

    let planned = split_fetch(&wants, (1000, 4 * mib), false);

    assert_eq!(
        planned,
        vec![
            PlannedRead {
                index: 0,
                count: 995,
                max_bytes: 4 * mib - MIN_READ_BYTES,
            },
            PlannedRead {
                index: 1,
                count: 5,
                max_bytes: MIN_READ_BYTES,
            },
        ],
        "a target that fits an equal share reads all it holds beside a backlog"
    );
}

#[test]
fn given_a_small_target_beside_a_backlog_when_split_should_give_the_rest_in_request_order() {
    let mib = 1024 * 1024;
    let wants = [
        ReadWant {
            index: 0,
            available: 5,
            bytes: MIN_READ_BYTES,
        },
        ReadWant {
            index: 1,
            available: 10_000,
            bytes: 4 * mib,
        },
    ];

    let planned = split_fetch(&wants, (1000, 4 * mib), false);

    assert_eq!(
        planned,
        vec![
            PlannedRead {
                index: 0,
                count: 5,
                max_bytes: MIN_READ_BYTES,
            },
            PlannedRead {
                index: 1,
                count: 995,
                max_bytes: 4 * mib - MIN_READ_BYTES,
            },
        ]
    );
}

#[test]
fn given_more_targets_than_bytes_when_split_should_leave_the_last_for_a_later_fetch() {
    let wants = [0, 1, 2].map(|index| ReadWant {
        index,
        available: 10,
        bytes: 2 * MIN_READ_BYTES,
    });

    let planned = split_fetch(&wants, (30, 2 * MIN_READ_BYTES), false);

    assert_eq!(
        planned,
        [0, 1]
            .map(|index| PlannedRead {
                index,
                count: 10,
                max_bytes: MIN_READ_BYTES,
            })
            .to_vec(),
        "a target that the bytes left cannot read waits"
    );
}

#[test]
fn given_a_wait_that_a_target_condition_ended_when_split_should_give_every_target_a_share() {
    // Each target reads after such a wait to report its own condition, so
    // a whole read of the first must not leave the others unread.
    let mib = 1024 * 1024;
    let wants = [0, 1, 2].map(|index| ReadWant {
        index,
        available: 900,
        bytes: 4 * mib,
    });

    let planned = split_fetch(&wants, (900, 4 * mib), true);

    assert_eq!(
        planned,
        [0, 1, 2]
            .map(|index| PlannedRead {
                index,
                count: 300,
                max_bytes: 4 * mib / 3,
            })
            .to_vec()
    );
}
