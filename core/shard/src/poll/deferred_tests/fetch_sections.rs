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
use server_common::disk_io::DiskIo;

#[compio::test]
async fn deferred_completion_capacity_is_distinct_from_a_closed_lane() {
    let owner = owner(&["first"]).await;
    let lane = PollCompletionLane::new(1, &owner.metrics, DiskIo::Buffered);
    let reserve = || {
        owner
            .deferred_polls
            .reserve_read(read_bytes(&owner))
            .unwrap()
    };
    let active = lane
        .try_reserve_deferred(namespace(), 1, Some(reserve()))
        .unwrap();
    assert!(matches!(
        lane.try_reserve_deferred(namespace(), 2, Some(reserve())),
        Err(IggyError::DeferredPollCapacityExceeded)
    ));
    lane.close();
    assert!(matches!(
        lane.try_reserve_deferred(namespace(), 3, Some(reserve())),
        Err(IggyError::TransientNotAccepted)
    ));
    drop(active);
    assert_eq!(
        owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
        0
    );
}

#[compio::test]
async fn given_a_normal_fetch_section_when_an_oversized_section_finishes_should_leave_it_uncommitted()
 {
    for auto_commit in [false, true] {
        let normal = owner(&["small"]).await;
        let oversized_payload = "x".repeat(4096);
        let oversized = owner(&[&oversized_payload]).await;
        let turn = OversizedTurn::default();
        let mut first = request(&normal, 1, false, auto_commit);
        first.options.max_bytes = 1024;
        first.oversized_turn = Some(turn.clone());
        assert_eq!(offsets(&submit(&normal, first).await), [0]);

        let mut second = request(&oversized, 1, false, auto_commit);
        second.options.max_bytes = 1024;
        second.oversized_turn = Some(turn);
        assert!(matches!(
            submit(&oversized, second).await.try_recv().unwrap(),
            PartitionReadReply::Rejected(IggyError::DeferredPollCapacityExceeded)
        ));
        assert_eq!(
            stored_offset(&oversized, PollingConsumer::Consumer(0, 0)),
            None
        );
    }
}

#[compio::test]
async fn given_an_oversized_fetch_section_when_a_normal_section_finishes_should_leave_it_uncommitted()
 {
    for auto_commit in [false, true] {
        let oversized_payload = "x".repeat(4096);
        let oversized = owner(&[&oversized_payload]).await;
        let normal = owner(&["small"]).await;
        let turn = OversizedTurn::default();
        let mut first = request(&oversized, 1, false, auto_commit);
        first.options.max_bytes = 1024;
        first.oversized_turn = Some(turn.clone());
        assert_eq!(offsets(&submit(&oversized, first).await), [0]);

        let mut second = request(&normal, 1, false, auto_commit);
        second.options.max_bytes = 1024;
        second.oversized_turn = Some(turn);
        assert!(matches!(
            submit(&normal, second).await.try_recv().unwrap(),
            PartitionReadReply::Rejected(IggyError::DeferredPollCapacityExceeded)
        ));
        assert_eq!(
            stored_offset(&normal, PollingConsumer::Consumer(0, 0)),
            None
        );
    }
}

#[compio::test]
async fn given_a_follower_section_above_its_bytes_when_the_turn_is_open_should_leave_it_uncommitted_for_the_first()
 {
    // Every read of a fetch could take the turn, so the reads after the first
    // had to wait for it, or a later one could take the record above its
    // bytes that the first target holds.
    for auto_commit in [false, true] {
        let oversized_payload = "x".repeat(4096);
        let follower_owner = owner(&[&oversized_payload]).await;
        let first_owner = owner(&[&oversized_payload]).await;
        let turn = OversizedTurn::default();
        let mut follower = request(&follower_owner, 1, false, auto_commit);
        follower.options.max_bytes = 1024;
        follower.oversized_turn = Some(turn.follower());
        assert!(matches!(
            submit(&follower_owner, follower).await.try_recv().unwrap(),
            PartitionReadReply::Rejected(IggyError::DeferredPollCapacityExceeded)
        ));
        assert_eq!(
            stored_offset(&follower_owner, PollingConsumer::Consumer(0, 0)),
            None
        );

        let mut first = request(&first_owner, 1, false, auto_commit);
        first.options.max_bytes = 1024;
        first.oversized_turn = Some(turn);
        assert_eq!(offsets(&submit(&first_owner, first).await), [0]);
    }
}

#[compio::test]
async fn given_normal_fetch_sections_when_sharing_the_byte_limit_should_serve_each_share() {
    let owner = owner(&["small"]).await;
    let turn = OversizedTurn::default();
    for _ in 0..3 {
        let mut read = request(&owner, 1, false, false);
        read.options.max_bytes = 1024;
        read.oversized_turn = Some(turn.clone());
        assert_eq!(offsets(&submit(&owner, read).await), [0]);
    }
}

#[compio::test]
async fn given_an_empty_fetch_section_when_an_oversized_section_follows_should_preserve_the_exception()
 {
    let payload = "x".repeat(4096);
    let owner = owner(&[&payload]).await;
    let turn = OversizedTurn::default();
    let mut empty = request(&owner, 1, false, false);
    empty.args = PollingArgs::new(PollingStrategy::offset(1), 1, false);
    empty.deadline = 0;
    empty.oversized_turn = Some(turn.clone());
    assert_eq!(offsets(&submit(&owner, empty).await), Vec::<u64>::new());

    let mut read = request(&owner, 1, false, true);
    read.options.max_bytes = 1024;
    read.oversized_turn = Some(turn.clone());
    assert_eq!(offsets(&submit(&owner, read).await), [0]);
    assert_eq!(
        stored_offset(&owner, PollingConsumer::Consumer(0, 0)),
        Some(0)
    );

    let mut another = request(&owner, 1, false, false);
    another.args = PollingArgs::new(PollingStrategy::offset(0), 1, false);
    another.options.max_bytes = 1024;
    another.oversized_turn = Some(turn);
    assert!(matches!(
        submit(&owner, another).await.try_recv().unwrap(),
        PartitionReadReply::Rejected(IggyError::DeferredPollCapacityExceeded)
    ));
}

#[compio::test]
async fn given_a_first_record_above_the_server_read_cap_when_polling_should_return_only_that_record()
 {
    for fetch in [false, true] {
        let payload = "x".repeat(4096);
        let owner = owner(&[&payload, "next"]).await;
        owner.set_deferred_poll_config(DeferredPollConfig {
            max_read_bytes: 1024,
            ..Default::default()
        });
        let mut read = request(&owner, 2, false, true);
        read.options.max_bytes = 8192;
        read.oversized_turn = fetch.then(OversizedTurn::default);
        assert_eq!(offsets(&submit(&owner, read).await), [0]);
        assert_eq!(
            stored_offset(&owner, PollingConsumer::Consumer(0, 0)),
            Some(0)
        );
    }
}

#[compio::test]
async fn given_an_empty_offset_read_below_the_local_segments_of_a_long_term_log_when_moving_on_should_keep_the_requested_offset()
 {
    let owner = owner(&["a", "b", "c", "d"]).await;
    let partitions = owner.plane.partitions();
    let mut partition = partitions.remove(&namespace()).unwrap();
    let mut options = partition.runtime_options();
    options.long_term_log = true;
    partition.set_runtime_options(options);
    // Local retention removed the local copies of offsets 0 and 1, which
    // the long-term log still holds.
    partition.log.segments_mut()[0].start_offset = 2;
    partitions.insert(namespace(), partition);
    let args = PollingArgs::new(PollingStrategy::offset(1), 1, false);
    let empty = partitions
        .build_poll_snapshot_with_limits(
            &namespace(),
            PollingConsumer::Consumer(0, 0),
            &PollingArgs { count: 0, ..args },
            usize::MAX,
            usize::MAX,
        )
        .unwrap()
        .execute_resident();
    assert_eq!(empty.last_matching_offset(), None);

    assert_eq!(owner.next_read_offset(namespace(), &args, &empty), Some(1));
}
