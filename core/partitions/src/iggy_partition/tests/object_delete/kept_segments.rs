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

//! Sweeps that read the objects above the delete bound, keep the segments
//! they find there, and read on later from where they stopped.

use super::*;

/// This replica trimmed both segments, but metadata committed the removal of
/// the first one only.
#[compio::test]
async fn given_a_committed_watermark_below_the_trim_point_when_sweeping_should_keep_what_lies_above_it()
 {
    let (_directory, mut partition, deleter, _swept) =
        Box::pin(new_primary_after_removals(SEALED[0].1)).await;
    assert_eq!(queued(&partition), [SEALED[0].0]);
    assert_eq!(kept(&partition), [SEALED[1].0]);

    // A watermark that moved on queues what the listing found above the
    // earlier one, to wait its grace period from then.
    let later = past_the_grace_period();
    assert_eq!(
        pass(&mut partition, &deleter, later, SEALED[1].1).await,
        Some(delete_of(&[SEALED[0].0], SEALED[1].1))
    );
    assert_eq!(queued(&partition), [SEALED[1].0]);
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            after(later, grace() - 1),
            SEALED[1].1
        )
        .await,
        None
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[1].0));
    assert_eq!(
        pass(&mut partition, &deleter, after(later, grace()), SEALED[1].1).await,
        Some(delete_of(&[SEALED[1].0], SEALED[1].1))
    );
    assert!(store(&deleter).inner.is_empty());
}

/// The second segment left this replica's list without a trim, as when its
/// front moved for another reason than its own retention.
#[compio::test]
async fn given_an_object_below_the_front_and_above_the_trim_point_when_sweeping_should_keep_it() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    truncate(&mut partition, SEALED[0].1).await;
    partition.log.retire_front().unwrap();
    assert_eq!(partition.log.segments()[0].start_offset, SEALED[1].1 + 1);
    regain_primacy(&mut partition);

    let committed = SEALED[1].1;
    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert_eq!(queued(&partition), [SEALED[0].0]);
    let later = past_the_grace_period();
    pass(&mut partition, &deleter, later, committed).await;
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[1].0));
}

/// Another replica sealed the first segment later, so its `.log` holds the
/// offsets of the second one too, and this replica trimmed only the first.
/// The log waits until the bound covers its recorded end.
#[compio::test]
async fn given_a_log_that_ends_past_the_trim_point_when_a_primary_sweeps_should_keep_it_until_the_bound_covers_its_end()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    let _wide = put_log(
        store(&deleter),
        SEALED[0].0,
        recording(SEALED[0].0, SEALED[1].1),
    )
    .await;
    truncate(&mut partition, SEALED[0].1).await;
    regain_primacy(&mut partition);

    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), SEALED[0].1).await;
    assert_eq!(kept(&partition), [SEALED[0].0]);
    assert_eq!(queued(&partition), [0_u64; 0]);

    truncate(&mut partition, SEALED[1].1).await;
    let mut now = past_the_grace_period();
    for _ in 0..3 {
        for _ in 0..4 {
            let _: Option<_> = pass(&mut partition, &deleter, now, SEALED[1].1).await;
        }
        now = after(now, grace());
    }
    assert!(store(&deleter).inner.is_empty());
}

/// More objects lie below the bound than the queue takes at once, as when
/// a consumer offset held the bound below them for long.
#[compio::test]
async fn given_more_objects_below_the_bound_than_the_queue_takes_when_passes_run_should_delete_them_all()
 {
    let half = u32::try_from(crate::object_delete::RETIRED_SEGMENTS_MAX / 2).unwrap() + 4;
    let records = [record_of(half), record_of(half), record_of(1)];
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let trim_point = 2 * u64::from(half) - 1;
    truncate(&mut partition, trim_point).await;
    regain_primacy(&mut partition);
    let deleter = deleter();
    for start_offset in 0..=trim_point {
        let _: String = put_log(
            store(&deleter),
            start_offset,
            recording(start_offset, start_offset),
        )
        .await;
    }

    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), trim_point).await;
    assert_eq!(
        queued(&partition).len(),
        crate::object_delete::RETIRED_SEGMENTS_MAX
    );

    let mut now = past_the_grace_period();
    for _ in 0..4 {
        for _ in 0..1_000 {
            if pass(&mut partition, &deleter, now, trim_point)
                .await
                .is_none()
            {
                break;
            }
        }
        now = after(now, grace());
    }
    let left = store(&deleter).inner.keys();
    assert!(
        left.is_empty(),
        "{} objects are left, from {:?}",
        left.len(),
        left.first()
    );
}

/// The HEAD of the object above the bound keeps failing.
#[compio::test]
async fn given_a_head_that_fails_above_the_bound_when_a_primary_sweeps_should_delete_what_lies_below_it_and_read_the_rest_again()
 {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let _first = put_log(
        store(&deleter),
        SEALED[0].0,
        recording(SEALED[0].0, SEALED[0].1),
    )
    .await;
    let second = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;
    store(&deleter)
        .failing_heads
        .borrow_mut()
        .insert(second.clone());
    let committed = SEALED[0].1;
    let swept_at = IggyTimestamp::now();

    let _: Option<_> = pass(&mut partition, &deleter, swept_at, committed).await;
    let later = after(swept_at, grace());
    for _ in 0..3 {
        let _: Option<_> = pass(&mut partition, &deleter, later, committed).await;
    }
    assert_eq!(store(&deleter).inner.keys(), [second]);

    store(&deleter).failing_heads.borrow_mut().clear();
    let moved_on = SEALED[1].1;
    let read_at = after(later, 1);
    let _: Option<_> = pass(&mut partition, &deleter, read_at, moved_on).await;
    let _: Option<_> = pass(&mut partition, &deleter, after(read_at, grace()), moved_on).await;
    assert!(store(&deleter).inner.is_empty());
}

/// One record of `count` messages, in the layout of [`build_segment_record`].
fn record_of(count: u32) -> Vec<u8> {
    let mut batch = IggyMessages::with_capacity(count as usize);
    for _ in 0..count {
        batch.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: 8,
                ..Default::default()
            },
            payload: Bytes::from_static(b"abcdefgh"),
            user_headers: None,
        });
    }
    let mut owned = SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &batch)
        .expect("build send_messages batch");
    owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
    let mut record = vec![0u8; COMMAND_HEADER_SIZE + owned.blob.len()];
    owned.header.encode_into(&mut record[..COMMAND_HEADER_SIZE]);
    record[COMMAND_HEADER_SIZE..].copy_from_slice(&owned.blob);
    record
}

/// More objects lie between the bound and the trim point than one sweep
/// keeps.
#[compio::test]
async fn given_more_objects_above_the_bound_than_a_sweep_keeps_when_the_bound_passes_them_should_delete_them_all()
 {
    let records = [record_of(300), record_of(300), record_of(1)];
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    assert_eq!(partition.segment_start_offsets(), [0, 300, 600]);
    let trim_point = 599;
    truncate(&mut partition, trim_point).await;
    regain_primacy(&mut partition);
    let deleter = deleter();
    for start_offset in 0..=trim_point {
        let _: String = put_log(
            store(&deleter),
            start_offset,
            recording(start_offset, start_offset),
        )
        .await;
    }
    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), 1).await;
    assert_eq!(kept(&partition).len(), crate::object_delete::SWEPT_KEPT_MAX);

    // A full delete turn asks for the next one at once, which the shard
    // runs as another pass.
    let mut now = past_the_grace_period();
    for _ in 0..6 {
        for _ in 0..200 {
            if pass(&mut partition, &deleter, now, trim_point)
                .await
                .is_none()
            {
                break;
            }
        }
        now = after(now, grace());
    }
    let left = store(&deleter).inner.keys();
    assert!(
        left.is_empty(),
        "{} objects are left, from {:?}",
        left.len(),
        left.first()
    );
}

/// The delete of the first segment keeps failing while the sweep has not
/// read the second one yet.
#[compio::test]
async fn given_a_delete_that_keeps_failing_when_a_sweep_has_more_to_read_should_alternate_them() {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let first = put_log(
        store(&deleter),
        SEALED[0].0,
        recording(SEALED[0].0, SEALED[0].1),
    )
    .await;
    let second = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;
    store(&deleter)
        .failing_heads
        .borrow_mut()
        .insert(second.clone());
    let committed = SEALED[0].1;
    let swept_at = IggyTimestamp::now();
    let _: Option<_> = pass(&mut partition, &deleter, swept_at, committed).await;
    assert_eq!(queued(&partition), [SEALED[0].0]);
    store(&deleter).failing_heads.borrow_mut().clear();
    *store(&deleter).deletes.borrow_mut() = Deletes::RefuseKey(first);
    let due = after(swept_at, grace());

    assert_eq!(
        pass(&mut partition, &deleter, due, committed).await,
        Some(delete_of(&[SEALED[0].0], committed))
    );
    let resumed = pass(&mut partition, &deleter, due, committed).await;
    assert!(
        matches!(resumed, Some(ObjectDeleteWork::Sweep { from, .. }) if from == SEALED[1].0),
        "{resumed:?}"
    );
    assert_eq!(kept(&partition), [SEALED[1].0]);
    let retried = pass(&mut partition, &deleter, due, committed).await;
    assert!(
        matches!(&retried, Some(ObjectDeleteWork::Delete { start_offsets, .. }) if start_offsets == &[SEALED[0].0]),
        "{retried:?}"
    );

    *store(&deleter).deletes.borrow_mut() = Deletes::Work;
    let moved_on = SEALED[1].1;
    let _: Option<_> = pass(&mut partition, &deleter, due, moved_on).await;
    let _: Option<_> = pass(&mut partition, &deleter, after(due, grace()), moved_on).await;
    assert!(store(&deleter).inner.is_empty());
}

/// The bound passed every object one sweep kept, so their deletes are due
/// for many turns, while the sweep has not read the rest yet.
#[compio::test]
async fn given_deletes_due_for_many_turns_when_a_sweep_has_more_to_read_should_give_it_a_turn() {
    let records = [record_of(300), record_of(300), record_of(1)];
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let trim_point = 599;
    truncate(&mut partition, trim_point).await;
    regain_primacy(&mut partition);
    let deleter = deleter();
    for start_offset in 0..=trim_point {
        let _: String = put_log(
            store(&deleter),
            start_offset,
            recording(start_offset, start_offset),
        )
        .await;
    }
    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), 1).await;
    assert_eq!(kept(&partition).len(), crate::object_delete::SWEPT_KEPT_MAX);
    let released = past_the_grace_period();
    let _: Option<_> = pass(&mut partition, &deleter, released, trim_point).await;
    let due = after(released, grace());

    let mut deletes = 0;
    loop {
        match pass(&mut partition, &deleter, due, trim_point).await {
            Some(ObjectDeleteWork::Delete { .. }) => deletes += 1,
            Some(ObjectDeleteWork::Sweep { .. }) => break,
            other => panic!("{other:?} ran after {deletes} deletes"),
        }
    }

    assert!(
        deletes < crate::object_delete::DELETES_PER_SWEEP_TURN,
        "the sweep waited for {deletes} deletes"
    );
    assert_ne!(queued(&partition), Vec::<u64>::new(), "no delete was due");
}

/// A sweep took its turn in a run of deletes, and more deletes are due.
#[compio::test]
async fn given_a_sweep_that_takes_a_turn_in_a_run_of_deletes_when_more_are_due_should_ask_for_the_next_pass()
 {
    let records = [record_of(300), record_of(300), record_of(1)];
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let trim_point = 599;
    truncate(&mut partition, trim_point).await;
    regain_primacy(&mut partition);
    let deleter = deleter();
    for start_offset in 0..=trim_point {
        let _: String = put_log(
            store(&deleter),
            start_offset,
            recording(start_offset, start_offset),
        )
        .await;
    }
    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), 1).await;
    let released = past_the_grace_period();
    let _: Option<_> = pass(&mut partition, &deleter, released, trim_point).await;
    let due = after(released, grace());

    loop {
        let (job, scope) = partition
            .begin_object_delete(due, Some(trim_point))
            .expect("a turn of the run starts");
        let (id, work) = (job.id, job.work.clone());
        let outcome = deleter.run(job, scope).await;
        let progress = partition.finish_object_delete(id, outcome, due);
        assert_eq!(progress.continue_through, Some(trim_point), "{work:?}");
        if matches!(work, ObjectDeleteWork::Sweep { .. }) {
            break;
        }
    }
}
