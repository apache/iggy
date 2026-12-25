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

#![expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]

use iggy_binary_protocol::PartitionContext;
use peer_link::testing::peer_session;
use peer_link::{FetchStart, FetchedPartition, LinkError};

use super::pipeline::{Answer, ReadPipeline, Taken, continues_at};
use super::tests::piece_of;

fn fetched(batches: &[(u64, u32)], next_offset: u64) -> FetchedPartition {
    FetchedPartition {
        partition_id: 1,
        status: Ok(()),
        current_offset: next_offset.saturating_sub(1),
        next_offset,
        messages_count: batches.iter().map(|(_, count)| count).sum(),
        context: PartitionContext::default(),
        batches: batches
            .iter()
            .map(|&(base, count)| piece_of(base, count))
            .collect(),
    }
}

fn not_read() -> FetchedPartition {
    FetchedPartition {
        status: Err(LinkError::NotRead),
        current_offset: 0,
        next_offset: 0,
        messages_count: 0,
        ..fetched(&[], 0)
    }
}

fn answered(partition: FetchedPartition) -> Answer {
    Answer::Fetched {
        fetched: Box::new(partition),
        waited: false,
        session: peer_session(1, 1),
    }
}

fn starts(taken: &Taken) -> (u64, bool) {
    (taken.requested, taken.chained)
}

/// A pipeline of `depth` reads that took an answer, so it grows.
fn grown(depth: usize) -> ReadPipeline {
    let mut pipeline = ReadPipeline::new(depth);
    pipeline.start(100, 0);
    assert!(pipeline.answer(100, answered(fetched(&[], 0))));
    assert!(pipeline.take().is_some());
    pipeline
}

#[test]
fn given_one_read_at_a_time_when_started_should_read_a_plain_offset_and_take_no_more() {
    let mut pipeline = ReadPipeline::new(1);
    assert_eq!(pipeline.start(0, 5), FetchStart::Offset(5));
    assert!(!pipeline.wants_read());
    assert_eq!(pipeline.extend(1), None);
}

#[test]
fn given_a_chain_when_answers_come_back_should_take_each_from_where_the_one_before_ended() {
    let mut pipeline = grown(3);
    assert_eq!(pipeline.start(0, 10), FetchStart::ChainFrom(10));
    assert_eq!(pipeline.extend(1), Some(FetchStart::ChainAfter(10)));
    assert_eq!(pipeline.extend(2), Some(FetchStart::ChainAfter(10)));
    assert_eq!(pipeline.extend(3), None, "the pipeline is full");

    // The second answer comes back first and waits for the first.
    assert!(pipeline.answer(1, answered(fetched(&[(12, 3)], 15))));
    assert!(pipeline.take().is_none());
    assert!(pipeline.answer(0, answered(fetched(&[(10, 2)], 12))));
    let first = pipeline.take().expect("the first answer is back");
    assert_eq!(starts(&first), (10, false));
    let second = pipeline.take().expect("the second answer is back");
    assert_eq!(starts(&second), (12, true));
    assert!(pipeline.take().is_none(), "the third read is still out");

    // A read that read nothing of the partition ends where it started.
    assert!(pipeline.answer(2, answered(not_read())));
    assert_eq!(
        starts(&pipeline.take().expect("the third is back")),
        (15, true)
    );
    assert_eq!(pipeline.start(4, 15), FetchStart::ChainFrom(15));
}

#[test]
fn given_one_read_at_a_time_when_its_answer_is_handed_over_should_read_on_from_its_end() {
    let mut pipeline = ReadPipeline::new(1);
    assert_eq!(pipeline.start(0, 10), FetchStart::Offset(10));
    assert!(pipeline.answer(0, answered(fetched(&[(10, 40)], 50))));
    assert_eq!(
        starts(&pipeline.take().expect("the answer is back")),
        (10, false)
    );

    // The pump proposes the 40 batches over several commits meanwhile.
    assert_eq!(pipeline.resumes_at(), Some(50));
    assert_eq!(pipeline.extend(1), Some(FetchStart::Offset(50)));
    assert_eq!(pipeline.resumes_at(), None, "a read is out");
    assert_eq!(pipeline.extend(2), None, "one read at a time");
    assert!(pipeline.answer(1, answered(fetched(&[(50, 3)], 53))));
    assert_eq!(
        starts(&pipeline.take().expect("the next answer")),
        (50, false)
    );
}

#[test]
fn given_a_chain_whose_last_answer_is_handed_over_when_none_is_out_should_start_a_chain_at_its_end()
{
    let mut pipeline = grown(3);
    pipeline.start(0, 10);
    assert!(pipeline.answer(0, answered(fetched(&[(10, 5)], 15))));
    assert!(pipeline.take().is_some());
    assert_eq!(pipeline.extend(1), Some(FetchStart::ChainFrom(15)));
    assert_eq!(pipeline.extend(2), Some(FetchStart::ChainAfter(15)));
}

#[test]
fn given_a_reset_or_new_pipeline_when_nothing_was_taken_should_send_no_read_behind() {
    let mut pipeline = ReadPipeline::new(1);
    assert_eq!(pipeline.extend(0), None, "no answer was taken");
    pipeline.start(1, 10);
    assert!(pipeline.answer(1, answered(fetched(&[(10, 2)], 12))));
    assert!(pipeline.take().is_some());
    pipeline.reset();
    assert_eq!(
        pipeline.extend(2),
        None,
        "a reset pipeline reads again from the shadow's offset"
    );
}

#[test]
fn given_a_failed_read_when_answered_should_stop_growing_until_reset() {
    let mut pipeline = grown(3);
    pipeline.start(0, 10);
    pipeline.extend(1);
    assert!(pipeline.answer(1, Answer::Failed));
    assert!(!pipeline.wants_read());
    assert_eq!(pipeline.extend(2), None);
    pipeline.reset();
    assert!(pipeline.is_empty());
    assert!(
        !pipeline.answer(0, answered(fetched(&[(10, 1)], 11))),
        "an answer for a dropped read is dropped"
    );
    assert_eq!(pipeline.start(3, 11), FetchStart::ChainFrom(11));
    assert!(
        !pipeline.wants_read(),
        "a reset pipeline waits for an answer"
    );
}

#[test]
fn given_a_new_pipeline_when_its_first_read_is_out_should_grow_only_after_its_answer() {
    let mut pipeline = ReadPipeline::new(3);
    assert_eq!(pipeline.start(0, 10), FetchStart::ChainFrom(10));
    assert_eq!(pipeline.extend(1), None, "the shadow may be far behind");
    assert!(pipeline.answer(0, answered(fetched(&[(10, 2)], 12))));
    assert!(pipeline.take().is_some());
    assert_eq!(pipeline.start(1, 12), FetchStart::ChainFrom(12));
    assert_eq!(pipeline.extend(2), Some(FetchStart::ChainAfter(12)));
}

#[test]
fn given_a_chained_answer_when_checked_should_fit_only_where_the_shadow_expects_it() {
    assert!(continues_at(&fetched(&[(12, 3)], 15), 12));
    assert!(continues_at(&fetched(&[], 12), 12));
    assert!(continues_at(&not_read(), 12));
    assert!(
        !continues_at(&fetched(&[(14, 1)], 15), 12),
        "a chained answer proves no gap"
    );
    assert!(
        !continues_at(&fetched(&[(10, 3)], 13), 12),
        "nor does it repeat what the shadow took"
    );
    assert!(!continues_at(&fetched(&[], 14), 12));
}

#[test]
fn given_a_plain_read_out_when_the_pipeline_widens_should_chain_no_read_behind_it_and_chain_after_it()
 {
    let mut pipeline = ReadPipeline::new(1);
    assert_eq!(pipeline.start(0, 10), FetchStart::Offset(10));
    assert!(pipeline.answer(0, answered(fetched(&[(10, 2)], 12))));
    assert!(pipeline.take().is_some());
    assert_eq!(pipeline.extend(1), Some(FetchStart::Offset(12)));

    pipeline.widen(3);

    assert_eq!(
        pipeline.extend(2),
        None,
        "the origin keeps no chain of the plain read out"
    );
    assert!(pipeline.answer(1, answered(fetched(&[(12, 3)], 15))));
    assert_eq!(
        starts(&pipeline.take().expect("the plain answer is back")),
        (12, false)
    );
    assert_eq!(pipeline.extend(3), Some(FetchStart::ChainFrom(15)));
    assert_eq!(pipeline.extend(4), Some(FetchStart::ChainAfter(15)));
}
