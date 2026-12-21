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

#[compio::test]
async fn given_refused_reads_when_serving_should_answer_error_sections_beside_the_served_one() {
    const PARTITIONS: u32 = 5;
    let fixture = Fixture::new(PARTITIONS);
    let record = stored_batch_record(None);
    let wire = fetch_of(
        (0..PARTITIONS)
            .map(|partition_id| fixture.target(partition_id, WirePollingStrategy::offset(0)))
            .collect(),
    );
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(
        (0..PARTITIONS)
            .map(|partition_id| ready(partition_id, u64::from(STORED_BATCH_MESSAGES)))
            .collect(),
    );
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut reads = fixture.reads();
    reads
        .remove(&0)
        .unwrap()
        .answer(served(fixture.context(0), whole(&record)));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    reads.extend(fixture.reads());
    let mut answer = |partition_id: usize, reply: PartitionReadReply| {
        reads
            .remove(&partition_id)
            .expect("each ready target is read")
            .answer(reply);
    };
    answer(1, PartitionReadReply::Rejected(IggyError::NotPrimary));
    answer(2, PartitionReadReply::NotFound);
    // A reply of another read kind.
    answer(
        3,
        PartitionReadReply::Primary {
            configuration_epoch: 0,
            view: 0,
            primary: 0,
        },
    );
    answer(
        4,
        PartitionReadReply::Poll {
            context: fixture.context(4),
            empty_permit: None,
            fragments: whole(&record),
            current_offset: CURRENT_OFFSET,
            encryptor: None,
            next_offset: None,
        },
    );
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads answered");
    };
    let reply = reply
        .expect("an error after the reads is a section")
        .into_contiguous();
    let sections = sections(reply.as_slice());
    let headers: Vec<_> = sections.iter().map(|section| section.header).collect();
    assert_eq!(
        headers,
        [
            fixture.served_header(0, record.len()),
            error_header(1, &IggyError::NotPrimary),
            error_header(2, &IggyError::TransientNotAccepted),
            error_header(3, &IggyError::ShardCommunicationError),
            error_header(4, &IggyError::ShardCommunicationError),
        ]
    );
    assert_eq!(sections[0].records, record.as_slice());
    assert!(
        sections[1..]
            .iter()
            .all(|section| section.records.is_empty()),
        "an error section holds no records"
    );
}

#[compio::test]
async fn given_a_session_that_ends_during_the_reads_when_serving_should_fail_the_fetch() {
    let fixture = Fixture::new(1);
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut reads = fixture.reads();
    assert!(
        fixture
            .shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .end_session(CLIENT, DEFAULT_ROOT_USER_ID, SESSION, COMMIT),
        "the session ends while its read runs"
    );
    reads
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(
            fixture.context(0),
            whole(&stored_batch_record(None)),
        ));
    let Poll::Ready(result) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read answered");
    };
    assert_eq!(
        result.err(),
        Some(IggyError::StaleClient),
        "a session that ended fails the whole fetch"
    );
}

#[compio::test]
async fn given_a_committing_fetch_whose_topic_is_recreated_during_its_read_when_serving_should_answer_history_unavailable()
 {
    // The section answered 58, which a client takes as nothing stored,
    // while the read may have stored into the incarnation it named.
    let fixture = Fixture::new(1);
    let context = fixture.context(0);
    let wire = FetchMessagesRequest {
        auto_commit: true,
        ..fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut reads = fixture.reads();
    recreate_topic_in(
        &fixture.shard.plane.metadata().mux_stm,
        fixture.namespaces[0],
    );
    reads
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(context, whole(&stored_batch_record(None))));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read answered");
    };
    let reply = reply
        .expect("a section of an old incarnation does not fail the fetch")
        .into_contiguous();
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        [error_header(0, &IggyError::HistoryUnavailable)],
        "records of the incarnation that the target named are not served from another"
    );
}

#[test]
fn given_a_single_fragment_when_building_a_section_should_keep_the_handle_inline() {
    let record = stored_batch_record(None);
    let (frames, count) = fetch_section_records(whole(&record), None).unwrap();
    assert_eq!(count, STORED_BATCH_MESSAGES);
    assert!(!frames.spilled());
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].as_slice().as_ptr(), record.as_slice().as_ptr());
}

#[compio::test]
async fn given_records_split_across_fragments_when_serving_should_answer_them_whole_without_a_copy()
{
    // More than the stored batch holds, so the count of a section can
    // only come from its batch headers.
    const AVAILABLE: u64 = 5;
    // The owner served the batch after a retention cut, so its next
    // offset is not the start plus the count.
    const NEXT_OFFSET: u64 = 9;
    const AHEAD: u64 = 5;
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    // Inside the batch header, so that the count reads a header that
    // spans both fragments.
    let split = COMMAND_HEADER_SIZE / 2;
    let split_fragments = PollFragments::from_iter([
        Fragment::slice(record.clone(), 0, split),
        Fragment::slice(record.clone(), split, record.len()),
    ]);
    let stored_fragments = split_fragments.len() + 1;
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, AVAILABLE), ready(1, AVAILABLE)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut reads = fixture.reads();
    reads
        .remove(&0)
        .expect("the ready target is read")
        .answer(PartitionReadReply::Poll {
            empty_permit: None,
            context: PartitionContext {
                metadata_op: 0,
                ..fixture.context(0)
            },
            fragments: split_fragments,
            current_offset: CURRENT_OFFSET,
            encryptor: None,
            next_offset: Some(NEXT_OFFSET),
        });
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    reads.extend(fixture.reads());
    let ahead = PartitionContext {
        metadata_op: COMMIT + AHEAD,
        ..fixture.context(1)
    };
    reads
        .remove(&1)
        .expect("the ready target is read")
        .answer(served(ahead, whole(&record)));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads answered");
    };
    let reply = reply.expect("the fetch succeeds");
    assert_eq!(
        reply.fragments().len(),
        1 + stored_fragments,
        "the reply is its head, then every stored fragment as it is"
    );
    let reply = reply.into_contiguous();
    let sections = sections(reply.as_slice());
    let headers: Vec<_> = sections.iter().map(|section| section.header).collect();
    assert_eq!(
        headers,
        [
            FetchMessagesSectionHeader {
                next_offset: NEXT_OFFSET,
                ..fixture.served_header(0, record.len())
            },
            FetchMessagesSectionHeader {
                context: ahead,
                ..fixture.served_header(1, record.len())
            },
        ],
        "a section counts the messages of its records, names at least the applied \
         commit, and the offsets of its owner"
    );
    assert!(
        sections
            .iter()
            .all(|section| section.records == record.as_slice()),
        "a record split across fragments arrives whole"
    );
    assert_scraped(&fixture.shard, "fetch_sections_total 2");
    assert_scraped(
        &fixture.shard,
        &format!("fetch_bytes_total {}", headers.len() * record.len()),
    );
}

#[compio::test]
async fn given_a_read_that_never_answers_when_the_reply_deadline_passes_should_reply_with_the_sections_that_arrived()
 {
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let started = fixture.bus.monotonic_micros();
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![
        ready(0, u64::from(STORED_BATCH_MESSAGES)),
        ready(1, u64::from(STORED_BATCH_MESSAGES)),
    ]);
    // The next timer of the fetch is its reply deadline, which runs while
    // the reads do.
    let (deadline, held) = oneshot::channel();
    *fixture.bus.held_timer.borrow_mut() = Some(held);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let elapsed = fixture.bus.monotonic_micros() - started;

    let read_budget = REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    let mut reads = fixture.reads();
    assert_eq!(reads.len(), 1, "the first ready target is read");
    for read in reads.values() {
        let budget = read.request.options.request_timeout.as_micros();
        assert!(
            (read_budget - elapsed..=read_budget).contains(&budget),
            "a read must commit two margins before the request timeout, not after {budget} us"
        );
        assert_eq!(
            read.request.options.max_wait.as_micros(),
            0,
            "a read never parks"
        );
    }
    let reply_budget = REQUEST_TIMEOUT_US - FETCH_REPLY_MARGIN_US;
    let reply_timer = fixture
        .bus
        .sleeps
        .borrow()
        .last()
        .copied()
        .expect("the reply deadline is armed");
    assert!(
        (Duration::from_micros(reply_budget - elapsed)..=Duration::from_micros(reply_budget))
            .contains(&reply_timer),
        "the reply leaves one margin before the request timeout, not after {reply_timer:?}"
    );

    reads
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(fixture.context(0), whole(&record)));
    assert!(
        futures::poll!(fetch.as_mut()).is_pending(),
        "the fetch waits for its other read until the reply deadline"
    );
    reads.extend(fixture.reads());
    assert_eq!(reads.len(), 1, "the remaining target is now in flight");
    deadline.send(()).expect("the reply deadline is held");
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the reply deadline ends the fetch");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        [
            fixture.served_header(0, record.len()),
            error_header(1, &IggyError::ShardCommunicationError),
        ],
        "the read that answered before the deadline is served, the other one is dropped"
    );
    drop(reads);
}

#[compio::test]
async fn given_committed_reads_when_replies_arrive_after_read_deadline_should_preserve_them_beside_refused_reads()
 {
    const STARTED: u64 = 1_000_000;
    const PARTITIONS: u32 = 3;
    let fixture = Fixture::new(PARTITIONS);
    fixture.bus.monotonic.set(Some(STARTED));
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        auto_commit: true,
        ..fetch_of(
            (0..PARTITIONS)
                .map(|partition| fixture.target(partition, WirePollingStrategy::offset(0)))
                .collect(),
        )
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(
        (0..PARTITIONS)
            .map(|partition| ready(partition, u64::from(STORED_BATCH_MESSAGES)))
            .collect(),
    );
    let (_deadline, held) = oneshot::channel();
    *fixture.bus.held_timer.borrow_mut() = Some(held);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut reads = fixture.reads();
    assert_eq!(reads.len(), 1);
    let read_deadline = STARTED + REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    for read in reads.values() {
        assert!(read.request.args.auto_commit);
        assert_eq!(
            read.request.options.request_timeout.as_micros(),
            read_deadline - STARTED,
        );
    }
    reads
        .remove(&0)
        .unwrap()
        .answer(served(fixture.context(0), whole(&record)));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    reads.extend(fixture.reads());
    assert_eq!(reads.len(), 2);

    // A commit before the owner's deadline still has one reply margin
    // to cross the shard channel. The connection must keep that data.
    fixture
        .bus
        .monotonic
        .set(Some(read_deadline + FETCH_REPLY_MARGIN_US / 2));
    reads
        .remove(&1)
        .unwrap()
        .answer(served(fixture.context(1), whole(&record)));
    reads
        .remove(&2)
        .unwrap()
        .answer(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted,
        ));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("all owner replies arrived before the reply deadline");
    };
    let reply = reply.unwrap().into_contiguous();
    let sections = sections(reply.as_slice());
    assert_eq!(sections.len(), 3);
    for (partition, section) in sections[..2].iter().enumerate() {
        assert_eq!(
            section.header,
            fixture.served_header(u32::try_from(partition).unwrap(), record.len())
        );
        assert_eq!(section.records, record.as_slice());
    }
    assert_eq!(
        sections[2].header.status,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(sections[2].records, b"");
}

#[compio::test]
async fn given_an_encrypted_partition_when_serving_should_answer_plaintext_and_an_error_section_for_a_bad_record()
 {
    const KEY: [u8; 32] = [7; 32];
    let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
        Aes256GcmEncryptor::new(&KEY).expect("a valid key"),
    ));
    let fixture = Fixture::new(2);
    let encrypted = whole(&stored_batch_record(Some(&encryptor)));
    let plaintext = build_polled_messages_body(
        0,
        CURRENT_OFFSET,
        fixture.context(0),
        encrypted.clone(),
        Some(&encryptor),
    )
    .expect("the record decrypts");
    let plaintext = &plaintext[POLL_RESPONSE_HEADER_SIZE..];
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![
        ready(0, u64::from(STORED_BATCH_MESSAGES)),
        ready(1, u64::from(STORED_BATCH_MESSAGES)),
    ]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut reads = fixture.reads();
    let answer = |read: OwnerRead, partition_id: usize, fragments: PollFragments| {
        let partition = u32::try_from(partition_id).expect("the partition id fits u32");
        read.answer(PartitionReadReply::Poll {
            context: fixture.context(partition),
            empty_permit: None,
            fragments,
            current_offset: CURRENT_OFFSET,
            encryptor: Some(Arc::clone(&encryptor)),
            next_offset: Some(u64::from(STORED_BATCH_MESSAGES)),
        });
    };
    answer(reads.remove(&0).unwrap(), 0, encrypted);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    reads.extend(fixture.reads());
    // A record stored without the key of the partition.
    answer(
        reads.remove(&1).unwrap(),
        1,
        whole(&stored_batch_record(None)),
    );
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads answered");
    };
    let reply = reply.expect("a record that does not decrypt is a section");
    assert_eq!(
        reply.fragments().len(),
        2,
        "the decrypted records are one copied frame after the head"
    );
    let reply = reply.into_contiguous();
    let sections = sections(reply.as_slice());
    let headers: Vec<_> = sections.iter().map(|section| section.header).collect();
    assert_eq!(
        headers,
        [
            fixture.served_header(0, plaintext.len()),
            error_header(1, &IggyError::CannotDecryptData),
        ]
    );
    assert_eq!(
        sections[0].records, plaintext,
        "a fetch serves the records that a poll serves"
    );
}

#[test]
fn given_single_ready_want_when_planning_should_match_split_fetch_across_edge_cases() {
    for available in [0u32, 1, 5, 100, u32::MAX] {
        for bytes in [0u32, MIN_READ_BYTES - 1, MIN_READ_BYTES, 4096, u32::MAX] {
            let want = ReadWant {
                index: 2,
                available,
                bytes,
            };
            for count in [0u32, 1, 10] {
                for max_bytes in [0u32, MIN_READ_BYTES - 1, MIN_READ_BYTES, 2048, 8192] {
                    for every_target in [false, true] {
                        let expected = split_fetch(&[want], (count, max_bytes), every_target).pop();
                        let actual = plan_single_want(want, (count, max_bytes), every_target);
                        assert_eq!(
                            actual, expected,
                            "mismatch for want={want:?} count={count} max_bytes={max_bytes} every_target={every_target}"
                        );
                    }
                }
            }
        }
    }
}

#[compio::test]
async fn given_single_read_when_reply_is_dropped_or_times_out_should_report_comm_error_and_release_quota()
 {
    let fixture = Fixture::new(1);
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]);

    // Case 1: owner drops the reply channel without answering -> ShardCommunicationError.
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut reads = fixture.reads();
    drop(reads.remove(&0).expect("single read submitted"));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("dropped read channel answers immediately");
    };
    let reply = reply.expect("error section reply").into_contiguous();
    let got = sections(reply.as_slice());
    assert_eq!(got.len(), 1);
    assert_eq!(
        got[0].header,
        error_header(0, &IggyError::ShardCommunicationError)
    );

    // Case 2: owner refuses the single read -> error section and reservation released.
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut reads = fixture.reads();
    reads
        .remove(&0)
        .expect("single read submitted")
        .answer(PartitionReadReply::Rejected(IggyError::NotPrimary));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("refused single read answers immediately");
    };
    let reply = reply
        .expect("refused error section reply")
        .into_contiguous();
    let got = sections(reply.as_slice());
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].header, error_header(0, &IggyError::NotPrimary));
}

/// The table entry of a section whose target failed with `error`.
fn error_header(partition_id: u32, error: &IggyError) -> FetchMessagesSectionHeader {
    FetchMessagesSectionHeader {
        partition_id,
        status: error.as_code(),
        current_offset: 0,
        messages_count: 0,
        context: PartitionContext::default(),
        next_offset: 0,
        records_len: 0,
    }
}

#[test]
fn given_expired_freshness_on_committing_fetch_when_sections_are_uncertain_should_preserve_uncertainty()
 {
    let committed = (
        FetchMessagesSectionHeader {
            partition_id: 0,
            status: STATUS_OK,
            current_offset: 0,
            messages_count: 1,
            context: PartitionContext::default(),
            next_offset: 1,
            records_len: 0,
        },
        Default::default(),
    );
    let uncertain = error_section(1, &IggyError::ShardCommunicationError);
    let empty = (
        FetchMessagesSectionHeader {
            partition_id: 2,
            status: STATUS_OK,
            current_offset: 0,
            messages_count: 0,
            context: PartitionContext::default(),
            next_offset: 0,
            records_len: 0,
        },
        Default::default(),
    );

    let mixed = served_sections(
        vec![committed, uncertain.clone(), empty],
        Err(IggyError::TransientNotAccepted),
        true,
    )
    .expect("committed section keeps the fetch reply");
    assert_eq!(mixed[0].0.status, STATUS_OK);
    assert_eq!(
        mixed[1].0.status,
        IggyError::ShardCommunicationError.as_code()
    );
    assert_eq!(
        mixed[2].0.status,
        IggyError::TransientNotAccepted.as_code()
    );

    assert_eq!(
        served_sections(vec![uncertain], Err(IggyError::TransientNotAccepted), true).err(),
        Some(IggyError::TransientNotCommitted),
        "whole-fetch freshness failure after uncertain auto-commit must return TransientNotCommitted"
    );
}
