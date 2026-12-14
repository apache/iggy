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

const PEER: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

#[compio::test]
async fn given_a_fetch_that_does_not_decode_when_served_should_deny_invalid_command() {
    let fixture = Fixture::new(2);
    let valid = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let mut truncated = valid.to_bytes().to_vec();
    truncated.pop();
    let mut first = valid.clone();
    first.targets[0].strategy = WirePollingStrategy::first();
    let mut repeated = valid;
    repeated.targets[1].partition_id = repeated.targets[0].partition_id;
    for (body, case) in [
        (truncated, "a truncated body"),
        (first.to_bytes().to_vec(), "a First target"),
        (repeated.to_bytes().to_vec(), "a repeated partition"),
    ] {
        fixture.bus.client_replies.borrow_mut().clear();
        fixture.serve(&body).await;
        let replies = fixture.bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "{case} gets one reply");
        let (client, frame) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        assert_eq!(
            reply_status(frame),
            IggyError::InvalidCommand.as_code(),
            "{case} is denied as an invalid command"
        );
    }
    assert!(
        fixture.owner_frames().is_empty(),
        "a fetch that does not decode reaches no owner"
    );
}

#[compio::test]
async fn given_a_committing_fetch_queued_past_its_timeout_when_served_should_refuse_it_unread() {
    // The timeout ran from the start of the handler, so a frame that waited
    // in the drain after its client gave up still waited, read and stored
    // offsets for a reply nobody took.
    assert_queued_fetch_refused_unread(REQUEST_TIMEOUT_US).await;
}

#[compio::test]
async fn given_a_fetch_queued_until_no_read_fits_its_deadline_when_served_should_refuse_it_unread()
{
    const NO_TIME_AFTER_OWNER_WAITS: u64 = 5 * FETCH_REPLY_MARGIN_US / 2;
    // One margin is left of the timeout, so the read deadline is before
    // the start. The stored-offset reads then got a hold end after the
    // end of the wait for them.
    assert_queued_fetch_refused_unread(REQUEST_TIMEOUT_US - FETCH_REPLY_MARGIN_US).await;
    // The waits for the owners end at the start, so no read can follow.
    assert_queued_fetch_refused_unread(REQUEST_TIMEOUT_US - NO_TIME_AFTER_OWNER_WAITS).await;
}

/// Serves a committing fetch of a `Next` target whose frame waited
/// `queued_us` in the drain. It must be refused and reach no owner.
async fn assert_queued_fetch_refused_unread(queued_us: u64) {
    const ARRIVED: u64 = 1_000_000;
    let fixture = Fixture::new(1);
    fixture.sessions.borrow_mut().ensure_connection(
        TRANSPORT,
        PEER,
        ClientTransportKind::Tcp,
        Instant::now(),
    );
    fixture.bus.monotonic.set(Some(ARRIVED));
    let origin = ClientOrigin::capture(&fixture.bus, TRANSPORT);
    fixture.bus.monotonic.set(Some(ARRIVED + queued_us));
    let wire = FetchMessagesRequest {
        auto_commit: true,
        ..fetch_of(vec![fixture.target(0, WirePollingStrategy::next())])
    };

    fixture.serve_from(origin, &wire.to_bytes()).await;

    let replies = fixture.bus.client_replies.borrow();
    assert_eq!(replies.len(), 1);
    assert_eq!(
        reply_status(&replies[0].1),
        IggyError::TransientNotAccepted.as_code()
    );
    assert!(
        fixture.owner_frames().is_empty(),
        "a request its client gave up on reaches no owner"
    );
}

#[compio::test]
async fn given_a_fetch_when_served_on_the_deferred_path_should_reply_with_its_sections() {
    let fixture = Fixture::new(1);
    fixture.sessions.borrow_mut().ensure_connection(
        TRANSPORT,
        PEER,
        ClientTransportKind::Tcp,
        Instant::now(),
    );
    let record = stored_batch_record(None);
    let body = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]).to_bytes();
    let served_request = fixture.serve(&body);
    let mut served_request = pin!(served_request);
    assert!(futures::poll!(served_request.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(served_request.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(fixture.context(0), whole(&record)));
    served_request.await;

    let replies = fixture.bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "the fetch gets one reply");
    let (client, frame) = &replies[0];
    assert_eq!(*client, TRANSPORT);
    assert_eq!(reply_status(frame), STATUS_OK);
    let sections = sections(frame);
    let headers: Vec<_> = sections.iter().map(|section| section.header).collect();
    assert_eq!(headers, [fixture.served_header(0, record.len())]);
    assert_eq!(sections[0].records, record.as_slice());
}

#[compio::test]
async fn given_a_target_that_does_not_resolve_when_fetching_should_answer_its_error_section() {
    const MISSING_PARTITION: u32 = 5;
    let fixture = Fixture::new(2);
    let target = |partition_id| fixture.target(partition_id, WirePollingStrategy::offset(0));
    let missing = FetchMessagesTarget {
        partition_id: MISSING_PARTITION,
        ..target(1)
    };
    let wire = fetch_of(vec![target(0), missing]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let wait = fixture.answer_wait(Vec::new());

    assert_eq!(
        wait.targets
            .iter()
            .map(|target| target.partition_id)
            .collect::<Vec<_>>(),
        [0],
        "the other target still waits"
    );
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a fetch without ready targets answers at the end of its wait");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header.partition_id)
        .collect();
    assert_eq!(
        statuses,
        [MISSING_PARTITION],
        "a missing partition is its own section"
    );

    let stale = FetchMessagesTarget {
        incarnation: fixture.context(1).incarnation + 1,
        ..target(1)
    };
    let wire = fetch_of(vec![target(0), stale]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(Vec::new());
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a fetch without ready targets answers at the end of its wait");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(
        statuses,
        [(1, IggyError::HistoryUnavailable.as_code())],
        "a target fenced to another incarnation is its own error section"
    );

    let external = FetchMessagesRequest {
        consumer: WireConsumer::external_group(WireIdentifier::numeric(CONSUMER_ID)),
        ..fetch_of(vec![target(0)])
    };
    assert_eq!(
        fixture.fetch(&external).await.err(),
        Some(IggyError::FeatureUnavailable),
        "an external group reads no partition"
    );
    assert!(
        fixture.owner_frames().is_empty(),
        "a fetch that does not resolve reaches no owner"
    );
}

#[compio::test]
async fn given_a_ready_next_target_when_read_should_let_the_owner_resolve_and_fence_its_start() {
    // Every read went out as an offset, so the owner never checked the
    // stored offset again and a committing read overwrote an offset that
    // another session stored during the wait.
    const STORED: u64 = 41;
    let fixture = Fixture::new(1);
    let wire = FetchMessagesRequest {
        auto_commit: true,
        ..fetch_of(vec![fixture.target(0, WirePollingStrategy::next())])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(
        0,
        PartitionReadReply::ConsumerOffset {
            stored: Some(STORED),
            current_offset: STORED,
        },
    )]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 10)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let reads = fixture.reads();

    assert_eq!(reads[&0].request.args.kind, PollingKind::Next);
    assert!(reads[&0].request.args.auto_commit);
}

fn reply_status(frame: &[u8]) -> u32 {
    const STATUS: usize = std::mem::offset_of!(ReplyHeader, status);
    u32::from_le_bytes(
        frame[STATUS..STATUS + size_of::<u32>()]
            .try_into()
            .expect("the reply holds a status"),
    )
}
