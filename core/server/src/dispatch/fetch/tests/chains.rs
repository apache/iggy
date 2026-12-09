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

/// A fixture whose fetches come over the connection [`TRANSPORT`], which
/// keeps their chains.
fn connected(partitions: u32) -> Fixture {
    let fixture = Fixture::new(partitions);
    fixture.sessions.borrow_mut().ensure_connection(
        TRANSPORT,
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 3000)),
        ClientTransportKind::Tcp,
        Instant::now(),
    );
    fixture
}

/// The start offset of each target of the wait that the fetch sent its
/// owner, after answering it with nothing.
fn waited_starts(fixture: &Fixture) -> Vec<u64> {
    fixture
        .answer_wait(Vec::new())
        .targets
        .iter()
        .map(|target| target.strategy.value)
        .collect()
}

#[compio::test]
async fn given_a_chained_read_behind_a_waiting_one_when_that_one_answers_should_start_where_it_ended()
 {
    let fixture = connected(1);
    let first_wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::chain_from(0))]);
    let second_wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::chain_after(0))]);
    let first = fixture.fetch(&first_wire);
    let mut first = pin!(first);
    assert!(futures::poll!(first.as_mut()).is_pending());
    let second = fixture.fetch(&second_wire);
    let mut second = pin!(second);
    assert!(futures::poll!(second.as_mut()).is_pending());

    // Only the first read waits at the owner: the second waits for it.
    fixture.answer_wait(vec![ready(0, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(first.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(
            fixture.context(0),
            whole(&stored_batch_record(None)),
        ));
    let Poll::Ready(reply) = futures::poll!(first.as_mut()) else {
        panic!("the first fetch answers once its read answered");
    };
    reply.expect("the first fetch is served");

    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(
        waited_starts(&fixture),
        [u64::from(STORED_BATCH_MESSAGES)],
        "the second read starts where the first one's section ended"
    );
}

#[compio::test]
async fn given_a_chain_from_read_behind_a_waiting_one_when_served_should_start_at_its_own_offset() {
    const RESTART: u64 = 5;
    let fixture = connected(1);
    let first_wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::chain_from(0))]);
    let restart_wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::chain_from(RESTART)),
    ]);
    let first = fixture.fetch(&first_wire);
    let mut first = pin!(first);
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert_eq!(waited_starts(&fixture), [0]);

    let restart = fixture.fetch(&restart_wire);
    let mut restart = pin!(restart);
    assert!(futures::poll!(restart.as_mut()).is_pending());
    assert_eq!(
        waited_starts(&fixture),
        [RESTART],
        "a chain_from read waits for no read before it"
    );
}

#[compio::test]
async fn given_a_chained_read_behind_one_that_read_nothing_when_served_should_start_where_that_one_started()
 {
    const START: u64 = 4;
    let fixture = connected(1);
    let first_wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::chain_from(START)),
    ]);
    let second_wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::chain_after(0))]);
    let first = fixture.fetch(&first_wire);
    let mut first = pin!(first);
    assert!(futures::poll!(first.as_mut()).is_pending());
    let second = fixture.fetch(&second_wire);
    let mut second = pin!(second);
    assert!(futures::poll!(second.as_mut()).is_pending());

    // A wait that brings nothing leaves the first fetch without a section.
    fixture.answer_wait(Vec::new());
    let Poll::Ready(reply) = futures::poll!(first.as_mut()) else {
        panic!("the first fetch answers once its wait brought nothing");
    };
    reply.expect("a fetch whose wait brought nothing still answers");

    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(waited_starts(&fixture), [START]);
}

#[compio::test]
async fn given_a_ready_target_beside_a_chained_read_behind_a_waiting_one_when_served_should_answer_without_waiting_for_the_chain()
 {
    let fixture = connected(2);
    let quiet_wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::chain_from(0))]);
    let mixed_wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::chain_after(0)),
        fixture.target(1, WirePollingStrategy::chain_from(0)),
    ]);
    let quiet = fixture.fetch(&quiet_wire);
    let mut quiet = pin!(quiet);
    assert!(futures::poll!(quiet.as_mut()).is_pending());
    let quiet_wait = fixture.owner_work();
    assert_eq!(
        quiet_wait.waits.len(),
        1,
        "the quiet read waits at its owner"
    );

    let mixed = fixture.fetch(&mixed_wire);
    let mut mixed = pin!(mixed);
    assert!(futures::poll!(mixed.as_mut()).is_pending());
    let watched: Vec<u64> = fixture
        .answer_wait(vec![ready(1, u64::from(STORED_BATCH_MESSAGES))])
        .targets
        .iter()
        .map(|target| target.namespace.partition_id() as u64)
        .collect();
    assert_eq!(
        watched,
        [1],
        "while the chain waits, the fetch waits for the target that can read"
    );
    assert!(futures::poll!(mixed.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(1, u64::from(STORED_BATCH_MESSAGES))]);
    assert!(futures::poll!(mixed.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&1)
        .expect("the ready target is read")
        .answer(served(
            fixture.context(1),
            whole(&stored_batch_record(None)),
        ));
    let Poll::Ready(reply) = futures::poll!(mixed.as_mut()) else {
        panic!("the fetch answers with the ready target while the quiet chain waits");
    };
    let reply = reply.expect("the fetch is served").into_contiguous();
    let partitions: Vec<u32> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header.partition_id)
        .collect();
    assert_eq!(
        partitions,
        [1],
        "the chained target without a start has no section"
    );
    assert!(futures::poll!(quiet.as_mut()).is_pending());
}
