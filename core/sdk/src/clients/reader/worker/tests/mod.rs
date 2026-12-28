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
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    reason = "test code discards the results that it does not assert on, reuses names for each step and holds guards until its last check"
)]

use super::*;
use iggy_binary_protocol::batch::BATCH_MESSAGE_HEADER_SIZE;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::http::http_client::HttpClient;
use bytes::Bytes;
use iggy_binary_protocol::codes::{
    CANCEL_DEFERRED_REQUEST_CODE, FETCH_MESSAGES_CODE, GET_CONSUMER_OFFSET_CODE,
    POLL_MESSAGES_DEFERRED_CODE, STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::requests::messages::DeferredPollMessagesRequest;
use iggy_binary_protocol::{WireDecode, WirePollingStrategy};
use iggy_common::locking::IggyRwLock;
use iggy_common::{Aes256GcmEncryptor, AutoCommit, Consumer, Identifier, IggyTimestamp};
use tokio::sync::{Notify, oneshot};
use tokio::task::yield_now;
use tokio::time::{advance, sleep, timeout};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

use crate::clients::reader::fixtures::{
    CONTEXT, PRIMARY, Section, batch, batch_in, builder_for, builder_on, connect_to_one_replica,
    lookup_answer, message_at, polled_answer_in, refused, sections, served, stored_offsets,
};
use crate::clients::reader_builder::{DEFAULT_MAX_WAIT, ReaderBuilder};
use crate::links::fake_cluster::{Answer, FakeCluster, endpoint};

mod catch_up;
mod demand;
mod group_fetches;
mod lost_reads;
mod refusals;
mod requests;
mod scheduling;
mod seeks;

type Replies = mpsc::UnboundedReceiver<Reply>;

const GROUP_ID: u32 = 1;

const SESSION: u64 = 1;

const VERSION: u64 = 1;

const OPERATION: u64 = 42;

const RELEASE_TIMEOUT: Duration = Duration::from_secs(1);

fn group() -> Consumer {
    Consumer::group(Identifier::numeric(GROUP_ID).unwrap())
}

fn standalone(partitions: impl IntoIterator<Item = u32>) -> ReaderBuilder {
    builder_for(Consumer::default()).partitions(partitions)
}

/// The server stores the offset of each read, which waits as long as a reader does by
/// default.
fn committing(builder: ReaderBuilder) -> ReaderBuilder {
    builder.options(PollOptions {
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    })
}

fn worker_of(builder: ReaderBuilder) -> (Worker, Replies) {
    let (config, shared) = builder.into_parts().unwrap();
    worker_on(config, shared)
}

/// Small isolated budgets keep scheduler saturation and recovery tests focused.
fn worker_with_slots(builder: ReaderBuilder, slots: usize) -> (Worker, Replies) {
    let (mut config, shared) = builder.into_parts().unwrap();
    config.slots = slots;
    worker_on(config, shared)
}

fn worker_on(config: Config, shared: Shared) -> (Worker, Replies) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let worker = Worker::new(Arc::new(config), Arc::new(shared), sender, None);
    (worker, receiver)
}

/// A group member that commits nothing, with one partition more than its fetch slots, all
/// in one group.
fn fetching_worker() -> (Worker, Replies) {
    in_one_group(worker_of(builder_for(group())))
}

/// Assigns one partition more than the fetch slots of the worker, all in one group.
fn in_one_group((mut worker, receiver): (Worker, Replies)) -> (Worker, Replies) {
    let partitions: Vec<u32> = (0..=u32::try_from(worker.config.slots).unwrap()).collect();
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![partitions])));
    (worker, receiver)
}

/// A refresh in the current fetch state that read `partitions`, on a transport without
/// readiness groups.
fn assigned(
    worker: &Worker,
    session: u64,
    version: u64,
    partitions: impl Into<Vec<u32>>,
) -> Refreshed {
    Refreshed {
        epoch: worker.epoch,
        assignment: AssignmentVersion {
            session,
            generation: version,
        },
        partitions: partitions.into(),
        groups: None,
    }
}

/// A refresh in the current fetch state that read the partitions of `groups`.
fn grouped(worker: &Worker, session: u64, version: u64, groups: Vec<Vec<u32>>) -> Refreshed {
    let mut partitions: Vec<u32> = groups.iter().flatten().copied().collect();
    partitions.sort_unstable();
    Refreshed {
        groups: Some(groups),
        ..assigned(worker, session, version, partitions)
    }
}

/// A read of `partition` from `strategy` in the current fetch state and generation, which
/// commits as the read that the worker starts.
fn polled(
    worker: &Worker,
    kind: FetchKind,
    strategy: PollingStrategy,
    partition: u32,
    result: Result<PolledMessages, IggyError>,
) -> Completed {
    let commits = worker.config.on_read()
        && kind == FetchKind::Alone
        && worker.catching_up(partition).is_none();
    let catching_up = worker.catching_up_state(partition);
    let verify_other_owner =
        catching_up.is_some_and(|catch_up| catch_up.verify_other_owner.is_some());
    let count = worker.poll_options(partition, &strategy, catching_up).count;
    Completed::Poll(CompletedPoll {
        epoch: worker.epoch,
        kind,
        partition,
        strategy,
        count,
        generation: worker.generation(partition),
        fetch: worker
            .active
            .get(&partition)
            .map_or(0, |active| active.fetch),
        result: result.map_err(DecodeError::without_record),
        capacity: worker.reserve_recovery(partition).unwrap(),
        commit: commits
            .then(|| PendingCommit::new(Arc::clone(&worker.shared.progress), vec![partition])),
        verify_other_owner,
    })
}

/// The end of the offset lookup of `partition` in the current fetch state and generation.
fn looked_up(worker: &Worker, partition: u32, stored: Result<bool, IggyError>) -> Completed {
    Completed::Lookup(CompletedLookup {
        epoch: worker.epoch,
        partition,
        generation: worker.generation(partition),
        verify_seq: None,
        stored: stored.map(|found| found.then_some(0)),
    })
}

fn fetch_of(worker: &Worker, partition: u32) -> u64 {
    worker.active[&partition].fetch
}

/// The partitions of each fetch in flight, sorted.
fn fetches_in_flight(worker: &Worker) -> Vec<Vec<u32>> {
    let mut targets: Vec<Vec<u32>> = Vec::new();
    for (partition, active) in &worker.active {
        match targets
            .iter_mut()
            .find(|targets| fetch_of(worker, targets[0]) == active.fetch)
        {
            Some(targets) => targets.push(*partition),
            None => targets.push(vec![*partition]),
        }
    }
    targets.sort();
    targets
}

/// The reply with `served` to the fetch in flight that reads `partition`. The fetch read
/// each target from its current position.
fn reply_of(worker: &Worker, partition: u32, served: &[Section]) -> Completed {
    let fetch = fetch_of(worker, partition);
    reply(
        worker,
        fetch,
        targets_of(worker, fetch),
        Ok(sections(served)),
    )
}

/// Ends the fetch in flight that reads `partition` with the reply `served`: its task gives
/// its slot back, and the reply takes one, as a real fetch does.
async fn answer(worker: &mut Worker, partition: u32, served: &[Section]) {
    let completed = reply_of(worker, partition, served);
    worker.active[&partition].task.abort();
    worker.tasks.join_next().await;
    worker.complete(completed);
}

fn failure_of(worker: &Worker, partition: u32, error: IggyError) -> Completed {
    let fetch = fetch_of(worker, partition);
    reply(worker, fetch, targets_of(worker, fetch), Err(error))
}

fn targets_of(worker: &Worker, fetch: u64) -> Vec<(u32, PollingStrategy, u64)> {
    worker
        .active
        .iter()
        .filter(|(_, active)| active.fetch == fetch)
        .map(|(partition, _)| {
            (
                *partition,
                worker.position(*partition),
                worker.generation(*partition),
            )
        })
        .collect()
}

/// The reply to `fetch`, which read `targets`, in the current fetch state.
fn reply(
    worker: &Worker,
    fetch: u64,
    targets: Vec<(u32, PollingStrategy, u64)>,
    result: Result<Vec<FetchedSection>, IggyError>,
) -> Completed {
    let partitions = targets.iter().map(|(partition, ..)| *partition).collect();
    Completed::Fetch(CompletedFetch {
        epoch: worker.epoch,
        fetch,
        commit: worker
            .config
            .on_read()
            .then(|| PendingCommit::new(Arc::clone(&worker.shared.progress), partitions)),
        targets,
        result,
        capacity: worker.reserve().unwrap(),
    })
}

fn next_batches(receiver: &mut Replies) -> Vec<PolledMessages> {
    match receiver.try_recv().unwrap().result {
        Ok(batches) => batches,
        Err(refusal) => panic!("expected batches, got {}", refusal.error),
    }
}

fn next_error(receiver: &mut Replies) -> ReadError {
    match receiver.try_recv().unwrap().result {
        Ok(batches) => panic!("expected an error, got {} batches", batches.len()),
        Err(refusal) => refusal.error,
    }
}

fn offsets(batch: &PolledMessages) -> Vec<u64> {
    batch
        .messages
        .iter()
        .map(|message| message.header.offset)
        .collect()
}

/// The continuation of `partition` at `offset` with the zero context, which names no history.
fn at(partition: u32, offset: u64) -> PollingStrategy {
    continuation_at(partition, offset, PartitionContext::default())
}

/// The `Next` continuation of `partition` that expects `offset`, in the default history: the
/// position of an `OnRead` partition after a delivery.
fn next_at(partition: u32, offset: u64) -> PollingStrategy {
    next_in(partition, offset, PartitionContext::default())
}

/// [`next_at`] in the history `context`.
fn next_in(partition: u32, offset: u64, context: PartitionContext) -> PollingStrategy {
    PollingStrategy::continuation(partition, PollingKind::Next, offset, context)
}
