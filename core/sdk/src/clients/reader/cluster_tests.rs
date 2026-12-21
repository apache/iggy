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

//! End-to-end tests of the reader on fake replicas.

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    reason = "test code discards the results that it does not assert on, reuses names for each step and holds guards until its last check"
)]

use std::iter::{once, repeat_n};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::future::ready;
use iggy_binary_protocol::codes::{
    CREATE_CONSUMER_GROUP_CODE, DELETE_CONSUMER_OFFSET_CODE, FETCH_MESSAGES_CODE,
    GET_CONSUMER_GROUP_CODE, GET_CONSUMER_OFFSET_CODE, GET_PARTITION_EPOCH_ROUTE_CODE,
    GET_STREAMS_CODE, JOIN_CONSUMER_GROUP_CODE, LEAVE_CONSUMER_GROUP_CODE, LOGIN_REGISTER_CODE,
    POLL_MESSAGES_DEFERRED_CODE, STORE_CONSUMER_OFFSET_CODE, SYNC_CONSUMER_GROUP_CODE,
};
use iggy_binary_protocol::consensus::EvictionReason;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy;
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, GetConsumerOffsetRequest,
};
use iggy_binary_protocol::requests::messages::{DeferredPollMessagesRequest, FetchMessagesRequest};
use iggy_binary_protocol::responses::consumer_groups::{
    ConsumerGroupDetailsResponse, ConsumerGroupResponse, SyncConsumerGroupResponse,
};
use iggy_binary_protocol::responses::messages::{
    FetchMessagesResponse, PartitionEpochRouteResponse,
};
use iggy_binary_protocol::{WireDecode, WireEncode, WireName};
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    BinaryTransport, CommitPolicy, Consumer, ConsumerGroupClient, ConsumerOffsetClient,
    DiagnosticEvent, Identifier, IggyDuration, IggyError, IggyTimestamp, PollOptions,
    PolledMessages, PollingStrategy, TopicClient, UserClient,
};
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time::{Instant, sleep, timeout};

use super::fixtures::{
    CONSUMER_ID, CONTEXT, GROUP_ID, STREAM_ID, Section, TOPIC_ID, builder_on, committing,
    fetch_body, group, identifier, lookup_answer, partition_and_offsets, polled_answer_in, refused,
    served, stored_offsets,
};
use super::worker::{ASSIGNMENT_REFRESH_INTERVAL, MAX_LASTING_REFUSALS};
use super::{ORDERING, PartitionReader, ReadError};
use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::reader_builder::ReaderBuilder;
use crate::links::fake_cluster::{
    Answer, FakeCluster, Received, TEST_BUDGET, connected, endpoint, eventually,
};
use crate::tcp::tcp_client::TcpClient;

mod close;
mod fetches;
mod membership;
mod partitions;
mod seek_stores;
mod seeks;
mod sessions;
mod stored_offsets;

const REPLICAS: u8 = 3;
const METADATA_PRIMARY: u8 = 0;
/// The primary of every partition until a test moves one.
const PRIMARY: u8 = 1;
const FIRST_VIEW: u32 = 0;
const INCARNATION: u64 = 1;
const METADATA_OP: u64 = 1;
const PARTITION: u32 = 1;
const OTHER_PARTITION: u32 = 0;
const PARTITIONS_COUNT: u32 = PARTITION + 1;
const GROUP_NAME: &str = "group";
const GROUP_GENERATION: u64 = 1;
/// The commit of each scripted metadata reply.
const COMMIT_OP: u64 = 1;
const RETRY_INTERVAL: Duration = Duration::from_millis(10);
/// Long enough for every refresh and retry of a reader, and below the deadline of a read.
const POLL_TIMEOUT: Duration = Duration::from_secs(2);
/// The unanswered reads after the scripted ones. A reader that reads ahead then waits instead
/// of spinning on the empty replies of the fake replicas, which stops the paused clock.
const SILENT_READS: usize = 8;
const GROUP_REFRESHES: usize = 16;
/// The first batch of a partition that holds the messages before [`PARTITION_END`].
const FIRST_BATCH: [u64; 2] = [0, 1];
const SECOND_BATCH_START: u64 = FIRST_BATCH.len() as u64;
const PARTITION_END: u64 = 4;

async fn connect_to_three_replicas() -> (TcpClient, Arc<FakeCluster>) {
    let cluster = FakeCluster::new(REPLICAS);
    *cluster.route.lock().unwrap() = Some(route_to(PRIMARY, FIRST_VIEW));
    let links = connected(&cluster, usize::from(REPLICAS)).await;
    (TcpClient::from_links(links), cluster)
}

fn route_to(primary: u8, view: u32) -> PartitionEpochRouteResponse {
    PartitionEpochRouteResponse {
        incarnation: INCARNATION,
        configuration_epoch: 0,
        metadata_op: METADATA_OP,
        view,
        partitions_count: PARTITIONS_COUNT,
        primary_replica: primary,
    }
}

/// A standalone reader of `partitions` whose refused partitions retry after `RETRY_INTERVAL`.
fn standalone(client: TcpClient, partitions: impl IntoIterator<Item = u32>) -> ReaderBuilder {
    builder_on(client, Consumer::new(identifier(CONSUMER_ID)))
        .partitions(partitions)
        .retry_interval(RETRY_INTERVAL)
}

/// A group reader whose refused partitions retry after `RETRY_INTERVAL`.
fn member(client: TcpClient) -> ReaderBuilder {
    builder_on(client, group()).retry_interval(RETRY_INTERVAL)
}

/// The deadline of each read of `reader` after its start.
fn request_timeout(reader: &PartitionReader) -> Duration {
    reader.config.options.request_timeout().get_duration()
}

/// Makes the next refresh join again, as after the loss of the session that joined.
fn forget_membership(reader: &PartitionReader) {
    reader
        .shared
        .membership
        .as_ref()
        .expect("a group reader has a membership")
        .forget();
}

/// Scripts the joins of a group of `GROUP_REFRESHES` refreshes that assign `partitions`.
fn script_group(cluster: &FakeCluster, partitions: &[u32]) {
    let metadata_primary = endpoint(METADATA_PRIMARY);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), GROUP_REFRESHES),
    );
    cluster.script(
        &metadata_primary,
        SYNC_CONSUMER_GROUP_CODE,
        repeat_n(assignment(partitions), GROUP_REFRESHES),
    );
}

fn existing_group() -> Answer {
    Answer::Body(
        ConsumerGroupDetailsResponse {
            group: ConsumerGroupResponse {
                id: GROUP_ID,
                partitions_count: PARTITIONS_COUNT,
                members_count: 0,
                name: WireName::new(GROUP_NAME).unwrap(),
            },
            members: Vec::new(),
        }
        .to_bytes()
        .to_vec(),
    )
}

fn assignment(partitions: &[u32]) -> Answer {
    assignment_at(GROUP_GENERATION, partitions)
}

/// The server bumps the generation of a group whenever the partitions of a member change.
fn assignment_at(generation: u64, partitions: &[u32]) -> Answer {
    Answer::Body(sync_body(generation, partitions))
}

fn sync_body(generation: u64, partitions: &[u32]) -> Vec<u8> {
    SyncConsumerGroupResponse {
        generation,
        partitions: partitions.to_vec(),
    }
    .to_bytes()
    .to_vec()
}

/// Scripts `answers` for the next fetches on `PRIMARY`, then `SILENT_READS` fetches without a
/// reply.
fn script_fetches(cluster: &FakeCluster, answers: impl IntoIterator<Item = Answer>) {
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        answers
            .into_iter()
            .chain(repeat_n(Answer::Silence, SILENT_READS)),
    );
}

fn script_initial_next(cluster: &FakeCluster, starts: &[(u32, u64)]) {
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        starts
            .iter()
            .map(|&(partition, offset)| polled_answer(partition, &[offset])),
    );
}

fn sections_answer(sections: &[Section]) -> Answer {
    Answer::Body(fetch_body(sections).to_vec())
}

/// The offset that the server stores for the consumer of [`PARTITION`]. The commit of a read
/// moves it only forward, a delete removes it, and a delete of a missing offset fails, as does
/// a store past the last message. The replicas answer by script, so a test takes each answer
/// from this model before its request goes out, and applies a delete only once it arrived.
#[derive(Default)]
struct ServerOffset {
    stored: Option<u64>,
}

impl ServerOffset {
    /// The reply of a committing read of `offsets`.
    fn read(&mut self, offsets: &[u64]) -> Answer {
        let next_offset = offsets.last().map_or(0, |last| last + 1);
        self.commit(next_offset);
        sections_answer(&[served(PARTITION, offsets, next_offset)])
    }

    /// The reply of a committing `Next` read, which starts after the stored offset and serves
    /// the rest of the partition.
    fn read_next(&mut self) -> Answer {
        let from = self.stored.map_or(0, |stored| stored + 1);
        let offsets: Vec<u64> = (from..PARTITION_END).collect();
        let next_offset = from.max(PARTITION_END);
        self.commit(next_offset);
        sections_answer(&[served(PARTITION, &offsets, next_offset)])
    }

    fn commit(&mut self, next_offset: u64) {
        if let Some(last) = next_offset.checked_sub(1) {
            self.stored = Some(self.stored.map_or(last, |stored| stored.max(last)));
        }
    }

    fn lookup(&self) -> Answer {
        lookup_answer(PARTITION, self.stored)
    }

    fn store(offset: u64) -> Answer {
        if offset < PARTITION_END {
            Answer::Commit(COMMIT_OP)
        } else {
            Answer::CommitRejected(COMMIT_OP, IggyError::InvalidOffset(offset))
        }
    }

    fn delete(&self) -> Answer {
        match self.stored {
            Some(_) => Answer::Commit(COMMIT_OP),
            None => Answer::CommitRejected(
                COMMIT_OP,
                IggyError::ConsumerOffsetNotFound(CONSUMER_ID as usize),
            ),
        }
    }

    fn apply_deletes(&mut self, cluster: &FakeCluster) {
        if self.stored.is_some() && cluster.count(DELETE_CONSUMER_OFFSET_CODE) > 0 {
            self.stored = None;
        }
    }

    /// An explicit store sets the offset, also below the stored one.
    fn apply_stores(&mut self, cluster: &FakeCluster) {
        if let Some(&stored) = stored_offsets(cluster).last() {
            self.stored = Some(stored);
        }
    }
}

/// The start of each deferred poll that `cluster` received, then of each fetch target.
fn read_starts(cluster: &FakeCluster) -> Vec<WirePollingStrategy> {
    let polls = cluster
        .received(POLL_MESSAGES_DEFERRED_CODE)
        .into_iter()
        .map(|poll| {
            DeferredPollMessagesRequest::decode_from(&poll.body)
                .unwrap()
                .poll
                .strategy
        });
    let fetches = cluster
        .received(FETCH_MESSAGES_CODE)
        .into_iter()
        .flat_map(|fetch| targets_of(&fetch).into_iter().map(|(_, strategy)| strategy));
    polls.chain(fetches).collect()
}

/// The `Next` continuation that expects `offset`.
fn next_at(offset: u64) -> WirePollingStrategy {
    WirePollingStrategy {
        value: offset,
        ..WirePollingStrategy::next()
    }
}

/// The partitions of the offset lookups and of the offset deletes that `cluster` received.
fn offset_resets(cluster: &FakeCluster) -> (Vec<Option<u32>>, Vec<Option<u32>>) {
    let lookups = cluster
        .received(GET_CONSUMER_OFFSET_CODE)
        .iter()
        .map(|lookup| {
            GetConsumerOffsetRequest::decode_from(&lookup.body)
                .unwrap()
                .partition_id
        })
        .collect();
    let deletes = cluster
        .received(DELETE_CONSUMER_OFFSET_CODE)
        .iter()
        .map(|delete| {
            DeleteConsumerOffsetRequest::decode_from(&delete.body)
                .unwrap()
                .partition_id
        })
        .collect();
    (lookups, deletes)
}

/// `answer`, which the replica sends only once the returned notify fires.
fn gated(answer: Answer) -> (Arc<Notify>, Answer) {
    let Answer::Body(body) = answer else {
        panic!("only a reply with a body waits for a release");
    };
    let release = Arc::new(Notify::new());
    let gated = Answer::GatedBody {
        release: Arc::clone(&release),
        completed: Arc::default(),
        body,
    };
    (release, gated)
}

/// A fetch reply that serves one message of `partition` at `offset`.
fn served_answer(partition: u32, offset: u64) -> Answer {
    sections_answer(&[served(partition, &[offset], offset + 1)])
}

/// A poll reply with one message of `partition` at each of `offsets`.
fn polled_answer(partition: u32, offsets: &[u64]) -> Answer {
    polled_answer_in(partition, offsets, PartitionContext::default())
}

fn fetch_request(fetch: &Received) -> FetchMessagesRequest {
    FetchMessagesRequest::decode(&fetch.body).unwrap().0
}

fn targets_of(fetch: &Received) -> Vec<(u32, WirePollingStrategy)> {
    fetch_request(fetch)
        .targets
        .into_iter()
        .map(|target| (target.partition_id, target.strategy))
        .collect()
}

fn partitions_of(fetch: &Received) -> Vec<u32> {
    targets_of(fetch)
        .into_iter()
        .map(|(partition, _)| partition)
        .collect()
}

/// Asks `reader` for a batch until its fetch number `fetches` reaches `cluster`, then leaves
/// that fetch in flight.
async fn start_fetch(reader: &mut PartitionReader, cluster: &FakeCluster, fetches: usize) {
    let mut next = Box::pin(reader.next());
    timeout(TEST_BUDGET, async {
        while cluster.count(FETCH_MESSAGES_CODE) < fetches {
            assert!(
                next.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// Takes errors until a batch arrives.
async fn next_batch(reader: &mut PartitionReader) -> PolledMessages {
    let mut last_error = None;
    let read = timeout(TEST_BUDGET, async {
        loop {
            match reader.next().await {
                Ok(batch) => return batch,
                Err(error) => last_error = Some(error),
            }
        }
    })
    .await;
    read.unwrap_or_else(|_| panic!("no batch arrived, last error: {last_error:?}"))
}
