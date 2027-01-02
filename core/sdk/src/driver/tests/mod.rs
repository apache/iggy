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
use crate::links::fake_cluster::{
    Answer, FIRST_SESSION, FakeCluster, PORT, Received, TEST_BUDGET, UNANSWERED_CODE, connected,
    endpoint, eventually, ip, links, node, policy, topic_body,
};
use crate::links::{CANCEL_COMMITTING, OPERATION_TIMEOUT, RETRY_BACKOFF_MAX};
use crate::tcp::tcp_client::TcpClient;
use bytes::BytesMut;
use futures::stream::FuturesUnordered;
use iggy_binary_protocol::codes::{
    CREATE_STREAM_CODE, GET_CLUSTER_METADATA_CODE, GET_STREAMS_CODE, GET_TOPIC_CODE,
    STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::consensus::EvictionReason;
use iggy_binary_protocol::requests::messages::{
    FetchMessagesTarget, RawMessage, SendMessagesEncoder,
};
use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use iggy_binary_protocol::responses::messages::{
    FetchMessagesSection, FetchMessagesSectionHeader, PollMessagesResponseHeader,
};
use iggy_binary_protocol::{MAX_RECORD_SIZE, WireConsumer, WireIdentifier};
use iggy_common::{
    AutoLogin, Client, CommitPolicy, Consumer, Credentials, DiagnosticEvent, IggyDuration,
    IggyMessage, MessageClient, Partitioning, PendingOperationsConfig, PollOptions,
    PollingStrategy, UserClient,
};
use secrecy::SecretString;
use std::iter::repeat_n;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::{sleep, sleep_until, timeout};

mod fetches;
mod lanes;
mod progress;
mod racks;
mod refusals;
mod retries;
mod routes;
mod sends;
mod sessions;

const REPLICAS: u8 = 3;

const PRIMARY: u8 = 1;

const PARTITION_ID: u32 = 1;

const PAYLOAD: &[u8] = b"payload";

const COMMIT: u64 = 20;

/// Long enough for a frame to reach a replica, far below the deadline.
const CALLER_TIMEOUT: Duration = Duration::from_secs(1);

/// More answers than one call meets before its deadline.
const ENDLESS: usize = 1_000;

const ROUTE: PartitionEpochRouteResponse = PartitionEpochRouteResponse {
    incarnation: 7,
    configuration_epoch: 0,
    metadata_op: 10,
    view: 1,
    partitions_count: 3,
    primary_replica: PRIMARY,
};

const MOVED: PartitionEpochRouteResponse = PartitionEpochRouteResponse {
    view: 2,
    primary_replica: 2,
    ..ROUTE
};

const RECREATED: PartitionEpochRouteResponse = PartitionEpochRouteResponse {
    incarnation: 8,
    metadata_op: 30,
    ..ROUTE
};

struct Fixture {
    cluster: Arc<FakeCluster>,
    driver: OperationDriver,
    stream_id: Identifier,
    topic_id: Identifier,
}

impl Fixture {
    /// A bound client of three replicas, each of which routes the
    /// partition by `ROUTE`.
    async fn new() -> Self {
        let cluster = FakeCluster::new(REPLICAS);
        *cluster.route.lock().unwrap() = Some(ROUTE);
        let links = connected(&cluster, usize::from(REPLICAS)).await;
        Self {
            cluster,
            driver: OperationDriver::new(links),
            stream_id: Identifier::numeric(1).unwrap(),
            topic_id: Identifier::numeric(2).unwrap(),
        }
    }

    fn partition(&self, context: Option<PartitionContext>) -> RequestTarget<'_> {
        RequestTarget::Partition(PartitionTarget {
            stream_id: &self.stream_id,
            topic_id: &self.topic_id,
            partition_id: PARTITION_ID,
            context,
        })
    }

    async fn call(&self, code: u32, target: RequestTarget<'_>) -> Result<Bytes, IggyError> {
        self.driver
            .send(code, Bytes::from_static(PAYLOAD), target)
            .await
    }

    async fn send_messages(&self) -> Result<Bytes, IggyError> {
        self.call(SEND_MESSAGES_CODE, self.partition(None)).await
    }

    /// Queues answers of the partition primary to the next sends.
    fn script_sends(&self, answers: impl IntoIterator<Item = Answer>) {
        self.cluster
            .script(&endpoint(PRIMARY), SEND_MESSAGES_CODE, answers);
    }

    fn sends(&self) -> Vec<Received> {
        self.cluster.received(SEND_MESSAGES_CODE)
    }

    /// Ends a send with an unknown outcome and returns its operation.
    async fn uncertain_send(&self) -> u64 {
        self.script_sends([
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::RequestTooOld),
        ]);
        let result = self.send_messages().await;
        let op = self.sends()[0].header.request;
        assert_eq!(result.unwrap_err(), IggyError::OperationUncertain(op));
        op
    }

    /// A call of `code` to the target of its kind. A poll moves the
    /// consumer offset.
    async fn call_to(&self, code: u32) -> Result<Bytes, IggyError> {
        match code {
            SEND_MESSAGES_CODE => self.send_messages().await,
            POLL_MESSAGES_CODE => {
                self.driver
                    .poll(&poll_request(true, WirePollingStrategy::first()), None)
                    .await
            }
            POLL_MESSAGES_DEFERRED_CODE => {
                self.driver
                    .poll_with_options(
                        &poll_request(true, WirePollingStrategy::first()),
                        None,
                        Some(DeferredPollOptions::default()),
                    )
                    .await
            }
            _ => self.call(code, RequestTarget::Metadata).await,
        }
    }

    /// Waits until the client dropped the session of `fence` and every
    /// slot serves the next one.
    async fn next_session(&self, fence: u64) {
        eventually("every slot serves a new session", || {
            self.driver.session.fence() > fence
                && self.driver.links.ready_replicas().len() == usize::from(REPLICAS)
        })
        .await;
    }

    /// Routes the partition to the replica that the client believes is
    /// the metadata primary, and returns that replica.
    fn route_to_metadata_primary(&self) -> u8 {
        let metadata_primary = self.driver.links.metadata_primary().unwrap();
        *self.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
            primary_replica: metadata_primary,
            ..ROUTE
        });
        metadata_primary
    }

    fn missing_topic(&self) -> IggyError {
        IggyError::TopicIdNotFound(self.topic_id.clone(), self.stream_id.clone())
    }
}

fn route_body(route: PartitionEpochRouteResponse) -> Answer {
    Answer::Body(route.to_bytes().to_vec())
}

/// `duration` in whole microseconds, the unit of the wire budgets.
fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap()
}

/// The body of a raw deferred poll that moves its consumer.
fn deferred_poll_body() -> Bytes {
    let options = DeferredPollOptions::default();
    DeferredPollMessagesRequest {
        poll: poll_request(true, WirePollingStrategy::next()),
        wait_us: options.max_wait.as_micros(),
        min_count: options.min_count,
        max_bytes: options.max_bytes,
        request_timeout_us: options.request_timeout.as_micros(),
    }
    .to_bytes()
}

/// A poll of one message of `PARTITION_ID` by consumer 1.
fn poll_request(auto_commit: bool, strategy: WirePollingStrategy) -> PollMessagesRequest {
    PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
        partition_id: Some(PARTITION_ID),
        strategy,
        count: 1,
        auto_commit,
    }
}

/// A fetch of consumer 1 from `partitions` by the default options. No
/// target carries a fence.
fn fetch(
    partitions: impl IntoIterator<Item = u32>,
    auto_commit: bool,
    strategy: &WirePollingStrategy,
) -> FetchMessagesRequest {
    let options = DeferredPollOptions::default();
    FetchMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
        wait_us: options.max_wait.as_micros(),
        request_timeout_us: options.request_timeout.as_micros(),
        min_count: options.min_count,
        count: options.min_count,
        max_bytes: options.max_bytes,
        auto_commit,
        targets: partitions
            .into_iter()
            .map(|partition_id| FetchMessagesTarget {
                partition_id,
                strategy: strategy.clone(),
                max_bytes: options.max_bytes,
                incarnation: 0,
                owner_generation: 0,
            })
            .collect(),
    }
}

/// A fetch reply with an empty section of each `(partition_id, status)`.
fn fetched_body(sections: &[(u32, u32)]) -> Answer {
    let response = FetchMessagesResponse {
        sections: sections
            .iter()
            .map(|&(partition_id, status)| FetchMessagesSection {
                header: FetchMessagesSectionHeader {
                    partition_id,
                    status,
                    current_offset: 0,
                    messages_count: 0,
                    context: PartitionContext::default(),
                    next_offset: 0,
                    records_len: 0,
                },
                records: &[],
            })
            .collect(),
    };
    Answer::Body(response.to_bytes().unwrap().to_vec())
}

fn endpoints(received: &[Received]) -> Vec<String> {
    received
        .iter()
        .map(|request| request.endpoint.clone())
        .collect()
}

fn ops(received: &[Received]) -> Vec<u64> {
    received
        .iter()
        .map(|request| request.header.request)
        .collect()
}

fn stamped_context(request: &Received) -> PartitionContext {
    PartitionContext {
        incarnation: request.header.partition_incarnation,
        owner_generation: request.header.owner_generation,
        metadata_op: request.header.minimum_metadata_op,
    }
}
