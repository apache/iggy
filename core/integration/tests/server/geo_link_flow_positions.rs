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

//! The consumer positions of a `geo_link` topic whose messages the peer
//! pulled: a group or a plain consumer that moves to the other cluster
//! after a failure resumes on the messages that the shadow holds.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use iggy::prelude::*;
use integration::harness::{GeoClusterPairBuilder, GeoSide, wait_for_consumer_group_assignment};
use tokio::time::{Instant, sleep};

use super::geo_link_flow_fs::{
    DEADLINE, QUIET_WAIT, RETRY, clients, create_and_follow, geo_link_options, link_pair, named,
    send_texts, started, wait_until_served,
};

const GROUP: &str = "billing";
const REPORTER: &str = "reporter";
const PUBLISH_INTERVAL: Duration = Duration::from_millis(250);
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[tokio::test]
async fn given_a_group_committing_in_the_origin_when_its_datacenter_is_killed_should_resume_in_the_peer_on_the_exact_next_pulled_message()
 {
    let mut pair = started(positions_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "message", 0..100, 25).await;
    wait_until_served(&client_b, linked.shadow(), 0, 99).await;
    let group_b = Group::create(&client_b, linked.shadow()).await;
    let group_a = Group::join(&client_a, linked.own()).await;

    let mut read = Vec::new();
    while read.len() < 40 {
        let polled = group_a.poll_manual(&client_a, 10).await;
        let Some(last) = polled.last().copied() else {
            sleep(RETRY).await;
            continue;
        };
        read.extend(polled);
        group_a.commit(&client_a, last).await;
    }
    assert_eq!(read, (0..40).collect::<Vec<_>>());
    // A store on a geo_link topic is answered at its commit, before any peer
    // asked for it, so only a position that dc-b took survives the kill.
    group_b.wait_for_offset(&client_b, Some(39)).await;
    pair.cluster_mut(GeoSide::A)
        .harness_mut()
        .kill_cluster()
        .expect("dc-a fails once dc-b took the last commit");

    let group_b = group_b.joined(&client_b).await;
    assert_eq!(
        group_b.consume(&client_b, 10).await,
        (40..50).collect::<Vec<_>>(),
        "the group resumes in dc-b on the next message that dc-b pulled"
    );
}

#[tokio::test]
async fn given_a_group_committing_on_read_when_its_datacenter_fails_should_resume_in_the_peer_skipping_none_and_rereading_at_most_two_intervals()
 {
    const MESSAGES: u64 = 600;
    const PACE: Duration = Duration::from_millis(20);
    const CONSUME_FOR: Duration = Duration::from_secs(6);
    let mut pair = started(positions_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "message", 0..MESSAGES, 100).await;
    wait_until_served(&client_b, linked.shadow(), 0, MESSAGES - 1).await;
    let group_b = Group::create(&client_b, linked.shadow()).await;
    let group_a = Group::join(&client_a, linked.own()).await;

    let mut consumed_at = BTreeMap::new();
    let started_at = Instant::now();
    while started_at.elapsed() < CONSUME_FOR {
        for offset in group_a.poll(&client_a, 1).await {
            consumed_at.insert(offset, Instant::now());
        }
        sleep(PACE).await;
    }
    let failed_at = Instant::now();
    pair.cluster_mut(GeoSide::A)
        .harness_mut()
        .kill_cluster()
        .expect("dc-a fails");
    let last = *consumed_at.keys().last().expect("dc-a consumed");
    assert_eq!(
        consumed_at.keys().copied().collect::<Vec<_>>(),
        (0..=last).collect::<Vec<_>>()
    );

    let group_b = group_b.joined(&client_b).await;
    let resumed = group_b.consume(&client_b, MESSAGES - last - 1).await;
    let first = *resumed.first().expect("dc-b reads");
    assert!(first <= last + 1, "dc-b skipped {} to {first}", last + 1);
    assert_eq!(
        resumed,
        (first..first + resumed.len() as u64).collect::<Vec<_>>(),
        "each message once, in order"
    );
    let bound = PUBLISH_INTERVAL + POLL_INTERVAL;
    // A reconcile pass of dc-b, the round trip over the link, the fold and
    // the adoption commits add to the two intervals, more on a loaded host.
    let slack = Duration::from_secs(2);
    for offset in first..=last {
        let age = failed_at.duration_since(consumed_at[&offset]);
        assert!(
            age <= bound + slack,
            "dc-b re-read offset {offset}, which dc-a consumed {age:?} before it failed; it \
             resumed at {first}"
        );
    }
}

#[tokio::test]
async fn given_a_peer_that_restarts_while_the_group_moves_on_in_the_origin_should_wait_for_the_origins_position_before_its_first_read()
 {
    let mut pair = started(positions_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "message", 0..100, 25).await;
    wait_until_served(&client_b, linked.shadow(), 0, 99).await;
    let group_a = Group::join(&client_a, linked.own()).await;
    assert_eq!(
        group_a.consume(&client_a, 20).await,
        (0..20).collect::<Vec<_>>()
    );
    Group::create(&client_b, linked.shadow())
        .await
        .wait_for_offset(&client_b, Some(19))
        .await;
    drop(client_b);

    pair.cluster_mut(GeoSide::B)
        .stop()
        .await
        .expect("dc-b stops");
    assert_eq!(
        group_a.consume(&client_a, 30).await,
        (20..50).collect::<Vec<_>>()
    );
    group_a.leave(&client_a).await;
    pair.cluster_mut(GeoSide::B)
        .start()
        .await
        .expect("dc-b returns");
    let client_b = pair.b().root_client().await.expect("a client of dc-b");
    let group_b = Group::create(&client_b, linked.shadow())
        .await
        .joined(&client_b)
        .await;

    assert_eq!(
        group_b.consume(&client_b, 5).await,
        (50..55).collect::<Vec<_>>(),
        "the group's first read in dc-b after its return waits for dc-a's position"
    );
}

#[tokio::test]
async fn given_a_group_with_members_in_the_peer_when_the_origin_moves_it_should_keep_the_peers_position_until_its_members_leave()
 {
    let pair = started(positions_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "message", 0..100, 25).await;
    wait_until_served(&client_b, linked.shadow(), 0, 99).await;
    let group_a = Group::create(&client_a, linked.own()).await;
    let group_b = Group::join(&client_b, linked.shadow()).await;
    assert_eq!(
        group_b.consume(&client_b, 10).await,
        (0..10).collect::<Vec<_>>()
    );
    group_a.wait_for_offset(&client_a, Some(9)).await;

    let group_a = group_a.joined(&client_a).await;
    group_a.store(&client_a, 60).await;
    group_a.leave(&client_a).await;
    sleep(QUIET_WAIT).await;
    assert_eq!(
        group_b.offset(&client_b).await,
        Some(9),
        "a position from dc-a does not move a group that has members in dc-b"
    );

    group_b.leave(&client_b).await;
    group_b.wait_for_offset(&client_b, Some(60)).await;
    let group_b = group_b.joined(&client_b).await;
    assert_eq!(
        group_b.consume(&client_b, 5).await,
        (61..66).collect::<Vec<_>>(),
        "the group resumes in dc-b from dc-a's position once its members left"
    );
}

#[tokio::test]
async fn given_a_plain_consumer_storing_in_the_origin_when_it_moves_to_the_peer_should_read_on_from_the_next_pulled_message()
 {
    let mut pair = started(positions_pair()).await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    send_texts(&client_a, linked.own(), 0, "message", 0..100, 25).await;
    wait_until_served(&client_b, linked.shadow(), 0, 99).await;
    let own = Reader::plain(linked.own());
    let mut read = Vec::new();
    while read.len() < 25 {
        let polled = own.poll_manual(&client_a, 5).await;
        if let Some(last) = polled.last().copied() {
            read.extend(polled);
            own.store(&client_a, last).await;
        }
    }
    assert_eq!(read, (0..25).collect::<Vec<_>>());
    // As for a group: only a store that dc-b took survives the kill.
    let shadow = Reader::plain(linked.shadow());
    shadow.wait_for_offset(&client_b, Some(24)).await;
    pair.cluster_mut(GeoSide::A)
        .harness_mut()
        .kill_cluster()
        .expect("dc-a fails once dc-b took the last store");

    let mut resumed = Vec::new();
    let deadline = Instant::now() + DEADLINE;
    while resumed.len() < 10 {
        resumed.extend(shadow.poll_manual(&client_b, 10).await);
        assert!(Instant::now() < deadline, "dc-b read {resumed:?}");
    }
    assert_eq!(
        resumed,
        (25..35).collect::<Vec<_>>(),
        "dc-b reads none of the acknowledged stores again and skips none"
    );
}

/// [`link_pair`] with positions that move four times a second.
fn positions_pair() -> GeoClusterPairBuilder {
    link_pair()
        .extra_env("IGGY_GEO_POSITIONS_PUBLISH_INTERVAL", "250ms")
        .extra_env("IGGY_GEO_POSITIONS_POLL_INTERVAL", "250ms")
        .extra_env("IGGY_SHARDING_RECONCILE_PERIODIC_INTERVAL", "250ms")
}

/// The group [`GROUP`] on partition 0 of one topic of one cluster.
struct Group {
    stream: Identifier,
    topic: Identifier,
}

impl Group {
    async fn create(client: &IggyClient, (stream, topic): (Identifier, Identifier)) -> Self {
        retry(|| async {
            match client.create_consumer_group(&stream, &topic, GROUP).await {
                Err(IggyError::ConsumerGroupNameAlreadyExists(_, _)) => Ok(()),
                created => created.map(|_| ()),
            }
        })
        .await;
        Self { stream, topic }
    }

    async fn join(client: &IggyClient, topic: (Identifier, Identifier)) -> Self {
        Self::create(client, topic).await.joined(client).await
    }

    async fn joined(self, client: &IggyClient) -> Self {
        let group = named(GROUP);
        retry(|| client.join_consumer_group(&self.stream, &self.topic, &group)).await;
        wait_for_consumer_group_assignment(client, &self.stream, &self.topic, &group, 1, DEADLINE)
            .await;
        self
    }

    async fn leave(&self, client: &IggyClient) {
        let group = named(GROUP);
        retry(|| client.leave_consumer_group(&self.stream, &self.topic, &group)).await;
    }

    /// One poll of the next `count` messages under `commit`. Empty when the
    /// cluster refused the poll.
    async fn poll_with(&self, client: &IggyClient, count: u32, commit: CommitPolicy) -> Vec<u64> {
        client
            .poll_messages(
                &self.stream,
                &self.topic,
                0,
                &Consumer::group(named(GROUP)),
                &PollingStrategy::next(),
                PollOptions {
                    count,
                    commit,
                    ..PollOptions::default()
                },
            )
            .await
            .map_or_else(
                |_| Vec::new(),
                |polled| {
                    polled
                        .messages
                        .iter()
                        .map(|message| message.header.offset)
                        .collect()
                },
            )
    }

    async fn poll(&self, client: &IggyClient, count: u32) -> Vec<u64> {
        self.poll_with(client, count, CommitPolicy::OnRead).await
    }

    async fn poll_manual(&self, client: &IggyClient, count: u32) -> Vec<u64> {
        self.poll_with(client, count, CommitPolicy::Manual).await
    }

    /// Store `offset` once, as an application commits a checkpoint, and
    /// wait for the answer.
    async fn commit(&self, client: &IggyClient, offset: u64) {
        client
            .store_consumer_offset(
                &Consumer::group(named(GROUP)),
                &self.stream,
                &self.topic,
                Some(0),
                offset,
            )
            .await
            .expect("the cluster takes the commit");
    }

    async fn store(&self, client: &IggyClient, offset: u64) {
        let consumer = Consumer::group(named(GROUP));
        retry(|| {
            client.store_consumer_offset(&consumer, &self.stream, &self.topic, Some(0), offset)
        })
        .await;
    }

    /// Poll and commit until `count` messages arrived.
    async fn consume(&self, client: &IggyClient, count: u64) -> Vec<u64> {
        let deadline = Instant::now() + DEADLINE;
        let mut offsets = Vec::new();
        while (offsets.len() as u64) < count {
            let left = u32::try_from(count - offsets.len() as u64)
                .unwrap_or(u32::MAX)
                .min(10);
            offsets.extend(self.poll(client, left).await);
            assert!(
                Instant::now() < deadline,
                "the group read {} of {count} messages: {offsets:?}",
                offsets.len()
            );
            sleep(RETRY).await;
        }
        offsets
    }

    async fn offset(&self, client: &IggyClient) -> Option<u64> {
        stored_offset(
            client,
            &Consumer::group(named(GROUP)),
            &self.stream,
            &self.topic,
        )
        .await
    }

    async fn wait_for_offset(&self, client: &IggyClient, expected: Option<u64>) {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let offset = self.offset(client).await;
            if offset == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the group's offset stayed {offset:?}, not {expected:?}"
            );
            sleep(RETRY).await;
        }
    }
}

/// The plain consumer [`REPORTER`] on partition 0 of one topic of one
/// cluster.
struct Reader {
    consumer: Consumer,
    stream: Identifier,
    topic: Identifier,
}

impl Reader {
    fn plain((stream, topic): (Identifier, Identifier)) -> Self {
        Self {
            consumer: Consumer::new(named(REPORTER)),
            stream,
            topic,
        }
    }

    /// One poll of the next `count` messages that commits nothing. Empty
    /// when the cluster refused the poll.
    async fn poll_manual(&self, client: &IggyClient, count: u32) -> Vec<u64> {
        let polled: Vec<u64> = client
            .poll_messages(
                &self.stream,
                &self.topic,
                0,
                &self.consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count,
                    commit: CommitPolicy::Manual,
                    ..PollOptions::default()
                },
            )
            .await
            .map_or_else(
                |_| Vec::new(),
                |polled| {
                    polled
                        .messages
                        .iter()
                        .map(|message| message.header.offset)
                        .collect()
                },
            );
        if polled.is_empty() {
            sleep(RETRY).await;
        }
        polled
    }

    /// Store `offset` once, and wait for the answer.
    async fn store(&self, client: &IggyClient, offset: u64) {
        client
            .store_consumer_offset(&self.consumer, &self.stream, &self.topic, Some(0), offset)
            .await
            .expect("the cluster takes the store");
    }

    async fn wait_for_offset(&self, client: &IggyClient, expected: Option<u64>) {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let offset = stored_offset(client, &self.consumer, &self.stream, &self.topic).await;
            if offset == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the reader's offset stayed {offset:?}, not {expected:?}"
            );
            sleep(RETRY).await;
        }
    }
}

/// The offset that `consumer` reads partition 0 from, `None` when it has
/// none or the cluster refused the read.
async fn stored_offset(
    client: &IggyClient,
    consumer: &Consumer,
    stream: &Identifier,
    topic: &Identifier,
) -> Option<u64> {
    client
        .get_consumer_offset(consumer, stream, topic, Some(0))
        .await
        .ok()
        .flatten()
        .map(|offset| offset.stored_offset)
}

/// Run `call` until it succeeds, as an SDK does for a retryable refusal.
async fn retry<F, Fut, T>(mut call: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, IggyError>>,
{
    let deadline = Instant::now() + DEADLINE;
    loop {
        match call().await {
            Ok(value) => return value,
            Err(error) => {
                assert!(Instant::now() < deadline, "still refused: {error}");
                sleep(RETRY).await;
            }
        }
    }
}
