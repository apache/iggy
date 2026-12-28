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

//! Fetch (API key 1).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::{Future, poll_fn};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use iggy::prelude::{
    DEFAULT_POLL_MAX_BYTES, IGGY_MESSAGE_HEADER_SIZE, IggyError, IggyMessage, PollOptions,
    PolledMessages, PollingStrategy,
};
use kafka_protocol::indexmap::IndexSet;
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::{FetchRequest, FetchResponse};
use kafka_protocol::protocol::Encodable;
use kafka_protocol::records::Record;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::bridge::iggy_bridge::{
    FetchClient, FetchSlot, ONE_MESSAGE_MAX_BYTES, PartitionProbe, SeenEnd, TopicProbe,
};
use crate::bridge::topic_map::validate_kafka_topic_name;
use crate::bridge::{BridgeError, IggyBridge};
use crate::error::Result;
use crate::protocol::api::{
    API_KEY_FETCH, ApiVersionRange, ConnectionState, ERROR_FETCH_SESSION_ID_NOT_FOUND,
    ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE, ERROR_NOT_LEADER_OR_FOLLOWER,
    ERROR_OFFSET_OUT_OF_RANGE, ERROR_REQUEST_TIMED_OUT, ERROR_TOPIC_AUTHORIZATION_FAILED,
    ERROR_UNKNOWN_SERVER_ERROR, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState, HandleOutcome,
    REQUEST_DEADLINE, UNKNOWN_OFFSET,
};
use crate::protocol::bounds_guard::validate_fetch_shape;
use crate::protocol::handlers::{
    CODEC_OFF_WORKER_BYTES, COPY_OFF_WORKER_BYTES, decode_guarded, decode_request, encode_message,
    off_worker, respond_or_close,
};
use crate::protocol::probe_board::{
    Inbox, Mailbox, PROBE_INTERVAL, Run, Snapshot, WaitFrom, WaitGuard,
};
use crate::protocol::record_watch;
use crate::records::{
    BATCH_HEADER_BYTES, RecordCodecError, encode_batch, from_iggy, record_size_bound,
};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_FETCH,
    min_version: 4,
    max_version: 12,
};

/// Longest wait. Leaves 2 s for the last probe and read, so a long wait does not end in 6.
const MAX_WAIT: Duration = REQUEST_DEADLINE.saturating_sub(Duration::from_secs(2));
/// Longest a read waits for its probes. A slow `get_topic` then leaves the request time to read,
/// and the probe still lands on the board for the next Fetch.
const PROBE_WAIT: Duration = Duration::from_secs(2);
/// Most topics one request loads a new probe for, per round, so a request that names many costs
/// Iggy this many `get_topic` calls per round at most.
const MAX_ROUND_TOPICS: usize = 100;
/// How long Fetch answers 6 for an offset it cannot place before it acts on what it sees: a
/// partition that reads as loading is polled, and an offset still past the end answers 1.
///
/// A lag between Iggy nodes clears well within it. A recreated topic does not.
const UNPLACED_GRACE: Duration = Duration::from_secs(30);
/// How long the last good probe of a topic stands in while its refreshes fail.
const LAST_GOOD_TTL: Duration = Duration::from_secs(30);

/// How long one Iggy poll of a partition may take, unless its pages took longer before. A
/// partition whose node stopped then answers 6 long before the request deadline, and the other
/// partitions of the request still answer. A read also starts polls only this long after it takes
/// its slot.
pub(crate) const POLL_DEADLINE: Duration = Duration::from_secs(2);
/// The most a poll of a partition whose pages took long may take. The SDK's own limit for a poll
/// that does not wait, so no poll had longer before.
const MAX_POLL_ALLOWANCE: Duration = Duration::from_secs(10);
/// Polls that one read or `ListOffsets` request runs at once. See [`ReadAhead`].
pub(crate) const POLLS_AT_ONCE: usize = 8;
/// The pause after the first poll of a partition that got no answer before its re-check. It
/// doubles with each re-check that gets no answer either, up to [`MAX_RECHECK_PAUSE`].
const RECHECK_PAUSE: Duration = Duration::from_millis(500);
/// The longest pause between two re-checks of a stalled partition. So a partition stays stalled
/// for at most about this pause and one poll time after its node answers again.
const MAX_RECHECK_PAUSE: Duration = Duration::from_secs(8);
/// How often the log warns again of a partition that stays stalled.
const STALL_WARN_EVERY: Duration = Duration::from_secs(30);

/// Most messages one partition read takes from Iggy, over all its polls.
const MAX_POLL_COUNT: u32 = 1000;

/// First version with sessions and a top-level error code.
const SESSION_MIN_VERSION: i16 = 7;
/// The epochs of a full request. Any other epoch continues a session.
const INITIAL_EPOCH: i32 = 0;
const FINAL_EPOCH: i32 = -1;

/// Without a bridge, the stub. With one, records from Iggy.
///
/// `connection` keeps the partitions that answered its Fetches -1, so its retries skip Iggy for a
/// while, and the offsets it cannot place, so its grace is its own.
pub async fn handle(
    state: &GatewayState,
    connection: &ConnectionState,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    let decoded = decode_request(
        API_KEY_FETCH,
        api_version,
        body,
        |v, b| decode(state, v, b),
        encode_error_response,
        "Fetch",
    );
    let request = match decoded {
        Ok(request) => request,
        Err(outcome) => return outcome,
    };
    let Some(bridge) = &state.bridge else {
        return respond_or_close(encode_response(api_version, &request), "Fetch");
    };
    // Kafka answers an unknown session the same way. The client then sends a full request.
    if !is_full(api_version, &request) {
        tracing::debug!(
            session_id = request.session_id,
            session_epoch = request.session_epoch,
            "Fetch continues a session this gateway never opened"
        );
        return respond_or_close(
            encode_error_response(api_version, ERROR_FETCH_SESSION_ID_NOT_FOUND),
            "Fetch",
        );
    }

    let (responses, slot) = fetch(bridge, state, connection, &request).await;
    let record_bytes: usize = responses
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.records.as_ref().map_or(0, Bytes::len))
        .sum();
    // The records are encoded already, so this is a plain copy.
    let encoded = off_worker(record_bytes >= COPY_OFF_WORKER_BYTES, || {
        encode_inner(api_version, responses, ERROR_NONE)
    });
    // The slot covers the read and the encode. A slow socket must not hold it.
    drop(slot);
    respond_or_close(encoded, "Fetch")
}

/// Well-formed Fetch response. Uses top-level `error_code` at v7+, or a single
/// placeholder topic/partition with per-partition `error_code` below v7.
///
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> Result<Bytes> {
    if version >= SESSION_MIN_VERSION {
        return encode_inner(version, Vec::new(), error_code);
    }
    // No top-level error field below v7; the error surfaces on the placeholder partition instead.
    let topics = vec![
        FetchableTopicResponse::default().with_partitions(vec![partition_response(0, error_code)]),
    ];
    encode_inner(version, topics, ERROR_NONE)
}

/// Stub: discard the payload and return a retriable error so clients don't mistake "no real
/// data yet" for a genuinely empty partition (same philosophy as Produce).
///
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_response(version: i16, req: &FetchRequest) -> Result<Bytes> {
    let topics = req
        .topics
        .iter()
        .map(|topic| {
            FetchableTopicResponse::default()
                .with_topic(topic.topic.clone())
                .with_partitions(
                    topic
                        .partitions
                        .iter()
                        .map(|p| partition_response(p.partition, ERROR_NOT_LEADER_OR_FOLLOWER))
                        .collect(),
                )
        })
        .collect();
    encode_inner(version, topics, ERROR_NONE)
}

fn decode(state: &GatewayState, version: i16, body: Bytes) -> Result<FetchRequest> {
    decode_guarded::<FetchRequest>(version, body, |v, b| {
        validate_fetch_shape(v, b, state.max_frame_size)
    })
}

/// Whether `request` names every partition it wants. Anything else continues a session, and
/// this gateway opens none: it always answers `session_id` 0.
const fn is_full(version: i16, request: &FetchRequest) -> bool {
    version < SESSION_MIN_VERSION || matches!(request.session_epoch, INITIAL_EPOCH | FINAL_EPOCH)
}

/// Reads every requested partition once. When that finds nothing, waits for records up to
/// `max_wait_ms` and reads again.
///
/// Returns the read slot too, if the read took one. Keep it until the response is encoded.
async fn fetch(
    bridge: &Arc<IggyBridge>,
    state: &GatewayState,
    connection: &ConnectionState,
    request: &FetchRequest,
) -> (Vec<FetchableTopicResponse>, Option<FetchSlot>) {
    let started = Instant::now();
    let give_up_at = started + REQUEST_DEADLINE;
    let fetch = Fetch::new(bridge, state, connection, request, give_up_at);
    // A shared probe will do: an offset past it goes to a poll, not straight to a 1.
    let since = state.probe_board.recent(started);
    let on_board = fetch.on_board(since);
    let writes = if can_wait(request) {
        fetch.writes(&on_board)
    } else {
        Writes::new()
    };
    let probes = fetch.probe_all(on_board).await;
    let (mut answers, mut slot) = fetch.read(&probes, &Watched::default()).await;
    if waits(request, &answers) {
        // No slot while it waits.
        drop(slot);
        let held: Vec<bool> = answers
            .iter()
            .map(|answer| retried_at_once(answer.error_code))
            .collect();
        let wait_until = started + fetch.max_wait;
        let (probes, watched) = fetch
            .wait(
                (probes, writes),
                &held,
                request.min_bytes,
                since,
                wait_until,
            )
            .await;
        // Kafka reads again when the wait ends, too.
        (answers, slot) = fetch.read(&probes, &watched).await;
    }
    (group(request, &fetch.wanted, answers), slot)
}

/// Whether `request` allows a wait for records at all.
const fn can_wait(request: &FetchRequest) -> bool {
    request.max_wait_ms > 0 && request.min_bytes > 0
}

/// Kafka answers at once when a partition fails, when the request allows no wait, or when the
/// records read reach `min_bytes`. Otherwise it waits.
///
/// A 6 or a -1 waits too. See [`retried_at_once`].
fn waits(request: &FetchRequest, answers: &[PartitionData]) -> bool {
    let min_bytes = usize::try_from(request.min_bytes).unwrap_or(0);
    let record_bytes: usize = answers
        .iter()
        .map(|answer| answer.records.as_ref().map_or(0, Bytes::len))
        .sum();
    can_wait(request)
        && !answers.is_empty()
        && record_bytes < min_bytes
        && answers
            .iter()
            .all(|answer| answer.error_code == ERROR_NONE || retried_at_once(answer.error_code))
}

/// Codes the Java consumer fetches again at once after. Sent at once, they make it spin, so they
/// wait out the request instead.
const fn retried_at_once(code: i16) -> bool {
    matches!(
        code,
        ERROR_NOT_LEADER_OR_FOLLOWER | ERROR_UNKNOWN_SERVER_ERROR
    )
}

fn wait_time(max_wait_ms: i32) -> Duration {
    Duration::from_millis(u64::try_from(max_wait_ms).unwrap_or(0)).min(MAX_WAIT)
}

/// When a -1 hold that starts at `now` ends: after the request's wait, but at least
/// [`PROBE_INTERVAL`] on. A consumer with a short wait then reads a stuck partition at most ten
/// times a second.
fn hold_until(now: Instant, max_wait: Duration) -> Instant {
    now + max_wait.max(PROBE_INTERVAL)
}

/// When a read stops waiting for probes: [`PROBE_WAIT`] from now, or `cap` if that comes first.
fn probe_deadline(cap: Instant) -> Instant {
    (Instant::now() + PROBE_WAIT).min(cap)
}

/// The topics to load a new probe for: each one whose newest probe started before `since`, the
/// oldest first, at most [`MAX_ROUND_TOPICS`].
fn stale_topics(snapshots: &[Option<Arc<Snapshot>>], since: Instant) -> Vec<usize> {
    let started = |topic: usize| snapshots[topic].as_ref().map(|snapshot| snapshot.started);
    let mut stale: Vec<usize> = (0..snapshots.len())
        .filter(|&topic| started(topic).is_none_or(|started| started < since))
        .collect();
    // No probe sorts first, then the oldest, so each topic gets its turn.
    stale.sort_by_key(|&topic| started(topic));
    stale.truncate(MAX_ROUND_TOPICS);
    stale
}

/// The topics wait round `turn` probes: the next [`MAX_ROUND_TOPICS`] of `count`, in turn.
fn round(turn: usize, count: usize) -> impl Iterator<Item = usize> {
    let start = turn.saturating_mul(MAX_ROUND_TOPICS) % count.max(1);
    (start..start + MAX_ROUND_TOPICS.min(count)).map(move |topic| topic % count)
}

/// Whether records of history `incarnation` come from another history of their partition than
/// `probe`, as when the topic was deleted and made again under its name between the two. A
/// history of 0 is unknown.
const fn other_history(incarnation: u64, probe: PartitionProbe) -> bool {
    incarnation != 0 && probe.incarnation != 0 && incarnation != probe.incarnation
}

/// Raises `in_hand` to the ends of partitions that a record wait saw past it, in the same
/// partition history. In a cluster, the probe can read a node that lags, and the read then gets
/// the records from the primary. Whether it raised a watermark.
fn raise_to_seen(in_hand: &mut core::result::Result<InHand, i16>, seen: &[SeenEnd]) -> bool {
    let Ok(in_hand) = in_hand else {
        return false;
    };
    let Some(raised) = in_hand.probe.with_ends(seen) else {
        return false;
    };
    in_hand.probe = Arc::new(raised);
    true
}

/// The gateway writes to the topics that a Fetch can wait on, by topic index, from before its first
/// read. The board keeps a topic with a receiver, so it still knows of a write between that read
/// and the wait.
type Writes = BTreeMap<usize, watch::Receiver<Option<Instant>>>;

/// Waits for the next gateway write to any of the topics behind `writes`, then returns the topics
/// written, at most [`MAX_ROUND_TOPICS`], each with the time of its write, and marks them seen.
/// Pends while no write can come.
async fn next_writes(writes: &mut Writes) -> Vec<(usize, Instant)> {
    let first = {
        let mut changes: Vec<_> = writes
            .iter_mut()
            .map(|(&topic, write)| (topic, Some(Box::pin(write.changed()))))
            .collect();
        poll_fn(|context| {
            for (topic, slot) in &mut changes {
                let Some(change) = slot else { continue };
                match change.as_mut().poll(context) {
                    // `changed` marks this write seen.
                    Poll::Ready(Ok(())) => return Poll::Ready(*topic),
                    // Only a dropped board ends the channel. The board keeps a watched topic.
                    Poll::Ready(Err(_)) => *slot = None,
                    Poll::Pending => {}
                }
            }
            Poll::Pending
        })
        .await
    };
    let mut written = Vec::new();
    if let Some(write) = writes.get_mut(&first) {
        written.push((first, written_at(write)));
    }
    written.extend(
        writes
            .iter_mut()
            .filter(|(topic, write)| **topic != first && write.has_changed().unwrap_or(false))
            .take(MAX_ROUND_TOPICS - 1)
            .map(|(&topic, write)| (topic, written_at(write))),
    );
    written
}

/// When the newest write that `write` shows ended. Marks it seen.
fn written_at(write: &mut watch::Receiver<Option<Instant>>) -> Instant {
    let seen = *write.borrow_and_update();
    seen.unwrap_or_else(Instant::now)
}

/// Puts `topic` before the other probes that are `due`, with `since` as the oldest start that its
/// probe can have, or the later one that it has there already.
fn put_first(due: &mut VecDeque<(usize, Instant)>, topic: usize, mut since: Instant) {
    due.retain(|&(other, start)| {
        if other == topic {
            since = since.max(start);
        }
        other != topic
    });
    due.push_front((topic, since));
}

/// The topics behind `writes` whose last gateway write ended at `since` or later, each with the
/// time of that write, at most [`MAX_ROUND_TOPICS`]. Marks each write seen.
fn writes_since(writes: &mut Writes, since: Instant) -> Vec<(usize, Instant)> {
    writes
        .iter_mut()
        .filter_map(|(&topic, write)| {
            let written = (*write.borrow_and_update())?;
            (written >= since).then_some((topic, written))
        })
        .take(MAX_ROUND_TOPICS)
        .collect()
}

/// One request: what it asks for, and what bounds it.
struct Fetch<'a> {
    bridge: &'a Arc<IggyBridge>,
    state: &'a GatewayState,
    /// What this connection's earlier Fetches left. See [`ConnectionState`].
    connection: &'a ConnectionState,
    wanted: Vec<Wanted<'a>>,
    /// Each topic to probe once, in request order.
    topics: Vec<&'a str>,
    response_bytes: usize,
    give_up_at: Instant,
    /// The request's wait, at most [`MAX_WAIT`].
    max_wait: Duration,
}

impl<'a> Fetch<'a> {
    fn new(
        bridge: &'a Arc<IggyBridge>,
        state: &'a GatewayState,
        connection: &'a ConnectionState,
        request: &'a FetchRequest,
        give_up_at: Instant,
    ) -> Self {
        let (wanted, topics) = wanted(request);
        Self {
            bridge,
            state,
            connection,
            wanted,
            topics,
            response_bytes: response_bytes(request.max_bytes, state.max_frame_size),
            give_up_at,
            max_wait: wait_time(request.max_wait_ms),
        }
    }

    /// What the board has of each topic, and which topics need a new probe to have one from `since`
    /// or later. See [`stale_topics`].
    fn on_board(&self, since: Instant) -> OnBoard {
        let board = &self.state.probe_board;
        let snapshots: Vec<_> = self
            .topics
            .iter()
            .map(|&topic| board.newest(topic))
            .collect();
        let stale = stale_topics(&snapshots, since);
        OnBoard {
            snapshots,
            stale,
            since,
        }
    }

    /// The gateway writes to each topic that has a probe in `on_board` or gets one. A partition of
    /// any other topic answers 6, so it does not wait for one. Without these receivers, the board
    /// can forget the topics, since any client can name them.
    fn writes(&self, on_board: &OnBoard) -> Writes {
        let probed = on_board
            .snapshots
            .iter()
            .enumerate()
            .filter(|(_, snapshot)| snapshot.is_some())
            .map(|(topic, _)| topic);
        let topics: BTreeSet<usize> = probed.chain(on_board.stale.iter().copied()).collect();
        let board = &self.state.probe_board;
        topics
            .into_iter()
            .map(|topic| (topic, board.writes(self.topics[topic])))
            .collect()
    }

    /// Each topic's probe: the one in `on_board`, or a new one for its stale topics, at most
    /// [`MAX_ROUND_TOPICS`].
    ///
    /// Waits for the new ones at most [`PROBE_WAIT`]. Other topics keep an older probe, or answer 6
    /// without one.
    async fn probe_all(&self, on_board: OnBoard) -> Probes {
        let OnBoard {
            mut snapshots,
            stale,
            since,
        } = on_board;
        let board = &self.state.probe_board;
        let deadline = probe_deadline(self.give_up_at);
        for topic in stale {
            let probe = self.probe_topic(self.topics[topic], since, deadline);
            if let Some(snapshot) = probe.await {
                snapshots[topic] = Some(snapshot);
            }
        }
        let now = Instant::now();
        snapshots
            .into_iter()
            .zip(&self.topics)
            .map(|(snapshot, &topic)| {
                let mut in_hand = snapshot.map_or(Err(ERROR_NOT_LEADER_OR_FOLLOWER), |snapshot| {
                    readable(&snapshot, now)
                });
                if self.bridge.record_waits_on() {
                    let _: bool = raise_to_seen(&mut in_hand, &board.seen(topic, now));
                }
                in_hand
            })
            .collect()
    }

    /// Where each partition that waits waits from, by topic: its fetch offset, or the end of its
    /// probe past it, since a Fetch that still waits there wants more records. Each with the
    /// history of the partition in the probe. `held` marks the partitions that do not wait.
    fn wait_offsets(&self, held: &[bool], probes: &Probes) -> Vec<Vec<WaitFrom>> {
        let mut waits: Vec<Vec<WaitFrom>> = vec![Vec::new(); self.topics.len()];
        for (want, _) in self.wanted.iter().zip(held).filter(|&(_, &held)| !held) {
            if let (Ok(at), Ok(offset)) = (&want.probe_at, u64::try_from(want.fetch_offset)) {
                let probe = probes[at.topic]
                    .as_ref()
                    .ok()
                    .and_then(|in_hand| in_hand.probe.get(at.index));
                waits[at.topic].push(WaitFrom {
                    partition: at.index,
                    offset: offset.max(probe.map_or(0, |probe| probe.high_watermark)),
                    incarnation: probe.map_or(0, |probe| probe.incarnation),
                });
            }
        }
        waits
    }

    /// Registers each partition that waits on the probe board, so that the record watch of its
    /// topic waits in Iggy from there, notifies `wake`, and puts the records that it reads in
    /// `mailbox`. Keeps each guard of `waits`, by topic index, whose offsets have not changed. See
    /// [`Self::wait_offsets`].
    fn wait_on(
        &self,
        waits: &mut BTreeMap<usize, WaitGuard>,
        held: &[bool],
        probes: &Probes,
        (wake, mailbox): (&Arc<Notify>, &Arc<Mailbox>),
    ) {
        let board = &self.state.probe_board;
        for (topic, partitions) in self.wait_offsets(held, probes).into_iter().enumerate() {
            if partitions.is_empty() {
                continue;
            }
            if waits
                .get(&topic)
                .is_some_and(|waiting| waiting.partitions() == partitions)
            {
                continue;
            }
            // The new guard first, so the topic never looks free of waits in between.
            let inbox = Inbox::new(Arc::clone(mailbox), topic);
            let guard = board.wait_on(self.topics[topic], partitions, wake, Some(&inbox));
            drop(waits.insert(topic, guard));
        }
    }

    /// Starts the record watch of each topic in `waits`, which are on the board already, so a watch
    /// that ends meanwhile sees them. While no place is free, the other topics keep to the probe
    /// rounds. See `record_watch`.
    fn start_watches(&self, waits: &BTreeMap<usize, WaitGuard>) {
        let board = &self.state.probe_board;
        let shares = self
            .connection
            .record_watch_shares(self.bridge.record_watches_per_connection());
        for &topic in waits.keys() {
            if !record_watch::start(self.bridge, board, self.topics[topic], shares) {
                break;
            }
        }
    }

    /// Where the records that record waits read for this Fetch go: a run for each partition that
    /// waits, from its fetch offset on, up to its `partition_max_bytes` and [`MAX_POLL_COUNT`]
    /// records, and at most the size of the response in all. With record waits off, a mailbox
    /// that keeps nothing. See [`Mailbox`].
    fn mailbox(&self, held: &[bool]) -> Mailbox {
        if !self.bridge.record_waits_on() {
            return Mailbox::default();
        }
        let reads = self
            .wanted
            .iter()
            .zip(held)
            .filter(|&(_, &held)| !held)
            .filter_map(|(want, _)| {
                let at = want.probe_at.ok()?;
                let offset = u64::try_from(want.fetch_offset).ok()?;
                let budget = want.max_bytes.min(self.response_bytes);
                Some(((at.topic, at.index), offset, budget))
            });
        let most = usize::try_from(MAX_POLL_COUNT).unwrap_or(usize::MAX);
        Mailbox::new(self.response_bytes, most, reads)
    }

    /// `topic`'s probe from the board, started at `since` or later. `None` if none comes by
    /// `deadline`.
    async fn probe_topic(
        &self,
        topic: &str,
        since: Instant,
        deadline: Instant,
    ) -> Option<Arc<Snapshot>> {
        let load = || {
            let (bridge, name) = (Arc::clone(self.bridge), topic.to_owned());
            async move {
                let probe = bridge.probe(&name).await;
                probe.map(Arc::new).map_err(|error| refusal(&name, &error))
            }
        };
        self.state
            .probe_board
            .probe(topic, since, deadline, load)
            .await
    }

    /// Whether `partition` of `topic` still answers 6 for reading as loading. See
    /// [`sight_loading`].
    fn loading(&self, topic: &str, partition: u32) -> bool {
        sight_loading(&self.state.loading, topic, partition, Instant::now())
    }

    /// How long a poll of `partition` of `topic` that starts at `now` may take. `None` while the
    /// partition stalls, and then its re-check starts at `end` when one is due. See
    /// [`PollRecord`].
    fn admit(&self, topic: &str, partition: u32, end: u64, now: Instant) -> Option<Duration> {
        let records = &self.state.poll_records;
        match admit(records, topic, partition, now) {
            Admit::Poll(allowance) => Some(allowance),
            Admit::Stalled { recheck_due } => {
                if recheck_due {
                    recheck(self.bridge, records, topic, partition, end);
                }
                None
            }
        }
    }

    /// Probes until the bytes waiting reach `min_bytes`, a partition fails, or `wait_until`
    /// passes. Holds no slot while it waits.
    ///
    /// Each probe interval of the board, [`PROBE_INTERVAL`] by default, a round probes the next
    /// [`MAX_ROUND_TOPICS`] topics. A gateway write to a topic probes it at once, unless the record
    /// waits in Iggy cover the Fetch there (see [`WaitGuard::covered`]). Such a write stays open
    /// until the waits see records of its topic after it, and it probes when they stop covering the
    /// Fetch first. A record that the record watch of a topic sees past a partition that waits
    /// wakes it with no probe, also while it waits for one, and a write to another partition wakes
    /// nothing. One in a newer history of the partition shows that the topic was made again. The
    /// Fetch then probes it before the topics that are left, or takes a probe of another Fetch that
    /// shows the new history. A topic not probed keeps its last probe.
    ///
    /// `held` marks partitions that answered 6 or -1. They wait it out and end no wait.
    ///
    /// `probed_since` is the oldest start of a fresh probe in hand. One of `writes` that ended
    /// after it may not show in the probes, so those topics probe at once. An older probe, kept
    /// when a refresh failed, is stale by the first round.
    ///
    /// Returns the probes, and what the record waits did for the Fetch. See [`Watched`].
    async fn wait(
        &self,
        (mut probes, mut writes): (Probes, Writes),
        held: &[bool],
        min_bytes: i32,
        probed_since: Instant,
        wait_until: Instant,
    ) -> (Probes, Watched) {
        let board = &self.state.probe_board;
        if held.iter().all(|&held| held) {
            // No write ends this wait.
            drop(writes);
            sleep_until(wait_until).await;
            let on_board = self.on_board(board.recent(Instant::now()));
            return (self.probe_all(on_board).await, Watched::default());
        }
        let min_bytes = u64::try_from(min_bytes).unwrap_or(0);
        let wake = Arc::new(Notify::new());
        let mut waits = BTreeMap::new();
        // With record waits off, no watch marks an end, wakes a Fetch or reads records for it.
        let watched = self.bridge.record_waits_on();
        let mailbox = Arc::new(self.mailbox(held));
        if watched {
            self.wait_on(&mut waits, held, &probes, (&wake, &mailbox));
            self.start_watches(&waits);
        }
        let mut missed = writes_since(&mut writes, probed_since);
        let mut left = LeftWrites::default();
        // The topics to probe, each with the oldest start that a probe of it can have. A record
        // that a watch sees cuts the probes short, and the rest stay here.
        let mut due: VecDeque<(usize, Instant)> = VecDeque::new();
        let (mut turn, mut in_round) = (0, false);
        // Kept across write wakes, so steady writes to one topic do not stop the rounds.
        let mut round_at = (Instant::now() + board.interval()).min(wait_until);
        // A record that a watch saw before the waits were on the board marked its end there.
        let mut seen_first = watched;
        let uncovered = loop {
            if Instant::now() >= wait_until {
                break self.last_look(held, &waits, &mut probes);
            }
            let cause = if seen_first {
                seen_first = false;
                Woke::Missed
            } else if !due.is_empty() {
                Woke::ToProbe
            } else if missed.is_empty() {
                tokio::select! {
                    () = sleep_until(round_at) => Woke::Round,
                    written = next_writes(&mut writes) => Woke::Written(written),
                    () = wake.notified() => Woke::Seen,
                }
            } else {
                Woke::Written(std::mem::take(&mut missed))
            };
            // Whether a record watch woke the Fetch, or may have seen something before it waited.
            let mut seen = matches!(cause, Woke::Missed | Woke::Seen);
            // A write needs a probe that started after it, unless the record waits cover the Fetch
            // there: they read the records of the write and wake it with them. A round needs a
            // probe newer than the last.
            match cause {
                Woke::Missed | Woke::ToProbe | Woke::Seen => {}
                Woke::Written(written) => due.extend(left.leave_covered(written, &waits)),
                Woke::Round => {
                    let since = board.recent(Instant::now());
                    due.extend(round(turn, self.topics.len()).map(|topic| (topic, since)));
                    turn += 1;
                    in_round = true;
                }
            }
            // Whether a probe or a record wait brought news.
            let mut fresh = false;
            while let Some(&(topic, since)) = due.front() {
                let probe = self.probe_topic(self.topics[topic], since, wait_until);
                // A probe that is cut short or late still lands on the board for the next one.
                let snapshot = tokio::select! {
                    biased;
                    snapshot = probe => snapshot,
                    // The records that the watch read are in the mailbox already.
                    () = wake.notified() => {
                        seen = true;
                        break;
                    }
                };
                let _: Option<(usize, Instant)> = due.pop_front();
                if let Some(snapshot) = snapshot {
                    left.probed(topic, snapshot.started);
                    probes[topic] = readable(&snapshot, Instant::now());
                    fresh = true;
                }
                // The records of a topic made again can end the wait, and the next probe can be slow.
                if waits
                    .get(&topic)
                    .is_some_and(|wait| wait.replaced().is_some())
                {
                    break;
                }
            }
            if in_round && due.is_empty() {
                in_round = false;
                round_at = (Instant::now() + board.interval()).min(wait_until);
            }
            if seen {
                fresh |= self.follow_replaced(&waits, &mut due, &mut probes, &mut left);
            }
            let now = Instant::now();
            for (&topic, wait) in &waits {
                fresh |= raise_to_seen(&mut probes[topic], &wait.seen(now));
                left.settle(topic, wait);
            }
            // The probes in hand already fell short, so only news can make the wait ready. Their
            // size estimate can reach `min_bytes` while the read did not, and a wake with nothing
            // new, as when a record wait ends with no records, must not end the wait on it.
            if fresh && ready(&self.wanted, held, &probes, self.response_bytes, min_bytes) {
                // A wait that ended early leaves the idle partitions to the next Fetch.
                break HashSet::new();
            }
            missed.extend(left.lapsed(&waits));
            if watched {
                self.wait_on(&mut waits, held, &probes, (&wake, &mailbox));
            }
        };
        drop(waits);
        let runs = mailbox.take();
        (probes, Watched { runs, uncovered })
    }

    /// Follows each topic of `waits` that a record wait saw made again. If the newest probe on the
    /// board shows the new history, as one for another Fetch can, that probe goes to `probes`,
    /// however old it is. Otherwise the topic goes to the front of `due`, for a probe that starts
    /// after the record wait saw it. Whether a probe went to `probes`.
    fn follow_replaced(
        &self,
        waits: &BTreeMap<usize, WaitGuard>,
        due: &mut VecDeque<(usize, Instant)>,
        probes: &mut Probes,
        left: &mut LeftWrites,
    ) -> bool {
        let mut fresh = false;
        for (&topic, wait) in waits {
            let Some(at) = wait.replaced() else {
                continue;
            };
            match self.state.probe_board.newest(self.topics[topic]) {
                Some(snapshot) if wait.shown_by(&snapshot) => {
                    left.probed(topic, snapshot.started);
                    probes[topic] = readable(&snapshot, Instant::now());
                    fresh = true;
                }
                // It failed, or read a node that lags. The next round probes the topic again.
                Some(snapshot) if snapshot.started >= at => {}
                _ => put_first(due, topic, at),
            }
        }
        fresh
    }

    /// Raises `probes` to the ends that record waits saw, once the wait ran out, and returns the
    /// partitions that wait, except the `held` ones and those that `waits` cover.
    fn last_look(
        &self,
        held: &[bool],
        waits: &BTreeMap<usize, WaitGuard>,
        probes: &mut Probes,
    ) -> HashSet<(usize, u32)> {
        let now = Instant::now();
        let mut uncovered: HashSet<(usize, u32)> = self
            .wanted
            .iter()
            .zip(held)
            .filter(|&(_, &held)| !held)
            .filter_map(|(want, _)| want.probe_at.ok())
            .filter(|at| !waits.contains_key(&at.topic))
            .map(|at| (at.topic, at.index))
            .collect();
        for (&topic, wait) in waits {
            let (seen, missed) = wait.seen_and_uncovered(now);
            let _: bool = raise_to_seen(&mut probes[topic], &seen);
            uncovered.extend(missed.into_iter().map(|partition| (topic, partition)));
        }
        uncovered
    }

    /// One answer per requested partition, in request order, and the read slot, if taken. A
    /// partition with a run of records in `watched` from its offset on serves them with no first
    /// poll.
    async fn read(
        &self,
        probes: &Probes,
        watched: &Watched,
    ) -> (Vec<PartitionData>, Option<FetchSlot>) {
        Reader::new(self).read_all(probes, watched).await
    }
}

/// What the record waits did for a waiting Fetch, for the read after its wait.
#[derive(Debug, Default)]
struct Watched {
    /// The records that they read for it. The read serves them with no poll.
    runs: Runs,
    /// The partitions, by topic index and partition, that none of them covered when the wait ran
    /// out. In a cluster, records can be there that the probe does not show, so the read polls. It
    /// polls without a cluster too, which the roster does not tell from a cluster of one node.
    uncovered: HashSet<(usize, u32)>,
}

/// The records that record waits read for a waiting Fetch, by topic index and partition. See
/// [`Mailbox`].
type Runs = HashMap<(usize, u32), Run>;

/// The gateway writes that a waiting Fetch left to the record waits that cover it, by topic index
/// and partition, each with the end of the newest. See [`WaitGuard::covered`].
///
/// A write names only its topic, so it stays open on each partition that the Fetch waits on there,
/// until a record wait sees records of that partition after it, or a probe of the topic that
/// started after it lands. One whose partition the waits stop covering first goes to a probe.
#[derive(Debug, Default)]
struct LeftWrites(HashMap<(usize, u32), Instant>);

impl LeftWrites {
    /// Leaves each write of `written`, a topic and the end of the write, whose topic `waits`
    /// cover to the record waits. Returns the others, which need a probe that started after them.
    fn leave_covered(
        &mut self,
        written: Vec<(usize, Instant)>,
        waits: &BTreeMap<usize, WaitGuard>,
    ) -> Vec<(usize, Instant)> {
        let mut due = Vec::new();
        for (topic, at) in written {
            let Some(wait) = waits.get(&topic).filter(|wait| wait.covered()) else {
                due.push((topic, at));
                continue;
            };
            for from in wait.partitions() {
                let newest = self.0.entry((topic, from.partition)).or_insert(at);
                *newest = (*newest).max(at);
            }
        }
        due
    }

    /// Settles the writes to `topic` with a probe of it that started at `started`, each that
    /// ended before it.
    fn probed(&mut self, topic: usize, started: Instant) {
        self.0
            .retain(|&(written, _), &mut at| written != topic || started < at);
    }

    /// Settles the write to each partition of `topic` on which the record waits behind `wait` saw
    /// records after it.
    fn settle(&mut self, topic: usize, wait: &WaitGuard) {
        self.0.retain(|&(written, partition), &mut at| {
            written != topic || !wait.records_since(partition, at)
        });
    }

    /// Takes out each write on a partition that `waits` no longer cover, as after its record wait
    /// failed. Returns each topic of those, with the newest write, for a probe that starts after
    /// it.
    fn lapsed(&mut self, waits: &BTreeMap<usize, WaitGuard>) -> Vec<(usize, Instant)> {
        let mut lapsed: BTreeMap<usize, Instant> = BTreeMap::new();
        for ((topic, _), at) in self.0.extract_if(|&(topic, partition), _| {
            !waits.get(&topic).is_some_and(|wait| wait.covers(partition))
        }) {
            let newest = lapsed.entry(topic).or_insert(at);
            *newest = (*newest).max(at);
        }
        lapsed.into_iter().collect()
    }
}

/// What woke a waiting Fetch.
enum Woke {
    /// Nothing: the first look, for records that a watch saw before the Fetch waited.
    Missed,
    /// Nothing: some topics are left to probe.
    ToProbe,
    /// A record watch saw a record past a partition that the Fetch waits on, or a newer history of
    /// one.
    Seen,
    /// Gateway writes to these topics, each with the time that it ended.
    Written(Vec<(usize, Instant)>),
    /// The probe round.
    Round,
}

/// One requested partition.
struct Wanted<'a> {
    /// Its topic entry in the request.
    entry: usize,
    topic: &'a str,
    partition: i32,
    fetch_offset: i64,
    max_bytes: usize,
    /// Where its probe is, or the code it answers without asking Iggy.
    probe_at: core::result::Result<ProbeAt, i16>,
}

/// Where a partition's probe is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProbeAt {
    /// Its topic's place in `Fetch::topics`.
    topic: usize,
    index: u32,
}

/// Each requested partition once, in request order, and each topic to probe once. A repeat
/// keeps the first entry.
///
/// The Java consumer drops a whole response that leaves out a partition it asked for.
fn wanted(request: &FetchRequest) -> (Vec<Wanted<'_>>, Vec<&str>) {
    let total = request
        .topics
        .iter()
        .map(|topic| topic.partitions.len())
        .sum();
    let mut seen = HashSet::with_capacity(total);
    let mut wanted = Vec::with_capacity(total);
    let mut topics = IndexSet::new();
    for (entry, topic) in request.topics.iter().enumerate() {
        let name = topic.topic.as_str();
        // A name Kafka refuses answers 3 here, so it never takes a place on the probe board.
        let named = validate_kafka_topic_name("kafka_topic", name)
            .map_err(|_| ERROR_UNKNOWN_TOPIC_OR_PARTITION);
        for partition in &topic.partitions {
            if !seen.insert((name, partition.partition)) {
                continue;
            }
            let probe_at = named
                .and_then(|()| {
                    u32::try_from(partition.partition).map_err(|_| ERROR_UNKNOWN_TOPIC_OR_PARTITION)
                })
                .map(|index| ProbeAt {
                    topic: topics.insert_full(name).0,
                    index,
                });
            wanted.push(Wanted {
                entry,
                topic: name,
                partition: partition.partition,
                fetch_offset: partition.fetch_offset,
                max_bytes: usize::try_from(partition.partition_max_bytes).unwrap_or(0),
                probe_at,
            });
        }
    }
    (wanted, topics.into_iter().collect())
}

/// Record bytes the whole response may carry: `max_bytes`, at most one frame.
fn response_bytes(max_bytes: i32, max_frame_size: usize) -> usize {
    usize::try_from(max_bytes).unwrap_or(0).min(max_frame_size)
}

/// Per topic in `Fetch::topics`, its probe, or one code for the whole topic.
type Probes = Vec<core::result::Result<InHand, i16>>;

/// What the probe board has of the topics of a Fetch. See [`Fetch::on_board`].
struct OnBoard {
    /// The newest probe of each topic in `Fetch::topics`, if any.
    snapshots: Vec<Option<Arc<Snapshot>>>,
    /// The topics that need a new probe, which starts at `since` or later.
    stale: Vec<usize>,
    since: Instant,
}

/// A topic's probe, as a read uses it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct InHand {
    probe: Arc<TopicProbe>,
    /// The last good probe of a refresh that failed. Records can have come since, so it never
    /// proves a consumer caught up.
    stale: bool,
}

/// The probe to read with at `now`. A refresh that failed with a code the consumer retries at
/// once gives way to the last good probe for [`LAST_GOOD_TTL`], so a blip in `get_topic` leaves
/// the polls to decide rather than answering 6 or -1 for partitions that hold records.
fn readable(snapshot: &Snapshot, now: Instant) -> core::result::Result<InHand, i16> {
    match (&snapshot.probe, &snapshot.last_good) {
        (Ok(probe), _) => Ok(InHand {
            probe: Arc::clone(probe),
            stale: false,
        }),
        (Err(code), Some(good))
            if retried_at_once(*code)
                && now.saturating_duration_since(good.started) < LAST_GOOD_TTL =>
        {
            Ok(InHand {
                probe: Arc::clone(&good.probe),
                stale: true,
            })
        }
        (Err(code), _) => Err(*code),
    }
}

/// Whether a partition now fails, as an error ends Kafka's wait too, or the bytes waiting reach
/// `min_bytes`. Skips `held` partitions.
fn ready(
    wanted: &[Wanted<'_>],
    held: &[bool],
    probes: &Probes,
    response_bytes: usize,
    min_bytes: u64,
) -> bool {
    let mut waiting = 0u64;
    for (want, _) in wanted.iter().zip(held).filter(|&(_, &held)| !held) {
        match position(want, probes) {
            Position::Refused(_) => return true,
            // Past the end of this probe, or no message kept. A newer probe, or the read after
            // the wait, decides. A load answers a 6, which waits out the request anyway, and past
            // the grace the read after the wait polls it.
            Position::CaughtUp { .. } | Position::Unsure { .. } | Position::Loading { .. } => {}
            Position::Behind { offset, probe, .. } => {
                let budget = want.max_bytes.min(response_bytes);
                waiting = waiting.saturating_add(bytes_waiting(offset, probe, budget));
            }
        }
    }
    waiting >= min_bytes
}

/// Estimated bytes past `offset`, at most `budget`. Kafka's delayed fetch counts the same way.
fn bytes_waiting(offset: u64, probe: PartitionProbe, budget: usize) -> u64 {
    probe
        .high_watermark
        .saturating_sub(offset)
        .saturating_mul(probe.average_size)
        .min(u64::try_from(budget).unwrap_or(u64::MAX))
}

/// Where a requested offset stands against the probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    /// Answer this code, with no records.
    Refused(i16),
    /// At the high watermark of a probe that is not stale. Answer 0, with no records.
    CaughtUp { at: ProbeAt, probe: PartitionProbe },
    /// Records wait from `offset` on.
    Behind {
        at: ProbeAt,
        offset: u64,
        probe: PartitionProbe,
    },
    /// The probe cannot place `offset`. One poll decides.
    Unsure {
        at: ProbeAt,
        offset: u64,
        probe: PartitionProbe,
    },
    /// Iggy reports more messages than offsets: a load, or counters that drifted. See
    /// [`Reader::place`].
    Loading {
        at: ProbeAt,
        offset: u64,
        probe: PartitionProbe,
    },
}

fn position(want: &Wanted<'_>, probes: &Probes) -> Position {
    let at = match want.probe_at {
        Ok(at) => at,
        Err(code) => return Position::Refused(code),
    };
    // `Fetch::probe_all` probes every topic in `Fetch::topics`, in order.
    let (probe, stale) = match &probes[at.topic] {
        Ok(in_hand) => match in_hand.probe.get(at.index) {
            Some(probe) => (probe, in_hand.stale),
            None => return Position::Refused(ERROR_UNKNOWN_TOPIC_OR_PARTITION),
        },
        Err(code) => return Position::Refused(*code),
    };
    let Ok(offset) = u64::try_from(want.fetch_offset) else {
        return Position::Refused(ERROR_OFFSET_OUT_OF_RANGE);
    };
    if probe.is_loading() {
        return Position::Loading { at, offset, probe };
    }
    // Below the oldest retained offset is in range: Iggy reads from the first retained message,
    // and Kafka consumers accept the gap.
    if offset == probe.high_watermark && !stale {
        Position::CaughtUp { at, probe }
    } else if offset < probe.high_watermark && probe.messages_count > 0 {
        Position::Behind { at, offset, probe }
    } else {
        // Retention can remove every message, and a server with no stats reads the same. Past
        // the end, a shared probe can predate records the consumer already read. A stale probe
        // can predate the records past its end.
        Position::Unsure { at, offset, probe }
    }
}

/// Reads partitions in request order, as Kafka does from v3, and spends one byte budget on them.
///
/// The first poll of each partition runs ahead of the read, at most [`POLLS_AT_ONCE`] at once.
/// See [`ReadAhead`].
struct Reader<'a> {
    fetch: &'a Fetch<'a>,
    bytes_left: usize,
    /// No partition has answered with records yet, so the next one returns at least one, whatever
    /// the limits say (KIP-74). A record larger than every limit would stall the consumer
    /// otherwise.
    owes_first_record: bool,
    /// Taken before the first poll, and freed before the probes that decide empty polls.
    slot: Option<FetchSlot>,
    /// The end of the read's polls: [`POLL_DEADLINE`] after it took its slot. No poll starts
    /// after it, and the read waits past it only for a partition whose pages took long. So a read
    /// that meets partitions that stall holds its slot for about one poll's time, however many
    /// stall. The partitions that it did not read by then answer 0 with no records.
    polls_until: Instant,
}

/// One poll's answer, with when it went out.
struct PollOutcome {
    asked: Instant,
    page: Page,
}

/// The run of `runs` that holds the records from the offset of the partition at `position` on, in
/// the history of its probe.
fn kept_run<'r>(position: &Position, runs: &'r Runs) -> Option<&'r Run> {
    let (Position::Behind { at, offset, probe }
    | Position::Unsure { at, offset, probe }
    | Position::Loading { at, offset, probe }) = *position
    else {
        return None;
    };
    let run = runs.get(&(at.topic, at.index))?;
    // After the topic was made again under its name, the read polls the history of the probe.
    (run.covers(offset) && !other_history(run.incarnation(), probe)).then_some(run)
}

/// The records of a kept run, as the answer of a poll that goes out now: at least one, and no
/// more than `budget` bytes and [`MAX_POLL_COUNT`] records hold, as a poll of that size returns.
/// `None` when its first page does not decode: the partition then polls in its turn.
///
/// The probe can be newer than the records, as after a probe round. The answer then reaches the
/// end of the partition in the probe, so the read polls on for the records past the run.
fn kept_outcome(run: &Run, budget: usize, probe: PartitionProbe) -> Option<PollOutcome> {
    // Each page decodes whole, whatever offset the Fetch reads from.
    let heavy = run.stored() >= CODEC_OFF_WORKER_BYTES;
    let mut records = off_worker(heavy, || run_records(run))?;
    let mut bytes = 0usize;
    let fits = records
        .messages
        .iter()
        .take(usize::try_from(MAX_POLL_COUNT).unwrap_or(usize::MAX))
        .take_while(|message| {
            bytes = bytes.saturating_add(stored_bytes(message));
            bytes <= budget
        })
        .count()
        .max(1);
    records.messages.truncate(fits);
    records.count = u32::try_from(records.messages.len()).unwrap_or(u32::MAX);
    records.current_offset = records
        .current_offset
        .max(probe.high_watermark.saturating_sub(1));
    Some(PollOutcome {
        asked: Instant::now(),
        page: Page::Polled(Ok(records)),
    })
}

/// The records of `run` from the offset of its Fetch on, page after page. A page that does not
/// decode ends them. `None` when the first page holds none or does not decode.
fn run_records(run: &Run) -> Option<PolledMessages> {
    let (first, rest) = run.pages().split_first()?;
    let mut records = first.records_from(run.offset())?;
    let mut next = first.next();
    for page in rest {
        let Some(more) = page.records_from(next) else {
            break;
        };
        next = page.next();
        records.current_offset = records.current_offset.max(more.current_offset);
        records.messages.extend(more.messages);
    }
    Some(records)
}

/// Whether `answer` carries records.
fn has_records(answer: &PartitionData) -> bool {
    answer
        .records
        .as_ref()
        .is_some_and(|records| !records.is_empty())
}

/// What one poll of a partition brought.
enum Page {
    /// Iggy answered, with records or a refusal, or [`BridgeError::Timeout`] when it did not
    /// answer in the poll's time.
    Polled(core::result::Result<PolledMessages, BridgeError>),
    /// The partition stalled before the poll could start. It answers 6.
    Stalled,
    /// No poll ran, or the request ran out of time first: no answer either way. The partition
    /// answers 0 with no records.
    Unread,
}

/// What reading one partition gave.
enum Read {
    Done(PartitionData),
    /// The first poll found no records. A probe taken after it decides. See [`Reader::decide`].
    Empty(EmptyRead),
    /// The first poll, at offset 1, found the counters of an empty partition. So its only record
    /// expired, or the consumer is past the end. See [`Reader::written_ends`].
    MaybeExpired(EmptyRead),
}

/// A partition whose first poll found no records.
#[derive(Debug, Clone, Copy)]
struct EmptyRead {
    at: ProbeAt,
    offset: u64,
    /// The probe the read went by.
    before: PartitionProbe,
    /// When the poll went out.
    asked: Instant,
}

impl EmptyRead {
    /// The answer when no probe proves more: no records, and the consumer asks again.
    fn unproven(&self, partition: i32, after: Option<PartitionProbe>) -> PartitionData {
        let high_watermark = after.map_or(self.before.high_watermark, |after| after.high_watermark);
        // Never below the offset, or the consumer reports negative lag.
        served(partition, high_watermark.max(self.offset), Bytes::new())
    }
}

impl<'a> Reader<'a> {
    const fn new(fetch: &'a Fetch<'a>) -> Self {
        Self {
            fetch,
            bytes_left: fetch.response_bytes,
            owes_first_record: true,
            slot: None,
            polls_until: fetch.give_up_at,
        }
    }

    /// One answer per requested partition, in request order, and the slot, if taken. A partition
    /// with a run in `watched` from its offset on serves its records in place of its first poll.
    ///
    /// The slot bounds the reads that decode and encode records at once, so a read takes one for
    /// kept records too.
    async fn read_all(
        mut self,
        probes: &Probes,
        watched: &Watched,
    ) -> (Vec<PartitionData>, Option<FetchSlot>) {
        let (fetch, runs) = (self.fetch, &watched.runs);
        let positions: Vec<Position> = fetch
            .wanted
            .iter()
            .map(|want| self.place(want, probes, &watched.uncovered))
            .collect();
        // Decoded only in their turn, so a run past the budget costs nothing.
        let kept: Vec<Option<&Run>> = if runs.is_empty() {
            Vec::new()
        } else {
            positions
                .iter()
                .map(|position| kept_run(position, runs))
                .collect()
        };
        let plan = plan_first_polls(
            &fetch.wanted,
            &positions,
            &kept,
            self.bytes_left,
            self.owes_first_record,
        );
        let mut ahead = ReadAhead::new(plan);
        if ahead.has_polls() || kept.iter().any(Option::is_some) {
            // With no slot by the deadline, each read finds none in its turn either.
            let _: Option<FetchClient> = self.client().await;
        }
        let mut answers = Vec::with_capacity(fetch.wanted.len());
        let (mut empty, mut maybe_expired) = (Vec::new(), Vec::new());
        for (index, (want, position)) in fetch.wanted.iter().zip(positions).enumerate() {
            self.start_ahead(&mut ahead, index);
            let run = kept.get(index).copied().flatten();
            let read = match position {
                Position::Refused(code) => Read::Done(refused(want.partition, code)),
                Position::CaughtUp { at, probe } => {
                    self.placed(want, at);
                    Read::Done(served(want.partition, probe.high_watermark, Bytes::new()))
                }
                Position::Behind { at, offset, probe } => {
                    let polled = Polled::new(offset, probe.high_watermark);
                    let first = match self.kept(want, probe, run) {
                        Some(outcome) => Some(outcome),
                        None => ahead.take(index).await,
                    };
                    self.read(want, at, offset, probe, polled, first).await
                }
                Position::Unsure { at, offset, probe }
                | Position::Loading { at, offset, probe } => {
                    let first = match self.kept(want, probe, run) {
                        Some(outcome) => Some(outcome),
                        None => ahead.take(index).await,
                    };
                    self.settle(want, at, offset, probe, first).await
                }
            };
            let answer = match read {
                Read::Done(answer) => answer,
                Read::Empty(read) => {
                    empty.push((answers.len(), read));
                    read.unproven(want.partition, None)
                }
                Read::MaybeExpired(read) => {
                    maybe_expired.push((answers.len(), read));
                    read.unproven(want.partition, None)
                }
            };
            answers.push(answer);
        }
        if !maybe_expired.is_empty() {
            empty.extend(self.written_ends(&mut answers, maybe_expired).await);
        }
        if !empty.is_empty() {
            // The probes can wait behind other probes, and every Fetch needs a slot to poll. The
            // next read takes one again. So does this read, for the records that it serves: the
            // slot bounds the responses that are built at once.
            let serves = self.slot.take().is_some() && answers.iter().any(has_records);
            self.decide(&mut answers, &empty).await;
            if serves {
                self.slot = fetch.bridge.fetch_slot(fetch.give_up_at).await;
            }
        }
        (answers, self.slot)
    }

    /// [`position`], refused when no poll may run: 6 for a partition that reads as loading, for
    /// [`UNPLACED_GRACE`], and for one that stalls (see [`PollRecord`]). -1 while this connection
    /// holds the partition at the offset.
    ///
    /// Past the grace a poll decides a load, so counters that drifted cannot stall a consumer. A
    /// poll also decides whether the consumer of an `uncovered` partition is at the end. See
    /// [`Watched::uncovered`].
    fn place(
        &self,
        want: &Wanted<'_>,
        probes: &Probes,
        uncovered: &HashSet<(usize, u32)>,
    ) -> Position {
        let mut position = position(want, probes);
        if let Position::CaughtUp { at, probe } = position
            && uncovered.contains(&(at.topic, at.index))
        {
            position = Position::Unsure {
                at,
                offset: probe.high_watermark,
                probe,
            };
        }
        if let Position::Loading { at, .. } = position
            && self.fetch.loading(want.topic, at.index)
        {
            return Position::Refused(ERROR_NOT_LEADER_OR_FOLLOWER);
        }
        let (Position::Behind { at, offset, probe }
        | Position::Unsure { at, offset, probe }
        | Position::Loading { at, offset, probe }) = position
        else {
            return position;
        };
        let (fetch, now) = (self.fetch, Instant::now());
        if held(
            &fetch.connection.stuck_offsets,
            want.topic,
            at.index,
            offset,
            now,
        ) {
            Position::Refused(ERROR_UNKNOWN_SERVER_ERROR)
        } else if fetch
            .admit(want.topic, at.index, probe.high_watermark, now)
            .is_none()
        {
            Position::Refused(ERROR_NOT_LEADER_OR_FOLLOWER)
        } else {
            position
        }
    }

    /// Starts the first polls that `ahead` holds, up to [`POLLS_AT_ONCE`] running from the
    /// partition at `cursor` on, while the read may start polls.
    ///
    /// Each checks its partition again as it starts, since the slot can come long after the read
    /// placed it: one that stalled meanwhile answers 6 with no poll.
    fn start_ahead(&self, ahead: &mut ReadAhead, cursor: usize) {
        let Some(slot) = &self.slot else {
            return;
        };
        if Instant::now() >= self.polls_until {
            return;
        }
        let client = slot.client();
        while let Some((index, poll)) = ahead.next_due(cursor) {
            let started = self.start(&client, index, poll);
            ahead.started(index, started);
        }
    }

    /// Starts `poll`, the first poll of the partition at `index`, unless its partition stalled
    /// since the read placed it.
    fn start(&self, client: &FetchClient, index: usize, poll: PlannedPoll) -> Ahead {
        let fetch = self.fetch;
        let topic = fetch.wanted[index].topic;
        let now = Instant::now();
        let Some(allowance) = fetch.admit(topic, poll.partition, poll.end, now) else {
            return Ahead::Stalled;
        };
        let page_poll = PagePoll::new(poll.offset, poll.options, now, allowance, fetch.give_up_at);
        Ahead::Running(self.spawn(client, topic, poll.partition, page_poll, allowance))
    }

    /// Runs `page_poll` of `partition` of `topic` as a task, so it runs while the read waits for
    /// the partitions before it, and ends in its own time when the read stops waiting for it.
    fn spawn(
        &self,
        client: &FetchClient,
        topic: &str,
        partition: u32,
        page_poll: PagePoll,
        allowance: Duration,
    ) -> Running {
        let fetch = self.fetch;
        let (asked, deadline) = (page_poll.asked, page_poll.deadline);
        // A partition whose pages took long keeps its own time, so its page still comes.
        let wait_until = if allowance > POLL_DEADLINE {
            deadline
        } else {
            deadline.min(self.polls_until)
        };
        let (bridge, records) = (
            Arc::clone(fetch.bridge),
            Arc::clone(&fetch.state.poll_records),
        );
        let (client, topic) = (client.clone(), topic.to_owned());
        let task = tokio::spawn(async move {
            page_poll
                .run(&bridge, &records, &client, &topic, partition)
                .await
        });
        Running {
            task,
            asked,
            wait_until,
        }
    }

    /// The read slot's client. Takes the slot at the first call, and starts the time of the
    /// read's polls. `None` if no slot frees by `give_up_at`.
    async fn client(&mut self) -> Option<FetchClient> {
        if self.slot.is_none() {
            self.slot = self.fetch.bridge.fetch_slot(self.fetch.give_up_at).await;
            self.polls_until = Instant::now() + POLL_DEADLINE;
        }
        self.slot.as_ref().map(FetchSlot::client)
    }

    /// The records of `run`, which record waits read, for `want` in its turn, in place of its
    /// first poll. `None` without a run or a slot, or when its budget can serve no record: the
    /// read then decodes nothing it would not serve, as it polls for nothing.
    fn kept(
        &self,
        want: &Wanted<'_>,
        probe: PartitionProbe,
        run: Option<&Run>,
    ) -> Option<PollOutcome> {
        let run = run.filter(|_| self.slot.is_some())?;
        let budget = want.max_bytes.min(self.bytes_left);
        if !worth_polling(self.owes_first_record, budget, probe.average_size) {
            return None;
        }
        kept_outcome(run, budget, probe)
    }

    /// Ends this connection's spell at `at`: it just read there in range.
    fn placed(&self, want: &Wanted<'_>, at: ProbeAt) {
        forget_unplaced(&self.fetch.connection.unplaced, want.topic, at.index);
    }

    /// Polls one partition that has records waiting, and answers with what its budget holds.
    /// `first_poll` stands in for its first poll.
    async fn read(
        &mut self,
        want: &Wanted<'_>,
        at: ProbeAt,
        offset: u64,
        probe: PartitionProbe,
        mut polled: Polled,
        mut first_poll: Option<PollOutcome>,
    ) -> Read {
        let budget = want.max_bytes.min(self.bytes_left);
        if worth_polling(self.owes_first_record, budget, probe.average_size) {
            while let Some(count) = next_page(&polled, budget, probe.average_size) {
                let left = budget.saturating_sub(polled.bytes);
                let page_at = (polled.next, probe.high_watermark);
                let PollOutcome { asked, page } = self
                    .poll_or(
                        first_poll.take(),
                        want.topic,
                        at.index,
                        page_at,
                        page_options(count, left),
                    )
                    .await;
                match page {
                    // The topic was made again under its name since the probe. Its pages and the
                    // high watermark of the probe must not mix, so the consumer reads it again.
                    Page::Polled(Ok(page)) if other_history(page.context().incarnation, probe) => {
                        if polled.messages.is_empty() {
                            let code = ERROR_NOT_LEADER_OR_FOLLOWER;
                            return Read::Done(refused(want.partition, code));
                        }
                        break;
                    }
                    Page::Stalled if polled.messages.is_empty() => {
                        return Read::Done(refused(want.partition, ERROR_NOT_LEADER_OR_FOLLOWER));
                    }
                    // The probe showed records, yet the first poll found none.
                    Page::Polled(Ok(page))
                        if page.messages.is_empty() && polled.messages.is_empty() =>
                    {
                        return Read::Empty(EmptyRead {
                            at,
                            offset,
                            before: probe,
                            asked,
                        });
                    }
                    Page::Polled(Ok(page)) => polled.add(page),
                    Page::Polled(Err(error)) if polled.messages.is_empty() => {
                        return Read::Done(self.refuse(want, at, offset, &error));
                    }
                    // Serve what the earlier polls brought, if any.
                    Page::Unread | Page::Stalled | Page::Polled(Err(_)) => break,
                }
            }
        }

        let keep_one = self.owes_first_record;
        let encoded = off_worker(polled.bytes >= CODEC_OFF_WORKER_BYTES, || {
            encode_records(&polled.messages, offset, budget, keep_one)
        });
        Read::Done(match encoded {
            Ok(batch) => {
                self.bytes_left = self.bytes_left.saturating_sub(batch.len());
                self.owes_first_record &= batch.is_empty();
                if !batch.is_empty() {
                    self.placed(want, at);
                }
                served(want.partition, polled.high_watermark, batch)
            }
            Err(error) => {
                let stuck = &self.fetch.connection.stuck_offsets;
                let now = Instant::now();
                let first = hold(
                    stuck,
                    want.topic,
                    at.index,
                    offset,
                    now,
                    self.fetch.max_wait,
                );
                log_stuck(first, want.topic, at.index, offset, &error);
                refused(want.partition, ERROR_UNKNOWN_SERVER_ERROR)
            }
        })
    }

    /// Reads a partition the probe cannot place, with a poll at `offset`.
    ///
    /// - Records: serve them. The probe missed them.
    /// - Nothing, and Iggy's commit ends just before `offset`: caught up. A commit that ends at 0
    ///   is that of an empty partition too, so the probe has to agree. If it does not, an offset of
    ///   1 needs one more read. See [`Self::written_ends`].
    /// - Nothing else: a probe taken after the poll decides. See [`Self::decide`].
    ///
    /// No poll when nothing that fits could come back and no record is owed. `first` stands in
    /// for the poll.
    async fn settle(
        &mut self,
        want: &Wanted<'_>,
        at: ProbeAt,
        offset: u64,
        probe: PartitionProbe,
        first: Option<PollOutcome>,
    ) -> Read {
        // Sized as a read's first page, since an empty answer costs the same round trip.
        let budget = want.max_bytes.min(self.bytes_left);
        // Never below the offset, or the consumer reports negative lag.
        let unread = served(
            want.partition,
            probe.high_watermark.max(offset),
            Bytes::new(),
        );
        if !worth_polling(self.owes_first_record, budget, probe.average_size) {
            return Read::Done(unread);
        }
        let count = poll_count(budget, probe.average_size, u64::from(MAX_POLL_COUNT));
        let page_at = (offset, probe.high_watermark);
        let PollOutcome { asked, page } = self
            .poll_or(
                first,
                want.topic,
                at.index,
                page_at,
                page_options(count, budget),
            )
            .await;
        match page {
            Page::Unread => Read::Done(unread),
            Page::Stalled => Read::Done(refused(want.partition, ERROR_NOT_LEADER_OR_FOLLOWER)),
            // As in `Self::read`.
            Page::Polled(Ok(page)) if other_history(page.context().incarnation, probe) => {
                Read::Done(refused(want.partition, ERROR_NOT_LEADER_OR_FOLLOWER))
            }
            Page::Polled(Err(error)) => Read::Done(self.refuse(want, at, offset, &error)),
            Page::Polled(Ok(page)) if !page.messages.is_empty() => {
                let mut polled = Polled::new(offset, probe.high_watermark);
                polled.add(page);
                self.read(want, at, offset, probe, polled, None).await
            }
            Page::Polled(Ok(page)) if caught_up(offset, page.current_offset, probe) => {
                self.placed(want, at);
                Read::Done(served(want.partition, offset, Bytes::new()))
            }
            Page::Polled(Ok(page)) => {
                let read = EmptyRead {
                    at,
                    offset,
                    before: probe,
                    asked,
                };
                if offset == 1 && page.current_offset == 0 && !probe.is_loading() {
                    Read::MaybeExpired(read)
                } else {
                    Read::Empty(read)
                }
            }
        }
    }

    /// Answers each of `reads` whose partition held a record, and returns the others, which
    /// [`Self::decide`] answers. Up to [`POLLS_AT_ONCE`] of their reads of Iggy run at once.
    ///
    /// The counters of a partition read as those of an empty one once its only record expired. The
    /// consumer that read the record is at the end then, not past it. A partition with no answer in
    /// the time of the read's polls keeps its own, no records, so the consumer asks again.
    async fn written_ends(
        &mut self,
        answers: &mut [PartitionData],
        reads: Vec<(usize, EmptyRead)>,
    ) -> Vec<(usize, EmptyRead)> {
        let Some(client) = self.client().await else {
            return Vec::new();
        };
        let (fetch, client) = (self.fetch, &client);
        let deadline = self.polls_until.min(fetch.give_up_at);
        let lookups: Vec<_> = reads
            .into_iter()
            .map(|(answer, read)| async move {
                let (topic, partition) = (fetch.wanted[answer].topic, read.at.index);
                let end = fetch.bridge.written_end(client, topic, partition, deadline);
                (answer, read, end.await)
            })
            .collect();
        let mut lookups = stream::iter(lookups).buffer_unordered(POLLS_AT_ONCE);
        let mut empty = Vec::new();
        while let Some((answer, read, end)) = lookups.next().await {
            let want = &fetch.wanted[answer];
            match end {
                Ok(Some(end)) if !other_history(end.incarnation, read.before) => {
                    self.placed(want, read.at);
                    answers[answer] = served(want.partition, end.offset, Bytes::new());
                }
                Ok(_) => empty.push((answer, read)),
                Err(BridgeError::Timeout) => {}
                Err(error) => answers[answer] = self.refuse(want, read.at, read.offset, &error),
            }
        }
        empty
    }

    /// Answers each empty poll in `empty` from a probe of its topic taken after it: one probe per
    /// topic, after the last empty poll there, for at most [`MAX_ROUND_TOPICS`] topics. An empty
    /// poll that gets no such probe keeps its answer, no records.
    async fn decide(&self, answers: &mut [PartitionData], empty: &[(usize, EmptyRead)]) {
        let fetch = self.fetch;
        let mut last_asked: Vec<Option<Instant>> = vec![None; fetch.topics.len()];
        for (_, read) in empty {
            let asked = &mut last_asked[read.at.topic];
            *asked = Some(asked.map_or(read.asked, |asked| asked.max(read.asked)));
        }
        let deadline = probe_deadline(fetch.give_up_at);
        let mut after: Vec<Option<Arc<Snapshot>>> = vec![None; fetch.topics.len()];
        let due = last_asked
            .iter()
            .enumerate()
            .filter_map(|(topic, asked)| Some((topic, (*asked)?)))
            .take(MAX_ROUND_TOPICS);
        for (topic, asked) in due {
            after[topic] = fetch
                .probe_topic(fetch.topics[topic], asked, deadline)
                .await;
        }
        for &(answer, read) in empty {
            let Some(snapshot) = &after[read.at.topic] else {
                continue;
            };
            // Never the last good probe of a failed refresh: it predates the poll.
            let probe = snapshot
                .probe
                .as_ref()
                .ok()
                .and_then(|topic| topic.get(read.at.index));
            answers[answer] = self.answer_empty(&fetch.wanted[answer], &read, probe);
        }
    }

    /// The answer to one empty poll, from `after`, a probe taken after it. See [`empty_poll`].
    fn answer_empty(
        &self,
        want: &Wanted<'_>,
        read: &EmptyRead,
        after: Option<PartitionProbe>,
    ) -> PartitionData {
        let (topic, index, offset) = (want.topic, read.at.index, read.offset);
        let (fetch, now) = (self.fetch, Instant::now());
        let code = match empty_poll(offset, read.before, after) {
            EmptyPoll::Unproven => return read.unproven(want.partition, after),
            // The poll found nothing, so 6 within the grace or past it.
            EmptyPoll::Loading => {
                let _: bool = sight_loading(&fetch.state.loading, topic, index, now);
                ERROR_NOT_LEADER_OR_FOLLOWER
            }
            EmptyPoll::NotReady => {
                let unplaced = &fetch.connection.unplaced;
                let sighting = sight_unplaced(unplaced, topic, index, offset, Cause::NotReady, now);
                log_not_ready(sighting.is_new(), topic, index, offset);
                ERROR_NOT_LEADER_OR_FOLLOWER
            }
            EmptyPoll::PastEnd { high_watermark } => past_end(
                &fetch.connection.unplaced,
                topic,
                index,
                offset,
                high_watermark,
                fetch.bridge.is_shadow(topic),
                now,
            ),
        };
        refused(want.partition, code)
    }

    /// The code for `error`. A -1 also holds the partition, so reads skip Iggy until the hold ends.
    fn refuse(
        &self,
        want: &Wanted<'_>,
        at: ProbeAt,
        offset: u64,
        error: &BridgeError,
    ) -> PartitionData {
        let code = refusal(want.topic, error);
        if code == ERROR_UNKNOWN_SERVER_ERROR {
            let _: bool = hold(
                &self.fetch.connection.stuck_offsets,
                want.topic,
                at.index,
                offset,
                Instant::now(),
                self.fetch.max_wait,
            );
        }
        refused(want.partition, code)
    }

    /// `first`, if the partition polled ahead, or else a poll by `options` at `offset`, unless the
    /// partition stalls or the read may start no more polls. `end` is the partition's end, where
    /// a re-check of a stalled partition polls.
    async fn poll_or(
        &mut self,
        first: Option<PollOutcome>,
        topic: &str,
        index: u32,
        (offset, end): (u64, u64),
        options: PollOptions,
    ) -> PollOutcome {
        if let Some(first) = first {
            return first;
        }
        let Some(client) = self.client().await else {
            return PollOutcome {
                asked: Instant::now(),
                page: Page::Unread,
            };
        };
        let (fetch, asked) = (self.fetch, Instant::now());
        if asked >= self.polls_until {
            return PollOutcome {
                asked,
                page: Page::Unread,
            };
        }
        let Some(allowance) = fetch.admit(topic, index, end, asked) else {
            return PollOutcome {
                asked,
                page: Page::Stalled,
            };
        };
        let page_poll = PagePoll::new(offset, options, asked, allowance, fetch.give_up_at);
        self.spawn(&client, topic, index, page_poll, allowance)
            .outcome()
            .await
    }
}

/// A first poll that [`plan_first_polls`] plans for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PlannedPoll {
    partition: u32,
    offset: u64,
    /// The partition's end in the probe, where its re-check polls if it stalls.
    end: u64,
    options: PollOptions,
}

/// The first poll of each partition that polls, planned in request order the way [`Reader::read`]
/// spends the budget, from what the probes expect. A partition with no budget in the plan gets
/// none, and polls in its turn if the reads before it leave room.
///
/// A first poll asks for what fits the planned budget, and its read keeps what fits the budget it
/// really gets. Only a partition with records waiting lowers the planned budget, by what its probe
/// expects it to serve: one the probe cannot place may serve nothing, and the polls of the next
/// partitions must not wait for it. [`ReadAhead`] runs at most [`POLLS_AT_ONCE`] ahead, so a read
/// holds at most that many pages more than it serves.
///
/// A partition with a `kept` run, records that record waits read, plans no poll and lowers the
/// budget by them. `kept` holds one entry per partition, or none when no partition has a run.
fn plan_first_polls(
    wanted: &[Wanted<'_>],
    positions: &[Position],
    kept: &[Option<&Run>],
    mut bytes_left: usize,
    mut owes_first_record: bool,
) -> Vec<Option<PlannedPoll>> {
    wanted
        .iter()
        .zip(positions)
        .enumerate()
        .map(|(index, (want, position))| {
            let (at, offset, probe, behind) = match *position {
                Position::Behind { at, offset, probe } => (at, offset, probe, true),
                Position::Unsure { at, offset, probe }
                | Position::Loading { at, offset, probe } => (at, offset, probe, false),
                Position::Refused(_) | Position::CaughtUp { .. } => return None,
            };
            let budget = want.max_bytes.min(bytes_left);
            if !worth_polling(owes_first_record, budget, probe.average_size) {
                return None;
            }
            if let Some(run) = kept.get(index).copied().flatten() {
                bytes_left = bytes_left.saturating_sub(run.bytes().min(budget));
                owes_first_record = false;
                return None;
            }
            let count = if behind {
                let expected = bytes_waiting(offset, probe, budget);
                bytes_left =
                    bytes_left.saturating_sub(usize::try_from(expected).unwrap_or(usize::MAX));
                // Its read keeps one record when one is owed, whatever the budget.
                owes_first_record = false;
                let polled = Polled::new(offset, probe.high_watermark);
                next_page(&polled, budget, probe.average_size)?
            } else {
                poll_count(budget, probe.average_size, u64::from(MAX_POLL_COUNT))
            };
            Some(PlannedPoll {
                partition: at.index,
                offset,
                end: probe.high_watermark,
                options: page_options(count, budget),
            })
        })
        .collect()
}

/// The first polls of one read, run ahead of it: at most [`POLLS_AT_ONCE`] at once, for the next
/// partitions it reads. A page waits here until the read reaches its partition, so a read holds
/// at most that many pages ahead, and a partition that stalls holds up only the polls behind it in
/// that window.
///
/// The polls run as tasks, so they go on while the read waits for its own. Dropping this stops the
/// ones still running.
struct ReadAhead {
    polls: Vec<Ahead>,
    /// The place of each partition with a planned poll, in request order.
    planned: Vec<usize>,
    /// The first of `planned` that did not start yet.
    next: usize,
    /// Polls started and not taken yet.
    running: usize,
}

/// The first poll of one partition in a [`ReadAhead`].
enum Ahead {
    /// None ahead: the partition polls in its turn, if at all.
    InTurn,
    /// Planned, not started.
    Planned(PlannedPoll),
    Running(Running),
    /// The partition stalled when its poll was to start.
    Stalled,
}

/// A poll that runs as a task, so it ends in its own time even when the read stops waiting for
/// it, and its partition's record learns what it showed.
struct Running {
    task: JoinHandle<Page>,
    asked: Instant,
    /// When the read stops waiting for it. See [`Reader::polls_until`].
    wait_until: Instant,
}

impl Running {
    /// What the poll brought by `wait_until`. Past that, the partition answers 0 with no records,
    /// and the poll goes on.
    async fn outcome(mut self) -> PollOutcome {
        let page = match timeout_at(self.wait_until, &mut self.task).await {
            Ok(Ok(page)) => page,
            Ok(Err(_)) | Err(_) => Page::Unread,
        };
        PollOutcome {
            asked: self.asked,
            page,
        }
    }
}

impl ReadAhead {
    fn new(plan: Vec<Option<PlannedPoll>>) -> Self {
        let planned = plan
            .iter()
            .enumerate()
            .filter_map(|(index, poll)| poll.map(|_| index))
            .collect();
        let polls = plan
            .into_iter()
            .map(|poll| poll.map_or(Ahead::InTurn, Ahead::Planned))
            .collect();
        Self {
            polls,
            planned,
            next: 0,
            running: 0,
        }
    }

    const fn has_polls(&self) -> bool {
        !self.planned.is_empty()
    }

    /// The next planned poll, at `cursor` or after it, if fewer than [`POLLS_AT_ONCE`] run.
    fn next_due(&mut self, cursor: usize) -> Option<(usize, PlannedPoll)> {
        while self.running < POLLS_AT_ONCE {
            let &index = self.planned.get(self.next)?;
            self.next += 1;
            // The read passed it with no poll started.
            if index < cursor {
                continue;
            }
            if let Ahead::Planned(poll) = std::mem::replace(&mut self.polls[index], Ahead::InTurn) {
                return Some((index, poll));
            }
        }
        None
    }

    /// Puts what starting the poll at `index` gave in its place.
    fn started(&mut self, index: usize, started: Ahead) {
        if matches!(started, Ahead::Running(_)) {
            self.running += 1;
        }
        self.polls[index] = started;
    }

    /// The first poll of the partition at `index`, which the read reached. `None` if the
    /// partition polls in its turn.
    async fn take(&mut self, index: usize) -> Option<PollOutcome> {
        let page = match std::mem::replace(&mut self.polls[index], Ahead::InTurn) {
            Ahead::InTurn => return None,
            // Its turn to start never came before the read stopped starting polls.
            Ahead::Planned(_) => Page::Unread,
            Ahead::Stalled => Page::Stalled,
            Ahead::Running(poll) => {
                self.running -= 1;
                return Some(poll.outcome().await);
            }
        };
        Some(PollOutcome {
            asked: Instant::now(),
            page,
        })
    }
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        for poll in &self.polls {
            if let Ahead::Running(poll) = poll {
                poll.task.abort();
            }
        }
    }
}

/// One poll of a page of a partition: what it asks for, when it went out, and its deadline.
struct PagePoll {
    offset: u64,
    options: PollOptions,
    asked: Instant,
    deadline: Instant,
    /// The request's deadline comes before the poll's allowance runs out, so no answer by then
    /// proves nothing about the partition.
    cut: bool,
}

impl PagePoll {
    fn new(
        offset: u64,
        options: PollOptions,
        asked: Instant,
        allowance: Duration,
        give_up_at: Instant,
    ) -> Self {
        let full = asked + allowance;
        Self {
            offset,
            options,
            asked,
            deadline: full.min(give_up_at),
            cut: give_up_at < full,
        }
    }

    /// Polls the page of `partition` of `topic` with `client`, and records what the poll showed
    /// of the partition. See [`record_poll`].
    async fn run(
        self,
        bridge: &IggyBridge,
        records: &Mutex<PollRecords>,
        client: &FetchClient,
        topic: &str,
        partition: u32,
    ) -> Page {
        let strategy = PollingStrategy::offset(self.offset);
        let page = bridge
            .poll_in(
                client,
                topic,
                partition,
                strategy,
                self.options,
                self.deadline,
            )
            .await;
        let now = Instant::now();
        let answered = match &page {
            Err(BridgeError::Timeout) if self.cut => return Page::Unread,
            Err(BridgeError::Timeout) => None,
            _ => Some(now.saturating_duration_since(self.asked)),
        };
        let poll = PollKind::Read;
        record_poll(records, topic, partition, poll, self.asked, answered, now);
        Page::Polled(page)
    }
}

/// Whether an empty poll at `offset` proves the consumer is at the end: Iggy's commit counter,
/// `current_offset`, ends just before it.
///
/// A 0 alone proves nothing, since an empty partition, one with a single record and a failed read
/// all send it. So `probe`, from before the poll, has to end at `offset` too, and one that loads
/// shows no end.
const fn caught_up(offset: u64, current_offset: u64, probe: PartitionProbe) -> bool {
    if current_offset > 0 {
        return current_offset.saturating_add(1) == offset;
    }
    offset <= 1 && offset == probe.high_watermark && !probe.is_loading()
}

/// What an empty poll proves.
#[derive(Debug, PartialEq, Eq)]
enum EmptyPoll {
    /// Iggy reports more messages than offsets after the poll. Retry.
    Loading,
    /// The offset is past `high_watermark`, the end after the poll. Maybe only on this node. See
    /// [`past_end`].
    PastEnd { high_watermark: u64 },
    /// Records remain, yet the poll found none: a read fault. Retry.
    NotReady,
    /// Nothing. Serve no records, and the consumer asks again.
    Unproven,
}

/// Decides an empty poll at `offset` from the probe before it and one taken after it.
///
/// Iggy also answers empty on a read fault, so only `after` proves anything. No message kept below
/// the end proves no gap: a cluster replica reads so after a crash or a failed install, while its
/// peers keep the records. So the consumer waits for the next write instead of moving past them.
const fn empty_poll(
    offset: u64,
    before: PartitionProbe,
    after: Option<PartitionProbe>,
) -> EmptyPoll {
    let Some(after) = after else {
        return EmptyPoll::Unproven;
    };
    if after.is_loading() {
        EmptyPoll::Loading
    } else if offset > after.high_watermark {
        EmptyPoll::PastEnd {
            high_watermark: after.high_watermark,
        }
    } else if after.messages_count > 0
        && offset < before.high_watermark
        && offset < after.high_watermark
    {
        EmptyPoll::NotReady
    } else {
        EmptyPoll::Unproven
    }
}

/// Per Kafka topic, then partition, so a lookup takes a `&str` and allocates nothing.
///
/// A new key first sweeps out the entries its caller no longer needs, once the map has doubled
/// since the last sweep. Sweeps then cost O(1) per new key.
#[derive(Debug)]
pub(crate) struct PartitionMap<T> {
    by_topic: HashMap<String, HashMap<u32, T>>,
    /// Entries across every topic.
    len: usize,
    /// The size at which the next new key sweeps first.
    sweep_at: usize,
}

/// No sweep below this many entries.
const MIN_SWEEP: usize = 1024;

impl<T> Default for PartitionMap<T> {
    fn default() -> Self {
        Self {
            by_topic: HashMap::new(),
            len: 0,
            sweep_at: MIN_SWEEP,
        }
    }
}

impl<T> PartitionMap<T> {
    fn get(&self, topic: &str, partition: u32) -> Option<&T> {
        self.by_topic.get(topic)?.get(&partition)
    }

    fn get_mut(&mut self, topic: &str, partition: u32) -> Option<&mut T> {
        self.by_topic.get_mut(topic)?.get_mut(&partition)
    }

    /// Stores `value` for `partition` of `topic`, and returns the value it replaces. A new key may
    /// first sweep out every entry that `live` rejects.
    fn insert(
        &mut self,
        topic: &str,
        partition: u32,
        value: T,
        live: impl FnMut(&T) -> bool,
    ) -> Option<T> {
        if let Some(entry) = self.get_mut(topic, partition) {
            return Some(std::mem::replace(entry, value));
        }
        if self.len >= self.sweep_at {
            self.sweep(live);
        }
        match self.by_topic.get_mut(topic) {
            Some(partitions) => {
                let _: Option<T> = partitions.insert(partition, value);
            }
            None => {
                let _: Option<HashMap<u32, T>> = self
                    .by_topic
                    .insert(topic.to_owned(), HashMap::from([(partition, value)]));
            }
        }
        self.len += 1;
        None
    }

    /// Takes out the value for `partition` of `topic`. Takes no hash while the map is empty.
    fn remove(&mut self, topic: &str, partition: u32) -> Option<T> {
        if self.len == 0 {
            return None;
        }
        let partitions = self.by_topic.get_mut(topic)?;
        let removed = partitions.remove(&partition)?;
        if partitions.is_empty() {
            let _: Option<HashMap<u32, T>> = self.by_topic.remove(topic);
        }
        self.len -= 1;
        Some(removed)
    }

    fn sweep(&mut self, mut live: impl FnMut(&T) -> bool) {
        self.by_topic.retain(|_, partitions| {
            partitions.retain(|_, value| live(value));
            !partitions.is_empty()
        });
        self.len = self.by_topic.values().map(HashMap::len).sum();
        // Twice what is left, so sweeps cost O(1) per new key.
        self.sweep_at = self.len.saturating_mul(2).max(MIN_SWEEP);
    }
}

/// A run of sightings of one partition that Fetch cannot read as usual. It ends once
/// [`UNPLACED_GRACE`] passes without one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Spell {
    first: Instant,
    last: Instant,
    /// A `warn!` went out when the spell passed the grace.
    warned: bool,
}

/// One sighting of a spell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sighting {
    /// How long the spell has lasted. Zero for a new one.
    age: Duration,
    /// The spell passed [`UNPLACED_GRACE`] at this sighting, and no `warn!` went out yet.
    warn: bool,
}

impl Sighting {
    const fn is_new(&self) -> bool {
        self.age.is_zero()
    }

    fn within_grace(&self) -> bool {
        self.age < UNPLACED_GRACE
    }
}

impl Spell {
    const fn new(now: Instant) -> Self {
        Self {
            first: now,
            last: now,
            warned: false,
        }
    }

    fn ended(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last) >= UNPLACED_GRACE
    }

    /// Counts a sighting at `now`. One after the spell ended starts a new spell.
    fn sight(&mut self, now: Instant) -> Sighting {
        if self.ended(now) {
            *self = Self::new(now);
        }
        self.last = now;
        let age = now.saturating_duration_since(self.first);
        let warn = age >= UNPLACED_GRACE && !self.warned;
        self.warned |= warn;
        Sighting { age, warn }
    }
}

/// Per Kafka topic and partition, a spell of sightings, such as probes that read it as loading.
pub(crate) type Spells = PartitionMap<Spell>;

impl Spells {
    /// Counts a sighting of `partition` of `topic`, in a new spell if it has none.
    fn sight(&mut self, topic: &str, partition: u32, now: Instant) -> Sighting {
        if let Some(spell) = self.get_mut(topic, partition) {
            return spell.sight(now);
        }
        let mut spell = Spell::new(now);
        let sighting = spell.sight(now);
        let _: Option<Spell> = self.insert(topic, partition, spell, |spell| !spell.ended(now));
        sighting
    }
}

/// Counts a probe that read `partition` of `topic` as loading, and returns whether it still
/// answers 6: until it has read so for [`UNPLACED_GRACE`]. Warns once when the grace passes.
///
/// Gateway-wide, since every consumer sees the same probe. A read in range does not end it:
/// counters that drifted keep reading as loading while records still serve.
pub(crate) fn sight_loading(
    spells: &Mutex<Spells>,
    topic: &str,
    partition: u32,
    now: Instant,
) -> bool {
    let sighting = spells
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .sight(topic, partition, now);
    if sighting.warn {
        tracing::warn!(
            kafka_topic = topic,
            partition,
            grace_secs = UNPLACED_GRACE.as_secs(),
            "Iggy reports the partition as loading for the whole grace, so its counters can be \
             wrong. Fetch polls it now, and ListOffsets keeps answering 6"
        );
    }
    sighting.within_grace()
}

/// Counts a sighting of `partition` of `topic`, and returns whether it starts a new spell, so a
/// caller can log the first sighting louder than the retries that follow.
pub(crate) fn sight_first(
    spells: &Mutex<Spells>,
    topic: &str,
    partition: u32,
    now: Instant,
) -> bool {
    spells
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .sight(topic, partition, now)
        .is_new()
}

/// Per Kafka topic, then partition, what its Iggy polls showed lately, for the whole gateway. See
/// [`PollRecord`].
pub(crate) type PollRecords = PartitionMap<PollRecord>;

/// What the Iggy polls of one partition showed lately.
///
/// A poll that gets no answer in its time stalls the partition: Fetch and `ListOffsets` answer 6
/// for it with no poll, so its consumers do not each spend a read slot waiting on it. While it
/// stalls, one re-check at a time polls it, beside the requests. The first poll that answers ends
/// the stall. See [`recheck`].
///
/// Gateway-wide, since the node behind a partition answers no consumer once it stops.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PollRecord {
    /// When the last poll answered, or the last miss counted. A miss of a poll that went out
    /// before it tells nothing new of the stall: a poll that went out later answered, or missed
    /// first.
    changed: Option<Instant>,
    /// Polls in a row that got no answer in their time. Above 0, the partition stalls.
    misses: u32,
    /// How long its next poll may take: [`POLL_DEADLINE`], or more for a partition whose pages
    /// took long, up to [`MAX_POLL_ALLOWANCE`].
    allowance: Duration,
    /// When a page last missed its time, which doubled `allowance`. Pages that went out before it
    /// missed together with it. Apart from `changed`, because Iggy can answer a lookup of the end
    /// or a small page while a large one takes too long.
    page_missed: Option<Instant>,
    /// While it stalls, when its next re-check may start. `None` while one runs.
    recheck_at: Option<Instant>,
    /// When the stall began, and when the log last warned of it.
    stalled_at: Instant,
    warned_at: Instant,
}

/// Whether a poll of a partition may start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admit {
    /// Yes, for this long.
    Poll(Duration),
    /// No, the partition stalls. `recheck_due` when its next re-check may start.
    Stalled { recheck_due: bool },
}

/// Which poll reports to [`record_poll`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PollKind {
    /// A poll for a consumer, of a page or a record.
    Read,
    /// A lookup of a partition's end. It brings no page, so its time says nothing about one.
    End,
    /// The re-check of a stalled partition.
    Recheck,
}

/// Whether a poll of `partition` of `topic` may start at `now`, and for how long.
pub(crate) fn admit(
    records: &Mutex<PollRecords>,
    topic: &str,
    partition: u32,
    now: Instant,
) -> Admit {
    let records = records.lock().unwrap_or_else(PoisonError::into_inner);
    match records.get(topic, partition) {
        None => Admit::Poll(POLL_DEADLINE),
        Some(record) if record.misses == 0 => Admit::Poll(record.allowance),
        Some(record) => Admit::Stalled {
            recheck_due: record.recheck_at.is_some_and(|at| now >= at),
        },
    }
}

/// Starts the due re-check of `partition` of `topic`, which stalls, on the client of a read slot
/// that has a re-check place free: a poll of at most one message at `end`, the partition's end,
/// for [`POLL_DEADLINE`]. No transfer then counts against it, so a node that answers answers it in
/// time however large the partition's records.
///
/// It runs beside the requests, and no request waits for it. Does nothing if another request
/// claimed the re-check, or if every place is taken: the next request that names the partition
/// tries again.
pub(crate) fn recheck(
    bridge: &Arc<IggyBridge>,
    records: &Arc<Mutex<PollRecords>>,
    topic: &str,
    partition: u32,
    end: u64,
) {
    let Some(place) = bridge.recheck_place() else {
        return;
    };
    let asked = Instant::now();
    if !claim_recheck(records, topic, partition, asked) {
        return;
    }
    let (bridge, records, topic) = (Arc::clone(bridge), Arc::clone(records), topic.to_owned());
    drop(tokio::spawn(async move {
        let options = PollOptions {
            count: 1,
            max_bytes: ONE_MESSAGE_MAX_BYTES,
            ..PollOptions::default()
        };
        let strategy = PollingStrategy::offset(end);
        let deadline = asked + POLL_DEADLINE;
        let polled = bridge
            .poll_in(
                place.client(),
                &topic,
                partition,
                strategy,
                options,
                deadline,
            )
            .await;
        drop(place);
        let now = Instant::now();
        let answered = (!matches!(polled, Err(BridgeError::Timeout)))
            .then(|| now.saturating_duration_since(asked));
        let poll = PollKind::Recheck;
        record_poll(&records, &topic, partition, poll, asked, answered, now);
    }));
}

/// Claims the due re-check of `partition` of `topic`. `false` if none is due, or another request
/// claimed it.
fn claim_recheck(records: &Mutex<PollRecords>, topic: &str, partition: u32, now: Instant) -> bool {
    records
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_mut(topic, partition)
        .is_some_and(|record| record.claim_recheck(now))
}

/// Records what a `poll` of `partition` of `topic` that went out at `asked` showed at `now`: an
/// answer that came after `answered`, or none in its time. Logs once the lock is free.
pub(crate) fn record_poll(
    records: &Mutex<PollRecords>,
    topic: &str,
    partition: u32,
    poll: PollKind,
    asked: Instant,
    answered: Option<Duration>,
    now: Instant,
) {
    let news = {
        let mut records = records.lock().unwrap_or_else(PoisonError::into_inner);
        if records.get(topic, partition).is_none() {
            let fresh = PollRecord::new(now);
            let _: Option<PollRecord> =
                records.insert(topic, partition, fresh, |record| record.live(now));
        }
        records
            .get_mut(topic, partition)
            .and_then(|record| match answered {
                Some(took) => record.answered(poll, took, now),
                None => record.missed(poll, asked, now),
            })
    };
    if let Some(news) = news {
        news.log(topic, partition);
    }
}

/// A change in a partition's stall, for the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StallNews {
    Began,
    /// It stalls on. `warn` once every [`STALL_WARN_EVERY`].
    Lasts {
        stalled: Duration,
        misses: u32,
        warn: bool,
    },
    Ended {
        stalled: Duration,
    },
}

impl StallNews {
    fn log(self, topic: &str, partition: u32) {
        match self {
            Self::Began => tracing::warn!(
                kafka_topic = topic,
                partition,
                "Iggy did not answer a poll of the partition in time. Fetch and ListOffsets answer \
                 6 for it until a poll answers"
            ),
            Self::Lasts {
                stalled,
                misses,
                warn: true,
            } => tracing::warn!(
                kafka_topic = topic,
                partition,
                stalled_secs = stalled.as_secs(),
                misses,
                "Iggy still does not answer polls of the partition"
            ),
            Self::Lasts {
                stalled, misses, ..
            } => tracing::debug!(
                kafka_topic = topic,
                partition,
                stalled_secs = stalled.as_secs(),
                misses,
                "Iggy still does not answer polls of the partition"
            ),
            Self::Ended { stalled } => tracing::info!(
                kafka_topic = topic,
                partition,
                stalled_secs = stalled.as_secs(),
                "Iggy answers polls of the partition again"
            ),
        }
    }
}

impl PollRecord {
    const fn new(now: Instant) -> Self {
        Self {
            changed: None,
            misses: 0,
            allowance: POLL_DEADLINE,
            page_missed: None,
            recheck_at: None,
            stalled_at: now,
            warned_at: now,
        }
    }

    /// Whether a sweep keeps it: while the partition stalls or polls slowly, and while a poll that
    /// went out before its last change can still miss.
    fn live(&self, now: Instant) -> bool {
        self.misses > 0
            || self.allowance > POLL_DEADLINE
            || self
                .changed
                .is_some_and(|changed| now.saturating_duration_since(changed) < MAX_POLL_ALLOWANCE)
    }

    /// Claims its due re-check. `false` if it does not stall, or its re-check is not due.
    fn claim_recheck(&mut self, now: Instant) -> bool {
        let due = self.misses > 0 && self.recheck_at.is_some_and(|at| now >= at);
        if due {
            self.recheck_at = None;
        }
        due
    }

    /// Takes an answer that came `took` after its `poll` went out.
    fn answered(&mut self, poll: PollKind, took: Duration, now: Instant) -> Option<StallNews> {
        if poll == PollKind::Read {
            // Room for a page as slow as this one, so a slow link does not stall the partition.
            let room = took
                .saturating_mul(2)
                .clamp(POLL_DEADLINE, MAX_POLL_ALLOWANCE);
            // The consumer of a page that missed lately asks for it again, and that page needs the
            // time that its miss raised.
            let missed_lately = self
                .page_missed
                .is_some_and(|missed| now.saturating_duration_since(missed) < MAX_POLL_ALLOWANCE);
            self.allowance = if missed_lately {
                self.allowance.max(room)
            } else {
                room
            };
        }
        let news = (self.misses > 0).then(|| StallNews::Ended {
            stalled: now.saturating_duration_since(self.stalled_at),
        });
        self.changed = Some(now);
        self.misses = 0;
        self.recheck_at = None;
        news
    }

    /// Takes a `poll` that went out at `asked` and got no answer in its time.
    fn missed(&mut self, poll: PollKind, asked: Instant, now: Instant) -> Option<StallNews> {
        // The page may need longer than it had, also while Iggy answers other polls of the
        // partition. So the next one gets twice the time, up to the SDK's limit.
        if poll == PollKind::Read && self.page_missed.is_none_or(|missed| asked >= missed) {
            self.page_missed = Some(now);
            self.allowance = self.allowance.saturating_mul(2).min(MAX_POLL_ALLOWANCE);
        }
        // Every change since leaves no claim of this poll behind: an answer ends the stall, and a
        // miss sets the time of the next re-check.
        if self.changed.is_some_and(|changed| asked < changed) {
            return None;
        }
        self.changed = Some(now);
        self.misses = self.misses.saturating_add(1);
        self.recheck_at = Some(now + recheck_pause(self.misses));
        if self.misses == 1 {
            (self.stalled_at, self.warned_at) = (now, now);
            return Some(StallNews::Began);
        }
        let warn = now.saturating_duration_since(self.warned_at) >= STALL_WARN_EVERY;
        if warn {
            self.warned_at = now;
        }
        Some(StallNews::Lasts {
            stalled: now.saturating_duration_since(self.stalled_at),
            misses: self.misses,
            warn,
        })
    }
}

/// The pause before the next re-check after `misses` polls in a row got no answer:
/// [`RECHECK_PAUSE`], doubled with each miss past the first, up to [`MAX_RECHECK_PAUSE`].
fn recheck_pause(misses: u32) -> Duration {
    let doublings = misses.saturating_sub(1).min(16);
    RECHECK_PAUSE
        .saturating_mul(1 << doublings)
        .min(MAX_RECHECK_PAUSE)
}

/// Per Kafka topic, then partition, the offset that one connection's Fetches cannot place. A read
/// in range ends it.
pub(crate) type Unplaced = PartitionMap<UnplacedOffset>;

/// Why Fetch cannot place an offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cause {
    /// Iggy reports records there, yet a poll found none.
    NotReady,
    /// The offset is past the end after a poll.
    PastEnd,
}

/// An offset of one partition that a connection's Fetches cannot place, and why.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UnplacedOffset {
    offset: u64,
    cause: Cause,
    spell: Spell,
}

/// Counts a sighting of `offset` of `partition` of `topic`, unplaced for `cause`. Another offset or
/// cause starts a new spell, so none spends the grace of another.
fn sight_unplaced(
    unplaced: &Mutex<Unplaced>,
    topic: &str,
    partition: u32,
    offset: u64,
    cause: Cause,
    now: Instant,
) -> Sighting {
    let fresh = UnplacedOffset {
        offset,
        cause,
        spell: Spell::new(now),
    };
    let mut unplaced = unplaced.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(entry) = unplaced.get_mut(topic, partition) {
        if entry.offset != offset || entry.cause != cause {
            *entry = fresh;
        }
        return entry.spell.sight(now);
    }
    let mut entry = fresh;
    let sighting = entry.spell.sight(now);
    let _: Option<UnplacedOffset> =
        unplaced.insert(topic, partition, entry, |entry| !entry.spell.ended(now));
    sighting
}

/// Ends the spell of `partition` of `topic`: the connection just read there in range.
fn forget_unplaced(unplaced: &Mutex<Unplaced>, topic: &str, partition: u32) {
    let _: Option<UnplacedOffset> = unplaced
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(topic, partition);
}

/// The code for `offset`, past `high_watermark`, the end of `partition` of `topic` after a poll:
/// 6 for the connection's first [`UNPLACED_GRACE`] at that offset, then 1.
///
/// A plain Iggy poll reads the replica of the node it reaches, so a node that lags can put an
/// offset in range past its end. That clears within the grace. A recreated topic does not.
///
/// With no offset past 0 it stays 6, and warns once past the grace: Iggy reports that while it
/// loads, fences or rebuilds a partition, and a 1 there would replay the partition from 0.
///
/// A `shadow` stays 6 and warns once past the grace: it can lag an offset that the group
/// committed in another datacenter, and a 1 would make the consumer read records again.
fn past_end(
    unplaced: &Mutex<Unplaced>,
    topic: &str,
    partition: u32,
    offset: u64,
    high_watermark: u64,
    shadow: bool,
    now: Instant,
) -> i16 {
    let sighting = sight_unplaced(unplaced, topic, partition, offset, Cause::PastEnd, now);
    if sighting.within_grace() {
        return ERROR_NOT_LEADER_OR_FOLLOWER;
    }
    if shadow {
        if sighting.warn {
            tracing::warn!(
                kafka_topic = topic,
                partition,
                fetch_offset = offset,
                high_watermark,
                "Fetch waits for the shadow to reach the offset: this datacenter has not read the \
                 origin's log that far yet"
            );
        }
        return ERROR_NOT_LEADER_OR_FOLLOWER;
    }
    if high_watermark > 1 {
        tracing::debug!(
            kafka_topic = topic,
            partition,
            fetch_offset = offset,
            high_watermark,
            "Fetch answers 1: the offset stayed past the end for the whole grace"
        );
        return ERROR_OFFSET_OUT_OF_RANGE;
    }
    if sighting.warn {
        tracing::warn!(
            kafka_topic = topic,
            partition,
            fetch_offset = offset,
            grace_secs = UNPLACED_GRACE.as_secs(),
            "Fetch cannot place the offset: Iggy reports no offset past 0 for the whole grace. \
             Seek the consumer to 0 if the topic was recreated"
        );
    }
    ERROR_NOT_LEADER_OR_FOLLOWER
}

/// Logs a partition whose records Iggy did not return: `warn!` when a spell starts, `debug!` while
/// it lasts.
fn log_not_ready(first: bool, topic: &str, partition: u32, offset: u64) {
    if first {
        tracing::warn!(
            kafka_topic = topic,
            partition,
            fetch_offset = offset,
            "Fetch found no records where Iggy reports some"
        );
    } else {
        tracing::debug!(
            kafka_topic = topic,
            partition,
            fetch_offset = offset,
            "Fetch still finds no records where Iggy reports some"
        );
    }
}

/// Per Kafka topic, then partition, where a partition last answered one connection -1.
///
/// Each connection keeps its own. A consumer reads one offset per partition, so a map holds one
/// stop per partition, and a stop spares Iggy that consumer's retries without taking another
/// consumer's read.
pub(crate) type StuckOffsets = PartitionMap<Stuck>;

/// A partition answered -1 at `offset`. Until `until`, it answers -1 there without a read.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stuck {
    offset: u64,
    until: Instant,
}

/// Holds `partition` of `topic` at `offset` for a wait of `max_wait` that starts at `now`. `true`
/// if it did not stop there before.
///
/// A sweep forgets a stop once its hold ended [`MAX_WAIT`] ago. A consumer still stuck there asks
/// again within its own wait, so it keeps the stop and logs no second `warn!`.
fn hold(
    stuck: &Mutex<StuckOffsets>,
    topic: &str,
    partition: u32,
    offset: u64,
    now: Instant,
    max_wait: Duration,
) -> bool {
    let stop = Stuck {
        offset,
        until: hold_until(now, max_wait),
    };
    let before = stuck.lock().unwrap_or_else(PoisonError::into_inner).insert(
        topic,
        partition,
        stop,
        |held| now.saturating_duration_since(held.until) < MAX_WAIT,
    );
    before.is_none_or(|before| before.offset != offset)
}

/// Whether `partition` of `topic` answered -1 at `offset` and its hold runs at `now`.
fn held(
    stuck: &Mutex<StuckOffsets>,
    topic: &str,
    partition: u32,
    offset: u64,
    now: Instant,
) -> bool {
    stuck
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(topic, partition)
        .is_some_and(|held| held.offset == offset && now < held.until)
}

/// Logs a stored message that does not map: `warn!` the first time a partition stops at an offset,
/// `debug!` while it stays there. The consumer asks for that offset again until someone acts.
fn log_stuck(first: bool, topic: &str, partition: u32, offset: u64, error: &RecordCodecError) {
    if first {
        tracing::warn!(
            %error,
            kafka_topic = topic,
            partition,
            fetch_offset = offset,
            "Fetch cannot map a stored message"
        );
    } else {
        tracing::debug!(
            %error,
            kafka_topic = topic,
            partition,
            fetch_offset = offset,
            "Fetch still cannot map a stored message"
        );
    }
}

/// What one partition read polled so far.
struct Polled {
    messages: Vec<IggyMessage>,
    /// Where the next page starts.
    next: u64,
    /// Stored bytes of `messages`, and of the largest one.
    bytes: usize,
    largest: usize,
    high_watermark: u64,
    /// A page came back short, so nothing more waits.
    done: bool,
}

impl Polled {
    const fn new(offset: u64, high_watermark: u64) -> Self {
        Self {
            messages: Vec::new(),
            next: offset,
            bytes: 0,
            largest: 0,
            high_watermark,
            done: false,
        }
    }

    fn add(&mut self, page: PolledMessages) {
        let Some(last) = page.messages.last() else {
            self.done = true;
            return;
        };
        // A page can come back short for bytes, so only the end of the partition ends the read.
        self.done = last.header.offset >= page.current_offset;
        self.next = last.header.offset.saturating_add(1);
        self.high_watermark = self
            .high_watermark
            .max(page.current_offset.saturating_add(1));
        for message in &page.messages {
            let size = stored_bytes(message);
            self.bytes = self.bytes.saturating_add(size);
            self.largest = self.largest.max(size);
        }
        self.messages.extend(page.messages);
    }
}

/// Messages to ask for in the next poll of one partition read, or `None` when it is done.
///
/// The first poll trusts the partition's average message size, the later ones the largest
/// message seen so far. Large messages after small ones then cost one short poll at most.
fn next_page(polled: &Polled, budget: usize, average_size: u64) -> Option<u32> {
    let waiting = polled.high_watermark.saturating_sub(polled.next);
    let taken = u32::try_from(polled.messages.len()).unwrap_or(u32::MAX);
    let room = MAX_POLL_COUNT
        .saturating_sub(taken)
        .min(u32::try_from(waiting).unwrap_or(u32::MAX));
    if polled.done || room == 0 {
        return None;
    }
    if polled.messages.is_empty() {
        return Some(poll_count(budget, average_size, waiting));
    }
    let fits = budget.saturating_sub(polled.bytes) / polled.largest.max(1);
    let count = u32::try_from(fits).unwrap_or(u32::MAX).min(room);
    (count > 0).then_some(count)
}

/// Whether a poll with `budget` bytes left can serve a record: one is owed, or one of
/// `average_size` fits. A poll that brings back nothing that fits costs Iggy a read for nothing.
fn worth_polling(owes_first_record: bool, budget: usize, average_size: u64) -> bool {
    let average = usize::try_from(average_size).unwrap_or(usize::MAX);
    owes_first_record || budget >= average.max(1)
}

/// Messages to poll for about `budget` bytes at `average_size` bytes each.
///
/// At least one, since a record past the budget may be owed. At most what waits, and
/// [`MAX_POLL_COUNT`].
fn poll_count(budget: usize, average_size: u64, waiting: u64) -> u32 {
    let fits = u64::try_from(budget).unwrap_or(u64::MAX) / average_size.max(1);
    let count = fits.min(waiting).clamp(1, u64::from(MAX_POLL_COUNT));
    u32::try_from(count).unwrap_or(MAX_POLL_COUNT)
}

/// A poll of one page: at most `count` messages, and [`page_max_bytes`] bytes.
fn page_options(count: u32, budget: usize) -> PollOptions {
    PollOptions {
        count,
        max_bytes: page_max_bytes(count, budget),
        ..PollOptions::default()
    }
}

/// The byte cap of a poll of `count` messages with `budget` bytes left.
///
/// The budget, but never below Iggy's default cap, since the encoder trims the page to the
/// budget anyway. One message gets [`ONE_MESSAGE_MAX_BYTES`].
fn page_max_bytes(count: u32, budget: usize) -> u32 {
    if count == 1 {
        return ONE_MESSAGE_MAX_BYTES;
    }
    u32::try_from(budget)
        .unwrap_or(u32::MAX)
        .max(DEFAULT_POLL_MAX_BYTES)
}

/// Bytes Iggy stores for `message`, header included, as the probe's average counts them.
fn stored_bytes(message: &IggyMessage) -> usize {
    IGGY_MESSAGE_HEADER_SIZE
        + message.payload.len()
        + message.user_headers.as_ref().map_or(0, Bytes::len)
}

/// `messages` from `offset` on, as one batch of at most `budget` bytes.
///
/// `keep_one` keeps the first record even past `budget`. A message that does not map ends the
/// batch before it, and fails it when it comes first.
fn encode_records(
    messages: &[IggyMessage],
    offset: u64,
    budget: usize,
    keep_one: bool,
) -> core::result::Result<Bytes, RecordCodecError> {
    let mut records: Vec<Record> = Vec::with_capacity(messages.len());
    let mut size = BATCH_HEADER_BYTES;
    for message in messages
        .iter()
        .filter(|message| message.header.offset >= offset)
    {
        let Ok(kafka_offset) = i64::try_from(message.header.offset) else {
            break;
        };
        let record = match from_iggy(message, kafka_offset) {
            Ok(record) => record,
            Err(error) if records.is_empty() => return Err(error),
            // The next Fetch starts at this message and reports it.
            Err(_) => break,
        };
        size = size.saturating_add(record_size_bound(&record));
        if size > budget && !(keep_one && records.is_empty()) {
            break;
        }
        records.push(record);
    }
    encode_batch(&mut records)
}

/// The Fetch code for a bridge error.
///
/// The Java consumer retries 3, 6 and -1, and throws on 29 on purpose. It throws on other codes
/// too, so the rest fold into these.
const fn fetch_code(error: &BridgeError) -> i16 {
    if matches!(error, BridgeError::Iggy(IggyError::HistoryUnavailable)) {
        // A new read can discover the replacement history; writes must not replay into it.
        return ERROR_NOT_LEADER_OR_FOLLOWER;
    }
    match error.to_kafka_error_code() {
        code @ (ERROR_UNKNOWN_TOPIC_OR_PARTITION
        | ERROR_NOT_LEADER_OR_FOLLOWER
        | ERROR_TOPIC_AUTHORIZATION_FAILED) => code,
        // A read changes nothing, so an unknown outcome is a plain retry.
        ERROR_REQUEST_TIMED_OUT => ERROR_NOT_LEADER_OR_FOLLOWER,
        // No topic has a name Kafka refuses.
        ERROR_INVALID_TOPIC_EXCEPTION => ERROR_UNKNOWN_TOPIC_OR_PARTITION,
        _ => ERROR_UNKNOWN_SERVER_ERROR,
    }
}

/// [`fetch_code`], logged at a level that matches who can fix it.
fn refusal(kafka_topic: &str, error: &BridgeError) -> i16 {
    let code = fetch_code(error);
    if code == ERROR_UNKNOWN_SERVER_ERROR {
        // The client sees only -1, so this log is the one place the cause shows.
        tracing::error!(%error, kafka_topic, "Iggy refused a Fetch read");
    } else {
        // The code names the cause: the client retries a 3 or a 6, and stops on a 29.
        tracing::debug!(%error, kafka_topic, "Iggy refused a Fetch read");
    }
    code
}

/// Answers under their request topic entries. An entry left with no partition is dropped.
fn group(
    request: &FetchRequest,
    wanted: &[Wanted<'_>],
    answers: Vec<PartitionData>,
) -> Vec<FetchableTopicResponse> {
    let mut responses: Vec<FetchableTopicResponse> = Vec::new();
    let mut open = None;
    for (want, answer) in wanted.iter().zip(answers) {
        if open != Some(want.entry) {
            open = Some(want.entry);
            responses.push(
                FetchableTopicResponse::default()
                    .with_topic(request.topics[want.entry].topic.clone()),
            );
        }
        if let Some(response) = responses.last_mut() {
            response.partitions.push(answer);
        }
    }
    responses
}

/// A partition answered with `code`: no records, and no offset worth trusting.
fn refused(partition: i32, code: i16) -> PartitionData {
    PartitionData::default()
        .with_partition_index(partition)
        .with_error_code(code)
        .with_high_watermark(UNKNOWN_OFFSET)
        .with_last_stable_offset(UNKNOWN_OFFSET)
        .with_log_start_offset(UNKNOWN_OFFSET)
        .with_aborted_transactions(None)
        .with_records(Some(Bytes::new()))
}

/// A partition answered with `records`, which may be empty.
///
/// No transactions, so the last stable offset is the high watermark. The log start stays unknown.
fn served(partition: i32, high_watermark: u64, records: Bytes) -> PartitionData {
    let high_watermark = i64::try_from(high_watermark).unwrap_or(UNKNOWN_OFFSET);
    PartitionData::default()
        .with_partition_index(partition)
        .with_high_watermark(high_watermark)
        .with_last_stable_offset(high_watermark)
        .with_log_start_offset(UNKNOWN_OFFSET)
        .with_aborted_transactions(None)
        .with_records(Some(records))
}

fn encode_inner(
    version: i16,
    topics: Vec<FetchableTopicResponse>,
    top_level_error: i16,
) -> Result<Bytes> {
    let resp = FetchResponse::default()
        .with_error_code(top_level_error)
        .with_responses(topics);
    // Only a size hint. If the size fails, the encode fails and says why.
    let capacity = resp.compute_size(version).unwrap_or(0);
    encode_message(&resp, version, capacity)
}

fn partition_response(partition: i32, error_code: i16) -> PartitionData {
    PartitionData::default()
        .with_partition_index(partition)
        .with_error_code(error_code)
        .with_last_stable_offset(0)
        .with_log_start_offset(0)
        .with_records(None)
}

#[cfg(test)]
mod tests;
