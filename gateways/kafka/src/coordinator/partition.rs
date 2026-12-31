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

//! One coordinator log partition that this gateway owns.
//!
//! A load reads the partition from its last checkpoint, then appends a claim and reads on to it.
//! It does not wait for the reply of the append, since the owner before stops once it reads the
//! claim. When the claim wins, the partition is served: one task reads every record as it lands,
//! and one task appends. An append answers its caller only once the reader has reached it and found
//! no newer claim before it. So the caller learns that its write counts, and a coordinator that
//! lost the partition learns it from its next write, or sooner from the reader.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use iggy::prelude::{IGGY_MESSAGE_HEADER_SIZE, IggyTimestamp, MAX_PAYLOAD_SIZE};
use thiserror::Error;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::bridge::{BridgeError, CoordinatorLink, LoggedRecord};
use crate::coordinator::CoordinationConfig;
use crate::coordinator::record::{Body, CommittedOffset, NO_CHECKPOINT, Record, RecordError};
use crate::coordinator::replay::{Applied, CheckpointUnit, PartitionState, TopicPartition};
use crate::protocol::api::{
    ERROR_COORDINATOR_NOT_AVAILABLE, ERROR_NOT_COORDINATOR, ERROR_UNKNOWN_SERVER_ERROR,
};

/// How long a read waits in Iggy for a record to land. [`PartitionLog::age`] counts from the start
/// of a read, so the copy of an idle partition gets up to two waits old. A heartbeat asks Iggy once
/// the copy is over 2 s old.
const TAIL_WAIT: Duration = Duration::from_millis(500);

/// How long a caller waits for its append to be read back, unless it gives a deadline.
pub const APPEND_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a load reads on to its own claim after the reply of the append.
const CLAIM_TIMEOUT: Duration = Duration::from_secs(15);

/// The [`PartitionLog::age`] at which the partition is given up: its reads fail, hang or do not
/// reach the end. Its writes cannot be confirmed meanwhile, and another gateway can own it.
const MAX_AGE: Duration = Duration::from_secs(10);

/// The pause after a read that failed.
const READ_RETRY: Duration = Duration::from_millis(200);

/// What one send carries at most, so a burst of small appends shares one send. Iggy's message
/// size caps it too. A checkpoint builds each send under the state's lock, which the reader and
/// offset reads wait for, so the records cap how long it holds the lock.
const MAX_BATCH_RECORDS: usize = 1_000;
const MAX_BATCH_BYTES: u64 = 8 * 1024 * 1024;

/// Appends that wait for the writer at most. A caller waits for room until its deadline.
const QUEUED_APPENDS: usize = 1_024;

/// The longest time between checkpoints. Well inside the log's retention, so the last
/// checkpoint never expires.
const CHECKPOINT_AGE: Duration = Duration::from_hours(24);

/// How often an idle writer checks whether a checkpoint is due, so a partition without traffic
/// still writes one inside the log's retention.
const CHECKPOINT_CHECK: Duration = Duration::from_hours(1);

/// How old a logged commit gets at most before an equal one is logged again. A consumer commits
/// every assigned partition every 5 s, also when its position did not move, so most commits change
/// nothing. Logging one an hour keeps the commit time that expiry reads close. See
/// [`unchanged_refresh`].
const UNCHANGED_REFRESH: Duration = Duration::from_hours(1);

/// Why a served partition stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// Another gateway claimed it.
    Claimed { node_id: u16 },
    /// An append or the reads failed, so this gateway cannot say what the log holds.
    InDoubt,
    /// Iggy no longer gives it to this gateway, or the gateway shuts down.
    Released,
}

/// A served partition stopped, with the claim it held, so a late stop of an earlier claim is
/// told apart.
#[derive(Debug, Clone, Copy)]
pub struct Stopped {
    pub partition: u32,
    pub claim: u64,
    pub stop: Stop,
}

/// Why a load gave up.
#[derive(Debug, Error)]
pub enum LoadError {
    #[error(transparent)]
    Bridge(#[from] BridgeError),
    /// A newer gateway wrote the partition. Serving it would drop what that record holds.
    #[error("the record at offset {offset} does not decode: {source}")]
    Unreadable { offset: u64, source: RecordError },
}

/// Why the writer gives the partition up.
#[derive(Debug, Error)]
enum WriteError {
    #[error(transparent)]
    Send(#[from] BridgeError),
    #[error("a record does not encode: {0}")]
    Encode(#[from] RecordError),
    #[error("the partition was lost")]
    Lost,
    #[error("the record was not read back in time")]
    NotReadBack,
}

/// One append waiting for the writer.
struct Append {
    records: Vec<(u128, Bytes)>,
    /// What the records take of a send, message headers included.
    bytes: u64,
    done: oneshot::Sender<Result<u64, i16>>,
    flight: Option<Flight>,
}

impl Append {
    /// Tells the caller that the records are not in the log.
    fn refuse(self) {
        // An appender stops waiting at its deadline, and then no one reads the answer.
        let _: Option<()> = self.done.send(Err(ERROR_NOT_COORDINATOR)).ok();
    }
}

/// An append ready for the writer, with the answer that its caller waits for.
pub struct EncodedAppend {
    append: Append,
    queued: QueuedAppend,
}

/// A place in the queue of the writer.
pub struct Place<'log>(mpsc::Permit<'log, Append>);

impl Place<'_> {
    /// Queues `encoded`. Never waits, so a caller can queue under a lock, and the log then keeps
    /// the order that the lock gives.
    pub fn queue(self, encoded: EncodedAppend) -> QueuedAppend {
        self.0.send(encoded.append);
        encoded.queued
    }
}

/// An append in the queue of the writer, which leaves it out when this drops before the send.
pub struct QueuedAppend(oneshot::Receiver<Result<u64, i16>>);

impl QueuedAppend {
    /// Waits until the append is read back, at most until `deadline`. Returns the offset of the
    /// last record.
    ///
    /// # Errors
    ///
    /// The Kafka code for the caller: `NOT_COORDINATOR` when the partition was lost before the
    /// records, and `late` when the outcome is not known by `deadline`.
    pub async fn read_back(self, deadline: Instant, late: i16) -> Result<u64, i16> {
        match timeout_at(deadline, self.0).await {
            Ok(Ok(result)) => result,
            Ok(Err(_dropped)) => Err(ERROR_NOT_COORDINATOR),
            Err(_elapsed) => Err(late),
        }
    }
}

/// An append that was sent, waiting for the reader to reach its last record.
struct Waiter {
    done: oneshot::Sender<Result<u64, i16>>,
    /// Dropped with the waiter, once the reader applied the append.
    _flight: Option<Flight>,
}

/// A group's offset, by topic and partition.
type OffsetKey = (String, TopicPartition);

/// The offsets one append commits, counted as in flight from before it queues until the reader
/// applies it, or it is dropped unsent.
struct Flight {
    counts: Arc<Mutex<HashMap<OffsetKey, usize>>>,
    keys: Vec<OffsetKey>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        let mut counts = lock(&self.counts);
        for key in self.keys.drain(..) {
            if let Entry::Occupied(mut count) = counts.entry(key) {
                *count.get_mut() -= 1;
                if *count.get() == 0 {
                    let _: usize = count.remove();
                }
            }
        }
    }
}

/// Where a checkpoint goes on: the unit, and the last offset of it written, `None` before any.
#[derive(Debug, Default)]
struct CheckpointCursor {
    unit: usize,
    after: Option<TopicPartition>,
}

/// One coordinator log partition this gateway serves.
pub struct PartitionLog {
    pub partition: u32,
    pub claim: u64,
    node_id: u16,
    /// Valid records after which the writer writes a checkpoint.
    checkpoint_records: u64,
    /// How old a logged commit gets before an equal one is logged again.
    unchanged_refresh: Duration,
    /// The message bytes of one send at most.
    max_send_bytes: u64,
    /// What the log holds, up to the last record read.
    state: tokio::sync::Mutex<PartitionState>,
    /// The offset after the last record in `state`.
    next: AtomicU64,
    /// When this gateway started to serve the partition.
    serving_since: Instant,
    /// When the last read that reached the end of the partition started. See [`Self::age`].
    read_at: Mutex<Instant>,
    /// Held by the one [`Self::confirm`] that asks Iggy where the partition ends.
    confirming: tokio::sync::Mutex<()>,
    /// The checkpoint field of the next record. Set by the reader when a checkpoint completes.
    checkpoint: AtomicU64,
    appends: mpsc::Sender<Append>,
    /// The appends sent and not yet read, by the id of their last record.
    pending: Mutex<HashMap<u128, Waiter>>,
    /// The commits in flight, per offset. A commit equal to the logged one writes nothing only
    /// while none is.
    flying: Arc<Mutex<HashMap<OffsetKey, usize>>>,
    /// Woken after each read, and when the partition stops.
    read: Notify,
    stop: CancellationToken,
}

/// A partition that a load claimed, before it is served.
pub struct Claimed {
    pub state: PartitionState,
    /// The offset after the last record read.
    pub next: u64,
    pub claim: u64,
    /// When the read that ended the load started. It reached the end of the partition.
    pub read_at: Instant,
}

/// The claim that a load appends.
#[derive(Clone, Copy)]
struct OwnClaim {
    /// The id of its record.
    id: u128,
    claim: u64,
    node_id: u16,
}

/// Reads `partition` from its last checkpoint, then appends a claim and reads on to it, and to the
/// end of the partition.
///
/// # Errors
///
/// `Ok(None)` when another gateway's claim came first, or a newer one came right after.
/// [`LoadError::Bridge`] when a call to Iggy fails or the claim does not come back in time.
/// [`LoadError::Unreadable`] when a newer gateway wrote the partition.
pub async fn claim(
    link: &Arc<CoordinatorLink>,
    partition: u32,
    node_id: u16,
) -> Result<Option<Claimed>, LoadError> {
    let mut state = PartitionState::default();
    let mut next = 0;
    if let Some(last) = link.last(partition).await? {
        next = match Record::decode(&last.payload) {
            Ok(record) if record.checkpoint != NO_CHECKPOINT => record.checkpoint,
            _ => 0,
        };
        while next <= last.offset {
            let records = link.read(partition, next, Duration::ZERO).await?.records;
            if records.is_empty() {
                break;
            }
            for logged in records {
                next = logged.offset + 1;
                let _: Option<Applied> = apply_logged(&mut state, partition, &logged)?;
            }
        }
    }

    let claim = state.claim() + 1;
    let id = Uuid::new_v4().as_u128();
    let record = Record {
        claim,
        checkpoint: state.checkpoint,
        body: Body::Claim { node_id },
    };
    let payload = record.encode().map_err(|error| {
        BridgeError::InvalidConfig(format!("coordinator claim does not encode: {error}"))
    })?;
    let mut append = Box::pin({
        let link = Arc::clone(link);
        async move { link.append(partition, vec![(id, payload)]).await }
    });
    let own = OwnClaim { id, claim, node_id };
    let mut read_back = pin!(read_back(link, partition, own, state, next));
    tokio::select! {
        claimed = &mut read_back => {
            // A send that is dropped before its reply blocks the next append of the partition.
            drop(tokio::spawn(async move {
                if let Err(error) = append.await {
                    debug!(partition, %error, "no reply to a claim whose load ended before it");
                }
            }));
            return claimed;
        }
        appended = &mut append => appended?,
    }
    timeout(CLAIM_TIMEOUT, read_back)
        .await
        .map_err(|_elapsed| BridgeError::Timeout)?
}

/// Reads on from `next` to the claim `own`, and to the end of the partition. Its errors are those
/// of [`claim`], but a read that fails goes again until the caller gives up: the claim can be in
/// the log, and then no other gateway serves the partition.
async fn read_back(
    link: &CoordinatorLink,
    partition: u32,
    own: OwnClaim,
    mut state: PartitionState,
    mut next: u64,
) -> Result<Option<Claimed>, LoadError> {
    let OwnClaim { id, claim, node_id } = own;
    let mut won = false;
    loop {
        let read_at = Instant::now();
        let read = match link.read(partition, next, TAIL_WAIT).await {
            Ok(read) => read,
            Err(error) => {
                debug!(partition, %error, "could not read on to the claim of a load");
                sleep(READ_RETRY).await;
                continue;
            }
        };
        for logged in &read.records {
            next = logged.offset + 1;
            let applied = apply_logged(&mut state, partition, logged)?;
            if logged.id == id {
                won = applied == Some(Applied::Claimed { claim, node_id });
                if !won {
                    return Ok(None);
                }
            }
        }
        if won && state.claim() > claim {
            return Ok(None);
        }
        if won && read.complete {
            return Ok(Some(Claimed {
                state,
                next,
                claim,
                read_at,
            }));
        }
    }
}

/// Decodes and applies one record. A record that does not decode is skipped: a load that stopped
/// on it would leave the partition unserved for good.
///
/// # Errors
///
/// [`LoadError::Unreadable`] for a record that only a newer gateway reads.
fn apply_logged(
    state: &mut PartitionState,
    partition: u32,
    logged: &LoggedRecord,
) -> Result<Option<Applied>, LoadError> {
    match Record::decode(&logged.payload) {
        Ok(record) => Ok(Some(state.apply(logged.offset, logged.timestamp, record))),
        Err(source @ RecordError::Unreadable { .. }) => Err(LoadError::Unreadable {
            offset: logged.offset,
            source,
        }),
        Err(error) => {
            warn!(
                partition,
                offset = logged.offset,
                %error,
                "skipping a coordinator log record that does not decode"
            );
            Ok(None)
        }
    }
}

impl PartitionLog {
    /// Serves a partition that `claimed` won: starts its reader and its writer. `stopped` hears
    /// when it stops on its own.
    pub fn serve(
        link: Arc<CoordinatorLink>,
        partition: u32,
        node_id: u16,
        config: CoordinationConfig,
        claimed: Claimed,
        stopped: mpsc::UnboundedSender<Stopped>,
        parent: &CancellationToken,
    ) -> Arc<Self> {
        let (appends, queue) = mpsc::channel(QUEUED_APPENDS);
        let checkpoint = claimed.state.checkpoint;
        let log = Arc::new(Self {
            partition,
            claim: claimed.claim,
            node_id,
            checkpoint_records: config.checkpoint_records,
            unchanged_refresh: unchanged_refresh(config.retention()),
            max_send_bytes: link.max_send_bytes(),
            state: tokio::sync::Mutex::new(claimed.state),
            next: AtomicU64::new(claimed.next),
            serving_since: Instant::now(),
            read_at: Mutex::new(claimed.read_at),
            confirming: tokio::sync::Mutex::new(()),
            checkpoint: AtomicU64::new(checkpoint),
            appends,
            pending: Mutex::new(HashMap::new()),
            flying: Arc::new(Mutex::new(HashMap::new())),
            read: Notify::new(),
            stop: parent.child_token(),
        });
        drop(tokio::spawn(
            Arc::clone(&log).read_on(Arc::clone(&link), stopped.clone()),
        ));
        drop(tokio::spawn(
            Arc::clone(&log).write_on(link, queue, stopped),
        ));
        info!(
            partition,
            claim = claimed.claim,
            "serving coordinator log partition"
        );
        log
    }

    /// Whether the partition still serves. False once it stopped for any reason.
    pub fn is_serving(&self) -> bool {
        !self.stop.is_cancelled()
    }

    /// How long this gateway serves the partition.
    pub fn serving_for(&self) -> Duration {
        self.serving_since.elapsed()
    }

    /// How old the copy of the log can be: the time since the last read that reached the end of
    /// the partition started. A claim of another gateway that landed since then can be missing
    /// here.
    pub fn age(&self) -> Duration {
        lock(&self.read_at).elapsed()
    }

    /// Makes sure, by `deadline`, that no other gateway claimed the partition before `since`. The
    /// state then holds every record that counted at `since`.
    ///
    /// A read that started after `since` and reached the end shows it. Else this asks Iggy where
    /// the partition ends, and waits until the reader is there. The callers that wait meanwhile
    /// share the next question.
    ///
    /// # Errors
    ///
    /// `NOT_COORDINATOR` when another gateway claimed the partition, and when nothing shows by
    /// `deadline` that none did.
    pub async fn confirm(
        &self,
        link: &CoordinatorLink,
        since: Instant,
        deadline: Instant,
    ) -> Result<(), i16> {
        self.confirm_by(since, deadline, |next| {
            link.last_offset(self.partition, next)
        })
        .await
    }

    /// [`Self::confirm`] with the question to Iggy: the last offset of the partition, given the
    /// offset after the last record in the state.
    async fn confirm_by<F>(
        &self,
        since: Instant,
        deadline: Instant,
        last_offset: impl FnOnce(u64) -> F,
    ) -> Result<(), i16>
    where
        F: Future<Output = Result<u64, BridgeError>>,
    {
        let proof = async {
            let _turn = self.confirming.lock().await;
            if *lock(&self.read_at) >= since {
                return Ok(());
            }
            let asked_at = Instant::now();
            let last = last_offset(self.next.load(Ordering::Acquire)).await?;
            self.await_offset(last).await;
            self.note_read(asked_at);
            Ok::<(), BridgeError>(())
        };
        // The reader does not go past another gateway's claim. It stops the partition there.
        let proven = tokio::select! {
            () = self.stop.cancelled() => return Err(ERROR_NOT_COORDINATOR),
            proven = timeout_at(deadline, proof) => proven,
        };
        match proven {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                debug!(partition = self.partition, %error, "could not read where the coordinator log partition ends");
                Err(ERROR_NOT_COORDINATOR)
            }
            Err(_elapsed) => Err(ERROR_NOT_COORDINATOR),
        }
    }

    /// Notes that the state held every record of the partition at `read_at` or later.
    fn note_read(&self, read_at: Instant) {
        let mut noted = lock(&self.read_at);
        *noted = (*noted).max(read_at);
    }

    /// Stops serving. Every append still waiting gets `NOT_COORDINATOR`.
    pub fn stop(&self) {
        self.stop.cancel();
        let pending: Vec<Waiter> = self.pending().drain().map(|(_, waiter)| waiter).collect();
        for waiter in pending {
            // An appender stops waiting at its deadline, and then no one reads the answer.
            let _: Option<()> = waiter.done.send(Err(ERROR_NOT_COORDINATOR)).ok();
        }
        self.read.notify_waiters();
    }

    /// [`Self::append_by`] within [`APPEND_TIMEOUT`], answering `COORDINATOR_NOT_AVAILABLE` when
    /// late.
    ///
    /// # Errors
    ///
    /// As [`Self::append_by`].
    pub async fn append(&self, bodies: Vec<Body>) -> Result<u64, i16> {
        self.append_by(
            bodies,
            Instant::now() + APPEND_TIMEOUT,
            ERROR_COORDINATOR_NOT_AVAILABLE,
        )
        .await
    }

    /// Appends `bodies` as one batch and waits until it is read back, at most until `deadline`.
    /// Returns the offset of the last record. An append not sent by `deadline` is never sent.
    ///
    /// # Errors
    ///
    /// The Kafka code for the caller: `NOT_COORDINATOR` when the partition was lost before the
    /// records, `late` when the outcome is not known by `deadline`, and `UNKNOWN_SERVER_ERROR`
    /// for a record or an append over Iggy's message size, as Kafka answers a group too large
    /// for its log.
    pub async fn append_by(
        &self,
        bodies: Vec<Body>,
        deadline: Instant,
        late: i16,
    ) -> Result<u64, i16> {
        let encoded = self.encode(bodies, None)?;
        let place = self.place(deadline, late).await?;
        place.queue(encoded).read_back(deadline, late).await
    }

    /// Reserves a place in the queue of the writer, at most until `deadline`.
    ///
    /// # Errors
    ///
    /// The Kafka code for the caller: `NOT_COORDINATOR` when the partition stopped, and `late`
    /// when the queue has no place by `deadline`.
    pub async fn place(&self, deadline: Instant, late: i16) -> Result<Place<'_>, i16> {
        if !self.is_serving() {
            return Err(ERROR_NOT_COORDINATOR);
        }
        match timeout_at(deadline, self.appends.reserve()).await {
            Ok(Ok(place)) => Ok(Place(place)),
            Ok(Err(_closed)) => Err(ERROR_NOT_COORDINATOR),
            Err(_elapsed) => Err(late),
        }
    }

    /// Encodes the commits of `group_id` that change what the log holds, or `None` when none does.
    /// A commit equal to the logged one, of an offset with no commit in flight, writes nothing
    /// until the logged one is [`unchanged_refresh`] old: a load restores the same offset.
    ///
    /// # Errors
    ///
    /// As [`Self::encode`].
    pub async fn encode_commit(
        &self,
        group_id: &str,
        offsets: Vec<(String, i32, CommittedOffset)>,
    ) -> Result<Option<EncodedAppend>, i16> {
        let (bodies, flight) = self.changed_commits(group_id, offsets).await;
        if bodies.is_empty() {
            return Ok(None);
        }
        self.encode(bodies, Some(flight)).map(Some)
    }

    /// Encodes the removal of the stored state of `group_ids`, or `None` for no group.
    ///
    /// # Errors
    ///
    /// As [`Self::encode`].
    pub fn encode_removals(&self, group_ids: Vec<String>) -> Result<Option<EncodedAppend>, i16> {
        if group_ids.is_empty() {
            return Ok(None);
        }
        let removals = group_ids
            .into_iter()
            .map(|group_id| Body::Group {
                group_id,
                snapshot: None,
            })
            .collect();
        self.encode(removals, None).map(Some)
    }

    /// The records of the commits that change what the log holds, and their offsets counted in
    /// flight. One step under the state's lock, so a commit that lands in between is either read
    /// or counted.
    async fn changed_commits(
        &self,
        group_id: &str,
        offsets: Vec<(String, i32, CommittedOffset)>,
    ) -> (Vec<Body>, Flight) {
        let state = self.state.lock().await;
        let logged = state.offsets.get(group_id);
        let mut flying = lock(&self.flying);
        let mut bodies = Vec::with_capacity(offsets.len());
        let mut keys = Vec::with_capacity(offsets.len());
        for (topic, partition, committed) in offsets {
            let key = (group_id.to_owned(), (topic, partition));
            let unchanged = !flying.contains_key(&key)
                && logged
                    .and_then(|logged| logged.entries.get(&key.1))
                    .and_then(Option::as_ref)
                    .is_some_and(|logged| repeats(logged, &committed, self.unchanged_refresh));
            if unchanged {
                continue;
            }
            *flying.entry(key.clone()).or_default() += 1;
            bodies.push(Body::Offset {
                group_id: group_id.to_owned(),
                topic: key.1.0.clone(),
                partition,
                committed: Some(committed),
            });
            keys.push(key);
        }
        drop(flying);
        drop(state);
        let flight = Flight {
            counts: Arc::clone(&self.flying),
            keys,
        };
        (bodies, flight)
    }

    /// Encodes `bodies` as one append under this gateway's claim. The commits of `flight` stay in
    /// flight until the reader applied the append, or it is dropped.
    ///
    /// # Errors
    ///
    /// `UNKNOWN_SERVER_ERROR` for a record or an append over Iggy's message size, and for no
    /// `bodies`.
    fn encode(&self, bodies: Vec<Body>, flight: Option<Flight>) -> Result<EncodedAppend, i16> {
        let checkpoint = self.checkpoint.load(Ordering::Acquire);
        let max_record = self.max_record_bytes();
        let mut records = Vec::with_capacity(bodies.len());
        let mut bytes = 0;
        for body in bodies {
            let record = Record {
                claim: self.claim,
                checkpoint,
                body,
            };
            let payload = match record.encode() {
                Ok(payload) if payload.len() <= max_record => payload,
                Ok(payload) if matches!(record.body, Body::Group { .. }) => {
                    // The leader of the next generation sends assignments of the same size, so
                    // the group rebalances until a variable changes.
                    warn!(
                        partition = self.partition,
                        bytes = payload.len(),
                        max_record_bytes = max_record,
                        payload_limit = MAX_PAYLOAD_SIZE,
                        group = record.body.group_id().unwrap_or_default(),
                        "a consumer group does not fit one coordinator log record; refusing its \
                         generation. The record holds the subscription and assignment of every \
                         member: lower IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES or \
                         IGGY_KAFKA_MAX_FRAME_SIZE, which bound them, or raise \
                         IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE with Iggy's message size, up to Iggy's \
                         payload limit"
                    );
                    return Err(ERROR_UNKNOWN_SERVER_ERROR);
                }
                Ok(payload) => {
                    warn!(
                        partition = self.partition,
                        bytes = payload.len(),
                        max_record_bytes = max_record,
                        group = record.body.group_id().unwrap_or_default(),
                        "a coordinator log record is over Iggy's message size; refusing it. \
                         IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE sets the message size"
                    );
                    return Err(ERROR_UNKNOWN_SERVER_ERROR);
                }
                Err(error) => {
                    warn!(partition = self.partition, %error, "a coordinator log record does not encode");
                    return Err(ERROR_UNKNOWN_SERVER_ERROR);
                }
            };
            bytes += send_bytes(&payload);
            records.push((Uuid::new_v4().as_u128(), payload));
        }
        if records.is_empty() {
            return Err(ERROR_UNKNOWN_SERVER_ERROR);
        }
        if bytes > self.max_send_bytes {
            warn!(
                partition = self.partition,
                bytes,
                records = records.len(),
                "a coordinator log append is over Iggy's message size; refusing it"
            );
            return Err(ERROR_UNKNOWN_SERVER_ERROR);
        }
        let (done, answer) = oneshot::channel();
        Ok(EncodedAppend {
            append: Append {
                records,
                bytes,
                done,
                flight,
            },
            queued: QueuedAppend(answer),
        })
    }

    /// Runs `read` against the state the log holds up to the last record read.
    pub async fn with_state<T>(&self, read: impl FnOnce(&PartitionState) -> T) -> T {
        read(&*self.state.lock().await)
    }

    /// Reads every record as it lands, until the partition stops. Gives it up once the copy is
    /// [`MAX_AGE`] old, also while a read hangs. A [`Self::confirm`] can show meanwhile that the
    /// copy is current, and then the hung read starts again.
    async fn read_on(
        self: Arc<Self>,
        link: Arc<CoordinatorLink>,
        stopped: mpsc::UnboundedSender<Stopped>,
    ) {
        let mut failure: Option<BridgeError> = None;
        let stop = loop {
            let read_at = Instant::now();
            let next = self.next.load(Ordering::Acquire);
            let give_up = *lock(&self.read_at) + MAX_AGE;
            let read = tokio::select! {
                () = self.stop.cancelled() => break None,
                () = sleep_until(give_up) => {
                    if self.age() < MAX_AGE {
                        continue;
                    }
                    warn!(partition = self.partition, last_error = ?failure, "no coordinator log read reached the end of the partition for {MAX_AGE:?}; giving the partition up");
                    break Some(Stop::InDoubt);
                }
                read = link.read(self.partition, next, TAIL_WAIT) => read,
            };
            let read = match read {
                Ok(read) => read,
                Err(error) => {
                    debug!(partition = self.partition, %error, "coordinator log read failed; retrying");
                    failure = Some(error);
                    tokio::select! {
                        () = self.stop.cancelled() => break None,
                        () = sleep(READ_RETRY) => continue,
                    }
                }
            };
            if let Some(stop) = self.take_records(&read.records).await {
                break Some(stop);
            }
            if read.complete {
                self.note_read(read_at);
                failure = None;
            }
        };
        // Also after a cancel of the parent token, as in `write_on`.
        self.stop();
        if let Some(stop) = stop {
            // Fails only once the lease loop ended, which it does when `leasing` is cancelled.
            let _: Option<()> = stopped
                .send(Stopped {
                    partition: self.partition,
                    claim: self.claim,
                    stop,
                })
                .ok();
        }
    }

    /// Applies `records` and answers the appends among them. Returns why the partition stops, if
    /// a record says so.
    async fn take_records(&self, records: &[LoggedRecord]) -> Option<Stop> {
        let mut state = self.state.lock().await;
        let mut stop = None;
        for logged in records {
            let applied = match apply_logged(&mut state, self.partition, logged) {
                Ok(applied) => applied,
                // Only after a newer claim, which stops the partition first.
                Err(error) => {
                    error!(partition = self.partition, %error, "a newer gateway wrote the coordinator log partition; giving it up");
                    stop = Some(Stop::InDoubt);
                    break;
                }
            };
            if state.checkpoint != NO_CHECKPOINT {
                self.checkpoint.store(state.checkpoint, Ordering::Release);
            }
            // An appender stops waiting at its deadline, so a send below can find no receiver.
            let waiter = self.pending().remove(&logged.id);
            match applied {
                Some(Applied::Claimed { claim, node_id }) if claim > self.claim => {
                    info!(
                        partition = self.partition,
                        claim, node_id, "another gateway claimed the coordinator log partition"
                    );
                    if let Some(waiter) = waiter {
                        let _: Option<()> = waiter.done.send(Err(ERROR_NOT_COORDINATOR)).ok();
                    }
                    stop = Some(Stop::Claimed { node_id });
                    break;
                }
                // Unreachable in order, since the newer claim is read first. Kept so a record of
                // this gateway is never answered as written when it does not count.
                Some(Applied::Void) if waiter.is_some() => {
                    if let Some(waiter) = waiter {
                        let _: Option<()> = waiter.done.send(Err(ERROR_NOT_COORDINATOR)).ok();
                    }
                    let node_id = state.owner.map_or(0, |(_, node_id)| node_id);
                    stop = Some(Stop::Claimed { node_id });
                    break;
                }
                _ => {
                    if let Some(waiter) = waiter {
                        let _: Option<()> = waiter.done.send(Ok(logged.offset)).ok();
                    }
                }
            }
        }
        if stop.is_none()
            && let Some(last) = records.last()
        {
            self.next.store(last.offset + 1, Ordering::Release);
        }
        drop(state);
        self.read.notify_waiters();
        stop
    }

    /// Sends the queued appends in batches, until the partition stops. Writes a checkpoint when
    /// one is due.
    async fn write_on(
        self: Arc<Self>,
        link: Arc<CoordinatorLink>,
        mut queue: mpsc::Receiver<Append>,
        stopped: mpsc::UnboundedSender<Stopped>,
    ) {
        // The first tick comes at once, so a log whose last checkpoint is old gets one now.
        let mut check = interval(CHECKPOINT_CHECK);
        check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut held = None;
        let stop = loop {
            let first = if let Some(first) = held.take() {
                Some(first)
            } else {
                // The stop first, so the writer takes no append after it.
                tokio::select! {
                    biased;
                    () = self.stop.cancelled() => break None,
                    first = queue.recv() => match first {
                        Some(first) => Some(first),
                        None => break None,
                    },
                    _ = check.tick() => None,
                }
            };
            if let Some(first) = first {
                let (batch, rest) = self.batch(first, &mut queue);
                held = rest;
                if !batch.is_empty()
                    && let Err(error) = self.send(&link, batch).await
                {
                    warn!(partition = self.partition, %error, "a coordinator log append failed; giving the partition up");
                    break Some(Stop::InDoubt);
                }
            }
            let now = IggyTimestamp::now().as_micros();
            let due = self
                .with_state(|state| {
                    state.checkpoint_due(self.checkpoint_records, CHECKPOINT_AGE, now)
                })
                .await;
            if due && let Err(error) = self.write_checkpoint(&link, &mut queue, &mut held).await {
                // A stop during the checkpoint ends it, and is no failure.
                if !self.is_serving() {
                    break None;
                }
                warn!(partition = self.partition, %error, "a coordinator log checkpoint failed; giving the partition up");
                break Some(Stop::InDoubt);
            }
        };
        refuse_unsent(held, queue).await;
        // Also after a cancel of the parent token, which stops the partition without a call to
        // `stop`: the appends that wait for the reader get an answer.
        self.stop();
        if let Some(stop) = stop {
            // Fails only once the lease loop ended, which it does when `leasing` is cancelled.
            let _: Option<()> = stopped
                .send(Stopped {
                    partition: self.partition,
                    claim: self.claim,
                    stop,
                })
                .ok();
        }
    }

    /// `first` and the appends queued behind it, up to what one send carries. An append whose
    /// caller stopped waiting is left out, so a retry does not land behind its own late copy.
    /// Also returns the append that did not fit, which starts the next batch.
    fn batch(
        &self,
        first: Append,
        queue: &mut mpsc::Receiver<Append>,
    ) -> (Vec<Append>, Option<Append>) {
        let max_bytes = MAX_BATCH_BYTES.min(self.max_send_bytes);
        let mut batch: Vec<Append> = Vec::new();
        let (mut records, mut bytes) = (0, 0);
        let mut next = Some(first);
        while let Some(append) = next.take().or_else(|| queue.try_recv().ok()) {
            if append.done.is_closed() {
                continue;
            }
            // An append always fits a send of its own: `encode` refuses a larger one.
            if !batch.is_empty()
                && (records + append.records.len() > MAX_BATCH_RECORDS
                    || bytes + append.bytes > max_bytes)
            {
                return (batch, Some(append));
            }
            records += append.records.len();
            bytes += append.bytes;
            batch.push(append);
        }
        (batch, None)
    }

    /// Sends one batch. Each append is answered when the reader reaches its last record. Returns
    /// the ids of those records.
    async fn send(
        &self,
        link: &CoordinatorLink,
        batch: Vec<Append>,
    ) -> Result<Vec<u128>, BridgeError> {
        let mut records = Vec::with_capacity(batch.iter().map(|append| append.records.len()).sum());
        let mut waiters = Vec::with_capacity(batch.len());
        for append in batch {
            if let Some((last, _)) = append.records.last() {
                let waiter = Waiter {
                    done: append.done,
                    _flight: append.flight,
                };
                waiters.push((*last, waiter));
            }
            records.extend(append.records);
        }
        let ids = waiters.iter().map(|(id, _)| *id).collect();
        if !self.track(waiters) {
            return Ok(Vec::new());
        }
        link.append(self.partition, records).await?;
        Ok(ids)
    }

    /// Adds `waiters` to `pending` under the lock that [`Self::stop`] drains it with. A waiter
    /// added before a stop is answered by the stop. One that comes after gets `NOT_COORDINATOR`
    /// here, and its records are not sent. Returns whether the waiters went to `pending`.
    fn track(&self, waiters: Vec<(u128, Waiter)>) -> bool {
        let mut pending = self.pending();
        if self.is_serving() {
            pending.extend(waiters);
            return true;
        }
        drop(pending);
        for (_, waiter) in waiters {
            // An appender stops waiting at its deadline, and then no one reads the answer.
            let _: Option<()> = waiter.done.send(Err(ERROR_NOT_COORDINATOR)).ok();
        }
        false
    }

    /// Sends one batch of the queued appends, if any. Returns the ids that [`Self::send`] does.
    async fn send_queued(
        &self,
        link: &CoordinatorLink,
        queue: &mut mpsc::Receiver<Append>,
        held: &mut Option<Append>,
    ) -> Result<Vec<u128>, BridgeError> {
        let Some(first) = held.take().or_else(|| queue.try_recv().ok()) else {
            return Ok(Vec::new());
        };
        let (batch, rest) = self.batch(first, queue);
        *held = rest;
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        self.send(link, batch).await
    }

    /// Waits until the state holds the record at `offset` and every one before it. Waits without
    /// end when the partition stops first.
    async fn await_offset(&self, offset: u64) {
        loop {
            let read = self.read.notified();
            tokio::pin!(read);
            let _: bool = read.as_mut().enable();
            if self.next.load(Ordering::Acquire) > offset {
                return;
            }
            read.await;
        }
    }

    /// Waits until the reader has read the records `ids` name, at most [`APPEND_TIMEOUT`].
    async fn await_read(&self, ids: &[u128]) -> Result<(), WriteError> {
        let deadline = Instant::now() + APPEND_TIMEOUT;
        loop {
            let read = self.read.notified();
            tokio::pin!(read);
            let _: bool = read.as_mut().enable();
            if !self.is_serving() {
                return Err(WriteError::Lost);
            }
            let unread = {
                let pending = self.pending();
                ids.iter().any(|id| pending.contains_key(id))
            };
            if !unread {
                return Ok(());
            }
            if timeout_at(deadline, read).await.is_err() {
                return Err(WriteError::NotReadBack);
            }
        }
    }

    /// Rewrites every live group and offset between a begin and an end record, so a later load
    /// starts at the begin.
    ///
    /// Appends that queue meanwhile go between the chunks, so a caller waits for one chunk at
    /// most. Each chunk is built from the state once the reader has read every append sent before
    /// it: a chunk built earlier could land an older value after a newer one.
    async fn write_checkpoint(
        &self,
        link: &CoordinatorLink,
        queue: &mut mpsc::Receiver<Append>,
        held: &mut Option<Append>,
    ) -> Result<(), WriteError> {
        let checkpoint = self.checkpoint.load(Ordering::Acquire);
        let opening = Body::CheckpointBegin {
            node_id: self.node_id,
        };
        let begin = self
            .append_now(link, vec![self.record(opening, checkpoint)?])
            .await?;
        // The reader read the begin, so the state holds every record before it.
        let units = self.with_state(PartitionState::checkpoint_units).await;
        let mut cursor = CheckpointCursor::default();
        loop {
            if !self.is_serving() {
                return Err(WriteError::Lost);
            }
            let chunk = {
                let state = self.state.lock().await;
                self.checkpoint_chunk(&state, &units, &mut cursor, checkpoint)?
            };
            if chunk.is_empty() {
                break;
            }
            link.append(self.partition, chunk).await?;
            let sent = self.send_queued(link, queue, held).await?;
            self.await_read(&sent).await?;
        }
        let end = Body::CheckpointEnd { begin };
        let _: u64 = self
            .append_now(link, vec![self.record(end, checkpoint)?])
            .await?;
        debug!(
            partition = self.partition,
            begin, "coordinator log checkpoint written"
        );
        Ok(())
    }

    /// The next records of a checkpoint over `units` from `cursor`, built from `state`, up to what
    /// one send carries. Moves `cursor` past them. Empty once every unit is written.
    fn checkpoint_chunk(
        &self,
        state: &PartitionState,
        units: &[CheckpointUnit],
        cursor: &mut CheckpointCursor,
        checkpoint: u64,
    ) -> Result<Vec<(u128, Bytes)>, RecordError> {
        let max_bytes = MAX_BATCH_BYTES.min(self.max_send_bytes);
        let max_record = self.max_record_bytes();
        let mut chunk = Vec::new();
        let mut bytes = 0;
        let mut failed = None;
        while let Some(unit) = units.get(cursor.unit) {
            let after = cursor.after.take();
            let mut last = after.clone();
            let mut full = false;
            // A group's mark alone in the chunk still takes the next offset, so a chunk always
            // gets past it.
            let mut alone = false;
            state.rewrite_unit(unit, after.as_ref(), |body, key| {
                let record = Record {
                    claim: self.claim,
                    checkpoint,
                    body,
                };
                let payload = match record.encode() {
                    Ok(payload) => payload,
                    Err(error) => {
                        failed = Some(error);
                        return false;
                    }
                };
                if payload.len() > max_record {
                    // Only after Iggy's message size went down. Leaving it out keeps the
                    // partition served, and the group's members rejoin after a takeover.
                    warn!(
                        partition = self.partition,
                        bytes = payload.len(),
                        group = record.body.group_id().unwrap_or_default(),
                        "a coordinator log record is over Iggy's message size; the checkpoint leaves it out"
                    );
                    if let Some(key) = key {
                        last = Some(key.clone());
                    }
                    return true;
                }
                let record_bytes = send_bytes(&payload);
                if !chunk.is_empty()
                    && !alone
                    && (chunk.len() >= MAX_BATCH_RECORDS || bytes + record_bytes > max_bytes)
                {
                    full = true;
                    return false;
                }
                alone = chunk.is_empty() && key.is_none();
                chunk.push((Uuid::new_v4().as_u128(), payload));
                bytes += record_bytes;
                if let Some(key) = key {
                    last = Some(key.clone());
                }
                true
            });
            if let Some(error) = failed {
                return Err(error);
            }
            if full {
                cursor.after = last;
                return Ok(chunk);
            }
            cursor.unit += 1;
        }
        Ok(chunk)
    }

    /// `body` as a record of this claim, with a new id.
    fn record(&self, body: Body, checkpoint: u64) -> Result<(u128, Bytes), RecordError> {
        let payload = Record {
            claim: self.claim,
            checkpoint,
            body,
        }
        .encode()?;
        Ok((Uuid::new_v4().as_u128(), payload))
    }

    /// Appends `records` from the writer itself and waits until they are read back.
    async fn append_now(
        &self,
        link: &CoordinatorLink,
        records: Vec<(u128, Bytes)>,
    ) -> Result<u64, WriteError> {
        let (done, answer) = oneshot::channel();
        if let Some((last, _)) = records.last() {
            let waiter = Waiter {
                done,
                _flight: None,
            };
            if !self.track(vec![(*last, waiter)]) {
                return Err(WriteError::Lost);
            }
        }
        link.append(self.partition, records).await?;
        match timeout(APPEND_TIMEOUT, answer).await {
            Ok(Ok(Ok(offset))) => Ok(offset),
            Ok(Ok(Err(_)) | Err(_)) => Err(WriteError::Lost),
            Err(_elapsed) => Err(WriteError::NotReadBack),
        }
    }

    /// The payload bytes of one record at most: a send of its own, and Iggy's payload limit.
    fn max_record_bytes(&self) -> usize {
        usize::try_from(self.max_send_bytes)
            .unwrap_or(usize::MAX)
            .saturating_sub(IGGY_MESSAGE_HEADER_SIZE)
            .min(MAX_PAYLOAD_SIZE as usize)
    }

    fn pending(&self) -> MutexGuard<'_, HashMap<u128, Waiter>> {
        lock(&self.pending)
    }
}

/// Refuses every append that the writer did not send: `held`, those in `queue`, and those that take
/// a place there which they reserved before.
async fn refuse_unsent(held: Option<Append>, mut queue: mpsc::Receiver<Append>) {
    queue.close();
    if let Some(append) = held {
        append.refuse();
    }
    while let Some(append) = queue.recv().await {
        append.refuse();
    }
}

/// How old a logged commit gets before an equal one is logged again: [`UNCHANGED_REFRESH`], or a
/// quarter of `retention` when that is less. Expiry reads the logged commit time, so a group
/// that commits on never looks idle for a whole retention.
fn unchanged_refresh(retention: Duration) -> Duration {
    UNCHANGED_REFRESH.min(retention / 4)
}

/// Whether `committed` repeats `logged`: the same offset, epoch, metadata and topic, committed
/// within `refresh` of it.
fn repeats(logged: &CommittedOffset, committed: &CommittedOffset, refresh: Duration) -> bool {
    let refresh = i64::try_from(refresh.as_millis()).unwrap_or(i64::MAX);
    logged.offset == committed.offset
        && logged.leader_epoch == committed.leader_epoch
        && logged.metadata == committed.metadata
        && logged.topic_incarnation == committed.topic_incarnation
        && committed
            .commit_timestamp_ms
            .saturating_sub(logged.commit_timestamp_ms)
            < refresh
}

/// What `payload` takes of a send, with its message header.
const fn send_bytes(payload: &Bytes) -> u64 {
    (payload.len() + IGGY_MESSAGE_HEADER_SIZE) as u64
}

/// Each update is whole, so the state stays sound after a panic elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;

    /// A served partition with no reader or writer, for the writer's own steps.
    fn unserved(max_send_bytes: u64) -> (PartitionLog, mpsc::Receiver<Append>) {
        let (appends, queue) = mpsc::channel(QUEUED_APPENDS);
        let log = PartitionLog {
            partition: 0,
            claim: 1,
            node_id: 1,
            checkpoint_records: 10,
            unchanged_refresh: UNCHANGED_REFRESH,
            max_send_bytes,
            state: tokio::sync::Mutex::new(PartitionState::default()),
            next: AtomicU64::new(1),
            serving_since: Instant::now(),
            read_at: Mutex::new(Instant::now()),
            confirming: tokio::sync::Mutex::new(()),
            checkpoint: AtomicU64::new(NO_CHECKPOINT),
            appends,
            pending: Mutex::new(HashMap::new()),
            flying: Arc::new(Mutex::new(HashMap::new())),
            read: Notify::new(),
            stop: CancellationToken::new(),
        };
        (log, queue)
    }

    fn append(id: u128, bytes: u64) -> (Append, oneshot::Receiver<Result<u64, i16>>) {
        let (done, answer) = oneshot::channel();
        let append = Append {
            records: vec![(id, Bytes::new())],
            bytes,
            done,
            flight: None,
        };
        (append, answer)
    }

    fn committed(offset: i64, commit_timestamp_ms: i64) -> CommittedOffset {
        CommittedOffset {
            offset,
            leader_epoch: -1,
            metadata: None,
            commit_timestamp_ms,
            topic_incarnation: Some(4),
        }
    }

    /// The state after `bodies`, read one record after another.
    fn applied(bodies: Vec<Body>) -> PartitionState {
        let mut state = PartitionState::default();
        for (offset, body) in bodies.into_iter().enumerate() {
            let record = Record {
                claim: 1,
                checkpoint: NO_CHECKPOINT,
                body,
            };
            state.apply(offset as u64, 0, record);
        }
        state
    }

    #[test]
    fn given_queued_appends_should_fill_one_send_and_leave_abandoned_ones_out() {
        let (log, mut queue) = unserved(100);
        let (first, _first) = append(1, 40);
        let (abandoned, gone) = append(2, 40);
        drop(gone);
        let (second, _second) = append(3, 50);
        let (third, _third) = append(4, 20);
        for queued in [abandoned, second, third] {
            assert!(log.appends.try_send(queued).is_ok());
        }

        let (batch, held) = log.batch(first, &mut queue);
        let ids: Vec<u128> = batch.iter().map(|append| append.records[0].0).collect();
        assert_eq!(ids, [1, 3]);
        assert_eq!(
            held.map(|append| append.records[0].0),
            Some(4),
            "the next send starts with what did not fit"
        );
    }

    /// A stop drains `pending` while the writer can be inside a send. A waiter the send adds
    /// after that must still get an answer, or its caller waits out its deadline.
    #[test]
    fn given_a_stop_when_tracking_waiters_should_answer_each_not_coordinator() {
        let (log, _queue) = unserved(MAX_BATCH_BYTES);
        let waiter = |done| Waiter {
            done,
            _flight: None,
        };
        let (before, mut answer_before) = oneshot::channel();
        assert!(log.track(vec![(1, waiter(before))]));

        log.stop();
        assert_eq!(
            answer_before.try_recv(),
            Ok(Err(ERROR_NOT_COORDINATOR)),
            "the stop answers a waiter added before it"
        );

        let (after, mut answer_after) = oneshot::channel();
        assert!(!log.track(vec![(2, waiter(after))]));
        assert_eq!(
            answer_after.try_recv(),
            Ok(Err(ERROR_NOT_COORDINATOR)),
            "a waiter added after the stop is answered at once"
        );
        assert!(log.pending().is_empty());
    }

    /// A commit reserves its place first and then waits for the groups lock, so the writer can end
    /// in between.
    #[tokio::test(start_paused = true)]
    async fn given_a_place_reserved_before_the_writer_ended_when_queueing_should_refuse() {
        let (log, queue) = unserved(MAX_BATCH_BYTES);
        let deadline = Instant::now() + APPEND_TIMEOUT;
        let late = ERROR_COORDINATOR_NOT_AVAILABLE;
        let place = log.place(deadline, late).await.unwrap();
        let ended = tokio::spawn(refuse_unsent(None, queue));
        tokio::task::yield_now().await;

        assert_eq!(
            log.place(deadline, late).await.err(),
            Some(ERROR_NOT_COORDINATOR),
            "the writer takes no more appends"
        );
        let dropped = Body::Group {
            group_id: "g".to_string(),
            snapshot: None,
        };
        let queued = place.queue(log.encode(vec![dropped], None).unwrap());
        assert_eq!(
            queued.read_back(deadline, late).await,
            Err(ERROR_NOT_COORDINATOR)
        );
        ended.await.unwrap();
    }

    /// The Java consumer commits every assigned partition every 5 s, also when its position did
    /// not move.
    #[tokio::test]
    async fn given_a_commit_equal_to_the_logged_one_should_write_nothing_until_it_is_old() {
        let (log, _queue) = unserved(MAX_BATCH_BYTES);
        let logged = Body::Offset {
            group_id: "g".to_string(),
            topic: "orders".to_string(),
            partition: 0,
            committed: Some(committed(5, 1_000)),
        };
        *log.state.lock().await = applied(vec![logged]);
        let refresh = i64::try_from(UNCHANGED_REFRESH.as_millis()).unwrap();
        let commits = |entries: &[(i32, i64, i64)]| {
            entries
                .iter()
                .map(|&(partition, offset, at)| {
                    ("orders".to_string(), partition, committed(offset, at))
                })
                .collect::<Vec<_>>()
        };

        let (bodies, flight) = log
            .changed_commits("g", commits(&[(0, 5, 2_000), (0, 6, 2_000), (1, 5, 2_000)]))
            .await;
        assert_eq!(bodies.len(), 2, "the moved offset and the new partition");
        let (repeat, _) = log.changed_commits("g", commits(&[(0, 5, 2_000)])).await;
        assert_eq!(
            repeat.len(),
            1,
            "an offset in flight is written, though it equals the logged one"
        );
        drop(flight);

        let (unchanged, _) = log
            .changed_commits("g", commits(&[(0, 5, 1_000 + refresh - 1)]))
            .await;
        assert_eq!(unchanged, Vec::<Body>::new());
        let (refreshed, _) = log
            .changed_commits("g", commits(&[(0, 5, 1_000 + refresh)]))
            .await;
        assert_eq!(refreshed.len(), 1, "an hour later it is logged again");
    }

    /// `body` under the claim `claim`, as the log returns it at `offset`.
    fn logged(offset: u64, claim: u64, body: Body) -> LoggedRecord {
        let record = Record {
            claim,
            checkpoint: NO_CHECKPOINT,
            body,
        };
        LoggedRecord {
            offset,
            id: u128::from(offset),
            timestamp: 0,
            payload: record.encode().unwrap(),
        }
    }

    /// The one record of the partition is the claim of this gateway, and the reader read it.
    async fn claimed() -> Arc<PartitionLog> {
        let (log, _queue) = unserved(MAX_BATCH_BYTES);
        let claim = logged(0, 1, Body::Claim { node_id: 1 });
        assert_eq!(log.take_records(&[claim]).await, None);
        Arc::new(log)
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_read_since_the_request_when_confirming_should_not_ask_iggy_again() {
        let log = claimed().await;
        let asked = AtomicU64::new(0);
        let last_offset = |next: u64| {
            asked.fetch_add(1, Ordering::Relaxed);
            async move { Ok(next - 1) }
        };
        sleep(Duration::from_millis(1)).await;
        let since = Instant::now();
        let deadline = since + Duration::from_secs(3);
        sleep(Duration::from_millis(1)).await;

        for _ in 0..2 {
            let confirmed = log.confirm_by(since, deadline, &last_offset).await;
            assert_eq!(confirmed, Ok(()));
        }
        assert_eq!(
            asked.load(Ordering::Relaxed),
            1,
            "one answer covers every request before the question"
        );

        sleep(Duration::from_millis(1)).await;
        let confirmed = log.confirm_by(Instant::now(), deadline, &last_offset).await;
        assert_eq!(confirmed, Ok(()));
        assert_eq!(asked.load(Ordering::Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_reader_behind_iggy_when_confirming_should_wait_for_the_records_it_misses() {
        let log = claimed().await;
        let confirmed = confirm_up_to(&log, 1).await;
        assert!(!confirmed.is_finished(), "the state misses offset 1");

        let commit = Body::Offset {
            group_id: "g".to_string(),
            topic: "orders".to_string(),
            partition: 0,
            committed: Some(committed(9, 0)),
        };
        assert_eq!(log.take_records(&[logged(1, 1, commit)]).await, None);
        assert_eq!(confirmed.await.unwrap(), Ok(()));
        let state = log.state.lock().await;
        assert_eq!(state.offsets["g"].entries.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_claim_that_the_reader_missed_when_confirming_should_refuse() {
        let log = claimed().await;
        let confirmed = confirm_up_to(&log, 1).await;

        let claim = logged(1, 2, Body::Claim { node_id: 2 });
        assert_eq!(
            log.take_records(&[claim]).await,
            Some(Stop::Claimed { node_id: 2 })
        );
        sleep(Duration::from_millis(1)).await;
        assert!(!confirmed.is_finished(), "the claim confirms nothing");
        log.stop();
        assert_eq!(confirmed.await.unwrap(), Err(ERROR_NOT_COORDINATOR));
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_answer_from_iggy_when_confirming_should_refuse_by_the_deadline() {
        let log = claimed().await;
        sleep(Duration::from_millis(1)).await;
        let since = Instant::now();
        let deadline = since + Duration::from_secs(3);

        let failed = log.confirm_by(since, deadline, |_| async { Err(BridgeError::Timeout) });
        assert_eq!(failed.await, Err(ERROR_NOT_COORDINATOR));
        assert_eq!(Instant::now(), since);

        let silent = log.confirm_by(since, deadline, |_| std::future::pending());
        assert_eq!(silent.await, Err(ERROR_NOT_COORDINATOR));
        assert_eq!(Instant::now(), deadline);
    }

    /// A [`PartitionLog::confirm`] that waits, with an answer from Iggy that `last` is the offset of
    /// the last record.
    async fn confirm_up_to(
        log: &Arc<PartitionLog>,
        last: u64,
    ) -> tokio::task::JoinHandle<Result<(), i16>> {
        sleep(Duration::from_millis(1)).await;
        let log = Arc::clone(log);
        let since = Instant::now();
        let confirmed = tokio::spawn(async move {
            log.confirm_by(since, since + Duration::from_secs(3), |_| async move {
                Ok(last)
            })
            .await
        });
        sleep(Duration::from_millis(1)).await;
        confirmed
    }

    #[test]
    fn given_a_short_retention_should_log_an_equal_commit_again_well_inside_it() {
        assert_eq!(
            unchanged_refresh(Duration::from_hours(24 * 7)),
            UNCHANGED_REFRESH
        );
        assert_eq!(
            unchanged_refresh(Duration::from_mins(20)),
            Duration::from_mins(5),
            "a group that commits on never looks idle for a whole retention"
        );
    }

    /// Each chunk is built under the state's lock, which the reader and offset reads wait for, so
    /// many small offsets still go in chunks of a bounded count.
    #[test]
    fn given_many_small_offsets_should_cap_each_checkpoint_chunk_at_the_batch_records() {
        let bodies = (0..2_500)
            .map(|partition| Body::Offset {
                group_id: "g".to_string(),
                topic: "orders".to_string(),
                partition,
                committed: Some(committed(i64::from(partition), 0)),
            })
            .collect();
        let state = applied(bodies);
        let (log, _queue) = unserved(MAX_BATCH_BYTES);
        let units = state.checkpoint_units();
        let mut cursor = CheckpointCursor::default();
        let mut sizes = Vec::new();
        loop {
            let chunk = log
                .checkpoint_chunk(&state, &units, &mut cursor, NO_CHECKPOINT)
                .expect("the records encode");
            if chunk.is_empty() {
                break;
            }
            sizes.push(chunk.len());
        }
        assert_eq!(sizes, [MAX_BATCH_RECORDS, MAX_BATCH_RECORDS, 500]);
    }

    /// A load from the checkpoint's begin must rebuild what the owner holds, also when the chunks
    /// split a group's offsets.
    #[test]
    fn given_small_sends_should_split_a_checkpoint_into_chunks_that_rebuild_the_state() {
        let mut bodies = vec![Body::GroupOffsetsDeleted {
            group_id: "deleted".to_string(),
        }];
        for partition in 0..20 {
            bodies.push(Body::Offset {
                group_id: if partition % 2 == 0 {
                    "deleted"
                } else {
                    "kept"
                }
                .to_string(),
                topic: "orders".to_string(),
                partition,
                committed: Some(committed(i64::from(partition), 0)),
            });
        }
        let state = applied(bodies);
        let (log, _queue) = unserved(600);
        let units = state.checkpoint_units();
        let mut cursor = CheckpointCursor::default();
        let mut chunks = Vec::new();
        loop {
            let chunk = log
                .checkpoint_chunk(&state, &units, &mut cursor, NO_CHECKPOINT)
                .expect("the records encode");
            if chunk.is_empty() {
                break;
            }
            assert!(chunks.len() < 100, "every chunk makes progress");
            chunks.push(chunk);
        }
        assert!(chunks.len() > 2, "{} chunks", chunks.len());

        let rebuilt = applied(
            chunks
                .into_iter()
                .flatten()
                .map(|(_, payload)| Record::decode(&payload).expect("a record").body)
                .collect(),
        );
        assert_eq!(rebuilt.offsets, state.offsets);
    }
}
