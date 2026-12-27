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

//! Produce-side bridge calls.
//!
//! Separate from `fetch.rs` so the two never edit one file.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::join_all;
use iggy::prelude::{
    BatchProducer, IggyClient, IggyError, IggyMessage, MessageClient, Partitioning,
};
use iggy_common::{binary_operation_deadline, with_binary_deadline};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout, timeout_at};

use super::fetch::LazyClient;
use super::group_offsets::replayed;
use super::{
    IggyBridge, SDK_STOP_ROOM, SLOT_LIMIT, TopicTarget, in_slot, permit_by, resolve_blocker,
};
use crate::bridge::config::{IggyBridgeConfig, ProduceSessionLimits};
use crate::bridge::error::BridgeError;
use crate::observability::ProduceSessionCensus;

/// Frame bytes besides the messages: request header, batch header and ids.
const SEND_FRAME_ROOM: u64 = 4 * 1024;

/// Sessions that connect and sign in at once. A sign-in costs Iggy a password hash on a shard
/// thread, so a burst of new producers must not start them all together. The sign-in gate of the
/// gateway also spaces them, with its other sign-ins, so that at most 80 start in a second.
const SESSION_OPENS: usize = 4;

/// How often the free sessions past their idle limit close.
const SWEEP_EVERY: Duration = Duration::from_secs(30);

/// A full pool closes its least recently used free session to make room, once that session sat
/// unused this long. A producer that sends more often keeps its session, so more producers than
/// sessions do not mean a sign-in for each request.
const MAKE_ROOM_AFTER: Duration = Duration::from_secs(30);

/// Who sends a Produce request. Each producer gets an Iggy session of its own.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Producer {
    /// A producer id this gateway gave out, and the user who sends with it when SASL is on. One
    /// user's id never reaches another user's session.
    Id {
        /// The Kafka producer id.
        id: i64,
        /// The username of the connection, `None` without SASL.
        user: Option<String>,
    },
    /// The Kafka connection, for a producer without such an id.
    Connection(u64),
}

/// The messages of one partition, sent to Iggy in one request.
#[derive(Debug)]
pub struct PartitionBatch {
    /// Passes through unchanged: Kafka and Iggy both count partitions from 0.
    pub partition: u32,
    /// The id, epoch and first sequence of an idempotent Kafka producer.
    pub producer: Option<BatchProducer>,
    /// The messages, in the order of the Kafka records.
    pub messages: Vec<IggyMessage>,
}

/// One Iggy client. One request holds its turn at a time, so the sends on it reach Iggy in order.
struct ProduceSession {
    client: LazyClient,
    turn: Arc<Semaphore>,
}

impl ProduceSession {
    fn new() -> Self {
        Self {
            client: LazyClient::default(),
            turn: Arc::new(Semaphore::new(1)),
        }
    }
}

/// A producer's place in the pool: a session of its own, or the one that the producers past the
/// limit share.
///
/// Each request of the producer holds a clone, taken under the pool lock. A send that outlives a
/// request keeps it, and so does one in doubt, until its replay ends (see [`replayed`]). So a count
/// of 1 means that nothing of the producer runs. A send can then still land only when its replay
/// ended without a proof: a new Iggy session replaced the one that sent it, or Iggy refused it.
struct Seat {
    session: Arc<ProduceSession>,
    own: bool,
}

/// A producer's turn on its session. Dropping it frees the turn.
pub struct ProduceTurn {
    seat: Arc<Seat>,
    _permit: OwnedSemaphorePermit,
}

/// The Produce sessions, one per producer, so different producers send at once.
pub(super) struct ProducePool {
    seats: Mutex<Seats>,
    /// The session of every producer that found the pool full.
    overflow: Arc<ProduceSession>,
    limits: ProduceSessionLimits,
    /// [`SESSION_OPENS`] slots. See [`Self::opening`].
    opens: Arc<Semaphore>,
    /// Whether the log already says that the pool filled up.
    full_logged: AtomicBool,
    /// Sends whose outcome is unknown. See [`IggyBridge::sends_in_doubt`].
    in_doubt: AtomicU64,
}

/// Every producer's seat, and how many of them have a session of their own.
#[derive(Default)]
struct Seats {
    held: HashMap<Producer, Held>,
    own: usize,
}

/// A seat, and when a request last took it.
struct Held {
    seat: Arc<Seat>,
    used: Instant,
}

impl ProducePool {
    pub(super) fn new(limits: ProduceSessionLimits) -> Self {
        Self {
            seats: Mutex::default(),
            overflow: Arc::new(ProduceSession::new()),
            limits,
            opens: Arc::new(Semaphore::new(SESSION_OPENS)),
            full_logged: AtomicBool::new(false),
            in_doubt: AtomicU64::new(0),
        }
    }

    /// How the producers sit in the pool now.
    fn census(&self) -> ProduceSessionCensus {
        let seats = self.seats.lock().unwrap_or_else(PoisonError::into_inner);
        ProduceSessionCensus {
            own: seats.own,
            limit: self.limits.max,
            shared: seats.held.len() - seats.own,
        }
    }

    /// Closes idle sessions every [`SWEEP_EVERY`], until the pool is dropped.
    pub(super) fn sweep_in_background(self: &Arc<Self>) {
        let pool = Arc::downgrade(self);
        drop(tokio::spawn(async move {
            let mut tick = interval(SWEEP_EVERY);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                let _: Instant = tick.tick().await;
                let Some(pool) = pool.upgrade() else {
                    return;
                };
                pool.sweep();
            }
        }));
    }

    /// The seat of `producer`.
    ///
    /// A producer without a session of its own gets one while the pool has room. A full pool
    /// first closes its least recently used free session, if that one sat unused for
    /// [`MAKE_ROOM_AFTER`]. Failing that, the producer shares the overflow session, and asks again
    /// at each request that finds none of its earlier ones running and none of its sends in doubt.
    fn take(&self, producer: Producer) -> Arc<Seat> {
        let now = Instant::now();
        let mut guard = self.seats.lock().unwrap_or_else(PoisonError::into_inner);
        let seats = &mut *guard;
        if let Some(held) = seats.held.get_mut(&producer) {
            held.used = now;
            // Something of the producer still runs on the shared session, or can still land from
            // there. A send on another session could land ahead of it.
            if held.seat.own || !held.is_free() {
                return Arc::clone(&held.seat);
            }
        }
        let mut closed = seats.take_idle(now, self.limits.idle);
        if seats.own >= self.limits.max {
            let unused = self.limits.idle.min(MAKE_ROOM_AFTER);
            closed.extend(seats.take_least_used(now, unused));
        }
        let seat = if seats.own < self.limits.max {
            seats.own += 1;
            Seat {
                session: Arc::new(ProduceSession::new()),
                own: true,
            }
        } else {
            // Once, not per request. 0 sessions is the operator's choice, so it says nothing.
            if self.limits.max != 0 && !self.full_logged.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    sessions = self.limits.max,
                    "every Produce session is taken, so more producers share one Iggy client: \
                     raise IGGY_KAFKA_PRODUCE_SESSIONS to give each its own"
                );
            }
            Seat {
                session: Arc::clone(&self.overflow),
                own: false,
            }
        };
        let seat = Arc::new(seat);
        let held = Held {
            seat: Arc::clone(&seat),
            used: now,
        };
        let _: Option<Held> = seats.held.insert(producer, held);
        drop(guard);
        closed.into_iter().for_each(retire);
        seat
    }

    /// The client of `session`, connected and signed in at its first send.
    async fn client_of(
        &self,
        session: &Arc<ProduceSession>,
        config: &IggyBridgeConfig,
    ) -> Result<Arc<IggyClient>, BridgeError> {
        if let Some(client) = session.client.held().await {
            return Ok(client);
        }
        let (session, config) = (Arc::clone(session), config.clone());
        let open = async move { session.client.connected(&config).await };
        // `None` if the open's task died. Whether it signed in is then unknown.
        self.opening(open)
            .await
            .unwrap_or(Err(BridgeError::Timeout))
    }

    /// Runs `open` in one of the [`SESSION_OPENS`] slots, in a task of its own, and waits for it.
    ///
    /// A caller that gives up while it waits for a slot started nothing. One that gives up later
    /// leaves the open to end, for the producer's next request: a sign-in cut short leaves Iggy a
    /// session that nobody signs out, at a rate no slot counts.
    async fn opening<T: Send + 'static>(
        &self,
        open: impl Future<Output = T> + Send + 'static,
    ) -> Option<T> {
        // Never closed, so this waits and does not fail.
        let slot = Arc::clone(&self.opens).acquire_owned().await;
        let (sender, receiver) = oneshot::channel();
        drop(tokio::spawn(async move {
            // The caller may have stopped waiting.
            let _: Option<()> = sender.send(open.await).ok();
            drop(slot);
        }));
        receiver.await.ok()
    }

    /// Closes the free sessions unused for the idle limit.
    fn sweep(&self) {
        let closed = self
            .seats
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take_idle(Instant::now(), self.limits.idle);
        closed.into_iter().for_each(retire);
    }

    /// Forgets the seat of `producer`, and closes its session once no send runs on it.
    fn forget(&self, producer: &Producer) {
        let mut seats = self.seats.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(held) = seats.held.remove(producer) else {
            return;
        };
        if held.seat.own {
            seats.own -= 1;
            drop(seats);
            retire(Arc::clone(&held.seat.session));
        }
    }

    /// Signs out and shuts down every session's client that connected, all at once. Returns the
    /// first error. A client that fails to shut down stops none of the others.
    pub(super) async fn close(&self) -> Result<(), BridgeError> {
        let seats = std::mem::take(&mut *self.seats.lock().unwrap_or_else(PoisonError::into_inner));
        let sessions: Vec<&Arc<ProduceSession>> = seats
            .held
            .values()
            .filter(|held| held.seat.own)
            .map(|held| &held.seat.session)
            .chain([&self.overflow])
            .collect();
        join_all(sessions.iter().map(|session| session.client.close()))
            .await
            .into_iter()
            .fold(Ok(()), Result::and)
    }
}

impl Seats {
    /// Takes out the free seats on the shared session, and the free ones unused for `idle`.
    /// Returns the sessions to close.
    fn take_idle(&mut self, now: Instant, idle: Duration) -> Vec<Arc<ProduceSession>> {
        // A free seat on the shared session holds nothing: its producer gets a new one.
        let closed: Vec<Arc<ProduceSession>> = self
            .held
            .extract_if(|_, held| {
                held.is_free() && (!held.seat.own || now.duration_since(held.used) >= idle)
            })
            .filter(|(_, held)| held.seat.own)
            .map(|(_, held)| Arc::clone(&held.seat.session))
            .collect();
        self.own -= closed.len();
        closed
    }

    /// Takes out the least recently used free session, if it sat unused for `unused`.
    fn take_least_used(&mut self, now: Instant, unused: Duration) -> Option<Arc<ProduceSession>> {
        let producer = self
            .held
            .iter()
            .filter(|(_, held)| held.seat.own && held.is_free())
            .filter(|(_, held)| now.duration_since(held.used) >= unused)
            .min_by_key(|(_, held)| held.used)
            .map(|(producer, _)| producer.clone())?;
        let held = self.held.remove(&producer)?;
        self.own -= 1;
        Some(Arc::clone(&held.seat.session))
    }
}

impl Held {
    /// None of the producer's requests runs, no send that outlived one, and no send is in doubt.
    fn is_free(&self) -> bool {
        Arc::strong_count(&self.seat) == 1
    }
}

/// Keeps `seat` in a task of its own until `settled` ends.
///
/// The SDK holds back the producer's later batches while a send of the partition is in doubt, but
/// only on the client that sent it. On another client they could land ahead of it, and Iggy could
/// refuse them, because it does not know the producer yet.
fn keep_until(seat: Arc<Seat>, settled: impl Future<Output = ()> + Send + 'static) {
    drop(tokio::spawn(async move {
        settled.await;
        drop(seat);
    }));
}

/// Closes a session the pool forgot, in a task of its own, once no send runs on it.
fn retire(session: Arc<ProduceSession>) {
    // No runtime means the process is going down, and its sockets with it.
    let Ok(runtime) = Handle::try_current() else {
        return;
    };
    drop(runtime.spawn(async move {
        // A send that outlived its request still holds the turn. It ends first.
        let _turn = session.turn.acquire().await;
        if let Err(error) = session.client.close().await {
            tracing::debug!(%error, "failed to close a Produce session");
        }
    }));
}

impl IggyBridge {
    /// Largest partition, in message bytes, that one Iggy send carries.
    #[must_use]
    pub const fn max_send_bytes(&self) -> u64 {
        self.config.max_message_size.saturating_sub(SEND_FRAME_ROOM)
    }

    /// Whether a batch of an idempotent Kafka producer carries its producer to Iggy. See
    /// [`IggyBridgeConfig::idempotent_producers`](crate::bridge::IggyBridgeConfig::idempotent_producers).
    #[must_use]
    pub const fn writes_producers(&self) -> bool {
        self.config.idempotent_producers
    }

    /// The turn of `producer` on its session. `None` if it does not free by `deadline`: an
    /// earlier request of the producer, or a send that outlived one, still holds it.
    ///
    /// Take it before anything the request must not hold while it waits here.
    pub async fn produce_turn(&self, producer: Producer, deadline: Instant) -> Option<ProduceTurn> {
        let seat = self.produce_pool.take(producer);
        let permit = permit_by(&seat.session.turn, deadline).await?;
        Some(ProduceTurn {
            seat,
            _permit: permit,
        })
    }

    /// Closes the Produce session that `connection` keyed, once no send runs on it. Call when the
    /// Kafka connection ends.
    pub fn end_connection(&self, connection: u64) {
        self.produce_pool.forget(&Producer::Connection(connection));
    }

    /// How the producers sit on the Produce sessions now.
    #[must_use]
    pub fn produce_sessions(&self) -> ProduceSessionCensus {
        self.produce_pool.census()
    }

    /// Sends since the bridge connected whose outcome is unknown: the send went out, and its
    /// answer did not come back by the deadline, also when the connection broke. The client got
    /// `REQUEST_TIMED_OUT`, and the records may have landed. A send that never went out does not
    /// count. A send that outlives its request counts once it ends.
    #[must_use]
    pub fn sends_in_doubt(&self) -> u64 {
        self.produce_pool.in_doubt.load(Ordering::Relaxed)
    }

    /// Appends `batch` to its partition of `target` on the session of `send_turn`, and returns
    /// the base offset. Hands `send_turn` and `held` back with it.
    ///
    /// With a producer, the batch carries the Kafka producer's id, epoch and first sequence, and
    /// the partition writes it once. A resend of a batch it holds answers the first offset.
    ///
    /// The server rejects a partition the topic lacks, so no round trip checks first.
    ///
    /// `Ok(None)`: committed, but the server named no offset (a duplicate request, or a journal
    /// entry that is gone). Do not retry it.
    ///
    /// The SDK stops the send by `deadline`, so no attempt of it starts after the request
    /// answered, and a client retry is the only copy of a send that never went out.
    ///
    /// A send still running at `deadline` keeps `send_turn` and `held`, and hands back `None` for
    /// them. So the producer's later requests answer 7 meanwhile and cannot overtake it, and what
    /// `held` reserves for the messages stays reserved. Other producers send on.
    ///
    /// Such a send drops the messages and `held` when it ends, at `SLOT_LIMIT` at the latest. Cut
    /// off there, it keeps `send_turn` until its connection is closed.
    ///
    /// The gateway replays a send in doubt until Iggy proves how it ended. Until then, the producer
    /// keeps its session, so its later batches wait behind that send. The replay also ends when it
    /// can prove nothing any more: once a new Iggy session replaced the one that sent it
    /// (`OperationNotRetained`), or once Iggy refuses it, for good or because the producer's batch
    /// before it is missing. The producer is then free, and the send can still land.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Timeout`] if `deadline` passes. The send may have landed.
    /// [`BridgeError::Iggy`] if the session cannot connect or lost its connection before the send,
    /// if the stream, topic or partition is missing, or if the send is too large. Also when the SDK
    /// stopped the send at `deadline`: `OperationUncertain` if it went out, so it may have landed,
    /// `LaneBlocked` if it waited behind an earlier send in doubt, and else its refusal.
    pub async fn send_records<K: Send + 'static>(
        &self,
        send_turn: ProduceTurn,
        held: K,
        target: &TopicTarget,
        batch: PartitionBatch,
        deadline: Instant,
    ) -> (Result<Option<u64>, BridgeError>, Option<(ProduceTurn, K)>) {
        let PartitionBatch {
            partition,
            producer,
            mut messages,
        } = batch;
        let producer_seat = Arc::clone(&send_turn.seat);
        let connect = self
            .produce_pool
            .client_of(&producer_seat.session, &self.config);
        let client = match timeout_at(deadline, connect).await {
            Ok(Ok(client)) => client,
            Ok(Err(error)) => return (Err(error), Some((send_turn, held))),
            Err(_elapsed) => return (Err(BridgeError::Timeout), Some((send_turn, held))),
        };
        // Decoding can run past the deadline. A send must not start late.
        if Instant::now() >= deadline {
            return (Err(BridgeError::Timeout), Some((send_turn, held)));
        }
        let (stream_id, topic_id) = (target.stream_id.clone(), target.topic_id.clone());
        // With less than the room left, the SDK keeps the whole deadline, and the send answers 7.
        // Never past the SDK's own limit, which `SLOT_LIMIT` counts on.
        let sdk_deadline = deadline
            .checked_sub(SDK_STOP_ROOM)
            .filter(|stop| *stop > Instant::now())
            .unwrap_or(deadline)
            .min(binary_operation_deadline());
        let pool = Arc::clone(&self.produce_pool);
        let send = async move {
            // Owns the messages, so a send cut off at the limit drops them.
            let send = {
                let client = Arc::clone(&client);
                async move {
                    let partitioning = Partitioning::partition_id(partition);
                    loop {
                        let sent = match producer {
                            Some(producer) => {
                                client
                                    .send_producer_messages(
                                        &stream_id,
                                        &topic_id,
                                        partition,
                                        producer,
                                        &mut messages,
                                    )
                                    .await
                            }
                            None => {
                                client
                                    .send_messages(
                                        &stream_id,
                                        &topic_id,
                                        &partitioning,
                                        &mut messages,
                                    )
                                    .await
                            }
                        };
                        let Err(IggyError::LaneBlocked(operation)) = sent else {
                            return sent;
                        };
                        match resolve_blocker(&client, operation, sdk_deadline.into_std()).await {
                            // The earlier send stays in doubt. This one never went out.
                            Err(IggyError::OperationUncertain(_)) => return sent,
                            settled => settled?,
                        }
                    }
                }
            };
            let send = with_binary_deadline(sdk_deadline, send);
            let (response, kept) =
                within_slot_limit(&producer_seat.session, &client, held, send).await;
            // Not in the caller: with less than `SDK_STOP_ROOM` left, it can give up before the SDK
            // tells whether the send went out.
            if in_doubt(&response, Instant::now() >= deadline) {
                let _: u64 = pool.in_doubt.fetch_add(1, Ordering::Relaxed);
            }
            // Before the turn frees, so the producer never looks idle in between.
            if let Err(BridgeError::Iggy(IggyError::OperationUncertain(operation))) = response {
                keep_until(producer_seat, async move {
                    let settled = replayed(&client, operation).await;
                    tracing::debug!(operation, ?settled, "settled a send that ended in doubt");
                });
            }
            (response, kept)
        };
        // The SDK cannot cancel a send. One that outlives this call keeps the turn in its task,
        // so the next one waits for it here instead of queueing its batch inside the SDK.
        let Some(((response, kept), turn)) = in_slot(send_turn, deadline, send).await else {
            return (Err(BridgeError::Timeout), None);
        };
        let base_offset = response.map(|response| {
            response
                .confirmations
                .iter()
                .find(|confirmation| confirmation.partition_id == partition)
                .map(|confirmation| confirmation.base_offset)
        });
        (base_offset, kept.map(|kept| (turn, kept)))
    }
}

/// Runs `send` for at most [`SLOT_LIMIT`], and hands `kept` back when it ends by then.
///
/// A send cut off there drops `kept` with the messages it gave up. The SDK goes on writing that
/// send, so its connection closes before this returns, and so before the turn frees: a later
/// send, on a new connection, cannot land ahead of it.
async fn within_slot_limit<T, K>(
    session: &ProduceSession,
    client: &IggyClient,
    kept: K,
    send: impl Future<Output = Result<T, IggyError>>,
) -> (Result<T, BridgeError>, Option<K>) {
    match timeout(SLOT_LIMIT, send).await {
        Ok(result) => (result.map_err(BridgeError::Iggy), Some(kept)),
        Err(_elapsed) => {
            // Not across the close: that waits for the SDK's write, which a server that stopped
            // reading can hold up without end.
            drop(kept);
            session.client.retire(client).await;
            (Err(BridgeError::Timeout), None)
        }
    }
}

/// Whether the records of a send that ended with `response` can be in Iggy although its client got
/// an error: it landed `late`, after its caller gave up, or its answer was lost. The SDK ends a
/// send without an answer as `OperationUncertain`, also when its connection broke, and
/// [`within_slot_limit`] ends one that it cut off as `Timeout`. With any other error, Iggy refused
/// the send, or it never went out.
const fn in_doubt<T>(response: &Result<T, BridgeError>, late: bool) -> bool {
    match response {
        Ok(_) => late,
        Err(error) => matches!(
            error,
            BridgeError::Timeout | BridgeError::Iggy(IggyError::OperationUncertain(_))
        ),
    }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use std::str::FromStr;
    use std::sync::Weak;

    use iggy::prelude::{IggyClientBuilder, SystemClient};

    use super::*;
    use crate::protocol::api::ERROR_NOT_LEADER_OR_FOLLOWER;

    const WAIT: Duration = Duration::from_millis(20);
    const IDLE: Duration = Duration::from_secs(60);

    fn pool_of(max: usize) -> ProducePool {
        ProducePool::new(ProduceSessionLimits { max, idle: IDLE })
    }

    const fn id(id: i64) -> Producer {
        Producer::Id { id, user: None }
    }

    /// A client that never dialed and holds no credentials, so each call fails at once.
    fn unconnected() -> Arc<IggyClient> {
        let client = IggyClientBuilder::new()
            .with_tcp()
            .with_server_address("127.0.0.1:1".to_string())
            .build()
            .expect("building a client dials nothing");
        Arc::new(client)
    }

    /// Gives `session` a client, and returns it to check on later.
    async fn with_client(session: &ProduceSession) -> Arc<IggyClient> {
        let client = unconnected();
        session.client.hold(Arc::clone(&client)).await;
        client
    }

    /// A call on a client that never dialed fails as not connected, until its shutdown.
    async fn is_shut_down(client: &IggyClient) -> bool {
        matches!(client.ping().await, Err(IggyError::ClientShutdown))
    }

    /// Waits for the task that closes a session the pool forgot. Time is paused in these tests.
    async fn closed(session: &Weak<ProduceSession>) {
        let gone = async {
            while session.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        timeout(Duration::from_secs(1), gone)
            .await
            .expect("a forgotten session closes");
    }

    fn shares(pool: &ProducePool, seat: &Seat) -> bool {
        Arc::ptr_eq(&seat.session, &pool.overflow)
    }

    #[tokio::test]
    async fn given_a_send_past_its_deadline_when_the_next_one_waits_should_not_start_it() {
        let turn = Arc::new(Semaphore::new(1));
        let (release, released) = oneshot::channel::<()>();
        let stuck = async move {
            let _ = released.await;
        };
        let sent = in_slot(
            Arc::clone(&turn).acquire_owned().await.unwrap(),
            Instant::now() + WAIT,
            stuck,
        )
        .await;
        assert!(sent.is_none(), "the send keeps the turn");
        assert!(
            permit_by(&turn, Instant::now() + WAIT).await.is_none(),
            "so the next one never reaches the SDK"
        );

        release.send(()).unwrap();
        assert!(
            permit_by(&turn, Instant::now() + WAIT * 10).await.is_some(),
            "the turn frees when the stuck send ends"
        );
    }

    #[tokio::test]
    async fn given_a_passed_deadline_when_sending_should_not_start_the_send() {
        let bridge = IggyBridge::offline();
        let target = bridge.topic_target("orders").expect("a valid topic");
        with_client(&bridge.produce_pool.take(id(1)).session).await;

        let (sent, held) = bridge
            .send_records(
                bridge
                    .produce_turn(id(1), Instant::now() + WAIT)
                    .await
                    .expect("a free turn"),
                7,
                &target,
                PartitionBatch {
                    partition: 0,
                    producer: None,
                    messages: Vec::new(),
                },
                Instant::now(),
            )
            .await;
        assert!(
            matches!(sent, Err(BridgeError::Timeout)),
            "a send that started would fail as not connected"
        );
        assert!(
            matches!(held, Some((_, 7))),
            "nothing runs, so nothing is kept"
        );
        assert_eq!(
            bridge.sends_in_doubt(),
            0,
            "a send that never left is not in doubt"
        );
    }

    /// The SDK refuses a send while it has no connection, before the send leaves.
    #[tokio::test]
    async fn given_a_send_without_a_connection_should_answer_6_and_not_count_it_in_doubt() {
        let bridge = IggyBridge::offline();
        with_client(&bridge.produce_pool.take(id(1)).session).await;
        let target = bridge.topic_target("orders").expect("a valid topic");
        let deadline = Instant::now() + Duration::from_secs(5);
        let batch = PartitionBatch {
            partition: 0,
            producer: None,
            messages: vec![IggyMessage::from_str("v").expect("a message")],
        };

        let (sent, _) = bridge
            .send_records(
                bridge
                    .produce_turn(id(1), deadline)
                    .await
                    .expect("a free turn"),
                7,
                &target,
                batch,
                deadline,
            )
            .await;
        let error = sent.expect_err("the client never dialed");
        assert!(
            matches!(error, BridgeError::Iggy(IggyError::Disconnected)),
            "{error}"
        );
        assert_eq!(error.to_produce_error_code(), ERROR_NOT_LEADER_OR_FOLLOWER);
        assert_eq!(bridge.sends_in_doubt(), 0);
    }

    /// A caller that gave up does not know whether its send went out. Only the end of the send
    /// tells.
    #[test]
    fn given_a_send_that_ends_should_count_it_in_doubt_only_if_it_can_have_landed() {
        assert!(in_doubt(&Ok(7_u64), true), "its client got an error");
        assert!(!in_doubt(&Ok(7_u64), false), "its client got the offset");
        for late in [false, true] {
            for without_answer in [
                BridgeError::Timeout,
                BridgeError::Iggy(IggyError::OperationUncertain(1)),
            ] {
                let sent = Err::<u64, _>(without_answer);
                assert!(in_doubt(&sent, late), "it can land: {sent:?}");
            }
            for never_sent in [
                IggyError::Disconnected,
                IggyError::NotConnected,
                IggyError::LaneBlocked(1),
            ] {
                let sent = Err::<u64, _>(BridgeError::Iggy(never_sent));
                assert!(!in_doubt(&sent, late), "it cannot land: {sent:?}");
            }
        }
    }

    #[tokio::test]
    async fn given_a_full_pool_when_taking_a_census_should_count_own_and_shared_producers() {
        let pool = pool_of(1);
        let _own = pool.take(id(1));
        let _shared = (pool.take(id(2)), pool.take(id(3)));

        let census = pool.census();
        assert_eq!(
            (census.own, census.limit, census.shared),
            (1, 1, 2),
            "{census:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_send_past_the_slot_limit_when_cut_off_should_close_its_connection_first() {
        let session = ProduceSession::new();
        let client = with_client(&session).await;
        let stuck = std::future::pending::<Result<u64, IggyError>>();

        assert!(
            matches!(
                within_slot_limit(&session, &client, 7, stuck).await,
                (Err(BridgeError::Timeout), None)
            ),
            "what it kept for its messages goes with them"
        );
        assert!(
            is_shut_down(&client).await,
            "the SDK's write cannot land after a later send"
        );
        assert!(
            session.client.held().await.is_none(),
            "the next send connects a new client"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_open_its_caller_gave_up_on_when_it_can_go_on_should_run_to_its_end() {
        let pool = pool_of(4);
        let (release, released) = oneshot::channel::<()>();
        let ended = Arc::new(AtomicBool::new(false));
        let open = {
            let ended = Arc::clone(&ended);
            async move {
                let _ = released.await;
                ended.store(true, Ordering::SeqCst);
            }
        };

        assert!(timeout(WAIT, pool.opening(open)).await.is_err());
        release.send(()).unwrap();
        tokio::time::sleep(WAIT).await;
        assert!(
            ended.load(Ordering::SeqCst),
            "cut short, a sign-in leaves Iggy a session that nobody signs out"
        );
    }

    #[tokio::test]
    async fn given_one_producer_when_taken_twice_should_get_one_session() {
        let pool = pool_of(4);
        let first = pool.take(id(7));

        assert!(Arc::ptr_eq(&first.session, &pool.take(id(7)).session));
        assert!(
            !Arc::ptr_eq(&first.session, &pool.take(Producer::Connection(7)).session),
            "an id and a connection number never share a session"
        );
        let other_user = Producer::Id {
            id: 7,
            user: Some("eve".to_string()),
        };
        assert!(
            !Arc::ptr_eq(&first.session, &pool.take(other_user).session),
            "one user's id never reaches the session of another"
        );
    }

    #[tokio::test]
    async fn given_a_stuck_send_when_another_producer_sends_should_not_wait_for_it() {
        let pool = pool_of(4);
        let (stuck, other) = (pool.take(id(1)), pool.take(id(2)));
        let _sending = Arc::clone(&stuck.session.turn)
            .acquire_owned()
            .await
            .unwrap();

        assert!(
            permit_by(&stuck.session.turn, Instant::now() + WAIT)
                .await
                .is_none()
        );
        assert!(
            permit_by(&other.session.turn, Instant::now() + WAIT)
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn given_a_full_pool_when_more_producers_come_should_share_the_overflow_session() {
        let pool = pool_of(1);
        let own = Arc::downgrade(&pool.take(id(1)).session);

        assert!(shares(&pool, &pool.take(id(2))));
        assert!(shares(&pool, &pool.take(id(3))));
        assert!(
            own.upgrade()
                .is_some_and(|own| Arc::ptr_eq(&own, &pool.take(id(1)).session)),
            "a session in use stays, so no producer signs in again for each request"
        );
    }

    #[tokio::test]
    async fn given_a_limit_of_no_sessions_when_producers_come_should_share_one_client() {
        let pool = pool_of(0);

        assert!(shares(&pool, &pool.take(id(1))));
        assert!(shares(&pool, &pool.take(Producer::Connection(2))));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_full_pool_when_a_new_producer_comes_should_close_only_a_stale_session() {
        let pool = pool_of(2);
        let stale = Arc::downgrade(&pool.take(id(1)).session);
        tokio::time::advance(MAKE_ROOM_AFTER / 2).await;
        let recent = Arc::downgrade(&pool.take(id(2)).session);
        assert!(
            shares(&pool, &pool.take(id(3))),
            "both sessions were used a moment ago"
        );

        tokio::time::advance(MAKE_ROOM_AFTER / 2).await;
        assert!(
            !shares(&pool, &pool.take(id(3))),
            "the least recently used one made room"
        );
        closed(&stale).await;
        assert!(recent.upgrade().is_some());
    }

    #[tokio::test]
    async fn given_a_producer_on_the_overflow_session_when_room_comes_should_move_once_none_of_its_requests_runs()
     {
        let pool = pool_of(1);
        drop(pool.take(Producer::Connection(1)));
        let running = pool.take(id(2));
        assert!(shares(&pool, &running));
        pool.forget(&Producer::Connection(1));

        assert!(
            shares(&pool, &pool.take(id(2))),
            "its earlier request still runs there, and must not be overtaken"
        );
        drop(running);
        assert!(!shares(&pool, &pool.take(id(2))));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_send_in_doubt_when_its_seat_is_free_otherwise_should_keep_the_producer_there()
    {
        let pool = pool_of(1);
        drop(pool.take(Producer::Connection(1)));
        let (prove, proved) = oneshot::channel::<()>();
        keep_until(pool.take(id(2)), async move {
            let _ = proved.await;
        });
        pool.forget(&Producer::Connection(1));

        tokio::time::advance(IDLE).await;
        pool.sweep();
        assert!(
            shares(&pool, &pool.take(id(2))),
            "a batch on another session could land ahead of the send in doubt"
        );

        prove.send(()).unwrap();
        tokio::time::sleep(WAIT).await;
        assert!(!shares(&pool, &pool.take(id(2))));
    }

    #[tokio::test]
    async fn given_room_in_the_pool_when_a_new_producer_comes_should_not_join_a_busy_overflow_session()
     {
        let pool = pool_of(1);
        drop(pool.take(Producer::Connection(1)));
        let _running = pool.take(id(2));
        pool.forget(&Producer::Connection(1));

        assert!(!shares(&pool, &pool.take(id(3))));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_session_idle_past_the_limit_when_swept_should_close_its_client() {
        let pool = pool_of(4);
        let seat = pool.take(Producer::Connection(1));
        let client = with_client(&seat.session).await;
        let idle = Arc::downgrade(&seat.session);
        drop(seat);

        tokio::time::advance(IDLE / 2).await;
        pool.sweep();
        assert!(idle.upgrade().is_some(), "not idle long enough yet");

        tokio::time::advance(IDLE / 2).await;
        pool.sweep();
        closed(&idle).await;
        assert!(is_shut_down(&client).await);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_session_idle_past_the_limit_when_a_new_producer_comes_should_close_it() {
        let pool = pool_of(4);
        let idle = Arc::downgrade(&pool.take(id(1)).session);
        tokio::time::advance(IDLE).await;

        drop(pool.take(id(2)));
        closed(&idle).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_send_in_flight_when_its_session_is_idle_should_keep_it() {
        let pool = pool_of(1);
        let seat = pool.take(id(1));
        tokio::time::advance(IDLE).await;

        pool.sweep();
        assert!(
            shares(&pool, &pool.take(id(2))),
            "a full pool does not close it to make room either"
        );
        assert!(
            Arc::ptr_eq(&seat.session, &pool.take(id(1)).session),
            "the producer's next send queues behind this one, not on a new session"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_connection_that_ends_when_forgotten_should_close_its_session_after_its_send() {
        let pool = pool_of(4);
        let seat = pool.take(Producer::Connection(1));
        let client = with_client(&seat.session).await;
        let sending = Arc::clone(&seat.session.turn)
            .acquire_owned()
            .await
            .unwrap();
        let ended = Arc::downgrade(&seat.session);
        drop(seat);

        pool.forget(&Producer::Connection(1));
        tokio::time::sleep(WAIT).await;
        assert!(ended.upgrade().is_some(), "its send still runs");
        assert!(!is_shut_down(&client).await);

        drop(sending);
        closed(&ended).await;
        assert!(is_shut_down(&client).await);
    }

    #[tokio::test]
    async fn given_open_sessions_when_the_pool_closes_should_shut_every_client_down() {
        let pool = pool_of(1);
        let own = with_client(&pool.take(id(1)).session).await;
        let shared = with_client(&pool.take(id(2)).session).await;

        pool.close()
            .await
            .expect("clients that never dialed close cleanly");
        assert!(is_shut_down(&own).await);
        assert!(is_shut_down(&shared).await, "the overflow session too");
    }
}
