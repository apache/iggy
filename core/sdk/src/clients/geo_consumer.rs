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

use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::consumer::{IggyConsumer, IggyConsumerState, ReceivedMessage};
use crate::clients::consumer_builder::IggyConsumerBuilder;
use crate::clients::reader::{PartitionReaderState, ReadError};
use crate::session_owner::SessionOwner;
use futures::future::{BoxFuture, Shared};
use futures::stream::FuturesUnordered;
use futures::task::{ArcWake, AtomicWaker, waker};
use futures::{FutureExt, Stream, StreamExt};
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    Checkpoint, ConsumerGroupClientState, IdKind, Identifier, IggyError, IggyMessage,
    IggyTimestamp, NamedPageQuery, PageQuery, PollingStrategy, StreamClient, StreamDetails,
    TopicClient, TopicType,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::future::poll_fn;
use std::mem;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::time::{Instant, Sleep, sleep_until};
use tracing::{debug, error, info, warn};

type WaitLogEntry = (u64, PartitionReaderState, Arc<LogWake>);
type WaitLogs = Arc<Mutex<Vec<WaitLogEntry>>>;

/// How often the consumer lists the streams for shadow topics unless its builder sets another
/// interval.
pub(crate) const DEFAULT_DISCOVERY_INTERVAL: Duration = Duration::from_secs(5);

/// A shadow stream is named `__shadow_{origin}_{stream}`. Its name is the only link that a
/// client sees from a shadow stream to the stream it shadows.
const SHADOW_STREAM_PREFIX: &str = "__shadow_";

/// A shadow that keeps refusing is tried again after at most `2^4` discovery intervals.
const MAX_REFUSAL_BACKOFF_STEPS: u32 = 4;

/// The topics of a geo topic that an [`IggyGeoConsumer`] reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GeoSources {
    /// The topic in this cluster and each of its shadow topics.
    #[default]
    Both,
    /// Only the topic in this cluster: the messages written in this datacenter.
    LocalOnly,
    /// Only the shadow topics: the messages written in the other datacenters.
    ShadowsOnly,
}

impl GeoSources {
    const fn reads_local(self) -> bool {
        matches!(self, Self::Both | Self::LocalOnly)
    }

    const fn reads_shadows(self) -> bool {
        matches!(self, Self::Both | Self::ShadowsOnly)
    }
}

/// Where a message of an [`IggyGeoConsumer`] was written: the topic in this cluster, or the
/// shadow topic that serves the log of another datacenter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GeoOrigin {
    /// `None` for the topic in this cluster.
    name: Option<Arc<str>>,
}

impl GeoOrigin {
    pub(crate) const fn local() -> Self {
        Self { name: None }
    }

    pub(crate) fn shadow(origin: &str) -> Self {
        Self {
            name: Some(Arc::from(origin)),
        }
    }

    /// The origin of the datacenter that wrote the message: the `shadow_origin` of its shadow
    /// stream. `None` for the topic in this cluster, because a client cannot read the origin of
    /// the cluster it is connected to.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Whether the message comes from the topic in this cluster.
    #[must_use]
    pub const fn is_local(&self) -> bool {
        self.name.is_none()
    }

    /// Whether the message comes from a shadow topic.
    #[must_use]
    pub const fn is_shadow(&self) -> bool {
        self.name.is_some()
    }
}

impl Display for GeoOrigin {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.name().unwrap_or("local"))
    }
}

/// A message handed over by an [`IggyGeoConsumer`]: the fields of a [`ReceivedMessage`] and the
/// origin of the message.
#[derive(Debug)]
pub struct GeoReceivedMessage {
    /// The message itself, with its payload already decrypted when the client uses an encryptor.
    pub message: IggyMessage,
    /// The offset of the newest message in the partition at the time it was polled.
    pub current_offset: u64,
    /// The partition this message was read from, in the topic of its origin.
    pub partition_id: u32,
    /// Where the message was written. Offsets and order hold within one origin and partition.
    pub origin: GeoOrigin,
    checkpoint: Checkpoint,
}

impl GeoReceivedMessage {
    fn new(received: ReceivedMessage, origin: GeoOrigin) -> Self {
        let checkpoint = received.checkpoint();
        Self {
            message: received.message,
            current_offset: received.current_offset,
            partition_id: received.partition_id,
            origin,
            checkpoint,
        }
    }

    /// The position after this message, to commit it and every earlier message of its partition
    /// in its log with [`IggyGeoConsumer::commit`].
    #[must_use]
    pub const fn checkpoint(&self) -> Checkpoint {
        self.checkpoint
    }
}

/// An error of one topic of an [`IggyGeoConsumer`], or of its search for shadow topics. The
/// consumer stays usable after it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct GeoReadError {
    /// The origin of the topic of the error. `None` for an error of the consumer itself, such
    /// as a listing of the streams that failed.
    pub origin: Option<GeoOrigin>,
    /// The stream of the topic: the stream of the consumer or a shadow stream. `None` when
    /// `origin` is `None`.
    pub stream: Option<String>,
    /// The error, with its partition in the topic of `origin`.
    pub error: ReadError,
}

impl GeoReadError {
    fn of_log(log: &Log, error: ReadError) -> Self {
        Self {
            origin: Some(log.origin.clone()),
            stream: Some(log.stream.clone()),
            error,
        }
    }

    const fn of_consumer(error: IggyError) -> Self {
        Self {
            origin: None,
            stream: None,
            error: ReadError::new(None, error),
        }
    }
}

impl Display for GeoReadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match (&self.origin, &self.stream) {
            (Some(origin), Some(stream)) => {
                write!(f, "stream {stream} of origin {origin}: {}", self.error)
            }
            _ => Display::fmt(&self.error, f),
        }
    }
}

impl Error for GeoReadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.error)
    }
}

impl From<GeoReadError> for IggyError {
    fn from(error: GeoReadError) -> Self {
        error.error.error
    }
}

/// Reads a geo topic and its shadow topics as one stream of messages, through one consumer
/// group name.
///
/// A geo topic exists in each datacenter under the same stream and topic name. In this cluster,
/// the messages written in another datacenter are in a read-only shadow topic of the same name,
/// in the shadow stream of that datacenter. This consumer reads the topic in this cluster and
/// each shadow of it through an [`IggyConsumer`] of the same group name, which joins a group of
/// that name on each topic. Build one with
/// [`IggyConsumerBuilder::with_shadows`](crate::prelude::IggyConsumerBuilder::with_shadows).
///
/// - Each topic is a separate log, with its own group, offsets and partition assignment. Each
///   log commits as the commit policy says, and [`commit`](Self::commit) stores a checkpoint in
///   the log that yielded it.
/// - Each message names its log in [`GeoReceivedMessage::origin`]. Order holds within one origin
///   and partition only. Shadow topics serve their messages seconds after the topic in their
///   own datacenter does.
/// - The consumer takes turns between the logs that have messages, so no log holds back the
///   others. Each shadow topic is read from the moment its consumer joins its group, and
///   [`init`](Self::init) waits for no join. The joins share the requests of the client, so a
///   slow join can delay the other joins, but not the logs that already joined.
/// - Every [`discovery_interval`](crate::prelude::IggyGeoConsumerBuilder::discovery_interval),
///   while the application reads, it lists the streams: it starts reading each new shadow
///   topic, and stops reading each one that is gone, such as the shadow of a retired origin.
///   The list holds only the streams that the user may read. The geo consumers of one client
///   share a listing that is younger than half their interval.
/// - An error of one log comes as a [`GeoReadError`] with its origin, and the other logs read
///   on. A shadow topic that the consumer cannot open is reported once and tried again later,
///   and so is a failed shutdown of the consumer of a shadow topic that is gone.
///
/// Call [`Self::init`] before reading and [`Self::shutdown`] before dropping the consumer. A
/// call of either that the caller drops part way keeps its work in the consumer, and the next
/// call goes on from there.
///
/// [`read`](Self::read) waits for the next message and can be cancelled. The consumer is also
/// a [`Stream`].
///
/// ```rust,no_run
/// use iggy::prelude::*;
///
/// # async fn handle(message: &IggyMessage) -> Result<(), IggyError> { Ok(()) }
/// # async fn example() -> Result<(), IggyError> {
/// let client = IggyClient::from_connection_string("iggy://iggy:iggy@localhost:8090")?;
/// client.connect().await?;
/// let mut consumer = client
///     .consumer_group("billing", "orders", "payments")?
///     .with_shadows()
///     .build();
/// consumer.init().await?;
/// let mut outcome = Ok(());
/// while let Some(received) = consumer.read().await {
///     let received = match received {
///         Ok(received) => received,
///         Err(error) => {
///             eprintln!("Failed to read a message: {error}");
///             continue;
///         }
///     };
///     if handle(&received.message).await.is_err() {
///         break;
///     }
///     if let Err(error) = consumer.commit(received.checkpoint()).await {
///         outcome = Err(error);
///         break;
///     }
/// }
/// consumer.shutdown().await?;
/// outcome
/// # }
/// ```
pub struct IggyGeoConsumer {
    name: String,
    stream: Identifier,
    topic: Identifier,
    sources: GeoSources,
    discovery_interval: Duration,
    /// Whether the reads of the logs commit, so only a waiting poll may start them.
    commits_on_read: bool,
    /// Whether a log waits for messages since the last [`Self::pause_logs`], with
    /// `commits_on_read`.
    demanded: Arc<AtomicBool>,
    /// Shared per-log wait handles so language bindings can end `OnRead` demand on timeout
    /// without locking the geo consumer while a seek runs.
    wait_logs: WaitLogs,
    catalog: Arc<dyn LogCatalog>,
    phase: Phase,
    /// The names that the shadow streams and topics derive from, known after `init` and
    /// looked up again by each search.
    names: Option<Arc<TopicNames>>,
    logs: Vec<Log>,
    /// The logs to poll, in turn order. The waker of each log adds it.
    ready: Arc<ReadyLogs>,
    next_key: u64,
    /// The key of the log that yielded the last message.
    last_yielded: Option<(u64, Checkpoint)>,
    search: Option<BoxFuture<'static, Result<Listing, IggyError>>>,
    next_search: Option<Pin<Box<Sleep>>>,
    /// The consumers of shadow topics that are joining their groups.
    joins: FuturesUnordered<BoxFuture<'static, Join>>,
    /// The shadow streams of `joins`, by id, because a peer can rename a stream.
    joining: BTreeSet<u32>,
    /// Shadow streams that refused to open, by id.
    refused: HashMap<u32, Refused>,
    /// The shadow streams that the last successful search listed, by id. A join, a refusal
    /// and an open log count only for the stream that it lists under the same id, name and
    /// origin: a peer can rename its stream, and another origin can take a free id.
    listed: BTreeMap<u32, ShadowStream>,
    /// The errors of logs whose consumer reported its stream or topic missing, by the key of
    /// the log. A check after the next search drops each one that is gone, and reports the
    /// others.
    missing: HashMap<u64, GeoReadError>,
    /// The checks of the shadow topics read now. Each search starts one for each, because a
    /// consumer that owns no partition never reads and so never finds its topic gone.
    checks: FuturesUnordered<BoxFuture<'static, Checked>>,
    /// The logs of `checks`, by key.
    checking: BTreeSet<u64>,
    listing_failed: bool,
    errors: VecDeque<GeoReadError>,
    /// The shutdowns of the consumers of shadows that are gone.
    closing: FuturesUnordered<BoxFuture<'static, Closed>>,
    /// The shadow streams of `closing`, by id. None is joined again before its old consumer
    /// has left its group, because that leave would end the new membership too.
    removing: BTreeSet<u32>,
    uninitialized_poll_warned: bool,
}

impl IggyGeoConsumer {
    pub(crate) fn new(
        name: String,
        stream: Identifier,
        topic: Identifier,
        sources: GeoSources,
        discovery_interval: Duration,
        commits_on_read: bool,
        catalog: Arc<dyn LogCatalog>,
    ) -> Self {
        Self {
            name,
            stream,
            topic,
            sources,
            discovery_interval,
            commits_on_read,
            demanded: Arc::new(AtomicBool::new(false)),
            wait_logs: Arc::new(Mutex::new(Vec::new())),
            catalog,
            phase: Phase::New,
            names: None,
            logs: Vec::new(),
            ready: Arc::default(),
            next_key: 0,
            last_yielded: None,
            search: None,
            next_search: None,
            joins: FuturesUnordered::new(),
            joining: BTreeSet::new(),
            refused: HashMap::new(),
            listed: BTreeMap::new(),
            missing: HashMap::new(),
            checks: FuturesUnordered::new(),
            checking: BTreeSet::new(),
            listing_failed: false,
            errors: VecDeque::new(),
            closing: FuturesUnordered::new(),
            removing: BTreeSet::new(),
            uninitialized_poll_warned: false,
        }
    }

    /// Returns the name of the consumer group.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the identifier of the stream of the topic in this cluster.
    pub const fn stream(&self) -> &Identifier {
        &self.stream
    }

    /// Returns the identifier of the topic in this cluster.
    pub const fn topic(&self) -> &Identifier {
        &self.topic
    }

    /// Initializes the consumer and makes it ready to poll messages. Calling it again on an
    /// initialized consumer does nothing.
    ///
    /// It checks that the transport can join a consumer group. When it reads the topic in this
    /// cluster, it looks up the stream and the topic as [`IggyConsumer::init`] does, checks that
    /// the topic is a geo topic in a stream that is not a shadow stream, and only then joins its
    /// group. It lists the streams and starts a consumer for each shadow topic. It does not
    /// wait for those to join their groups: each shadow topic is read from the moment its
    /// consumer joins. A shadow topic that fails to open does not fail the call: its error
    /// comes from the stream as a [`GeoReadError`], and the consumer tries it again later.
    ///
    /// A call that the caller drops part way keeps what it did in the consumer, and the next
    /// call goes on from there, with the same consumer of the topic in this cluster.
    ///
    /// # Errors
    ///
    /// - [`IggyError::InvalidConfiguration`] for a consumer that is not a consumer group, for a
    ///   discovery interval too long to schedule, and once [`shutdown()`](Self::shutdown) has
    ///   started.
    /// - The refusals of the configuration of [`IggyConsumer::init`], before anything is sent,
    ///   for each value of [`GeoSources`].
    /// - [`IggyError::FeatureUnavailable`] on HTTP, which cannot join a consumer group.
    /// - When it reads the topic in this cluster: [`IggyError::InvalidConfiguration`] for a
    ///   topic that is not a geo topic and for a shadow stream, and the errors of
    ///   [`IggyConsumer::init`].
    /// - The errors of a lookup of the stream or the topic, when the builder named either by
    ///   its numeric id: the consumer needs their names to find the shadow topics.
    pub async fn init(&mut self) -> Result<(), IggyError> {
        self.init_until_listing().await?;
        if matches!(self.phase, Phase::Listing) {
            poll_fn(|cx| self.poll_first_search(cx)).await;
            self.phase = Phase::Ready;
            info!(
                "Geo consumer: {} has been initialized. It reads {} topics, and {} more are joining.",
                self.name,
                self.logs.len(),
                self.joining.len()
            );
        }
        Ok(())
    }

    /// Initializes as [`Self::init`] does, but starts shadow discovery on the first read.
    /// A caller that has to hand the consumer to another task can then cancel the handoff
    /// and shut down without joining or leaving any shadow group.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::init`].
    pub async fn init_with_deferred_discovery(&mut self) -> Result<(), IggyError> {
        self.init_until_listing().await?;
        self.phase = Phase::Ready;
        Ok(())
    }

    async fn init_until_listing(&mut self) -> Result<(), IggyError> {
        loop {
            match &mut self.phase {
                Phase::Listing | Phase::Ready => return Ok(()),
                Phase::Closing(_) | Phase::Closed => return Err(IggyError::InvalidConfiguration),
                Phase::New => {
                    self.validate()?;
                    info!(
                        "Initializing geo consumer: {} for stream: {}, topic: {}, sources: {:?}...",
                        self.name, self.stream, self.topic, self.sources
                    );
                    self.phase =
                        Phase::Starting(start(Arc::clone(&self.catalog), self.sources).boxed());
                }
                Phase::Starting(starting) => {
                    let started = starting.await;
                    self.phase = Phase::New;
                    self.adopt(started?);
                }
            }
        }
    }

    /// The checks that need no I/O.
    fn validate(&self) -> Result<(), IggyError> {
        let longest_delay = self
            .discovery_interval
            .saturating_mul(1 << MAX_REFUSAL_BACKOFF_STEPS);
        if Instant::now().checked_add(longest_delay).is_none() {
            error!(
                "Geo consumer: {} has the discovery interval: {:?}, too long to schedule.",
                self.name, self.discovery_interval
            );
            return Err(IggyError::InvalidConfiguration);
        }
        self.catalog.validate()
    }

    /// Takes the consumer of the topic in this cluster and the names that `start` found, and
    /// starts the first search for shadow topics.
    fn adopt(&mut self, started: Started) {
        let names = Arc::new(started.names);
        if let Some(local) = started.local {
            self.add_log(GeoOrigin::local(), names.stream.clone(), None, local);
        }
        if self.sources.reads_shadows() {
            self.search = Some(self.start_search());
        }
        self.names = Some(names);
        self.phase = Phase::Listing;
    }

    /// Ends once the first search has listed the streams, with the joins that end at once
    /// applied. It waits for no join.
    fn poll_first_search(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_search(cx);
        if self.search.is_some() {
            return Poll::Pending;
        }
        self.poll_joins(cx);
        Poll::Ready(())
    }

    /// Stores the offset of a checkpoint that this consumer yielded, in the log that yielded
    /// it, as [`IggyConsumer::commit`] does. The future does not borrow the consumer, so a
    /// commit can run while the consumer reads on.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] for a checkpoint that no log of this consumer yielded,
    /// also one of a shadow topic that is gone. Otherwise the errors of
    /// [`IggyConsumer::commit`].
    pub fn commit(
        &self,
        checkpoint: Checkpoint,
    ) -> impl Future<Output = Result<(), IggyError>> + Send + use<> {
        let committer = self.log_of(checkpoint).map(|log| log.consumer.committer());
        async move { committer?.commit(checkpoint).await }
    }

    /// Counts a checkpoint that this consumer yielded, in the log that yielded it, as
    /// [`IggyConsumer::mark`] does.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] for a checkpoint that no log of this consumer yielded.
    /// Otherwise the errors of [`IggyConsumer::mark`].
    pub fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.log_of(checkpoint)?.consumer.mark(checkpoint)
    }

    /// Sets the next read position of `partition` in the log of `origin`, as
    /// [`IggyConsumer::seek`] does. Take `origin` from the [`GeoReadError`] that stopped the
    /// partition.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] before [`init()`](Self::init) and after
    /// [`shutdown()`](Self::shutdown), and [`IggyError::InvalidCommand`] when the consumer reads
    /// no log of `origin`. Otherwise the errors of [`IggyConsumer::seek`].
    pub async fn seek(
        &mut self,
        origin: &GeoOrigin,
        partition: u32,
        start: PollingStrategy,
    ) -> Result<(), IggyError> {
        if !matches!(self.phase, Phase::Ready) {
            return Err(IggyError::InvalidConfiguration);
        }
        let log = self
            .logs
            .iter_mut()
            .find(|log| log.origin == *origin)
            .ok_or(IggyError::InvalidCommand)?;
        log.consumer.seek(partition, start).await
    }

    /// Shuts down the consumer of each log, as [`IggyConsumer::shutdown`] does: each one stores
    /// what its commit policy says and leaves its group. Await it before dropping the consumer.
    /// The consumers of shadow topics that are still joining or still shutting down, and that
    /// of the topic in this cluster when [`init()`](Self::init) stopped part way, finish too.
    /// The consumers that joined shut down at once, without waiting for them.
    ///
    /// A call that the caller drops part way keeps the rest of the work in the consumer: the
    /// next call finishes it and returns its result, and a call after that returns `Ok`.
    ///
    /// # Errors
    ///
    /// The first error of [`IggyConsumer::shutdown`], that of the topic in this cluster first.
    /// Every log shuts down whatever the others return.
    pub async fn shutdown(&mut self) -> Result<(), IggyError> {
        loop {
            match &mut self.phase {
                Phase::Closed => return Ok(()),
                Phase::Closing(closing) => {
                    let result = closing.await;
                    self.phase = Phase::Closed;
                    info!("Geo consumer: {} has been shut down.", self.name);
                    return result;
                }
                Phase::New | Phase::Starting(_) | Phase::Listing | Phase::Ready => {
                    info!("Shutting down geo consumer: {}...", self.name);
                    self.phase = Phase::Closing(self.take_for_shutdown());
                }
            }
        }
    }

    /// Moves every consumer, and every one still opening or closing, into the work of a
    /// shutdown, which owns them so that a dropped `shutdown()` call loses none.
    fn take_for_shutdown(&mut self) -> BoxFuture<'static, Result<(), IggyError>> {
        let starting = match std::mem::replace(&mut self.phase, Phase::Closed) {
            Phase::Starting(starting) => Some(starting),
            Phase::New | Phase::Listing | Phase::Ready | Phase::Closing(_) | Phase::Closed => None,
        };
        // Searches and checks only list and look up, so they hold no consumer.
        self.search = None;
        self.next_search = None;
        self.checks = FuturesUnordered::new();
        self.checking.clear();
        self.last_yielded = None;
        self.joining.clear();
        self.removing.clear();
        self.wait_logs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        close(
            self.name.clone(),
            starting,
            std::mem::take(&mut self.joins),
            std::mem::take(&mut self.closing),
            std::mem::take(&mut self.logs),
        )
        .boxed()
    }

    fn log_of(&self, checkpoint: Checkpoint) -> Result<&Log, IggyError> {
        let reader = checkpoint.stamp().map(|stamp| stamp.reader);
        self.logs
            .iter()
            .find(|log| Some(log.reader) == reader)
            .ok_or(IggyError::InvalidCommand)
    }

    /// Adds a log, ready for its first poll.
    fn add_log(
        &mut self,
        origin: GeoOrigin,
        stream: String,
        shadow: Option<OpenShadow>,
        consumer: Box<dyn LogConsumer>,
    ) {
        let key = self.next_key;
        self.next_key += 1;
        let wake = Arc::new(LogWake {
            key,
            queued: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            ready: Arc::clone(&self.ready),
        });
        wake.enqueue();
        if let Some(state) = consumer.reader_state() {
            self.wait_logs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((key, state, Arc::clone(&wake)));
        }
        self.logs.push(Log {
            key,
            origin,
            stream,
            shadow,
            reader: consumer.reader_id(),
            waker: waker(Arc::clone(&wake)),
            wake,
            consumer,
        });
    }

    /// Under `CommitAfter::Processing`, the message that the consumer yielded last counts once
    /// the consumer is polled again, also when its log does not get the first turn.
    fn count_uncounted(&mut self) {
        if let Some((key, _)) = self.last_yielded.take()
            && let Some(log) = self.logs.iter_mut().find(|log| log.key == key)
        {
            log.consumer.count_uncounted();
        }
    }

    fn remove_log(&mut self, index: usize) -> Log {
        let log = self.logs.remove(index);
        if self.last_yielded.is_some_and(|(key, _)| key == log.key) {
            self.last_yielded = None;
        }
        let _: Option<GeoReadError> = self.missing.remove(&log.key);
        self.wait_logs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(key, ..)| *key != log.key);
        log
    }

    /// Applies each shutdown of the consumer of a gone shadow that ended, and reports a failed
    /// one: its offsets may not have been stored, and its group may still hold the member.
    fn poll_closing(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(closed)) = self.closing.poll_next_unpin(cx) {
            if let Some(id) = closed.shadow_id {
                let _: bool = self.removing.remove(&id);
            }
            if let Err(error) = closed.result {
                warn!(
                    "Geo consumer: {} failed to shut down the consumer of the gone shadow stream: {} of origin: {}. {error}",
                    self.name, closed.stream, closed.origin
                );
                self.errors.push_back(GeoReadError {
                    origin: Some(closed.origin),
                    stream: Some(closed.stream),
                    error: ReadError::new(None, error),
                });
            }
        }
    }

    /// Starts the search for shadow topics when it is due, and applies its result when it
    /// ends. At most one search runs at a time.
    fn poll_search(&mut self, cx: &mut Context<'_>) {
        if !self.sources.reads_shadows() {
            return;
        }
        if self.search.is_none() {
            let due = self
                .next_search
                .as_mut()
                .is_none_or(|next| next.as_mut().poll(cx).is_ready());
            if !due {
                return;
            }
            self.search = Some(self.start_search());
        }
        let Some(search) = self.search.as_mut() else {
            return;
        };
        let Poll::Ready(found) = search.poll_unpin(cx) else {
            return;
        };
        self.search = None;
        self.apply_search(found);
        if let Some(next) = self.next_search.as_mut()
            && next.as_mut().poll(cx).is_ready()
        {
            cx.waker().wake_by_ref();
        }
    }

    fn start_search(&self) -> BoxFuture<'static, Result<Listing, IggyError>> {
        search(Arc::clone(&self.catalog)).boxed()
    }

    fn apply_search(&mut self, found: Result<Listing, IggyError>) {
        let now = Instant::now();
        match found {
            Err(error) => {
                if !self.listing_failed {
                    warn!(
                        "Geo consumer: {} cannot list the streams to find the shadow topics. {error}",
                        self.name
                    );
                    self.errors.push_back(GeoReadError::of_consumer(error));
                }
                self.listing_failed = true;
            }
            Ok(listing) => {
                self.listing_failed = false;
                let names = self.refresh_names(listing.names);
                self.listed = listing
                    .shadows
                    .into_iter()
                    .map(|shadow| (shadow.id, shadow))
                    .collect();
                let listed = &self.listed;
                self.refused.retain(|id, refused| {
                    listed.get(id).is_some_and(|shadow| refused.is_of(shadow))
                });
                // Also the logs that a join opened while the search ran.
                while let Some(index) = self.logs.iter().position(|log| {
                    log.shadow
                        .as_ref()
                        .is_some_and(|open| self.listed.get(&open.stream.id) != Some(&open.stream))
                }) {
                    self.drop_shadow(index);
                }
                for log in &self.logs {
                    let Some(shadow) = &log.shadow else {
                        continue;
                    };
                    if self.checking.insert(log.key) {
                        self.checks.push(
                            check(
                                Arc::clone(&self.catalog),
                                log.key,
                                shadow.clone(),
                                names.topic.clone(),
                                self.missing.contains_key(&log.key),
                            )
                            .boxed(),
                        );
                    }
                }
                let new: Vec<ShadowStream> = self
                    .listed
                    .values()
                    .filter(|shadow| self.may_join(shadow.id, now))
                    .cloned()
                    .collect();
                for shadow in new {
                    let _: bool = self.joining.insert(shadow.id);
                    self.joins
                        .push(join(Arc::clone(&self.catalog), shadow, names.topic.clone()).boxed());
                }
            }
        }
        let next = deadline(now, self.discovery_interval);
        match self.next_search.as_mut() {
            Some(sleep) => sleep.as_mut().reset(next),
            None => self.next_search = Some(Box::pin(sleep_until(next))),
        }
    }

    /// Whether a search may start the join of the listed shadow stream `id` at `now`: no log
    /// reads it, no join or shutdown of it runs, and no refusal of it waits for its retry.
    fn may_join(&self, id: u32, now: Instant) -> bool {
        !self.joining.contains(&id)
            && !self.removing.contains(&id)
            && self
                .refused
                .get(&id)
                .is_none_or(|refused| refused.retry_at <= now)
            && self
                .logs
                .iter()
                .all(|log| log.shadow.as_ref().is_none_or(|open| open.stream.id != id))
    }

    /// Keeps the names that a search found, which change when the builder named the stream or
    /// the topic by its numeric id and it was renamed. A shadow stream can hold the topic under
    /// both names, so each consumer of the old name stops, and a later search opens the new one.
    fn refresh_names(&mut self, names: TopicNames) -> Arc<TopicNames> {
        if let Some(current) = &self.names
            && **current == names
        {
            return Arc::clone(current);
        }
        info!(
            "Geo consumer: {} finds the stream: {} and the topic: {} under new names.",
            self.name, names.stream, names.topic
        );
        for log in self.logs.iter_mut().filter(|log| log.origin.is_local()) {
            log.stream.clone_from(&names.stream);
        }
        while let Some(index) = self.logs.iter().position(|log| log.shadow.is_some()) {
            self.drop_shadow(index);
        }
        let names = Arc::new(names);
        self.names = Some(Arc::clone(&names));
        names
    }

    /// Applies each join that ended, so a shadow topic is read as soon as its consumer joins.
    fn poll_joins(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(join)) = self.joins.poll_next_unpin(cx) {
            let Join {
                shadow,
                topic_name,
                joined,
            } = join;
            let _: bool = self.joining.remove(&shadow.id);
            // A search during the join can have found the stream or the topic under a new name,
            // also one that only the peer gave its stream.
            let current = self.names.as_ref().is_some_and(|names| {
                names.topic == topic_name && self.listed.get(&shadow.id) == Some(&shadow)
            });
            match joined {
                Joined::Opened(_, consumer) if !current => self.close_shadow(shadow, consumer),
                Joined::Refused(_) if !current => {}
                Joined::Opened(topic, consumer) => {
                    let _: Option<Refused> = self.refused.remove(&shadow.id);
                    info!(
                        "Geo consumer: {} reads the shadow stream: {} of origin: {}.",
                        self.name, shadow.name, shadow.origin
                    );
                    self.add_log(
                        GeoOrigin::shadow(&shadow.origin),
                        shadow.name.clone(),
                        Some(OpenShadow {
                            stream: shadow,
                            topic,
                        }),
                        consumer,
                    );
                }
                Joined::Refused(error) => self.refuse(shadow, error),
                Joined::Absent => {}
            }
        }
    }

    /// Applies each check that ended: drops the shadow when it no longer holds its topic, and
    /// reports the error of its consumer that waited for the check when it does.
    fn poll_checks(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(checked)) = self.checks.poll_next_unpin(cx) {
            let _: bool = self.checking.remove(&checked.key);
            let Some(index) = self.logs.iter().position(|log| log.key == checked.key) else {
                continue;
            };
            if !checked.holds_topic {
                self.drop_shadow(index);
            } else if checked.reports
                && let Some(error) = self.missing.remove(&checked.key)
            {
                self.errors.push_back(error);
            }
        }
    }

    /// Reports the first refusal of `shadow`, and tries it again after a backoff that grows
    /// with each refusal.
    fn refuse(&mut self, shadow: ShadowStream, error: IggyError) {
        let now = Instant::now();
        let fresh = || Refused {
            name: shadow.name.clone(),
            origin: shadow.origin.clone(),
            attempts: 0,
            retry_at: now,
        };
        let refused = self.refused.entry(shadow.id).or_insert_with(fresh);
        // Another stream took the id, so its refusals start over.
        if !refused.is_of(&shadow) {
            *refused = fresh();
        }
        if refused.attempts == 0 {
            warn!(
                "Geo consumer: {} cannot read the shadow stream: {} of origin: {}. {error}",
                self.name, shadow.name, shadow.origin
            );
            self.errors.push_back(GeoReadError {
                origin: Some(GeoOrigin::shadow(&shadow.origin)),
                stream: Some(shadow.name),
                error: ReadError::new(None, error),
            });
        }
        refused.attempts = refused.attempts.saturating_add(1);
        let backoff = 1 << (refused.attempts - 1).min(MAX_REFUSAL_BACKOFF_STEPS);
        refused.retry_at = deadline(now, self.discovery_interval.saturating_mul(backoff));
    }

    /// Stops reading the shadow log at `index`, whose stream or topic is gone or replaced.
    fn drop_shadow(&mut self, index: usize) {
        let log = self.remove_log(index);
        info!(
            "Geo consumer: {} stops reading the shadow stream: {} of origin: {}, which no longer holds the topic.",
            self.name, log.stream, log.origin
        );
        if let Some(shadow) = log.shadow {
            self.close_shadow(shadow.stream, log.consumer);
        }
    }

    fn close_shadow(&mut self, shadow: ShadowStream, consumer: Box<dyn LogConsumer>) {
        let _: bool = self.removing.insert(shadow.id);
        self.closing.push(
            shut_down(
                GeoOrigin::shadow(&shadow.origin),
                shadow.name,
                Some(shadow.id),
                consumer,
            )
            .boxed(),
        );
    }

    /// Polls the logs that woke, in turn order, and returns the first message or error. A log
    /// that yields goes to the end of the turn order.
    fn poll_logs<T>(
        &mut self,
        cx: &Context<'_>,
        poll: impl Fn(&mut dyn LogConsumer, &GeoOrigin, &mut Context<'_>) -> LogPoll<T>,
    ) -> Poll<Option<Result<T, GeoReadError>>> {
        self.ready.task.register(cx.waker());
        let mut retried = Vec::new();
        let mut deferred = Vec::new();
        let mut resumed = false;
        let polled = loop {
            let Some(key) = self.ready.pop() else {
                if resumed || !self.resume_paused() {
                    break Poll::Pending;
                }
                resumed = true;
                continue;
            };
            // The logs keep the order of their increasing keys.
            let Ok(index) = self.logs.binary_search_by_key(&key, |log| log.key) else {
                continue;
            };
            let log = &mut self.logs[index];
            log.wake.queued.store(false, Ordering::SeqCst);
            log.wake.paused.store(false, Ordering::SeqCst);
            let mut log_cx = Context::from_waker(&log.waker);
            match poll(log.consumer.as_mut(), &log.origin, &mut log_cx) {
                Poll::Pending => {
                    if self.commits_on_read {
                        self.demanded.store(true, Ordering::SeqCst);
                    }
                }
                Poll::Ready(Some(Ok((item, checkpoint)))) => {
                    if let Some(checkpoint) = checkpoint {
                        log.wake.enqueue();
                        self.last_yielded = Some((key, checkpoint));
                    } else {
                        // A probe leaves the next turn with the same log.
                        log.wake.enqueue_first();
                    }
                    break Poll::Ready(Some(Ok(item)));
                }
                Poll::Ready(Some(Err(error))) => {
                    let error = GeoReadError::of_log(log, error);
                    // A node that did not apply a new shadow yet answers not found too, so a
                    // check after the next search decides whether the shadow is gone. The log
                    // is polled once more at once, and then left for the next poll, so it
                    // cannot hold the task.
                    if log.origin.is_shadow() && names_missing_log(&error.error.error) {
                        debug!(
                            "Geo consumer: {} checks the shadow stream: {} after its next search. {error}",
                            self.name, log.stream
                        );
                        let _: Option<GeoReadError> = self.missing.insert(key, error);
                        if retried.contains(&key) {
                            deferred.push(key);
                        } else {
                            retried.push(key);
                            log.wake.enqueue_first();
                        }
                        continue;
                    }
                    log.wake.enqueue();
                    break Poll::Ready(Some(Err(error)));
                }
                Poll::Ready(None) => {
                    let ended = self.remove_log(index);
                    debug!(
                        "Geo consumer: {} stops reading the stream: {}, whose consumer ended.",
                        self.name, ended.stream
                    );
                }
            }
        };
        if !deferred.is_empty() {
            for log in self.logs.iter().filter(|log| deferred.contains(&log.key)) {
                log.wake.enqueue();
            }
            cx.waker().wake_by_ref();
        }
        polled
    }

    /// Queues the paused logs that did not wake since. Whether it queued any.
    fn resume_paused(&self) -> bool {
        let mut resumed = false;
        for key in self.ready.take_paused() {
            if let Ok(index) = self.logs.binary_search_by_key(&key, |log| log.key) {
                let wake = &self.logs[index].wake;
                if wake.paused.swap(false, Ordering::SeqCst) {
                    wake.enqueue();
                    resumed = true;
                }
            }
        }
        resumed
    }

    fn poll_item<T>(
        &mut self,
        cx: &mut Context<'_>,
        poll: impl Fn(&mut dyn LogConsumer, &GeoOrigin, &mut Context<'_>) -> LogPoll<T>,
    ) -> Poll<Option<Result<T, GeoReadError>>> {
        self.poll_search(cx);
        self.poll_joins(cx);
        self.poll_checks(cx);
        self.poll_closing(cx);
        if let Some(error) = self.errors.pop_front() {
            return Poll::Ready(Some(Err(error)));
        }
        self.poll_logs(cx, poll)
    }

    /// Waits for a message without handing it over. Call end_wait if the wait is cancelled.
    #[doc(hidden)]
    pub async fn has_next_message(&mut self) -> Option<Result<(), GeoReadError>> {
        if !matches!(self.phase, Phase::Ready) {
            return None;
        }
        let result = poll_fn(|cx| {
            self.poll_item(cx, |consumer, _, log_cx| {
                consumer.poll_available(log_cx).map_ok(|()| ((), None))
            })
        })
        .await;
        self.pause_logs();
        result
    }

    /// Counts a message only if it is still the last item handed out.
    #[doc(hidden)]
    pub fn finish_message(&mut self, checkpoint: Checkpoint) {
        if self
            .last_yielded
            .is_some_and(|(_, pending)| pending == checkpoint)
        {
            self.count_uncounted();
        }
    }

    /// Queues each log whose reads commit and wait for a poll, because the next poll has to ask
    /// for them again. Only clears demand so idle logs keep their parked committing reads across
    /// ready items from a busy log.
    fn pause_logs(&self) {
        if !self.demanded.swap(false, Ordering::SeqCst) {
            return;
        }
        // Queued at once, every idle log would ask for messages again after each message of a
        // busy one.
        for log in &self.logs {
            if log.consumer.pause_demand() {
                log.wake.pause();
            }
        }
    }

    /// For the language bindings: returns a lock-free handle that ends `OnRead` demand on
    /// timeout without acquiring exclusive access to the geo consumer.
    #[doc(hidden)]
    #[must_use]
    pub fn wait_handle(&self) -> GeoWaitHandle {
        GeoWaitHandle {
            demanded: Arc::clone(&self.demanded),
            logs: Arc::clone(&self.wait_logs),
            ready: Arc::clone(&self.ready),
        }
    }

    /// The next message or error, as [`StreamExt::next`] gives it. With
    /// `CommitPolicy::OnRead`, a read that the caller drops before it yields, such as the loser
    /// of a `select!`, stops the logs from reading on: a read then would commit messages that
    /// nobody waits for, and a rebalance could move them beyond a rewind.
    pub const fn read(&mut self) -> GeoRead<'_> {
        GeoRead {
            consumer: self,
            yielded: false,
        }
    }

    /// For the language bindings: the caller stopped waiting without a result. With
    /// `CommitPolicy::OnRead`, no log starts another read until the next poll and any parked
    /// committing reads are cancelled.
    #[doc(hidden)]
    pub fn end_wait(&self) {
        if self.demanded.swap(false, Ordering::SeqCst) {
            for log in &self.logs {
                if log.consumer.end_wait() {
                    log.wake.pause();
                }
            }
        }
        // Another waiter can have polled since.
        self.ready.task.wake();
    }
}

/// Lock-free handle for language bindings to end `OnRead` demand on an [`IggyGeoConsumer`]
/// without waiting behind an in-flight `seek`.
#[doc(hidden)]
#[derive(Clone)]
pub struct GeoWaitHandle {
    demanded: Arc<AtomicBool>,
    logs: WaitLogs,
    ready: Arc<ReadyLogs>,
}

impl GeoWaitHandle {
    /// Stops `OnRead` demand on every open log and wakes the geo consumer task.
    pub fn end_wait(&self) {
        if self.demanded.swap(false, Ordering::SeqCst) {
            let logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
            for (_, state, wake) in logs.iter() {
                if state.end_wait() {
                    wake.pause();
                }
            }
        }
        self.ready.task.wake();
    }
}

/// Yields the messages of every log, one at a time, taking turns between the logs.
///
/// Errors of the search for shadow topics come first. See [`IggyGeoConsumer`].
impl Stream for IggyGeoConsumer {
    type Item = Result<GeoReceivedMessage, GeoReadError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let consumer = self.get_mut();
        match consumer.phase {
            Phase::Ready => {}
            Phase::Closing(_) | Phase::Closed => return Poll::Ready(None),
            Phase::New | Phase::Starting(_) | Phase::Listing => {
                // A loop that continues on errors would otherwise spin without a trace.
                if !consumer.uninitialized_poll_warned {
                    consumer.uninitialized_poll_warned = true;
                    warn!(
                        "Geo consumer: {} was polled before init(). Every poll fails until init() runs.",
                        consumer.name
                    );
                }
                return Poll::Ready(Some(Err(GeoReadError::of_consumer(
                    IggyError::InvalidConfiguration,
                ))));
            }
        }
        consumer.count_uncounted();
        let item = consumer.poll_item(cx, |log, origin, log_cx| {
            log.poll_next_unpin(log_cx).map_ok(|received| {
                let checkpoint = received.checkpoint();
                (
                    GeoReceivedMessage::new(received, origin.clone()),
                    Some(checkpoint),
                )
            })
        });
        if item.is_ready() {
            consumer.pause_logs();
        }
        item
    }
}

/// The future of [`IggyGeoConsumer::read`].
#[must_use = "futures do nothing unless polled"]
pub struct GeoRead<'a> {
    consumer: &'a mut IggyGeoConsumer,
    yielded: bool,
}

impl Future for GeoRead<'_> {
    type Output = Option<Result<GeoReceivedMessage, GeoReadError>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let read = self.get_mut();
        let polled = read.consumer.poll_next_unpin(cx);
        read.yielded |= polled.is_ready();
        polled
    }
}

impl Drop for GeoRead<'_> {
    fn drop(&mut self) {
        if !self.yielded {
            self.consumer.end_wait();
        }
    }
}

type LogPoll<T> = Poll<Option<Result<(T, Option<Checkpoint>), ReadError>>>;

/// One topic that the geo consumer reads, through its own consumer.
struct Log {
    /// Names the log in the turn order.
    key: u64,
    origin: GeoOrigin,
    /// The name of the stream of the topic: the stream of the consumer, or a shadow stream.
    stream: String,
    /// What the log was opened on, `None` for the topic in this cluster.
    shadow: Option<OpenShadow>,
    reader: u64,
    wake: Arc<LogWake>,
    /// The waker of `wake`, which the consumer is polled with.
    waker: Waker,
    consumer: Box<dyn LogConsumer>,
}

/// The logs whose consumer woke, in turn order, and the task of the geo consumer.
#[derive(Default)]
struct ReadyLogs {
    keys: Mutex<VecDeque<u64>>,
    /// The logs that a pause stopped from reading on, which get their turn again once no other
    /// log is queued, unless they woke first.
    paused: Mutex<Vec<u64>>,
    task: AtomicWaker,
}

impl ReadyLogs {
    fn keys(&self) -> MutexGuard<'_, VecDeque<u64>> {
        self.keys.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pop(&self) -> Option<u64> {
        self.keys().pop_front()
    }

    fn take_paused(&self) -> Vec<u64> {
        mem::take(&mut *self.paused.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Wakes the geo consumer for one log, and queues the log for its turn.
struct LogWake {
    key: u64,
    /// Whether the log is in the queue, so it is there at most once.
    queued: AtomicBool,
    /// Whether a pause stopped the log and it did not get its turn since.
    paused: AtomicBool,
    ready: Arc<ReadyLogs>,
}

impl LogWake {
    /// Puts the log at the end of the turn order, unless it is queued already.
    fn enqueue(&self) {
        if !self.queued.swap(true, Ordering::SeqCst) {
            self.ready.keys().push_back(self.key);
        }
    }

    /// Leaves the log for the turn after every queued log, unless it is paused already.
    fn pause(&self) {
        if !self.paused.swap(true, Ordering::SeqCst) {
            self.ready
                .paused
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(self.key);
        }
    }

    /// Puts the log at the start of the turn order, unless it is queued already.
    fn enqueue_first(&self) {
        if !self.queued.swap(true, Ordering::SeqCst) {
            self.ready.keys().push_front(self.key);
        }
    }
}

impl ArcWake for LogWake {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.enqueue();
        arc_self.ready.task.wake();
    }
}

struct Refused {
    /// The name and the origin of the refused stream.
    name: String,
    origin: String,
    attempts: u32,
    retry_at: Instant,
}

impl Refused {
    fn is_of(&self, shadow: &ShadowStream) -> bool {
        self.name == shadow.name && self.origin == shadow.origin
    }
}

/// Where a geo consumer is between `new` and the end of `shutdown`. A step that waits keeps its
/// work here, so a call that the caller drops leaves it for the next call to finish.
enum Phase {
    New,
    /// Checking the transport, looking up the names and opening the consumer of the topic in
    /// this cluster.
    Starting(BoxFuture<'static, Result<Started, IggyError>>),
    /// The first search for shadow topics lists the streams, in `search`.
    Listing,
    Ready,
    Closing(BoxFuture<'static, Result<(), IggyError>>),
    Closed,
}

/// What [`start`] opened and looked up.
struct Started {
    local: Option<Box<dyn LogConsumer>>,
    names: TopicNames,
}

/// How the join of one shadow topic ended.
enum Joined {
    Opened(ShadowTopic, Box<dyn LogConsumer>),
    Refused(IggyError),
    /// The shadow stream does not hold the topic, or is gone.
    Absent,
}

/// How the shutdown of the consumer of one log ended.
struct Closed {
    origin: GeoOrigin,
    stream: String,
    /// The id of a shadow stream that the consumer may join again.
    shadow_id: Option<u32>,
    result: Result<(), IggyError>,
}

/// The names of the stream and the topic of the consumer, which its shadow topics share.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicNames {
    pub(crate) stream: String,
    pub(crate) topic: String,
}

/// The stream and the topic in this cluster, as [`LogCatalog::find_local`] found them.
#[derive(Debug, Clone)]
pub(crate) struct LocalTopic {
    pub(crate) names: TopicNames,
    /// The `shadow_origin` of the stream, set when it is a shadow stream.
    pub(crate) shadow_origin: Option<String>,
    pub(crate) is_geo: bool,
}

/// A stream that the server marks as a shadow stream, with the origin that it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShadowStream {
    pub(crate) id: u32,
    pub(crate) name: String,
    pub(crate) origin: String,
}

/// Tells a topic from another one that took its name or its id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShadowTopic {
    pub(crate) id: u32,
    pub(crate) created_at: IggyTimestamp,
}

/// The stream and the topic that a shadow log reads.
#[derive(Debug, Clone)]
struct OpenShadow {
    stream: ShadowStream,
    topic: ShadowTopic,
}

/// How the join of one shadow topic ended.
struct Join {
    shadow: ShadowStream,
    /// The name of the topic that the join looked for.
    topic_name: String,
    joined: Joined,
}

/// How the check of one shadow log ended.
struct Checked {
    key: u64,
    holds_topic: bool,
    /// Whether an error of the log waited for this check.
    reports: bool,
}

/// What one search for shadow topics found.
struct Listing {
    /// The names of the stream and the topic at the time of the search.
    names: TopicNames,
    /// Every listed shadow stream of the stream.
    shadows: Vec<ShadowStream>,
}

/// The consumer of one topic of a geo consumer: an [`IggyConsumer`], or a fake in the tests.
pub(crate) trait LogConsumer:
    Stream<Item = Result<ReceivedMessage, ReadError>> + Send + Unpin
{
    /// The id of the reader whose stamp the checkpoints of this consumer carry.
    fn reader_id(&self) -> u64;
    fn committer(&self) -> Committer;
    fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError>;
    fn seek(
        &mut self,
        partition: u32,
        start: PollingStrategy,
    ) -> BoxFuture<'_, Result<(), IggyError>>;
    fn poll_available(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<(), ReadError>>>;
    fn count_uncounted(&mut self);
    /// Clears `OnRead` demand without cancelling already-parked committing reads.
    fn pause_demand(&self) -> bool;
    /// As [`IggyConsumer::end_wait`].
    fn end_wait(&self) -> bool;
    /// Lock-free reader state handle for [`GeoWaitHandle::end_wait`].
    fn reader_state(&self) -> Option<PartitionReaderState> {
        None
    }
    fn shutdown(&mut self) -> BoxFuture<'_, Result<(), IggyError>>;
}

/// What a commit of one log needs, taken from its consumer so the commit does not borrow it.
pub(crate) enum Committer {
    Consumer(IggyConsumerState),
    #[cfg(test)]
    Fake(Arc<dyn Fn(Checkpoint) -> Result<(), IggyError> + Send + Sync>),
}

impl Committer {
    async fn commit(self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        match self {
            Self::Consumer(state) => state.commit(checkpoint).await,
            #[cfg(test)]
            Self::Fake(commit) => commit(checkpoint),
        }
    }
}

/// Where a geo consumer finds and opens its topics: the client, or a fake in the tests.
pub(crate) trait LogCatalog: Send + Sync {
    /// Refuses a configuration that cannot run, before anything is sent.
    fn validate(&self) -> Result<(), IggyError>;
    /// Refuses a transport that cannot join a consumer group.
    fn check_transport(&self) -> BoxFuture<'static, Result<(), IggyError>>;
    /// Looks up the stream and the topic in this cluster, with the init retries of the
    /// builder.
    fn find_local(&self) -> BoxFuture<'static, Result<LocalTopic, IggyError>>;
    /// Opens the consumer of the topic in this cluster, which `find_local` found.
    fn open_local(&self) -> BoxFuture<'static, Result<Box<dyn LogConsumer>, IggyError>>;
    fn names(&self) -> BoxFuture<'static, Result<TopicNames, IggyError>>;
    /// Every shadow stream in the list of the streams that the user may read.
    fn shadow_streams(&self) -> BoxFuture<'static, Result<Arc<[ShadowStream]>, IggyError>>;
    /// The topic named `topic` in `shadow`, when the stream of that id still has its name and its
    /// origin and holds the topic.
    fn find_topic(
        &self,
        shadow: &ShadowStream,
        topic: &str,
    ) -> BoxFuture<'static, Result<Option<ShadowTopic>, IggyError>>;
    /// [`Self::find_topic`] for the periodic check of an open shadow, which may share the read
    /// of the stream with the checks of other geo consumers of the client.
    fn check_topic(
        &self,
        shadow: &ShadowStream,
        topic: &str,
    ) -> BoxFuture<'static, Result<Option<ShadowTopic>, IggyError>> {
        self.find_topic(shadow, topic)
    }
    /// Opens the consumer of the topic in `shadow`, which `find_topic` found. The ids let it
    /// leave its group after the peer renames the stream or the topic. After a lost session it
    /// joins again only while `find_topic` still finds `found`.
    fn open_shadow(
        &self,
        shadow: &ShadowStream,
        topic: &str,
        found: ShadowTopic,
    ) -> BoxFuture<'static, Result<Box<dyn LogConsumer>, IggyError>>;
}

impl LogConsumer for IggyConsumer {
    fn reader_id(&self) -> u64 {
        Self::reader_id(self)
    }

    fn committer(&self) -> Committer {
        Committer::Consumer(self.state())
    }

    fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        Self::mark(self, checkpoint)
    }

    fn seek(
        &mut self,
        partition: u32,
        start: PollingStrategy,
    ) -> BoxFuture<'_, Result<(), IggyError>> {
        Self::seek(self, partition, start).boxed()
    }

    fn poll_available(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<(), ReadError>>> {
        Self::poll_available(self, cx)
    }

    fn count_uncounted(&mut self) {
        Self::count_uncounted(self);
    }

    fn pause_demand(&self) -> bool {
        Self::pause_demand(self)
    }

    fn end_wait(&self) -> bool {
        Self::end_wait(self)
    }

    fn reader_state(&self) -> Option<PartitionReaderState> {
        Self::reader_state(self)
    }

    fn shutdown(&mut self) -> BoxFuture<'_, Result<(), IggyError>> {
        Self::shutdown(self).boxed()
    }
}

/// Finds and opens the topics of a geo consumer through its client, with the options of the
/// consumer builder for each one.
pub(crate) struct ClientCatalog {
    consumer: IggyConsumerBuilder,
    /// How old a listing that another geo consumer of the client started may be to serve this
    /// one.
    listing_max_age: Duration,
    /// The cache of the latest search, which keeps it for the other geo consumers of the
    /// client until the next search.
    listings: Arc<Mutex<Option<Arc<ListingCache>>>>,
}

impl ClientCatalog {
    pub(crate) fn new(consumer: IggyConsumerBuilder, discovery_interval: Duration) -> Self {
        Self {
            consumer,
            listing_max_age: discovery_interval / 2,
            listings: Arc::default(),
        }
    }
}

impl LogCatalog for ClientCatalog {
    fn validate(&self) -> Result<(), IggyError> {
        if !self.consumer.is_group() {
            return Err(IggyError::InvalidConfiguration);
        }
        self.consumer.clone().build().validate()
    }

    fn check_transport(&self) -> BoxFuture<'static, Result<(), IggyError>> {
        let client = self.consumer.client();
        async move {
            let _: Arc<ConsumerGroupClientState> =
                client.read().await.deferred_group_state().await?;
            Ok(())
        }
        .boxed()
    }

    fn find_local(&self) -> BoxFuture<'static, Result<LocalTopic, IggyError>> {
        let consumer = self.consumer.clone().build();
        async move {
            let (stream, topic) = consumer.find().await?;
            Ok(LocalTopic {
                shadow_origin: stream.shadow_origin(),
                is_geo: topic.resolved_options().topic_type == TopicType::Geo,
                names: TopicNames {
                    stream: stream.name,
                    topic: topic.name,
                },
            })
        }
        .boxed()
    }

    fn open_local(&self) -> BoxFuture<'static, Result<Box<dyn LogConsumer>, IggyError>> {
        let mut consumer = self.consumer.clone().build();
        async move {
            consumer.init_found().await?;
            Ok(Box::new(consumer) as Box<dyn LogConsumer>)
        }
        .boxed()
    }

    fn names(&self) -> BoxFuture<'static, Result<TopicNames, IggyError>> {
        let client = self.consumer.client();
        let stream = self.consumer.stream_id().clone();
        let topic = self.consumer.topic_id().clone();
        async move {
            let stream_name = match stream.kind {
                IdKind::String => stream.get_string_value()?,
                IdKind::Numeric => {
                    client
                        .read()
                        .await
                        .get_stream(&stream)
                        .await?
                        .ok_or_else(|| {
                            IggyError::StreamIdNotFound(Identifier::from_identifier(&stream))
                        })?
                        .name
                }
            };
            let topic_name = match topic.kind {
                IdKind::String => topic.get_string_value()?,
                IdKind::Numeric => {
                    client
                        .read()
                        .await
                        .get_topic(&stream, &topic)
                        .await?
                        .ok_or_else(|| {
                            IggyError::TopicIdNotFound(
                                Identifier::from_identifier(&topic),
                                Identifier::from_identifier(&stream),
                            )
                        })?
                        .name
                }
            };
            Ok(TopicNames {
                stream: stream_name,
                topic: topic_name,
            })
        }
        .boxed()
    }

    fn shadow_streams(&self) -> BoxFuture<'static, Result<Arc<[ShadowStream]>, IggyError>> {
        let client = self.consumer.client();
        let listings = Arc::clone(&self.listings);
        let max_age = self.listing_max_age;
        async move {
            // Looked up on each search, because a login as another user takes another cache.
            let cache = ListingCache::of(&client).await;
            *listings.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&cache));
            cache.shadow_streams(max_age).await
        }
        .boxed()
    }

    fn find_topic(
        &self,
        shadow: &ShadowStream,
        topic: &str,
    ) -> BoxFuture<'static, Result<Option<ShadowTopic>, IggyError>> {
        let client = self.consumer.client();
        let (shadow, topic) = (shadow.clone(), topic.to_owned());
        async move { find_shadow_topic(&client, &shadow, &topic).await }.boxed()
    }

    fn check_topic(
        &self,
        shadow: &ShadowStream,
        topic: &str,
    ) -> BoxFuture<'static, Result<Option<ShadowTopic>, IggyError>> {
        let cache = self
            .listings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(cache) = cache else {
            return self.find_topic(shadow, topic);
        };
        let lookup = cache.shadow_stream(shadow.id);
        let (shadow, topic) = (shadow.clone(), topic.to_owned());
        async move {
            let stream = lookup.await?;
            Ok(shadow_topic_in(stream.as_deref(), &shadow, &topic))
        }
        .boxed()
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the consumer moves into the returned box, so nothing drops here"
    )]
    fn open_shadow(
        &self,
        shadow: &ShadowStream,
        topic: &str,
        found: ShadowTopic,
    ) -> BoxFuture<'static, Result<Box<dyn LogConsumer>, IggyError>> {
        let consumer = self.consumer.clone();
        let client = consumer.client();
        let (shadow, topic) = (shadow.clone(), topic.to_owned());
        async move {
            let mut consumer = consumer
                .stream(Identifier::numeric(shadow.id)?)
                .topic(Identifier::numeric(found.id)?)
                // The application cannot create the group before the shadow topic appears.
                .create_consumer_group_if_not_exists()
                .build();
            consumer.check_rejoins(Box::new(move || {
                check_found(client.clone(), shadow.clone(), topic.clone(), found).boxed()
            }));
            consumer.init_found().await?;
            Ok(Box::new(consumer) as Box<dyn LogConsumer>)
        }
        .boxed()
    }
}

async fn find_shadow_topic(
    client: &IggyRwLock<ClientWrapper>,
    shadow: &ShadowStream,
    topic: &str,
) -> Result<Option<ShadowTopic>, IggyError> {
    let stream = get_shadow_stream(client.clone(), shadow.id).await?;
    Ok(shadow_topic_in(stream.as_deref(), shadow, topic))
}

async fn get_shadow_stream(
    client: IggyRwLock<ClientWrapper>,
    id: u32,
) -> Result<Option<Arc<StreamDetails>>, IggyError> {
    let stream_id = Identifier::numeric(id)?;
    let stream = client.read().await.get_stream(&stream_id).await?;
    Ok(stream.map(Arc::new))
}

/// The topic named `topic` in `stream`, when it is the stream of `shadow`, with its name and
/// origin. The reply of `GetStream` lists every topic of the stream.
fn shadow_topic_in(
    stream: Option<&StreamDetails>,
    shadow: &ShadowStream,
    topic: &str,
) -> Option<ShadowTopic> {
    let stream = stream.filter(|stream| {
        stream.name == shadow.name && stream.shadow_origin().as_ref() == Some(&shadow.origin)
    })?;
    stream
        .topics
        .iter()
        .find(|found| found.name == topic)
        .map(|found| ShadowTopic {
            id: found.id,
            created_at: found.created_at,
        })
}

/// Refuses as a missing topic when `shadow` no longer holds `found` under the name `topic`.
async fn check_found(
    client: IggyRwLock<ClientWrapper>,
    shadow: ShadowStream,
    topic: String,
    found: ShadowTopic,
) -> Result<(), IggyError> {
    if find_shadow_topic(&client, &shadow, &topic).await? == Some(found) {
        return Ok(());
    }
    Err(IggyError::TopicNameNotFound(topic, shadow.name))
}

type SharedListing = Shared<BoxFuture<'static, Result<Arc<[ShadowStream]>, IggyError>>>;
type SharedLookup = Shared<BoxFuture<'static, Result<Option<Arc<StreamDetails>>, IggyError>>>;

/// The listing cache of each signed-in session of each client.
static LISTING_CACHES: Mutex<Vec<ListingKey>> = Mutex::new(Vec::new());

/// The session that a listing cache serves. The `Weak` keeps the allocation of the session
/// state, so no other client takes its address while the key is held.
struct ListingKey {
    session: Weak<SessionOwner>,
    /// The lineage of the sign-in, which rises at each login and logout, so a listing of one
    /// user never serves another.
    lineage: u64,
    cache: Weak<ListingCache>,
}

/// The latest listing of the shadow streams through one signed-in session of one client, which
/// each geo consumer of the client reuses while it is young enough.
struct ListingCache {
    client: IggyRwLock<ClientWrapper>,
    /// The latest listing, with the time it started.
    latest: Mutex<Option<(Instant, SharedListing)>>,
    /// The `GetStream` of each shadow stream that runs for the periodic checks, which the geo
    /// consumers of the other topics of the client join instead of decoding the stream again.
    lookups: Mutex<HashMap<u32, SharedLookup>>,
}

impl ListingCache {
    /// The cache of the current sign-in of `client`. A client without a session, on HTTP, gets
    /// a cache of its own.
    async fn of(client: &IggyRwLock<ClientWrapper>) -> Arc<Self> {
        match client.read().await.session_lineage().await {
            Some((session, lineage)) => Self::shared(&session, lineage, client),
            None => Arc::new(Self::new(client)),
        }
    }

    /// The cache of `lineage` of `session`, which the geo consumers of each clone of the
    /// client share. Keys whose session or cache is gone are dropped.
    fn shared(
        session: &Arc<SessionOwner>,
        lineage: u64,
        client: &IggyRwLock<ClientWrapper>,
    ) -> Arc<Self> {
        let mut keys = LISTING_CACHES
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        keys.retain(|key| key.session.strong_count() > 0 && key.cache.strong_count() > 0);
        let session_key = Arc::downgrade(session);
        let found = keys
            .iter()
            .filter(|key| key.lineage == lineage && Weak::ptr_eq(&key.session, &session_key))
            .find_map(|key| key.cache.upgrade());
        if let Some(cache) = found {
            return cache;
        }
        let cache = Arc::new(Self::new(client));
        keys.push(ListingKey {
            session: session_key,
            lineage,
            cache: Arc::downgrade(&cache),
        });
        cache
    }

    fn new(client: &IggyRwLock<ClientWrapper>) -> Self {
        Self {
            client: client.clone(),
            latest: Mutex::new(None),
            lookups: Mutex::default(),
        }
    }

    /// The shadow stream `id` from a `GetStream` that started after this call or still runs.
    fn shadow_stream(&self, id: u32) -> SharedLookup {
        let mut lookups = self.lookups.lock().unwrap_or_else(PoisonError::into_inner);
        lookups.retain(|_, lookup| lookup.peek().is_none());
        lookups
            .entry(id)
            .or_insert_with(|| get_shadow_stream(self.client.clone(), id).boxed().shared())
            .clone()
    }

    fn shadow_streams(&self, max_age: Duration) -> SharedListing {
        self.listing(max_age, || list_shadow_streams(self.client.clone()).boxed())
    }

    /// The listing that started less than `max_age` ago, or a new one from `list`.
    fn listing(
        &self,
        max_age: Duration,
        list: impl FnOnce() -> BoxFuture<'static, Result<Vec<ShadowStream>, IggyError>>,
    ) -> SharedListing {
        let now = Instant::now();
        let mut latest = self.latest.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((started, listing)) = latest.as_ref()
            && now.saturating_duration_since(*started) < max_age
        {
            return listing.clone();
        }
        let listing = list().map(|listed| listed.map(Arc::from)).boxed().shared();
        *latest = Some((now, listing.clone()));
        listing
    }
}

/// Lists every stream whose name starts as a shadow stream's does, and keeps the ones that the
/// server marks as shadow streams.
#[expect(
    clippy::significant_drop_tightening,
    reason = "every page of the listing reads through this client guard, and a read guard \
              blocks only a caller that takes the write side of the shared client lock"
)]
async fn list_shadow_streams(
    client: IggyRwLock<ClientWrapper>,
) -> Result<Vec<ShadowStream>, IggyError> {
    let client = client.read().await;
    let mut query = NamedPageQuery {
        page: PageQuery::whole_list(),
        name: Some(SHADOW_STREAM_PREFIX.to_owned()),
    };
    let mut shadows = Vec::new();
    loop {
        let page = client.get_streams_page(&query).await?;
        let next = query.next(&page)?;
        shadows.extend(page.items.into_iter().filter_map(|stream| {
            Some(ShadowStream {
                id: stream.id,
                origin: stream.shadow_origin()?,
                name: stream.name,
            })
        }));
        match next {
            Some(next) => query = next,
            None => return Ok(shadows),
        }
    }
}

/// Checks the transport and looks up the names. When `sources` reads the topic in this
/// cluster, it also checks that topic and opens its consumer, so a failure leaves no consumer
/// open.
async fn start(catalog: Arc<dyn LogCatalog>, sources: GeoSources) -> Result<Started, IggyError> {
    catalog.check_transport().await?;
    if !sources.reads_local() {
        let names = catalog.names().await?;
        return Ok(Started { local: None, names });
    }
    let found = catalog.find_local().await?;
    if let Some(origin) = &found.shadow_origin {
        error!(
            "Stream: {} is the shadow stream of origin: {origin}. A geo consumer reads the stream of the topic in this cluster, and finds its shadows itself.",
            found.names.stream
        );
        return Err(IggyError::InvalidConfiguration);
    }
    if !found.is_geo {
        error!(
            "Topic: {} of stream: {} is not a geo topic, so it has no shadow topics.",
            found.names.topic, found.names.stream
        );
        return Err(IggyError::InvalidConfiguration);
    }
    let local = catalog.open_local().await?;
    Ok(Started {
        local: Some(local),
        names: found.names,
    })
}

/// Shuts down every consumer, those still opening or closing too. The consumers that are open
/// shut down at once, without waiting for the others.
async fn close(
    name: String,
    starting: Option<BoxFuture<'static, Result<Started, IggyError>>>,
    joins: FuturesUnordered<BoxFuture<'static, Join>>,
    closing: FuturesUnordered<BoxFuture<'static, Closed>>,
    logs: Vec<Log>,
) -> Result<(), IggyError> {
    let mut shutdowns: FuturesUnordered<BoxFuture<'static, Option<Closed>>> =
        FuturesUnordered::new();
    for log in logs {
        shutdowns.push(
            shut_down(log.origin, log.stream, None, log.consumer)
                .map(Some)
                .boxed(),
        );
    }
    if let Some(starting) = starting {
        shutdowns.push(
            async move {
                let Ok(Started {
                    local: Some(local),
                    names,
                }) = starting.await
                else {
                    return None;
                };
                Some(shut_down(GeoOrigin::local(), names.stream, None, local).await)
            }
            .boxed(),
        );
    }
    for join in joins {
        shutdowns.push(
            async move {
                let Join {
                    shadow,
                    joined: Joined::Opened(_, consumer),
                    ..
                } = join.await
                else {
                    return None;
                };
                let origin = GeoOrigin::shadow(&shadow.origin);
                Some(shut_down(origin, shadow.name, None, consumer).await)
            }
            .boxed(),
        );
    }
    for removal in closing {
        shutdowns.push(removal.map(Some).boxed());
    }
    let mut local_failure = None;
    let mut failure = None;
    while let Some(closed) = shutdowns.next().await {
        let Some(Closed {
            origin,
            stream,
            result: Err(error),
            ..
        }) = closed
        else {
            continue;
        };
        warn!(
            "Failed to shut down the consumer of stream: {stream} of origin: {origin} of geo consumer: {name}. {error}"
        );
        if origin.is_local() {
            let _: &mut IggyError = local_failure.get_or_insert(error);
        } else {
            let _: &mut IggyError = failure.get_or_insert(error);
        }
    }
    local_failure.or(failure).map_or(Ok(()), Err)
}

async fn shut_down(
    origin: GeoOrigin,
    stream: String,
    shadow_id: Option<u32>,
    mut consumer: Box<dyn LogConsumer>,
) -> Closed {
    let result = consumer.shutdown().await;
    Closed {
        origin,
        stream,
        shadow_id,
        result,
    }
}

/// Looks up the names, lists the streams, and sorts the shadow streams of the topic. `open`
/// has the key of each shadow log and the stream that it reads, and `skipped` the ids of the
/// shadow streams not to join now: joining, closing, or refused and not due again.
async fn search(catalog: Arc<dyn LogCatalog>) -> Result<Listing, IggyError> {
    let names = catalog.names().await?;
    let found = catalog.shadow_streams().await?;
    let shadows = found
        .iter()
        .filter(|shadow| shadow.name == shadow_stream_name(&shadow.origin, &names.stream))
        .cloned()
        .collect();
    Ok(Listing { names, shadows })
}

/// Whether `shadow` still holds its topic under the name `topic`. An error other than a missing
/// stream or topic counts as holding it, so the error of its consumer is reported.
async fn check(
    catalog: Arc<dyn LogCatalog>,
    key: u64,
    shadow: OpenShadow,
    topic: String,
    reports: bool,
) -> Checked {
    let holds_topic = match catalog.check_topic(&shadow.stream, &topic).await {
        Ok(found) => found == Some(shadow.topic),
        Err(error) => !names_missing_log(&error),
    };
    Checked {
        key,
        holds_topic,
        reports,
    }
}

/// Opens the consumer of the topic in `shadow`, which joins its group there, when the stream
/// holds the topic.
async fn join(catalog: Arc<dyn LogCatalog>, shadow: ShadowStream, topic: String) -> Join {
    let joined = match open_found(catalog.as_ref(), &shadow, &topic).await {
        Ok(Some((topic, consumer))) => Joined::Opened(topic, consumer),
        Ok(None) => Joined::Absent,
        Err(error) if names_missing_log(&error) => Joined::Absent,
        Err(error) => Joined::Refused(error),
    };
    Join {
        shadow,
        topic_name: topic,
        joined,
    }
}

/// Another stream or topic can take an id that is free again. The second lookup finds one that
/// took it before the consumer joined, so its messages never pass for those of the origin.
async fn open_found(
    catalog: &dyn LogCatalog,
    shadow: &ShadowStream,
    topic: &str,
) -> Result<Option<(ShadowTopic, Box<dyn LogConsumer>)>, IggyError> {
    let Some(opening) = catalog.find_topic(shadow, topic).await? else {
        return Ok(None);
    };
    let mut consumer = catalog.open_shadow(shadow, topic, opening).await?;
    let found = catalog.find_topic(shadow, topic).await;
    if matches!(found, Ok(Some(found)) if found == opening) {
        return Ok(Some((opening, consumer)));
    }
    if let Err(error) = consumer.shutdown().await {
        warn!(
            "Failed to shut down the consumer of the replaced shadow stream: {} of origin: {}. {error}",
            shadow.name, shadow.origin
        );
    }
    found.map(|_| None)
}

/// `now` plus `delay`. `init` refuses an interval whose longest delay overflows, so the
/// fallback is never taken.
fn deadline(now: Instant, delay: Duration) -> Instant {
    now.checked_add(delay).unwrap_or(now)
}

fn shadow_stream_name(origin: &str, stream: &str) -> String {
    format!("{SHADOW_STREAM_PREFIX}{origin}_{stream}")
}

/// Whether `error` says that the stream or the topic of a log does not exist.
const fn names_missing_log(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::StreamIdNotFound(..)
            | IggyError::StreamNameNotFound(..)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..)
    )
}

#[cfg(test)]
mod tests;
