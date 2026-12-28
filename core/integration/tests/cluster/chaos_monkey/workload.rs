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

/// Spreads first dials over the nodes. The SDK moves every client to the
/// leader after sign-in anyway.
struct Dialer<'a> {
    harness: &'a TestHarness,
    nodes: usize,
    dialed: usize,
}

impl Dialer<'_> {
    async fn connect(&mut self) -> IggyClient {
        let node = self.dialed % self.nodes;
        self.dialed += 1;
        self.harness
            .node(node)
            .tcp_client()
            .expect("every node exposes TCP")
            .with_reconnecting_root_login()
            .connect()
            .await
            .expect("connect a TCP client")
    }
}

#[derive(Clone)]
pub(super) struct Target {
    /// The topic's name, for reports.
    pub(super) name: &'static str,
    pub(super) stream: Identifier,
    pub(super) topic: Identifier,
    pub(super) group: Identifier,
}

impl Target {
    pub(super) fn new() -> Self {
        Self {
            name: TOPIC_NAME,
            stream: Identifier::named(STREAM_NAME).expect("valid stream name"),
            topic: Identifier::named(TOPIC_NAME).expect("valid topic name"),
            group: Identifier::named(GROUP_NAME).expect("valid group name"),
        }
    }

    /// The history topic has no group, so `group` does not apply to it.
    pub(super) fn history() -> Self {
        Self {
            name: HISTORY_TOPIC_NAME,
            topic: Identifier::named(HISTORY_TOPIC_NAME).expect("valid topic name"),
            ..Self::new()
        }
    }
}

#[derive(Clone)]
pub(super) struct TaskContext {
    pub(super) target: Target,
    pub(super) log: SharedLog,
    pub(super) started: Instant,
    pub(super) config: ChaosConfig,
    /// Set while the fault-free measure window is open.
    pub(super) measuring: Arc<AtomicBool>,
}

/// A consumer identity with stored offsets of its own: the group, or a
/// standalone consumer. It must receive every acknowledged message of its
/// partitions, and no node deletes a segment past its stored offset.
pub(super) struct Reader {
    pub(super) name: String,
    pub(super) consumer: Consumer,
    /// `None` for the group, which reads every partition.
    pub(super) partition: Option<u32>,
    pub(super) received: Mutex<Received>,
}

#[derive(Default)]
pub(super) struct Received {
    pub(super) ids: HashSet<u128>,
    pub(super) deliveries: usize,
}

impl Reader {
    fn new(name: String, consumer: Consumer, partition: Option<u32>) -> Arc<Self> {
        Arc::new(Self {
            name,
            consumer,
            partition,
            received: Mutex::default(),
        })
    }

    pub(super) fn reads(&self, partition: u32) -> bool {
        self.partition.is_none_or(|own| own == partition)
    }

    /// `acked` holds the acknowledged ids of each partition.
    fn received_all(&self, acked: &[HashSet<u128>]) -> bool {
        let received = self.received.lock().expect("received ids lock");
        // Too few ids cannot cover every acknowledged one, so the drain loop
        // skips the subset scan until the count could match.
        let acked_count: usize = (0u32..)
            .zip(acked)
            .filter(|(partition, _)| self.reads(*partition))
            .map(|(_, ids)| ids.len())
            .sum();
        if received.ids.len() < acked_count {
            return false;
        }
        (0u32..)
            .zip(acked)
            .all(|(partition, ids)| !self.reads(partition) || ids.is_subset(&received.ids))
    }
}

/// Every offset a reader or a node returned, with the message first read
/// there. Any later read of the offset must return the same message.
pub(super) struct ObservedLog {
    pub(super) partitions: Vec<BTreeMap<u64, LogEntry>>,
    pub(super) conflicts: Vec<String>,
}

impl ObservedLog {
    fn new(partitions: u32) -> Self {
        Self {
            partitions: (0..partitions).map(|_| BTreeMap::new()).collect(),
            conflicts: Vec::new(),
        }
    }

    pub(super) fn observe(&mut self, source: &str, partition: u32, entry: LogEntry) {
        let Some(entries) = self.partitions.get_mut(partition as usize) else {
            self.conflicts.push(format!(
                "{source} read partition {partition} of a {}-partition topic",
                self.partitions.len()
            ));
            return;
        };
        match entries.entry(entry.offset) {
            btree_map::Entry::Vacant(slot) => {
                slot.insert(entry);
            }
            btree_map::Entry::Occupied(slot) if *slot.get() != entry => {
                self.conflicts.push(format!(
                    "partition {partition}: {source} read {entry:?}, an earlier read got {:?}",
                    slot.get()
                ));
            }
            btree_map::Entry::Occupied(_) => {}
        }
    }

    /// The highest offset read in each partition.
    fn ends(&self) -> Vec<Option<u64>> {
        self.partitions
            .iter()
            .map(|entries| entries.keys().next_back().copied())
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProducerPhase {
    Send,
    /// Get the batch in flight acknowledged, then stop.
    Finish,
    /// Stop now, even with a batch in flight.
    Abandon,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConsumerPhase {
    /// Members join, poll for a random while, leave, pause and repeat.
    /// Standalone consumers poll.
    Consume,
    /// Keep polling until every reader received and committed everything.
    Drain,
    /// Leave the group and stop.
    Stop,
}

pub(super) struct Workload {
    /// The main topic's producers, then the history topic's.
    producers: Vec<JoinHandle<ProducerOutcome>>,
    consumers: Vec<JoinHandle<ConsumerOutcome>>,
    /// The group's `IggyConsumer`. It stops before the other readers.
    group_iconsumer: JoinHandle<ConsumerOutcome>,
    sampler: JoinHandle<SamplerOutcome>,
    producer_phase: watch::Sender<ProducerPhase>,
    consumer_phase: watch::Sender<ConsumerPhase>,
    group_iconsumer_phase: watch::Sender<ConsumerPhase>,
    readers: Vec<Arc<Reader>>,
    log: SharedLog,
    /// Reads the stored offsets that end the drain.
    observer: IggyClient,
    /// Producers sample batch latencies while this is set.
    pub(super) measuring: Arc<AtomicBool>,
    config: ChaosConfig,
    started: Instant,
}

impl Workload {
    pub(super) async fn spawn(
        harness: &TestHarness,
        config: &ChaosConfig,
        started: Instant,
    ) -> Self {
        let context = TaskContext {
            target: Target::new(),
            log: Arc::new(Mutex::new(ObservedLog::new(config.partitions))),
            started,
            config: *config,
            measuring: Arc::new(AtomicBool::new(false)),
        };
        let history = TaskContext {
            target: Target::history(),
            ..context.clone()
        };
        let (producer_phase, producer_rx) = watch::channel(ProducerPhase::Send);
        let (consumer_phase, consumer_rx) = watch::channel(ConsumerPhase::Consume);
        let (group_iconsumer_phase, group_iconsumer_rx) = watch::channel(ConsumerPhase::Consume);
        let mut dialer = Dialer {
            harness,
            nodes: config.nodes,
            dialed: 0,
        };

        let producers =
            Self::spawn_producers(&mut dialer, config, &context, &history, &producer_rx).await;

        let mut consumers = Vec::new();
        let group = Reader::new(
            "group".to_owned(),
            Consumer::group(context.target.group.clone()),
            None,
        );
        for member in 0..GROUP_MEMBERS {
            // Offset from the monkey's own stream of numbers.
            let rng = StdRng::seed_from_u64(config.seed.wrapping_add(u64::from(member) + 1));
            consumers.push(tokio::spawn(run_member(
                dialer.connect().await,
                member,
                rng,
                Arc::clone(&group),
                consumer_rx.clone(),
                context.clone(),
            )));
        }
        let client = dialer.connect().await;
        let builder = client
            .consumer_group(GROUP_NAME, STREAM_NAME, TOPIC_NAME)
            .expect("group IggyConsumer builder");
        let group_iconsumer = tokio::spawn(run_iggy_consumer(
            client,
            start_iggy_consumer(builder).await,
            "group iggy-consumer".to_owned(),
            Arc::clone(&group),
            group_iconsumer_rx,
            context.clone(),
        ));
        let mut readers = vec![group];

        for partition in 0..config.partitions {
            let id = FIRST_CONSUMER_ID + partition;
            let reader = Reader::new(
                format!("consumer {id}"),
                Consumer::new(Identifier::numeric(id).expect("valid consumer id")),
                Some(partition),
            );
            consumers.push(tokio::spawn(run_consumer(
                dialer.connect().await,
                Arc::clone(&reader),
                consumer_rx.clone(),
                context.clone(),
            )));
            readers.push(reader);
        }
        Self::spawn_standalone_iggy_consumer(
            &mut dialer,
            &consumer_rx,
            &context,
            &mut consumers,
            &mut readers,
        )
        .await;

        let sampler = tokio::spawn(sample_group(
            dialer.connect().await,
            consumer_rx,
            context.clone(),
        ));

        Self {
            producers,
            consumers,
            group_iconsumer,
            sampler,
            producer_phase,
            consumer_phase,
            group_iconsumer_phase,
            readers,
            log: context.log,
            observer: dialer.connect().await,
            measuring: context.measuring,
            config: *config,
            started,
        }
    }

    /// Starts the producers of the main topic, then one history producer per partition.
    async fn spawn_producers(
        dialer: &mut Dialer<'_>,
        config: &ChaosConfig,
        context: &TaskContext,
        history: &TaskContext,
        producer_rx: &watch::Receiver<ProducerPhase>,
    ) -> Vec<JoinHandle<ProducerOutcome>> {
        // One history producer per partition. Their ids follow the main
        // topic's producers, so every message id stays unique.
        let history_producers = config.partitions;
        let mut producers = Vec::with_capacity((config.producers + history_producers) as usize);
        for producer in 0..config.producers + history_producers {
            let producer_context = if producer < config.producers {
                context
            } else {
                history
            };
            producers.push(tokio::spawn(run_producer(
                dialer.connect().await,
                producer,
                producer_rx.clone(),
                producer_context.clone(),
            )));
        }
        producers
    }

    /// Starts the standalone `IggyConsumer` of one partition and its reader.
    async fn spawn_standalone_iggy_consumer(
        dialer: &mut Dialer<'_>,
        consumer_rx: &watch::Receiver<ConsumerPhase>,
        context: &TaskContext,
        consumers: &mut Vec<JoinHandle<ConsumerOutcome>>,
        readers: &mut Vec<Arc<Reader>>,
    ) {
        let client = dialer.connect().await;
        let builder = client
            .consumer(STANDALONE_ICONSUMER_NAME, STREAM_NAME, TOPIC_NAME)
            .expect("standalone IggyConsumer builder")
            .partitions([STANDALONE_ICONSUMER_PARTITION]);
        let reader = Reader::new(
            format!("consumer {STANDALONE_ICONSUMER_NAME}"),
            Consumer::new(Identifier::named(STANDALONE_ICONSUMER_NAME).expect("valid name")),
            Some(STANDALONE_ICONSUMER_PARTITION),
        );
        consumers.push(tokio::spawn(run_iggy_consumer(
            client,
            start_iggy_consumer(builder).await,
            reader.name.clone(),
            Arc::clone(&reader),
            consumer_rx.clone(),
            context.clone(),
        )));
        readers.push(reader);
    }

    /// Stops the producers, waits until every reader received and committed
    /// everything, then stops the readers.
    pub(super) async fn finish(self) -> Outcomes {
        let Self {
            producers,
            consumers,
            group_iconsumer,
            sampler,
            producer_phase,
            consumer_phase,
            group_iconsumer_phase,
            readers,
            log,
            observer,
            measuring: _,
            config,
            started,
        } = self;
        println!(
            "{} chaos phase over, stopping the producers",
            stamp(started)
        );
        let chaos_end = Instant::now();
        producer_phase.send_replace(ProducerPhase::Finish);
        consumer_phase.send_replace(ConsumerPhase::Drain);

        let deadline = Instant::now() + RECOVERY_TIMEOUT;
        let mut producer_outcomes = Vec::with_capacity(producers.len());
        for mut handle in producers {
            let joined = if let Ok(joined) = timeout_at(deadline, &mut handle).await {
                joined
            } else {
                producer_phase.send_replace(ProducerPhase::Abandon);
                handle.await
            };
            let mut outcome = joined.expect("producer task panicked");
            outcome.sending = chaos_end.saturating_duration_since(outcome.sending_since);
            producer_outcomes.push(outcome);
        }
        // `spawn` starts the history topic's producers after the main topic's.
        let history_producers = producer_outcomes.split_off(config.producers as usize);

        let mut acked = vec![HashSet::new(); config.partitions as usize];
        for producer in &producer_outcomes {
            acked[producer.partition as usize].extend(producer.acked_keys().map(u128::from));
        }
        println!("{} producers stopped, draining the readers", stamp(started));
        let drain_deadline = Instant::now() + DRAIN_TIMEOUT;
        let undrained = loop {
            match drain_progress(&observer, &readers, &log, &acked).await {
                Ok(()) => break None,
                Err(problem) if Instant::now() >= drain_deadline => break Some(problem),
                Err(_) => sleep(DRAIN_CHECK_INTERVAL).await,
            }
        };

        println!("{} drain over, readers stop", stamp(started));
        group_iconsumer_phase.send_replace(ConsumerPhase::Stop);
        let mut consumer_outcomes = Vec::with_capacity(consumers.len() + 1);
        consumer_outcomes.push(group_iconsumer.await.expect("consumer task panicked"));
        consumer_phase.send_replace(ConsumerPhase::Stop);
        for handle in consumers {
            consumer_outcomes.push(handle.await.expect("consumer task panicked"));
        }
        Outcomes {
            producers: producer_outcomes,
            history_producers,
            consumers: consumer_outcomes,
            sampler: sampler.await.expect("sampler task panicked"),
            readers,
            log: std::mem::replace(
                &mut *log.lock().expect("observed log lock"),
                ObservedLog::new(0),
            ),
            history_log: ObservedLog::new(config.partitions),
            undrained,
        }
    }
}

/// Ok once every reader received every acknowledged message of its
/// partitions and stored the highest offset read there, otherwise what is
/// still missing. That offset comes from the readers, not from a node, so a
/// node that lags behind cannot end the drain early.
async fn drain_progress(
    observer: &IggyClient,
    readers: &[Arc<Reader>],
    log: &SharedLog,
    acked: &[HashSet<u128>],
) -> Result<(), String> {
    if let Some(reader) = readers.iter().find(|reader| !reader.received_all(acked)) {
        return Err(format!("{} lacks acknowledged messages", reader.name));
    }
    let ends = log.lock().expect("observed log lock").ends();
    let target = Target::new();
    for reader in readers {
        for (partition, end) in (0u32..).zip(ends.iter().copied()) {
            let Some(end) = end.filter(|_| reader.reads(partition)) else {
                continue;
            };
            let stored = call(observer.get_consumer_offset(
                &reader.consumer,
                &target.stream,
                &target.topic,
                Some(partition),
            ))
            .await;
            match stored {
                Ok(Some(offset)) if offset.stored_offset == end => {}
                Ok(stored) => {
                    return Err(format!(
                        "partition {partition}: {} stored offset {:?}, the highest offset read \
                         there is {end}",
                        reader.name,
                        stored.map(|offset| offset.stored_offset)
                    ));
                }
                Err(failure) => {
                    return Err(format!(
                        "partition {partition}: the stored offset of {} cannot be read: \
                         {failure}",
                        reader.name
                    ));
                }
            }
        }
    }
    Ok(())
}

pub(super) struct Outcomes {
    pub(super) producers: Vec<ProducerOutcome>,
    pub(super) history_producers: Vec<ProducerOutcome>,
    pub(super) consumers: Vec<ConsumerOutcome>,
    pub(super) sampler: SamplerOutcome,
    pub(super) readers: Vec<Arc<Reader>>,
    pub(super) log: ObservedLog,
    /// Only the final read fills it, because nothing reads the history topic
    /// before the end.
    pub(super) history_log: ObservedLog,
    /// Why the drain timed out, if it did.
    undrained: Option<String>,
}

impl Outcomes {
    /// What the workload saw on its own, before any node is read.
    pub(super) fn check(&self, violations: &mut Vec<String>) {
        for producer in self.producers.iter().chain(&self.history_producers) {
            if producer.sent_batches() > producer.acked_batches {
                let streak = producer
                    .errors
                    .stuck()
                    .map_or_default(|streak| format!("; {streak}"));
                violations.push(format!(
                    "producer {} got no ack for batch {} within {RECOVERY_TIMEOUT:?} after the \
                     chaos phase{streak}",
                    producer.producer, producer.acked_batches
                ));
            }
            // The server acks a batch without a confirmation when it cannot
            // resolve the batch's offsets. A producer that never got one
            // leaves the offset check with nothing to check.
            if producer.acked_batches > 0 && producer.confirmations.is_empty() {
                violations.push(format!(
                    "producer {} got no offset confirmation for any of its {} acked batches",
                    producer.producer, producer.acked_batches
                ));
            }
            producer
                .errors
                .check(&format!("producer {}", producer.producer), violations);
        }
        for consumer in &self.consumers {
            consumer.errors.check(&consumer.name, violations);
        }
        self.sampler.errors.check("the group sampler", violations);
        violations.extend(self.sampler.violations.iter().cloned());
        if let Some(problem) = &self.undrained {
            let producers = self
                .producers
                .iter()
                .chain(&self.history_producers)
                .map(|producer| (format!("producer {}", producer.producer), &producer.errors));
            let consumers = self
                .consumers
                .iter()
                .map(|consumer| (consumer.name.clone(), &consumer.errors));
            let stuck: Vec<String> = producers
                .chain(consumers)
                .filter_map(|(name, errors)| {
                    errors.stuck().map(|streak| format!("{name}: {streak}"))
                })
                .collect();
            violations.push(format!(
                "the readers did not drain within {DRAIN_TIMEOUT:?}: {problem}{}{}",
                if stuck.is_empty() {
                    ""
                } else {
                    "; stuck clients: "
                },
                stuck.join("; ")
            ));
        }
    }
}

/// A message id carries its producer and sequence number, so the checks can
/// account for every message without trusting the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct MessageKey {
    pub(super) producer: u32,
    pub(super) seq: u64,
}

impl MessageKey {
    pub(super) fn batch(self, batch_size: u32) -> u64 {
        self.seq / u64::from(batch_size)
    }

    /// The key's text, padded with `x` up to `payload_bytes`.
    pub(super) fn payload(self, payload_bytes: usize) -> Bytes {
        let mut text = String::with_capacity(payload_bytes);
        write!(text, "{self}").expect("writing to a String cannot fail");
        let padding = payload_bytes.saturating_sub(text.len());
        text.extend(std::iter::repeat_n('x', padding));
        Bytes::from(text)
    }

    /// Whether `payload` is what [`Self::payload`] builds, checked without
    /// building it: the readers see every message, so this runs per delivery.
    pub(super) fn payload_matches(self, payload: &[u8], payload_bytes: usize) -> bool {
        let mut prefix = PrefixMatch { rest: payload };
        if fmt::write(&mut prefix, format_args!("{self}")).is_err() {
            return false;
        }
        let text_len = payload.len() - prefix.rest.len();
        payload.len() == text_len.max(payload_bytes) && prefix.rest.iter().all(|&byte| byte == b'x')
    }
}

/// Consumes the bytes that formatted text must match, failing on the first
/// difference.
struct PrefixMatch<'a> {
    rest: &'a [u8],
}

impl fmt::Write for PrefixMatch<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let rest = self.rest.strip_prefix(text.as_bytes()).ok_or(fmt::Error)?;
        self.rest = rest;
        Ok(())
    }
}

impl fmt::Display for MessageKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "producer {} seq {}", self.producer, self.seq)
    }
}

/// The high half holds the producer plus one, because the SDK replaces a zero
/// id with a random one before it sends.
impl From<MessageKey> for u128 {
    fn from(key: MessageKey) -> Self {
        ((Self::from(key.producer) + 1) << 64) | Self::from(key.seq)
    }
}

impl TryFrom<u128> for MessageKey {
    type Error = u128;

    fn try_from(id: u128) -> Result<Self, Self::Error> {
        let producer = (id >> 64).checked_sub(1).ok_or(id)?;
        let low = id & u128::from(u64::MAX);
        Ok(Self {
            producer: u32::try_from(producer).map_err(|_| id)?,
            // The low 64 bits are the sequence number.
            seq: u64::try_from(low).expect("masked low 64 bits fit in u64"),
        })
    }
}

pub(super) fn batch_keys(
    producer: u32,
    batch: u64,
    batch_size: u32,
) -> impl Iterator<Item = MessageKey> {
    let first = batch * u64::from(batch_size);
    (first..first + u64::from(batch_size)).map(move |seq| MessageKey { producer, seq })
}

/// Why a client call returned no value.
pub(super) enum Failure {
    Iggy(IggyError),
    TimedOut,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Iggy(error) => write!(f, "{error}"),
            Self::TimedOut => write!(f, "no answer within {CALL_TIMEOUT:?}"),
        }
    }
}

pub(super) async fn call<T>(
    request: impl Future<Output = Result<T, IggyError>>,
) -> Result<T, Failure> {
    timeout(CALL_TIMEOUT, request).await.map_or_else(
        |_| Err(Failure::TimedOut),
        |result| result.map_err(Failure::Iggy),
    )
}

/// Client errors by kind. Failover produces many kinds of errors. The
/// forbidden ones mean the cluster lost committed state or rejected valid
/// credentials.
pub(super) struct ErrorTally {
    started: Instant,
    pub(super) counts: BTreeMap<&'static str, u64>,
    forbidden: Vec<String>,
    /// The failures since the last success: how many, since when, and the
    /// kind of the latest. A long streak names a client that never recovered.
    streak: Option<Streak>,
}

struct Streak {
    failures: u64,
    since: Instant,
    last: &'static str,
}

impl ErrorTally {
    pub(super) const fn new(started: Instant) -> Self {
        Self {
            started,
            counts: BTreeMap::new(),
            forbidden: Vec::new(),
            streak: None,
        }
    }

    pub(super) fn record(&mut self, failure: &Failure) {
        let kind = match failure {
            Failure::Iggy(error) => error.as_string(),
            Failure::TimedOut => CALL_TIMED_OUT,
        };
        *self.counts.entry(kind).or_default() += 1;
        if let Failure::Iggy(error) = failure
            && is_forbidden(error)
        {
            self.forbidden
                .push(format!("{} {error}", stamp(self.started)));
        }
        let streak = self.streak.get_or_insert_with(|| Streak {
            failures: 0,
            since: Instant::now(),
            last: kind,
        });
        streak.failures += 1;
        streak.last = kind;
    }

    pub(super) const fn succeeded(&mut self) {
        self.streak = None;
    }

    /// The current streak, when it has gone on for long enough to mean the
    /// client is stuck rather than riding out a fault.
    fn stuck(&self) -> Option<String> {
        self.streak
            .as_ref()
            .filter(|streak| streak.since.elapsed() >= RECOVERY_TIMEOUT)
            .map(|streak| {
                format!(
                    "{} failures in a row since {}, the last one {}",
                    streak.failures,
                    stamp_at(self.started, streak.since),
                    streak.last
                )
            })
    }

    fn check(&self, name: &str, violations: &mut Vec<String>) {
        report(
            violations,
            &format!("errors at {name} that mean lost state or rejected credentials"),
            &self.forbidden,
        );
    }
}

const fn is_forbidden(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::StreamIdNotFound(_)
            | IggyError::StreamNameNotFound(_)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..)
            | IggyError::ConsumerGroupIdNotFound(..)
            | IggyError::ConsumerGroupNameNotFound(..)
            | IggyError::InvalidCredentials
            | IggyError::Unauthorized
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_boundary_keys_when_round_tripping_message_id_should_preserve_producer_and_seq() {
        let cases = [
            MessageKey {
                producer: 0,
                seq: 0,
            },
            MessageKey {
                producer: 0,
                seq: 1,
            },
            MessageKey {
                producer: 0,
                seq: u64::MAX,
            },
            MessageKey {
                producer: u32::MAX,
                seq: 0,
            },
            MessageKey {
                producer: u32::MAX,
                seq: u64::MAX,
            },
            MessageKey {
                producer: 42,
                seq: 9_876_543_210,
            },
        ];
        for key in cases {
            let encoded = u128::from(key);
            assert_ne!(encoded, 0, "encoded id for {key:?} must stay nonzero");
            let decoded = MessageKey::try_from(encoded).expect("valid encoded key must decode");
            assert_eq!(decoded, key, "round trip mismatch for {key:?}");
            let payload = key.payload(64);
            assert!(
                decoded.payload_matches(&payload, 64),
                "payload mismatch for {key:?}"
            );
        }
    }

    #[test]
    fn given_malformed_message_ids_when_decoding_should_reject_without_panicking() {
        let malformed = [
            0u128,
            u128::from(u64::MAX),
            (u128::from(u32::MAX) + 2) << 64,
            ((u128::from(u32::MAX) + 2) << 64) | u128::from(u64::MAX),
            u128::MAX,
        ];
        for id in malformed {
            assert_eq!(
                MessageKey::try_from(id),
                Err(id),
                "malformed id {id:#x} must be rejected"
            );
        }
    }
}
