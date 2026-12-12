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

//! Load test of a two-topic pipeline on a local cluster. Producers write an
//! input topic at a fixed rate, one worker per partition moves each message
//! to an output topic, and `FANOUT` readers each read every output
//! partition. It prints latency histograms and rates as JSON lines.
//! Environment variables such as `NODES`, `PARTITIONS` and `INPUT_RATE` set
//! the workload.

#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "the example stops at the first broken assumption, discards the results that it does not check and reuses names for each step"
)]

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::time::Duration;

use futures::FutureExt;
use iggy::prelude::*;
use integration::harness::{
    TestBinary, TestHarness, TestServerConfig, backup_commit_budget, partition_primary,
    wait_for_topic,
};
use serde_json::json;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout};

const STREAM: u32 = 0;
const INPUT: u32 = 0;
const OUTPUT: u32 = 1;
const HEADER: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Single,
    Batch,
    Drain,
}

#[derive(Clone, Copy, Debug)]
struct Workload {
    partitions: u32,
    rate: u64,
    fanout: usize,
    input_bytes: usize,
    output_bytes: usize,
    batch_limit: usize,
    warmup: u64,
    duration: u64,
    mode: Mode,
}

fn number(name: &str, default: usize) -> usize {
    env::var(name).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("invalid {name}: {value}"))
    })
}

impl Workload {
    fn from_env() -> Self {
        let output_bytes = number("OUTPUT_BYTES", 1024);
        let mode = match env::var("BATCH_MODE").as_deref().unwrap_or("batch") {
            "single" => Mode::Single,
            "batch" => Mode::Batch,
            "drain" => Mode::Drain,
            value => panic!("unknown BATCH_MODE {value}"),
        };
        let settings = Self {
            partitions: number("PARTITIONS", 12).try_into().unwrap(),
            rate: number("INPUT_RATE", 1000) as u64,
            fanout: number("FANOUT", 2),
            input_bytes: number("INPUT_BYTES", 100),
            output_bytes,
            batch_limit: Self::output_limit(
                number("BATCH_MESSAGES", 64),
                number("BATCH_BYTES", 1 << 20),
                output_bytes,
            ),
            warmup: number("WARMUP_SECONDS", 2) as u64,
            duration: number("MEASURE_SECONDS", 5) as u64,
            mode,
        };
        assert!(settings.partitions > 0 && settings.fanout > 0 && settings.rate > 0);
        assert!(settings.input_bytes >= HEADER && output_bytes >= HEADER);
        assert!(settings.duration > 0);
        settings
    }

    fn output_limit(messages: usize, payload_budget: usize, payload_size: usize) -> usize {
        assert!(payload_size > 0);
        let limit = messages.min(payload_budget / payload_size);
        assert!(limit > 0, "the output batch must fit at least one message");
        limit
    }

    fn count(self, partition: u32) -> u64 {
        let total = (self.warmup + self.duration) * self.rate;
        total
            .saturating_sub(u64::from(partition))
            .div_ceil(u64::from(self.partitions))
    }

    fn ordinal(self, partition: u32, sequence: u64) -> u64 {
        sequence * u64::from(self.partitions) + u64::from(partition)
    }

    fn measured(self, origin_us: u64) -> bool {
        (self.warmup * 1_000_000..(self.warmup + self.duration) * 1_000_000).contains(&origin_us)
    }
}

#[derive(Default)]
struct Histogram {
    bins: BTreeMap<u64, u64>,
    maximum: u64,
}

#[derive(Default)]
struct Samples {
    latency: BTreeMap<&'static str, Histogram>,
    input_acknowledgements: u64,
    output_acknowledgements: u64,
    fanout_deliveries: u64,
}

impl Samples {
    fn record(&mut self, stage: &'static str, micros: u64) {
        let width = (micros.checked_ilog2().map_or(1, |bits| 1u64 << bits) / 32).max(1);
        let high = (micros / width) * width + width - 1;
        let histogram = self.latency.entry(stage).or_default();
        histogram.maximum = histogram.maximum.max(micros);
        *histogram.bins.entry(high).or_default() += 1;
    }

    fn merge(&mut self, other: &Self) {
        self.input_acknowledgements += other.input_acknowledgements;
        self.output_acknowledgements += other.output_acknowledgements;
        self.fanout_deliveries += other.fanout_deliveries;
        for (stage, source) in &other.latency {
            let target = self.latency.entry(stage).or_default();
            target.maximum = target.maximum.max(source.maximum);
            for (bound, count) in &source.bins {
                *target.bins.entry(*bound).or_default() += count;
            }
        }
    }

    fn summary(&self) -> serde_json::Value {
        let mut metrics = BTreeMap::new();
        for (stage, histogram) in &self.latency {
            let bins = &histogram.bins;
            let count: u64 = bins.values().sum();
            let quantile = |percent: u64| {
                let rank = (count * percent).div_ceil(100);
                let mut cumulative = 0;
                let bound = bins
                    .iter()
                    .find(|(_, n)| {
                        cumulative += *n;
                        cumulative >= rank
                    })
                    .unwrap()
                    .0;
                histogram.maximum.min(*bound)
            };
            metrics.insert(stage, json!({"samples":count, "p50_us":quantile(50u64), "p90_us":quantile(90u64), "p99_us":quantile(99u64), "max_us":histogram.maximum}));
        }
        json!(metrics)
    }
}

fn micros(start: Instant) -> u64 {
    start.elapsed().as_micros().try_into().unwrap()
}

fn message(size: usize, ordinal: u64, origin: u64) -> IggyMessage {
    let mut payload = vec![0; size];
    for (field, value) in payload[..HEADER]
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip([ordinal, origin])
    {
        field.copy_from_slice(&value.to_le_bytes());
    }
    IggyMessage::builder()
        .payload(payload.into())
        .build()
        .unwrap()
}

fn fields(message: &IggyMessage) -> [u64; 3] {
    std::array::from_fn(|index| {
        u64::from_le_bytes(
            message.payload[index * 8..index * 8 + 8]
                .try_into()
                .unwrap(),
        )
    })
}

async fn read_from(
    client: &IggyClient,
    topic: u32,
    partitions: impl IntoIterator<Item = u32>,
    name: String,
) -> PartitionReader {
    client
        .reader(
            &Identifier::numeric(STREAM).unwrap(),
            &Identifier::numeric(topic).unwrap(),
            &Consumer::new(Identifier::named(&name).unwrap()),
        )
        .partitions(partitions)
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap()
}

async fn send(client: &IggyClient, topic: u32, partition: u32, batch: &mut [IggyMessage]) {
    client
        .send_messages(
            &Identifier::numeric(STREAM).unwrap(),
            &Identifier::numeric(topic).unwrap(),
            &Partitioning::partition_id(partition),
            batch,
        )
        .await
        .unwrap_or_else(|error| {
            panic!("unresolved write to topic {topic} partition {partition}: {error}")
        });
}

async fn start(mut signal: watch::Receiver<Option<Instant>>) -> Instant {
    *signal
        .wait_for(Option::is_some)
        .await
        .unwrap()
        .as_ref()
        .unwrap()
}

async fn producer(
    client: IggyClient,
    partition: u32,
    work: Workload,
    signal: watch::Receiver<Option<Instant>>,
) -> Samples {
    let clock = start(signal).await;
    let mut samples = Samples::default();
    for seq in 0..work.count(partition) {
        let ordinal = work.ordinal(partition, seq);
        #[expect(
            clippy::cast_precision_loss,
            reason = "the schedule is a pacing estimate, and each cast rounds by less than one part in 2^52"
        )]
        let scheduled = Duration::from_secs_f64(ordinal as f64 / work.rate as f64);
        sleep_until(clock + scheduled).await;
        let origin = micros(clock);
        let mut batch = [message(work.input_bytes, ordinal, origin)];
        send(&client, INPUT, partition, &mut batch).await;
        let ack = micros(clock);
        samples.input_acknowledgements += u64::from(work.measured(ack));
        let due = u64::try_from(scheduled.as_micros()).unwrap();
        if work.measured(due) {
            samples.record("producer_schedule_delay", origin.saturating_sub(due));
        }
        if work.measured(origin) {
            samples.record("input_ack", ack - origin);
        }
    }
    samples
}

struct InputBatch {
    messages: std::vec::IntoIter<IggyMessage>,
    received: u64,
}

impl InputBatch {
    fn new(batch: PolledMessages, received: u64) -> Self {
        Self {
            messages: batch.messages.into_iter(),
            received,
        }
    }

    fn take_ready<E>(
        &mut self,
        limit: usize,
        drain: bool,
        mut next_ready: impl FnMut() -> Result<Option<Self>, E>,
        mut take: impl FnMut(IggyMessage, u64),
    ) -> Result<(), E> {
        for _ in 0..limit {
            if self.messages.len() == 0 {
                if !drain {
                    break;
                }
                let Some(next) = next_ready()? else { break };
                *self = next;
            }
            take(
                self.messages
                    .next()
                    .expect("reader returns a nonempty batch"),
                self.received,
            );
        }
        Ok(())
    }
}

async fn worker(
    client: IggyClient,
    mut reader: PartitionReader,
    partition: u32,
    work: Workload,
    signal: watch::Receiver<Option<Instant>>,
) -> Samples {
    let clock = start(signal).await;
    let mut samples = Samples::default();
    let mut consumed = 0;
    let mut pending = InputBatch {
        messages: Vec::new().into_iter(),
        received: 0,
    };
    let mut output = Vec::with_capacity(work.batch_limit);
    while consumed < work.count(partition) {
        if pending.messages.len() == 0 {
            pending = InputBatch::new(reader.next().await.unwrap(), micros(clock));
        }
        let started = micros(clock);
        let mut measured_messages = 0;
        pending
            .take_ready(
                if work.mode == Mode::Single {
                    1
                } else {
                    work.batch_limit
                },
                work.mode == Mode::Drain,
                || {
                    reader
                        .next()
                        .now_or_never()
                        .transpose()
                        .map_err(Box::new)
                        .map(|batch| batch.map(|batch| InputBatch::new(batch, micros(clock))))
                },
                |input, received| {
                    let [ordinal, origin, _] = fields(&input);
                    assert_eq!(
                        ordinal,
                        work.ordinal(partition, consumed),
                        "input sequence on partition {partition}"
                    );
                    consumed += 1;
                    if work.measured(origin) {
                        samples.record("input_to_worker", received - origin);
                        measured_messages += 1;
                    }
                    output.push(message(work.output_bytes, ordinal, origin));
                },
            )
            .unwrap();
        let forwarded = micros(clock);
        for output_message in &mut output {
            // Complete the timestamp in the owned payload before sending it.
            let mut payload = std::mem::take(&mut output_message.payload)
                .try_into_mut()
                .unwrap();
            payload[16..24].copy_from_slice(&forwarded.to_le_bytes());
            output_message.payload = payload.freeze();
        }
        let send_start = micros(clock);
        send(&client, OUTPUT, partition, &mut output).await;
        let ack = micros(clock);
        if work.measured(ack) {
            samples.output_acknowledgements += output.len() as u64;
        }
        if measured_messages > 0 {
            samples.record("processing_per_write", send_start - started);
            samples.record("output_ack_per_write", ack - send_start);
        }
        output.clear();
    }
    reader.close().await.unwrap();
    samples
}

async fn consumer(
    mut reader: PartitionReader,
    work: Workload,
    signal: watch::Receiver<Option<Instant>>,
) -> Vec<(u32, Samples)> {
    let clock = start(signal).await;
    let mut samples: Vec<_> = (0..work.partitions)
        .map(|id| (id, Samples::default()))
        .collect();
    let mut offsets = vec![0; samples.len()];
    let total = (work.warmup + work.duration) * work.rate;
    let mut received = 0;
    while received < total {
        let batch = reader.next().await.unwrap();
        let now = micros(clock);
        let partition = batch.partition_id as usize;
        let next = &mut offsets[partition];
        if work.measured(now) {
            samples[partition].1.fanout_deliveries += batch.messages.len() as u64;
        }
        for msg in batch.messages {
            let [ordinal, origin, forwarded] = fields(&msg);
            assert_eq!(
                ordinal,
                work.ordinal(batch.partition_id, *next),
                "output sequence on partition {partition}"
            );
            *next += 1;
            received += 1;
            if work.measured(origin) {
                samples[partition].1.record("end_to_end", now - origin);
                samples[partition]
                    .1
                    .record("output_to_consumer", now - forwarded);
            }
        }
    }
    for (partition, seen) in offsets.into_iter().enumerate() {
        assert_eq!(seen, work.count(u32::try_from(partition).unwrap()));
    }
    reader.close().await.unwrap();
    samples
}

#[tokio::main]
async fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let work = Workload::from_env();
    let nodes = number("NODES", 3);
    let mut harness = start_cluster(nodes).await;
    let admin = harness.root_client().await.unwrap();
    let primaries = create_topics(&admin, work).await;
    for node in 0..nodes {
        eprintln!("node {node} pid {:?}", harness.node(node).pid());
    }
    let (begin, signal) = watch::channel(None);
    let mut actors = spawn_actors(&harness, work, &signal).await;
    let clock = Instant::now();
    begin.send_replace(Some(clock));
    let mut partitions = BTreeMap::<u32, Samples>::new();
    timeout(
        Duration::from_secs(work.warmup + work.duration + number("DRAIN_SECONDS", 60) as u64),
        async {
            while let Some(done) = actors.join_next().await {
                for (partition, result) in done.unwrap() {
                    partitions.entry(partition).or_default().merge(&result);
                }
            }
        },
    )
    .await
    .expect("pipeline exceeded its drain deadline");
    let completed = clock.elapsed().as_secs_f64();
    let mut aggregate = Samples::default();
    for (partition, samples) in partitions {
        aggregate.merge(&samples);
        println!(
            "{}",
            json!({"partition":partition, "stages": samples.summary()})
        );
    }
    verify_topics(&admin, &harness, work, &primaries).await;
    print_summary(work, &aggregate, completed);
    harness.stop().await.unwrap();
}

/// A started cluster of `nodes` nodes with `SHARDS` shards each.
async fn start_cluster(nodes: usize) -> TestHarness {
    let shards = number("SHARDS", 4);
    let server = TestServerConfig::builder()
        .extra_envs(HashMap::from([(
            "IGGY_SHARDING_CPU_ALLOCATION".into(),
            shards.to_string(),
        )]))
        .maybe_executable_path(env::var("SERVER_BINARY").ok())
        .build();
    let mut harness = TestHarness::builder()
        .cluster_nodes(nodes)
        .server(server)
        .build()
        .unwrap();
    harness.start().await.unwrap();
    harness
}

/// Creates the stream and both topics, and returns the primary of each
/// `(topic, partition)`.
async fn create_topics(admin: &IggyClient, work: Workload) -> BTreeMap<(u32, u32), u8> {
    let stream = admin
        .create_stream("pipeline", &StreamCreateOptions::default())
        .await
        .unwrap();
    assert_eq!(stream.id, STREAM);
    let mut primaries = BTreeMap::new();
    for (name, id) in [("input", INPUT), ("output", OUTPUT)] {
        let topic = admin
            .create_topic(
                &Identifier::numeric(STREAM).unwrap(),
                name,
                &TopicCreateOptions {
                    partitions_count: Some(work.partitions),
                    ..TopicCreateOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(topic.id, id);
        for partition in 0..work.partitions {
            let primary = partition_primary(
                admin,
                &Identifier::numeric(STREAM).unwrap(),
                &Identifier::numeric(id).unwrap(),
                partition,
            )
            .await
            .unwrap();
            primaries.insert((id, partition), primary);
            println!(
                "{}",
                json!({"topic":name,"partition":partition,"primary":primary})
            );
        }
    }
    primaries
}

/// A producer and a worker per input partition and `fanout` readers of the
/// output, each on its own client, all waiting for `signal`.
async fn spawn_actors(
    harness: &TestHarness,
    work: Workload,
    signal: &watch::Receiver<Option<Instant>>,
) -> JoinSet<Vec<(u32, Samples)>> {
    let mut actors = JoinSet::new();
    for partition in 0..work.partitions {
        let client = harness.root_client().await.unwrap();
        let go = signal.clone();
        actors.spawn(async move { vec![(partition, producer(client, partition, work, go).await)] });
        let client = harness.root_client().await.unwrap();
        let reader = read_from(&client, INPUT, [partition], format!("worker-{partition}")).await;
        let go = signal.clone();
        actors.spawn(async move {
            vec![(partition, worker(client, reader, partition, work, go).await)]
        });
    }
    for copy in 0..work.fanout {
        let client = harness.root_client().await.unwrap();
        let reader = read_from(
            &client,
            OUTPUT,
            0..work.partitions,
            format!("fanout-{copy}"),
        )
        .await;
        actors.spawn(consumer(reader, work, signal.clone()));
    }
    actors
}

/// Both topics hold every message, and no partition changed its primary.
async fn verify_topics(
    admin: &IggyClient,
    harness: &TestHarness,
    work: Workload,
    primaries: &BTreeMap<(u32, u32), u8>,
) {
    for id in [INPUT, OUTPUT] {
        let stream = Identifier::numeric(STREAM).unwrap();
        let topic = Identifier::numeric(id).unwrap();
        let state = wait_for_topic(
            admin,
            &stream,
            &topic,
            backup_commit_budget(harness),
            |topic| {
                topic
                    .partitions
                    .iter()
                    .all(|partition| partition.messages_count == work.count(partition.id))
            },
        )
        .await;
        assert_eq!(state.partitions.len(), work.partitions as usize);
        for partition in state.partitions {
            assert_eq!(partition.messages_count, work.count(partition.id));
            let primary = partition_primary(admin, &stream, &topic, partition.id)
                .await
                .unwrap();
            assert_eq!(primary, primaries[&(id, partition.id)], "primary changed");
        }
    }
}

/// Prints the totals and rates of the run as one JSON line.
#[expect(
    clippy::cast_precision_loss,
    reason = "the rates are report figures, and each cast rounds a count by less than one part in 2^52"
)]
fn print_summary(work: Workload, aggregate: &Samples, completed: f64) {
    let total = (work.warmup + work.duration) * work.rate;
    let measured = aggregate
        .latency
        .get("input_ack")
        .map_or_default(|histogram| histogram.bins.values().sum::<u64>());
    let seconds = work.duration as f64;
    println!(
        "{}",
        json!({
            "workload": format!("{work:?}"),
            "aggregate": aggregate.summary(),
            "input_committed": total,
            "output_committed": total,
            "fanout_received": total * work.fanout as u64,
            "missing": 0,
            "duplicates": 0,
            "reorders": 0,
            "unresolved_writes": 0,
            "final_lag": 0,
            "requested_messages_s": work.rate,
            "actual_input_starts_s": measured as f64 / seconds,
            "input_acks_s": aggregate.input_acknowledgements as f64 / seconds,
            "output_acks_s": aggregate.output_acknowledgements as f64 / seconds,
            "fanout_deliveries_s": aggregate.fanout_deliveries as f64 / seconds,
            "all_input_drained_s": total as f64 / completed,
            "completion_seconds_including_drain": completed
        })
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    fn batch(first: u64, count: u64) -> InputBatch {
        InputBatch {
            messages: (first..first + count)
                .map(|seq| message(HEADER, seq, 0))
                .collect::<Vec<_>>()
                .into_iter(),
            received: first,
        }
    }

    #[test]
    fn given_a_sample_below_its_bucket_upper_bound_when_merging_should_keep_the_exact_maximum() {
        let mut first = Samples::default();
        first.record("ack", 1024);
        let mut second = Samples::default();
        second.record("ack", 1030);
        first.merge(&second);
        let result = first.summary();
        assert_eq!(result["ack"]["max_us"], 1030);
        assert_eq!(result["ack"]["p99_us"], 1030);
    }

    #[test]
    fn given_fixed_output_messages_when_capping_a_write_should_respect_both_limits() {
        assert_eq!(Workload::output_limit(3, 4096, 1024), 3);
        assert_eq!(Workload::output_limit(4, 3072, 1024), 3);
        assert_eq!(Workload::output_limit(4, 3071, 1024), 2);
    }

    #[test]
    #[should_panic(expected = "the output batch must fit at least one message")]
    fn given_a_budget_smaller_than_one_message_when_building_should_reject_it() {
        Workload::output_limit(1, 1023, 1024);
    }

    #[test]
    fn given_ready_batches_when_draining_should_preserve_the_remainder_and_stop_on_pending() {
        let mut current = batch(0, 2);
        let mut ready = VecDeque::from([batch(2, 4), batch(6, 1)]);
        let mut taken = Vec::new();
        current
            .take_ready(
                3,
                true,
                || Ok::<_, ()>(ready.pop_front()),
                |msg, received| taken.push((fields(&msg)[0], received)),
            )
            .unwrap();
        assert_eq!(taken, [(0, 0), (1, 0), (2, 2)]);
        taken.clear();
        current
            .take_ready(
                5,
                true,
                || Ok::<_, ()>(ready.pop_front()),
                |msg, received| taken.push((fields(&msg)[0], received)),
            )
            .unwrap();
        assert_eq!(taken, [(3, 2), (4, 2), (5, 2), (6, 6)]);
    }

    #[test]
    fn given_a_returned_batch_when_drain_is_disabled_should_never_poll_the_next_batch() {
        let mut current = batch(0, 1);
        current
            .take_ready::<()>(4, false, || panic!("polled for another batch"), |_, _| {})
            .unwrap();
    }

    #[test]
    fn given_a_reader_error_when_draining_should_report_it_after_the_taken_messages() {
        let mut current = batch(0, 2);
        let mut taken = Vec::new();
        assert!(
            current
                .take_ready(3, true, || Err(()), |msg, _| taken.push(fields(&msg)[0]))
                .is_err()
        );
        assert_eq!(taken, [0, 1]);
    }
}
