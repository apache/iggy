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

//! Measures background sends of an `IggyProducer` against a stub server on a local TCP port:
//! the time per send until the last one is queued (admission), and until the server confirmed
//! all of them and the producer shut down (total). Prints CSV. Each round gives the mean time per
//! send, and the columns show the quartiles of the rounds, not of single sends.
//!
//! `cargo bench` passes `--bench`, which enables the full benchmark. Without it, as in
//! `cargo test --all-targets`, each case runs one warmup and one measured round with the
//! default send count. Ignore the timings from these smoke tests.
//!
//! When running the binary directly, pass `--bench` after the optional send count, for example
//! `background_producer 4000 --bench`.
//!
//! In a full benchmark, the first argument sets the number of sends, a positive multiple of 4000.
//! An argument that fails to parse, such as `8_000`, selects the default. A count that is too large
//! fails the run: each sample has to end within 30 seconds, and the messages of a round have to be
//! ready within 5 seconds, after which the client looks up its idle routes again.
//!
//! Each message has a payload of 256 bytes. The client sets `TCP_NODELAY`, which the SDK leaves
//! off by default.
//!
//! Admission includes the time that a send waits for a place in the queue of the worker or in the
//! 32 MiB buffer. How many sends wait depends on the case and on the number of sends, so compare
//! admission only within one case and for one number of sends. Compare totals only for one number
//! of sends too, because all messages of a round are in memory before its time starts.
//!
//! The `fixed` cases send to one partition with a fixed number of sends per write. The keyed
//! cases send one message each with the default configuration, with a new key per send or with
//! one key per partition. They run again with a quarter of the sends and a server that asks the
//! runtime for a delay of 1 ms before each reply. The delay can take longer, without a limit, so
//! the last column shows how long it really was. The delays of several writes overlap, so do not
//! subtract it from the total.
//!
//! The sends of a keyed case fill whole batches. If the linger time flushes one early, the last
//! batch can stay partial, and the total then includes its linger time, less what overlaps other
//! work. The producer asks for 1 ms, but that wait can take longer too. More sends reduce its
//! share. The main thread sends, so with `two_workers` the client uses three threads.

mod support;

use iggy::prelude::{
    BackgroundConfig, IggyClient, IggyDuration, IggyMessage, Partitioning, SendMessagesResponse,
};
use iggy_common::calculate_32;
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::stub_server::{STREAM, StubServer, TOPIC};
use support::{Failures, benchmark_sends, connect, message, nanos_per_send, quartiles};
use tokio::runtime::{Builder, Runtime};
use tokio::time::timeout;

const DEFAULT_SENDS: usize = 8_000;
const DELAYED_SENDS_DIVISOR: usize = 4;
/// Fills every batch of 1000 sends, the default, also in the delayed cases.
const SENDS_MULTIPLE: usize = 1_000 * DELAYED_SENDS_DIVISOR;
const REPLY_DELAY: Duration = Duration::from_millis(1);
const BENCHMARK_ROUNDS: Rounds = Rounds {
    warmup: 3,
    measured: 20,
};
const SMOKE_TEST_ROUNDS: Rounds = Rounds {
    warmup: 1,
    measured: 1,
};
const SAMPLE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
struct Rounds {
    warmup: usize,
    measured: usize,
}

#[derive(Clone, Copy)]
enum Workload {
    /// Every send names partition 0, and each write takes `batch_length` sends.
    Fixed {
        messages: usize,
        batch_length: usize,
    },
    UniqueKeys,
    KeyPerPartition,
}

#[derive(Clone, Copy)]
struct Case {
    workload: Workload,
    partitions: u32,
    reply_delay: Duration,
    sends: usize,
}

struct PreparedSend {
    messages: Vec<IggyMessage>,
    partitioning: Arc<Partitioning>,
}

struct Sample {
    admission: Duration,
    total: Duration,
    writes: u32,
    /// The mean over the writes.
    reply_delay: Duration,
}

#[expect(clippy::expect_used, reason = "a benchmark needs its runtime")]
fn main() {
    let (sends, rounds) = benchmark_sends(DEFAULT_SENDS, SENDS_MULTIPLE)
        .map_or((DEFAULT_SENDS, SMOKE_TEST_ROUNDS), |sends| {
            (sends, BENCHMARK_ROUNDS)
        });
    println!(
        "runtime, workload, partitions, messages_per_send, reply_delay_us, sends, \
         admission_ns_p25, admission_ns_p50, admission_ns_p75, \
         total_ns_p25, total_ns_p50, total_ns_p75, writes_p50, measured_delay_us_p50"
    );
    for (name, mut builder) in [
        ("current_thread", Builder::new_current_thread()),
        ("two_workers", Builder::new_multi_thread()),
    ] {
        for case in cases(sends) {
            let runtime = builder
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("a runtime");
            measure(name, &runtime, case, rounds);
        }
    }
}

fn cases(sends: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    for messages in [1, 10, 100] {
        for batch_length in [1, 32] {
            cases.push(Case {
                workload: Workload::Fixed {
                    messages,
                    batch_length,
                },
                partitions: 1,
                reply_delay: Duration::ZERO,
                sends,
            });
        }
    }
    for workload in [Workload::UniqueKeys, Workload::KeyPerPartition] {
        for partitions in [8, 64] {
            for (reply_delay, case_sends) in [
                (Duration::ZERO, sends),
                (REPLY_DELAY, sends / DELAYED_SENDS_DIVISOR),
            ] {
                cases.push(Case {
                    workload,
                    partitions,
                    reply_delay,
                    sends: case_sends,
                });
            }
        }
    }
    cases
}

#[expect(clippy::expect_used, reason = "a sample that hangs fails the run")]
fn measure(runtime_name: &str, runtime: &Runtime, case: Case, rounds: Rounds) {
    let server = StubServer::start(case.partitions, case.reply_delay);
    let samples: Vec<Sample> = runtime.block_on(async {
        let client = connect(&server).await;
        let mut samples = Vec::with_capacity(rounds.measured);
        for round in 0..rounds.warmup + rounds.measured {
            let warms_up = round < rounds.warmup;
            // Only a warmup checks the ids, because the server would add the time to read them.
            let sample = timeout(SAMPLE_TIMEOUT, case.run(&server, &client, warms_up))
                .await
                .expect("the producer delivers in time");
            if !warms_up {
                samples.push(sample);
            }
        }
        samples
    });
    let per_send = |duration: fn(&Sample) -> Duration| {
        quartiles(
            samples
                .iter()
                .map(|sample| nanos_per_send(duration(sample), case.sends)),
        )
    };
    let admission = per_send(|sample| sample.admission);
    let total = per_send(|sample| sample.total);
    let [_, writes, _] = quartiles(samples.iter().map(|sample| f64::from(sample.writes)));
    let [_, measured_delay, _] = quartiles(
        samples
            .iter()
            .map(|sample| sample.reply_delay.as_secs_f64() * 1e6),
    );
    println!(
        "{runtime_name}, {}, {}, {}, {}, {}, {:.0}, {:.0}, {:.0}, {:.0}, {:.0}, {:.0}, {writes:.0}, \
         {measured_delay:.0}",
        case.workload.name(),
        case.partitions,
        case.workload.messages(),
        case.reply_delay.as_micros(),
        case.sends,
        admission[0],
        admission[1],
        admission[2],
        total[0],
        total[1],
        total[2],
    );
}

impl Workload {
    fn name(self) -> String {
        match self {
            Self::Fixed { batch_length, .. } => format!("fixed_{batch_length}_per_write"),
            Self::UniqueKeys => "unique_keys".to_owned(),
            Self::KeyPerPartition => "key_per_partition".to_owned(),
        }
    }

    const fn messages(self) -> usize {
        match self {
            Self::Fixed { messages, .. } => messages,
            Self::UniqueKeys | Self::KeyPerPartition => 1,
        }
    }

    fn config(self, failures: Failures) -> BackgroundConfig {
        let builder = BackgroundConfig::builder().error_callback(Arc::new(Box::new(failures)));
        match self {
            Self::Fixed { batch_length, .. } => builder
                .batch_length(batch_length)
                // Zero also keeps a worker from merging the writes that wait for a partition.
                .batch_size(0)
                .linger_time(IggyDuration::new_from_secs(60))
                .build(),
            Self::UniqueKeys | Self::KeyPerPartition => builder.build(),
        }
    }
}

impl Case {
    #[expect(clippy::expect_used, reason = "the server accepts every write")]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the shutdown takes the producer, and the time ends right after it"
    )]
    async fn run(self, server: &StubServer, client: &IggyClient, checks_ids: bool) -> Sample {
        let (sends, expected) = self.sends();
        let messages = self.sends * self.workload.messages();
        let failures = Failures::default();
        let config = self.workload.config(failures.clone());
        assert!(
            self.sends.is_multiple_of(config.batch_length),
            "the sends fill whole batches"
        );
        let producer = client
            .producer(STREAM, TOPIC)
            .expect("valid names")
            .background(config)
            .build();
        // Waits for the server, so that the worker of the producer starts before the time does.
        producer.init().await.expect("the topic exists");
        // After the initialization, which looks up the topic.
        server.expect(messages, checks_ids);

        let started = Instant::now();
        for send in sends {
            let _: SendMessagesResponse = producer
                .send_with_partitioning(send.messages, Some(send.partitioning))
                .await
                .expect("a queued send");
        }
        let admission = started.elapsed();
        // A shutdown merges the sends that still wait, whatever the batch length is.
        server.complete().await;
        producer.shutdown().await;
        let total = started.elapsed();

        let received = server.take_received();
        assert_eq!(failures.count(), 0, "a write failed");
        assert_eq!(
            received.lookups, 0,
            "the client looked up a route again, the sends must be ready within 5 seconds"
        );
        for (count, ids) in received.messages.iter().zip(&expected) {
            assert_eq!(*count, ids.len() as u64, "each partition gets its messages");
        }
        if let Workload::Fixed { batch_length, .. } = self.workload {
            let write_size = batch_length * self.workload.messages();
            for (index, size) in received.write_sizes.iter().enumerate() {
                assert_eq!(*size as usize, write_size, "the messages of write {index}");
            }
        }
        if checks_ids {
            // Not `assert_eq`, which would print every id.
            assert!(
                received.ids == Some(expected),
                "each partition gets its own messages in order"
            );
        }
        let writes = u32::try_from(received.write_sizes.len()).expect("a write per send at most");
        Sample {
            admission,
            total,
            writes,
            reply_delay: received.reply_delay / writes,
        }
    }

    /// The sends, and the message ids that each partition gets from them.
    fn sends(self) -> (Vec<PreparedSend>, Vec<Vec<u128>>) {
        let mut expected = vec![Vec::new(); self.partitions as usize];
        let keys: Vec<Partitioning> = (0..self.partitions)
            .map(|partition_id| key_of(partition_id, self.partitions))
            .collect();
        let mut next_id = 0;
        let sends = (0..self.sends)
            .map(|index| {
                let (partitioning, partition_id) = match self.workload {
                    Workload::Fixed { .. } => (Partitioning::partition_id(0), 0),
                    Workload::UniqueKeys => {
                        let key = Partitioning::messages_key_u64(index as u64);
                        let partition_id = partition_of(&key, self.partitions) as usize;
                        (key, partition_id)
                    }
                    Workload::KeyPerPartition => {
                        let partition_id = index % keys.len();
                        (keys[partition_id].clone(), partition_id)
                    }
                };
                let messages = (0..self.workload.messages())
                    .map(|_| {
                        next_id += 1;
                        expected[partition_id].push(next_id);
                        message(next_id)
                    })
                    .collect();
                PreparedSend {
                    messages,
                    partitioning: Arc::new(partitioning),
                }
            })
            .collect();
        (sends, expected)
    }
}

/// The first key that maps to `partition_id`.
#[expect(clippy::expect_used, reason = "the hash reaches every partition")]
fn key_of(partition_id: u32, partitions: u32) -> Partitioning {
    (0..u64::MAX)
        .map(Partitioning::messages_key_u64)
        .find(|key| partition_of(key, partitions) == partition_id)
        .expect("a key for each partition")
}

fn partition_of(key: &Partitioning, partitions: u32) -> u32 {
    calculate_32(&key.value) % partitions
}
