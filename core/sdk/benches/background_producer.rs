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
//! all of them and the producer shut down (total). Prints CSV. The first argument sets the number
//! of sends, a positive multiple of 4000. Two limits apply to that number: each sample has to end
//! within 30 seconds, and the messages of a round have to be ready within 5 seconds, after which
//! the client looks up its idle routes again and the run fails.
//!
//! Each message has a payload of 256 bytes. The client sets `TCP_NODELAY`, which the SDK leaves
//! off by default.
//!
//! An unoptimized build, such as that of `cargo test --all-targets`, only checks that every case
//! works: it measures a single round, so do not compare its times.
//!
//! Admission includes the time that a send waits for a place in the queue of the worker or in the
//! 32 MiB buffer. How many sends wait depends on the case and on the number of sends, so compare
//! admission only within one case and for one number of sends.
//!
//! The `fixed` cases send to one partition with a fixed number of sends per write. The keyed
//! cases send one message each with the default configuration, with a new key per send or with
//! one key per partition. They run again with a quarter of the sends and a server that asks the
//! runtime for a delay of 1 ms before each reply. The delay can take longer, without a limit.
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
use support::{Failures, connect, message, nanos_per_send, quartiles, sends_argument};
use tokio::runtime::{Builder, Runtime};
use tokio::time::timeout;

const DEFAULT_SENDS: usize = 8_000;
/// Fills every write of the `fixed` cases, and every batch of 1000 sends, the default, of the keyed
/// cases, also of the delayed ones.
const SENDS_MULTIPLE: usize = 4_000;
const DELAYED_SENDS_DIVISOR: usize = 4;
const REPLY_DELAY: Duration = Duration::from_millis(1);
/// The rounds before the measured ones, and the measured ones.
const WARMUP_ROUNDS: usize = if cfg!(debug_assertions) { 1 } else { 3 };
const ROUNDS: usize = if cfg!(debug_assertions) { 1 } else { 20 };
const SAMPLE_TIMEOUT: Duration = Duration::from_secs(30);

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
    writes: u64,
}

#[expect(clippy::expect_used, reason = "a benchmark needs its runtime")]
fn main() {
    let sends = sends_argument(DEFAULT_SENDS, SENDS_MULTIPLE);
    println!(
        "runtime, workload, partitions, messages_per_send, reply_delay_us, sends, \
         admission_ns_p25, admission_ns_p50, admission_ns_p75, \
         total_ns_p25, total_ns_p50, total_ns_p75, writes_p50"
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
            measure(name, &runtime, case);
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
fn measure(runtime_name: &str, runtime: &Runtime, case: Case) {
    let server = StubServer::start(case.partitions, case.reply_delay);
    let samples: Vec<Sample> = runtime.block_on(async {
        let client = connect(&server, case.partitions).await;
        let mut samples = Vec::with_capacity(ROUNDS);
        for round in 0..WARMUP_ROUNDS + ROUNDS {
            let sample = timeout(SAMPLE_TIMEOUT, case.run(&server, &client, round == 0))
                .await
                .expect("the producer delivers in time");
            if round >= WARMUP_ROUNDS {
                samples.push(sample);
            }
        }
        samples
    });
    let admission = quartiles(
        samples
            .iter()
            .map(|sample| nanos_per_send(sample.admission, case.sends)),
    );
    let total = quartiles(
        samples
            .iter()
            .map(|sample| nanos_per_send(sample.total, case.sends)),
    );
    let [_, writes, _] = quartiles(samples.iter().map(|sample| {
        f64::from(u32::try_from(sample.writes).expect("no more writes than messages"))
    }));
    println!(
        "{runtime_name}, {}, {}, {}, {}, {}, {:.0}, {:.0}, {:.0}, {:.0}, {:.0}, {:.0}, {writes:.0}",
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
        let messages: usize = expected.iter().map(Vec::len).sum();
        let failures = Failures::default();
        let producer = client
            .producer(STREAM, TOPIC)
            .expect("valid names")
            .background(self.workload.config(failures.clone()))
            .build();
        // Waits for the server, so that the worker of the producer starts before the time does.
        producer.init().await.expect("the topic exists");
        // After the initialization, which looks up the topic.
        server.expect(messages as u64, checks_ids);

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
        assert_eq!(received.lookups, 0, "every route is cached");
        for (count, ids) in received.messages.iter().zip(&expected) {
            assert_eq!(*count, ids.len() as u64, "each partition gets its messages");
        }
        if let Workload::Fixed { batch_length, .. } = self.workload {
            // With this number of writes for all messages, no write is smaller if none is larger.
            assert_eq!(received.writes, (self.sends / batch_length) as u64);
            assert_eq!(
                received.largest_write as usize,
                batch_length * self.workload.messages(),
                "each write takes {batch_length} sends"
            );
        }
        if checks_ids {
            // Not `assert_eq`, which would print every id.
            assert!(
                received.ids == Some(expected),
                "each partition gets its own messages in order"
            );
        }
        Sample {
            admission,
            total,
            writes: received.writes,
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
