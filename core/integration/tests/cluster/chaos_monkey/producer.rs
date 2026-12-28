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

pub(super) struct ProducerOutcome {
    pub(super) producer: u32,
    pub(super) partition: u32,
    pub(super) batch_size: u32,
    /// Batches `0..acked_batches` were acknowledged, in order.
    pub(super) acked_batches: u64,
    /// The send attempts of every batch that was sent, by batch. One entry
    /// more than `acked_batches` only when the producer gave up on its last
    /// batch. Every attempt can land, so a batch can appear in the log once
    /// per attempt. A resend adds its attempts to the batch it repeats.
    pub(super) attempts: Vec<usize>,
    /// Acknowledged sends that repeated an earlier acknowledged batch.
    pub(super) resent_batches: u64,
    pub(super) confirmations: Vec<Confirmation>,
    pub(super) longest_wait: Duration,
    /// Latency of every main-topic batch that started inside the measure
    /// window. A paced producer measures from the batch's scheduled start and
    /// keeps its schedule through the window, so every batch that fell due
    /// during a stall counts the wait. Without a rate the window is
    /// closed-loop and measures from the first attempt: a stall yields one
    /// long sample per producer, and the ack-gap check is what catches it.
    pub(super) measured_latencies: Vec<Duration>,
    /// When each acknowledgement inside the measure window arrived.
    pub(super) measured_acks: Vec<Instant>,
    /// New messages per second this producer was paced at, `None` unpaced.
    pub(super) target_rate: Option<f64>,
    /// When the producer started its pacing schedule.
    pub(super) sending_since: Instant,
    /// From `sending_since` to the end of the chaos phase, when every
    /// producer leaves the send phase. Set once the producer finished.
    pub(super) sending: Duration,
    pub(super) errors: ErrorTally,
}

impl ProducerOutcome {
    pub(super) const fn sent_batches(&self) -> u64 {
        self.attempts.len() as u64
    }

    fn acked_messages(&self) -> u64 {
        self.acked_batches * u64::from(self.batch_size)
    }

    /// New messages per second acknowledged while it was sending.
    #[expect(
        clippy::cast_precision_loss,
        reason = "a rate is an estimate, and the cast rounds the count by less than one part in 2^52"
    )]
    pub(super) fn achieved_rate(&self) -> f64 {
        if self.sending.is_zero() {
            return 0.0;
        }
        self.acked_messages() as f64 / self.sending.as_secs_f64()
    }

    pub(super) fn acked_keys(&self) -> impl Iterator<Item = MessageKey> {
        (0..self.acked_batches).flat_map(|batch| batch_keys(self.producer, batch, self.batch_size))
    }
}

pub(super) struct Confirmation {
    pub(super) batch: u64,
    pub(super) partition: u32,
    pub(super) base_offset: u64,
}

/// Sends fixed-size batches to one partition. A failed batch is sent again
/// with the same message ids until it is acknowledged, so a duplicate can
/// only come from a batch with a failed attempt, or from a deliberate resend
/// of an acknowledged batch when `IGGY_TEST_CHAOS_RESEND_RATE` is set.
pub(super) async fn run_producer(
    client: IggyClient,
    producer: u32,
    phase: watch::Receiver<ProducerPhase>,
    context: TaskContext,
) -> ProducerOutcome {
    let config = context.config;
    let target = context.target;
    let partition = producer % config.partitions;
    let partitioning = Partitioning::partition_id(partition);
    // Away from the members' seeds, which follow the run's seed directly.
    let mut rng = StdRng::seed_from_u64(config.seed.wrapping_add(1_000 + u64::from(producer)));
    // The rate and the measure window cover the main topic's producers only,
    // so the history producers keep the fixed pause and record no latencies.
    let main_topic = target.name == TOPIC_NAME;
    let pacing = (config.rate > 0 && main_topic).then(|| pacing_for(&config));
    let mut outcome = ProducerOutcome {
        producer,
        partition,
        batch_size: config.batch,
        acked_batches: 0,
        attempts: Vec::new(),
        resent_batches: 0,
        confirmations: Vec::new(),
        longest_wait: Duration::ZERO,
        measured_latencies: Vec::new(),
        measured_acks: Vec::new(),
        target_rate: pacing.map(|(share, _)| share),
        sending_since: Instant::now(),
        sending: Duration::ZERO,
        errors: ErrorTally::new(context.started),
    };
    let mut pace_start = outcome.sending_since;
    let mut paced_messages = 0u64;
    // When the next batch was scheduled to start, for a paced producer.
    let mut due: Option<Instant> = None;
    while *phase.borrow() == ProducerPhase::Send {
        let resend = config.resend_rate > 0.0
            && outcome.acked_batches > 0
            && rng.random_bool(config.resend_rate);
        let batch = if resend {
            let recent = outcome.acked_batches.min(RESEND_HISTORY);
            outcome.acked_batches - 1 - rng.random_range(0..recent)
        } else {
            outcome.sent_batches()
        };
        let mut messages: Vec<IggyMessage> = batch_keys(producer, batch, config.batch)
            .map(|key| {
                IggyMessage::builder()
                    .id(u128::from(key))
                    .payload(key.payload(config.payload_bytes))
                    .build()
                    .expect("valid message")
            })
            .collect();
        let measured = main_topic && context.measuring.load(Ordering::Relaxed);
        let first_attempt = Instant::now();
        let latency_start = due.map_or(first_attempt, |due| due.min(first_attempt));
        let (acked, attempts) = send_until_acked(
            &client,
            &target,
            &partitioning,
            &mut messages,
            batch,
            &phase,
            &mut outcome,
        )
        .await;
        if resend {
            outcome.attempts[usize::try_from(batch).unwrap()] += attempts;
        } else {
            outcome.attempts.push(attempts);
        }
        if !acked {
            return outcome;
        }
        let acked_at = Instant::now();
        if resend {
            outcome.resent_batches += 1;
        } else {
            outcome.acked_batches += 1;
            paced_messages += u64::from(config.batch);
        }
        outcome.longest_wait = outcome.longest_wait.max(acked_at - first_attempt);
        if measured {
            outcome.measured_latencies.push(acked_at - latency_start);
        }
        let measuring = main_topic && context.measuring.load(Ordering::Relaxed);
        if measuring {
            outcome.measured_acks.push(acked_at);
        }
        if let Some((share, batch_interval)) = pacing {
            // Pace new messages at this producer's share of the rate.
            let mut next_due = due_at(pace_start, paced_messages, share);
            if !measuring && next_due + batch_interval < acked_at {
                // More than a batch behind: start the schedule over instead
                // of bursting the backlog right after a fault. Inside the
                // measure window the backlog keeps its schedule, so a stall
                // shows in the latency of every batch that was due during it.
                pace_start = acked_at;
                paced_messages = 0;
                next_due = acked_at;
            }
            due = Some(next_due);
            sleep(next_due.saturating_duration_since(Instant::now())).await;
        } else {
            sleep(PRODUCER_PAUSE).await;
        }
    }
    outcome
}

/// `(messages per second, time per batch)` of one producer's share of the
/// rate.
#[expect(
    clippy::cast_precision_loss,
    reason = "the share is a pacing estimate, and the cast rounds `rate` by less than one part in 2^52"
)]
fn pacing_for(config: &ChaosConfig) -> (f64, Duration) {
    let share = config.rate as f64 / f64::from(config.producers);
    (
        share,
        Duration::from_secs_f64(f64::from(config.batch) / share),
    )
}

/// When the next batch is due, `paced_messages` after `pace_start` at
/// `share` messages per second.
#[expect(
    clippy::cast_precision_loss,
    reason = "the schedule is a pacing estimate, and the cast rounds the count by less than one part in 2^52"
)]
fn due_at(pace_start: Instant, paced_messages: u64, share: f64) -> Instant {
    pace_start + Duration::from_secs_f64(paced_messages as f64 / share)
}

/// Sends `messages` until they are acknowledged or the phase turns to
/// abandon. Returns whether they were acknowledged and the attempts made.
async fn send_until_acked(
    client: &IggyClient,
    target: &Target,
    partitioning: &Partitioning,
    messages: &mut [IggyMessage],
    batch: u64,
    phase: &watch::Receiver<ProducerPhase>,
    outcome: &mut ProducerOutcome,
) -> (bool, usize) {
    let mut attempts = 0;
    let acked = loop {
        attempts += 1;
        let sent =
            call(client.send_messages(&target.stream, &target.topic, partitioning, messages)).await;
        match sent {
            Ok(response) => {
                outcome.errors.succeeded();
                outcome
                    .confirmations
                    .extend(
                        response
                            .confirmations
                            .iter()
                            .map(|confirmation| Confirmation {
                                batch,
                                partition: confirmation.partition_id,
                                base_offset: confirmation.base_offset,
                            }),
                    );
                break true;
            }
            Err(failure) => {
                outcome.errors.record(&failure);
                if *phase.borrow() == ProducerPhase::Abandon {
                    break false;
                }
                sleep(RETRY_PAUSE).await;
            }
        }
    };
    (acked, attempts)
}
