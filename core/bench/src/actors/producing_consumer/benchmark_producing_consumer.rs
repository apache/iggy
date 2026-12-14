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

use std::sync::Arc;

use crate::{
    actors::{
        BatchMetrics,
        consumer::client::{BenchmarkConsumerClient, interface::BenchmarkConsumerConfig},
        producer::client::{BenchmarkProducerClient, interface::BenchmarkProducerConfig},
    },
    analytics::{metrics::individual::from_records, record::BenchmarkRecord},
    utils::{
        batch_generator::BenchmarkBatchGenerator, finish_condition::BenchmarkFinishCondition,
        rate_limiter::BenchmarkRateLimiter,
    },
};
use bench_report::{
    actor_kind::ActorKind,
    benchmark_kind::BenchmarkKind,
    individual_metrics::BenchmarkIndividualMetrics,
    numeric_parameter::BenchmarkNumericParameter,
    utils::{WIDE_LAYOUT_THRESHOLD, get_terminal_width},
};
use comfy_table::{ContentArrangement, Table, presets::UTF8_FULL};
use human_repr::HumanCount;
use iggy::prelude::*;
use tokio::time::{Instant, sleep_until};
use tracing::info;

pub struct BenchmarkProducingConsumer<P, C>
where
    P: BenchmarkProducerClient,
    C: BenchmarkConsumerClient,
{
    pub producer: P,
    pub consumer: C,
    pub benchmark_kind: BenchmarkKind,
    pub send_finish_condition: Arc<BenchmarkFinishCondition>,
    pub poll_finish_condition: Arc<BenchmarkFinishCondition>,
    pub sampling_time: IggyDuration,
    pub moving_average_window: u32,
    pub limit_bytes_per_second: Option<IggyByteSize>,
    pub producer_config: BenchmarkProducerConfig,
    pub consumer_config: BenchmarkConsumerConfig,
}

impl<P, C> BenchmarkProducingConsumer<P, C>
where
    P: BenchmarkProducerClient,
    C: BenchmarkConsumerClient,
{
    pub async fn run(mut self) -> Result<BenchmarkIndividualMetrics, IggyError> {
        let (mut batch_generator, mut rate_limiter, mut late_batch) = self.set_up().await?;

        // No offset reset here, unlike the standalone consumer: this kind reports the age of
        // the message, so re-reading warmup messages would report the whole warmup as latency.
        self.log_setup_info();
        let max_capacity = self
            .send_finish_condition
            .max_capacity()
            .max(self.poll_finish_condition.max_capacity());
        let mut records = Vec::with_capacity(max_capacity);

        let mut uncharged_bytes = 0;
        let mut sent_user_bytes = 0;
        let mut sent_total_bytes = 0;
        let mut sent_messages = 0;
        let mut sent_batches = 0;

        let mut recv_user_bytes = 0;
        let mut recv_total_bytes = 0;
        let mut recv_messages = 0;
        let mut recv_batches = 0;

        let is_producer = self.produces();
        let is_consumer = self.consumes();

        let require_reply =
            is_producer && is_consumer && self.consumer_config.consumer_group_id.is_none();
        let mut awaiting_reply = false;

        let start = Instant::now();

        while !(self.send_finish_condition.is_done() && self.poll_finish_condition.is_done()) {
            if is_producer
                && !self.send_finish_condition.is_done()
                && (!require_reply || !awaiting_reply)
                && let Some(batch) = self.producer.produce_batch(&mut batch_generator).await?
            {
                uncharged_bytes += batch.user_data_bytes;
                sent_user_bytes += batch.user_data_bytes;
                sent_total_bytes += batch.total_bytes;
                sent_messages += u64::from(batch.messages);
                sent_batches += 1;
                awaiting_reply = is_consumer;

                if self
                    .send_finish_condition
                    .account_and_check(batch.user_data_bytes)
                {
                    info!(
                        "ProducingConsumer #{actor_id} → finished sending {sent_messages} messages in {sent_batches} batches ({sent_user_bytes} bytes of user data, {sent_total_bytes} bytes of total data), send finish condition: {send_status}, poll finish condition: {poll_status}",
                        actor_id = self.producer_config.producer_id,
                        sent_messages = sent_messages.human_count_bare(),
                        sent_batches = sent_batches.human_count_bare(),
                        sent_user_bytes = sent_user_bytes.human_count_bytes(),
                        sent_total_bytes = sent_total_bytes.human_count_bytes(),
                        send_status = self.send_finish_condition.status(),
                        poll_status = self.poll_finish_condition.status()
                    );
                }
            }

            let polled = if !is_consumer || self.poll_finish_condition.is_done() {
                None
            } else if let Some(batch) = late_batch.take() {
                Some(batch)
            } else {
                self.consumer
                    .consume_batch_until(self.poll_finish_condition.wait_until_done())
                    .await?
            };
            if let Some(batch) = polled {
                uncharged_bytes += batch.user_data_bytes;
                recv_user_bytes += batch.user_data_bytes;
                recv_total_bytes += batch.total_bytes;
                recv_messages += u64::from(batch.messages);
                recv_batches += 1;

                let elapsed = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                let latency = u64::try_from(batch.latency.as_micros()).unwrap_or(u64::MAX);

                records.push(BenchmarkRecord {
                    elapsed_time_us: elapsed,
                    latency_us: latency,
                    messages: sent_messages + recv_messages,
                    message_batches: sent_batches + recv_batches,
                    user_data_bytes: sent_user_bytes + recv_user_bytes,
                    total_bytes: sent_total_bytes + recv_total_bytes,
                });

                let _: bool = self
                    .poll_finish_condition
                    .account_and_check(batch.user_data_bytes);
                if require_reply {
                    awaiting_reply = false;
                }
            }

            // Like the pacing below, the checks run after the reply, out of the latency.
            if !require_reply || !awaiting_reply {
                self.ensure_uses_ipc().await?;
            }

            // Wait after the reply so pacing does not enter the latency measurement.
            if uncharged_bytes > 0
                && (!require_reply || !awaiting_reply)
                && let Some(limiter) = &mut rate_limiter
            {
                limiter.wait_until_necessary(uncharged_bytes).await;
                uncharged_bytes = 0;
            }
        }

        Ok(self.report(&records, recv_messages, recv_batches))
    }

    fn produces(&self) -> bool {
        self.send_finish_condition.total() > 0
    }

    fn consumes(&self) -> bool {
        self.poll_finish_condition.total() > 0
    }

    async fn ensure_uses_ipc(&self) -> Result<(), IggyError> {
        let actor_id = self.producer_config.producer_id;
        if self.produces() {
            self.producer
                .ensure_uses_ipc(ActorKind::ProducingConsumer, actor_id)
                .await?;
        }
        if self.consumes() {
            self.consumer
                .ensure_uses_ipc(ActorKind::ProducingConsumer, actor_id)
                .await?;
        }
        Ok(())
    }

    /// Starts the active clients and runs the warmup. Returns the state of the measured phase: the
    /// batch generator, the limiter and the batch polled after the warmup end.
    async fn set_up(
        &mut self,
    ) -> Result<
        (
            BenchmarkBatchGenerator,
            Option<BenchmarkRateLimiter>,
            Option<BatchMetrics>,
        ),
        IggyError,
    > {
        info!(
            "ProducingConsumer #{producer_id} → sending {send_status} and polling {poll_status} ({messages_per_batch} msgs/batch) on stream {stream_id}, rate limit: {rate_limit:?}",
            producer_id = self.producer_config.producer_id,
            send_status = self.send_finish_condition.total_str(),
            poll_status = self.poll_finish_condition.total_str(),
            messages_per_batch = self.producer_config.messages_per_batch,
            stream_id = self.producer_config.stream_id,
            rate_limit = self.limit_bytes_per_second,
        );
        if self.produces() {
            self.producer.setup().await?;
        }
        if self.consumes() {
            self.consumer.setup().await?;
        }
        // Both clients sign in before the first wait, so they move to the link at the same time.
        let actor_id = self.producer_config.producer_id;
        if self.produces() {
            self.producer
                .wait_until_uses_ipc(ActorKind::ProducingConsumer, actor_id)
                .await?;
        }
        if self.consumes() {
            self.consumer
                .wait_until_uses_ipc(ActorKind::ProducingConsumer, actor_id)
                .await?;
        }
        let mut batch_generator = BenchmarkBatchGenerator::new(
            self.producer_config.message_size,
            self.producer_config.messages_per_batch,
        );
        let mut rate_limiter = self.limit_bytes_per_second.map(BenchmarkRateLimiter::new);
        let late_batch = self
            .warm_up(&mut batch_generator, &mut rate_limiter)
            .await?;
        Ok((batch_generator, rate_limiter, late_batch))
    }

    /// Returns the batch polled after the warmup end, when the measured phase counts it.
    async fn warm_up(
        &mut self,
        batch_generator: &mut BenchmarkBatchGenerator,
        rate_limiter: &mut Option<BenchmarkRateLimiter>,
    ) -> Result<Option<BatchMetrics>, IggyError> {
        let warmup = self.producer_config.warmup;
        if !warmup.is_enabled() {
            return Ok(None);
        }
        // Only a group member can receive a batch that another actor sent as measured. Without a
        // group, a late batch is a warmup batch of this actor or of an actor on the same stream,
        // which leaves this actor more batches than its total.
        let measures_late_batch = self.consumer_config.consumer_group_id.is_some();
        let mut late_batch = None;
        self.log_warmup_info();

        // Warmup sends under the same limiter as the measured phase, so the phase boundary
        // is a step rather than a burst far above the rate being measured.
        while !warmup.is_over() {
            let mut user_data_bytes = 0;
            if self.produces()
                && let Some(batch) = self.producer.produce_batch(batch_generator).await?
            {
                user_data_bytes += batch.user_data_bytes;
            }
            if self.consumes()
                && let Some(batch) = self
                    .consumer
                    .consume_batch_until(sleep_until(warmup.end()))
                    .await?
            {
                if measures_late_batch && warmup.is_over() {
                    late_batch = Some(batch);
                } else {
                    user_data_bytes += batch.user_data_bytes;
                }
            }
            if let Some(limiter) = rate_limiter {
                limiter.wait_until_necessary(user_data_bytes).await;
            }
        }
        Ok(late_batch)
    }

    fn report(
        &self,
        records: &[BenchmarkRecord],
        recv_messages: u64,
        recv_batches: u64,
    ) -> BenchmarkIndividualMetrics {
        let metrics = from_records(
            records,
            self.benchmark_kind,
            ActorKind::ProducingConsumer,
            self.producer_config.producer_id,
            self.sampling_time,
            self.moving_average_window,
        );

        Self::log_statistics(
            self.producer_config.producer_id,
            recv_messages,
            recv_batches,
            &self.producer_config.messages_per_batch,
            &metrics,
            self.producer_config.pretty,
        );
        metrics
    }

    fn log_setup_info(&self) {
        if let Some(cg_id) = self.consumer_config.consumer_group_id {
            info!(
                "ProducingConsumer #{} → sending & polling {} messages per batch ({} bytes each) on stream {} with {} partition(s), part of CG #{} ({})",
                self.producer_config.producer_id,
                self.producer_config.messages_per_batch,
                self.producer_config.message_size,
                self.producer_config.stream_id,
                self.producer_config.partitions,
                cg_id,
                C::API_LABEL
            );
        } else {
            info!(
                "ProducingConsumer #{} → sending & polling {} messages per batch ({} bytes each) on stream {} with {} partition(s) ({})",
                self.producer_config.producer_id,
                self.producer_config.messages_per_batch,
                self.producer_config.message_size,
                self.producer_config.stream_id,
                self.producer_config.partitions,
                C::API_LABEL
            );
        }
    }

    fn log_warmup_info(&self) {
        if let Some(cg_id) = self.consumer_config.consumer_group_id {
            info!(
                "ProducingConsumer #{}, part of consumer group #{} → warming up for {}...",
                self.consumer_config.consumer_id,
                cg_id,
                self.consumer_config.warmup.duration()
            );
        } else {
            info!(
                "ProducingConsumer #{} → warming up for {}...",
                self.consumer_config.consumer_id,
                self.consumer_config.warmup.duration()
            );
        }
    }

    fn log_statistics(
        actor_id: u32,
        total_messages: u64,
        total_batches: u64,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
        pretty: bool,
    ) {
        if pretty {
            let width = get_terminal_width();

            if width >= WIDE_LAYOUT_THRESHOLD {
                Self::print_wide_layout(
                    actor_id,
                    total_messages,
                    total_batches,
                    messages_per_batch,
                    metrics,
                );
            } else {
                Self::print_narrow_layout(
                    actor_id,
                    total_messages,
                    total_batches,
                    messages_per_batch,
                    metrics,
                );
            }
        } else {
            info!(
                "ProducingConsumer #{} → sent and received {} messages in {} batches of {} messages in {:.2} s, total size: {}, average throughput: {:.2} MB/s, \
            p50 latency: {:.2} ms, p90 latency: {:.2} ms, p95 latency: {:.2} ms, p99 latency: {:.2} ms, p999 latency: {:.2} ms, p9999 latency: {:.2} ms, \
            average latency: {:.2} ms, median latency: {:.2} ms, min latency: {:.2} ms, max latency: {:.2} ms, std dev latency: {:.2} ms",
                actor_id,
                total_messages.human_count_bare(),
                total_batches.human_count_bare(),
                messages_per_batch,
                metrics.summary.total_time_secs,
                IggyByteSize::from(metrics.summary.total_user_data_bytes),
                metrics.summary.throughput_megabytes_per_second,
                metrics.summary.p50_latency_ms,
                metrics.summary.p90_latency_ms,
                metrics.summary.p95_latency_ms,
                metrics.summary.p99_latency_ms,
                metrics.summary.p999_latency_ms,
                metrics.summary.p9999_latency_ms,
                metrics.summary.avg_latency_ms,
                metrics.summary.median_latency_ms,
                metrics.summary.min_latency_ms,
                metrics.summary.max_latency_ms,
                metrics.summary.std_dev_latency_ms,
            );
        }
    }

    fn print_wide_layout(
        actor_id: u32,
        total_messages: u64,
        total_batches: u64,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
    ) {
        let mut summary_table = Table::new();
        let _: &mut Table = summary_table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .add_row(vec![
                format!("ProducingConsumer #{}", actor_id),
                format!("{} msgs (sent & recv)", total_messages.human_count_bare()),
                format!(
                    "{} x {}",
                    total_batches.human_count_bare(),
                    messages_per_batch
                ),
                IggyByteSize::from(metrics.summary.total_user_data_bytes).to_string(),
                format!("{:.2} s", metrics.summary.total_time_secs),
                format!(
                    "{:.2} MB/s",
                    metrics.summary.throughput_megabytes_per_second
                ),
            ]);

        println!("\n{summary_table}");

        let mut latency_table = Table::new();
        let _: &mut Table = latency_table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .add_row(vec![
                "Latency", "p50", "p90", "p95", "p99", "p999", "p9999", "avg", "median", "min",
                "max", "std dev",
            ])
            .add_row(vec![
                "(ms)".to_string(),
                format!("{:.2}", metrics.summary.p50_latency_ms),
                format!("{:.2}", metrics.summary.p90_latency_ms),
                format!("{:.2}", metrics.summary.p95_latency_ms),
                format!("{:.2}", metrics.summary.p99_latency_ms),
                format!("{:.2}", metrics.summary.p999_latency_ms),
                format!("{:.2}", metrics.summary.p9999_latency_ms),
                format!("{:.2}", metrics.summary.avg_latency_ms),
                format!("{:.2}", metrics.summary.median_latency_ms),
                format!("{:.2}", metrics.summary.min_latency_ms),
                format!("{:.2}", metrics.summary.max_latency_ms),
                format!("{:.2}", metrics.summary.std_dev_latency_ms),
            ]);

        println!("{latency_table}");
    }

    fn print_narrow_layout(
        actor_id: u32,
        total_messages: u64,
        total_batches: u64,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
    ) {
        let mut table = Table::new();
        let _: &mut Table = table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_width(60)
            .add_row(vec![
                format!("ProducingConsumer #{}", actor_id),
                String::new(),
            ])
            .add_row(vec!["Summary", ""])
            .add_row(vec![
                "Messages (sent & received)".to_string(),
                total_messages.human_count_bare().to_string(),
            ])
            .add_row(vec![
                "Batches".to_string(),
                format!(
                    "{} x {}",
                    total_batches.human_count_bare(),
                    messages_per_batch
                ),
            ])
            .add_row(vec![
                "Total Size".to_string(),
                IggyByteSize::from(metrics.summary.total_user_data_bytes).to_string(),
            ])
            .add_row(vec![
                "Duration".to_string(),
                format!("{:.2} s", metrics.summary.total_time_secs),
            ])
            .add_row(vec!["Throughput", ""])
            .add_row(vec![
                "MB/s".to_string(),
                format!("{:.2}", metrics.summary.throughput_megabytes_per_second),
            ])
            .add_row(vec!["Latency", ""])
            .add_row(vec![
                "p50".to_string(),
                format!("{:.2} ms", metrics.summary.p50_latency_ms),
            ])
            .add_row(vec![
                "p90".to_string(),
                format!("{:.2} ms", metrics.summary.p90_latency_ms),
            ])
            .add_row(vec![
                "p95".to_string(),
                format!("{:.2} ms", metrics.summary.p95_latency_ms),
            ])
            .add_row(vec![
                "p99".to_string(),
                format!("{:.2} ms", metrics.summary.p99_latency_ms),
            ])
            .add_row(vec![
                "p999".to_string(),
                format!("{:.2} ms", metrics.summary.p999_latency_ms),
            ])
            .add_row(vec![
                "p9999".to_string(),
                format!("{:.2} ms", metrics.summary.p9999_latency_ms),
            ])
            .add_row(vec![
                "avg".to_string(),
                format!("{:.2} ms", metrics.summary.avg_latency_ms),
            ])
            .add_row(vec![
                "median".to_string(),
                format!("{:.2} ms", metrics.summary.median_latency_ms),
            ])
            .add_row(vec![
                "min".to_string(),
                format!("{:.2} ms", metrics.summary.min_latency_ms),
            ])
            .add_row(vec![
                "max".to_string(),
                format!("{:.2} ms", metrics.summary.max_latency_ms),
            ])
            .add_row(vec![
                "std dev".to_string(),
                format!("{:.2} ms", metrics.summary.std_dev_latency_ms),
            ]);

        println!("\n{table}");
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use clap::Parser;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::actors::fakes::{
        FALLBACK_BATCH, FakeConsumer, FakeFallbackClient, FakeLateConsumer, FakeProducer,
        FakeTcpClient,
    };
    use crate::args::common::IggyBenchArgs;
    use crate::utils::finish_condition::BenchmarkFinishConditionMode;
    use crate::utils::warmup::BenchmarkWarmup;

    // Sends and polls each get half of the total, and each fake batch carries 32 bytes.
    const ONE_BATCH_EACH: &str = "64B";
    const TWO_BATCHES_EACH: &str = "128B";
    const FIVE_BATCHES_EACH: &str = "320B";
    const NO_WARMUP: &str = "0s";
    const LONG_WARMUP: &str = "1s";
    const STREAM_ID: &str = "bench-stream-1";
    const TIMER_RESOLUTION: Duration = Duration::from_millis(1);
    const SELECT_ORDER_REPEATS: usize = 16;

    #[tokio::test(start_paused = true)]
    async fn given_blocked_poll_when_warming_up_should_end_warmup_at_deadline() {
        let args = bench_args(ONE_BATCH_EACH, LONG_WARMUP);
        let actor = producing_consumer(&args);
        let send_finish_condition = actor.send_finish_condition.clone();
        let deadline = args.warmup_time().get_duration() + TIMER_RESOLUTION;

        // After the warmup, the actor sends its one batch and then waits in its poll.
        let run = timeout(deadline, actor.run()).await;

        assert!(run.is_err());
        assert!(
            send_finish_condition.is_done(),
            "the warmup must end at its deadline"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_blocked_poll_when_another_member_reaches_poll_total_should_keep_sending() {
        let args = bench_args(TWO_BATCHES_EACH, NO_WARMUP);
        let actor = producing_consumer(&args);
        let send_finish_condition = actor.send_finish_condition.clone();
        let poll_finish_condition = actor.poll_finish_condition.clone();
        let run = tokio::spawn(actor.run());
        // Paused time moves only when every task waits, so the actor is in its poll by then.
        sleep(TIMER_RESOLUTION).await;

        poll_finish_condition.account_and_check(poll_finish_condition.total());

        let run = timeout(TIMER_RESOLUTION, run)
            .await
            .expect("the actor must stop polling when another member reaches the poll total");
        assert!(run.unwrap().is_ok());
        assert!(
            send_finish_condition.is_done(),
            "the actor must keep sending after the poll total"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_batch_received_at_warmup_end_when_in_group_should_count_it_as_measured() {
        // The batch and the warmup timer are ready together, and `tokio::select!` then picks
        // either branch. Each repeat has an even chance to take the branch under test.
        for _ in 0..SELECT_ORDER_REPEATS {
            let args = bench_args(ONE_BATCH_EACH, LONG_WARMUP);
            let warmup = BenchmarkWarmup::start(args.warmup_time());
            let consumer = FakeLateConsumer::new(warmup.end());
            let actor = producing_consumer_with(&args, FakeProducer, consumer, warmup);

            timeout(
                args.warmup_time().get_duration() + TIMER_RESOLUTION,
                actor.run(),
            )
            .await
            .expect("a batch received at the warmup end must count toward the poll total")
            .unwrap();
        }
    }

    #[tokio::test]
    async fn given_an_idle_role_on_tcp_when_warming_up_and_measuring_should_use_only_the_active_role()
     {
        let args = bench_args(ONE_BATCH_EACH, "10ms");
        let warmup = || BenchmarkWarmup::start(args.warmup_time());
        let consumer = FakeConsumer {
            resets: Arc::default(),
            blocked: false,
        };
        let mut polling = producing_consumer_with(&args, FakeTcpClient, consumer, warmup());
        polling.send_finish_condition = BenchmarkFinishCondition::new_empty();
        polling.run().await.expect("only the consumer has work");

        let mut sending = producing_consumer_with(&args, FakeProducer, FakeTcpClient, warmup());
        sending.poll_finish_condition = BenchmarkFinishCondition::new_empty();
        sending.run().await.expect("only the producer has work");
    }

    #[tokio::test]
    async fn given_a_client_on_tcp_when_running_should_fail_before_the_first_batch() {
        let args = bench_args(ONE_BATCH_EACH, NO_WARMUP);
        let warmup = BenchmarkWarmup::start(args.warmup_time());
        let consumer = FakeConsumer {
            resets: Arc::default(),
            blocked: true,
        };

        let producer_on_tcp = producing_consumer_with(&args, FakeTcpClient, consumer, warmup);
        let consumer_on_tcp = producing_consumer_with(&args, FakeProducer, FakeTcpClient, warmup);

        for run in [producer_on_tcp.run().await, consumer_on_tcp.run().await] {
            assert!(
                matches!(run, Err(IggyError::CannotEstablishConnection)),
                "{run:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_a_client_that_leaves_the_link_when_running_should_stop_after_that_batch() {
        let args = bench_args(FIVE_BATCHES_EACH, NO_WARMUP);
        let warmup = BenchmarkWarmup::start(args.warmup_time());
        let consumer = FakeConsumer {
            resets: Arc::default(),
            blocked: false,
        };
        let sent = Arc::new(AtomicUsize::new(0));
        let polled = Arc::new(AtomicUsize::new(0));
        let leaving_producer = FakeFallbackClient {
            batches: Arc::clone(&sent),
        };
        let leaving_consumer = FakeFallbackClient {
            batches: Arc::clone(&polled),
        };

        let producer_leaves = producing_consumer_with(&args, leaving_producer, consumer, warmup);
        let consumer_leaves =
            producing_consumer_with(&args, FakeProducer, leaving_consumer, warmup);

        for (run, batches) in [
            (producer_leaves.run().await, sent),
            (consumer_leaves.run().await, polled),
        ] {
            assert!(
                matches!(run, Err(IggyError::CannotEstablishConnection)),
                "{run:?}"
            );
            assert_eq!(batches.load(Ordering::Relaxed), FALLBACK_BATCH);
        }
    }

    fn bench_args(total_data: &str, warmup_time: &str) -> IggyBenchArgs {
        IggyBenchArgs::parse_from([
            "iggy-bench",
            "--total-data",
            total_data,
            "--messages-per-batch",
            "1",
            "--message-size",
            "32",
            "--warmup-time",
            warmup_time,
            "end-to-end-producing-consumer-group",
            "tcp",
        ])
    }

    fn producing_consumer(
        args: &IggyBenchArgs,
    ) -> BenchmarkProducingConsumer<FakeProducer, FakeConsumer> {
        let consumer = FakeConsumer {
            resets: Arc::default(),
            blocked: true,
        };
        producing_consumer_with(
            args,
            FakeProducer,
            consumer,
            BenchmarkWarmup::start(args.warmup_time()),
        )
    }

    fn producing_consumer_with<P: BenchmarkProducerClient, C: BenchmarkConsumerClient>(
        args: &IggyBenchArgs,
        producer: P,
        consumer: C,
        warmup: BenchmarkWarmup,
    ) -> BenchmarkProducingConsumer<P, C> {
        BenchmarkProducingConsumer {
            producer,
            consumer,
            benchmark_kind: args.kind(),
            send_finish_condition: BenchmarkFinishCondition::new(
                args,
                BenchmarkFinishConditionMode::SharedHalf,
            ),
            poll_finish_condition: BenchmarkFinishCondition::new(
                args,
                BenchmarkFinishConditionMode::SharedHalf,
            ),
            sampling_time: args.sampling_time(),
            moving_average_window: args.moving_average_window(),
            limit_bytes_per_second: None,
            producer_config: BenchmarkProducerConfig {
                producer_id: 1,
                stream_id: STREAM_ID.to_owned(),
                partitions: 1,
                messages_per_batch: args.messages_per_batch(),
                message_size: args.message_size(),
                warmup,
                pretty: false,
            },
            consumer_config: BenchmarkConsumerConfig {
                consumer_id: 1,
                consumer_group_id: Some(1),
                stream_id: STREAM_ID.to_owned(),
                messages_per_batch: args.messages_per_batch(),
                warmup,
                polling_kind: PollingKind::Next,
                poll_options: args.poll_options(),
                origin_timestamp_latency_calculation: true,
                pretty: false,
            },
        }
    }
}
