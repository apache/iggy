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

use crate::actors::BatchMetrics;
use crate::actors::consumer::client::BenchmarkConsumerClient;
use crate::actors::consumer::client::interface::BenchmarkConsumerConfig;
use crate::analytics::metrics::individual::from_records;
use crate::analytics::record::BenchmarkRecord;
use crate::utils::finish_condition::BenchmarkFinishCondition;
use crate::utils::rate_limiter::BenchmarkRateLimiter;
use bench_report::actor_kind::ActorKind;
use bench_report::benchmark_kind::BenchmarkKind;
use bench_report::individual_metrics::BenchmarkIndividualMetrics;
use bench_report::numeric_parameter::BenchmarkNumericParameter;
use bench_report::utils::{WIDE_LAYOUT_THRESHOLD, get_terminal_width};
use comfy_table::presets::UTF8_FULL;
use comfy_table::{ContentArrangement, Table};
use human_repr::HumanCount;
use iggy::prelude::*;
use std::sync::Arc;
use tokio::time::{Instant, sleep_until};
use tracing::info;

pub struct BenchmarkConsumer<C: BenchmarkConsumerClient> {
    pub client: C,
    pub benchmark_kind: BenchmarkKind,
    pub finish_condition: Arc<BenchmarkFinishCondition>,
    pub sampling_time: IggyDuration,
    pub moving_average_window: u32,
    pub limit_bytes_per_second: Option<IggyByteSize>,
    pub config: BenchmarkConsumerConfig,
}

impl<C: BenchmarkConsumerClient> BenchmarkConsumer<C> {
    pub const fn new(
        client: C,
        benchmark_kind: BenchmarkKind,
        finish_condition: Arc<BenchmarkFinishCondition>,
        sampling_time: IggyDuration,
        moving_average_window: u32,
        limit_bytes_per_second: Option<IggyByteSize>,
        config: BenchmarkConsumerConfig,
    ) -> Self {
        Self {
            client,
            benchmark_kind,
            finish_condition,
            sampling_time,
            moving_average_window,
            limit_bytes_per_second,
            config,
        }
    }

    pub async fn run(mut self) -> Result<BenchmarkIndividualMetrics, IggyError> {
        self.client.setup().await?;
        self.client
            .wait_until_uses_ipc(ActorKind::Consumer, self.config.consumer_id)
            .await?;
        let mut late_batch = self.warm_up().await?;

        let mut rate_limiter = self.limit_bytes_per_second.map(BenchmarkRateLimiter::new);
        self.log_setup_info();

        let max_capacity = self.finish_condition.max_capacity();
        let mut records = Vec::with_capacity(max_capacity);
        let mut messages_processed = 0;
        let mut batches_processed = 0;
        let mut bytes_processed = 0;
        let mut user_data_bytes_processed = 0;
        let start_timestamp = Instant::now();

        while !self.finish_condition.is_done() {
            let batch_opt = match late_batch.take() {
                Some(batch) => Some(batch),
                None => {
                    self.client
                        .consume_batch_until(self.finish_condition.wait_until_done())
                        .await?
                }
            };

            let Some(batch) = batch_opt else {
                continue;
            };
            self.client
                .ensure_uses_ipc(ActorKind::Consumer, self.config.consumer_id)
                .await?;

            messages_processed += u64::from(batch.messages);
            batches_processed += 1;
            user_data_bytes_processed += batch.user_data_bytes;
            bytes_processed += batch.total_bytes;

            records.push(BenchmarkRecord {
                elapsed_time_us: u64::try_from(start_timestamp.elapsed().as_micros())
                    .unwrap_or(u64::MAX),
                latency_us: u64::try_from(batch.latency.as_micros()).unwrap_or(u64::MAX),
                messages: messages_processed,
                message_batches: batches_processed,
                user_data_bytes: user_data_bytes_processed,
                total_bytes: bytes_processed,
            });

            if let Some(rate_limiter) = &mut rate_limiter {
                rate_limiter
                    .wait_until_necessary(batch.user_data_bytes)
                    .await;
            }

            if self
                .finish_condition
                .account_and_check(batch.user_data_bytes)
            {
                break;
            }
        }

        let metrics = from_records(
            &records,
            self.benchmark_kind,
            ActorKind::Consumer,
            self.config.consumer_id,
            self.sampling_time,
            self.moving_average_window,
        );

        Self::log_statistics(
            self.config.consumer_id,
            messages_processed,
            u32::try_from(batches_processed).unwrap_or(u32::MAX),
            &self.config.messages_per_batch,
            &metrics,
            self.config.pretty,
        );

        Ok(metrics)
    }

    /// Returns the batch received after the warmup end, if any. It may hold data that a producer
    /// sent as measured, so the measured phase counts it.
    async fn warm_up(&mut self) -> Result<Option<BatchMetrics>, IggyError> {
        let warmup = self.config.warmup;
        if !warmup.is_enabled() {
            return Ok(None);
        }
        self.log_warmup_info();

        let mut rate_limiter = self.limit_bytes_per_second.map(BenchmarkRateLimiter::new);
        let mut late_batch = None;
        while !warmup.is_over() {
            let Some(batch) = self
                .client
                .consume_batch_until(sleep_until(warmup.end()))
                .await?
            else {
                continue;
            };
            if warmup.is_over() {
                late_batch = Some(batch);
                break;
            }
            if let Some(rate_limiter) = &mut rate_limiter {
                rate_limiter
                    .wait_until_necessary(batch.user_data_bytes)
                    .await;
            }
        }

        // Consumer-only runs replay the warmup data. Paired producers keep writing,
        // and replay would also inflate message age in the low-level client.
        if !self.config.origin_timestamp_latency_calculation {
            self.client.reset_offsets().await?;
            return Ok(None);
        }
        Ok(late_batch)
    }

    pub fn log_setup_info(&self) {
        if let Some(cg_id) = self.config.consumer_group_id {
            info!(
                "Consumer #{}, part of consumer group #{} → polling in {} messages per batch from stream {}, using {}...",
                self.config.consumer_id,
                cg_id,
                self.config.messages_per_batch,
                self.config.stream_id,
                C::API_LABEL,
            );
        } else {
            info!(
                "Consumer #{} → polling in {} messages per batch from stream {}, using {}...",
                self.config.consumer_id,
                self.config.messages_per_batch,
                self.config.stream_id,
                C::API_LABEL,
            );
        }
    }

    pub fn log_warmup_info(&self) {
        if let Some(cg_id) = self.config.consumer_group_id {
            info!(
                "Consumer #{}, group #{} → warming up for {}",
                self.config.consumer_id,
                cg_id,
                self.config.warmup.duration(),
            );
        } else {
            info!(
                "Consumer #{} → warming up for {}",
                self.config.consumer_id,
                self.config.warmup.duration(),
            );
        }
    }

    pub fn log_statistics(
        consumer_id: u32,
        total_messages: u64,
        message_batches: u32,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
        pretty: bool,
    ) {
        if pretty {
            let width = get_terminal_width();

            if width >= WIDE_LAYOUT_THRESHOLD {
                Self::print_wide_layout(
                    consumer_id,
                    total_messages,
                    message_batches,
                    messages_per_batch,
                    metrics,
                );
            } else {
                Self::print_narrow_layout(
                    consumer_id,
                    total_messages,
                    message_batches,
                    messages_per_batch,
                    metrics,
                );
            }
        } else {
            info!(
                "Consumer #{} → polled {} messages, {} batches of {} messages in {:.2} s, total size: {}, average throughput: {:.2} MB/s, \
            p50 latency: {:.2} ms, p90 latency: {:.2} ms, p95 latency: {:.2} ms, p99 latency: {:.2} ms, p999 latency: {:.2} ms, \
            p9999 latency: {:.2} ms, average latency: {:.2} ms, median latency: {:.2} ms, min latency: {:.2} ms, max latency: {:.2} ms, std dev latency: {:.2} ms",
                consumer_id,
                total_messages.human_count_bare(),
                message_batches.human_count_bare(),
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
        consumer_id: u32,
        total_messages: u64,
        message_batches: u32,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
    ) {
        let mut summary_table = Table::new();
        let _: &mut Table = summary_table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .add_row(vec![
                format!("Consumer #{}", consumer_id),
                format!("{} msgs", total_messages.human_count_bare()),
                format!(
                    "{} x {}",
                    message_batches.human_count_bare(),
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
        consumer_id: u32,
        total_messages: u64,
        message_batches: u32,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
    ) {
        let mut table = Table::new();
        let _: &mut Table = table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_width(60)
            .add_row(vec![format!("Consumer #{}", consumer_id), String::new()])
            .add_row(vec!["Summary", ""])
            .add_row(vec![
                "Messages (polled)".to_string(),
                total_messages.human_count_bare().to_string(),
            ])
            .add_row(vec![
                "Batches".to_string(),
                format!(
                    "{} x {}",
                    message_batches.human_count_bare(),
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
        FALLBACK_BATCH, FakeConsumer, FakeFallbackClient, FakeLateConsumer, FakeTcpClient,
    };
    use crate::args::common::IggyBenchArgs;
    use crate::utils::finish_condition::BenchmarkFinishConditionMode;
    use crate::utils::warmup::BenchmarkWarmup;

    const NO_WARMUP: &str = "0s";
    const SHORT_WARMUP: &str = "10ms";
    const LONG_WARMUP: &str = "1s";
    const EIGHT_BATCHES: &str = "256B";
    const ONE_BATCH: &str = "32B";
    const TIMER_RESOLUTION: Duration = Duration::from_millis(1);
    const SELECT_ORDER_REPEATS: usize = 16;

    #[tokio::test]
    async fn given_no_warmup_when_consuming_should_preserve_committed_offsets() {
        assert_eq!(resets_after_run(NO_WARMUP, false).await, 0);
    }

    #[tokio::test]
    async fn given_consumer_only_warmup_when_consuming_should_reset_offsets_once() {
        assert_eq!(resets_after_run(SHORT_WARMUP, false).await, 1);
    }

    #[tokio::test]
    async fn given_message_age_warmup_when_consuming_should_preserve_committed_offsets() {
        assert_eq!(resets_after_run(SHORT_WARMUP, true).await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn given_blocked_poll_when_warming_up_should_end_warmup_at_deadline() {
        let args = bench_args(LONG_WARMUP, EIGHT_BATCHES);
        let resets = Arc::new(AtomicUsize::new(0));
        let client = FakeConsumer {
            resets: resets.clone(),
            blocked: true,
        };
        let deadline = args.warmup_time().get_duration() + TIMER_RESOLUTION;
        let warmup = BenchmarkWarmup::start(args.warmup_time());

        // The measured loop polls the same blocked client, so the run itself never ends.
        let run = timeout(deadline, consumer(&args, client, false, warmup).run()).await;

        assert!(run.is_err());
        assert_eq!(
            resets.load(Ordering::Relaxed),
            1,
            "the warmup must end at its deadline"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_batch_received_at_warmup_end_when_consuming_should_count_it_as_measured() {
        // The batch and the warmup timer are ready together, and `tokio::select!` then picks
        // either branch. Each repeat has an even chance to take the branch under test.
        for _ in 0..SELECT_ORDER_REPEATS {
            let args = bench_args(LONG_WARMUP, ONE_BATCH);
            let warmup = BenchmarkWarmup::start(args.warmup_time());
            let client = FakeLateConsumer::new(warmup.end());
            let run = consumer(&args, client, true, warmup).run();

            timeout(args.warmup_time().get_duration() + TIMER_RESOLUTION, run)
                .await
                .expect("a batch received at the warmup end must count toward the measured total")
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_blocked_poll_when_another_actor_reaches_shared_total_should_end_run() {
        let args = bench_args(NO_WARMUP, EIGHT_BATCHES);
        let client = FakeConsumer {
            resets: Arc::default(),
            blocked: true,
        };
        let warmup = BenchmarkWarmup::start(args.warmup_time());
        let consumer = consumer(&args, client, false, warmup);
        let finish_condition = consumer.finish_condition.clone();
        let run = tokio::spawn(consumer.run());
        // Paused time moves only when every task waits, so the actor is in its poll by then.
        sleep(TIMER_RESOLUTION).await;

        finish_condition.account_and_check(finish_condition.total());

        let run = timeout(TIMER_RESOLUTION, run)
            .await
            .expect("the actor must end when another actor reaches the shared total");
        assert!(run.unwrap().is_ok());
    }

    #[tokio::test]
    async fn given_a_client_on_tcp_when_running_should_fail_before_the_first_poll() {
        let args = bench_args(NO_WARMUP, EIGHT_BATCHES);
        let warmup = BenchmarkWarmup::start(args.warmup_time());

        let run = consumer(&args, FakeTcpClient, false, warmup).run().await;

        assert!(
            matches!(run, Err(IggyError::CannotEstablishConnection)),
            "{run:?}"
        );
    }

    #[tokio::test]
    async fn given_a_client_that_leaves_the_link_when_running_should_stop_after_that_batch() {
        let args = bench_args(NO_WARMUP, EIGHT_BATCHES);
        let warmup = BenchmarkWarmup::start(args.warmup_time());
        let batches = Arc::new(AtomicUsize::new(0));
        let client = FakeFallbackClient {
            batches: Arc::clone(&batches),
        };

        let run = consumer(&args, client, false, warmup).run().await;

        assert!(
            matches!(run, Err(IggyError::CannotEstablishConnection)),
            "{run:?}"
        );
        assert_eq!(batches.load(Ordering::Relaxed), FALLBACK_BATCH);
    }

    async fn resets_after_run(
        warmup_time: &str,
        origin_timestamp_latency_calculation: bool,
    ) -> usize {
        let args = bench_args(warmup_time, EIGHT_BATCHES);
        let resets = Arc::new(AtomicUsize::new(0));
        let client = FakeConsumer {
            resets: resets.clone(),
            blocked: false,
        };
        let warmup = BenchmarkWarmup::start(args.warmup_time());

        consumer(&args, client, origin_timestamp_latency_calculation, warmup)
            .run()
            .await
            .unwrap();
        resets.load(Ordering::Relaxed)
    }

    fn bench_args(warmup_time: &str, total_data: &str) -> IggyBenchArgs {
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
            "balanced-consumer-group",
            "--consumers",
            "1",
            "--streams",
            "1",
            "--consumer-groups",
            "1",
            "tcp",
        ])
    }

    fn consumer<C: BenchmarkConsumerClient>(
        args: &IggyBenchArgs,
        client: C,
        origin_timestamp_latency_calculation: bool,
        warmup: BenchmarkWarmup,
    ) -> BenchmarkConsumer<C> {
        BenchmarkConsumer::new(
            client,
            args.kind(),
            BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::Shared),
            args.sampling_time(),
            args.moving_average_window(),
            None,
            BenchmarkConsumerConfig {
                consumer_id: 1,
                consumer_group_id: Some(1),
                stream_id: "bench-stream-1".to_owned(),
                messages_per_batch: args.messages_per_batch(),
                warmup,
                polling_kind: PollingKind::Next,
                poll_options: args.poll_options(),
                origin_timestamp_latency_calculation,
                pretty: false,
            },
        )
    }
}
