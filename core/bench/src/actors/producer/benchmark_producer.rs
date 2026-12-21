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

use crate::{
    actors::producer::client::{BenchmarkProducerClient, interface::BenchmarkProducerConfig},
    analytics::{metrics::individual::from_records, record::BenchmarkRecord},
    utils::{
        batch_generator::BenchmarkBatchGenerator, finish_condition::BenchmarkFinishCondition,
        rate_limiter::BenchmarkRateLimiter,
    },
};
use bench_report::benchmark_kind::BenchmarkKind;
use bench_report::individual_metrics::BenchmarkIndividualMetrics;
use bench_report::numeric_parameter::BenchmarkNumericParameter;
use bench_report::{
    actor_kind::ActorKind,
    utils::{WIDE_LAYOUT_THRESHOLD, get_terminal_width},
};
use comfy_table::{ContentArrangement, Table, presets::UTF8_FULL};
use human_repr::HumanCount;
use iggy::prelude::*;
use std::sync::Arc;
use tokio::time::Instant;
use tracing::info;

pub struct BenchmarkProducer<P: BenchmarkProducerClient> {
    pub client: P,
    pub benchmark_kind: BenchmarkKind,
    pub finish_condition: Arc<BenchmarkFinishCondition>,
    pub sampling_time: IggyDuration,
    pub moving_average_window: u32,
    pub limit_bytes_per_second: Option<IggyByteSize>,
    pub config: BenchmarkProducerConfig,
}

impl<P: BenchmarkProducerClient> BenchmarkProducer<P> {
    pub const fn new(
        client: P,
        benchmark_kind: BenchmarkKind,
        finish_condition: Arc<BenchmarkFinishCondition>,
        sampling_time: IggyDuration,
        moving_average_window: u32,
        limit_bytes_per_second: Option<IggyByteSize>,
        config: BenchmarkProducerConfig,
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
        info!(
            "Producer #{} → sending {} ({} msgs/batch) on stream {}, rate limit: {:?}",
            self.config.producer_id,
            self.finish_condition.total_str(),
            self.config.messages_per_batch,
            self.config.stream_id,
            self.limit_bytes_per_second,
        );

        self.client.setup().await?;
        self.client
            .wait_until_uses_ipc(ActorKind::Producer, self.config.producer_id)
            .await?;

        let mut batch_generator =
            BenchmarkBatchGenerator::new(self.config.message_size, self.config.messages_per_batch);

        // Warmup runs under the same limiter as the measured phase, so the phase boundary is
        // a step rather than a burst far above the rate being measured.
        let mut rate_limiter = self.limit_bytes_per_second.map(BenchmarkRateLimiter::new);
        self.warm_up(&mut batch_generator, &mut rate_limiter)
            .await?;

        self.log_setup_info();

        let max_capacity = self.finish_condition.max_capacity();
        let mut records = Vec::with_capacity(max_capacity);
        let mut messages_processed = 0;
        let mut batches_processed = 0;
        let mut user_data_bytes_processed = 0;
        let mut total_bytes_processed = 0;

        let start_timestamp = Instant::now();

        while !self.finish_condition.is_done() {
            let batch_opt = self.client.produce_batch(&mut batch_generator).await?;

            let Some(batch) = batch_opt else {
                continue;
            };
            self.client
                .ensure_uses_ipc(ActorKind::Producer, self.config.producer_id)
                .await?;

            messages_processed += u64::from(batch.messages);
            batches_processed += 1;
            user_data_bytes_processed += batch.user_data_bytes;
            total_bytes_processed += batch.total_bytes;

            records.push(BenchmarkRecord {
                elapsed_time_us: u64::try_from(start_timestamp.elapsed().as_micros())
                    .unwrap_or(u64::MAX),
                latency_us: u64::try_from(batch.latency.as_micros()).unwrap_or(u64::MAX),
                messages: messages_processed,
                message_batches: batches_processed,
                user_data_bytes: user_data_bytes_processed,
                total_bytes: total_bytes_processed,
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
                info!(
                    "Producer #{} → finished sending {} messages in {} batches ({} user bytes, {} total bytes), send finish condition: {}",
                    self.config.producer_id,
                    messages_processed.human_count_bare(),
                    batches_processed.human_count_bare(),
                    user_data_bytes_processed.human_count_bytes(),
                    total_bytes_processed.human_count_bytes(),
                    self.finish_condition.status(),
                );
                break;
            }
        }

        let metrics = from_records(
            &records,
            self.benchmark_kind,
            ActorKind::Producer,
            self.config.producer_id,
            self.sampling_time,
            self.moving_average_window,
        );

        Self::log_statistics(
            self.config.producer_id,
            messages_processed,
            batches_processed,
            &self.config.messages_per_batch,
            &metrics,
            self.config.pretty,
        );

        Ok(metrics)
    }

    async fn warm_up(
        &mut self,
        batch_generator: &mut BenchmarkBatchGenerator,
        rate_limiter: &mut Option<BenchmarkRateLimiter>,
    ) -> Result<(), IggyError> {
        let warmup = self.config.warmup;
        if !warmup.is_enabled() {
            return Ok(());
        }
        self.log_warmup_info();

        while !warmup.is_over() {
            if let Some(batch) = self.client.produce_batch(batch_generator).await?
                && let Some(rate_limiter) = rate_limiter
            {
                rate_limiter
                    .wait_until_necessary(batch.user_data_bytes)
                    .await;
            }
        }
        Ok(())
    }

    fn log_setup_info(&self) {
        info!(
            "Producer #{} → sending {} messages per batch (each {} bytes) to stream {} across {} partition(s), using {}...",
            self.config.producer_id,
            self.config.messages_per_batch,
            self.config.message_size,
            self.config.stream_id,
            self.config.partitions,
            P::API_LABEL,
        );
    }

    fn log_warmup_info(&self) {
        info!(
            "Producer #{} → warming up for {}...",
            self.config.producer_id,
            self.config.warmup.duration(),
        );
    }

    fn log_statistics(
        producer_id: u32,
        total_messages: u64,
        message_batches: u64,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
        pretty: bool,
    ) {
        if pretty {
            let width = get_terminal_width();

            if width >= WIDE_LAYOUT_THRESHOLD {
                Self::print_wide_layout(
                    producer_id,
                    total_messages,
                    message_batches,
                    messages_per_batch,
                    metrics,
                );
            } else {
                Self::print_narrow_layout(
                    producer_id,
                    total_messages,
                    message_batches,
                    messages_per_batch,
                    metrics,
                );
            }
        } else {
            info!(
                "Producer #{} → sent {} messages in {} batches of {} messages in {:.2} s, total size: {}, average throughput: {:.2} MB/s, \
            p50 latency: {:.2} ms, p90 latency: {:.2} ms, p95 latency: {:.2} ms, p99 latency: {:.2} ms, p999 latency: {:.2} ms, p9999 latency: {:.2} ms, \
            average latency: {:.2} ms, median latency: {:.2} ms, min latency: {:.2} ms, max latency: {:.2} ms, std dev latency: {:.2} ms",
                producer_id,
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
        producer_id: u32,
        total_messages: u64,
        message_batches: u64,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
    ) {
        let mut summary_table = Table::new();
        let _: &mut Table = summary_table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .add_row(vec![
                format!("Producer #{}", producer_id),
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
        producer_id: u32,
        total_messages: u64,
        message_batches: u64,
        messages_per_batch: &BenchmarkNumericParameter,
        metrics: &BenchmarkIndividualMetrics,
    ) {
        let mut table = Table::new();
        let _: &mut Table = table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_width(60)
            .add_row(vec![format!("Producer #{}", producer_id), String::new()])
            .add_row(vec!["Summary", ""])
            .add_row(vec![
                "Messages".to_string(),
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
mod tests {
    use clap::Parser;

    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::actors::fakes::{FALLBACK_BATCH, FakeFallbackClient, FakeTcpClient};
    use crate::args::common::IggyBenchArgs;
    use crate::utils::finish_condition::BenchmarkFinishConditionMode;
    use crate::utils::warmup::BenchmarkWarmup;

    const ONE_BATCH: &str = "1";
    const EIGHT_BATCHES: &str = "8";

    #[tokio::test]
    async fn given_a_client_on_tcp_when_running_should_fail_before_the_first_send() {
        let run = producer(&bench_args(ONE_BATCH), FakeTcpClient).run().await;

        assert!(
            matches!(run, Err(IggyError::CannotEstablishConnection)),
            "{run:?}"
        );
    }

    #[tokio::test]
    async fn given_a_client_that_leaves_the_link_when_running_should_stop_after_that_batch() {
        let batches = Arc::new(AtomicUsize::new(0));
        let client = FakeFallbackClient {
            batches: Arc::clone(&batches),
        };

        let run = producer(&bench_args(EIGHT_BATCHES), client).run().await;

        assert!(
            matches!(run, Err(IggyError::CannotEstablishConnection)),
            "{run:?}"
        );
        assert_eq!(batches.load(Ordering::Relaxed), FALLBACK_BATCH);
    }

    fn bench_args(message_batches: &str) -> IggyBenchArgs {
        IggyBenchArgs::parse_from([
            "iggy-bench",
            "--message-batches",
            message_batches,
            "pinned-producer",
            "tcp",
        ])
    }

    fn producer<P: BenchmarkProducerClient>(
        args: &IggyBenchArgs,
        client: P,
    ) -> BenchmarkProducer<P> {
        BenchmarkProducer::new(
            client,
            args.kind(),
            BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::PerProducer),
            args.sampling_time(),
            args.moving_average_window(),
            None,
            BenchmarkProducerConfig {
                producer_id: 1,
                stream_id: "bench-stream-1".to_owned(),
                partitions: 1,
                messages_per_batch: args.messages_per_batch(),
                message_size: args.message_size(),
                warmup: BenchmarkWarmup::start(args.warmup_time()),
                pretty: false,
            },
        )
    }
}
