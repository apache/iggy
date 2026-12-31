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

use super::kind::BenchmarkKindCommand;
use super::output::BenchmarkOutputCommand;
use super::props::{BenchmarkKindProps, BenchmarkTransportProps};
use super::{
    defaults::{
        DEFAULT_MESSAGE_BATCHES, DEFAULT_MESSAGE_SIZE, DEFAULT_MESSAGES_PER_BATCH,
        DEFAULT_MOVING_AVERAGE_WINDOW, DEFAULT_SAMPLING_TIME, DEFAULT_WARMUP_TIME,
    },
    transport::BenchmarkTransportCommand,
};
use bench_report::benchmark_kind::BenchmarkKind;
use bench_report::numeric_parameter::BenchmarkNumericParameter;
use bench_report::options::BenchmarkOffsets;
use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use iggy::prelude::{
    DEFAULT_POLL_MAX_BYTES, DEFAULT_ROOT_PASSWORD, DEFAULT_ROOT_USERNAME, IggyByteSize,
    IggyDuration, IggyError, IggyExpiry, MAX_PAYLOAD_SIZE, MaxTopicSize, PollOptions,
    TransportProtocol,
};
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE};
use iggy_binary_protocol::requests::messages::{
    MAX_DEFERRED_POLL_WAIT_US, MIN_DEFERRED_POLL_MAX_BYTES,
};
use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use std::num::NonZeroU32;
use std::str::FromStr;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is an independent command-line flag, not a state"
)]
pub struct IggyBenchArgs {
    /// Benchmark kind
    #[command(subcommand)]
    pub benchmark_kind: BenchmarkKindCommand,

    /// Message size in bytes. Accepts either a single value or a range (e.g. "200..500")
    #[arg(long, short = 'm', value_parser = BenchmarkNumericParameter::from_str, default_value_t = BenchmarkNumericParameter::Value(DEFAULT_MESSAGE_SIZE.get()))]
    pub message_size: BenchmarkNumericParameter,

    /// Number of messages per batch
    #[arg(long, short = 'P', value_parser = BenchmarkNumericParameter::from_str, default_value_t = BenchmarkNumericParameter::Value(DEFAULT_MESSAGES_PER_BATCH.get()))]
    pub messages_per_batch: BenchmarkNumericParameter,

    /// Maximum deliberate wait for the readiness minimum.
    #[arg(long, default_value_t = IggyDuration::ONE_SECOND)]
    pub max_wait: IggyDuration,

    /// Readiness minimum, independent of the maximum messages per batch.
    #[arg(long, default_value_t = 1)]
    pub min_count: u32,

    /// Maximum encoded poll reply bytes, including response and batch headers.
    /// Defaults to 1 MiB, or to one full batch when that is larger.
    #[arg(long)]
    pub max_bytes: Option<u32>,

    /// Number of message batches per actor (producer / consumer / producing consumer).
    /// This argument is mutually exclusive with `total_messages_size`.
    #[arg(long, short = 'b', group = "data_to_process")]
    pub message_batches: Option<NonZeroU32>,

    /// Total size of all messages to process in bytes (aggregate, for all actors).
    /// This argument is mutually exclusive with `message_batches`.
    #[arg(long, short = 'T', group = "data_to_process")]
    pub total_data: Option<IggyByteSize>,

    /// Optional total rate limit (aggregate, for all actors)
    /// Accepts human-readable formats like "50KB", "10MB", or "1GB"
    #[arg(long, short = 'r', verbatim_doc_comment)]
    pub rate_limit: Option<IggyByteSize>,

    /// Warmup time in human readable format, e.g. "1s", "2m", "3h".
    /// Consumer-only runs restart the configured offset sequence after warmup.
    #[arg(long, short = 'w', verbatim_doc_comment, default_value_t = IggyDuration::from_str(DEFAULT_WARMUP_TIME).unwrap())]
    pub warmup_time: IggyDuration,

    /// Sampling time for metrics collection. It is also used as bucket size for time series calculations.
    #[arg(long, short = 't', default_value_t = IggyDuration::from_str(DEFAULT_SAMPLING_TIME).unwrap(), value_parser = IggyDuration::from_str)]
    pub sampling_time: IggyDuration,

    /// Window size for moving average calculations in time series data
    #[arg(long, short = 'W', default_value_t = DEFAULT_MOVING_AVERAGE_WINDOW)]
    pub moving_average_window: u32,

    /// Use high-level API for actors
    #[arg(long, short = 'H', default_value_t = false)]
    pub high_level_api: bool,

    /// Username for server authentication
    #[arg(long, short = 'u', default_value_t = DEFAULT_ROOT_USERNAME.to_string())]
    pub username: String,

    /// Password for server authentication
    #[arg(long, short = 'p', default_value_t = DEFAULT_ROOT_PASSWORD.to_string())]
    pub password: String,

    /// Pretty table output for benchmark results
    #[arg(long, default_value_t = false)]
    pub pretty: bool,

    /// Reuse existing bench streams instead of deleting and recreating them.
    /// Without this flag, existing bench streams are deleted to ensure
    /// consumers start with fresh data and accurate latency measurements.
    #[arg(long, default_value_t = false)]
    pub reuse_streams: bool,

    /// Message completion policy for newly created benchmark topics.
    #[arg(long, default_value_t = iggy::prelude::Durability::Replicated)]
    pub durability: iggy::prelude::Durability,

    /// Offset completion policy, independent of message durability.
    #[arg(long, default_value_t = iggy::prelude::Durability::Replicated)]
    pub consumer_offset_durability: iggy::prelude::Durability,

    /// Topic journal flush threshold in messages (server default: 1024).
    /// Topic option at creation, so it has no effect with `--reuse-streams`.
    #[arg(long)]
    pub messages_required_to_save: Option<NonZeroU32>,

    /// Type of the newly created benchmark topics. A geo topic uploads each
    /// send to the object store before it commits it, so the server needs
    /// one. Topic option at creation, so it has no effect with
    /// `--reuse-streams`.
    #[arg(long, default_value_t = iggy::prelude::TopicType::Normal)]
    pub topic_type: iggy::prelude::TopicType,

    /// Create the benchmark topics with tiered storage, which moves sealed
    /// segments to the object store. A geo topic cannot have it. Topic option
    /// at creation, so it has no effect with `--reuse-streams`.
    #[arg(long, default_value_t = false)]
    pub tiered_storage: bool,
}

impl IggyBenchArgs {
    /// Each actor sets its own `count` and `commit`. The `count` here is the smallest
    /// batch, which `--min-count` must fit.
    pub fn poll_options(&self) -> PollOptions {
        PollOptions {
            count: self.messages_per_batch.min(),
            max_wait: self.max_wait,
            min_count: self.min_count,
            max_bytes: self
                .max_bytes
                .unwrap_or_else(|| self.batch_reply_bytes().max(DEFAULT_POLL_MAX_BYTES)),
            ..PollOptions::default()
        }
    }

    /// Reply bytes of the largest batch of the largest messages. A poll that starts inside a
    /// stored batch reads one more stored batch than the batches it covers.
    fn batch_reply_bytes(&self) -> u32 {
        let messages = u64::from(self.messages_per_batch.max());
        let stored_batches = messages.div_ceil(u64::from(self.messages_per_batch.min())) + 1;
        let bytes = POLL_RESPONSE_HEADER_SIZE as u64
            + stored_batches * BATCH_HEADER_SIZE as u64
            + messages * (BATCH_MESSAGE_HEADER_SIZE as u64 + u64::from(self.message_size.max()));
        u32::try_from(bytes).unwrap_or(u32::MAX)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only three of the many `IggyError` variants get a message that names the flag"
    )]
    fn poll_options_error(&self, error: &IggyError) -> String {
        let duration = |micros| IggyDuration::from(Duration::from_micros(micros));
        match error {
            IggyError::InvalidMessagesCount => format!(
                "--min-count {} must be in 1..={}, the smallest --messages-per-batch",
                self.min_count,
                self.messages_per_batch.min()
            ),
            IggyError::InvalidCommand => format!(
                "--max-wait {} must be at most {}",
                self.max_wait,
                duration(MAX_DEFERRED_POLL_WAIT_US)
            ),
            IggyError::InvalidSizeBytes => format!(
                "--max-bytes {} must be at least {MIN_DEFERRED_POLL_MAX_BYTES}",
                self.poll_options().max_bytes
            ),
            error => error.to_string(),
        }
    }

    /// Producer-only kinds never poll, so their names and reports leave out the poll options.
    pub const fn polls(&self) -> bool {
        !matches!(
            self.benchmark_kind,
            BenchmarkKindCommand::PinnedProducer(_) | BenchmarkKindCommand::BalancedProducer(_)
        )
    }

    pub fn offsets(&self) -> Option<BenchmarkOffsets> {
        if let BenchmarkKindCommand::PinnedConsumer(consumer) = &self.benchmark_kind {
            return consumer.offsets();
        }
        None
    }

    /// The request timeout that the SDK derives from `--max-wait`. Result names keep it, so
    /// they stay comparable with older results.
    fn request_timeout(&self) -> IggyDuration {
        self.poll_options().request_timeout()
    }

    pub fn transport_command(&self) -> &BenchmarkTransportCommand {
        self.benchmark_kind.transport_command()
    }

    pub fn transport(&self) -> &TransportProtocol {
        self.benchmark_kind.transport_command().transport()
    }

    pub fn server_address(&self) -> &str {
        self.benchmark_kind
            .inner()
            .transport_command()
            .server_address()
    }

    pub fn validate(&mut self) {
        if let BenchmarkKindCommand::PinnedConsumer(consumer) = &self.benchmark_kind
            && let Err(error) = consumer.validate_offsets(self.high_level_api)
        {
            Self::command()
                .error(ErrorKind::ArgumentConflict, error)
                .exit();
        }
        if let Err(error) = self.poll_options().validate() {
            Self::command()
                .error(ErrorKind::ValueValidation, self.poll_options_error(&error))
                .exit();
        }
        if let Some(max_bytes) = self.max_bytes
            && max_bytes < self.batch_reply_bytes()
        {
            println!(
                "Warning: --max-bytes {max_bytes} holds less than one batch ({} B), so polls return partial batches.",
                self.batch_reply_bytes()
            );
        }
        if self.output_dir().is_none()
            && (self.gitref().is_some()
                || self.identifier().is_some()
                || self.remark().is_some()
                || self.extra_info().is_some()
                || self.gitref_date().is_some())
        {
            Self::command()
                .error(
                    ErrorKind::ArgumentConflict,
                    "--git-ref, --git-ref-date, --identifier, --remark, --extra-info can only be used with --output-dir",
                )
                .exit();
        }

        if self.tiered_storage && self.topic_type == iggy::prelude::TopicType::Geo {
            Self::command()
                .error(
                    ErrorKind::ArgumentConflict,
                    "--tiered-storage cannot be used with --topic-type geo",
                )
                .exit();
        }

        if (self.message_batches, self.total_data) == (None, None) {
            self.message_batches = Some(DEFAULT_MESSAGE_BATCHES);
        }

        if let Some(total_data) = self.total_data {
            let samples = total_data.as_bytes_u64() / u64::from(self.message_size().min());
            if samples <= 1 {
                Self::command()
                    .error(
                        ErrorKind::ArgumentConflict,
                        "--total-data must be at least twice --message-size",
                    )
                    .exit();
            }
        }

        if self.producers() > 0 && self.message_size.max() > MAX_PAYLOAD_SIZE {
            Self::command()
                .error(
                    ErrorKind::ValueValidation,
                    format!("--message-size must be at most {MAX_PAYLOAD_SIZE} bytes"),
                )
                .exit();
        }

        if self.high_level_api && !self.messages_per_batch.is_fixed() {
            Self::command()
                .error(
                    ErrorKind::ArgumentConflict,
                    "High-level consumer API (--high-level-api) requires fixed batch size, but random batch size was specified. Use a single value instead of a range for --messages-per-batch.",
                )
                .exit();
        }

        self.benchmark_kind.inner().validate();
    }

    pub const fn messages_per_batch(&self) -> BenchmarkNumericParameter {
        self.messages_per_batch
    }

    pub const fn message_batches(&self) -> Option<NonZeroU32> {
        self.message_batches
    }

    pub const fn message_size(&self) -> BenchmarkNumericParameter {
        self.message_size
    }

    pub const fn total_data(&self) -> Option<IggyByteSize> {
        self.total_data
    }

    // Used only for generation of unique directory name
    #[expect(
        clippy::unwrap_used,
        reason = "`IggyBenchArgs::validate` sets `message_batches` when `total_data` is unset"
    )]
    pub fn data_volume_identifier(&self) -> String {
        self.total_data().map_or_else(
            || self.message_batches().unwrap().to_string(),
            |total_messages_size| format!("{}B", total_messages_size.as_bytes_u64()),
        )
    }

    pub fn streams(&self) -> u32 {
        self.benchmark_kind.inner().streams()
    }

    pub fn number_of_partitions(&self) -> u32 {
        self.benchmark_kind.inner().partitions()
    }

    pub fn consumers(&self) -> u32 {
        self.benchmark_kind.inner().consumers()
    }

    pub fn producers(&self) -> u32 {
        self.benchmark_kind.inner().producers()
    }

    pub fn kind(&self) -> BenchmarkKind {
        self.benchmark_kind.as_simple_kind()
    }

    pub fn number_of_consumer_groups(&self) -> u32 {
        self.benchmark_kind.inner().number_of_consumer_groups()
    }

    pub const fn warmup_time(&self) -> IggyDuration {
        self.warmup_time
    }

    pub const fn sampling_time(&self) -> IggyDuration {
        self.sampling_time
    }

    pub const fn moving_average_window(&self) -> u32 {
        self.moving_average_window
    }

    pub const fn rate_limit(&self) -> Option<IggyByteSize> {
        self.rate_limit
    }

    pub fn output_dir(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .map(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.output_dir.clone(),
            })
    }

    pub fn identifier(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .map(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.identifier.clone(),
            })
    }

    pub fn remark(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .and_then(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.remark.clone(),
            })
    }

    pub fn extra_info(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .and_then(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.extra_info.clone(),
            })
    }

    pub fn gitref(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .and_then(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.gitref.clone(),
            })
    }

    pub fn gitref_date(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .and_then(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.gitref_date.clone(),
            })
    }

    pub fn suite(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .and_then(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.suite.clone(),
            })
    }

    pub fn workload(&self) -> Option<String> {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .and_then(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.workload.clone(),
            })
    }

    pub fn open_charts(&self) -> bool {
        self.benchmark_kind
            .inner()
            .transport_command()
            .output_command()
            .as_ref()
            .is_some_and(|cmd| match cmd {
                BenchmarkOutputCommand::Output(args) => args.open_charts,
            })
    }

    pub fn max_topic_size(&self) -> Option<IggyByteSize> {
        self.benchmark_kind.inner().max_topic_size()
    }

    /// The size limit that the bench creates topics with: no limit without `--max-topic-size`.
    pub fn new_topic_max_size(&self) -> MaxTopicSize {
        self.max_topic_size()
            .map_or(MaxTopicSize::Unlimited, MaxTopicSize::Custom)
    }

    pub fn message_expiry(&self) -> IggyExpiry {
        self.benchmark_kind.inner().message_expiry()
    }

    pub const fn high_level_api(&self) -> bool {
        self.high_level_api
    }

    pub const fn reuse_streams(&self) -> bool {
        self.reuse_streams
    }

    pub const fn durability(&self) -> iggy::prelude::Durability {
        self.durability
    }

    pub const fn consumer_offset_durability(&self) -> iggy::prelude::Durability {
        self.consumer_offset_durability
    }

    /// The type the benchmark topics are created with, `None` for the
    /// server's own default.
    pub fn topic_type(&self) -> Option<iggy::prelude::TopicType> {
        (self.topic_type != iggy::prelude::TopicType::Normal).then_some(self.topic_type)
    }

    /// Whether the benchmark topics are created with tiered storage, `None`
    /// for the server's own default.
    pub const fn tiered_storage(&self) -> Option<bool> {
        if self.tiered_storage {
            Some(true)
        } else {
            None
        }
    }

    pub const fn messages_required_to_save(&self) -> Option<NonZeroU32> {
        self.messages_required_to_save
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn password(&self) -> &str {
        &self.password
    }

    /// Generates the output directory name based on benchmark parameters.
    pub fn generate_dir_name(&self) -> String {
        let benchmark_kind = match &self.benchmark_kind {
            BenchmarkKindCommand::PinnedProducer(_) => "pinned_producer",
            BenchmarkKindCommand::PinnedConsumer(_) => "pinned_consumer",
            BenchmarkKindCommand::PinnedProducerAndConsumer(_) => "pinned_producer_and_consumer",
            BenchmarkKindCommand::BalancedProducer(_) => "balanced_producer",
            BenchmarkKindCommand::BalancedConsumerGroup(_) => "balanced_consumer_group",
            BenchmarkKindCommand::BalancedProducerAndConsumerGroup(_) => {
                "balanced_producer_and_consumer"
            }
            BenchmarkKindCommand::EndToEndProducingConsumer(_) => "end_to_end_producing_consumer",
            BenchmarkKindCommand::EndToEndProducingConsumerGroup(_) => {
                "end_to_end_producing_consumer_group"
            }
            BenchmarkKindCommand::Examples => unreachable!(),
        };

        let transport = self.transport_command().as_str();

        let actors = match &self.benchmark_kind {
            BenchmarkKindCommand::PinnedProducer(_)
            | BenchmarkKindCommand::BalancedProducer(_)
            | BenchmarkKindCommand::EndToEndProducingConsumer(_)
            | BenchmarkKindCommand::EndToEndProducingConsumerGroup(_) => self.producers(),
            BenchmarkKindCommand::PinnedConsumer(_)
            | BenchmarkKindCommand::BalancedConsumerGroup(_) => self.consumers(),
            BenchmarkKindCommand::PinnedProducerAndConsumer(_)
            | BenchmarkKindCommand::BalancedProducerAndConsumerGroup(_) => {
                self.producers() + self.consumers()
            }
            BenchmarkKindCommand::Examples => unreachable!(),
        };

        let data_volume_arg = match (self.total_data, self.message_batches) {
            (Some(total), None) => format!("{total}"),
            (None, Some(batches)) => format!("{batches}"),
            _ => unreachable!(),
        };

        let mut parts = vec![
            benchmark_kind.to_string(),
            actors.to_string(),
            self.message_size().to_string(),
            self.messages_per_batch().to_string(),
            data_volume_arg,
            transport.to_string(),
        ];

        if self.polls() {
            parts.push(format!(
                "wait{}_min{}_bytes{}_timeout{}",
                self.max_wait,
                self.min_count,
                self.poll_options().max_bytes,
                self.request_timeout()
            ));
        }

        if let Some(remark) = &self.remark() {
            parts.push(remark.clone());
        }

        if let Some(gitref) = &self.gitref() {
            parts.push(gitref.clone());
        }

        if let Some(identifier) = &self.identifier() {
            parts.push(identifier.clone());
        }

        parts.join("_")
    }

    /// Generates a human-readable pretty name for the benchmark
    pub fn generate_pretty_name(&self) -> String {
        let consumer_or_producer = match &self.benchmark_kind {
            BenchmarkKindCommand::PinnedProducer(_) | BenchmarkKindCommand::BalancedProducer(_) => {
                format!("{} producers", self.producers())
            }
            BenchmarkKindCommand::PinnedConsumer(_)
            | BenchmarkKindCommand::BalancedConsumerGroup(_) => {
                format!("{} consumers", self.consumers())
            }
            BenchmarkKindCommand::PinnedProducerAndConsumer(_)
            | BenchmarkKindCommand::BalancedProducerAndConsumerGroup(_) => format!(
                "{} producers/{} consumers",
                self.producers(),
                self.consumers()
            ),
            BenchmarkKindCommand::EndToEndProducingConsumer(_) => {
                format!("{} producing consumers", self.producers())
            }
            BenchmarkKindCommand::EndToEndProducingConsumerGroup(_) => {
                format!(
                    "{} producing consumers/{} consumer groups",
                    self.producers(),
                    self.consumers()
                )
            }
            BenchmarkKindCommand::Examples => unreachable!(),
        };

        let mut name = format!(
            "{}, {}B msgs, {} msgs/batch",
            consumer_or_producer,
            self.message_size(),
            self.messages_per_batch(),
        );

        if self.polls() {
            name = format!(
                "{name}, wait {}, min {}, max {}B, timeout {}",
                self.max_wait,
                self.min_count,
                self.poll_options().max_bytes,
                self.request_timeout()
            );
        }

        if let Some(offsets) = self.offsets() {
            name = format!("{name}, {offsets}");
        }
        if let Some(remark) = &self.remark() {
            name = format!("{name} ({remark})");
        }

        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(arguments: &[&str]) -> IggyBenchArgs {
        parse_kind("pinned-consumer", arguments)
    }

    fn parse_kind(kind: &str, arguments: &[&str]) -> IggyBenchArgs {
        let mut command = vec!["iggy-bench"];
        command.extend_from_slice(arguments);
        command.extend_from_slice(&[kind, "tcp"]);
        IggyBenchArgs::try_parse_from(command).unwrap()
    }

    fn poll_error(arguments: &[&str]) -> String {
        let args = parse(arguments);
        let error = args.poll_options().validate().unwrap_err();
        args.poll_options_error(&error)
    }

    #[test]
    fn offset_flags_require_a_low_level_pinned_consumer_and_seed_requires_random() {
        for command in [
            "iggy-bench ppc --start-offset 1 tcp",
            "iggy-bench balanced-consumer-group --offset-pattern random tcp",
            "iggy-bench pc --offset-pattern invalid tcp",
        ] {
            assert!(IggyBenchArgs::try_parse_from(command.split_ascii_whitespace()).is_err());
        }
        for command in [
            "iggy-bench -H pc --start-offset 0 tcp",
            "iggy-bench -H pc --offset-pattern random tcp",
            "iggy-bench pc --seed 1 tcp",
            "iggy-bench pc --offset-pattern sequential --seed 1 tcp",
        ] {
            let args = IggyBenchArgs::try_parse_from(command.split_ascii_whitespace()).unwrap();
            let BenchmarkKindCommand::PinnedConsumer(consumer) = args.benchmark_kind else {
                unreachable!()
            };
            assert!(consumer.validate_offsets(args.high_level_api).is_err());
        }
    }

    #[test]
    fn default_max_bytes_should_fit_one_full_batch() {
        assert_eq!(parse(&[]).poll_options().max_bytes, DEFAULT_POLL_MAX_BYTES);

        let larger = parse(&["-m", "1024"]);
        let max_bytes = larger.poll_options().max_bytes;
        assert!(max_bytes > DEFAULT_POLL_MAX_BYTES);
        assert!(u64::from(max_bytes) >= 1000 * (BATCH_MESSAGE_HEADER_SIZE as u64 + 1024));

        let explicit = parse(&["-m", "1024", "--max-bytes", "4096"]);
        assert_eq!(explicit.poll_options().max_bytes, 4096);
    }

    #[test]
    fn poll_option_errors_should_name_the_flag() {
        assert!(poll_error(&["-P", "10", "--min-count", "11"]).starts_with("--min-count 11 "));
        assert_eq!(
            poll_error(&["--max-wait", "11m"]),
            "--max-wait 11m must be at most 10m"
        );
        assert!(poll_error(&["--max-bytes", "1"]).starts_with("--max-bytes 1 "));
    }

    #[test]
    fn given_topic_flags_when_parsed_should_set_only_the_options_they_name() {
        let unset = parse(&[]);
        assert_eq!(unset.topic_type(), None);
        assert_eq!(unset.tiered_storage(), None);

        let geo = parse(&["--topic-type", "geo"]);
        assert_eq!(geo.topic_type(), Some(iggy::prelude::TopicType::Geo));
        assert_eq!(geo.tiered_storage(), None);

        let tiered = parse(&["--tiered-storage"]);
        assert_eq!(tiered.topic_type(), None);
        assert_eq!(tiered.tiered_storage(), Some(true));
    }

    #[test]
    fn producer_only_names_should_leave_out_poll_options() {
        let producer = parse_kind("pinned-producer", &["-b", "10"]);
        assert!(!producer.generate_dir_name().contains("_wait"));
        assert!(!producer.generate_pretty_name().contains("wait"));

        let consumer = parse(&["-b", "10"]);
        assert!(consumer.generate_dir_name().contains("_wait1s_min1_"));
        assert!(consumer.generate_dir_name().contains("_timeout11s"));
        assert!(
            consumer
                .generate_pretty_name()
                .contains(", wait 1s, min 1,")
        );
        assert!(consumer.generate_pretty_name().contains(", timeout 11s"));
    }
}
