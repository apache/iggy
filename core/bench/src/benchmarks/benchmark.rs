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

use crate::args::kind::BenchmarkKindCommand;
use crate::utils::ClientFactory;
use crate::utils::readiness::wait_until_partitions_take_messages;
use crate::{args::common::IggyBenchArgs, utils::client_factory::create_client_factory};
use async_trait::async_trait;
use bench_report::benchmark_kind::BenchmarkKind;
use bench_report::individual_metrics::BenchmarkIndividualMetrics;
use iggy::prelude::*;
use std::num::NonZeroU32;
use std::sync::Arc;
use tokio::task::JoinSet;
use tracing::{info, warn};

use super::balanced_consumer_group::BalancedConsumerGroupBenchmark;
use super::balanced_producer::BalancedProducerBenchmark;
use super::balanced_producer_and_consumer_group::BalancedProducerAndConsumerGroupBenchmark;
use super::end_to_end_producing_consumer::EndToEndProducingConsumerBenchmark;
use super::end_to_end_producing_consumer_group::EndToEndProducingConsumerGroupBenchmark;
use super::pinned_consumer::PinnedConsumerBenchmark;
use super::pinned_producer::PinnedProducerBenchmark;
use super::pinned_producer_and_consumer::PinnedProducerAndConsumerBenchmark;

impl From<IggyBenchArgs> for Box<dyn Benchmarkable> {
    fn from(args: IggyBenchArgs) -> Self {
        let client_factory = create_client_factory(&args);

        match args.benchmark_kind {
            BenchmarkKindCommand::PinnedProducer(_) => {
                Box::new(PinnedProducerBenchmark::new(Arc::new(args), client_factory))
            }

            BenchmarkKindCommand::PinnedConsumer(_) => {
                Box::new(PinnedConsumerBenchmark::new(Arc::new(args), client_factory))
            }

            BenchmarkKindCommand::PinnedProducerAndConsumer(_) => Box::new(
                PinnedProducerAndConsumerBenchmark::new(Arc::new(args), client_factory),
            ),

            BenchmarkKindCommand::BalancedProducer(_) => Box::new(BalancedProducerBenchmark::new(
                Arc::new(args),
                client_factory,
            )),

            BenchmarkKindCommand::BalancedConsumerGroup(_) => Box::new(
                BalancedConsumerGroupBenchmark::new(Arc::new(args), client_factory),
            ),

            BenchmarkKindCommand::BalancedProducerAndConsumerGroup(_) => Box::new(
                BalancedProducerAndConsumerGroupBenchmark::new(Arc::new(args), client_factory),
            ),

            BenchmarkKindCommand::EndToEndProducingConsumer(_) => Box::new(
                EndToEndProducingConsumerBenchmark::new(Arc::new(args), client_factory),
            ),

            BenchmarkKindCommand::EndToEndProducingConsumerGroup(_) => Box::new(
                EndToEndProducingConsumerGroupBenchmark::new(Arc::new(args), client_factory),
            ),
            BenchmarkKindCommand::Examples => {
                unreachable!("Examples should be handled before this point")
            }
        }
    }
}

#[async_trait]
pub trait Benchmarkable: Send {
    async fn run(
        &mut self,
    ) -> Result<JoinSet<Result<BenchmarkIndividualMetrics, IggyError>>, IggyError>;
    fn kind(&self) -> BenchmarkKind;
    fn args(&self) -> &IggyBenchArgs;
    fn client_factory(&self) -> &Arc<dyn ClientFactory>;
    fn print_info(&self);

    /// Below methods have common implementation for all benchmarks.
    /// Initializes the streams and topics for the benchmark.
    /// This method is called before the benchmark is executed.
    async fn init_streams(&self) -> Result<(), IggyError> {
        let number_of_streams = self.args().streams();
        let partitions_count: u32 = self.args().number_of_partitions();
        let client = self.client_factory().create_authenticated_client().await?;
        let reuse_streams = self.args().reuse_streams();
        let streams = client.get_streams().await?;
        let mut streams_to_probe = Vec::new();
        for i in 1..=number_of_streams {
            let stream_name = format!("bench-stream-{i}");
            let stream_id: Identifier = stream_name.as_str().try_into()?;
            if streams.iter().any(|s| s.name == stream_name) {
                if reuse_streams {
                    info!("Appending to existing stream '{}'", stream_name);
                    continue;
                }
                warn!(
                    "Deleting pre-existing stream '{}' - {:?} benchmark requires fresh streams to avoid stale data in consumers",
                    stream_name,
                    self.kind()
                );
                client.delete_stream(&stream_id).await?;
            }

            info!("Creating the test stream '{}'", stream_name);
            let _: StreamDetails = client
                .create_stream(&stream_name, &StreamCreateOptions::default())
                .await?;
            let topic_name = "topic-1".to_string();
            let max_topic_size = self.args().new_topic_max_size();
            let message_expiry = self.args().message_expiry();
            let durability = self.args().durability();
            let messages_required_to_save =
                self.args().messages_required_to_save().map(NonZeroU32::get);

            let topic_type = self.args().topic_type();
            let tiered_storage = self.args().tiered_storage();

            info!(
                "Creating the test topic '{}' for stream '{}' with max topic size: {:?}, message expiry: {}, durability: {}, messages required to save: {:?}, topic type: {:?}, tiered storage: {:?}",
                topic_name,
                stream_name,
                max_topic_size,
                message_expiry,
                durability,
                messages_required_to_save,
                topic_type,
                tiered_storage
            );

            let _: TopicDetails = client
                .create_topic(
                    &stream_id,
                    &topic_name,
                    &TopicCreateOptions {
                        partitions_count: Some(partitions_count),
                        message_expiry: (message_expiry != IggyExpiry::ServerDefault)
                            .then_some(message_expiry),
                        max_topic_size: (max_topic_size != MaxTopicSize::ServerDefault)
                            .then_some(max_topic_size),
                        durability,
                        consumer_offset_durability: self.args().consumer_offset_durability(),
                        messages_required_to_save,
                        topic_type,
                        tiered_storage,
                        ..TopicCreateOptions::default()
                    },
                )
                .await?;
            if topic_type.is_some() || tiered_storage.is_some() {
                streams_to_probe.push(stream_id);
            }
        }
        // After every topic is created, so their start-ups overlap.
        for stream_id in &streams_to_probe {
            wait_until_partitions_take_messages(&client, stream_id, partitions_count).await?;
        }
        Ok(())
    }

    async fn check_streams(&self) -> Result<(), IggyError> {
        let number_of_streams = self.args().streams();
        let client = self.client_factory().create_authenticated_client().await?;
        let streams = client.get_streams().await?;
        for i in 1..=number_of_streams {
            let stream_name = format!("bench-stream-{i}");
            if streams.iter().all(|s| s.name != stream_name) {
                return Err(IggyError::ResourceNotFound(format!(
                    "Streams for testing are not properly initialized. Stream '{stream_name}' is missing."
                )));
            }
        }
        Ok(())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "`IggyBenchArgs::validate` sets `message_batches` when `total_data` is unset"
    )]
    fn common_params_str(&self) -> String {
        let message_size = format!("message size: {} b,", self.args().message_size());
        let messages_per_batch = format!(
            " messages per batch: {} b,",
            self.args().messages_per_batch()
        );
        let data = self.args().total_data().map_or_else(
            || {
                format!(
                    " total batches to send: {},",
                    self.args().message_batches().unwrap()
                )
            },
            |data| format!(" total data to send: {data},"),
        );
        let rate_limit = self
            .args()
            .rate_limit()
            .map_or_default(|rl| format!(" global rate limit: {rl}/s"));

        format!("{message_size}{messages_per_batch}{data}{rate_limit}")
    }
}
