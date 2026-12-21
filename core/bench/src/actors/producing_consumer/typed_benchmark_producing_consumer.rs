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

use crate::utils::ClientFactory;
use crate::{
    actors::{
        consumer::client::{
            high_level::HighLevelConsumerClient, interface::BenchmarkConsumerConfig,
            low_level::LowLevelConsumerClient,
        },
        producer::client::{
            high_level::HighLevelProducerClient, interface::BenchmarkProducerConfig,
            low_level::LowLevelProducerClient,
        },
        producing_consumer::BenchmarkProducingConsumer,
    },
    utils::{finish_condition::BenchmarkFinishCondition, warmup::BenchmarkWarmup},
};
use bench_report::{
    benchmark_kind::BenchmarkKind, individual_metrics::BenchmarkIndividualMetrics,
    numeric_parameter::BenchmarkNumericParameter,
};

use iggy::prelude::*;

pub enum TypedBenchmarkProducingConsumer {
    High(Box<BenchmarkProducingConsumer<HighLevelProducerClient, HighLevelConsumerClient>>),
    Low(Box<BenchmarkProducingConsumer<LowLevelProducerClient, LowLevelConsumerClient>>),
}

/// The arguments of [`TypedBenchmarkProducingConsumer::new`].
pub struct ProducingConsumerParams {
    pub use_high_level_api: bool,
    pub client_factory: Arc<dyn ClientFactory>,
    pub benchmark_kind: BenchmarkKind,
    pub actor_id: u32,
    pub consumer_group_id: Option<u32>,
    pub stream_id: String,
    pub partitions_count: u32,
    pub messages_per_batch: BenchmarkNumericParameter,
    pub message_size: BenchmarkNumericParameter,
    pub send_finish_condition: Arc<BenchmarkFinishCondition>,
    pub poll_finish_condition: Arc<BenchmarkFinishCondition>,
    pub warmup: BenchmarkWarmup,
    pub sampling_time: IggyDuration,
    pub moving_average_window: u32,
    pub limit_bytes_per_second: Option<IggyByteSize>,
    pub polling_kind: PollingKind,
    pub poll_options: PollOptions,
    pub origin_timestamp_latency_calculation: bool,
    pub pretty: bool,
}

impl TypedBenchmarkProducingConsumer {
    pub fn new(params: ProducingConsumerParams) -> Self {
        let ProducingConsumerParams {
            use_high_level_api,
            client_factory,
            benchmark_kind,
            actor_id,
            consumer_group_id,
            stream_id,
            partitions_count,
            messages_per_batch,
            message_size,
            send_finish_condition,
            poll_finish_condition,
            warmup,
            sampling_time,
            moving_average_window,
            limit_bytes_per_second,
            polling_kind,
            poll_options,
            origin_timestamp_latency_calculation,
            pretty,
        } = params;

        let producer_config = BenchmarkProducerConfig {
            producer_id: actor_id,
            stream_id: stream_id.clone(),
            partitions: partitions_count,
            messages_per_batch,
            message_size,
            warmup,
            pretty,
        };

        let consumer_config = BenchmarkConsumerConfig {
            consumer_id: actor_id,
            consumer_group_id,
            stream_id,
            messages_per_batch,
            warmup,
            polling_kind,
            poll_options,
            origin_timestamp_latency_calculation,
            pretty,
        };

        if use_high_level_api {
            let producer =
                HighLevelProducerClient::new(client_factory.clone(), producer_config.clone());
            let consumer = HighLevelConsumerClient::new(client_factory, consumer_config.clone());
            Self::High(Box::new(BenchmarkProducingConsumer {
                producer,
                consumer,
                benchmark_kind,
                send_finish_condition,
                poll_finish_condition,
                sampling_time,
                moving_average_window,
                limit_bytes_per_second,
                producer_config,
                consumer_config,
            }))
        } else {
            let producer =
                LowLevelProducerClient::new(client_factory.clone(), producer_config.clone());
            let consumer =
                LowLevelConsumerClient::new(client_factory, consumer_config.clone(), None);
            Self::Low(Box::new(BenchmarkProducingConsumer {
                producer,
                consumer,
                benchmark_kind,
                send_finish_condition,
                poll_finish_condition,
                sampling_time,
                moving_average_window,
                limit_bytes_per_second,
                producer_config,
                consumer_config,
            }))
        }
    }

    pub async fn run(self) -> Result<BenchmarkIndividualMetrics, IggyError> {
        match self {
            Self::High(p) => Box::pin(p.run()).await,
            Self::Low(p) => p.run().await,
        }
    }
}
