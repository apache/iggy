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
    actors::consumer::{
        BenchmarkConsumer,
        client::{
            high_level::HighLevelConsumerClient, interface::BenchmarkConsumerConfig,
            low_level::LowLevelConsumerClient,
        },
    },
    utils::{finish_condition::BenchmarkFinishCondition, warmup::BenchmarkWarmup},
};
use bench_report::{
    benchmark_kind::BenchmarkKind, individual_metrics::BenchmarkIndividualMetrics,
    numeric_parameter::BenchmarkNumericParameter, options::BenchmarkOffsets,
};
use iggy::prelude::*;

pub enum TypedBenchmarkConsumer {
    High(Box<BenchmarkConsumer<HighLevelConsumerClient>>),
    Low(Box<BenchmarkConsumer<LowLevelConsumerClient>>),
}

/// The arguments of [`TypedBenchmarkConsumer::new`].
pub struct ConsumerParams {
    pub use_high_level_api: bool,
    pub client_factory: Arc<dyn ClientFactory>,
    pub benchmark_kind: BenchmarkKind,
    pub consumer_id: u32,
    pub consumer_group_id: Option<u32>,
    pub stream_id: String,
    pub messages_per_batch: BenchmarkNumericParameter,
    pub finish_condition: Arc<BenchmarkFinishCondition>,
    pub warmup: BenchmarkWarmup,
    pub sampling_time: IggyDuration,
    pub moving_average_window: u32,
    pub polling_kind: PollingKind,
    pub offsets: Option<BenchmarkOffsets>,
    pub poll_options: PollOptions,
    pub limit_bytes_per_second: Option<IggyByteSize>,
    pub origin_timestamp_latency_calculation: bool,
    pub pretty: bool,
}

impl TypedBenchmarkConsumer {
    pub fn new(params: ConsumerParams) -> Self {
        let ConsumerParams {
            use_high_level_api,
            client_factory,
            benchmark_kind,
            consumer_id,
            consumer_group_id,
            stream_id,
            messages_per_batch,
            finish_condition,
            warmup,
            sampling_time,
            moving_average_window,
            polling_kind,
            offsets,
            poll_options,
            limit_bytes_per_second,
            origin_timestamp_latency_calculation,
            pretty,
        } = params;

        let config = BenchmarkConsumerConfig {
            consumer_id,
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
            Self::High(Box::new(BenchmarkConsumer::new(
                HighLevelConsumerClient::new(client_factory, config.clone()),
                benchmark_kind,
                finish_condition,
                sampling_time,
                moving_average_window,
                limit_bytes_per_second,
                config,
            )))
        } else {
            Self::Low(Box::new(BenchmarkConsumer::new(
                LowLevelConsumerClient::new(client_factory, config.clone(), offsets),
                benchmark_kind,
                finish_condition,
                sampling_time,
                moving_average_window,
                limit_bytes_per_second,
                config,
            )))
        }
    }

    pub async fn run(self) -> Result<BenchmarkIndividualMetrics, IggyError> {
        match self {
            Self::High(c) => c.run().await,
            Self::Low(c) => c.run().await,
        }
    }
}
