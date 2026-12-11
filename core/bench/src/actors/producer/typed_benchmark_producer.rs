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

use crate::utils::ClientFactory;
use crate::{
    actors::producer::{
        BenchmarkProducer,
        client::{
            high_level::HighLevelProducerClient, interface::BenchmarkProducerConfig,
            low_level::LowLevelProducerClient,
        },
    },
    utils::{finish_condition::BenchmarkFinishCondition, warmup::BenchmarkWarmup},
};
use bench_report::{
    benchmark_kind::BenchmarkKind, individual_metrics::BenchmarkIndividualMetrics,
    numeric_parameter::BenchmarkNumericParameter,
};
use iggy::prelude::*;
use std::sync::Arc;

pub enum TypedBenchmarkProducer {
    High(BenchmarkProducer<HighLevelProducerClient>),
    Low(BenchmarkProducer<LowLevelProducerClient>),
}

/// The arguments of [`TypedBenchmarkProducer::new`].
pub struct ProducerParams {
    pub use_high_level_api: bool,
    pub client_factory: Arc<dyn ClientFactory>,
    pub benchmark_kind: BenchmarkKind,
    pub producer_id: u32,
    pub stream_id: String,
    pub partitions: u32,
    pub messages_per_batch: BenchmarkNumericParameter,
    pub message_size: BenchmarkNumericParameter,
    pub finish_condition: Arc<BenchmarkFinishCondition>,
    pub warmup: BenchmarkWarmup,
    pub sampling_time: IggyDuration,
    pub moving_average_window: u32,
    pub limit_bytes_per_second: Option<IggyByteSize>,
    pub pretty: bool,
}

impl TypedBenchmarkProducer {
    pub fn new(params: ProducerParams) -> Self {
        let ProducerParams {
            use_high_level_api,
            client_factory,
            benchmark_kind,
            producer_id,
            stream_id,
            partitions,
            messages_per_batch,
            message_size,
            finish_condition,
            warmup,
            sampling_time,
            moving_average_window,
            limit_bytes_per_second,
            pretty,
        } = params;

        let config = BenchmarkProducerConfig {
            producer_id,
            stream_id,
            partitions,
            messages_per_batch,
            message_size,
            warmup,
            pretty,
        };

        if use_high_level_api {
            let client = HighLevelProducerClient::new(client_factory, config.clone());
            Self::High(BenchmarkProducer::new(
                client,
                benchmark_kind,
                finish_condition,
                sampling_time,
                moving_average_window,
                limit_bytes_per_second,
                config,
            ))
        } else {
            let client = LowLevelProducerClient::new(client_factory, config.clone());
            Self::Low(BenchmarkProducer::new(
                client,
                benchmark_kind,
                finish_condition,
                sampling_time,
                moving_average_window,
                limit_bytes_per_second,
                config,
            ))
        }
    }

    pub async fn run(self) -> Result<BenchmarkIndividualMetrics, IggyError> {
        match self {
            Self::High(producer) => Box::pin(producer.run()).await,
            Self::Low(producer) => producer.run().await,
        }
    }
}
