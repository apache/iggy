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

use super::{CONSUMER_GROUP_BASE_ID, CONSUMER_GROUP_NAME_PREFIX};
use crate::utils::ClientFactory;
use crate::{
    actors::{
        consumer::typed_benchmark_consumer::{ConsumerParams, TypedBenchmarkConsumer},
        producer::typed_benchmark_producer::{ProducerParams, TypedBenchmarkProducer},
        producing_consumer::typed_benchmark_producing_consumer::{
            ProducingConsumerParams, TypedBenchmarkProducingConsumer,
        },
    },
    args::common::IggyBenchArgs,
    utils::{
        finish_condition::{BenchmarkFinishCondition, BenchmarkFinishConditionMode},
        warmup::BenchmarkWarmup,
    },
};
use bench_report::{benchmark_kind::BenchmarkKind, individual_metrics::BenchmarkIndividualMetrics};
use iggy::prelude::*;
use std::{future::Future, sync::Arc};
use tracing::{error, info};

/// # Errors
/// The group name or the consumer id is not a valid identifier, or the server
/// refuses the join.
pub async fn create_consumer(
    client: &IggyClient,
    consumer_group_id: Option<&u32>,
    stream_id: &Identifier,
    topic_id: &Identifier,
    consumer_id: u32,
) -> Result<Consumer, IggyError> {
    match consumer_group_id {
        Some(consumer_group_id) => {
            info!(
                "Consumer #{} → joining consumer group #{}",
                consumer_id, consumer_group_id
            );
            // By name: the group was created by name and the server assigns its
            // own numeric id, which need not equal the bench's counter.
            let cg_identifier =
                Identifier::named(&format!("{CONSUMER_GROUP_NAME_PREFIX}-{consumer_group_id}"))?;
            client
                .join_consumer_group(stream_id, topic_id, &cg_identifier)
                .await
                .inspect_err(|error| {
                    error!(
                        "Consumer #{consumer_id} failed to join consumer group #{consumer_group_id}: {error}"
                    );
                })?;
            Ok(Consumer::group(cg_identifier))
        }
        None => Ok(Consumer::new(consumer_id.try_into()?)),
    }
}

pub fn rate_limit_per_actor(total_rate: Option<IggyByteSize>, actors: u32) -> Option<IggyByteSize> {
    total_rate.and_then(|rl| {
        let per_actor = rl.as_bytes_u64() / u64::from(actors);
        if per_actor > 0 {
            Some(per_actor.into())
        } else {
            None
        }
    })
}

const fn stream_index(actor_id: u32, streams: u32) -> u32 {
    1 + (actor_id - 1) % streams
}

pub async fn init_consumer_groups(
    client_factory: &Arc<dyn ClientFactory>,
    args: &IggyBenchArgs,
) -> Result<(), IggyError> {
    let client = client_factory.create_authenticated_client().await?;
    let cg_count = args.number_of_consumer_groups();

    for i in 1..=cg_count {
        let consumer_group_id = CONSUMER_GROUP_BASE_ID + i;
        let stream_name = format!("bench-stream-{i}");
        let stream_id: Identifier = stream_name.as_str().try_into()?;
        let topic_id: Identifier = "topic-1".try_into()?;
        let consumer_group_name = format!("{CONSUMER_GROUP_NAME_PREFIX}-{consumer_group_id}");
        info!(
            "Creating test consumer group: name={},  stream={}, topic={}",
            consumer_group_name, stream_name, topic_id
        );
        if let Err(err) = client
            .create_consumer_group(&stream_id, &topic_id, &consumer_group_name)
            .await
        {
            error!("Error when creating consumer group {consumer_group_id}: {err}");
        }
    }
    Ok(())
}

pub fn build_producer_futures(
    client_factory: &Arc<dyn ClientFactory>,
    args: &IggyBenchArgs,
    warmup: BenchmarkWarmup,
) -> Vec<impl Future<Output = Result<BenchmarkIndividualMetrics, IggyError>> + Send + use<>> {
    let streams = args.streams();
    let partitions = args.number_of_partitions();
    let producers = args.producers();
    let actors = args.producers() + args.consumers();
    let messages_per_batch = args.messages_per_batch();
    let message_size = args.message_size();
    let sampling_time = args.sampling_time();
    let moving_average_window = args.moving_average_window();
    let kind = args.kind();
    let pretty = args.pretty;
    let shared_finish_condition =
        BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::Shared);
    // The total covers the polled bytes too, so the consumers count toward the split even though
    // they have no limit of their own.
    let rate_limit = rate_limit_per_actor(args.rate_limit(), actors);
    let use_high_level_api = args.high_level_api();

    (1..=producers)
        .map(|producer_id| {
            let client_factory = client_factory.clone();

            let finish_condition = if partitions > 1 {
                shared_finish_condition.clone()
            } else {
                BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::PerProducer)
            };

            let stream_idx = stream_index(producer_id, streams);
            let stream_id = format!("bench-stream-{stream_idx}");

            async move {
                let producer = TypedBenchmarkProducer::new(ProducerParams {
                    use_high_level_api,
                    client_factory,
                    benchmark_kind: kind,
                    producer_id,
                    stream_id,
                    partitions,
                    messages_per_batch,
                    message_size,
                    finish_condition,
                    warmup,
                    sampling_time,
                    moving_average_window,
                    limit_bytes_per_second: rate_limit,
                    pretty,
                });
                producer.run().await
            }
        })
        .collect()
}

pub fn build_consumer_futures(
    client_factory: &Arc<dyn ClientFactory>,
    args: &IggyBenchArgs,
    warmup: BenchmarkWarmup,
) -> Vec<impl Future<Output = Result<BenchmarkIndividualMetrics, IggyError>> + Send + use<>> {
    let cg_count = args.number_of_consumer_groups();
    let streams = if cg_count > 0 {
        cg_count
    } else {
        args.streams()
    };
    let consumers = args.consumers();
    let actors = args.producers() + args.consumers();
    let messages_per_batch = args.messages_per_batch();
    let sampling_time = args.sampling_time();
    let moving_average_window = args.moving_average_window();
    let kind = args.kind();
    let pretty = args.pretty;
    let poll_options = args.poll_options();
    let offsets = args.offsets();
    let polling_kind = if cg_count > 0 {
        PollingKind::Next
    } else {
        PollingKind::Offset
    };
    let origin_timestamp_latency_calculation = match args.kind() {
        BenchmarkKind::PinnedConsumer | BenchmarkKind::BalancedConsumerGroup => false,
        BenchmarkKind::PinnedProducerAndConsumer
        | BenchmarkKind::BalancedProducerAndConsumerGroup => true,
        BenchmarkKind::PinnedProducer
        | BenchmarkKind::BalancedProducer
        | BenchmarkKind::EndToEndProducingConsumer
        | BenchmarkKind::EndToEndProducingConsumerGroup => unreachable!(),
    };

    let global_finish_condition =
        BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::Shared);
    // A consumer that reports message age polls what its producers send, and a deferred poll
    // waits at the server for new data. A limit could only hold it back after a stall, and the
    // backlog would count as latency.
    let rate_limit = if origin_timestamp_latency_calculation {
        None
    } else {
        rate_limit_per_actor(args.rate_limit(), actors)
    };
    let use_high_level_api = args.high_level_api();

    (1..=consumers)
        .map(|consumer_id| {
            let client_factory = client_factory.clone();
            let finish_condition = if cg_count > 0 {
                global_finish_condition.clone()
            } else {
                BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::PerConsumer)
            };
            let stream_idx = stream_index(consumer_id, streams);
            let stream_id = format!("bench-stream-{stream_idx}");
            // Groups are created as `BASE + 1..=cg_count`, one per stream, so the
            // consumer must land on the group of the stream it polls.
            let consumer_group_id = if cg_count > 0 {
                Some(CONSUMER_GROUP_BASE_ID + stream_idx)
            } else {
                None
            };

            async move {
                let consumer = TypedBenchmarkConsumer::new(ConsumerParams {
                    use_high_level_api,
                    client_factory,
                    benchmark_kind: kind,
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
                    limit_bytes_per_second: rate_limit,
                    origin_timestamp_latency_calculation,
                    pretty,
                });
                consumer.run().await
            }
        })
        .collect()
}

pub fn build_producing_consumers_futures(
    client_factory: &Arc<dyn ClientFactory>,
    args: &Arc<IggyBenchArgs>,
    warmup: BenchmarkWarmup,
) -> Vec<impl Future<Output = Result<BenchmarkIndividualMetrics, IggyError>> + Send + use<>> {
    let producing_consumers = args.producers();
    let streams = args.streams();
    let partitions = args.number_of_partitions();
    let messages_per_batch = args.messages_per_batch();
    let message_size = args.message_size();
    let polling_kind = PollingKind::Offset;

    (1..=producing_consumers)
        .map(|actor_id| {
            let client_factory_clone = client_factory.clone();
            let args_clone = args.clone();
            let stream_idx = stream_index(actor_id, streams);
            let stream_id = format!("bench-stream-{stream_idx}");

            let send_finish_condition = BenchmarkFinishCondition::new(
                args,
                BenchmarkFinishConditionMode::PerProducingConsumer,
            );
            let poll_finish_condition = BenchmarkFinishCondition::new(
                args,
                BenchmarkFinishConditionMode::PerProducingConsumer,
            );
            let origin_timestamp_latency_calculation = true;
            let use_high_level_api = args.high_level_api();
            let rate_limit = rate_limit_per_actor(args.rate_limit(), producing_consumers);

            async move {
                info!(
                    "Executing producing consumer #{}, stream_id={}",
                    actor_id, stream_id
                );
                let actor = TypedBenchmarkProducingConsumer::new(ProducingConsumerParams {
                    use_high_level_api,
                    client_factory: client_factory_clone,
                    benchmark_kind: args_clone.kind(),
                    actor_id,
                    consumer_group_id: None,
                    stream_id,
                    partitions_count: partitions,
                    messages_per_batch,
                    message_size,
                    send_finish_condition: send_finish_condition.clone(),
                    poll_finish_condition: poll_finish_condition.clone(),
                    warmup,
                    sampling_time: args_clone.sampling_time(),
                    moving_average_window: args_clone.moving_average_window(),
                    limit_bytes_per_second: rate_limit,
                    polling_kind,
                    poll_options: args_clone.poll_options(),
                    origin_timestamp_latency_calculation,
                    pretty: args_clone.pretty,
                });
                actor.run().await
            }
        })
        .collect()
}

pub fn build_producing_consumer_groups_futures(
    client_factory: &Arc<dyn ClientFactory>,
    args: &Arc<IggyBenchArgs>,
    warmup: BenchmarkWarmup,
) -> Vec<impl Future<Output = Result<BenchmarkIndividualMetrics, IggyError>> + Send + use<>> {
    let producers = args.producers();
    let consumers = args.consumers();
    let total_actors = producers.max(consumers);
    let partitions = args.number_of_partitions();
    let cg_count = args.number_of_consumer_groups();
    let messages_per_batch = args.messages_per_batch();
    let message_size = args.message_size();
    let start_consumer_group_id = CONSUMER_GROUP_BASE_ID;
    let polling_kind = PollingKind::Next;
    let use_high_level_api = args.high_level_api();
    let shared_send_finish_condition =
        BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::SharedHalf);

    let shared_poll_finish_condition =
        BenchmarkFinishCondition::new(args, BenchmarkFinishConditionMode::SharedHalf);

    (1..=total_actors)
        .map(|actor_id| {
            let client_factory_clone = client_factory.clone();
            let args_clone = args.clone();
            let stream_idx = stream_index(actor_id, cg_count);
            let stream_id = format!("bench-stream-{stream_idx}");

            let should_produce = actor_id <= producers;
            let should_consume = actor_id <= consumers;

            let send_finish_condition = if should_produce {
                shared_send_finish_condition.clone()
            } else {
                BenchmarkFinishCondition::new_empty()
            };

            let poll_finish_condition = if should_consume {
                shared_poll_finish_condition.clone()
            } else {
                BenchmarkFinishCondition::new_empty()
            };

            let rate_limit = if should_produce {
                rate_limit_per_actor(args.rate_limit(), producers)
            } else {
                None
            };

            let consumer_group_id = if should_consume {
                // Match the group name created for this stream.
                Some(start_consumer_group_id + stream_idx)
            } else {
                None
            };
            let origin_timestamp_latency_calculation = true;

            async move {
                let actor_type = match (should_produce, should_consume) {
                    (true, true) => "(producer+consumer)",
                    (true, false) => "(producer only)",
                    (false, true) => "(consumer only)",
                    (false, false) => unreachable!(),
                };

                info!(
                    "Executing producing consumer #{}{} stream_id={} {}",
                    actor_id,
                    consumer_group_id
                        .map_or_else(String::new, |group_id| format!(" in group={group_id}")),
                    stream_id,
                    actor_type
                );
                let actor = TypedBenchmarkProducingConsumer::new(ProducingConsumerParams {
                    use_high_level_api,
                    client_factory: client_factory_clone,
                    benchmark_kind: args_clone.kind(),
                    actor_id,
                    consumer_group_id,
                    stream_id,
                    partitions_count: partitions,
                    messages_per_batch,
                    message_size,
                    send_finish_condition,
                    poll_finish_condition,
                    warmup,
                    sampling_time: args_clone.sampling_time(),
                    moving_average_window: args_clone.moving_average_window(),
                    limit_bytes_per_second: rate_limit,
                    polling_kind,
                    poll_options: args_clone.poll_options(),
                    origin_timestamp_latency_calculation,
                    pretty: args_clone.pretty,
                });

                actor.run().await
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn pinned_consumers_share_the_requested_streams() {
        let args = IggyBenchArgs::try_parse_from(
            "iggy-bench pc -s 2 -c 5 --offset-pattern random tcp".split_ascii_whitespace(),
        )
        .unwrap();
        let streams: Vec<_> = (1..=args.consumers())
            .map(|consumer_id| stream_index(consumer_id, args.streams()))
            .collect();
        assert_eq!(streams, [1, 2, 1, 2, 1]);
    }
}
