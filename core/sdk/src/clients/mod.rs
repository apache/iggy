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

macro_rules! with_client {
    ($self:expr, $client:ident => $body:expr) => {
        $crate::clients::with_client!($self, iggy_common::binary_operation_deadline(), $client => $body)
    };
    ($self:expr, $deadline:expr, $client:ident => $body:expr) => {{
        let deadline = $deadline;
        iggy_common::with_binary_deadline(deadline, async {
            let $client = tokio::time::timeout_at(deadline, $self.client.read())
                .await
                .map_err(|_| iggy_common::IggyError::TransientNotAccepted)?;
            $body
        })
        .await
    }};
}

pub(crate) use with_client;

mod binary_cluster;
mod binary_consumer_group;
mod binary_consumer_offset;
mod binary_message;
mod binary_partitions;
mod binary_personal_access_tokens;
mod binary_segments;
mod binary_streams;
mod binary_system;
mod binary_topics;
mod binary_users;
/// The [`IggyClient`](crate::clients::client::IggyClient), which wraps one transport client and
/// builds producers, consumers and readers on it.
pub mod client;
/// The builders that create an [`IggyClient`](crate::clients::client::IggyClient) for one
/// transport, with its partitioner and encryptor.
pub mod client_builder;
/// The [`IggyConsumer`](crate::clients::consumer::IggyConsumer), which reads a topic as a stream
/// of messages and stores its offsets as its commit policy says.
pub mod consumer;
/// The [`IggyConsumerBuilder`](crate::clients::consumer_builder::IggyConsumerBuilder), which
/// configures an `IggyConsumer`.
pub mod consumer_builder;
/// The [`IggyGeoConsumer`](crate::clients::geo_consumer::IggyGeoConsumer), which reads a geo
/// topic and its shadow topics as one stream of messages.
pub mod geo_consumer;
/// The [`IggyGeoConsumerBuilder`](crate::clients::geo_consumer_builder::IggyGeoConsumerBuilder),
/// which configures an `IggyGeoConsumer`.
pub mod geo_consumer_builder;
/// The [`IggyProducer`](crate::clients::producer::IggyProducer), which appends messages to a
/// topic, and the core that its sends go through.
pub mod producer;
/// The [`IggyProducerBuilder`](crate::clients::producer_builder::IggyProducerBuilder), which
/// configures an `IggyProducer`, and its send mode.
pub mod producer_builder;
/// The options of the two send modes of a producer: `DirectConfig` and `BackgroundConfig`.
pub mod producer_config;
/// The [`ProducerDispatcher`](crate::clients::producer_dispatcher::ProducerDispatcher), which
/// queues the batches of a background producer on its worker shards.
pub mod producer_dispatcher;
/// The callback that receives the messages that a background producer failed to write.
pub mod producer_error_callback;
pub(crate) mod producer_idempotence;
/// The strategies that pick the worker shard of a background producer for each batch, and the
/// shard worker itself.
pub mod producer_sharding;
/// The [`PartitionReader`](crate::clients::reader::PartitionReader), which reads the partitions
/// of a topic in batches for one consumer.
pub mod reader;
/// The [`ReaderBuilder`](crate::clients::reader_builder::ReaderBuilder), which configures a
/// `PartitionReader`.
pub mod reader_builder;

const ORDERING: std::sync::atomic::Ordering = std::sync::atomic::Ordering::SeqCst;

/// The messages per request of a direct producer whose `batch_length` is 0.
pub const MAX_BATCH_LENGTH: std::num::NonZeroU32 = std::num::NonZeroU32::new(1_000_000).unwrap();
const MIB: usize = 1_048_576;
