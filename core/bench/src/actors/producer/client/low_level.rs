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
use crate::utils::ipc_link::IpcMonitor;
use crate::{
    actors::{
        ApiLabel, BatchMetrics, BenchmarkInit,
        producer::client::{
            BenchmarkProducerClient,
            interface::{BenchmarkProducerConfig, ProducerClient},
        },
    },
    utils::batch_generator::BenchmarkBatchGenerator,
};
use bench_report::actor_kind::ActorKind;
use iggy::prelude::*;
use tokio::time::Instant;

pub struct LowLevelProducerClient {
    client_factory: Arc<dyn ClientFactory>,
    config: BenchmarkProducerConfig,
    client: Option<IggyClient>,
    /// Set by the wait in a run with the shared memory link.
    ipc: Option<IpcMonitor>,
    stream_id: Identifier,
    topic_id: Identifier,
    partitioning: Partitioning,
}

impl LowLevelProducerClient {
    pub fn new(client_factory: Arc<dyn ClientFactory>, config: BenchmarkProducerConfig) -> Self {
        Self {
            client_factory,
            config,
            client: None,
            ipc: None,
            stream_id: Identifier::default(),
            topic_id: Identifier::default(),
            partitioning: Partitioning::partition_id(0),
        }
    }
}

impl ProducerClient for LowLevelProducerClient {
    #[expect(
        clippy::unwrap_used,
        reason = "`setup` sets the client before the first send, and a batch holds at most `messages_per_batch` messages, which is a `u32`"
    )]
    async fn produce_batch(
        &mut self,
        batch_generator: &mut BenchmarkBatchGenerator,
    ) -> Result<Option<BatchMetrics>, IggyError> {
        let client = self.client.as_mut().unwrap();
        let batch = batch_generator.generate_batch();
        if batch.messages.is_empty() {
            return Ok(None);
        }

        let before_send = Instant::now();
        let _: SendMessagesResponse = client
            .send_messages(
                &self.stream_id,
                &self.topic_id,
                &self.partitioning,
                &mut batch.messages,
            )
            .await?;
        let latency = before_send.elapsed();

        Ok(Some(BatchMetrics {
            messages: u32::try_from(batch.messages.len()).unwrap(),
            user_data_bytes: batch.user_data_bytes,
            total_bytes: batch.total_bytes,
            latency,
        }))
    }
}

impl BenchmarkInit for LowLevelProducerClient {
    #[expect(
        clippy::panic,
        reason = "every benchmark kind with producers has at least one partition"
    )]
    async fn setup(&mut self) -> Result<(), IggyError> {
        let default_partition_id = 0u32;
        let partitions = self.config.partitions;

        let client = self.client_factory.create_authenticated_client().await?;

        let partitioning = match partitions {
            0 => panic!("Partition count must be greater than 0"),
            1 => Partitioning::partition_id(default_partition_id),
            _ => Partitioning::balanced(),
        };

        self.client = Some(client);
        self.partitioning = partitioning;
        self.stream_id = self.config.stream_id.as_str().try_into()?;
        self.topic_id = Identifier::from_str_value("topic-1")?;
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "`setup` sets the client before the wait for the shared memory link"
    )]
    async fn wait_until_uses_ipc(
        &mut self,
        actor: ActorKind,
        actor_id: u32,
    ) -> Result<(), IggyError> {
        let client = self.client.as_ref().expect("client not initialized");
        self.ipc = self
            .client_factory
            .wait_until_uses_ipc(client, actor, actor_id)
            .await?;
        Ok(())
    }

    async fn ensure_uses_ipc(&self, actor: ActorKind, actor_id: u32) -> Result<(), IggyError> {
        match &self.ipc {
            Some(ipc) => ipc.check(actor, actor_id).await,
            None => Ok(()),
        }
    }
}
impl ApiLabel for LowLevelProducerClient {
    const API_LABEL: &'static str = "low-level";
}
impl BenchmarkProducerClient for LowLevelProducerClient {}
