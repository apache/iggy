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

#![expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]

use std::future::{pending, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bench_report::actor_kind::ActorKind;
use iggy::prelude::IggyError;
use tokio::time::{Instant, sleep_until};

use crate::actors::consumer::client::BenchmarkConsumerClient;
use crate::actors::consumer::client::interface::ConsumerClient;
use crate::actors::producer::client::BenchmarkProducerClient;
use crate::actors::producer::client::interface::ProducerClient;
use crate::actors::{ApiLabel, BatchMetrics, BenchmarkInit};
use crate::utils::batch_generator::BenchmarkBatchGenerator;

const BATCH_BYTES: u64 = 32;

/// The error of each batch call of [`FakeTcpClient`]. It differs from the error of the wait, so a
/// test tells an actor that measured over TCP from one that stopped at the wait.
const BATCH_ON_TCP: IggyError = IggyError::InvalidCommand;

pub struct FakeConsumer {
    pub resets: Arc<AtomicUsize>,
    // Stands for a group member with drained partitions, whose poll never returns.
    pub blocked: bool,
}

/// Delivers one batch at `ready_at`, then blocks like a group member with drained partitions.
/// A poll dropped before it delivers leaves the batch for the next poll.
pub struct FakeLateConsumer {
    ready_at: Instant,
    delivered: bool,
}

pub struct FakeProducer;

/// A client whose connections stay on TCP, so an actor must stop at the wait for the link.
pub struct FakeTcpClient;

/// The batch of [`FakeFallbackClient`] during which its connections leave the link.
pub const FALLBACK_BATCH: usize = 2;

/// A client whose connections leave the link during its batch [`FALLBACK_BATCH`]. It counts its
/// batches in `batches`, so a test sees where the actor stopped.
pub struct FakeFallbackClient {
    pub batches: Arc<AtomicUsize>,
}

impl FakeLateConsumer {
    pub const fn new(ready_at: Instant) -> Self {
        Self {
            ready_at,
            delivered: false,
        }
    }
}

impl ConsumerClient for FakeConsumer {
    async fn consume_batch(&mut self) -> Result<Option<BatchMetrics>, IggyError> {
        if self.blocked {
            return pending().await;
        }
        Ok(Some(batch()))
    }

    fn reset_offsets(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        self.resets.fetch_add(1, Ordering::Relaxed);
        ready(Ok(()))
    }
}

impl BenchmarkInit for FakeConsumer {
    fn setup(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn wait_until_uses_ipc(
        &mut self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn ensure_uses_ipc(
        &self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }
}

impl ApiLabel for FakeConsumer {
    const API_LABEL: &'static str = "fake";
}

impl BenchmarkConsumerClient for FakeConsumer {}

impl ConsumerClient for FakeLateConsumer {
    async fn consume_batch(&mut self) -> Result<Option<BatchMetrics>, IggyError> {
        if self.delivered {
            return pending().await;
        }
        sleep_until(self.ready_at).await;
        self.delivered = true;
        Ok(Some(batch()))
    }

    fn reset_offsets(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }
}

impl BenchmarkInit for FakeLateConsumer {
    fn setup(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn wait_until_uses_ipc(
        &mut self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn ensure_uses_ipc(
        &self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }
}

impl ApiLabel for FakeLateConsumer {
    const API_LABEL: &'static str = "fake";
}

impl BenchmarkConsumerClient for FakeLateConsumer {}

impl ProducerClient for FakeProducer {
    fn produce_batch(
        &mut self,
        _batch_generator: &mut BenchmarkBatchGenerator,
    ) -> impl Future<Output = Result<Option<BatchMetrics>, IggyError>> {
        ready(Ok(Some(batch())))
    }
}

impl BenchmarkInit for FakeProducer {
    fn setup(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn wait_until_uses_ipc(
        &mut self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn ensure_uses_ipc(
        &self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }
}

impl ApiLabel for FakeProducer {
    const API_LABEL: &'static str = "fake";
}

impl BenchmarkProducerClient for FakeProducer {}

impl ProducerClient for FakeTcpClient {
    fn produce_batch(
        &mut self,
        _batch_generator: &mut BenchmarkBatchGenerator,
    ) -> impl Future<Output = Result<Option<BatchMetrics>, IggyError>> {
        ready(Err(BATCH_ON_TCP))
    }
}

impl ConsumerClient for FakeTcpClient {
    fn consume_batch(&mut self) -> impl Future<Output = Result<Option<BatchMetrics>, IggyError>> {
        ready(Err(BATCH_ON_TCP))
    }

    fn reset_offsets(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Err(BATCH_ON_TCP))
    }
}

impl BenchmarkInit for FakeTcpClient {
    fn setup(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn wait_until_uses_ipc(
        &mut self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Err(IggyError::CannotEstablishConnection))
    }

    fn ensure_uses_ipc(
        &self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Err(IggyError::CannotEstablishConnection))
    }
}

impl ApiLabel for FakeTcpClient {
    const API_LABEL: &'static str = "fake";
}

impl BenchmarkProducerClient for FakeTcpClient {}

impl BenchmarkConsumerClient for FakeTcpClient {}

impl ProducerClient for FakeFallbackClient {
    fn produce_batch(
        &mut self,
        _batch_generator: &mut BenchmarkBatchGenerator,
    ) -> impl Future<Output = Result<Option<BatchMetrics>, IggyError>> {
        self.batches.fetch_add(1, Ordering::Relaxed);
        ready(Ok(Some(batch())))
    }
}

impl ConsumerClient for FakeFallbackClient {
    fn consume_batch(&mut self) -> impl Future<Output = Result<Option<BatchMetrics>, IggyError>> {
        self.batches.fetch_add(1, Ordering::Relaxed);
        ready(Ok(Some(batch())))
    }

    fn reset_offsets(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }
}

impl BenchmarkInit for FakeFallbackClient {
    fn setup(&mut self) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn wait_until_uses_ipc(
        &mut self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        ready(Ok(()))
    }

    fn ensure_uses_ipc(
        &self,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> impl Future<Output = Result<(), IggyError>> {
        if self.batches.load(Ordering::Relaxed) < FALLBACK_BATCH {
            return ready(Ok(()));
        }
        ready(Err(IggyError::CannotEstablishConnection))
    }
}

impl ApiLabel for FakeFallbackClient {
    const API_LABEL: &'static str = "fake";
}

impl BenchmarkProducerClient for FakeFallbackClient {}

impl BenchmarkConsumerClient for FakeFallbackClient {}

const fn batch() -> BatchMetrics {
    BatchMetrics {
        messages: 1,
        user_data_bytes: BATCH_BYTES,
        total_bytes: BATCH_BYTES,
        latency: Duration::ZERO,
    }
}
