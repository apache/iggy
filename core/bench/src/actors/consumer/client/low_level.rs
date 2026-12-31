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
use std::time::Duration;

use bench_report::actor_kind::ActorKind;
use bench_report::options::BenchmarkOffsets;
use iggy::prelude::*;
use rand::{RngExt, SeedableRng};
use rand_xoshiro::Xoshiro256PlusPlus;
use tokio::time::{Instant, timeout};
use tracing::error;

use crate::actors::consumer::client::BenchmarkConsumerClient;
use crate::actors::consumer::client::interface::{BenchmarkConsumerConfig, ConsumerClient};
use crate::actors::{ApiLabel, BatchMetrics, BenchmarkInit};
use crate::benchmarks::common::create_consumer;
use crate::utils::ClientFactory;
use crate::utils::ipc_link::IpcMonitor;
use crate::utils::readiness::is_probe;
use crate::utils::{batch_total_size_bytes, batch_user_size_bytes};

const PARTITION_ID: u32 = 0;

pub struct LowLevelConsumerClient {
    client_factory: Arc<dyn ClientFactory>,
    config: BenchmarkConsumerConfig,
    client: Option<IggyClient>,
    /// Set by the wait in a run with the shared memory link.
    ipc: Option<IpcMonitor>,
    consumer: Option<Consumer>,
    stream_id: Identifier,
    topic_id: Identifier,
    /// Where the next poll of a standalone consumer starts.
    polling_strategy: PollingStrategy,
    offsets: Option<PreloadedOffsets>,
    commit: CommitPolicy,
    /// A group member owns no fixed partition, so only a reader follows its assignment.
    reader: Option<PartitionReader>,
}

impl LowLevelConsumerClient {
    pub fn new(
        client_factory: Arc<dyn ClientFactory>,
        config: BenchmarkConsumerConfig,
        offsets: Option<BenchmarkOffsets>,
    ) -> Self {
        Self {
            offsets: offsets.map(|options| PreloadedOffsets::new(options, config.consumer_id)),
            client_factory,
            config,
            client: None,
            ipc: None,
            consumer: None,
            stream_id: Identifier::default(),
            topic_id: Identifier::default(),
            polling_strategy: PollingStrategy::next(),
            commit: CommitPolicy::OnRead,
            reader: None,
        }
    }

    fn rewind(&mut self) -> PollingStrategy {
        self.offsets
            .as_mut()
            .map_or_else(|| PollingStrategy::offset(0), PreloadedOffsets::rewind)
    }

    fn advance(&mut self, mut next: PollingStrategy) {
        if let Some(offsets) = &mut self.offsets {
            // Keep the SDK continuation's history fence when changing its offset.
            next.value = offsets.poll_offset(next.value);
        }
        self.polling_strategy = next;
    }

    #[expect(
        clippy::unwrap_used,
        reason = "a poll returns at most `messages_per_batch` messages, which is a `u32`"
    )]
    async fn record_batch(
        &mut self,
        mut polled: PolledMessages,
        before_poll: Instant,
    ) -> Result<Option<BatchMetrics>, IggyError> {
        if polled.messages.is_empty() {
            if self.offsets.is_some() && before_poll >= self.config.warmup.end() {
                error!(
                    stream = %self.config.stream_id,
                    offset = self.polling_strategy.value,
                    "The measured poll returned no messages. Check the preloaded range and --max-wait"
                );
                return Err(IggyError::InvalidOffset(self.polling_strategy.value));
            }
            return Ok(None);
        }
        let probes = polled
            .messages
            .iter()
            .take_while(|message| is_probe(message))
            .count();
        if probes > 0 {
            // Reading again right after the probes keeps every later read
            // on the boundaries of the producers' batches.
            polled.messages.truncate(probes);
            let after_probes = polled.continuation();
            if let Some(offsets) = &mut self.offsets {
                let last = if offsets.random.is_some() {
                    offsets.last
                } else {
                    polled.current_offset
                };
                if after_probes.value > last {
                    error!(stream = %self.config.stream_id, "The preloaded range contains only readiness probes");
                    return Err(IggyError::InvalidOffset(after_probes.value));
                }
                offsets.first = after_probes.value;
            }
            match self.reader.as_mut() {
                Some(reader) => reader.seek(polled.partition_id, after_probes).await?,
                None => self.advance(after_probes),
            }
            return Ok(None);
        }
        let messages_count = polled.messages.len() as u64;
        let latency = if self.config.origin_timestamp_latency_calculation {
            let now = IggyTimestamp::now().as_micros();
            Duration::from_micros(now - polled.messages[0].header.origin_timestamp)
        } else {
            before_poll.elapsed()
        };

        let user_bytes = batch_user_size_bytes(&polled);
        let total_bytes = batch_total_size_bytes(&polled);

        if self.reader.is_none() && self.polling_strategy.kind == PollingKind::Offset {
            self.advance(polled.continuation());
        }

        Ok(Some(BatchMetrics {
            messages: messages_count.try_into().unwrap(),
            user_data_bytes: user_bytes,
            total_bytes,
            latency,
        }))
    }
}

struct PreloadedOffsets {
    start: u64,
    first: u64,
    last: u64,
    random: Option<(u64, Xoshiro256PlusPlus)>,
}

impl PreloadedOffsets {
    fn new(options: BenchmarkOffsets, consumer_id: u32) -> Self {
        let (start, random) = match options {
            BenchmarkOffsets::Sequential { start_offset } => (start_offset, None),
            BenchmarkOffsets::Random { start_offset, seed } => {
                let actor_seed = seed.wrapping_add(u64::from(consumer_id.saturating_sub(1)));
                (
                    start_offset,
                    Some((actor_seed, Xoshiro256PlusPlus::seed_from_u64(actor_seed))),
                )
            }
        };
        Self {
            start,
            first: start,
            last: start,
            random,
        }
    }

    fn set_random_range(&mut self, polled: &PolledMessages) -> Result<(), IggyError> {
        let Some(first) = polled.messages.first() else {
            error!("The preloaded partition is empty");
            return Err(IggyError::InvalidOffset(self.start));
        };
        let start = self.start.max(first.header.offset);
        let last = polled.current_offset;
        if start > last {
            error!(
                start,
                last, "The preloaded range starts beyond the last committed offset"
            );
            return Err(IggyError::InvalidOffset(self.start));
        }
        self.start = start;
        self.last = last;
        Ok(())
    }

    fn rewind(&mut self) -> PollingStrategy {
        self.first = self.start;
        if let Some((seed, rng)) = &mut self.random {
            *rng = Xoshiro256PlusPlus::seed_from_u64(*seed);
        }
        PollingStrategy::offset(self.poll_offset(self.first))
    }

    fn poll_offset(&mut self, continuation: u64) -> u64 {
        self.random.as_mut().map_or(continuation, |(_, rng)| {
            rng.random_range(self.first..=self.last)
        })
    }
}

impl ConsumerClient for LowLevelConsumerClient {
    #[expect(
        clippy::expect_used,
        reason = "`setup` sets the client and the consumer before the first poll"
    )]
    async fn consume_batch(&mut self) -> Result<Option<BatchMetrics>, IggyError> {
        let before_poll = Instant::now();
        let polled = if let Some(reader) = self.reader.as_mut() {
            // `next()` has no time limit, so a member whose partitions are drained would hold up
            // the end of the run, which waits for every actor.
            let poll_timeout = self.config.poll_options.request_timeout().get_duration();
            match timeout(poll_timeout, reader.next()).await {
                Ok(polled) => polled.map_err(IggyError::from),
                Err(_) => return Ok(None),
            }
        } else {
            let client = self.client.as_ref().expect("client not initialized");
            let consumer = self.consumer.as_ref().expect("consumer not initialized");
            let options = PollOptions {
                count: self.config.messages_per_batch.get(),
                commit: self.commit,
                ..self.config.poll_options
            };
            client
                .poll_messages(
                    &self.stream_id,
                    &self.topic_id,
                    PARTITION_ID,
                    consumer,
                    &self.polling_strategy,
                    options,
                )
                .await
        };

        let polled = match polled {
            Ok(polled) => polled,
            Err(IggyError::TopicIdNotFound(_, _)) if self.offsets.is_none() => return Ok(None),
            Err(IggyError::TransientNotAccepted) => return Ok(None),
            Err(error) => return Err(error),
        };
        self.record_batch(polled, before_poll).await
    }

    async fn reset_offsets(&mut self) -> Result<(), IggyError> {
        self.polling_strategy = self.rewind();
        if let Some(reader) = self.reader.as_mut() {
            // A partition assigned after this starts at the start of the reader instead.
            for partition in reader.partitions() {
                reader.seek(partition, PollingStrategy::offset(0)).await?;
            }
        }
        Ok(())
    }
}

impl BenchmarkInit for LowLevelConsumerClient {
    #[expect(
        clippy::panic,
        reason = "the benchmarks build consumers that poll by `Offset` or `Next` only"
    )]
    async fn setup(&mut self) -> Result<(), IggyError> {
        let topic_id_str = "topic-1";

        let client = self.client_factory.create_authenticated_client().await?;

        let stream_id: Identifier = self.config.stream_id.as_str().try_into()?;
        let topic_id = topic_id_str.try_into()?;

        let consumer = create_consumer(
            &client,
            self.config.consumer_group_id.as_ref(),
            &stream_id,
            &topic_id,
            self.config.consumer_id,
        )
        .await?;
        if let Some(offsets) = &mut self.offsets
            && offsets.random.is_some()
        {
            // Offset gaps after recovery make the message count an unreliable lower bound.
            let first = client
                .poll_messages(
                    &stream_id,
                    &topic_id,
                    PARTITION_ID,
                    &consumer,
                    &PollingStrategy::first(),
                    PollOptions {
                        count: 1,
                        ..PollOptions::default()
                    },
                )
                .await?;
            offsets.set_random_range(&first)?;
        }
        let (polling_strategy, commit) = match self.config.polling_kind {
            PollingKind::Offset => (self.rewind(), CommitPolicy::Manual),
            PollingKind::Next => (PollingStrategy::next(), CommitPolicy::OnRead),
            PollingKind::Timestamp | PollingKind::First | PollingKind::Last => {
                panic!("Unsupported polling kind: {:?}", self.config.polling_kind)
            }
        };
        if self.config.consumer_group_id.is_some() {
            // A reader asks for one count, so a range of batch sizes reads up to the largest.
            let options = PollOptions {
                count: self.config.messages_per_batch.max(),
                commit,
                ..self.config.poll_options
            };
            // Request the reader's minimum prefetch budget. Its 32-batch floor lets primary
            // groups wait independently; timed `next()` calls can consume queued replies.
            self.reader = Some(
                client
                    .reader(&stream_id, &topic_id, &consumer)
                    .start(polling_strategy)
                    .options(options)
                    .prefetch_messages(options.count)
                    .prefetch_bytes(options.max_bytes)
                    .build()
                    .await?,
            );
        }

        self.client = Some(client);
        self.consumer = Some(consumer);

        self.stream_id = stream_id;
        self.topic_id = topic_id;
        self.polling_strategy = polling_strategy;
        self.commit = commit;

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

impl ApiLabel for LowLevelConsumerClient {
    const API_LABEL: &'static str = "low-level";
}

impl BenchmarkConsumerClient for LowLevelConsumerClient {}

#[cfg(test)]
mod tests {
    use super::{
        BenchmarkConsumerConfig, ConsumerClient, LowLevelConsumerClient, PARTITION_ID,
        PreloadedOffsets,
    };
    use crate::utils::client_factory::TcpClientFactory;
    use crate::utils::readiness::probe;
    use crate::utils::warmup::BenchmarkWarmup;
    use bench_report::numeric_parameter::BenchmarkNumericParameter;
    use bench_report::options::BenchmarkOffsets;
    use bytes::Bytes;
    use iggy::prelude::{
        ClientWrapper, CommitPolicy, Consumer, Identifier, IggyClient, IggyDuration, IggyError,
        IggyMessage, PartitionContext, PollOptions, PolledMessages, PollingKind, PollingStrategy,
        TcpClient, TcpClientConfig,
    };
    use std::sync::Arc;
    use tokio::time::Instant;

    const CONSUMER_ID: u32 = 1;
    const WARMUP_OFFSET: u64 = 12;
    const WARMUP_HISTORY: PartitionContext = PartitionContext {
        incarnation: 1,
        owner_generation: 0,
        metadata_op: 1,
    };

    fn standalone(kind: PollingKind, offsets: Option<BenchmarkOffsets>) -> LowLevelConsumerClient {
        LowLevelConsumerClient::new(
            Arc::new(TcpClientFactory::default()),
            BenchmarkConsumerConfig {
                consumer_id: CONSUMER_ID,
                consumer_group_id: None,
                stream_id: "bench-stream-1".to_owned(),
                messages_per_batch: BenchmarkNumericParameter::Value(1),
                warmup: BenchmarkWarmup::start(IggyDuration::default()),
                polling_kind: kind,
                poll_options: PollOptions::default(),
                origin_timestamp_latency_calculation: false,
                pretty: false,
            },
            offsets,
        )
    }

    #[tokio::test]
    async fn sequential_offsets_follow_the_continuation_and_rewind_after_warmup() {
        let offsets = BenchmarkOffsets::Sequential {
            start_offset: WARMUP_OFFSET,
        };
        let mut consumer = standalone(PollingKind::Offset, Some(offsets));
        assert_eq!(consumer.rewind().value, WARMUP_OFFSET);
        let next =
            PollingStrategy::continuation(PARTITION_ID, PollingKind::Offset, 17, WARMUP_HISTORY);
        consumer.advance(next);
        assert_eq!(consumer.polling_strategy, next);
        consumer.reset_offsets().await.unwrap();
        assert_eq!(
            consumer.polling_strategy,
            PollingStrategy::offset(WARMUP_OFFSET)
        );
        let empty = consumer
            .record_batch(PolledMessages::empty(), Instant::now())
            .await;
        drop(consumer);
        assert!(matches!(
            empty,
            Err(IggyError::InvalidOffset(WARMUP_OFFSET))
        ));
    }

    #[tokio::test]
    async fn random_offsets_replay_the_same_retained_range_after_warmup() {
        let offsets = BenchmarkOffsets::Random {
            start_offset: 1,
            seed: 42,
        };
        let mut consumer = standalone(PollingKind::Offset, Some(offsets));
        let mut first = IggyMessage::builder()
            .payload(Bytes::from_static(b"data"))
            .build()
            .unwrap();
        first.header.offset = 6;
        let retained = PolledMessages::new(WARMUP_HISTORY, PARTITION_ID, 8, 1, vec![first]);
        consumer
            .offsets
            .as_mut()
            .unwrap()
            .set_random_range(&retained)
            .unwrap();
        let draws = |client: &mut LowLevelConsumerClient| {
            std::array::from_fn::<_, 64, _>(|_| {
                let offset = client.polling_strategy.value;
                let next = PollingStrategy::continuation(
                    PARTITION_ID,
                    PollingKind::Offset,
                    offset + 1,
                    WARMUP_HISTORY,
                );
                client.advance(next);
                assert_eq!(client.polling_strategy.context(), Some(WARMUP_HISTORY));
                offset
            })
        };
        consumer.polling_strategy = consumer.rewind();
        let warmup = draws(&mut consumer);
        assert_eq!(
            &warmup[..8],
            &[8, 6, 8, 8, 8, 7, 6, 7],
            "seed 42 must identify one workload"
        );
        assert!(warmup.iter().all(|offset| (6..=8).contains(offset)));
        assert!(warmup.contains(&6) && warmup.contains(&8));
        consumer.reset_offsets().await.unwrap();
        let measured = draws(&mut consumer);
        drop(consumer);
        assert_eq!(measured, warmup);
    }

    #[tokio::test]
    async fn random_offsets_reject_empty_ranges_and_stop_sampling_the_probe() {
        let options = BenchmarkOffsets::Random {
            start_offset: 0,
            seed: 42,
        };
        let mut consumer = standalone(PollingKind::Offset, Some(options));
        let offsets = consumer.offsets.as_mut().unwrap();
        assert!(offsets.set_random_range(&PolledMessages::empty()).is_err());
        let probe_batch = |last| {
            PolledMessages::new(
                WARMUP_HISTORY,
                PARTITION_ID,
                last,
                1,
                vec![probe().unwrap()],
            )
        };
        offsets.set_random_range(&probe_batch(0)).unwrap();
        assert!(matches!(
            consumer.record_batch(probe_batch(0), Instant::now()).await,
            Err(IggyError::InvalidOffset(1))
        ));
        consumer
            .offsets
            .as_mut()
            .unwrap()
            .set_random_range(&probe_batch(1))
            .unwrap();
        assert!(
            consumer
                .record_batch(probe_batch(1), Instant::now())
                .await
                .unwrap()
                .is_none()
        );
        for _ in 0..16 {
            assert_eq!(consumer.polling_strategy.value, 1);
            consumer.advance(PollingStrategy::offset(2));
        }
        drop(consumer);
        let past_end = BenchmarkOffsets::Random {
            start_offset: 2,
            seed: 42,
        };
        assert!(
            PreloadedOffsets::new(past_end, CONSUMER_ID)
                .set_random_range(&probe_batch(1))
                .is_err()
        );
    }

    #[tokio::test]
    async fn given_disconnected_standalone_consumer_when_resetting_should_rewind_without_offset_requests()
     {
        for (polling_strategy, commit) in [
            (PollingStrategy::next(), CommitPolicy::OnRead),
            (
                PollingStrategy::continuation(
                    PARTITION_ID,
                    PollingKind::Offset,
                    WARMUP_OFFSET,
                    WARMUP_HISTORY,
                ),
                CommitPolicy::Manual,
            ),
        ] {
            let mut consumer = standalone(polling_strategy.kind, None);
            consumer.client = Some(IggyClient::new(ClientWrapper::Tcp(
                TcpClient::create(Arc::new(TcpClientConfig::default())).unwrap(),
            )));
            consumer.consumer = Some(Consumer::new(Identifier::numeric(CONSUMER_ID).unwrap()));
            consumer.polling_strategy = polling_strategy;
            consumer.commit = commit;

            consumer.reset_offsets().await.unwrap();

            assert_eq!(consumer.polling_strategy, PollingStrategy::offset(0));
            assert_eq!(consumer.commit, commit);
        }
    }
}
