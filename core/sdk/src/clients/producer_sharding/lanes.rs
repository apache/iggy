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

use super::{ShardMessage, ShardMessageWithPermit};
use crate::clients::producer::{ProducerCoreBackend, SendTarget};
use crate::clients::producer_error_callback::ErrorCtx;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use iggy_common::{Identifier, IggyError, Partitioning, with_binary_lineage};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tracing::error;

/// The writes of one worker. The batches of one partition go one at a time, in the order the
/// worker routed them, and the batches of different partitions go independently, so a partition
/// that answers late holds up only its own batches.
pub(super) struct PartitionLanes<C> {
    core: Arc<C>,
    slots: Arc<Semaphore>,
    err_sender: flume::Sender<ErrorCtx>,
    merge_bytes_max: u64,
    waiting: VecDeque<Waiting>,
    busy: HashSet<u32>,
    alone_in_flight: bool,
    writes: FuturesUnordered<BoxFuture<'static, Lane>>,
}

/// What a finished write frees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lane {
    Partition(u32),
    /// A write of a [`SendTarget::Unknown`] batch, which runs with no other write.
    Alone,
}

struct Waiting {
    batch: ShardMessageWithPermit,
    target: SendTarget,
}

enum Pick {
    Idle(u32),
    Busy,
    Retargeted,
}

impl<C: ProducerCoreBackend> PartitionLanes<C> {
    /// `merge_bytes_max` bounds a write that merges waiting batches of one partition, and `0`
    /// merges none.
    pub(super) fn new(
        core: Arc<C>,
        slots: Arc<Semaphore>,
        err_sender: flume::Sender<ErrorCtx>,
        merge_bytes_max: u64,
    ) -> Self {
        Self {
            core,
            slots,
            err_sender,
            merge_bytes_max,
            waiting: VecDeque::new(),
            busy: HashSet::new(),
            alone_in_flight: false,
            writes: FuturesUnordered::new(),
        }
    }

    pub(super) fn waiting(&self) -> usize {
        self.waiting.len()
    }

    pub(super) fn writing(&self) -> bool {
        !self.writes.is_empty()
    }

    /// Asks the backend where each batch goes, then starts every write that may start.
    pub(super) async fn route(&mut self, batches: Vec<ShardMessageWithPermit>) {
        for batch in batches {
            let target = target_of(&*self.core, &batch).await;
            self.waiting.push_back(Waiting { batch, target });
        }
        self.start_ready().await;
    }

    /// The next write to finish, or `None` when none is in flight.
    pub(super) async fn next_written(&mut self) -> Option<Lane> {
        self.writes.next().await
    }

    /// Frees the lane of a finished write and starts the writes that waited for it.
    pub(super) async fn written(&mut self, lane: Lane) {
        match lane {
            Lane::Partition(partition_id) => {
                let _: bool = self.busy.remove(&partition_id);
            }
            Lane::Alone => self.alone_in_flight = false,
        }
        self.start_ready().await;
    }

    /// Writes everything routed so far, and retries none of it once it fails.
    pub(super) async fn finish(&mut self) {
        self.core.end_write_retries();
        self.start_ready().await;
        while let Some(lane) = self.writes.next().await {
            self.written(lane).await;
        }
    }

    async fn start_ready(&mut self) {
        // Partitions with an earlier batch still waiting, which a later batch must not pass.
        let mut held = HashSet::new();
        let mut picks_busy = false;
        let mut index = 0;
        while index < self.waiting.len() && !self.alone_in_flight {
            match self.waiting[index].target {
                SendTarget::Partition(partition_id) => {
                    if self.busy.contains(&partition_id) || held.contains(&partition_id) {
                        let _: bool = held.insert(partition_id);
                        index += 1;
                    } else if let Some(batch) = self.take_lane(index, partition_id) {
                        self.start(batch, Some(partition_id));
                    }
                }
                SendTarget::Picked(candidate) => {
                    let pick = if picks_busy {
                        Pick::Busy
                    } else {
                        self.pick_idle(index, candidate, &held).await
                    };
                    match pick {
                        Pick::Idle(partition_id) => {
                            if let Some(waiting) = self.waiting.remove(index) {
                                self.start(waiting.batch, Some(partition_id));
                            }
                        }
                        Pick::Busy => {
                            picks_busy = true;
                            index += 1;
                        }
                        Pick::Retargeted => {}
                    }
                }
                SendTarget::Unknown => {
                    if index == 0
                        && self.writes.is_empty()
                        && let Some(waiting) = self.waiting.pop_front()
                    {
                        self.start(waiting.batch, None);
                    }
                    return;
                }
            }
        }
    }

    /// Asks the backend again while its pick has a write in flight. Every pick of a balanced
    /// destination moves on to the next partition, so one more pick than there are partitions
    /// in use finds an idle one if there is any.
    async fn pick_idle(&mut self, index: usize, candidate: u32, held: &HashSet<u32>) -> Pick {
        let mut pick = candidate;
        let mut asks = self.busy.len() + held.len();
        loop {
            if !self.busy.contains(&pick) && !held.contains(&pick) {
                return Pick::Idle(pick);
            }
            if asks == 0 {
                break;
            }
            asks -= 1;
            match target_of(&*self.core, &self.waiting[index].batch).await {
                SendTarget::Picked(next) => pick = next,
                other @ (SendTarget::Unknown | SendTarget::Partition(_)) => {
                    self.waiting[index].target = other;
                    return Pick::Retargeted;
                }
            }
        }
        self.waiting[index].target = SendTarget::Picked(pick);
        Pick::Busy
    }

    /// Removes the batch at `index` and merges into it the batches of its partition that wait
    /// right behind it in that partition's order.
    fn take_lane(&mut self, index: usize, partition_id: u32) -> Option<ShardMessageWithPermit> {
        let mut first = self.waiting.remove(index)?.batch;
        let mut next = index;
        while next < self.waiting.len() {
            let waiting = &self.waiting[next];
            match waiting.target {
                SendTarget::Partition(other) if other == partition_id => {
                    if !first.merges_with(&waiting.batch, self.merge_bytes_max) {
                        break;
                    }
                    if let Some(behind) = self.waiting.remove(next) {
                        first.merge(behind.batch);
                    }
                }
                SendTarget::Partition(_) | SendTarget::Picked(_) => next += 1,
                SendTarget::Unknown => break,
            }
        }
        Some(first)
    }

    fn start(&mut self, batch: ShardMessageWithPermit, partition_id: Option<u32>) {
        let lane = if let Some(partition_id) = partition_id {
            let _: bool = self.busy.insert(partition_id);
            Lane::Partition(partition_id)
        } else {
            self.alone_in_flight = true;
            Lane::Alone
        };
        let core = self.core.clone();
        let slots = self.slots.clone();
        let err_sender = self.err_sender.clone();
        self.writes.push(Box::pin(async move {
            // The semaphore is never closed, so the wait ends with a permit.
            let _slot = slots.acquire_owned().await.ok();
            write(&*core, batch, partition_id, &err_sender).await;
            lane
        }));
    }
}

async fn target_of<C: ProducerCoreBackend>(core: &C, batch: &ShardMessageWithPermit) -> SendTarget {
    with_binary_lineage(
        batch.lineage,
        core.target_partition(
            &batch.inner.stream,
            &batch.inner.topic,
            &batch.inner.messages,
            batch.inner.partitioning.clone(),
        ),
    )
    .await
}

/// Writes one batch and reports a failure to the error callback. The byte-budget permits of the
/// batch stay charged until the write returns.
async fn write<C: ProducerCoreBackend>(
    core: &C,
    batch: ShardMessageWithPermit,
    partition_id: Option<u32>,
    err_sender: &flume::Sender<ErrorCtx>,
) {
    let ShardMessage {
        stream,
        topic,
        messages,
        partitioning,
    } = batch.inner;
    let result = match partition_id {
        Some(partition_id) => {
            with_binary_lineage(
                batch.lineage,
                core.send_to_partition(
                    &stream,
                    &topic,
                    messages,
                    partitioning.clone(),
                    partition_id,
                ),
            )
            .await
        }
        None => {
            with_binary_lineage(
                batch.lineage,
                core.send_internal(&stream, &topic, messages, partitioning.clone()),
            )
            .await
        }
    };
    if let Err(error) = result {
        report_failure(error, stream, topic, partitioning, err_sender).await;
    }
}

async fn report_failure(
    error: IggyError,
    stream: Arc<Identifier>,
    topic: Arc<Identifier>,
    partitioning: Option<Arc<Partitioning>>,
    err_sender: &flume::Sender<ErrorCtx>,
) {
    if let IggyError::ProducerSendFailed {
        failed,
        committed,
        cause,
        stream_name,
        topic_name,
        ..
    } = &error
    {
        let ctx = ErrorCtx {
            cause: cause.to_owned(),
            stream,
            stream_name: stream_name.to_string(),
            topic,
            topic_name: topic_name.to_string(),
            partitioning,
            messages: failed.clone(),
            committed: committed.clone(),
        };
        // A send fails only when the error task is gone, and then no callback is left to
        // report to.
        let _: Option<()> = err_sender.send_async(ctx).await.ok();
    } else {
        error!("Background send failed. {error}");
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::super::{Shard, ShardMessage, ShardMessageWithPermit};
    use crate::clients::producer::{ProducerCoreBackend, SendTarget, no_confirmations};
    use crate::clients::producer_config::BackgroundConfig;
    use bytes::Bytes;
    use iggy_common::{
        Identifier, IggyByteSize, IggyDuration, IggyError, IggyMessage, Partitioning,
        PartitioningKind, SendMessagesResponse,
    };
    use std::collections::HashMap;
    use std::future::ready;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::{Semaphore, broadcast};
    use tokio::time::{sleep, timeout};

    /// Partition ids name fixed targets, a messages key names no partition, and no partitioning
    /// picks round-robin over `partitions`. A write to a gated partition waits for a permit.
    #[derive(Debug)]
    struct GatedBackend {
        partitions: u32,
        cursor: AtomicU32,
        gates: HashMap<u32, Arc<Semaphore>>,
        events: Mutex<Vec<String>>,
    }

    impl GatedBackend {
        fn new(partitions: u32, gated: &[u32]) -> Self {
            Self {
                partitions,
                cursor: AtomicU32::new(0),
                gates: gated
                    .iter()
                    .map(|partition_id| (*partition_id, Arc::new(Semaphore::new(0))))
                    .collect(),
                events: Mutex::new(Vec::new()),
            }
        }

        fn release(&self, partition_id: u32) {
            self.gates[&partition_id].add_permits(1);
        }

        fn events(&self) -> Vec<String> {
            self.events.lock().unwrap().clone()
        }

        fn record(&self, event: &str, lane: &str, messages: &[IggyMessage]) {
            let payloads: String = messages
                .iter()
                .map(|message| String::from_utf8_lossy(&message.payload).into_owned())
                .collect();
            self.events
                .lock()
                .unwrap()
                .push(format!("{event} {lane} {payloads}"));
        }
    }

    impl ProducerCoreBackend for GatedBackend {
        async fn send_internal(
            &self,
            _stream: &Identifier,
            _topic: &Identifier,
            msgs: Vec<IggyMessage>,
            _partitioning: Option<Arc<Partitioning>>,
        ) -> Result<SendMessagesResponse, IggyError> {
            self.record("start", "alone", &msgs);
            sleep(Duration::from_millis(20)).await;
            self.record("end", "alone", &msgs);
            Ok(no_confirmations())
        }

        fn target_partition(
            &self,
            _stream: &Identifier,
            _topic: &Identifier,
            _msgs: &[IggyMessage],
            partitioning: Option<Arc<Partitioning>>,
        ) -> impl Future<Output = SendTarget> + Send {
            let target = match partitioning.as_deref() {
                Some(partitioning) if partitioning.kind == PartitioningKind::PartitionId => {
                    let bytes = partitioning.value[..4].try_into().unwrap();
                    SendTarget::Partition(u32::from_le_bytes(bytes))
                }
                Some(_) => SendTarget::Unknown,
                None => {
                    SendTarget::Picked(self.cursor.fetch_add(1, Ordering::SeqCst) % self.partitions)
                }
            };
            ready(target)
        }

        async fn send_to_partition(
            &self,
            _stream: &Identifier,
            _topic: &Identifier,
            msgs: Vec<IggyMessage>,
            _partitioning: Option<Arc<Partitioning>>,
            partition_id: u32,
        ) -> Result<SendMessagesResponse, IggyError> {
            let lane = format!("p{partition_id}");
            self.record("start", &lane, &msgs);
            if let Some(gate) = self.gates.get(&partition_id) {
                gate.acquire().await.unwrap().forget();
            }
            self.record("end", &lane, &msgs);
            Ok(no_confirmations())
        }
    }

    /// A worker that routes every send on its own, with lane merges up to `merge_bytes`.
    fn worker(backend: &Arc<GatedBackend>, merge_bytes: usize) -> (Shard, broadcast::Sender<()>) {
        let config = BackgroundConfig::builder()
            .batch_length(1)
            .batch_size(merge_bytes)
            .linger_time(IggyDuration::new_from_secs(60))
            .max_buffer_size(IggyByteSize::from(0))
            .max_in_flight(0)
            .build();
        let (stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(
            backend.clone(),
            Arc::new(config),
            Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
            flume::unbounded().0,
            stop_rx,
        );
        (shard, stop_tx)
    }

    async fn send(shard: &Shard, payload: &'static str, partitioning: Option<Partitioning>) {
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(payload.as_bytes()))
            .build()
            .unwrap();
        let batch = ShardMessage {
            stream: Arc::new(Identifier::numeric(1).unwrap()),
            topic: Arc::new(Identifier::numeric(1).unwrap()),
            messages: vec![message],
            partitioning: partitioning.map(Arc::new),
        };
        shard
            .send(ShardMessageWithPermit::new(batch, None))
            .await
            .unwrap();
    }

    async fn wait_for(backend: &GatedBackend, event: &str) {
        timeout(Duration::from_secs(2), async {
            while !backend.events().iter().any(|seen| seen == event) {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no `{event}` in {:?}", backend.events()));
    }

    #[tokio::test]
    async fn given_an_unanswered_partition_when_another_partition_has_a_batch_should_write_it() {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(&shard, "b", Some(Partitioning::partition_id(1))).await;
        wait_for(&backend, "end p1 b").await;

        assert_eq!(backend.events(), ["start p0 a", "start p1 b", "end p1 b"]);
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
    }

    #[tokio::test]
    async fn given_an_unanswered_partition_when_more_batches_wait_for_it_should_write_them_in_order()
     {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        for payload in ["a", "b", "c"] {
            send(&shard, payload, Some(Partitioning::partition_id(0))).await;
        }
        wait_for(&backend, "start p0 a").await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(backend.events(), ["start p0 a"]);
        for _ in 0..3 {
            backend.release(0);
        }
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();

        assert_eq!(
            backend.events(),
            [
                "start p0 a",
                "end p0 a",
                "start p0 b",
                "end p0 b",
                "start p0 c",
                "end p0 c"
            ]
        );
    }

    #[tokio::test]
    async fn given_batches_waiting_for_a_partition_when_its_write_returns_should_merge_them() {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 1024 * 1024);

        for payload in ["a", "b", "c"] {
            send(&shard, payload, Some(Partitioning::partition_id(0))).await;
        }
        wait_for(&backend, "start p0 a").await;
        backend.release(0);
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();

        assert_eq!(
            backend.events(),
            ["start p0 a", "end p0 a", "start p0 bc", "end p0 bc"]
        );
    }

    #[tokio::test]
    async fn given_a_picked_partition_with_a_write_in_flight_when_a_batch_has_no_partition_should_pick_another()
     {
        let backend = Arc::new(GatedBackend::new(3, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        for payload in ["a", "b", "c", "d"] {
            send(&shard, payload, None).await;
            sleep(Duration::from_millis(10)).await;
        }
        wait_for(&backend, "end p1 d").await;

        let events = backend.events();
        assert_eq!(
            events.iter().filter(|event| event.contains("p0")).count(),
            1,
            "{events:?}"
        );
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
    }

    #[tokio::test]
    async fn given_a_batch_without_a_known_partition_when_writes_are_in_flight_should_write_it_alone()
     {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(
            &shard,
            "u",
            Some(Partitioning::messages_key_str("key").unwrap()),
        )
        .await;
        send(&shard, "b", Some(Partitioning::partition_id(1))).await;
        wait_for(&backend, "start p0 a").await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(backend.events(), ["start p0 a"]);
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();

        assert_eq!(
            backend.events(),
            [
                "start p0 a",
                "end p0 a",
                "start alone u",
                "end alone u",
                "start p1 b",
                "end p1 b"
            ]
        );
    }
}
