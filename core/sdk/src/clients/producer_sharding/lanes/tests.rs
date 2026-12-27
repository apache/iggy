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

use super::topic::Numbered;
use super::{LOOKUPS_PER_TURN, MAX_REROUTES, hand_back};
use crate::clients::producer::{
    PartitionBatch, PartitionSendError, ProducerCoreBackend, SendTarget, error_with_messages,
    no_confirmations,
};
use crate::clients::producer_config::BackgroundConfig;
use crate::clients::producer_error_callback::ErrorCtx;
use crate::clients::producer_sharding::{
    Destination, MeasuredMessage, QUEUE_CAPACITY, Shard, ShardMessage, ShardMessageWithPermit,
};
use bytes::Bytes;
use iggy_common::{
    Identifier, IggyByteSize, IggyDuration, IggyError, IggyMessage, Partitioning, PartitioningKind,
    SendMessagesConfirmationResponse, SendMessagesResponse,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, broadcast};
use tokio::task::coop::consume_budget;
use tokio::task::yield_now;
use tokio::time::{sleep, timeout};

/// How long a test waits for what must happen, also on a busy host.
const WAIT_MAX: Duration = Duration::from_secs(30);

/// Partition ids name fixed targets, a balanced partitioning names no partition, and no
/// partitioning picks round-robin over `partitions`. A messages key maps its first byte over
/// the keyed count, looks up slowly as `slow` and fails as `refused`. A lookup spends as much of
/// the Tokio task budget as the two locks of the real one. A write to a gated
/// partition of topic 1 waits for a permit. A write to a partition from `existing` on finds it
/// missing, and the next target counts `recount` partitions.
#[derive(Debug)]
struct GatedBackend {
    partitions: u32,
    existing: AtomicU32,
    recount: AtomicU32,
    /// The partitions whose writes fail, and the cause.
    failing: HashMap<u32, IggyError>,
    /// How many messages of a failing write to a partition commit before the failure.
    committed_before_failure: usize,
    /// The payload of the batch that fails without a partition, and the cause.
    failing_alone: Option<(&'static str, IggyError)>,
    cursor: AtomicU32,
    keyed_count: AtomicU32,
    asks: AtomicU32,
    stopping: AtomicBool,
    gates: HashMap<u32, Arc<Semaphore>>,
    lookup_gate: Semaphore,
    retarget_gate: Semaphore,
    events: Mutex<Vec<String>>,
}

impl GatedBackend {
    fn new(partitions: u32, gated: &[u32]) -> Self {
        Self {
            partitions,
            existing: AtomicU32::new(partitions),
            recount: AtomicU32::new(partitions),
            failing: HashMap::new(),
            committed_before_failure: 0,
            failing_alone: None,
            cursor: AtomicU32::new(0),
            keyed_count: AtomicU32::new(partitions),
            asks: AtomicU32::new(0),
            stopping: AtomicBool::new(false),
            gates: gated
                .iter()
                .map(|partition_id| (*partition_id, Arc::new(Semaphore::new(0))))
                .collect(),
            lookup_gate: Semaphore::new(0),
            retarget_gate: Semaphore::new(Semaphore::MAX_PERMITS),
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
        let payloads = payloads(messages);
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
        if let Some((payload, cause)) = &self.failing_alone
            && msgs[0].payload == payload.as_bytes()
        {
            self.record("failed", "alone", &msgs);
            return Err(error_with_messages(send_failed(cause.clone()), msgs));
        }
        self.record("end", "alone", &msgs);
        Ok(no_confirmations())
    }

    async fn target_partition(
        &self,
        _stream: &Identifier,
        _topic: &Identifier,
        _msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendTarget, IggyError> {
        self.asks.fetch_add(1, Ordering::SeqCst);
        for _ in 0..2 {
            consume_budget().await;
        }
        let Some(partitioning) = partitioning.as_deref() else {
            return Ok(SendTarget::Picked {
                partition_id: self.cursor.fetch_add(1, Ordering::SeqCst) % self.partitions,
                partitions_count: self.partitions,
            });
        };
        match partitioning.kind {
            PartitioningKind::PartitionId => {
                let bytes = partitioning.value[..4].try_into().unwrap();
                Ok(SendTarget::Partition(u32::from_le_bytes(bytes)))
            }
            PartitioningKind::MessagesKey => {
                match partitioning.value.as_slice() {
                    b"slow" => self.lookup_gate.acquire().await.unwrap().forget(),
                    b"refused" => {
                        return Err(send_failed(IggyError::InvalidCommand));
                    }
                    _ => {}
                }
                let count = self.keyed_count.load(Ordering::SeqCst);
                Ok(SendTarget::Keyed {
                    partition_id: u32::from(partitioning.value[0]) % count,
                    partitions_count: count,
                })
            }
            PartitioningKind::Balanced => Ok(SendTarget::Unknown),
        }
    }

    async fn retarget_partition(
        &self,
        _stream: &Identifier,
        _topic: &Identifier,
        _msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendTarget, IggyError> {
        self.retarget_gate.acquire().await.unwrap().forget();
        let partitions_count = self.recount.load(Ordering::SeqCst);
        Ok(partitioning.as_deref().map_or(
            SendTarget::Picked {
                partition_id: 0,
                partitions_count,
            },
            |keyed| SendTarget::Keyed {
                partition_id: u32::from(keyed.value[0]) % partitions_count,
                partitions_count,
            },
        ))
    }

    async fn send_to_partition(
        &self,
        _stream: &Identifier,
        topic: &Identifier,
        batch: PartitionBatch,
        _partitioning: Option<Arc<Partitioning>>,
        partition_id: u32,
    ) -> Result<SendMessagesResponse, PartitionSendError> {
        let first_topic = *topic == Identifier::numeric(1).unwrap();
        let lane = if first_topic {
            format!("p{partition_id}")
        } else {
            format!("t{topic}p{partition_id}")
        };
        self.record("start", &lane, batch.messages());
        if first_topic && let Some(gate) = self.gates.get(&partition_id) {
            gate.acquire().await.unwrap().forget();
        }
        if partition_id >= self.existing.load(Ordering::SeqCst) {
            self.record("missing", &lane, batch.messages());
            return Err(PartitionSendError::Missing {
                batch,
                error: send_failed(missing_partition(partition_id)),
            });
        }
        if let Some(cause) = self.failing.get(&partition_id) {
            self.record("failed", &lane, batch.messages());
            let mut messages = batch.into_messages();
            let tail = messages.split_off(self.committed_before_failure.min(messages.len()));
            let mut error = error_with_messages(send_failed(cause.clone()), tail);
            if let IggyError::ProducerSendFailed { committed, .. } = &mut error
                && !messages.is_empty()
            {
                *committed = Arc::new(vec![confirmation(partition_id)]);
            }
            return Err(error.into());
        }
        self.record("end", &lane, batch.messages());
        Ok(no_confirmations())
    }

    fn end_write_retries(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    fn write_retries_ended(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }
}

fn send_failed(cause: IggyError) -> IggyError {
    IggyError::ProducerSendFailed {
        cause: Box::new(cause),
        failed: Arc::new(Vec::new()),
        uncertain: 0,
        committed: Arc::new(Vec::new()),
        stream_name: "stream".into(),
        topic_name: "topic".into(),
    }
}

fn payloads(messages: &[IggyMessage]) -> String {
    messages
        .iter()
        .map(|message| String::from_utf8_lossy(&message.payload))
        .collect()
}

fn confirmation(partition_id: u32) -> SendMessagesConfirmationResponse {
    SendMessagesConfirmationResponse {
        stream_id: 1,
        topic_id: 1,
        partition_id,
        base_offset: 100,
    }
}

fn missing_partition(partition_id: u32) -> IggyError {
    IggyError::PartitionNotFound(
        partition_id as usize,
        Identifier::numeric(1).unwrap(),
        Identifier::numeric(1).unwrap(),
    )
}

/// A worker that routes every send on its own, with lane merges up to `merge_bytes`.
fn worker(backend: &Arc<GatedBackend>, merge_bytes: usize) -> (Shard, broadcast::Sender<()>) {
    let (shard, stop_tx, _) = reporting_worker(backend, merge_bytes);
    (shard, stop_tx)
}

/// A [`worker`] that hands its failed batches to the returned receiver.
fn reporting_worker(
    backend: &Arc<GatedBackend>,
    merge_bytes: usize,
) -> (Shard, broadcast::Sender<()>, flume::Receiver<ErrorCtx>) {
    worker_with_slots(backend, merge_bytes, Semaphore::MAX_PERMITS)
}

/// A [`reporting_worker`] with at most `slots` writes in flight.
fn worker_with_slots(
    backend: &Arc<GatedBackend>,
    merge_bytes: usize,
    slots: usize,
) -> (Shard, broadcast::Sender<()>, flume::Receiver<ErrorCtx>) {
    worker_with_flushes(backend, merge_bytes, slots, 1)
}

/// A [`worker_with_slots`] that routes its sends `flush_length` at a time.
fn worker_with_flushes(
    backend: &Arc<GatedBackend>,
    merge_bytes: usize,
    slots: usize,
    flush_length: usize,
) -> (Shard, broadcast::Sender<()>, flume::Receiver<ErrorCtx>) {
    let config = BackgroundConfig::builder()
        .batch_length(flush_length)
        .batch_size(merge_bytes)
        .linger_time(IggyDuration::new_from_secs(60))
        .max_buffer_size(IggyByteSize::from(0))
        .max_in_flight(0)
        .build();
    let (stop_tx, stop_rx) = broadcast::channel(1);
    let (failures, failed) = flume::unbounded();
    let shard = Shard::new(
        backend.clone(),
        Arc::new(config),
        Arc::new(Semaphore::new(slots)),
        failures,
        stop_rx,
    );
    (shard, stop_tx, failed)
}

async fn send(shard: &Shard, payload: &str, partitioning: Option<Partitioning>) {
    send_to(shard, 1, payload, partitioning).await;
}

async fn send_to(shard: &Shard, topic: u32, payload: &str, partitioning: Option<Partitioning>) {
    let batch = batch(Identifier::numeric(topic).unwrap(), payload, partitioning);
    shard
        .send(ShardMessageWithPermit::new(batch, None))
        .await
        .unwrap();
}

fn batch(topic: Identifier, payload: &str, partitioning: Option<Partitioning>) -> ShardMessage {
    ShardMessage {
        stream: Arc::new(Identifier::numeric(1).unwrap()),
        topic: Arc::new(topic),
        messages: vec![IggyMessage::from(payload)],
        partitioning: partitioning.map(Arc::new),
    }
}

fn key(key: &str) -> Partitioning {
    Partitioning::messages_key_str(key).unwrap()
}

async fn wait_for(backend: &GatedBackend, event: &str) {
    wait_until(backend, event, || {
        backend.events().iter().any(|seen| seen == event)
    })
    .await;
}

/// Waits until the worker asked for the targets of `count` batches. It places them all before it
/// looks at the end of a write.
async fn wait_for_asks(backend: &GatedBackend, count: u32) {
    wait_until(backend, "target lookup", || {
        backend.asks.load(Ordering::SeqCst) == count
    })
    .await;
}

async fn wait_for_stop(backend: &GatedBackend) {
    wait_until(backend, "stop", || backend.stopping.load(Ordering::SeqCst)).await;
}

async fn wait_until(backend: &GatedBackend, what: &str, reached: impl Fn() -> bool + Send + Sync) {
    timeout(WAIT_MAX, async {
        while !reached() {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no `{what}` in {:?}", backend.events()));
}

async fn stop(shard: Shard, stop_tx: &broadcast::Sender<()>) {
    stop_tx.send(()).unwrap();
    shard.handle.await.unwrap();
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
async fn given_an_unanswered_partition_when_more_batches_wait_for_it_should_write_them_in_order() {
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

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "start p0 a").await;
    for payload in ["b", "c"] {
        send(&shard, payload, Some(Partitioning::partition_id(0))).await;
    }
    wait_for_asks(&backend, 3).await;
    backend.release(0);
    backend.release(0);
    stop_tx.send(()).unwrap();
    shard.handle.await.unwrap();

    assert_eq!(
        backend.events(),
        ["start p0 a", "end p0 a", "start p0 bc", "end p0 bc"]
    );
}

// The keys `a` and `c` map to partition 1 of 2, and `b` maps to partition 0.
#[tokio::test]
async fn given_interleaved_keys_of_one_partition_when_its_write_returns_should_merge_them_in_order()
{
    let backend = Arc::new(GatedBackend::new(2, &[1]));
    let (shard, stop_tx) = worker(&backend, 1024 * 1024);

    send(&shard, "0", Some(key("a"))).await;
    wait_for(&backend, "start p1 0").await;
    send(&shard, "1", Some(key("a"))).await;
    send(&shard, "2", Some(key("b"))).await;
    send(&shard, "3", Some(key("c"))).await;
    send(&shard, "4", Some(key("a"))).await;
    wait_for(&backend, "end p0 2").await;
    wait_for_asks(&backend, 5).await;
    for _ in 0..4 {
        backend.release(1);
    }
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        [
            "start p1 0",
            "start p0 2",
            "end p0 2",
            "end p1 0",
            "start p1 134",
            "end p1 134"
        ]
    );
}

#[tokio::test]
async fn given_an_explicit_batch_between_keys_of_its_partition_when_it_frees_should_write_each_in_order()
 {
    let backend = Arc::new(GatedBackend::new(2, &[1]));
    let (shard, stop_tx) = worker(&backend, 1024 * 1024);

    send(&shard, "0", Some(key("a"))).await;
    wait_for(&backend, "start p1 0").await;
    send(&shard, "1", Some(key("a"))).await;
    send(&shard, "2", Some(Partitioning::partition_id(1))).await;
    send(&shard, "3", Some(key("c"))).await;
    wait_for_asks(&backend, 4).await;
    for _ in 0..4 {
        backend.release(1);
    }
    stop(shard, &stop_tx).await;

    let written: Vec<_> = backend
        .events()
        .into_iter()
        .filter(|event| event.starts_with("end"))
        .collect();
    assert_eq!(written, ["end p1 0", "end p1 1", "end p1 2", "end p1 3"]);
}

// The keys `c` and `h` map to partition 4 of 5, and to partitions 1 and 0 of 2.
#[tokio::test]
async fn given_merged_keys_whose_partition_is_gone_when_they_map_apart_should_move_each_to_its_own()
{
    let backend = Arc::new(GatedBackend::new(5, &[4]));
    let (shard, stop_tx) = worker(&backend, 1024 * 1024);

    start_merged(&backend, &shard, 4, &[("1", "c"), ("2", "h"), ("3", "c")]).await;
    backend.existing.store(2, Ordering::SeqCst);
    backend.recount.store(2, Ordering::SeqCst);
    backend.release(4);
    wait_for(&backend, "end p1 13").await;
    wait_for(&backend, "end p0 2").await;
    stop(shard, &stop_tx).await;

    let mut events = backend.events();
    let mut moved = events.split_off(4);
    moved.sort_unstable();
    assert_eq!(
        events,
        ["start p4 0", "end p4 0", "start p4 123", "missing p4 123"]
    );
    assert_eq!(
        moved,
        ["end p0 2", "end p1 13", "start p0 2", "start p1 13"]
    );
}

/// The payloads and keys of three sends to partition 1 of 2.
const MERGED_SENDS: [(&str, &str); 3] = [("1", "a"), ("2", "c"), ("3", "a")];

/// The [`failed_parts`] of [`MERGED_SENDS`] when partition 1 is gone.
fn merged_sends_missing() -> [(String, Partitioning, IggyError, usize); 3] {
    MERGED_SENDS.map(|(payload, name)| (payload.to_owned(), key(name), missing_partition(1), 0))
}

/// Queues `sends`, payloads with their keys, behind a write of `0` to the gated `partition_id`, and
/// returns once they started as one write.
async fn start_merged(
    backend: &GatedBackend,
    shard: &Shard,
    partition_id: u32,
    sends: &[(&str, &str)],
) {
    send(shard, "0", Some(key(sends[0].1))).await;
    wait_for(backend, &format!("start p{partition_id} 0")).await;
    for (payload, name) in sends {
        send(shard, payload, Some(key(name))).await;
    }
    wait_for_asks(backend, u32::try_from(sends.len()).unwrap() + 1).await;
    backend.release(partition_id);
    let merged: String = sends.iter().map(|(payload, _)| *payload).collect();
    wait_for(backend, &format!("start p{partition_id} {merged}")).await;
}

/// The payloads, partitioning, cause and confirmation count of each failure.
fn failed_parts(
    failed: &flume::Receiver<ErrorCtx>,
) -> Vec<(String, Partitioning, IggyError, usize)> {
    failed
        .drain()
        .map(|failure| {
            let partitioning = Arc::unwrap_or_clone(failure.partitioning.unwrap());
            (
                payloads(&failure.messages),
                partitioning,
                *failure.cause,
                failure.committed.len(),
            )
        })
        .collect()
}

#[tokio::test]
async fn given_a_merged_write_of_several_keys_when_it_fails_should_report_each_run_of_one_key() {
    for cause in [
        IggyError::TransientNotAccepted,
        IggyError::OperationUncertain(7),
    ] {
        let mut backend = GatedBackend::new(2, &[1]);
        backend.failing.insert(1, cause.clone());
        let backend = Arc::new(backend);
        let (shard, stop_tx, failed) = reporting_worker(&backend, 1024 * 1024);

        let sends = [("1", "a"), ("2", "c"), ("3", "a"), ("4", "a")];
        start_merged(&backend, &shard, 1, &sends).await;
        assert_eq!(
            failures(&failed),
            [(Bytes::from_static(b"0"), cause.clone())]
        );
        backend.release(1);
        wait_for(&backend, "failed p1 1234").await;
        stop(shard, &stop_tx).await;

        assert_eq!(
            failed_parts(&failed),
            [
                ("1".to_owned(), key("a"), cause.clone(), 0),
                ("2".to_owned(), key("c"), cause.clone(), 0),
                ("34".to_owned(), key("a"), cause, 0),
            ]
        );
    }
}

#[tokio::test]
async fn given_a_merged_write_that_commits_in_part_when_it_fails_should_report_the_confirmations_once()
 {
    let mut backend = GatedBackend::new(2, &[1]);
    backend.failing.insert(1, IggyError::InvalidCommand);
    backend.committed_before_failure = 1;
    let backend = Arc::new(backend);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 1024 * 1024);

    start_merged(&backend, &shard, 1, &MERGED_SENDS).await;
    assert_eq!(
        failed_parts(&failed),
        [(String::new(), key("a"), IggyError::InvalidCommand, 1)]
    );
    backend.release(1);
    stop(shard, &stop_tx).await;

    assert_eq!(
        failed_parts(&failed),
        [
            ("2".to_owned(), key("c"), IggyError::InvalidCommand, 1),
            ("3".to_owned(), key("a"), IggyError::InvalidCommand, 0)
        ]
    );
}

#[test]
fn given_merged_batches_when_only_a_tail_failed_should_hand_it_back_to_the_last_ones() {
    let handed_back = |failed: &str| -> Vec<String> {
        let mut batches: Vec<_> = (0..)
            .zip(["a", "b", "c"])
            .map(|(seq, name)| {
                let mut batch = batch(Identifier::numeric(1).unwrap(), name, Some(key(name)));
                batch.messages.clear();
                Numbered {
                    seq,
                    batch: ShardMessageWithPermit::new(batch, None),
                }
            })
            .collect();
        let messages = failed
            .chars()
            .map(|payload| IggyMessage::from(payload.to_string()))
            .collect();
        hand_back(&mut batches, &[3, 1], messages);
        batches
            .iter()
            .map(|numbered| payloads(&numbered.batch.inner.messages))
            .collect()
    };

    assert_eq!(handed_back("012345"), ["01", "234", "5"]);
    assert_eq!(handed_back("2345"), ["", "234", "5"]);
    assert_eq!(handed_back("45"), ["", "4", "5"]);
    assert_eq!(handed_back(""), ["", "", ""]);
}

#[tokio::test]
async fn given_a_picked_partition_with_a_write_in_flight_when_a_batch_has_no_partition_should_pick_another()
 {
    let backend = Arc::new(GatedBackend::new(3, &[0]));
    let (shard, stop_tx) = worker(&backend, 0);

    for (payload, written) in [
        ("a", "start p0 a"),
        ("b", "end p1 b"),
        ("c", "end p2 c"),
        ("d", "end p1 d"),
    ] {
        send(&shard, payload, None).await;
        wait_for(&backend, written).await;
    }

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
async fn given_a_batch_without_a_known_partition_when_writes_are_in_flight_should_write_it_alone() {
    let backend = Arc::new(GatedBackend::new(2, &[0]));
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    send(&shard, "u", Some(Partitioning::balanced())).await;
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

#[tokio::test]
async fn given_explicit_batches_around_a_balanced_batch_of_one_partition_when_it_frees_should_write_them_in_order()
 {
    let backend = Arc::new(GatedBackend::new(1, &[0]));
    let (shard, stop_tx) = worker(&backend, 1024 * 1024);

    send(&shard, "z", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "start p0 z").await;
    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    send(&shard, "b", None).await;
    send(&shard, "c", Some(Partitioning::partition_id(0))).await;
    wait_for_asks(&backend, 4).await;
    for _ in 0..4 {
        backend.release(0);
    }
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        [
            "start p0 z",
            "end p0 z",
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
async fn given_an_unanswered_partition_of_one_topic_when_that_partition_of_another_topic_has_a_batch_should_write_it()
 {
    let backend = Arc::new(GatedBackend::new(2, &[0]));
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    send_to(&shard, 2, "b", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "end t2p0 b").await;

    assert_eq!(
        backend.events(),
        ["start p0 a", "start t2p0 b", "end t2p0 b"]
    );
    backend.release(0);
    stop(shard, &stop_tx).await;
}

#[tokio::test]
async fn given_a_slow_target_lookup_when_a_write_ends_should_start_the_batch_behind_it() {
    let backend = Arc::new(GatedBackend::new(2, &[0]));
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    send(&shard, "b", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "start p0 a").await;
    send(&shard, "k", Some(key("slow"))).await;
    wait_for_asks(&backend, 3).await;
    backend.release(0);
    wait_for(&backend, "start p0 b").await;

    backend.release(0);
    backend.lookup_gate.add_permits(1);
    stop(shard, &stop_tx).await;
    assert_eq!(backend.events().last().unwrap(), "end p1 k");
}

#[tokio::test]
async fn given_every_partition_busy_when_balanced_batches_wait_should_ask_for_each_target_once() {
    let backend = Arc::new(GatedBackend::new(2, &[0, 1]));
    let (shard, stop_tx) = worker(&backend, 0);

    for payload in ["a", "b", "c", "d"] {
        send(&shard, payload, None).await;
    }
    wait_for(&backend, "start p1 b").await;
    wait_for_asks(&backend, 4).await;
    for _ in 0..4 {
        backend.release(0);
        backend.release(1);
    }
    stop(shard, &stop_tx).await;

    assert_eq!(backend.asks.load(Ordering::SeqCst), 4);
    assert_eq!(
        backend
            .events()
            .iter()
            .filter(|event| event.starts_with("end"))
            .count(),
        4
    );
}

#[tokio::test]
async fn given_a_balanced_batch_without_an_idle_partition_when_a_balanced_batch_of_another_topic_follows_should_write_it()
 {
    let backend = Arc::new(GatedBackend::new(2, &[0, 1]));
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    send(&shard, "b", Some(Partitioning::partition_id(1))).await;
    send(&shard, "x", None).await;
    send_to(&shard, 2, "y", None).await;
    timeout(WAIT_MAX, async {
        while !backend
            .events()
            .iter()
            .any(|event| event.starts_with("end t2") && event.ends_with(" y"))
        {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("y is not written: {:?}", backend.events()));

    assert!(!backend.events().iter().any(|event| event.ends_with(" x")));
    for _ in 0..2 {
        backend.release(0);
        backend.release(1);
    }
    stop(shard, &stop_tx).await;
}

#[tokio::test]
async fn given_a_keyed_write_in_flight_when_the_partition_count_changes_should_keep_the_order_of_the_key()
 {
    let backend = Arc::new(GatedBackend::new(4, &[0]));
    backend.keyed_count.store(2, Ordering::SeqCst);
    let (shard, stop_tx) = worker(&backend, 0);

    // The key `b` maps to partition 0 of 2 and to partition 2 of 4.
    send(&shard, "x", Some(key("b"))).await;
    wait_for(&backend, "start p0 x").await;
    backend.keyed_count.store(4, Ordering::SeqCst);
    send(&shard, "y", Some(key("b"))).await;
    sleep(Duration::from_millis(20)).await;
    assert_eq!(backend.events(), ["start p0 x"]);
    backend.release(0);
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        ["start p0 x", "end p0 x", "start p2 y", "end p2 y"]
    );
}

#[tokio::test]
async fn given_a_batch_whose_target_lookup_fails_when_it_is_routed_should_report_it_without_a_write()
 {
    let backend = Arc::new(GatedBackend::new(2, &[]));
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

    send(&shard, "r", Some(key("refused"))).await;
    send(&shard, "a", Some(Partitioning::partition_id(1))).await;
    let failure = timeout(WAIT_MAX, failed.recv_async())
        .await
        .unwrap()
        .unwrap();
    stop(shard, &stop_tx).await;

    assert_eq!(*failure.cause, IggyError::InvalidCommand);
    assert_eq!(failure.messages.len(), 1);
    assert_eq!(failure.messages[0].payload, Bytes::from_static(b"r"));
    assert_eq!(backend.events(), ["start p1 a", "end p1 a"]);
}

// The key `a` maps to partition 1 of 2 and to partition 0 of 1.
#[tokio::test]
async fn given_a_keyed_batch_whose_partition_is_gone_when_a_batch_waits_for_the_next_one_should_write_the_keyed_batch_first()
 {
    let backend = Arc::new(GatedBackend::new(2, &[0, 1]));
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "z", Some(Partitioning::partition_id(0))).await;
    send(&shard, "k", Some(key("a"))).await;
    send(&shard, "x", Some(Partitioning::partition_id(0))).await;
    send(&shard, "l", Some(key("a"))).await;
    wait_for(&backend, "start p1 k").await;
    backend.existing.store(1, Ordering::SeqCst);
    backend.recount.store(1, Ordering::SeqCst);
    backend.release(1);
    wait_for(&backend, "missing p1 k").await;
    for _ in 0..4 {
        backend.release(0);
    }
    stop(shard, &stop_tx).await;

    let written: Vec<_> = backend
        .events()
        .into_iter()
        .filter(|event| event.starts_with("end"))
        .collect();
    assert_eq!(written, ["end p0 z", "end p0 k", "end p0 x", "end p0 l"]);
}

#[tokio::test]
async fn given_a_batch_without_its_next_partition_when_a_later_batch_comes_should_hold_it_back() {
    let backend = Arc::new(GatedBackend::new(2, &[]));
    backend.existing.store(1, Ordering::SeqCst);
    backend.recount.store(1, Ordering::SeqCst);
    backend.retarget_gate.forget_permits(Semaphore::MAX_PERMITS);
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "k", Some(key("a"))).await;
    wait_for(&backend, "missing p1 k").await;
    send(&shard, "x", Some(Partitioning::partition_id(0))).await;
    send_to(&shard, 2, "y", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "end t2p0 y").await;
    assert!(!backend.events().iter().any(|event| event.ends_with(" x")));
    backend.retarget_gate.add_permits(1);
    wait_for(&backend, "end p0 x").await;
    stop(shard, &stop_tx).await;

    let events = backend.events();
    assert_eq!(
        events[events.len() - 4..],
        ["start p0 k", "end p0 k", "start p0 x", "end p0 x"]
    );
}

#[tokio::test]
async fn given_merged_batches_whose_partition_is_gone_when_they_move_should_keep_every_message() {
    let backend = Arc::new(GatedBackend::new(2, &[1]));
    let (shard, stop_tx) = worker(&backend, 1024 * 1024);

    send(&shard, "a", Some(key("a"))).await;
    wait_for(&backend, "start p1 a").await;
    for payload in ["b", "c"] {
        send(&shard, payload, Some(key("a"))).await;
    }
    wait_for_asks(&backend, 3).await;
    backend.release(1);
    wait_for(&backend, "start p1 bc").await;
    backend.existing.store(1, Ordering::SeqCst);
    backend.recount.store(1, Ordering::SeqCst);
    backend.release(1);
    wait_for(&backend, "end p0 bc").await;
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        [
            "start p1 a",
            "end p1 a",
            "start p1 bc",
            "missing p1 bc",
            "start p0 bc",
            "end p0 bc"
        ]
    );
}

#[tokio::test]
async fn given_a_backend_that_names_the_missing_partition_again_when_a_batch_moves_should_report_it_after_a_few_writes()
 {
    let backend = Arc::new(GatedBackend::new(2, &[]));
    backend.existing.store(1, Ordering::SeqCst);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

    send(&shard, "k", Some(key("a"))).await;
    let failure = timeout(WAIT_MAX, failed.recv_async())
        .await
        .unwrap()
        .unwrap();
    stop(shard, &stop_tx).await;

    assert_eq!(*failure.cause, missing_partition(1));
    assert_eq!(failure.messages.len(), 1);
    assert_eq!(failure.messages[0].payload, Bytes::from_static(b"k"));
    let writes = backend
        .events()
        .iter()
        .filter(|event| *event == "missing p1 k")
        .count();
    assert_eq!(writes, MAX_REROUTES + 1);
}

#[tokio::test]
async fn given_a_batch_whose_partition_is_gone_when_the_worker_stops_should_report_it_without_another_write()
 {
    let backend = Arc::new(GatedBackend::new(2, &[1]));
    backend.existing.store(1, Ordering::SeqCst);
    backend.recount.store(1, Ordering::SeqCst);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

    send(&shard, "k", Some(key("a"))).await;
    wait_for(&backend, "start p1 k").await;
    stop_tx.send(()).unwrap();
    wait_for_stop(&backend).await;
    backend.release(1);
    shard.handle.await.unwrap();

    let failure = failed.recv_async().await.unwrap();
    assert_eq!(*failure.cause, missing_partition(1));
    assert_eq!(failure.messages[0].payload, Bytes::from_static(b"k"));
    assert_eq!(backend.events(), ["start p1 k", "missing p1 k"]);
}

#[tokio::test]
async fn given_merged_keys_whose_partition_is_gone_when_the_worker_stops_should_report_each_with_its_key()
 {
    let backend = Arc::new(GatedBackend::new(2, &[1]));
    let (shard, stop_tx, failed) = reporting_worker(&backend, 1024 * 1024);

    start_merged(&backend, &shard, 1, &MERGED_SENDS).await;
    backend.existing.store(1, Ordering::SeqCst);
    backend.recount.store(1, Ordering::SeqCst);
    stop_tx.send(()).unwrap();
    wait_for_stop(&backend).await;
    backend.release(1);
    shard.handle.await.unwrap();

    assert_eq!(failed_parts(&failed), merged_sends_missing());
}

#[tokio::test]
async fn given_keys_behind_a_refusing_partition_when_the_worker_stops_should_report_each_with_its_key()
 {
    let mut backend = GatedBackend::new(2, &[1]);
    backend.failing.insert(1, IggyError::TransientNotAccepted);
    let backend = Arc::new(backend);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 1024 * 1024);

    send(&shard, "0", Some(key("a"))).await;
    wait_for(&backend, "start p1 0").await;
    for (payload, name) in MERGED_SENDS {
        send(&shard, payload, Some(key(name))).await;
    }
    wait_for_asks(&backend, 4).await;
    stop_tx.send(()).unwrap();
    wait_for_stop(&backend).await;
    backend.release(1);
    shard.handle.await.unwrap();

    let refused = [("0", "a"), ("1", "a"), ("2", "c"), ("3", "a")].map(|(payload, name)| {
        let cause = IggyError::TransientNotAccepted;
        (payload.to_owned(), key(name), cause, 0)
    });
    assert_eq!(failed_parts(&failed), refused);
    assert_eq!(backend.events(), ["start p1 0", "failed p1 0"]);
}

#[tokio::test]
async fn given_merged_keys_when_their_reroutes_run_out_should_report_each_with_its_key() {
    let backend = Arc::new(GatedBackend::new(2, &[]));
    backend.existing.store(1, Ordering::SeqCst);
    let (shard, stop_tx, failed) =
        worker_with_flushes(&backend, 1024 * 1024, Semaphore::MAX_PERMITS, 3);

    for (payload, name) in MERGED_SENDS {
        send(&shard, payload, Some(key(name))).await;
    }
    wait_until(&backend, "failures", || failed.len() == 3).await;
    stop(shard, &stop_tx).await;

    assert_eq!(failed_parts(&failed), merged_sends_missing());
    assert_eq!(
        backend.events(),
        ["start p1 123", "missing p1 123"].repeat(MAX_REROUTES + 1)
    );
}

/// The payloads and causes of the failures that a stopped worker reported.
fn failures(failed: &flume::Receiver<ErrorCtx>) -> Vec<(Bytes, IggyError)> {
    failed
        .drain()
        .map(|failure| (failure.messages[0].payload.clone(), *failure.cause))
        .collect()
}

/// The batches behind the refusal were never sent, so the server refused none of them below
/// the reserve, and they fail with `TransientNotAccepted`.
#[tokio::test]
async fn given_batches_behind_a_refusing_partition_when_the_worker_stops_should_wait_for_one_refusal()
 {
    for refusal in [
        IggyError::TransientNotAccepted,
        IggyError::FreeSpaceReserveReached,
    ] {
        let mut backend = GatedBackend::new(2, &[0]);
        backend.failing.insert(0, refusal.clone());
        let backend = Arc::new(backend);
        let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

        for payload in ["a", "b", "c"] {
            send(&shard, payload, Some(Partitioning::partition_id(0))).await;
        }
        send(&shard, "x", Some(Partitioning::partition_id(1))).await;
        wait_for(&backend, "end p1 x").await;
        stop_tx.send(()).unwrap();
        wait_for_stop(&backend).await;
        backend.release(0);
        timeout(WAIT_MAX, shard.handle)
            .await
            .expect("the batches behind the refusal need no write")
            .unwrap();

        let failure = |payload: &'static str, cause: &IggyError| {
            (Bytes::from_static(payload.as_bytes()), cause.clone())
        };
        assert_eq!(
            failures(&failed),
            [
                failure("a", &refusal),
                failure("b", &IggyError::TransientNotAccepted),
                failure("c", &IggyError::TransientNotAccepted),
            ]
        );
    }
}

#[tokio::test]
async fn given_a_refused_batch_without_a_known_partition_when_the_worker_stops_should_still_write_the_next_ones()
 {
    for cause in [
        IggyError::TransientNotAccepted,
        IggyError::OperationUncertain(7),
    ] {
        let mut backend = GatedBackend::new(2, &[]);
        backend.failing_alone = Some(("a", cause.clone()));
        let backend = Arc::new(backend);
        let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

        for payload in ["a", "b", "c"] {
            send(&shard, payload, Some(Partitioning::balanced())).await;
        }
        wait_for(&backend, "start alone a").await;
        stop_tx.send(()).unwrap();
        timeout(WAIT_MAX, shard.handle).await.unwrap().unwrap();

        assert_eq!(
            backend.events(),
            [
                "start alone a",
                "failed alone a",
                "start alone b",
                "end alone b",
                "start alone c",
                "end alone c"
            ]
        );
        assert_eq!(failures(&failed), [(Bytes::from_static(b"a"), cause)]);
    }
}

#[tokio::test]
async fn given_batches_behind_a_refusing_partition_when_only_the_retries_ended_should_report_them()
{
    let mut backend = GatedBackend::new(2, &[0]);
    backend.failing.insert(0, IggyError::TransientNotAccepted);
    let backend = Arc::new(backend);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

    for payload in ["a", "b", "c"] {
        send(&shard, payload, Some(Partitioning::partition_id(0))).await;
    }
    wait_for_asks(&backend, 3).await;
    backend.end_write_retries();
    backend.release(0);

    for payload in ["a", "b", "c"] {
        let failure = timeout(WAIT_MAX, failed.recv_async())
            .await
            .expect("the batches behind the refusal need no write")
            .unwrap();
        assert_eq!(failure.messages[0].payload, payload.as_bytes());
    }
    stop(shard, &stop_tx).await;
}

#[tokio::test]
async fn given_a_refusal_after_the_retries_ended_when_later_batches_come_should_hold_until_the_topic_order_ends()
 {
    let mut backend = GatedBackend::new(1, &[]);
    backend.failing.insert(0, IggyError::TransientNotAccepted);
    let backend = Arc::new(backend);
    backend.end_write_retries();
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);
    let one = || Arc::new(Identifier::numeric(1).unwrap());
    let held = Arc::new(Destination::new(one(), one()));
    let next = Arc::new(Destination::new(one(), one()));

    for (payload, order) in [("a", &held), ("b", &held), ("c", &next)] {
        let partitioning = Some(Partitioning::partition_id(0));
        let batch = batch(Identifier::numeric(1).unwrap(), payload, partitioning);
        shard
            .send(ShardMessageWithPermit::in_order_of(
                Arc::clone(order),
                MeasuredMessage::new(batch),
                None,
            ))
            .await
            .unwrap();
        let failure = timeout(WAIT_MAX, failed.recv_async())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(failure.messages[0].payload, payload.as_bytes());
    }
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        ["start p0 a", "failed p0 a", "start p0 c", "failed p0 c"]
    );
}

#[tokio::test]
async fn given_a_partition_with_an_unknown_outcome_when_the_worker_stops_should_write_balanced_batches_to_the_others()
 {
    let mut backend = GatedBackend::new(2, &[0, 1]);
    backend.failing.insert(0, IggyError::OperationUncertain(7));
    let backend = Arc::new(backend);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

    for payload in ["a", "b", "c", "d"] {
        send(&shard, payload, None).await;
    }
    send(&shard, "e", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "start p0 a").await;
    wait_for(&backend, "start p1 b").await;
    stop_tx.send(()).unwrap();
    wait_for_stop(&backend).await;
    backend.release(0);
    wait_for(&backend, "failed p0 a").await;
    backend.gates[&1].add_permits(3);
    timeout(WAIT_MAX, shard.handle).await.unwrap().unwrap();

    assert_eq!(
        failures(&failed),
        [
            (Bytes::from_static(b"a"), IggyError::OperationUncertain(7)),
            (Bytes::from_static(b"e"), IggyError::LaneBlocked(7)),
        ]
    );
    for written in ["end p1 b", "end p1 c", "end p1 d"] {
        assert!(backend.events().iter().any(|event| event == written));
    }
}

#[tokio::test]
async fn given_balanced_batches_when_every_partition_refuses_after_the_stop_should_report_them_all()
{
    let mut backend = GatedBackend::new(2, &[0, 1]);
    backend.failing = HashMap::from([0, 1].map(|id| (id, IggyError::TransientNotAccepted)));
    let backend = Arc::new(backend);
    let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

    for payload in ["a", "b", "c", "d", "e"] {
        send(&shard, payload, None).await;
    }
    wait_for(&backend, "start p1 b").await;
    stop_tx.send(()).unwrap();
    wait_for_stop(&backend).await;
    backend.release(0);
    backend.release(1);
    timeout(WAIT_MAX, shard.handle)
        .await
        .expect("no batch waits for a partition that refuses")
        .unwrap();

    let mut payloads: Vec<_> = failures(&failed)
        .into_iter()
        .map(|(payload, _)| payload)
        .collect();
    payloads.sort_unstable();
    assert_eq!(payloads, ["a", "b", "c", "d", "e"]);
}

#[tokio::test]
async fn given_batches_behind_a_refused_write_when_the_worker_runs_should_write_each() {
    let mut backend = GatedBackend::new(1, &[0]);
    backend.failing.insert(0, IggyError::TransientNotAccepted);
    let backend = Arc::new(backend);
    let (shard, stop_tx, _failed) = reporting_worker(&backend, 0);

    for payload in ["a", "b"] {
        send(&shard, payload, Some(Partitioning::partition_id(0))).await;
    }
    backend.release(0);
    wait_for(&backend, "start p0 b").await;
    backend.release(0);
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        ["start p0 a", "failed p0 a", "start p0 b", "failed p0 b"]
    );
}

#[tokio::test]
async fn given_a_slow_target_lookup_of_one_topic_when_another_topic_has_a_batch_should_write_it() {
    let backend = Arc::new(GatedBackend::new(2, &[]));
    let (shard, stop_tx) = worker(&backend, 0);

    send(&shard, "k", Some(key("slow"))).await;
    send(&shard, "x", Some(Partitioning::partition_id(0))).await;
    send_to(&shard, 2, "y", Some(Partitioning::partition_id(0))).await;
    send_to(&shard, 3, "u", Some(Partitioning::balanced())).await;
    wait_for(&backend, "end t2p0 y").await;
    wait_for(&backend, "end alone u").await;

    let events = backend.events();
    assert!(
        !events
            .iter()
            .any(|event| event.ends_with(" k") || event.ends_with(" x")),
        "{events:?}"
    );
    backend.lookup_gate.add_permits(1);
    stop(shard, &stop_tx).await;
}

#[tokio::test]
async fn given_one_slot_held_by_an_unanswered_partition_when_batches_for_others_come_should_stop_taking_them()
 {
    // One batch is in flight, the worker holds as many as it queues, and so does its channel.
    const ACCEPTED: usize = 1 + 2 * QUEUE_CAPACITY;
    let backend = Arc::new(GatedBackend::new(2, &[0]));
    let (shard, stop_tx, _failed) = worker_with_slots(&backend, 0, 1);

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "start p0 a").await;
    for partition_id in 1..u32::try_from(ACCEPTED).unwrap() {
        let batch = send(
            &shard,
            "b",
            Some(Partitioning::partition_id(partition_id + 1)),
        );
        timeout(WAIT_MAX, batch).await.unwrap();
    }
    let extra = send(&shard, "c", Some(Partitioning::partition_id(1)));

    assert!(
        timeout(Duration::from_millis(50), extra).await.is_err(),
        "a batch that waits for a slot counts as queued"
    );
    backend.existing.store(u32::MAX, Ordering::SeqCst);
    backend.release(0);
    stop(shard, &stop_tx).await;
}

#[tokio::test]
async fn given_batches_that_wait_for_a_slot_when_it_frees_should_merge_them() {
    let backend = Arc::new(GatedBackend::new(2, &[0]));
    let (shard, stop_tx, _failed) = worker_with_slots(&backend, 1024 * 1024, 1);

    send(&shard, "a", Some(Partitioning::partition_id(0))).await;
    wait_for(&backend, "start p0 a").await;
    for payload in ["b", "c"] {
        send(&shard, payload, Some(Partitioning::partition_id(1))).await;
    }
    wait_for_asks(&backend, 3).await;
    backend.release(0);
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        ["start p0 a", "end p0 a", "start p1 bc", "end p1 bc"]
    );
}

// The lookups of one flush spend more than the Tokio budget of one task poll.
#[tokio::test]
async fn given_many_keys_in_one_flush_when_their_partition_is_idle_should_write_them_in_one_request()
 {
    const SENDS: usize = 200;
    let backend = Arc::new(GatedBackend::new(1, &[]));
    let (shard, stop_tx, _failed) =
        worker_with_flushes(&backend, 1024 * 1024, Semaphore::MAX_PERMITS, SENDS);

    let payloads: Vec<String> = (0..SENDS).map(|index| format!("{index:03}")).collect();
    for payload in &payloads {
        send(&shard, payload, Some(key(payload))).await;
    }
    stop(shard, &stop_tx).await;

    let payloads = payloads.concat();
    assert_eq!(
        backend.events(),
        [format!("start p0 {payloads}"), format!("end p0 {payloads}")]
    );
}

#[tokio::test]
async fn given_many_keys_in_one_flush_when_the_worker_targets_them_should_let_other_tasks_run() {
    const SENDS: usize = 4 * LOOKUPS_PER_TURN;
    let backend = Arc::new(GatedBackend::new(1, &[]));
    let (shard, stop_tx, _failed) =
        worker_with_flushes(&backend, 1024 * 1024, Semaphore::MAX_PERMITS, SENDS);
    let longest_turn = Arc::new(AtomicU32::new(0));
    let other_task = tokio::spawn({
        let (backend, longest_turn) = (Arc::clone(&backend), Arc::clone(&longest_turn));
        async move {
            let mut asked = 0;
            loop {
                let asks = backend.asks.load(Ordering::SeqCst);
                longest_turn.fetch_max(asks - asked, Ordering::SeqCst);
                asked = asks;
                yield_now().await;
            }
        }
    });

    for index in 0..SENDS {
        send(&shard, "x", Some(key(&index.to_string()))).await;
    }
    wait_for_asks(&backend, u32::try_from(SENDS).unwrap()).await;
    stop(shard, &stop_tx).await;
    other_task.abort();

    let longest_turn = longest_turn.load(Ordering::SeqCst) as usize;
    // Tokio decides which task runs next, so more than one turn can pass between two runs.
    assert!((1..SENDS).contains(&longest_turn), "{longest_turn} lookups");
}

#[tokio::test]
async fn given_two_names_of_one_topic_when_the_first_batch_is_unanswered_should_hold_the_second_back()
 {
    let backend = Arc::new(GatedBackend::new(2, &[0]));
    let (shard, stop_tx) = worker(&backend, 1024 * 1024);
    let numbered = batch(
        Identifier::numeric(1).unwrap(),
        "a",
        Some(Partitioning::partition_id(0)),
    );
    let named = batch(
        Identifier::named("topic").unwrap(),
        "b",
        Some(Partitioning::partition_id(0)),
    );
    let topic = Arc::new(Destination {
        stream: Arc::clone(&numbered.stream),
        topic: Arc::clone(&numbered.topic),
    });

    for batch in [numbered, named] {
        shard
            .send(ShardMessageWithPermit::in_order_of(
                Arc::clone(&topic),
                MeasuredMessage::new(batch),
                None,
            ))
            .await
            .unwrap();
    }
    wait_for(&backend, "start p0 a").await;
    sleep(Duration::from_millis(20)).await;
    assert_eq!(backend.events(), ["start p0 a"]);
    backend.release(0);
    stop(shard, &stop_tx).await;

    assert_eq!(
        backend.events(),
        [
            "start p0 a",
            "end p0 a",
            "start ttopicp0 b",
            "end ttopicp0 b"
        ]
    );
}

#[tokio::test]
async fn given_many_keys_of_one_unanswered_partition_when_it_answers_should_write_each_batch_once_in_order()
 {
    const BATCHES: usize = 1000;
    let backend = Arc::new(GatedBackend::new(1, &[0]));
    let (shard, stop_tx) = worker(&backend, 0);
    let keys: Vec<String> = (0..BATCHES).map(|number| format!("{number:04}")).collect();

    let sends = async {
        for value in &keys {
            send(&shard, value, Some(key(value))).await;
        }
    };
    tokio::join!(sends, async {
        wait_for(&backend, "start p0 0000").await;
        backend.gates[&0].add_permits(BATCHES);
    });
    stop(shard, &stop_tx).await;

    let written: Vec<_> = backend
        .events()
        .into_iter()
        .filter_map(|event| event.strip_prefix("end p0 ").map(str::to_owned))
        .collect();
    assert_eq!(written, keys);
    assert_eq!(
        backend.asks.load(Ordering::SeqCst),
        u32::try_from(BATCHES).unwrap()
    );
}
