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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use iggy_common::PolledMessages;
use tokio::time::Instant;

use super::{Config, Entry, PartitionReader, Reply};

#[derive(Clone, Copy, Default)]
pub(super) struct BatchSize {
    messages: usize,
    binary_record_bytes: usize,
}

impl BatchSize {
    pub(super) fn add_batch(&mut self, batch: &PolledMessages) {
        self.messages += batch.messages.len();
        self.binary_record_bytes += batch.encoded_records_len().unwrap_or_default();
    }

    pub(super) fn remove_entry(&mut self, entry: &Entry) {
        if let Ok(batch) = &entry.result {
            self.messages -= batch.messages.len();
            self.binary_record_bytes -= batch.encoded_records_len().unwrap_or_default();
        }
    }
}

#[derive(Default)]
struct Depth {
    replies: usize,
    size: BatchSize,
}

pub(in crate::clients) struct QueueProbe {
    id: u64,
    ready: Mutex<Depth>,
}

impl Default for QueueProbe {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            ready: Mutex::default(),
        }
    }
}

impl QueueProbe {
    pub(super) fn waiting(&self, split: BatchSize) -> (usize, usize, usize) {
        let ready = self.ready();
        (
            ready.replies,
            ready.size.messages + split.messages,
            ready.size.binary_record_bytes + split.binary_record_bytes,
        )
    }

    fn ready(&self) -> MutexGuard<'_, Depth> {
        self.ready.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A completed reply counts from enqueue until the reader splits it or the channel drops it.
pub(super) struct Ticket {
    probe: Arc<QueueProbe>,
    size: BatchSize,
    pub(super) queued_at: Instant,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut ready = self.probe.ready();
        ready.replies -= 1;
        ready.size.messages -= self.size.messages;
        ready.size.binary_record_bytes -= self.size.binary_record_bytes;
    }
}

impl Config {
    pub(super) fn track_reply(&self, mut reply: Reply) -> Reply {
        let mut size = BatchSize::default();
        if let Ok(batches) = &reply.result {
            for batch in batches {
                size.add_batch(batch);
            }
        }
        let mut ready = self.queue_probe.ready();
        ready.replies += 1;
        ready.size.messages += size.messages;
        ready.size.binary_record_bytes += size.binary_record_bytes;
        drop(ready);
        reply.ticket = Some(Ticket {
            probe: Arc::clone(&self.queue_probe),
            size,
            queued_at: Instant::now(),
        });
        reply
    }
}

impl PartitionReader {
    pub(super) fn trace_handoff(&self, batch: &PolledMessages, queued_at: Instant) {
        let Some(first) = batch.messages.first() else {
            return;
        };
        let offset = first.header.offset;
        // Sample batches that contain a multiple of 128, irrespective of how a fetch splits them.
        if (128 - offset % 128) % 128 >= u64::from(batch.count) {
            return;
        }
        let residence_us = u64::try_from(queued_at.elapsed().as_micros()).unwrap_or(u64::MAX);
        let (waiting_replies, queued_messages, queued_binary_record_bytes) =
            self.config.queue_probe.waiting(self.split_size);
        tracing::trace!(
            target: "iggy::reader_queue",
            reader = self.config.queue_probe.id,
            stream = %self.config.stream,
            topic = %self.config.topic,
            consumer = %self.config.consumer,
            partition = batch.partition_id,
            offset,
            messages = batch.count,
            binary_record_bytes = batch.encoded_records_len(),
            residence_us,
            waiting_replies,
            split_entries = self.queue.len(),
            queued_messages,
            queued_binary_record_bytes,
            "reader queue sample"
        );
    }
}
