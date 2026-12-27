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

use futures::FutureExt;
use iggy_binary_protocol::linked::LinkedStart;
use iggy_common::MAX_TOPIC_SEGMENT_SIZE;
use iggy_object_store::SegmentObject;
use server_common::disk_io::{ByteBudget, BytePermit};
use server_common::send_messages::{BATCH_HEADER_SIZE, BatchHeader, decode_batch_slice};
use smallvec::SmallVec;

use super::{IndexFetchTask, RemoteRange, RemoteSegments, local_fault};
use crate::iggy_partition::checked_batch_last_offset;
use crate::long_term_rewrite::SegmentIndex;
use crate::poll_plan::DiskFault;
use crate::segment_recovery::MAX_RECOVERABLE_BATCH_BYTES;

const LOG_GET_BYTES: u64 = 1024 * 1024;

impl RemoteSegments {
    /// Stage a sparse index from one complete version of the segment's log.
    pub(super) async fn rebuild_index(
        &self,
        log: &RemoteRange,
        fetch: &IndexFetchTask,
        staging: &str,
        mut whole: Option<(String, u64)>,
    ) -> Result<(), DiskFault> {
        let size = log.range.end;
        // A prefix can end exactly between batches and still omit the rest of the object.
        // Rotation can overshoot the configured segment size by its closing batch.
        if log.range.start != 0
            || size == 0
            || size > MAX_TOPIC_SEGMENT_SIZE + MAX_RECOVERABLE_BATCH_BYTES
        {
            return Err(DiskFault::Tiered);
        }

        let key = self.object_key(log, SegmentObject::Log);
        let mut at = 0;
        let mut scan = LogScan::default();
        while at < size {
            let end = at + (size - at).min(LOG_GET_BYTES);
            let object = self.index_range(fetch, &key, at..end, &mut whole).await?;
            if object.size != size || object.bytes.len() as u64 != end - at {
                return Err(DiskFault::Tiered);
            }
            scan.take(log, &object.bytes, &self.rebuild_budget)?;
            at = end;
        }
        if scan.index.position() != size
            || log
                .keyed_end_offset
                .is_some_and(|end| Some(end) != scan.last_offset)
        {
            return Err(DiskFault::Tiered);
        }

        let mut file = self
            .index_files()
            .create(staging)
            .await
            .map_err(|error| local_fault(staging, &error))?;
        file.write_at(scan.index.into_bytes().into(), 0)
            .await
            .map_err(|error| local_fault(staging, &error))?;
        file.sync()
            .await
            .map_err(|error| local_fault(staging, &error))
    }
}

#[derive(Default)]
struct LogScan {
    index: SegmentIndex,
    last_offset: Option<u64>,
    header: SmallVec<[u8; BATCH_HEADER_SIZE]>,
    partial: Option<PartialBatch>,
}

struct PartialBatch {
    bytes: Vec<u8>,
    length: usize,
    // The detached fetch owns both until validation ends, even if every poll times out.
    _permit: BytePermit,
}

impl LogScan {
    fn take(
        &mut self,
        log: &RemoteRange,
        mut chunk: &[u8],
        budget: &ByteBudget,
    ) -> Result<(), DiskFault> {
        while !chunk.is_empty() {
            let mut partial = if let Some(partial) = self.partial.take() {
                partial
            } else {
                let prefix = if self.header.is_empty() && chunk.len() >= BATCH_HEADER_SIZE {
                    &chunk[..BATCH_HEADER_SIZE]
                } else {
                    let take = (BATCH_HEADER_SIZE - self.header.len()).min(chunk.len());
                    self.header.extend_from_slice(&chunk[..take]);
                    chunk = &chunk[take..];
                    if self.header.len() < BATCH_HEADER_SIZE {
                        break;
                    }
                    self.header.as_slice()
                };
                let header = BatchHeader::decode(prefix).map_err(|_| DiskFault::Tiered)?;
                let remaining = log.range.end - self.index.position();
                if header.batch_length > remaining.min(MAX_RECOVERABLE_BATCH_BYTES) {
                    return Err(DiskFault::Tiered);
                }
                let length = header.total_size();
                if self.header.is_empty() && chunk.len() >= length {
                    self.accept(log, &chunk[..length])?;
                    chunk = &chunk[length..];
                    continue;
                }

                // Admit the whole split record before allocating it. As with a disk read,
                // an oversized valid batch can make progress when the shard budget is idle.
                let permit = budget
                    .acquire(length)
                    .now_or_never()
                    .ok_or(DiskFault::Retryable)?;
                let mut bytes = Vec::with_capacity(length);
                bytes.extend_from_slice(&self.header);
                self.header.clear();
                PartialBatch {
                    bytes,
                    length,
                    _permit: permit,
                }
            };

            let take = (partial.length - partial.bytes.len()).min(chunk.len());
            partial.bytes.extend_from_slice(&chunk[..take]);
            chunk = &chunk[take..];
            if partial.bytes.len() < partial.length {
                self.partial = Some(partial);
                break;
            }
            self.accept(log, &partial.bytes)?;
        }
        Ok(())
    }

    fn accept(&mut self, log: &RemoteRange, record: &[u8]) -> Result<(), DiskFault> {
        let batch = decode_batch_slice(record).map_err(|_| DiskFault::Tiered)?;
        let header = batch.header;
        let expected = self
            .last_offset
            .map_or(Some(log.key.start_offset), |last| last.checked_add(1));
        // A linked gap opens a segment at the first offset above the gap.
        if Some(header.base_offset) != expected
            || header.partition_id != log.key.prefix.partition_id
            || (self.last_offset.is_some() && header.linked.is_some_and(LinkedStart::is_after_gap))
            || (0..header.message_count)
                .zip(batch.iter())
                .any(|(delta, message)| message.header.offset_delta != delta)
        {
            return Err(DiskFault::Tiered);
        }
        self.last_offset = Some(checked_batch_last_offset(&header).map_err(|_| DiskFault::Tiered)?);
        self.index.push(
            header.base_offset,
            header.base_timestamp,
            header.batch_length,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::ops::Range;
    use std::rc::Rc;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::channel::oneshot;
    use futures::future::{LocalBoxFuture, ready};
    use iggy_binary_protocol::linked::mark_linked;
    use iggy_object_store::{KeyLayout, ObjectPrefix, ObjectRange, ObjectStoreError, SegmentKey};
    use server_common::poll::PollHistoryId;
    use server_common::send_messages::{
        BATCH_MESSAGE_HEADER_SIZE, IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    };
    use server_common::sharding::IggyNamespace;

    use super::*;
    use crate::iggy_index::{IggyIndex, IggyIndexCache};
    use crate::remote_segments::{IndexFetch, IndexFetchFence, IndexFetches, RemoteObjects};

    const START: u64 = 100;

    fn batch(offset: u64, payload_sizes: &[usize]) -> Vec<u8> {
        let mut messages = IggyMessages::with_capacity(payload_sizes.len());
        for &size in payload_sizes {
            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    id: 1,
                    ..Default::default()
                },
                payload: vec![7; size].into(),
                user_headers: None,
            });
        }
        let mut batch =
            SendMessagesOwned::from_messages(IggyNamespace::new(1, 2, 3), &messages).unwrap();
        batch.header.base_offset = offset;
        batch.header.base_timestamp = 1000 + offset;
        batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
        let mut record = vec![0; BATCH_HEADER_SIZE];
        batch.header.encode_into(&mut record);
        record.extend_from_slice(&batch.blob);
        record
    }

    fn log(size: usize) -> RemoteRange {
        RemoteRange {
            key: SegmentKey {
                prefix: ObjectPrefix {
                    stream_id: 1,
                    topic_id: 2,
                    partition_id: 3,
                    created_revision: 4,
                },
                start_offset: START,
                object: SegmentObject::Log,
            },
            keyed_end_offset: None,
            range: 0..size as u64,
        }
    }

    struct LogObject<F> {
        bytes: Bytes,
        change_reply: F,
        asked: RefCell<Vec<Range<u64>>>,
    }

    impl<F: Fn(u64, &mut ObjectRange)> RemoteObjects for LogObject<F> {
        fn get_range<'a>(
            &'a self,
            key: &'a str,
            range: Range<u64>,
        ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
            assert_eq!(
                key.rsplit_once('.').map(|(_, extension)| extension),
                Some("log")
            );
            let mut object = ObjectRange {
                bytes: self.bytes.slice(
                    usize::try_from(range.start).unwrap()
                        ..usize::try_from(range.end).unwrap().min(self.bytes.len()),
                ),
                etag: "first".to_owned(),
                size: self.bytes.len() as u64,
            };
            (self.change_reply)(range.start, &mut object);
            let reply = if range.start < object.size {
                Ok(object)
            } else {
                Err(ObjectStoreError::InvalidRange {
                    key: key.to_owned(),
                    start: range.start,
                    end: range.end,
                })
            };
            self.asked.borrow_mut().push(range);
            ready(reply).boxed_local()
        }
    }

    async fn rebuild(
        log: &RemoteRange,
        bytes: Vec<u8>,
        change_reply: fn(&mut ObjectRange),
    ) -> (Result<(), DiskFault>, Option<Vec<u8>>, Vec<Range<u64>>) {
        let object = Rc::new(LogObject {
            bytes: bytes.into(),
            change_reply: move |at, reply: &mut ObjectRange| {
                if at > 0 {
                    change_reply(reply);
                }
            },
            asked: RefCell::default(),
        });
        let remote = RemoteSegments::new(object.clone(), KeyLayout::new("iggy").unwrap());
        let directory = tempfile::tempdir().unwrap();
        let staging = directory.path().join("fetch.staging");
        let fetch = IndexFetchFence::detached().begin(START).unwrap();
        let result = remote
            .rebuild_index(log, &fetch, staging.to_str().unwrap(), None)
            .await;
        assert_eq!(remote.rebuild_budget.used(), 0);
        let written = staging.exists().then(|| std::fs::read(&staging).unwrap());
        (result, written, object.asked.take())
    }

    #[compio::test]
    async fn given_batches_spanning_gets_when_rebuilding_should_stage_the_sparse_index() {
        let chunk = usize::try_from(LOG_GET_BYTES).unwrap();
        // The second batch's header straddles the first cut, its body the next one.
        let mut first = batch(
            START,
            &[chunk - 13 - BATCH_HEADER_SIZE - BATCH_MESSAGE_HEADER_SIZE],
        );
        mark_linked(&mut first, LinkedStart::AfterGap { gap_start: 7 }).unwrap();
        let mut second = batch(START + 1, &[chunk, 2]);
        mark_linked(&mut second, LinkedStart::Next).unwrap();
        let third = batch(START + 3, &[4]);
        let fourth = batch(START + 4, &[5]);
        let second_at = first.len() as u64;
        let third_at = second_at + second.len() as u64;
        let bytes = [first, second, third, fourth].concat();
        let mut source = log(bytes.len());
        source.keyed_end_offset = Some(START + 4);

        let (result, written, asked) = rebuild(&source, bytes, |_| {}).await;

        assert_eq!(result, Ok(()));
        assert_eq!(
            asked,
            [
                0..LOG_GET_BYTES,
                LOG_GET_BYTES..2 * LOG_GET_BYTES,
                2 * LOG_GET_BYTES..source.range.end
            ]
        );
        let expected = [
            IggyIndex::new(START, 1000 + START, 0),
            IggyIndex::new(START + 1, 1001 + START, second_at),
            IggyIndex::new(START + 3, 1003 + START, third_at),
        ];
        assert_eq!(
            written.unwrap(),
            expected
                .iter()
                .flat_map(IggyIndexCache::serialize)
                .collect::<Vec<_>>()
        );
    }

    #[compio::test]
    async fn given_a_segment_retired_during_a_rebuild_when_its_get_returns_should_stop_reading() {
        let bytes = batch(START, &[usize::try_from(LOG_GET_BYTES).unwrap()]);
        let source = log(bytes.len());
        let fetches = Rc::new(IndexFetches::new(Rc::default(), PollHistoryId::default()));
        let fetch = fetches.fence().begin(START).unwrap();
        let object = Rc::new(LogObject {
            bytes: bytes.into(),
            change_reply: move |_, reply: &mut ObjectRange| {
                fetches.retire_through(START);
                // A reply to the retired read must not surface as a permanent fault.
                reply.size += 1;
            },
            asked: RefCell::default(),
        });
        let remote = RemoteSegments::new(object.clone(), KeyLayout::new("iggy").unwrap());
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(source.index_file_name());
        let result = remote
            .fetch_index(
                &source,
                directory.path().to_str().unwrap(),
                path.to_str().unwrap(),
                &fetch,
            )
            .await;

        assert_eq!(result, Err(DiskFault::Retryable));
        let asked = object.asked.take();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0], 0..LOG_GET_BYTES);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    /// Hold the second GET so the task owns a partial batch while its caller leaves.
    struct PausedLog {
        bytes: Bytes,
        paused: RefCell<Option<oneshot::Sender<()>>>,
        resume: RefCell<Option<oneshot::Receiver<()>>>,
    }

    impl PausedLog {
        fn second_get(bytes: Vec<u8>) -> (Rc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (paused, waiting) = oneshot::channel();
            let (resume, gate) = oneshot::channel();
            (
                Rc::new(Self {
                    bytes: bytes.into(),
                    paused: RefCell::new(Some(paused)),
                    resume: RefCell::new(Some(gate)),
                }),
                waiting,
                resume,
            )
        }
    }

    impl RemoteObjects for PausedLog {
        fn get_range<'a>(
            &'a self,
            _key: &'a str,
            range: Range<u64>,
        ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
            async move {
                if range.start == LOG_GET_BYTES {
                    self.paused.take().unwrap().send(()).unwrap();
                    let resume = self.resume.take().unwrap();
                    resume.await.unwrap();
                }
                Ok(ObjectRange {
                    bytes: self.bytes.slice(
                        usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap(),
                    ),
                    size: self.bytes.len() as u64,
                    etag: "first".to_owned(),
                })
            }
            .boxed_local()
        }
    }

    #[compio::test]
    async fn given_a_poll_timeout_when_another_rebuild_starts_should_still_charge_the_running_task()
    {
        let bytes = batch(START, &[usize::try_from(LOG_GET_BYTES).unwrap()]);
        let size = bytes.len();
        let (object, waiting, resume) = PausedLog::second_get(bytes);
        let mut remote = RemoteSegments::new(object, KeyLayout::new("iggy").unwrap());
        let budget = ByteBudget::new(size as u64);
        remote.rebuild_budget = budget.clone();
        let remote = Rc::new(remote);
        let directory = tempfile::tempdir().unwrap();
        let source = log(size);
        let index = directory.path().join(source.index_file_name());
        let fence = IndexFetchFence::detached();
        let fetch = IndexFetch::start(
            fence.begin(START).unwrap(),
            Rc::clone(&remote),
            source.clone(),
            directory.path().to_str().unwrap().to_owned(),
            index.to_str().unwrap().to_owned(),
        );
        waiting.await.unwrap();

        assert!(
            remote
                .runtime()
                .timeout(Duration::ZERO, fetch.wait())
                .await
                .is_none()
        );
        assert_eq!(budget.used(), size as u64);
        let competing_path = directory.path().join("other.index");
        let competing = IndexFetchFence::detached().begin(START).unwrap();
        assert_eq!(
            remote
                .fetch_index(
                    &source,
                    directory.path().to_str().unwrap(),
                    competing_path.to_str().unwrap(),
                    &competing
                )
                .await,
            Err(DiskFault::Retryable)
        );
        assert!(!competing_path.exists());
        assert_eq!(budget.used(), size as u64);

        // Dropping the handle cancels publication, but the task still owns its bytes.
        let waiter = fetch.wait();
        drop(fetch);
        assert_eq!(waiter.await, None);
        assert_eq!(budget.used(), size as u64);
        resume.send(()).unwrap();
        compio::time::timeout(Duration::from_secs(5), async {
            while fence.fetches.io.has_work() {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(budget.used(), 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[compio::test]
    async fn given_a_partial_batch_when_its_next_get_times_out_should_release_its_permit() {
        let bytes = batch(START, &[usize::try_from(LOG_GET_BYTES).unwrap()]);
        let size = bytes.len();
        let (object, waiting, resume) = PausedLog::second_get(bytes);
        let mut remote = RemoteSegments::new(object, KeyLayout::new("iggy").unwrap());
        remote.index_get_timeout = Duration::from_millis(20);
        let budget = &remote.rebuild_budget;
        let directory = tempfile::tempdir().unwrap();
        let source = log(size);
        let index = directory.path().join(source.index_file_name());
        let fetch = IndexFetchFence::detached().begin(START).unwrap();
        let mut fetching = Box::pin(remote.fetch_index(
            &source,
            directory.path().to_str().unwrap(),
            index.to_str().unwrap(),
            &fetch,
        ));
        assert!(futures::poll!(fetching.as_mut()).is_pending());
        waiting.now_or_never().unwrap().unwrap();
        assert_eq!(budget.used(), size as u64);
        assert_eq!(fetching.await, Err(DiskFault::Retryable));
        assert!(resume.send(()).is_err());
        assert_eq!(budget.used(), 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[compio::test]
    async fn given_a_changed_object_when_rebuilding_should_retry_without_staging() {
        let bytes = batch(START, &[usize::try_from(LOG_GET_BYTES).unwrap()]);
        let source = log(bytes.len());
        let changes: [fn(&mut ObjectRange); 3] = [
            |reply| reply.etag.push_str("-replaced"),
            |reply| reply.size += 1,
            |reply| reply.size = LOG_GET_BYTES,
        ];
        for change in changes {
            let (result, written, asked) = rebuild(&source, bytes.clone(), change).await;
            assert_eq!(asked.len(), 2);
            assert_eq!((result, written), (Err(DiskFault::Retryable), None));
        }
        let (result, written, _) = rebuild(&source, bytes, |reply| reply.bytes.truncate(1)).await;
        assert_eq!((result, written), (Err(DiskFault::Tiered), None));
    }

    #[compio::test]
    async fn given_invalid_log_bytes_when_rebuilding_should_reject_the_entire_log() {
        let first = batch(START, &[5]);
        let next = batch(START + 1, &[7]);
        let mut corrupt = next.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        let mut gap = batch(START + 3, &[3]);
        mark_linked(
            &mut gap,
            LinkedStart::AfterGap {
                gap_start: START + 1,
            },
        )
        .unwrap();
        for bytes in [
            Vec::new(),
            next.clone(),
            [first.as_slice(), &corrupt].concat(),
            [first.as_slice(), &next[..BATCH_HEADER_SIZE - 1]].concat(),
            [first.as_slice(), &next[..next.len() - 1]].concat(),
            [first.as_slice(), &batch(START + 1, &[])].concat(),
            [first.as_slice(), &first].concat(),
            [first.as_slice(), &gap].concat(),
        ] {
            let (result, written, _) = rebuild(&log(bytes.len()), bytes, |_| {}).await;
            assert_eq!((result, written), (Err(DiskFault::Tiered), None));
        }
    }

    #[test]
    fn given_a_batch_larger_than_the_budget_when_split_should_run_alone_and_release_after_validation()
     {
        let record = batch(START, &[600, 700]);
        let source = log(record.len());
        let length = record.len() as u64;
        let budget = ByteBudget::new(length - 1);
        let other = budget.try_acquire(1).unwrap();

        // Whole batches borrow the GET and need no retained bytes.
        let mut whole = LogScan::default();
        whole.take(&source, &record, &budget).unwrap();
        assert_eq!(budget.used(), 1);
        let cut = BATCH_HEADER_SIZE + 37;
        assert_eq!(
            LogScan::default().take(&source, &record[..cut], &budget),
            Err(DiskFault::Retryable)
        );
        drop(other);

        let mut split = LogScan::default();
        split.take(&source, &record[..13], &budget).unwrap();
        assert_eq!(budget.used(), 0);
        split.take(&source, &record[13..cut], &budget).unwrap();
        assert_eq!(budget.used(), length);
        let buffer = &split.partial.as_ref().unwrap().bytes;
        assert_eq!(buffer.capacity(), record.len());
        let allocation = buffer.as_ptr();
        split.take(&source, &record[cut..=cut], &budget).unwrap();
        assert_eq!(split.partial.as_ref().unwrap().bytes.as_ptr(), allocation);
        assert_eq!(
            LogScan::default().take(&source, &record[..cut], &budget),
            Err(DiskFault::Retryable)
        );
        split.take(&source, &record[cut + 1..], &budget).unwrap();
        assert_eq!(split.index.into_bytes(), whole.index.into_bytes());
        assert_eq!(budget.used(), 0);

        let mut damaged = record;
        *damaged.last_mut().unwrap() ^= 1;
        let mut corrupt = LogScan::default();
        corrupt.take(&source, &damaged[..cut], &budget).unwrap();
        assert_eq!(
            corrupt.take(&source, &damaged[cut..], &budget),
            Err(DiskFault::Tiered)
        );
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn given_an_oversized_batch_when_its_header_arrives_should_refuse_it_before_its_body() {
        let mut record = batch(START, &[1]);
        let mut header = BatchHeader::decode(&record).unwrap();
        header.batch_length = MAX_RECOVERABLE_BATCH_BYTES + 1;
        header.encode_into(&mut record);
        let source = log(usize::try_from(header.batch_length).unwrap());

        assert_eq!(
            LogScan::default().take(&source, &record[..BATCH_HEADER_SIZE], &ByteBudget::new(1)),
            Err(DiskFault::Tiered)
        );
    }

    #[compio::test]
    async fn given_a_range_describing_only_part_of_the_object_when_rebuilding_should_refuse_it() {
        let first = batch(START, &[5]);
        let bytes = [first.as_slice(), &batch(START + 1, &[7])].concat();
        let mut source = log(first.len());
        let (result, written, _) = rebuild(&source, bytes, |_| {}).await;
        assert_eq!((result, written), (Err(DiskFault::Tiered), None));

        source.keyed_end_offset = Some(START + 1);
        let (wrong_end, staged, _) = rebuild(&source, first, |_| {}).await;
        assert_eq!((wrong_end, staged), (Err(DiskFault::Tiered), None));
    }
}
