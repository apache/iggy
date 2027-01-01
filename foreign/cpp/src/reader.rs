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

use std::future::poll_fn;
use std::ops::{Deref, DerefMut};
use std::pin::pin;
use std::sync::{Mutex as StdMutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use iggy::prelude::{
    IggyError, PartitionReader as RustPartitionReader, PartitionReaderState,
    PolledMessages as RustPolledMessages, PollingStrategy as RustPollingStrategy, ReadError,
};
use iggy_common::with_binary_deadline;
use tokio::sync::{Mutex, MutexGuard, Notify, RwLock, TryLockError};
use tokio::time::{Instant, timeout_at};

use crate::{
    RUNTIME, ffi,
    messages::{Checkpoint, Continuation, PolledBatch},
};

const CLOSED: &str = "the reader is closed";

/// C++ cannot cancel a blocking commit or seek, so each one ends at this deadline after its
/// start. The read of the owner after a refusal (5009) retries only until then.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Mutex that wakes waiters on [`Self::released`] whenever a non-silent guard drops, so no
/// caller that acquires the handle lock can release it without waking a parked `next()`.
pub struct NotifyingMutex<T> {
    inner: Mutex<T>,
    released: Notify,
}

impl<T> NotifyingMutex<T> {
    pub fn new(value: T) -> Self {
        Self {
            inner: Mutex::new(value),
            released: Notify::new(),
        }
    }

    pub async fn lock(&self) -> NotifyingGuard<'_, T> {
        NotifyingGuard {
            guard: Some(self.inner.lock().await),
            released: &self.released,
        }
    }

    pub fn try_lock(&self) -> Result<NotifyingGuard<'_, T>, TryLockError> {
        Ok(NotifyingGuard {
            guard: Some(self.inner.try_lock()?),
            released: &self.released,
        })
    }

    pub async fn lock_with_deadline(
        &self,
        deadline: Instant,
    ) -> Result<NotifyingGuard<'_, T>, IggyError> {
        let guard = timeout_at(deadline, self.inner.lock())
            .await
            .map_err(|_| IggyError::TransientNotAccepted)?;
        Ok(NotifyingGuard {
            guard: Some(guard),
            released: &self.released,
        })
    }

    /// Acquires the lock without notifying waiters on drop. Only `next()` uses this while
    /// holding `read_turn`, because no second `next()` can be waiting on `released`.
    pub fn try_lock_silent(&self) -> Result<MutexGuard<'_, T>, TryLockError> {
        self.inner.try_lock()
    }
}

pub struct NotifyingGuard<'a, T> {
    guard: Option<MutexGuard<'a, T>>,
    released: &'a Notify,
}

impl<T> Deref for NotifyingGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.guard
            .as_ref()
            .unwrap_or_else(|| unreachable!("guard stays present until drop"))
    }
}

impl<T> DerefMut for NotifyingGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard
            .as_mut()
            .unwrap_or_else(|| unreachable!("guard stays present until drop"))
    }
}

impl<T> Drop for NotifyingGuard<'_, T> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.released.notify_waiters();
    }
}

/// Runs `lock.read()` under `deadline`.
pub async fn read_lock_with_deadline<T: Sync>(
    lock: &RwLock<T>,
    deadline: Instant,
) -> Result<tokio::sync::RwLockReadGuard<'_, T>, IggyError> {
    timeout_at(deadline, lock.read())
        .await
        .map_err(|_| IggyError::TransientNotAccepted)
}

pub enum NextOutcome<T, E> {
    Item(T),
    ReadError(E),
    Closed,
}

/// What a timed-out [`wait_next`] should do with `CommitPolicy::OnRead` demand.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TimeoutAction {
    /// Zero-timeout non-blocking poll: check whether the handle is open without clearing demand.
    KeepDemand,
    /// Positive timeout expired: stop demand and cancel any parked committing reads.
    EndWait,
}

/// Shared read loop for [`PartitionReader`], [`crate::consumer::IggyConsumer`], and
/// [`crate::geo_consumer::GeoConsumer`]. Releases `inner` while waiting so `seek` and `close`
/// proceed without waiting for `timeout_micros`, wakes reliably whenever any `NotifyingGuard`
/// drops, and on a positive timeout ends `OnRead` demand via `on_timeout` without reacquiring
/// `inner`. A zero timeout keeps `OnRead` demand so a read started by `poll_next` can arrive on a
/// later call.
pub async fn wait_next<Inner, Item, Err, PollFn, OnTimeoutFn>(
    read_turn: &Mutex<()>,
    inner: &NotifyingMutex<Option<Inner>>,
    timeout_micros: u64,
    mut poll_item: PollFn,
    on_timeout: OnTimeoutFn,
) -> Result<Option<Item>, NextOutcome<Item, Err>>
where
    PollFn: FnMut(&mut Inner, &mut Context<'_>) -> Poll<NextOutcome<Item, Err>>,
    OnTimeoutFn: FnOnce(TimeoutAction) -> bool,
{
    let deadline = Instant::now() + Duration::from_micros(timeout_micros);
    let Ok(_turn) = timeout_at(deadline, read_turn.lock()).await else {
        return Ok(None);
    };
    let mut notified = pin!(inner.released.notified());
    let read = timeout_at(
        deadline,
        poll_fn(|cx| {
            loop {
                let _: bool = notified.as_mut().enable();
                if let Ok(mut guard) = inner.try_lock_silent() {
                    let Some(target) = guard.as_mut() else {
                        return Poll::Ready(NextOutcome::Closed);
                    };
                    match poll_item(target, cx) {
                        Poll::Ready(outcome) => return Poll::Ready(outcome),
                        Poll::Pending => {
                            drop(guard);
                            if notified.as_mut().poll(cx).is_ready() {
                                notified.set(inner.released.notified());
                                continue;
                            }
                            return Poll::Pending;
                        }
                    }
                }
                ready!(notified.as_mut().poll(cx));
                notified.set(inner.released.notified());
            }
        }),
    )
    .await;
    match read {
        Ok(NextOutcome::Item(item)) => Ok(Some(item)),
        Ok(NextOutcome::ReadError(error)) => Err(NextOutcome::ReadError(error)),
        Ok(NextOutcome::Closed) => Err(NextOutcome::Closed),
        Err(_) => {
            let action = if timeout_micros == 0 {
                TimeoutAction::KeepDemand
            } else {
                TimeoutAction::EndWait
            };
            if on_timeout(action) {
                Ok(None)
            } else {
                Err(NextOutcome::Closed)
            }
        }
    }
}

/// The C++ handle of a reader.
///
/// `commit` and `mark` hold a read lock on `state` through completion so they never block behind
/// `next` or `seek`, while `close` takes a write lock on `state` to drain admitted commits and
/// marks, serialize concurrent `close` calls, and drop every retained handle on exit. `next`
/// releases `inner` while waiting and ends `OnRead` demand on timeout via `wait_handle` without
/// reacquiring `inner`.
pub struct PartitionReader {
    state: RwLock<Option<PartitionReaderState>>,
    wait_handle: StdMutex<Option<PartitionReaderState>>,
    read_turn: Mutex<()>,
    inner: NotifyingMutex<Option<RustPartitionReader>>,
}

impl PartitionReader {
    pub(crate) fn new(reader: RustPartitionReader) -> Self {
        let state = reader.state();
        Self {
            wait_handle: StdMutex::new(Some(state.clone())),
            state: RwLock::new(Some(state)),
            read_turn: Mutex::new(()),
            inner: NotifyingMutex::new(Some(reader)),
        }
    }

    pub fn next(
        &self,
        timeout_micros: u64,
        error_info: &mut ffi::ReadErrorInfo,
    ) -> Result<Box<PolledBatch>, String> {
        *error_info = ffi::ReadErrorInfo::default();
        // Fast path: return an already-buffered batch without entering Tokio or creating a timer.
        if let Ok(_turn) = self.read_turn.try_lock()
            && let Ok(mut guard) = self.inner.try_lock_silent()
        {
            let Some(reader) = guard.as_mut() else {
                return Err(format!("Could not read messages: {CLOSED}"));
            };
            if let Some(ready) = reader.try_next_buffered() {
                return match ready {
                    Ok(batch) => Ok(Box::new(PolledBatch::new(batch))),
                    Err(error) => {
                        error_info.record(&error);
                        Err(format!("Could not read messages: {error}"))
                    }
                };
            }
        }
        // `timeout_at` panics when built outside a runtime, such as on the C++ caller thread.
        let outcome: Result<
            Option<RustPolledMessages>,
            NextOutcome<RustPolledMessages, ReadError>,
        > = RUNTIME.block_on(wait_next(
            &self.read_turn,
            &self.inner,
            timeout_micros,
            |reader, cx| match reader.poll_next(cx) {
                Poll::Ready(Ok(batch)) => Poll::Ready(NextOutcome::Item(batch)),
                Poll::Ready(Err(error)) => Poll::Ready(NextOutcome::ReadError(error)),
                Poll::Pending => Poll::Pending,
            },
            |action| {
                let handle = self
                    .wait_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                let Some(handle) = handle else {
                    return false;
                };
                if action == TimeoutAction::EndWait {
                    let _demanded = handle.end_wait();
                }
                true
            },
        ));
        match outcome {
            Ok(Some(batch)) => Ok(Box::new(PolledBatch::new(batch))),
            Ok(None) => Ok(Box::new(PolledBatch::empty())),
            Err(NextOutcome::ReadError(error)) => {
                error_info.record(&error);
                Err(format!("Could not read messages: {error}"))
            }
            Err(NextOutcome::Closed) => Err(format!("Could not read messages: {CLOSED}")),
            Err(NextOutcome::Item(_)) => unreachable!(),
        }
    }

    pub fn commit(
        &self,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        self.commit_within(checkpoint, WRITE_TIMEOUT, error_info)
    }

    fn commit_within(
        &self,
        checkpoint: &Checkpoint,
        timeout: Duration,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        RUNTIME.block_on(async {
            let deadline = Instant::now() + timeout;
            let state = read_lock_with_deadline(&self.state, deadline)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not commit checkpoint: {error}"))?;
            let Some(state_ref) = state.as_ref() else {
                return Err(format!("Could not commit checkpoint: {CLOSED}"));
            };
            // Keep `state` locked across the store so `close()` cannot overtake an admitted commit.
            let result = with_binary_deadline(deadline, state_ref.commit(checkpoint.0)).await;
            drop(state);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not commit checkpoint: {error}"))
        })
    }

    pub fn mark(
        &self,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let guard = self
            .state
            .try_read()
            .unwrap_or_else(|_| RUNTIME.block_on(self.state.read()));
        let Some(state) = guard.as_ref() else {
            return Err(format!("Could not mark checkpoint: {CLOSED}"));
        };
        // Keep `guard` held through `mark()` so `close()` cannot flush before the mark lands.
        let result = state.mark(checkpoint.0);
        drop(guard);
        result
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| format!("Could not mark checkpoint: {error}"))
    }

    pub fn seek(
        &self,
        partition_id: u32,
        start: ffi::PollingStrategy,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let start = RustPollingStrategy::try_from(start)
            .map_err(|error| format!("Could not seek partition {partition_id}: {error}"))?;
        self.set_position_within(partition_id, start, WRITE_TIMEOUT, error_info)
    }

    pub fn seek_to(
        &self,
        partition_id: u32,
        continuation: &Continuation,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        self.set_position_within(partition_id, continuation.0, WRITE_TIMEOUT, error_info)
    }

    fn set_position_within(
        &self,
        partition_id: u32,
        start: RustPollingStrategy,
        timeout: Duration,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        RUNTIME.block_on(async {
            let deadline = Instant::now() + timeout;
            let mut guard = self
                .inner
                .lock_with_deadline(deadline)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not seek partition {partition_id}: {error}"))?;
            let Some(reader) = guard.as_mut() else {
                return Err(format!("Could not seek partition {partition_id}: {CLOSED}"));
            };
            let result = with_binary_deadline(deadline, reader.seek(partition_id, start)).await;
            drop(guard);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not seek partition {partition_id}: {error}"))
        })
    }

    pub fn partitions(&self) -> Result<Vec<u32>, String> {
        let guard = self
            .state
            .try_read()
            .unwrap_or_else(|_| RUNTIME.block_on(self.state.read()));
        guard
            .as_ref()
            .map(PartitionReaderState::partitions)
            .ok_or_else(|| format!("Could not get the reader partitions: {CLOSED}"))
    }

    pub fn close(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        // Held until the shutdown ends, so admitted commits and marks finish first, retained
        // handles drop on every exit, and a concurrent close returns only after shutdown ends.
        RUNTIME.block_on(async {
            let mut state = self.state.write().await;
            let mut guard = self.inner.lock().await;
            drop(state.take());
            drop(
                self.wait_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take(),
            );
            let Some(reader) = guard.take() else {
                return Ok(());
            };
            drop(guard);
            let result = reader.close().await;
            drop(state);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not close reader: {error}"))
        })
    }
}

impl ffi::ReadErrorInfo {
    pub(crate) fn record(&mut self, error: &ReadError) {
        self.error.record(&error.error);
        self.has_partition_id = error.partition_id.is_some();
        self.partition_id = error.partition_id.unwrap_or_default();
        self.skip = error
            .skip
            .map(|skip| Box::new(Continuation(skip)))
            .into_iter()
            .collect();
        let lost = error.lost.as_ref().map(|lost| (*lost.start(), *lost.end()));
        self.has_lost = lost.is_some();
        (self.lost_first, self.lost_last) = lost.unwrap_or_default();
        self.revoked = error.revoked;
        self.has_first_missing = error.first_missing.is_some();
        self.first_missing = error.first_missing.unwrap_or_default();
        self.lasting_refusal = error.is_lasting_refusal();
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "tests inspect the final state and stop at the first broken assumption"
)]
mod tests {
    use super::*;
    use iggy::prelude::{Checkpoint as RustCheckpoint, IggyError, PartitionContext, PollingKind};
    use std::thread;

    const PARTITION: u32 = 1;
    const CONTEXT: PartitionContext = PartitionContext {
        incarnation: 3,
        owner_generation: 5,
        metadata_op: 7,
    };

    fn continuation_at(offset: u64) -> RustPollingStrategy {
        RustPollingStrategy::continuation(PARTITION, PollingKind::Offset, offset, CONTEXT)
    }

    fn closed_reader() -> PartitionReader {
        PartitionReader {
            state: RwLock::new(None),
            wait_handle: StdMutex::new(None),
            read_turn: Mutex::new(()),
            inner: NotifyingMutex::new(None),
        }
    }

    #[test]
    fn should_refuse_every_call_on_a_closed_reader_except_a_second_close() {
        let reader = closed_reader();
        let mut error_info = ffi::ErrorInfo::default();
        let mut read_error = ffi::ReadErrorInfo::default();
        let start = ffi::PollingStrategy {
            kind: "next".to_owned(),
            value: 0,
        };

        assert!(reader.next(0, &mut read_error).is_err());
        assert!(
            reader
                .commit(
                    &Checkpoint(RustCheckpoint::new(PARTITION, 0, CONTEXT)),
                    &mut error_info
                )
                .is_err()
        );
        assert!(
            reader
                .mark(
                    &Checkpoint(RustCheckpoint::new(PARTITION, 0, CONTEXT)),
                    &mut error_info
                )
                .is_err()
        );
        assert!(reader.seek(PARTITION, start, &mut error_info).is_err());
        assert!(
            reader
                .seek_to(
                    PARTITION,
                    &Continuation(continuation_at(0)),
                    &mut error_info
                )
                .is_err()
        );
        assert!(reader.partitions().is_err());

        error_info.record(&IggyError::InvalidCommand);
        assert_eq!(reader.close(&mut error_info), Ok(()));
        assert_eq!(
            error_info.code, 0,
            "close must clear the error of an earlier call"
        );
    }

    #[test]
    fn given_tiered_read_failure_when_recording_should_keep_its_code_and_kind() {
        let mut read_error = ffi::ReadErrorInfo::default();

        read_error.record(&ReadError::new(
            Some(PARTITION),
            IggyError::TieredReadFailed,
        ));

        assert_eq!(read_error.error.code, 96);
        assert_eq!(read_error.error.kind, "tiered_read_failed");
        assert!(!read_error.error.has_operation_id);
        assert!(!read_error.error.has_blocked_partition_id);
        assert!(read_error.has_partition_id);
        assert_eq!(read_error.partition_id, PARTITION);
        assert!(read_error.skip.is_empty());
    }

    #[test]
    fn given_reader_shared_by_threads_when_calling_should_serve_every_call() {
        const THREADS: usize = 4;
        let reader = closed_reader();

        thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    let mut error_info = ffi::ErrorInfo::default();
                    let mut read_error = ffi::ReadErrorInfo::default();
                    assert!(reader.next(0, &mut read_error).is_err());
                    assert!(
                        reader
                            .seek_to(
                                PARTITION,
                                &Continuation(continuation_at(0)),
                                &mut error_info
                            )
                            .is_err()
                    );
                    assert_eq!(reader.close(&mut error_info), Ok(()));
                });
            }
        });
    }

    #[test]
    fn should_record_the_skip_of_a_read_error_as_one_continuation() {
        let skip = continuation_at(5);
        let mut info = ffi::ReadErrorInfo::default();
        let mut undecoded = ReadError::new(Some(PARTITION), IggyError::CannotReadMessagePayload);
        undecoded.skip = Some(skip);

        info.record(&undecoded);
        assert!(info.has_partition_id);
        assert_eq!(info.partition_id, PARTITION);
        assert_eq!(
            info.skip
                .iter()
                .map(|continuation| continuation.0)
                .collect::<Vec<_>>(),
            [skip]
        );

        info.record(&ReadError::new(None, IggyError::ClientShutdown));
        assert!(!info.has_partition_id);
        assert!(
            info.skip.is_empty(),
            "a later error must not keep the skip of an earlier one"
        );
    }

    #[test]
    fn given_a_revoked_read_when_recording_should_distinguish_offset_zero_from_unknown() {
        let mut info = ffi::ReadErrorInfo::default();
        let mut read = ReadError::new(Some(PARTITION), IggyError::FetchProgressUncertain(42));
        read.revoked = true;
        read.first_missing = Some(0);
        info.record(&read);
        assert!(info.revoked);
        assert!(info.has_first_missing);
        assert_eq!(info.first_missing, 0);
        info.record(&ReadError::new(None, IggyError::ClientShutdown));
        assert!(!info.revoked);
        assert!(!info.has_first_missing);
    }

    #[test]
    fn should_record_the_first_and_last_offset_of_a_lost_range() {
        const FIRST: u64 = 4;
        const LAST: u64 = 9;
        const OPERATION: u64 = 42;
        let mut info = ffi::ReadErrorInfo::default();
        let mut lost = ReadError::new(
            Some(PARTITION),
            IggyError::FetchProgressUncertain(OPERATION),
        );
        lost.lost = Some(FIRST..=LAST);

        info.record(&lost);
        assert!(info.has_lost);
        assert!(info.skip.is_empty());
        assert_eq!((info.lost_first, info.lost_last), (FIRST, LAST));

        info.record(&ReadError::new(Some(PARTITION), IggyError::ClientShutdown));
        assert!(
            !info.has_lost,
            "a later error must not keep the lost range of an earlier one"
        );
        assert_eq!((info.lost_first, info.lost_last), (0, 0));
    }

    #[test]
    fn given_a_read_error_of_a_lasting_refusal_when_recording_should_flag_only_the_stop() {
        let mut info = ffi::ReadErrorInfo::default();
        // The flagged error goes first, so each later one must also clear the flag.
        for (partition_id, error, flagged) in [
            (Some(PARTITION), IggyError::Unauthorized, true),
            (None, IggyError::Unauthorized, false),
            (Some(PARTITION), IggyError::HistoryUnavailable, false),
        ] {
            info.record(&ReadError::new(partition_id, error));

            assert_eq!(info.lasting_refusal, flagged);
        }
    }

    #[test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "test holds the write lock across the sleep to exercise deadline expiration"
    )]
    fn given_a_held_close_lock_when_commit_runs_should_expire_at_the_commit_deadline() {
        let reader = std::sync::Arc::new(closed_reader());
        let state_guard = RUNTIME.block_on(reader.state.write());
        let reader_for_commit = std::sync::Arc::clone(&reader);
        let started = std::time::Instant::now();
        let handle = thread::spawn(move || {
            let mut info = ffi::ErrorInfo::default();
            let result = reader_for_commit.commit_within(
                &Checkpoint(RustCheckpoint::new(PARTITION, 0, CONTEXT)),
                Duration::from_millis(60),
                &mut info,
            );
            (result, info, started.elapsed())
        });
        thread::sleep(Duration::from_millis(200));
        drop(state_guard);
        let (result, info, elapsed) = handle.join().unwrap();
        assert!(result.is_err());
        assert_eq!(info.kind, "transient_not_accepted");
        assert!(
            elapsed < Duration::from_millis(150),
            "commit must expire at its deadline while state is write-locked, took {elapsed:?}"
        );
    }

    #[test]
    fn given_a_held_reader_lock_when_commit_runs_should_not_wait_behind_it() {
        let reader = std::sync::Arc::new(closed_reader());
        let guard = RUNTIME.block_on(reader.inner.lock());
        let reader_for_commit = std::sync::Arc::clone(&reader);
        let started = std::time::Instant::now();
        let handle = thread::spawn(move || {
            let mut info = ffi::ErrorInfo::default();
            assert!(
                reader_for_commit
                    .commit(
                        &Checkpoint(RustCheckpoint::new(PARTITION, 0, CONTEXT)),
                        &mut info,
                    )
                    .is_err()
            );
            started.elapsed()
        });
        thread::sleep(Duration::from_millis(200));
        drop(guard);
        let elapsed = handle.join().unwrap();
        assert!(
            elapsed < Duration::from_millis(100),
            "commit waited {elapsed:?} behind the reader lock"
        );
    }

    #[test]
    fn given_a_held_reader_lock_when_seek_starts_should_count_deadline_from_call_start() {
        let reader = std::sync::Arc::new(closed_reader());
        let guard = RUNTIME.block_on(reader.inner.lock());
        let reader_for_seek = std::sync::Arc::clone(&reader);
        let started = std::time::Instant::now();
        let handle = thread::spawn(move || {
            let mut info = ffi::ErrorInfo::default();
            let result = reader_for_seek.set_position_within(
                PARTITION,
                RustPollingStrategy::next(),
                Duration::from_millis(60),
                &mut info,
            );
            (result, info, started.elapsed())
        });
        thread::sleep(Duration::from_millis(200));
        drop(guard);
        let (result, info, elapsed) = handle.join().unwrap();
        assert!(result.is_err());
        assert_eq!(info.kind, "transient_not_accepted");
        assert!(
            elapsed < Duration::from_millis(150),
            "seek must expire before the lock is released, took {elapsed:?}"
        );
    }

    #[test]
    fn given_an_in_flight_close_when_a_second_close_runs_should_wait_until_the_first_finishes() {
        let reader = std::sync::Arc::new(closed_reader());
        let reader_for_second = std::sync::Arc::clone(&reader);
        let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished_flag = std::sync::Arc::clone(&finished);
        let handle = {
            let state_guard = RUNTIME.block_on(reader.state.write());
            let handle = thread::spawn(move || {
                let mut info = ffi::ErrorInfo::default();
                let res = reader_for_second.close(&mut info);
                finished_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                res
            });
            thread::sleep(Duration::from_millis(80));
            assert!(
                !finished.load(std::sync::atomic::Ordering::SeqCst),
                "second close must not return while the first close holds the close lock"
            );
            drop(state_guard);
            handle
        };
        drop(reader);
        assert_eq!(handle.join().unwrap(), Ok(()));
    }

    /// Minimal scripted HTTP/1.1 server for deterministic gated bridge tests.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "tests intentionally hold locks across threads to synchronize interleavings"
    )]
    mod gated {
        use super::*;
        use crate::client::Client;
        use iggy::prelude::{
            ClientWrapper, CommitAfter, CommitPolicy, Consumer, HttpClient, HttpClientConfig,
            Identifier, IggyClient, IggyMessage, PollOptions,
        };
        use std::collections::VecDeque;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex as StdMutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        struct ScriptedReply {
            status: u16,
            body: String,
            for_put: bool,
            gate: Option<oneshot::Receiver<()>>,
            arrived: Option<oneshot::Sender<String>>,
        }

        impl ScriptedReply {
            fn ok_json(body: String) -> Self {
                Self {
                    status: 200,
                    body,
                    for_put: false,
                    gate: None,
                    arrived: None,
                }
            }

            fn no_content() -> Self {
                Self {
                    status: 204,
                    body: String::new(),
                    for_put: true,
                    gate: None,
                    arrived: None,
                }
            }

            fn gated_no_content(
                arrived: oneshot::Sender<String>,
                gate: oneshot::Receiver<()>,
            ) -> Self {
                Self {
                    status: 204,
                    body: String::new(),
                    for_put: true,
                    gate: Some(gate),
                    arrived: Some(arrived),
                }
            }

            fn gated_error(
                status: u16,
                arrived: oneshot::Sender<String>,
                gate: oneshot::Receiver<()>,
            ) -> Self {
                Self {
                    status,
                    body: r#"{"id":1,"code":"error","reason":"forced close error","field":null}"#
                        .to_owned(),
                    for_put: true,
                    gate: Some(gate),
                    arrived: Some(arrived),
                }
            }

            fn gated_json(
                body: String,
                arrived: oneshot::Sender<String>,
                gate: oneshot::Receiver<()>,
            ) -> Self {
                Self {
                    status: 200,
                    body,
                    for_put: false,
                    gate: Some(gate),
                    arrived: Some(arrived),
                }
            }
        }

        struct MockHttp {
            url: String,
            requests: Arc<StdMutex<Vec<(String, String)>>>,
            task: tokio::task::JoinHandle<()>,
        }

        impl MockHttp {
            fn start(replies: Vec<ScriptedReply>) -> Self {
                let requests = Arc::new(StdMutex::new(Vec::new()));
                let requests_bg = Arc::clone(&requests);
                let get_queue = Arc::new(tokio::sync::Mutex::new(VecDeque::new()));
                let put_queue = Arc::new(tokio::sync::Mutex::new(VecDeque::new()));
                for reply in replies {
                    if reply.for_put {
                        put_queue.blocking_lock().push_back(reply);
                    } else {
                        get_queue.blocking_lock().push_back(reply);
                    }
                }
                let (addr, task) = RUNTIME.block_on(async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let addr = listener.local_addr().unwrap();
                    let task = tokio::spawn(async move {
                        while let Ok((mut stream, _)) = listener.accept().await {
                            let get_queue = Arc::clone(&get_queue);
                            let put_queue = Arc::clone(&put_queue);
                            let requests_bg = Arc::clone(&requests_bg);
                            tokio::spawn(async move {
                                let mut buf = Vec::new();
                                let mut chunk = [0u8; 4096];
                                let header_end = loop {
                                    let Ok(n) = stream.read(&mut chunk).await else {
                                        return;
                                    };
                                    if n == 0 {
                                        return;
                                    }
                                    buf.extend_from_slice(&chunk[..n]);
                                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                                    {
                                        break pos + 4;
                                    }
                                };
                                let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                                let line = head.lines().next().unwrap_or_default().to_owned();
                                let content_len = head
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.eq_ignore_ascii_case("content-length")
                                            .then(|| v.trim().parse::<usize>().ok())
                                            .flatten()
                                    })
                                    .unwrap_or(0);
                                while buf.len() < header_end + content_len {
                                    let Ok(n) = stream.read(&mut chunk).await else {
                                        return;
                                    };
                                    if n == 0 {
                                        break;
                                    }
                                    buf.extend_from_slice(&chunk[..n]);
                                }
                                let body = String::from_utf8_lossy(
                                    &buf[header_end..buf.len().min(header_end + content_len)],
                                )
                                .into_owned();
                                requests_bg.lock().unwrap().push((line.clone(), body.clone()));
                                let reply = if line.starts_with("PUT ") {
                                    put_queue.lock().await.pop_front().unwrap_or_else(ScriptedReply::no_content)
                                } else {
                                    get_queue.lock().await.pop_front().unwrap_or_else(|| {
                                        ScriptedReply::ok_json(batch_json(0, &[]))
                                    })
                                };
                                if let Some(arrived) = reply.arrived {
                                    let _: Option<()> =
                                        arrived.send(format!("{line}|{body}")).ok();
                                }
                                if let Some(gate) = reply.gate {
                                    let _: Option<()> = gate.await.ok();
                                }
                                let reason = match reply.status {
                                    200 => "OK",
                                    204 => "No Content",
                                    _ => "Error",
                                };
                                let response = format!(
                                    "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    reply.status,
                                    reply.body.len(),
                                    reply.body
                                );
                                let _: Option<()> = stream.write_all(response.as_bytes()).await.ok();
                                let _: Option<()> = stream.shutdown().await.ok();
                            });
                        }
                    });
                    (addr, task)
                });
                Self {
                    url: format!("http://{addr}"),
                    requests,
                    task,
                }
            }

            fn client(&self) -> IggyClient {
                let http = HttpClient::create(Arc::new(HttpClientConfig {
                    api_url: self.url.clone(),
                    jwt: Some("token".to_owned()),
                    retries: 0,
                    ..Default::default()
                }))
                .unwrap();
                IggyClient::new(ClientWrapper::Http(http))
            }

            fn requests(&self) -> Vec<(String, String)> {
                self.requests.lock().unwrap().clone()
            }
        }

        impl Drop for MockHttp {
            fn drop(&mut self) {
                self.task.abort();
            }
        }

        fn batch_json(partition_id: u32, offsets: &[u64]) -> String {
            let messages: Vec<IggyMessage> = offsets
                .iter()
                .map(|&offset| {
                    let mut msg = IggyMessage::builder()
                        .payload(bytes::Bytes::from_static(b"hello"))
                        .build()
                        .unwrap();
                    msg.header.offset = offset;
                    msg
                })
                .collect();
            let current = offsets.last().copied().unwrap_or(0);
            let polled = RustPolledMessages::new(
                PartitionContext::default(),
                partition_id,
                current,
                u32::try_from(messages.len()).unwrap(),
                messages,
            );
            serde_json::to_string(&polled).unwrap()
        }

        fn build_http_reader(client: &IggyClient, policy: CommitPolicy) -> PartitionReader {
            let stream = Identifier::numeric(1).unwrap();
            let topic = Identifier::numeric(1).unwrap();
            let consumer = Consumer::new(Identifier::numeric(1).unwrap());
            let options = PollOptions {
                commit: policy,
                ..PollOptions::default()
            };
            let reader = RUNTIME
                .block_on(
                    client
                        .reader(&stream, &topic, &consumer)
                        .partitions([0])
                        .options(options)
                        .build(),
                )
                .unwrap();
            PartitionReader::new(reader)
        }

        #[test]
        fn given_an_admitted_manual_commit_when_close_runs_should_wait_before_returning() {
            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = MockHttp::start(vec![
                ScriptedReply::ok_json(batch_json(0, &[0])),
                ScriptedReply::gated_no_content(arrived_tx, release_rx),
            ]);
            let client = server.client();
            let reader = Arc::new(build_http_reader(&client, CommitPolicy::Manual));
            let mut read_err = ffi::ReadErrorInfo::default();
            let batch = reader.next(5_000_000, &mut read_err).unwrap();
            let checkpoint = batch.checkpoint().unwrap();

            let reader_commit = Arc::clone(&reader);
            let commit_done = Arc::new(AtomicBool::new(false));
            let commit_done_t = Arc::clone(&commit_done);
            let commit_thread = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                let res = reader_commit.commit(&checkpoint, &mut err);
                commit_done_t.store(true, Ordering::SeqCst);
                res
            });
            // Wait until the manual commit PUT has reached the server.
            let arrived = RUNTIME.block_on(arrived_rx).unwrap();
            assert!(arrived.starts_with("PUT "), "{arrived}");

            let reader_close = Arc::clone(&reader);
            let close_done = Arc::new(AtomicBool::new(false));
            let close_done_t = Arc::clone(&close_done);
            let close_thread = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                let res = reader_close.close(&mut err);
                close_done_t.store(true, Ordering::SeqCst);
                res
            });
            thread::sleep(Duration::from_millis(80));
            assert!(
                !close_done.load(Ordering::SeqCst),
                "close must wait for the admitted manual commit to finish"
            );

            assert!(release_tx.send(()).is_ok());
            assert_eq!(commit_thread.join().unwrap(), Ok(()));
            assert_eq!(close_thread.join().unwrap(), Ok(()));
            assert!(commit_done.load(Ordering::SeqCst));
            assert!(close_done.load(Ordering::SeqCst));

            // After close, any further commit on the old reader is refused.
            let mut err = ffi::ErrorInfo::default();
            assert!(
                reader
                    .commit(&batch.checkpoint().unwrap(), &mut err)
                    .is_err()
            );
        }

        #[test]
        fn given_a_racing_mark_and_close_when_mark_is_admitted_should_include_it_in_final_flush() {
            for _ in 0..24 {
                let server = MockHttp::start(vec![
                    ScriptedReply::ok_json(batch_json(0, &[0])),
                    ScriptedReply::no_content(),
                ]);
                let client = server.client();
                let auto = iggy::prelude::AutoCommit {
                    after: CommitAfter::Marked,
                    ..Default::default()
                };
                let reader = Arc::new(build_http_reader(&client, CommitPolicy::Auto(auto)));
                let mut read_err = ffi::ReadErrorInfo::default();
                let batch = reader.next(5_000_000, &mut read_err).unwrap();
                let checkpoint = batch.checkpoint().unwrap();

                let barrier = Arc::new(std::sync::Barrier::new(2));
                let reader_mark = Arc::clone(&reader);
                let barrier_mark = Arc::clone(&barrier);
                let mark_thread = thread::spawn(move || {
                    let mut err = ffi::ErrorInfo::default();
                    let _: std::sync::BarrierWaitResult = barrier_mark.wait();
                    reader_mark.mark(&checkpoint, &mut err)
                });
                let reader_close = Arc::clone(&reader);
                let barrier_close = Arc::clone(&barrier);
                let close_thread = thread::spawn(move || {
                    let mut err = ffi::ErrorInfo::default();
                    let _: std::sync::BarrierWaitResult = barrier_close.wait();
                    reader_close.close(&mut err)
                });

                let mark_res = mark_thread.join().unwrap();
                assert_eq!(close_thread.join().unwrap(), Ok(()));
                let puts: Vec<_> = server
                    .requests()
                    .into_iter()
                    .filter(|(line, _)| line.starts_with("PUT "))
                    .collect();
                if mark_res.is_ok() {
                    assert_eq!(
                        puts.len(),
                        1,
                        "final flush must persist every admitted mark(): {puts:?}"
                    );
                    assert!(puts[0].1.contains("\"offset\":0"), "{:?}", puts[0]);
                } else {
                    assert!(
                        puts.is_empty(),
                        "rejected mark after close must not be flushed: {puts:?}"
                    );
                }
            }
            // Also verify that mark() queues behind a close() waiting on another admitted read
            // guard (an in-flight commit) and sees Closed instead of slipping past close().
            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = MockHttp::start(vec![
                ScriptedReply::ok_json(batch_json(0, &[0, 1])),
                ScriptedReply::gated_no_content(arrived_tx, release_rx),
                ScriptedReply::no_content(),
            ]);
            let client = server.client();
            let auto = iggy::prelude::AutoCommit {
                after: CommitAfter::Marked,
                ..Default::default()
            };
            let reader = Arc::new(build_http_reader(&client, CommitPolicy::Auto(auto)));
            let mut read_err = ffi::ReadErrorInfo::default();
            let batch = reader.next(5_000_000, &mut read_err).unwrap();
            let cp = batch.checkpoint().unwrap();

            let reader_commit = Arc::clone(&reader);
            let cp_commit = batch.checkpoint().unwrap();
            let commit_thread = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                reader_commit.commit(&cp_commit, &mut err)
            });
            let arrived = RUNTIME.block_on(arrived_rx).unwrap();
            assert!(arrived.starts_with("PUT "), "{arrived}");

            let reader_close = Arc::clone(&reader);
            let close_thread = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                reader_close.close(&mut err)
            });
            thread::sleep(Duration::from_millis(40));

            let reader_mark = Arc::clone(&reader);
            let mark_thread = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                reader_mark.mark(&cp, &mut err)
            });
            thread::sleep(Duration::from_millis(40));
            assert!(release_tx.send(()).is_ok());

            assert_eq!(commit_thread.join().unwrap(), Ok(()));
            assert_eq!(close_thread.join().unwrap(), Ok(()));
            assert!(
                mark_thread.join().unwrap().is_err(),
                "mark() queued behind close() must observe the closed reader"
            );
        }

        #[test]
        fn given_a_delayed_http_on_read_poll_when_cancelled_should_keep_committed_batch() {
            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = MockHttp::start(vec![ScriptedReply::gated_json(
                batch_json(0, &[0, 1]),
                arrived_tx,
                release_rx,
            )]);
            let client = Client::from_test_client(server.client(), false);
            let id = |n: u32| ffi::Identifier {
                kind: "numeric".to_owned(),
                length: 4,
                value: n.to_le_bytes().to_vec(),
            };
            let stream = id(1);
            let topic = id(1);
            let consumer = ffi::Consumer {
                kind: ffi::ConsumerKind::Consumer,
                id: id(1),
            };
            let strategy = ffi::PollingStrategy {
                kind: "next".to_owned(),
                value: 0,
            };
            let mut options = crate::default_poll_options();
            options.count = 2;
            options.commit = ffi::CommitPolicy::OnRead;
            options.max_wait_micros = 5_000_000;
            let poll = Arc::new(
                client
                    .start_poll_messages(stream, topic, 0, consumer, strategy, options)
                    .unwrap(),
            );

            // Wait until the server has received the committing HTTP POST (and committed).
            let arrived = RUNTIME.block_on(arrived_rx).unwrap();
            assert!(arrived.starts_with("POST "), "{arrived}");

            // Cancel while the HTTP response is delayed, then release the committed response.
            let poll_cancel = Arc::clone(&poll);
            let cancel_thread = thread::spawn(move || poll_cancel.cancel());
            thread::sleep(Duration::from_millis(50));
            assert!(release_tx.send(()).is_ok());
            cancel_thread.join().unwrap();

            let mut err = ffi::ErrorInfo::default();
            let batch = poll.wait(5_000_000, &mut err).expect(
                "Wait() must deliver the committed HTTP OnRead batch instead of discarding it",
            );
            assert!(batch.is_present());
            assert_eq!(batch.len(), 2);
        }

        #[test]
        fn given_a_released_notifying_mutex_when_wait_next_parks_should_wake_without_missed_notification()
         {
            let read_turn = Arc::new(Mutex::new(()));
            let inner = Arc::new(NotifyingMutex::new(Some(42_u32)));
            let guard = RUNTIME.block_on(inner.lock());

            let turn_t = Arc::clone(&read_turn);
            let inner_t = Arc::clone(&inner);
            let started = std::time::Instant::now();
            let waiter = thread::spawn(move || {
                let res: Result<Option<u32>, NextOutcome<u32, ()>> = RUNTIME.block_on(wait_next(
                    &turn_t,
                    &inner_t,
                    5_000_000,
                    |val, _cx| Poll::Ready(NextOutcome::Item(*val)),
                    |_| true,
                ));
                (res, started.elapsed())
            });
            // Let waiter enter poll_fn, fail try_lock_silent(), and park on released.notified().
            thread::sleep(Duration::from_millis(40));
            drop(guard);

            let (res, elapsed) = waiter.join().unwrap();
            assert_eq!(res.ok(), Some(Some(42)));
            assert!(
                elapsed < Duration::from_millis(500),
                "wait_next missed wakeup and slept until timeout: {elapsed:?}"
            );
        }

        #[test]
        fn given_an_on_read_next_that_set_demand_when_timed_out_while_inner_is_held_should_end_demand_promptly()
         {
            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = MockHttp::start(vec![
                ScriptedReply::ok_json(batch_json(0, &[0])),
                ScriptedReply::gated_json(batch_json(0, &[]), arrived_tx, release_rx),
            ]);
            let client = server.client();
            let reader = Arc::new(build_http_reader(&client, CommitPolicy::OnRead));

            let reader_next = Arc::clone(&reader);
            let started = std::time::Instant::now();
            let next_thread = thread::spawn(move || {
                let mut err = ffi::ReadErrorInfo::default();
                let res = reader_next.next(150_000, &mut err);
                (res, started.elapsed())
            });
            // Wait until next() has run poll_next(), set OnRead demand, released `inner`, and the
            // worker has dispatched its first committing POST.
            let arrived = RUNTIME.block_on(arrived_rx).unwrap();
            assert!(arrived.starts_with("POST "), "{arrived}");

            // Simulate a slow Seek() holding `inner` while Next() times out.
            let inner_guard = RUNTIME.block_on(reader.inner.lock());
            let (res, elapsed) = next_thread.join().unwrap();
            let batch = res.expect("timed-out Next() must return empty batch");
            assert!(!batch.is_present());
            assert!(
                elapsed < Duration::from_millis(500),
                "Next() timeout waited behind held inner lock: {elapsed:?}"
            );

            // Release the first empty reply and inner lock; because end_wait() cleared demand, no
            // second committing POST may be sent after the timeout.
            assert!(release_tx.send(()).is_ok());
            drop(inner_guard);
            thread::sleep(Duration::from_millis(120));
            let posts: Vec<_> = server
                .requests()
                .into_iter()
                .filter(|(line, _)| line.starts_with("POST "))
                .collect();
            assert_eq!(
                posts.len(),
                1,
                "no committing POST may follow a timed-out OnRead Next(): {posts:?}"
            );
        }

        #[test]
        fn given_an_on_read_reader_when_next_zero_times_out_should_keep_demand_for_next_call() {
            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = MockHttp::start(vec![
                ScriptedReply::ok_json(batch_json(0, &[0])),
                ScriptedReply::gated_json(batch_json(0, &[0]), arrived_tx, release_rx),
            ]);
            let client = server.client();
            let reader = build_http_reader(&client, CommitPolicy::OnRead);

            let mut err = ffi::ReadErrorInfo::default();
            let first = reader.next(0, &mut err).unwrap();
            assert!(!first.is_present());

            // Demand stayed set across Next(0), so the worker starts the committing POST.
            let arrived = RUNTIME.block_on(arrived_rx).unwrap();
            assert!(arrived.starts_with("POST "), "{arrived}");
            assert!(release_tx.send(()).is_ok());

            let second = reader.next(5_000_000, &mut err).unwrap();
            assert!(second.is_present());
            assert_eq!(second.len(), 1);
        }

        #[test]
        fn given_concurrent_close_calls_when_first_fails_should_wait_and_drop_retained_state() {
            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = MockHttp::start(vec![
                ScriptedReply::ok_json(batch_json(0, &[0])),
                ScriptedReply::gated_error(500, arrived_tx, release_rx),
            ]);
            let client = server.client();
            let auto = iggy::prelude::AutoCommit {
                after: CommitAfter::Delivery,
                ..Default::default()
            };
            let reader = Arc::new(build_http_reader(&client, CommitPolicy::Auto(auto)));
            drop(client);
            let mut read_err = ffi::ReadErrorInfo::default();
            assert_eq!(reader.next(5_000_000, &mut read_err).unwrap().len(), 1);

            let done_count = Arc::new(AtomicUsize::new(0));
            let r1 = Arc::clone(&reader);
            let d1 = Arc::clone(&done_count);
            let t1 = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                let res = r1.close(&mut err);
                d1.fetch_add(1, Ordering::SeqCst);
                res
            });
            // Wait until the first close's final flush PUT hits the gated server.
            let arrived = RUNTIME.block_on(arrived_rx).unwrap();
            assert!(arrived.starts_with("PUT "), "{arrived}");

            let r2 = Arc::clone(&reader);
            let d2 = Arc::clone(&done_count);
            let t2 = thread::spawn(move || {
                let mut err = ffi::ErrorInfo::default();
                let res = r2.close(&mut err);
                d2.fetch_add(1, Ordering::SeqCst);
                res
            });
            thread::sleep(Duration::from_millis(80));
            assert_eq!(
                done_count.load(Ordering::SeqCst),
                0,
                "neither concurrent close may return while shutdown is gated"
            );

            assert!(release_tx.send(()).is_ok());
            let res1 = t1.join().unwrap();
            let res2 = t2.join().unwrap();
            assert!(res1.is_err(), "first close must surface the flush error");
            assert_eq!(
                res2,
                Ok(()),
                "second close must return Ok(()) after waiting for the failed first close"
            );

            // Even after an error exit, all retained handles are dropped while `reader` lives.
            assert!(RUNTIME.block_on(reader.state.read()).is_none());
            assert!(reader.wait_handle.lock().unwrap().is_none());
            assert!(RUNTIME.block_on(reader.inner.lock()).is_none());
        }
    }
}
