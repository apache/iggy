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

use std::sync::{Mutex as StdMutex, PoisonError};
use std::task::Poll;

use futures::StreamExt;
use iggy::prelude::{
    IggyConsumer as RustIggyConsumer, IggyConsumerState, PartitionReaderState,
    PollingStrategy as RustPollingStrategy, ReadError, ReceivedMessage,
};
use iggy_common::with_binary_deadline;
use tokio::sync::{Mutex, RwLock};
use tokio::time::Instant;

use crate::{
    RUNTIME, ffi,
    messages::{Checkpoint, Continuation, ReceivedMessageHandle},
    reader::{
        NextOutcome, NotifyingMutex, TimeoutAction, WRITE_TIMEOUT, read_lock_with_deadline,
        wait_next,
    },
};

const CLOSED: &str = "the consumer is closed";

enum WaitState {
    Open(Option<PartitionReaderState>),
    Closed,
}

/// The C++ handle of a consumer.
///
/// Uses the same lock pattern as [`crate::reader::PartitionReader`]: `commit` and `mark` hold a
/// read lock on `state` through completion so they never block behind `next` or `seek`, `next`
/// releases `inner` while waiting and ends `OnRead` demand on timeout via `wait_handle`, and
/// `close` takes a write lock on `state` to drain admitted commits and marks and drop every
/// retained handle on exit.
pub struct IggyConsumer {
    state: RwLock<Option<IggyConsumerState>>,
    wait_handle: StdMutex<WaitState>,
    read_turn: Mutex<()>,
    inner: NotifyingMutex<Option<RustIggyConsumer>>,
}

impl IggyConsumer {
    pub(crate) fn new(consumer: RustIggyConsumer) -> Self {
        let state = consumer.state();
        let reader_state = consumer.reader_state();
        Self {
            state: RwLock::new(Some(state)),
            wait_handle: StdMutex::new(WaitState::Open(reader_state)),
            read_turn: Mutex::new(()),
            inner: NotifyingMutex::new(Some(consumer)),
        }
    }

    pub fn next(
        &self,
        timeout_micros: u64,
        info: &mut ffi::ReceivedMessageInfo,
        error_info: &mut ffi::ReadErrorInfo,
    ) -> Result<Box<ReceivedMessageHandle>, String> {
        *info = ffi::ReceivedMessageInfo::default();
        *error_info = ffi::ReadErrorInfo::default();
        // Fast path: yield an already-buffered message synchronously without entering Tokio.
        if let Ok(_turn) = self.read_turn.try_lock()
            && let Ok(mut guard) = self.inner.try_lock_silent()
        {
            let Some(consumer) = guard.as_mut() else {
                return Err(format!("Could not consume a message: {CLOSED}"));
            };
            if let Some(received) = consumer.try_next_buffered() {
                let handle = ReceivedMessageHandle::new(received);
                info.present = true;
                info.partition_id = handle.partition_id();
                info.current_offset = handle.current_offset();
                info.header = handle.header();
                return Ok(Box::new(handle));
            }
        }
        // `timeout_at` is built inside `block_on`, see the reader.
        let outcome: Result<Option<ReceivedMessage>, NextOutcome<ReceivedMessage, ReadError>> =
            RUNTIME.block_on(wait_next(
                &self.read_turn,
                &self.inner,
                timeout_micros,
                |consumer, cx| match consumer.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(message))) => Poll::Ready(NextOutcome::Item(message)),
                    Poll::Ready(Some(Err(error))) => Poll::Ready(NextOutcome::ReadError(error)),
                    Poll::Ready(None) => Poll::Ready(NextOutcome::Closed),
                    Poll::Pending => Poll::Pending,
                },
                |action| {
                    let reader_state = {
                        let guard = self
                            .wait_handle
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        match &*guard {
                            WaitState::Open(reader_state) => Some(reader_state.clone()),
                            WaitState::Closed => None,
                        }
                    };
                    let Some(reader_state) = reader_state else {
                        return false;
                    };
                    if action == TimeoutAction::EndWait
                        && let Some(reader_state) = reader_state
                    {
                        let _demanded = reader_state.end_wait();
                    }
                    true
                },
            ));
        match outcome {
            Ok(Some(received)) => {
                let handle = ReceivedMessageHandle::new(received);
                info.present = true;
                info.partition_id = handle.partition_id();
                info.current_offset = handle.current_offset();
                info.header = handle.header();
                Ok(Box::new(handle))
            }
            Ok(None) => Ok(Box::new(ReceivedMessageHandle::empty())),
            Err(NextOutcome::ReadError(error)) => {
                error_info.record(&error);
                Err(format!("Could not consume a message: {error}"))
            }
            Err(NextOutcome::Closed) => Err(format!("Could not consume a message: {CLOSED}")),
            Err(NextOutcome::Item(_)) => unreachable!(),
        }
    }

    pub fn commit(
        &self,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let deadline = Instant::now() + WRITE_TIMEOUT;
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
        self.set_position(partition_id, start, error_info)
    }

    pub fn seek_to(
        &self,
        partition_id: u32,
        continuation: &Continuation,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        self.set_position(partition_id, continuation.0, error_info)
    }

    fn set_position(
        &self,
        partition_id: u32,
        start: RustPollingStrategy,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        RUNTIME.block_on(async {
            let deadline = Instant::now() + WRITE_TIMEOUT;
            let mut guard = self
                .inner
                .lock_with_deadline(deadline)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not seek partition {partition_id}: {error}"))?;
            let Some(consumer) = guard.as_mut() else {
                return Err(format!("Could not seek partition {partition_id}: {CLOSED}"));
            };
            let result = with_binary_deadline(deadline, consumer.seek(partition_id, start)).await;
            drop(guard);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not seek partition {partition_id}: {error}"))
        })
    }

    pub fn close(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        // Held until the shutdown ends, so admitted commits and marks finish first, retained
        // handles drop on every exit, and a concurrent close returns only after shutdown ends.
        RUNTIME.block_on(async {
            let mut state = self.state.write().await;
            let mut guard = self.inner.lock().await;
            drop(state.take());
            *self
                .wait_handle
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = WaitState::Closed;
            let Some(mut consumer) = guard.take() else {
                return Ok(());
            };
            drop(guard);
            let result = consumer.shutdown().await;
            drop(state);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not close consumer: {error}"))
        })
    }
}
