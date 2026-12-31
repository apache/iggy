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
    GeoOrigin as RustGeoOrigin, GeoReadError, GeoReceivedMessage, GeoSources, GeoWaitHandle,
    IggyGeoConsumer as RustIggyGeoConsumer, PollingStrategy as RustPollingStrategy,
};
use iggy_common::with_binary_deadline;
use tokio::sync::{Mutex, RwLock};
use tokio::time::Instant;

use crate::{
    RUNTIME, ffi,
    messages::{Checkpoint, Continuation, GeoReceivedMessageHandle},
    reader::{
        NextOutcome, NotifyingMutex, TimeoutAction, WRITE_TIMEOUT, read_lock_with_deadline,
        wait_next,
    },
};

const CLOSED: &str = "the geo consumer is closed";

/// The bridge has no constructor for it, so C++ gets one only from a message or a read error.
pub struct GeoOrigin(RustGeoOrigin);

impl GeoOrigin {
    pub(crate) const fn new(origin: RustGeoOrigin) -> Self {
        Self(origin)
    }

    pub const fn is_local(&self) -> bool {
        self.0.is_local()
    }

    pub fn name(&self) -> &str {
        self.0.name().unwrap_or_default()
    }

    pub fn copy(&self) -> Box<Self> {
        Box::new(Self(self.0.clone()))
    }

    pub fn equals(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

/// The C++ handle of a geo consumer.
///
/// Uses the same lock pattern as [`crate::reader::PartitionReader`]: `next` releases `inner`
/// while waiting and ends `OnRead` demand on timeout via `wait_handle`, `commit` keeps the
/// close read guard across its `'static` future while releasing `inner` before network I/O,
/// `mark` holds the close read guard through the SDK call, and `close` takes a write lock on
/// `state` to drain admitted commits and marks and drop retained handles on exit.
pub struct GeoConsumer {
    state: RwLock<Option<()>>,
    wait_handle: StdMutex<Option<GeoWaitHandle>>,
    read_turn: Mutex<()>,
    inner: NotifyingMutex<Option<RustIggyGeoConsumer>>,
}

impl GeoConsumer {
    pub(crate) fn new(consumer: RustIggyGeoConsumer) -> Self {
        let wait_handle = consumer.wait_handle();
        Self {
            state: RwLock::new(Some(())),
            wait_handle: StdMutex::new(Some(wait_handle)),
            read_turn: Mutex::new(()),
            inner: NotifyingMutex::new(Some(consumer)),
        }
    }

    pub fn next(
        &self,
        timeout_micros: u64,
        error_info: &mut ffi::GeoReadErrorInfo,
    ) -> Result<Box<GeoReceivedMessageHandle>, String> {
        *error_info = ffi::GeoReadErrorInfo::default();
        let outcome: Result<
            Option<GeoReceivedMessage>,
            NextOutcome<GeoReceivedMessage, GeoReadError>,
        > = RUNTIME.block_on(wait_next(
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
                let handle = self
                    .wait_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                let Some(handle) = handle else {
                    return false;
                };
                if action == TimeoutAction::EndWait {
                    handle.end_wait();
                }
                true
            },
        ));
        match outcome {
            Ok(Some(received)) => Ok(Box::new(GeoReceivedMessageHandle::new(received))),
            Ok(None) => Ok(Box::new(GeoReceivedMessageHandle::empty())),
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
            if state.is_none() {
                return Err(format!("Could not commit checkpoint: {CLOSED}"));
            }
            let guard = self
                .inner
                .lock_with_deadline(deadline)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not commit checkpoint: {error}"))?;
            let Some(consumer) = guard.as_ref() else {
                return Err(format!("Could not commit checkpoint: {CLOSED}"));
            };
            let future = consumer.commit(checkpoint.0);
            drop(guard);
            // Keep `state` locked until the store completes so `close()` cannot overtake it.
            let result = with_binary_deadline(deadline, future).await;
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
        let state = self
            .state
            .try_read()
            .unwrap_or_else(|_| RUNTIME.block_on(self.state.read()));
        if state.is_none() {
            return Err(format!("Could not mark checkpoint: {CLOSED}"));
        }
        let result = if let Ok(guard) = self.inner.try_lock() {
            guard.as_ref().map_or_else(
                || Err(format!("Could not mark checkpoint: {CLOSED}")),
                |consumer| {
                    consumer
                        .mark(checkpoint.0)
                        .inspect_err(|error| error_info.record(error))
                        .map_err(|error| format!("Could not mark checkpoint: {error}"))
                },
            )
        } else {
            RUNTIME.block_on(async {
                let guard = self.inner.lock().await;
                let result = guard.as_ref().map_or_else(
                    || Err(format!("Could not mark checkpoint: {CLOSED}")),
                    |consumer| {
                        consumer
                            .mark(checkpoint.0)
                            .inspect_err(|error| error_info.record(error))
                            .map_err(|error| format!("Could not mark checkpoint: {error}"))
                    },
                );
                drop(guard);
                result
            })
        };
        drop(state);
        result
    }

    pub fn seek(
        &self,
        origin: &GeoOrigin,
        partition_id: u32,
        start: ffi::PollingStrategy,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let start = RustPollingStrategy::try_from(start)
            .map_err(|error| format!("Could not seek partition {partition_id}: {error}"))?;
        self.set_position(origin, partition_id, start, error_info)
    }

    pub fn seek_to(
        &self,
        origin: &GeoOrigin,
        partition_id: u32,
        continuation: &Continuation,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        self.set_position(origin, partition_id, continuation.0, error_info)
    }

    fn set_position(
        &self,
        origin: &GeoOrigin,
        partition_id: u32,
        start: RustPollingStrategy,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        let fail = |error: String| {
            format!(
                "Could not seek partition {partition_id} of origin {}: {error}",
                origin.0
            )
        };
        RUNTIME.block_on(async {
            let deadline = Instant::now() + WRITE_TIMEOUT;
            let mut guard = self
                .inner
                .lock_with_deadline(deadline)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| fail(error.to_string()))?;
            let Some(consumer) = guard.as_mut() else {
                return Err(fail(CLOSED.to_owned()));
            };
            let result =
                with_binary_deadline(deadline, consumer.seek(&origin.0, partition_id, start)).await;
            drop(guard);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| fail(error.to_string()))
        })
    }

    pub fn close(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        // Held until the shutdown ends, so admitted commits and marks finish first, retained
        // handles drop on every exit, and a concurrent close returns only after shutdown ends.
        RUNTIME.block_on(async {
            let mut state = self.state.write().await;
            let mut guard = self.inner.lock().await;
            *state = None;
            drop(
                self.wait_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take(),
            );
            let Some(mut consumer) = guard.take() else {
                return Ok(());
            };
            drop(guard);
            let result = consumer.shutdown().await;
            drop(state);
            result
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not close geo consumer: {error}"))
        })
    }
}

impl TryFrom<ffi::GeoSources> for GeoSources {
    type Error = String;

    fn try_from(sources: ffi::GeoSources) -> Result<Self, Self::Error> {
        match sources {
            ffi::GeoSources::Both => Ok(Self::Both),
            ffi::GeoSources::LocalOnly => Ok(Self::LocalOnly),
            ffi::GeoSources::ShadowsOnly => Ok(Self::ShadowsOnly),
            // C++ can cast any number to the enum of the bridge.
            _ => Err(format!("invalid geo sources: {}", sources.repr)),
        }
    }
}

impl ffi::GeoReadErrorInfo {
    fn record(&mut self, error: &GeoReadError) {
        self.read.record(&error.error);
        self.origin = error
            .origin
            .clone()
            .map(|origin| Box::new(GeoOrigin(origin)))
            .into_iter()
            .collect();
        self.stream = error.stream.clone().unwrap_or_default();
    }
}
