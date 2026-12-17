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

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use iggy::prelude::{
    GeoOrigin as RustGeoOrigin, GeoReadError, GeoReceivedMessage, GeoSources,
    IggyGeoConsumer as RustIggyGeoConsumer, PollingStrategy as RustPollingStrategy,
};

use crate::{
    RUNTIME, ffi,
    messages::{Checkpoint, Continuation},
    reader::block_on_write,
};

const CLOSED: &str = "the geo consumer is closed";

/// The bridge has no constructor for it, so C++ gets one only from a message or a read error.
pub struct GeoOrigin(RustGeoOrigin);

impl GeoOrigin {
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

/// The C++ handle of a geo consumer. Its calls run one at a time and `close` takes the consumer
/// out, as those of the handle of a consumer.
pub struct GeoConsumer {
    inner: Mutex<Option<RustIggyGeoConsumer>>,
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "the calls run one at a time, so each one holds the consumer until it returns"
)]
impl GeoConsumer {
    pub(crate) const fn new(consumer: RustIggyGeoConsumer) -> Self {
        Self {
            inner: Mutex::new(Some(consumer)),
        }
    }

    fn consumer(&self) -> MutexGuard<'_, Option<RustIggyGeoConsumer>> {
        // A panic in a call leaves the consumer as it was, so the next call can use it.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn next(
        &self,
        timeout_micros: u64,
        error_info: &mut ffi::GeoReadErrorInfo,
    ) -> Result<Vec<ffi::GeoReceivedMessage>, String> {
        *error_info = ffi::GeoReadErrorInfo::default();
        let mut consumer = self.consumer();
        let consumer = consumer
            .as_mut()
            .ok_or_else(|| format!("Could not consume a message: {CLOSED}"))?;
        // `timeout` is built inside `block_on`, see the reader. The stream is cancel safe, so a
        // message that arrives after the timeout stays in the consumer.
        let received = RUNTIME.block_on(async {
            tokio::time::timeout(Duration::from_micros(timeout_micros), consumer.next()).await
        });
        match received {
            Ok(Some(Ok(received))) => Ok(vec![received.into()]),
            Ok(Some(Err(error))) => {
                error_info.record(&error);
                Err(format!("Could not consume a message: {error}"))
            }
            Ok(None) => Err(format!("Could not consume a message: {CLOSED}")),
            Err(_) => {
                consumer.end_wait();
                Ok(Vec::new())
            }
        }
    }

    pub fn commit(
        &self,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let consumer = self.consumer();
        let consumer = consumer
            .as_ref()
            .ok_or_else(|| format!("Could not commit checkpoint: {CLOSED}"))?;
        block_on_write(consumer.commit(checkpoint.0))
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| format!("Could not commit checkpoint: {error}"))
    }

    pub fn mark(
        &self,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let consumer = self.consumer();
        let consumer = consumer
            .as_ref()
            .ok_or_else(|| format!("Could not mark checkpoint: {CLOSED}"))?;
        consumer
            .mark(checkpoint.0)
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| format!("Could not mark checkpoint: {error}"))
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
        let mut consumer = self.consumer();
        let consumer = consumer.as_mut().ok_or_else(|| fail(CLOSED.to_owned()))?;
        block_on_write(consumer.seek(&origin.0, partition_id, start))
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| fail(error.to_string()))
    }

    pub fn close(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        // Held until the shutdown ends, so a concurrent close returns only after it.
        let mut guard = self.consumer();
        let Some(mut consumer) = guard.take() else {
            return Ok(());
        };
        RUNTIME
            .block_on(consumer.shutdown())
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| format!("Could not close geo consumer: {error}"))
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

impl From<GeoReceivedMessage> for ffi::GeoReceivedMessage {
    fn from(received: GeoReceivedMessage) -> Self {
        let checkpoint = Box::new(Checkpoint(received.checkpoint()));
        Self {
            origin: Box::new(GeoOrigin(received.origin)),
            received: ffi::ReceivedMessage {
                partition_id: received.partition_id,
                current_offset: received.current_offset,
                message: received.message.into(),
                checkpoint,
            },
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
