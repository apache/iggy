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

//! Composes: objects of the store joined into one inside the provider,
//! through an upload in parts that the provider copies from them.

use std::cell::RefCell;
use std::time::Duration;

use iggy_object_store::{
    ComposeSource, ErrorClass, KeyLayout, ObjectStore, ObjectStoreError, PartsUpload, PutOptions,
    StoredPart, compose_unsupported,
};
use message_bus::MessageBus;

use super::TierStore;

/// A compose, as each of its attempts sends it.
pub(super) struct Compose<'a> {
    to: &'a str,
    len: u64,
    /// The sources of each part, in order.
    parts: Vec<&'a [ComposeSource]>,
    /// An overwrite with the CRC32C of the whole object.
    options: PutOptions,
    layout: &'a KeyLayout,
}

impl<S, B> TierStore<S, B>
where
    S: ObjectStore,
    B: MessageBus + Clone + Unpin + 'static,
{
    /// The compose of `sources` into `to`, checked as far as it can be
    /// without a request.
    pub(super) fn plan_compose<'a>(
        &'a self,
        sources: &'a [ComposeSource],
        to: &'a str,
        len: u64,
        crc32c: u32,
    ) -> Result<Compose<'a>, ObjectStoreError> {
        let layout = self.layout.as_ref().ok_or_else(compose_unsupported)?;
        let parts = self.provider.compose_parts(sources)?;
        if sources.iter().map(|source| source.size).sum::<u64>() != len {
            return Err(ObjectStoreError::ChecksumMismatch { key: to.to_owned() });
        }
        Ok(Compose {
            to,
            len,
            parts,
            options: PutOptions {
                crc32c: Some(crc32c),
                ..PutOptions::default()
            },
            layout,
        })
    }

    /// One upload in parts of `compose`, from its begin to its object,
    /// aborted when it ends without it or runs out of time. Each request has
    /// a timeout of its own, since the part copies may wait for each other's
    /// slots, and all of them stay within [`PartsPolicy::deadline`], which
    /// the sweep of abandoned uploads counts on. `admits` decides before each
    /// request, except for those that remove what the upload kept.
    ///
    /// [`PartsPolicy::deadline`]: super::PartsPolicy::deadline
    pub(super) async fn compose_attempt(
        &self,
        compose: &Compose<'_>,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> Result<(), ObjectStoreError> {
        admits()?;
        let deadline = self.policy.parts.deadline;
        // Counted from before the store answers with the upload, so the
        // sweep never counts more.
        let begun_at = self.bus.monotonic_micros();
        let upload = self
            .bounded_by(
                "BEGIN",
                deadline.map_or(self.policy.request_timeout, |deadline| {
                    deadline.min(self.policy.request_timeout)
                }),
                self.provider
                    .begin_parts(compose.to, &compose.options, compose.layout),
            )
            .await?;
        let failed = RefCell::new(None);
        let work = self.copies_and_completion(&upload, compose, &failed, admits);
        let ended = match deadline {
            None => work.await,
            Some(deadline) => {
                let since_begin = self.bus.monotonic_micros().saturating_sub(begun_at);
                let left = deadline.saturating_sub(Duration::from_micros(since_begin));
                self.bounded_by("COMPOSE", left, work).await
            }
        };
        // A part copy that failed decides, also when another one then ran
        // out of time.
        let composed = failed.take().map_or(ended, Err);
        if composed.is_ok() {
            self.release(&upload).await;
        } else {
            let parts = u32::try_from(compose.parts.len()).unwrap_or(u32::MAX);
            self.abort(&upload, parts).await;
        }
        composed
    }

    /// The first part copy that fails goes to `failed`, unless one fails for
    /// good after another that a retry could end. No other part is sent
    /// after it, and those already sent run to their end: the store copies a
    /// part on when its request is dropped, and can keep it past the abort.
    async fn copies_and_completion(
        &self,
        upload: &PartsUpload,
        compose: &Compose<'_>,
        failed: &RefCell<Option<ObjectStoreError>>,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> Result<(), ObjectStoreError> {
        let copies = (1..)
            .zip(&compose.parts)
            .map(|(number, sources)| async move {
                if failed.borrow().is_some() {
                    return Ok(None);
                }
                let copied = match admits() {
                    Ok(()) => {
                        let len = sources.iter().map(|source| source.size).sum();
                        self.bounded_by(
                            "COPY PART",
                            self.copy_timeout(len),
                            self.provider.copy_part(upload, number, sources),
                        )
                        .await
                    }
                    Err(refused) => Err(refused),
                };
                copied.map(Some).or_else(|error| {
                    let mut failed = failed.borrow_mut();
                    if failed
                        .as_ref()
                        .is_none_or(|earlier| is_transient(earlier) && !is_transient(&error))
                    {
                        *failed = Some(error);
                    }
                    Ok(None)
                })
            });
        let stored: Vec<Option<StoredPart>> = self.side_by_side(copies).await?;
        if let Some(error) = failed.take() {
            return Err(error);
        }
        let parts: Vec<StoredPart> = stored.into_iter().flatten().collect();
        admits()?;
        self.bounded_by(
            "COMPLETE",
            self.copy_timeout(compose.len),
            self.provider
                .complete_parts(upload, &parts, &compose.options, compose.len),
        )
        .await
        .map_err(|error| {
            // The completion reads no source, so it misses the upload or
            // a part of it, and another upload can do.
            if matches!(error, ObjectStoreError::NotFound { .. }) {
                ObjectStoreError::Unavailable(format!(
                    "the store lost the upload of {:?}",
                    compose.to
                ))
            } else {
                error
            }
        })
    }
}

/// Whether another attempt at a compose can end `error`. A mismatch comes
/// from the sources, so none can.
fn is_transient(error: &ObjectStoreError) -> bool {
    error.class() == ErrorClass::Transient
        && !matches!(error, ObjectStoreError::ChecksumMismatch { .. })
}
