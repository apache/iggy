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
    StoredPart, compose_unsupported, validate_key,
};
use message_bus::MessageBus;
use server_common::yield_to_reactor;

use super::TierStore;

/// How long a store that does not implement composes is not asked again.
pub(in crate::tier_service) const REFUSAL_RETRY: Duration = Duration::from_mins(15);

/// The CRC32Cs of sources combined between two yields to the shard's other
/// tasks.
const CRC32CS_PER_STRIDE: usize = 64;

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
    /// without a request. The CRC32Cs come last, as they take the longest.
    pub(super) async fn plan_compose<'a>(
        &'a self,
        sources: &'a [ComposeSource],
        to: &'a str,
        len: u64,
        crc32c: u32,
    ) -> Result<Compose<'a>, ObjectStoreError> {
        let layout = self.layout.as_ref().ok_or_else(compose_unsupported)?;
        validate_key(to)?;
        for source in sources {
            validate_key(&source.key)?;
        }
        let parts = self.provider.compose_parts(sources)?;
        if self.composes_refused() {
            return Err(compose_unsupported());
        }
        let size = sources
            .iter()
            .try_fold(0_u64, |size, source| size.checked_add(source.size));
        if size != Some(len) || combined_crc32c(sources).await != crc32c {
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

    fn composes_refused(&self) -> bool {
        self.composes_refused_at.get().is_some_and(|refused_at| {
            let since = self.bus.monotonic_micros().saturating_sub(refused_at);
            Duration::from_micros(since) < REFUSAL_RETRY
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
            // No source is at fault here, unlike in a refused part copy.
            if matches!(error, ObjectStoreError::Unsupported(_)) {
                self.composes_refused_at
                    .set(Some(self.bus.monotonic_micros()));
            }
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

/// The CRC32C of the bytes of `sources` back to back.
async fn combined_crc32c(sources: &[ComposeSource]) -> u32 {
    let mut combined = 0;
    for (at, stride) in sources.chunks(CRC32CS_PER_STRIDE).enumerate() {
        if at > 0 {
            yield_to_reactor().await;
        }
        for source in stride {
            let len = usize::try_from(source.size).unwrap_or(usize::MAX);
            combined = crc32c::crc32c_combine(combined, source.crc32c, len);
        }
    }
    combined
}

/// Whether another attempt at a compose can end `error`. A mismatch comes
/// from the sources, so none can.
fn is_transient(error: &ObjectStoreError) -> bool {
    error.class() == ErrorClass::Transient
        && !matches!(error, ObjectStoreError::ChecksumMismatch { .. })
}

/// On the compio runtime, whose timer [`yield_to_reactor`] needs.
#[cfg(test)]
mod tests {
    use std::future::Future;

    use super::*;

    #[compio::test]
    async fn given_many_sources_when_combining_their_crc32cs_should_yield_between_strides() {
        let count = CRC32CS_PER_STRIDE * 3;
        let sources = vec![
            ComposeSource {
                key: "a/b".to_owned(),
                size: 2,
                crc32c: crc32c::crc32c(b"ab"),
            };
            count
        ];
        let mut combined = std::pin::pin!(combined_crc32c(&sources));
        let mut waits = 0;

        let crc32c = std::future::poll_fn(|context| {
            let polled = combined.as_mut().poll(context);
            waits += usize::from(polled.is_pending());
            polled
        })
        .await;

        assert_eq!(crc32c, crc32c::crc32c(&b"ab".repeat(count)));
        assert!(waits >= 2, "{waits}");
    }
}
