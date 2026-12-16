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

use std::time::Duration;

use iggy_object_store::{
    ComposeSource, KeyLayout, ObjectStore, ObjectStoreError, PartsUpload, PutOptions,
    compose_unsupported,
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
    /// aborted when it ends without it or runs out of time.
    pub(super) async fn compose_attempt(
        &self,
        compose: &Compose<'_>,
    ) -> Result<(), ObjectStoreError> {
        let timeout = self.copy_timeout(compose.len);
        let begun_at = self.bus.monotonic_micros();
        let upload = self
            .bounded(
                "BEGIN",
                self.provider
                    .begin_parts(compose.to, &compose.options, compose.layout),
            )
            .await?;
        let since_begin = self.bus.monotonic_micros().saturating_sub(begun_at);
        let left = timeout.saturating_sub(Duration::from_micros(since_begin));
        let composed = self
            .bounded_by(
                "COMPOSE",
                left,
                self.copies_and_completion(&upload, compose),
            )
            .await;
        if composed.is_ok() {
            self.release(&upload).await;
        } else {
            let parts = u32::try_from(compose.parts.len()).unwrap_or(u32::MAX);
            self.abort(&upload, parts).await;
        }
        composed
    }

    async fn copies_and_completion(
        &self,
        upload: &PartsUpload,
        compose: &Compose<'_>,
    ) -> Result<(), ObjectStoreError> {
        let copies = (1..)
            .zip(&compose.parts)
            .map(|(number, sources)| self.provider.copy_part(upload, number, sources));
        let parts = self.side_by_side(copies).await?;
        self.provider
            .complete_parts(upload, &parts, &compose.options, compose.len)
            .await
    }
}
