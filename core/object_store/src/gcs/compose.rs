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

//! `objects.compose` of objects of the store's own bucket into one.

use super::{GcsStore, MAX_COMPOSE_SOURCES, composed_crc32c};
use crate::copy::ComposeSource;
use crate::error::ObjectStoreError;
use crate::store::{PutMode, UserMetadata, validate_key};

impl GcsStore {
    /// Composes `sources` into `to` in one request, each at its current
    /// generation. A compose checks no CRC32C of its own, so the size and
    /// the CRC32C that the store answers with are compared with `len` and
    /// `crc32c`, and the generation it stored is deleted when they differ.
    pub(super) async fn compose_sources(
        &self,
        sources: &[ComposeSource],
        to: &str,
        len: u64,
        crc32c: u32,
    ) -> Result<(), ObjectStoreError> {
        validate_key(to)?;
        if sources.is_empty() || sources.len() > MAX_COMPOSE_SOURCES as usize {
            return Err(ObjectStoreError::Unsupported(format!(
                "a compose of {} objects: GCS takes 1 to {MAX_COMPOSE_SOURCES}",
                sources.len()
            )));
        }
        let mut named = Vec::with_capacity(sources.len());
        for source in sources {
            validate_key(&source.key)?;
            named.push((source.key.clone(), None));
        }
        let composed = self
            .compose_into(
                to,
                &named,
                &PutMode::Overwrite,
                &UserMetadata::new(),
                crc32c,
                to,
            )
            .await?;
        if composed.size == len && composed_crc32c(&composed)? == Some(crc32c) {
            return Ok(());
        }
        self.delete_version(to, composed.generation).await?;
        Err(ObjectStoreError::ChecksumMismatch { key: to.to_owned() })
    }
}

#[cfg(test)]
mod tests;
