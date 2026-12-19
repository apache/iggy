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

//! `objects.compose` of objects of the store's own bucket into one part of
//! an upload in parts.

use super::{GcsStore, MAX_COMPOSE_SOURCES, holds, temporary_key};
use crate::copy::ComposeSource;
use crate::error::ObjectStoreError;
use crate::store::{PartsUpload, PutMode, StoredPart, UserMetadata, validate_key};

impl GcsStore {
    /// Composes `sources`, each at its current generation, into temporary
    /// object `number` of `upload`. A compose checks no CRC32C of its own, so
    /// the size and the CRC32C that the store answers with are compared with
    /// those of the sources here, and a composite that differs stays under
    /// its temporary key for the abort of the upload.
    pub(super) async fn compose_part(
        &self,
        upload: &PartsUpload,
        number: u32,
        sources: &[ComposeSource],
    ) -> Result<StoredPart, ObjectStoreError> {
        let mut named = Vec::with_capacity(sources.len());
        let mut len: u64 = 0;
        let mut crc32c = 0;
        for source in sources {
            validate_key(&source.key)?;
            named.push((source.key.clone(), None));
            len = len.checked_add(source.size).ok_or_else(|| {
                ObjectStoreError::InvalidRequest(format!(
                    "the sources of {:?} are too large together",
                    upload.key
                ))
            })?;
            let source_len = usize::try_from(source.size).unwrap_or(usize::MAX);
            crc32c = crc32c::crc32c_combine(crc32c, source.crc32c, source_len);
        }
        let part = self
            .compose_into(
                &temporary_key(upload, number),
                &named,
                &PutMode::Overwrite,
                &UserMetadata::new(),
                crc32c,
                &upload.key,
            )
            .await?;
        if !holds(&part, len, crc32c)? {
            return Err(ObjectStoreError::ChecksumMismatch {
                key: upload.key.clone(),
            });
        }
        Ok(StoredPart {
            number,
            tag: part.generation.to_string(),
            crc32c,
        })
    }
}

/// Whether one compose takes `sources`.
pub(super) fn composable(sources: &[ComposeSource]) -> Result<(), ObjectStoreError> {
    if sources.is_empty() || sources.len() > MAX_COMPOSE_SOURCES as usize {
        return Err(ObjectStoreError::Unsupported(format!(
            "a compose of {} objects: GCS takes 1 to {MAX_COMPOSE_SOURCES}",
            sources.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
