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

//! A compose of objects of the store's own bucket into one: a multipart
//! upload whose parts are `UploadPartCopy`s of the sources, with a full
//! object CRC32C that the store checks at completion.

use futures::{StreamExt, TryStreamExt, stream};
use http::Method;

use super::copy::{COPY_SOURCE_HEADER, MAX_COPY_LEN, decode_crc32c, embedded_status};
use super::sigv4::{self, EMPTY_PAYLOAD_SHA256};
use super::{MAX_PARTS, MIN_PART_LEN, S3Request, S3Store, read_failure, xml};
use crate::copy::ComposeSource;
use crate::error::ObjectStoreError;
use crate::http::transport;
use crate::store::{ObjectStore, PartsUpload, PutOptions, StoredPart, UserMetadata, validate_key};

/// The most part copies of one compose in flight at once.
pub const PART_COPIES_IN_FLIGHT: usize = 4;

impl S3Store {
    /// Composes `sources` into `to`: one part per source, copied inside the
    /// bucket, then a completion with `len` and `crc32c`, both of which the
    /// store checks. Sources that cannot be parts are refused before any
    /// request: every part but the last needs [`MIN_PART_LEN`] bytes. An
    /// upload that fails is aborted.
    pub(super) async fn compose_sources(
        &self,
        sources: &[ComposeSource],
        to: &str,
        len: u64,
        crc32c: u32,
    ) -> Result<(), ObjectStoreError> {
        validate_key(to)?;
        parts_allowed(sources)?;
        for source in sources {
            validate_key(&source.key)?;
        }
        let upload = self.create_upload(to, &UserMetadata::new()).await?;
        let composed = self.compose_parts(&upload, sources, len, crc32c).await;
        if composed.is_err() {
            // Left behind, the upload is removed by the sweep of uploads.
            let _: Option<()> = self.abort_upload(&upload.key, &upload.id).await.ok();
        }
        composed
    }

    async fn compose_parts(
        &self,
        upload: &PartsUpload,
        sources: &[ComposeSource],
        len: u64,
        crc32c: u32,
    ) -> Result<(), ObjectStoreError> {
        let parts: Vec<StoredPart> = stream::iter(sources.iter().zip(1..))
            .map(|(source, number)| self.copy_part(upload, number, source))
            .buffered(PART_COPIES_IN_FLIGHT)
            .try_collect()
            .await?;
        let options = PutOptions {
            crc32c: Some(crc32c),
            ..PutOptions::default()
        };
        self.complete_parts(upload, &parts, &options, len).await
    }

    /// `UploadPartCopy` of `source` as part `number`. A part whose CRC32C
    /// the store reports must be the one the source was stored with.
    async fn copy_part(
        &self,
        upload: &PartsUpload,
        number: u32,
        source: &ComposeSource,
    ) -> Result<StoredPart, ObjectStoreError> {
        let part_number = number.to_string();
        let request = S3Request {
            method: Method::PUT,
            path: self.object_path(&upload.key),
            query: vec![
                ("partNumber", part_number.as_str()),
                ("uploadId", upload.id.as_str()),
            ],
            headers: vec![(
                COPY_SOURCE_HEADER.to_owned(),
                sigv4::encode_path(&format!("/{}/{}", self.bucket, source.key)),
            )],
            payload_sha256: EMPTY_PAYLOAD_SHA256,
        };
        let unsigned = [("content-length", "0".to_owned())];
        let response = self.send(request, &unsigned, cyper::Body::empty()).await?;
        let refused = |status, date, error: &xml::ErrorBody| {
            self.copy_failure(status, date, error, &self.bucket, &source.key, &upload.key)
        };
        if !response.status().is_success() {
            let (status, date, error) = read_failure(response).await;
            return Err(refused(status, date, &error));
        }
        let answer = response.bytes().await.map_err(transport)?;
        let (etag, reported) = match xml::parse_copy_part(&answer) {
            Ok(xml::CopiedPart::Copied { etag, crc32c }) => (etag, crc32c),
            Ok(xml::CopiedPart::Failed(error)) => {
                return Err(refused(embedded_status(&error.code), None, &error));
            }
            Err(unread) => {
                return Err(ObjectStoreError::Unavailable(format!(
                    "a 200 answer to the copy of {:?} as a part holds neither its result nor \
                     an error: {unread}",
                    source.key
                )));
            }
        };
        if let Some(reported) = reported
            && decode_crc32c(&reported)? != source.crc32c
        {
            return Err(ObjectStoreError::ChecksumMismatch {
                key: source.key.clone(),
            });
        }
        Ok(StoredPart {
            number,
            tag: etag,
            crc32c: source.crc32c,
        })
    }
}

/// Whether one multipart upload takes `sources` as its parts, in order.
fn parts_allowed(sources: &[ComposeSource]) -> Result<(), ObjectStoreError> {
    let unsupported = |reason: String| Err(ObjectStoreError::Unsupported(reason));
    let Some((_, leading)) = sources.split_last() else {
        return unsupported("a compose of no object".to_owned());
    };
    if sources.len() > MAX_PARTS as usize {
        return unsupported(format!(
            "a compose of {} objects, more than the {MAX_PARTS} parts of one upload",
            sources.len()
        ));
    }
    if let Some(small) = leading.iter().find(|source| source.size < MIN_PART_LEN) {
        return unsupported(format!(
            "a compose whose part {:?} of {} bytes is not the last, and below {MIN_PART_LEN}",
            small.key, small.size
        ));
    }
    if let Some(large) = sources.iter().find(|source| source.size > MAX_COPY_LEN) {
        return unsupported(format!(
            "a compose whose part {:?} of {} bytes is above {MAX_COPY_LEN}",
            large.key, large.size
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
