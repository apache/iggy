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

//! The parts of an upload in parts that S3 copies from objects of the
//! store's own bucket.

use http::Method;

use super::copy::{COPY_SOURCE_HEADER, MAX_COPY_LEN, decode_crc32c};
use super::sigv4::{self, EMPTY_PAYLOAD_SHA256};
use super::{MAX_PARTS, MIN_PART_LEN, S3Request, S3Store, embedded_status, read_failure, xml};
use crate::copy::ComposeSource;
use crate::error::ObjectStoreError;
use crate::http::transport;
use crate::store::{PartsUpload, StoredPart, validate_key};

impl S3Store {
    /// `UploadPartCopy` of `source` as part `number`, whose CRC32C must be
    /// the one the source was stored with. The upload asks for a CRC32C of
    /// each part, so a store that reports none kept none to check the
    /// completion with either, and is [`ObjectStoreError::Unsupported`].
    pub(super) async fn copy_into_part(
        &self,
        upload: &PartsUpload,
        number: u32,
        source: &ComposeSource,
    ) -> Result<StoredPart, ObjectStoreError> {
        validate_key(&source.key)?;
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
            // The upload is gone, not the source, so another one can do.
            if error.code == "NoSuchUpload" {
                return ObjectStoreError::Unavailable(super::detail(status, error));
            }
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
        let Some(reported) = reported else {
            return Err(ObjectStoreError::Unsupported(format!(
                "part copies with a CRC32C: that of {:?} reports none",
                source.key
            )));
        };
        if decode_crc32c(&reported)? != source.crc32c {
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
pub(super) fn parts_allowed(sources: &[ComposeSource]) -> Result<(), ObjectStoreError> {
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
