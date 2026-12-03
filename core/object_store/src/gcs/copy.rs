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

//! `objects.rewrite`, the server-side copy of GCS.

use http::{Method, StatusCode};
use url::Url;

use super::json::{self, ErrorBody};
use super::{GOOGLE_HOST_SUFFIX, GcsStore, Subject, encode, read_failure};
use crate::copy::{CopiedObject, CopySource};
use crate::error::ObjectStoreError;
use crate::http::transport;
use crate::store::validate_key;

/// The most calls of one rewrite. The store copies a large object, or one
/// between locations or storage classes, over several calls, each of which
/// answers with a token to go on.
pub const MAX_REWRITE_CALLS: usize = 1024;

impl GcsStore {
    /// `objects.rewrite` of `from` in the bucket of `source` to `to` in this
    /// store's bucket, called again with the store's token until it is done.
    pub(super) async fn rewrite(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        _size: u64,
    ) -> Result<CopiedObject, ObjectStoreError> {
        validate_key(from)?;
        validate_key(to)?;
        let CopySource::Gcs { endpoint, bucket } = source else {
            return Err(ObjectStoreError::Unsupported(
                "server-side copies from another provider".to_owned(),
            ));
        };
        if !self.reaches(endpoint) {
            return Err(ObjectStoreError::Unsupported(format!(
                "server-side copies from {endpoint}, which is not the endpoint of this store"
            )));
        }
        let mut token: Option<String> = None;
        for _ in 0..MAX_REWRITE_CALLS {
            let url = self.rewrite_url(bucket, from, to, token.as_deref());
            let headers = [("content-type", "application/json".to_owned())];
            let response = self
                .send(Method::POST, &url, &headers, cyper::Body::from("{}"))
                .await?;
            if !response.status().is_success() {
                let (status, error) = read_failure(response).await;
                return Err(self.rewrite_failure(status, &error, from, to));
            }
            let answer = json::parse_rewrite(&response.bytes().await.map_err(transport)?)?;
            if answer.done {
                let resource = answer.resource.ok_or_else(|| {
                    ObjectStoreError::Malformed(
                        "a finished rewrite without the object it stored".to_owned(),
                    )
                })?;
                return Ok(CopiedObject {
                    crc32c: resource
                        .crc32c
                        .as_deref()
                        .map(json::parse_crc32c)
                        .transpose()?,
                });
            }
            token = Some(answer.rewrite_token.ok_or_else(|| {
                ObjectStoreError::Malformed("an unfinished rewrite without a token".to_owned())
            })?);
        }
        Err(ObjectStoreError::Unavailable(format!(
            "the rewrite of {from:?} did not finish in {MAX_REWRITE_CALLS} calls"
        )))
    }

    /// The URL of one call of a rewrite, with the token of the call before.
    fn rewrite_url(
        &self,
        source_bucket: &str,
        from: &str,
        to: &str,
        token: Option<&str>,
    ) -> String {
        let mut url = format!(
            "{}/storage/v1/b/{}/o/{}/rewriteTo/b/{}/o/{}",
            self.origin,
            encode(source_bucket),
            encode(from),
            self.bucket_segment,
            encode(to)
        );
        if let Some(token) = token {
            url.push_str("?rewriteToken=");
            url.push_str(&encode(token));
        }
        url
    }

    /// Whether a request to this store's endpoint reaches a bucket of the
    /// store at `endpoint`: the same endpoint, or two hosts of Google.
    fn reaches(&self, endpoint: &str) -> bool {
        let Ok(url) = Url::parse(endpoint) else {
            return false;
        };
        let Some(host) = url.host_str() else {
            return false;
        };
        let google = url.scheme() == "https"
            && (host == "storage.googleapis.com" || host.ends_with(GOOGLE_HOST_SUFFIX));
        if self.google && google {
            return true;
        }
        let authority = url
            .port()
            .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
        format!("{}://{authority}", url.scheme()) == self.origin
    }

    /// The error of a refused rewrite. A store that does not implement it is
    /// `Unsupported`, and a missing object names the source.
    fn rewrite_failure(
        &self,
        status: StatusCode,
        error: &ErrorBody,
        from: &str,
        to: &str,
    ) -> ObjectStoreError {
        let not_implemented = status == StatusCode::NOT_IMPLEMENTED
            || error.reason.eq_ignore_ascii_case("notImplemented");
        if not_implemented {
            return ObjectStoreError::Unsupported(format!(
                "server-side copies: {}",
                super::detail(status, error)
            ));
        }
        let subject = if status == StatusCode::NOT_FOUND {
            Subject::Object(from)
        } else {
            Subject::Object(to)
        };
        self.failure(status, error, &subject)
    }
}

#[cfg(test)]
mod tests;
