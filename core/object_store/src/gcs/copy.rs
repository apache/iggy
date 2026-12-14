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

use std::collections::HashMap;

use http::{Method, StatusCode};
use url::Url;

use super::json::{self, ErrorBody, RewriteResponse};
use super::{GOOGLE_HOST_SUFFIX, GcsStore, Subject, encode, read_failure};
use crate::copy::{CopiedObject, CopySource};
use crate::error::{ErrorClass, ObjectStoreError};
use crate::http::transport;
use crate::store::validate_key;

/// The most calls of one rewrite. The store copies a large object, or one
/// between locations or storage classes, over several calls, each of which
/// answers with a token to go on.
pub const MAX_REWRITE_CALLS: usize = 1024;

/// The most rewrites whose token a store keeps for a retry at once. A
/// rewrite past it takes the place of the one that went longest without a
/// call, which starts over if it is retried after all.
pub const MAX_RESUMABLE_REWRITES: usize = 256;

/// A rewrite that a retry resumes: its source bucket, source key and
/// destination key.
pub(super) type RewriteKey = (String, String, String);

/// The token of each unfinished rewrite, for its retry to resume.
///
/// A rewrite whose retry never comes, as of a segment that went, leaves
/// its token behind. Those age out in favor of rewrites that still call,
/// so they cannot keep the tokens of later rewrites out.
#[derive(Debug, Default)]
pub(super) struct RewriteTokens {
    kept: HashMap<RewriteKey, KeptToken>,
    /// Counts the tokens kept, so the token kept longest ago has the lowest
    /// stamp.
    clock: u64,
}

#[derive(Debug)]
struct KeptToken {
    token: String,
    stamp: u64,
}

impl RewriteTokens {
    pub(super) fn get(&self, key: &RewriteKey) -> Option<String> {
        self.kept.get(key).map(|kept| kept.token.clone())
    }

    /// Keep `token` for `key`, in place of the token kept longest ago once
    /// [`MAX_RESUMABLE_REWRITES`] are kept.
    pub(super) fn keep(&mut self, key: &RewriteKey, token: &str) {
        self.clock += 1;
        let stamp = self.clock;
        if let Some(kept) = self.kept.get_mut(key) {
            token.clone_into(&mut kept.token);
            kept.stamp = stamp;
            return;
        }
        if self.kept.len() >= MAX_RESUMABLE_REWRITES
            && let Some(oldest) = self
                .kept
                .iter()
                .min_by_key(|(_, kept)| kept.stamp)
                .map(|(oldest_key, _)| oldest_key.clone())
        {
            let _: Option<KeptToken> = self.kept.remove(&oldest);
        }
        let _: Option<KeptToken> = self.kept.insert(
            key.clone(),
            KeptToken {
                token: token.to_owned(),
                stamp,
            },
        );
    }

    pub(super) fn remove(&mut self, key: &RewriteKey) {
        let _: Option<KeptToken> = self.kept.remove(key);
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.kept.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.kept.is_empty()
    }
}

impl GcsStore {
    /// `objects.rewrite` of `from` in the bucket of `source` to `to` in this
    /// store's bucket, called again with the store's token until it is done.
    /// `admits` is asked before each call, and its error ends the rewrite.
    ///
    /// The store keeps the token of the last call that answered, so a call
    /// of this function after one that failed or was dropped, as a retry
    /// is, resumes the rewrite where it stopped. A token the store no longer
    /// takes starts the rewrite over once.
    pub(super) async fn rewrite(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        size: u64,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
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
        let key: RewriteKey = (bucket.clone(), from.to_owned(), to.to_owned());
        let result = self.rewrite_calls(&key, size, admits).await;
        if result
            .as_ref()
            .err()
            .is_none_or(|error| error.class() != ErrorClass::Transient)
        {
            self.rewrites.borrow_mut().remove(&key);
        }
        result
    }

    /// The calls of one rewrite, from the kept token when there is one.
    async fn rewrite_calls(
        &self,
        key: &RewriteKey,
        size: u64,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> Result<CopiedObject, ObjectStoreError> {
        let (bucket, from, to) = key;
        let mut token = self.rewrites.borrow().get(key);
        let mut calls = 0;
        while calls < MAX_REWRITE_CALLS {
            calls += 1;
            admits()?;
            let url = self.rewrite_url(bucket, from, to, token.as_deref());
            let headers = [("content-type", "application/json".to_owned())];
            let response = self
                .send(Method::POST, &url, &headers, cyper::Body::from("{}"))
                .await?;
            if !response.status().is_success() {
                let (status, error) = read_failure(response).await;
                let error = self.rewrite_failure(status, &error, from, to);
                if calls == 1 && token.is_some() && error.class() == ErrorClass::Permanent {
                    // The kept token may have expired, or the source changed
                    // since. Starting over tells whether the store refuses
                    // the rewrite itself.
                    self.rewrites.borrow_mut().remove(key);
                    token = None;
                    continue;
                }
                return Err(error);
            }
            let answer = json::parse_rewrite(&response.bytes().await.map_err(transport)?)?;
            if answer.done {
                return finished_copy(answer, to, size);
            }
            let next = answer.rewrite_token.ok_or_else(|| {
                ObjectStoreError::Malformed("an unfinished rewrite without a token".to_owned())
            })?;
            self.rewrites.borrow_mut().keep(key, &next);
            token = Some(next);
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

/// The copy that a finished rewrite reports, once it names `to` and holds
/// `size` bytes. No checksum covers an `.index`, so a store that reports
/// another object must not pass for one that copied it.
fn finished_copy(
    answer: RewriteResponse,
    to: &str,
    size: u64,
) -> Result<CopiedObject, ObjectStoreError> {
    let resource = answer.resource.ok_or_else(|| {
        ObjectStoreError::Malformed("a finished rewrite without the object it stored".to_owned())
    })?;
    if resource.name != to || resource.size != size {
        return Err(ObjectStoreError::Malformed(format!(
            "a finished rewrite to {to:?} of {size} bytes reports {:?} of {} bytes",
            resource.name, resource.size
        )));
    }
    Ok(CopiedObject {
        crc32c: resource
            .crc32c
            .as_deref()
            .map(json::parse_crc32c)
            .transpose()?,
    })
}

#[cfg(test)]
mod tests;
