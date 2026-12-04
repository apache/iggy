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

//! `CopyObject`, the server-side copy of S3.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, Utc};
use http::{Method, StatusCode};
use url::Url;

use super::sigv4::{self, EMPTY_PAYLOAD_SHA256};
use super::{S3Request, S3Store, Subject, read_failure, xml};
use crate::copy::{CopiedObject, CopySource};
use crate::error::ObjectStoreError;
use crate::http::transport;
use crate::store::{ObjectStore, validate_key};

/// The largest object that one `CopyObject` copies: 5 GiB. A larger one
/// needs an upload in parts of copied ranges, which this provider does not
/// send.
pub const MAX_COPY_LEN: u64 = 5 * 1024 * 1024 * 1024;

const COPY_SOURCE_HEADER: &str = "x-amz-copy-source";
const CHECKSUM_ALGORITHM_HEADER: &str = "x-amz-checksum-algorithm";

impl S3Store {
    /// `CopyObject` of `from` in the bucket of `source` to `to` in this
    /// store's bucket, asking the store for the CRC32C of the copy.
    pub(super) async fn copy(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        size: u64,
    ) -> Result<CopiedObject, ObjectStoreError> {
        validate_key(from)?;
        validate_key(to)?;
        let CopySource::S3 { endpoint, bucket } = source else {
            return Err(ObjectStoreError::Unsupported(
                "server-side copies from another provider".to_owned(),
            ));
        };
        if size > MAX_COPY_LEN {
            return Err(ObjectStoreError::Unsupported(format!(
                "server-side copies of {size} bytes, more than one CopyObject takes"
            )));
        }
        if !self.reaches(endpoint) {
            return Err(ObjectStoreError::Unsupported(format!(
                "server-side copies from {endpoint}, which is not the endpoint of this store"
            )));
        }
        let request = self.copy_request(bucket, from, to);
        let unsigned = [("content-length", "0".to_owned())];
        let response = self.send(request, &unsigned, cyper::Body::empty()).await?;
        if !response.status().is_success() {
            let (status, date, error) = read_failure(response).await;
            return Err(self.copy_failure(status, date, &error, bucket, from, to));
        }
        let answer = response.bytes().await.map_err(transport)?;
        match xml::parse_copy(&answer) {
            Ok(xml::Copy::Copied {
                crc32c: Some(crc32c),
            }) => Ok(CopiedObject {
                crc32c: Some(decode_crc32c(&crc32c)?),
            }),
            // A store with the S3 API that keeps a CRC32C may report it on a
            // head alone.
            Ok(xml::Copy::Copied { crc32c: None }) => Ok(CopiedObject {
                crc32c: self.head(to).await?.crc32c,
            }),
            Ok(xml::Copy::Failed(error)) => {
                Err(self.copy_failure(embedded_status(&error.code), None, &error, bucket, from, to))
            }
            Err(unread) => Err(ObjectStoreError::Unavailable(format!(
                "a 200 answer to the copy of {from:?} holds neither its result nor an error: \
                 {unread}"
            ))),
        }
    }

    /// The `CopyObject` request, but for the headers that every request
    /// carries.
    fn copy_request<'a>(&self, source_bucket: &str, from: &str, to: &str) -> S3Request<'a> {
        S3Request {
            method: Method::PUT,
            path: self.object_path(to),
            query: Vec::new(),
            headers: vec![
                (
                    COPY_SOURCE_HEADER.to_owned(),
                    sigv4::encode_path(&format!("/{source_bucket}/{from}")),
                ),
                (CHECKSUM_ALGORITHM_HEADER.to_owned(), "CRC32C".to_owned()),
            ],
            payload_sha256: EMPTY_PAYLOAD_SHA256,
        }
    }

    /// Whether a request to this store's endpoint reaches a bucket of the
    /// store at `endpoint`: the same endpoint, or two S3 service endpoints
    /// of one AWS partition, which copies between its regions.
    fn reaches(&self, endpoint: &str) -> bool {
        let Ok(url) = Url::parse(endpoint) else {
            return false;
        };
        let Some(host) = url.host_str() else {
            return false;
        };
        if let (Some(own), Some(source)) = (self.aws, AwsPartition::of_endpoint(&url)) {
            return own == source;
        }
        let authority = url
            .port()
            .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
        format!("{}://{authority}", url.scheme()) == self.endpoint
    }

    /// The error of a refused copy. A store that does not implement it is
    /// `Unsupported`, and a missing object or bucket names the source.
    fn copy_failure(
        &self,
        status: StatusCode,
        date: Option<DateTime<Utc>>,
        error: &xml::ErrorBody,
        source_bucket: &str,
        from: &str,
        to: &str,
    ) -> ObjectStoreError {
        match (status.as_u16(), error.code.as_str()) {
            (501, _) | (_, "NotImplemented") => ObjectStoreError::Unsupported(format!(
                "server-side copies: {}",
                super::detail(status, error)
            )),
            (404, "NoSuchBucket") => {
                ObjectStoreError::BucketNotFound(format!("{source_bucket} or {}", self.bucket))
            }
            (404, _) => ObjectStoreError::NotFound {
                key: from.to_owned(),
            },
            _ => self.failure(status, date, error, &Subject::Object(to)),
        }
    }
}

/// The AWS partition of an S3 service endpoint. `CopyObject` reads a source
/// bucket of any region of the partition that the request goes to, and of
/// no other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AwsPartition {
    Aws,
    China,
    GovCloud,
}

impl AwsPartition {
    /// The partition of `endpoint` when it is the base URL of the S3 service
    /// of AWS, such as `https://s3.eu-central-1.amazonaws.com`, and `None`
    /// for any other URL. Other hosts below `amazonaws.com`, such as a load
    /// balancer in front of another store, are not the S3 service, so a
    /// copy request sent to them would look the source bucket up elsewhere.
    pub(super) fn of_endpoint(endpoint: &Url) -> Option<Self> {
        let bare = endpoint.scheme() == "https"
            && endpoint.port().is_none()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.path() == "/"
            && endpoint.query().is_none()
            && endpoint.fragment().is_none();
        if !bare {
            return None;
        }
        let host = endpoint.host_str()?;
        let (service, china) = if let Some(service) = host.strip_suffix(".amazonaws.com.cn") {
            (service, true)
        } else {
            (host.strip_suffix(".amazonaws.com")?, false)
        };
        let region = match service {
            "s3" if !china => "us-east-1",
            _ => S3_SERVICE_PREFIXES.iter().find_map(|prefix| {
                service
                    .strip_prefix(prefix)
                    .filter(|region| is_region(region))
            })?,
        };
        match (china, region) {
            (true, region) if region.starts_with("cn-") => Some(Self::China),
            (false, region) if region.starts_with("us-gov-") => Some(Self::GovCloud),
            (false, region) if !region.starts_with("cn-") && !region.starts_with("us-iso") => {
                Some(Self::Aws)
            }
            _ => None,
        }
    }
}

/// What precedes the region in the host of an S3 service endpoint.
const S3_SERVICE_PREFIXES: [&str; 5] = [
    "s3.",
    "s3-",
    "s3.dualstack.",
    "s3-fips.",
    "s3-fips.dualstack.",
];

/// Whether `name` has the shape of an AWS region, such as `eu-central-1`.
fn is_region(name: &str) -> bool {
    let parts: Vec<&str> = name.split('-').collect();
    let Some((number, words)) = parts.split_last() else {
        return false;
    };
    words.len() >= 2
        && words
            .iter()
            .all(|word| !word.is_empty() && word.bytes().all(|byte| byte.is_ascii_lowercase()))
        && !number.is_empty()
        && number.bytes().all(|byte| byte.is_ascii_digit())
}

/// The status that the code of an error in a 200 answer stands for.
fn embedded_status(code: &str) -> StatusCode {
    match code {
        "AccessDenied" => StatusCode::FORBIDDEN,
        "NotImplemented" => StatusCode::NOT_IMPLEMENTED,
        "NoSuchKey" | "NoSuchBucket" => StatusCode::NOT_FOUND,
        "SlowDown" => StatusCode::SERVICE_UNAVAILABLE,
        "InvalidRequest" | "InvalidArgument" => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn decode_crc32c(text: &str) -> Result<u32, ObjectStoreError> {
    let malformed = || ObjectStoreError::Malformed(format!("ChecksumCRC32C {text:?}"));
    let bytes = BASE64.decode(text.trim()).map_err(|_| malformed())?;
    let bytes: [u8; 4] = bytes.try_into().map_err(|_| malformed())?;
    Ok(u32::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests;
