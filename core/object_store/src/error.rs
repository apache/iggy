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

use std::io;

/// What a caller can do about a failed call. Retries and timeouts live above
/// [`crate::ObjectStore`], and they branch on the class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorClass {
    /// No object exists under the key.
    NotFound,
    /// A conditional create found an object under the key.
    PreconditionFailed,
    /// The same call can succeed after a backoff. A put that failed this way
    /// can still have stored its object, unless
    /// [`ObjectStoreError::put_may_have_stored`] says otherwise, see
    /// [`crate::ObjectStore::put`].
    Transient,
    /// The same call cannot succeed until an operator or the caller changes
    /// something, such as the credentials or the request.
    Permanent,
}

/// The failure of a call to an [`crate::ObjectStore`]. [`Self::class`] tells
/// a retry policy what to do with it.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ObjectStoreError {
    /// The store holds no object under the key.
    #[error("no object under {key:?}")]
    NotFound {
        /// The key that the call named.
        key: String,
    },
    /// A conditional write met an object that its [`crate::PutMode`]
    /// refuses: any object for `IfAbsent`, or for `IfMatch` no object or one
    /// with another etag.
    #[error("an object already exists under {key:?}")]
    PreconditionFailed {
        /// The key of the write.
        key: String,
    },
    /// The store asked the client to slow down, such as with an HTTP 429 or
    /// 503, or a conditional write that raced another and can be sent again.
    /// It holds the store's answer.
    #[error("the store throttled the request: {0}")]
    Throttled(String),
    /// The store answered with a server-side failure, such as an HTTP 5xx.
    #[error("the store is unavailable: {0}")]
    Unavailable(String),
    /// The request got no answer after it left: a reset connection, or no
    /// answer in time. The store can have taken it.
    #[error("transport failed: {0}")]
    Transport(String),
    /// The request never left: the name lookup, the connection or the TLS
    /// handshake failed first, so the store has not seen it.
    #[error("the request was never sent: {0}")]
    NotSent(String),
    /// The bytes of a put hash to another CRC32C than the one they were
    /// checked against, so the put stored nothing.
    ///
    /// Only a mismatch against a CRC32C that the provider computed as it sent
    /// the body is worth a retry, because then the bytes changed on the way.
    /// A mismatch against the caller's [`crate::PutOptions::crc32c`] fails
    /// again on every retry while the body differs from that value.
    #[error("the store received a body for {key:?} whose CRC32C does not match")]
    ChecksumMismatch {
        /// The key of the put.
        key: String,
    },
    /// The store refused to complete an upload in parts for a conditional
    /// write that raced it, and the upload cannot complete any more: S3 asks
    /// for a new upload that sends every part again. The completion created
    /// nothing.
    #[error("the upload in parts of {key:?} met a conditional conflict and must begin again")]
    UploadConflict {
        /// The key of the object that the upload creates.
        key: String,
    },
    /// Another writer changed the object under `key` during a check that
    /// needs it to stay put between its puts. Says nothing about what the
    /// store supports.
    #[error("another writer changed {key:?} during the check")]
    Contended {
        /// The key of the object the check writes.
        key: String,
    },
    /// The store refused the credentials or the permission, such as with an
    /// HTTP 401 or 403, or a filesystem that refuses every write. Nothing
    /// passes until an operator changes the credentials or the permissions.
    #[error("the store refused the credentials: {0}")]
    Auth(String),
    /// The bucket, or the root directory of an [`crate::FsStore`], does not
    /// exist. It holds the name of the bucket or the root.
    #[error("the bucket does not exist: {0}")]
    BucketNotFound(String),
    /// The object moved to an archive tier and needs a restore before a read.
    #[error("object {key:?} is archived")]
    Archived {
        /// The key of the archived object.
        key: String,
    },
    /// The store answered with something that the provider cannot read, such
    /// as a body without a field it needs or a file without a valid header.
    #[error("malformed store response: {0}")]
    Malformed(String),
    /// A sparse index entry contradicts the batch boundaries or headers of its log.
    #[error("{key:?}: index does not describe its log")]
    IndexMismatch {
        /// The key of the index checked against the log.
        key: String,
    },
    /// A read whose range starts at or past the end of the object. An empty
    /// object has no range that can be read.
    #[error("range {start}..{end} starts at or past the end of {key:?}")]
    InvalidRange {
        /// The key of the object.
        key: String,
        /// The first byte that the read asked for.
        start: u64,
        /// The end of the range that the read asked for, exclusive.
        end: u64,
    },
    /// A key that [`crate::validate_key`] or [`crate::validate_prefix`]
    /// refuses.
    #[error("invalid key {key:?}: it {reason}")]
    InvalidKey {
        /// The refused key.
        key: String,
        /// The rule that the key breaks, worded to follow "it".
        reason: &'static str,
    },
    /// The store or this crate refuses the request as it is, such as an empty
    /// range, too many keys in a delete, metadata that is not portable, or a
    /// 4xx answer of the store. It holds what is wrong.
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// The provider cannot do what the call asks safely, such as a
    /// [`crate::PutMode::IfAbsent`] that its store cannot decide atomically,
    /// or a put mode that the provider does not know.
    #[error("the store does not support {0}")]
    Unsupported(String),
    /// A call that writes reached a store that only reads, such as the store
    /// of another cluster, see [`crate::ReadOnlyStore`]. No provider got the
    /// call.
    #[error("the store is read-only, so it refused the {operation} of {key:?}")]
    ReadOnly {
        /// The refused call: `PUT`, `DELETE`, `COPY` or `COMPOSE`.
        operation: &'static str,
        /// The key of the call, the first key of a delete, or empty for a
        /// delete without keys.
        key: String,
    },
    /// The caller's [`crate::PutBody`] failed or broke its declared length.
    /// It holds the body's own error, unchanged.
    #[error("the put body failed: {0}")]
    Body(#[source] io::Error),
}

impl ObjectStoreError {
    /// The class a retry policy acts on.
    ///
    /// A failed body is permanent for the call that sent it: the caller owns
    /// the body and decides whether a new one can succeed.
    #[must_use]
    pub const fn class(&self) -> ErrorClass {
        match self {
            Self::NotFound { .. } => ErrorClass::NotFound,
            Self::PreconditionFailed { .. } => ErrorClass::PreconditionFailed,
            Self::Throttled(_)
            | Self::Unavailable(_)
            | Self::Transport(_)
            | Self::NotSent(_)
            | Self::ChecksumMismatch { .. }
            | Self::UploadConflict { .. }
            | Self::Contended { .. } => ErrorClass::Transient,
            Self::Auth(_)
            | Self::BucketNotFound(_)
            | Self::Archived { .. }
            | Self::Malformed(_)
            | Self::IndexMismatch { .. }
            | Self::InvalidRange { .. }
            | Self::InvalidKey { .. }
            | Self::InvalidRequest(_)
            | Self::Unsupported(_)
            | Self::ReadOnly { .. }
            | Self::Body(_) => ErrorClass::Permanent,
        }
    }

    /// Whether a put that failed with this error can still have stored its
    /// object: the store took the request and its answer was lost, or the
    /// answer does not say, see [`crate::ObjectStore::put`].
    #[must_use]
    pub const fn put_may_have_stored(&self) -> bool {
        matches!(
            self,
            Self::Throttled(_) | Self::Unavailable(_) | Self::Transport(_) | Self::Malformed(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_each_error_when_classifying_should_match_its_retry_class() {
        let key = || "a/b".to_owned();
        let cases = [
            (
                ObjectStoreError::NotFound { key: key() },
                ErrorClass::NotFound,
            ),
            (
                ObjectStoreError::PreconditionFailed { key: key() },
                ErrorClass::PreconditionFailed,
            ),
            (
                ObjectStoreError::Throttled("slow down".to_owned()),
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::Unavailable("503".to_owned()),
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::Transport("reset".to_owned()),
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::NotSent("refused".to_owned()),
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::ChecksumMismatch { key: key() },
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::UploadConflict { key: key() },
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::Contended { key: key() },
                ErrorClass::Transient,
            ),
            (
                ObjectStoreError::Auth("denied".to_owned()),
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::BucketNotFound("iggy".to_owned()),
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::Archived { key: key() },
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::Malformed("xml".to_owned()),
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::IndexMismatch { key: key() },
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::InvalidRange {
                    key: key(),
                    start: 5,
                    end: 6,
                },
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::InvalidKey {
                    key: key(),
                    reason: "is empty",
                },
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::InvalidRequest("empty range".to_owned()),
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::Unsupported("IfAbsent".to_owned()),
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::ReadOnly {
                    operation: "PUT",
                    key: key(),
                },
                ErrorClass::Permanent,
            ),
            (
                ObjectStoreError::Body(io::Error::other("read failed")),
                ErrorClass::Permanent,
            ),
        ];

        for (error, class) in cases {
            assert_eq!(error.class(), class, "{error}");
        }
    }

    #[test]
    fn given_each_put_failure_when_asking_whether_it_stored_should_say_so_only_without_a_refusal() {
        let key = || "a/b".to_owned();
        let maybe_stored = [
            ObjectStoreError::Throttled("slow down".to_owned()),
            ObjectStoreError::Unavailable("500".to_owned()),
            ObjectStoreError::Transport("reset".to_owned()),
            ObjectStoreError::Malformed("no etag".to_owned()),
        ];
        let stored_nothing = [
            ObjectStoreError::NotSent("refused".to_owned()),
            ObjectStoreError::ChecksumMismatch { key: key() },
            ObjectStoreError::UploadConflict { key: key() },
            ObjectStoreError::PreconditionFailed { key: key() },
            ObjectStoreError::Auth("denied".to_owned()),
            ObjectStoreError::InvalidRequest("metadata".to_owned()),
            ObjectStoreError::Body(io::Error::other("read failed")),
        ];

        for error in maybe_stored {
            assert!(error.put_may_have_stored(), "{error}");
        }
        for error in stored_nothing {
            assert!(!error.put_may_have_stored(), "{error}");
        }
    }
}
