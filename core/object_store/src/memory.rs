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

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::mem;
use std::ops::{Bound, Range};
use std::time::SystemTime;

use bytes::{Bytes, BytesMut};
use futures::StreamExt;

use crate::error::ObjectStoreError;
use crate::store::{
    DeleteFailure, DeleteOutcome, ListPage, ListRequest, ListedObject, ObjectMeta, ObjectRange,
    ObjectStore, PutBody, PutMode, PutOptions, PutOutcome, UserMetadata, validate_delete,
    validate_key, validate_metadata, validate_prefix, validate_range,
};

/// The most bytes that [`read_body`] reserves up front for a body of several
/// pieces. The declared length is not checked against the pieces yet.
const MAX_BODY_RESERVATION: usize = 64 * 1024 * 1024;

/// An [`ObjectStore`] in memory, with no faults.
///
/// Every call answers at once, except that a put waits for its body. A put
/// decides [`PutMode::IfAbsent`] after its body ends, when it inserts the
/// object. It lets tests run against the trait before any provider exists.
/// It keeps the contract, which [`crate::contract`] checks.
#[derive(Debug, Default)]
pub struct MemoryStore {
    objects: RefCell<Objects>,
}

/// The objects of a store in memory, and the number of puts that committed.
#[derive(Debug, Default)]
pub struct Objects {
    objects: BTreeMap<String, StoredObject>,
    puts: u64,
}

#[derive(Debug)]
struct StoredObject {
    bytes: Bytes,
    metadata: UserMetadata,
    etag: String,
    last_modified: SystemTime,
    crc32c: u32,
}

impl MemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every key, in byte order.
    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        self.objects.borrow().keys()
    }

    /// How many objects the store holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.objects.borrow().len()
    }

    /// Whether the store holds no object.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.objects.borrow().len() == 0
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the in-memory store answers without awaiting, by design, and reads or changes \
              its objects at the first poll, as a provider does, not when the call builds the future"
)]
impl ObjectStore for MemoryStore {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        validate_key(key)?;
        validate_metadata(&options.metadata)?;
        let bytes = read_body(body).await?;
        let crc32c = checked_crc32c(key, &bytes, options)?;
        let mut objects = self.objects.borrow_mut();
        objects.insert(key, bytes, crc32c, options, SystemTime::now())
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        validate_key(key)?;
        validate_range(&range)?;
        self.objects.borrow().get_range(key, &range)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        validate_key(key)?;
        self.objects.borrow().head(key)
    }

    async fn delete_if_match(&self, key: &str, etag: &str) -> Result<(), ObjectStoreError> {
        validate_key(key)?;
        self.objects.borrow_mut().delete_if_match(key, etag)
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        validate_delete(keys)?;
        Ok(self.objects.borrow_mut().delete(keys))
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        validate_prefix(request.prefix)?;
        Ok(self.objects.borrow().list(request))
    }
}

/// The whole body of a put. A body of one piece is kept as it came, without
/// a copy.
///
/// # Errors
/// [`ObjectStoreError::Body`] when a piece of the body fails.
pub async fn read_body(body: PutBody) -> Result<Bytes, ObjectStoreError> {
    let reservation = usize::try_from(body.len())
        .unwrap_or(usize::MAX)
        .min(MAX_BODY_RESERVATION);
    let mut pieces = body.into_pieces();
    let mut whole = Bytes::new();
    let mut joined = BytesMut::new();
    while let Some(piece) = pieces.next().await {
        let piece = piece.map_err(ObjectStoreError::Body)?;
        if whole.is_empty() && joined.is_empty() {
            whole = piece;
            continue;
        }
        if joined.is_empty() {
            joined.reserve(reservation.max(whole.len() + piece.len()));
            joined.extend_from_slice(&mem::take(&mut whole));
        }
        joined.extend_from_slice(&piece);
    }
    Ok(if joined.is_empty() {
        whole
    } else {
        joined.freeze()
    })
}

/// The CRC32C of `bytes`, which must equal the one that `options` declares.
///
/// # Errors
/// [`ObjectStoreError::ChecksumMismatch`] when it does not.
pub fn checked_crc32c(
    key: &str,
    bytes: &[u8],
    options: &PutOptions,
) -> Result<u32, ObjectStoreError> {
    let crc32c = crc32c::crc32c(bytes);
    if options.crc32c.is_some_and(|expected| expected != crc32c) {
        return Err(ObjectStoreError::ChecksumMismatch {
            key: key.to_owned(),
        });
    }
    Ok(crc32c)
}

impl Objects {
    /// Every key, in byte order.
    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        self.objects.keys().cloned().collect()
    }

    /// How many objects are held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    /// Whether no object is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    /// The bytes under `key`.
    #[must_use]
    pub fn bytes(&self, key: &str) -> Option<Bytes> {
        self.objects.get(key).map(|object| object.bytes.clone())
    }

    /// Commits a put whose body arrived whole, as modified at
    /// `last_modified`, and decides [`PutMode::IfAbsent`] now. Returns the
    /// etag of the object it stored.
    ///
    /// # Errors
    /// [`ObjectStoreError::PreconditionFailed`] for a [`PutMode::IfAbsent`]
    /// put over an object, and for a [`PutMode::IfMatch`] put that finds no
    /// object of its etag.
    pub fn insert(
        &mut self,
        key: &str,
        bytes: Bytes,
        crc32c: u32,
        options: &PutOptions,
        last_modified: SystemTime,
    ) -> Result<PutOutcome, ObjectStoreError> {
        // No wildcard: a new mode must decide here, and never falls back to
        // an overwrite.
        let current = self.objects.get(key);
        let allowed = match &options.mode {
            PutMode::Overwrite => true,
            PutMode::IfAbsent => current.is_none(),
            PutMode::IfMatch(etag) => current.is_some_and(|object| object.etag == *etag),
        };
        if !allowed {
            return Err(ObjectStoreError::PreconditionFailed {
                key: key.to_owned(),
            });
        }
        self.puts += 1;
        let etag = format!("{:016x}", self.puts);
        let _: Option<StoredObject> = self.objects.insert(
            key.to_owned(),
            StoredObject {
                bytes,
                metadata: options.metadata.clone(),
                etag: etag.clone(),
                last_modified,
                crc32c,
            },
        );
        Ok(PutOutcome::with_etag(etag))
    }

    /// # Errors
    /// [`ObjectStoreError::NotFound`] for a missing key, and
    /// [`ObjectStoreError::InvalidRange`] for a range that starts past the
    /// object.
    pub fn get_range(
        &self,
        key: &str,
        range: &Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        let object = self.objects.get(key).ok_or_else(|| not_found(key))?;
        let bytes = &object.bytes;
        let start = usize::try_from(range.start)
            .ok()
            .filter(|&start| start < bytes.len())
            .ok_or_else(|| ObjectStoreError::InvalidRange {
                key: key.to_owned(),
                start: range.start,
                end: range.end,
            })?;
        let end = usize::try_from(range.end).map_or(bytes.len(), |end| end.min(bytes.len()));
        Ok(ObjectRange {
            bytes: bytes.slice(start..end),
            etag: object.etag.clone(),
            size: bytes.len() as u64,
        })
    }

    /// # Errors
    /// [`ObjectStoreError::NotFound`] for a missing key.
    pub fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        let object = self.objects.get(key).ok_or_else(|| not_found(key))?;
        Ok(ObjectMeta {
            size: object.bytes.len() as u64,
            etag: object.etag.clone(),
            last_modified: object.last_modified,
            filesystem_revision: None,
            metadata: object.metadata.clone(),
            crc32c: Some(object.crc32c),
        })
    }

    /// Delete the inspected version. A missing key counts as deleted.
    ///
    /// # Errors
    /// [`ObjectStoreError::PreconditionFailed`] if another version is present.
    pub fn delete_if_match(&mut self, key: &str, etag: &str) -> Result<(), ObjectStoreError> {
        if let Some(object) = self.objects.get(key) {
            if object.etag != etag {
                return Err(ObjectStoreError::PreconditionFailed {
                    key: key.to_owned(),
                });
            }
            let _: Option<StoredObject> = self.objects.remove(key);
        }
        Ok(())
    }

    /// Removes the object under each of `keys`. A missing key counts as
    /// deleted, and a key that [`validate_key`] refuses goes to
    /// [`DeleteOutcome::failed`].
    pub fn delete(&mut self, keys: &[String]) -> DeleteOutcome {
        let mut outcome = DeleteOutcome::default();
        for key in keys {
            match validate_key(key) {
                Ok(()) => {
                    let _: Option<StoredObject> = self.objects.remove(key);
                }
                Err(error) => outcome.failed.push(DeleteFailure {
                    key: key.clone(),
                    error,
                }),
            }
        }
        outcome
    }

    /// One page of the objects under the request's prefix, after its
    /// continuation, in the byte order of their keys.
    #[must_use]
    pub fn list(&self, request: &ListRequest<'_>) -> ListPage {
        // A continuation from another listing can sort before the prefix,
        // and the scan must still start inside it.
        let start = match request.continuation {
            Some(after) if after >= request.prefix => Bound::Excluded(after),
            _ => Bound::Included(request.prefix),
        };
        let mut matching = self
            .objects
            .range::<str, _>((start, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(request.prefix));
        let listed: Vec<ListedObject> = matching
            .by_ref()
            .take(request.page_len())
            .map(|(key, object)| ListedObject {
                key: key.clone(),
                size: object.bytes.len() as u64,
                etag: object.etag.clone(),
                last_modified: object.last_modified,
            })
            .collect();
        let next = matching
            .next()
            .and_then(|_| listed.last())
            .map(|last| last.key.clone());
        ListPage {
            objects: listed,
            next,
        }
    }
}

fn not_found(key: &str) -> ObjectStoreError {
    ObjectStoreError::NotFound {
        key: key.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::executor::block_on;

    use super::*;

    #[test]
    fn given_put_when_heading_should_stamp_current_time_and_new_etag() {
        let store = MemoryStore::new();
        let before = SystemTime::now();
        let put = |bytes: &'static [u8]| {
            let _: crate::PutOutcome = block_on(store.put(
                "a/b",
                PutBody::from_bytes(Bytes::from_static(bytes)),
                &PutOptions::default(),
            ))
            .unwrap();
            block_on(store.head("a/b")).unwrap()
        };

        let first = put(b"first");
        let second = put(b"second");

        assert!(first.last_modified >= before);
        assert!(first.last_modified <= SystemTime::now() + Duration::from_secs(1));
        assert_ne!(first.etag, second.etag);
        assert_eq!(second.crc32c, Some(crc32c::crc32c(b"second")));
        assert_eq!(store.len(), 1);
        assert!(!store.is_empty());
    }

    #[test]
    fn given_an_etag_when_putting_if_it_matches_should_replace_only_the_object_of_that_etag() {
        let store = MemoryStore::new();
        let put = |bytes: &'static [u8], mode: PutMode| {
            block_on(store.put(
                "a/b",
                PutBody::from_bytes(Bytes::from_static(bytes)),
                &PutOptions {
                    mode,
                    ..PutOptions::default()
                },
            ))
        };
        let refused = |result: Result<PutOutcome, ObjectStoreError>| {
            matches!(result, Err(ObjectStoreError::PreconditionFailed { .. }))
        };

        assert!(refused(put(b"none", PutMode::IfMatch("0".to_owned()))));
        let first = put(b"first", PutMode::Overwrite).unwrap().etag.unwrap();
        assert_eq!(block_on(store.head("a/b")).unwrap().etag, first);
        let _: crate::PutOutcome = put(b"second", PutMode::IfMatch(first.clone())).unwrap();

        assert!(refused(put(b"stale", PutMode::IfMatch(first))));
        let stored = block_on(store.get_range("a/b", 0..u64::MAX)).unwrap();
        assert_eq!(stored.bytes, Bytes::from_static(b"second"));
    }

    #[test]
    fn given_foreign_continuation_when_listing_should_stay_inside_prefix() {
        let store = MemoryStore::new();
        for key in ["a/1", "b/1", "b/2"] {
            let _: crate::PutOutcome = block_on(store.put(
                key,
                PutBody::from_bytes(Bytes::from_static(b"x")),
                &PutOptions::default(),
            ))
            .unwrap();
        }

        let page = block_on(store.list(&ListRequest::new("b/").after("a/1"))).unwrap();

        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|object| object.key.as_str())
            .collect();
        assert_eq!(keys, ["b/1", "b/2"]);
        assert_eq!(page.next, None);
    }
}
