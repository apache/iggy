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

//! A store that records the calls that reach it, for tests that show which
//! calls get to a provider.

use std::cell::RefCell;
use std::ops::Range;
use std::rc::Rc;
use std::time::Duration;

use crate::copy::{ComposeSource, CopiedObject, CopySource};
use crate::error::ObjectStoreError;
use crate::store::{
    DeleteOutcome, ListPage, ListRequest, ObjectMeta, ObjectRange, ObjectStore, PutBody, PutMode,
    PutOptions, PutOutcome, VerificationProgress,
};

/// One call that reached a [`RecordingStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreCall {
    /// A put, with its body and metadata left out.
    Put {
        /// The key of the put.
        key: String,
        /// The condition of the put.
        mode: PutMode,
    },
    /// A ranged read.
    GetRange {
        /// The key of the read.
        key: String,
        /// The range that the read asked for.
        range: Range<u64>,
    },
    /// A head.
    Head {
        /// The key of the head.
        key: String,
    },
    /// A batch delete.
    Delete {
        /// The keys of the batch, in the order given.
        keys: Vec<String>,
    },
    /// One page of a listing.
    List {
        /// The prefix of the listing.
        prefix: String,
    },
    /// A server-side copy, with or without an admission check.
    Copy {
        /// The key of the source object.
        from: String,
        /// The key of the new object.
        to: String,
    },
    /// A compose of objects of the store into one.
    Compose {
        /// The keys of the sources, in order.
        sources: Vec<String>,
        /// The key of the new object.
        to: String,
    },
}

impl StoreCall {
    /// Whether the call can change the store: a put, conditional or not, a
    /// delete, a copy or a compose.
    #[must_use]
    pub const fn mutates(&self) -> bool {
        matches!(
            self,
            Self::Put { .. } | Self::Delete { .. } | Self::Copy { .. } | Self::Compose { .. }
        )
    }
}

/// The calls that a [`RecordingStore`] got, in order. A test keeps this
/// handle after the store moves into the code under test.
#[derive(Debug, Clone, Default)]
pub struct StoreCalls {
    calls: Rc<RefCell<Vec<StoreCall>>>,
}

impl StoreCalls {
    /// Every call so far, in the order the store got them.
    #[must_use]
    pub fn all(&self) -> Vec<StoreCall> {
        self.calls.borrow().clone()
    }

    /// The calls that can change the store, see [`StoreCall::mutates`].
    #[must_use]
    pub fn mutations(&self) -> Vec<StoreCall> {
        self.calls
            .borrow()
            .iter()
            .filter(|call| call.mutates())
            .cloned()
            .collect()
    }

    fn push(&self, call: StoreCall) {
        self.calls.borrow_mut().push(call);
    }
}

/// An [`ObjectStore`] that records each call and then passes it to the
/// store it wraps. A call is recorded before the inner store answers, so a
/// call that never ends still shows.
#[derive(Debug, Default)]
pub struct RecordingStore<S> {
    inner: S,
    calls: StoreCalls,
}

impl<S> RecordingStore<S> {
    /// A store that records each call before it passes it to `inner`.
    #[must_use]
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            calls: StoreCalls::default(),
        }
    }

    /// The calls that this store got, and gets from now on.
    #[must_use]
    pub fn calls(&self) -> StoreCalls {
        self.calls.clone()
    }
}

impl<S: ObjectStore> ObjectStore for RecordingStore<S> {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        self.calls.push(StoreCall::Put {
            key: key.to_owned(),
            mode: options.mode.clone(),
        });
        self.inner.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        self.calls.push(StoreCall::GetRange {
            key: key.to_owned(),
            range: range.clone(),
        });
        self.inner.get_range(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        self.calls.push(StoreCall::Head {
            key: key.to_owned(),
        });
        self.inner.head(key).await
    }

    async fn head_verified(&self, key: &str, size: u64) -> Result<ObjectMeta, ObjectStoreError> {
        self.calls.push(StoreCall::Head {
            key: key.to_owned(),
        });
        self.inner.head_verified(key, size).await
    }

    fn verification_read_budget(&self, size: u64) -> Duration {
        self.inner.verification_read_budget(size)
    }

    async fn head_verified_indexed(
        &self,
        log: &str,
        index: &str,
        size: u64,
        check: &dyn crate::store::IndexedLogCheck,
        progress: &VerificationProgress,
    ) -> Result<Option<(ObjectMeta, ObjectMeta)>, ObjectStoreError> {
        self.calls.push(StoreCall::Head {
            key: log.to_owned(),
        });
        self.calls.push(StoreCall::Head {
            key: index.to_owned(),
        });
        self.inner
            .head_verified_indexed(log, index, size, check, progress)
            .await
    }

    async fn delete_if_match(&self, key: &str, etag: &str) -> Result<(), ObjectStoreError> {
        self.calls.push(StoreCall::Delete {
            keys: vec![key.to_owned()],
        });
        self.inner.delete_if_match(key, etag).await
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        self.calls.push(StoreCall::Delete {
            keys: keys.to_vec(),
        });
        self.inner.delete(keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        self.calls.push(StoreCall::List {
            prefix: request.prefix.to_owned(),
        });
        self.inner.list(request).await
    }

    async fn copy_from(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        size: u64,
    ) -> Result<CopiedObject, ObjectStoreError> {
        self.calls.push(StoreCall::Copy {
            from: from.to_owned(),
            to: to.to_owned(),
        });
        self.inner.copy_from(source, from, to, size).await
    }

    async fn copy_from_admitted(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        size: u64,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> Result<CopiedObject, ObjectStoreError> {
        self.calls.push(StoreCall::Copy {
            from: from.to_owned(),
            to: to.to_owned(),
        });
        self.inner
            .copy_from_admitted(source, from, to, size, admits)
            .await
    }

    async fn compose(
        &self,
        sources: &[ComposeSource],
        to: &str,
        len: u64,
        crc32c: u32,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> Result<(), ObjectStoreError> {
        self.calls.push(StoreCall::Compose {
            sources: sources.iter().map(|source| source.key.clone()).collect(),
            to: to.to_owned(),
        });
        self.inner.compose(sources, to, len, crc32c, admits).await
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use bytes::Bytes;
    use futures::executor::block_on;

    use super::*;
    use crate::contract::shard_runtime;
    use crate::fs::FsStore;
    use crate::memory::MemoryStore;

    #[test]
    fn given_a_recorded_fs_store_when_verifying_should_detect_body_corruption() {
        let directory = tempfile::tempdir().unwrap();
        let key = "a/object";
        let body = b"body";
        let size = body.len() as u64;
        let inner = FsStore::new(directory.path());
        let budget = inner.verification_read_budget(size);
        shard_runtime().block_on(async {
            inner
                .put(
                    key,
                    PutBody::from_bytes(body.as_slice()),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
            let store = RecordingStore::new(inner);
            assert_eq!(
                store.head_verified(key, size).await.unwrap().crc32c,
                Some(crc32c::crc32c(body))
            );

            let path = directory.path().join(key);
            let mut bytes = std::fs::read(&path).unwrap();
            *bytes.last_mut().unwrap() ^= 1;
            std::fs::write(path, bytes).unwrap();
            assert!(matches!(
                store.head_verified(key, size).await,
                Err(ObjectStoreError::Malformed(_))
            ));
            assert_eq!(store.verification_read_budget(size), budget);
            assert_eq!(
                store.calls().all(),
                vec![
                    StoreCall::Head {
                        key: key.to_owned()
                    };
                    2
                ]
            );
        });
    }

    #[test]
    fn given_calls_when_recording_should_keep_each_in_order_and_pass_it_on() {
        let store = RecordingStore::new(MemoryStore::new());
        let calls = store.calls();
        let key = "iggy/meta/identity".to_owned();

        block_on(store.put(
            &key,
            PutBody::from_bytes(Bytes::from_static(b"claim")),
            &PutOptions::default(),
        ))
        .unwrap();
        block_on(store.get_range(&key, 0..5)).unwrap();
        block_on(store.head(&key)).unwrap();
        block_on(store.list(&ListRequest::new("iggy/"))).unwrap();
        let deleted = block_on(store.delete(std::slice::from_ref(&key))).unwrap();

        assert!(deleted.failed.is_empty());

        assert_eq!(
            calls.all(),
            vec![
                StoreCall::Put {
                    key: key.clone(),
                    mode: PutMode::Overwrite,
                },
                StoreCall::GetRange {
                    key: key.clone(),
                    range: 0..5,
                },
                StoreCall::Head { key: key.clone() },
                StoreCall::List {
                    prefix: "iggy/".to_owned(),
                },
                StoreCall::Delete {
                    keys: vec![key.clone()],
                },
            ]
        );
        assert_eq!(
            calls.mutations(),
            vec![
                StoreCall::Put {
                    key: key.clone(),
                    mode: PutMode::Overwrite,
                },
                StoreCall::Delete { keys: vec![key] },
            ]
        );
    }
}
