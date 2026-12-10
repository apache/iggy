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

//! The check that a store decides the conditional puts which writers that
//! can race rely on.
//!
//! Every object that two writers can race to create is created with
//! [`PutMode::IfAbsent`], and the primary of a partition replaces its
//! manifest with [`PutMode::IfMatch`]. A store that ignores either condition
//! lets both writers win. Some S3-compatible stores take `If-None-Match` and
//! ignore `If-Match`.

use crate::error::ObjectStoreError;
use crate::layout::KeyLayout;
use crate::store::{ObjectStore, PutBody, PutMode, PutOptions, UserMetadata};

const PROBE_BODY: &[u8] = b"iggy conditional write probe\n";

/// Check that `store` decides conditional creates and replaces, with puts
/// under a probe key of `layout` that only this call writes, which it then
/// deletes.
///
/// The store must take a create of the free key, refuse a second create,
/// refuse a replace over an etag the object does not have and take one over
/// the etag it has. The key is new on every call, so checks that run at once
/// never meet, and no other object of the root is written.
///
/// # Errors
/// [`ObjectStoreError::Unsupported`] when the store took or refused a put
/// against its condition, and any other error of a put, a head or the
/// delete.
pub async fn check_conditional_writes<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
) -> Result<(), ObjectStoreError> {
    let key = layout.probe_key(rand::random());
    let checked = check_probe_key(store, &key).await;
    let deleted = match store.delete(std::slice::from_ref(&key)).await {
        Ok(outcome) => outcome
            .failed
            .into_iter()
            .next()
            .map_or(Ok(()), |failure| Err(failure.error)),
        Err(error) => Err(error),
    };
    checked.and(deleted)
}

async fn check_probe_key<S: ObjectStore>(store: &S, key: &str) -> Result<(), ObjectStoreError> {
    let created = match put(store, key, PutMode::IfAbsent).await {
        Ok(created) => created,
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            return Err(ObjectStoreError::Unsupported(format!(
                "conditional creates: a create-only put of the free key {key:?} was refused"
            )));
        }
        Err(error) => return Err(error),
    };
    match put(store, key, PutMode::IfAbsent).await {
        Ok(_) => {
            return Err(ObjectStoreError::Unsupported(format!(
                "conditional creates: a create-only put over the existing object {key:?} \
                 succeeded, so the store ignores the condition"
            )));
        }
        Err(ObjectStoreError::PreconditionFailed { .. }) => {}
        Err(error) => return Err(error),
    }
    // No other writer uses the key, so a head after the put reads this put.
    let etag = match created {
        Some(etag) => etag,
        None => store.head(key).await?.etag,
    };
    match put(store, key, PutMode::IfMatch(another_etag(&etag))).await {
        Ok(_) => {
            return Err(ObjectStoreError::Unsupported(format!(
                "conditional replaces: a put over {key:?} with an etag the object does not have \
                 succeeded, so the store ignores If-Match"
            )));
        }
        Err(ObjectStoreError::PreconditionFailed { .. }) => {}
        Err(error) => return Err(error),
    }
    match put(store, key, PutMode::IfMatch(etag.clone())).await {
        Ok(_) => Ok(()),
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            Err(ObjectStoreError::Unsupported(format!(
                "conditional replaces: a put over {key:?} with the etag {etag:?} that the object \
                 has was refused, so the store does not take its own etags"
            )))
        }
        Err(error) => Err(error),
    }
}

/// Put the probe body under `key` with `mode`, returning the etag of the
/// stored object when the store names it.
async fn put<S: ObjectStore>(
    store: &S,
    key: &str,
    mode: PutMode,
) -> Result<Option<String>, ObjectStoreError> {
    let options = PutOptions {
        mode,
        metadata: UserMetadata::default(),
        crc32c: Some(crc32c::crc32c(PROBE_BODY)),
        ..PutOptions::default()
    };
    store
        .put(key, PutBody::from_bytes(PROBE_BODY), &options)
        .await
        .map(|outcome| outcome.etag)
}

/// An etag of the same form as `etag` that differs from it in its last
/// character, so a provider that parses an etag, as GCS parses a
/// generation, takes it.
fn another_etag(etag: &str) -> String {
    let mut another = etag.to_owned();
    let last = if another.pop() == Some('0') { '1' } else { '0' };
    another.push(last);
    another
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use futures::executor::block_on;

    use super::*;
    use crate::fs::FsStore;
    use crate::identity::{IdentityRead, StoreIdentity};
    use crate::memory::MemoryStore;
    use crate::mock_s3::{MockS3Latency, MockS3Store};
    use crate::recording::{RecordingStore, StoreCall};
    use crate::store::{DeleteOutcome, ListPage, ListRequest, ObjectMeta, ObjectRange, PutOutcome};

    /// A store that takes every put as an overwrite, as a store does that
    /// ignores `If-None-Match`, or with `honors_if_absent` only every put of
    /// `If-Match`, as some S3-compatible stores do.
    struct IgnoresCondition {
        store: MemoryStore,
        honors_if_absent: bool,
    }

    /// A store that refuses every put over an etag, as a store does that
    /// does not take its own etags.
    struct RefusesIfMatch(MemoryStore);

    impl ObjectStore for IgnoresCondition {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            if self.honors_if_absent && options.mode == PutMode::IfAbsent {
                return self.store.put(key, body, options).await;
            }
            let overwrite = PutOptions {
                mode: PutMode::Overwrite,
                ..options.clone()
            };
            self.store.put(key, body, &overwrite).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            self.store.get_range(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.store.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.store.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.store.list(request).await
        }
    }

    impl ObjectStore for RefusesIfMatch {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            if matches!(options.mode, PutMode::IfMatch(_)) {
                return Err(ObjectStoreError::PreconditionFailed {
                    key: key.to_owned(),
                });
            }
            self.0.put(key, body, options).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            self.0.get_range(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.0.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.0.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.0.list(request).await
        }
    }

    const THEIRS: StoreIdentity = StoreIdentity { cluster_uid: 7 };

    fn layout() -> KeyLayout {
        KeyLayout::new("tenant/iggy").unwrap()
    }

    /// The check leaves the store as it found it: only the identity object
    /// that another cluster claimed.
    async fn assert_only_identity_of_theirs<S: ObjectStore>(store: &S) {
        assert_eq!(
            StoreIdentity::read(store, &layout()).await.unwrap(),
            IdentityRead::Found(THEIRS)
        );
        let page = store
            .list(&ListRequest::new(&layout().meta_prefix()))
            .await
            .unwrap();
        let keys: Vec<_> = page.objects.into_iter().map(|listed| listed.key).collect();
        assert_eq!(keys, vec![layout().identity_key()]);
    }

    #[test]
    fn given_stores_that_decide_conditional_writes_when_checking_should_pass_and_leave_no_probe() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryStore::new();
        let mock_s3 = MockS3Store::new(MockS3Latency::default());
        let fs = FsStore::new(directory.path());

        crate::contract::shard_runtime().block_on(async {
            check_passes(&memory).await;
            check_passes(&mock_s3).await;
            check_passes(&fs).await;
        });
    }

    async fn check_passes<S: ObjectStore>(store: &S) {
        THEIRS.claim(store, &layout()).await.unwrap();

        check_conditional_writes(store, &layout()).await.unwrap();

        assert_only_identity_of_theirs(store).await;
    }

    #[test]
    fn given_store_that_ignores_if_none_match_when_checking_should_refuse_as_unsupported() {
        let store = IgnoresCondition {
            store: MemoryStore::new(),
            honors_if_absent: false,
        };
        block_on(THEIRS.claim(&store, &layout())).unwrap();

        let result = block_on(check_conditional_writes(&store, &layout()));

        assert!(
            matches!(&result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("ignores the condition")),
            "{result:?}"
        );
        block_on(assert_only_identity_of_theirs(&store));
    }

    #[test]
    fn given_store_that_ignores_if_match_when_checking_should_refuse_as_unsupported() {
        let store = IgnoresCondition {
            store: MemoryStore::new(),
            honors_if_absent: true,
        };
        block_on(THEIRS.claim(&store, &layout())).unwrap();

        let result = block_on(check_conditional_writes(&store, &layout()));

        assert!(
            matches!(&result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("ignores If-Match")),
            "{result:?}"
        );
        block_on(assert_only_identity_of_theirs(&store));
    }

    #[test]
    fn given_store_that_refuses_its_own_etags_when_checking_should_refuse_as_unsupported() {
        let store = RefusesIfMatch(MemoryStore::new());
        block_on(THEIRS.claim(&store, &layout())).unwrap();

        let result = block_on(check_conditional_writes(&store, &layout()));

        assert!(
            matches!(&result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("does not take its own etags")),
            "{result:?}"
        );
        block_on(assert_only_identity_of_theirs(&store));
    }

    /// The identity object may name a cluster that took the root over since
    /// this node read it, so the check never writes it.
    #[test]
    fn given_a_claimed_root_when_checking_should_never_write_the_identity_object() {
        let store = RecordingStore::new(MemoryStore::new());
        block_on(THEIRS.claim(&store, &layout())).unwrap();
        let claimed = store.calls().mutations().len();

        block_on(check_conditional_writes(&store, &layout())).unwrap();

        let identity_key = layout().identity_key();
        let mutations = store.calls().mutations();
        assert!(mutations.len() > claimed);
        for call in &mutations[claimed..] {
            let keys = match call {
                StoreCall::Put { key, .. } => vec![key.clone()],
                StoreCall::Delete { keys } => keys.clone(),
                other => panic!("the check sent {other:?}"),
            };
            assert!(!keys.contains(&identity_key), "{call:?}");
        }
        block_on(assert_only_identity_of_theirs(&store));
    }

    /// Every node of a cluster checks the same root, so checks that run at
    /// once must not meet.
    #[test]
    fn given_checks_running_at_once_when_checking_should_all_pass() {
        let store = MockS3Store::new(MockS3Latency {
            put: std::time::Duration::from_millis(5),
            ..MockS3Latency::default()
        });

        crate::contract::shard_runtime().block_on(async {
            let layout = layout();
            THEIRS.claim(&store, &layout).await.unwrap();

            let results = futures::future::join_all(
                (0..3).map(|_| check_conditional_writes(&store, &layout)),
            )
            .await;

            for result in results {
                assert!(result.is_ok(), "{result:?}");
            }
            assert_only_identity_of_theirs(&store).await;
        });
    }

    /// The wrong etag of the check has the form of the right one, so a
    /// provider that parses an etag sends it.
    #[test]
    fn given_etags_when_making_another_should_differ_in_the_last_character_only() {
        for (etag, another) in [
            ("1700000000000042", "1700000000000040"),
            ("1700000000000040", "1700000000000041"),
            (
                "9b2cf535f27731c974343645a3985328",
                "9b2cf535f27731c974343645a3985320",
            ),
            ("", "0"),
        ] {
            assert_eq!(another_etag(etag), another);
        }
    }
}
