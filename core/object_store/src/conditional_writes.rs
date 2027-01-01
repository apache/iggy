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

//! Check the store conditions that protect concurrent uploads and deletes.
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

/// Check conditional creates, replaces and deletes under the disposable probe
/// key of `replica` in `layout`.
///
/// The store must take a create of the free key, refuse a second create,
/// refuse a replace over an etag the object does not have and take one over
/// the etag it has. Each node checks under a key of its own, so the checks
/// of a cluster never meet, a node leaves one key behind at most, and no
/// other object of the root is written. A conditional delete with the wrong
/// etag must fail or explicitly report that it is unsupported. The check first
/// deletes any object left by a previous attempt.
///
/// # Errors
/// [`ObjectStoreError::Unsupported`] when the store violates a put condition
/// or deletes the probe despite a stale etag. [`ObjectStoreError::Contended`] when a refused put
/// met an object that another write left under the key, such as a put of
/// an earlier check that timed out and landed late. Any other error of a
/// put, a head or a delete.
pub async fn check_conditional_writes<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    replica: u8,
) -> Result<(), ObjectStoreError> {
    probe_conditional_writes(store, &layout.probe_key(replica)).await
}

/// Check that `store` decides conditional writes before a recovery by
/// `successor_cluster_uid` writes its record over a foreign root.
///
/// The probe key names the successor, see [`KeyLayout::recovery_probe_key`].
/// Two successors of one lost cluster both probe as replica 0, so each scopes
/// its probe and its cleanup to a key of its own and their checks never meet.
///
/// # Errors
/// As [`check_conditional_writes`].
pub async fn check_conditional_writes_for_recovery<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    successor_cluster_uid: u128,
    replica: u8,
) -> Result<(), ObjectStoreError> {
    probe_conditional_writes(
        store,
        &layout.recovery_probe_key(successor_cluster_uid, replica),
    )
    .await
}

/// Run the conditional-write probe under `key`, deleting what a crashed or
/// timed-out check left behind first and last.
async fn probe_conditional_writes<S: ObjectStore>(
    store: &S,
    key: &str,
) -> Result<(), ObjectStoreError> {
    delete_probe(store, key).await?;
    let checked = check_probe_key(store, key).await;
    let deleted = delete_probe(store, key).await;
    checked.and(deleted)
}

async fn delete_probe<S: ObjectStore>(store: &S, key: &str) -> Result<(), ObjectStoreError> {
    let outcome = store.delete(&[key.to_owned()]).await?;
    outcome
        .failed
        .into_iter()
        .next()
        .map_or(Ok(()), |failure| Err(failure.error))
}

async fn check_probe_key<S: ObjectStore>(store: &S, key: &str) -> Result<(), ObjectStoreError> {
    let created = match put(store, key, PutMode::IfAbsent).await {
        Ok(created) => created,
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            return match store.head(key).await {
                Ok(_) => Err(contended(key)),
                Err(ObjectStoreError::NotFound { .. }) => {
                    Err(ObjectStoreError::Unsupported(format!(
                        "conditional creates: a create-only put of the free key {key:?} was \
                         refused"
                    )))
                }
                Err(error) => Err(error),
            };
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
        Ok(stored) => {
            let current = match stored {
                Some(replacement_etag) => replacement_etag,
                None => store.head(key).await?.etag,
            };
            // Some compatible endpoints accept a DELETE but ignore If-Match.
            // Test only the disposable probe key before admitting mutations.
            match store.delete_if_match(key, &another_etag(&current)).await {
                Err(
                    ObjectStoreError::PreconditionFailed { .. } | ObjectStoreError::Unsupported(_),
                ) => Ok(()),
                Ok(()) => Err(ObjectStoreError::Unsupported(format!(
                    "conditional deletes: the store deleted {key:?} despite a different etag"
                ))),
                Err(error) => Err(error),
            }
        }
        // Only a refusal over the etag that the object still has shows
        // that the store does not take its own etags.
        Err(ObjectStoreError::PreconditionFailed { .. }) => match store.head(key).await {
            Ok(head) if head.etag == etag => Err(ObjectStoreError::Unsupported(format!(
                "conditional replaces: a put over {key:?} with the etag {etag:?} that the \
                 object has was refused, so the store does not take its own etags"
            ))),
            Ok(_) | Err(ObjectStoreError::NotFound { .. }) => Err(contended(key)),
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    }
}

fn contended(key: &str) -> ObjectStoreError {
    ObjectStoreError::Contended {
        key: key.to_owned(),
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
        honors_if_match: bool,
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
            if (self.honors_if_absent && options.mode == PutMode::IfAbsent)
                || (self.honors_if_match && matches!(options.mode, PutMode::IfMatch(_)))
            {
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

        async fn delete_if_match(&self, key: &str, _etag: &str) -> Result<(), ObjectStoreError> {
            delete_probe(&self.store, key).await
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
        let _: bool = THEIRS.claim(store, &layout()).await.unwrap();

        check_conditional_writes(store, &layout(), 0).await.unwrap();

        assert_only_identity_of_theirs(store).await;
    }

    /// Two successors of one lost cluster both probe as replica 0. Each scopes
    /// its probe to a key of its own, so one's cleanup never deletes the
    /// other's object and a compliant store never reads as unsupported.
    #[test]
    fn given_two_successors_probing_one_root_when_recovering_should_use_distinct_keys() {
        let store = MemoryStore::new();
        block_on(async {
            let _: bool = THEIRS.claim(&store, &layout()).await.unwrap();
            // The probe of each successor leaves an object under its own key
            // behind, standing in for a check that crashed mid-probe.
            let one = layout().recovery_probe_key(0x0b0b, 0);
            let two = layout().recovery_probe_key(0x0c0c, 0);
            assert_ne!(one, two);
            for key in [&one, &two] {
                let _: Option<String> = put(&store, key, PutMode::IfAbsent).await.unwrap();
            }

            // Each successor probes without touching the other's object.
            check_conditional_writes_for_recovery(&store, &layout(), 0x0b0b, 0)
                .await
                .unwrap();
            check_conditional_writes_for_recovery(&store, &layout(), 0x0c0c, 0)
                .await
                .unwrap();

            assert_only_identity_of_theirs(&store).await;
        });
    }

    #[test]
    fn given_store_that_ignores_if_none_match_when_checking_should_refuse_as_unsupported() {
        let store = IgnoresCondition {
            store: MemoryStore::new(),
            honors_if_absent: false,
            honors_if_match: false,
        };
        let _: bool = block_on(THEIRS.claim(&store, &layout())).unwrap();

        let result = block_on(check_conditional_writes(&store, &layout(), 0));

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
            honors_if_match: false,
        };
        let _: bool = block_on(THEIRS.claim(&store, &layout())).unwrap();

        let result = block_on(check_conditional_writes(&store, &layout(), 0));

        assert!(
            matches!(&result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("ignores If-Match")),
            "{result:?}"
        );
        block_on(assert_only_identity_of_theirs(&store));
    }

    #[test]
    fn given_a_store_that_ignores_conditional_delete_when_checking_should_refuse_it() {
        let store = IgnoresCondition {
            store: MemoryStore::new(),
            honors_if_absent: true,
            honors_if_match: true,
        };
        let result = block_on(check_conditional_writes(&store, &layout(), 0));
        assert!(
            matches!(result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("conditional deletes"))
        );
        assert!(store.store.is_empty());
    }

    #[test]
    fn given_store_that_refuses_its_own_etags_when_checking_should_refuse_as_unsupported() {
        let store = RefusesIfMatch(MemoryStore::new());
        let _: bool = block_on(THEIRS.claim(&store, &layout())).unwrap();

        let result = block_on(check_conditional_writes(&store, &layout(), 0));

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
        let _: bool = block_on(THEIRS.claim(&store, &layout())).unwrap();
        let claimed = store.calls().mutations().len();

        block_on(check_conditional_writes(&store, &layout(), 0)).unwrap();

        let identity_key = layout().identity_key();
        let mutations = store.calls().mutations();
        assert!(mutations.len() > claimed);
        for call in &mutations[claimed..] {
            let keys = match call {
                StoreCall::Put { key, .. } => vec![key.clone()],
                StoreCall::Delete { keys } => keys.clone(),
                other @ (StoreCall::GetRange { .. }
                | StoreCall::Head { .. }
                | StoreCall::List { .. }
                | StoreCall::Copy { .. }
                | StoreCall::Compose { .. }) => panic!("the check sent {other:?}"),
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
            let _: bool = THEIRS.claim(&store, &layout).await.unwrap();

            let results = futures::future::join_all(
                (0..3).map(|replica| check_conditional_writes(&store, &layout, replica)),
            )
            .await;

            for result in results {
                assert!(result.is_ok(), "{result:?}");
            }
            assert_only_identity_of_theirs(&store).await;
        });
    }

    /// A check that crashed or timed out leaves its probe object behind.
    #[test]
    fn given_a_probe_left_by_an_earlier_check_when_checking_should_pass_and_leave_no_probe() {
        let store = MemoryStore::new();
        let _: bool = block_on(THEIRS.claim(&store, &layout())).unwrap();
        let _: Option<String> =
            block_on(put(&store, &layout().probe_key(0), PutMode::Overwrite)).unwrap();

        block_on(check_conditional_writes(&store, &layout(), 0)).unwrap();

        block_on(assert_only_identity_of_theirs(&store));
    }

    /// All probe keys in this directory share its mutation lock.
    #[test]
    fn given_repeated_checks_on_a_filesystem_when_checking_should_leave_one_directory_lock() {
        let directory = tempfile::tempdir().unwrap();
        let fs = FsStore::new(directory.path());

        crate::contract::shard_runtime().block_on(async {
            let _: bool = THEIRS.claim(&fs, &layout()).await.unwrap();
            for _ in 0..3 {
                for replica in 0..2 {
                    check_conditional_writes(&fs, &layout(), replica)
                        .await
                        .unwrap();
                }
            }
        });

        let probes = directory.path().join(layout().probe_key(0));
        let entries = std::fs::read_dir(probes.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(entries, [".iggy-mutations.lock".to_owned()].into());
    }

    /// A store that decides every condition, where another write of the
    /// probe key lands right before the put of the check that `lands_before`
    /// names: the first create, or the replace over the right etag.
    struct LateWrite {
        store: MemoryStore,
        lands_before: PutMode,
    }

    impl ObjectStore for LateWrite {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            let lands = match (&self.lands_before, &options.mode) {
                (PutMode::IfAbsent, PutMode::IfAbsent) => self.store.head(key).await.is_err(),
                (PutMode::IfMatch(_), PutMode::IfMatch(etag)) => self
                    .store
                    .head(key)
                    .await
                    .is_ok_and(|head| &head.etag == etag),
                _ => false,
            };
            if lands {
                let _: Option<String> = put(&self.store, key, PutMode::Overwrite).await?;
            }
            self.store.put(key, body, options).await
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

    /// A put of a check that timed out can land late under the same key.
    /// The refusal it causes says nothing about the store.
    #[test]
    fn given_another_write_of_the_probe_key_during_the_check_when_checking_should_report_contention()
     {
        for lands_before in [PutMode::IfAbsent, PutMode::IfMatch(String::new())] {
            let store = LateWrite {
                store: MemoryStore::new(),
                lands_before: lands_before.clone(),
            };
            let _: bool = block_on(THEIRS.claim(&store.store, &layout())).unwrap();

            let result = block_on(check_conditional_writes(&store, &layout(), 0));

            assert!(
                matches!(&result, Err(ObjectStoreError::Contended { .. })),
                "{lands_before:?}: {result:?}"
            );
            block_on(assert_only_identity_of_theirs(&store));
        }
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
