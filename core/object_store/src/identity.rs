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

//! The store identity object, which claims a root for one cluster.
//!
//! Matching configuration cannot prove that every node of a cluster reaches
//! the same store: per-node `fs` directories at one path, or a `MinIO` on
//! each node's `localhost`, look the same to each node. So the cluster writes this
//! object once under its root, by a conditional create, and each node reads
//! it back through its own store.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use crate::error::ObjectStoreError;
use crate::layout::KeyLayout;
use crate::store::{ObjectRange, ObjectStore, PutBody, PutMode, PutOptions, UserMetadata};

/// The first line of the object, which names its format.
const HEADER: &str = "iggy-store-identity 1";

/// The most bytes that a read of the object takes. [`StoreIdentity`] writes
/// 67, so a larger object is not one that it wrote.
pub const MAX_IDENTITY_LEN: u64 = 1024;

/// How many times [`StoreIdentity::check_conditional_replace`] starts over
/// when another writer changed the etag that it put over.
const REPLACE_CHECK_ATTEMPTS: u32 = 5;

/// What the store identity object holds: the id of the cluster lifetime that
/// owns the root.
///
/// The object is two lines of text, so an operator can read it with any client
/// of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreIdentity {
    pub cluster_uid: u128,
}

/// Bytes under the identity key that [`StoreIdentity`] did not write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the store identity object holds bytes that this build did not write")]
pub struct InvalidStoreIdentity;

/// What a read of the identity object under a root found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityRead {
    /// No object is under the key, so no cluster claimed the root.
    Missing,
    Found(StoreIdentity),
    /// An object that [`StoreIdentity`] did not write. No cluster that this
    /// build knows owns the root, so nothing under it is safe to use.
    Invalid,
}

impl StoreIdentity {
    /// Write this identity under the identity key of `layout`, unless an
    /// object is there already. Returns `true` when this call wrote the
    /// object, and `false` when it found one, whatever that object holds.
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] from a store that cannot create an
    /// object only when its key is free, and any other error of the put.
    pub async fn claim<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<bool, ObjectStoreError> {
        let body = self.to_string();
        let options = PutOptions {
            mode: PutMode::IfAbsent,
            metadata: UserMetadata::default(),
            crc32c: Some(crc32c::crc32c(body.as_bytes())),
            ..PutOptions::default()
        };
        match store
            .put(&layout.identity_key(), PutBody::from_bytes(body), &options)
            .await
        {
            Ok(_) => Ok(true),
            Err(ObjectStoreError::PreconditionFailed { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Check that `store` honors [`PutMode::IfAbsent`], by putting this
    /// identity under the identity key of `layout` once more as a
    /// conditional create. Call it only once the object there holds this
    /// identity: a store that decides conditional creates refuses the put,
    /// and one that ignores the condition writes the same bytes again.
    ///
    /// Every object that two writers can race on is created this way, so a
    /// store that ignores the condition lets both of them win.
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] when the store took the put, and any
    /// other error of the put but [`ObjectStoreError::PreconditionFailed`].
    pub async fn check_conditional_create<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        if self.claim(store, layout).await? {
            return Err(ObjectStoreError::Unsupported(format!(
                "conditional creates: a create-only put over the existing object {:?} \
                 succeeded, so the store ignores the condition",
                layout.identity_key()
            )));
        }
        Ok(())
    }

    /// Check that `store` decides both conditions that writers which can
    /// race rely on: [`Self::check_conditional_create`], then
    /// [`Self::check_conditional_replace`]. Call it only once the object
    /// under the identity key of `layout` holds this identity.
    ///
    /// # Errors
    /// The error of the first check that fails.
    pub async fn check_conditional_writes<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        self.check_conditional_create(store, layout).await?;
        self.check_conditional_replace(store, layout).await
    }

    /// Check that `store` honors [`PutMode::IfMatch`], by putting this
    /// identity under the identity key of `layout` twice more: over an etag
    /// that the object does not have, which the store must refuse, and over
    /// the one it has, which it must take. Call it only once the object there
    /// holds this identity: both puts write the same bytes again.
    ///
    /// The primary of a partition replaces its manifest this way, so a store
    /// that ignores the condition lets a deposed primary replace a newer
    /// manifest. Some S3-compatible stores take `If-None-Match` and ignore
    /// `If-Match`.
    ///
    /// Every node of a cluster checks the same object, so the put of another
    /// node can change the etag between this read and the put over it. A
    /// refused put over the right etag therefore reads the object again, and
    /// only an unchanged etag proves the store wrong. A changed one starts the
    /// check again, a bounded number of times.
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] when the store took the put over the
    /// wrong etag or refused the one over the right etag while the object kept
    /// it, [`ObjectStoreError::Contended`] when other writers changed the etag
    /// on every attempt, and any other error of a read or a put.
    pub async fn check_conditional_replace<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        let key = layout.identity_key();
        let body = self.to_string();
        let put_if_match = |etag: String| {
            let options = PutOptions {
                mode: PutMode::IfMatch(etag),
                metadata: UserMetadata::default(),
                crc32c: Some(crc32c::crc32c(body.as_bytes())),
                ..PutOptions::default()
            };
            let body = PutBody::from_bytes(body.clone());
            let key = key.clone();
            async move { store.put(&key, body, &options).await }
        };
        let read_etag = || async {
            Ok::<_, ObjectStoreError>(store.get_range(&key, 0..MAX_IDENTITY_LEN).await?.etag)
        };
        let mut etag = read_etag().await?;
        for attempt in 1..=REPLACE_CHECK_ATTEMPTS {
            match put_if_match(another_etag(&etag)).await {
                Ok(_) => {
                    return Err(ObjectStoreError::Unsupported(format!(
                        "conditional replaces: a put over {key:?} with an etag the object does \
                         not have succeeded, so the store ignores If-Match"
                    )));
                }
                Err(ObjectStoreError::PreconditionFailed { .. }) => {}
                Err(error) => return Err(error),
            }
            match put_if_match(etag.clone()).await {
                Ok(_) => return Ok(()),
                Err(ObjectStoreError::PreconditionFailed { .. }) => {}
                Err(error) => return Err(error),
            }
            let current = read_etag().await?;
            if current == etag {
                return Err(ObjectStoreError::Unsupported(format!(
                    "conditional replaces: a put over {key:?} with the etag {etag:?} that the \
                     object still has was refused, so the store does not take its own etags"
                )));
            }
            etag = current;
            if attempt < REPLACE_CHECK_ATTEMPTS {
                compio::time::sleep(replace_check_pause()).await;
            }
        }
        Err(ObjectStoreError::Contended {
            key,
            attempts: REPLACE_CHECK_ATTEMPTS,
        })
    }

    /// Write this identity under the identity key of `layout`, over the
    /// object of the cluster that owned the root before.
    ///
    /// Only the recovery of a cluster that lost every disk calls this, once
    /// it stored the [`crate::RecoveryRecord`] that retires the cluster the
    /// object names. A store has no conditional replace, so nothing stops a
    /// cluster that still writes the root: the operator stops the retired
    /// cluster for good before the recovery runs, and its nodes stop their
    /// uploads once their next check finds this identity.
    ///
    /// # Errors
    /// Any error of the put.
    pub async fn replace<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        let body = self.to_string();
        let options = PutOptions {
            mode: PutMode::Overwrite,
            metadata: UserMetadata::default(),
            crc32c: Some(crc32c::crc32c(body.as_bytes())),
            ..PutOptions::default()
        };
        store
            .put(&layout.identity_key(), PutBody::from_bytes(body), &options)
            .await
            .map(drop)
    }

    /// Read the identity object under the identity key of `layout`.
    ///
    /// # Errors
    /// Any error of the read but [`ObjectStoreError::NotFound`], which is
    /// [`IdentityRead::Missing`].
    pub async fn read<S: ObjectStore>(
        store: &S,
        layout: &KeyLayout,
    ) -> Result<IdentityRead, ObjectStoreError> {
        IdentityRead::of(
            store
                .get_range(&layout.identity_key(), 0..MAX_IDENTITY_LEN)
                .await,
        )
    }
}

impl IdentityRead {
    /// What the answer to a read of the first [`MAX_IDENTITY_LEN`] bytes of
    /// the identity object found, for a reader that cannot take an
    /// [`ObjectStore`].
    ///
    /// # Errors
    /// Any error of the read but [`ObjectStoreError::NotFound`], which is
    /// [`IdentityRead::Missing`].
    pub fn of(answer: Result<ObjectRange, ObjectStoreError>) -> Result<Self, ObjectStoreError> {
        match answer {
            Ok(range) if range.size > MAX_IDENTITY_LEN => Ok(Self::Invalid),
            Ok(range) => Ok(std::str::from_utf8(&range.bytes)
                .ok()
                .and_then(|text| text.parse().ok())
                .map_or(Self::Invalid, Self::Found)),
            Err(ObjectStoreError::NotFound { .. }) => Ok(Self::Missing),
            // An empty object has no readable range.
            Err(ObjectStoreError::InvalidRange { .. }) => Ok(Self::Invalid),
            Err(error) => Err(error),
        }
    }
}

/// A random pause before another attempt of the replace check, so that the
/// nodes that check at once do not keep meeting.
fn replace_check_pause() -> Duration {
    Duration::from_millis(rand::random_range(10..=100))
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

impl fmt::Display for StoreIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{HEADER}")?;
        writeln!(f, "cluster_uid {:032x}", self.cluster_uid)
    }
}

impl FromStr for StoreIdentity {
    type Err = InvalidStoreIdentity;

    /// Parses only the text that [`fmt::Display`] writes, byte for byte.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let digits = text
            .strip_prefix(HEADER)
            .and_then(|rest| rest.strip_prefix("\ncluster_uid "))
            .and_then(|rest| rest.strip_suffix('\n'))
            .ok_or(InvalidStoreIdentity)?;
        let identity = Self {
            cluster_uid: u128::from_str_radix(digits, 16).map_err(|_| InvalidStoreIdentity)?,
        };
        // `from_str_radix` also takes a sign, upper case and fewer digits,
        // which `Display` never writes.
        if identity.to_string() == text {
            Ok(identity)
        } else {
            Err(InvalidStoreIdentity)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::ops::Range;

    use bytes::Bytes;
    use futures::executor::block_on;

    use super::*;
    use crate::fs::FsStore;
    use crate::memory::MemoryStore;
    use crate::mock_s3::{MockS3Latency, MockS3Store};
    use crate::store::{DeleteOutcome, ListPage, ListRequest, ObjectMeta, ObjectRange, PutOutcome};

    /// A store that takes every put as an overwrite, as a store does that
    /// ignores `If-None-Match`, or with `honors_if_absent` only every put of
    /// `If-Match`, as some S3-compatible stores do.
    struct IgnoresCondition {
        store: MemoryStore,
        honors_if_absent: bool,
    }

    impl IgnoresCondition {
        fn new(honors_if_absent: bool) -> Self {
            Self {
                store: MemoryStore::new(),
                honors_if_absent,
            }
        }
    }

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

    /// A store that decides conditions, shared with another writer: before
    /// each of the first `rewrites` puts over the etag the object has, the
    /// other writer puts the same bytes, as another node running the same
    /// check does. With `refuses_if_match` it refuses every put over an etag,
    /// as a store does that does not take its own etags.
    struct SharedWithAnotherWriter {
        store: MemoryStore,
        rewrites: Cell<u32>,
        refuses_if_match: bool,
    }

    impl SharedWithAnotherWriter {
        fn new(rewrites: u32, refuses_if_match: bool) -> Self {
            Self {
                store: MemoryStore::new(),
                rewrites: Cell::new(rewrites),
                refuses_if_match,
            }
        }
    }

    impl ObjectStore for SharedWithAnotherWriter {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            if let PutMode::IfMatch(etag) = &options.mode {
                if self.refuses_if_match {
                    return Err(ObjectStoreError::PreconditionFailed {
                        key: key.to_owned(),
                    });
                }
                let current = self.store.head(key).await?.etag;
                if current == *etag && self.rewrites.get() > 0 {
                    self.rewrites.set(self.rewrites.get() - 1);
                    let bytes = self.store.get_range(key, 0..MAX_IDENTITY_LEN).await?.bytes;
                    self.store
                        .put(key, PutBody::from_bytes(bytes), &PutOptions::default())
                        .await?;
                }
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

    const OURS: StoreIdentity = StoreIdentity {
        cluster_uid: 0x0123_4567_89ab_cdef_0011_2233_4455_6677,
    };
    const THEIRS: StoreIdentity = StoreIdentity { cluster_uid: 7 };

    fn layout() -> KeyLayout {
        KeyLayout::new("tenant/iggy").unwrap()
    }

    fn put_raw(store: &MemoryStore, bytes: &'static [u8]) {
        block_on(store.put(
            &layout().identity_key(),
            PutBody::from_bytes(Bytes::from_static(bytes)),
            &PutOptions::default(),
        ))
        .unwrap();
    }

    #[test]
    fn given_identity_when_printing_should_write_two_lines_that_parse_back() {
        let text = OURS.to_string();

        assert_eq!(
            text,
            "iggy-store-identity 1\ncluster_uid 0123456789abcdef0011223344556677\n"
        );
        assert_eq!(text.len(), 67);
        assert_eq!(text.parse::<StoreIdentity>(), Ok(OURS));
        assert_eq!(
            THEIRS.to_string().parse::<StoreIdentity>(),
            Ok(THEIRS),
            "leading zeros are written and read"
        );
    }

    #[test]
    fn given_text_that_display_did_not_write_when_parsing_should_refuse() {
        for text in [
            "",
            "iggy-store-identity 1\n",
            "iggy-store-identity 2\ncluster_uid 0123456789abcdef0011223344556677\n",
            "iggy-store-identity 1\ncluster_uid 0123456789abcdef0011223344556677",
            "iggy-store-identity 1\ncluster_uid 0123456789ABCDEF0011223344556677\n",
            "iggy-store-identity 1\ncluster_uid 123456789abcdef0011223344556677\n",
            "iggy-store-identity 1\ncluster_uid +123456789abcdef0011223344556677\n",
            "iggy-store-identity 1\ncluster_uid 0123456789abcdef0011223344556677\n\n",
            "iggy-store-identity 1\r\ncluster_uid 0123456789abcdef0011223344556677\r\n",
        ] {
            assert_eq!(
                text.parse::<StoreIdentity>(),
                Err(InvalidStoreIdentity),
                "{text:?}"
            );
        }
    }

    #[test]
    fn given_free_key_when_claiming_should_write_identity_that_reads_back() {
        let store = MemoryStore::new();

        assert!(block_on(OURS.claim(&store, &layout())).unwrap());
        assert_eq!(store.keys(), vec![layout().identity_key()]);
        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Found(OURS)
        );
    }

    #[test]
    fn given_claimed_root_when_claiming_again_should_keep_first_identity() {
        let store = MemoryStore::new();
        block_on(THEIRS.claim(&store, &layout())).unwrap();

        assert!(!block_on(OURS.claim(&store, &layout())).unwrap());
        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Found(THEIRS)
        );
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn given_root_of_a_retired_cluster_when_replacing_should_name_the_successor() {
        let store = MemoryStore::new();
        block_on(THEIRS.claim(&store, &layout())).unwrap();

        block_on(OURS.replace(&store, &layout())).unwrap();

        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Found(OURS)
        );
        assert!(!block_on(THEIRS.claim(&store, &layout())).unwrap());
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn given_stores_that_decide_conditional_writes_when_checking_should_pass_and_keep_the_object() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryStore::new();
        let mock_s3 = MockS3Store::new(MockS3Latency::default());
        let fs = FsStore::new(directory.path());

        crate::contract::shard_runtime().block_on(async {
            assert!(OURS.claim(&memory, &layout()).await.unwrap());
            assert!(OURS.claim(&mock_s3, &layout()).await.unwrap());
            assert!(OURS.claim(&fs, &layout()).await.unwrap());

            OURS.check_conditional_create(&memory, &layout())
                .await
                .unwrap();
            OURS.check_conditional_create(&mock_s3, &layout())
                .await
                .unwrap();
            OURS.check_conditional_create(&fs, &layout()).await.unwrap();
            OURS.check_conditional_replace(&memory, &layout())
                .await
                .unwrap();
            OURS.check_conditional_replace(&mock_s3, &layout())
                .await
                .unwrap();
            OURS.check_conditional_replace(&fs, &layout())
                .await
                .unwrap();

            assert_eq!(
                StoreIdentity::read(&fs, &layout()).await.unwrap(),
                IdentityRead::Found(OURS)
            );
        });
        assert_eq!(memory.len(), 1);
        assert_eq!(mock_s3.keys(), vec![layout().identity_key()]);
    }

    #[test]
    fn given_store_that_ignores_the_condition_when_checking_should_refuse_as_unsupported() {
        let store = IgnoresCondition::new(false);
        assert!(block_on(OURS.claim(&store, &layout())).unwrap());

        let result = block_on(OURS.check_conditional_create(&store, &layout()));

        assert!(
            matches!(&result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("ignores the condition")),
            "{result:?}"
        );
        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Found(OURS),
            "the put wrote the same bytes again"
        );
    }

    /// A store that honors `If-None-Match` and ignores `If-Match` passes the
    /// check of conditional creates and fails the one of conditional
    /// replaces. One that ignores both fails both.
    #[test]
    fn given_stores_that_ignore_if_match_when_checking_replaces_should_refuse_as_unsupported() {
        for honors_if_absent in [true, false] {
            let store = IgnoresCondition::new(honors_if_absent);
            assert!(block_on(OURS.claim(&store, &layout())).unwrap());

            let create = block_on(OURS.check_conditional_create(&store, &layout()));
            let replace = block_on(OURS.check_conditional_replace(&store, &layout()));

            assert_eq!(create.is_ok(), honors_if_absent, "{create:?}");
            assert!(
                matches!(&replace, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("ignores If-Match")),
                "{replace:?}"
            );
            assert_eq!(
                block_on(StoreIdentity::read(&store, &layout())).unwrap(),
                IdentityRead::Found(OURS),
                "the puts wrote the same bytes again"
            );
        }
    }

    #[test]
    fn given_another_writer_rewriting_the_object_when_checking_replaces_should_pass() {
        let store = SharedWithAnotherWriter::new(REPLACE_CHECK_ATTEMPTS - 1, false);

        crate::contract::shard_runtime().block_on(async {
            assert!(OURS.claim(&store, &layout()).await.unwrap());

            OURS.check_conditional_writes(&store, &layout())
                .await
                .unwrap();

            assert_eq!(
                StoreIdentity::read(&store, &layout()).await.unwrap(),
                IdentityRead::Found(OURS)
            );
        });
        assert_eq!(store.rewrites.get(), 0);
    }

    #[test]
    fn given_another_writer_rewriting_on_every_attempt_when_checking_replaces_should_report_contention()
     {
        let store = SharedWithAnotherWriter::new(u32::MAX, false);

        let result = crate::contract::shard_runtime().block_on(async {
            assert!(OURS.claim(&store, &layout()).await.unwrap());
            OURS.check_conditional_replace(&store, &layout()).await
        });

        assert!(
            matches!(
                &result,
                Err(ObjectStoreError::Contended { attempts, .. }) if *attempts == REPLACE_CHECK_ATTEMPTS
            ),
            "{result:?}"
        );
        assert_eq!(u32::MAX - store.rewrites.get(), REPLACE_CHECK_ATTEMPTS);
    }

    #[test]
    fn given_store_that_refuses_its_own_etags_when_checking_replaces_should_refuse_as_unsupported()
    {
        let store = SharedWithAnotherWriter::new(0, true);
        assert!(block_on(OURS.claim(&store, &layout())).unwrap());

        let result = block_on(OURS.check_conditional_replace(&store, &layout()));

        assert!(
            matches!(&result, Err(ObjectStoreError::Unsupported(reason)) if reason.contains("does not take its own etags")),
            "{result:?}"
        );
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

    #[test]
    fn given_no_object_when_reading_should_return_missing() {
        let store = MemoryStore::new();

        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Missing
        );
    }

    #[test]
    fn given_object_identity_did_not_write_when_reading_should_return_invalid() {
        for bytes in [
            &b"not an identity"[..],
            &[0xff, 0xfe][..],
            &[b'x'; 2048][..],
        ] {
            let store = MemoryStore::new();
            put_raw(&store, bytes);

            assert_eq!(
                block_on(StoreIdentity::read(&store, &layout())).unwrap(),
                IdentityRead::Invalid,
                "{} bytes",
                bytes.len()
            );
        }
    }

    #[test]
    fn given_empty_object_when_reading_should_return_invalid() {
        let store = MemoryStore::new();
        put_raw(&store, b"");

        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Invalid
        );
    }
}
