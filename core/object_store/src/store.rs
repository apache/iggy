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

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::ops::Range;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, ready};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::future::{self, Either};
use futures::stream::{self, LocalBoxStream, Stream, StreamExt};

use crate::copy::{ComposeSource, CopiedObject, CopySource};
use crate::error::ObjectStoreError;
use crate::layout::KeyLayout;

/// Most keys one `list` page returns and one `delete` call takes: S3's limit
/// for both.
pub const MAX_KEYS_PER_REQUEST: usize = 1000;

/// Longest key, in bytes: S3's limit.
pub const MAX_KEY_LEN: usize = 1024;

/// Longest segment of a key, in bytes. A Linux file name holds 255 bytes, so a
/// filesystem store has room to add a scratch suffix to any segment.
pub const MAX_KEY_SEGMENT_LEN: usize = 200;

/// Most segments in one key: Azure Blob's limit without a hierarchical
/// namespace.
pub const MAX_KEY_SEGMENTS: usize = 254;

/// Most bytes of user metadata on one object, names and values together:
/// S3's limit.
pub const MAX_METADATA_LEN: usize = 2048;

/// The user metadata entry that names the put that stored an object.
///
/// Its value is 32 lowercase hex digits. Every attempt of one put carries the
/// same value, so a put that finds an object under its key tells its own from
/// another writer's, and the temporaries of an upload in parts are named
/// after it.
pub const PUT_ID_METADATA: &str = "put-id";

/// An object's user metadata, by name.
///
/// [`validate_metadata`] keeps every entry portable: a name is lowercase ASCII
/// letters, digits and `-`, starting with a letter, and a value is printable
/// ASCII with no space at either end. A provider whose store takes no `-` in a
/// name, such as Azure Blob, maps it to `_` both ways.
pub type UserMetadata = BTreeMap<String, String>;

/// The five operations tiered storage needs from an object store.
///
/// Every provider refuses a key that [`validate_key`] refuses before any I/O,
/// so a key valid on one store is valid on all. Callers never use one key as
/// the directory of another, such as `a/b` and `a/b/c`, because a filesystem
/// store cannot hold both.
///
/// A put or a delete that returns `Ok` is durable: it survives a crash or a
/// power loss of the store, and every later call from any node sees it. A
/// filesystem store syncs the file, its directory and the parent of each
/// directory that the put created before it answers, and a delete syncs the
/// parent directory after the unlink. A filesystem that several nodes share
/// keeps this promise only when it caches no negative lookup, because a node
/// would then miss an object that another node put. An NFS mount, for
/// example, needs `lookupcache=positive` or `lookupcache=none`, and no
/// `nocto`.
///
/// Retries and timeouts belong to the caller, which branches on
/// [`ObjectStoreError::class`]. A provider runs on the shard that owns it and
/// never blocks the shard thread. Dropping a call's future cancels the call.
pub trait ObjectStore {
    /// Stores `body` under `key` with the user metadata of `options`.
    ///
    /// The object appears whole or not at all. An object that the put
    /// replaces stays whole until the put commits.
    ///
    /// With [`PutMode::IfAbsent`], the store decides at commit whether the key
    /// holds an object, so of the puts that race on one key, at most one
    /// succeeds. A provider whose store cannot decide that atomically refuses
    /// `IfAbsent` with [`ObjectStoreError::Unsupported`], and never emulates
    /// it with a check before the write. It refuses a mode that it does not
    /// know the same way, and never falls back to an overwrite.
    ///
    /// With [`PutOptions::crc32c`], the put stores nothing unless the bytes
    /// hash to that value. A provider whose store keeps no CRC32C compares the
    /// value itself before it sends the last byte.
    ///
    /// A failed put stores nothing and leaves an earlier object as it was, and
    /// so does a put that is dropped before the provider took its whole body.
    /// A put that ends without an answer after the provider took the whole
    /// body is the exception: one dropped then, or one that failed with an
    /// error for which [`ObjectStoreError::put_may_have_stored`] holds. The
    /// store can commit such a put and lose its answer, so a retry with
    /// `IfAbsent` can meet the caller's own object, which
    /// [`ObjectMeta::crc32c`] tells apart. A put that failed with
    /// [`ObjectStoreError::NotSent`] never reached the store.
    ///
    /// Returns the etag of the stored object as the store's answer names it,
    /// in the form that [`PutMode::IfMatch`] takes, so a writer that replaces
    /// the object again needs no read in between. See [`PutOutcome::etag`].
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidKey`] for a key that [`validate_key`]
    /// refuses, [`ObjectStoreError::InvalidRequest`] for metadata that
    /// [`validate_metadata`] refuses, [`ObjectStoreError::Unsupported`] for a
    /// mode that the provider cannot honor,
    /// [`ObjectStoreError::PreconditionFailed`] when `IfAbsent` finds an
    /// object, or `IfMatch` finds none or one of another etag,
    /// [`ObjectStoreError::ChecksumMismatch`] when the CRC32C differs,
    /// [`ObjectStoreError::Body`] when the body fails or yields a length other
    /// than the one it declared, and any error the store returns.
    fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> impl Future<Output = Result<PutOutcome, ObjectStoreError>>;

    /// Reads `range` of the object under `key`, with the etag and the size of
    /// the object that the bytes come from, so a reader needs no separate
    /// head that can race with an overwrite.
    ///
    /// A range that runs past the end returns the bytes up to the end, so
    /// `0..u64::MAX` reads a whole object of unknown size. An empty object has
    /// no readable range. The bytes are held in memory, so the caller bounds
    /// the range.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidKey`] for a key that [`validate_key`]
    /// refuses, [`ObjectStoreError::NotFound`] without an object,
    /// [`ObjectStoreError::InvalidRange`] when `range` starts at or past the
    /// end, [`ObjectStoreError::InvalidRequest`] when `range` is empty, and
    /// any error the store returns.
    fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> impl Future<Output = Result<ObjectRange, ObjectStoreError>>;

    /// Returns what the store knows about the object under `key`, without
    /// its bytes.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidKey`] for a key that [`validate_key`]
    /// refuses, [`ObjectStoreError::NotFound`] without an object, and any
    /// error the store returns.
    fn head(&self, key: &str) -> impl Future<Output = Result<ObjectMeta, ObjectStoreError>>;

    /// Like [`Self::head`], for a caller about to discard another copy.
    /// Providers that keep the upload checksum beside an independently
    /// mutable body must verify that body before reporting the checksum.
    ///
    /// # Errors
    /// As [`Self::head`], or if the provider detects a damaged body.
    fn head_verified(
        &self,
        key: &str,
        _size: u64,
    ) -> impl Future<Output = Result<ObjectMeta, ObjectStoreError>> {
        self.head(key)
    }

    /// Validate a fixed-width sparse index during the log's checksum pass
    /// where verification reads the body locally. Report completed log chunks
    /// through [`VerificationProgress`]. `None` means the pair was not verified.
    ///
    /// # Errors
    /// As for [`Self::head_verified`], or for a malformed or replaced pair.
    fn head_verified_indexed(
        &self,
        _log: &str,
        _index: &str,
        _size: u64,
        _check: &dyn IndexedLogCheck,
        _progress: &VerificationProgress,
    ) -> impl Future<Output = Result<Option<(ObjectMeta, ObjectMeta)>, ObjectStoreError>> {
        std::future::ready(Ok(None))
    }

    /// Extra time to verify `size` bytes when the provider must read the body.
    fn verification_read_budget(&self, _size: u64) -> Duration {
        Duration::ZERO
    }

    /// Deletes the objects under up to [`MAX_KEYS_PER_REQUEST`] keys.
    ///
    /// A missing key counts as deleted, so a caller can send a failed batch
    /// again whole. A key that [`validate_key`] refuses, or that the store
    /// refuses alone, goes to [`DeleteOutcome::failed`], and the other keys
    /// are still deleted. `Ok` means only that every key outside
    /// [`DeleteOutcome::failed`] is gone, durably.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidRequest`] for too many keys, and an error
    /// that kept the store from taking the batch at all.
    fn delete(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<DeleteOutcome, ObjectStoreError>>;

    /// Delete the object only if it still has the etag returned by HEAD.
    /// A missing object counts as deleted. A store without an atomic
    /// conditional delete must leave the object in place.
    ///
    /// # Errors
    /// [`ObjectStoreError::PreconditionFailed`] for a different etag,
    /// [`ObjectStoreError::Unsupported`] without this capability, or a store error.
    fn delete_if_match(
        &self,
        key: &str,
        _etag: &str,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        std::future::ready(validate_key(key).and_then(|()| {
            Err(ObjectStoreError::Unsupported(
                "conditional delete".to_owned(),
            ))
        }))
    }

    /// Lists one page of the objects whose keys start with the request's
    /// prefix, in the byte order of their keys.
    ///
    /// A page holds at most [`ListRequest::page_len`] objects, and it can hold
    /// fewer when more follow. [`ListPage::next`] resumes the listing strictly
    /// after the last key of its page, and it is never an offset. So puts and
    /// deletes between pages never make the listing skip or repeat a key that
    /// existed for the whole listing, and following `next` until it is `None`
    /// visits each such key once. The listing can show or miss an object put
    /// or deleted while it runs.
    ///
    /// A listing can return a key that [`validate_key`] refuses, such as one
    /// that another client wrote. The other calls refuse such a key, and a
    /// delete reports it in [`DeleteOutcome::failed`].
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidKey`] for a prefix that [`validate_prefix`]
    /// refuses, and any error the store returns.
    fn list(
        &self,
        request: &ListRequest<'_>,
    ) -> impl Future<Output = Result<ListPage, ObjectStoreError>>;

    /// How the provider uploads one object in parts, `None` when it does not
    /// and takes every object in one put. Only a provider that returns
    /// limits takes the other calls of an upload in parts, and a caller
    /// uploads in parts only a put whose [`PutOptions::parts`] allows it.
    fn parts_limits(&self) -> Option<PartsLimits> {
        None
    }

    /// Begins an upload in parts of the object under `key`, with the mode,
    /// the user metadata and the CRC32C of `options`. Nothing is visible
    /// under `key` until [`Self::complete_parts`] creates the object whole,
    /// and only then is the mode decided. A provider that keeps the parts as
    /// objects of its own names them under [`KeyLayout::uploads_prefix`] of
    /// `layout`, after the [`PUT_ID_METADATA`] of `options` when it holds one.
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] when the store does not take an
    /// upload in parts the way the provider asks for it, so the caller puts
    /// the object whole, and any error the store returns.
    fn begin_parts(
        &self,
        key: &str,
        options: &PutOptions,
        layout: &KeyLayout,
    ) -> impl Future<Output = Result<PartsUpload, ObjectStoreError>> {
        let _: (&str, &PutOptions, &KeyLayout) = (key, options, layout);
        std::future::ready(Err(parts_unsupported()))
    }

    /// Stores part `number`, from 1, of `upload`. `crc32c` is the CRC32C of
    /// the part's bytes, which the store checks. Sending the same part again
    /// with the same bytes stores it once more or finds it stored, so a part
    /// can be retried freely. A provider whose parts are objects of their own
    /// creates each one only where none is, so an attempt that lands late
    /// never replaces the part that a retry stored.
    ///
    /// # Errors
    /// [`ObjectStoreError::NotFound`] when the store holds no such upload,
    /// [`ObjectStoreError::ChecksumMismatch`] when the bytes do not hash to
    /// `crc32c`, and any error the store returns.
    fn put_part(
        &self,
        upload: &PartsUpload,
        number: u32,
        body: PutBody,
        crc32c: u32,
    ) -> impl Future<Output = Result<StoredPart, ObjectStoreError>> {
        let _: (&PartsUpload, u32, PutBody, u32) = (upload, number, body, crc32c);
        std::future::ready(Err(parts_unsupported()))
    }

    /// Creates the object of `upload` from `parts`, in order, `len` bytes in
    /// all. With [`PutMode::IfAbsent`] it creates nothing when the key holds
    /// an object. With [`PutOptions::crc32c`], it creates nothing unless the
    /// whole object hashes to that value. What the upload keeps apart from
    /// the object stays for [`Self::release_parts`].
    ///
    /// The same as [`ObjectStore::put`], a completion that ends without an
    /// answer can have created the object, and a retry can then meet it, or
    /// find the upload gone.
    ///
    /// # Errors
    /// [`ObjectStoreError::PreconditionFailed`] when `IfAbsent` finds an
    /// object, [`ObjectStoreError::NotFound`] when the upload or one of its
    /// parts is gone, [`ObjectStoreError::ChecksumMismatch`] when the object
    /// does not hash to the CRC32C, and any error the store returns.
    fn complete_parts(
        &self,
        upload: &PartsUpload,
        parts: &[StoredPart],
        options: &PutOptions,
        len: u64,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        let _: (&PartsUpload, &[StoredPart], &PutOptions, u64) = (upload, parts, options, len);
        std::future::ready(Err(parts_unsupported()))
    }

    /// Removes what `upload` kept apart from the object that
    /// [`Self::complete_parts`] created. A provider that keeps nothing apart
    /// from the object once the upload completes does nothing.
    ///
    /// # Errors
    /// Any error the store returns.
    fn release_parts(
        &self,
        upload: &PartsUpload,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        let _: &PartsUpload = upload;
        std::future::ready(Ok(()))
    }

    /// Ends `upload` without an object and removes what it kept, `parts`
    /// parts at most. An upload that is gone already counts as aborted.
    ///
    /// # Errors
    /// Any error the store returns.
    fn abort_parts(
        &self,
        upload: &PartsUpload,
        parts: u32,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        let _: (&PartsUpload, u32) = (upload, parts);
        std::future::ready(Err(parts_unsupported()))
    }

    /// Removes one page of the uploads in parts under the root of `layout`
    /// that began more than `older_than` ago by the store's clock, as far as
    /// the provider can tell it, after `after`: the uploads that a crash or a
    /// cancelled put left. It never touches an object of the root, nor an
    /// upload under a key that `layout` does not build. A provider that
    /// keeps nothing of an upload apart from the object removes nothing.
    ///
    /// Each request of the page, the listing and every removal, waits at
    /// most `request_timeout` for its answer. A removal that gets none counts
    /// as failed, and the page goes on with the next upload.
    ///
    /// # Errors
    /// Any error the store returns for the listing. An upload that the store
    /// refuses to remove counts in [`SweptUploads::failed`].
    fn sweep_uploads(
        &self,
        layout: &KeyLayout,
        older_than: Duration,
        after: Option<&str>,
        request_timeout: Duration,
    ) -> impl Future<Output = Result<SweptUploads, ObjectStoreError>> {
        let _: (&KeyLayout, Duration, Option<&str>, Duration) =
            (layout, older_than, after, request_timeout);
        std::future::ready(Ok(SweptUploads::default()))
    }

    /// Copies the object under `from` in the bucket of `source` to `to` in
    /// this store, inside the provider, so that no byte passes through this
    /// node. `size` is the size of the source object. The copy replaces an
    /// object under `to`, and appears whole or not at all, as a put does.
    ///
    /// The provider sends the request with this store's credentials, so
    /// they must be allowed to read `from`. A failed copy can still have
    /// stored its object, as a put whose answer was lost can.
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] when the provider cannot copy from
    /// `source`, such as one of another provider, an endpoint its own does
    /// not reach, or an object larger than it copies in one request,
    /// [`ObjectStoreError::NotFound`] without an object under `from`, and any
    /// error the store returns.
    fn copy_from(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        size: u64,
    ) -> impl Future<Output = Result<CopiedObject, ObjectStoreError>> {
        let _: (&CopySource, &str, &str, u64) = (source, from, to, size);
        std::future::ready(Err(copies_unsupported()))
    }

    /// [`Self::copy_from`] that asks `admits` before each request it sends,
    /// a retry included, and fails with its error once it refuses. A store
    /// that retries a copy inside itself asks before each attempt.
    ///
    /// # Errors
    /// The error of `admits`, and any error of [`Self::copy_from`].
    fn copy_from_admitted(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        size: u64,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> impl Future<Output = Result<CopiedObject, ObjectStoreError>> {
        async move {
            admits()?;
            self.copy_from(source, from, to, size).await
        }
    }

    /// Joins the objects under the keys of `sources`, in order, into one
    /// object under `to`, inside the provider, so that no byte passes
    /// through this node. It creates nothing unless the joined bytes are
    /// `len` long and hash to `crc32c`, and it replaces an object under `to`.
    /// `admits` decides before each request of the join, retries included,
    /// and its error ends the call. Only the requests that remove what the
    /// call itself left in the store do not ask it.
    ///
    /// A provider leaves this call to the store that times and retries its
    /// calls, which joins the sources through an upload in parts, see
    /// [`Self::compose_parts`] and [`Self::copy_part`].
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] when the provider cannot join these
    /// sources, [`ObjectStoreError::NotFound`] when a source is gone,
    /// [`ObjectStoreError::ChecksumMismatch`] when the joined bytes are not
    /// `len` long or do not hash to `crc32c`, the error of `admits`, and any
    /// error the store returns.
    fn compose(
        &self,
        sources: &[ComposeSource],
        to: &str,
        len: u64,
        crc32c: u32,
        admits: &dyn Fn() -> Result<(), ObjectStoreError>,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        let _: (&[ComposeSource], &str, u64, u32) = (sources, to, len, crc32c);
        let _: &dyn Fn() -> Result<(), ObjectStoreError> = admits;
        std::future::ready(Err(compose_unsupported()))
    }

    /// The sources of each part, in order, of an upload in parts that joins
    /// `sources` into one object, for [`Self::copy_part`] to store.
    ///
    /// # Errors
    /// [`ObjectStoreError::Unsupported`] when the provider cannot join these
    /// sources, such as too many of them or one too small to be a part.
    fn compose_parts<'a>(
        &self,
        sources: &'a [ComposeSource],
    ) -> Result<Vec<&'a [ComposeSource]>, ObjectStoreError> {
        let _: &[ComposeSource] = sources;
        Err(compose_unsupported())
    }

    /// Stores part `number`, from 1, of `upload` from the objects of this
    /// store under the keys of `sources`, one of the groups of
    /// [`Self::compose_parts`], in one request and inside the provider.
    ///
    /// # Errors
    /// [`ObjectStoreError::NotFound`] when a source is gone,
    /// [`ObjectStoreError::ChecksumMismatch`] when the store reports other
    /// bytes than those of the sources, and any error the store returns.
    fn copy_part(
        &self,
        upload: &PartsUpload,
        number: u32,
        sources: &[ComposeSource],
    ) -> impl Future<Output = Result<StoredPart, ObjectStoreError>> {
        let _: (&PartsUpload, u32, &[ComposeSource]) = (upload, number, sources);
        std::future::ready(Err(compose_unsupported()))
    }
}

/// The error of a store that makes no server-side copy.
#[must_use]
pub fn copies_unsupported() -> ObjectStoreError {
    ObjectStoreError::Unsupported("server-side copies".to_owned())
}

/// The error of a store that joins no objects inside itself.
#[must_use]
pub fn compose_unsupported() -> ObjectStoreError {
    ObjectStoreError::Unsupported("composing objects inside the store".to_owned())
}

/// What a provider takes of an upload in parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartsLimits {
    /// The fewest bytes of a part other than the last.
    pub min_part_len: u64,
    /// The most parts of one upload.
    pub max_parts: u32,
}

/// An upload in parts that [`ObjectStore::begin_parts`] began.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartsUpload {
    /// The key of the object that the upload creates.
    pub key: String,
    /// The provider's name of the upload: the upload id on S3, the key
    /// prefix of the temporary objects on GCS.
    pub id: String,
}

/// A part that [`ObjectStore::put_part`] or [`ObjectStore::copy_part`]
/// stored, as its completion names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPart {
    /// From 1.
    pub number: u32,
    /// What the store answered for the part: its etag on S3, the generation
    /// of its temporary object on GCS.
    pub tag: String,
    /// CRC32C of the part's bytes, as [`ObjectStore::put_part`] was given it
    /// or as the sources of [`ObjectStore::copy_part`] add up to it.
    pub crc32c: u32,
}

/// What one page of [`ObjectStore::sweep_uploads`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweptUploads {
    /// Uploads aborted, or temporary objects deleted.
    pub removed: u64,
    /// Uploads younger than the cutoff, which the sweep left alone.
    pub kept: u64,
    /// Uploads the store refused to remove.
    pub failed: u64,
    /// Where the next page starts, `None` after the last one.
    pub next: Option<String>,
}

fn parts_unsupported() -> ObjectStoreError {
    ObjectStoreError::Unsupported("uploads in parts".to_owned())
}

/// The bytes of one put: a declared length and the pieces that make it up.
///
/// A provider sends each piece as it comes, so a large body never sits in
/// memory whole. A body held in memory can be sent again, see
/// [`Self::try_clone`], and one that streams cannot.
pub struct PutBody {
    len: u64,
    source: BodySource,
}

enum BodySource {
    /// Bytes in memory, handed over `piece_len` bytes at a time.
    Memory {
        bytes: Bytes,
        piece_len: usize,
    },
    Stream(LocalBoxStream<'static, io::Result<Bytes>>),
}

impl PutBody {
    /// A body held in memory, handed over in one piece.
    #[must_use]
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::from_bytes_in_pieces(bytes, usize::MAX)
    }

    /// A body held in memory, handed over `piece_len` bytes at a time, so a
    /// provider that sums or copies what it sends does so in steps.
    #[must_use]
    pub fn from_bytes_in_pieces(bytes: impl Into<Bytes>, piece_len: usize) -> Self {
        let bytes = bytes.into();
        Self {
            len: bytes.len() as u64,
            source: BodySource::Memory {
                bytes,
                piece_len: piece_len.max(1),
            },
        }
    }

    /// A body of exactly `len` bytes that `pieces` yields in order.
    ///
    /// A stream that yields an error, or a total other than `len`, fails the
    /// put with [`ObjectStoreError::Body`], and the put stores nothing. The
    /// stream can also fail after its last piece, for example when a hash of
    /// the whole body does not match, and the put still stores nothing.
    #[must_use]
    pub fn from_stream(len: u64, pieces: impl Stream<Item = io::Result<Bytes>> + 'static) -> Self {
        Self {
            len,
            source: BodySource::Stream(pieces.boxed_local()),
        }
    }

    /// The declared length, which the put holds the pieces to.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether the declared length is zero.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether [`Self::try_clone`] gives a copy: the body is held in memory.
    #[must_use]
    pub const fn is_repeatable(&self) -> bool {
        matches!(self.source, BodySource::Memory { .. })
    }

    /// The bytes of `range` of a body held in memory, in pieces of the same
    /// length, as a body of their own. `None` for a body that streams, and
    /// for a range past the end.
    #[must_use]
    pub fn try_slice(&self, range: Range<u64>) -> Option<Self> {
        let BodySource::Memory { bytes, piece_len } = &self.source else {
            return None;
        };
        let start = usize::try_from(range.start).ok()?;
        let end = usize::try_from(range.end).ok()?;
        (start <= end && end <= bytes.len()).then(|| Self {
            len: range.end - range.start,
            source: BodySource::Memory {
                bytes: bytes.slice(start..end),
                piece_len: *piece_len,
            },
        })
    }

    /// The CRC32C of a body held in memory, `None` for one that streams.
    #[must_use]
    pub fn crc32c(&self) -> Option<u32> {
        match &self.source {
            BodySource::Memory { bytes, .. } => Some(crc32c::crc32c(bytes)),
            BodySource::Stream(_) => None,
        }
    }

    /// Another body of the same bytes, in the same pieces, for a put that
    /// sends them again. `None` for a body that streams, which yields its
    /// pieces once.
    #[must_use]
    pub fn try_clone(&self) -> Option<Self> {
        match &self.source {
            BodySource::Memory { bytes, piece_len } => Some(Self {
                len: self.len,
                source: BodySource::Memory {
                    bytes: bytes.clone(),
                    piece_len: *piece_len,
                },
            }),
            BodySource::Stream(_) => None,
        }
    }

    /// The pieces for a provider to send, checked against the declared
    /// length: the stream ends with an error instead of ending short or
    /// running past the length. Any other error is the body's own. Empty
    /// pieces are dropped, so a provider never sends an empty write or a
    /// zero-length chunk, which ends a chunked body.
    ///
    /// The piece that completes the declared length comes only after the body
    /// ends without an error. So a provider that stops at the declared length,
    /// as an HTTP client with a `Content-Length` does, never sends the last
    /// byte of a failed body. An empty body has no last byte, so a provider
    /// reads it to its end before it sends the request.
    pub fn into_pieces(self) -> impl Stream<Item = io::Result<Bytes>> + Unpin + 'static {
        let pieces = match self.source {
            BodySource::Memory { bytes, piece_len } => {
                let len = bytes.len();
                stream::iter((0..len).step_by(piece_len).map(move |start| {
                    Ok(bytes.slice(start..len.min(start.saturating_add(piece_len))))
                }))
                .boxed_local()
            }
            BodySource::Stream(pieces) => pieces,
        };
        ExactLen {
            pieces,
            remaining: self.len,
            last: None,
            done: false,
        }
    }
}

impl fmt::Debug for PutBody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PutBody")
            .field("len", &self.len)
            .field("repeatable", &self.is_repeatable())
            .finish_non_exhaustive()
    }
}

struct ExactLen {
    pieces: LocalBoxStream<'static, io::Result<Bytes>>,
    remaining: u64,
    /// The piece that completes the declared length, held until the body ends.
    last: Option<Bytes>,
    done: bool,
}

impl Stream for ExactLen {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        loop {
            let failure = match ready!(self.pieces.poll_next_unpin(context)) {
                Some(Ok(piece)) if piece.is_empty() => continue,
                Some(Ok(piece)) => match self.remaining.checked_sub(piece.len() as u64) {
                    Some(0) => {
                        self.remaining = 0;
                        self.last = Some(piece);
                        continue;
                    }
                    Some(remaining) => {
                        self.remaining = remaining;
                        return Poll::Ready(Some(Ok(piece)));
                    }
                    None => io::Error::new(
                        io::ErrorKind::InvalidData,
                        "the body yields more bytes than its declared length",
                    ),
                },
                Some(Err(error)) => error,
                None if self.remaining == 0 => {
                    self.done = true;
                    return Poll::Ready(self.last.take().map(Ok));
                }
                None => io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "the body ends {} bytes short of its declared length",
                        self.remaining
                    ),
                ),
            };
            self.last = None;
            self.done = true;
            return Poll::Ready(Some(Err(failure)));
        }
    }
}

/// What a put does when an object exists under its key.
///
/// A provider refuses a mode that it does not know with
/// [`ObjectStoreError::Unsupported`], and never falls back to an overwrite,
/// so a later mode, such as a compare-and-swap on the etag, stays safe.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PutMode {
    /// Replace any object under the key.
    #[default]
    Overwrite,
    /// Create the object only when no object exists under the key when the
    /// put commits. Of the puts that race on one key, at most one succeeds.
    IfAbsent,
    /// Replace the object only when the one under the key when the put
    /// commits has this etag, as [`ObjectRange::etag`] or
    /// [`ObjectMeta::etag`] reported it. Of the puts that race on one etag,
    /// at most one succeeds.
    IfMatch(String),
}

/// How a put stores its object.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutOptions {
    /// When the put may commit: always, only on a free key, or only over an
    /// object of one etag.
    pub mode: PutMode,
    /// The user metadata that the object carries, which [`validate_metadata`]
    /// must accept.
    pub metadata: UserMetadata,
    /// CRC32C of the whole body, which the put compares with the bytes, see
    /// [`ObjectStore::put`]. A provider never holds a whole body in memory or
    /// reads it twice to compute a CRC32C. So without this value, only a
    /// provider that can send a checksum after the body, as S3 can in a
    /// trailer, compares one.
    pub crc32c: Option<u32>,
    /// Whether the put may go up in parts. Whole by default.
    pub parts: PutParts,
}

/// Whether a put may go up in parts.
///
/// A provider's [`ObjectStore::put`] ignores it. Only the caller that drives
/// the calls of an upload in parts reads it. An upload in parts adds the
/// round trips of its begin and its completion, and on GCS the deletes of its
/// temporary objects, so only a large object that no producer waits for, a
/// long-term segment, asks for it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PutParts {
    /// One request sends the whole body.
    #[default]
    Whole,
    /// A body that is long enough may go up in parts, see
    /// [`ObjectStore::begin_parts`].
    Allowed,
}

/// What a put that [`ObjectStore::put`] stored returns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutOutcome {
    /// The etag of the object this put stored, as [`ObjectRange::etag`] and
    /// [`ObjectMeta::etag`] report it, so [`PutMode::IfMatch`] takes it.
    /// `None` when the store's answer names none, as an S3-compatible store
    /// may leave out `ETag`. A caller that needs it then reads the object,
    /// and never heads it after the put: another writer's object can be
    /// there by then.
    pub etag: Option<String>,
}

impl PutOutcome {
    /// The outcome of a put whose answer named `etag`.
    #[must_use]
    pub fn with_etag(etag: impl Into<String>) -> Self {
        Self {
            etag: Some(etag.into()),
        }
    }
}

/// The furthest log byte verified by an indexed scan, shared with its deadlines.
#[derive(Debug, Clone, Default)]
pub struct VerificationProgress(Rc<Cell<u64>>);

impl VerificationProgress {
    /// A retry must pass the previous attempt before it can extend the deadline.
    pub fn read_through(&self, end: u64) {
        self.0.set(self.0.get().max(end));
    }

    /// Let a scan continue across budget windows while it advances. A queued
    /// or stalled job gets no extension for a window without progress.
    pub async fn while_progressing<T, Timer: Future<Output = ()>>(
        &self,
        work: impl Future<Output = T>,
        mut window: impl FnMut() -> Timer,
    ) -> Option<T> {
        let mut work = pin!(work);
        loop {
            let before = self.0.get();
            match future::select(work.as_mut(), pin!(window())).await {
                Either::Left((result, _)) => return Some(result),
                Either::Right(_) if self.0.get() == before => return None,
                Either::Right(_) => {}
            }
        }
    }
}

/// Format-specific checks for a sparse index over a checksummed log.
pub trait IndexedLogCheck {
    /// Encoded length of one index entry.
    fn entry_len(&self) -> usize;

    /// Encoded length of one log header.
    fn header_len(&self) -> usize;

    /// Validate entry ordering and return the position of its log header.
    fn position(&self, previous: Option<&[u8]>, entry: &[u8]) -> Option<u64>;

    /// Decode the length of the batch at a known boundary. If an index
    /// entry points here, check that it names this batch.
    fn batch_len(&self, header: &[u8], entry: Option<&[u8]>) -> Option<u64>;

    /// Maximum index bytes to accept and budget for a verified read.
    /// The default allows one entry per header-sized portion of the log.
    fn index_read_bound(&self, log_size: u64) -> u64 {
        (log_size / self.header_len().max(1) as u64).saturating_mul(self.entry_len() as u64)
    }
}

/// What [`ObjectStore::head`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// The bytes of the object.
    pub size: u64,
    /// Changes when the object is replaced with other bytes. Compare it,
    /// never parse it.
    pub etag: String,
    /// When the store committed the object, by the store's clock, to the
    /// second or finer. Housekeeping compares it with its grace period, so it
    /// is never a time that a writer chose.
    pub last_modified: SystemTime,
    /// Identity of a filesystem object whose upload `ETag` and mtime can
    /// be preserved by an out-of-band file replacement. Not a write token.
    pub filesystem_revision: Option<FilesystemRevision>,
    /// The user metadata that the put stored with the object.
    pub metadata: UserMetadata,
    /// CRC32C that the store computed over the bytes it holds, never one that
    /// a writer declared, as a hash in `metadata` is. A caller that finds an
    /// object under its own key after a lost answer accepts it as its own only
    /// when this value equals the CRC32C that the caller recorded. `None` when
    /// the store keeps no CRC32C, as Azure Blob does, and the caller then
    /// reads the object back to compare it.
    pub crc32c: Option<u32>,
}

/// An observed file identity and change time. Compare only observations of
/// the same key on the same store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilesystemRevision {
    pub(crate) device: u64,
    pub(crate) inode: u64,
    pub(crate) changed: (i64, i64),
}

/// What [`ObjectStore::get_range`] returns: the bytes of a range, and the
/// object that they come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRange {
    /// The bytes of the range, cut at the end of the object.
    pub bytes: Bytes,
    /// The etag of the object that the bytes come from, as
    /// [`ObjectStore::head`] reports it.
    pub etag: String,
    /// The size of the whole object, not of the range.
    pub size: u64,
}

/// One page of a listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListRequest<'a> {
    /// Lists the keys that start with it. An empty prefix lists every key.
    pub prefix: &'a str,
    /// [`ListPage::next`] of the previous page, `None` for the first page.
    pub continuation: Option<&'a str>,
    /// The most objects the page holds, clamped as [`Self::page_len`] says.
    pub max_keys: usize,
}

impl<'a> ListRequest<'a> {
    /// The first page of the objects under `prefix`, as long as a page can be.
    #[must_use]
    pub const fn new(prefix: &'a str) -> Self {
        Self {
            prefix,
            continuation: None,
            max_keys: MAX_KEYS_PER_REQUEST,
        }
    }

    /// The page that follows the one whose [`ListPage::next`] is `continuation`.
    #[must_use]
    pub const fn after(self, continuation: &'a str) -> Self {
        Self {
            continuation: Some(continuation),
            ..self
        }
    }

    /// The same request, for a page of at most `max_keys` objects, clamped
    /// as [`Self::page_len`] says.
    #[must_use]
    pub const fn with_max_keys(self, max_keys: usize) -> Self {
        Self { max_keys, ..self }
    }

    /// `max_keys` clamped to `1..=MAX_KEYS_PER_REQUEST`: the most objects a
    /// provider returns for this request.
    #[must_use]
    pub fn page_len(&self) -> usize {
        self.max_keys.clamp(1, MAX_KEYS_PER_REQUEST)
    }
}

/// One page of a listing, see [`ObjectStore::list`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListPage {
    /// The objects of the page, in the byte order of their keys.
    pub objects: Vec<ListedObject>,
    /// Opaque continuation that resumes the listing strictly after the last
    /// key of this page, `None` on the last page.
    pub next: Option<String>,
}

/// One object of a [`ListPage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    /// The whole key of the object, prefix included.
    pub key: String,
    /// The bytes of the object.
    pub size: u64,
    /// The same value [`ObjectStore::head`] reports.
    pub etag: String,
    /// The time [`ObjectStore::head`] reports, at least to the second.
    pub last_modified: SystemTime,
}

/// What a batch delete left undone.
#[derive(Debug, Default)]
#[must_use = "a delete returns `Ok` with the keys that it did not delete"]
pub struct DeleteOutcome {
    /// The keys of the batch that were not deleted, each with its reason:
    /// [`ObjectStoreError::InvalidKey`] for a key that [`validate_key`]
    /// refuses, or the error that the store returned for the key.
    pub failed: Vec<DeleteFailure>,
}

impl DeleteOutcome {
    /// Whether the store deleted every key of the batch.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.failed.is_empty()
    }
}

/// A key of a batch delete that was not deleted.
#[derive(Debug)]
pub struct DeleteFailure {
    /// The key, as the batch named it.
    pub key: String,
    /// Why the key was not deleted.
    pub error: ObjectStoreError,
}

/// Checks `key` against the rules every provider enforces.
///
/// A key is at most [`MAX_KEY_LEN`] bytes of at most [`MAX_KEY_SEGMENTS`]
/// `/`-separated segments, each at most [`MAX_KEY_SEGMENT_LEN`] bytes. No
/// segment is empty or starts with `.`, which keeps `.` and `..` out of
/// filesystem paths and leaves dot-names free for a provider's scratch files.
/// No segment ends with `.`, and no key holds a Unicode noncharacter, because
/// Azure Blob refuses both. No key holds a control character or `\`.
///
/// # Errors
/// [`ObjectStoreError::InvalidKey`] that names the broken rule.
pub fn validate_key(key: &str) -> Result<(), ObjectStoreError> {
    check_key(key, false).map_err(|reason| invalid_key(key, reason))
}

/// Checks a listing prefix: a key whose last segment can be partial or empty.
/// An empty prefix lists every key.
///
/// # Errors
/// [`ObjectStoreError::InvalidKey`] that names the broken rule.
pub fn validate_prefix(prefix: &str) -> Result<(), ObjectStoreError> {
    if prefix.is_empty() {
        return Ok(());
    }
    check_key(prefix, true).map_err(|reason| invalid_key(prefix, reason))
}

/// Checks that every entry is portable across providers and that all of them
/// fit in [`MAX_METADATA_LEN`] bytes.
///
/// # Errors
/// [`ObjectStoreError::InvalidRequest`] that names the broken rule.
pub fn validate_metadata(metadata: &UserMetadata) -> Result<(), ObjectStoreError> {
    let mut total = 0;
    for (name, value) in metadata {
        if !is_portable_name(name) {
            return Err(ObjectStoreError::InvalidRequest(format!(
                "metadata name {name:?} is not lowercase ASCII letters, digits and '-' \
                 starting with a letter"
            )));
        }
        if !is_portable_value(value) {
            return Err(ObjectStoreError::InvalidRequest(format!(
                "metadata value of {name:?} is not printable ASCII without a space at \
                 either end"
            )));
        }
        total += name.len() + value.len();
    }
    if total > MAX_METADATA_LEN {
        return Err(ObjectStoreError::InvalidRequest(format!(
            "metadata takes {total} bytes, more than {MAX_METADATA_LEN}"
        )));
    }
    Ok(())
}

/// Checks a range before a provider sends it.
///
/// # Errors
/// [`ObjectStoreError::InvalidRequest`] for an empty range.
pub fn validate_range(range: &Range<u64>) -> Result<(), ObjectStoreError> {
    if range.is_empty() {
        return Err(ObjectStoreError::InvalidRequest(format!(
            "range {}..{} is empty",
            range.start, range.end
        )));
    }
    Ok(())
}

/// Checks the size of a delete batch. A provider then checks each key with
/// [`validate_key`], and reports a refused key in [`DeleteOutcome::failed`].
///
/// # Errors
/// [`ObjectStoreError::InvalidRequest`] for more than
/// [`MAX_KEYS_PER_REQUEST`] keys.
pub fn validate_delete(keys: &[String]) -> Result<(), ObjectStoreError> {
    if keys.len() > MAX_KEYS_PER_REQUEST {
        return Err(ObjectStoreError::InvalidRequest(format!(
            "{} keys in one delete, at most {MAX_KEYS_PER_REQUEST}",
            keys.len()
        )));
    }
    Ok(())
}

/// The rule `key` breaks. In a prefix, the last segment is partial, so it can
/// be empty or end with `.`.
fn check_key(key: &str, prefix: bool) -> Result<(), &'static str> {
    // The reasons below spell out these limits.
    const _: () =
        assert!(MAX_KEY_LEN == 1024 && MAX_KEY_SEGMENT_LEN == 200 && MAX_KEY_SEGMENTS == 254);
    if key.is_empty() {
        return Err("is empty");
    }
    if key.len() > MAX_KEY_LEN {
        return Err("is longer than 1024 bytes");
    }
    if key
        .chars()
        .any(|character| character.is_control() || character == '\\')
    {
        return Err("holds a control character or a backslash");
    }
    if key.chars().any(is_noncharacter) {
        return Err("holds a Unicode noncharacter");
    }
    if key.split('/').count() > MAX_KEY_SEGMENTS {
        return Err("has more than 254 segments");
    }
    let mut segments = key.split('/').peekable();
    while let Some(segment) = segments.next() {
        if segment.starts_with('.') {
            return Err("has a segment that starts with '.'");
        }
        if segment.len() > MAX_KEY_SEGMENT_LEN {
            return Err("has a segment longer than 200 bytes");
        }
        let partial = prefix && segments.peek().is_none();
        if segment.is_empty() && !partial {
            return Err("has an empty segment");
        }
        if segment.ends_with('.') && !partial {
            return Err("has a segment that ends with '.'");
        }
    }
    Ok(())
}

/// U+FDD0 to U+FDEF, and the last two code points of every plane.
fn is_noncharacter(character: char) -> bool {
    let code = u32::from(character);
    (0xFDD0..=0xFDEF).contains(&code) || (code & 0xFFFE) == 0xFFFE
}

fn invalid_key(key: &str, reason: &'static str) -> ObjectStoreError {
    ObjectStoreError::InvalidKey {
        key: key.to_owned(),
        reason,
    }
}

fn is_portable_name(name: &str) -> bool {
    name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn is_portable_value(value: &str) -> bool {
    value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
        && !value.starts_with(' ')
        && !value.ends_with(' ')
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use futures::channel::mpsc;
    use futures::executor::block_on;
    use futures::stream::TryStreamExt;

    use super::*;

    fn drain(body: PutBody) -> io::Result<Vec<u8>> {
        block_on(
            body.into_pieces()
                .try_fold(Vec::new(), |mut collected, piece| async move {
                    collected.extend_from_slice(&piece);
                    Ok(collected)
                }),
        )
    }

    /// Takes pieces until it holds the declared length, and then stops
    /// without polling for the end, as an HTTP client with a `Content-Length`
    /// does.
    fn send_declared_length(body: PutBody) -> io::Result<Vec<u8>> {
        let len = body.len();
        let mut pieces = body.into_pieces();
        let mut sent = Vec::new();
        while (sent.len() as u64) < len {
            match block_on(pieces.next()) {
                Some(Ok(piece)) => sent.extend_from_slice(&piece),
                Some(Err(error)) => return Err(error),
                None => return Err(io::ErrorKind::UnexpectedEof.into()),
            }
        }
        Ok(sent)
    }

    fn pieces(parts: &'static [&'static [u8]]) -> impl Stream<Item = io::Result<Bytes>> + 'static {
        stream::iter(parts.iter().map(|part| Ok(Bytes::from_static(part))))
    }

    #[test]
    fn given_pieces_matching_declared_length_when_draining_should_yield_them_in_order() {
        let body = PutBody::from_stream(6, pieces(&[b"ab", b"", b"cdef"]));

        assert_eq!(drain(body).unwrap(), b"abcdef");
    }

    #[test]
    fn given_empty_pieces_when_draining_should_never_yield_them() {
        let body = PutBody::from_stream(4, pieces(&[b"", b"12", b"", b"34", b""]));
        let empty = PutBody::from_stream(0, pieces(&[b"", b""]));

        let yielded: Vec<Bytes> = block_on(body.into_pieces().try_collect()).unwrap();
        let from_empty: Vec<Bytes> = block_on(empty.into_pieces().try_collect()).unwrap();

        assert_eq!(yielded, ["12", "34"]);
        assert!(from_empty.is_empty(), "{from_empty:?}");
    }

    #[test]
    fn given_short_stream_when_draining_should_end_with_unexpected_eof() {
        let body = PutBody::from_stream(7, pieces(&[b"ab", b"cdef"]));

        let error = drain(body).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn given_long_stream_when_draining_should_end_with_invalid_data() {
        let body = PutBody::from_stream(5, pieces(&[b"ab", b"cdef"]));

        let error = drain(body).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn given_failing_stream_when_draining_should_pass_its_error_through() {
        let failing = stream::iter([
            Ok(Bytes::from_static(b"ab")),
            Err(io::Error::other("disk read failed")),
        ]);
        let body = PutBody::from_stream(4, failing);

        let error = drain(body).unwrap_err();

        assert_eq!(error.to_string(), "disk read failed");
    }

    #[test]
    fn given_error_after_last_piece_when_sending_declared_length_should_never_send_last_byte() {
        let body = PutBody::from_stream(
            4,
            stream::iter([
                Ok(Bytes::from_static(b"12")),
                Ok(Bytes::from_static(b"34")),
                Err(io::Error::other("hash mismatch")),
            ]),
        );

        let error = send_declared_length(body).unwrap_err();

        assert_eq!(error.to_string(), "hash mismatch");
    }

    #[test]
    fn given_extra_piece_after_declared_length_when_sending_should_never_send_last_byte() {
        let body = PutBody::from_stream(4, pieces(&[b"1234", b"5"]));

        let error = send_declared_length(body).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn given_clean_body_when_sending_declared_length_should_send_every_byte() {
        let body = PutBody::from_stream(6, pieces(&[b"12", b"", b"3456"]));

        assert_eq!(send_declared_length(body).unwrap(), b"123456");
    }

    #[test]
    fn given_last_piece_when_end_is_pending_should_hold_piece_until_end() {
        let (sender, receiver) = mpsc::unbounded::<io::Result<Bytes>>();
        let mut pieces = PutBody::from_stream(4, receiver).into_pieces();
        let mut context = Context::from_waker(Waker::noop());
        sender
            .unbounded_send(Ok(Bytes::from_static(b"1234")))
            .unwrap();

        assert!(pieces.poll_next_unpin(&mut context).is_pending());
        drop(sender);

        assert!(matches!(
            pieces.poll_next_unpin(&mut context),
            Poll::Ready(Some(Ok(piece))) if piece == "1234"
        ));
        assert!(matches!(
            pieces.poll_next_unpin(&mut context),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn given_bytes_when_building_body_should_declare_their_length() {
        let body = PutBody::from_bytes(Bytes::from_static(b"segment"));

        assert_eq!(body.len(), 7);
        assert!(!body.is_empty());
        assert!(PutBody::from_bytes(Bytes::new()).is_empty());
        assert_eq!(drain(body).unwrap(), b"segment");
    }

    #[test]
    fn given_bytes_in_pieces_when_draining_should_hand_over_each_piece_and_the_rest() {
        let body = PutBody::from_bytes_in_pieces(Bytes::from_static(b"abcdefg"), 3);

        let yielded: Vec<Bytes> = block_on(body.into_pieces().try_collect()).unwrap();

        assert_eq!(yielded, ["abc", "def", "g"]);
        let empty = PutBody::from_bytes_in_pieces(Bytes::new(), 3);
        assert_eq!(drain(empty).unwrap(), b"");
    }

    #[test]
    fn given_body_in_memory_when_cloning_should_give_a_copy_of_the_same_pieces() {
        let body = PutBody::from_bytes_in_pieces(Bytes::from_static(b"segment"), 4);

        let copy = body.try_clone().unwrap();

        assert!(body.is_repeatable() && copy.is_repeatable());
        assert_eq!(copy.len(), 7);
        let pieces: Vec<Bytes> = block_on(copy.into_pieces().try_collect()).unwrap();
        assert_eq!(pieces, ["segm", "ent"]);
        assert_eq!(drain(body).unwrap(), b"segment");
        assert!(PutBody::from_bytes("bytes").try_clone().is_some());
    }

    #[test]
    fn given_streamed_body_when_cloning_should_refuse() {
        let body = PutBody::from_stream(6, pieces(&[b"ab", b"cdef"]));

        assert!(!body.is_repeatable());
        assert!(body.try_clone().is_none());
        assert_eq!(drain(body).unwrap(), b"abcdef");
    }

    #[test]
    fn given_traversal_hidden_empty_or_long_parts_when_validating_key_should_refuse() {
        let longest = format!(
            "{}/{}",
            vec!["x".repeat(MAX_KEY_SEGMENT_LEN); 5].join("/"),
            "x".repeat(MAX_KEY_LEN - 5 * (MAX_KEY_SEGMENT_LEN + 1))
        );
        assert_eq!(longest.len(), MAX_KEY_LEN);
        let too_long = format!("{longest}x");
        let longest_segment = format!("a/{}", "x".repeat(MAX_KEY_SEGMENT_LEN));
        let too_long_segment = format!("{longest_segment}x");
        for key in [
            "",
            "/a",
            "a/",
            "a//b",
            "../a",
            "a/..",
            "a/.tmp",
            ".a",
            "a\\b",
            "a\nb",
            &too_long,
            &too_long_segment,
        ] {
            assert!(validate_key(key).is_err(), "{key:?} should be refused");
        }
        for key in [
            "a",
            "a/b",
            "iggy/1/2/3/4/00000000000000000000.log",
            "a-b_c.d",
            &longest,
            &longest_segment,
        ] {
            assert!(validate_key(key).is_ok(), "{key:?} should be accepted");
        }
    }

    #[test]
    fn given_parts_azure_refuses_when_validating_key_should_refuse() {
        let most_segments = format!("{}a", "a/".repeat(MAX_KEY_SEGMENTS - 1));
        let too_many_segments = format!("a/{most_segments}");
        for key in [
            "a/b.",
            "a./b",
            "a/b..",
            "a\u{fdd0}",
            "a\u{fdef}",
            "a\u{fffe}",
            "a/\u{ffff}",
            "a\u{1fffe}",
            "a\u{10ffff}",
            &too_many_segments,
        ] {
            assert!(validate_key(key).is_err(), "{key:?} should be refused");
        }
        for key in [
            "a.b/c",
            "a\u{fdcf}",
            "a\u{fdf0}",
            "a\u{fffd}",
            "caf\u{e9}/\u{65e5}\u{672c}/\u{1f600}",
            "space and+plus%20?#",
            &most_segments,
        ] {
            assert!(validate_key(key).is_ok(), "{key:?} should be accepted");
        }
    }

    #[test]
    fn given_partial_last_segment_when_validating_prefix_should_accept() {
        for prefix in ["", "a/", "a/b", "a/b/0000", "a/b."] {
            assert!(
                validate_prefix(prefix).is_ok(),
                "{prefix:?} should be accepted"
            );
        }
        for prefix in ["/", "a//", "../", "a/.", "a/../b", "a./"] {
            assert!(
                validate_prefix(prefix).is_err(),
                "{prefix:?} should be refused"
            );
        }
    }

    #[test]
    fn given_non_portable_entries_when_validating_metadata_should_refuse() {
        let entry =
            |name: &str, value: &str| UserMetadata::from([(name.to_owned(), value.to_owned())]);
        for (name, value) in [("start-offset", "42"), ("a1", ""), ("a", "~ !")] {
            assert!(validate_metadata(&entry(name, value)).is_ok(), "{name:?}");
        }
        for (name, value) in [
            ("Start", "42"),
            ("start_offset", "42"),
            ("1start", "42"),
            ("", "42"),
            ("start", " 42"),
            ("start", "42 "),
            ("start", "\u{e9}"),
            ("start", "4\t2"),
        ] {
            assert!(
                validate_metadata(&entry(name, value)).is_err(),
                "{name:?} = {value:?}"
            );
        }
        let at_limit = entry("a", &"x".repeat(MAX_METADATA_LEN - 1));
        assert!(validate_metadata(&at_limit).is_ok());
        let over_limit = entry("a", &"x".repeat(MAX_METADATA_LEN));
        assert!(validate_metadata(&over_limit).is_err());
    }

    #[test]
    fn given_max_keys_out_of_bounds_when_paging_should_clamp() {
        assert_eq!(ListRequest::new("a/").with_max_keys(0).page_len(), 1);
        assert_eq!(ListRequest::new("a/").with_max_keys(7).page_len(), 7);
        assert_eq!(
            ListRequest::new("a/").with_max_keys(5000).page_len(),
            MAX_KEYS_PER_REQUEST
        );
    }

    #[test]
    fn given_too_many_keys_when_validating_delete_should_refuse() {
        let keys: Vec<String> = (0..=MAX_KEYS_PER_REQUEST)
            .map(|index| format!("a/{index}"))
            .collect();

        assert!(matches!(
            validate_delete(&keys),
            Err(ObjectStoreError::InvalidRequest(_))
        ));
        assert!(validate_delete(&keys[..MAX_KEYS_PER_REQUEST]).is_ok());
    }

    #[test]
    fn given_invalid_key_when_validating_delete_should_leave_it_to_each_key() {
        let keys = ["a/1".to_owned(), "a//2".to_owned()];

        assert!(validate_delete(&keys).is_ok());
    }
}
