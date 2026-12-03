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

//! One pass of the copy of a shadow partition: what it reads and writes,
//! with no state of the shard.
//!
//! The copy manifest lists only segments whose objects are stored, and
//! never lists one whose objects are gone:
//!
//! 1. The first pass on a primary reads the copy manifest, and lists the
//!    copy of the incarnation. Every object that no listed segment names,
//!    left by a pass that stopped between a put and the manifest, waits to
//!    be deleted.
//! 2. A listed segment that the wanted manifest no longer lists leaves the
//!    copy manifest first. Its objects wait to be deleted.
//! 3. A wanted segment the copy lacks is copied, its `.index` and then its
//!    `.log`, and only then listed in a new copy manifest.
//! 4. An object that waited out the grace and no listed segment names is
//!    deleted, once the stored copy manifest is read back as the one this
//!    pass holds. An earlier primary whose pass ended late may have stored
//!    another.
//!
//! Server-side copies (S3 `CopyObject`) would save the bytes this node moves
//! between the two stores. They work only within one provider and between
//! buckets that one set of credentials reaches, so this version reads and
//! writes.

#![allow(
    clippy::future_not_send,
    reason = "a pass runs on the shard that started it and never crosses threads"
)]

use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::LocalBoxFuture;
use futures::stream;
use iggy_object_store::{
    KeyLayout, LongTermKey, ManifestSegment, ObjectPrefix, ObjectStoreError, PartitionManifest,
    PutBody, SegmentKey, SegmentObject, TierScopeToken,
};
use partitions::{ReadCache, RemoteObjects, RemoteSegments, StoreSlot};

/// The most segments one pass copies, so a long backlog does not hold a
/// pass, and the trims it misses meanwhile, for long.
pub const SEGMENTS_PER_PASS: usize = 8;

/// The bytes of one ranged read of the peer's store while an object is
/// copied. The put takes them as they come, so no more than a few of them
/// are in memory at once.
pub const COPY_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// What this node writes to its own store for the copies of its peers'
/// segments, and how it reads them back.
pub trait PeerCopyStore {
    /// The layout of this cluster's root.
    fn layout(&self) -> &KeyLayout;

    /// The whole object under `key`, `None` when there is none.
    fn get<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>>;

    /// Store `body` under `key`, refused unless its bytes hash to `crc32c`
    /// when that is given.
    fn put<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        crc32c: Option<u32>,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>>;

    /// Every key under `prefix`.
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Vec<String>, ObjectStoreError>>;

    /// Delete `keys`. A missing key counts as deleted.
    fn delete<'a>(
        &'a self,
        keys: &'a [String],
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>>;

    /// The reads of the polls under `layout`, the root of a copy, through
    /// `cache` as the store in `slot`.
    fn reads(
        &self,
        layout: KeyLayout,
        cache: Option<&Rc<ReadCache>>,
        slot: StoreSlot,
    ) -> RemoteSegments;
}

/// An object of the copy that waits to be deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingDelete {
    pub key: String,
    /// When it started to wait, in microseconds since the Unix epoch.
    pub since: u64,
}

/// What one pass starts from.
pub struct CopyPass {
    /// The peer's root, where the objects are read.
    pub peer_root: KeyLayout,
    /// The root of the copy in this cluster's store.
    pub copy_root: KeyLayout,
    /// What the copy should hold, see
    /// [`partitions::IggyPartition::peer_copy_wanted`].
    pub wanted: PartitionManifest,
    /// The copy manifest as the last pass stored or read it, `None` before
    /// the first pass on this primary.
    pub held: Option<PartitionManifest>,
    pub pending: Vec<PendingDelete>,
    /// In microseconds since the Unix epoch.
    pub now: u64,
    /// How long an object no listed segment names waits before it is
    /// deleted: polls planned before it left the copy may still read it.
    pub grace: Duration,
    pub segments_per_pass: usize,
}

/// What a pass did.
#[derive(Debug, Default)]
pub struct CopyPassOutcome {
    /// The copy manifest as stored at the end of the pass, `None` when the
    /// pass could not read it.
    pub held: Option<PartitionManifest>,
    pub pending: Vec<PendingDelete>,
    pub copied_segments: usize,
    /// The bytes of the `.log` and `.index` objects it copied.
    pub copied_bytes: u64,
    pub deleted: usize,
    /// Why the pass stopped early. The next pass starts where it stopped.
    pub error: Option<String>,
}

impl CopyPass {
    /// Run the pass. `peer` reads the peer's store, and `None` copies
    /// nothing, as for a peer the node does not read now or that retired:
    /// the pass then only drops and deletes.
    pub async fn run(
        self,
        own: &dyn PeerCopyStore,
        peer: Option<Rc<dyn RemoteObjects>>,
        token: &TierScopeToken,
    ) -> CopyPassOutcome {
        let manifest_key = self.copy_root.manifest_key(&self.wanted.prefix);
        let mut outcome = CopyPassOutcome {
            pending: self.pending.clone(),
            ..CopyPassOutcome::default()
        };
        let held = match self.held.clone() {
            Some(held) => held,
            None => match self.load(own, &manifest_key, &mut outcome, token).await {
                Ok(held) => held,
                Err(error) => {
                    outcome.error = Some(error);
                    return outcome;
                }
            },
        };
        outcome.held = Some(held);
        if let Err(error) = self
            .drop_unwanted(own, &manifest_key, &mut outcome, token)
            .await
        {
            outcome.error = Some(error);
            return outcome;
        }
        if let Some(peer) = peer
            && let Err(error) = self
                .copy_missing(own, &peer, &manifest_key, &mut outcome, token)
                .await
        {
            outcome.error = Some(error);
        }
        if let Err(error) = self
            .delete_due(own, &manifest_key, &mut outcome, token)
            .await
        {
            outcome.error.get_or_insert(error);
        }
        outcome
    }

    /// Read the copy manifest, and queue every object of the copy that it
    /// does not name.
    async fn load(
        &self,
        own: &dyn PeerCopyStore,
        manifest_key: &str,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<PartitionManifest, String> {
        let stored = own
            .get(manifest_key, token)
            .await
            .map_err(|error| format!("reading the copy manifest failed: {error}"))?;
        let held = stored
            .and_then(|bytes| match PartitionManifest::decode(&bytes) {
                Ok(manifest) if manifest.prefix == self.wanted.prefix => Some(manifest),
                Ok(_) | Err(_) => {
                    tracing::warn!(
                        key = manifest_key,
                        "the copy manifest does not describe its incarnation; the copy starts \
                         again"
                    );
                    None
                }
            })
            .unwrap_or_else(|| empty(&self.wanted));
        let listed = own
            .list(
                &self.copy_root.incarnation_prefix(&self.wanted.prefix),
                token,
            )
            .await
            .map_err(|error| format!("listing the copy failed: {error}"))?;
        let named = self.keys_of(&held);
        for key in listed {
            if !named.contains(&key) && !outcome.pending.iter().any(|pending| pending.key == key) {
                outcome.pending.push(PendingDelete {
                    key,
                    since: self.now,
                });
            }
        }
        Ok(held)
    }

    /// Store a copy manifest without the segments the wanted one no longer
    /// lists, and queue their objects.
    async fn drop_unwanted(
        &self,
        own: &dyn PeerCopyStore,
        manifest_key: &str,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let Some(held) = outcome.held.as_ref() else {
            return Ok(());
        };
        let same_keys =
            held.segments_keyed_by_both_offsets == self.wanted.segments_keyed_by_both_offsets;
        let (kept, dropped): (Vec<_>, Vec<_>) = held
            .segments
            .iter()
            .partition(|segment| same_keys && self.wanted.segments.contains(segment));
        if dropped.is_empty() {
            return Ok(());
        }
        let next = listing(&self.wanted, kept);
        put_manifest(own, manifest_key, &next, token).await?;
        for segment in dropped {
            for object in SegmentObject::ALL {
                outcome.pending.push(PendingDelete {
                    key: self.copy_key(held, segment, object),
                    since: self.now,
                });
            }
        }
        outcome.held = Some(next);
        Ok(())
    }

    /// Copy the wanted segments the copy lacks, oldest first, each listed
    /// once its objects are stored.
    async fn copy_missing(
        &self,
        own: &dyn PeerCopyStore,
        peer: &Rc<dyn RemoteObjects>,
        manifest_key: &str,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let missing: Vec<ManifestSegment> = {
            let Some(held) = outcome.held.as_ref() else {
                return Ok(());
            };
            self.wanted
                .segments
                .iter()
                .filter(|segment| !held.segments.contains(segment))
                .take(self.segments_per_pass)
                .copied()
                .collect()
        };
        for segment in missing {
            let index_key = self.peer_key(&segment, SegmentObject::Index);
            let index_size = peer
                .head(&index_key)
                .await
                .map_err(|error| format!("reading the size of {index_key} failed: {error}"))?
                .size;
            let copied = [
                (SegmentObject::Index, index_size, None),
                (SegmentObject::Log, segment.size, Some(segment.crc32c)),
            ];
            for (object, size, crc32c) in copied {
                let from = self.peer_key(&segment, object);
                let to = self.copy_key(&self.wanted, &segment, object);
                let body = streamed(Rc::clone(peer), from.clone(), size);
                if let Err(error) = own.put(&to, body, crc32c, token).await {
                    // What a put that failed late stored is named by no
                    // listed segment.
                    outcome.pending.push(PendingDelete {
                        key: to,
                        since: self.now,
                    });
                    return Err(format!("copying {from} failed: {error}"));
                }
                outcome.copied_bytes += size;
            }
            let Some(held) = outcome.held.as_ref() else {
                return Ok(());
            };
            let mut segments: Vec<&ManifestSegment> = held.segments.iter().collect();
            segments.push(&segment);
            segments.sort_by_key(|listed| listed.start_offset);
            let next = listing(&self.wanted, segments);
            if let Err(error) = put_manifest(own, manifest_key, &next, token).await {
                for object in SegmentObject::ALL {
                    outcome.pending.push(PendingDelete {
                        key: self.copy_key(&self.wanted, &segment, object),
                        since: self.now,
                    });
                }
                return Err(error);
            }
            outcome.held = Some(next);
            outcome.copied_segments += 1;
        }
        Ok(())
    }

    /// Delete the objects that waited out the grace and that no listed
    /// segment names.
    async fn delete_due(
        &self,
        own: &dyn PeerCopyStore,
        manifest_key: &str,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let Some(held) = outcome.held.clone() else {
            return Ok(());
        };
        let named = self.keys_of(&held);
        outcome
            .pending
            .retain(|pending| !named.contains(&pending.key));
        let grace = u64::try_from(self.grace.as_micros()).unwrap_or(u64::MAX);
        let due: Vec<String> = outcome
            .pending
            .iter()
            .filter(|pending| self.now.saturating_sub(pending.since) >= grace)
            .map(|pending| pending.key.clone())
            .collect();
        if due.is_empty() {
            return Ok(());
        }
        let stored = own
            .get(manifest_key, token)
            .await
            .map_err(|error| format!("reading the copy manifest back failed: {error}"))?;
        let stored_is_held = match stored {
            Some(bytes) => PartitionManifest::decode(&bytes).is_ok_and(|stored| stored == held),
            None => held.segments.is_empty(),
        };
        if !stored_is_held {
            put_manifest(own, manifest_key, &held, token).await?;
        }
        own.delete(&due, token)
            .await
            .map_err(|error| format!("deleting copied objects failed: {error}"))?;
        outcome
            .pending
            .retain(|pending| !due.contains(&pending.key));
        outcome.deleted += due.len();
        Ok(())
    }

    fn peer_key(&self, segment: &ManifestSegment, object: SegmentObject) -> String {
        object_key(
            &self.peer_root,
            self.wanted.prefix,
            segment,
            self.wanted.segments_keyed_by_both_offsets,
            object,
        )
    }

    /// The key in the copy of `object` of `segment`, which `listed` lists.
    fn copy_key(
        &self,
        listed: &PartitionManifest,
        segment: &ManifestSegment,
        object: SegmentObject,
    ) -> String {
        object_key(
            &self.copy_root,
            listed.prefix,
            segment,
            listed.segments_keyed_by_both_offsets,
            object,
        )
    }

    /// The keys of every object of the segments `listed` lists.
    fn keys_of(&self, listed: &PartitionManifest) -> BTreeSet<String> {
        listed
            .segments
            .iter()
            .flat_map(|segment| {
                SegmentObject::ALL.map(|object| self.copy_key(listed, segment, object))
            })
            .collect()
    }
}

/// The key of `object` of `segment` of the incarnation `prefix` under
/// `layout`, keyed as its manifest says.
fn object_key(
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    segment: &ManifestSegment,
    keyed_by_both_offsets: bool,
    object: SegmentObject,
) -> String {
    if keyed_by_both_offsets {
        layout.long_term_key(&LongTermKey {
            prefix,
            start_offset: segment.start_offset,
            end_offset: segment.end_offset,
            object,
        })
    } else {
        layout.segment_key(&SegmentKey {
            prefix,
            start_offset: segment.start_offset,
            object,
        })
    }
}

/// A copy manifest of `wanted`'s incarnation that lists nothing.
fn empty(wanted: &PartitionManifest) -> PartitionManifest {
    listing(wanted, Vec::new())
}

/// The copy manifest that lists `segments`, in offset order, of `wanted`'s
/// incarnation.
fn listing(wanted: &PartitionManifest, segments: Vec<&ManifestSegment>) -> PartitionManifest {
    PartitionManifest {
        prefix: wanted.prefix,
        published_at: wanted.published_at,
        floor: segments.last().map(|segment| segment.end_offset),
        trim_point: wanted.trim_point,
        segments_keyed_by_both_offsets: wanted.segments_keyed_by_both_offsets,
        segments: segments.into_iter().copied().collect(),
    }
}

async fn put_manifest(
    own: &dyn PeerCopyStore,
    key: &str,
    manifest: &PartitionManifest,
    token: &TierScopeToken,
) -> Result<(), String> {
    own.put(key, PutBody::from_bytes(manifest.encode()), None, token)
        .await
        .map_err(|error| format!("storing the copy manifest failed: {error}"))
}

/// The body of a put of the `size` bytes of the peer's object `key`, read
/// [`COPY_CHUNK_BYTES`] at a time as the put takes them. A read that fails,
/// comes back short, or comes from another object than the reads before it
/// fails the body, so the put stores nothing.
fn streamed(peer: Rc<dyn RemoteObjects>, key: String, size: u64) -> PutBody {
    let chunks = stream::unfold((0_u64, None::<String>), move |(position, etag)| {
        let peer = Rc::clone(&peer);
        let key = key.clone();
        async move {
            if position >= size {
                return None;
            }
            let end = size.min(position.saturating_add(COPY_CHUNK_BYTES));
            let read = match peer.get_range(&key, position..end).await {
                Ok(range)
                    if range.bytes.len() as u64 == end - position
                        && range.size == size
                        && etag.as_ref().is_none_or(|etag| *etag == range.etag) =>
                {
                    return Some((Ok(range.bytes), (end, Some(range.etag))));
                }
                Ok(_) => io::Error::other(format!("{key} changed while it was copied")),
                Err(error) => io::Error::other(error.to_string()),
            };
            Some((Err(read), (size, etag)))
        }
    });
    PutBody::from_stream(size, chunks)
}
