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
//! 1. Each version of the copy manifest is a key of its own, stored by a
//!    create-only put, and the highest version is current. A pass that finds
//!    the next version taken ends, and the next pass reads the current one,
//!    so a writer that read an older version never replaces a newer one.
//! 2. The first pass on a primary reads the current version, and lists the
//!    copy of the incarnation. Every object that no listed segment names,
//!    left by a pass that stopped between a put and the manifest, waits to
//!    be deleted, as do the older versions.
//! 3. A listed segment leaves the copy manifest once it is retired: the
//!    committed peer manifest lists offsets past it and not the segment, so
//!    the shadow partition no longer serves it and no later peer manifest
//!    lists it again. Its objects wait to be deleted. A trim that the
//!    primary read but the partition did not commit removes nothing yet.
//! 4. A wanted segment the copy lacks is copied, its `.index` and then its
//!    `.log`, and only then listed in a new version. The first copied
//!    object of an incarnation follows a version that lists nothing, so the
//!    sweep of removed copies finds the copy by its manifest. A segment that
//!    overlaps one the copy lists waits until that one is retired.
//! 5. An object that waited out the grace, that no listed segment names and
//!    whose segment is retired is deleted, once the current version is read
//!    back as the one this pass holds. Another primary may still be passing,
//!    and may store and list the key of any segment that is not retired, so
//!    only a retired key is deleted, whatever version is current.
//!
//! Server-side copies (S3 `CopyObject`) would save the bytes this node moves
//! between the two stores. They work only within one provider and between
//! buckets that one set of credentials reaches, so this version reads and
//! writes.

#![allow(
    clippy::future_not_send,
    reason = "a pass runs on the shard that started it and never crosses threads"
)]

use std::collections::{BTreeMap, HashSet};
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

/// The most segments one pass tries to copy, so a long backlog does not
/// hold a pass, and the trims it misses meanwhile, for long.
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

    /// Store `body` under `key` only while no object is there, else
    /// [`ObjectStoreError::PreconditionFailed`].
    fn create<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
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

/// The current version of a copy manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldCopy {
    /// Zero while no version is stored.
    pub version: u64,
    pub manifest: PartitionManifest,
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
    /// The peer manifest the shadow partition committed, which alone
    /// retires segments.
    pub committed: Option<PartitionManifest>,
    /// The copy manifest as the last pass stored or read it, `None` before
    /// the first pass on this primary and after another writer stored a
    /// version.
    pub held: Option<HeldCopy>,
    pub pending: Vec<PendingDelete>,
    /// The segments, by first and last offset, whose copy failed before,
    /// with the number of the pass that last failed each. The pass tries
    /// them after the others, the one that failed longest ago first, so a
    /// few that keep failing do not starve the rest.
    pub failing: BTreeMap<(u64, u64), u64>,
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
    /// next pass reads it again: this one could not read it, or found a
    /// version that another writer stored.
    pub held: Option<HeldCopy>,
    pub pending: Vec<PendingDelete>,
    pub copied_segments: usize,
    /// The bytes of the `.log` and `.index` objects it copied.
    pub copied_bytes: u64,
    /// The segments, by first and last offset, whose copy failed.
    pub failed: Vec<(u64, u64)>,
    pub deleted: usize,
    /// Why the pass stopped early, or the first segment it could not copy.
    /// The next pass starts where it stopped.
    pub error: Option<String>,
    /// The keys of `pending`.
    queued: HashSet<String>,
}

impl CopyPassOutcome {
    /// Queue `key` for deletion at `now`, once.
    fn queue(&mut self, key: String, now: u64) {
        if self.queued.insert(key.clone()) {
            self.pending.push(PendingDelete { key, since: now });
        }
    }

    /// Stop waiting to delete the keys that `drop` picks.
    fn unqueue(&mut self, drop: impl Fn(&str) -> bool) {
        let queued = &mut self.queued;
        self.pending.retain(|pending| {
            let dropped = drop(&pending.key);
            if dropped {
                queued.remove(&pending.key);
            }
            !dropped
        });
    }
}

/// The segments of `wanted` that `held` does not list, both in offset order,
/// in one walk of each.
pub fn lacking<'a>(
    wanted: &'a [ManifestSegment],
    held: &'a [ManifestSegment],
) -> impl Iterator<Item = &'a ManifestSegment> + 'a {
    let mut held = held.iter().peekable();
    wanted.iter().filter(move |segment| {
        while held
            .next_if(|listed| listed.start_offset < segment.start_offset)
            .is_some()
        {}
        held.peek().is_none_or(|listed| *listed != *segment)
    })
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
        let mut outcome = CopyPassOutcome {
            queued: self
                .pending
                .iter()
                .map(|pending| pending.key.clone())
                .collect(),
            pending: self.pending.clone(),
            ..CopyPassOutcome::default()
        };
        let held = match self.held.clone() {
            Some(held) => held,
            None => match self.load(own, &mut outcome, token).await {
                Ok(held) => held,
                Err(error) => {
                    outcome.error = Some(error);
                    return outcome;
                }
            },
        };
        outcome.held = Some(held);
        if let Err(error) = self.drop_unwanted(own, &mut outcome, token).await {
            outcome.error = Some(error);
            return outcome;
        }
        if let Some(peer) = peer
            && let Err(error) = self.copy_missing(own, &peer, &mut outcome, token).await
        {
            outcome.error = Some(error);
        }
        if let Err(error) = self.delete_due(own, &mut outcome, token).await {
            outcome.error.get_or_insert(error);
        }
        outcome
    }

    /// Read the current version of the copy manifest, and queue the older
    /// versions and every object of the copy that it does not name.
    async fn load(
        &self,
        own: &dyn PeerCopyStore,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<HeldCopy, String> {
        let versions = self.versions(own, token).await?;
        let Some((version, key)) = versions.last() else {
            let held = HeldCopy {
                version: 0,
                manifest: self.listing(self.wanted.segments_keyed_by_both_offsets, Vec::new()),
            };
            self.queue_unnamed(own, &held, outcome, token).await?;
            return Ok(held);
        };
        let stored = own
            .get(key, token)
            .await
            .map_err(|error| format!("reading the copy manifest failed: {error}"))?
            .ok_or_else(|| format!("the copy manifest {key} went while it was read"))?;
        let manifest = match PartitionManifest::decode(&stored) {
            Ok(manifest) if manifest.prefix == self.wanted.prefix => manifest,
            Ok(_) | Err(_) => {
                tracing::warn!(
                    key,
                    "the copy manifest does not describe its incarnation; the copy starts again"
                );
                self.listing(self.wanted.segments_keyed_by_both_offsets, Vec::new())
            }
        };
        for (_, older) in &versions[..versions.len() - 1] {
            outcome.queue(older.clone(), self.now);
        }
        let held = HeldCopy {
            version: *version,
            manifest,
        };
        self.queue_unnamed(own, &held, outcome, token).await?;
        Ok(held)
    }

    /// The stored versions of the copy manifest and their keys, lowest
    /// first.
    async fn versions(
        &self,
        own: &dyn PeerCopyStore,
        token: &TierScopeToken,
    ) -> Result<Vec<(u64, String)>, String> {
        let listed = own
            .list(
                &self.copy_root.manifest_versions_prefix(&self.wanted.prefix),
                token,
            )
            .await
            .map_err(|error| format!("listing the copy manifest failed: {error}"))?;
        let mut versions: Vec<(u64, String)> = listed
            .into_iter()
            .filter_map(|key| {
                self.copy_root
                    .parse_manifest_version_key(&key)
                    .filter(|(prefix, _)| *prefix == self.wanted.prefix)
                    .map(|(_, version)| (version, key))
            })
            .collect();
        versions.sort_unstable();
        Ok(versions)
    }

    /// Queue every object of the copy that `held` does not name.
    async fn queue_unnamed(
        &self,
        own: &dyn PeerCopyStore,
        held: &HeldCopy,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let listed = own
            .list(
                &self.copy_root.incarnation_prefix(&self.wanted.prefix),
                token,
            )
            .await
            .map_err(|error| format!("listing the copy failed: {error}"))?;
        let named = self.keys_of(&held.manifest);
        for key in listed {
            if !named.contains(&key) {
                outcome.queue(key, self.now);
            }
        }
        Ok(())
    }

    /// Store a copy manifest without the retired segments, and queue their
    /// objects.
    async fn drop_unwanted(
        &self,
        own: &dyn PeerCopyStore,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let (Some(held), Some(committed)) = (outcome.held.as_ref(), self.committed.as_ref()) else {
            return Ok(());
        };
        let held = &held.manifest;
        let unlisted: Vec<&ManifestSegment> =
            if held.segments_keyed_by_both_offsets == committed.segments_keyed_by_both_offsets {
                lacking(&held.segments, &committed.segments).collect()
            } else {
                held.segments.iter().collect()
            };
        let dropped: Vec<ManifestSegment> = unlisted
            .into_iter()
            .filter(|segment| covers(committed, segment.end_offset))
            .copied()
            .collect();
        if dropped.is_empty() {
            return Ok(());
        }
        let dropped_keys: Vec<String> = dropped
            .iter()
            .flat_map(|segment| {
                SegmentObject::ALL.map(|object| self.copy_key(held, segment, object))
            })
            .collect();
        let kept = lacking(&held.segments, &dropped).collect();
        let next = self.listing(held.segments_keyed_by_both_offsets, kept);
        self.store_manifest(own, next, outcome, token).await?;
        for key in dropped_keys {
            outcome.queue(key, self.now);
        }
        Ok(())
    }

    /// Copy the wanted segments the copy lacks, oldest first and those that
    /// failed before last, each listed once its objects are stored. A
    /// segment whose copy fails leaves the later ones to go on.
    async fn copy_missing(
        &self,
        own: &dyn PeerCopyStore,
        peer: &Rc<dyn RemoteObjects>,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let (attempts, first_version) = {
            let Some(held) = outcome.held.as_ref() else {
                return Ok(());
            };
            let held_segments = &held.manifest.segments;
            if !held_segments.is_empty()
                && held.manifest.segments_keyed_by_both_offsets
                    != self.wanted.segments_keyed_by_both_offsets
            {
                return Ok(());
            }
            let missing = || {
                lacking(&self.wanted.segments, held_segments)
                    .filter(|segment| !overlaps_any(held_segments, segment))
            };
            let mut retried: Vec<(u64, &ManifestSegment)> = missing()
                .filter_map(|segment| {
                    self.failing
                        .get(&bounds(segment))
                        .map(|failed_at| (*failed_at, segment))
                })
                .collect();
            retried.sort_by_key(|(failed_at, segment)| (*failed_at, bounds(segment)));
            let attempts: Vec<ManifestSegment> = missing()
                .filter(|segment| !self.failing.contains_key(&bounds(segment)))
                .chain(retried.into_iter().map(|(_, segment)| segment))
                .take(self.segments_per_pass)
                .copied()
                .collect();
            (attempts, held.version == 0)
        };
        if attempts.is_empty() {
            return Ok(());
        }
        if first_version {
            let empty = self.listing(self.wanted.segments_keyed_by_both_offsets, Vec::new());
            self.store_manifest(own, empty, outcome, token).await?;
        }
        let mut first_error = None;
        for segment in attempts {
            if let Err(error) = self.copy_segment(own, peer, &segment, outcome, token).await {
                outcome.failed.push(bounds(&segment));
                first_error.get_or_insert(error);
                continue;
            }
            let Some(held) = outcome.held.as_ref() else {
                break;
            };
            let mut segments: Vec<&ManifestSegment> = held.manifest.segments.iter().collect();
            segments.push(&segment);
            segments.sort_by_key(|listed| listed.start_offset);
            let next = self.listing(self.wanted.segments_keyed_by_both_offsets, segments);
            // A write that failed may have stored the version, or another
            // primary's may name these keys, so they wait in the queue, which
            // drops them once a held version names them.
            if let Err(error) = self.store_manifest(own, next, outcome, token).await {
                for object in SegmentObject::ALL {
                    outcome.queue(self.copy_key(&self.wanted, &segment, object), self.now);
                }
                return Err(error);
            }
            outcome.copied_segments += 1;
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Copy the `.index` and then the `.log` of `segment`. On a failure
    /// both keys wait to be deleted: a put that failed may have stored its
    /// object, and the `.index` may be stored already.
    async fn copy_segment(
        &self,
        own: &dyn PeerCopyStore,
        peer: &Rc<dyn RemoteObjects>,
        segment: &ManifestSegment,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let index_key = self.peer_key(segment, SegmentObject::Index);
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
            let from = self.peer_key(segment, object);
            let to = self.copy_key(&self.wanted, segment, object);
            let body = streamed(Rc::clone(peer), from.clone(), size);
            if let Err(error) = own.put(&to, body, crc32c, token).await {
                for object in SegmentObject::ALL {
                    outcome.queue(self.copy_key(&self.wanted, segment, object), self.now);
                }
                return Err(format!("copying {from} failed: {error}"));
            }
            outcome.copied_bytes += size;
        }
        Ok(())
    }

    /// Store `next` as the version after the held one. A version that is
    /// taken ends the pass and leaves the outcome without a held manifest.
    async fn store_manifest(
        &self,
        own: &dyn PeerCopyStore,
        next: PartitionManifest,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let Some(held) = outcome.held.as_ref() else {
            return Err("the copy manifest is not held".to_owned());
        };
        let previous = held.version;
        let version = previous + 1;
        let key = self
            .copy_root
            .manifest_version_key(&self.wanted.prefix, version);
        match own
            .create(&key, PutBody::from_bytes(next.encode()), token)
            .await
        {
            Ok(()) => {
                if previous > 0 {
                    let older = self
                        .copy_root
                        .manifest_version_key(&self.wanted.prefix, previous);
                    outcome.queue(older, self.now);
                }
                outcome.held = Some(HeldCopy {
                    version,
                    manifest: next,
                });
                Ok(())
            }
            Err(ObjectStoreError::PreconditionFailed { .. }) => {
                outcome.held = None;
                Err(format!(
                    "version {version} of the copy manifest is stored already; the next pass \
                     reads it"
                ))
            }
            Err(error) => Err(format!("storing the copy manifest failed: {error}")),
        }
    }

    /// Delete the objects that waited out the grace and that no listed
    /// segment names.
    async fn delete_due(
        &self,
        own: &dyn PeerCopyStore,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let CopyPassOutcome {
            held,
            pending,
            queued,
            ..
        } = outcome;
        let Some(held) = held.as_ref().filter(|_| !pending.is_empty()) else {
            return Ok(());
        };
        let version_key = self
            .copy_root
            .manifest_version_key(&self.wanted.prefix, held.version);
        pending.retain(|pending| {
            let named = pending.key == version_key
                || self
                    .segment_of(&pending.key)
                    .is_some_and(|(start_offset, end_offset)| {
                        lists(&held.manifest, start_offset, end_offset)
                    });
            if named {
                queued.remove(&pending.key);
            }
            !named
        });
        let grace = u64::try_from(self.grace.as_micros()).unwrap_or(u64::MAX);
        let due: Vec<String> = pending
            .iter()
            .filter(|pending| self.now.saturating_sub(pending.since) >= grace)
            .filter(|pending| self.retired(&pending.key))
            .map(|pending| pending.key.clone())
            .collect();
        if due.is_empty() {
            return Ok(());
        }
        let held = held.clone();
        if !self.is_current(own, &held, token).await? {
            outcome.held = None;
            return Err(
                "another writer stored the copy manifest; the next pass reads it".to_owned(),
            );
        }
        own.delete(&due, token)
            .await
            .map_err(|error| format!("deleting copied objects failed: {error}"))?;
        outcome.deleted += due.len();
        let due: HashSet<String> = due.into_iter().collect();
        outcome.unqueue(|key| due.contains(key));
        Ok(())
    }

    /// Whether no primary stores and lists `key` again: it names no segment
    /// of the copy, or the committed peer manifest lists offsets past its
    /// segment and not the segment. Peer manifests never list a segment
    /// again once they left it, and every later primary follows a manifest
    /// at least as new as the committed one.
    fn retired(&self, key: &str) -> bool {
        let Some((start_offset, end_offset)) = self.segment_of(key) else {
            return true;
        };
        self.committed.as_ref().is_some_and(|committed| {
            covers(committed, end_offset.unwrap_or(start_offset))
                && !lists(committed, start_offset, end_offset)
        })
    }

    /// The first offset of the segment whose object of the copy `key`
    /// names, and its last one when the key names it too. `None` for a key
    /// that names no segment of the wanted incarnation.
    fn segment_of(&self, key: &str) -> Option<(u64, Option<u64>)> {
        self.copy_root.parse_long_term_key(key).map_or_else(
            || {
                self.copy_root
                    .parse_segment_key(key)
                    .filter(|parsed| parsed.prefix == self.wanted.prefix)
                    .map(|parsed| (parsed.start_offset, None))
            },
            |parsed| {
                (parsed.prefix == self.wanted.prefix)
                    .then_some((parsed.start_offset, Some(parsed.end_offset)))
            },
        )
    }

    /// The copy manifest that lists `segments`, in offset order and keyed
    /// as `keyed_by_both_offsets` says, of the wanted incarnation. Its trim
    /// point is the committed one, which no listed segment reaches.
    fn listing(
        &self,
        keyed_by_both_offsets: bool,
        segments: Vec<&ManifestSegment>,
    ) -> PartitionManifest {
        let trim_point = self
            .committed
            .as_ref()
            .map_or(self.wanted.trim_point, |committed| committed.trim_point)
            .filter(|trim_point| {
                segments
                    .first()
                    .is_none_or(|first| first.start_offset > *trim_point)
            });
        PartitionManifest {
            prefix: self.wanted.prefix,
            published_at: self.wanted.published_at,
            floor: segments.last().map(|segment| segment.end_offset),
            trim_point,
            segments_keyed_by_both_offsets: keyed_by_both_offsets,
            segments: segments.into_iter().copied().collect(),
        }
    }

    /// Whether the current version of the copy manifest in the store is
    /// `held`. A create that answered with an error may still have stored
    /// its version, so the bytes are compared too.
    async fn is_current(
        &self,
        own: &dyn PeerCopyStore,
        held: &HeldCopy,
        token: &TierScopeToken,
    ) -> Result<bool, String> {
        let versions = self.versions(own, token).await?;
        let Some((version, key)) = versions.last() else {
            return Ok(held.version == 0);
        };
        if *version != held.version {
            return Ok(false);
        }
        let stored = own
            .get(key, token)
            .await
            .map_err(|error| format!("reading the copy manifest back failed: {error}"))?;
        Ok(stored.is_some_and(|bytes| {
            PartitionManifest::decode(&bytes).is_ok_and(|stored| stored == held.manifest)
        }))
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
    fn keys_of(&self, listed: &PartitionManifest) -> HashSet<String> {
        listed
            .segments
            .iter()
            .flat_map(|segment| {
                SegmentObject::ALL.map(|object| self.copy_key(listed, segment, object))
            })
            .collect()
    }
}

const fn bounds(segment: &ManifestSegment) -> (u64, u64) {
    (segment.start_offset, segment.end_offset)
}

/// Whether `manifest` lists the segment from `start_offset` whose keys name
/// `end_offset` too when it is given, keyed that way.
fn lists(manifest: &PartitionManifest, start_offset: u64, end_offset: Option<u64>) -> bool {
    manifest
        .segments
        .binary_search_by_key(&start_offset, |segment| segment.start_offset)
        .ok()
        .and_then(|at| manifest.segments.get(at))
        .is_some_and(|segment| {
            end_offset.map_or(!manifest.segments_keyed_by_both_offsets, |end_offset| {
                manifest.segments_keyed_by_both_offsets && segment.end_offset == end_offset
            })
        })
}

/// Whether `manifest` lists or trimmed offsets up to `offset`.
fn covers(manifest: &PartitionManifest, offset: u64) -> bool {
    manifest.floor.max(manifest.trim_point) >= Some(offset)
}

/// Whether `segment` shares an offset with a segment of `listed`, which is
/// in offset order, and is not that segment.
fn overlaps_any(listed: &[ManifestSegment], segment: &ManifestSegment) -> bool {
    let after = listed.partition_point(|other| other.start_offset <= segment.end_offset);
    listed[..after]
        .iter()
        .rev()
        .take_while(|other| other.end_offset >= segment.start_offset)
        .any(|other| other != segment)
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
