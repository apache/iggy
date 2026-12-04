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
//! 3. A listed segment that the wanted manifest no longer lists leaves the
//!    copy manifest first. Its objects wait to be deleted.
//! 4. A wanted segment the copy lacks is copied, its `.index` and then its
//!    `.log`, and only then listed in a new version. The first copied
//!    object of an incarnation follows a version that lists nothing, so the
//!    sweep of removed copies finds the copy by its manifest.
//! 5. An object that waited out the grace and no listed segment names is
//!    deleted, once the current version is read back as the one this pass
//!    holds.
//! 6. A pass that read the copy manifest, or whose last read of the removal
//!    marker is [`super::REMOVAL_CHECK_INTERVAL`] old, reads it before any
//!    write. The sweep of removed copies stores that marker before it
//!    deletes anything, so a pass that finds it writes nothing, holds no
//!    copy manifest, and the partition stops reading the copy.
//!
//! An object is copied inside the store first (S3 `CopyObject`, GCS
//! `objects.rewrite`), so its bytes never pass through this node. That
//! works only within one provider, and only when this cluster's
//! credentials may read the peer's bucket. When the store refuses it for a
//! reason that no retry changes, the object is read from the peer's store
//! and written to this one, and the refusal holds at once for every pass of
//! the peer on the shard, see [`CopyProbe`]. A `.log` copied inside the
//! store must report the CRC32C of the peer's manifest, as a streamed one
//! must hash to it. A copy inside the store reads the peer's bucket outside
//! the peer's own tier service, so it asks before each request whether the
//! node still serves the peer, see [`PeerAdmits`].

#![allow(
    clippy::future_not_send,
    reason = "a pass runs on the shard that started it and never crosses threads"
)]

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use futures::channel::oneshot;
use futures::future::{self, FutureExt, LocalBoxFuture};
use futures::stream;
use iggy_object_store::{
    CopiedObject, CopySource, ErrorClass, KeyLayout, LongTermKey, ManifestSegment, ObjectPrefix,
    ObjectStoreError, PartitionManifest, PutBody, SegmentKey, SegmentObject, TierScopeToken,
    copies_unsupported,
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

    /// Copy the `size` bytes under `from` in the bucket of `source` to `to`,
    /// inside the store, asking `admits` before each request, a queued one
    /// and a retry included. See
    /// [`iggy_object_store::ObjectStore::copy_from_admitted`].
    fn copy<'a>(
        &'a self,
        source: &'a CopySource,
        from: &'a str,
        to: &'a str,
        size: u64,
        admits: &'a PeerAdmits,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<CopiedObject, ObjectStoreError>> {
        let _ = (source, from, to, size, admits, token);
        future::ready(Err(copies_unsupported())).boxed_local()
    }
}

/// Whether the node still runs jobs on the peer's store, `Err` once the
/// peer retired or no check verifies its store. A copy inside this
/// cluster's store reads the peer's bucket without a job of the peer's own
/// tier service, so it asks this before each request it sends.
pub type PeerAdmits = Rc<dyn Fn() -> Result<(), ObjectStoreError>>;

/// Why a pass streams an object through this node rather than copy it
/// inside the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CopyFallback {
    /// The two stores cannot copy between them: another provider, an
    /// endpoint that this cluster's does not reach, an object too large for
    /// one copy, or a store that copies nothing, such as a directory.
    Unsupported,
    /// The store refused this cluster's credentials the read of the peer's
    /// bucket.
    Denied,
    /// The store refused the copy for another reason that no retry changes.
    Refused,
    /// The store reported no CRC32C of the copy, so nothing could check it.
    NoChecksum,
}

impl CopyFallback {
    /// The value of the `reason` label of the metrics.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Unsupported => "unsupported",
            Self::Denied => "denied",
            Self::Refused => "refused",
            Self::NoChecksum => "no_checksum",
        }
    }

    /// The fallback that a failed copy inside the store calls for, `None`
    /// for a failure that a retry can end.
    #[must_use]
    pub fn of(error: &ObjectStoreError) -> Option<Self> {
        match error {
            ObjectStoreError::Unsupported(_) => Some(Self::Unsupported),
            ObjectStoreError::Auth(_) => Some(Self::Denied),
            error if error.class() == ErrorClass::Permanent => Some(Self::Refused),
            _ => None,
        }
    }
}

/// How a pass copies the objects of a segment.
#[derive(Debug, Clone)]
pub enum ServerSideCopy {
    /// Inside the store, from the peer's bucket, until the store refuses.
    Try(ServerSide),
    /// Through this node, for this reason.
    Skip(CopyFallback),
}

/// What a pass needs to copy inside the store.
#[derive(Clone)]
pub struct ServerSide {
    pub source: CopySource,
    /// What the passes of the peer on this shard learned of such copies.
    pub probe: Rc<CopyProbe>,
    pub admits: PeerAdmits,
}

impl std::fmt::Debug for ServerSide {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerSide")
            .field("source", &self.source)
            .field("probe", &self.probe)
            .finish_non_exhaustive()
    }
}

/// Whether the store copies a peer's objects inside itself, as the passes
/// of the peer on one shard learn it.
///
/// While nothing is known, one copy probes and the copies of the other
/// passes wait for it, so a store that refuses gets one request, not one
/// per partition. A refusal holds for every pass at once, until its time
/// runs out.
#[derive(Debug, Default)]
pub struct CopyProbe {
    state: Cell<ProbeState>,
    waiting: RefCell<Vec<oneshot::Sender<()>>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum ProbeState {
    #[default]
    Untried,
    Probing,
    Copies,
    /// Until when, in microseconds since the Unix epoch.
    Refused {
        until: u64,
        fallback: CopyFallback,
    },
}

/// What a copy does after asking the probe.
pub(super) enum ProbeAnswer<'a> {
    /// Copy inside the store, as the probe when it holds the claim.
    Copy(Option<ProbeClaim<'a>>),
    /// Stream through this node, for this reason.
    Stream(CopyFallback),
}

/// The right to probe. Dropped before it settles, as by a failure that a
/// retry can end or a cancelled pass, it hands the probe to the next copy.
pub(super) struct ProbeClaim<'a> {
    probe: &'a CopyProbe,
}

impl CopyProbe {
    /// The refusal in force at `now`.
    #[must_use]
    pub const fn refusal(&self, now: u64) -> Option<CopyFallback> {
        match self.state.get() {
            ProbeState::Refused { until, fallback } if now < until => Some(fallback),
            _ => None,
        }
    }

    /// Record at `now` that the store refused a copy, until `retry` passed.
    /// Returns whether the refusal is new, not one in force already.
    pub fn refuse(&self, fallback: CopyFallback, now: u64, retry: Duration) -> bool {
        let new = self.refusal(now).is_none();
        let retry = u64::try_from(retry.as_micros()).unwrap_or(u64::MAX);
        self.state.set(ProbeState::Refused {
            until: now.saturating_add(retry),
            fallback,
        });
        self.wake();
        new
    }

    /// Wait until the store is known to copy, to refuse, or until no other
    /// copy probes it.
    pub(super) async fn ask(&self, now: u64) -> ProbeAnswer<'_> {
        loop {
            match self.state.get() {
                ProbeState::Copies => return ProbeAnswer::Copy(None),
                ProbeState::Refused { until, fallback } if now < until => {
                    return ProbeAnswer::Stream(fallback);
                }
                ProbeState::Untried | ProbeState::Refused { .. } => {
                    self.state.set(ProbeState::Probing);
                    return ProbeAnswer::Copy(Some(ProbeClaim { probe: self }));
                }
                ProbeState::Probing => {
                    let (woken, wait) = oneshot::channel();
                    self.waiting.borrow_mut().push(woken);
                    // A dropped sender wakes as well as a sent one.
                    let _ = wait.await;
                }
            }
        }
    }

    fn copies(&self) {
        if self.state.get() == ProbeState::Probing {
            self.state.set(ProbeState::Copies);
        }
        self.wake();
    }

    fn wake(&self) {
        for woken in self.waiting.take() {
            let _ = woken.send(());
        }
    }
}

impl Drop for ProbeClaim<'_> {
    fn drop(&mut self) {
        if self.probe.state.get() == ProbeState::Probing {
            self.probe.state.set(ProbeState::Untried);
        }
        self.probe.wake();
    }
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
    /// The copy manifest as the last pass stored or read it, `None` before
    /// the first pass on this primary and after another writer stored a
    /// version.
    pub held: Option<HeldCopy>,
    pub pending: Vec<PendingDelete>,
    /// The segments, by first and last offset, whose copy failed before.
    /// The pass tries them after the others.
    pub failing: BTreeSet<(u64, u64)>,
    /// When a pass last found no removal marker of the copy that `held`
    /// describes, in microseconds since the Unix epoch.
    pub removal_checked_at: Option<u64>,
    /// In microseconds since the Unix epoch.
    pub now: u64,
    /// How long an object no listed segment names waits before it is
    /// deleted: polls planned before it left the copy may still read it.
    pub grace: Duration,
    pub segments_per_pass: usize,
    pub server_side: ServerSideCopy,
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
    /// The pass found the removal marker of the copy and wrote nothing.
    pub removing: bool,
    /// When a pass last found no removal marker of the copy that `held`
    /// describes.
    pub removal_checked_at: Option<u64>,
    /// Why the pass stopped early, or the first segment it could not copy.
    /// The next pass starts where it stopped.
    pub error: Option<String>,
    /// The objects that the store copied inside itself, and their bytes.
    pub server_side_objects: usize,
    pub server_side_bytes: u64,
    /// The objects streamed through this node, and why.
    pub streamed_objects: usize,
    pub fallback: Option<CopyFallback>,
    /// A refusal of a copy inside the store that this pass met first, and
    /// that holds for the passes of the peer from then on.
    pub refused: Option<CopyFallback>,
}

impl CopyPassOutcome {
    /// Queue `key` for deletion at `now`, once.
    fn queue(&mut self, key: String, now: u64) {
        if !self.pending.iter().any(|pending| pending.key == key) {
            self.pending.push(PendingDelete { key, since: now });
        }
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
            pending: self.pending.clone(),
            held: self.held.clone(),
            removal_checked_at: self.removal_checked_at,
            ..CopyPassOutcome::default()
        };
        // Before the load too, so a copy that is being removed costs one
        // read a pass rather than a listing of all its objects.
        if self.held.is_none() && !self.check_removal(own, &mut outcome, token).await {
            return outcome;
        }
        let (held, vanished) = match self.held.clone() {
            Some(held) => (held, Vec::new()),
            None => match self.load(own, &mut outcome, token).await {
                Ok(loaded) => loaded,
                Err(error) => {
                    outcome.error = Some(error);
                    return outcome;
                }
            },
        };
        // After the load: a pass that read the version the sweep stored
        // before its deletes finds the marker that the sweep stored first.
        if (self.held.is_none() || self.removal_check_due())
            && !self.check_removal(own, &mut outcome, token).await
        {
            return outcome;
        }
        outcome.held = Some(held);
        if let Err(error) = self.unlist(own, &vanished, &mut outcome, token).await {
            // The held manifest may still list the vanished segments, so the
            // next pass reads the copy again rather than serve them.
            outcome.held = None;
            outcome.error = Some(error);
            return outcome;
        }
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
    /// versions and every object of the copy that it does not name. Returns
    /// it with the segments it lists whose objects are not all stored.
    async fn load(
        &self,
        own: &dyn PeerCopyStore,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(HeldCopy, Vec<ManifestSegment>), String> {
        let versions = self.versions(own, token).await?;
        let Some((version, key)) = versions.last() else {
            let held = HeldCopy {
                version: 0,
                manifest: empty(&self.wanted),
            };
            let vanished = self.queue_unnamed(own, &held, outcome, token).await?;
            return Ok((held, vanished));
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
                empty(&self.wanted)
            }
        };
        for (_, older) in &versions[..versions.len() - 1] {
            outcome.queue(older.clone(), self.now);
        }
        let held = HeldCopy {
            version: *version,
            manifest,
        };
        let vanished = self.queue_unnamed(own, &held, outcome, token).await?;
        Ok((held, vanished))
    }

    /// Read the removal marker of the copy. Returns whether the pass goes
    /// on: the marker is not there. A pass that found it holds nothing.
    async fn check_removal(
        &self,
        own: &dyn PeerCopyStore,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> bool {
        let marker = self.copy_root.removal_marker_key(&self.wanted.prefix);
        match own.get(&marker, token).await {
            Ok(None) => {
                outcome.removal_checked_at = Some(self.now);
                true
            }
            Ok(Some(_)) => {
                outcome.removing = true;
                outcome.held = None;
                outcome.removal_checked_at = None;
                outcome.pending.clear();
                false
            }
            Err(error) => {
                outcome.error = Some(format!(
                    "reading the removal marker of the copy failed: {error}"
                ));
                false
            }
        }
    }

    fn removal_check_due(&self) -> bool {
        let interval = u64::try_from(super::REMOVAL_CHECK_INTERVAL.as_micros()).unwrap_or(u64::MAX);
        self.removal_checked_at
            .is_none_or(|checked_at| self.now.saturating_sub(checked_at) >= interval)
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

    /// Queue every object of the copy that `held` does not name. Returns the
    /// segments that `held` lists whose objects are not all stored: a sweep
    /// of the copy that stopped halfway deleted them.
    async fn queue_unnamed(
        &self,
        own: &dyn PeerCopyStore,
        held: &HeldCopy,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<Vec<ManifestSegment>, String> {
        let listed: BTreeSet<String> = own
            .list(
                &self.copy_root.incarnation_prefix(&self.wanted.prefix),
                token,
            )
            .await
            .map_err(|error| format!("listing the copy failed: {error}"))?
            .into_iter()
            .collect();
        let named = self.keys_of(&held.manifest);
        for key in listed.difference(&named) {
            outcome.queue(key.clone(), self.now);
        }
        Ok(held
            .manifest
            .segments
            .iter()
            .filter(|segment| {
                SegmentObject::ALL.iter().any(|object| {
                    !listed.contains(&self.copy_key(&held.manifest, segment, *object))
                })
            })
            .copied()
            .collect())
    }

    /// Store a copy manifest without `vanished`, segments that it lists and
    /// whose objects are gone, so that the pass copies them again rather
    /// than serve them, and queue what is left of their objects.
    async fn unlist(
        &self,
        own: &dyn PeerCopyStore,
        vanished: &[ManifestSegment],
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        if vanished.is_empty() {
            return Ok(());
        }
        let Some(held) = outcome.held.as_ref() else {
            return Ok(());
        };
        let held = &held.manifest;
        tracing::warn!(
            stream_id = held.prefix.stream_id,
            topic_id = held.prefix.topic_id,
            partition_id = held.prefix.partition_id,
            segments = vanished.len(),
            "the copy manifest lists segments whose objects are gone; the copy takes them again"
        );
        let leftovers: Vec<String> = vanished
            .iter()
            .flat_map(|segment| {
                SegmentObject::ALL.map(|object| self.copy_key(held, segment, object))
            })
            .collect();
        let kept = lacking(&held.segments, vanished).collect();
        let next = listing(held, kept);
        self.store_manifest(own, next, outcome, token).await?;
        for key in leftovers {
            outcome.queue(key, self.now);
        }
        Ok(())
    }

    /// Store a copy manifest without the segments the wanted one no longer
    /// lists, and queue their objects.
    async fn drop_unwanted(
        &self,
        own: &dyn PeerCopyStore,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let Some(held) = outcome.held.as_ref() else {
            return Ok(());
        };
        let held = &held.manifest;
        let dropped: Vec<ManifestSegment> =
            if held.segments_keyed_by_both_offsets == self.wanted.segments_keyed_by_both_offsets {
                lacking(&held.segments, &self.wanted.segments)
                    .copied()
                    .collect()
            } else {
                held.segments.clone()
            };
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
        let next = listing(&self.wanted, kept);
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
            let failed_before =
                |segment: &&ManifestSegment| self.failing.contains(&bounds(segment));
            let missing = || lacking(&self.wanted.segments, &held.manifest.segments);
            let attempts: Vec<ManifestSegment> = missing()
                .filter(|segment| !failed_before(segment))
                .chain(missing().filter(failed_before))
                .take(self.segments_per_pass)
                .copied()
                .collect();
            (attempts, held.version == 0)
        };
        if attempts.is_empty() {
            return Ok(());
        }
        if first_version {
            self.store_manifest(own, empty(&self.wanted), outcome, token)
                .await?;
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
            let next = listing(&self.wanted, segments);
            self.store_manifest(own, next, outcome, token).await?;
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
            let object = CopiedKey {
                from: &from,
                to: &to,
                size,
                crc32c,
            };
            if let Err(error) = self.copy_object(own, peer, &object, outcome, token).await {
                for object in SegmentObject::ALL {
                    outcome.queue(self.copy_key(&self.wanted, segment, object), self.now);
                }
                return Err(error);
            }
            outcome.copied_bytes += size;
        }
        Ok(())
    }

    /// Copy one object, inside the store while it takes such copies, and
    /// streamed through this node otherwise.
    async fn copy_object(
        &self,
        own: &dyn PeerCopyStore,
        peer: &Rc<dyn RemoteObjects>,
        object: &CopiedKey<'_>,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let fallback = match &self.server_side {
            ServerSideCopy::Skip(fallback) => *fallback,
            ServerSideCopy::Try(side) => match side.probe.ask(self.now).await {
                ProbeAnswer::Stream(fallback) => fallback,
                ProbeAnswer::Copy(claim) => {
                    match self.copy_inside(own, side, object, token).await? {
                        None => {
                            side.probe.copies();
                            drop(claim);
                            outcome.server_side_objects += 1;
                            outcome.server_side_bytes += object.size;
                            return Ok(());
                        }
                        Some(fallback) => {
                            if side
                                .probe
                                .refuse(fallback, self.now, super::SERVER_SIDE_COPY_RETRY)
                            {
                                outcome.refused = Some(fallback);
                            }
                            drop(claim);
                            fallback
                        }
                    }
                }
            },
        };
        let body = streamed(Rc::clone(peer), object.from.to_owned(), object.size);
        own.put(object.to, body, object.crc32c, token)
            .await
            .map_err(|error| format!("copying {} failed: {error}", object.from))?;
        outcome.streamed_objects += 1;
        outcome.fallback = Some(fallback);
        Ok(())
    }

    /// Copy one object inside the store. `Ok(None)` once it is stored and
    /// checked, and the fallback when the store refused the copy for good.
    async fn copy_inside(
        &self,
        own: &dyn PeerCopyStore,
        side: &ServerSide,
        object: &CopiedKey<'_>,
        token: &TierScopeToken,
    ) -> Result<Option<CopyFallback>, String> {
        let copied = match own
            .copy(
                &side.source,
                object.from,
                object.to,
                object.size,
                &side.admits,
                token,
            )
            .await
        {
            Ok(copied) => copied,
            Err(error) => {
                return CopyFallback::of(&error).map(Some).ok_or_else(|| {
                    format!("copying {} inside the store failed: {error}", object.from)
                });
            }
        };
        let Some(expected) = object.crc32c else {
            return Ok(None);
        };
        match copied.crc32c {
            Some(stored) if stored == expected => Ok(None),
            // The streamed put that follows replaces the copy.
            None => Ok(Some(CopyFallback::NoChecksum)),
            Some(stored) => {
                // Not listed, so no poll reads it, but nothing may keep it.
                let discarded = own
                    .delete(std::slice::from_ref(&object.to.to_owned()), token)
                    .await;
                Err(format!(
                    "the copy of {} inside the store hashes to CRC32C {stored:#010x}, not \
                     {expected:#010x}{}",
                    object.from,
                    discarded.err().map_or_else(String::new, |error| format!(
                        "; deleting it failed: {error}"
                    ))
                ))
            }
        }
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
        let Some(held) = outcome.held.clone() else {
            return Ok(());
        };
        let mut named = self.keys_of(&held.manifest);
        named.insert(
            self.copy_root
                .manifest_version_key(&self.wanted.prefix, held.version),
        );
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
        if !self.is_current(own, &held, token).await? {
            outcome.held = None;
            return Err(
                "another writer stored the copy manifest; the next pass reads it".to_owned(),
            );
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

/// One object that a pass copies: its key in the peer's store and in the
/// copy, its size, and the CRC32C that the peer's manifest gives it.
struct CopiedKey<'a> {
    from: &'a str,
    to: &'a str,
    size: u64,
    crc32c: Option<u32>,
}

const fn bounds(segment: &ManifestSegment) -> (u64, u64) {
    (segment.start_offset, segment.end_offset)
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
