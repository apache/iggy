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
//!    Each version records the writer of the committed peer manifest that
//!    the pass judged it by. Once the committed manifest names another
//!    writer, a listed segment that neither it nor the wanted manifest lists
//!    is superseded and leaves at once, whatever the floor: the rewind after
//!    an origin recovery lowers the floor below segments of the retired
//!    writer, and the successor's floor may never reach them again. Its
//!    objects still wait until it is retired. A writer of 0, that of a
//!    version stored by an older build or of a peer manifest committed under
//!    the older revision, is unknown and supersedes nothing.
//! 4. A wanted segment the copy lacks is copied, its `.index` and then its
//!    `.log`, and only then listed in a new version. The first copied
//!    object of an incarnation follows a version that lists nothing, so the
//!    sweep of removed copies finds the copy by its manifest. A segment that
//!    overlaps one the copy lists waits until that one is retired or
//!    superseded. A merged segment is listed in one version in the place of
//!    the segments that the peer merged into it. Only what the partition
//!    committed displaces them: the merged segment itself, once it is
//!    stored, or the trim of it.
//! 5. An object that waited out the grace, that no listed segment names and
//!    whose segment is retired is deleted, once the current version is read
//!    back as the one this pass holds. Another primary may still be passing,
//!    and may store and list the key of any segment that is not retired, so
//!    only a retired key is deleted, whatever version is current.
//! 6. A pass that is to read the copy manifest, or whose last read of the
//!    removal marker is [`super::REMOVAL_CHECK_INTERVAL`] old, reads the
//!    marker first, and again at that interval for as long as it runs,
//!    whatever its listings and copies wait for. The sweep of removed copies
//!    stores that marker before it deletes anything, so a pass that finds it
//!    stops, holds no copy manifest, and the partition stops reading the
//!    copy. So does a pass that read no marker for
//!    [`super::REMOVAL_CHECK_BOUND`]: the marker stays for longer than that,
//!    so no removal starts and ends between two reads of a pass that goes on.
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
//!
//! A merge of the peer writes the `.log` files of its sources back to back,
//! so the `.log` of a merged segment whose sources the copy lists is joined
//! from their copies inside this cluster's store, after its `.index`, which
//! alone crosses between the regions. The sources are found by their
//! offsets, and their sizes and CRC32Cs must add up to the merged segment's,
//! which the store checks again. Where the store cannot join them, the
//! merged segment is copied from the peer, see [`ComposeFallback`].

use std::cell::{Cell, Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::mem;
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::channel::oneshot;
use futures::future::{self, Either, FutureExt, LocalBoxFuture};
use futures::stream::{self, FuturesUnordered, StreamExt};
use iggy_object_store::{
    ComposeSource, CopiedObject, CopySource, ErrorClass, KeyLayout, LongTermKey,
    MAX_KEYS_PER_REQUEST, ManifestSegment, ManifestWriter, ObjectPrefix, ObjectStoreError,
    PartitionManifest, PutBody, SegmentKey, SegmentObject, TierScope, TierScopeToken,
    compose_unsupported, copies_unsupported,
};
use partitions::{ReadCache, ReadRuntime, RemoteObjects, RemoteSegments, StoreSlot};

/// The most segments one pass tries to copy, all at once, so a long backlog
/// does not hold a pass, and the trims it misses meanwhile, for long.
pub const SEGMENTS_PER_PASS: usize = 8;

/// The bytes of one ranged read of the peer's store while an object is
/// copied. The put takes them as they come, so no more than a few of them
/// are in memory at once.
pub const COPY_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// What this node writes to its own store for the copies of its peers'
/// segments, and how it reads them back.
///
/// [`Self::get`] and [`Self::list`] decide whether a partition may serve its
/// copy, so they never wait for a [`Self::copy`], a [`Self::put`] or a
/// [`Self::create`]. A [`Self::create`] lets it serve what was copied, so it
/// never waits for the copies either.
pub trait PeerCopyStore {
    /// The layout of this cluster's root.
    fn layout(&self) -> &KeyLayout;

    /// The whole object under `key`, `None` when there is none.
    fn get<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>>;

    /// [`Self::get`] of the removal marker under `key`, which waits for no
    /// other request of a copy.
    fn get_marker<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>> {
        self.get(key, token)
    }

    /// Store `body` under `key`, refused unless its bytes hash to `crc32c`
    /// when that is given, if `admits` still says so when the put starts,
    /// which can be long after it queued. Calls `on_stored` as
    /// [`Self::create_then`] does.
    fn put<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        crc32c: Option<u32>,
        admits: &'a PeerAdmits,
        on_stored: Box<dyn FnOnce()>,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>>;

    /// Store `body` under `key` only while no object is there, else
    /// [`ObjectStoreError::PreconditionFailed`].
    fn create<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        self.create_then(key, body, Box::new(|| ()), token)
    }

    /// [`Self::create`] that calls `on_stored` once the store took the
    /// object, before it answers: a caller that stops waiting in between
    /// never sees the answer.
    fn create_then<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        on_stored: Box<dyn FnOnce()>,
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
    /// [`iggy_object_store::ObjectStore::copy_from_admitted`]. Calls
    /// `on_answer` with what the store said, before it answers, so a caller
    /// that stops waiting in between does not lose it.
    #[expect(
        clippy::too_many_arguments,
        reason = "what one copy needs, and a struct of it would live for this call alone"
    )]
    fn copy<'a>(
        &'a self,
        source: &'a CopySource,
        from: &'a str,
        to: &'a str,
        size: u64,
        admits: &'a PeerAdmits,
        on_answer: OnCopyAnswer,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<CopiedObject, ObjectStoreError>>;

    /// Join the objects of this cluster's store under the keys of `sources`
    /// into one under `to`, inside the store, if `admits` still says so when
    /// the join starts, which can be long after it queued. See
    /// [`iggy_object_store::ObjectStore::compose`].
    fn compose<'a>(
        &'a self,
        sources: Vec<ComposeSource>,
        to: &'a str,
        len: u64,
        crc32c: u32,
        admits: &'a PeerAdmits,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        let _: (
            Vec<ComposeSource>,
            &str,
            u64,
            u32,
            &PeerAdmits,
            &TierScopeToken,
        ) = (sources, to, len, crc32c, admits, token);
        future::ready(Err(compose_unsupported())).boxed_local()
    }
}

/// How a pass reads the peer's objects.
pub trait PeerReads {
    /// The size of the peer's object `key`, if the node still serves the
    /// peer when the read starts, which can be long after it queued.
    fn size<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>>;

    /// Reads that hold one read slot of the peer until they drop or the
    /// scope of `token` is cancelled, which fails the reads left, for the
    /// object that one put streams through this node. That put fails when
    /// its body stops coming, so these reads never queue behind another
    /// read, and no more objects stream at once than the peer has slots.
    fn hold<'a>(
        &'a self,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Rc<dyn RemoteObjects>, ObjectStoreError>>;
}

/// Whether the node still runs jobs on the peer's store, `Err` once the
/// peer retired or no check verifies its store. A copy inside this
/// cluster's store reads the peer's bucket without a job of the peer's own
/// tier service, so it asks this before each request it sends.
pub type PeerAdmits = Rc<dyn Fn() -> Result<(), ObjectStoreError>>;

/// Takes what the store answered to a copy inside it.
pub type OnCopyAnswer = Box<dyn FnOnce(Result<&CopiedObject, &ObjectStoreError>)>;

/// Why a pass streams an object through this node rather than copy it
/// inside the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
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
            ObjectStoreError::IndexMismatch { .. } => Some(Self::Refused),
            error if error.class() == ErrorClass::Permanent => Some(Self::Refused),
            ObjectStoreError::NotFound { .. }
            | ObjectStoreError::PreconditionFailed { .. }
            | ObjectStoreError::Throttled(_)
            | ObjectStoreError::Unavailable(_)
            | ObjectStoreError::Transport(_)
            | ObjectStoreError::NotSent(_)
            | ObjectStoreError::ChecksumMismatch { .. }
            | ObjectStoreError::Contended { .. }
            | ObjectStoreError::UploadConflict { .. }
            | ObjectStoreError::BucketNotFound(_)
            | ObjectStoreError::Archived { .. }
            | ObjectStoreError::Malformed(_)
            | ObjectStoreError::InvalidRange { .. }
            | ObjectStoreError::InvalidKey { .. }
            | ObjectStoreError::InvalidRequest(_)
            | ObjectStoreError::ReadOnly { .. }
            | ObjectStoreError::Body(_)
            | _ => None,
        }
    }
}

/// Why a pass copied a merged segment from the peer's store, although the
/// copy lists segments that the merge made it of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ComposeFallback {
    /// The copy lacks a source: it lists only some of them, or the store
    /// lost one.
    Sources,
    /// The sources do not add up to the size and the CRC32C of the merged
    /// segment, or the joined object did not.
    Check,
    /// The store cannot join these sources, such as a directory, an S3 part
    /// below its least size, or more sources than one request takes.
    Unsupported,
}

impl ComposeFallback {
    /// The value of the `reason` label of the metrics.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Sources => "sources",
            Self::Check => "check",
            Self::Unsupported => "unsupported",
        }
    }

    /// The fallback that a failed compose calls for, `None` for a failure
    /// that a retry can end.
    #[must_use]
    pub const fn of(error: &ObjectStoreError) -> Option<Self> {
        if matches!(error, ObjectStoreError::NotFound { .. }) {
            return Some(Self::Sources);
        }
        if matches!(error, ObjectStoreError::ChecksumMismatch { .. }) {
            return Some(Self::Check);
        }
        match error.class() {
            ErrorClass::Transient => None,
            ErrorClass::NotFound | ErrorClass::PreconditionFailed | ErrorClass::Permanent => {
                Some(Self::Unsupported)
            }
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

impl ServerSide {
    /// What `self` admits, unless the probe holds a refusal when the copy
    /// sends its first request, which goes to `refused` then. A copy that the
    /// store took before goes on.
    fn admits_unless_refused(
        &self,
        clock: &PassClock,
        refused: &Rc<Cell<Option<CopyFallback>>>,
    ) -> PeerAdmits {
        let (side, clock, refused) = (self.clone(), clock.clone(), Rc::clone(refused));
        let sent = Cell::new(false);
        Rc::new(move || {
            if !sent.get()
                && let Some(fallback) = side.probe.refusal(clock.now())
            {
                refused.set(Some(fallback));
                return Err(copies_unsupported());
            }
            (side.admits)()?;
            sent.set(true);
            Ok(())
        })
    }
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
/// runs out. A probe that ends without an answer wakes only the next copy,
/// which probes in its place.
///
/// Only the CRC32C of a `.log` settles the probe. An `.index` that is
/// copied alone needs none, so it waits only until one object was copied.
#[derive(Debug, Default)]
pub struct CopyProbe {
    state: Cell<ProbeState>,
    /// The store copied an object since it last refused one.
    copied_one: Cell<bool>,
    waiting: RefCell<VecDeque<oneshot::Sender<()>>>,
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

/// A copy that waits for the probe. Woken to probe and dropped before it
/// asks again, as with a cancelled pass, it hands the wake to the next.
struct ProbeWait<'a> {
    probe: &'a CopyProbe,
    woken: oneshot::Receiver<()>,
}

impl CopyProbe {
    /// The refusal in force at `now`.
    #[must_use]
    pub const fn refusal(&self, now: u64) -> Option<CopyFallback> {
        match self.state.get() {
            ProbeState::Refused { until, fallback } if now < until => Some(fallback),
            ProbeState::Untried
            | ProbeState::Probing
            | ProbeState::Copies
            | ProbeState::Refused { .. } => None,
        }
    }

    /// Record at `now` that the store refused a copy, until `retry` passed,
    /// unless a refusal is in force already. Returns whether it was recorded.
    pub fn refuse(&self, fallback: CopyFallback, now: u64, retry: Duration) -> bool {
        if self.refusal(now).is_some() {
            return false;
        }
        self.state.set(ProbeState::Refused {
            until: now.saturating_add(micros(retry)),
            fallback,
        });
        self.copied_one.set(false);
        self.wake_all();
        true
    }

    /// Wait until the store is known to copy `objects`, to refuse, or until
    /// no other copy probes it.
    pub(super) async fn ask(&self, now: u64, objects: FromPeer) -> ProbeAnswer<'_> {
        loop {
            if objects == FromPeer::Index && self.copied_one.get() {
                return ProbeAnswer::Copy(None);
            }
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
                    let (sender, woken) = oneshot::channel();
                    self.waiting.borrow_mut().push_back(sender);
                    let mut wait = ProbeWait { probe: self, woken };
                    // A dropped sender wakes as well as a sent one.
                    let _: Option<()> = (&mut wait.woken).await.ok();
                }
            }
        }
    }

    fn copies(&self) {
        if self.state.get() == ProbeState::Probing {
            self.state.set(ProbeState::Copies);
        }
        self.wake_all();
    }

    /// Record that the store copied an object that needs no CRC32C.
    fn copied_unchecked(&self) {
        let refused = matches!(self.state.get(), ProbeState::Refused { .. });
        if !refused && !self.copied_one.replace(true) {
            self.wake_all();
        }
    }

    fn wake_all(&self) {
        for sender in self.waiting.take() {
            // A copy that stopped waiting dropped its receiver.
            let _: Option<()> = sender.send(()).ok();
        }
    }

    /// Wake the first copy that still waits.
    fn wake_one(&self) {
        loop {
            let Some(sender) = self.waiting.borrow_mut().pop_front() else {
                return;
            };
            if sender.send(()).is_ok() {
                return;
            }
        }
    }
}

impl Drop for ProbeClaim<'_> {
    fn drop(&mut self) {
        if self.probe.state.get() == ProbeState::Probing {
            self.probe.state.set(ProbeState::Untried);
            self.probe.wake_one();
        }
    }
}

impl Drop for ProbeWait<'_> {
    fn drop(&mut self) {
        let unused_wake = matches!(self.woken.try_recv(), Ok(Some(())));
        if unused_wake && self.probe.state.get() == ProbeState::Untried {
            self.probe.wake_one();
        }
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
    /// The peer manifest the shadow partition committed, which alone
    /// retires and supersedes segments.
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
    /// When a pass last found no removal marker of the copy that `held`
    /// describes, in microseconds since the Unix epoch.
    pub removal_checked_at: Option<u64>,
    /// What the shard follows of the pass while it runs.
    pub progress: Rc<PassProgress>,
    /// When the pass starts, in microseconds since the Unix epoch.
    pub now: u64,
    /// The clock and the timer of the pass.
    pub runtime: Rc<dyn ReadRuntime>,
    /// How long an object no listed segment names waits before it is
    /// deleted: polls planned before it left the copy may still read it.
    pub grace: Duration,
    pub segments_per_pass: usize,
    pub server_side: ServerSideCopy,
}

/// What a pass tells its shard before it ends, so what the partition serves
/// never waits for the slowest copy of the pass.
#[derive(Default)]
pub struct PassProgress {
    checked: Cell<Option<u64>>,
    stored: RefCell<Option<PartitionManifest>>,
    /// Queue a frame that has the shard read [`Self::stored`], and return
    /// whether the inbox took it.
    on_stored: Option<Box<dyn Fn() -> bool>>,
    /// Such a frame waits in the inbox.
    told: Cell<bool>,
    /// The result of the pass waits in the inbox.
    end_queued: Cell<bool>,
    /// Here and not in the copies, which a pass that stops early drops.
    counts: RefCell<CopyCounts>,
}

/// What the copies of a pass did so far.
#[derive(Default)]
struct CopyCounts {
    /// The segments they stored that a stored version lists.
    segments: usize,
    /// The bytes of the objects they stored.
    bytes: u64,
    server_side_objects: usize,
    server_side_bytes: u64,
    /// The objects they streamed, by why they were.
    streamed: BTreeMap<CopyFallback, usize>,
    /// The refusals that were new, by their reason.
    refused: BTreeMap<CopyFallback, usize>,
    /// The merged segments whose `.log` the store joined, and their bytes.
    composed_segments: usize,
    composed_bytes: u64,
    compose_fallbacks: Vec<ComposeFallback>,
}

impl PassProgress {
    /// A progress that calls `on_stored` after a change of [`Self::stored`],
    /// unless an earlier call returned `true` and [`Self::take_notice`] did
    /// not follow it yet.
    #[must_use]
    pub fn new(on_stored: impl Fn() -> bool + 'static) -> Self {
        Self {
            on_stored: Some(Box::new(on_stored)),
            ..Self::default()
        }
    }

    /// When the pass last found no removal marker, in microseconds since the
    /// Unix epoch.
    #[must_use]
    pub const fn checked(&self) -> Option<u64> {
        self.checked.get()
    }

    /// The newest version of the copy manifest that the pass read or stored.
    #[must_use]
    pub fn stored(&self) -> Ref<'_, Option<PartitionManifest>> {
        self.stored.borrow()
    }

    /// The shard took the frame and reads [`Self::stored`] next, so a change
    /// after that needs another frame.
    pub fn take_notice(&self) {
        self.told.set(false);
    }

    /// The inbox took the result of the pass, which has the shard read
    /// [`Self::stored`] too.
    pub fn note_end_queued(&self) {
        self.end_queued.set(true);
    }

    /// Whether the result of the pass waits in the inbox, behind every frame
    /// of [`Self::stored`].
    #[must_use]
    pub const fn end_queued(&self) -> bool {
        self.end_queued.get()
    }

    pub(super) fn note_stored(&self, manifest: &PartitionManifest) {
        *self.stored.borrow_mut() = Some(manifest.clone());
        if let Some(on_stored) = &self.on_stored
            && !self.told.get()
        {
            self.told.set(on_stored());
        }
    }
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
    /// The pass found the removal marker of the copy and stopped.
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
    /// The objects streamed through this node, by why they were.
    pub streamed: BTreeMap<CopyFallback, usize>,
    /// The refusals of a copy inside the store that this pass met first, by
    /// their reason. Each holds for the passes of the peer for a while.
    pub refused: BTreeMap<CopyFallback, usize>,
    /// The merged segments whose `.log` the store joined from the copy, and
    /// their bytes, which `copied_bytes` leaves out.
    pub composed_segments: usize,
    pub composed_bytes: u64,
    /// One for each merged segment of listed ones that the pass copied from
    /// the peer's store instead.
    pub compose_fallbacks: Vec<ComposeFallback>,
    /// The keys of `pending` without the ones the pass deleted, which leave
    /// `pending` as it ends.
    queued: HashSet<String>,
}

impl CopyPassOutcome {
    /// Take what the copies of the pass did.
    fn count(&mut self, counts: CopyCounts) {
        self.copied_segments = counts.segments;
        self.copied_bytes = counts.bytes;
        self.server_side_objects = counts.server_side_objects;
        self.server_side_bytes = counts.server_side_bytes;
        self.streamed = counts.streamed;
        self.refused = counts.refused;
        self.composed_segments = counts.composed_segments;
        self.composed_bytes = counts.composed_bytes;
        self.compose_fallbacks = counts.compose_fallbacks;
    }

    /// Queue `key` for deletion at `now`, once.
    fn queue(&mut self, key: String, now: u64) {
        if self.queued.insert(key.clone()) {
            self.pending.push(PendingDelete { key, since: now });
        }
    }

    /// The pass stopped early: hold nothing of the copy.
    fn stop(&mut self, stopped: &Stopped) {
        self.held = None;
        match stopped {
            Stopped::Removal => {
                self.removing = true;
                self.removal_checked_at = None;
                self.unqueue(|_| true);
            }
            Stopped::Unchecked => {
                self.error = Some(
                    "no read of the removal marker of the copy succeeded in time; the next pass \
                     reads the copy again"
                        .to_owned(),
                );
            }
            Stopped::Cancelled => {
                self.error = Some("the pass was cancelled".to_owned());
            }
        }
    }

    /// Stop waiting to delete the keys that `drop` picks.
    fn unqueue(&mut self, drop: impl Fn(&str) -> bool) {
        let queued = &mut self.queued;
        self.pending.retain(|pending| {
            let dropped = drop(&pending.key);
            if dropped {
                let _: bool = queued.remove(&pending.key);
            }
            !dropped
        });
    }
}

/// The scopes of the jobs of one pass, which the pass shares with the shard.
/// A job that waits for a slot starts without the pass being polled, so
/// whoever ends the pass cancels its jobs here.
#[derive(Default)]
pub struct PassScopes {
    /// The jobs on this cluster's store.
    jobs: TierScope,
    /// The copies and the reads of the peer's store, which a pass that goes
    /// on can stop.
    halt: Halt,
}

impl PassScopes {
    /// End the pass: none of its jobs starts or goes on.
    pub fn cancel(&self) {
        self.jobs.cancel();
        self.halt.set();
    }

    /// The scope of the jobs on this cluster's store, cancelled only once
    /// the pass ends.
    pub(super) fn token(&self) -> TierScopeToken {
        self.jobs.token()
    }
}

/// Cancels the jobs of a pass that ended, or whose future dropped.
struct CancelOnDrop<'a>(&'a PassScopes);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Why a pass stopped before it did all it could.
enum Stopped {
    /// The removal marker of the copy is stored.
    Removal,
    /// No read of the marker succeeded for [`super::REMOVAL_CHECK_BOUND`], so
    /// a removal may have started and ended since.
    Unchecked,
    /// The shard cancelled the pass.
    Cancelled,
}

/// The time of a pass, in microseconds since the Unix epoch: the one it
/// started with, plus what the monotonic clock counted since.
#[derive(Clone)]
struct PassClock {
    runtime: Rc<dyn ReadRuntime>,
    started: Instant,
    started_at: u64,
}

impl PassClock {
    fn now(&self) -> u64 {
        let passed = self.runtime.now().saturating_duration_since(self.started);
        self.started_at.saturating_add(micros(passed))
    }

    async fn sleep_until(&self, at: u64) {
        let left = at.saturating_sub(self.now());
        // A timer that is due already may still let other work run first.
        if left > 0 {
            self.runtime.sleep(Duration::from_micros(left)).await;
        }
    }
}

/// The output of `work`, with the outputs of `copies` that come before it
/// added to `ended`.
async fn while_copying<W: Future + Unpin, C: Future>(
    mut work: W,
    copies: &mut FuturesUnordered<C>,
    ended: &mut Vec<C::Output>,
) -> W::Output {
    while !copies.is_empty() {
        match future::select(work, copies.next()).await {
            Either::Left((output, _)) => return output,
            Either::Right((next, waits)) => {
                ended.extend(next);
                work = waits;
            }
        }
    }
    work.await
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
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
        peer: Option<Rc<dyn PeerReads>>,
        scopes: &PassScopes,
    ) -> CopyPassOutcome {
        let _cancels_at_end = CancelOnDrop(scopes);
        let token = &scopes.token();
        let mut outcome = CopyPassOutcome {
            queued: self
                .pending
                .iter()
                .map(|pending| pending.key.clone())
                .collect(),
            pending: self.pending.clone(),
            held: self.held.clone(),
            removal_checked_at: self.removal_checked_at,
            ..CopyPassOutcome::default()
        };
        let clock = PassClock {
            runtime: Rc::clone(&self.runtime),
            started: self.runtime.now(),
            started_at: self.now,
        };
        // Before the load, so a copy that is being removed costs one read a
        // pass rather than a listing of all its objects.
        if (self.held.is_none() || self.removal_check_due())
            && !self.check_removal(own, &clock, &mut outcome, token).await
        {
            return outcome;
        }
        let stopped = {
            let watch = pin!(self.watch_removal(own, &clock, token));
            let changes = pin!(self.change_copy(own, peer, &mut outcome, &clock, scopes));
            match token
                .run_until_cancelled(future::select(watch, changes))
                .await
            {
                Ok(Either::Left((stopped, _))) => Some(stopped),
                Ok(Either::Right(((), _))) => None,
                Err(_) => Some(Stopped::Cancelled),
            }
        };
        outcome.count(self.progress.counts.take());
        // Once, however many batches of deletes ended.
        let queued = &outcome.queued;
        outcome
            .pending
            .retain(|pending| queued.contains(&pending.key));
        // The pass may have unlisted them long after it started.
        let queued_here = |pending: &&mut PendingDelete| pending.since >= self.now;
        for pending in outcome.pending.iter_mut().filter(queued_here) {
            pending.since = clock.now();
        }
        outcome.removal_checked_at = self.progress.checked().or(self.removal_checked_at);
        if let Some(stopped) = stopped {
            outcome.stop(&stopped);
        }
        outcome
    }

    /// Load the copy unless `outcome` holds it, and bring it toward what is
    /// wanted.
    async fn change_copy(
        &self,
        own: &dyn PeerCopyStore,
        peer: Option<Rc<dyn PeerReads>>,
        outcome: &mut CopyPassOutcome,
        clock: &PassClock,
        scopes: &PassScopes,
    ) {
        let token = &scopes.token();
        let vanished = if outcome.held.is_some() {
            Vec::new()
        } else {
            let (held, gone) = match self.load(own, outcome, token).await {
                Ok(loaded) => loaded,
                Err(error) => {
                    outcome.error = Some(error);
                    return;
                }
            };
            // A removal may have deleted what the load read. The watch ends
            // the pass then, but its timer may fire only after this.
            if clock.now() >= self.checked_until() {
                return future::pending().await;
            }
            // The copy as loaded, unless `unlist` stores the version to serve.
            if gone.is_empty() {
                self.progress.note_stored(&held.manifest);
            }
            outcome.held = Some(held);
            gone
        };
        if let Err(error) = self.unlist(own, &vanished, outcome, token).await {
            // The held manifest may still list the vanished segments, so the
            // next pass reads the copy again rather than serve them.
            outcome.held = None;
            outcome.error = Some(error);
            return;
        }
        if let Err(error) = self.drop_unwanted(own, outcome, token).await {
            outcome.error = Some(error);
            return;
        }
        if let Some(peer) = peer
            && let Err(error) = self.copy_missing(own, &*peer, outcome, clock, scopes).await
        {
            outcome.error = Some(error);
        }
        if let Err(error) = self.delete_due(own, outcome, token).await {
            let _: &mut String = outcome.error.get_or_insert(error);
        }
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
                manifest: self.nothing_listed(),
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
                self.nothing_listed()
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
        clock: &PassClock,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> bool {
        let asked_at = clock.now();
        // What an earlier pass held is as old as the last check of it.
        let holds_since = self.held.as_ref().and(self.removal_checked_at);
        let deadline = holds_since
            .unwrap_or(asked_at)
            .saturating_add(micros(super::REMOVAL_CHECK_BOUND));
        match self.read_marker(own, clock, deadline, token).await {
            Ok(Ok(())) => {
                outcome.removal_checked_at = Some(asked_at);
                self.progress.checked.set(Some(asked_at));
                true
            }
            Ok(Err(error)) => {
                outcome.error = Some(format!(
                    "reading the removal marker of the copy failed: {error}"
                ));
                false
            }
            Err(stopped) => {
                outcome.stop(&stopped);
                false
            }
        }
    }

    /// Read the removal marker, until `deadline` at most. `Ok(Ok(()))` when
    /// it is not there.
    async fn read_marker(
        &self,
        own: &dyn PeerCopyStore,
        clock: &PassClock,
        deadline: u64,
        token: &TierScopeToken,
    ) -> Result<Result<(), ObjectStoreError>, Stopped> {
        let read = pin!(self.holds_marker(own, token));
        let lapses = pin!(clock.sleep_until(deadline));
        match future::select(read, lapses).await {
            Either::Left((Ok(true), _)) => Err(Stopped::Removal),
            Either::Left((read, _)) if clock.now() < deadline => Ok(read.map(|_absent| ())),
            Either::Left(_) | Either::Right(_) => Err(Stopped::Unchecked),
        }
    }

    async fn holds_marker(
        &self,
        own: &dyn PeerCopyStore,
        token: &TierScopeToken,
    ) -> Result<bool, ObjectStoreError> {
        let marker = self.copy_root.removal_marker_key(&self.wanted.prefix);
        own.get_marker(&marker, token)
            .await
            .map(|object| object.is_some())
    }

    /// Read the removal marker every [`super::REMOVAL_CHECK_INTERVAL`],
    /// until the pass must stop. A read without an answer holds the pass no
    /// longer than [`super::REMOVAL_CHECK_BOUND`] after the last one.
    async fn watch_removal(
        &self,
        own: &dyn PeerCopyStore,
        clock: &PassClock,
        token: &TierScopeToken,
    ) -> Stopped {
        let mut asked_at = self.last_checked();
        loop {
            let deadline = self.checked_until();
            let due = asked_at.saturating_add(micros(super::REMOVAL_CHECK_INTERVAL));
            clock.sleep_until(due.min(deadline)).await;
            asked_at = clock.now();
            match self.read_marker(own, clock, deadline, token).await {
                Ok(Ok(())) => self.progress.checked.set(Some(asked_at)),
                Ok(Err(error)) => {
                    tracing::debug!(%error, "reading the removal marker of a copy failed");
                }
                Err(stopped) => return stopped,
            }
        }
    }

    /// When a pass last found no removal marker of the copy that this one
    /// holds or reads.
    fn last_checked(&self) -> u64 {
        self.progress
            .checked()
            .or(self.removal_checked_at)
            .unwrap_or(self.now)
    }

    /// Until when the pass may go on from its last check of the marker.
    fn checked_until(&self) -> u64 {
        self.last_checked()
            .saturating_add(micros(super::REMOVAL_CHECK_BOUND))
    }

    fn removal_check_due(&self) -> bool {
        self.removal_checked_at.is_none_or(|checked_at| {
            self.now.saturating_sub(checked_at) >= micros(super::REMOVAL_CHECK_INTERVAL)
        })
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
        // Before the pass changes the copy, so a key that leaves it then
        // waits out the grace from that moment.
        outcome.unqueue(|key| self.names(held, key));
        // Another primary may have listed the others since they were queued.
        for pending in &mut outcome.pending {
            pending.since = self.now;
        }
        let named = self.keys_of(&held.manifest);
        for key in listed.iter().filter(|key| !named.contains(*key)) {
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
        // The pass has not judged the copy by the committed manifest yet, so
        // the version keeps the writer it read, and the drop that follows
        // still finds what a change of writers supersedes.
        let next = self.listing(held.segments_keyed_by_both_offsets, held.writer, kept);
        self.store_manifest(own, next, outcome, token).await?;
        for key in leftovers {
            outcome.queue(key, self.now);
        }
        Ok(())
    }

    /// Store a copy manifest without the retired and the superseded
    /// segments, but for the sources of a committed merge, and queue their
    /// objects. A segment is superseded once the committed manifest names
    /// another writer than the held version records, and neither it nor the
    /// wanted manifest lists the segment. The wanted manifest may list a
    /// segment of the successor that an earlier pass copied before the
    /// committed manifest did.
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
        let superseded = other_writer(&held.writer, &committed.writer);
        let unlisted: Vec<&ManifestSegment> =
            if held.segments_keyed_by_both_offsets == committed.segments_keyed_by_both_offsets {
                lacking(&held.segments, &committed.segments).collect()
            } else {
                held.segments.iter().collect()
            };
        let dropped: Vec<ManifestSegment> = unlisted
            .into_iter()
            .filter(|segment| {
                covers(committed, segment.end_offset) || (superseded && !self.wants(held, segment))
            })
            .filter(|segment| merged_into(committed, held, segment).is_none())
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
        let next = self.listing(
            held.segments_keyed_by_both_offsets,
            self.recorded_writer(held.writer, &held.segments),
            kept,
        );
        self.store_manifest(own, next, outcome, token).await?;
        for key in dropped_keys {
            outcome.queue(key, self.now);
        }
        Ok(())
    }

    /// Copy the wanted segments the copy lacks, all at once, started oldest
    /// first and those that failed before last. Each is listed once its
    /// objects are stored, in one version with the copies that ended while
    /// the version before was stored. A segment whose copy fails leaves the
    /// others to go on. Once a version cannot be stored, no copy sends
    /// another request or reads more of the peer, and the pass waits for the
    /// writes in flight, which count as store writes of the node until they
    /// end.
    async fn copy_missing(
        &self,
        own: &dyn PeerCopyStore,
        peer: &dyn PeerReads,
        outcome: &mut CopyPassOutcome,
        clock: &PassClock,
        scopes: &PassScopes,
    ) -> Result<(), String> {
        let token = &scopes.token();
        let halt = &scopes.halt;
        let Some(held) = outcome.held.as_ref() else {
            return Ok(());
        };
        let first_version = held.version == 0;
        let held_writer = self.recorded_writer(held.manifest.writer, &held.manifest.segments);
        let attempts = self.attempts(&held.manifest);
        if attempts.is_empty() {
            return Ok(());
        }
        if first_version {
            let empty = self.listing(
                self.wanted.segments_keyed_by_both_offsets,
                held_writer,
                Vec::new(),
            );
            self.store_manifest(own, empty, outcome, token).await?;
        }
        let reach = Reach {
            own,
            peer,
            halt,
            token,
            clock,
        };
        let mut copies: FuturesUnordered<_> = attempts
            .iter()
            .map(|attempt| async move {
                let mut sent = false;
                let result = self.copy_attempt(reach, attempt, &mut sent).await;
                (&attempt.segment, sent, result)
            })
            .collect();
        let mut first_error = None;
        // Set once a version could not be stored. The copies in flight still
        // end, and their keys wait in the queue as that version's do.
        let mut stopped = None;
        let mut ended = Vec::new();
        loop {
            if ended.is_empty() {
                let Some(first) = copies.next().await else {
                    break;
                };
                ended.push(first);
            }
            while let Some(Some(next)) = copies.next().now_or_never() {
                ended.push(next);
            }
            let mut stored = Vec::new();
            for (segment, sent, result) in mem::take(&mut ended) {
                match result {
                    Ok(()) => stored.push(segment),
                    Err(error) => {
                        if sent {
                            self.queue_objects(segment, outcome);
                        }
                        // A copy that the stop cut short did not fail.
                        if stopped.is_none() {
                            outcome.failed.push(bounds(segment));
                            let _: &mut String = first_error.get_or_insert(error);
                        }
                    }
                }
            }
            if stored.is_empty() {
                continue;
            }
            if stopped.is_none() {
                // The copies go on meanwhile: one that only a poll moves
                // holds its slots until then.
                let listed = pin!(self.list_copied(own, &stored, outcome, token));
                if let Err(error) = while_copying(listed, &mut copies, &mut ended).await {
                    stopped = Some(error);
                    halt.set();
                }
            }
            if stopped.is_some() {
                // A write that failed may have stored the version, or another
                // primary's may name these keys, so they wait in the queue,
                // which drops them once a held version names them.
                for segment in stored {
                    self.queue_objects(segment, outcome);
                }
            }
        }
        stopped.or(first_error).map_or(Ok(()), Err)
    }

    /// The wanted segments that the pass tries to copy, none of which `held`
    /// lists: the oldest first, and those that failed before last.
    fn attempts(&self, held: &PartitionManifest) -> Vec<Attempt> {
        if !held.segments.is_empty()
            && held.segments_keyed_by_both_offsets != self.wanted.segments_keyed_by_both_offsets
        {
            return Vec::new();
        }
        let missing = || {
            lacking(&self.wanted.segments, &held.segments).filter(|segment| {
                !overlaps_any(&held.segments, segment) || self.replaces_retired(held, segment)
            })
        };
        let mut retried: Vec<(u64, &ManifestSegment)> = missing()
            .filter_map(|segment| {
                self.failing
                    .get(&bounds(segment))
                    .map(|failed_at| (*failed_at, segment))
            })
            .collect();
        retried.sort_by_key(|(failed_at, segment)| (*failed_at, bounds(segment)));
        missing()
            .filter(|segment| !self.failing.contains_key(&bounds(segment)))
            .chain(retried.into_iter().map(|(_, segment)| segment))
            .take(self.segments_per_pass)
            .map(|segment| Attempt {
                segment: *segment,
                merged_from: MergedFrom::of(&held.segments, segment),
            })
            .collect()
    }

    /// Store the version of the copy manifest after the held one, which
    /// lists `copied` too, each in the place of the listed segments it
    /// overlaps, which only the sources of a merged one do. Their objects
    /// are queued.
    async fn list_copied(
        &self,
        own: &dyn PeerCopyStore,
        copied: &[&ManifestSegment],
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        let Some(held) = outcome.held.as_ref() else {
            return Err("the copy manifest is not held".to_owned());
        };
        let (replaced, kept): (Vec<&ManifestSegment>, Vec<&ManifestSegment>) = held
            .manifest
            .segments
            .iter()
            .partition(|listed| copied.iter().any(|segment| shares_offset(listed, segment)));
        let replaced_keys: Vec<String> = replaced
            .iter()
            .flat_map(|segment| {
                SegmentObject::ALL.map(|object| self.copy_key(&held.manifest, segment, object))
            })
            .collect();
        let mut segments: Vec<&ManifestSegment> =
            kept.into_iter().chain(copied.iter().copied()).collect();
        segments.sort_by_key(|listed| listed.start_offset);
        let next = self.listing(
            self.wanted.segments_keyed_by_both_offsets,
            self.recorded_writer(held.manifest.writer, &held.manifest.segments),
            segments,
        );
        self.store_listing(own, next, copied.len(), outcome, token)
            .await?;
        for key in replaced_keys {
            outcome.queue(key, self.now);
        }
        Ok(())
    }

    /// Whether `segment`, which the copy lacks, may be listed in the place
    /// of the segments of `held` that it overlaps: the committed manifest
    /// lists it, and the peer merged them all into it.
    fn replaces_retired(&self, held: &PartitionManifest, segment: &ManifestSegment) -> bool {
        self.committed.as_ref().is_some_and(|committed| {
            overlapping(&held.segments, segment)
                .iter()
                .all(|listed| merged_into(committed, held, listed) == Some(segment))
        })
    }

    /// Whether the wanted manifest lists `segment` of `held` as it is, under
    /// the same keys.
    fn wants(&self, held: &PartitionManifest, segment: &ManifestSegment) -> bool {
        held.segments_keyed_by_both_offsets == self.wanted.segments_keyed_by_both_offsets
            && self
                .wanted
                .segments
                .binary_search_by_key(&segment.start_offset, |listed| listed.start_offset)
                .ok()
                .and_then(|at| self.wanted.segments.get(at))
                .is_some_and(|listed| listed == segment)
    }

    /// Copy the segment of `attempt`, and join its `.log` from the copy
    /// where that lists its sources.
    async fn copy_attempt(
        &self,
        reach: Reach<'_>,
        attempt: &Attempt,
        sent: &mut bool,
    ) -> Result<(), String> {
        let segment = &attempt.segment;
        match &attempt.merged_from {
            MergedFrom::Nothing => {
                self.copy_segment(reach, segment, FromPeer::Both, sent)
                    .await
            }
            MergedFrom::Sources(sources) => self.copy_merged(reach, segment, sources, sent).await,
            MergedFrom::Not(fallback) => {
                tracing::debug!(
                    to = self.copy_key(&self.wanted, segment, SegmentObject::Log),
                    reason = fallback.label(),
                    "a merged segment cannot be joined from the copy; copying it from the peer"
                );
                self.copy_unjoined(reach, segment, FromPeer::Both, *fallback, sent)
                    .await
            }
        }
    }

    /// Copy the `.index` of `segment`, a merged one, from the peer, and join
    /// its `.log` from the copies of `sources` inside this cluster's store.
    /// A join that fails for a reason that no retry changes copies the
    /// `.log` from the peer too. The `.index` comes first, so while the peer
    /// cannot give it, no pass joins the same `.log` again.
    async fn copy_merged(
        &self,
        reach: Reach<'_>,
        segment: &ManifestSegment,
        sources: &[ManifestSegment],
        sent: &mut bool,
    ) -> Result<(), String> {
        let Reach {
            own, halt, token, ..
        } = reach;
        self.copy_segment(reach, segment, FromPeer::Index, sent)
            .await?;
        if halt.is_set() {
            return Err(halted().to_string());
        }
        let joined: Vec<ComposeSource> = sources
            .iter()
            .map(|source| ComposeSource {
                key: self.copy_key(&self.wanted, source, SegmentObject::Log),
                size: source.size,
                crc32c: source.crc32c,
            })
            .collect();
        let to = self.copy_key(&self.wanted, segment, SegmentObject::Log);
        let gate = halt.gate(None);
        let compose = own.compose(
            joined,
            &to,
            segment.size,
            segment.crc32c,
            &gate.admits,
            token,
        );
        if let Err(error) = halt.or_start(&gate, compose).await {
            let fallback = ComposeFallback::of(&error)
                .ok_or_else(|| format!("joining {to} from the copy failed: {error}"))?;
            tracing::debug!(
                %error,
                to,
                reason = fallback.label(),
                "joining a merged segment from the copy failed; copying it from the peer"
            );
            return self
                .copy_unjoined(reach, segment, FromPeer::Log, fallback, sent)
                .await;
        }
        let mut counts = self.progress.counts.borrow_mut();
        counts.composed_segments += 1;
        counts.composed_bytes += segment.size;
        Ok(())
    }

    /// Copy `objects`, the `.log` among them, of `segment`, a merged one
    /// that the store did not join because of `fallback`, from the peer, and
    /// count that once the `.log` is stored.
    async fn copy_unjoined(
        &self,
        reach: Reach<'_>,
        segment: &ManifestSegment,
        objects: FromPeer,
        fallback: ComposeFallback,
        sent: &mut bool,
    ) -> Result<(), String> {
        self.copy_segment(reach, segment, objects, sent).await?;
        let mut counts = self.progress.counts.borrow_mut();
        counts.compose_fallbacks.push(fallback);
        Ok(())
    }

    /// Queue both objects of `segment` in the copy for deletion.
    fn queue_objects(&self, segment: &ManifestSegment, outcome: &mut CopyPassOutcome) {
        for object in SegmentObject::ALL {
            outcome.queue(self.copy_key(&self.wanted, segment, object), self.now);
        }
    }

    /// Copy `objects` of `segment` from the peer, until the pass halts. `sent`
    /// is set once a copy of one of them was sent, so both of its keys may
    /// hold an object.
    async fn copy_segment(
        &self,
        reach: Reach<'_>,
        segment: &ManifestSegment,
        objects: FromPeer,
        sent: &mut bool,
    ) -> Result<(), String> {
        let Reach { peer, halt, .. } = reach;
        let index = if objects == FromPeer::Log {
            None
        } else {
            let index_key = self.peer_key(segment, SegmentObject::Index);
            // Under the halt, so a read that still queues then is not sent.
            let index_size = halt
                .or_wait(peer.size(&index_key, &halt.token()))
                .await
                .map_err(|error| format!("reading the size of {index_key} failed: {error}"))?;
            Some((SegmentObject::Index, index_size, None))
        };
        let log = (objects != FromPeer::Index).then_some((
            SegmentObject::Log,
            segment.size,
            Some(segment.crc32c),
        ));
        // Held from the `.index` to the `.log`: only the CRC32C of a `.log`
        // shows that the store copies as a pass needs it to.
        let mut claim = None;
        for (segment_object, size, crc32c) in index.into_iter().chain(log) {
            if halt.is_set() {
                return Err(halted().to_string());
            }
            let from = self.peer_key(segment, segment_object);
            let to = self.copy_key(&self.wanted, segment, segment_object);
            let copied_key = CopiedKey {
                from: &from,
                to: &to,
                size,
                crc32c,
            };
            // A copy that fails may have stored its object.
            *sent = true;
            self.copy_object(reach, objects, &copied_key, &mut claim)
                .await?;
        }
        Ok(())
    }

    /// Copy one object of `objects`, inside the store while it takes such
    /// copies, and streamed through this node otherwise. `claim` holds the
    /// right to probe that an earlier object of the segment took, and keeps
    /// it until a copy with a CRC32C settles the probe.
    async fn copy_object<'s>(
        &'s self,
        reach: Reach<'_>,
        objects: FromPeer,
        object: &CopiedKey<'_>,
        claim: &mut Option<ProbeClaim<'s>>,
    ) -> Result<(), String> {
        let Reach {
            own,
            peer,
            halt,
            token,
            clock,
        } = reach;
        let failed = |error| format!("copying {} failed: {error}", object.from);
        let fallback = match &self.server_side {
            ServerSideCopy::Skip(fallback) => *fallback,
            ServerSideCopy::Try(side) => {
                let answer = if claim.is_some() {
                    ProbeAnswer::Copy(None)
                } else {
                    halt.or_wait(side.probe.ask(clock.now(), objects).map(Ok))
                        .await
                        .map_err(failed)?
                };
                match answer {
                    ProbeAnswer::Stream(fallback) => fallback,
                    ProbeAnswer::Copy(claimed) => {
                        if claimed.is_some() {
                            *claim = claimed;
                        }
                        match self.copy_inside(reach, side, object).await? {
                            None => {
                                if object.crc32c.is_some() {
                                    *claim = None;
                                }
                                return Ok(());
                            }
                            Some(fallback) => {
                                *claim = None;
                                fallback
                            }
                        }
                    }
                }
            }
        };
        // Inside the wait, so a halted pass asks for no slot. Under the halt,
        // so the put of a halted pass ends at its next read.
        let held = async { peer.hold(&halt.token()).await };
        let reads = halt.or_wait(held).await.map_err(failed)?;
        // Weak, so a put that never starts does not keep the read slot.
        let body = streamed(Rc::downgrade(&reads), object.from.to_owned(), object.size);
        let gate = halt.gate(None);
        let on_stored = {
            let (progress, size) = (Rc::clone(&self.progress), object.size);
            Box::new(move || {
                let mut counts = progress.counts.borrow_mut();
                counts.bytes += size;
                *counts.streamed.entry(fallback).or_default() += 1;
            })
        };
        let put = own.put(
            object.to,
            body,
            object.crc32c,
            &gate.admits,
            on_stored,
            token,
        );
        halt.or_start(&gate, put).await.map_err(failed)
    }

    /// Copy one object inside the store. `Ok(None)` once it is stored and
    /// checked, and the fallback when the store refused the copy for good, or
    /// refused another one for good while this one queued.
    async fn copy_inside(
        &self,
        reach: Reach<'_>,
        side: &ServerSide,
        object: &CopiedKey<'_>,
    ) -> Result<Option<CopyFallback>, String> {
        let Reach {
            own,
            halt,
            token,
            clock,
            ..
        } = reach;
        let refused = Rc::new(Cell::new(None));
        let admits = side.admits_unless_refused(clock, &refused);
        let gate = halt.gate(Some(&admits));
        let copy = own.copy(
            &side.source,
            object.from,
            object.to,
            object.size,
            &gate.admits,
            self.notes_copy(side, object, clock, &refused),
            token,
        );
        let copied = halt.or_start(&gate, copy).await;
        if refused.get().is_some() {
            return Ok(refused.get());
        }
        match copy_verdict(copied.as_ref(), object.crc32c) {
            Some(Ok(())) => Ok(None),
            // After a copy without a CRC32C, the streamed put that follows
            // replaces it.
            Some(Err(fallback)) => Ok(Some(fallback)),
            // A copy that differs is not deleted here: the delete could run
            // after another primary listed the key. The key waits for
            // `delete_due` instead.
            None => Err(match copied {
                Ok(copied) => format!(
                    "the copy of {} inside the store hashes to CRC32C {:#010x?}, not {:#010x?}",
                    object.from, copied.crc32c, object.crc32c
                ),
                Err(error) => {
                    format!("copying {} inside the store failed: {error}", object.from)
                }
            }),
        }
    }

    /// Counts the copy of `object` inside the store, or its refusal, and
    /// tells the probe of `side`, as the store answers. A copy that the gate
    /// refused, as `refused` says, asked the store nothing.
    fn notes_copy(
        &self,
        side: &ServerSide,
        object: &CopiedKey<'_>,
        clock: &PassClock,
        refused: &Rc<Cell<Option<CopyFallback>>>,
    ) -> OnCopyAnswer {
        let (progress, probe) = (Rc::clone(&self.progress), Rc::clone(&side.probe));
        let (clock, refused) = (clock.clone(), Rc::clone(refused));
        let (bytes, crc32c) = (object.size, object.crc32c);
        Box::new(move |copied| {
            if refused.get().is_some() {
                return;
            }
            match copy_verdict(copied, crc32c) {
                Some(Ok(())) => {
                    if crc32c.is_some() {
                        probe.copies();
                    } else {
                        probe.copied_unchecked();
                    }
                    let mut counts = progress.counts.borrow_mut();
                    counts.bytes += bytes;
                    counts.server_side_objects += 1;
                    counts.server_side_bytes += bytes;
                }
                Some(Err(fallback)) => {
                    let is_new = probe.refuse(fallback, clock.now(), super::SERVER_SIDE_COPY_RETRY);
                    if is_new {
                        let mut counts = progress.counts.borrow_mut();
                        *counts.refused.entry(fallback).or_default() += 1;
                    }
                }
                None => {}
            }
        })
    }

    /// [`Self::store_listing`] of a version that lists no new segment.
    async fn store_manifest(
        &self,
        own: &dyn PeerCopyStore,
        next: PartitionManifest,
        outcome: &mut CopyPassOutcome,
        token: &TierScopeToken,
    ) -> Result<(), String> {
        self.store_listing(own, next, 0, outcome, token).await
    }

    /// Store `next`, which lists `copied` new segments, as the version after
    /// the held one. A version that is taken ends the pass and leaves the
    /// outcome without a held manifest.
    async fn store_listing(
        &self,
        own: &dyn PeerCopyStore,
        next: PartitionManifest,
        copied: usize,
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
        let on_stored = {
            let (progress, listed) = (Rc::clone(&self.progress), next.clone());
            Box::new(move || {
                progress.counts.borrow_mut().segments += copied;
                progress.note_stored(&listed);
            })
        };
        match own
            .create_then(&key, PutBody::from_bytes(next.encode()), on_stored, token)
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
        pending.retain(|pending| {
            let named = self.names(held, &pending.key);
            if named {
                let _: bool = queued.remove(&pending.key);
            }
            !named
        });
        let grace = micros(self.grace);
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
        // A request at a time, so a pass that stops between two of them
        // counts the deletes of the ones that ended.
        for batch in due.chunks(MAX_KEYS_PER_REQUEST) {
            own.delete(batch, token)
                .await
                .map_err(|error| format!("deleting copied objects failed: {error}"))?;
            outcome.deleted += batch.len();
            for key in batch {
                let _: bool = outcome.queued.remove(key);
            }
        }
        Ok(())
    }

    /// Whether `key` is that of the version of `held`, or of an object of a
    /// segment that it lists.
    fn names(&self, held: &HeldCopy, key: &str) -> bool {
        self.segment_of(key).map_or_else(
            || {
                self.copy_root.parse_manifest_version_key(key)
                    == Some((self.wanted.prefix, held.version))
            },
            |(start_offset, end_offset)| lists(&held.manifest, start_offset, end_offset),
        )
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
    /// as `keyed_by_both_offsets` says, of the wanted incarnation, judged by
    /// the committed manifest of `writer`. Its trim point is the committed
    /// one, which no listed segment reaches.
    fn listing(
        &self,
        keyed_by_both_offsets: bool,
        writer: ManifestWriter,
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
            // The peer's writer, not the primary that stores the version:
            // each version is a key of its own, created only where none is,
            // so no writer of a copy manifest needs the fence of a writer.
            writer,
            floor: segments.last().map(|segment| segment.end_offset),
            trim_point,
            segments_keyed_by_both_offsets: keyed_by_both_offsets,
            may_hold_unpublished_whole_batches: false,
            segments: segments.into_iter().copied().collect(),
        }
    }

    /// The copy manifest that lists nothing, as a pass holds it before the
    /// first version is stored.
    fn nothing_listed(&self) -> PartitionManifest {
        self.listing(
            self.wanted.segments_keyed_by_both_offsets,
            self.recorded_writer(ManifestWriter::default(), &[]),
            Vec::new(),
        )
    }

    /// The writer that a version stored after [`Self::drop_unwanted`]
    /// records, where `held` and `held_segments` are the writer and the
    /// segments of the version it follows: the writer of the committed
    /// manifest, by which the pass judged what the copy lists. The version
    /// keeps `held` while the committed manifest names no writer or the
    /// wanted one names another, so a later pass still drops what a change of
    /// writers supersedes. The wanted manifest may then be one that a
    /// successor proposes, or one of the retired writer that the primary read
    /// before the rewind committed.
    ///
    /// Before any manifest commits, a copy that lists nothing yet records the
    /// writer of the wanted manifest, whose segments it is about to list. A
    /// writer of 0 would supersede nothing, so once a rewind to a successor
    /// commits, a retired segment of that first copy would hold back the
    /// shorter segments of the successor at its offsets.
    fn recorded_writer(
        &self,
        held: ManifestWriter,
        held_segments: &[ManifestSegment],
    ) -> ManifestWriter {
        let committed = match self.committed.as_ref() {
            Some(committed) => committed.writer.cluster_uid,
            None if held_segments.is_empty() => self.wanted.writer.cluster_uid,
            None => 0,
        };
        let wanted = self.wanted.writer.cluster_uid;
        if committed == 0 || committed != wanted {
            return held;
        }
        // A copy fences nothing, so only the writer's cluster counts.
        ManifestWriter {
            cluster_uid: committed,
            ..ManifestWriter::default()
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
        let stored_bytes = own
            .get(key, token)
            .await
            .map_err(|error| format!("reading the copy manifest back failed: {error}"))?;
        Ok(stored_bytes.is_some_and(|bytes| {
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

/// Stops the copies of a pass once it is set: none of them sends another
/// request, the ones that wait for a slot give up, and the reads of the peer
/// end, also those of a put that runs.
#[derive(Default)]
struct Halt(TierScope);

/// What a job of a copy asks before each request, so one that still queues
/// when its pass halts sends none.
struct JobGate {
    admits: PeerAdmits,
    started: Rc<Cell<bool>>,
}

impl Halt {
    fn set(&self) {
        self.0.cancel();
    }

    fn is_set(&self) -> bool {
        self.0.is_cancelled()
    }

    /// The scope of jobs that the halt cancels.
    fn token(&self) -> TierScopeToken {
        self.0.token()
    }

    /// A gate that also asks `admits`.
    fn gate(&self, admits: Option<&PeerAdmits>) -> JobGate {
        let halt = self.token();
        let admits = admits.map(Rc::clone);
        let started = Rc::new(Cell::new(false));
        let starts = Rc::clone(&started);
        JobGate {
            admits: Rc::new(move || {
                if halt.is_cancelled() {
                    return Err(halted());
                }
                admits.as_ref().map_or(Ok(()), |admits| admits())?;
                starts.set(true);
                Ok(())
            }),
            started,
        }
    }

    /// The output of `wait`, which writes nothing, unless the pass halts
    /// first.
    async fn or_wait<T>(
        &self,
        wait: impl Future<Output = Result<T, ObjectStoreError>>,
    ) -> Result<T, ObjectStoreError> {
        self.token()
            .run_until_cancelled(wait)
            .await
            .unwrap_or_else(|_| Err(halted()))
    }

    /// The output of `job`, which asks `gate`, unless the pass halts before
    /// the job starts.
    async fn or_start<T>(
        &self,
        gate: &JobGate,
        job: LocalBoxFuture<'_, Result<T, ObjectStoreError>>,
    ) -> Result<T, ObjectStoreError> {
        match future::select(self.token().cancelled(), job).await {
            Either::Left(((), job)) if gate.started.get() => job.await,
            Either::Left(_) => Err(halted()),
            Either::Right((output, _)) => output,
        }
    }
}

/// What a copy inside the store came to, whose CRC32C must be `expected` when
/// that is given: stored, refused for good with the fallback, or `None` for a
/// failure that a retry can end.
fn copy_verdict(
    copied: Result<&CopiedObject, &ObjectStoreError>,
    expected: Option<u32>,
) -> Option<Result<(), CopyFallback>> {
    match (copied, expected) {
        (Err(error), _) => CopyFallback::of(error).map(Err),
        (Ok(_), None) => Some(Ok(())),
        (Ok(CopiedObject { crc32c: None }), Some(_)) => Some(Err(CopyFallback::NoChecksum)),
        (Ok(CopiedObject { crc32c }), expected) => (*crc32c == expected).then_some(Ok(())),
    }
}

fn halted() -> ObjectStoreError {
    ObjectStoreError::Unavailable("the pass stopped".to_owned())
}

/// The objects of one segment that a pass copies from the peer, the
/// `.index` first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FromPeer {
    Both,
    Index,
    Log,
}

/// The stores that the copies of one pass write and read, and what stops
/// them.
#[derive(Clone, Copy)]
struct Reach<'a> {
    own: &'a dyn PeerCopyStore,
    peer: &'a dyn PeerReads,
    halt: &'a Halt,
    token: &'a TierScopeToken,
    clock: &'a PassClock,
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

/// Whether `held` and `committed` name two different writers. A writer of 0
/// is unknown.
const fn other_writer(held: &ManifestWriter, committed: &ManifestWriter) -> bool {
    held.cluster_uid != 0 && committed.cluster_uid != 0 && held.cluster_uid != committed.cluster_uid
}

/// A wanted segment that a pass copies.
struct Attempt {
    segment: ManifestSegment,
    merged_from: MergedFrom,
}

/// What the copy lists of the segments that a merged segment covers.
enum MergedFrom {
    /// No listed segment lies within its offsets.
    Nothing,
    /// The listed segments that it is made of.
    Sources(Vec<ManifestSegment>),
    /// Listed segments lie within its offsets, but it is not made of them
    /// alone.
    Not(ComposeFallback),
}

impl MergedFrom {
    /// What `held`, in offset order, lists of `merged`: its sources are two or
    /// more segments that follow each other offset by offset from its first
    /// offset to its last, whose sizes add up to its own, since a merge writes
    /// the `.log` of its sources back to back. The store that joins them
    /// checks their CRC32Cs.
    fn of(held: &[ManifestSegment], merged: &ManifestSegment) -> Self {
        let from = held.partition_point(|listed| listed.start_offset < merged.start_offset);
        let within = held[from..]
            .iter()
            .take_while(|listed| listed.end_offset <= merged.end_offset)
            .count();
        let inside = &held[from..from + within];
        let (Some(first_source), Some(last_source)) = (inside.first(), inside.last()) else {
            return Self::Nothing;
        };
        let follow = inside
            .windows(2)
            .all(|pair| pair[0].end_offset.checked_add(1) == Some(pair[1].start_offset));
        if inside.len() < 2
            || first_source.start_offset != merged.start_offset
            || last_source.end_offset != merged.end_offset
            || !follow
        {
            return Self::Not(ComposeFallback::Sources);
        }
        let joined = inside
            .iter()
            .try_fold(0_u64, |size, source| size.checked_add(source.size));
        if joined != Some(merged.size) {
            return Self::Not(ComposeFallback::Check);
        }
        Self::Sources(inside.to_vec())
    }
}

/// The segment of `committed` that the peer merged `segment` into, one that
/// `held` lists.
fn merged_into<'a>(
    committed: &'a PartitionManifest,
    held: &PartitionManifest,
    segment: &ManifestSegment,
) -> Option<&'a ManifestSegment> {
    // Keyed by the first offset alone, a merged segment and its first source
    // share their keys.
    if !held.segments_keyed_by_both_offsets || !committed.segments_keyed_by_both_offsets {
        return None;
    }
    let after = committed
        .segments
        .partition_point(|listed| listed.start_offset <= segment.start_offset);
    committed.segments[..after].last().filter(|merged| {
        merged.end_offset >= segment.end_offset && bounds(merged) != bounds(segment)
    })
}

/// The segments of `listed`, in offset order, that share an offset with
/// `segment`.
fn overlapping<'a>(
    listed: &'a [ManifestSegment],
    segment: &ManifestSegment,
) -> &'a [ManifestSegment] {
    let from = listed.partition_point(|other| other.end_offset < segment.start_offset);
    let to = listed.partition_point(|other| other.start_offset <= segment.end_offset);
    &listed[from..to.max(from)]
}

/// Whether two different segments share an offset.
fn shares_offset(left: &ManifestSegment, right: &ManifestSegment) -> bool {
    left != right
        && left.start_offset.max(right.start_offset) <= left.end_offset.min(right.end_offset)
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
/// fails the body, so the put stores nothing, and so does a body whose
/// `peer` dropped.
fn streamed(peer: Weak<dyn RemoteObjects>, key: String, size: u64) -> PutBody {
    let chunks = stream::unfold((0_u64, None::<String>), move |(position, etag)| {
        let peer = peer.upgrade();
        let key = key.clone();
        async move {
            if position >= size {
                return None;
            }
            let Some(peer) = peer else {
                return Some((Err(io::Error::other(halted().to_string())), (size, etag)));
            };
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
