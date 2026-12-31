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

//! The stores of the geo peers of a node: the other clusters whose buckets
//! it reads.
//!
//! Every shard holds one [`PeerStore`] per peer, each with a tier service of
//! its own over a [`ReadOnlyStore`]. A slow peer therefore never takes the
//! job slots of this cluster's store or of another peer, and no write
//! reaches a peer, whatever job runs on its service. A partition that follows
//! a peer's log reads it through [`PeerObjects`].
//!
//! What the node knows about a peer's identity is one [`SharedPeerStatus`]
//! for the whole node. Shard 0 reads the peer's store identity object at
//! boot and on a timer, and every shard sees the result. A claim counts only
//! when committed metadata expects its cluster of the peer: one that the
//! peer's shadow streams came from, or one that recovery records prove the
//! successor of such a cluster. While the node holds no shadow stream of the
//! peer, the first claim of another cluster counts. A later check that finds
//! another claim latches the peer as changed, and the node reads nothing
//! from it again while it runs.
//!
//! Once committed metadata retires a peer's origin, shard 0 marks its status
//! retired, and runs no job on its store. Only the polls of consumers still
//! read the segments that its shadow partitions committed, until their
//! retention removes them, and only once a check in this process accepted
//! the claim on the root. Shard 0 checks a retired peer until it does, and
//! then no more.
//!
//! A pass that commits what it read of a peer, its manifests or its
//! positions, reads the identity object before and after it, see
//! [`IdentityBracket`]. A pass that finds another claim than the one the
//! node reads commits nothing and asks shard 0 to check the peer at once.
//!
//! A claim that recovery records prove the successor of an expected cluster
//! comes with those records, see [`Succession`]. A shadow partition whose
//! committed log a retired cluster wrote keeps of it only what the records
//! say the successor took as it was. Its primary also follows the records
//! from that cluster itself when it reads a manifest of another writer,
//! since shard 0 holds them only until committed metadata expects the
//! successor.

use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use consensus::PartitionsHandle;
use futures::channel::{mpsc, oneshot};
use futures::future::{self, Either, LocalBoxFuture};
use futures::{FutureExt, StreamExt};
use iggy_object_store::{
    CopySource, IdentityRead, KeyLayout, MAX_IDENTITY_LEN, ObjectMeta, ObjectPrefix, ObjectRange,
    ObjectStoreError, ReadOnlyStore, RecoveryRecord, TierExecutor, TierJobClass, TierJobRequest,
    TierScopeToken,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::{
    DiskIndexFiles, ExecutorObjects, IndexFiles, ReadCache, ReadGate, RemoteObjects,
    RemoteSegments, StoreSlot,
};

use crate::IggyShard;
use crate::peer_copies::PeerReads;
use crate::peer_links::PeerLinks;
use crate::peer_manifest_follows::PeerManifestSource;
use crate::shards_table::ShardsTable;
use crate::tier_service::{TierService, TierServiceConfig};

/// The tier service of one peer on one shard.
pub type PeerService<B> = TierService<ReadOnlyStore, B>;

/// What the identity checks of one peer's store found so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PeerIdentity {
    /// No check read a claim of another cluster yet. The store did not
    /// answer, refused the read, holds no identity object, holds bytes that
    /// no cluster wrote, or names this cluster.
    #[default]
    Unverified,
    /// The root belongs to `cluster_uid`, which the first claim that a check
    /// accepted names, and the last check that got an answer read it again.
    Verified {
        /// The cluster that owns the root.
        cluster_uid: u128,
    },
    /// The root is claimed by `found`, which committed metadata does not
    /// expect of the peer: the peer's shadow streams came from `recorded`,
    /// and no recovery record leads from it to `found`. The node reads
    /// nothing from the peer until a check finds a cluster that it expects.
    Mismatched {
        /// A cluster that committed metadata expects of the peer.
        recorded: u128,
        /// The cluster that the identity object names.
        found: u128,
    },
    /// An earlier check verified `cluster_uid`, but the last check found no
    /// identity object, got a refusal or did not finish proving the claim it
    /// found, or committed metadata no longer expects `cluster_uid`. The node
    /// reads nothing until a check accepts a claim again.
    Unconfirmed {
        /// The cluster that the earlier check verified.
        cluster_uid: u128,
    },
    /// A check found a claim other than `cluster_uid`: another cluster's,
    /// this cluster's own, or, as `None`, bytes that no cluster wrote. The
    /// peer counts as another origin, and the node reads nothing from it
    /// until it restarts.
    Changed {
        /// The cluster that an earlier check verified.
        cluster_uid: u128,
        /// The cluster that the identity object names, `None` for bytes
        /// that no cluster wrote.
        found: Option<u128>,
    },
}

/// What one read of a peer's store identity object found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerRead {
    /// The object names the cluster with this id, which committed metadata
    /// expects of the peer: one its shadow streams came from, or any while
    /// it holds none.
    Found(u128),
    /// The object names `cluster_uid`, which recovery records prove the
    /// successor of `of`, a cluster that committed metadata expects of the
    /// peer.
    Successor {
        /// The expected cluster that the recovery records lead from.
        of: u128,
        /// The cluster that the identity object names.
        cluster_uid: u128,
    },
    /// The object names `found`, which committed metadata does not expect of
    /// the peer, and no recovery record leads to it from `recorded`, one
    /// that it does.
    Unknown {
        /// A cluster that committed metadata expects of the peer.
        recorded: u128,
        /// The cluster that the identity object names.
        found: u128,
    },
    /// The object names `found`, which committed metadata does not expect of
    /// the peer, and the check stopped following the recovery records under
    /// the root before they proved or refuted it: a read of one got no
    /// answer, as `unreachable`, or the check read as many as one check
    /// reads.
    Unproven {
        /// The cluster that the identity object names.
        found: u128,
        /// A read of a recovery record got no answer. `false` when the
        /// check stopped at the most records that one check reads.
        unreachable: bool,
    },
    /// The object names this cluster, so the peer's root is this cluster's
    /// own.
    OwnCluster(u128),
    /// The object holds bytes that no cluster wrote.
    Invalid,
    /// No object is under the identity key.
    Missing,
    /// The store did not answer, or failed in a way that a retry can get
    /// past.
    Unreachable,
    /// The store refused a read of the check, of the identity object or of a
    /// recovery record, in a way that only an operator can fix, such as
    /// rejected credentials or a missing bucket.
    Refused,
}

/// What the node knows about a peer: its identity, whether its store
/// answered the last check, and whether committed metadata retired it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PeerStatus {
    /// What the identity checks of the peer's store found so far.
    pub identity: PeerIdentity,
    /// The last check got no answer. A verified peer stays verified through
    /// an outage, and the node still reads what the store returns.
    pub unreachable: bool,
    /// Committed metadata retired the peer's origin. The node runs no job on
    /// its store. Only a consumer's poll still reads the segments that its
    /// shadow partitions committed, see [`PeerStatus::serves_polls`].
    pub retired: bool,
}

/// How long a node takes nothing of a peer's cluster from the peer's bucket
/// into its shadows once a successor of that cluster asked about its log.
///
/// The successor restarts each partition past what the shadows held when it
/// asked, and the node reads the root as the successor's at its next check
/// after the successor claimed it, a minute later at most.
pub const RECOVERY_PROBE_FENCE: Duration = Duration::from_mins(10);

/// Whether a peer's cluster is fenced from bucket catch-up because a successor
/// asked about its shadows, or permanently retired because its store already
/// holds a [`RecoveryRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryFence {
    Probed(Instant),
    Retired,
}

/// The status of one peer, shared by every shard of the node. Shard 0 sets
/// it after each check, and every shard reads it.
#[derive(Debug, Clone, Default)]
pub struct SharedPeerStatus {
    status: Arc<Mutex<PeerStatus>>,
    /// A shard found another claim on the peer's root than the one the node
    /// reads, and asks shard 0 to check the peer at once. Shard 0 alone
    /// moves the status, so a pass on any shard sees one writer's view.
    check_requested: Arc<AtomicBool>,
    /// The records that proved the claim the node reads the peer as, `None`
    /// while it reads a cluster that committed metadata expects.
    succession: Arc<Mutex<Option<Arc<Succession>>>>,
    /// The clusters of the peer whose successor asked this node where it
    /// holds their logs, with when it asked last or whether a recovery record
    /// already retired them, see [`SharedPeerStatus::note_recovery_probe`].
    recovery_probes: Arc<Mutex<BTreeMap<u128, RecoveryFence>>>,
    /// A shard's poll of a live shadow hit a missing remote object, and asks
    /// shard 0 to list that peer stream's manifests at once without backoff.
    manifest_refresh_streams: Arc<Mutex<std::collections::BTreeSet<u64>>>,
}

/// The recovery records under a peer's root that prove its claim the
/// successor of a cluster that committed metadata expects of the peer.
///
/// Each record retires one cluster that lost every disk and names, per
/// partition, the published end: up to there the successor took the retired
/// cluster's segments as they were. The retired cluster can store more
/// segments after its successor read the store, at offsets where the
/// successor holds other messages, so a shadow keeps a retired cluster's
/// segments only below the published end of each record from the one that
/// retired it to the claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Succession {
    /// The cluster that the records lead to, which claims the root.
    successor: u128,
    /// The records that the check read, by the cluster each one retired.
    records: BTreeMap<u128, RecoveryRecord>,
}

/// What the two reads of a peer's identity object around one pass found.
///
/// The pass commits what it read only when both reads name the cluster that
/// the node reads the peer as, see [`SharedPeerStatus::adopts`]. A root
/// that moves away and back within one pass is not caught.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityBracket {
    /// Both reads named this cluster.
    Held(u128),
    /// The reads named different clusters, or one found no claim or bytes
    /// that no cluster wrote.
    Moved,
    /// A read got no answer, so the pass tells nothing of the root.
    Unread,
}

/// One peer on one shard: its origin name, the layout of its root, its tier
/// service, and what the node knows about its identity.
pub struct PeerStore<B> {
    origin: String,
    layout: KeyLayout,
    service: PeerService<B>,
    status: SharedPeerStatus,
    /// Where the polls of the peer's segments keep the indexes they fetch.
    index_files: Rc<dyn IndexFiles>,
    /// Whether this cluster keeps a copy of the peer's published segments
    /// in its own store.
    keep_copy: bool,
    /// The peer's bucket as a server-side copy of this cluster's store reads
    /// it, `None` for a store that takes none, such as a directory.
    copy_source: Option<CopySource>,
}

/// The peers of one shard, in the order of the configuration.
pub struct PeerStores<B> {
    peers: Vec<PeerStore<B>>,
}

/// The ranged reads of one peer's store, for the polls of the partitions
/// that follow its logs. They run in the demand fetch class of the peer's
/// own tier service.
///
/// Each read asks the node's status of the peer first, as a job that takes
/// [`PeerStore::service`] does. A peer the node does not read gets no
/// request, and the read fails in a way a later poll can get past.
pub struct PeerObjects<B> {
    origin: String,
    reads: ExecutorObjects<PeerService<B>>,
    status: SharedPeerStatus,
    /// The reads of consumers' polls, which go on after the origin retired.
    polls: bool,
}

impl<B> RemoteObjects for PeerObjects<B>
where
    B: MessageBus + Clone + Unpin + 'static,
{
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        if let Some(unread) = unread(&self.origin, &self.status, self.polls) {
            return async move { Err(unread) }.boxed_local();
        }
        self.reads.get_range(key, range)
    }

    /// `wanted` is asked when the job starts, see [`ExecutorObjects`].
    fn get_range_if<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
        wanted: Box<dyn FnOnce() -> bool>,
    ) -> LocalBoxFuture<'a, Result<Option<ObjectRange>, ObjectStoreError>> {
        if let Some(unread) = unread(&self.origin, &self.status, self.polls) {
            return async move { Err(unread) }.boxed_local();
        }
        self.reads.get_range_if(key, range, wanted)
    }

    /// A poll checks the binding of a cold index under the same gate as its GETs.
    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        if let Some(unread) = unread(&self.origin, &self.status, self.polls) {
            return async move { Err(unread) }.boxed_local();
        }
        self.reads.head(key)
    }
}

/// Why the node sends no read to the peer `origin` now, as a poll's when
/// `polls` says so and as a job's otherwise.
fn unread(origin: &str, status: &SharedPeerStatus, polls: bool) -> Option<ObjectStoreError> {
    let status = status.get();
    let served = if polls {
        status.serves_polls()
    } else {
        status.serves_jobs()
    };
    if served {
        return None;
    }
    // A poll of a retired peer waits for the check that accepts the claim on
    // its root.
    Some(ObjectStoreError::Unavailable(if status.retired && !polls {
        format!("geo peer {origin} retired, so this node follows nothing of it")
    } else {
        format!("this node reads nothing from geo peer {origin} until a check verifies its store")
    }))
}

/// The reads of the copies of a peer's segments, in the classes of peer
/// copies of the peer's tier service, gated as a job is.
pub struct PeerCopyObjects<B> {
    origin: String,
    service: PeerService<B>,
    status: SharedPeerStatus,
}

impl<B> PeerReads for PeerCopyObjects<B>
where
    B: MessageBus + Clone + Unpin + 'static,
{
    fn size<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>> {
        let request = TierJobRequest::new(TierJobClass::PeerCopyControl, token.clone());
        let (origin, status) = (self.origin.clone(), self.status.clone());
        let key = key.to_owned();
        let job = self.service.submit(request, move |store| async move {
            let admits = || unread(&origin, &status, false).map_or(Ok(()), Err);
            Ok(store.head_admitted(&key, &admits).await?.size)
        });
        async move {
            job.await
                .unwrap_or_else(|cancelled| Err(ObjectStoreError::Transport(cancelled.to_string())))
        }
        .boxed_local()
    }

    /// A job of the class serves the returned reads one after the other,
    /// until they drop.
    fn hold<'a>(
        &'a self,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Rc<dyn RemoteObjects>, ObjectStoreError>> {
        if let Some(unread) = unread(&self.origin, &self.status, false) {
            return async move { Err(unread) }.boxed_local();
        }
        let (requests, mut asked) = mpsc::unbounded::<HeldRead>();
        let (started, on_start) = oneshot::channel::<()>();
        let (origin, status) = (self.origin.clone(), self.status.clone());
        let job = self.service.submit(
            TierJobRequest::new(TierJobClass::PeerCopy, token.clone()),
            move |store| async move {
                let _: Option<()> = started.send(()).ok();
                // The peer may retire while a range queues or waits for its
                // next attempt.
                let admits = || unread(&origin, &status, false).map_or(Ok(()), Err);
                while let Some(read) = asked.next().await {
                    let HeldRead {
                        key,
                        range,
                        mut answer,
                    } = read;
                    let range = {
                        let range = pin!(store.get_range_admitted(&key, range, &admits));
                        // A stream that stopped dropped its receiver, and
                        // the read and its retries would hold the slot.
                        match future::select(range, answer.cancellation()).await {
                            Either::Left((range, _)) => range,
                            Either::Right(((), _)) => continue,
                        }
                    };
                    let _: Option<()> = answer.send(range).ok();
                }
            },
        );
        let held = HeldReads {
            origin: self.origin.clone(),
            status: self.status.clone(),
            requests,
        };
        async move {
            match future::select(on_start, job).await {
                Either::Left((Ok(()), _)) => Ok(Rc::new(held) as Rc<dyn RemoteObjects>),
                Either::Left((Err(_), _)) | Either::Right(_) => Err(ObjectStoreError::Transport(
                    format!("the read slot of geo peer {} was cancelled", held.origin),
                )),
            }
        }
        .boxed_local()
    }
}

/// Reads of a peer that one job serves on the read slot it holds, see
/// [`PeerReads::hold`]. Ranged reads alone: the body of a put that streams
/// asks for nothing else.
struct HeldReads {
    origin: String,
    status: SharedPeerStatus,
    requests: mpsc::UnboundedSender<HeldRead>,
}

struct HeldRead {
    key: String,
    range: Range<u64>,
    answer: oneshot::Sender<Result<ObjectRange, ObjectStoreError>>,
}

impl RemoteObjects for HeldReads {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        if let Some(unread) = unread(&self.origin, &self.status, false) {
            return async move { Err(unread) }.boxed_local();
        }
        let (answer, answered) = oneshot::channel();
        let asked = self.requests.unbounded_send(HeldRead {
            key: key.to_owned(),
            range,
            answer,
        });
        async move {
            let ended = || {
                ObjectStoreError::Transport(format!(
                    "the read slot of geo peer {} ended",
                    self.origin
                ))
            };
            asked.map_err(|_| ended())?;
            answered.await.unwrap_or_else(|_| Err(ended()))
        }
        .boxed_local()
    }
}

impl PeerIdentity {
    /// The identity after a check that found `read`.
    #[must_use]
    pub const fn after(self, read: PeerRead) -> Self {
        match (self, read) {
            // Only an operator ends a change, an outage changes nothing, and
            // neither does a claim that recovery records did not prove yet.
            (Self::Changed { .. }, _)
            | (_, PeerRead::Unreachable)
            | (Self::Unverified | Self::Mismatched { .. }, PeerRead::Unproven { .. }) => self,
            // A recovery of the cluster that owned the root replaces its
            // claim and keeps every key, also while the node reads the peer.
            (
                Self::Unverified | Self::Mismatched { .. },
                PeerRead::Found(cluster_uid) | PeerRead::Successor { cluster_uid, .. },
            )
            | (
                Self::Verified { .. } | Self::Unconfirmed { .. },
                PeerRead::Successor { cluster_uid, .. },
            ) => Self::Verified { cluster_uid },
            (Self::Unverified | Self::Mismatched { .. }, PeerRead::Unknown { recorded, found }) => {
                Self::Mismatched { recorded, found }
            }
            (
                Self::Unverified | Self::Mismatched { .. },
                PeerRead::OwnCluster(_) | PeerRead::Invalid | PeerRead::Missing | PeerRead::Refused,
            ) => Self::Unverified,
            (
                Self::Verified { cluster_uid } | Self::Unconfirmed { cluster_uid },
                PeerRead::Found(found),
            ) if found == cluster_uid => Self::Verified { cluster_uid },
            // Committed metadata no longer expects the cluster the node
            // reads, such as on a replica that accepted it before it held the
            // peer's shadow streams.
            (
                Self::Verified { cluster_uid } | Self::Unconfirmed { cluster_uid },
                PeerRead::Unknown { recorded, found },
            ) if found == cluster_uid => Self::Mismatched { recorded, found },
            (
                Self::Verified { cluster_uid } | Self::Unconfirmed { cluster_uid },
                PeerRead::Found(found)
                | PeerRead::OwnCluster(found)
                | PeerRead::Unknown { found, .. },
            ) => Self::Changed {
                cluster_uid,
                found: Some(found),
            },
            (
                Self::Verified { cluster_uid } | Self::Unconfirmed { cluster_uid },
                PeerRead::Invalid,
            ) => Self::Changed {
                cluster_uid,
                found: None,
            },
            // A claim that the check could not prove stops the reads until a
            // check proves or refutes it.
            (
                Self::Verified { cluster_uid } | Self::Unconfirmed { cluster_uid },
                PeerRead::Missing | PeerRead::Refused | PeerRead::Unproven { .. },
            ) => Self::Unconfirmed { cluster_uid },
        }
    }

    /// The cluster that owns the peer's root while the node reads it, and
    /// `None` while it reads nothing from the peer.
    #[must_use]
    pub const fn readable(&self) -> Option<u128> {
        match self {
            Self::Verified { cluster_uid } => Some(*cluster_uid),
            Self::Unverified
            | Self::Mismatched { .. }
            | Self::Unconfirmed { .. }
            | Self::Changed { .. } => None,
        }
    }
}

impl PeerStatus {
    /// The status after a check that found `read`.
    #[must_use]
    pub const fn after(self, read: PeerRead) -> Self {
        Self {
            identity: self.identity.after(read),
            unreachable: matches!(
                read,
                PeerRead::Unreachable
                    | PeerRead::Unproven {
                        unreachable: true,
                        ..
                    }
            ),
            retired: self.retired,
        }
    }

    /// Whether the node runs jobs on the peer's store: it verified the
    /// cluster that owns the root, and the origin did not retire.
    #[must_use]
    pub const fn serves_jobs(&self) -> bool {
        !self.retired && self.identity.readable().is_some()
    }

    /// Whether a consumer's poll may read the peer's store: a check in this
    /// process accepted the claim on its root, also of a retired peer.
    #[must_use]
    pub const fn serves_polls(&self) -> bool {
        self.identity.readable().is_some()
    }
}

impl Succession {
    /// The records `records` that lead to `successor`.
    #[must_use]
    pub fn new(successor: u128, records: impl IntoIterator<Item = RecoveryRecord>) -> Self {
        Self {
            successor,
            records: records
                .into_iter()
                .map(|record| (record.retired_cluster_uid, record))
                .collect(),
        }
    }

    /// The cluster that the records lead to.
    #[must_use]
    pub const fn successor(&self) -> u128 {
        self.successor
    }

    /// Whether the records lead from the one that retired `writer` to the
    /// successor, whichever partitions each of them took.
    #[must_use]
    pub fn leads_from(&self, writer: u128) -> bool {
        let mut at = writer;
        // Each record names one successor, so a walk that reads more records
        // than there are came back to one it read.
        for _ in 0..self.records.len() {
            let Some(record) = self.records.get(&at) else {
                return false;
            };
            if record.successor_cluster_uid == self.successor {
                return true;
            }
            at = record.successor_cluster_uid;
        }
        false
    }

    /// Below which offset a shadow partition of the incarnation `prefix`
    /// keeps the segments that the cluster `writer` listed: the lowest
    /// published end of the records from the one that retired `writer` to
    /// the successor. `None` when no record retired `writer`, the records
    /// from it do not lead to the successor, or one of them did not take
    /// the partition.
    #[must_use]
    pub fn keeps_below(&self, writer: u128, prefix: &ObjectPrefix) -> Option<u64> {
        let mut at = writer;
        let mut keeps_below = u64::MAX;
        // Each record names one successor, so a walk that reads more records
        // than there are came back to one it read.
        for _ in 0..self.records.len() {
            let record = self.records.get(&at)?;
            keeps_below = keeps_below.min(record.cutover(prefix)?.published_end);
            if record.successor_cluster_uid == self.successor {
                return Some(keeps_below);
            }
            at = record.successor_cluster_uid;
        }
        None
    }
}

impl IdentityBracket {
    /// The bracket of a pass whose reads of the identity object, before and
    /// after the pass, answered `before` and `after`.
    #[must_use]
    pub const fn of(
        before: &Result<IdentityRead, ObjectStoreError>,
        after: &Result<IdentityRead, ObjectStoreError>,
    ) -> Self {
        match (before, after) {
            (Err(_), _) | (_, Err(_)) => Self::Unread,
            (Ok(IdentityRead::Found(before)), Ok(IdentityRead::Found(after)))
                if before.cluster_uid == after.cluster_uid =>
            {
                Self::Held(before.cluster_uid)
            }
            (Ok(_), Ok(_)) => Self::Moved,
        }
    }
}

/// One read of the identity object under `identity_key` through `objects`,
/// for a pass that reads the peer's store through them.
///
/// # Errors
/// Any error of the read but a missing object.
pub async fn read_identity(
    objects: &dyn RemoteObjects,
    identity_key: &str,
) -> Result<IdentityRead, ObjectStoreError> {
    IdentityRead::of(objects.get_range(identity_key, 0..MAX_IDENTITY_LEN).await)
}

impl SharedPeerStatus {
    /// The status that shard 0 set last.
    #[must_use]
    pub fn get(&self) -> PeerStatus {
        // A status is two plain values that a panic cannot leave half set.
        *self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replace the status. Shard 0 calls it after each check of the peer,
    /// and when committed metadata changes the clusters it expects of the
    /// peer or retires the peer's origin.
    pub fn set(&self, status: PeerStatus) {
        *self.status.lock().unwrap_or_else(PoisonError::into_inner) = status;
    }

    /// Ask shard 0 to check the peer at once.
    pub fn request_check(&self) {
        self.check_requested.store(true, Ordering::Release);
    }

    /// Whether a shard asked for a check since the last call.
    #[must_use]
    pub fn take_check_request(&self) -> bool {
        self.check_requested.swap(false, Ordering::AcqRel)
    }

    /// The records that proved the claim the node reads the peer as, `None`
    /// while it reads a cluster that committed metadata expects.
    #[must_use]
    pub fn succession(&self) -> Option<Arc<Succession>> {
        self.succession
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replace the records of [`Self::succession`]. Shard 0 sets them before
    /// the status that reads the peer as their successor, so no shard
    /// commits a manifest of the successor without them.
    pub fn set_succession(&self, succession: Option<Arc<Succession>>) {
        *self
            .succession
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = succession;
    }

    /// Note that a cluster that recovers `retired` asked this node at `now`
    /// where it holds the linked shadow of a partition of `retired`. The
    /// recovery restarts the partition past what the shadow holds when
    /// asked, so for [`RECOVERY_PROBE_FENCE`] the shadows of `retired` take
    /// nothing more of it from the peer's bucket, see
    /// [`Self::recovery_probed`]. Returns whether the question starts that
    /// stop, which no earlier question holds any more.
    pub fn note_recovery_probe(&self, retired: u128, now: Instant) -> bool {
        let mut probes = self
            .recovery_probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        probes.retain(|_, fence| match fence {
            RecoveryFence::Probed(asked) => {
                now.saturating_duration_since(*asked) < RECOVERY_PROBE_FENCE
            }
            RecoveryFence::Retired => true,
        });
        match probes.get_mut(&retired) {
            Some(RecoveryFence::Retired) => false,
            Some(RecoveryFence::Probed(asked)) => {
                *asked = now;
                false
            }
            None => {
                let _: Option<RecoveryFence> = probes.insert(retired, RecoveryFence::Probed(now));
                true
            }
        }
    }

    /// Whether a successor of `cluster_uid` asked this node about the log of
    /// `cluster_uid` less than [`RECOVERY_PROBE_FENCE`] before `now`, or a
    /// recovery record in the peer's store already retired `cluster_uid`.
    #[must_use]
    pub fn recovery_probed(&self, cluster_uid: u128, now: Instant) -> bool {
        self.recovery_probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&cluster_uid)
            .is_some_and(|fence| match fence {
                RecoveryFence::Probed(asked) => {
                    now.saturating_duration_since(*asked) < RECOVERY_PROBE_FENCE
                }
                RecoveryFence::Retired => true,
            })
    }

    /// Whether `cluster_uid` has an active time-bounded recovery probe whose
    /// store should be checked for a [`RecoveryRecord`]. Returns `false` when
    /// unprobed or already permanently retired.
    #[must_use]
    pub fn needs_recovery_record_check(&self, cluster_uid: u128, now: Instant) -> bool {
        self.recovery_probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&cluster_uid)
            .is_some_and(|fence| match fence {
                RecoveryFence::Probed(asked) => {
                    now.saturating_duration_since(*asked) < RECOVERY_PROBE_FENCE
                }
                RecoveryFence::Retired => false,
            })
    }

    /// Permanently fence bucket catch-up for `cluster_uid` once its peer
    /// store holds a [`RecoveryRecord`] retiring it, even if `StoreIdentity`
    /// has not changed hands yet.
    pub fn mark_recovery_retired(&self, cluster_uid: u128) {
        let _: Option<RecoveryFence> = self
            .recovery_probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(cluster_uid, RecoveryFence::Retired);
    }

    /// Extend an active probe fence for `cluster_uid` when checking its
    /// [`RecoveryRecord`] failed transiently, so an outage cannot lift the
    /// fence while a record may already exist.
    pub fn extend_recovery_probe(&self, cluster_uid: u128, now: Instant) {
        let mut probes = self
            .recovery_probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(RecoveryFence::Probed(asked)) = probes.get_mut(&cluster_uid) {
            *asked = now;
        }
    }

    /// Ask shard 0 to list the manifests of `peer_stream_id` at once without
    /// waiting for backoff or the regular interval.
    pub fn request_manifest_refresh(&self, peer_stream_id: u64) {
        let _: bool = self
            .manifest_refresh_streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(peer_stream_id);
    }

    /// Drain every peer stream ID for which a shard asked for an immediate
    /// manifest listing since the last call.
    #[must_use]
    pub fn take_manifest_refresh_streams(&self) -> std::collections::BTreeSet<u64> {
        std::mem::take(
            &mut *self
                .manifest_refresh_streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Whether a pass may commit what it read between the two reads of
    /// `bracket`: both named the cluster that the node reads the peer as.
    /// A pass that found another claim while the node still reads the peer
    /// asks shard 0 to check it at once, so the polls stop too.
    #[must_use]
    pub fn adopts(&self, bracket: IdentityBracket) -> bool {
        let status = self.get();
        let reads = status.identity.readable().filter(|_| status.serves_jobs());
        match bracket {
            IdentityBracket::Held(cluster_uid) if reads == Some(cluster_uid) => true,
            IdentityBracket::Unread => false,
            IdentityBracket::Held(_) | IdentityBracket::Moved => {
                if reads.is_some() {
                    self.request_check();
                }
                false
            }
        }
    }
}

impl<B> PeerStore<B>
where
    B: MessageBus + Clone + 'static,
{
    /// The peer `origin`, whose objects are under `layout` in `store`. Its
    /// jobs run on a tier service of their own, with the caps and timeouts
    /// of `config`.
    #[must_use]
    pub fn new(
        origin: String,
        layout: KeyLayout,
        store: ReadOnlyStore,
        bus: B,
        config: &TierServiceConfig,
        status: SharedPeerStatus,
    ) -> Self {
        Self {
            origin,
            layout,
            service: TierService::new(store, bus, config),
            status,
            index_files: Rc::new(DiskIndexFiles::default()),
            keep_copy: false,
            copy_source: None,
        }
    }

    /// Copy the peer's segments inside the store, from `source`, where the
    /// store takes it.
    #[must_use]
    pub fn with_copy_source(mut self, source: Option<CopySource>) -> Self {
        self.copy_source = source;
        self
    }

    /// Keep a copy of the peer's published segments in this cluster's own
    /// store when `keep_copy` says so.
    #[must_use]
    pub const fn with_keep_copy(mut self, keep_copy: bool) -> Self {
        self.keep_copy = keep_copy;
        self
    }

    /// Keep the indexes that the polls of the peer's segments fetch in
    /// `index_files`, and not on the local disk.
    #[must_use]
    pub fn with_index_files(mut self, index_files: Rc<dyn IndexFiles>) -> Self {
        self.index_files = index_files;
        self
    }
}

impl<B> PeerStore<B> {
    /// The peer's origin name, as the configuration gives it.
    #[must_use]
    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Where the polls of the peer's segments keep the indexes they fetch.
    #[must_use]
    pub fn index_files(&self) -> Rc<dyn IndexFiles> {
        Rc::clone(&self.index_files)
    }

    /// The layout of the peer's root, under its prefix.
    #[must_use]
    pub const fn layout(&self) -> &KeyLayout {
        &self.layout
    }

    #[must_use]
    pub(crate) fn status(&self) -> PeerStatus {
        self.status.get()
    }

    /// The verified cluster of the peer, see [`PeerIdentity::readable`].
    #[must_use]
    pub fn cluster_uid(&self) -> Option<u128> {
        self.status().identity.readable()
    }

    /// The tier service over the peer's store, while the node reads the peer.
    ///
    /// Take it for each job. A clone kept across jobs keeps reading a peer
    /// whose identity changed, and a job in flight ends on the service that
    /// started it.
    #[must_use]
    pub fn service(&self) -> Option<&PeerService<B>> {
        self.status().serves_jobs().then_some(&self.service)
    }

    /// Whether committed metadata retired the peer's origin.
    #[must_use]
    pub fn retired(&self) -> bool {
        self.status().retired
    }

    /// Whether this cluster keeps a copy of the peer's published segments.
    #[must_use]
    pub const fn keeps_copy(&self) -> bool {
        self.keep_copy
    }

    /// Where a server-side copy reads the peer's objects.
    #[must_use]
    pub const fn copy_source(&self) -> Option<&CopySource> {
        self.copy_source.as_ref()
    }

    /// What the node knows about the peer, shared by every shard.
    #[must_use]
    pub const fn shared_status(&self) -> &SharedPeerStatus {
        &self.status
    }
}

impl<B> PeerStore<B>
where
    B: MessageBus + Clone + Unpin + 'static,
{
    /// Where the partitions that follow this peer's logs read them: the
    /// peer's tier service, under the peer's root. Through `cache`, as the
    /// store in `slot`, when the shard keeps what such reads fetch.
    #[must_use]
    pub fn remote_segments(
        &self,
        cache: Option<&Rc<ReadCache>>,
        slot: StoreSlot,
    ) -> RemoteSegments {
        cache
            .filter(|cache| cache.keeps_fetched())
            .map_or_else(
                || {
                    RemoteSegments::uncached(
                        Rc::new(self.objects(TierJobClass::DemandFetch)),
                        self.layout.clone(),
                        cache.map(Rc::as_ref),
                    )
                },
                |cache| {
                    RemoteSegments::through_cache(
                        Rc::new(self.objects(TierJobClass::DemandFetch)),
                        Rc::new(self.objects(TierJobClass::SpeculativeFetch)),
                        self.layout.clone(),
                        cache,
                        slot,
                        Rc::new(PeerGate {
                            status: self.status.clone(),
                        }),
                    )
                },
            )
            .with_runtime(Rc::new(self.service.bus().clone()))
            .with_index_files(Rc::clone(&self.index_files))
    }

    /// Where the primaries of this peer's shadow partitions read its
    /// manifests: the peer's tier service, in the housekeeping class, so a
    /// read that a poll waits for never queues behind one.
    #[must_use]
    pub fn manifest_objects(&self) -> Rc<dyn RemoteObjects> {
        Rc::new(PeerObjects {
            origin: self.origin.clone(),
            reads: ExecutorObjects::with_class(self.service.clone(), TierJobClass::Housekeeping),
            status: self.status.clone(),
            polls: false,
        })
    }

    /// Where the copies of this peer's segments read them: the peer's tier
    /// service, in the classes of peer copies, so the copies and the manifest
    /// reads never queue behind each other. Gated on each read as a job is.
    #[must_use]
    pub fn copy_objects(&self) -> Rc<dyn PeerReads> {
        Rc::new(PeerCopyObjects {
            origin: self.origin.clone(),
            service: self.service.clone(),
            status: self.status.clone(),
        })
    }

    /// The reads of the polls of this peer's shadow partitions, in `class`
    /// of the peer's tier service: demand fetches for what a poll waits
    /// for, speculative fetches for readahead.
    fn objects(&self, class: TierJobClass) -> PeerObjects<B> {
        PeerObjects {
            origin: self.origin.clone(),
            reads: ExecutorObjects::with_class(self.service.clone(), class),
            status: self.status.clone(),
            polls: true,
        }
    }
}

/// What a shard asks before it serves the polls of a peer's shadow
/// partitions from its cache: what [`PeerObjects`] asks before each read
/// of the peer's store.
struct PeerGate {
    status: SharedPeerStatus,
}

impl ReadGate for PeerGate {
    fn admit(&self) -> Option<u128> {
        self.status.get().identity.readable()
    }
}

impl<B> Default for PeerStores<B> {
    fn default() -> Self {
        Self { peers: Vec::new() }
    }
}

impl<B> PeerStores<B> {
    /// The peers of one shard, `peers` in the order of the configuration.
    #[must_use]
    pub const fn new(peers: Vec<PeerStore<B>>) -> Self {
        Self { peers }
    }

    /// The peer with the origin name `origin`.
    #[must_use]
    pub fn get(&self, origin: &str) -> Option<&PeerStore<B>> {
        self.peers.iter().find(|peer| peer.origin == origin)
    }

    /// Every peer, in the order of the configuration.
    pub fn iter(&self) -> impl Iterator<Item = &PeerStore<B>> {
        self.peers.iter()
    }

    /// How many peers the configuration names.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.peers.len()
    }

    /// Whether the configuration names no peer.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Give this shard the stores of its geo peers, in place of the ones it
    /// had, and hand each partition that follows a peer's log the store of
    /// its peer. A job in flight ends on the service that started it.
    pub fn set_peer_stores(&self, stores: PeerStores<B>)
    where
        B: Clone + Unpin,
    {
        let cache = self.plane.partitions().read_cache();
        self.plane.partitions().set_peer_remote_segments(
            stores
                .iter()
                .zip(1..=u8::MAX)
                .map(|(peer, slot)| {
                    let remote = peer.remote_segments(cache.as_ref(), StoreSlot(slot));
                    (peer.origin().to_owned(), Rc::new(remote))
                })
                .collect(),
        );
        self.set_peer_manifest_objects(
            stores
                .iter()
                .map(|peer| {
                    (
                        peer.origin().to_owned(),
                        PeerManifestSource {
                            objects: peer.manifest_objects(),
                            layout: peer.layout().clone(),
                            status: peer.status.clone(),
                        },
                    )
                })
                .collect(),
        );
        *self.peer_stores.borrow_mut() = Rc::new(stores);
        self.refresh_peer_copy_reads();
    }

    /// The stores of this shard's geo peers, empty on a node without peers.
    #[must_use]
    pub fn peer_stores(&self) -> Rc<PeerStores<B>> {
        Rc::clone(&self.peer_stores.borrow())
    }

    /// Give this shard the links to its geo peers, in place of the ones it
    /// had.
    pub fn set_peer_links(&self, links: PeerLinks) {
        *self.peer_links.borrow_mut() = Rc::new(links);
    }

    /// This shard's links to the geo peers that the cluster dials, empty on
    /// a node without peers.
    #[must_use]
    pub fn peer_links(&self) -> Rc<PeerLinks> {
        Rc::clone(&self.peer_links.borrow())
    }
}

#[cfg(test)]
mod tests {
    #![expect(
        unused_results,
        reason = "tests check the resulting state at each step"
    )]

    use std::cell::{Cell, RefCell};
    use std::time::Duration;

    use futures::FutureExt;
    use futures::channel::oneshot;
    use iggy_object_store::{
        IdentityRead, ListRequest, MemoryStore, ObjectStore, ObjectStoreError, PutBody, PutOptions,
        RecordingStore, StoreCall, StoreIdentity, TierExecutor, TierJobClass, TierJobRequest,
        TierScope,
    };
    use message_bus::IggyMessageBus;

    use super::*;
    use crate::tier_service::test_store::TestStore;
    use crate::tier_service::{ClassLimits, PEER_COPY_CONTROLS};

    const PEER: u128 = 0x0123_4567_89ab_cdef_0011_2233_4455_6677;
    const OTHER: u128 = 7;
    const OWN: u128 = 9;

    type Bus = Rc<IggyMessageBus>;

    /// A claim of `found`, which metadata does not expect: it recorded
    /// [`PEER`].
    const fn unknown(found: u128) -> PeerRead {
        PeerRead::Unknown {
            recorded: PEER,
            found,
        }
    }

    const fn mismatched(found: u128) -> PeerIdentity {
        PeerIdentity::Mismatched {
            recorded: PEER,
            found,
        }
    }

    /// A claim of `cluster_uid`, which recovery records prove the successor
    /// of [`PEER`].
    const fn successor(cluster_uid: u128) -> PeerRead {
        PeerRead::Successor {
            of: PEER,
            cluster_uid,
        }
    }

    /// The cache serves the polls of a peer's shadow partitions only while
    /// a read of its store would go out, and keeps the bytes of each
    /// identity apart.
    #[test]
    fn given_each_status_of_a_peer_when_its_cache_asks_should_admit_what_its_reads_admit() {
        let gate = PeerGate {
            status: SharedPeerStatus::default(),
        };
        let set = |status: PeerStatus| gate.status.set(status);
        let retired = |identity| PeerStatus {
            identity,
            unreachable: false,
            retired: true,
        };

        assert_eq!(gate.admit(), None, "not verified yet");
        set(PeerStatus::default().after(PeerRead::Found(PEER)));
        assert_eq!(gate.admit(), Some(PEER));
        set(gate.status.get().after(PeerRead::Unreachable));
        assert_eq!(gate.admit(), Some(PEER), "an outage changes nothing");
        set(gate.status.get().after(PeerRead::Found(OTHER)));
        assert_eq!(gate.admit(), None, "another cluster owns the root now");
        set(PeerStatus::default().after(unknown(OTHER)));
        assert_eq!(
            gate.admit(),
            None,
            "a cluster the shadows do not know claims the root"
        );
        set(retired(PeerIdentity::Unverified));
        assert_eq!(
            gate.admit(),
            None,
            "a retired peer whose claim this process did not accept"
        );
        set(retired(PeerIdentity::Verified { cluster_uid: PEER }));
        assert_eq!(
            gate.admit(),
            Some(PEER),
            "a retired peer serves its history"
        );
    }

    #[test]
    fn given_each_read_when_moving_the_identity_should_learn_once_and_latch_a_change() {
        let unverified = PeerIdentity::Unverified;
        let verified = PeerIdentity::Verified { cluster_uid: PEER };
        let unconfirmed = PeerIdentity::Unconfirmed { cluster_uid: PEER };
        let changed = |found| PeerIdentity::Changed {
            cluster_uid: PEER,
            found,
        };
        // (row, identity before, read, identity after)
        for (row, before, read, after) in [
            ("first claim", unverified, PeerRead::Found(PEER), verified),
            (
                "own claim is never learned",
                unverified,
                PeerRead::OwnCluster(OWN),
                unverified,
            ),
            ("no claim yet", unverified, PeerRead::Missing, unverified),
            ("garbage first", unverified, PeerRead::Invalid, unverified),
            ("refused first", unverified, PeerRead::Refused, unverified),
            (
                "outage first",
                unverified,
                PeerRead::Unreachable,
                unverified,
            ),
            ("same claim", verified, PeerRead::Found(PEER), verified),
            ("outage keeps", verified, PeerRead::Unreachable, verified),
            ("claim gone", verified, PeerRead::Missing, unconfirmed),
            ("refused later", verified, PeerRead::Refused, unconfirmed),
            ("claim back", unconfirmed, PeerRead::Found(PEER), verified),
            ("still gone", unconfirmed, PeerRead::Missing, unconfirmed),
            (
                "outage while gone",
                unconfirmed,
                PeerRead::Unreachable,
                unconfirmed,
            ),
            (
                "another cluster",
                verified,
                PeerRead::Found(OTHER),
                changed(Some(OTHER)),
            ),
            (
                "another cluster while gone",
                unconfirmed,
                PeerRead::Found(OTHER),
                changed(Some(OTHER)),
            ),
            (
                "this cluster",
                verified,
                PeerRead::OwnCluster(OWN),
                changed(Some(OWN)),
            ),
            ("garbage later", verified, PeerRead::Invalid, changed(None)),
            (
                "a change holds",
                changed(Some(OTHER)),
                PeerRead::Found(PEER),
                changed(Some(OTHER)),
            ),
            (
                "a change holds through an outage",
                changed(None),
                PeerRead::Unreachable,
                changed(None),
            ),
        ] {
            assert_eq!(before.after(read), after, "{row}");
        }
    }

    /// Rows of claims that a check judged against what committed metadata
    /// recorded of the peer: a successor that recovery records prove, and a
    /// cluster it does not know.
    #[test]
    fn given_each_judged_claim_when_moving_the_identity_should_follow_a_successor_and_refuse_an_unknown_cluster()
     {
        let unverified = PeerIdentity::Unverified;
        let verified = PeerIdentity::Verified { cluster_uid: PEER };
        let unconfirmed = PeerIdentity::Unconfirmed { cluster_uid: PEER };
        let changed = |found| PeerIdentity::Changed {
            cluster_uid: PEER,
            found,
        };
        // (row, identity before, read, identity after)
        for (row, before, read, after) in [
            (
                "first claim of a successor",
                unverified,
                successor(OTHER),
                PeerIdentity::Verified { cluster_uid: OTHER },
            ),
            (
                "first claim of an unknown cluster",
                unverified,
                unknown(OTHER),
                mismatched(OTHER),
            ),
            (
                "an unknown cluster again",
                mismatched(OTHER),
                unknown(OWN),
                mismatched(OWN),
            ),
            (
                "a mismatch through an outage",
                mismatched(OTHER),
                PeerRead::Unreachable,
                mismatched(OTHER),
            ),
            (
                "a mismatch ends with a claim that metadata expects",
                mismatched(OTHER),
                PeerRead::Found(OTHER),
                PeerIdentity::Verified { cluster_uid: OTHER },
            ),
            (
                "a mismatch ends with a proven successor",
                mismatched(OTHER),
                successor(OTHER),
                PeerIdentity::Verified { cluster_uid: OTHER },
            ),
            (
                "a mismatched claim gone",
                mismatched(OTHER),
                PeerRead::Missing,
                unverified,
            ),
            (
                "a recovery replaced the claim",
                verified,
                successor(OTHER),
                PeerIdentity::Verified { cluster_uid: OTHER },
            ),
            (
                "a recovery replaced a claim that was gone",
                unconfirmed,
                successor(OTHER),
                PeerIdentity::Verified { cluster_uid: OTHER },
            ),
            (
                "metadata no longer expects the cluster read",
                verified,
                PeerRead::Unknown {
                    recorded: OTHER,
                    found: PEER,
                },
                PeerIdentity::Mismatched {
                    recorded: OTHER,
                    found: PEER,
                },
            ),
            (
                "an unknown cluster replaced the claim",
                verified,
                unknown(OTHER),
                changed(Some(OTHER)),
            ),
            (
                "a change holds through a successor",
                changed(Some(OTHER)),
                successor(OTHER),
                changed(Some(OTHER)),
            ),
        ] {
            assert_eq!(before.after(read), after, "{row}");
        }
    }

    /// A claim of another cluster that a check could not prove stops the
    /// reads of a verified peer, and only a check that proves or refutes it
    /// decides what comes next.
    #[test]
    fn given_an_unproven_claim_when_moving_the_status_should_read_nothing_until_a_check_proves_it()
    {
        let verified = PeerStatus::default().after(PeerRead::Found(PEER));
        let unconfirmed = PeerIdentity::Unconfirmed { cluster_uid: PEER };
        let unanswered = PeerRead::Unproven {
            found: OTHER,
            unreachable: true,
        };
        let walking = PeerRead::Unproven {
            found: OTHER,
            unreachable: false,
        };

        let suspended = verified.after(unanswered);
        assert_eq!(suspended.identity, unconfirmed);
        assert!(suspended.unreachable);
        assert!(!suspended.serves_polls() && !suspended.serves_jobs());
        assert!(!verified.after(walking).unreachable);
        assert_eq!(verified.after(walking).identity, unconfirmed);
        // (row, identity before, read, identity after)
        for (row, before, read, after) in [
            ("still unproven", unconfirmed, walking, unconfirmed),
            (
                "proven at last",
                unconfirmed,
                successor(OTHER),
                PeerIdentity::Verified { cluster_uid: OTHER },
            ),
            (
                "refuted at last",
                unconfirmed,
                unknown(OTHER),
                PeerIdentity::Changed {
                    cluster_uid: PEER,
                    found: Some(OTHER),
                },
            ),
            (
                "nothing verified yet",
                PeerIdentity::Unverified,
                walking,
                PeerIdentity::Unverified,
            ),
            (
                "a mismatch holds",
                mismatched(OWN),
                walking,
                mismatched(OWN),
            ),
        ] {
            assert_eq!(before.after(read), after, "{row}");
        }
    }

    #[test]
    fn given_each_identity_when_asking_should_read_only_a_verified_peer() {
        assert_eq!(
            PeerIdentity::Verified { cluster_uid: PEER }.readable(),
            Some(PEER)
        );
        for identity in [
            PeerIdentity::Unverified,
            PeerIdentity::Mismatched {
                recorded: PEER,
                found: OTHER,
            },
            PeerIdentity::Unconfirmed { cluster_uid: PEER },
            PeerIdentity::Changed {
                cluster_uid: PEER,
                found: Some(OTHER),
            },
        ] {
            assert_eq!(identity.readable(), None, "{identity:?}");
        }
    }

    #[test]
    fn given_reads_when_moving_the_status_should_flag_only_the_last_outage() {
        let status = PeerStatus::default()
            .after(PeerRead::Found(PEER))
            .after(PeerRead::Unreachable);

        assert_eq!(
            status,
            PeerStatus {
                identity: PeerIdentity::Verified { cluster_uid: PEER },
                unreachable: true,
                retired: false,
            },
            "a verified peer stays readable through an outage"
        );
        assert!(!status.after(PeerRead::Found(PEER)).unreachable);
    }

    fn peer(origin: &str, provider: RecordingStore<MemoryStore>) -> PeerStore<Bus> {
        PeerStore::new(
            origin.to_owned(),
            KeyLayout::new("iggy").unwrap(),
            ReadOnlyStore::new(provider),
            Rc::new(IggyMessageBus::new(0)),
            &TierServiceConfig::default(),
            SharedPeerStatus::default(),
        )
    }

    fn claimed(cluster_uid: u128) -> MemoryStore {
        let store = MemoryStore::new();
        let layout = KeyLayout::new("iggy").unwrap();
        assert!(
            StoreIdentity { cluster_uid }
                .claim(&store, &layout)
                .now_or_never()
                .unwrap()
                .unwrap()
        );
        store
    }

    #[test]
    fn given_two_peers_when_their_identities_move_should_hand_out_each_service_only_while_verified()
    {
        let stores = PeerStores::new(vec![
            peer("dc-b", RecordingStore::new(MemoryStore::new())),
            peer("dc-c", RecordingStore::new(MemoryStore::new())),
        ]);
        let dc_b = stores.get("dc-b").unwrap();
        let dc_c = stores.get("dc-c").unwrap();

        assert_eq!(stores.len(), 2);
        assert!(stores.get("dc-a").is_none());
        assert!(dc_b.service().is_none() && dc_c.service().is_none());

        dc_b.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        assert_eq!(dc_b.cluster_uid(), Some(PEER));
        assert!(dc_b.service().is_some());
        assert!(dc_c.service().is_none(), "each peer has its own status");

        dc_b.status.set(dc_b.status().after(PeerRead::Found(OTHER)));
        assert_eq!(dc_b.cluster_uid(), None);
        assert!(dc_b.service().is_none());
        assert_eq!(
            dc_b.status().identity,
            PeerIdentity::Changed {
                cluster_uid: PEER,
                found: Some(OTHER),
            }
        );
    }

    /// Jobs on a peer's service get a store that refuses writes, so a job
    /// that tries every call reaches the peer with its reads alone.
    #[compio::test]
    async fn given_jobs_that_try_every_call_when_running_on_a_peer_should_reach_it_with_reads_only()
    {
        let provider = RecordingStore::new(claimed(PEER));
        let calls = provider.calls();
        let peer = peer("dc-b", provider);
        peer.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        let scope = TierScope::new();
        let refusals = Rc::new(RefCell::new(Vec::new()));
        let identity_key = peer.layout().identity_key();

        for class in TierJobClass::ALL {
            let refusals = Rc::clone(&refusals);
            let key = identity_key.clone();
            let layout = peer.layout().clone();
            let read = peer
                .service()
                .unwrap()
                .submit(
                    TierJobRequest::new(class, scope.token()),
                    move |store| async move {
                        let put = store
                            .put(&key, PutBody::from_bytes("x"), &PutOptions::default())
                            .await;
                        let create = StoreIdentity { cluster_uid: OWN }
                            .claim(store.as_ref(), &layout)
                            .await;
                        let delete = store.delete(std::slice::from_ref(&key)).await;
                        for refused in [put.err(), create.err(), delete.err()] {
                            refusals.borrow_mut().push(refused);
                        }
                        let listed = store.list(&ListRequest::new("iggy/")).await;
                        assert!(listed.is_ok());
                        assert!(ObjectStore::head(store.as_ref(), &key).await.is_ok());
                        StoreIdentity::read(store.as_ref(), &layout).await
                    },
                )
                .await;

            assert!(
                matches!(read, Ok(Ok(IdentityRead::Found(found))) if found.cluster_uid == PEER),
                "{class:?}: {read:?}"
            );
        }

        assert_eq!(
            refusals.borrow().len(),
            3 * TierJobClass::ALL.len(),
            "every put, conditional create and delete failed"
        );
        assert!(
            refusals
                .borrow()
                .iter()
                .all(|refused| matches!(refused, Some(ObjectStoreError::ReadOnly { .. })))
        );
        assert_eq!(calls.mutations(), Vec::new());
        assert_eq!(
            calls.all().len(),
            3 * TierJobClass::ALL.len(),
            "a list, a head and a ranged get per job"
        );
    }

    /// The reads of a partition that follows the peer's log ask the node's
    /// status of the peer each time, so no request leaves for a peer whose
    /// store the node does not read.
    #[compio::test]
    async fn given_a_peer_the_node_does_not_read_when_a_poll_reads_its_objects_should_send_no_request()
     {
        let key =
            KeyLayout::new("iggy")
                .unwrap()
                .incarnation_prefix(&iggy_object_store::ObjectPrefix {
                    stream_id: 1,
                    topic_id: 1,
                    partition_id: 0,
                    created_revision: 4,
                })
                + "00000000000000000000.log";
        let stored = claimed(PEER);
        stored
            .put(&key, PutBody::from_bytes("batch"), &PutOptions::default())
            .await
            .unwrap();
        let provider = RecordingStore::new(stored);
        let calls = provider.calls();
        let peer = peer("dc-b", provider);
        let objects = peer.objects(TierJobClass::DemandFetch);

        let unverified = objects.get_range(&key, 0..5).await;
        assert!(
            matches!(unverified, Err(ObjectStoreError::Unavailable(_))),
            "{unverified:?}"
        );
        assert_eq!(calls.all(), Vec::new());

        peer.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        let verified = objects.get_range(&key, 0..5).await.unwrap();
        assert_eq!(verified.bytes.as_ref(), b"batch");
        assert_eq!(calls.all().len(), 1);

        peer.status.set(peer.status().after(PeerRead::Found(OTHER)));
        let changed = objects.get_range(&key, 0..5).await;
        assert!(
            matches!(changed, Err(ObjectStoreError::Unavailable(_))),
            "{changed:?}"
        );
        assert_eq!(calls.all().len(), 1, "a changed peer gets no request");
        assert_eq!(calls.mutations(), Vec::new());
    }

    #[test]
    fn given_a_retired_peer_when_asking_should_run_no_job_and_serve_polls_only_once_its_claim_was_accepted()
     {
        let retired = |identity| PeerStatus {
            identity,
            unreachable: false,
            retired: true,
        };
        let verified = PeerIdentity::Verified { cluster_uid: PEER };

        assert!(!retired(verified).serves_jobs());
        assert!(retired(verified).serves_polls());
        for unaccepted in [
            PeerIdentity::Unverified,
            PeerIdentity::Mismatched {
                recorded: PEER,
                found: OTHER,
            },
            PeerIdentity::Unconfirmed { cluster_uid: PEER },
            PeerIdentity::Changed {
                cluster_uid: PEER,
                found: Some(OTHER),
            },
        ] {
            assert!(!retired(unaccepted).serves_polls(), "{unaccepted:?}");
        }
        assert!(
            PeerStatus::default()
                .after(PeerRead::Found(PEER))
                .serves_jobs()
        );
        assert!(retired(verified).after(PeerRead::Found(PEER)).retired);
    }

    #[compio::test]
    async fn given_a_running_housekeeping_job_when_a_copy_reads_the_peer_should_not_wait_for_it() {
        let key = KeyLayout::new("iggy")
            .unwrap()
            .manifest_key(&iggy_object_store::ObjectPrefix {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                created_revision: 4,
            });
        let stored = claimed(PEER);
        stored
            .put(&key, PutBody::from_bytes("bytes"), &PutOptions::default())
            .await
            .unwrap();
        let peer = peer("dc-b", RecordingStore::new(stored));
        peer.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        let service = peer.service().unwrap();
        let scope = TierScope::new();
        let (open, gate) = oneshot::channel::<()>();
        let sweep = service.submit(
            TierJobRequest::new(TierJobClass::Housekeeping, scope.token()),
            move |_store| async move {
                let _: Option<()> = gate.await.ok();
            },
        );
        while service.load(TierJobClass::Housekeeping).running == 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }

        let reads = peer.copy_objects();
        let token = scope.token();
        let bound = Duration::from_secs(10);
        let size = compio::time::timeout(bound, reads.size(&key, &token)).await;
        let held = compio::time::timeout(bound, reads.hold(&token)).await;

        assert!(matches!(&size, Ok(Ok(5))), "{size:?}");
        assert!(matches!(held, Ok(Ok(_))), "the read slot waited");
        open.send(()).unwrap();
        sweep.await.unwrap();
    }

    /// The slots of the small requests are all taken while the sizes queue.
    #[compio::test]
    async fn given_queued_size_reads_when_the_pass_ends_or_the_peer_retires_should_send_none() {
        for retires in [true, false] {
            let provider = RecordingStore::new(claimed(PEER));
            let calls = provider.calls();
            let peer = peer("dc-b", provider);
            let verified = PeerStatus::default().after(PeerRead::Found(PEER));
            peer.status.set(verified);
            let service = peer.service().unwrap();
            let others = TierScope::new();
            let gates: Vec<_> = (0..PEER_COPY_CONTROLS.jobs)
                .map(|_| {
                    let (open, gate) = oneshot::channel::<()>();
                    service
                        .submit(
                            TierJobRequest::new(TierJobClass::PeerCopyControl, others.token()),
                            move |_store| async move {
                                let _: Option<()> = gate.await.ok();
                            },
                        )
                        .detach();
                    open
                })
                .collect();
            let reads = peer.copy_objects();
            let pass = TierScope::new();
            let token = pass.token();
            let key = peer.layout().identity_key();
            let bound = Duration::from_secs(10);
            let size = compio::time::timeout(bound, reads.size(&key, &token));

            let size = if retires {
                peer.status.set(PeerStatus {
                    retired: true,
                    ..verified
                });
                drop(gates);
                size.await
            } else {
                drop(pass);
                let size = size.await;
                drop(gates);
                size
            };

            assert!(matches!(&size, Ok(Err(_))), "{size:?}");
            while service.load(TierJobClass::PeerCopyControl).running > 0 {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(
                !calls
                    .all()
                    .iter()
                    .any(|call| matches!(call, StoreCall::Head { .. })),
                "{:?}",
                calls.all()
            );
        }
    }

    #[compio::test]
    async fn given_a_range_queued_on_a_held_slot_when_the_peer_retires_should_send_no_request() {
        let provider = RecordingStore::new(claimed(PEER));
        let calls = provider.calls();
        let peer = peer("dc-b", provider);
        let verified = PeerStatus::default().after(PeerRead::Found(PEER));
        peer.status.set(verified);
        let scope = TierScope::new();
        let held = peer.copy_objects().hold(&scope.token()).await.unwrap();
        let key = peer.layout().identity_key();

        let range = held.get_range(&key, 0..5);
        peer.status.set(PeerStatus {
            retired: true,
            ..verified
        });
        let range = compio::time::timeout(Duration::from_secs(10), range).await;

        assert!(
            matches!(&range, Ok(Err(ObjectStoreError::Unavailable(reason))) if reason.contains("retired")),
            "{range:?}"
        );
        assert_eq!(calls.all(), Vec::new());
    }

    /// The first attempt fails for a moment, and the peer retires before the
    /// next one.
    #[compio::test]
    async fn given_a_read_that_waits_to_be_sent_again_when_the_peer_retires_should_send_it_once() {
        for reads_size in [true, false] {
            let store = TestStore::default();
            *store.failures.borrow_mut() = [ObjectStoreError::Unavailable("503".to_owned())].into();
            let provider = RecordingStore::new(store);
            let calls = provider.calls();
            let peer = PeerStore::new(
                "dc-b".to_owned(),
                KeyLayout::new("iggy").unwrap(),
                ReadOnlyStore::new(provider),
                Rc::new(IggyMessageBus::new(0)),
                &TierServiceConfig::default(),
                SharedPeerStatus::default(),
            );
            let verified = PeerStatus::default().after(PeerRead::Found(PEER));
            peer.status.set(verified);
            let scope = TierScope::new();
            let token = scope.token();
            let reads = peer.copy_objects();
            let held = reads.hold(&token).await.unwrap();
            let read = async {
                if reads_size {
                    reads.size("key", &token).await.map(drop)
                } else {
                    held.get_range("key", 0..5).await.map(drop)
                }
            };
            let retires = async {
                while calls.all().is_empty() {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                peer.status.set(PeerStatus {
                    retired: true,
                    ..verified
                });
            };

            let both = futures::future::join(read, retires);
            let (answer, ()) = compio::time::timeout(Duration::from_secs(10), both)
                .await
                .expect("the read ends");

            assert!(
                matches!(&answer, Err(ObjectStoreError::Unavailable(reason)) if reason.contains("retired")),
                "{answer:?}"
            );
            assert_eq!(calls.all().len(), 1, "size: {reads_size}");
        }
    }

    /// A copy that streams holds the only read slot for all of its reads, the
    /// next stream starts once it ends, and the read of a size waits for
    /// neither.
    #[compio::test]
    async fn given_one_copy_read_slot_when_two_copies_stream_should_hold_it_one_at_a_time() {
        let key = KeyLayout::new("iggy")
            .unwrap()
            .manifest_key(&iggy_object_store::ObjectPrefix {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                created_revision: 4,
            });
        let stored = claimed(PEER);
        stored
            .put(&key, PutBody::from_bytes("bytes"), &PutOptions::default())
            .await
            .unwrap();
        let config = TierServiceConfig {
            peer_copy: ClassLimits {
                jobs: 1,
                bytes: None,
            },
            ..TierServiceConfig::default()
        };
        let peer = PeerStore::new(
            "dc-b".to_owned(),
            KeyLayout::new("iggy").unwrap(),
            ReadOnlyStore::new(RecordingStore::new(stored)),
            Rc::new(IggyMessageBus::new(0)),
            &config,
            SharedPeerStatus::default(),
        );
        peer.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        let reads = peer.copy_objects();
        let scope = TierScope::new();
        let token = scope.token();
        let bound = Duration::from_secs(10);
        let read = |held: Rc<dyn RemoteObjects>| {
            let key = key.clone();
            async move { held.get_range(&key, 0..5).await.map(|range| range.bytes) }
        };

        let first = reads.hold(&token).await.unwrap();
        let mut second = reads.hold(&token);
        let size = compio::time::timeout(bound, reads.size(&key, &token)).await;
        assert!(matches!(&size, Ok(Ok(5))), "{size:?}");
        for _ in 0..10 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(second.as_mut().now_or_never().is_none());

        let first_read = compio::time::timeout(bound, read(first)).await;
        assert!(
            matches!(&first_read, Ok(Ok(bytes)) if bytes.as_ref() == b"bytes"),
            "{first_read:?}"
        );
        let second = compio::time::timeout(bound, second).await.unwrap().unwrap();
        let second_read = compio::time::timeout(bound, read(second)).await;
        assert!(
            matches!(&second_read, Ok(Ok(bytes)) if bytes.as_ref() == b"bytes"),
            "{second_read:?}"
        );
    }

    /// The peer never answers the read of a stream that stopped, as when the
    /// put it feeds timed out.
    #[compio::test]
    async fn given_a_read_without_an_answer_when_its_stream_stops_should_free_the_slot_at_once() {
        let store = TestStore::default();
        store.hangs.set(true);
        let config = TierServiceConfig {
            peer_copy: ClassLimits {
                jobs: 1,
                bytes: None,
            },
            ..TierServiceConfig::default()
        };
        let peer = PeerStore::new(
            "dc-b".to_owned(),
            KeyLayout::new("iggy").unwrap(),
            ReadOnlyStore::new(store),
            Rc::new(IggyMessageBus::new(0)),
            &config,
            SharedPeerStatus::default(),
        );
        peer.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        let reads = peer.copy_objects();
        let scope = TierScope::new();
        let token = scope.token();
        let bound = config.calls.request_timeout / 3;
        let first = reads.hold(&token).await.unwrap();
        {
            let read = first.get_range("object", 0..5);
            assert!(
                compio::time::timeout(Duration::from_millis(10), read)
                    .await
                    .is_err(),
                "the peer does not answer"
            );
        }

        drop(first);

        let second = compio::time::timeout(bound, reads.hold(&token)).await;
        assert!(
            matches!(second, Ok(Ok(_))),
            "the read held the slot after its stream stopped"
        );
    }

    /// The readahead of a poll queues behind another one, and the poll takes
    /// the blocks meanwhile.
    #[compio::test]
    async fn given_a_queued_readahead_that_no_poll_wants_when_its_slot_frees_should_send_no_read() {
        let provider = RecordingStore::new(claimed(PEER));
        let calls = provider.calls();
        let config = TierServiceConfig {
            speculative_fetch: ClassLimits {
                jobs: 1,
                bytes: None,
            },
            ..TierServiceConfig::default()
        };
        let peer = PeerStore::new(
            "dc-b".to_owned(),
            KeyLayout::new("iggy").unwrap(),
            ReadOnlyStore::new(provider),
            Rc::new(IggyMessageBus::new(0)),
            &config,
            SharedPeerStatus::default(),
        );
        peer.status
            .set(PeerStatus::default().after(PeerRead::Found(PEER)));
        let service = peer.service().unwrap();
        let scope = TierScope::new();
        let (open, gate) = oneshot::channel::<()>();
        let before = service.submit(
            TierJobRequest::new(TierJobClass::SpeculativeFetch, scope.token()),
            move |_store| async move {
                let _: Option<()> = gate.await.ok();
            },
        );
        let wanted = Rc::new(Cell::new(true));
        let reads = peer.objects(TierJobClass::SpeculativeFetch);
        let key = peer.layout().identity_key();
        let still_wanted = Rc::clone(&wanted);
        let mut read = reads.get_range_if(&key, 0..5, Box::new(move || still_wanted.get()));
        assert!(read.as_mut().now_or_never().is_none(), "the slot is taken");

        wanted.set(false);
        open.send(()).unwrap();
        before.await.unwrap();

        assert_eq!(read.await.unwrap(), None);
        assert_eq!(calls.all(), Vec::new());
    }

    /// Once its origin retired, a peer takes the reads of polls alone: no
    /// job and no listing of its manifests.
    #[compio::test]
    async fn given_a_retired_peer_when_reading_should_send_only_the_reads_of_polls() {
        let key = KeyLayout::new("iggy")
            .unwrap()
            .manifest_key(&iggy_object_store::ObjectPrefix {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                created_revision: 4,
            });
        let stored = claimed(PEER);
        stored
            .put(&key, PutBody::from_bytes("bytes"), &PutOptions::default())
            .await
            .unwrap();
        let provider = RecordingStore::new(stored);
        let calls = provider.calls();
        let peer = peer("dc-b", provider);
        peer.status.set(PeerStatus {
            identity: PeerIdentity::Verified { cluster_uid: PEER },
            unreachable: false,
            retired: true,
        });

        assert!(peer.service().is_none());
        assert!(peer.retired());
        let refused = peer.manifest_objects().get_range(&key, 0..5).await;
        assert!(
            matches!(&refused, Err(ObjectStoreError::Unavailable(reason)) if reason.contains("retired")),
            "{refused:?}"
        );
        let refused_head = peer.manifest_objects().head(&key).await;
        assert!(
            matches!(&refused_head, Err(ObjectStoreError::Unavailable(reason)) if reason.contains("retired")),
            "{refused_head:?}"
        );
        assert_eq!(calls.all(), Vec::new());

        let polled = peer
            .objects(TierJobClass::DemandFetch)
            .get_range(&key, 0..5)
            .await
            .unwrap();
        assert_eq!(polled.bytes.as_ref(), b"bytes");
        let head = peer
            .objects(TierJobClass::DemandFetch)
            .head(&key)
            .await
            .unwrap();
        assert_eq!(head.etag, polled.etag);
        assert_eq!(calls.all().len(), 2);
    }

    #[test]
    fn given_each_pair_of_identity_reads_when_bracketing_a_pass_should_hold_only_one_claim_read_twice()
     {
        let found = |cluster_uid| Ok(IdentityRead::Found(StoreIdentity { cluster_uid }));
        let outage = || Err(ObjectStoreError::Transport("reset".to_owned()));
        // (row, before, after, bracket)
        for (row, before, after, bracket) in [
            (
                "the same claim",
                found(PEER),
                found(PEER),
                IdentityBracket::Held(PEER),
            ),
            (
                "another claim after the pass",
                found(PEER),
                found(OTHER),
                IdentityBracket::Moved,
            ),
            (
                "the claim gone after the pass",
                found(PEER),
                Ok(IdentityRead::Missing),
                IdentityBracket::Moved,
            ),
            (
                "bytes no cluster wrote",
                Ok(IdentityRead::Invalid),
                found(PEER),
                IdentityBracket::Moved,
            ),
            (
                "no answer before",
                outage(),
                found(PEER),
                IdentityBracket::Unread,
            ),
            (
                "no answer after",
                found(PEER),
                outage(),
                IdentityBracket::Unread,
            ),
        ] {
            assert_eq!(IdentityBracket::of(&before, &after), bracket, "{row}");
        }
    }

    /// A pass adopts what it read only under the cluster the node reads the
    /// peer as. One that saw the root move while the node reads the peer
    /// asks shard 0 for a check, and one that got no answer asks nothing.
    #[test]
    fn given_each_bracket_when_a_pass_asks_to_adopt_should_take_only_the_cluster_read_and_ask_for_a_check_on_a_move()
     {
        let status = SharedPeerStatus::default();
        status.set(PeerStatus::default().after(PeerRead::Found(PEER)));
        // (row, bracket, adopted, check asked)
        for (row, bracket, adopted, asked) in [
            ("the cluster read", IdentityBracket::Held(PEER), true, false),
            ("another cluster", IdentityBracket::Held(OTHER), false, true),
            ("a move", IdentityBracket::Moved, false, true),
            ("no answer", IdentityBracket::Unread, false, false),
        ] {
            assert_eq!(status.adopts(bracket), adopted, "{row}");
            assert_eq!(status.take_check_request(), asked, "{row}");
        }

        status.set(PeerStatus::default());
        assert!(!status.adopts(IdentityBracket::Held(PEER)));
        assert!(
            !status.take_check_request(),
            "a peer the node reads nothing from has no gate to close"
        );
        status.set(PeerStatus {
            identity: PeerIdentity::Verified { cluster_uid: PEER },
            unreachable: false,
            retired: true,
        });
        assert!(
            !status.adopts(IdentityBracket::Held(PEER)),
            "a retired peer has no passes"
        );
    }
}
