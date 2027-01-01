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

//! The store identity check of a node, see [`StoreIdentity`].
//!
//! One metadata voter claims the root of the object store for this cluster, and every
//! node reads the claim back through its own store. A node passes the check
//! once it reads back its own `cluster_uid`, and fails it again when a check
//! finds the object missing, foreign or refused. Each shard holds its
//! uploader and its object deleter only while its node passes, and a node
//! can tier topics only while it passes, see
//! [`AppliedFrontier::tiered_storage_ready`].
//!
//! `cluster_uid` is the id of the metadata change log: the checksum of the
//! first committed operation, which every replica applies or restores with
//! the same value. That operation creates the root user with a password hash
//! under a fresh salt, so two clusters with the same name get two ids.
//!
//! Before the first claim, the lowest numbered metadata voter that will
//! stay after the pending voter change claims the root. Metadata then names
//! the owner. A metadata primary that verified the root takes the
//! claim of a leaving owner, which stops claiming and recovering and then
//! releases it. The claimer claims only while it is the caught-up metadata
//! primary and no topic keeps data in the store, so while another replica leads metadata,
//! nothing claims the root. A tiered topic keeps data there, and so does a
//! topic that places its batches. Until a topic does, the owner claims again
//! after any check that did not pass, so an owner whose `fs` mount drops
//! claims the empty mount point. The check also cannot tell two stores apart
//! when the owner reaches an empty store and the other nodes reach one that
//! holds an earlier claim of this cluster.
//!
//! The first check of a process that reads back this cluster's id also
//! checks that the store decides conditional creates and replaces, under a
//! key of its own and never over the identity object. A store that fails one
//! ignores a condition that writers which can race rely on: every object two
//! writers can race to create, and the manifest that each primary of a
//! partition replaces only over the one it read. So the node fails the
//! check, see [`check_conditional_writes`]. The rule is the same for tiered
//! and geo topics, which publish their manifests alike.
//!
//! A store that stops answering after the check passed is an outage, and the
//! node still passes: uploads retry. `object_store_unreachable` is 1 while
//! the store does not answer the check.
//!
//! A root that another cluster claimed is refused, unless the operator named
//! that cluster in `[geo] recover_cluster_uid`. The claimer, as the caught-up
//! metadata primary, then recovers the geo topics of that cluster and claims
//! the root, see [`crate::origin_recovery`]. Until then every node that names
//! that cluster, and every node whose metadata holds the topics it restored,
//! checks again every few seconds. Such a node marks the recovery as pending
//! from the check that finds the root claimed by that cluster, and from its
//! start until a check reads the identity. While the mark is set, the node
//! as metadata primary refuses placement operations and metadata voter
//! changes, see [`AppliedFrontier::origin_recovery_pending`]. The recovery
//! waits for a placement operation or a metadata voter change that was
//! admitted before to end, see `open_cluster_change`.

use crate::origin_recovery::{OriginRecovery, may_recover};
use crate::shell::{ServerShard, ShellBus, ShellShard};
use consensus::MetadataHandle;
use futures::future::{Either, select};
use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WireStoreDuty};
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    ErrorClass, IdentityRead, KeyLayout, ObjectStore, ObjectStoreError, StoreIdentity,
    check_conditional_writes, check_conditional_writes_for_recovery,
};
use journal::superblock::SuperblockStore;
use metadata::AppliedFrontier;
use metadata::change_log::ChangeLog;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::placement_operation::{PlacementKind, PlacementPhase};
use metadata::stm::stream::{Streams, StreamsInner};
use partitions::{
    FreshObjectSweeper, FreshObjectUploader, LongTermMerger, LongTermWriter, ManifestPublisher,
    ObjectDeleter, SegmentUploader, SegmentVerifier, StoreViewReader, TopicObjects,
};
use shard::metrics::ShardMetrics;
use shard::{MetadataSubmit, Receiver};
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

/// How long a node waits before it checks again, once its check passed or
/// found something that only an operator can change.
const RECHECK_INTERVAL: Duration = Duration::from_secs(60);
/// How long a node waits before it checks again, while no cluster claimed
/// the root or the store does not answer.
const RETRY_INTERVAL: Duration = Duration::from_secs(5);
/// How long a node waits for `cluster_uid`, which the first committed
/// metadata operation sets.
const CLUSTER_UID_WAIT: Duration = Duration::from_secs(1);
/// How often a shard without the check compares its uploader and deleter
/// with the check of its node.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);

/// The identity check of a node. Shard 0 runs it, with one bounded attempt
/// on a store outside its tier service, so that no queued job and no retry
/// delays it.
pub struct IdentityChecker<S> {
    store: S,
    layout: KeyLayout,
    /// This node. One claimer at a time is what tells per-node stores apart:
    /// every other node finds no object in a store of its own.
    node: u8,
    /// Bit `n` for each node of the static roster.
    static_roster: u32,
    /// The longest one check waits for the store.
    timeout: Duration,
    /// What the last check found, so that a log line marks each change.
    last: Option<Verdict>,
    /// The recovery the operator asked for, `None` when it named no cluster.
    recovery: Option<OriginRecovery>,
    /// Whether a check of this process saw the store decide conditional
    /// puts, see [`check_conditional_writes`]. A check sends them until it
    /// does.
    conditional_writes_checked: bool,
    /// The cluster the last check found in the store while metadata held no
    /// topic restored from it. See [`Self::wait`].
    unrestored_claim: Option<u128>,
    /// The store duty report the last step sent, so a log line marks each change.
    reported: Option<WireStoreDuty>,
    /// The node the last log line of an unclaimed root waits for.
    reported_missing_claimer: Option<u8>,
    /// The store duty of an unreachable node this node last asked metadata to
    /// pass on, and how often it asked.
    requested_release: Option<((u8, WireStoreDuty), u64)>,
    /// Whether a check of this process read the identity object, so that
    /// the mark of a pending origin recovery follows what it found.
    identity_read: bool,
    /// Whether the last attempt at the origin recovery that ran failed in a
    /// way that only an operator can fix.
    recovery_refused: bool,
    /// What the recovery last logged that it waits for, so a log line marks
    /// each change.
    reported_wait: Option<RecoveryWait>,
}

/// What keeps the origin recovery from starting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryWait {
    /// A placement operation or a metadata voter change, by its id.
    Operation(u64),
    /// A cluster change that the metadata pipeline did not commit yet.
    Pipeline,
}

/// How one attempt at the origin recovery ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryOutcome {
    /// The geo topics are restored and this cluster claimed the store.
    Recovered,
    /// The attempt did not start, see [`RecoveryWait`].
    Waiting,
    /// The attempt stopped, and the next one can get further.
    Failed,
    /// The attempt stopped in a way that only an operator can fix.
    Refused,
}

/// What one check of the store identity found.
#[derive(Debug)]
enum IdentityCheck {
    /// The object names this cluster. `claimed` when this check wrote it.
    Verified { claimed: bool },
    /// No cluster claimed the root yet.
    Missing,
    /// The object names another cluster, or, as `None`, holds bytes that no
    /// cluster wrote.
    Foreign(Option<u128>),
    /// The store did not answer, or failed in a way that a retry can get
    /// past.
    Unreachable(ObjectStoreError),
    /// The call failed in a way that only an operator can fix, such as
    /// rejected credentials or an `fs` file without an object header.
    Refused(ObjectStoreError),
    /// The identity belongs to this cluster, but the probe found that the
    /// store does not enforce a required condition on a put or delete.
    NoConditionalWrites(ObjectStoreError),
    /// The object names the cluster `found` that a configured recovery would
    /// retire, but the conditional-write probe this node runs before the
    /// recovery writes its record did not pass. The root stays foreign and
    /// the recovery waits; `error` says why, an [`ObjectStoreError::Unsupported`]
    /// when the store ignored a condition.
    ForeignUnprobed {
        found: u128,
        error: ObjectStoreError,
    },
}

impl IdentityCheck {
    /// The cluster that a foreign object names and a recovery may now retire,
    /// `None` for every other result and for bytes that no cluster wrote. A
    /// foreign root whose conditional-write probe did not pass is not one the
    /// recovery may write its record over yet, so it returns `None` too.
    const fn foreign_uid(&self) -> Option<u128> {
        match self {
            Self::Foreign(found) => *found,
            Self::Verified { .. }
            | Self::Missing
            | Self::Unreachable(_)
            | Self::Refused(_)
            | Self::NoConditionalWrites(_)
            | Self::ForeignUnprobed { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Verified,
    Missing,
    Foreign,
    /// A foreign root whose probe before a recovery did not pass. Apart from
    /// [`Self::Foreign`], so a probe failure is logged even after a check
    /// that found the root foreign without a probe.
    ForeignUnprobed,
    Unreachable,
    Refused,
}

/// What a shard writes to the object store with.
///
/// They are its segment uploader, its object deleter, its manifest
/// publisher, the uploader of its fresh objects, the writer and the merger
/// of its long-term segments, the sweeper of fresh objects and the jobs on
/// geo topic objects. The shard holds them only while its node passes the
/// store identity check, and so the reader that rebuilds a lost segment
/// chain from the store and the verifier of stored segments, which must not
/// take another cluster's objects for their own.
pub struct TierHandlers {
    uploader: Rc<dyn SegmentUploader>,
    deleter: Rc<dyn ObjectDeleter>,
    publisher: Rc<dyn ManifestPublisher>,
    fresh_uploader: Rc<dyn FreshObjectUploader>,
    long_term_writer: Rc<dyn LongTermWriter>,
    long_term_merger: Rc<dyn LongTermMerger>,
    fresh_sweeper: Rc<dyn FreshObjectSweeper>,
    topic_objects: Rc<dyn TopicObjects>,
    store_view_reader: Rc<dyn StoreViewReader>,
    segment_verifier: Rc<dyn SegmentVerifier>,
    held: bool,
}

/// Run the identity check when `checker` is there, and keep the uploader
/// and deleter of `shard` in step with the check of its node, until `stop`
/// fires.
pub async fn run<S: ObjectStore>(
    shard: Rc<ServerShard>,
    mut handlers: TierHandlers,
    mut checker: Option<IdentityChecker<S>>,
    stop: Receiver<()>,
) {
    loop {
        let delay = match checker.as_mut() {
            Some(checker) => match select(pin!(checker.step(&shard)), pin!(stop.recv())).await {
                Either::Left((delay, _)) => delay,
                Either::Right(_) => return,
            },
            None => WATCH_INTERVAL,
        };
        let verified = shard
            .plane
            .metadata()
            .applied_frontier()
            .store_identity_verified();
        handlers.sync(&shard, verified.then(|| own_cluster_uid(&shard)).flatten());
        let wait = async {
            match checker.as_ref() {
                Some(checker) => {
                    checker
                        .wait(shard.plane.metadata().mux_stm.streams(), delay)
                        .await;
                }
                None => compio::time::sleep(delay).await,
            }
        };
        // `Right`: the stop fired, or its sender is gone.
        if let Either::Right(_) = select(pin!(wait), pin!(stop.recv())).await {
            return;
        }
    }
}

/// This cluster's `cluster_uid`: the id of its metadata change log.
pub fn own_cluster_uid<B, MJ, S, SB>(shard: &ShellShard<B, MJ, S, SB>) -> Option<u128>
where
    B: ShellBus,
    SB: SuperblockStore,
{
    shard
        .plane
        .metadata()
        .change_log()
        .read(ChangeLog::log_id)
        .flatten()
}

/// The clusters whose geo topics a recovery restored into committed
/// metadata, each once, in ascending order: the ones this cluster succeeded
/// in an origin recovery, also after those topics are gone. With the revision
/// that the last of these recoveries ended at.
pub fn recovered_predecessors<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
) -> (Vec<u128>, Option<u64>)
where
    B: ShellBus,
    SB: SuperblockStore,
{
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| (predecessors_of(inner), inner.restored_revision))
}

fn predecessors_of(inner: &StreamsInner) -> Vec<u128> {
    inner.predecessors.iter().copied().collect()
}

impl<S: ObjectStore> IdentityChecker<S> {
    pub const fn new(
        store: S,
        layout: KeyLayout,
        node: u8,
        static_roster: u32,
        timeout: Duration,
        recovery: Option<OriginRecovery>,
    ) -> Self {
        Self {
            store,
            layout,
            node,
            static_roster,
            timeout,
            last: None,
            recovery,
            conditional_writes_checked: false,
            unrestored_claim: None,
            reported: None,
            reported_missing_claimer: None,
            requested_release: None,
            identity_read: false,
            recovery_refused: false,
            reported_wait: None,
        }
    }

    /// Check once with what `shard` knows, record the result, and return how
    /// long to wait before the next check.
    async fn step(&mut self, shard: &ServerShard) -> Duration {
        let metadata = shard.plane.metadata();
        let frontier = metadata.applied_frontier();
        if !self.identity_read {
            frontier.set_origin_recovery_pending(self.assumes_recovery(metadata.mux_stm.streams()));
        }
        if !frontier.storage_verified() {
            return CLUSTER_UID_WAIT;
        }
        let Some(cluster_uid) = metadata.change_log().read(ChangeLog::log_id).flatten() else {
            return CLUSTER_UID_WAIT;
        };
        let streams = metadata.mux_stm.streams();
        let store_data = streams.has_topic_with_store_data();
        // Read every check, so a named successor fences this node at its next step.
        let store_claimer = streams.read(|inner| inner.cluster.store_claimer(self.static_roster));
        let claimer = store_claimer == Some(self.node);
        let claim = may_claim(
            claimer,
            self.last,
            metadata.is_caught_up_primary(),
            store_data,
        );
        let retired = self
            .recovery
            .as_ref()
            .map(OriginRecovery::retired_cluster_uid);
        // Only a claimer that is the caught-up primary recovers, so only it
        // probes a foreign root before writing the record. A node that cannot
        // recover leaves an unrelated cluster's root unprobed.
        let may_recover_role = claimer && metadata.is_caught_up_primary();
        let recover = retired.filter(|_| may_recover_role);
        let mut check = self.check(cluster_uid, claim, recover).await;
        self.mark_recovery(&check, streams, frontier);
        if may_recover(
            claimer,
            retired,
            check.foreign_uid(),
            metadata.is_caught_up_primary(),
        ) {
            match self.recover(shard, cluster_uid).await {
                RecoveryOutcome::Recovered => {
                    self.recovery_refused = false;
                    // The recovery claimed the store, so nothing waits for it
                    // even when the check below does not reach the store.
                    frontier.set_origin_recovery_pending(false);
                    check = self.check(cluster_uid, false, None).await;
                }
                RecoveryOutcome::Waiting => {}
                RecoveryOutcome::Failed => self.recovery_refused = false,
                RecoveryOutcome::Refused => self.recovery_refused = true,
            }
        }
        self.mark_recovery(&check, streams, frontier);
        // A node told to recover, or one whose metadata holds topics restored
        // from the cluster its store names, checks again soon. The owner
        // claims the store once it restored them.
        let awaits_recovery = awaits_recovery(&check, retired, streams).unwrap_or_default();
        self.unrestored_claim = check.foreign_uid().filter(|_| !awaits_recovery);
        let verified = matches!(check, IdentityCheck::Verified { .. });
        if verified {
            shard.peer_links().close_recovery_links();
        }
        let delay = self.record(
            check,
            cluster_uid,
            store_data,
            store_claimer,
            metadata.applied_frontier(),
            shard.metrics(),
        );
        // Sent after this step's check and recovery ended, and again each
        // step until it commits.
        let duty = streams.read(|inner| {
            inner.cluster.store_duty_report(
                self.node,
                self.static_roster,
                inner,
                verified,
                metadata.is_caught_up_primary(),
                metadata.applied_frontier(),
            )
        });
        if duty.is_some() && duty != self.reported {
            info!(
                root = self.layout.root(),
                ?duty,
                "this node reports a change of its store duty to metadata"
            );
        }
        self.reported = duty;
        if let Some(duty) = duty {
            shard.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                ReportClusterTransitionRequest::StoreDuty {
                    node: self.node,
                    duty,
                },
            ));
        }
        let transferred = duty.is_none() && self.transfer_store_duty(shard, verified);
        if awaits_recovery || duty.is_some() || transferred {
            delay.min(RETRY_INTERVAL)
        } else {
            delay
        }
    }

    fn transfer_store_duty(&mut self, shard: &ServerShard, verified: bool) -> bool {
        let metadata = shard.plane.metadata();
        let streams = metadata.mux_stm.streams();
        let fenced_duty = {
            let sustained_unreachable = shard.sustained_unreachable_nodes_mask();
            streams.read(|inner| {
                inner.cluster.fenced_store_owner_report(
                    self.node,
                    inner,
                    verified,
                    metadata.is_caught_up_primary(),
                    sustained_unreachable,
                )
            })
        };
        if let Some((owner, owner_duty)) = fenced_duty {
            let attempts = self
                .requested_release
                .filter(|(requested, _)| *requested == (owner, owner_duty))
                .map_or(1, |(_, attempts)| attempts.saturating_add(1));
            self.requested_release = Some(((owner, owner_duty), attempts));
            let root = self.layout.root();
            match attempts {
                1 => info!(
                    root,
                    owner,
                    ?owner_duty,
                    "Node {owner} is unreachable and leaves, so this node asks metadata to pass its store duty on"
                ),
                2 => warn!(
                    root,
                    owner,
                    ?owner_duty,
                    "Metadata has not passed on the store duty of node {owner} yet, so this node keeps asking"
                ),
                _ => debug!(
                    root,
                    owner,
                    ?owner_duty,
                    attempts,
                    "asks again to pass a store duty on"
                ),
            }
            shard.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                ReportClusterTransitionRequest::StoreDuty {
                    node: owner,
                    duty: owner_duty,
                },
            ));
        }
        fenced_duty.is_some()
    }

    /// Wait `delay` before the next check. Ends early once `streams` holds
    /// topics restored from the cluster the last check found, since the owner
    /// claims the store right after the restore.
    async fn wait(&self, streams: &Streams, delay: Duration) {
        let Some(found) = self.unrestored_claim else {
            compio::time::sleep(delay).await;
            return;
        };
        let deadline = Instant::now() + delay;
        while !streams.read(|inner| restores_from(inner, found)) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            compio::time::sleep(left.min(WATCH_INTERVAL)).await;
        }
    }

    /// Record in `frontier` whether the geo topics of a lost cluster wait
    /// for their recovery, from what `check` found in the store. A check that
    /// did not read the identity leaves the mark as it was. A recovery that
    /// failed for good holds no cluster change off by itself, but topics it
    /// restored still do.
    fn mark_recovery(
        &mut self,
        check: &IdentityCheck,
        streams: &Streams,
        frontier: &AppliedFrontier,
    ) {
        let retired = self
            .recovery
            .as_ref()
            .filter(|_| !self.recovery_refused)
            .map(OriginRecovery::retired_cluster_uid);
        if let Some(pending) = awaits_recovery(check, retired, streams) {
            self.identity_read = true;
            frontier.set_origin_recovery_pending(pending);
        } else if !frontier.store_identity_verified() && streams.read(holds_unfinished_restore) {
            frontier.set_origin_recovery_pending(true);
        }
    }

    /// Whether a recovery waits before any check read the identity, after a
    /// restart or while the store does not answer: this node is told to run
    /// one, or metadata holds topics that a recovery restored and did not
    /// finish.
    fn assumes_recovery(&self, streams: &Streams) -> bool {
        self.recovery.is_some() || streams.read(holds_unfinished_restore)
    }

    /// Run the recovery the operator asked for, unless a cluster change can
    /// still take the metadata lead from this node, or a node to place the
    /// restored topics on. The metadata primary refuses new ones while the
    /// recovery waits, but one it admitted before can still be open or wait
    /// in the pipeline.
    async fn recover(&mut self, shard: &ServerShard, cluster_uid: u128) -> RecoveryOutcome {
        let Some(retired) = self
            .recovery
            .as_ref()
            .map(OriginRecovery::retired_cluster_uid)
        else {
            return RecoveryOutcome::Waiting;
        };
        let retired_cluster_uid = format!("{retired:032x}");
        let metadata = shard.plane.metadata();
        let wait = metadata
            .mux_stm
            .streams()
            .read(|inner| open_cluster_change(inner, retired))
            .map(RecoveryWait::Operation)
            .or_else(|| {
                metadata
                    .has_pending_cluster_change()
                    .then_some(RecoveryWait::Pipeline)
            });
        if let Some(wait) = wait {
            if self.reported_wait.replace(wait) == Some(wait) {
                debug!(?wait, "the recovery of the retired cluster still waits");
            } else {
                match wait {
                    RecoveryWait::Operation(operation_id) => info!(
                        root = self.layout.root(),
                        retired_cluster_uid,
                        operation_id,
                        "the recovery of the retired cluster waits for cluster operation {operation_id} to end"
                    ),
                    RecoveryWait::Pipeline => info!(
                        root = self.layout.root(),
                        retired_cluster_uid,
                        "the recovery of the retired cluster waits for a cluster change in the metadata pipeline to commit"
                    ),
                }
            }
            return RecoveryOutcome::Waiting;
        }
        self.reported_wait = None;
        let Some(recovery) = &self.recovery else {
            return RecoveryOutcome::Waiting;
        };
        let frontier = metadata.applied_frontier();
        frontier.set_origin_recovery_pending(true);
        let _running = frontier.begin_origin_recovery();
        info!(
            root = self.layout.root(),
            retired_cluster_uid,
            "the store names the cluster that recover_cluster_uid retires; recovering its geo \
             topics into this cluster"
        );
        match recovery
            .run(
                &self.store,
                &self.layout,
                shard,
                cluster_uid,
                IggyTimestamp::now(),
            )
            .await
        {
            Ok(_) => RecoveryOutcome::Recovered,
            Err(error) if error.needs_operator() => {
                error!(
                    root = self.layout.root(),
                    retired_cluster_uid,
                    %error,
                    "the recovery of the retired cluster stopped in a way that only an operator \
                     can fix. It runs again at the next check, and until one gets further, \
                     cluster changes are admitted unless topics it restored wait for it"
                );
                RecoveryOutcome::Refused
            }
            Err(error) => {
                error!(
                    root = self.layout.root(),
                    retired_cluster_uid,
                    %error,
                    "the recovery of the retired cluster stopped; it runs again at the next check"
                );
                RecoveryOutcome::Failed
            }
        }
    }

    /// One attempt of [`IdentityCheck::run`], each of whose steps waits at
    /// most the timeout. `recover` names the cluster a configured recovery
    /// would retire, when this node may recover it, so the check probes its
    /// root before the record.
    async fn check(&self, cluster_uid: u128, claim: bool, recover: Option<u128>) -> IdentityCheck {
        IdentityCheck::run(
            &self.store,
            &self.layout,
            cluster_uid,
            claim,
            (!self.conditional_writes_checked).then_some(self.node),
            recover,
            self.timeout,
        )
        .await
    }

    /// The verdict, the verified flag the frontier takes (`None` leaves it as
    /// it was), and the delay until the next check, for a finished `check`.
    const fn outcome(check: &IdentityCheck) -> (Verdict, Option<bool>, Duration) {
        match check {
            IdentityCheck::Verified { .. } => (Verdict::Verified, Some(true), RECHECK_INTERVAL),
            IdentityCheck::Missing => (Verdict::Missing, Some(false), RETRY_INTERVAL),
            IdentityCheck::Foreign(_) => (Verdict::Foreign, Some(false), RECHECK_INTERVAL),
            // An outage leaves the check as it was.
            IdentityCheck::Unreachable(_) => (Verdict::Unreachable, None, RETRY_INTERVAL),
            IdentityCheck::Refused(_) | IdentityCheck::NoConditionalWrites(_) => {
                (Verdict::Refused, Some(false), RECHECK_INTERVAL)
            }
            // The root is foreign, so the node runs no uploads and the fence
            // against a second recovery stands, but its probe did not pass:
            // retry soon on an outage, and leave it to an operator otherwise.
            IdentityCheck::ForeignUnprobed { error, .. } => {
                let delay = match error.class() {
                    ErrorClass::Transient => RETRY_INTERVAL,
                    ErrorClass::NotFound
                    | ErrorClass::PreconditionFailed
                    | ErrorClass::Permanent => RECHECK_INTERVAL,
                };
                (Verdict::ForeignUnprobed, Some(false), delay)
            }
        }
    }

    /// Record what `check` found for `cluster_uid` while a topic kept
    /// `store_data` or not and `claimer` may claim the root, and return how
    /// long to wait before the next check.
    fn record(
        &mut self,
        check: IdentityCheck,
        cluster_uid: u128,
        store_data: bool,
        claimer: Option<u8>,
        frontier: &AppliedFrontier,
        metrics: &ShardMetrics,
    ) -> Duration {
        let (verdict, verified, delay) = Self::outcome(&check);
        if verdict == Verdict::Verified {
            self.conditional_writes_checked = true;
        }
        let was = self.last.replace(verdict);
        let was_verified = frontier.store_identity_verified();
        if let Some(verified) = verified {
            frontier.set_store_identity_verified(verified);
            frontier.set_store_claimed_by_another(matches!(
                verdict,
                Verdict::Foreign | Verdict::ForeignUnprobed
            ));
        }
        metrics.set_object_store_identity_verified(frontier.store_identity_verified());
        metrics.set_object_store_unreachable(verdict == Verdict::Unreachable);
        let root = self.layout.root();
        let missing_claimer = claimer.filter(|_| verdict == Verdict::Missing && !store_data);
        let same_claimer =
            mem::replace(&mut self.reported_missing_claimer, missing_claimer) == missing_claimer;
        if was == Some(verdict) && same_claimer {
            debug!(root, ?check, "store identity check");
            return delay;
        }
        let cluster_uid = format!("{cluster_uid:032x}");
        match check {
            IdentityCheck::Verified { claimed } => info!(
                root,
                cluster_uid,
                claimed,
                "the object store root belongs to this cluster, so this node runs its uploads and \
                 object deletes"
            ),
            IdentityCheck::Missing if store_data => error!(
                root,
                cluster_uid,
                "the store identity object is missing, and no node claims the root again once a \
                 topic keeps data in the store. This node runs no uploads or object deletes until an operator \
                 restores the object with this cluster_uid, as the server README describes"
            ),
            IdentityCheck::Missing => log_unclaimed_root(root, &cluster_uid, claimer, was_verified),
            IdentityCheck::Foreign(found) => error!(
                root,
                cluster_uid,
                found = found.map(|uid| format!("{uid:032x}")),
                "the store identity object names another cluster, an earlier lifetime of this \
                 one, or no cluster at all, so this node uploads, deletes and reads nothing \
                 under the root. The server README says what to do"
            ),
            IdentityCheck::Unreachable(error) => warn!(
                root,
                %error,
                "the object store does not answer the identity check, so \
                 object_store_unreachable is raised until it does"
            ),
            IdentityCheck::Refused(error) => error!(
                root,
                %error,
                "the identity check failed in a way that only an operator can fix, so this node \
                 runs no uploads or object deletes"
            ),
            IdentityCheck::NoConditionalWrites(error) => error!(
                root,
                %error,
                "the object store failed the conditional operation probe. This node runs no \
                 uploads or object deletes. Check tiered_storage.backend and tiered_storage.endpoint"
            ),
            IdentityCheck::ForeignUnprobed { found, error } => error!(
                root,
                cluster_uid,
                found = format!("{found:032x}"),
                %error,
                "the store identity object names the cluster recover_cluster_uid retires, but the \
                 conditional-write probe before the recovery writes its record did not pass, so the \
                 recovery waits. This node uploads, deletes and reads nothing under the root"
            ),
        }
        delay
    }
}

impl IdentityCheck {
    /// Claim the root for `cluster_uid` when `claim` allows it, then read the
    /// identity back. When it names this cluster and `check_writes` names a
    /// replica, also check that the store decides conditional puts and
    /// deletes, under the probe key of that replica. When it names the
    /// cluster `recover` would retire, probe under this successor's recovery
    /// key instead, before the recovery writes its record.
    ///
    /// The claim and the read wait at most `timeout` together, and each probe
    /// as long again, so a probe that gets no answer keeps the foreign owner
    /// that the read found.
    async fn run<S: ObjectStore>(
        store: &S,
        layout: &KeyLayout,
        cluster_uid: u128,
        claim: bool,
        check_writes: Option<u8>,
        recover: Option<u128>,
        timeout: Duration,
    ) -> Self {
        let identity = StoreIdentity { cluster_uid };
        let read = async {
            let claimed = claim && identity.claim(store, layout).await?;
            StoreIdentity::read(store, layout)
                .await
                .map(|read| (claimed, read))
        };
        let (claimed, read) = match compio::time::timeout(timeout, read).await {
            Ok(Ok(read)) => read,
            Ok(Err(error)) => return Self::failed(error),
            Err(_) => return Self::Unreachable(no_answer("the store identity check", timeout)),
        };
        match read {
            IdentityRead::Found(found) if found == identity => match check_writes {
                Some(replica_id) => {
                    let writes = check_conditional_writes(store, layout, replica_id);
                    match compio::time::timeout(timeout, writes).await {
                        Ok(Ok(())) => Self::Verified { claimed },
                        Ok(Err(error @ ObjectStoreError::Unsupported(_))) => {
                            Self::NoConditionalWrites(error)
                        }
                        Ok(Err(error)) => Self::failed(error),
                        Err(_) => Self::Unreachable(no_answer(
                            "the conditional-write probe of the store identity check",
                            timeout,
                        )),
                    }
                }
                None => Self::Verified { claimed },
            },
            // A configured recovery writes its create-only record over this
            // foreign root next, but only when the root names the cluster it
            // retires. The claim that would otherwise probe does not run on a
            // root a topic keeps data under, so probe here, under a key that
            // names this successor: a store that does not decide conditional
            // puts cannot fence a second recovery of the retired cluster. A
            // probe that fails or gets no answer keeps the root foreign and
            // makes the recovery wait, so the record never goes over an
            // unprobed store.
            IdentityRead::Found(found) => {
                let probe = check_writes.filter(|_| recover == Some(found.cluster_uid));
                let Some(replica_id) = probe else {
                    return Self::Foreign(Some(found.cluster_uid));
                };
                let writes =
                    check_conditional_writes_for_recovery(store, layout, cluster_uid, replica_id);
                let error = match compio::time::timeout(timeout, writes).await {
                    Ok(Ok(())) => return Self::Foreign(Some(found.cluster_uid)),
                    Ok(Err(error)) => error,
                    Err(_) => no_answer(
                        "the conditional-write probe before the recovery record",
                        timeout,
                    ),
                };
                Self::ForeignUnprobed {
                    found: found.cluster_uid,
                    error,
                }
            }
            IdentityRead::Invalid => Self::Foreign(None),
            IdentityRead::Missing => Self::Missing,
        }
    }

    const fn failed(error: ObjectStoreError) -> Self {
        match error.class() {
            ErrorClass::Transient => Self::Unreachable(error),
            ErrorClass::NotFound | ErrorClass::PreconditionFailed | ErrorClass::Permanent => {
                Self::Refused(error)
            }
        }
    }
}

/// The error of `what`, a step of the identity check that got no answer
/// within `timeout`.
fn no_answer(what: &str, timeout: Duration) -> ObjectStoreError {
    ObjectStoreError::Transport(format!("{what} got no answer within {timeout:?}"))
}

/// Name the node that has to claim the root, `None` while the claim passes to
/// a successor.
fn log_unclaimed_root(root: &str, cluster_uid: &str, claimer: Option<u8>, was_verified: bool) {
    let claimer = claimer.map_or_else(
        || "the successor of the store owner".to_owned(),
        |node| format!("node {node}"),
    );
    if was_verified {
        error!(
            root,
            cluster_uid,
            claimer,
            "the store identity object is gone, so this node stops its uploads and object \
             deletes until {claimer} claims the root again as the caught-up metadata primary"
        );
    } else {
        warn!(
            root,
            cluster_uid,
            claimer,
            "the object store root is unclaimed. It waits for {claimer}, which claims it while \
             it is the caught-up metadata primary. While another voter leads metadata, open \
             maintenance for that voter, restart it once its stop is reported safe, and repeat \
             until {claimer} leads. If {claimer} already claimed the root, check that every node \
             uses the same store and prefix"
        );
    }
}

/// The placement operation or metadata voter change that the recovery of
/// `retired` waits for, by its operation id. A restored partition serves
/// nothing before this cluster claims the store, so once a topic is
/// restored, a move of an evacuation, a redistribution or a replacement
/// waits for the recovery, and the recovery waits only for maintenance
/// windows and voter changes.
fn open_cluster_change(inner: &StreamsInner, retired: u128) -> Option<u64> {
    let cluster = &inner.cluster;
    let restored = restores_from(inner, retired);
    cluster
        .active_placements()
        .find(|record| {
            !restored
                || matches!(record.kind, PlacementKind::Maintain { .. })
                || matches!(
                    record.phase,
                    PlacementPhase::AwaitingMetadataMembership { include, .. } if include != 0
                )
        })
        .map(|record| record.operation_id)
        .or_else(|| {
            cluster
                .metadata_transition()
                .map(|record| record.operation_id)
        })
}

/// Whether the geo topics of the cluster that `check` found in the store wait
/// for an origin recovery: this node recovers that cluster, `retired`, or
/// holds topics restored from it. `None` when the check did not read the
/// identity object.
fn awaits_recovery(
    check: &IdentityCheck,
    retired: Option<u128>,
    streams: &Streams,
) -> Option<bool> {
    let found = match check {
        // A refusal, such as a credential the store rejects, says nothing of
        // the identity object either.
        IdentityCheck::Unreachable(_) | IdentityCheck::Refused(_) => return None,
        // The root names `found`, and only the probe before the record of the
        // recovery did not pass. A retry can get past an outage, so the
        // recovery still waits. A store that ignores a condition waits for an
        // operator, as a refused recovery does.
        IdentityCheck::ForeignUnprobed { found, error }
            if matches!(error.class(), ErrorClass::Transient) =>
        {
            Some(*found)
        }
        IdentityCheck::ForeignUnprobed { .. }
        | IdentityCheck::Foreign(_)
        | IdentityCheck::Verified { .. }
        | IdentityCheck::Missing
        | IdentityCheck::NoConditionalWrites(_) => check.foreign_uid(),
    };
    Some(found.is_some_and(|found| {
        retired == Some(found) || streams.read(|inner| restores_from(inner, found))
    }))
}

/// Whether committed metadata holds a geo topic restored by a recovery that
/// did not finish: the end of a recovery names its cluster a predecessor.
fn holds_unfinished_restore(inner: &StreamsInner) -> bool {
    inner.items.iter().any(|(_, stream)| {
        stream.topics.iter().any(|(_, topic)| {
            topic
                .recovered_from
                .is_some_and(|cluster_uid| !inner.predecessors.contains(&cluster_uid))
        })
    })
}

/// Whether committed metadata holds a geo topic restored from the store of
/// `cluster_uid`.
fn restores_from(inner: &StreamsInner, cluster_uid: u128) -> bool {
    inner.items.iter().any(|(_, stream)| {
        stream
            .topics
            .iter()
            .any(|(_, topic)| topic.recovered_from == Some(cluster_uid))
    })
}

/// Whether a check may claim the root. Only a caught-up primary knows every
/// topic that keeps data in the store. A claimer that is behind, or rebuilt
/// empty, could otherwise claim a new empty store that the other nodes never
/// see. The check after a pass only reads, and the check after any other
/// result claims again, unless `store_data` says that a topic keeps data in
/// the store: a root without the claim is then a store that lost it, or
/// another store, and never a new one.
const fn may_claim(
    claimer: bool,
    last: Option<Verdict>,
    caught_up_primary: bool,
    store_data: bool,
) -> bool {
    claimer && !matches!(last, Some(Verdict::Verified)) && caught_up_primary && !store_data
}

impl TierHandlers {
    #[expect(
        clippy::too_many_arguments,
        reason = "the constructor takes one handler per field of `TierHandlers`, so a params \
                  struct would repeat the type field by field"
    )]
    pub(crate) fn new(
        uploader: Rc<dyn SegmentUploader>,
        deleter: Rc<dyn ObjectDeleter>,
        publisher: Rc<dyn ManifestPublisher>,
        fresh_uploader: Rc<dyn FreshObjectUploader>,
        long_term_writer: Rc<dyn LongTermWriter>,
        long_term_merger: Rc<dyn LongTermMerger>,
        fresh_sweeper: Rc<dyn FreshObjectSweeper>,
        topic_objects: Rc<dyn TopicObjects>,
        store_view_reader: Rc<dyn StoreViewReader>,
        segment_verifier: Rc<dyn SegmentVerifier>,
    ) -> Self {
        Self {
            uploader,
            deleter,
            publisher,
            fresh_uploader,
            long_term_writer,
            long_term_merger,
            fresh_sweeper,
            topic_objects,
            store_view_reader,
            segment_verifier,
            held: false,
        }
    }

    /// Hand them to `shard` when its node is verified as the owner of the
    /// store, whose `cluster_uid` is `verified`, and take them back when
    /// not. A job in flight ends on the handler that started it.
    pub fn sync<B, MJ, S, SB>(&mut self, shard: &ShellShard<B, MJ, S, SB>, verified: Option<u128>)
    where
        B: ShellBus,
        SB: SuperblockStore,
    {
        // Every fresh object names the cluster that wrote it, which is the
        // one the check found in the store.
        if let Some(cluster_uid) = verified {
            shard.set_fresh_cluster_uid(cluster_uid);
        }
        let verified = verified.is_some();
        if verified == self.held {
            return;
        }
        shard.set_segment_uploader(verified.then(|| Rc::clone(&self.uploader)));
        shard.set_object_deleter(verified.then(|| Rc::clone(&self.deleter)));
        shard.set_manifest_publisher(verified.then(|| Rc::clone(&self.publisher)));
        shard.set_fresh_uploader(verified.then(|| Rc::clone(&self.fresh_uploader)));
        shard.set_long_term_writer(verified.then(|| Rc::clone(&self.long_term_writer)));
        shard.set_long_term_merger(verified.then(|| Rc::clone(&self.long_term_merger)));
        shard.set_fresh_sweeper(verified.then(|| Rc::clone(&self.fresh_sweeper)));
        shard.set_topic_objects(verified.then(|| Rc::clone(&self.topic_objects)));
        shard.set_store_view_reader(verified.then(|| Rc::clone(&self.store_view_reader)));
        shard.set_segment_verifier(verified.then(|| Rc::clone(&self.segment_verifier)));
        shard.set_peer_copy_writes(verified);
        self.held = verified;
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]
mod tests {
    use super::test_stores::{IgnoresCondition, IgnoresIfMatch};
    use super::*;
    use crate::dispatch::test_support::{SpyBus, prepare_message, test_shard};
    use crate::shell::{ServerMetadata, ServerMuxStateMachine};
    use bytes::Bytes;
    use configs::geo::GeoConfig;
    use configs::server::ServerConfig;
    use consensus::{LocalPipeline, VsrConsensus};
    use futures::executor::block_on;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::cluster::{
        ManageClusterRequest, ManageClusterResolvedRequest, WireClusterAction,
    };
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{Operation, WireEncode, WireIdentifier, WireName, WireOptions};
    use iggy_common::{IggyByteSize, StorageIncarnation};
    use iggy_object_store::{
        DeleteOutcome, FsStore, InlineTierExecutor, ListPage, ListRequest, MemoryStore, ObjectMeta,
        ObjectRange, PutBody, PutMode, PutOptions, PutOutcome, RecordingStore, StoreCall,
    };
    use message_bus::IggyMessageBus;
    use metadata::stm::shadow::{ShadowStream, ShadowTopicRequest, ShadowTopicTarget};
    use metadata::stm::snapshot::Snapshotable;
    use metadata::stm::{StateHandler, StateMachine as _};
    use partitions::{
        ExecutorDeleter, ExecutorFreshSweeper, ExecutorFreshUploader, ExecutorLongTermMerger,
        ExecutorLongTermWriter, ExecutorManifestPublisher, ExecutorSegmentVerifier,
        ExecutorStoreViewReader, ExecutorTopicObjects, ExecutorUploader, IggyPartitions,
        PartitionPathLayout, PartitionsConfig,
    };
    use server_common::sharding::{METADATA_GROUP, ShardId};
    use shard::shards_table::PapayaShardsTable;
    use shard::{PartitionConsensusConfig, ReplicaTopology, ShardIdentity};
    use std::future::{Future, pending, ready};
    use std::ops::Range;
    use std::sync::Arc;

    const OURS: u128 = 0x0123_4567_89ab_cdef_0011_2233_4455_6677;
    const ROSTER: u32 = 0b111;
    const THEIRS: u128 = 7;
    /// A cluster no configured recovery retires.
    const UNRELATED: u128 = 9;

    fn layout() -> KeyLayout {
        KeyLayout::new("iggy").unwrap()
    }

    /// The stream and the one-partition topic that a recovery of
    /// `cluster_uid` restores.
    fn restore_requests(cluster_uid: u128) -> [ShadowTopicRequest; 2] {
        let source = ShadowStream {
            origin: "dc-a".to_owned(),
            cluster_uid,
            stream_id: 0,
        };
        [
            ShadowTopicRequest::RestoreStream {
                source: source.clone(),
                name: WireName::new("orders").unwrap(),
            },
            ShadowTopicRequest::RestoreTopic {
                target: ShadowTopicTarget {
                    stream_id: 0,
                    source,
                    topic_id: 0,
                    created_revision: 5,
                },
                create: Box::new(CreateTopicWithAssignmentsRequest {
                    request: CreateTopicRequest {
                        stream_id: WireIdentifier::numeric(0),
                        partitions_count: 1,
                        name: WireName::new("payments").unwrap(),
                        options: WireOptions::empty(),
                    },
                    derived_options: WireOptions::empty(),
                    partitions: vec![CreatedPartitionAssignment {
                        partition_id: 0,
                        consensus_group_id: 1,
                        initial_view: 0,
                        members: Vec::new(),
                    }],
                    initial_segments_count: 1,
                }),
            },
        ]
    }

    /// The timeout of the checks that [`check`] and [`recovering_check`] run.
    const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

    fn check(store: &impl ObjectStore, cluster_uid: u128, claim: bool) -> IdentityCheck {
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(IdentityCheck::run(
                store,
                &layout(),
                cluster_uid,
                claim,
                Some(0),
                None,
                CHECK_TIMEOUT,
            ))
    }

    /// A check of a replica 0 that a recovery of `THEIRS` is configured for.
    fn recovering_check(store: &impl ObjectStore, cluster_uid: u128, claim: bool) -> IdentityCheck {
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(IdentityCheck::run(
                store,
                &layout(),
                cluster_uid,
                claim,
                Some(0),
                Some(THEIRS),
                CHECK_TIMEOUT,
            ))
    }

    fn found(store: &impl ObjectStore) -> IdentityRead {
        block_on(StoreIdentity::read(store, &layout())).unwrap()
    }

    /// A store whose every call fails with the error that its function makes.
    struct FailingStore(fn() -> ObjectStoreError);

    impl ObjectStore for FailingStore {
        fn put(
            &self,
            _: &str,
            _: PutBody,
            _: &PutOptions,
        ) -> impl Future<Output = Result<PutOutcome, ObjectStoreError>> {
            ready(Err((self.0)()))
        }

        fn get_range(
            &self,
            _: &str,
            _: Range<u64>,
        ) -> impl Future<Output = Result<ObjectRange, ObjectStoreError>> {
            ready(Err((self.0)()))
        }

        fn head(&self, _: &str) -> impl Future<Output = Result<ObjectMeta, ObjectStoreError>> {
            ready(Err((self.0)()))
        }

        fn delete(
            &self,
            _: &[String],
        ) -> impl Future<Output = Result<DeleteOutcome, ObjectStoreError>> {
            ready(Err((self.0)()))
        }

        fn list(
            &self,
            _: &ListRequest<'_>,
        ) -> impl Future<Output = Result<ListPage, ObjectStoreError>> {
            ready(Err((self.0)()))
        }
    }

    /// A store that never answers.
    struct SilentStore;

    impl ObjectStore for SilentStore {
        fn put(
            &self,
            _: &str,
            _: PutBody,
            _: &PutOptions,
        ) -> impl Future<Output = Result<PutOutcome, ObjectStoreError>> {
            pending()
        }

        fn get_range(
            &self,
            _: &str,
            _: Range<u64>,
        ) -> impl Future<Output = Result<ObjectRange, ObjectStoreError>> {
            pending()
        }

        fn head(&self, _: &str) -> impl Future<Output = Result<ObjectMeta, ObjectStoreError>> {
            pending()
        }

        fn delete(
            &self,
            _: &[String],
        ) -> impl Future<Output = Result<DeleteOutcome, ObjectStoreError>> {
            pending()
        }

        fn list(
            &self,
            _: &ListRequest<'_>,
        ) -> impl Future<Output = Result<ListPage, ObjectStoreError>> {
            pending()
        }
    }

    /// A store that answers every read and never answers a put, as one whose
    /// writes stall.
    struct SilentPuts(MemoryStore);

    impl ObjectStore for SilentPuts {
        fn put(
            &self,
            _: &str,
            _: PutBody,
            _: &PutOptions,
        ) -> impl Future<Output = Result<PutOutcome, ObjectStoreError>> {
            pending()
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

    #[test]
    fn given_each_node_state_when_deciding_to_claim_should_claim_only_as_replica_0_primary() {
        // (row, claimer, last check, caught-up primary, data in the store, claims)
        for (row, claimer, last, primary, store_data, claims) in [
            ("replica 1", false, None, true, false, false),
            ("replica 0 as backup", true, None, false, false, false),
            (
                "replica 0 primary with a topic that keeps data in the store",
                true,
                None,
                true,
                true,
                false,
            ),
            (
                "replica 0 primary after a missing claim, with data in the store",
                true,
                Some(Verdict::Missing),
                true,
                true,
                false,
            ),
            (
                "replica 0 primary after a pass",
                true,
                Some(Verdict::Verified),
                true,
                false,
                false,
            ),
            (
                "replica 0 primary at its first check",
                true,
                None,
                true,
                false,
                true,
            ),
            (
                "replica 0 primary after a missing claim",
                true,
                Some(Verdict::Missing),
                true,
                false,
                true,
            ),
            (
                "replica 0 primary after an outage",
                true,
                Some(Verdict::Unreachable),
                true,
                false,
                true,
            ),
        ] {
            assert_eq!(
                may_claim(claimer, last, primary, store_data),
                claims,
                "{row}"
            );
        }
    }

    #[compio::test]
    async fn given_store_that_never_answers_when_checking_should_give_up_at_the_timeout() {
        let checker = IdentityChecker::new(
            SilentStore,
            layout(),
            0,
            ROSTER,
            Duration::from_millis(10),
            None,
        );

        for claim in [false, true] {
            assert!(matches!(
                checker.check(OURS, claim, None).await,
                IdentityCheck::Unreachable(ObjectStoreError::Transport(_))
            ));
        }
    }

    #[compio::test]
    async fn given_check_changes_when_syncing_should_give_and_take_the_handlers() {
        let bus = SpyBus::default();
        let shard = test_shard(&bus, 0, 1, 1);
        let mut handlers = TierHandlers::new(
            Rc::new(ExecutorUploader::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorDeleter::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorManifestPublisher::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorFreshUploader::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorLongTermWriter::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorLongTermMerger::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorFreshSweeper::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorTopicObjects::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorStoreViewReader::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            Rc::new(ExecutorSegmentVerifier::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
        );
        let held = |handlers: &mut TierHandlers, verified: bool| {
            handlers.sync(&shard, verified.then_some(OURS));
            [
                shard.segment_uploader().is_some(),
                shard.object_deleter().is_some(),
                shard.manifest_publisher().is_some(),
                shard.fresh_uploader().is_some(),
                shard.long_term_writer().is_some(),
                shard.long_term_merger().is_some(),
                shard.fresh_sweeper().is_some(),
                shard.topic_objects().is_some(),
                shard.store_view_reader().is_some(),
                shard.segment_verifier().is_some(),
            ]
        };

        assert_eq!(held(&mut handlers, false), [false; 10]);
        assert_eq!(shard.fresh_cluster_uid(), 0);
        assert_eq!(held(&mut handlers, true), [true; 10]);
        assert_eq!(
            shard.fresh_cluster_uid(),
            OURS,
            "fresh objects name the cluster the check verified"
        );
        assert_eq!(held(&mut handlers, true), [true; 10]);
        assert_eq!(held(&mut handlers, false), [false; 10]);
        assert_eq!(held(&mut handlers, true), [true; 10]);
    }

    #[test]
    fn given_free_root_when_replica_0_checks_should_claim_it_and_verify() {
        let store = MemoryStore::new();

        assert!(matches!(
            check(&store, OURS, true),
            IdentityCheck::Verified { claimed: true }
        ));
        assert_eq!(store.keys(), vec![layout().identity_key()]);
        assert!(matches!(
            check(&store, OURS, true),
            IdentityCheck::Verified { claimed: false }
        ));
    }

    #[test]
    fn given_free_root_when_another_node_checks_should_find_no_claim_and_write_nothing() {
        let store = MemoryStore::new();

        assert!(matches!(check(&store, OURS, false), IdentityCheck::Missing));
        assert!(store.is_empty());
    }

    #[test]
    fn given_root_of_another_cluster_when_replica_0_checks_should_refuse_and_write_nothing() {
        let store = MemoryStore::new();
        let theirs = StoreIdentity {
            cluster_uid: THEIRS,
        };
        assert!(block_on(theirs.claim(&store, &layout())).unwrap());

        assert!(matches!(
            check(&store, OURS, true),
            IdentityCheck::Foreign(Some(THEIRS))
        ));
        assert_eq!(store.keys(), vec![layout().identity_key()]);
        assert_eq!(found(&store), IdentityRead::Found(theirs));
    }

    #[test]
    fn given_object_that_no_cluster_wrote_when_checking_should_treat_root_as_foreign() {
        let store = MemoryStore::new();
        block_on(store.put(
            &layout().identity_key(),
            PutBody::from_bytes(Bytes::from_static(b"not an identity")),
            &PutOptions::default(),
        ))
        .unwrap();

        assert!(matches!(
            check(&store, OURS, true),
            IdentityCheck::Foreign(None)
        ));
    }

    #[test]
    fn given_store_errors_when_checking_should_tell_an_outage_from_a_refusal() {
        let unreachable = FailingStore(|| ObjectStoreError::Transport("refused".to_owned()));
        let no_bucket = FailingStore(|| ObjectStoreError::BucketNotFound("segments".to_owned()));
        let no_access = FailingStore(|| ObjectStoreError::Auth("denied".to_owned()));

        for claim in [false, true] {
            assert!(matches!(
                check(&unreachable, OURS, claim),
                IdentityCheck::Unreachable(_)
            ));
            assert!(matches!(
                check(&no_bucket, OURS, claim),
                IdentityCheck::Refused(_)
            ));
            assert!(matches!(
                check(&no_access, OURS, claim),
                IdentityCheck::Refused(_)
            ));
        }
    }

    #[test]
    fn given_store_that_ignores_conditional_creates_when_checking_should_refuse_it() {
        let store = IgnoresCondition(MemoryStore::new());

        let claimed = check(&store, OURS, true);
        let found = check(&store, OURS, false);

        assert!(
            matches!(
                &claimed,
                IdentityCheck::NoConditionalWrites(ObjectStoreError::Unsupported(_))
            ),
            "{claimed:?}"
        );
        assert!(
            matches!(&found, IdentityCheck::NoConditionalWrites(_)),
            "{found:?}"
        );
        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Found(StoreIdentity { cluster_uid: OURS })
        );
    }

    /// A store that decides `If-None-Match` and ignores `If-Match`, as some
    /// S3-compatible stores do, fails the check as one that ignores both:
    /// the manifests of tiered and geo partitions rely on `If-Match`.
    #[test]
    fn given_store_that_ignores_if_match_when_checking_should_refuse_it() {
        let store = IgnoresIfMatch(MemoryStore::new());

        let claimed = check(&store, OURS, true);
        let found = check(&store, OURS, false);

        for result in [&claimed, &found] {
            assert!(
                matches!(
                    result,
                    IdentityCheck::NoConditionalWrites(ObjectStoreError::Unsupported(reason))
                        if reason.contains("If-Match")
                ),
                "{result:?}"
            );
        }
        assert_eq!(
            block_on(StoreIdentity::read(&store, &layout())).unwrap(),
            IdentityRead::Found(StoreIdentity { cluster_uid: OURS })
        );
    }

    /// A replica 0 that a recovery is configured for probes conditional
    /// writes before it recovers a foreign root: a store that ignores the
    /// condition stops the recovery before it writes its create-only record,
    /// which the claim that would otherwise probe never reaches on a root a
    /// topic keeps data under. The root stays foreign, so the fence against a
    /// second recovery stands and the primary creates no shadow stream.
    #[test]
    fn given_store_that_ignores_creates_when_a_recovery_checks_a_foreign_root_should_refuse_it() {
        let store = IgnoresCondition(MemoryStore::new());
        assert!(
            block_on(
                StoreIdentity {
                    cluster_uid: THEIRS
                }
                .claim(&store, &layout())
            )
            .unwrap()
        );

        let recovering = recovering_check(&store, OURS, false);
        let plain = check(&store, OURS, false);

        assert!(
            matches!(
                &recovering,
                IdentityCheck::ForeignUnprobed {
                    found: THEIRS,
                    error: ObjectStoreError::Unsupported(_)
                }
            ),
            "{recovering:?}"
        );
        // The probe failure keeps the root foreign, so the recovery does not
        // run yet.
        assert_eq!(recovering.foreign_uid(), None);
        // Without a recovery the foreign root is reported without a probe, so
        // the check writes nothing over it.
        assert!(
            matches!(plain, IdentityCheck::Foreign(Some(THEIRS))),
            "{plain:?}"
        );
    }

    /// A recovery check preserves foreign ownership when the probe fails, so
    /// `record` keeps `store_claimed_by_another` set and the primary creates no
    /// shadow stream over the foreign root.
    #[test]
    fn given_a_probe_failure_on_a_foreign_root_when_recording_should_keep_it_claimed_by_another() {
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();
        let unprobed = || IdentityCheck::ForeignUnprobed {
            found: THEIRS,
            error: ObjectStoreError::Unsupported("conditional creates".to_owned()),
        };

        let delay = checker.record(unprobed(), OURS, false, Some(0), &frontier, &metrics);

        assert_eq!(delay, RECHECK_INTERVAL);
        assert!(
            frontier.store_claimed_by_another(),
            "a foreign root whose probe failed stays claimed by another cluster"
        );
        assert!(!frontier.store_identity_verified());
        // A transient probe failure retries soon instead.
        let outage = IdentityCheck::ForeignUnprobed {
            found: THEIRS,
            error: ObjectStoreError::Transport("timed out".to_owned()),
        };
        assert_eq!(
            checker.record(outage, OURS, false, Some(0), &frontier, &metrics),
            RETRY_INTERVAL
        );
        assert!(frontier.store_claimed_by_another());
    }

    /// The identity read of a recovery check finds the cluster the recovery
    /// retires, and the probe before its record gets no answer. The check
    /// keeps the foreign owner that the read found, so the root stays claimed
    /// by another cluster from the first check on and the next check comes
    /// soon.
    #[compio::test]
    async fn given_a_probe_that_gets_no_answer_when_a_recovery_checks_a_foreign_root_should_keep_it_foreign()
     {
        let store = MemoryStore::new();
        assert!(
            StoreIdentity {
                cluster_uid: THEIRS
            }
            .claim(&store, &layout())
            .await
            .unwrap()
        );
        let mut checker = IdentityChecker::new(
            SilentPuts(store),
            layout(),
            0,
            ROSTER,
            Duration::from_millis(10),
            None,
        );
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();

        let check = checker.check(OURS, false, Some(THEIRS)).await;

        assert!(
            matches!(
                &check,
                IdentityCheck::ForeignUnprobed {
                    found: THEIRS,
                    error: ObjectStoreError::Transport(_)
                }
            ),
            "{check:?}"
        );
        assert_eq!(
            checker.record(check, OURS, false, Some(0), &frontier, &metrics),
            RETRY_INTERVAL
        );
        assert!(frontier.store_claimed_by_another());
    }

    /// A probe failure after a check that found the root foreign without a
    /// probe, as before replica 0 became the primary, is a verdict of its
    /// own, so `record` logs it. Both keep the root claimed by another
    /// cluster.
    #[test]
    fn given_a_foreign_root_when_its_probe_then_fails_should_record_a_verdict_of_its_own() {
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();

        let _: Duration = checker.record(
            IdentityCheck::Foreign(Some(THEIRS)),
            OURS,
            false,
            Some(0),
            &frontier,
            &metrics,
        );
        assert_eq!(checker.last, Some(Verdict::Foreign));
        assert!(frontier.store_claimed_by_another());

        let unprobed = IdentityCheck::ForeignUnprobed {
            found: THEIRS,
            error: ObjectStoreError::Unsupported("conditional creates".to_owned()),
        };
        let _: Duration = checker.record(unprobed, OURS, false, Some(0), &frontier, &metrics);
        assert_eq!(checker.last, Some(Verdict::ForeignUnprobed));
        assert!(frontier.store_claimed_by_another());
        assert!(!frontier.store_identity_verified());
    }

    /// A probe on a foreign root runs only when it names the cluster a
    /// configured recovery would retire, so an unrelated cluster's root costs
    /// no probe writes.
    #[test]
    fn given_an_unrelated_foreign_root_when_a_recovery_checks_should_not_probe_it() {
        let store = IgnoresCondition(MemoryStore::new());
        block_on(
            StoreIdentity {
                cluster_uid: UNRELATED,
            }
            .claim(&store, &layout()),
        )
        .unwrap();

        let recovering = recovering_check(&store, OURS, false);

        // The recovery retires THEIRS, so an UNRELATED root is reported foreign
        // without a probe, even on a store that ignores the condition.
        assert!(
            matches!(recovering, IdentityCheck::Foreign(Some(UNRELATED))),
            "{recovering:?}"
        );
    }

    /// On a store that decides the condition, the same recovery check reports
    /// the foreign root so the recovery runs, and the probe leaves no object.
    #[test]
    fn given_store_that_decides_creates_when_a_recovery_checks_a_foreign_root_should_report_it() {
        let store = MemoryStore::new();
        assert!(
            block_on(
                StoreIdentity {
                    cluster_uid: THEIRS
                }
                .claim(&store, &layout())
            )
            .unwrap()
        );

        let recovering = recovering_check(&store, OURS, false);

        assert!(
            matches!(recovering, IdentityCheck::Foreign(Some(THEIRS))),
            "{recovering:?}"
        );
        assert_eq!(store.keys(), vec![layout().identity_key()]);
    }

    #[test]
    fn given_no_conditional_writes_when_recording_should_refuse_uploads_and_check_them_again() {
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();
        checker.record(
            IdentityCheck::Verified { claimed: false },
            OURS,
            false,
            Some(0),
            &frontier,
            &metrics,
        );
        let ignored = || {
            IdentityCheck::NoConditionalWrites(ObjectStoreError::Unsupported(
                "conditional creates".to_owned(),
            ))
        };
        let mut fresh = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            None,
        );

        let delay = fresh.record(ignored(), OURS, false, Some(0), &frontier, &metrics);

        assert_eq!(delay, RECHECK_INTERVAL);
        assert!(!frontier.store_identity_verified());
        assert!(!frontier.store_claimed_by_another());
        assert!(!fresh.conditional_writes_checked);
        assert!(checker.conditional_writes_checked);
    }

    /// The check sends its conditional puts until the store decides them,
    /// and never again after that.
    #[compio::test]
    async fn given_a_passed_check_when_checking_again_should_send_no_more_conditional_puts() {
        let store = RecordingStore::new(MemoryStore::new());
        let calls = store.calls();
        let mut checker =
            IdentityChecker::new(store, layout(), 0, ROSTER, Duration::from_secs(5), None);
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();
        let puts = || {
            calls
                .mutations()
                .into_iter()
                .filter(|call| {
                    matches!(
                        call,
                        StoreCall::Put {
                            mode: PutMode::IfAbsent | PutMode::IfMatch(_),
                            ..
                        }
                    )
                })
                .count()
        };

        let first = checker.check(OURS, true, None).await;
        assert!(
            matches!(first, IdentityCheck::Verified { claimed: true }),
            "{first:?}"
        );
        assert_eq!(
            puts(),
            5,
            "the claim, the two creates of the check and its two replaces"
        );
        checker.record(first, OURS, false, Some(0), &frontier, &metrics);
        let second = checker.check(OURS, false, None).await;

        assert!(
            matches!(second, IdentityCheck::Verified { claimed: false }),
            "{second:?}"
        );
        assert_eq!(puts(), 5);
    }

    /// Two nodes that each keep an `fs` directory at the same path look alike
    /// in their configuration. Only replica 0 claims, so the other node finds
    /// no claim in its own directory.
    #[compio::test]
    async fn given_per_node_fs_directories_when_checking_should_tell_the_stores_apart() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let replica_0 = FsStore::new(first.path());
        let replica_1 = FsStore::new(second.path());
        let shared = FsStore::new(first.path());

        assert!(matches!(
            IdentityCheck::run(
                &replica_0,
                &layout(),
                OURS,
                true,
                Some(0),
                None,
                CHECK_TIMEOUT
            )
            .await,
            IdentityCheck::Verified { claimed: true }
        ));
        assert!(matches!(
            IdentityCheck::run(
                &replica_1,
                &layout(),
                OURS,
                false,
                Some(1),
                None,
                CHECK_TIMEOUT
            )
            .await,
            IdentityCheck::Missing
        ));
        assert!(matches!(
            IdentityCheck::run(
                &shared,
                &layout(),
                OURS,
                false,
                Some(1),
                None,
                CHECK_TIMEOUT
            )
            .await,
            IdentityCheck::Verified { claimed: false }
        ));
    }

    #[test]
    fn given_each_check_when_deciding_whether_a_recovery_waits_should_follow_the_retired_cluster_and_its_restores()
     {
        let bus = SpyBus::default();
        let shard = test_shard(&bus, 1, 3, 1);
        let mux_stm = &shard.plane.metadata().mux_stm;
        let streams = mux_stm.streams();
        let theirs = IdentityCheck::Foreign(Some(THEIRS));
        let outage = IdentityCheck::Unreachable(ObjectStoreError::Transport("down".to_owned()));

        assert_eq!(awaits_recovery(&theirs, Some(THEIRS), streams), Some(true));
        assert_eq!(awaits_recovery(&theirs, Some(OURS), streams), Some(false));
        assert_eq!(awaits_recovery(&theirs, None, streams), Some(false));
        assert_eq!(
            awaits_recovery(&IdentityCheck::Missing, Some(THEIRS), streams),
            Some(false)
        );
        assert_eq!(awaits_recovery(&outage, Some(THEIRS), streams), None);
        for (request, id) in restore_requests(THEIRS).iter().zip(1..) {
            mux_stm
                .update(prepare_message(
                    Operation::ShadowTopic,
                    1,
                    id,
                    &request.to_bytes(),
                ))
                .unwrap();
        }
        assert_eq!(
            awaits_recovery(&theirs, None, streams),
            Some(true),
            "a node holding restored topics waits for the claimer too"
        );
    }

    /// A probe outage on the root of the retired cluster keeps cluster changes
    /// held off while the recovery waits, and a store that ignores a
    /// condition admits them again, as a refused recovery does.
    #[test]
    fn given_a_failed_probe_of_the_retired_root_when_deciding_whether_a_recovery_waits_should_wait_through_an_outage_only()
     {
        let bus = SpyBus::default();
        let shard = test_shard(&bus, 1, 3, 1);
        let streams = shard.plane.metadata().mux_stm.streams();
        let unprobed = |error| IdentityCheck::ForeignUnprobed {
            found: THEIRS,
            error,
        };
        let outage = unprobed(ObjectStoreError::Transport("timed out".to_owned()));
        let ignored = unprobed(ObjectStoreError::Unsupported(
            "conditional creates".to_owned(),
        ));

        assert_eq!(awaits_recovery(&outage, Some(THEIRS), streams), Some(true));
        assert_eq!(awaits_recovery(&outage, Some(OURS), streams), Some(false));
        assert_eq!(
            awaits_recovery(&ignored, Some(THEIRS), streams),
            Some(false)
        );
    }

    /// The recovery that `[geo] recover_cluster_uid` asks for on every node.
    fn recovery_of(cluster_uid: u128) -> OriginRecovery {
        OriginRecovery::from_config(&GeoConfig {
            origin: "dc-a".to_owned(),
            recover_cluster_uid: format!("{cluster_uid:032x}"),
            ..GeoConfig::default()
        })
        .unwrap()
    }

    /// Shard 0 of a one-node cluster, as a server runs it.
    fn server_shard() -> Rc<ServerShard> {
        let bus = Rc::new(IggyMessageBus::new(0));
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            METADATA_GROUP,
            Rc::clone(&bus),
            LocalPipeline::new(),
        );
        consensus.init();
        let metadata = ServerMetadata::new(
            Some(consensus),
            None,
            None,
            None,
            ServerMuxStateMachine::default(),
            None,
        );
        let config = ServerConfig::default();
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: iggy_common::DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
                size_of_messages_required_to_save: IggyByteSize::from(
                    iggy_common::DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
                ),
                disk_io: config.partition.disk_io,
                validate_checksum: config.partition.validate_checksum,
                segment_size: IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
                preallocate_segments: iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        Rc::new(ServerShard::without_inbox(
            ShardIdentity::new(0, "store-identity-test".to_owned()),
            Rc::clone(&bus),
            metadata,
            partitions,
            PapayaShardsTable::new(),
            PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus),
        ))
    }

    /// Apply a maintenance window for `node`, which takes operation id 1, the
    /// op of every prepare here.
    fn open_maintenance(shard: &ServerShard, node: u8) {
        let mux_stm = &shard.plane.metadata().mux_stm;
        let maintenance = ManageClusterResolvedRequest {
            static_roster: ROSTER,
            request: ManageClusterRequest {
                request_id: 9,
                expected_revision: mux_stm.streams().read(|inner| inner.cluster.revision),
                action: WireClusterAction::MaintainNode { node },
            },
        };
        let reply = mux_stm
            .update(prepare_message(
                Operation::ManageClusterResolved,
                1,
                10,
                &maintenance.to_bytes(),
            ))
            .unwrap();
        assert_eq!(reply.code, 0, "{reply:?}");
    }

    fn restore(shard: &ServerShard, cluster_uid: u128) {
        let mux_stm = &shard.plane.metadata().mux_stm;
        for (request, op) in restore_requests(cluster_uid).iter().zip(1..) {
            mux_stm
                .update(prepare_message(
                    Operation::ShadowTopic,
                    1,
                    op,
                    &request.to_bytes(),
                ))
                .unwrap();
        }
    }

    #[compio::test]
    async fn given_an_open_maintenance_window_when_the_recovery_would_start_should_wait_without_reading_the_store()
     {
        let shard = server_shard();
        open_maintenance(&shard, 2);
        let store = RecordingStore::new(MemoryStore::new());
        let calls = store.calls();
        let mut checker = IdentityChecker::new(
            store,
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            Some(recovery_of(THEIRS)),
        );

        for _ in 0..2 {
            assert_eq!(
                checker.recover(&shard, OURS).await,
                RecoveryOutcome::Waiting
            );
        }

        assert_eq!(checker.reported_wait, Some(RecoveryWait::Operation(1)));
        assert!(calls.all().is_empty(), "{:?}", calls.all());
    }

    #[test]
    fn given_restored_topics_when_choosing_what_the_recovery_waits_for_should_pass_over_moves() {
        let restored = server_shard();
        let fresh = server_shard();
        restore(&restored, THEIRS);
        open_maintenance(&restored, 2);
        open_maintenance(&fresh, 2);
        let as_evacuation = |shard: &ServerShard| {
            let mut inner = shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(StreamsInner::clone);
            let record = inner.cluster.placements.get_mut(&1).unwrap();
            record.kind = PlacementKind::Evacuate {
                node: 2,
                incarnation: StorageIncarnation::from(0x12_u128),
            };
            inner
        };
        let waits_for = |shard: &ServerShard| {
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|inner| open_cluster_change(inner, THEIRS))
        };

        assert_eq!(waits_for(&restored), Some(1), "a window holds it off");
        assert_eq!(waits_for(&fresh), Some(1));
        assert_eq!(
            open_cluster_change(&as_evacuation(&restored), THEIRS),
            None,
            "the moves of an evacuation wait for the recovery"
        );
        assert_eq!(
            open_cluster_change(&as_evacuation(&fresh), THEIRS),
            Some(1),
            "before a restore an evacuation can end"
        );
    }

    #[test]
    fn given_a_recovery_mark_when_a_check_cannot_read_the_identity_should_keep_it() {
        let bus = SpyBus::default();
        let shard = test_shard(&bus, 0, 3, 1);
        let streams = shard.plane.metadata().mux_stm.streams();
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            Some(recovery_of(THEIRS)),
        );
        let unread = || {
            [
                IdentityCheck::Unreachable(ObjectStoreError::Transport("down".to_owned())),
                IdentityCheck::Refused(ObjectStoreError::Auth("denied".to_owned())),
            ]
        };

        checker.mark_recovery(&IdentityCheck::Foreign(Some(THEIRS)), streams, &frontier);
        assert!(frontier.origin_recovery_pending());
        for check in unread() {
            checker.mark_recovery(&check, streams, &frontier);
            assert!(frontier.origin_recovery_pending(), "{check:?}");
        }
        checker.mark_recovery(
            &IdentityCheck::Verified { claimed: false },
            streams,
            &frontier,
        );
        assert!(!frontier.origin_recovery_pending());
        for check in unread() {
            checker.mark_recovery(&check, streams, &frontier);
            assert!(!frontier.origin_recovery_pending(), "{check:?}");
        }
    }

    #[test]
    fn given_a_recovery_that_failed_for_good_when_marking_should_wait_only_for_its_restored_topics()
    {
        let shard = server_shard();
        let mux_stm = &shard.plane.metadata().mux_stm;
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            Some(recovery_of(THEIRS)),
        );
        checker.recovery_refused = true;
        let theirs = IdentityCheck::Foreign(Some(THEIRS));

        checker.mark_recovery(&theirs, mux_stm.streams(), &frontier);
        assert!(!frontier.origin_recovery_pending());

        restore(&shard, THEIRS);
        checker.mark_recovery(&theirs, mux_stm.streams(), &frontier);
        assert!(frontier.origin_recovery_pending());
    }

    #[compio::test]
    async fn given_a_refused_recovery_when_retrying_recover_should_mark_origin_recovery_pending_while_running()
     {
        struct ObserveFrontier {
            inner: MemoryStore,
            frontier: std::sync::Arc<AppliedFrontier>,
            saw_pending: Rc<std::cell::Cell<bool>>,
            saw_running: Rc<std::cell::Cell<bool>>,
        }

        impl ObjectStore for ObserveFrontier {
            async fn put(
                &self,
                key: &str,
                body: iggy_object_store::PutBody,
                options: &PutOptions,
            ) -> Result<iggy_object_store::PutOutcome, ObjectStoreError> {
                self.inner.put(key, body, options).await
            }

            async fn get_range(
                &self,
                key: &str,
                range: std::ops::Range<u64>,
            ) -> Result<iggy_object_store::ObjectRange, ObjectStoreError> {
                self.inner.get_range(key, range).await
            }

            async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
                self.inner.head(key).await
            }

            async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
                self.inner.delete(keys).await
            }

            async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
                self.saw_pending
                    .set(self.frontier.origin_recovery_pending());
                self.saw_running
                    .set(self.frontier.origin_recovery_running());
                self.inner.list(request).await
            }
        }

        let shard = server_shard();
        let frontier = std::sync::Arc::clone(shard.plane.metadata().applied_frontier());
        let saw_pending = Rc::new(std::cell::Cell::new(false));
        let saw_running = Rc::new(std::cell::Cell::new(false));
        let store = ObserveFrontier {
            inner: MemoryStore::new(),
            frontier: std::sync::Arc::clone(&frontier),
            saw_pending: Rc::clone(&saw_pending),
            saw_running: Rc::clone(&saw_running),
        };
        let mut checker = IdentityChecker::new(
            store,
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            Some(recovery_of(THEIRS)),
        );
        checker.recovery_refused = true;
        frontier.set_origin_recovery_pending(false);

        let _outcome = checker.recover(&shard, OURS).await;

        assert!(saw_pending.get(), "origin_recovery_pending during run");
        assert!(saw_running.get(), "origin_recovery_running during run");
        assert!(
            !frontier.origin_recovery_running(),
            "origin_recovery_running clears on exit"
        );
    }

    #[test]
    fn given_an_unnamed_node_that_read_foreign_before_restore_when_store_becomes_unread_should_mark_recovery_pending()
     {
        let shard = server_shard();
        let streams = shard.plane.metadata().mux_stm.streams();
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            1,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        checker.mark_recovery(&IdentityCheck::Foreign(Some(THEIRS)), streams, &frontier);
        assert!(checker.identity_read);
        assert!(!frontier.origin_recovery_pending());

        restore(&shard, THEIRS);
        for check in [
            IdentityCheck::Unreachable(ObjectStoreError::Transport("down".to_owned())),
            IdentityCheck::Refused(ObjectStoreError::Auth("denied".to_owned())),
        ] {
            frontier.set_origin_recovery_pending(false);
            checker.mark_recovery(&check, streams, &frontier);
            assert!(frontier.origin_recovery_pending(), "{check:?}");
        }
    }

    #[test]
    fn given_a_partial_restore_with_an_awaiting_promotion_when_checking_open_cluster_change_should_wait()
     {
        let shard = server_shard();
        restore(&shard, THEIRS);
        let mut inner = shard.plane.metadata().mux_stm.streams().read(Clone::clone);
        assert!(
            inner
                .cluster
                .placements
                .insert(
                    77,
                    metadata::stm::placement_operation::PlacementRecord {
                        operation_id: 77,
                        request_id: 77,
                        static_roster: ROSTER,
                        kind: PlacementKind::Redistribute { nodes: vec![3] },
                        phase: PlacementPhase::AwaitingMetadataMembership {
                            include: 1 << 3,
                            exclude: 0,
                        },
                        revision: 77,
                        inflight: std::collections::BTreeSet::new(),
                        moves_started: 0,
                        moves_completed: 0,
                        moves_abandoned: 0,
                        created_at_us: 0,
                    },
                )
                .is_none()
        );
        assert_eq!(open_cluster_change(&inner, THEIRS), Some(77));
    }

    /// Before a check reads the identity, as after a restart while the store
    /// is down, a node assumes the recovery it is told to run, and one that
    /// restored topics and did not finish.
    #[compio::test]
    async fn given_no_check_read_the_identity_when_stepping_should_assume_a_named_or_unfinished_recovery()
     {
        let shard = server_shard();
        let metadata = shard.plane.metadata();
        let frontier = metadata.applied_frontier();
        let checker = |recovery| {
            IdentityChecker::new(
                SilentStore,
                layout(),
                0,
                ROSTER,
                Duration::from_millis(10),
                recovery,
            )
        };
        let mut named = checker(Some(recovery_of(THEIRS)));
        let mut unnamed = checker(None);

        assert_eq!(named.step(&shard).await, CLUSTER_UID_WAIT, "no check runs");
        assert!(frontier.origin_recovery_pending());
        unnamed.step(&shard).await;
        assert!(!frontier.origin_recovery_pending());

        restore(&shard, THEIRS);
        unnamed.step(&shard).await;
        assert!(frontier.origin_recovery_pending(), "an unfinished restore");

        let finish = ShadowTopicRequest::FinishRecovery {
            source: ShadowStream {
                origin: "dc-a".to_owned(),
                cluster_uid: THEIRS,
                stream_id: 0,
            },
        };
        let reply = metadata
            .mux_stm
            .update(prepare_message(
                Operation::ShadowTopic,
                1,
                3,
                &finish.to_bytes(),
            ))
            .unwrap();
        assert_eq!(reply.code, 0, "{reply:?}");
        unnamed.step(&shard).await;
        assert!(!frontier.origin_recovery_pending(), "a finished restore");

        frontier.set_origin_recovery_pending(true);
        unnamed.identity_read = true;
        unnamed.step(&shard).await;
        assert!(
            frontier.origin_recovery_pending(),
            "a check that read the identity decides"
        );
    }

    #[test]
    fn given_topics_restored_from_a_cluster_when_its_root_is_checked_should_know_it_is_recovered() {
        let mut inner = StreamsInner::new();
        assert!(!restores_from(&inner, THEIRS));
        let now = IggyTimestamp::now();
        for request in restore_requests(THEIRS) {
            assert_eq!(request.apply(&mut inner, now).code, 0);
        }

        assert!(restores_from(&inner, THEIRS));
        assert!(!restores_from(&inner, OURS));
    }

    /// A retried recovery reads the retired cluster's live topics again. If
    /// the lost cluster tombstoned a topic since an earlier attempt restored
    /// it, the stream is no longer among the live topics, but metadata still
    /// holds it. The empty-store check accepts it, so the recovery no longer
    /// stalls on `NotEmpty`.
    #[test]
    fn given_a_restored_stream_absent_from_the_live_topics_when_checking_metadata_should_accept_it()
    {
        let mut inner = StreamsInner::new();
        let now = IggyTimestamp::now();
        for request in restore_requests(THEIRS) {
            assert_eq!(request.apply(&mut inner, now).code, 0);
        }
        let no_live_topics = std::collections::BTreeMap::new();
        let no_record = std::collections::BTreeSet::new();

        assert_eq!(
            crate::origin_recovery::foreign_stream(&inner, THEIRS, &no_live_topics, &no_record),
            None
        );
        // A stream that no attempt of this recovery restored stays foreign.
        assert_eq!(
            crate::origin_recovery::foreign_stream(&inner, OURS, &no_live_topics, &no_record),
            Some(0)
        );
    }

    /// A stream whose only topic was tombstoned before its `RestoreTopic` ran
    /// carries no recovery mark, but the won record still names its id. The
    /// empty-store check accepts it by that id, so the retry no longer stalls.
    #[test]
    fn given_an_empty_restored_stream_in_the_record_when_checking_metadata_should_accept_it() {
        let mut inner = StreamsInner::new();
        let now = IggyTimestamp::now();
        let [restore_stream, _restore_topic] = restore_requests(THEIRS);
        assert_eq!(restore_stream.apply(&mut inner, now).code, 0);
        let no_live_topics = std::collections::BTreeMap::new();
        let record = std::collections::BTreeSet::from([0_u64]);
        let no_record = std::collections::BTreeSet::new();

        // Without the record the empty stream carries no mark, so it is foreign.
        assert_eq!(
            crate::origin_recovery::foreign_stream(&inner, THEIRS, &no_live_topics, &no_record),
            Some(0)
        );
        // The record names the stream id, so it is recognized.
        assert_eq!(
            crate::origin_recovery::foreign_stream(&inner, THEIRS, &no_live_topics, &record),
            None
        );
    }

    #[test]
    fn given_a_restored_topic_when_it_is_deleted_should_still_name_its_cluster_a_predecessor() {
        let mut inner = StreamsInner::new();
        let now = IggyTimestamp::now();
        for request in restore_requests(THEIRS) {
            assert_eq!(request.apply(&mut inner, now).code, 0);
        }
        let finish = ShadowTopicRequest::FinishRecovery {
            source: ShadowStream {
                origin: "dc-a".to_owned(),
                cluster_uid: THEIRS,
                stream_id: 0,
            },
        };
        assert_eq!(finish.apply(&mut inner, now).code, 0);

        // What a committed delete of the topic leaves.
        inner.items.make_mut(0, 1).unwrap().topics.remove(0);

        assert!(!restores_from(&inner, THEIRS));
        assert_eq!(predecessors_of(&inner), [THEIRS]);
        let restored = Streams::from_snapshot(Streams::from(inner).to_snapshot()).unwrap();
        assert_eq!(restored.read(predecessors_of), [THEIRS]);
    }

    /// A node that found the claim before replica 0 restored the topics
    /// checks again once the restore applies, not at the recheck interval.
    #[compio::test]
    async fn given_a_foreign_claim_when_its_restore_applies_during_the_wait_should_end_the_wait() {
        let bus = SpyBus::default();
        let shard = test_shard(&bus, 1, 3, 1);
        let mux_stm = &shard.plane.metadata().mux_stm;
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            1,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        checker.unrestored_claim = Some(THEIRS);
        let short = Duration::from_millis(10);

        let started = Instant::now();
        checker.wait(mux_stm.streams(), short).await;
        assert!(
            started.elapsed() >= short,
            "no restore, so the wait runs out"
        );

        let restore = async {
            compio::time::sleep(short).await;
            for (request, id) in restore_requests(THEIRS).iter().zip(1..) {
                mux_stm
                    .update(prepare_message(
                        Operation::ShadowTopic,
                        1,
                        id,
                        &request.to_bytes(),
                    ))
                    .unwrap();
            }
        };
        let wait = compio::time::timeout(
            RETRY_INTERVAL,
            checker.wait(mux_stm.streams(), RECHECK_INTERVAL),
        );
        let (waited, ()) = futures::join!(wait, restore);

        assert!(mux_stm.streams().read(|inner| restores_from(inner, THEIRS)));
        assert!(waited.is_ok(), "the restore ends the wait");
    }

    #[test]
    fn given_a_root_of_another_cluster_when_recording_should_mark_it_until_a_check_finds_ours() {
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            1,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();
        let mut claimed = |check| {
            checker.record(check, OURS, false, Some(0), &frontier, &metrics);
            frontier.store_claimed_by_another()
        };

        assert!(!claimed(IdentityCheck::Missing));
        assert!(claimed(IdentityCheck::Foreign(Some(THEIRS))));
        assert!(
            claimed(IdentityCheck::Unreachable(ObjectStoreError::Transport(
                "reset".to_owned()
            ))),
            "an outage leaves it as it was"
        );
        assert!(!claimed(IdentityCheck::Verified { claimed: false }));
    }

    /// Each row gives what the frontier records, `object_store_unreachable`,
    /// and the wait before the next check.
    #[test]
    fn given_checks_when_recording_should_track_the_check_and_both_gauges() {
        let mut checker = IdentityChecker::new(
            MemoryStore::new(),
            layout(),
            0,
            ROSTER,
            Duration::from_secs(5),
            None,
        );
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();
        let mut record = |check| {
            let delay = checker.record(check, OURS, false, Some(0), &frontier, &metrics);
            assert!(
                !frontier.tiered_storage_ready(),
                "passing the check admits no tiered topic"
            );
            assert_eq!(
                metrics.object_store_identity_verified_value(),
                frontier.store_identity_verified()
            );
            (
                frontier.store_identity_verified(),
                metrics.object_store_unreachable_value(),
                delay,
            )
        };
        let outage = || IdentityCheck::Unreachable(ObjectStoreError::Transport("reset".to_owned()));

        assert_eq!(record(outage()), (false, true, RETRY_INTERVAL));
        assert_eq!(
            record(IdentityCheck::Verified { claimed: true }),
            (true, false, RECHECK_INTERVAL)
        );
        assert_eq!(
            record(outage()),
            (true, true, RETRY_INTERVAL),
            "an outage leaves the check as it was"
        );
        assert_eq!(
            record(IdentityCheck::Verified { claimed: false }),
            (true, false, RECHECK_INTERVAL)
        );
        assert_eq!(
            record(IdentityCheck::Missing),
            (false, false, RETRY_INTERVAL)
        );
        assert_eq!(
            record(IdentityCheck::Verified { claimed: false }),
            (true, false, RECHECK_INTERVAL)
        );
        assert_eq!(
            record(IdentityCheck::Foreign(Some(THEIRS))),
            (false, false, RECHECK_INTERVAL)
        );
        assert_eq!(
            record(IdentityCheck::Refused(ObjectStoreError::Auth(
                "denied".to_owned()
            ))),
            (false, false, RECHECK_INTERVAL)
        );
    }

    /// A store whose first conditional claim lands durably before the reply
    /// hangs until the checker's timeout fires.
    struct TimeoutAfterClaim {
        inner: MemoryStore,
        timed_out_once: std::cell::Cell<bool>,
    }

    impl ObjectStore for TimeoutAfterClaim {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            let outcome = self.inner.put(key, body, options).await?;
            if key == layout().identity_key()
                && options.mode == PutMode::IfAbsent
                && !self.timed_out_once.replace(true)
            {
                pending::<()>().await;
            }
            Ok(outcome)
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            self.inner.get_range(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.inner.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.inner.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.inner.list(request).await
        }
    }

    #[compio::test]
    async fn given_a_timeout_after_a_landed_conditional_claim_when_retrying_should_verify_without_error()
     {
        let store = TimeoutAfterClaim {
            inner: MemoryStore::new(),
            timed_out_once: std::cell::Cell::new(false),
        };
        let mut checker =
            IdentityChecker::new(store, layout(), 0, ROSTER, Duration::from_millis(20), None);
        let frontier = AppliedFrontier::new(AppliedFrontier::DEFAULT_READ_BUDGET);
        let metrics = ShardMetrics::for_shard();

        let first = checker.check(OURS, true, None).await;
        assert!(matches!(first, IdentityCheck::Unreachable(_)), "{first:?}");
        assert_eq!(
            found(&checker.store.inner),
            IdentityRead::Found(StoreIdentity { cluster_uid: OURS }),
            "the conditional put landed before the reply timed out"
        );
        let delay = checker.record(first, OURS, false, Some(0), &frontier, &metrics);
        assert_eq!(delay, RETRY_INTERVAL);
        assert!(!frontier.store_identity_verified());

        let second = checker.check(OURS, true, None).await;
        assert!(
            matches!(second, IdentityCheck::Verified { claimed: false }),
            "{second:?}"
        );
        let delay = checker.record(second, OURS, false, Some(0), &frontier, &metrics);
        assert_eq!(delay, RECHECK_INTERVAL);
        assert!(frontier.store_identity_verified());
    }
}

/// Stores that break a rule of the contract, for the tests of the checks.
#[cfg(test)]
pub mod test_stores {
    use iggy_object_store::{
        DeleteOutcome, ListPage, ListRequest, MemoryStore, ObjectMeta, ObjectRange, ObjectStore,
        ObjectStoreError, PutBody, PutMode, PutOptions, PutOutcome,
    };
    use std::ops::Range;

    /// A store that takes every put as an overwrite, as a store does that
    /// ignores `If-None-Match`.
    pub struct IgnoresCondition(pub MemoryStore);

    impl ObjectStore for IgnoresCondition {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            let overwrite = PutOptions {
                mode: PutMode::Overwrite,
                ..options.clone()
            };
            self.0.put(key, body, &overwrite).await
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

    /// A store that decides `If-None-Match` and takes every put of
    /// `If-Match` as an overwrite, as some S3-compatible stores do.
    pub struct IgnoresIfMatch(pub MemoryStore);

    impl ObjectStore for IgnoresIfMatch {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            if !matches!(options.mode, PutMode::IfMatch(_)) {
                return self.0.put(key, body, options).await;
            }
            let overwrite = PutOptions {
                mode: PutMode::Overwrite,
                ..options.clone()
            };
            self.0.put(key, body, &overwrite).await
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
}
