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

//! The recovery of the geo topics of a cluster that lost every disk, by the
//! cluster rebuilt on empty disks in its place, from what its store holds.
//!
//! An operator starts it on purpose: `[geo] recover_cluster_uid` names the
//! lost cluster, the retired one. Without it a cluster refuses a store that
//! another cluster claimed, as before. With it, replica 0 recovers when its
//! store identity check finds the root claimed by exactly that cluster and
//! it is the caught-up metadata primary, and then:
//!
//! 1. Reads the retired cluster's live geo topic objects, its manifests, the
//!    long-term segments it stored after them and the indexes of its
//!    self-describing fresh objects, and plans each partition, see
//!    [`partitions::plan_partition`]. For a `geo_link` partition it walks
//!    the store's segments and asks every linked peer, and every peer that
//!    the store records as a puller of the topic, where its shadow ends.
//!    Nothing is written before every partition is planned and every such
//!    peer answered, and a topic object under the root that does not decode
//!    stops the recovery.
//! 2. Pulls the tail of each `geo_link` partition and stores it in pages
//!    with its plan, one partition after the other, so it holds one page of
//!    one tail at a time, and asks the peers again meanwhile so that their
//!    shadows stay where the probe found them. A plan that an earlier
//!    attempt stored for the same segments and cutover is taken as it is.
//!    Then it stores each other
//!    plan, asks every peer of each `geo_link` partition again where its
//!    shadow ends, and stores the report of what it took and dropped and
//!    the [`RecoveryRecord`] that retires the cluster with a cutover per
//!    partition. No node reads a plan before that record names this
//!    cluster.
//! 3. Restores the streams and geo topics into metadata, at their ids and
//!    revision, through the `ShadowTopic` operation. A topic of more
//!    partitions than one create takes gets the rest in batches.
//! 4. Replaces the store identity object with this cluster's, the fence:
//!    the nodes of the retired cluster, should one come back, stop their
//!    uploads at their next check, and every node of this one passes its
//!    check and gets its uploader.
//!
//! Each node then builds the restored partitions, and installs the plan of
//! each one before it serves it, see the partition reconciler.
//!
//! A step that fails stops the recovery, and the next check runs it again
//! from the start. Every step finds what an earlier attempt wrote and goes
//! on: a plan is the same plan of the same store, the record names this
//! cluster, and a restore commits as a no-op. Once an attempt won the record,
//! a retry plans and stores nothing again: it restores the topics the record
//! pins, at its partition counts, and keeps the plans and the report that
//! the record fences. It publishes that report again, from the copy that
//! attempt staged before the record, so the store does not change hands
//! without it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use configs::geo::GeoConfig;
use consensus::MetadataHandle;
use futures::StreamExt;
use futures::future::join_all;
use futures::stream;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest, GetShadowPartitionRequest,
};
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::{MAX_PARTITIONS_PER_REQUEST, WireIdentifier, WireName, WireOptions};
use iggy_common::{
    CompressionAlgorithm, GeoMode, GeoTopicDurations, IggyByteSize, IggyDuration, IggyExpiry,
    IggyTimestamp, MaxTopicSize, TopicCreateOptions, TopicReadCache, TopicType,
};
use iggy_object_store::{
    KeyLayout, LongTermKey, MAX_KEYS_PER_REQUEST, ManifestError, ObjectPrefix, ObjectStore,
    ObjectStoreError, PartitionManifest, PutBody, PutMode, PutOptions, PutOutcome,
    RecoveredCutover, RecoveryRead, RecoveryRecord, SegmentKey, SegmentObject, StoreIdentity,
    TopicCompression, TopicGeoMode, TopicKey, TopicObject, TopicObjectError, TopicRead, TopicState,
    UserMetadata, list_every_puller,
};
use metadata::impls::metadata::{MetadataSubmitError, StreamsFrontend};
use metadata::stm::shadow::{
    ShadowStream, ShadowTopicRequest, ShadowTopicTarget, restored_partitions,
};
use metadata::stm::stream::StreamsInner;
use partitions::{
    DropReason, FreshScan, LeftReason, LinkRecoveryPlan, PartitionRecovery, RecoveryPlanError,
    SkipReason, StopReason, StoreWalk, StoredRecoveryPlan, TailPageWriter, list_topic_keys,
    plan_partition, read_claim, scan_fresh_objects, take_leftover_segments, walk_stored_segments,
};
use serde::{Deserialize, Serialize};
use shard::peer_links::PeerLinks;
use shard::peers::RECOVERY_PROBE_FENCE;
use tracing::{info, warn};

use crate::shell::ServerShard;
use link_tail::{
    AskedAgain, Confirmation, FenceRenewal, PeerAnswer, PullError, TailChoice, TailTarget,
};

#[cfg(test)]
mod confirm_tests;
#[cfg(test)]
mod leftover_tests;
mod link_tail;

/// The longest that the pass which asks every peer again before the record
/// may take. A question stops the bucket catch-up of a peer's shadows of the
/// retired cluster for [`RECOVERY_PROBE_FENCE`], and what is left of that
/// covers the record, the restore of metadata, the claim of the root and
/// the peer's next check of the root after the claim, a minute at most.
const ASK_AGAIN_MAX: Duration = RECOVERY_PROBE_FENCE.saturating_sub(Duration::from_mins(3));

/// How many partitions the pass that asks every peer again before the
/// record asks at once, and so how many of its questions the link of one
/// peer carries at once. One by one, the questions of thousands of
/// partitions take longer than [`ASK_AGAIN_MAX`].
const ASK_AGAIN_AT_ONCE: usize = 16;

/// What `[geo]` asks of a recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginRecovery {
    /// The `cluster_uid` of the lost cluster.
    retired_cluster_uid: u128,
    /// Whether to take the batches no proof names.
    adopt_unproven: bool,
    /// Whether to restart a `geo_link` partition at the store's end when no
    /// linked peer answers.
    accept_link_loss: bool,
    /// `[geo] origin`, which the retired cluster's topic objects must name.
    origin: String,
}

#[derive(Debug, thiserror::Error)]
pub enum OriginRecoveryError {
    #[error("the store failed: {0}")]
    Store(#[from] ObjectStoreError),
    #[error(
        "the geo topic object {key:?} names origin {found:?}, and this cluster is {expected:?}"
    )]
    OtherOrigin {
        key: TopicKey,
        expected: String,
        found: String,
    },
    #[error(
        "a linked peer may hold more of the geo_link partition {prefix:?} than the recovery can \
         take ({peers}). Only the shadow topics of the peers hold what it committed past the \
         store's sealed segments, and a partition that restarts below what a shadow holds \
         writes other messages at offsets that shadow took, so the recovery waits until every \
         peer answers. Set [geo] recover_accept_link_loss to go on without what those peers hold"
    )]
    LinkTailUnavailable { prefix: ObjectPrefix, peers: String },
    #[error(
        "the store records peers that pulled geo_link topics and that this cluster has no link \
         settings for ({records}). Only the shadow topics of the peers hold what those topics \
         committed past the store's sealed segments, so the recovery waits. Add the link \
         settings of each such peer to [[geo.recover_links]] or [[geo.peers]], or delete its \
         record once the peer holds no shadow of the topic, or set [geo] \
         recover_accept_link_loss to go on without what those peers hold"
    )]
    UnlinkedPullers { records: String },
    #[error(
        "a linked peer's shadow of the geo_link partition {prefix:?} may hold more than the \
         cutover {cutover} that the recovery planned ({peers}). The recovery plans the \
         partition again at the next check"
    )]
    LinkTailMoved {
        prefix: ObjectPrefix,
        cutover: u64,
        peers: String,
    },
    #[error(
        "the recovery took {took:?} to ask the linked peers again, more than the {max:?} that \
         leaves it time to claim the root before a peer's shadows catch up from the bucket \
         again. The recovery plans the partitions again at the next check",
        max = ASK_AGAIN_MAX
    )]
    LinkFenceLapsed { took: Duration },
    #[error("the geo_link partition {prefix:?} cannot be planned: {reason}")]
    LinkPlan {
        prefix: ObjectPrefix,
        reason: String,
    },
    #[error(
        "the geo topic object {key:?}, whose format marker is \"{marker}\", does not decode: \
         {error}. The recovery takes the root only once it reads every topic object under it"
    )]
    UndecodableTopic {
        key: TopicKey,
        /// The first bytes of the object, escaped, empty when unread.
        marker: String,
        error: TopicObjectError,
    },
    #[error("the manifest of {prefix:?} does not decode: {error}")]
    Manifest {
        prefix: ObjectPrefix,
        error: ManifestError,
    },
    #[error("the partition {prefix:?} cannot be planned: {error}")]
    Plan {
        prefix: ObjectPrefix,
        error: RecoveryPlanError,
    },
    #[error(
        "metadata holds stream {0}, which the retired cluster's topics do not name: a recovery \
         runs into a cluster whose disks are empty"
    )]
    NotEmpty(usize),
    #[error("the store identity object no longer names the retired cluster")]
    ClaimChanged,
    #[error("cluster {0:032x} already recovered the retired cluster")]
    RecoveredByAnother(u128),
    #[error("the recovery record in the store does not decode")]
    InvalidRecord,
    #[error("a restore did not commit: {0:?}")]
    Submit(MetadataSubmitError),
    #[error("metadata refused `{proposal}` with code {code}")]
    Refused { proposal: String, code: u32 },
    #[error("the geo topic {0:?} has ids or a name that a stream or topic cannot take")]
    Unrestorable(TopicKey),
    #[error(
        "the geo topic {0:?}, which the recovery record that this cluster won pins, has no \
         object in the store any more, so the recovery cannot restore it. The retired cluster's \
         sweep deletes a tombstoned topic's object once its grace ends, so a node of that \
         cluster still runs"
    )]
    PinnedTopicGone(TopicKey),
    #[error(
        "the object {key}, which the stored plan of the geo partition {prefix:?} reads, is gone \
         from the store. The recovery record that this cluster won pins the partition, whose \
         topic is tombstoned, so the recovery cannot restore it. The retired cluster's sweep \
         deletes a tombstoned topic's objects once its grace ends, so a node of that cluster \
         still runs"
    )]
    PinnedObjectGone { prefix: ObjectPrefix, key: String },
}

/// The machine-readable summary of one recovery, stored next to its record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub retired_cluster_uid: String,
    pub successor_cluster_uid: String,
    pub recovered_at: u64,
    pub adopt_unproven: bool,
    pub accept_link_loss: bool,
    /// The fresh objects the recovery did not read, and why.
    pub skipped_objects: Vec<SkippedReport>,
    pub partitions: Vec<PartitionReport>,
    /// The partitions of `geo_link` topics.
    pub linked_partitions: Vec<LinkedPartitionReport>,
}

/// What a recovery took of one partition of a `geo_link` topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkedPartitionReport {
    pub stream_id: u64,
    pub topic_id: u64,
    pub partition_id: u64,
    pub created_revision: u64,
    /// The first offset of the store's segments, when it holds one.
    pub store_from: Option<u64>,
    /// The last offset of the store's segments that the walk took.
    pub store_through: Option<u64>,
    /// The start of the first listed segment the walk did not take, and why.
    pub store_stopped_at: Option<u64>,
    pub store_stop_reason: Option<String>,
    pub segments_left_out: usize,
    /// The peer whose shadow gave the tail, `None` without a tail.
    pub tail_from: Option<String>,
    /// The last offset the rebuilt partition holds: where it goes on.
    pub cutover_through: Option<u64>,
    /// Every peer asked, the end each one held, and why one was not used.
    pub peers: Vec<PeerReport>,
    /// A peer gave no answer, or holds offsets past the cutover that its
    /// shadow cannot continue the log with, and the operator accepted the
    /// loss of what it holds.
    pub link_loss_accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerReport {
    pub origin: String,
    /// One past the last offset the peer's shadow holds, `None` when it gave
    /// no answer.
    pub end: Option<u64>,
    /// Why the peer gave no answer, why its shadow may hold more than `end`,
    /// or why it cannot continue the log. For a peer that the recovery went
    /// on without only when it asked again, the end and the reason are those
    /// of that answer.
    pub reason: Option<String>,
}

/// What the probe of a `geo_link` partition found: the store's segments,
/// what each linked peer holds past them, and where the tail comes from.
struct ProbedPartition {
    prefix: ObjectPrefix,
    walk: StoreWalk,
    target: TailTarget,
    peers: Vec<(String, PeerAnswer)>,
    choice: TailChoice,
}

/// The plan of one partition of a `geo_link` topic and how it came about.
struct LinkedRecovery {
    plan: LinkRecoveryPlan,
    walk: StoreWalk,
    target: TailTarget,
    peers: Vec<(String, PeerAnswer)>,
    tail_from: Option<String>,
    link_loss_accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkippedReport {
    pub object_id: String,
    pub reason: String,
}

/// F, P and Q of one partition, each the last offset it covers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionReport {
    pub stream_id: u64,
    pub topic_id: u64,
    pub partition_id: u64,
    pub created_revision: u64,
    /// F: the last offset of the retired cluster's long-term segments, those
    /// of its manifest and those taken back after it.
    pub floor: Option<u64>,
    /// P: the last offset that proofs name, without a gap from F.
    pub proven_through: Option<u64>,
    /// Q: the last offset taken, the cutover.
    pub cutover_through: Option<u64>,
    pub proven_batches: usize,
    pub adopted_batches: usize,
    /// The first disputed offset, when there is one: an offset that two
    /// different proofs bind, or the one after the floor, when a proof
    /// crosses the floor.
    pub conflict_at: Option<u64>,
    pub dropped: Vec<DroppedReport>,
    /// How many long-term segments that the manifest does not list came
    /// back.
    pub segments_taken_back: usize,
    /// The long-term segments above the manifest's floor that did not, whose
    /// objects are still in the store.
    pub segments_left: Vec<SegmentLeftReport>,
    /// `geo` or `geo_tiered`, as the topic object last named it.
    pub geo_mode: String,
    /// The retired cluster may have committed messages past the cutover
    /// that never reached the store: whole batches it wrote in the
    /// `geo_tiered` mode and had not rewritten yet. Nothing in the store
    /// counts them, and the recovery gives the next message the offset
    /// after the cutover. Set for every partition of a `geo_tiered` topic,
    /// and for one whose last manifest says so: its primary stores one that
    /// does not only once the listed segments hold every whole batch. A
    /// primary takes whole sends before the manifest that says so is
    /// stored, so a loss of every disk right after a switch to
    /// `geo_tiered` that the topic object does not name yet is not
    /// flagged, nor one after a switch back to `geo` whose marked manifest
    /// never reached the store.
    pub unuploaded_tail_lost: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DroppedReport {
    pub object_id: String,
    pub position: u64,
    pub first_offset: u64,
    pub last_offset: u64,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentLeftReport {
    pub first_offset: u64,
    pub last_offset: u64,
    pub reason: String,
}

impl OriginRecovery {
    /// The recovery `geo` asks for, `None` when it names no cluster.
    #[must_use]
    pub fn from_config(geo: &GeoConfig) -> Option<Self> {
        Some(Self {
            retired_cluster_uid: geo.recovered_cluster_uid()?,
            adopt_unproven: geo.recover_unproven,
            accept_link_loss: geo.recover_accept_link_loss,
            origin: geo.origin.clone(),
        })
    }

    #[must_use]
    pub const fn retired_cluster_uid(&self) -> u128 {
        self.retired_cluster_uid
    }

    /// Recover the retired cluster's geo topics into this cluster,
    /// `successor_cluster_uid`, from `store`: see the module docs. Returns
    /// what it took and dropped. A retry after an earlier attempt won the
    /// record returns the report that attempt stored, `None` when the store
    /// holds no copy of it.
    ///
    /// # Errors
    /// See [`OriginRecoveryError`]. Nothing is written before every
    /// partition is planned.
    pub async fn run<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        shard: &ServerShard,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
    ) -> Result<Option<RecoveryReport>, OriginRecoveryError> {
        let retired = self.retired_cluster_uid;
        // An earlier attempt of this successor may have won the record, which
        // pins the partitions this recovery keeps. A retry then restores that
        // set and not whatever the live topics now hold, so a topic the lost
        // cluster tombstoned or resized since does not shrink the restore.
        let won = self
            .won_record(store, layout, successor_cluster_uid)
            .await?;
        let topics = self.live_topics(store, layout, won.as_ref()).await?;
        let streams = streams_of(&topics);
        check_metadata_holds_only(shard, retired, &streams, won.as_ref())?;
        let report = self
            .plan_and_fence(
                (store, layout),
                &shard.peer_links(),
                successor_cluster_uid,
                now,
                won.as_ref(),
                &topics,
            )
            .await?;
        restore_metadata(shard, retired, &self.origin, &streams, &topics).await?;
        StoreIdentity {
            cluster_uid: successor_cluster_uid,
        }
        .replace(store, layout)
        .await?;
        let report_key = layout.recovery_report_key(retired);
        if let Some(report) = &report {
            log_report(report, &report_key);
        } else {
            warn!(
                report = report_key,
                "the retired cluster's geo topics are recovered and this cluster owns the store; \
                 the recovery restored what the record it won pins, and the store holds no \
                 report of the attempt that won the record"
            );
        }
        Ok(report)
    }

    /// Plan every partition of `topics`, store the plans, ask the peers of
    /// the linked ones again where their shadows end, then store the record
    /// that retires the cluster and the report, and return the report.
    ///
    /// When `won` is the record that an earlier attempt of this successor
    /// won, nothing is planned again: it fences the plans and the report
    /// that attempt stored. A retired cluster that still runs can have
    /// changed the store since, so a plan made again could take other
    /// batches than the cutovers of the record allow, and its report would
    /// contradict the record. The retry publishes that attempt's report
    /// again instead, see [`Self::publish_won_report`].
    async fn plan_and_fence<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        links: &PeerLinks,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
        won: Option<&RecoveryRecord>,
        topics: &[RetiredTopic],
    ) -> Result<Option<RecoveryReport>, OriginRecoveryError> {
        if won.is_some() {
            return self
                .publish_won_report(store, layout, successor_cluster_uid)
                .await;
        }
        let claimed_at = self.claimed_at(store, layout).await?;
        let scan = scan_fresh_objects(store, layout, self.retired_cluster_uid).await?;
        let pullers = self.peers_to_ask((store, layout), links, topics).await?;
        let mut recoveries = Vec::new();
        let mut probed = Vec::new();
        for topic in topics {
            for partition_id in 0..u64::from(topic.partition_count) {
                let prefix = topic.key.partition_prefix(partition_id);
                if let Some(origins) = pullers.get(&topic.key) {
                    probed.push(
                        self.probe_linked(
                            (store, layout),
                            (links, origins),
                            successor_cluster_uid,
                            topic,
                            prefix,
                        )
                        .await?,
                    );
                    continue;
                }
                recoveries.push(
                    self.plan_placed((store, layout), claimed_at, &scan, prefix)
                        .await?,
                );
            }
        }
        // The pulls ask nothing, and a tail past a damaged segment of the
        // store can take longer to pull than the fence of the probes lasts.
        let mut renewal = FenceRenewal::new(renewal_questions(&probed));
        let mut linked = Vec::with_capacity(probed.len());
        for partition in probed {
            renewal.keep(links).await;
            linked.push(
                self.take_linked(
                    (store, layout),
                    successor_cluster_uid,
                    (links, &mut renewal),
                    partition,
                )
                .await?,
            );
        }
        store_plans(store, layout, successor_cluster_uid, &recoveries).await?;
        let report = self
            .confirm_and_fence(
                (store, layout),
                (successor_cluster_uid, now),
                (&scan, topics),
                (&recoveries, &mut linked),
                async |origin: &str, target: &TailTarget| {
                    ask_peer((links, layout), origin, target).await
                },
            )
            .await?;
        Ok(Some(report))
    }

    /// When the retired cluster claimed the root. An object no newer than
    /// that is of a cluster before it.
    async fn claimed_at<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<SystemTime, OriginRecoveryError> {
        read_claim(store, layout)
            .await?
            .filter(|claim| claim.cluster_uid == self.retired_cluster_uid)
            .map(|claim| claim.claimed_at)
            .ok_or(OriginRecoveryError::ClaimChanged)
    }

    /// Plan the partition `prefix`, whose batches the store places, from its
    /// long-term segments and the fresh objects of `scan`.
    async fn plan_placed<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        claimed_at: SystemTime,
        scan: &FreshScan,
        prefix: ObjectPrefix,
    ) -> Result<PartitionRecovery, OriginRecoveryError> {
        let manifest = read_manifest(store, layout, &prefix).await?;
        let published =
            take_leftover_segments((store, layout), claimed_at, prefix, manifest).await?;
        plan_partition(
            self.retired_cluster_uid,
            prefix,
            published,
            scan,
            self.adopt_unproven,
        )
        .map_err(|error| OriginRecoveryError::Plan { prefix, error })
    }

    /// The record an earlier attempt of this successor won, which pins the
    /// set of partitions this recovery keeps. `None` before any attempt won
    /// one, or when the store holds bytes that do not decode as the record,
    /// which [`Self::fence_record`] refuses again below.
    ///
    /// # Errors
    /// [`OriginRecoveryError::RecoveredByAnother`] when the store holds the
    /// record of another successor.
    async fn won_record<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        successor_cluster_uid: u128,
    ) -> Result<Option<RecoveryRecord>, OriginRecoveryError> {
        match RecoveryRecord::read(store, layout, self.retired_cluster_uid).await? {
            RecoveryRead::Found(record)
                if record.successor_cluster_uid == successor_cluster_uid =>
            {
                Ok(Some(record))
            }
            RecoveryRead::Found(record) => Err(OriginRecoveryError::RecoveredByAnother(
                record.successor_cluster_uid,
            )),
            RecoveryRead::Missing | RecoveryRead::Invalid(_) => Ok(None),
        }
    }

    /// The retired cluster's geo topics to restore, in the order of their
    /// revisions. Without a won record this is the live topics, tombstoned
    /// ones left out. With one, it is exactly the topics the record pins, at
    /// the partition counts it names, so a retry keeps what the successor
    /// committed to even after the lost cluster tombstoned or resized a topic.
    /// Every object that the stored plans of a tombstoned one read must still
    /// be in the store, see [`Self::check_tombstoned_plans`].
    async fn live_topics<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        won: Option<&RecoveryRecord>,
    ) -> Result<Vec<RetiredTopic>, OriginRecoveryError> {
        let mut pinned = won.map_or_else(BTreeMap::new, pinned_partition_counts);
        let mut topics = Vec::new();
        for mut topic in read_retired_topics(store, layout, self.retired_cluster_uid).await? {
            match pinned.remove(&topic.key) {
                // The record pins the topic at the count it names.
                Some(count) => topic.partition_count = count,
                // Without a record, leave a tombstoned topic out. With one,
                // leave out every topic it does not name, tombstoned or
                // created since: the successor keeps only what it pinned.
                None if topic.deleted_at.is_some() || won.is_some() => continue,
                None => {}
            }
            if topic.origin != self.origin {
                return Err(OriginRecoveryError::OtherOrigin {
                    key: topic.key,
                    expected: self.origin.clone(),
                    found: topic.origin,
                });
            }
            topics.push(topic);
        }
        // The retired cluster's sweep deletes a tombstoned topic object once
        // its grace ends, which can fall between two attempts. The successor
        // committed to every topic the record pins, so a retry that went on
        // without one would finish the recovery without that topic.
        if let Some((&gone, _)) = pinned.first_key_value() {
            return Err(OriginRecoveryError::PinnedTopicGone(gone));
        }
        if let Some(record) = won {
            self.check_tombstoned_plans(store, layout, record.successor_cluster_uid, &topics)
                .await?;
        }
        topics.sort_by_key(|topic| {
            (
                topic.key.created_revision,
                topic.key.stream_id,
                topic.key.topic_id,
            )
        });
        Ok(topics)
    }

    /// Refuse a tombstoned topic of `topics` when an object that a stored
    /// plan of one of its partitions reads is gone.
    ///
    /// A node of the retired cluster that still runs deletes a tombstoned
    /// topic's objects once its grace ends, the tombstone last, so a sweep
    /// that stopped part way leaves the tombstone with only some of them. Its
    /// fresh sweep also deletes the fresh objects that no partition of it
    /// reads any more. Restoring the topic would then install a log that
    /// cannot read some of its entries, and the store would change hands
    /// with it.
    async fn check_tombstoned_plans<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        successor_cluster_uid: u128,
        topics: &[RetiredTopic],
    ) -> Result<(), OriginRecoveryError> {
        let uids = (successor_cluster_uid, self.retired_cluster_uid);
        for topic in topics.iter().filter(|topic| topic.deleted_at.is_some()) {
            for partition_id in 0..u64::from(topic.partition_count) {
                let prefix = topic.key.partition_prefix(partition_id);
                let Some(plan) = StoredRecoveryPlan::read(store, layout, uids, &prefix).await?
                else {
                    continue;
                };
                for key in plan_object_keys(layout, &plan) {
                    match store.head(&key).await {
                        Ok(_) => {}
                        Err(ObjectStoreError::NotFound { .. }) => {
                            return Err(OriginRecoveryError::PinnedObjectGone { prefix, key });
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        }
        Ok(())
    }

    /// Store the record that retires the cluster, or find the one an
    /// earlier attempt of this cluster stored.
    async fn fence_record<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
        recoveries: &[PartitionRecovery],
        linked: &[LinkedRecovery],
    ) -> Result<(), OriginRecoveryError> {
        let mut partitions: Vec<RecoveredCutover> = recoveries
            .iter()
            .map(|recovery| RecoveredCutover {
                prefix: recovery.plan.prefix,
                published_end: recovery.plan.published_end(),
                proven_end: recovery.plan.proven_end,
                cutover: recovery.plan.cutover(),
            })
            .chain(linked.iter().map(|recovery| RecoveredCutover {
                prefix: recovery.plan.prefix,
                published_end: recovery.plan.store_end(),
                proven_end: recovery.plan.cutover(),
                cutover: recovery.plan.cutover(),
            }))
            .collect();
        partitions.sort_by_key(|cutover| cutover.prefix);
        let record = RecoveryRecord {
            retired_cluster_uid: self.retired_cluster_uid,
            successor_cluster_uid,
            recovered_at: now.as_micros(),
            adopted_unproven: self.adopt_unproven,
            partitions,
        };
        if record.create(store, layout).await? {
            return Ok(());
        }
        match RecoveryRecord::read(store, layout, self.retired_cluster_uid).await? {
            RecoveryRead::Found(found) if found.successor_cluster_uid == successor_cluster_uid => {
                Ok(())
            }
            RecoveryRead::Found(found) => Err(OriginRecoveryError::RecoveredByAnother(
                found.successor_cluster_uid,
            )),
            RecoveryRead::Missing | RecoveryRead::Invalid(_) => {
                Err(OriginRecoveryError::InvalidRecord)
            }
        }
    }

    /// Stage the report under this successor's own prefix, fence the retired
    /// cluster with the create-only record, then publish the report.
    ///
    /// The published copy comes after the record, under a key that names
    /// only the retired cluster, so a cluster that loses the record race
    /// stops at [`OriginRecoveryError::RecoveredByAnother`] and never
    /// replaces the winner's report. The staged copy comes before the
    /// record, so a publish that fails after the record leaves a copy that
    /// the retry publishes before the store changes hands.
    async fn fence_and_report<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
        plans: (&[PartitionRecovery], &[LinkedRecovery]),
        report: &RecoveryReport,
    ) -> Result<(), OriginRecoveryError> {
        let (recoveries, linked) = plans;
        let bytes = Bytes::from(
            serde_json::to_vec_pretty(report)
                .map_err(|error| ObjectStoreError::InvalidRequest(error.to_string()))?,
        );
        put_report(
            store,
            &layout.recovery_staged_report_key(successor_cluster_uid),
            bytes.clone(),
        )
        .await?;
        self.fence_record(
            store,
            layout,
            successor_cluster_uid,
            now,
            recoveries,
            linked,
        )
        .await?;
        put_report(
            store,
            &layout.recovery_report_key(self.retired_cluster_uid),
            bytes,
        )
        .await
    }

    /// The report that the attempt that won the record stored, published
    /// again under the report key before the store changes hands, since that
    /// attempt can have failed after its record and before its publish.
    ///
    /// Reads the copy that attempt staged, and without one the published
    /// copy, as a build that stages none leaves. `None` when neither is in
    /// the store, or the copy does not decode, which a warning names.
    async fn publish_won_report<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        successor_cluster_uid: u128,
    ) -> Result<Option<RecoveryReport>, OriginRecoveryError> {
        let published = layout.recovery_report_key(self.retired_cluster_uid);
        let staged = layout.recovery_staged_report_key(successor_cluster_uid);
        let (key, bytes) = match read_object(store, &staged).await? {
            Some(bytes) => {
                put_report(store, &published, bytes.clone()).await?;
                (staged, bytes)
            }
            None => match read_object(store, &published).await? {
                Some(bytes) => (published, bytes),
                None => return Ok(None),
            },
        };
        match serde_json::from_slice(&bytes) {
            Ok(report) => Ok(Some(report)),
            Err(error) => {
                warn!(
                    report = key,
                    %error,
                    "the report of the attempt that won the recovery record does not decode"
                );
                Ok(None)
            }
        }
    }

    fn report(
        &self,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
        scan: &FreshScan,
        topics: &[RetiredTopic],
        recoveries: &[PartitionRecovery],
        linked: &[LinkedRecovery],
    ) -> RecoveryReport {
        let geo_mode_of = |prefix: ObjectPrefix| {
            topics
                .iter()
                .find(|topic| topic.key.partition_prefix(prefix.partition_id) == prefix)
                .map_or(TopicGeoMode::Geo, |topic| topic.geo_mode)
        };
        RecoveryReport {
            retired_cluster_uid: format!("{:032x}", self.retired_cluster_uid),
            successor_cluster_uid: format!("{successor_cluster_uid:032x}"),
            recovered_at: now.as_micros(),
            adopt_unproven: self.adopt_unproven,
            accept_link_loss: self.accept_link_loss,
            skipped_objects: scan
                .skipped()
                .iter()
                .map(|skipped| SkippedReport {
                    object_id: format!("{:032x}", skipped.object_id.get()),
                    reason: skip_reason(&skipped.reason),
                })
                .collect(),
            partitions: recoveries
                .iter()
                .map(|recovery| PartitionReport::of(recovery, geo_mode_of(recovery.plan.prefix)))
                .collect(),
            linked_partitions: linked.iter().map(LinkedPartitionReport::of).collect(),
        }
    }

    /// The peers to ask for their shadows of each `geo_link` topic of
    /// `topics`, by topic, see [`Self::pullers_of`]: every peer that `links`
    /// can dial for the recovery, those of `[geo] peers` and those of
    /// `[geo] recover_links`, which count apart from the cap on peers, then
    /// every other peer that the store records as a puller of the topic.
    ///
    /// # Errors
    /// [`OriginRecoveryError::UnlinkedPullers`] while the store records a
    /// puller that no link reaches, unless the operator accepts the loss of
    /// what it holds.
    async fn peers_to_ask<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        links: &PeerLinks,
        topics: &[RetiredTopic],
    ) -> Result<BTreeMap<TopicKey, Vec<String>>, OriginRecoveryError> {
        let pullers = self
            .pullers_of((store, layout), links.recovery_origins(), topics)
            .await?;
        if !self.accept_link_loss {
            refuse_unlinked_pullers(layout, &pullers, |origin| {
                links.reaches_for_recovery(origin)
            })?;
        }
        Ok(pullers)
    }

    /// The peers to ask for their shadows of each `geo_link` topic of
    /// `topics`, by topic: `linked`, the peers with link settings in the
    /// order of the configuration, then every other peer that the store
    /// records as one that pulled the topic. A peer pulls on its own link
    /// settings, so the retired cluster could have had none for it. One
    /// listing reads the records of every topic.
    async fn pullers_of<'a, S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        linked: impl Iterator<Item = &'a str>,
        topics: &[RetiredTopic],
    ) -> Result<BTreeMap<TopicKey, Vec<String>>, OriginRecoveryError> {
        let linked: Vec<String> = linked.map(str::to_owned).collect();
        let mut pullers: BTreeMap<TopicKey, Vec<String>> = topics
            .iter()
            .filter(|topic| topic.geo_mode == TopicGeoMode::GeoLink)
            .map(|topic| (topic.key, linked.clone()))
            .collect();
        for (key, puller) in list_every_puller(store, layout).await? {
            if let Some(peers) = pullers.get_mut(&key)
                && puller != self.origin
                && !peers.contains(&puller)
            {
                peers.push(puller);
            }
        }
        Ok(pullers)
    }

    /// Walk the store's segments of the `geo_link` partition `prefix` of
    /// `topic` above the trim point of its manifest, and ask each of
    /// `origins` what its shadow holds past them, or past the trim point when
    /// retention removed every segment. A peer without link settings gives
    /// no answer.
    ///
    /// # Errors
    /// [`OriginRecoveryError::LinkTailUnavailable`] while a peer may hold
    /// more than the recovery can take, see [`link_tail::choose`].
    async fn probe_linked<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        (links, origins): (&PeerLinks, &[String]),
        successor_cluster_uid: u128,
        topic: &RetiredTopic,
        prefix: ObjectPrefix,
    ) -> Result<ProbedPartition, OriginRecoveryError> {
        let trim_point = match read_manifest(store, layout, &prefix).await? {
            Some(manifest) if manifest.prefix != prefix => {
                return Err(OriginRecoveryError::LinkPlan {
                    prefix,
                    reason: format!("its manifest is of {:?}", manifest.prefix),
                });
            }
            manifest => manifest.and_then(|manifest| manifest.trim_point),
        };
        let walk = walk_stored_segments(store, layout, prefix, trim_point).await?;
        let store_end = walk.end();
        let partition_id = u32::try_from(prefix.partition_id)
            .map_err(|_| OriginRecoveryError::Unrestorable(topic.key))?;
        let target = TailTarget {
            shadow: GetShadowPartitionRequest {
                origin: self.origin.clone(),
                stream_id: prefix.stream_id,
                topic_id: prefix.topic_id,
                created_revision: prefix.created_revision,
                origin_cluster_uid: self.retired_cluster_uid,
                successor_cluster_uid,
                partition_id,
            },
            store_end,
        };
        let mut peers = Vec::with_capacity(origins.len());
        for origin in origins {
            let answer = ask_peer((links, layout), origin, &target).await;
            peers.push((origin.clone(), answer));
        }
        let answers: Vec<PeerAnswer> = peers.iter().map(|(_, answer)| answer.clone()).collect();
        let choice = link_tail::choose(&answers, store_end, self.accept_link_loss);
        if choice == TailChoice::Wait {
            return Err(OriginRecoveryError::LinkTailUnavailable {
                prefix,
                peers: describe_peers(&peers),
            });
        }
        Ok(ProbedPartition {
            prefix,
            walk,
            target,
            peers,
            choice,
        })
    }

    /// Take the tail that `probed` chose, stored in pages of this attempt,
    /// and store the plan of its partition. A plan that an earlier attempt
    /// stored of the same segments up to the same cutover holds that tail
    /// already. The pages of a plan this one replaces are deleted.
    async fn take_linked<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        successor_cluster_uid: u128,
        (links, renewal): (&PeerLinks, &mut FenceRenewal),
        probed: ProbedPartition,
    ) -> Result<LinkedRecovery, OriginRecoveryError> {
        let ProbedPartition {
            prefix,
            walk,
            target,
            peers,
            choice,
        } = probed;
        let retired = self.retired_cluster_uid;
        let (source, link_loss_accepted) = match choice {
            TailChoice::Pull {
                peer,
                end,
                loss_accepted,
            } => (Some((peer, end)), loss_accepted),
            TailChoice::Nothing => (None, false),
            TailChoice::AcceptLoss => (None, true),
            TailChoice::Wait => unreachable!("a probe that waits plans nothing"),
        };
        let cutover = source.map_or(target.store_end, |(_, end)| end);
        let stored =
            stored_link_plan((store, layout), (successor_cluster_uid, retired), &prefix).await?;
        let tail_from = source.map(|(peer, _)| peers[peer].0.clone());
        let plan = match stored {
            Some(plan)
                if plan.trim_point == walk.trim_point
                    && plan.segments == walk.segments
                    && plan.cutover() == cutover =>
            {
                plan
            }
            stale => {
                let attempt = rand::random::<u128>();
                let tail = match source {
                    Some((peer, end)) => {
                        let (origin, answer) = &peers[peer];
                        let Some((_, shadow)) = answer.tail() else {
                            unreachable!("a tail comes only from a peer that holds one");
                        };
                        let pages = TailPageWriter::new(
                            (successor_cluster_uid, attempt),
                            prefix,
                            target.store_end,
                        );
                        link_tail::pull(
                            (links, renewal),
                            (origin, &target),
                            (end, shadow),
                            (store, layout),
                            pages,
                        )
                        .await
                        .map_err(|error| match error {
                            PullError::Peer(reason) => {
                                OriginRecoveryError::LinkPlan { prefix, reason }
                            }
                            PullError::Store(error) => OriginRecoveryError::Store(error),
                        })?
                    }
                    None => Vec::new(),
                };
                let plan = LinkRecoveryPlan {
                    retired_cluster_uid: retired,
                    attempt,
                    prefix,
                    trim_point: walk.trim_point,
                    segments: walk.segments.clone(),
                    tail,
                };
                if plan.holds_anything() {
                    plan.store(store, layout, successor_cluster_uid).await?;
                } else if stale.is_some() {
                    delete_plan(store, layout, successor_cluster_uid, &prefix).await?;
                }
                if let Some(stale) = stale {
                    delete_tail_pages(store, layout, successor_cluster_uid, &stale).await;
                }
                plan
            }
        };
        Ok(LinkedRecovery {
            plan,
            walk,
            target,
            peers,
            tail_from,
            link_loss_accepted,
        })
    }

    /// Ask each peer of every partition of `linked` again, through `ask`,
    /// where its shadow ends, see [`Self::confirm_linked`], then fence the
    /// retired cluster with the record and store the report.
    ///
    /// A question stops a peer's bucket catch-up for
    /// [`RECOVERY_PROBE_FENCE`], and every partition is asked again within
    /// this pass, so each shadow stays where the pass found it until the
    /// fence of its peer, renewed by the question, lapses. The pass must
    /// leave time for the record, the restore and the claim, so it asks
    /// [`ASK_AGAIN_AT_ONCE`] partitions at once, each of their peers at
    /// once, and stops once its time is up. See [`AskedAgain`] for a peer
    /// that gives no answer.
    ///
    /// # Errors
    /// [`OriginRecoveryError::LinkTailMoved`] and
    /// [`OriginRecoveryError::LinkFenceLapsed`] before the record is stored.
    /// The next attempt plans the partitions again.
    async fn confirm_and_fence<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        (successor_cluster_uid, now): (u128, IggyTimestamp),
        (scan, topics): (&FreshScan, &[RetiredTopic]),
        (recoveries, linked): (&[PartitionRecovery], &mut [LinkedRecovery]),
        ask: impl AsyncFn(&str, &TailTarget) -> PeerAnswer,
    ) -> Result<RecoveryReport, OriginRecoveryError> {
        let asked_again_at = Instant::now();
        let asked = AskedAgain::default();
        let mut confirmations = stream::iter(linked.iter_mut())
            .map(|partition| self.confirm_linked(partition, &ask, &asked))
            .buffer_unordered(ASK_AGAIN_AT_ONCE);
        while let Some(confirmed) = confirmations.next().await {
            confirmed?;
            asked_again_in_time(asked_again_at.elapsed())?;
        }
        drop(confirmations);
        asked_again_in_time(asked_again_at.elapsed())?;
        let report = self.report(successor_cluster_uid, now, scan, topics, recoveries, linked);
        self.fence_and_report(
            store,
            layout,
            successor_cluster_uid,
            now,
            (recoveries, linked),
            &report,
        )
        .await?;
        Ok(report)
    }

    /// Ask each peer of `linked` again, through `ask`, where its shadow
    /// ends, now that the tail is taken. A shadow can take batches that were
    /// on their way when the probe asked, and a partition that restarts below
    /// what a shadow holds writes other messages at offsets that shadow took.
    /// A loss that the operator accepts now and that the probe did not see
    /// is reported as accepted, with the answer that tells why, and one
    /// that the probe saw keeps the answer that told where the shadow ends.
    /// The peers are asked at once, through `asked`.
    ///
    /// # Errors
    /// [`OriginRecoveryError::LinkTailMoved`] when a shadow ends past the
    /// cutover now, or a peer may hold offsets past it whose loss the
    /// operator does not accept, see [`link_tail::confirmation`].
    async fn confirm_linked(
        &self,
        linked: &mut LinkedRecovery,
        ask: &impl AsyncFn(&str, &TailTarget) -> PeerAnswer,
        asked: &AskedAgain,
    ) -> Result<(), OriginRecoveryError> {
        let cutover = linked.plan.cutover();
        let target = &linked.target;
        let answers = join_all(
            linked
                .peers
                .iter()
                .map(|(origin, first)| asked.ask(origin, first, ask(origin.as_str(), target))),
        )
        .await;
        let mut moved = Vec::new();
        for ((origin, first), answer) in linked.peers.iter_mut().zip(answers) {
            match link_tail::confirmation(&answer, cutover, self.accept_link_loss) {
                Confirmation::Holds => {}
                Confirmation::LossAccepted => {
                    linked.link_loss_accepted = true;
                    if link_tail::replaces_in_report(&answer, first, cutover) {
                        *first = answer;
                    }
                }
                Confirmation::Moved => moved.push((origin.clone(), answer)),
            }
        }
        if moved.is_empty() {
            Ok(())
        } else {
            Err(OriginRecoveryError::LinkTailMoved {
                prefix: linked.plan.prefix,
                cutover,
                peers: describe_peers(&moved),
            })
        }
    }
}

/// Ask the peer `origin` where its shadow of `target` ends. A peer that the
/// store records as a puller of the topic, and that this cluster has no link
/// settings for, in `[geo] peers` or `[geo] recover_links`, gives no answer.
async fn ask_peer(
    (links, layout): (&PeerLinks, &KeyLayout),
    origin: &str,
    target: &TailTarget,
) -> PeerAnswer {
    if links.reaches_for_recovery(origin) {
        return link_tail::probe(links, origin, target).await;
    }
    let topic = TopicKey {
        stream_id: target.shadow.stream_id,
        topic_id: target.shadow.topic_id,
        created_revision: target.shadow.created_revision,
    };
    PeerAnswer::NoAnswer(format!(
        "the store records under {} that it pulled the topic, and this cluster has no link \
         settings for it. Add them to [[geo.recover_links]] or [[geo.peers]], or delete that \
         object once the peer holds no shadow of the topic",
        layout.puller_key(&topic, origin)
    ))
}

/// Refuse the peers of `pullers`, by topic, that the store records as
/// pullers and that `is_configured` says this cluster has no link settings
/// for, all in one error: an error per topic would take an attempt for each
/// record to delete or peer to configure.
///
/// # Errors
/// [`OriginRecoveryError::UnlinkedPullers`] naming the record of each such
/// peer.
fn refuse_unlinked_pullers(
    layout: &KeyLayout,
    pullers: &BTreeMap<TopicKey, Vec<String>>,
    is_configured: impl Fn(&str) -> bool,
) -> Result<(), OriginRecoveryError> {
    let records: Vec<String> = pullers
        .iter()
        .flat_map(|(key, origins)| {
            origins
                .iter()
                .filter(|origin| !is_configured(origin))
                .map(|origin| layout.puller_key(key, origin))
        })
        .collect();
    if records.is_empty() {
        Ok(())
    } else {
        Err(OriginRecoveryError::UnlinkedPullers {
            records: records.join(", "),
        })
    }
}

/// The questions that renew the fence of the probes while the tails are
/// pulled: for each peer, the shadow partition of `probed` that the first
/// question found it holds, or could not tell. A node notes the question
/// for every shadow of the retired cluster that it holds, so one question
/// per peer covers them all. A peer that holds no shadow of any partition
/// fences nothing.
fn renewal_questions(probed: &[ProbedPartition]) -> Vec<(String, GetShadowPartitionRequest)> {
    let mut questions: Vec<(String, GetShadowPartitionRequest)> = Vec::new();
    for partition in probed {
        for (origin, answer) in &partition.peers {
            let holds_none = matches!(answer, PeerAnswer::Holds { shadow: None, .. });
            if !holds_none && !questions.iter().any(|(asked, _)| asked == origin) {
                questions.push((origin.clone(), partition.target.shadow.clone()));
            }
        }
    }
    questions
}

/// Whether the pass that asked every peer again before the record, which
/// took `took`, leaves time to claim the root, see [`ASK_AGAIN_MAX`].
fn asked_again_in_time(took: Duration) -> Result<(), OriginRecoveryError> {
    if took > ASK_AGAIN_MAX {
        Err(OriginRecoveryError::LinkFenceLapsed { took })
    } else {
        Ok(())
    }
}

/// The `geo_link` plan of `prefix` that an earlier attempt stored, `None`
/// without one. A plan that does not decode, as one of an older format, is
/// replaced.
async fn stored_link_plan<S: ObjectStore>(
    (store, layout): (&S, &KeyLayout),
    (successor_cluster_uid, retired_cluster_uid): (u128, u128),
    prefix: &ObjectPrefix,
) -> Result<Option<LinkRecoveryPlan>, OriginRecoveryError> {
    match StoredRecoveryPlan::read(
        store,
        layout,
        (successor_cluster_uid, retired_cluster_uid),
        prefix,
    )
    .await
    {
        Ok(Some(StoredRecoveryPlan::Linked(plan))) => Ok(Some(plan)),
        Ok(Some(StoredRecoveryPlan::Placed(_)) | None) | Err(ObjectStoreError::Malformed(_)) => {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

/// Store the plan of every partition of `recoveries` that takes anything,
/// and delete the plans that earlier attempts stored for the others.
///
/// A retry before any attempt won the record can re-plan a partition down to
/// nothing, for example when a late proof disputes its first batch and the
/// cutover falls to the floor. Its stored plan goes, so the reconciler
/// installs no batches the record no longer fences. Those deletes go out
/// [`MAX_KEYS_PER_REQUEST`] keys at a time, since a recovery of many empty
/// partitions would otherwise send one request for each.
async fn store_plans<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    successor_cluster_uid: u128,
    recoveries: &[PartitionRecovery],
) -> Result<(), OriginRecoveryError> {
    let mut empty = Vec::new();
    for recovery in recoveries {
        if recovery.plan.holds_anything() {
            recovery
                .plan
                .store(store, layout, successor_cluster_uid)
                .await?;
        } else {
            empty.push(layout.recovery_plan_key(successor_cluster_uid, &recovery.plan.prefix));
        }
    }
    for keys in empty.chunks(MAX_KEYS_PER_REQUEST) {
        let outcome = store.delete(keys).await?;
        if let Some(failure) = outcome.failed.into_iter().next() {
            return Err(failure.error.into());
        }
    }
    Ok(())
}

/// Delete the `geo_link` plan that an earlier attempt stored for `prefix`,
/// which this attempt takes nothing of.
async fn delete_plan<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    successor_cluster_uid: u128,
    prefix: &ObjectPrefix,
) -> Result<(), OriginRecoveryError> {
    let key = layout.recovery_plan_key(successor_cluster_uid, prefix);
    let outcome = store.delete(std::slice::from_ref(&key)).await?;
    match outcome.failed.into_iter().next() {
        None => Ok(()),
        Some(failure) => Err(failure.error.into()),
    }
}

/// Delete the tail pages of `stale`, a plan that this attempt replaced.
/// Nothing reads them any more, so a page the delete leaves stays only as
/// garbage, which the log names.
async fn delete_tail_pages<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    successor_cluster_uid: u128,
    stale: &LinkRecoveryPlan,
) {
    let keys: Vec<String> = (0..stale.tail.len())
        .map(|index| layout.recovery_tail_key(successor_cluster_uid, stale.attempt, index))
        .collect();
    for batch in keys.chunks(MAX_KEYS_PER_REQUEST) {
        let failed = match store.delete(batch).await {
            Ok(outcome) => outcome
                .failed
                .first()
                .map(|failure| failure.error.to_string()),
            Err(error) => Some(error.to_string()),
        };
        if let Some(error) = failed {
            warn!(
                attempt = format!("{:032x}", stale.attempt),
                %error,
                "the tail pages of a replaced recovery plan could not all be deleted"
            );
            return;
        }
    }
}

impl LinkedPartitionReport {
    fn of(recovery: &LinkedRecovery) -> Self {
        let plan = &recovery.plan;
        Self {
            stream_id: plan.prefix.stream_id,
            topic_id: plan.prefix.topic_id,
            partition_id: plan.prefix.partition_id,
            created_revision: plan.prefix.created_revision,
            store_from: plan.segments.first().map(|segment| segment.start_offset),
            store_through: plan.segments.last().map(|segment| segment.end_offset),
            store_stopped_at: recovery.walk.stopped_at.as_ref().map(|(start, _)| *start),
            store_stop_reason: recovery
                .walk
                .stopped_at
                .as_ref()
                .map(|(_, reason)| stop_reason(reason)),
            segments_left_out: recovery.walk.left_out,
            tail_from: recovery.tail_from.clone(),
            cutover_through: plan.cutover().checked_sub(1),
            peers: recovery
                .peers
                .iter()
                .map(|(origin, answer)| PeerReport {
                    origin: origin.clone(),
                    end: match answer {
                        PeerAnswer::Holds { end, .. }
                        | PeerAnswer::HoldsAtLeast { end, .. }
                        | PeerAnswer::Gap { end, .. } => Some(*end),
                        PeerAnswer::NoAnswer(_) => None,
                    },
                    reason: match answer {
                        PeerAnswer::Holds { .. } => None,
                        PeerAnswer::Gap { first, .. } => Some(format!(
                            "its shadow goes on at {first}, above the store's end"
                        )),
                        PeerAnswer::HoldsAtLeast { reason, .. } | PeerAnswer::NoAnswer(reason) => {
                            Some(reason.clone())
                        }
                    },
                })
                .collect(),
            link_loss_accepted: recovery.link_loss_accepted,
        }
    }
}

fn stop_reason(reason: &StopReason) -> String {
    match reason {
        StopReason::Incomplete => "incomplete".to_owned(),
        StopReason::Gone => "gone".to_owned(),
        StopReason::Unreadable(error) => format!("unreadable: {error}"),
        StopReason::Metadata(error) => format!("metadata: {error}"),
        StopReason::NoChecksum => "no_checksum".to_owned(),
        StopReason::Hole { previous_end } => format!("hole_after: {previous_end}"),
        StopReason::Overlap { previous_end } => format!("overlap_with: {previous_end}"),
    }
}

/// The peers and why each gave no answer, for the log.
fn describe_peers(peers: &[(String, PeerAnswer)]) -> String {
    if peers.is_empty() {
        return "no peer has link settings".to_owned();
    }
    peers
        .iter()
        .map(|(origin, answer)| match answer {
            PeerAnswer::NoAnswer(reason) => format!("{origin}: {reason}"),
            PeerAnswer::Holds { end, .. } => format!("{origin}: holds up to {end}"),
            PeerAnswer::HoldsAtLeast { end, reason, .. } => {
                format!("{origin}: holds up to {end} at least, {reason}")
            }
            PeerAnswer::Gap { first, end } => {
                format!("{origin}: holds {first}..{end}, above the store's end")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

impl PartitionReport {
    fn of(recovery: &PartitionRecovery, geo_mode: TopicGeoMode) -> Self {
        let plan = &recovery.plan;
        let last = |end: u64| end.checked_sub(1);
        Self {
            stream_id: plan.prefix.stream_id,
            topic_id: plan.prefix.topic_id,
            partition_id: plan.prefix.partition_id,
            created_revision: plan.prefix.created_revision,
            floor: last(plan.published_end()),
            proven_through: last(plan.proven_end),
            cutover_through: last(plan.cutover()),
            proven_batches: recovery.proven_batches(),
            adopted_batches: recovery.adopted_batches(),
            conflict_at: recovery.conflict_at,
            dropped: recovery
                .dropped
                .iter()
                .map(|dropped| DroppedReport {
                    object_id: format!("{:032x}", dropped.object_id.get()),
                    position: dropped.position,
                    first_offset: dropped.offsets.start,
                    last_offset: dropped.offsets.end.saturating_sub(1),
                    reason: drop_reason(dropped.reason).to_owned(),
                })
                .collect(),
            segments_taken_back: recovery.taken_back,
            segments_left: recovery
                .left
                .iter()
                .map(|left| SegmentLeftReport {
                    first_offset: left.start_offset,
                    last_offset: left.end_offset,
                    reason: left_reason(&left.reason),
                })
                .collect(),
            geo_mode: match geo_mode {
                TopicGeoMode::Geo => "geo",
                TopicGeoMode::GeoTiered => "geo_tiered",
                TopicGeoMode::GeoLink => "geo_link",
            }
            .to_owned(),
            unuploaded_tail_lost: geo_mode == TopicGeoMode::GeoTiered
                || plan
                    .manifest
                    .as_ref()
                    .is_some_and(|manifest| manifest.may_hold_unpublished_whole_batches),
        }
    }
}

const fn drop_reason(reason: DropReason) -> &'static str {
    match reason {
        DropReason::ProvenPastGap => "proven_past_gap",
        DropReason::InvalidProof => "invalid_proof",
        DropReason::OverlapsProven => "overlaps_proven",
        DropReason::LostOverlap => "lost_overlap",
        DropReason::PastGap => "past_gap",
        DropReason::AdoptionOff => "adoption_off",
        DropReason::ProofsConflict => "proofs_conflict",
        DropReason::InvalidProducer => "invalid_producer",
    }
}

fn left_reason(reason: &LeftReason) -> String {
    match reason {
        LeftReason::Incomplete => "incomplete".to_owned(),
        LeftReason::Gone => "gone".to_owned(),
        LeftReason::EarlierCluster => "earlier_cluster".to_owned(),
        LeftReason::Metadata(error) => format!("metadata: {error}"),
        LeftReason::NoChecksum => "no_checksum".to_owned(),
        LeftReason::Overlaps => "overlaps".to_owned(),
        LeftReason::PastGap => "past_gap".to_owned(),
        LeftReason::LogFull => "log_full".to_owned(),
    }
}

fn skip_reason(reason: &SkipReason) -> String {
    match reason {
        SkipReason::NotSelfDescribing => "not_self_describing".to_owned(),
        SkipReason::Unreadable(error) => format!("unreadable: {error}"),
        SkipReason::OtherCluster(cluster_uid) => format!("other_cluster: {cluster_uid:032x}"),
        SkipReason::Gone => "gone".to_owned(),
    }
}

/// One geo topic of the retired cluster, as the recovery restores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetiredTopic {
    /// The stream and topic ids and the revision of the topic's partitions.
    pub key: TopicKey,
    pub stream_name: String,
    pub topic_name: String,
    pub partition_count: u32,
    /// The `[geo] origin` of the retired cluster.
    pub origin: String,
    pub geo_mode: TopicGeoMode,
    pub compression: TopicCompression,
    /// How long a message lives, in microseconds, `u64::MAX` for ever.
    pub message_expiry: u64,
    /// The most bytes the topic holds, `u64::MAX` without a limit.
    pub max_topic_size: u64,
    /// When the retired cluster deleted the topic, `None` while it held it.
    pub deleted_at: Option<u64>,
    /// When the retired cluster described the topic, so that the newest
    /// description names its stream.
    pub described_at: u64,
    /// The topic's own `tombstone_grace` in microseconds, zero for none.
    pub tombstone_grace: u64,
    /// The topic's own `read_cache_size` and `read_ahead` in bytes, `None`
    /// for one that it does not set.
    pub read_cache_size: Option<u64>,
    pub read_ahead: Option<u64>,
}

/// Every geo topic that the retired cluster `retired_cluster_uid` described
/// in the store under `layout`, deleted ones too. The one place that knows
/// where the descriptions are: the object of each topic under
/// [`KeyLayout::topics_prefix`]. Objects of another cluster describe nothing.
///
/// # Errors
/// [`OriginRecoveryError::UndecodableTopic`] for a listed object that does
/// not decode, which can be one of the retired cluster's topics, and the
/// store's error for a listing or a read that failed.
pub async fn read_retired_topics<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    retired_cluster_uid: u128,
) -> Result<Vec<RetiredTopic>, OriginRecoveryError> {
    let mut topics = Vec::new();
    for key in list_topic_keys(store, layout).await? {
        let object = match TopicObject::read(store, layout, &key).await? {
            TopicRead::Found(object) => object,
            TopicRead::Missing => continue,
            TopicRead::Invalid(error) => {
                return Err(OriginRecoveryError::UndecodableTopic {
                    key,
                    marker: format_marker(store, layout, &key).await,
                    error,
                });
            }
        };
        if object.cluster_uid == retired_cluster_uid {
            topics.push(RetiredTopic::from(object));
        }
    }
    Ok(topics)
}

impl From<TopicObject> for RetiredTopic {
    fn from(object: TopicObject) -> Self {
        Self {
            key: object.key,
            stream_name: object.stream_name,
            topic_name: object.topic_name,
            partition_count: object.partition_count,
            origin: object.origin,
            geo_mode: object.geo_mode,
            compression: object.compression,
            message_expiry: object.message_expiry,
            max_topic_size: object.max_topic_size,
            deleted_at: match object.state {
                TopicState::Live => None,
                TopicState::Tombstone { deleted_at } => Some(deleted_at),
            },
            described_at: object.published_at,
            tombstone_grace: object.tombstone_grace,
            read_cache_size: object.read_cache_size,
            read_ahead: object.read_ahead,
        }
    }
}

/// The length of the magic that starts a topic object and names its format.
const FORMAT_MARKER_LEN: u64 = 8;

/// The format marker of the topic object under `key`, escaped as text,
/// empty when the read fails.
async fn format_marker<S: ObjectStore>(store: &S, layout: &KeyLayout, key: &TopicKey) -> String {
    store
        .get_range(&layout.topic_key(key), 0..FORMAT_MARKER_LEN)
        .await
        .map_or_default(|range| range.bytes.escape_ascii().to_string())
}

/// Whether replica 0 recovers now: only when the operator named the retired
/// cluster, the store names exactly that cluster, and this node is the
/// claimer and the caught-up metadata primary.
#[must_use]
pub const fn may_recover(
    claimer: bool,
    retired_cluster_uid: Option<u128>,
    found: Option<u128>,
    caught_up_primary: bool,
) -> bool {
    match (retired_cluster_uid, found) {
        (Some(retired), Some(found)) => claimer && caught_up_primary && retired == found,
        _ => false,
    }
}

/// The name of each stream the topics name, by its id there, from the
/// newest object of the stream.
fn streams_of(topics: &[RetiredTopic]) -> BTreeMap<u64, String> {
    let mut newest: BTreeMap<u64, &RetiredTopic> = BTreeMap::new();
    for topic in topics {
        let entry = newest.entry(topic.key.stream_id).or_insert(topic);
        if topic.described_at > entry.described_at {
            *entry = topic;
        }
    }
    newest
        .into_iter()
        .map(|(stream_id, topic)| (stream_id, topic.stream_name.clone()))
        .collect()
}

/// How many partitions the won record names for each topic it pins. The
/// record lists one entry per partition, so the count is the partition count
/// the record pinned for the topic. One pass over the record, so a retry of
/// a recovery with many topics does not walk every partition once per topic.
fn pinned_partition_counts(record: &RecoveryRecord) -> BTreeMap<TopicKey, u32> {
    let mut counts = BTreeMap::new();
    for cutover in &record.partitions {
        let key = TopicKey {
            stream_id: cutover.prefix.stream_id,
            topic_id: cutover.prefix.topic_id,
            created_revision: cutover.prefix.created_revision,
        };
        *counts.entry(key).or_insert(0_u32) += 1;
    }
    counts
}

/// The keys of the retired cluster's objects that `plan` reads: the `.log`
/// and the `.index` of each segment it lists, and each fresh object that holds
/// one of its batches.
fn plan_object_keys(layout: &KeyLayout, plan: &StoredRecoveryPlan) -> Vec<String> {
    const OBJECTS: [SegmentObject; 2] = [SegmentObject::Log, SegmentObject::Index];
    match plan {
        StoredRecoveryPlan::Placed(plan) => {
            let fresh: BTreeSet<u128> = plan
                .batches
                .iter()
                .map(|batch| batch.placement.object_id)
                .collect();
            plan.manifest
                .iter()
                .flat_map(|manifest| &manifest.segments)
                .flat_map(|segment| {
                    OBJECTS.map(|object| {
                        layout.long_term_key(&LongTermKey {
                            prefix: plan.prefix,
                            start_offset: segment.start_offset,
                            end_offset: segment.end_offset,
                            object,
                        })
                    })
                })
                .chain(
                    fresh
                        .into_iter()
                        .map(|object_id| layout.fresh_key(object_id)),
                )
                .collect()
        }
        StoredRecoveryPlan::Linked(plan) => plan
            .segments
            .iter()
            .flat_map(|segment| {
                OBJECTS.map(|object| {
                    layout.segment_key(&SegmentKey {
                        prefix: plan.prefix,
                        start_offset: segment.start_offset,
                        object,
                    })
                })
            })
            .collect(),
    }
}

/// The stream ids the won record restores, so the empty-store check knows a
/// restored stream whose topics it has not loaded yet.
fn restored_stream_ids(won: Option<&RecoveryRecord>) -> BTreeSet<u64> {
    won.into_iter()
        .flat_map(|record| {
            record
                .partitions
                .iter()
                .map(|cutover| cutover.prefix.stream_id)
        })
        .collect()
}

/// Refuse a cluster whose metadata holds a stream that the recovery does not
/// restore: its ids or revisions could take the retired cluster's.
fn check_metadata_holds_only(
    shard: &ServerShard,
    retired_cluster_uid: u128,
    streams: &BTreeMap<u64, String>,
    won: Option<&RecoveryRecord>,
) -> Result<(), OriginRecoveryError> {
    let restored = restored_stream_ids(won);
    let foreign = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| foreign_stream(inner, retired_cluster_uid, streams, &restored));
    foreign.map_or(Ok(()), |stream_id| {
        Err(OriginRecoveryError::NotEmpty(stream_id))
    })
}

/// The first stream in metadata that neither the retired cluster's live
/// topics name nor an earlier attempt of this recovery restored, `None` when
/// every stream belongs to the recovery. A retried recovery reads the live
/// topics again, so a stream the retired cluster tombstoned since an earlier
/// attempt restored it is no longer in `streams`. Its restored topics still
/// carry the recovery's mark, and a stream whose only topic was tombstoned
/// before its restore still has its id in the won record's
/// `restored_stream_ids`, so neither is foreign.
pub fn foreign_stream(
    inner: &StreamsInner,
    retired_cluster_uid: u128,
    streams: &BTreeMap<u64, String>,
    restored_stream_ids: &BTreeSet<u64>,
) -> Option<usize> {
    inner.items.iter().find_map(|(stream_id, stream)| {
        let restored = streams
            .get(&(stream_id as u64))
            .is_some_and(|name| **name == *stream.name && stream.shadow.is_none())
            || stream
                .topics
                .iter()
                .any(|(_, topic)| topic.recovered_from == Some(retired_cluster_uid))
            || (stream.shadow.is_none() && restored_stream_ids.contains(&(stream_id as u64)));
        (!restored).then_some(stream_id)
    })
}

/// The manifest of `prefix`, `None` when the store holds none.
async fn read_manifest<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
) -> Result<Option<PartitionManifest>, OriginRecoveryError> {
    let key = layout.manifest_key(prefix);
    let size = match store.head(&key).await {
        Ok(head) => head.size,
        Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let read = match store.get_range(&key, 0..size).await {
        Ok(read) => read,
        Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    PartitionManifest::decode(&read.bytes)
        .map(Some)
        .map_err(|error| OriginRecoveryError::Manifest {
            prefix: *prefix,
            error,
        })
}

/// Store the report `bytes` under `key`, replacing what is there.
async fn put_report<S: ObjectStore>(
    store: &S,
    key: &str,
    bytes: Bytes,
) -> Result<(), OriginRecoveryError> {
    let options = PutOptions {
        mode: PutMode::Overwrite,
        metadata: UserMetadata::default(),
        crc32c: None,
        ..PutOptions::default()
    };
    let _: PutOutcome = store.put(key, PutBody::from_bytes(bytes), &options).await?;
    Ok(())
}

/// The bytes of the object under `key`, `None` when it is not in the store.
async fn read_object<S: ObjectStore>(
    store: &S,
    key: &str,
) -> Result<Option<Bytes>, OriginRecoveryError> {
    let size = match store.head(key).await {
        Ok(meta) => meta.size,
        Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    match store.get_range(key, 0..size).await {
        Ok(read) => Ok(Some(read.bytes)),
        Err(ObjectStoreError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Restore every stream, then every topic in the order of its revision, and
/// record the recovery.
async fn restore_metadata(
    shard: &ServerShard,
    retired_cluster_uid: u128,
    origin: &str,
    streams: &BTreeMap<u64, String>,
    topics: &[RetiredTopic],
) -> Result<(), OriginRecoveryError> {
    for (stream_id, name) in streams {
        let name = WireName::new(name).map_err(|_| {
            OriginRecoveryError::Unrestorable(TopicKey {
                stream_id: *stream_id,
                topic_id: 0,
                created_revision: 0,
            })
        })?;
        submit(
            shard,
            ShadowTopicRequest::RestoreStream {
                source: restored_source(origin, retired_cluster_uid, *stream_id),
                name,
            },
        )
        .await?;
    }
    // Read back each time, so an attempt after a restart or a refused
    // operation goes on from what committed.
    while let Some(request) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| next_restoration(inner, retired_cluster_uid, origin, topics))?
    {
        submit(shard, request).await?;
    }
    // Last, so a peer follows this cluster only once it holds every topic
    // that the store had, and also when the store had none.
    submit(
        shard,
        ShadowTopicRequest::FinishRecovery {
            source: restored_source(origin, retired_cluster_uid, 0),
        },
    )
    .await
}

fn restored_source(origin: &str, retired_cluster_uid: u128, stream_id: u64) -> ShadowStream {
    ShadowStream {
        origin: origin.to_owned(),
        cluster_uid: retired_cluster_uid,
        stream_id,
    }
}

/// The next operation that restores `topics`, sorted by revision, from
/// committed metadata, `None` once each topic holds its partitions. The first
/// batch of every topic comes before any batch that adds the rest: a first
/// batch creates its topic at the topic's revision, which must be above every
/// committed revision, and a batch that adds partitions raises that revision,
/// which could take the revision of the next topic. A topic that a restore
/// created already gets no first batch again, so its partitions are not
/// reserved twice.
fn next_restoration(
    inner: &StreamsInner,
    retired_cluster_uid: u128,
    origin: &str,
    topics: &[RetiredTopic],
) -> Result<Option<ShadowTopicRequest>, OriginRecoveryError> {
    let mut growth = None;
    for topic in topics {
        let unrestorable = || OriginRecoveryError::Unrestorable(topic.key);
        let stream_id = u32::try_from(topic.key.stream_id).map_err(|_| unrestorable())?;
        let topic_id = u32::try_from(topic.key.topic_id).map_err(|_| unrestorable())?;
        let target = ShadowTopicTarget {
            stream_id,
            source: restored_source(origin, retired_cluster_uid, topic.key.stream_id),
            topic_id,
            created_revision: topic.key.created_revision,
        };
        let Some(held) = restored_partitions(inner, &target) else {
            let create = restored_topic(stream_id, topic).ok_or_else(unrestorable)?;
            return Ok(Some(ShadowTopicRequest::RestoreTopic {
                target,
                create: Box::new(create),
            }));
        };
        if growth.is_some() {
            continue;
        }
        let held = u32::try_from(held).map_err(|_| unrestorable())?;
        if let Some((added, partition_count)) = next_restore_batch(held, topic.partition_count) {
            growth = Some(ShadowTopicRequest::RestorePartitions {
                create: Box::new(CreatePartitionsWithAssignmentsRequest {
                    request: CreatePartitionsRequest {
                        stream_id: WireIdentifier::numeric(stream_id),
                        topic_id: WireIdentifier::numeric(topic_id),
                        partitions_count: added,
                    },
                    partitions: Vec::new(),
                }),
                target,
                partition_count,
            });
        }
    }
    Ok(growth)
}

/// The next batch of a restored topic that holds `held` of its
/// `partition_count` partitions: how many it adds and the count it brings
/// the topic to, `None` once it holds them all. A batch adds at most
/// [`MAX_PARTITIONS_PER_REQUEST`], as the restore of the topic holds, and
/// the metadata primary adds fewer when their assignments would not fit a
/// prepare.
///
/// No node serves a restored partition before the recovery replaces the
/// store identity, after every batch, and the stored topic object keeps the
/// whole count, so a topic that holds only some of its partitions is never
/// taken for complete.
fn next_restore_batch(held: u32, partition_count: u32) -> Option<(u32, u32)> {
    let added = partition_count
        .checked_sub(held)
        .filter(|missing| *missing > 0)?
        .min(MAX_PARTITIONS_PER_REQUEST);
    Some((added, held + added))
}

async fn submit(
    shard: &ServerShard,
    request: ShadowTopicRequest,
) -> Result<(), OriginRecoveryError> {
    let proposal = format!("{request:?}");
    match shard
        .plane
        .metadata()
        .submit_shadow_topic_in_process(request, shard.bus_max_message_size())
        .await
    {
        Ok(0) => Ok(()),
        Ok(code) => Err(OriginRecoveryError::Refused { proposal, code }),
        Err(error) => Err(OriginRecoveryError::Submit(error)),
    }
}

/// The create of the geo topic that `object` describes, in the restored
/// stream `stream_id`, without the partition assignments that the metadata
/// primary fills in. It holds at most [`MAX_PARTITIONS_PER_REQUEST`]
/// partitions, and the batches of [`next_restore_batch`] add the rest.
fn restored_topic(
    stream_id: u32,
    object: &RetiredTopic,
) -> Option<CreateTopicWithAssignmentsRequest> {
    let options = TopicCreateOptions {
        compression_algorithm: Some(match object.compression {
            TopicCompression::None => CompressionAlgorithm::None,
            TopicCompression::Gzip => CompressionAlgorithm::Gzip,
        }),
        message_expiry: Some(match object.message_expiry {
            u64::MAX => IggyExpiry::NeverExpire,
            micros => IggyExpiry::ExpireDuration(IggyDuration::from(micros)),
        }),
        max_topic_size: Some(match object.max_topic_size {
            u64::MAX => MaxTopicSize::Unlimited,
            bytes => MaxTopicSize::Custom(IggyByteSize::from(bytes)),
        }),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(match object.geo_mode {
            TopicGeoMode::Geo => GeoMode::Geo,
            TopicGeoMode::GeoTiered => GeoMode::GeoTiered,
            TopicGeoMode::GeoLink => GeoMode::GeoLink,
        }),
        // Only a `geo_link` topic that tiers has an object.
        tiered_storage: (object.geo_mode == TopicGeoMode::GeoLink).then_some(true),
        // The only duration of the topic that its object records.
        geo_durations: GeoTopicDurations {
            tombstone_grace: (object.tombstone_grace != 0)
                .then(|| IggyDuration::from(object.tombstone_grace)),
            ..GeoTopicDurations::default()
        },
        read_cache: TopicReadCache {
            size: object.read_cache_size.map(IggyByteSize::from),
            read_ahead: object.read_ahead.map(IggyByteSize::from),
        },
        ..TopicCreateOptions::default()
    };
    Some(CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: object.partition_count.min(MAX_PARTITIONS_PER_REQUEST),
            name: WireName::new(&object.topic_name).ok()?,
            options: options.to_wire().ok()?,
        },
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
        initial_segments_count: 0,
    })
}

fn log_report(report: &RecoveryReport, key: &str) {
    for partition in &report.partitions {
        info!(
            stream_id = partition.stream_id,
            topic_id = partition.topic_id,
            partition_id = partition.partition_id,
            floor = ?partition.floor,
            proven_through = ?partition.proven_through,
            cutover_through = ?partition.cutover_through,
            proven_batches = partition.proven_batches,
            adopted_batches = partition.adopted_batches,
            dropped_batches = partition.dropped.len(),
            segments_taken_back = partition.segments_taken_back,
            geo_mode = partition.geo_mode.as_str(),
            "recovered a geo partition of the retired cluster"
        );
        if let Some(left) = partition.segments_left.first() {
            warn!(
                stream_id = partition.stream_id,
                topic_id = partition.topic_id,
                partition_id = partition.partition_id,
                first_offset = left.first_offset,
                last_offset = left.last_offset,
                reason = left.reason,
                left_out = partition.segments_left.len(),
                "the store holds long-term segments that the retired cluster's manifest does not \
                 list and the recovery does not take; the rebuilt cluster deletes them later, so \
                 copy any you need first; the report names each one"
            );
        }
        if partition.unuploaded_tail_lost {
            warn!(
                stream_id = partition.stream_id,
                topic_id = partition.topic_id,
                partition_id = partition.partition_id,
                cutover_through = ?partition.cutover_through,
                "the topic is geo_tiered, or the retired cluster's last manifest of this \
                 partition says it may have committed whole batches that only its disks held \
                 before a switch to geo; what it committed past the cutover and had not yet \
                 written to the store is lost, and the store does not record how much"
            );
        }
        if let Some(conflict_at) = partition.conflict_at {
            warn!(
                stream_id = partition.stream_id,
                topic_id = partition.topic_id,
                partition_id = partition.partition_id,
                conflict_at,
                "two proofs bind one offset to different batches, or a proof crosses the floor; \
                 the partition is recovered below conflict_at and nothing after it is adopted"
            );
        }
    }
    for partition in &report.linked_partitions {
        info!(
            stream_id = partition.stream_id,
            topic_id = partition.topic_id,
            partition_id = partition.partition_id,
            store_from = ?partition.store_from,
            store_through = ?partition.store_through,
            tail_from = ?partition.tail_from,
            cutover_through = ?partition.cutover_through,
            "recovered a geo_link partition of the retired cluster"
        );
        if let Some(stopped_at) = partition.store_stopped_at {
            warn!(
                stream_id = partition.stream_id,
                topic_id = partition.topic_id,
                partition_id = partition.partition_id,
                stopped_at,
                reason = ?partition.store_stop_reason,
                left_out = partition.segments_left_out,
                "the walk of a geo_link partition's segments in the store stopped before one it \
                 lists; the partition is recovered below it"
            );
        }
        if partition.link_loss_accepted {
            for peer in partition.peers.iter().filter(|peer| peer.reason.is_some()) {
                warn!(
                    stream_id = partition.stream_id,
                    topic_id = partition.topic_id,
                    partition_id = partition.partition_id,
                    peer = peer.origin,
                    end = ?peer.end,
                    reason = ?peer.reason,
                    cutover_through = ?partition.cutover_through,
                    "recover_accept_link_loss is set and the recovery went on without this \
                     linked peer; what its shadow holds past the cutover is lost"
                );
            }
        }
    }
    info!(
        retired_cluster_uid = report.retired_cluster_uid,
        successor_cluster_uid = report.successor_cluster_uid,
        partitions = report.partitions.len() + report.linked_partitions.len(),
        skipped_objects = report.skipped_objects.len(),
        report = key,
        "the retired cluster's geo topics are recovered and this cluster owns the store; \
         the report lists what each partition took and dropped"
    );
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code reuses names and discards results it does not assert on"
)]
mod tests {
    use super::*;
    use crate::dispatch::test_support::assert_shadow_topic_at_frame_limit;
    use futures::executor::block_on;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_object_store::{MemoryStore, RecordingStore, StoreCall};
    use metadata::stm::StateHandler;
    use partitions::RecoveryPlan;

    const RETIRED: u128 = 0x0a0a;

    #[test]
    fn given_each_node_state_when_deciding_to_recover_should_recover_only_what_the_operator_named()
    {
        // (row, claimer, retired cluster named, cluster the store names,
        // caught-up primary, recovers)
        for (row, claimer, retired, found, primary, recovers) in [
            (
                "no recovery asked for",
                true,
                None,
                Some(RETIRED),
                true,
                false,
            ),
            (
                "the store names another cluster",
                true,
                Some(RETIRED),
                Some(7),
                true,
                false,
            ),
            (
                "bytes no cluster wrote",
                true,
                Some(RETIRED),
                None,
                true,
                false,
            ),
            (
                "replica 1",
                false,
                Some(RETIRED),
                Some(RETIRED),
                true,
                false,
            ),
            (
                "replica 0 as backup",
                true,
                Some(RETIRED),
                Some(RETIRED),
                false,
                false,
            ),
            (
                "replica 0 primary, asked for this cluster",
                true,
                Some(RETIRED),
                Some(RETIRED),
                true,
                true,
            ),
        ] {
            assert_eq!(
                may_recover(claimer, retired, found, primary),
                recovers,
                "{row}"
            );
        }
    }

    fn object(stream_id: u64, stream_name: &str, described_at: u64) -> RetiredTopic {
        RetiredTopic {
            key: TopicKey {
                stream_id,
                topic_id: 1,
                created_revision: described_at,
            },
            stream_name: stream_name.to_owned(),
            topic_name: "payments".to_owned(),
            partition_count: 2,
            origin: "dc-a".to_owned(),
            geo_mode: TopicGeoMode::Geo,
            compression: TopicCompression::Gzip,
            message_expiry: 60_000_000,
            max_topic_size: u64::MAX,
            deleted_at: None,
            described_at,
            tombstone_grace: 0,
            read_cache_size: None,
            read_ahead: None,
        }
    }

    /// The object of topic 1 of stream `stream_id`, which `cluster_uid`
    /// describes.
    fn described(stream_id: u64, cluster_uid: u128) -> TopicObject {
        TopicObject {
            key: TopicKey {
                stream_id,
                topic_id: 1,
                created_revision: 9,
            },
            origin: "dc-a".to_owned(),
            cluster_uid,
            stream_name: format!("stream-{stream_id}"),
            topic_name: "payments".to_owned(),
            partition_count: 2,
            compression: TopicCompression::None,
            max_message_size: 1024,
            message_expiry: u64::MAX,
            max_topic_size: 4096,
            geo_mode: TopicGeoMode::Geo,
            created_at: 1,
            published_at: 2,
            state: TopicState::Live,
            tombstone_grace: 0,
            read_cache_size: Some(4 * 1024 * 1024),
            read_ahead: None,
        }
    }

    #[test]
    fn given_topic_objects_of_two_clusters_when_reading_the_retired_topics_should_describe_the_retired_ones_deleted_too()
     {
        let store = MemoryStore::new();
        let layout = KeyLayout::new("iggy").unwrap();
        for object in [
            described(1, RETIRED),
            described(2, RETIRED).into_tombstone(77),
            described(3, 7),
        ] {
            block_on(object.put(&store, &layout)).unwrap();
        }

        let topics = block_on(read_retired_topics(&store, &layout, RETIRED)).unwrap();

        let found: Vec<_> = topics
            .iter()
            .map(|topic| (topic.key.stream_id, topic.deleted_at, topic.max_topic_size))
            .collect();
        assert_eq!(found, [(1, None, 4096), (2, Some(77), 4096)]);
        assert_eq!(topics[0], RetiredTopic::from(described(1, RETIRED)));
    }

    #[test]
    fn given_a_topic_object_that_does_not_decode_when_reading_the_retired_topics_should_refuse_naming_it_and_its_format_marker()
     {
        let layout = KeyLayout::new("iggy").unwrap();
        let broken = described(2, 7);
        let encoded = broken.encode().unwrap();
        let mut older = encoded.clone();
        older[..8].copy_from_slice(b"IGGYTOP2");
        let mut damaged = encoded;
        *damaged.last_mut().unwrap() ^= 1;
        for (row, bytes, marker) in [
            ("an older format", older, "IGGYTOP2"),
            ("damaged bytes", damaged, "IGGYTOP3"),
            ("no topic object", b"garbage".to_vec(), "garbage"),
        ] {
            let store = MemoryStore::new();
            block_on(described(1, RETIRED).put(&store, &layout)).unwrap();
            let expected = TopicObject::decode(&bytes).unwrap_err();
            block_on(store.put(
                &layout.topic_key(&broken.key),
                PutBody::from_bytes(bytes),
                &PutOptions::default(),
            ))
            .unwrap();

            let Err(OriginRecoveryError::UndecodableTopic {
                key,
                marker: found,
                error,
            }) = block_on(read_retired_topics(&store, &layout, RETIRED))
            else {
                panic!("{row}: the read described the topics without the broken one");
            };

            assert_eq!(
                (key, found.as_str(), error),
                (broken.key, marker, expected),
                "{row}"
            );
        }
    }

    #[test]
    fn given_topics_of_a_renamed_stream_when_restoring_should_name_it_after_the_newest_object() {
        let streams = streams_of(&[
            object(3, "orders", 10),
            object(3, "orders-renamed", 20),
            object(5, "payments", 5),
        ]);

        assert_eq!(
            streams,
            BTreeMap::from([(3, "orders-renamed".to_owned()), (5, "payments".to_owned())])
        );
    }

    fn cutover(
        stream_id: u64,
        topic_id: u64,
        revision: u64,
        partition_id: u64,
    ) -> RecoveredCutover {
        RecoveredCutover {
            prefix: ObjectPrefix {
                stream_id,
                topic_id,
                partition_id,
                created_revision: revision,
            },
            published_end: 0,
            proven_end: 0,
            cutover: 0,
        }
    }

    fn record(partitions: Vec<RecoveredCutover>) -> RecoveryRecord {
        RecoveryRecord {
            retired_cluster_uid: RETIRED,
            successor_cluster_uid: 0x0b0b,
            recovered_at: 1,
            adopted_unproven: false,
            partitions,
        }
    }

    /// A retry pins each topic to the partition count the won record names, so
    /// a topic the lost cluster tombstoned or resized since does not shrink.
    #[test]
    fn given_a_won_record_when_counting_a_topics_partitions_should_match_its_prefixes() {
        let record = record(vec![
            cutover(1, 2, 7, 0),
            cutover(1, 2, 7, 1),
            cutover(1, 3, 7, 0),
        ]);
        let key = |stream_id, topic_id, created_revision| TopicKey {
            stream_id,
            topic_id,
            created_revision,
        };

        let counts = pinned_partition_counts(&record);

        assert_eq!(counts.get(&key(1, 2, 7)), Some(&2));
        assert_eq!(counts.get(&key(1, 3, 7)), Some(&1));
        // A different revision under the same ids is another incarnation.
        assert_eq!(counts.get(&key(1, 2, 8)), None);
        assert_eq!(counts.get(&key(9, 9, 7)), None);
        assert_eq!(counts.len(), 2);
    }

    /// The retired cluster's sweep deleted the object of a topic that the won
    /// record pins between two attempts. The retry refuses to go on without
    /// it, so the recovery never finishes without a topic it committed to.
    #[test]
    fn given_a_won_record_that_pins_a_topic_without_an_object_when_reading_the_topics_should_refuse()
     {
        let store = MemoryStore::new();
        let layout = KeyLayout::new("iggy").unwrap();
        block_on(described(1, RETIRED).put(&store, &layout)).unwrap();
        let recovery = OriginRecovery {
            retired_cluster_uid: RETIRED,
            adopt_unproven: false,
            accept_link_loss: false,
            origin: "dc-a".to_owned(),
        };
        let both = record(vec![
            cutover(1, 1, 9, 0),
            cutover(1, 1, 9, 1),
            cutover(2, 1, 9, 0),
        ]);
        let present = record(vec![cutover(1, 1, 9, 0)]);

        let refused = block_on(recovery.live_topics(&store, &layout, Some(&both)));
        let pinned = block_on(recovery.live_topics(&store, &layout, Some(&present))).unwrap();

        assert!(
            matches!(
                refused,
                Err(OriginRecoveryError::PinnedTopicGone(TopicKey {
                    stream_id: 2,
                    topic_id: 1,
                    created_revision: 9,
                }))
            ),
            "{refused:?}"
        );
        assert_eq!(
            pinned
                .iter()
                .map(|topic| (topic.key.stream_id, topic.partition_count))
                .collect::<Vec<_>>(),
            [(1, 1)]
        );
    }

    /// A retry that re-plans more partitions down to nothing than one request
    /// can name deletes their stored plans a batch at a time, not with one
    /// request for each partition.
    #[test]
    fn given_more_empty_plans_than_one_request_names_when_storing_the_plans_should_delete_them_in_batches()
     {
        let layout = KeyLayout::new("iggy").unwrap();
        let store = RecordingStore::new(MemoryStore::new());
        let calls = store.calls();
        let empty = |partition_id| PartitionRecovery {
            plan: RecoveryPlan {
                retired_cluster_uid: RETIRED,
                prefix: ObjectPrefix {
                    stream_id: 1,
                    topic_id: 2,
                    partition_id,
                    created_revision: 7,
                },
                manifest: None,
                proven_end: 0,
                batches: Vec::new(),
            },
            dropped: Vec::new(),
            conflict_at: None,
            taken_back: 0,
            left: Vec::new(),
        };
        let partitions = u64::try_from(MAX_KEYS_PER_REQUEST).unwrap() + 1;
        let recoveries: Vec<_> = (0..partitions).map(empty).collect();

        block_on(store_plans(&store, &layout, 0x0b0b, &recoveries)).unwrap();

        let batches: Vec<_> = calls
            .all()
            .into_iter()
            .filter_map(|call| {
                if let StoreCall::Delete { keys } = call {
                    Some(keys.len())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(calls.all().len(), 2, "only deletes reach the store");
        assert_eq!(batches, [MAX_KEYS_PER_REQUEST, 1]);
    }

    #[test]
    fn given_a_won_record_when_collecting_its_stream_ids_should_list_each_once() {
        let record = record(vec![
            cutover(1, 2, 7, 0),
            cutover(1, 2, 7, 1),
            cutover(4, 1, 9, 0),
        ]);

        assert_eq!(restored_stream_ids(Some(&record)), BTreeSet::from([1, 4]));
        assert_eq!(restored_stream_ids(None), BTreeSet::new());
    }

    #[test]
    fn given_a_topic_object_when_restoring_should_create_a_geo_topic_with_its_options() {
        let create = restored_topic(3, &object(3, "orders", 10)).unwrap();

        assert_eq!(create.request.partitions_count, 2);
        assert_eq!(create.request.name.as_str(), "payments");
        let options = TopicCreateOptions::parse_committed(&create.request.options);
        assert_eq!(options.topic_type, Some(TopicType::Geo));
        assert_eq!(options.geo_mode, Some(GeoMode::Geo));
        assert_eq!(
            options.compression_algorithm,
            Some(CompressionAlgorithm::Gzip)
        );
        assert_eq!(
            options.message_expiry,
            Some(IggyExpiry::ExpireDuration(IggyDuration::from(60_000_000)))
        );
        assert_eq!(options.max_topic_size, Some(MaxTopicSize::Unlimited));
        assert_eq!(options.read_cache, TopicReadCache::default());
    }

    /// The topic object records no durability, so the restored create names
    /// the default, and the mode caps it at `persisted` as for any geo topic.
    #[test]
    fn given_a_geo_tiered_topic_object_when_restoring_should_keep_its_mode_and_be_persisted() {
        let mut tiered = object(3, "orders", 10);
        tiered.geo_mode = TopicGeoMode::GeoTiered;

        let create = restored_topic(3, &tiered).unwrap();

        let options = TopicCreateOptions::parse_committed(&create.request.options);
        assert_eq!(options.geo_mode, Some(GeoMode::GeoTiered));
        assert_eq!(
            options.fixed_durability(),
            Some(iggy_common::Durability::Persisted)
        );
    }

    /// Nothing in the store counts what a partition committed past its last
    /// rewrite in the `geo_tiered` mode, so the report flags the tail of
    /// every `geo_tiered` partition and of a `geo` one whose last manifest
    /// says it may hold such batches. The partitions: a `geo` topic that
    /// never ran `geo_tiered`, a `geo_tiered` one, one switched back to
    /// `geo` after its rewrite published every whole batch, one switched
    /// back before, a `geo` one that stored no manifest, and `geo_tiered`
    /// ones whose manifest without the mark, or none at all, was stored
    /// before they took a whole send. The last two are under-reported: one
    /// switched to `geo_tiered` and back while the put of its marked
    /// manifest failed, and one that did the same during an outage of the
    /// whole bucket, so its topic object never named `geo_tiered`. Both
    /// leave the store as a `geo` topic that never ran `geo_tiered` does.
    #[test]
    fn given_partitions_of_both_modes_when_reporting_should_flag_geo_tiered_ones_and_the_tail_their_manifest_marks()
     {
        let recovery = OriginRecovery {
            retired_cluster_uid: RETIRED,
            adopt_unproven: false,
            accept_link_loss: false,
            origin: "dc-a".to_owned(),
        };
        let cases = [
            (3, TopicGeoMode::Geo, Some(false)),
            (4, TopicGeoMode::GeoTiered, Some(true)),
            (5, TopicGeoMode::Geo, Some(false)),
            (6, TopicGeoMode::Geo, Some(true)),
            (7, TopicGeoMode::Geo, None),
            (8, TopicGeoMode::GeoTiered, Some(false)),
            (9, TopicGeoMode::GeoTiered, None),
            (10, TopicGeoMode::Geo, Some(false)),
            (11, TopicGeoMode::Geo, Some(false)),
        ];
        let topics: Vec<RetiredTopic> = cases
            .iter()
            .map(|&(stream_id, geo_mode, _)| RetiredTopic {
                geo_mode,
                ..object(stream_id, "orders", 10)
            })
            .collect();
        let scan = FreshScan::default();
        let plans: Vec<PartitionRecovery> = topics
            .iter()
            .zip(&cases)
            .map(|(topic, &(_, _, marked))| {
                let prefix = topic.key.partition_prefix(0);
                let manifest = marked.map(|marked| PartitionManifest {
                    prefix,
                    published_at: 1,
                    writer: iggy_object_store::ManifestWriter::default(),
                    floor: None,
                    trim_point: None,
                    segments_keyed_by_both_offsets: true,
                    may_hold_unpublished_whole_batches: marked,
                    segments: Vec::new(),
                });
                plan_partition(RETIRED, prefix, manifest.into(), &scan, false)
                    .expect("an empty partition plans")
            })
            .collect();

        let report = recovery.report(0x0b0b, IggyTimestamp::now(), &scan, &topics, &plans, &[]);

        let flags: Vec<_> = report
            .partitions
            .iter()
            .map(|partition| {
                (
                    partition.stream_id,
                    partition.geo_mode.as_str(),
                    partition.unuploaded_tail_lost,
                )
            })
            .collect();
        assert_eq!(
            flags,
            [
                (3, "geo", false),
                (4, "geo_tiered", true),
                (5, "geo", false),
                (6, "geo", true),
                (7, "geo", false),
                (8, "geo_tiered", true),
                (9, "geo_tiered", true),
                (10, "geo", false),
                (11, "geo", false),
            ]
        );
    }

    #[compio::test]
    async fn given_a_one_kib_frame_when_restoring_should_fit_one_partition() {
        const TOPIC_NAME_LEN: usize = 102;
        let topic = RetiredTopic {
            topic_name: "t".repeat(TOPIC_NAME_LEN),
            partition_count: 1,
            ..object(3, "orders", 10)
        };
        let stream = ShadowTopicRequest::RestoreStream {
            source: restored_source(&topic.origin, RETIRED, topic.key.stream_id),
            name: WireName::new(&topic.stream_name).unwrap(),
        };
        let restore = next_restoration(
            &StreamsInner::new(),
            RETIRED,
            &topic.origin,
            std::slice::from_ref(&topic),
        )
        .unwrap()
        .unwrap();
        Box::pin(assert_shadow_topic_at_frame_limit(stream, restore)).await;
    }

    #[test]
    fn given_a_topic_of_more_partitions_than_one_create_takes_when_restoring_should_add_the_rest_in_batches()
     {
        let topic = RetiredTopic {
            partition_count: MAX_PARTITIONS_PER_REQUEST * 2 + 5,
            ..object(3, "orders", 10)
        };

        let create = restored_topic(3, &topic).unwrap();
        let mut held = create.request.partitions_count;
        assert_eq!(held, MAX_PARTITIONS_PER_REQUEST);
        let mut batches = Vec::new();
        while let Some((added, partition_count)) = next_restore_batch(held, topic.partition_count) {
            batches.push((added, partition_count));
            held = partition_count;
        }

        assert_eq!(held, topic.partition_count);
        assert_eq!(
            batches,
            [
                (MAX_PARTITIONS_PER_REQUEST, MAX_PARTITIONS_PER_REQUEST * 2),
                (5, topic.partition_count),
            ]
        );
        assert_eq!(
            next_restore_batch(MAX_PARTITIONS_PER_REQUEST * 2, topic.partition_count),
            Some((5, topic.partition_count)),
            "an attempt after a restart goes on from what committed"
        );
        assert_eq!(
            next_restore_batch(3, 2),
            None,
            "a topic that holds them all"
        );
    }

    #[test]
    fn given_topics_of_consecutive_revisions_when_restoring_should_create_each_before_adding_the_rest()
     {
        const RETIRED: u128 = 0x0a0a;
        let mut inner = StreamsInner::new();
        let stream = ShadowTopicRequest::RestoreStream {
            source: restored_source("dc-a", RETIRED, 3),
            name: WireName::new("orders").unwrap(),
        };
        assert_eq!(stream.apply(&mut inner, IggyTimestamp::from(1)).code, 0);
        let first = RetiredTopic {
            partition_count: MAX_PARTITIONS_PER_REQUEST + 5,
            ..object(3, "orders", 10)
        };
        let second = RetiredTopic {
            key: TopicKey {
                topic_id: 2,
                created_revision: 11,
                ..first.key
            },
            topic_name: "refunds".to_owned(),
            ..object(3, "orders", 11)
        };
        let topics = [first, second];

        let mut steps = Vec::new();
        let mut next_group = 100;
        while let Some(mut request) = next_restoration(&inner, RETIRED, "dc-a", &topics).unwrap() {
            let assign = |count: u32, next_group: &mut u64| {
                (0..count)
                    .map(|partition_id| {
                        *next_group += 1;
                        CreatedPartitionAssignment {
                            partition_id,
                            consensus_group_id: *next_group,
                            initial_view: 0,
                            members: Vec::new(),
                        }
                    })
                    .collect()
            };
            match &mut request {
                ShadowTopicRequest::RestoreTopic { target, create } => {
                    steps.push(("topic", target.topic_id));
                    create.partitions = assign(create.request.partitions_count, &mut next_group);
                }
                ShadowTopicRequest::RestorePartitions { target, create, .. } => {
                    steps.push(("partitions", target.topic_id));
                    create.partitions = assign(create.request.partitions_count, &mut next_group);
                }
                other @ (ShadowTopicRequest::CreateStream { .. }
                | ShadowTopicRequest::RenameStream { .. }
                | ShadowTopicRequest::RemoveStream { .. }
                | ShadowTopicRequest::AdoptTopic { .. }
                | ShadowTopicRequest::DetachTopic { .. }
                | ShadowTopicRequest::RemoveTopic { .. }
                | ShadowTopicRequest::RestoreStream { .. }
                | ShadowTopicRequest::SetReadCache { .. }
                | ShadowTopicRequest::FollowSuccessor { .. }
                | ShadowTopicRequest::SetGeoMode { .. }
                | ShadowTopicRequest::StartTiering { .. }
                | ShadowTopicRequest::ProveTopics { .. }
                | ShadowTopicRequest::FinishRecovery { .. }
                | ShadowTopicRequest::AddPartitions { .. }
                | ShadowTopicRequest::LegacyUnchecked(_)) => {
                    panic!("a restore of a topic: {other:?}")
                }
            }
            let reply = request.apply(&mut inner, IggyTimestamp::from(2));
            assert_eq!(reply.code, 0, "{request:?}");
        }

        assert_eq!(
            steps,
            [("topic", 1), ("topic", 2), ("partitions", 1)],
            "every topic is created before any adds the rest, and once"
        );
        let held = |topic_id| inner.items[3].topics[topic_id].partitions.len();
        assert_eq!(held(1), MAX_PARTITIONS_PER_REQUEST as usize + 5);
        assert_eq!(held(2), 2);
    }

    #[test]
    fn given_a_topic_object_with_a_read_cache_when_restoring_should_keep_what_the_topic_set() {
        let object = RetiredTopic {
            read_cache_size: Some(16 * 1024 * 1024),
            read_ahead: Some(0),
            ..object(3, "orders", 10)
        };

        let create = restored_topic(3, &object).unwrap();

        assert_eq!(
            TopicCreateOptions::parse_committed(&create.request.options).read_cache,
            TopicReadCache {
                size: Some(IggyByteSize::from(16 * 1024 * 1024)),
                read_ahead: Some(IggyByteSize::from(0)),
            }
        );
    }
}
