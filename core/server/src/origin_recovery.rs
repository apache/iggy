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
//!    long-term segments it stored after them, the indexes of its
//!    self-describing fresh objects and the positions its consumers stored,
//!    and plans each partition, see [`partitions::plan_partition`]. For a
//!    `geo_link` partition it walks the store's segments and asks every
//!    linked peer, and every peer that the store records as a puller of the
//!    topic, where its shadow ends. Nothing is written before every
//!    partition is planned and every such peer answered, and a topic object
//!    under the root that does not decode stops the recovery.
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

use std::cell::RefCell;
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
    GeoLog, KeyLayout, LongTermKey, MAX_KEYS_PER_REQUEST, ManifestError, ObjectPrefix, ObjectStore,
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
    SkipReason, StopReason, StoreWalk, StoredRecoveryPlan, TailPage, TailPageWriter,
    list_topic_keys, plan_partition, read_claim, read_own_positions, scan_fresh_objects,
    take_leftover_segments, walk_stored_segments,
};
use serde::{Deserialize, Serialize};
use shard::peer_links::PeerLinks;
use shard::peers::RECOVERY_PROBE_FENCE;
use tracing::{info, warn};

use crate::shell::ServerShard;
use link_tail::{
    AskedAgain, BrokenCopies, Confirmation, FenceRenewal, PeerAnswer, ProbeOutcome, PullError,
    TailChoice, TailTarget,
};

#[cfg(test)]
mod confirm_tests;
#[cfg(test)]
mod leftover_tests;
mod link_tail;
#[cfg(test)]
mod tests;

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
    /// Whether to go on with a `geo_link` partition without what a linked
    /// peer holds when it gives no answer or no whole copy.
    accept_link_loss: bool,
    /// `[geo] origin`, which the retired cluster's topic objects must name.
    origin: String,
    /// Where the pulls of earlier attempts found a peer's copy broken.
    broken_copies: RefCell<BrokenCopies>,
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
         peer answers. A peer whose copy breaks holds it back only while that copy goes on past \
         the longest whole tail of the others. After a walk of the store that stopped before a \
         segment it still lists, a shadow that holds nothing past the segments the walk took \
         counts as no answer while a node of its peer may still take the rest from the store. \
         Set [geo] recover_accept_link_loss to go on without what those peers hold"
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

impl OriginRecoveryError {
    /// Whether every later attempt stops the same way until an operator
    /// changes the store, the metadata or the configuration.
    #[must_use]
    pub const fn needs_operator(&self) -> bool {
        matches!(
            self,
            Self::OtherOrigin { .. }
                | Self::UnlinkedPullers { .. }
                | Self::UndecodableTopic { .. }
                | Self::Manifest { .. }
                | Self::Plan { .. }
                | Self::NotEmpty(_)
                | Self::RecoveredByAnother(_)
                | Self::InvalidRecord
                | Self::Unrestorable(_)
                | Self::PinnedTopicGone(_)
                | Self::PinnedObjectGone { .. }
        )
    }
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
    /// How many consumers had stored an offset past the cutover, and go on
    /// from the cutover. A build from before consumer positions came back
    /// wrote no such field.
    #[serde(default)]
    pub positions_moved_back: usize,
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
            broken_copies: RefCell::default(),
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
        let links = shard.peer_links();
        let (report, mut renewal) = self
            .plan_and_fence_with_renewal(
                (store, layout),
                &links,
                successor_cluster_uid,
                now,
                won.as_ref(),
                &topics,
            )
            .await?;
        restore_metadata(
            shard,
            (&links, &mut renewal),
            retired,
            &self.origin,
            &streams,
            &topics,
        )
        .await?;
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
    #[cfg(test)]
    async fn plan_and_fence<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        links: &PeerLinks,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
        won: Option<&RecoveryRecord>,
        topics: &[RetiredTopic],
    ) -> Result<Option<RecoveryReport>, OriginRecoveryError> {
        let (report, _) = self
            .plan_and_fence_with_renewal(
                (store, layout),
                links,
                successor_cluster_uid,
                now,
                won,
                topics,
            )
            .await?;
        Ok(report)
    }

    async fn plan_and_fence_with_renewal<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        links: &PeerLinks,
        successor_cluster_uid: u128,
        now: IggyTimestamp,
        won: Option<&RecoveryRecord>,
        topics: &[RetiredTopic],
    ) -> Result<(Option<RecoveryReport>, FenceRenewal), OriginRecoveryError> {
        if let Some(record) = won {
            let renewal = self
                .confirm_won_linked(
                    (store, layout),
                    links,
                    successor_cluster_uid,
                    record,
                    topics,
                )
                .await?;
            let report = self
                .publish_won_report(store, layout, successor_cluster_uid)
                .await?;
            return Ok((report, renewal));
        }
        let claimed_at = self.claimed_at(store, layout).await?;
        let scan = scan_fresh_objects(store, layout, self.retired_cluster_uid).await?;
        let pullers = self.peers_to_ask((store, layout), links, topics).await?;
        // Plan all placed (non-geo_link) partitions first while nothing is
        // written and no peer catch-up fence clock has started.
        let recoveries = self
            .plan_all_placed((store, layout), claimed_at, &scan, topics, &pullers)
            .await?;
        let mut renewal = FenceRenewal::empty();
        let probed = self
            .probe_all_linked(
                (store, layout),
                (links, &mut renewal),
                successor_cluster_uid,
                topics,
                &pullers,
            )
            .await?;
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
        store_plans(
            store,
            layout,
            successor_cluster_uid,
            &recoveries,
            (links, &mut renewal),
        )
        .await?;
        let asked_again_at = Instant::now();
        let ask = async |origin: &str, target: &TailTarget| {
            ask_peer((links, layout), origin, target).await
        };
        let confirm = self.confirm_all(&mut linked, &ask, asked_again_at);
        compio::time::timeout(ASK_AGAIN_MAX, confirm)
            .await
            .map_err(|_| OriginRecoveryError::LinkFenceLapsed {
                took: asked_again_at.elapsed(),
            })??;
        let report = self.report(
            successor_cluster_uid,
            now,
            &scan,
            topics,
            &recoveries,
            &linked,
        );
        self.fence_and_report(
            store,
            layout,
            successor_cluster_uid,
            now,
            (&recoveries, &linked),
            &report,
        )
        .await?;
        renewal.mark_all_asked(asked_again_at);
        Ok((Some(report), renewal))
    }

    /// Plans every partition of `topics` that `pullers` does not name, and
    /// gives each plan the positions that the retired cluster's consumers
    /// stored in it.
    async fn plan_all_placed<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        claimed_at: SystemTime,
        scan: &FreshScan,
        topics: &[RetiredTopic],
        pullers: &BTreeMap<TopicKey, Vec<String>>,
    ) -> Result<Vec<PartitionRecovery>, OriginRecoveryError> {
        let mut positions = read_own_positions(store, layout, &self.origin).await?;
        let mut recoveries = Vec::new();
        for topic in topics {
            if pullers.contains_key(&topic.key) {
                continue;
            }
            let mut stored = positions
                .remove(&GeoLog {
                    origin: self.origin.clone(),
                    stream_id: topic.key.stream_id,
                    topic_id: topic.key.topic_id,
                    created_revision: topic.key.created_revision,
                })
                .unwrap_or_default();
            for partition_id in 0..u64::from(topic.partition_count) {
                let prefix = topic.key.partition_prefix(partition_id);
                let mut recovery = self
                    .plan_placed((store, layout), claimed_at, scan, prefix)
                    .await?;
                if let Some(holders) = u32::try_from(partition_id)
                    .ok()
                    .and_then(|partition_id| stored.remove(&partition_id))
                {
                    recovery.take_positions(holders);
                }
                recoveries.push(recovery);
            }
        }
        Ok(recoveries)
    }

    async fn probe_all_linked<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        (links, renewal): (&PeerLinks, &mut FenceRenewal),
        successor_cluster_uid: u128,
        topics: &[RetiredTopic],
        pullers: &BTreeMap<TopicKey, Vec<String>>,
    ) -> Result<Vec<ProbedPartition>, OriginRecoveryError> {
        let first_round_asked = self.accept_link_loss.then(AskedAgain::default);
        let mut probed = Vec::new();
        for topic in topics {
            let Some(origins) = pullers.get(&topic.key) else {
                continue;
            };
            for partition_id in 0..u64::from(topic.partition_count) {
                renewal.keep(links).await;
                let prefix = topic.key.partition_prefix(partition_id);
                let partition = self
                    .probe_linked(
                        (store, layout),
                        (links, origins, first_round_asked.as_ref()),
                        successor_cluster_uid,
                        topic,
                        prefix,
                    )
                    .await?;
                let now_probed = Instant::now();
                for (origin, answer) in &partition.peers {
                    renewal.record_probe(origin, &partition.target.shadow, answer, now_probed);
                }
                probed.push(partition);
            }
        }
        Ok(probed)
    }

    /// On a retry after an earlier attempt already won the create-only
    /// [`RecoveryRecord`], re-probe the peers of every pinned `geo_link`
    /// partition so their bucket catch-up fences stay armed through metadata
    /// restore and claim, and verify no shadow overtook the immutable cutover.
    async fn confirm_won_linked<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        links: &PeerLinks,
        successor_cluster_uid: u128,
        record: &RecoveryRecord,
        topics: &[RetiredTopic],
    ) -> Result<FenceRenewal, OriginRecoveryError> {
        if !topics
            .iter()
            .any(|topic| topic.geo_mode == TopicGeoMode::GeoLink)
        {
            return Ok(FenceRenewal::empty());
        }
        let pullers = self.peers_to_ask((store, layout), links, topics).await?;
        self.confirm_won_linked_with(
            successor_cluster_uid,
            record,
            topics,
            &pullers,
            async |origin: &str, target: &TailTarget| {
                ask_peer((links, layout), origin, target).await
            },
        )
        .await
    }

    async fn confirm_won_linked_with(
        &self,
        successor_cluster_uid: u128,
        record: &RecoveryRecord,
        topics: &[RetiredTopic],
        pullers: &BTreeMap<TopicKey, Vec<String>>,
        ask: impl AsyncFn(&str, &TailTarget) -> ProbeOutcome,
    ) -> Result<FenceRenewal, OriginRecoveryError> {
        let mut pinned = Vec::new();
        for topic in topics {
            let Some(origins) = pullers.get(&topic.key) else {
                continue;
            };
            for partition_id in 0..u64::from(topic.partition_count) {
                let prefix = topic.key.partition_prefix(partition_id);
                let partition = u32::try_from(prefix.partition_id)
                    .map_err(|_| OriginRecoveryError::Unrestorable(topic.key))?;
                let cutover = record
                    .cutover(&prefix)
                    .map_or(0, |recovered| recovered.cutover);
                let target = TailTarget {
                    shadow: GetShadowPartitionRequest {
                        origin: self.origin.clone(),
                        stream_id: prefix.stream_id,
                        topic_id: prefix.topic_id,
                        created_revision: prefix.created_revision,
                        origin_cluster_uid: self.retired_cluster_uid,
                        successor_cluster_uid,
                        partition_id: partition,
                    },
                    store_end: cutover,
                    // The won record fixed the cutover, so a shadow that
                    // ends there holds nothing past what the recovery took.
                    walk_stopped: false,
                };
                pinned.push((prefix, cutover, target, origins.clone()));
            }
        }
        let asked_at = Instant::now();
        let asked = AskedAgain::default();
        let mut checks = stream::iter(pinned)
            .map(|(prefix, cutover, target, origins)| {
                let ask = &ask;
                let asked = &asked;
                async move {
                    let answers = join_all(
                        origins
                            .iter()
                            .map(|origin| asked.ask(origin, ask(origin.as_str(), &target))),
                    )
                    .await;
                    (prefix, cutover, target, origins, answers)
                }
            })
            .buffer_unordered(ASK_AGAIN_AT_ONCE);
        let mut renewal = FenceRenewal::empty();
        while let Some((prefix, cutover, target, origins, answers)) = checks.next().await {
            let mut moved = Vec::new();
            for (origin, answer) in origins.into_iter().zip(answers) {
                renewal.record_probe(&origin, &target.shadow, &answer, asked_at);
                match link_tail::confirmation(&answer, cutover, self.accept_link_loss) {
                    Confirmation::Holds | Confirmation::LossAccepted => {}
                    Confirmation::Moved => moved.push((origin, answer)),
                }
            }
            if !moved.is_empty() {
                if self.accept_link_loss {
                    warn!(
                        ?prefix,
                        cutover,
                        peers = describe_peers(&moved),
                        "a linked peer's shadow moved past the cutover pinned by the recovery \
                         record that this cluster already won; continuing because \
                         recover_accept_link_loss is set"
                    );
                } else {
                    return Err(OriginRecoveryError::LinkTailMoved {
                        prefix,
                        cutover,
                        peers: describe_peers(&moved),
                    });
                }
            }
            asked_again_in_time(asked_at.elapsed())?;
        }
        asked_again_in_time(asked_at.elapsed())?;
        Ok(renewal)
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
    /// no answer. A peer whose copy the pull of an earlier attempt found
    /// broken holds a gap, see [`BrokenCopies`].
    ///
    /// # Errors
    /// [`OriginRecoveryError::LinkTailUnavailable`] while a peer may hold
    /// more than the recovery can take, see [`link_tail::choose`].
    async fn probe_linked<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        (links, origins, asked): (&PeerLinks, &[String], Option<&AskedAgain>),
        successor_cluster_uid: u128,
        topic: &RetiredTopic,
        prefix: ObjectPrefix,
    ) -> Result<ProbedPartition, OriginRecoveryError> {
        let trim_point = match read_manifest(store, layout, &prefix).await? {
            Some(manifest) if manifest.prefix != prefix => {
                return Err(OriginRecoveryError::Plan {
                    prefix,
                    error: RecoveryPlanError::ManifestOfAnotherPartition {
                        expected: prefix,
                        found: manifest.prefix,
                    },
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
            walk_stopped: walk.stopped_at.is_some(),
        };
        let mut peers = Vec::with_capacity(origins.len());
        for origin in origins {
            let answer = match asked {
                Some(asked) => {
                    Box::pin(asked.ask(origin, ask_peer((links, layout), origin, &target))).await
                }
                None => ask_peer((links, layout), origin, &target).await.answer,
            };
            let answer = self.broken_copies.borrow_mut().judge(
                (prefix, origin),
                store_end,
                answer,
                Instant::now(),
            );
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
    /// already. The pages of a plan this one replaces are deleted. A peer
    /// whose copy breaks past what its probe read is judged again as one
    /// that holds a gap, and the tail is chosen again, or the recovery
    /// waits with [`OriginRecoveryError::LinkTailUnavailable`]. The break
    /// stays known to the attempts after this one, see [`BrokenCopies`].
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
            mut peers,
            mut choice,
        } = probed;
        let retired = self.retired_cluster_uid;
        let mut stored =
            stored_link_plan((store, layout), (successor_cluster_uid, retired), &prefix).await?;
        loop {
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
            let tail_from = source.map(|(peer, _)| peers[peer].0.clone());
            if let Some(plan) = stored.take_if(|plan| {
                plan.trim_point == walk.trim_point
                    && plan.segments == walk.segments
                    && plan.cutover() == cutover
            }) {
                return Ok(LinkedRecovery {
                    plan,
                    walk,
                    target,
                    peers,
                    tail_from,
                    link_loss_accepted,
                });
            }
            let attempt = rand::random::<u128>();
            let tail = match source {
                Some((peer, end)) => {
                    let pages = TailPageWriter::new(
                        (successor_cluster_uid, attempt),
                        prefix,
                        target.store_end,
                    );
                    match pull_from(
                        (links, &mut *renewal),
                        &peers[peer],
                        (&target, end),
                        (store, layout),
                        pages,
                    )
                    .await
                    {
                        Ok(tail) => tail,
                        Err(PullError::Break { first }) => {
                            choice = self.choose_after_break(
                                (prefix, &target),
                                &mut peers,
                                (peer, first, end),
                            )?;
                            continue;
                        }
                        Err(PullError::Peer(reason)) => {
                            return Err(OriginRecoveryError::LinkPlan { prefix, reason });
                        }
                        Err(PullError::Store(error)) => return Err(error.into()),
                    }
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
            } else if stored.is_some() {
                delete_plan(store, layout, successor_cluster_uid, &prefix).await?;
            }
            if let Some(stale) = stored {
                delete_tail_pages(store, layout, successor_cluster_uid, &stale).await;
            }
            return Ok(LinkedRecovery {
                plan,
                walk,
                target,
                peers,
                tail_from,
                link_loss_accepted,
            });
        }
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
    #[cfg(test)]
    async fn confirm_and_fence<S: ObjectStore>(
        &self,
        (store, layout): (&S, &KeyLayout),
        (successor_cluster_uid, now): (u128, IggyTimestamp),
        (scan, topics): (&FreshScan, &[RetiredTopic]),
        (recoveries, linked): (&[PartitionRecovery], &mut [LinkedRecovery]),
        ask: impl AsyncFn(&str, &TailTarget) -> ProbeOutcome,
    ) -> Result<RecoveryReport, OriginRecoveryError> {
        self.confirm_all(linked, &ask, Instant::now()).await?;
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

    async fn confirm_all(
        &self,
        linked: &mut [LinkedRecovery],
        ask: &impl AsyncFn(&str, &TailTarget) -> ProbeOutcome,
        asked_again_at: Instant,
    ) -> Result<(), OriginRecoveryError> {
        let asked = AskedAgain::default();
        let mut confirmations = stream::iter(linked.iter_mut())
            .map(|partition| self.confirm_linked(partition, ask, &asked))
            .buffer_unordered(ASK_AGAIN_AT_ONCE);
        while let Some(confirmed) = confirmations.next().await {
            confirmed?;
            asked_again_in_time(asked_again_at.elapsed())?;
        }
        drop(confirmations);
        asked_again_in_time(asked_again_at.elapsed())
    }

    /// Ask each peer of `linked` again, through `ask`, where its shadow
    /// ends, now that the tail is taken. A shadow can take batches that were
    /// on their way when the probe asked, and a partition that restarts below
    /// what a shadow holds writes other messages at offsets that shadow took.
    /// A loss that the operator accepts now and that the probe did not see
    /// is reported as accepted, with the answer that tells why, and one
    /// that the probe saw keeps the answer that told where the shadow ends.
    /// The peers are asked at once, through `asked`. A copy that a pull
    /// found broken holds a gap here too, see [`BrokenCopies`]: the question
    /// reads only the start of a shadow, so it would take that copy as one
    /// that moved past the cutover at every attempt.
    ///
    /// # Errors
    /// [`OriginRecoveryError::LinkTailMoved`] when a shadow ends past the
    /// cutover now, or a peer may hold offsets past it whose loss the
    /// operator does not accept, see [`link_tail::confirmation`].
    async fn confirm_linked(
        &self,
        linked: &mut LinkedRecovery,
        ask: &impl AsyncFn(&str, &TailTarget) -> ProbeOutcome,
        asked: &AskedAgain,
    ) -> Result<(), OriginRecoveryError> {
        let cutover = linked.plan.cutover();
        let target = &linked.target;
        let answers = join_all(
            linked
                .peers
                .iter()
                .map(|(origin, _)| asked.ask(origin, ask(origin.as_str(), target))),
        )
        .await;
        let mut moved = Vec::new();
        for ((origin, first), answer) in linked.peers.iter_mut().zip(answers) {
            let answer = self.broken_copies.borrow_mut().judge(
                (linked.plan.prefix, origin),
                target.store_end,
                answer,
                Instant::now(),
            );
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

    /// The pull of the tail of `prefix` from the store's end of `target`
    /// found the copy of the peer at index `peer` of `peers`, which held up
    /// to `end` when the probe asked, broken at `first`. Notes the break and
    /// chooses the tail again, see [`link_tail::choose_after_break`].
    ///
    /// # Errors
    /// [`OriginRecoveryError::LinkTailUnavailable`] when the recovery waits.
    fn choose_after_break(
        &self,
        (prefix, target): (ObjectPrefix, &TailTarget),
        peers: &mut [(String, PeerAnswer)],
        (peer, first, end): (usize, u64, u64),
    ) -> Result<TailChoice, OriginRecoveryError> {
        self.note_break(prefix, &peers[peer], (target.store_end, first));
        let choice = link_tail::choose_after_break(
            peers,
            (peer, first, end),
            target.store_end,
            self.accept_link_loss,
        );
        if choice == TailChoice::Wait {
            return Err(OriginRecoveryError::LinkTailUnavailable {
                prefix,
                peers: describe_peers(peers),
            });
        }
        Ok(choice)
    }

    /// The pull of the tail of `prefix` from `store_end` found the copy of
    /// `peer`, an origin and the answer of its probe, broken at `first`.
    fn note_break(
        &self,
        prefix: ObjectPrefix,
        (origin, answer): &(String, PeerAnswer),
        (store_end, first): (u64, u64),
    ) {
        if let Some((_, shadow)) = answer.tail() {
            self.broken_copies.borrow_mut().note(
                (prefix, origin),
                shadow,
                (store_end, first),
                Instant::now(),
            );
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
) -> ProbeOutcome {
    if links.reaches_for_recovery(origin) {
        return link_tail::probe(links, origin, target).await;
    }
    let topic = TopicKey {
        stream_id: target.shadow.stream_id,
        topic_id: target.shadow.topic_id,
        created_revision: target.shadow.created_revision,
    };
    ProbeOutcome::answered(PeerAnswer::NoAnswer(format!(
        "the store records under {} that it pulled the topic, and this cluster has no link \
         settings for it. Add them to [[geo.recover_links]] or [[geo.peers]], or delete that \
         object once the peer holds no shadow of the topic",
        layout.puller_key(&topic, origin)
    )))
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
/// pulled: for each peer, a shadow partition of `probed` that the first
/// question confirmed it holds, falling back to one that gave `NoAnswer` only
/// when no partition confirmed a shadow. A peer that holds no shadow of any
/// partition fences nothing.
#[cfg(test)]
fn renewal_questions(probed: &[ProbedPartition]) -> Vec<(String, GetShadowPartitionRequest)> {
    let mut questions: Vec<(String, GetShadowPartitionRequest, bool)> = Vec::new();
    for partition in probed {
        for (origin, answer) in &partition.peers {
            if matches!(answer, PeerAnswer::Holds { shadow: None, .. }) {
                continue;
            }
            let confirmed = !matches!(answer, PeerAnswer::NoAnswer(_));
            if let Some((_, question, held)) =
                questions.iter_mut().find(|(asked, _, _)| asked == origin)
            {
                if confirmed && !*held {
                    *question = partition.target.shadow.clone();
                    *held = true;
                }
            } else {
                questions.push((origin.clone(), partition.target.shadow.clone(), confirmed));
            }
        }
    }
    questions
        .into_iter()
        .map(|(origin, question, _)| (origin, question))
        .collect()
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

/// [`link_tail::pull`] of the tail of `target` up to `end` from `peer`, an
/// origin and the answer of its probe, with `renewal` kept before each read.
async fn pull_from<S: ObjectStore>(
    (links, renewal): (&PeerLinks, &mut FenceRenewal),
    (origin, answer): &(String, PeerAnswer),
    (target, end): (&TailTarget, u64),
    (store, layout): (&S, &KeyLayout),
    pages: TailPageWriter,
) -> Result<Vec<TailPage>, PullError> {
    let Some((_, shadow)) = answer.tail() else {
        unreachable!("a tail comes only from a peer that holds one");
    };
    link_tail::pull(
        (links, renewal),
        (origin, target),
        (end, shadow),
        (store, layout),
        pages,
    )
    .await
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
    (links, renewal): (&PeerLinks, &mut FenceRenewal),
) -> Result<(), OriginRecoveryError> {
    let mut empty = Vec::new();
    for recovery in recoveries {
        renewal.keep(links).await;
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
        renewal.keep(links).await;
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
                            "its shadow's copy breaks at {first} and gives no tail"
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
                format!(
                    "{origin}: holds up to {end}, but its copy breaks at {first} and gives no tail"
                )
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
            positions_moved_back: recovery.positions_moved_back,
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
/// record the recovery, renewing linked peers' catch-up fences along the way.
async fn restore_metadata(
    shard: &ServerShard,
    (links, renewal): (&PeerLinks, &mut FenceRenewal),
    retired_cluster_uid: u128,
    origin: &str,
    streams: &BTreeMap<u64, String>,
    topics: &[RetiredTopic],
) -> Result<(), OriginRecoveryError> {
    for (stream_id, name) in streams {
        renewal.keep(links).await;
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
        renewal.keep(links).await;
        submit(shard, request).await?;
    }
    renewal.keep(links).await;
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
