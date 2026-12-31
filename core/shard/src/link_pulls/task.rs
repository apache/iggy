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

//! The pull of the linked shadow partitions of one shadow topic whose log
//! this replica leads.
//!
//! The partitions that are ready to read go out together, one read per
//! origin node that is their primary, with at most
//! [`LinkPullSettings::partitions_per_read`] partitions each. A read
//! returns as soon as one of its partitions has a message, or after
//! [`LinkPullSettings::read_wait`].
//!
//! Each partition keeps up to [`LinkPullSettings::reads_in_flight`] reads at
//! the origin, as a chain that the origin answers in turn (see
//! [`super::pipeline`]): a read joins as soon as one came back, also while
//! the pump still proposes what that one brought, so the next message that
//! commits finds a read already waiting at the origin. The answers of a
//! partition are taken in the order its reads went out, and the next one as
//! soon as the pump proposed what the last one brought, without waiting for
//! the commit, so a partition whose appends are slow holds back no other
//! partition, and holds at most that many answers beside the one the pump
//! proposes.
//!
//! On a node that reads the origin's bucket, a partition that `catch_up`
//! sends there reads one piece of a sealed segment at a time on its own, and
//! hands its batches to the pump the same way.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use iggy_binary_protocol::codes::{GET_PARTITION_END_CODE, POLL_MESSAGES_CODE};
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, CreateLinkGroupRequest,
};
use iggy_binary_protocol::requests::consumer_offsets::store_consumer_offset::{
    StoreConsumerOffsetRequest, StoreLinkOffsetRequest,
};
use iggy_binary_protocol::requests::messages::poll_messages::PollMessagesRequest;
use iggy_binary_protocol::requests::partitions::GetPartitionEndRequest;
use iggy_binary_protocol::responses::messages::poll_messages::PollMessagesResponseHeader;
use iggy_binary_protocol::responses::partitions::PartitionEndResponse;
use iggy_binary_protocol::{
    AckLevel, PartitionContext, WireConsumer, WireIdentifier, WireName, WirePollingStrategy,
};
use iggy_common::{IggyError, IggyTimestamp, link_group_name};
use iggy_object_store::{ObjectPrefix, PartitionManifest};
use message_bus::ShutdownToken;
use peer_link::{
    FetchRequest, FetchStart, FetchTarget, FetchedPartition, LinkError, PartitionKey,
    PartitionTarget, PeerLink, TargetGeneration,
};
use server_common::sharding::IggyNamespace;
use tracing::{debug, error, info, warn};

use super::bucket::{BucketReadError, PeerBucket, SegmentChunk, read_manifest, read_segment};
use super::catch_up::{CatchUp, CatchUpRead, SegmentRead, behind_by_more_than_a_read};
use super::follow::{
    AfterHandover, Handover, NextRead, PartitionFollow, PositionPacer, Probed, PullState,
    RefusalWarning, Skip, Step,
};
use super::pipeline::{Answer, ReadPipeline, Taken, continues_at};
use super::{
    HandoverOutcome, HandoverStop, LinkPullSettings, LinkedLogView, LinkedLogs,
    LinkedShadowPartition,
};
use crate::metrics::{LinkedPartitionLabel, ShardMetrics};
use crate::peer_links::{LinkUnusable, VerifiedLink};

#[cfg(test)]
mod commit_tests;
#[cfg(test)]
mod tests;

/// How long a topic reads plainly after the origin first refused chained
/// reads, before it tries them again.
const PLAIN_READS_MIN: Duration = Duration::from_mins(1);
/// The longest a topic reads plainly before it tries chained reads again.
const PLAIN_READS_MAX: Duration = Duration::from_mins(16);

/// One shadow topic of one origin incarnation: what one pull serves.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicKey {
    origin: String,
    stream_id: usize,
    topic_id: usize,
    peer_stream_id: u64,
    incarnation: u64,
    cluster_uid: u128,
}

impl TopicKey {
    pub fn of(partition: &LinkedShadowPartition) -> Self {
        Self {
            origin: partition.source.origin.clone(),
            stream_id: partition.namespace.stream_id(),
            topic_id: partition.namespace.topic_id(),
            peer_stream_id: partition.source.stream_id,
            incarnation: partition.source.incarnation,
            cluster_uid: partition.source.cluster_uid,
        }
    }
}

/// A partition that the origin fenced. No pull reads it again while both
/// incarnations stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FencedKey {
    namespace: IggyNamespace,
    created_revision: u64,
    incarnation: u64,
}

impl FencedKey {
    pub const fn of(partition: &LinkedShadowPartition) -> Self {
        Self {
            namespace: partition.namespace,
            created_revision: partition.created_revision,
            incarnation: partition.source.incarnation,
        }
    }
}

/// The partitions of a pull, as the last scan found them.
pub struct TopicMembers {
    partitions: RefCell<Vec<LinkedShadowPartition>>,
    done: Cell<bool>,
}

impl TopicMembers {
    pub const fn new(partitions: Vec<LinkedShadowPartition>) -> Self {
        Self {
            partitions: RefCell::new(partitions),
            done: Cell::new(false),
        }
    }

    pub fn set(&self, partitions: Vec<LinkedShadowPartition>) {
        *self.partitions.borrow_mut() = partitions;
    }

    pub const fn is_done(&self) -> bool {
        self.done.get()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Free to take the answers of the link and to send reads.
    Idle,
    /// A read of the origin's bucket, or a probe, is out.
    Reading,
    HandingOver,
    /// Until a wake-up or, with `room`, until a commit frees the pipeline.
    Waiting {
        room: bool,
    },
}

/// Where the batches of a handover come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Link,
    Bucket,
}

struct Pulled {
    member: LinkedShadowPartition,
    /// Which entry of the partition this is, see [`Event`].
    entry: u64,
    label: LinkedPartitionLabel,
    follow: PartitionFollow,
    catch_up: CatchUp,
    phase: Phase,
    /// The link reads out, beside whatever the phase says.
    pipeline: ReadPipeline,
    /// Batches the partition did not take yet.
    pending: Vec<Handover>,
    pending_source: Source,
    /// When to read after the pump proposed `pending`.
    then: NextRead,
    /// The next read is a probe of the last offset the shadow holds.
    probe: bool,
    commits: usize,
    pacer: PositionPacer,
    last_origin_timestamp: Option<u64>,
    reported: Option<PullState>,
}

impl Pulled {
    /// Whether the scheduler decides where the partition reads next: it is
    /// idle, or reads on behind the answer it hands over.
    fn decides_read(&self) -> bool {
        match self.phase {
            Phase::Idle => true,
            Phase::HandingOver | Phase::Waiting { room: true } => {
                self.then == NextRead::Now
                    && !self.follow.holds_reads()
                    && self.pipeline.resumes_at().is_some()
            }
            Phase::Reading | Phase::Waiting { room: false } => false,
        }
    }

    /// The read `seq` of a partition that hands over an answer, if one goes
    /// out now. The shadow's offset moves with the handover, so a read goes
    /// out only where the pipeline knows its start: behind the reads out, or
    /// at the end of the answer handed over, and only where an idle
    /// partition would read the link too. None goes out when the answer
    /// wants a pause after its batches, or once the partition denied a
    /// batch, until the end of the handover sets the backoff.
    fn read_on(
        &mut self,
        seq: u64,
        bucket: bool,
        now: Instant,
        manifest_interval: Duration,
    ) -> Option<FetchStart> {
        if self.then != NextRead::Now || self.follow.holds_reads() {
            return None;
        }
        if let Some(next) = self.pipeline.resumes_at()
            && !matches!(
                self.catch_up_read(next, bucket, now, manifest_interval),
                CatchUpRead::Link
            )
        {
            return None;
        }
        self.pipeline.extend(seq)
    }

    /// What a partition whose shadow ends at `next` reads next: the link,
    /// unless a readable bucket of the origin catches it up faster.
    fn catch_up_read(
        &self,
        next: u64,
        bucket: bool,
        now: Instant,
        manifest_interval: Duration,
    ) -> CatchUpRead {
        if !bucket {
            return CatchUpRead::Link;
        }
        self.catch_up.next_read(
            next,
            self.follow.origin_end(),
            self.follow.state(),
            now,
            manifest_interval,
        )
    }
}

/// What a pass of the scheduler starts beside the reads of the link.
#[derive(Default)]
struct Planned {
    probes: Vec<(u32, u64)>,
    manifests: Vec<u32>,
    segments: Vec<(u32, SegmentRead)>,
    gone: Vec<u32>,
}

impl Planned {
    /// Plan what an idle partition whose shadow ends at `next` reads, and
    /// return the start of its link read, `seq`, if one goes out.
    fn idle(
        &mut self,
        partition_id: u32,
        pulled: &mut Pulled,
        next: u64,
        read: CatchUpRead,
        seq: u64,
    ) -> Option<FetchStart> {
        let idle = pulled.pipeline.is_empty();
        match read {
            // The last offset the shadow holds, or offset 0 of an empty one.
            _ if idle && std::mem::take(&mut pulled.probe) => {
                pulled.phase = Phase::Reading;
                self.probes.push((partition_id, next.saturating_sub(1)));
                None
            }
            CatchUpRead::Segment(read) => {
                // The reads of the link out end first.
                if idle {
                    // The link reads again from the shadow's end, which the
                    // segment moves past the last answer of the link.
                    pulled.pipeline.reset();
                    pulled.phase = Phase::Reading;
                    self.segments.push((partition_id, read));
                } else {
                    pulled.pipeline.drain();
                }
                None
            }
            CatchUpRead::Manifest => {
                if idle {
                    pulled.phase = Phase::Reading;
                    self.manifests.push(partition_id);
                } else {
                    pulled.pipeline.drain();
                }
                None
            }
            CatchUpRead::Link => {
                if idle {
                    Some(pulled.pipeline.start(seq, pulled.follow.fetch_from(next)))
                } else {
                    pulled.pipeline.extend(seq)
                }
            }
        }
    }
}

/// One partition of a read of the link: the read `seq` of its pipeline.
#[derive(Debug, Clone, Copy)]
struct ReadTarget {
    partition_id: u32,
    seq: u64,
    start: FetchStart,
}

/// Each event of one partition names the entry it belongs to, so that what
/// an entry that a refresh or a stop removed started changes no later one.
enum Event {
    Tick,
    Wake {
        partition_id: u32,
        entry: u64,
    },
    Routed {
        link: Result<VerifiedLink, LinkUnusable>,
        groups: Vec<Vec<ReadTarget>>,
    },
    Read {
        link: VerifiedLink,
        /// Each partition with the read of its pipeline.
        targets: Vec<(u32, u64)>,
        result: Result<Vec<FetchedPartition>, LinkError>,
    },
    ManifestRead {
        partition_id: u32,
        entry: u64,
        result: Result<PartitionManifest, BucketReadError>,
    },
    SegmentRead {
        partition_id: u32,
        entry: u64,
        read: SegmentRead,
        result: Result<SegmentChunk, BucketReadError>,
    },
    /// `None` when the link could not read.
    Probed {
        partition_id: u32,
        entry: u64,
        offset: u64,
        read: Option<(VerifiedLink, Result<Probed, LinkError>)>,
    },
    HandedOver {
        partition_id: u32,
        entry: u64,
        outcome: Result<HandoverOutcome, oneshot::Canceled>,
    },
    Committed {
        partition_id: u32,
        entry: u64,
        source: Source,
        bytes: u64,
        origin_timestamp: u64,
        /// The skips before the batch, counted once it commits.
        skips: Vec<Skip>,
        status: Option<u32>,
    },
    PositionStored {
        partition_id: u32,
        entry: u64,
        offset: u64,
        result: Result<(), LinkError>,
    },
    /// This replica stopped leading the partition's log before its position
    /// left, so it sent none.
    PositionDropped {
        partition_id: u32,
        entry: u64,
    },
    GroupCreated(Result<(), LinkError>),
}

impl Event {
    /// Whether handling the event can change what a partition reads next.
    /// The answers to the stores of the positions and to the creation of the
    /// group only pace the next store, and every idle partition gets one in
    /// each period, so planning the reads of all partitions after each of
    /// them would cost the square of their number.
    const fn moves_reads(&self) -> bool {
        !matches!(
            self,
            Self::PositionStored { .. } | Self::PositionDropped { .. } | Self::GroupCreated(_)
        )
    }
}

pub struct TopicPull<L: LinkedLogs> {
    logs: Rc<L>,
    key: TopicKey,
    members: Rc<TopicMembers>,
    settings: Rc<LinkPullSettings>,
    fenced: Rc<RefCell<HashSet<FencedKey>>>,
    metrics: ShardMetrics,
    group: String,
    cluster_uid: u128,
    partitions: BTreeMap<u32, Pulled>,
    /// Whether the topic tiers in the origin, as the last refresh read it.
    tiers: bool,
    events: FuturesUnordered<LocalBoxFuture<'static, Event>>,
    routing: bool,
    creating_group: bool,
    /// The warnings of refused creations of the link group.
    group_refusals: RefusalWarning,
    next_seq: u64,
    next_entry: u64,
    /// The origin refused chained reads: until then each partition has one
    /// plain read out at a time.
    plain_reads_until: Option<Instant>,
    /// The refusals of chained reads since the origin last took one, which
    /// lengthen the time before the next try.
    chain_refusals: u32,
}

impl<L: LinkedLogs> TopicPull<L> {
    pub fn new(
        logs: Rc<L>,
        key: TopicKey,
        members: Rc<TopicMembers>,
        settings: Rc<LinkPullSettings>,
        fenced: Rc<RefCell<HashSet<FencedKey>>>,
    ) -> Self {
        let cluster_uid = key.cluster_uid;
        Self {
            metrics: logs.metrics(),
            group: link_group_name(&settings.own_origin),
            logs,
            key,
            members,
            settings,
            fenced,
            cluster_uid,
            partitions: BTreeMap::new(),
            tiers: false,
            events: FuturesUnordered::new(),
            routing: false,
            creating_group: false,
            group_refusals: RefusalWarning::default(),
            next_seq: 0,
            next_entry: 0,
            plain_reads_until: None,
            chain_refusals: 0,
        }
    }

    pub async fn run(mut self, token: ShutdownToken) {
        info!(
            target: "shard",
            shard = self.logs.shard_id(),
            origin = %self.key.origin,
            stream_id = self.key.stream_id,
            topic_id = self.key.topic_id,
            "the link starts to pull a linked shadow topic"
        );
        self.refresh();
        self.push_tick();
        let mut moves_reads = true;
        while !self.partitions.is_empty() {
            if moves_reads {
                self.schedule();
            }
            let event = futures::select! {
                () = token.wait().fuse() => break,
                event = self.events.select_next_some() => event,
            };
            moves_reads = event.moves_reads();
            self.on_event(event);
        }
        for pulled in self.partitions.values() {
            self.metrics.forget_geo_link_partition(&pulled.label);
        }
        self.members.done.set(true);
        info!(
            target: "shard",
            shard = self.logs.shard_id(),
            origin = %self.key.origin,
            stream_id = self.key.stream_id,
            topic_id = self.key.topic_id,
            "the link stopped pulling a linked shadow topic"
        );
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::Tick => {
                self.retry_chained_reads(Instant::now());
                self.refresh();
                self.store_positions();
                self.report();
                self.push_tick();
            }
            Event::Wake {
                partition_id,
                entry,
            } => self.on_wake((partition_id, entry)),
            Event::Routed { link, groups } => self.on_routed(link, groups),
            Event::Read {
                link,
                targets,
                result,
            } => self.on_read(&link, targets, result),
            Event::ManifestRead {
                partition_id,
                entry,
                result,
            } => self.on_manifest_read((partition_id, entry), result),
            Event::SegmentRead {
                partition_id,
                entry,
                read,
                result,
            } => self.on_segment_read((partition_id, entry), read, result),
            Event::Probed {
                partition_id,
                entry,
                offset,
                read,
            } => self.on_probed((partition_id, entry), offset, read),
            Event::HandedOver {
                partition_id,
                entry,
                outcome,
            } => self.on_handed_over((partition_id, entry), outcome),
            Event::Committed {
                partition_id,
                entry,
                source,
                bytes,
                origin_timestamp,
                skips,
                status,
            } => self.on_committed(
                (partition_id, entry),
                source,
                bytes,
                origin_timestamp,
                &skips,
                status,
            ),
            Event::PositionStored {
                partition_id,
                entry,
                offset,
                result,
            } => self.on_position_stored((partition_id, entry), offset, result),
            Event::PositionDropped {
                partition_id,
                entry,
            } => {
                if let Some(pulled) = self
                    .partitions
                    .get_mut(&partition_id)
                    .filter(|pulled| pulled.entry == entry)
                {
                    pulled.pacer.on_failed();
                }
            }
            Event::GroupCreated(result) => self.on_group_created(result),
        }
    }

    /// Take the partitions of the last scan: start the new ones, drop the
    /// ones whose log this replica no longer leads.
    fn refresh(&mut self) {
        let members = self.members.partitions.borrow().clone();
        let fenced = self.fenced.borrow();
        let wanted: BTreeMap<u32, LinkedShadowPartition> = members
            .into_iter()
            .filter(|member| !fenced.contains(&FencedKey::of(member)))
            .map(|member| (partition_id(member.namespace), member))
            .collect();
        drop(fenced);
        let depth = self.reads_in_flight();
        let next_entry = &mut self.next_entry;
        let metrics = &self.metrics;
        self.partitions.retain(|partition_id, pulled| {
            // The origin can start to tier at any time, which changes what
            // the partition may read and not which partition it is.
            if let Some(member) = wanted.get(partition_id) {
                pulled.member.source.tiers = member.source.tiers;
            }
            let keep = wanted
                .get(partition_id)
                .is_some_and(|member| *member == pulled.member);
            if !keep {
                metrics.forget_geo_link_partition(&pulled.label);
            }
            keep
        });
        for (partition_id, member) in wanted {
            let _: &mut Pulled = self
                .partitions
                .entry(partition_id)
                .or_insert_with(|| Pulled {
                    entry: {
                        *next_entry += 1;
                        *next_entry
                    },
                    label: LinkedPartitionLabel {
                        origin: member.source.origin.clone(),
                        stream_id: u32::try_from(member.namespace.stream_id()).unwrap_or(u32::MAX),
                        topic_id: u32::try_from(member.namespace.topic_id()).unwrap_or(u32::MAX),
                        partition_id,
                    },
                    member,
                    follow: PartitionFollow::new(),
                    catch_up: CatchUp::default(),
                    phase: Phase::Idle,
                    pipeline: ReadPipeline::new(depth),
                    pending: Vec::new(),
                    pending_source: Source::Link,
                    then: NextRead::Now,
                    probe: false,
                    commits: 0,
                    pacer: PositionPacer::default(),
                    last_origin_timestamp: None,
                    reported: None,
                });
        }
        self.tiers = self
            .partitions
            .values()
            .any(|pulled| pulled.member.source.tiers);
    }

    /// Take the answers that the partitions are free to handle, then start
    /// the reads they want: the first read of an idle partition's pipeline,
    /// one more behind the reads out, a probe or a read of the origin's
    /// bucket.
    fn schedule(&mut self) {
        let partition_ids: Vec<u32> = self.partitions.keys().copied().collect();
        for partition_id in partition_ids {
            self.advance(partition_id);
        }
        if self.routing {
            return;
        }
        let mut targets = Vec::new();
        let mut planned = Planned::default();
        let bucket = self.readable_bucket();
        let now = Instant::now();
        let mut next_seq = self.next_seq;
        for (&partition_id, pulled) in &mut self.partitions {
            let start = match pulled.phase {
                Phase::HandingOver | Phase::Waiting { room: true } => pulled.read_on(
                    next_seq,
                    bucket.is_some(),
                    now,
                    self.settings.manifest_interval,
                ),
                Phase::Reading | Phase::Waiting { room: false } => None,
                Phase::Idle => match self
                    .logs
                    .linked_log(pulled.member.namespace, pulled.member.created_revision)
                {
                    LinkedLogView::Leading { next, .. } => {
                        let read = pulled.catch_up_read(
                            next,
                            bucket.is_some(),
                            now,
                            self.settings.manifest_interval,
                        );
                        planned.idle(partition_id, pulled, next, read, next_seq)
                    }
                    LinkedLogView::Gone | LinkedLogView::NotLeading => {
                        planned.gone.push(partition_id);
                        None
                    }
                },
            };
            if let Some(start) = start {
                targets.push(ReadTarget {
                    partition_id,
                    seq: next_seq,
                    start,
                });
                next_seq += 1;
            }
        }
        self.next_seq = next_seq;
        for partition_id in planned.gone {
            self.stop(partition_id);
        }
        for (partition_id, offset) in planned.probes {
            self.probe(partition_id, offset);
        }
        if let Some(bucket) = bucket {
            for partition_id in planned.manifests {
                self.read_manifest(&bucket, partition_id);
            }
            for (partition_id, read) in planned.segments {
                self.read_segment(&bucket, partition_id, read);
            }
        }
        if !targets.is_empty() {
            self.read_over_link(targets);
        }
    }

    /// Take the answers of a partition that is free to handle them, in the
    /// order its reads went out.
    fn advance(&mut self, partition_id: u32) {
        loop {
            let Some(pulled) = self.partitions.get_mut(&partition_id) else {
                return;
            };
            if pulled.phase != Phase::Idle {
                return;
            }
            if pulled.follow.holds_reads() {
                // The partition denied a batch while it handed over or
                // waited, so the reads out come back to a partition that
                // denies them, and no read goes out before the backoff.
                return self.after(partition_id, NextRead::Now);
            }
            let Some(taken) = pulled.pipeline.take() else {
                return;
            };
            self.on_taken(partition_id, taken);
        }
    }

    fn on_taken(&mut self, partition_id: u32, taken: Taken) {
        match taken.answer {
            Answer::Fetched {
                fetched,
                waited,
                session,
            } => {
                if let Some(pulled) = self.partitions.get_mut(&partition_id) {
                    pulled.follow.on_session(session);
                }
                self.on_fetched(
                    partition_id,
                    taken.requested,
                    fetched,
                    waited,
                    taken.chained,
                );
            }
            Answer::Failed => {
                let Some(pulled) = self.partitions.get_mut(&partition_id) else {
                    return;
                };
                let next = pulled.follow.on_link_failed();
                self.after(partition_id, next);
            }
        }
    }

    /// The most reads of one partition out at once.
    fn reads_in_flight(&self) -> usize {
        if self.plain_reads() {
            1
        } else {
            self.settings.reads_in_flight.max(1)
        }
    }

    const fn plain_reads(&self) -> bool {
        self.plain_reads_until.is_some()
    }

    /// Try chained reads again once the plain reads after a refusal of them
    /// lasted their time: the refusal can have come from an origin node
    /// that a rolling upgrade has replaced since, or from another cause.
    fn retry_chained_reads(&mut self, now: Instant) {
        if self.plain_reads_until.is_none_or(|until| now < until) {
            return;
        }
        self.plain_reads_until = None;
        let depth = self.reads_in_flight();
        info!(
            target: "shard",
            origin = %self.key.origin,
            depth,
            "the link tries chained reads of the linked shadow topic again"
        );
        for pulled in self.partitions.values_mut() {
            pulled.pipeline.widen(depth);
        }
    }

    /// Route `targets` to the origin's nodes that lead them, and read each
    /// node's share once routed.
    fn read_over_link(&mut self, targets: Vec<ReadTarget>) {
        self.routing = true;
        let links = self.logs.peer_links();
        let origin = self.key.origin.clone();
        let stream_id = self.peer_stream_id();
        let topic_id = self.peer_topic_id();
        let per_read = self.settings.partitions_per_read.max(1);
        self.events.push(Box::pin(async move {
            let link = match links.verified(&origin).await {
                Ok(link) => link,
                Err(error) => {
                    return Event::Routed {
                        link: Err(error),
                        groups: vec![targets],
                    };
                }
            };
            let mut by_node: BTreeMap<u8, Vec<ReadTarget>> = BTreeMap::new();
            let mut unrouted = Vec::new();
            let keys = targets.into_iter().map(|target| {
                let key = PartitionKey {
                    stream_id: stream_id.clone(),
                    topic_id: topic_id.clone(),
                    partition_id: target.partition_id,
                };
                (target, key)
            });
            link.link()
                .route_partitions(keys, |target, route| {
                    match route {
                        Ok(route) => by_node
                            .entry(route.primary_replica)
                            .or_default()
                            .push(target),
                        // The read reports the error of the partition.
                        Err(_) => unrouted.push(target),
                    }
                })
                .await;
            let mut groups: Vec<Vec<ReadTarget>> = by_node
                .into_values()
                .flat_map(|node_targets| {
                    node_targets
                        .chunks(per_read)
                        .map(<[ReadTarget]>::to_vec)
                        .collect::<Vec<_>>()
                })
                .collect();
            groups.extend(unrouted.chunks(per_read).map(<[ReadTarget]>::to_vec));
            Event::Routed {
                link: Ok(link),
                groups,
            }
        }));
    }

    /// The origin's bucket, while the topic tiers there, this node reads it
    /// as the cluster that the shadow topic was adopted from and a partition
    /// decides where it reads next.
    fn readable_bucket(&self) -> Option<PeerBucket> {
        if !self.tiers
            || !self
                .partitions
                .values()
                .any(|pulled| pulled.member.source.tiers && pulled.decides_read())
        {
            return None;
        }
        self.logs
            .peer_bucket(&self.key.origin)
            .filter(|bucket| bucket.reads(self.cluster_uid))
    }

    /// Where the origin's bucket holds the objects of its partition
    /// `partition_id`.
    fn origin_prefix(&self, partition_id: u32) -> ObjectPrefix {
        ObjectPrefix {
            stream_id: self.key.peer_stream_id,
            topic_id: u64::try_from(self.key.topic_id).unwrap_or(u64::MAX),
            partition_id: u64::from(partition_id),
            created_revision: self.key.incarnation,
        }
    }

    fn read_manifest(&self, bucket: &PeerBucket, partition_id: u32) {
        let Some(entry) = self.entry_of(partition_id) else {
            return;
        };
        let read = read_manifest(
            bucket.clone(),
            self.cluster_uid,
            self.origin_prefix(partition_id),
        );
        self.events.push(Box::pin(async move {
            Event::ManifestRead {
                partition_id,
                entry,
                result: read.await,
            }
        }));
    }

    fn read_segment(&self, bucket: &PeerBucket, partition_id: u32, read: SegmentRead) {
        let Some(entry) = self.entry_of(partition_id) else {
            return;
        };
        let reading = read_segment(
            bucket.clone(),
            self.cluster_uid,
            self.origin_prefix(partition_id),
            read,
            self.settings.bucket_read_bytes,
        );
        self.events.push(Box::pin(async move {
            Event::SegmentRead {
                partition_id,
                entry,
                read,
                result: reading.await,
            }
        }));
    }

    fn on_manifest_read(
        &mut self,
        (partition_id, entry): (u32, u64),
        result: Result<PartitionManifest, BucketReadError>,
    ) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        if pulled.phase != Phase::Reading {
            return;
        }
        let now = Instant::now();
        match result {
            Ok(manifest) => pulled.catch_up.on_manifest(manifest, now),
            Err(error) => {
                debug!(
                    target: "shard",
                    origin = %self.key.origin,
                    namespace_raw = pulled.member.namespace.inner(),
                    %error,
                    "the link pulls the linked shadow partition alone: the manifest of the \
                     origin's partition could not be read from the origin's bucket"
                );
                pulled.catch_up.pause(now, self.settings.bucket_pause);
            }
        }
        self.after(partition_id, NextRead::Now);
    }

    fn on_segment_read(
        &mut self,
        (partition_id, entry): (u32, u64),
        read: SegmentRead,
        result: Result<SegmentChunk, BucketReadError>,
    ) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        if pulled.phase != Phase::Reading {
            return;
        }
        let LinkedLogView::Leading { next, .. } = self
            .logs
            .linked_log(pulled.member.namespace, pulled.member.created_revision)
        else {
            return self.stop(partition_id);
        };
        if next != read.after_gap.unwrap_or(read.from) {
            // The shadow moved since the read started.
            return self.after(partition_id, NextRead::Now);
        }
        let now = Instant::now();
        let chunk = match result {
            Ok(chunk) if !chunk.batches.is_empty() => chunk,
            // The next batch ends past the origin's end that the link saw:
            // the link pulls it.
            Ok(_) => {
                pulled.catch_up.pause(now, self.settings.bucket_pause);
                return self.after(partition_id, NextRead::Now);
            }
            Err(error) => {
                warn!(
                    target: "shard",
                    origin = %self.key.origin,
                    namespace_raw = pulled.member.namespace.inner(),
                    segment = read.segment.start_offset,
                    %error,
                    "the link pulls the linked shadow partition alone for a while: a read of \
                     the origin's bucket failed"
                );
                pulled.catch_up.pause(now, self.settings.bucket_pause);
                return self.after(partition_id, NextRead::Now);
            }
        };
        let end = chunk
            .batches
            .last()
            .map_or(read.from, peer_link::FetchedBatch::end_offset);
        pulled.catch_up.on_taken(&read, chunk.next_position, end);
        pulled.follow.on_bucket_taken();
        pulled.pending = read.handovers(chunk.batches);
        pulled.pending_source = Source::Bucket;
        pulled.then = NextRead::Now;
        self.hand_over(partition_id);
    }

    fn on_routed(
        &mut self,
        link: Result<VerifiedLink, LinkUnusable>,
        groups: Vec<Vec<ReadTarget>>,
    ) {
        self.routing = false;
        let link = match link {
            Ok(link) if link.cluster_uid() == self.cluster_uid => link,
            Ok(link) => {
                error!(
                    target: "shard",
                    origin = %self.key.origin,
                    expected = format_args!("{:032x}", self.cluster_uid),
                    found = format_args!("{:032x}", link.cluster_uid()),
                    "the link reached another cluster than the one the shadow topic was adopted from"
                );
                return self.fail_reads(groups.into_iter().flatten().map(Self::pipelined));
            }
            Err(error) => {
                debug!(target: "shard", origin = %self.key.origin, %error, "the link cannot read now");
                return self.fail_reads(groups.into_iter().flatten().map(Self::pipelined));
            }
        };
        for group in groups {
            let request = self.read_request(&group);
            let targets = group.into_iter().map(Self::pipelined).collect();
            let link = link.clone();
            self.events.push(Box::pin(async move {
                let result = link.link().fetch(&request).await;
                Event::Read {
                    link,
                    targets,
                    result,
                }
            }));
        }
    }

    const fn pipelined(target: ReadTarget) -> (u32, u64) {
        (target.partition_id, target.seq)
    }

    fn read_request(&self, targets: &[ReadTarget]) -> FetchRequest {
        let consumer = WireIdentifier::named(&self.group).unwrap_or(WireIdentifier::numeric(0));
        FetchRequest {
            consumer: WireConsumer::consumer(consumer),
            stream_id: self.peer_stream_id(),
            topic_id: self.peer_topic_id(),
            wait: self.settings.read_wait,
            min_count: 1,
            count: self.settings.read_count.max(1),
            max_bytes: self.settings.read_bytes,
            auto_commit: false,
            metadata_op: 0,
            targets: targets
                .iter()
                .map(|target| FetchTarget {
                    partition_id: target.partition_id,
                    start: target.start,
                    max_bytes: self
                        .settings
                        .partition_read_bytes
                        .min(self.settings.read_bytes),
                    incarnation: Some(self.key.incarnation),
                    owner_generation: 0,
                })
                .collect(),
        }
    }

    /// The reads `(partition_id, seq)` came back without an answer.
    fn fail_reads(&mut self, reads: impl Iterator<Item = (u32, u64)>) {
        for (partition_id, seq) in reads {
            if let Some(pulled) = self.partitions.get_mut(&partition_id) {
                let _: bool = pulled.pipeline.answer(seq, Answer::Failed);
            }
        }
    }

    /// A probe of a partition came back without an answer.
    fn fail_probe(&mut self, partition_id: u32) {
        let Some(pulled) = self.partitions.get_mut(&partition_id) else {
            return;
        };
        let next = pulled.follow.on_link_failed();
        self.after(partition_id, next);
    }

    fn on_read(
        &mut self,
        link: &VerifiedLink,
        targets: Vec<(u32, u64)>,
        result: Result<Vec<FetchedPartition>, LinkError>,
    ) {
        let partitions = match result {
            Ok(fetched) => fetched,
            // An origin that does not know the chained kinds refuses the
            // whole request when it decodes it.
            Err(LinkError::Rejected(IggyError::InvalidCommand)) if !self.plain_reads() => {
                return self.read_plainly(Instant::now());
            }
            Err(error) => {
                self.logs
                    .peer_links()
                    .note_failure(&self.key.origin, &error);
                debug!(target: "shard", origin = %self.key.origin, %error, "a read of the origin failed");
                return self.fail_reads(targets.into_iter());
            }
        };
        // Batches that came in another session than the checked one may come
        // from another cluster, so none of them is appended.
        if !link.is_current() {
            debug!(
                target: "shard",
                origin = %self.key.origin,
                "the link changed its session during a read of the origin"
            );
            return self.fail_reads(targets.into_iter());
        }
        if !self.plain_reads() {
            if partitions.iter().any(refuses_chains) {
                return self.read_plainly(Instant::now());
            }
            self.chain_refusals = 0;
        }
        // A partition that brought messages ended the wait of the others.
        let waited = !partitions.iter().any(|partition| partition.status.is_ok());
        let mut answered: BTreeMap<u32, FetchedPartition> = partitions
            .into_iter()
            .map(|partition| (partition.partition_id, partition))
            .collect();
        for (partition_id, seq) in targets {
            let fetched = answered
                .remove(&partition_id)
                .unwrap_or_else(|| unanswered(partition_id));
            if let Some(pulled) = self.partitions.get_mut(&partition_id) {
                let _: bool = pulled.pipeline.answer(
                    seq,
                    Answer::Fetched {
                        fetched,
                        waited,
                        session: link.session(),
                    },
                );
            }
        }
    }

    /// The origin refused chained reads: every partition drops the reads
    /// out and reads one plain read at a time until
    /// [`plain_reads_for`] of the refusals ends.
    fn read_plainly(&mut self, now: Instant) {
        let lasts = plain_reads_for(self.chain_refusals);
        self.chain_refusals = self.chain_refusals.saturating_add(1);
        warn!(
            target: "shard",
            origin = %self.key.origin,
            retry_in = ?lasts,
            "the origin refuses chained reads: the link reads each partition of the linked \
             shadow topic one read at a time, and tries chained reads again later"
        );
        self.plain_reads_until = Some(now + lasts);
        for pulled in self.partitions.values_mut() {
            pulled.pipeline = ReadPipeline::new(1);
        }
    }

    /// Handle the answer for a read that the origin started at `requested`.
    fn on_fetched(
        &mut self,
        partition_id: u32,
        requested: u64,
        fetched: FetchedPartition,
        waited: bool,
        chained: bool,
    ) {
        let Some(pulled) = self.partitions.get_mut(&partition_id) else {
            return;
        };
        let LinkedLogView::Leading { next, .. } = self
            .logs
            .linked_log(pulled.member.namespace, pulled.member.created_revision)
        else {
            return self.stop(partition_id);
        };
        let expected = pulled.follow.fetch_from(next);
        if expected != requested || (chained && !continues_at(&fetched, requested)) {
            // The shadow moved since the read went out, or the origin did not
            // chain the read as expected: the reads out do not continue the
            // shadow, so the next one starts a chain at its end.
            pulled.pipeline.reset();
            // A fence covers the whole incarnation, and a failure waits its
            // backoff, whatever offset the read started at.
            let next_read = if expected == requested {
                NextRead::Now
            } else {
                pulled.follow.on_fetched(next, requested, fetched).next
            };
            return self.after(partition_id, next_read);
        }
        if fetched.status.is_ok() {
            pulled.catch_up.note_link_read(behind_by_more_than_a_read(
                &fetched,
                self.settings.partition_read_bytes,
            ));
        }
        let step = if matches!(fetched.status, Err(LinkError::NotRead)) {
            pulled.follow.on_not_read(next, requested, waited)
        } else {
            pulled.follow.on_fetched(next, requested, fetched)
        };
        self.note_step(partition_id, &step);
        let Some(partition) = self.partitions.get_mut(&partition_id) else {
            return;
        };
        if step.handovers.is_empty() {
            return self.after(partition_id, step.next);
        }
        partition.pending = step.handovers;
        partition.pending_source = Source::Link;
        // A batch that failed its checksums ends a step after the ones
        // before it, which go to the pump first.
        partition.then = step.next;
        self.hand_over(partition_id);
    }

    /// Log where an empty shadow starts, and the ranges the step proved
    /// gone, see [`Step::proven`]. The skips are counted when their batches
    /// commit, see [`Self::on_committed`].
    fn note_step(&self, partition_id: u32, step: &Step) {
        let Some(pulled) = self.partitions.get(&partition_id) else {
            return;
        };
        if let Some(start) = step.starts_at {
            info!(
                target: "shard",
                origin = %self.key.origin,
                namespace_raw = pulled.member.namespace.inner(),
                start,
                "the empty linked shadow partition starts at the first offset the origin holds"
            );
        }
        for skip in &step.proven {
            error!(
                target: "shard",
                origin = %self.key.origin,
                namespace_raw = pulled.member.namespace.inner(),
                from = skip.from,
                to = skip.to,
                reason = ?skip.reason,
                "the linked shadow partition skips offsets that the origin no longer holds whole, \
                 once the batch after them commits"
            );
        }
    }

    /// Hand the pending batches of a partition to the pump. The rest of a
    /// read of the bucket that waited for room goes only while the bucket
    /// still gives batches, see [`crate::link_pulls::BucketFence::allows`].
    fn hand_over(&mut self, partition_id: u32) {
        let Some(pulled) = self.partitions.get_mut(&partition_id) else {
            return;
        };
        let bucket_fence = if pulled.pending_source == Source::Bucket {
            let fence = self
                .logs
                .peer_bucket(&self.key.origin)
                .map(|bucket| bucket.fence(self.key.cluster_uid));
            if !pulled.pending.is_empty() && fence.as_ref().is_none_or(|fence| !fence.allows()) {
                pulled.pending.clear();
                pulled
                    .catch_up
                    .pause(Instant::now(), self.settings.bucket_pause);
                return self.after(partition_id, NextRead::Now);
            }
            fence
        } else {
            None
        };
        let handovers = std::mem::take(&mut pulled.pending);
        match self.logs.hand_over(
            pulled.member.namespace,
            pulled.member.created_revision,
            handovers,
            bucket_fence,
        ) {
            Ok(outcome) => {
                pulled.phase = Phase::HandingOver;
                let entry = pulled.entry;
                self.events.push(Box::pin(async move {
                    Event::HandedOver {
                        partition_id,
                        entry,
                        outcome: outcome.await,
                    }
                }));
            }
            Err(handovers) => {
                // The pump's inbox is full. The batches wait here.
                pulled.pending = handovers;
                let next = pulled.follow.on_not_accepted();
                self.after(partition_id, next);
            }
        }
    }

    fn on_handed_over(
        &mut self,
        (partition_id, entry): (u32, u64),
        outcome: Result<HandoverOutcome, oneshot::Canceled>,
    ) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        let Ok(outcome) = outcome else {
            // The pump dropped the handover: it is shutting down.
            return self.stop(partition_id);
        };
        pulled.commits += outcome.proposed.len();
        let source = pulled.pending_source;
        for proposed in outcome.proposed {
            self.events.push(Box::pin(async move {
                let status = proposed.reply.await.ok().map(|reply| reply.header().status);
                Event::Committed {
                    partition_id,
                    entry,
                    source,
                    bytes: proposed.bytes,
                    origin_timestamp: proposed.origin_timestamp,
                    skips: proposed.skips,
                    status,
                }
            }));
        }
        if let Some(HandoverStop::Refused(error)) = &outcome.stop {
            debug!(
                target: "shard",
                namespace_raw = pulled.member.namespace.inner(),
                %error,
                "the linked shadow partition refused a pulled batch"
            );
        }
        if matches!(outcome.stop, Some(HandoverStop::Malformed)) {
            error!(
                target: "shard",
                namespace_raw = pulled.member.namespace.inner(),
                "a pulled batch does not fit in a request of the linked shadow partition"
            );
        }
        if matches!(outcome.stop, Some(HandoverStop::BucketFenced)) {
            pulled
                .catch_up
                .pause(Instant::now(), self.settings.bucket_pause);
        }
        let then = std::mem::replace(&mut pulled.then, NextRead::Now);
        let next = match pulled.follow.after_handover(outcome.stop, then) {
            AfterHandover::Read(next) => next,
            AfterHandover::Stop => return self.stop(partition_id),
            AfterHandover::WaitForRoom(rest) => {
                pulled.pending = rest;
                pulled.phase = Phase::Waiting { room: true };
                if pulled.commits == 0 {
                    let wait = self.settings.min_backoff;
                    self.push_wake((partition_id, entry), wait);
                }
                return;
            }
        };
        self.after(partition_id, next);
    }

    /// The partition answered a proposed batch. Only a commit counts the
    /// batch's `skips`: a batch that did not commit leaves the shadow where
    /// it was, and the read that brings it again carries them again. A
    /// commit whose reply a view change lost counts none, and the step that
    /// proved them logged them, see [`Step::proven`].
    fn on_committed(
        &mut self,
        (partition_id, entry): (u32, u64),
        source: Source,
        bytes: u64,
        origin_timestamp: u64,
        skips: &[Skip],
        status: Option<u32>,
    ) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        pulled.commits = pulled.commits.saturating_sub(1);
        if status == Some(0) {
            match source {
                Source::Link => self.metrics.record_geo_link_pulled(&pulled.label, 1, bytes),
                Source::Bucket => self.metrics.record_geo_link_bucket(&pulled.label, 1, bytes),
            }
            let skipped = skips.iter().map(Skip::offsets).sum();
            if skipped > 0 {
                self.metrics.record_geo_link_skipped(&pulled.label, skipped);
            }
            pulled.last_origin_timestamp = Some(origin_timestamp);
            pulled.follow.on_committed();
        } else {
            // Not committed: the next read starts at the log's next offset,
            // after a backoff, and a read in flight from past it is dropped
            // when it returns.
            debug!(
                target: "shard",
                namespace_raw = pulled.member.namespace.inner(),
                status = ?status.map(IggyError::from_code_as_string),
                "the linked shadow partition did not commit a pulled batch"
            );
            pulled.follow.on_not_committed();
            if pulled.phase == Phase::Idle {
                return self.after(partition_id, NextRead::Now);
            }
        }
        if pulled.phase == (Phase::Waiting { room: true }) && pulled.commits == 0 {
            self.on_wake((partition_id, entry));
        }
    }

    fn on_wake(&mut self, (partition_id, entry): (u32, u64)) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        if !matches!(pulled.phase, Phase::Waiting { .. }) {
            return;
        }
        if pulled.pending.is_empty() {
            pulled.phase = Phase::Idle;
        } else {
            self.hand_over(partition_id);
        }
    }

    /// Follow `next` for a partition that is not reading or handing over.
    fn after(&mut self, partition_id: u32, next: NextRead) {
        let Some(pulled) = self.partitions.get_mut(&partition_id) else {
            return;
        };
        let next = pulled.follow.next_read(next);
        if next != NextRead::Now {
            // The partition reads again only after a backoff, a pause, a
            // probe or never.
            pulled.pipeline.reset();
        }
        let wait = match next {
            NextRead::Now => {
                if pulled.pending.is_empty() {
                    pulled.phase = Phase::Idle;
                    return;
                }
                Duration::ZERO
            }
            NextRead::AfterBackoff => pulled
                .follow
                .backoff(self.settings.min_backoff, self.settings.max_backoff),
            NextRead::AfterPause => self.settings.lost_tail_pause,
            NextRead::Probe => {
                pulled.phase = Phase::Idle;
                pulled.probe = true;
                return;
            }
            NextRead::Never => {
                if pulled.follow.state() == PullState::Fenced {
                    self.on_fenced(partition_id);
                }
                return;
            }
        };
        pulled.phase = Phase::Waiting { room: false };
        let entry = pulled.entry;
        self.push_wake((partition_id, entry), wait);
    }

    /// Poll `offset` of a partition, and ask where its log ends when the
    /// poll cannot tell, see [`Probed`].
    fn probe(&self, partition_id: u32, offset: u64) {
        let Some(entry) = self.entry_of(partition_id) else {
            return;
        };
        let target = PartitionTarget {
            key: PartitionKey {
                stream_id: self.peer_stream_id(),
                topic_id: self.peer_topic_id(),
                partition_id,
            },
            incarnation: Some(self.key.incarnation),
            generation: TargetGeneration::None,
        };
        let request = PollMessagesRequest {
            consumer: WireConsumer::consumer(
                WireIdentifier::named(&self.group).unwrap_or(WireIdentifier::numeric(0)),
            ),
            stream_id: self.peer_stream_id(),
            topic_id: self.peer_topic_id(),
            partition_id: Some(partition_id),
            strategy: WirePollingStrategy::offset(offset),
            count: 1,
            auto_commit: false,
        };
        let end_request = GetPartitionEndRequest {
            stream_id: self.peer_stream_id(),
            topic_id: self.peer_topic_id(),
            partition_id,
        };
        let incarnation = self.key.incarnation;
        let links = self.logs.peer_links();
        let origin = self.key.origin.clone();
        let cluster_uid = self.cluster_uid;
        self.events.push(Box::pin(async move {
            let read = match links.verified(&origin).await {
                Ok(link) if link.cluster_uid() == cluster_uid => {
                    let polled = link
                        .link()
                        .call_partition::<_, PollMessagesResponseHeader>(
                            POLL_MESSAGES_CODE,
                            &target,
                            &request,
                        )
                        .await
                        .and_then(|polled| probed(&polled, incarnation));
                    let result = match polled {
                        Ok(answer) if answer.needs_end(offset) => {
                            partition_end(link.link(), &target, &end_request, incarnation)
                                .await
                                .map(|end| Probed { end, ..answer })
                        }
                        other => other,
                    };
                    Some((link, result))
                }
                Ok(_) | Err(_) => None,
            };
            Event::Probed {
                partition_id,
                entry,
                offset,
                read,
            }
        }));
    }

    fn on_probed(
        &mut self,
        (partition_id, entry): (u32, u64),
        offset: u64,
        read: Option<(VerifiedLink, Result<Probed, LinkError>)>,
    ) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        if pulled.phase != Phase::Reading {
            return;
        }
        let answer = match read {
            Some((link, Ok(answer))) if link.is_current() => answer,
            Some((_, Err(error))) => {
                self.logs
                    .peer_links()
                    .note_failure(&self.key.origin, &error);
                return self.fail_probe(partition_id);
            }
            Some(_) | None => return self.fail_probe(partition_id),
        };
        let LinkedLogView::Leading { next, .. } = self
            .logs
            .linked_log(pulled.member.namespace, pulled.member.created_revision)
        else {
            return self.stop(partition_id);
        };
        let next_read = pulled.follow.on_probed(next, offset, answer);
        self.after(partition_id, next_read);
    }

    fn on_fenced(&mut self, partition_id: u32) {
        let Some(pulled) = self.partitions.get(&partition_id) else {
            return;
        };
        error!(
            target: "shard",
            origin = %self.key.origin,
            namespace_raw = pulled.member.namespace.inner(),
            incarnation = self.key.incarnation,
            "the origin's partition is another history than the adopted one: the link stops \
             pulling it"
        );
        self.metrics
            .set_geo_link_pull_state(&pulled.label, PullState::Fenced);
        let _: bool = self
            .fenced
            .borrow_mut()
            .insert(FencedKey::of(&pulled.member));
        // The gauge keeps showing the fence, so the series stays.
        let _: Option<Pulled> = self.partitions.remove(&partition_id);
    }

    /// Stop pulling a partition whose log this replica no longer leads.
    fn stop(&mut self, partition_id: u32) {
        if let Some(pulled) = self.partitions.remove(&partition_id) {
            self.metrics.forget_geo_link_partition(&pulled.label);
        }
    }

    fn push_wake(&self, (partition_id, entry): (u32, u64), wait: Duration) {
        self.events.push(Box::pin(async move {
            compio::time::sleep(wait).await;
            Event::Wake {
                partition_id,
                entry,
            }
        }));
    }

    /// Which entry of the partition `partition_id` the pull holds now.
    fn entry_of(&self, partition_id: u32) -> Option<u64> {
        self.partitions
            .get(&partition_id)
            .map(|pulled| pulled.entry)
    }

    fn push_tick(&self) {
        let tick = self.settings.tick;
        self.events.push(Box::pin(async move {
            compio::time::sleep(tick).await;
            Event::Tick
        }));
    }

    /// Store the committed offset of every partition whose offset moved, at
    /// most once per [`LinkPullSettings::position_interval`] each, and store
    /// it again now and then while it stays put, see [`PositionPacer`].
    fn store_positions(&mut self) {
        let now = Instant::now();
        let mut stores = Vec::new();
        for (&partition_id, pulled) in &mut self.partitions {
            let LinkedLogView::Leading {
                committed_next,
                generation,
                ..
            } = self
                .logs
                .linked_log(pulled.member.namespace, pulled.member.created_revision)
            else {
                continue;
            };
            if let Some(offset) =
                pulled
                    .pacer
                    .due(committed_next, now, self.settings.position_interval)
            {
                let member = (pulled.member.namespace, pulled.member.created_revision);
                stores.push(((partition_id, pulled.entry), member, offset, generation));
            }
        }
        if stores.is_empty() {
            return;
        }
        let links = self.logs.peer_links();
        for ((partition_id, entry), (namespace, created_revision), offset, generation) in stores {
            let logs = Rc::clone(&self.logs);
            let links = Rc::clone(&links);
            let origin = self.key.origin.clone();
            let target = PartitionTarget {
                key: PartitionKey {
                    stream_id: self.peer_stream_id(),
                    topic_id: self.peer_topic_id(),
                    partition_id,
                },
                incarnation: Some(self.key.incarnation),
                // The origin refuses a store that names an older generation
                // than the one that stored the position, so the store of a
                // primary that a view change deposed cannot move it back.
                generation: TargetGeneration::Link(generation.owner_generation()),
            };
            let request = StoreLinkOffsetRequest {
                store: StoreConsumerOffsetRequest {
                    consumer: WireConsumer::external_group(
                        WireIdentifier::named(&self.group).unwrap_or(WireIdentifier::numeric(0)),
                    ),
                    stream_id: self.peer_stream_id(),
                    topic_id: self.peer_topic_id(),
                    partition_id: Some(partition_id),
                    offset,
                    ack: AckLevel::Quorum,
                },
                created_revision: generation.revision,
            };
            let cluster_uid = self.cluster_uid;
            self.events.push(Box::pin(async move {
                let verified = links.verified(&origin).await;
                // The check of the link can outlast the leadership that the
                // store was decided under.
                if !matches!(
                    logs.linked_log(namespace, created_revision),
                    LinkedLogView::Leading { generation: current, .. } if current == generation
                ) {
                    return Event::PositionDropped {
                        partition_id,
                        entry,
                    };
                }
                let result = match verified {
                    Ok(link) if link.cluster_uid() == cluster_uid => link
                        .checked_link()
                        .store_link_offset(&target, &request)
                        .await
                        .inspect_err(|error| {
                            // A grant that the store lacks says nothing of
                            // the link, whose pulls go on.
                            if !is_refused_store(error) {
                                links.note_failure(&origin, error);
                            }
                        }),
                    Ok(_) | Err(_) => Err(LinkError::Unreachable),
                };
                Event::PositionStored {
                    partition_id,
                    entry,
                    offset,
                    result,
                }
            }));
        }
    }

    fn on_position_stored(
        &mut self,
        (partition_id, entry): (u32, u64),
        offset: u64,
        result: Result<(), LinkError>,
    ) {
        let Some(pulled) = self
            .partitions
            .get_mut(&partition_id)
            .filter(|pulled| pulled.entry == entry)
        else {
            return;
        };
        match result {
            Ok(()) => pulled.pacer.on_stored(offset),
            Err(error) if is_missing_group(&error) => {
                pulled.pacer.on_missing_group();
                self.create_group();
            }
            Err(error) if is_refused_store(&error) => {
                self.metrics
                    .record_geo_link_refused_position_store(&pulled.label);
                if !pulled.pacer.on_refused(Instant::now()) {
                    return;
                }
                if matches!(error, LinkError::Fenced) {
                    warn!(
                        target: "shard",
                        origin = %self.key.origin,
                        group = %self.group,
                        namespace_raw = pulled.member.namespace.inner(),
                        offset,
                        %error,
                        "the origin refuses to store the position of the linked shadow partition: \
                         its partition is another incarnation than the one that the link pulls, \
                         as after the topic was deleted and created again there, or the origin \
                         node does not know the topic's create yet. The link stores the position \
                         less often, and the pull of the partition stops once the listing of the \
                         peer detaches the old shadow topic"
                    );
                } else if is_refused_generation(&error) {
                    warn!(
                        target: "shard",
                        origin = %self.key.origin,
                        group = %self.group,
                        namespace_raw = pulled.member.namespace.inner(),
                        offset,
                        %error,
                        "the origin refuses the position of the linked shadow partition: it keeps \
                         one that a newer link generation stored, as after a restore of this \
                         cluster from a backup. The link stores it less often until the position \
                         is reset on the origin: delete the offsets of the link group there"
                    );
                } else {
                    warn!(
                        target: "shard",
                        origin = %self.key.origin,
                        group = %self.group,
                        namespace_raw = pulled.member.namespace.inner(),
                        offset,
                        %error,
                        "the origin refuses to store the position of the linked shadow partition, \
                         so its retention does not hold what this cluster did not pull yet. The \
                         pulls go on, and the link stores the position less often until the \
                         origin takes it: the error names what to change on the origin"
                    );
                }
            }
            Err(error) => {
                pulled.pacer.on_failed();
                debug!(
                    target: "shard",
                    origin = %self.key.origin,
                    namespace_raw = pulled.member.namespace.inner(),
                    %error,
                    "the link could not store the position of the linked shadow partition"
                );
            }
        }
    }

    /// Create this cluster's link group on the origin's topic of the
    /// incarnation that the pull follows. The next store goes after it.
    fn create_group(&mut self) {
        if self.creating_group {
            return;
        }
        let Ok(name) = WireName::new(&self.group) else {
            return;
        };
        self.creating_group = true;
        let links = self.logs.peer_links();
        let origin = self.key.origin.clone();
        let cluster_uid = self.cluster_uid;
        let request = CreateLinkGroupRequest {
            group: CreateConsumerGroupRequest {
                stream_id: self.peer_stream_id(),
                topic_id: self.peer_topic_id(),
                name,
            },
            created_revision: self.key.incarnation,
        };
        self.events.push(Box::pin(async move {
            let result = match links.verified(&origin).await {
                Ok(link) if link.cluster_uid() == cluster_uid => {
                    match link.checked_link().create_link_group(&request).await {
                        Err(LinkError::Rejected(IggyError::ConsumerGroupNameAlreadyExists(..))) => {
                            Ok(())
                        }
                        result => result.inspect_err(|error| {
                            if !is_refused_store(error) {
                                links.note_failure(&origin, error);
                            }
                        }),
                    }
                }
                Ok(_) | Err(_) => Err(LinkError::Unreachable),
            };
            Event::GroupCreated(result)
        }));
    }

    /// The origin answered the creation of the link group with `result`. A
    /// refusal counts as a refused store of each partition whose store
    /// found the group missing, and backs their stores off.
    fn on_group_created(&mut self, result: Result<(), LinkError>) {
        self.creating_group = false;
        let refused = result.as_ref().is_err_and(is_refused_store);
        for pulled in self.partitions.values_mut() {
            if pulled.pacer.on_group_answered(refused) {
                self.metrics
                    .record_geo_link_refused_position_store(&pulled.label);
            }
        }
        let Err(error) = result else {
            self.group_refusals.clear();
            return;
        };
        if !refused {
            warn!(
                target: "shard",
                origin = %self.key.origin,
                group = %self.group,
                %error,
                "the link could not create its group on the origin"
            );
        } else if self.group_refusals.due(Instant::now()) {
            if matches!(error, LinkError::Fenced) {
                warn!(
                    target: "shard",
                    origin = %self.key.origin,
                    group = %self.group,
                    %error,
                    "the origin refuses to create the link group: its topic of that id is another \
                     incarnation than the one that the link pulls, as after the topic was \
                     deleted and created again there, or the origin node does not know the \
                     topic's create yet. The link stores the positions less often, and the pull \
                     of the topic stops once the listing of the peer detaches the old shadow topic"
                );
            } else {
                warn!(
                    target: "shard",
                    origin = %self.key.origin,
                    group = %self.group,
                    %error,
                    "the origin refuses to create the link group, so it stores no position of \
                     the linked shadow topic and its retention does not hold what this cluster \
                     did not pull yet. The pulls go on, and the link stores the positions less \
                     often until the origin takes them: the error names what to change on the \
                     origin"
                );
            }
        }
    }

    /// Update the lag and state metrics of every partition, and log each
    /// change of state once.
    fn report(&mut self) {
        let now = IggyTimestamp::now().as_micros();
        for pulled in self.partitions.values_mut() {
            let state = pulled.follow.state();
            if pulled.reported != Some(state) {
                log_state(&self.key.origin, &pulled.member, pulled.reported, state);
                self.metrics.set_geo_link_pull_state(&pulled.label, state);
                pulled.reported = Some(state);
            }
            let LinkedLogView::Leading { committed_next, .. } = self
                .logs
                .linked_log(pulled.member.namespace, pulled.member.created_revision)
            else {
                continue;
            };
            let Some(origin_end) = pulled.follow.origin_end() else {
                continue;
            };
            let offsets = origin_end.saturating_sub(committed_next);
            let millis = if offsets == 0 {
                0
            } else {
                pulled
                    .last_origin_timestamp
                    .map_or(0, |stored| now.saturating_sub(stored) / 1_000)
            };
            self.metrics
                .set_geo_link_lag(&pulled.label, offsets, millis);
        }
    }

    fn peer_stream_id(&self) -> WireIdentifier {
        WireIdentifier::numeric(u32::try_from(self.key.peer_stream_id).unwrap_or(u32::MAX))
    }

    fn peer_topic_id(&self) -> WireIdentifier {
        WireIdentifier::numeric(u32::try_from(self.key.topic_id).unwrap_or(u32::MAX))
    }
}

fn log_state(
    origin: &str,
    member: &LinkedShadowPartition,
    before: Option<PullState>,
    state: PullState,
) {
    let namespace_raw = member.namespace.inner();
    let before = before.map(PullState::label);
    match state {
        PullState::Pulling => info!(
            target: "shard", origin, namespace_raw, ?before,
            "the link pulls the linked shadow partition"
        ),
        PullState::CatchingUp => info!(
            target: "shard", origin, namespace_raw, ?before,
            "the linked shadow partition takes the origin's sealed segments from the origin's \
             bucket, and the link pulls the rest after them"
        ),
        PullState::WaitingForLink => warn!(
            target: "shard", origin, namespace_raw, ?before,
            "the link waits for the origin to answer the reads of the linked shadow partition"
        ),
        PullState::OriginLostTail => error!(
            target: "shard", origin, namespace_raw, ?before,
            "the origin's partition ends below the linked shadow partition: the origin lost \
             offsets that the shadow holds, and the link pulls again once the origin passes \
             the shadow's end"
        ),
        PullState::Fenced => warn!(
            target: "shard", origin, namespace_raw, ?before,
            "the origin fenced a read of the linked shadow partition: the origin's partition is \
             another incarnation, or the origin node that served the read does not know the \
             topic's create yet; the link reads again after a backoff"
        ),
    }
}

fn partition_id(namespace: IggyNamespace) -> u32 {
    u32::try_from(namespace.partition_id()).unwrap_or(u32::MAX)
}

/// Whether the origin refused a store of the position because it keeps one
/// that a newer link generation stored.
const fn is_refused_generation(error: &LinkError) -> bool {
    matches!(
        error,
        LinkError::Rejected(IggyError::ConsumerGroupPartitionNotOwned(..))
    )
}

/// Whether the origin refused a store of the position, or the creation of
/// the link group, for the request itself, as at its limit of offsets, for
/// a grant that the link's user lacks or for a topic of another incarnation
/// than the one that the link pulls, and would refuse it again. The answers
/// on which the link starts a new session are no such refusal.
pub(super) const fn is_refused_store(error: &LinkError) -> bool {
    matches!(
        error,
        LinkError::Rejected(_) | LinkError::Permission(IggyError::Unauthorized) | LinkError::Fenced
    ) && !matches!(
        error,
        LinkError::Rejected(IggyError::InvalidSession(_) | IggyError::EpochRoutesRequired)
    )
}

const fn is_missing_group(error: &LinkError) -> bool {
    matches!(
        error,
        LinkError::Rejected(
            IggyError::ConsumerGroupNameNotFound(..) | IggyError::ConsumerGroupIdNotFound(..)
        )
    )
}

/// How long a topic reads plainly after `refusals` earlier refusals of
/// chained reads since the origin last took one: [`PLAIN_READS_MIN`],
/// doubled for each, at most [`PLAIN_READS_MAX`].
pub(super) fn plain_reads_for(refusals: u32) -> Duration {
    PLAIN_READS_MIN
        .saturating_mul(1 << refusals.min(31))
        .min(PLAIN_READS_MAX)
}

/// The answer of an origin that does not know chained reads.
const fn refuses_chains(partition: &FetchedPartition) -> bool {
    matches!(
        partition.status,
        Err(LinkError::Rejected(IggyError::InvalidCommand))
    )
}

/// The probe answer of the poll reply `polled`. Only a reply of the
/// incarnation `incarnation` names the partition's last offset: a server
/// answers a poll it could not serve with an empty reply of no incarnation,
/// which proves nothing.
pub(super) const fn probed(
    polled: &PollMessagesResponseHeader,
    incarnation: u64,
) -> Result<Probed, LinkError> {
    if polled.context.incarnation != incarnation {
        return Err(LinkError::Transient(IggyError::TransientNotAccepted));
    }
    Ok(Probed {
        current_offset: polled.current_offset,
        found: polled.messages_count > 0,
        end: None,
    })
}

/// Where the log of the origin's partition `target` ends, as `request`
/// asks it. `Ok(None)` when the origin does not know `GetPartitionEnd`: an
/// older origin refuses it with `InvalidCommand`, and the probe then judges
/// by the poll alone. Any other failure says nothing of where the log ends,
/// so the probe fails and runs again.
async fn partition_end(
    link: &PeerLink,
    target: &PartitionTarget,
    request: &GetPartitionEndRequest,
    incarnation: u64,
) -> Result<Option<u64>, LinkError> {
    match link
        .call_partition::<_, PartitionEndResponse>(GET_PARTITION_END_CODE, target, request)
        .await
    {
        Ok(answer) => named_end(&answer, incarnation).map(Some),
        Err(LinkError::Rejected(IggyError::InvalidCommand)) => Ok(None),
        Err(error) => {
            debug!(
                partition_id = request.partition_id,
                %error,
                "link pull: the origin did not say where the log of a partition ends"
            );
            Err(error)
        }
    }
}

/// The end that `answer` names. As with [`probed`], only an answer of the
/// incarnation `incarnation` names it.
pub(super) const fn named_end(
    answer: &PartitionEndResponse,
    incarnation: u64,
) -> Result<u64, LinkError> {
    if answer.context.incarnation != incarnation {
        return Err(LinkError::Transient(IggyError::TransientNotAccepted));
    }
    Ok(answer.end)
}

/// A partition that a read named and whose answer is missing.
fn unanswered(partition_id: u32) -> FetchedPartition {
    FetchedPartition {
        partition_id,
        status: Err(LinkError::Transient(IggyError::TransientNotAccepted)),
        current_offset: 0,
        next_offset: 0,
        messages_count: 0,
        context: PartitionContext::default(),
        batches: Vec::new(),
    }
}
