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

//! The link pulls each linked shadow partition from its origin.
//!
//! A linked shadow partition is one of a peer's `geo_link` topic adopted in
//! this cluster. Its log holds the origin's batches at the origin's
//! offsets, and only the link appends to it. On every shard,
//! [`run_link_pulls`] looks every [`LinkPullSettings::scan_interval`] for
//! the linked shadow partitions whose log this replica leads, and runs one
//! pull per shadow topic for them (see `task`). A pull reads the origin's
//! partitions with `FetchMessages`, joins the batches that a read cut,
//! checks their checksums and hands them to the pump as
//! [`LifecycleFrame::LinkedHandover`]. The pump proposes each one as a
//! linked request, which appends it at the offsets it carries.
//!
//! A pull stops for a partition once this replica no longer leads its log,
//! and once the partition is another incarnation. A read that the origin
//! fences backs off and goes again, since the origin node that served it
//! may only lag the create of a recreated topic: the link then asks the
//! other origin nodes for the route first, and passes over a route of
//! another incarnation than the read names while another node may name it.
//! The pull of a topic that was created again stops once the scan no longer
//! finds its partitions. Two pulls of one partition, such as the pull of an
//! old primary that has not seen its demotion yet, append nothing twice: the
//! partition refuses a batch whose offsets its log holds.
//!
//! Each pull also stores the shadow's committed offset on the origin, as the
//! offset of the external group [`iggy_common::link_group_name`] of this
//! cluster, so that the origin keeps what the shadow has not pulled yet.
//!
//! On a node that also reads the origin's bucket, a shadow that is more than
//! one sealed segment behind takes those segments from the bucket, through
//! the same linked requests, and the link pulls the rest (see `catch_up`).

mod bucket;
mod catch_up;
#[cfg(test)]
mod catch_up_tests;
mod follow;
mod pipeline;
#[cfg(test)]
mod pipeline_tests;
#[cfg(test)]
mod pull_tests;
mod task;
#[cfg(test)]
mod tests;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;
use std::time::Duration;

use consensus::{MetadataHandle, PartitionsHandle};
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::consensus::{ReplyHeader, RoutedRequestHeader};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{MessageBus, ShutdownToken};
use metadata::stm::stream::LinkedShadowSource;
use partitions::{LinkGeneration, LinkedAppendError, LinkedGap, linked_request_in};
use peer_link::FetchedBatch;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::metrics::ShardMetrics;
use crate::peer_links::PeerLinks;
use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, RestorableMetadataStm, ShardFrame};
use iggy_binary_protocol::PrepareHeader;

pub use bucket::{BucketFence, PeerBucket};
pub(crate) use follow::PullState;
pub use follow::{Handover, HandoverGap, Skip, SkipReason};

// A fetched batch becomes a linked request in place: the request header
// goes into the room in front of the batch.
const _: () = assert!(FetchedBatch::HEADER_ROOM == size_of::<RoutedRequestHeader>());

/// How the link pulls.
///
/// The server sets `read_wait`, `read_bytes`, `partition_read_bytes`,
/// `partitions_per_read`, `reads_in_flight` and `position_interval` from the
/// `link_*` keys of `[geo]`; the rest keep [`Self::new`]'s values.
#[derive(Debug, Clone)]
pub struct LinkPullSettings {
    /// This cluster's `geo.origin`. The origin keeps the position of the
    /// pulls of this cluster under its link group.
    pub own_origin: String,
    /// How often a shard looks for the linked shadow partitions whose log
    /// this replica leads.
    pub scan_interval: Duration,
    /// How long the origin holds a read that finds no message.
    pub read_wait: Duration,
    /// The most partitions of one origin node in one read.
    pub partitions_per_read: usize,
    /// The most reads of one partition at the origin at once. With more
    /// than one, the reads form a chain that the origin answers in turn, so
    /// a message that commits while an answer travels finds the next read
    /// already waiting. One reads a partition again only once its answer
    /// came back.
    pub reads_in_flight: usize,
    /// The most messages of one read.
    pub read_count: u32,
    /// The most bytes of the records of one read.
    pub read_bytes: u32,
    /// The most bytes of the records of one partition in one read.
    pub partition_read_bytes: u32,
    /// How often a partition's committed offset is stored on the origin at
    /// most.
    pub position_interval: Duration,
    /// The first wait after a failed read.
    pub min_backoff: Duration,
    /// Upper bound on the wait after consecutive failures.
    pub max_backoff: Duration,
    /// How long a partition whose origin lost its tail waits between reads.
    pub lost_tail_pause: Duration,
    /// How often a pull refreshes its partitions, stores positions and
    /// updates the metrics.
    pub tick: Duration,
    /// How old the manifest of an origin's partition may get before a
    /// shadow that is behind reads it again from the origin's bucket.
    pub manifest_interval: Duration,
    /// The most bytes of one read of a segment of the origin's bucket. A
    /// longer batch is read whole.
    pub bucket_read_bytes: u64,
    /// How long the link alone pulls a partition after a read of the
    /// origin's bucket failed.
    pub bucket_pause: Duration,
}

impl LinkPullSettings {
    /// Use the default read, retry and polling limits for this geo origin.
    #[must_use]
    pub const fn new(own_origin: String) -> Self {
        Self {
            own_origin,
            scan_interval: Duration::from_millis(500),
            read_wait: Duration::from_secs(5),
            partitions_per_read: 32,
            reads_in_flight: 4,
            read_count: 10_000,
            read_bytes: 16 << 20,
            partition_read_bytes: 1 << 20,
            position_interval: Duration::from_secs(1),
            min_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            lost_tail_pause: Duration::from_secs(1),
            tick: Duration::from_millis(250),
            manifest_interval: Duration::from_secs(5),
            bucket_read_bytes: 4 << 20,
            bucket_pause: Duration::from_secs(5),
        }
    }
}

/// A linked shadow partition whose log this replica leads, with where the
/// link pulls it from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkedShadowPartition {
    /// The partition in this cluster that receives the pulled batches.
    pub namespace: IggyNamespace,
    /// Its incarnation in this cluster.
    pub created_revision: u64,
    /// The peer and topic incarnation from which to pull this partition.
    pub source: LinkedShadowSource,
}

/// What a pull sees of a linked shadow partition now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkedLogView {
    /// The partition is not here, or is another incarnation.
    Gone,
    /// This replica does not lead its log.
    NotLeading,
    /// This replica leads the linked partition and can propose batches for it.
    Leading {
        /// See `IggyPartition::linked_next_offset`.
        next: u64,
        /// See `IggyPartition::offset_frontier`.
        committed_next: u64,
        /// The generation that a store of the link position names on the
        /// origin, see `IggyPartition::link_generation`.
        generation: LinkGeneration,
    },
}

/// A batch the pump proposed, with the reply that its commit sends.
pub struct Proposed {
    /// The first offset after the proposed batch.
    pub end_offset: u64,
    /// When the origin stored the batch, in microseconds since the Unix
    /// epoch.
    pub origin_timestamp: u64,
    /// Encoded length of the batch in bytes.
    pub bytes: u64,
    /// The skips of the batch's handover, which count once it commits.
    pub skips: Vec<Skip>,
    /// Resolves when the partition answers the proposed append.
    pub reply: consensus::Receiver<Message<ReplyHeader>>,
}

/// Why the pump stopped proposing the batches of a handover.
#[derive(Debug)]
pub enum HandoverStop {
    /// The partition is not here, or is another incarnation.
    Gone,
    /// This replica no longer leads the partition's log.
    NotPrimary,
    /// The partition takes no request now. The batches from the first one
    /// it did not take.
    NoRoom(Vec<Handover>),
    /// The partition rejected the linked append.
    Refused(LinkedAppendError),
    /// The batch is not one the partition can append.
    Malformed,
    /// A recovery probe or identity change stopped bucket catch-up for this
    /// handover before all of its batches were proposed.
    BucketFenced,
}

/// What the pump did with a handover.
pub struct HandoverOutcome {
    /// Batches accepted for proposal, in the order received.
    pub proposed: Vec<Proposed>,
    /// Why the remaining batches could not be proposed.
    pub stop: Option<HandoverStop>,
}

/// The shard as a pull sees it. A trait so that the pull does not carry the
/// shard's type parameters.
pub trait LinkedLogs: 'static {
    /// The shard whose primary partitions this pull follows.
    fn shard_id(&self) -> u16;

    /// Metrics for the pulls run by this shard.
    fn metrics(&self) -> ShardMetrics;

    /// The links through which this shard reads each origin.
    fn peer_links(&self) -> Rc<PeerLinks>;

    /// The bucket of the peer `origin`, `None` on a node that does not read
    /// it.
    fn peer_bucket(&self, origin: &str) -> Option<PeerBucket>;

    /// The linked shadow partitions of this shard whose log this replica
    /// leads, in namespace order.
    fn linked_partitions(&self) -> Vec<LinkedShadowPartition>;

    /// Current leadership and offsets for this partition incarnation.
    fn linked_log(&self, namespace: IggyNamespace, created_revision: u64) -> LinkedLogView;

    /// Hand `handovers` to the pump. `bucket_fence` is set for batches read
    /// from the origin's bucket, so the pump stops proposing them if a
    /// recovery probe or identity change arrived before or during the
    /// handover. `Err` gives them back when the pump's inbox is full.
    ///
    /// # Errors
    /// The handovers, when the inbox refused the frame.
    fn hand_over(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        handovers: Vec<Handover>,
        bucket_fence: Option<BucketFence>,
    ) -> Result<oneshot::Receiver<HandoverOutcome>, Vec<Handover>>;

    /// Run a pull task on the executor that owns this shard.
    fn spawn(&self, future: LocalBoxFuture<'static, ()>);
}

/// The handovers that wait for the pump. A frame carries only a ticket:
/// frames cross threads, and the batches and replies of a handover stay on
/// this one.
#[derive(Default)]
pub(crate) struct LinkHandovers {
    parked: RefCell<HashMap<u64, ParkedHandover>>,
    /// Partition incarnations whose handover was popped from `parked` and is
    /// still proposing batches on the pump.
    active: RefCell<Vec<(IggyNamespace, u64)>>,
    tickets: Cell<u64>,
}

impl LinkHandovers {
    /// Whether this shard holds parked or in-flight linked batches waiting to
    /// be proposed for `namespace` at `created_revision`.
    pub(crate) fn has_pending(&self, namespace: IggyNamespace, created_revision: u64) -> bool {
        self.parked.borrow().values().any(|parked| {
            parked.namespace == namespace && parked.created_revision == created_revision
        }) || self
            .active
            .borrow()
            .contains(&(namespace, created_revision))
    }

    fn activate(&self, namespace: IggyNamespace, created_revision: u64) -> ActiveHandover<'_> {
        self.active.borrow_mut().push((namespace, created_revision));
        ActiveHandover {
            handovers: self,
            namespace,
            created_revision,
        }
    }
}

struct ActiveHandover<'a> {
    handovers: &'a LinkHandovers,
    namespace: IggyNamespace,
    created_revision: u64,
}

impl Drop for ActiveHandover<'_> {
    fn drop(&mut self) {
        let mut active = self.handovers.active.borrow_mut();
        if let Some(position) = active
            .iter()
            .position(|entry| *entry == (self.namespace, self.created_revision))
        {
            let _: (IggyNamespace, u64) = active.swap_remove(position);
        }
    }
}

struct ParkedHandover {
    namespace: IggyNamespace,
    created_revision: u64,
    handovers: Vec<Handover>,
    bucket_fence: Option<BucketFence>,
    done: oneshot::Sender<HandoverOutcome>,
}

/// Run the pulls of the linked shadow partitions of the shard of `logs`
/// until `token` fires.
pub async fn run_link_pulls<L: LinkedLogs>(
    logs: Rc<L>,
    settings: LinkPullSettings,
    token: ShutdownToken,
) {
    let settings = Rc::new(settings);
    let fenced: Rc<RefCell<HashSet<task::FencedKey>>> = Rc::default();
    let mut topics: HashMap<task::TopicKey, Rc<task::TopicMembers>> = HashMap::new();
    loop {
        let links = logs.peer_links();
        let mut wanted: BTreeMap<task::TopicKey, Vec<LinkedShadowPartition>> = BTreeMap::new();
        for partition in logs.linked_partitions() {
            if !links.is_configured(&partition.source.origin)
                || fenced.borrow().contains(&task::FencedKey::of(&partition))
            {
                continue;
            }
            wanted
                .entry(task::TopicKey::of(&partition))
                .or_default()
                .push(partition);
        }
        topics.retain(|key, members| {
            let keep = !members.is_done() && wanted.contains_key(key);
            if !keep {
                members.set(Vec::new());
            }
            keep
        });
        for (key, partitions) in wanted {
            if let Some(members) = topics.get(&key) {
                members.set(partitions);
                continue;
            }
            let members = Rc::new(task::TopicMembers::new(partitions));
            let _: Option<Rc<task::TopicMembers>> = topics.insert(key.clone(), Rc::clone(&members));
            let pull = task::TopicPull::new(
                Rc::clone(&logs),
                key,
                members,
                Rc::clone(&settings),
                Rc::clone(&fenced),
            );
            logs.spawn(Box::pin(pull.run(token.clone())));
        }
        if !token.sleep_or_shutdown(settings.scan_interval).await {
            break;
        }
    }
    for members in topics.values() {
        members.set(Vec::new());
    }
}

impl<B, MJ, S, M, T, SB> LinkedLogs for IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + Clone + Unpin + 'static,
    MJ: JournalHandle + 'static,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    M: RestorableMetadataStm + 'static,
    T: ShardsTable + 'static,
    SB: SuperblockStore + 'static,
{
    fn shard_id(&self) -> u16 {
        self.id
    }

    fn metrics(&self) -> ShardMetrics {
        ShardMetrics::clone(&self.metrics)
    }

    fn peer_links(&self) -> Rc<PeerLinks> {
        Self::peer_links(self)
    }

    fn peer_bucket(&self, origin: &str) -> Option<PeerBucket> {
        let stores = self.peer_stores();
        let peer = stores.get(origin)?;
        Some(PeerBucket {
            objects: peer.manifest_objects(),
            layout: peer.layout().clone(),
            status: peer.shared_status().clone(),
        })
    }

    fn linked_partitions(&self) -> Vec<LinkedShadowPartition> {
        let partitions = self.plane.partitions();
        let streams = self.plane.metadata().mux_stm.streams();
        let mut linked: Vec<LinkedShadowPartition> = partitions
            .namespaces()
            .filter_map(|namespace| {
                let partition = partitions.get_by_ns(namespace)?;
                if !partition.is_linked() || !partition.leads_linked_log() {
                    return None;
                }
                Some(LinkedShadowPartition {
                    namespace: *namespace,
                    created_revision: partition.created_revision(),
                    source: streams.linked_shadow_source(*namespace)?,
                })
            })
            .collect();
        linked.sort_by_key(|partition| partition.namespace);
        linked
    }

    fn linked_log(&self, namespace: IggyNamespace, created_revision: u64) -> LinkedLogView {
        let partitions = self.plane.partitions();
        let Some(partition) = partitions
            .get_by_ns(&namespace)
            .filter(|partition| partition.created_revision() == created_revision)
        else {
            return LinkedLogView::Gone;
        };
        if !partition.leads_linked_log() {
            return LinkedLogView::NotLeading;
        }
        LinkedLogView::Leading {
            next: partition.linked_next_offset(),
            committed_next: partition.offset_frontier(),
            generation: partition.link_generation(),
        }
    }

    fn hand_over(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        handovers: Vec<Handover>,
        bucket_fence: Option<BucketFence>,
    ) -> Result<oneshot::Receiver<HandoverOutcome>, Vec<Handover>> {
        let Some(sender) = self.senders.get(usize::from(self.id)) else {
            return Err(handovers);
        };
        let ticket = self.link_handovers.tickets.get().wrapping_add(1);
        self.link_handovers.tickets.set(ticket);
        let (done, outcome) = oneshot::channel();
        let _: Option<ParkedHandover> = self.link_handovers.parked.borrow_mut().insert(
            ticket,
            ParkedHandover {
                namespace,
                created_revision,
                handovers,
                bucket_fence,
                done,
            },
        );
        let frame = ShardFrame::lifecycle(LifecycleFrame::LinkedHandover { ticket });
        if sender.try_send(frame).is_err() {
            let parked = self.link_handovers.parked.borrow_mut().remove(&ticket);
            return Err(parked.map_or_default(|parked| parked.handovers));
        }
        Ok(outcome)
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        self.bus.spawn(future);
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Propose the batches parked under `ticket`, in order, while this
    /// replica leads the partition's log and the partition takes them.
    pub(crate) async fn on_linked_handover(&self, ticket: u64)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let Some(parked) = self.link_handovers.parked.borrow_mut().remove(&ticket) else {
            return;
        };
        let _active = self
            .link_handovers
            .activate(parked.namespace, parked.created_revision);
        let outcome = self
            .propose_linked(
                parked.namespace,
                parked.created_revision,
                parked.handovers,
                parked.bucket_fence.as_ref(),
            )
            .await;
        let _: Option<()> = parked.done.send(outcome).ok();
    }

    async fn propose_linked(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        handovers: Vec<Handover>,
        bucket_fence: Option<&BucketFence>,
    ) -> HandoverOutcome
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let metadata_op = self.plane.metadata().applied_frontier().get();
        let mut proposed = Vec::with_capacity(handovers.len());
        let mut handovers = handovers.into_iter();
        let stop = loop {
            let Some(handover) = handovers.next() else {
                break None;
            };
            if bucket_fence.is_some_and(|fence| !fence.allows()) {
                break Some(HandoverStop::BucketFenced);
            }
            let gap = {
                let partitions = self.plane.partitions();
                let Some(partition) = partitions
                    .get_by_ns(&namespace)
                    .filter(|partition| partition.created_revision() == created_revision)
                else {
                    break Some(HandoverStop::Gone);
                };
                if !partition.leads_linked_log() {
                    break Some(HandoverStop::NotPrimary);
                }
                if !partition.takes_linked_batches() {
                    let rest = std::iter::once(handover).chain(handovers).collect();
                    break Some(HandoverStop::NoRoom(rest));
                }
                match handover.gap {
                    HandoverGap::AfterGap { from } if partition.linked_next_offset() == from => {
                        LinkedGap::Continue
                    }
                    HandoverGap::AfterGap { .. } | HandoverGap::Next => LinkedGap::Refuse,
                }
            };
            let Handover { batch, skips, .. } = handover;
            let end_offset = batch.end_offset();
            let origin_timestamp = batch.header().base_timestamp;
            let bytes = batch.bytes().len() as u64;
            let Ok(request) = linked_request_in(
                namespace,
                created_revision,
                metadata_op,
                batch.into_buffer(),
            ) else {
                break Some(HandoverStop::Malformed);
            };
            let (sender, reply) = consensus::oneshot_channel();
            if let Err(error) = self
                .plane
                .partitions()
                .on_linked_request_with_reply(request, gap, Some(sender))
                .await
            {
                break Some(HandoverStop::Refused(error));
            }
            proposed.push(Proposed {
                end_offset,
                origin_timestamp,
                bytes,
                skips,
                reply,
            });
        };
        HandoverOutcome { proposed, stop }
    }
}
