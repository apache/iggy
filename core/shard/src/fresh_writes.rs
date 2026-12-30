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

//! The upload-first produce path of partitions that place their batches.
//!
//! A send to such a partition does not go to the partition. The shard adds
//! its messages to the fresh object of the open upload window, and keeps the
//! request that will commit where they sit in it. A window takes the sends
//! of every placing partition the shard leads, so the number of uploads
//! follows the windows and not the partitions.
//!
//! A window becomes an object when it reaches [`FRESH_OBJECT_BYTES`], or
//! when the upload interval has passed since the last upload started and an
//! upload slot is free. So a send that finds the shard idle is stored at
//! once, a busy shard starts at most one object per interval plus the ones
//! that fill, and the windows grow with the load. The interval of a window
//! is the shortest of its sends: each send's topic can set its own, the
//! longest time the send waits for its upload to start, and the others take
//! the shard's. A send of a topic with a long interval goes with an earlier
//! upload that a send of another topic starts. Several objects upload at
//! the same time. An upload the store fails for a passing reason is tried
//! again under the same id, which names the same bytes for good.
//!
//! The kept requests reach their partitions only after their object is
//! stored, and each producer is answered when its own request commits.
//! Objects can finish in any order, so the requests of a partition wait in
//! one queue, in the order the sends came. The head of the queue leaves once
//! its object is stored and the partition has room for a request, and no
//! request leaves ahead of the head. When the store refuses an object for
//! good, its sends and the later sends of the same partitions are answered
//! as not accepted, so the producers send them again and no later send of a
//! partition commits ahead of an earlier one. The same answer goes to every
//! waiting send of a partition that stopped being a primary in normal
//! status, and to every send that arrived in an earlier view of a partition
//! that leads again: another primary may have committed later sends of the
//! same producers in between. It goes at once to the waiting sends of a
//! partition that is dropped, as one created in its place takes its
//! namespace.
//!
//! The partition checks a request again when it gets it. A send it then
//! refuses leaves its messages in the object with nothing that names them.
//! Each object claims the offsets its batches are expected to take, from
//! what the partition minted and holds queued when the object is sealed and
//! from the sends that wait here ahead of them, each put through the checks
//! that the partition runs on a send: whether its client gets a slot of
//! retry protection when the partition admits it, after the clients of the
//! sends ahead took theirs, and the producer check when it prepares it. So a
//! send those checks refuse, such as one that skips a batch of its producer,
//! counts in no claim. The seal puts the sends of its own object through the
//! same checks and answers the ones they refuse as the partition would, so
//! no object holds them and shifts the claims of the batches behind them. A
//! batch of an epoch older than one that only a send waiting here carries is
//! answered as not accepted instead of fenced, as the object of that send
//! can still fail. A send known to be a copy goes into no object either: it
//! is answered at once, as its partition answers a copy, or as not known to
//! have committed while the first copy waits here. Nor does a send whose
//! client has an earlier request that is not answered, in the partition or
//! here, which is refused at once, as the partition takes one request of a
//! client at a time. A partition in a drain or with an open cut takes no
//! send here, but a copy of one it holds still gets its answer.
//!
//! An object describes itself: its index names the partition of each batch,
//! and carries the proof rows of the batches that the partitions this shard
//! leads committed since the last object, so a reader of the store alone
//! finds which batches committed and where. The shard builds the index and
//! the requests that commit the batches when it seals the window, as only
//! then is the position of each blob known. The rows an object carried that
//! failed for good go into the next object.
//!
//! A send to a partition whose long-term backlog is past its limit waits a
//! while before the shard takes it, and the later sends to that partition
//! wait behind it, so none is overtaken. It is delayed and not refused for
//! the backlog, since a producer answered as not accepted sends all its
//! messages again. Its bytes count as pending, in the cap of the shard and
//! in the share of its partition, only once the shard takes it, which is
//! when it is checked against both. It is refused with the sends ahead of
//! it when the store gives one of them up.
//!
//! A send to a partition that holds whole batches no stored manifest lists,
//! as after a switch to `geo`, waits the same way until the rewrite and the
//! manifest store publish them, which the shard starts at once. Its bytes
//! count against the cap of the shard while it waits, as that wait has no
//! end the shard sets. It is refused past a bound, or when the held sends
//! would pass the share of their partition or the cap of the shard. One
//! asked again keeps its place ahead of the later sends of its partition.
//! A held send that is refused takes every later send of its partition
//! with it, held here or behind it after a switch, so none commits ahead of
//! the one its producer sends again. The held sends of a partition that
//! stops placing, or that refuses requests, are refused that way at once.

use crate::poll::ConsumerAttachment;
use crate::rewrite_pacing::backlog_delay;
use crate::send_routes::SendRoutes;
use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, RestorableMetadataStm, Sender, ShardFrame};
use bytes::Bytes;
use consensus::{Consensus, PartitionsHandle, build_deny_reply_from_request_header};
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::placement::{self, Placement};
use iggy_binary_protocol::{GenericHeader, PrepareHeader, ReplyHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use iggy_object_store::{
    ErrorClass, FRESH_OBJECT_BATCHES_MAX, FRESH_OBJECT_DATA_BYTES_MAX, FRESH_OBJECT_PROOFS_MAX,
    FreshBatch, FreshObjectHeader, FreshObjectId, FreshPartition, FreshProducer, FreshProofRow,
    SealedFreshObject, TierScope,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{MessageBus, is_auto_commit_client};
use metadata::impls::metadata::StreamsFrontend;
use partitions::{
    FreshObjectUploader, FreshProofs, FreshUploadOutcome, IggyPartition, RebuiltProofs,
};
use server_common::Message;
use server_common::send_messages::{
    ChecksumMode, admitted_batch, admitted_blob, convert_request_message, place_request,
};
use server_common::sharding::IggyNamespace;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Bytes of messages at which a window becomes an object without waiting
/// for the upload interval.
///
/// It is the most data an object of more than one batch holds. A send is
/// never split, so an object is larger only when one send is.
pub const FRESH_OBJECT_BYTES: u64 = FRESH_OBJECT_DATA_BYTES_MAX;

/// The most bytes of messages a shard that was given no other cap holds for
/// sends that have not reached their partitions.
///
/// They are in the open window, in the objects that upload or wait to, and
/// stored for a partition that has no room yet. A send past the cap is
/// answered as not accepted, so a store or a partition that stopped
/// answering costs the shard this much memory and no more.
pub const FRESH_PENDING_BYTES_MAX: u64 = 8 * FRESH_OBJECT_BYTES;

/// The most of the cap that the sends of one partition hold, on a shard
/// that was given no other share.
///
/// A partition that stopped draining its requests fills its own share and
/// leaves the rest of the cap to the other partitions of the shard. A send
/// larger than the share still gets in while nothing of its partition waits.
pub const FRESH_PARTITION_PENDING_BYTES_MAX: u64 = FRESH_PENDING_BYTES_MAX / 4;

/// The upload interval of a shard that was given none.
pub const FRESH_UPLOAD_INTERVAL: Duration = Duration::from_millis(10);

/// The uploads a shard that was given no number runs at once.
pub const FRESH_UPLOADS: usize = 16;

/// The most attempts at storing one object, the first one included.
const FRESH_UPLOAD_ATTEMPTS: u32 = 3;

/// The wait before the second attempt at an object, doubled for each one
/// after it.
const FRESH_UPLOAD_RETRY_DELAY: Duration = Duration::from_millis(50);

/// How long an object may take from the start of its first attempt. An
/// attempt that runs past it is cancelled, and none starts past it. The
/// producers wait through the window, the upload and the commit, so this
/// stays well below the 30 s after which a client gives a request up.
pub const FRESH_UPLOAD_DEADLINE: Duration = Duration::from_secs(10);

/// How long the proof rows of a shard wait for an object that carries
/// data before the shard stores them in an object of their own.
///
/// It is also the shortest time between two such objects, and the wait of
/// a shard that was given no other. A shard whose windows close sooner
/// writes none.
pub const FRESH_CONFIRM_AFTER: Duration = Duration::from_millis(250);

/// How long a partition whose walk left proof rows missing waits before it
/// walks again.
const PROOF_WALK_RETRY: Duration = Duration::from_secs(1);

/// How often a send held behind its partition's unpublished whole batches
/// asks again. The rewrite and the manifest store that lift the hold take a
/// put or two.
const WHOLE_TAIL_HOLD_STEP: Duration = Duration::from_millis(50);

/// The longest a send waits behind its partition's unpublished whole
/// batches before it is refused, for a bucket that does not answer. Below
/// the retry budget of the SDKs, so the producer sends it again.
const WHOLE_TAIL_HOLD_MAX: Duration = Duration::from_secs(10);

/// The submit channel a send arrived with.
type SubmitReply = Sender<Option<Message<GenericHeader>>>;

/// A send whose messages go into a fresh object, and where to answer its
/// producer.
struct StagedSend {
    /// The send as admitted, with its messages, until its object is sealed,
    /// and from then on the request that commits where they sit.
    request: Message<RoutedRequestHeader>,
    reply: SubmitReply,
    attachment: Option<ConsumerAttachment>,
    /// The number of the object that holds the messages.
    object: u64,
    object_id: FreshObjectId,
    /// Bytes of the messages, which count against the cap of the shard and
    /// the share of the partition until the request leaves.
    bytes: u64,
    /// The header of its batch, as admitted.
    batch: BatchHeader,
    /// XXH3 of its messages, as its placement records it.
    blob_checksum: u64,
    tenure: Option<SendTenure>,
}

/// What a producer repeats when it sends a send again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SendIdentity {
    /// The request of a session.
    Request {
        client: u128,
        session: u64,
        request: u64,
    },
    /// The batch of an idempotent producer, which can come again through
    /// another client.
    Batch {
        producer_id: u64,
        epoch: u16,
        base_sequence: u32,
        message_count: u32,
    },
}

impl SendIdentity {
    /// The identities of the send with the header `header` and the batch
    /// `batch`.
    fn all_of(
        header: &RoutedRequestHeader,
        batch: &BatchHeader,
    ) -> impl Iterator<Item = Self> + use<> {
        let request = (!is_auto_commit_client(header.client)).then_some(Self::Request {
            client: header.client,
            session: header.session,
            request: header.request,
        });
        request.into_iter().chain(Self::of_batch(batch))
    }

    /// The identity of `batch`, `None` for a batch of no idempotent producer.
    fn of_batch(batch: &BatchHeader) -> Option<Self> {
        batch.producer.map(|producer| Self::Batch {
            producer_id: producer.producer_id(),
            epoch: producer.epoch(),
            base_sequence: producer.base_sequence(),
            message_count: batch.message_count,
        })
    }
}

/// The sends of each partition that are not answered, by what names them.
type UnansweredSends = BTreeSet<(IggyNamespace, SendIdentity)>;

/// A send held back because the rewrites of its partition fell behind, or
/// because its partition holds whole batches no stored manifest lists.
struct DelayedSend {
    request: Message<RoutedRequestHeader>,
    reply: SubmitReply,
    attachment: Option<ConsumerAttachment>,
    /// The bus's monotonic clock when the shard takes it.
    due_at: u64,
    /// The upload interval of the send, see [`Window::interval_micros`].
    interval_micros: u64,
    /// Until when it may wait behind unpublished whole batches, once it
    /// started to.
    whole_tail_deadline: Option<u64>,
    /// Taken when it is held, see [`IggyShard::hold_fresh_send`].
    tenure: Option<SendTenure>,
}

impl DelayedSend {
    const fn new(
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
        due_at: u64,
        interval_micros: u64,
        whole_tail_deadline: Option<u64>,
    ) -> Self {
        Self {
            request,
            reply,
            attachment,
            due_at,
            interval_micros,
            whole_tail_deadline,
            tenure: None,
        }
    }
}

/// What the task that rebuilds the proof rows of a partition hands back to
/// the pump.
struct FinishedProofWalk {
    namespace: IggyNamespace,
    created_revision: u64,
    walk: u64,
    rebuilt: RebuiltProofs,
}

/// What the task uploading a fresh object hands back to the pump.
pub struct FinishedFreshUpload {
    /// The number of the object.
    pub sequence: u64,
    pub(crate) outcome: FreshUploadOutcome,
}

/// The object that takes the sends that arrive.
struct Window {
    id: FreshObjectId,
    sequence: u64,
    /// Bytes of the messages of its sends.
    bytes: u64,
    sends: u32,
    /// The partitions with a send in the object.
    partitions: BTreeSet<IggyNamespace>,
    /// The bus's monotonic clock when the first send came.
    opened_at: u64,
    /// The shortest upload interval of its sends, in microseconds: the one
    /// that the topic of a send sets, or else the shard's.
    interval_micros: u64,
}

/// An object that takes no more sends and is not stored yet.
struct ClosedObject {
    id: FreshObjectId,
    bytes: Bytes,
    /// The partitions with a send in the object, each with the revision it
    /// was created at, none for one that carries proof rows alone. A topic
    /// created in place of a deleted one takes the namespaces of its
    /// partitions.
    partitions: BTreeMap<IggyNamespace, u64>,
    /// The proof rows it carries, by partition, in the order of their
    /// namespaces and one entry for each.
    proofs: Vec<CarriedProofs>,
    /// When the oldest of those rows began to wait, on the bus's monotonic
    /// clock.
    proofs_since: Option<u64>,
    opened_at: u64,
    /// Attempts started so far. The object holds an upload slot from its
    /// first attempt until it settles.
    attempts: u32,
    /// The bus's monotonic clock when the first attempt started.
    first_started_at: u64,
    /// The scope of the attempt that runs. Dropping it ends the attempt.
    running: Option<TierScope>,
    /// When the next attempt starts, after one that failed.
    retry_at: Option<u64>,
    /// Bytes of the messages of the sends of each partition that were
    /// answered while the object holds them. They count against the cap of
    /// the shard and the share of the partition until the object is taken
    /// out.
    answered_bytes: BTreeMap<IggyNamespace, u64>,
}

/// The proof rows of one partition that an object carries.
struct CarriedProofs {
    namespace: IggyNamespace,
    /// The revision the partition was created at.
    created_revision: u64,
    /// The offset the first of them starts at.
    first: u64,
}

/// Where the sealing of one partition stands, in one view of one of its
/// incarnations.
struct SealCursor {
    created_revision: u64,
    view: u32,
    /// The offset of the first proof row that no object that is stored or
    /// uploading carries.
    next_to_seal: u64,
}

impl SealCursor {
    fn of<B: MessageBus, SB: SuperblockStore>(partition: &IggyPartition<B, SB>) -> Self {
        Self {
            created_revision: partition.created_revision(),
            view: partition.consensus().view(),
            next_to_seal: partition
                .fresh_proofs()
                .map_or(0, FreshProofs::first_unproven),
        }
    }

    const fn is_of<B: MessageBus, SB: SuperblockStore>(
        &self,
        partition: &IggyPartition<B, SB>,
    ) -> bool {
        self.created_revision == partition.created_revision()
            && self.view == partition.consensus().view()
    }
}

/// The tenure of its partition's primary in which a send arrived. A send
/// that waits here never goes to its partition in a later one: while the
/// replica was out of the role, another primary may have committed later
/// sends of the same producer. A view number alone does not name a tenure,
/// since a replica can lead the same view again in a new configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendTenure {
    created_revision: u64,
    configuration_epoch: u64,
    view: u32,
}

impl SendTenure {
    /// The tenure that a send of `partition` arriving now arrives in. `None`
    /// when this replica does not lead the partition in normal status, as
    /// while it campaigns for a view it would lead: another primary may
    /// still commit sends of the view before.
    fn led_by<B: MessageBus, SB: SuperblockStore>(
        partition: &IggyPartition<B, SB>,
    ) -> Option<Self> {
        let consensus = partition.consensus();
        (consensus.is_primary() && consensus.is_normal()).then(|| Self::of(partition))
    }

    fn of<B: MessageBus, SB: SuperblockStore>(partition: &IggyPartition<B, SB>) -> Self {
        let consensus = partition.consensus();
        Self {
            created_revision: partition.created_revision(),
            configuration_epoch: consensus.configuration_epoch(),
            view: consensus.view(),
        }
    }
}

/// What an object being sealed holds of one partition, besides the blobs.
struct SealedPartition {
    namespace: IggyNamespace,
    created_revision: u64,
    view: u32,
    claimed_first_offset: u64,
    proven_below: u64,
    proofs: Vec<FreshProofRow>,
}

/// What a shard keeps for the upload-first produce path.
pub struct FreshWrites {
    uploader: RefCell<Option<Rc<dyn FreshObjectUploader>>>,
    window: RefCell<Option<Window>>,
    /// The objects that wait for an upload slot, upload, or wait to be
    /// tried again, by their number.
    closed: RefCell<BTreeMap<u64, ClosedObject>>,
    /// The sends of each partition that have not reached it, in the order
    /// they came.
    staged: RefCell<BTreeMap<IggyNamespace, VecDeque<StagedSend>>>,
    /// The partitions whose first waiting send has its object stored and
    /// found no room in the partition.
    awaiting_room: RefCell<BTreeSet<IggyNamespace>>,
    /// The sends of each partition held back for its rewrite backlog or
    /// for its unpublished whole batches, in the order they came.
    delayed: RefCell<BTreeMap<IggyNamespace, VecDeque<DelayedSend>>>,
    /// Bytes of the requests of the [`Self::delayed`] sends that wait for
    /// unpublished whole batches, the only delayed ones that count against
    /// the cap of the shard.
    whole_tail_bytes: Cell<u64>,
    /// The longest a send waits behind unpublished whole batches, see
    /// [`WHOLE_TAIL_HOLD_MAX`].
    whole_tail_hold_max_micros: Cell<u64>,
    /// Bytes of the messages of every waiting send.
    pending_bytes: Cell<u64>,
    /// [`Self::pending_bytes`] of each partition that has a waiting send.
    partition_pending_bytes: RefCell<BTreeMap<IggyNamespace, u64>>,
    /// The cap of [`Self::pending_bytes`].
    pending_bytes_max: Cell<u64>,
    /// The share of the cap that the waiting sends of one partition hold.
    partition_pending_bytes_max: Cell<u64>,
    staged_sends: Cell<usize>,
    /// Objects that hold an upload slot.
    uploads_in_flight: Cell<usize>,
    uploads_max: Cell<usize>,
    interval_micros: Cell<u64>,
    /// The bus's monotonic clock when the last object started to upload.
    last_upload_started_at: Cell<Option<u64>>,
    /// The next object's number.
    sequence: Cell<u64>,
    /// When this shard started, which keeps its ids apart from those of its
    /// earlier life.
    started_at: u64,
    /// Results of uploads whose frame the inbox refused, for the next tick.
    undelivered: Rc<RefCell<Vec<FinishedFreshUpload>>>,
    /// The objects that hold the messages of a send that is not answered,
    /// each with how many such sends: from the moment a send joins the open
    /// window until it is refused or its request commits. A send in between
    /// may be in no journal yet, so nothing else says that its object is
    /// needed.
    awaited: Rc<RefCell<BTreeMap<u128, usize>>>,
    /// The sends counted in [`Self::awaited`]. No two of them are copies of
    /// one another or requests of one client, see
    /// [`IggyShard::answer_copied_send`].
    unanswered: Rc<RefCell<UnansweredSends>>,
    /// Of each partition this shard sealed for, where that stands.
    cursors: RefCell<BTreeMap<IggyNamespace, SealCursor>>,
    /// The partitions whose proof rows wait for an object, each with when
    /// the shard learned of them, on the bus's monotonic clock.
    proofs_waiting: RefCell<BTreeMap<IggyNamespace, u64>>,
    /// `StoreIdentity::cluster_uid` of the store the objects go to.
    cluster_uid: Cell<u128>,
    /// The bus's monotonic clock when the last object of proof rows alone
    /// was sealed.
    last_confirmation_at: Cell<Option<u64>>,
    confirm_after_micros: Cell<u64>,
    /// The partitions whose missing proof rows a walk should rebuild, as the
    /// tick found them.
    proof_walks_wanted: RefCell<BTreeSet<IggyNamespace>>,
    /// The walks that ended, for the next tick.
    proof_walks: Rc<RefCell<Vec<FinishedProofWalk>>>,
    /// When a partition whose walk left rows missing may walk again, on the
    /// bus's monotonic clock.
    proof_walk_retry_at: RefCell<BTreeMap<IggyNamespace, u64>>,
    /// The sends that wait for the way of their partition to clear after a
    /// switch of its mode, and the sends that went the other way.
    pub(crate) routes: SendRoutes,
}

impl FreshWrites {
    /// The state of a shard that started at `started_at`, in bus
    /// microseconds since the Unix epoch.
    pub(crate) fn new(started_at: u64) -> Self {
        Self {
            uploader: RefCell::new(None),
            window: RefCell::new(None),
            closed: RefCell::default(),
            staged: RefCell::default(),
            awaiting_room: RefCell::default(),
            delayed: RefCell::default(),
            whole_tail_bytes: Cell::new(0),
            whole_tail_hold_max_micros: Cell::new(micros(WHOLE_TAIL_HOLD_MAX)),
            pending_bytes: Cell::new(0),
            partition_pending_bytes: RefCell::default(),
            pending_bytes_max: Cell::new(FRESH_PENDING_BYTES_MAX),
            partition_pending_bytes_max: Cell::new(FRESH_PARTITION_PENDING_BYTES_MAX),
            staged_sends: Cell::new(0),
            uploads_in_flight: Cell::new(0),
            uploads_max: Cell::new(FRESH_UPLOADS),
            interval_micros: Cell::new(micros(FRESH_UPLOAD_INTERVAL)),
            last_upload_started_at: Cell::new(None),
            sequence: Cell::new(0),
            started_at,
            undelivered: Rc::default(),
            awaited: Rc::default(),
            unanswered: Rc::default(),
            cursors: RefCell::default(),
            proofs_waiting: RefCell::default(),
            cluster_uid: Cell::new(0),
            last_confirmation_at: Cell::new(None),
            confirm_after_micros: Cell::new(micros(FRESH_CONFIRM_AFTER)),
            proof_walks_wanted: RefCell::default(),
            proof_walks: Rc::default(),
            proof_walk_retry_at: RefCell::default(),
            routes: SendRoutes::default(),
        }
    }
}

impl FreshWrites {
    /// The fresh objects of this shard that the sweep must keep whatever
    /// the partitions name: the open window, every object that is not
    /// stored yet, and every object with a send that is not answered,
    /// whether the send waits for its partition or for its commit.
    pub(crate) fn awaited_objects(&self) -> BTreeSet<u128> {
        let mut objects: BTreeSet<u128> = self.awaited.borrow().keys().copied().collect();
        objects.extend(self.window.borrow().as_ref().map(|window| window.id.get()));
        objects.extend(self.closed.borrow().values().map(|object| object.id.get()));
        objects
    }

    /// The objects that hold the messages of a send that is not answered,
    /// as the shard keeps them from here on: none while no send waits.
    pub(crate) fn unanswered_sends(&self) -> Rc<RefCell<BTreeMap<u128, usize>>> {
        Rc::clone(&self.awaited)
    }

    /// Keep `send` at the end of the queue of `namespace`, its bytes in the
    /// share of its partition, its object among the awaited ones, and itself
    /// among the unanswered sends.
    fn stage_send(&self, namespace: IggyNamespace, send: StagedSend) {
        self.unanswered.borrow_mut().extend(
            SendIdentity::all_of(send.request.header(), &send.batch)
                .map(|identity| (namespace, identity)),
        );
        *self
            .awaited
            .borrow_mut()
            .entry(send.object_id.get())
            .or_default() += 1;
        self.pending_bytes
            .set(self.pending_bytes.get() + send.bytes);
        self.hold_in_share(namespace, send.bytes);
        self.staged_sends.set(self.staged_sends.get() + 1);
        self.staged
            .borrow_mut()
            .entry(namespace)
            .or_default()
            .push_back(send);
    }

    /// The error that the partition refuses a send of `namespace` with, of
    /// the header `header` and the batch `batch`, once the unanswered sends
    /// reach it: it takes one request of a client at a time, as
    /// `refuse_duplicate_request` of the partition does, and answers a copy
    /// of an unanswered send as not known to have committed. `None` for a
    /// send that none of them stands in the way of.
    fn refusal_behind_unanswered(
        &self,
        namespace: IggyNamespace,
        header: &RoutedRequestHeader,
        batch: &BatchHeader,
    ) -> Option<IggyError> {
        let unanswered = self.unanswered.borrow();
        if !is_auto_commit_client(header.client) {
            let request_of_client = |session, request| {
                let client = header.client;
                (
                    namespace,
                    SendIdentity::Request {
                        client,
                        session,
                        request,
                    },
                )
            };
            let earlier = unanswered
                .range(request_of_client(0, 0)..=request_of_client(u64::MAX, u64::MAX))
                .next();
            if let Some(&(
                _,
                SendIdentity::Request {
                    session, request, ..
                },
            )) = earlier
            {
                return Some(if request != header.request {
                    IggyError::TransientNotAccepted
                } else if session != header.session {
                    IggyError::InvalidCommand
                } else {
                    IggyError::TransientNotCommitted
                });
            }
        }
        SendIdentity::of_batch(batch)
            .is_some_and(|identity| unanswered.contains(&(namespace, identity)))
            .then_some(IggyError::TransientNotCommitted)
    }

    /// Whether the sends of `namespace` that wait here arrived in `tenure`.
    /// They arrived in the tenures of the partition in order, so the head
    /// tells for all.
    fn staged_in(&self, namespace: IggyNamespace, tenure: SendTenure) -> bool {
        self.staged
            .borrow()
            .get(&namespace)
            .and_then(VecDeque::front)
            .is_none_or(|send| send.tenure == Some(tenure))
    }

    /// Whether the object `sequence` still takes sends or is not stored.
    fn is_unsettled(&self, sequence: u64) -> bool {
        self.closed.borrow().contains_key(&sequence)
            || self
                .window
                .borrow()
                .as_ref()
                .is_some_and(|window| window.sequence == sequence)
    }

    /// Whether the open window can become an object at `now`: its upload
    /// interval passed since the last upload started. False without one.
    fn window_due(&self, now: u64) -> bool {
        let Some(interval) = self
            .window
            .borrow()
            .as_ref()
            .map(|window| window.interval_micros)
        else {
            return false;
        };
        self.last_upload_started_at
            .get()
            .is_none_or(|started_at| now.saturating_sub(started_at) >= interval)
    }

    const fn has_free_upload(&self) -> bool {
        self.uploads_in_flight.get() < self.uploads_max.get()
    }

    /// Bytes of the messages of the waiting sends of `namespace`.
    fn partition_pending(&self, namespace: IggyNamespace) -> u64 {
        self.partition_pending_bytes
            .borrow()
            .get(&namespace)
            .copied()
            .unwrap_or(0)
    }

    /// Count `bytes` of a waiting send of `namespace` in the share of its
    /// partition.
    fn hold_in_share(&self, namespace: IggyNamespace, bytes: u64) {
        *self
            .partition_pending_bytes
            .borrow_mut()
            .entry(namespace)
            .or_default() += bytes;
    }

    /// Take `bytes` of a send of `namespace` out of the cap of the shard and
    /// the share of its partition.
    fn release_bytes(&self, namespace: IggyNamespace, bytes: u64) {
        self.pending_bytes
            .set(self.pending_bytes.get().saturating_sub(bytes));
        self.release_from_share(namespace, bytes);
    }

    /// Take `bytes` of a send of `namespace` that left out of the share of
    /// its partition.
    fn release_from_share(&self, namespace: IggyNamespace, bytes: u64) {
        let mut partitions = self.partition_pending_bytes.borrow_mut();
        if let Some(held) = partitions.get_mut(&namespace) {
            *held = held.saturating_sub(bytes);
            if *held == 0 {
                let _: Option<u64> = partitions.remove(&namespace);
            }
        }
    }

    /// The lowest offset of a proof row of `cursor`'s incarnation of
    /// `namespace` that no stored object carries: the rows of an object
    /// still uploading count as not stored.
    fn unstored_from(&self, namespace: IggyNamespace, cursor: &SealCursor) -> u64 {
        self.closed
            .borrow()
            .values()
            .filter_map(|object| {
                let carried = object
                    .proofs
                    .binary_search_by_key(&namespace, |carried| carried.namespace)
                    .ok()?;
                object.proofs.get(carried)
            })
            .filter(|carried| carried.created_revision == cursor.created_revision)
            .map(|carried| carried.first)
            .fold(cursor.next_to_seal, u64::min)
    }

    /// The proof rows of `namespace` from `first` on, which waited since
    /// `since`, are in no object that may still be stored, so the next one
    /// carries them.
    fn reseal_proofs(&self, namespace: IggyNamespace, first: u64, since: u64) {
        if let Some(cursor) = self.cursors.borrow_mut().get_mut(&namespace) {
            cursor.next_to_seal = cursor.next_to_seal.min(first);
        }
        let _: &mut u64 = self
            .proofs_waiting
            .borrow_mut()
            .entry(namespace)
            .and_modify(|waiting| *waiting = (*waiting).min(since))
            .or_insert(since);
    }

    /// When the proof rows that wait are due in an object of their own, if
    /// no window is sealed first, on the bus's monotonic clock.
    fn confirmation_due(&self) -> Option<u64> {
        let confirm_after = self.confirm_after_micros.get();
        let oldest = self.proofs_waiting.borrow().values().copied().min()?;
        let _: &Rc<dyn FreshObjectUploader> = self.uploader.borrow().as_ref()?;
        let due = oldest.saturating_add(confirm_after);
        Some(
            self.last_confirmation_at
                .get()
                .map_or(due, |last| due.max(last.saturating_add(confirm_after))),
        )
    }

    /// The oldest proof row this shard has not stored yet began to wait at,
    /// on the bus's monotonic clock.
    fn oldest_unstored_proof(&self) -> Option<u64> {
        let closed = self.closed.borrow();
        let sealed = closed.values().filter_map(|object| object.proofs_since);
        self.proofs_waiting
            .borrow()
            .values()
            .copied()
            .chain(sealed)
            .min()
    }

    /// When the pump must look at the uploads again without an event: the
    /// open window comes due, an object is tried again, an attempt runs out
    /// of time, a delayed send is due, proof rows waited long enough, or a
    /// send that waits for its partition's backlog may leave. On the bus's
    /// monotonic clock.
    fn next_deadline(&self) -> Option<u64> {
        let window_due = self
            .window
            .borrow()
            .as_ref()
            .filter(|_| self.has_free_upload())
            .zip(self.last_upload_started_at.get())
            .map(|(window, started_at)| started_at.saturating_add(window.interval_micros));
        let closed = self.closed.borrow();
        let objects = closed.values().filter_map(|object| {
            object.retry_at.or_else(|| {
                object.running.is_some().then(|| {
                    object
                        .first_started_at
                        .saturating_add(micros(FRESH_UPLOAD_DEADLINE))
                })
            })
        });
        let delayed = self.delayed.borrow();
        let delayed = delayed
            .values()
            .filter_map(|sends| sends.front().map(|send| send.due_at));
        objects
            .chain(window_due)
            .chain(delayed)
            .chain(self.confirmation_due())
            .chain(self.routes.next_due())
            .min()
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Note the proof rows `partition` has for this shard to seal, if any
    /// wait since it was last asked, and whether it lacks rows that a walk
    /// should rebuild.
    pub(crate) fn note_fresh_proofs(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        let fresh = &self.fresh_writes;
        let now = self.bus.monotonic_micros();
        if partition.take_proofs_wanted() {
            let _: &mut u64 = fresh
                .proofs_waiting
                .borrow_mut()
                .entry(namespace)
                .or_insert(now);
        }
        let retry_at = fresh.proof_walk_retry_at.borrow().get(&namespace).copied();
        if retry_at.is_none_or(|retry_at| retry_at <= now) && partition.needs_proof_walk() {
            let _: bool = fresh.proof_walks_wanted.borrow_mut().insert(namespace);
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Give this shard the uploader of its fresh objects, or take it away
    /// with `None`. An upload already in flight ends on the uploader that
    /// started it.
    pub fn set_fresh_uploader(&self, uploader: Option<Rc<dyn FreshObjectUploader>>) {
        *self.fresh_writes.uploader.borrow_mut() = uploader;
    }

    /// The uploader of this shard's fresh objects. `None` on a shard that
    /// was given none.
    #[must_use]
    pub fn fresh_uploader(&self) -> Option<Rc<dyn FreshObjectUploader>> {
        self.fresh_writes.uploader.borrow().clone()
    }

    /// Set the `cluster_uid` of the store that this shard's fresh objects go
    /// to, which each of them names as its writer's.
    pub fn set_fresh_cluster_uid(&self, cluster_uid: u128) {
        self.fresh_writes.cluster_uid.set(cluster_uid);
    }

    /// See [`Self::set_fresh_cluster_uid`]. Zero until it is set.
    #[must_use]
    pub const fn fresh_cluster_uid(&self) -> u128 {
        self.fresh_writes.cluster_uid.get()
    }

    /// Set how long proof rows wait for a window to carry them before they
    /// go out in an object of their own, and the shortest time between two
    /// such objects.
    pub fn set_fresh_confirm_after(&self, wait: Duration) {
        self.fresh_writes.confirm_after_micros.set(micros(wait));
    }

    /// Set the shortest time between the starts of two uploads that no full
    /// object forces, for the sends of a topic that sets none, and how many
    /// uploads run at once. Fewer than one upload counts as one.
    pub fn set_fresh_upload_pace(&self, interval: Duration, uploads: usize) {
        self.fresh_writes.interval_micros.set(micros(interval));
        self.fresh_writes.uploads_max.set(uploads.max(1));
    }

    /// Set the most bytes of messages this shard holds for sends that have
    /// not reached their partitions, and the most of them that the sends of
    /// one partition hold.
    pub fn set_fresh_pending_bytes(&self, shard_bytes: u64, partition_bytes: u64) {
        self.fresh_writes.pending_bytes_max.set(shard_bytes);
        self.fresh_writes
            .partition_pending_bytes_max
            .set(partition_bytes);
    }

    /// Set the longest a send waits behind unpublished whole batches.
    #[cfg(test)]
    pub(crate) fn set_whole_tail_hold_max(&self, max: Duration) {
        self.fresh_writes
            .whole_tail_hold_max_micros
            .set(micros(max));
    }

    /// [`Self::offer_fresh_send_attached`] with the `fresh_upload_interval` of
    /// the send's topic. Whether it refused the send, as
    /// [`Self::offer_fresh_send_attached`] says.
    pub(crate) fn offer_routed_fresh_send(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        let upload_interval = self
            .geo_durations(IggyNamespace::from_raw(request.header().group))
            .fresh_upload_interval
            .map(|interval| interval.get_duration());
        self.offer_fresh_send_attached(request, reply, attachment, upload_interval)
    }

    /// The share of the shard's pending bytes that the waiting sends of one
    /// partition hold, and the cap of the shard's.
    pub(crate) const fn fresh_pending_bytes_max(&self) -> (u64, u64) {
        let fresh = &self.fresh_writes;
        (
            fresh.partition_pending_bytes_max.get(),
            fresh.pending_bytes_max.get(),
        )
    }

    /// Bytes of every send that waits on this shard for the store or for
    /// its partition: held after a switch, for a backlog on the way to the
    /// partition, or for unpublished whole batches included.
    pub(crate) const fn fresh_pending_bytes_total(&self) -> u64 {
        let fresh = &self.fresh_writes;
        fresh
            .pending_bytes
            .get()
            .saturating_add(fresh.routes.held_bytes())
            .saturating_add(fresh.whole_tail_bytes.get())
    }

    /// Whether a send of `namespace` waits on this shard: staged for an
    /// object, or held back for its partition's rewrite backlog.
    pub(crate) fn holds_fresh_sends_of(&self, namespace: IggyNamespace) -> bool {
        let fresh = &self.fresh_writes;
        fresh
            .staged
            .borrow()
            .get(&namespace)
            .is_some_and(|sends| !sends.is_empty())
            || fresh
                .delayed
                .borrow()
                .get(&namespace)
                .is_some_and(|sends| !sends.is_empty())
    }

    /// The tenure that a send of `namespace` arriving now arrives in, see
    /// [`SendTenure::led_by`].
    pub(crate) fn send_tenure(&self, namespace: IggyNamespace) -> Option<SendTenure> {
        self.plane
            .partitions()
            .get_by_ns(&namespace)
            .and_then(SendTenure::led_by)
    }

    /// Whether a send of `namespace` that arrived in `tenure` may still go
    /// to its partition: it arrived in a tenure, and that one goes on.
    pub(crate) fn in_send_tenure(
        &self,
        namespace: IggyNamespace,
        tenure: Option<SendTenure>,
    ) -> bool {
        tenure.is_some() && tenure == self.send_tenure(namespace)
    }

    /// Answer as not accepted the sends of `namespace` that wait on this
    /// shard, wherever they wait, when they arrived in another tenure than
    /// the one that goes on now. Asked before a send joins them: it would be
    /// refused with them, and with none left of an earlier tenure, the first
    /// send of each queue tells for all of it.
    pub(crate) fn end_sends_of_other_tenures(&self, namespace: IggyNamespace) {
        let fresh = &self.fresh_writes;
        let ended = |tenure| !self.in_send_tenure(namespace, tenure);
        let stale = fresh
            .staged
            .borrow()
            .get(&namespace)
            .and_then(VecDeque::front)
            .is_some_and(|send| ended(send.tenure))
            || fresh
                .delayed
                .borrow()
                .get(&namespace)
                .and_then(VecDeque::front)
                .is_some_and(|send| ended(send.tenure))
            || fresh.routes.holds_from(namespace, ended);
        if !stale {
            return;
        }
        self.deny_staged_fresh_sends(namespace);
        self.deny_delayed_fresh_sends(namespace);
        self.deny_held_sends(namespace);
    }

    /// Test shorthand for [`Self::offer_fresh_send_attached`] with no
    /// [`ConsumerAttachment`].
    #[cfg(test)]
    pub(crate) fn offer_fresh_send(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        upload_interval: Option<Duration>,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        self.offer_fresh_send_attached(request, reply, None, upload_interval)
    }

    /// Add the messages of `request` to the open window, and keep the
    /// request that commits where they sit. Answers the producer here when
    /// the send cannot be taken, and holds the send back a while when the
    /// rewrites of its partition fell behind.
    ///
    /// `upload_interval` is the `fresh_upload_interval` of the send's topic,
    /// `None` for one that sets none.
    ///
    /// Whether it refused the send. The caller then refuses the sends of the
    /// partition it keeps behind this one, which would otherwise commit
    /// ahead of the send its producer sends again.
    fn offer_fresh_send_attached(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
        upload_interval: Option<Duration>,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        let interval_micros =
            upload_interval.map_or_else(|| self.fresh_writes.interval_micros.get(), micros);
        let refused =
            self.admit_fresh_send(request, reply, attachment, true, interval_micros, None);
        self.drive_fresh_uploads();
        refused
    }

    /// [`Self::offer_fresh_send_attached`] without starting an upload.
    /// `may_delay` is false for a send that was held back once already.
    /// `whole_tail_deadline` is when a send that already waited behind
    /// unpublished whole batches stops waiting. Whether it refused the send.
    fn admit_fresh_send(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
        may_delay: bool,
        interval_micros: u64,
        whole_tail_deadline: Option<u64>,
    ) -> bool {
        let header = *request.header();
        let deny = |error: &IggyError| {
            self.metrics.record_fresh_send_denied();
            let _: bool = Self::answer_partition_submit_deny(&header, Some(reply.clone()), error);
            true
        };
        let fresh = &self.fresh_writes;
        if fresh.uploader.borrow().is_none() {
            // The node does not pass the store identity check, which it may
            // pass again.
            return deny(&IggyError::TransientNotAccepted);
        }
        let namespace = IggyNamespace::from_raw(header.group);
        // Asked before any work on the messages: the partition would refuse
        // the request after the upload, and the producer would have waited
        // for an object that nothing names. A send that names an earlier
        // incarnation would also leave a batch that an origin recovery adopts
        // into the one that took its place.
        let partition = self.plane.partitions().get_by_ns(&namespace);
        if let Some(error) = partition.and_then(|partition| partition.history_refusal(&header)) {
            return deny(&error);
        }
        if !partition.is_some_and(IggyPartition::takes_placed_sends) {
            if let Some((due_at, deadline)) =
                self.whole_tail_hold(namespace, u64::from(header.size), whole_tail_deadline)
            {
                // Counted once, when it is first held, not on each ask.
                if may_delay {
                    self.metrics.record_long_term_delayed_send();
                }
                self.hold_fresh_send(
                    namespace,
                    DelayedSend::new(
                        request,
                        reply,
                        attachment,
                        due_at,
                        interval_micros,
                        Some(deadline),
                    ),
                );
                return false;
            }
            return self.answer_untaken_send(namespace, request, &reply);
        }
        // Held before the share of its partition and the cap of the shard are
        // checked, so its messages count in neither while it waits. Never
        // refused: a producer answered as not accepted sends all of them
        // again.
        if may_delay && let Some(due_at) = self.fresh_send_due_at(namespace) {
            self.metrics.record_long_term_delayed_send();
            self.hold_fresh_send(
                namespace,
                DelayedSend::new(request, reply, attachment, due_at, interval_micros, None),
            );
            return false;
        }
        // By the size the request declares, which bounds its messages, so a
        // shard that is full does not read the messages it turns away.
        if self.fresh_send_over_pending_bytes(namespace, u64::from(header.size)) {
            return deny(&IggyError::TransientNotAccepted);
        }
        // Checked here as the seal places it, so that no send in a window
        // keeps it from being sealed.
        let (batch, admitted) = match admitted_send(namespace, request) {
            Ok(admission) => admission,
            Err(error) => return deny(&error),
        };
        if let Some(refused) = self.answer_copied_send(namespace, &admitted, &batch, &reply) {
            return refused;
        }
        let (blob_checksum, bytes) = match admitted_blob(&admitted) {
            Ok(blob) => (placement::blob_checksum(blob), blob.len() as u64),
            Err(error) => return deny(&error),
        };
        // A send is never split, and one that does not fit starts the next
        // object.
        if fresh.window.borrow().as_ref().is_some_and(|window| {
            window.bytes + bytes > FRESH_OBJECT_BYTES || window.sends >= FRESH_OBJECT_BATCHES_MAX
        }) {
            let _: Option<u64> = self.close_fresh_window();
        }
        let mut slot = fresh.window.borrow_mut();
        if slot.is_none() {
            let Some(window) = self.open_fresh_window(interval_micros) else {
                return deny(&IggyError::TransientNotAccepted);
            };
            *slot = Some(window);
        }
        let Some(window) = slot.as_mut() else {
            return false;
        };
        window.interval_micros = window.interval_micros.min(interval_micros);
        window.bytes += bytes;
        window.sends += 1;
        let _: bool = window.partitions.insert(namespace);
        let full = window.bytes >= FRESH_OBJECT_BYTES || window.sends >= FRESH_OBJECT_BATCHES_MAX;
        fresh.stage_send(
            namespace,
            StagedSend {
                request: admitted,
                reply,
                attachment,
                object: window.sequence,
                object_id: window.id,
                bytes,
                batch,
                blob_checksum,
                tenure: self.send_tenure(namespace),
            },
        );
        drop(slot);
        if full {
            let _: Option<u64> = self.close_fresh_window();
        }
        false
    }

    /// Answer `request`, a send of `namespace` whose partition takes no send
    /// of this path now, and return whether it refused it. A partition that
    /// drains for a handover or holds an open cut answers a copy from its
    /// receipt before it refuses the request, so the producer of a send whose
    /// reply was lost learns that it committed. Any other send is refused as
    /// not accepted.
    fn answer_untaken_send(
        &self,
        namespace: IggyNamespace,
        request: Message<RoutedRequestHeader>,
        reply: &SubmitReply,
    ) -> bool {
        let header = *request.header();
        let answers_copies = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(IggyPartition::answers_copies_while_coordinating);
        let error = if answers_copies {
            match admitted_send(namespace, request) {
                Ok((batch, admitted)) => {
                    if let Some(refused) =
                        self.answer_copied_send(namespace, &admitted, &batch, reply)
                    {
                        return refused;
                    }
                    IggyError::TransientNotAccepted
                }
                Err(error) => error,
            }
        } else {
            IggyError::TransientNotAccepted
        };
        self.metrics.record_fresh_send_denied();
        let _: bool = Self::answer_partition_submit_deny(&header, Some(reply.clone()), &error);
        true
    }

    /// Answer `admitted`, the send of `batch` to `namespace` in its admitted
    /// form, when it is a copy of an earlier one: as the partition that
    /// holds that one answers it, or as not known to have committed while it
    /// waits here or its answer is on the way. Also refuse it, as the
    /// partition does, while an earlier request of its client is not
    /// answered, there or here.
    ///
    /// `None` when it did not answer the send, otherwise whether it answered
    /// it as not accepted. Its producer then sends it again, so the caller
    /// refuses the later sends of the partition it keeps, as for any other
    /// refusal.
    ///
    /// Neither takes an offset. In an object, each would shift the offsets
    /// that every later batch sealed before its refusal claims.
    fn answer_copied_send(
        &self,
        namespace: IggyNamespace,
        admitted: &Message<RoutedRequestHeader>,
        batch: &BatchHeader,
        reply: &SubmitReply,
    ) -> Option<bool> {
        let header = admitted.header();
        let answer = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .and_then(|partition| partition.answer_to_copy(admitted, batch))
            .or_else(|| {
                self.fresh_writes
                    .refusal_behind_unanswered(namespace, header, batch)
                    .map(|error| build_deny_reply_from_request_header(header, error.as_code()))
            })?;
        let not_accepted = answer.header().status == IggyError::TransientNotAccepted.as_code();
        if not_accepted {
            self.metrics.record_fresh_send_denied();
        }
        // A producer that stopped waiting has no use for the answer.
        let _: Option<()> = reply.try_send(Some(answer.into_generic())).ok();
        Some(not_accepted)
    }

    /// A window numbered next, for a first send whose upload interval is
    /// `interval_micros`. `None` when no id names it.
    fn open_fresh_window(&self, interval_micros: u64) -> Option<Window> {
        let fresh = &self.fresh_writes;
        let sequence = fresh.sequence.get();
        let id = FreshObjectId::new(
            self.partition_consensus.self_replica_id,
            self.id,
            fresh.started_at,
            sequence,
        )?;
        fresh.sequence.set(sequence + 1);
        Some(Window {
            id,
            sequence,
            bytes: 0,
            sends: 0,
            partitions: BTreeSet::new(),
            opened_at: self.bus.monotonic_micros(),
            interval_micros,
        })
    }

    /// Seal the open window into an object that waits for an upload slot.
    /// Returns its number, `None` without a window or when none of its sends
    /// is left to seal.
    fn close_fresh_window(&self) -> Option<u64> {
        let window = self.fresh_writes.window.borrow_mut().take()?;
        self.seal_fresh_object(
            window.sequence,
            window.id,
            &window.partitions,
            window.opened_at,
        )
        .then_some(window.sequence)
    }

    /// Seal the object `sequence`: the sends of `sending` that it took, and
    /// the proof rows that wait of the partitions this shard proves, up to
    /// what an object holds. Then build the request of each send at the
    /// position of its blob, and leave the object to wait for an upload
    /// slot. Returns whether there was anything to seal.
    fn seal_fresh_object(
        &self,
        sequence: u64,
        id: FreshObjectId,
        sending: &BTreeSet<IggyNamespace>,
        opened_at: u64,
    ) -> bool {
        let fresh = &self.fresh_writes;
        let now = self.bus.monotonic_micros();
        let candidates: BTreeSet<IggyNamespace> = sending
            .iter()
            .copied()
            .chain(fresh.proofs_waiting.borrow().keys().copied())
            .collect();
        let mut sealed = Vec::with_capacity(candidates.len());
        let mut proofs_since = None;
        let mut proofs_room = FRESH_OBJECT_PROOFS_MAX as usize;
        for namespace in candidates {
            let waited = fresh.proofs_waiting.borrow_mut().remove(&namespace);
            let since = waited.unwrap_or(now);
            let (partition, more_proofs) =
                self.seal_partition(sequence, namespace, sending, proofs_room);
            if more_proofs {
                let _: Option<u64> = fresh.proofs_waiting.borrow_mut().insert(namespace, since);
            }
            match partition {
                Some(partition) => {
                    if !partition.proofs.is_empty() {
                        proofs_room -= partition.proofs.len();
                        proofs_since =
                            Some(proofs_since.map_or(since, |earlier: u64| earlier.min(since)));
                    }
                    sealed.push(partition);
                }
                None if sending.contains(&namespace) => self.deny_sends_of(namespace, sequence),
                None => {}
            }
        }
        if sealed.is_empty() {
            return false;
        }
        let header = FreshObjectHeader {
            object_id: id,
            cluster_uid: fresh.cluster_uid.get(),
            sealed_at: self.bus.realtime_micros(),
        };
        let Some(bytes) = self.seal_and_place(sequence, header, &sealed) else {
            for partition in &sealed {
                if let Some(first) = partition.proofs.first() {
                    fresh.reseal_proofs(
                        partition.namespace,
                        first.base_offset,
                        proofs_since.unwrap_or(now),
                    );
                }
                self.deny_sends_of(partition.namespace, sequence);
            }
            return false;
        };
        // In the namespace order of `candidates`, which `unstored_from`
        // searches by.
        let proofs = sealed
            .iter()
            .filter_map(|partition| {
                partition.proofs.first().map(|first| CarriedProofs {
                    namespace: partition.namespace,
                    created_revision: partition.created_revision,
                    first: first.base_offset,
                })
            })
            .collect();
        let partitions = sealed
            .iter()
            .filter(|partition| sending.contains(&partition.namespace))
            .map(|partition| (partition.namespace, partition.created_revision))
            .collect();
        let _: Option<ClosedObject> = fresh.closed.borrow_mut().insert(
            sequence,
            ClosedObject {
                id,
                bytes,
                partitions,
                proofs,
                proofs_since,
                opened_at,
                attempts: 0,
                first_started_at: 0,
                running: None,
                retry_at: None,
                answered_bytes: BTreeMap::new(),
            },
        );
        true
    }

    /// What the object `sequence` holds of `namespace`: its sends, if it is
    /// in `sending`, and up to `proofs_room` of its proof rows from where
    /// the last object left them, if this replica proves its batches.
    /// Advances where its sealing stands as if the object were stored.
    /// `None` for a partition that is gone or that the object holds nothing
    /// of, with whether rows are left for the next object.
    fn seal_partition(
        &self,
        sequence: u64,
        namespace: IggyNamespace,
        sending: &BTreeSet<IggyNamespace>,
        proofs_room: usize,
    ) -> (Option<SealedPartition>, bool) {
        let fresh = &self.fresh_writes;
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_by_ns(&namespace) else {
            return (None, false);
        };
        // A send staged while the partition still took placed sends must not
        // be sealed once it stopped (it opened a cut or began a handover
        // drain): the object would claim its offsets under a view the cut
        // moved past. Neither must one that arrived in an earlier tenure,
        // which never goes to the partition: sealed under the view or the
        // incarnation of the tenure that goes on now, its batch would claim
        // offsets there for an origin recovery to adopt. Its producer is
        // answered as not accepted and sends again where the partition is
        // now, while proofs of the batches it already committed still go out.
        let takes_placed_sends =
            partition.takes_placed_sends() && fresh.staged_in(namespace, SendTenure::of(partition));
        if sending.contains(&namespace) && !takes_placed_sends {
            self.deny_sends_of(namespace, sequence);
        }
        let mut cursors = fresh.cursors.borrow_mut();
        let cursor = cursors
            .entry(namespace)
            .or_insert_with(|| SealCursor::of(partition));
        if !cursor.is_of(partition) {
            *cursor = SealCursor::of(partition);
        }
        let unstored_from = fresh.unstored_from(namespace, cursor);
        let proof_rows: Vec<FreshProofRow> = partition
            .fresh_proofs()
            .filter(|_| partition.proves_placed_batches())
            .map_or_else(Vec::new, |proofs| {
                proofs
                    .run_from(cursor.next_to_seal)
                    .take(proofs_room)
                    .copied()
                    .collect()
            });
        let first_offset = if sending.contains(&namespace) && takes_placed_sends {
            self.forecast_staged(partition, namespace, sequence)
        } else {
            None
        };
        let more_proofs = |next_to_seal: u64| {
            partition.proves_placed_batches()
                && partition
                    .fresh_proofs()
                    .is_some_and(|proofs| proofs.rows_from(next_to_seal).next().is_some())
        };
        if first_offset.is_none() && proof_rows.is_empty() {
            return (None, more_proofs(cursor.next_to_seal));
        }
        // Predicted again at each seal, so a send that the partition did not
        // take, whenever and wherever it was refused, counts in no later claim.
        let claimed_first_offset = first_offset.unwrap_or(0);
        if let Some(last) = proof_rows.last() {
            cursor.next_to_seal = last
                .base_offset
                .saturating_add(u64::from(last.message_count));
        }
        (
            Some(SealedPartition {
                namespace,
                created_revision: partition.created_revision(),
                view: partition.consensus().view(),
                claimed_first_offset,
                proven_below: partition.proven_below(unstored_from),
                proofs: proof_rows,
            }),
            more_proofs(cursor.next_to_seal),
        )
    }

    /// Where the batches of the sends of `namespace` in the object
    /// `sequence` start, `None` when the partition takes none of them. Ahead
    /// of them, `partition` takes the sends that wait in its request queue,
    /// and then those of earlier objects, each but the ones it refuses: for
    /// want of a slot of retry protection when it admits the send, or by its
    /// producer check when it prepares it. Those take no offset, so counting
    /// them would leave this object claiming the offsets of a later one.
    ///
    /// The sends of the object go through the same checks, and the ones they
    /// refuse are answered here as the partition would answer them and leave
    /// the object: sealed in it, each would shift the offsets that the object
    /// claims for the batches behind it.
    fn forecast_staged(
        &self,
        partition: &IggyPartition<B, SB>,
        namespace: IggyNamespace,
        sequence: u64,
    ) -> Option<u64> {
        let mut forecast = partition.send_forecast();
        let mut first_offset = None;
        let mut refused = Vec::new();
        for (position, send) in self
            .fresh_writes
            .staged
            .borrow()
            .get(&namespace)
            .into_iter()
            .flatten()
            .enumerate()
        {
            let offset = forecast.next_offset();
            let admission =
                partition.forecast_send(&mut forecast, send.request.header(), &send.batch);
            if send.object != sequence {
                continue;
            }
            match partition.answer_to_producer_check(send.request.header(), admission) {
                Some(answer) => refused.push((position, answer)),
                None => {
                    let _: &mut u64 = first_offset.get_or_insert(offset);
                }
            }
        }
        self.answer_refused_sends(namespace, refused);
        first_offset
    }

    /// Answer the staged sends of `namespace` at the `refused` positions of
    /// its queue, in ascending order, each with the answer its partition
    /// would give it, as the partition never takes them. The others keep
    /// their order.
    fn answer_refused_sends(
        &self,
        namespace: IggyNamespace,
        refused: Vec<(usize, Message<ReplyHeader>)>,
    ) {
        let Some(&(first, _)) = refused.first() else {
            return;
        };
        let answered = {
            let mut staged = self.fresh_writes.staged.borrow_mut();
            let Some(queue) = staged.get_mut(&namespace) else {
                return;
            };
            let mut refused = refused.into_iter().peekable();
            let mut answered = Vec::with_capacity(refused.len());
            for (position, send) in (first..).zip(queue.split_off(first)) {
                match refused.next_if(|(at, _)| *at == position) {
                    Some((_, answer)) => answered.push((send, answer)),
                    None => queue.push_back(send),
                }
            }
            answered
        };
        for (send, answer) in answered {
            self.release_staged_send(namespace, send.bytes);
            self.forget_staged_send(
                namespace,
                send.object_id,
                SendIdentity::all_of(send.request.header(), &send.batch),
            );
            if answer.header().status == IggyError::TransientNotAccepted.as_code() {
                self.metrics.record_fresh_send_denied();
            }
            // A producer that stopped waiting has no use for the answer.
            let _: Option<()> = send.reply.try_send(Some(answer.into_generic())).ok();
        }
    }

    /// The bytes of the object `sequence` that holds `partitions`, after
    /// the request of each of its sends is built at the position of its
    /// blob. `None` when the object cannot be sealed, which leaves the sends
    /// as they were.
    fn seal_and_place(
        &self,
        sequence: u64,
        header: FreshObjectHeader,
        partitions: &[SealedPartition],
    ) -> Option<Bytes> {
        let fresh = &self.fresh_writes;
        let sealed = {
            let staged = fresh.staged.borrow();
            let parts: Vec<FreshPartition<&[u8]>> = partitions
                .iter()
                .map(|partition| FreshPartition {
                    namespace: partition.namespace.inner(),
                    created_revision: partition.created_revision,
                    view: partition.view,
                    claimed_first_offset: partition.claimed_first_offset,
                    proven_below: partition.proven_below,
                    batches: sends_of(&staged, partition.namespace, sequence)
                        .map(|send| FreshBatch {
                            message_count: send.batch.message_count,
                            origin_timestamp: send.batch.origin_timestamp,
                            blob_checksum: send.blob_checksum,
                            producer: send.batch.producer.map(|producer| FreshProducer {
                                producer_id: producer.producer_id(),
                                epoch: producer.epoch(),
                                base_sequence: producer.base_sequence(),
                            }),
                            blob: admitted_blob(&send.request).unwrap_or_default(),
                        })
                        .collect(),
                    proofs: partition.proofs.clone(),
                })
                .collect();
            SealedFreshObject::seal(header, &parts)
        };
        let sealed = match sealed {
            Ok(sealed) => sealed,
            Err(error) => {
                tracing::error!(
                    shard = self.id,
                    %error,
                    "a fresh object could not be sealed; its sends are answered as not accepted"
                );
                return None;
            }
        };
        let mut staged = fresh.staged.borrow_mut();
        let mut placed = Vec::with_capacity(sealed.index.batches().len());
        for row in sealed.index.directory() {
            let namespace = IggyNamespace::from_raw(row.namespace);
            let sends = sends_of(&staged, namespace, sequence);
            for ((position, batch), send) in sealed.index.batches_of(row).zip(sends) {
                let placement = Placement {
                    object_id: header.object_id.get(),
                    position,
                    length: u64::from(batch.blob_length),
                    blob_checksum: batch.blob_checksum,
                    proven_below: row.proven_below,
                };
                match place_request(&send.request, placement) {
                    Ok(request) => placed.push(request),
                    Err(error) => {
                        tracing::error!(
                            shard = self.id,
                            %error,
                            "a sealed send could not be placed; the sends of its object are \
                             answered as not accepted"
                        );
                        return None;
                    }
                }
            }
        }
        let mut placed = placed.into_iter();
        for partition in partitions {
            if let Some(queue) = staged.get_mut(&partition.namespace) {
                let first = queue.partition_point(|send| send.object < sequence);
                for send in queue.range_mut(first..) {
                    if let Some(request) = placed.next() {
                        send.request = request;
                    }
                }
            }
        }
        Some(sealed.bytes)
    }

    /// Answer the sends of `namespace` in the object `sequence` as not
    /// accepted, and every later send in its queue with the same answer,
    /// whatever object it waits for, so none commits ahead of a send its
    /// producer sends again.
    fn deny_sends_of(&self, namespace: IggyNamespace, sequence: u64) {
        let denied = self
            .fresh_writes
            .staged
            .borrow_mut()
            .get_mut(&namespace)
            .map(|queue| {
                let first = queue.partition_point(|send| send.object < sequence);
                queue.split_off(first)
            });
        for send in denied.into_iter().flatten() {
            self.deny_staged_send(namespace, send);
        }
    }

    /// When the shard takes a send to `namespace` that arrives now, if not
    /// at once: after the sends to it that are held already, so none is
    /// overtaken, and after the delay its rewrite backlog asks for.
    fn fresh_send_due_at(&self, namespace: IggyNamespace) -> Option<u64> {
        let now = self.bus.monotonic_micros();
        let behind = self
            .fresh_writes
            .delayed
            .borrow()
            .get(&namespace)
            .and_then(|sends| sends.back().map(|send| send.due_at));
        let backlog = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .and_then(IggyPartition::long_term_backlog)
            .unwrap_or(0);
        let delayed = backlog_delay(backlog, self.rewrite_pacing.borrow().backlog_limit())
            .map(|delay| now.saturating_add(micros(delay)));
        behind.max(delayed)
    }

    /// Every held send enters here, when it arrives or again after a release
    /// that found its tenure current, so the tenure taken here is the one it
    /// arrived in.
    fn hold_fresh_send(&self, namespace: IggyNamespace, mut send: DelayedSend) {
        send.tenure = self.send_tenure(namespace);
        let fresh = &self.fresh_writes;
        if send.whole_tail_deadline.is_some() {
            fresh.whole_tail_bytes.set(
                fresh
                    .whole_tail_bytes
                    .get()
                    .saturating_add(u64::from(send.request.header().size)),
            );
        }
        fresh
            .delayed
            .borrow_mut()
            .entry(namespace)
            .or_default()
            .push_back(send);
    }

    /// Take the held sends whose delay is over, in the order they came to
    /// each partition. One held again stays ahead of the sends of its
    /// partition that were not due, so none of them overtakes it. When one
    /// is refused, every later send of its partition held here or in
    /// [`SendRoutes`] is refused with it, so none commits ahead of the send
    /// its producer sends again. The held sends of a partition that left the
    /// tenure they arrived in are refused before any leaves.
    fn release_delayed_fresh_sends(&self, now: u64)
    where
        M: StreamsFrontend,
    {
        let fresh = &self.fresh_writes;
        self.end_stale_holds();
        let mut released = Vec::new();
        fresh.delayed.borrow_mut().retain(|namespace, sends| {
            if sends.front().is_none_or(|send| send.due_at > now) {
                return true;
            }
            let mut kept = std::mem::take(sends);
            let mut taken = VecDeque::new();
            while kept.front().is_some_and(|send| send.due_at <= now) {
                taken.extend(kept.pop_front());
            }
            released.push((*namespace, taken, kept));
            false
        });
        for (namespace, mut taken, kept) in released {
            let mut refused = false;
            while let Some(DelayedSend {
                request,
                reply,
                attachment,
                interval_micros,
                whole_tail_deadline,
                ..
            }) = taken.pop_front()
            {
                if whole_tail_deadline.is_some() {
                    fresh.whole_tail_bytes.set(
                        fresh
                            .whole_tail_bytes
                            .get()
                            .saturating_sub(u64::from(request.header().size)),
                    );
                }
                if let Err(error) = self.authorize_partition_write(&request, attachment.as_ref()) {
                    self.metrics.record_fresh_send_denied();
                    let _: bool =
                        Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
                    if matches!(error, IggyError::TransientNotAccepted) {
                        refused = true;
                        break;
                    }
                    continue;
                }
                if self.admit_fresh_send(
                    request,
                    reply,
                    attachment,
                    false,
                    interval_micros,
                    whole_tail_deadline,
                ) {
                    refused = true;
                    break;
                }
            }
            if refused {
                self.deny_delayed(taken.into_iter().chain(kept));
                self.deny_held_sends(namespace);
            } else if !kept.is_empty() {
                fresh
                    .delayed
                    .borrow_mut()
                    .entry(namespace)
                    .or_default()
                    .extend(kept);
            }
        }
    }

    /// Answer at once, as not accepted, the held sends of each partition
    /// whose tenure is no longer the one they arrived in, and of each one
    /// that no longer holds them behind its unpublished whole batches: it
    /// stopped placing its batches, or it refuses requests, or it is gone.
    /// They would otherwise wait out [`WHOLE_TAIL_HOLD_MAX`] for a publish
    /// that no longer lets them in, or for the next ask. They are refused
    /// and not sent to the partition with their messages, as a later send
    /// of the partition waits in [`SendRoutes`] behind them and is refused
    /// with them, so the order holds whatever the partition does next. The
    /// pump calls it after every event.
    pub(crate) fn end_stale_holds(&self) {
        let partitions = self.plane.partitions();
        let mut stale = Vec::new();
        self.fresh_writes
            .delayed
            .borrow_mut()
            .retain(|namespace, sends| {
                let Some(first) = sends.front() else {
                    return true;
                };
                let still_held = partitions.get_by_ns(namespace).is_some_and(|partition| {
                    // All of them arrived in one tenure, see
                    // [`Self::end_sends_of_other_tenures`].
                    let tenure = SendTenure::led_by(partition);
                    tenure.is_some()
                        && tenure == first.tenure
                        && (partition.places_batches()
                            && (partition.takes_placed_sends()
                                || partition.waits_for_whole_tail_publish())
                            || sends.iter().all(|send| send.whole_tail_deadline.is_none()))
                });
                if !still_held {
                    stale.push((*namespace, std::mem::take(sends)));
                }
                still_held
            });
        for (namespace, sends) in stale {
            self.deny_delayed(sends);
            self.deny_held_sends(namespace);
        }
    }

    /// Answer every held send of `namespace` as not accepted: an earlier
    /// send of the partition was, and its producer sends it again, or the
    /// partition was dropped.
    pub(crate) fn deny_delayed_fresh_sends(&self, namespace: IggyNamespace) {
        let denied = self.fresh_writes.delayed.borrow_mut().remove(&namespace);
        if let Some(denied) = denied {
            self.deny_delayed(denied);
        }
    }

    /// Answer `sends`, taken off the held queues, as not accepted.
    fn deny_delayed(&self, sends: impl IntoIterator<Item = DelayedSend>) {
        let fresh = &self.fresh_writes;
        for DelayedSend {
            request,
            reply,
            whole_tail_deadline,
            ..
        } in sends
        {
            if whole_tail_deadline.is_some() {
                fresh.whole_tail_bytes.set(
                    fresh
                        .whole_tail_bytes
                        .get()
                        .saturating_sub(u64::from(request.header().size)),
                );
            }
            self.metrics.record_fresh_send_denied();
            let _: bool = Self::answer_partition_submit_deny(
                request.header(),
                Some(reply),
                &IggyError::TransientNotAccepted,
            );
        }
    }

    /// When a send of `size` bytes to `namespace` that its partition does
    /// not take now is asked again, and until when it may wait, from
    /// `deadline` or from now: only while the partition holds whole batches
    /// no stored manifest lists, see
    /// [`IggyPartition::waits_for_whole_tail_publish`]. After a switch to
    /// `geo` the rewrite and the manifest store that lift the hold take a
    /// put or two, while a refusal counts against the producer's retry
    /// budget. `None` once the wait is over, for a bucket that does not
    /// answer, or when the held sends would pass the partition's share or
    /// the shard's cap.
    fn whole_tail_hold(
        &self,
        namespace: IggyNamespace,
        size: u64,
        deadline: Option<u64>,
    ) -> Option<(u64, u64)> {
        if !self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(|partition| {
                partition.places_batches() && partition.waits_for_whole_tail_publish()
            })
        {
            return None;
        }
        let now = self.bus.monotonic_micros();
        let hold_max = self.fresh_writes.whole_tail_hold_max_micros.get();
        let deadline = deadline.unwrap_or_else(|| now.saturating_add(hold_max));
        if now >= deadline || self.delayed_over_partition_share(namespace, size) {
            return None;
        }
        let pending = self.fresh_pending_bytes_total();
        if pending > 0 && pending.saturating_add(size) > self.fresh_writes.pending_bytes_max.get() {
            self.metrics.record_fresh_send_over_shard_cap();
            return None;
        }
        let due_at = self
            .fresh_send_due_at(namespace)
            .unwrap_or(0)
            .max(now.saturating_add(micros(WHOLE_TAIL_HOLD_STEP)));
        Some((due_at, deadline))
    }

    /// Whether the held sends of `namespace` and one more of `size` bytes
    /// would pass the share of one partition, so a partition held behind its
    /// whole batches does not gather messages without a bound.
    fn delayed_over_partition_share(&self, namespace: IggyNamespace, size: u64) -> bool {
        let fresh = &self.fresh_writes;
        let held: u64 = fresh.delayed.borrow().get(&namespace).map_or(0, |sends| {
            sends
                .iter()
                .map(|send| u64::from(send.request.header().size))
                .sum()
        });
        held > 0 && held.saturating_add(size) > fresh.partition_pending_bytes_max.get()
    }

    /// Whether a send of `size` bytes to `namespace` would take the waiting
    /// sends of its partition past their share, or those of the shard past
    /// the cap, as [`Self::set_fresh_pending_bytes`] set them. Counts the
    /// bound it passes. A send larger than a bound still gets in while
    /// nothing that counts against it waits.
    fn fresh_send_over_pending_bytes(&self, namespace: IggyNamespace, size: u64) -> bool {
        let fresh = &self.fresh_writes;
        let partition_pending = fresh.partition_pending(namespace);
        if partition_pending > 0
            && partition_pending.saturating_add(size) > fresh.partition_pending_bytes_max.get()
        {
            self.metrics.record_fresh_send_over_partition_share();
            return true;
        }
        let pending = self.fresh_pending_bytes_total();
        if pending > 0 && pending.saturating_add(size) > fresh.pending_bytes_max.get() {
            self.metrics.record_fresh_send_over_shard_cap();
            return true;
        }
        false
    }

    /// When the pump must call [`Self::drive_fresh_uploads`] again without
    /// an event, on the bus's monotonic clock.
    pub(crate) fn fresh_uploads_deadline(&self) -> Option<u64> {
        self.fresh_writes.next_deadline()
    }

    /// Start every upload that is due and has a slot: the objects that wait
    /// to be tried again, then the closed objects in their order, then the
    /// open window once the upload interval has passed. Gives up the objects
    /// whose attempt ran out of time. Takes the held sends that are due
    /// first. The pump calls it after a send, when an upload ends, at
    /// [`Self::fresh_uploads_deadline`] and on its tick.
    pub(crate) fn drive_fresh_uploads(&self)
    where
        M: StreamsFrontend,
    {
        let fresh = &self.fresh_writes;
        let now = self.bus.monotonic_micros();
        self.release_delayed_fresh_sends(now);
        let mut starts = Vec::new();
        let mut expired = Vec::new();
        for (sequence, object) in fresh.closed.borrow_mut().iter_mut() {
            if object.retry_at.is_some_and(|retry_at| retry_at <= now) {
                object.retry_at = None;
                starts.push(*sequence);
            } else if object.running.is_some()
                && now.saturating_sub(object.first_started_at) >= micros(FRESH_UPLOAD_DEADLINE)
            {
                expired.push(*sequence);
            }
        }
        for sequence in expired {
            tracing::warn!(
                shard = self.id,
                "storing a fresh object took too long; its sends are answered as not accepted"
            );
            // Dropping the object drops the scope of its attempt, which
            // cancels the attempt and frees its slot in the tier service.
            // The producers are answered here and not when the cancelled
            // attempt reports, which an uploader may never do.
            let _: Option<ClosedObject> = self.fail_fresh_object(sequence);
        }
        // Even beside an open window, which keeps to its interval.
        if fresh.confirmation_due().is_some_and(|due| due <= now) {
            self.seal_fresh_confirmation(now);
        }
        let free = fresh
            .uploads_max
            .get()
            .saturating_sub(fresh.uploads_in_flight.get());
        starts.extend(
            fresh
                .closed
                .borrow()
                .iter()
                .filter(|(_, object)| object.attempts == 0)
                .take(free)
                .map(|(sequence, _)| *sequence),
        );
        for sequence in starts {
            self.start_fresh_upload(sequence, now);
        }
        if fresh.has_free_upload()
            && fresh.window_due(now)
            && let Some(sequence) = self.close_fresh_window()
        {
            self.start_fresh_upload(sequence, now);
        }
        self.metrics
            .set_fresh_load(fresh.uploads_in_flight.get(), fresh.staged_sends.get());
        self.metrics.set_fresh_proof_lag(Duration::from_micros(
            fresh
                .oldest_unstored_proof()
                .map_or(0, |since| now.saturating_sub(since)),
        ));
    }

    /// Seal the proof rows that wait into an object of their own, which
    /// waits for an upload slot as any other.
    fn seal_fresh_confirmation(&self, now: u64) {
        let fresh = &self.fresh_writes;
        let sequence = fresh.sequence.get();
        let Some(id) = FreshObjectId::new(
            self.partition_consensus.self_replica_id,
            self.id,
            fresh.started_at,
            sequence,
        ) else {
            return;
        };
        if self.seal_fresh_object(sequence, id, &BTreeSet::new(), now) {
            fresh.sequence.set(sequence + 1);
            fresh.last_confirmation_at.set(Some(now));
        }
    }

    /// Start an attempt at storing the closed object `sequence`.
    fn start_fresh_upload(&self, sequence: u64, now: u64) {
        let fresh = &self.fresh_writes;
        let uploader = fresh.uploader.borrow().clone();
        let sender = self.senders.get(self.id as usize).cloned();
        let (Some(uploader), Some(sender)) = (uploader, sender) else {
            // Without the uploader the node lost the store identity check,
            // and an upload that cannot report back must not start.
            let _: Option<ClosedObject> = self.fail_fresh_object(sequence);
            return;
        };
        let scope = TierScope::new();
        let token = scope.token();
        let (id, bytes) = {
            let mut closed = fresh.closed.borrow_mut();
            let Some(object) = closed.get_mut(&sequence) else {
                return;
            };
            if object.attempts == 0 {
                object.first_started_at = now;
                fresh
                    .uploads_in_flight
                    .set(fresh.uploads_in_flight.get() + 1);
                fresh.last_upload_started_at.set(Some(now));
                self.metrics.record_fresh_window_wait(Duration::from_micros(
                    now.saturating_sub(object.opened_at),
                ));
            }
            object.attempts += 1;
            object.running = Some(scope);
            (object.id, object.bytes.clone())
        };
        let undelivered = Rc::clone(&fresh.undelivered);
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        self.bus.spawn(async move {
            let finished_upload = Box::new(FinishedFreshUpload {
                sequence,
                outcome: uploader.upload(id, bytes, token).await,
            });
            let frame = ShardFrame::lifecycle(LifecycleFrame::FreshUploadFinished(finished_upload));
            // The producers of the object wait for this result, so a refused
            // frame must not lose it.
            if let Err(
                crossfire::TrySendError::Full(frame) | crossfire::TrySendError::Disconnected(frame),
            ) = sender.try_send(frame)
                && let ShardFrame::Lifecycle(LifecycleFrame::FreshUploadFinished(finished)) = frame
            {
                undelivered.borrow_mut().push(*finished);
            }
        });
    }

    /// The pump's tick: settle the uploads whose frame the inbox refused,
    /// look at every partition with waiting sends, and start the uploads
    /// that are due. Everything here also runs on its own event, so the
    /// tick only catches what an event missed, such as a partition that
    /// lost primacy while its sends wait for an upload.
    pub(crate) async fn tick_fresh_writes(&self)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let undelivered = std::mem::take(&mut *self.fresh_writes.undelivered.borrow_mut());
        for finished in undelivered {
            self.on_fresh_upload_finished(finished).await;
        }
        let staged: Vec<_> = self.fresh_writes.staged.borrow().keys().copied().collect();
        for namespace in staged {
            self.feed_staged_sends(namespace).await;
        }
        self.settle_proof_walks();
        self.start_proof_walks();
        self.drive_fresh_uploads();
    }

    /// Hand the partitions the rows their walks rebuilt. One whose rows are
    /// still missing walks again after [`PROOF_WALK_RETRY`].
    fn settle_proof_walks(&self) {
        let fresh = &self.fresh_writes;
        let finished = std::mem::take(&mut *fresh.proof_walks.borrow_mut());
        let now = self.bus.monotonic_micros();
        for FinishedProofWalk {
            namespace,
            created_revision,
            walk,
            rebuilt,
        } in finished
        {
            let partitions = self.plane.partitions();
            let Some(partition) = partitions
                .get_mut_by_ns(&namespace)
                .filter(|partition| partition.created_revision() == created_revision)
            else {
                let _: Option<u64> = fresh.proof_walk_retry_at.borrow_mut().remove(&namespace);
                continue;
            };
            let mut retry_at = fresh.proof_walk_retry_at.borrow_mut();
            if partition.finish_proof_walk(walk, rebuilt) {
                let _: Option<u64> = retry_at.remove(&namespace);
            } else {
                let _: Option<u64> =
                    retry_at.insert(namespace, now.saturating_add(micros(PROOF_WALK_RETRY)));
            }
        }
    }

    /// Start the walks the tick found wanted. Each reads placed records off
    /// the pump.
    fn start_proof_walks(&self) {
        let fresh = &self.fresh_writes;
        let wanted = std::mem::take(&mut *fresh.proof_walks_wanted.borrow_mut());
        for namespace in wanted {
            let partitions = self.plane.partitions();
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                continue;
            };
            let created_revision = partition.created_revision();
            let Some((walk, read)) = partition.begin_proof_walk() else {
                continue;
            };
            let finished = Rc::clone(&fresh.proof_walks);
            self.bus.spawn(async move {
                let rebuilt = read.run().await;
                finished.borrow_mut().push(FinishedProofWalk {
                    namespace,
                    created_revision,
                    walk,
                    rebuilt,
                });
            });
        }
    }

    /// Settle an attempt at storing an object: release the sends of a
    /// stored object to their partitions, start the next attempt at one the
    /// store failed for a passing reason, or answer every producer of an
    /// object that failed for good.
    pub(crate) async fn on_fresh_upload_finished(&self, finished: FinishedFreshUpload)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let fresh = &self.fresh_writes;
        let sequence = finished.sequence;
        let now = self.bus.monotonic_micros();
        // A store that retries spent its budget on the object already.
        let store_retries = fresh
            .uploader
            .borrow()
            .as_ref()
            .is_some_and(|uploader| uploader.store_retries());
        let stored = {
            let mut closed = fresh.closed.borrow_mut();
            let Some(object) = closed.get_mut(&sequence) else {
                return;
            };
            object.running = None;
            match &finished.outcome {
                Ok(Ok(())) => true,
                Ok(Err(error)) => {
                    let delay = micros(FRESH_UPLOAD_RETRY_DELAY)
                        .saturating_mul(1_u64 << object.attempts.saturating_sub(1).min(16));
                    let retry_at = now.saturating_add(delay);
                    if error.class() == ErrorClass::Transient
                        && !store_retries
                        && object.attempts < FRESH_UPLOAD_ATTEMPTS
                        && retry_at.saturating_sub(object.first_started_at)
                            < micros(FRESH_UPLOAD_DEADLINE)
                    {
                        tracing::debug!(
                            shard = self.id,
                            attempt = object.attempts,
                            %error,
                            "storing a fresh object failed; trying again under the same id"
                        );
                        object.retry_at = Some(retry_at);
                        self.metrics.record_fresh_upload_retry();
                        return;
                    }
                    tracing::warn!(
                        shard = self.id,
                        attempts = object.attempts,
                        %error,
                        "storing a fresh object failed; its sends are answered as not accepted"
                    );
                    false
                }
                Err(_) => {
                    tracing::warn!(
                        shard = self.id,
                        attempts = object.attempts,
                        "the upload of a fresh object was cancelled; its sends are answered \
                         as not accepted"
                    );
                    false
                }
            }
        };
        let Some(object) = (if stored {
            self.take_settled_fresh_object(sequence, true)
        } else {
            self.fail_fresh_object(sequence)
        }) else {
            return;
        };
        if stored && object.partitions.is_empty() {
            self.metrics.record_fresh_confirmation();
        }
        // A consumer at the tail polls these batches next, and this shard
        // holds their messages already. Sends answered while the object
        // uploaded, as those behind an object the store failed for good, are
        // no longer awaited, and an object with none left nobody reads.
        if stored
            && !object.partitions.is_empty()
            && self
                .fresh_writes
                .awaited
                .borrow()
                .contains_key(&object.id.get())
            && let Some(remote) = self.plane.partitions().remote_segments()
        {
            remote.cache_fresh_object(
                object.id.get(),
                object.bytes,
                object.partitions.keys().copied(),
            );
        }
        for namespace in object.partitions.into_keys() {
            self.feed_staged_sends(namespace).await;
        }
        self.drive_fresh_uploads();
    }

    /// Take the closed object `sequence` out, give its upload slot back and
    /// count its upload. The bytes of its sends answered while it uploaded
    /// stop counting.
    fn take_settled_fresh_object(&self, sequence: u64, stored: bool) -> Option<ClosedObject> {
        let fresh = &self.fresh_writes;
        let object = fresh.closed.borrow_mut().remove(&sequence)?;
        for (namespace, bytes) in &object.answered_bytes {
            fresh.release_bytes(*namespace, *bytes);
        }
        if object.attempts > 0 {
            fresh
                .uploads_in_flight
                .set(fresh.uploads_in_flight.get().saturating_sub(1));
            self.metrics.record_fresh_upload(
                object.bytes.len() as u64,
                Duration::from_micros(
                    self.bus
                        .monotonic_micros()
                        .saturating_sub(object.first_started_at),
                ),
                stored,
            );
        }
        Some(object)
    }

    /// Give the object `sequence` up: answer its sends as not accepted, and
    /// with them the later sends of the same partitions. A later send that
    /// committed would sit ahead of the earlier one its producer sends
    /// again. A partition created anew since the object was sealed belongs
    /// to another topic. The sends of the one before were answered when it
    /// was dropped, so those of the new one keep waiting, and the proof rows
    /// of the one before are not sealed again.
    ///
    /// The sends of a partition that the object no longer holds were
    /// answered already, as when the partition led again in another tenure.
    /// Each such answer took every later send of the partition with it, so
    /// the sends of the partition that wait now came after, and none of them
    /// is refused for this object.
    fn fail_fresh_object(&self, sequence: u64) -> Option<ClosedObject> {
        let object = self.take_settled_fresh_object(sequence, false)?;
        let since = object
            .proofs_since
            .unwrap_or_else(|| self.bus.monotonic_micros());
        let created_anew = |namespace: &IggyNamespace, created_revision: u64| {
            self.plane
                .partitions()
                .get_by_ns(namespace)
                .is_some_and(|partition| partition.created_revision() != created_revision)
        };
        for carried in &object.proofs {
            if !created_anew(&carried.namespace, carried.created_revision) {
                self.fresh_writes
                    .reseal_proofs(carried.namespace, carried.first, since);
            }
        }
        for (namespace, created_revision) in &object.partitions {
            if created_anew(namespace, *created_revision) {
                continue;
            }
            let denied = self
                .fresh_writes
                .staged
                .borrow_mut()
                .get_mut(namespace)
                .and_then(|queue| {
                    let first = queue.partition_point(|send| send.object < sequence);
                    queue
                        .get(first)
                        .is_some_and(|send| send.object == sequence)
                        .then(|| queue.split_off(first))
                });
            for send in denied.into_iter().flatten() {
                self.deny_staged_send(*namespace, send);
            }
        }
        Some(object)
    }

    /// Hand the waiting sends of `namespace` to its partition, in the order
    /// they came: each one whose object is stored, while the partition has
    /// room for a request. Answers them all as not accepted when the
    /// partition no longer takes placed sends, or when the head arrived in
    /// another tenure of the partition.
    async fn feed_staged_sends(&self, namespace: IggyNamespace)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let fresh = &self.fresh_writes;
        loop {
            let partitions = self.plane.partitions();
            let room = partitions.get_by_ns(&namespace).and_then(|partition| {
                (partition.takes_placed_sends()
                    && fresh.staged_in(namespace, SendTenure::of(partition)))
                .then(|| partition.has_request_room())
            });
            let Some(room) = room else {
                self.deny_staged_fresh_sends(namespace);
                return;
            };
            let send = {
                let mut staged = fresh.staged.borrow_mut();
                let head = staged
                    .get(&namespace)
                    .and_then(|queue| queue.front().map(|send| send.object));
                let Some(object) = head else {
                    let _: Option<VecDeque<StagedSend>> = staged.remove(&namespace);
                    let _: bool = fresh.awaiting_room.borrow_mut().remove(&namespace);
                    return;
                };
                if fresh.is_unsettled(object) {
                    let _: bool = fresh.awaiting_room.borrow_mut().remove(&namespace);
                    return;
                }
                if !room {
                    let _: bool = fresh.awaiting_room.borrow_mut().insert(namespace);
                    return;
                }
                staged.get_mut(&namespace).and_then(VecDeque::pop_front)
            };
            let Some(StagedSend {
                request,
                reply,
                attachment,
                object_id,
                bytes,
                batch,
                ..
            }) = send
            else {
                return;
            };
            let identities = SendIdentity::all_of(request.header(), &batch);
            self.release_staged_send(namespace, bytes);
            if let Err(error) = self.authorize_partition_write(&request, attachment.as_ref()) {
                self.answer_refused_staged_send(
                    namespace,
                    object_id,
                    identities,
                    request.header(),
                    reply,
                    &error,
                );
                self.deny_staged_fresh_sends(namespace);
                self.deny_held_sends(namespace);
                self.deny_delayed_fresh_sends(namespace);
                return;
            }
            let (sender, receiver) = consensus::oneshot_channel();
            partitions
                .on_placed_request_with_reply(request, Some(sender))
                .await;
            // Awaited off the pump, as for any other submit: the commit that
            // fires the receiver needs the pump to keep draining acks.
            let awaited = Rc::clone(&fresh.awaited);
            let unanswered = Rc::clone(&fresh.unanswered);
            let object = object_id.get();
            let commit_latency = self.metrics.fresh_commit_latency();
            let handed_at = Instant::now();
            let remote = partitions.remote_segments();
            self.bus.spawn(async move {
                let committed = receiver.await.ok().map(Message::into_generic);
                commit_latency.observe(handed_at.elapsed().as_secs_f64());
                forget_unanswered(&unanswered, namespace, identities);
                if settle_awaited(&awaited, object)
                    && let Some(remote) = remote
                {
                    remote.settle_fresh_object(object);
                }
                // The only send on this channel of one slot: an error means that
                // the requester stopped waiting.
                let _: Option<()> = reply.try_send(committed).ok();
            });
            // An object can hold thousands of sends, and the tasks and
            // timers of the shard must not wait for all of them.
            self.cooperate().await;
        }
    }

    /// Hand over the sends of the partitions that had no room, where room
    /// came since. The pump calls it after every event, because the commit
    /// that frees a partition's room is one.
    pub(crate) async fn feed_fresh_sends_awaiting_room(&self)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        if self.fresh_writes.awaiting_room.borrow().is_empty() {
            return;
        }
        let awaiting: Vec<_> = self
            .fresh_writes
            .awaiting_room
            .borrow()
            .iter()
            .copied()
            .collect();
        for namespace in awaiting {
            self.feed_staged_sends(namespace).await;
        }
        self.metrics.set_fresh_load(
            self.fresh_writes.uploads_in_flight.get(),
            self.fresh_writes.staged_sends.get(),
        );
    }

    /// Answer every send of `namespace` that waits for its upload, or for
    /// room in the partition, as not accepted, with the sends held behind
    /// them: the partition no longer takes them, or they arrived in an
    /// earlier tenure.
    pub(crate) fn deny_staged_fresh_sends(&self, namespace: IggyNamespace) {
        let fresh = &self.fresh_writes;
        let _: bool = fresh.awaiting_room.borrow_mut().remove(&namespace);
        let dropped = fresh.staged.borrow_mut().remove(&namespace);
        for send in dropped.into_iter().flatten() {
            self.deny_staged_send(namespace, send);
        }
    }

    /// A waiting send of `namespace` left: its bytes no longer count.
    fn release_staged_send(&self, namespace: IggyNamespace, bytes: u64) {
        let fresh = &self.fresh_writes;
        fresh.release_bytes(namespace, bytes);
        fresh
            .staged_sends
            .set(fresh.staged_sends.get().saturating_sub(1));
    }

    /// A waiting send of `namespace` in the object `sequence` was answered.
    /// Its bytes count until the object is taken out, while a closed object
    /// still holds them in memory, and no longer than that.
    fn release_answered_send(&self, namespace: IggyNamespace, sequence: u64, bytes: u64) {
        let fresh = &self.fresh_writes;
        let held = fresh
            .closed
            .borrow_mut()
            .get_mut(&sequence)
            .map(|object| *object.answered_bytes.entry(namespace).or_default() += bytes)
            .is_some();
        if held {
            fresh
                .staged_sends
                .set(fresh.staged_sends.get().saturating_sub(1));
        } else {
            self.release_staged_send(namespace, bytes);
        }
    }

    /// Answer `send` as not accepted, and with it every send of its
    /// partition that waits behind it for a switch of the mode, for the
    /// backlog or for unpublished whole batches.
    fn deny_staged_send(&self, namespace: IggyNamespace, send: StagedSend) {
        self.release_answered_send(namespace, send.object, send.bytes);
        self.answer_refused_staged_send(
            namespace,
            send.object_id,
            SendIdentity::all_of(send.request.header(), &send.batch),
            send.request.header(),
            send.reply,
            &IggyError::TransientNotAccepted,
        );
        self.deny_held_sends(namespace);
        self.deny_delayed_fresh_sends(namespace);
    }

    /// Answer one staged send with `error`. Its object stops waiting for it,
    /// and `identities`, what names it, leave the unanswered sends, so a copy
    /// that comes later is taken.
    fn answer_refused_staged_send(
        &self,
        namespace: IggyNamespace,
        object_id: FreshObjectId,
        identities: impl Iterator<Item = SendIdentity>,
        header: &RoutedRequestHeader,
        reply: SubmitReply,
        error: &IggyError,
    ) {
        self.forget_staged_send(namespace, object_id, identities);
        self.metrics.record_fresh_send_denied();
        let _: bool = Self::answer_partition_submit_deny(header, Some(reply), error);
    }

    /// A staged send that `identities` name is answered without reaching its
    /// partition: its object stops waiting for it, and a copy that comes
    /// later is taken.
    fn forget_staged_send(
        &self,
        namespace: IggyNamespace,
        object_id: FreshObjectId,
        identities: impl Iterator<Item = SendIdentity>,
    ) {
        forget_unanswered(&self.fresh_writes.unanswered, namespace, identities);
        let object = object_id.get();
        if settle_awaited(&self.fresh_writes.awaited, object)
            && let Some(remote) = self.plane.partitions().remote_segments()
        {
            remote.settle_fresh_object(object);
        }
    }

    /// The request sizes of the held sends of `namespace`, in the order
    /// they leave.
    #[cfg(test)]
    pub(crate) fn delayed_fresh_send_sizes(&self, namespace: IggyNamespace) -> Vec<u32> {
        self.fresh_writes
            .delayed
            .borrow()
            .get(&namespace)
            .map_or_else(Vec::new, |sends| {
                sends
                    .iter()
                    .map(|send| send.request.header().size)
                    .collect()
            })
    }

    /// Bytes of the messages of the waiting sends of `namespace`, and of
    /// every waiting send.
    #[cfg(test)]
    pub(crate) fn fresh_pending_bytes(&self, namespace: IggyNamespace) -> (u64, u64) {
        let fresh = &self.fresh_writes;
        (
            fresh.partition_pending(namespace),
            fresh.pending_bytes.get(),
        )
    }
}

/// `request`, a send to `namespace`, in its admitted form, with the header
/// of its batch.
fn admitted_send(
    namespace: IggyNamespace,
    request: Message<RoutedRequestHeader>,
) -> Result<(BatchHeader, Message<RoutedRequestHeader>), IggyError> {
    convert_request_message(namespace, request, ChecksumMode::Skip)
        .and_then(|admitted| Ok((admitted_batch(&admitted)?, admitted)))
}

/// The sends of `namespace` in the object `sequence`, the last ones of its
/// queue.
fn sends_of(
    staged: &BTreeMap<IggyNamespace, VecDeque<StagedSend>>,
    namespace: IggyNamespace,
    sequence: u64,
) -> impl Iterator<Item = &StagedSend> {
    staged.get(&namespace).into_iter().flat_map(move |queue| {
        let first = queue.partition_point(|send| send.object < sequence);
        queue.range(first..)
    })
}

/// The send of `namespace` that `identities` name was answered.
fn forget_unanswered(
    unanswered: &RefCell<UnansweredSends>,
    namespace: IggyNamespace,
    identities: impl Iterator<Item = SendIdentity>,
) {
    let mut unanswered = unanswered.borrow_mut();
    for identity in identities {
        let _: bool = unanswered.remove(&(namespace, identity));
    }
}

/// One send of `object` was answered. Returns whether it was the last.
fn settle_awaited(awaited: &RefCell<BTreeMap<u128, usize>>, object: u128) -> bool {
    let mut awaited = awaited.borrow_mut();
    let Some(sends) = awaited.get_mut(&object) else {
        return false;
    };
    *sends -= 1;
    if *sends > 0 {
        return false;
    }
    let _: Option<usize> = awaited.remove(&object);
    true
}

pub fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
