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

//! The tail of a `geo_link` partition: what the retired cluster committed
//! past the last segment its store holds. Only the shadow topics of the
//! linked peers hold it. A peer serves a shadow batch without the flags of a
//! linked batch, so the bytes are the ones the retired cluster stored, at its
//! offsets and with its timestamps.
//!
//! The recovery asks every linked peer, and every peer that the store
//! records as a puller of the topic, where it holds the shadow of the
//! partition, named by the retired cluster, its stream and topic ids and
//! the topic's creation revision, so a shadow of an earlier topic of the
//! same name never answers. It then asks where that shadow ends, pinned to
//! the shadow partition's incarnation, and reads the tail from the peer that
//! holds the most. It goes on
//! only once it knows what every peer holds: a peer that gave no answer can
//! hold the longest tail, and a partition that restarts below what a shadow
//! holds writes other messages at offsets that shadow already took. Until
//! then the recovery waits, unless the operator accepts the loss of what the
//! unknown peers hold.
//!
//! Every node of a peer hears the question, and a node that reads the
//! retired cluster's bucket takes nothing more from it into the shadows of
//! that cluster for a while, see [`RECOVERY_PROBE_FENCE`]. The recovery asks
//! again while it pulls the tails, see [`FenceRenewal`], and before it
//! stores its record, see [`confirmation`]: a shadow that moved past the
//! cutover since stops the attempt.
//!
//! A read tells only what the shadow committed, and a batch its primary
//! prepared can commit after the recovery. A node whose copy holds such a
//! batch names the shadow as unsettled, so the end of a read at a node that
//! did not name it settled is only where the shadow ends at least, see
//! [`answer_of_served`]. The recovery still reads what such a copy
//! committed, which can be the only copy of the tail.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use iggy_binary_protocol::codes::GET_SHADOW_PARTITION_CODE;
use iggy_binary_protocol::linked::carries_linked_flags;
use iggy_binary_protocol::requests::partitions::GetShadowPartitionRequest;
use iggy_binary_protocol::responses::partitions::ShadowPartitionResponse;
use iggy_binary_protocol::{WireConsumer, WireIdentifier};
use iggy_common::IggyError;
use iggy_object_store::{KeyLayout, ObjectStore, ObjectStoreError};
use partitions::{TailPage, TailPageWriter};
use peer_link::{
    BatchAssembler, FetchRequest, FetchStart, FetchTarget, FetchedPartition, LinkError,
    ServedPartition,
};
use shard::peer_links::PeerLinks;
use shard::peers::RECOVERY_PROBE_FENCE;

/// The most bytes of one read of a shadow partition.
const READ_BYTES: u32 = 4 * 1024 * 1024;
/// The most messages of one read of a shadow partition.
const READ_COUNT: u32 = 100_000;
/// The messages of the read that tells where a shadow ends. Its reply
/// carries where the partition ends whatever it returns, and the first
/// batch tells whether the shadow continues the log.
const PROBE_COUNT: u32 = 1;
/// The consumer the reads name. They store no offset.
const READ_CONSUMER: u32 = 1;
/// How long after its last successful renewal a [`FenceRenewal`] asks a peer
/// again. What is left of [`RECOVERY_PROBE_FENCE`] covers the read of a tail
/// or the store of its page that runs when the time is up.
const RENEW_AFTER: Duration = RECOVERY_PROBE_FENCE.saturating_sub(Duration::from_mins(5));
/// Backoff before retrying a failed fence renewal to a peer, short enough to
/// recover well before [`RECOVERY_PROBE_FENCE`] lapses without spinning on
/// every batch.
const RENEW_RETRY_AFTER: Duration = Duration::from_secs(15);

/// The partition of a retired `geo_link` topic whose tail a recovery reads.
#[derive(Debug, Clone)]
pub(super) struct TailTarget {
    /// The partition as the retired cluster wrote it, which names its shadow
    /// in every peer.
    pub shadow: GetShadowPartitionRequest,
    /// Where the tail starts.
    pub store_end: u64,
}

/// Where a peer holds the shadow of a partition: the ids of its stream and
/// topic there, and the partition's incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShadowPartition {
    pub stream_id: u32,
    pub topic_id: u32,
    pub incarnation: u64,
}

impl ShadowPartition {
    /// The shadow partition that `response` names, settled or not, `None`
    /// when the node holds no shadow of the partition.
    const fn named_in(response: &ShadowPartitionResponse) -> Option<Self> {
        match *response {
            ShadowPartitionResponse::Held {
                stream_id,
                topic_id,
                incarnation,
            }
            | ShadowPartitionResponse::Unsettled {
                stream_id,
                topic_id,
                incarnation,
            } => Some(Self {
                stream_id,
                topic_id,
                incarnation,
            }),
            ShadowPartitionResponse::NotHeld => None,
        }
    }
}

impl TailTarget {
    fn request(&self, shadow: ShadowPartition, start: u64, count: u32) -> FetchRequest {
        FetchRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(READ_CONSUMER)),
            stream_id: WireIdentifier::numeric(shadow.stream_id),
            topic_id: WireIdentifier::numeric(shadow.topic_id),
            wait: Duration::ZERO,
            min_count: 1,
            count,
            max_bytes: READ_BYTES,
            auto_commit: false,
            metadata_op: 0,
            targets: vec![FetchTarget {
                partition_id: self.shadow.partition_id,
                start: FetchStart::Offset(start),
                max_bytes: READ_BYTES,
                incarnation: Some(shadow.incarnation),
                owner_generation: 0,
            }],
        }
    }
}

/// What one peer answered of its shadow of a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PeerAnswer {
    /// The shadow holds every offset from the store's end up to `end`,
    /// exclusive. An `end` at the store's end holds nothing past it, and so
    /// does a peer that holds no shadow, `None`.
    Holds {
        end: u64,
        shadow: Option<ShadowPartition>,
    },
    /// The shadow holds every offset from the store's end up to `end`,
    /// exclusive, and may hold more past it, for `reason`: the node that
    /// served the read did not name the shadow settled, so batches that it
    /// did not commit yet can commit past `end`.
    HoldsAtLeast {
        end: u64,
        shadow: ShadowPartition,
        reason: String,
    },
    /// The shadow's first offset past the store's end is `first`, above it,
    /// so it cannot continue the log, and it holds offsets up to `end`,
    /// exclusive.
    Gap { first: u64, end: u64 },
    /// What the peer holds is unknown, for this reason: it could not be
    /// asked, or its answer did not say.
    NoAnswer(String),
}

impl PeerAnswer {
    /// Where the shadow holds offsets from the store's end on, up to the
    /// end, exclusive, that the recovery can read as a tail. `None` for an
    /// answer that names no shadow that continues the log.
    pub(super) const fn tail(&self) -> Option<(u64, ShadowPartition)> {
        match self {
            Self::Holds {
                end,
                shadow: Some(shadow),
            }
            | Self::HoldsAtLeast { end, shadow, .. } => Some((*end, *shadow)),
            Self::Holds { shadow: None, .. } | Self::Gap { .. } | Self::NoAnswer(_) => None,
        }
    }
}

/// Where a recovery takes the tail of a partition from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TailChoice {
    /// From the peer at this index, up to `end`, exclusive. With
    /// `loss_accepted`, a peer may hold offsets past `end`, that one too,
    /// and the operator accepts their loss.
    Pull {
        peer: usize,
        end: u64,
        loss_accepted: bool,
    },
    /// Every peer answered, and none holds anything past the store's end.
    Nothing,
    /// No peer gives a tail, a peer may hold offsets past the store's end,
    /// and the operator accepts their loss.
    AcceptLoss,
    /// A peer may hold offsets past what the recovery can take: it waits.
    Wait,
}

/// The peer that holds the most past `store_end`, the first of them in the
/// order of `answers` on a tie, once no peer may hold more than it: every
/// peer answered, no shadow may hold batches that commit later, and no
/// shadow that cannot continue the log goes on past it. See [`TailChoice`].
pub(super) fn choose(answers: &[PeerAnswer], store_end: u64, accept_link_loss: bool) -> TailChoice {
    let mut best: Option<(usize, u64)> = None;
    for (peer, answer) in answers.iter().enumerate() {
        if let Some((end, _)) = answer.tail()
            && end > store_end
            && best.is_none_or(|(_, longest)| end > longest)
        {
            best = Some((peer, end));
        }
    }
    let cutover = best.map_or(store_end, |(_, end)| end);
    // Without a linked peer nothing tells what the shadows hold.
    let unsettled = answers.is_empty()
        || answers.iter().any(|answer| match answer {
            PeerAnswer::Holds { .. } => false,
            PeerAnswer::Gap { end, .. } => *end > cutover,
            PeerAnswer::HoldsAtLeast { .. } | PeerAnswer::NoAnswer(_) => true,
        });
    match best {
        _ if unsettled && !accept_link_loss => TailChoice::Wait,
        Some((peer, end)) => TailChoice::Pull {
            peer,
            end,
            loss_accepted: unsettled,
        },
        None if unsettled => TailChoice::AcceptLoss,
        None => TailChoice::Nothing,
    }
}

/// What a peer's answer after the tail was taken says of the cutover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Confirmation {
    /// The shadow holds nothing past the cutover.
    Holds,
    /// The peer gave no answer, or its shadow may hold batches that commit
    /// later, or it cannot continue the log and goes on past the cutover,
    /// and the operator accepts the loss of what it holds past the cutover.
    LossAccepted,
    /// The shadow continues the log past the cutover, or it may hold
    /// offsets past it whose loss the operator does not accept.
    Moved,
}

/// What `answer`, a peer's answer after the tail was taken, says of a
/// partition that restarts at `cutover`. It accepts what [`choose`] went on
/// with, so the same answers again confirm the same cutover.
pub(super) const fn confirmation(
    answer: &PeerAnswer,
    cutover: u64,
    accept_link_loss: bool,
) -> Confirmation {
    let settled = match answer {
        PeerAnswer::Holds { end, .. } | PeerAnswer::HoldsAtLeast { end, .. } if *end > cutover => {
            return Confirmation::Moved;
        }
        PeerAnswer::Holds { .. } => true,
        PeerAnswer::Gap { end, .. } => *end <= cutover,
        PeerAnswer::HoldsAtLeast { .. } | PeerAnswer::NoAnswer(_) => false,
    };
    match (settled, accept_link_loss) {
        (true, _) => Confirmation::Holds,
        (false, true) => Confirmation::LossAccepted,
        (false, false) => Confirmation::Moved,
    }
}

/// Whether `answer`, a peer's answer after the tail was taken whose loss
/// the operator accepts, replaces `first`, the peer's answer to the probe,
/// in the report. An answer that tells nothing leaves a first one whose
/// loss was accepted already, so the report keeps where that shadow ends.
pub(super) fn replaces_in_report(answer: &PeerAnswer, first: &PeerAnswer, cutover: u64) -> bool {
    !matches!(answer, PeerAnswer::NoAnswer(_))
        || confirmation(first, cutover, true) != Confirmation::LossAccepted
}

/// What one probe of a peer returned, distinguishing a peer-wide link or
/// transport failure from a partition-local `NoAnswer`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProbeOutcome {
    pub answer: PeerAnswer,
    pub link_failed: bool,
}

impl ProbeOutcome {
    pub(super) const fn answered(answer: PeerAnswer) -> Self {
        Self {
            answer,
            link_failed: false,
        }
    }

    pub(super) const fn link_down(reason: String) -> Self {
        Self {
            answer: PeerAnswer::NoAnswer(reason),
            link_failed: true,
        }
    }
}

/// Whether `error` indicates a peer-wide link or transport outage rather than
/// a partition-local refusal.
const fn is_link_failure(error: &LinkError) -> bool {
    matches!(
        error,
        LinkError::Unreachable | LinkError::ConnectionLost | LinkError::Timeout
    )
}

/// What the questions of one round found of each peer so far. A peer whose
/// link is down holds each question behind the check of its link until the
/// request times out, so every question to a peer waits for the first one and
/// once a link-level failure hits that peer, remaining questions reuse that
/// failure immediately without re-dialling. Partition-local refusals never
/// mark the peer down.
#[derive(Debug, Default)]
pub(super) struct AskedAgain {
    peers: RefCell<BTreeMap<String, Rc<PeerHeard>>>,
}

#[derive(Debug, Default)]
struct PeerHeard {
    /// Held by the question that finds out whether the peer answers, while
    /// no question of the round to the peer came back yet.
    finding: futures::lock::Mutex<()>,
    heard: RefCell<Heard>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Heard {
    #[default]
    Nothing,
    Answers,
    /// A link-level failure hit the peer during this round.
    LinkDown(String),
}

impl AskedAgain {
    /// Ask the peer `origin` with `question`. Once a link-level failure hits
    /// `origin` in this round, remaining questions immediately return
    /// [`PeerAnswer::NoAnswer`] with that failure reason without polling
    /// `question`.
    pub(super) async fn ask(
        &self,
        origin: &str,
        question: impl Future<Output = ProbeOutcome>,
    ) -> PeerAnswer {
        let peer = Rc::clone(
            self.peers
                .borrow_mut()
                .entry(origin.to_owned())
                .or_default(),
        );
        if let Heard::LinkDown(reason) = &*peer.heard.borrow() {
            return PeerAnswer::NoAnswer(reason.clone());
        }
        if *peer.heard.borrow() == Heard::Nothing {
            let _finding = peer.finding.lock().await;
            if let Heard::LinkDown(reason) = &*peer.heard.borrow() {
                return PeerAnswer::NoAnswer(reason.clone());
            }
            if *peer.heard.borrow() == Heard::Nothing {
                return peer.note(question.await);
            }
        }
        peer.note(question.await)
    }
}

impl PeerHeard {
    /// Note `outcome`, the result of a question of the round, and return its
    /// [`PeerAnswer`]. Only a link-level failure marks the peer down.
    fn note(&self, outcome: ProbeOutcome) -> PeerAnswer {
        let mut heard = self.heard.borrow_mut();
        if outcome.link_failed {
            if let PeerAnswer::NoAnswer(reason) = &outcome.answer {
                *heard = Heard::LinkDown(reason.clone());
            }
        } else if *heard == Heard::Nothing {
            *heard = Heard::Answers;
        }
        outcome.answer
    }
}

/// Ask the peer `origin` where it holds the shadow of `target`, and where
/// that shadow ends.
pub(super) async fn probe(links: &PeerLinks, origin: &str, target: &TailTarget) -> ProbeOutcome {
    let verified = match links.verified(origin).await {
        Ok(verified) => verified,
        Err(unusable) => return ProbeOutcome::link_down(unusable.to_string()),
    };
    let replies = match verified
        .link()
        .call_each_node(GET_SHADOW_PARTITION_CODE, |_| target.shadow.clone())
        .await
    {
        Ok(replies) => replies,
        Err(error) => {
            links.note_failure(origin, &error);
            return ProbeOutcome::link_down(error.to_string());
        }
    };
    let (answer, link_failed) = match held_of(&replies) {
        Ok(None) => (
            PeerAnswer::Holds {
                end: target.store_end,
                shadow: None,
            },
            false,
        ),
        Ok(Some(shadow)) => {
            let request = target.request(shadow, target.store_end, PROBE_COUNT);
            match verified.link().fetch_served(&request).await {
                Ok(partitions) => (
                    partitions.first().map_or_else(
                        || PeerAnswer::NoAnswer("the peer answered for no partition".to_owned()),
                        |read| answer_of_served(&replies, read, target.store_end, shadow),
                    ),
                    false,
                ),
                Err(error) => {
                    links.note_failure(origin, &error);
                    (failed(&error, target.store_end), is_link_failure(&error))
                }
            }
        }
        Err(HeldError::Link(error)) => {
            links.note_failure(origin, &error);
            (
                PeerAnswer::NoAnswer(error.to_string()),
                is_link_failure(&error),
            )
        }
        Err(error @ HeldError::Disagree) => (PeerAnswer::NoAnswer(error.to_string()), false),
    };
    if verified.is_current() {
        ProbeOutcome {
            answer,
            link_failed,
        }
    } else {
        ProbeOutcome::answered(PeerAnswer::NoAnswer(
            "the link changed its session during the read".to_owned(),
        ))
    }
}

/// One peer tracked by [`FenceRenewal`], with its own next renewal deadline
/// so an earlier probe or a transient failure on one peer does not slip its
/// renewal past [`RECOVERY_PROBE_FENCE`].
#[derive(Debug)]
struct RenewalPeer {
    origin: String,
    question: GetShadowPartitionRequest,
    confirmed_shadow: bool,
    next_at: Instant,
}

/// The questions that a recovery asks the peers again while it probes, pulls
/// tails, stores plans, and restores metadata, so that no shadow takes more
/// of the retired cluster from its bucket once the fence of the probes would
/// lapse.
#[derive(Debug, Default)]
pub(super) struct FenceRenewal {
    peers: Vec<RenewalPeer>,
}

impl FenceRenewal {
    /// An empty renewal tracker for recoveries with no linked peers yet.
    pub(super) const fn empty() -> Self {
        Self { peers: Vec::new() }
    }

    /// Record that `origin` was probed at `at` for `question`, keeping the
    /// earliest probe deadline while upgrading a `NoAnswer` question to one
    /// where the peer confirmed holding a shadow.
    pub(super) fn record_probe(
        &mut self,
        origin: &str,
        question: &GetShadowPartitionRequest,
        answer: &PeerAnswer,
        at: Instant,
    ) {
        if matches!(answer, PeerAnswer::Holds { shadow: None, .. }) {
            return;
        }
        let confirmed_shadow = !matches!(answer, PeerAnswer::NoAnswer(_));
        if let Some(peer) = self.peers.iter_mut().find(|peer| peer.origin == origin) {
            if confirmed_shadow && !peer.confirmed_shadow {
                peer.question = question.clone();
                peer.confirmed_shadow = true;
            }
            peer.next_at = peer.next_at.min(at + RENEW_AFTER);
        } else {
            self.peers.push(RenewalPeer {
                origin: origin.to_owned(),
                question: question.clone(),
                confirmed_shadow,
                next_at: at + RENEW_AFTER,
            });
        }
    }

    /// Advance every tracked peer's next renewal deadline after a full round
    /// of confirmation probes started at `at`.
    pub(super) fn mark_all_asked(&mut self, at: Instant) {
        for peer in &mut self.peers {
            peer.next_at = at + RENEW_AFTER;
        }
    }

    /// Ask each due peer its question again. A peer whose renewal succeeded on
    /// every node waits [`RENEW_AFTER`]; a peer that failed retries after
    /// [`RENEW_RETRY_AFTER`].
    pub(super) async fn keep(&mut self, links: &PeerLinks) {
        let now = Instant::now();
        self.keep_with(
            now,
            async |origin: &str, question: &GetShadowPartitionRequest| {
                let Ok(verified) = links.verified(origin).await else {
                    return false;
                };
                let asked: Result<Vec<NodeReply>, LinkError> = verified
                    .link()
                    .call_each_node(GET_SHADOW_PARTITION_CODE, |_| question.clone())
                    .await;
                match asked {
                    Ok(replies) => {
                        !replies.is_empty()
                            && replies.iter().all(|(_, reply)| {
                                matches!(
                                    reply,
                                    Ok(ShadowPartitionResponse::Held { .. }
                                        | ShadowPartitionResponse::Unsettled { .. })
                                )
                            })
                    }
                    Err(error) => {
                        links.note_failure(origin, &error);
                        false
                    }
                }
            },
        )
        .await;
    }

    pub(super) async fn keep_with(
        &mut self,
        now: Instant,
        ask: impl AsyncFn(&str, &GetShadowPartitionRequest) -> bool,
    ) {
        for peer in &mut self.peers {
            if now < peer.next_at {
                continue;
            }
            if ask(&peer.origin, &peer.question).await {
                peer.next_at = now + RENEW_AFTER;
            } else {
                peer.next_at = now + RENEW_RETRY_AFTER;
            }
        }
    }
}

/// What one node of a peer answered to the question where it holds a
/// shadow, by the node's client address.
type NodeReply = (SocketAddr, Result<ShadowPartitionResponse, LinkError>);

/// Why the nodes of a peer did not say where it holds a shadow.
#[derive(Debug, thiserror::Error)]
enum HeldError {
    #[error(transparent)]
    Link(#[from] LinkError),
    #[error("the nodes of the peer name different shadow partitions")]
    Disagree,
}

/// Where the nodes of a peer hold the shadow of a partition, from the reply
/// of each, `None` when the peer holds none. A node that names it, settled
/// or not, answers for the peer, so a node whose metadata lags cannot hide
/// it from a node that answers. The peer holds none when no node refused
/// the question and one node at least says so, also when the others could
/// not be reached: the question carries the session op of the link, the
/// highest metadata commit that the link saw of the peer, and a node whose
/// metadata is behind it refuses the question, so a node that answers
/// knows every shadow that the peer committed up to there.
///
/// # Errors
/// [`HeldError::Disagree`] when two nodes name different shadows, else the
/// error of a node that refused the question, or of one that could not be
/// reached, when no node holds the shadow.
fn held_of(replies: &[NodeReply]) -> Result<Option<ShadowPartition>, HeldError> {
    let mut held = None;
    let mut not_held = false;
    let mut unreached = None;
    let mut refused = None;
    for (_, reply) in replies {
        match reply {
            Ok(response) => match ShadowPartition::named_in(response) {
                Some(named) => {
                    if held.is_some_and(|known| known != named) {
                        return Err(HeldError::Disagree);
                    }
                    held = Some(named);
                }
                None => not_held = true,
            },
            Err(
                error @ (LinkError::Unreachable | LinkError::ConnectionLost | LinkError::Timeout),
            ) => {
                unreached = unreached.or_else(|| Some(error.clone()));
            }
            Err(error) => refused = refused.or_else(|| Some(error.clone())),
        }
    }
    if held.is_some() {
        return Ok(held);
    }
    if let Some(error) = refused {
        return Err(error.into());
    }
    if not_held {
        return Ok(None);
    }
    Err(unreached.unwrap_or(LinkError::Unreachable).into())
}

/// Why a pull gave no tail.
#[derive(Debug)]
pub(super) enum PullError {
    /// The peer gave no tail it can be trusted for.
    Peer(String),
    /// A page of the tail could not be stored.
    Store(ObjectStoreError),
}

/// Read the batches of `shadow`, the shadow of `target` in the peer
/// `origin`, from the store's end up to `end`, whole and verified, back to
/// back, and store them in the pages of `pages`, one page in memory at a
/// time, with `renewal` kept before each read. Returns the pages, which
/// hold every offset up to `end` at least.
///
/// # Errors
/// See [`PullError`]. A shadow that gives less than `end` gives no tail: it
/// held up to `end` when the probe asked, and a partition that restarts
/// below it writes other messages at offsets that shadow holds.
pub(super) async fn pull<S: ObjectStore>(
    (links, renewal): (&PeerLinks, &mut FenceRenewal),
    (origin, target): (&str, &TailTarget),
    (end, shadow): (u64, ShadowPartition),
    (store, layout): (&S, &KeyLayout),
    mut pages: TailPageWriter,
) -> Result<Vec<TailPage>, PullError> {
    let verified = links
        .verified(origin)
        .await
        .map_err(|unusable| PullError::Peer(unusable.to_string()))?;
    let mut read_at = target.store_end;
    let mut assembler = BatchAssembler::new();
    while pages.next_offset() < end {
        renewal.keep(links).await;
        let request = target.request(shadow, read_at, READ_COUNT);
        let mut partitions = verified.link().fetch(&request).await.map_err(|error| {
            links.note_failure(origin, &error);
            PullError::Peer(error.to_string())
        })?;
        let partition = partitions
            .pop()
            .ok_or_else(|| PullError::Peer("the peer answered for no partition".to_owned()))?;
        if let Err(error) = &partition.status {
            return Err(PullError::Peer(error.to_string()));
        }
        let reached_end = partition.reached_end();
        let read_to = partition.next_offset;
        let mut whole = Vec::new();
        assembler
            .push(partition, &mut whole)
            .map_err(|error| PullError::Peer(error.to_string()))?;
        for batch in whole {
            let next = pages.next_offset();
            if batch.first_offset() != next || batch.is_head_cut() {
                return Err(PullError::Peer(format!(
                    "the peer's batch starts at {}, and the tail goes on at {next}",
                    batch.first_offset()
                )));
            }
            if u64::from(target.shadow.partition_id) != batch.header().partition_id
                || carries_linked_flags(batch.bytes())
            {
                return Err(PullError::Peer(format!(
                    "the peer's batch at {next} is not one of the partition"
                )));
            }
            batch
                .verify()
                .map_err(|error| PullError::Peer(error.to_string()))?;
            pages
                .push(store, layout, batch.bytes())
                .await
                .map_err(PullError::Store)?;
        }
        if reached_end || read_to <= read_at {
            break;
        }
        read_at = read_to;
    }
    if !verified.is_current() {
        return Err(PullError::Peer(
            "the link changed its session during the read".to_owned(),
        ));
    }
    if pages.next_offset() < end {
        return Err(PullError::Peer(format!(
            "the peer's shadow gave the tail up to {}, and it held up to {end} when asked",
            pages.next_offset()
        )));
    }
    pages.finish(store, layout).await.map_err(PullError::Store)
}

/// What `read`, a read of `shadow` from `store_end` on, says of it, given
/// `replies`, what each node of the peer answered before to where it holds
/// the shadow.
///
/// A read tells where the shadow ends only when the node that served it
/// named the shadow settled first. A node names it unsettled while its copy
/// holds a batch that it prepared and did not commit, and the read of a
/// primary that holds one reports only what committed, below a batch that
/// can commit after the recovery. Earlier builds refuse to name the shadow
/// instead. What such a read took is a tail the shadow holds at least, and
/// the reason names the node and its reply.
fn answer_of_served(
    replies: &[NodeReply],
    read: &ServedPartition,
    store_end: u64,
    shadow: ShadowPartition,
) -> PeerAnswer {
    let reply = read.node.and_then(|node| {
        replies
            .iter()
            .find(|(address, _)| *address == node)
            .map(|(_, reply)| reply)
    });
    let answer = answer_of(&read.partition, store_end, shadow);
    if read.partition.status.is_err()
        || matches!(reply, Some(Ok(ShadowPartitionResponse::Held { .. })))
    {
        return answer;
    }
    let node = read
        .node
        .map_or_else(|| "of the peer".to_owned(), |node| node.to_string());
    let reply = match reply {
        Some(Ok(ShadowPartitionResponse::Unsettled { .. })) => {
            "its copy holds batches that it did not commit".to_owned()
        }
        Some(Ok(_)) => "it holds no such shadow".to_owned(),
        Some(Err(error)) => format!("its answer: {error}"),
        None => "it was not asked".to_owned(),
    };
    let reason = format!(
        "the node {node} that served the read of the shadow did not name it settled ({reply}), so \
         it may hold batches that it did not commit"
    );
    match answer {
        PeerAnswer::Holds {
            end,
            shadow: Some(held),
        } => PeerAnswer::HoldsAtLeast {
            end,
            shadow: held,
            reason,
        },
        PeerAnswer::Holds { shadow: None, .. }
        | PeerAnswer::HoldsAtLeast { .. }
        | PeerAnswer::Gap { .. }
        | PeerAnswer::NoAnswer(_) => PeerAnswer::NoAnswer(reason),
    }
}

/// What the read of one partition of `shadow` says of it from `store_end`
/// on.
fn answer_of(partition: &FetchedPartition, store_end: u64, shadow: ShadowPartition) -> PeerAnswer {
    if let Err(error) = &partition.status {
        return failed(error, store_end);
    }
    let end = partition.current_offset.saturating_add(1);
    let Some(first) = partition.batches.first() else {
        // An empty partition reports its current offset as 0, the same as
        // one that holds offset 0 only.
        let empty = store_end == 0 && partition.current_offset == 0;
        if end > store_end && !empty {
            return PeerAnswer::NoAnswer(format!(
                "the peer read nothing at {store_end}, and its shadow goes on to {}",
                partition.current_offset
            ));
        }
        return PeerAnswer::Holds {
            end: store_end,
            shadow: Some(shadow),
        };
    };
    if first.first_offset() != store_end || first.is_head_cut() {
        return PeerAnswer::Gap {
            first: first.first_offset(),
            end: end.max(first.end_offset()),
        };
    }
    PeerAnswer::Holds {
        end: end.max(store_end),
        shadow: Some(shadow),
    }
}

/// A shadow that went after the peer named it holds nothing past the
/// store's end. Any other failure leaves what it holds unknown: a
/// peer leaves out the section of a partition that cannot serve yet, or
/// that its read quota refused for now, as [`LinkError::NotRead`].
fn failed(error: &LinkError, store_end: u64) -> PeerAnswer {
    let holds_nothing = match error {
        LinkError::Rejected(refusal) => matches!(
            refusal,
            IggyError::StreamIdNotFound(_)
                | IggyError::StreamNameNotFound(_)
                | IggyError::TopicIdNotFound(..)
                | IggyError::TopicNameNotFound(..)
                | IggyError::PartitionNotFound(..)
        ),
        LinkError::Transient(_)
        | LinkError::NotCommitted
        | LinkError::NotPrimary
        | LinkError::ConnectionLost
        | LinkError::Timeout
        | LinkError::Unreachable
        | LinkError::Fenced
        | LinkError::NotRead
        | LinkError::SessionChanged
        | LinkError::Permission(_)
        | LinkError::Protocol(_)
        | LinkError::InvalidRequest(_)
        | LinkError::Settings(_) => false,
    };
    if holds_nothing {
        PeerAnswer::Holds {
            end: store_end,
            shadow: None,
        }
    } else {
        PeerAnswer::NoAnswer(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader};
    use iggy_binary_protocol::primitives::partition_history::PartitionContext;
    use peer_link::FetchedBatch;
    use server_common::iobuf::Owned;

    const STORE_END: u64 = 100;
    const SHADOW: ShadowPartition = ShadowPartition {
        stream_id: 4,
        topic_id: 2,
        incarnation: 3,
    };

    fn holds(end: u64) -> PeerAnswer {
        PeerAnswer::Holds {
            end,
            shadow: Some(SHADOW),
        }
    }

    fn no_answer() -> PeerAnswer {
        PeerAnswer::NoAnswer("unreachable".to_owned())
    }

    fn holds_at_least(end: u64) -> PeerAnswer {
        PeerAnswer::HoldsAtLeast {
            end,
            shadow: SHADOW,
            reason: "a batch waits for its commit".to_owned(),
        }
    }

    #[test]
    fn given_peers_that_all_answered_when_choosing_should_pull_from_the_longest() {
        let answers = [
            holds(120),
            holds(STORE_END),
            holds(150),
            PeerAnswer::Gap {
                first: 130,
                end: 140,
            },
        ];

        for accept_link_loss in [false, true] {
            assert_eq!(
                choose(&answers, STORE_END, accept_link_loss),
                TailChoice::Pull {
                    peer: 2,
                    end: 150,
                    loss_accepted: false
                }
            );
        }
    }

    #[test]
    fn given_peers_that_hold_equal_tails_when_choosing_should_pull_from_the_first_configured() {
        let answers = [holds(STORE_END), holds(150), holds(150)];

        assert_eq!(
            choose(&answers, STORE_END, false),
            TailChoice::Pull {
                peer: 1,
                end: 150,
                loss_accepted: false
            }
        );
    }

    #[test]
    fn given_answers_that_hold_nothing_past_the_store_when_choosing_should_take_no_tail() {
        for answers in [
            vec![holds(STORE_END)],
            vec![holds(STORE_END), holds(STORE_END)],
        ] {
            for accept_link_loss in [false, true] {
                assert_eq!(
                    choose(&answers, STORE_END, accept_link_loss),
                    TailChoice::Nothing,
                    "{answers:?}"
                );
            }
        }
    }

    #[test]
    fn given_a_peer_that_may_hold_more_when_choosing_should_wait_unless_the_operator_accepts_the_loss()
     {
        let gap_past_the_store = PeerAnswer::Gap {
            first: 300,
            end: 310,
        };
        for answers in [
            vec![],
            vec![no_answer(), no_answer()],
            vec![holds(STORE_END), no_answer()],
            vec![no_answer(), gap_past_the_store.clone()],
            vec![holds(STORE_END), gap_past_the_store],
        ] {
            assert_eq!(
                choose(&answers, STORE_END, false),
                TailChoice::Wait,
                "{answers:?}"
            );
            assert_eq!(
                choose(&answers, STORE_END, true),
                TailChoice::AcceptLoss,
                "{answers:?}"
            );
        }
    }

    #[test]
    fn given_a_tail_and_a_peer_that_may_hold_more_when_choosing_should_wait_unless_the_operator_accepts_the_loss()
     {
        for answers in [
            vec![holds(120), no_answer()],
            vec![
                holds(120),
                PeerAnswer::Gap {
                    first: 130,
                    end: 160,
                },
            ],
            vec![holds_at_least(120), holds(110)],
            vec![holds(120), holds_at_least(STORE_END)],
        ] {
            assert_eq!(
                choose(&answers, STORE_END, false),
                TailChoice::Wait,
                "{answers:?}"
            );
            assert_eq!(
                choose(&answers, STORE_END, true),
                TailChoice::Pull {
                    peer: 0,
                    end: 120,
                    loss_accepted: true
                },
                "{answers:?}"
            );
        }
    }

    #[test]
    fn given_a_renewal_of_the_probes_when_time_passes_should_ask_again_before_the_fence_lapses() {
        let asked = Instant::now();
        let mut renewal = FenceRenewal::empty();
        let question = GetShadowPartitionRequest {
            origin: "dc-a".to_owned(),
            stream_id: 1,
            topic_id: 2,
            created_revision: 7,
            origin_cluster_uid: 0xa,
            successor_cluster_uid: 0xb,
            partition_id: 0,
        };
        renewal.record_probe("dc-b", &question, &holds(STORE_END + 10), asked);
        let due = |at: Instant| renewal.peers.iter().any(|peer| at >= peer.next_at);

        assert!(!due(asked));
        assert!(!due(
            asked + RENEW_AFTER.saturating_sub(Duration::from_secs(1))
        ));
        assert!(due(asked + RENEW_AFTER));
        assert!(RENEW_AFTER + Duration::from_mins(4) < RECOVERY_PROBE_FENCE);
    }

    #[test]
    fn given_link_failures_when_judging_should_take_only_a_missing_shadow_as_an_answer() {
        let missing = LinkError::Rejected(IggyError::TopicNameNotFound(
            "payments".to_owned(),
            "__shadow_a_orders".to_owned(),
        ));
        assert_eq!(
            failed(&missing, STORE_END),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: None
            }
        );
        for error in [
            LinkError::NotRead,
            LinkError::Unreachable,
            LinkError::Timeout,
            LinkError::Transient(IggyError::TransientNotAccepted),
            LinkError::Permission(IggyError::Unauthorized),
            LinkError::Rejected(IggyError::InvalidCommand),
        ] {
            assert!(
                matches!(failed(&error, STORE_END), PeerAnswer::NoAnswer(_)),
                "{error}"
            );
        }
    }

    #[test]
    fn given_a_read_that_took_nothing_when_judging_should_answer_only_for_a_shadow_that_ends_below()
    {
        let read = |current_offset: u64| FetchedPartition {
            partition_id: 1,
            status: Ok(()),
            current_offset,
            next_offset: STORE_END,
            messages_count: 0,
            context: PartitionContext::default(),
            batches: Vec::new(),
        };

        assert_eq!(
            answer_of(&read(STORE_END - 1), STORE_END, SHADOW),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: Some(SHADOW)
            }
        );
        assert!(matches!(
            answer_of(&read(STORE_END + 5), STORE_END, SHADOW),
            PeerAnswer::NoAnswer(_)
        ));
        assert_eq!(
            answer_of(&read(0), 0, SHADOW),
            PeerAnswer::Holds {
                end: 0,
                shadow: Some(SHADOW)
            }
        );
    }

    /// One batch record of `count` messages from `base_offset`, with the
    /// layout a read returns and no checksum.
    fn batch(base_offset: u64, count: u32) -> FetchedBatch {
        let mut blob = Vec::new();
        for delta in 0..count {
            let mut frame = vec![0_u8; BATCH_MESSAGE_HEADER_SIZE];
            frame[8..24].copy_from_slice(&u128::from(base_offset + u64::from(delta)).to_le_bytes());
            frame[24..28].copy_from_slice(&delta.to_le_bytes());
            frame[36..40].copy_from_slice(&1_u32.to_le_bytes());
            frame.push(b'm');
            blob.extend_from_slice(&frame);
        }
        let mut header = BatchHeader::new(
            1,
            1_000,
            u64::try_from(BATCH_HEADER_SIZE + blob.len()).unwrap(),
            count,
        );
        header.base_offset = base_offset;
        let mut record = vec![0_u8; BATCH_HEADER_SIZE];
        header.encode_into(&mut record);
        record.extend_from_slice(&blob);
        let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
        buffer.extend_from_slice(&record);
        FetchedBatch::from_buffer(buffer).unwrap()
    }

    #[test]
    fn given_a_read_at_a_node_that_did_not_name_the_shadow_when_judging_should_take_what_it_committed_only_with_the_loss_accepted()
     {
        // The primary of the shadow committed up to 110 and holds the
        // batches from 110 up to 120 prepared. It refuses to say where it
        // holds the shadow while they wait, and a backup names it.
        let held = ShadowPartitionResponse::Held {
            stream_id: SHADOW.stream_id,
            topic_id: SHADOW.topic_id,
            incarnation: SHADOW.incarnation,
        };
        let primary = SocketAddr::from(([127, 0, 0, 1], 1));
        let backup = SocketAddr::from(([127, 0, 0, 1], 2));
        let replies = [
            (
                primary,
                Err(LinkError::Transient(IggyError::TransientNotAccepted)),
            ),
            (backup, Ok(held)),
        ];
        let read = |node| ServedPartition {
            partition: FetchedPartition {
                partition_id: 1,
                status: Ok(()),
                current_offset: 109,
                next_offset: 110,
                messages_count: 10,
                context: PartitionContext::default(),
                batches: vec![batch(STORE_END, 10)],
            },
            node: Some(node),
        };

        let at_primary = answer_of_served(&replies, &read(primary), STORE_END, SHADOW);
        let PeerAnswer::HoldsAtLeast {
            end,
            shadow,
            reason,
        } = &at_primary
        else {
            panic!("{at_primary:?}");
        };
        assert_eq!((*end, *shadow), (110, SHADOW));
        let refusal = LinkError::Transient(IggyError::TransientNotAccepted).to_string();
        assert!(
            reason.contains(&primary.to_string()) && reason.contains(&refusal),
            "{reason}"
        );
        assert_eq!(
            choose(std::slice::from_ref(&at_primary), STORE_END, false),
            TailChoice::Wait
        );
        assert_eq!(
            choose(std::slice::from_ref(&at_primary), STORE_END, true),
            TailChoice::Pull {
                peer: 0,
                end: 110,
                loss_accepted: true
            }
        );
        assert_eq!(
            confirmation(&at_primary, 110, true),
            Confirmation::LossAccepted
        );
        assert_eq!(confirmation(&at_primary, 110, false), Confirmation::Moved);

        let named = [(primary, Ok(held)), (backup, Ok(held))];
        assert_eq!(
            answer_of_served(&named, &read(primary), STORE_END, SHADOW),
            holds(110)
        );
    }

    #[test]
    fn given_answers_after_the_tail_was_taken_when_confirming_should_refuse_a_shadow_past_the_cutover()
     {
        let cutover = 150;
        let gap = |end| PeerAnswer::Gap { first: 120, end };
        for accept_link_loss in [false, true] {
            for settled in [holds(cutover), holds(STORE_END), gap(cutover)] {
                assert_eq!(
                    confirmation(&settled, cutover, accept_link_loss),
                    Confirmation::Holds,
                    "{settled:?}"
                );
            }
            for past_the_cutover in [holds(cutover + 1), holds_at_least(cutover + 1)] {
                assert_eq!(
                    confirmation(&past_the_cutover, cutover, accept_link_loss),
                    Confirmation::Moved,
                    "{past_the_cutover:?}"
                );
            }
        }
        for unsettled in [gap(cutover + 1), no_answer(), holds_at_least(cutover)] {
            assert_eq!(
                confirmation(&unsettled, cutover, false),
                Confirmation::Moved,
                "{unsettled:?}"
            );
            assert_eq!(
                confirmation(&unsettled, cutover, true),
                Confirmation::LossAccepted,
                "{unsettled:?}"
            );
        }
    }

    #[test]
    fn given_the_answers_that_a_choice_went_on_with_when_the_peers_give_them_again_should_confirm_its_cutover()
     {
        let gap_past_the_tail = PeerAnswer::Gap {
            first: 130,
            end: 160,
        };
        for (answers, accept_link_loss) in [
            (vec![holds(120), holds(STORE_END)], false),
            (vec![holds(120), gap_past_the_tail.clone()], true),
            (vec![holds(120), no_answer()], true),
            (vec![holds(STORE_END), gap_past_the_tail.clone()], true),
            (vec![no_answer(), gap_past_the_tail], true),
            (vec![holds_at_least(120), holds(110)], true),
            (vec![holds(120), holds_at_least(110)], true),
        ] {
            let cutover = match choose(&answers, STORE_END, accept_link_loss) {
                TailChoice::Pull { end, .. } => end,
                TailChoice::Nothing | TailChoice::AcceptLoss => STORE_END,
                TailChoice::Wait => panic!("the choice of {answers:?} waits"),
            };
            for answer in &answers {
                assert_ne!(
                    confirmation(answer, cutover, accept_link_loss),
                    Confirmation::Moved,
                    "{answer:?} of {answers:?} at the cutover {cutover}"
                );
            }
        }
    }

    #[test]
    fn given_the_replies_of_each_node_when_combining_should_take_a_held_shadow_and_settle_on_none_only_without_a_refusal()
     {
        let node = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let refused = || Err(LinkError::Transient(IggyError::TransientNotAccepted));

        let lagging = held_of(&[
            (node(1), Ok(ShadowPartitionResponse::NotHeld)),
            (node(2), refused()),
            (node(3), Ok(held(SHADOW))),
        ]);
        let unsettled_and_held = held_of(&[
            (node(1), Ok(unsettled(SHADOW))),
            (node(2), Ok(held(SHADOW))),
        ]);
        let held_nowhere = held_of(&[
            (node(1), Ok(ShadowPartitionResponse::NotHeld)),
            (node(2), Err(LinkError::Unreachable)),
        ]);
        let unsure = held_of(&[
            (node(1), Ok(ShadowPartitionResponse::NotHeld)),
            (node(2), refused()),
        ]);
        let unreached = held_of(&[(node(1), Err(LinkError::Timeout))]);
        let other = ShadowPartition {
            incarnation: SHADOW.incarnation + 1,
            ..SHADOW
        };
        let disagree = held_of(&[(node(1), Ok(held(SHADOW))), (node(2), Ok(held(other)))]);
        let disagree_unsettled =
            held_of(&[(node(1), Ok(unsettled(other))), (node(2), Ok(held(SHADOW)))]);

        assert_eq!(lagging.unwrap(), Some(SHADOW));
        assert_eq!(unsettled_and_held.unwrap(), Some(SHADOW));
        assert_eq!(held_nowhere.unwrap(), None);
        assert!(matches!(
            unsure,
            Err(HeldError::Link(LinkError::Transient(_)))
        ));
        assert!(matches!(
            unreached,
            Err(HeldError::Link(LinkError::Timeout))
        ));
        assert!(matches!(disagree, Err(HeldError::Disagree)));
        assert!(matches!(disagree_unsettled, Err(HeldError::Disagree)));
    }

    const fn held(shadow: ShadowPartition) -> ShadowPartitionResponse {
        ShadowPartitionResponse::Held {
            stream_id: shadow.stream_id,
            topic_id: shadow.topic_id,
            incarnation: shadow.incarnation,
        }
    }

    const fn unsettled(shadow: ShadowPartition) -> ShadowPartitionResponse {
        ShadowPartitionResponse::Unsettled {
            stream_id: shadow.stream_id,
            topic_id: shadow.topic_id,
            incarnation: shadow.incarnation,
        }
    }

    /// A read served by `node` of a shadow that committed 10 messages past
    /// the store, up to 110, exclusive.
    fn committed_read(node: SocketAddr) -> ServedPartition {
        ServedPartition {
            partition: FetchedPartition {
                partition_id: 1,
                status: Ok(()),
                current_offset: 109,
                next_offset: 110,
                messages_count: 10,
                context: PartitionContext::default(),
                batches: vec![batch(STORE_END, 10)],
            },
            node: Some(node),
        }
    }

    #[test]
    fn given_only_the_primary_answering_while_it_holds_an_uncommitted_batch_when_probing_should_keep_the_committed_tail_with_the_loss_accepted()
     {
        // The primary of the shadow committed up to 110 and holds the batch
        // from 110 on prepared. Its backups do not answer.
        let primary = SocketAddr::from(([127, 0, 0, 1], 1));
        let replies = [
            (primary, Ok(unsettled(SHADOW))),
            (
                SocketAddr::from(([127, 0, 0, 1], 2)),
                Err(LinkError::Unreachable),
            ),
            (
                SocketAddr::from(([127, 0, 0, 1], 3)),
                Err(LinkError::Timeout),
            ),
        ];

        let shadow = held_of(&replies)
            .unwrap()
            .expect("the primary names the shadow");
        let answer = answer_of_served(&replies, &committed_read(primary), STORE_END, shadow);

        let PeerAnswer::HoldsAtLeast { end, reason, .. } = &answer else {
            panic!("{answer:?}");
        };
        assert_eq!(*end, 110);
        assert!(
            reason.contains(&primary.to_string()) && reason.contains("did not commit"),
            "{reason}"
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, true),
            TailChoice::Pull {
                peer: 0,
                end: 110,
                loss_accepted: true
            }
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, false),
            TailChoice::Wait
        );
        assert_eq!(confirmation(&answer, 110, true), Confirmation::LossAccepted);
    }

    #[test]
    fn given_only_the_primary_of_an_older_peer_refusing_while_it_holds_an_uncommitted_batch_when_probing_should_give_no_answer()
     {
        // An earlier build of revision 34 refuses with 58 instead.
        let replies = [
            (
                SocketAddr::from(([127, 0, 0, 1], 1)),
                Err(LinkError::Transient(IggyError::TransientNotAccepted)),
            ),
            (
                SocketAddr::from(([127, 0, 0, 1], 2)),
                Err(LinkError::Unreachable),
            ),
        ];

        assert!(matches!(
            held_of(&replies),
            Err(HeldError::Link(LinkError::Transient(_)))
        ));
        let answers = [no_answer()];
        assert_eq!(choose(&answers, STORE_END, false), TailChoice::Wait);
        assert_eq!(choose(&answers, STORE_END, true), TailChoice::AcceptLoss);
    }
}
