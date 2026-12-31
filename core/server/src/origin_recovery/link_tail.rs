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
//! cutover since stops the attempt. So a shadow that holds nothing past the
//! store's end holds nothing more even while the store lists segments past
//! it that the recovery does not take, once every node of its peer is known
//! to stop taking them, see [`holds_nothing_past`].
//!
//! A read tells only what the shadow committed, and a batch its primary
//! prepared can commit after the recovery. A node whose copy holds such a
//! batch names the shadow as unsettled, so the end of a read at a node that
//! did not name it settled is only where the shadow ends at least, see
//! [`answer_of_served`]. The recovery still reads what such a copy
//! committed, which can be the only copy of the tail.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use iggy_binary_protocol::codes::GET_SHADOW_PARTITION_CODE;
use iggy_binary_protocol::linked::carries_linked_flags;
use iggy_binary_protocol::requests::partitions::GetShadowPartitionRequest;
use iggy_binary_protocol::responses::partitions::ShadowPartitionResponse;
use iggy_binary_protocol::{WireConsumer, WireIdentifier};
use iggy_common::IggyError;
use iggy_object_store::{KeyLayout, ObjectPrefix, ObjectStore, ObjectStoreError};
use partitions::{TailPage, TailPageWriter};
use peer_link::{
    AssembleError, BatchAssembler, FetchRequest, FetchStart, FetchTarget, FetchedPartition,
    LinkError, ServedPartition,
};
use shard::peer_links::PeerLinks;
use shard::peers::RECOVERY_PROBE_FENCE;
use tracing::warn;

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
/// How long a recovery takes a peer's copy as broken where a pull found it
/// broken, see [`BrokenCopies`]. A copy can come back whole without another
/// sign, as when a replica of the peer whose copy is whole takes over the
/// shadow partition, so the attempt after this long pulls again.
const BREAK_MEMORY: Duration = Duration::from_mins(5);

/// The partition of a retired `geo_link` topic whose tail a recovery reads.
#[derive(Debug, Clone)]
pub(super) struct TailTarget {
    /// The partition as the retired cluster wrote it, which names its shadow
    /// in every peer.
    pub shadow: GetShadowPartitionRequest,
    /// Where the tail starts.
    pub store_end: u64,
    /// Whether the walk of the store's segments stopped before a segment
    /// that the store still lists, see `StoreWalk::stopped_at`: the store
    /// holds segments past `store_end` that the recovery does not take.
    pub walk_stopped: bool,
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
    /// The shadow holds offsets past the store's end, up to `end`, exclusive,
    /// but its copy breaks at the batch that starts at `first`: that batch
    /// does not go on from the store's end or from the batch before it, or
    /// cannot be taken. So it gives no tail, not even the part below `first`.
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

    /// This answer once a pull found the copy of its shadow broken at
    /// `first`, where the shadow held up to `end`: a gap, see
    /// [`PullError::Break`]. A shadow that may hold batches that commit past
    /// `end` gives no answer instead, since a gap up to `end` would settle
    /// the partition at a cutover those batches can pass, see
    /// [`Self::HoldsAtLeast`].
    fn broken_at(self, first: u64, end: u64) -> Self {
        match self {
            Self::HoldsAtLeast { reason, .. } => Self::NoAnswer(format!(
                "its shadow's copy breaks at {first} and gives no tail, and {reason}"
            )),
            Self::Holds { .. } | Self::Gap { .. } | Self::NoAnswer(_) => Self::Gap { first, end },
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

/// [`choose`] once the pull from the peer at index `peer` of `peers`, which
/// held up to `end` when the probe asked, found its copy broken at `first`:
/// that peer holds a gap, see [`PeerAnswer::broken_at`].
pub(super) fn choose_after_break(
    peers: &mut [(String, PeerAnswer)],
    (peer, first, end): (usize, u64, u64),
    store_end: u64,
    accept_link_loss: bool,
) -> TailChoice {
    peers[peer].1 = peers[peer].1.clone().broken_at(first, end);
    let answers: Vec<PeerAnswer> = peers.iter().map(|(_, answer)| answer.clone()).collect();
    choose(&answers, store_end, accept_link_loss)
}

/// Where the pulls of earlier attempts found the copy of a peer's shadow
/// broken, see [`PullError::Break`]. The probe reads only the start of a
/// shadow, so it judges such a copy whole again, and a recovery that waits
/// runs again at every check. Without it each attempt would read the shadow
/// up to the same break and store it in pages, only to delete them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct BrokenCopies {
    breaks: HashMap<(ObjectPrefix, String), KnownBreak>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KnownBreak {
    shadow: ShadowPartition,
    store_end: u64,
    first: u64,
    found_at: Instant,
}

impl BrokenCopies {
    /// The pull of `shadow`, the shadow of `prefix` in the peer `origin`,
    /// from `store_end` found its copy broken at `first`, at `now`.
    pub(super) fn note(
        &mut self,
        (prefix, origin): (ObjectPrefix, &str),
        shadow: ShadowPartition,
        (store_end, first): (u64, u64),
        now: Instant,
    ) {
        let _: Option<KnownBreak> = self.breaks.insert(
            (prefix, origin.to_owned()),
            KnownBreak {
                shadow,
                store_end,
                first,
                found_at: now,
            },
        );
    }

    /// `answer`, what the peer `origin` answered at `now` of its shadow of
    /// `prefix` past `store_end`, as a gap where a pull found that copy
    /// broken less than [`BREAK_MEMORY`] before, see
    /// [`PeerAnswer::broken_at`]. A break is forgotten once the peer answers
    /// for another shadow or incarnation, once the shadow ends at or below
    /// it, and once the store ends elsewhere, since the copy a pull reads may
    /// be whole then.
    pub(super) fn judge(
        &mut self,
        (prefix, origin): (ObjectPrefix, &str),
        store_end: u64,
        answer: PeerAnswer,
        now: Instant,
    ) -> PeerAnswer {
        let Some((end, shadow)) = answer.tail() else {
            return answer;
        };
        let key = (prefix, origin.to_owned());
        let Some(known) = self.breaks.get(&key).copied() else {
            return answer;
        };
        if known.shadow == shadow
            && known.store_end == store_end
            && known.first < end
            && now.saturating_duration_since(known.found_at) < BREAK_MEMORY
        {
            return answer.broken_at(known.first, end);
        }
        let _: Option<KnownBreak> = self.breaks.remove(&key);
        answer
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
                        |read| answer_of_served(&replies, read, target, shadow),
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
    /// The peer gave no tail it can be trusted for now. A later pull may.
    Peer(String),
    /// The shadow's copy breaks at `first`: the batch there does not go on
    /// from the store's end or the batch before it, is not a whole,
    /// verified batch of the partition, or the peer refuses for good to read
    /// it, see [`refuses_for_good`]. Every pull of the shadow stops there, so
    /// the peer gives no tail, see [`PeerAnswer::Gap`]. The probe reads only
    /// the start of the shadow, so only the pull finds a break further on.
    Break { first: u64 },
    /// A page of the tail could not be stored.
    Store(ObjectStoreError),
}

/// Read the batches of `shadow`, the shadow of `target` in the peer
/// `origin`, from the store's end up to `end`, whole and verified, back to
/// back, and store them in the pages of `pages`, one page in memory at a
/// time, with `renewal` kept before each read. Returns the pages, which
/// hold every offset up to `end` at least. A pull that gives no tail
/// deletes the pages it stored.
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
    pages: TailPageWriter,
) -> Result<Vec<TailPage>, PullError> {
    let verified = links
        .verified(origin)
        .await
        .map_err(|unusable| PullError::Peer(unusable.to_string()))?;
    let verified = &verified;
    // Batches that came in another session than the checked one may come
    // from another cluster, so a read is checked before its batches are
    // stored.
    let fetch = async |request: FetchRequest| {
        renewal.keep(links).await;
        let partitions = verified.link().fetch(&request).await.map_err(|error| {
            links.note_failure(origin, &error);
            PullError::Peer(error.to_string())
        })?;
        if verified.is_current() {
            Ok(partitions)
        } else {
            Err(PullError::Peer(
                "the link changed its session during the read".to_owned(),
            ))
        }
    };
    take_tail(fetch, (target, end, shadow), (store, layout), pages).await
}

/// [`pull`] with the reads of `fetch`.
async fn take_tail<S, F>(
    mut fetch: F,
    (target, end, shadow): (&TailTarget, u64, ShadowPartition),
    (store, layout): (&S, &KeyLayout),
    mut pages: TailPageWriter,
) -> Result<Vec<TailPage>, PullError>
where
    S: ObjectStore,
    F: AsyncFnMut(FetchRequest) -> Result<Vec<FetchedPartition>, PullError>,
{
    let taken = async {
        let mut read_at = target.store_end;
        let mut assembler = BatchAssembler::new();
        while pages.next_offset() < end {
            let mut partitions = fetch(target.request(shadow, read_at, READ_COUNT)).await?;
            let partition = partitions
                .pop()
                .ok_or_else(|| PullError::Peer("the peer answered for no partition".to_owned()))?;
            if let Err(error) = &partition.status {
                if refuses_for_good(error) {
                    return Err(PullError::Break {
                        first: pages.next_offset(),
                    });
                }
                return Err(PullError::Peer(error.to_string()));
            }
            let reached_end = partition.reached_end();
            let read_to = partition.next_offset;
            let mut whole = Vec::new();
            let held_from = pages.next_offset();
            assembler
                .push(partition, &mut whole)
                .map_err(|error| match error {
                    // The record after the held one does not go on from it.
                    // The shadow appends whole batches only, so the rest of a
                    // cut batch always follows.
                    AssembleError::Discontinuity { found, .. } => PullError::Break { first: found },
                    AssembleError::Join(_) => PullError::Break { first: held_from },
                    // The peer's end moved back below the batch it cut, as a
                    // shadow restored from a backup does. That is no break of
                    // the copy, and a later pull may find the batch whole.
                    error @ AssembleError::EndReachedWhileHeld { .. } => {
                        PullError::Peer(error.to_string())
                    }
                })?;
            for batch in whole {
                let next = pages.next_offset();
                // Checked first: a damaged header names offsets it never held.
                if batch.verify().is_err()
                    || u64::from(target.shadow.partition_id) != batch.header().partition_id
                    || carries_linked_flags(batch.bytes())
                {
                    return Err(PullError::Break { first: next });
                }
                if batch.first_offset() != next || batch.is_head_cut() {
                    return Err(PullError::Break {
                        first: batch.first_offset(),
                    });
                }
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
        if pages.next_offset() < end {
            return Err(PullError::Peer(format!(
                "the peer's shadow gave the tail up to {}, and it held up to {end} when asked",
                pages.next_offset()
            )));
        }
        pages.finish(store, layout).await.map_err(PullError::Store)
    }
    .await;
    match taken {
        Ok(tail) => Ok(tail),
        Err(error) => {
            if let Err(failed) = pages.discard(store, layout).await {
                warn!(
                    error = %failed,
                    "the tail pages of a pull that gave no tail could not all be deleted"
                );
            }
            Err(error)
        }
    }
}

/// Whether the peer refused a read with an error that every later read
/// from the same offset gets too: the batch there is damaged on its disk, or
/// its object store refuses it for a reason no retry changes. A peer serves
/// what it read before such a batch, so the read that starts at it fails.
/// That read may start inside the batch the pull holds back, so the copy is
/// whole only up to the pages' end.
const fn refuses_for_good(error: &LinkError) -> bool {
    matches!(
        error,
        LinkError::Rejected(IggyError::CannotReadMessage | IggyError::TieredReadFailed)
    )
}

/// What `read`, a read of `shadow` from the store's end of `target` on,
/// says of it, given
/// `replies`, what each node of the peer answered before to where it holds
/// the shadow. The replies also tell whether every node of the peer stopped
/// taking the retired cluster's segments from its bucket, see [`Fence`].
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
    target: &TailTarget,
    shadow: ShadowPartition,
) -> PeerAnswer {
    let reply = read.node.and_then(|node| {
        replies
            .iter()
            .find(|(address, _)| *address == node)
            .map(|(_, reply)| reply)
    });
    let answer = answer_of(&read.partition, target, shadow, Fence::of(replies));
    if matches!(&read.partition.status, Err(error) if !matches!(error, LinkError::NotRead))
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
/// on. The probe's read holds only the start of the shadow, see
/// [`PROBE_COUNT`], so a copy that breaks past it answers
/// [`PeerAnswer::Holds`] here, and the pull finds the break, see
/// [`PullError::Break`]. `fence` tells whether every node of the peer
/// stopped taking the retired cluster's segments from its bucket, see
/// [`holds_nothing_past`].
fn answer_of(
    partition: &FetchedPartition,
    target: &TailTarget,
    shadow: ShadowPartition,
    fence: Fence,
) -> PeerAnswer {
    let store_end = target.store_end;
    if let Err(error) = &partition.status {
        // The recovery's read is a non-waiting read named by offset, alone
        // in its request. A peer leaves the section of such a read out of
        // its reply only when its partition, serving, holds no committed
        // message at the start, so the shadow ends at the store's end. A
        // partition that cannot serve answers with an error section, and a
        // read the quota refused fails the whole request, which the link
        // gives every partition as a transient error.
        if matches!(error, LinkError::NotRead) {
            return holds_nothing_past(target, shadow, fence);
        }
        return failed(error, store_end);
    }
    let end = partition.current_offset.saturating_add(1);
    if partition.batches.is_empty() {
        // An empty partition reports its current offset as 0, the same as
        // one that holds offset 0 only.
        let empty = store_end == 0 && partition.current_offset == 0;
        if end > store_end && !empty {
            return PeerAnswer::NoAnswer(format!(
                "the peer read nothing at {store_end}, and its shadow goes on to {}",
                partition.current_offset
            ));
        }
        return holds_nothing_past(target, shadow, fence);
    }
    // The read gives the shadow's batches from the store's end in order. The
    // recovery can take them only while they continue the log from the
    // store's end without a gap. A shadow whose first batch is above the
    // store's end, or whose copy breaks further on, holds offsets the
    // recovery cannot take as a tail: a restart below them would write other
    // messages at offsets that shadow already took, so the recovery waits or
    // the operator accepts the loss, see `choose`.
    let mut contiguous = store_end;
    for batch in &partition.batches {
        // Checked first: a damaged header names offsets it never held, and
        // a gap that ends past a whole copy of another peer would hold the
        // recovery back from pulling it.
        if batch.verify().is_err() {
            return PeerAnswer::Gap {
                first: contiguous,
                end: end.max(store_end),
            };
        }
        if batch.first_offset() != contiguous || batch.is_head_cut() {
            return PeerAnswer::Gap {
                first: batch.first_offset(),
                end: end.max(batch.end_offset()),
            };
        }
        contiguous = batch.end_offset();
    }
    PeerAnswer::Holds {
        end: end.max(store_end),
        shadow: Some(shadow),
    }
}

/// What a peer answers whose shadow holds nothing past the store's end of
/// `target`: a lost section of the probe's read, or a read that found
/// nothing there.
///
/// After a walk that stopped early, see [`TailTarget::walk_stopped`], the
/// store lists segments past `store_end` that the recovery does not take. A
/// node of the peer that reads the retired cluster's store could take them
/// into the shadow until this cluster replaces the store's identity, and a
/// partition that restarts at `store_end` would then write other messages at
/// offsets that shadow took. Such a shadow holds nothing more when `fence`
/// tells that every node of the peer stopped taking them, see [`Fence::Up`].
/// The round before the recovery stores its record asks again, which starts
/// the stop again at every node when the peer's answer holds nothing past
/// the store's end once more, and a shadow that took them meanwhile ends
/// past the cutover there, see [`confirmation`]. A peer whose nodes are not
/// known to stop gives no answer.
fn holds_nothing_past(target: &TailTarget, shadow: ShadowPartition, fence: Fence) -> PeerAnswer {
    let store_end = target.store_end;
    if target.walk_stopped
        && let Some(doubt) = fence.doubt()
    {
        return PeerAnswer::NoAnswer(format!(
            "its shadow holds nothing past {store_end}, and the store lists segments past it that \
             the recovery does not take, which {doubt}"
        ));
    }
    PeerAnswer::Holds {
        end: store_end,
        shadow: Some(shadow),
    }
}

/// Whether every node of a peer stopped taking the retired cluster's
/// segments from its bucket when it heard the question of a round, see
/// [`RECOVERY_PROBE_FENCE`]. A node stops once its metadata names the
/// shadow, before it answers. The node that leads the shadow partition takes
/// them, and any node can lead it after a failover, so every node must stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fence {
    /// Every node that the peer's roster lists named the shadow, and one at
    /// least named it unsettled, as a backup does. Only a build that stops
    /// names a shadow unsettled, and the nodes of a cluster replicate only
    /// with the same release and wire revision, so every node stopped.
    Up,
    /// A node did not name the shadow: it could not be reached, refused the
    /// question, or holds no shadow yet, so it may not have heard it.
    Unheard,
    /// Every node named the shadow settled. A peer that runs one node does
    /// so while its copy holds no batch that it did not commit, and so does
    /// every node of a build that does not stop, so the build is not known.
    Unproven,
}

impl Fence {
    /// What `replies`, the answer of each node of a peer to where it holds
    /// a shadow, tell of the stop.
    fn of(replies: &[NodeReply]) -> Self {
        if replies.is_empty() {
            return Self::Unheard;
        }
        let mut unsettled = false;
        for (_, reply) in replies {
            match reply {
                Ok(ShadowPartitionResponse::Held { .. }) => {}
                Ok(ShadowPartitionResponse::Unsettled { .. }) => unsettled = true,
                Ok(ShadowPartitionResponse::NotHeld) | Err(_) => return Self::Unheard,
            }
        }
        if unsettled { Self::Up } else { Self::Unproven }
    }

    /// Who may still take the segments from the store, as the end of a
    /// sentence, `None` when every node stopped.
    const fn doubt(self) -> Option<&'static str> {
        match self {
            Self::Up => None,
            Self::Unheard => Some(
                "a node of the peer that did not name the shadow may still take from the store",
            ),
            Self::Unproven => Some(
                "the peer may still take from the store, since no node named the shadow unsettled \
                 to show that its build stops taking them when asked",
            ),
        }
    }
}

/// A shadow that went after the peer named it holds nothing past the
/// store's end. Any other failure leaves what it holds unknown: one of the
/// whole read, as a request the link could not send or the peer refused,
/// which the link also gives as the status of its partition, or an error
/// section of the partition. [`answer_of`] takes a lost section,
/// [`LinkError::NotRead`], as the shadow ending at the store's end before
/// it calls this, see [`holds_nothing_past`].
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
    use futures::executor::block_on;
    use iggy_binary_protocol::batch::{
        BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, calculate_batch_checksum,
    };
    use iggy_binary_protocol::primitives::partition_history::PartitionContext;
    use iggy_common::calculate_checksum;
    use iggy_object_store::{
        DeleteOutcome, ListPage, ListRequest, MemoryStore, ObjectMeta, ObjectPrefix, ObjectRange,
        PutBody, PutOptions, PutOutcome,
    };
    use partitions::LINK_RECOVERY_TAIL_PAGE_BYTES;
    use peer_link::FetchedBatch;
    use server_common::iobuf::Owned;
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;
    use std::ops::Range;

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

    /// The partition whose tail the pulls of these tests take.
    const PREFIX: ObjectPrefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 1,
        partition_id: 0,
        created_revision: 9,
    };

    fn target() -> TailTarget {
        TailTarget {
            shadow: GetShadowPartitionRequest {
                origin: "dc-a".to_owned(),
                stream_id: PREFIX.stream_id,
                topic_id: PREFIX.topic_id,
                created_revision: PREFIX.created_revision,
                origin_cluster_uid: 0x0a0a,
                successor_cluster_uid: 0x0b0b,
                partition_id: 0,
            },
            store_end: STORE_END,
            walk_stopped: false,
        }
    }

    /// Pull the tail up to `end` into `store`, in pages of at most
    /// `page_bytes`, each read answered by the next of `replies`. Also
    /// returns where each read started.
    fn pull_from<S: ObjectStore>(
        replies: Vec<FetchedPartition>,
        end: u64,
        (store, page_bytes): (&S, usize),
    ) -> (Result<Vec<TailPage>, PullError>, Vec<u64>) {
        let replies = RefCell::new(VecDeque::from(replies));
        let starts = RefCell::new(Vec::new());
        let fetch = |request: FetchRequest| {
            if let FetchStart::Offset(start) = request.targets[0].start {
                starts.borrow_mut().push(start);
            }
            let reply = replies.borrow_mut().pop_front();
            async move {
                reply
                    .map(|reply| vec![reply])
                    .ok_or_else(|| PullError::Peer("no reply is left".to_owned()))
            }
        };
        let layout = KeyLayout::new("iggy").unwrap();
        let pages =
            TailPageWriter::new((0x0b0b, 0x0c0c), PREFIX, STORE_END).with_page_bytes(page_bytes);
        let pulled = block_on(take_tail(
            fetch,
            (&target(), end, SHADOW),
            (store, &layout),
            pages,
        ));
        (pulled, starts.into_inner())
    }

    /// A [`MemoryStore`] that counts its puts. From the put numbered
    /// `lost_from` on, it stores the object and answers an error, as a put
    /// whose answer the connection lost.
    struct LostPutAnswers {
        store: MemoryStore,
        puts: Cell<usize>,
        lost_from: usize,
    }

    impl LostPutAnswers {
        fn from_put(lost_from: usize) -> Self {
            Self {
                store: MemoryStore::new(),
                puts: Cell::new(0),
                lost_from,
            }
        }
    }

    impl ObjectStore for LostPutAnswers {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            let put = self.puts.get();
            self.puts.set(put + 1);
            let outcome = self.store.put(key, body, options).await?;
            if put >= self.lost_from {
                return Err(ObjectStoreError::Transport(
                    "the answer of the put was lost".to_owned(),
                ));
            }
            Ok(outcome)
        }

        fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> impl Future<Output = Result<ObjectRange, ObjectStoreError>> {
            self.store.get_range(key, range)
        }

        fn head(&self, key: &str) -> impl Future<Output = Result<ObjectMeta, ObjectStoreError>> {
            self.store.head(key)
        }

        fn delete(
            &self,
            keys: &[String],
        ) -> impl Future<Output = Result<DeleteOutcome, ObjectStoreError>> {
            self.store.delete(keys)
        }

        fn list(
            &self,
            request: &ListRequest<'_>,
        ) -> impl Future<Output = Result<ListPage, ObjectStoreError>> {
            self.store.list(request)
        }
    }

    /// A read reply that holds `batches` and goes on at `next_offset`, of a
    /// partition whose last committed offset is `current_offset`.
    fn reply(
        batches: Vec<FetchedBatch>,
        current_offset: u64,
        next_offset: u64,
    ) -> FetchedPartition {
        FetchedPartition {
            next_offset,
            ..read_with(batches, current_offset)
        }
    }

    /// [`whole_batch`] with a changed byte in its last message.
    fn damaged_batch(base_offset: u64, count: u32) -> FetchedBatch {
        let mut buffer = whole_batch(base_offset, count).into_buffer();
        let bytes = buffer.as_mut_slice();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        FetchedBatch::from_buffer(buffer).unwrap()
    }

    /// [`whole_batch`] whose header names `claimed` as its base offset, so
    /// it no longer matches its checksum.
    fn misplaced_batch(base_offset: u64, count: u32, claimed: u64) -> FetchedBatch {
        let batch = whole_batch(base_offset, count);
        let mut header = *batch.header();
        header.base_offset = claimed;
        let mut buffer = batch.into_buffer();
        header.encode_into(&mut buffer.as_mut_slice()[FetchedBatch::HEADER_ROOM..]);
        FetchedBatch::from_buffer(buffer).unwrap()
    }

    /// One whole batch record of `count` messages from `base_offset`.
    fn whole_batch(base_offset: u64, count: u32) -> FetchedBatch {
        let mut blob = Vec::new();
        for delta in 0..count {
            let payload = format!("message {}", base_offset + u64::from(delta));
            let mut frame = vec![0_u8; BATCH_MESSAGE_HEADER_SIZE];
            frame[8..24].copy_from_slice(&u128::from(base_offset + u64::from(delta)).to_le_bytes());
            frame[24..28].copy_from_slice(&delta.to_le_bytes());
            frame[28..32].copy_from_slice(&(delta * 10).to_le_bytes());
            frame[36..40].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
            frame.extend_from_slice(payload.as_bytes());
            let checksum = calculate_checksum(&frame[8..]);
            frame[..8].copy_from_slice(&checksum.to_le_bytes());
            blob.extend_from_slice(&frame);
        }
        let mut header = BatchHeader::new(0, 1_000, (BATCH_HEADER_SIZE + blob.len()) as u64, count);
        header.base_offset = base_offset;
        header.base_timestamp = 5_000;
        header.batch_checksum = calculate_batch_checksum(&header, &blob);
        let mut record = vec![0_u8; BATCH_HEADER_SIZE];
        header.encode_into(&mut record);
        record.extend_from_slice(&blob);
        let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
        buffer.extend_from_slice(&record);
        FetchedBatch::from_buffer(buffer).unwrap()
    }

    /// A read of a partition that holds `batches` and whose last committed
    /// offset is `current_offset`.
    fn read_with(batches: Vec<FetchedBatch>, current_offset: u64) -> FetchedPartition {
        FetchedPartition {
            partition_id: 1,
            status: Ok(()),
            current_offset,
            next_offset: current_offset.saturating_add(1),
            messages_count: 0,
            context: PartitionContext::default(),
            batches,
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
            answer_of(&read(STORE_END - 1), &target(), SHADOW, Fence::Unheard),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: Some(SHADOW)
            }
        );
        assert!(matches!(
            answer_of(&read(STORE_END + 5), &target(), SHADOW, Fence::Unheard),
            PeerAnswer::NoAnswer(_)
        ));
        assert_eq!(
            answer_of(
                &read(0),
                &TailTarget {
                    store_end: 0,
                    ..target()
                },
                SHADOW,
                Fence::Unheard
            ),
            PeerAnswer::Holds {
                end: 0,
                shadow: Some(SHADOW)
            }
        );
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
                batches: vec![whole_batch(STORE_END, 10)],
            },
            node: Some(node),
        };

        let at_primary = answer_of_served(&replies, &read(primary), &target(), SHADOW);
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
            answer_of_served(&named, &read(primary), &target(), SHADOW),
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
                batches: vec![whole_batch(STORE_END, 10)],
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
        let answer = answer_of_served(&replies, &committed_read(primary), &target(), shadow);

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

    /// While the backups of a peer's shadow partition withhold their
    /// acknowledgements, its primary holds a batch at the store's end that
    /// it prepared and did not commit. It leaves the section of the
    /// recovery's read out of its reply, as nothing committed there, and
    /// names the shadow unsettled. That batch can commit at offsets that a
    /// partition restarting at the store's end takes again, so only a node
    /// that named the shadow settled tells by a lost section that the shadow
    /// holds nothing more.
    #[test]
    fn given_a_lost_section_at_a_node_that_did_not_name_the_shadow_settled_when_judging_should_answer_the_shadow_holds_at_least_the_store_end()
     {
        let primary = SocketAddr::from(([127, 0, 0, 1], 1));
        let served = |status| ServedPartition {
            partition: FetchedPartition {
                status,
                ..read_with(Vec::new(), 0)
            },
            node: Some(primary),
        };
        let unsettled_at_primary = [(primary, Ok(unsettled(SHADOW)))];

        let answer = answer_of_served(
            &unsettled_at_primary,
            &served(Err(LinkError::NotRead)),
            &target(),
            SHADOW,
        );

        let PeerAnswer::HoldsAtLeast {
            end,
            shadow,
            reason,
        } = &answer
        else {
            panic!("{answer:?}");
        };
        assert_eq!((*end, *shadow), (STORE_END, SHADOW));
        assert!(reason.contains(&primary.to_string()), "{reason}");
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, false),
            TailChoice::Wait
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, true),
            TailChoice::AcceptLoss
        );
        assert_eq!(
            answer_of_served(
                &[(primary, Ok(held(SHADOW)))],
                &served(Err(LinkError::NotRead)),
                &target(),
                SHADOW
            ),
            holds(STORE_END),
            "a lost section at a node that named the shadow settled holds nothing more"
        );
        assert_eq!(
            answer_of_served(
                &unsettled_at_primary,
                &served(Err(LinkError::Timeout)),
                &target(),
                SHADOW
            ),
            PeerAnswer::NoAnswer(LinkError::Timeout.to_string()),
            "a failed section keeps its own reason"
        );
    }

    #[test]
    fn given_a_lost_section_of_the_recovery_read_when_judging_should_answer_the_shadow_holds_nothing_more()
     {
        let read = FetchedPartition {
            status: Err(LinkError::NotRead),
            ..read_with(Vec::new(), 0)
        };

        assert_eq!(
            answer_of(&read, &target(), SHADOW, Fence::Unheard),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: Some(SHADOW)
            },
            "a section the peer left out of a non-waiting offset read holds nothing more"
        );
    }

    fn lost_section() -> FetchedPartition {
        FetchedPartition {
            status: Err(LinkError::NotRead),
            ..read_with(Vec::new(), 0)
        }
    }

    /// The store lists segments past the store's end that the walk did not
    /// take, and a node of the peer that is not known to have stopped taking
    /// them from the store may still take them into its shadow.
    #[test]
    fn given_a_walk_that_stopped_early_when_a_peer_not_known_to_stop_holds_nothing_past_the_store_should_wait_unless_the_operator_accepts_the_loss()
     {
        let node = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let primary = node(1);
        let stopped = TailTarget {
            walk_stopped: true,
            ..target()
        };
        let refused = || Err(LinkError::Transient(IggyError::TransientNotAccepted));
        let peers: [(&str, Fence, Vec<NodeReply>); 5] = [
            (
                "a peer of one node",
                Fence::Unproven,
                vec![(primary, Ok(held(SHADOW)))],
            ),
            (
                "a build that names no shadow unsettled",
                Fence::Unproven,
                vec![(primary, Ok(held(SHADOW))), (node(2), Ok(held(SHADOW)))],
            ),
            (
                "a node that could not be reached",
                Fence::Unheard,
                vec![
                    (primary, Ok(held(SHADOW))),
                    (node(2), Ok(unsettled(SHADOW))),
                    (node(3), Err(LinkError::Unreachable)),
                ],
            ),
            (
                "a node that refused the question",
                Fence::Unheard,
                vec![
                    (primary, Ok(held(SHADOW))),
                    (node(2), Ok(unsettled(SHADOW))),
                    (node(3), refused()),
                ],
            ),
            (
                "a node that holds no shadow yet",
                Fence::Unheard,
                vec![
                    (primary, Ok(held(SHADOW))),
                    (node(2), Ok(unsettled(SHADOW))),
                    (node(3), Ok(ShadowPartitionResponse::NotHeld)),
                ],
            ),
        ];
        for (peer, fence, replies) in &peers {
            assert_eq!(Fence::of(replies), *fence, "{peer}");
            for (case, read) in [
                ("a lost section", lost_section()),
                ("an empty read", read_with(Vec::new(), STORE_END - 1)),
            ] {
                let served = ServedPartition {
                    partition: read,
                    node: Some(primary),
                };

                let answer = answer_of_served(replies, &served, &stopped, SHADOW);

                assert!(
                    matches!(answer, PeerAnswer::NoAnswer(_)),
                    "{peer}, {case}: {answer:?}"
                );
                assert_eq!(
                    choose(std::slice::from_ref(&answer), STORE_END, false),
                    TailChoice::Wait,
                    "{peer}, {case}: the recovery waits rather than restart at the store's end"
                );
                assert_eq!(
                    choose(&[answer], STORE_END, true),
                    TailChoice::AcceptLoss,
                    "{peer}, {case}"
                );
                assert_eq!(
                    answer_of_served(replies, &served, &target(), SHADOW),
                    holds(STORE_END),
                    "{peer}, {case}: after a whole walk the shadow holds nothing more"
                );
            }
        }
        assert_eq!(
            answer_of_served(&peers[0].2, &committed_read(primary), &stopped, SHADOW),
            holds(STORE_END + 10),
            "a shadow that holds a tail still gives it"
        );
    }

    /// Every node of the peer named the shadow, and its backups named it
    /// unsettled, which only a build that stops taking the retired cluster's
    /// segments from its bucket when asked does. So a shadow that holds
    /// nothing past the store's end holds nothing more although the store
    /// lists segments past it, and the round before the record takes one
    /// that took them since as moved past the cutover.
    #[test]
    fn given_a_walk_that_stopped_early_when_every_node_of_the_peer_stopped_taking_the_store_should_take_a_shadow_at_the_store_end_until_it_moves()
     {
        let node = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let primary = node(1);
        let stopped = TailTarget {
            walk_stopped: true,
            ..target()
        };
        let replies = [
            (primary, Ok(held(SHADOW))),
            (node(2), Ok(unsettled(SHADOW))),
            (node(3), Ok(unsettled(SHADOW))),
        ];
        assert_eq!(Fence::of(&replies), Fence::Up);
        for (case, read) in [
            ("a lost section", lost_section()),
            ("an empty read", read_with(Vec::new(), STORE_END - 1)),
        ] {
            let served = ServedPartition {
                partition: read,
                node: Some(primary),
            };

            let answer = answer_of_served(&replies, &served, &stopped, SHADOW);

            assert_eq!(answer, holds(STORE_END), "{case}");
            assert_eq!(
                choose(std::slice::from_ref(&answer), STORE_END, false),
                TailChoice::Nothing,
                "{case}: the partition restarts at the store's end"
            );
            assert_eq!(
                confirmation(&answer, STORE_END, false),
                Confirmation::Holds,
                "{case}: the same answer in the round before the record confirms the cutover"
            );
        }

        let moved = answer_of_served(&replies, &committed_read(primary), &stopped, SHADOW);

        assert_eq!(moved, holds(STORE_END + 10));
        assert_eq!(
            confirmation(&moved, STORE_END, false),
            Confirmation::Moved,
            "a shadow that took the store's next segment since moved past the cutover"
        );
    }

    #[test]
    fn given_a_shadow_that_continues_the_log_whole_when_judging_should_answer_holds() {
        let batches = vec![whole_batch(STORE_END, 10), whole_batch(STORE_END + 10, 5)];

        assert_eq!(
            answer_of(
                &read_with(batches, STORE_END + 14),
                &target(),
                SHADOW,
                Fence::Unheard
            ),
            holds(STORE_END + 15)
        );
    }

    #[test]
    fn given_a_shadow_whose_copy_breaks_in_the_middle_when_judging_should_answer_with_a_gap() {
        // The shadow holds 100..110 from the store's end, skips 110..120,
        // then holds 120..130.
        let batches = vec![whole_batch(STORE_END, 10), whole_batch(STORE_END + 20, 10)];

        let answer = answer_of(
            &read_with(batches, STORE_END + 29),
            &target(),
            SHADOW,
            Fence::Unheard,
        );

        assert_eq!(
            answer,
            PeerAnswer::Gap {
                first: STORE_END + 20,
                end: STORE_END + 30
            }
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, false),
            TailChoice::Wait,
            "the recovery waits for a shadow it cannot take a tail from"
        );
        assert_eq!(
            choose(&[answer], STORE_END, true),
            TailChoice::AcceptLoss,
            "the operator accepts the loss and the recovery restarts at the store's end"
        );
    }

    #[test]
    fn given_a_gap_several_batches_into_the_probe_read_when_judging_should_answer_with_a_gap() {
        // The shadow continues the log whole for two batches from the store's
        // end, 100..110 and 110..120, then skips 120..130 and resumes at
        // 130..140. The gap sits past the first batch, so this pins the scan
        // over every batch of the probe's read. The pull finds a gap past
        // that read.
        let batches = vec![
            whole_batch(STORE_END, 10),
            whole_batch(STORE_END + 10, 10),
            whole_batch(STORE_END + 30, 10),
        ];

        let answer = answer_of(
            &read_with(batches, STORE_END + 39),
            &target(),
            SHADOW,
            Fence::Unheard,
        );

        assert_eq!(
            answer,
            PeerAnswer::Gap {
                first: STORE_END + 30,
                end: STORE_END + 40
            },
            "a contiguous prefix before the gap is not taken as a tail the recovery can pull"
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, false),
            TailChoice::Wait,
            "without the loss accepted the recovery waits rather than pulling into the gap"
        );
        assert_eq!(
            choose(&[answer], STORE_END, true),
            TailChoice::AcceptLoss,
            "with the loss accepted the recovery restarts at the store's end below the gap"
        );
    }

    #[test]
    fn given_a_damaged_header_when_judging_should_answer_a_gap_that_ends_where_the_shadow_does() {
        // The damaged header claims offsets 10_000..10_010, far past what the
        // shadow holds, 100..120.
        for (case, batches, first) in [
            (
                "first batch",
                vec![
                    misplaced_batch(STORE_END, 10, 10_000),
                    whole_batch(STORE_END + 10, 10),
                ],
                STORE_END,
            ),
            (
                "after a whole batch",
                vec![
                    whole_batch(STORE_END, 10),
                    misplaced_batch(STORE_END + 10, 10, 10_000),
                ],
                STORE_END + 10,
            ),
        ] {
            let answer = answer_of(
                &read_with(batches, STORE_END + 19),
                &target(),
                SHADOW,
                Fence::Unheard,
            );

            assert_eq!(
                answer,
                PeerAnswer::Gap {
                    first,
                    end: STORE_END + 20
                },
                "{case}"
            );
            assert_eq!(
                choose(&[answer, holds(STORE_END + 20)], STORE_END, false),
                TailChoice::Pull {
                    peer: 1,
                    end: STORE_END + 20,
                    loss_accepted: false
                },
                "{case}: the recovery pulls from the peer whose copy is whole"
            );
        }
    }

    #[test]
    fn given_a_copy_that_breaks_past_the_first_read_when_pulling_should_hand_back_the_break() {
        // The probe reads only the first 100..120 of the shadow, which go on
        // from the store's end, so it judges the shadow whole up to 140. The
        // read stops before the last committed offset, so the pull holds its
        // last batch back until the next read.
        let first_read = || {
            reply(
                vec![
                    whole_batch(STORE_END, 10),
                    whole_batch(STORE_END + 10, 5),
                    whole_batch(STORE_END + 15, 5),
                ],
                STORE_END + 39,
                STORE_END + 20,
            )
        };
        assert_eq!(
            answer_of(&first_read(), &target(), SHADOW, Fence::Unheard),
            holds(STORE_END + 40)
        );
        for (case, second_read) in [
            (
                "at the start of the next read",
                vec![whole_batch(STORE_END + 30, 10)],
            ),
            (
                "inside the next read",
                vec![
                    whole_batch(STORE_END + 20, 5),
                    whole_batch(STORE_END + 30, 10),
                ],
            ),
        ] {
            let store = LostPutAnswers::from_put(usize::MAX);

            // Pages of one batch each, so the pull stores pages before the
            // break.
            let (pulled, starts) = pull_from(
                vec![
                    first_read(),
                    reply(second_read, STORE_END + 39, STORE_END + 40),
                ],
                STORE_END + 40,
                (&store, 1),
            );

            assert!(
                matches!(pulled, Err(PullError::Break { first }) if first == STORE_END + 30),
                "{case}: {pulled:?}"
            );
            assert_eq!(starts, [STORE_END, STORE_END + 20], "{case}");
            assert!(store.puts.get() > 0, "{case}: the pull stored pages");
            assert!(
                store.store.is_empty(),
                "{case}: a pull that broke keeps no page: {:?}",
                store.store.keys()
            );
        }
    }

    #[test]
    fn given_a_last_page_whose_put_fails_when_pulling_should_delete_every_page_it_stored() {
        // Pages of one batch each: the first put stores 100..110, and the put
        // of the last page, 110..120, stores it but answers an error.
        let store = LostPutAnswers::from_put(1);

        let (pulled, _) = pull_from(
            vec![reply(
                vec![whole_batch(STORE_END, 10), whole_batch(STORE_END + 10, 10)],
                STORE_END + 19,
                STORE_END + 20,
            )],
            STORE_END + 20,
            (&store, 1),
        );

        assert!(matches!(pulled, Err(PullError::Store(_))), "{pulled:?}");
        assert_eq!(store.puts.get(), 2);
        assert!(store.store.is_empty(), "{:?}", store.store.keys());
    }

    #[test]
    fn given_a_damaged_batch_when_pulling_should_hand_back_a_break_where_the_tail_goes_on() {
        let store = MemoryStore::new();

        let (pulled, _) = pull_from(
            vec![reply(
                vec![
                    whole_batch(STORE_END, 10),
                    damaged_batch(STORE_END + 10, 10),
                ],
                STORE_END + 19,
                STORE_END + 20,
            )],
            STORE_END + 20,
            (&store, LINK_RECOVERY_TAIL_PAGE_BYTES),
        );

        assert!(
            matches!(pulled, Err(PullError::Break { first }) if first == STORE_END + 10),
            "a damaged batch fails every pull of the shadow alike: {pulled:?}"
        );
    }

    #[test]
    fn given_a_peer_that_refuses_to_read_a_batch_after_whole_ones_when_pulling_should_hand_back_a_break_there()
     {
        for refusal in [IggyError::CannotReadMessage, IggyError::TieredReadFailed] {
            let store = MemoryStore::new();
            let refused = FetchedPartition {
                status: Err(LinkError::Rejected(refusal.clone())),
                ..read_with(Vec::new(), 0)
            };

            // The first read stops before the shadow's last committed
            // offset, so the pull holds its last batch back: the refused
            // read may start inside that batch.
            let (pulled, starts) = pull_from(
                vec![
                    reply(
                        vec![whole_batch(STORE_END, 10), whole_batch(STORE_END + 10, 10)],
                        STORE_END + 39,
                        STORE_END + 20,
                    ),
                    refused,
                ],
                STORE_END + 40,
                (&store, LINK_RECOVERY_TAIL_PAGE_BYTES),
            );

            assert!(
                matches!(pulled, Err(PullError::Break { first }) if first == STORE_END + 10),
                "{refusal}: every read from there fails alike: {pulled:?}"
            );
            assert_eq!(starts, [STORE_END, STORE_END + 20], "{refusal}");
            assert!(store.is_empty(), "{refusal}: {:?}", store.keys());
        }
    }

    #[test]
    fn given_a_shadow_whose_end_moves_back_below_a_held_batch_when_pulling_should_give_no_tail_for_now()
     {
        let store = LostPutAnswers::from_put(usize::MAX);

        // The first read stops before the shadow's last committed offset, so
        // the pull holds its last batch back. The shadow then ends below that
        // batch, as one restored from a backup does. Pages of one batch each,
        // so the pull stores pages before it gives up.
        let (pulled, starts) = pull_from(
            vec![
                reply(
                    vec![
                        whole_batch(STORE_END, 10),
                        whole_batch(STORE_END + 10, 5),
                        whole_batch(STORE_END + 15, 5),
                    ],
                    STORE_END + 39,
                    STORE_END + 20,
                ),
                reply(Vec::new(), STORE_END + 14, STORE_END + 20),
            ],
            STORE_END + 40,
            (&store, 1),
        );

        assert!(
            matches!(pulled, Err(PullError::Peer(_))),
            "a later pull may read the batch whole, so the copy does not break: {pulled:?}"
        );
        assert_eq!(starts, [STORE_END, STORE_END + 20]);
        assert!(store.puts.get() > 0, "the pull stored pages");
        assert!(store.store.is_empty(), "{:?}", store.store.keys());
    }

    #[test]
    fn given_a_whole_copy_over_several_reads_when_pulling_should_take_it_up_to_the_end() {
        let store = MemoryStore::new();

        let (pulled, starts) = pull_from(
            vec![
                reply(
                    vec![whole_batch(STORE_END, 10)],
                    STORE_END + 19,
                    STORE_END + 10,
                ),
                reply(
                    vec![whole_batch(STORE_END + 10, 10)],
                    STORE_END + 19,
                    STORE_END + 20,
                ),
            ],
            STORE_END + 20,
            (&store, LINK_RECOVERY_TAIL_PAGE_BYTES),
        );

        let pages = pulled.expect("a whole copy gives the tail");
        assert_eq!(
            pages
                .iter()
                .map(|page| (page.first_offset, page.end_offset))
                .collect::<Vec<_>>(),
            [(STORE_END, STORE_END + 20)]
        );
        assert_eq!(starts, [STORE_END, STORE_END + 10]);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn given_a_pull_that_broke_when_choosing_again_should_take_a_whole_copy_or_wait_unless_the_operator_accepts_the_loss()
     {
        let broken = (0, STORE_END + 30, STORE_END + 50);
        let mut peers = vec![
            ("dc-b".to_owned(), holds(STORE_END + 50)),
            ("dc-c".to_owned(), holds(STORE_END + 50)),
        ];
        assert_eq!(
            choose_after_break(&mut peers, broken, STORE_END, false),
            TailChoice::Pull {
                peer: 1,
                end: STORE_END + 50,
                loss_accepted: false
            },
            "a peer that holds as much whole gives the tail"
        );

        for (accept_link_loss, expected) in
            [(false, TailChoice::Wait), (true, TailChoice::AcceptLoss)]
        {
            let mut only = vec![("dc-b".to_owned(), holds(STORE_END + 50))];

            let choice = choose_after_break(&mut only, broken, STORE_END, accept_link_loss);

            assert_eq!(choice, expected);
            assert_eq!(
                only[0].1,
                PeerAnswer::Gap {
                    first: STORE_END + 30,
                    end: STORE_END + 50
                },
                "the report names the break"
            );
        }
    }

    #[test]
    fn given_a_break_an_earlier_pull_found_when_probing_again_should_judge_a_gap_and_pull_nothing()
    {
        let found_at = Instant::now();
        let mut broken = BrokenCopies::default();
        broken.note(
            (PREFIX, "dc-b"),
            SHADOW,
            (STORE_END, STORE_END + 30),
            found_at,
        );
        let later = found_at + Duration::from_mins(4);

        let answer = broken.judge((PREFIX, "dc-b"), STORE_END, holds(STORE_END + 50), later);

        assert_eq!(
            answer,
            PeerAnswer::Gap {
                first: STORE_END + 30,
                end: STORE_END + 50
            }
        );
        for (accept_link_loss, expected) in
            [(false, TailChoice::Wait), (true, TailChoice::AcceptLoss)]
        {
            assert_eq!(
                choose(std::slice::from_ref(&answer), STORE_END, accept_link_loss),
                expected,
                "the attempt pulls no tail from a copy it knows to break"
            );
        }
        assert_eq!(
            broken.judge((PREFIX, "dc-b"), STORE_END, no_answer(), later),
            no_answer()
        );
        assert_eq!(
            broken.judge((PREFIX, "dc-b"), STORE_END, holds(STORE_END + 50), later),
            answer,
            "an answer that does not hold the shadow keeps the break known"
        );
        assert_eq!(
            broken.judge((PREFIX, "dc-c"), STORE_END, holds(STORE_END + 50), later),
            holds(STORE_END + 50),
            "a break is known for the peer whose copy broke only"
        );
    }

    /// A shadow whose node did not name it settled may hold batches that
    /// commit past what its read took. Once a pull found its copy broken,
    /// it gives no tail and its end stays unknown, so it holds the recovery
    /// back like a peer that gave no answer. A gap up to the end that its
    /// read took would settle the partition at a cutover those batches can
    /// pass, and the attempts after the break would pull the broken copy
    /// again.
    #[test]
    fn given_a_break_in_a_shadow_that_may_hold_more_when_choosing_again_should_take_it_as_no_answer()
     {
        let found_at = Instant::now();
        let mut broken = BrokenCopies::default();
        broken.note(
            (PREFIX, "dc-b"),
            SHADOW,
            (STORE_END, STORE_END + 30),
            found_at,
        );

        let answer = broken.judge(
            (PREFIX, "dc-b"),
            STORE_END,
            holds_at_least(STORE_END + 50),
            found_at,
        );

        let PeerAnswer::NoAnswer(reason) = &answer else {
            panic!("{answer:?}");
        };
        assert!(
            reason.contains(&format!("breaks at {}", STORE_END + 30)),
            "{reason}"
        );
        let answers = [answer.clone(), holds(STORE_END + 40)];
        assert_eq!(choose(&answers, STORE_END, false), TailChoice::Wait);
        assert_eq!(
            choose(&answers, STORE_END, true),
            TailChoice::Pull {
                peer: 1,
                end: STORE_END + 40,
                loss_accepted: true
            },
            "the attempt pulls the whole copy, not the broken one"
        );

        let mut peers = vec![
            ("dc-b".to_owned(), holds_at_least(STORE_END + 40)),
            ("dc-c".to_owned(), holds(STORE_END + 40)),
        ];
        assert_eq!(
            choose_after_break(
                &mut peers,
                (0, STORE_END + 10, STORE_END + 40),
                STORE_END,
                true
            ),
            TailChoice::Pull {
                peer: 1,
                end: STORE_END + 40,
                loss_accepted: true
            },
            "batches of the broken shadow can still commit past the cutover"
        );
        assert!(matches!(peers[0].1, PeerAnswer::NoAnswer(_)), "{peers:?}");
    }

    #[test]
    fn given_a_known_break_when_the_copy_may_be_whole_again_should_forget_it_and_pull_again() {
        let found_at = Instant::now();
        let soon = found_at + Duration::from_secs(1);
        let recreated = ShadowPartition {
            incarnation: SHADOW.incarnation + 1,
            ..SHADOW
        };
        for (case, (store_end, answer), now) in [
            (
                "the break is old",
                (STORE_END, holds(STORE_END + 50)),
                found_at + BREAK_MEMORY,
            ),
            (
                "another incarnation",
                (
                    STORE_END,
                    PeerAnswer::Holds {
                        end: STORE_END + 50,
                        shadow: Some(recreated),
                    },
                ),
                soon,
            ),
            (
                "the shadow ends at the break",
                (STORE_END, holds(STORE_END + 30)),
                soon,
            ),
            (
                "the store ends elsewhere",
                (STORE_END + 10, holds(STORE_END + 50)),
                soon,
            ),
        ] {
            let mut broken = BrokenCopies::default();
            broken.note(
                (PREFIX, "dc-b"),
                SHADOW,
                (STORE_END, STORE_END + 30),
                found_at,
            );

            let judged = broken.judge((PREFIX, "dc-b"), store_end, answer.clone(), now);

            assert_eq!(judged, answer, "{case}");
            assert!(
                matches!(
                    choose(&[judged], store_end, false),
                    TailChoice::Pull { peer: 0, .. }
                ),
                "{case}: the attempt pulls the tail again"
            );
            assert_eq!(
                broken.judge((PREFIX, "dc-b"), STORE_END, holds(STORE_END + 50), soon),
                holds(STORE_END + 50),
                "{case}: the break is forgotten"
            );
        }
    }
}
