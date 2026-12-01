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

use crate::{
    Consensus, DvcHeaderKind, IgnoreReason, MergedLog, Pipeline, PipelineEntry, PlaneKind,
    PrepareOkOutcome, ReplicationSend, Sequencer, Status, VsrConsensus, dvc_header_kind,
};
use iggy_binary_protocol::consensus::{REJECTION_SECTION_LEN, write_rejection_section};
use iggy_binary_protocol::{
    CHECKSUM_UNSEALED, Command, ConsensusHeader, GenericHeader, PrepareHeader, PrepareOkHeader,
    ReplyHeader, RoutedRequestHeader, frame_body,
};
use message_bus::{MessageBus, SendError};
use server_common::{
    MESSAGE_ALIGN, Message,
    iobuf::{Frozen, Owned},
};
use std::{error::Error, fmt, mem::size_of, ops::AsyncFnOnce};

/// Failure to enqueue a prepare for replication.
#[derive(Debug)]
#[non_exhaustive]
pub enum PrepareReplicationError {
    MalformedPrepare,
    UnexpectedCommand { command: Command },
    CommittedPrepare { op: u64, commit_min: u64 },
    Transport(SendError),
}

impl PrepareReplicationError {
    #[must_use]
    pub const fn is_transport(&self) -> bool {
        matches!(self, Self::Transport(_))
    }
}

impl fmt::Display for PrepareReplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MalformedPrepare => formatter.write_str("malformed prepare frame"),
            Self::UnexpectedCommand { command } => {
                write!(formatter, "expected prepare command, found {command:?}")
            }
            Self::CommittedPrepare { op, commit_min } => write!(
                formatter,
                "prepare op {op} is not above committed op {commit_min}"
            ),
            Self::Transport(error) => error.fmt(formatter),
        }
    }
}

impl Error for PrepareReplicationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            _ => None,
        }
    }
}

impl From<SendError> for PrepareReplicationError {
    fn from(error: SendError) -> Self {
        Self::Transport(error)
    }
}

/// Shared pipeline-first request flow (metadata + partitions).
///
/// # Panics
/// If not primary, status not Normal, or syncing.
#[allow(clippy::future_not_send)]
pub async fn pipeline_prepare_common<C, F>(
    consensus: &C,
    plane: PlaneKind,
    prepare: C::Message<C::ReplicateHeader>,
    on_replicate: F,
) where
    C: Consensus,
    F: AsyncFnOnce(C::Message<C::ReplicateHeader>) -> (),
{
    assert!(!consensus.is_follower(), "on_request: primary only");
    assert!(consensus.is_normal(), "on_request: status must be normal");
    assert!(
        !consensus.is_transferring(),
        "on_request: must not be transferring state"
    );

    consensus.verify_pipeline();
    consensus.pipeline_message(plane, &prepare);
    on_replicate(prepare).await;
}

/// Shared commit-based old-prepare fence.
///
/// Uses `commit_min` (locally executed), not `commit_max`. A backup may know
/// that op 50 is committed (`commit_max = 50`) but only have executed up to
/// op 14 (`commit_min = 14`). A retransmitted prepare for op 15 must NOT be
/// fenced out, the backup still needs it in the WAL for `commit_journal`.
#[must_use]
pub const fn fence_old_prepare_by_commit<B, P>(
    consensus: &VsrConsensus<B, P>,
    header: &PrepareHeader,
) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    header.op <= consensus.commit_min()
}

/// Enqueue one shared wire copy for every backup. Backups never forward it.
///
/// # Errors
///
/// Returns the first enqueue error after attempting every backup. The bus
/// bounds each peer's queue; a full queue must not skip another peer.
#[allow(clippy::future_not_send)]
pub async fn replicate_prepare<B, P>(
    consensus: &VsrConsensus<B, P>,
    message: &Message<PrepareHeader>,
) -> Result<(), PrepareReplicationError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    if !primary_sends_prepare(consensus, message.header())? {
        return Ok(());
    }
    let frozen = message.deep_copy().into_generic().into_frozen();
    enqueue_prepare_for_backups(consensus, frozen).await
}

/// Enqueue a frozen prepare for every backup without copying its payload.
///
/// # Errors
///
/// Returns an error for a malformed frame, or the first enqueue error after
/// attempting every backup.
#[allow(clippy::future_not_send)]
pub async fn replicate_frozen_prepare<B, P>(
    consensus: &VsrConsensus<B, P>,
    message: Frozen<MESSAGE_ALIGN>,
) -> Result<(), PrepareReplicationError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let header = frozen_prepare_header(&message)?;
    if !primary_sends_prepare(consensus, &header)? {
        return Ok(());
    }
    enqueue_prepare_for_backups(consensus, message).await
}

#[allow(clippy::future_not_send)]
async fn enqueue_prepare_for_backups<B, P>(
    consensus: &VsrConsensus<B, P>,
    message: Frozen<MESSAGE_ALIGN>,
) -> Result<(), PrepareReplicationError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let op = frozen_prepare_header(&message)?.op;
    let mut first_error = None;
    for replica in 0..consensus.replica_count() {
        if replica == consensus.replica() {
            continue;
        }
        if let Err(error) = consensus
            .send_replicated_prepare(replica, op, message.clone(), ReplicationSend::Live)
            .await
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    first_error.map_or(Ok(()), |error| Err(error.into()))
}

fn frozen_prepare_header(
    message: &Frozen<MESSAGE_ALIGN>,
) -> Result<PrepareHeader, PrepareReplicationError> {
    let header_bytes = message
        .as_slice()
        .get(..size_of::<PrepareHeader>())
        .ok_or(PrepareReplicationError::MalformedPrepare)?;
    let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(header_bytes)
        .copied()
        .map_err(|_| PrepareReplicationError::MalformedPrepare)?;
    header
        .validate()
        .map_err(|_| PrepareReplicationError::MalformedPrepare)?;
    let frame_size =
        usize::try_from(header.size).map_err(|_| PrepareReplicationError::MalformedPrepare)?;
    if !(size_of::<PrepareHeader>()..=message.len()).contains(&frame_size) {
        return Err(PrepareReplicationError::MalformedPrepare);
    }
    Ok(header)
}

fn primary_sends_prepare<B, P>(
    consensus: &VsrConsensus<B, P>,
    header: &PrepareHeader,
) -> Result<bool, PrepareReplicationError>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    if header.command != Command::Prepare {
        return Err(PrepareReplicationError::UnexpectedCommand {
            command: header.command,
        });
    }
    let commit_min = consensus.commit_min();
    if header.op <= commit_min {
        return Err(PrepareReplicationError::CommittedPrepare {
            op: header.op,
            commit_min,
        });
    }

    Ok(consensus.is_acting_primary()
        && !consensus.has_observed_newer_view()
        && !consensus.is_transferring()
        && header.view == consensus.view())
}

/// Re-stamp a stored prepare with the current view before retransmission.
/// The prepare identity excludes `view`, so the payload and operation identity
/// remain unchanged.
#[must_use]
pub fn restamp_prepare_view(
    stored: Frozen<MESSAGE_ALIGN>,
    view: u32,
) -> Option<Frozen<MESSAGE_ALIGN>> {
    const VIEW_OFFSET: usize = std::mem::offset_of!(PrepareHeader, view);

    let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
        stored.as_slice().get(..size_of::<PrepareHeader>())?,
    )
    .ok()?;
    if header.view == view {
        return Some(stored);
    }

    let mut owned = Owned::<MESSAGE_ALIGN>::copy_from_slice(stored.as_slice());
    owned.as_mut_slice()[VIEW_OFFSET..VIEW_OFFSET + size_of::<u32>()]
        .copy_from_slice(&view.to_ne_bytes());
    Message::<GenericHeader>::try_from(owned)
        .ok()
        .map(Message::into_frozen)
}

/// Recompute a prepare's integrity fields and report the first that disagrees.
///
/// Everywhere else `checksum` is an opaque token: the pipeline, the merge, and the
/// repair ingest compare it for equality without asking whether it describes the
/// bytes it arrived with, so a corrupted frame is admitted whenever its flipped
/// value satisfies those comparisons, then journaled and re-served to peers.
///
/// `frame` is the whole message. The body range comes from [`frame_body`], not the
/// caller, so no ingress point can verify a different span than the producer sealed.
/// [`CHECKSUM_UNSEALED`] skips the partition plane, which carries `batch_checksum`
/// over the same bytes instead.
///
/// # Errors
/// Returns a static description of which field failed.
pub fn verify_prepare_integrity(header: &PrepareHeader, frame: &[u8]) -> Result<(), &'static str> {
    if header.checksum != CHECKSUM_UNSEALED && header.identity_checksum() != header.checksum {
        return Err("prepare header does not match its own checksum");
    }
    if header.checksum_body != 0
        && u128::from(iggy_common::calculate_checksum(frame_body(
            frame,
            header.size,
        ))) != header.checksum_body
    {
        return Err("prepare body does not match its checksum");
    }
    Ok(())
}

/// Shared preflight checks for `on_replicate`.
///
/// Returns current op on success.
///
/// # Errors
/// Returns a static error string if the replica is syncing, not in normal
/// status, or the message's view differs from the replica's.
///
/// # Panics
/// If `header.command` is not `Command::Prepare`.
pub fn replicate_preflight<B, P>(
    consensus: &VsrConsensus<B, P>,
    header: &PrepareHeader,
) -> Result<u64, IgnoreReason>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    assert_eq!(header.command, Command::Prepare);

    if consensus.is_transferring() {
        return Err(IgnoreReason::StateTransfer);
    }

    let current_op = consensus.sequencer().current_sequence();

    if consensus.status() != Status::Normal {
        return Err(IgnoreReason::NotNormal);
    }

    if header.view > consensus.view() {
        // Dropped, but recorded: a newer-view prepare is proof the cluster
        // moved past this replica, so the heartbeat-timeout handler probes to
        // catch up rather than starting a futile election.
        consensus.observe_newer_view(header.view);
        return Err(IgnoreReason::NewerView);
    }

    // Late fanout from a deposed primary must not decide uncommitted old-view
    // ops. View change and message repair recover them through their own paths.
    if header.view < consensus.view() {
        return Err(IgnoreReason::OlderView);
    }

    if consensus.is_follower() {
        consensus.advance_commit_max(header.commit);
    }

    Ok(current_op)
}

/// Stamp [`PrepareHeader::identity_checksum`] into a freshly built prepare.
///
/// Call once, after every other field is final: the checksum covers them.
/// `checksum_body` in particular, since that is how the body reaches the value.
///
/// # Panics
/// If the message is shorter than its own header.
#[must_use]
pub fn seal_prepare_checksum(mut message: Message<PrepareHeader>) -> Message<PrepareHeader> {
    let checksum = message.header().identity_checksum();
    let bytes = &mut message.as_mut_slice()[..size_of::<PrepareHeader>()];
    let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(bytes)
        .expect("a prepare header round-trips its own bit pattern");
    header.checksum = checksum;
    message
}

#[must_use]
/// # Panics
/// If capacity exceeds `u32`; configuration and recovery validate a tighter bound.
pub fn seal_prepare_capacity(
    message: Message<PrepareHeader>,
    capacity: usize,
) -> Message<PrepareHeader> {
    let capacity = u32::try_from(capacity).expect("configured retry capacity fits u32");
    let message = message.transmute_header(|old, new| {
        *new = old;
        new.retry_capacity = capacity;
    });
    seal_prepare_checksum(message)
}

/// Shared preflight checks for `on_ack`.
///
/// # Errors
/// Returns a static error string if the replica is not primary or not in
/// normal status.
pub fn ack_preflight<B, P>(consensus: &VsrConsensus<B, P>) -> Result<(), IgnoreReason>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    if !consensus.is_primary() {
        return Err(IgnoreReason::NotPrimary);
    }

    if consensus.status() != Status::Normal {
        return Err(IgnoreReason::NotNormal);
    }

    Ok(())
}

/// Shared quorum tracking flow for ack handling.
///
/// After recording the ack, walks forward from `current_commit + 1` advancing
/// the commit number only while consecutive ops have achieved quorum. This
/// prevents committing ops that have gaps in quorum acknowledgment.
pub fn ack_quorum_reached<B, P>(
    consensus: &VsrConsensus<B, P>,
    plane: PlaneKind,
    ack: &PrepareOkHeader,
) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    if !matches!(
        consensus.handle_prepare_ok(plane, ack),
        PrepareOkOutcome::Accepted {
            quorum_reached: true,
            ..
        }
    ) {
        return false;
    }

    let mut new_commit = consensus.commit_max();
    consensus.with_pipeline(|pipeline| {
        while let Some(entry) = pipeline.entry_by_op(new_commit + 1) {
            if !entry.ok_quorum_received {
                break;
            }
            new_commit += 1;
        }
    });

    if new_commit > consensus.commit_max() {
        consensus.advance_commit_max(new_commit);
        return true;
    }

    false
}

/// Whether a repair session may still run.
///
/// `Normal` is the ordinary case. The exception is a primary-elect that parked a
/// merged log: its repair runs in `ViewChange` by design, because the log it is
/// repairing toward is one nobody has started yet. Reading `is_normal` alone at an
/// ingest site drops the frame AND the session, so the coverage scan re-arms every
/// tick and nothing it fetches can ever land.
///
/// Every site that fences a repair session on status must use this, so the arming
/// side and the ingest side cannot drift apart.
pub fn repair_session_live<B, P>(consensus: &VsrConsensus<B, P>) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    consensus.is_normal() || consensus.is_primary_elect()
}

/// Header of the pipeline head, iff its op is the next one this replica owes its
/// state machine and is covered by the commit frontier.
///
/// Commit paths must survive their driving future being canceled between "committable" and
/// "applied" (see `IggyMetadata::on_ack`): the caller peeks here, performs its
/// awaits with the entry still in the pipeline, then synchronously
/// revalidates that the head is still this exact entry before popping and
/// applying it. A driver dropped at an await strands nothing; a sibling driver
/// that committed the op first fails the caller's revalidation and re-peeks.
///
/// A head that is not `commit_min + 1` is held and reported, because applying it
/// would violate sequential advancement. Holding is safe: a shard pump's panic is
/// swallowed by `compio::runtime::spawn`, while `tick_metadata` re-arms repair on
/// the level.
pub fn peek_committable_head<B, P>(consensus: &VsrConsensus<B, P>) -> Option<PrepareHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let commit = consensus.commit_max();
    let commit_min = consensus.commit_min();
    let head = consensus
        .pipeline_head_header()
        .filter(|header| header.op <= commit)?;
    if head.op != commit_min + 1 {
        report_uncommittable_head(consensus.replica(), head.op, commit_min, commit, 0);
        return None;
    }
    Some(head)
}

/// Log a held pipeline head, with the remedy for the arm it is in.
///
/// `debug`, not `warn`, matching `tick_partitions` / `tick_metadata`: a hold is the
/// steady state for a whole rejoin, so `warn` is one line per group per tick. A
/// hold that never clears is caught by a simulator invariant, not by this line.
pub fn report_uncommittable_head(
    replica: u8,
    head_op: u64,
    commit_min: u64,
    commit_max: u64,
    drained: usize,
) {
    if head_op > commit_min {
        tracing::debug!(
            replica,
            head_op,
            expected_op = commit_min + 1,
            commit_min,
            commit_max,
            drained,
            "committable head sits above a hole in the committed prefix; holding the commit \
             walk until the ops below it are journaled"
        );
    } else {
        // Reported, not called a defect: a commit-floor jump reaches this state
        // legitimately. `IggyMetadata`'s state-transfer install and
        // `IggyPartition::complete_repair` both raise `commit_min` past a live
        // pipeline via `set_commit_floor` without the `clear_pipeline` the
        // partition transfer path pairs with it. Nothing pops a head below the
        // floor, so it holds until a view change clears the pipeline.
        tracing::warn!(
            replica,
            head_op,
            commit_min,
            commit_max,
            drained,
            "committable head sits at or below the applied commit point; nothing can pop \
             or answer this entry until a view change clears the pipeline"
        );
    }
}

/// Build reply for a committed prepare.
///
/// Every field except `size` comes from `prepare_header`, bytes are identical
/// across replicas regardless of when they commit (primary inline, backup via
/// `commit_journal`, promoted-primary via `register_preflight::AlreadyRegistered`).
///
/// **Not from current state**: cached reply lives in [`crate::ClientTable`]
/// and may be replayed by any replica. Sourcing `view` from `consensus.view()`
/// would let a post-view-change `commit_journal` stamp a different view than
/// the original primary, diverging cached bytes for `(client, request)`.
/// Reading from `prepare_header` makes determinism structural.
///
/// # Panics
/// If buffer is not a valid reply.
pub fn build_reply_message(
    prepare_header: &PrepareHeader,
    body: &bytes::Bytes,
) -> Message<ReplyHeader> {
    build_reply_message_with(prepare_header, body.len(), |dst| dst.copy_from_slice(body))
}

/// Builds a reply [`Message`] whose body region is filled in place by `fill`.
///
/// Elides the throwaway `Bytes` a caller would otherwise allocate just to have
/// it copied in here. `fill` is handed the zeroed `body_len`-byte region and
/// must populate exactly that many bytes. Header fields follow the commit-time
/// determinism rules of [`build_reply_message`].
///
/// # Panics
/// If buffer is not a valid reply.
#[allow(clippy::cast_possible_truncation)]
pub fn build_reply_message_with<F>(
    prepare_header: &PrepareHeader,
    body_len: usize,
    fill: F,
) -> Message<ReplyHeader>
where
    F: FnOnce(&mut [u8]),
{
    let header_size = std::mem::size_of::<ReplyHeader>();
    let total_size = header_size + body_len;
    let mut buffer = Owned::<4096>::zeroed(total_size);

    let header = ReplyHeader::from_prepare(prepare_header, total_size as u32);
    let bytes = buffer.as_mut_slice();
    bytes[..header_size].copy_from_slice(bytemuck::bytes_of(&header));

    fill(&mut bytes[header_size..]);

    Message::try_from(buffer).expect("reply buffer must contain a valid reply message")
}

/// Builds a `Reply` carrying only a single-entry result section, no payload:
/// the generic `[count=1][index=0][result=code]` rejection frame.
///
/// `TransientNotCommitted` marks a request that could not be committed right
/// now (not-caught-up / in-flight / pipeline-full / view-change cancel).
/// Other codes describe pre-consensus rejections. Neither proves the final
/// result of an earlier uncertain attempt with the same request identity, so
/// the header carries no commit marker. A caller that refuses a replay of a
/// request that committed swaps in the committed reply's header instead, as
/// the metadata plane does for a replayed `CreatePersonalAccessToken`.
///
/// Stamped from the request header (no prepare exists for a rejected op).
/// `commit` is the primary's current commit position and is informational
/// here: a rejection reply is sent, never cached in the `ClientTable`, so it
/// is not subject to the `commit_reply` regression order.
///
/// # Panics
/// If the constructed message buffer is not a valid reply.
#[must_use]
#[allow(clippy::cast_possible_truncation)]
pub fn build_result_rejection_reply(
    request_header: &RoutedRequestHeader,
    commit: u64,
    code: u32,
) -> Message<ReplyHeader> {
    let header_size = std::mem::size_of::<ReplyHeader>();
    let total_size = header_size + REJECTION_SECTION_LEN;
    let mut buffer = Owned::<4096>::zeroed(total_size);

    let header = ReplyHeader {
        client: request_header.client,
        // Position-typed like the sibling builders (`build_reply_from_request`
        // stamps `op: commit` too); inert on this path -- rejections are never
        // cached -- but keeps the wire field convention for frame inspection.
        op: commit,
        commit,
        ..ReplyHeader::echoing(request_header, total_size as u32)
    };
    let bytes = buffer.as_mut_slice();
    bytes[..header_size].copy_from_slice(bytemuck::bytes_of(&header));
    write_rejection_section(&mut bytes[header_size..], code);

    Message::try_from(buffer).expect("transient reply buffer must contain a valid reply message")
}

/// Reply for fast paths that skip the VSR pipeline (e.g. `AckLevel::NoAck`).
///
/// Stamps `op` and `commit` with `commit_max` — monotonic, so
/// `ClientTable::commit_reply` regression checks always pass.
///
/// # Panics
/// If the constructed message buffer is not valid.
#[allow(clippy::needless_pass_by_value, clippy::cast_possible_truncation)]
pub fn build_reply_from_request<B, P>(
    consensus: &VsrConsensus<B, P>,
    request_header: &RoutedRequestHeader,
    body: bytes::Bytes,
) -> Message<ReplyHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let header_size = std::mem::size_of::<ReplyHeader>();
    let total_size = header_size + body.len();
    let mut buffer = Owned::<4096>::zeroed(total_size);

    let commit = consensus.commit_max();
    let header = ReplyHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: consensus.cluster(),
        size: total_size as u32,
        view: consensus.view(),
        release: 0,
        command: Command::Reply,
        replica: consensus.replica(),
        reserved_frame: [0; 66],
        request_checksum: request_header.request_checksum,
        context: 0,
        client: request_header.client,
        op: commit,
        commit,
        timestamp: request_header.timestamp,
        request: request_header.request,
        operation: request_header.operation,
        ..Default::default()
    };
    let bytes = buffer.as_mut_slice();
    bytes[..header_size].copy_from_slice(bytemuck::bytes_of(&header));

    if !body.is_empty() {
        bytes[header_size..].copy_from_slice(&body);
    }

    Message::try_from(buffer).expect("reply buffer must contain a valid reply message")
}

/// Reply that denies a request on the primary before it enters the VSR
/// pipeline.
///
/// The request's frame with an empty body and a nonzero `ReplyHeader.status`
/// (the request-level error channel the SDK peeks before body decode).
/// Nothing is prepared or replicated, so backups never see the denied
/// request; `op` stays 0, the shape reply consumers already read as "nothing
/// committed".
///
/// # Panics
/// If the constructed message buffer is not valid.
pub fn build_deny_reply_from_request<B, P>(
    consensus: &VsrConsensus<B, P>,
    request_header: &RoutedRequestHeader,
    status: u32,
) -> Message<ReplyHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let mut reply = build_reply_from_request(consensus, request_header, bytes::Bytes::new());
    let header_size = std::mem::size_of::<ReplyHeader>();
    let header_bytes = &mut reply.as_mut_slice()[..header_size];
    let mut header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header_bytes)
        .expect("freshly built reply header is valid");
    header.status = status;
    header.op = 0;
    header_bytes.copy_from_slice(bytemuck::bytes_of(&header));
    reply
}

/// [`build_deny_reply_from_request`] for layers that hold no consensus group
/// for the request's group (a shard fencing a frame aimed at a torn-down
/// or never-materialised partition).
///
/// Replica-stamped fields (`cluster`, `view`, `replica`) echo the request
/// instead, the same convention as [`build_result_rejection_reply`];
/// `commit` stays 0 because no commit position exists here and deny frames
/// are never cached in the `ClientTable`.
///
/// # Panics
/// If the constructed message buffer is not a valid reply message.
#[must_use]
#[allow(clippy::cast_possible_truncation)]
pub fn build_deny_reply_from_request_header(
    request_header: &RoutedRequestHeader,
    status: u32,
) -> Message<ReplyHeader> {
    let header_size = std::mem::size_of::<ReplyHeader>();
    let mut buffer = Owned::<4096>::zeroed(header_size);

    let header = ReplyHeader {
        client: request_header.client,
        status,
        ..ReplyHeader::echoing(request_header, header_size as u32)
    };
    buffer.as_mut_slice()[..header_size].copy_from_slice(bytemuck::bytes_of(&header));

    Message::try_from(buffer).expect("deny reply buffer must contain a valid reply message")
}

/// Verify hash chain would not break if we add this header.
///
/// # Panics
/// If both headers share the same view and `current.parent != previous.checksum`.
pub fn panic_if_hash_chain_would_break_in_same_view(
    previous: &PrepareHeader,
    current: &PrepareHeader,
) {
    // If both headers are in the same view, parent must chain correctly.
    if previous.view == current.view {
        assert_eq!(
            current.parent, previous.checksum,
            "hash chain broken in same view: op={} parent={} expected={}",
            current.op, current.parent, previous.checksum
        );
    }
}

/// Resolve a repair's contiguous head and the checksum of the entry sitting at it.
///
/// A view change can put the sequencer above holes that repair later backfills.
/// Such a lower entry changes durable coverage, but not the head the next prepare
/// must parent: taking its checksum would rewind the chain while leaving the
/// sequencer ahead of it. `None` until the journal holds the entry at the head.
pub fn repaired_frontier_update(
    previous_frontier: u64,
    mut header_at: impl FnMut(u64) -> Option<PrepareHeader>,
) -> Option<(u64, u128)> {
    let mut frontier = previous_frontier;
    // Re-anchored on the head the journal can prove, not only on an advance:
    // `handle_start_view` moves the sequencer to the announced head without
    // touching the checksum, so the frame that finally delivers that head is
    // the only chance to make the pair agree again.
    let mut checksum = header_at(frontier).map(|header| header.checksum);
    while let Some(header) = header_at(frontier + 1) {
        frontier += 1;
        checksum = Some(header.checksum);
    }
    checksum.map(|checksum| (frontier, checksum))
}

/// Ack a prepare back to its primary once the owning plane vouches for it.
///
/// `is_persisted` is the caller's journal-containment verdict for `header`:
/// consensus is sans-io and cannot consult the journal itself, so the plane
/// that owns the journal must vouch that this exact prepare is durable before
/// the ack leaves. `false` withholds the ack; the primary's retransmit
/// re-drives it once a later persist succeeds. Returns `true` only after the
/// acknowledgment is queued for delivery.
///
/// # Panics
/// - If `header.command` is not `Command::Prepare`.
/// - If `header.view > consensus.view()`.
#[allow(clippy::cast_possible_truncation, clippy::future_not_send)]
pub async fn send_prepare_ok<B, P>(
    consensus: &VsrConsensus<B, P>,
    header: &PrepareHeader,
    is_persisted: bool,
) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    assert_eq!(header.command, Command::Prepare);

    if consensus.status() != Status::Normal {
        return false;
    }

    if consensus.is_learner()
        || consensus.is_transferring()
        || consensus.view_log_unproven()
        || !consensus.history_certified()
        || !consensus.may_acknowledge()
    {
        return false;
    }

    if !is_persisted {
        return false;
    }

    assert!(
        header.view <= consensus.view(),
        "send_prepare_ok: prepare view {} > our view {}",
        header.view,
        consensus.view()
    );

    if header.op > consensus.sequencer().current_sequence() {
        return false;
    }

    let prepare_ok_header = PrepareOkHeader {
        command: Command::PrepareOk,
        cluster: consensus.cluster(),
        replica: consensus.replica(),
        view: consensus.view(),
        op: header.op,
        commit: consensus.commit_max(),
        timestamp: header.timestamp,
        parent: header.parent,
        prepare_checksum: header.checksum,
        request: header.request,
        operation: header.operation,
        group: header.group,
        size: std::mem::size_of::<PrepareOkHeader>() as u32,
        ..Default::default()
    };

    let message: Message<PrepareOkHeader> = Message::<PrepareOkHeader>::new(std::mem::size_of::<
        PrepareOkHeader,
    >())
    .transmute_header(|_, new| {
        *new = prepare_ok_header;
        new.seal();
    });
    let primary = consensus.primary_index(consensus.view());

    consensus
        .send_or_loopback(primary, message.into_generic())
        .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewLogProof {
    Proven,
    /// Fetch `op`; retained entries above `unproven_through` match the view.
    Missing {
        op: u64,
        unproven_through: u64,
    },
    /// This replica holds an entry at every op in `first..=last`, and each differs
    /// from the view; retained entries above `last` match it.
    Divergent {
        first: u64,
        last: u64,
    },
}

/// Prove held entries against the view's hash chain. Canonical headers can
/// bridge missing bodies; a gap with no header leaves its lower prefix unknown.
///
/// A canonical header off the chain is no header, so its op is such a gap. It is
/// no divergence: nothing is held there to remove, and the next proof would name
/// the same op again.
///
/// A divergence spans every contiguous held entry the chain still proves wrong,
/// so the caller removes it with one rewrite instead of one per op.
#[must_use]
pub fn view_log_proof(
    commit_floor: u64,
    canonical: &[PrepareHeader],
    op_head: u64,
    header_at: impl Fn(u64) -> Option<PrepareHeader>,
) -> ViewLogProof {
    let proven = locally_proven_commit(commit_floor, &header_at);
    if op_head <= proven {
        return ViewLogProof::Proven;
    }
    let Some(head) = canonical
        .first()
        .filter(|head| head.op == op_head && dvc_header_kind(head) != DvcHeaderKind::Blank)
    else {
        // No canonical checksum to test a resident head against, so fetch one.
        return ViewLogProof::Missing {
            op: op_head,
            unproven_through: op_head,
        };
    };
    let mut expected = head.checksum;
    let mut missing = None;
    for op in (proven + 1..=op_head).rev() {
        let header = if let Some(local) = header_at(op) {
            local
        } else if let Some(header) = canonical_header_at(canonical, op)
            .filter(|header| header.checksum != CHECKSUM_UNSEALED && header.checksum == expected)
        {
            // The lowest missing body, not the highest: the repair window opens at
            // it and runs up to the head, so one round fetches every bridged body.
            missing = Some(op);
            *header
        } else {
            return ViewLogProof::Missing {
                op,
                unproven_through: op,
            };
        };
        if header.checksum == CHECKSUM_UNSEALED || header.checksum != expected {
            return ViewLogProof::Divergent {
                first: divergent_run_first(op, expected, proven, canonical, &header_at),
                last: op,
            };
        }
        expected = header.parent;
    }
    missing.map_or(ViewLogProof::Proven, |op| ViewLogProof::Missing {
        op,
        unproven_through: 0,
    })
}

fn canonical_header_at(canonical: &[PrepareHeader], op: u64) -> Option<&PrepareHeader> {
    canonical
        .iter()
        .find(|header| header.op == op && dvc_header_kind(header) != DvcHeaderKind::Blank)
}

/// Lowest op of the divergent run ending at `last`, where the view expects `expected`.
///
/// A held entry below joins the run when it differs from the parent that the
/// view's header one op up names, the same test the walk applies. The run ends
/// where that header is missing or off the chain, so an entry past an unknown op
/// stays.
fn divergent_run_first(
    last: u64,
    mut expected: u128,
    proven: u64,
    canonical: &[PrepareHeader],
    header_at: &impl Fn(u64) -> Option<PrepareHeader>,
) -> u64 {
    let mut first = last;
    while first - 1 > proven {
        let Some(named) = canonical_header_at(canonical, first)
            .filter(|named| named.checksum != CHECKSUM_UNSEALED && named.checksum == expected)
        else {
            break;
        };
        expected = named.parent;
        if header_at(first - 1)
            .is_none_or(|local| local.checksum != CHECKSUM_UNSEALED && local.checksum == expected)
        {
            break;
        }
        first -= 1;
    }
    first
}

fn locally_proven_commit(
    commit_floor: u64,
    header_at: &impl Fn(u64) -> Option<PrepareHeader>,
) -> u64 {
    let mut proven = commit_floor;
    let mut op = commit_floor;
    let mut parent = None;
    while let Some(next_op) = op.checked_add(1) {
        let Some(local) = header_at(next_op) else {
            break;
        };
        if local.checksum == CHECKSUM_UNSEALED
            || parent.is_some_and(|checksum| local.parent != checksum)
        {
            break;
        }
        proven = proven.max(local.commit.min(op));
        parent = Some(local.checksum);
        op = next_op;
    }
    proven
}

/// What a replica's own log says about a repaired prepare before it journals it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairEvidence {
    /// The view's log names this prepare.
    Proven,
    /// Nothing held names the prepare or rules it out.
    Unproven,
    /// The view's log names another prepare at or next to this op, or the frame
    /// does not chain to a held neighbor.
    Contradicted,
}

/// Classify a repaired prepare against the headers this replica already trusts.
///
/// A repair body carries no sender, so a stale peer's abandoned prepare at a
/// committed op passes every integrity check. Only this replica's own log can
/// vouch for it: `pending` is the adopted view's log, whose suffix and committed
/// headers it names, and `held_at(op)` returns the journaled header at `op` with
/// whether the view-log proof covers it.
///
/// Three things prove a prepare. A vouched header at its op with its checksum. A
/// vouched header one op up whose `parent` is its checksum. A `view` stamp at or
/// above this replica's view: only that view's primary stamps or restamps it, and
/// that primary's log holds every op committed in an earlier view, so a prepare an
/// earlier view abandoned never carries it.
///
/// A vouched neighbor that does not chain contradicts. A held unvouched neighbor
/// that does not chain contradicts only an unproven prepare: one of the two comes
/// from another branch, and journaling it would splice the branches. An unsealed
/// checksum on either side of a chain link is no evidence.
#[must_use]
pub fn repaired_prepare_evidence(
    header: &PrepareHeader,
    view: u32,
    pending: Option<&MergedLog>,
    held_at: impl Fn(u64) -> Option<(PrepareHeader, bool)>,
) -> RepairEvidence {
    let entry_at = |op: u64| {
        pending
            .and_then(|pending| {
                canonical_header_at(&pending.headers, op)
                    .or_else(|| canonical_header_at(&pending.committed_elsewhere, op))
            })
            .map(|named| (*named, true))
            .or_else(|| held_at(op))
    };
    if let Some((named, true)) = entry_at(header.op) {
        return if named.checksum == header.checksum {
            RepairEvidence::Proven
        } else {
            RepairEvidence::Contradicted
        };
    }
    let links = |child: &PrepareHeader, parent: &PrepareHeader| {
        (child.checksum != CHECKSUM_UNSEALED && parent.checksum != CHECKSUM_UNSEALED)
            .then_some(child.parent == parent.checksum)
    };
    let mut proven = header.view >= view;
    let mut splices = false;
    let below = header
        .op
        .checked_sub(1)
        .filter(|op| *op > 0)
        .and_then(entry_at);
    let above = header.op.checked_add(1).and_then(entry_at);
    for (link, vouched) in [
        below.map(|(below, vouched)| (links(header, &below), vouched)),
        above.map(|(above, vouched)| (links(&above, header), vouched)),
    ]
    .into_iter()
    .flatten()
    {
        match link {
            Some(false) if vouched => return RepairEvidence::Contradicted,
            Some(false) => splices = true,
            _ => {}
        }
    }
    proven |= above.is_some_and(|(above, vouched)| vouched && links(&above, header) == Some(true));
    if proven {
        RepairEvidence::Proven
    } else if splices {
        RepairEvidence::Contradicted
    } else {
        RepairEvidence::Unproven
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvc_merge::suffix_all_present;
    use crate::test_bus::advance_and_tick;
    use crate::view_change_quorum::{DvcSuffix, dvc_blank};
    use crate::{
        Consensus, ConsensusClock, LocalPipeline, MergeOutcome, MergeQuorums,
        PREPARE_QUEUE_CEILING, PROBE_ATTEMPTS_MAX, RecoveryReply, ReplicaSet, StoredDvc,
        TimeoutManager, VsrAction, dvc_quorum_array_empty, dvc_record, merge_view_change,
    };
    use aligned_vec::{AVec, ConstAlign};
    use iggy_binary_protocol::{
        ConsensusHeader, DoViewChangeHeader, Operation, PrepareProgressHeader,
        StartViewChangeHeader,
    };
    use iggy_common::calculate_checksum;
    use message_bus::{BusMessage, SendError};
    use server_common::{MESSAGE_ALIGN, iobuf::Frozen, sharding::METADATA_GROUP};
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::rc::Rc;

    /// `PrepareHeader`'s alignment, which every suffix body has to satisfy.
    const BODY_ALIGN: usize = align_of::<PrepareHeader>();

    /// A control-message body, aligned for the headers packed into it.
    type Body = AVec<u8, ConstAlign<BODY_ALIGN>>;

    #[derive(Debug, Default)]
    struct NoopBus;

    impl MessageBus for NoopBus {
        fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

        async fn send_to_client(
            &self,
            _client_id: u128,
            _data: impl Into<BusMessage>,
        ) -> Result<(), SendError> {
            Ok(())
        }

        async fn send_to_replica(
            &self,
            _replica: u8,
            _data: Frozen<MESSAGE_ALIGN>,
        ) -> Result<(), SendError> {
            Ok(())
        }

        fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
        fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
    }

    #[allow(clippy::cast_possible_truncation)]
    fn prepare_message(op: u64, parent: u128, checksum: u128) -> Message<PrepareHeader> {
        Message::<PrepareHeader>::new(std::mem::size_of::<PrepareHeader>()).transmute_header(
            |_, new| {
                *new = PrepareHeader {
                    command: Command::Prepare,
                    size: std::mem::size_of::<PrepareHeader>() as u32,
                    op,
                    parent,
                    checksum,
                    ..Default::default()
                };
            },
        )
    }

    #[test]
    #[allow(clippy::cast_possible_truncation)]
    fn replicate_preflight_fences_prepare_views() {
        let mut consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.set_view(2);

        let prepare_with_view = |view: u32| {
            Message::<PrepareHeader>::new(std::mem::size_of::<PrepareHeader>()).transmute_header(
                |_, new| {
                    *new = PrepareHeader {
                        command: Command::Prepare,
                        size: std::mem::size_of::<PrepareHeader>() as u32,
                        op: 1,
                        view,
                        ..Default::default()
                    };
                },
            )
        };

        let stale = prepare_with_view(1);
        assert_eq!(
            replicate_preflight(&consensus, stale.header()),
            Err(IgnoreReason::OlderView)
        );

        let ahead = prepare_with_view(3);
        assert_eq!(
            replicate_preflight(&consensus, ahead.header()),
            Err(IgnoreReason::NewerView)
        );

        let current = prepare_with_view(2);
        assert!(replicate_preflight(&consensus, current.header()).is_ok());
    }

    // Regression: DVC must carry commit_max not commit_min - see
    // `handle_start_view_change`.
    #[test]
    #[allow(clippy::cast_possible_truncation)]
    fn do_view_change_carries_commit_max_not_commit_min() {
        let consensus = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();

        // Diverge the frontiers: applied (commit_min=5) lags known-committed
        // (commit_max=13). op is at 13 (>= commit_max), so the op clamp on the
        // DVC commit is a no-op here and the carried value is commit_max. The
        // clamp itself is covered by
        // `do_view_change_commit_clamped_to_op_when_commit_max_exceeds_op`.
        consensus.advance_commit_max(13);
        consensus.sequencer().set_sequence(13);
        for op in 1..=5 {
            consensus.advance_commit_min(op);
        }
        assert_eq!(consensus.commit_min(), 5);
        assert_eq!(consensus.commit_max(), 13);

        // An SVC for a higher view from another replica moves this node into the
        // view change; with f = 1 SVC excluding self, it emits its own DVC.
        let svc =
            Message::<StartViewChangeHeader>::new(std::mem::size_of::<StartViewChangeHeader>())
                .transmute_header(|_, new: &mut StartViewChangeHeader| {
                    new.command = Command::StartViewChange;
                    new.size = std::mem::size_of::<StartViewChangeHeader>() as u32;
                    new.view = 1;
                    new.replica = 0;
                    new.group = 0;
                });
        let actions = consensus.handle_start_view_change(PlaneKind::Metadata, svc.header());

        let dvc_commit = actions.iter().find_map(|action| match action {
            VsrAction::SendDoViewChange { commit, .. } => Some(*commit),
            _ => None,
        });
        assert_eq!(
            dvc_commit,
            Some(13),
            "DVC must carry commit_max (13), not commit_min (5)"
        );
    }

    // Regression: a backup that learned commit_max from a heartbeat before
    // receiving the prepares has commit_max > op. The DVC must clamp commit to
    // op so `DoViewChangeHeader::validate` (commit <= op) does not drop it;
    // dropping a quorum DVC stalls the view change.
    #[test]
    #[allow(clippy::cast_possible_truncation)]
    fn do_view_change_commit_clamped_to_op_when_commit_max_exceeds_op() {
        use iggy_binary_protocol::{ConsensusHeader, DoViewChangeHeader};

        let consensus = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();

        // Behind backup: op = 4, but commit_max = 5 (a heartbeat raised the
        // commit point ahead of the prepares this replica holds).
        consensus.sequencer().set_sequence(4);
        consensus.advance_commit_max(5);
        assert_eq!(consensus.commit_max(), 5);

        let svc =
            Message::<StartViewChangeHeader>::new(std::mem::size_of::<StartViewChangeHeader>())
                .transmute_header(|_, new: &mut StartViewChangeHeader| {
                    new.command = Command::StartViewChange;
                    new.size = std::mem::size_of::<StartViewChangeHeader>() as u32;
                    new.view = 1;
                    new.replica = 0;
                    new.group = 0;
                });
        let actions = consensus.handle_start_view_change(PlaneKind::Metadata, svc.header());

        let (dvc_op, dvc_commit) = actions
            .iter()
            .find_map(|action| match action {
                VsrAction::SendDoViewChange { op, commit, .. } => Some((*op, *commit)),
                _ => None,
            })
            .expect("a DoViewChange must be emitted");
        assert_eq!(dvc_op, 4);
        assert_eq!(
            dvc_commit, 4,
            "commit must be clamped to op (4), not commit_max (5)"
        );

        // The clamped value passes the wire validate gate; the unclamped
        // commit_max (5) would be rejected and the DVC dropped.
        let header = |commit: u64| DoViewChangeHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: std::mem::size_of::<DoViewChangeHeader>() as u32,
            view: 1,
            release: 0,
            command: Command::DoViewChange,
            replica: 1,
            reserved_frame: [0; 66],
            op: dvc_op,
            commit,
            group: 0,
            log_view: 0,
            flags: 0,
            reserved: [0; 3],
            incarnation: 0,
            reserved_tail: [0; 40],
            partition_incarnation: 0,
            nack_bitset: 0,
            present_bitset: 0,
        };
        assert!(header(dvc_commit).validate().is_ok());
        assert!(
            header(5).validate().is_err(),
            "commit > op must be rejected by the wire gate"
        );
    }

    #[test]
    fn given_restamped_view_when_sealing_should_keep_the_same_identity() {
        // `restamp_prepare_view` rewrites `view` on retransmission. If the identity
        // moved with it, one op would carry different checksums per receiving view
        // and the merge would read them as competing prepares nacking each other.
        let base = PrepareHeader {
            command: Command::Prepare,
            operation: iggy_binary_protocol::Operation::CreateStream,
            op: 9,
            view: 4,
            client: 11,
            request: 2,
            timestamp: 1234,
            checksum_body: 99,
            ..Default::default()
        };
        let restamped = PrepareHeader { view: 12, ..base };
        assert_eq!(
            base.identity_checksum(),
            restamped.identity_checksum(),
            "view must not participate in a prepare's identity"
        );
    }

    #[test]
    fn given_matching_view_when_restamping_should_reuse_frozen_prepare() {
        let message = prepare_message(9, 7, 11).transmute_header(|old, new: &mut PrepareHeader| {
            *new = old;
            new.view = 4;
        });
        let frozen = message.into_frozen();
        let original_ptr = frozen.as_slice().as_ptr();

        let restamped = restamp_prepare_view(frozen, 4).expect("valid prepare");
        let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &restamped[..size_of::<PrepareHeader>()],
        )
        .expect("restamped prepare header");

        assert_eq!(restamped.as_slice().as_ptr(), original_ptr);
        assert_eq!(header.view, 4);
    }

    #[test]
    fn given_new_view_when_restamping_should_only_change_view() {
        let message = prepare_message(9, 7, 11).transmute_header(|old, new: &mut PrepareHeader| {
            *new = old;
            new.view = 4;
            new.client = 17;
            new.request = 23;
        });
        let expected_identity = message.header().identity_checksum();
        let expected_op = message.header().op;
        let expected_client = message.header().client;
        let expected_request = message.header().request;

        let restamped = restamp_prepare_view(message.into_frozen(), 12).expect("valid prepare");
        let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &restamped[..size_of::<PrepareHeader>()],
        )
        .expect("restamped prepare header");

        assert_eq!(header.view, 12);
        assert_eq!(header.identity_checksum(), expected_identity);
        assert_eq!(header.op, expected_op);
        assert_eq!(header.client, expected_client);
        assert_eq!(header.request, expected_request);
    }

    #[test]
    fn given_truncated_buffer_when_restamping_should_reject() {
        let malformed: Frozen<MESSAGE_ALIGN> = Owned::<MESSAGE_ALIGN>::copy_from_slice(&[0]).into();

        assert!(restamp_prepare_view(malformed, 1).is_none());
    }

    #[test]
    fn given_restamped_lower_op_when_rebuilding_pipeline_should_keep_the_chain() {
        // A backup that missed op 9 journals the copy the view-3 primary
        // retransmits, restamped to view 3, while op 10 keeps the view-0 stamp it
        // arrived with. Promoted later, it rebuilds its pipeline from these headers.
        let retransmitted = restamp_prepare_view(prepare_message(9, 7, 11).into_frozen(), 3)
            .expect("valid prepare");
        let lower = *bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &retransmitted[..size_of::<PrepareHeader>()],
        )
        .expect("restamped prepare header");
        let upper = *prepare_message(10, lower.checksum, 13).header();
        assert!(upper.view < lower.view);

        let mut pipeline = LocalPipeline::new();
        pipeline.push(PipelineEntry::new(lower));
        pipeline.push(PipelineEntry::new(upper));

        assert_eq!(pipeline.prepare_count(), 2);
        assert!(pipeline.message_by_op_and_checksum(10, 13).is_some());
    }

    #[test]
    fn given_truncated_buffer_when_reading_frozen_prepare_should_reject() {
        let malformed: Frozen<MESSAGE_ALIGN> = Owned::<MESSAGE_ALIGN>::copy_from_slice(&[0]).into();

        assert!(matches!(
            frozen_prepare_header(&malformed),
            Err(PrepareReplicationError::MalformedPrepare)
        ));
    }

    #[test]
    fn given_a_primary_when_replicating_should_enqueue_every_backup_independently() {
        for count in [3, 5] {
            for primary in 0..count {
                for frozen in [false, true] {
                    let mut consensus = VsrConsensus::new(
                        1,
                        primary,
                        count,
                        0,
                        SpyBus::new(),
                        LocalPipeline::new(),
                    );
                    consensus.set_view(u32::from(primary));
                    consensus.set_log_view(u32::from(primary));
                    consensus.init();
                    let message = prepare_message(1, 0, 42).transmute_header(
                        |old, header: &mut PrepareHeader| {
                            *header = old;
                            header.view = u32::from(primary);
                        },
                    );
                    let result = if frozen {
                        futures::executor::block_on(replicate_frozen_prepare(
                            &consensus,
                            message.deep_copy().into_frozen(),
                        ))
                    } else {
                        futures::executor::block_on(replicate_prepare(&consensus, &message))
                    };
                    result.unwrap();
                    let sent = consensus.message_bus().sent.borrow();
                    let expected: Vec<_> = (0..count).filter(|peer| *peer != primary).collect();
                    assert_eq!(
                        sent.iter().map(|(peer, _)| *peer).collect::<Vec<_>>(),
                        expected
                    );
                    for (_, copy) in sent.iter() {
                        assert_eq!(copy.as_slice(), message.as_slice());
                        assert!(
                            copy.shares_allocation(&sent[0].1),
                            "fanout shares one wire allocation"
                        );
                    }
                    assert_eq!(consensus.commit_max(), 0, "enqueueing is not an ack");
                }
            }
        }
    }

    #[test]
    fn given_one_full_replica_queue_when_replicating_should_still_enqueue_the_healthy_backup() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();
        consensus
            .message_bus()
            .failures
            .borrow_mut()
            .insert(1, SendError::Backpressure);
        let result = futures::executor::block_on(replicate_frozen_prepare(
            &consensus,
            prepare_message(1, 0, 42).into_frozen(),
        ));
        assert!(
            result.is_err(),
            "the failed enqueue remains visible for retransmission"
        );
        assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 2]);
        assert_eq!(consensus.message_bus().sent.borrow()[0].0, 2);
    }

    #[test]
    fn given_a_backup_or_singleton_when_replicating_should_enqueue_nothing() {
        for count in [1, 3, 5] {
            for view in 0..count {
                for replica in 0..count {
                    if count > 1 && replica == view {
                        continue;
                    }
                    let consensus = VsrConsensus::new(
                        1,
                        replica,
                        count,
                        0,
                        SpyBus::new(),
                        LocalPipeline::new(),
                    );
                    consensus.init();
                    let prepare = prepare_message(1, 0, 42).transmute_header(
                        |old, header: &mut PrepareHeader| {
                            *header = old;
                            header.view = u32::from(view);
                        },
                    );
                    futures::executor::block_on(replicate_frozen_prepare(
                        &consensus,
                        prepare.into_frozen(),
                    ))
                    .unwrap();
                    assert!(consensus.message_bus().attempts.borrow().is_empty());
                }
            }
        }
    }

    #[test]
    fn given_an_enqueue_error_when_replicating_should_attempt_every_other_backup() {
        for error in [
            SendError::ReplicaNotConnected(1),
            SendError::ConnectionClosed,
            SendError::Backpressure,
            SendError::ReplicaRouteMissing(1),
            SendError::ReplicaForwardFailed(1),
            SendError::BusShuttingDown,
        ] {
            let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
            consensus.init();
            consensus
                .message_bus()
                .failures
                .borrow_mut()
                .insert(1, error);
            let result = futures::executor::block_on(replicate_frozen_prepare(
                &consensus,
                prepare_message(1, 0, 42).into_frozen(),
            ));
            assert!(result.is_err());
            assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 2]);
            assert_eq!(consensus.message_bus().sent.borrow()[0].0, 2);
        }
    }

    #[test]
    fn given_committed_prepare_when_selecting_replication_target_should_reject() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        let prepare = prepare_message(0, 0, 0);

        assert!(matches!(
            primary_sends_prepare(&consensus, prepare.header()),
            Err(PrepareReplicationError::CommittedPrepare {
                op: 0,
                commit_min: 0
            })
        ));
    }

    #[test]
    fn given_different_prepares_at_one_op_when_sealing_should_differ() {
        // The distinction the merge depends on: two prepares at one op number are
        // told apart, so a canonical header is distinguishable from a stale one.
        let first = PrepareHeader {
            command: Command::Prepare,
            operation: iggy_binary_protocol::Operation::CreateStream,
            op: 5,
            client: 1,
            request: 1,
            timestamp: 100,
            ..Default::default()
        };
        let second = PrepareHeader { client: 2, ..first };
        assert_ne!(
            first.identity_checksum(),
            second.identity_checksum(),
            "distinct prepares at the same op must not share an identity"
        );

        let body_differs = PrepareHeader {
            checksum_body: 7,
            ..first
        };
        assert_ne!(
            first.identity_checksum(),
            body_differs.identity_checksum(),
            "the body reaches the identity through checksum_body"
        );
    }

    #[test]
    fn loopback_push_and_drain() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();

        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert!(buf.is_empty());

        let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
        consensus.push_loopback(msg.into_generic());
        consensus.drain_loopback_into(&mut buf);
        assert_eq!(buf.len(), 1);
        buf.clear();
        consensus.drain_loopback_into(&mut buf);
        assert!(buf.is_empty());
    }

    #[test]
    fn loopback_notifier_registers_existing_work_and_only_notifies_new_edges() {
        let consensus = Rc::new(VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new()));
        consensus.init();
        let message =
            || Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).into_generic();
        consensus.push_loopback(message());
        let notifications = Rc::new(Cell::new(0));
        let observed = Rc::clone(&notifications);
        let owner = Rc::downgrade(&consensus);
        consensus.set_loopback_notifier(Some(crate::LoopbackNotifier::new(move || {
            assert!(
                owner.upgrade().unwrap().has_loopback(),
                "notification releases the queue borrow"
            );
            observed.set(observed.get() + 1);
        })));
        assert_eq!(notifications.get(), 1);
        consensus.push_loopback(message());
        assert_eq!(notifications.get(), 1);
        let mut messages = Vec::new();
        consensus.drain_loopback_into(&mut messages);
        assert_eq!(messages.len(), 2);
        consensus.push_loopback(message());
        assert_eq!(notifications.get(), 2);
        consensus.set_loopback_notifier(None);
        consensus.drain_loopback_into(&mut messages);
        consensus.push_loopback(message());
        assert_eq!(notifications.get(), 2, "retired owners do not notify");
    }

    #[test]
    fn loopback_cleared_on_view_change_reset() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();

        let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
        consensus.push_loopback(msg.into_generic());
        consensus.reset_view_change_state();
        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert!(buf.is_empty());
    }

    #[test]
    fn send_prepare_ok_pushes_to_loopback_when_primary() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();

        let prepare_header = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            view: 0,
            op: 0,
            checksum: 42,
            ..Default::default()
        };

        futures::executor::block_on(send_prepare_ok(&consensus, &prepare_header, true));

        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert_eq!(buf.len(), 1);
        assert_eq!(buf[0].header().command, Command::PrepareOk);

        let typed: Message<PrepareOkHeader> = buf
            .remove(0)
            .try_into_typed()
            .expect("loopback message must be PrepareOk");
        assert_eq!(typed.header().command, Command::PrepareOk);
    }

    /// A sender's suffix and matching body bytes for a replica that holds every op
    /// in `commit..=op` and can serve each body. Checksums derive from `(op, view)`
    /// so the hash chain connects, which the merge checks.
    fn dvc_with_full_suffix(
        replica: u8,
        view: u32,
        log_view: u32,
        op: u64,
        commit: u64,
    ) -> (iggy_binary_protocol::DoViewChangeHeader, Body) {
        dvc_with_suffix(replica, view, log_view, op, commit, None)
    }

    /// As [`dvc_with_full_suffix`], but `withhold_body` names one op whose present
    /// bit is cleared: header held, body unservable. A quorum where every sender
    /// withholds the same op decides nothing yet.
    fn dvc_with_suffix(
        replica: u8,
        view: u32,
        log_view: u32,
        op: u64,
        commit: u64,
        withhold_body: Option<u64>,
    ) -> (iggy_binary_protocol::DoViewChangeHeader, Body) {
        use iggy_binary_protocol::DoViewChangeHeader;

        let headers = suffix_headers(commit, op, log_view);
        let body = encode_body(&headers);
        let mut present = if headers.is_empty() {
            0
        } else {
            (1u128 << headers.len()) - 1
        };
        if let Some(withheld) = withhold_body
            && let Some(index) = headers.iter().position(|header| header.op == withheld)
        {
            present &= !(1u128 << index);
        }
        let header = DoViewChangeHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: u32::try_from(std::mem::size_of::<DoViewChangeHeader>() + body.len())
                .expect("synthetic DVC frame fits u32"),
            view,
            release: 0,
            command: Command::DoViewChange,
            replica,
            reserved_frame: [0; 66],
            op,
            commit,
            group: 0,
            log_view,
            flags: 0,
            reserved: [0; 3],
            incarnation: 0,
            reserved_tail: [0; 40],
            partition_incarnation: 0,
            nack_bitset: 0,
            present_bitset: present,
        };
        (header, body)
    }

    /// A DVC carrying `op` and `commit` only. Abstention: counts toward the
    /// view-change quorum, says nothing about any op.
    fn dvc_numbers_only(
        replica: u8,
        view: u32,
        log_view: u32,
        op: u64,
        commit: u64,
    ) -> (iggy_binary_protocol::DoViewChangeHeader, Body) {
        use iggy_binary_protocol::DoViewChangeHeader;

        let headers: Vec<PrepareHeader> = Vec::new();
        let body = encode_body(&headers);
        let header = DoViewChangeHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: u32::try_from(std::mem::size_of::<DoViewChangeHeader>() + body.len())
                .expect("synthetic DVC frame fits u32"),
            view,
            release: 0,
            command: Command::DoViewChange,
            replica,
            reserved_frame: [0; 66],
            op,
            commit,
            group: 0,
            log_view,
            flags: 0,
            reserved: [0; 3],
            incarnation: 0,
            reserved_tail: [0; 40],
            partition_incarnation: 0,
            nack_bitset: 0,
            present_bitset: 0,
        };
        (header, body)
    }

    /// Headers for `low..=high`, high-to-low as a suffix requires, sealed and
    /// chained the way a real producer writes them.
    ///
    /// Built ascending so each `parent` is the previous entry's real identity, then
    /// reversed. The decoder recomputes both, so fabricated checksums are rejected
    /// before the code under test sees them.
    fn suffix_headers(low: u64, high: u64, view: u32) -> Vec<PrepareHeader> {
        if high == 0 {
            return Vec::new();
        }
        let mut parent = 0u128;
        let mut ascending = Vec::new();
        for op in low.max(1)..=high {
            let mut header = PrepareHeader {
                command: Command::Prepare,
                cluster: 1,
                operation: iggy_binary_protocol::Operation::CreateStream,
                op,
                view,
                parent,
                // Strictly increasing with op, so the suffix reads decreasing.
                timestamp: op,
                // Zero so the DVC's own commit drives `commit_max`.
                commit: 0,
                ..Default::default()
            };
            header.checksum = header.identity_checksum();
            parent = header.checksum;
            ascending.push(header);
        }
        ascending.reverse();
        ascending
    }

    fn svc_header(replica: u8, view: u32) -> iggy_binary_protocol::StartViewChangeHeader {
        iggy_binary_protocol::StartViewChangeHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: u32::try_from(std::mem::size_of::<
                iggy_binary_protocol::StartViewChangeHeader,
            >())
            .expect("header fits u32"),
            view,
            release: 0,
            command: Command::StartViewChange,
            replica,
            reserved_frame: [0; 66],
            group: 0,
            partition_incarnation: 0,
            reserved: [0; 112],
        }
    }

    /// Install the suffix this replica would read from its own journal.
    fn install_local_suffix(
        consensus: &VsrConsensus<NoopBus, LocalPipeline>,
        op: u64,
        commit: u64,
        log_view: u32,
    ) {
        let headers = suffix_headers(commit, op, log_view);
        consensus.set_local_dvc_suffix(crate::dvc_merge::suffix_all_present(headers));
    }

    /// The view-change quorums of three replicas.
    const THREE_REPLICA_QUORUMS: MergeQuorums = MergeQuorums {
        view_change: 2,
        nack_prepare: 2,
        replica_count: 3,
        prepare_queue_ceiling: PREPARE_QUEUE_CEILING as u64,
        absence_nacks: true,
        empty_votes_max: 1,
        unservable_discards: false,
    };

    /// Op `COMMITTED` of view 2 committed at member 2 with its own ack and the
    /// ack member 0 sent before it lost its storage. Member 1 never received it.
    const COMMITTED: u64 = 5;

    /// A wiped metadata member votes at view 0 before it hears from the primary.
    /// Its vote and that of the member that never received the op must not end
    /// the view's log below the op, whichever of its votes is recorded first.
    #[test]
    fn given_a_wiped_member_at_view_0_when_it_merges_with_a_member_short_of_a_committed_op_should_keep_the_op_or_wait()
     {
        for votes_first in [true, false] {
            let wiped = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
            wiped.init();
            wiped.begin_storage_recovery();
            wiped.set_local_dvc_suffix(DvcSuffix::empty());

            // View 3 names member 0 the candidate.
            if votes_first {
                let _ = wiped.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));
            }
            let (short, body) = dvc_with_full_suffix(1, 3, 2, COMMITTED - 1, COMMITTED - 1);
            let _ = wiped.handle_do_view_change(PlaneKind::Metadata, &short, &body);

            assert!(
                wiped
                    .pending_view_log()
                    .is_none_or(|log| log.op_head >= COMMITTED),
                "votes_first={votes_first}: the merge discarded op {COMMITTED}, which member 0 \
                 acknowledged before the wipe"
            );
            let (holder, body) = dvc_with_full_suffix(2, 3, 2, COMMITTED, COMMITTED - 1);
            let _ = wiped.handle_do_view_change(PlaneKind::Metadata, &holder, &body);
            assert!(
                wiped
                    .pending_view_log()
                    .is_some_and(|log| log.op_head >= COMMITTED),
                "votes_first={votes_first}: every replica reported, so the view keeps the op \
                 the primary holds"
            );

            wiped.settle_view_log_proof();
            assert!(
                wiped.is_storage_recovering(),
                "votes_first={votes_first}: a primary-elect has not started its view"
            );
            let _ = wiped.start_pending_view(PlaneKind::Metadata);
            assert_eq!(wiped.status(), crate::Status::Normal);
            assert!(
                !wiped.is_storage_recovering(),
                "votes_first={votes_first}: the view started from every replica's log"
            );
        }
    }

    /// The flag stays through a view change and an adopted view, and clears
    /// once the journal holds the log of a view the replica is normal in.
    #[test]
    fn given_storage_recovery_when_the_view_log_settles_should_clear_only_in_a_normal_view() {
        let voting = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        voting.init();
        voting.begin_storage_recovery();
        let _ = voting.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 4));
        assert_eq!(voting.status(), crate::Status::ViewChange);
        voting.settle_view_log_proof();
        assert!(
            voting.is_storage_recovering(),
            "a view change is no normal view"
        );

        let normal = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        normal.init();
        normal.begin_storage_recovery();
        assert!(
            normal.is_storage_recovering(),
            "init alone proves no view log"
        );
        normal.settle_view_log_proof();
        assert!(!normal.is_storage_recovering());
    }

    #[test]
    fn given_a_copy_without_a_history_record_when_it_adopts_a_start_view_should_acknowledge_nothing()
     {
        let copy = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        copy.init();
        copy.set_copy_history(crate::CopyHistory::Unbuilt);
        let (start_view, body) = start_view_with_suffix(1, 1, 5, 3, true);

        let actions = copy.handle_start_view(PlaneKind::Partitions, &start_view, &body);

        assert_eq!(copy.view(), 1, "the copy adopts the view");
        assert!(
            !actions
                .iter()
                .any(|action| matches!(action, VsrAction::SendPrepareOk { .. })),
            "{actions:?}"
        );
    }

    #[test]
    fn given_a_partition_copy_when_its_storage_recovery_begins_should_write_no_superblock_for_it() {
        const PARTITION_GROUP: u64 = 7;
        let copy = VsrConsensus::new(1, 0, 3, PARTITION_GROUP, NoopBus, LocalPipeline::new());
        copy.begin_storage_recovery();

        assert!(
            !copy.needs_superblock_persist(),
            "a restart fences the copy again from its own files"
        );
        assert!(!copy.vsr_state(0, 0).storage_recovering);
    }

    #[test]
    fn given_a_partially_repaired_disk_when_restarting_again_should_keep_its_recovery_fence() {
        let lost = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
        lost.begin_storage_recovery();
        assert!(lost.needs_superblock_persist());
        let bytes = lost.vsr_state(0, 0).to_bytes();
        let record = crate::VsrState::try_from(bytes.as_slice()).expect("durable state");
        let restored = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
        restored.restore_history(crate::HistoryRecovery::Unproven, (0, 0), Some(&record));
        assert!(restored.is_storage_recovering());
    }

    #[test]
    fn given_a_wiped_voter_when_recovering_its_view_should_require_fresh_distinct_voters() {
        let wiped = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        let nonce = (19_u128 << 64) | 7;
        wiped.init_as_backup();
        wiped.set_incarnation(nonce);
        wiped.require_recovery_view();
        let request = wiped.storage_view_probe();
        let mut stale = VsrConsensus::new(1, 1, 3, 0, NoopBus, LocalPipeline::new());
        stale.set_view(1);
        stale.mark_superblock_durable(1, 0);
        stale.set_incarnation(21);
        let answer = registered_reply(&stale, &wiped, &request);
        let mut wrong_nonce = *answer.header();
        wrong_nonce.observed_op += 1;
        wiped.handle_storage_view(&wrong_nonce);
        for member in [0, 5] {
            let mut foreign = *answer.header();
            foreign.replica = member;
            foreign.view = 50;
            assert!(wiped.handle_storage_view(&foreign).is_none());
        }
        wiped.handle_storage_view(answer.header());
        wiped.handle_storage_view(answer.header());
        assert!(wiped.awaits_recovery_view());
        assert_eq!(wiped.view(), 0);
        let (mut old_primary, body) = start_view_with_suffix(1, 1, 0, 0, false);
        old_primary.incarnation = nonce;
        let _ = wiped.handle_start_view(PlaneKind::Metadata, &old_primary, &body);
        assert_eq!(wiped.status(), crate::Status::Recovering);
        let mut latest = VsrConsensus::new(1, 2, 3, 0, NoopBus, LocalPipeline::new());
        latest.set_view(5);
        latest.mark_superblock_durable(5, 0);
        latest.set_incarnation(22);
        let reply = registered_reply(&latest, &wiped, &request);
        wiped.handle_storage_view(reply.header());
        assert!(!wiped.awaits_recovery_view());
        assert_eq!(wiped.view(), 5);
        assert!(wiped.is_storage_recovering());
        let _ = wiped.handle_start_view(PlaneKind::Metadata, &old_primary, &body);
        assert_eq!(wiped.status(), crate::Status::Recovering);
        let (mut primary, body) = start_view_with_suffix(2, 5, 0, 0, false);
        let _ = wiped.handle_start_view(PlaneKind::Metadata, &primary, &body);
        assert_eq!(wiped.status(), crate::Status::Recovering);
        primary.incarnation = nonce;
        let _ = wiped.handle_start_view(PlaneKind::Metadata, &primary, &body);
        assert_eq!(wiped.status(), crate::Status::Normal);
    }

    #[test]
    fn given_an_unregistered_prober_when_its_challenge_answer_registers_it_should_answer_its_probe_at_once()
     {
        let prober = VsrConsensus::new(1, 0, 2, 0, NoopBus, LocalPipeline::new());
        prober.init_as_backup();
        prober.set_incarnation(7);
        prober.require_recovery_view();
        let responder = VsrConsensus::new(1, 1, 2, 0, NoopBus, LocalPipeline::new());
        responder.init_as_backup();
        responder.set_incarnation(8);

        let challenge = responder
            .handle_storage_view(prober.storage_view_probe().header())
            .expect("an unregistered prober is challenged");
        let registration = prober
            .handle_storage_view(challenge.header())
            .expect("a challenge is always answered");
        let reply = responder
            .handle_storage_view(registration.header())
            .expect("the registration answers the probe that drew it");

        assert!(prober.handle_storage_view(reply.header()).is_none());
        assert!(
            !prober.awaits_recovery_view(),
            "one probe bounds the view, with no second send"
        );
    }

    #[test]
    fn given_a_voter_that_never_answers_when_probing_should_probe_only_it_and_back_off() {
        let prober = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        prober.init_as_backup();
        prober.set_incarnation(7);
        prober.require_recovery_view();
        prober.record_recovery_view(RecoveryReply {
            member: 1,
            view: 0,
            trusted: true,
            history: crate::CopyHistory::Recorded,
            unserved: false,
        });
        assert_eq!(prober.recovery_view_awaited(), 1 << 2);

        let mut sends = Vec::new();
        for tick in 0..2_000_u64 {
            prober.tick_clock().advance();
            if prober
                .tick(PlaneKind::Partitions)
                .iter()
                .any(|action| matches!(action, VsrAction::SendRequestStartView { .. }))
            {
                sends.push(tick);
            }
        }

        let base = TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS;
        let silent_from = usize::try_from(PROBE_ATTEMPTS_MAX).expect("probe attempts");
        assert!(sends.len() > silent_from + 2, "it keeps probing: {sends:?}");
        assert!(
            sends[silent_from..]
                .windows(2)
                .all(|pair| pair[1] - pair[0] >= 2 * base),
            "once the voter stayed silent, each probe waits at least twice the interval: \
             {sends:?}"
        );
    }

    #[test]
    fn given_an_awaited_voter_whose_own_probe_arrives_when_ticking_should_probe_it_at_once() {
        let prober = VsrConsensus::new(1, 0, 2, 0, NoopBus, LocalPipeline::new());
        prober.init_as_backup();
        prober.set_incarnation(7);
        prober.require_recovery_view();
        let returning = VsrConsensus::new(1, 1, 2, 0, NoopBus, LocalPipeline::new());
        returning.init_as_backup();
        returning.set_incarnation(8);
        returning.require_recovery_view();

        let _ = prober.handle_storage_view(returning.storage_view_probe().header());

        assert!(
            prober
                .tick(PlaneKind::Partitions)
                .iter()
                .any(|action| matches!(action, VsrAction::SendRequestStartView { .. })),
            "the backoff does not delay a voter that came back"
        );
    }

    #[test]
    fn given_the_answer_that_bounds_the_view_when_the_next_tick_runs_should_request_the_start_view()
    {
        let prober = VsrConsensus::new(1, 0, 2, 0, NoopBus, LocalPipeline::new());
        prober.init_as_backup();
        prober.set_incarnation(7);
        prober.require_recovery_view();
        prober.record_recovery_view(RecoveryReply {
            member: 1,
            view: 0,
            trusted: true,
            history: crate::CopyHistory::Recorded,
            unserved: false,
        });

        assert!(!prober.awaits_recovery_view());
        assert!(
            prober
                .tick(PlaneKind::Partitions)
                .iter()
                .any(|action| matches!(action, VsrAction::SendRequestStartView { .. })),
            "the bound view asks its primary at once, not one interval later"
        );
    }

    #[test]
    fn given_seven_empty_voters_when_bootstrapping_should_wait_for_the_whole_roster() {
        let fresh = VsrConsensus::new(1, 0, 7, 0, NoopBus, LocalPipeline::new());
        fresh.set_incarnation(9);
        fresh.require_recovery_view();
        for member in 1..7 {
            fresh.record_recovery_view(RecoveryReply {
                member,
                view: 0,
                trusted: false,
                history: crate::CopyHistory::Recorded,
                unserved: false,
            });
            assert_eq!(fresh.awaits_recovery_view(), member < 6, "member {member}");
        }
        assert!(fresh.is_storage_recovering());
    }

    /// Member 0's `DoViewChange` for view 2 is held while its disk is wiped and
    /// its new life rejoins view 1, where it may acknowledge. The held vote must
    /// not let the candidate start view 2 from the earlier life's log.
    #[test]
    fn given_a_wiped_voter_whose_earlier_do_view_change_is_held_when_its_new_life_rejoined_should_not_count_it()
     {
        const WIPED: u8 = 0;
        const PRIMARY: u8 = 1;
        const CANDIDATE: u8 = 2;
        let earlier = voter_in_view(WIPED, 1, 10);
        let held = held_do_view_change(&earlier, CANDIDATE);

        let primary = voter_in_view(PRIMARY, 1, 20);
        let candidate = voter_in_view(CANDIDATE, 1, 30);
        let wiped = VsrConsensus::new(1, WIPED, 3, 0, NoopBus, LocalPipeline::new());
        wiped.init_as_backup();
        wiped.set_incarnation(11);
        wiped.require_recovery_view();
        recover_from(&wiped, &[&primary, &candidate]);
        assert_eq!(wiped.view(), 1, "both peers report view 1");

        let _ = deliver_vote(&candidate, &held);
        assert_eq!(
            (candidate.status(), candidate.view()),
            (Status::Normal, 1),
            "the candidate counted the earlier life's vote after the new life rejoined view 1"
        );
    }

    /// Member 2's new life fills its entry while a challenge to its dead life is
    /// outstanding. The dead life's late answer must not register it again, or
    /// its held `DoViewChange` would count after the new life acted.
    #[test]
    fn given_a_fill_while_a_challenge_is_outstanding_when_the_dead_life_answers_late_should_refuse_its_do_view_change()
     {
        const PRIMARY: u8 = 0;
        const RESTARTED: u8 = 1;
        const WIPED: u8 = 2;
        const RESTARTED_INCARNATION: u128 = 30;
        let dead = voter_in_view(WIPED, 3, 40);
        let held = held_do_view_change(&dead, PRIMARY);
        let mut restarted = VsrConsensus::new(1, RESTARTED, 3, 0, NoopBus, LocalPipeline::new());
        restarted.set_view(3);
        restarted.set_log_view(3);
        restarted.mark_superblock_durable(3, 3);
        restarted.init_as_backup();
        restarted.set_incarnation(RESTARTED_INCARNATION);
        restarted.require_recovery_view();

        let challenge = restarted
            .handle_storage_view(dead.storage_view_probe().header())
            .expect("an unregistered prober is challenged");
        let late_answer = dead
            .handle_storage_view(challenge.header())
            .expect("a challenge is always answered");
        let live = VsrConsensus::new(1, WIPED, 3, 0, NoopBus, LocalPipeline::new());
        live.init_as_backup();
        live.set_incarnation(41);
        live.require_recovery_view();
        let probe = restarted.storage_view_probe();
        let primary = voter_in_view(PRIMARY, 3, 20);
        for responder in [&live, &primary] {
            let reply = registered_reply(responder, &restarted, &probe);
            assert!(restarted.handle_storage_view(reply.header()).is_none());
        }
        assert!(!restarted.awaits_recovery_view());
        assert!(
            restarted
                .handle_storage_view(late_answer.header())
                .is_none()
        );
        let (mut start_view, body) = start_view_with_suffix(PRIMARY, 3, 0, 0, false);
        start_view.incarnation = RESTARTED_INCARNATION;
        let _ = restarted.handle_start_view(PlaneKind::Metadata, &start_view, &body);
        assert_eq!(restarted.status(), Status::Normal);

        let actions = deliver_vote(&restarted, &held);
        assert_eq!((restarted.status(), restarted.view()), (Status::Normal, 3));
        assert!(
            matches!(
                actions.as_slice(),
                [VsrAction::SendRecoveryChallenge { member: WIPED, .. }]
            ),
            "the dead life's vote is refused and its sender challenged: {actions:?}"
        );
    }

    /// A candidate that entered view 2 has not written it, so its reply would name
    /// view 1 and a voter recovering on that floor could act there without it.
    #[test]
    fn given_a_responder_whose_view_is_not_durable_should_withhold_its_recovery_reply_until_it_is()
    {
        const VOTER: u8 = 0;
        const PROBER: u8 = 1;
        const CANDIDATE: u8 = 2;
        let voter = voter_in_view(VOTER, 1, 10);
        let candidate = voter_in_view(CANDIDATE, 1, 30);
        register_boot(&candidate, &voter);
        let vote = held_do_view_change(&voter, CANDIDATE);
        let _ = deliver_vote(&candidate, &vote);
        assert_eq!(candidate.view(), 2, "the registered voter's vote counts");

        let prober = VsrConsensus::new(1, PROBER, 3, 0, NoopBus, LocalPipeline::new());
        prober.init_as_backup();
        prober.set_incarnation(11);
        prober.require_recovery_view();
        let probe = prober.storage_view_probe();
        let challenge = candidate
            .handle_storage_view(probe.header())
            .expect("an unregistered prober is challenged");
        let answer = prober
            .handle_storage_view(challenge.header())
            .expect("a challenge is always answered");
        assert!(candidate.handle_storage_view(answer.header()).is_none());
        assert!(
            candidate.handle_storage_view(probe.header()).is_none(),
            "a reply before the view is durable would name view 1"
        );

        candidate.mark_superblock_durable(candidate.view(), candidate.log_view());
        let reply = candidate
            .handle_storage_view(probe.header())
            .expect("a durable view is reported");
        assert_eq!(reply.header().view, 2);
    }

    /// Two of three voters hold no history record and vote with placeholders. One
    /// storage fault leaves at most one of them a former acknowledger.
    #[test]
    fn given_two_placeholders_without_a_history_record_when_the_holder_merges_should_decide_the_view()
     {
        let candidate = voter_in_view(0, 2, 10);
        let unrecorded = [unrecorded_voter(1, 11), unrecorded_voter(2, 12)];
        for voter in &unrecorded {
            register_boot(&candidate, voter);
        }
        while !candidate.votes_to_leave_view() {
            advance_and_tick(&candidate, PlaneKind::Metadata);
        }
        for voter in &unrecorded {
            let vote = placeholder_frame(voter, 3);
            let _ = deliver_vote(&candidate, &vote);
        }
        assert_eq!(candidate.view(), 3);
        assert!(
            candidate.status() == Status::Normal || candidate.view_log_is_pending(),
            "the merge never decided the view: {:?}",
            candidate.status()
        );
    }

    /// A copy gone from its disk hid an acknowledgement only behind the one
    /// storage fault, so the placeholder without a record beside it hides none.
    #[test]
    fn given_placeholders_from_a_gone_copy_and_one_without_a_record_when_the_holder_merges_should_decide_the_view()
     {
        let candidate = voter_in_view(0, 2, 10);
        let unrecorded = unrecorded_voter(1, 11);
        let gone = unrecorded_voter(2, 12);
        gone.set_copy_history(crate::CopyHistory::Gone);
        for voter in [&unrecorded, &gone] {
            register_boot(&candidate, voter);
        }
        while !candidate.votes_to_leave_view() {
            advance_and_tick(&candidate, PlaneKind::Metadata);
        }
        for voter in [&unrecorded, &gone] {
            let vote = placeholder_frame(voter, 3);
            let _ = deliver_vote(&candidate, &vote);
        }
        assert_eq!(candidate.view(), 3);
        assert!(
            candidate.status() == Status::Normal || candidate.view_log_is_pending(),
            "the merge never decided the view: {:?}",
            candidate.status()
        );
    }

    /// Two copies gone from their disks can both have acknowledged, which
    /// reaches the replication quorum of three voters.
    #[test]
    fn given_placeholders_from_two_gone_copies_when_merging_should_wait() {
        let candidate = voter_in_view(0, 2, 10);
        let gone = [unrecorded_voter(1, 11), unrecorded_voter(2, 12)];
        for voter in &gone {
            voter.set_copy_history(crate::CopyHistory::Gone);
            register_boot(&candidate, voter);
        }
        while !candidate.votes_to_leave_view() {
            advance_and_tick(&candidate, PlaneKind::Metadata);
        }
        for voter in &gone {
            let vote = placeholder_frame(voter, 3);
            let _ = deliver_vote(&candidate, &vote);
        }
        assert_eq!(
            (candidate.status(), candidate.view()),
            (Status::ViewChange, 3)
        );
        assert!(!candidate.view_log_is_pending());
    }

    /// Among three voters without a servable history, one copy gone from its
    /// disk leaves nothing acknowledged, two can have acknowledged, and a
    /// holder of a record always can.
    #[test]
    fn given_copies_gone_from_their_disks_when_established_should_elect_fresh_only_below_a_replication_quorum()
     {
        const UNRECORDED: (bool, bool) = (false, false);
        const GONE: (bool, bool) = (false, true);
        const HELD: (bool, bool) = (true, false);
        for (self_gone, peers, fresh) in [
            (false, [UNRECORDED, GONE], true),
            (true, [UNRECORDED, UNRECORDED], true),
            (false, [GONE, GONE], false),
            (true, [UNRECORDED, GONE], false),
            (false, [GONE, HELD], false),
        ] {
            let lost = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
            lost.set_incarnation(9);
            lost.set_copy_history(crate::CopyHistory::from_storage(false, self_gone));
            lost.set_recovery_election_allowed(false);
            lost.require_recovery_view();
            for (member, (history_recorded, history_gone)) in [(1, peers[0]), (2, peers[1])] {
                lost.record_recovery_view(RecoveryReply {
                    member,
                    view: 0,
                    trusted: false,
                    history: crate::CopyHistory::from_storage(history_recorded, history_gone),
                    unserved: !history_recorded,
                });
            }
            assert!(!lost.awaits_recovery_view());
            assert_eq!(
                lost.recovery_election_allowed(),
                fresh,
                "self gone {self_gone}, peers {peers:?}"
            );
        }
    }

    /// A placeholder from a member that holds a record can hide what it
    /// acknowledged, and so can one of the placeholders without a record, so
    /// together they reach the replication quorum of three voters.
    #[test]
    fn given_placeholders_from_a_record_holder_and_one_without_when_merging_should_wait() {
        let candidate = voter_in_view(0, 2, 10);
        let unrecorded = unrecorded_voter(1, 11);
        let recorded = unrecorded_voter(2, 12);
        recorded.set_copy_history(crate::CopyHistory::Recorded);
        for voter in [&unrecorded, &recorded] {
            register_boot(&candidate, voter);
        }
        while !candidate.votes_to_leave_view() {
            advance_and_tick(&candidate, PlaneKind::Metadata);
        }
        for voter in [&unrecorded, &recorded] {
            let vote = placeholder_frame(voter, 3);
            let _ = deliver_vote(&candidate, &vote);
        }
        assert_eq!(
            (candidate.status(), candidate.view()),
            (Status::ViewChange, 3)
        );
        assert!(!candidate.view_log_is_pending());
    }

    /// The only holder of a record among three voters cannot commit before
    /// the other two installed a copy, so it has to serve them one.
    #[test]
    fn given_too_few_history_holders_at_recovery_when_asked_should_need_a_transfer_to_commit() {
        for (holders, needs_transfer) in [(&[][..], true), (&[1][..], false)] {
            let holder = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
            holder.set_incarnation(9);
            assert!(
                !holder.commits_need_a_transfer(),
                "nothing is known before recovery"
            );
            holder.require_recovery_view();
            for member in [1, 2] {
                holder.record_recovery_view(RecoveryReply {
                    member,
                    view: 0,
                    trusted: false,
                    history: crate::CopyHistory::from_storage(holders.contains(&member), false),
                    unserved: !holders.contains(&member),
                });
            }
            assert!(!holder.awaits_recovery_view());
            assert_eq!(
                holder.commits_need_a_transfer(),
                needs_transfer,
                "{holders:?}"
            );
            if !needs_transfer {
                // The peer that held a record lost its disk and waits for the transfer too.
                register_boot(&holder, &unrecorded_voter(1, 31));
                assert!(holder.commits_need_a_transfer());
            }
        }
    }

    /// S answers view 5 with a no-record placeholder, then joins view 4 and gets
    /// its record. Acknowledging K there would let the seated placeholder hide K
    /// from the merge of view 5.
    #[test]
    fn given_a_placeholder_for_the_next_view_when_its_sender_joins_its_own_view_should_acknowledge_nothing_there()
     {
        const S: u8 = 0;
        const P: u8 = 1;
        const C: u8 = 2;
        const S_INCARNATION: u128 = 10;
        let mut waiting = VsrConsensus::new(1, S, 3, 0, NoopBus, LocalPipeline::new());
        waiting.set_view(4);
        waiting.mark_superblock_durable(4, 0);
        waiting.set_incarnation(S_INCARNATION);
        waiting.set_copy_history(crate::CopyHistory::Unbuilt);
        waiting.set_recovered_log_complete(false);
        waiting.set_recovery_election_allowed(false);
        waiting.init_as_backup();
        waiting.begin_view_probe();
        let placeholder =
            waiting.handle_start_view_change(PlaneKind::Metadata, start_view_change(5, C).header());
        assert!(
            matches!(placeholder.as_slice(), [action] if action.is_empty_vote()),
            "the waiting copy answers with a placeholder: {placeholder:?}"
        );

        let (mut start_view, body) = start_view_with_suffix(P, 4, 0, 0, false);
        start_view.incarnation = S_INCARNATION;
        let _ = waiting.handle_start_view(PlaneKind::Metadata, &start_view, &body);
        waiting.settle_view_log_proof();
        waiting.set_copy_history(crate::CopyHistory::Recorded);
        assert_eq!((waiting.status(), waiting.view()), (Status::Normal, 4));
        waiting.sequencer().set_sequence(1);
        let k = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            view: 4,
            op: 1,
            checksum: 42,
            ..Default::default()
        };
        assert!(
            !futures::executor::block_on(send_prepare_ok(&waiting, &k, true)),
            "a copy that voted in view 5 acknowledged in view 4"
        );

        // C gives up on view 5 and votes for view 7. S joins with a journal
        // vote, adopts P's view 7 and acknowledges again.
        let _ =
            waiting.handle_start_view_change(PlaneKind::Metadata, start_view_change(7, C).header());
        assert_eq!((waiting.status(), waiting.view()), (Status::ViewChange, 7));
        let (start_view, body) = start_view_with_suffix(P, 7, 1, 0, false);
        let _ = waiting.handle_start_view(PlaneKind::Metadata, &start_view, &body);
        waiting.settle_view_log_proof();
        assert_eq!((waiting.status(), waiting.view()), (Status::Normal, 7));
        let k_in_seven = PrepareHeader { view: 7, ..k };
        assert!(futures::executor::block_on(send_prepare_ok(
            &waiting,
            &k_in_seven,
            true
        )));
    }

    /// A vote an earlier life left seated must not count once the candidate
    /// registered the sender's next life, whatever that life since did.
    #[test]
    fn given_a_seated_placeholder_when_its_sender_registers_a_new_life_should_unseat_it() {
        let candidate = voter_in_view(0, 2, 10);
        let earlier = unrecorded_voter(1, 11);
        let other = unrecorded_voter(2, 12);
        for voter in [&earlier, &other] {
            register_boot(&candidate, voter);
        }
        while !candidate.votes_to_leave_view() {
            advance_and_tick(&candidate, PlaneKind::Metadata);
        }
        let vote = placeholder_frame(&earlier, 3);
        let _ = deliver_vote(&candidate, &vote);
        assert_eq!(
            (candidate.status(), candidate.view()),
            (Status::ViewChange, 3)
        );

        let next_life = unrecorded_voter(1, 21);
        let _ = candidate.take_reregistered();
        register_boot(&candidate, &next_life);
        assert_eq!(candidate.take_reregistered(), 1 << 1);
        let vote = placeholder_frame(&other, 3);
        let _ = deliver_vote(&candidate, &vote);
        assert_eq!(
            candidate.status(),
            Status::ViewChange,
            "the earlier life's placeholder still counted"
        );
        assert!(!candidate.view_log_is_pending());
    }

    /// The only holder elected with a peer that held a record, which then lost
    /// its disk and waits for the transfer too.
    #[test]
    fn given_a_holder_that_lost_its_record_after_recovery_when_asked_should_need_a_transfer_to_commit()
     {
        let holder = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        holder.set_incarnation(9);
        holder.require_recovery_view();
        for (member, history_recorded) in [(1, true), (2, false)] {
            holder.record_recovery_view(RecoveryReply {
                member,
                view: 0,
                trusted: false,
                history: crate::CopyHistory::from_storage(history_recorded, false),
                unserved: !history_recorded,
            });
        }
        assert!(!holder.commits_need_a_transfer());

        let prior = voter_in_view(1, 0, 30);
        let delayed = registered_reply(&prior, &holder, &holder.storage_view_probe());
        register_boot(&holder, &unrecorded_voter(1, 31));
        assert!(holder.commits_need_a_transfer());
        holder.handle_storage_view(delayed.header());
        assert!(holder.commits_need_a_transfer());
    }

    /// P built it, S never did, and X lost its copy with its disk and waits for
    /// a transfer without saying it holds no record.
    #[test]
    fn given_a_peer_that_waits_for_its_transfer_when_asked_should_need_a_transfer_to_commit() {
        let builder = voter_in_view(0, 2, 9);
        register_boot(&builder, &unrecorded_voter(1, 31));
        let waiting = VsrConsensus::new(1, 2, 3, 0, NoopBus, LocalPipeline::new());
        waiting.set_incarnation(32);
        waiting.set_recovered_log_complete(false);
        register_boot(&builder, &waiting);
        assert!(builder.commits_need_a_transfer());
    }

    /// The only builder stayed up, and the two members that restarted after
    /// the create hold no record of it.
    #[test]
    fn given_a_builder_without_a_recovery_this_boot_when_both_peers_hold_no_record_should_need_a_transfer_to_commit()
     {
        let builder = voter_in_view(0, 2, 9);
        assert!(!builder.commits_need_a_transfer());
        register_boot(&builder, &unrecorded_voter(1, 31));
        assert!(
            !builder.commits_need_a_transfer(),
            "one peer may still hold one"
        );
        register_boot(&builder, &unrecorded_voter(2, 32));
        assert!(builder.commits_need_a_transfer());
    }

    /// Only a partition group whose every voter holds no record elects fresh.
    #[test]
    fn given_voters_without_a_history_record_when_established_should_elect_fresh_only_a_partition_none_holds()
     {
        for (group, peer_recorded, fresh) in [
            (0, false, true),
            (0, true, false),
            (METADATA_GROUP, false, false),
        ] {
            let lost = VsrConsensus::new(1, 0, 3, group, NoopBus, LocalPipeline::new());
            lost.set_incarnation(9);
            lost.set_copy_history(crate::CopyHistory::Unbuilt);
            lost.set_recovery_election_allowed(false);
            lost.require_recovery_view();
            for (member, history_recorded) in [(1, false), (2, peer_recorded)] {
                lost.record_recovery_view(RecoveryReply {
                    member,
                    view: 0,
                    trusted: false,
                    history: crate::CopyHistory::from_storage(history_recorded, false),
                    unserved: !history_recorded,
                });
            }
            assert!(!lost.awaits_recovery_view());
            assert_eq!(
                lost.recovery_election_allowed(),
                fresh,
                "group {group:#x}, {peer_recorded}"
            );
        }
    }

    #[test]
    fn given_a_pending_history_record_when_acknowledging_should_withhold_the_ack() {
        let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();
        consensus.set_copy_history(crate::CopyHistory::Unbuilt);
        let prepare = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            checksum: 42,
            ..Default::default()
        };

        assert!(!futures::executor::block_on(send_prepare_ok(
            &consensus, &prepare, true
        )));
        assert!(consensus.message_bus().sent.borrow().is_empty());
        consensus.set_copy_history(crate::CopyHistory::Recorded);
        assert!(futures::executor::block_on(send_prepare_ok(
            &consensus, &prepare, true
        )));
    }

    /// A member that acked an op, lost its storage and installed a transfer below
    /// the op holds no body above the checkpoint, so its vote nacks the op.
    #[test]
    fn given_a_member_that_acked_before_losing_its_storage_when_it_votes_after_a_prefix_transfer_should_keep_the_op_or_wait()
     {
        let blank_with_nack = {
            let mut headers = suffix_headers(COMMITTED - 1, COMMITTED, 2);
            headers[0] = dvc_blank(COMMITTED);
            DvcSuffix::new(headers, 0b01, 0)
        };
        let header_without_body = DvcSuffix::new(suffix_headers(COMMITTED - 1, COMMITTED, 2), 0, 0);
        for (case, local) in [
            ("blank with its nack bit", blank_with_nack),
            ("header without its body", header_without_body),
        ] {
            let mut restored = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
            restored.set_view(2);
            restored.set_log_view(2);
            // The checkpoint the transfer installed, and the commit point and
            // head the adopted `StartView` announced.
            restored.restore_commit_state(COMMITTED - 2, COMMITTED - 1);
            restored.sequencer().set_sequence(COMMITTED);
            restored.init();
            restored.begin_storage_recovery();
            restored.set_local_dvc_suffix(local);

            // Member 1 left view 2 already, so member 0 joins its vote.
            let actions = restored.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 4));
            let Some(VsrAction::SendDoViewChange {
                log_view,
                op,
                commit,
                suffix,
                untrusted_log,
                log_scanned,
                ..
            }) = actions
                .into_iter()
                .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
            else {
                panic!("{case}: member 0 votes in view 4");
            };
            let mut quorum = dvc_quorum_array_empty();
            dvc_record(
                &mut quorum,
                StoredDvc {
                    replica: 0,
                    log_view,
                    op,
                    commit,
                    suffix,
                    untrusted_log,
                    log_scanned,
                },
            );
            dvc_record(
                &mut quorum,
                StoredDvc {
                    replica: 1,
                    log_view: 2,
                    op: COMMITTED - 1,
                    commit: COMMITTED - 1,
                    suffix: suffix_all_present(suffix_headers(COMMITTED - 1, COMMITTED - 1, 2)),
                    untrusted_log: false,
                    log_scanned: true,
                },
            );

            assert!(
                !matches!(
                    merge_view_change(&quorum, THREE_REPLICA_QUORUMS),
                    MergeOutcome::Ready(ref log) if log.op_head < COMMITTED
                ),
                "{case}: the merge discarded op {COMMITTED}, which member 0 acknowledged"
            );
            dvc_record(
                &mut quorum,
                StoredDvc {
                    replica: 2,
                    log_view: 2,
                    op: COMMITTED,
                    commit: COMMITTED - 1,
                    suffix: suffix_all_present(suffix_headers(COMMITTED - 1, COMMITTED, 2)),
                    untrusted_log: false,
                    log_scanned: true,
                },
            );
            assert!(
                matches!(
                    merge_view_change(&quorum, THREE_REPLICA_QUORUMS),
                    MergeOutcome::Ready(ref log) if log.op_head >= COMMITTED
                ),
                "{case}: with the primary's vote the view keeps op {COMMITTED}"
            );
        }
    }

    /// The replica that prepared the head is gone for good, one survivor holds its
    /// header without the body and the other never had it. Both survivors are
    /// outside the ack set, so the op is truncated and the view starts. Counting the
    /// header-only sender as neither copy nor nack instead waits for the crashed
    /// replica forever.
    #[test]
    fn given_a_crashed_body_holder_when_merging_should_truncate_and_start_the_view() {
        // View 3 of 3 replicas elects this one.
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(4);
        // Bit 0 is op 4: its header, never journaled.
        let local = suffix_headers(2, 4, 0);
        consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(local, 0, 0b110));

        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

        // Replica 1 stops at op 3. Replica 2 held the only body and never reports.
        let (dvc, body) = dvc_with_suffix(1, 3, 0, 3, 2, None);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        let pending = consensus
            .pending_view_log()
            .expect("two senders outside op 4's ack set decide it without replica 2");
        assert_eq!(
            pending.op_head, 3,
            "op 4 never committed, so it is truncated"
        );
        assert_eq!(pending.commit_max, 2);
    }

    /// The shard's refresh, gate included: it re-reads the journal only when the
    /// snapshot no longer describes it (`refresh_metadata_dvc_suffix`).
    fn refresh_local_suffix_if_stale(
        consensus: &VsrConsensus<NoopBus, LocalPipeline>,
        journal: crate::view_change_quorum::DvcSuffix,
    ) {
        if consensus.local_dvc_suffix_stale() {
            consensus.set_local_dvc_suffix(journal);
        }
    }

    /// A backup that adopted a `StartView` sits at the announced head with the
    /// bodies still missing, so repair filling one moves neither the head nor the
    /// commit point. Tag the snapshot by those two alone and it keeps reading as
    /// current, which the merge takes as proof this replica never journaled the op.
    #[test]
    fn given_a_repaired_body_under_an_unmoved_head_when_tagging_should_read_the_snapshot_stale() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(4);
        let headers = suffix_headers(2, 4, 0);
        consensus
            .set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(headers, 0, 0b110));
        assert!(!consensus.local_dvc_suffix_stale());

        consensus.note_journal_mutation();

        assert!(
            consensus.local_dvc_suffix_stale(),
            "the head and the commit point did not move, so only the journal counter \
             can report the body landing"
        );
        assert!(
            consensus.local_dvc_suffix().is_empty(),
            "a snapshot that no longer describes the log must nack nothing"
        );
    }

    /// The same op, carried through the merge: once the refresh is allowed to run,
    /// this replica offers op 4's body and the peer that never prepared it is one
    /// nack short of the quorum, so the view starts keeping the op it acked.
    #[test]
    fn given_a_repaired_body_under_an_unmoved_head_when_merging_should_keep_the_acked_op() {
        // View 3 of 3 replicas elects this one.
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(4);
        // Adopted the view's header for op 4, body still being repaired.
        let headers = suffix_headers(2, 4, 0);
        consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(
            headers.clone(),
            0,
            0b110,
        ));
        // Repair journals the body and this replica acks it: a replication quorum
        // with the primary, so op 4 is committed even though nobody's commit point
        // has caught up yet.
        consensus.note_journal_mutation();
        refresh_local_suffix_if_stale(&consensus, crate::dvc_merge::suffix_all_present(headers));

        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

        // Replica 1's log stops at op 3, an explicit nack for op 4. Replica 2 is the
        // crashed primary and never reports.
        let (dvc, body) = dvc_with_suffix(1, 3, 0, 3, 2, None);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        let pending = consensus
            .pending_view_log()
            .expect("op 4 is servable from this replica, so the view can start");
        assert_eq!(
            pending.op_head, 4,
            "one nack cannot discard an op this replica journaled and acked"
        );
    }

    #[test]
    fn given_an_undecidable_quorum_when_a_later_dvc_decides_it_should_start_the_view() {
        // Reaching a view-change quorum is not the same as deciding a log. Latching
        // `do_view_change_quorum` at the quorum makes every non-Ready outcome
        // terminal: later DoViewChanges are recorded, but the guard that calls the
        // merge is already false, so the view burns its status timeout for nothing.
        //
        // 5 replicas, view_change quorum 3, replica 0 is primary for view 5.
        let consensus = VsrConsensus::new(1, 0, 5, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(4);
        // This replica holds op 4's header but cannot serve its body. Suffix entries
        // run high-to-low, so bit 0 is op 4: clearing it offers ops 3 and 2 only.
        let local = suffix_headers(2, 4, 0);
        consensus.set_local_dvc_suffix(crate::view_change_quorum::DvcSuffix::new(local, 0, 0b110));

        // Two peers abstain, reaching the quorum of 3 and leaving op 4 one nack short.
        // The first brings this replica into view 5, which it announces, before f
        // StartViewChanges arrive, so it sends no DoViewChange of its own.
        for replica in [1u8, 2] {
            let (dvc, body) = dvc_numbers_only(replica, 5, 0, 4, 2);
            let actions = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);
            assert!(
                actions
                    .iter()
                    .all(|action| matches!(action, VsrAction::SendStartViewChange { view: 5, .. })),
                "{actions:?}"
            );
        }
        assert!(
            consensus.pending_view_log().is_none(),
            "op 4 is neither servable nor provably dead, so nothing may be parked yet"
        );

        // Replica 3 arrives holding the body: the deciding message, still merged.
        let (dvc, body) = dvc_with_full_suffix(3, 5, 0, 4, 2);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        let pending = consensus
            .pending_view_log()
            .expect("the DVC that supplies the missing body must complete the merge");
        assert_eq!(pending.op_head, 4);
        assert_eq!(pending.commit_max, 2);
    }

    #[test]
    fn given_a_sealed_prepare_when_verifying_integrity_should_accept() {
        let message = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.op = 7;
                header.size = u32::try_from(size_of::<PrepareHeader>()).expect("header fits u32");
            },
        );
        let sealed = seal_prepare_checksum(message);
        assert_eq!(verify_prepare_integrity(sealed.header(), &[]), Ok(()));
    }

    #[test]
    fn given_a_prepare_whose_header_was_altered_when_verifying_should_reject() {
        // Downstream compares `checksum` as an opaque token, so without this a frame
        // corrupted in transit is journaled and then re-served to peers from the WAL.
        let message = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.op = 7;
                header.size = u32::try_from(size_of::<PrepareHeader>()).expect("header fits u32");
            },
        );
        let mut sealed = seal_prepare_checksum(message);
        let bytes = &mut sealed.as_mut_slice()[..size_of::<PrepareHeader>()];
        let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(bytes)
            .expect("a prepare header round-trips its own bit pattern");
        header.op = 8;
        assert!(verify_prepare_integrity(&header.clone(), &[]).is_err());
    }

    #[test]
    fn given_an_unsealed_prepare_when_verifying_should_abstain() {
        // The partition plane leaves `checksum` at `CHECKSUM_UNSEALED` and carries a
        // verified `batch_checksum` over the same bytes instead.
        let header = PrepareHeader {
            command: Command::Prepare,
            op: 7,
            ..Default::default()
        };
        assert_eq!(header.checksum, CHECKSUM_UNSEALED);
        assert_eq!(verify_prepare_integrity(&header, &[]), Ok(()));
    }

    /// A frame carrying `body`, with `size` covering exactly header + body and
    /// `checksum_body` sealed over it, as the metadata projection does.
    /// `trailing` bytes of garbage past the sealed frame, which `size` does not
    /// cover. The buffer is `MESSAGE_ALIGN`ed: `PrepareHeader` holds `u128`s, so a
    /// `Vec<u8>` would only be 16-aligned by the allocator's good graces and miri
    /// rejects the cast.
    fn sealed_frame(body: &[u8], trailing: usize) -> Owned<MESSAGE_ALIGN> {
        let size = size_of::<PrepareHeader>() + body.len();
        let mut frame = Owned::<MESSAGE_ALIGN>::zeroed(size + trailing);
        let bytes = frame.as_mut_slice();
        bytes[size_of::<PrepareHeader>()..size].copy_from_slice(body);
        bytes[size..].fill(0xAA);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut bytes[..size_of::<PrepareHeader>()],
        );
        header.command = Command::Prepare;
        header.op = 7;
        header.size = u32::try_from(size).expect("fits u32");
        header.checksum_body = u128::from(calculate_checksum(body));
        frame
    }

    fn frame_header(frame: &Owned<MESSAGE_ALIGN>) -> PrepareHeader {
        *bytemuck::checked::from_bytes::<PrepareHeader>(
            &frame.as_slice()[..size_of::<PrepareHeader>()],
        )
    }

    #[test]
    fn given_a_prepare_whose_body_was_altered_when_verifying_should_reject() {
        let mut frame = sealed_frame(b"body", 0);
        let header = frame_header(&frame);
        assert_eq!(verify_prepare_integrity(&header, frame.as_slice()), Ok(()));

        *frame
            .as_mut_slice()
            .last_mut()
            .expect("the frame has a body") ^= 1;
        assert!(verify_prepare_integrity(&header, frame.as_slice()).is_err());
    }

    #[test]
    fn given_bytes_past_the_frame_size_when_verifying_should_ignore_them() {
        // `try_from` accepts a buffer longer than `size` without trimming; hashing to
        // the end would reject a correctly sealed prepare and disagree with the WAL scan.
        let padded = sealed_frame(b"body", 16);
        let header = frame_header(&padded);
        assert_eq!(
            verify_prepare_integrity(&header, padded.as_slice()),
            Ok(()),
            "only the bytes `size` covers are the body"
        );
    }

    #[test]
    fn given_a_size_that_overruns_the_buffer_when_verifying_should_reject() {
        // Truncated frame, header still claims the full length: the body it names is
        // not there to hash.
        let frame = sealed_frame(b"body", 0);
        let header = frame_header(&frame);

        let truncated = &frame.as_slice()[..frame.as_slice().len() - 1];
        assert!(verify_prepare_integrity(&header, truncated).is_err());
    }

    #[test]
    fn given_a_parked_merge_when_not_yet_started_should_not_advance_log_view() {
        // `log_view` claims "my log IS the log this view decided", which is what
        // makes a sender canonical next time. Raising it when the merge parks, before
        // the merged head is installed, lets a primary-elect that never finishes
        // repair vote as canonical carrying its own stale head, and ops the merge
        // kept then fall outside the next scan range, dropped with no nack.
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(3);
        install_local_suffix(&consensus, 3, 2, 0);
        assert_eq!(consensus.log_view(), 0);

        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));
        let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        assert!(consensus.pending_view_log().is_some(), "the merge parks");
        assert_eq!(
            consensus.log_view(),
            0,
            "a parked merge has installed nothing, so log_view must still \
             describe the log this replica actually holds"
        );
        assert_eq!(consensus.view(), 3, "the view itself did advance");

        let _ = consensus.start_pending_view(PlaneKind::Metadata);
        assert_eq!(
            consensus.log_view(),
            3,
            "installing the merged head is what earns the log_view claim"
        );
    }

    #[test]
    fn given_a_started_view_when_its_head_is_unapplied_should_report_the_view_start_unapplied() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        assert!(
            consensus.applied_view_start(),
            "a replica that started no view has nothing to apply"
        );
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(3);
        install_local_suffix(&consensus, 3, 2, 0);
        let _ = consensus.handle_start_view_change(PlaneKind::Partitions, &svc_header(1, 3));
        let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
        let _ = consensus.handle_do_view_change(PlaneKind::Partitions, &dvc, &body);
        let _ = consensus.start_pending_view(PlaneKind::Partitions);
        assert_eq!(consensus.status(), Status::Normal);
        assert_eq!((consensus.commit_min(), consensus.commit_max()), (2, 2));
        assert!(
            !consensus.applied_view_start(),
            "op 3 can be a write that the old view acknowledged, and \
             commit_min == commit_max does not cover it"
        );

        consensus.advance_commit_max(3);
        consensus.advance_commit_min(3);
        assert!(consensus.applied_view_start());
    }

    #[test]
    fn given_parked_view_repair_when_starting_should_rebuild_only_unapplied_ops() {
        const MERGED_COMMIT: u64 = 2;
        const HEAD: u64 = 5;
        const VIEW: u32 = 3;

        for (applied_before, repaired_to, expected_start) in [
            (2, 3, Some(4)),
            (2, 5, None),
            (2, 2, Some(3)),
            (0, 0, Some(3)),
        ] {
            let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
            consensus.init();
            consensus.restore_commit_state(applied_before, MERGED_COMMIT);
            consensus.sequencer().set_sequence(HEAD);
            install_local_suffix(&consensus, HEAD, MERGED_COMMIT, 0);
            let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, VIEW));
            let (dvc, body) = dvc_with_full_suffix(2, VIEW, 0, HEAD, MERGED_COMMIT);
            let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);
            let merged = consensus.pending_view_log().expect("the view is parked");
            assert_eq!(merged.commit_max, MERGED_COMMIT);

            // Repair may apply a verified prefix after the DVC quorum is frozen.
            for op in applied_before + 1..=repaired_to {
                consensus.advance_commit_max(op);
                consensus.advance_commit_min(op);
            }
            assert_eq!(consensus.log_view(), 0);
            consensus.settle_view_log_proof();
            let actions = consensus.start_pending_view(PlaneKind::Metadata);
            let mut rebuilt_from = None;
            for action in actions {
                match action {
                    VsrAction::CommitJournal => {
                        for op in consensus.commit_min() + 1..=consensus.commit_max() {
                            consensus.advance_commit_min(op);
                        }
                    }
                    VsrAction::RebuildPipeline { from_op, to_op } => {
                        rebuilt_from = Some(from_op);
                        assert_eq!(to_op, HEAD);
                        consensus.with_pipeline_mut(|pipeline| {
                            for op in from_op..=to_op {
                                let header = *merged
                                    .headers
                                    .iter()
                                    .find(|header| header.op == op)
                                    .expect("the decided history is available");
                                let mut entry = PipelineEntry::new(header);
                                entry.add_ack(consensus.replica());
                                pipeline.push(entry);
                            }
                        });
                    }
                    _ => {}
                }
            }
            assert_eq!(
                rebuilt_from, expected_start,
                "repair applied through {repaired_to}"
            );

            for header in merged
                .headers
                .iter()
                .rev()
                .filter(|header| header.op > repaired_to.max(MERGED_COMMIT))
            {
                let ack = PrepareOkHeader {
                    command: Command::PrepareOk,
                    view: VIEW,
                    replica: 1,
                    op: header.op,
                    prepare_checksum: header.checksum,
                    ..Default::default()
                };
                assert!(ack_quorum_reached(&consensus, PlaneKind::Metadata, &ack));
                let ready = peek_committable_head(&consensus)
                    .expect("the next op must commit in this view");
                assert_eq!(ready.checksum, header.checksum);
                assert_eq!(consensus.pop_committed_prepare().unwrap().header, ready);
                consensus.advance_commit_min(ready.op);
            }
            assert_eq!(consensus.view(), VIEW);
            assert_eq!(consensus.status(), Status::Normal);
            assert_eq!(consensus.commit_min(), HEAD);
            assert!(consensus.pipeline_is_empty());
            assert!(consensus.applied_view_start());
            assert_eq!(
                consensus.last_prepare_checksum(),
                merged.headers[0].checksum
            );
        }
    }

    #[test]
    fn loopback_cleared_on_complete_view_change_as_primary() {
        // 3 replicas, replica 0 is primary for view 0 (and view 3: 3 % 3 = 0).
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(3);
        install_local_suffix(&consensus, 3, 2, 0);

        // SVC from replica 1, view 3. Replica 0 advances, records own SVC+DVC and
        // replica 1's SVC. DVC quorum needs 2; have 1.
        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

        // Stale loopback queued between SVC and DVC quorum.
        let stale_msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
        consensus.push_loopback(stale_msg.into_generic());

        // DVC from replica 2 forms the quorum and the merge settles the log.
        let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
        let actions = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        // Parked: nothing is announced until the journal can serve it.
        assert!(
            actions.is_empty(),
            "a merged view change must announce nothing until repair completes"
        );
        let pending = consensus
            .pending_view_log()
            .expect("a decidable quorum must park a merged log");
        assert_eq!(pending.op_head, 3);
        assert_eq!(pending.commit_max, 2);
        assert_eq!(consensus.status(), Status::ViewChange);

        // Stale loopback must be cleared.
        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert!(
            buf.is_empty(),
            "loopback queue must be empty after view change completion"
        );

        // Journal now covers the merged log, so the view starts and announces.
        let actions = consensus.start_pending_view(PlaneKind::Metadata);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, crate::VsrAction::SendStartView { .. })),
            "expected SendStartView once the view starts"
        );
        assert_eq!(consensus.status(), Status::Normal);
        assert!(
            consensus.pending_view_log().is_none(),
            "starting the view must consume the parked log"
        );
    }

    /// Refusing to start a view must not be terminal.
    ///
    /// A parked merge leaves the replica in `ViewChange` announcing nothing if the
    /// bodies never arrive, which is the intended trade against losing data but has
    /// to stay recoverable: the status timeout votes for the next view, and the
    /// quorum that joins the vote drops the parked log. Reusing a log merged for a
    /// superseded view would leak a truncation decided there into a view that never
    /// voted for it.
    /// A `StartView` from the view's primary, optionally carrying the view's
    /// canonical headers.
    fn start_view_with_suffix(
        replica: u8,
        view: u32,
        op: u64,
        commit: u64,
        with_suffix: bool,
    ) -> (iggy_binary_protocol::StartViewHeader, Body) {
        use iggy_binary_protocol::StartViewHeader;

        let body = if with_suffix {
            encode_body(&suffix_headers(commit, op, view))
        } else {
            Body::new(BODY_ALIGN)
        };
        let header = StartViewHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 1,
            size: u32::try_from(std::mem::size_of::<StartViewHeader>() + body.len())
                .expect("synthetic StartView fits u32"),
            view,
            release: 0,
            command: Command::StartView,
            replica,
            reserved_frame: [0; 66],
            op,
            commit,
            group: 0,
            partition_incarnation: 0,
            reserved: [0; 80],
            incarnation: 0,
        };
        (header, body)
    }

    /// Encode headers as a control-message body.
    ///
    /// Aligned, because `dvc_suffix_decode` uses a checked `bytemuck` cast per
    /// 256-byte chunk: a `Vec<u8>` body reports `MalformedHeader` for entry 0
    /// instead of the failure under test. glibc over-aligns these; Miri does not.
    fn encode_body(headers: &[PrepareHeader]) -> Body {
        let mut body = Body::with_capacity(BODY_ALIGN, std::mem::size_of_val(headers));
        for header in headers {
            body.extend_from_slice(bytemuck::bytes_of(header));
        }
        body
    }

    /// A voter of three in normal operation in `view`, durably, as boot `incarnation`.
    fn voter_in_view(
        replica: u8,
        view: u32,
        incarnation: u128,
    ) -> VsrConsensus<NoopBus, LocalPipeline> {
        let mut consensus = VsrConsensus::new(1, replica, 3, 0, NoopBus, LocalPipeline::new());
        consensus.set_view(view);
        consensus.set_log_view(view);
        consensus.mark_superblock_durable(view, view);
        consensus.set_incarnation(incarnation);
        consensus.init();
        consensus
    }

    /// A voter whose copy holds no history record, as boot `incarnation`.
    fn unrecorded_voter(replica: u8, incarnation: u128) -> VsrConsensus<NoopBus, LocalPipeline> {
        let voter = VsrConsensus::new(1, replica, 3, 0, NoopBus, LocalPipeline::new());
        voter.set_incarnation(incarnation);
        voter.set_copy_history(crate::CopyHistory::Unbuilt);
        voter
    }

    /// The log-less vote `voter` casts for `view` while it may not elect.
    fn placeholder_frame(
        voter: &VsrConsensus<NoopBus, LocalPipeline>,
        view: u32,
    ) -> Message<DoViewChangeHeader> {
        let action = VsrAction::SendDoViewChange {
            view,
            target: voter.primary_index(view),
            log_view: 0,
            op: 0,
            commit: 0,
            group: 0,
            suffix: DvcSuffix::empty(),
            untrusted_log: true,
            log_scanned: false,
        };
        do_view_change_frame(voter, &action)
    }

    /// Deliver the `DoViewChange` frame `vote` to `receiver`.
    fn deliver_vote(
        receiver: &VsrConsensus<NoopBus, LocalPipeline>,
        vote: &Message<DoViewChangeHeader>,
    ) -> Vec<VsrAction> {
        let body = &vote.as_slice()[size_of::<DoViewChangeHeader>()..];
        receiver.handle_do_view_change(PlaneKind::Metadata, vote.header(), body)
    }

    /// Register the boot of `sender` at `receiver` through a challenge.
    fn register_boot(
        receiver: &VsrConsensus<NoopBus, LocalPipeline>,
        sender: &VsrConsensus<NoopBus, LocalPipeline>,
    ) {
        let challenge = receiver.peer_challenge(sender.replica()).expect("voter");
        let answer = sender
            .handle_storage_view(receiver.recovery_challenge(challenge).header())
            .expect("a challenge is always answered");
        let reply = receiver.handle_storage_view(answer.header());
        assert!(reply.is_none_or(|reply| {
            reply.header().kind == PrepareProgressHeader::RECOVERY_REPLY
                && reply.header().recovery_challenge() == sender.incarnation()
        }));
    }

    /// The `DoViewChange` frame `voter`, timing out in its view, sends for the
    /// next view once `peer` votes for it too.
    fn held_do_view_change(
        voter: &VsrConsensus<NoopBus, LocalPipeline>,
        peer: u8,
    ) -> Message<DoViewChangeHeader> {
        while !voter.votes_to_leave_view() {
            advance_and_tick(voter, PlaneKind::Metadata);
        }
        let next = start_view_change(voter.view() + 1, peer);
        voter
            .handle_start_view_change(PlaneKind::Metadata, next.header())
            .iter()
            .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
            .map(|action| do_view_change_frame(voter, action))
            .expect("the voter sends its DoViewChange for the next view")
    }

    fn start_view_change(view: u32, replica: u8) -> Message<StartViewChangeHeader> {
        Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>()).transmute_header(
            |_, header: &mut StartViewChangeHeader| {
                header.command = Command::StartViewChange;
                header.cluster = 1;
                header.size = u32::try_from(size_of::<StartViewChangeHeader>())
                    .expect("header size fits u32");
                header.replica = replica;
                header.view = view;
            },
        )
    }

    /// The frame `sender` puts on the wire for its `DoViewChange` `action`.
    fn do_view_change_frame(
        sender: &VsrConsensus<NoopBus, LocalPipeline>,
        action: &VsrAction,
    ) -> Message<DoViewChangeHeader> {
        let VsrAction::SendDoViewChange {
            view,
            log_view,
            op,
            commit,
            group,
            suffix,
            untrusted_log,
            log_scanned,
            ..
        } = action
        else {
            panic!("not a DoViewChange: {action:?}");
        };
        let header_size = size_of::<DoViewChangeHeader>();
        let total_size = header_size + suffix.encoded_len();
        let mut message = Message::<DoViewChangeHeader>::new(total_size);
        suffix.encode_into(&mut message.as_mut_slice()[header_size..total_size]);
        message.transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = sender.cluster();
            header.size = u32::try_from(total_size).expect("frame size fits u32");
            header.replica = sender.replica();
            header.view = *view;
            header.log_view = *log_view;
            header.op = *op;
            header.commit = *commit;
            header.group = *group;
            if *untrusted_log {
                header.flags |= DoViewChangeHeader::FLAG_UNTRUSTED_LOG;
            }
            if *log_scanned {
                header.flags |= DoViewChangeHeader::FLAG_LOG_SCANNED;
            }
            header.nack_bitset = suffix.nack_bitset();
            if !sender.holds_history_record() {
                header.flags |= if sender.history_gone() {
                    DoViewChangeHeader::FLAG_COPY_GONE
                } else {
                    DoViewChangeHeader::FLAG_NO_HISTORY_RECORD
                };
            }
            header.present_bitset = suffix.present_bitset();
            header.incarnation = sender.incarnation();
        })
    }

    /// The reply `responder` sends to `prober`'s recovery `probe` once it
    /// registered the prober's boot through a challenge.
    fn registered_reply(
        responder: &VsrConsensus<NoopBus, LocalPipeline>,
        prober: &VsrConsensus<NoopBus, LocalPipeline>,
        probe: &Message<PrepareProgressHeader>,
    ) -> Message<PrepareProgressHeader> {
        let challenge = responder
            .handle_storage_view(probe.header())
            .expect("an unregistered prober is challenged");
        assert_eq!(
            challenge.header().kind,
            PrepareProgressHeader::RECOVERY_PROBE
        );
        let answer = prober
            .handle_storage_view(challenge.header())
            .expect("a challenge is always answered");
        let reply = responder
            .handle_storage_view(answer.header())
            .expect("the registration answers the probe at once");
        assert_eq!(reply.header().kind, PrepareProgressHeader::RECOVERY_REPLY);
        assert_eq!(
            reply.header().recovery_challenge(),
            probe.header().incarnation
        );
        reply
    }

    /// Carry the recovery probes of `recovering` to `peers` and whatever each side
    /// answers, until the peers bound its view.
    fn recover_from(
        recovering: &VsrConsensus<NoopBus, LocalPipeline>,
        peers: &[&VsrConsensus<NoopBus, LocalPipeline>],
    ) {
        for _ in 0..4 {
            let probe = recovering.storage_view_probe();
            for peer in peers {
                let Some(answer) = peer.handle_storage_view(probe.header()) else {
                    continue;
                };
                if let Some(back) = recovering.handle_storage_view(answer.header()) {
                    let _ = peer.handle_storage_view(back.header());
                }
            }
            if !recovering.awaits_recovery_view() {
                return;
            }
        }
        panic!("the peers never bound the recovering voter's view");
    }

    #[test]
    fn given_a_corrupted_suffix_entry_when_decoding_should_reject_the_frame() {
        // The worst failure mode: a flipped bit in a canonical sender's header makes
        // it canonical for the view, so honest senders read as disagreeing and can
        // reach a nack quorum against a committed op. Recomputing keeps that out.
        let mut headers = suffix_headers(2, 4, 1);
        headers[0].timestamp ^= 0xFF;
        let body = encode_body(&headers);

        let error = crate::dvc_suffix_decode(&body, 4, 0, 0)
            .expect_err("a header that does not match its own checksum must be rejected");
        assert_eq!(error, crate::DvcSuffixError::ChecksumMismatch { index: 0 });
    }

    #[test]
    fn given_a_broken_suffix_chain_when_decoding_should_reject_the_frame() {
        // Well-sealed entries that do not link: a log, not a bag of records.
        let mut headers = suffix_headers(2, 4, 1);
        headers[0].parent ^= 0xFF;
        headers[0].checksum = headers[0].identity_checksum();
        let body = encode_body(&headers);

        let error = crate::dvc_suffix_decode(&body, 4, 0, 0)
            .expect_err("a suffix whose entries do not chain must be rejected");
        assert_eq!(error, crate::DvcSuffixError::ChainBreak { index: 1 });
    }

    #[test]
    fn given_a_suffix_with_mixed_view_stamps_when_decoding_should_be_accepted() {
        // A stitched suffix: a held op keeps the view that delivered it, a repaired
        // neighbour carries the view that decided it. Rejecting drops the sender's
        // vote forever (the retransmit is byte-identical) and the cluster can fail to
        // elect. No re-seal: `identity_checksum` excludes `view`.
        let mut headers = suffix_headers(2, 4, 2);
        headers[1].view = 1;
        let body = encode_body(&headers);

        let suffix = crate::dvc_suffix_decode(&body, 4, 0, 0)
            .expect("a stitched suffix with mixed view stamps must decode");
        assert_eq!(suffix.len(), 3);
    }

    #[test]
    fn given_an_unsealed_suffix_when_decoding_should_be_accepted() {
        // The on-disk sentinel: suffixes are read out of the journal, which may hold
        // pre-seal entries. Both planes seal newly prepared headers.
        let headers: Vec<PrepareHeader> = suffix_headers(2, 4, 1)
            .into_iter()
            .map(|mut header| {
                header.checksum = 0;
                header.parent = 0;
                header
            })
            .collect();
        let body = encode_body(&headers);

        let suffix =
            crate::dvc_suffix_decode(&body, 4, 0, 0).expect("an unsealed suffix must still decode");
        assert_eq!(suffix.len(), 3);
    }

    #[test]
    fn given_start_view_with_suffix_when_adopted_should_record_the_canonical_headers() {
        // The backup keeps the view's headers so its repair ingest can reject a body
        // that disagrees with the view's decision, and so a disagreeing local entry
        // is reported rather than silently blocking its own repair forever.
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();

        // Replica 1 is primary for view 1 (1 % 3).
        let (header, body) = start_view_with_suffix(1, 1, 5, 3, true);
        let actions = consensus.handle_start_view(PlaneKind::Metadata, &header, &body);

        assert!(!actions.is_empty(), "a valid StartView must be adopted");
        assert_eq!(consensus.status(), Status::Normal);
        assert_eq!(consensus.sequencer().current_sequence(), 5);

        let recorded = consensus
            .pending_view_log()
            .expect("an adopted StartView carrying a suffix must record its headers");
        assert_eq!(recorded.op_head, 5);
        assert_eq!(recorded.commit_max, 3);
        assert_eq!(
            recorded.headers.iter().map(|h| h.op).collect::<Vec<_>>(),
            vec![5, 4, 3],
            "headers run high-to-low from the head down to the announced commit"
        );
    }

    #[test]
    fn given_start_view_without_suffix_when_adopted_should_keep_proof_pending() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        let (header, body) = start_view_with_suffix(1, 1, 5, 3, false);
        assert!(body.is_empty());
        let actions = consensus.handle_start_view(PlaneKind::Metadata, &header, &body);

        assert!(!actions.is_empty());
        assert_eq!(consensus.sequencer().current_sequence(), 5);
        let pending = consensus.pending_view_log().unwrap();
        assert_eq!(pending.op_head, 5);
        assert_eq!(pending.headers, [] as [PrepareHeader; 0]);
        assert!(consensus.view_log_unproven());
    }

    #[test]
    fn given_parked_view_change_when_a_quorum_votes_after_its_status_timeout_should_drop_merged_log()
     {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(2, 2);
        consensus.sequencer().set_sequence(3);
        install_local_suffix(&consensus, 3, 2, 0);

        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));
        let (dvc, body) = dvc_with_full_suffix(2, 3, 0, 3, 2);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        // Parked: no shard here reports coverage, so the view never starts.
        assert!(consensus.pending_view_log().is_some());
        assert_eq!(consensus.status(), Status::ViewChange);
        let parked_view = consensus.view();

        // The status timeout votes for the next view and keeps the parked merge,
        // which can still start the view once repair covers it.
        let next_view = parked_view + 1;
        let voted = (0..crate::TimeoutManager::VIEW_CHANGE_STATUS_TICKS)
            .flat_map(|_| advance_and_tick(&consensus, PlaneKind::Metadata))
            .any(|action| {
                matches!(action, VsrAction::SendStartViewChange { view, .. } if view == next_view)
            });
        assert!(
            voted,
            "a parked view change must still vote on the status timeout"
        );
        assert_eq!(consensus.view(), parked_view);
        assert!(consensus.pending_view_log().is_some());

        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, next_view));

        assert_eq!(consensus.view(), next_view);
        assert!(
            consensus.pending_view_log().is_none(),
            "the superseded merged log must be dropped, not carried into the next view"
        );
        assert_eq!(consensus.status(), Status::ViewChange);
    }

    /// A merged log may claim an uncommitted range up to the *configured*
    /// prepare depth. With a pipeline deeper than the default const, the new
    /// primary schedules the rebuild rather than panicking on the old
    /// `PIPELINE_PREPARE_QUEUE_MAX` bound.
    #[test]
    #[allow(clippy::cast_possible_truncation)]
    fn given_view_change_range_above_default_when_starting_view_should_rebuild() {
        let depth = crate::PIPELINE_PREPARE_QUEUE_MAX * 2;
        // Strictly above the default const, still within the configured depth.
        let winner_op = (crate::PIPELINE_PREPARE_QUEUE_MAX + 8) as u64;

        // 3 replicas, replica 0 is primary for view 3 (3 % 3 = 0).
        let consensus = VsrConsensus::new(
            1,
            0,
            3,
            0,
            NoopBus,
            LocalPipeline::with_capacities(depth, depth * 2),
        );
        consensus.init();
        consensus.sequencer().set_sequence(winner_op);
        install_local_suffix(&consensus, winner_op, 1, 0);

        // SVC from replica 1 moves replica 0 into view 3 and records its own DVC.
        let _ = consensus.handle_start_view_change(PlaneKind::Metadata, &svc_header(1, 3));

        // DVC from replica 2 claims the same deep log, forming quorum.
        let (dvc, body) = dvc_with_full_suffix(2, 3, 0, winner_op, 1);
        let _ = consensus.handle_do_view_change(PlaneKind::Metadata, &dvc, &body);

        let actions = consensus.start_pending_view(PlaneKind::Metadata);
        assert!(
            actions.iter().any(|action| matches!(
                action,
                VsrAction::RebuildPipeline { from_op: 2, to_op } if *to_op == winner_op
            )),
            "expected RebuildPipeline over the uncommitted range, got {actions:?}"
        );
    }

    #[test]
    fn send_prepare_ok_sends_to_bus_when_not_primary() {
        // Replica 1, view 0; primary=0, so send_or_loopback takes bus path.
        let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();

        let prepare_header = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            view: 0,
            op: 0,
            checksum: 42,
            ..Default::default()
        };

        futures::executor::block_on(send_prepare_ok(&consensus, &prepare_header, true));

        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert!(buf.is_empty(), "non-primary must not loopback");

        let sent = consensus.message_bus().sent.borrow();
        assert_eq!(
            sent.len(),
            1,
            "exactly one PrepareOk must be sent to the bus"
        );
        assert_eq!(
            sent[0].0, 0,
            "addressed to the primary (replica 0 in view 0)"
        );
    }

    #[test]
    fn send_prepare_ok_reports_transport_failure_and_can_be_retried() {
        let consensus = VsrConsensus::new(1, 1, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();
        let header = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            checksum: 42,
            ..Default::default()
        };
        consensus.message_bus().reject_sends.set(true);
        assert!(!futures::executor::block_on(send_prepare_ok(
            &consensus, &header, true,
        )));
        assert!(consensus.message_bus().sent.borrow().is_empty());

        consensus.message_bus().reject_sends.set(false);
        assert!(futures::executor::block_on(send_prepare_ok(
            &consensus, &header, true,
        )));
        assert_eq!(consensus.message_bus().sent.borrow().len(), 1);
    }

    struct SpyBus {
        sent: std::cell::RefCell<Vec<(u8, Frozen<MESSAGE_ALIGN>)>>,
        reject_sends: std::cell::Cell<bool>,
        failures: std::cell::RefCell<BTreeMap<u8, SendError>>,
        attempts: std::cell::RefCell<Vec<u8>>,
    }

    impl SpyBus {
        fn new() -> Self {
            Self {
                sent: std::cell::RefCell::new(Vec::new()),
                reject_sends: std::cell::Cell::new(false),
                failures: std::cell::RefCell::new(BTreeMap::new()),
                attempts: std::cell::RefCell::new(Vec::new()),
            }
        }
    }

    #[allow(clippy::future_not_send)]
    impl MessageBus for SpyBus {
        fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

        async fn send_to_client(
            &self,
            _client_id: u128,
            _data: impl Into<BusMessage>,
        ) -> Result<(), SendError> {
            Ok(())
        }
        async fn send_to_replica(
            &self,
            replica: u8,
            data: Frozen<MESSAGE_ALIGN>,
        ) -> Result<(), SendError> {
            self.attempts.borrow_mut().push(replica);
            if self.reject_sends.get() {
                return Err(SendError::ReplicaNotConnected(replica));
            }
            if let Some(error) = self.failures.borrow_mut().remove(&replica) {
                return Err(error);
            }
            self.sent.borrow_mut().push((replica, data));
            Ok(())
        }

        fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
        fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
    }

    #[test]
    fn send_or_loopback_routes_self_to_queue() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();

        let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
        futures::executor::block_on(consensus.send_or_loopback(0, msg.into_generic()));

        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert_eq!(buf.len(), 1);
        assert!(consensus.message_bus().sent.borrow().is_empty());
    }

    #[test]
    fn send_or_loopback_routes_other_to_bus() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, SpyBus::new(), LocalPipeline::new());
        consensus.init();

        let msg = Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>());
        futures::executor::block_on(consensus.send_or_loopback(1, msg.into_generic()));

        let mut buf = Vec::new();
        consensus.drain_loopback_into(&mut buf);
        assert!(buf.is_empty());

        let sent = consensus.message_bus().sent.borrow();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, 1);
    }

    const SUBSET_MEMBERS: [u8; 3] = [4, 1, 3];

    fn subset_consensus(self_node: u8) -> VsrConsensus<SpyBus> {
        let consensus = VsrConsensus::with_members(
            1,
            self_node,
            ReplicaSet::new(&SUBSET_MEMBERS).expect("valid members"),
            0,
            SpyBus::new(),
            LocalPipeline::new(),
            ConsensusClock::system(),
        );
        consensus.init();
        consensus
    }

    #[test]
    fn given_subset_group_when_sending_to_members_should_address_their_nodes() {
        let consensus = subset_consensus(1);
        let message = || {
            Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>()).into_generic()
        };

        assert!(futures::executor::block_on(
            consensus.send_or_loopback(0, message())
        ));
        assert!(futures::executor::block_on(
            consensus.send_or_loopback(2, message())
        ));
        assert!(futures::executor::block_on(
            consensus.send_or_loopback(1, message())
        ));
        assert!(matches!(
            futures::executor::block_on(consensus.send_to_member(3, message().into_frozen())),
            Err(SendError::ReplicaNotConnected(3))
        ));

        let mut looped = Vec::new();
        consensus.drain_loopback_into(&mut looped);
        assert_eq!(looped.len(), 1, "member 1 is this node");
        assert_eq!(*consensus.message_bus().attempts.borrow(), [4, 3]);
    }

    #[test]
    fn given_no_link_to_a_member_when_sending_should_count_it_out_of_sync() {
        let consensus = subset_consensus(4);
        let send = |consensus: &VsrConsensus<SpyBus>| {
            futures::executor::block_on(
                consensus.send_to_member(
                    1,
                    Message::<PrepareOkHeader>::new(std::mem::size_of::<PrepareOkHeader>())
                        .into_generic()
                        .into_frozen(),
                ),
            )
        };
        assert_eq!(consensus.in_sync_members(crate::MEMBER_LAG_MAX), Some(3));

        consensus.message_bus().reject_sends.set(true);
        assert!(send(&consensus).is_err());
        assert_eq!(consensus.in_sync_members(crate::MEMBER_LAG_MAX), Some(2));

        consensus.message_bus().reject_sends.set(false);
        send(&consensus).expect("the link is back");
        assert_eq!(consensus.in_sync_members(crate::MEMBER_LAG_MAX), Some(3));
    }

    #[test]
    fn given_subset_group_when_replicating_should_send_to_each_member_node() {
        let consensus = subset_consensus(4);
        futures::executor::block_on(replicate_frozen_prepare(
            &consensus,
            prepare_message(1, 0, 42).into_frozen(),
        ))
        .expect("both backups are connected");
        assert_eq!(*consensus.message_bus().attempts.borrow(), [1, 3]);

        let consensus = subset_consensus(4);
        consensus
            .message_bus()
            .failures
            .borrow_mut()
            .insert(1, SendError::ReplicaNotConnected(1));
        let result = futures::executor::block_on(replicate_frozen_prepare(
            &consensus,
            prepare_message(1, 0, 42).into_frozen(),
        ));
        assert!(result.is_err(), "the unreachable backup stays visible");
        assert_eq!(
            *consensus.message_bus().attempts.borrow(),
            [1, 3],
            "node 3 still gets its copy"
        );
    }

    /// `advance_commit_min` is strictly sequential, so draining op 7 with 6 never
    /// applied panics the shard pump. The commit gate must hold instead.
    #[test]
    fn given_a_hole_below_the_head_when_committing_should_hold_the_head() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(5, 5);

        // Op 6 never arrived; 7 and 8 did, and the cluster committed through 8.
        consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(7, 0, 70));
        consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(8, 70, 80));
        consensus.advance_commit_max(8);

        assert!(
            peek_committable_head(&consensus).is_none(),
            "the head is covered by the frontier but op 6 is not applied"
        );
        assert_eq!(
            consensus.pipeline_head_header().map(|header| header.op),
            Some(7),
            "holding must not consume the entry"
        );
    }

    /// The shape the journal-walk caps prevent. The gate must still refuse it:
    /// re-applying an applied op panics `advance_commit_min`.
    #[test]
    fn given_an_applied_head_when_committing_should_refuse_it() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.restore_commit_state(4, 4);

        consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(5, 0, 50));
        consensus.advance_commit_max(6);
        // The journal walk got there first and applied 5 and 6 out of the WAL.
        consensus.advance_commit_min(5);
        consensus.advance_commit_min(6);

        assert!(
            peek_committable_head(&consensus).is_none(),
            "op 5 is already applied; re-applying it panics advance_commit_min"
        );
        assert_eq!(consensus.pipeline_head_header().unwrap().op, 5);
    }

    #[test]
    fn drains_only_up_to_commit_frontier_even_without_quorum_flags() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        // Pipeline opens at op 5, so the state machine must already be through 4.
        consensus.restore_commit_state(4, 4);

        consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(5, 0, 50));
        consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(6, 50, 60));
        consensus.pipeline_message(PlaneKind::Metadata, &prepare_message(7, 60, 70));

        consensus.advance_commit_max(6);
        let mut drained_ops = Vec::new();
        while let Some(header) = peek_committable_head(&consensus) {
            assert_eq!(consensus.pop_committed_prepare().unwrap().header, header);
            consensus.advance_commit_min(header.op);
            drained_ops.push(header.op);
        }

        assert_eq!(drained_ops, vec![5, 6]);
        assert_eq!(
            consensus.pipeline_head_header().map(|header| header.op),
            Some(7)
        );
    }

    // A deny echoes the request frame with an empty body, carries the error
    // code in `status`, and keeps `op` at 0 even when the group has committed
    // ops -- reply consumers read `op == 0` as "nothing committed", and the
    // deny must never be mistaken for a committed reply.
    #[test]
    fn deny_reply_from_request_stamps_status_and_commits_nothing() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, NoopBus, LocalPipeline::new());
        consensus.init();
        consensus.advance_commit_max(4);

        let request = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::DeleteConsumerOffset,
            client: 42,
            request: 7,
            ..Default::default()
        };
        let status = 3021;
        let reply = build_deny_reply_from_request(&consensus, &request, status);

        let header = reply.header();
        assert_eq!(header.command, Command::Reply);
        assert_eq!(header.status, status);
        assert_eq!(header.op, 0, "a deny commits nothing");
        assert_eq!(header.commit, 4);
        assert_eq!(header.client, 42);
        assert_eq!(header.request, 7);
        assert_eq!(header.operation, Operation::DeleteConsumerOffset);
        assert_eq!(
            header.size as usize,
            std::mem::size_of::<ReplyHeader>(),
            "deny reply body must be empty"
        );
        assert!(header.validate().is_ok());
    }

    fn header_with_checksum(op: u64, checksum: u128) -> PrepareHeader {
        PrepareHeader {
            command: Command::Prepare,
            op,
            checksum,
            ..Default::default()
        }
    }

    #[test]
    fn given_lower_backfill_when_resolving_repaired_frontier_should_not_rewind() {
        let headers = BTreeMap::from([
            (169, header_with_checksum(169, 1690)),
            (170, header_with_checksum(170, 1700)),
            (171, header_with_checksum(171, 1710)),
        ]);

        let update = repaired_frontier_update(171, |op| headers.get(&op).copied());

        // Not a rewind: the frontier does not move, and the checksum re-anchors
        // on the entry the sequencer already points at rather than on the
        // backfill that just arrived below it.
        assert_eq!(update, Some((171, 1710)));
    }

    #[test]
    fn given_gap_closure_when_resolving_repaired_frontier_should_use_new_head_checksum() {
        let headers = BTreeMap::from([
            (170, header_with_checksum(170, 1700)),
            (171, header_with_checksum(171, 1710)),
            (172, header_with_checksum(172, 1720)),
        ]);

        let update = repaired_frontier_update(169, |op| headers.get(&op).copied());

        assert_eq!(update, Some((172, 1720)));
    }

    #[test]
    fn given_view_suffix_when_proving_local_history_should_distinguish_gaps_from_divergence() {
        let local: Vec<_> = (3..=6)
            .map(|op| PrepareHeader {
                op,
                parent: u128::from(op - 1),
                commit: 2,
                checksum: u128::from(op),
                ..Default::default()
            })
            .collect();
        let canonical = [*local.last().unwrap()];
        let proof = |floor, entries: &[PrepareHeader], canonical: &[PrepareHeader]| {
            let held: BTreeMap<_, _> = entries.iter().map(|header| (header.op, *header)).collect();
            view_log_proof(floor, canonical, 6, |op| held.get(&op).copied())
        };
        assert_eq!(proof(2, &local, &canonical), ViewLogProof::Proven);
        let mut gap = local.clone();
        gap.remove(2);
        assert_eq!(
            proof(2, &gap, &canonical),
            ViewLogProof::Missing {
                op: 5,
                unproven_through: 5
            }
        );
        let bridged = [local[3], local[2]];
        assert_eq!(
            proof(2, &gap, &bridged),
            ViewLogProof::Missing {
                op: 5,
                unproven_through: 0,
            },
            "a canonical header proves the prefix even while its body is missing"
        );
        let mut off_chain = bridged;
        off_chain[1].checksum += 10;
        assert_eq!(
            proof(2, &gap, &off_chain),
            ViewLogProof::Missing {
                op: 5,
                unproven_through: 5
            },
            "a canonical header off the chain is no header, and nothing is held to remove"
        );
        gap[1].checksum += 10;
        assert_eq!(
            proof(2, &gap, &bridged),
            ViewLogProof::Divergent { first: 4, last: 4 }
        );
        assert_eq!(
            proof(2, &gap, &canonical),
            ViewLogProof::Missing {
                op: 5,
                unproven_through: 5
            },
            "a gap cannot prove the held prefix divergent"
        );
        gap.insert(2, local[2]);
        assert_eq!(
            proof(2, &gap, &canonical),
            ViewLogProof::Divergent { first: 4, last: 4 }
        );
        assert_eq!(
            proof(2, &local, &[]),
            ViewLogProof::Missing {
                op: 6,
                unproven_through: 6
            }
        );
        assert_eq!(proof(6, &local, &[]), ViewLogProof::Proven);
    }

    /// A backup that adopted a view holding only the head body proves the rest
    /// through canonical headers, and repairs from the reported op up to the head.
    /// Reporting the highest missing body fetched one body per round trip, each
    /// open to a stall retry, so a full pipeline took hundreds of ticks to commit.
    #[test]
    fn given_bridged_bodies_missing_when_proving_history_should_report_the_lowest() {
        const FLOOR: u64 = 2;
        const HEAD: u64 = 6;
        let canonical: Vec<_> = (FLOOR + 1..=HEAD)
            .rev()
            .map(|op| PrepareHeader {
                op,
                parent: u128::from(op - 1),
                checksum: u128::from(op),
                ..Default::default()
            })
            .collect();
        let head = canonical[0];

        assert_eq!(
            view_log_proof(FLOOR, &canonical, HEAD, |op| (op == HEAD).then_some(head)),
            ViewLogProof::Missing {
                op: FLOOR + 1,
                unproven_through: 0,
            },
            "a repair window opened above the lowest missing body leaves it for another round"
        );
    }

    #[test]
    fn given_a_divergent_run_when_proving_history_should_report_the_whole_proven_run() {
        const FLOOR: u64 = 2;
        const FIRST: u64 = FLOOR + 1;
        const DIVERGENT: u64 = 32;
        const LAST: u64 = FIRST + DIVERGENT - 1;
        const HEAD: u64 = LAST + 3;
        const UNKNOWN: u64 = FIRST + 10;
        const HOLE: u64 = FIRST + 20;
        const COMMITTED: u64 = FIRST + 4;
        const STALE: u128 = 1 << 64;
        let view = |op: u64| PrepareHeader {
            op,
            parent: u128::from(op - 1),
            checksum: u128::from(op),
            ..Default::default()
        };
        let held: BTreeMap<_, _> = (1..=HEAD)
            .map(|op| {
                let mut header = view(op);
                if (FIRST..=LAST).contains(&op) {
                    header.checksum += STALE;
                    if op > FIRST {
                        header.parent += STALE;
                    }
                }
                (op, header)
            })
            .collect();
        let canonical: Vec<_> = (FLOOR + 1..=HEAD).rev().map(view).collect();
        let proof = |floor, held: &BTreeMap<u64, PrepareHeader>, canonical: &[PrepareHeader]| {
            view_log_proof(floor, canonical, HEAD, |op| held.get(&op).copied())
        };

        assert_eq!(
            proof(FLOOR, &held, &canonical),
            ViewLogProof::Divergent {
                first: FIRST,
                last: LAST
            }
        );
        let unknown: Vec<_> = canonical
            .iter()
            .copied()
            .filter(|header| header.op != UNKNOWN)
            .collect();
        assert_eq!(
            proof(FLOOR, &held, &unknown),
            ViewLogProof::Divergent {
                first: UNKNOWN,
                last: LAST
            },
            "the header above an unknown op still proves it, but nothing below it"
        );
        let mut holed = held.clone();
        holed.remove(&HOLE);
        assert_eq!(
            proof(FLOOR, &holed, &canonical),
            ViewLogProof::Divergent {
                first: HOLE + 1,
                last: LAST
            },
            "a run never spans a held gap"
        );
        assert_eq!(
            proof(COMMITTED, &held, &canonical),
            ViewLogProof::Divergent {
                first: COMMITTED + 1,
                last: LAST
            },
            "a run never reaches the commit floor"
        );
    }

    #[test]
    fn given_blank_view_slots_when_proving_history_should_wait_for_evidence() {
        const HEAD: u64 = 4;
        let blank = crate::dvc_blank(HEAD);
        let local = PrepareHeader {
            op: HEAD,
            parent: 3,
            checksum: 4,
            ..Default::default()
        };
        for held in [None, Some(local)] {
            assert_eq!(
                view_log_proof(HEAD - 1, &[blank], HEAD, |_| held),
                ViewLogProof::Missing {
                    op: HEAD,
                    unproven_through: HEAD,
                },
                "a blank head cannot prove either a missing or held prepare divergent"
            );
        }
        assert_eq!(
            view_log_proof(HEAD - 2, &[local, crate::dvc_blank(HEAD - 1)], HEAD, |op| {
                (op == HEAD).then_some(local)
            }),
            ViewLogProof::Missing {
                op: HEAD - 1,
                unproven_through: HEAD - 1,
            },
            "a blank predecessor cannot bridge a proof gap"
        );
    }

    #[test]
    fn given_commit_stamps_when_proving_history_should_require_a_sealed_contiguous_chain() {
        const FLOOR: u64 = 2;
        let headers: Vec<_> = (FLOOR + 1..=6)
            .map(|op| PrepareHeader {
                op,
                parent: u128::from(op - 1),
                checksum: u128::from(op),
                commit: op - 1,
                ..Default::default()
            })
            .collect();
        let proof = |headers: &[PrepareHeader]| {
            view_log_proof(FLOOR, &[], 5, |op| {
                headers.iter().find(|header| header.op == op).copied()
            })
        };
        assert_eq!(proof(&headers), ViewLogProof::Proven);
        for damaged in [0, 1] {
            let mut broken = headers.clone();
            if damaged == 0 {
                broken[1].checksum = CHECKSUM_UNSEALED;
            } else {
                broken[1].parent += 1;
            }
            assert_eq!(
                proof(&broken),
                ViewLogProof::Missing {
                    op: 5,
                    unproven_through: 5
                },
                "a later commit stamp must not bridge an unsealed or disconnected prefix"
            );
        }
        let mut gap = headers;
        gap.remove(1);
        assert_eq!(
            proof(&gap),
            ViewLogProof::Missing {
                op: 5,
                unproven_through: 5
            }
        );
    }

    #[test]
    fn given_a_repaired_prepare_when_classifying_should_require_evidence_from_the_view_log() {
        const VIEW: u32 = 3;
        const OP: u64 = 5;
        let entry = |op: u64, branch: u128, view: u32| PrepareHeader {
            op,
            parent: u128::from(op - 1) + branch,
            checksum: u128::from(op) + branch,
            view,
            ..Default::default()
        };
        let committed = entry(OP, 0, VIEW - 1);
        let abandoned = entry(OP, 100, VIEW - 2);
        let pending =
            |headers: &[PrepareHeader], committed_elsewhere: &[PrepareHeader]| MergedLog {
                op_head: OP + 1,
                commit_max: OP + 1,
                headers: headers.to_vec(),
                committed_elsewhere: committed_elsewhere.to_vec(),
            };
        let classify =
            |frame: &PrepareHeader, canonical: &[PrepareHeader], held: &[(PrepareHeader, bool)]| {
                repaired_prepare_evidence(frame, VIEW, Some(&pending(canonical, &[])), |op| {
                    held.iter().find(|(header, _)| header.op == op).copied()
                })
            };
        let above = entry(OP + 1, 0, VIEW);
        let below = entry(OP - 1, 0, VIEW - 1);

        assert_eq!(
            classify(&committed, &[committed], &[]),
            RepairEvidence::Proven
        );
        assert_eq!(
            classify(&abandoned, &[committed], &[]),
            RepairEvidence::Contradicted
        );
        let committed_elsewhere = pending(&[], &[committed]);
        for (frame, evidence) in [
            (committed, RepairEvidence::Proven),
            (abandoned, RepairEvidence::Contradicted),
        ] {
            assert_eq!(
                repaired_prepare_evidence(&frame, VIEW, Some(&committed_elsewhere), |_| None),
                evidence
            );
        }
        assert_eq!(classify(&committed, &[above], &[]), RepairEvidence::Proven);
        assert_eq!(
            classify(&committed, &[], &[(above, true)]),
            RepairEvidence::Proven
        );
        assert_eq!(
            classify(&abandoned, &[], &[(above, true)]),
            RepairEvidence::Contradicted
        );
        assert_eq!(
            classify(&entry(OP, 0, VIEW), &[], &[]),
            RepairEvidence::Proven,
            "only this view's primary stamps a prepare with this view"
        );
        assert_eq!(
            classify(&committed, &[], &[(below, true)]),
            RepairEvidence::Unproven,
            "a parent link proves continuity, not identity"
        );
        assert_eq!(
            classify(&committed, &[], &[(above, false)]),
            RepairEvidence::Unproven,
            "an unproven neighbor cannot vouch"
        );
        let stale_below = entry(OP - 1, 100, VIEW - 2);
        assert_eq!(
            classify(&committed, &[], &[(stale_below, true)]),
            RepairEvidence::Contradicted
        );
        assert_eq!(
            classify(&committed, &[], &[(stale_below, false)]),
            RepairEvidence::Contradicted,
            "an unproven frame must not splice onto another branch"
        );
        assert_eq!(
            classify(&committed, &[above], &[(stale_below, false)]),
            RepairEvidence::Proven,
            "a proven frame outranks an unproven neighbor"
        );
        let mut unsealed_below = stale_below;
        unsealed_below.checksum = CHECKSUM_UNSEALED;
        assert_eq!(
            classify(&committed, &[], &[(unsealed_below, true)]),
            RepairEvidence::Unproven
        );
    }
}
