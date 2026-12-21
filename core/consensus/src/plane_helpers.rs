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
    ReplyHeader, RoutedRequestHeader, prepare_body_checksum,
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
    /// The frame is not a valid prepare.
    MalformedPrepare,
    /// The frame carries another command.
    UnexpectedCommand {
        /// The command of the frame.
        command: Command,
    },
    /// The prepare is not above the commit point, so no backup needs it.
    CommittedPrepare {
        /// Op of the prepare.
        op: u64,
        /// Highest op this replica committed.
        commit_min: u64,
    },
    /// The bus could not enqueue the frame for a backup.
    Transport(SendError),
}

impl PrepareReplicationError {
    /// Whether the bus refused the frame, rather than the frame being wrong.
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
            Self::MalformedPrepare
            | Self::UnexpectedCommand { .. }
            | Self::CommittedPrepare { .. } => None,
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
        // A prepare names the view, and a crash before the write lands would lose it.
        && !consensus.needs_superblock_persist()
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
/// `frame` is the whole message. The covered bytes come from
/// [`prepare_body_checksum`], not the caller, so no ingress point can verify a
/// different span than the producer sealed. [`CHECKSUM_UNSEALED`] marks a header
/// no producer sealed. A zero `checksum_body` is a `SendMessages` prepare that an
/// older build journaled, whose `batch_checksum` stands in for it.
///
/// # Errors
/// Returns a static description of which field failed.
pub fn verify_prepare_integrity(header: &PrepareHeader, frame: &[u8]) -> Result<(), &'static str> {
    if header.checksum != CHECKSUM_UNSEALED && header.identity_checksum() != header.checksum {
        return Err("prepare header does not match its own checksum");
    }
    if header.checksum_body != 0
        && prepare_body_checksum(header.operation, frame, header.size) != header.checksum_body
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
#[expect(
    clippy::expect_used,
    reason = "a typed message holds a valid `PrepareHeader` in an aligned buffer"
)]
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
#[expect(
    clippy::expect_used,
    reason = "configuration and recovery bound the retry capacity far below `u32::MAX`"
)]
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
#[expect(
    clippy::cast_possible_truncation,
    reason = "a reply carries the result of one request, far below the 4 GiB of a `u32` size"
)]
#[expect(
    clippy::expect_used,
    reason = "the buffer holds a reply header built from a valid prepare header"
)]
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
#[expect(
    clippy::cast_possible_truncation,
    reason = "the frame is one header and one result section"
)]
#[expect(
    clippy::expect_used,
    reason = "the buffer holds a reply header echoed from a valid request header"
)]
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
#[expect(
    clippy::needless_pass_by_value,
    reason = "callers hand over a body built only for this reply, and their call sites stay as they are"
)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "a reply carries the result of one request, far below the 4 GiB of a `u32` size"
)]
#[expect(
    clippy::expect_used,
    reason = "the buffer holds a reply header built from a valid request header"
)]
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
#[expect(
    clippy::expect_used,
    reason = "`build_reply_from_request` returned a valid reply, so its header reads back"
)]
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
#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
#[expect(
    clippy::expect_used,
    reason = "the buffer holds a reply header echoed from a valid request header"
)]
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
#[expect(
    clippy::cast_possible_truncation,
    reason = "a `PrepareOk` frame is one header"
)]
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
        configuration_epoch: consensus.configuration_epoch(),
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

/// Whether the entries this replica holds match the hash chain of the current
/// view, and what to repair if they do not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewLogProof {
    /// Every op through the head is proven.
    Proven,
    /// Fetch `op`; retained entries above `unproven_through` match the view.
    Missing {
        /// The op to fetch.
        op: u64,
        /// Entries above it match the view. Zero when every held entry does.
        unproven_through: u64,
    },
    /// This replica holds an entry at every op in `first..=last`, and each differs
    /// from the view; retained entries above `last` match it.
    Divergent {
        /// Lowest op of the divergent run.
        first: u64,
        /// Highest op of the divergent run.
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
mod tests;
