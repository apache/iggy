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

use super::{ScanFloor, reconcile_partition_view_divergence};
use consensus::{AdoptedView, DvcHeaderKind, MergedLog, Sequencer, dvc_header_kind};
use iggy_binary_protocol::{CHECKSUM_UNSEALED, PrepareHeader, StartViewHeader};
use journal::Journal;

use message_bus::MessageBus;
use partitions::{IggyPartition, ViewWindowVerdict};

/// The lowest header in a view's suffix that can anchor a fence. A blank slot
/// names no identity, so its zero `parent` would link anything below it.
pub fn view_fence_anchor(headers: &[PrepareHeader]) -> Option<PrepareHeader> {
    headers
        .iter()
        .filter(|header| {
            matches!(dvc_header_kind(header), DvcHeaderKind::Valid) && header.anchors_chain()
        })
        .min_by_key(|header| header.op)
        .copied()
}

/// Fence what this replica holds between its commit point and the view's lowest
/// canonical header (or the adopted head, when the `StartView` named none).
///
/// Those entries can come from a log the view discarded, and nothing else
/// compares them before the commit walk applies them. Fencing, not truncating: a
/// hole or a missing anchor is no evidence against an entry, and truncating on
/// either drops entries this replica may be the only one to hold. An empty window
/// is fenced too, so whatever repair puts there is proven before it is applied.
pub fn fence_view_window_below<B, SB>(
    partition: &mut IggyPartition<B, SB>,
    pending: Option<&MergedLog>,
) where
    B: MessageBus,
    SB: journal::superblock::SuperblockStore,
{
    let anchor = pending.and_then(|pending| view_fence_anchor(&pending.headers));
    // Without an anchor the window runs to the adopted head, which the pending log
    // names; the sequencer can sit above it after an above-head truncation.
    let through = match (anchor, pending) {
        (Some(anchor), _) => anchor.op.saturating_sub(1),
        (None, Some(pending)) => pending.op_head,
        (None, None) => partition.consensus().sequencer().current_sequence(),
    };
    partition.fence_view_window(through, anchor);
}

/// Anchor a fence that adopted a blank head once a proven repair body fills that
/// head in the view's log, as a `StartView` naming the header would have.
pub async fn anchor_view_fence_from_view_log<B, SB>(
    partition: &mut IggyPartition<B, SB>,
    pending: Option<&MergedLog>,
) where
    B: MessageBus,
    SB: journal::superblock::SuperblockStore,
{
    if !partition.view_fence_unanchored()
        || pending.is_none_or(|pending| view_fence_anchor(&pending.headers).is_none())
    {
        return;
    }
    fence_view_window_below(partition, pending);
    let _: Option<ViewWindowVerdict> = partition.prove_view_window().await;
}

/// From this view's primary, and not behind what this replica already holds: an
/// older frame would truncate above its own head.
pub const fn start_view_may_anchor(
    (frame_view, sender, frame_op): (u32, u8, u64),
    view: u32,
    primary: u8,
    head: u64,
) -> bool {
    frame_view == view && sender == primary && frame_op >= head
}

/// Hand a fence still waiting for its anchor the headers a same-view `StartView`
/// carries: the probe answer a fenced replica asked for. A held entry the answer
/// names differently, or a proof that breaks, queues a truncation, as on adoption.
pub async fn anchor_view_fence_from_start_view<B, SB>(
    shard: u16,
    partition: &mut IggyPartition<B, SB>,
    header: &StartViewHeader,
    suffix_body: &[u8],
) where
    B: MessageBus,
    SB: journal::superblock::SuperblockStore,
{
    let consensus = partition.consensus();
    if !partition.view_fence_unanchored()
        || !start_view_may_anchor(
            (header.view, header.replica, header.op),
            consensus.view(),
            consensus.primary_index(header.view),
            consensus.sequencer().current_sequence(),
        )
    {
        return;
    }
    let suffix_log = match MergedLog::from_start_view(header, suffix_body) {
        Ok(suffix_log) if !suffix_log.headers.is_empty() => suffix_log,
        Ok(_) => return,
        Err(error) => {
            tracing::warn!(
                target: "shard",
                shard,
                namespace_raw = consensus.group(),
                view = header.view,
                %error,
                "start_view suffix did not decode, so the fence keeps waiting for an anchor"
            );
            return;
        }
    };
    let proof = AdoptedView {
        view: header.view,
        group: consensus.group(),
        partition_incarnation: consensus.partition_incarnation(),
        op_head: suffix_log.op_head,
        commit_max: suffix_log.commit_max,
        headers: suffix_log.headers,
    };
    if let Err(error) = proof.validate(consensus.cluster(), consensus.view()) {
        tracing::warn!(
            target: "shard",
            shard,
            namespace_raw = consensus.group(),
            view = header.view,
            %error,
            "start_view suffix names another partition or incarnation, so the fence keeps waiting for an anchor"
        );
        return;
    }
    let pending = proof.merged_log();
    if let Some(op) = first_view_divergence(partition, &pending) {
        tracing::warn!(
            target: "shard",
            shard,
            namespace_raw = partition.consensus().group(),
            op,
            view = header.view,
            "held partition entry at op {op} disagrees with the view's log, dropping from there"
        );
        partition.consensus().fence_view_log(op, op);
        if partition.has_io_dispatcher() {
            partition.defer_view_truncation(op..=u64::MAX, Vec::new(), Some(header.replica));
        } else if let Err(error) = partition.truncate_uncommitted_from(op).await {
            tracing::error!(target: "shard", shard, op, %error, "could not truncate diverging partition entries");
        } else {
            reconcile_partition_view_divergence(shard, partition, Some(&pending)).await;
        }
    }
    fence_view_window_below(partition, Some(&pending));
    let _: Option<ViewWindowVerdict> = partition.prove_view_window().await;
}

/// The lowest op above the fence floor where this replica holds an entry the view's
/// log names differently. The fence's chain proof stops below its anchor, so held
/// entries at or above it are compared here.
fn first_view_divergence<B, SB>(
    partition: &IggyPartition<B, SB>,
    pending: &MergedLog,
) -> Option<u64>
where
    B: MessageBus,
    SB: journal::superblock::SuperblockStore,
{
    let journal = &partition.log.journal().inner;
    let floor = partition.fence_floor();
    let top = pending.op_head.min(journal.last_op()?);
    pending
        .headers
        .iter()
        .filter(|canonical| {
            canonical.op > floor
                && canonical.op <= top
                && matches!(dvc_header_kind(canonical), DvcHeaderKind::Valid)
                && journal
                    .header_by_op(canonical.op)
                    .is_some_and(|local| !header_is_view_entry(&local, canonical))
        })
        .map(|canonical| canonical.op)
        .min()
}

/// Whether a locally journaled header IS the entry the view's log names at that op.
///
/// Identity, not presence: otherwise a stale prepare at the right op reads as
/// coverage everywhere: the repair ingest skips it as already held,
/// `RebuildPipeline` seeds the pipeline from it and self-acks, `CommitJournal`
/// applies it. `identity_checksum` excludes `view`, so a restamp still compares equal.
///
/// An unsealed checksum on either side is not evidence (a pre-seal WAL entry),
/// so it counts as agreement, as in `dvc_suffix_decode`.
pub const fn header_is_view_entry(local: &PrepareHeader, canonical: &PrepareHeader) -> bool {
    local.checksum == CHECKSUM_UNSEALED
        || canonical.checksum == CHECKSUM_UNSEALED
        || local.checksum == canonical.checksum
}

/// The lowest op in the merged log this replica cannot serve, or `None` when the
/// view can start.
///
/// Coverage is identity, not presence (see [`header_is_view_entry`]): starting a view
/// over a differing entry commits this replica's own operation where the view says
/// another belongs.
///
/// Covers every op the merged log names, including headers inherited from senders
/// behind the canonical `log_view`, which sit below the canonical window where header
/// repair cannot walk back to them. `repair_floor` drops the ops whose journal entry
/// is legitimately gone AND whose identity is already settled: on the metadata plane
/// ops compacted under a snapshot, on the partition plane ops at or below the local
/// commit point. Neither can diverge from the merged log (a committed or compacted
/// op is the quorum's op), and no repair puts the journal entry back, so demanding
/// one parks the view change forever.
///
/// Not a residency bound. `evict_prefix` clears the header vec up to `commit_max`
/// (the cluster frontier), so ops above `repair_floor` can be non-resident and
/// still serveable, from the evicted ring or the flushed segments. Callers pass a
/// `header_at` that reads both.
///
/// Opens at [`merged_log_scan_floor`](crate::merged_log_scan_floor): the merged commit point alone
/// would declare the log serveable over a local gap, promoting a replica whose `CommitJournal`
/// gap-stops below where `RebuildPipeline` seeds.
///
/// Below the merged commit point, identity rests on the fault model rather than on
/// this scan. The merged log names headers only from the DVC suffixes, which span
/// `commit..=op` per sender, so an op the widened floor admits under
/// `pending.commit_max` usually has no canonical header and `held` degrades to
/// bare residency. Sound under crash-stop, where a committed op is the quorum's
/// op. Not a Byzantine or bit-rot guard: corruption is `verify_prepare_integrity`'s
/// job on the ingest side.
pub fn first_op_not_covered(
    pending: &MergedLog,
    floor: ScanFloor,
    header_at: impl Fn(u64) -> Option<PrepareHeader>,
) -> Option<u64> {
    // Indexed once: a lagging replica probes up to a journal of ops, and walking
    // every merged header per probe cost window x headers. The sort is stable, so
    // the dedup keeps the header a front-to-back search would find first.
    let mut canonical: Vec<(u64, &PrepareHeader)> = pending
        .headers
        .iter()
        .chain(pending.committed_elsewhere.iter())
        .map(|header| (header.op, header))
        .collect();
    canonical.sort_by_key(|(op, _)| *op);
    canonical.dedup_by_key(|(op, _)| *op);
    let held = |op: u64| {
        let Some(local) = header_at(op) else {
            return false;
        };
        canonical
            .binary_search_by_key(&op, |(op, _)| *op)
            .ok()
            .and_then(|index| canonical.get(index))
            .is_none_or(|(_, view_entry)| header_is_view_entry(&local, view_entry))
    };
    (floor.opens_at(pending)..=pending.op_head)
        .find(|op| !held(*op))
        .or_else(|| {
            // NOT raised to `opens_at`: these ops sit outside the merged window
            // by construction, and dropping the ones below it would start the
            // view over a committed op this replica cannot serve. The repair
            // window is floored to match instead, via
            // `MetadataRepairSession::from_op`.
            pending
                .committed_elsewhere
                .iter()
                .map(|header| header.op)
                .filter(|op| *op > floor.repair_floor)
                .find(|op| !held(*op))
        })
}

/// The adopted view's header at `op`, or `None` when the view says nothing about
/// it.
///
/// Headers run high-to-low from the view's head, so the slot is arithmetic. The
/// op is re-checked rather than assumed: a mismatch means the range is not the
/// contiguous run this indexing needs, and inventing a header for the wrong op
/// is worse than reporting none.
pub fn view_header_at(view_headers: &[PrepareHeader], op: u64) -> Option<&PrepareHeader> {
    let head = view_headers.first()?.op;
    let index = usize::try_from(head.checked_sub(op)?).ok()?;
    let header = view_headers.get(index)?;
    if header.op != op || matches!(dvc_header_kind(header), DvcHeaderKind::Blank) {
        return None;
    }
    Some(header)
}
