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

//! Merging a `DoViewChange` quorum into the new view's log: for every op that
//! might be uncommitted, does the new view keep it or discard it?
//!
//! Keeping an op that was never committed costs a wasted slot. Discarding one
//! that WAS committed loses acknowledged client data, so the only proof accepted
//! for discarding is a nack quorum: enough replicas that trust their logs stating
//! they never prepared it that a replication quorum provably never formed. Absent
//! that the op is
//! kept, and if no replica offers its body the view does not start. Stalling is
//! visible and recoverable; losing the op is neither.
//!
//! One discard needs no such proof. When too few senders trust their logs and
//! every replica reports that it cannot serve an op above the commit point,
//! stalling recovers nothing, so the view starts without the op. See
//! [`MergeQuorums::unservable_discards`].

#[cfg(test)]
use crate::view_change_quorum::DvcSuffix;
use crate::view_change_quorum::{
    DvcQuorumArray, DvcSuffixError, StoredDvc, dvc_count, dvc_iter, dvc_quorum_array_empty,
    dvc_record, dvc_suffix_decode,
};
use iggy_binary_protocol::{CHECKSUM_UNSEALED, PrepareHeader, StartViewHeader};
use std::ops::ControlFlow;

/// Sizes the merge needs from the replica.
#[derive(Debug, Clone, Copy)]
pub struct MergeQuorums {
    /// `DoViewChange` messages needed before a view may start.
    pub view_change: usize,
    /// Nacks needed to prove an op uncommitted, so it may be discarded.
    pub nack_prepare: usize,
    /// Voters that can still report, which bounds how many more DVCs could
    /// arrive: the group size less the voters this node retired as lost.
    pub replica_count: usize,
    /// Cluster-wide pipeline ceiling: an op further than this below a sender's head
    /// cannot still be uncommitted, since no node could have kept it in flight.
    ///
    /// NOT this node's configured depth. The bound applies to a *peer's* head op,
    /// and a local depth larger than that peer's manufactures a commit the peer
    /// never made. Every node's depth is pinned below `DVC_HEADERS_MAX`, so the
    /// ceiling holds for all of them.
    pub prepare_queue_ceiling: u64,
    /// Whether a sender whose head stops below an op counts as nacking it.
    ///
    /// Sound only when every sender's log holds every op it acknowledged. A
    /// replica that acknowledges a prepare before writing it can restart with a
    /// shorter log and so "never prepared" an op it helped commit. Off, such ops
    /// stay unless an explicit or conflicting-header nack quorum discards them,
    /// so the merge keeps more history, never less.
    pub absence_nacks: bool,
    /// Empty votes the every-replica merge may take. An empty vote holds none
    /// of the ops its sender acknowledged, so a replication quorum of them can
    /// hide an op that only those senders acknowledged. Where a restart keeps
    /// every acknowledged prepare, only a replica that lost its storage casts
    /// one, and fewer than a replication quorum of them leave every committed op
    /// in some other sender's log.
    pub empty_votes_max: usize,
    /// Whether an op above the commit point is discarded, with every op above
    /// it, once every replica has reported and each one shows that it cannot
    /// serve the op. Off, such an op stalls the view for good.
    ///
    /// Not a proof that the op never committed. Sound only in the merge that
    /// takes every replica because fewer senders than a view-change quorum
    /// trust their logs. From three replicas up, at least a replication quorum
    /// of senders may then have lost writes they acknowledged, a loss that
    /// `replicated` durability already allows, and with every replica reported
    /// no later message can supply the body. In a smaller group one nack is a
    /// nack quorum, so no op reaches this rule.
    ///
    /// The commit point is the one the senders report, and a sender reports
    /// its own only up to its head (`VsrConsensus::dvc_commit`). A backup that
    /// learned of a commit from a heartbeat before the prepare arrived cannot
    /// name it, so the rule can discard an op that such a backup knows as
    /// committed.
    ///
    /// An empty vote counts as a replica that cannot serve the op. Its sender
    /// holds no certified log and waits for a state transfer. Only the primary
    /// of a started view serves one, so waiting for that log would stall this
    /// view too, unless the primary of an earlier view still serves it. When
    /// such an install ends, the sender votes with its log and `dvc_record`
    /// replaces the empty vote, but a merge that already decided stays.
    pub unservable_discards: bool,
}

/// What the collected DVCs say about starting the view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutcome {
    /// Fewer than `view_change` DVCs so far.
    AwaitingQuorum,
    /// Quorum is in, but some op is neither provably dead nor recoverable and an
    /// unreported replica could still settle it. Wait for them.
    AwaitingRepair {
        /// The op that cannot yet be decided.
        undecided_op: u64,
    },
    /// Every replica reported and an op is still neither provably dead nor
    /// recoverable. Data loss already happened, and truncating here would turn it
    /// from detected into silent. Only a real vote that replaces an empty one
    /// (see [`dvc_record`]) gives a later merge more to decide on. Not returned
    /// for an op that [`MergeQuorums::unservable_discards`] discards.
    Deadlocked {
        /// The op that cannot be decided.
        undecided_op: u64,
    },
    /// The view can start.
    Ready(MergedLog),
}

/// The log the new primary adopts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedLog {
    /// New head op. Below the highest op any canonical sender reported when a
    /// nack quorum proved the ops above it dead.
    pub op_head: u64,
    /// Highest op the quorum proves committed. The merge never discards at or
    /// below this.
    pub commit_max: u64,
    /// Canonical headers for `commit_max..=op_head`, ordered high-to-low op.
    /// The new primary installs these over its own log.
    pub headers: Vec<PrepareHeader>,
    /// Headers non-canonical senders report committed and the canonical chain
    /// corroborates. See `committed_elsewhere`.
    pub committed_elsewhere: Vec<PrepareHeader>,
}

impl MergedLog {
    /// The log a `StartView` announces: its suffix slots verbatim, blanks included,
    /// and no headers when it carries numbers only.
    ///
    /// # Errors
    /// Returns the decode error when the suffix body is malformed.
    pub fn from_start_view(
        header: &StartViewHeader,
        suffix_body: &[u8],
    ) -> Result<Self, DvcSuffixError> {
        let suffix = dvc_suffix_decode(suffix_body, header.op, 0, 0)?;
        Ok(Self {
            op_head: header.op,
            commit_max: header.commit,
            headers: suffix.headers().to_vec(),
            committed_elsewhere: Vec::new(),
        })
    }
}

/// [`MergeQuorums::empty_votes_max`] where a restart keeps every acknowledged prepare.
#[must_use]
pub fn empty_votes_max(write_quorum: usize, unrecorded: usize, gone: usize) -> usize {
    write_quorum - 1 + unrecorded.saturating_sub(1) + usize::from(unrecorded > 0 && gone > 0)
}

/// Highest op the quorum proves committed.
///
/// Three independent lower bounds, because a single sender's view of the commit
/// point can lag arbitrarily while the cluster's cannot:
/// * each sender's own reported commit,
/// * the `commit` its head prepare carries, stamped by that op's primary,
/// * its head minus the cluster-wide pipeline ceiling, since nothing further back
///   than one pipeline can still be in flight.
///
/// The lowest op in a sender's suffix is deliberately NOT a fourth bound, and
/// re-adding one is a data-loss bug. It would be sound only if the suffix floor
/// were the commit point by construction; here it is computed, and two paths in
/// `build_dvc_suffix` raise it above the sender's commit (ops are 1-based, so
/// commit 0 floors at op 1; the `DVC_HEADERS_MAX` clamp drops the bottom of an
/// over-wide window). Nothing on the wire distinguishes the two.
///
/// Nothing is lost by omitting it: the snapshot is tagged with the `(op, commit)`
/// the header is stamped with and dropped on a mismatch, so the floor either
/// equals `dvc.commit`, already the first bound, or exceeds it, the unsound case.
#[must_use]
pub fn merge_commit_max(quorum: &DvcQuorumArray, prepare_queue_ceiling: u64) -> u64 {
    let mut commit_max = 0;
    for dvc in dvc_iter(quorum) {
        commit_max = commit_max.max(dvc.commit);
        commit_max = commit_max.max(dvc.op.saturating_sub(prepare_queue_ceiling));
        if let Some(head) = dvc.suffix.headers().first() {
            commit_max = commit_max.max(head.commit);
        }
    }
    commit_max
}

/// Highest `log_view` any sender reported.
///
/// Senders at this `log_view` were in every earlier view change, so their headers
/// already reflect the truncations those views decided. That makes them canonical,
/// and a lower-`log_view` sender disagreeing is evidence against its own header.
fn log_view_canonical(quorum: &DvcQuorumArray) -> Option<u32> {
    dvc_iter(quorum).map(|dvc| dvc.log_view).max()
}

/// Per-op tally over the whole quorum.
struct OpVerdict<'a> {
    canonical: Option<&'a PrepareHeader>,
    /// Senders holding the canonical header AND able to serve its body.
    copies: usize,
    nacks: usize,
    /// Senders whose log reaches this op and whose suffix neither describes nor
    /// nacks it. Such a sender may still hold the body.
    abstentions: usize,
    /// Canonical senders disagree about this op, so no header here is trustworthy.
    conflict: bool,
}

/// What the canonical senders say about one op.
struct CanonicalAt<'a> {
    header: Option<&'a PrepareHeader>,
    /// Two senders at the canonical `log_view` disagree here.
    conflict: bool,
    /// A sender at the canonical `log_view` reported the op blank without a nack:
    /// it cannot describe the op, which is no proof that it never prepared it.
    abstained: bool,
}

/// The canonical header at `op`, whether the canonical senders agree, and whether
/// one of them abstained.
///
/// Every canonical sender is consulted, not just the first: they were all in
/// normal status in that view and a primary prepares one thing per op, so a
/// disagreement is not a vote but proof that one header is wrong with no way to
/// tell which. The caller treats the op as undecidable.
fn canonical_header_at<'a>(canonical_senders: &[&'a StoredDvc], op: u64) -> CanonicalAt<'a> {
    let mut header: Option<&'a PrepareHeader> = None;
    let mut conflict = false;
    let mut abstained = false;
    for dvc in canonical_senders {
        let Some(index) = dvc.suffix.index_of(dvc.op, op) else {
            // A log that reaches the op through a suffix that leaves it out says
            // nothing about it, as in `tally_op`. Only a log that stops below the
            // op shows that the view dropped it.
            abstained |= dvc.op >= op;
            continue;
        };
        let Some(candidate) = dvc.suffix.valid_header_at(index) else {
            abstained |= !dvc.suffix.nacks(index);
            continue;
        };
        match header {
            Some(existing) if existing.checksum != candidate.checksum => conflict = true,
            Some(_) => {}
            None => header = Some(candidate),
        }
    }
    CanonicalAt {
        header,
        conflict,
        abstained,
    }
}

/// Tally every sender's position on `op`.
///
/// A sender with [`StoredDvc::untrusted_log`] counts as a copy when it serves
/// the canonical body and never as a nack of any kind. Its log may have lost or
/// rolled back prepares it acknowledged, so a missing, bodiless or different
/// entry proves nothing about what it acknowledged, and keeping an op is always
/// safe. With only trusted senders nacking, a nack quorum stays outside every
/// replication quorum that could have committed the op.
fn tally_op<'a>(
    quorum: &'a DvcQuorumArray,
    canonical_senders: &[&'a StoredDvc],
    canonical_log_view: u32,
    op: u64,
    absence_nacks: bool,
) -> OpVerdict<'a> {
    let CanonicalAt {
        header: canonical,
        conflict,
        abstained,
    } = canonical_header_at(canonical_senders, op);
    let mut copies = 0;
    let mut nacks = 0;
    let mut abstentions = 0;

    for dvc in dvc_iter(quorum) {
        // The sender's log stops below this op, so it never prepared it.
        if dvc.op < op {
            if absence_nacks && !dvc.untrusted_log {
                nacks += 1;
            }
            continue;
        }
        let Some(index) = dvc.suffix.index_of(dvc.op, op) else {
            // The sender said nothing about this op, so it abstains: no nack, no
            // copy. Counting silence as a nack is sound only when every DVC carries
            // headers, since then falling outside a window means being above it.
            // Two cases here are not, and abstaining costs a slower view change
            // where nacking costs data.
            //
            // An empty suffix is not a vote. It comes from a replica with
            // nothing uncommitted, or one whose snapshot no longer matches its
            // log; reading it as
            // agreement with someone else's nack discards a committed op on one real
            // nack plus one silence. And with `dvc.op >= op` established above, a
            // non-empty suffix not covering `op` puts `op` below the sender's window
            // floor, at or below its own commit point, so nacking it is backwards.
            // Only the defensive `DVC_HEADERS_MAX` clamp reaches that.
            abstentions += 1;
            continue;
        };

        let held = dvc.suffix.valid_header_at(index);
        let offers_body = dvc.suffix.offers_body(index);
        if let (Some(held), Some(canonical)) = (held, canonical)
            && offers_body
            && held.checksum == canonical.checksum
        {
            copies += 1;
        }

        if dvc.untrusted_log {
            // Past a copy its entry takes a position and proves nothing. Only a
            // blank without its nack bit abstains.
            if held.is_none() && !dvc.suffix.nacks(index) {
                abstentions += 1;
            }
            continue;
        }
        if dvc.suffix.nacks(index) {
            // Explicit: the sender proves it never prepared this op.
            nacks += 1;
        } else if let Some(held) = held {
            if !offers_body && op > dvc.commit {
                // A prepare is journaled before it is acked, so a header this
                // sender cannot serve, above its own commit, proves it is outside
                // the ack set. Below that commit a missing body is compaction.
                nacks += 1;
            } else {
                // Only a sender BEHIND the canonical log_view can implicitly
                // nack. Without this, corrupting one canonical header in transit
                // turns every honest sender's correct header into an implicit
                // nack against the garbage: a nack quorum on three replicas. A
                // same-log_view disagreement is evidence, not a vote, and goes
                // through `conflict`.
                let may_nack_implicitly = dvc.log_view < canonical_log_view;
                match canonical {
                    // Implicit: the sender holds a DIFFERENT prepare, so not this one.
                    Some(canonical)
                        if may_nack_implicitly && held.checksum != canonical.checksum =>
                    {
                        nacks += 1;
                    }
                    // Implicit: no canonical sender holds anything here, so a newer
                    // view already truncated this op and the sender holds a corpse.
                    // Not when a canonical sender abstained: it may hold this very
                    // prepare, and then the sender's copy is no corpse.
                    None if may_nack_implicitly && !abstained => nacks += 1,
                    _ => {}
                }
            }
        } else {
            // A blank without its nack bit: the sender cannot describe the op.
            abstentions += 1;
        }
    }

    OpVerdict {
        canonical,
        copies,
        nacks,
        abstentions,
        conflict,
    }
}

/// Collect the canonical headers for `commit_max..=op_head`, high-to-low.
///
/// Checks the hash chain as it walks: a break means the canonical senders agreed
/// on individual ops but not on one history, which no later step would notice.
fn canonical_headers(
    canonical_senders: &[&StoredDvc],
    op_head: u64,
    commit_max: u64,
) -> Option<Vec<PrepareHeader>> {
    if op_head == 0 {
        return Some(Vec::new());
    }
    let floor = commit_max.max(1);
    let mut headers = Vec::new();
    let mut child: Option<PrepareHeader> = None;
    let mut op = op_head;
    loop {
        let at = canonical_header_at(canonical_senders, op);
        if at.conflict {
            return None;
        }
        let header = *at.header?;
        if let Some(child) = child
            && child.parent != header.checksum
        {
            tracing::error!(
                op,
                child_op = child.op,
                "view-change headers do not hash-chain; refusing to install"
            );
            return None;
        }
        child = Some(header);
        headers.push(header);
        if op <= floor {
            break;
        }
        op -= 1;
    }
    Some(headers)
}

/// Headers a non-canonical sender reports committed, corroborated by the canonical
/// chain.
///
/// Needed because header repair stops at a gap, so an op missing below the new
/// primary's commit point can never be repaired into place.
///
/// But a sender's `commit` is not proof: `commit_max` advances from the primary's
/// claim without checking the local log matches, and reconcile leaves a divergent
/// entry at or below the applied floor in place. So a replica can honestly report
/// `commit >= N` holding a header at N that never committed. Nothing journals these,
/// but they pin the repair gate: the genuine repaired prepare then mismatches and is
/// discarded, and the view change stalls at N.
///
/// So each candidate must be the `parent` the entry one op above names, walking down
/// from the canonical window: the canonical senders vouch, not the offering sender.
/// One that chains to nothing is dropped, leaving the op unconstrained for repair
/// rather than pinned to an unconfirmable header. Unsealed on either side passes.
///
/// `None` when two senders report *different* prepares committed at one op: as in
/// [`canonical_header_at`], undecidable.
fn committed_elsewhere(
    quorum: &DvcQuorumArray,
    canonical_log_view: u32,
    already_installed: &[PrepareHeader],
) -> Option<Vec<PrepareHeader>> {
    let mut claimed: Vec<PrepareHeader> = Vec::new();
    for dvc in dvc_iter(quorum).filter(|dvc| dvc.log_view < canonical_log_view) {
        for (index, header) in dvc.suffix.headers().iter().enumerate() {
            if header.op > dvc.commit {
                continue;
            }
            if dvc.suffix.valid_header_at(index).is_none() {
                continue;
            }
            if already_installed
                .iter()
                .any(|installed| installed.op == header.op)
            {
                continue;
            }
            if let Some(queued) = claimed.iter().find(|queued| queued.op == header.op) {
                if queued.checksum != header.checksum {
                    tracing::error!(
                        op = header.op,
                        "replicas disagree about the prepare committed at op {}; refusing to \
                         choose one to install",
                        header.op
                    );
                    return None;
                }
                continue;
            }
            claimed.push(*header);
        }
    }

    // Descending, so the entry a candidate must parent is already canonical or
    // already corroborated.
    claimed.sort_unstable_by_key(|header| std::cmp::Reverse(header.op));
    let mut extra: Vec<PrepareHeader> = Vec::new();
    for header in claimed {
        let child = already_installed
            .iter()
            .chain(extra.iter())
            .find(|candidate| candidate.op == header.op + 1);
        let Some(child) = child else {
            tracing::warn!(
                op = header.op,
                "op {} reported committed but nothing in the view's log chains to it; \
                 leaving it unconstrained for repair",
                header.op
            );
            continue;
        };
        if child.parent != header.checksum
            && child.parent != CHECKSUM_UNSEALED
            && header.checksum != CHECKSUM_UNSEALED
        {
            tracing::warn!(
                op = header.op,
                child_op = child.op,
                "op {} reported committed but the entry above does not name it as parent; \
                 dropping the claim",
                header.op
            );
            continue;
        }
        extra.push(header);
    }
    Some(extra)
}

/// Decide the new view's log from `DoViewChange`s whose senders may have lost
/// ops they acknowledged, as a sender with [`StoredDvc::untrusted_log`] can.
///
/// Such a sender acknowledged prepares before writing them and then restarted,
/// so its head can stop below ops it helped commit, and its `log_view` says
/// nothing about how much of that view's log survived. Two quorums are safe:
///
/// * `view_change` trusted senders, merged alone as plain VSR. A committed op
///   was acknowledged by a replication quorum, which any `view_change` replicas
///   intersect, so some trusted sender acknowledged it. Having lost nothing, that
///   sender still holds it or adopted a later view whose log does, and its
///   absence nacks are honest. Untrusted senders contribute no log and no nacks.
/// * Every replica, absence nacks off, untrusted senders counted for their
///   copies only. No holder of a committed op is left out, and an untrusted log
///   may have lost or rolled back prepares its sender acknowledged, so no entry
///   in it proves an op uncommitted.
///
/// Trusted senders alone may leave an op undecided that an untrusted sender's
/// body would settle, so once every replica has reported, at least one of them
/// untrusted, the second rule gets its turn rather than waiting on DVCs that
/// will never come.
///
/// When the second rule runs because fewer than `view_change` senders are
/// trusted, it also discards an op above the commit point that no sender can
/// serve, where it would otherwise stall the view: see
/// [`MergeQuorums::unservable_discards`]. Not when it runs after a trusted
/// quorum left an op undecided.
///
/// `quorums.view_change` is the plain quorum, and `quorums.absence_nacks` and
/// `quorums.unservable_discards` are ignored: all three follow from which rule
/// applies.
#[must_use]
pub fn merge_view_change(quorum: &DvcQuorumArray, quorums: MergeQuorums) -> MergeOutcome {
    let received = dvc_count(quorum);
    let trusted = dvc_iter(quorum).filter(|dvc| !dvc.untrusted_log).count();
    if trusted >= quorums.view_change {
        let trusted_quorums = MergeQuorums {
            absence_nacks: true,
            unservable_discards: false,
            ..quorums
        };
        let outcome = if trusted == received {
            merge_dvc_quorum(quorum, trusted_quorums)
        } else {
            let mut trusted_only = dvc_quorum_array_empty();
            for dvc in dvc_iter(quorum).filter(|dvc| !dvc.untrusted_log) {
                let _: bool = dvc_record(&mut trusted_only, dvc.clone());
            }
            merge_dvc_quorum(&trusted_only, trusted_quorums)
        };
        // With every sender trusted the all-n merge differs only by dropping
        // absence nacks, which would turn a detected deadlock into a guess.
        if matches!(outcome, MergeOutcome::Ready(_))
            || received < quorums.replica_count
            || trusted == received
        {
            return outcome;
        }
        if let MergeOutcome::Deadlocked { undecided_op } = outcome {
            tracing::warn!(
                undecided_op,
                trusted,
                received,
                "trusted logs deadlock at op {undecided_op}; merging every replica's log \
                 without absence nacks instead"
            );
        }
    } else if received < quorums.replica_count {
        return MergeOutcome::AwaitingQuorum;
    }
    if dvc_iter(quorum).filter(|dvc| dvc.is_empty_vote()).count() > quorums.empty_votes_max {
        return MergeOutcome::AwaitingQuorum;
    }
    merge_dvc_quorum(
        quorum,
        MergeQuorums {
            view_change: quorums.replica_count,
            absence_nacks: false,
            unservable_discards: trusted < quorums.view_change,
            ..quorums
        },
    )
}

/// Decide whether the new view can start, and with what log.
///
/// Walks every op that might be uncommitted, from the proven commit point to the
/// highest a canonical sender reported, stopping at the first proved dead.
#[must_use]
pub fn merge_dvc_quorum(quorum: &DvcQuorumArray, quorums: MergeQuorums) -> MergeOutcome {
    let received = dvc_count(quorum);
    if received < quorums.view_change {
        return MergeOutcome::AwaitingQuorum;
    }

    let Some(canonical_log_view) = log_view_canonical(quorum) else {
        return MergeOutcome::AwaitingQuorum;
    };
    let canonical_senders: Vec<&StoredDvc> = dvc_iter(quorum)
        .filter(|dvc| dvc.log_view == canonical_log_view)
        .collect();
    debug_assert!(
        !canonical_senders.is_empty(),
        "the max log_view must be held by at least one sender"
    );

    let commit_max = merge_commit_max(quorum, quorums.prepare_queue_ceiling);
    let op_head_max = canonical_senders
        .iter()
        .map(|dvc| dvc.op)
        .max()
        .unwrap_or(commit_max)
        .max(commit_max);

    if op_head_max == 0 {
        // Nothing was ever prepared, so nothing to decide. Ops are 1-based, and
        // scanning op 0 reads every sender's absent entry as a nack, manufacturing
        // a nack quorum for an op that does not exist.
        return MergeOutcome::Ready(MergedLog {
            op_head: 0,
            commit_max: 0,
            headers: Vec::new(),
            committed_elsewhere: Vec::new(),
        });
    }

    let op_head = match merged_op_head(
        quorum,
        &canonical_senders,
        canonical_log_view,
        commit_max,
        op_head_max,
        received,
        quorums,
    ) {
        ControlFlow::Continue(op_head) => op_head,
        ControlFlow::Break(outcome) => return outcome,
    };

    debug_assert!(op_head >= commit_max);
    let Some(headers) = canonical_headers(&canonical_senders, op_head, commit_max) else {
        return MergeOutcome::Deadlocked {
            undecided_op: op_head,
        };
    };
    let Some(committed_elsewhere) = committed_elsewhere(quorum, canonical_log_view, &headers)
    else {
        // Two senders disagree about a committed op. Not a repair problem: these
        // install without a nack quorum, and no message resolves which is true.
        return MergeOutcome::Deadlocked {
            undecided_op: op_head,
        };
    };

    MergeOutcome::Ready(MergedLog {
        op_head,
        commit_max,
        headers,
        committed_elsewhere,
    })
}

/// Walk every op that might be uncommitted, from the proven commit point up to
/// `op_head_max`, stopping at the first proved dead. Continues with the head of
/// the merged log, or breaks with the outcome that stops the merge.
fn merged_op_head(
    quorum: &DvcQuorumArray,
    canonical_senders: &[&StoredDvc],
    canonical_log_view: u32,
    commit_max: u64,
    op_head_max: u64,
    received: usize,
    quorums: MergeQuorums,
) -> ControlFlow<MergeOutcome, u64> {
    let mut op_head = op_head_max;
    // Start at the proven commit point, or op 1 when nothing is committed. The
    // commit point is scanned so the adopted log is anchored on a servable header.
    let mut op = commit_max.max(1);
    while op <= op_head_max {
        let verdict = tally_op(
            quorum,
            canonical_senders,
            canonical_log_view,
            op,
            quorums.absence_nacks,
        );

        if verdict.nacks >= quorums.nack_prepare {
            if op <= commit_max {
                // A nack quorum for a committed op is impossible under quorum
                // intersection, so a peer lied or a bitset is wrong. Refuse the
                // view rather than assert, so one bad peer stalls the group instead
                // of panicking a node into a restart loop.
                tracing::error!(
                    op,
                    commit_max,
                    nacks = verdict.nacks,
                    nack_quorum = quorums.nack_prepare,
                    "nack quorum for an op the quorum proves committed; refusing the view"
                );
                return ControlFlow::Break(MergeOutcome::Deadlocked { undecided_op: op });
            }
            op_head = op - 1;
            break;
        }

        if verdict.conflict {
            // Senders all in normal status in the same view disagree about what it
            // prepared here. One header is wrong with no way to tell which, so
            // refuse rather than pick.
            tracing::error!(
                op,
                log_view = canonical_log_view,
                "replicas at the same log_view disagree about op {op}; refusing to choose a \
                 canonical header for it"
            );
            return ControlFlow::Break(if received < quorums.replica_count {
                MergeOutcome::AwaitingRepair { undecided_op: op }
            } else {
                MergeOutcome::Deadlocked { undecided_op: op }
            });
        }

        if verdict.canonical.is_none() || verdict.copies == 0 {
            // Neither provably dead nor recoverable. An outstanding replica may
            // hold the body or supply the deciding nack.
            if received < quorums.replica_count {
                return ControlFlow::Break(MergeOutcome::AwaitingRepair { undecided_op: op });
            }
            // Not a proof, see `MergeQuorums::unservable_discards`: every sender
            // took a position on this op and none can serve it.
            if quorums.unservable_discards && op > commit_max && verdict.abstentions == 0 {
                tracing::error!(
                    op,
                    discarded_through = op_head_max,
                    commit_max,
                    nacks = verdict.nacks,
                    nack_quorum = quorums.nack_prepare,
                    "every replica reported and none can serve op {op}; discarding it and every \
                     op above it"
                );
                op_head = op - 1;
                break;
            }
            tracing::error!(
                op,
                canonical = verdict.canonical.is_some(),
                copies = verdict.copies,
                nacks = verdict.nacks,
                nack_quorum = quorums.nack_prepare,
                "every replica reported and op {op} is neither recoverable nor provably \
                 uncommitted; the view cannot start"
            );
            return ControlFlow::Break(MergeOutcome::Deadlocked { undecided_op: op });
        }

        op += 1;
    }

    ControlFlow::Continue(op_head)
}

/// Build a suffix for a sender that holds every op in `commit..=op` with a
/// servable body. Test helper.
#[cfg(test)]
#[must_use]
pub fn suffix_all_present(headers: Vec<PrepareHeader>) -> DvcSuffix {
    // `1 << 128` overflows, and a full-width suffix is exactly what the clamp
    // produces, so the widest case cannot use the shift. Past the width is left to
    // `DvcSuffix::new`, which rejects it by name rather than as an overflow.
    let count = u32::try_from(headers.len()).unwrap_or(u32::MAX).min(128);
    let mask = u128::MAX.checked_shr(128 - count).unwrap_or(0);
    DvcSuffix::new(headers, 0, mask)
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;
    use crate::DVC_HEADERS_MAX;
    use crate::view_change_quorum::dvc_blank;
    use iggy_binary_protocol::{Command, Operation};

    /// Three replicas: replication 2, view-change 2, nack 2.
    fn quorums_r3() -> MergeQuorums {
        MergeQuorums {
            view_change: 2,
            nack_prepare: 2,
            replica_count: 3,
            prepare_queue_ceiling: 32,
            absence_nacks: true,
            empty_votes_max: 3,
            unservable_discards: false,
        }
    }

    /// A prepare whose checksum derives from its op, so the hash chain connects.
    fn prepare(op: u64, view: u32) -> PrepareHeader {
        PrepareHeader {
            command: Command::Prepare,
            operation: Operation::CreateStream,
            op,
            view,
            checksum: u128::from(op) | (u128::from(view) << 64),
            parent: if op <= 1 {
                0
            } else {
                u128::from(op - 1) | (u128::from(view) << 64)
            },
            // Left at zero so each test drives `commit_max` through the bound it is
            // about; `merge_commit_max` honours this field, covered separately below.
            commit: 0,
            ..Default::default()
        }
    }

    /// Headers for `low..=high`, ordered high-to-low as a suffix requires.
    fn suffix_headers(low: u64, high: u64, view: u32) -> Vec<PrepareHeader> {
        (low..=high).rev().map(|op| prepare(op, view)).collect()
    }

    fn dvc(replica: u8, log_view: u32, op: u64, commit: u64, suffix: DvcSuffix) -> StoredDvc {
        StoredDvc {
            replica,
            log_view,
            op,
            commit,
            suffix,
            untrusted_log: false,
            log_scanned: true,
        }
    }

    #[test]
    fn given_agreeing_quorum_when_merging_should_adopt_the_shared_head() {
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 5, 3, suffix_all_present(suffix_headers(3, 5, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 5, 3, suffix_all_present(suffix_headers(3, 5, 1))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("an agreeing quorum must be ready");
        };
        assert_eq!(log.op_head, 5);
        assert_eq!(log.commit_max, 3);
        assert_eq!(
            log.headers.iter().map(|h| h.op).collect::<Vec<_>>(),
            vec![5, 4, 3],
            "headers run high-to-low from the head down to commit_max"
        );
    }

    #[test]
    fn given_nack_quorum_above_commit_when_merging_should_truncate_to_the_nacked_op() {
        // Both survivors hold 1..=3 and never prepared 4, so the head drops to 3.
        let mut quorum = dvc_quorum_array_empty();
        let mut headers = suffix_headers(2, 4, 1);
        headers[0] = dvc_blank(4);
        let nack_op_four = DvcSuffix::new(headers.clone(), 0b001, 0b110);
        dvc_record(&mut quorum, dvc(0, 1, 4, 2, nack_op_four.clone()));
        dvc_record(&mut quorum, dvc(1, 1, 4, 2, nack_op_four));

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("a nack quorum must decide the view");
        };
        assert_eq!(log.op_head, 3, "op 4 is provably uncommitted");
        assert!(log.headers.iter().all(|header| header.op <= 3));
    }

    #[test]
    fn given_one_nack_short_of_quorum_when_merging_should_keep_the_op() {
        // Replica 0 never saw op 4; replica 1 holds it and can serve it. One nack
        // is short of the quorum of 2, so op 4 survives.
        let mut quorum = dvc_quorum_array_empty();
        let mut holed = suffix_headers(2, 4, 1);
        holed[0] = dvc_blank(4);
        dvc_record(
            &mut quorum,
            dvc(0, 1, 4, 2, DvcSuffix::new(holed, 0b001, 0b110)),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 4, 2, suffix_all_present(suffix_headers(2, 4, 1))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("one nack must not decide the view");
        };
        assert_eq!(log.op_head, 4, "a single nack cannot discard op 4");
        assert!(
            log.headers.iter().any(|header| header.op == 4),
            "the surviving op must be installed"
        );
    }

    #[test]
    fn given_committed_op_when_nacked_by_quorum_should_refuse_rather_than_truncate() {
        // A nack quorum at or below the proven commit point is impossible under
        // quorum intersection. If it appears anyway, refuse; never truncate.
        let mut quorum = dvc_quorum_array_empty();
        let blanks = vec![dvc_blank(3)];
        let all_nacked = DvcSuffix::new(blanks, 0b1, 0b0);
        dvc_record(&mut quorum, dvc(0, 1, 3, 3, all_nacked.clone()));
        dvc_record(&mut quorum, dvc(1, 1, 3, 3, all_nacked));

        assert_eq!(
            merge_dvc_quorum(&quorum, quorums_r3()),
            MergeOutcome::Deadlocked { undecided_op: 3 },
            "a committed op must never be truncated"
        );
    }

    #[test]
    fn given_blank_commit_point_from_every_sender_should_deadlock() {
        // The commit point is scanned and may not be discarded, so a sender that
        // reports it blank is deferring to a peer. When every sender defers there
        // is no peer left and the view cannot start.
        //
        // Nothing in the merge can rescue this, which is why the senders must not
        // produce it: a replica keeps the header at its own commit point through
        // compaction (the metadata checkpoint drain stops one op short, a
        // partition answers from its evicted ring).
        let mut quorum = dvc_quorum_array_empty();
        let blank_at_commit = DvcSuffix::new(vec![dvc_blank(5)], 0, 0);
        for replica in 0..3 {
            dvc_record(&mut quorum, dvc(replica, 1, 5, 5, blank_at_commit.clone()));
        }

        assert_eq!(
            merge_dvc_quorum(&quorum, quorums_r3()),
            MergeOutcome::Deadlocked { undecided_op: 5 },
            "a blank commit point is neither adoptable nor discardable"
        );
    }

    #[test]
    fn given_blank_commit_point_from_one_sender_should_adopt_the_peer_header() {
        // The same suffix stops being fatal the moment one sender still holds the
        // header: that one is canonical and serves the body, and the deferring
        // sender neither nacks it nor conflicts with it.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 5, 5, DvcSuffix::new(vec![dvc_blank(5)], 0, 0)),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 5, 5, suffix_all_present(suffix_headers(5, 5, 1))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("one surviving copy of the commit point is enough to start the view");
        };
        assert_eq!(log.op_head, 5);
        assert_eq!(log.commit_max, 5);
    }

    #[test]
    fn given_header_without_a_servable_body_when_replicas_outstanding_should_truncate() {
        // Neither sender journaled op 4, so the ack set was at most replica 2:
        // short of a replication quorum, so it never committed.
        let mut quorum = dvc_quorum_array_empty();
        let headers = suffix_headers(2, 4, 1);
        let header_only = DvcSuffix::new(headers, 0, 0b110);
        dvc_record(&mut quorum, dvc(0, 1, 4, 2, header_only.clone()));
        dvc_record(&mut quorum, dvc(1, 1, 4, 2, header_only));

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("two senders provably outside the ack set decide op 4");
        };
        assert_eq!(log.op_head, 3, "op 4 is truncated, not awaited");
        assert_eq!(log.commit_max, 2);
    }

    #[test]
    fn given_all_replicas_reported_and_no_body_should_truncate_rather_than_deadlock() {
        let mut quorum = dvc_quorum_array_empty();
        let headers = suffix_headers(2, 4, 1);
        let header_only = DvcSuffix::new(headers, 0, 0b110);
        dvc_record(&mut quorum, dvc(0, 1, 4, 2, header_only.clone()));
        dvc_record(&mut quorum, dvc(1, 1, 4, 2, header_only.clone()));
        dvc_record(&mut quorum, dvc(2, 1, 4, 2, header_only));

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("no replica can serve op 4 and all three say so");
        };
        assert_eq!(log.op_head, 3);
    }

    #[test]
    fn given_one_servable_copy_against_a_header_only_sender_should_keep_the_op() {
        // Boundary: one servable copy outranks one derived nack.
        let mut quorum = dvc_quorum_array_empty();
        let headers = suffix_headers(2, 4, 1);
        dvc_record(
            &mut quorum,
            dvc(0, 1, 4, 2, DvcSuffix::new(headers.clone(), 0, 0b111)),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 4, 2, DvcSuffix::new(headers, 0, 0b110)),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("op 4 is recoverable from replica 0, so the view must start");
        };
        assert_eq!(
            log.op_head, 4,
            "a servable copy keeps the op against a single derived nack"
        );
    }

    #[test]
    fn given_lower_log_view_sender_when_merging_should_prefer_the_canonical_log() {
        // Replica 1 is at the newer log_view, so its op 4 is canonical and
        // replica 0's stale op 4 counts as an implicit nack against itself.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 4, 2, suffix_all_present(suffix_headers(2, 4, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 2, 4, 2, suffix_all_present(suffix_headers(2, 4, 2))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("the canonical log must win");
        };
        assert_eq!(log.op_head, 4);
        assert!(
            log.headers.iter().all(|header| header.view == 2),
            "installed headers must come from the canonical log_view"
        );
    }

    #[test]
    fn given_an_abstaining_canonical_sender_when_lower_senders_hold_the_op_should_not_count_them_as_nacks()
     {
        // Seven replicas: replication 4, nack 4. Replica 1 alone is at the newest
        // log_view and reports op 5 blank without a nack: it holds the op but cannot
        // vouch for it, as while it awaits a state transfer. Replicas 3 to 5 hold
        // op 5 with a body and replica 6 only its header. Reading the three copies
        // as corpses of a truncated op makes four nacks against an op that four
        // replicas, replica 1 among them, may have acked.
        let quorums = MergeQuorums {
            view_change: 4,
            nack_prepare: 4,
            replica_count: 7,
            prepare_queue_ceiling: 32,
            absence_nacks: true,
            empty_votes_max: 7,
            unservable_discards: false,
        };
        let mut quorum = dvc_quorum_array_empty();
        let mut abstaining = suffix_headers(4, 5, 7);
        abstaining[0] = dvc_blank(5);
        dvc_record(
            &mut quorum,
            dvc(1, 8, 5, 4, DvcSuffix::new(abstaining, 0, 0b10)),
        );
        for replica in 3..=5 {
            dvc_record(
                &mut quorum,
                dvc(
                    replica,
                    7,
                    5,
                    4,
                    suffix_all_present(suffix_headers(4, 5, 7)),
                ),
            );
        }
        dvc_record(
            &mut quorum,
            dvc(6, 7, 5, 4, DvcSuffix::new(suffix_headers(4, 5, 7), 0, 0b10)),
        );

        let outcome = merge_dvc_quorum(&quorum, quorums);
        assert!(
            matches!(outcome, MergeOutcome::AwaitingRepair { undecided_op: 5 }),
            "op 5 waits for a replica that can describe it, got {outcome:?}"
        );
    }

    #[test]
    fn given_an_empty_canonical_suffix_when_lower_senders_hold_the_op_should_not_count_them_as_nacks()
     {
        // Replica 0 alone is at the newest log_view. Its log reaches op 1, but
        // its suffix leaves op 1 out, as a vote sent before the shard rebuilt
        // the suffix does. Replicas 1 and 2 hold op 1 with a body, so their
        // copies are not what remains of an op the view dropped.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(&mut quorum, dvc(0, 2, 1, 0, DvcSuffix::empty()));
        for replica in [1, 2] {
            dvc_record(
                &mut quorum,
                dvc(
                    replica,
                    1,
                    1,
                    0,
                    suffix_all_present(suffix_headers(1, 1, 1)),
                ),
            );
        }

        // Every replica reported, so the merge refuses the view instead of
        // dropping op 1. A later vote with a full suffix decides it.
        assert_eq!(
            merge_dvc_quorum(&quorum, quorums_r3()),
            MergeOutcome::Deadlocked { undecided_op: 1 },
            "two copies of op 1 must not read as nacks"
        );
    }

    #[test]
    fn given_committed_header_on_a_stale_sender_should_be_installed_anyway() {
        // Replica 0 is behind on log_view but reports op 2 committed. The canonical
        // window starts at 3, so op 2 is otherwise unreachable across the gap. Its
        // header is genuine (a `view` stamp is when the entry was appended, not the
        // sender's `log_view`), so op 3 names it as parent.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 2, 2, suffix_all_present(suffix_headers(2, 2, 2))),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 2, 4, 3, suffix_all_present(suffix_headers(3, 4, 2))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("the view must start");
        };
        assert!(
            log.committed_elsewhere.iter().any(|header| header.op == 2),
            "a committed header from a stale sender must still be installed"
        );
    }

    #[test]
    fn given_a_committed_claim_the_canonical_log_does_not_chain_to_should_be_dropped() {
        // A replica can honestly report `commit >= 2` while holding a header at 2
        // that never committed. Installing it pins the repair gate: the genuine
        // repaired prepare then mismatches, and the view change stalls at op 2.
        let mut quorum = dvc_quorum_array_empty();
        let mut impostor = prepare(2, 2);
        impostor.checksum ^= 0xFF;
        dvc_record(
            &mut quorum,
            dvc(0, 1, 2, 2, suffix_all_present(vec![impostor])),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 2, 4, 3, suffix_all_present(suffix_headers(3, 4, 2))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("the view must start");
        };
        assert!(
            log.committed_elsewhere.is_empty(),
            "a claim the canonical log does not chain to must not pin the repair gate"
        );
    }

    #[test]
    fn given_a_corrupted_canonical_header_should_not_let_honest_senders_nack_it() {
        // Transit corruption of one canonical sender's suffix entry must not turn
        // every other sender's CORRECT header at that op into an implicit nack
        // against the garbage, reaching a nack quorum through the one path that does
        // not verify. Senders at the canonical log_view cannot legitimately disagree,
        // since a primary prepares one thing per op, so it is evidence, not a vote.
        let mut quorum = dvc_quorum_array_empty();

        let mut corrupted = suffix_headers(2, 4, 1);
        corrupted[0].checksum ^= 0xFFFF;
        dvc_record(&mut quorum, dvc(0, 1, 4, 2, suffix_all_present(corrupted)));
        // Two honest senders at the same log_view holding the real op 4.
        dvc_record(
            &mut quorum,
            dvc(1, 1, 4, 2, suffix_all_present(suffix_headers(2, 4, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(2, 1, 4, 2, suffix_all_present(suffix_headers(2, 4, 1))),
        );

        let outcome = merge_dvc_quorum(&quorum, quorums_r3());
        if let MergeOutcome::Ready(log) = &outcome {
            assert_eq!(
                log.op_head, 4,
                "op 4 is held by two honest senders and must not be discarded"
            );
        }
        assert!(
            !matches!(&outcome, MergeOutcome::Ready(log) if log.op_head < 4),
            "a corrupted canonical header must never authorise truncating op 4, got {outcome:?}"
        );
    }

    #[test]
    fn given_a_mixed_version_quorum_when_one_upgraded_sender_nacks_should_not_truncate() {
        // A silent sender must never count as agreement with someone else's nack.
        // Only replica 1 proves it never held op 4; replica 0 sends no suffix and so
        // says nothing. One real nack is short of the quorum of two, so op 4 has to
        // survive -- reading the empty suffix as a second nack discards it.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(&mut quorum, dvc(0, 1, 4, 2, DvcSuffix::empty()));
        let mut holed = suffix_headers(2, 4, 1);
        holed[0] = dvc_blank(4);
        dvc_record(
            &mut quorum,
            dvc(1, 1, 4, 2, DvcSuffix::new(holed, 0b001, 0b110)),
        );
        dvc_record(
            &mut quorum,
            dvc(2, 1, 4, 2, suffix_all_present(suffix_headers(2, 4, 1))),
        );

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("op 4 is recoverable from replica 2, so the view must start");
        };
        assert_eq!(
            log.op_head, 4,
            "an empty suffix must not stand in for the second nack"
        );
    }

    #[test]
    fn given_a_clamped_suffix_floor_when_merging_should_not_raise_commit_max() {
        // `build_dvc_suffix` clamps a window wider than `DVC_HEADERS_MAX` from below,
        // so its floor stops being the sender's commit point with nothing on the wire
        // saying so. Reading that floor as a commit point marks every op between the
        // real commit and the clamp committed: applied and replied to without a
        // replication quorum, and unreachable by later truncation via `Deadlocked`.
        let mut quorum = dvc_quorum_array_empty();
        // Sender at op 400, commit 200, whose window clamped to 273..=400.
        let clamped = suffix_headers(273, 400, 1);
        assert_eq!(clamped.len(), DVC_HEADERS_MAX);
        dvc_record(
            &mut quorum,
            dvc(0, 1, 400, 200, suffix_all_present(clamped.clone())),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 400, 200, suffix_all_present(clamped)),
        );

        // A ceiling wide enough not to bind, so this asserts the floor rule alone. In
        // production the ceiling is `PREPARE_QUEUE_CEILING`, which already puts
        // `commit_max` at or above any clamped floor.
        assert_eq!(
            merge_commit_max(&quorum, 1000),
            200,
            "a clamped window floor is a scan bound, not a proven commit point"
        );
    }

    #[test]
    fn given_a_sender_at_commit_zero_when_merging_should_not_commit_op_one() {
        // The other floor-raising path: ops are 1-based, so a sender with nothing
        // committed still floors its window at op 1. Every sender says commit 0, so
        // treating op 1 as committed would ack a client for an unheld op.
        let mut quorum = dvc_quorum_array_empty();
        let floored = suffix_headers(1, 1, 1);
        dvc_record(
            &mut quorum,
            dvc(0, 1, 1, 0, suffix_all_present(floored.clone())),
        );
        dvc_record(&mut quorum, dvc(1, 1, 1, 0, suffix_all_present(floored)));

        assert_eq!(
            merge_commit_max(&quorum, 32),
            0,
            "nothing is committed, so the merge must prove nothing committed"
        );
    }

    #[test]
    fn given_disagreeing_committed_elsewhere_headers_should_refuse_the_view() {
        // These headers install unconditionally, with no nack quorum behind them, so
        // first-wins is the defect `canonical_header_at` refuses for the canonical
        // range: only one of two committed claims can be true.
        let mut quorum = dvc_quorum_array_empty();
        // Canonical sender at the higher log_view. Its window starts at the proven
        // commit point, so ops below it come only from a stale sender.
        dvc_record(
            &mut quorum,
            dvc(0, 2, 6, 5, suffix_all_present(suffix_headers(5, 6, 2))),
        );
        // Two senders behind on log_view but level on op, so no nack and no conflict
        // inside the canonical range. They disagree only at op 3, which both report
        // committed; `prepare` derives the checksum from `(op, view)`.
        dvc_record(
            &mut quorum,
            dvc(1, 1, 6, 5, suffix_all_present(suffix_headers(3, 6, 2))),
        );
        let mut divergent = suffix_headers(3, 6, 2);
        *divergent.last_mut().expect("suffix is non-empty") = prepare(3, 5);
        dvc_record(&mut quorum, dvc(2, 1, 6, 5, suffix_all_present(divergent)));

        assert!(
            matches!(
                merge_dvc_quorum(&quorum, quorums_r3()),
                MergeOutcome::Deadlocked { .. }
            ),
            "two committed claims at one op must refuse the view, not pick one"
        );
    }

    #[test]
    fn given_head_header_claiming_a_higher_commit_should_raise_commit_max() {
        // The head prepare's `commit` was stamped by the primary that prepared it, so
        // it proves a commit point even when every sender's own tracking lags.
        // Without it the merge rescans committed ops and could accept nacks for them.
        let mut quorum = dvc_quorum_array_empty();
        let mut headers = suffix_headers(2, 4, 1);
        headers[0].commit = 3;
        dvc_record(
            &mut quorum,
            dvc(0, 1, 4, 2, suffix_all_present(headers.clone())),
        );
        dvc_record(&mut quorum, dvc(1, 1, 4, 2, suffix_all_present(headers)));

        assert_eq!(
            merge_commit_max(&quorum, 32),
            3,
            "the head header's commit field is a commit_max lower bound"
        );
    }

    #[test]
    fn given_untrusted_absence_when_merging_should_keep_ops_only_one_sender_holds() {
        // Replica 0 never restarted and holds op 10. Replicas 1 and 2 restarted
        // from logs ending at 9 and 5, having acknowledged op 10 before it reached
        // their disks. Their short heads are not proof they never prepared it.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 10, 8, suffix_all_present(suffix_headers(8, 10, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 9, 7, suffix_all_present(suffix_headers(7, 9, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(2, 1, 5, 4, suffix_all_present(suffix_headers(4, 5, 1))),
        );

        let MergeOutcome::Ready(trusting) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("a quorum with absence nacks decides");
        };
        assert_eq!(trusting.op_head, 9, "two absent heads nack op 10");

        let quorums = MergeQuorums {
            absence_nacks: false,
            ..quorums_r3()
        };
        let MergeOutcome::Ready(untrusting) = merge_dvc_quorum(&quorum, quorums) else {
            panic!("op 10 has a servable copy, so the view can start");
        };
        assert_eq!(
            untrusting.op_head, 10,
            "an op some sender can serve survives senders that merely lack it"
        );
    }

    fn untrusted(dvc: StoredDvc) -> StoredDvc {
        StoredDvc {
            untrusted_log: true,
            ..dvc
        }
    }

    /// What a recovering replica barred from electing sends.
    fn empty_vote(replica: u8) -> StoredDvc {
        StoredDvc {
            log_scanned: false,
            ..untrusted(dvc(replica, 0, 0, 0, DvcSuffix::empty()))
        }
    }

    /// Every replica reported, so the merge takes every log, but an empty vote
    /// holds none of the ops its sender acknowledged. Two of three are empty, a
    /// replication quorum, and could be all that acknowledged op 10.
    #[test]
    fn given_every_replica_reporting_when_empty_votes_reach_a_replication_quorum_should_not_start()
    {
        let persisted = MergeQuorums {
            empty_votes_max: 1,
            ..quorums_r3()
        };
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1))),
        );
        dvc_record(&mut quorum, empty_vote(1));
        dvc_record(&mut quorum, empty_vote(2));
        assert_eq!(
            merge_view_change(&quorum, persisted),
            MergeOutcome::AwaitingQuorum
        );
        assert!(
            matches!(
                merge_view_change(&quorum, quorums_r3()),
                MergeOutcome::Ready(_)
            ),
            "a durability that loses acknowledged ops on any restart takes every vote"
        );
    }

    /// A persisted group that never took a write restarts on every member, and
    /// each member votes from its own empty journal. Those votes have the shape
    /// of empty votes but vouch for real journals, so the cap does not apply.
    #[test]
    fn given_every_replica_scanned_an_empty_journal_when_merging_under_the_empty_vote_cap_should_start_an_empty_view()
     {
        let persisted = MergeQuorums {
            empty_votes_max: 1,
            ..quorums_r3()
        };
        let quorum = quorum_of([
            untrusted(dvc(0, 0, 0, 0, DvcSuffix::empty())),
            untrusted(dvc(1, 0, 0, 0, DvcSuffix::empty())),
            untrusted(dvc(2, 0, 0, 0, DvcSuffix::empty())),
        ]);

        assert_eq!(
            merge_view_change(&quorum, persisted),
            MergeOutcome::Ready(MergedLog {
                op_head: 0,
                commit_max: 0,
                headers: Vec::new(),
                committed_elsewhere: Vec::new(),
            })
        );
    }

    /// Placeholders still count against the cap, whatever the scanned votes
    /// beside them say. Two of three hold no log, a replication quorum that may
    /// be all that acknowledged an op.
    #[test]
    fn given_placeholders_above_the_empty_vote_cap_when_a_scanned_journal_is_empty_should_wait() {
        let persisted = MergeQuorums {
            empty_votes_max: 1,
            ..quorums_r3()
        };
        let quorum = quorum_of([
            untrusted(dvc(0, 0, 0, 0, DvcSuffix::empty())),
            empty_vote(1),
            empty_vote(2),
        ]);

        assert_eq!(
            merge_view_change(&quorum, persisted),
            MergeOutcome::AwaitingQuorum
        );
    }

    /// Replicas 0 and 1 acknowledged op 1, then replica 1 lost its storage and
    /// sends a placeholder. Replica 2 never received the op and scans an empty
    /// journal. The placeholder must not hide the op that replica 0 still holds.
    #[test]
    fn given_a_placeholder_and_a_scanned_empty_journal_when_one_sender_holds_an_acknowledged_op_should_keep_it()
     {
        let persisted = MergeQuorums {
            empty_votes_max: 1,
            ..quorums_r3()
        };
        let quorum = quorum_of([
            untrusted(dvc(0, 0, 1, 0, suffix_all_present(suffix_headers(1, 1, 0)))),
            empty_vote(1),
            untrusted(dvc(2, 0, 0, 0, DvcSuffix::empty())),
        ]);

        assert_eq!(
            merge_view_change(&quorum, persisted),
            MergeOutcome::Ready(MergedLog {
                op_head: 1,
                commit_max: 0,
                headers: vec![prepare(1, 0)],
                committed_elsewhere: Vec::new(),
            })
        );
    }

    /// A two-member group commits on both members, so the member that kept its
    /// storage holds every committed op, and its log alone decides the view.
    #[test]
    fn given_a_two_member_group_when_one_member_lost_its_storage_should_start_on_the_survivor_log()
    {
        let quorums = MergeQuorums {
            view_change: 2,
            nack_prepare: 2,
            replica_count: 2,
            prepare_queue_ceiling: 32,
            absence_nacks: true,
            empty_votes_max: 1,
            unservable_discards: false,
        };
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1))),
        );
        dvc_record(&mut quorum, empty_vote(1));
        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums) else {
            panic!("one empty vote leaves every committed op in the survivor's log");
        };
        assert_eq!(merged.op_head, 9);
    }

    #[test]
    fn given_quorum_of_trusted_senders_when_an_untrusted_one_has_a_higher_log_view_should_merge_the_trusted_log()
     {
        // Replica 2 led view 2 and restarted having lost its tail. Its log at
        // log_view 2 ends at 6 with a header no trusted sender holds, and would be
        // canonical by log_view. Replicas 0 and 1 trust their view-1 logs to op 9.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1))),
        );
        dvc_record(
            &mut quorum,
            untrusted(dvc(2, 2, 6, 4, suffix_all_present(suffix_headers(4, 6, 2)))),
        );
        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::AwaitingQuorum,
            "one trusted sender is short of the view-change quorum"
        );

        dvc_record(
            &mut quorum,
            dvc(1, 1, 8, 4, suffix_all_present(suffix_headers(4, 8, 1))),
        );
        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("two trusted senders are a quorum");
        };
        assert_eq!(merged.op_head, 9);
        assert!(
            merged.headers.iter().all(|header| header.view == 1),
            "the untrusted sender's higher log_view made its headers canonical"
        );
    }

    #[test]
    fn given_quorum_of_trusted_senders_when_merging_should_take_absence_nacks_only_from_them() {
        // Replica 2 is untrusted and stops at 5: its short head must not nack
        // op 9 alongside replica 1's honest one.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 8, 4, suffix_all_present(suffix_headers(4, 8, 1))),
        );
        dvc_record(
            &mut quorum,
            untrusted(dvc(2, 1, 5, 4, suffix_all_present(suffix_headers(4, 5, 1)))),
        );

        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("two trusted senders are a quorum");
        };
        assert_eq!(merged.op_head, 9);
    }

    #[test]
    fn given_fewer_trusted_senders_than_a_quorum_should_wait_for_every_replica() {
        // The trusted lagging replica 1 and the untrusted replica 2 are a quorum by
        // count, and replica 0, the only holder of ops 6..=9, has not reported.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(1, 1, 5, 4, suffix_all_present(suffix_headers(4, 5, 1))),
        );
        dvc_record(
            &mut quorum,
            untrusted(dvc(2, 2, 7, 4, suffix_all_present(suffix_headers(4, 7, 2)))),
        );
        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::AwaitingQuorum
        );

        dvc_record(
            &mut quorum,
            dvc(0, 2, 9, 4, suffix_all_present(suffix_headers(4, 9, 2))),
        );
        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("every replica reported");
        };
        assert_eq!(
            merged.op_head, 9,
            "the view dropped ops only replica 0 holds"
        );
    }

    #[test]
    fn given_every_replica_with_mixed_flags_when_trusted_merge_is_undecided_should_merge_all() {
        // Both trusted senders reach op 9 but sent no suffix, so they abstain on
        // every uncommitted op. Only the untrusted sender holds the headers and
        // bodies, and once nobody is left to report the all-replica rule decides.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(&mut quorum, dvc(0, 1, 9, 4, DvcSuffix::empty()));
        dvc_record(&mut quorum, dvc(1, 1, 9, 4, DvcSuffix::empty()));
        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::AwaitingRepair { undecided_op: 4 }
        );

        dvc_record(
            &mut quorum,
            untrusted(dvc(2, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1)))),
        );
        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("the untrusted sender serves op 9");
        };
        assert_eq!(merged.op_head, 9);
    }

    #[test]
    fn given_every_sender_trusted_when_the_merge_deadlocks_should_stay_deadlocked() {
        // Two absent heads nack op 6, which replica 0 proves committed: a lie or
        // a wrong bitset. Retrying without absence nacks would adopt the op and
        // hide the contradiction, and no untrusted sender justifies that retry.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            dvc(0, 1, 6, 6, suffix_all_present(suffix_headers(6, 6, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(1, 1, 4, 4, suffix_all_present(suffix_headers(4, 4, 1))),
        );
        dvc_record(
            &mut quorum,
            dvc(2, 1, 4, 4, suffix_all_present(suffix_headers(4, 4, 1))),
        );
        let without_absence_nacks = MergeQuorums {
            view_change: 3,
            absence_nacks: false,
            ..quorums_r3()
        };
        assert!(
            matches!(
                merge_dvc_quorum(&quorum, without_absence_nacks),
                MergeOutcome::Ready(_)
            ),
            "the all-replica rule must decide differently for this case to pin anything"
        );

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Deadlocked { undecided_op: 6 }
        );
    }

    #[test]
    fn given_a_seated_empty_vote_when_the_same_replica_sends_its_log_should_replace_it() {
        let mut quorum = dvc_quorum_array_empty();
        assert!(dvc_record(&mut quorum, empty_vote(2)));
        assert!(!dvc_record(&mut quorum, empty_vote(2)));

        let real = untrusted(dvc(2, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1))));
        assert!(
            dvc_record(&mut quorum, real),
            "the replica's log was hidden behind its empty vote"
        );
        let seated = quorum[2].as_ref().expect("replica 2 reported");
        assert_eq!(seated.op, 9);

        assert!(!dvc_record(&mut quorum, empty_vote(2)));
        assert!(!dvc_record(
            &mut quorum,
            dvc(2, 1, 5, 4, suffix_all_present(suffix_headers(4, 5, 1)))
        ));
        let seated = quorum[2].as_ref().expect("replica 2 reported");
        assert_eq!(seated.op, 9, "a seated log was replaced");
        assert_eq!(dvc_count(&quorum), 1);
    }

    #[test]
    fn given_an_empty_vote_when_every_replica_reports_should_count_it_and_keep_every_op() {
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            untrusted(dvc(0, 1, 9, 4, suffix_all_present(suffix_headers(4, 9, 1)))),
        );
        dvc_record(
            &mut quorum,
            untrusted(dvc(1, 1, 5, 4, suffix_all_present(suffix_headers(4, 5, 1)))),
        );
        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::AwaitingQuorum
        );

        dvc_record(&mut quorum, empty_vote(2));
        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("every replica reported");
        };
        assert_eq!(merged.op_head, 9, "the empty vote nacked an op");
        assert_eq!(merged.commit_max, 4);
    }

    #[test]
    fn given_only_empty_votes_and_untrusted_logs_should_never_adopt_the_empty_log() {
        // Every sender at log_view 0 makes the empty vote a canonical sender by
        // log_view; holding nothing, it must still contribute nothing.
        let mut quorum = dvc_quorum_array_empty();
        dvc_record(
            &mut quorum,
            untrusted(dvc(0, 0, 3, 0, suffix_all_present(suffix_headers(1, 3, 0)))),
        );
        dvc_record(&mut quorum, empty_vote(1));
        dvc_record(&mut quorum, empty_vote(2));

        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("every replica reported");
        };
        assert_eq!(merged.op_head, 3);
    }

    /// Five replicas: replication 3, view-change 3, nack 3.
    fn quorums_r5() -> MergeQuorums {
        MergeQuorums {
            view_change: 3,
            nack_prepare: 3,
            replica_count: 5,
            prepare_queue_ceiling: 32,
            absence_nacks: true,
            empty_votes_max: 5,
            unservable_discards: false,
        }
    }

    /// Keeps a rejected discard rule out of the merge: "a sender whose `log_view`
    /// is below the header's `view` never acknowledged the op". A resend stamps
    /// the frame with the view of its sender, so a stored header carries the view
    /// of the transmission that delivered it, not the view that created the
    /// prepare. The rule would discard the committed op below.
    #[test]
    fn given_an_inherited_prepare_restamped_by_a_later_view_when_its_first_ackers_lost_it_should_keep_the_op()
     {
        // Replica 0 prepared op 3 in view 0, replicas 1 and 2 acknowledged it, and
        // it committed. View 3 inherited the op and resent it, and replica 4 keeps
        // that copy. Replicas 0, 1 and 2 never entered view 3 and restarted
        // without the op.
        let committed = suffix_headers(2, 2, 0);
        let restamped = PrepareHeader {
            view: 3,
            ..prepare(3, 0)
        };
        let mut quorum = dvc_quorum_array_empty();
        for replica in 0..3 {
            dvc_record(
                &mut quorum,
                untrusted(dvc(replica, 0, 2, 2, suffix_all_present(committed.clone()))),
            );
        }
        dvc_record(
            &mut quorum,
            untrusted(dvc(3, 3, 2, 2, suffix_all_present(committed.clone()))),
        );
        dvc_record(
            &mut quorum,
            dvc(
                4,
                3,
                3,
                2,
                suffix_all_present(vec![restamped, committed[0]]),
            ),
        );

        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r5()) else {
            panic!("replica 4 serves op 3, so the view can start");
        };
        assert_eq!(
            merged.op_head, 3,
            "a committed op that replica 4 still holds was discarded"
        );
    }

    fn quorum_of(votes: impl IntoIterator<Item = StoredDvc>) -> DvcQuorumArray {
        let mut quorum = dvc_quorum_array_empty();
        for vote in votes {
            dvc_record(&mut quorum, vote);
        }
        quorum
    }

    /// Op 3 as view 2 prepared it, on top of op 2 of view 0.
    fn op_three_of_view_two() -> PrepareHeader {
        PrepareHeader {
            parent: prepare(2, 0).checksum,
            ..prepare(3, 2)
        }
    }

    /// The primary of view 2 prepared op 3, restarted and lost it. Replica 1
    /// holds the header alone, from the `StartView` of that view. Replica 0
    /// never entered view 2. Both restarted logs are untrusted and stop at op 2,
    /// so no sender can serve op 3.
    fn votes_without_a_body_for_op_three() -> [StoredDvc; 3] {
        let committed = suffix_headers(1, 2, 0);
        [
            untrusted(dvc(0, 0, 2, 1, suffix_all_present(committed.clone()))),
            dvc(
                1,
                2,
                3,
                2,
                DvcSuffix::new(vec![op_three_of_view_two(), committed[0]], 0, 0b10),
            ),
            untrusted(dvc(2, 2, 2, 1, suffix_all_present(committed))),
        ]
    }

    #[test]
    fn given_too_few_trusted_senders_when_every_replica_reports_it_cannot_serve_an_op_should_discard_the_op()
     {
        let quorum = quorum_of(votes_without_a_body_for_op_three());

        match merge_view_change(&quorum, quorums_r3()) {
            MergeOutcome::Ready(merged) => {
                assert_eq!(merged.op_head, 2, "op 3 has no body on any replica");
                assert_eq!(merged.commit_max, 2);
                assert_eq!(merged.headers, vec![prepare(2, 0)]);
            }
            outcome @ (MergeOutcome::AwaitingQuorum
            | MergeOutcome::AwaitingRepair { .. }
            | MergeOutcome::Deadlocked { .. }) => {
                panic!("no later message can supply op 3, got {outcome:?}")
            }
        }
    }

    #[test]
    fn given_too_few_trusted_senders_when_the_only_sender_above_an_op_nacks_it_should_discard_it_and_the_ops_above()
     {
        // Replica 1 holds op 4 and proves it never prepared op 3. Op 4 cannot
        // stay without the op it chains to.
        let committed = suffix_headers(1, 2, 0);
        let gapped = DvcSuffix::new(
            vec![prepare(4, 2), dvc_blank(3), committed[0]],
            0b010,
            0b101,
        );
        let quorum = quorum_of([
            untrusted(dvc(0, 0, 2, 1, suffix_all_present(committed.clone()))),
            dvc(1, 2, 4, 2, gapped),
            untrusted(dvc(2, 2, 2, 1, suffix_all_present(committed))),
        ]);

        match merge_view_change(&quorum, quorums_r3()) {
            MergeOutcome::Ready(merged) => assert_eq!(merged.op_head, 2),
            outcome @ (MergeOutcome::AwaitingQuorum
            | MergeOutcome::AwaitingRepair { .. }
            | MergeOutcome::Deadlocked { .. }) => {
                panic!("no later message can supply op 3, got {outcome:?}")
            }
        }
    }

    #[test]
    fn given_too_few_trusted_senders_when_one_replica_votes_without_a_log_should_discard_the_op_no_sender_can_serve()
     {
        // Replica 0 came back without a certified log and waits for a state
        // transfer. Its empty vote reports nothing, and it will report nothing
        // more until a view starts.
        let [_, second, third] = votes_without_a_body_for_op_three();
        let quorum = quorum_of([empty_vote(0), second, third]);

        match merge_view_change(&quorum, quorums_r3()) {
            MergeOutcome::Ready(merged) => assert_eq!(merged.op_head, 2),
            outcome @ (MergeOutcome::AwaitingQuorum
            | MergeOutcome::AwaitingRepair { .. }
            | MergeOutcome::Deadlocked { .. }) => {
                panic!("no later message can supply op 3, got {outcome:?}")
            }
        }
    }

    #[test]
    fn given_op_one_that_no_sender_can_serve_when_nothing_is_committed_should_start_on_an_empty_log()
     {
        // Replica 1 holds the header of op 1 alone. Both restarted logs are empty.
        let quorum = quorum_of([
            untrusted(dvc(0, 1, 0, 0, DvcSuffix::empty())),
            dvc(1, 1, 1, 0, DvcSuffix::new(vec![prepare(1, 1)], 0, 0)),
            untrusted(dvc(2, 1, 0, 0, DvcSuffix::empty())),
        ]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Ready(MergedLog {
                op_head: 0,
                commit_max: 0,
                headers: Vec::new(),
                committed_elsewhere: Vec::new(),
            }),
            "no later message can supply op 1"
        );
    }

    #[test]
    fn given_an_op_no_sender_can_serve_when_a_replica_has_not_reported_should_wait_for_it() {
        // Replica 2 has not reported, and it may hold the body of op 3.
        let [first, second, _] = votes_without_a_body_for_op_three();
        let quorum = quorum_of([first, second]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::AwaitingQuorum
        );
        let discarding = MergeQuorums {
            absence_nacks: false,
            unservable_discards: true,
            ..quorums_r3()
        };
        assert_eq!(
            merge_dvc_quorum(&quorum, discarding),
            MergeOutcome::AwaitingRepair { undecided_op: 3 }
        );
    }

    #[test]
    fn given_an_op_one_untrusted_sender_can_serve_when_every_replica_reported_should_keep_the_op() {
        let [first, second, _] = votes_without_a_body_for_op_three();
        let mut held = suffix_headers(1, 2, 0);
        held.insert(0, op_three_of_view_two());
        let quorum = quorum_of([
            first,
            second,
            untrusted(dvc(2, 2, 3, 1, suffix_all_present(held))),
        ]);

        let MergeOutcome::Ready(merged) = merge_view_change(&quorum, quorums_r3()) else {
            panic!("replica 2 serves op 3, so the view can start");
        };
        assert_eq!(
            merged.op_head, 3,
            "an op one sender can serve was discarded"
        );
    }

    #[test]
    fn given_two_shorter_untrusted_logs_when_merging_should_preserve_the_highest_reported_commit() {
        const COMMIT: u64 = 71_538;
        let shorter = |replica, op| {
            untrusted(dvc(
                replica,
                1,
                op,
                op,
                suffix_all_present(vec![prepare(op, 1)]),
            ))
        };
        let merge = |suffix| {
            let quorum = quorum_of([
                shorter(0, 60_563),
                shorter(1, 71_162),
                dvc(2, 1, COMMIT, COMMIT, suffix),
            ]);
            merge_view_change(&quorum, quorums_r3())
        };

        assert_eq!(
            merge(DvcSuffix::new(vec![dvc_blank(COMMIT)], 0, 0)),
            MergeOutcome::Deadlocked {
                undecided_op: COMMIT
            }
        );
        let entry = prepare(COMMIT, 1);
        let MergeOutcome::Ready(merged) = merge(suffix_all_present(vec![entry])) else {
            panic!("the trusted replica offers the committed entry");
        };
        assert_eq!(merged.commit_max, COMMIT);
        assert_eq!(merged.op_head, COMMIT);
        assert_eq!(merged.headers, [entry]);
    }

    #[test]
    fn given_an_op_no_sender_can_serve_when_it_is_at_the_commit_point_should_stay_deadlocked() {
        // Replica 1 knows op 3 committed and holds only its header.
        let [first, _, third] = votes_without_a_body_for_op_three();
        let header_only = DvcSuffix::new(vec![op_three_of_view_two()], 0, 0);
        let quorum = quorum_of([first, dvc(1, 2, 3, 3, header_only), third]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Deadlocked { undecided_op: 3 }
        );
    }

    #[test]
    fn given_an_op_no_sender_offers_when_a_sender_at_or_above_it_abstains_should_stay_deadlocked() {
        // Replica 2 reaches op 3 and says nothing about it: once with no suffix,
        // once with a blank that carries no nack. It may hold the body.
        let committed = suffix_headers(1, 2, 0);
        let blank = DvcSuffix::new(vec![dvc_blank(3), committed[0], committed[1]], 0, 0b110);
        for silent in [DvcSuffix::empty(), blank] {
            let [first, second, _] = votes_without_a_body_for_op_three();
            let quorum = quorum_of([first, second, untrusted(dvc(2, 2, 3, 1, silent))]);

            assert_eq!(
                merge_view_change(&quorum, quorums_r3()),
                MergeOutcome::Deadlocked { undecided_op: 3 }
            );
        }
    }

    #[test]
    fn given_a_trusted_quorum_when_its_merge_is_undecided_should_not_discard_an_op_no_sender_can_serve()
     {
        // Replicas 0 and 1 are a trusted quorum whose logs stop at op 2. Neither
        // sent a suffix, so their merge cannot anchor on op 2. The untrusted
        // replica 2 describes op 2 and holds op 3 as a header only.
        let quorum = quorum_of([
            dvc(0, 1, 2, 2, DvcSuffix::empty()),
            dvc(1, 1, 2, 2, DvcSuffix::empty()),
            untrusted(dvc(
                2,
                2,
                3,
                2,
                DvcSuffix::new(vec![op_three_of_view_two(), prepare(2, 0)], 0, 0b10),
            )),
        ]);
        let discarding = MergeQuorums {
            view_change: 3,
            absence_nacks: false,
            unservable_discards: true,
            ..quorums_r3()
        };
        assert!(
            matches!(
                merge_dvc_quorum(&quorum, discarding),
                MergeOutcome::Ready(MergedLog { op_head: 2, .. })
            ),
            "the discard must decide differently for this case to pin anything"
        );

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Deadlocked { undecided_op: 3 }
        );
    }

    /// Replica 1 led view 1 and journaled its own op 5 alone, and replica 2 did
    /// the same in view 2. View 3 started on replica 0's log, which ended at
    /// op 4, and committed a new op 5 with replica 1's acknowledgement. Replica
    /// 1's disk then returned to its view 1 image, and every voter restarted
    /// fenced.
    #[test]
    fn given_fenced_voters_on_older_images_when_two_hold_older_view_prepares_should_keep_the_op_the_newest_view_committed()
     {
        let quorum = quorum_of([
            fenced_vote(0, 3, op_five_of_view(3), 0b11),
            fenced_vote(1, 1, op_five_of_view(1), 0b11),
            fenced_vote(2, 2, op_five_of_view(2), 0b11),
        ]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Ready(MergedLog {
                op_head: 5,
                commit_max: 4,
                headers: vec![op_five_of_view(3), prepare(4, 0)],
                committed_elsewhere: Vec::new(),
            })
        );
    }

    /// Replica 1 led view 1 and journaled its own op 5 alone. View 3 prepared
    /// another op 5, replica 1 acknowledged it and replica 2 kept only its
    /// header. Replica 0, the primary of view 3, committed it and crashed, and
    /// replica 1's disk returned to its view 1 image. Both restarted fenced.
    #[test]
    fn given_a_rolled_back_acknowledger_and_a_trusted_sender_without_the_body_when_merging_should_keep_the_committed_op()
     {
        let quorum = quorum_of([
            fenced_vote(0, 3, op_five_of_view(3), 0b11),
            fenced_vote(1, 1, op_five_of_view(1), 0b11),
            dvc(
                2,
                3,
                5,
                4,
                DvcSuffix::new(vec![op_five_of_view(3), prepare(4, 0)], 0, 0b10),
            ),
        ]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Ready(MergedLog {
                op_head: 5,
                commit_max: 4,
                headers: vec![op_five_of_view(3), prepare(4, 0)],
                committed_elsewhere: Vec::new(),
            })
        );
    }

    /// Replicas 1 and 2 restarted on logs that may lack prepares they
    /// acknowledged before writing them. One nacks op 5 and the other holds only
    /// its header, and neither proves that its sender never acknowledged it.
    #[test]
    fn given_untrusted_senders_that_nack_an_op_or_lack_its_body_when_another_serves_it_should_keep_the_op()
     {
        let quorum = quorum_of([
            untrusted(dvc(
                0,
                3,
                5,
                4,
                suffix_all_present(vec![op_five_of_view(3), prepare(4, 0)]),
            )),
            untrusted(dvc(
                1,
                3,
                5,
                4,
                DvcSuffix::new(vec![dvc_blank(5), prepare(4, 0)], 0b01, 0b10),
            )),
            untrusted(dvc(
                2,
                3,
                5,
                4,
                DvcSuffix::new(vec![op_five_of_view(3), prepare(4, 0)], 0, 0b10),
            )),
        ]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Ready(MergedLog {
                op_head: 5,
                commit_max: 4,
                headers: vec![op_five_of_view(3), prepare(4, 0)],
                committed_elsewhere: Vec::new(),
            })
        );
    }

    /// The same untrusted positions with no sender able to serve op 5. They are
    /// no nacks, yet every replica took a position on the op, so the view still
    /// starts without it.
    #[test]
    fn given_untrusted_senders_that_nack_an_op_no_sender_can_serve_when_every_replica_reported_should_discard_it()
     {
        let quorum = quorum_of([
            untrusted(dvc(
                0,
                3,
                5,
                4,
                DvcSuffix::new(vec![op_five_of_view(3), prepare(4, 0)], 0, 0b10),
            )),
            untrusted(dvc(
                1,
                3,
                5,
                4,
                DvcSuffix::new(vec![dvc_blank(5), prepare(4, 0)], 0b01, 0b10),
            )),
            untrusted(dvc(2, 3, 4, 4, suffix_all_present(vec![prepare(4, 0)]))),
        ]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r3()),
            MergeOutcome::Ready(MergedLog {
                op_head: 4,
                commit_max: 4,
                headers: vec![prepare(4, 0)],
                committed_elsewhere: Vec::new(),
            })
        );
    }

    /// Op 5 as `view` prepared it, on top of op 4 of view 0.
    fn op_five_of_view(view: u32) -> PrepareHeader {
        PrepareHeader {
            parent: prepare(4, 0).checksum,
            ..prepare(5, view)
        }
    }

    /// The vote of a fenced voter whose log holds op 4 and `head` at op 5, with
    /// `served` marking the slots whose bodies it holds.
    fn fenced_vote(replica: u8, log_view: u32, head: PrepareHeader, served: u128) -> StoredDvc {
        let suffix = DvcSuffix::new(vec![head, prepare(4, 0)], 0, served);
        untrusted(dvc(replica, log_view, 5, 4, suffix))
    }

    #[test]
    fn given_canonical_senders_that_disagree_at_an_op_should_wait_for_the_last_replica_then_refuse()
    {
        // Both senders were normal in log_view 1, where a primary prepares one
        // thing per op, so two op 5 headers prove one wrong with no way to tell
        // which. Both chain to op 4, so only the disagreement itself can stop the
        // merge from installing whichever header it read first.
        let mut forged = prepare(5, 1);
        forged.checksum ^= 1 << 100;
        let mut disagreeing = suffix_headers(3, 5, 1);
        disagreeing[0] = forged;
        let honest = dvc(0, 1, 5, 3, suffix_all_present(suffix_headers(3, 5, 1)));
        let other = dvc(1, 1, 5, 3, suffix_all_present(disagreeing));

        let outcome = merge_dvc_quorum(&quorum_of([honest.clone(), other.clone()]), quorums_r3());
        assert_eq!(outcome, MergeOutcome::AwaitingRepair { undecided_op: 5 });

        let behind = dvc(2, 0, 2, 2, DvcSuffix::empty());
        let outcome = merge_dvc_quorum(&quorum_of([honest, other, behind]), quorums_r3());
        assert_eq!(outcome, MergeOutcome::Deadlocked { undecided_op: 5 });
    }

    #[test]
    fn given_headers_without_bodies_at_their_senders_commit_should_not_read_them_as_nacks() {
        // Compaction drops the body of a committed op and keeps its header. Only
        // above its own commit does a missing body prove a sender never acked.
        let bodiless = || DvcSuffix::new(suffix_headers(5, 5, 1), 0, 0);
        let quorum = quorum_of([
            dvc(0, 1, 5, 5, suffix_all_present(suffix_headers(5, 5, 1))),
            dvc(1, 1, 5, 5, bodiless()),
            dvc(2, 1, 5, 5, bodiless()),
        ]);

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("one servable copy of a committed op must start the view");
        };
        assert_eq!((log.op_head, log.commit_max), (5, 5));
    }

    #[test]
    fn given_lower_log_view_senders_holding_another_prepare_should_nack_the_canonical_op() {
        // Replica 0 alone prepared op 5 in view 2. Replicas 1 and 2 hold the op 5
        // of view 1 and never entered view 2, so they never acked replica 0's op:
        // two nacks, a nack quorum of three replicas.
        let mut newer = suffix_headers(3, 5, 1);
        newer[0] = PrepareHeader {
            parent: newer[1].checksum,
            ..prepare(5, 2)
        };
        let older = || suffix_all_present(suffix_headers(3, 5, 1));
        let quorum = quorum_of([
            dvc(0, 2, 5, 3, suffix_all_present(newer)),
            dvc(1, 1, 5, 3, older()),
            dvc(2, 1, 5, 3, older()),
        ]);

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("a nack quorum decides op 5");
        };
        assert_eq!(log.op_head, 4);
    }

    #[test]
    fn given_a_canonical_nack_when_lower_senders_hold_the_op_should_count_their_copies_as_nacks() {
        // The only sender of log_view 2 proves it never prepared op 5, so view 2
        // truncated it and the copies of view 1 are corpses. Counting only the
        // explicit nack would leave op 5 undecidable once every replica reported.
        let mut nacked = suffix_headers(3, 5, 1);
        nacked[0] = dvc_blank(5);
        let older = || suffix_all_present(suffix_headers(3, 5, 1));
        let quorum = quorum_of([
            dvc(0, 2, 5, 3, DvcSuffix::new(nacked, 0b001, 0b110)),
            dvc(1, 1, 5, 3, older()),
            dvc(2, 1, 5, 3, older()),
        ]);

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("three nacks decide op 5");
        };
        assert_eq!(log.op_head, 4);
    }

    #[test]
    fn given_a_stale_claim_that_contradicts_a_canonical_sender_below_the_commit_point_should_start_the_view()
     {
        // Replica 0 committed op 3 in the canonical log, and op 4 names it as
        // parent. Replica 2 never saw log_view 2 and reports a different op 3
        // committed. Its claim chains to nothing and is dropped. Read as a second
        // claim, replica 0's own entry would make the two refuse the view.
        let mut diverged = prepare(3, 1);
        diverged.checksum ^= 1 << 100;
        let quorum = quorum_of([
            dvc(0, 2, 5, 3, suffix_all_present(suffix_headers(3, 5, 1))),
            dvc(1, 2, 5, 4, suffix_all_present(suffix_headers(4, 5, 1))),
            dvc(2, 1, 3, 3, suffix_all_present(vec![diverged])),
        ]);

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r3()) else {
            panic!("a claim that chains to nothing must not stop the view");
        };
        assert_eq!((log.op_head, log.commit_max), (5, 4));
        assert!(
            log.committed_elsewhere.is_empty(),
            "{:?}",
            log.committed_elsewhere
        );
    }

    #[test]
    fn given_two_stale_senders_claiming_the_same_committed_header_should_install_it_once() {
        // Five replicas, so the two absent heads stay short of a nack quorum.
        let stale = |replica| {
            dvc(
                replica,
                1,
                2,
                2,
                suffix_all_present(suffix_headers(2, 2, 2)),
            )
        };
        let quorum = quorum_of([
            stale(0),
            dvc(1, 2, 4, 3, suffix_all_present(suffix_headers(3, 4, 2))),
            stale(2),
        ]);

        let MergeOutcome::Ready(log) = merge_dvc_quorum(&quorum, quorums_r5()) else {
            panic!("agreeing claims must start the view");
        };
        assert_eq!(log.committed_elsewhere, vec![prepare(2, 2)]);
    }

    #[test]
    fn given_trusted_senders_when_the_caller_turns_absence_nacks_off_should_still_count_them() {
        // Plain VSR over trusted logs: replicas 1 and 2 stop below op 5, so they
        // never prepared it. The rule in force, not the caller, decides this.
        let quorum = quorum_of([
            dvc(0, 1, 5, 3, suffix_all_present(suffix_headers(3, 5, 1))),
            dvc(1, 1, 4, 3, suffix_all_present(suffix_headers(3, 4, 1))),
            dvc(2, 1, 4, 3, suffix_all_present(suffix_headers(3, 4, 1))),
        ]);
        let quorums = MergeQuorums {
            absence_nacks: false,
            ..quorums_r3()
        };

        let MergeOutcome::Ready(log) = merge_view_change(&quorum, quorums) else {
            panic!("a trusted quorum decides op 5");
        };
        assert_eq!(log.op_head, 4);
    }

    #[test]
    fn given_an_undecided_trusted_merge_when_a_replica_is_outstanding_should_wait_for_its_repair() {
        // Five replicas, view-change quorum 3: three trusted senders and one
        // untrusted. The newest log abstains on op 5, so the trusted merge waits
        // for a replica that can describe it. One replica has not reported yet.
        let mut abstaining = suffix_headers(4, 5, 1);
        abstaining[0] = dvc_blank(5);
        let held = || suffix_all_present(suffix_headers(4, 5, 1));
        let quorum = quorum_of([
            dvc(0, 2, 5, 4, DvcSuffix::new(abstaining, 0, 0b10)),
            dvc(1, 1, 5, 4, held()),
            dvc(2, 1, 5, 4, held()),
            untrusted(dvc(3, 1, 5, 4, held())),
        ]);

        assert_eq!(
            merge_view_change(&quorum, quorums_r5()),
            MergeOutcome::AwaitingRepair { undecided_op: 5 }
        );
    }

    #[test]
    fn given_untrusted_senders_when_every_voter_left_reported_should_merge_without_the_retired_ones()
     {
        // Retiring a voter as lost lowers the senders a view waits for below
        // the votes on hand, because a vote seated before a retirement stays in
        // the array. Waiting for more senders than remain stalls forever. Both
        // callers hold a view-change quorum of votes before they merge, so the
        // votes here are a quorum of three replicas.
        const VOTERS_LEFT: usize = 2;
        const VOTES: u8 = 3;
        let agreeing = |replica| {
            untrusted(dvc(
                replica,
                1,
                5,
                5,
                suffix_all_present(suffix_headers(5, 5, 1)),
            ))
        };
        let quorums = MergeQuorums {
            replica_count: VOTERS_LEFT,
            ..quorums_r3()
        };
        let quorum = quorum_of((0..VOTES).map(agreeing));

        let outcome = merge_view_change(&quorum, quorums);
        assert!(
            matches!(outcome, MergeOutcome::Ready(MergedLog { op_head: 5, .. })),
            "{outcome:?}"
        );
    }
}
