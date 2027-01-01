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

use super::{LocalDvcSuffixTag, PipelineEntry, Sequencer, Status, VsrConsensus};
use crate::{
    ConfigurationEpoch, DvcSuffix, HistoryCertificate, HistoryRecovery, Pipeline,
    RecordedConfiguration, VsrState,
};
use message_bus::MessageBus;
use server_common::sharding::METADATA_GROUP;

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// The latest view in which this replica changed its log head: as primary
    /// with a `DoViewChange` quorum, or as backup on a `StartView`.
    #[must_use]
    pub const fn log_view(&self) -> u32 {
        self.log_view.get()
    }

    /// Restore or seed `log_view`: a value read back from disk or chosen at
    /// creation, so the journal already backs it.
    pub fn set_log_view(&self, log_view: u32) {
        self.log_view.set(log_view);
        if self.group != METADATA_GROUP {
            self.log_view_proven.set(log_view);
        }
    }

    /// The latest log identity this replica can reproduce after a crash.
    /// Adopted headers name a log independently of the certificate proving its
    /// bodies. The dispatcher persists both claims before any view-scoped send.
    #[must_use]
    pub fn log_view_claim(&self) -> u32 {
        let proven = if self.group == METADATA_GROUP {
            self.history_certificate
                .get()
                .map_or(0, |certificate| certificate.view)
        } else if self.view_log_unproven.get() {
            self.log_view_proven.get()
        } else {
            self.log_view.get()
        };
        self.adopted_view
            .borrow()
            .as_ref()
            .map_or(proven, |adopted| proven.max(adopted.view))
    }

    /// Metadata keeps the adopted view beside its bound certificate; partitions
    /// store their proven claim and bind their history in the partition journal.
    pub(super) const fn persisted_log_view(&self) -> u32 {
        if self.group == METADATA_GROUP {
            self.log_view.get()
        } else if self.view_log_unproven.get() {
            self.log_view_proven.get()
        } else {
            self.log_view.get()
        }
    }

    /// Snapshot the durable VSR state for the superblock. `view`, `log_view`,
    /// `commit_max`, and the replica identity come from consensus; the caller
    /// supplies the paired checkpoint, which consensus does not own.
    #[must_use]
    pub fn vsr_state(&self, checkpoint_op: u64, checkpoint_checksum: u128) -> VsrState {
        VsrState {
            storage_recovering: self.group == METADATA_GROUP && self.storage_recovering.get(),
            cluster: self.cluster,
            replica_id: self.node_id(),
            replica_count: self.replica_count.get(),
            view: self.view.get(),
            log_view: self.persisted_log_view(),
            commit_max: self.commit_max.get(),
            checkpoint_op,
            checkpoint_checksum,
            // Consensus mints no message offsets: the PARTITION plane stamps
            // both of these in before it writes
            // (`IggyPartition::write_superblock`).
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: self.adopted_view.borrow().clone(),
            configuration: self
                .installed
                .borrow()
                .as_ref()
                .filter(|installed| installed.configuration.epoch() != ConfigurationEpoch::STATIC)
                .map(|installed| {
                    Box::new(RecordedConfiguration {
                        group: self.group,
                        partition_incarnation: self.partition_incarnation.get(),
                        configuration: installed.configuration,
                    })
                }),
        }
        .with_history_certificate(self.history_certificate.get())
    }

    /// METADATA plane: the newest view whose log the WAL holds.
    #[must_use]
    pub const fn history_certificate(&self) -> Option<HistoryCertificate> {
        self.history_certificate.get()
    }

    /// Whether this replica may acknowledge in its `log_view`. On the metadata plane
    /// only once the WAL holds that view's log, since a restart restores the
    /// certified view rather than the adopted one, and an ack the restored view does
    /// not cover is a vote the next view change cannot see.
    #[must_use]
    pub fn history_certified(&self) -> bool {
        self.group != METADATA_GROUP
            || self
                .history_certificate
                .get()
                .is_some_and(|certificate| certificate.view == self.log_view.get())
    }

    /// Certify `log_view`: the WAL holds its log, with `checksum` at head `op`.
    /// A proven log may vote again, so an unproven restart's election ban ends.
    pub fn certify_view_log(&self, op: u64, checksum: u128) {
        self.history_certificate.set(Some(HistoryCertificate::new(
            self.log_view.get(),
            op,
            checksum,
        )));
        self.recovery_election_allowed.set(true);
    }

    /// Follow the WAL head while the certified view is the proven normal one, so a
    /// later view finds the binding above every op this replica acknowledged.
    pub fn extend_history_certificate(&self, op: u64, checksum: u128) {
        if let Some(certificate) = self.history_certificate.get()
            && certificate.view == self.log_view.get()
            && certificate.op < op
            && self.status.get() == Status::Normal
            && !self.view_log_unproven.get()
        {
            self.history_certificate.set(Some(HistoryCertificate::new(
                certificate.view,
                op,
                checksum,
            )));
        }
    }

    /// Bind the certificate to `op` when a rewrite is about to remove the entries
    /// from `from` up and the binding is one of them. The caller persists the
    /// lowered binding before it removes anything.
    pub fn lower_history_certificate(&self, from: u64, op: u64, checksum: u128) {
        if let Some(certificate) = self.history_certificate.get()
            && certificate.op >= from
        {
            self.history_certificate.set(Some(HistoryCertificate::new(
                certificate.view,
                op,
                checksum,
            )));
        }
    }

    /// Record the certificate the superblock now holds, the one the write carried.
    pub fn mark_history_certificate_durable(&self, certificate: Option<HistoryCertificate>) {
        self.history_certificate_durable.set(certificate);
    }

    /// Install what recovery decided about the WAL. `head` is the WAL head after
    /// recovery truncated it, `record` the durable state it decided from.
    ///
    /// An unproven WAL is fenced as a log adopted from a view change is until it is
    /// proven, but with no adopted headers to stand in for it. Without a record the
    /// certificate is derived the same way on every boot, so it counts as durable.
    ///
    /// An unproven replica also stays out of elections when its view probe goes
    /// unanswered, unless storage recovery fences it. It may hold ops a quorum
    /// committed in a view it can no longer claim, and a trusted vote under a
    /// lower `log_view` lets a peer's older log replace them. A `StartView`
    /// gives it a log to prove against instead.
    pub fn restore_history(
        &self,
        recovery: HistoryRecovery,
        head: (u64, u128),
        record: Option<&VsrState>,
    ) {
        self.restore_storage_recovery(record);
        let certificate = match recovery {
            HistoryRecovery::Certified { view, .. } => {
                // A retained repaired body belongs to the adopted log, not the
                // older certificate's prefix. Only whole-log proof may extend it.
                record
                    .filter(|state| {
                        state
                            .adopted_view
                            .as_ref()
                            .is_some_and(|adopted| adopted.view > view)
                    })
                    .and_then(VsrState::history_certificate)
                    .or_else(|| Some(HistoryCertificate::new(view, head.0, head.1)))
            }
            HistoryRecovery::Unproven => {
                tracing::warn!(
                    target: "consensus::impls",
                    replica = self.replica.get(),
                    view = self.view.get(),
                    head = head.0,
                    "metadata WAL has no history certificate that binds it; staying out of \
                     elections until a StartView proves it"
                );
                self.recovery_election_allowed.set(false);
                self.view_log_unproven.set(true);
                self.view_log_unproven_through.set(u64::MAX);
                self.view_log_missing_op.set(None);
                self.invalidate_local_dvc_suffix();
                None
            }
        };
        self.history_certificate.set(certificate);
        self.history_certificate_durable
            .set(record.map_or(certificate, VsrState::history_certificate));
    }

    /// Whether the certificate moved to a view, or down to a binding, the superblock
    /// does not hold yet.
    #[must_use]
    pub const fn history_certificate_needs_persist(&self) -> bool {
        match (
            self.history_certificate.get(),
            self.history_certificate_durable.get(),
        ) {
            (Some(certificate), Some(durable)) => {
                certificate.view != durable.view || certificate.op < durable.op
            }
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    /// Install this replica's uncommitted-suffix snapshot for the current view.
    ///
    /// Called by the shard, which owns the journal. Consensus keeps the snapshot
    /// rather than deriving it so the copy in this replica's `StoredDvc` and the
    /// copy on the wire are the same bytes: a merge seeing two versions of one
    /// sender's suffix could adopt a header no replica holds.
    ///
    /// Installing twice for one view overwrites: the shard refreshes before each
    /// handler, and a later suffix is at least as complete (repair only adds).
    pub fn set_local_dvc_suffix(&self, suffix: DvcSuffix) {
        *self.local_dvc_suffix.borrow_mut() = Some((self.local_dvc_suffix_tag(), suffix));
    }

    /// Drop the cached suffix snapshot.
    ///
    /// For a change the journal counter cannot see: `start_pending_view` takes the
    /// parked log the snapshot was stitched over, and an adopted `StartView` can
    /// replace the log at the same head and commit point. Both alter the suffix
    /// while every journal entry stays put.
    pub fn invalidate_local_dvc_suffix(&self) {
        *self.local_dvc_suffix.borrow_mut() = None;
    }

    /// Record that the journal backing this replica's suffix changed: an append, a
    /// truncation, a drain, an eviction.
    ///
    /// Call from the mutation site. The next refresh re-reads the journal, and
    /// until it does the snapshot reads as absent rather than as a description of
    /// a log that has moved on. Both directions matter: a removal leaves a
    /// snapshot offering bodies this replica can no longer serve, stranding a peer
    /// that picks it as a repair source, and an append leaves one nacking an op
    /// this replica has since journaled and acked, which is a licence to truncate
    /// committed data.
    pub fn note_journal_mutation(&self) {
        self.journal_mutations
            .set(self.journal_mutations.get().wrapping_add(1));
    }

    /// What a snapshot must match to still describe this log. `commit` is
    /// clamped to `op` exactly as the outgoing DVC clamps it.
    ///
    /// `log_view` is the view whose log the snapshot describes, and it moves only
    /// where a new log is installed. The claim a vote presents can change inside
    /// one handler (`unprove_superseded_merge`) under a snapshot that
    /// `note_uncertified_merge` already shaped for it, so it is no part of the tag.
    fn local_dvc_suffix_tag(&self) -> LocalDvcSuffixTag {
        let op = self.sequencer.current_sequence();
        LocalDvcSuffixTag {
            op,
            commit: self.commit_max.get().min(op),
            journal_mutations: self.journal_mutations.get(),
            log_view: self.log_view.get(),
        }
    }

    /// This replica's suffix snapshot, or an empty one when none matches the log's
    /// current head, commit point, journal and log view. Empty nacks nothing and
    /// offers no bodies, but it does not abstain either. From a canonical sender
    /// it lets every lower-`log_view` copy of an op count as a nack (`tally_op`),
    /// which can truncate. So the shard refreshes the snapshot before every vote.
    #[must_use]
    pub fn local_dvc_suffix(&self) -> DvcSuffix {
        let tag = self.local_dvc_suffix_tag();
        match &*self.local_dvc_suffix.borrow() {
            Some((cached, suffix)) if *cached == tag => suffix.clone(),
            _ => DvcSuffix::empty(),
        }
    }

    /// True when no snapshot matches the log's current head and commit point,
    /// so the shard must read one from the journal before this replica votes.
    #[must_use]
    pub fn local_dvc_suffix_stale(&self) -> bool {
        let tag = self.local_dvc_suffix_tag();
        !matches!(
            &*self.local_dvc_suffix.borrow(),
            Some((cached, _)) if *cached == tag
        )
    }

    /// True when the current `(view, log_view)` is not yet in the superblock, so a
    /// view-scoped send would advertise a view a crash could lose. The split-brain
    /// gate: the dispatcher persists first when this holds. `commit_max` is
    /// excluded deliberately, since it advances on every commit and rides the
    /// checkpoint write rather than each view change.
    ///
    /// A newly certified view counts too, since an ack in it must survive a restart,
    /// and so does a binding lowered for a rewrite, which must not remove the entry
    /// the durable certificate still names.
    #[must_use]
    pub const fn needs_superblock_persist(&self) -> bool {
        self.configuration_epoch.get() != self.configuration_epoch_durable.get()
            || self.view.get() != self.view_durable.get()
            || self.persisted_log_view() != self.log_view_durable.get()
            || self.history_certificate_needs_persist()
            || self.storage_recovering_needs_persist()
            || self.adopted_view_dirty.get()
    }

    /// True when the superblock still records an accepted `StartView` that
    /// this replica adopted or forgot since.
    #[must_use]
    pub const fn adopted_view_needs_persist(&self) -> bool {
        self.adopted_view_dirty.get()
    }

    /// Only the metadata replica records its recovery: a partition copy is fenced
    /// again from its own files on every load, so the record would cost two
    /// superblock writes per restarted copy and change nothing.
    #[must_use]
    pub const fn storage_recovering_needs_persist(&self) -> bool {
        self.group == METADATA_GROUP
            && self.storage_recovering.get() != self.storage_recovering_durable.get()
    }

    /// Record that the superblock now durably holds `(view, log_view)`: the exact
    /// values written, NOT a re-read of the current in-memory view.
    ///
    /// The caller passes what it wrote because the in-memory view can advance
    /// across the write's `.await`, when a concurrent checkpoint holds the
    /// superblock lock while the pump adopts a newer view via `handle_start_view`.
    /// Re-reading `self.view` here would mark that newer, unwritten view durable,
    /// and [`Self::needs_superblock_persist`] would wrongly report it safe to
    /// send: the split-brain footgun this signature removes.
    ///
    /// Called after a successful write with the state written, and on boot with
    /// the recovered `(view, log_view)`, durable by definition.
    pub fn mark_superblock_durable(&self, view: u32, log_view: u32) {
        debug_assert!(
            view <= self.view.get() && log_view <= self.log_view.get(),
            "durable (view={view}, log_view={log_view}) cannot exceed in-memory \
             (view={}, log_view={})",
            self.view.get(),
            self.log_view.get(),
        );
        self.configuration_epoch_durable
            .set(self.configuration_epoch.get());
        self.view_durable.set(view);
        self.log_view_durable.set(log_view);
    }
}
