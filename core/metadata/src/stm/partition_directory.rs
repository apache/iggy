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

//! The newest status report of each partition, as this node heard it. The
//! metadata primary collects the reports and hands them out again, so every
//! node can answer for partitions it does not store.

use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

/// What each partition's primary last reported, as this node heard it.
///
/// Node-local and never replicated: the metadata primary collects it from the
/// other nodes' metadata replies and hands it back out in its probes, so a
/// node answers for partitions it does not store.
#[derive(Debug)]
pub struct PartitionDirectory {
    entries: Mutex<BTreeMap<u64, Recorded>>,
    /// Nodes the metadata primary hears from, bit `n` for node `n`, or every
    /// bit without that evidence. Reports leave the reads with their in-sync
    /// nodes narrowed to these, so a primary that died does not keep claiming
    /// its members in sync with its last report.
    ready_nodes: AtomicU32,
    /// Locked after `entries` whenever both are held.
    changes: Mutex<Changes>,
}

#[derive(Debug, Clone, Copy)]
struct Recorded {
    report: PartitionStatusEntry,
    received_at: Instant,
    /// The metadata primary found no copy newer than its stale cutoff, so the
    /// reads list no member in sync until the primary reports again.
    stale: bool,
}

/// One held report with its provenance, for the reads of group progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReportProgress {
    /// With its in-sync nodes narrowed like every other read, and without a
    /// node whose current boot this node confirmed after it received the
    /// report.
    pub report: PartitionStatusEntry,
    /// When this node received the report.
    pub received_at: Instant,
    /// Marked stale by [`PartitionDirectory::expire_and_get`], so `report`
    /// lists no member in sync until a newer report arrives.
    pub stale: bool,
}

/// The order in which reports last changed what a route or an in-sync list
/// reads, so a node hears a new primary first rather than after a whole
/// cycle through every partition.
#[derive(Debug, Default)]
struct Changes {
    last: u64,
    removals: u64,
    by_seq: BTreeMap<u64, u64>,
    by_namespace: HashMap<u64, u64>,
    awaiting_view: BTreeMap<u64, (u64, u64, u32)>,
    awaiting_after: Option<u64>,
    /// When this node confirmed the current boot of each node it saw
    /// restart, by node id.
    boots: BTreeMap<u8, Instant>,
    /// How many boots this node confirmed, each a change of what the
    /// progress reads list in sync.
    confirmed_boots: u64,
}

impl Changes {
    fn mark(&mut self, namespace: u64) {
        self.last += 1;
        if let Some(previous) = self.by_namespace.insert(namespace, self.last) {
            let _: Option<u64> = self.by_seq.remove(&previous);
        }
        let _: Option<u64> = self.by_seq.insert(self.last, namespace);
    }

    fn forget(&mut self, namespace: u64) {
        self.removals += 1;
        if let Some(seq) = self.by_namespace.remove(&namespace) {
            let _: Option<u64> = self.by_seq.remove(&seq);
        }
    }
}

impl Default for PartitionDirectory {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            ready_nodes: AtomicU32::new(u32::MAX),
            changes: Mutex::default(),
        }
    }
}

impl PartitionDirectory {
    /// Narrow the in-sync nodes of every report read from here on to
    /// `ready_nodes`, or stop narrowing them with `u32::MAX`.
    pub fn set_ready_nodes(&self, ready_nodes: u32) {
        self.ready_nodes.store(ready_nodes, Ordering::Relaxed);
    }

    /// The nodes the reads narrow in-sync nodes to.
    #[must_use]
    pub fn ready_nodes(&self) -> u32 {
        self.ready_nodes.load(Ordering::Relaxed)
    }

    fn narrowed(&self, recorded: &Recorded) -> PartitionStatusEntry {
        let in_sync_nodes = if recorded.stale {
            0
        } else {
            recorded.report.in_sync_nodes & self.ready_nodes.load(Ordering::Relaxed)
        };
        PartitionStatusEntry {
            in_sync_nodes,
            ..recorded.report
        }
    }

    /// Keep the newest report of each partition, ordered by incarnation, then
    /// configuration epoch, then view, then the primary's commit, received at
    /// `now`. Returns the reports it kept.
    pub fn record(
        &self,
        reports: impl IntoIterator<Item = PartitionStatusEntry>,
        now: Instant,
    ) -> Vec<PartitionStatusEntry> {
        let mut accepted = Vec::new();
        self.update(reports, now, |report| accepted.push(report));
        accepted
    }

    pub(crate) fn record_local(&self, reports: &[PartitionStatusEntry], now: Instant) {
        self.update(reports.iter().copied(), now, |_| {});
    }

    fn update(
        &self,
        reports: impl IntoIterator<Item = PartitionStatusEntry>,
        now: Instant,
        mut accept: impl FnMut(PartitionStatusEntry),
    ) {
        let mut entries = self.lock();
        let mut changes = self.changes();
        for report in reports {
            if let Some(required) = changes.awaiting_view.get(&report.namespace) {
                if (
                    report.created_revision,
                    report.configuration_epoch,
                    report.view,
                ) < *required
                {
                    continue;
                }
                let _removed = changes.awaiting_view.remove(&report.namespace);
            }
            let mut known = entries.get_mut(&report.namespace);
            if let Some(known) = known.as_deref_mut()
                && known.report == report
                && !known.stale
            {
                known.received_at = now;
                accept(report);
                continue;
            }
            let replace = known.as_deref().is_none_or(|known| {
                (
                    report.created_revision,
                    report.configuration_epoch,
                    report.view,
                    report.commit,
                ) >= (
                    known.report.created_revision,
                    known.report.configuration_epoch,
                    known.report.view,
                    known.report.commit,
                )
            });
            if replace {
                let moved = known.is_none_or(|known| {
                    known.stale
                        || (
                            known.report.created_revision,
                            known.report.configuration_epoch,
                            known.report.view,
                            known.report.in_sync_nodes,
                        ) != (
                            report.created_revision,
                            report.configuration_epoch,
                            report.view,
                            report.in_sync_nodes,
                        )
                });
                let _: Option<Recorded> = entries.insert(
                    report.namespace,
                    Recorded {
                        report,
                        received_at: now,
                        stale: false,
                    },
                );
                if moved {
                    changes.mark(report.namespace);
                }
                accept(report);
            }
        }
        drop(changes);
        drop(entries);
    }

    pub(crate) fn require_view(
        &self,
        namespace: u64,
        created_revision: u64,
        epoch: u64,
        view: u32,
    ) {
        let mut entries = self.lock();
        let required = (created_revision, epoch, view);
        let mut changes = self.changes();
        if let Some(known) = entries.get_mut(&namespace) {
            let held = &known.report;
            if (held.created_revision, held.configuration_epoch, held.view) >= required {
                return;
            }
            known.stale = true;
            changes.mark(namespace);
        }
        let minimum = changes.awaiting_view.entry(namespace).or_insert(required);
        *minimum = (*minimum).max(required);
        drop(changes);
        drop(entries);
    }

    pub(crate) fn stop_changes_after(&self, after: u64, limit: usize) -> Vec<(u64, u64)> {
        self.changes()
            .by_seq
            .range((Bound::Excluded(after), Bound::Unbounded))
            .take(limit)
            .map(|(&seq, &namespace)| (seq, namespace))
            .collect()
    }

    /// The newest change, 0 before the first.
    #[must_use]
    pub fn last_change(&self) -> u64 {
        self.changes().last
    }

    /// Removed reports and confirmed boots are absent from `changed_after`.
    /// Their counters invalidate stop scans that would otherwise keep counting
    /// a disappeared copy, or the copy of an earlier boot.
    pub(crate) fn stop_version(&self) -> (u64, u64, u64, u32) {
        let changes = self.changes();
        (
            changes.last,
            changes.removals,
            changes.confirmed_boots,
            self.ready_nodes(),
        )
    }

    /// Note that this node, as metadata primary, confirmed a new boot of
    /// `node` at `confirmed_at`. A report received until then describes the
    /// copy of an earlier boot, so the progress reads stop listing `node` in
    /// sync with it.
    pub fn record_boot(&self, node: u8, confirmed_at: Instant) {
        let mut changes = self.changes();
        let _: Option<Instant> = changes.boots.insert(node, confirmed_at);
        changes.confirmed_boots += 1;
        drop(changes);
    }

    /// Count the held reports of `namespaces` as the newest changes.
    pub fn mark_changed(&self, namespaces: impl IntoIterator<Item = u64>) {
        let entries = self.lock();
        let mut changes = self.changes();
        for namespace in namespaces {
            if entries.contains_key(&namespace) {
                changes.mark(namespace);
            }
        }
        drop(changes);
        drop(entries);
    }

    /// How many reports this node holds, of every incarnation not yet swept.
    #[must_use]
    pub fn report_count(&self) -> usize {
        self.lock().len()
    }

    /// Up to `limit` reports whose incarnation, epoch, view or in-sync nodes
    /// changed after change `after`, oldest change first, with the last change they
    /// reach, the next call's `after`.
    #[must_use]
    pub fn changed_after(
        &self,
        after: u64,
        limit: usize,
        mut include: impl FnMut(&PartitionStatusEntry) -> bool,
    ) -> (Vec<PartitionStatusEntry>, u64) {
        let entries = self.lock();
        let changes = self.changes();
        let mut last = after;
        let mut batch = Vec::new();
        for (&seq, namespace) in changes.by_seq.range(after.saturating_add(1)..) {
            if batch.len() == limit {
                break;
            }
            last = seq;
            if let Some(recorded) = entries
                .get(namespace)
                .filter(|recorded| include(&recorded.report))
            {
                batch.push(self.narrowed(recorded));
            }
        }
        drop(changes);
        drop(entries);
        (batch, last)
    }

    /// The latest report of `namespace`'s `created_revision` incarnation.
    #[must_use]
    pub fn get(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> Option<PartitionStatusEntry> {
        self.lock()
            .get(&namespace.inner())
            .filter(|recorded| recorded.report.created_revision == created_revision)
            .map(|recorded| self.narrowed(recorded))
    }

    pub(crate) fn stop_report(&self, namespace: u64) -> Option<ReportProgress> {
        let entries = self.lock();
        let changes = self.changes();
        let progress = entries
            .get(&namespace)
            .map(|recorded| self.progress(recorded, &changes));
        drop(changes);
        drop(entries);
        progress
    }

    /// Like [`Self::get`], after marking the report stale when it was received
    /// before `stale_before`. Only a newer report clears the mark. A report
    /// turning stale counts as a change, so the other nodes hear of it first.
    pub fn expire_and_get(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        stale_before: Option<Instant>,
    ) -> Option<PartitionStatusEntry> {
        let mut entries = self.lock();
        let recorded = entries
            .get_mut(&namespace.inner())
            .filter(|recorded| recorded.report.created_revision == created_revision)?;
        if !recorded.stale && stale_before.is_some_and(|before| recorded.received_at < before) {
            recorded.stale = true;
            self.changes().mark(namespace.inner());
        }
        let status = self.narrowed(recorded);
        drop(entries);
        Some(status)
    }

    /// Up to `limit` reports `include` accepts, visiting at most `scan_max`
    /// reports in namespace order after `after` and wrapping to the start once.
    /// Returns them with the last report visited, the next call's `after`.
    pub fn scan(
        &self,
        after: Option<u64>,
        limit: usize,
        scan_max: usize,
        mut include: impl FnMut(&PartitionStatusEntry) -> bool,
    ) -> (Vec<PartitionStatusEntry>, Option<u64>) {
        let entries = self.lock();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let end = after.map_or(Bound::Excluded(0), Bound::Included);
        let mut batch = Vec::new();
        let mut last = after;
        for (namespace, recorded) in entries
            .range((start, Bound::Unbounded))
            .chain(entries.range((Bound::Unbounded, end)))
            .take(scan_max.min(entries.len()))
        {
            if batch.len() == limit {
                break;
            }
            last = Some(*namespace);
            if include(&recorded.report) {
                batch.push(self.narrowed(recorded));
            }
        }
        drop(entries);
        (batch, last)
    }

    /// Up to `limit` reports in namespace order after `after`, without
    /// wrapping, with the namespace to continue after while more follow.
    #[must_use]
    pub fn progress_after(
        &self,
        after: Option<u64>,
        limit: usize,
    ) -> (Vec<ReportProgress>, Option<u64>) {
        let entries = self.lock();
        let changes = self.changes();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut reports = entries.range((start, Bound::Unbounded));
        let mut page = Vec::new();
        let mut last = None;
        for (namespace, recorded) in reports.by_ref().take(limit) {
            last = Some(*namespace);
            page.push(self.progress(recorded, &changes));
        }
        let next = last.filter(|_| reports.next().is_some());
        drop(changes);
        drop(entries);
        (page, next)
    }

    /// Drop the reports `keep` rejects among at most `limit` after `after`.
    /// Returns where the next chunk starts, `None` once the sweep reached the
    /// end, so repeated calls eventually visit every report.
    pub fn retain_chunk(
        &self,
        after: Option<u64>,
        limit: usize,
        mut keep: impl FnMut(u64, u64) -> bool,
    ) -> Option<u64> {
        let mut entries = self.lock();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut visited = 0;
        let mut last = None;
        let mut rejected = Vec::new();
        for (namespace, recorded) in entries.range((start, Bound::Unbounded)).take(limit) {
            visited += 1;
            last = Some(*namespace);
            if !keep(*namespace, recorded.report.created_revision) {
                rejected.push(*namespace);
            }
        }
        let mut changes = self.changes();
        let pending_start = changes
            .awaiting_after
            .map_or(Bound::Unbounded, Bound::Excluded);
        let pending: Vec<_> = changes
            .awaiting_view
            .range((pending_start, Bound::Unbounded))
            .take(limit)
            .map(|(&namespace, &(revision, _, _))| (namespace, revision))
            .collect();
        changes.awaiting_after = pending.last().map(|&(namespace, _)| namespace);
        for (namespace, revision) in pending {
            if !keep(namespace, revision) {
                let _removed = changes.awaiting_view.remove(&namespace);
            }
        }
        for namespace in rejected {
            let _: Option<Recorded> = entries.remove(&namespace);
            changes.forget(namespace);
        }
        drop(changes);
        drop(entries);
        (visited == limit).then_some(last).flatten()
    }

    /// `recorded` as the progress reads see it: narrowed, and without the
    /// copies whose current boot this node confirmed after it received the
    /// report.
    fn progress(&self, recorded: &Recorded, changes: &Changes) -> ReportProgress {
        let mut report = self.narrowed(recorded);
        for (&node, &confirmed_at) in &changes.boots {
            if recorded.received_at <= confirmed_at {
                report.in_sync_nodes &= !1_u32.checked_shl(u32::from(node)).unwrap_or(0);
            }
        }
        ReportProgress {
            report,
            received_at: recorded.received_at,
            stale: recorded.stale,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Recorded>> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn changes(&self) -> std::sync::MutexGuard<'_, Changes> {
        self.changes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn report(namespace: u64, created_revision: u64, view: u32) -> PartitionStatusEntry {
        PartitionStatusEntry {
            namespace,
            created_revision,
            configuration_epoch: 0,
            view,
            commit: 0,
            current_offset: u64::from(view),
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0,
        }
    }

    #[test]
    fn given_reports_when_their_view_or_in_sync_nodes_change_should_list_them_in_change_order() {
        let directory = PartitionDirectory::default();
        directory.record(
            [report(1, 1, 0), report(2, 1, 0), report(3, 1, 0)],
            Instant::now(),
        );
        let (all, seen) = directory.changed_after(0, 8, |_| true);
        assert_eq!(all.len(), 3);

        let mut counters_only = report(1, 1, 0);
        counters_only.messages_count = 5;
        counters_only.commit = 2;
        directory.record([report(3, 1, 1), counters_only], Instant::now());
        let mut in_sync = report(2, 1, 0);
        in_sync.in_sync_nodes = 0b11;
        directory.record([in_sync], Instant::now());
        let (changed, last) = directory.changed_after(seen, 8, |_| true);
        assert_eq!(
            changed
                .iter()
                .map(|entry| entry.namespace)
                .collect::<Vec<_>>(),
            [3, 2],
            "a new view or in-sync set is a change, new counters are not"
        );
        assert_eq!(directory.changed_after(last, 8, |_| true).0, []);

        directory.mark_changed([1, 99]);
        assert_eq!(
            directory
                .changed_after(last, 8, |_| true)
                .0
                .iter()
                .map(|entry| entry.namespace)
                .collect::<Vec<_>>(),
            [1],
            "a marked report goes out again, a namespace without one is no change"
        );
        assert_eq!(directory.last_change(), last + 1);

        directory.retain_chunk(None, 8, |namespace, _| namespace != 3);
        assert_eq!(
            directory
                .changed_after(0, 8, |_| true)
                .0
                .iter()
                .map(|entry| entry.namespace)
                .collect::<Vec<_>>(),
            [2, 1],
            "a retired report leaves the change log"
        );
    }

    #[test]
    fn given_an_unchanged_local_report_when_confirmed_should_refresh_age_without_a_change() {
        let directory = PartitionDirectory::default();
        let at = Instant::now();
        let later = at + Duration::from_secs(1);
        let status = report(7, 1, 4);
        directory.record_local(&[status], at);
        let seen = directory.last_change();
        directory.record_local(&[status], later);
        assert_eq!(directory.last_change(), seen);
        assert_eq!(directory.stop_report(7).unwrap().received_at, later);
        assert_eq!(directory.record([status], later), [status]);
    }

    #[test]
    fn given_a_report_from_before_a_boot_when_reading_progress_should_drop_the_rebooted_copy() {
        let directory = PartitionDirectory::default();
        let received = Instant::now();
        let mut status = report(7, 1, 4);
        status.in_sync_nodes = 0b111;
        directory.record([status], received);
        let version = directory.stop_version();

        directory.record_boot(1, received);
        assert_ne!(
            directory.stop_version(),
            version,
            "a boot restarts stop scans"
        );
        let in_sync = |directory: &PartitionDirectory| {
            directory.progress_after(None, 1).0[0].report.in_sync_nodes
        };
        assert_eq!(in_sync(&directory), 0b101);
        assert_eq!(
            directory.stop_report(7).unwrap().report.in_sync_nodes,
            0b101
        );

        directory.record([status], received + Duration::from_millis(1));
        assert_eq!(
            in_sync(&directory),
            0b111,
            "a later report counts the new boot"
        );
    }

    #[test]
    fn given_reports_when_recording_should_keep_the_newest_incarnation_and_view() {
        let directory = PartitionDirectory::default();
        let namespace = IggyNamespace::from_raw(7);
        directory.record([report(7, 1, 4), report(7, 1, 2)], Instant::now());
        assert_eq!(directory.get(namespace, 1).unwrap().view, 4);

        let mut refreshed = report(7, 1, 4);
        refreshed.messages_count = 9;
        refreshed.commit = 3;
        assert_eq!(directory.record([refreshed], Instant::now()), [refreshed]);
        assert_eq!(directory.get(namespace, 1).unwrap().messages_count, 9);
        let mut reordered = refreshed;
        reordered.commit = 2;
        reordered.messages_count = 1;
        assert_eq!(
            directory.record([reordered], Instant::now()),
            [],
            "an older commit of the same view must not regress the counters"
        );
        assert_eq!(directory.get(namespace, 1).unwrap().messages_count, 9);

        directory.record([report(7, 2, 0)], Instant::now());
        assert!(
            directory.get(namespace, 1).is_none(),
            "a newer incarnation replaces it"
        );
        directory.record([report(7, 1, 9)], Instant::now());
        assert_eq!(directory.get(namespace, 2).unwrap().view, 0);
    }

    #[test]
    fn given_a_target_report_when_its_sealed_source_reports_a_higher_view_should_keep_the_target() {
        let directory = PartitionDirectory::default();
        let namespace = IggyNamespace::from_raw(7);
        let source = report(7, 1, 5);
        let target = PartitionStatusEntry {
            configuration_epoch: 1,
            ..report(7, 1, 2)
        };
        assert_eq!(
            directory.record([source, target], Instant::now()),
            [source, target],
            "a new epoch wins over a higher view of the old one"
        );
        let seen = directory.last_change();
        assert_eq!(seen, 2, "a new epoch is a change");

        let delayed = report(7, 1, 9);
        assert_eq!(
            directory.record([delayed], Instant::now()),
            [],
            "a delayed view of the sealed source stays discarded"
        );
        assert_eq!(directory.get(namespace, 1), Some(target));
        assert_eq!(directory.changed_after(seen, 8, |_| true).0, []);

        let same_view = PartitionStatusEntry {
            configuration_epoch: 2,
            ..target
        };
        assert_eq!(directory.record([same_view], Instant::now()), [same_view]);
        assert_eq!(
            directory.changed_after(seen, 8, |_| true).0,
            [same_view],
            "the same view of a new epoch is a change"
        );
        directory.record([report(7, 2, 0)], Instant::now());
        assert_eq!(
            directory
                .get(namespace, 2)
                .map(|status| status.configuration_epoch),
            Some(0),
            "a new incarnation starts over at epoch 0"
        );
    }

    #[test]
    fn given_a_cursor_when_reading_progress_should_page_in_namespace_order() {
        let directory = PartitionDirectory::default();
        let received = Instant::now();
        directory.record((1..=3).map(|namespace| report(namespace, 1, 0)), received);
        let (first, next) = directory.progress_after(None, 2);
        assert_eq!(
            first
                .iter()
                .map(|progress| progress.report.namespace)
                .collect::<Vec<_>>(),
            [1, 2]
        );
        assert_eq!(first[0].received_at, received);
        assert_eq!(next, Some(2));
        let (last, next) = directory.progress_after(next, 2);
        assert_eq!(last.len(), 1);
        assert_eq!(next, None, "nothing follows the last report");
    }

    #[test]
    fn given_a_cursor_when_batching_should_cycle_through_every_report() {
        let directory = PartitionDirectory::default();
        directory.record(
            (1..=5).map(|namespace| report(namespace, 1, 0)),
            Instant::now(),
        );
        let namespaces = |batch: Vec<PartitionStatusEntry>| {
            batch
                .iter()
                .map(|entry| entry.namespace)
                .collect::<Vec<_>>()
        };
        let batch = |after, limit| directory.scan(after, limit, usize::MAX, |_| true).0;
        assert_eq!(namespaces(batch(None, 2)), [1, 2]);
        assert_eq!(namespaces(batch(Some(2), 2)), [3, 4]);
        assert_eq!(namespaces(batch(Some(4), 2)), [5, 1]);
        assert_eq!(namespaces(batch(Some(5), 10)), [1, 2, 3, 4, 5]);
    }

    /// A retired report must take its change along, or the change log grows
    /// with every partition ever deleted and a cursor moves past changes that
    /// no held report backs.
    #[test]
    fn given_the_newest_change_retired_when_reading_changes_should_stop_at_the_last_held_report() {
        let directory = PartitionDirectory::default();
        directory.record([report(1, 1, 0), report(2, 1, 0)], Instant::now());
        directory.retain_chunk(None, 8, |namespace, _| namespace != 2);
        assert_eq!(directory.report_count(), 1);
        assert_eq!(
            directory.changed_after(0, 8, |_| true),
            (vec![report(1, 1, 0)], 1)
        );
    }

    #[test]
    fn given_a_view_without_a_report_when_the_partition_disappears_should_retire_the_view() {
        let directory = PartitionDirectory::default();
        directory.require_view(1, 8, 2, 3);
        directory.require_view(2, 9, 2, 3);
        for _ in 0..2 {
            assert_eq!(
                directory.retain_chunk(None, 1, |namespace, revision| (namespace, revision)
                    == (1, 8)),
                None
            );
        }
        assert_eq!(
            directory
                .changes()
                .awaiting_view
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [1]
        );
    }

    #[test]
    fn given_a_chunked_retain_when_cycling_should_visit_every_report_eventually() {
        let directory = PartitionDirectory::default();
        directory.record(
            (1..=5).map(|namespace| report(namespace, 1, 0)),
            Instant::now(),
        );
        let odd = |namespace, _| namespace % 2 == 1;
        assert_eq!(directory.retain_chunk(None, 2, odd), Some(2));
        assert_eq!(directory.retain_chunk(Some(2), 2, odd), Some(4));
        assert_eq!(directory.retain_chunk(Some(4), 2, odd), None);
        let namespaces = |batch: Vec<PartitionStatusEntry>| {
            batch
                .iter()
                .map(|entry| entry.namespace)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            namespaces(directory.scan(None, 10, usize::MAX, |_| true).0),
            [1, 3, 5]
        );
        assert_eq!(
            directory.scan(Some(1), 1, 10, |entry| entry.namespace != 3),
            (vec![report(5, 1, 0)], Some(5)),
            "a filtered scan still advances past what it skips"
        );
        assert_eq!(directory.scan(Some(5), 10, 1, |_| true).1, Some(1));
    }

    #[test]
    fn given_a_report_received_before_the_cutoff_when_expiring_should_list_no_member_in_sync_until_the_next_one()
     {
        let directory = PartitionDirectory::default();
        let namespace = IggyNamespace::from_raw(7);
        let received = Instant::now();
        let later = received + Duration::from_secs(1);
        let mut healthy = report(7, 1, 0);
        healthy.in_sync_nodes = 0b11;
        directory.record([healthy], received);
        let seen = directory.last_change();
        let in_sync = |stale_before| {
            directory
                .expire_and_get(namespace, 1, stale_before)
                .unwrap()
                .in_sync_nodes
        };
        assert_eq!(in_sync(Some(received)), 0b11, "received at the cutoff");
        assert_eq!(in_sync(None), 0b11);
        assert_eq!(in_sync(Some(later)), 0);
        assert_eq!(directory.get(namespace, 1).unwrap().in_sync_nodes, 0);
        assert_eq!(
            directory.changed_after(seen, 8, |_| true).0,
            [PartitionStatusEntry {
                in_sync_nodes: 0,
                ..healthy
            }],
            "the other nodes hear that no member is in sync"
        );
        let seen = directory.last_change();
        assert_eq!(in_sync(None), 0, "only a new report clears the mark");

        directory.record([healthy], later);
        assert_eq!(directory.get(namespace, 1).unwrap().in_sync_nodes, 0b11);
        assert_eq!(
            directory.changed_after(seen, 8, |_| true).0,
            [healthy],
            "the same report arriving again is a change once it was stale"
        );
    }
}
