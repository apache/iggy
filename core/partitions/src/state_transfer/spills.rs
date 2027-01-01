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

use super::{
    HeldSegment, Landing, LocalWork, PrefixSeed, ReuseScanJob, ReuseScanMemo, ReuseScanned,
    ReusedSegments, SeededPrefix, SegmentSpillJob, SpillError, SpilledSegment, StagedSegmentMeta,
    TransferArtifact, prefix_read_stopped, read_segment_prefix, segment_spill_stopped,
};
use crate::IggyPartition;
use consensus::state_manifest::artifact_kind;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::rc::Rc;
use std::task::Poll;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Validate and sync a completed segment without holding the shard pump.
    /// Staging writers are serialized, including work of abandoned sessions.
    pub fn begin_transfer_segment_spill(
        &mut self,
        entry: &consensus::StateArtifact,
        bytes: Vec<u8>,
        prefix: Option<SeededPrefix>,
    ) -> LocalWork<Result<SpilledSegment, SpillError>> {
        let hash_seals = self.transfer().is_some_and(|session| session.hash_seals);
        let job = self.plan_segment_spill(entry, bytes, prefix, hash_seals);
        self.spawn_staging_work(segment_spill_stopped, move |cancelled| async move {
            job?.run(&cancelled).await
        })
    }

    /// Publish only the result owned by the current transfer session.
    pub fn accept_transfer_segment_spill(&self, spilled: SpilledSegment) -> StagedSegmentMeta {
        let SpilledSegment { meta, hasher } = spilled;
        *self.spilled_hasher.borrow_mut() = Some(Box::new(hasher));
        let _: Option<StagedSegmentMeta> = self
            .reuse_scan_memo
            .borrow_mut()
            .get_or_insert_with(|| {
                Box::new(ReuseScanMemo {
                    adopted: BTreeMap::new(),
                })
            })
            .adopted
            .insert(meta.start_offset, meta.clone());
        meta
    }

    fn plan_segment_spill(
        &self,
        entry: &consensus::StateArtifact,
        bytes: Vec<u8>,
        prefix: Option<SeededPrefix>,
        hash_seals: bool,
    ) -> Result<SegmentSpillJob, SpillError> {
        let partition_dir = self
            .partition_dir
            .clone()
            .ok_or(SpillError::NoPartitionDir)?;
        // A replacement must invalidate the proof before any writer starts.
        if let Some(memo) = self.reuse_scan_memo.borrow_mut().as_mut() {
            let _: Option<StagedSegmentMeta> = memo.adopted.remove(&entry.frontier);
        }
        Ok(SegmentSpillJob {
            storage: self.storage(),
            disk_io: self.disk_io(),
            placed: self.keeps_long_term_log(),
            hash_seals,
            partition_dir,
            entry: *entry,
            bytes,
            prefix,
        })
    }

    pub(crate) async fn spill_transfer_segment(
        &mut self,
        entry: &consensus::StateArtifact,
        bytes: Vec<u8>,
        prefix: Option<SeededPrefix>,
    ) -> Result<StagedSegmentMeta, SpillError> {
        // A cancelled install can still consume or sweep these staging names.
        self.settle_inline_install_io().await;
        // Direct recovery callers may supply a chain without a transfer session.
        let spilled = self
            .plan_segment_spill(entry, bytes, prefix, true)?
            .run(&Cell::new(false))
            .await?;
        Ok(self.accept_transfer_segment_spill(spilled))
    }

    /// Start the reuse scan of `manifest` in a detached task, so that its
    /// links, syncs and reads of staged copies do not hold the shard pump.
    ///
    /// The scan stages every segment of the manifest that this replica can
    /// supply without a pull: a sealed live segment that holds the bytes of
    /// an entry, through hard links, or else the staged copy of an earlier
    /// attempt. It sweeps the staging strays that match no entry. Scans and
    /// spills wait for the preceding writer, so an abandoned task cannot race
    /// the next session on the same staging names.
    pub fn begin_reuse_scan(
        &mut self,
        manifest: &[consensus::StateArtifact],
    ) -> LocalWork<ReuseScanned> {
        let job = self.plan_reuse_scan(manifest);
        self.spawn_staging_work(ReuseScanned::default, move |cancelled| async move {
            match job {
                Some(job) => job.run(&cancelled).await,
                None => ReuseScanned::default(),
            }
        })
    }

    /// Hand a landed reuse scan to the session: stage the segments that it
    /// reused, and plan the prefix seed among the rest. Returns `Pending`
    /// while the scan runs, because the pull waits for it. The call that
    /// finds the scan landed returns what it reused.
    pub fn drive_reuse_scan(&mut self) -> Poll<Option<ReusedSegments>> {
        let Some(scan) = self.transfer().and_then(|session| session.scan.as_ref()) else {
            return Poll::Ready(None);
        };
        let Some(scanned) = scan.result.borrow_mut().take() else {
            return Poll::Pending;
        };
        let reused = self.accept_reuse_scan(scanned);
        let Some(transfer) = self.transfer_mut() else {
            return Poll::Ready(None);
        };
        let segments = ReusedSegments::new(&transfer.artifacts, &reused);
        transfer.scan = None;
        for (index, meta) in reused {
            transfer.artifacts[index as usize] = TransferArtifact::Staged(meta);
        }
        let seed = self
            .transfer()
            .and_then(|session| self.plan_prefix_seed(&session.artifacts));
        if let Some(session) = self.transfer_mut() {
            session.seed = seed;
        }
        // The I/O turn that reports a landed scan leaves the ready queue ahead
        // of any other I/O work that is due, so that work takes the next turn
        // instead of the next notification.
        self.notify_io();
        Poll::Ready(Some(segments))
    }

    /// The reuse scan of `manifest`, planned on the pump. `None` without a
    /// partition directory.
    fn plan_reuse_scan(&self, manifest: &[consensus::StateArtifact]) -> Option<ReuseScanJob> {
        let partition_dir = self.partition_dir.clone()?;
        // The scan owns the memo while it can replace staging names.
        let memoized = self
            .reuse_scan_memo
            .borrow_mut()
            .take()
            .map_or_else(BTreeMap::new, |memo| memo.adopted);
        let entries = manifest
            .iter()
            .zip(0u32..)
            .filter(|(entry, _)| entry.kind == artifact_kind::SEGMENT_LOG)
            .map(|(entry, index)| (index, *entry, self.held_segment(entry)))
            .collect();
        Some(ReuseScanJob {
            storage: self.storage(),
            placed: self.keeps_long_term_log(),
            hash_seals: manifest
                .iter()
                .any(|entry| entry.kind == artifact_kind::SEGMENT_CHAIN),
            partition_dir,
            namespace_raw: self.consensus().group(),
            memoized,
            entries,
        })
    }

    /// Select a sealed segment by its append checksum. The detached scan
    /// verifies its on-disk bytes before reusing it.
    fn held_segment(&self, entry: &consensus::StateArtifact) -> Option<HeldSegment> {
        let position = self.sealed_segment_holding(entry.frontier, entry.len, entry.checksum)?;
        let (Some(log_path), _) = self.log.storages()[position].segment_and_index_paths() else {
            return None;
        };
        Some(HeldSegment { log_path })
    }

    /// The position of the sealed live segment at `start_offset` whose memo
    /// stamps its `len` bytes with `checksum`.
    fn sealed_segment_holding(&self, start_offset: u64, len: u64, checksum: u64) -> Option<usize> {
        let segments = self.log.segments();
        let position = segments
            .binary_search_by_key(&start_offset, |segment| segment.start_offset)
            .ok()?;
        let segment = &segments[position];
        let stamp = self
            .segment_checksum_cache
            .borrow()
            .get(&start_offset)
            .and_then(|memo| memo.checksum_of(len));
        (segment.sealed && segment.size.as_bytes_u64() == len && stamp == Some(checksum))
            .then_some(position)
    }

    /// Keep verified files, including progress made before a scan stopped.
    ///
    /// The pump ran while the scan did, so a linked segment must still be
    /// sealed and stamped as the manifest expects. Retention can have
    /// removed it. An adopted copy needs no check, because only a scan, its
    /// session and the install of that session write staging names, and the
    /// session neither pulls nor installs before its scan lands.
    pub(crate) fn accept_reuse_scan(
        &self,
        mut scanned: ReuseScanned,
    ) -> Vec<(u32, StagedSegmentMeta)> {
        let valid = |meta: &StagedSegmentMeta| {
            !meta.linked
                || self
                    .sealed_segment_holding(meta.start_offset, meta.size, meta.checksum)
                    .is_some()
        };
        let reused: Vec<_> = scanned
            .reused
            .into_iter()
            .filter(|(_, meta)| valid(meta))
            .collect();
        scanned.memoized.retain(|_, meta| valid(meta));
        for (_, meta) in &reused {
            let _: Option<StagedSegmentMeta> =
                scanned.memoized.insert(meta.start_offset, meta.clone());
        }
        *self.reuse_scan_memo.borrow_mut() = (!scanned.memoized.is_empty()).then(|| {
            Box::new(ReuseScanMemo {
                adopted: scanned.memoized,
            })
        });
        reused
    }

    /// The segment artifact whose leading bytes this replica holds: a live
    /// segment at the base offset of an entry that no reuse claimed, and
    /// shorter than that entry. Such a segment is the one the primary kept
    /// writing after this replica fell behind. The spill proves the prefix.
    fn plan_prefix_seed(&self, artifacts: &[TransferArtifact]) -> Option<PrefixSeed> {
        let segments = self.log.segments();
        artifacts.iter().zip(0u32..).find_map(|(slot, artifact)| {
            let entry = slot.pending()?.entry;
            if entry.kind != artifact_kind::SEGMENT_LOG {
                return None;
            }
            let position = segments
                .binary_search_by_key(&entry.frontier, |segment| segment.start_offset)
                .ok()?;
            let len = segments[position].size.as_bytes_u64();
            if len == 0 || len >= entry.len {
                return None;
            }
            let (log_path, _) = self.log.storages()[position].segment_and_index_paths();
            Some(PrefixSeed::Planned {
                artifact,
                log_path: log_path?,
                len,
            })
        })
    }

    /// Start or finish the prefix read of the artifact that the pull reached.
    ///
    /// Returns `true` while the read runs. The next chunk request then waits,
    /// because that request asks for the bytes that the read supplies. The read runs
    /// in a detached task, so a read of up to a whole segment does not hold the
    /// pump. A failed read leaves the artifact to a whole pull.
    pub fn drive_prefix_seed(&mut self) -> bool {
        let namespace_raw = self.namespace().inner();
        let Some(transfer) = self.transfer_mut() else {
            return false;
        };
        let next = transfer
            .artifacts
            .iter()
            .position(|artifact| !consensus::ChunkProgress::complete(artifact));
        if transfer
            .seed
            .as_ref()
            .is_none_or(|seed| Some(seed.artifact() as usize) != next)
        {
            return false;
        }
        match transfer.seed.take() {
            Some(PrefixSeed::Planned {
                artifact,
                log_path,
                len,
            }) => {
                let Some(entry) = transfer.artifacts[artifact as usize]
                    .pending()
                    .map(|progress| progress.entry)
                else {
                    return false;
                };
                let hash_seals = transfer.hash_seals;
                let placed = self.keeps_long_term_log();
                let storage = self.storage();
                let read =
                    self.spawn_local_work(prefix_read_stopped, move |cancelled| async move {
                        read_segment_prefix(
                            &log_path, entry, len, placed, hash_seals, &cancelled, storage,
                        )
                        .await
                    });
                if let Some(session) = self.transfer_mut() {
                    session.seed = Some(PrefixSeed::Reading { artifact, read });
                }
                true
            }
            Some(PrefixSeed::Reading { artifact, read }) => {
                let Some(landed) = read.result.borrow_mut().take() else {
                    transfer.seed = Some(PrefixSeed::Reading { artifact, read });
                    return true;
                };
                match (landed, transfer.artifacts[artifact as usize].pending_mut()) {
                    (Ok((bytes, prefix)), Some(progress)) if progress.buf.is_empty() => {
                        tracing::info!(
                            target: "partitions::state_transfer",
                            namespace_raw,
                            artifact,
                            seeded_len = prefix.len,
                            artifact_len = progress.entry.len,
                            "seeded a partition transfer artifact from the local segment"
                        );
                        progress.buf = bytes;
                        transfer.seed = Some(PrefixSeed::Seeded { artifact, prefix });
                    }
                    (Err(error), _) => tracing::info!(
                        target: "partitions::state_transfer",
                        namespace_raw,
                        artifact,
                        %error,
                        "cannot read the local segment prefix, so the pull fetches the \
                         whole artifact"
                    ),
                    _ => {}
                }
                // The I/O turn that reports a landed read leaves the ready
                // queue ahead of any other I/O work that is due, so that work
                // takes the next turn instead of the next notification.
                self.notify_io();
                false
            }
            seed => {
                transfer.seed = seed;
                false
            }
        }
    }

    fn spawn_staging_work<T: 'static, F: Future<Output = T> + 'static>(
        &mut self,
        stopped: fn() -> T,
        work: impl FnOnce(Rc<Cell<bool>>) -> F + 'static,
    ) -> LocalWork<T> {
        if self.inline_install_io_pending() {
            let local = LocalWork::default();
            *local.result.borrow_mut() = Some(stopped());
            self.notify_io();
            return local;
        }
        let (ended, receiver) = futures::channel::oneshot::channel::<()>();
        let previous = self.staging_work_ended.replace(receiver);
        let slot = self.transfer().map(|session| session.slot.clone());
        self.spawn_local_work(stopped, move |cancelled| async move {
            let _ended = ended;
            let _slot = slot;
            if let Some(previous) = previous {
                // Either result means that the previous writer ended: it drops
                // its sender when it ends.
                let _: Option<()> = previous.await.ok();
            }
            work(cancelled).await
        })
    }

    /// Run `work` in a detached task, so that the pump does not wait for it.
    /// `work` gets the flag that asks it to stop.
    fn spawn_local_work<T: 'static, F: Future<Output = T> + 'static>(
        &self,
        stopped: fn() -> T,
        work: impl FnOnce(Rc<Cell<bool>>) -> F,
    ) -> LocalWork<T> {
        let local = LocalWork::default();
        if !self.io_active.begin_local_work() {
            *local.result.borrow_mut() = Some(stopped());
            self.notify_io();
            return local;
        }
        let landing = Landing {
            io: Rc::clone(&self.io_active),
            result: Rc::clone(&local.result),
            wake: self.io_wake(),
            stopped,
        };
        let slot = self
            .transfer()
            .and_then(|session| session.slot.node_permit.clone());
        let work = work(Rc::clone(&local.cancel.0));
        self.consensus().message_bus().spawn(async move {
            landing.land(work.await);
            drop(slot);
        });
        local
    }
}
