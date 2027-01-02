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

#[cfg(test)]
use super::{CheckpointBoundary, checkpoint_boundary};
use super::{
    IggyMetadata, IggySnapshot, InstallOutcome, OFFER_BYTES_PAST_LIMIT, OFFER_FIXED_ARTIFACTS,
    OFFER_SEGMENTS_MAX, SNAPSHOT_CHUNK_BYTES, SNAPSHOT_TRAILER_LEN, SnapshotCoordinator,
    StateTransferOffer, StateTransferUnavailable, StreamsFrontend, WrittenFile,
    is_passing_read_error, metadata_wal_head, refuse_bytes_past_receiver_limit, split_trailer,
    verified_artifact, verify_state_transfer_manifest,
};
use crate::stm::StateMachine;
use crate::stm::snapshot::{
    MetadataSnapshot, RestoreSnapshotInPlace, Snapshot, SnapshotError, peek_sequence_number,
};
use consensus::{
    ClientTable, MergedLog, PipelineEntry, Sequencer, VsrConsensus,
    is_caught_up_primary_except_barrier,
};
use iggy_binary_protocol::consensus::CHECKSUM_UNSEALED;
use iggy_binary_protocol::{PrepareHeader, ProtocolVersion};

use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use server_common::Message;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

use super::segments::{fold_segment_payloads, listed_segment_payload_in_steps};
use crate::stm::segment::{SegmentCounts, StreamSegmentRef};
use std::path::Path;
use tracing::{error, warn};

impl<B, J, S, M, SB> IggyMetadata<VsrConsensus<B>, J, S, M, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    /// Build a state-transfer offer for a restarted peer.
    ///
    /// The snapshot is served as the on-disk PAYLOAD, with its integrity
    /// trailer verified and stripped. Both halves matter. Verified, because a
    /// flipped bit inside the payload that still msgpack-decodes would
    /// otherwise be re-sealed on the receiver under a fresh valid trailer and
    /// a matching pairing: a fault the source node refuses to boot over would
    /// become undetectable on the second node. Stripped, because the receiver
    /// re-persists what it is sent through `write_durably`, which appends a
    /// trailer of its own -- shipping the sealed file grows `snapshot.bin` by
    /// one trailer per transfer generation and leaves it byte-shape-different
    /// from a locally checkpointed one.
    ///
    /// A snapshot that lists segment files is served with the payload of each
    /// file, in list order, verified and stripped the same way. The list is
    /// the recorded one while `snapshot.bin` is the root of the last recorded
    /// checkpoint. A root write that fails after its rename leaves a newer
    /// root on disk with the record stale. That root is served with the list
    /// that it holds, never with the recorded one. Its files are on disk: no
    /// segment file that it can list is removed while the root on disk is
    /// unknown. A listed file that is absent or is not the listed file
    /// refuses the offer, until the next checkpoint writes every stream to
    /// new files. A read that fails with a passing error refuses only the
    /// offer that made it, see `is_passing_read_error`. A list longer than a
    /// state manifest holds refuses the offer before any listed file is read.
    ///
    /// A list with a file past what a receiver takes refuses the offer before
    /// any listed file is read too. So does a list whose files sum past that
    /// limit together with the root, and an offer whose artifacts sum past it
    /// once it is built. The limits are
    /// [`consensus::state_manifest::METADATA_ARTIFACT_LEN_MAX`] and
    /// [`consensus::state_manifest::METADATA_MANIFEST_TOTAL_LEN_MAX`]. Such a
    /// refusal leaves the list as it is: the next checkpoint builds on it.
    ///
    /// The snapshot may be stale, which costs nothing: the receiver
    /// journal-repairs `(snapshot_seq, commit_max]` afterwards through the
    /// existing repair machinery. The table is the table at `commit_min`, read
    /// in the same synchronous region as that stamp. An install can leave the
    /// live table ahead of the applied state, and the table at `commit_min` is
    /// then the replay table that the commit walk advances. A receiver
    /// replays the ops above the stamp onto the table that it gets, so a
    /// table that already holds their effects would make it apply them twice.
    ///
    /// The result is cached and shared: a repeat request for the same snapshot
    /// generation reuses it instead of re-reading the file on shard 0's pump.
    ///
    /// No offer is built while a checkpoint or an install holds
    /// `checkpoint_lock`: the holder trims the WAL to its own op once that op is
    /// durable, and a peer installing the file it replaces could find its repair
    /// range evicted. A read already in flight refuses for the same reason when
    /// a checkpoint captures or a writer returns from its rename, because both
    /// start a new snapshot generation. So an offer never ships a file that a
    /// checkpoint here has begun to replace. The refusal is transient and ends
    /// with the checkpoint.
    ///
    /// A checkpoint can also start after the offer left, while its requester
    /// still pulls it. The job of that checkpoint then leaves the WAL in place,
    /// see [`Self::run_checkpoint_job`].
    ///
    /// Served below the recovery barrier too, see
    /// [`consensus::is_caught_up_primary_except_barrier`]: everything shipped is at
    /// or below `commit_min`, and the requester may be the only replica left that
    /// can ack the recovered suffix the barrier waits for.
    ///
    /// For the same reason it waits only for this primary's own storage recovery,
    /// not for the recovered head to commit and open the applied frontier.
    ///
    /// # Errors
    /// [`StateTransferUnavailable`] naming why this replica cannot serve.
    pub async fn state_transfer_offer(
        &self,
    ) -> Result<Rc<StateTransferOffer>, StateTransferUnavailable> {
        #[cfg(feature = "simulator")]
        if self.state_transfer_offers_refused.get() {
            return Err(StateTransferUnavailable::SnapshotReplaced);
        }
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(StateTransferUnavailable::NoCoordinator)?;
        if consensus.is_storage_recovering() || !is_caught_up_primary_except_barrier(consensus) {
            return Err(StateTransferUnavailable::NotCaughtUpPrimary);
        }
        let coordinator = self
            .coordinator
            .as_ref()
            .ok_or(StateTransferUnavailable::NoCoordinator)?;
        if self.checkpoint_running() {
            return Err(StateTransferUnavailable::SnapshotReplaced);
        }
        if let Some(cached) = self.transfer_offer_cache.borrow().as_ref() {
            return Ok(Rc::clone(cached));
        }
        let path = coordinator.snapshot_path();
        let generation = self.snapshot_generation.get();
        let read = coordinator.io.read(&path).await;
        // A move of the generation is checked after every await and ahead of
        // what the await returned: a file that a checkpoint removed must read
        // as a replacement, not as damage.
        if self.snapshot_generation.get() != generation {
            return Err(StateTransferUnavailable::SnapshotReplaced);
        }
        let mut root = read.map_err(|source| {
            if source.kind() == io::ErrorKind::NotFound {
                StateTransferUnavailable::NoSnapshot
            } else {
                StateTransferUnavailable::SnapshotUnreadable(source.into())
            }
        })?;
        let (payload, checksum) =
            split_trailer(&root).map_err(StateTransferUnavailable::SnapshotUnreadable)?;
        let segments = self.offer_segments(coordinator, consensus.replica(), payload, checksum)?;
        // The op still comes from the file, and only its leading fields are
        // read. A full decode stalls shard 0 for as long as the catalog is
        // large, and only a writer bug produces a payload with a valid trailer
        // that does not decode. Each receiver decodes the whole snapshot at the
        // start of `install_state_transfer`, before it moves any state, and
        // refuses it there.
        let snapshot_seq =
            peek_sequence_number(payload).map_err(StateTransferUnavailable::SnapshotUnreadable)?;
        let payload_len = payload.len();
        root.truncate(payload_len);
        let snapshot_artifact = (
            verified_artifact(
                consensus::artifact_kind::METADATA_SNAPSHOT,
                snapshot_seq,
                &root,
                checksum,
            ),
            Rc::new(root),
        );
        let segment_artifacts = self
            .offer_segment_artifacts(
                coordinator,
                consensus.replica(),
                &path,
                &segments,
                generation,
            )
            .await?;
        // Every await is behind this point, so the frontiers below are one read.
        if !is_caught_up_primary_except_barrier(consensus) {
            return Err(StateTransferUnavailable::NotCaughtUpPrimary);
        }

        let commit_op = consensus.commit_min();
        let table = self.client_table_at(commit_op)?;
        let table_artifact = (
            consensus::StateArtifact::for_bytes(
                consensus::artifact_kind::CLIENT_TABLE,
                commit_op,
                &table,
            ),
            Rc::new(table),
        );
        let fixed_artifacts: [_; OFFER_FIXED_ARTIFACTS] = [snapshot_artifact, table_artifact];
        let new_offer = Rc::new(StateTransferOffer {
            commit_op,
            snapshot_seq,
            artifacts: fixed_artifacts
                .into_iter()
                .chain(segment_artifacts)
                .collect(),
        });
        // The root and the listed files passed this limit ahead of the reads
        // of the files. A receiver counts the client table too, and only here
        // is its length known.
        refuse_bytes_past_receiver_limit(
            consensus.replica(),
            new_offer.total_len(),
            consensus::state_manifest::METADATA_MANIFEST_TOTAL_LEN_MAX,
            OFFER_BYTES_PAST_LIMIT,
        )?;
        *self.transfer_offer_cache.borrow_mut() = Some(Rc::clone(&new_offer));
        let mut served = self.served_offers.borrow_mut();
        served.retain(|offer| offer.strong_count() > 0);
        served.push(Rc::downgrade(&new_offer));
        drop(served);
        Ok(new_offer)
    }

    /// The encoded client table at `commit_op`, the applied op, for
    /// [`Self::state_transfer_offer`]. While an install leaves the live table
    /// ahead of it, the replay table that the commit walk advances is the
    /// table at that op.
    fn client_table_at(&self, commit_op: u64) -> Result<Vec<u8>, StateTransferUnavailable> {
        if commit_op < self.client_table_frontier.get() {
            let replay = self.replay_client_table.borrow();
            let table = replay
                .as_ref()
                .ok_or(StateTransferUnavailable::NotCaughtUpPrimary)?;
            return Ok(table.borrow().encode());
        }
        Ok(self.client_table.borrow().encode())
    }

    /// The segment files that a state transfer offer ships with the root
    /// whose payload is `payload`, for [`Self::state_transfer_offer`]. Refuses
    /// a list that a state manifest or a receiver cannot take, ahead of every
    /// read of a listed file.
    fn offer_segments(
        &self,
        coordinator: &SnapshotCoordinator<M>,
        replica_id: u8,
        payload: &[u8],
        checksum: u128,
    ) -> Result<Vec<StreamSegmentRef>, StateTransferUnavailable> {
        // The recorded list is the list of this file only when the file is the
        // recorded root. The writer renames before it persists the directory,
        // so a failure of that last step leaves a newer root on disk with the
        // record stale. That root goes out with the list that it holds. Its
        // files are on disk: while the root on disk is unknown, no segment
        // file that it can list is removed. Only this state pays for a full
        // decode of the root. It is rare, and a refusal would last until the
        // next root write, which a quiet group never makes.
        //
        // A write in flight sets the flag too, and its root is not yet the
        // state of this replica. So that root stays refused while a holder of
        // `checkpoint_lock` runs.
        let segments = if checksum == coordinator.last_checkpoint().1 {
            coordinator.checkpoint_segments.borrow().clone()
        } else if coordinator.root_on_disk_unknown.get() && !self.checkpoint_running() {
            MetadataSnapshot::decode_root(payload)
                .map_err(StateTransferUnavailable::SnapshotUnreadable)?
                .streams
                .map_or_default(|streams| streams.segments)
        } else {
            return Err(StateTransferUnavailable::SnapshotReplaced);
        };
        // The manifest encoder panics past its entry limit.
        if segments.len() > OFFER_SEGMENTS_MAX {
            return Err(StateTransferUnavailable::SnapshotUnreadable(
                SnapshotError::InvalidState(
                    "a root lists more segment files than a state transfer can ship",
                ),
            ));
        }
        // Ahead of every read of a listed file: a list past a receiver limit
        // would be read and cached whole for an offer that no replica takes.
        // The root is read by now, so it counts toward the total.
        let (largest_listed, listed_bytes) = segments
            .iter()
            .map(|segment| segment.len.saturating_sub(SNAPSHOT_TRAILER_LEN as u64))
            .fold((0u64, 0u64), |(largest, total), payload_len| {
                (largest.max(payload_len), total.saturating_add(payload_len))
            });
        refuse_bytes_past_receiver_limit(
            replica_id,
            largest_listed,
            consensus::state_manifest::METADATA_ARTIFACT_LEN_MAX,
            "a root lists a segment file larger than a state transfer receiver takes",
        )?;
        refuse_bytes_past_receiver_limit(
            replica_id,
            listed_bytes.saturating_add(payload.len() as u64),
            consensus::state_manifest::METADATA_MANIFEST_TOTAL_LEN_MAX,
            OFFER_BYTES_PAST_LIMIT,
        )?;
        Ok(segments)
    }

    /// Read each file of `segments`, the list of the root at `root_path`, and
    /// return the manifest entry and the payload of each, in list order. Each
    /// file is hashed in steps, see [`listed_segment_payload_in_steps`], so a
    /// stall follows from the step and not from the size of the file.
    ///
    /// # Errors
    /// [`StateTransferUnavailable::SnapshotReplaced`] once the snapshot
    /// generation is not `generation`, which is checked after every await.
    /// [`StateTransferUnavailable::SnapshotUnreadable`] for a file that does
    /// not read or is not the listed file. An error line names that file, and
    /// `coordinator` records it, so the root of the next checkpoint lists
    /// none of the old files. A read that failed with a passing error is not
    /// recorded, see [`is_passing_read_error`].
    async fn offer_segment_artifacts(
        &self,
        coordinator: &SnapshotCoordinator<M>,
        replica_id: u8,
        root_path: &Path,
        segments: &[StreamSegmentRef],
        generation: u64,
    ) -> Result<Vec<(consensus::StateArtifact, Rc<Vec<u8>>)>, StateTransferUnavailable> {
        let io = &coordinator.io;
        let mut artifacts = Vec::with_capacity(segments.len());
        for segment in segments {
            let path = root_path.with_file_name(segment.file_name());
            let read = io.read(&path).await;
            if self.snapshot_generation.get() != generation {
                return Err(StateTransferUnavailable::SnapshotReplaced);
            }
            let unreadable = |error: SnapshotError| {
                if !is_passing_read_error(&error) {
                    coordinator.listed_segment_unreadable.set(true);
                }
                error!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id,
                    path = %path.display(),
                    %error,
                    "a listed segment file is unreadable, so the state transfer offer was refused"
                );
                StateTransferUnavailable::SnapshotUnreadable(error)
            };
            let mut file = read.map_err(|source| unreadable(source.into()))?;
            let hashed = listed_segment_payload_in_steps(&file, segment, io, SNAPSHOT_CHUNK_BYTES)
                .await
                .map(<[u8]>::len);
            // The hash yields. A file of a list that was replaced in a yield
            // must read as a replacement, not as damage.
            if self.snapshot_generation.get() != generation {
                return Err(StateTransferUnavailable::SnapshotReplaced);
            }
            let payload_len = hashed.map_err(unreadable)?;
            file.truncate(payload_len);
            artifacts.push((
                verified_artifact(
                    consensus::artifact_kind::METADATA_STREAM_SEGMENT,
                    segment.id,
                    &file,
                    segment.checksum,
                ),
                Rc::new(file),
            ));
            io.yield_between_chunks().await;
            if self.snapshot_generation.get() != generation {
                return Err(StateTransferUnavailable::SnapshotReplaced);
            }
        }
        Ok(artifacts)
    }

    /// Force every subsequent offer to return
    /// [`StateTransferUnavailable::SnapshotReplaced`] without a snapshot read.
    #[cfg(feature = "simulator")]
    pub fn refuse_state_transfer_offers(&self) {
        self.state_transfer_offers_refused.set(true);
    }

    /// Whether the WAL here can hold the tail of a state transfer: every op
    /// above the journal floor that the install leaves, up to `table_frontier`.
    ///
    /// No checkpoint is captured below the frontier of a transferred client
    /// table, so the floor stays until the commit walk reaches that frontier,
    /// and an append refuses a slot whose op is above the floor. A replica with
    /// a longer tail stops below the frontier for good. The floor moves to
    /// `snapshot_seq` when the snapshot is ahead of `commit_min`. It stays when
    /// only the table installs.
    ///
    /// # Errors
    /// [`SnapshotError::TransferTailExceedsJournal`], which names
    /// `metadata.journal_slots`.
    pub fn verify_state_transfer_tail(
        &self,
        snapshot_seq: u64,
        table_frontier: u64,
    ) -> Result<(), SnapshotError> {
        let (Some(consensus), Some(journal)) = (self.consensus.as_ref(), self.journal.as_ref())
        else {
            return Ok(());
        };
        let journal = journal.handle();
        let Some(journal_slots) = journal.slot_count() else {
            return Ok(());
        };
        let mut floor = journal.snapshot_op();
        if snapshot_seq > consensus.commit_min() {
            floor = floor.max(snapshot_seq);
        }
        let tail = table_frontier.saturating_sub(floor);
        if tail > journal_slots as u64 {
            return Err(SnapshotError::TransferTailExceedsJournal {
                tail,
                journal_slots,
            });
        }
        Ok(())
    }

    /// Install a fetched state transfer without rewinding either the state
    /// machine or client table, then let tail repair continue above the local
    /// applied frontier.
    ///
    /// Ordering: persist FIRST (a crash mid-install must reboot from the
    /// transferred state, not the pre-transfer one), then the WAL truncate, then
    /// the in-place STM restore (readers observe it on their next read), then the
    /// table + frontier, then commit bookkeeping.
    ///
    /// The partition plane is deliberately untouched: partitions load
    /// whatever their disks hold at boot and repair through their own
    /// consensus groups. Topology changes the snapshot carries below the
    /// receiver's old frontier (topics created/deleted while it was down)
    /// fire no commit notifier -- convergence rests on the partition
    /// reconciler, whose next tick finds that the restore broke its change
    /// feed and checks every partition against the committed STM.
    ///
    /// `segment_payloads` are the payloads of the segment files that the
    /// snapshot lists, in list order. They are empty for a snapshot that holds
    /// its streams inline. The install writes each to a new local file and
    /// then a root that lists those files. It never writes to a file that the
    /// local root lists. It removes a file only when no root that can be on
    /// disk lists it.
    ///
    /// `donor_view` is the view in the accepted `StateTransferTarget` reply
    /// when the donor answered, at or above the view that committed
    /// `commit_op`, or `u32::MAX` for a donor of a newer configuration epoch,
    /// whose views no local log can match.
    ///
    /// Returns an [`InstallOutcome`]: the installed frontier, plus whether
    /// the transferred checkpoint's pairing reached the durable superblock.
    ///
    /// # Errors
    /// [`SnapshotError`] when the snapshot bytes do not decode, the segment
    /// payloads are not the ones that the snapshot lists, the tail does not
    /// fit the WAL (see [`Self::verify_state_transfer_tail`]), the persist
    /// fails, or the in-place restore is rejected. An `Err` leaves the state
    /// machine, client table and frontiers as they were. The snapshot file, the
    /// superblock record, the WAL entries that the install drops and the log
    /// head can already have moved, each in an order a restart recovers from.
    /// A failed install removes no segment file that a root lists or can list.
    /// It removes the files that it wrote, unless the root on disk can be one
    /// that lists them.
    ///
    /// # Panics
    /// If called on a shard without consensus (state transfer is a shard-0
    /// concern).
    #[expect(
        clippy::expect_used,
        reason = "state transfer runs only on shard 0, and shard 0 always owns the metadata \
                  consensus"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "one ordered sequence of durable steps, each reading the state that the \
                  step before it left"
    )]
    pub async fn install_state_transfer(
        &self,
        snapshot_bytes: &[u8],
        segment_payloads: Vec<Vec<u8>>,
        client_table: ClientTable,
        table_frontier: u64,
        commit_op: u64,
        donor_view: u32,
    ) -> Result<InstallOutcome, SnapshotError>
    where
        M: RestoreSnapshotInPlace<MetadataSnapshot>,
    {
        let consensus = self
            .consensus
            .as_ref()
            .expect("install_state_transfer: consensus only exists on shard 0");

        let mut snapshot = self
            .decode_transferred_snapshot(snapshot_bytes, &segment_payloads)
            .await?;
        let snapshot_seq = snapshot.sequence_number();

        // The descriptor gate checked the frontier that the manifest declares
        // for the snapshot, not the op of the decoded snapshot. Refuse rather
        // than install, which drops the caller back to journal repair with the
        // local state untouched.
        verify_state_transfer_manifest(snapshot_seq, commit_op, table_frontier)?;

        // Checkpoints are node-local, so a healthy serving primary can offer
        // a snapshot BEHIND this replica's own applied frontier (each node
        // snapshots at its own watermark; a backup checkpoints an op or two
        // below the primary it later replaces). Restoring such a snapshot
        // would rewind the STM below `commit_min` with no way back: the
        // commit walk never revisits ops it already counted as applied, so
        // the rewound-over effects would be lost until the next transfer.
        // Keep the local STM (it is a superset) and let tail repair cover
        // `(commit_min, commit_op]`. The table is checked separately below:
        // a cached offer can also lag the local table's committed protection.
        // Preliminary read, only to decide whether the gates are needed; the
        // binding decision is re-derived under them below.
        let needs_install_gates = snapshot_seq > consensus.commit_min();

        // Serialize the whole install against a concurrent checkpoint and every
        // other WAL writer, in the documented lock order (`journal_gate`,
        // `checkpoint_lock`, `superblock_lock`), so none of them can deadlock
        // against it. `journal_gate` covers the WAL truncate, the boundary removal
        // and the floor move below: an append landing inside one of those rewrites
        // is lost from the WAL, and a checkpoint trim fails one of them as busy.
        //
        // Both do the same pair of steps -- rewrite `snapshot.bin`, record
        // `(checkpoint_op, checksum)` -- and a checkpoint, inline or as a job,
        // holds `checkpoint_lock` across BOTH while taking `superblock_lock` only
        // around the pairing write. `superblock_lock` alone therefore
        // serializes nothing against the checkpoint's file rewrite: interleave
        // them and the file comes from one while the durable pairing describes
        // the other, which is exactly the torn pairing the superblock exists to
        // detect (a crash inside that window refuses boot with
        // `CheckpointChecksumMismatch`). Checkpoints run on spawned tasks, so a
        // prepare that passed preflight before the transfer armed can drive one
        // during this install's superblock await -- a transferring replica
        // withholds acks, but "should not be committing" is not an invariant
        // this path can rest on.
        //
        // `write_superblock` takes no lock of its own.
        let _install_gates = if needs_install_gates {
            let journal_writes = self.journal_gate.acquire().await;
            let checkpoint = self.checkpoint_lock.acquire().await;
            let superblock = if self.superblock.is_some() {
                Some(self.superblock_lock.acquire().await)
            } else {
                None
            };
            Some((journal_writes, checkpoint, superblock))
        } else {
            None
        };

        // The gate waits above suspend this task while commits -- and whole
        // checkpoints -- run, so the preliminary read is stale once the locks
        // are held. `commit_min` is monotonic, so the only possible flip is
        // ahead -> not-ahead, landing in the table-only arm below; deciding on
        // the stale value instead would overwrite a newer checkpoint's
        // snapshot.bin, regress its pairing, and rewind the STM below the
        // applied frontier -- then panic on `set_commit_floor`'s anti-rewind
        // assert with the damage already durable.
        let mut local_applied = consensus.commit_min();
        let mut snapshot_ahead = snapshot_seq > local_applied;

        // Ahead of every durable step, so a refusal leaves this replica as it was.
        self.verify_state_transfer_tail(snapshot_seq, table_frontier)?;

        let snapshot_table = if snapshot_ahead {
            let table = snapshot
                .snapshot()
                .client_table
                .clone()
                .ok_or(SnapshotError::MissingClientTable)?;
            Some(ClientTable::from_snapshot(table).map_err(SnapshotError::ClientTable)?)
        } else {
            None
        };
        let mut pairing_durable = true;
        if snapshot_ahead {
            if let Some(coordinator) = &self.coordinator {
                self.record_transferred_checkpoint(
                    coordinator,
                    &mut snapshot,
                    snapshot_bytes,
                    segment_payloads,
                    snapshot_seq,
                )
                .await?;
            } else {
                tracing::warn!(
                    target: "metadata::impls::metadata",
                    snapshot_seq,
                    "installing state transfer without a snapshot coordinator; \
                     the transferred state will not survive a further restart"
                );
            }

            // State of a newer epoch at or past the cut out of this node's
            // epoch proves that every view of that epoch lost above the cut,
            // so no view keeps the entries there and no vote can count them.
            let past_cut = donor_view == u32::MAX
                && snapshot.snapshot().streams.as_ref().is_some_and(|streams| {
                    streams
                        .cluster
                        .passed_metadata_cut(consensus.configuration_epoch())
                });
            if past_cut {
                consensus.forget_adopted_view();
                // A primary-elect would start its view from its merge once the
                // install releases the gates, and lead a lost epoch. So would a
                // candidate whose quorum a late vote completes.
                if consensus.forget_lost_view_change() {
                    consensus.begin_view_probe();
                }
            }
            let (truncate_from, remove_boundary) =
                self.wal_truncation(consensus, snapshot_seq, donor_view);

            if !past_cut {
                self.fence_dropped_entries(consensus, snapshot_seq, truncate_from, remove_boundary);
            }
            self.lower_history_binding(consensus, snapshot_seq, truncate_from, remove_boundary);
            let unvouched = self.unvouched_entries(snapshot_seq, truncate_from, remove_boundary);
            pairing_durable = self
                .persist_installed_pairing(
                    consensus,
                    snapshot_seq,
                    commit_op,
                    !unvouched.is_empty(),
                )
                .await?;
            self.drop_unvouched_entries(
                consensus,
                snapshot_seq,
                truncate_from,
                &unvouched,
                pairing_durable,
            )
            .await?;
            leave_lost_view(consensus, donor_view);
            self.lower_dead_head(consensus, snapshot_seq, donor_view);

            // Commits may progress while the snapshot reaches disk. Its bytes remain
            // a valid checkpoint, but must not replace a newer in-memory state.
            local_applied = consensus.commit_min();
            snapshot_ahead = snapshot_seq > local_applied;
            if snapshot_ahead {
                self.restore_transferred_state(&snapshot)?;
            }
        } else {
            tracing::info!(
                target: "metadata::impls::metadata",
                snapshot_seq,
                local_applied,
                "transferred snapshot at or below the local applied frontier; \
                 keeping the local state machine"
            );
        }

        self.stage_replay_client_table(
            snapshot_table,
            snapshot_ahead,
            table_frontier,
            snapshot_seq,
            local_applied,
        )?;

        self.install_transferred_client_table(consensus, client_table, table_frontier);
        if snapshot_ahead {
            self.install_snapshot_floor(consensus, snapshot_seq);
        }
        // The commit walk matches by op, and a log of an older view can hold an
        // entry that the donor's view replaced below `commit_op`. The view this
        // replica adopts next brings a commit point its log is checked against.
        // Until then only the installed state counts as committed.
        let installed_frontier = snapshot_seq.max(local_applied);
        consensus.advance_commit_max(if consensus.log_view() >= donor_view {
            commit_op
        } else {
            installed_frontier
        });

        Ok(InstallOutcome {
            installed_frontier,
            pairing_durable,
        })
    }

    /// Decode a transferred snapshot and fold the payloads of the segment
    /// files that it lists, for [`Self::install_state_transfer`]. Moves no
    /// state.
    async fn decode_transferred_snapshot(
        &self,
        snapshot_bytes: &[u8],
        segment_payloads: &[Vec<u8>],
    ) -> Result<IggySnapshot, SnapshotError> {
        // Refuses a format version this build does not read, ahead of every frontier
        // move below: the bytes come from a peer, so its build picked the shape.
        let mut root = MetadataSnapshot::decode_root(snapshot_bytes)?;
        let segments = root
            .streams
            .as_mut()
            .map_or_default(|streams| std::mem::take(&mut streams.segments));
        if segments.len() != segment_payloads.len() {
            return Err(SnapshotError::InvalidState(
                "a state transfer holds another count of segment payloads than its snapshot lists",
            ));
        }
        let mut segment_counts = SegmentCounts::default();
        if let Some(streams) = &mut root.streams
            && !segments.is_empty()
        {
            let io = self.coordinator.as_ref().map(|coordinator| &coordinator.io);
            (streams.items, segment_counts) =
                fold_segment_payloads(&segments, segment_payloads, io).await?;
        }
        root.validate()?;
        let snapshot = IggySnapshot {
            snapshot: root,
            segments,
            segment_counts,
        };
        let snapshot_seq = snapshot.sequence_number();

        // The one place a snapshot crosses builds, so the only place the release
        // stamp answers a question the local logs cannot.
        tracing::info!(
            target: "metadata::impls::metadata",
            snapshot_seq,
            format_version = snapshot.snapshot().version,
            writer_release = %ProtocolVersion(snapshot.snapshot().writer_release),
            "decoded a transferred metadata snapshot"
        );
        Ok(snapshot)
    }

    /// Write the transferred snapshot as the local root and record its
    /// checkpoint pairing, for [`Self::install_state_transfer`]. A snapshot of
    /// the op of the durable checkpoint keeps the file on disk.
    async fn record_transferred_checkpoint(
        &self,
        coordinator: &SnapshotCoordinator<M>,
        snapshot: &mut IggySnapshot,
        snapshot_bytes: &[u8],
        segment_payloads: Vec<Vec<u8>>,
        snapshot_seq: u64,
    ) -> Result<(), SnapshotError> {
        // The transferred snapshot REPLACES the one the superblock's
        // `(checkpoint_op, checksum)` pairing describes, so the pairing has
        // to move with it. Left stale it does not refuse boot -- the
        // `checkpoint_op < snapshot_op` arm of `verify_checkpoint_pairing`
        // reads it as a lagging local checkpoint and accepts -- which is
        // worse than a refusal: the recorded checksum belongs to a snapshot
        // that no longer exists, so a torn or corrupt transferred snapshot
        // stops being detectable until some later local checkpoint happens
        // to rewrite the pairing.
        //
        // The checksum below is always taken over the bytes that reach the
        // root file, so the pairing provably describes it. A snapshot that
        // holds its streams inline is written as the received bytes, never
        // as a re-encode of the decoded snapshot. A snapshot that lists
        // segment files is encoded again, because its root must list the
        // local files. The checksum is then that of the new bytes.
        // A failed earlier install can leave the durable checkpoint ahead
        // of the STM. Replacing it with an older snapshot would make a
        // crash before the next superblock write refuse recovery.
        let checkpoint_op = coordinator.last_checkpoint().0;
        if snapshot_seq < checkpoint_op {
            return Err(SnapshotError::InvalidState(
                "state transfer snapshot is older than the durable checkpoint",
            ));
        }
        // Nor may another snapshot of the durable checkpoint's op replace
        // it: a superblock write may pair it on disk, also a write that
        // reported an error, and another primary stamps its own
        // `created_at`, so another checksum. The replicated state of one op
        // is the same on every replica, so the file and its pairing stay,
        // and the restore below still reads the received bytes.
        // The change log is node-local, so the two snapshots can differ
        // in its depth. A restart then loads the kept one, and a reader
        // below its floor rebuilds from current state.
        if snapshot_seq == checkpoint_op {
            tracing::info!(
                target: "metadata::impls::metadata",
                checkpoint_op,
                "state transfer kept the durable snapshot of its op"
            );
        } else {
            let written = if snapshot.segments.is_empty() {
                coordinator
                    .write_root(
                        snapshot_seq,
                        snapshot.snapshot().version,
                        snapshot_bytes.to_vec(),
                        Vec::new(),
                        SegmentCounts::default(),
                    )
                    .await
            } else {
                coordinator
                    .write_segmented_snapshot(snapshot, segment_payloads)
                    .await
            };
            // The recorded root lists only files that this install
            // wrote, so no file that a reader met is listed.
            if written.is_ok() {
                coordinator.listed_segment_unreadable.set(false);
            }
            // Also on an error, which can come after the rename.
            self.clear_state_transfer_offer_cache();
            // Also on an error. The files that this install wrote then
            // go at once, unless the root on disk can list them.
            coordinator.remove_leftover_segments().await;
            let _: WrittenFile = written?;
            tracing::info!(
                target: "metadata::impls::metadata",
                checkpoint_op = snapshot_seq,
                "state transfer recorded its checkpoint pairing"
            );
        }
        if self.superblock.is_none() {
            coordinator.superblock_checkpoint_op.set(snapshot_seq);
        }
        Ok(())
    }

    /// The WAL range that an install of the snapshot at `snapshot_seq` drops,
    /// for [`Self::install_state_transfer`]: the first op above the snapshot
    /// that the installed view does not vouch for, and whether the entry at
    /// the snapshot op itself goes.
    ///
    /// A log of a view older than `donor_view` does not vouch for its own
    /// entries above its commit point from the snapshot op up: the donor's
    /// view can have committed other prepares there. The view that this
    /// replica adopts next checks only the ops above its commit point, and the
    /// install moves that point to the snapshot op, so a replaced entry there
    /// would stay and contradict every repair of the op above it. A dead
    /// suffix above it would keep the log head above the commit point, and a
    /// voter enters a new configuration only from a head at its commit point.
    ///
    /// Its entries up to `commit_max` stay whatever the donor's view. A proven
    /// log holds the committed entry at each of those ops, the rule that the
    /// commit walk applies them by: a view change merge that raises
    /// `commit_max` above what the log's own view committed reopens the proof
    /// until its entries chain to the merged head. So every later view holds
    /// them, and this replica can be one of the quorum that stored them. Its
    /// vote reports only the entries that it keeps, and a `donor_view` can be
    /// the view of a donor whose view change never finished.
    fn wal_truncation(
        &self,
        consensus: &VsrConsensus<B>,
        snapshot_seq: u64,
        donor_view: u32,
    ) -> (u64, bool) {
        self.journal
            .as_ref()
            .map_or((snapshot_seq + 1, false), |journal| {
                let journal = journal.handle();
                let head = journal.last_op().unwrap_or(snapshot_seq).max(snapshot_seq);
                let pending = consensus
                    .pending_view_log()
                    .or_else(|| consensus.adopted_view_log());
                // Whatever the status: a replica that waits for the next view to
                // start still votes with the log of its own `log_view`.
                let log_proven = !consensus.view_log_unproven() && consensus.history_certified();
                let log_current = consensus.log_view() >= donor_view;
                let commit_max = consensus.commit_max();
                let named_by_view = |header: &PrepareHeader| {
                    pending.as_ref().is_some_and(|pending| {
                        pending
                            .headers
                            .iter()
                            .chain(pending.committed_elsewhere.iter())
                            .any(|named| named.op == header.op && named.checksum == header.checksum)
                    })
                };
                let is_vouched = |header: &PrepareHeader| {
                    header.checksum != CHECKSUM_UNSEALED
                        && header.op <= consensus.sequencer().current_sequence()
                        && ((log_proven && (log_current || header.op <= commit_max))
                            || named_by_view(header))
                };
                let remove_boundary = usize::try_from(snapshot_seq)
                    .ok()
                    .and_then(|slot| journal.header(slot))
                    .is_some_and(|header| !is_vouched(&header));
                let truncate_from = (snapshot_seq + 1..=head)
                    .find(|op| {
                        usize::try_from(*op)
                            .ok()
                            .and_then(|slot| journal.header(slot))
                            .is_some_and(|header| !is_vouched(&header))
                    })
                    .unwrap_or_else(|| head.saturating_add(1));
                if remove_boundary && truncate_from == snapshot_seq + 1 {
                    (snapshot_seq, false)
                } else {
                    (truncate_from, remove_boundary)
                }
            })
    }

    /// The WAL entries that the install of the snapshot at `snapshot_seq`
    /// removes from the range that [`Self::wal_truncation`] returned, for
    /// [`Self::install_state_transfer`].
    fn unvouched_entries(
        &self,
        snapshot_seq: u64,
        truncate_from: u64,
        remove_boundary: bool,
    ) -> Vec<u64> {
        self.journal.as_ref().map_or_else(Vec::new, |journal| {
            let journal = journal.handle();
            let held = |op: &u64| {
                usize::try_from(*op)
                    .ok()
                    .and_then(|slot| journal.header(slot))
                    .is_some()
            };
            // The checkpoint replaces an unvouched boundary, but a separately
            // vouched suffix may contain the last copy of a committed entry.
            (truncate_from..=journal.last_op().unwrap_or(0))
                .chain((remove_boundary && snapshot_seq < truncate_from).then_some(snapshot_seq))
                .filter(held)
                .collect()
        })
    }

    /// Begin storage recovery when the install drops an entry above the commit
    /// point, for [`Self::install_state_transfer`]. This replica may have acked
    /// that entry, so its `DoViewChange` must not count toward dropping it.
    fn fence_dropped_entries(
        &self,
        consensus: &VsrConsensus<B>,
        snapshot_seq: u64,
        truncate_from: u64,
        remove_boundary: bool,
    ) {
        let commit_max = consensus.commit_max();
        let head = self
            .journal
            .as_ref()
            .and_then(|journal| journal.handle().last_op())
            .unwrap_or(0);
        if (head >= truncate_from && head > commit_max)
            || (remove_boundary && snapshot_seq > commit_max)
        {
            consensus.begin_storage_recovery();
        }
    }

    /// Move the binding of the history certificate to the highest WAL entry
    /// that the install keeps, for [`Self::install_state_transfer`].
    fn lower_history_binding(
        &self,
        consensus: &VsrConsensus<B>,
        snapshot_seq: u64,
        truncate_from: u64,
        remove_boundary: bool,
    ) {
        // The truncate below can remove the entry the history certificate is
        // bound to, so the binding moves to the highest entry it keeps and
        // reaches the superblock first, in one record with the pairing above.
        // Bound to an entry rather than to the snapshot alone: without a
        // coordinator the record pairs no checkpoint, and only the entry's
        // checksum proves the binding after a restart.
        if let Some(journal) = &self.journal {
            let (mut bound_op, mut bound_checksum) =
                metadata_wal_head(journal.handle(), truncate_from);
            if remove_boundary && bound_op == snapshot_seq {
                (bound_op, bound_checksum) = metadata_wal_head(journal.handle(), snapshot_seq);
            }
            consensus.lower_history_certificate(truncate_from, bound_op, bound_checksum);
            if remove_boundary
                && consensus
                    .history_certificate()
                    .is_some_and(|certificate| certificate.op == snapshot_seq)
            {
                let (op, checksum) = metadata_wal_head(journal.handle(), snapshot_seq);
                consensus.lower_history_certificate(snapshot_seq, op, checksum);
            }
        }
    }

    /// Write the superblock record of an install, for
    /// [`Self::install_state_transfer`]. Returns whether the pairing reached
    /// the superblock, `true` without one. `drops_entries` says whether the
    /// install removes a WAL entry above the snapshot op or at it.
    async fn persist_installed_pairing(
        &self,
        consensus: &VsrConsensus<B>,
        snapshot_seq: u64,
        commit_op: u64,
        drops_entries: bool,
    ) -> Result<bool, SnapshotError> {
        let mut pairing_durable = true;
        if let Some(superblock) = self.superblock.as_ref() {
            // Already under `_install_gates`, acquired above; re-acquiring here
            // would deadlock on the same non-reentrant gate.
            pairing_durable = self.write_superblock(consensus, superblock.as_ref()).await;
            // A failed write is only DEGRADED while the durable binding survives
            // the truncate and no dropped entry needs the recovery record: the
            // snapshot on disk is the one the recorded pairing names or a newer
            // one, and `verify_checkpoint_pairing` accepts both. A view that is
            // not durable counts too when the rewrite drops an entry, since a
            // restart would resume the recorded view over the dropped head.
            // Every accepted `StartView` leaves one, so an install that drops
            // nothing still completes degraded.
            if !pairing_durable {
                if consensus.history_certificate_needs_persist()
                    || consensus.storage_recovering_needs_persist()
                    || (drops_entries && consensus.adopted_view_needs_persist())
                {
                    return Err(SnapshotError::TransferSuperblockNotDurable { snapshot_seq });
                }
                tracing::error!(
                    target: "metadata::impls::metadata",
                    snapshot_seq,
                    commit_op,
                    "state transfer superblock write failed; the transferred \
                     checkpoint is not durable yet"
                );
                // A quiet group commits nothing that would capture a new
                // checkpoint, so the retry of a forced job is the only write
                // left that pairs this one, and it retries only a pending one.
                if let Some(coordinator) = &self.coordinator {
                    coordinator.checkpoint_pending.set(true);
                }
            }
        }
        Ok(pairing_durable)
    }

    /// Drop the `unvouched` WAL entries, which the installed view does not
    /// vouch for, and in the same rewrite the entries below the snapshot op
    /// when a durable pairing replaces them, for
    /// [`Self::install_state_transfer`].
    async fn drop_unvouched_entries(
        &self,
        consensus: &VsrConsensus<B>,
        snapshot_seq: u64,
        truncate_from: u64,
        unvouched: &[u64],
        pairing_durable: bool,
    ) -> Result<(), SnapshotError> {
        if let Some(journal) = &self.journal {
            let journal = journal.handle();
            let wal_head = journal.last_op().unwrap_or(0);
            // An acknowledged entry may be committed above the offered checkpoint.
            // Keep the prefix whose identities the installed view proves, or a
            // later DoViewChange could falsely nack it. The commit walk matches
            // by op, so the first unvouched entry and everything above still go
            // before the snapshot advances its floor. Appends are excluded while
            // transferring, and the lowered binding is already durable above.
            // A rewrite reads back every entry that it keeps, so one damaged
            // entry that the checkpoint replaces would fail each install and
            // each later rewrite until a checkpoint drains it. A durable
            // pairing restores the state below the snapshot op without them,
            // also when nothing above it goes, and without a coordinator only
            // the WAL can.
            let replaced_below =
                if pairing_durable && self.coordinator.is_some() && self.superblock.is_some() {
                    snapshot_seq.min(wal_head.saturating_add(1))
                } else {
                    0
                };
            // An earlier install that paired no checkpoint moved the floor
            // without draining, so the entries below the floor go too.
            let doomed: Vec<u64> = journal
                .ops_below(replaced_below)
                .into_iter()
                .chain(unvouched.iter().copied())
                .collect();
            if doomed.is_empty() {
                return Ok(());
            }
            #[cfg(test)]
            checkpoint_boundary(CheckpointBoundary::TransferPaired)?;
            let removed = match journal.remove_ops(&doomed).await {
                Ok(removed) => removed,
                Err(error) if journal.poison_reason().is_none() => {
                    rewrite_around_unreadable(journal, snapshot_seq, doomed, unvouched, error)
                        .await?
                }
                Err(error) => return Err(SnapshotError::Io(error)),
            };
            if removed > 0 {
                // The DVC snapshot's head and commit point do not move when
                // entries are removed under them; left stale it would advertise
                // headers this replica can no longer serve.
                consensus.note_journal_mutation();
            }
            let dropped = unvouched.len();
            if dropped > 0 {
                tracing::warn!(
                    target: "metadata::impls::metadata",
                    snapshot_seq,
                    truncate_from,
                    removed = dropped,
                    "state transfer dropped {dropped} unvouched journal entries"
                );
            }
        }
        Ok(())
    }

    /// Move the log head down to the highest entry that an install kept of a
    /// log older than the donor's, for [`Self::install_state_transfer`]. The
    /// floor move only raises it, and a voter enters a new configuration only
    /// from a head at its commit point. The op below the first dropped entry
    /// can be a gap. The snapshot op and a head that the view being adopted
    /// names are lower bounds. [`leave_lost_view`] emptied the pipeline of
    /// such a log.
    fn lower_dead_head(&self, consensus: &VsrConsensus<B>, snapshot_seq: u64, donor_view: u32) {
        let Some(journal) = &self.journal else {
            return;
        };
        if consensus.log_view() >= donor_view {
            return;
        }
        let sequence = consensus.sequencer().current_sequence();
        let kept_head = journal.handle().last_op().unwrap_or(0).max(snapshot_seq);
        if sequence <= kept_head {
            return;
        }
        let named_max = |log: &MergedLog| log.headers.iter().map(|header| header.op).max();
        let named_head = consensus
            .with_pending_view_log(named_max)
            .unwrap_or_else(|| consensus.adopted_view_log().and_then(|log| named_max(&log)))
            .unwrap_or(0);
        let head = kept_head.max(named_head);
        if sequence <= head {
            return;
        }
        consensus.sequencer().set_sequence(head);
        if let Some(header) = usize::try_from(head)
            .ok()
            .and_then(|slot| journal.handle().header(slot))
        {
            consensus.set_last_prepare_checksum(header.checksum);
        }
    }

    /// Restore the state machines and the change log from a transferred
    /// snapshot, for [`Self::install_state_transfer`].
    fn restore_transferred_state(&self, snapshot: &IggySnapshot) -> Result<(), SnapshotError>
    where
        M: RestoreSnapshotInPlace<MetadataSnapshot>,
    {
        let capacities = self.change_log.capacities().map_err(|_| {
            SnapshotError::InvalidState("change log restore reached a read-only view")
        })?;
        let change_log = snapshot.snapshot().change_log.restore(capacities)?;
        self.mux_stm
            .restore_snapshot_in_place(snapshot.snapshot())?;
        // Replaced with the state machines and before the frontier
        // jumps. The kept WAL suffix appends through the commit walk.
        self.change_log.restore(change_log).map_err(|_| {
            SnapshotError::InvalidState("change log restore reached a read-only view")
        })?;
        // The restored partitions came without their prepares, and this replica
        // can lead before it journals another create.
        self.allocator.observe(
            self.mux_stm
                .streams()
                .highest_committed_consensus_group_id(),
        );
        Ok(())
    }

    /// Stage the client table that the commit walk replays the WAL suffix
    /// into, for [`Self::install_state_transfer`].
    fn stage_replay_client_table(
        &self,
        snapshot_table: Option<ClientTable>,
        snapshot_ahead: bool,
        table_frontier: u64,
        snapshot_seq: u64,
        local_applied: u64,
    ) -> Result<(), SnapshotError> {
        let protection_frontier = table_frontier.max(self.client_table_frontier.get());
        let replay_table = if snapshot_ahead && protection_frontier > snapshot_seq {
            snapshot_table
        } else if !snapshot_ahead
            && table_frontier > local_applied
            && self.replay_client_table.borrow().is_none()
        {
            let local_table = self.client_table.borrow();
            Some(if local_table.capacity_committed() {
                ClientTable::from_snapshot(local_table.to_snapshot())
                    .map_err(SnapshotError::ClientTable)?
            } else {
                ClientTable::new(local_table.capacity())
            })
        } else {
            None
        };
        if snapshot_ahead || replay_table.is_some() {
            *self.replay_client_table.borrow_mut() = replay_table.map(RefCell::new);
        }
        Ok(())
    }

    /// Take the transferred client table unless the local one is ahead of
    /// it, for [`Self::install_state_transfer`].
    fn install_transferred_client_table(
        &self,
        consensus: &VsrConsensus<B>,
        client_table: ClientTable,
        table_frontier: u64,
    ) {
        // Commits can advance while the install awaits. A prior transfer may
        // also have installed a table ahead of the local state machine.
        let local_table_frontier = consensus.commit_min().max(self.client_table_frontier.get());
        if table_frontier >= local_table_frontier {
            let configured_capacity = self.client_table.borrow().capacity();
            if client_table.capacity_committed() && configured_capacity != client_table.capacity() {
                warn!(
                    target: "metadata::impls::metadata",
                    configured_capacity,
                    committed_capacity = client_table.capacity(),
                    "metadata retry capacity is fixed by committed state; ignoring local configuration"
                );
            }
            *self.client_table.borrow_mut() = client_table;
            self.client_table_frontier.set(table_frontier);
        } else {
            tracing::info!(
                target: "metadata::impls::metadata",
                table_frontier,
                local_table_frontier,
                "transferred client table below the local table frontier; keeping the local client table"
            );
        }
    }

    /// Move the WAL floor, the commit floor and the applied frontier to the
    /// installed snapshot, for [`Self::install_state_transfer`].
    fn install_snapshot_floor(&self, consensus: &VsrConsensus<B>, snapshot_seq: u64) {
        self.applied_frontier
            .record_recovery_revision(self.mux_stm.streams().read(|inner| inner.revision));
        // Entries at or below the installed floor are superseded by the
        // snapshot; without this the journal's wrap-eviction assert trips
        // on pre-transfer residents the next time slots recycle.
        if let Some(journal) = &self.journal {
            let handle = journal.handle();
            if snapshot_seq > handle.snapshot_op() {
                handle.set_snapshot_op(snapshot_seq);
            }
        }

        // The snapshot IS ops `..=snapshot_seq` applied: jump the applied
        // frontier (this is the op-jump the tail repair resumes from) and
        // let the announced commit point pull the walk target forward.
        // The walk matches WAL entries by op number alone, so every retained
        // entry above the floor must be vouched for by the installed view.
        consensus.set_commit_floor(snapshot_seq);
        if snapshot_seq > consensus.sequencer().current_sequence() {
            consensus.sequencer().set_sequence(snapshot_seq);
        }
        // A prepare at or below the floor committed or lost before the
        // snapshot, so nothing is left to replicate. Kept, it would never
        // drain, and a node must drain its pipeline to enter a newer epoch.
        while consensus.with_pipeline(|pipeline| {
            pipeline
                .head()
                .is_some_and(|entry| entry.header.op <= snapshot_seq)
        }) {
            let _: Option<PipelineEntry> = consensus.pop_committed_prepare();
        }
        self.advance_applied_frontier(snapshot_seq);
        self.refresh_applied_settled_primary_hint();
    }
}

impl<B, J, S, M, SB> IggyMetadata<VsrConsensus<B>, J, S, M, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    /// Remove the WAL entry at or below the snapshot floor that `above`, the
    /// prepare one op up, does not chain to, and say whether one stays.
    ///
    /// An install writes its superblock record before it cuts the WAL, so a
    /// stop or a failed rewrite between the two keeps the entry that its
    /// checkpoint replaced, and a restart has no record that tells that entry
    /// from a correct one. The checkpoint holds the state at that op, so only
    /// the chain of the log needs the entry. `above` is a prepare that the
    /// primary of the current view sent, before any quorum stored it, or one
    /// of the committed history that repair supplies. Either comes from a log
    /// that holds the committed entry at every op up to the checkpoint, so an
    /// entry there that `above` does not chain to is the replaced one. The
    /// caller proves `above` without it.
    pub async fn drop_replaced_floor_entry(
        &self,
        consensus: &VsrConsensus<B>,
        above: &PrepareHeader,
    ) -> FloorEntry {
        if !self.holds_replaced_floor_entry(above) {
            return FloorEntry::Chains;
        }
        let _journal_writes = self.journal_gate.acquire().await;
        self.remove_replaced_floor_entry(consensus, above).await
    }

    /// [`Self::drop_replaced_floor_entry`] for a caller that holds the
    /// journal gate. A WAL writer that overtook the removal could append
    /// above the entry while it stays.
    pub(super) async fn remove_replaced_floor_entry(
        &self,
        consensus: &VsrConsensus<B>,
        above: &PrepareHeader,
    ) -> FloorEntry {
        let Some(journal) = &self.journal else {
            return FloorEntry::Chains;
        };
        if !self.holds_replaced_floor_entry(above) {
            return FloorEntry::Chains;
        }
        let journal = journal.handle();
        let op = above.op - 1;
        // Only a binding to this entry moves. The rewrite removes no other
        // entry, and a binding lowered below the entries above it would let
        // the next boot after a view change drop ops this replica acknowledged.
        if consensus
            .history_certificate()
            .is_some_and(|certificate| certificate.op == op)
        {
            let (bound_op, bound_checksum) = metadata_wal_head(journal, op);
            consensus.lower_history_certificate(op, bound_op, bound_checksum);
        }
        if !self.persist_superblock_if_needed(consensus).await {
            return FloorEntry::Stays;
        }
        match journal.remove_range(op..=op).await {
            Ok(0) => FloorEntry::Chains,
            Ok(_) => {
                consensus.note_journal_mutation();
                warn!(
                    target: "metadata::impls::metadata",
                    op,
                    "removed the journal entry that the checkpoint at the snapshot \
                     floor replaced"
                );
                FloorEntry::Removed
            }
            Err(error) => {
                warn!(
                    target: "metadata::impls::metadata",
                    op,
                    %error,
                    "failed to remove the journal entry that the checkpoint replaced"
                );
                FloorEntry::Stays
            }
        }
    }

    /// Whether the WAL holds an entry at or below the snapshot floor, one op
    /// under `above`, that `above` does not chain to.
    fn holds_replaced_floor_entry(&self, above: &PrepareHeader) -> bool {
        let Some(journal) = &self.journal else {
            return false;
        };
        let journal = journal.handle();
        above.op.checked_sub(1).is_some_and(|op| {
            op > 0
                && op <= journal.snapshot_op()
                && above.parent != CHECKSUM_UNSEALED
                && usize::try_from(op)
                    .ok()
                    .and_then(|slot| journal.header(slot))
                    .is_some_and(|held| {
                        held.checksum != CHECKSUM_UNSEALED && held.checksum != above.parent
                    })
        })
    }
}

/// Drop the pipeline of a log older than the donor's view, and stop leading
/// that view, for [`IggyMetadata::install_state_transfer`].
///
/// A primary-elect can start its view while it fetches, and rebuild its
/// pipeline from the merged log above the snapshot op. The install drops the
/// WAL entries of such a log, and no quorum commits them once the donor's
/// view or epoch replaced it. A pipeline left with them never drains, so the
/// head stays above the commit point and the node never enters a newer
/// epoch. A primary that kept leading would also prepare above them.
fn leave_lost_view<B: MessageBus>(consensus: &VsrConsensus<B>, donor_view: u32) {
    if consensus.log_view() >= donor_view || consensus.pipeline_is_empty() {
        return;
    }
    if consensus.is_acting_primary() {
        consensus.begin_view_probe();
    }
    consensus.clear_pipeline();
}

/// What [`IggyMetadata::drop_replaced_floor_entry`] left under a prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloorEntry {
    /// The entry under the prepare is not one that a checkpoint replaced.
    Chains,
    /// The entry that a checkpoint replaced went.
    Removed,
    /// The entry that a checkpoint replaced stays, since the superblock write
    /// or the WAL rewrite that removes it failed. A prepare journaled above it
    /// breaks the chain that a boot reads.
    Stays,
}

/// Retry the rewrite of [`IggyMetadata::install_state_transfer`] that failed
/// with `error`, and return how many entries went. `doomed` are the ops that
/// the failed rewrite removed, `unvouched` those of them from the snapshot op
/// up.
///
/// A rewrite reads back every entry that it keeps, and reports one that does
/// not read back as `InvalidData`. The checkpoint replaces each entry at or
/// below the snapshot op, so one there that does not read back goes in the
/// same rewrite. Only the commit walk after an install repairs a damaged
/// entry above it. Any other error failed the write of the new WAL, which
/// says nothing about the entries, so no read of each one holds up the
/// install under its locks. Without an entry to drop from the snapshot op up,
/// the install then keeps the replaced entries for the next drain. With one
/// that a damaged entry blocks it fails as a refusal of the snapshot, which
/// charges the transfer, since the driver fetches the same snapshot again at
/// once after an I/O error.
pub(super) async fn rewrite_around_unreadable<T>(
    journal: &T,
    snapshot_seq: u64,
    mut doomed: Vec<u64>,
    unvouched: &[u64],
    mut error: io::Error,
) -> Result<usize, SnapshotError>
where
    T: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let mut unreadable_kept = false;
    if error.kind() == io::ErrorKind::InvalidData {
        doomed.sort_unstable();
        let head = journal.last_op().unwrap_or(0);
        let mut unreadable_replaced = Vec::new();
        for op in journal.ops_below(head.saturating_add(1)) {
            if doomed.binary_search(&op).is_ok() {
                continue;
            }
            let Some(header) = usize::try_from(op)
                .ok()
                .and_then(|slot| journal.header(slot))
                .map(|header| *header)
            else {
                continue;
            };
            if journal.entry(&header).await.is_some() {
                continue;
            }
            if op <= snapshot_seq {
                unreadable_replaced.push(op);
            } else {
                unreadable_kept = true;
            }
        }
        if !unreadable_replaced.is_empty() {
            tracing::warn!(
                target: "metadata::impls::metadata",
                snapshot_seq,
                unreadable = ?unreadable_replaced,
                "state transfer drops the unreadable journal entries that its checkpoint replaces"
            );
            doomed.extend(unreadable_replaced);
            doomed.sort_unstable();
            match journal.remove_ops(&doomed).await {
                Ok(removed) => return Ok(removed),
                Err(retried) if journal.poison_reason().is_none() => error = retried,
                Err(retried) => return Err(SnapshotError::Io(retried)),
            }
        }
    }
    if unvouched.is_empty() {
        tracing::warn!(
            target: "metadata::impls::metadata",
            snapshot_seq,
            %error,
            "state transfer kept the journal entries below the checkpoint"
        );
        return Ok(0);
    }
    if unreadable_kept {
        return Err(SnapshotError::InvalidState(
            "a journal entry that the state transfer keeps above its checkpoint does not read back",
        ));
    }
    Err(SnapshotError::Io(error))
}
