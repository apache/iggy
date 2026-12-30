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

//! Synchronous isolated install driver for unmounted partitions.

use crate::IggyPartition;
use crate::iggy_partition::PendingPartitionTransition;
use crate::state_transfer::{
    InstallDisposition, InstallPhase, PartitionInstallError, PartitionInstallOutcome,
    StagedSegmentMeta,
};
use crate::types::PartitionsConfig;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Execute the install phases for an isolated, unmounted partition.
    /// A retry first settles outstanding file work. Restage artifacts whose
    /// temporary files may have been consumed by the cancelled install.
    ///
    /// # Errors
    /// Returns validation, drain, swap or convergence failures without publishing an invalid history.
    pub async fn install_state_transfer(
        &mut self,
        config: &PartitionsConfig,
        commit_op: u64,
        staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        self.install_state_transfer_with_chain(config, commit_op, staged, offsets_bytes, None)
            .await
    }

    /// [`Self::install_state_transfer`] of an offer that carries the sender's
    /// segment chain.
    ///
    /// # Errors
    /// As [`Self::install_state_transfer`], plus the chain's own refusals.
    pub async fn install_state_transfer_with_chain(
        &mut self,
        config: &PartitionsConfig,
        commit_op: u64,
        staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
        chain_bytes: Option<&[u8]>,
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        // A retry must accept the completion in the original transition
        // before replacing it or reusing any of its final names.
        self.settle_inline_install_io().await;
        // Accept any trim failure before admission. Only unfinished cleanup
        // on a healthy partition can transfer to the install at the frontier.
        let _settled_retention = self.settle_inline_retention_io().await;
        if self.io_active.is_retiring() || self.is_shutting_down() {
            return Err(PartitionInstallError::ShuttingDown);
        }
        if self.io_active.get().is_some() {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("a dispatched file job is still in flight"),
            });
        }
        self.settle_cancelled_install(config).await?;
        let peer = self.consensus().primary_index(self.consensus().view());
        let mut pending = self.prepare_state_transfer_install(
            commit_op,
            staged,
            offsets_bytes,
            chain_bytes,
            peer,
            true,
        )?;
        if let Some(PendingPartitionTransition::Install(previous)) = &mut self.transition {
            if let Some(drain) = previous.drain.take() {
                if matches!(previous.recovery.disposition, InstallDisposition::Mutating) {
                    pending.drain = Some(drain);
                } else if let Some(persistence) = &self.persistence {
                    persistence.finish_drain(&drain);
                }
            }
            // Retain the rollback point from before either attempt mutated
            // live files. A backup already retired by the old install cannot
            // be reused and the retry must take its own.
            pending.recovery = previous.recovery;
            pending.cleared_journal_head = previous.cleared_journal_head;
            // A rescan cannot rediscover files the old attempt unlinked.
            pending.offset_dirs_changed = previous.offset_dirs_changed;
            // A rename may have landed before the cancelled install opened
            // that segment. A retry must remove even those untracked names.
            pending.sweep_untracked_logs |=
                matches!(previous.recovery.disposition, InstallDisposition::Mutating);
        }
        self.cancel_primary_transfer(crate::iggy_partition::TransferCancel::StateInstall);
        self.transition = Some(PendingPartitionTransition::Install(Box::new(pending)));
        self.finish_isolated_install(config).await
    }

    pub(super) fn require_settled_install(&self) -> Result<(), PartitionInstallError> {
        if matches!(
            self.transition,
            Some(PendingPartitionTransition::Install(_))
        ) {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("previous install must settle before replacement"),
            });
        }
        self.require_recoverable_install()
    }

    pub(super) fn require_recoverable_install(&self) -> Result<(), PartitionInstallError> {
        if self.fatal().is_some() {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("failed partition requires recovery before install"),
            });
        }
        Ok(())
    }

    async fn settle_cancelled_install(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<(), PartitionInstallError> {
        let Some(PendingPartitionTransition::Install(install)) = &mut self.transition else {
            return self.require_recoverable_install();
        };
        // A recheck still owns the baseline it proved. A reserved empty tail
        // likewise cannot be reconstructed from a half-installed segment list.
        let protected_swap = !install.proofs.anchors.is_empty()
            || install.proofs.local_expiry.is_some()
            || install.offsets_wire.reserved_append_offset.is_some()
            || install
                .chain
                .as_ref()
                .is_some_and(|chain| !chain.remote.is_empty())
            || install.validated_replacements.is_some()
            || install.remote_proof.is_some();

        let report_failure = matches!(
            install.phase,
            InstallPhase::Done | InstallPhase::DiscardOffsets(_)
        ) && matches!(
            install.failure,
            Some(
                PartitionInstallError::OfferErasesHeldOps { .. }
                    | PartitionInstallError::ConvergeFailed { .. }
            )
        );
        // An ordinary drain has no rollback or live history to hand off yet.
        // A retry can also reach Drain after inheriting a destructive install.
        let fresh_drain = matches!(install.phase, InstallPhase::Drain)
            && install.drain.is_some()
            && !install.recovery.backup_ready
            && !matches!(install.recovery.disposition, InstallDisposition::Mutating);
        let before_swap = matches!(
            install.phase,
            InstallPhase::StageOffsets(_)
                | InstallPhase::Drain
                | InstallPhase::Backup
                | InstallPhase::Preflight(_)
        );
        if before_swap && (protected_swap || fresh_drain) {
            install.failure = Some(PartitionInstallError::SwapIo {
                path: install.partition_dir.clone(),
                source: std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "isolated install cancelled before swap",
                ),
            });
            install.phase = if install.recovery.backup_ready {
                InstallPhase::FinishBackup
            } else {
                install.recovery.disposition = InstallDisposition::Prepared;
                InstallPhase::DiscardOffsets(0)
            };
        } else {
            let settle = match install.phase {
                InstallPhase::OldOffsets(_)
                | InstallPhase::CommitOffsets(_)
                | InstallPhase::OffsetDirectories => protected_swap || install.isolated,
                InstallPhase::Publish
                | InstallPhase::RetryCheckpoint
                | InstallPhase::WalReset
                | InstallPhase::ResetDraining
                | InstallPhase::WalCertify
                | InstallPhase::CertifyDraining
                | InstallPhase::ReclaimRetry
                | InstallPhase::FinalFrontier
                | InstallPhase::Recheck(_)
                | InstallPhase::FinishBackup
                | InstallPhase::ClearMissing => protected_swap || install.failure.is_none(),
                InstallPhase::DiscardOffsets(_) | InstallPhase::Done => true,
                InstallPhase::StageOffsets(_)
                | InstallPhase::Drain
                | InstallPhase::Backup
                | InstallPhase::Preflight(_)
                | InstallPhase::Frontier
                | InstallPhase::RemoveSegments
                | InstallPhase::Sweep
                | InstallPhase::RenameIndexes(_)
                | InstallPhase::IndexDirectory
                | InstallPhase::RenameLogs(_)
                | InstallPhase::OpenSegments(_)
                | InstallPhase::EmptyDirectory
                | InstallPhase::Converge
                | InstallPhase::Submitted(_) => false,
            };
            if !settle {
                return if protected_swap {
                    self.require_settled_install()
                } else {
                    // Keep the old backup and floor until the replacement validates.
                    self.require_recoverable_install()
                };
            }
        }
        let swap_started = matches!(install.recovery.disposition, InstallDisposition::Mutating);
        let outcome = self.finish_isolated_install(config).await;
        if swap_started || report_failure || self.fatal().is_some() {
            let _: PartitionInstallOutcome = outcome?;
        }
        self.require_settled_install()
    }

    async fn finish_isolated_install(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        loop {
            if self.io_active.is_retiring() {
                return Err(PartitionInstallError::ShuttingDown);
            }
            match self.drive_install_io().await {
                crate::PartitionIoStep::Progress => {}
                crate::PartitionIoStep::Ready(_) => {
                    match self.capture_install_io::<journal::superblock::PingPongSuperblock>(config)
                    {
                        Ok(Some(job)) => {
                            let storage = self.storage();
                            #[cfg(test)]
                            let storage = self
                                .io_active
                                .install_disk_io
                                .get()
                                .map_or(storage, crate::WalStorage::new);
                            let runtime = self
                                .persistence
                                .as_ref()
                                .and_then(|wal| wal.group_commit_runtime())
                                .cloned();
                            self.io_active.start_inline(
                                crate::io::InlineIoKind::Install,
                                Box::pin(async move {
                                    let runtime = runtime
                                        .as_deref()
                                        .unwrap_or(&crate::read_runtime::CompioRuntime);
                                    job.execute_with_storage(&storage, runtime).await
                                }),
                            );
                            self.settle_inline_install_io().await;
                        }
                        Ok(None) => {}
                        Err(error) => self.fail_install_capture(error),
                    }
                }
                crate::PartitionIoStep::Pending => {
                    // Await only after storing the transition on the partition.
                    if let Some(PendingPartitionTransition::Install(install)) = &mut self.transition
                    {
                        if let InstallPhase::Preflight(Some(check)) = &mut install.phase {
                            check.wait().await;
                            continue;
                        }
                        if let InstallPhase::Recheck(Some(check)) = &mut install.phase {
                            check.wait().await;
                            continue;
                        }
                    }
                    if let Some(persistence) = &self.persistence {
                        if let Err(source) = persistence
                            .drain_with_timeout(|timeout| {
                                self.consensus().message_bus().sleep(timeout)
                            })
                            .await
                            && let Some(PendingPartitionTransition::Install(mut install)) =
                                self.transition.take()
                        {
                            let error = PartitionInstallError::SwapIo {
                                path: install.partition_dir.clone(),
                                source,
                            };
                            self.fail_install(&mut install, error);
                            self.transition = Some(PendingPartitionTransition::Install(install));
                        }
                    } else {
                        return Err(PartitionInstallError::SwapIo {
                            path: self.partition_dir.clone().unwrap_or_default(),
                            source: std::io::Error::other(
                                "isolated install has an unresolved phase",
                            ),
                        });
                    }
                }
                crate::PartitionIoStep::InstallFinished { outcome, .. } => return outcome,
                crate::PartitionIoStep::WireActions(_)
                | crate::PartitionIoStep::Transition(_)
                | crate::PartitionIoStep::PrimaryTransfer(_)
                | crate::PartitionIoStep::ViewApplied { .. }
                | crate::PartitionIoStep::QuarantineFinished(_)
                | crate::PartitionIoStep::TransferReady => {
                    unreachable!("install driver returns only install steps")
                }
            }
        }
    }

    pub(crate) fn inline_install_io_pending(&self) -> bool {
        self.io_active.inline_kind() == Some(crate::io::InlineIoKind::Install)
    }

    pub(crate) async fn settle_inline_install_io(&mut self) {
        if self.inline_install_io_pending()
            && let Some(result) = self.io_active.settle_inline().await
            && !self.io_active.is_retiring()
            && matches!(
                self.transition,
                Some(PendingPartitionTransition::Install(_))
            )
        {
            if let crate::PartitionIoResult::Superblock(result) = result {
                // Install writes are admitted only outside retry backoff.
                let verdict = if self.accept_superblock(result, false) {
                    crate::PartitionIoVerdict::Ready
                } else {
                    crate::PartitionIoVerdict::Failed
                };
                let _step = self.drive_install_phase(verdict);
            } else {
                self.accept_install_io(result);
            }
        }
    }
}
