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

//! Stop a replica at the selected storage boundary without masking other pump failures.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use partitions::FatalCommit;

use crate::executor::{DetExecutor, RunOutcome, TaskId};
use crate::replica::Replica;
use crate::storage::{Crash, FaultMode, SimStorage, StorageOperation, StoragePhase};
use crate::{POLL_BUDGET, Simulator};

/// A replica's next fault, crash point and held operation are independent.
/// A crash clears all three. Controls armed after the crash can affect recovery.
pub struct StorageFaults<'a>(&'a SimStorage);

impl StorageFaults<'_> {
    /// Skip this many operations and fail the following one.
    ///
    /// # Errors
    /// Rejects [`FaultMode::SilentTornWrite`] without replacing an armed fault.
    /// Use [`Self::fail_next`] with [`StorageOperation::Write`] for a silent tear.
    pub fn fail_at(&self, skip: usize, mode: FaultMode) -> io::Result<()> {
        if mode == FaultMode::SilentTornWrite {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SilentTornWrite requires fail_next(StorageOperation::Write, ...)",
            ));
        }
        self.0.fail_at(skip, mode);
        Ok(())
    }

    /// Fail only the next operation of this kind.
    ///
    /// # Errors
    /// Rejects [`FaultMode::SilentTornWrite`] on anything except [`StorageOperation::Write`]
    /// without replacing an armed fault.
    pub fn fail_next(&self, operation: StorageOperation, mode: FaultMode) -> io::Result<()> {
        self.0.fail_next(operation, mode)
    }

    /// Crash after the last selected effect but before delivering its completion.
    /// Zero stops the replica before polling another task.
    pub fn cut_after(&self, operations: usize, crash: Crash) {
        self.0.cut_after(operations, crash);
    }

    /// Hold one operation at the selected phase.
    pub fn pause_next(&self, operation: StorageOperation, phase: StoragePhase) {
        self.0.pause_next(operation, phase);
    }

    /// True only after the operation has reached the selected phase.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.0.is_paused()
    }

    /// Release a held operation or cancel an unreached pause.
    pub fn resume(&self) {
        self.0.resume();
    }
}

#[derive(Default)]
pub struct PumpFaults {
    pub expected: BTreeMap<u8, (FatalCommit, Crash)>,
    exits: Rc<RefCell<Vec<(u8, FatalCommit)>>>,
}

impl Simulator {
    /// Select faults on the simulated partition disk, independently of metadata I/O.
    ///
    /// # Panics
    /// If the replica index is outside the cluster.
    #[must_use]
    pub fn storage_faults(&self, replica: u8) -> StorageFaults<'_> {
        let replica = &self.replicas[usize::from(replica)];
        StorageFaults(&replica.partition_storage)
    }

    /// Schedule a fault on the disk that holds metadata snapshots and their segments.
    ///
    /// # Panics
    /// If the replica index is outside the cluster.
    #[must_use]
    pub fn metadata_storage_faults(&self, replica: u8) -> StorageFaults<'_> {
        StorageFaults(&self.replicas[usize::from(replica)].metadata_storage)
    }

    /// Only this exact commit failure may stop the replica in the experiment.
    ///
    /// # Panics
    /// If the replica is down or already has an expected fault.
    pub fn expect_partition_fault(&mut self, replica: u8, fault: FatalCommit, crash: Crash) {
        assert!(replica < self.replica_count && !self.is_crashed(replica));
        assert!(
            self.pump_faults
                .expected
                .insert(replica, (fault, crash))
                .is_none()
        );
    }
}

impl PumpFaults {
    pub(super) fn spawn_pump(
        &self,
        executor: &mut DetExecutor,
        replica: u8,
        shard: &Rc<Replica>,
    ) -> (shard::Sender<()>, TaskId) {
        let (stop, receiver) = shard::channel(1);
        let shard = Rc::clone(shard);
        let exits = Rc::clone(&self.exits);
        let task = executor.spawn_owned(replica, async move {
            if let Some(fault) = shard
                .run_message_pump(receiver, Arc::new(AtomicBool::new(false)))
                .await
            {
                exits.borrow_mut().push((replica, fault));
            }
        });
        (stop, task)
    }
}

impl Simulator {
    pub(super) fn run_until_fault_or_idle(&mut self) -> RunOutcome {
        let interruptible = !self.pump_faults.expected.is_empty()
            || self.replicas.iter().any(|replica| {
                replica.partition_storage.cut_armed() || replica.metadata_storage.cut_armed()
            });
        if !interruptible {
            let outcome = self.executor.run_until_stalled(POLL_BUDGET);
            if !self.pump_faults.exits.borrow().is_empty() {
                self.stop_faulted_replicas();
            }
            return outcome;
        }

        // Re-enter the executor at task boundaries so the process cannot
        // run another task between an effect and its scheduled crash.
        for polls in 0..POLL_BUDGET {
            self.stop_faulted_replicas();
            if let RunOutcome::Quiescent { polls: last } = self.executor.run_until_stalled(1) {
                self.stop_faulted_replicas();
                return RunOutcome::Quiescent {
                    polls: polls + last,
                };
            }
        }
        RunOutcome::BudgetExhausted { polls: POLL_BUDGET }
    }

    fn stop_faulted_replicas(&mut self) {
        let exits = std::mem::take(&mut *self.pump_faults.exits.borrow_mut());
        for replica in 0..self.replica_count {
            if self.is_crashed(replica) {
                continue;
            }
            let copy = &self.replicas[usize::from(replica)];
            let mut stop = copy
                .partition_storage
                .pending_crash()
                .or_else(|| copy.metadata_storage.pending_crash());
            for (_, fault) in exits.iter().filter(|(owner, _)| *owner == replica) {
                stop = Some(self.expected_crash(replica, fault));
            }
            if stop.is_some() || self.pump_faults.expected.contains_key(&replica) {
                for shard in &copy.shards {
                    if let Some(fault) = shard.fenced_partition_fault() {
                        stop = Some(self.expected_crash(replica, &fault));
                    }
                }
            }
            if let Some(crash) = stop {
                self.stop_replica(replica, crash);
            }
        }
    }

    fn expected_crash(&self, replica: u8, fault: &FatalCommit) -> Crash {
        let Some((expected, crash)) = self.pump_faults.expected.get(&replica) else {
            panic!(
                "fenced pump: replica {replica} failed at {fault:?}, seed {:#x}",
                self.seed
            );
        };
        assert_eq!(
            (fault.namespace_raw, fault.op, fault.operation),
            (expected.namespace_raw, expected.op, expected.operation),
            "unexpected fatal commit on replica {replica}, seed {:#x}",
            self.seed
        );
        *crash
    }
}
