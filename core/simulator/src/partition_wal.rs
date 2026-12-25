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

use crate::storage::SimStorage;
use futures::executor::block_on;
use iggy_binary_protocol::Operation;
use iggy_common::IggyByteSize;
use journal::Journal;
use journal::durable_storage::DurableStorage;
use partitions::{PartitionPersistence, RetainedPartitionState, WalStorage};
use server_common::send_messages::decode_prepare_batch_trusted;
use server_common::sharding::IggyNamespace;
use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

/// Open the WAL of one partition incarnation on a replica's disk, creating its
/// directory on first use, and fit the log a restart carries over to it.
/// Without that log the incarnation starts on an empty WAL.
///
/// Each incarnation has its own directory, so the writer lease of a deleted
/// incarnation never fences the open of its successor.
pub fn reopen(
    storage: &SimStorage,
    namespace: IggyNamespace,
    incarnation: u64,
    retained: Option<&mut RetainedPartitionState>,
) -> Rc<PartitionPersistence> {
    let directory = PathBuf::from(format!("/partition-{}-{incarnation}", namespace.inner()));
    // The harness replays no WAL into an empty partition, so a group that comes
    // back without its log comes back without its WAL too, as a lost disk would.
    let lost = retained.is_none();
    block_on(async {
        if lost {
            storage.remove_tree(&directory).await?;
        }
        storage.create_directories(&directory).await?;
        storage.sync_directory(Path::new("/")).await?;
        storage.sync_directory(&directory).await
    })
    .expect("the simulated disk creates a partition directory");
    let (persistence, _) = block_on(PartitionPersistence::open_with_storage(
        &directory.join(format!("prepares-{incarnation}")),
        namespace.inner(),
        incarnation,
        WalStorage::Injected(Rc::new(storage.clone())),
    ))
    .expect("the simulated disk reopens a partition WAL");
    if let Some(retained) = retained {
        let kept = fit_to_wal(retained, &persistence);
        if kept < persistence.head() {
            persistence.truncate_from(kept + 1);
            if persistence.start() {
                block_on(Rc::clone(&persistence).run());
            }
        }
    }
    persistence
}

/// Retained state models the segment files and offset tables, so its presence
/// alone cannot prove the applied prefix survived on a persisted partition.
pub fn check_persisted(
    retained: &RetainedPartitionState,
    persistence: &PartitionPersistence,
    shortfalls: &Cell<usize>,
) {
    if persistence.head() < retained.applied_op {
        shortfalls.set(shortfalls.get() + 1);
    }
}

/// Cut the log that [`reopen`] fitted to what the WAL kept through a power
/// loss, as boot discards the segment bytes that the durable WAL does not
/// cover. A WAL that still holds the applied prefix leaves the log as it is.
/// A WAL that holds none of it leaves an empty log. The boot clamp removes
/// the consumer and group offsets of the empty partition. External group
/// offsets survive as their files do.
///
/// A WAL that kept only part of the applied prefix leaves an empty log and an
/// empty WAL as well. The derived state at an interior op takes a replay the
/// harness does not do, so the copy loses more than a server would and
/// recovers the rest from its peers.
pub fn lose_unsynced(
    retained: &mut RetainedPartitionState,
    persistence: &Rc<PartitionPersistence>,
    segment_size: IggyByteSize,
    partial_wal_resets: &Cell<usize>,
) {
    let synced = persistence.head();
    if synced >= retained.applied_op {
        return;
    }
    if synced > 0 {
        partial_wal_resets.set(partial_wal_resets.get() + 1);
        persistence.reset_with_segments(0, None, None, None);
        if persistence.start() {
            block_on(Rc::clone(persistence).run());
        }
    }
    let external_group_offsets = std::mem::take(&mut retained.external_group_offsets);
    *retained = RetainedPartitionState::empty(segment_size);
    retained.external_group_offsets = external_group_offsets;
}

/// Remove the directory of a deleted incarnation.
pub fn remove(storage: &SimStorage, namespace: IggyNamespace, incarnation: u64) {
    let directory = PathBuf::from(format!("/partition-{}-{incarnation}", namespace.inner()));
    block_on(storage.remove_tree(&directory)).expect("the simulated disk removes a partition");
}

/// Keep the applied prefix of `retained` and the journal suffix the WAL still
/// holds, and return the head that survives. A crash takes what the WAL had not
/// synced, so an op above the applied prefix that the WAL lost is lost here too.
/// Production recovers that suffix from the WAL itself, so an entry the journal
/// does not hold at the same op is truncated from the WAL by the caller. The
/// append counter follows the cut, as a boot derives it from what it kept.
fn fit_to_wal(retained: &mut RetainedPartitionState, persistence: &PartitionPersistence) -> u64 {
    let journal = &retained.log.journal().inner;
    let held = |op: u64| journal.repair_header(op).map(|header| header.checksum);
    let first_comparable = persistence.checkpoint_op().max(1);
    let first_divergent = (first_comparable..=retained.applied_op.min(persistence.head()))
        .find(|&op| held(op).is_some_and(|checksum| persistence.checksum(op) != Some(checksum)));
    let mut kept = retained.applied_op;
    while kept < retained.head_op
        && first_divergent.is_none()
        && held(kept + 1).is_some_and(|checksum| persistence.checksum(kept + 1) == Some(checksum))
    {
        kept += 1;
    }
    if kept < retained.head_op {
        retained.prepare_checksum = held(kept)
            .or_else(|| persistence.checksum(kept))
            .unwrap_or_default();
        let mut write_offset = retained.durable_offset;
        let mut journal_holds_messages = false;
        for op in retained.applied_op + 1..=kept {
            if journal
                .repair_header(op)
                .is_some_and(|header| header.operation == Operation::SendMessages)
                && let Some(entry) = journal.repair_entry(op)
                && let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice())
                && batch.header.message_count > 0
            {
                write_offset = write_offset
                    .max(batch.header.base_offset + u64::from(batch.header.message_count) - 1);
                journal_holds_messages = true;
            }
        }
        block_on(journal.remove_range(kept + 1..=u64::MAX))
            .expect("the retained journal drops a suffix");
        retained.head_op = kept;
        retained.cut_append_counter(write_offset, journal_holds_messages);
    }
    first_divergent.map_or(kept, |op| op - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stored offset of an external group lives in its own file, and the boot
    /// clamp never touches that kind. The other two kinds do not survive a
    /// partition that holds nothing.
    #[test]
    fn given_a_wal_that_kept_nothing_when_cutting_the_retained_log_should_keep_only_the_external_group_offsets()
     {
        const APPLIED_OP: u64 = 2;
        const NO_OFFSETS: Vec<(u32, u64)> = Vec::new();
        let storage = SimStorage::default();
        let persistence = reopen(&storage, IggyNamespace::new(1, 1, 0), 0, None);
        assert_eq!(persistence.head(), 0);
        let mut retained = RetainedPartitionState::default();
        retained.applied_op = APPLIED_OP;
        retained.head_op = APPLIED_OP;
        retained.consumer_offsets = vec![(7, 1)];
        retained.consumer_group_offsets = vec![(8, 1)];
        retained.external_group_offsets = vec![(9, 1_000)];

        let resets = Cell::new(0);
        lose_unsynced(
            &mut retained,
            &persistence,
            IggyByteSize::from(1024 * 1024),
            &resets,
        );
        assert_eq!(resets.get(), 0);

        assert_eq!(retained.applied_op, 0);
        assert_eq!(retained.consumer_offsets, NO_OFFSETS);
        assert_eq!(retained.consumer_group_offsets, NO_OFFSETS);
        assert_eq!(retained.external_group_offsets, vec![(9, 1_000)]);
    }
}
