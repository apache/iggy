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

use super::transfers::restarted_history;
use super::*;

#[expect(
    clippy::cast_possible_truncation,
    reason = "TRANSFER_RECEIVER_HEAD is a small test constant"
)]
const HEAD: usize = TRANSFER_RECEIVER_HEAD as usize;

/// The backup's certificate names its head. A crash after the older suffix is
/// gone must find a certificate for what is left.
#[compio::test]
async fn given_a_superseded_suffix_when_a_prepare_of_the_view_replaces_it_should_stay_certified() {
    const REPLACED: usize = HEAD - 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let prepare = prepare_of_the_adopted_view(&metadata, REPLACED);
    let checksum = prepare.header().checksum;

    metadata.on_replicate(prepare).await;

    let journal = metadata.journal.as_ref().unwrap().handle();
    assert_eq!(journal.last_op(), Some(REPLACED as u64));
    assert_eq!(journal.header(REPLACED).unwrap().checksum, checksum);
    let image = crash_image(directory.path());
    assert_eq!(
        restarted_history(image.path()).await,
        (
            HistoryRecovery::Certified {
                view: CERTIFIED_VIEW,
                truncate_from: Some(REPLACED as u64),
            },
            Some(REPLACED as u64 - 1)
        )
    );
}

#[compio::test]
async fn given_a_gap_below_a_superseded_entry_when_its_prepare_is_dropped_should_keep_the_entry() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let prepare = prepare_of_the_adopted_view(&metadata, HEAD);
    let journal = metadata.journal.as_ref().unwrap().handle();
    let gap = TRANSFER_RECEIVER_HEAD - 1;
    journal.remove_range(gap..=gap).await.unwrap();
    let superseded = journal.header(HEAD).unwrap().checksum;
    let certificate = consensus.history_certificate();

    metadata.on_replicate(prepare).await;

    assert_eq!(
        journal.header(HEAD).map(|header| header.checksum),
        Some(superseded),
        "a dropped prepare removed an entry"
    );
    assert_eq!(consensus.history_certificate(), certificate);
}

#[compio::test]
async fn given_a_failed_superblock_write_when_a_prepare_supersedes_a_suffix_should_keep_the_suffix()
{
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    refuse_the_next_superblock_write(directory.path());
    let journal = metadata.journal.as_ref().unwrap().handle();
    let checksums = || {
        (1..=HEAD)
            .filter_map(|op| journal.header(op).map(|header| header.checksum))
            .collect::<Vec<_>>()
    };
    let superseded = checksums();
    assert_eq!(superseded.len(), HEAD);
    let prepare = prepare_of_the_adopted_view(&metadata, HEAD - 1);

    metadata.on_replicate(prepare).await;

    assert_eq!(checksums(), superseded);
}

/// A concurrent `on_replicate` that screened a superseded entry before another
/// writer replaced it and appended above it must not truncate the newer suffix
/// once it takes the journal gate.
#[compio::test]
async fn given_a_superseding_prepare_waiting_for_the_gate_when_another_replaces_it_first_should_keep_the_newer_suffix()
 {
    const REPLACED: usize = HEAD - 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let replacement = prepare_of_the_adopted_view(&metadata, REPLACED);
    let above = metadata
        .prepare_request(create_stream_request(1, TRANSFER_RECEIVER_HEAD, "above"))
        .expect("CreateStream is client-allowed")
        .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                op: TRANSFER_RECEIVER_HEAD,
                view: ADOPTED_VIEW,
                commit: 0,
                parent: replacement.header().checksum,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        });
    let above_checksum = above.header().checksum;

    let gate = metadata.hold_journal_writes().await;
    let mut waiting = std::pin::pin!(metadata.on_replicate(replacement.clone()));
    assert!(
        futures::poll!(&mut waiting).is_pending(),
        "the racing prepare must screen first and park on the journal gate"
    );
    let journal = metadata.journal.as_ref().unwrap().handle();
    journal.truncate_from(REPLACED as u64).await.unwrap();
    journal.append(replacement).await.unwrap();
    journal.append(above).await.unwrap();
    drop(gate);
    waiting.await;

    assert_eq!(
        journal.header(HEAD).map(|header| header.checksum),
        Some(above_checksum),
        "a stale superseded flag truncated the newer suffix"
    );
}

/// A crash before the superblock write takes the primary back to the old view,
/// under which a restart would claim the entry.
#[compio::test]
async fn given_a_primary_whose_view_is_not_durable_when_it_prepares_should_hand_the_op_back() {
    const LED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = transfer_receiver(directory.path(), false).await;
    refuse_the_next_superblock_write(directory.path());
    let consensus = metadata.consensus.as_mut().unwrap();
    consensus.set_view(LED_VIEW);
    consensus.set_log_view(LED_VIEW);
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.is_primary() && consensus.is_normal());
    let prepare = metadata
        .prepare_request(create_stream_request(1, TRANSFER_RECEIVER_HEAD + 1, "next"))
        .expect("CreateStream is client-allowed");
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);

    metadata.on_replicate(prepare).await;

    let journal = metadata.journal.as_ref().unwrap().handle();
    assert_eq!(journal.last_op(), Some(TRANSFER_RECEIVER_HEAD));
    assert_eq!(
        consensus.sequencer().current_sequence(),
        TRANSFER_RECEIVER_HEAD
    );
}

/// Pipelined primary prepares waiting on `journal_gate` when the superblock
/// persist fails must unwind together without triggering `Overtaken` /
/// `UnreconcilableLogFrontier`, and the later prepare must stop quietly once
/// its claim is gone.
#[compio::test]
async fn given_pipelined_primary_prepares_when_view_persist_fails_should_unwind_all_without_exiting()
 {
    const LED_VIEW: u32 = TRANSFER_RECEIVER.replica_count as u32;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = transfer_receiver(directory.path(), false).await;
    refuse_the_next_superblock_write(directory.path());
    let consensus = metadata.consensus.as_mut().unwrap();
    consensus.set_view(LED_VIEW);
    consensus.set_log_view(LED_VIEW);
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.is_primary() && consensus.is_normal());
    let first = metadata
        .prepare_request(create_stream_request(
            1,
            TRANSFER_RECEIVER_HEAD + 1,
            "first",
        ))
        .expect("CreateStream is client-allowed");
    let (first_op, first_checksum) = (first.header().op, first.header().checksum);
    let gate = metadata.hold_journal_writes().await;
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    let mut first_replication = std::pin::pin!(metadata.on_replicate(first));
    assert!(
        futures::poll!(&mut first_replication).is_pending(),
        "first pipelined prepare must screen and park on the journal gate"
    );
    let second = metadata
        .prepare_request(create_stream_request(
            1,
            TRANSFER_RECEIVER_HEAD + 2,
            "second",
        ))
        .expect("CreateStream is client-allowed");
    let (second_op, second_checksum) = (second.header().op, second.header().checksum);
    consensus.pipeline_message(PlaneKind::Metadata, &second);
    let mut second_replication = std::pin::pin!(metadata.on_replicate(second));
    assert!(
        futures::poll!(&mut second_replication).is_pending(),
        "second pipelined prepare must screen and park behind the first"
    );
    assert_eq!(
        consensus.sequencer().current_sequence(),
        TRANSFER_RECEIVER_HEAD + 2
    );

    drop(gate);
    first_replication.await;
    second_replication.await;

    let journal = metadata.journal.as_ref().unwrap().handle();
    assert_eq!(journal.last_op(), Some(TRANSFER_RECEIVER_HEAD));
    assert_eq!(
        consensus.sequencer().current_sequence(),
        TRANSFER_RECEIVER_HEAD
    );
    assert!(!consensus.pipeline_holds_entry(first_op, first_checksum));
    assert!(!consensus.pipeline_holds_entry(second_op, second_checksum));
}

/// An unreadable op dropped above `commit_max` under a readable op leaves an
/// interior hole that repair never requests. A retransmitted prepare of the
/// current view must be admitted when a resident neighbor's hash chain links to
/// it (both neighbors, only the upper neighbor, or only the lower neighbor).
#[compio::test]
async fn given_an_interior_hole_above_commit_when_a_linked_prepare_arrives_should_admit_it() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(consensus.is_follower());

    // Build a 4-op suffix in `ADOPTED_VIEW` on top of the transferred WAL.
    let base_op = TRANSFER_RECEIVER_HEAD;
    let mut parent = metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .header(HEAD)
        .unwrap()
        .checksum;
    let mut suffix = Vec::new();
    for offset in 1..=4_u64 {
        let op = base_op + offset;
        let prepare = metadata
            .prepare_request(create_stream_request(1, op, &format!("linked-{op}")))
            .expect("CreateStream is client-allowed")
            .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
                *slot = PrepareHeader {
                    op,
                    view: ADOPTED_VIEW,
                    commit: 0,
                    parent,
                    ..header
                };
                slot.checksum = slot.identity_checksum();
            });
        parent = prepare.header().checksum;
        suffix.push(prepare.clone());
        metadata.on_replicate(prepare).await;
    }
    let journal = metadata.journal.as_ref().unwrap().handle();
    let tail_op = base_op + 4;
    assert_eq!(journal.last_op(), Some(tail_op));
    assert_eq!(consensus.sequencer().current_sequence(), tail_op);

    // Case 1: single hole with both neighbors resident (drop op + 2).
    let hole_op = base_op + 2;
    let hole_slot = HEAD + 2;
    journal.remove_ops(&[hole_op]).await.unwrap();
    assert!(journal.header(hole_slot).is_none());
    metadata.on_replicate(suffix[1].clone()).await;
    assert_eq!(
        journal.header(hole_slot).map(|h| h.checksum),
        Some(suffix[1].header().checksum),
        "hole with both linked neighbors must be admitted"
    );

    // Case 2: two consecutive holes (op + 1 and op + 2); refill op + 2 first
    // (only upper neighbor op + 3 links to it), then refill op + 1 (both link).
    journal
        .remove_ops(&[base_op + 1, base_op + 2])
        .await
        .unwrap();
    metadata.on_replicate(suffix[1].clone()).await;
    assert_eq!(
        journal.header(hole_slot).map(|h| h.checksum),
        Some(suffix[1].header().checksum),
        "hole linked only by its resident upper neighbor must be admitted"
    );

    // Case 3: refill op + 2 again with only lower neighbor resident (drop op + 2 and op + 3).
    metadata.on_replicate(suffix[0].clone()).await;
    journal
        .remove_ops(&[base_op + 2, base_op + 3])
        .await
        .unwrap();
    metadata.on_replicate(suffix[1].clone()).await;
    assert_eq!(
        journal.header(hole_slot).map(|h| h.checksum),
        Some(suffix[1].header().checksum),
        "hole linked only by its resident lower neighbor must be admitted"
    );

    assert_eq!(metadata.take_prepare_gap_drops(), 0);
    assert_eq!(journal.last_op(), Some(tail_op));
    assert_eq!(consensus.sequencer().current_sequence(), tail_op);
}

/// An interior hole must still refuse a prepare whose hash chain contradicts a
/// resident neighbor or has no resident neighbor linking to it.
#[compio::test]
async fn given_an_interior_hole_above_commit_when_an_unlinked_prepare_arrives_should_drop_it() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), false).await;
    let base_op = TRANSFER_RECEIVER_HEAD;
    let mut parent = metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .header(HEAD)
        .unwrap()
        .checksum;
    let mut suffix = Vec::new();
    for offset in 1..=4_u64 {
        let op = base_op + offset;
        let prepare = metadata
            .prepare_request(create_stream_request(1, op, &format!("unlinked-{op}")))
            .expect("CreateStream is client-allowed")
            .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
                *slot = PrepareHeader {
                    op,
                    view: ADOPTED_VIEW,
                    commit: 0,
                    parent,
                    ..header
                };
                slot.checksum = slot.identity_checksum();
            });
        parent = prepare.header().checksum;
        suffix.push(prepare.clone());
        metadata.on_replicate(prepare).await;
    }
    let journal = metadata.journal.as_ref().unwrap().handle();

    // Conflicting prepare at op + 2: chains to op + 1, but contradicts resident op + 3.
    let conflicting = metadata
        .prepare_request(create_stream_request(1, base_op + 2, "fork-stream"))
        .expect("CreateStream is client-allowed")
        .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                op: base_op + 2,
                view: ADOPTED_VIEW,
                commit: 0,
                parent: suffix[0].header().checksum,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        });
    let hole_slot = HEAD + 2;
    journal.remove_ops(&[base_op + 2]).await.unwrap();
    metadata.on_replicate(conflicting).await;
    assert!(
        journal.header(hole_slot).is_none(),
        "prepare contradicting its resident upper neighbor must be dropped"
    );
    assert_eq!(metadata.take_prepare_gap_drops(), 1);

    // Isolated hole (op + 1, op + 2, op + 3 all missing under resident op + 4):
    // op + 2 has no resident neighbor to link to.
    journal
        .remove_ops(&[base_op + 1, base_op + 2, base_op + 3])
        .await
        .unwrap();
    metadata.on_replicate(suffix[1].clone()).await;
    assert!(
        journal.header(hole_slot).is_none(),
        "hole with no resident neighbor must be dropped"
    );
    assert_eq!(metadata.take_prepare_gap_drops(), 1);
}

/// The write of [`transfer_receiver`] used slot A. Refuse the atomic rename
/// into slot B.
fn refuse_the_next_superblock_write(data_dir: &Path) {
    std::fs::create_dir(
        data_dir
            .join(crate::impls::METADATA_DIR)
            .join(journal::superblock::SLOT_FILE_NAMES[1]),
    )
    .unwrap();
}

/// The prepare that [`ADOPTED_VIEW`] holds at `op`, in place of the entry that
/// `metadata` journaled in the view before.
fn prepare_of_the_adopted_view(
    metadata: &IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>,
    op: usize,
) -> Message<PrepareHeader> {
    let journal = metadata.journal.as_ref().unwrap().handle();
    let replaced = *journal.header(op).unwrap();
    let parent = journal.header(op - 1).unwrap().checksum;
    metadata
        .prepare_request(create_stream_request(
            replaced.client,
            replaced.request,
            "replacement",
        ))
        .expect("CreateStream is client-allowed")
        .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                op: replaced.op,
                view: ADOPTED_VIEW,
                commit: 0,
                parent,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        })
}
