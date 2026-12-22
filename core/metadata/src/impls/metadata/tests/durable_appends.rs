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
