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

use super::*;
use iggy_binary_protocol::ConsensusHeader;

const CLIENT: u128 = 1;
/// Its request is the one that [`DONOR_VIEW`] committed at [`DIVERGED_OP`].
const OTHER_CLIENT: u128 = 2;
const SESSION: u64 = 1;
/// The root user, which may create streams.
const ACTING_USER: u32 = 0;
const REPLICAS: u8 = 5;
const DONOR: u8 = 1;
const RECEIVER: u8 = 4;
const DONOR_VIEW: u32 = 1;
const SNAPSHOT_OP: u64 = 3;
const DIVERGED_OP: u64 = 4;

type ReplicaPlane = IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>;

/// The receiver journaled op 4 in view 0, where it never committed. View 1 gave
/// that op number to another request and committed it. The donor's commit point
/// counts entries of view 1, so it says nothing about the receiver's own op 4.
#[compio::test]
async fn given_a_donor_of_a_newer_view_when_installing_should_not_apply_a_stale_entry_as_committed()
{
    let directories: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let old_primary = replica(directories[0].path(), 0).await;
    let donor = replica(directories[1].path(), DONOR).await;
    let receiver = replica(directories[2].path(), RECEIVER).await;
    let mut old_view = Vec::new();
    for (request, name) in [(1, "s1"), (2, "s2"), (3, "s3"), (4, "stale")] {
        let prepare = old_primary
            .prepare_request(create_stream_request(CLIENT, request, name))
            .expect("CreateStream is client-allowed");
        old_primary
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &prepare);
        receiver.on_replicate(prepare.clone()).await;
        old_view.push(prepare);
    }
    let shared = &old_view[..usize::try_from(SNAPSHOT_OP).unwrap()];
    for prepare in shared {
        donor.on_replicate(prepare.clone()).await;
    }
    donor
        .consensus
        .as_ref()
        .unwrap()
        .advance_commit_max(SNAPSHOT_OP);
    let _: CommitWalkStop = donor.commit_journal().await;
    let mut snapshot = IggySnapshot::create(&*donor.mux_stm, SNAPSHOT_OP, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(donor.client_table.borrow().to_snapshot());
    let committed = old_primary
        .prepare_request(create_stream_request(OTHER_CLIENT, 1, "committed"))
        .expect("CreateStream is client-allowed")
        .transmute_header(|header: PrepareHeader, slot: &mut PrepareHeader| {
            *slot = PrepareHeader {
                op: DIVERGED_OP,
                view: DONOR_VIEW,
                parent: shared.last().unwrap().header().checksum,
                ..header
            };
            slot.checksum = slot.identity_checksum();
        });
    let committed_header = *committed.header();
    let donor_journal = donor.journal.as_ref().unwrap().handle();
    donor_journal.append(committed).await.unwrap();
    donor
        .consensus
        .as_ref()
        .unwrap()
        .advance_commit_max(DIVERGED_OP);
    let _: CommitWalkStop = donor.commit_journal().await;
    let table = ClientTable::from_snapshot(donor.client_table.borrow().to_snapshot()).unwrap();

    let consensus = receiver.consensus.as_ref().unwrap();
    let installed = receiver
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            DIVERGED_OP,
            DIVERGED_OP,
            DONOR_VIEW,
        )
        .await
        .unwrap();
    let _: CommitWalkStop = receiver.commit_journal().await;

    assert_eq!(installed.installed_frontier, SNAPSHOT_OP);
    assert_eq!(consensus.commit_min(), SNAPSHOT_OP);
    assert_eq!(consensus.commit_max(), SNAPSHOT_OP);
    // The next view must still be able to replace the entry.
    let announced = [committed_header, *shared.last().unwrap().header()];
    let start_view = start_view_of_the_donor(&announced);
    consensus
        .try_handle_start_view(
            PlaneKind::Metadata,
            start_view.header(),
            &start_view.as_slice()[size_of::<StartViewHeader>()..],
            |op| receiver.applied_header(op),
        )
        .expect("the view of the donor does not contradict the applied log");
    assert_eq!(consensus.view(), DONOR_VIEW);
}

/// The donor's view as a receiver of the same view sees it: its commit point
/// covers the receiver's own entries.
#[compio::test]
async fn given_a_donor_of_the_same_view_when_installing_should_apply_the_tail_it_committed() {
    let directories: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let primary = replica(directories[0].path(), 0).await;
    let donor = replica(directories[1].path(), DONOR).await;
    let receiver = replica(directories[2].path(), RECEIVER).await;
    let mut snapshot = None;
    for (request, name) in [(1, "s1"), (2, "s2"), (3, "s3"), (4, "s4")] {
        let prepare = primary
            .prepare_request(create_stream_request(CLIENT, request, name))
            .expect("CreateStream is client-allowed");
        primary
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &prepare);
        receiver.on_replicate(prepare.clone()).await;
        donor.on_replicate(prepare).await;
        donor
            .consensus
            .as_ref()
            .unwrap()
            .advance_commit_max(request);
        let _: CommitWalkStop = donor.commit_journal().await;
        if request == SNAPSHOT_OP {
            let mut taken = IggySnapshot::create(&*donor.mux_stm, SNAPSHOT_OP, 1).unwrap();
            taken.snapshot_mut().client_table = Some(donor.client_table.borrow().to_snapshot());
            snapshot = Some(taken);
        }
    }
    let table = ClientTable::from_snapshot(donor.client_table.borrow().to_snapshot()).unwrap();

    receiver
        .install_state_transfer(
            &snapshot.unwrap().encode().unwrap(),
            Vec::new(),
            table,
            DIVERGED_OP,
            DIVERGED_OP,
            0,
        )
        .await
        .unwrap();
    let _: CommitWalkStop = receiver.commit_journal().await;

    assert_eq!(
        receiver.consensus.as_ref().unwrap().commit_min(),
        DIVERGED_OP
    );
    assert_eq!(state_bytes(&receiver.mux_stm), state_bytes(&donor.mux_stm));
}

/// This replica may have acked the dropped entries in the view before, so its
/// vote must not count toward dropping them.
#[compio::test]
async fn given_an_unproven_log_when_an_install_drops_its_suffix_should_record_storage_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = transfer_receiver(directory.path(), true).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    assert!(!consensus.history_certified());
    assert!(!consensus.is_storage_recovering());
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), TRANSFER_FLOOR, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());

    metadata
        .install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            table,
            TRANSFER_FLOOR,
            TRANSFER_FLOOR,
            ADOPTED_VIEW,
        )
        .await
        .unwrap();

    let journal = metadata.journal.as_ref().unwrap().handle();
    assert!(
        (TRANSFER_FLOOR + 1..=TRANSFER_RECEIVER_HEAD)
            .all(|op| journal.header(usize::try_from(op).unwrap()).is_none())
    );
    assert!(consensus.is_storage_recovering());
    assert!(!consensus.storage_recovering_needs_persist());
}

/// Replica `id` in view 0, with the root user and the sessions of both clients.
async fn replica(directory: &Path, id: u8) -> ReplicaPlane {
    let metadata_dir = directory.join(crate::impls::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        id,
        REPLICAS,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        TestMux::default(),
        Some(directory.to_path_buf()),
    );
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    for client in [CLIENT, OTHER_CLIENT] {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                client,
                ACTING_USER,
                [0x5a; 32],
                register_reply(client, SESSION),
            )
            .unwrap();
    }
    metadata
}

/// The `StartView` of [`DONOR_VIEW`] that carries `headers`, newest first.
fn start_view_of_the_donor(headers: &[PrepareHeader]) -> Message<StartViewHeader> {
    let header_size = size_of::<StartViewHeader>();
    let total = header_size + size_of_val(headers);
    let mut message = Message::<StartViewHeader>::new(total);
    message.as_mut_slice()[header_size..].copy_from_slice(bytemuck::cast_slice(headers));
    let body_checksum = u128::from(iggy_common::calculate_checksum(
        &message.as_slice()[header_size..],
    ));
    message.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = 1;
        header.replica = DONOR;
        header.view = DONOR_VIEW;
        header.group = server_common::sharding::METADATA_GROUP;
        header.op = DIVERGED_OP;
        header.commit = DIVERGED_OP;
        header.size = u32::try_from(total).unwrap();
        header.checksum_body = body_checksum;
        header.seal();
    })
}
