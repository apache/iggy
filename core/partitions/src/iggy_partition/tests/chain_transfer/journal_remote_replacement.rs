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

async fn receiver_with_resident_prepares(
    root: &Path,
    count: u64,
) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>) {
    let (config, mut receiver) = Box::pin(receiver_on_disk(root)).await;
    receiver.runtime_options.messages_required_to_save = Some(100);
    for (op, record) in (1..).zip(segment_records(count)) {
        Box::pin(journal_send_record(&mut receiver, op, &record)).await;
    }
    (config, receiver)
}

#[compio::test]
async fn given_a_missing_remote_replacement_when_installing_should_keep_unflushed_committed_bytes()
{
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [6]);
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_resident_prepares(root.path(), 3)).await;
    receiver.consensus().advance_commit_max(3);
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.consensus().commit_min(), 3);
    let log = config.get_messages_path(1, 1, 0, 0);
    assert_eq!(file_len(Path::new(&log)), 0);
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(
        receiver.log.journal().inner.oldest_resident_offset(),
        Some(0)
    );
    let before = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
    assert_eq!((before.0, before.1), (Some(2), 1));
    assert_ne!(before.2, [] as [u8; 0]);

    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert_eq!(file_len(Path::new(&log)), 0);
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(receiver.consensus().commit_min(), 3);
    assert!(receiver.fatal().is_none());
    assert_eq!(
        Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await,
        before
    );
}

#[compio::test]
async fn given_an_inflight_commit_when_installing_should_check_its_remote_replacement() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_resident_prepares(root.path(), 3)).await;
    let staged = Box::pin(stage_install_logs(&receiver, &offer)).await;
    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);

    // Select the commit, but leave its application to the owner, which must
    // finish it before driving the queued install.
    receiver.consensus().advance_commit_max(3);
    assert!(matches!(
        receiver.resume_io(&config).await,
        crate::PartitionIoStep::Progress
    ));
    assert!(receiver.pending_commit.is_some());
    assert_eq!(receiver.consensus().commit_min(), 0);
    receiver
        .queue_state_transfer_install_with_chain(
            offer.commit_op,
            staged,
            &offer.offsets.1,
            Some(&offer.chain.as_ref().unwrap().1),
            0,
        )
        .unwrap();

    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert_eq!(receiver.consensus().commit_min(), 3);
    assert_eq!(
        file_len(Path::new(&config.get_messages_path(1, 1, 0, 0))),
        0
    );
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

#[compio::test]
async fn given_a_missing_remote_segment_overlapping_only_prepares_when_installing_should_succeed() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_resident_prepares(root.path(), 5)).await;
    receiver.consensus().advance_commit_max(3);
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(receiver.mint_frontier(), 5);
    let log = config.get_messages_path(1, 1, 0, 0);
    assert_eq!(file_len(Path::new(&log)), 0);

    // The receiver has prepared offset 4, but has not applied it. Only the
    // overlaps with committed offsets (0 through 2) need proof.
    lose(&store, 4, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(install_with_chain(
        &mut receiver,
        &offer,
        &offer.chain.as_ref().unwrap().1,
    ))
    .await
    .unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(outcome.applied_commit_op, offer.commit_op);
}
