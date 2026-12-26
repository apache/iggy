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

//! Ownership, seek revocation, and concurrent commit regression tests for `PartitionReader`.

use super::*;
use crate::http::scripted_server::{Reply as HttpReply, ScriptedServer};

#[tokio::test]
async fn given_a_lost_read_when_a_later_commit_rules_it_out_should_not_accept_its_old_range() {
    let fed = FedReader::new(committing(builder_for(group())));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    let generation = progress.generation(PARTITION).unwrap();
    progress.record_committed_read(PARTITION, 4);
    progress.record_uncertain_read(PARTITION, 5, 3);
    progress.record_committed_read(PARTITION, 5);
    assert!(
        progress
            .verify_owner_offset(PARTITION, generation, Some(7))
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_stalled_http_store_when_draining_should_fail_by_the_deadline() {
    let server = ScriptedServer::start(vec![HttpReply::stall()]).await;
    let mut fed = FedReader::new(
        builder_with(ClientWrapper::Http(server.client()), consumer(), None)
            .partitions([PARTITION])
            .options(auto(None, CommitAfter::Delivery)),
    );
    fed.reader.count(
        fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT),
        1,
        true,
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    let result = timeout(Duration::from_secs(3), fed.reader.flush_until(deadline))
        .await
        .unwrap();
    assert_eq!(result, Err(IggyError::TransientNotCommitted));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_manual_store_in_progress_when_draining_should_bound_the_commit_lock_wait() {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(
        standalone_on(client, [PARTITION]).options(auto(None, CommitAfter::Delivery)),
    );
    fed.reader.count(
        fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT),
        1,
        true,
    );
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let progress = Arc::clone(&fed.reader.shared.progress);
    let checkpoint = fed.checkpoint(PARTITION, LOWER_OFFSET, CONTEXT);
    let commit = tokio::spawn(async move { progress.commit(checkpoint).await });
    eventually("manual store sent", || {
        cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(2);
    let result = timeout(Duration::from_secs(3), fed.reader.flush_until(deadline))
        .await
        .unwrap();
    assert_eq!(result, Err(IggyError::TransientNotAccepted));
    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    commit.await.unwrap().unwrap();
    assert_eq!(stored_offsets(&cluster), [LOWER_OFFSET]);
}

#[tokio::test]
async fn given_a_partition_moved_away_and_back_between_refreshes_when_committing_old_checkpoint_should_not_overwrite_other_member_progress()
 {
    const OTHER_MEMBER_OFFSET: u64 = 150;
    let (client, cluster) = connect_to_one_replica().await;
    cluster.install_owner(CURRENT_OWNER);
    let mut fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    fed.send(Ok(vec![fed.batch(
        PARTITION,
        START_OFFSET..=DELIVERED_OFFSET,
        REPLACED_OWNER,
    )]));
    let old_checkpoint = fed.reader.next().await.unwrap().checkpoint().unwrap();
    // Another member owned the partition in between and committed offset 150.
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(OTHER_MEMBER_OFFSET))],
    );

    let committed = fed.reader.commit(old_checkpoint).await;

    assert!(
        matches!(
            committed,
            Err(IggyError::ConsumerGroupPartitionNotOwned(..))
        ),
        "old checkpoint must be refused when another member advanced offset: {committed:?}"
    );
    // Only the initial refused store under REPLACED_OWNER may have been attempted; never a
    // second store under CURRENT_OWNER that would overwrite 150 with 4.
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
}

#[tokio::test]
async fn given_a_session_change_with_other_member_progress_when_committing_old_checkpoint_should_not_overwrite_it()
 {
    const OTHER_MEMBER_OFFSET: u64 = 150;
    let (client, cluster) = connect_to_one_replica().await;
    cluster.install_owner(CURRENT_OWNER);
    let mut fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    fed.send(Ok(vec![fed.batch(
        PARTITION,
        START_OFFSET..=DELIVERED_OFFSET,
        REPLACED_OWNER,
    )]));
    let old_checkpoint = fed.reader.next().await.unwrap().checkpoint().unwrap();
    fed.progress().see_owner(PARTITION, REPLACED_OWNER);
    fed.progress().lose_owners();
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(OTHER_MEMBER_OFFSET))],
    );

    let committed = fed.reader.commit(old_checkpoint).await;

    assert!(
        matches!(
            committed,
            Err(IggyError::ConsumerGroupPartitionNotOwned(..))
        ),
        "old checkpoint after session change must not overwrite other member: {committed:?}"
    );
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_seek_store_held_across_revocation_when_partition_returns_should_not_resurrect_old_position()
 {
    const TARGET: u64 = 2;
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    let shared = Arc::clone(&fed.reader.shared);
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, None)],
    );
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let revoke = async {
        eventually("the seek store is on the wire", || {
            cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
        })
        .await;
        shared.progress.assign(&[], &[]);
        shared.set_partitions(&[]);
        cluster.release(STORE_CONSUMER_OFFSET_CODE);
    };

    let (sought, ()) = tokio::join!(
        fed.reader.seek(PARTITION, PollingStrategy::offset(TARGET)),
        revoke
    );
    assert_eq!(sought, Ok(()));
    assert_eq!(
        fed.progress().generation(PARTITION),
        None,
        "a seek finishing after revocation must not resurrect the revoked partition"
    );

    // Partition returns after another member advanced offset to 40.
    fed.assign(&[PARTITION]);
    assert!(
        fed.progress().take_seeks().is_empty(),
        "returned partition must not inherit the revoked seek position"
    );
    let closed = fed.reader.close().await;
    assert_eq!(closed, Ok(()));
    assert_eq!(
        stored_offsets(&cluster),
        [TARGET - 1],
        "close must not store the old seek offset after the partition returned"
    );
}

#[tokio::test(start_paused = true)]
async fn given_overlapping_commits_when_higher_offset_is_held_should_not_store_lower_offset() {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(standalone_on(client, [PARTITION]));
    let high = fed.checkpoint(PARTITION, STORED_OFFSET, CONTEXT);
    let low = fed.checkpoint(PARTITION, LOWER_OFFSET, CONTEXT);
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);

    let progress_high = Arc::clone(&fed.reader.shared.progress);
    let first = tokio::spawn(async move { progress_high.commit(high).await });
    eventually("high commit is on the wire", || {
        cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
    })
    .await;

    let progress_low = Arc::clone(&fed.reader.shared.progress);
    let second = tokio::spawn(async move { progress_low.commit(low).await });
    sleep(CANCEL_AFTER).await;
    cluster.release(STORE_CONSUMER_OFFSET_CODE);

    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(
        stored_offsets(&cluster),
        [STORED_OFFSET],
        "overlapping lower commit must not overwrite the higher offset"
    );
}
