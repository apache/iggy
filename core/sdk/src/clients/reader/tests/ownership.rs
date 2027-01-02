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

use super::super::progress::OwnerVerifyResult;
use super::*;
use crate::http::scripted_server::{Reply as HttpReply, ScriptedServer};
use iggy_binary_protocol::WirePollingStrategy;
use iggy_binary_protocol::codes::GET_PARTITION_EPOCH_ROUTE_CODE;
use iggy_binary_protocol::requests::messages::DeferredPollMessagesRequest;

#[tokio::test]
async fn given_a_lost_read_when_a_later_commit_rules_it_out_should_not_accept_its_old_range() {
    let fed = FedReader::new(committing(builder_for(group())));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    let generation = progress.generation(PARTITION).unwrap();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.record_committed_read(PARTITION, 4);
    progress.record_uncertain_read(PARTITION, 5..=7, 0);
    progress.record_committed_read(PARTITION, 5);
    progress.lose_owners();
    let token = progress.owner_verify_token(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, Some(7)),
        OwnerVerifyResult::Ended(_)
    ));
}

#[tokio::test]
async fn given_a_next_read_after_a_trim_when_a_store_succeeds_should_require_the_exact_offset() {
    let fed = FedReader::new(builder_for(group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    let generation = progress.generation(PARTITION).unwrap();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.observe_next_start(PARTITION, 20);
    progress.record_committed_read(PARTITION, 21);
    progress.lose_owners();
    let token = progress.owner_verify_token(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, Some(12)),
        OwnerVerifyResult::Ended(_)
    ));
}

#[tokio::test]
async fn given_an_unresolved_read_when_the_partition_leaves_should_identify_the_revoked_assignment()
{
    let mut fed = FedReader::new(committing(builder_for(group())));
    fed.assign(&[PARTITION]);
    let refusal = fed.refusal(PARTITION, IggyError::FetchProgressUncertain(42));
    fed.send(Err(refusal));
    fed.assign(&[]);
    fed.assign(&[PARTITION]);
    let report = fed.reader.next().await.unwrap_err();
    assert!(report.revoked);
    assert_eq!(report.first_missing, None);

    fed.send(Err(
        fed.refusal(PARTITION, IggyError::FetchProgressUncertain(43))
    ));
    assert!(!fed.reader.next().await.unwrap_err().revoked);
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
    fed.progress()
        .observe_initial_stored(PARTITION, START_OFFSET.checked_sub(1));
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
    fed.progress()
        .observe_initial_stored(PARTITION, START_OFFSET.checked_sub(1));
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
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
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

#[tokio::test]
async fn given_new_session_owner_already_seen_when_committing_stale_then_fresh_should_probe_only_once()
 {
    let (client, cluster) = connect_to_one_replica().await;
    cluster.install_owner(CURRENT_OWNER);
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.lose_owners();
    // Fetch loop already saw the new session's owner before the first stale commit arrives.
    progress.see_owner(PARTITION, CURRENT_OWNER);

    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, None)],
    );

    let first = fed.checkpoint(PARTITION, DELIVERED_OFFSET, REPLACED_OWNER);
    progress.commit(first).await.unwrap();
    assert_eq!(cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    assert_eq!(cluster.count(GET_CONSUMER_OFFSET_CODE), 1);
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);

    // Subsequent commits in the same session (both stale-context via renew and fresh-context)
    // must reuse the verified owner with zero extra probes or lookups.
    let second = fed.checkpoint(PARTITION, LOWER_OFFSET, REPLACED_OWNER);
    progress.commit(second).await.unwrap();
    let third = fed.checkpoint(PARTITION, STORED_OFFSET, CURRENT_OWNER);
    progress.commit(third).await.unwrap();
    assert_eq!(cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    assert_eq!(cluster.count(GET_CONSUMER_OFFSET_CODE), 1);
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 3);
}

#[tokio::test]
async fn given_a_store_racing_verify_owner_lookup_when_lookup_completes_should_drop_stale_answer() {
    let (client, cluster) = connect_to_one_replica().await;
    cluster.install_owner(CURRENT_OWNER);
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    let generation = progress.generation(PARTITION).unwrap();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.observe_initial_stored(PARTITION, Some(LOWER_OFFSET));
    progress.lose_owners();
    progress.see_owner(PARTITION, CURRENT_OWNER);

    // Lookup captures token before a non-stale store of STORED_OFFSET runs (which does not go
    // through the owner probe and leaves `partition` in `unverified_owners`).
    let token = progress.owner_verify_token(PARTITION).unwrap();
    progress
        .commit(fed.checkpoint(PARTITION, STORED_OFFSET, CURRENT_OWNER))
        .await
        .unwrap();
    // Stale lookup answer (LOWER_OFFSET) must not end the assignment.
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, Some(LOWER_OFFSET)),
        OwnerVerifyResult::Retry
    ));
    assert_eq!(progress.generation(PARTITION), Some(generation));

    // Re-running with the updated token and server value succeeds.
    let fresh_token = progress.owner_verify_token(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, fresh_token, Some(STORED_OFFSET)),
        OwnerVerifyResult::Verified
    ));
}

#[tokio::test]
async fn given_manual_reader_without_prior_lookup_or_store_when_session_changes_should_not_end_assignment()
 {
    let (client, _cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let generation = fed.progress().generation(PARTITION).unwrap();
    fed.send(Ok(vec![fed.batch(PARTITION, 10..=14, REPLACED_OWNER)]));
    let _batch = fed.reader.next().await.unwrap();
    fed.progress().see_owner(PARTITION, REPLACED_OWNER);
    fed.progress().lose_owners();

    let token = fed.progress().owner_verify_token(PARTITION).unwrap();
    // Server holds an unrelated offset (e.g. reader started at explicit offset or keeps offsets
    // externally); ownership record is empty so verify_owner_offset must keep the assignment.
    assert!(matches!(
        fed.progress()
            .verify_owner_offset(PARTITION, generation, token, Some(99)),
        OwnerVerifyResult::Verified
    ));
    assert_eq!(fed.progress().generation(PARTITION), Some(generation));
}

#[tokio::test(start_paused = true)]
async fn given_already_committed_counted_offset_when_draining_with_expired_deadline_should_succeed()
{
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(
        standalone_on(client, [PARTITION]).options(auto(None, CommitAfter::Delivery)),
    );
    let checkpoint = fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT);
    fed.reader.count(checkpoint, 1, true);
    fed.progress().commit(checkpoint).await.unwrap();
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);

    let expired = Instant::now();
    let result = fed.reader.flush_until(expired).await;
    assert_eq!(result, Ok(()));
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
}

#[tokio::test]
async fn given_probe_lookup_failure_with_unchanged_assignment_when_committing_should_return_lookup_error()
 {
    let (client, cluster) = connect_to_one_replica().await;
    cluster.install_owner(CURRENT_OWNER);
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.lose_owners();
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );

    let checkpoint = fed.checkpoint(PARTITION, LOWER_OFFSET, REPLACED_OWNER);
    let err = progress.commit(checkpoint).await.unwrap_err();
    assert_eq!(err, IggyError::Unauthorized);
}

#[tokio::test]
async fn given_a_confirmed_group_store_when_another_member_deletes_it_should_reject_the_old_checkpoint()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress
        .commit(fed.checkpoint(PARTITION, LOWER_OFFSET, REPLACED_OWNER))
        .await
        .unwrap();
    let pending = fed.checkpoint(PARTITION, STORED_OFFSET, REPLACED_OWNER);
    progress.lose_owners();
    cluster.install_owner(CURRENT_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, None)],
    );
    assert!(matches!(
        progress.commit(pending).await,
        Err(IggyError::ConsumerGroupPartitionNotOwned(..))
    ));
    assert_eq!(stored_offsets(&cluster), [LOWER_OFFSET]);
}

#[tokio::test]
async fn given_a_delayed_checkpoint_when_a_higher_commit_has_a_new_owner_should_keep_the_higher_offset()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    let old = fed.checkpoint(PARTITION, LOWER_OFFSET, REPLACED_OWNER);
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.lose_owners();
    cluster.install_owner(CURRENT_OWNER);
    progress.see_owner(PARTITION, CURRENT_OWNER);
    progress
        .commit(fed.checkpoint(PARTITION, STORED_OFFSET, CURRENT_OWNER))
        .await
        .unwrap();
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(STORED_OFFSET))],
    );
    progress.commit(old).await.unwrap();
    assert_eq!(stored_offsets(&cluster), [STORED_OFFSET]);
    assert_eq!(
        progress.last_committed(PARTITION).unwrap().offset(),
        STORED_OFFSET
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_on_read_seek_when_the_assignment_changes_during_lookup_should_not_write_to_the_new_owner()
 {
    for target in [0, SEEK_OFFSET] {
        let (client, cluster) = connect_to_one_replica().await;
        let mut fed = FedReader::new(committing(builder_on(client, group())));
        fed.assign(&[PARTITION]);
        let shared = Arc::clone(&fed.reader.shared);
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, Some(STORED_OFFSET))],
        );
        cluster.hold(GET_CONSUMER_OFFSET_CODE);
        let reassign = async {
            eventually("offset lookup sent", || {
                cluster.count(GET_CONSUMER_OFFSET_CODE) == 1
            })
            .await;
            shared.progress.assign(&[], &[]);
            shared.progress.assign(&[PARTITION], &[]);
            cluster.release(GET_CONSUMER_OFFSET_CODE);
        };
        let (result, ()) = tokio::join!(
            fed.reader.seek(PARTITION, PollingStrategy::offset(target)),
            reassign
        );
        assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
        assert_eq!(cluster.count(DELETE_CONSUMER_OFFSET_CODE), 0);
        assert!(matches!(
            result,
            Err(IggyError::ConsumerGroupPartitionNotOwned(..))
        ));
        assert_eq!(fed.progress().take_seeks(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_unresolved_delete_when_the_owner_changes_should_allow_the_missing_offset_until_the_next_store()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    let generation = progress.generation(PARTITION).unwrap();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.record_committed_read(PARTITION, STORED_OFFSET);
    cluster.script(
        &endpoint(PRIMARY),
        DELETE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );
    assert!(matches!(
        progress.delete_offset(Some(PARTITION)).await,
        Err(IggyError::OperationUncertain(_))
    ));
    progress.lose_owners();
    let token = progress.owner_verify_token(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, None),
        OwnerVerifyResult::Verified
    ));
    progress.record_committed_read(PARTITION, LOWER_OFFSET);
    progress.lose_owners();
    let token = progress.owner_verify_token(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, None),
        OwnerVerifyResult::Ended(_)
    ));
}

#[tokio::test]
async fn given_an_on_read_seek_when_the_captured_owner_is_refused_should_not_retry_as_its_successor()
 {
    for target in [0, SEEK_OFFSET] {
        let (client, cluster) = connect_to_one_replica().await;
        let mut fed = FedReader::new(committing(builder_on(client, group())));
        fed.assign(&[PARTITION]);
        fed.progress()
            .deliver(&fed.checkpoint(PARTITION, STORED_OFFSET, REPLACED_OWNER));
        cluster.install_owner(CURRENT_OWNER);
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(PARTITION, &[], CURRENT_OWNER)],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            repeat_n(lookup_answer(PARTITION, Some(STORED_OFFSET)), 2),
        );
        let result = fed
            .reader
            .seek(PARTITION, PollingStrategy::offset(target))
            .await;
        assert!(matches!(
            result,
            Err(IggyError::ConsumerGroupPartitionNotOwned(..))
        ));
        let code = if target == 0 {
            DELETE_CONSUMER_OFFSET_CODE
        } else {
            STORE_CONSUMER_OFFSET_CODE
        };
        assert_eq!(histories(&cluster, code), [history(REPLACED_OWNER)]);
        assert_eq!(fed.progress().take_seeks(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_seek_reply_when_the_assignment_has_returned_should_not_credit_the_old_write()
{
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    let progress = Arc::clone(&fed.reader.shared.progress);
    progress.deliver(&fed.checkpoint(PARTITION, LOWER_OFFSET, REPLACED_OWNER));
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );
    let reassign = async {
        eventually("seek store sent", || {
            cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
        })
        .await;
        progress.assign(&[], &[]);
        progress.assign(&[PARTITION], &[]);
        progress.see_owner(PARTITION, CURRENT_OWNER);
        progress.record_committed_read(PARTITION, STORED_OFFSET);
    };
    let (result, ()) = tokio::join!(
        fed.reader
            .seek(PARTITION, PollingStrategy::offset(SEEK_OFFSET)),
        reassign
    );
    assert_eq!(result, Err(IggyError::TransientNotCommitted));
    let generation = progress.generation(PARTITION).unwrap();
    progress.lose_owners();
    let token = progress.owner_verify_token(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, Some(SEEK_OFFSET - 1)),
        OwnerVerifyResult::Ended(_)
    ));
}

#[tokio::test]
async fn given_two_owner_changes_when_committing_a_lower_checkpoint_should_keep_the_higher_offset()
{
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    progress.observe_initial_stored(PARTITION, None);
    let high = fed.checkpoint(PARTITION, STORED_OFFSET, REPLACED_OWNER);
    let low = fed.checkpoint(PARTITION, LOWER_OFFSET, REPLACED_OWNER);
    for (owner, stored, checkpoint) in [
        (NEW_OWNER, None, high),
        (CURRENT_OWNER, Some(STORED_OFFSET), low),
    ] {
        progress.lose_owners();
        cluster.install_owner(owner);
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(PARTITION, &[], owner)],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, stored)],
        );
        progress.commit(checkpoint).await.unwrap();
    }
    assert_eq!(stored_offsets(&cluster), [STORED_OFFSET]);
}

#[tokio::test(start_paused = true)]
async fn given_an_empty_timestamp_probe_when_the_partition_returns_should_reject_the_stale_seek() {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    let shared = Arc::clone(&fed.reader.shared);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], REPLACED_OWNER)],
    );
    cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
    let reassign = async {
        eventually("timestamp probe sent", || {
            cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
        })
        .await;
        shared.progress.assign(&[], &[]);
        shared.progress.assign(&[PARTITION], &[]);
        cluster.release(POLL_MESSAGES_DEFERRED_CODE);
    };
    let start = PollingStrategy::timestamp(iggy_common::IggyTimestamp::from(42_u64));
    let (result, ()) = tokio::join!(fed.reader.seek(PARTITION, start), reassign);
    assert!(matches!(
        result,
        Err(IggyError::ConsumerGroupPartitionNotOwned(..))
    ));
    assert_eq!(fed.progress().take_seeks(), []);
}

#[tokio::test]
async fn given_a_lost_first_explicit_on_read_when_another_member_advanced_should_not_rewind_on_close()
 {
    const EXPLICIT_START: u64 = 10;
    const OTHER_MEMBER_OFFSET: u64 = 50;
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    fed.progress()
        .record_uncertain_read(PARTITION, EXPLICIT_START..=EXPLICIT_START + 1, 0);
    fed.progress().remember_undecoded(Checkpoint::new(
        PARTITION,
        EXPLICIT_START,
        PartitionContext::default(),
    ));
    cluster.install_owner(CURRENT_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(
            PARTITION,
            &[EXPLICIT_START],
            CURRENT_OWNER,
        )],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(OTHER_MEMBER_OFFSET))],
    );

    fed.reader.close().await.unwrap();

    assert!(
        stored_offsets(&cluster).is_empty(),
        "close must not rewind past a lost explicit read when another member moved the offset"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_seek_reply_before_delivery_when_another_member_advanced_should_not_restore_on_close()
 {
    const BEFORE: u64 = 5;
    const TARGET: u64 = 20;
    const OTHER_MEMBER_OFFSET: u64 = 50;
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    cluster.install_owner(REPLACED_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [
            polled_answer_in(PARTITION, &[], REPLACED_OWNER),
            polled_answer_in(PARTITION, &[], CURRENT_OWNER),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [
            lookup_answer(PARTITION, Some(BEFORE)),
            lookup_answer(PARTITION, Some(OTHER_MEMBER_OFFSET)),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    let sought = fed
        .reader
        .seek(PARTITION, PollingStrategy::offset(TARGET))
        .await;
    assert_eq!(sought, Err(IggyError::TransientNotCommitted));

    cluster.install_owner(CURRENT_OWNER);
    fed.reader.close().await.unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [TARGET - 1],
        "only the lost seek store may have been sent; close must not restore over another member"
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_store_retrying_route_lookup_when_drain_deadline_expires_should_abandon_it()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(
        standalone_on(client, [PARTITION])
            .options(auto(Some(CommitEvery::Message), CommitAfter::Delivery)),
    );
    // Prime the partition route so the first store attempt goes out immediately, then stall the
    // retry lookup triggered after the store becomes uncertain and hits `NotPrimary`.
    let _: Option<u64> = fed.progress().stored_offset(PARTITION).await.unwrap();
    let initial_lookups = cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE);
    cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::NotPrimary),
        ],
    );
    fed.reader.count(
        fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT),
        1,
        true,
    );
    eventually("retry lookup started", || {
        cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) > initial_lookups
    })
    .await;
    let op = cluster.received(STORE_CONSUMER_OFFSET_CODE)[0]
        .header
        .request;
    let deadline = Instant::now() + Duration::from_millis(50);
    let result = timeout(Duration::from_secs(2), fed.reader.flush_until(deadline))
        .await
        .expect(
            "flush_until must finish by the drain deadline without waiting for the stalled lookup",
        );
    assert_eq!(result, Err(IggyError::TransientNotCommitted));
    assert!(
        !fed.reader.config.client.retains_operation(op),
        "expired retry lookup must abandon the uncertain store and free the lane"
    );
    cluster.release(GET_PARTITION_EPOCH_ROUTE_CODE);
}

#[tokio::test]
async fn given_a_lost_explicit_on_read_when_a_trim_and_other_member_both_explain_stored_should_error_on_close()
 {
    const EXPLICIT_START: u64 = 10;
    const LOST_OP: u64 = 77;
    const FIRST_RETAINED: u64 = 49;
    const AMBIGUOUS_STORED: u64 = 50;
    const PROVED_OTHER_MEMBER_STORED: u64 = 55;

    // Both a retention trim to 49 (batch 49..=50) and another member's progress explain stored=50.
    {
        let (client, cluster) = connect_to_one_replica().await;
        let fed = FedReader::new(committing(builder_on(client, group())));
        fed.assign(&[PARTITION]);
        fed.progress().record_uncertain_read(
            PARTITION,
            EXPLICIT_START..=EXPLICIT_START + 1,
            LOST_OP,
        );
        fed.progress().remember_undecoded(Checkpoint::new(
            PARTITION,
            EXPLICIT_START,
            PartitionContext::default(),
        ));
        cluster.install_owner(CURRENT_OWNER);
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(
                PARTITION,
                &[FIRST_RETAINED],
                CURRENT_OWNER,
            )],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, Some(AMBIGUOUS_STORED))],
        );

        let closed = fed.reader.close().await;
        assert_eq!(closed, Err(IggyError::FetchProgressUncertain(LOST_OP)));
        assert_eq!(stored_offsets(&cluster), [0u64; 0]);
    }

    // Stored=55 exceeds first_retained + 1 (50), so only another member explains it.
    {
        let (client, cluster) = connect_to_one_replica().await;
        let fed = FedReader::new(committing(builder_on(client, group())));
        fed.assign(&[PARTITION]);
        fed.progress().record_uncertain_read(
            PARTITION,
            EXPLICIT_START..=EXPLICIT_START + 1,
            LOST_OP,
        );
        fed.progress().remember_undecoded(Checkpoint::new(
            PARTITION,
            EXPLICIT_START,
            PartitionContext::default(),
        ));
        cluster.install_owner(CURRENT_OWNER);
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(
                PARTITION,
                &[FIRST_RETAINED],
                CURRENT_OWNER,
            )],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, Some(PROVED_OTHER_MEMBER_STORED))],
        );

        fed.reader.close().await.unwrap();
        assert_eq!(stored_offsets(&cluster), [0u64; 0]);
    }
}

#[tokio::test]
async fn given_a_delayed_non_writing_seek_when_partition_leaves_and_returns_should_fail_not_owned()
{
    let mut fed = FedReader::new(committing(builder_for(group())));
    fed.assign(&[PARTITION]);
    let progress = Arc::clone(&fed.reader.shared.progress);
    let held = progress.take_turn(PARTITION).await.unwrap();

    let reassign = async {
        tokio::task::yield_now().await;
        progress.assign(&[], &[]);
        progress.assign(&[PARTITION], &[]);
        drop(held);
    };
    let (result, ()) = tokio::join!(
        fed.reader.seek(PARTITION, PollingStrategy::next()),
        reassign
    );

    assert!(matches!(
        result,
        Err(IggyError::ConsumerGroupPartitionNotOwned(_, PARTITION))
    ));
    assert_eq!(progress.take_seeks(), []);
}

#[tokio::test]
async fn given_a_manual_seek_when_partition_leaves_should_return_not_owned() {
    let mut fed = FedReader::new(builder_for(group()));
    fed.assign(&[PARTITION]);
    // Simulate partition revocation in `Progress` before `shared.partitions` updates.
    fed.progress().assign(&[], &[]);

    let result = fed.reader.seek(PARTITION, PollingStrategy::offset(5)).await;

    assert!(matches!(
        result,
        Err(IggyError::ConsumerGroupPartitionNotOwned(_, PARTITION))
    ));
}

#[tokio::test(start_paused = true)]
async fn given_zero_offset_drain_timeout_when_unsent_store_waits_for_partition_lane_should_not_wait_grace_period()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(
        standalone_on(client, [PARTITION])
            .options(auto(Some(CommitEvery::Message), CommitAfter::Delivery)),
    );
    // Warm route so the blocking write and the committer store both target the same partition lane.
    let _: Option<u64> = fed.progress().stored_offset(PARTITION).await.unwrap();
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);

    let blocker = tokio::spawn({
        let client = fed.reader.config.client.clone();
        async move {
            let _: Option<()> = client
                .store_consumer_offset(
                    &Consumer::default(),
                    &identifier(STREAM_ID),
                    &identifier(TOPIC_ID),
                    Some(PARTITION),
                    DELIVERED_OFFSET,
                )
                .await
                .ok();
        }
    });
    eventually("blocker entered partition lane", || {
        cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
    })
    .await;

    // Trigger an auto store that must wait in `enter_progress_lane` behind `blocker`.
    fed.reader.count(
        fed.checkpoint(PARTITION, DELIVERED_OFFSET + 1, CONTEXT),
        1,
        true,
    );
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(5)).await;

    let started = Instant::now();
    fed.reader.skip_flush().await;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_millis(200),
        "skip_flush must honor STORE_DEADLINE while waiting for the partition lane instead of waiting the 1s grace period (elapsed={elapsed:?})"
    );
    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    blocker.abort();
}

#[tokio::test]
async fn given_a_lost_read_and_other_member_progress_when_seeking_forward_without_trim_should_resume()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    fed.progress().record_committed_read(PARTITION, 4);
    fed.progress().record_uncertain_read(PARTITION, 5..=6, 0);

    cluster.install_owner(CURRENT_OWNER);
    // First probe from 5 returns offset 5 (nothing trimmed), stored offset is 19 (other member).
    // Second seek succeeds after assignment ended and stores 19.
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [
            polled_answer_in(PARTITION, &[5], CURRENT_OWNER),
            polled_answer_in(PARTITION, &[5], CURRENT_OWNER),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [
            lookup_answer(PARTITION, Some(19)),
            lookup_answer(PARTITION, Some(19)),
        ],
    );

    let first = fed
        .reader
        .seek(PARTITION, PollingStrategy::offset(20))
        .await;
    assert!(
        matches!(
            first,
            Err(IggyError::ConsumerGroupPartitionNotOwned(_, PARTITION))
        ),
        "untrimmed forward seek after another member advanced must end the assignment, got {first:?}"
    );

    let request = DeferredPollMessagesRequest::decode_from(
        &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0].body,
    )
    .unwrap();
    assert_eq!(request.poll.strategy, WirePollingStrategy::offset(5));
    let second = fed
        .reader
        .seek(PARTITION, PollingStrategy::offset(20))
        .await;
    assert_eq!(second, Ok(()));
    assert_eq!(stored_offsets(&cluster), [19]);
}

#[tokio::test]
async fn given_a_cancelled_store_when_owner_changes_should_keep_offset_as_uncertain_store() {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    fed.progress().see_owner(PARTITION, REPLACED_OWNER);
    let checkpoint = fed.checkpoint(PARTITION, DELIVERED_OFFSET, REPLACED_OWNER);
    fed.progress().observe_initial_stored(PARTITION, Some(0));

    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let store_fut = fed.progress().commit(checkpoint);
    let timed_out = timeout(Duration::from_millis(50), store_fut).await;
    assert!(timed_out.is_err(), "held store should time out and drop");
    cluster.release(STORE_CONSUMER_OFFSET_CODE);

    fed.progress().lose_owners();
    let token = fed.progress().owner_verify_token(PARTITION).unwrap();
    let verified = fed.progress().verify_owner_offset(
        PARTITION,
        fed.progress().generation(PARTITION).unwrap(),
        token,
        Some(DELIVERED_OFFSET),
    );
    assert!(
        matches!(verified, OwnerVerifyResult::Verified),
        "dropped in-flight store must be remembered in uncertain_stores so owner verification accepts it"
    );
}

#[tokio::test]
async fn given_a_new_timestamp_owner_when_another_member_advanced_should_reject_the_seek() {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    fed.progress().record_committed_read(PARTITION, 4);
    fed.progress().see_owner(PARTITION, REPLACED_OWNER);
    fed.progress()
        .deliver(&fed.checkpoint(PARTITION, 4, REPLACED_OWNER));
    cluster.install_owner(CURRENT_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [
            polled_answer_in(PARTITION, &[7], CURRENT_OWNER),
            polled_answer_in(PARTITION, &[6], CURRENT_OWNER),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(19))],
    );
    let start = PollingStrategy::timestamp(iggy_common::IggyTimestamp::from(42_u64));
    let result = fed.reader.seek(PARTITION, start).await;
    assert!(
        matches!(result, Err(IggyError::ConsumerGroupPartitionNotOwned(..))),
        "{result:?}"
    );
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
    assert_eq!(cluster.count(GET_CONSUMER_OFFSET_CODE), 1);
}

#[tokio::test]
async fn given_a_refused_first_store_when_the_initial_offset_arrives_should_verify_it() {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(builder_on(client, group()));
    fed.assign(&[PARTITION]);
    let progress = fed.progress();
    progress.see_owner(PARTITION, REPLACED_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );
    let result = progress
        .store(fed.checkpoint(PARTITION, 7, REPLACED_OWNER))
        .await;
    assert_eq!(result, Err(IggyError::Unauthorized));
    progress.observe_initial_stored(PARTITION, Some(4));
    progress.lose_owners();
    let token = progress.owner_verify_token(PARTITION).unwrap();
    let generation = progress.generation(PARTITION).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(PARTITION, generation, token, Some(4)),
        OwnerVerifyResult::Verified
    ));
}

#[tokio::test(start_paused = true)]
async fn given_a_retired_checkpoint_when_cancelled_during_store_should_retry_before_close() {
    let server = ScriptedServer::start(vec![HttpReply::stall(), HttpReply::text(204, "")]).await;
    let fed = FedReader::new(
        builder_with(ClientWrapper::Http(server.client()), consumer(), None)
            .partitions([PARTITION])
            .options(auto(None, CommitAfter::Delivery)),
    );
    let progress = fed.progress();
    fed.reader.count(
        fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT),
        1,
        true,
    );
    progress.retire_counted(&[PARTITION]);
    assert!(
        timeout(Duration::from_secs(2), progress.flush_counted())
            .await
            .is_err()
    );
    assert_eq!(server.requests().len(), 1);
    progress.flush_counted().await.unwrap();
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn given_a_permanent_refusal_when_flushing_retired_offsets_should_not_retry() {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(
        standalone_on(client, [PARTITION]).options(auto(None, CommitAfter::Delivery)),
    );
    fed.reader.count(
        fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT),
        1,
        true,
    );
    fed.progress().retire_counted(&[PARTITION]);
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );
    assert_eq!(
        fed.progress().flush_counted().await,
        Err(IggyError::Unauthorized)
    );
    fed.progress().flush_counted().await.unwrap();
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_seek_and_a_trimmed_poll_when_closing_should_report_the_ambiguous_read() {
    let (client, cluster) = connect_to_one_replica().await;
    let mut fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    cluster.install_owner(REPLACED_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [
            polled_answer_in(PARTITION, &[], REPLACED_OWNER),
            polled_answer_in(PARTITION, &[49], CURRENT_OWNER),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [
            lookup_answer(PARTITION, Some(4)),
            lookup_answer(PARTITION, Some(50)),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );
    assert_eq!(
        fed.reader
            .seek(PARTITION, PollingStrategy::offset(20))
            .await,
        Err(IggyError::TransientNotCommitted)
    );
    fed.progress().record_uncertain_read(PARTITION, 5..=6, 73);
    cluster.install_owner(CURRENT_OWNER);
    assert_eq!(
        fed.reader.close().await,
        Err(IggyError::FetchProgressUncertain(73))
    );
    assert_eq!(stored_offsets(&cluster), [19]);
}

#[tokio::test]
async fn given_a_new_owner_batch_when_rewind_fails_should_never_store_the_older_delivery() {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(committing(builder_on(client, group())));
    fed.assign(&[PARTITION]);
    fed.progress()
        .deliver(&fed.checkpoint(PARTITION, 4, REPLACED_OWNER));
    fed.progress().see_owner(PARTITION, CURRENT_OWNER);
    fed.progress().record_committed_read(PARTITION, 13);
    cluster.install_owner(CURRENT_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );
    let batch = fed.batch(PARTITION, 12..=13, CURRENT_OWNER);
    let result = fed.progress().rewind(vec![batch], Some(&[PARTITION])).await;
    assert_eq!(result, Err(IggyError::Unauthorized));
    assert_eq!(stored_offsets(&cluster), [11]);
}

#[tokio::test(start_paused = true)]
async fn given_an_automatic_store_in_progress_when_manual_commit_has_caller_deadline_should_expire_without_a_second_store()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(
        standalone_on(client, [PARTITION]).options(auto(None, CommitAfter::Delivery)),
    );
    fed.reader
        .count(fed.checkpoint(PARTITION, LOWER_OFFSET, CONTEXT), 1, true);
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let auto_progress = Arc::clone(&fed.reader.shared.progress);
    let auto_flush = tokio::spawn(async move { auto_progress.flush_counted().await });
    eventually("automatic store sent", || {
        cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
    })
    .await;

    let started = Instant::now();
    let deadline = started + Duration::from_secs(2);
    let higher = fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT);
    let result = iggy_common::with_binary_deadline(deadline, fed.reader.commit(higher)).await;

    assert_eq!(result, Err(IggyError::TransientNotAccepted));
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(2),
        "manual commit must expire at the caller deadline while waiting on the partition lock"
    );
    assert_eq!(
        cluster.count(STORE_CONSUMER_OFFSET_CODE),
        1,
        "no second store may go out while the automatic store holds the partition lock"
    );

    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    auto_flush.await.unwrap().unwrap();
    assert_eq!(stored_offsets(&cluster), [LOWER_OFFSET]);
}

#[tokio::test(start_paused = true)]
async fn given_a_standalone_http_on_read_reader_when_timestamp_seek_stalls_under_caller_deadline_should_return_transient_not_accepted()
 {
    let server = ScriptedServer::start(vec![HttpReply::stall()]).await;
    let mut fed = FedReader::new(
        committing(builder_with(
            ClientWrapper::Http(server.client()),
            consumer(),
            None,
        ))
        .partitions([PARTITION]),
    );
    let started = Instant::now();
    let deadline = started + Duration::from_secs(2);
    let result = iggy_common::with_binary_deadline(deadline, async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        fed.reader
            .seek(PARTITION, PollingStrategy::timestamp(1.into()))
            .await
    })
    .await;

    assert_eq!(result, Err(IggyError::TransientNotAccepted));
    assert!(
        started.elapsed() <= Duration::from_secs(2) + Duration::from_millis(50),
        "HTTP timestamp probe must use only the remaining caller budget, elapsed={:?}",
        started.elapsed()
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0].line.starts_with("GET "),
        "no offset write may be sent after a timed-out timestamp probe: {requests:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_stalled_http_offset_write_under_caller_deadline_should_fail_transient_not_committed_without_retry()
 {
    let server = ScriptedServer::start(vec![HttpReply::stall()]).await;
    let fed = FedReader::new(
        builder_with(ClientWrapper::Http(server.client()), consumer(), None)
            .partitions([PARTITION]),
    );
    let checkpoint = fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT);
    let started = Instant::now();
    let deadline = started + Duration::from_secs(2);

    let result = iggy_common::with_binary_deadline(deadline, fed.reader.commit(checkpoint)).await;

    assert_eq!(result, Err(IggyError::TransientNotCommitted));
    assert!(
        started.elapsed() <= Duration::from_secs(2) + Duration::from_millis(50),
        "HTTP offset write must end at the caller deadline, elapsed={:?}",
        started.elapsed()
    );
    let requests = server.requests();
    assert_eq!(
        requests.len(),
        1,
        "a stalled HTTP PUT must not send a second request: {requests:?}"
    );
}

#[tokio::test]
async fn given_a_passed_caller_deadline_when_storing_over_http_in_a_tight_loop_should_let_another_task_run()
 {
    const MAX_ATTEMPTS: usize = 10_000;
    let server = ScriptedServer::start(Vec::new()).await;
    let fed = FedReader::new(
        builder_with(ClientWrapper::Http(server.client()), consumer(), None)
            .partitions([PARTITION]),
    );
    let progress = &fed.reader.shared.progress;
    let other = tokio::spawn(async {});

    let attempts = iggy_common::with_binary_deadline(Instant::now(), async {
        let mut attempts = 0;
        while !other.is_finished() {
            assert_eq!(
                progress.store_offset(PARTITION, DELIVERED_OFFSET).await,
                Err(IggyError::TransientNotAccepted)
            );
            attempts += 1;
            assert!(attempts < MAX_ATTEMPTS, "the other task never ran");
        }
        attempts
    })
    .await;

    assert!(attempts > 0, "the store must be refused at least once");
    assert!(server.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_lifecycle_busy_http_offset_writes_under_caller_deadline_should_stop_at_caller_deadline()
 {
    let replies = (0..20)
        .map(|_| HttpReply::error(503, &IggyError::LifecycleBusy))
        .collect();
    let server = ScriptedServer::start(replies).await;
    let fed = FedReader::new(
        builder_with(ClientWrapper::Http(server.client()), consumer(), None)
            .partitions([PARTITION]),
    );
    let checkpoint = fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT);
    let started = Instant::now();
    let deadline = started + Duration::from_millis(500);

    let result = iggy_common::with_binary_deadline(deadline, fed.reader.commit(checkpoint)).await;

    assert_eq!(result, Err(IggyError::LifecycleBusy));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "LifecycleBusy retries must stop by the caller deadline, elapsed={:?}",
        started.elapsed()
    );
    assert!(!server.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_reader_commit_vs_raw_client_store_should_abandon_only_reader_operation()
{
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(standalone_on(client, [PARTITION]));
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );
    let checkpoint = fed.checkpoint(PARTITION, DELIVERED_OFFSET, CONTEXT);
    let reader_result = fed.reader.commit(checkpoint).await;
    assert_eq!(
        reader_result,
        Err(IggyError::TransientNotCommitted),
        "reader commit must abandon its uncertain operation and return TransientNotCommitted"
    );

    // A later commit on the same partition must go out immediately without LaneBlocked.
    fed.reader.commit(checkpoint).await.unwrap();

    // In contrast, a raw client-level offset store retains its operation id so the caller can
    // resolve or abandon it explicitly.
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );
    let raw_client = &fed.reader.config.client;
    let raw_result = raw_client
        .store_consumer_offset(
            &consumer(),
            &iggy_common::Identifier::numeric(1).unwrap(),
            &iggy_common::Identifier::numeric(1).unwrap(),
            Some(PARTITION),
            DELIVERED_OFFSET + 1,
        )
        .await;
    let Err(IggyError::OperationUncertain(operation_id)) = raw_result else {
        panic!("raw client offset store must retain its operation id: {raw_result:?}");
    };
    assert_ne!(operation_id, 0);
    raw_client.abandon_operation(operation_id).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_an_in_flight_seek_write_when_second_seek_hits_caller_deadline_in_take_turn_should_return_transient_not_accepted()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(committing(standalone_on(client, [PARTITION])));
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);

    let progress_first = Arc::clone(&fed.reader.shared.progress);
    let first = tokio::spawn(async move {
        let hold = progress_first.hold(PARTITION).await?;
        hold.finish(async {
            // Keep the seek hold active while the second seek waits in take_turn.
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(())
        })
        .await
    });
    eventually("first seek holds the partition", || {
        fed.progress().held().contains(&PARTITION)
    })
    .await;

    let started = Instant::now();
    let deadline = started + Duration::from_secs(2);
    let second =
        iggy_common::with_binary_deadline(deadline, fed.reader.shared.progress.hold(PARTITION))
            .await;

    assert_eq!(second.err(), Some(IggyError::TransientNotAccepted));
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(2),
        "second seek waiting in take_turn must expire at the caller deadline"
    );

    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    first.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_an_attached_worker_when_seek_hits_caller_deadline_in_quiet_should_return_transient_not_accepted()
 {
    let (client, _cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(committing(standalone_on(client, [PARTITION])));
    // Attach without answering holds so `hold()` passes `take_turn` and waits in `quiet`.
    fed.progress().attach();

    let started = Instant::now();
    let deadline = started + Duration::from_secs(2);
    let result =
        iggy_common::with_binary_deadline(deadline, fed.reader.shared.progress.hold(PARTITION))
            .await;

    assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(2),
        "seek waiting in quiet must expire at the caller deadline"
    );
    assert!(
        !fed.progress().held().contains(&PARTITION),
        "dropped SeekHold after quiet timeout must release the partition hold"
    );
    fed.progress().detach();
}

#[tokio::test]
async fn given_on_read_reader_when_pause_demand_runs_should_clear_demand_without_cancelling_idle_reads()
 {
    let (client, _cluster) = connect_to_one_replica().await;
    let fed = FedReader::new(committing(standalone_on(client, [PARTITION])));
    fed.reader.shared.demand.store(true, ORDERING);

    assert!(fed.reader.pause_demand());
    assert!(!fed.reader.shared.demand.load(ORDERING));
    assert!(
        !fed.reader.shared.cancel_idle.load(ORDERING),
        "demand-only pause_logs must not cancel parked committing reads on idle logs"
    );

    fed.reader.shared.demand.store(true, ORDERING);
    assert!(fed.reader.end_wait());
    assert!(!fed.reader.shared.demand.load(ORDERING));
    assert!(
        fed.reader.shared.cancel_idle.load(ORDERING),
        "binding timeout end_wait must request cancellation of parked committing reads"
    );
}
