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

#[tokio::test(start_paused = true)]
async fn given_a_missing_group_when_building_should_return_the_join_error() {
    let (client, _cluster) = connect_to_three_replicas().await;

    let built = member(client).build().await;

    assert!(
        matches!(built, Err(IggyError::ConsumerGroupNameNotFound(..))),
        "{built:?}"
    );
}

/// A build abandons a join with an unknown outcome on the client at once, so the next build
/// joins again instead of finding the metadata lane blocked.
#[tokio::test(start_paused = true)]
async fn given_an_uncertain_join_when_building_again_should_abandon_it_and_join_again() {
    const BUILDS: usize = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    let metadata_primary = endpoint(METADATA_PRIMARY);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), BUILDS),
    );
    cluster.script(
        &metadata_primary,
        JOIN_CONSUMER_GROUP_CODE,
        [Answer::Silence, Answer::Commit(COMMIT_OP)],
    );
    let client = IggyRwLock::new(ClientWrapper::Tcp(client));
    let reader = || {
        ReaderBuilder::new(
            client.clone(),
            identifier(STREAM_ID),
            identifier(TOPIC_ID),
            group(),
            None,
        )
    };

    let lost = reader().build().await.err();
    let op = cluster.received(JOIN_CONSUMER_GROUP_CODE)[0].header.request;
    assert_eq!(lost, Some(IggyError::OperationUncertain(op)));
    assert!(
        !client.read().await.retains_operation(op).await,
        "the failed build abandons its join"
    );

    reader().build().await.unwrap();

    let joins = cluster.received(JOIN_CONSUMER_GROUP_CODE);
    assert_eq!(joins.len(), BUILDS);
    assert_ne!(joins[1].header.request, op, "the build sends a new join");
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_membership_when_the_join_fails_should_report_it_for_the_whole_reader() {
    let (client, cluster) = connect_to_three_replicas().await;
    // Only the join of `build()` finds the group.
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        [existing_group()],
    );
    let mut reader = member(client).build().await.unwrap();
    forget_membership(&reader);

    let refused = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();

    assert!(
        matches!(
            refused,
            Err(ReadError {
                partition_id: None,
                error: IggyError::ConsumerGroupNameNotFound(..),
                ..
            })
        ),
        "{refused:?}"
    );
}

/// The check passes before the join and finds another topic after it, so the member leaves.
#[tokio::test(start_paused = true)]
async fn given_a_topic_replaced_during_a_rejoin_when_reading_should_leave_and_report_it_missing() {
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), 2),
    );
    let mut reader = member(client).build().await.unwrap();
    let checks = AtomicUsize::new(0);
    reader
        .shared
        .membership
        .as_ref()
        .unwrap()
        .check_rejoins(Box::new(move || {
            let passes = checks.fetch_add(1, ORDERING) == 0;
            let checked = passes
                .then_some(())
                .ok_or_else(|| IggyError::StreamIdNotFound(identifier(STREAM_ID)));
            ready(checked).boxed()
        }));
    forget_membership(&reader);

    let refused = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();

    assert!(
        matches!(
            refused,
            Err(ReadError {
                partition_id: None,
                error: IggyError::StreamIdNotFound(_),
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 2);
    assert_eq!(cluster.count(LEAVE_CONSUMER_GROUP_CODE), 1);
}

/// A join after a lost session has an unknown outcome, and the reader closes before the next
/// refresh. The join abandoned it at once, so it does not block the leave.
#[tokio::test(start_paused = true)]
async fn given_a_join_with_an_unknown_outcome_when_closing_should_abandon_it_and_leave() {
    let (client, cluster) = connect_to_three_replicas().await;
    let metadata_primary = endpoint(METADATA_PRIMARY);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), 2),
    );
    cluster.script(
        &metadata_primary,
        JOIN_CONSUMER_GROUP_CODE,
        [Answer::Commit(COMMIT_OP), Answer::Silence],
    );
    let mut reader = member(client).build().await.unwrap();
    forget_membership(&reader);
    let lost = timeout(TEST_BUDGET, reader.next()).await.unwrap();
    let op = cluster.received(JOIN_CONSUMER_GROUP_CODE)[1].header.request;
    assert!(
        matches!(
            &lost,
            Err(ReadError {
                error: IggyError::OperationUncertain(uncertain),
                ..
            }) if *uncertain == op
        ),
        "{lost:?}"
    );

    let closed = reader.close().await;

    assert_eq!(closed, Ok(()));
    assert_eq!(
        cluster.count(JOIN_CONSUMER_GROUP_CODE),
        2,
        "the close does not resolve the join"
    );
    assert_eq!(cluster.count(LEAVE_CONSUMER_GROUP_CODE), 1);
}

/// The leave of the close has an unknown outcome, which blocks the metadata writes of the
/// client. The close abandons it, so a later metadata write of the application on the same
/// client goes out.
#[tokio::test(start_paused = true)]
async fn given_a_leave_with_an_unknown_outcome_when_the_client_writes_metadata_after_the_close_should_find_its_lane_free()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let metadata_primary = endpoint(METADATA_PRIMARY);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        [existing_group()],
    );
    cluster.script(
        &metadata_primary,
        LEAVE_CONSUMER_GROUP_CODE,
        [Answer::Silence],
    );
    let client = IggyRwLock::new(ClientWrapper::Tcp(client));
    let reader = ReaderBuilder::new(
        client.clone(),
        identifier(STREAM_ID),
        identifier(TOPIC_ID),
        group(),
        None,
    )
    .build()
    .await
    .unwrap();

    let closed = reader.close().await;
    let joined = client
        .read()
        .await
        .join_consumer_group(
            &identifier(STREAM_ID),
            &identifier(TOPIC_ID),
            &identifier(GROUP_ID),
        )
        .await;

    assert_eq!(closed, Ok(()));
    assert_eq!(cluster.count(LEAVE_CONSUMER_GROUP_CODE), 1);
    assert_eq!(joined, Ok(()));
}

#[tokio::test(start_paused = true)]
async fn given_a_failed_refresh_when_the_caller_asks_again_at_once_should_wait_its_retry_interval()
{
    const CALLS: u32 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    // Only the join of `build()` finds the group.
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        [existing_group()],
    );
    let mut reader = member(client).build().await.unwrap();
    forget_membership(&reader);
    timeout(POLL_TIMEOUT, reader.next())
        .await
        .unwrap()
        .unwrap_err();
    let refreshes = cluster.count(GET_CONSUMER_GROUP_CODE);
    let started = Instant::now();

    for _ in 0..CALLS {
        timeout(POLL_TIMEOUT, reader.next())
            .await
            .unwrap()
            .unwrap_err();
    }

    assert!(started.elapsed() >= RETRY_INTERVAL * CALLS);
    assert_eq!(
        cluster.count(GET_CONSUMER_GROUP_CODE),
        refreshes + usize::try_from(CALLS).unwrap(),
        "one refresh per failed call"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_member_unknown_to_the_server_when_refreshing_should_join_again_without_an_error() {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), GROUP_REFRESHES),
    );
    let not_member = IggyError::ConsumerGroupMemberNotFound(
        u32::default(),
        identifier(GROUP_ID),
        identifier(TOPIC_ID),
    );
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        SYNC_CONSUMER_GROUP_CODE,
        once(Answer::Refuse(not_member)).chain(repeat_n(assignment(&[PARTITION]), GROUP_REFRESHES)),
    );
    script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);
    let mut reader = member(client).build().await.unwrap();

    let read = timeout(TEST_BUDGET, reader.next()).await.unwrap();

    assert!(
        matches!(&read, Ok(batch) if partition_and_offsets(batch) == (PARTITION, vec![OFFSET])),
        "the refresh joins again instead of an error: {read:?}"
    );
    assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_join_whose_partition_becomes_pollable_later_when_reading_should_read_before_the_refresh_interval()
 {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), GROUP_REFRESHES),
    );
    // The partition log persists the new owner only after the first sync.
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        SYNC_CONSUMER_GROUP_CODE,
        once(assignment(&[])).chain(repeat_n(
            assignment_at(GROUP_GENERATION + 1, &[PARTITION]),
            GROUP_REFRESHES,
        )),
    );
    script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);
    let mut reader = member(client).build().await.unwrap();
    let started = Instant::now();

    let read = timeout(TEST_BUDGET, reader.next()).await.unwrap();

    assert!(
        matches!(&read, Ok(batch) if partition_and_offsets(batch) == (PARTITION, vec![OFFSET])),
        "{read:?} after {:?}: lookups {}, joins {}, syncs {}",
        started.elapsed(),
        cluster.count(GET_CONSUMER_GROUP_CODE),
        cluster.count(JOIN_CONSUMER_GROUP_CODE),
        cluster.count(SYNC_CONSUMER_GROUP_CODE)
    );
    assert!(
        started.elapsed() < ASSIGNMENT_REFRESH_INTERVAL,
        "the member asks again soon after the join, but read after {:?}",
        started.elapsed()
    );
}

/// A handover installs the owner of a partition in a metadata op after the join, and a sync
/// lists the partition once its replica applied that op. So a sync that changes the assignment
/// raises the metadata watermark to its commit, and a primary that has not applied the handover
/// refuses a later read as not accepted, not as not owned. A sync that changes nothing keeps the
/// watermark, so the reads of a settled member never wait for unrelated metadata.
#[tokio::test(start_paused = true)]
async fn given_syncs_at_rising_commits_when_reading_metadata_should_wait_only_for_the_syncs_that_changed_the_assignment()
 {
    const ADDED: u64 = 5;
    const UNCHANGED: u64 = ADDED + 1;
    const EXTENDED: u64 = UNCHANGED + 1;
    const NOT_A_MEMBER: u64 = EXTENDED + 1;
    let (client, cluster) = connect_to_three_replicas().await;
    let answers = [
        assignment_at_commit(ADDED, GROUP_GENERATION, &[PARTITION]),
        assignment_at_commit(UNCHANGED, GROUP_GENERATION, &[PARTITION]),
        assignment_at_commit(
            EXTENDED,
            GROUP_GENERATION + 1,
            &[OTHER_PARTITION, PARTITION],
        ),
        Answer::CommitBody(NOT_A_MEMBER, Vec::new()),
    ];
    let syncs = answers.len();
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        SYNC_CONSUMER_GROUP_CODE,
        answers,
    );
    let (stream, topic, group) = (
        identifier(STREAM_ID),
        identifier(TOPIC_ID),
        identifier(GROUP_ID),
    );
    let mut watermarks = Vec::with_capacity(syncs);

    for _ in 0..syncs {
        client
            .sync_consumer_group(&stream, &topic, &group)
            .await
            .unwrap();
        client
            .send_raw_with_response(GET_STREAMS_CODE, Bytes::new())
            .await
            .unwrap();
        let reads = cluster.received(GET_STREAMS_CODE);
        watermarks.push(reads.last().unwrap().header.minimum_metadata_op);
    }

    assert_eq!(watermarks, [ADDED, ADDED, EXTENDED, EXTENDED]);
}

#[tokio::test(start_paused = true)]
async fn given_an_assignment_that_stops_changing_when_refreshing_should_back_off_to_the_refresh_interval()
 {
    const SETTLED: Duration = Duration::from_secs(2);
    const INTERVALS: u32 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[PARTITION]);
    script_fetches(&cluster, []);
    let _reader = member(client).build().await.unwrap();
    sleep(SETTLED).await;
    let settled = cluster.count(SYNC_CONSUMER_GROUP_CODE);

    sleep(ASSIGNMENT_REFRESH_INTERVAL * INTERVALS).await;

    let refreshes = cluster.count(SYNC_CONSUMER_GROUP_CODE) - settled;
    assert!(
        refreshes <= usize::try_from(INTERVALS).unwrap() + 1,
        "one refresh per interval once the assignment settles, but {refreshes}"
    );
}

/// A store refused as not owned can follow a rebalance that the member did not see yet, so the
/// member asks for its assignment at once instead of at the next refresh.
#[tokio::test(start_paused = true)]
async fn given_a_commit_refused_as_not_owned_when_its_partition_stays_should_refresh_the_assignment_at_once()
 {
    const OFFSET: u64 = 2;
    const SETTLED: Duration = Duration::from_secs(3);
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[PARTITION]);
    let (mut section, records) = served(PARTITION, &[OFFSET], OFFSET + 1);
    section.context = CONTEXT;
    script_fetches(&cluster, [sections_answer(&[(section, records)])]);
    let mut reader = member(client).build().await.unwrap();
    let checkpoint = next_batch(&mut reader).await.checkpoint().unwrap();
    sleep(SETTLED).await;
    let settled = cluster.count(SYNC_CONSUMER_GROUP_CODE);
    eventually("a refresh at the settled interval", || {
        cluster.count(SYNC_CONSUMER_GROUP_CODE) > settled
    })
    .await;
    let refreshes = cluster.count(SYNC_CONSUMER_GROUP_CODE);
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::ConsumerGroupPartitionNotOwned(
            0, PARTITION,
        ))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[], CONTEXT)],
    );

    reader.commit(checkpoint).await.unwrap();
    sleep(ASSIGNMENT_REFRESH_INTERVAL / 2).await;

    assert_eq!(cluster.count(SYNC_CONSUMER_GROUP_CODE), refreshes + 1);
}

/// A refresh abandons a create or a join with an unknown outcome at once. The next refresh looks
/// the group up again, finds the group that the lost create made, and joins anew.
#[tokio::test(start_paused = true)]
async fn given_an_uncertain_group_mutation_when_the_refresh_joins_again_should_abandon_it_and_read()
{
    const OFFSET: u64 = 2;
    for mutation in [CREATE_CONSUMER_GROUP_CODE, JOIN_CONSUMER_GROUP_CODE] {
        let (client, cluster) = connect_to_three_replicas().await;
        let creates = mutation == CREATE_CONSUMER_GROUP_CODE;
        let metadata_primary = endpoint(METADATA_PRIMARY);
        let group_at_rejoin = if creates {
            Answer::Body(Vec::new())
        } else {
            existing_group()
        };
        cluster.script(
            &metadata_primary,
            GET_CONSUMER_GROUP_CODE,
            [existing_group(), group_at_rejoin, existing_group()],
        );
        // The join of `build()` goes through.
        let earlier_mutations = usize::from(!creates);
        if !creates {
            cluster.script(&metadata_primary, mutation, [Answer::Commit(COMMIT_OP)]);
        }
        cluster.script(
            &metadata_primary,
            mutation,
            [Answer::Silence, Answer::Commit(COMMIT_OP)],
        );
        cluster.script(
            &metadata_primary,
            SYNC_CONSUMER_GROUP_CODE,
            repeat_n(assignment(&[PARTITION]), GROUP_REFRESHES),
        );
        script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);
        // Auto-creation creates a group by its name only.
        let mut reader = builder_on(
            client,
            Consumer::group(Identifier::named(GROUP_NAME).unwrap()),
        )
        .retry_interval(RETRY_INTERVAL)
        .create_group(true)
        .build()
        .await
        .unwrap();
        forget_membership(&reader);

        let uncertain = timeout(TEST_BUDGET, reader.next()).await.unwrap();
        let read = timeout(TEST_BUDGET, reader.next()).await.unwrap();

        let requests = cluster.received(mutation);
        let op = requests[earlier_mutations].header.request;
        assert_eq!(
            uncertain.unwrap_err(),
            ReadError::new(None, IggyError::OperationUncertain(op)),
            "mutation {mutation}"
        );
        assert!(read.is_ok(), "mutation {mutation}: {read:?}");
        assert!(
            requests[earlier_mutations + 1..]
                .iter()
                .all(|later| later.header.request != op),
            "the next join replays nothing, mutation {mutation}"
        );
        assert!(
            !reader
                .config
                .client
                .read()
                .await
                .retains_operation(op)
                .await,
            "mutation {mutation}"
        );
    }
}

/// [`assignment_at`] as a replica read it at the metadata commit `commit`.
fn assignment_at_commit(commit: u64, generation: u64, partitions: &[u32]) -> Answer {
    Answer::CommitBody(commit, sync_body(generation, partitions))
}
