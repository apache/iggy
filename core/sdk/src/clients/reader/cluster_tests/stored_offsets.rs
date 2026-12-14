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

/// The server answers `Next` after its stored offset, so a partition with one never reads from
/// the start of the reader.
#[tokio::test(start_paused = true)]
async fn given_an_on_read_offset_start_and_a_stored_offset_when_reading_should_resume_after_the_stored_offset()
 {
    const STORED: u64 = 5;
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(STORED))],
    );
    script_initial_next(&cluster, &[(PARTITION, STORED + 1)]);
    script_fetches(&cluster, [served_answer(PARTITION, STORED + 1)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();

    let batch = next_batch(&mut reader).await;

    assert_eq!(partition_and_offsets(&batch), (PARTITION, vec![STORED + 1]));
    assert_eq!(
        read_starts(&cluster),
        [WirePollingStrategy::next(), next_at(STORED + 1)],
        "no read starts at offset 0"
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_on_read_offset_start_without_a_stored_offset_when_reading_should_read_from_the_start()
 {
    const START: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, [served_answer(PARTITION, START)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(START))
        .build()
        .await
        .unwrap();

    let batch = next_batch(&mut reader).await;

    assert_eq!(partition_and_offsets(&batch), (PARTITION, vec![START]));
    assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION)], vec![]));
    assert_eq!(read_starts(&cluster), [WirePollingStrategy::offset(START)]);
}

/// Each new assignment looks the offset up again, because the reads of the member moved it on.
#[tokio::test(start_paused = true)]
async fn given_an_on_read_member_assigned_a_partition_with_a_stored_offset_when_reading_should_resume_after_it_at_each_assignment()
 {
    const STORED: u64 = 5;
    let (client, cluster) = connect_to_three_replicas().await;
    let metadata_primary = endpoint(METADATA_PRIMARY);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_group(), GROUP_REFRESHES),
    );
    cluster.script(
        &metadata_primary,
        SYNC_CONSUMER_GROUP_CODE,
        [
            assignment(&[PARTITION]),
            assignment_at(GROUP_GENERATION + 1, &[]),
        ]
        .into_iter()
        .chain(repeat_n(
            assignment_at(GROUP_GENERATION + 2, &[PARTITION]),
            GROUP_REFRESHES,
        )),
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [STORED, STORED + 1].map(|stored| lookup_answer(PARTITION, Some(stored))),
    );
    script_initial_next(
        &cluster,
        &[(PARTITION, STORED + 1), (PARTITION, STORED + 2)],
    );
    script_fetches(
        &cluster,
        [
            served_answer(PARTITION, STORED + 1),
            served_answer(PARTITION, STORED + 2),
        ],
    );
    let mut reader = committing(member(client))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();

    let first = next_batch(&mut reader).await;
    sleep(ASSIGNMENT_REFRESH_INTERVAL * 2).await;
    let reassigned = next_batch(&mut reader).await;

    assert_eq!(partition_and_offsets(&first), (PARTITION, vec![STORED + 1]));
    assert_eq!(
        partition_and_offsets(&reassigned),
        (PARTITION, vec![STORED + 2])
    );
    assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION); 2], vec![]));
    assert_eq!(
        read_starts(&cluster),
        [
            WirePollingStrategy::next(),
            WirePollingStrategy::next(),
            next_at(STORED + 1),
            next_at(STORED + 2),
        ],
        "no read starts at offset 0"
    );
}
