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
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codes::{GET_NODE_RACKS_CODE, GET_PARTITIONS_CODE};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::system::{NodeRackResponse, NodeRacksResponse};
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;

const CLIENT_RACK: &str = "zone-a";

/// The backup in the rack of the client.
const LOCAL: u8 = 2;

/// A partition whose only in-sync replica in the rack of the client is
/// out of sync.
const LAGGING: u32 = 0;

impl Fixture {
    /// A client in [`CLIENT_RACK`] that holds only [`LOCAL`], while the
    /// other replicas, the primary among them, are in another rack. Every
    /// partition but [`LAGGING`] is in sync on every replica.
    async fn in_rack() -> Self {
        let Self {
            cluster,
            driver,
            stream_id,
            topic_id,
        } = Self::new().await;
        let racks = NodeRacksResponse {
            racks: (0..REPLICAS)
                .map(|node_id| NodeRackResponse {
                    node_id,
                    rack: WireName::new(if node_id == LOCAL {
                        CLIENT_RACK
                    } else {
                        "zone-b"
                    })
                    .unwrap(),
                })
                .collect(),
        };
        let partitions = PageResponse {
            items: (0..ROUTE.partitions_count)
                .map(|id| PartitionResponse {
                    id,
                    created_at: 0,
                    segments_count: 1,
                    current_offset: 0,
                    size_bytes: 0,
                    messages_count: 0,
                    context: PartitionContext::default(),
                    members: (0..REPLICAS).collect(),
                    in_sync_members: (0..REPLICAS)
                        .filter(|node| id != LAGGING || *node != LOCAL)
                        .collect(),
                })
                .collect(),
            next: None,
        };
        for node in 0..REPLICAS {
            cluster.script(
                &endpoint(node),
                GET_NODE_RACKS_CODE,
                repeat_n(Answer::Body(racks.to_bytes().to_vec()), ENDLESS),
            );
            cluster.script(
                &endpoint(node),
                GET_PARTITIONS_CODE,
                repeat_n(Answer::Body(partitions.to_bytes().to_vec()), ENDLESS),
            );
        }
        Self {
            cluster,
            driver: driver.with_client_rack(Some(CLIENT_RACK.to_owned())),
            stream_id,
            topic_id,
        }
    }

    async fn groups(&self, partitions: &[u32]) -> Vec<Vec<u32>> {
        self.driver
            .readiness_groups(&self.stream_id, &self.topic_id, partitions)
            .await
            .unwrap()
    }

    fn replica_reads(&self) -> Vec<Received> {
        self.cluster.received(FETCH_MESSAGES_FROM_REPLICA_CODE)
    }

    fn primary_reads(&self) -> Vec<Received> {
        self.cluster.received(FETCH_MESSAGES_CODE)
    }
}

#[tokio::test]
async fn given_a_client_rack_when_fetching_from_offsets_should_read_from_the_in_sync_backup_in_it()
{
    let f = Fixture::in_rack().await;
    assert_eq!(f.groups(&[PARTITION_ID, 2]).await, [vec![PARTITION_ID, 2]]);

    f.driver
        .fetch_messages(&fetch(
            [PARTITION_ID, 2],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();

    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert!(f.primary_reads().is_empty());
    let sent = FetchMessagesRequest::decode_from(&f.replica_reads()[0].body).unwrap();
    assert!(
        sent.targets
            .iter()
            .all(|target| target.incarnation == ROUTE.incarnation)
    );
}

#[tokio::test]
async fn given_a_client_rack_when_a_fetch_stores_or_reads_offsets_should_read_from_the_primary() {
    for (auto_commit, strategy) in [
        (true, WirePollingStrategy::offset(0)),
        (false, WirePollingStrategy::next()),
    ] {
        let f = Fixture::in_rack().await;
        f.groups(&[PARTITION_ID]).await;

        f.driver
            .fetch_messages(&fetch([PARTITION_ID], auto_commit, &strategy))
            .await
            .unwrap();

        assert!(f.replica_reads().is_empty());
        assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    }
}

#[tokio::test]
async fn given_no_client_rack_when_grouping_and_fetching_should_read_from_the_primary() {
    let f = Fixture::new().await;
    assert_eq!(
        f.driver
            .readiness_groups(&f.stream_id, &f.topic_id, &[LAGGING, PARTITION_ID])
            .await
            .unwrap(),
        [vec![LAGGING, PARTITION_ID]]
    );

    f.driver
        .fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();

    assert_eq!(f.cluster.count(GET_NODE_RACKS_CODE), 0);
    assert!(
        f.cluster
            .received(FETCH_MESSAGES_FROM_REPLICA_CODE)
            .is_empty()
    );
    assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 1);
}

#[tokio::test]
async fn given_a_backup_out_of_sync_when_grouping_should_read_that_partition_from_the_primary() {
    let f = Fixture::in_rack().await;

    assert_eq!(
        f.groups(&[LAGGING, PARTITION_ID]).await,
        [vec![LAGGING], vec![PARTITION_ID]]
    );

    f.driver
        .fetch_messages(&fetch([LAGGING], false, &WirePollingStrategy::offset(0)))
        .await
        .unwrap();
    assert!(f.replica_reads().is_empty());
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
}

#[tokio::test]
async fn given_a_replica_that_fails_a_read_when_fetching_should_read_from_the_primary_for_a_while()
{
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Refuse(IggyError::InvalidCommand)],
    );
    let request = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0));

    f.driver.fetch_messages(&request).await.unwrap();
    f.driver.fetch_messages(&request).await.unwrap();

    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert_eq!(
        endpoints(&f.primary_reads()),
        [endpoint(PRIMARY), endpoint(PRIMARY)]
    );
}

#[tokio::test]
async fn given_a_replica_that_refuses_a_partition_when_fetching_should_keep_its_route_and_read_it_from_the_primary()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID, 2]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [fetched_body(&[
            (PARTITION_ID, IggyError::NotPrimary.as_code()),
            (2, STATUS_OK),
        ])],
    );
    let lookups = f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE);

    let sections = f
        .driver
        .fetch_sections(&fetch(
            [PARTITION_ID, 2],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();

    assert_eq!(sections[0].status, Err(IggyError::NotPrimary));
    assert_eq!(
        f.groups(&[PARTITION_ID, 2]).await,
        [vec![PARTITION_ID], vec![2]]
    );
    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), lookups);
    f.driver
        .fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();
    f.driver
        .fetch_messages(&fetch([2], false, &WirePollingStrategy::offset(0)))
        .await
        .unwrap();
    assert_eq!(
        endpoints(&f.replica_reads()),
        [endpoint(LOCAL), endpoint(LOCAL)]
    );
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_client_rack_when_balancing_sends_should_prefer_primaries_in_it_and_unseen_ones() {
    // The preferred partitions stay computed for a second.
    const RECOMPUTED: Duration = Duration::from_secs(1);
    let f = Fixture::in_rack().await;
    let partitions = ROUTE.partitions_count + 1;
    assert!(
        f.driver
            .balanced_partitions(&f.stream_id, &f.topic_id, partitions)
            .await
            .is_empty()
    );

    f.groups(&[0, 1, 2]).await;
    sleep(RECOMPUTED).await;
    assert!(
        f.driver
            .balanced_partitions(&f.stream_id, &f.topic_id, partitions)
            .await
            .is_empty()
    );

    let f = Fixture {
        driver: f.driver.with_client_rack(Some("zone-b".to_owned())),
        ..f
    };
    sleep(RECOMPUTED).await;
    assert_eq!(
        *f.driver
            .balanced_partitions(&f.stream_id, &f.topic_id, partitions)
            .await,
        [0, 1, 2, 3]
    );
}
