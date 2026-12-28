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
use crate::driver::racks::{RACKS_REFRESH_BUDGET, RACKS_TTL};
use crate::quic::quic_client::QuicClient;
use crate::websocket::websocket_client::WebSocketClient;
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codes::{GET_NODE_RACKS_CODE, GET_PARTITIONS_CODE};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::system::{NodeRackResponse, NodeRacksResponse};
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_common::{
    QuicClientConfig, QuicClientConfigBuilder, TcpClientConfig, TcpClientConfigBuilder,
    WebSocketClientConfig, WebSocketClientConfigBuilder,
};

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
            .readiness_groups(&self.stream_id, &self.topic_id, partitions, false)
            .await
            .unwrap()
    }

    fn replica_reads(&self) -> Vec<Received> {
        self.cluster.received(FETCH_MESSAGES_FROM_REPLICA_CODE)
    }

    fn primary_reads(&self) -> Vec<Received> {
        self.cluster.received(FETCH_MESSAGES_CODE)
    }

    /// The node that reads `partition_id` now, which is [`PRIMARY`] while
    /// [`LOCAL`] is paused.
    fn read_node(&self, partition_id: u32) -> u8 {
        self.driver
            .racks()
            .reads(CLIENT_RACK, &self.stream_id, &self.topic_id, Instant::now())
            .node(partition_id, PRIMARY)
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
async fn given_a_client_rack_when_a_fetch_reads_a_chain_should_read_from_the_primary() {
    // Each connection keeps its own chains, so a link read on another node
    // would start over from its offset and serve the first batch again.
    for strategy in [
        WirePollingStrategy::chain_from(0),
        WirePollingStrategy::chain_after(0),
    ] {
        let f = Fixture::in_rack().await;
        f.groups(&[PARTITION_ID, 2]).await;
        let mut request = fetch([PARTITION_ID, 2], false, &WirePollingStrategy::offset(0));
        request.targets[1].strategy = strategy;

        f.driver.fetch_messages(&request).await.unwrap();

        assert!(f.replica_reads().is_empty());
        assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    }
}

#[tokio::test]
async fn given_a_client_rack_when_a_group_fetches_should_read_from_the_primary() {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;

    // A group read never leaves the primary, which holds its ownership: a
    // backup could serve a member after a rebalance handed its partition on.
    let request = FetchMessagesRequest {
        consumer: WireConsumer::consumer_group(WireIdentifier::numeric(1)),
        ..fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0))
    };
    f.driver.fetch_messages(&request).await.unwrap();

    assert!(f.replica_reads().is_empty());
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
}

#[tokio::test]
async fn given_no_client_rack_when_grouping_and_fetching_should_read_from_the_primary() {
    let f = Fixture::new().await;
    assert_eq!(
        f.driver
            .readiness_groups(&f.stream_id, &f.topic_id, &[LAGGING, PARTITION_ID], false)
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
async fn given_a_replica_that_misses_the_topic_when_the_topic_is_recreated_should_read_the_primary_under_the_first_incarnation()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Refuse(f.missing_topic())],
    );
    // A lookup after the refusal finds the topic recreated.
    *f.cluster.route.lock().unwrap() = Some(RECREATED);

    let result = f
        .driver
        .fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await;

    let incarnations = |reads: Vec<Received>| -> Vec<u64> {
        reads
            .iter()
            .flat_map(|read| {
                FetchMessagesRequest::decode_from(&read.body)
                    .unwrap()
                    .targets
            })
            .map(|target| target.incarnation)
            .collect()
    };
    assert_eq!(incarnations(f.replica_reads()), [ROUTE.incarnation]);
    assert_eq!(
        incarnations(f.primary_reads()),
        [ROUTE.incarnation],
        "the read on the primary names the history of the read on the replica: {result:?}"
    );
}

#[tokio::test]
async fn given_a_route_lookup_that_fails_when_reading_in_the_rack_should_read_from_the_primary_without_pausing_the_replica()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.driver
        .routes()
        .may_have_moved(&f.stream_id, &f.topic_id, &[PARTITION_ID]);
    // Every replica refuses one lookup, so the first one fails and the next
    // one finds the route again.
    for node in 0..REPLICAS {
        f.cluster.script(
            &endpoint(node),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            [Answer::Refuse(IggyError::TransientNotAccepted)],
        );
    }
    let request = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0));

    f.driver.fetch_messages(&request).await.unwrap();

    assert!(f.replica_reads().is_empty());
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    assert_eq!(
        f.read_node(PARTITION_ID),
        LOCAL,
        "a failed lookup tells nothing about the replica"
    );
}

#[tokio::test]
async fn given_a_replica_that_refuses_a_topic_when_fetching_should_pause_only_its_partitions() {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID, 2]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );

    f.driver
        .fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();

    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    // The topic refusal, which the primary answers the same way, pauses only
    // the partition of the request. The node still serves its other partitions.
    assert_eq!(f.read_node(PARTITION_ID), PRIMARY);
    assert_eq!(f.read_node(2), LOCAL);
}

#[tokio::test(start_paused = true)]
async fn given_a_session_refusal_from_the_replica_when_fetching_should_read_from_the_primary_without_pausing_the_replica()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    let binds = f.cluster.count(BIND_SESSION_CODE);
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Refuse(IggyError::Unauthenticated)],
    );
    let request = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0));

    f.driver.fetch_messages(&request).await.unwrap();

    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    assert_eq!(f.read_node(PARTITION_ID), LOCAL);
    eventually("the detached replica binds the same session again", || {
        f.cluster.count(BIND_SESSION_CODE) > binds
            && f.driver.links.ready_replicas().contains(&LOCAL)
    })
    .await;
    f.driver.fetch_messages(&request).await.unwrap();
    assert_eq!(
        endpoints(&f.replica_reads()),
        [endpoint(LOCAL), endpoint(LOCAL)]
    );
    assert_eq!(f.primary_reads().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_that_evicts_a_stale_client_when_fetching_should_read_from_the_primary_without_pausing_the_replica()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Evict(EvictionReason::StaleClient)],
    );

    f.driver
        .fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();

    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    assert_eq!(f.read_node(PARTITION_ID), LOCAL);
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_without_a_link_when_fetching_should_pause_it_and_read_from_the_primary_at_once()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.cluster.down.lock().unwrap().insert(endpoint(LOCAL));
    f.cluster.drop_connections(&endpoint(LOCAL));
    eventually("the link to the replica is gone", || {
        !f.driver.links.ready_replicas().contains(&LOCAL)
    })
    .await;
    // A read that waited for the replica would wait for a roster too.
    for node in 0..REPLICAS {
        f.cluster.script(
            &endpoint(node),
            GET_CLUSTER_METADATA_CODE,
            repeat_n(Answer::Silence, ENDLESS),
        );
    }

    timeout(
        CALLER_TIMEOUT,
        f.driver.fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        )),
    )
    .await
    .unwrap()
    .unwrap();

    assert!(f.replica_reads().is_empty());
    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    assert_eq!(f.read_node(PARTITION_ID), PRIMARY);
}

#[tokio::test]
async fn given_a_replica_reply_that_does_not_decode_when_fetching_should_pause_the_replica_and_read_from_the_primary()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Body(vec![1, 2, 3])],
    );
    let request = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0));

    let sections = f.driver.fetch_sections(&request).await.unwrap();
    f.driver.fetch_messages(&request).await.unwrap();

    assert!(sections.is_empty());
    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert_eq!(
        endpoints(&f.primary_reads()),
        [endpoint(PRIMARY), endpoint(PRIMARY)]
    );
}

#[tokio::test]
async fn given_a_raw_fetch_when_sending_should_read_it_as_a_typed_fetch_and_refuse_it_to_a_named_replica()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    let body = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0)).to_bytes();

    for code in [FETCH_MESSAGES_CODE, FETCH_MESSAGES_FROM_REPLICA_CODE] {
        assert_eq!(
            f.driver
                .send_to_replica(code, body.clone(), LOCAL)
                .await
                .unwrap_err(),
            IggyError::InvalidCommand,
            "{code}"
        );
        f.driver.send_raw(code, body.clone(), None).await.unwrap();
    }

    assert_eq!(
        endpoints(&f.replica_reads()),
        [endpoint(LOCAL), endpoint(LOCAL)]
    );
    assert!(f.primary_reads().is_empty());
}

#[test]
fn given_an_empty_client_rack_when_building_or_creating_a_client_should_refuse_it() {
    let empty = Some(String::new());

    assert_eq!(
        TcpClientConfigBuilder::new()
            .with_client_rack("")
            .build()
            .unwrap_err(),
        IggyError::InvalidConfiguration
    );
    assert_eq!(
        QuicClientConfigBuilder::new()
            .with_client_rack("")
            .build()
            .unwrap_err(),
        IggyError::InvalidConfiguration
    );
    assert_eq!(
        WebSocketClientConfigBuilder::new()
            .with_client_rack("")
            .build()
            .unwrap_err(),
        IggyError::InvalidConfiguration
    );
    assert_eq!(
        TcpClient::create(Arc::new(TcpClientConfig {
            client_rack: empty.clone(),
            ..TcpClientConfig::default()
        }))
        .unwrap_err(),
        IggyError::InvalidConfiguration
    );
    assert_eq!(
        QuicClient::create(Arc::new(QuicClientConfig {
            client_rack: empty.clone(),
            ..QuicClientConfig::default()
        }))
        .unwrap_err(),
        IggyError::InvalidConfiguration
    );
    assert_eq!(
        WebSocketClient::create(Arc::new(WebSocketClientConfig {
            client_rack: empty,
            ..WebSocketClientConfig::default()
        }))
        .unwrap_err(),
        IggyError::InvalidConfiguration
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

#[tokio::test]
async fn given_a_replica_whose_metadata_lags_when_fetching_should_read_from_the_primary_without_pausing_it()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    f.cluster.script(
        &endpoint(LOCAL),
        FETCH_MESSAGES_FROM_REPLICA_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    let request = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0));

    f.driver.fetch_messages(&request).await.unwrap();

    assert_eq!(endpoints(&f.primary_reads()), [endpoint(PRIMARY)]);
    assert_eq!(f.read_node(PARTITION_ID), LOCAL);
    f.driver.fetch_messages(&request).await.unwrap();
    assert_eq!(
        endpoints(&f.replica_reads()),
        [endpoint(LOCAL), endpoint(LOCAL)]
    );
    assert_eq!(f.primary_reads().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_primary_that_answered_nothing_for_longer_than_the_racks_ttl_when_fetching_should_still_read_in_the_rack()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    sleep(RACKS_TTL + Duration::from_secs(1)).await;

    f.driver
        .fetch_messages(&fetch(
            [PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();

    assert_eq!(endpoints(&f.replica_reads()), [endpoint(LOCAL)]);
    assert!(f.primary_reads().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_silent_metadata_primary_when_balancing_sends_or_grouping_reads_should_wait_at_most_the_refresh_budget()
 {
    let f = Fixture::in_rack().await;
    f.groups(&[PARTITION_ID]).await;
    sleep(RACKS_TTL).await;
    let metadata_primary = endpoint(f.driver.links.metadata_primary().unwrap());
    for code in [GET_NODE_RACKS_CODE, GET_PARTITIONS_CODE] {
        f.cluster.unscript(&metadata_primary, code);
        f.cluster
            .script(&metadata_primary, code, repeat_n(Answer::Silence, ENDLESS));
    }

    let started = Instant::now();
    f.driver
        .balanced_partitions(&f.stream_id, &f.topic_id, ROUTE.partitions_count)
        .await;
    assert!(started.elapsed() <= RACKS_REFRESH_BUDGET, "a balanced send");

    let started = Instant::now();
    assert_eq!(f.groups(&[PARTITION_ID]).await, [vec![PARTITION_ID]]);
    assert!(started.elapsed() <= RACKS_REFRESH_BUDGET, "a rack reader");
    assert_eq!(f.cluster.count(GET_PARTITIONS_CODE), 2);
}

#[tokio::test]
async fn given_a_reader_whose_fetches_need_the_primary_when_grouping_should_group_by_primary_without_a_rack_lookup()
 {
    let f = Fixture::in_rack().await;

    let groups = f
        .driver
        .readiness_groups(&f.stream_id, &f.topic_id, &[LAGGING, PARTITION_ID], true)
        .await
        .unwrap();

    assert_eq!(groups, [vec![LAGGING, PARTITION_ID]]);
    assert_eq!(f.cluster.count(GET_NODE_RACKS_CODE), 0);
    assert_eq!(f.cluster.count(GET_PARTITIONS_CODE), 0);
}
