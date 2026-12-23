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

//! Several gateways on one real `iggy-server`, sharing their consumer groups through the
//! coordinator log.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

#[path = "common/codec.rs"]
mod codec;
#[path = "common/gateways.rs"]
mod gateways;
#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/poll_relay.rs"]
mod poll_relay;
#[path = "common/tcp.rs"]
mod tcp;
#[path = "common/wire.rs"]
mod wire;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use iggy::prelude::{
    Consumer, ConsumerGroupClient, GlobalPermissions, Identifier, IggyMessage, MessageClient,
    PartitionClient, Partitioning, Permissions, PollOptions, PollingStrategy, StreamClient,
    StreamCreateOptions, TopicClient, TopicCreateOptions, UserClient, UserCreateOptions,
    UserStatus,
};
use iggy_binary_protocol::codes::{
    GET_METADATA_CHANGES_CODE, GET_TOPIC_CODE, SYNC_CONSUMER_GROUP_CODE,
};
use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::{
    CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteGroupsRequest, DeleteGroupsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    DescribeClusterRequest, DescribeClusterResponse, DescribeGroupsRequest, DescribeGroupsResponse,
    GroupId, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse,
    ListGroupsRequest, ListGroupsResponse, MetadataRequest, MetadataResponse, OffsetCommitRequest,
    OffsetCommitResponse, OffsetDeleteRequest, OffsetDeleteResponse, OffsetFetchRequest,
    OffsetFetchResponse, SyncGroupRequest, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use secrecy::SecretString;
use serial_test::serial;
use tokio::sync::broadcast;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::auth::{AuthenticatedPrincipal, UserKey};
use iggy_gateway_kafka::bridge::{
    COORDINATOR_LEASE_GROUP, COORDINATOR_LOG_TOPIC, COORDINATOR_OWNER_TOPIC, IggyBridgeConfig,
    OffsetCalls, OffsetWrite, cluster_id_stream,
};
use iggy_gateway_kafka::coordinator::record::{Announcement, Body, FORMAT_VERSION, Record};
use iggy_gateway_kafka::coordinator::{
    Coordination, CoordinationConfig, ExpiryStep, PARTITIONS, partition_of_group,
};
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig, GroupHome};
use iggy_gateway_kafka::listener::{ListenerConfig, SecurityProtocol, parse_brokers};
use iggy_gateway_kafka::protocol::acl::PrincipalPermissions;
use iggy_gateway_kafka::protocol::api::{
    API_KEY_CREATE_PARTITIONS, API_KEY_CREATE_TOPICS, API_KEY_DELETE_GROUPS, API_KEY_DELETE_TOPICS,
    API_KEY_DESCRIBE_CLUSTER, API_KEY_DESCRIBE_GROUPS, API_KEY_JOIN_GROUP, API_KEY_LEAVE_GROUP,
    API_KEY_LIST_GROUPS, API_KEY_METADATA, API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_DELETE,
    API_KEY_OFFSET_FETCH, API_KEY_SYNC_GROUP, ConnectionState, ERROR_COORDINATOR_LOAD_IN_PROGRESS,
    ERROR_GROUP_AUTHORIZATION_FAILED, ERROR_NONE, ERROR_NOT_CONTROLLER, ERROR_NOT_COORDINATOR,
    ERROR_UNKNOWN_MEMBER_ID, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState, NO_CONTROLLER_ID,
    handle_connection_request,
};
use iggy_gateway_kafka::server::{BoundListener, bind_listener};
use iggy_gateway_kafka::{CoordinatorLog, GatewayConfig, KafkaGateway};

use gateways::{
    Gateway, LeaseHolder, SETTLE, TOPIC, agreed_coordinator, beside_a_silent_gateway,
    beside_a_silent_gateway_after, call, commit, connect, coordinators, create_topic, eventually,
    fetch, gateway_config, gateway_of, gateway_without_a_controller, heartbeat, join_and_sync,
    join_and_sync_for, join_and_sync_within, listed, named_controller, start_gateway,
    start_gateways,
};
use iggy_server::{TestServer, raw_client};
use poll_relay::PollRelay;

/// The longest session that the gateways of the expiry tests allow, and the one their members ask
/// for. A gateway deletes no expired offsets for that long after it took a partition over.
const SESSION: Duration = Duration::from_secs(6);
const SESSION_MS: i32 = 6_000;

/// Every partition of the coordinator log, for a relay to hold the polls of.
const LOG_PARTITIONS: &[u32] = &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_three_gateways_when_finding_coordinators_should_agree_and_spread_the_groups() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let gateways = start_gateways(&vec![server.test_config(); 3]).await;

    let groups: Vec<String> = (0..64).map(|n| format!("group-{n}")).collect();
    let named = eventually(SETTLE, "agreement on every coordinator", || async {
        let first = coordinators(gateways[0].addr, &groups).await?;
        for gateway in &gateways[1..] {
            if coordinators(gateway.addr, &groups).await? != first {
                return None;
            }
        }
        let nodes: BTreeSet<i32> = first.iter().copied().collect();
        (nodes.len() == 3).then_some(first)
    })
    .await;
    assert_eq!(named.len(), groups.len());

    for gateway in gateways {
        gateway.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_stable_group_when_its_coordinator_stops_should_keep_its_member_generation_and_offsets()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let mut gateways = start_gateways(&vec![server.test_config(); 2]).await;
    let group = "payments";

    let all: Vec<&Gateway> = gateways.iter().collect();
    let first = agreed_coordinator(&all, group).await;
    let coordinator = gateway_of(&gateways, first).addr;
    let (member_id, generation) = join_and_sync(coordinator, group).await;
    assert_eq!(
        commit(
            coordinator,
            group,
            &member_id,
            generation,
            42,
            "partition time 17"
        )
        .await,
        ERROR_NONE
    );
    assert_eq!(
        fetch(coordinator, group).await,
        (ERROR_NONE, 42, "partition time 17".to_string())
    );

    let at = gateways
        .iter()
        .position(|gateway| gateway.node_id == first)
        .expect("the coordinator");
    gateways.remove(at).stop().await;
    let successor = &gateways[0];
    // Until the successor claims the partition, it names the stopped gateway it last heard of.
    let groups = [group.to_string()];
    eventually(SETTLE, "the other gateway to take the group", || async {
        let named = coordinators(successor.addr, &groups).await?[0];
        (named == i32::from(successor.node_id)).then_some(())
    })
    .await;

    assert_eq!(
        heartbeat(successor.addr, group, &member_id, generation).await,
        ERROR_NONE,
        "the member keeps its id and generation, so it does not rebalance"
    );
    assert_eq!(
        fetch(successor.addr, group).await,
        (ERROR_NONE, 42, "partition time 17".to_string()),
        "the offset and its metadata move with the group"
    );
    let request = DescribeGroupsRequest::default()
        .with_groups(vec![GroupId(StrBytes::from_static_str(group))]);
    let described: DescribeGroupsResponse =
        call(successor.addr, API_KEY_DESCRIBE_GROUPS, 5, &request).await;
    let member = &described.groups[0].members[0];
    assert_eq!(
        (member.member_id.as_str(), member.client_id.as_str()),
        (member_id.as_str(), "coordinator-test"),
        "the member keeps the client id of its join"
    );

    for gateway in gateways {
        gateway.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_newer_claim_in_the_log_when_the_coordinator_reads_it_should_stop_and_load_again() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let gateways = start_gateways(&vec![server.test_config(); 1]).await;
    let gateway = &gateways[0];
    let group = "audit";

    agreed_coordinator(&[gateway], group).await;
    let (member_id, generation) = join_and_sync(gateway.addr, group).await;

    claim_elsewhere(&server, group).await;

    eventually(SETTLE, "the coordinator to stop", || async {
        let code = heartbeat(gateway.addr, group, &member_id, generation).await;
        (code != ERROR_NONE).then_some(code)
    })
    .await;
    // Iggy still gives it the partition, so it claims again above the foreign claim and loads
    // the group from the log.
    let code = eventually(
        SETTLE,
        "the coordinator to load the group again",
        || async {
            let code = heartbeat(gateway.addr, group, &member_id, generation).await;
            (code == ERROR_NONE || code == ERROR_NOT_COORDINATOR).then_some(code)
        },
    )
    .await;
    let code = if code == ERROR_NONE {
        code
    } else {
        eventually(SETTLE, "the group to come back", || async {
            let code = heartbeat(gateway.addr, group, &member_id, generation).await;
            (code == ERROR_NONE).then_some(code)
        })
        .await
    };
    assert_eq!(code, ERROR_NONE);

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// The connection that reads the log can hang while the others work. The gateway then does not
/// see that another one took a group over, and that one ends the session of a member that does not
/// come to it.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_log_reads_that_hang_when_another_gateway_claims_a_group_should_refuse_its_member() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, LOG_PARTITIONS).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let gateway = &gateways[0];
    let session = Duration::from_secs(6);
    agreed_coordinator(&[gateway], "short").await;
    agreed_coordinator(&[gateway], "long").await;
    let (short_id, short_generation) = join_and_sync_for(gateway.addr, "short", 6_000).await;
    let (long_id, long_generation) = join_and_sync(gateway.addr, "long").await;

    relay.stall(true);
    let stalled = Instant::now();
    // The relay passed the reads that wait in Iggy now, and they end within half a second.
    sleep(Duration::from_secs(1)).await;
    claim_elsewhere(&server, "short").await;
    let claimed = Instant::now();
    assert_eq!(
        heartbeat(gateway.addr, "short", &short_id, short_generation).await,
        ERROR_NONE,
        "the gateway does not see the claim"
    );

    let refusal = eventually(session, "a refusal of the short session", || async {
        let code = heartbeat(gateway.addr, "short", &short_id, short_generation).await;
        (code != ERROR_NONE).then_some(code)
    })
    .await;
    assert_eq!(refusal, ERROR_NOT_COORDINATOR);
    assert!(
        claimed.elapsed() < session * 2 / 3,
        "the member needs time to find the other gateway before its session there ends"
    );
    assert_eq!(
        leave(gateway.addr, "long", &long_id).await,
        ERROR_NOT_COORDINATOR,
        "a gateway that took the group over would keep the member"
    );
    assert_eq!(
        heartbeat(gateway.addr, "long", &long_id, long_generation).await,
        ERROR_NONE,
        "a longer session leaves its member more time, and the leave did not remove it"
    );

    eventually(SETTLE, "the gateway to give its partitions up", || async {
        let code = heartbeat(gateway.addr, "long", &long_id, long_generation).await;
        (code != ERROR_NONE).then_some(())
    })
    .await;
    assert!(
        stalled.elapsed() < Duration::from_secs(12),
        "10 s after the last read of the log, not after its first error"
    );

    relay.stall(false);
    for gateway in gateways {
        gateway.stop().await;
    }
}

/// The reads that wait for a record can hang while Iggy answers where the log ends. That shows the
/// gateway for each heartbeat that no other one took the group over.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_log_reads_that_hang_when_iggy_shows_no_other_claim_should_keep_the_member() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, LOG_PARTITIONS).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let gateway = &gateways[0];
    agreed_coordinator(&[gateway], "orders").await;
    let (member_id, generation) = join_and_sync_for(gateway.addr, "orders", 6_000).await;

    relay.stall_waits(true);
    let stalled = Instant::now();
    while stalled.elapsed() < Duration::from_secs(12) {
        assert_eq!(
            heartbeat(gateway.addr, "orders", &member_id, generation).await,
            ERROR_NONE,
            "after {:?}",
            stalled.elapsed()
        );
        sleep(Duration::from_millis(500)).await;
    }

    relay.stall_waits(false);
    for gateway in gateways {
        gateway.stop().await;
    }
}

/// On a slow link to Iggy the reads of the log work, but they show the claim of another gateway
/// late.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_slow_link_when_another_gateway_took_a_group_over_should_not_confirm_its_old_offset()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, LOG_PARTITIONS).await;
    let takeover = SlowTakeover::start(&server, &relay).await;

    // A commit of the offset that the slow gateway logged would write nothing.
    let (old, repeated) = tokio::join!(
        fetch(takeover.slow.addr, &takeover.group),
        commit_alone(takeover.slow.addr, &takeover.group, 42),
    );
    assert_eq!(old.0, ERROR_NOT_COORDINATOR, "{old:?}");
    assert_eq!(repeated, ERROR_NOT_COORDINATOR);
    assert_eq!(
        fetch(takeover.fast.addr, &takeover.group).await,
        (ERROR_NONE, 99, String::new())
    );

    takeover.stop(&relay).await;
}

/// The gateway asks Iggy for its share of the log on a connection of its own, which can be slow
/// while the others work.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_share_read_without_an_answer_when_a_partition_stops_should_load_it_again() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let gateway = &gateways[0];
    let group = "audit";
    agreed_coordinator(&[gateway], group).await;
    let (member_id, generation) = join_and_sync(gateway.addr, group).await;
    assert_eq!(listed_groups(gateway.addr).await, [group]);

    relay.lose_next(SYNC_CONSUMER_GROUP_CODE);
    eventually(SETTLE, "a read that gets no answer", || async {
        relay.lost().then_some(())
    })
    .await;
    claim_elsewhere(&server, group).await;
    eventually(SETTLE, "the gateway to stop the partition", || async {
        let code = heartbeat(gateway.addr, group, &member_id, generation).await;
        (code != ERROR_NONE).then_some(())
    })
    .await;
    assert_eq!(
        listed_groups(gateway.addr).await,
        Vec::<String>::new(),
        "the gateway refuses every call for the group"
    );

    // The read that got no answer fails after 15 s.
    let reload = Duration::from_secs(8);
    eventually(reload, "the gateway to load the group again", || async {
        let code = heartbeat(gateway.addr, group, &member_id, generation).await;
        (code == ERROR_NONE).then_some(())
    })
    .await;
    assert_eq!(listed_groups(gateway.addr).await, [group]);

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// Iggy answers `OffsetFetch` for a partition that the log holds no offset of, so a refused commit
/// must leave nothing there.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_commit_that_another_claim_refuses_when_fetching_should_answer_no_offset() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, LOG_PARTITIONS).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let addr = gateways[0].addr;
    let group = "payments";
    agreed_coordinator(&[&gateways[0]], group).await;

    relay.stall(true);
    // The relay passed the reads that wait in Iggy now, and they end within half a second.
    sleep(Duration::from_secs(1)).await;
    claim_elsewhere(&server, group).await;
    let refused = tokio::spawn(commit_alone(addr, group, 7));
    // More time than a store in Iggy takes, which waits for no read of the log.
    sleep(Duration::from_millis(500)).await;
    assert!(!refused.is_finished(), "the commit waits for the log");
    relay.stall(false);

    assert_eq!(
        refused.await.expect("the commit ends"),
        ERROR_NOT_COORDINATOR
    );
    assert!(
        !offset_group_exists(&raw_client(&server).await, group).await,
        "a refused commit stores nothing in Iggy"
    );
    let (_, offset, _) = eventually(SETTLE, "the gateway to load the group", || async {
        let answer = fetch(addr, group).await;
        (answer.0 == ERROR_NONE).then_some(answer)
    })
    .await;
    assert_eq!(offset, -1);

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// Iggy alone holds the offsets of these groups, as those from before the log. Another gateway took
/// the groups over, and the old owner has not read that yet. A deletion that it then refuses must
/// leave the offsets to the new owner.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_claim_that_the_old_owner_has_not_read_when_it_deletes_offsets_should_keep_them() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let (whole, single) = ("payments", "refunds");
    assert_ne!(
        partition_of_group(whole),
        partition_of_group(single),
        "each group needs a claim of its own"
    );
    for group in [whole, single] {
        store_in_iggy(&server, group, 0, 7).await;
    }
    let relay = PollRelay::start(&server, LOG_PARTITIONS).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let addr = gateways[0].addr;
    for group in [whole, single] {
        agreed_coordinator(&[&gateways[0]], group).await;
    }

    relay.stall(true);
    // The relay passed the reads that wait in Iggy now, and they end within half a second.
    sleep(Duration::from_secs(1)).await;
    for group in [whole, single] {
        claim_elsewhere(&server, group).await;
    }
    let group_deletion = tokio::spawn(delete_group(addr, whole));
    let offset_deletion = tokio::spawn(delete_offset(addr, single));
    // More time than a deletion in Iggy takes, which waits for no read of the log.
    sleep(Duration::from_secs(1)).await;
    assert!(
        !group_deletion.is_finished() && !offset_deletion.is_finished(),
        "the deletions wait for the log"
    );
    relay.stall(false);

    let refused = (
        group_deletion.await.expect("DeleteGroups ends"),
        offset_deletion.await.expect("OffsetDelete ends"),
    );
    assert_eq!(refused, (ERROR_NOT_COORDINATOR, ERROR_NOT_COORDINATOR));
    for group in [whole, single] {
        let (_, offset, _) = eventually(SETTLE, "the gateway to load the group", || async {
            let answer = fetch(addr, group).await;
            (answer.0 == ERROR_NONE).then_some(answer)
        })
        .await;
        assert_eq!(offset, 7, "{group}");
    }

    assert_eq!(delete_group(addr, whole).await, ERROR_NONE);
    assert_eq!(delete_offset(addr, single).await, ERROR_NONE);
    for group in [whole, single] {
        assert_eq!(fetch(addr, group).await, (ERROR_NONE, -1, String::new()));
    }
    assert!(!offset_group_exists(&raw_client(&server).await, whole).await);

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// The log takes a commit before Iggy, so Iggy can fail with the offset in the log. The client then
/// commits the offset again, and the log holds it already.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_an_offset_that_only_the_log_holds_when_it_commits_again_should_store_it_in_iggy() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let gateways = start_gateways(&[server.test_config()]).await;
    let addr = gateways[0].addr;
    let group = "payments";
    agreed_coordinator(&[&gateways[0]], group).await;
    let raw = raw_client(&server).await;
    assert_eq!(commit_alone(addr, group, 7).await, ERROR_NONE);
    let named = |name: &str| Identifier::named(name).expect("valid Iggy name");
    raw.delete_consumer_group(
        &named("kafka"),
        &named(TOPIC),
        &named(&format!("kafka.cg.{group}")),
    )
    .await
    .expect("delete the Iggy group");

    assert_eq!(commit_alone(addr, group, 7).await, ERROR_NONE);

    assert!(offset_group_exists(&raw, group).await);
    for gateway in gateways {
        gateway.stop().await;
    }
}

/// A commit for a topic that the gateway did not hear of yet waits for Iggy's change log. The group
/// can form its next generation meanwhile.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_commit_that_waits_when_the_next_generation_commits_should_keep_the_newer_offset() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let addr = gateways[0].addr;
    let group = "payments";
    agreed_coordinator(&[&gateways[0]], group).await;
    let (first, generation) = join_and_sync_within(addr, group, 30_000, 500).await;

    relay.stall_reads(Some(GET_METADATA_CHANGES_CODE));
    eventually(SETTLE, "a read of the change log that waits", || async {
        (relay.kept() > 0).then_some(())
    })
    .await;
    create_topic(server.test_config()).await;
    let late = tokio::spawn(async move { commit(addr, group, &first, generation, 100, "").await });
    // The first member does not join again, so the next generation forms without it.
    let (second, next) = join_and_sync_within(addr, group, 30_000, 500).await;
    assert_eq!(next, generation + 1);
    assert!(!late.is_finished(), "the commit waits for the change log");
    let newer = tokio::spawn(async move { commit(addr, group, &second, next, 200, "").await });
    relay.stall_reads(None);

    assert_eq!(newer.await.expect("the newer commit ends"), ERROR_NONE);
    assert_eq!(
        late.await.expect("the older commit ends"),
        ERROR_UNKNOWN_MEMBER_ID,
        "the next generation formed without its member"
    );
    assert_eq!(fetch(addr, group).await, (ERROR_NONE, 200, String::new()));

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// The next generation can commit the offset that the older commit carries. The log then holds it,
/// and the older commit writes nothing there. It waits for a second topic, which the gateway did not
/// hear of yet.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_commit_that_waits_when_the_next_generation_commits_the_same_should_refuse_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let addr = gateways[0].addr;
    let group = "payments";
    agreed_coordinator(&[&gateways[0]], group).await;
    let (first, generation) = join_and_sync_within(addr, group, 30_000, 500).await;

    relay.stall_reads(Some(GET_METADATA_CHANGES_CODE));
    eventually(SETTLE, "a read of the change log that waits", || async {
        (relay.kept() > 0).then_some(())
    })
    .await;
    let bridge = connect(server.test_config()).await;
    bridge
        .create_kafka_topic("unheard", 1)
        .await
        .expect("create the second topic");
    bridge.close().await.expect("close the bridge");
    let offset_of = |topic, partition_index, offset| {
        OffsetCommitRequestTopic::default()
            .with_name(TopicName(StrBytes::from_static_str(topic)))
            .with_partitions(vec![
                OffsetCommitRequestPartition::default()
                    .with_partition_index(partition_index)
                    .with_committed_offset(offset)
                    .with_committed_leader_epoch(-1)
                    .with_committed_metadata(Some(StrBytes::new())),
            ])
    };
    // The second topic has no partition 1, so only the offset of the first one goes to the log.
    let late = OffsetCommitRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group)))
        .with_generation_id_or_member_epoch(generation)
        .with_member_id(first)
        .with_topics(vec![offset_of(TOPIC, 0, 100), offset_of("unheard", 1, 1)]);
    let late = tokio::spawn(async move {
        let answer: OffsetCommitResponse = call(addr, API_KEY_OFFSET_COMMIT, 7, &late).await;
        answer
    });
    // The first member does not join again, so the next generation forms without it.
    let (second, next) = join_and_sync_within(addr, group, 30_000, 500).await;
    assert_eq!(next, generation + 1);
    assert_eq!(
        commit(addr, group, &second, next, 100, "").await,
        ERROR_NONE
    );
    assert!(!late.is_finished(), "the commit waits for the change log");
    relay.stall_reads(None);

    let answer = late.await.expect("the older commit ends");
    let codes: Vec<i16> = answer
        .topics
        .iter()
        .map(|topic| topic.partitions[0].error_code)
        .collect();
    assert_eq!(
        codes,
        [ERROR_UNKNOWN_MEMBER_ID, ERROR_UNKNOWN_TOPIC_OR_PARTITION],
        "the next generation formed without its member"
    );

    for gateway in gateways {
        gateway.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_two_gateways_when_creating_a_topic_should_refuse_it_off_the_controller() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let gateways = start_gateways(&vec![server.test_config(); 2]).await;

    let controller = eventually(SETTLE, "agreement on the controller", || async {
        let mut named = BTreeSet::new();
        for gateway in &gateways {
            named.insert(named_controller(gateway.addr).await);
        }
        let node = *named.first()?;
        (named.len() == 1)
            .then(|| u16::try_from(node).ok())
            .flatten()
    })
    .await;
    let other = gateways
        .iter()
        .find(|gateway| gateway.node_id != controller)
        .expect("a gateway that is not the controller");

    assert_eq!(create(other.addr, "created").await, ERROR_NOT_CONTROLLER);
    assert_eq!(
        create(gateway_of(&gateways, controller).addr, "created").await,
        ERROR_NONE
    );

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// A gateway reads who owns the log before it serves its first client. So it has no first moment
/// in which it takes itself for the controller.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_gateway_that_starts_when_adding_partitions_should_refuse_beside_the_controller() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
    let addrs = [0, 1].map(|at: usize| sockets[at].local_addr().expect("local addr"));
    let [first, second] = sockets;
    let config = |node_id| gateway_config(node_id, listed(&addrs));
    let controller = start_gateway(server.test_config(), config(1), first, addrs[0]).await;
    eventually(SETTLE, "the first gateway to be the controller", || async {
        adds_partitions(controller.addr).await.then_some(())
    })
    .await;

    let started = start_gateway(server.test_config(), config(2), second, addrs[1]).await;
    let until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < until {
        if adds_partitions(started.addr).await {
            assert!(
                !adds_partitions(controller.addr).await,
                "both gateways act as the controller"
            );
        }
        sleep(Duration::from_millis(5)).await;
    }
    assert!(
        adds_partitions(controller.addr).await,
        "the first gateway keeps log partition 0"
    );

    started.stop().await;
    controller.stop().await;
}

/// On a slow link a gateway reads late that another one took its place as the controller. If it went
/// by what it read, both would change topics meanwhile.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_next_controller_that_this_one_has_not_read_when_adding_partitions_should_refuse() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let gateway = beside_a_silent_gateway(relay.config(&server)).await;
    eventually(SETTLE, "the gateway to be the controller", || async {
        adds_partitions(gateway.addr).await.then_some(())
    })
    .await;

    relay.lag(Duration::from_secs(2));
    let next = Announcement {
        partition: 0,
        claim: 1_000_000,
        node_id: 2,
    };
    append(&server, COORDINATOR_OWNER_TOPIC, 0, next.encode()).await;
    assert!(!adds_partitions(gateway.addr).await);

    relay.lag(Duration::ZERO);
    gateway.stop().await;
}

/// Another gateway becomes the controller while the count that this one read is on its way here. It
/// goes by the same count, so only one of the two can add partitions to it.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_next_controller_that_went_by_the_same_count_when_adding_partitions_should_refuse()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let gateway = beside_a_silent_gateway_after(Duration::ZERO, relay.config(&server)).await;
    let addr = gateway.addr;
    eventually(SETTLE, "the gateway to add a partition", || async {
        (grow(addr, 3, false).await == ERROR_NONE).then_some(())
    })
    .await;

    relay.stall_read_replies(Some(GET_TOPIC_CODE));
    let kept = relay.kept();
    let late = tokio::spawn(async move { grow(addr, 4, false).await });
    eventually(SETTLE, "Iggy to answer the count", || async {
        (relay.kept() > kept).then_some(())
    })
    .await;
    let next = Announcement {
        partition: 0,
        claim: 1_000_000,
        node_id: 2,
    };
    append(&server, COORDINATOR_OWNER_TOPIC, 0, next.encode()).await;
    let (raw, stream, topic) = (
        raw_client(&server).await,
        Identifier::named("kafka").expect("stream name"),
        Identifier::named(TOPIC).expect("topic name"),
    );
    raw.create_partitions(&stream, &topic, 1)
        .await
        .expect("the next controller adds the partition");
    relay.stall_read_replies(None);

    assert_eq!(late.await.expect("an answer"), ERROR_NOT_CONTROLLER);
    let grown = raw
        .get_topic(&stream, &topic)
        .await
        .expect("read the topic");
    assert_eq!(grown.expect("the topic").partitions_count, 4);
    gateway.stop().await;
}

/// The controller before it can have begun to add partitions, so a new one does not go by a count
/// until that ended. The other changes of topics do not wait.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_new_controller_when_adding_partitions_should_first_wait_for_the_one_before_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let handover = Duration::from_secs(4);
    let gateway = beside_a_silent_gateway_after(handover, server.test_config()).await;
    let addr = gateway.addr;
    eventually(SETTLE, "the gateway to be the controller", || async {
        (named_controller(addr).await == 1).then_some(())
    })
    .await;
    let named = Instant::now();

    assert_eq!(grow(addr, 3, false).await, ERROR_NOT_CONTROLLER);
    assert_eq!(create(addr, "created").await, ERROR_NONE);
    eventually(SETTLE, "the gateway to add a partition", || async {
        (grow(addr, 3, false).await == ERROR_NONE).then_some(())
    })
    .await;
    assert!(
        named.elapsed() > handover / 2,
        "waited only {:?}",
        named.elapsed()
    );
    gateway.stop().await;
}

/// A lease member that never claims holds log partition 0, as Iggy holds the partitions of a
/// gateway that crashed until its session ends.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_controller_partition_without_an_owner_when_asked_should_name_no_controller() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let (gateway, holder) =
        gateway_without_a_controller(server.test_config(), raw_client(&server).await).await;
    let addr = gateway.addr;

    let described: DescribeClusterResponse = call(
        addr,
        API_KEY_DESCRIBE_CLUSTER,
        1,
        &DescribeClusterRequest::default(),
    )
    .await;
    assert_eq!(described.controller_id.0, NO_CONTROLLER_ID);
    assert!(!adds_partitions(addr).await);
    assert_eq!(create(addr, "created").await, ERROR_NOT_CONTROLLER);
    let request = DeleteTopicsRequest::default()
        .with_topic_names(vec![TopicName(StrBytes::from_static_str(TOPIC))])
        .with_timeout_ms(30_000);
    let deleted: DeleteTopicsResponse = call(addr, API_KEY_DELETE_TOPICS, 5, &request).await;
    assert_eq!(deleted.responses[0].error_code, ERROR_NOT_CONTROLLER);

    holder.leave().await;
    eventually(SETTLE, "the gateway to become the controller", || async {
        (named_controller(addr).await == 1).then_some(())
    })
    .await;
    assert_eq!(create(addr, "created").await, ERROR_NONE);

    gateway.stop().await;
}

/// A newer release wrote the log partition of the controller, and the controller is gone. The
/// gateway that is left cannot load that partition, so it never announces it.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_controller_that_is_gone_when_no_gateway_loads_its_partition_should_replace_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
    let addrs = [0, 1].map(|at: usize| sockets[at].local_addr().expect("local addr"));
    let [socket, newer_socket] = sockets;
    let config = |node_id| GatewayConfig {
        coordination: CoordinationConfig {
            announce_every: Duration::from_millis(500),
            owner_lifetime: Duration::from_secs(2),
            ..CoordinationConfig::default()
        },
        ..gateway_config(node_id, listed(&addrs))
    };
    let newer = start_gateway(server.test_config(), config(2), newer_socket, addrs[1]).await;
    eventually(SETTLE, "the first gateway to be the controller", || async {
        (named_controller(newer.addr).await == 2).then_some(())
    })
    .await;
    let gateway = start_gateway(server.test_config(), config(1), socket, addrs[0]).await;
    let record = Record {
        claim: 1,
        checkpoint: u64::MAX,
        body: Body::GroupOffsetsDeleted {
            group_id: "any".to_string(),
        },
    };
    let mut payload = record.encode().expect("a record encodes").to_vec();
    payload[0] = FORMAT_VERSION + 1;
    append(&server, COORDINATOR_LOG_TOPIC, 0, payload.into()).await;
    newer.stop().await;

    eventually(SETTLE, "the gateway to replace the controller", || async {
        (named_controller(gateway.addr).await == 1).then_some(())
    })
    .await;
    assert_eq!(create(gateway.addr, "created").await, ERROR_NONE);
    // It announced each of its partitions at another moment, and stays a broker until the last one
    // of them is too old.
    eventually(
        SETTLE,
        "the gateway that is gone to be no broker",
        || async {
            let request = MetadataRequest::default();
            let metadata: MetadataResponse =
                call(gateway.addr, API_KEY_METADATA, 9, &request).await;
            let brokers = metadata.brokers.iter().map(|broker| broker.node_id.0);
            brokers.eq([1]).then_some(())
        },
    )
    .await;

    gateway.stop().await;
}

/// Iggy can give a partition to a gateway that cannot load it. Its owner goes on serving it, and
/// must not count as gone.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_an_owner_outside_its_share_when_it_repeats_itself_should_stay_the_coordinator() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
    let addrs = [0, 1].map(|at: usize| sockets[at].local_addr().expect("local addr"));
    let [owner_socket, other_socket] = sockets;
    let lifetime = Duration::from_secs(2);
    let config = |node_id| GatewayConfig {
        coordination: CoordinationConfig {
            announce_every: Duration::from_millis(300),
            owner_lifetime: lifetime,
            ..CoordinationConfig::default()
        },
        ..gateway_config(node_id, listed(&addrs))
    };
    let owner = start_gateway(server.test_config(), config(1), owner_socket, addrs[0]).await;
    let groups: Vec<String> = (0..64).map(|n| format!("group-{n}")).collect();
    eventually(SETTLE, "the gateway to coordinate every group", || async {
        let named = coordinators(owner.addr, &groups).await?;
        named.iter().all(|node| *node == 1).then_some(())
    })
    .await;
    // Takes the upper half of the partitions, and keeps partition 8 when the next member joins.
    let holder = LeaseHolder::join(raw_client(&server).await, PARTITIONS as usize / 2).await;
    let other = start_gateway(server.test_config(), config(2), other_socket, addrs[1]).await;
    let moved = groups
        .into_iter()
        .find(|group| partition_of_group(group) == 8)
        .expect("a group of partition 8");
    let moved = [moved];

    let until = Instant::now() + 2 * lifetime;
    while Instant::now() < until {
        let named = coordinators(other.addr, &moved).await;
        assert_eq!(named, Some(vec![1]));
        sleep(Duration::from_millis(50)).await;
    }

    other.stop().await;
    owner.stop().await;
    holder.leave().await;
}

/// After an outage of Iggy, or a jump of its clock, the last announcement of a live owner can be
/// too old, and it repeats it only every 10 minutes.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_an_owner_that_counts_as_gone_when_it_reads_that_should_announce_itself_at_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
    let addrs = [0, 1].map(|at: usize| sockets[at].local_addr().expect("local addr"));
    let [socket, _silent] = sockets;
    let lifetime = Duration::from_secs(1);
    let config = GatewayConfig {
        coordination: CoordinationConfig {
            owner_lifetime: lifetime,
            ..CoordinationConfig::default()
        },
        ..gateway_config(1, listed(&addrs))
    };
    let gateway = start_gateway(server.test_config(), config, socket, addrs[0]).await;
    let raw = raw_client(&server).await;
    let announcements = || async {
        let stream = Identifier::named(&cluster_id_stream("kafka")).expect("stream name");
        let topic = Identifier::named(COORDINATOR_OWNER_TOPIC).expect("topic name");
        let topic = raw.get_topic(&stream, &topic).await.ok()??;
        u32::try_from(topic.messages_count).ok()
    };
    // More than one for a partition when the last ones take so long that the first ones count as
    // gone.
    eventually(SETTLE, "an announcement of each partition", || async {
        (announcements().await? >= PARTITIONS).then_some(())
    })
    .await;

    // Only another announcement shows how old the ones before are.
    sleep(2 * lifetime).await;
    let before = announcements().await.expect("read the topic");
    let last = PARTITIONS - 1;
    let other = Announcement {
        partition: last,
        claim: 0,
        node_id: 2,
    };
    append(&server, COORDINATOR_OWNER_TOPIC, 0, other.encode()).await;
    eventually(SETTLE, "the gateway to repeat its others", || async {
        (announcements().await? > before + last).then_some(())
    })
    .await;
    eventually(SETTLE, "the gateway to be the controller", || async {
        (named_controller(gateway.addr).await == 1).then_some(())
    })
    .await;

    gateway.stop().await;
}

/// Each gateway leads every partition, so a client of a gateway that crashed goes on through
/// another at its next Metadata.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_two_gateways_when_asked_for_metadata_should_list_both_and_lead_from_each() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let gateways = start_gateways(&vec![server.test_config(); 2]).await;
    let request = MetadataRequest::default().with_topics(Some(vec![
        MetadataRequestTopic::default()
            .with_name(Some(TopicName(StrBytes::from_static_str(TOPIC)))),
    ]));

    let leaders = eventually(SETTLE, "both gateways listed", || async {
        let mut leaders = Vec::new();
        for gateway in &gateways {
            let response: MetadataResponse =
                call(gateway.addr, API_KEY_METADATA, 9, &request).await;
            let brokers: BTreeSet<i32> = response
                .brokers
                .iter()
                .map(|broker| broker.node_id.0)
                .collect();
            if brokers != BTreeSet::from([1, 2]) {
                return None;
            }
            let named: BTreeSet<i32> = response.topics[0]
                .partitions
                .iter()
                .map(|partition| partition.leader_id.0)
                .collect();
            leaders.push((i32::from(gateway.node_id), named));
        }
        Some(leaders)
    })
    .await;
    for (node_id, named) in leaders {
        assert_eq!(named, BTreeSet::from([node_id]), "gateway {node_id}");
    }

    for gateway in gateways {
        gateway.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_gateway_that_restarts_when_its_member_heartbeats_should_find_the_group_in_the_log()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let group = "billing";

    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let gateway = start_gateway(
        server.test_config(),
        gateway_config(1, brokers.clone()),
        socket,
        addr,
    )
    .await;
    agreed_coordinator(&[&gateway], group).await;
    let (member_id, generation) = join_and_sync(addr, group).await;
    assert_eq!(
        commit(addr, group, &member_id, generation, 7, "restart").await,
        ERROR_NONE
    );
    gateway.stop().await;

    let socket = bind_listener(&addr.to_string()).expect("bind the same port again");
    let gateway = start_gateway(
        server.test_config(),
        gateway_config(1, brokers),
        socket,
        addr,
    )
    .await;
    agreed_coordinator(&[&gateway], group).await;
    assert_eq!(
        heartbeat(addr, group, &member_id, generation).await,
        ERROR_NONE,
        "the restarted gateway restores the member from the log"
    );
    assert_eq!(
        fetch(addr, group).await,
        (ERROR_NONE, 7, "restart".to_string())
    );

    gateway.stop().await;
}

/// The cleanup removes the groups without members in several appends. The groups can form again
/// while one of them waits.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_groups_that_form_again_during_the_cleanup_when_the_gateway_restarts_should_keep_them()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let relay = PollRelay::start(&server, &[]).await;
    create_topic(server.test_config()).await;
    // In one log partition, so one cleanup takes them all.
    let groups: Vec<String> = (0..200)
        .map(|number| format!("group-{number}"))
        .filter(|group| partition_of_group(group) == 0)
        .take(3)
        .collect();
    assert_eq!(groups.len(), 3);
    let config = |brokers| GatewayConfig {
        coordination: CoordinationConfig {
            removals_per_append: 1,
            ..CoordinationConfig::default()
        },
        ..gateway_config(1, brokers)
    };

    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let gateway = start_gateway(relay.config(&server), config(brokers.clone()), socket, addr).await;
    agreed_coordinator(&[&gateway], &groups[0]).await;
    let mut members = Vec::new();
    for group in &groups {
        members.push(join_and_sync(addr, group).await);
    }
    relay.stall_sends(true);
    for (group, (member_id, _)) in groups.iter().zip(&members) {
        assert_eq!(leave(addr, group, member_id).await, ERROR_NONE);
    }
    eventually(SETTLE, "the first removal to wait", || async {
        (relay.kept() > 0).then_some(())
    })
    .await;
    let forming: Vec<_> = groups
        .iter()
        .cloned()
        .map(|group| tokio::spawn(async move { join_and_sync(addr, &group).await }))
        .collect();
    eventually(SETTLE, "every group to form again", || async {
        (listed_groups(addr).await.len() == groups.len()).then_some(())
    })
    .await;
    // The generations wait for the log behind the first removal.
    sleep(Duration::from_millis(200)).await;
    relay.stall_sends(false);
    let mut members = Vec::new();
    for (group, member) in groups.iter().zip(forming) {
        let (member_id, generation) = member.await.expect("the group forms again");
        assert_eq!(
            commit(addr, group, &member_id, generation, 7, "again").await,
            ERROR_NONE
        );
        members.push((member_id, generation));
    }
    gateway.stop().await;

    let socket = bind_listener(&addr.to_string()).expect("bind the same port again");
    let gateway = start_gateway(server.test_config(), config(brokers), socket, addr).await;
    agreed_coordinator(&[&gateway], &groups[0]).await;
    for (group, (member_id, generation)) in groups.iter().zip(&members) {
        assert_eq!(
            heartbeat(addr, group, member_id, *generation).await,
            ERROR_NONE,
            "the restarted gateway restores {group} from the log"
        );
    }

    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_checkpoints_in_the_log_when_the_gateway_restarts_should_load_the_latest_state() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let group = "ledger";
    let config = |brokers| GatewayConfig {
        coordination: CoordinationConfig {
            checkpoint_records: 4,
            ..CoordinationConfig::default()
        },
        ..gateway_config(1, brokers)
    };

    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let gateway = start_gateway(server.test_config(), config(brokers.clone()), socket, addr).await;
    agreed_coordinator(&[&gateway], group).await;
    let (member_id, generation) = join_and_sync(addr, group).await;
    for offset in 1..=12 {
        assert_eq!(
            commit(
                addr,
                group,
                &member_id,
                generation,
                offset,
                &format!("commit {offset}")
            )
            .await,
            ERROR_NONE
        );
    }
    gateway.stop().await;

    let client = raw_client(&server).await;
    let polled = client
        .poll_messages(
            &Identifier::named(&cluster_id_stream("kafka")).expect("stream name"),
            &Identifier::named(COORDINATOR_LOG_TOPIC).expect("topic name"),
            partition_of_group(group),
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1_000,
                ..PollOptions::default()
            },
        )
        .await
        .expect("read the log partition");
    let ends = polled
        .messages
        .iter()
        .filter_map(|message| Record::decode(&message.payload).ok())
        .filter(|record| matches!(record.body, Body::CheckpointEnd { .. }))
        .count();
    assert!(
        ends >= 2,
        "the owner writes a checkpoint every 4 records, found {ends}"
    );

    let socket = bind_listener(&addr.to_string()).expect("bind the same port again");
    let gateway = start_gateway(server.test_config(), config(brokers), socket, addr).await;
    agreed_coordinator(&[&gateway], group).await;
    assert_eq!(
        heartbeat(addr, group, &member_id, generation).await,
        ERROR_NONE
    );
    assert_eq!(
        fetch(addr, group).await,
        (ERROR_NONE, 12, "commit 12".to_string())
    );

    gateway.stop().await;
}

/// A log topic that a crash of a quorum can lose a claim from would let two gateways own one
/// partition. Only an operator makes one.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_log_topic_that_is_not_persisted_when_linking_should_refuse_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let client = raw_client(&server).await;
    let stream = cluster_id_stream("kafka");
    client
        .create_stream(&stream, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    client
        .create_topic(
            &Identifier::named(&stream).expect("stream name"),
            COORDINATOR_LOG_TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the log topic");

    let bridge = connect(server.test_config()).await;
    let error = bridge
        .coordinator_link(PARTITIONS, 1)
        .await
        .expect_err("a replicated log topic is refused");
    assert!(
        error.to_string().contains("needs durability persisted"),
        "{error}"
    );
    bridge.close().await.expect("close the bridge");
}

/// A topic deleted and created again while no gateway runs reaches no gateway as a deletion, so
/// the log still holds the group's offset of the old topic. The group must not resume the new
/// topic at it.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_topic_created_again_while_no_gateway_runs_when_fetching_should_not_answer_its_old_offset()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let group = "audit";

    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let gateway = start_gateway(
        server.test_config(),
        gateway_config(1, brokers.clone()),
        socket,
        addr,
    )
    .await;
    agreed_coordinator(&[&gateway], group).await;
    let (member_id, generation) = join_and_sync(addr, group).await;
    assert_eq!(
        commit(addr, group, &member_id, generation, 7, "old topic").await,
        ERROR_NONE
    );
    gateway.stop().await;

    let bridge = connect(server.test_config()).await;
    bridge
        .delete_kafka_topic(TOPIC)
        .await
        .expect("delete the topic");
    bridge
        .create_kafka_topic(TOPIC, 2)
        .await
        .expect("create the topic again");
    bridge.close().await.expect("close the bridge");

    let socket = bind_listener(&addr.to_string()).expect("bind the same port again");
    let gateway = start_gateway(
        server.test_config(),
        gateway_config(1, brokers),
        socket,
        addr,
    )
    .await;
    agreed_coordinator(&[&gateway], group).await;
    assert_eq!(
        fetch(addr, group).await,
        (ERROR_NONE, -1, String::new()),
        "the topic created again holds no offset of the group"
    );

    gateway.stop().await;
}

/// Iggy's change log shows a moment later that a topic was created again. A commit that comes before
/// that must not count for the older topic, whose offsets the gateway then removes.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_topic_created_again_when_a_group_commits_at_once_should_keep_its_offset() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let gateways = start_gateways(&[relay.config(&server)]).await;
    let addr = gateways[0].addr;
    let group = "payments";
    agreed_coordinator(&[&gateways[0]], group).await;
    let no_member = StrBytes::new();
    assert_eq!(
        commit(addr, group, &no_member, -1, 100, "older topic").await,
        ERROR_NONE
    );

    relay.stall_reads(Some(GET_METADATA_CHANGES_CODE));
    eventually(SETTLE, "a read of the change log that waits", || async {
        (relay.kept() > 0).then_some(())
    })
    .await;
    let bridge = connect(server.test_config()).await;
    bridge
        .delete_kafka_topic(TOPIC)
        .await
        .expect("delete the topic");
    bridge
        .create_kafka_topic(TOPIC, 2)
        .await
        .expect("create the topic again");
    bridge.close().await.expect("close the bridge");
    assert_eq!(
        commit(addr, group, &no_member, -1, 200, "newer topic").await,
        ERROR_COORDINATOR_LOAD_IN_PROGRESS,
        "the gateway knows only the older topic"
    );
    relay.stall_reads(None);
    eventually(SETTLE, "a commit for the newer topic", || async {
        let code = commit(addr, group, &no_member, -1, 200, "newer topic").await;
        (code == ERROR_NONE).then_some(())
    })
    .await;

    // Longer than the gateway takes to hear of the deletion and to remove the older offsets.
    let committed = (ERROR_NONE, 200, "newer topic".to_string());
    for _ in 0..20 {
        assert_eq!(fetch(addr, group).await, committed);
        sleep(Duration::from_millis(100)).await;
    }

    for gateway in gateways {
        gateway.stop().await;
    }
}

/// A bridge user without `manage_servers` cannot read Iggy's change log. With the log on only by
/// default, the gateway then starts without it, as before the log, and coordinates its groups
/// alone.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_bridge_user_without_manage_servers_when_the_log_is_on_by_default_should_start_without_it()
 {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let bridge = without_manage_servers(&server).await;
    let group = "fallback";

    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let config = GatewayConfig {
        coordinator_log: CoordinatorLog::Preferred,
        ..gateway_config(1, brokers)
    };
    let gateway = start_gateway(bridge, config, socket, addr).await;
    assert_eq!(agreed_coordinator(&[&gateway], group).await, 1);
    let (member_id, generation) = join_and_sync(addr, group).await;
    assert_eq!(
        heartbeat(addr, group, &member_id, generation).await,
        ERROR_NONE
    );
    let log_topic = raw_client(&server)
        .await
        .get_topic(
            &Identifier::named(&cluster_id_stream("kafka")).expect("stream name"),
            &Identifier::named(COORDINATOR_LOG_TOPIC).expect("topic name"),
        )
        .await
        .expect("read the log topic");
    assert!(log_topic.is_none(), "the gateway runs without the log");

    gateway.stop().await;
}

/// Without the log, the gateway with the lowest node id coordinates every group. The other one does
/// not know the members of a group, and took a live group for an empty one.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_no_log_when_a_group_request_reaches_another_gateway_should_refuse_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
    let addrs = [0, 1].map(|at: usize| sockets[at].local_addr().expect("local addr"));
    let [socket, other_socket] = sockets;
    let config = |node_id| GatewayConfig {
        coordinator_log: CoordinatorLog::Off,
        ..gateway_config(node_id, listed(&addrs))
    };
    let coordinator = start_gateway(server.test_config(), config(1), socket, addrs[0]).await;
    let other = start_gateway(server.test_config(), config(2), other_socket, addrs[1]).await;
    let group = "live";
    let (member_id, generation) = join_and_sync(coordinator.addr, group).await;
    assert_eq!(
        commit(coordinator.addr, group, &member_id, generation, 42, "").await,
        ERROR_NONE
    );

    let addr = other.addr;
    let join = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group)))
        .with_session_timeout_ms(30_000)
        .with_rebalance_timeout_ms(30_000)
        .with_protocol_type(StrBytes::from_static_str("consumer"));
    let joined: JoinGroupResponse = call(addr, API_KEY_JOIN_GROUP, 3, &join).await;
    let sync = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group)))
        .with_generation_id(generation)
        .with_member_id(member_id.clone());
    let synced: SyncGroupResponse = call(addr, API_KEY_SYNC_GROUP, 2, &sync).await;
    let refused = [
        ("JoinGroup", joined.error_code),
        ("SyncGroup", synced.error_code),
        (
            "Heartbeat",
            heartbeat(addr, group, &member_id, generation).await,
        ),
        ("LeaveGroup", leave(addr, group, &member_id).await),
        ("OffsetCommit", commit_alone(addr, group, 7).await),
        ("OffsetFetch", fetch(addr, group).await.0),
        ("DescribeGroups", describe(addr, group).await),
        ("OffsetDelete", delete_offset(addr, group).await),
        ("DeleteGroups", delete_group(addr, group).await),
    ];
    for (request, code) in refused {
        assert_eq!(code, ERROR_NOT_COORDINATOR, "{request}");
    }

    assert_eq!(
        heartbeat(coordinator.addr, group, &member_id, generation).await,
        ERROR_NONE
    );
    assert_eq!(fetch(coordinator.addr, group).await.1, 42);
    assert_eq!(describe(coordinator.addr, group).await, ERROR_NONE);

    other.stop().await;
    coordinator.stop().await;
}

/// Iggy can take until the lease group's rebalancing timeout to hand a partition over, and the
/// next gateway claims it only then. A lease member that never claims stands for that wait: the
/// partitions Iggy gives it must keep their coordinator meanwhile.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_partition_that_leaves_the_share_when_no_gateway_claims_it_should_stay_served() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let gateway = start_gateway(
        server.test_config(),
        gateway_config(1, brokers),
        socket,
        addr,
    )
    .await;
    let groups: Vec<String> = (0..64).map(|n| format!("group-{n}")).collect();
    eventually(SETTLE, "the gateway to coordinate every group", || async {
        let named = coordinators(addr, &groups).await?;
        named.iter().all(|node| *node == 1).then_some(())
    })
    .await;

    let silent = raw_client(&server).await;
    let stream = Identifier::named(&cluster_id_stream("kafka")).expect("stream name");
    let topic = Identifier::named(COORDINATOR_LOG_TOPIC).expect("topic name");
    let lease = Identifier::named(COORDINATOR_LEASE_GROUP).expect("group name");
    silent
        .join_consumer_group(&stream, &topic, &lease)
        .await
        .expect("join the lease group");
    let share = eventually(SETTLE, "a share for the silent member", || async {
        let share = silent
            .sync_consumer_group(&stream, &topic, &lease)
            .await
            .ok()??;
        (!share.partitions.is_empty()).then_some(share.partitions)
    })
    .await;
    // The gateway reads its share every second.
    tokio::time::sleep(Duration::from_secs(3)).await;

    let named = coordinators(addr, &groups)
        .await
        .expect("every group keeps a coordinator");
    assert!(named.iter().all(|node| *node == 1), "{named:?}");
    let moved = groups
        .iter()
        .find(|group| share.contains(&partition_of_group(group)))
        .expect("a group of a partition the silent member got");
    let (member_id, generation) = join_and_sync(addr, moved).await;
    assert_eq!(
        heartbeat(addr, moved, &member_id, generation).await,
        ERROR_NONE
    );

    gateway.stop().await;
}

/// The gateway before stops when it reads the claim, which can be long before the reply of the
/// append comes. Without a reply, the append fails after 15 s.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_claim_without_a_reply_when_a_gateway_takes_over_should_coordinate_at_once() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let relay = PollRelay::start(&server, &[]).await;
    let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
    let addrs = sockets
        .each_ref()
        .map(|socket| socket.local_addr().expect("local addr"));
    let brokers = listed(&addrs);
    let [first_socket, second_socket] = sockets;
    let first = start_gateway(
        server.test_config(),
        gateway_config(1, brokers.clone()),
        first_socket,
        addrs[0],
    )
    .await;
    let groups: Vec<String> = LOG_PARTITIONS
        .iter()
        .map(|partition| {
            (0..1_000)
                .map(|n| format!("group-{n}"))
                .find(|group| partition_of_group(group) == *partition)
                .expect("a group of each partition")
        })
        .collect();
    eventually(SETTLE, "the gateway to coordinate every group", || async {
        let named = coordinators(first.addr, &groups).await?;
        named.iter().all(|node| *node == 1).then_some(())
    })
    .await;
    let mut members = Vec::with_capacity(groups.len());
    for group in &groups {
        let (member_id, generation) = join_and_sync(first.addr, group).await;
        members.push((group, member_id, generation));
    }

    relay.stall_send_replies(true);
    let second = start_gateway(
        relay.config(&server),
        gateway_config(2, brokers),
        second_socket,
        addrs[1],
    )
    .await;
    let (group, member_id, generation) =
        eventually(SETTLE, "a claim to stop the first", || async {
            for (group, member_id, generation) in &members {
                if heartbeat(first.addr, group, member_id, *generation).await != ERROR_NONE {
                    return Some((*group, member_id, *generation));
                }
            }
            None
        })
        .await;
    eventually(
        Duration::from_secs(5),
        "the second gateway to coordinate the group",
        || async {
            let code = heartbeat(second.addr, group, member_id, generation).await;
            (code == ERROR_NONE).then_some(())
        },
    )
    .await;

    relay.stall_send_replies(false);
    assert_eq!(
        commit(second.addr, group, member_id, generation, 7, "").await,
        ERROR_NONE,
        "the append of the claim leaves the partition to the next one"
    );

    for gateway in [first, second] {
        gateway.stop().await;
    }
}

/// A group without members that commits nothing for the retention loses its offsets in Iggy too,
/// so its keys stop counting against `partition.consumer_offsets_max`. A group that commits on
/// keeps them, and an expired group commits again from scratch.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_group_without_commits_for_the_retention_should_delete_its_offsets_in_iggy() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(4);
    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let config = expiring_gateway(retention, addr);
    let gateway = start_gateway(server.test_config(), config, socket, addr).await;
    let outside = StrBytes::default();
    for group in ["idle", "busy"] {
        agreed_coordinator(&[&gateway], group).await;
        eventually(SETTLE, "a first commit", || async {
            (commit(addr, group, &outside, -1, 1, "").await == ERROR_NONE).then_some(())
        })
        .await;
    }
    let idle_since = Instant::now();
    let raw = raw_client(&server).await;
    assert!(
        offset_group_exists(&raw, "idle").await,
        "the commit creates the Iggy group"
    );

    let mut offset = 1;
    let last = eventually(
        Duration::from_secs(30),
        "the deletion of the idle group",
        || {
            // A commit that moves the offset is logged at once, so `busy` never looks idle.
            offset += 1;
            let (raw, outside, offset) = (&raw, &outside, offset);
            async move {
                assert_eq!(
                    commit(addr, "busy", outside, -1, offset, "").await,
                    ERROR_NONE
                );
                let gone = !offset_group_exists(raw, "idle").await
                    && fetch(addr, "idle").await == (ERROR_NONE, -1, String::new());
                gone.then_some(offset)
            }
        },
    )
    .await;

    assert!(
        idle_since.elapsed() >= retention.saturating_sub(Duration::from_millis(500)),
        "deleted after {:?}, before the retention",
        idle_since.elapsed()
    );
    assert!(offset_group_exists(&raw, "busy").await);
    assert_eq!(fetch(addr, "busy").await, (ERROR_NONE, last, String::new()));
    let again = eventually(
        SETTLE,
        "a commit once the deletion lets the group go",
        || async {
            let code = commit(addr, "idle", &outside, -1, 5, "").await;
            (code != ERROR_COORDINATOR_LOAD_IN_PROGRESS).then_some(code)
        },
    )
    .await;
    assert_eq!(again, ERROR_NONE, "the group commits again from scratch");
    assert_eq!(fetch(addr, "idle").await, (ERROR_NONE, 5, String::new()));

    gateway.stop().await;
}

/// A principal without a read or manage permission commits nothing, also once the group exists.
/// Its refused commit never reaches the log, so `OffsetFetch`, which the log answers, does not
/// return it.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_principal_without_a_read_permission_when_it_commits_should_log_nothing() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let direct = Direct::start(&server, CoordinationConfig::default()).await;
    let poller = principal(false);

    let refused = eventually(SETTLE, "a coordinator for the group", || async {
        let code = commit_by(&direct.state, Some(&poller), "fresh", 7).await;
        (code != ERROR_COORDINATOR_LOAD_IN_PROGRESS && code != ERROR_NOT_COORDINATOR)
            .then_some(code)
    })
    .await;
    assert_eq!(refused, ERROR_GROUP_AUTHORIZATION_FAILED);
    assert_eq!(
        committed(&direct.state, "fresh").await,
        -1,
        "the log holds nothing"
    );

    assert_eq!(
        commit_by(&direct.state, Some(&principal(true)), "fresh", 8).await,
        ERROR_NONE
    );
    assert_eq!(
        commit_by(&direct.state, Some(&poller), "fresh", 9).await,
        ERROR_GROUP_AUTHORIZATION_FAILED,
        "also once the group exists"
    );
    assert_eq!(committed(&direct.state, "fresh").await, 8);

    direct.stop().await;
}

/// A live group can go longer than the retention without a commit, as a consumer whose position
/// does not move. Its offsets stay until a retention after its last member left, as Kafka counts
/// it (KIP-211).
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_member_that_leaves_after_the_retention_should_keep_the_offsets_a_retention_longer()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(6);
    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let config = expiring_gateway(retention, addr);
    let gateway = start_gateway(server.test_config(), config, socket, addr).await;
    let group = "steady";
    agreed_coordinator(&[&gateway], group).await;
    let (member_id, generation) = join_and_sync_for(addr, group, SESSION_MS).await;
    assert_eq!(
        commit(addr, group, &member_id, generation, 5, "").await,
        ERROR_NONE
    );
    let committed_at = Instant::now();
    while committed_at.elapsed() < retention + Duration::from_secs(1) {
        assert_eq!(
            heartbeat(addr, group, &member_id, generation).await,
            ERROR_NONE
        );
        sleep(Duration::from_secs(1)).await;
    }

    assert_eq!(leave(addr, group, &member_id).await, ERROR_NONE);
    let left_at = Instant::now();
    let raw = raw_client(&server).await;
    // The log drops the group's state within 5 s of the leave, and a check runs every 200 ms.
    while left_at.elapsed() < Duration::from_millis(5_500) {
        assert!(
            offset_group_exists(&raw, group).await,
            "deleted {:?} after the leave",
            left_at.elapsed()
        );
        assert_eq!(fetch(addr, group).await, (ERROR_NONE, 5, String::new()));
        sleep(Duration::from_millis(250)).await;
    }
    eventually(
        SETTLE,
        "the deletion a retention after the leave",
        || async { (!offset_group_exists(&raw, group).await).then_some(()) },
    )
    .await;
    assert!(
        left_at.elapsed() >= retention.saturating_sub(Duration::from_millis(500)),
        "deleted {:?} after the leave, before the retention",
        left_at.elapsed()
    );

    gateway.stop().await;
}

/// A takeover knows only the members that the log holds. The state of a live group can be missing
/// there, and its member then joins again. That takes a session at most, and the retention can be
/// shorter.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_live_group_that_the_log_lacks_when_a_gateway_takes_over_should_keep_its_offsets() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(2);
    let (live, dead) = ("live", "dead");
    let gateways = start_gateways(&[server.test_config()]).await;
    let addr = gateways[0].addr;
    for group in [live, dead] {
        agreed_coordinator(&[&gateways[0]], group).await;
    }
    let (member_id, generation) = join_and_sync_for(addr, live, SESSION_MS).await;
    assert_eq!(
        commit(addr, live, &member_id, generation, 5, "").await,
        ERROR_NONE
    );
    assert_eq!(commit_alone(addr, dead, 5).await, ERROR_NONE);
    forget_in_log(&server, live).await;
    sleep(retention + Duration::from_millis(200)).await;
    for gateway in gateways {
        gateway.stop().await;
    }

    let direct = Direct::start(&server, expiry_config(retention)).await;
    for group in [live, dead] {
        eventually(SETTLE, "the takeover", || async {
            direct.coordination.serves(group).ok()
        })
        .await;
    }
    let taken_over = Instant::now();
    sleep(retention + Duration::from_millis(200)).await;
    assert!(direct.coordination.expire_now().await);
    assert_eq!(join(&direct.state, live).await, ERROR_NONE);
    assert_eq!(
        committed(&direct.state, live).await,
        5,
        "the member is back within its session"
    );

    sleep_until(taken_over + SESSION + Duration::from_millis(200)).await;
    assert!(direct.coordination.expire_now().await);
    let raw = raw_client(&server).await;
    assert_eq!(committed(&direct.state, live).await, 5);
    assert!(offset_group_exists(&raw, live).await);
    assert_eq!(committed(&direct.state, dead).await, -1);
    assert!(!offset_group_exists(&raw, dead).await);
    direct.stop().await;
}

/// A group that commits on keeps its offsets, also when each commit repeats the last: the log
/// writes such a commit again a quarter of the retention later, so its commit time stays fresh.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_group_that_commits_the_same_offset_past_the_retention_should_keep_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(2);
    let direct = Direct::start(&server, expiry_config(retention)).await;
    direct.first_commits(&["steady", "quiet"], 5).await;

    let until = Instant::now() + SESSION + Duration::from_millis(200);
    while Instant::now() < until {
        assert_eq!(direct.commit("steady", 5).await, ERROR_NONE);
        sleep(Duration::from_millis(200)).await;
    }
    assert!(direct.coordination.expire_now().await);

    let raw = raw_client(&server).await;
    assert!(offset_group_exists(&raw, "steady").await);
    assert_eq!(committed(&direct.state, "steady").await, 5);
    assert!(
        !offset_group_exists(&raw, "quiet").await,
        "a group that stopped committing expires"
    );
    direct.stop().await;
}

/// A check finds the expired groups before it fences them. A group that a commit or a join reaches
/// in between keeps its offsets.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_an_expired_group_when_it_commits_or_joins_before_the_fence_should_keep_its_offsets()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(1);
    let direct = Direct::start(&server, expiry_config(retention)).await;
    direct.first_commits(&["committer", "joiner"], 3).await;
    sleep(SESSION + Duration::from_millis(200)).await;

    let hold = direct.coordination.hold_expiry(ExpiryStep::Found).await;
    let check = direct.check_until(ExpiryStep::Found).await;
    assert_eq!(direct.commit("committer", 4).await, ERROR_NONE);
    assert_eq!(join(&direct.state, "joiner").await, ERROR_NONE);
    drop(hold);
    assert!(check.await.expect("the check ends"));

    let raw = raw_client(&server).await;
    for group in ["committer", "joiner"] {
        assert!(offset_group_exists(&raw, group).await, "{group}");
    }
    assert_eq!(committed(&direct.state, "committer").await, 4);
    assert_eq!(committed(&direct.state, "joiner").await, 3);
    direct.stop().await;
}

/// While a check deletes a group's offsets, its commits and joins answer 14, which clients retry,
/// so none lands in what the deletion wipes. Once the deletion ends, the group starts from
/// scratch.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_an_expiry_in_flight_when_its_group_commits_or_joins_should_wait_for_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(1);
    let direct = Direct::start(&server, expiry_config(retention)).await;
    direct.first_commits(&["gone"], 3).await;
    sleep(SESSION + Duration::from_millis(200)).await;

    let hold = direct.coordination.hold_expiry(ExpiryStep::Fenced).await;
    let check = direct.check_until(ExpiryStep::Fenced).await;
    assert_eq!(
        direct.commit("gone", 6).await,
        ERROR_COORDINATOR_LOAD_IN_PROGRESS
    );
    assert_eq!(
        join(&direct.state, "gone").await,
        ERROR_COORDINATOR_LOAD_IN_PROGRESS
    );
    drop(hold);
    assert!(check.await.expect("the check ends"));

    let raw = raw_client(&server).await;
    assert!(!offset_group_exists(&raw, "gone").await);
    assert_eq!(committed(&direct.state, "gone").await, -1);
    assert_eq!(direct.commit("gone", 7).await, ERROR_NONE);
    assert_eq!(committed(&direct.state, "gone").await, 7);
    direct.stop().await;
}

/// The log hides an offset that Iggy still holds after its deletion, as when the deletion failed
/// there. The expiry of the deletion must not bring the offset back, and must leave an offset from
/// before the log, which the log does not know.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_deletion_that_only_the_log_holds_when_it_expires_should_delete_the_offset_in_iggy()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let (whole, single) = ("whole", "single");
    store_in_iggy(&server, single, 1, 8).await;
    let retention = Duration::from_secs(1);
    let direct = Direct::start(&server, expiry_config(retention)).await;
    direct.first_commits(&[whole, single], 5).await;
    let coordination = &direct.coordination;
    assert_eq!(coordination.delete_group(whole).await, Ok(()));
    let partition = (TOPIC.to_string(), 0);
    assert_eq!(
        coordination.delete_offsets(single, vec![partition]).await,
        Ok(())
    );
    assert_eq!(stored_in_iggy(&server, whole).await, [Some(5), None]);
    assert_eq!(stored_in_iggy(&server, single).await, [Some(5), Some(8)]);
    sleep(SESSION + Duration::from_millis(200)).await;

    assert!(coordination.expire_now().await);

    for group in [whole, single] {
        assert_eq!(committed(&direct.state, group).await, -1, "{group}");
    }
    assert!(!offset_group_exists(&raw_client(&server).await, whole).await);
    assert_eq!(stored_in_iggy(&server, single).await, [None, Some(8)]);
    direct.stop().await;
}

/// Iggy can refuse a deletion for good. It then still holds the offset, so the log keeps hiding it,
/// longer than a retention. The other groups expire meanwhile, although one check takes one group.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_a_deletion_that_keeps_failing_in_iggy_should_hide_the_offset_and_expire_the_others()
{
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let (stuck, others) = ("stuck", ["first", "second", "third"]);
    // An offset from before the log, so the log expires only what it marks as deleted.
    store_in_iggy(&server, stuck, 1, 8).await;
    let retention = Duration::from_secs(1);
    let config = CoordinationConfig {
        expiries_per_check: 1,
        ..expiry_config(retention)
    };
    let direct = Direct::start(&server, config).await;
    direct.first_commits(&[stuck], 5).await;
    direct.first_commits(&others, 5).await;
    // The second name is no Kafka topic name, so the deletion of both fails before it deletes one.
    let marked = [TOPIC, "no topic"].map(|topic| (topic.to_string(), 0));
    assert_eq!(
        direct
            .coordination
            .delete_offsets(stuck, marked.to_vec())
            .await,
        Ok(())
    );
    sleep(SESSION + Duration::from_millis(200)).await;

    for _ in 0..=others.len() {
        assert!(direct.coordination.expire_now().await);
    }
    let raw = raw_client(&server).await;
    for group in others {
        assert!(
            !offset_group_exists(&raw, group).await,
            "{group} waits behind the group that fails"
        );
    }
    sleep(retention).await;
    assert!(direct.coordination.expire_now().await);

    assert_eq!(stored_in_iggy(&server, stuck).await, [Some(5), Some(8)]);
    assert_eq!(committed(&direct.state, stuck).await, -1);
    direct.stop().await;
}

/// One check takes at most `expiries_per_check` groups, `expiries_per_deletion` at a time, and the
/// next check takes the rest.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_more_expired_groups_than_a_check_takes_should_expire_them_over_several_checks() {
    const COUNTED: &[&str] = &["a0", "a1", "a2", "a3", "a4"];
    const PROBED: &[&str] = &["b0", "b1", "b2", "b3", "b4"];
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    create_topic(server.test_config()).await;
    let retention = Duration::from_secs(1);
    let config = CoordinationConfig {
        expiries_per_check: 3,
        expiries_per_deletion: 2,
        ..expiry_config(retention)
    };
    let direct = Direct::start(&server, config).await;
    let raw = raw_client(&server).await;
    let held = |groups: &'static [&'static str]| {
        let raw = &raw;
        async move {
            let mut held = 0;
            for group in groups {
                held += usize::from(offset_group_exists(raw, group).await);
            }
            held
        }
    };

    direct.first_commits(COUNTED, 1).await;
    sleep(SESSION + Duration::from_millis(200)).await;
    assert!(direct.coordination.expire_now().await);
    assert_eq!(held(COUNTED).await, 2, "one check takes 3 groups");
    assert!(direct.coordination.expire_now().await);
    assert_eq!(held(COUNTED).await, 0, "the next takes the rest");

    direct.first_commits(PROBED, 1).await;
    sleep(retention + Duration::from_millis(200)).await;
    let hold = direct.coordination.hold_expiry(ExpiryStep::Fenced).await;
    let check = direct.check_until(ExpiryStep::Fenced).await;
    let mut fenced = 0;
    for group in PROBED {
        fenced += usize::from(direct.commit(group, 2).await == ERROR_COORDINATOR_LOAD_IN_PROGRESS);
    }
    drop(hold);
    assert!(check.await.expect("the check ends"));
    assert_eq!(fenced, 2, "one deletion fences 2 groups");
    assert_eq!(
        held(PROBED).await,
        3,
        "the groups that committed meanwhile stay"
    );
    direct.stop().await;
}

/// A gateway that falls back to running without the coordinator log refuses an offsets
/// retention, which only the log keeps, rather than ignore it.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn given_an_offsets_retention_when_the_gateway_falls_back_without_the_log_should_refuse_it() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    let bridge = without_manage_servers(&server).await;
    let socket = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = socket.local_addr().expect("local addr");
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let config = GatewayConfig {
        coordinator_log: CoordinatorLog::Preferred,
        coordination: CoordinationConfig {
            offsets_retention: Some(Duration::from_mins(60)),
            ..CoordinationConfig::default()
        },
        ..gateway_config(1, brokers)
    };
    let listener = BoundListener::new(
        ListenerConfig::new(SecurityProtocol::Plaintext, addr.to_string()),
        socket,
    );
    let gateway = KafkaGateway::new(config).with_bridge(Some(Arc::new(connect(bridge).await)));
    let (_shutdown, receiver) = broadcast::channel(1);

    let ran = timeout(SETTLE, gateway.run(vec![listener], receiver))
        .await
        .expect("the gateway stops at once");

    let error = ran.expect_err("the retention is refused");
    assert!(
        error
            .to_string()
            .contains("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES"),
        "{error}"
    );
}

/// A gateway's coordination without its listener, driven through its handlers, so a test reaches
/// its expiry checks.
struct Direct {
    state: GatewayState,
    coordination: Arc<Coordination>,
}

impl Direct {
    async fn start(server: &TestServer, config: CoordinationConfig) -> Self {
        let bridge = Arc::new(connect(server.test_config()).await);
        // As a gateway starts: the cluster id creates the stream that the log lives in.
        bridge.load_cluster_id().await.expect("load the cluster id");
        let groups = GroupCoordinator::new(
            GroupCoordinatorConfig {
                initial_rebalance_delay: Duration::ZERO,
                max_session_timeout: SESSION,
                ..GroupCoordinatorConfig::default()
            },
            CancellationToken::new(),
        );
        let coordination =
            Coordination::start(&bridge, groups.clone(), 1, config, CancellationToken::new())
                .await
                .expect("coordinate the groups");
        let state = GatewayState::new(Some(bridge), 8 * 1024 * 1024, 1, groups)
            .with_coordination(Arc::clone(&coordination));
        Self {
            state,
            coordination,
        }
    }

    async fn stop(self) {
        self.coordination
            .shutdown(Instant::now() + Duration::from_secs(5))
            .await;
    }

    /// Commits `offset` for `group` on a listener that names no principal.
    async fn commit(&self, group: &str, offset: i64) -> i16 {
        commit_by(&self.state, None, group, offset).await
    }

    /// Commits `offset` for each of `groups`, once this gateway serves their partitions.
    async fn first_commits(&self, groups: &[&str], offset: i64) {
        for group in groups {
            let code = eventually(SETTLE, "a coordinator for the group", || async {
                let code = self.commit(group, offset).await;
                (code != ERROR_COORDINATOR_LOAD_IN_PROGRESS && code != ERROR_NOT_COORDINATOR)
                    .then_some(code)
            })
            .await;
            assert_eq!(code, ERROR_NONE, "{group}");
        }
    }

    /// Starts an expiry check, and returns once it waits at `step`, which the caller holds.
    async fn check_until(&self, step: ExpiryStep) -> tokio::task::JoinHandle<bool> {
        let coordination = Arc::clone(&self.coordination);
        let check = tokio::spawn(async move { coordination.expire_now().await });
        timeout(SETTLE, self.coordination.expiry_waiting_at(step))
            .await
            .expect("the check reaches the held step");
        check
    }
}

/// The code of the gateway at `addr` when asked to grow [`TOPIC`] to `count` partitions, or only to
/// check that when `validate_only`.
async fn grow(addr: std::net::SocketAddr, count: i32, validate_only: bool) -> i16 {
    let request = CreatePartitionsRequest::default()
        .with_topics(vec![
            CreatePartitionsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str(TOPIC)))
                .with_count(count)
                .with_assignments(None),
        ])
        .with_timeout_ms(30_000)
        .with_validate_only(validate_only);
    let response: CreatePartitionsResponse =
        call(addr, API_KEY_CREATE_PARTITIONS, 3, &request).await;
    response.results[0].error_code
}

/// Whether the gateway at `addr` adds partitions to a topic, as only the controller does. Asks for
/// a check alone, so the topic stays as it is.
async fn adds_partitions(addr: std::net::SocketAddr) -> bool {
    match grow(addr, 3, true).await {
        ERROR_NONE => true,
        ERROR_NOT_CONTROLLER => false,
        code => panic!("a third partition for a topic of two gets code {code}"),
    }
}

/// Creates the topic `name` at the gateway at `addr`, and returns the code of the answer.
async fn create(addr: std::net::SocketAddr, name: &'static str) -> i16 {
    let request = CreateTopicsRequest::default()
        .with_topics(vec![
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str(name)))
                .with_num_partitions(1)
                .with_replication_factor(1),
        ])
        .with_timeout_ms(30_000);
    let response: CreateTopicsResponse = call(addr, API_KEY_CREATE_TOPICS, 5, &request).await;
    response.topics[0].error_code
}

/// A gateway on a slow link, right after another one took `group` over and logged offset 99 for
/// it. The slow one logged 42 before, and did not read the claim of the other one yet.
struct SlowTakeover {
    slow: Gateway,
    fast: Gateway,
    group: String,
}

impl SlowTakeover {
    async fn start(server: &TestServer, relay: &PollRelay) -> Self {
        let sockets = [(); 2].map(|()| bind_listener("127.0.0.1:0").expect("bind ephemeral port"));
        let addrs = [0, 1].map(|at: usize| sockets[at].local_addr().expect("local addr"));
        let [first, second] = sockets;
        let config = |node_id| gateway_config(node_id, listed(&addrs));
        let slow = start_gateway(relay.config(server), config(1), first, addrs[0]).await;
        let groups: Vec<String> = (0..64).map(|n| format!("group-{n}")).collect();
        eventually(SETTLE, "one gateway to coordinate every group", || async {
            coordinators(slow.addr, &groups).await.map(drop)
        })
        .await;
        for group in &groups {
            assert_eq!(commit_alone(slow.addr, group, 42).await, ERROR_NONE);
        }

        relay.lag(Duration::from_secs(2));
        let fast = start_gateway(server.test_config(), config(2), second, addrs[1]).await;
        let group = eventually(SETTLE, "the other gateway to take a group", || async {
            for group in &groups {
                if commit_alone(fast.addr, group, 99).await == ERROR_NONE {
                    return Some(group.clone());
                }
            }
            None
        })
        .await;
        assert_eq!(
            coordinators(slow.addr, std::slice::from_ref(&group)).await,
            Some(vec![i32::from(slow.node_id)]),
            "the slow gateway did not read the claim yet"
        );
        Self { slow, fast, group }
    }

    async fn stop(self, relay: &PollRelay) {
        relay.lag(Duration::ZERO);
        self.slow.stop().await;
        self.fast.stop().await;
    }
}

/// The groups that the gateway at `addr` lists.
async fn listed_groups(addr: std::net::SocketAddr) -> Vec<String> {
    let request = ListGroupsRequest::default();
    let response: ListGroupsResponse = call(addr, API_KEY_LIST_GROUPS, 4, &request).await;
    assert_eq!(response.error_code, ERROR_NONE);
    response
        .groups
        .iter()
        .map(|group| group.group_id.to_string())
        .collect()
}

/// Commits `offset` for `group`, which has no members, at the gateway at `addr`.
async fn commit_alone(addr: std::net::SocketAddr, group: &str, offset: i64) -> i16 {
    commit(addr, group, &StrBytes::new(), -1, offset, "").await
}

/// Stores `offset` of `group` for `partition` of [`TOPIC`] in Iggy and not in the log, as a gateway
/// without the log does.
async fn store_in_iggy(server: &TestServer, group: &str, partition: u32, offset: i64) {
    let bridge = connect(server.test_config()).await;
    let topic = bridge.topic_target(TOPIC).expect("the topic");
    let calls = OffsetCalls::new(Instant::now() + SETTLE);
    let stored = bridge
        .commit_group_offsets(
            group,
            &[OffsetWrite::new(&topic, partition, offset)],
            &calls,
        )
        .await;
    assert!(matches!(stored.as_slice(), [Ok(())]), "{stored:?}");
    bridge.close().await.expect("close the bridge");
}

/// The offset of `group` that Iggy holds for each partition of [`TOPIC`].
async fn stored_in_iggy(server: &TestServer, group: &str) -> Vec<Option<u64>> {
    let bridge = connect(server.test_config()).await;
    let topic = bridge.topic_target(TOPIC).expect("the topic");
    let calls = OffsetCalls::new(Instant::now() + SETTLE);
    let stored = bridge
        .fetch_group_offsets(group, &[(&topic, 0), (&topic, 1)], &calls)
        .await
        .into_iter()
        .map(|offset| offset.expect("read the offset"))
        .collect();
    bridge.close().await.expect("close the bridge");
    stored
}

/// The code of `DeleteGroups` for `group` at the gateway at `addr`.
async fn delete_group(addr: std::net::SocketAddr, group: &'static str) -> i16 {
    let request = DeleteGroupsRequest::default()
        .with_groups_names(vec![GroupId(StrBytes::from_static_str(group))]);
    let response: DeleteGroupsResponse = call(addr, API_KEY_DELETE_GROUPS, 2, &request).await;
    response.results[0].error_code
}

/// The code of `OffsetDelete` at the gateway at `addr` for the offset that `group` committed: that
/// of the group, or else that of the partition.
async fn delete_offset(addr: std::net::SocketAddr, group: &'static str) -> i16 {
    let request = OffsetDeleteRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group)))
        .with_topics(vec![
            OffsetDeleteRequestTopic::default()
                .with_name(TopicName(StrBytes::from_static_str(TOPIC)))
                .with_partitions(vec![
                    OffsetDeleteRequestPartition::default().with_partition_index(0),
                ]),
        ]);
    let response: OffsetDeleteResponse = call(addr, API_KEY_OFFSET_DELETE, 0, &request).await;
    match response.error_code {
        ERROR_NONE => response.topics[0].partitions[0].error_code,
        code => code,
    }
}

/// Appends the claim of another gateway to the log partition of `group`, numbered above every
/// claim that a gateway of the test makes.
async fn claim_elsewhere(server: &TestServer, group: &str) {
    let claim = Record {
        claim: 1_000_000,
        checkpoint: u64::MAX,
        body: Body::Claim { node_id: 9 },
    };
    append_to_log(server, group, &claim).await;
}

/// Removes the stored state of `group` from the log, as its coordinator does once every member
/// left.
async fn forget_in_log(server: &TestServer, group: &str) {
    let polled = raw_client(server)
        .await
        .poll_messages(
            &Identifier::named(&cluster_id_stream("kafka")).expect("stream name"),
            &Identifier::named(COORDINATOR_LOG_TOPIC).expect("topic name"),
            partition_of_group(group),
            &Consumer::default(),
            &PollingStrategy::last(),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .expect("read the log partition");
    let last = Record::decode(&polled.messages[0].payload).expect("a record");
    let removal = Record {
        body: Body::Group {
            group_id: group.to_string(),
            snapshot: None,
        },
        ..last
    };
    append_to_log(server, group, &removal).await;
}

/// Appends `record` to the log partition of `group` with a plain client.
async fn append_to_log(server: &TestServer, group: &str, record: &Record) {
    let payload = record.encode().expect("a record encodes");
    let partition = partition_of_group(group);
    append(server, COORDINATOR_LOG_TOPIC, partition, payload).await;
}

/// Appends `payload` to `partition` of `topic`, one of the coordinator's two, with a plain client.
async fn append(server: &TestServer, topic: &str, partition: u32, payload: Bytes) {
    let mut messages = vec![
        IggyMessage::builder()
            .payload(payload)
            .build()
            .expect("a message"),
    ];
    raw_client(server)
        .await
        .send_messages(
            &Identifier::named(&cluster_id_stream("kafka")).expect("stream name"),
            &Identifier::named(topic).expect("topic name"),
            &Partitioning::partition_id(partition),
            &mut messages,
        )
        .await
        .expect("append the record");
}

/// The one gateway at `addr`, which looks for offsets older than `retention` all the time.
fn expiring_gateway(retention: Duration, addr: std::net::SocketAddr) -> GatewayConfig {
    let brokers = parse_brokers(&format!("1@{addr}")).expect("one listed gateway");
    let mut config = gateway_config(1, brokers);
    config.group.max_session_timeout = SESSION;
    config.coordination = CoordinationConfig {
        offsets_retention: Some(retention),
        retention_check: Duration::from_millis(200),
        ..CoordinationConfig::default()
    };
    config
}

/// A retention of `retention`, and checks only when a test runs one.
fn expiry_config(retention: Duration) -> CoordinationConfig {
    CoordinationConfig {
        offsets_retention: Some(retention),
        retention_check: Duration::from_hours(1),
        ..CoordinationConfig::default()
    }
}

/// The code of `DescribeGroups` at the gateway at `addr` for `group`.
async fn describe(addr: std::net::SocketAddr, group: &'static str) -> i16 {
    let request = DescribeGroupsRequest::default()
        .with_groups(vec![GroupId(StrBytes::from_static_str(group))]);
    let response: DescribeGroupsResponse = call(addr, API_KEY_DESCRIBE_GROUPS, 5, &request).await;
    response.groups[0].error_code
}

/// A bridge config for a new Iggy user that may do all but read Iggy's metadata change log.
async fn without_manage_servers(server: &TestServer) -> IggyBridgeConfig {
    let username = "no-servers";
    raw_client(server)
        .await
        .create_user(
            username,
            "no-servers-password",
            UserStatus::Active,
            Some(Permissions {
                global: GlobalPermissions {
                    manage_streams: true,
                    read_streams: true,
                    manage_topics: true,
                    read_topics: true,
                    poll_messages: true,
                    send_messages: true,
                    ..GlobalPermissions::default()
                },
                ..Permissions::default()
            }),
            &UserCreateOptions::default(),
        )
        .await
        .expect("create the user");
    let mut bridge = server.test_config();
    bridge.username = username.to_string();
    bridge.password = SecretString::from("no-servers-password");
    bridge
}

/// A member joins `group` through `state`. Its code.
async fn join(state: &GatewayState, group: &str) -> i16 {
    let request = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
        .with_session_timeout_ms(SESSION_MS)
        .with_rebalance_timeout_ms(30_000)
        .with_member_id(StrBytes::new())
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"subscription")),
        ]);
    let body = handle_connection_request(
        state,
        &ConnectionState::default(),
        None,
        API_KEY_JOIN_GROUP,
        3,
        wire::encode(&request, 3),
    )
    .await
    .expect_response("JoinGroup answers");
    let response: JoinGroupResponse = wire::decode(body, 3);
    response.error_code
}

/// Member `member_id` leaves `group` at `addr`. Its code.
async fn leave(addr: std::net::SocketAddr, group: &str, member_id: &StrBytes) -> i16 {
    let request = LeaveGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
        .with_member_id(member_id.clone());
    let response: LeaveGroupResponse = call(addr, API_KEY_LEAVE_GROUP, 1, &request).await;
    response.error_code
}

/// Whether Iggy holds the group that keeps the offsets of Kafka group `group` on [`TOPIC`].
async fn offset_group_exists(raw: &iggy::prelude::IggyClient, group: &str) -> bool {
    let named = |name: &str| Identifier::named(name).expect("valid Iggy name");
    raw.get_consumer_group(
        &named("kafka"),
        &named(TOPIC),
        &named(&format!("kafka.cg.{group}")),
    )
    .await
    .expect("read the Iggy group")
    .is_some()
}

/// A signed-in Iggy user that may poll, and read topics when `read_topics`.
fn principal(read_topics: bool) -> AuthenticatedPrincipal {
    AuthenticatedPrincipal {
        username: "reporting".to_string(),
        user: Some(UserKey {
            user_id: 9,
            created_at: 1,
        }),
        permissions: PrincipalPermissions {
            read_topics,
            poll_messages: true,
            ..PrincipalPermissions::default()
        },
        topic_reads: Arc::default(),
        permissions_known: true,
        cached_login: None,
    }
}

/// Commits `offset` for partition 0 of [`TOPIC`] as `principal`, outside the group protocol. The
/// partition's code.
async fn commit_by(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    group: &str,
    offset: i64,
) -> i16 {
    let request = OffsetCommitRequest::default()
        .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
        .with_generation_id_or_member_epoch(-1)
        .with_topics(vec![
            OffsetCommitRequestTopic::default()
                .with_name(TopicName(StrBytes::from_static_str(TOPIC)))
                .with_partitions(vec![
                    OffsetCommitRequestPartition::default()
                        .with_partition_index(0)
                        .with_committed_offset(offset),
                ]),
        ]);
    let body = handle_connection_request(
        state,
        &ConnectionState::default(),
        principal,
        API_KEY_OFFSET_COMMIT,
        7,
        wire::encode(&request, 7),
    )
    .await
    .expect_response("OffsetCommit answers");
    let response: OffsetCommitResponse = wire::decode(body, 7);
    response.topics[0].partitions[0].error_code
}

/// The committed offset of `group` for partition 0 of [`TOPIC`].
async fn committed(state: &GatewayState, group: &str) -> i64 {
    let request = OffsetFetchRequest::default()
        .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
        .with_topics(Some(vec![
            OffsetFetchRequestTopic::default()
                .with_name(TopicName(StrBytes::from_static_str(TOPIC)))
                .with_partition_indexes(vec![0]),
        ]));
    let body = handle_connection_request(
        state,
        &ConnectionState::default(),
        None,
        API_KEY_OFFSET_FETCH,
        6,
        wire::encode(&request, 6),
    )
    .await
    .expect_response("OffsetFetch answers");
    let response: OffsetFetchResponse = wire::decode(body, 6);
    assert_eq!(response.error_code, ERROR_NONE);
    response.topics[0].partitions[0].committed_offset
}
