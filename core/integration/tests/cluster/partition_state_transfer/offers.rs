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

//! The lifetime of a served partition offer: what the donor keeps while a
//! lagging node pulls it, and what a receiver that cannot use its offer
//! leaves to the other groups of the donor.

use iggy_common::MIN_TOPIC_SEGMENT_SIZE;

use super::*;
use crate::cluster::partition_primary_routing::partition_route;
use crate::cluster::register_forwarding::connect_without_login;

/// Cap on the sealed segments of the retained topic: 48 segments of
/// [`MIN_TOPIC_SEGMENT_SIZE`], so the cleaner removes a segment while node 2
/// pulls its copy.
const RETAINED_TOPIC_BYTES: u64 = 48 * MIN_TOPIC_SEGMENT_SIZE;
/// Bulky sends before the cut: 60 MiB, past [`RETAINED_TOPIC_BYTES`], so the
/// cleaner already trims the topic when the pull starts.
const RETAINED_SENDS: u32 = 240;
/// Retention keeps at least one sealed segment, which may close one bus frame
/// past `segment_size`. The shipped 64 MiB frame would keep the whole topic.
const RETAINED_BUS_FRAME: &str = "2 MiB";
/// Pace of the bulky writer: up to 5 MiB a second, so a segment seals and
/// leaves the cap on most cleaner passes.
const BULKY_WRITE_INTERVAL: Duration = Duration::from_millis(50);
/// Shorter than the `repair_retry_interval` that a receiver waits before it
/// asks again, so a restarted pull meets the next pass.
const CLEANER_INTERVAL: &str = "500ms";
/// How long a pull may take under retention before the spec gives up.
const RETENTION_TRANSFER_BUDGET: Duration = Duration::from_secs(60);
/// Logged by a donor for each offer that it builds.
const SERVING_MARKER: &str = "serving partition state transfer";
/// Logged by a donor that tells a puller to start again with a new offer.
const RESTART_MARKER: &str =
    "partition chunk request for an unknown offer; telling requester to restart";
/// Logged by a donor whose chunk read found a served segment gone, right
/// before the restart that it sends.
const EVICTION_MARKER: &str = "cannot serve the requested segment; evicting the offer";
/// The served-payload budget of one sealed segment at the 1 GiB ceiling plus
/// the bus cap: each donor shard admits one group at a time.
const ONE_TRANSFER_SLOT: &str = "1088 MiB";
/// Larger than any disk, so the node that gets it cannot stage a pull.
const UNREACHABLE_RESERVE: &str = "1 PiB";
/// Logged by a receiver that accepted an offer and cannot stage it.
const STAGING_REFUSED_MARKER: &str = "The partition transfer awaits staging capacity on this node.";
/// Partitions of the slot spec: two led by each node.
const SLOT_PARTITIONS: u32 = 6;
/// The node that lags on the second group of node 0 in the slot spec.
const WAITING_NODE: usize = 1;
/// Below one offer lifetime at the shipped `repair_retry_interval`, the
/// earliest that a slot held by a renewed offer frees once the renewals move
/// elsewhere. A transfer of the waiting group takes about a second on a free
/// slot.
const SLOT_BUDGET: Duration = Duration::from_secs(8);

/// The donor's segment cleaner removes the oldest sealed segments of the
/// retained topic on most passes while node 2 pulls its copy. The pull takes
/// the oldest segment first, so it holds what a pass removes, and it must
/// not start again on each pass.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_retention_during_a_pull_when_the_donor_removes_segments_should_install_without_restarting()
 {
    let mut harness = offers_cluster(&[
        ("data_maintenance.messages.interval", CLEANER_INTERVAL),
        ("message_bus.max_message_size", RETAINED_BUS_FRAME),
    ]);
    harness.start().await.expect("start the cluster");
    let writer = lag_node_two_under_retention(&mut harness).await;

    let deadline = Instant::now() + RETENTION_TRANSFER_BUDGET;
    while harness
        .node(LAGGING_NODE)
        .stdout_occurrences(INSTALL_MARKER)
        == 0
    {
        assert!(
            Instant::now() < deadline,
            "node 2 never installed its copy within {RETENTION_TRANSFER_BUDGET:?} while the \
             donor's cleaner removed segments: node 0 built {} offer(s), node 2 scheduled {} \
             re-arm(s) and {} bulky write(s) committed",
            harness.node(0).stdout_occurrences(SERVING_MARKER),
            harness.node(LAGGING_NODE).stdout_occurrences(REARM_MARKER),
            writer.acked(),
        );
        sleep(MARKER_POLL).await;
    }
    writer.stop().await;
    // A pass can remove a segment that a pull still needs, and a chunk read of
    // it evicts the offer and restarts that pull. Each request still in flight
    // under the evicted offer draws a restart as well, until node 2 asks for
    // the next offer. A restart with no such read since the last offer means
    // that a pass dropped the served offer itself.
    let mut evicted = false;
    for line in harness.node(0).stdout_plain().lines() {
        if line.contains(EVICTION_MARKER) {
            evicted = true;
        } else if line.contains(SERVING_MARKER) {
            evicted = false;
        } else if line.contains(RESTART_MARKER) {
            assert!(
                evicted,
                "node 0 restarted the pull of node 2 without a failed chunk read: it built {} \
                 offer(s) for it, and node 2 scheduled {} re-arm(s)",
                harness.node(0).stdout_occurrences(SERVING_MARKER),
                harness.node(LAGGING_NODE).stdout_occurrences(REARM_MARKER),
            );
        }
    }
}

/// Node 0 serves one group at a time. Node 2 lags on one group that node 0
/// leads and has no room to stage it, then node 1 lags on another group that
/// node 0 leads. The offer that node 2 renews without pulling a byte must not
/// keep the slot from node 1.
///
/// The primary rebalancer gives node 1 a group once it is back, and may take
/// the held group from node 0. Its offer there still holds the slot for one
/// offer lifetime, past [`SLOT_BUDGET`].
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_receiver_without_staging_room_when_another_group_waits_on_its_donor_should_install_the_waiting_group()
 {
    let mut harness = offers_cluster(&[(
        "partition.transfer_served_cache_bytes_max",
        ONE_TRANSFER_SLOT,
    )]);
    harness.start().await.expect("start the cluster");
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to the node");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(SLOT_PARTITIONS),
                message_expiry: Some(IggyExpiry::NeverExpire),
                messages_required_to_save: Some(1),
                durability: Durability::Persisted,
                consumer_offset_durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the topic");
    let [held, waiting] = partitions_led_by_node_zero(&harness).await;
    produce_to(&client, held, ISOLATED_SENDS).await;
    produce_to(&client, waiting, ISOLATED_SENDS).await;
    sleep(Duration::from_secs(1)).await;

    harness.stop_node(LAGGING_NODE).expect("stop node 2");
    produce_to(&client, held, MESSAGES_COUNT).await;
    let reserve = resolve_config_paths(&HashMap::from([(
        "node.free_space_reserve".to_owned(),
        UNREACHABLE_RESERVE.to_owned(),
    )]))
    .expect("valid server config path");
    for (name, value) in reserve {
        harness.node_mut(LAGGING_NODE).add_env(name, value);
    }
    harness.restart_node(LAGGING_NODE).expect("restart node 2");
    await_marker(&harness, LAGGING_NODE, STAGING_REFUSED_MARKER).await;

    harness.stop_node(WAITING_NODE).expect("stop node 1");
    produce_to(&client, waiting, MESSAGES_COUNT).await;
    harness.restart_node(WAITING_NODE).expect("restart node 1");
    await_marker(&harness, WAITING_NODE, CONVERSION_MARKER).await;

    let deadline = Instant::now() + SLOT_BUDGET;
    while harness
        .node(WAITING_NODE)
        .stdout_occurrences(INSTALL_MARKER)
        == 0
    {
        assert!(
            Instant::now() < deadline,
            "node 1 never installed partition {waiting} within {SLOT_BUDGET:?}: node 0 kept \
             its one slot for partition {held}, whose offer node 2 renewed {} time(s) without \
             room to stage it",
            harness
                .node(LAGGING_NODE)
                .stdout_occurrences(STAGING_REFUSED_MARKER),
        );
        sleep(MARKER_POLL).await;
    }
}

/// Node 2 lags past the evicted ring of the retained topic while a bulky
/// writer keeps the donor's cleaner removing segments. Returns once node 2
/// converted to a transfer, with the writer still running.
async fn lag_node_two_under_retention(harness: &mut TestHarness) -> BulkyWriter {
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to the node");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                max_topic_size: Some(MaxTopicSize::Custom(IggyByteSize::from(
                    RETAINED_TOPIC_BYTES,
                ))),
                messages_required_to_save: Some(1),
                segment_size: Some(IggyByteSize::from(MIN_TOPIC_SEGMENT_SIZE)),
                durability: Durability::Persisted,
                consumer_offset_durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the retained topic");
    produce_bulky(&client, RETAINED_SENDS, BULKY_PAYLOAD_LEN).await;
    sleep(Duration::from_secs(1)).await;
    harness.stop_node(LAGGING_NODE).expect("stop node 2");
    produce(&client, ISOLATED_SENDS).await;
    let writer = BulkyWriter::start(client);
    harness.restart_node(LAGGING_NODE).expect("restart node 2");
    await_marker(harness, LAGGING_NODE, CONVERSION_MARKER).await;
    writer
}

/// Three nodes on one shard each, with the evicted ring of the specs above
/// and `overrides` on every node.
fn offers_cluster(overrides: &[(&str, &str)]) -> TestHarness {
    let overrides: HashMap<String, String> = [
        ("sharding.cpu_allocation", "0..1"),
        ("partition.evicted_ring_capacity", "64"),
    ]
    .iter()
    .chain(overrides)
    .map(|(path, value)| ((*path).to_owned(), (*value).to_owned()))
    .collect();
    let extra_envs = resolve_config_paths(&overrides).expect("valid server config paths");
    TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(extra_envs).build())
        .cluster_nodes(3)
        .build()
        .expect("build the harness")
}

/// Two partitions of the topic whose primary is node 0.
async fn partitions_led_by_node_zero(harness: &TestHarness) -> [u32; 2] {
    let client =
        connect_without_login(harness.node(0).tcp_addr().expect("node 0 serves tcp")).await;
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .expect("sign in");
    let stream = Identifier::named(STREAM_NAME).expect("stream identifier");
    let topic = Identifier::named(TOPIC_NAME).expect("topic identifier");
    let mut led = Vec::new();
    for partition_id in 0..SLOT_PARTITIONS {
        let route = partition_route(&client, &stream, &topic, partition_id).await;
        if route.primary_replica == 0 {
            led.push(partition_id);
        }
    }
    led.try_into()
        .unwrap_or_else(|led| panic!("node 0 must lead two partitions, it leads {led:?}"))
}

async fn produce_to(client: &IggyClient, partition_id: u32, count: u32) {
    for sequence in 0..count {
        let mut messages =
            vec![IggyMessage::from_str(&format!("message-{sequence}")).expect("message")];
        client
            .send_messages(
                &Identifier::named(STREAM_NAME).expect("stream identifier"),
                &Identifier::named(TOPIC_NAME).expect("topic identifier"),
                &Partitioning::partition_id(partition_id),
                &mut messages,
            )
            .await
            .expect("send message");
    }
}

/// Sends one [`BULKY_PAYLOAD_LEN`] message per [`BULKY_WRITE_INTERVAL`] from
/// its own task until stopped. A failed send is not retried.
struct BulkyWriter {
    stop: Arc<AtomicBool>,
    acked: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl BulkyWriter {
    fn start(client: IggyClient) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let acked = Arc::new(AtomicU64::new(0));
        let task = tokio::spawn({
            let stop = Arc::clone(&stop);
            let acked = Arc::clone(&acked);
            async move {
                let stream = Identifier::named(STREAM_NAME).expect("stream identifier");
                let topic = Identifier::named(TOPIC_NAME).expect("topic identifier");
                let filler = "x".repeat(BULKY_PAYLOAD_LEN);
                let mut sequence = 0_u32;
                while !stop.load(Ordering::Relaxed) {
                    let payload = format!("{}{filler}", bulky_payload_prefix(sequence));
                    let mut messages = vec![IggyMessage::from_str(&payload).expect("message")];
                    sequence += 1;
                    if client
                        .send_messages(
                            &stream,
                            &topic,
                            &Partitioning::partition_id(PARTITION_ID),
                            &mut messages,
                        )
                        .await
                        .is_ok()
                    {
                        acked.fetch_add(1, Ordering::Relaxed);
                    }
                    sleep(BULKY_WRITE_INTERVAL).await;
                }
            }
        });
        Self { stop, acked, task }
    }

    fn acked(&self) -> u64 {
        self.acked.load(Ordering::Relaxed)
    }

    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.expect("the bulky writer task ends");
    }
}
