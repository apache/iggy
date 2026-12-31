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
//! lagging node pulls it.

use iggy_common::MIN_TOPIC_SEGMENT_SIZE;

use super::*;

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
/// A cleaner pass that lands before the pull reaches the oldest segment
/// takes one that the pull still needs, which restarts it once. Every later
/// pass takes segments that the pull holds already.
const RETENTION_RESTARTS_MAX: usize = 1;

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
    let restarts = harness.node(0).stdout_occurrences(RESTART_MARKER);
    assert!(
        restarts <= RETENTION_RESTARTS_MAX,
        "the donor's cleaner restarted the pull of node 2 {restarts} time(s): node 0 built {} \
         offer(s) for it, and node 2 scheduled {} re-arm(s)",
        harness.node(0).stdout_occurrences(SERVING_MARKER),
        harness.node(LAGGING_NODE).stdout_occurrences(REARM_MARKER),
    );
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
