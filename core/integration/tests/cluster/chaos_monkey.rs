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

//! Runs producers and consumers against a cluster of real server processes
//! while a scenario injects faults: kills, graceful stops, freezes, cut peer
//! links, or the loss of every node at once. This is an opt-in test that takes
//! several minutes.
//!
//! # What it checks
//!
//! Producers put their identity and sequence number in each message id. The
//! test checks acknowledged messages against those ids, their payloads and
//! their order. Consumer group members join and leave during the run, while
//! standalone consumers also read and commit offsets.
//!
//! The main topic uses small segments and expires old messages. A second topic
//! keeps its full history so the final checks can cover sealed segments too.
//! Both use the configured durability, `replicated` unless the scenario says
//! otherwise. After the faults stop, readers drain their partitions. The test
//! compares each node's topic stats and group membership, and reads every
//! partition's log and stored offsets from its primary, the only replica that
//! serves reads. It then disconnects its own clients, sends SIGTERM to every
//! node at once and always compares the persisted segment files byte for byte
//! and the consumer and group offset files by value across the replicas. That
//! comparison counts only when the online checks passed, every node was still
//! running and every node stopped cleanly; otherwise it is recorded as a
//! diagnostic.
//!
//! Missing, corrupt, reordered, phantom or unexplained duplicate messages fail
//! the test. So do partial batches, incorrect offset confirmations, missed
//! deliveries, conflicting reads or group assignments, unexpected node exits,
//! panics or fatal shard errors in a node's logs, a graceful stop that needs
//! SIGKILL or exits with a failure status, and replicas that disagree.
//! Expiry must actually delete segments during the run. A short run that never
//! exercises expiry fails.
//!
//! # Running it
//!
//! Build the server first. The test starts the binary already in `target/`.
//!
//! ```text
//! cargo build --bin iggy-server
//! IGGY_TEST_CHAOS_SCENARIO=crash-restart IGGY_TEST_CHAOS_SEED=7 \
//!     cargo nextest run -p integration --run-ignored only --no-capture -E 'test(chaos_monkey)'
//! ```
//!
//! Without `IGGY_TEST_CHAOS_SEED`, each run chooses and prints a random seed.
//! The printed configuration line names every setting, so a run can be
//! repeated from it. The seed repeats random choices, not thread scheduling,
//! disk latency or recovery progress. A failure is still a failed invariant,
//! not an expected consequence of choosing a random workload. To investigate
//! a run-order effect, repeat the same configurations alone and in both
//! orders, using the same server binary. Compare actual fault times and
//! retained message ranges.
//!
//! # Scenarios
//!
//! `IGGY_TEST_CHAOS_SCENARIO` picks the fault plan. Times are seconds from the
//! start of the chaos phase; `g` is the kill interval, `d` the downtime, `n`
//! the node count. Every plan restores what it broke before the drain; a plan
//! cut short by a failed restart resumes, heals and restarts what is still
//! broken before it returns.
//!
//! | Scenario | Faults | Reproduces, expected outcome |
//! | --- | --- | --- |
//! | `random-kill` (default) | every `g`, SIGKILL a random node, restart it after `d`; 5 nodes | pass |
//! | `baseline` | none | pass; checks the workload itself |
//! | `control` | none; 20% of sends resend an acknowledged batch | pass, and the logs hold a duplicate of every resent message, which shows the checks see every copy |
//! | `crash-restart` | each node in turn: SIGKILL after `g`, restart from disk after `d` | pass. With `persisted`, a build with #4433 applied lost every acknowledged message here |
//! | `rolling-restart` | each node in turn: graceful stop, start after `d` | fails on master with the producer stall described below: two producers got `disconnected` on every send after a stop, 1,435 times each, and never recovered. Expected: pass |
//! | `pause` | each node in turn: SIGSTOP for `d`, then SIGCONT | fails on master like `isolate`: the cluster evicts the frozen node's client sessions and the standalone consumers stay at `unauthenticated` |
//! | `isolate` | each node in turn: every replica-to-replica connection of the node reset and redials refused for `d`, then restored; clients still reach it | fails on master: session eviction leaves the standalone consumers at `unauthenticated` until the end (see below) |
//! | `kill-storm` | four SIGKILL and restart cycles `g` apart, `d` down each | pass |
//! | `cascading-crash` | for each node: SIGKILL it, SIGKILL its successor `SECOND_KILL_DELAY_SECS` later during the view change, restart both `d` after the second kill; `persisted` | fails on master with `persisted`: after the restarted pair elected a new view, the surviving node fenced partition 0 as divergent (`partition WAL append does not extend its history`, then a `ShardFatal` and a process exit) and the partition stayed frozen. With `replicated` on 3 nodes one node stays alive alone for `d`, so acknowledged writes held only by the killed pair, and not yet handed to the OS there, are lost by design, the same mechanism as `full-outage`. #4476 and #4500 cover the fenced replica and the survivor election, not that loss |
//! | `full-outage` | SIGKILL every node at once after `g`, restart all after `d`; `persisted` | fails on master with `persisted`: the cluster recovers and loses nothing, but every producer stays `disconnected` until the end, the producer stall described below. With `replicated`, acknowledged writes that a server had not yet handed to the OS are lost by design, so that setting can fail |
//! | `rolling-crash` | `crash-restart` on 1 partition at 30k messages/s from 12 producers in batches of 100, `persisted`, a kill every 80 s and 40 s down, for 360 s | #4438: a restarted replica logs `needs state transfer`, never finishes the transfer and keeps serving a stale prefix. Timing dependent; the loss reaches millions of messages at this load. Expected: pass |
//! | `membership-move` | admit node `n` through the cluster API and promote it to a metadata voter. Move partition 0 of both topics from node `n-1` to node `n`, which becomes its primary, and SIGKILL node 1 for `d` as soon as the move is admitted. Then evacuate node `n`, which moves the copies back and removes it, and SIGKILL node 0 for `d` as soon as the evacuation is admitted. Every operation must complete, node `n` must exit cleanly, and the cluster must end on its static voters with every partition on every node | pass |
//! | `split-primaries` | `crash-restart`, then a 60 s window without faults, opened once the replica mesh has formed, in which the p99 latency of an acknowledged batch and the longest gap between acknowledgements must stay under `IGGY_TEST_CHAOS_P99_LIMIT_MS` | #4436: once partition primaries sit on different nodes, the SDK moves its session on nearly every send. `given_partitions_on_different_primaries_when_sending_round_robin_should_keep_the_session` in `partition_primary_routing/rebalance.rs` is the deterministic test. Expected: pass |
//!
//! `isolate` needs no privileges: the harness relays every replica link over
//! loopback. A cut closes the node's relayed connections, so its peers see EOF
//! or a reset at once and redial, and every redial is closed on accept. That
//! is a connection-reset partition of the peer links, not a silent packet
//! drop, and clients still reach the node. PR #4474's Docker disconnect
//! dropped packets silently, for peers and clients alike, so the two
//! scenarios exercise different failure detection.
//!
//! The scenario defaults below can be overridden one by one. PR #4474's
//! variables map as `KILL_GAP` to `KILL_INTERVAL_SECS`, `DOWN_SECONDS` to
//! `DOWNTIME_SECS`, `SECONDS_RUN` to `DURATION_SECS`, `MEASURE_SECONDS` to
//! `MEASURE_SECS`, `P99_LIMIT_MS` to `P99_LIMIT_MS` and `SECOND_KILL_DELAY` to
//! `SECOND_KILL_DELAY_SECS`. `SECONDS_RUN` excludes the measure phase, while
//! `DURATION_SECS` includes the measure window: PR #4474's `split-primaries`
//! (110 s plus 60 s) maps to `DURATION_SECS=170`, and the default here is 150,
//! 90 s of faults plus the 60 s window.
//!
//! | Variable (`IGGY_TEST_CHAOS_` prefix) | Meaning | Default |
//! | --- | --- | --- |
//! | `SCENARIO` | fault plan | `random-kill` |
//! | `NODES` | cluster size, at least 3 | 5 for `random-kill`, 3 otherwise |
//! | `DURABILITY` | `replicated` or `persisted`, both topics | `replicated`; `persisted` for `cascading-crash`, `full-outage`, `rolling-crash` |
//! | `DURATION_SECS` | chaos phase, faults plus measure window | 120, `rolling-crash` 360, `split-primaries` and `membership-move` 150 |
//! | `KILL_INTERVAL_SECS` | `random-kill`: period between kills; other plans: quiet time before each fault; also bounds the wait for a formed replica mesh before the measure window | 15; `kill-storm` 12; `full-outage` 20; `rolling-crash` 80 |
//! | `DOWNTIME_SECS` | how long a fault lasts | 5; `crash-restart`, `full-outage`, `split-primaries` 15; `pause`, `isolate` 20; `kill-storm` 8; `rolling-crash` 40 |
//! | `SECOND_KILL_DELAY_SECS` | `cascading-crash`: gap between the two kills | 6 |
//! | `PARTITIONS` | partitions of both topics | 4; `rolling-crash` 1 |
//! | `PRODUCERS` | main-topic producers, at least `PARTITIONS`; `producer % partitions` picks the partition | 8; `rolling-crash` 12 |
//! | `BATCH` | messages per send | 10; `rolling-crash` 100 |
//! | `RATE` | target new messages per second over all main-topic producers, 0 for a fixed pause between batches; the history producers are unpaced | 0; `rolling-crash` 30000 |
//! | `PAYLOAD_BYTES` | pad each payload to this length, 0 for none | 0 |
//! | `RESEND_RATE` | share of sends that resend an acknowledged batch. Keep it to `control`: elsewhere a resent copy satisfies the missing check for an acknowledged batch that got no offset confirmation, so its loss would go unseen (a confirmed original is still caught by the confirmation check) | 0; `control` 0.2 |
//! | `MEASURE_SECS` | fault-free window at the end with the latency check, 0 for none | 0; `split-primaries` 60 |
//! | `P99_LIMIT_MS` | allowed p99 of acknowledged-batch latency in that window | 1000 |
//! | `SEED` | random choices | random |
//!
//! These are chaos-phase settings; startup, draining and verification take
//! additional time, and the wait for a formed mesh can extend the chaos phase
//! by up to one kill interval.
//!
//! # Reports and logs
//!
//! The printed artifact directory under `test_logs/` is retained on success
//! and failure. Remove it when the investigation is done; it includes server
//! data as well as logs. `chaos.jsonl` contains one JSON object per line:
//! metadata, phase changes, fault events, node views, retained message ranges,
//! counters, check results and the final verdict. Metadata includes the server
//! binary's SHA-256, host details and workload settings. Each node record points
//! to its saved effective configuration.
//!
//! Events are written as they happen. A report without a `finished` event is
//! incomplete, for example after a timeout or forced termination. A `panicked`
//! verdict records an interrupted check, not a successful run. The final disk
//! comparison always runs. After failed online checks or an unclean stop it is
//! recorded as a `diagnostic` check and adds no violations.
//!
//! Current captures are `server_<id>_stdout.log` and `server_<id>_stderr.log`.
//! Earlier captures are saved in `server_<id>_incarnation_<n>/` before each
//! restart, including startup retries. This test captures logs even when
//! `IGGY_TEST_VERBOSE` is set, and prints only short failure excerpts.
//! Client logs and the test's panic text are saved in `test_stdout.log`.
//!
//! # Observed failures and check limitations
//!
//! These are investigation notes, not reasons to accept a failing run:
//!
//! - Earlier runs found a rejoining node with committed messages still only
//!   in memory and different segment files after shutdown. The shutdown path
//!   has since changed, so that diagnosis needs rechecking. The stress case
//!   used seed 99, 180 seconds, a 14-second kill interval and 10-second downtime.
//!   That configuration does not fail on every run.
//! - Under `replicated` durability, a restarted node repairs partition logs
//!   from op 1. Repairing replicas can stop contributing to the write quorum.
//!   Heavy disk load has stalled partitions for over a minute.
//! - A `next` poll can observe a node before an acknowledged offset store has
//!   been applied there. The test counts these reads as redeliveries and checks
//!   stored offsets at the end; it cannot distinguish them from a lost store
//!   during the workload.
//! - Only a partition's primary serves polls and offset reads; a backup
//!   answers `not_primary`. The final reads therefore go through one TCP
//!   client, which the server routes to each primary, and the replicas are
//!   compared at rest instead of online.
//! - In `isolate` and `pause`, clients connected to the cut-off node kept their
//!   TCP connection while the cluster evicted their sessions (the other nodes
//!   log `Eviction(NoSession)`). An evicted session's poll gets
//!   `Unauthenticated`; the SDK's poll router treats that as a connection
//!   failure and probes with a PING (`core/sdk/src/driver/poll_router.rs`,
//!   `send_poll_control` and `poll_connection_failed`), and the server admits
//!   PING without a bound session (`core/server/src/dispatch/mod.rs`, the
//!   request classification). The probe succeeds, so the client never signs in
//!   again, while sends and joins take the generic path that reconnects. The
//!   standalone consumers then got `unauthenticated` on every poll until the
//!   end and never drained; producers and group members recovered. The
//!   drain violation names the stuck clients.
//! - In `full-outage` with `persisted` every producer, and in
//!   `rolling-restart` some of them, answered `disconnected` on every send
//!   after their node came back and never recovered. The send that first
//!   hits the dead connection does reconnect: `send_raw_with_context` in
//!   `core/sdk/src/tcp/tcp_client.rs` retries the connection every second
//!   without limit. Once that reconnect ends without the client signed in
//!   again, the stall is permanent: `send_messages` checks the client state
//!   first (`core/common/src/traits/binary_impls/messages.rs`, via
//!   `fail_if_not_authenticated` in `core/common/src/traits/binary_auth.rs`)
//!   and returns `Disconnected` before the transport's reconnect path can
//!   run again. Which reconnect fails, gives up, or is abandoned when the
//!   test's call timeout drops it is not traced yet. The harness connects
//!   the TCP transport itself and wraps it with `IggyClient::create`
//!   (`core/integration/src/harness/handle/client_builder.rs`), so
//!   `IggyClient::connect` never runs and the SDK heartbeat, whose ungated
//!   PING would take the reconnect path, never starts. Polls pass the same
//!   state check, so why the consumers recovered here is not traced yet
//!   either. The SDK fix belongs in its own issue.
//! - In `cascading-crash` with `persisted`, the surviving node adopted the
//!   restarted pair's new view, stalled repairing the ops above its commit,
//!   then logged `partition WAL append does not extend its history`, fenced
//!   partition 0 with a `ShardFatal` and exited. No acknowledged message was
//!   lost, but the partition stayed frozen.
//! - The final reads run after the drain and the convergence wait. An empty
//!   poll below the end the nodes list there is a primary read-path anomaly:
//!   the read retries it, and each topic with retries gets a failed
//!   `settled_reads` check event, without a violation.
//! - A committed send or retried duplicate can be acknowledged without offset
//!   confirmation. The test checks the batch's messages but cannot verify its
//!   acknowledged placement. It fails if a producer gets no confirmations.
//! - Metadata log divergence has been observed separately in the simulator
//!   with `workload-fuzz --seed 62 --plane metadata --faults swarm --crash-prob
//!   0.01 --restart-prob 0.05 --crash-primary`. One traced path adopts a
//!   `StartView` probe without canonical headers and commits a discarded-view
//!   operation. This real-process test has not established that failure path.
//!
//! # Not ported from PR #4474, follow-ups
//!
//! - Counting `needs state transfer` log lines.
//! - The `unacked_but_present` count of unacknowledged messages that landed.
//! - Resends from a fresh session.
//! - A key-based (`messages_key`) partitioning check.
//! - A relay blackhole mode that drops packets silently instead of resetting
//!   connections.
//! - fsync and power-loss durability. SIGKILL keeps the page cache, so a
//!   `persisted` pass proves the flush out of process memory, not the
//!   stable-storage barrier.
//! - `rolling-crash` scale: the per-id sets and the observed log are never
//!   pruned, about 2 GB of test RSS at 10.8M messages. Per-producer sequence
//!   bitsets would fix it.
//!
//! The `IGGY_TEST_` variables are test controls. They are forwarded to child
//! processes, whose environment validation permits that prefix.

use self::report::Report;
use aws_lc_rs::digest::{Context, SHA256};
use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use iggy::prelude::*;
use integration::harness::handle::common::SIGTERM_TIMEOUT;
use integration::harness::{
    GroupPoller, ServerHandle, StopOutcome, TestBinary, TestBinaryError, TestHarness,
    TestServerConfig, cargo_bin_path, disk, log_capture, resolve_config_paths,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde::Serialize;
use serde_json::json;
use serial_test::parallel;
use std::collections::{BTreeMap, HashMap, HashSet, btree_map};
use std::fmt::{self, Write as _};
use std::fs::File;
use std::future::Future;
use std::io::Read;
use std::ops::RangeInclusive;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use sysinfo::System;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout, timeout_at};

mod report;

mod config;
mod consumer;
mod convergence;
mod faults;
mod membership;
mod producer;
mod summary;
mod verify;
mod workload;
use config::{Action, ChaosConfig, Scenario, Step};
use consumer::{
    ConsumerOutcome, SamplerOutcome, run_consumer, run_iggy_consumer, run_member, sample_group,
    start_iggy_consumer,
};
use convergence::{
    Convergence, NodeView, PartitionView, connect_http, connect_reader, connect_verifiers,
    wait_for_convergence,
};
use faults::{FaultStats, run_monkey};
use membership::Membership;
use producer::{Confirmation, ProducerOutcome, run_producer};
use summary::{fatal_report, record_summary, report_nodes, run_metadata, stamp, stamp_at, tail};
use verify::{LogEntry, LogStats, check_measure_window, check_resends, report, verify_logs};
use workload::{
    ConsumerPhase, ErrorTally, Failure, MessageKey, ObservedLog, Outcomes, ProducerPhase, Reader,
    Target, TaskContext, Workload, batch_keys, call,
};

const STREAM_NAME: &str = "chaos-stream";
const TOPIC_NAME: &str = "chaos-topic";
const HISTORY_TOPIC_NAME: &str = "chaos-history";
const GROUP_NAME: &str = "chaos-group";
/// Low-level members that churn. The `IggyConsumer` comes on top.
const GROUP_MEMBERS: u32 = 3;
/// The smallest segment the server accepts, so segments rotate under the kills.
const SEGMENT_SIZE_BYTES: u64 = 1024 * 1024;
/// A partition fills a segment in about half a minute, so sealed segments
/// expire and get deleted during the run, while every reader stays much
/// closer to the end than this.
const MESSAGE_EXPIRY: Duration = Duration::from_secs(30);
/// Standalone consumers get this id plus their partition. Away from
/// `VERIFIER_CONSUMER_ID`.
const FIRST_CONSUMER_ID: u32 = 10;
/// The server hashes this name into the standalone `IggyConsumer`'s id.
const STANDALONE_ICONSUMER_NAME: &str = "chaos-consumer";
const STANDALONE_ICONSUMER_PARTITION: u32 = 0;

const SCENARIO_ENV: &str = "IGGY_TEST_CHAOS_SCENARIO";
const NODES_ENV: &str = "IGGY_TEST_CHAOS_NODES";
const DURABILITY_ENV: &str = "IGGY_TEST_CHAOS_DURABILITY";
const DURATION_ENV: &str = "IGGY_TEST_CHAOS_DURATION_SECS";
const KILL_INTERVAL_ENV: &str = "IGGY_TEST_CHAOS_KILL_INTERVAL_SECS";
const DOWNTIME_ENV: &str = "IGGY_TEST_CHAOS_DOWNTIME_SECS";
const SECOND_KILL_DELAY_ENV: &str = "IGGY_TEST_CHAOS_SECOND_KILL_DELAY_SECS";
const PARTITIONS_ENV: &str = "IGGY_TEST_CHAOS_PARTITIONS";
const PRODUCERS_ENV: &str = "IGGY_TEST_CHAOS_PRODUCERS";
const BATCH_ENV: &str = "IGGY_TEST_CHAOS_BATCH";
const RATE_ENV: &str = "IGGY_TEST_CHAOS_RATE";
const PAYLOAD_BYTES_ENV: &str = "IGGY_TEST_CHAOS_PAYLOAD_BYTES";
const RESEND_RATE_ENV: &str = "IGGY_TEST_CHAOS_RESEND_RATE";
const MEASURE_ENV: &str = "IGGY_TEST_CHAOS_MEASURE_SECS";
const P99_LIMIT_ENV: &str = "IGGY_TEST_CHAOS_P99_LIMIT_MS";
const SEED_ENV: &str = "IGGY_TEST_CHAOS_SEED";
/// Every node must survive the loss of one peer, and `isolate` and
/// `cascading-crash` need a third node to make that loss matter.
const MIN_NODES: usize = 3;
/// `kill-storm` runs this many kill and restart cycles.
const KILL_STORM_CYCLES: usize = 4;
/// A resend picks one of this many most recent acknowledged batches.
const RESEND_HISTORY: u64 = 64;

/// Every reconnect gives a client a new id, so a member whose node dies stays
/// behind as a stale member until its lease expires. The lease lasts 1.2 x the
/// client heartbeat interval. These values (taken from `client_table_restart.rs`)
/// expire it within one kill interval instead of the default 36 s.
const GROUP_HEARTBEAT_INTERVAL: &str = "500ms";
const CLIENT_HEARTBEAT_INTERVAL: &str = "7s";
/// Each node runs its own segment cleaner on a timer that starts at boot.
/// With the default one-minute interval, a node killed within a minute of its
/// boot never cleans, so expiry would barely run during the chaos phase.
const CLEANER_INTERVAL: &str = "1s";
/// A simultaneous stop has no running handoff destination. Leave enough of
/// the five-second grace for the final journal drain on every shard.
const SHUTDOWN_POLL_INTERVAL: &str = "50ms";
const CLUSTER_SECRET: &str = "chaos-monkey-membership-secret-0123456789abcdef";

/// Between batches when no rate is set.
const PRODUCER_PAUSE: Duration = Duration::from_millis(50);
const POLL_BATCH: u32 = 100;
const POLL_PAUSE: Duration = Duration::from_millis(50);
const RETRY_PAUSE: Duration = Duration::from_millis(100);
const MEMBER_SESSION_MS: RangeInclusive<u64> = 1_000..=4_000;
const MEMBER_PAUSE_MS: RangeInclusive<u64> = 0..=1_000;
const ICONSUMER_COMMIT_INTERVAL: Duration = Duration::from_secs(1);

/// Above the SDK's own 30 s response timeout, so only a call that outlives
/// its own deadline trips it.
const CALL_TIMEOUT: Duration = Duration::from_secs(45);
const CALL_TIMED_OUT: &str = "call_timed_out";
const LEADER_LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const GROUP_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(60);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(90);
const DRAIN_CHECK_INTERVAL: Duration = Duration::from_millis(500);
const CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(60);
const CONVERGENCE_RETRY: Duration = Duration::from_secs(1);

const VERIFIER_CONSUMER_ID: u32 = 1;
const VERIFY_BATCH: u32 = 1_000;
/// The final reads run after the drain and the convergence wait, so an empty
/// poll below the end the nodes list is a read-path anomaly of the primary,
/// not recovery noise. It is retried this often so the read can still finish,
/// and every retry is recorded as a failed `settled_reads` check.
const SETTLE_RETRIES: u32 = 5;
const SETTLE_PAUSE: Duration = Duration::from_millis(500);
/// Log lines that mean a node gave up on part of its work, with or without
/// exiting.
const FATAL_LOG_PATTERNS: [&str; 3] = [
    "shard thread returned error",
    "is divergent and was fenced",
    "abandoning it",
];
const STDERR_TAIL_LINES: usize = 20;
const REPORTED_EXAMPLES: usize = 5;
const FAILURE_SUMMARY_CHARS: usize = 240;
const DIGEST_BUFFER_SIZE: usize = 64 * 1024;

type SharedLog = Arc<Mutex<ObservedLog>>;

#[tokio::test(flavor = "multi_thread")]
#[parallel]
#[ignore = "runs for minutes against a multi-node cluster; run with --run-ignored only"]
async fn given_cluster_when_scenario_faults_hit_should_keep_acked_messages() {
    log_capture::use_saved_logs_on_failure();
    let config = ChaosConfig::from_env();
    let mut harness = build_cluster(&config);
    let mut report =
        Report::create(harness.test_dir(), Instant::now()).expect("create chaos report");
    println!("{config}\nartifacts: {}", harness.test_dir().display());
    report
        .record("started", &json!({"command_env": config.to_string()}))
        .expect("write run start");

    let result = AssertUnwindSafe(run_chaos(&mut harness, &config, &mut report))
        .catch_unwind()
        .await;
    let run = match result {
        Ok(run) => run,
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string panic payload");
            if let Err(error) = report.record(
                "finished",
                &json!({"outcome": "panicked", "error": message}),
            ) {
                eprintln!(
                    "cannot record panic in {}: {error}",
                    report.path().display()
                );
            }
            resume_unwind(payload);
        }
    };
    let violations = run.violations;
    let rate = run.achieved_rate.map_or_default(|rate| format!("; {rate}"));
    report
        .record(
            "finished",
            &json!({
                "outcome": if violations.is_empty() { "passed" } else { "failed" },
                "violations": violations,
            }),
        )
        .expect("write final verdict");
    let examples = violations
        .iter()
        .take(REPORTED_EXAMPLES)
        .map(|violation| {
            violation
                .lines()
                .next()
                .unwrap_or_default()
                .chars()
                .take(FAILURE_SUMMARY_CHARS)
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        violations.is_empty(),
        "{} violations:\n{examples}\nreport: {}{rate}",
        violations.len(),
        report.path().display()
    );
    println!(
        "all checks passed; report: {}{rate}",
        report.path().display()
    );
}

/// The verdict of a run and the rate line its final message prints.
struct ChaosRun {
    violations: Vec<String>,
    /// Achieved against target messages per second, when a rate was set.
    achieved_rate: Option<String>,
}

async fn run_chaos(
    harness: &mut TestHarness,
    config: &ChaosConfig,
    report: &mut Report,
) -> ChaosRun {
    report
        .record("metadata", &run_metadata(config))
        .expect("write run metadata");
    harness.start().await.expect("start the cluster");
    report_nodes(harness, report, "cluster_started");
    create_topic_and_group(harness, config).await;

    let started = Instant::now();
    report
        .record("phase", &json!({"name": "chaos"}))
        .expect("write chaos phase");
    let workload = Workload::spawn(harness, config, started).await;
    let measuring = Arc::clone(&workload.measuring);
    let mut violations = Vec::new();
    // Kill and restart block the calling thread for seconds. The multi-thread
    // runtime keeps the workload running on its worker threads meanwhile.
    let faults = run_monkey(
        harness,
        config,
        started,
        &measuring,
        &mut violations,
        report,
    )
    .await;
    report
        .record("phase", &json!({"name": "drain"}))
        .expect("write drain phase");
    let mut outcomes = workload.finish().await;
    outcomes.check(&mut violations);
    check_measure_window(config, &outcomes, &faults, &mut violations, report);
    let mut exited = HashSet::new();
    check_nodes_running(harness, config, "drain", &mut exited, &mut violations);
    record_check(report, "workload", &violations, "write workload check");

    report
        .record("phase", &json!({"name": "verify"}))
        .expect("write verification phase");
    let verifiers = connect_verifiers(harness, config.nodes, &mut violations).await;
    let reader = match connect_reader(harness, config.nodes).await {
        Ok(reader) => reader,
        Err(error) => {
            violations.push(format!("no TCP client for the final reads: {error}"));
            let achieved_rate = record_summary(report, config, &faults, &outcomes, None, &[]);
            return ChaosRun {
                violations,
                achieved_rate,
            };
        }
    };
    let convergence = wait_for_convergence(
        &verifiers,
        &reader,
        &outcomes.readers,
        config,
        started,
        &mut violations,
        report,
    )
    .await;
    let stats = verify_final_reads(
        harness,
        &reader,
        &convergence,
        config,
        &mut outcomes,
        &mut violations,
        report,
    )
    .await;
    let achieved_rate = record_summary(
        report,
        config,
        &faults,
        &outcomes,
        convergence.view.as_ref(),
        &stats,
    );
    record_check(report, "online", &violations, "write online checks");

    check_nodes_running(harness, config, "verify", &mut exited, &mut violations);

    report
        .record("phase", &json!({"name": "stop"}))
        .expect("write stop phase");
    // With no test client connected, a node's shutdown has only the
    // cluster's own work to drain.
    shut_down_test_clients(reader, verifiers).await;
    stop_and_compare_replicas(harness, config, &mut exited, &mut violations, report).await;
    ChaosRun {
        violations,
        achieved_rate,
    }
}

/// Reads both logs back and checks them against what the producers and readers saw, with the listed
/// ranges only from converged nodes.
async fn verify_final_reads(
    harness: &TestHarness,
    reader: &IggyClient,
    convergence: &Convergence,
    config: &ChaosConfig,
    outcomes: &mut Outcomes,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> [LogStats; 2] {
    // A node that did not converge may lag, so its listed ranges cannot
    // judge what the primaries returned.
    let checked_view = if convergence.converged {
        convergence.view.as_ref()
    } else {
        report
            .record(
                "check",
                &json!({
                    "name": "listed_ranges",
                    "outcome": "skipped",
                    "reason": "the nodes did not converge, so the retained-range and \
                               past-the-end checks have no trusted view",
                }),
            )
            .expect("write skipped listed-range checks");
        None
    };
    let stats = verify_logs(reader, checked_view, config, outcomes, violations, report).await;
    check_resends(config, outcomes, &stats, violations);
    for node in 0..config.nodes {
        if let Some(problem) = fatal_report(harness, node) {
            violations.push(format!("node {node} {problem}"));
        }
    }

    stats
}

/// Records the check `name` as passed when no violation was found so far.
fn record_check(report: &mut Report, name: &str, violations: &[String], action: &str) {
    report
        .record(
            "check",
            &json!({
                "name": name,
                "outcome": if violations.is_empty() { "passed" } else { "failed" },
                "violations": violations,
            }),
        )
        .expect(action);
}

/// Shuts down and drops the final reader, then every verifier, in that order.
async fn shut_down_test_clients(reader: IggyClient, verifiers: Vec<(usize, IggyClient)>) {
    shut_down_client("final-read", &reader).await;
    drop(reader);
    for (node, verifier) in &verifiers {
        shut_down_client(&format!("verifier-{node}"), verifier).await;
    }
    drop(verifiers);
}

/// Stops every node at once, records the nodes that did not stop cleanly, and compares the replica
/// files at rest. The comparison decides the verdict only after a clean run.
async fn stop_and_compare_replicas(
    harness: &mut TestHarness,
    config: &ChaosConfig,
    exited: &mut HashSet<usize>,
    violations: &mut Vec<String>,
    report: &mut Report,
) {
    // A graceful stop flushes what each node still holds in memory, so the
    // segment files can be compared byte for byte at rest.
    let data_paths: Vec<PathBuf> = harness
        .all_servers()
        .iter()
        .take(config.nodes)
        .map(integration::harness::ServerHandle::data_path)
        .collect();
    // Shutting the clients down took time, so a node that died meanwhile is
    // reported as an exit rather than as a failed wait at the stop.
    check_nodes_running(harness, config, "stop", exited, violations);
    report
        .record(
            "cluster_stop",
            &json!({
                "order": "SIGTERM to every node at once, then wait for each in node order",
                "test_clients_shut_down": ["final-read", "verifiers"],
                "grace_secs": SIGTERM_TIMEOUT.as_secs(),
                "nodes_already_exited": exited.iter().collect::<Vec<_>>(),
            }),
        )
        .expect("write cluster stop");
    harness
        .stop_all_at_once()
        .await
        .expect("stop the cluster for the at-rest comparison");
    report_nodes(harness, report, "cluster_stopped");
    // A node that died before the stop already has its violation, and the
    // status its stop collects says nothing about the shutdown.
    let unclean_stops: Vec<String> = (0..config.nodes)
        .filter(|node| !exited.contains(node))
        .filter_map(|node| {
            unclean_stop(harness.node(node))
                .map(|problem| format!("node {node} {problem} at the final stop"))
        })
        .collect();
    violations.extend(unclean_stops.iter().cloned());
    for node in (0..config.nodes).filter(|node| !exited.contains(node)) {
        if let Some(problem) = fatal_report(harness, node) {
            let violation = format!("node {node} {problem}");
            if !violations.contains(&violation) {
                violations.push(violation);
            }
        }
    }
    // The comparison always runs, so a failed run still shows whether the
    // replicas agree at rest, but it decides the verdict only after a clean
    // run: a failure or a SIGKILLed shutdown explains divergent files.
    let authoritative = violations.is_empty();
    report
        .record("phase", &json!({"name": "replica_files"}))
        .expect("write disk comparison phase");
    let comparison = disk::compare_replica_data(&data_paths, false);
    let offsets = disk::compare_replica_offsets(&data_paths);
    let mut problems = comparison.problems;
    problems.extend(offsets.problems);
    if authoritative {
        report
            .record(
                "check",
                &json!({
                    "name": "replica_files",
                    "outcome": if problems.is_empty() { "passed" } else { "failed" },
                    "files": comparison.files,
                    "offset_files": offsets.offsets.len(),
                    "violations": problems,
                }),
            )
            .expect("write disk comparison result");
        violations.extend(problems);
    } else {
        let reason = if unclean_stops.is_empty() {
            "online or shutdown checks failed".to_owned()
        } else {
            format!("a node did not stop cleanly: {}", unclean_stops.join("; "))
        };
        report
            .record(
                "check",
                &json!({
                    "name": "replica_files",
                    "outcome": "diagnostic",
                    "reason": reason,
                    "files": comparison.files,
                    "offsets": offsets.offsets,
                    "problems": problems,
                }),
            )
            .expect("write diagnostic disk comparison");
    }
}

/// Records a violation, once per node, for every static node that is no
/// longer running. Nothing stops a node after the chaos phase until the final
/// stop, so any exit before it is unexpected. A node admitted by the plan
/// leaves through its evacuation, which checks its exit.
fn check_nodes_running(
    harness: &TestHarness,
    config: &ChaosConfig,
    phase: &str,
    exited: &mut HashSet<usize>,
    violations: &mut Vec<String>,
) {
    for node in 0..config.nodes {
        if exited.contains(&node) || harness.node(node).is_running() {
            continue;
        }
        exited.insert(node);
        let problem =
            fatal_report(harness, node).unwrap_or_else(|| "logged no fatal error".to_owned());
        violations.push(format!(
            "node {node} exited during the {phase} phase; it {problem}"
        ));
    }
}

/// Disconnects a test client before the final stop. A failure is printed,
/// not a violation: the stop that follows is what the test checks.
async fn shut_down_client(name: &str, client: &IggyClient) {
    if let Err(failure) = call(client.shutdown()).await {
        println!("{name} client did not shut down cleanly: {failure}");
    }
}

/// Why the node's last graceful stop was not clean: it did not exit within
/// the SIGTERM grace and the harness killed it, it exited with a failure
/// status, or its exit status is unknown.
fn unclean_stop(server: &ServerHandle) -> Option<String> {
    let outcome = server.last_stop()?;
    if outcome.killed_after_timeout {
        return Some(format!(
            "did not exit within {}s of SIGTERM and was killed ({}; {})",
            SIGTERM_TIMEOUT.as_secs(),
            describe_exit(&outcome),
            shard_exits(server)
        ));
    }
    if let Some(error) = outcome.wait_error {
        return Some(format!(
            "could not be waited for on a graceful stop ({error}); exit status unknown"
        ));
    }
    match outcome.exit_status {
        None => Some("stopped with exit status unknown".to_owned()),
        Some(status) if !status.success() => Some(format!(
            "exited with {status} on a graceful stop ({})",
            shard_exits(server)
        )),
        Some(_) => None,
    }
}

fn describe_exit(outcome: &StopOutcome) -> String {
    outcome.exit_status.map_or_else(
        || "exit status unknown".to_owned(),
        |status| status.to_string(),
    )
}

/// The shards the server's join loop reported at its last shutdown, from its
/// per-shard `shard thread exited cleanly` and `abandoning it` lines.
fn shard_exits(server: &ServerHandle) -> String {
    let log = server.stdout_plain();
    let shard_ids = |marker: &str| -> Vec<&str> {
        log.lines()
            .filter(|line| line.contains(marker))
            .filter_map(|line| line.split("shard_id=").nth(1))
            .filter_map(|rest| rest.split_whitespace().next())
            .collect()
    };
    format!(
        "shards exited cleanly: [{}], abandoned: [{}]",
        shard_ids("shard thread exited cleanly").join(", "),
        shard_ids("abandoning it").join(", ")
    )
}

/// The fields a stop adds to its report event.
fn stop_fields(outcome: Option<StopOutcome>) -> serde_json::Value {
    json!({
        "exit_status": outcome.and_then(|outcome| outcome.exit_status).map(|status| status.to_string()),
        "killed_after_timeout": outcome.map(|outcome| outcome.killed_after_timeout),
        "wait_error": outcome.and_then(|outcome| outcome.wait_error).map(|error| error.to_string()),
    })
}

fn build_cluster(config: &ChaosConfig) -> TestHarness {
    let (handoff, drain, join) = if config.scenario == Scenario::RollingRestart {
        ("1s", "1800ms", "1900ms")
    } else {
        ("0s", "2200ms", "2400ms")
    };
    let mut overrides = HashMap::from([
        (
            "consumer_group.heartbeat_interval".to_owned(),
            GROUP_HEARTBEAT_INTERVAL.to_owned(),
        ),
        (
            "heartbeat.interval".to_owned(),
            CLIENT_HEARTBEAT_INTERVAL.to_owned(),
        ),
        (
            "data_maintenance.messages.interval".to_owned(),
            CLEANER_INTERVAL.to_owned(),
        ),
        (
            "sharding.shutdown_primary_handoff_timeout".to_owned(),
            handoff.to_owned(),
        ),
        (
            "sharding.shutdown_drain_timeout".to_owned(),
            drain.to_owned(),
        ),
        (
            "sharding.shutdown_poll_interval".to_owned(),
            SHUTDOWN_POLL_INTERVAL.to_owned(),
        ),
        ("sharding.shutdown_join_timeout".to_owned(), join.to_owned()),
    ]);
    // A joining node proves its grant over authenticated replica links.
    if config.scenario == Scenario::MembershipMove {
        overrides.extend([
            ("cluster.auth.enabled".to_owned(), "true".to_owned()),
            (
                "cluster.auth.shared_secret".to_owned(),
                CLUSTER_SECRET.to_owned(),
            ),
        ]);
    }
    let extra_envs = resolve_config_paths(&overrides).expect("valid server config paths");
    let mut builder = TestHarness::builder()
        .server(
            TestServerConfig::builder()
                .extra_envs(extra_envs)
                .preserve_logs_on_restart(true)
                .dump_logs_on_failure(false)
                .build(),
        )
        .cluster_nodes(config.nodes)
        .cleanup(false);
    // Only the scenario that cuts links pays for the relay hop.
    if config.scenario == Scenario::Isolate {
        builder = builder.peer_relays();
    }
    builder.build().expect("build the harness")
}

async fn create_topic_and_group(harness: &TestHarness, config: &ChaosConfig) {
    let target = Target::new();
    let client = harness.tcp_root_client().await.expect("root client");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let options = TopicCreateOptions {
        partitions_count: Some(config.partitions),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
            MESSAGE_EXPIRY,
        ))),
        segment_size: Some(IggyByteSize::from(SEGMENT_SIZE_BYTES)),
        durability: config.durability,
        ..TopicCreateOptions::default()
    };
    client
        .create_topic(&target.stream, TOPIC_NAME, &options)
        .await
        .expect("create the topic");
    let history = TopicCreateOptions {
        partitions_count: Some(config.partitions),
        segment_size: Some(IggyByteSize::from(SEGMENT_SIZE_BYTES)),
        durability: config.durability,
        ..TopicCreateOptions::default()
    };
    client
        .create_topic(&target.stream, HISTORY_TOPIC_NAME, &history)
        .await
        .expect("create the history topic");
    client
        .create_consumer_group(&target.stream, &target.topic, GROUP_NAME)
        .await
        .expect("create the consumer group");
}
