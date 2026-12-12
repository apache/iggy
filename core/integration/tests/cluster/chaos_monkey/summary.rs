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

/// A panic, or a log line that says the node gave up on part of its work
/// without exiting.
pub(super) fn fatal_report(harness: &TestHarness, node: usize) -> Option<String> {
    if let Some(stderr) = harness.node(node).stderr_panic_report() {
        return Some(format!("panicked:\n{}", tail(&stderr)));
    }
    let (stdout, stderr) = harness.node(node).collect_logs();
    stdout
        .lines()
        .chain(stderr.lines())
        .find(|line| {
            FATAL_LOG_PATTERNS
                .iter()
                .any(|pattern| line.contains(pattern))
        })
        .map(|line| format!("logged a fatal error: {line}"))
}

pub(super) fn tail(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    lines[lines.len().saturating_sub(STDERR_TAIL_LINES)..].join("\n")
}

pub(super) fn stamp(started: Instant) -> String {
    stamp_at(started, Instant::now())
}

pub(super) fn stamp_at(started: Instant, at: Instant) -> String {
    format!("[{:>6.1}s]", at.duration_since(started).as_secs_f64())
}

/// Records the run's outcome and returns the achieved-rate line for the
/// final message when a rate was set.
pub(super) fn record_summary(
    report: &mut Report,
    config: &ChaosConfig,
    faults: &FaultStats,
    outcomes: &Outcomes,
    view: Option<&NodeView>,
    stats: &[LogStats],
) -> Option<String> {
    record_producers(report, outcomes);
    for consumer in &outcomes.consumers {
        report
            .record(
                "consumer",
                &json!({
                    "name": consumer.name,
                    "deliveries": consumer.deliveries,
                    "joins": consumer.churn.as_ref().map(|churn| churn.joins),
                    "leaves": consumer.churn.as_ref().map(|churn| churn.leaves),
                    "errors": consumer.errors.counts,
                }),
            )
            .expect("write consumer outcome");
    }
    for reader in &outcomes.readers {
        let received = reader.received.lock().expect("received ids lock");
        report
            .record(
                "reader",
                &json!({
                    "name": reader.name,
                    "received": received.ids.len(),
                    "redelivered": received.deliveries - received.ids.len(),
                }),
            )
            .expect("write reader outcome");
    }
    for stats in stats {
        report
            .record(
                "log",
                &json!({
                    "topic": stats.topic,
                    "messages": stats.messages,
                    "duplicates": stats.duplicates,
                    "empty_polls_mid_log": stats.empty_polls_mid_log,
                }),
            )
            .expect("write log outcome");
    }
    let resent_batches: u64 = outcomes
        .producers
        .iter()
        .chain(&outcomes.history_producers)
        .map(|producer| producer.resent_batches)
        .sum();
    let measured_batches: usize = outcomes
        .producers
        .iter()
        .map(|producer| producer.measured_latencies.len())
        .sum();
    let achieved_rate: f64 = outcomes
        .producers
        .iter()
        .map(ProducerOutcome::achieved_rate)
        .sum();
    let target_rate = (config.rate > 0).then_some(config.rate);
    report
        .record(
            "summary",
            &json!({
                "kills": faults.kills, "leader_kills": faults.leader_kills,
                "stops": faults.stops, "pauses": faults.pauses,
                "isolations": faults.isolations, "outages": faults.outages,
                "resent_batches": resent_batches,
                "measured_batches": measured_batches,
                "achieved_rate": achieved_rate,
                "target_rate": target_rate,
                "empty_polls_mid_log": stats.iter().map(|stats| stats.empty_polls_mid_log).sum::<u64>(),
                "group_samples": outcomes.sampler.samples,
                "group_sample_errors": outcomes.sampler.errors.counts,
                "view": view,
            }),
        )
        .expect("write run summary");
    target_rate.map(|target| {
        format!("main-topic producers achieved {achieved_rate:.0} of {target} messages/s")
    })
}

/// Records the outcome of every producer of both topics.
fn record_producers(report: &mut Report, outcomes: &Outcomes) {
    let producers = [
        (TOPIC_NAME, &outcomes.producers),
        (HISTORY_TOPIC_NAME, &outcomes.history_producers),
    ];
    for (topic, producers) in producers {
        for producer in producers {
            report
                .record(
                    "producer",
                    &json!({
                        "topic": topic,
                        "producer": producer.producer,
                        "partition": producer.partition,
                        "acked_batches": producer.acked_batches,
                        "resent_batches": producer.resent_batches,
                        "measured_batches": producer.measured_latencies.len(),
                        "retried_batches": producer
                            .attempts
                            .iter()
                            .filter(|&&batch_attempts| batch_attempts > 1)
                            .count(),
                        "unconfirmed_batches": producer
                            .acked_batches
                            .saturating_sub(producer.confirmations.len() as u64),
                        "longest_wait_secs": producer.longest_wait.as_secs_f64(),
                        "achieved_rate": producer.achieved_rate(),
                        "target_rate": producer.target_rate,
                        "errors": producer.errors.counts,
                    }),
                )
                .expect("write producer outcome");
        }
    }
}

pub(super) fn run_metadata(config: &ChaosConfig) -> serde_json::Value {
    let mut system = System::new().expect("sysinfo supports this platform");
    system.refresh_all();
    let recorded_unix_ms = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_millis();
    json!({
        "recorded_unix_ms": recorded_unix_ms,
        "scenario": config.scenario.name(),
        "seed": config.seed,
        "duration_secs": config.duration.as_secs(),
        "kill_interval_secs": config.kill_interval.as_secs(),
        "downtime_secs": config.downtime.as_secs(),
        "second_kill_delay_secs": config.second_kill_delay.as_secs(),
        "measure_secs": config.measure.as_secs(),
        "p99_limit_ms": config.p99_limit.as_millis(),
        "command_env": config.to_string(),
        "plan": config
            .plan()
            .iter()
            .map(|step| json!({
                "at_secs": step.at.as_secs(),
                "action": step.action.name(),
                "node": step.action.node(),
            }))
            .collect::<Vec<_>>(),
        "workload": {
            "nodes": config.nodes, "partitions": config.partitions,
            "durability": config.durability_name(),
            "producers": config.producers, "history_producers": config.partitions,
            "group_members": GROUP_MEMBERS,
            "segment_size_bytes": SEGMENT_SIZE_BYTES,
            "message_expiry_secs": MESSAGE_EXPIRY.as_secs(),
            "producer_batch": config.batch,
            "rate": config.rate,
            "payload_bytes": config.payload_bytes,
            "resend_rate": config.resend_rate,
            "producer_pause_ms": PRODUCER_PAUSE.as_millis(),
            "heartbeat_interval": GROUP_HEARTBEAT_INTERVAL,
            "client_heartbeat_interval": CLIENT_HEARTBEAT_INTERVAL,
            "cleaner_interval": CLEANER_INTERVAL,
        },
        "host": {
            "os": System::name().ok(), "os_version": System::os_version().ok(),
            "kernel": System::kernel_version().ok(), "arch": std::env::consts::ARCH,
            "cpu": system.cpus().first().map(sysinfo::Cpu::brand),
            "logical_cpus": system.cpus().len(),
            "available_parallelism": std::thread::available_parallelism().ok().map(std::num::NonZero::get),
            "total_memory_bytes": system.total_memory(),
            "available_memory_bytes": system.available_memory(),
        },
        "server_binary": server_binary_metadata(),
    })
}

fn server_binary_metadata() -> serde_json::Value {
    let path = cargo_bin_path("iggy-server").expect("locate the prebuilt server");
    let fingerprint = || -> std::io::Result<String> {
        let mut file = File::open(&path)?;
        let mut digest = Context::new(&SHA256);
        let mut buffer = vec![0; DIGEST_BUFFER_SIZE];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        Ok(hex::encode(digest.finish().as_ref()))
    };
    match fingerprint() {
        Ok(sha256) => json!({"path": path, "sha256": sha256}),
        Err(error) => json!({"path": path, "error": error.to_string()}),
    }
}

pub(super) fn report_nodes(harness: &TestHarness, report: &mut Report, event: &str) {
    for (node, server) in harness.all_servers().iter().enumerate() {
        let data_path = server.data_path();
        report
            .record(
                event,
                &json!({
                    "node": node, "pid": server.pid(), "running": server.is_running(),
                    "data_path": data_path,
                    "effective_config_path": data_path.join("runtime/current_config.toml"),
                    "tcp_addr": server.tcp_addr().map(|address| address.to_string()),
                    "http_addr": server.http_addr().map(|address| address.to_string()),
                    "last_stop": server.last_stop().map(|outcome| stop_fields(Some(outcome))),
                }),
            )
            .expect("write node state");
    }
}
