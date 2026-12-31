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

//! Fixed seeds of `workload-fuzz` for the consumer lifecycle and state transfers.
//!
//! Every shell run drives a consumer group through its whole life: the partition
//! refuses a replayed owner token and retires the owner of each deleted group.
//! The fuzzer exits 3 when a run stored no offset as the owner, saw no refusal,
//! committed no retirement or compared none, so only exit 0 passes. A consumer
//! run also polls as consumers and as the group, and exits 3 when no served poll
//! was compared with a committed prefix.

#![expect(
    clippy::panic,
    unused_results,
    reason = "the simulator is test code and stops at the first broken assumption"
)]

use std::path::PathBuf;
use std::process::Command;

/// The flags of the lifecycle `--shell` review runs, with crashes, restarts and
/// swarm faults before the quiesce phase.
const LIFECYCLE_ARGS: &[&str] = &[
    "--plane",
    "lifecycle",
    "--shell",
    "--clients",
    "3",
    "--crash-prob",
    "0.003",
    "--restart-prob",
    "0.02",
    "--ticks",
    "40000",
    "--heal-before-quiesce",
    "--faults",
    "swarm",
    "--crash-primary",
    "--require-faults",
];

/// [`LIFECYCLE_ARGS`] on the consumer plane, which polls and joins and leaves
/// the fixture group but replaces no fixture topic.
const CONSUMER_ARGS: &[&str] = &consumer_args("0.003", "40000");

const fn consumer_args(crash_probability: &'static str, ticks: &'static str) -> [&'static str; 15] {
    [
        "--plane",
        "consumer",
        "--shell",
        "--clients",
        "3",
        "--crash-prob",
        crash_probability,
        "--restart-prob",
        "0.02",
        "--ticks",
        ticks,
        "--heal-before-quiesce",
        "--faults",
        "swarm",
        "--crash-primary",
    ]
}

/// Makes every shard tick visit every partition, also the sleeping ones.
const VISIT_EVERY_PARTITION: &str = "--visit-every-partition";

const TRANSFER_ARGS: &[&str] = &[
    "--ticks",
    "2000",
    "--crash-prob",
    "0.002",
    "--restart-prob",
    "0.05",
    "--partition-loss-prob",
    "1",
    "--messages-required-to-save",
    "1",
    "--evicted-ring-capacity",
    "1",
    "--segment-size",
    "64KiB",
    "--heal-before-quiesce",
    "--require-faults",
    "--min-transfers-installed",
    "1",
];

macro_rules! fuzz_seeds {
    ($args:expr, $($name:ident => $seed:literal,)*) => {
        $(
            #[test]
            fn $name() {
                run_seed($seed, $args);
            }
        )*
    };
}

// Both tick comparisons below already run seed 1 with the default flags
// and check the same coverage floors before comparing the two schedules.
fuzz_seeds! {
    LIFECYCLE_ARGS,
    given_seed_2_when_lifecycle_runs_should_pass_every_floor => 2,
    given_seed_3_when_lifecycle_runs_should_pass_every_floor => 3,
    given_seed_4_when_lifecycle_runs_should_pass_every_floor => 4,
    given_seed_5_when_lifecycle_runs_should_pass_every_floor => 5,
    given_seed_6_when_lifecycle_runs_should_pass_every_floor => 6,
    given_seed_7_when_lifecycle_runs_should_pass_every_floor => 7,
    given_seed_8_when_lifecycle_runs_should_pass_every_floor => 8,
    given_seed_18_when_lifecycle_runs_should_pass_every_floor => 18,
    given_seed_21_when_lifecycle_runs_should_pass_every_floor => 21,
    given_seed_23_when_lifecycle_runs_should_pass_every_floor => 23,
    given_seed_178_when_lifecycle_runs_should_pass_every_floor => 178,
}

fuzz_seeds! {
    // Seed 3 fences every group poll in its first 80,000 ticks.
    &consumer_args("0.003", "90000"),
    given_seed_3_when_consumers_poll_should_pass_every_floor => 3,
}

fuzz_seeds! {
    CONSUMER_ARGS,
    // Polls below the prefix that its partition flushed out of the journal.
    given_seed_17_when_consumers_poll_should_pass_every_floor => 17,
}

fuzz_seeds! {
    // At higher crash rates seed 4 serves one group poll or none.
    &consumer_args("0.002", "40000"),
    given_seed_4_when_consumers_poll_with_fewer_crashes_should_pass_every_floor => 4,
}

fuzz_seeds! {
    // At higher crash rates seed 7 serves no group poll.
    &consumer_args("0.001", "40000"),
    given_seed_7_when_consumers_poll_with_fewer_crashes_should_pass_every_floor => 7,
}

/// A sleeping partition has nothing to do. So a run whose ticks visit every
/// partition prints what the run that skips the sleeping ones prints, the
/// executor schedule included. Both runs see crashes, restarts and swarm
/// faults, so repairs, transfers and view changes are part of the comparison.
#[test]
fn given_a_lifecycle_run_when_ticks_visit_every_partition_should_match_ticks_that_skip_sleepers() {
    assert_eq!(
        run_seed(1, LIFECYCLE_ARGS),
        run_seed(1, &[LIFECYCLE_ARGS, &[VISIT_EVERY_PARTITION]].concat()),
    );
}

#[test]
fn given_a_consumer_run_when_ticks_visit_every_partition_should_match_ticks_that_skip_sleepers() {
    assert_eq!(
        run_seed(1, CONSUMER_ARGS),
        run_seed(1, &[CONSUMER_ARGS, &[VISIT_EVERY_PARTITION]].concat()),
    );
}

#[test]
fn given_a_lost_partition_when_replaying_the_transfer_should_match_the_schedule_and_coverage() {
    let first = run_seed(1, TRANSFER_ARGS);
    assert_eq!(first, run_seed(1, TRANSFER_ARGS));
}

#[test]
fn given_lost_metadata_when_replaying_on_two_shards_should_match_the_schedule_and_coverage() {
    let replay = || {
        let directory = tempfile::tempdir().unwrap();
        let nested = directory.path().join("nested");
        std::fs::create_dir(&nested).unwrap();
        let root = nested.join("../checkpoints");
        let path = root.to_str().unwrap();
        let args = [
            "--plane",
            "metadata",
            "--shards-per-replica",
            "2",
            "--journal-slots",
            "80",
            "--data-dir",
            path,
            "--ticks",
            "2000",
            "--crash-prob",
            "0.002",
            "--restart-prob",
            "0.05",
            "--metadata-loss-prob",
            "1",
            "--heal-before-quiesce",
            "--require-faults",
            "--min-metadata-transfers-installed",
            "1",
        ];
        run_seed(1, &args).replace(path, "<data-dir>")
    };
    assert_eq!(replay(), replay());
}

#[test]
fn given_two_partition_shards_when_a_node_budget_leaves_no_bytes_should_reject_the_run() {
    for budget in [
        "--journal-memory-node-bytes-max",
        "--wal-reload-node-bytes-max",
    ] {
        for (bytes, status) in [("1B", 2), ("2B", 0)] {
            let options = ["--ticks", "20", "--shards-per-replica", "2", budget, bytes];
            run_seed_expecting(1, &options, status);
        }
    }
}

#[test]
fn given_a_repair_chunk_limit_when_parsing_should_require_a_positive_value() {
    run_seed_expecting(1, &["--ticks", "20", "--repair-chunk-max", "0"], 2);
    run_seed(1, &["--ticks", "20", "--repair-chunk-max", "1"]);
}

#[test]
fn given_too_many_replicas_when_parsing_should_reject_the_run() {
    let replicas = (consensus::REPLICAS_MAX + 1).to_string();
    run_seed_expecting(1, &["--replicas", &replicas], 2);
}

#[test]
fn given_limited_transfer_space_when_draining_should_require_room_for_the_largest_send() {
    const TWO_MESSAGE_FRAME: u64 = 648;
    const FOUR_MESSAGE_FRAME: u64 = 784;

    // Seed 1 starts with a two-message frame. With eight clients, it starts
    // four concurrent sends, the largest carrying four messages.
    for (clients, largest) in [("1", TWO_MESSAGE_FRAME), ("8", FOUR_MESSAGE_FRAME)] {
        for (bytes, status) in [(0, 2), (largest - 1, 2), (largest, 0)] {
            let space = format!("{bytes}B");
            let args = [
                "--ticks",
                "1",
                "--clients",
                clients,
                "--transfer-space",
                &space,
            ];
            run_seed_expecting(1, &args, status);
        }
    }
}

#[test]
fn given_a_lost_partition_when_only_individual_sends_fit_should_reject_the_run() {
    // Seed 1 loses a partition after it has committed several sends.
    let args = [TRANSFER_ARGS, &["--transfer-space", "1KiB"]].concat();
    run_seed_expecting(1, &args, 2);
}

#[test]
fn given_no_transfer_space_when_no_send_must_drain_should_allow_the_run() {
    run_seed(
        1,
        &[
            "--ticks",
            "20",
            "--transfer-space",
            "0",
            "--plane",
            "metadata",
        ],
    );
    run_seed(
        1,
        &[
            "--ticks",
            "20",
            "--transfer-space",
            "0",
            "--no-quiesce",
            "--min-commits",
            "0",
        ],
    );
}

// Each seed drew a second crash while an earlier restart still needed history.
fuzz_seeds! {
    TRANSFER_ARGS,
    given_seed_28_when_losing_partition_files_should_preserve_a_quorum => 28,
    given_seed_44_when_losing_partition_files_should_preserve_a_quorum => 44,
    given_seed_113_when_losing_partition_files_should_preserve_a_quorum => 113,
}

#[test]
fn given_a_healthy_partition_when_requiring_a_transfer_should_report_a_vacuous_run() {
    let args = ["--ticks", "200", "--min-transfers-installed", "1"];
    let output = run_seed_expecting(1, &args, 3);
    assert!(
        output.contains("--min-transfers-installed 1: completed 0"),
        "{output}"
    );
}

/// Runs one seed, which must pass, and returns what it printed.
fn run_seed(seed: u64, args: &[&str]) -> String {
    run_seed_expecting(seed, args, 0)
}

fn run_seed_expecting(seed: u64, args: &[&str], expected: i32) -> String {
    // A reused nextest build moves the binary from where it was compiled.
    let fuzzer = std::env::var_os("NEXTEST_BIN_EXE_workload-fuzz").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_workload-fuzz")),
        PathBuf::from,
    );
    let temporary = tempfile::tempdir().unwrap_or_else(|error| {
        panic!("cannot create simulator directory for seed {seed}: {error}")
    });
    let output = Command::new(&fuzzer)
        .env("TMPDIR", temporary.path())
        .arg("--seed")
        .arg(seed.to_string())
        .args(args)
        .output()
        .unwrap_or_else(|error| panic!("cannot start {}: {error}", fuzzer.display()));
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    assert_eq!(
        output.status.code(),
        Some(expected),
        "workload-fuzz --seed {seed} {args:?} exited with {}, expected {expected} (2: invalid configuration, 3: vacuous run, 101: failed check)\n\
         stdout:\n{printed}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(
        temporary
            .path()
            .read_dir()
            .unwrap_or_else(|error| panic!("cannot list {}: {error}", temporary.path().display()))
            .next()
            .is_none(),
        "workload-fuzz --seed {seed} {args:?} left simulator files behind after exit {expected}",
    );
    printed
}
