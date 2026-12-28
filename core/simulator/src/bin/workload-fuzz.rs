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

//! Deterministic workload fuzzer for the Iggy simulator.
//!
//! Drives [`simulator::workload::run_with_faults`] (per-tick invariants plus
//! crash, restart and network fault injection) for a number of ticks, then
//! optionally quiesces and asserts the Phase C consensus checks. Everything is a
//! function of `--seed`, logged at start and on panic so any failure replays
//! with `--seed <value>`.
//!
//! ```text
//! workload-fuzz [--seed N] [--ticks N] [--clients N] [--replicas N]
//!               [--plane partition|metadata|mixed|uniform|lifecycle|consumer]
//!               [--faults none|light|heavy|swarm] [--no-quiesce]
//!               [--crash-prob F] [--restart-prob F] [--crash-primary]
//!               [network overrides: --packet-loss-prob, --replay-prob, --partition-mode,
//!                --partition-prob, --unpartition-prob, --clog-prob, ...]
//! workload-fuzz --geo [--seed N] [--ticks N] [--clients N] [--replicas N]
//!               [--faults none|light|heavy|swarm] [--geo-partitions N]
//! ```
//!
//! `--geo` runs two clusters whose geo topics replicate through their buckets
//! instead, see [`simulator::geo_fuzz`].
//!
//! `--plane` selects the op mix (see [`ActionWeights`]). Partition-plane runs drain
//! and converge most readily; `uniform` is the widest per-tick op coverage.
//!
//! `--faults` picks a whole network fault profile, and the individual network flags
//! override single fields of it, so exploring one axis does not mean spelling out
//! the other ten. The default is `none`, a perfect network, so a run says what it
//! injects rather than inheriting it.
//!
//! `--faults swarm` derives every network parameter from `--seed`, which is what a
//! CI campaign wants: `none`/`light`/`heavy` are three points in parameter space,
//! so a thousand seeds against `heavy` is the same network a thousand times. The
//! drawn values print on the `network:` line and `--seed` replays them exactly.
//!
//! Exit codes: `0` passed, `2` the configuration is unusable, `3` the run proved
//! nothing because a vacuity floor went unmet, and `101` an invariant or an oracle
//! failed. Only `101` is a bug. A campaign that cannot tell `3` from `101` reports
//! its own thin seeds as failures, which is what splitting them apart is for.

#![expect(
    clippy::expect_used,
    reason = "the simulator is test code and stops at the first broken assumption"
)]

use clap::{Parser, ValueEnum};
use iggy_common::IggyByteSize;
use server_common::sharding::IggyNamespace;
use server_common::{MemoryPool, MemoryPoolSettings};
use simulator::Simulator;
use simulator::client::SimClient;
use simulator::geo_fuzz::{self, GeoFaults, GeoFuzzOptions};
use simulator::geo_world::GeoSeeds;
use simulator::packet::{COMMAND_LABELS, PacketSimulatorOptions, PartitionMode, PartitionSymmetry};
use simulator::workload::actions::Action;
use simulator::workload::invariants::Invariants;
use simulator::workload::options::{ActionWeights, WorkloadOptions};
use simulator::workload::{
    FaultInjector, Workload, create_fixture_groups, oracle, restore_fixture_topics,
    run_group_lifecycle, run_with_faults,
};
use strum::IntoEnumIterator;

/// Exit code for a run that proved nothing.
///
/// Apart from the `101` a panic exits with, because a run under a vacuity floor is
/// not a failure: every oracle held and none of them had anything to compare.
const EXIT_VACUOUS: i32 = 3;

/// The chance that an idle client of a geo run starts a send on a step.
const GEO_SEND_PER_TICK: f64 = 0.05;

/// Tick budget for restoring every fixture topic and fixture group before the drain.
const FIXTURE_RESTORE_TICKS: u64 = 50_000;

/// Report that the run proved nothing, then exit with [`EXIT_VACUOUS`].
///
/// On stdout beside the coverage numbers rather than on stderr, because this is an
/// outcome of the run and not a diagnostic of one. No panic, so the reproduce line
/// the panic hook prints stays reserved for failures worth reproducing.
fn vacuous(reason: std::fmt::Arguments<'_>) -> ! {
    println!("vacuous: {reason}");
    std::process::exit(EXIT_VACUOUS)
}

#[derive(Parser)]
#[command(about = "Deterministic workload fuzzer for the Iggy simulator")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is one independent `--flag` of the command line, which clap maps one to \
              one"
)]
struct Args {
    /// Omitted draws a random seed (logged for replay).
    #[arg(long)]
    seed: Option<u64>,
    #[arg(long, default_value_t = 10_000)]
    ticks: u64,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..))]
    clients: u8,
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u8).range(1..))]
    replicas: u8,
    /// Op mix to draw from.
    #[arg(long, value_enum, default_value_t = Plane::Partition)]
    plane: Plane,
    /// Probability a consumer-offset store asks for `Quorum` rather than
    /// `NoAck`. `1.0` keeps every offset op on the replicated path.
    #[arg(long, default_value_t = 0.5, value_parser = parse_unit_interval)]
    ack_quorum_ratio: f32,
    /// Per-tick chance one eligible replica is crashed.
    #[arg(long, default_value_t = 0.0, value_parser = parse_unit_interval)]
    crash_prob: f32,
    /// Per-tick chance one crashed replica is restarted. Without this a crash
    /// is permanent and nothing exercises rejoin or log repair.
    #[arg(long, default_value_t = 0.0, value_parser = parse_unit_interval)]
    restart_prob: f32,
    /// Crash the primary too, putting a view change under live traffic.
    #[arg(long)]
    crash_primary: bool,
    /// Bound every replica's metadata WAL to this many slots, which is what forces a
    /// checkpoint (`should_checkpoint` gates on remaining capacity). Unbounded by
    /// default, and an unbounded journal never checkpoints, so WAL drain,
    /// `snapshot_op` movement, `RangeEvicted` and metadata state transfer are all
    /// unreachable until this is set.
    #[arg(long, value_parser = parse_journal_slots)]
    journal_slots: Option<usize>,
    /// Directory the checkpointing run writes its snapshots into, retained for
    /// diagnosis. Defaults to a fresh per-process directory, whose path is printed.
    /// Refuses an existing one unless `--reuse-data-dir` says so.
    #[arg(long)]
    data_dir: Option<std::path::PathBuf>,
    /// Allow `--data-dir` to name a directory that already exists.
    #[arg(long)]
    reuse_data_dir: bool,
    /// Live replicas the fault injector will not crash below. Defaults to a commit
    /// quorum (`replicas / 2 + 1`). `--replicas 1 --min-survivors 0` is the only way
    /// to exercise a single-replica restart.
    #[arg(long)]
    min_survivors: Option<u8>,
    /// End the run as vacuous if the entity oracle did not hold at quiesce.
    ///
    /// An eviction disarms it (the forgotten request's fate is unknown) and it
    /// re-arms only once the shadow is proven equal to committed state again. Without
    /// this flag a run whose oracle stayed disarmed still exits 0.
    #[arg(long)]
    require_entity_oracle: bool,
    /// Committed workload operations this run must produce, or it ends as vacuous.
    ///
    /// A run that commits nothing proved nothing: every oracle downstream compares an
    /// empty shadow against empty committed state and agrees. `0` opts out.
    #[arg(long, default_value_t = 1)]
    min_commits: u64,
    /// Committed ops, on EITHER plane, that must have been witnessed by more than
    /// one live replica, i.e. that exercised cross-replica agreement. Ignored below
    /// two live replicas, where the property is untestable rather than untested.
    /// `0` opts out. An unmet floor exits [`EXIT_VACUOUS`], like every floor here.
    #[arg(long, default_value_t = 1)]
    min_ops_compared: usize,
    /// As `--min-ops-compared`, but METADATA ops only.
    ///
    /// Separate because a run that draws metadata ops can satisfy the combined
    /// floor with partition ops alone while the metadata oracle compares an empty
    /// chain against an empty chain and agrees. Defaults to `1` on a plane that
    /// draws metadata ops and to `0` on the partition plane, whose only metadata
    /// ops are its fixtures; a campaign that wants no metadata coverage opts out
    /// with `0`.
    #[arg(long)]
    min_metadata_ops_compared: Option<usize>,
    /// Committed messages whose applied data must have been compared on two live
    /// replicas, in a run that committed a send.
    ///
    /// The partition op floors cannot stand in for it: a prepare identity leaves out
    /// the batch bytes that its primary stamps, so a run can compare every identity
    /// and no message.
    /// Ignored below two live replicas. `0` opts out.
    #[arg(long, default_value_t = 1)]
    min_data_records_compared: usize,
    /// Consumer group owners that the owner oracle must compare in a shell run that
    /// joins fixture groups. The restore before the drain commits a join on every
    /// fixture group, so a run below the floor tested no ownership. `0` opts out.
    #[arg(long, default_value_t = 1)]
    min_owners_compared: usize,
    /// Served polls whose messages a live committed prefix covered on arrival, in a
    /// run that polls. `0` opts out.
    #[arg(long, default_value_t = 1)]
    min_polls_compared: u64,
    /// End the run as vacuous if crash or restart injection was requested but never
    /// happened.
    /// Off by default, since a short run at low probability may legitimately draw
    /// none; on for a campaign where such a seed is silently wasted.
    #[arg(long)]
    require_faults: bool,
    /// Route every client request through the server's real dispatch handlers
    /// instead of the raw `on_message` fast path. Clients then log in against the
    /// seeded root user and carry a bound session, so the run also covers
    /// authorization and session lifecycle, which exist only on this path.
    #[arg(long)]
    shell: bool,
    #[arg(long)]
    no_quiesce: bool,
    /// Before the drain, restart every crashed replica and stop the network drawing
    /// new faults, then require convergence of the healed cluster.
    ///
    /// Off by default, and that default is load-bearing: a drain failing with a
    /// replica still down is how a wedge shows up, and healing first resolves it
    /// instead of reporting it. `TigerBeetle`'s VOPR heals only AFTER its request
    /// target goes unmet. A run at `--min-survivors 0` wants the flag: ending with
    /// everyone down cannot drain by arithmetic, not by wedge.
    #[arg(long)]
    heal_before_quiesce: bool,

    /// Network fault profile. Individual network flags below override single
    /// fields of the profile.
    #[arg(long, value_enum, default_value_t = Faults::None)]
    faults: Faults,
    /// Chance a packet is dropped at delivery time.
    #[arg(long, value_parser = parse_unit_interval_f64)]
    packet_loss_prob: Option<f64>,
    /// Chance a packet is duplicated at delivery time.
    #[arg(long, value_parser = parse_unit_interval_f64)]
    replay_prob: Option<f64>,
    /// Minimum one-way delay, in ticks.
    #[arg(long)]
    one_way_delay_min: Option<u64>,
    /// Mean one-way delay, in ticks (exponentially distributed).
    #[arg(long)]
    one_way_delay_mean: Option<u64>,
    /// Maximum packets queued on a single link; beyond it the link drops.
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..))]
    link_capacity: Option<u8>,
    /// How an automatic partition picks its sides.
    #[arg(long, value_enum)]
    partition_mode: Option<PartitionModeArg>,
    /// Whether a partition blocks both directions or just one.
    #[arg(long, value_enum)]
    partition_symmetry: Option<PartitionSymmetryArg>,
    /// Per-tick chance a partition forms while connectivity is whole.
    #[arg(long, value_parser = parse_unit_interval_f64)]
    partition_prob: Option<f64>,
    /// Per-tick chance a standing partition heals.
    #[arg(long, value_parser = parse_unit_interval_f64)]
    unpartition_prob: Option<f64>,
    /// Minimum ticks a partition lasts once formed.
    #[arg(long)]
    partition_stability: Option<u32>,
    /// Minimum ticks of whole connectivity before another partition may form.
    #[arg(long)]
    unpartition_stability: Option<u32>,
    /// Per-tick chance any one path clogs (stops delivering, keeps queueing).
    #[arg(long, value_parser = parse_unit_interval_f64)]
    clog_prob: Option<f64>,
    /// Mean clog duration, in ticks (exponentially distributed).
    #[arg(long)]
    clog_duration_mean: Option<u64>,
    /// Make every shard tick visit every partition, also the sleeping ones.
    /// The run must print what the run without the flag prints: a sleeping
    /// partition has nothing to do.
    #[arg(long)]
    visit_every_partition: bool,
    /// Run two clusters whose geo topics replicate through their buckets, in
    /// place of the one-cluster workload. `--faults swarm` also draws the
    /// faults of the buckets and the DCs and the skew of the clocks. Takes
    /// `--seed`, `--ticks`, `--replicas`, `--clients` and `--faults`.
    #[arg(long)]
    geo: bool,
    /// Partitions of each cluster's geo topic, with `--geo`.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=8))]
    geo_partitions: u32,
}

/// Named network fault profile: one flag for "how hostile is the network", rather
/// than eleven.
///
/// Progress falls off steeply with severity, every lost frame costing a resend
/// timeout: on one namespace with one client, a 3-replica cluster drains roughly 440
/// replies in 5000 ticks on a perfect network, 240 under `light` and 40 under
/// `heavy`. All still drain and converge, so budget ticks accordingly rather than
/// reading a low reply count as a stall.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Faults {
    /// Perfect network. Delays only, no loss and no partitions.
    None,
    /// Occasional loss, duplication and short one-sided partitions. Meant to
    /// stay inside the range where a healthy cluster still drains.
    Light,
    /// Frequent loss, long partitions and clogged paths. Progress stalls for
    /// stretches, so budget ticks generously; the stalls are transient and a healthy
    /// cluster still drains and converges, which is why the quiesce assert treats a
    /// failure to drain as real rather than as expected weather.
    Heavy,
    /// Every parameter drawn from the seed. What a CI campaign should run: the three
    /// fixed profiles above are three points in an eleven-dimensional space, so
    /// throwing seeds at one of them varies the traffic and never the network.
    /// Severity ranges over roughly `none` through half again `heavy`, so some seeds
    /// draw a calm network and some worse than `heavy`; both are the point. See
    /// [`PacketSimulatorOptions::swarm`].
    Swarm,
}

/// Clap mirror of [`PartitionMode`], so the library type stays free of a clap
/// derive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PartitionModeArg {
    None,
    UniformSize,
    UniformPartition,
    IsolateSingle,
}

impl From<PartitionModeArg> for PartitionMode {
    fn from(value: PartitionModeArg) -> Self {
        match value {
            PartitionModeArg::None => Self::None,
            PartitionModeArg::UniformSize => Self::UniformSize,
            PartitionModeArg::UniformPartition => Self::UniformPartition,
            PartitionModeArg::IsolateSingle => Self::IsolateSingle,
        }
    }
}

/// Clap mirror of [`PartitionSymmetry`]; see [`PartitionModeArg`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PartitionSymmetryArg {
    Symmetric,
    Asymmetric,
}

impl From<PartitionSymmetryArg> for PartitionSymmetry {
    fn from(value: PartitionSymmetryArg) -> Self {
        match value {
            PartitionSymmetryArg::Symmetric => Self::Symmetric,
            PartitionSymmetryArg::Asymmetric => Self::Asymmetric,
        }
    }
}

impl Faults {
    /// Base network options for this profile. `node_count`, `client_count` and
    /// `seed` are filled by the caller. Takes the seed because [`Faults::Swarm`]
    /// derives its whole shape from it; the fixed profiles ignore it, which is what
    /// makes them reproducible without one.
    fn options(self, seed: u64) -> PacketSimulatorOptions {
        match self {
            // `PacketSimulatorOptions::default` is already a perfect network:
            // delay only, every probability zero.
            Self::None => PacketSimulatorOptions::default(),
            Self::Swarm => PacketSimulatorOptions::swarm(seed),
            Self::Light => PacketSimulatorOptions {
                packet_loss_probability: 0.02,
                replay_probability: 0.01,
                partition_probability: 0.005,
                unpartition_probability: 0.05,
                partition_stability: 20,
                unpartition_stability: 40,
                partition_mode: PartitionMode::IsolateSingle,
                partition_symmetry: PartitionSymmetry::Asymmetric,
                path_clog_probability: 0.002,
                path_clog_duration_mean: 10,
                ..PacketSimulatorOptions::default()
            },
            Self::Heavy => PacketSimulatorOptions {
                packet_loss_probability: 0.10,
                replay_probability: 0.03,
                one_way_delay_mean: 8,
                partition_probability: 0.02,
                unpartition_probability: 0.02,
                partition_stability: 50,
                unpartition_stability: 50,
                partition_mode: PartitionMode::UniformSize,
                partition_symmetry: PartitionSymmetry::Asymmetric,
                path_clog_probability: 0.01,
                path_clog_duration_mean: 25,
                ..PacketSimulatorOptions::default()
            },
        }
    }
}

/// Which plane the sampled ops target. Maps onto an [`ActionWeights`] preset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Plane {
    /// Writes and consumer offsets only.
    Partition,
    /// Replicated metadata mutations only.
    Metadata,
    /// Stream creates over a write-heavy base.
    Mixed,
    /// Every action equally likely.
    Uniform,
    /// Writes and consumer offsets while fixture topics are deleted and recreated,
    /// and, with `--shell`, while clients join and leave their fixture groups.
    Lifecycle,
    /// Writes and offset polls, as consumers and as the fixture group, while
    /// clients join and leave that group. Requires `--shell`.
    Consumer,
    /// Cluster membership and movement with partition traffic.
    Scaling,
}

impl Plane {
    fn weights(self) -> ActionWeights {
        match self {
            Self::Partition => ActionWeights::partition_only(),
            Self::Metadata => ActionWeights::metadata_only(),
            Self::Mixed => ActionWeights::default(),
            Self::Uniform => ActionWeights::uniform(),
            Self::Lifecycle => ActionWeights::lifecycle(),
            Self::Consumer => ActionWeights::consumer(),
            Self::Scaling => ActionWeights::scaling(),
        }
    }

    /// The `--min-metadata-ops-compared` floor when the flag is omitted.
    const fn default_min_metadata_ops_compared(self) -> usize {
        match self {
            Self::Partition => 0,
            Self::Metadata
            | Self::Mixed
            | Self::Uniform
            | Self::Lifecycle
            | Self::Consumer
            | Self::Scaling => 1,
        }
    }
}

/// Clap value parser: a journal slot count a checkpoint can actually be driven by.
///
/// At or below the coordinator's margin the journal sits at the threshold from the
/// first op, so the run checkpoints on every commit and measures that, not the
/// workload.
fn parse_journal_slots(raw: &str) -> Result<usize, String> {
    let value: usize = raw
        .parse()
        .map_err(|_| format!("`{raw}` is not a whole number"))?;
    let margin = metadata::impls::metadata::SnapshotCoordinator::<()>::CHECKPOINT_MARGIN;
    if value > margin {
        Ok(value)
    } else {
        Err(format!(
            "must exceed the checkpoint margin ({margin}), or every commit checkpoints; \
             got {value}"
        ))
    }
}

/// Clap value parser: accept a probability in `[0.0, 1.0]`.
fn parse_unit_interval(raw: &str) -> Result<f32, String> {
    let value: f32 = raw
        .parse()
        .map_err(|_| format!("`{raw}` is not a number"))?;
    if (0.0..=1.0).contains(&value) {
        Ok(value)
    } else {
        Err(format!("must be within [0.0, 1.0], got {value}"))
    }
}

/// [`parse_unit_interval`] for the network knobs, which are `f64`.
fn parse_unit_interval_f64(raw: &str) -> Result<f64, String> {
    let value: f64 = raw
        .parse()
        .map_err(|_| format!("`{raw}` is not a number"))?;
    if (0.0..=1.0).contains(&value) {
        Ok(value)
    } else {
        Err(format!("must be within [0.0, 1.0], got {value}"))
    }
}

/// What this run is, on two lines: the cluster and workload shape, then every
/// network parameter.
///
/// Every network field, not the interesting subset. Under [`Faults::Swarm`] these
/// ARE the run's identity, and a report naming half of them cannot be read against
/// a failure without re-deriving the rest by hand.
fn print_run_banner(args: &Args, seed: u64, network: &PacketSimulatorOptions) {
    println!(
        "workload-fuzz: seed={seed} ticks={} clients={} replicas={} plane={:?} \
         faults={:?} shell={} crash_prob={} quiesce={}",
        args.ticks,
        args.clients,
        args.replicas,
        args.plane,
        args.faults,
        args.shell,
        args.crash_prob,
        !args.no_quiesce,
    );
    println!(
        "network: loss={} replay={} delay={}..{} partition={:?}/{:?} \
         p_partition={} p_unpartition={} stability={}/{} clog={} clog_ticks={} \
         link_capacity={}",
        network.packet_loss_probability,
        network.replay_probability,
        network.one_way_delay_min,
        network.one_way_delay_mean,
        network.partition_mode,
        network.partition_symmetry,
        network.partition_probability,
        network.unpartition_probability,
        network.partition_stability,
        network.unpartition_stability,
        network.path_clog_probability,
        network.path_clog_duration_mean,
        network.link_capacity,
    );
}

/// The chosen fault profile with any individually-set network flag applied over
/// it, plus the cluster shape and seed.
fn network_options(args: &Args, replicas: u8, clients: u8, seed: u64) -> PacketSimulatorOptions {
    let mut options = args.faults.options(seed);
    options.node_count = replicas;
    options.client_count = clients;
    options.seed = seed;

    if let Some(value) = args.packet_loss_prob {
        options.packet_loss_probability = value;
    }
    if let Some(value) = args.replay_prob {
        options.replay_probability = value;
    }
    if let Some(value) = args.one_way_delay_min {
        options.one_way_delay_min = value;
    }
    if let Some(value) = args.one_way_delay_mean {
        options.one_way_delay_mean = value;
    }
    if let Some(value) = args.link_capacity {
        options.link_capacity = value;
    }
    if let Some(value) = args.partition_mode {
        options.partition_mode = value.into();
    }
    if let Some(value) = args.partition_symmetry {
        options.partition_symmetry = value.into();
    }
    if let Some(value) = args.partition_prob {
        options.partition_probability = value;
    }
    if let Some(value) = args.unpartition_prob {
        options.unpartition_probability = value;
    }
    if let Some(value) = args.partition_stability {
        options.partition_stability = value;
    }
    if let Some(value) = args.unpartition_stability {
        options.unpartition_stability = value;
    }
    if let Some(value) = args.clog_prob {
        options.path_clog_probability = value;
    }
    if let Some(value) = args.clog_duration_mean {
        options.path_clog_duration_mean = value;
    }

    // Every other override above is one self-sufficient field. The partition knobs
    // are not: the probability roll calls `auto_partition_network`, whose
    // `PartitionMode::None` arm clears every side, so `--partition-prob 0.3` against
    // the default `none` profile prints `p_partition=0.3 partition=None`, reports OK,
    // and partitions zero times. Imply a mode when the caller asked for partitions
    // without naming one; an explicit `--partition-mode` still wins.
    let asked_for_partitions = args.partition_prob.is_some_and(|value| value > 0.0)
        || args.unpartition_prob.is_some()
        || args.partition_stability.is_some()
        || args.unpartition_stability.is_some();
    if asked_for_partitions
        && args.partition_mode.is_none()
        && options.partition_mode == PartitionMode::None
    {
        options.partition_mode = PartitionMode::UniformSize;
    }
    options
}

/// Report a network configuration that cannot do what it says, before the simulator
/// asserts on it several frames deeper.
///
/// The delay pair is the one relationship no single parser can check: the two values
/// may arrive from different sources, a profile supplying one and a flag the other.
fn validate_network_options(options: &PacketSimulatorOptions) -> Result<(), String> {
    if options.one_way_delay_mean < options.one_way_delay_min {
        return Err(format!(
            "one-way delay mean ({}) is below the minimum ({}); the exponential draw is \
             floored at the minimum, so the mean would never take effect",
            options.one_way_delay_mean, options.one_way_delay_min,
        ));
    }
    Ok(())
}

/// Exit 2 when the network options contradict each other or the plane needs the
/// shell and the run does not use it.
fn exit_on_unusable_configuration(args: &Args, network: &PacketSimulatorOptions) {
    if let Err(error) = validate_network_options(network) {
        eprintln!("workload-fuzz: invalid network configuration: {error}");
        std::process::exit(2);
    }
    if args.plane == Plane::Consumer && !args.shell {
        eprintln!("workload-fuzz: --plane consumer polls, and a poll needs --shell");
        std::process::exit(2);
    }
}

/// The liveness phase: drain every outstanding request, settle on one view, and
/// compare the replicas against each other and against the oracle.
///
/// Split out of `main` only for length. Every assert here is a hard failure by
/// design, and the individual comments say why each one is not a warning. The
/// vacuity floors are the exception: they end the run at [`EXIT_VACUOUS`], since a
/// run that compared nothing has disproved nothing either.
fn run_quiesce_phase(
    args: &Args,
    sim: &mut Simulator,
    workload: &mut Workload,
    clients: &[SimClient],
    seed: u64,
    replicas: u8,
    invariants: &mut Invariants,
) {
    // Liveness phase, opt-in: a drain against a handicapped cluster has no
    // verdict, but healing unconditionally resolves the wedges worth reporting.
    // See the flag's own doc.
    if args.heal_before_quiesce {
        let revived: Vec<u8> = (0..replicas).filter(|idx| sim.is_crashed(*idx)).collect();
        for replica_idx in &revived {
            sim.replica_restart(*replica_idx);
        }
        sim.network.heal();
        println!(
            "liveness phase: network healed, {} replica(s) restarted {revived:?}",
            revived.len(),
        );
    }

    // The oracle requires a host for every fixture namespace still in metadata, so
    // a topic left deleted would make it skip one.
    assert!(
        restore_fixture_topics(sim, workload, clients, FIXTURE_RESTORE_TICKS, invariants),
        "fixture topics or their groups were not restored before the drain\n{}",
        oracle::quiesce_failure_report(sim, workload),
    );
    // A failed drain is a hard failure, not a warning. It was a warning while a
    // lost request could not be retried, making stalls expected and
    // unactionable; with the client resending, a request unanswered inside the
    // budget is either a wedge or a liveness bug.
    assert!(
        oracle::drive_to_quiesce(sim, workload, clients, 50_000, invariants),
        "{}",
        oracle::quiesce_failure_report(sim, workload),
    );
    // After the drain, so no client has a request in flight.
    let lifecycle = run_group_lifecycle(sim, workload, clients, invariants);
    // Then wait for one agreed view before asserting. `assert_converged` resolves
    // the leader as whichever live replica claims to be primary, so asserting
    // mid-view-change finds none or finds a deposed one, both false failures.
    assert!(
        oracle::settle_to_stable_view(sim, workload, 50_000, invariants),
        "metadata views never converged after the drain\n{}",
        oracle::quiesce_failure_report(sim, workload),
    );
    let convergence = oracle::assert_converged(sim, workload);
    // Named, not implied. `assert_converged` skips the entity oracle when an
    // eviction disarmed it and the shadow has not been proven consistent since,
    // so "converged" alone would report a run that asserted nothing about entity
    // state exactly like one that asserted everything.
    let entity_oracle = if !workload.serial_run() {
        "skipped (concurrent run)"
    } else if workload.strict_outcome_oracle() {
        "held"
    } else {
        "DISARMED by an eviction and never re-armed"
    };
    println!(
        "quiesced and converged (leader-relative; entity oracle: {entity_oracle}; \
         evictions={}; ops_compared={} partition_ops_compared={} data_namespaces_compared={} \
         data_records_compared={} deleted_partition_ops_compared={} replicas_compared={} \
         change_records_compared={} projection_items_compared={} namespaces_checked={} \
         owners_compared={} offsets_compared_with_shadow={} stale_owner_stores={} owner_fence_refusals={})",
        workload.evictions(),
        convergence.ops_compared,
        convergence.partition_ops_compared,
        convergence.data_namespaces_compared,
        convergence.data_records_compared,
        workload.deleted_partition_ops_compared(),
        convergence.replicas_compared,
        convergence.change_records_compared,
        convergence.projection_items_compared,
        convergence.namespaces_checked,
        convergence.owners_compared,
        convergence.offsets_compared_with_shadow,
        workload.stale_owner_stores(),
        workload.owner_fence_refusals(),
    );
    if args.require_entity_oracle && !workload.strict_outcome_oracle() {
        vacuous(format_args!(
            "--require-entity-oracle: the entity oracle was {entity_oracle}, so this run \
             proved nothing about entity state (seed={seed:#x})"
        ));
    }
    let live = usize::from(replicas) - sim.crashed.len();
    require_ops_compared(args, &convergence, live, seed);
    require_data_records(args, workload, &convergence, live);
    if sim.is_shell()
        && workload.options.weights.draws_fixture_groups()
        && convergence.owners_compared < args.min_owners_compared
    {
        vacuous(format_args!(
            "--min-owners-compared {}: the run joined fixture groups, but the owner oracle \
             compared only {} settled owner(s) (seed={seed:#x})",
            args.min_owners_compared, convergence.owners_compared,
        ));
    }
    require_group_lifecycle(workload, invariants, &convergence, lifecycle);
    if sim.is_shell()
        && matches!(args.plane, Plane::Lifecycle | Plane::Consumer)
        && workload.owner_fence_refusals() == 0
    {
        vacuous(format_args!(
            "consumer/lifecycle --shell requires an owner-fence refusal, but observed none \
             (stale_owner_stores={}, seed={seed:#x})",
            workload.stale_owner_stores(),
        ));
    }
    // Again after the drain: the drain both answers outstanding requests and
    // issues its own resends, so the pre-drain numbers are not the final ones.
    print_coverage(workload);
}

/// End the run as vacuous when fewer ops than the floors ask for were witnessed by
/// more than one live replica, in both planes together or in the metadata plane.
fn require_ops_compared(
    args: &Args,
    convergence: &oracle::ConvergenceReport,
    live: usize,
    seed: u64,
) {
    // Either plane satisfies it: a partition-plane run commits almost no metadata,
    // so the metadata count alone called every such run vacuous.
    let compared = convergence.ops_compared + convergence.partition_ops_compared;
    if args.min_ops_compared > 0 && live >= 2 && compared < args.min_ops_compared {
        vacuous(format_args!(
            "--min-ops-compared {}: {live} replicas live but only {compared} op(s) witnessed \
             by more than one ({} metadata, {} partition), so cross-replica agreement went \
             untested (seed={seed:#x})",
            args.min_ops_compared, convergence.ops_compared, convergence.partition_ops_compared,
        ));
    }
    // The metadata half on its own: summing the planes above lets a run clear that
    // floor with partition ops while the metadata oracle compares nothing.
    let min_metadata_ops_compared = args
        .min_metadata_ops_compared
        .unwrap_or_else(|| args.plane.default_min_metadata_ops_compared());
    if min_metadata_ops_compared > 0
        && live >= 2
        && convergence.ops_compared < min_metadata_ops_compared
    {
        vacuous(format_args!(
            "--min-metadata-ops-compared {min_metadata_ops_compared}: {live} replicas live but \
             only {} committed metadata op(s) witnessed by more than one, so the metadata \
             oracle compared an empty chain (seed={seed:#x})",
            convergence.ops_compared,
        ));
    }
}

/// Exit 3 when a run that committed a send, with two replicas live, compared the
/// applied data of fewer messages than `--min-data-records-compared`.
fn require_data_records(
    args: &Args,
    workload: &Workload,
    convergence: &oracle::ConvergenceReport,
    live: usize,
) {
    let sends = workload.auditor.stats().commits(Action::SendMessages);
    if args.min_data_records_compared == 0
        || live < 2
        || sends == 0
        || convergence.data_records_compared >= args.min_data_records_compared
    {
        return;
    }
    vacuous(format_args!(
        "--min-data-records-compared {}: {live} replicas live and {sends} send(s) committed, \
         but only {} message(s) had their applied data compared on two replicas (seed={:#x})",
        args.min_data_records_compared, convergence.data_records_compared, workload.options.seed,
    ));
}

/// Print the poll readback counts, and exit 3 when a run that polls compared
/// fewer served polls than `--min-polls-compared`.
fn require_polls(args: &Args, workload: &Workload) {
    if workload.options.weights.weight(Action::PollMessages) == 0 {
        return;
    }
    let polls = workload.readback.stats();
    println!(
        "poll readback: polls_served={} messages_served={} polls_compared={} \
         polls_deferred={} messages_compared_at_quiesce={} group_polls_served={} \
         group_polls_fenced={} owner_changes={} messages_unverifiable_at_quiesce={}",
        polls.polls_served,
        polls.messages_served,
        polls.polls_compared,
        polls.polls_deferred,
        polls.messages_compared_at_quiesce,
        polls.group_polls_served,
        polls.group_polls_fenced,
        polls.owner_changes,
        polls.messages_unverifiable_at_quiesce,
    );
    if args.shell && args.plane == Plane::Consumer && polls.group_polls_served == 0 {
        vacuous(format_args!(
            "consumer --shell requires a served group poll (seed={:#x})",
            workload.options.seed
        ));
    }
    if polls.polls_compared < args.min_polls_compared {
        vacuous(format_args!(
            "--min-polls-compared {}: the run polls, but only {} served poll(s) were \
             compared with a committed prefix (seed={:#x})",
            args.min_polls_compared, polls.polls_compared, workload.options.seed,
        ));
    }
}

/// When the scripted group lifecycle ran, exit 3 unless it completed, its owner
/// stored a group offset, and a retirement committed that the quiesce oracle
/// compared. Revocation and owner-fence counts are separate coverage: only a
/// compared retirement proves the retirement path.
fn require_group_lifecycle(
    workload: &Workload,
    invariants: &Invariants,
    convergence: &oracle::ConvergenceReport,
    lifecycle: Option<bool>,
) {
    let Some(completed) = lifecycle else {
        return;
    };
    let seed = workload.options.seed;
    let retirements = invariants.state_checker().owner_retirements_committed();
    println!(
        "group lifecycle: completed={completed} valid_owner_stores={} \
         owner_retirements_committed={retirements} retirements_compared={}",
        workload.valid_owner_stores(),
        convergence.retirements_compared,
    );
    if !completed {
        vacuous(format_args!(
            "fixture groups require the scripted group lifecycle to complete, but a step did \
             not (seed={seed:#x})"
        ));
    }
    if workload.valid_owner_stores() == 0 {
        vacuous(format_args!(
            "fixture groups require a group offset stored by its owner, but none committed \
             (seed={seed:#x})"
        ));
    }
    if retirements == 0 || convergence.retirements_compared == 0 {
        vacuous(format_args!(
            "fixture groups require a retired group owner, but {retirements} retirement(s) \
             committed and {} retired group(s) were compared (seed={seed:#x})",
            convergence.retirements_compared,
        ));
    }
}

fn main() {
    let args = Args::parse();

    // Server-side diagnostics (`emit_partition_diag` and friends) are the only
    // record of a request the server dropped after logging, which is the shape that
    // wedges a client's in-flight slot. Without a subscriber they go nowhere and the
    // run looks like an unexplained stall, so install one and let `RUST_LOG` select.
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    // A provided seed reproduces a prior run exactly; otherwise draw one and
    // log it. Both the network and workload PRNGs derive from it.
    let seed = args.seed.unwrap_or_else(rand::random);
    let ticks = args.ticks;
    let clients = args.clients;
    let replicas = args.replicas;
    let plane = args.plane;
    let crash_prob = args.crash_prob;
    let quiesce = !args.no_quiesce;

    install_panic_hook(seed);

    if args.geo {
        run_geo(&args, seed);
        return;
    }

    let network_opts = network_options(&args, replicas, clients, seed);
    exit_on_unusable_configuration(&args, &network_opts);
    print_run_banner(&args, seed, &network_opts);

    // poll_messages / reply paths panic without an initialized pool; disabled
    // pooling falls through to the system allocator.
    MemoryPool::init_pool(&MemoryPoolSettings {
        enabled: false,
        size: IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let (mut sim, sim_clients, ns) = build_cluster(&args, seed, replicas, clients, network_opts);
    if args.visit_every_partition {
        sim.visit_every_partition();
    }

    let mut options = WorkloadOptions::new(seed, replicas, vec![ns]);
    options.client_count = clients;
    options.crash_per_tick_ratio = crash_prob;
    options.restart_per_tick_ratio = args.restart_prob;
    options.spare_primary = !args.crash_primary;
    if let Some(min_survivors) = args.min_survivors {
        options.min_survivors = min_survivors;
    }
    options.ack_quorum_ratio = args.ack_quorum_ratio;
    options.weights = plane.weights();
    let mut workload = Workload::new(options);
    create_fixture_groups(&mut sim, &mut workload, &sim_clients[0]);

    let mut injector = FaultInjector::new(seed, replicas);
    // One checker for the whole run: the drain in `run_quiesce_phase` continues with
    // it, so a mark set during the active phase still holds the drain to account.
    let mut invariants = Invariants::new();
    let replies = run_with_faults(
        &mut sim,
        &mut workload,
        &sim_clients,
        ticks,
        u64::MAX,
        &mut injector,
        &mut invariants,
    );
    println!(
        "ran {ticks} ticks; {replies} replies; crashes={} restarts={} still down: {}",
        injector.crashes(),
        injector.restarts(),
        sim.crashed.len(),
    );

    // Printed before the quiesce assert, so a failed drain still reports what
    // the run managed to do. Reading it after the assert meant the failure that
    // most needs the numbers is the one that never shows them.
    print_coverage(&workload);

    if quiesce {
        run_quiesce_phase(
            &args,
            &mut sim,
            &mut workload,
            &sim_clients,
            seed,
            replicas,
            &mut invariants,
        );
    }
    require_polls(&args, &workload);

    // After the quiesce block, so the drain's own commits count. Rejections are added
    // to the per-action counter, which tracks committed SUCCESSES: a business
    // rejection is still an op the cluster ordered and applied as a no-op, so a run
    // full of them exercised the plane.
    let stats = workload.auditor.stats();
    let commits: u64 = stats.commits_per_action.iter().sum::<u64>() + stats.committed_rejections;
    if commits < args.min_commits {
        vacuous(format_args!(
            "--min-commits {}: the run committed {commits} operation(s) on the {plane:?} \
             plane, so every oracle above compared empty against empty (seed={seed:#x})",
            args.min_commits,
        ));
    }
    if args.require_faults {
        if crash_prob > 0.0 && injector.crashes() == 0 {
            vacuous(format_args!(
                "--require-faults: --crash-prob {crash_prob} crashed nothing \
                 (seed={seed:#x})"
            ));
        }
        if args.restart_prob > 0.0 && injector.restarts() == 0 {
            vacuous(format_args!(
                "--require-faults: --restart-prob {} restarted nothing (seed={seed:#x})",
                args.restart_prob,
            ));
        }
    }

    print_command_coverage(&sim);
    println!("executor schedule: {:#018x}", sim.schedule_hash());
    println!("workload-fuzz: OK (seed={seed})");
}

/// Surface the seed on any panic (invariant or oracle violation) so the run
/// is replayable. The process still exits non-zero via the default hook.
fn install_panic_hook(seed: u64) {
    std::panic::set_hook(Box::new(move |info| {
        eprintln!("workload-fuzz FAILED, reproduce with --seed {seed}\n{info}");
        // The hook REPLACES the default one, so without this `RUST_BACKTRACE=1`
        // silently does nothing and an assertion deep in consensus reports only its
        // message. Gated on the env var: always printing would bury a campaign.
        if std::env::var_os("RUST_BACKTRACE").is_some_and(|value| value != "0") {
            eprintln!("{}", std::backtrace::Backtrace::force_capture());
        }
    }));
}

/// Run two geo clusters for `--ticks` steps under the faults `--faults`
/// names, then check every geo invariant, see [`simulator::geo_fuzz`].
fn run_geo(args: &Args, seed: u64) {
    let seeds = GeoSeeds::derive(seed);
    let networks = seeds
        .clusters
        .map(|cluster_seed| args.faults.options(cluster_seed));
    let faults = if args.faults == Faults::Swarm {
        GeoFaults::swarm(seed)
    } else {
        GeoFaults::default()
    };
    println!(
        "workload-fuzz --geo: seed={seed} ticks={} clients={} replicas={} partitions={} \
         faults={:?}",
        args.ticks, args.clients, args.replicas, args.geo_partitions, args.faults
    );
    for (cluster, network) in networks.iter().enumerate() {
        println!("network {cluster}: {network:?}");
    }
    println!("geo faults: {faults:?}");
    let report = geo_fuzz::run(&GeoFuzzOptions {
        seed,
        ticks: args.ticks,
        replicas: args.replicas,
        clients: args.clients,
        partitions: args.geo_partitions,
        networks,
        faults,
        send_per_tick: GEO_SEND_PER_TICK,
    });
    println!("geo report: {report:?}");
    if report.is_vacuous() {
        vacuous(format_args!(
            "--geo: no send was acknowledged, so every check compared nothing (seed={seed:#x})"
        ));
    }
    println!("workload-fuzz: OK (seed={seed})");
}

/// Stand up the cluster, seed its namespace, and get every client a session.
///
/// The shell path differs in two ways that have to agree: a partition request's
/// namespace resolves against committed metadata, so the stream and topic behind it
/// must exist and not just the partition group; and dispatch admits a request only
/// from a bound session, which only a login mints.
fn build_cluster(
    args: &Args,
    args_seed: u64,
    replicas: u8,
    clients: u8,
    network_opts: PacketSimulatorOptions,
) -> (Simulator, Vec<SimClient>, IggyNamespace) {
    let client_ids: Vec<u128> = (1..=u128::from(clients)).collect();
    // A bounded journal is what makes a checkpoint happen, and a checkpoint needs a
    // data directory for the coordinator to write into. Neither exists on the plain
    // constructors, which is why an unbounded run never reaches WAL drain,
    // `RangeEvicted` or metadata state transfer. The directory is leaked
    // deliberately: it holds the snapshots a failing run is diagnosed from.
    let mut sim = match args.journal_slots {
        Some(slots) => {
            let root = checkpoint_data_dir(args, args_seed);
            println!(
                "checkpointing enabled: journal_slots={slots} data_dir={}",
                root.display()
            );
            let sim = Simulator::with_checkpoints(
                usize::from(replicas),
                client_ids.iter().copied(),
                network_opts,
                args.shell,
                &root,
            );
            sim.set_metadata_journal_slots(slots);
            sim
        }
        None if args.shell => Simulator::with_shards_shell(
            usize::from(replicas),
            1,
            client_ids.iter().copied(),
            network_opts,
        ),
        None => Simulator::new(
            usize::from(replicas),
            client_ids.iter().copied(),
            network_opts,
        ),
    };
    let sim_clients: Vec<SimClient> = client_ids.iter().map(|&id| SimClient::new(id)).collect();

    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    if args.plane == Plane::Scaling {
        sim.bind_static_disks();
    }
    if args.shell || args.plane == Plane::Scaling {
        sim.seed_stream_topic_partition(ns);
    }
    for client in &sim_clients {
        if args.shell {
            sim.shell_login(client);
        } else {
            sim.register_client_with_primary(client);
        }
    }
    (sim, sim_clients, ns)
}

/// Where a checkpointing run keeps its snapshots.
///
/// Per-process, not per-seed: a restart now recovers from `snapshot.bin`, so a
/// directory an earlier run left is INPUT to this one and seeded naming would let a
/// run silently boot off its predecessor's state while reporting only the seed.
fn checkpoint_data_dir(args: &Args, seed: u64) -> std::path::PathBuf {
    let root = args.data_dir.as_ref().map_or_else(
        || {
            std::env::temp_dir().join(format!(
                "iggy-workload-fuzz-{seed:#x}-{}",
                std::process::id()
            ))
        },
        |explicit| {
            assert!(
                args.reuse_data_dir || !explicit.exists(),
                "--data-dir {} already exists; the run would boot off what it holds. \
                 Remove it, name another, or pass --reuse-data-dir.",
                explicit.display(),
            );
            explicit.clone()
        },
    );
    std::fs::create_dir_all(&root).expect("fuzz data directory must be creatable");
    root
}

/// Which protocol commands the run delivered, and which it never reached.
///
/// The harness wires far more of the command space than any one scenario drives, and
/// "is this path covered?" was previously answered by grepping the source. Counted
/// at delivery, so a command listed here really arrived somewhere.
fn print_command_coverage(sim: &Simulator) {
    let counts = sim.network.command_counts();
    let mut seen: Vec<String> = Vec::new();
    let mut unseen: Vec<&str> = Vec::new();
    for (discriminant, &count) in counts.iter().enumerate() {
        let label = COMMAND_LABELS[discriminant];
        if label == "Reserved" {
            continue;
        }
        if count > 0 {
            seen.push(format!("{label}={count}"));
        } else {
            unseen.push(label);
        }
    }
    println!("commands delivered: {}", seen.join(" "));
    println!("commands never delivered: {}", unseen.join(" "));
}

/// Reply, rejection and resend counters plus per-action commits.
fn print_coverage(workload: &Workload) {
    let stats = workload.auditor.stats();
    let replacements = workload.shadow.replacement_totals();
    println!(
        "coverage: replies_seen={} replies_unknown={} committed_rejections={} \
         samples_none={} resends={} denials={} transients={} evictions={} redirects={} \
         fixture_replacements_started={} fixture_replacements_settled={}",
        stats.replies_seen,
        stats.replies_unknown,
        stats.committed_rejections,
        workload.samples_none(),
        workload.resends(),
        stats.denials,
        stats.transient_rejections,
        workload.evictions(),
        workload.redirects(),
        replacements.started,
        replacements.settled,
    );
    for action in Action::iter() {
        let commits = stats.commits(action);
        let (refused, code) = stats.denials_per_action[action as usize];
        let (transients, transient_code) = stats.transient_rejections_per_action[action as usize];
        if commits > 0 || refused > 0 || transients > 0 {
            println!(
                "  {action:?}: {commits} commits, {refused} denied (last status {code}), \
                 {transients} transient (last code {transient_code})"
            );
        }
    }
}
