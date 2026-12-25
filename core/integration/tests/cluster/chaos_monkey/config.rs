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

#[derive(Debug, Clone, Copy)]
pub(super) struct ChaosConfig {
    pub(super) scenario: Scenario,
    pub(super) nodes: usize,
    pub(super) durability: Durability,
    pub(super) duration: Duration,
    pub(super) kill_interval: Duration,
    pub(super) downtime: Duration,
    pub(super) second_kill_delay: Duration,
    pub(super) partitions: u32,
    /// Main-topic producers. The history topic has one per partition on top.
    pub(super) producers: u32,
    pub(super) batch: u32,
    /// New messages per second over all main-topic producers, 0 for a fixed
    /// pause between batches.
    pub(super) rate: u64,
    pub(super) payload_bytes: usize,
    pub(super) resend_rate: f64,
    /// Fault-free window at the end of the chaos phase, zero for none.
    pub(super) measure: Duration,
    pub(super) p99_limit: Duration,
    pub(super) seed: u64,
}

impl ChaosConfig {
    pub(super) fn from_env() -> Self {
        let scenario = env_value(SCENARIO_ENV).unwrap_or(Scenario::RandomKill);
        let defaults = scenario.defaults();
        let config = Self {
            scenario,
            nodes: env_value(NODES_ENV).unwrap_or(defaults.nodes),
            durability: env_value(DURABILITY_ENV)
                .map_or(defaults.durability, |DurabilityName(durability)| durability),
            duration: env_value(DURATION_ENV).map_or(defaults.duration, Duration::from_secs),
            kill_interval: env_value(KILL_INTERVAL_ENV)
                .map_or(defaults.kill_interval, Duration::from_secs),
            downtime: env_value(DOWNTIME_ENV).map_or(defaults.downtime, Duration::from_secs),
            second_kill_delay: env_value(SECOND_KILL_DELAY_ENV)
                .map_or(defaults.second_kill_delay, Duration::from_secs),
            partitions: env_value(PARTITIONS_ENV).unwrap_or(defaults.partitions),
            producers: env_value(PRODUCERS_ENV).unwrap_or(defaults.producers),
            batch: env_value(BATCH_ENV).unwrap_or(defaults.batch),
            rate: env_value(RATE_ENV).unwrap_or(defaults.rate),
            payload_bytes: env_value(PAYLOAD_BYTES_ENV).unwrap_or(0),
            resend_rate: env_value(RESEND_RATE_ENV).unwrap_or(defaults.resend_rate),
            measure: env_value(MEASURE_ENV).map_or(defaults.measure, Duration::from_secs),
            p99_limit: env_value(P99_LIMIT_ENV).map_or(defaults.p99_limit, Duration::from_millis),
            seed: env_value(SEED_ENV).unwrap_or_else(rand::random),
        };
        assert!(
            config.nodes >= MIN_NODES,
            "{NODES_ENV} must be at least {MIN_NODES}: {config}"
        );
        assert!(
            config.partitions >= 1 && config.producers >= 1 && config.batch >= 1,
            "{PARTITIONS_ENV}, {PRODUCERS_ENV} and {BATCH_ENV} must be at least 1: {config}"
        );
        assert!(
            config.producers >= config.partitions,
            "{PRODUCERS_ENV} must be at least {PARTITIONS_ENV}, or a partition without a \
             producer fails the convergence check: {config}"
        );
        assert!(
            (0.0..=1.0).contains(&config.resend_rate),
            "{RESEND_RATE_ENV} must be between 0 and 1: {config}"
        );
        if config.scenario == Scenario::RandomKill {
            assert!(
                config.downtime < config.kill_interval,
                "{DOWNTIME_ENV} must be below {KILL_INTERVAL_ENV}, so at most one node is down: \
                 {config}"
            );
            assert!(
                config.kill_interval + config.downtime <= config.duration,
                "{DURATION_ENV} must leave room for at least one kill and restart: {config}"
            );
        }
        let plan_end = config.plan().last().map_or(Duration::ZERO, |step| step.at);
        assert!(
            plan_end + config.measure <= config.duration,
            "{DURATION_ENV} must cover the {} fault plan ({}s) and the measure window: {config}",
            config.scenario,
            plan_end.as_secs()
        );
        config
    }

    /// The scenario's fault steps, in order. Random choices come from the
    /// seed, so the plan is the same every time it is built.
    pub(super) fn plan(&self) -> Vec<Step> {
        self.scenario.plan(self)
    }

    pub(super) const fn durability_name(&self) -> &'static str {
        match self.durability {
            Durability::Replicated => "replicated",
            Durability::Persisted => "persisted",
        }
    }
}

impl fmt::Display for ChaosConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{SCENARIO_ENV}={} {NODES_ENV}={} {DURABILITY_ENV}={} {DURATION_ENV}={} \
             {KILL_INTERVAL_ENV}={} {DOWNTIME_ENV}={} {SECOND_KILL_DELAY_ENV}={} \
             {PARTITIONS_ENV}={} {PRODUCERS_ENV}={} {BATCH_ENV}={} {RATE_ENV}={} \
             {PAYLOAD_BYTES_ENV}={} {RESEND_RATE_ENV}={} {MEASURE_ENV}={} {P99_LIMIT_ENV}={} \
             {SEED_ENV}={}",
            self.scenario,
            self.nodes,
            self.durability_name(),
            self.duration.as_secs(),
            self.kill_interval.as_secs(),
            self.downtime.as_secs(),
            self.second_kill_delay.as_secs(),
            self.partitions,
            self.producers,
            self.batch,
            self.rate,
            self.payload_bytes,
            self.resend_rate,
            self.measure.as_secs(),
            self.p99_limit.as_millis(),
            self.seed
        )
    }
}

/// `Durability` as the environment spells it.
struct DurabilityName(Durability);

impl FromStr for DurabilityName {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "replicated" => Ok(Self(Durability::Replicated)),
            "persisted" => Ok(Self(Durability::Persisted)),
            other => Err(format!("{other} is neither replicated nor persisted")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Scenario {
    RandomKill,
    Baseline,
    Control,
    CrashRestart,
    RollingRestart,
    Pause,
    Isolate,
    KillStorm,
    CascadingCrash,
    FullOutage,
    RollingCrash,
    SplitPrimaries,
    MembershipMove,
}

impl Scenario {
    const ALL: [Self; 13] = [
        Self::RandomKill,
        Self::Baseline,
        Self::Control,
        Self::CrashRestart,
        Self::RollingRestart,
        Self::Pause,
        Self::Isolate,
        Self::KillStorm,
        Self::CascadingCrash,
        Self::FullOutage,
        Self::RollingCrash,
        Self::SplitPrimaries,
        Self::MembershipMove,
    ];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::RandomKill => "random-kill",
            Self::Baseline => "baseline",
            Self::Control => "control",
            Self::CrashRestart => "crash-restart",
            Self::RollingRestart => "rolling-restart",
            Self::Pause => "pause",
            Self::Isolate => "isolate",
            Self::KillStorm => "kill-storm",
            Self::CascadingCrash => "cascading-crash",
            Self::FullOutage => "full-outage",
            Self::RollingCrash => "rolling-crash",
            Self::SplitPrimaries => "split-primaries",
            Self::MembershipMove => "membership-move",
        }
    }

    /// The settings each scenario starts from. They follow the schedules the
    /// faults were first reproduced with, so the documented runs need only the
    /// scenario name.
    const fn defaults(self) -> ScenarioDefaults {
        let base = ScenarioDefaults {
            nodes: 3,
            durability: Durability::Replicated,
            duration: Duration::from_secs(120),
            kill_interval: Duration::from_secs(15),
            downtime: Duration::from_secs(5),
            second_kill_delay: Duration::from_secs(6),
            partitions: 4,
            producers: 8,
            batch: 10,
            rate: 0,
            resend_rate: 0.0,
            measure: Duration::ZERO,
            p99_limit: Duration::from_secs(1),
        };
        match self {
            Self::RandomKill => ScenarioDefaults { nodes: 5, ..base },
            Self::Baseline | Self::RollingRestart => base,
            Self::Isolate | Self::Pause => ScenarioDefaults {
                downtime: Duration::from_secs(20),
                ..base
            },
            Self::Control => ScenarioDefaults {
                resend_rate: 0.2,
                ..base
            },
            Self::CrashRestart => ScenarioDefaults {
                downtime: Duration::from_secs(15),
                ..base
            },
            Self::KillStorm => ScenarioDefaults {
                kill_interval: Duration::from_secs(12),
                downtime: Duration::from_secs(8),
                ..base
            },
            Self::CascadingCrash => ScenarioDefaults {
                durability: Durability::Persisted,
                ..base
            },
            Self::FullOutage => ScenarioDefaults {
                durability: Durability::Persisted,
                kill_interval: Duration::from_secs(20),
                downtime: Duration::from_secs(15),
                ..base
            },
            Self::RollingCrash => ScenarioDefaults {
                durability: Durability::Persisted,
                duration: Duration::from_secs(360),
                kill_interval: Duration::from_secs(80),
                downtime: Duration::from_secs(40),
                partitions: 1,
                producers: 12,
                batch: 100,
                rate: 30_000,
                ..base
            },
            Self::SplitPrimaries => ScenarioDefaults {
                duration: Duration::from_secs(150),
                downtime: Duration::from_secs(15),
                measure: Duration::from_secs(60),
                ..base
            },
            Self::MembershipMove => ScenarioDefaults {
                duration: Duration::from_secs(150),
                ..base
            },
        }
    }

    fn plan(self, config: &ChaosConfig) -> Vec<Step> {
        let nodes = config.nodes;
        let mut plan = Plan::default();
        match self {
            Self::RandomKill => {
                let mut rng = StdRng::seed_from_u64(config.seed);
                let mut next_kill = config.kill_interval;
                while next_kill + config.downtime + config.measure <= config.duration {
                    let victim = rng.random_range(0..nodes);
                    plan.at = next_kill;
                    plan.push(Action::Kill(victim));
                    plan.after(config.downtime, Action::Restart(victim));
                    next_kill += config.kill_interval;
                }
            }
            Self::Baseline | Self::Control => {}
            Self::CrashRestart | Self::RollingCrash | Self::SplitPrimaries => {
                plan.each_node(config, Action::Kill, Action::Restart);
            }
            Self::RollingRestart => plan.each_node(config, Action::Stop, Action::Start),
            Self::Pause => plan.each_node(config, Action::Pause, Action::Resume),
            Self::Isolate => plan.each_node(config, Action::Isolate, Action::Heal),
            Self::KillStorm => {
                for cycle in 0..KILL_STORM_CYCLES {
                    let victim = (cycle + nodes - 1) % nodes;
                    plan.after(config.kill_interval, Action::Kill(victim));
                    plan.after(config.downtime, Action::Restart(victim));
                }
            }
            Self::CascadingCrash => {
                for first in 0..nodes {
                    let second = (first + 1) % nodes;
                    plan.after(config.kill_interval, Action::Kill(first));
                    plan.after(config.second_kill_delay, Action::Kill(second));
                    plan.after(config.downtime, Action::Restart(first));
                    plan.push(Action::Restart(second));
                }
            }
            Self::FullOutage => {
                plan.after(config.kill_interval, Action::KillAll);
                plan.after(config.downtime, Action::RestartAll);
            }
            Self::MembershipMove => {
                plan.after(config.kill_interval, Action::Admit);
                plan.push(Action::Promote);
                plan.after(config.kill_interval, Action::MoveIn);
                plan.push(Action::Kill(1));
                plan.after(config.downtime, Action::Restart(1));
                plan.push(Action::AwaitPlacement);
                plan.after(config.kill_interval, Action::Evacuate);
                plan.push(Action::Kill(0));
                plan.after(config.downtime, Action::Restart(0));
                plan.push(Action::AwaitPlacement);
            }
        }
        plan.steps
    }
}

impl fmt::Display for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Scenario {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|scenario| scenario.name() == value)
            .ok_or_else(|| {
                let names: Vec<&str> = Self::ALL.iter().map(|scenario| scenario.name()).collect();
                format!("{value} is not one of {}", names.join(", "))
            })
    }
}

struct ScenarioDefaults {
    nodes: usize,
    durability: Durability,
    duration: Duration,
    kill_interval: Duration,
    downtime: Duration,
    second_kill_delay: Duration,
    partitions: u32,
    producers: u32,
    batch: u32,
    rate: u64,
    resend_rate: f64,
    measure: Duration,
    p99_limit: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Kill(usize),
    Restart(usize),
    Stop(usize),
    Start(usize),
    Pause(usize),
    Resume(usize),
    Isolate(usize),
    Heal(usize),
    KillAll,
    RestartAll,
    /// Admit a new node into the next free slot and bind it as a learner.
    Admit,
    /// Promote the admitted learner to a metadata voter.
    Promote,
    /// Move partition 0 of both topics off the highest static node onto the
    /// promoted node, which becomes its primary.
    MoveIn,
    /// Evacuate the promoted node, which moves its copies back and removes it.
    Evacuate,
    /// Wait for every started membership or placement operation to complete.
    AwaitPlacement,
}

impl Action {
    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Kill(_) => "kill",
            Self::Restart(_) => "restart",
            Self::Stop(_) => "stop",
            Self::Start(_) => "start",
            Self::Pause(_) => "pause",
            Self::Resume(_) => "resume",
            Self::Isolate(_) => "isolate",
            Self::Heal(_) => "heal",
            Self::KillAll => "kill_all",
            Self::RestartAll => "restart_all",
            Self::Admit => "admit",
            Self::Promote => "promote",
            Self::MoveIn => "move_in",
            Self::Evacuate => "evacuate",
            Self::AwaitPlacement => "await_placement",
        }
    }

    pub(super) const fn node(self) -> Option<usize> {
        match self {
            Self::Kill(node)
            | Self::Restart(node)
            | Self::Stop(node)
            | Self::Start(node)
            | Self::Pause(node)
            | Self::Resume(node)
            | Self::Isolate(node)
            | Self::Heal(node) => Some(node),
            Self::KillAll
            | Self::RestartAll
            | Self::Admit
            | Self::Promote
            | Self::MoveIn
            | Self::Evacuate
            | Self::AwaitPlacement => None,
        }
    }
}

/// A fault action at a time measured from the start of the chaos phase.
#[derive(Debug, Clone, Copy)]
pub(super) struct Step {
    pub(super) at: Duration,
    pub(super) action: Action,
}

#[derive(Default)]
struct Plan {
    steps: Vec<Step>,
    at: Duration,
}

impl Plan {
    fn push(&mut self, action: Action) {
        self.steps.push(Step {
            at: self.at,
            action,
        });
    }

    fn after(&mut self, delay: Duration, action: Action) {
        self.at += delay;
        self.push(action);
    }

    /// Breaks each node in turn after the kill interval and restores it after
    /// the downtime.
    fn each_node(
        &mut self,
        config: &ChaosConfig,
        fault: fn(usize) -> Action,
        restore: fn(usize) -> Action,
    ) {
        for node in 0..config.nodes {
            self.after(config.kill_interval, fault(node));
            self.after(config.downtime, restore(node));
        }
    }
}

fn env_value<T: FromStr>(name: &str) -> Option<T>
where
    T::Err: fmt::Display,
{
    let value = std::env::var(name).ok()?;
    Some(
        value
            .parse()
            .unwrap_or_else(|error| panic!("{name}={value} is not valid: {error}")),
    )
}
