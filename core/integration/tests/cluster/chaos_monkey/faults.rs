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

#[derive(Default)]
pub(super) struct FaultStats {
    pub(super) kills: u32,
    /// Kills of a node that named itself leader right before it died.
    pub(super) leader_kills: u32,
    pub(super) stops: u32,
    pub(super) pauses: u32,
    pub(super) isolations: u32,
    /// Times every node was killed at once.
    pub(super) outages: u32,
    /// When the measure window opened and closed, if it ran.
    pub(super) measure_window: Option<(Instant, Instant)>,
}

/// What the plan has broken and not yet restored.
#[derive(Default)]
struct Broken {
    /// Killed or stopped nodes. A paused or isolated node still runs.
    down: HashSet<usize>,
    paused: HashSet<usize>,
    isolated: HashSet<usize>,
}

/// What a fault action changes and records into.
struct FaultContext<'a> {
    harness: &'a mut TestHarness,
    config: &'a ChaosConfig,
    broken: &'a mut Broken,
    membership: &'a mut Membership,
    stats: &'a mut FaultStats,
    started: Instant,
    violations: &'a mut Vec<String>,
    report: &'a mut Report,
}

/// Applies the scenario's fault plan step by step, then keeps the fault-free
/// measure window if one is configured. Prints each action as it happens, so
/// a hung run shows where it stopped. A plan that ends early restores what it
/// left broken before it returns.
pub(super) async fn run_monkey(
    harness: &mut TestHarness,
    config: &ChaosConfig,
    started: Instant,
    measuring: &AtomicBool,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> FaultStats {
    let chaos_end = started + config.duration;
    let mut stats = FaultStats::default();
    let mut broken = Broken::default();
    let mut membership = Membership::default();
    for step in config.plan() {
        let due = started + step.at;
        let healthy = watch_nodes(
            harness,
            due,
            &broken.down,
            config.nodes,
            started,
            violations,
            report,
        )
        .await;
        let cx = FaultContext {
            harness,
            config,
            broken: &mut broken,
            membership: &mut membership,
            stats: &mut stats,
            started,
            violations,
            report,
        };
        if !healthy || !apply(cx, step).await {
            restore_outstanding(harness, &mut broken, started, violations, report);
            return stats;
        }
    }
    if !config.measure.is_zero() {
        report
            .record("phase", &json!({"name": "measure"}))
            .expect("write measure phase");
        wait_for_mesh(harness, config, started, report).await;
        println!(
            "{} faults over, measuring sends for {}s",
            stamp(started),
            config.measure.as_secs()
        );
        let window_start = Instant::now();
        let window_end = window_start + config.measure;
        measuring.store(true, Ordering::Relaxed);
        let healthy = watch_nodes(
            harness,
            window_end,
            &broken.down,
            config.nodes,
            started,
            violations,
            report,
        )
        .await;
        measuring.store(false, Ordering::Relaxed);
        stats.measure_window = Some((window_start, Instant::now()));
        if !healthy {
            restore_outstanding(harness, &mut broken, started, violations, report);
            return stats;
        }
    }
    watch_nodes(
        harness,
        chaos_end,
        &broken.down,
        config.nodes,
        started,
        violations,
        report,
    )
    .await;
    stats
}

/// Waits, at most one kill interval, until every node runs and has logged a
/// complete replica mesh, so the measure window starts on a formed cluster
/// rather than on the tail of the last restart.
async fn wait_for_mesh(
    harness: &TestHarness,
    config: &ChaosConfig,
    started: Instant,
    report: &mut Report,
) {
    let waiting = Instant::now();
    let deadline = waiting + config.kill_interval;
    let settled = loop {
        let formed = harness
            .all_servers()
            .iter()
            .all(|server| server.is_running() && server.replica_mesh_complete());
        if formed || Instant::now() >= deadline {
            break formed;
        }
        sleep(HEALTH_CHECK_INTERVAL).await;
    };
    report
        .record(
            "measure_settled",
            &json!({"waited_ms": waiting.elapsed().as_millis(), "settled": settled}),
        )
        .expect("write measure settle");
    if !settled {
        println!(
            "{} the replica mesh did not form within {}s, measuring anyway",
            stamp(started),
            config.kill_interval.as_secs()
        );
    }
}

/// Resumes paused nodes, heals isolated ones and tries to restart the ones
/// down, so a plan that ends early still hands the drain a whole cluster.
/// Best effort: a failed restart is recorded and the rest go on.
fn restore_outstanding(
    harness: &mut TestHarness,
    broken: &mut Broken,
    started: Instant,
    violations: &mut Vec<String>,
    report: &mut Report,
) {
    for node in std::mem::take(&mut broken.paused) {
        let pid = signal_node(harness, node, libc::SIGCONT, started, violations);
        report
            .record(
                "resumed",
                &json!({"node": node, "pid": pid, "plan_aborted": true}),
            )
            .expect("write resume");
        println!("{} resume node {node} after the plan ended", stamp(started));
    }
    for node in std::mem::take(&mut broken.isolated) {
        let healed = harness.heal_node(node);
        report
            .record(
                "healed",
                &json!({
                    "node": node, "plan_aborted": true,
                    "error": healed.as_ref().err().map(ToString::to_string),
                }),
            )
            .expect("write heal");
        if let Err(error) = healed {
            violations.push(format!(
                "{} node {node} could not be healed after the plan ended: {error}",
                stamp(started)
            ));
        }
        println!("{} heal node {node} after the plan ended", stamp(started));
    }
    let mut down: Vec<usize> = std::mem::take(&mut broken.down).into_iter().collect();
    down.sort_unstable();
    for node in down {
        // As in `apply`: the restart truncates the logs that show a fatal
        // error from before the fault.
        if let Some(problem) = fatal_report(harness, node) {
            violations.push(format!(
                "{} node {node} {problem} before it was restarted",
                stamp(started)
            ));
        }
        if !restart(harness, node, started, violations, report) {
            broken.down.insert(node);
        }
    }
}

/// Applies one fault action and tracks what is broken. Returns false when a
/// node cannot be restarted, which ends the plan.
async fn apply(mut cx: FaultContext<'_>, step: Step) -> bool {
    match step.action {
        Action::Kill(victim) => apply_kill(&mut cx, victim, step.at).await,
        Action::Restart(node) | Action::Start(node) => return apply_restart_node(&mut cx, node),
        Action::Stop(node) => apply_stop(&mut cx, node),
        Action::Pause(node) => apply_pause(&mut cx, node),
        Action::Resume(node) => apply_resume(&mut cx, node),
        Action::Isolate(node) => apply_isolate(&mut cx, node),
        Action::Heal(node) => apply_heal(&mut cx, node),
        Action::KillAll => apply_kill_all(&mut cx),
        Action::RestartAll => return apply_restart_all(&mut cx).await,
        Action::Admit
        | Action::Promote
        | Action::MoveIn
        | Action::Evacuate
        | Action::AwaitPlacement => return apply_membership(&mut cx, step.action).await,
    }
    true
}

/// Applies a membership or placement change through the cluster API. A
/// change that is refused or does not finish in its budget ends the plan.
async fn apply_membership(cx: &mut FaultContext<'_>, action: Action) -> bool {
    let applying = Instant::now();
    let result = cx
        .membership
        .apply(action, cx.harness, cx.config, &cx.broken.down, cx.report)
        .await;
    cx.report
        .record(
            action.name(),
            &json!({
                "elapsed_ms": applying.elapsed().as_millis(),
                "error": result.as_ref().err(),
            }),
        )
        .expect("write membership change");
    if let Err(problem) = result {
        cx.violations.push(format!(
            "{} {} failed: {problem}",
            stamp(cx.started),
            action.name()
        ));
        return false;
    }
    println!(
        "{} {} (done after {:.1}s)",
        stamp(cx.started),
        action.name(),
        applying.elapsed().as_secs_f64()
    );
    true
}

async fn apply_kill(cx: &mut FaultContext<'_>, victim: usize, at: Duration) {
    let leader = leader_seen_by(cx.harness, victim, cx.config.nodes).await;
    let pid = cx.harness.node(victim).pid();
    cx.report
        .record(
            "kill_requested",
            &json!({
                "node": victim, "pid": pid,
                "scheduled_elapsed_ms": at.as_millis(),
                "chaos_elapsed_ms": cx.started.elapsed().as_millis(),
                "leader": leader.as_ref().ok(), "leader_error": leader.as_ref().err(),
            }),
        )
        .expect("write kill request");
    cx.harness.kill_node(victim).expect("SIGKILL a node");
    cx.report
        .record("killed", &json!({"node": victim, "pid": pid}))
        .expect("write kill result");
    cx.broken.down.insert(victim);
    cx.stats.kills += 1;
    if leader == Ok(victim) {
        cx.stats.leader_kills += 1;
    }
    println!(
        "{} kill node {victim} ({})",
        stamp(cx.started),
        describe_leader(victim, &leader)
    );
}

fn apply_restart_node(cx: &mut FaultContext<'_>, node: usize) -> bool {
    // A fatal error before the fault shows only in this incarnation's
    // logs, which the restart truncates.
    if let Some(problem) = fatal_report(cx.harness, node) {
        cx.violations.push(format!(
            "{} node {node} {problem} before it was restarted",
            stamp(cx.started)
        ));
    }
    let restarting = Instant::now();
    if !restart(cx.harness, node, cx.started, cx.violations, cx.report) {
        return false;
    }
    cx.broken.down.remove(&node);
    println!(
        "{} restart node {node} (up after {:.1}s)",
        stamp(cx.started),
        restarting.elapsed().as_secs_f64()
    );
    true
}

fn apply_stop(cx: &mut FaultContext<'_>, node: usize) {
    let pid = cx.harness.node(node).pid();
    cx.report
        .record("stop_requested", &json!({"node": node, "pid": pid}))
        .expect("write stop request");
    cx.harness.stop_node(node).expect("stop a node gracefully");
    let outcome = cx.harness.node(node).last_stop();
    let mut stopped = stop_fields(outcome);
    stopped["node"] = json!(node);
    stopped["pid"] = json!(pid);
    cx.report
        .record("stopped", &stopped)
        .expect("write stop result");
    if let Some(problem) = unclean_stop(cx.harness.node(node)) {
        cx.violations
            .push(format!("{} node {node} {problem}", stamp(cx.started)));
    }
    cx.broken.down.insert(node);
    cx.stats.stops += 1;
    println!("{} stop node {node}", stamp(cx.started));
}

fn apply_pause(cx: &mut FaultContext<'_>, node: usize) {
    let Some(pid) = signal_node(cx.harness, node, libc::SIGSTOP, cx.started, cx.violations) else {
        return;
    };
    cx.report
        .record("paused", &json!({"node": node, "pid": pid}))
        .expect("write pause");
    cx.broken.paused.insert(node);
    cx.stats.pauses += 1;
    println!("{} pause node {node}", stamp(cx.started));
}

fn apply_resume(cx: &mut FaultContext<'_>, node: usize) {
    if !cx.broken.paused.remove(&node) {
        return;
    }
    let pid = signal_node(cx.harness, node, libc::SIGCONT, cx.started, cx.violations);
    cx.report
        .record("resumed", &json!({"node": node, "pid": pid}))
        .expect("write resume");
    println!("{} resume node {node}", stamp(cx.started));
}

fn apply_isolate(cx: &mut FaultContext<'_>, node: usize) {
    cx.harness
        .isolate_node(node)
        .expect("cut the node's peer links");
    cx.report
        .record("isolated", &json!({"node": node}))
        .expect("write isolation");
    cx.broken.isolated.insert(node);
    cx.stats.isolations += 1;
    println!("{} isolate node {node} from its peers", stamp(cx.started));
}

fn apply_heal(cx: &mut FaultContext<'_>, node: usize) {
    cx.harness
        .heal_node(node)
        .expect("restore the node's peer links");
    cx.report
        .record("healed", &json!({"node": node}))
        .expect("write heal");
    cx.broken.isolated.remove(&node);
    println!("{} heal node {node}", stamp(cx.started));
}

fn apply_kill_all(cx: &mut FaultContext<'_>) {
    let pids = node_pids(cx.harness, cx.config.nodes);
    cx.report
        .record("kill_all_requested", &json!({"pids": pids}))
        .expect("write outage request");
    cx.harness.kill_cluster().expect("SIGKILL every node");
    cx.report
        .record("killed_all", &json!({"pids": pids}))
        .expect("write outage result");
    cx.broken.down.extend(0..cx.config.nodes);
    cx.stats.outages += 1;
    println!("{} kill every node", stamp(cx.started));
}

async fn apply_restart_all(cx: &mut FaultContext<'_>) -> bool {
    for node in 0..cx.config.nodes {
        if let Some(problem) = fatal_report(cx.harness, node) {
            cx.violations.push(format!(
                "{} node {node} {problem} before it was restarted",
                stamp(cx.started)
            ));
        }
    }
    cx.report
        .record("restart_all_requested", &json!({}))
        .expect("write cluster restart request");
    let restarting = Instant::now();
    if let Err(error) = cx.harness.restart_cluster().await {
        cx.report
            .record(
                "restart_failed",
                &json!({"nodes": "all", "error": error.to_string()}),
            )
            .expect("write cluster restart failure");
        cx.violations.push(format!(
            "{} the cluster failed to restart: {error}",
            stamp(cx.started)
        ));
        return false;
    }
    cx.report
        .record(
            "restarted_all",
            &json!({"pids": node_pids(cx.harness, cx.config.nodes)}),
        )
        .expect("write cluster restart result");
    cx.broken.down.clear();
    println!(
        "{} restart every node (up after {:.1}s)",
        stamp(cx.started),
        restarting.elapsed().as_secs_f64()
    );
    true
}

fn node_pids(harness: &TestHarness, nodes: usize) -> Vec<Option<u32>> {
    (0..nodes).map(|node| harness.node(node).pid()).collect()
}

/// Sends `signal` to the node's process and returns the pid, or records a
/// violation and returns `None` when the signal cannot be delivered.
#[expect(
    unsafe_code,
    reason = "`kill` takes only integers and touches no memory of this process"
)]
fn signal_node(
    harness: &TestHarness,
    node: usize,
    signal: libc::c_int,
    started: Instant,
    violations: &mut Vec<String>,
) -> Option<u32> {
    let Some(pid) = harness.node(node).pid() else {
        violations.push(format!(
            "{} signal {signal} to node {node}: the node has no process",
            stamp(started)
        ));
        return None;
    };
    // SAFETY: plain syscall on a pid from the harness's child handle. If the
    // child already exited and the watchdog reaped it, the pid is gone and
    // `kill` fails with ESRCH, which is handled below.
    if unsafe { libc::kill(pid as libc::pid_t, signal) } != 0 {
        let error = std::io::Error::last_os_error();
        violations.push(format!(
            "{} signal {signal} to node {node} (pid {pid}) failed: {error}",
            stamp(started)
        ));
        return None;
    }
    Some(pid)
}

/// Sleeps until `until`, checking every node not in `down` once a second. A
/// node that died on its own is a violation. It is restarted, so the run
/// keeps its fault budget. Returns false when a node cannot be restarted.
async fn watch_nodes(
    harness: &mut TestHarness,
    until: Instant,
    down: &HashSet<usize>,
    nodes: usize,
    started: Instant,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> bool {
    loop {
        for node in (0..nodes).filter(|node| !down.contains(node)) {
            if harness.node(node).is_running() {
                continue;
            }
            // Read before the restart truncates this incarnation's logs.
            let (_, stderr) = harness.node(node).collect_logs();
            let fatal = fatal_report(harness, node);
            report
                .record(
                    "unexpected_exit",
                    &json!({
                        "node": node,
                        "pid": harness.node(node).pid(),
                        "fatal": fatal,
                        "stderr_tail": tail(&stderr),
                    }),
                )
                .expect("write unexpected exit");
            let detail = fatal.unwrap_or_else(|| format!("stderr tail:\n{}", tail(&stderr)));
            violations.push(format!(
                "{} node {node} exited without being killed: {detail}",
                stamp(started)
            ));
            if !restart(harness, node, started, violations, report) {
                return false;
            }
        }
        let now = Instant::now();
        if now >= until {
            return true;
        }
        sleep((until - now).min(HEALTH_CHECK_INTERVAL)).await;
    }
}

fn restart(
    harness: &mut TestHarness,
    node: usize,
    started: Instant,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> bool {
    report
        .record("restart_requested", &json!({"node": node}))
        .expect("write restart request");
    match harness.restart_node(node) {
        Ok(()) => {
            report
                .record(
                    "restarted",
                    &json!({"node": node, "pid": harness.node(node).pid()}),
                )
                .expect("write restart result");
            true
        }
        Err(error) => {
            report
                .record(
                    "restart_failed",
                    &json!({"node": node, "error": error.to_string()}),
                )
                .expect("write restart failure");
            violations.push(format!(
                "{} node {node} failed to restart: {error}",
                stamp(started)
            ));
            false
        }
    }
}

/// The leader as `node` sees it, asked over a fresh HTTP client. A long-lived
/// TCP client does not work here: the SDK never reconnects for a metadata
/// call, so the client stays disconnected once its node dies.
async fn leader_seen_by(harness: &TestHarness, node: usize, nodes: usize) -> Result<usize, String> {
    let lookup = async {
        let client = connect_http(harness, node)
            .await
            .map_err(|error| error.to_string())?;
        client
            .get_cluster_metadata()
            .await
            .map_err(|error| error.to_string())
    };
    let metadata = timeout(LEADER_LOOKUP_TIMEOUT, lookup)
        .await
        .map_err(|_| "lookup timed out".to_owned())??;
    let leader = metadata
        .nodes
        .iter()
        .find(|node| node.role == ClusterNodeRole::Leader)
        .ok_or_else(|| "no node is marked leader".to_owned())?;
    (0..nodes)
        .find(|&index| {
            harness
                .node(index)
                .tcp_addr()
                .is_some_and(|address| address.port() == leader.endpoints.tcp)
        })
        .ok_or_else(|| format!("leader port {} belongs to no node", leader.endpoints.tcp))
}

fn describe_leader(victim: usize, leader: &Result<usize, String>) -> String {
    match leader {
        Ok(leader) if *leader == victim => "the leader".to_owned(),
        Ok(leader) => format!("leader is node {leader}"),
        Err(reason) => format!("leader unknown: {reason}"),
    }
}
