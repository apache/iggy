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
use crate::cluster::common_move::admitted;
use crate::cluster::metadata_membership::{
    await_voters, bind_learner, logged_in, metadata_primary, promote,
};

/// How long one move, evacuation or end state may take under the workload.
const OPERATION_BUDGET: Duration = Duration::from_secs(180);
const OPERATION_POLL: Duration = Duration::from_secs(1);
/// The evacuated node shuts down by itself once the cluster removed it.
const EXIT_BUDGET: Duration = Duration::from_secs(60);

/// The membership and placement changes of the `membership-move` plan, driven
/// through the same cluster API an operator uses.
#[derive(Default)]
pub(super) struct Membership {
    /// The slot of the admitted node, which is also its harness index.
    joined: Option<u8>,
    /// Operations started and not yet seen complete.
    pending: Vec<u64>,
    /// The admitted node is being evacuated and must exit once removed.
    leaving: bool,
}

impl Membership {
    pub(super) async fn apply(
        &mut self,
        action: Action,
        harness: &mut TestHarness,
        config: &ChaosConfig,
        down: &HashSet<usize>,
        report: &mut Report,
    ) -> Result<(), String> {
        match action {
            Action::Admit => self.admit(harness, config, down).await,
            Action::Promote => self.promote_joined(harness, config, down).await,
            Action::MoveIn => self.move_in(harness, config, down).await,
            Action::Evacuate => self.evacuate(harness, config, down).await,
            Action::AwaitPlacement => self.await_placement(harness, config, down, report).await,
            other @ (Action::Kill(_)
            | Action::Restart(_)
            | Action::Stop(_)
            | Action::Start(_)
            | Action::Pause(_)
            | Action::Resume(_)
            | Action::Isolate(_)
            | Action::Heal(_)
            | Action::KillAll
            | Action::RestartAll) => Err(format!("{} is not a membership change", other.name())),
        }
    }

    async fn admit(
        &mut self,
        harness: &mut TestHarness,
        config: &ChaosConfig,
        down: &HashSet<usize>,
    ) -> Result<(), String> {
        let slot = u8::try_from(config.nodes).map_err(|_| "no free slot to admit".to_owned())?;
        if harness.cluster_size() != config.nodes {
            return Err(format!(
                "the harness runs {} nodes, not the {} static ones",
                harness.cluster_size(),
                config.nodes
            ));
        }
        let client = logged_in(harness, live_node(config, down)?).await;
        bind_learner(harness, &client, slot).await;
        self.joined = Some(slot);
        Ok(())
    }

    async fn promote_joined(
        &self,
        harness: &TestHarness,
        config: &ChaosConfig,
        down: &HashSet<usize>,
    ) -> Result<(), String> {
        let slot = self.joined()?;
        let live: Vec<u8> = static_nodes(config)
            .into_iter()
            .filter(|node| !down.contains(&usize::from(*node)))
            .collect();
        let client = logged_in(harness, live_node(config, down)?).await;
        let primary = metadata_primary(harness, &live).await;
        promote(&client, &[slot], primary).await;
        let mut voters = static_nodes(config);
        voters.push(slot);
        await_voters(&client, &voters).await;
        Ok(())
    }

    /// Starts moving partition 0 of both topics off the highest static node
    /// onto the admitted node, with the admitted node as the new primary.
    async fn move_in(
        &mut self,
        harness: &TestHarness,
        config: &ChaosConfig,
        down: &HashSet<usize>,
    ) -> Result<(), String> {
        let slot = self.joined()?;
        let leaving = u8::try_from(config.nodes - 1).map_err(|_| "no static node".to_owned())?;
        let client = logged_in(harness, live_node(config, down)?).await;
        let stream = client
            .get_stream(&Target::new().stream)
            .await
            .map_err(|error| format!("cannot read the stream: {error}"))?
            .ok_or_else(|| format!("stream {STREAM_NAME} is gone"))?;
        for target in [Target::new(), Target::history()] {
            let topic = client
                .get_topic(&target.stream, &target.topic)
                .await
                .map_err(|error| format!("cannot read topic {}: {error}", target.name))?
                .ok_or_else(|| format!("topic {} is gone", target.name))?;
            let partition = topic
                .partitions
                .first()
                .ok_or_else(|| format!("topic {} has no partition", target.name))?;
            let mut members = partition.members.clone();
            let position = members
                .iter()
                .position(|node| *node == leaving)
                .ok_or_else(|| {
                    format!(
                        "partition {} of {} is on {members:?}, not on node {leaving}",
                        partition.id, target.name
                    )
                })?;
            members[position] = slot;
            members.sort_unstable();
            let target_nodes: Vec<ClusterNodeId> = members
                .iter()
                .map(|node| ClusterNodeId::try_from(*node).expect("a node id below 32"))
                .collect();
            let primary_node = ClusterNodeId::try_from(slot).expect("a node id below 32");
            let request_id = ClusterRequestId::generate().expect("move request id");
            let started = admitted(&client, OPERATION_BUDGET, |expected_revision| {
                let movement = MoveClusterPartition {
                    request_id,
                    expected_revision,
                    stream_id: stream.id,
                    topic_id: topic.id,
                    partition_id: partition.id,
                    target_nodes: target_nodes.clone(),
                    primary_node,
                };
                let client = &client;
                async move { client.move_cluster_partition(&movement).await }
            })
            .await;
            self.pending.push(started.operation_id);
        }
        Ok(())
    }

    /// Starts evacuating the admitted node. The evacuation moves its copies
    /// back to the static nodes and removes it from the cluster.
    async fn evacuate(
        &mut self,
        harness: &mut TestHarness,
        config: &ChaosConfig,
        down: &HashSet<usize>,
    ) -> Result<(), String> {
        let slot = self.joined()?;
        harness.node_mut(usize::from(slot)).expect_exit();
        let client = logged_in(harness, live_node(config, down)?).await;
        let node_id = ClusterNodeId::try_from(slot).expect("a node id below 32");
        let request_id = ClusterRequestId::generate().expect("evacuation request id");
        let started = admitted(&client, OPERATION_BUDGET, |expected_revision| {
            let request = EvacuateClusterNode {
                request_id,
                expected_revision,
                node_id,
            };
            let client = &client;
            async move { client.evacuate_cluster_node(&request).await }
        })
        .await;
        self.pending.push(started.operation_id);
        self.leaving = true;
        Ok(())
    }

    /// Waits for every started operation to complete. After an evacuation it
    /// also checks the removal receipt, the clean exit of the removed node and
    /// that the cluster is back on its static nodes.
    async fn await_placement(
        &mut self,
        harness: &mut TestHarness,
        config: &ChaosConfig,
        down: &HashSet<usize>,
        report: &mut Report,
    ) -> Result<(), String> {
        let slot = self.joined()?;
        for operation_id in std::mem::take(&mut self.pending) {
            let (operation, first_seen) = completed(harness, config, down, operation_id).await?;
            report
                .record(
                    "operation_completed",
                    &json!({
                        "operation_id": operation_id,
                        "kind": format!("{:?}", operation.kind),
                        "first_seen": first_seen,
                        "placement": format!("{:?}", operation.placement),
                    }),
                )
                .expect("write operation result");
            println!(
                "operation {operation_id} ({:?}) completed, first seen {first_seen}",
                operation.kind
            );
            if operation.kind == ClusterOperationKind::Evacuation {
                let stop = operation
                    .placement
                    .as_ref()
                    .and_then(|placement| placement.stop);
                if !matches!(stop, Some(ClusterNodeStop::Removed { node_id, .. }) if node_id.get() == slot)
                {
                    return Err(format!(
                        "the evacuation of node {slot} completed without its removal: {stop:?}"
                    ));
                }
            }
        }
        if !self.leaving {
            return Ok(());
        }
        let status = harness
            .node_mut(usize::from(slot))
            .wait_for_exit(EXIT_BUDGET)
            .map_err(|error| format!("node {slot} was removed but did not exit: {error}"))?;
        if !status.success() {
            return Err(format!(
                "node {slot} exited with {status} after its removal"
            ));
        }
        self.leaving = false;
        settled(harness, config, down).await
    }

    fn joined(&self) -> Result<u8, String> {
        self.joined.ok_or_else(|| "no node was admitted".to_owned())
    }
}

/// Polls `operation_id` until it completes and returns it with the first
/// state read, which shows whether the fault before the wait hit it in flight.
/// A cancelled or expired operation, or one still running at the end of the
/// budget, fails with its last state and blocker.
async fn completed(
    harness: &TestHarness,
    config: &ChaosConfig,
    down: &HashSet<usize>,
    operation_id: u64,
) -> Result<(ClusterOperation, String), String> {
    let deadline = Instant::now() + OPERATION_BUDGET;
    let mut first_seen = None;
    loop {
        let read = read_operation(harness, config, down, operation_id).await;
        if let Ok(operation) = &read {
            first_seen.get_or_insert_with(|| {
                format!("{:?} blocked by {:?}", operation.state, operation.blocker)
            });
        }
        let last = match read {
            Ok(operation) => match operation.state {
                ClusterOperationState::Completed => {
                    return Ok((operation, first_seen.unwrap_or_default()));
                }
                ClusterOperationState::Cancelled | ClusterOperationState::Expired => {
                    return Err(format!(
                        "operation {operation_id} ended {:?}, blocked by {:?}",
                        operation.state, operation.blocker
                    ));
                }
                state @ (ClusterOperationState::Pending
                | ClusterOperationState::Bound
                | ClusterOperationState::InProgress
                | ClusterOperationState::Abandoned) => {
                    format!("{state:?}, blocked by {:?}", operation.blocker)
                }
            },
            Err(error) => error,
        };
        if Instant::now() >= deadline {
            return Err(format!(
                "operation {operation_id} did not complete within {OPERATION_BUDGET:?}: {last}"
            ));
        }
        sleep(OPERATION_POLL).await;
    }
}

async fn read_operation(
    harness: &TestHarness,
    config: &ChaosConfig,
    down: &HashSet<usize>,
    operation_id: u64,
) -> Result<ClusterOperation, String> {
    let client = signed_in(harness, live_node(config, down)?).await?;
    call(client.get_cluster_operation(
        ClusterOperationSelector::Operation(operation_id),
        &PageQuery::default(),
    ))
    .await
    .map_err(|failure| format!("cannot read operation {operation_id}: {failure}"))
}

/// Waits until the static nodes are the only metadata voters again and every
/// partition of both topics is back on every static node.
async fn settled(
    harness: &TestHarness,
    config: &ChaosConfig,
    down: &HashSet<usize>,
) -> Result<(), String> {
    let deadline = Instant::now() + OPERATION_BUDGET;
    loop {
        let problem = match end_state(harness, config, down).await {
            Ok(()) => return Ok(()),
            Err(problem) => problem,
        };
        if Instant::now() >= deadline {
            return Err(format!(
                "the cluster did not return to its static nodes within {OPERATION_BUDGET:?}: \
                 {problem}"
            ));
        }
        sleep(OPERATION_POLL).await;
    }
}

async fn end_state(
    harness: &TestHarness,
    config: &ChaosConfig,
    down: &HashSet<usize>,
) -> Result<(), String> {
    let expected = static_nodes(config);
    let client = signed_in(harness, live_node(config, down)?).await?;
    let page = call(client.get_cluster_members_page(&PageQuery::default()))
        .await
        .map_err(|failure| format!("cannot read the members: {failure}"))?;
    let mut voters: Vec<u8> = page
        .members
        .items
        .iter()
        .filter(|member| member.committed_role == ClusterCommittedRole::Voter)
        .map(|member| member.node_id.get())
        .collect();
    voters.sort_unstable();
    if voters != expected {
        return Err(format!("the voters are {voters:?}"));
    }
    for target in [Target::new(), Target::history()] {
        let topic = call(client.get_topic(&target.stream, &target.topic))
            .await
            .map_err(|failure| format!("cannot read topic {}: {failure}", target.name))?
            .ok_or_else(|| format!("topic {} is gone", target.name))?;
        for partition in &topic.partitions {
            let mut members = partition.members.clone();
            members.sort_unstable();
            if members != expected {
                return Err(format!(
                    "partition {} of {} is on {members:?}",
                    partition.id, target.name
                ));
            }
        }
    }
    Ok(())
}

async fn signed_in(harness: &TestHarness, node: usize) -> Result<IggyClient, String> {
    let connect = async {
        harness
            .node(node)
            .tcp_client()
            .map_err(|error| error.to_string())?
            .with_root_login()
            .connect()
            .await
            .map_err(|error| error.to_string())
    };
    timeout(CALL_TIMEOUT, connect)
        .await
        .map_err(|_| format!("node {node} took no client within {CALL_TIMEOUT:?}"))?
}

/// The lowest static node the plan has not taken down.
fn live_node(config: &ChaosConfig, down: &HashSet<usize>) -> Result<usize, String> {
    (0..config.nodes)
        .find(|node| !down.contains(node))
        .ok_or_else(|| "every static node is down".to_owned())
}

fn static_nodes(config: &ChaosConfig) -> Vec<u8> {
    (0..config.nodes)
        .map(|node| u8::try_from(node).expect("a static node id below 32"))
        .collect()
}
