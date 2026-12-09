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

/// One HTTP client per node that answers, with the node's index. HTTP reads
/// default to `serializable`, which a node serves from its own state instead
/// of redirecting to the leader. A node without a client is a violation, and
/// the checks go on with the other nodes, so the report still prints.
pub(super) async fn connect_verifiers(
    harness: &TestHarness,
    nodes: usize,
    violations: &mut Vec<String>,
) -> Vec<(usize, IggyClient)> {
    let mut verifiers = Vec::with_capacity(nodes);
    for node in 0..nodes {
        match timeout(CALL_TIMEOUT, connect_http(harness, node)).await {
            Ok(Ok(client)) => verifiers.push((node, client)),
            Ok(Err(error)) => violations.push(format!("node {node}: no HTTP verifier: {error}")),
            Err(_) => violations.push(format!(
                "node {node}: no HTTP verifier within {CALL_TIMEOUT:?}"
            )),
        }
    }
    verifiers
}

pub(super) async fn connect_http(
    harness: &TestHarness,
    node: usize,
) -> Result<IggyClient, TestBinaryError> {
    harness
        .node(node)
        .http_client()?
        .with_root_login()
        .connect()
        .await
}

/// A TCP client for the partition reads of the verification: polls and
/// stored offsets are served by each partition's primary only, and the
/// server routes a TCP client there. Tries every node once.
pub(super) async fn connect_reader(
    harness: &TestHarness,
    nodes: usize,
) -> Result<IggyClient, String> {
    let mut problems = Vec::with_capacity(nodes);
    for node in 0..nodes {
        let connect = async {
            harness
                .node(node)
                .tcp_client()
                .map_err(|error| error.to_string())?
                .with_reconnecting_root_login()
                .connect()
                .await
                .map_err(|error| error.to_string())
        };
        match timeout(CALL_TIMEOUT, connect).await {
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) => problems.push(format!("node {node}: {error}")),
            Err(_) => problems.push(format!(
                "node {node}: no connection within {CALL_TIMEOUT:?}"
            )),
        }
    }
    Err(problems.join("; "))
}

/// A node's own answer about the topic and the group.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct NodeView {
    /// `None` when the node does not know the topic.
    pub(super) partitions: Option<Vec<PartitionView>>,
    /// The history topic's partitions, `None` when the node does not know it.
    pub(super) history: Option<Vec<PartitionView>>,
    /// `(member id, partitions)`, or `None` when the node does not know the
    /// group.
    members: Option<Vec<(u32, Vec<u32>)>>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct PartitionView {
    pub(super) current_offset: u64,
    pub(super) messages_count: u64,
    segments_count: u32,
}

/// What each reader stored in each partition it reads, as the partition's
/// primary answers: `stored[partition][reader]`, in reader order.
type StoredOffsets = Vec<Vec<Option<u64>>>;

async fn stored_offsets(
    reader: &IggyClient,
    readers: &[Arc<Reader>],
    partitions: u32,
) -> Result<StoredOffsets, Failure> {
    let target = Target::new();
    let mut stored = Vec::with_capacity(partitions as usize);
    for partition in 0..partitions {
        let mut offsets = Vec::with_capacity(readers.len());
        for owner in readers.iter().filter(|owner| owner.reads(partition)) {
            let offset = call(reader.get_consumer_offset(
                &owner.consumer,
                &target.stream,
                &target.topic,
                Some(partition),
            ))
            .await?;
            offsets.push(offset.map(|offset| offset.stored_offset));
        }
        stored.push(offsets);
    }
    Ok(stored)
}

async fn node_view(client: &IggyClient) -> Result<NodeView, Failure> {
    let target = Target::new();
    let members = call(client.get_consumer_group(&target.stream, &target.topic, &target.group))
        .await?
        .map(|group| {
            let mut members: Vec<(u32, Vec<u32>)> = group
                .members
                .into_iter()
                .map(|member| {
                    let mut partitions = member.partitions;
                    partitions.sort_unstable();
                    (member.id, partitions)
                })
                .collect();
            members.sort_unstable();
            members
        });
    Ok(NodeView {
        partitions: partition_views(client, &target).await?,
        history: partition_views(client, &Target::history()).await?,
        members,
    })
}

/// A node's own answer about one topic.
async fn partition_views(
    client: &IggyClient,
    target: &Target,
) -> Result<Option<Vec<PartitionView>>, Failure> {
    let Some(topic) = call(client.get_topic(&target.stream, &target.topic)).await? else {
        return Ok(None);
    };
    let partitions = topic
        .partitions
        .into_iter()
        .map(|partition| PartitionView {
            current_offset: partition.current_offset,
            messages_count: partition.messages_count,
            segments_count: partition.segments_count,
        })
        .collect();
    Ok(Some(partitions))
}

/// Waits until the nodes reach the end state that `end_state_problems`
/// describes. Returns the first readable node's view, and whether the nodes
/// converged, so the log checks trust that view only then.
#[allow(clippy::too_many_arguments)]
pub(super) async fn wait_for_convergence(
    verifiers: &[(usize, IggyClient)],
    reader: &IggyClient,
    readers: &[Arc<Reader>],
    config: &ChaosConfig,
    started: Instant,
    violations: &mut Vec<String>,
    report: &mut Report,
) -> Convergence {
    let nodes = config.nodes;
    let deadline = Instant::now() + CONVERGENCE_TIMEOUT;
    loop {
        let mut views = Vec::with_capacity(verifiers.len());
        for (node, verifier) in verifiers {
            views.push((*node, node_view(verifier).await));
        }
        let stored = stored_offsets(reader, readers, config.partitions).await;
        let mut problems = end_state_problems(&views, &stored, readers);
        if problems.is_empty() {
            if verifiers.len() == nodes {
                println!("{} nodes converged", stamp(started));
            }
        } else if Instant::now() >= deadline {
            violations.push(format!(
                "nodes did not reach the end state within {CONVERGENCE_TIMEOUT:?}:\n{}",
                problems.join("\n")
            ));
        } else {
            sleep(CONVERGENCE_RETRY).await;
            continue;
        }
        if verifiers.len() != nodes {
            problems.push(format!(
                "only {} of {nodes} nodes have HTTP verifiers",
                verifiers.len()
            ));
        }
        for (node, view) in &views {
            report
                .record(
                    "node_view",
                    json!({
                        "node": node,
                        "view": view.as_ref().ok(),
                        "error": view.as_ref().err().map(ToString::to_string),
                    }),
                )
                .expect("write node view");
        }
        report
            .record(
                "stored_offsets",
                json!({
                    "offsets": stored.as_ref().ok(),
                    "error": stored.as_ref().err().map(ToString::to_string),
                }),
            )
            .expect("write stored offsets");
        report
            .record(
                "check",
                json!({
                    "name": "convergence",
                    "outcome": if problems.is_empty() { "passed" } else { "failed" },
                    "nodes": verifiers.len(),
                    "expected_nodes": nodes,
                    "violations": problems,
                }),
            )
            .expect("write convergence result");
        return Convergence {
            converged: problems.is_empty(),
            view: views.into_iter().find_map(|(_, view)| view.ok()),
        };
    }
}

pub(super) struct Convergence {
    pub(super) view: Option<NodeView>,
    pub(super) converged: bool,
}

/// What keeps the nodes from the end state. Every node answers the same, and
/// both topics exist. The group is empty: every member left, and the members
/// stranded on killed nodes expired. Every reader stored the end of its
/// partitions. Each partition of the main topic keeps only its active
/// segment, because every sealed one expired.
fn end_state_problems(
    views: &[(usize, Result<NodeView, Failure>)],
    stored: &Result<StoredOffsets, Failure>,
    readers: &[Arc<Reader>],
) -> Vec<String> {
    let mut problems = Vec::new();
    let mut reference: Option<(usize, &NodeView)> = None;
    for (node, view) in views {
        match (view, reference) {
            (Err(failure), _) => problems.push(format!("node {node} cannot be read: {failure}")),
            (Ok(view), None) => reference = Some((*node, view)),
            (Ok(view), Some((first, expected))) => {
                if view != expected {
                    problems.push(format!("node {node}: {view:?}, node {first}: {expected:?}"));
                }
            }
        }
    }
    let stored = match stored {
        Ok(stored) => Some(stored),
        Err(failure) => {
            problems.push(format!("the stored offsets cannot be read: {failure}"));
            None
        }
    };
    let Some((_, view)) = reference else {
        return problems;
    };
    if view.history.is_none() {
        problems.push(format!("topic {HISTORY_TOPIC_NAME} is gone"));
    }
    match &view.members {
        None => problems.push(format!("consumer group {GROUP_NAME} is gone")),
        Some(members) if !members.is_empty() => {
            problems.push(format!("the group still has members {members:?}"));
        }
        Some(_) => {}
    }
    let Some(partitions) = &view.partitions else {
        problems.push(format!("topic {TOPIC_NAME} is gone"));
        return problems;
    };
    for (partition, view) in (0u32..).zip(partitions) {
        let owners = readers.iter().filter(|reader| reader.reads(partition));
        let offsets = stored
            .and_then(|stored| stored.get(partition as usize))
            .into_iter()
            .flatten();
        for (reader, stored) in owners.zip(offsets) {
            if *stored != Some(view.current_offset) {
                problems.push(format!(
                    "partition {partition}: {} stored offset {stored:?}, the partition ends at {}",
                    reader.name, view.current_offset
                ));
            }
        }
        if view.segments_count != 1 {
            problems.push(format!(
                "partition {partition} keeps {} segments, but expiry leaves only the active one",
                view.segments_count
            ));
        }
    }
    problems
}
