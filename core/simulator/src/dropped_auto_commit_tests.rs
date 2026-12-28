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

//! An auto-commit poll moves the consumer's offset on its primary before the
//! offset commit replicates. A view change can drop that commit, and the group
//! can then commit a lower offset for the same consumer. When the old primary
//! leads again, it must serve the committed offset, or a `Next` poll skips the
//! messages in between.

use crate::Simulator;
use crate::partition_repair_driver_tests::{group_state, sized_cluster, step_until_true};
use crate::stale_prepare_commit_tests::{isolate, poll_once, primary_of};
use crate::tests::commit_sends_everywhere;
use crate::unservable_op_view_change_tests::namespace;
use consensus::{PartitionsHandle, Status};
use iggy_common::{ConsumerKind, IggyError, PollingStrategy};
use partitions::{PollingArgs, PollingConsumer};

const SEED: u64 = 0x0FF5_E701;
const REPLICAS: u8 = 3;
/// Leads view 0, serves two polls that never commit, and leads again at the end.
const OLD_PRIMARY: u8 = 0;
const CONSUMER: u32 = 42;
const SENDS: usize = 3;
const STEPS: u32 = 20_000;

#[test]
fn given_an_auto_commit_that_a_view_change_dropped_when_the_old_primary_leads_again_should_serve_the_committed_offset()
 {
    let namespace = namespace();
    let (mut sim, client) = sized_cluster(SEED, REPLICAS, 1);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    sim.discover_partition_contexts(&client);
    commit_sends_everywhere(&mut sim, &client, namespace, SENDS);

    // Cut off before it notices, the old primary still serves both polls, and
    // neither offset commit reaches a quorum.
    isolate(&mut sim, OLD_PRIMARY, true);
    assert_eq!(poll_next(&mut sim, OLD_PRIMARY), Ok(vec![0]));
    assert_eq!(poll_next(&mut sim, OLD_PRIMARY), Ok(vec![1]));
    step_until(&mut sim, "the other replicas elected a view", |sim| {
        (1..REPLICAS).any(|replica| {
            let (status, view, ..) = group_state(sim, replica, namespace);
            status == Status::Normal
                && view > 0
                && primary_of(sim, replica, namespace, view) == replica
        })
    });

    isolate(&mut sim, OLD_PRIMARY, false);
    step_until(&mut sim, "the old primary follows a new view", |sim| {
        followed(sim, OLD_PRIMARY).is_some()
    });
    let primary = followed(&sim, OLD_PRIMARY).expect("checked above");
    assert_eq!(poll_next(&mut sim, primary), Ok(vec![0]));
    step_until(&mut sim, "every replica committed offset 0", |sim| {
        (0..REPLICAS).all(|replica| committed_offset(sim, replica) == Some(0))
    });

    lead_again(&mut sim, OLD_PRIMARY);
    assert_eq!(served_offset(&sim, OLD_PRIMARY), Some(0));
    assert_eq!(poll_next(&mut sim, OLD_PRIMARY), Ok(vec![1]));
}

fn consumer() -> PollingConsumer {
    PollingConsumer::Consumer(CONSUMER as usize, 0)
}

/// Offsets that one auto-commit `Next` poll of a single message returns.
fn poll_next(sim: &mut Simulator, replica: u8) -> Result<Vec<u64>, IggyError> {
    let args = PollingArgs::new(PollingStrategy::next(), 1, true);
    let messages = poll_once(sim, replica, namespace(), consumer(), &args)?;
    Ok(messages.into_iter().map(|(offset, _)| offset).collect())
}

/// The offset that a `GetConsumerOffset` on `replica` reads.
fn served_offset(sim: &Simulator, replica: u8) -> Option<u64> {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace())
        .plane
        .partitions()
        .consumer_offset_read(&namespace(), consumer())
        .and_then(|(stored, _)| stored)
}

fn committed_offset(sim: &Simulator, replica: u8) -> Option<u64> {
    let shard = sim.replicas[usize::from(replica)].partition_shard(namespace());
    let partition = shard.plane.partitions().peek_by_ns(&namespace())?;
    partition
        .retained_consumer_offsets(ConsumerKind::Consumer)
        .into_iter()
        .find_map(|(id, offset)| (id == CONSUMER).then_some(offset))
}

/// The primary of the view that `replica` follows as a normal backup.
fn followed(sim: &Simulator, replica: u8) -> Option<u8> {
    let (status, view, ..) = group_state(sim, replica, namespace());
    let primary = primary_of(sim, replica, namespace(), view);
    (status == Status::Normal && primary != replica).then_some(primary)
}

/// Cut off each primary in turn until `replica` leads a view and serves reads.
fn lead_again(sim: &mut Simulator, replica: u8) {
    while let Some(primary) = followed(sim, replica) {
        let (_, view, ..) = group_state(sim, replica, namespace());
        isolate(sim, primary, true);
        step_until(sim, "a view without the cut-off primary", |sim| {
            let (status, next, ..) = group_state(sim, replica, namespace());
            status == Status::Normal && next > view
        });
        isolate(sim, primary, false);
    }
    step_until(sim, "the old primary applied its view start", |sim| {
        let shard = sim.replicas[usize::from(replica)].partition_shard(namespace());
        shard
            .plane
            .partitions()
            .peek_by_ns(&namespace())
            .is_some_and(|partition| partition.consensus().applied_view_start())
    });
}

fn step_until(sim: &mut Simulator, what: &str, done: impl Fn(&Simulator) -> bool) {
    assert!(
        step_until_true(sim, STEPS, done),
        "never reached: {what}: {:?}",
        (0..REPLICAS)
            .map(|replica| group_state(sim, replica, namespace()))
            .collect::<Vec<_>>()
    );
}
