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

//! The client of the upgrade schedules pings every voter and joins its
//! group again after it binds a new session, as an SDK does. A group member
//! that stays silent or crashes loses its session and its partitions. A new
//! client pings before login, as the SDK does, and every voter answers it.

use std::collections::BTreeSet;

use iggy_binary_protocol::{AckLevel, KIND_CONSUMER_GROUP, ReplyHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use super::{
    CLIENT, Cluster, GROUP, NODES, Patience, REPLY_STEPS, SETTLE_STEPS, SHELL_SHARDS, STREAM,
    TOPIC, Topology, Violation, live_partition_primary, step_until,
};
use crate::Simulator;
use crate::client::SimClient;
use crate::packet::{PacketSimulatorOptions, ProcessId};

/// Steps between the pings of a shell client: the SDK pings every 5 s, and a
/// step is 10 ms.
pub(super) const HEARTBEAT_STEPS: u64 = 500;
/// The most times one group store is sent. A repeat needs a session that ended
/// while the store was in flight.
const GROUP_STORE_ATTEMPTS: usize = 8;

const PINGING_SEED: u64 = 0x5EED_097B;
const SILENT_SEED: u64 = 0x5EED_097C;
const CRASHED_SEED: u64 = 0x5EED_097F;
const REJOIN_SEED: u64 = 0x5EED_097D;
/// Steps of silence past the 36 s session timeout, the 30 s period of the
/// heartbeat verifier and the deadlines of the group liveness reports.
const IDLE_STEPS: usize = 12_000;
const NEW_CLIENT_SEED: u64 = 0x5EED_097E;

#[test]
fn given_a_new_client_when_it_pings_every_voter_before_login_should_get_an_answer_from_each() {
    let mut sim = new_client_cluster();
    let ping = SimClient::new(CLIENT).ping();
    for node in 0..NODES {
        sim.submit_request(CLIENT, node, ping.deep_copy().into_generic());
    }

    let mut answered = BTreeSet::new();
    for _ in 0..SETTLE_STEPS {
        for (node, reply) in sim.step_with_senders() {
            // A direct reply carries the session in `op`, and a ping before
            // login has none.
            let header = reply.header();
            assert_eq!(
                (header.status, header.op, header.request),
                (0, 0, 0),
                "node {node} refused a ping before login"
            );
            answered.insert(node);
        }
        if answered.len() == usize::from(NODES) {
            break;
        }
    }
    assert_eq!(
        answered.len(),
        usize::from(NODES),
        "only {answered:?} answered"
    );
}

#[test]
fn given_a_ping_period_past_the_last_tick_when_stepping_should_send_no_ping() {
    let mut sim = new_client_cluster();
    // At tick 0 the next deadline still fits.
    sim.step();
    sim.start_client_heartbeats(&SimClient::new(CLIENT), u64::MAX);
    for _ in 0..REPLY_STEPS {
        assert!(sim.step().is_empty(), "a voter answered an early ping");
    }
}

#[test]
fn given_a_pinging_group_member_when_it_idles_past_the_session_timeout_should_keep_its_partitions()
{
    let (mut cluster, group_id, session) = idle_group_member(PINGING_SEED, Idle::Pinging);
    let namespaces = cluster.persisted_namespaces();
    assert!(
        owned_by(&cluster.sim, &namespaces, group_id, session),
        "could not verify that the pinging member owns every partition: {}",
        cluster.describe()
    );
    assert!(
        cluster.sim.take_evictions().is_empty(),
        "a pinging member was evicted while it idled: {}",
        cluster.describe()
    );
    cluster
        .store_offset(namespaces[0], KIND_CONSUMER_GROUP, None)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    assert_eq!(cluster.counts.session_changes, 0, "{}", cluster.describe());
    cluster
        .check_every_node()
        .unwrap_or_else(|violation| cluster.fail(&violation));
}

#[test]
fn given_a_silent_group_member_when_it_idles_past_the_session_timeout_should_lose_its_partitions() {
    let (cluster, group_id, session) = idle_group_member(SILENT_SEED, Idle::Silent);
    let namespaces = cluster.persisted_namespaces();
    assert_released(&cluster, &namespaces, group_id, session);
}

#[test]
fn given_a_crashed_group_member_when_it_idles_past_the_session_timeout_should_lose_its_partitions()
{
    let (cluster, group_id, session) = idle_group_member(CRASHED_SEED, Idle::Crashed);
    let namespaces = cluster.persisted_namespaces();
    assert_released(&cluster, &namespaces, group_id, session);
}

#[test]
fn given_an_ended_session_when_storing_a_group_offset_should_join_again_and_store() {
    let (mut cluster, group_id, session) = idle_group_member(REJOIN_SEED, Idle::Silent);
    let namespaces = cluster.persisted_namespaces();
    assert_released(&cluster, &namespaces, group_id, session);
    // An evicted SDK logs in again before its next request.
    cluster.connected = None;
    cluster
        .store_offset(namespaces[0], KIND_CONSUMER_GROUP, None)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let describe = cluster.describe();
    assert_eq!(cluster.counts.session_changes, 1, "{describe}");
    assert_eq!(cluster.counts.group_rejoins, 1, "{describe}");
    assert!(
        owned_by(
            &cluster.sim,
            &namespaces,
            group_id,
            cluster.client.session_id()
        ),
        "could not verify that the new session owns every partition: {describe}"
    );
    cluster
        .check_every_node()
        .unwrap_or_else(|violation| cluster.fail(&violation));
}

/// A shell cluster whose only client did not log in.
fn new_client_cluster() -> Simulator {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let network = PacketSimulatorOptions {
        node_count: NODES,
        client_count: 1,
        seed: NEW_CLIENT_SEED,
        ..PacketSimulatorOptions::default()
    };
    Simulator::with_shards_shell(
        usize::from(NODES),
        SHELL_SHARDS,
        std::iter::once(CLIENT),
        network,
    )
}

/// What a group member that sends no request still does.
#[derive(Debug, Clone, Copy)]
enum Idle {
    Pinging,
    Silent,
    /// Its process is down, but nothing stopped its pings in the simulator.
    Crashed,
}

/// A shell cluster whose client joined the group and then sent no request
/// for [`IDLE_STEPS`]. Returns the cluster, the group and the session that
/// joined it.
fn idle_group_member(seed: u64, idle: Idle) -> (Cluster, u64, u64) {
    let mut cluster = Cluster::build(seed, Patience::Settle, Topology::Shell);
    match idle {
        Idle::Pinging => {}
        Idle::Silent => cluster.sim.stop_client_heartbeats(CLIENT),
        Idle::Crashed => cluster
            .sim
            .network
            .process_disable(ProcessId::Client(CLIENT)),
    }
    let group_id = cluster
        .ledger
        .group_id
        .expect("the shell cluster joined the group");
    let session = cluster.client.session_id();
    // The setup can see refusals from voters that do not lead, so only the
    // evictions of the idle period count.
    let setup = cluster.sim.take_evictions().len();
    cluster.trace(format!("{setup} evictions during the setup"));
    for _ in 0..IDLE_STEPS {
        cluster.sim.step();
    }
    cluster.trace(format!("idle for {IDLE_STEPS} steps: {idle:?}"));
    (cluster, group_id, session)
}

/// Fail unless every partition of `namespaces` has a live primary, and none
/// of those primaries still installs the expired `session` as the owner.
fn assert_released(cluster: &Cluster, namespaces: &[IggyNamespace], group_id: u64, session: u64) {
    for namespace in namespaces {
        let primary = live_partition_primary(&cluster.sim, *namespace)
            .unwrap_or_else(|| panic!("{namespace:?} has no live primary: {}", cluster.describe()));
        let owner = cluster
            .sim
            .installed_group_owner(usize::from(primary), *namespace, group_id);
        assert!(
            owner.is_none_or(|owner| owner.client_id != CLIENT || owner.session != session),
            "{namespace:?} still belongs to the expired session {session}: {owner:?}, {}",
            cluster.describe()
        );
    }
}

impl Cluster {
    /// Renew the pings and ask for a group rejoin if the client bound a
    /// session other than `previous`. The old session ended, and its group
    /// membership ended with it.
    pub(super) fn note_session_change(&mut self, previous: u64) {
        if self.client.session_id() == previous {
            return;
        }
        self.counts.session_changes += 1;
        self.group_rejoin_due = self.ledger.group_id.is_some();
        self.sim
            .start_client_heartbeats(&self.client, HEARTBEAT_STEPS);
    }

    /// Join the group again after the client bound a new session, as the
    /// group consumer of the SDK does, and wait until every partition installed
    /// that session as its owner.
    pub(super) fn rejoin_group(&mut self) -> Result<(), Violation> {
        let Some(group_id) = self.ledger.group_id else {
            self.group_rejoin_due = false;
            return Ok(());
        };
        let request = self.client.join_consumer_group(STREAM, TOPIC, GROUP);
        self.metadata_write("group rejoin", &request)?;
        let session = self.client.session_id();
        let namespaces = self.persisted_namespaces();
        let installed = |sim: &Simulator| owned_by(sim, &namespaces, group_id, session);
        if !step_until(&mut self.sim, SETTLE_STEPS, installed) {
            return Err(Violation::NotCaughtUp {
                detail: format!(
                    "could not verify that session {session} owns every partition: {}",
                    self.describe()
                ),
            });
        }
        self.group_rejoin_due = false;
        self.counts.group_rejoins += 1;
        self.trace(format!("joined the group again in session {session}"));
        self.note_owners()
    }

    /// Send one explicit store of `offset` for `consumer`. Returns the request
    /// and its reply.
    ///
    /// A session that changes while a group store is in flight owns no
    /// partition yet, so the store joins the group again and repeats. The last
    /// of [`GROUP_STORE_ATTEMPTS`] returns the refusal.
    pub(super) fn submit_store(
        &mut self,
        namespace: IggyNamespace,
        kind: u8,
        consumer: u32,
        offset: u64,
    ) -> Result<(Message<RoutedRequestHeader>, Message<ReplyHeader>), Violation> {
        let not_owned = IggyError::ConsumerGroupPartitionNotOwned(0, 0).as_code();
        let mut attempt = 1;
        loop {
            if kind == KIND_CONSUMER_GROUP && self.group_rejoin_due {
                self.rejoin_group()?;
            }
            self.sim.discover_partition_contexts(&self.client);
            if kind == KIND_CONSUMER_GROUP {
                self.stamp_owner_generation(namespace);
            }
            let request = self.client.store_consumer_offset(
                namespace,
                kind,
                consumer,
                offset,
                AckLevel::Quorum,
            );
            self.sim.discover_partition_contexts(&self.client);
            let reply = self.submit(Some(namespace), &request, "offset store")?;
            let rejoin = kind == KIND_CONSUMER_GROUP
                && self.group_rejoin_due
                && reply.header().status == not_owned;
            if !rejoin || attempt == GROUP_STORE_ATTEMPTS {
                return Ok((request, reply));
            }
            attempt += 1;
        }
    }
}

/// Whether every partition of `namespaces` installed the client's `session`
/// as the owner for `group_id` on its live primary.
fn owned_by(sim: &Simulator, namespaces: &[IggyNamespace], group_id: u64, session: u64) -> bool {
    namespaces.iter().all(|namespace| {
        live_partition_primary(sim, *namespace)
            .and_then(|primary| {
                sim.installed_group_owner(usize::from(primary), *namespace, group_id)
            })
            .is_some_and(|owner| owner.client_id == CLIENT && owner.session == session)
    })
}
