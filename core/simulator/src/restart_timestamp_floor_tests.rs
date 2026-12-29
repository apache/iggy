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

//! A restarted primary never stamps a send below the log it recovered from disk.

use crate::Simulator;
use crate::client::SimClient;
use crate::partition_repair_driver_tests::{sized_cluster, step_until_true};
use crate::unservable_op_view_change_tests::namespace;
use bytes::Bytes;
use consensus::{PartitionsHandle, Status};
use iggy_binary_protocol::{Operation, ReplyHeader};

const SEED: u64 = 0x7153_F100;
const SOLO: u8 = 0;
/// An NTP step back across the restart.
const CLOCK_STEP_BACK_MICROS: i64 = -60_000_000;
const STEPS: u32 = 20_000;

#[test]
fn given_a_solo_partition_when_its_clock_steps_back_across_a_restart_should_stamp_the_next_send_above_the_last()
 {
    let namespace = namespace();
    let (mut sim, client) = sized_cluster(SEED, 1, 1);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let before = send(&mut sim, &client, "before");

    sim.replica_crash(SOLO);
    sim.set_clock_skew_micros(CLOCK_STEP_BACK_MICROS);
    sim.replica_restart(SOLO);
    assert!(
        step_until_true(&mut sim, STEPS, |sim| {
            sim.replicas[usize::from(SOLO)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .peek_by_ns(&namespace)
                .is_some_and(|partition| partition.consensus().status() == Status::Normal)
        }),
        "the partition never served again"
    );
    let after = send(&mut sim, &client, "after");

    assert_eq!(
        after.op,
        before.op + 1,
        "the first send must survive the restart"
    );
    assert!(
        after.timestamp > before.timestamp,
        "the send after the restart went back in time: {} then {}",
        before.timestamp,
        after.timestamp
    );
}

fn send(sim: &mut Simulator, client: &SimClient, payload: &'static str) -> ReplyHeader {
    sim.discover_partition_contexts(client);
    let request = client.send_messages(namespace(), &[Bytes::from_static(payload.as_bytes())]);
    let reply = sim.await_setup_reply(
        client,
        SOLO,
        &request.into_generic(),
        Operation::SendMessages,
        payload,
    );
    assert!(
        reply.header().has_committed_result(),
        "{payload} did not commit: {:?}",
        reply.header()
    );
    *reply.header()
}
