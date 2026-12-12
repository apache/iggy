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

//! The deterministic simulator is this repo's strongest correctness tool and
//! it is hard-asserted out of the feature this PR adds: `init_partition`
//! (`core/shard/src/partition_targets.rs`) panics for any topic whose durability
//! or consumer-offset durability is persisted. So `PrepareOk` gating, log-view
//! certification, commit ordering and quorum durability have no fault
//! coverage at any granularity.

use super::*;

#[test]
fn given_the_cluster_simulator_when_seeding_a_topic_then_a_persisted_policy_should_be_expressible()
{
    let replica_count = 3u8;
    let client: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(replica_count as usize, [client].into_iter(), network_opts);
    for _ in 0..100 {
        sim.step();
    }

    let namespace = IggyNamespace::new(1, 1, 0);
    sim.seed_stream_topic_partition(namespace);

    let options = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or_default(|topic| {
                    iggy_common::TopicRuntimeOptions::from_resource_options(&topic.options)
                })
        });

    assert!(
        options.durability.is_persisted() && options.consumer_offset_durability.is_persisted(),
        "ideal storage must support the durable retry policy for messages and offsets"
    );
}
