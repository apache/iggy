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

/// Boot hands the server where the gap before the first segment starts, so
/// a chain that records no trim point can still account for a front that
/// starts after a gap, see [`crate::untrimmed_front`].
#[compio::test]
async fn given_a_first_segment_above_a_gap_when_the_partition_boots_should_return_where_the_gap_starts()
 {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];

    let whole = Box::pin(boot_after(&batches, |_| {})).await.unwrap();
    let lost_first = Box::pin(boot_after(&batches, |config| {
        let (stream, topic, partition) = NAMESPACE;
        std::fs::remove_file(config.get_messages_path(stream, topic, partition, 0)).unwrap();
        std::fs::remove_file(config.get_index_path(stream, topic, partition, 0)).unwrap();
    }))
    .await
    .unwrap();

    assert_eq!((whole.front, whole.front_gap_start), (Some(0), None));
    assert_eq!(
        (lost_first.front, lost_first.front_gap_start),
        (Some(40), Some(3))
    );
}

/// A linked log that starts above a gap has no chain until its topic tiers
/// and the tiering lane writes one, so a replica that restarts in between
/// finds a front above zero and no chain. Where boot says the gap starts
/// tells that front from one that lost segments, so the copy is not refused
/// for a state transfer that no other replica could serve either.
#[compio::test]
async fn given_a_first_segment_above_a_gap_and_no_chain_when_its_loss_is_decided_should_open_a_fresh_chain()
 {
    let batches = [origin_batch(40, 2), origin_batch(42, 1)];

    let booted = Box::pin(boot_after(&batches, |_| {})).await.unwrap();

    assert_eq!(booted.front, Some(40));
    let local = crate::LocalFront {
        front: booted.front,
        watermark: None,
        floor: None,
        consumer_barrier: crate::ConsumerBarrier::None,
        stems_without_log: &booted.stems_without_log,
        replica_count: 3,
        front_gap_start: booted.front_gap_start,
    };
    assert_eq!(crate::chain_loss(&local), crate::ChainLoss::Fresh);
}
