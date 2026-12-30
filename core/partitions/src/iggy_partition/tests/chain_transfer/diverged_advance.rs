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

use super::super::floor_eviction::apply;
use super::*;

/// A committed advance that the sender's own segment contradicts. The
/// receiver takes the sender's bytes, so it holds the same contradiction,
/// and keeps it across a restart.
#[compio::test]
async fn given_a_diverged_advance_when_its_chain_is_installed_should_carry_the_divergence() {
    let (directory, origin) = Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let mut origin = Box::new(origin);
    let other_bytes = AdvanceTieredFloor {
        hash: [9; 32],
        ..Box::pin(advance_over(directory.path(), (0, 1))).await
    };
    Box::pin(apply(&mut origin, RECEIVER_OPS, other_bytes)).await;
    assert_eq!(origin.tiered_divergences(), [1]);

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert!(
        offered_chain(&offer)
            .records
            .contains(&ChainRecord::Advanced(AdvanceTieredFloor {
                start: 1,
                ..other_bytes
            })),
        "{:?}",
        offered_chain(&offer).records
    );
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    receiver.register_builtin_state_machines().unwrap();
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert_eq!(receiver.tiered_divergences(), [1]);
    drop(receiver);

    let rebooted = Box::pin(reboot(&config)).await;
    assert_eq!(rebooted.tiered_divergences(), [1]);
}
