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

//! An empty tiered partition that installs what a recovery took of a
//! `geo_link` partition: the store's segments and the tail a peer held.

use super::linked_append::origin_batch;
use super::linked_gap_files::{linked_primary_on_disk, poll_from};
use super::linked_gap_tiered::{LOCAL, REMOTE, bounds_and_flags, locations, tiered_origin};
use super::remote_poll::{attach, layout};
use super::segment_chain::PREFIX;
use super::*;
use crate::link_recovery::{LinkRecoveryPlan, walk_stored_segments};
use crate::segment_chain::object_prefix;
use iggy_common::PollingStrategy;
use iggy_object_store::MemoryStore;

#[compio::test]
async fn given_stored_segments_and_a_tail_when_an_empty_partition_installs_the_plan_should_read_the_whole_log_and_go_on_after_it()
 {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (_, origin) = Box::pin(tiered_origin(origin_root.path(), &store, 2)).await;
    drop(origin);
    let walk = Box::pin(walk_stored_segments(&*store, &layout(), PREFIX))
        .await
        .unwrap();
    assert_eq!(walk.end(), 202);
    assert_eq!(walk.stopped_at, None);

    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);
    partition.register_builtin_state_machines().unwrap();
    attach(&mut partition, store.clone());
    assert_eq!(
        object_prefix(partition.namespace(), partition.created_revision()),
        PREFIX
    );
    let mut tail = origin_batch(202, 3);
    tail.extend_from_slice(&origin_batch(205, 2));
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: 0x0a0a,
        prefix: PREFIX,
        segments: walk.segments,
        tail,
    };
    assert_eq!(
        LinkRecoveryPlan::decode(&plan.encode().unwrap()),
        Ok(plan.clone())
    );

    Box::pin(partition.install_link_recovery_plan(&config, &plan))
        .await
        .unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(
        bounds_and_flags(&partition),
        [(100, 104, true), (200, 201, true), (202, 206, false)]
    );
    assert_eq!(locations(&partition), [REMOTE, REMOTE, LOCAL]);
    assert_eq!(partition.tiered_floor(), Some(201));
    assert_eq!(partition.offset.load(Ordering::Acquire), 206);
    assert_eq!(
        poll_from(&mut partition, PollingStrategy::offset(0)).await,
        (Some(206), 12)
    );
    assert_eq!(
        poll_from(&mut partition, PollingStrategy::offset(204)).await,
        (Some(206), 3)
    );
}

#[compio::test]
async fn given_a_plan_of_another_partition_when_installed_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: 0x0a0a,
        prefix: iggy_object_store::ObjectPrefix {
            partition_id: PREFIX.partition_id + 1,
            ..PREFIX
        },
        segments: Vec::new(),
        tail: origin_batch(0, 1),
    };

    let refused = Box::pin(partition.install_link_recovery_plan(&config, &plan)).await;

    assert!(matches!(
        refused,
        Err(crate::origin_recovery::RecoveryInstallError::OtherPartition { .. })
    ));
}

fn tail_plan(tail: Vec<u8>) -> LinkRecoveryPlan {
    LinkRecoveryPlan {
        retired_cluster_uid: 0x0a0a,
        prefix: PREFIX,
        segments: Vec::new(),
        tail,
    }
}

#[test]
fn given_a_tail_of_batches_when_cut_into_segments_should_cut_only_between_batches() {
    let batches = [origin_batch(0, 2), origin_batch(2, 1), origin_batch(3, 4)];
    let tail = batches.concat();
    let plan = tail_plan(tail.clone());
    let two = batches[0].len() + batches[1].len();

    let cut = plan.tail_segments(two as u64).unwrap();

    assert_eq!(cut, [(0, &tail[..two]), (3, &tail[two..])]);
    assert_eq!(plan.tail_segments(1).unwrap().len(), 3);
    assert_eq!(
        plan.tail_segments(u64::MAX).unwrap(),
        [(0, tail.as_slice())]
    );
    assert_eq!(plan.cutover(), 7);
}

#[test]
fn given_a_tail_that_does_not_continue_the_log_when_encoding_should_refuse_the_plan() {
    let mut linked = origin_batch(0, 1);
    iggy_binary_protocol::linked::mark_linked(
        &mut linked,
        iggy_binary_protocol::linked::LinkedStart::Next,
    );
    let mut changed = origin_batch(0, 1);
    let last = changed.len() - 1;
    changed[last] ^= 1;
    for (case, tail) in [
        ("above the store's end", origin_batch(1, 1)),
        (
            "a gap between batches",
            [origin_batch(0, 1), origin_batch(2, 1)].concat(),
        ),
        ("a linked batch", linked),
        ("a changed byte", changed),
        ("a cut batch", origin_batch(0, 2)[..300].to_vec()),
    ] {
        assert!(
            matches!(
                tail_plan(tail).encode(),
                Err(crate::link_recovery::LinkRecoveryPlanError::Tail { .. })
            ),
            "{case}"
        );
    }
    let mut of_another = tail_plan(origin_batch(0, 1));
    of_another.prefix.partition_id += 1;
    assert!(matches!(
        of_another.encode(),
        Err(crate::link_recovery::LinkRecoveryPlanError::Tail { .. })
    ));
}
