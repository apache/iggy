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

use super::{JoinMode, ViewRestore, VsrConsensus, fresh_group_start};
use crate::LocalPipeline;
use crate::test_bus::NoopBus;
use server_common::sharding::METADATA_GROUP;

const CREATED_VIEW: u32 = 4;

/// Fresh replicas must agree on the committed assignment's initial view,
/// including a chosen view above zero, before the group starts serving.
#[test]
fn given_a_fresh_group_when_created_after_an_election_should_seed_the_creation_view() {
    let start = fresh_group_start(false, None, CREATED_VIEW);
    assert_eq!(start.join, JoinMode::Init);
    assert_eq!(start.seed_view, Some(CREATED_VIEW));
    assert_eq!(start.view_fallback, None);
}

/// A durable record outranks the seed: it is what this replica actually
/// promised, and the seed only describes where the group began.
#[test]
fn given_a_durable_record_when_seeding_should_prefer_the_record() {
    let start = fresh_group_start(false, Some((7, 7)), CREATED_VIEW);
    assert_eq!(start.seed_view, None);
    assert_eq!(start.view_fallback, Some(CREATED_VIEW));
}

/// A probing backup must sit at or below the group's real view for the
/// primary's `StartView` to move it forward. Seeded above it, the reply
/// reads as stale and the replica never rejoins.
#[test]
fn given_a_prior_life_when_seeding_should_probe_at_the_creation_floor() {
    let start = fresh_group_start(true, None, CREATED_VIEW);
    assert!(matches!(start.join, JoinMode::ProbeAsBackup { .. }));
    assert_eq!(start.seed_view, None);
    assert_eq!(start.view_fallback, Some(CREATED_VIEW));
}

/// The floor certifies no log, so it raises only a record that certifies
/// none either, and a raised view is never marked durable.
#[test]
fn given_each_restore_source_when_restoring_view_should_follow_the_ladder() {
    const FLOOR: Option<u32> = Some(CREATED_VIEW);
    for (durable_view, view_fallback, seed_view, expected, needs_persist) in [
        (Some((1, 0)), FLOOR, None, (CREATED_VIEW, 0), true),
        (Some((7, 0)), FLOOR, None, (7, 0), false),
        (Some((1, 1)), FLOOR, None, (1, 1), false),
        (None, FLOOR, None, (CREATED_VIEW, 0), true),
        (None, None, FLOOR, (CREATED_VIEW, CREATED_VIEW), true),
    ] {
        let mut consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
        consensus.restore_view(ViewRestore {
            durable_view,
            view_fallback,
            seed_view,
        });
        assert_eq!(
            (consensus.view(), consensus.log_view()),
            expected,
            "durable {durable_view:?}, floor {view_fallback:?}, seed {seed_view:?}"
        );
        assert_eq!(
            consensus.needs_superblock_persist(),
            needs_persist,
            "durable {durable_view:?}, floor {view_fallback:?}, seed {seed_view:?}"
        );
    }
}
