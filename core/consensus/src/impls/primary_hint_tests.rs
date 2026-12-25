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

//! Which replica a partition peer choice treats as the group's primary.

use super::*;
use crate::LocalPipeline;
use crate::test_bus::NoopBus;

/// Replica 0 of five whose log was adopted in `log_view` and whose own
/// view has since moved to `view`.
fn replica(view: u32, log_view: u32) -> VsrConsensus<NoopBus> {
    let mut consensus = VsrConsensus::new(1, 0, 5, 7, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.set_view(view);
    consensus.set_log_view(log_view);
    consensus
}

#[test]
fn given_a_view_matching_log_view_when_nothing_was_observed_should_name_its_primary() {
    assert_eq!(replica(12, 12).primary_hint(), Some(2));
}

#[test]
fn given_a_view_ratcheted_past_log_view_when_nothing_was_observed_should_have_no_hint() {
    assert_eq!(replica(58, 11).primary_hint(), None);
}

#[test]
fn given_a_view_ratcheted_past_log_view_when_the_group_primary_was_heard_should_name_it() {
    let consensus = replica(58, 11);
    consensus.observe_primary(21, 1);
    assert_eq!(consensus.primary_hint(), Some(1));
}

#[test]
fn given_a_view_ratcheted_past_log_view_when_the_primary_of_log_view_was_heard_should_name_it() {
    let consensus = replica(58, 11);
    let primary = consensus.primary_index(11);
    consensus.observe_primary(11, primary);
    assert_eq!(consensus.primary_hint(), Some(primary));
}

#[test]
fn given_an_observed_primary_when_it_is_forgotten_should_fall_back_to_no_hint() {
    let consensus = replica(58, 11);
    consensus.observe_primary(21, 1);
    consensus.forget_primary(1);
    assert_eq!(consensus.primary_hint(), None);
    consensus.observe_primary(21, 1);
    assert_eq!(
        consensus.primary_hint(),
        Some(1),
        "a forgotten primary that speaks again is heard again"
    );
}

#[test]
fn given_an_observed_primary_when_another_replica_is_forgotten_should_keep_it() {
    let consensus = replica(58, 11);
    consensus.observe_primary(21, 1);
    consensus.forget_primary(2);
    assert_eq!(consensus.primary_hint(), Some(1));
}

#[test]
fn given_a_sender_that_is_not_its_view_primary_when_observed_should_ignore_it() {
    let consensus = replica(58, 11);
    consensus.observe_primary(21, 2);
    assert_eq!(consensus.primary_hint(), None);
}

#[test]
fn given_a_primary_below_log_view_when_observed_should_ignore_it() {
    let consensus = replica(58, 11);
    consensus.observe_primary(8, 3);
    assert_eq!(consensus.primary_hint(), None);
}

#[test]
fn given_an_older_view_primary_when_observed_after_a_newer_one_should_keep_the_newer() {
    let consensus = replica(58, 11);
    consensus.observe_primary(21, 1);
    consensus.observe_primary(12, 2);
    assert_eq!(consensus.primary_hint(), Some(1));
}

/// A primary that ceded at boot advertises no primary, since it serves as
/// a backup. Every other replica names the primary of its view.
#[test]
fn given_each_role_when_advertising_should_name_the_view_primary_unless_it_ceded() {
    for (replica, view, ceded, advertised) in [
        (0, 0, false, Some(0)),
        (0, 0, true, None),
        (1, 0, true, Some(0)),
        (2, 1, false, Some(1)),
    ] {
        let mut consensus = VsrConsensus::new(1, replica, 3, 7, NoopBus, LocalPipeline::new());
        consensus.set_view(view);
        if ceded {
            consensus.init_as_backup();
        } else {
            consensus.init();
        }
        assert_eq!(
            consensus.advertised_primary_node(),
            advertised,
            "replica {replica}, view {view}, ceded {ceded}"
        );
    }
}
#[test]
fn given_an_older_view_primary_when_a_newer_one_is_observed_should_name_the_newer() {
    let consensus = replica(58, 11);
    consensus.observe_primary(12, 2);
    consensus.observe_primary(21, 1);
    assert_eq!(consensus.primary_hint(), Some(1));
}

#[test]
fn given_stepped_down_or_stale_primary_when_advertising_should_return_none() {
    let consensus = VsrConsensus::new(1, 0, 3, 7, NoopBus, LocalPipeline::new());
    consensus.init();
    assert_eq!(consensus.advertised_primary_node(), Some(0));

    consensus.begin_view_probe();
    assert_eq!(consensus.status(), Status::Recovering);
    assert_eq!(
        consensus.advertised_primary_node(),
        None,
        "a stepped-down primary in Recovering must not advertise itself"
    );

    let stale = VsrConsensus::new(1, 0, 3, 7, NoopBus, LocalPipeline::new());
    stale.init();
    let newer_commit = iggy_binary_protocol::CommitEntry::new(
        7,
        0,
        1,
        5,
        1,
        iggy_binary_protocol::HeartbeatState::Busy,
        1,
        0,
    );
    let _: CommitOutcome = stale.handle_commit(&newer_commit);
    assert!(stale.has_observed_newer_view());
    assert_eq!(
        stale.advertised_primary_node(),
        None,
        "a primary that already observed a newer view must not advertise itself"
    );
}
