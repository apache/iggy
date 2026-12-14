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

#![expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]

use super::*;
use crate::test_bus::NoopBus;
use crate::{HistoryRecovery, LocalPipeline, VsrState};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};

#[test]
fn given_a_metadata_replica_when_its_history_moves_should_gate_acks_and_persistence() {
    const ADOPTED_VIEW: u32 = 2;
    let mut consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.init();
    let current = |consensus: &VsrConsensus<NoopBus, LocalPipeline>| {
        consensus.vsr_state(0, 0).history_certificate()
    };
    assert!(consensus.history_certified());
    assert!(!consensus.needs_superblock_persist());

    // Following the WAL head forces no write.
    consensus.extend_history_certificate(5, 55);
    assert_eq!(current(&consensus), Some(HistoryCertificate::new(0, 5, 55)));
    assert!(!consensus.needs_superblock_persist());
    consensus.mark_history_certificate_durable(current(&consensus));

    // An adopted view whose log is unproven: no acks, and nothing it journals
    // moves the binding.
    consensus.set_view(ADOPTED_VIEW);
    consensus.set_log_view(ADOPTED_VIEW);
    consensus.mark_superblock_durable(ADOPTED_VIEW, ADOPTED_VIEW);
    assert!(!consensus.history_certified());
    consensus.extend_history_certificate(6, 66);
    assert_eq!(current(&consensus), Some(HistoryCertificate::new(0, 5, 55)));

    // A rewrite off the bound entry: the lowered binding must be durable before
    // the entry goes.
    consensus.lower_history_certificate(5, 4, 44);
    assert_eq!(current(&consensus), Some(HistoryCertificate::new(0, 4, 44)));
    assert!(consensus.needs_superblock_persist());
    consensus.mark_history_certificate_durable(current(&consensus));
    assert!(!consensus.needs_superblock_persist());
    consensus.lower_history_certificate(6, 3, 33);
    assert_eq!(
        current(&consensus),
        Some(HistoryCertificate::new(0, 4, 44)),
        "a rewrite above the binding leaves it"
    );

    // Proven: the view is certified, and recorded before the first ack.
    consensus.certify_view_log(7, 77);
    assert!(consensus.history_certified());
    assert!(consensus.needs_superblock_persist());
    consensus.mark_history_certificate_durable(current(&consensus));
    consensus.extend_history_certificate(8, 88);
    assert_eq!(
        current(&consensus),
        Some(HistoryCertificate::new(ADOPTED_VIEW, 8, 88))
    );
    assert!(!consensus.needs_superblock_persist());
}

#[test]
fn given_a_restart_with_an_unproven_wal_when_restored_should_fence_it_and_stay_out_of_elections() {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.init_as_backup();
    let legacy = VsrState {
        cluster: 1,
        replica_id: 0,
        replica_count: 3,
        view: 4,
        log_view: 4,
        commit_max: 0,
        checkpoint_op: 0,
        checkpoint_checksum: 0,
        offset_frontier: 0,
        offset_reserved: 0,
        adopted_view: None,
        storage_recovering: false,
        configuration: None,
    };
    consensus.restore_history(HistoryRecovery::Unproven, (9, 99), Some(&legacy));
    assert!(consensus.view_log_unproven());
    assert!(!consensus.view_log_entry_proven(consensus.commit_min() + 1));
    assert!(!consensus.history_certified());
    assert!(!consensus.needs_superblock_persist());
    assert!(
        !consensus.recovery_election_allowed(),
        "an unanswered probe must not let an unproven log vote"
    );

    consensus.certify_view_log(9, 99);
    assert!(consensus.history_certified());
    assert!(consensus.recovery_election_allowed());
}

#[test]
fn given_a_partition_group_when_recording_should_keep_its_offset_words() {
    let group = IggyNamespace::new(0, 0, 0).inner();
    let mut consensus = VsrConsensus::new(1, 0, 3, group, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.set_view(1);
    consensus.set_log_view(1);
    assert!(consensus.history_certified());
    let state = consensus.vsr_state(0, 0);
    assert_eq!((state.offset_frontier, state.offset_reserved), (0, 0));
}
/// The binding moves only forward: the head it already binds keeps its
/// checksum, which only a rewrite may lower.
#[test]
fn given_a_certificate_at_the_head_when_extended_to_the_same_op_should_keep_its_checksum() {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.extend_history_certificate(5, 55);

    consensus.extend_history_certificate(5, 66);

    assert_eq!(
        consensus.history_certificate(),
        Some(HistoryCertificate::new(0, 5, 55))
    );
}
