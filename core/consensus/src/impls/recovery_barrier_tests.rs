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

//! The gate holding a restarted replica's reads and writes until the recovered
//! WAL suffix re-commits. Boot arms it at the recovered head; only a view that
//! settles that suffix's fate may move it, and only downward.

use super::*;
use crate::test_bus::{NoopBus, make_start_view};
use crate::{HistoryRecovery, LocalPipeline, ViewChangeReason};
use iggy_binary_protocol::DoViewChangeHeader;
use server_common::sharding::METADATA_GROUP;

/// Recovered at head 120, proven committed only through 100, in view 7.
fn recovered_with_gated_suffix() -> VsrConsensus<NoopBus, LocalPipeline> {
    let mut consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.set_view(7);
    consensus.set_log_view(7);
    consensus.sequencer().set_sequence(120);
    consensus.restore_commit_state(100, 100);
    consensus.set_recovery_barrier(120);
    consensus
}

/// The `commit_max >= recovery_barrier` clause of `is_caught_up_primary`, read
/// directly so these tests need not satisfy the primary/status clauses.
fn write_gate_open<B: MessageBus, P>(consensus: &VsrConsensus<B, P>) -> bool
where
    P: Pipeline<Entry = PipelineEntry>,
{
    consensus.commit_max() >= consensus.recovery_barrier()
}

/// The wedge `redecide_recovery_barrier` exists for: a view change discards the
/// recovered suffix, the replica later wins an election, and a barrier pinned
/// to a head that no longer exists shuts admission.
#[test]
fn given_a_discarded_suffix_when_adopting_a_view_should_lower_the_barrier() {
    let consensus = recovered_with_gated_suffix();

    // The view's head is 105: 106..=120 committed nowhere, so the view drops
    // them and nothing re-prepares them.
    assert!(
        !consensus
            .handle_start_view(
                PlaneKind::Metadata,
                make_start_view(7, 105, 105, 1, 0).header(),
                &[]
            )
            .is_empty(),
        "the StartView at the commit floor must be adopted"
    );
    assert_eq!(
        consensus.recovery_barrier(),
        105,
        "the adopted head settled the suffix's fate, so the barrier must fall to \
         it rather than latch at a head the view discarded"
    );
    assert!(
        write_gate_open(&consensus),
        "a barrier the adopted commit point covers must stop gating admission"
    );
    assert!(
        consensus.commit_min() < consensus.recovery_barrier(),
        "adoption raises commit_max before applying, so the local read gate \
         (which reads commit_min) must still hold"
    );
}

/// The other half: lowering the barrier to the adopted head must not read as
/// clearing it while the suffix survives.
#[test]
fn given_a_surviving_suffix_when_adopting_a_view_should_keep_the_barrier() {
    let consensus = recovered_with_gated_suffix();

    // Head 120, commit still 100: 101..=120 re-replicate under the new view.
    assert!(
        !consensus
            .handle_start_view(
                PlaneKind::Metadata,
                make_start_view(7, 120, 100, 1, 0).header(),
                &[]
            )
            .is_empty(),
        "the StartView carrying the surviving suffix must be adopted"
    );
    assert_eq!(
        consensus.recovery_barrier(),
        120,
        "a suffix the view kept is still unproven, so its gate must stand"
    );
    assert!(
        !write_gate_open(&consensus),
        "an unproven suffix must keep admission shut"
    );
}

#[test]
fn given_no_recovered_suffix_when_redeciding_should_stay_disarmed() {
    // Nothing gated, so no view change may invent a gate.
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.redecide_recovery_barrier(9);
    assert_eq!(consensus.recovery_barrier(), 0);
}

/// Zero is disarmed, not met: `barrier_state` skips the `commit_min` comparison
/// on it, so writing it opens the HTTP read gate over the window the barrier
/// holds.
#[test]
fn given_a_zero_head_when_redeciding_should_leave_the_barrier_armed() {
    let consensus = recovered_with_gated_suffix();
    consensus.redecide_recovery_barrier(0);
    assert_eq!(
        consensus.recovery_barrier(),
        120,
        "a zero head must not disarm the gate"
    );
}

/// A view that kept no op of the recovered suffix while nothing is committed
/// must not keep the barrier armed: the replica could never admit a request
/// once it leads.
#[test]
fn given_an_armed_barrier_when_an_empty_view_is_adopted_and_the_replica_leads_again_should_admit_requests()
 {
    let plane = PlaneKind::Metadata;
    // Replica 0 restarted with op 1 journaled and never committed.
    let mut consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.restore_view(ViewRestore {
        durable_view: Some((0, 0)),
        view_fallback: None,
        seed_view: None,
    });
    consensus.restore_history(
        HistoryRecovery::Certified {
            view: 0,
            truncate_from: None,
        },
        (1, 0),
        None,
    );
    consensus.init_as_backup();
    consensus.sequencer().set_sequence(1);
    consensus.set_recovery_barrier(1);
    // Replicas 1 and 2 started view 1 without op 1.
    let _: Vec<VsrAction> =
        consensus.handle_start_view(plane, make_start_view(1, 0, 0, 1, 0).header(), &[]);
    assert_eq!(consensus.sequencer().current_sequence(), 0);

    // Leadership comes back to replica 0 in view 3.
    let _: Vec<VsrAction> =
        consensus.enter_view_change(plane, 3, ViewChangeReason::ReceivedStartViewChange);
    for peer in [1, 2] {
        let vote = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
            .transmute_header(|_, header: &mut DoViewChangeHeader| {
                header.command = Command::DoViewChange;
                header.cluster = 1;
                header.replica = peer;
                header.view = 3;
                header.log_view = 1;
                header.group = METADATA_GROUP;
                header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
                header.size = u32::try_from(size_of::<DoViewChangeHeader>()).unwrap();
            });
        let _: Vec<VsrAction> = consensus.handle_do_view_change(plane, vote.header(), &[]);
    }
    let _: Vec<VsrAction> = consensus.start_pending_view(plane);
    assert!(consensus.is_acting_primary());
    // Admission also waits until the superblock holds the view.
    let written = consensus.vsr_state(0, 0);
    consensus.mark_superblock_durable(written.view, written.log_view);
    consensus.mark_adopted_view_durable(written.adopted_view.as_ref());
    consensus.mark_history_certificate_durable(written.history_certificate());
    assert!(
        crate::is_caught_up_primary(&consensus),
        "the primary of view 3 admits nothing: recovery barrier {} above commit_max {}",
        consensus.recovery_barrier(),
        consensus.commit_max()
    );
}

/// Storage verification waits for `commit_min` to reach the head a storage
/// recovery ended at. A view that cut the log below it lowers it while the
/// replica has not applied it, and no view raises it.
#[test]
fn given_a_storage_recovery_head_when_a_view_redecides_the_log_should_lower_only_an_unapplied_one()
{
    const RECOVERED: u64 = 120;
    const APPLIED: u64 = 100;
    for (commit_min, head, expected) in [
        (APPLIED, 105, 105),
        (APPLIED, 125, RECOVERED),
        (RECOVERED, 105, RECOVERED),
    ] {
        let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
        consensus.restore_commit_state(commit_min, commit_min);
        consensus.begin_storage_recovery();
        consensus.finish_storage_recovery(RECOVERED);

        consensus.redecide_recovery_barrier(head);

        assert_eq!(
            consensus.storage_recovery_head(),
            Some(expected),
            "commit_min {commit_min}, head {head}"
        );
    }
}

#[test]
fn given_a_recovery_deadline_when_set_should_read_it_back() {
    const DEADLINE: Duration = Duration::from_secs(42);
    let consensus = recovered_with_gated_suffix();
    consensus.set_recovery_deadline(DEADLINE);
    assert_eq!(consensus.recovery_deadline(), DEADLINE);
}
