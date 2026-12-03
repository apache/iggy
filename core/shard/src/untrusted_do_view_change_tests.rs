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

use super::vsr_dispatch::sendable_while_awaiting_transfer;
use super::*;

use consensus::{DvcSuffix, LocalPipeline};
use iggy_binary_protocol::ConsensusHeader;
use iggy_binary_protocol::DoViewChangeHeader;

use iggy_common::{IggyByteSize, PartitionStats};
use journal::prepare_journal::PrepareJournal;
use message_bus::IggyMessageBus;
use server_common::iobuf::Owned;
use std::sync::Arc;

const GROUP: u64 = 42;

fn do_view_change(op: u64, untrusted_log: bool, log_scanned: bool) -> VsrAction {
    VsrAction::SendDoViewChange {
        view: 1,
        target: 1,
        log_view: 0,
        op,
        commit: 0,
        group: GROUP,
        suffix: DvcSuffix::empty(),
        untrusted_log,
        log_scanned,
    }
}

#[compio::test]
async fn given_untrusted_or_scanned_log_when_dispatching_do_view_change_should_stamp_each_flag() {
    let bus = IggyMessageBus::new(0);
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = sent.clone();
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    for replica in 1..3 {
        crate::test_support::connect_replica_on(&bus, replica, 1);
    }
    let consensus = VsrConsensus::new(1, 0, 3, GROUP, bus, LocalPipeline::new());
    consensus.init();
    let partition: Box<IggyPartition<IggyMessageBus>> =
        Box::new(IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(1024 * 1024),
        ));

    for (untrusted_log, log_scanned) in [(true, true), (true, false), (false, true)] {
        sent.borrow_mut().clear();
        dispatch_partition_wire_actions::<_, _, PrepareJournal, _>(
            partition.consensus(),
            &partition,
            vec![do_view_change(0, untrusted_log, log_scanned)],
        )
        .await;
        let frames = sent.borrow();
        assert_eq!(frames.len(), 2, "a DoViewChange is broadcast");
        for frame in frames.iter() {
            let message =
                Message::<DoViewChangeHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                    .expect("a dispatched DoViewChange decodes");
            assert_eq!(message.header().untrusted_log(), untrusted_log);
            assert_eq!(message.header().log_scanned(), log_scanned);
            assert_eq!(message.header().verify_frame(), Ok(()));
        }
    }
}

#[test]
fn given_partition_awaiting_transfer_should_send_only_its_probe_and_empty_vote() {
    assert!(sendable_while_awaiting_transfer(
        &VsrAction::SendRequestStartView {
            view: 1,
            group: GROUP,
        }
    ));
    assert!(sendable_while_awaiting_transfer(&do_view_change(
        0, true, false
    )));
    assert!(
        !sendable_while_awaiting_transfer(&do_view_change(0, false, true)),
        "a trusted vote vouches for a log the partition does not have"
    );
    assert!(
        !sendable_while_awaiting_transfer(&do_view_change(0, true, true)),
        "an empty vote built from a journal vouches for that journal"
    );
    let flagged = |log_view: u32, commit: u64, suffix: DvcSuffix| VsrAction::SendDoViewChange {
        view: 1,
        target: 1,
        log_view,
        op: 0,
        commit,
        group: GROUP,
        suffix,
        untrusted_log: true,
        log_scanned: false,
    };
    let one_header = DvcSuffix::new(vec![PrepareHeader::default()], 0, 0);
    for (vote, vouches_for) in [
        (do_view_change(5, true, false), "a head"),
        (flagged(1, 0, DvcSuffix::empty()), "a log_view"),
        (flagged(0, 1, DvcSuffix::empty()), "a commit point"),
        (flagged(0, 0, one_header), "suffix headers"),
    ] {
        assert!(
            !sendable_while_awaiting_transfer(&vote),
            "a vote carrying {vouches_for} vouches for history"
        );
    }
    assert!(!sendable_while_awaiting_transfer(
        &VsrAction::SendStartViewChange {
            view: 1,
            group: GROUP,
        }
    ));
}
