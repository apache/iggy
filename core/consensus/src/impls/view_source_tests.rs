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

//! Who a primary-elect may ask for an op its merged log names. A `DoViewChange`
//! suffix spans `commit..=op`, so the two selectors cover disjoint halves of
//! the merged log and the split is what keeps a coverage gap under the merged
//! commit point askable at all.

use super::*;
use crate::LocalPipeline;
use crate::view_change_quorum::{DvcSuffix, StoredDvc};
use server_common::sharding::METADATA_GROUP;

use crate::test_bus::NoopBus;

fn consensus() -> VsrConsensus<NoopBus, LocalPipeline> {
    VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new())
}

/// A sender whose suffix runs `commit..=op` with every body offered, which is
/// the widest window a real `DoViewChange` can carry.
fn sender(replica: u8, log_view: u32, op: u64, commit: u64) -> StoredDvc {
    let headers: Vec<PrepareHeader> = (commit..=op)
        .rev()
        .map(|op| PrepareHeader {
            command: Command::Prepare,
            op,
            view: log_view,
            ..Default::default()
        })
        .collect();
    let present = (1u128 << headers.len()) - 1;
    StoredDvc {
        replica,
        log_view,
        op,
        commit,
        suffix: DvcSuffix::new(headers, 0, present),
        untrusted_log: false,
        log_scanned: true,
    }
}

fn record(consensus: &VsrConsensus<NoopBus, LocalPipeline>, senders: [StoredDvc; 2]) {
    for dvc in senders {
        assert!(consensus.record_dvc(dvc));
    }
}

#[test]
fn given_an_op_inside_the_suffixes_when_selecting_should_return_the_body_offers() {
    let consensus = consensus();
    record(&consensus, [sender(1, 5, 12, 10), sender(2, 4, 12, 10)]);

    assert_eq!(
        consensus.pending_view_body_sources(11),
        vec![1, 2],
        "both senders offer op 11, freshest log_view first"
    );
}

#[test]
fn given_an_op_below_every_commit_point_when_selecting_should_need_the_committers() {
    let consensus = consensus();
    record(&consensus, [sender(1, 5, 12, 10), sender(2, 4, 12, 10)]);

    assert!(
        consensus.pending_view_body_sources(7).is_empty(),
        "a suffix spans commit..=op, so it says nothing about op 7"
    );
    assert_eq!(
        consensus.pending_view_commit_sources(7),
        vec![1, 2],
        "a sender that committed op 7 holds it or compacted it, and either \
         answer moves the requester forward"
    );
}

#[test]
fn given_a_sender_behind_the_op_when_selecting_committers_should_skip_it() {
    let consensus = consensus();
    record(&consensus, [sender(1, 5, 12, 10), sender(2, 6, 6, 5)]);

    assert_eq!(
        consensus.pending_view_commit_sources(7),
        vec![1],
        "replica 2 never committed op 7, so asking it wastes a retry interval \
         on a RangeEvicted it has no standing to send"
    );
}

#[test]
fn given_this_replica_in_the_quorum_when_selecting_should_never_return_self() {
    let consensus = consensus();
    record(&consensus, [sender(0, 5, 12, 10), sender(2, 4, 12, 10)]);

    assert_eq!(
        consensus.pending_view_commit_sources(7),
        vec![2],
        "a replica cannot repair from itself"
    );
}
/// With a merge parked, a sender is a source for an op only when it offers
/// the body and its header there is the merged one.
#[test]
fn given_a_parked_merge_when_selecting_body_sources_should_need_the_merged_header_and_the_body() {
    const OP: u64 = 11;
    const EVERY_BODY: u128 = 0b111;
    const OTHER_PREPARES: u128 = 1 << 64;
    // Each op gets its own checksum, so no header matches another op's.
    let sealed = |dvc: StoredDvc, salt: u128, present: u128| StoredDvc {
        suffix: DvcSuffix::new(
            dvc.suffix
                .headers()
                .iter()
                .map(|header| PrepareHeader {
                    checksum: u128::from(header.op) + salt,
                    ..*header
                })
                .collect(),
            0,
            present,
        ),
        ..dvc
    };
    for (peer, sources) in [
        (sealed(sender(2, 4, 12, 10), 0, EVERY_BODY), vec![1, 2]),
        (sealed(sender(2, 4, 12, 10), 0, 0), vec![1]),
        (
            sealed(sender(2, 4, 12, 10), OTHER_PREPARES, EVERY_BODY),
            vec![1],
        ),
    ] {
        let consensus = consensus();
        *consensus.pending_view_log.borrow_mut() = Some(MergedLog {
            op_head: 12,
            commit_max: 10,
            headers: sealed(sender(0, 5, 12, 10), 0, EVERY_BODY)
                .suffix
                .headers()
                .to_vec(),
            committed_elsewhere: Vec::new(),
        });
        record(
            &consensus,
            [sealed(sender(1, 5, 12, 10), 0, EVERY_BODY), peer],
        );

        assert_eq!(consensus.pending_view_body_sources(OP), sources);
    }
}
