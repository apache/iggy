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

//! The gates around the partition view fence, apart from the partition.

use super::{
    fenced_serve_admits, view_fences::start_view_may_anchor, view_fences::view_fence_anchor,
};
use consensus::dvc_blank;
use iggy_binary_protocol::{Command, Operation, PrepareHeader};

fn sealed(op: u64, parent: u128) -> PrepareHeader {
    let mut header = PrepareHeader {
        command: Command::Prepare,
        operation: Operation::SendMessages,
        op,
        parent,
        ..Default::default()
    };
    header.checksum = header.identity_checksum();
    header
}

#[test]
fn given_a_blank_commit_point_when_choosing_an_anchor_should_take_the_lowest_sealed_header() {
    let above = sealed(6, 7);
    let headers = [sealed(7, above.checksum), above, dvc_blank(5)];
    assert_eq!(
        view_fence_anchor(&headers).map(|anchor| anchor.op),
        Some(6),
        "a blank's zero parent links any window below it"
    );
    assert_eq!(view_fence_anchor(&[dvc_blank(5)]), None);
}

#[test]
fn given_op_one_when_choosing_an_anchor_should_accept_its_zero_parent() {
    assert_eq!(
        view_fence_anchor(&[sealed(1, 0)]).map(|anchor| anchor.op),
        Some(1)
    );
    assert_eq!(
        view_fence_anchor(&[sealed(2, 0)]),
        None,
        "a zero parent above op 1 vouches for nothing"
    );
}

#[test]
fn given_a_start_view_when_deciding_whether_it_anchors_should_require_this_views_primary_at_or_above_the_head()
 {
    let start_view = |view: u32, replica: u8, op: u64| (view, replica, op);
    assert!(start_view_may_anchor(start_view(2, 1, 9), 2, 1, 9));
    assert!(!start_view_may_anchor(start_view(1, 1, 9), 2, 1, 9));
    assert!(!start_view_may_anchor(start_view(2, 0, 9), 2, 1, 9));
    assert!(
        !start_view_may_anchor(start_view(2, 1, 8), 2, 1, 9),
        "an older frame truncates above its own head"
    );
}

#[test]
fn given_a_fenced_server_when_serving_should_admit_only_proven_entries_above_its_floor() {
    assert!(fenced_serve_admits(None, 9, || false));
    assert!(fenced_serve_admits(Some(4), 4, || false));
    assert!(!fenced_serve_admits(Some(4), 5, || false));
    assert!(fenced_serve_admits(Some(4), 5, || true));
}
