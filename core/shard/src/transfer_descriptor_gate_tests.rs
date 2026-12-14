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

//! Which state-transfer descriptors a replica refuses as coming from a
//! replica behind it.

use super::transfer_offer_is_behind;

#[test]
fn given_the_primary_offer_when_this_replica_ratcheted_its_view_alone_should_accept() {
    // Numbers from a reproduction: the lagging replica last adopted view
    // 11, solo elections that nobody heard pushed its view to 58, and the
    // group's primary at view 20 offers more committed state than it holds.
    assert!(!transfer_offer_is_behind(20, 55_013, 11, 53_052));
}

#[test]
fn given_an_offer_from_before_the_view_this_log_adopted_when_checked_should_refuse() {
    assert!(transfer_offer_is_behind(10, 55_013, 11, 53_052));
}

#[test]
fn given_an_offer_below_the_known_commit_point_when_checked_should_refuse() {
    assert!(transfer_offer_is_behind(20, 53_000, 11, 53_052));
}

#[test]
fn given_a_phantom_view_zero_primary_when_checked_should_refuse() {
    // An empty group at view 0 must never unlink a chain this replica
    // holds, whichever comparison catches it.
    assert!(transfer_offer_is_behind(0, 0, 1, 0));
    assert!(transfer_offer_is_behind(0, 0, 0, 42));
}
