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

//! Iggy metadata module

#![expect(
    clippy::future_not_send,
    reason = "every metadata replica lives on one compio shard thread, and its futures borrow \
              `Rc`, `Cell` and `RefCell` state that never crosses threads"
)]

pub mod applied_frontier;
/// The change log: the public results of the committed metadata operations,
/// their snapshot form, and the change and current state pages.
pub mod change_log;
/// What shard 0 of a node observes of the metadata group, for the membership
/// reads.
pub mod cluster_evidence;
/// The metadata replica and its boot recovery.
pub mod impls;
/// The permission checks of the server, indexed from the grants of each user.
pub mod permissioner;
/// The planner of the placement operations and their status pages.
///
/// The metadata primary plans the next step of each operation from committed
/// state and what it observes of its peers.
pub mod placement_plan;
/// The replicated state machines of the metadata and their snapshots.
///
/// They hold the streams, users, consumer groups and cluster membership, with
/// its partition moves, placement operations, metadata voter transitions and
/// store duties.
pub mod stm;

// The node-wide read frontier the read gates park on; minted by the bootstrap
// before any shard exists, so it is named outside `impls::`.
pub use applied_frontier::{AppliedFrontier, Reached};

// Re-export IggyMetadata for use in other modules
pub use impls::metadata::{
    BoundSession, CommitNotifier, CommitWalkStop, CommittedApply, FloorEntry, IggyMetadata,
    MetadataSubmitError, StateTransferOffer, apply_committed_prepare,
};

// Recovery vocabulary other crates name in their own signatures and error
// enums, so they do not have to spell the `impls::` path.
pub use impls::recovery::{IdentityField, RecoveryError, ReplicaIdentity};

// Re-export MuxStateMachine for use in other modules
pub use stm::mux::MuxStateMachine;
