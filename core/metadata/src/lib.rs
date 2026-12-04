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

pub mod applied_frontier;
pub mod change_log;
pub mod cluster_evidence;
pub mod impls;
pub mod permissioner;
pub mod stm;
#[cfg(test)]
mod tracing_capture;

// The node-wide read frontier the read gates park on; minted by the bootstrap
// before any shard exists, so it is named outside `impls::`.
pub use applied_frontier::{AppliedFrontier, Reached};

// Re-export IggyMetadata for use in other modules
pub use impls::metadata::{
    BoundSession, CommitNotifier, CommitWalkStop, CommittedApply, IggyMetadata,
    MetadataSubmitError, StateTransferOffer, apply_committed_prepare,
};

// Recovery vocabulary other crates name in their own signatures and error
// enums, so they do not have to spell the `impls::` path.
pub use impls::recovery::{IdentityField, RecoveryError, ReplicaIdentity};

// Re-export MuxStateMachine for use in other modules
pub use stm::mux::MuxStateMachine;
