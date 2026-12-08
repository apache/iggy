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

use crate::stm::result::{ApplyReply, BindClusterNodeResult, ManageClusterResult, result_code};
use crate::stm::snapshot::SnapshotError;
use crate::stm::stream::StreamsInner;
use crate::stm::{ApplyContext, StateHandler};
use consensus::client_table::RESERVED_CLIENT_ID;
use iggy_binary_protocol::consensus::RESULT_COUNT_LEN;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::requests::cluster::{
    BindClusterNodeRequest, ManageClusterRequest, ManageClusterResolvedRequest, WireAdmitNode,
    WireClusterAction,
};
use iggy_binary_protocol::responses::cluster::ManageClusterResponse;
use iggy_binary_protocol::{WireDecode, WireEncode};
pub use iggy_common::MAX_ADMISSION_TTL_US;
use iggy_common::{
    ClusterNodeEndpoint, ClusterNodeId, ClusterOperationState, IggyError, IggyTimestamp,
    JoinGrantVerifier, StorageIncarnation,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Most admission operations kept. A full history drops its oldest unbound,
/// expired record with its request identities, or refuses when none can go.
pub const MAX_CLUSTER_OPERATIONS: usize = 1024;
/// An admission and at most one cancellation name each operation.
const MAX_CLUSTER_REQUESTS: usize = 2 * MAX_CLUSTER_OPERATIONS;
const REQUEST_FINGERPRINT_CONTEXT: &str = "apache.iggy cluster request v1";

/// The replicated cluster membership. Every map is ordered, so equal states
/// write equal snapshot bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterState {
    /// The metadata op of the last membership change, 0 before the first.
    pub revision: u64,
    pub admissions: BTreeMap<u64, AdmissionRecord>,
    pub requests: BTreeMap<u128, RequestRecord>,
}

/// One admission operation. Its id is the metadata op that created it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionRecord {
    pub operation_id: u64,
    pub request_id: u128,
    pub slot: ClusterNodeId,
    pub endpoint: ClusterNodeEndpoint,
    pub rack: Option<String>,
    /// `None` once cancelled, so no secret binds the operation again.
    pub verifier: Option<JoinGrantVerifier>,
    pub bound_incarnation: StorageIncarnation,
    pub created_at_us: u64,
    /// The prepare timestamp after which no disk binds.
    pub expires_at_op_timestamp: u64,
    pub updated_op: u64,
    pub state: AdmissionState,
}

/// What a committed bind of a joining node's disk answered.
#[derive(Debug, Clone)]
pub enum NodeBinding {
    /// `existing` when the disk held the slot before.
    Bound(ManageClusterResponse),
    /// The admission is unknown, expired, cancelled or bound to another disk.
    Refused(IggyError),
}

/// The durable part of an admission's state, see [`AdmissionRecord::state_at`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdmissionState {
    Pending,
    Bound,
    Cancelled,
}

/// A request identity the cluster applied, with what it asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestRecord {
    pub fingerprint: [u8; 32],
    pub operation_id: u64,
}

impl ClusterState {
    #[must_use]
    pub fn admission(&self, operation_id: u64) -> Option<&AdmissionRecord> {
        self.admissions.get(&operation_id)
    }

    /// The operation the request `request_id` started or changed.
    #[must_use]
    pub fn operation_of_request(&self, request_id: u128) -> Option<&AdmissionRecord> {
        self.requests
            .get(&request_id)
            .and_then(|record| self.admissions.get(&record.operation_id))
    }

    /// The admission still waiting for its node at `now_us`, at most one.
    #[must_use]
    pub fn active_operation(&self, now_us: u64) -> Option<&AdmissionRecord> {
        self.admissions
            .values()
            .find(|admission| admission.state_at(now_us) == ClusterOperationState::Pending)
    }

    /// The admitted nodes that hold their slot at `now_us`, in slot order.
    pub fn admitted_nodes(&self, now_us: u64) -> impl Iterator<Item = &AdmissionRecord> {
        self.in_slot_order(move |admission| admission.holds_slot(now_us))
    }

    /// The admitted nodes whose disk is bound, in slot order.
    pub fn bound_nodes(&self) -> impl Iterator<Item = &AdmissionRecord> {
        self.in_slot_order(|admission| admission.state == AdmissionState::Bound)
    }

    /// Apply one committed membership change at the prepare `timestamp`. A
    /// refusal changes nothing.
    pub fn manage(
        &mut self,
        resolved: &ManageClusterResolvedRequest,
        context: &ApplyContext,
        timestamp: IggyTimestamp,
    ) -> ApplyReply {
        let request = &resolved.request;
        if request.request_id == 0 {
            return ApplyReply::err(ManageClusterResult::InvalidCommand);
        }
        let fingerprint = request_fingerprint(request);
        if let Some(record) = self.requests.get(&request.request_id) {
            if record.fingerprint != fingerprint {
                return ApplyReply::err(ManageClusterResult::RequestMismatch);
            }
            return self.admissions.get(&record.operation_id).map_or_else(
                || ApplyReply::err(ManageClusterResult::OperationNotFound),
                |admission| self.reply(admission, true),
            );
        }
        if request.expected_revision != self.revision {
            return ApplyReply::err(ManageClusterResult::RevisionChanged);
        }
        let (metadata_op, now_us) = (context.metadata_op, timestamp.as_micros());
        let applied = match &request.action {
            WireClusterAction::AdmitNode(admission) => {
                let roster = resolved.static_roster;
                self.admit(request.request_id, admission, roster, metadata_op, now_us)
            }
            WireClusterAction::CancelAdmission { operation_id } => {
                self.cancel(*operation_id, metadata_op, now_us)
            }
        };
        let operation_id = match applied {
            Ok(operation_id) => operation_id,
            Err(result) => return ApplyReply::err(result),
        };
        self.revision = metadata_op;
        self.requests.insert(
            request.request_id,
            RequestRecord {
                fingerprint,
                operation_id,
            },
        );
        self.reply(&self.admissions[&operation_id], false)
    }

    /// Bind the disk of `request` to its admission once, at the prepare
    /// `timestamp`. A retry from the same disk returns the binding.
    pub fn bind(
        &mut self,
        request: &BindClusterNodeRequest,
        context: &ApplyContext,
        timestamp: IggyTimestamp,
    ) -> ApplyReply {
        // The operation class keeps clients out, this keeps out any other
        // in-process proposer.
        if context.client_id != RESERVED_CLIENT_ID || context.user_id != 0 {
            return ApplyReply::err(BindClusterNodeResult::Unauthorized);
        }
        let incarnation = StorageIncarnation::from(request.storage_incarnation);
        let Some(admission) = self.admissions.get_mut(&request.operation_id) else {
            return ApplyReply::err(BindClusterNodeResult::OperationNotFound);
        };
        match admission.state_at(timestamp.as_micros()) {
            ClusterOperationState::Bound if admission.bound_incarnation == incarnation => {
                return self.reply(&self.admissions[&request.operation_id], true);
            }
            ClusterOperationState::Pending if incarnation.is_bound() => {}
            _ => return ApplyReply::err(BindClusterNodeResult::AdmissionRefused),
        }
        admission.state = AdmissionState::Bound;
        admission.bound_incarnation = incarnation;
        admission.updated_op = context.metadata_op;
        self.revision = context.metadata_op;
        self.reply(&self.admissions[&request.operation_id], false)
    }

    pub(crate) fn validate(&self) -> Result<(), SnapshotError> {
        if self.admissions.len() > MAX_CLUSTER_OPERATIONS
            || self.requests.len() > MAX_CLUSTER_REQUESTS
        {
            return Err(SnapshotError::InvalidState(
                "cluster history above its limit",
            ));
        }
        let consistent = self.admissions.iter().all(|(operation_id, admission)| {
            *operation_id == admission.operation_id
                && admission.operation_id <= self.revision
                && (admission.state == AdmissionState::Bound)
                    == admission.bound_incarnation.is_bound()
                && (admission.state == AdmissionState::Cancelled) == admission.verifier.is_none()
        }) && self
            .requests
            .values()
            .all(|record| self.admissions.contains_key(&record.operation_id));
        if !consistent {
            return Err(SnapshotError::InvalidState(
                "cluster admission record contradicts itself",
            ));
        }
        let mut bound_slots = 0u32;
        let mut bound_endpoints = BTreeSet::new();
        for admission in self.admissions.values() {
            let Some(endpoint) = admission.endpoint.replica_endpoint() else {
                return Err(SnapshotError::InvalidState(
                    "invalid admission replica endpoint",
                ));
            };
            if admission.state == AdmissionState::Bound {
                let slot = 1u32 << admission.slot.get();
                if bound_slots & slot != 0 || !bound_endpoints.insert(endpoint) {
                    return Err(SnapshotError::InvalidState(
                        "bound admissions share a slot or replica endpoint",
                    ));
                }
                bound_slots |= slot;
            }
        }
        Ok(())
    }

    fn admit(
        &mut self,
        request_id: u128,
        admission: &WireAdmitNode,
        static_roster: u32,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        if self.active_operation(now_us).is_some() {
            return Err(ManageClusterResult::OperationActive);
        }
        if admission.expires_at_us <= now_us
            || admission.expires_at_us > now_us.saturating_add(MAX_ADMISSION_TTL_US)
        {
            return Err(ManageClusterResult::InvalidAdmissionExpiry);
        }
        let taken = self.taken_slots(static_roster, now_us);
        let slot = match admission.requested_slot {
            Some(slot) => slot,
            None => (0..CLUSTER_NODE_SLOTS)
                .find(|slot| taken & (1 << slot) == 0)
                .ok_or(ManageClusterResult::NodeConflict)?,
        };
        let slot =
            ClusterNodeId::try_from(slot).map_err(|_| ManageClusterResult::InvalidCommand)?;
        if taken & (1 << slot.get()) != 0 {
            return Err(ManageClusterResult::NodeConflict);
        }
        let endpoint = ClusterNodeEndpoint::from(admission.endpoint.clone());
        let address = endpoint
            .replica_endpoint()
            .ok_or(ManageClusterResult::InvalidCommand)?;
        if self
            .admitted_nodes(now_us)
            .any(|admitted| admitted.endpoint.replica_endpoint() == Some(address))
        {
            return Err(ManageClusterResult::NodeConflict);
        }
        if self.admissions.len() >= MAX_CLUSTER_OPERATIONS {
            let oldest = self
                .admissions
                .values()
                .find(|record| record.is_prunable(now_us))
                .map(|record| record.operation_id)
                .ok_or(ManageClusterResult::HistoryFull)?;
            self.admissions.remove(&oldest);
            self.requests
                .retain(|_, record| record.operation_id != oldest);
        }
        let record = AdmissionRecord {
            operation_id: metadata_op,
            request_id,
            slot,
            endpoint,
            rack: admission.rack.as_ref().map(ToString::to_string),
            verifier: Some(JoinGrantVerifier::from(admission.grant_verifier)),
            bound_incarnation: StorageIncarnation::UNBOUND,
            created_at_us: now_us,
            expires_at_op_timestamp: admission.expires_at_us,
            updated_op: metadata_op,
            state: AdmissionState::Pending,
        };
        self.admissions.insert(metadata_op, record);
        Ok(metadata_op)
    }

    fn cancel(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        let admission = self
            .admissions
            .get_mut(&operation_id)
            .ok_or(ManageClusterResult::OperationNotFound)?;
        if !matches!(
            admission.state_at(now_us),
            ClusterOperationState::Pending | ClusterOperationState::Expired
        ) {
            return Err(ManageClusterResult::AdmissionRefused);
        }
        admission.state = AdmissionState::Cancelled;
        admission.verifier = None;
        admission.updated_op = metadata_op;
        Ok(operation_id)
    }

    /// Bit `n` for each slot the static roster or a live admission holds.
    fn taken_slots(&self, static_roster: u32, now_us: u64) -> u32 {
        self.admitted_nodes(now_us)
            .fold(static_roster, |taken, admission| {
                taken | (1 << admission.slot.get())
            })
    }

    fn in_slot_order(
        &self,
        keep: impl Fn(&AdmissionRecord) -> bool,
    ) -> impl Iterator<Item = &AdmissionRecord> {
        let mut nodes: Vec<&AdmissionRecord> = self
            .admissions
            .values()
            .filter(|admission| keep(admission))
            .collect();
        nodes.sort_by_key(|admission| admission.slot);
        nodes.into_iter()
    }

    fn reply(&self, admission: &AdmissionRecord, existing: bool) -> ApplyReply {
        ApplyReply::ok(
            ManageClusterResponse {
                operation_id: admission.operation_id,
                revision: self.revision,
                node_id: admission.slot.get(),
                existing,
            }
            .to_bytes(),
        )
    }
}

impl AdmissionRecord {
    /// The state at the prepare or wall clock time `now_us`.
    #[must_use]
    pub const fn state_at(&self, now_us: u64) -> ClusterOperationState {
        match self.state {
            AdmissionState::Pending if now_us > self.expires_at_op_timestamp => {
                ClusterOperationState::Expired
            }
            AdmissionState::Pending => ClusterOperationState::Pending,
            AdmissionState::Bound => ClusterOperationState::Bound,
            AdmissionState::Cancelled => ClusterOperationState::Cancelled,
        }
    }

    const fn holds_slot(&self, now_us: u64) -> bool {
        matches!(
            self.state_at(now_us),
            ClusterOperationState::Pending | ClusterOperationState::Bound
        )
    }

    /// Not bound and past its expiry, so no disk binds it and no retry recreates it.
    const fn is_prunable(&self, now_us: u64) -> bool {
        match self.state_at(now_us) {
            ClusterOperationState::Expired => true,
            ClusterOperationState::Cancelled => self.expires_at_op_timestamp <= now_us,
            ClusterOperationState::Pending | ClusterOperationState::Bound => false,
        }
    }
}

/// Reads a committed reply body: the result section, then the payload.
impl TryFrom<&[u8]> for NodeBinding {
    type Error = ();

    fn try_from(body: &[u8]) -> Result<Self, Self::Error> {
        match result_code(body).ok_or(())? {
            0 => body
                .get(RESULT_COUNT_LEN..)
                .and_then(|payload| ManageClusterResponse::decode_from(payload).ok())
                .map(Self::Bound)
                .ok_or(()),
            code => Ok(Self::Refused(IggyError::from_code(code))),
        }
    }
}

impl StateHandler for ManageClusterResolvedRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let context = state.apply_context;
        state.cluster.manage(self, &context, timestamp)
    }
}

impl StateHandler for BindClusterNodeRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let context = state.apply_context;
        state.cluster.bind(self, &context, timestamp)
    }
}

/// `blake3::derive_key` over the request with a zero identity and expected
/// revision: what a retry with the same identity must ask for again.
fn request_fingerprint(request: &ManageClusterRequest) -> [u8; 32] {
    let bytes = ManageClusterRequest {
        request_id: 0,
        expected_revision: 0,
        action: request.action.clone(),
    }
    .to_bytes();
    blake3::derive_key(REQUEST_FINGERPRINT_CONTEXT, &bytes)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use iggy_binary_protocol::WireName;
    use iggy_binary_protocol::primitives::cluster::WireNodeEndpoint;
    use std::fmt::Write;

    pub const GRANT_VERIFIER: [u8; 32] = [0x6b; 32];
    const STATIC_ROSTER: u32 = 0b111;
    const START_US: u64 = 1_000_000;
    pub const EXPIRES_US: u64 = 2_000_000;
    const ADMIN: u32 = 5;
    const CLIENT: u128 = 9;

    #[test]
    fn given_a_new_request_when_admitting_should_take_the_lowest_free_slot_at_the_commit_op() {
        let mut state = ClusterState::default();
        let request = admission_request(1, 0, None, EXPIRES_US);
        let committed = reply(&state.manage(&request, &client(10), at(START_US)));
        assert_eq!(
            committed,
            ManageClusterResponse {
                operation_id: 10,
                revision: 10,
                node_id: 3,
                existing: false,
            }
        );
        let admission = state.admission(10).unwrap();
        assert_eq!(admission.state_at(START_US), ClusterOperationState::Pending);
        assert_eq!(state.active_operation(START_US).unwrap().operation_id, 10);
        assert_eq!(state.operation_of_request(1).unwrap().operation_id, 10);
    }

    #[test]
    fn given_the_same_request_after_the_revision_moved_when_retrying_should_return_its_operation() {
        let mut state = ClusterState::default();
        let request = admitted(&mut state, 10);
        reply(&state.manage(&cancel(2, 10, 10), &client(11), at(START_US)));
        assert_eq!(state.revision, 11);

        let mut resolved_again = request;
        resolved_again.static_roster = 0b1;
        let retried = reply(&state.manage(&resolved_again, &client(12), at(START_US)));
        assert_eq!(
            retried,
            ManageClusterResponse {
                operation_id: 10,
                revision: 11,
                node_id: 3,
                existing: true,
            }
        );
        assert_eq!(state.revision, 11, "a retry changes nothing");
    }

    #[test]
    fn given_the_same_request_identity_with_other_parameters_when_applying_should_refuse_as_mismatch()
     {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let other = admission_request(10, 0, Some(7), EXPIRES_US);
        let before = state.clone();
        let refused = state.manage(&other, &client(11), at(START_US));
        assert_refused(&refused, ManageClusterResult::RequestMismatch);
        assert_eq!(state, before);
    }

    #[test]
    fn given_a_new_request_with_a_stale_revision_when_applying_should_refuse_as_revision_changed() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let refused = state.manage(&cancel(2, 9, 10), &client(11), at(START_US));
        assert_refused(&refused, ManageClusterResult::RevisionChanged);
    }

    #[test]
    fn given_an_active_admission_when_admitting_another_should_refuse_until_it_expires() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let second = admission_request(2, 10, None, EXPIRES_US);
        let refused = state.manage(&second, &client(11), at(START_US));
        assert_refused(&refused, ManageClusterResult::OperationActive);

        let later = admission_request(2, 10, None, EXPIRES_US * 2);
        let committed = reply(&state.manage(&later, &client(12), at(EXPIRES_US + 1)));
        assert_eq!(committed.node_id, 3, "the expired admission frees its slot");
        assert_eq!(
            state.admission(10).unwrap().state_at(EXPIRES_US + 1),
            ClusterOperationState::Expired
        );
    }

    #[test]
    fn given_an_expiry_past_the_longest_grant_when_admitting_should_refuse_and_change_nothing() {
        let mut state = ClusterState::default();
        let before = state.clone();
        for expires_at_us in [START_US + MAX_ADMISSION_TTL_US + 1, u64::MAX] {
            let request = admission_request(1, 0, None, expires_at_us);
            let refused = state.manage(&request, &client(10), at(START_US));
            assert_refused(&refused, ManageClusterResult::InvalidAdmissionExpiry);
            assert_eq!(state, before);
        }

        let longest = admission_request(1, 0, None, START_US + MAX_ADMISSION_TTL_US);
        let committed = reply(&state.manage(&longest, &client(10), at(START_US)));
        assert_eq!(committed.operation_id, 10);
    }

    #[test]
    fn given_a_taken_slot_or_endpoint_when_admitting_should_refuse_as_a_conflict() {
        let mut state = ClusterState::default();
        let roster_slot = admission_request(1, 0, Some(1), EXPIRES_US);
        let refused = state.manage(&roster_slot, &client(10), at(START_US));
        assert_refused(&refused, ManageClusterResult::NodeConflict);

        admitted(&mut state, 10);
        reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
        let same_endpoint = admission_request(2, 11, Some(8), EXPIRES_US);
        let refused = state.manage(&same_endpoint, &client(12), at(START_US));
        assert_refused(&refused, ManageClusterResult::NodeConflict);
        let mut equivalent = same_endpoint.clone();
        if let WireClusterAction::AdmitNode(admission) = &mut equivalent.request.action {
            admission.endpoint = endpoint("::ffff:10.0.0.9");
        }
        let refused = state.manage(&equivalent, &client(12), at(START_US));
        assert_refused(&refused, ManageClusterResult::NodeConflict);
        let same_slot = admission_request(3, 11, Some(3), EXPIRES_US);
        let refused = state.manage(&same_slot, &client(12), at(START_US));
        assert_refused(&refused, ManageClusterResult::NodeConflict);
    }

    #[test]
    fn given_a_full_history_of_live_grants_when_admitting_should_refuse_before_any_change() {
        let mut state = full_history();
        let before = state.clone();
        let request = admission_request(5000, state.revision, None, EXPIRES_US);
        let refused = state.manage(&request, &client(5000), at(START_US));
        assert_refused(&refused, ManageClusterResult::HistoryFull);
        assert_eq!(state, before);
    }

    #[test]
    fn given_a_full_history_of_expired_grants_when_admitting_should_drop_the_oldest_unbound_one() {
        let mut state = full_history();
        let now_us = EXPIRES_US + 1;
        let request = admission_request(5000, state.revision, None, EXPIRES_US * 2);
        let committed = reply(&state.manage(&request, &client(5000), at(now_us)));

        assert_eq!(committed.operation_id, 5000);
        assert_eq!(state.admissions.len(), MAX_CLUSTER_OPERATIONS);
        assert!(state.admission(1).is_some(), "a bound admission stays");
        assert!(state.admission(2).is_none(), "the oldest unbound one goes");
        assert!(
            state
                .requests
                .values()
                .all(|record| record.operation_id != 2),
            "its request records go with it"
        );
        assert_eq!(state.operation_of_request(5000).unwrap().operation_id, 5000);
        state.validate().expect("the compacted state is consistent");
    }

    #[test]
    fn given_a_pruned_admission_when_retrying_its_request_should_refuse_and_change_nothing() {
        let mut state = ClusterState::default();
        let first = admitted(&mut state, 10);
        reply(&state.manage(&cancel(2, 10, 10), &client(11), at(START_US)));
        for operation_id in 12..12 + MAX_CLUSTER_OPERATIONS as u64 - 1 {
            let mut record = admitted_record(operation_id);
            record.state = AdmissionState::Cancelled;
            record.verifier = None;
            state.admissions.insert(operation_id, record);
        }
        state.revision = 12 + MAX_CLUSTER_OPERATIONS as u64;
        let now_us = EXPIRES_US + 1;
        let fresh = admission_request(3, state.revision, None, EXPIRES_US * 2);
        reply(&state.manage(&fresh, &client(5000), at(now_us)));
        assert!(
            state.admission(10).is_none(),
            "the first admission was pruned"
        );
        assert!(state.operation_of_request(10).is_none());
        assert!(state.operation_of_request(2).is_none());

        let retried = state.manage(&first, &client(5001), at(now_us));
        assert_refused(&retried, ManageClusterResult::RevisionChanged);
        let mut current = first;
        current.request.expected_revision = state.revision;
        let recreated = state.manage(&current, &client(5001), at(now_us));
        assert_eq!(
            recreated.code,
            u32::from(ManageClusterResult::OperationActive),
            "the fresh admission is active"
        );
        let cancelled_again =
            state.manage(&cancel(2, state.revision, 10), &client(5001), at(now_us));
        assert_eq!(
            cancelled_again.code,
            u32::from(ManageClusterResult::OperationNotFound),
            "the cancelled operation was pruned"
        );
        reply(&state.manage(&cancel(4, state.revision, 5000), &client(5002), at(now_us)));
        current.request.expected_revision = state.revision;
        let recreated = state.manage(&current, &client(5003), at(now_us));
        assert_eq!(
            recreated.code,
            u32::from(ManageClusterResult::InvalidAdmissionExpiry),
            "a pruned grant is past its expiry"
        );
        assert!(
            state
                .admissions
                .values()
                .all(|admission| admission.request_id != 10),
            "no admission was recreated"
        );
    }

    #[test]
    fn given_a_pending_admission_when_binding_should_bind_one_disk_once() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);

        let from_client = state.bind(&bind(10, 77), &client(11), at(START_US));
        assert_refused(&from_client, BindClusterNodeResult::Unauthorized);

        let bound = reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
        assert!(!bound.existing);
        assert_eq!(state.revision, 11);
        let admission = state.admission(10).unwrap();
        assert_eq!(admission.bound_incarnation, StorageIncarnation::from(77));
        assert_eq!(
            admission.state_at(EXPIRES_US + 1),
            ClusterOperationState::Bound
        );

        let again = reply(&state.bind(&bind(10, 77), &server(12), at(EXPIRES_US + 1)));
        assert!(
            again.existing,
            "a retry from the same disk keeps the binding"
        );
        let other_disk = state.bind(&bind(10, 78), &server(12), at(START_US));
        assert_refused(&other_disk, BindClusterNodeResult::AdmissionRefused);
        let unbound_disk = state.bind(&bind(10, 0), &server(12), at(START_US));
        assert_refused(&unbound_disk, BindClusterNodeResult::AdmissionRefused);
    }

    #[test]
    fn given_an_expired_or_cancelled_admission_when_binding_should_refuse() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let expired = state.bind(&bind(10, 77), &server(11), at(EXPIRES_US + 1));
        assert_refused(&expired, BindClusterNodeResult::AdmissionRefused);

        reply(&state.manage(&cancel(2, 10, 10), &client(11), at(START_US)));
        let admission = state.admission(10).unwrap();
        assert_eq!(admission.verifier, None, "a cancellation revokes the grant");
        assert_eq!(
            admission.state_at(START_US),
            ClusterOperationState::Cancelled
        );
        let cancelled = state.bind(&bind(10, 77), &server(12), at(START_US));
        assert_refused(&cancelled, BindClusterNodeResult::AdmissionRefused);
        let unknown = state.bind(&bind(99, 77), &server(12), at(START_US));
        assert_refused(&unknown, BindClusterNodeResult::OperationNotFound);
    }

    #[test]
    fn given_an_admission_when_debug_printing_the_state_should_not_show_the_verifier() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let printed = format!("{state:?}");
        let verifier_hex = GRANT_VERIFIER[..6]
            .iter()
            .fold(String::new(), |mut text, byte| {
                let _ = write!(text, "{byte:02x}");
                text
            });
        assert!(!printed.contains(&verifier_hex), "{printed}");
        assert!(!printed.contains(&format!("{:?}", &GRANT_VERIFIER[..6])));
    }

    #[test]
    fn given_a_state_that_contradicts_itself_when_validating_should_refuse() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        state.validate().unwrap();
        let mut unbound = state.clone();
        unbound.admissions.get_mut(&10).unwrap().state = AdmissionState::Bound;
        assert!(unbound.validate().is_err());
        let mut orphan = state.clone();
        orphan.requests.insert(
            5,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id: 99,
            },
        );
        assert!(orphan.validate().is_err());
        reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
        let mut duplicate = state.admissions[&10].clone();
        duplicate.operation_id = 12;
        duplicate.updated_op = 12;
        state.revision = 12;
        state.admissions.insert(12, duplicate);
        assert!(
            state.validate().is_err(),
            "two bound admissions claim the same slot"
        );
        let duplicate = state.admissions.get_mut(&12).unwrap();
        duplicate.slot = ClusterNodeId::try_from(4).unwrap();
        duplicate.endpoint.ip = "::ffff:10.0.0.9".to_owned();
        assert!(
            state.validate().is_err(),
            "two bound slots share a replica endpoint"
        );
    }

    #[test]
    fn given_a_committed_bind_reply_when_reading_should_tell_bound_from_refused() {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let bound = state.bind(&bind(10, 77), &server(11), at(START_US));
        let expected = ManageClusterResponse {
            operation_id: 10,
            revision: 11,
            node_id: 3,
            existing: false,
        };
        assert!(matches!(
            NodeBinding::try_from(&bound.to_reply_body()[..]),
            Ok(NodeBinding::Bound(response)) if response == expected
        ));
        let refused = state.bind(&bind(10, 78), &server(12), at(START_US));
        assert!(matches!(
            NodeBinding::try_from(&refused.to_reply_body()[..]),
            Ok(NodeBinding::Refused(IggyError::ClusterAdmissionRefused))
        ));
        assert!(NodeBinding::try_from(&[0u8, 0][..]).is_err());
    }

    #[test]
    fn given_admissions_in_every_state_when_listing_bound_nodes_should_list_bound_disks_in_slot_order()
     {
        let bound_slots = |state: &ClusterState| {
            state
                .bound_nodes()
                .map(|admission| admission.slot.get())
                .collect::<Vec<_>>()
        };
        let mut state = bound_cluster();
        assert_eq!(bound_slots(&state), [3, 5]);

        let pending = admission_from(14, state.revision, None, "10.0.0.11");
        assert_eq!(
            reply(&state.manage(&pending, &client(14), at(START_US))).node_id,
            4
        );
        assert_eq!(
            bound_slots(&state),
            [3, 5],
            "a pending admission has no disk yet"
        );
        reply(&state.bind(&bind(14, 79), &server(15), at(START_US)));
        assert_eq!(bound_slots(&state), [3, 4, 5]);

        let cancelled = admission_from(16, state.revision, None, "10.0.0.12");
        assert_eq!(
            reply(&state.manage(&cancelled, &client(16), at(START_US))).node_id,
            6
        );
        reply(&state.manage(&cancel(17, 16, 16), &client(17), at(START_US)));
        assert_eq!(
            bound_slots(&state),
            [3, 4, 5],
            "a cancelled admission never gets a disk"
        );
    }

    #[test]
    fn given_a_pending_admission_when_binding_from_another_proposer_or_an_unbound_disk_should_refuse()
     {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let before = state.clone();
        let rows = [
            (
                bind(10, 77),
                ApplyContext {
                    client_id: CLIENT,
                    ..server(11)
                },
                BindClusterNodeResult::Unauthorized,
                "a client session",
            ),
            (
                bind(10, 77),
                ApplyContext {
                    user_id: ADMIN,
                    ..server(11)
                },
                BindClusterNodeResult::Unauthorized,
                "a signed-in user",
            ),
            (
                bind(10, 0),
                server(11),
                BindClusterNodeResult::AdmissionRefused,
                "an unbound disk",
            ),
        ];
        for (request, context, result, rule) in rows {
            let refused = state.bind(&request, &context, at(START_US));
            assert_eq!(refused.code, u32::from(result), "{rule}");
            assert_eq!(state, before, "{rule}");
        }
        reply(&state.bind(&bind(10, 77), &server(11), at(START_US)));
    }

    #[test]
    fn given_a_pending_admission_when_binding_at_its_expiry_should_bind_and_refuse_one_microsecond_later()
     {
        let mut state = ClusterState::default();
        admitted(&mut state, 10);
        let admission = state.admission(10).unwrap();
        assert_eq!(
            admission.state_at(EXPIRES_US),
            ClusterOperationState::Pending
        );
        assert_eq!(
            admission.state_at(EXPIRES_US + 1),
            ClusterOperationState::Expired
        );
        let late = state
            .clone()
            .bind(&bind(10, 77), &server(11), at(EXPIRES_US + 1));
        assert_refused(&late, BindClusterNodeResult::AdmissionRefused);
        reply(&state.bind(&bind(10, 77), &server(11), at(EXPIRES_US)));
    }

    /// A bound node keeps its slot also once the static roster names it, as
    /// after it was promoted to a replica.
    #[test]
    fn given_bound_nodes_when_admitting_another_should_hand_out_only_a_free_slot() {
        const PROMOTED_ROSTER: u32 = 0b1111;
        let state = bound_cluster();
        let admit = |static_roster: u32, requested_slot: Option<u8>| {
            let mut request = admission_from(20, state.revision, requested_slot, "10.0.0.12");
            request.static_roster = static_roster;
            state.clone().manage(&request, &client(20), at(START_US))
        };
        for static_roster in [STATIC_ROSTER, PROMOTED_ROSTER] {
            assert_eq!(
                reply(&admit(static_roster, None)).node_id,
                4,
                "roster {static_roster:#b}"
            );
            for taken in [3, 5] {
                assert_eq!(
                    admit(static_roster, Some(taken)).code,
                    u32::from(ManageClusterResult::NodeConflict),
                    "roster {static_roster:#b}, slot {taken}"
                );
            }
        }
    }

    #[test]
    fn given_a_history_past_either_limit_when_validating_should_refuse_it_as_above_the_limit() {
        const HISTORY_LIMIT: &str = "cluster history above its limit";
        let full = full_history();
        full.validate()
            .expect("a history at both limits is consistent");

        let mut admissions_over = full.clone();
        let operation_id = MAX_CLUSTER_OPERATIONS as u64 + 1;
        let mut record = admitted_record(operation_id);
        record.state = AdmissionState::Cancelled;
        record.verifier = None;
        admissions_over.admissions.insert(operation_id, record);
        admissions_over.revision = operation_id;
        let mut requests_over = full;
        requests_over.requests.insert(
            u128::MAX,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id: 2,
            },
        );
        for (state, rule) in [
            (admissions_over, "one admission too many"),
            (requests_over, "one request too many"),
        ] {
            assert!(
                matches!(
                    state.validate(),
                    Err(SnapshotError::InvalidState(HISTORY_LIMIT))
                ),
                "{rule}"
            );
        }
    }

    #[test]
    fn given_a_third_bound_node_when_validating_should_refuse_a_slot_or_endpoint_already_bound() {
        const SHARED: &str = "bound admissions share a slot or replica endpoint";
        let mut valid = bound_cluster();
        bound_admission(&mut valid, 14, 4, "10.0.0.11");
        valid
            .validate()
            .expect("three bound nodes on their own slots and endpoints");

        let mut same_slot = valid.clone();
        same_slot.admissions.get_mut(&14).unwrap().slot = ClusterNodeId::try_from(5).unwrap();
        let mut same_endpoint = valid;
        same_endpoint.admissions.get_mut(&14).unwrap().endpoint.ip = "10.0.0.9".to_owned();
        for (state, rule) in [
            (same_slot, "the slot of the first node"),
            (same_endpoint, "the endpoint of the first node"),
        ] {
            assert!(
                matches!(state.validate(), Err(SnapshotError::InvalidState(SHARED))),
                "{rule}"
            );
        }
    }

    /// An admission of `10.0.0.9` into a three node static roster.
    pub fn admission_request(
        request_id: u128,
        expected_revision: u64,
        requested_slot: Option<u8>,
        expires_at_us: u64,
    ) -> ManageClusterResolvedRequest {
        ManageClusterResolvedRequest {
            static_roster: STATIC_ROSTER,
            request: ManageClusterRequest {
                request_id,
                expected_revision,
                action: WireClusterAction::AdmitNode(WireAdmitNode {
                    requested_slot,
                    endpoint: endpoint("10.0.0.9"),
                    rack: None,
                    grant_verifier: GRANT_VERIFIER,
                    expires_at_us,
                }),
            },
        }
    }

    fn admission_from(
        request_id: u128,
        expected_revision: u64,
        requested_slot: Option<u8>,
        ip: &str,
    ) -> ManageClusterResolvedRequest {
        let mut request =
            admission_request(request_id, expected_revision, requested_slot, EXPIRES_US);
        if let WireClusterAction::AdmitNode(admission) = &mut request.request.action {
            admission.endpoint = endpoint(ip);
        }
        request
    }

    pub fn endpoint(ip: &str) -> WireNodeEndpoint {
        WireNodeEndpoint {
            name: WireName::new("joiner").unwrap(),
            ip: WireName::new(ip).unwrap(),
            tcp: 8090,
            quic: 0,
            http: 3000,
            websocket: 0,
            replica: 8091,
        }
    }

    pub fn cancel(
        request_id: u128,
        expected_revision: u64,
        operation_id: u64,
    ) -> ManageClusterResolvedRequest {
        ManageClusterResolvedRequest {
            static_roster: STATIC_ROSTER,
            request: ManageClusterRequest {
                request_id,
                expected_revision,
                action: WireClusterAction::CancelAdmission { operation_id },
            },
        }
    }

    fn bind(operation_id: u64, storage_incarnation: u128) -> BindClusterNodeRequest {
        BindClusterNodeRequest {
            operation_id,
            storage_incarnation,
        }
    }

    fn client(op: u64) -> ApplyContext {
        ApplyContext {
            metadata_op: op,
            client_id: CLIENT,
            session: 1,
            request: 1,
            user_id: ADMIN,
        }
    }

    fn server(op: u64) -> ApplyContext {
        ApplyContext {
            metadata_op: op,
            ..ApplyContext::default()
        }
    }

    fn at(micros: u64) -> IggyTimestamp {
        IggyTimestamp::from(micros)
    }

    fn reply(reply: &ApplyReply) -> ManageClusterResponse {
        assert_eq!(reply.code, 0, "refused with {}", reply.code);
        ManageClusterResponse::decode_from(&reply.body).unwrap()
    }

    #[track_caller]
    fn assert_refused(reply: &ApplyReply, result: impl Into<u32>) {
        assert_eq!(reply.code, result.into());
    }

    fn admitted(state: &mut ClusterState, op: u64) -> ManageClusterResolvedRequest {
        let request = admission_request(u128::from(op), state.revision, None, EXPIRES_US);
        reply(&state.manage(&request, &client(op), at(START_US)));
        request
    }

    /// `10.0.0.9` bound to slot 5 by ops 10 and 11, then `10.0.0.10` bound to
    /// slot 3 by ops 12 and 13, so op order and slot order differ.
    pub fn bound_cluster() -> ClusterState {
        let mut state = ClusterState::default();
        bound_admission(&mut state, 10, 5, "10.0.0.9");
        bound_admission(&mut state, 12, 3, "10.0.0.10");
        state
    }

    /// Admits `ip` to `slot` at `op` and binds a disk numbered `op` at the
    /// next op.
    fn bound_admission(state: &mut ClusterState, op: u64, slot: u8, ip: &str) {
        let request = admission_from(u128::from(op), state.revision, Some(slot), ip);
        reply(&state.manage(&request, &client(op), at(START_US)));
        reply(&state.bind(&bind(op, u128::from(op)), &server(op + 1), at(START_US)));
    }

    /// `MAX_CLUSTER_OPERATIONS` cancelled admissions with request records, the
    /// oldest bound, every grant expiring at `EXPIRES_US`.
    fn full_history() -> ClusterState {
        let mut state = ClusterState::default();
        for operation_id in 1..=MAX_CLUSTER_OPERATIONS as u64 {
            let mut record = admitted_record(operation_id);
            if operation_id == 1 {
                record.state = AdmissionState::Bound;
                record.bound_incarnation = StorageIncarnation::from(77);
                record.endpoint = ClusterNodeEndpoint::from(endpoint("10.0.0.8"));
            } else {
                record.state = AdmissionState::Cancelled;
                record.verifier = None;
            }
            for request_id in [u128::from(operation_id), u128::from(operation_id) << 64] {
                state.requests.insert(
                    request_id,
                    RequestRecord {
                        fingerprint: [0; 32],
                        operation_id,
                    },
                );
            }
            state.admissions.insert(operation_id, record);
        }
        state.revision = MAX_CLUSTER_OPERATIONS as u64;
        state
    }

    fn admitted_record(operation_id: u64) -> AdmissionRecord {
        AdmissionRecord {
            operation_id,
            request_id: u128::from(operation_id),
            slot: ClusterNodeId::try_from(3).unwrap(),
            endpoint: ClusterNodeEndpoint::from(endpoint("10.0.0.9")),
            rack: None,
            verifier: Some(JoinGrantVerifier::from([1; 32])),
            bound_incarnation: StorageIncarnation::UNBOUND,
            created_at_us: START_US,
            expires_at_op_timestamp: EXPIRES_US,
            updated_op: operation_id,
            state: AdmissionState::Pending,
        }
    }
}
