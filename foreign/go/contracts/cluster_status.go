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

package iggcon

type ClusterMemberIntent string

const (
	ClusterMemberIntentVoter   ClusterMemberIntent = "voter"
	ClusterMemberIntentLearner ClusterMemberIntent = "learner"
)

type ClusterCommittedRole string

const (
	ClusterCommittedRoleNone    ClusterCommittedRole = "none"
	ClusterCommittedRoleVoter   ClusterCommittedRole = "voter"
	ClusterCommittedRoleLearner ClusterCommittedRole = "learner"
)

type ClusterReachability string

const (
	ClusterReachabilityUnknown     ClusterReachability = "unknown"
	ClusterReachabilityReachable   ClusterReachability = "reachable"
	ClusterReachabilityUnreachable ClusterReachability = "unreachable"
)

type ClusterObserverRole string

const (
	ClusterObserverRoleUnknown ClusterObserverRole = "unknown"
	ClusterObserverRolePrimary ClusterObserverRole = "primary"
	ClusterObserverRoleBackup  ClusterObserverRole = "backup"
	ClusterObserverRoleLearner ClusterObserverRole = "learner"
)

type ClusterOperationKind string

const (
	ClusterOperationKindAdmission          ClusterOperationKind = "admission"
	ClusterOperationKindPartitionMove      ClusterOperationKind = "partition_move"
	ClusterOperationKindEvacuation         ClusterOperationKind = "evacuation"
	ClusterOperationKindRedistribution     ClusterOperationKind = "redistribution"
	ClusterOperationKindReplacement        ClusterOperationKind = "replacement"
	ClusterOperationKindMaintenance        ClusterOperationKind = "maintenance"
	ClusterOperationKindMetadataMembership ClusterOperationKind = "metadata_membership"
	ClusterOperationKindReleaseActivation  ClusterOperationKind = "release_activation"
)

type ClusterOperationState string

const (
	ClusterOperationStatePending    ClusterOperationState = "pending"
	ClusterOperationStateBound      ClusterOperationState = "bound"
	ClusterOperationStateCancelled  ClusterOperationState = "cancelled"
	ClusterOperationStateExpired    ClusterOperationState = "expired"
	ClusterOperationStateInProgress ClusterOperationState = "in_progress"
	ClusterOperationStateCompleted  ClusterOperationState = "completed"
	ClusterOperationStateAbandoned  ClusterOperationState = "abandoned"
)

type ClusterOperationBlocker string

const (
	ClusterOperationBlockerNone                        ClusterOperationBlocker = "none"
	ClusterOperationBlockerAwaitingJoiner              ClusterOperationBlocker = "awaiting_joiner"
	ClusterOperationBlockerExpired                     ClusterOperationBlocker = "expired"
	ClusterOperationBlockerNoEligibleDestination       ClusterOperationBlocker = "no_eligible_destination"
	ClusterOperationBlockerFailureBudget               ClusterOperationBlocker = "failure_budget"
	ClusterOperationBlockerGroupBusy                   ClusterOperationBlocker = "group_busy"
	ClusterOperationBlockerAwaitingMetadataMembership  ClusterOperationBlocker = "awaiting_metadata_membership"
	ClusterOperationBlockerAwaitingMoves               ClusterOperationBlocker = "awaiting_moves"
	ClusterOperationBlockerStorageUnknown              ClusterOperationBlocker = "storage_unknown"
	ClusterOperationBlockerHistoryFull                 ClusterOperationBlocker = "history_full"
	ClusterOperationBlockerPrimaryDuties               ClusterOperationBlocker = "primary_duties"
	ClusterOperationBlockerUnavailableVoter            ClusterOperationBlocker = "unavailable_voter"
	ClusterOperationBlockerRackLoss                    ClusterOperationBlocker = "rack_loss"
	ClusterOperationBlockerUniqueRepairSource          ClusterOperationBlocker = "unique_repair_source"
	ClusterOperationBlockerStoreDuty                   ClusterOperationBlocker = "store_duty"
	ClusterOperationBlockerConfigurationEpochExhausted ClusterOperationBlocker = "configuration_epoch_exhausted"
)

type ClusterPlacementPhase string

const (
	ClusterPlacementPhaseAwaitingMetadataMembership ClusterPlacementPhase = "awaiting_metadata_membership"
	ClusterPlacementPhaseMoving                     ClusterPlacementPhase = "moving"
	ClusterPlacementPhaseCompleted                  ClusterPlacementPhase = "completed"
	ClusterPlacementPhaseCancelled                  ClusterPlacementPhase = "cancelled"
	ClusterPlacementPhaseMaintaining                ClusterPlacementPhase = "maintaining"
)

type ClusterGroupMovePhase string

const (
	ClusterGroupMovePhasePlanned      ClusterGroupMovePhase = "planned"
	ClusterGroupMovePhaseStaging      ClusterGroupMovePhase = "staging"
	ClusterGroupMovePhaseCutCommitted ClusterGroupMovePhase = "cut_committed"
	ClusterGroupMovePhaseConfirmed    ClusterGroupMovePhase = "confirmed"
	ClusterGroupMovePhaseCompleted    ClusterGroupMovePhase = "completed"
	ClusterGroupMovePhaseAbandoned    ClusterGroupMovePhase = "abandoned"
)

type ClusterNodeStopKind string

const (
	ClusterNodeStopKindRemoved  ClusterNodeStopKind = "removed"
	ClusterNodeStopKindAssessed ClusterNodeStopKind = "assessed"
)

type ClusterActivationBlockerReason string

const (
	ClusterActivationBlockerReasonReadiness       ClusterActivationBlockerReason = "readiness"
	ClusterActivationBlockerReasonDurableCrossing ClusterActivationBlockerReason = "durable_crossing"
)

type ClusterOperationChoice string

const (
	ClusterOperationChoiceCancel      ClusterOperationChoice = "cancel"
	ClusterOperationChoiceWait        ClusterOperationChoice = "wait"
	ClusterOperationChoiceAddNode     ClusterOperationChoice = "add_node"
	ClusterOperationChoiceRestoreNode ClusterOperationChoice = "restore_node"
)

type ClusterObservation struct {
	Observer           uint8
	ObserverRole       ClusterObserverRole
	MetadataView       uint32
	ConfigurationEpoch uint64
	ServedAt           uint64
}

type MemberObservation struct {
	Reachability ClusterReachability
	Ready        bool
	AnswerAge    *uint64
}

type ClusterMember struct {
	NodeID             uint8
	Endpoint           ClusterNodeEndpoint
	Rack               *string
	Intent             ClusterMemberIntent
	CommittedRole      ClusterCommittedRole
	StorageIncarnation Unsigned128
	Observation        MemberObservation
}

type ClusterMembers struct {
	ClusterID       Unsigned128
	Revision        uint64
	Observation     ClusterObservation
	ActiveOperation *uint64
	Members         Page[ClusterMember]
}

type ClusterOperation struct {
	OperationID      uint64
	RequestID        ClusterRequestID
	Kind             ClusterOperationKind
	State            ClusterOperationState
	Revision         uint64
	NodeID           uint8
	CreatedAt        uint64
	ExpiresAt        uint64
	UpdatedOp        uint64
	BoundIncarnation Unsigned128
	Blocker          ClusterOperationBlocker
	Observation      ClusterObservation
	Placement        *ClusterPlacementStatus
	Metadata         *ClusterMetadataTransition
	Activation       *ClusterActivationStatus
	Groups           Page[ClusterGroupProgress]
}

type ClusterPlacementStatus struct {
	Phase             ClusterPlacementPhase
	OperationRevision uint64
	SubjectNodes      []uint8
	AwaitingVoters    []uint8
	GroupsRemaining   uint64
	MovesInFlight     uint32
	MovesStarted      uint64
	MovesCompleted    uint64
	MovesAbandoned    uint64
	LastProgressOp    uint64
	BlockedGroup      *uint64
	BlockedNode       *uint8
	Choices           []ClusterOperationChoice
	Cancellable       bool
	Stop              *ClusterNodeStop
}

type ClusterNodeStop struct {
	Kind        ClusterNodeStopKind
	NodeID      uint8
	Incarnation Unsigned128
	DecidedOp   uint64
	Safe        bool
	Primaries   uint32
	Revision    uint64
}

type ClusterMetadataTransition struct {
	Phase        ClusterGroupMovePhase
	TargetEpoch  uint64
	SourceVoters []uint8
	TargetVoters []uint8
	PrimaryNode  uint8
	StagedNodes  []uint8
	CutOp        uint64
	ConfirmOp    uint64
}

type ClusterGroupProgress struct {
	Namespace       uint64
	CreatedRevision uint64
	View            uint32
	Commit          uint64
	Age             uint64
	Stale           bool
	Movement        *ClusterGroupMovement
	Activation      *ClusterGroupActivation
}

type ClusterGroupMovement struct {
	Phase            ClusterGroupMovePhase
	OperationID      uint64
	TargetEpoch      uint64
	TargetNodes      []uint8
	PrimaryNode      *uint8
	CutOp            uint64
	ConfirmOp        uint64
	WitnessesNeeded  uint8
	WitnessesPresent []uint8
	MissingNodes     []uint8
	ReleasedNodes    []uint8
	StoreBlocker     *ClusterStoreBlocker
}

type ClusterStoreBlocker struct {
	Node   uint8
	Reason PartitionStoreBlocker
}

type PartitionStoreBlockerKind string

const (
	PartitionStoreBlockerKindUnverifiedRoot    PartitionStoreBlockerKind = "unverified_root"
	PartitionStoreBlockerKindUnreadableSegment PartitionStoreBlockerKind = "unreadable_segment"
)

type PartitionStoreBlocker struct {
	Kind        PartitionStoreBlockerKind
	StartOffset uint64
}

type ClusterGroupActivation struct {
	BarrierOp uint64
	Crossed   bool
}

type ClusterActivationStatus struct {
	SourceLevel      uint32
	TargetLevel      uint32
	GroupsTotal      uint64
	GroupsCrossed    uint64
	UsedEntries      uint64
	ReservedEntries  uint64
	RemainingEntries uint64
	UsedBytes        uint64
	ReservedBytes    uint64
	RemainingBytes   uint64
	Blocker          *ClusterActivationBlocker
}

type ClusterActivationBlocker struct {
	Reason             ClusterActivationBlockerReason
	Namespace          uint64
	Incarnation        uint64
	ConfigurationEpoch uint64
	NodeID             uint8
	StorageIncarnation Unsigned128
}
