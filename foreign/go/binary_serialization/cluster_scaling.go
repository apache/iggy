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

package binaryserialization

import (
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"math"
	"math/bits"
)

var clusterMemberIntentTags = [...]iggcon.ClusterMemberIntent{
	1: iggcon.ClusterMemberIntentVoter,
	2: iggcon.ClusterMemberIntentLearner,
}
var clusterCommittedRoleTags = [...]iggcon.ClusterCommittedRole{
	0: iggcon.ClusterCommittedRoleNone,
	1: iggcon.ClusterCommittedRoleVoter,
	2: iggcon.ClusterCommittedRoleLearner,
}
var clusterReachabilityTags = [...]iggcon.ClusterReachability{
	0: iggcon.ClusterReachabilityUnknown,
	1: iggcon.ClusterReachabilityReachable,
	2: iggcon.ClusterReachabilityUnreachable,
}
var clusterObserverRoleTags = [...]iggcon.ClusterObserverRole{
	0: iggcon.ClusterObserverRoleUnknown,
	1: iggcon.ClusterObserverRolePrimary,
	2: iggcon.ClusterObserverRoleBackup,
	3: iggcon.ClusterObserverRoleLearner,
}
var clusterOperationKindTags = [...]iggcon.ClusterOperationKind{
	1:  iggcon.ClusterOperationKindAdmission,
	8:  iggcon.ClusterOperationKindPartitionMove,
	9:  iggcon.ClusterOperationKindEvacuation,
	10: iggcon.ClusterOperationKindRedistribution,
	11: iggcon.ClusterOperationKindReplacement,
	12: iggcon.ClusterOperationKindMaintenance,
	16: iggcon.ClusterOperationKindMetadataMembership,
	18: iggcon.ClusterOperationKindReleaseActivation,
}
var clusterOperationStateTags = [...]iggcon.ClusterOperationState{
	1:  iggcon.ClusterOperationStatePending,
	2:  iggcon.ClusterOperationStateBound,
	3:  iggcon.ClusterOperationStateCancelled,
	4:  iggcon.ClusterOperationStateExpired,
	8:  iggcon.ClusterOperationStateInProgress,
	9:  iggcon.ClusterOperationStateCompleted,
	10: iggcon.ClusterOperationStateAbandoned,
}
var clusterOperationBlockerTags = [...]iggcon.ClusterOperationBlocker{
	0:  iggcon.ClusterOperationBlockerNone,
	1:  iggcon.ClusterOperationBlockerAwaitingJoiner,
	2:  iggcon.ClusterOperationBlockerExpired,
	8:  iggcon.ClusterOperationBlockerNoEligibleDestination,
	9:  iggcon.ClusterOperationBlockerFailureBudget,
	10: iggcon.ClusterOperationBlockerGroupBusy,
	11: iggcon.ClusterOperationBlockerAwaitingMetadataMembership,
	12: iggcon.ClusterOperationBlockerAwaitingMoves,
	13: iggcon.ClusterOperationBlockerStorageUnknown,
	14: iggcon.ClusterOperationBlockerHistoryFull,
	15: iggcon.ClusterOperationBlockerPrimaryDuties,
	16: iggcon.ClusterOperationBlockerUnavailableVoter,
	17: iggcon.ClusterOperationBlockerRackLoss,
	18: iggcon.ClusterOperationBlockerUniqueRepairSource,
	19: iggcon.ClusterOperationBlockerStoreDuty,
	20: iggcon.ClusterOperationBlockerConfigurationEpochExhausted,
}
var clusterPlacementPhaseTags = [...]iggcon.ClusterPlacementPhase{
	1: iggcon.ClusterPlacementPhaseAwaitingMetadataMembership,
	2: iggcon.ClusterPlacementPhaseMoving,
	3: iggcon.ClusterPlacementPhaseCompleted,
	4: iggcon.ClusterPlacementPhaseCancelled,
	5: iggcon.ClusterPlacementPhaseMaintaining,
}
var clusterGroupMovePhaseTags = [...]iggcon.ClusterGroupMovePhase{
	1: iggcon.ClusterGroupMovePhasePlanned,
	2: iggcon.ClusterGroupMovePhaseStaging,
	3: iggcon.ClusterGroupMovePhaseCutCommitted,
	4: iggcon.ClusterGroupMovePhaseConfirmed,
	5: iggcon.ClusterGroupMovePhaseCompleted,
	6: iggcon.ClusterGroupMovePhaseAbandoned,
}
var clusterNodeStopKindTags = [...]iggcon.ClusterNodeStopKind{
	1: iggcon.ClusterNodeStopKindRemoved,
	2: iggcon.ClusterNodeStopKindAssessed,
}
var clusterActivationBlockerReasonTags = [...]iggcon.ClusterActivationBlockerReason{
	1: iggcon.ClusterActivationBlockerReasonReadiness,
	2: iggcon.ClusterActivationBlockerReasonDurableCrossing,
}
var clusterOperationChoiceTags = [...]iggcon.ClusterOperationChoice{
	1: iggcon.ClusterOperationChoiceCancel,
	2: iggcon.ClusterOperationChoiceWait,
	4: iggcon.ClusterOperationChoiceAddNode,
	8: iggcon.ClusterOperationChoiceRestoreNode,
}

func DeserializeClusterMutation(data []byte) (*iggcon.ClusterMutation, error) {
	reader := &changeReader{data: data}
	result := &iggcon.ClusterMutation{
		OperationID: reader.readUint64(), Revision: reader.readUint64(),
		NodeID: reader.readClusterNode(), Existing: reader.readFlag(),
	}
	if reader.err != nil {
		return nil, reader.err
	}
	if reader.remaining() != 0 {
		return nil, ierror.ErrInvalidFormat
	}
	return result, nil
}

func DeserializeClusterMembers(data []byte) (*iggcon.ClusterMembers, error) {
	reader := &changeReader{data: data}
	result := &iggcon.ClusterMembers{
		ClusterID:   reader.readUnsigned128(),
		Revision:    reader.readUint64(),
		Observation: reader.readClusterObservation(),
	}
	if active := reader.readUint64(); active != 0 {
		result.ActiveOperation = &active
	}
	if reader.err != nil {
		return nil, reader.err
	}
	page, err := deserializePage(data[reader.position:], readClusterMember)
	if err != nil {
		return nil, err
	}
	result.Members = *page
	return result, nil
}

func DeserializeClusterOperation(data []byte, protocol uint32) (*iggcon.ClusterOperation, error) {
	version := protocol &^ vsr.RoutesByEpoch
	if version < vsr.ProtocolVersionMin || version > vsr.ProtocolVersion {
		return nil, ierror.ErrInvalidFormat
	}
	extended := version >= vsr.PlacementStatusProtocol
	reader := &changeReader{data: data}
	result := &iggcon.ClusterOperation{
		OperationID: reader.readUint64(), RequestID: iggcon.ClusterRequestID(reader.readUnsigned128()),
		Kind:     readClusterTag(reader, clusterOperationKindTags[:]),
		State:    readClusterTag(reader, clusterOperationStateTags[:]),
		Revision: reader.readUint64(), NodeID: reader.readClusterNode(),
		CreatedAt: reader.readUint64(), ExpiresAt: reader.readUint64(), UpdatedOp: reader.readUint64(),
		BoundIncarnation: reader.readUnsigned128(), Blocker: readClusterTag(reader, clusterOperationBlockerTags[:]),
		Observation: reader.readClusterObservation(),
	}
	if reader.err != nil {
		return nil, reader.err
	}
	if result.RequestID == (iggcon.ClusterRequestID{}) {
		return nil, ierror.ErrInvalidFormat
	}
	if !extended {
		if result.Kind != iggcon.ClusterOperationKindAdmission {
			return nil, ierror.ErrInvalidFormat
		}
		switch result.State {
		case iggcon.ClusterOperationStatePending, iggcon.ClusterOperationStateBound, iggcon.ClusterOperationStateCancelled, iggcon.ClusterOperationStateExpired:
		default:
			return nil, ierror.ErrInvalidFormat
		}
		switch result.Blocker {
		case iggcon.ClusterOperationBlockerNone, iggcon.ClusterOperationBlockerAwaitingJoiner, iggcon.ClusterOperationBlockerExpired:
		default:
			return nil, ierror.ErrInvalidFormat
		}
	}
	if extended && reader.readFlag() {
		result.Placement = reader.readPlacement()
	}
	if extended && reader.readFlag() {
		result.Metadata = &iggcon.ClusterMetadataTransition{
			Phase:        readClusterTag(reader, clusterGroupMovePhaseTags[:]),
			TargetEpoch:  reader.readUint64(),
			SourceVoters: reader.readNodeMask(), TargetVoters: reader.readNodeMask(),
			PrimaryNode: reader.readClusterNode(), StagedNodes: reader.readNodeMask(),
			CutOp: reader.readUint64(), ConfirmOp: reader.readUint64(),
		}
	}
	activation := result.Kind == iggcon.ClusterOperationKindReleaseActivation
	if activation {
		if version < vsr.ReleaseActivationProtocol {
			return nil, ierror.ErrInvalidFormat
		}
		result.Activation = reader.readActivation()
	}
	if reader.err != nil {
		return nil, reader.err
	}
	groups, err := deserializePage(data[reader.position:], func(payload []byte, position int) (iggcon.ClusterGroupProgress, int, error) {
		groupReader := &changeReader{data: payload, position: position}
		group := iggcon.ClusterGroupProgress{
			Namespace: groupReader.readUint64(), CreatedRevision: groupReader.readUint64(),
			View: groupReader.readUint32(), Commit: groupReader.readUint64(),
			Age: groupReader.readUint64(), Stale: groupReader.readFlag(),
		}
		if extended {
			group.Movement = groupReader.readMovement()
		}
		if activation {
			group.Activation = &iggcon.ClusterGroupActivation{BarrierOp: groupReader.readUint64(), Crossed: groupReader.readFlag()}
			if group.Activation.Crossed && group.Activation.BarrierOp == 0 {
				groupReader.fail("crossed activation group has no barrier")
			}
		}
		return group, groupReader.position - position, groupReader.err
	})
	if err != nil {
		return nil, err
	}
	result.Groups = *groups
	return result, nil
}

func readClusterTag[T ~string](reader *changeReader, tags []T) T {
	tag := int(reader.readUint8())
	if tag >= len(tags) || tags[tag] == "" {
		reader.fail("invalid cluster tag %d at offset %d", tag, reader.position-1)
		return ""
	}
	return tags[tag]
}

func (reader *changeReader) readClusterNode() uint8 {
	return reader.readCode("node id", 31)
}

func (reader *changeReader) readOptionalNode() *uint8 {
	node := reader.readUint8()
	if node == 255 {
		return nil
	}
	if node >= 32 {
		reader.fail("invalid cluster node %d", node)
	}
	return &node
}

func (reader *changeReader) readNodeMask() []uint8 {
	mask := reader.readUint32()
	nodes := make([]uint8, 0, bits.OnesCount32(mask))
	for mask != 0 {
		nodes = append(nodes, uint8(bits.TrailingZeros32(mask)))
		mask &= mask - 1
	}
	return nodes
}

func (reader *changeReader) readClusterObservation() iggcon.ClusterObservation {
	return iggcon.ClusterObservation{
		MetadataView: reader.readUint32(), ConfigurationEpoch: reader.readUint64(),
		Observer: reader.readClusterNode(), ObserverRole: readClusterTag(reader, clusterObserverRoleTags[:]),
		ServedAt: reader.readUint64(),
	}
}

func readClusterMember(payload []byte, position int) (iggcon.ClusterMember, int, error) {
	reader := &changeReader{data: payload, position: position}
	member := iggcon.ClusterMember{
		NodeID: reader.readClusterNode(),
		Endpoint: iggcon.ClusterNodeEndpoint{
			Name: reader.readName(), IP: reader.readName(),
			TCP: reader.readUint16(), QUIC: reader.readUint16(),
			HTTP: reader.readUint16(), WebSocket: reader.readUint16(), Replica: reader.readUint16(),
		},
	}
	if reader.remaining() > 0 && reader.data[reader.position] != 0 {
		rack := reader.readName()
		member.Rack = &rack
	} else {
		reader.readUint8()
	}
	member.Intent = readClusterTag(reader, clusterMemberIntentTags[:])
	member.CommittedRole = readClusterTag(reader, clusterCommittedRoleTags[:])
	member.StorageIncarnation = reader.readUnsigned128()
	member.Observation.Reachability = readClusterTag(reader, clusterReachabilityTags[:])
	member.Observation.Ready = reader.readFlag()
	if age := reader.readUint64(); age != math.MaxUint64 {
		member.Observation.AnswerAge = &age
	}
	return member, reader.position - position, reader.err
}

func (reader *changeReader) readPlacement() *iggcon.ClusterPlacementStatus {
	placement := &iggcon.ClusterPlacementStatus{
		Phase:             readClusterTag(reader, clusterPlacementPhaseTags[:]),
		OperationRevision: reader.readUint64(),
		SubjectNodes:      reader.readNodeMask(), AwaitingVoters: reader.readNodeMask(),
		GroupsRemaining: reader.readUint64(), MovesInFlight: reader.readUint32(),
		MovesStarted: reader.readUint64(), MovesCompleted: reader.readUint64(),
		MovesAbandoned: reader.readUint64(), LastProgressOp: reader.readUint64(),
	}
	hasBlocked := reader.readFlag()
	blocked := reader.readUint64()
	if hasBlocked {
		placement.BlockedGroup = &blocked
	}
	placement.BlockedNode = reader.readOptionalNode()
	mask := reader.readCode("operation choices", 15)
	placement.Choices = make([]iggcon.ClusterOperationChoice, 0, bits.OnesCount8(mask))
	for bit := uint8(1); bit <= 8; bit <<= 1 {
		if mask&bit != 0 {
			placement.Choices = append(placement.Choices, clusterOperationChoiceTags[bit])
		}
	}
	placement.Cancellable = reader.readFlag()
	kind := reader.readCode("node stop kind", uint8(len(clusterNodeStopKindTags)-1))
	if reader.err != nil {
		return nil
	}
	node := reader.readOptionalNode()
	safe := reader.readFlag()
	incarnation := reader.readUnsigned128()
	primaries := reader.readUint32()
	decidedOp := reader.readUint64()
	if kind != 0 {
		if node == nil {
			reader.fail("node stop has no node")
			return placement
		}
		stop := &iggcon.ClusterNodeStop{Kind: clusterNodeStopKindTags[kind], NodeID: *node, Safe: safe}
		if stop.Kind == iggcon.ClusterNodeStopKindRemoved {
			stop.Incarnation, stop.DecidedOp = incarnation, decidedOp
		} else {
			stop.Primaries, stop.Revision = primaries, decidedOp
		}
		placement.Stop = stop
	}
	return placement
}

func (reader *changeReader) readMovement() *iggcon.ClusterGroupMovement {
	phase := reader.readCode("movement phase", uint8(len(clusterGroupMovePhaseTags)-1))
	if reader.err != nil {
		return nil
	}
	movement := &iggcon.ClusterGroupMovement{
		Phase:       clusterGroupMovePhaseTags[phase],
		OperationID: reader.readUint64(), TargetEpoch: reader.readUint64(),
		TargetNodes: reader.readNodeMask(), PrimaryNode: reader.readOptionalNode(),
		CutOp: reader.readUint64(), ConfirmOp: reader.readUint64(),
		WitnessesNeeded: reader.readUint8(), WitnessesPresent: reader.readNodeMask(),
		MissingNodes: reader.readNodeMask(), ReleasedNodes: reader.readNodeMask(),
	}
	node := reader.readOptionalNode()
	kind := reader.readCode("store blocker", 2)
	offset := reader.readUint64()
	if (node == nil) != (kind == 0) || kind != 2 && offset != 0 {
		reader.fail("invalid partition store blocker")
	} else if node != nil {
		reason := iggcon.PartitionStoreBlocker{Kind: iggcon.PartitionStoreBlockerKindUnverifiedRoot}
		if kind == 2 {
			reason.Kind = iggcon.PartitionStoreBlockerKindUnreadableSegment
			reason.StartOffset = offset
		}
		movement.StoreBlocker = &iggcon.ClusterStoreBlocker{Node: *node, Reason: reason}
	}
	if phase == 0 {
		return nil
	}
	return movement
}

func (reader *changeReader) readActivation() *iggcon.ClusterActivationStatus {
	status := &iggcon.ClusterActivationStatus{
		SourceLevel: reader.readUint32(), TargetLevel: reader.readUint32(),
		GroupsTotal: reader.readUint64(), GroupsCrossed: reader.readUint64(),
		UsedEntries: reader.readUint64(), ReservedEntries: reader.readUint64(),
		RemainingEntries: reader.readUint64(), UsedBytes: reader.readUint64(),
		ReservedBytes: reader.readUint64(), RemainingBytes: reader.readUint64(),
	}
	if reader.readFlag() {
		status.Blocker = &iggcon.ClusterActivationBlocker{
			Reason:    readClusterTag(reader, clusterActivationBlockerReasonTags[:]),
			Namespace: reader.readUint64(), Incarnation: reader.readUint64(),
			ConfigurationEpoch: reader.readUint64(), NodeID: reader.readClusterNode(),
			StorageIncarnation: reader.readUnsigned128(),
		}
		if status.Blocker.StorageIncarnation.IsZero() {
			reader.fail("activation blocker disk is unbound")
		}
	}
	if status.GroupsTotal == 0 || status.GroupsCrossed > status.GroupsTotal ||
		status.SourceLevel == 0 || status.SourceLevel >= status.TargetLevel ||
		status.GroupsCrossed == status.GroupsTotal && status.Blocker != nil {
		reader.fail("invalid release activation status")
	}
	return status
}
