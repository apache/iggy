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
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/require"
)

type scalingFixture struct {
	Protocol struct {
		Migration uint32
	}
	Members, Operations, Mutations map[string]json.RawMessage
}

func scalingVectors(t *testing.T) scalingFixture {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "core", "common", "fixtures", "cluster_scaling.json"))
	require.NoError(t, err)
	var fixture scalingFixture
	require.NoError(t, json.Unmarshal(data, &fixture))
	return fixture
}

func vectorBytes(t *testing.T, value json.RawMessage) []byte {
	t.Helper()
	var text string
	require.NoError(t, json.Unmarshal(value, &text))
	body, err := hex.DecodeString(text)
	require.NoError(t, err)
	return body
}

func TestScalingRejectsUnknownOperationTags(t *testing.T) {
	fixture := scalingVectors(t)
	for _, test := range []struct {
		vector  string
		offset  int
		invalid byte
		field   string
	}{
		{"evacuation_removed_0_12_5_hex", 172, 3, "node stop kind"},
		{"activation_nonempty_0_12_5_hex", 266, 7, "movement phase"},
	} {
		t.Run(test.field, func(t *testing.T) {
			data := vectorBytes(t, fixture.Operations[test.vector])
			for _, tag := range []byte{test.invalid, math.MaxUint8} {
				data[test.offset] = tag
				op, err := DeserializeClusterOperation(data, vsr.ProtocolVersion)
				require.Nil(t, op)
				require.ErrorIs(t, err, ierror.ErrInvalidFormat)
				require.ErrorContains(t, err, test.field)
			}
		})
	}
}

func TestScalingResponses(t *testing.T) {
	fixture := scalingVectors(t)
	body := vectorBytes(t, fixture.Members["response_hex"])
	members, err := DeserializeClusterMembers(body)
	require.NoError(t, err)
	require.Equal(t, "fedcba98765432100123456789abcdef", members.ClusterID.String())
	require.Equal(t, uint64(1<<63), members.Observation.ConfigurationEpoch)
	require.Equal(t, uint64(1<<53)+1, members.Revision)
	require.Equal(t, uint64(1<<53)+2, *members.ActiveOperation)
	require.Equal(t, "pg1_AR8AAAAAAAAA", members.Members.Next.String())
	require.Len(t, members.Members.Items, 2)
	require.Zero(t, *members.Members.Items[0].Observation.AnswerAge)
	require.Nil(t, members.Members.Items[1].Observation.AnswerAge)
	require.Equal(t, uint8(31), members.Members.Items[1].NodeID)
	for length := range len(body) {
		_, err := DeserializeClusterMembers(body[:length])
		require.Error(t, err)
	}
	mutation, err := DeserializeClusterMutation(vectorBytes(t, fixture.Mutations["response_hex"]))
	require.NoError(t, err)
	require.Equal(t, &iggcon.ClusterMutation{OperationID: math.MaxUint64, Revision: 1 << 63, NodeID: 31, Existing: true}, mutation)
	for name, version := range map[string]uint32{
		"admission_0_12_3_hex":            vsr.ProtocolVersionMin,
		"admission_0_12_5_hex":            vsr.ProtocolVersion,
		"maintenance_assessed_0_12_4_hex": vsr.PlacementStatusProtocol,
		"evacuation_removed_0_12_4_hex":   vsr.PlacementStatusProtocol,
		"evacuation_removed_0_12_5_hex":   vsr.ProtocolVersion,
		"metadata_transition_0_12_4_hex":  vsr.PlacementStatusProtocol,
		"activation_nonempty_0_12_5_hex":  vsr.ProtocolVersion,
	} {
		t.Run(name, func(t *testing.T) {
			data := vectorBytes(t, fixture.Operations[name])
			protocol := vsr.ServerProtocol(version)
			op, err := DeserializeClusterOperation(data, protocol)
			require.NoError(t, err)
			require.Equal(t, "fedcba98765432100123456789abcdef", op.RequestID.String())
			for length := range len(data) {
				_, err := DeserializeClusterOperation(data[:length], protocol)
				require.Error(t, err)
			}
			_, err = DeserializeClusterOperation(append(data, 0), protocol)
			require.Error(t, err)
			switch op.Kind {
			case iggcon.ClusterOperationKindReleaseActivation:
				require.Equal(t, iggcon.ClusterActivationBlockerReasonDurableCrossing, op.Activation.Blocker.Reason)
				require.Len(t, op.Groups.Items, 2)
				require.Equal(t, &iggcon.ClusterGroupActivation{BarrierOp: 101, Crossed: true}, op.Groups.Items[0].Activation)
				require.Zero(t, op.Groups.Items[1].Activation.BarrierOp)
				_, err = DeserializeClusterOperation(data, vsr.PlacementStatusProtocol)
				require.Error(t, err)
				data[len(data)-1] = 1
				_, err = DeserializeClusterOperation(data, protocol)
				require.Error(t, err)
			case iggcon.ClusterOperationKindMaintenance:
				require.True(t, op.Placement.Stop.Safe)
				require.Equal(t, iggcon.ClusterNodeStopKindAssessed, op.Placement.Stop.Kind)
			case iggcon.ClusterOperationKindEvacuation:
				require.Equal(t, iggcon.ClusterNodeStopKindRemoved, op.Placement.Stop.Kind)
				require.Equal(t, uint64(1<<63)+5, op.Placement.Stop.DecidedOp)
			case iggcon.ClusterOperationKindMetadataMembership:
				require.Equal(t, []uint8{0, 1, 2, 31}, op.Metadata.TargetVoters)
			case iggcon.ClusterOperationKindAdmission:
				require.Equal(t, iggcon.ClusterOperationBlockerAwaitingJoiner, op.Blocker)
			default:
				t.Fatalf("unexpected operation kind %s", op.Kind)
			}
		})
	}
}

func TestScalingRejectsInvalidMutationReplies(t *testing.T) {
	valid := vectorBytes(t, scalingVectors(t).Mutations["response_hex"])
	for length := range len(valid) {
		result, err := DeserializeClusterMutation(valid[:length])
		require.ErrorIs(t, err, ierror.ErrInvalidFormat)
		require.Nil(t, result)
	}
	for _, data := range [][]byte{append(valid, 0), append(valid[:16:16], 32, 0), append(valid[:17:17], 2)} {
		result, err := DeserializeClusterMutation(data)
		require.ErrorIs(t, err, ierror.ErrInvalidFormat)
		require.Nil(t, result)
	}
}

func TestScalingRejectsMismatchedOperationVersions(t *testing.T) {
	fixture := scalingVectors(t)
	data := vectorBytes(t, fixture.Operations["admission_0_12_3_hex"])
	for _, version := range []uint32{vsr.ProtocolVersionMin - 1, vsr.ProtocolVersion + 1} {
		_, err := DeserializeClusterOperation(data, version)
		require.ErrorIs(t, err, ierror.ErrInvalidFormat)
	}
	clear(data[8:24])
	_, err := DeserializeClusterOperation(data, vsr.ProtocolVersionMin)
	require.ErrorIs(t, err, ierror.ErrInvalidFormat)
}

func TestScalingRejectsMigrationStatus(t *testing.T) {
	fixture := scalingVectors(t)
	negotiated := vsr.ServerProtocol(fixture.Protocol.Migration)
	vectors := 0
	for name, value := range fixture.Operations {
		if !strings.HasPrefix(name, "migration_") || !strings.HasSuffix(name, "_0_12_6_hex") {
			continue
		}
		vectors++
		t.Run(name, func(t *testing.T) {
			data := vectorBytes(t, value)
			op, err := DeserializeClusterOperation(data, negotiated)
			require.Nil(t, op)
			require.ErrorIs(t, err, ierror.ErrInvalidFormat)
			require.ErrorContains(t, err, "invalid cluster tag")
			op, err = DeserializeClusterOperation(data, fixture.Protocol.Migration|vsr.RoutesByEpoch)
			require.Nil(t, op)
			require.ErrorIs(t, err, ierror.ErrInvalidFormat)
		})
	}
	require.Equal(t, 11, vectors)
}

func TestScalingMovementBlockers(t *testing.T) {
	for _, test := range []struct {
		name       string
		node, kind byte
		offset     uint64
		reason     iggcon.PartitionStoreBlockerKind
	}{
		{"unverified root", 0, 1, 0, "unverified_root"},
		{"first segment", 31, 2, 0, "unreadable_segment"},
		{"last segment", 31, 2, math.MaxUint64, "unreadable_segment"},
		{"node without reason", 1, 0, 0, ""},
		{"reason without node", 255, 1, 0, ""},
		{"invalid node", 32, 1, 0, ""},
		{"offset without segment", 1, 1, 9, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			const movementFields = 1 + 8 + 8 + 4 + 1 + 8 + 8 + 1 + 4 + 4 + 4
			data := make([]byte, movementFields, movementFields+10)
			data[0] = 2
			data = binary.LittleEndian.AppendUint64(append(data, test.node, test.kind), test.offset)
			reader := changeReader{data: data}
			movement := reader.readMovement()
			if test.reason == "" {
				require.ErrorIs(t, reader.err, ierror.ErrInvalidFormat)
				return
			}
			require.NoError(t, reader.err)
			require.Zero(t, reader.remaining())
			require.NotNil(t, movement)
			require.Equal(t, &iggcon.ClusterStoreBlocker{Node: test.node, Reason: iggcon.PartitionStoreBlocker{Kind: test.reason, StartOffset: test.offset}}, movement.StoreBlocker)
		})
	}
}

func TestScalingLegacyAdmissionsRejectPlacementFields(t *testing.T) {
	fixture := scalingVectors(t)
	for _, test := range []struct {
		field  string
		offset int
	}{
		{"kind", 24},
		{"state", 25},
		{"blocker", 75},
	} {
		t.Run(test.field, func(t *testing.T) {
			body := vectorBytes(t, fixture.Operations["admission_0_12_3_hex"])
			body[test.offset] = 8
			result, err := DeserializeClusterOperation(body, vsr.ProtocolVersionMin)
			require.ErrorIs(t, err, ierror.ErrInvalidFormat)
			require.Nil(t, result)
		})
	}
}

func TestScalingPlacementPreservesBlockedGroupAndRequiresStopNode(t *testing.T) {
	const (
		hasBlockedGroup = 160
		stopNode        = 173
	)
	body := vectorBytes(t, scalingVectors(t).Operations["evacuation_removed_0_12_5_hex"])
	body[hasBlockedGroup] = 1
	binary.LittleEndian.PutUint64(body[hasBlockedGroup+1:], math.MaxUint64)
	op, err := DeserializeClusterOperation(body, vsr.ProtocolVersion)
	require.NoError(t, err)
	require.NotNil(t, op.Placement)
	require.NotNil(t, op.Placement.BlockedGroup)
	require.True(t, op.Placement.Stop.Safe)
	require.Equal(t, uint64(math.MaxUint64), *op.Placement.BlockedGroup)
	body[stopNode] = math.MaxUint8
	op, err = DeserializeClusterOperation(body, vsr.ProtocolVersion)
	require.ErrorIs(t, err, ierror.ErrInvalidFormat)
	require.ErrorContains(t, err, "node stop has no node")
	require.Nil(t, op)
}
