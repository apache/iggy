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

package iggcon_test

import (
	"encoding"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/require"
)

type scalingFixture struct {
	Protocol struct {
		Min, Placement, Activation uint32
		RoutesByEpoch              uint32 `json:"routes_by_epoch_bit"`
	}
	Grant struct {
		Secret string `json:"secret_hex"`
		Cases  []struct {
			ClusterID string `json:"cluster_id_hex"`
			Verifier  string `json:"verifier_hex"`
		}
	} `json:"join_grant"`
	Members, Operations, Mutations, Routes map[string]json.RawMessage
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
				op, err := binaryserialization.DeserializeClusterOperation(data, vsr.ProtocolVersion)
				require.Nil(t, op)
				require.ErrorIs(t, err, ierror.ErrInvalidFormat)
				require.ErrorContains(t, err, test.field)
			}
		})
	}
}

func TestScalingProtocolsAndRoutes(t *testing.T) {
	fixture := scalingVectors(t)
	require.Equal(t, fixture.Protocol.Min, vsr.ProtocolVersionMin)
	require.Equal(t, fixture.Protocol.Placement, vsr.PlacementStatusProtocol)
	require.Equal(t, fixture.Protocol.Activation, vsr.ProtocolVersion)
	require.Equal(t, fixture.Protocol.RoutesByEpoch, vsr.RoutesByEpoch)
	var route iggcon.PartitionRoute
	legacy := vectorBytes(t, fixture.Routes["legacy_105_hex"])
	current := vectorBytes(t, fixture.Routes["epoch_110_hex"])
	require.NoError(t, route.UnmarshalEpochBinary(current))
	require.Equal(t, uint64(math.MaxUint64), route.ConfigurationEpoch)
	require.Equal(t, uint64(1<<63), route.MetadataOp)
	require.Equal(t, uint8(31), route.PrimaryReplica)
	require.Error(t, route.UnmarshalBinary(current))
	require.Error(t, route.UnmarshalEpochBinary(legacy))
	require.NoError(t, route.UnmarshalBinary(legacy))
	require.Zero(t, route.ConfigurationEpoch)
	require.Equal(t, uint32(7), route.View)
}

func TestScalingGrantAndRequests(t *testing.T) {
	fixture := scalingVectors(t)
	secret, err := iggcon.ParseJoinGrantSecret(fixture.Grant.Secret)
	require.NoError(t, err)
	require.Equal(t, fixture.Grant.Secret, secret.ExposeHex())
	require.NotContains(t, fmt.Sprintf("%s %+v %#v %x", secret, secret, secret, secret), fixture.Grant.Secret)
	for _, test := range fixture.Grant.Cases {
		cluster, err := iggcon.ParseClusterRequestID(test.ClusterID)
		require.NoError(t, err)
		verifier := secret.Verifier(iggcon.Unsigned128(cluster))
		require.Equal(t, test.Verifier, verifier.Hex())
		require.NotContains(t, fmt.Sprintf("%#v", verifier), test.Verifier)
	}
	_, err = iggcon.ParseJoinGrantSecret(fixture.Grant.Secret[:63] + "z")
	require.ErrorIs(t, err, ierror.ErrInvalidFormat)
	id, err := iggcon.ParseClusterRequestID("fedcba98765432100123456789abcdef")
	require.NoError(t, err)
	require.NotEqual(t, iggcon.ClusterRequestID{}, iggcon.NewClusterRequestID())
	_, err = iggcon.ParseClusterRequestID(strings.Repeat("0", 32))
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	revision := uint64(1<<53) + 1
	query := iggcon.NewPageQuery()
	body, err := query.AppendBinary(nil)
	require.NoError(t, err)
	require.Equal(t, vectorBytes(t, fixture.Members["request_hex"]), body)
	var selectors map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(fixture.Operations["selectors"], &selectors))
	for name, selector := range map[string]iggcon.ClusterOperationSelector{
		"active_hex": {}, "operation_hex": {OperationID: &revision}, "request_hex": {RequestID: &id},
	} {
		selection, err := selector.MarshalBinary()
		require.NoError(t, err)
		body, err := query.AppendBinary(selection)
		require.NoError(t, err)
		require.Equal(t, vectorBytes(t, selectors[name]), body)
	}
	slot := uint8(31)
	rack := "rack-z"
	endpoint := iggcon.ClusterNodeEndpoint{Name: "joiner-31", IP: "10.0.0.31", TCP: 8090, QUIC: 8080, HTTP: 3000, WebSocket: 8092, Replica: 8091}
	cases := map[string]encoding.BinaryMarshaler{
		"admit_hex":            iggcon.AdmitClusterNode{RequestID: id, ExpectedRevision: revision, RequestedSlot: &slot, Endpoint: endpoint, Rack: &rack, GrantVerifier: secret.Verifier(iggcon.Unsigned128(id)), ExpiresAtUS: 1700000060000000},
		"cancel_hex":           iggcon.CancelClusterAdmission{RequestID: id, ExpectedRevision: revision, OperationID: 1 << 63},
		"move_partition_hex":   iggcon.MoveClusterPartition{RequestID: id, ExpectedRevision: revision, StreamID: 3, TopicID: 4, PartitionID: 5, TargetNodes: []uint8{31, 1, 2}, PrimaryNode: 31},
		"evacuate_hex":         iggcon.EvacuateClusterNode{RequestID: id, ExpectedRevision: revision, NodeID: 2},
		"redistribute_hex":     iggcon.RedistributeClusterNodes{RequestID: id, ExpectedRevision: revision, NodeIDs: []uint8{3, 31}},
		"replace_hex":          iggcon.ReplaceClusterNode{RequestID: id, ExpectedRevision: revision, NodeID: 2, SpareNodeID: 31},
		"maintain_hex":         iggcon.MaintainClusterNode{RequestID: id, ExpectedRevision: revision, NodeID: 1},
		"promote_voters_hex":   iggcon.PromoteMetadataVoters{RequestID: id, ExpectedRevision: revision, Nodes: []uint8{31, 4}, PrimaryNode: 31},
		"remove_voter_hex":     iggcon.RemoveMetadataVoter{RequestID: id, ExpectedRevision: revision, Node: 2, PrimaryNode: 0},
		"activate_release_hex": iggcon.ActivateRelease{RequestID: id, ExpectedRevision: revision, SourceLevel: 1, TargetLevel: 2},
	}
	for name, request := range cases {
		body, err := request.MarshalBinary()
		require.NoError(t, err, name)
		require.Equal(t, vectorBytes(t, fixture.Mutations[name]), body, name)
	}
	_, err = iggcon.MaintainClusterNode{RequestID: id, NodeID: 32}.MarshalBinary()
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
}

func TestScalingResponses(t *testing.T) {
	fixture := scalingVectors(t)
	body := vectorBytes(t, fixture.Members["response_hex"])
	members, err := binaryserialization.DeserializeClusterMembers(body)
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
		_, err := binaryserialization.DeserializeClusterMembers(body[:length])
		require.Error(t, err)
	}
	mutation, err := binaryserialization.DeserializeClusterMutation(vectorBytes(t, fixture.Mutations["response_hex"]))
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
			op, err := binaryserialization.DeserializeClusterOperation(data, protocol)
			require.NoError(t, err)
			require.Equal(t, "fedcba98765432100123456789abcdef", op.RequestID.String())
			for length := range len(data) {
				_, err := binaryserialization.DeserializeClusterOperation(data[:length], protocol)
				require.Error(t, err)
			}
			_, err = binaryserialization.DeserializeClusterOperation(append(data, 0), protocol)
			require.Error(t, err)
			switch op.Kind {
			case iggcon.ClusterOperationKindReleaseActivation:
				require.Equal(t, iggcon.ClusterActivationBlockerReasonDurableCrossing, op.Activation.Blocker.Reason)
				require.Len(t, op.Groups.Items, 2)
				require.Equal(t, &iggcon.ClusterGroupActivation{BarrierOp: 101, Crossed: true}, op.Groups.Items[0].Activation)
				require.Zero(t, op.Groups.Items[1].Activation.BarrierOp)
				_, err = binaryserialization.DeserializeClusterOperation(data, vsr.PlacementStatusProtocol)
				require.Error(t, err)
				data[len(data)-1] = 1
				_, err = binaryserialization.DeserializeClusterOperation(data, protocol)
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
