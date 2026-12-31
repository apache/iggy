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

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/require"
)

type scalingFixture struct {
	Protocol struct {
		Min, Placement, Activation, Migration uint32
		RoutesByEpoch                         uint32 `json:"routes_by_epoch_bit"`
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

func TestScalingProtocolsAndRoutes(t *testing.T) {
	fixture := scalingVectors(t)
	require.Equal(t, fixture.Protocol.Min, vsr.ProtocolVersionMin)
	require.Equal(t, fixture.Protocol.Placement, vsr.PlacementStatusProtocol)
	require.Equal(t, fixture.Protocol.Activation, vsr.ProtocolVersion)
	require.Equal(t, fixture.Protocol.RoutesByEpoch, vsr.RoutesByEpoch)
	require.Greater(t, fixture.Protocol.Migration, vsr.ProtocolVersion)
	require.Equal(t, vsr.ProtocolVersion|vsr.RoutesByEpoch, vsr.ServerProtocol(fixture.Protocol.Migration))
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
		"admit_hex":            iggcon.AdmitClusterNode{RequestID: id, ExpectedRevision: revision, RequestedSlot: &slot, Endpoint: endpoint, Rack: &rack, GrantVerifier: secret.Verifier(iggcon.Unsigned128(id)), ExpiresAt: 1700000060000000},
		"cancel_hex":           iggcon.CancelClusterOperation{RequestID: id, ExpectedRevision: revision, OperationID: 1 << 63},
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

func TestScalingRequiresNonzeroRequestIDs(t *testing.T) {
	for _, text := range []string{"", strings.Repeat("a", 31), strings.Repeat("x", 32)} {
		_, err := iggcon.ParseClusterRequestID(text)
		require.ErrorIs(t, err, ierror.ErrInvalidFormat)
	}
	id := iggcon.NewClusterRequestID()
	parsed, err := iggcon.ParseClusterRequestID(id.String())
	require.NoError(t, err)
	require.Equal(t, id, parsed)
	zero := iggcon.ClusterRequestID{}
	for _, request := range []encoding.BinaryMarshaler{
		iggcon.ClusterOperationSelector{RequestID: &zero},
		iggcon.AdmitClusterNode{}, iggcon.CancelClusterOperation{}, iggcon.MoveClusterPartition{},
		iggcon.EvacuateClusterNode{}, iggcon.RedistributeClusterNodes{}, iggcon.ReplaceClusterNode{},
		iggcon.MaintainClusterNode{}, iggcon.PromoteMetadataVoters{}, iggcon.RemoveMetadataVoter{}, iggcon.ActivateRelease{},
	} {
		body, err := request.MarshalBinary()
		require.ErrorIs(t, err, ierror.ErrInvalidCommand, "%T", request)
		require.Nil(t, body)
	}
}

func TestScalingValidatesAdmissionAndVoterBounds(t *testing.T) {
	id := iggcon.NewClusterRequestID()
	admission := iggcon.AdmitClusterNode{RequestID: id, Endpoint: iggcon.ClusterNodeEndpoint{Name: "spare", IP: "::1", Replica: 8091}}
	body, err := admission.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, byte(255), body[25])
	require.Zero(t, body[len(body)-len(admission.GrantVerifier)-9])
	invalid := uint8(32)
	admission.RequestedSlot = &invalid
	_, err = admission.MarshalBinary()
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	admission.RequestedSlot = nil
	for _, name := range []string{"", strings.Repeat("a", 256), string([]byte{0xff})} {
		request := admission
		request.Rack = &name
		_, err = request.MarshalBinary()
		require.ErrorIs(t, err, ierror.ErrInvalidFormat)
		request.Rack = nil
		request.Endpoint.Name = name
		_, err = request.MarshalBinary()
		require.ErrorIs(t, err, ierror.ErrInvalidFormat)
	}
	for _, voters := range [][]uint8{nil, {0, 32}, make([]uint8, 33)} {
		_, err := iggcon.PromoteMetadataVoters{RequestID: id, Nodes: voters}.MarshalBinary()
		require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	}
}
