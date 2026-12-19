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

package tcp

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/require"
)

func TestScalingRegisterAndRoute(t *testing.T) {
	for _, test := range []struct {
		name     string
		version  uint32
		fallback bool
		upgrade  bool
		binds    []uint32
		legacy   int
		epoch    int
	}{
		{"static", vsr.ProtocolVersionMin, false, false, nil, 1, 0},
		{"placement", vsr.PlacementStatusProtocol, false, false, []uint32{vsr.PlacementStatusProtocol | vsr.RoutesByEpoch}, 0, 1},
		{"activation", vsr.ProtocolVersion, false, false, []uint32{vsr.ProtocolVersion | vsr.RoutesByEpoch}, 0, 1},
		{"future", vsr.ProtocolVersion + 1, false, false, []uint32{vsr.ProtocolVersion | vsr.RoutesByEpoch}, 0, 1},
		{"incompatible bind", vsr.ProtocolVersion, true, false, []uint32{vsr.ProtocolVersion | vsr.RoutesByEpoch, vsr.ProtocolVersionMin}, 1, 0},
		{"intermediate bind", vsr.ProtocolVersion, true, true, []uint32{vsr.ProtocolVersion | vsr.RoutesByEpoch, vsr.ProtocolVersionMin, vsr.PlacementStatusProtocol | vsr.RoutesByEpoch}, 0, 1},
		{"epoch required", vsr.ProtocolVersionMin, false, true, []uint32{vsr.ProtocolVersionMin, vsr.ProtocolVersion | vsr.RoutesByEpoch}, 1, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var server *testListener
			server = listenVSR(t, nil, func(_, _ int, read request) []byte {
				switch {
				case read.operation() == vsr.OperationRegister:
					frame := registerReplyFrame(7, 128)
					binary.LittleEndian.PutUint32(frame[vsr.HeaderSize+len(resultSection())+12:], test.version)
					return frame
				case read.code() == uint32(command.BindSessionCode):
					if test.fallback && binary.LittleEndian.Uint32(read.payload) == vsr.ProtocolVersion|vsr.RoutesByEpoch {
						return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.IncompatibleProtocolVersionCode), nil)
					}
					frame := bindReplyFrame(7, read.sessionID())
					version := test.version
					if test.fallback && test.upgrade {
						version = vsr.PlacementStatusProtocol
					} else if test.upgrade {
						version = vsr.ProtocolVersion
					}
					binary.LittleEndian.PutUint32(frame[vsr.HeaderSize+12:], version)
					return frame
				case read.code() == uint32(command.GetClusterMetadataCode):
					return clusterMetadataFrame(t, 0, server.address())
				case read.code() == uint32(command.GetPartitionRouteCode):
					if test.upgrade {
						return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.EpochRoutesRequiredCode), nil)
					}
					return partitionRouteFrame(1, 1)
				case read.code() == uint32(command.GetPartitionEpochRouteCode):
					body := binary.LittleEndian.AppendUint64(nil, 1)
					body = binary.LittleEndian.AppendUint64(body, 1<<63)
					body = binary.LittleEndian.AppendUint64(body, routedMetadataOp)
					body = binary.LittleEndian.AppendUint32(body, 0)
					body = binary.LittleEndian.AppendUint32(body, 1)
					return replyFrame(vsr.OperationNonReplicated, append(body, 0))
				default:
					return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil)
				}
			})
			client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "secret")))
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, client.Connect(ctx))
			route, err := client.consumerRoute(ctx, newRouteCacheProbe(t, client).query(0))
			require.NoError(t, err)
			require.Equal(t, uint64(test.epoch)<<63, route.configurationEpoch)
			requests := server.recorded()
			require.Equal(t, vsr.ProtocolVersionMin, binary.LittleEndian.Uint32(requests[0].payload))
			var binds []uint32
			for _, read := range requests {
				if read.code() == uint32(command.BindSessionCode) {
					binds = append(binds, binary.LittleEndian.Uint32(read.payload))
					require.Equal(t, uint64(128), read.sessionID())
				}
			}
			require.Equal(t, test.binds, binds)
			require.Equal(t, test.legacy, requestCount(requests, command.GetPartitionRouteCode))
			require.Equal(t, test.epoch, requestCount(requests, command.GetPartitionEpochRouteCode))
		})
	}
}

func TestScalingEpochOrderingAndSessionFence(t *testing.T) {
	client, _ := newPipeClient(t)
	query := newRouteCacheProbe(t, client).query(0)
	fence := client.sessionFence
	current := iggcon.PartitionRoute{Incarnation: 7, ConfigurationEpoch: 1, MetadataOp: 9, View: 42, PartitionsCount: 1, PrimaryReplica: 2}
	accept := func(route iggcon.PartitionRoute) (pollRoute, error) {
		return client.acceptLookup(fence, string(query), query, route, 0)
	}
	cached, err := accept(current)
	require.NoError(t, err)
	client.polls.invalidate(cached, true)
	client.polls.clearRoutes()
	_, err = accept(current)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	current.ConfigurationEpoch, current.View, current.PrimaryReplica = 2, 0, 31
	moved, err := accept(current)
	require.NoError(t, err)
	require.Equal(t, uint8(31), moved.primary)
	client.polls.invalidate(cached, true)
	for _, change := range []func(*iggcon.PartitionRoute){
		func(route *iggcon.PartitionRoute) { route.ConfigurationEpoch = 1; route.View = math.MaxUint32 },
		func(route *iggcon.PartitionRoute) { route.PrimaryReplica = 2 },
		func(route *iggcon.PartitionRoute) { route.Incarnation = 6; route.ConfigurationEpoch = math.MaxUint64 },
		func(route *iggcon.PartitionRoute) { route.MetadataOp = 8 },
	} {
		stale := current
		change(&stale)
		_, err = accept(stale)
		require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	}
	client.metadataWatermark.Store(10)
	_, err = accept(current)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	current.MetadataOp = 10
	current.Incarnation, current.ConfigurationEpoch = 8, 0
	_, err = accept(current)
	require.NoError(t, err)
	client.resetSession(false)
	_, err = accept(current)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
}

func TestScalingReusedNamesRequireNewerMetadata(t *testing.T) {
	number, err := iggcon.NewIdentifier(uint32(1))
	require.NoError(t, err)
	name, err := iggcon.NewIdentifier("events")
	require.NoError(t, err)
	for _, test := range []struct {
		stream, topic iggcon.Identifier
		named         bool
	}{
		{number, name, true},
		{name, number, true},
		{number, number, false},
	} {
		client, _ := newPipeClient(t)
		topic, err := iggcon.MarshalIdentifiers(test.stream, test.topic)
		require.NoError(t, err)
		query := routeQuery(topic, 0)
		accept := func(incarnation, metadata uint64) error {
			_, err := client.acceptLookup(client.sessionFence, string(query), query,
				iggcon.PartitionRoute{Incarnation: incarnation, MetadataOp: metadata, PartitionsCount: 1}, 0)
			return err
		}
		require.NoError(t, accept(7, 9))
		require.ErrorIs(t, accept(6, 9), ierror.ErrTransientNotAccepted)
		if test.named {
			require.NoError(t, accept(6, 10))
			require.ErrorIs(t, accept(7, 9), ierror.ErrTransientNotAccepted)
		} else {
			require.ErrorIs(t, accept(6, 10), ierror.ErrTransientNotAccepted)
		}
	}
}

func TestScalingRefusedMaxViewNeedsConfirmationOrNewEpoch(t *testing.T) {
	client, _ := newPipeClient(t)
	query := newRouteCacheProbe(t, client).query(0)
	candidate := iggcon.PartitionRoute{Incarnation: 7, ConfigurationEpoch: 1, MetadataOp: 21, View: math.MaxUint32, PartitionsCount: 1}
	accept := func(token uint64) (pollRoute, error) {
		return client.acceptLookup(client.sessionFence, string(query), query, candidate, token)
	}
	route, err := accept(0)
	require.NoError(t, err)
	client.polls.invalidate(route, true)
	_, err = accept(0)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	route, err = accept(client.polls.hints[route.key].refusal)
	require.NoError(t, err)
	client.polls.invalidate(route, true)
	candidate.ConfigurationEpoch, candidate.View = 2, 0
	_, err = accept(0)
	require.NoError(t, err)
}

func TestScalingReconfirmMovedPrimaryAfterRefusal(t *testing.T) {
	client, peer := newPipeClient(t)
	fence := client.sessionFence
	client.links.bootstrap.bindProtocol(fence, vsr.ProtocolVersion|vsr.RoutesByEpoch)
	server := serve(peer, func(_ int, read request) []byte {
		if read.code() != uint32(command.GetPartitionEpochRouteCode) {
			return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil)
		}
		body := binary.LittleEndian.AppendUint64(nil, 7)
		body = binary.LittleEndian.AppendUint64(body, 1)
		body = binary.LittleEndian.AppendUint64(body, 23)
		body = binary.LittleEndian.AppendUint32(body, 2)
		body = binary.LittleEndian.AppendUint32(body, 1)
		return replyFrame(vsr.OperationNonReplicated, append(body, 0))
	})
	query := newRouteCacheProbe(t, client).query(0)
	candidate := iggcon.PartitionRoute{Incarnation: 7, ConfigurationEpoch: 1, MetadataOp: 21, View: 2, PartitionsCount: 1, PrimaryReplica: 0}
	route, err := client.acceptLookup(fence, string(query), query, candidate, 0)
	require.NoError(t, err)
	client.polls.invalidate(route, true)
	first := client.polls.hints[route.key].refusal
	require.NotZero(t, first)
	client.polls.invalidate(route, true)
	latest := client.polls.hints[route.key].refusal
	require.NotEqual(t, first, latest)
	_, err = client.acceptLookup(fence, string(query), query, candidate, first)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	_, err = client.acceptLookup(fence, string(query), query, candidate, 0)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	for _, change := range []func(*iggcon.PartitionRoute){
		func(route *iggcon.PartitionRoute) { route.MetadataOp = 20 },
		func(route *iggcon.PartitionRoute) { route.PrimaryReplica = 1 },
		func(route *iggcon.PartitionRoute) { route.ConfigurationEpoch = 0; route.View = 10 },
		func(route *iggcon.PartitionRoute) { route.View = 1 },
	} {
		stale := candidate
		change(&stale)
		_, err = client.acceptLookup(fence, string(query), query, stale, latest)
		require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	}
	client.metadataWatermark.Store(23)
	_, err = client.acceptLookup(fence, string(query), query, candidate, latest)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	fresh, err := client.consumerRoute(context.Background(), query)
	require.NoError(t, err)
	require.Equal(t, route.view, fresh.view)
	require.Equal(t, route.configurationEpoch, fresh.configurationEpoch)
	require.Equal(t, uint64(23), fresh.context.MetadataOp)
	_, err = client.consumerRoute(context.Background(), query)
	require.NoError(t, err)
	require.Equal(t, 1, requestCount(server.recorded(), command.GetPartitionEpochRouteCode))
	client.polls.invalidate(fresh, true)
	stream, _, _ := groupConsumer(t)
	name, err := iggcon.NewIdentifier("orders")
	require.NoError(t, err)
	topic, err := iggcon.MarshalIdentifiers(stream, name)
	require.NoError(t, err)
	alias := routeQuery(topic, 0)
	require.NotEqual(t, query, alias)
	candidate.MetadataOp = fresh.context.MetadataOp
	_, err = client.acceptLookup(fence, string(alias), alias, candidate, latest)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	confirmed, err := client.consumerRoute(context.Background(), alias)
	require.NoError(t, err)
	require.Equal(t, fresh.key, confirmed.key)
	require.Equal(t, fresh.context, confirmed.context)
	require.Equal(t, 2, requestCount(server.recorded(), command.GetPartitionEpochRouteCode))
	candidate.View = 3
	candidate.PrimaryReplica = 2
	candidate.MetadataOp = 24
	_, err = client.acceptLookup(fence, string(query), query, candidate, 0)
	require.NoError(t, err)
	candidate.View = 2
	candidate.PrimaryReplica = 0
	_, err = client.acceptLookup(fence, string(query), query, candidate, latest)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
}

func TestScalingClusterReads(t *testing.T) {
	var fixture struct {
		Members    map[string]json.RawMessage
		Operations struct {
			Selectors  map[string]string
			Admission  string `json:"admission_0_12_3_hex"`
			Activation string `json:"activation_nonempty_0_12_5_hex"`
		}
	}
	data, err := os.ReadFile("../../../../core/common/fixtures/cluster_scaling.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixture))
	var requestHex, responseHex string
	require.NoError(t, json.Unmarshal(fixture.Members["request_hex"], &requestHex))
	require.NoError(t, json.Unmarshal(fixture.Members["response_hex"], &responseHex))
	response, err := hex.DecodeString(responseHex)
	require.NoError(t, err)
	client, conn := newPipeClient(t)
	server := serve(conn, func(_ int, _ request) []byte { return replyFrame(vsr.OperationNonReplicated, response) })
	query := iggcon.NewPageQuery()
	members, err := client.GetClusterMembersPage(t.Context(), query)
	require.NoError(t, err)
	require.Len(t, members.Members.Items, 2)
	require.Equal(t, uint8(31), members.Members.Items[1].NodeID)
	reads := server.recorded()
	require.Len(t, reads, 1)
	require.Equal(t, uint32(command.GetClusterMembersCode), reads[0].code())
	require.Equal(t, requestHex, hex.EncodeToString(reads[0].payload))

	operationID := uint64(1<<53) + 1
	requestID, err := iggcon.ParseClusterRequestID("fedcba98765432100123456789abcdef")
	require.NoError(t, err)
	for _, test := range []struct {
		name     string
		selector iggcon.ClusterOperationSelector
		protocol uint32
		response string
		kind     iggcon.ClusterOperationKind
	}{
		{"active_hex", iggcon.ClusterOperationSelector{}, vsr.ProtocolVersionMin, fixture.Operations.Admission, iggcon.ClusterOperationKindAdmission},
		{"operation_hex", iggcon.ClusterOperationSelector{OperationID: &operationID}, vsr.ProtocolVersion | vsr.RoutesByEpoch, fixture.Operations.Activation, iggcon.ClusterOperationKindReleaseActivation},
		{"request_hex", iggcon.ClusterOperationSelector{RequestID: &requestID}, vsr.ProtocolVersionMin, fixture.Operations.Admission, iggcon.ClusterOperationKindAdmission},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, conn := newPipeClient(t)
			client.links.bootstrap.bindProtocol(client.sessionFence, test.protocol)
			payload, err := hex.DecodeString(test.response)
			require.NoError(t, err)
			server := serve(conn, func(_ int, _ request) []byte {
				client.links.bootstrap.bindProtocol(0, vsr.ProtocolVersionMin)
				return replyFrame(vsr.OperationNonReplicated, payload)
			})
			op, err := client.GetClusterOperation(t.Context(), test.selector, query)
			require.NoError(t, err)
			require.Equal(t, test.kind, op.Kind)
			reads := server.recorded()
			require.Len(t, reads, 1)
			require.Equal(t, uint32(command.GetClusterOperationCode), reads[0].code())
			require.Equal(t, fixture.Operations.Selectors[test.name], hex.EncodeToString(reads[0].payload))
		})
	}
}

func TestScalingRejectsMigrationStatus(t *testing.T) {
	var fixture struct {
		Protocol struct {
			Migration uint32
		}
		Operations map[string]json.RawMessage
	}
	data, err := os.ReadFile("../../../../core/common/fixtures/cluster_scaling.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixture))
	negotiated := vsr.ServerProtocol(fixture.Protocol.Migration)
	vectors := 0
	for name, value := range fixture.Operations {
		if !strings.HasPrefix(name, "migration_") || !strings.HasSuffix(name, "_0_12_6_hex") {
			continue
		}
		vectors++
		t.Run(name, func(t *testing.T) {
			var statusHex string
			require.NoError(t, json.Unmarshal(value, &statusHex))
			status, err := hex.DecodeString(statusHex)
			require.NoError(t, err)
			client, conn := newPipeClient(t)
			client.links.bootstrap.bindProtocol(client.sessionFence, negotiated)
			server := serve(conn, func(_ int, _ request) []byte { return replyFrame(vsr.OperationNonReplicated, status) })
			op, err := client.GetClusterOperation(t.Context(), iggcon.ClusterOperationSelector{}, iggcon.NewPageQuery())
			require.ErrorIs(t, err, ierror.ErrInvalidFormat)
			require.ErrorContains(t, err, "invalid cluster tag")
			require.Nil(t, op)
			require.Len(t, server.recorded(), 1)
		})
	}
	require.Equal(t, 11, vectors)

	client, conn := newPipeClient(t)
	client.links.bootstrap.bindProtocol(client.sessionFence, negotiated)
	server := serve(conn, func(_ int, read request) []byte {
		return statusReplyFrame(read.operation(), uint32(ierror.ReplyNeedsNewerProtocolCode), nil)
	})
	op, err := client.GetClusterOperation(t.Context(), iggcon.ClusterOperationSelector{}, iggcon.NewPageQuery())
	require.ErrorIs(t, err, ierror.ErrReplyNeedsNewerProtocol)
	require.Nil(t, op)
	require.Len(t, server.recorded(), 1)
}

func TestScalingClusterMutations(t *testing.T) {
	var fixture struct {
		Mutations map[string]json.RawMessage
		Grant     struct {
			Secret string `json:"secret_hex"`
		} `json:"join_grant"`
	}
	data, err := os.ReadFile("../../../../core/common/fixtures/cluster_scaling.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixture))
	var replyHex string
	require.NoError(t, json.Unmarshal(fixture.Mutations["response_hex"], &replyHex))
	response, err := hex.DecodeString(replyHex)
	require.NoError(t, err)
	secret, err := iggcon.ParseJoinGrantSecret(fixture.Grant.Secret)
	require.NoError(t, err)
	id, err := iggcon.ParseClusterRequestID("fedcba98765432100123456789abcdef")
	require.NoError(t, err)
	revision := uint64(1<<53) + 1
	slot := uint8(31)
	rack := "rack-z"
	endpoint := iggcon.ClusterNodeEndpoint{Name: "joiner-31", IP: "10.0.0.31", TCP: 8090, QUIC: 8080, HTTP: 3000, WebSocket: 8092, Replica: 8091}
	client, conn := newPipeClient(t)
	server := serve(conn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationManageClusterResolved, append(resultSection(), response...))
	})
	ctx := t.Context()
	check := func(name string) func(*iggcon.ClusterMutation, error) {
		return func(receipt *iggcon.ClusterMutation, err error) {
			t.Helper()
			require.NoError(t, err, name)
			require.Equal(t, &iggcon.ClusterMutation{OperationID: math.MaxUint64, Revision: 1 << 63, NodeID: 31, Existing: true}, receipt, name)
			reads := server.recorded()
			require.NotEmpty(t, reads)
			last := reads[len(reads)-1]
			require.Equal(t, vsr.OperationManageCluster, last.operation())
			var want string
			require.NoError(t, json.Unmarshal(fixture.Mutations[name], &want))
			require.Equal(t, want, hex.EncodeToString(last.payload), name)
		}
	}
	check("admit_hex")(client.AdmitClusterNode(ctx, iggcon.AdmitClusterNode{RequestID: id, ExpectedRevision: revision, RequestedSlot: &slot, Endpoint: endpoint, Rack: &rack, GrantVerifier: secret.Verifier(iggcon.Unsigned128(id)), ExpiresAt: 1700000060000000}))
	check("cancel_hex")(client.CancelClusterOperation(ctx, iggcon.CancelClusterOperation{RequestID: id, ExpectedRevision: revision, OperationID: 1 << 63}))
	check("move_partition_hex")(client.MoveClusterPartition(ctx, iggcon.MoveClusterPartition{RequestID: id, ExpectedRevision: revision, StreamID: 3, TopicID: 4, PartitionID: 5, TargetNodes: []uint8{31, 1, 2}, PrimaryNode: 31}))
	check("evacuate_hex")(client.EvacuateClusterNode(ctx, iggcon.EvacuateClusterNode{RequestID: id, ExpectedRevision: revision, NodeID: 2}))
	check("redistribute_hex")(client.RedistributeClusterNodes(ctx, iggcon.RedistributeClusterNodes{RequestID: id, ExpectedRevision: revision, NodeIDs: []uint8{3, 31}}))
	check("replace_hex")(client.ReplaceClusterNode(ctx, iggcon.ReplaceClusterNode{RequestID: id, ExpectedRevision: revision, NodeID: 2, SpareNodeID: 31}))
	check("maintain_hex")(client.MaintainClusterNode(ctx, iggcon.MaintainClusterNode{RequestID: id, ExpectedRevision: revision, NodeID: 1}))
	check("promote_voters_hex")(client.PromoteMetadataVoters(ctx, iggcon.PromoteMetadataVoters{RequestID: id, ExpectedRevision: revision, Nodes: []uint8{31, 4}, PrimaryNode: 31}))
	check("remove_voter_hex")(client.RemoveMetadataVoter(ctx, iggcon.RemoveMetadataVoter{RequestID: id, ExpectedRevision: revision, Node: 2, PrimaryNode: 0}))
	check("activate_release_hex")(client.ActivateRelease(ctx, iggcon.ActivateRelease{RequestID: id, ExpectedRevision: revision, SourceLevel: 1, TargetLevel: 2}))

	require.Len(t, server.recorded(), 10)
}

func TestScalingInvalidRequestsDoNotWrite(t *testing.T) {
	client, conn := newPipeClient(t)
	server := serve(conn, func(_ int, _ request) []byte {
		return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil)
	})
	ctx := t.Context()
	id := uint64(1)
	requestID := iggcon.NewClusterRequestID()
	_, err := client.GetClusterMembersPage(ctx, iggcon.PageQuery{})
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	_, err = client.GetClusterOperation(ctx, iggcon.ClusterOperationSelector{OperationID: &id, RequestID: &requestID}, iggcon.NewPageQuery())
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	_, err = client.GetClusterOperation(ctx, iggcon.ClusterOperationSelector{}, iggcon.PageQuery{})
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	_, err = client.MaintainClusterNode(ctx, iggcon.MaintainClusterNode{RequestID: requestID, NodeID: 32})
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	require.Empty(t, server.recorded())
}

func TestScalingPropagatesClusterRefusals(t *testing.T) {
	client, conn := newPipeClient(t)
	server := serve(conn, func(_ int, read request) []byte {
		return statusReplyFrame(read.operation(), uint32(ierror.InvalidCommandCode), nil)
	})
	ctx := t.Context()
	members, err := client.GetClusterMembersPage(ctx, iggcon.NewPageQuery())
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	require.Nil(t, members)
	operation, err := client.GetClusterOperation(ctx, iggcon.ClusterOperationSelector{}, iggcon.NewPageQuery())
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	require.Nil(t, operation)
	mutation, err := client.MaintainClusterNode(ctx, iggcon.MaintainClusterNode{RequestID: iggcon.NewClusterRequestID(), NodeID: 1})
	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	require.Nil(t, mutation)
	require.Len(t, server.recorded(), 3)
}

func TestScalingRejectsNilContextBeforeEncoding(t *testing.T) {
	client, _ := newPipeClient(t)
	var missing context.Context
	_, err := client.GetClusterMembersPage(missing, iggcon.PageQuery{})
	require.ErrorIs(t, err, ierror.ErrNilContext)
	_, err = client.GetClusterOperation(missing, iggcon.ClusterOperationSelector{}, iggcon.PageQuery{})
	require.ErrorIs(t, err, ierror.ErrNilContext)
	_, err = client.ActivateRelease(missing, iggcon.ActivateRelease{})
	require.ErrorIs(t, err, ierror.ErrNilContext)
}
