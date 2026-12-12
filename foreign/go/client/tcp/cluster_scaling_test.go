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
	"math"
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
					if test.fallback && binary.LittleEndian.Uint32(read.payload) != vsr.ProtocolVersionMin {
						return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.IncompatibleProtocolVersionCode), nil)
					}
					frame := bindReplyFrame(7, read.sessionID())
					version := test.version
					if test.upgrade {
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
		return client.acceptRoute(fence, string(query), query, route)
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
			_, err := client.acceptRoute(client.sessionFence, string(query), query,
				iggcon.PartitionRoute{Incarnation: incarnation, MetadataOp: metadata, PartitionsCount: 1})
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
	route, err := client.acceptRoute(fence, string(query), query, candidate)
	require.NoError(t, err)
	client.polls.invalidate(route, true)
	first := client.polls.hints[route.key].refusal
	require.NotZero(t, first)
	client.polls.invalidate(route, true)
	latest := client.polls.hints[route.key].refusal
	require.NotEqual(t, first, latest)
	_, err = client.acceptLookup(fence, string(query), query, candidate, first)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	_, err = client.acceptRoute(fence, string(query), query, candidate)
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
	_, err = client.acceptRoute(fence, string(query), query, candidate)
	require.NoError(t, err)
	candidate.View = 2
	candidate.PrimaryReplica = 0
	_, err = client.acceptLookup(fence, string(query), query, candidate, latest)
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
}
