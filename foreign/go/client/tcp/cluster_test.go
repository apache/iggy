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
	"strings"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// clusterIdentityBody is the reply the Rust encoder pins in
// core/binary_protocol/src/responses/system/get_cluster_identity.rs: name
// "c", geo origin "dc" and cluster uid 0x0102.
func clusterIdentityBody() []byte {
	body := []byte{1, 0, 0, 0, 'c', 2, 0, 0, 0, 'd', 'c', 1, 2, 1}
	return append(body, make([]byte, 14)...)
}

func TestGetClusterIdentity_SendsAnEmptyNonReplicatedReadAndDecodesTheReply(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, clusterIdentityBody())
	})

	identity, err := client.GetClusterIdentity(context.Background())

	require.NoError(t, err)
	geoOrigin := "dc"
	assert.Equal(t, &iggcon.ClusterIdentity{
		Name:       "c",
		GeoOrigin:  &geoOrigin,
		ClusterUID: &iggcon.Unsigned128{Low: 0x0102},
	}, identity)
	assert.Equal(t, "00000000000000000000000000000102", identity.ClusterUID.String())
	reads := server.recorded()
	require.Len(t, reads, 1)
	assert.Equal(t, vsr.OperationNonReplicated, reads[0].operation())
	assert.Equal(t, uint32(command.GetClusterIdentityCode), reads[0].code())
	assert.Empty(t, reads[0].payload)
}

func TestGetClusterIdentity_ReportsNoOriginAndNoUIDAsNil(t *testing.T) {
	client, serverConn := newPipeClient(t)
	body, err := (&iggcon.ClusterIdentity{Name: "iggy-cluster"}).MarshalBinary()
	require.NoError(t, err)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, body)
	})

	identity, err := client.GetClusterIdentity(context.Background())

	require.NoError(t, err)
	assert.Equal(t, &iggcon.ClusterIdentity{Name: "iggy-cluster"}, identity)
}

func TestGetClusterIdentity_RefusesAMalformedReply(t *testing.T) {
	unknownMarker := clusterIdentityBody()
	unknownMarker[len(unknownMarker)-17] = 2
	for name, body := range map[string][]byte{
		"empty":          nil,
		"truncated":      clusterIdentityBody()[:27],
		"unknown marker": unknownMarker,
	} {
		t.Run(name, func(t *testing.T) {
			client, serverConn := newPipeClient(t)
			server := serve(serverConn, func(_ int, _ request) []byte {
				return replyFrame(vsr.OperationNonReplicated, body)
			})

			identity, err := client.GetClusterIdentity(context.Background())

			require.ErrorIs(t, err, ierror.ErrInvalidFormat)
			assert.Nil(t, identity)
			assert.Len(t, server.recorded(), 1, "a reply that does not decode is not asked for again")
		})
	}
}

func TestGetClusterIdentity_ReturnsTheRefusalOfTheServer(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil)
	})

	identity, err := client.GetClusterIdentity(context.Background())

	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	assert.Nil(t, identity)
}

func TestSendBinaryRequestToReplica_ReadsTheClusterIdentityOfTheChosenReplica(t *testing.T) {
	client, first, second := newTwoReplicaClient(t)
	firstServer := serve(first, func(_ int, _ request) []byte { return replyFrame(vsr.OperationNonReplicated, nil) })
	secondServer := serve(second, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, clusterIdentityBody())
	})

	response, err := client.SendBinaryRequestToReplica(context.Background(), uint32(command.GetClusterIdentityCode), nil, 1)

	require.NoError(t, err)
	var identity iggcon.ClusterIdentity
	require.NoError(t, identity.UnmarshalBinary(response))
	assert.Equal(t, "c", identity.Name)
	assert.Equal(t, 0, requestCount(firstServer.recorded(), command.GetClusterIdentityCode))
	assert.Equal(t, 1, requestCount(secondServer.recorded(), command.GetClusterIdentityCode))
}

func TestRetireGeoOrigin_SendsTheOriginAsAMetadataMutation(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationRetireGeoOrigin, resultSection())
	})

	require.NoError(t, client.RetireGeoOrigin(context.Background(), "dc-a"))

	reads := server.recorded()
	require.Len(t, reads, 1)
	assert.Equal(t, vsr.OperationRetireGeoOrigin, reads[0].operation())
	assert.Equal(t, []byte{4, 'd', 'c', '-', 'a'}, reads[0].payload)
}

func TestRetireGeoOrigin_RejectsAnInvalidOriginWithoutWriting(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationRetireGeoOrigin, resultSection())
	})

	for _, origin := range []string{"", strings.Repeat("o", 256)} {
		assert.ErrorIs(t, client.RetireGeoOrigin(context.Background(), origin), ierror.ErrInvalidFormat)
	}
	assert.Empty(t, server.recorded())
}
