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
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nextEvent(t *testing.T, events <-chan iggcon.DiagnosticEvent) iggcon.DiagnosticEvent {
	t.Helper()
	select {
	case event, ok := <-events:
		require.True(t, ok, "the subscription closed before the event arrived")
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a diagnostic event")
		return -1
	}
}

func TestSubscribeEvents_DeliversTheLifecycleSequence(t *testing.T) {
	var server *testListener
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		switch {
		case read.code() == uint32(command.BindSessionCode):
			return bindReplyFrame(7, read.sessionID())
		case read.code() == uint32(command.GetClusterMetadataCode):
			return clusterMetadataFrame(t, 0, server.address())
		case read.operation() == vsr.OperationRegister:
			return registerReplyFrame(7, 128)
		case read.operation() == vsr.OperationLogout:
			return replyFrame(vsr.OperationLogout, nil)
		default:
			return replyFrame(vsr.OperationNonReplicated, nil)
		}
	})

	client := newDialingClient(t, server.address())
	first := client.SubscribeEvents()
	second := client.SubscribeEvents()

	require.NoError(t, client.Connect(context.Background()))
	assert.Equal(t, iggcon.DiagnosticEventConnected, nextEvent(t, first))

	require.NoError(t, client.Disconnect())
	assert.Equal(t, iggcon.DiagnosticEventDisconnected, nextEvent(t, first))

	require.NoError(t, client.Connect(context.Background()))
	assert.Equal(t, iggcon.DiagnosticEventConnected, nextEvent(t, first))

	_, err := client.LoginUser(context.Background(), "iggy", "iggy")
	require.NoError(t, err)
	assert.Equal(t, iggcon.DiagnosticEventSignedIn, nextEvent(t, first))

	require.NoError(t, client.LogoutUser(context.Background()))
	assert.Equal(t, iggcon.DiagnosticEventSignedOut, nextEvent(t, first))

	require.NoError(t, client.Close())
	assert.Equal(t, iggcon.DiagnosticEventShutdown, nextEvent(t, first))

	// The shutdown ends the subscription, and the second subscriber saw the
	// same sequence without having read a single event until now.
	_, ok := <-first
	assert.False(t, ok)
	assert.Equal(t, []iggcon.DiagnosticEvent{
		iggcon.DiagnosticEventConnected,
		iggcon.DiagnosticEventDisconnected,
		iggcon.DiagnosticEventConnected,
		iggcon.DiagnosticEventSignedIn,
		iggcon.DiagnosticEventSignedOut,
		iggcon.DiagnosticEventShutdown,
	}, drainEvents(second))
}

func drainEvents(events <-chan iggcon.DiagnosticEvent) []iggcon.DiagnosticEvent {
	var drained []iggcon.DiagnosticEvent
	for event := range events {
		drained = append(drained, event)
	}
	return drained
}
