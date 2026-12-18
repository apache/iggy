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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/batch"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func numericIdentifier(t *testing.T, id uint32) iggcon.Identifier {
	t.Helper()
	identifier, err := iggcon.NewIdentifier(id)
	require.NoError(t, err)
	return identifier
}

func TestExchange_RejectsANilContext(t *testing.T) {
	client, _ := newPipeClient(t)

	_, err := client.SendBinaryRequest(nil, uint32(command.PingCode), nil) //nolint:staticcheck
	assert.ErrorIs(t, err, ierror.ErrNilContext)
}

func TestPing_RejectsANilContext(t *testing.T) {
	client, _ := newPipeClient(t)

	assert.ErrorIs(t, client.Ping(nil), ierror.ErrNilContext) //nolint:staticcheck
}

func TestExchange_ReportsAContextThatIsAlreadyDone(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, expiredCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expiredCancel()

	tests := []struct {
		name string
		ctx  context.Context
		want error
	}{
		{name: "cancelled", ctx: cancelled, want: context.Canceled},
		{name: "expired", ctx: expired, want: context.DeadlineExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newPipeClient(t)
			_, err := client.SendBinaryRequest(test.ctx, uint32(command.PingCode), nil)
			assert.ErrorIs(t, err, test.want)
		})
	}
}

func TestExchange_SendsAFrameTheServerCanRead(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, []byte{1, 2, 3})
	})

	response, err := client.SendBinaryRequest(context.Background(), uint32(command.PingCode), nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{1, 2, 3}, response)

	recorded := server.recorded()
	require.Len(t, recorded, 1)
	assert.Equal(t, vsr.OperationNonReplicated, recorded[0].operation())
	assert.Equal(t, uint32(command.PingCode), recorded[0].code())
	assert.Equal(t, uint64(100), recorded[0].sessionID())
	assert.False(t, recorded[0].clientID().IsZero())
}

func TestExchange_ForwardsAVendorCodeInTheReservedField(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, nil)
	})

	_, err := client.SendBinaryRequest(context.Background(), 60000, []byte{7, 7})
	require.NoError(t, err)

	recorded := server.recorded()
	require.Len(t, recorded, 1)
	assert.Equal(t, uint32(60000), recorded[0].code())
	assert.Equal(t, []byte{7, 7}, recorded[0].payload)
}

func TestExchange_AllocatesUniqueIDsToNonReplicatedRequests(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationCreateStream {
			return replyFrame(vsr.OperationCreateStream, resultSection())
		}
		return replyFrame(vsr.OperationNonReplicated, nil)
	})

	for range 3 {
		_, err := client.SendBinaryRequest(context.Background(), 60000, nil)
		require.NoError(t, err)
	}
	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	require.NoError(t, err)

	recorded := server.recorded()
	require.Len(t, recorded, 4)
	for index := range 3 {
		assert.Equal(t, uint64(index+1), recorded[index].requestID(),
			"every bound request consumes an id")
	}
	assert.Equal(t, uint64(4), recorded[3].requestID(),
		"metadata shares the request counter")
}

func TestSendBinaryRequest_RejectsSessionControlCodesWithoutWriting(t *testing.T) {
	codes := []command.Code{
		command.LoginUserCode,
		command.LogoutUserCode,
		command.LoginRegisterCode,
		command.LoginWithAccessTokenCode,
		command.LoginRegisterWithPATCode,
	}
	for _, code := range codes {
		client, serverConn := newPipeClient(t)
		server := serve(serverConn, func(_ int, _ request) []byte {
			return replyFrame(vsr.OperationNonReplicated, nil)
		})

		_, err := client.SendBinaryRequest(context.Background(), uint32(code), nil)
		assert.ErrorIs(t, err, ierror.ErrInvalidCommand, "code %d", code)
		assert.Empty(t, server.recorded(), "code %d reached the wire", code)
	}
}

func TestExchange_StripsTheResultSectionOfAMetadataReply(t *testing.T) {
	client, serverConn := newPipeClient(t)
	payload := []byte{9, 8, 7}
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateStream, append(resultSection(), payload...))
	})

	response, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	require.NoError(t, err)
	assert.Equal(t, payload, response)
}

func TestExchange_SurfacesACommittedRejection(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateStream,
			resultSection(uint32(ierror.StreamNameAlreadyExistsCode)))
	})

	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	assert.ErrorIs(t, err, ierror.FromCode(ierror.StreamNameAlreadyExistsCode))
}

func TestExchange_SurfacesAHeaderStatusAndIgnoresTheBody(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		// A denial ships no body, so a decoder that read one would misparse.
		return statusReplyFrame(vsr.OperationCreateStream,
			uint32(ierror.UnauthorizedCode), []byte{0xFF, 0xFF, 0xFF, 0xFF})
	})

	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	assert.ErrorIs(t, err, ierror.ErrUnauthorized)
}

func TestExchange_ReplaysTheIdenticalFrameWhileTheServerAnswersNotCommitted(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(index int, _ request) []byte {
		if index < 2 {
			return statusReplyFrame(vsr.OperationCreateStream,
				uint32(ierror.TransientNotCommittedCode), nil)
		}
		return replyFrame(vsr.OperationCreateStream, resultSection())
	})

	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	require.NoError(t, err)

	recorded := server.recorded()
	require.Len(t, recorded, 3)
	assert.Equal(t, recorded[0].header, recorded[1].header,
		"a replay must carry the same client and request id for the server to deduplicate it")
	assert.Equal(t, recorded[0].header, recorded[2].header)
	assert.Equal(t, recorded[0].payload, recorded[2].payload)
}

func TestExchange_GivesUpOnNotCommittedWhenTheBudgetExpires(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return statusReplyFrame(vsr.OperationCreateStream,
			uint32(ierror.TransientNotCommittedCode), nil)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err := client.do(ctx, &command.CreateStream{Name: "orders"})
	require.Error(t, err)
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, err, &uncertain)
	require.NotZero(t, uncertain.OperationID)
}

func TestExchange_PreservesUncertaintyAfterALaterRefusal(t *testing.T) {
	client, serverConn := newPipeClient(t)
	attempt := 0
	server := serve(serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.FeatureUnavailableCode), nil)
		}
		index := attempt
		attempt++
		switch index {
		case 0:
			return statusReplyFrame(vsr.OperationCreatePartitions, uint32(ierror.TransientNotCommittedCode), nil)
		case 1:
			return statusReplyFrame(vsr.OperationCreatePartitions, uint32(ierror.TransientNotAcceptedCode), nil)
		default:
			return replyFrame(vsr.OperationCreatePartitions, resultSection())
		}
	})
	request := &command.CreatePartitions{
		StreamId: numericIdentifier(t, 1), TopicId: numericIdentifier(t, 1), PartitionsCount: 1,
	}
	frame, err := appendCommandFrame(nil, request)
	require.NoError(t, err)
	_, err = client.drive(context.Background(), request.Code(), nil, frame, nil, nil)
	require.NoError(t, err, "a later refusal must not escape as permission to register a fresh identity")
	allRecorded := server.recorded()
	recorded := allRecorded[:0]
	for _, read := range allRecorded {
		if read.operation() == vsr.OperationCreatePartitions {
			recorded = append(recorded, read)
		}
	}
	require.Len(t, recorded, 3)
	for _, replay := range recorded[1:] {
		assert.Equal(t, recorded[0].header, replay.header)
		assert.Equal(t, recorded[0].payload, replay.payload)
	}
}

func lifecycleBusyJoin(t *testing.T) *command.JoinConsumerGroup {
	t.Helper()
	return &command.JoinConsumerGroup{
		TopicPath: command.TopicPath{StreamId: numericIdentifier(t, 1), TopicId: numericIdentifier(t, 2)},
		GroupId:   numericIdentifier(t, 3),
	}
}

func TestExchange_RetriesALifecycleRefusalAsANewRequest(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(index int, _ request) []byte {
		if index == 0 {
			return replyFrame(vsr.OperationJoinConsumerGroup,
				resultSection(uint32(ierror.LifecycleBusyCode)))
		}
		return replyFrame(vsr.OperationJoinConsumerGroup, append(resultSection(), "joined"...))
	})
	captured := iggcon.PartitionContext{Incarnation: 17, OwnerGeneration: 3, MetadataOp: 4}

	join := lifecycleBusyJoin(t)
	frame, err := appendCommandFrame(nil, join)
	require.NoError(t, err)
	response, err := client.drive(context.Background(), join.Code(), nil, frame, &captured, nil)
	require.NoError(t, err)
	assert.Equal(t, []byte("joined"), response)

	recorded := server.recorded()
	require.Len(t, recorded, 2)
	refused, retried := recorded[0], recorded[1]
	assert.NotEqual(t, refused.requestID(), retried.requestID(),
		"the refusal committed under the first request id, so the retry needs a new one")
	assert.Equal(t, refused.clientID(), retried.clientID())
	assert.Equal(t, refused.sessionID(), retried.sessionID())
	stampedContext := func(read request) []byte {
		return read.header[frameOffsetContext : frameOffsetContext+iggcon.PartitionContextSize]
	}
	assert.Equal(t, stampedContext(refused), stampedContext(retried))
	assert.Equal(t, captured.Incarnation, retried.incarnation())
	assert.Equal(t, refused.payload, retried.payload)
}

func TestExchange_BacksOffALastingLifecycleRefusalUntilTheDeadline(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return statusReplyFrame(vsr.OperationJoinConsumerGroup, uint32(ierror.LifecycleBusyCode), nil)
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	_, err := client.do(ctx, lifecycleBusyJoin(t))
	assert.ErrorIs(t, err, ierror.ErrLifecycleBusy,
		"the request stops before the deadline and reports the refusal")

	recorded := server.recorded()
	// A pause doubling from 50 ms fits five attempts into the second, a fixed one twenty.
	assert.GreaterOrEqual(t, len(recorded), 2)
	assert.LessOrEqual(t, len(recorded), 5)
	requestIDs := make(map[uint64]struct{}, len(recorded))
	for _, read := range recorded {
		requestIDs[read.requestID()] = struct{}{}
	}
	assert.Len(t, requestIDs, len(recorded), "every retry is a new request")
}

func TestExchange_LifecycleRetryPauseDoesNotBlockTheClient(t *testing.T) {
	// The pause after the third refusal lasts 200 ms. The ping starts once the
	// refused request is inside it, and must finish well before it ends: a ping
	// queued earlier would take a released lock ahead of the pause.
	const refusals = 3
	const pauseEntry = 20 * time.Millisecond
	const pingBudget = 100 * time.Millisecond
	client, serverConn := newPipeClient(t)
	lastRefusal := make(chan struct{})
	joins := 0
	server := serve(serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.PingCode) {
			return replyFrame(vsr.OperationNonReplicated, nil)
		}
		joins++
		if joins == refusals {
			close(lastRefusal)
		}
		if joins <= refusals {
			return replyFrame(vsr.OperationJoinConsumerGroup,
				resultSection(uint32(ierror.LifecycleBusyCode)))
		}
		return replyFrame(vsr.OperationJoinConsumerGroup, resultSection())
	})

	join := lifecycleBusyJoin(t)
	joined := make(chan error, 1)
	go func() {
		_, err := client.do(context.Background(), join)
		joined <- err
	}()
	<-lastRefusal
	time.Sleep(pauseEntry)
	ctx, cancel := context.WithTimeout(context.Background(), pingBudget)
	defer cancel()
	require.NoError(t, client.Ping(ctx))
	require.NoError(t, <-joined)

	recorded := server.recorded()
	require.Len(t, recorded, refusals+2)
	assert.Equal(t, uint32(command.PingCode), recorded[refusals].code(),
		"the ping went through between the refusal and the retry")
}

func TestExchange_EscalatesNotAcceptedToALeaderRecheck(t *testing.T) {
	client, serverConn := newPipeClient(t)
	// A single-node roster short-circuits the redirect, so the request keeps
	// replaying on this connection until the caller's budget runs out.
	server := serve(serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 0, "127.0.0.1:8090")
		}
		return statusReplyFrame(vsr.OperationCreateStream,
			uint32(ierror.TransientNotAcceptedCode), nil)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client.config.reconnection.enabled = false

	_, err := client.do(ctx, &command.CreateStream{Name: "orders"})
	require.Error(t, err)

	var sawMetadata bool
	for _, recorded := range server.recorded() {
		if recorded.code() == uint32(command.GetClusterMetadataCode) {
			sawMetadata = true
		}
	}
	assert.True(t, sawMetadata, "the client re-checked leadership")
}

// sentWrite is a mutation that the server answers after the client wrote it.
type sentWrite struct {
	name      string
	operation vsr.Operation
	send      func(ctx context.Context, client *IggyTcpClient) error
}

func sentWrites(t *testing.T) []sentWrite {
	t.Helper()
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	stream, topic := numericIdentifier(t, 1), numericIdentifier(t, 2)
	return []sentWrite{
		{"create_stream", vsr.OperationCreateStream, func(ctx context.Context, client *IggyTcpClient) error {
			_, err := client.do(ctx, &command.CreateStream{Name: "orders"})
			return err
		}},
		{"send_messages", vsr.OperationSendMessages, func(ctx context.Context, client *IggyTcpClient) error {
			_, err := client.SendMessages(ctx, stream, topic, iggcon.PartitionId(0), []iggcon.IggyMessage{message})
			return err
		}},
	}
}

// newOfflinePipeClient is a pipe client that cannot dial or sign in again, so
// a test sees only what the first link did to the session.
func newOfflinePipeClient(t *testing.T) (*IggyTcpClient, net.Conn) {
	t.Helper()
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	client.config.serverAddress = "invalid-address"
	return client, serverConn
}

func TestExchange_SessionEvictionLeavesASentWriteUncertainUntilTheResetDropsIt(t *testing.T) {
	for _, reason := range []vsr.EvictionReason{vsr.EvictionSessionTooLow,
		vsr.EvictionSessionReleaseMismatch, vsr.EvictionUserInactive, vsr.EvictionSessionError} {
		for _, write := range sentWrites(t) {
			t.Run(fmt.Sprintf("%s/reason_%d", write.name, reason), func(t *testing.T) {
				client, serverConn := newOfflinePipeClient(t)
				server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
					return evictionFrame(reason, 0, 0)
				})

				err := write.send(context.Background(), client)

				var uncertain ierror.OperationUncertain
				require.ErrorAs(t, err, &uncertain)
				require.Len(t, requestsFor(server.recorded(), write.operation), 1)
				client.mtx.Lock()
				bound := client.session.Bound()
				client.mtx.Unlock()
				require.False(t, bound, "the eviction ends the session")
				require.ErrorIs(t, client.ResolveOperation(context.Background(), uncertain.OperationID), ierror.ErrOperationNotRetained)
			})
		}
	}
}

// overwriteRequestBuffers writes over the buffers that the request pool hands
// out next, as the requests after a call do.
func overwriteRequestBuffers() {
	taken := make([]*[]byte, 8)
	for index := range taken {
		taken[index] = acquireRequestBuf()
		buffer := (*taken[index])[:cap(*taken[index])]
		for offset := range buffer {
			buffer[offset] = 0xFF
		}
	}
	for _, buffer := range taken {
		releaseRequestBuf(buffer)
	}
}

// A retained send owns its frame and its route query. The request buffer of
// the call goes back to its pool, and the replay must not read it.
func TestSendMessages_RetainedReplayOutlivesItsRequestBuffer(t *testing.T) {
	client, serverConn := newOfflinePipeClient(t)
	var resolving atomic.Bool
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		switch {
		case read.operation() != vsr.OperationSendMessages:
			return nil
		case resolving.Load():
			return committedReply(read, 0)
		default:
			// 57 leaves the send uncertain, until its caller stops waiting.
			return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
		}
	})
	stream, topic := numericIdentifier(t, 1), numericIdentifier(t, 2)
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err = client.SendMessages(ctx, stream, topic, iggcon.PartitionId(0), []iggcon.IggyMessage{message})

	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, err, &uncertain)
	overwriteRequestBuffers()
	client.operations.mu.Lock()
	retained := client.operations.retained[uncertain.OperationID]
	client.operations.mu.Unlock()
	require.NotNil(t, retained)
	key := newTopicKey(stream, topic)
	require.Equal(t, binary.LittleEndian.AppendUint32([]byte(key.stream+key.topic), 0), retained.query,
		"the retained operation names the partition that the send went to")

	resolving.Store(true)
	resolveCtx, cancelResolve := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelResolve()
	require.NoError(t, client.ResolveOperation(resolveCtx, uncertain.OperationID))

	sends := requestsFor(server.recorded(), vsr.OperationSendMessages)
	require.Greater(t, len(sends), 1)
	require.Equal(t, sends[0], sends[len(sends)-1], "the replay is the frame that the server first read")
}

// largestPooledRequestBuf is the most capacity among the buffers that the
// request pool hands out next.
func largestPooledRequestBuf() int {
	taken := make([]*[]byte, 8)
	largest := 0
	for index := range taken {
		taken[index] = acquireRequestBuf()
		largest = max(largest, cap(*taken[index]))
	}
	for _, buffer := range taken {
		releaseRequestBuf(buffer)
	}
	return largest
}

// TestSendMessages_ALongerBatchKeepsTheRequestBufferPooled pins the growth of
// the request buffer. A batch that fits the ceiling of the pool grows the
// buffer that a shorter batch left, and the pool takes the grown buffer back.
func TestSendMessages_ALongerBatchKeepsTheRequestBufferPooled(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector makes sync.Pool drop entries at random")
	}
	// One P and no collection, so an acquire takes the buffer that the
	// release before it put back. The two collections empty the pool first.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runtime.GC()
	runtime.GC()
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	client, serverConn := newOfflinePipeClient(t)
	servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() != vsr.OperationSendMessages {
			return nil
		}
		return committedReply(read, 0)
	})
	stream, topic := numericIdentifier(t, 1), numericIdentifier(t, 2)
	payload := make([]byte, 204)
	send := func(count int) {
		messages := make([]iggcon.IggyMessage, count)
		for index := range messages {
			messages[index].Payload = payload
		}
		_, err := client.SendMessages(context.Background(), stream, topic, iggcon.PartitionId(0), messages)
		require.NoError(t, err)
	}

	send(13500)
	left := largestPooledRequestBuf()
	require.Greater(t, left+left/4, maxPooledBufSize, "a quarter over the buffer of the shorter batch passes the ceiling")

	send(16384)

	assert.Greater(t, largestPooledRequestBuf(), left, "the pool holds the buffer that the longer batch grew")
}

func TestExchange_LostLinkKeepsTheSessionAndTheSentWrite(t *testing.T) {
	for _, event := range []struct {
		name   string
		answer func(attempt int, read request) []byte
	}{
		{"no_session_eviction", func(int, request) []byte { return evictionFrame(vsr.EvictionNoSession, 0, 0) }},
		{"stale_client_eviction", func(int, request) []byte { return evictionFrame(vsr.EvictionStaleClient, 0, 0) }},
		{"mismatched_reply", func(int, request) []byte { return replyFrame(vsr.OperationDeleteStream, resultSection()) }},
		{"unproved_reply", uncertainAnswer},
	} {
		for _, write := range sentWrites(t) {
			t.Run(event.name+"/"+write.name, func(t *testing.T) {
				client, serverConn := newOfflinePipeClient(t)
				attempts := make(map[uint64]int)
				first := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
					if read.operation() != write.operation {
						return nil
					}
					attempt := attempts[read.requestID()]
					attempts[read.requestID()]++
					return event.answer(attempt, read)
				})
				client.mtx.Lock()
				session := client.session.SessionID()
				client.mtx.Unlock()
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()

				err := write.send(ctx, client)

				var uncertain ierror.OperationUncertain
				require.ErrorAs(t, err, &uncertain)
				client.mtx.Lock()
				bound, kept := client.session.Bound(), client.session.SessionID()
				client.mtx.Unlock()
				require.True(t, bound, "the session outlives the link")
				require.Equal(t, session, kept)

				replacementConn, clientConn := net.Pipe()
				t.Cleanup(func() { _ = replacementConn.Close() })
				replacement := servePartitionOperations(t, replacementConn, func(_ int, read request) []byte {
					if read.code() == uint32(command.BindSessionCode) {
						return bindReplyFrame(0, read.sessionID())
					}
					return committedReply(read, 0)
				})
				client.links.mu.Lock()
				client.links.slots[0].link = newTCPLink(clientConn, "pipe")
				client.links.mu.Unlock()

				require.NoError(t, client.ResolveOperation(context.Background(), uncertain.OperationID))

				reads := replacement.recorded()
				require.NotEmpty(t, reads)
				require.Equal(t, uint32(command.BindSessionCode), reads[0].code())
				require.Equal(t, session, reads[0].sessionID(), "the new link binds the same session")
				written, replayed := requestsFor(first.recorded(), write.operation), requestsFor(reads, write.operation)
				require.NotEmpty(t, written)
				require.Len(t, replayed, 1)
				require.Equal(t, written[0], replayed[0], "the replay is the frame that the server first read")
			})
		}
	}
}

func TestExchange_EvictedPollThatMovesItsConsumerEndsWithItsUnknownOutcome(t *testing.T) {
	for _, test := range []struct {
		name       string
		reason     vsr.EvictionReason
		strategy   iggcon.PollingStrategy
		autoCommit bool
		want       error
	}{
		{"no_session/auto_commit", vsr.EvictionNoSession, iggcon.FirstPollingStrategy(), true, ierror.FetchProgressUncertain{}},
		{"no_session/next", vsr.EvictionNoSession, iggcon.NextPollingStrategy(), false, ierror.ErrTransientNotCommitted},
		{"no_session/read_only", vsr.EvictionNoSession, iggcon.FirstPollingStrategy(), false, ierror.ErrTransientNotCommitted},
		{"stale_client/auto_commit", vsr.EvictionStaleClient, iggcon.NextPollingStrategy(), true, ierror.FetchProgressUncertain{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, serverConn := newOfflinePipeClient(t)
			server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
				return evictionFrame(test.reason, 0, 0)
			})
			partition := uint32(0)

			_, err := client.pollMessages(context.Background(), numericIdentifier(t, 1), numericIdentifier(t, 2),
				iggcon.NewSingleConsumer(numericIdentifier(t, 3)), test.strategy, 1, test.autoCommit, &partition)

			require.ErrorIs(t, err, test.want)
			require.Equal(t, 1, requestCount(server.recorded(), command.PollMessagesCode))
		})
	}
}

func TestExchange_DenyReplyToASentWriteStaysDefinitive(t *testing.T) {
	for _, write := range sentWrites(t) {
		t.Run(write.name, func(t *testing.T) {
			client, serverConn := newOfflinePipeClient(t)
			server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
				return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
			})

			err := write.send(context.Background(), client)

			require.ErrorIs(t, err, ierror.ErrNotConnected)
			require.NotErrorIs(t, err, ierror.ErrOperationUncertain)
			written := requestsFor(server.recorded(), write.operation)
			require.Len(t, written, 1)
			require.ErrorIs(t, client.ResolveOperation(context.Background(), written[0].requestID()), ierror.ErrOperationNotRetained)
		})
	}
}

func TestExchange_MapsEveryEvictionReasonThatReachesTheCaller(t *testing.T) {
	tests := []struct {
		reason vsr.EvictionReason
		want   error
	}{
		{reason: vsr.EvictionInvalidCredentials, want: ierror.ErrInvalidCredentials},
		{reason: vsr.EvictionInvalidToken, want: ierror.ErrInvalidPersonalAccessToken},
		{reason: vsr.EvictionMalformedLogin, want: ierror.ErrInvalidFormat},
		{reason: vsr.EvictionInvalidRequestBody, want: ierror.ErrInvalidCommand},
	}
	for _, test := range tests {
		client, serverConn := newPipeClient(t)
		client.config.reconnection.enabled = false
		serve(serverConn, func(_ int, _ request) []byte {
			return evictionFrame(test.reason, 0, 0)
		})

		_, err := client.SendBinaryRequest(context.Background(), uint32(command.PingCode), nil)
		assert.ErrorIs(t, err, test.want, "reason %d", test.reason)
	}
}

func TestExchange_InvalidatesTheConnectionOnAFrameShorterThanItsHeader(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	serve(serverConn, func(_ int, _ request) []byte {
		frame := replyFrame(vsr.OperationNonReplicated, nil)
		binary.LittleEndian.PutUint32(frame[frameOffsetSize:], vsr.HeaderSize-1)
		return frame
	})

	_, err := client.SendBinaryRequest(context.Background(), uint32(command.PingCode), nil)
	assert.ErrorIs(t, err, ierror.ErrInvalidCommand)
	assert.False(t, linkReady(client.links.any()),
		"the stream is at an unknown boundary, so the connection is dropped")
}

func TestExchange_RejectsAFrameAboveTheTransportLimitWithoutReadingItsBody(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	serve(serverConn, func(_ int, _ request) []byte {
		frame := replyFrame(vsr.OperationNonReplicated, nil)
		binary.LittleEndian.PutUint32(frame[frameOffsetSize:], vsr.MaxFrameSize+1)
		return frame
	})

	_, err := client.SendBinaryRequest(context.Background(), uint32(command.PingCode), nil)
	assert.ErrorIs(t, err, ierror.ErrInvalidCommand)
	assert.False(t, linkReady(client.links.any()))
}

func TestExchange_InvalidatesTheConnectionWhenTheReplyIsCutShort(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	serve(serverConn, func(_ int, _ request) []byte {
		_ = serverConn.Close()
		return nil
	})

	_, err := client.SendBinaryRequest(context.Background(), uint32(command.PingCode), nil)
	assert.ErrorIs(t, err, ierror.ErrTransientNotCommitted)
	assert.False(t, linkReady(client.links.any()))
}

func TestExchange_CancellationDoesNotCloseTheSharedConnection(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	ctx, cancel := context.WithCancel(context.Background())
	serve(serverConn, func(_ int, _ request) []byte {
		cancel()
		return nil
	})

	_, err := client.SendBinaryRequest(ctx, uint32(command.PingCode), nil)
	assert.ErrorIs(t, err, ierror.ErrTransientNotCommitted)
	assert.True(t, linkReady(client.links.any()))
}

func TestSendMessages_DecodesTheConfirmations(t *testing.T) {
	client, serverConn := newPipeClient(t)
	confirmations := binary.LittleEndian.AppendUint32(nil, 1)
	confirmations = binary.LittleEndian.AppendUint32(confirmations, 3)
	confirmations = binary.LittleEndian.AppendUint32(confirmations, 2)
	confirmations = binary.LittleEndian.AppendUint32(confirmations, 1)
	confirmations = binary.LittleEndian.AppendUint64(confirmations, 42)
	server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationSendMessages, confirmations)
	})

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	response, err := client.SendMessages(context.Background(),
		numericIdentifier(t, 3), numericIdentifier(t, 2),
		iggcon.PartitionId(1), []iggcon.IggyMessage{message})
	require.NoError(t, err)

	assert.Equal(t, []iggcon.SendMessagesConfirmation{
		{StreamId: 3, TopicId: 2, PartitionId: 1, BaseOffset: 42},
	}, response.Confirmations)

	recorded := server.recorded()
	require.Len(t, recorded, 2)
	assert.Equal(t, uint32(command.GetPartitionRouteCode), recorded[0].code())
	assert.Equal(t, vsr.OperationSendMessages, recorded[1].operation())
	assert.Equal(t, uint32(1), recorded[1].partitionID(t))
	assert.Equal(t, uint64(2), recorded[1].requestID(),
		"the route query and send have distinct ids")
}

func TestSendMessages_RejectsAnEmptyReplyBody(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		// The server answers a replicated request on a dead session with an
		// empty status-0 reply. Nothing was written, so reading it as a
		// successful send would silently drop the batch.
		return replyFrame(vsr.OperationSendMessages, nil)
	})

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	_, err = client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1),
		iggcon.PartitionId(0), []iggcon.IggyMessage{message})
	assert.ErrorIs(t, err, ierror.ErrOperationUncertain)
}

func TestSendMessages_AcceptsAZeroCountConfirmationBody(t *testing.T) {
	client, serverConn := newPipeClient(t)
	servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
	})

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	response, err := client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1),
		iggcon.PartitionId(0), []iggcon.IggyMessage{message})
	require.NoError(t, err)
	assert.Empty(t, response.Confirmations)
}

// zeroConfirmations builds a confirmation section with a zero entry count.
func zeroConfirmations() []byte {
	return binary.LittleEndian.AppendUint32(nil, 0)
}

func TestSendMessages_DegradesAnUnreadableConfirmationBody(t *testing.T) {
	client, serverConn := newPipeClient(t)
	servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		// The batch already committed, so a decode failure must not surface as
		// an error a caller would retry into a duplicate write.
		return replyFrame(vsr.OperationSendMessages, []byte{1, 0, 0, 0, 0xFF})
	})

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	response, err := client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1),
		iggcon.PartitionId(0), []iggcon.IggyMessage{message})
	require.NoError(t, err)
	assert.Empty(t, response.Confirmations)
}

func TestSendMessages_ResolvesKeyPartitioningToAnExplicitPartition(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationSendMessages {
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
		return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 4))
	}, 4)

	key, err := iggcon.EntityIdString("order-key-1")
	require.NoError(t, err)
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1), key, []iggcon.IggyMessage{message})
	require.NoError(t, err)

	recorded := server.recorded()
	require.Len(t, recorded, 3)
	assert.Equal(t, uint32(command.GetPartitionRouteCode), recorded[0].code())
	assert.Equal(t, uint32(command.GetPartitionRouteCode), recorded[1].code())
	// 0x0D3FE0E1 modulo four partitions.
	assert.Equal(t, uint32(1), recorded[2].partitionID(t))
}

func TestSendMessages_RoundRobinsBalancedPartitioning(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationSendMessages {
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
		return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 3))
	}, 3)

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	for range 4 {
		_, err = client.SendMessages(context.Background(),
			numericIdentifier(t, 1), numericIdentifier(t, 1),
			iggcon.None(), []iggcon.IggyMessage{message})
		require.NoError(t, err)
	}

	var partitions []uint32
	for _, recorded := range server.recorded() {
		if recorded.operation() == vsr.OperationSendMessages {
			partitions = append(partitions, recorded.partitionID(t))
		}
	}
	assert.Equal(t, []uint32{0, 1, 2, 0}, partitions)

	metadataRequests := 0
	for _, recorded := range server.recorded() {
		if recorded.code() == uint32(command.GetPartitionRouteCode) {
			metadataRequests++
		}
	}
	assert.Equal(t, 3, metadataRequests, "each partition route is cached after its first read")
}

// The partition refuses a stale context before admission, so one resend of
// the same frame under a fresh context cannot write the batch twice.
func TestSendMessages_CachesTheContextAndRefreshesItOnceAfterARefusal(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.MessageCompression = iggcon.MESSAGE_COMPRESSION_S2
	var served, accepted atomic.Uint64
	server := serve(serverConn, func(_ int, read request) []byte {
		switch {
		case read.code() == uint32(command.GetPartitionRouteCode):
			body := make([]byte, iggcon.PartitionRouteSize)
			binary.LittleEndian.PutUint64(body, served.Load())
			binary.LittleEndian.PutUint32(body[20:], 2)
			return replyFrame(vsr.OperationNonReplicated, body)
		case read.incarnation() != accepted.Load():
			return statusReplyFrame(vsr.OperationSendMessages, uint32(ierror.HistoryUnavailableCode), nil)
		default:
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
	})
	// The encoder compresses payloads in place, so a second encode of this
	// batch changes the frame.
	message, err := iggcon.NewIggyMessage([]byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ+/"))
	require.NoError(t, err)
	send := func(servedIncarnation, acceptedIncarnation uint64) error {
		served.Store(servedIncarnation)
		accepted.Store(acceptedIncarnation)
		_, err := client.SendMessages(context.Background(), numericIdentifier(t, 1), numericIdentifier(t, 2),
			iggcon.PartitionId(1), []iggcon.IggyMessage{message})
		return err
	}

	require.NoError(t, send(1, 1))
	require.NoError(t, send(1, 1))
	require.NoError(t, send(2, 2), "a stale cached context is refreshed once")
	require.ErrorIs(t, send(3, 4), ierror.ErrHistoryUnavailable, "a refreshed context is not refreshed again")

	recorded := server.recorded()
	assert.Equal(t, 3, requestCount(recorded, command.GetPartitionRouteCode))
	var sends []request
	for _, read := range recorded {
		if read.operation() == vsr.OperationSendMessages {
			sends = append(sends, read)
		}
	}
	require.Len(t, sends, 6)
	assert.Equal(t, uint64(2), sends[3].incarnation())
	assert.Equal(t, sends[2].payload, sends[3].payload, "the resend must not encode the batch again")
}

func TestSendMessages_RejectsAnEmptyBatch(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationSendMessages, nil)
	})

	_, err := client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1), iggcon.PartitionId(0), nil)
	assert.ErrorIs(t, err, ierror.ErrInvalidMessagesCount)
	assert.Empty(t, server.recorded())
}

func topicDetailsBody(t *testing.T, partitionsCount uint32) []byte {
	t.Helper()

	const nameLenOffset = 32
	name := "orders"
	body := make([]byte, nameLenOffset+1+len(name)+4+4)
	binary.LittleEndian.PutUint32(body[0:4], 1)
	binary.LittleEndian.PutUint32(body[12:16], partitionsCount)
	body[nameLenOffset] = byte(len(name))
	copy(body[nameLenOffset+1:], name)
	return body
}

// partitionDetailsBody is one GetTopic/CreateTopic partition entry: zeroed
// counters and context, then the two u8-counted node lists.
func partitionDetailsBody(id uint32, members, inSyncMembers []uint8) []byte {
	body := binary.LittleEndian.AppendUint32(nil, id)
	body = append(body, make([]byte, 8+4+8+8+8+iggcon.PartitionContextSize)...)
	body = append(body, uint8(len(members)))
	body = append(body, members...)
	body = append(body, uint8(len(inSyncMembers)))
	return append(body, inSyncMembers...)
}

// A sign-in between OperationContext and the send ends the call, so the send
// does not go out under the new session.
func TestSendMessages_StartedBeforeASignInEndsWithoutAWrite(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationSendMessages, nil)
	})
	ctx, cancel := client.OperationContext(context.Background())
	defer cancel()

	client.mtx.Lock()
	client.endSignInEpochLocked(nil)
	client.mtx.Unlock()

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	_, err = client.SendMessages(ctx, numericIdentifier(t, 3), numericIdentifier(t, 2),
		iggcon.PartitionId(1), []iggcon.IggyMessage{message})
	require.ErrorIs(t, err, ierror.ErrUnauthenticated)
	for _, read := range server.recorded() {
		assert.NotEqual(t, vsr.OperationSendMessages, read.operation(), "the send was written")
	}
}

// A send whose context ended before it starts is not written.
func TestSendMessages_WithAnEndedContextIsNotAccepted(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationSendMessages, nil)
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	_, err = client.SendMessages(ctx, numericIdentifier(t, 3), numericIdentifier(t, 2),
		iggcon.PartitionId(1), []iggcon.IggyMessage{message})
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	assert.Empty(t, server.recorded())
}

// A wrapper that works on polled messages sees the end of the sign-in that the
// poll started in, and a later call does not.
func TestSessionErr_FollowsTheSignInOfTheCall(t *testing.T) {
	client, _ := newPipeClient(t)
	ctx, cancel := client.DeferredContext(context.Background(), time.Minute)
	defer cancel()
	require.NoError(t, client.SessionErr(ctx))

	client.mtx.Lock()
	client.endSignInEpochLocked(nil)
	client.mtx.Unlock()

	require.ErrorIs(t, client.SessionErr(ctx), ierror.ErrUnauthenticated)
	require.NoError(t, ctx.Err())
	later, cancelLater := client.DeferredContext(context.Background(), time.Minute)
	defer cancelLater()
	require.NoError(t, client.SessionErr(later))
}

// A call of one client with the context of another keeps its own sign-in.
func TestSessionErr_KeepsTheSignInsOfNestedClientsApart(t *testing.T) {
	endSignIn := func(client *IggyTcpClient) {
		client.mtx.Lock()
		defer client.mtx.Unlock()
		client.endSignInEpochLocked(nil)
	}
	for name, start := range map[string]func(*IggyTcpClient, context.Context) (context.Context, context.CancelFunc){
		"operation": (*IggyTcpClient).OperationContext,
		"deferred": func(client *IggyTcpClient, ctx context.Context) (context.Context, context.CancelFunc) {
			return client.DeferredContext(ctx, time.Minute)
		},
	} {
		t.Run(name, func(t *testing.T) {
			outer, _ := newPipeClient(t)
			inner, serverConn := newPipeClient(t)
			server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
				return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
			})
			outerCtx, cancelOuter := start(outer, context.Background())
			defer cancelOuter()
			innerCtx, cancelInner := start(inner, outerCtx)
			defer cancelInner()

			endSignIn(outer)
			require.ErrorIs(t, outer.SessionErr(innerCtx), ierror.ErrUnauthenticated)
			require.NoError(t, inner.SessionErr(innerCtx))
			send := func(ctx context.Context) error {
				_, err := inner.SendMessages(ctx, numericIdentifier(t, 3), numericIdentifier(t, 2),
					iggcon.PartitionId(1), []iggcon.IggyMessage{{Payload: []byte("payload")}})
				return err
			}
			require.NoError(t, send(outerCtx))
			require.NoError(t, send(innerCtx))

			endSignIn(inner)
			require.ErrorIs(t, inner.SessionErr(innerCtx), ierror.ErrUnauthenticated)
			written := len(server.recorded())
			require.ErrorIs(t, send(innerCtx), ierror.ErrUnauthenticated)
			assert.Len(t, server.recorded(), written, "the send was written")
		})
	}
}

// CheckSendSize accepts the longest request that can be sent and refuses one
// more byte with the error that sending it returns.
func TestCheckSendSize_FailsAsTheSendDoes(t *testing.T) {
	// The request header, 26 bytes of metadata with numeric ids and a partition
	// id, the batch header and the headers of two messages.
	const fixed = vsr.HeaderSize + 26 + batch.HeaderSize + 2*batch.MessageHeaderSize
	const userHeaders = 1000
	streamId, topicId, partitioning := numericIdentifier(t, 3), numericIdentifier(t, 2), iggcon.PartitionId(1)
	for _, test := range []struct {
		name            string
		maxPendingBytes int
		extra           int
		want            error
	}{
		{"longest", DefaultMaxPendingOperationBytes, 0, nil},
		{"above the pending limit", DefaultMaxPendingOperationBytes, 1, ierror.ErrInvalidSizeBytes},
		{"longest frame", 2 * vsr.MaxFrameSize, 0, nil},
		{"above the frame limit", 2 * vsr.MaxFrameSize, 1, ierror.ErrInvalidConfiguration},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, serverConn := newPipeClient(t)
			servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
				return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
			})
			client.config.maxPendingBytes = test.maxPendingBytes
			client.operations = newOperationRegistry(DefaultMaxPendingOperations, test.maxPendingBytes)
			payloads := vsr.MaxFrameSize - fixed - userHeaders + test.extra
			payload := make([]byte, payloads-payloads/2)
			messages := []iggcon.IggyMessage{
				{Payload: payload, UserHeaders: make([]byte, userHeaders)},
				{Payload: payload[:payloads/2]},
			}

			_, err := client.SendMessages(context.Background(), streamId, topicId, partitioning, messages)
			require.ErrorIs(t, err, test.want)
			require.ErrorIs(t, client.CheckSendSize(streamId, topicId, partitioning, len(messages),
				uint64(payloads), userHeaders), test.want)
		})
	}
}

// Each kind of partitioning is sent as a partition id, so its own value does
// not count.
func TestCheckSendSize_CountsThePartitionIdOfEachKind(t *testing.T) {
	client, _ := newPipeClient(t)
	const longest = vsr.MaxFrameSize - vsr.HeaderSize - 26 - batch.HeaderSize - batch.MessageHeaderSize
	key, err := iggcon.EntityIdString("a key longer than a partition id")
	require.NoError(t, err)
	for _, partitioning := range []iggcon.Partitioning{iggcon.PartitionId(1), iggcon.None(), key} {
		check := func(payloads uint64) error {
			return client.CheckSendSize(numericIdentifier(t, 3), numericIdentifier(t, 2), partitioning, 1, payloads, 0)
		}
		require.NoError(t, check(longest))
		require.ErrorIs(t, check(longest+1), ierror.ErrInvalidSizeBytes)
	}
}

// The caller passes the compressed length, so compression changes no size.
func TestCheckSendSize_CountsCompressedPayloads(t *testing.T) {
	const longest = vsr.MaxFrameSize - vsr.HeaderSize - 26 - batch.HeaderSize - batch.MessageHeaderSize
	for _, compression := range []iggcon.IggyMessageCompression{
		iggcon.MESSAGE_COMPRESSION_S2, iggcon.MESSAGE_COMPRESSION_S2_BETTER, iggcon.MESSAGE_COMPRESSION_S2_BEST,
	} {
		client, _ := newPipeClient(t)
		client.MessageCompression = compression
		require.Equal(t, compression, client.PayloadCompression())
		check := func(messagesCount int, payloads, userHeaders uint64) error {
			return client.CheckSendSize(numericIdentifier(t, 3), numericIdentifier(t, 2), iggcon.PartitionId(1),
				messagesCount, payloads, userHeaders)
		}
		require.NoError(t, check(1, longest, 0))
		require.ErrorIs(t, check(1, longest+1, 0), ierror.ErrInvalidSizeBytes)
		require.NoError(t, check(1, 0, longest))
		require.ErrorIs(t, check(1, 0, longest+1), ierror.ErrInvalidSizeBytes)
		require.ErrorIs(t, check(1, longest, 1), ierror.ErrInvalidSizeBytes)
		require.ErrorIs(t, check(vsr.MaxFrameSize/batch.MessageHeaderSize, 0, 0), ierror.ErrInvalidSizeBytes)
	}
}

func TestSendCompressedMessages_SendsThePayloadAsItIs(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.MessageCompression = iggcon.MESSAGE_COMPRESSION_S2
	var sent []byte
	servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		sent = read.payload
		return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
	})
	payload := bytes.Repeat([]byte("compressed"), 10)

	_, err := client.SendCompressedMessages(context.Background(), numericIdentifier(t, 3), numericIdentifier(t, 2),
		iggcon.PartitionId(1), []iggcon.IggyMessage{{Payload: payload}})
	require.NoError(t, err)
	require.True(t, bytes.HasSuffix(sent, payload), "the payload was compressed again")
}
