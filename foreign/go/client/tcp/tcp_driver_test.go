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
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/require"
)

// recoveryWaitDeadline bounds how long a test call waits for a held recovery.
const recoveryWaitDeadline = 100 * time.Millisecond

func committedReply(read request, code ierror.Code) []byte {
	var body []byte
	if code == 0 {
		body = resultSection()
	} else {
		body = resultSection(uint32(code))
	}
	reply := replyFrame(read.operation(), body)
	copy(reply[128:144], read.header[144:160])
	copy(reply[160:176], read.header[128:144])
	copy(reply[224:232], read.header[200:208])
	binary.LittleEndian.PutUint64(reply[176:184], 1)
	binary.LittleEndian.PutUint64(reply[184:192], 1)
	reply[220] = 1
	return reply
}

// serveWrites numbers each write in arrival order and counts the attempts that
// carry its request ID, both from 0, so a test scripts every attempt.
func serveWrites(peer net.Conn, answer func(write, attempt int, read request) []byte) *fakeServer {
	writes, attempts := make(map[uint64]int), make(map[uint64]int)
	return serve(peer, func(_ int, read request) []byte {
		id := read.requestID()
		if _, seen := writes[id]; !seen {
			writes[id] = len(writes)
		}
		attempt := attempts[id]
		attempts[id]++
		return answer(writes[id], attempt, read)
	})
}

// uncertainAnswer answers the first two attempts of a write: 57 makes it
// uncertain and an unproved rejection ends the call with OperationUncertain.
func uncertainAnswer(attempt int, read request) []byte {
	if attempt == 0 {
		return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
	}
	reply := replyFrame(read.operation(), resultSection(uint32(ierror.UnauthorizedCode)))
	reply[220] = 0
	return reply
}

func uncertainWrite(t *testing.T, client *IggyTcpClient) uint64 {
	t.Helper()
	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, err, &uncertain)
	return uncertain.OperationID
}

func createStreams(reads []request) []request {
	return requestsFor(reads, vsr.OperationCreateStream)
}

func TestDriverRetainsUnprovedRejectionAndResolvesExactCommittedResult(t *testing.T) {
	client, peer := newPipeClient(t)
	var calls atomic.Uint32
	server := serve(peer, func(_ int, read request) []byte {
		if read.code() == uint32(command.BindSessionCode) {
			return bindReplyFrame(7, read.sessionID())
		}
		switch calls.Add(1) {
		case 1:
			return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
		case 2:
			reply := replyFrame(read.operation(), resultSection(uint32(ierror.UnauthorizedCode)))
			reply[220] = 0
			return reply
		case 3:
			return committedReply(read, ierror.UnauthorizedCode)
		default:
			return committedReply(read, 0)
		}
	})
	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, err, &uncertain)
	_, err = client.do(context.Background(), &command.CreateStream{Name: "blocked"})
	var blocked ierror.LaneBlocked
	require.ErrorAs(t, err, &blocked)
	require.Equal(t, uncertain.OperationID, blocked.OperationID)
	require.ErrorIs(t, client.ResolveOperation(context.Background(), uncertain.OperationID), ierror.ErrUnauthorized)
	require.ErrorIs(t, client.ResolveOperation(context.Background(), uncertain.OperationID), ierror.ErrUnauthorized)
	_, err = client.do(context.Background(), &command.CreateStream{Name: "next"})
	require.NoError(t, err)
	var mutations []request
	for _, read := range server.recorded() {
		if read.operation() == vsr.OperationCreateStream {
			mutations = append(mutations, read)
		}
	}
	require.Len(t, mutations, 4)
	require.Equal(t, mutations[0].header, mutations[1].header)
	require.Equal(t, mutations[0].header, mutations[2].header)
	require.Equal(t, mutations[0].payload, mutations[2].payload)
	require.Greater(t, mutations[3].requestID(), uncertain.OperationID)
}

func TestDriverResolversOfOneUncertainWriteShareItsProvedOutcome(t *testing.T) {
	for _, outcome := range []struct {
		name string
		code ierror.Code
		want error
	}{
		{"success", 0, nil},
		{"rejection", ierror.UnauthorizedCode, ierror.ErrUnauthorized},
		{"session_end", ierror.StaleClientCode, ierror.ErrStaleClient},
	} {
		for _, racing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/racing_%t", outcome.name, racing), func(t *testing.T) {
				client, peer := newOfflinePipeClient(t)
				replayed, release := make(chan struct{}), make(chan struct{})
				server := serveWrites(peer, func(_, attempt int, read request) []byte {
					if attempt < 2 {
						return uncertainAnswer(attempt, read)
					}
					if attempt == 2 {
						close(replayed)
						<-release
					}
					return committedReply(read, outcome.code)
				})
				id := uncertainWrite(t, client)
				first, second := make(chan error, 1), make(chan error, 1)
				resolve := func(result chan<- error) { result <- client.ResolveOperation(context.Background(), id) }
				go resolve(first)
				<-replayed
				if racing {
					go resolve(second)
					require.Never(t, func() bool { return len(second) != 0 }, 20*time.Millisecond, time.Millisecond,
						"the second resolver waits for the running replay")
					func() {
						// Held links stop the first resolver inside a session recovery,
						// so the second one sees whether the proof came before it.
						client.links.mu.Lock()
						defer client.links.mu.Unlock()
						close(release)
						require.Equal(t, outcome.want, <-second)
					}()
				} else {
					close(release)
				}
				require.Equal(t, outcome.want, <-first)
				if !racing {
					resolve(second)
					require.Equal(t, outcome.want, <-second)
				}
				require.Len(t, createStreams(server.recorded()), 3, "two attempts and one replay")
			})
		}
	}
}

func TestDriverProvedOutcomesSurviveASessionResetUntilTheyAgeOut(t *testing.T) {
	for _, reset := range []string{"resetSession", "recoverSession"} {
		t.Run(reset, func(t *testing.T) {
			client, peer := newPipeClient(t)
			client.config.reconnection.enabled = false
			client.config.serverAddress = "invalid-address"
			outcomes := []struct {
				code ierror.Code
				want error
			}{{0, nil}, {ierror.UnauthorizedCode, ierror.ErrUnauthorized}, {0, nil}}
			client.operations = newOperationRegistry(len(outcomes)-1, DefaultMaxPendingOperationBytes)
			server := serveWrites(peer, func(write, attempt int, read request) []byte {
				if attempt < 2 {
					return uncertainAnswer(attempt, read)
				}
				return committedReply(read, outcomes[write].code)
			})
			ids := make([]uint64, len(outcomes))
			for write, outcome := range outcomes {
				ids[write] = uncertainWrite(t, client)
				require.Equal(t, outcome.want, client.ResolveOperation(context.Background(), ids[write]))
			}
			if reset == "resetSession" {
				client.resetSession(true)
			} else {
				holdRecovery(t, client)
				recoverNow(client)
			}
			require.ErrorIs(t, client.ResolveOperation(context.Background(), ids[0]), ierror.ErrOperationNotRetained,
				"the oldest outcome aged out of a record of two")
			for write := 1; write < len(ids); write++ {
				require.Equal(t, outcomes[write].want, client.ResolveOperation(context.Background(), ids[write]))
			}
			require.Len(t, createStreams(server.recorded()), 3*len(outcomes), "no replay after the proofs")
		})
	}
}

func TestDriverReplayAfterAConcurrentAbandonKeepsItsLaneAndRecordsItsProof(t *testing.T) {
	for _, transient := range []bool{false, true} {
		t.Run(fmt.Sprintf("first_reply_57_%t", transient), func(t *testing.T) {
			client, peer := newPipeClient(t)
			replayed, release := make(chan struct{}), make(chan struct{})
			server := serveWrites(peer, func(write, attempt int, read request) []byte {
				switch {
				case write == 0 && attempt < 2:
					return uncertainAnswer(attempt, read)
				case write == 0 && attempt == 2:
					close(replayed)
					<-release
					if transient {
						return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
					}
				}
				return committedReply(read, 0)
			})
			id := uncertainWrite(t, client)
			resolved := make(chan error, 1)
			go func() { resolved <- client.ResolveOperation(context.Background(), id) }()
			<-replayed
			require.NoError(t, client.AbandonOperation(context.Background(), id))
			next := make(chan error, 1)
			go func() { _, err := client.do(context.Background(), &command.CreateStream{Name: "next"}); next <- err }()
			require.Eventually(t, func() bool {
				client.operations.mu.Lock()
				defer client.operations.mu.Unlock()
				lane := client.operations.lanes[laneKey{}]
				return lane != nil && len(lane.waiters) == 1
			}, time.Second, time.Millisecond, "the next write waits for the lane of the replay")
			close(release)
			require.NoError(t, <-resolved)
			require.NoError(t, <-next)
			require.NoError(t, client.ResolveOperation(context.Background(), id))
			creates := createStreams(server.recorded())
			replays := 1
			if transient {
				replays = 2
			}
			require.Len(t, creates, 2+replays+1)
			for _, create := range creates[:len(creates)-1] {
				require.Equal(t, id, create.requestID())
			}
			require.Greater(t, creates[len(creates)-1].requestID(), id)
		})
	}
}

func TestDriverCommittedLifecycleBusyUsesNewIDOnlyBeforeUncertainty(t *testing.T) {
	for _, firstUncertain := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "after"}[firstUncertain], func(t *testing.T) {
			client, peer := newPipeClient(t)
			var calls atomic.Uint32
			server := serve(peer, func(_ int, read request) []byte {
				if read.code() == uint32(command.BindSessionCode) {
					return bindReplyFrame(7, read.sessionID())
				}
				call := calls.Add(1)
				if call == 1 && firstUncertain {
					return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
				}
				if call == 1 || firstUncertain && call == 2 {
					return committedReply(read, ierror.LifecycleBusyCode)
				}
				return committedReply(read, 0)
			})
			_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
			if firstUncertain {
				require.ErrorIs(t, err, ierror.ErrLifecycleBusy)
			} else {
				require.NoError(t, err)
			}
			var mutations []request
			for _, read := range server.recorded() {
				if read.operation() == vsr.OperationCreateStream {
					mutations = append(mutations, read)
				}
			}
			require.Len(t, mutations, 2)
			if firstUncertain {
				require.Equal(t, mutations[0].header, mutations[1].header)
			} else {
				require.NotEqual(t, mutations[0].requestID(), mutations[1].requestID())
			}
			_, err = client.do(context.Background(), &command.CreateStream{Name: "released"})
			require.NoError(t, err)
		})
	}
}

func TestDriverLaneAdmissionDeadlineDoesNotConsumeRequestID(t *testing.T) {
	client, peer := newPipeClient(t)
	firstReceived := make(chan struct{})
	release := make(chan struct{})
	serve(peer, func(_ int, read request) []byte { close(firstReceived); <-release; return committedReply(read, 0) })
	firstDone := make(chan error, 1)
	go func() {
		_, err := client.do(context.Background(), &command.CreateStream{Name: "first"})
		firstDone <- err
	}()
	<-firstReceived
	before := client.session.CurrentRequestID()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := client.do(ctx, &command.CreateStream{Name: "queued"})
	require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
	require.Equal(t, before, client.session.CurrentRequestID())
	close(release)
	require.NoError(t, <-firstDone)
}

func TestDriverLinkAdmissionDeadlineReportsNotAccepted(t *testing.T) {
	for _, kind := range []string{"mutation", "read", "progress"} {
		t.Run(kind, func(t *testing.T) {
			client, peer := newPipeClient(t)
			server := servePartitionOperations(t, peer, func(_ int, read request) []byte {
				return replyFrame(read.operation(), emptyBatchBody(0))
			})
			stream, topic, group := groupConsumer(t)
			partition := uint32(0)
			consumer := iggcon.NewSingleConsumer(group.Id)
			_, err := client.pollMessages(context.Background(), stream, topic, consumer, iggcon.FirstPollingStrategy(), 1, false, &partition)
			require.NoError(t, err)
			before := len(server.recorded())
			link := client.links.metadata()
			for range cap(link.capacity) {
				link.capacity <- struct{}{}
			}
			defer func() {
				for range cap(link.capacity) {
					<-link.capacity
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
			defer cancel()
			switch kind {
			case "mutation":
				_, err = client.do(ctx, &command.CreateStream{Name: "unsent"})
			case "read":
				err = client.Ping(ctx)
			case "progress":
				_, err = client.pollMessages(ctx, stream, topic, consumer, iggcon.NextPollingStrategy(), 1, true, &partition)
			}
			require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
			require.Len(t, server.recorded(), before)
			require.Empty(t, client.operations.retained)
		})
	}
}

func TestDriverMalformedProgressReplyReportsUnknownWithoutReplay(t *testing.T) {
	client, peer := newPipeClient(t)
	var polls atomic.Uint32
	servePartitionOperations(t, peer, func(_ int, read request) []byte {
		polls.Add(1)
		return replyFrame(vsr.OperationCreateStream, nil)
	})
	stream, topic, group := groupConsumer(t)
	partition := uint32(0)
	_, err := client.pollMessages(context.Background(), stream, topic, iggcon.NewSingleConsumer(group.Id), iggcon.NextPollingStrategy(), 1, true, &partition)
	require.ErrorIs(t, err, ierror.FetchProgressUncertain{})
	require.Equal(t, uint32(1), polls.Load())
	require.Empty(t, client.operations.retained)
	require.Empty(t, client.operations.lanes)
}

func TestDriverCancelledMutationRetainsItsLaneUntilAbandon(t *testing.T) {
	client, peer := newPipeClient(t)
	received := make(chan struct{})
	serve(peer, func(_ int, read request) []byte { close(received); return nil })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := client.do(ctx, &command.CreateStream{Name: "lost"}); done <- err }()
	<-received
	cancel()
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, <-done, &uncertain)
	require.NoError(t, client.AbandonOperation(context.Background(), uncertain.OperationID))
	require.ErrorIs(t, client.AbandonOperation(context.Background(), uncertain.OperationID), ierror.ErrOperationNotRetained)
	ticket, err := client.operations.enter(context.Background(), laneKey{})
	require.NoError(t, err)
	ticket.finish(false)
}

func TestDriverUncertainMutationStaysUncertainWhenTheFenceChangesBeforeItsReplayIsSent(t *testing.T) {
	client, peer := newPipeClient(t)
	client.config.reconnection.enabled = false
	client.config.serverAddress = "invalid-address"
	link := client.links.metadata()
	unplug := make(chan struct{})
	defer close(unplug)
	firstID := make(chan uint64, 1)
	server := serve(peer, func(index int, read request) []byte {
		if read.code() == uint32(command.PingCode) {
			<-unplug
			return nil
		}
		if index == 0 {
			firstID <- read.requestID()
		}
		return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
	})
	plugged := make(chan struct{})
	fill := sync.OnceFunc(func() {
		// The server holds the first plug and the writer the second, the rest fill
		// the queue, so the replay waits in the link without being written.
		for plug := range cap(link.writes) + 2 {
			link.writes <- linkTestFrame(uint64(plug))
		}
		close(plugged)
	})
	client.testHookPause = func(delay time.Duration) time.Duration {
		fill()
		return delay
	}
	done := make(chan error, 1)
	go func() { _, err := client.do(context.Background(), &command.CreateStream{Name: "orders"}); done <- err }()
	id := <-firstID
	<-plugged
	require.Eventually(t, func() bool { link.mu.Lock(); defer link.mu.Unlock(); return link.pending[id] != nil }, time.Second, time.Millisecond)
	client.mtx.Lock()
	fence := client.sessionFence
	client.mtx.Unlock()
	client.recoverSession(fence)
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, <-done, &uncertain)
	require.Equal(t, id, uncertain.OperationID)
	creates := 0
	for _, read := range server.recorded() {
		if read.operation() == vsr.OperationCreateStream {
			creates++
		}
	}
	require.Equal(t, 1, creates)
	require.ErrorIs(t, client.ResolveOperation(context.Background(), id), ierror.ErrOperationNotRetained)
}

func TestDriverUnsentCallWaitsForARunningRecoveryUntilItsDeadline(t *testing.T) {
	for _, end := range []struct {
		name string
		want error
	}{{"recovery", ierror.ErrTransientNotAccepted}, {"logout", ierror.ErrUnauthenticated}} {
		for _, kind := range []string{"mutation", "read"} {
			t.Run(end.name+"/"+kind, func(t *testing.T) {
				client, peer := newPipeClient(t)
				client.config.reconnection.enabled = false
				client.config.serverAddress = "invalid-address"
				link := client.links.metadata()
				plugged, unplug := make(chan struct{}), make(chan struct{})
				defer close(unplug)
				server := serve(peer, func(index int, _ request) []byte {
					if index == 0 {
						close(plugged)
					}
					<-unplug
					return nil
				})
				for plug := range cap(link.writes) + 2 {
					link.writes <- linkTestFrame(uint64(plug))
				}
				<-plugged
				start := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), recoveryWaitDeadline)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if kind == "read" {
						done <- client.Ping(ctx)
						return
					}
					_, err := client.do(ctx, &command.CreateStream{Name: "orders"})
					done <- err
				}()
				require.Eventually(t, func() bool { link.mu.Lock(); defer link.mu.Unlock(); return len(link.pending) == 1 }, time.Second, time.Millisecond)
				if end.name == "recovery" {
					holdRecovery(t, client)
					recoverNow(client)
				} else {
					client.resetSession(true)
					client.links.disconnect(true)
				}
				require.ErrorIs(t, <-done, end.want)
				if end.name == "recovery" {
					require.GreaterOrEqual(t, time.Since(start), recoveryWaitDeadline, "the call waits for the recovery until its deadline")
				}
				require.Len(t, server.recorded(), 1, "only the first plug reached the server")
			})
		}
	}
}

func TestDriverSessionRecoveryHoldsUnsentCallsUntilItFails(t *testing.T) {
	client, peer := newPipeClient(t)
	client.config.reconnection.enabled = false
	client.config.serverAddress = "invalid-address"
	received := make(chan struct{}, 2)
	server := serve(peer, func(index int, _ request) []byte {
		if index < cap(received) {
			received <- struct{}{}
		}
		return nil
	})
	first := make(chan error, 1)
	go func() { _, err := client.do(context.Background(), &command.CreateStream{Name: "first"}); first <- err }()
	<-received
	read := make(chan error, 1)
	go func() { read <- client.Ping(context.Background()) }()
	<-received
	waiting := make(chan error, 1)
	go func() {
		_, err := client.do(context.Background(), &command.CreateStream{Name: "waiting"})
		waiting <- err
	}()
	require.Eventually(t, func() bool {
		client.operations.mu.Lock()
		defer client.operations.mu.Unlock()
		return len(client.operations.lanes[laneKey{}].waiters) == 1
	}, time.Second, time.Millisecond)
	release := holdRecovery(t, client)
	recoverNow(client)
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, <-first, &uncertain, "a sent mutation ends without waiting for the recovery")
	stream, topic, group := groupConsumer(t)
	partition := uint32(0)
	create := func() error {
		_, err := client.do(context.Background(), &command.CreateStream{Name: "unbound"})
		return err
	}
	poll := func() error {
		_, err := client.pollMessages(context.Background(), stream, topic, iggcon.NewSingleConsumer(group.Id), iggcon.FirstPollingStrategy(), 1, false, &partition)
		return err
	}
	created, polled := make(chan error, 1), make(chan error, 1)
	go func() { created <- create() }()
	go func() { polled <- poll() }()
	held := []chan error{read, waiting, created, polled}
	require.Never(t, func() bool {
		for _, call := range held {
			if len(call) != 0 {
				return true
			}
		}
		return false
	}, recoveryWaitDeadline, time.Millisecond, "the calls wait for the running recovery")
	release()
	awaitRecoveryEnd(t, client)
	require.ErrorIs(t, <-read, ierror.ErrNotConnected, "a failed recovery leaves no link to restart the read on")
	for _, call := range held[1:] {
		require.ErrorIs(t, <-call, ierror.ErrUnauthenticated, "a failed recovery leaves no session to restart under")
	}
	require.ErrorIs(t, create(), ierror.ErrUnauthenticated)
	require.ErrorIs(t, poll(), ierror.ErrUnauthenticated)
	require.Len(t, server.recorded(), 2, "no call went out again")
}

// Two creates wait in the lane of a create that the server answers with an
// eviction that ends the session. The sent create ends uncertain and never goes
// out again. The waiting ones keep their order and complete under the session
// of the recovery.
func TestDriverUnsentCallsInFlightAtAnEvictionCompleteUnderTheRecoveredSession(t *testing.T) {
	received, release := make(chan struct{}), make(chan struct{})
	var registers atomic.Uint64
	var server *testListener
	server = listenVSR(t, nil, func(connection, index int, read request) []byte {
		switch {
		case read.operation() == vsr.OperationRegister:
			return registerReplyFrame(7, managedLinkSession+registers.Add(1))
		case read.operation() == vsr.OperationCreateStream && bytes.Contains(read.payload, []byte("sent")):
			close(received)
			<-release
			return evictionFrame(vsr.EvictionSessionError, 0, 0)
		case read.operation() == vsr.OperationCreateStream:
			return committedReply(read, 0)
		default:
			return singleNodeHandler(t, func() string { return server.address() })(connection, index, read)
		}
	})
	client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	require.NoError(t, client.Connect(context.Background()))
	create := func(name string, result chan<- error) {
		_, err := client.do(context.Background(), &command.CreateStream{Name: name})
		result <- err
	}
	sent := make(chan error, 1)
	go create("sent", sent)
	<-received
	waiting := []string{"first", "second"}
	results := make([]chan error, len(waiting))
	for index, name := range waiting {
		results[index] = make(chan error, 1)
		go create(name, results[index])
		require.Eventually(t, func() bool {
			client.operations.mu.Lock()
			defer client.operations.mu.Unlock()
			return len(client.operations.lanes[laneKey{}].waiters) == index+1
		}, time.Second, time.Millisecond)
	}

	close(release)

	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, <-sent, &uncertain)
	for _, result := range results {
		require.NoError(t, <-result)
	}
	creates := requestsFor(server.recorded(), vsr.OperationCreateStream)
	require.Len(t, creates, 1+len(waiting), "each create went out once")
	require.Equal(t, uncertain.OperationID, creates[0].requestID())
	require.ErrorIs(t, client.ResolveOperation(context.Background(), uncertain.OperationID), ierror.ErrOperationNotRetained,
		"the new session cannot replay an operation of the lost one")
	require.Len(t, registerRequests(server), 2)
	for index, name := range waiting {
		waited := creates[index+1]
		require.True(t, bytes.Contains(waited.payload, []byte(name)), "the waiting creates keep their order")
		require.Equal(t, managedLinkSession+2, waited.sessionID(), "under the session of the recovery")
	}
}

func TestDriverProgressUncertaintyEndsCallAndReleasesLane(t *testing.T) {
	for _, autoCommit := range []bool{false, true} {
		for _, lostReply := range []bool{false, true} {
			name := fmt.Sprintf("auto_commit_%t/lost_reply_%t", autoCommit, lostReply)
			t.Run(name, func(t *testing.T) {
				client, peer := newPipeClient(t)
				received := make(chan struct{})
				var polls atomic.Uint32
				server := servePartitionOperations(t, peer, func(_ int, read request) []byte {
					if read.code() == uint32(command.PollMessagesCode) {
						polls.Add(1)
						close(received)
						if lostReply {
							return nil
						}
						return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
					}
					return replyFrame(read.operation(), nil)
				})
				stream, _ := iggcon.NewIdentifier(uint32(1))
				topic, _ := iggcon.NewIdentifier(uint32(2))
				consumer, _ := iggcon.NewIdentifier(uint32(3))
				partition := uint32(0)
				strategy := iggcon.NextPollingStrategy()
				if autoCommit {
					strategy = iggcon.OffsetPollingStrategy(0)
				}
				ctx, cancel := context.WithCancel(context.Background())
				if lostReply && autoCommit {
					// A poll that stores its offset waits for its reply after a cancel, so its reply is lost at the deadline.
					ctx, cancel = context.WithTimeout(context.Background(), 200*time.Millisecond)
				}
				defer cancel()
				done := make(chan error, 1)
				go func() {
					_, err := client.pollMessages(ctx, stream, topic, iggcon.NewSingleConsumer(consumer), strategy, 1, autoCommit, &partition)
					done <- err
				}()
				<-received
				if lostReply && !autoCommit {
					cancel()
				}
				var want error = ierror.ErrTransientNotCommitted
				if autoCommit {
					// The server can have stored the offset, which only a read shows.
					want = ierror.FetchProgressUncertain{}
				}
				require.ErrorIs(t, <-done, want)
				require.Equal(t, uint32(1), polls.Load())
				require.Equal(t, 1, requestCount(server.recorded(), command.PollMessagesCode))
				client.operations.mu.Lock()
				require.Empty(t, client.operations.retained)
				require.Empty(t, client.operations.lanes)
				require.Zero(t, client.operations.bytes)
				client.operations.mu.Unlock()
				require.NoError(t, client.Ping(context.Background()))
			})
		}
	}
}

// laneCalls makes the calls of the lane tests, all on one partition.
type laneCalls struct {
	stream, topic iggcon.Identifier
	consumer      iggcon.Consumer
	partition     uint32
	message       iggcon.IggyMessage
}

func newLaneCalls(t *testing.T) laneCalls {
	t.Helper()
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	return laneCalls{
		stream:    numericIdentifier(t, 1),
		topic:     numericIdentifier(t, 2),
		consumer:  iggcon.NewSingleConsumer(numericIdentifier(t, 3)),
		partition: 1,
		message:   message,
	}
}

func (c laneCalls) send(ctx context.Context, client *IggyTcpClient) error {
	_, err := client.SendMessages(ctx, c.stream, c.topic, iggcon.PartitionId(c.partition), []iggcon.IggyMessage{c.message})
	return err
}

func (c laneCalls) poll(ctx context.Context, client *IggyTcpClient, strategy iggcon.PollingStrategy, autoCommit bool) error {
	_, err := client.pollMessages(ctx, c.stream, c.topic, c.consumer, strategy, 1, autoCommit, &c.partition)
	return err
}

func (c laneCalls) getOffset(ctx context.Context, client *IggyTcpClient) error {
	_, err := client.GetConsumerOffset(ctx, c.consumer, c.stream, c.topic, &c.partition)
	return err
}

func (c laneCalls) storeOffset(ctx context.Context, client *IggyTcpClient) error {
	return client.StoreConsumerOffset(ctx, c.consumer, c.stream, c.topic, 7, &c.partition)
}

func (c laneCalls) deleteOffset(ctx context.Context, client *IggyTcpClient) error {
	return client.DeleteConsumerOffset(ctx, c.consumer, c.stream, c.topic, &c.partition)
}

// consumerOffsetBody builds the reply of an offset read: the partition, its
// current offset and the stored offset.
func consumerOffsetBody(partition uint32) []byte {
	body := binary.LittleEndian.AppendUint32(nil, partition)
	body = binary.LittleEndian.AppendUint64(body, 0)
	return binary.LittleEndian.AppendUint64(body, 0)
}

// progressLaneWaiters counts the calls that wait for a progress lane.
func progressLaneWaiters(client *IggyTcpClient) int {
	client.operations.mu.Lock()
	defer client.operations.mu.Unlock()
	waiters := 0
	for key, lane := range client.operations.lanes {
		if key.progress {
			waiters += len(lane.waiters)
		}
	}
	return waiters
}

// An uncertain offset store or delete blocks the progress of its partition
// until it is resolved or abandoned, because a replay can still move the
// offset. An uncertain send blocks only the later writes.
func TestDriverOnlyARetainedOffsetWriteBlocksProgress(t *testing.T) {
	calls := newLaneCalls(t)
	for _, test := range []struct {
		name           string
		write          func(context.Context, *IggyTcpClient) error
		blocksProgress bool
	}{
		{"store", calls.storeOffset, true},
		{"delete", calls.deleteOffset, true},
		{"send", calls.send, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, serverConn := newPipeClient(t)
			attempts := make(map[uint64]int)
			servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
				switch {
				case read.operation() != vsr.OperationNonReplicated:
					// 57 makes the write uncertain, and the refusal of its
					// replay does not prove the outcome.
					status := ierror.UnauthorizedCode
					if attempts[read.requestID()] == 0 {
						status = ierror.TransientNotCommittedCode
					}
					attempts[read.requestID()]++
					return statusReplyFrame(read.operation(), uint32(status), nil)
				case read.code() == uint32(command.GetOffsetCode):
					return replyFrame(vsr.OperationNonReplicated, consumerOffsetBody(calls.partition))
				default:
					return replyFrame(vsr.OperationNonReplicated, emptyBatchBody(calls.partition))
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), deferredTestTimeout)
			defer cancel()
			var uncertain ierror.OperationUncertain
			require.ErrorAs(t, test.write(ctx, client), &uncertain)
			requireBlocked := func(err error, call string) {
				t.Helper()
				var blocked ierror.LaneBlocked
				require.ErrorAs(t, err, &blocked, call)
				require.Equal(t, uncertain.OperationID, blocked.OperationID, call)
			}

			requireBlocked(calls.send(ctx, client), "a send")
			requireBlocked(calls.storeOffset(ctx, client), "an offset store")
			for _, progress := range []struct {
				call string
				err  error
			}{
				{"an offset read", calls.getOffset(ctx, client)},
				{"a Next poll", calls.poll(ctx, client, iggcon.NextPollingStrategy(), false)},
				{"an auto-commit poll", calls.poll(ctx, client, iggcon.OffsetPollingStrategy(0), true)},
			} {
				if test.blocksProgress {
					requireBlocked(progress.err, progress.call)
				} else {
					require.NoError(t, progress.err, progress.call)
				}
			}
			require.NoError(t, calls.poll(ctx, client, iggcon.OffsetPollingStrategy(0), false), "a plain poll takes no lane")
			require.NoError(t, client.AbandonOperation(ctx, uncertain.OperationID))
			require.NoError(t, calls.poll(ctx, client, iggcon.NextPollingStrategy(), false))
		})
	}
}

func TestDriverPureReadRetriesUncertainReply(t *testing.T) {
	client, peer := newPipeClient(t)
	server := serve(peer, func(index int, read request) []byte {
		if index == 0 {
			return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
		}
		return replyFrame(read.operation(), nil)
	})
	require.NoError(t, client.Ping(context.Background()))
	reads := server.recorded()
	require.Len(t, reads, 2)
	require.Equal(t, reads[0].header, reads[1].header)
}

func TestDriverLifecycleRetryKeepsLaneAheadOfQueuedMutation(t *testing.T) {
	client, peer := newPipeClient(t)
	firstReceived := make(chan struct{})
	release := make(chan struct{})
	server := serve(peer, func(index int, read request) []byte {
		if index == 0 {
			close(firstReceived)
			<-release
			return committedReply(read, ierror.LifecycleBusyCode)
		}
		return committedReply(read, 0)
	})
	first := make(chan error, 1)
	go func() { _, err := client.do(context.Background(), &command.CreateStream{Name: "first"}); first <- err }()
	<-firstReceived
	second := make(chan error, 1)
	go func() {
		_, err := client.do(context.Background(), &command.CreateStream{Name: "second"})
		second <- err
	}()
	require.Eventually(t, func() bool {
		client.operations.mu.Lock()
		defer client.operations.mu.Unlock()
		return len(client.operations.lanes[laneKey{}].waiters) == 1
	}, time.Second, time.Millisecond)
	close(release)
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	reads := server.recorded()
	require.Len(t, reads, 3)
	require.Equal(t, reads[0].payload, reads[1].payload)
	require.NotEqual(t, reads[1].payload, reads[2].payload)
	require.Less(t, reads[0].requestID(), reads[1].requestID())
	require.Less(t, reads[1].requestID(), reads[2].requestID())
}

func TestDriverOffsetReadKeepsProgressLaneAcrossLostReplyAndSessionReplacement(t *testing.T) {
	var offsetReads, registrations atomic.Int32
	var sessionLost atomic.Bool
	firstReadSeen := make(chan struct{})
	registerPaused, releaseRegister := make(chan struct{}), make(chan struct{})
	var readOnce, regOnce sync.Once
	var releaseOnce sync.Once
	unblockRegister := func() { releaseOnce.Do(func() { close(releaseRegister) }) }
	defer unblockRegister()

	var server *testListener
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		switch {
		case read.operation() == vsr.OperationRegister:
			num := registrations.Add(1)
			if num == 2 {
				regOnce.Do(func() { close(registerPaused) })
				<-releaseRegister
			}
			return registerReplyFrame(7, managedLinkSession+uint64(num))
		case read.code() == uint32(command.BindSessionCode):
			if sessionLost.Load() && read.sessionID() == managedLinkSession+1 {
				return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
			}
			return bindReplyFrame(7, read.sessionID())
		case read.code() == uint32(command.GetClusterMetadataCode):
			return clusterMetadataFrame(t, 0, server.address())
		case read.code() == uint32(command.GetPartitionRouteCode):
			return partitionRouteFrame(routedIncarnation, 1)
		case read.code() == uint32(command.GetOffsetCode):
			if offsetReads.Add(1) == 1 {
				sessionLost.Store(true)
				readOnce.Do(func() { close(firstReadSeen) })
				// Drop the connection without answering so uncertain becomes true.
				return nil
			}
			// Return a valid ConsumerOffsetInfo (partition 0, current 10, stored 5).
			body := make([]byte, 20)
			return replyFrame(vsr.OperationNonReplicated, body)
		case read.operation() == vsr.OperationStoreConsumerOffset:
			return committedReply(read, 0)
		default:
			return replyFrame(read.operation(), nil)
		}
	})

	client := newDialingClient(t, server.address(),
		WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	ctx, cancel := context.WithTimeout(context.Background(), managedLinkTestBudget)
	defer cancel()
	require.NoError(t, client.Connect(ctx))

	streamID, err := iggcon.NewIdentifier(uint32(1))
	require.NoError(t, err)
	topicID, err := iggcon.NewIdentifier(uint32(1))
	require.NoError(t, err)
	partitionID := uint32(0)
	consumer := iggcon.DefaultConsumer()

	readDone := make(chan error, 1)
	go func() {
		_, err := client.GetConsumerOffset(ctx, consumer, streamID, topicID, &partitionID)
		readDone <- err
	}()
	select {
	case <-firstReadSeen:
	case <-ctx.Done():
		t.Fatal("first GetConsumerOffset did not arrive")
	}
	select {
	case <-registerPaused:
	case <-ctx.Done():
		t.Fatal("recovery did not reach Register")
	}

	// Let GetConsumerOffset loop out of driveOperation after session replacement,
	// then verify it still holds the progress lane so a later offset store cannot
	// overtake it.
	progressKey := (laneKey{incarnation: routedIncarnation, partition: 0}).progressLane()
	require.Never(t, func() bool {
		client.operations.mu.Lock()
		defer client.operations.mu.Unlock()
		l := client.operations.lanes[progressKey]
		return l == nil || !l.active
	}, 100*time.Millisecond, 2*time.Millisecond, "GetConsumerOffset must not release its progress lane across a lost reply and session replacement")

	unblockRegister()
	require.NoError(t, <-readDone)
}

func TestPendingConfigurationRejectsInvalidLimitsBeforeDial(t *testing.T) {
	for _, limits := range [][2]int{{0, DefaultMaxPendingOperationBytes}, {1, 0}, {-1, DefaultMaxPendingOperationBytes}, {1, -1}} {
		client := NewIggyTcpClient(nil, WithServerAddress("invalid"), WithPendingOperations(limits[0], limits[1]))
		require.ErrorIs(t, client.Connect(context.Background()), ierror.ErrInvalidConfiguration)
		require.NoError(t, client.Close())
	}
}

func TestDriverOversizedMutationFailsBeforeRequestIdentityOrWrite(t *testing.T) {
	client, peer := newPipeClient(t)
	client.operations = newOperationRegistry(1, vsr.HeaderSize)
	server := serve(peer, func(_ int, read request) []byte {
		t.Error("oversized mutation reached the link")
		return committedReply(read, 0)
	})
	before := client.session.CurrentRequestID()
	_, err := client.do(context.Background(), &command.CreateStream{Name: "oversized"})
	require.ErrorIs(t, err, ierror.ErrInvalidSizeBytes)
	require.Equal(t, before, client.session.CurrentRequestID())
	require.Empty(t, server.recorded())
	require.Empty(t, client.operations.lanes)
}

func TestDriverPureReadDeadlineReportsUnknownWithoutRetainingAnOperation(t *testing.T) {
	client, peer := newPipeClient(t)
	serve(peer, func(_ int, read request) []byte {
		return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, client.Ping(ctx), ierror.ErrTransientNotCommitted)
	require.Empty(t, client.operations.retained)
	require.Empty(t, client.operations.lanes)
}

func TestSnapshotDeadlineEndsTheCallWithoutReplay(t *testing.T) {
	for _, timeout := range []time.Duration{time.Second, time.Minute} {
		t.Run(timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, peer := newPipeClient(t)
				server := serve(peer, func(int, request) []byte { return nil })
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()

				start := time.Now()
				_, err := client.Snapshot(ctx, iggcon.SnapshotCompressionStored,
					[]iggcon.SystemSnapshotType{iggcon.SystemSnapshotTypeTest})

				require.ErrorIs(t, err, ierror.ErrTransientNotCommitted)
				require.Equal(t, min(timeout, responseReadTimeout), time.Since(start))
				require.Equal(t, 1, requestCount(server.recorded(), command.GetSnapshotFileCode))
			})
		})
	}
}

func TestDriverAfterSilentMetadataReplicaDiscoversThroughAnotherLink(t *testing.T) {
	const oldAddress = "127.0.0.1:19001"
	const newAddress = "127.0.0.1:19002"
	client, oldPeer := newPipeClient(t)
	oldLink := client.links.metadata()
	oldLink.endpoint = oldAddress
	client.links.slots[0].endpoint = oldAddress
	client.links.bootstrap = nil
	newPeer, connection := net.Pipe()
	defer func() { _ = newPeer.Close() }()
	newLink := newTCPLink(connection, newAddress)
	newLink.bindProtocol(client.sessionFence, vsr.ProtocolVersionMin)
	client.links.slots[1] = &replicaSlot{endpoint: newAddress, link: newLink, cancel: func() {}}
	client.links.rosterOrder = []uint8{0, 1}
	oldServer := serve(oldPeer, func(_ int, _ request) []byte { return nil })
	newServer := serve(newPeer, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 1, oldAddress, newAddress)
		}
		return replyFrame(vsr.OperationNonReplicated, nil)
	})
	ctx, cancel := context.WithTimeout(context.Background(), managedLinkPoll)
	defer cancel()
	require.ErrorIs(t, client.Ping(ctx), ierror.ErrTransientNotCommitted)
	require.True(t, linkReady(oldLink), "one expired call must not close other in-flight work")
	ctx, nextCancel := context.WithTimeout(context.Background(), managedLinkHeartbeat)
	defer nextCancel()
	require.NoError(t, client.Ping(ctx))
	require.Equal(t, 1, requestCount(oldServer.recorded(), command.PingCode))
	require.Equal(t, 1, requestCount(newServer.recorded(), command.GetClusterMetadataCode))
	require.Equal(t, 1, requestCount(newServer.recorded(), command.PingCode))
	require.True(t, linkReady(oldLink))
	require.Equal(t, uint64(100), client.session.SessionID())
}

func TestDetachedLinkPreservesRetainedMutation(t *testing.T) {
	for _, evicted := range []bool{false, true} {
		t.Run(fmt.Sprintf("evicted_%t", evicted), func(t *testing.T) {
			var attempts atomic.Int32
			var detach atomic.Bool
			var server *testListener
			server = listenVSR(t, nil, func(connection, index int, read request) []byte {
				if read.operation() == vsr.OperationCreateStream {
					if attempt := int(attempts.Add(1)) - 1; attempt < 2 {
						return uncertainAnswer(attempt, read)
					}
					return committedReply(read, 0)
				}
				if read.code() == uint32(command.PingCode) && detach.CompareAndSwap(true, false) {
					if evicted {
						return evictionFrame(vsr.EvictionNoSession, 0, 0)
					}
					return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
				}
				return singleNodeHandler(t, func() string { return server.address() })(connection, index, read)
			})
			client := newDialingClient(t, server.address(),
				WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")), WithHeartbeatInterval(time.Hour))
			ctx, cancel := context.WithTimeout(context.Background(), managedLinkTestBudget)
			defer cancel()
			require.NoError(t, client.Connect(ctx))
			operationID := uncertainWrite(t, client)
			detach.Store(true)
			require.NoError(t, client.Ping(ctx))
			require.NoError(t, client.ResolveOperation(ctx, operationID))
			writes := createStreams(server.recorded())
			require.Len(t, writes, 3)
			require.Equal(t, writes[0].header, writes[2].header)
			require.Equal(t, writes[0].payload, writes[2].payload)
			require.Len(t, registerRequests(server), 1)
		})
	}
}

// A caller sign-in replaces the session while a read waits to retry the bind
// of its link. The read ends with 40, as after a session change during any
// other exchange, so a running recovery could restart it, and its bind does
// not go out again under the session that replaced its own.
func TestDriverEndsACallWith40WhenItsSessionChangesDuringABind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := newPipeClient(t)
		client.links.bootstrap.bindProtocol(0, vsr.ProtocolVersionMin)
		var binds atomic.Uint32
		serve(peer, func(_ int, read request) []byte {
			if read.code() != uint32(command.BindSessionCode) {
				return replyFrame(vsr.OperationNonReplicated, nil)
			}
			if binds.Add(1) == 1 {
				return statusReplyFrame(read.operation(), uint32(ierror.TransientNotAcceptedCode), nil)
			}
			return bindReplyFrame(7, read.sessionID())
		})
		pinged := make(chan error, 1)
		go func() { pinged <- client.Ping(context.Background()) }()
		synctest.Wait()

		client.mtx.Lock()
		client.endSignInEpochLocked(nil)
		client.invalidateSessionLocked()
		client.mtx.Unlock()

		require.ErrorIs(t, <-pinged, ierror.ErrUnauthenticated)
		require.Equal(t, uint32(1), binds.Load(), "the bind went again under the replacing session")
	})
}

// A session loss restarts a read whose context ended during its exchange. The
// read then fails with 58, as a call that waits for the recovery does, and
// not with the error of its context.
func TestDriverEndsARestartedReadWith58AfterItsContextEnds(t *testing.T) {
	client, peer := newPipeClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serve(peer, func(_ int, _ request) []byte {
		// The driver reads the fence without this lock once the exchange
		// wakes, so the session changes before the context ends.
		client.mtx.Lock()
		defer client.mtx.Unlock()
		client.recovery, client.recoveryCancel = context.WithCancel(context.Background())
		client.session.Reset()
		client.invalidateSessionLocked()
		cancel()
		return nil
	})

	require.ErrorIs(t, client.Ping(ctx), ierror.ErrTransientNotAccepted)
}

// A session loss resets the session before it closes the links. A read that
// goes out in between fails with a transient error, so its caller waits for
// the recovery, and not with the error of a closed client.
func TestDriverAReadOnALinkThatASessionLossClosesIsTransient(t *testing.T) {
	client, peer := newPipeClient(t)
	link := client.links.metadata()
	client.mtx.Lock()
	client.session.Reset()
	client.invalidateSessionLocked()
	closeLinks := client.links.detach()
	client.mtx.Unlock()
	serve(peer, func(_ int, _ request) []byte {
		closeLinks(false)
		return nil
	})

	_, err := client.readOnLink(t.Context(), link, command.GetPartitionRouteCode, nil, nil)

	require.ErrorIs(t, err, ierror.ErrTransientNotCommitted)
}

// endingContext runs end each time its error is read.
type endingContext struct {
	context.Context
	end func()
}

func (c endingContext) Err() error {
	c.end()
	return c.Context.Err()
}

// context.Cause reads the cause before the error. An epoch that ends between
// the two reads still ends its calls with 40 and not with context.Canceled.
func TestSignInEpochThatEndsDuringTheReadOfItsErrorReports40(t *testing.T) {
	epoch := newSignInEpoch()
	epoch.ctx = endingContext{epoch.ctx, func() { epoch.cancel(ierror.ErrUnauthenticated) }}

	require.ErrorIs(t, epoch.err(), ierror.ErrUnauthenticated)
}

// readWhileASignInBinds sends a read after a sign-in raised the fence and
// before it binds its session. The server binds the session at that fence and
// then sends answer. The new session outlives the read, whose error is returned.
func readWhileASignInBinds(t *testing.T, answer func(read request) []byte) error {
	t.Helper()
	peer, connection := net.Pipe()
	defer func() { _ = peer.Close() }()
	client := newTestClient(t, connection)
	// A recovery that starts by mistake ends at once and dials nothing.
	client.config.reconnection.enabled = false
	client.config.serverAddress = "invalid-address"
	client.mtx.Lock()
	client.loggedOut = true
	client.invalidateSessionLocked()
	client.session.BeginRegister()
	fence, identity := client.sessionFence, client.session.ClientID()
	client.mtx.Unlock()
	server := serve(peer, func(_ int, read request) []byte {
		client.mtx.Lock()
		defer client.mtx.Unlock()
		_ = client.session.Bind(managedLinkSession)
		client.loggedOut = false
		return answer(read)
	})
	ctx, cancel := context.WithTimeout(t.Context(), managedLinkTestBudget)
	defer cancel()

	_, err := client.GetStreams(ctx)

	client.mtx.Lock()
	defer client.mtx.Unlock()
	require.True(t, client.session.Bound(), "the read ended the session of the sign-in")
	require.Equal(t, managedLinkSession, client.session.SessionID())
	require.Equal(t, identity, client.session.ClientID())
	require.Equal(t, fence, client.sessionFence)
	reads := server.recorded()
	require.Len(t, reads, 1, "the read went out once")
	require.Zero(t, reads[0].sessionID(), "the read carried no session")
	return err
}

func TestDriverA40ForAReadWithoutASessionKeepsTheSessionBoundMeanwhile(t *testing.T) {
	err := readWhileASignInBinds(t, func(read request) []byte {
		return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
	})

	require.ErrorIs(t, err, ierror.ErrUnauthenticated)
}

func TestDriverAnEvictionOfAReadWithoutASessionKeepsTheSessionBoundMeanwhile(t *testing.T) {
	err := readWhileASignInBinds(t, func(request) []byte {
		return evictionFrame(vsr.EvictionNoSession, 0, 0)
	})

	var eviction *vsr.EvictionError
	require.ErrorAs(t, err, &eviction)
	require.ErrorIs(t, err, ierror.ErrUnauthenticated)
}

// A send to replica 2 waits for its link. The test brings up the link to
// replica 1 first, which wakes the send only to pause again, and then the
// link to replica 2. Every pause is held, so only a link that comes up can
// end one.
func TestDriverARequestWaitingForItsReplicaGoesOutOnceItsLinkIsReady(t *testing.T) {
	binds := make([]chan struct{}, 3)
	release := make([]func(), len(binds))
	for replica := 1; replica < len(binds); replica++ {
		gate := make(chan struct{})
		binds[replica], release[replica] = gate, sync.OnceFunc(func() { close(gate) })
		t.Cleanup(release[replica])
	}
	servers := listenReplicas(t, len(binds), func(replica int, read request) []byte {
		switch {
		case read.code() == uint32(command.BindSessionCode) && binds[replica] != nil:
			<-binds[replica]
		case read.code() == uint32(command.GetPartitionRouteCode):
			return routeReply(t, read, 2)
		case read.operation() == vsr.OperationSendMessages:
			return replyFrame(read.operation(), zeroConfirmations())
		}
		return nil
	})
	client, pauses := connectReplicas(t, servers)
	ctx, cancel := context.WithTimeout(context.Background(), managedLinkTestBudget)
	defer cancel()
	stream, topic, _ := groupConsumer(t)
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	sent := make(chan error, 1)
	go func() {
		_, err := client.SendMessages(ctx, stream, topic, iggcon.PartitionId(0), []iggcon.IggyMessage{message})
		sent <- err
	}()

	for replica := 1; replica < len(binds); replica++ {
		select {
		case <-pauses:
		case <-ctx.Done():
			t.Fatalf("the send did not wait for its link before replica %d came up", replica)
		}
		release[replica]()
	}

	require.NoError(t, <-sent, "the send goes out once its link is ready, not when its backoff ends")
	require.Len(t, requestsFor(servers[2].recorded(), vsr.OperationSendMessages), 1)
	require.Empty(t, requestsFor(servers[1].recorded(), vsr.OperationSendMessages),
		"a link to another replica only wakes the send")
	require.Empty(t, pauses, "the send pauses once for each look that finds no link")
}
