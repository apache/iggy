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
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newUnboundPipeClient is newPipeClient without the session bind, for tests
// that need the unauthenticated state.
func newUnboundPipeClient(t *testing.T) (*IggyTcpClient, net.Conn) {
	t.Helper()

	serverConn, clientConn := net.Pipe()
	client := newTestClient(t, clientConn)
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	return client, serverConn
}

func TestExchange_DoesNotReconnectOnALocalStampFailure(t *testing.T) {
	client, serverConn := newUnboundPipeClient(t)
	client.config.autoLogin = NewAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy"))
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateStream, resultSection())
	})

	// The session is unbound, so stamping a replicated request fails locally
	// before any byte reaches the wire.
	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})

	assert.ErrorIs(t, err, ierror.ErrUnauthenticated)
	assert.True(t, linkReady(client.links.any()),
		"a healthy connection survives a purely local failure")
	assert.Empty(t, server.recorded(), "nothing reached the wire")
}

func TestLogoutUser_StaysSignedOutThroughTheReconnectPath(t *testing.T) {
	var server *testListener
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		switch {
		case read.code() == uint32(command.GetClusterMetadataCode):
			return clusterMetadataFrame(t, 0, server.address())
		case read.operation() == vsr.OperationRegister:
			return registerReplyFrame(7, 128)
		case read.operation() == vsr.OperationLogout:
			return replyFrame(vsr.OperationLogout, nil)
		default:
			// The server refuses the signed-out session, which is the shape
			// that previously drove reconnect plus automatic re-login.
			return evictionFrame(vsr.EvictionNoSession, 0, 0)
		}
	})

	client := newDialingClient(t, server.address(),
		WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	require.NoError(t, client.Connect(context.Background()))
	require.NoError(t, client.LogoutUser(context.Background()))

	err := client.Ping(context.Background())
	assert.ErrorIs(t, err, ierror.ErrUnauthenticated,
		"the caller hears about the missing session instead of being re-logged in")

	registers := 0
	for _, read := range server.recorded() {
		if read.operation() == vsr.OperationRegister {
			registers++
		}
	}
	assert.Equal(t, 1, registers, "an explicit sign-out is not reversed by an automatic sign-in")
	assert.Equal(t, 1, server.connections(), "no reconnect was attempted")
}

func TestLogoutUser_EndsTheSessionOnAnUnauthenticatedReply(t *testing.T) {
	client, conn := newPipeClient(t)
	serve(conn, func(_ int, read request) []byte {
		return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, client.LogoutUser(ctx))
	require.False(t, sessionBound(client))
	require.ErrorIs(t, client.Ping(ctx), ierror.ErrUnauthenticated)
}

func TestLogoutUser_UnsentLogoutLeavesRecoveryActive(t *testing.T) {
	client, _ := newPipeClient(t)
	release := holdRecovery(t, client)
	defer release()
	recoverNow(client)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, client.LogoutUser(ctx), context.Canceled)
	client.mtx.Lock()
	recovery := client.recovery
	client.mtx.Unlock()
	require.NotNil(t, recovery)
	require.NoError(t, recovery.Err())
}

func TestLogoutUser_CancellationBeforeSendKeepsOrRecoversTheSession(t *testing.T) {
	for _, test := range []struct {
		name          string
		loseSession   bool
		registrations int
	}{
		{"keep the session", false, 1},
		{"resume interrupted recovery", true, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			var server *testListener
			var refuseRoster atomic.Bool
			answer := singleNodeHandler(t, func() string { return server.address() })
			server = listenVSR(t, nil, func(conn, index int, read request) []byte {
				if read.code() == uint32(command.GetClusterMetadataCode) && refuseRoster.Swap(false) {
					return statusReplyFrame(read.operation(), uint32(ierror.TransientNotAcceptedCode), nil)
				}
				return answer(conn, index, read)
			})
			client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "secret")))
			ctx, cancel := context.WithTimeout(t.Context(), managedLinkTestBudget)
			defer cancel()
			logout, stop := context.WithCancel(ctx)
			defer stop()
			var once sync.Once
			client.testHookPause = func(delay time.Duration) time.Duration {
				once.Do(func() {
					if test.loseSession {
						recoverNow(client)
					}
					stop()
				})
				return delay
			}

			require.NoError(t, client.Connect(ctx))
			client.links.invalidateMetadataPrimary(client.links.metadata())
			refuseRoster.Store(true)
			require.ErrorIs(t, client.LogoutUser(logout), ierror.ErrTransientNotAccepted)
			require.NoError(t, client.Ping(ctx))
			require.True(t, sessionBound(client))
			require.Empty(t, requestsFor(server.recorded(), vsr.OperationLogout))
			require.Len(t, registerRequests(server), test.registrations)
		})
	}
}

func TestLogoutUser_AnEarlierCallCannotSignOutANewUser(t *testing.T) {
	var server *testListener
	server = listenVSR(t, nil, singleNodeHandler(t, func() string { return server.address() }))
	client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "secret")))
	require.NoError(t, client.Connect(t.Context()))
	previous, cancel := client.OperationContext(t.Context())
	defer cancel()
	_, err := client.LoginUser(t.Context(), "other", "secret")
	require.NoError(t, err)
	before := len(server.recorded())
	require.ErrorIs(t, client.LogoutUser(previous), ierror.ErrUnauthenticated)
	require.Len(t, server.recorded(), before)
	require.NoError(t, client.Ping(t.Context()))
}

func TestLogoutUser_LostReplyDoesNotResurrectSession(t *testing.T) {
	t.Run("unknown_outcome_stays_signed_out", func(t *testing.T) {
		var loggedOut atomic.Bool
		var server *testListener
		server = listenVSR(t, nil, func(_, _ int, read request) []byte {
			switch {
			case read.code() == uint32(command.GetClusterMetadataCode):
				return clusterMetadataFrame(t, 0, server.address())
			case read.operation() == vsr.OperationRegister:
				return registerReplyFrame(7, 128)
			case read.code() == uint32(command.BindSessionCode):
				if loggedOut.Load() {
					return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
				}
				return bindReplyFrame(7, read.sessionID())
			case read.operation() == vsr.OperationLogout:
				loggedOut.Store(true)
				// Commit the logout on the server and drop the connection before replying.
				return nil
			default:
				return replyFrame(read.operation(), nil)
			}
		})

		client := newDialingClient(t, server.address(),
			WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
		require.NoError(t, client.Connect(context.Background()))

		logoutCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		err := client.LogoutUser(logoutCtx)
		if err != nil {
			require.ErrorIs(t, err, ierror.ErrTransientNotCommitted)
		}

		client.mtx.Lock()
		signedOut := client.loggedOut && client.recovery == nil && !client.rememberedLogin.enabled
		client.mtx.Unlock()
		require.True(t, signedOut)
		assert.Len(t, registerRequests(server), 1, "lost logout reply must not trigger automatic sign-in")
		assert.ErrorIs(t, client.Ping(context.Background()), ierror.ErrUnauthenticated)
	})

	t.Run("deadline_before_rebind_finishes_logout_locally", func(t *testing.T) {
		logoutSeen := make(chan struct{})
		releaseHandler := make(chan struct{})
		defer close(releaseHandler)
		var once sync.Once
		var server *testListener
		server = listenVSR(t, nil, func(_, _ int, read request) []byte {
			switch {
			case read.code() == uint32(command.GetClusterMetadataCode):
				return clusterMetadataFrame(t, 0, server.address())
			case read.operation() == vsr.OperationRegister:
				return registerReplyFrame(7, 128)
			case read.code() == uint32(command.BindSessionCode):
				return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
			case read.operation() == vsr.OperationLogout:
				once.Do(func() { close(logoutSeen) })
				// Swallow the reply without closing so the caller's deadline expires uncertain.
				<-releaseHandler
				return nil
			default:
				return replyFrame(read.operation(), nil)
			}
		})

		client := newDialingClient(t, server.address(),
			WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
		require.NoError(t, client.Connect(context.Background()))

		logoutCtx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- client.LogoutUser(logoutCtx) }()
		<-logoutSeen
		cancel()

		err := <-done
		require.ErrorIs(t, err, ierror.ErrTransientNotCommitted)
		assert.Len(t, registerRequests(server), 1, "cancelled logout after send must not resurrect session")
		assert.ErrorIs(t, client.Ping(context.Background()), ierror.ErrUnauthenticated)
	})

	t.Run("not_sent_keeps_session", func(t *testing.T) {
		var server *testListener
		server = listenVSR(t, nil, singleNodeHandler(t, func() string { return server.address() }))
		client := newDialingClient(t, server.address(),
			WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
		require.NoError(t, client.Connect(context.Background()))

		expiredCtx, cancel := context.WithCancel(context.Background())
		cancel()
		err := client.LogoutUser(expiredCtx)
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, client.Ping(context.Background()), "unsent logout must keep the active session")
	})
}

func TestLoginUser_ClearsTheExplicitLogoutSuppression(t *testing.T) {
	var server *testListener
	server = listenVSR(t, nil, func(connection, _ int, read request) []byte {
		switch {
		case read.code() == uint32(command.GetClusterMetadataCode):
			return clusterMetadataFrame(t, 0, server.address())
		case read.operation() == vsr.OperationRegister:
			return registerReplyFrame(7, uint64(128+connection))
		case read.operation() == vsr.OperationLogout:
			return replyFrame(vsr.OperationLogout, nil)
		default:
			return replyFrame(vsr.OperationNonReplicated, nil)
		}
	})

	client := newDialingClient(t, server.address(),
		WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	require.NoError(t, client.Connect(context.Background()))
	require.NoError(t, client.LogoutUser(context.Background()))

	_, err := client.LoginUser(context.Background(), "iggy", "iggy")
	require.NoError(t, err)

	client.mtx.Lock()
	loggedOut := client.loggedOut
	client.mtx.Unlock()
	assert.False(t, loggedOut, "an explicit sign-in lifts the suppression")
	require.NoError(t, client.Ping(context.Background()))
}

func TestClose_InterruptsAnInFlightReplayWait(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return statusReplyFrame(vsr.OperationCreateStream,
			uint32(ierror.TransientNotCommittedCode), nil)
	})

	done := make(chan error, 1)
	go func() {
		_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)

	closed := time.Now()
	require.NoError(t, client.Close())
	assert.Less(t, time.Since(closed), 5*time.Second,
		"Close must not wait out the request budget")

	select {
	case err := <-done:
		assert.ErrorIs(t, err, ierror.ErrOperationUncertain)
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight request never returned after Close")
	}
}

func TestExchange_IgnoresAnUnmatchedReplyAndKeepsThePendingRequest(t *testing.T) {
	client, serverConn := newPipeClient(t)
	go func() {
		read, err := readRequest(serverConn)
		if err != nil {
			return
		}
		answer := committedReply(read, 0)
		echoReplyRequest(answer, read)
		binary.LittleEndian.PutUint64(answer[replyFrameOffsetRequest:], read.requestID()+7)
		if _, err = serverConn.Write(answer); err != nil {
			return
		}
		binary.LittleEndian.PutUint64(answer[replyFrameOffsetRequest:], read.requestID())
		_, _ = serverConn.Write(answer)
	}()
	_, err := client.do(context.Background(), &command.CreateStream{Name: "orders"})
	require.NoError(t, err)
	require.True(t, linkReady(client.links.any()))
}

func TestExchange_NormalizesAWriteFailure(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.config.reconnection.enabled = false
	_ = serverConn.Close()

	_, err := client.SendBinaryRequest(context.Background(), uint32(command.PingCode), nil)
	assert.True(t, errors.Is(err, ierror.ErrNotConnected) || errors.Is(err, ierror.ErrTransientNotCommitted), "a failure is classified by whether writer admission occurred: %v", err)
	assert.False(t, linkReady(client.links.any()))
}

func TestLoginUser_ConcurrentSignInsAreSingleFlight(t *testing.T) {
	var server *testListener
	sessions := uint64(128)
	var sessionMtx sync.Mutex
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		switch {
		case read.code() == uint32(command.GetClusterMetadataCode):
			return clusterMetadataFrame(t, 0, server.address())
		case read.operation() == vsr.OperationRegister:
			sessionMtx.Lock()
			sessions++
			session := sessions
			sessionMtx.Unlock()
			return registerReplyFrame(7, session)
		case read.operation() == vsr.OperationLogout:
			return replyFrame(vsr.OperationLogout, nil)
		default:
			return replyFrame(vsr.OperationNonReplicated, nil)
		}
	})

	client := newDialingClient(t, server.address())
	require.NoError(t, client.Connect(context.Background()))

	var group sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			_, errs[index] = client.LoginUser(context.Background(), "iggy", "iggy")
		}(i)
	}
	group.Wait()

	assert.True(t, errs[0] == nil || errs[1] == nil, "the newest sign-in must succeed: %v", errs)
	for _, err := range errs {
		if err != nil {
			assert.ErrorIs(t, err, ierror.ErrUnauthenticated)
		}
	}
	assert.True(t, client.session.Bound(),
		"the surviving sign-in leaves one bound session, not an orphaned register")
}

func TestLoginUser_DropsTheConnectionWhenTheBindFails(t *testing.T) {
	var server *testListener
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 0, server.address())
		}
		// A zero session fence is not bindable.
		return registerReplyFrame(7, 0)
	})

	client := newDialingClient(t, server.address())
	require.NoError(t, client.Connect(context.Background()))

	_, err := client.LoginUser(context.Background(), "iggy", "iggy")
	require.Error(t, err)
	assert.False(t, linkReady(client.links.any()),
		"the server committed a Register this client cannot adopt; the connection is unusable")
}

func TestTopicCache_ClearCountsKeepsTheBalancedCursors(t *testing.T) {
	cache := topicCache{}
	key := topicKey{stream: "s", topic: "t"}
	cache.setPartitionsCount(key, 4, 0)
	require.Equal(t, uint32(0), cache.nextBalanced(key, 4))
	require.Equal(t, uint32(1), cache.nextBalanced(key, 4))

	cache.clearCounts()

	_, cached := cache.partitionsCount(key)
	assert.False(t, cached, "the count must be reread after a reconnect")
	assert.Equal(t, uint32(2), cache.nextBalanced(key, 4),
		"the fairness cursor survives, so a fleet-wide reconnect does not stampede partition 0")
}

func TestSendMessages_InvalidatesTheCountWhenThePartitionVanished(t *testing.T) {
	client, serverConn := newRosterPipeClient(t)
	servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 0, "127.0.0.1:8090")
		}
		if read.operation() == vsr.OperationSendMessages {
			return statusReplyFrame(vsr.OperationSendMessages,
				uint32(ierror.PartitionNotFoundCode), nil)
		}
		return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 4))
	})

	streamId := numericIdentifier(t, 1)
	topicId := numericIdentifier(t, 1)
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(),
		streamId, topicId, iggcon.None(), []iggcon.IggyMessage{message})
	require.ErrorIs(t, err, ierror.ErrPartitionNotFound)

	_, cached := client.topics.partitionsCount(newTopicKey(streamId, topicId))
	assert.False(t, cached,
		"the topic was likely recreated smaller; the count must be reread")
}

// A namespace miss marks the route stale, so the first send fails with 41,
// which leaves the route and its context.
func TestSendMessages_KeepsTheContextAfterAFailureThatIsNotARefusal(t *testing.T) {
	client, serverConn := newPipeClient(t)
	sends := 0
	server := servePartitionOperations(t, serverConn, func(_ int, _ request) []byte {
		sends++
		if sends == 1 {
			return statusReplyFrame(vsr.OperationSendMessages, uint32(ierror.UnauthorizedCode), nil)
		}
		return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
	})
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	send := func() error {
		_, err := client.SendMessages(context.Background(),
			numericIdentifier(t, 1), numericIdentifier(t, 1),
			iggcon.PartitionId(1), []iggcon.IggyMessage{message})
		return err
	}

	require.ErrorIs(t, send(), ierror.ErrUnauthorized)
	require.NoError(t, send())

	assert.Equal(t, 1, requestCount(server.recorded(), command.GetPartitionRouteCode),
		"only a refusal of the context itself drops it")
}

func TestGetDefaultOptions_DisablesNagle(t *testing.T) {
	assert.True(t, GetDefaultOptions().config.noDelay,
		"a lockstep client must not stall frames behind Nagle's algorithm")
}
