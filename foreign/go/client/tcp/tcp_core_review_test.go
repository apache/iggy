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
	"errors"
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
		return replyFrame(read.operation(), resultSection(uint32(ierror.UnauthenticatedCode)))
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, client.LogoutUser(ctx))
	require.False(t, sessionBound(client))
	require.ErrorIs(t, client.Ping(ctx), ierror.ErrUnauthenticated)
}

func TestLogoutUser_DetachedUncommitted40RebindsAndResendsLogout(t *testing.T) {
	var logouts atomic.Int32
	var binds atomic.Int32
	var server *testListener
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		switch {
		case read.operation() == vsr.OperationRegister:
			return registerReplyFrame(7, managedLinkSession)
		case read.code() == uint32(command.BindSessionCode):
			binds.Add(1)
			return bindReplyFrame(7, read.sessionID())
		case read.code() == uint32(command.GetClusterMetadataCode):
			return clusterMetadataFrame(t, 0, server.address())
		case read.operation() == vsr.OperationLogout:
			if logouts.Add(1) == 1 {
				return statusReplyFrame(read.operation(), uint32(ierror.UnauthenticatedCode), nil)
			}
			return replyFrame(vsr.OperationLogout, resultSection())
		default:
			return replyFrame(read.operation(), nil)
		}
	})
	client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	ctx, cancel := context.WithTimeout(t.Context(), managedLinkTestBudget)
	defer cancel()
	require.NoError(t, client.Connect(ctx))
	require.NoError(t, client.LogoutUser(ctx))
	assert.Equal(t, int32(2), logouts.Load(), "uncommitted 40 on bound link must rebind and resend logout")
	assert.GreaterOrEqual(t, binds.Load(), int32(1))
	assert.False(t, sessionBound(client))
}

// The clock of the bubble moves only while every goroutine waits, so the
// deadline passes in a pause. A deadline that passes while a retry waits for
// its answer leaves the outcome of the logout unknown.
func TestLogoutUser_RefusalBeforeCommitKeepsSignIn(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status uint32
		want   error
	}{
		{name: "lifecycle_busy", status: uint32(ierror.LifecycleBusyCode), want: ierror.ErrLifecycleBusy},
		{name: "free_space_reserve_reached", status: uint32(ierror.FreeSpaceReserveReachedCode), want: ierror.ErrFreeSpaceReserveReached},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, peer := newPipeClient(t)
				server := serve(peer, func(_ int, read request) []byte {
					if read.operation() == vsr.OperationLogout {
						return statusReplyFrame(read.operation(), tc.status, nil)
					}
					return replyFrame(read.operation(), nil)
				})
				ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
				defer cancel()
				require.ErrorIs(t, client.LogoutUser(ctx), tc.want)
				require.Greater(t, len(requestsFor(server.recorded(), vsr.OperationLogout)), 1, "the logout is retried before its deadline")
				require.True(t, sessionBound(client), "uncommitted refusal must keep the sign-in")
				require.NoError(t, client.Ping(t.Context()))
			})
		})
	}
}

func TestLogoutUser_UnsentLogoutLeavesRecoveryActive(t *testing.T) {
	var server *testListener
	var refuseRoster atomic.Bool
	answer := singleNodeHandler(t, func() string { return server.address() })
	server = listenVSR(t, nil, func(conn, index int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) && refuseRoster.Swap(false) {
			return statusReplyFrame(read.operation(), uint32(ierror.TransientNotAcceptedCode), nil)
		}
		return answer(conn, index, read)
	})
	client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	ctx, cancel := context.WithTimeout(t.Context(), managedLinkTestBudget)
	defer cancel()
	require.NoError(t, client.Connect(ctx))
	release := holdRecovery(t, client)
	defer release()
	logoutCtx, stopLogout := context.WithCancel(ctx)
	defer stopLogout()
	var once sync.Once
	client.testHookPause = func(delay time.Duration) time.Duration {
		once.Do(func() {
			recoverNow(client)
			stopLogout()
		})
		return delay
	}
	client.links.invalidateMetadataPrimary(client.links.metadata())
	refuseRoster.Store(true)
	require.ErrorIs(t, client.LogoutUser(logoutCtx), ierror.ErrTransientNotAccepted)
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
		var refuseRoster atomic.Bool
		answer := singleNodeHandler(t, func() string { return server.address() })
		server = listenVSR(t, nil, func(conn, index int, read request) []byte {
			if read.code() == uint32(command.GetClusterMetadataCode) && refuseRoster.Swap(false) {
				return statusReplyFrame(read.operation(), uint32(ierror.TransientNotAcceptedCode), nil)
			}
			return answer(conn, index, read)
		})
		client := newDialingClient(t, server.address(),
			WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
		require.NoError(t, client.Connect(context.Background()))

		logoutCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var once sync.Once
		client.testHookPause = func(delay time.Duration) time.Duration {
			once.Do(cancel)
			return delay
		}
		client.links.invalidateMetadataPrimary(client.links.metadata())
		refuseRoster.Store(true)
		err := client.LogoutUser(logoutCtx)
		require.ErrorIs(t, err, ierror.ErrTransientNotAccepted)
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

// A pooled zero-copy frame owned by SendMessages must preserve the original
// encoded bytes across retries even if the caller mutates input slices after
// the first attempt starts.
func TestSendMessages_OwnedFrameRetrySurvivesCallerMutation(t *testing.T) {
	client, serverConn := newPipeClient(t)
	var mu sync.Mutex
	var bodies [][]byte
	var attempts atomic.Int32
	servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationSendMessages {
			mu.Lock()
			bodies = append(bodies, bytes.Clone(read.payload))
			mu.Unlock()
			if attempts.Add(1) == 1 {
				return statusReplyFrame(vsr.OperationSendMessages, uint32(ierror.LifecycleBusyCode), nil)
			}
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
		return replyFrame(read.operation(), nil)
	})

	payload := []byte("original-payload-bytes")
	headers := []byte{1, 2, 3, 4, 5, 6}
	msg := iggcon.IggyMessage{
		Payload:     payload,
		UserHeaders: headers,
	}
	client.testHookPause = func(time.Duration) time.Duration {
		// Mutate caller-owned slices before the retry writes the owned frame again.
		copy(payload, "MUTATED!-payload-bytes")
		copy(headers, []byte{9, 9, 9, 9, 9, 9})
		return time.Millisecond
	}

	_, err := client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1),
		iggcon.PartitionId(0), []iggcon.IggyMessage{msg})
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, bodies, 2)
	assert.Equal(t, bodies[0], bodies[1], "retry must resend the exact original encoded batch")
	assert.True(t, bytes.Contains(bodies[1], []byte("original-payload-bytes")),
		"caller mutation after serialization must not corrupt the owned frame")
}

func TestWriteLoop_CoalescesQueuedFrames(t *testing.T) {
	client, serverConn := newPipeClient(t)
	const count = 8
	var seen atomic.Int32
	release := make(chan struct{})
	firstArrived := make(chan struct{})
	var firstOnce sync.Once
	serve(serverConn, func(_ int, read request) []byte {
		firstOnce.Do(func() {
			close(firstArrived)
			<-release
		})
		seen.Add(1)
		return replyFrame(read.operation(), nil)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make([]error, count)
	for i := range count {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = client.Ping(ctx)
		}(i)
	}
	<-firstArrived
	// Give remaining goroutines a brief moment to queue into l.writes before
	// releasing the blocked first request.
	time.Sleep(5 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, err := range errs {
		require.NoError(t, err, "ping %d failed", i)
	}
	assert.Equal(t, int32(count), seen.Load())
}

func TestOpContext_LazyDeadlineAndParentCancel(t *testing.T) {
	client := NewIggyTcpClient(nil)

	// Fast path: released without ever calling Done().
	ctx, op := client.beginOp(context.Background())
	require.NotNil(t, op)
	assert.NoError(t, ctx.Err())
	assert.Equal(t, client.epoch.Load(), ctx.Value(operationScope{client}))
	assert.False(t, op.materialized.Load())
	op.release()

	// Materialized fast-path opContext: release closes Done().
	ctxMat, opMat := client.beginOp(context.Background())
	require.NotNil(t, opMat)
	doneMat := ctxMat.Done()
	assert.True(t, opMat.materialized.Load())
	assert.NoError(t, ctxMat.Err())
	opMat.release()
	select {
	case <-doneMat:
	default:
		t.Fatal("opContext.Done did not close synchronously on release")
	}
	assert.ErrorIs(t, ctxMat.Err(), context.Canceled)

	// Cancellable parent without a shorter deadline: parent cancellation
	// propagates synchronously to ctx2 and any child context derived from it.
	parent, cancelParent := context.WithCancel(context.Background())
	ctx2, op2 := client.beginOp(parent)
	require.NotNil(t, op2)
	assert.Equal(t, client.epoch.Load(), ctx2.Value(operationScope{client}))
	child2, cancelChild2 := context.WithCancel(ctx2)
	defer cancelChild2()
	cancelParent()
	assert.ErrorIs(t, ctx2.Err(), context.Canceled)
	assert.ErrorIs(t, child2.Err(), context.Canceled)
	select {
	case <-child2.Done():
	default:
		t.Fatal("child context Done did not close synchronously after parent cancellation")
	}
	op2.release()

	// Shorter-deadline parent: parent cancellation propagates synchronously
	// through closeBoundContext as well.
	timed, cancelTimed := context.WithTimeout(context.Background(), 2*time.Second)
	ctxTimed, opTimed := client.beginOp(timed)
	assert.Nil(t, opTimed)
	assert.Equal(t, client.epoch.Load(), ctxTimed.Value(operationScope{client}))
	bound, _, stopBound := client.closeBoundContext(ctxTimed)
	defer stopBound()
	cancelTimed()
	assert.ErrorIs(t, bound.Err(), context.Canceled)

	// Expired parent deadline fires DeadlineExceeded immediately.
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancelExpired()
	ctx3, op3 := client.beginOp(expired)
	assert.Nil(t, op3)
	assert.ErrorIs(t, ctx3.Err(), context.DeadlineExceeded)
	select {
	case <-ctx3.Done():
	default:
		t.Fatal("ctx3.Done was not closed for expired deadline")
	}
}
