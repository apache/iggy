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
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/fakevsr"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/require"
)

// Frame offsets the fake server reads and writes. They mirror the unexported
// tables of the codec package, which the transport tests cannot reach.
const (
	frameOffsetSize      = 48
	frameOffsetCommand   = 60
	frameOffsetClient    = 128
	frameOffsetRequest   = 168
	frameOffsetOperation = 176
	frameOffsetSession   = 184
	frameOffsetReserved  = 196
	frameOffsetContext   = 200

	replyFrameOffsetRequest   = 200
	replyFrameOffsetOperation = 208
	replyFrameOffsetStatus    = 216

	evictionFrameOffsetVersion    = 144
	evictionFrameOffsetVersionMin = 148
	evictionFrameOffsetReason     = 255
)

// request is one frame the fake server read off the wire.
type request struct {
	header  [vsr.HeaderSize]byte
	payload []byte
}

func (r request) operation() vsr.Operation { return vsr.Operation(r.header[frameOffsetOperation]) }
func (r request) code() uint32 {
	return binary.LittleEndian.Uint32(r.header[frameOffsetReserved:])
}
func (r request) requestID() uint64 {
	return binary.LittleEndian.Uint64(r.header[frameOffsetRequest:])
}
func (r request) sessionID() uint64 {
	return binary.LittleEndian.Uint64(r.header[frameOffsetSession:])
}
func (r request) incarnation() uint64 {
	return binary.LittleEndian.Uint64(r.header[frameOffsetContext:])
}
func (r request) clientID() vsr.ClientID {
	return vsr.ClientID{
		Lo: binary.LittleEndian.Uint64(r.header[frameOffsetClient:]),
		Hi: binary.LittleEndian.Uint64(r.header[frameOffsetClient+8:]),
	}
}

// partitionID reads the resolved partition out of a recorded SendMessages
// payload: [metadata length u32][stream id][topic id][partitioning], where the
// identifiers and the partitioning are each [kind u8][length u8][value]. The
// frame carries no routing namespace, so the payload is the only place the
// client's partitioning decision is observable.
func (r request) partitionID(t *testing.T) uint32 {
	t.Helper()

	cursor := 4
	for range 2 {
		require.Greater(t, len(r.payload), cursor+1)
		cursor += 2 + int(r.payload[cursor+1])
	}
	require.Greater(t, len(r.payload), cursor+1)
	require.Equal(t, byte(iggcon.PartitionIdKind), r.payload[cursor],
		"the client resolves every strategy to an explicit partition")
	require.Equal(t, byte(4), r.payload[cursor+1])
	require.GreaterOrEqual(t, len(r.payload), cursor+6)
	return binary.LittleEndian.Uint32(r.payload[cursor+2:])
}

// replyFrame builds a committed reply carrying body.
func replyFrame(operation vsr.Operation, body []byte) []byte {
	frame := statusReplyFrame(operation, 0, body)
	if operation != vsr.OperationNonReplicated && operation != vsr.OperationReserved {
		transient := false
		if vsr.IsResultFramed(operation) && len(body) >= 12 && binary.LittleEndian.Uint32(body) > 0 {
			code := binary.LittleEndian.Uint32(body[8:])
			transient = code == uint32(ierror.TransientNotCommittedCode) || code == uint32(ierror.TransientNotAcceptedCode) || code == uint32(ierror.NotPrimaryCode)
		}
		if !transient {
			frame[220] = 1
		}
	}
	return frame
}

// statusReplyFrame builds a reply whose header carries a pre-commit denial.
func statusReplyFrame(operation vsr.Operation, status uint32, body []byte) []byte {
	frame := make([]byte, vsr.HeaderSize+len(body))
	binary.LittleEndian.PutUint32(frame[frameOffsetSize:], uint32(len(frame)))
	frame[frameOffsetCommand] = 8
	frame[replyFrameOffsetOperation] = byte(operation)
	binary.LittleEndian.PutUint32(frame[replyFrameOffsetStatus:], status)
	copy(frame[vsr.HeaderSize:], body)
	return frame
}

// evictionFrame builds a header-only session-terminal frame.
func evictionFrame(reason vsr.EvictionReason, version, versionMin uint32) []byte {
	frame := make([]byte, vsr.HeaderSize)
	binary.LittleEndian.PutUint32(frame[frameOffsetSize:], vsr.HeaderSize)
	frame[frameOffsetCommand] = 13
	binary.LittleEndian.PutUint32(frame[evictionFrameOffsetVersion:], version)
	binary.LittleEndian.PutUint32(frame[evictionFrameOffsetVersionMin:], versionMin)
	frame[evictionFrameOffsetReason] = byte(reason)
	return frame
}

// resultSection builds the committed result prefix of a metadata reply.
func resultSection(codes ...uint32) []byte {
	section := binary.LittleEndian.AppendUint32(nil, uint32(len(codes)))
	for index, code := range codes {
		section = binary.LittleEndian.AppendUint32(section, uint32(index))
		section = binary.LittleEndian.AppendUint32(section, code)
	}
	return section
}

// registerReplyFrame builds the reply of a successful sign-in.
func registerReplyFrame(userID uint32, session uint64) []byte {
	return registerReplyFrameAt(userID, session, vsr.ProtocolVersionMin)
}

func registerReplyFrameAt(userID uint32, session uint64, protocol uint32) []byte {
	body := binary.LittleEndian.AppendUint32(resultSection(), userID)
	body = binary.LittleEndian.AppendUint64(body, session)
	body = binary.LittleEndian.AppendUint32(body, protocol)
	body = append(body, byte(len("0.11.0-edge.1")))
	body = append(body, "0.11.0-edge.1"...)
	return replyFrame(vsr.OperationRegister, body)
}

func bindReplyFrame(userID uint32, session uint64) []byte {
	registered := registerReplyFrame(userID, session)
	return replyFrame(vsr.OperationNonReplicated, registered[vsr.HeaderSize+len(resultSection()):])
}

// clusterMetadataFrame builds a cluster roster where the node at leaderIndex
// is the healthy leader, through the shared fakevsr builder.
func clusterMetadataFrame(t *testing.T, leaderIndex int, addresses ...string) []byte {
	return fakevsr.ClusterMetadataFrame(t, leaderIndex, addresses...)
}

// echoReplyRequest stamps the request id into a reply frame the way the
// server echoes it, so handlers do not repeat the correlation plumbing. An
// eviction frame passes through untouched.
func echoReplyRequest(answer []byte, read request) {
	if len(answer) < vsr.HeaderSize || answer[frameOffsetCommand] != 8 {
		return
	}
	copy(answer[replyFrameOffsetRequest:replyFrameOffsetRequest+8],
		read.header[frameOffsetRequest:frameOffsetRequest+8])
	if answer[220] == 1 {
		copy(answer[128:144], read.header[144:160])
		copy(answer[160:176], read.header[128:144])
		copy(answer[224:232], read.header[200:208])
		commit := binary.LittleEndian.Uint64(answer[184:192])
		if commit == 0 {
			commit = 1
			binary.LittleEndian.PutUint64(answer[184:192], commit)
		}
		binary.LittleEndian.PutUint64(answer[176:184], commit)
	}

}

func requestsFor(reads []request, operation vsr.Operation) []request {
	var found []request
	for _, read := range reads {
		if read.operation() == operation {
			found = append(found, read)
		}
	}
	return found
}

// versionInfoEnd is the offset after the [protocol version u32][sdk name]
// [sdk version] prefix of a Register or BindSession body.
func versionInfoEnd(t *testing.T, payload []byte) int {
	t.Helper()
	offset := 4
	for range 2 {
		require.Greater(t, len(payload), offset)
		offset += 1 + int(payload[offset])
	}
	return offset
}

// readRequest reads one complete frame from conn through the shared
// fakevsr reader, adapting the result to the request type the assertions
// use.
func readRequest(conn net.Conn) (request, error) {
	read, err := fakevsr.ReadRequest(conn)
	return request{header: read.Header, payload: read.Payload}, err
}

// fakeServer answers frames from a handler and records what it was asked.
type fakeServer struct {
	mtx      sync.Mutex
	requests []request
}

// serve reads frames off conn until it closes, answering each with the frame
// the handler returns. A nil answer leaves the request unanswered.
func serve(conn net.Conn, handler func(index int, read request) []byte) *fakeServer {
	server := &fakeServer{}
	go func() {
		for index := 0; ; index++ {
			read, err := readRequest(conn)
			if err != nil {
				return
			}
			server.mtx.Lock()
			server.requests = append(server.requests, read)
			server.mtx.Unlock()

			answer := handler(index, read)
			if answer == nil {
				continue
			}
			echoReplyRequest(answer, read)
			if _, err := conn.Write(answer); err != nil {
				return
			}
		}
	}()
	return server
}

func (s *fakeServer) recorded() []request {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return append([]request(nil), s.requests...)
}

// The partition history and the metadata op that servePartitionOperations routes to.
const (
	routedIncarnation = 17
	routedMetadataOp  = 100
)

// servePartitionOperations routes each partition to replica 0 and answers the
// other requests with handler. As the server does, it refuses a poll, an
// offset write or a lookup that names no history.
func servePartitionOperations(t *testing.T, conn net.Conn, handler func(index int, read request) []byte, partitionsCount ...uint32) *fakeServer {
	t.Helper()
	return serve(conn, func(index int, read request) []byte {
		// Only a request that is not replicated carries its command code.
		code, operation := command.Code(read.code()), read.operation()
		fenced := code == command.PollMessagesCode || code == command.PollMessagesDeferredCode || code == command.GetOffsetCode ||
			operation == vsr.OperationStoreConsumerOffset || operation == vsr.OperationDeleteConsumerOffset
		switch {
		case fenced && read.incarnation() == 0:
			return statusReplyFrame(operation, uint32(ierror.HistoryUnavailableCode), nil)
		case code == command.GetPartitionRouteCode:
			count := uint32(1)
			if len(partitionsCount) != 0 {
				count = partitionsCount[0]
			}
			return partitionRouteFrame(routedIncarnation, count)
		default:
			return handler(index, read)
		}
	})
}

// partitionRouteFrame answers a route lookup with the partition history
// incarnation at routedMetadataOp, on replica 0.
func partitionRouteFrame(incarnation uint64, partitionsCount uint32) []byte {
	body := binary.LittleEndian.AppendUint64(nil, incarnation)
	body = binary.LittleEndian.AppendUint64(body, routedMetadataOp)
	body = binary.LittleEndian.AppendUint32(body, 0)
	body = binary.LittleEndian.AppendUint32(body, partitionsCount)
	body = append(body, 0)
	return replyFrame(vsr.OperationNonReplicated, body)
}

// newPipeClient builds a client wired to one end of an in-memory pipe, with a
// session already bound so replicated commands encode.
func newPipeClient(t testing.TB) (*IggyTcpClient, net.Conn) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	client := newTestClient(t, clientConn)
	client.session.BeginRegister()
	require.NoError(t, client.session.Bind(100))
	client.rememberedLogin = NewAutoLogin(NewUsernamePasswordCredentials("iggy", "secret"))
	client.links.bootstrap.bindProtocol(client.sessionFence, vsr.ProtocolVersionMin)
	client.links.slots[0] = &replicaSlot{endpoint: "pipe", link: client.links.bootstrap, cancel: func() {}}
	client.links.rosterOrder = []uint8{0}
	client.links.hasRoster.Store(true)
	client.links.hasPrimary = true
	client.links.primary = 0
	t.Cleanup(func() { _ = client.Close(); _ = serverConn.Close() })
	return client, serverConn
}

// newRosterPipeClient is a pipe client that keeps its link when it installs a
// one-node roster, which names the configured endpoint. A namespace miss of the
// node reads that roster to confirm the node is the metadata primary.
func newRosterPipeClient(t testing.TB) (*IggyTcpClient, net.Conn) {
	t.Helper()
	client, serverConn := newPipeClient(t)
	client.config.serverAddress = "pipe"
	client.links.bootstrap = nil
	return client, serverConn
}

func newTestClient(t testing.TB, conn net.Conn) *IggyTcpClient {
	t.Helper()
	client := NewIggyTcpClient(slog.New(slog.DiscardHandler), WithHeartbeatInterval(0))
	client.links.ctx, client.links.cancel = context.WithCancel(context.Background())
	client.links.tasks = &sync.WaitGroup{}
	client.links.bootstrap = newTCPLink(conn, "pipe")
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// recoverNow starts the automatic recovery of the session the client holds.
func recoverNow(client *IggyTcpClient) {
	client.mtx.Lock()
	fence := client.sessionFence
	client.mtx.Unlock()
	client.recoverSession(fence)
}

// holdRecovery keeps the next recovery from connecting until release runs, so
// the test observes the recovery while it is in progress.
func holdRecovery(t *testing.T, client *IggyTcpClient) (release func()) {
	t.Helper()
	client.connectMu.Lock()
	var once sync.Once
	release = func() { once.Do(client.connectMu.Unlock) }
	t.Cleanup(release)
	return release
}

// awaitRecoveryEnd waits until the latest automatic recovery has ended.
func awaitRecoveryEnd(t *testing.T, client *IggyTcpClient) {
	t.Helper()
	client.mtx.Lock()
	recovery := client.recovery
	client.mtx.Unlock()
	require.NotNil(t, recovery, "no recovery started")
	select {
	case <-recovery.Done():
	case <-time.After(time.Second):
		t.Fatal("the session recovery did not end")
	}
}
