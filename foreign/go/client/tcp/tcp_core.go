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
	"crypto/tls"
	"crypto/x509"
	"encoding"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
)

type Option func(config *Options)
type Options struct{ config config }

func GetDefaultOptions() Options { return Options{config: defaultTcpClientConfig()} }

type IggyTcpClient struct {
	mtx                sync.Mutex
	connectMu          sync.Mutex
	connectionAttempt  *connectAttempt
	recovery           context.Context
	recoveryCancel     context.CancelFunc
	registerGate       chan struct{}
	closed             chan struct{}
	closeCtx           context.Context
	closeCancel        context.CancelFunc
	closeOnce          sync.Once
	isClosed           atomic.Bool
	rosterWalkMu       sync.Mutex
	rosterWalk         [2]*rosterWalkFlight
	config             config
	logger             *slog.Logger
	session            *vsr.Session
	sessionFence       uint64
	sessionFenceAtomic atomic.Uint64
	sessionProtocol    uint32
	sessionUserID      uint32
	loggedOut          bool
	autoLoginBlocked   bool
	logoutInFlight     int
	rememberedLogin    AutoLogin
	epoch              atomic.Pointer[signInEpoch]
	metadataWatermark  atomic.Uint64
	operations         *operationRegistry
	links              *replicaLinks
	polls              pollRouter
	groups             groupAssignmentCache
	topics             topicCache
	racks              rackCache
	// deferred holds one slot for each deferred poll and fetch
	// in flight.
	deferred chan struct{}
	// commits tracks committing requests that entered the write queue. Close
	// interrupts those waiting for queue space and waits for queued ones to
	// settle.
	commits sync.WaitGroup
	// testHookPause, when set, turns the drawn length of each pause into the
	// length the client waits, so a test sees a pause start and can hold it.
	testHookPause           func(drawn time.Duration) time.Duration
	testHookCountLookup     func()
	testHookWaitForConnect  func()
	testHookDisconnectReset func()
}

type config struct {
	// serverAddress is the address of the Iggy server
	serverAddress string
	// tlsEnabled indicates whether to use TLS when connecting to the server
	tlsEnabled bool
	tls        tlsConfig
	// autoLogin indicates whether to automatically login user after establishing connection.
	autoLogin AutoLogin
	// reconnection indicates whether to automatically reconnect when disconnected
	reconnection tcpClientReconnectionConfig
	// noDelay disable Nagle's algorithm for the TCP connection
	noDelay              bool
	maxPendingOperations int
	maxPendingBytes      int
	heartbeatInterval    time.Duration
	// clientRack is the rack or zone of the client, empty for none.
	clientRack string
	// clientRackSet marks a rack named in code, so that ConfigErr can tell an
	// empty one from none.
	clientRackSet bool
	// silenceTimeout is how long a link that the heartbeat pings may hear
	// nothing from its peer before the heartbeat closes it.
	silenceTimeout time.Duration
	// partitioner picks the partition of a send with iggcon.Custom partitioning.
	partitioner iggcon.PartitionerFunc
}

func defaultTcpClientConfig() config {
	return config{
		serverAddress: "127.0.0.1:8090",
		tlsEnabled:    false,
		tls:           defaultTLSConfig(),
		autoLogin:     AutoLogin{},
		reconnection:  defaultTcpClientReconnectionConfig(),
		// Small control frames must not wait for delayed acknowledgments.
		noDelay:              true,
		maxPendingOperations: DefaultMaxPendingOperations,
		maxPendingBytes:      DefaultMaxPendingOperationBytes,
		heartbeatInterval:    5 * time.Second,
		silenceTimeout:       linkSilenceTimeout,
	}
}

type tcpClientReconnectionConfig struct {
	enabled          bool
	maxRetries       uint32
	interval         time.Duration
	reestablishAfter time.Duration
}

func defaultTcpClientReconnectionConfig() tcpClientReconnectionConfig {
	return tcpClientReconnectionConfig{
		enabled:          true,
		maxRetries:       0, //infinity retry
		interval:         2 * time.Second,
		reestablishAfter: 0,
	}
}

type tlsConfig struct {
	// tlsDomain is the domain to use for TLS when connecting to the server
	// If empty, automatically extracts the hostname/IP from serverAddress
	tlsDomain string
	// tlsCAFile is the path to the CA file to use for TLS
	tlsCAFile string
	// tlsValidateCertificate indicates whether to validate the server's TLS certificate
	tlsValidateCertificate bool
}

func defaultTLSConfig() tlsConfig {
	return tlsConfig{
		tlsDomain:              "",
		tlsCAFile:              "",
		tlsValidateCertificate: true,
	}
}

type AutoLogin struct {
	enabled     bool
	credentials Credentials
}

func NewAutoLogin(credentials Credentials) AutoLogin {
	return AutoLogin{
		enabled:     true,
		credentials: credentials,
	}
}

type Credentials struct {
	username            string
	password            string
	personalAccessToken string
}

func NewUsernamePasswordCredentials(username, password string) Credentials {
	return Credentials{
		username: username,
		password: password,
	}
}

func NewPersonalAccessTokenCredentials(token string) Credentials {
	return Credentials{
		personalAccessToken: token,
	}
}

// WithServerAddress Sets the server address for the TCP client. The link to
// the node of a one-node cluster always dials this address.
func WithServerAddress(address string) Option {
	return func(opts *Options) {
		opts.config.serverAddress = address
	}
}

// WithAutoLogin supplies credentials for the initial session. Replacement
// links bind the existing identity. A terminal session recovery signs in with
// these credentials until the caller signs in with LoginUser or
// LoginWithPersonalAccessToken, and as that sign-in after it. After
// LogoutUser, only such a sign-in by the caller or a Connect after Disconnect
// signs in again. Disconnect forgets the sign-in of the caller, so the next
// Connect signs in with these credentials. A failed explicit sign-in or a
// credential refusal blocks automatic sign-in until another explicit attempt.
// A committed password change or rename updates stored credentials, also
// when it is sent raw or proved by ResolveOperation.
func WithAutoLogin(credentials Credentials) Option {
	return func(opts *Options) {
		opts.config.autoLogin = NewAutoLogin(credentials)
	}
}

// TLSOption is a functional option for configuring TLS settings.
type TLSOption func(cfg *tlsConfig)

// WithTLS enables TLS for the TCP client and applies the given TLS options.
func WithTLS(tlsOpts ...TLSOption) Option {
	return func(opts *Options) {
		opts.config.tlsEnabled = true
		for _, tlsOpt := range tlsOpts {
			if tlsOpt != nil {
				tlsOpt(&opts.config.tls)
			}
		}
	}
}

// WithTLSDomain sets the TLS domain for server name indication (SNI).
// If not provided, the domain will be automatically extracted from the server address.
func WithTLSDomain(domain string) TLSOption {
	return func(cfg *tlsConfig) {
		cfg.tlsDomain = domain
	}
}

// WithTLSCAFile sets the path to the CA certificate file for TLS verification.
func WithTLSCAFile(path string) TLSOption {
	return func(cfg *tlsConfig) {
		cfg.tlsCAFile = path
	}
}

// WithTLSValidateCertificate enables or disables TLS certificate validation.
func WithTLSValidateCertificate(validate bool) TLSOption {
	return func(cfg *tlsConfig) {
		cfg.tlsValidateCertificate = validate
	}
}

// WithNoDelay controls TCP_NODELAY; it defaults to true.
func WithNoDelay(noDelay bool) Option {
	return func(opts *Options) {
		opts.config.noDelay = noDelay
	}
}

// WithPendingOperations bounds active and retained mutation frames, including headers.
// The same limits independently bound committing-fetch recovery IDs and target keys.
func WithPendingOperations(maxOperations, maxBytes int) Option {
	return func(opts *Options) {
		opts.config.maxPendingOperations = maxOperations
		opts.config.maxPendingBytes = maxBytes
	}
}

// WithHeartbeatInterval controls managed activity on every ready replica link.
// A nonpositive interval disables the task.
func WithHeartbeatInterval(interval time.Duration) Option {
	return func(opts *Options) { opts.config.heartbeatInterval = interval }
}

// WithClientRack names the rack or zone of the client. Such a client reads
// from an in-sync replica in its rack when one serves the partitions of a
// fetch, and its balanced sends prefer the partitions whose primary is in
// its rack. PollMessages, and every read of a consumer group, stay on the
// primary, and so does a fetch that commits its offsets or reads from the
// stored one, because only the primary holds the stored offsets and the
// ownership of the group. Connect refuses an empty rack with
// ierror.ErrInvalidConfiguration. Leave the option out for a client without
// a rack.
func WithClientRack(rack string) Option {
	return func(opts *Options) {
		opts.config.clientRack = rack
		opts.config.clientRackSet = true
	}
}

// WithPartitioner sets the function that picks the partition of each
// SendMessages call with iggcon.Custom partitioning. See iggcon.PartitionerFunc
// for what the function receives and must return.
func WithPartitioner(partitioner iggcon.PartitionerFunc) Option {
	return func(opts *Options) { opts.config.partitioner = partitioner }
}

func NewIggyTcpClient(logger *slog.Logger, options ...Option) *IggyTcpClient {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	opts := GetDefaultOptions()
	for _, opt := range options {
		if opt != nil {
			opt(&opts)
		}
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	client := &IggyTcpClient{config: opts.config, logger: logger, session: vsr.NewSession(), sessionFence: 1, registerGate: make(chan struct{}, 1), closed: make(chan struct{}), closeCtx: closeCtx, closeCancel: closeCancel, deferred: make(chan struct{}, maxDeferredRequests)}
	client.sessionFenceAtomic.Store(1)
	client.operations = newOperationRegistry(opts.config.maxPendingOperations, opts.config.maxPendingBytes)
	client.links = newReplicaLinks(client)
	client.epoch.Store(newSignInEpoch())
	return client
}

const (
	MaxStringLength           = 255
	MaxPartitionCount         = 1000
	responseReadTimeout       = 30 * time.Second
	replayInterval            = 50 * time.Millisecond
	lifecycleRetryMaxInterval = time.Second
	failoverDialTimeout       = 2 * time.Second
	// maxDeferredRequests bounds the deferred polls and fetches that the client
	// parks at once. The server parks at most as many for one session on one shard.
	maxDeferredRequests = 64
)

// operationScope marks the context of a call of client. Its value is the
// sign-in epoch that the call started in, which every request inside the call
// keeps.
type operationScope struct{ client *IggyTcpClient }

var opContextPool = sync.Pool{
	New: func() any { return &opContext{} },
}

// opContext is a lightweight, pooled context.Context for internal client calls
// whose parent has no Done channel (such as context.Background). It avoids
// allocating a timerCtx, a time.Timer, a valueCtx and a Done channel on the
// uncontended fast path, materializing Done() lazily only when needed.
// Cancellable parents use stdlib context derivations so child contexts inherit
// cancellation synchronously without spawning propagation goroutines.
type opContext struct {
	parent   context.Context
	client   *IggyTcpClient
	epoch    *signInEpoch
	deadline time.Time
	cancel   context.CancelFunc

	materialized atomic.Bool
	mu           sync.Mutex
	done         chan struct{}
	err          error
	timer        *time.Timer
}

func (o *opContext) Deadline() (time.Time, bool) {
	return o.deadline, true
}

func (o *opContext) Done() <-chan struct{} {
	o.mu.Lock()
	if o.done != nil {
		ch := o.done
		o.mu.Unlock()
		return ch
	}
	ch := make(chan struct{})
	o.done = ch
	o.materialized.Store(true)
	remaining := time.Until(o.deadline)
	if remaining <= 0 {
		o.err = context.DeadlineExceeded
		close(ch)
		o.mu.Unlock()
		return ch
	}
	o.timer = time.AfterFunc(remaining, func() {
		o.finish(context.DeadlineExceeded)
	})
	o.mu.Unlock()
	return ch
}

func (o *opContext) finish(err error) {
	o.mu.Lock()
	if o.err == nil && o.done != nil {
		if err == nil {
			err = context.Canceled
		}
		o.err = err
		if o.timer != nil {
			o.timer.Stop()
			o.timer = nil
		}
		close(o.done)
	}
	o.mu.Unlock()
}

func (o *opContext) Err() error {
	if o.materialized.Load() {
		o.mu.Lock()
		err := o.err
		o.mu.Unlock()
		return err
	}
	if time.Now().After(o.deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (o *opContext) Value(key any) any {
	if key == (operationScope{o.client}) {
		return o.epoch
	}
	return o.parent.Value(key)
}

func (o *opContext) release() {
	if o.cancel != nil {
		cancel := o.cancel
		o.cancel = nil
		cancel()
		opContextPool.Put(o)
		return
	}
	if o.materialized.Load() {
		o.finish(context.Canceled)
		return
	}
	o.parent = nil
	o.client = nil
	o.epoch = nil
	opContextPool.Put(o)
}

func (c *IggyTcpClient) beginOp(ctx context.Context) (context.Context, *opContext) {
	if op, ok := ctx.(*opContext); ok && op.client == c {
		return ctx, nil
	}
	if ctx.Value(operationScope{c}) != nil {
		return ctx, nil
	}
	deadline := time.Now().Add(responseReadTimeout)
	if ctx.Done() != nil {
		var timed context.Context
		var cancel context.CancelFunc
		if parentDeadline, ok := ctx.Deadline(); ok && !parentDeadline.After(deadline) {
			timed = ctx
		} else {
			timed, cancel = context.WithDeadline(ctx, deadline)
		}
		scoped := context.WithValue(timed, operationScope{c}, c.epoch.Load())
		if cancel == nil {
			return scoped, nil
		}
		op := opContextPool.Get().(*opContext)
		op.cancel = cancel
		return scoped, op
	}
	if parentDeadline, ok := ctx.Deadline(); ok && parentDeadline.Before(deadline) {
		deadline = parentDeadline
	}
	op := opContextPool.Get().(*opContext)
	op.parent = ctx
	op.client = c
	op.epoch = c.epoch.Load()
	op.deadline = deadline
	return op, op
}

func (c *IggyTcpClient) operationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, op := c.beginOp(ctx)
	if op == nil {
		return ctx, noopCancel
	}
	return ctx, op.release
}

func noopCancel() {}

// OperationContext starts a call before the client gets it, for a wrapper
// that has work to do first, such as encrypting the messages. A call made with
// the returned context keeps the sign-in that was current here and the request
// timeout that starts here. Call cancel once the call returns.
func (c *IggyTcpClient) OperationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Value(operationScope{c}) != nil {
		return ctx, noopCancel
	}
	timed, cancel := context.WithTimeout(ctx, responseReadTimeout)
	return context.WithValue(timed, operationScope{c}, c.epoch.Load()), cancel
}

// DeferredContext is OperationContext for a poll, which has a request timeout
// of its own.
func (c *IggyTcpClient) DeferredContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return c.deferredContext(ctx, timeout)
}

// SessionErr is ierror.ErrUnauthenticated once the sign-in that the call of ctx
// started in has ended, and nil before.
func (c *IggyTcpClient) SessionErr(ctx context.Context) error {
	return c.callEpoch(ctx).err()
}

// SessionDone closes when the sign-in that the call started in ends.
func (c *IggyTcpClient) SessionDone(ctx context.Context) <-chan struct{} {
	return c.callEpoch(ctx).ended
}

// CheckSendSize fails as SendMessages does for a batch that is too long for
// one request. payloads and userHeaders are the total bytes of those fields as
// they are sent.
func (c *IggyTcpClient) CheckSendSize(
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	partitioning iggcon.Partitioning,
	messagesCount int,
	payloads uint64,
	userHeaders uint64,
) error {
	// SendMessages resolves every other kind to a partition id.
	partitioningLength := partitionIdSize
	if partitioning.Kind == iggcon.PartitionIdKind {
		partitioningLength = len(partitioning.Value)
	}
	size := vsr.HeaderSize + command.SendMessagesFixedSize(streamId, topicId, partitioningLength, messagesCount) +
		payloads + userHeaders
	if size > uint64(c.config.maxPendingBytes) {
		return ierror.ErrInvalidSizeBytes
	}
	if size > vsr.MaxFrameSize {
		return ierror.ErrInvalidConfiguration
	}
	return nil
}

// deferredContext bounds a deferred poll or a fetch by its
// own request timeout instead of the default operation budget.
func (c *IggyTcpClient) deferredContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	timed, cancel := context.WithTimeout(ctx, timeout)
	if ctx.Value(operationScope{c}) != nil {
		return timed, cancel
	}
	return context.WithValue(timed, operationScope{c}, c.epoch.Load()), cancel
}

// callEpoch is the sign-in epoch that the call of ctx started in.
func (c *IggyTcpClient) callEpoch(ctx context.Context) *signInEpoch {
	if op, ok := ctx.(*opContext); ok && op.client == c {
		return op.epoch
	}
	if epoch, ok := ctx.Value(operationScope{c}).(*signInEpoch); ok {
		return epoch
	}
	return c.epoch.Load()
}

// requestBufPool reuses wire-payload buffers across RPCs. A fresh buffer
// already holds the header plus room for a small payload, so a metadata
// command does not reallocate on its first byte.
var requestBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, vsr.HeaderSize+512)
		return &b
	},
}

func acquireRequestBuf() *[]byte {
	return requestBufPool.Get().(*[]byte)
}

// maxPooledBufSize is the most capacity a buffer may have and still go back
// to a pool. Producer batches routinely grow to megabytes and reusing them
// is the point of pooling; the ceiling only stops a pathological frame from
// pinning memory for the process lifetime.
const maxPooledBufSize = 4 * 1024 * 1024

func releaseRequestBuf(bp *[]byte) {
	if cap(*bp) > maxPooledBufSize {
		return
	}
	*bp = (*bp)[:0]
	requestBufPool.Put(bp)
}

// do sends the command and returns the response body. Commands implementing
// the appender interface encode directly into a pooled buffer.
func (c *IggyTcpClient) do(ctx context.Context, cmd command.Command) ([]byte, error) {
	return c.doCaptured(ctx, cmd, nil, nil)
}

var queryBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 64)
		return &buf
	},
}

func acquireQueryBuf() *[]byte {
	return queryBufPool.Get().(*[]byte)
}

func releaseQueryBuf(bp *[]byte) {
	if cap(*bp) > 1024 {
		return
	}
	*bp = (*bp)[:0]
	queryBufPool.Put(bp)
}

// doWithOutcome is do, and also reports whether the server returned a
// committed reply for cmd.
func (c *IggyTcpClient) doWithOutcome(ctx context.Context, cmd command.Command) ([]byte, bool, error) {
	if ctx == nil {
		return nil, false, ierror.ErrNilContext
	}
	ctx, op := c.beginOp(ctx)
	if op != nil {
		defer op.release()
	}
	bp := acquireRequestBuf()
	defer func() {
		if bp != nil {
			releaseRequestBuf(bp)
		}
	}()
	frame, err := appendCommandFrame(*bp, cmd)
	if frame != nil {
		*bp = frame
	}
	if err != nil {
		return nil, false, err
	}
	var committed bool
	body, err := c.driveWithOptions(ctx, cmd.Code(), nil, frame, &bp, nil, nil, nil, &committed)
	return body, committed, err
}

// doCaptured is do for a partition command that carries captured, a context
// the caller holds, instead of the context its route names, and for a command
// sent to the replica the caller chose.
func (c *IggyTcpClient) doCaptured(ctx context.Context, cmd command.Command, captured *iggcon.PartitionContext, replica *uint8) ([]byte, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	ctx, op := c.beginOp(ctx)
	if op != nil {
		defer op.release()
	}
	bp := acquireRequestBuf()
	defer func() {
		if bp != nil {
			releaseRequestBuf(bp)
		}
	}()
	frame, err := appendCommandFrame(*bp, cmd)
	if frame != nil {
		*bp = frame
	}
	if err != nil {
		return nil, err
	}
	if isPartitionCommand(cmd.Code()) {
		qp := acquireQueryBuf()
		defer releaseQueryBuf(qp)
		query, err := appendPartitionQuery((*qp)[:0], cmd.Code(), frame[vsr.HeaderSize:])
		if err != nil {
			return nil, err
		}
		*qp = query
		if poll, ok := cmd.(*command.PollMessages); ok && poll.Strategy.Context != nil {
			captured = poll.Strategy.Context
		}
		if cmd.Code() == command.FetchMessagesCode {
			// A replica answers 58 until it applied the metadata the session saw, instead
			// of judging the targets on older group state. Each target keeps its own fence.
			captured = &iggcon.PartitionContext{MetadataOp: c.metadataWatermark.Load()}
		}
		return c.driveWithOptions(ctx, cmd.Code(), query, frame, &bp, captured, nil, nil, nil)
	}
	return c.driveWithOptions(ctx, cmd.Code(), nil, frame, &bp, nil, replica, nil, nil)
}

// rawRequest carries a SendBinaryRequest through do, so a raw partition
// command captures and keeps its context exactly as a typed one does.
type rawRequest struct {
	code    command.Code
	payload []byte
}

func (r rawRequest) Code() command.Code { return r.code }

func (r rawRequest) MarshalBinary() ([]byte, error) { return r.payload, nil }

func (r rawRequest) AppendBinary(b []byte) ([]byte, error) { return append(b, r.payload...), nil }

// SendBinaryRequest sends a command code and payload and returns the raw response body.
// Session-control codes and deferred-request cancels return ierror.ErrInvalidCommand
// without writing to the connection. Message sends, polls and consumer offset writes are
// stamped with the partition context their typed methods would capture, and keep it
// across retries. A send must name an explicit partition id: a balanced or
// key-partitioned send returns ierror.ErrFeatureUnavailable without writing, so use
// SendMessages for those. Deferred polls and fetches take the paths
// of a deferred poll and a fetch, and limits that the
// server refuses fail before anything is sent. A fetch preserves its target caps
// and nonzero fences, resolving zero incarnations before progress admission. A
// FetchMessagesFromReplica takes the path of a fetch, which picks the replica.
func (c *IggyTcpClient) SendBinaryRequest(ctx context.Context, code uint32, payload []byte) ([]byte, error) {
	if isSessionControlCode(code) || code == uint32(command.CancelDeferredRequestCode) {
		return nil, ierror.ErrInvalidCommand
	}
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	switch command.Code(code) {
	// The client picks the replica of a read from one itself.
	case command.FetchMessagesCode, command.FetchMessagesFromReplicaCode:
		fetch, err := parseFetch(payload)
		if err != nil {
			return nil, err
		}
		ctx, cancel := c.deferredContext(ctx, fetch.options.RequestTimeout)
		defer cancel()
		reply, _, err := c.fetchMessages(ctx, fetch)
		return reply, err
	case command.PollMessagesDeferredCode:
		options, err := rawDeferredPollOptions(payload)
		if err != nil {
			return nil, err
		}
		var cancel context.CancelFunc
		ctx, cancel = c.deferredContext(ctx, options.RequestTimeout)
		defer cancel()
	}
	return c.do(ctx, rawRequest{code: command.Code(code), payload: payload})
}

// SendBinaryRequestToReplica sends a command code and payload to the replica with id
// replicaID and returns that replica's raw response body. Session-control codes,
// replicated commands, polls, fetches, deferred-request cancels and
// consumer offset reads return ierror.ErrInvalidCommand without writing to the
// connection. A replica the roster does not name, after one roster read, returns
// ierror.ErrInvalidIdentifier. The replica's own refusal, such as ierror.ErrNotPrimary,
// is returned as it is.
func (c *IggyTcpClient) SendBinaryRequestToReplica(ctx context.Context, code uint32, payload []byte, replicaID uint8) ([]byte, error) {
	if _, replicated := vsr.ReplicatedOperation(code); replicated || isSessionControlCode(code) || isPartitionRead(command.Code(code)) ||
		code == uint32(command.CancelDeferredRequestCode) {
		return nil, ierror.ErrInvalidCommand
	}
	return c.doCaptured(ctx, rawRequest{code: command.Code(code), payload: payload}, nil, &replicaID)
}

// reserveHeader returns buf truncated to exactly the header prologue, growing
// it as needed. The prologue bytes are not zeroed here: EncodeRequestHeader
// clears the full header when the frame is stamped, and zeroing twice would
// write four extra cache lines per request.
func reserveHeader(buf []byte) []byte {
	return slices.Grow(buf[:0], vsr.HeaderSize)[:vsr.HeaderSize]
}

// isPartitionRead reports whether code reads a partition through its primary and
// incarnation, which a request to a chosen replica does not carry.
func isPartitionRead(code command.Code) bool {
	switch code {
	case command.PollMessagesCode, command.PollMessagesDeferredCode, command.FetchMessagesCode,
		command.FetchMessagesFromReplicaCode, command.GetOffsetCode:
		return true
	default:
		return false
	}
}

func isSessionControlCode(code uint32) bool {
	switch code {
	case uint32(command.LoginUserCode),
		uint32(command.LogoutUserCode),
		uint32(command.LoginRegisterCode),
		uint32(command.LoginWithAccessTokenCode),
		uint32(command.LoginRegisterWithPATCode):
		return true
	default:
		return false
	}
}

// appendCommandFrame reserves the request prologue in buf and appends the
// encoded command payload after it. A command implementing
// encoding.BinaryAppender encodes straight into the buffer, keeping the frame
// a single allocation; the MarshalBinary fallback pays one extra body
// allocation and copy.
func appendCommandFrame(buf []byte, cmd command.Command) ([]byte, error) {
	buf = reserveHeader(buf)
	if appender, ok := cmd.(encoding.BinaryAppender); ok {
		return appender.AppendBinary(buf)
	}
	body, err := cmd.MarshalBinary()
	if err != nil {
		return buf, err
	}
	return append(buf, body...), nil
}

func (c *IggyTcpClient) Connect(ctx context.Context) error {
	err := c.connect(ctx)
	var refusal *signInRefusal
	var postBind *postBindFailure
	if errors.As(err, &refusal) {
		return refusal.err
	}
	if errors.As(err, &postBind) {
		return postBind.err
	}
	return err
}

// connect is Connect, except that a refused sign-in stays a signInRefusal, so
// the recovery and the calls that wait for the attempt can tell it apart.
func (c *IggyTcpClient) connect(ctx context.Context) error {
	if ctx == nil {
		return ierror.ErrNilContext
	}
	if err := c.ConfigErr(); err != nil {
		return err
	}
	epoch := c.callEpoch(ctx)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(epoch.ctx, cancel)
	defer cancel()
	defer stop()
	ctx = context.WithValue(ctx, operationScope{c}, epoch)
	for {
		if err := ctx.Err(); err != nil {
			if ended := epoch.err(); ended != nil {
				return ended
			}
			return err
		}
		c.connectMu.Lock()
		if attempt := c.connectionAttempt; attempt != nil {
			c.connectMu.Unlock()
			_, retry, err := c.waitForAttempt(ctx, attempt)
			if retry {
				continue
			}
			if ctx.Err() != nil && epoch.over() {
				return epoch.err()
			}
			return err
		}
		attempt := &connectAttempt{done: make(chan struct{})}
		c.connectionAttempt = attempt
		c.connectMu.Unlock()
		var link *tcpLink
		var err error
		var refusal *signInRefusal
		var postBind *postBindFailure
		for {
			link, err = c.links.connect(ctx)
			if err != nil {
				break
			}
			c.links.mu.Lock()
			lifetime := c.links.ctx
			c.links.mu.Unlock()
			if lifetime == nil {
				if ctx.Err() != nil {
					err = ctx.Err()
					break
				}
				if epoch.over() {
					err = ierror.ErrNotConnected
					break
				}
				continue
			}
			sessionCtx, endSignIn := c.signInContext(ctx, epoch)
			stop := context.AfterFunc(lifetime, endSignIn)
			err = c.establishSession(sessionCtx, link)
			stop()
			endSignIn()
			// A slot link that comes up retires the bootstrap link, also while the
			// bind or roster read of a bound session waits on it. The step goes
			// again on the ready link. A sign-in does not, because its Register
			// can have opened a session.
			replaced := c.session.Bound() && !linkReady(link) && unanswered(err) && c.links.any() != nil
			if err != nil && !errors.As(err, &refusal) && !errors.As(err, &postBind) && (lifetime.Err() != nil || replaced) && ctx.Err() == nil && !epoch.over() {
				continue
			}
			break
		}
		if ended := epoch.err(); ended != nil && !errors.As(err, &refusal) {
			err = ended
		}
		if err == nil {
			c.links.clearSignInFailed()
		} else if link != nil && !epoch.over() && !errors.Is(err, context.Canceled) &&
			(!errors.As(err, &refusal) || !credentialRefused(refusal.err)) {
			c.links.markSignInFailed(link.endpoint)
		}
		c.connectMu.Lock()
		attempt.link = link
		attempt.err = err
		attempt.callerCanceled = err != nil && !errors.As(err, &refusal) && ctx.Err() != nil
		c.connectionAttempt = nil
		close(attempt.done)
		c.connectMu.Unlock()
		return err
	}
}

func (c *IggyTcpClient) GetConnectionInfo() *iggcon.ConnectionInfo {
	return &iggcon.ConnectionInfo{Protocol: iggcon.Tcp, ServerAddress: c.links.address()}
}

// GetNoDelay reports whether TCP_NODELAY is set on new connections, which
// tests and callers can use to observe the parsed nodelay option before a
// connection exists to read it off.
func (c *IggyTcpClient) GetNoDelay() bool {
	// The client configuration does not change after construction, so this
	// reads the field directly, like the dial path does.
	return c.config.noDelay
}

// GetHeartbeatInterval reports the pacing of the managed heartbeat task on
// ready replica links, which tests and callers can use to observe the
// parsed heartbeat_interval option before a connection exists.
func (c *IggyTcpClient) GetHeartbeatInterval() time.Duration {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.config.heartbeatInterval
}

// GetClientRack reports the rack or zone of the client, empty for none.
func (c *IggyTcpClient) GetClientRack() string {
	return c.config.clientRack
}

// ConfigErr is the ierror.ErrInvalidConfiguration that Connect returns for the
// options of the client, and nil for options that it accepts. A caller that
// creates the client can refuse them before it connects.
func (c *IggyTcpClient) ConfigErr() error {
	if c.config.maxPendingOperations <= 0 || c.config.maxPendingBytes <= 0 {
		return ierror.ErrInvalidConfiguration
	}
	// Only a client without the option has no rack, so a blank one is a
	// mistake that would otherwise read every partition from its primary.
	if c.config.clientRackSet && strings.TrimSpace(c.config.clientRack) == "" {
		return fmt.Errorf("%w: the client rack is empty", ierror.ErrInvalidConfiguration)
	}
	return nil
}

// ResolveOperation replays the retained bytes under their original identity.
// A committed business rejection is returned unchanged and releases the lane.
// For an operation that is no longer retained, it returns what a replay proved.
// An unknown committing fetch returns FetchProgressUncertain without I/O, and its
// recovery ID is local ownership, not a replayable server receipt.
func (c *IggyTcpClient) ResolveOperation(ctx context.Context, operationID uint64) error {
	if ctx == nil {
		return ierror.ErrNilContext
	}
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	ticket, err := c.operations.resume(ctx, operationID)
	if errors.Is(err, ierror.ErrOperationNotRetained) {
		return c.operations.recordedOutcome(operationID)
	}
	if err != nil {
		return err
	}
	_, err = c.driveRetained(ctx, ticket)
	return err
}

// AbandonOperation releases local recovery ownership without proving non-execution.
// A running ResolveOperation keeps the lane and the outcome that it proves.
func (c *IggyTcpClient) AbandonOperation(ctx context.Context, operationID uint64) error {
	if ctx == nil {
		return ierror.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.operations.abandon(operationID)
}

func (c *IggyTcpClient) Disconnect() error {
	c.mtx.Lock()
	c.resetSessionLocked(false)
	if c.testHookDisconnectReset != nil {
		c.testHookDisconnectReset()
	}
	// Forget credentials and detach links in the same critical section as the
	// reset, so a concurrent Connect or LoginUser cannot observe an unbound
	// session with remembered credentials or stale replica slots.
	c.rememberedLogin = AutoLogin{}
	c.loggedOut = c.autoLoginBlocked
	stopped := c.links.detach()
	c.mtx.Unlock()
	stopped(true)
	c.connectMu.Lock()
	attempt := c.connectionAttempt
	c.connectMu.Unlock()
	if attempt != nil {
		<-attempt.done
	}
	return nil
}

// Close ends the client. A fetch with auto-commit is never cancelled,
// because a cancel after its read drops what it stored, so Close waits for
// the reply of each one in flight before it closes the links.
func (c *IggyTcpClient) Close() error {
	c.mtx.Lock()
	c.closeOnce.Do(func() {
		c.isClosed.Store(true)
		c.closeCancel()
		close(c.closed)
	})
	c.mtx.Unlock()
	c.commits.Wait()
	return errors.Join(c.Disconnect(), c.operations.unresolvedFetch())
}

type closeBoundKey struct{ client *IggyTcpClient }

type closeBoundCtx struct {
	context.Context
	client *IggyTcpClient
	caller context.Context
}

func (b *closeBoundCtx) Value(key any) any {
	if key == (closeBoundKey{b.client}) {
		return b
	}
	return b.Context.Value(key)
}

// closeBoundContext derives a context from ctx that also cancels as soon as
// Close starts, for work that runs before a committing request is sent. It
// reuses an existing bound context for the same client and skips allocation
// when ctx or Close is already done.
func (c *IggyTcpClient) closeBoundContext(ctx context.Context) (context.Context, context.Context, context.CancelFunc) {
	if existing, ok := ctx.Value(closeBoundKey{c}).(*closeBoundCtx); ok {
		return ctx, existing.caller, func() {}
	}
	if ctx.Err() != nil {
		return ctx, ctx, func() {}
	}
	if c.closeCtx.Err() != nil {
		return c.closeCtx, ctx, func() {}
	}
	derived, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.closeCtx, cancel)
	return &closeBoundCtx{Context: derived, client: c, caller: ctx}, ctx, func() { stop(); cancel() }
}

// beginCommit registers a committing request before Close can start waiting,
// then releases the lock so the sender can wait its turn on the link.
func (c *IggyTcpClient) beginCommit(ctx context.Context, link *tcpLink) error {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	select {
	case <-c.closed:
		return ierror.ErrClientShutdown
	default:
	}
	if ctx.Err() != nil || !linkReady(link) {
		return ierror.ErrTransientNotAccepted
	}
	c.commits.Add(1)
	return nil
}

func (c *IggyTcpClient) pause(ctx context.Context, interval time.Duration) error {
	return c.pauseUntil(ctx, interval, nil)
}

// pauseUntil is pause that also ends once wake closes.
func (c *IggyTcpClient) pauseUntil(ctx context.Context, interval time.Duration, wake <-chan struct{}) error {
	if c.testHookPause != nil {
		interval = c.testHookPause(interval)
	}
	if interval <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		return ierror.ErrClientShutdown
	case <-timer.C:
		return nil
	case <-wake:
		return nil
	}
}

func isTLSConfigFault(err error) bool {
	var certificateError *tls.CertificateVerificationError
	return errors.Is(err, ierror.ErrInvalidTlsCertificatePath) || errors.Is(err, ierror.ErrInvalidTlsCertificate) || errors.Is(err, ierror.ErrInvalidTlsDomain) || errors.As(err, &certificateError)
}

func (c *IggyTcpClient) dialCandidate(ctx context.Context, address string) (net.Conn, error) {
	c.logger.Info("Iggy client is connecting to server...", slog.String("server_address", address))
	ctx, cancel := context.WithTimeout(ctx, failoverDialTimeout)
	defer cancel()

	var tlsConfiguration *tls.Config
	if c.config.tlsEnabled {
		var err error
		tlsConfiguration, err = c.createTLSConfig(address)
		if err != nil {
			return nil, err
		}
	}
	connection, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		c.logger.Error("Failed to establish TCP connection to the server", slog.Any("error", err))
		return nil, ierror.ErrCannotEstablishConnection
	}

	tc := connection.(*net.TCPConn)
	if err := tc.SetNoDelay(c.config.noDelay); err != nil {
		c.logger.Error("Failed to set the nodelay option on the client, continuing...", slog.Any("error", err))
	}

	established := connection
	if c.config.tlsEnabled {

		tlsConn := tls.Client(connection, tlsConfiguration)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			c.logger.Error("Failed to establish a TLS connection to the server", slog.Any("error", err))
			_ = connection.Close()
			return nil, fmt.Errorf("TLS handshake failed: %w", err)
		}
		established = tlsConn
	}

	return established, nil
}

func (c *IggyTcpClient) createTLSConfig(address string) (*tls.Config, error) {
	tlsConfig := &tls.Config{
		InsecureSkipVerify: !c.config.tls.tlsValidateCertificate,
	}

	serverName := c.config.tls.tlsDomain
	if serverName == "" {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			host = address
		}
		serverName = host
	}

	if serverName == "" {
		c.logger.Error("Failed to create a server name from the domain.", slog.Any("error", ierror.ErrInvalidTlsDomain))
		return nil, ierror.ErrInvalidTlsDomain
	}
	tlsConfig.ServerName = serverName

	if c.config.tls.tlsCAFile != "" {
		caCert, err := os.ReadFile(c.config.tls.tlsCAFile)
		if err != nil {
			c.logger.Error("Failed to read the CA file", slog.String("certificate_path", c.config.tls.tlsCAFile), slog.Any("error", err))
			return nil, ierror.ErrInvalidTlsCertificatePath
		}

		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			c.logger.Error(
				"Failed to parse the CA certificate.",
				slog.String("certificate_path", c.config.tls.tlsCAFile),
			)
			return nil, ierror.ErrInvalidTlsCertificate
		}

		tlsConfig.RootCAs = caCertPool
	}

	return tlsConfig, nil
}
