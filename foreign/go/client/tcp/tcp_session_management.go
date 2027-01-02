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
	"fmt"
	"log/slog"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
)

const consumerSessionSize = 32

type consumerSession struct {
	client    vsr.ClientID
	session   uint64
	watermark uint64
}

func (s consumerSession) bytes() []byte {
	body := make([]byte, consumerSessionSize)
	binary.LittleEndian.PutUint64(body, s.client.Lo)
	binary.LittleEndian.PutUint64(body[8:], s.client.Hi)
	binary.LittleEndian.PutUint64(body[16:], s.session)
	binary.LittleEndian.PutUint64(body[24:], s.watermark)
	return body
}

func (c *IggyTcpClient) LoginUser(ctx context.Context, username string, password string) (*iggcon.IdentityInfo, error) {
	return c.register(ctx, command.LoginRegisterCode, NewUsernamePasswordCredentials(username, password))
}

func (c *IggyTcpClient) LoginWithPersonalAccessToken(ctx context.Context, token string) (*iggcon.IdentityInfo, error) {
	return c.register(ctx, command.LoginRegisterWithPATCode, NewPersonalAccessTokenCredentials(token))
}

func (c *IggyTcpClient) acquireSignIn(ctx context.Context) error {
	if ctx == nil {
		return ierror.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case c.registerGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		return ierror.ErrClientShutdown
	}
}

func (c *IggyTcpClient) register(ctx context.Context, code command.Code, credentials Credentials) (identity *iggcon.IdentityInfo, err error) {
	// Even an invalid or cancelled explicit attempt leaves the previous owner.
	c.mtx.Lock()
	select {
	case <-c.closed:
		c.mtx.Unlock()
		return nil, ierror.ErrClientShutdown
	default:
	}
	c.endRecoveryLocked()
	c.endSignInEpochLocked(nil)
	epoch := c.epoch.Load()
	c.autoLoginBlocked = true
	c.rememberedLogin = AutoLogin{}
	c.loggedOut = true
	c.invalidateSessionLocked()
	var stopped func(bool)
	if len(c.registerGate) != 0 {
		c.session.Reset()
		stopped = c.links.detach()
	}
	c.mtx.Unlock()
	if stopped != nil {
		stopped(false)
	}
	callerCtx := ctx
	hasGate := false
	var signInLink *tcpLink
	defer func() {
		if err != nil {
			if ended := epoch.err(); ended != nil {
				err = ended
			} else if callerCtx != nil && callerCtx.Err() != nil && unanswered(err) {
				err = callerCtx.Err()
			} else if callerCtx != nil && callerCtx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) ||
				errors.Is(err, ierror.ErrTransientNotCommitted) && errors.Is(ctx.Err(), context.DeadlineExceeded)) {
				err = ierror.ErrTransientNotAccepted
			}
			if signInLink != nil && !epoch.over() && !errors.Is(err, context.Canceled) && !credentialRefused(err) {
				c.links.markSignInFailed(signInLink.endpoint)
			}
			c.mtx.Lock()
			var stopped func(bool)
			if c.epoch.Load() == epoch {
				c.session.Reset()
				c.invalidateSessionLocked()
				c.rememberedLogin = AutoLogin{}
				c.loggedOut = true
				stopped = c.links.detach()
			}
			c.mtx.Unlock()
			if stopped != nil {
				stopped(false)
			}
		}
		if hasGate {
			<-c.registerGate
		}
	}()
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	ctx, cancel := c.signInContext(ctx, epoch)
	defer cancel()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	secret := vsr.NewBindSecret()
	var body []byte
	if code == command.LoginRegisterWithPATCode {
		body, err = vsr.SerializeLoginRegisterWithToken(credentials.personalAccessToken, iggcon.Version, secret)
	} else {
		body, err = vsr.SerializeLoginRegister(credentials.username, credentials.password, iggcon.Version, secret)
	}
	if err != nil {
		return nil, err
	}
	if err = c.acquireSignIn(ctx); err != nil {
		return nil, err
	}
	hasGate = true
	if err = epoch.err(); err != nil {
		return nil, err
	}
	link := c.links.any()
	if link == nil {
		link, err = c.links.connect(ctx)
		if err != nil {
			return nil, err
		}
	}
	c.mtx.Lock()
	bound := c.session.Bound()
	c.mtx.Unlock()
	if bound {
		logoutTimeout := failoverDialTimeout
		if deadline, ok := ctx.Deadline(); ok {
			if half := time.Until(deadline) / 2; half < logoutTimeout {
				logoutTimeout = max(half, 10*time.Millisecond)
			}
		}
		c.logoutBoundSession(ctx, link, logoutTimeout)
		c.mtx.Lock()
		if err = epoch.err(); err == nil {
			err = ctx.Err()
		}
		var stopped func(bool)
		if err == nil {
			c.session.Reset()
			c.invalidateSessionLocked()
			stopped = c.links.detach()
		}
		c.mtx.Unlock()
		if stopped != nil {
			stopped(false)
		}
		if err != nil {
			return nil, err
		}
		link, err = c.links.connect(ctx)
		if err != nil {
			return nil, err
		}
	}
	signInLink = link
	identity, err = c.signIn(ctx, link, uint32(code), body, secret, credentials, false)
	if err != nil {
		var refusal *signInRefusal
		var postBind *postBindFailure
		if errors.As(err, &refusal) {
			err = refusal.err
		} else if errors.As(err, &postBind) {
			err = postBind.err
		}
		return nil, err
	}
	if err = c.refreshRoster(ctx, link); err != nil {
		return nil, err
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	select {
	case <-c.closed:
		return nil, ierror.ErrClientShutdown
	default:
	}
	if err = epoch.err(); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	c.autoLoginBlocked = false
	c.links.clearSignInFailed()
	c.links.startHeartbeat()
	return identity, nil
}

// Registration waits follow their caller owner, including an initial Connect.
func (c *IggyTcpClient) signInContext(ctx context.Context, epoch *signInEpoch) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, responseReadTimeout)
	stop := context.AfterFunc(epoch.ctx, cancel)
	return context.WithValue(ctx, operationScope{c}, epoch), func() { stop(); cancel() }
}

func (c *IggyTcpClient) signIn(ctx context.Context, link *tcpLink, code uint32, body []byte, secret [vsr.BindSecretBytes]byte, credentials Credentials, automatic bool) (*iggcon.IdentityInfo, error) {
	frame := append(reserveHeader(nil), body...)
	epoch := c.callEpoch(ctx)
	c.mtx.Lock()
	if err := epoch.err(); err != nil {
		c.mtx.Unlock()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		c.mtx.Unlock()
		return nil, err
	}
	c.invalidateSessionLocked()
	err := vsr.StampRequestHeader(c.session, code, frame)
	fence := c.sessionFence
	c.mtx.Unlock()
	if err != nil {
		return nil, err
	}
	request := newOperationFrame(frame, nil)
	defer request.release()
	for {
		reply, sent := link.exchange(ctx, request)
		if reply.err != nil {
			if !sent {
				return nil, ierror.ErrTransientNotAccepted
			}
			var eviction *vsr.EvictionError
			if errors.As(reply.err, &eviction) {
				return nil, &signInRefusal{err: reply.err}
			}
			return nil, reply.err
		}
		outcome, decodeErr := vsr.DecodeReplyFor((*[vsr.HeaderSize]byte)(frame), &reply.header, reply.body)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if errors.Is(outcome.Err, ierror.ErrTransientNotCommitted) || errors.Is(outcome.Err, ierror.ErrTransientNotAccepted) || errors.Is(outcome.Err, ierror.ErrNotPrimary) {
			if err := c.pause(ctx, replayInterval); err != nil {
				return nil, err
			}
			continue
		}
		if outcome.Err != nil {
			return nil, &signInRefusal{err: outcome.Err}
		}
		registered, err := vsr.DecodeLoginRegister(outcome.Body)
		if err != nil {
			return nil, err
		}
		c.mtx.Lock()
		if c.sessionFence != fence || epoch.over() {
			c.mtx.Unlock()
			return nil, ierror.ErrUnauthenticated
		}
		if err = ctx.Err(); err != nil {
			c.mtx.Unlock()
			return nil, err
		}
		if automatic {
			// A committed password change may have updated this same owner
			// while its Register was in flight.
			credentials, _ = c.signInCredentialsLocked()
		}
		err = c.session.Bind(registered.Session)
		if err == nil {
			c.session.SetBindSecret(secret)
			c.sessionUserID = registered.UserID
			c.sessionProtocol = vsr.ServerProtocol(registered.ServerProtocolVersion)
			c.rememberedLogin = NewAutoLogin(credentials)
			c.loggedOut = false
			c.observeMetadata(&reply.header)
		}
		c.mtx.Unlock()
		if err != nil {
			return nil, err
		}
		if registered.ServerProtocolVersion >= vsr.PlacementStatusProtocol {
			if err := c.bindLink(ctx, link); err != nil {
				return nil, c.resetPostBind(epoch, fence, link, err)
			}
		} else {
			link.bindProtocol(fence, vsr.ProtocolVersionMin)
		}
		return &iggcon.IdentityInfo{UserId: registered.UserID}, nil
	}
}

func (c *IggyTcpClient) establishSession(ctx context.Context, link *tcpLink) error {
	if err := c.acquireSignIn(ctx); err != nil {
		return err
	}
	defer func() { <-c.registerGate }()
	epoch := c.callEpoch(ctx)
	c.mtx.Lock()
	if err := epoch.err(); err != nil {
		c.mtx.Unlock()
		return err
	}
	bound := c.session.Bound()
	fence := c.sessionFence
	blocked := c.loggedOut || c.autoLoginBlocked || c.logoutInFlight > 0
	recovering := c.recovery != nil && c.recovery.Err() == nil
	c.mtx.Unlock()
	if !linkReady(link) {
		return ierror.ErrNotConnected
	}
	if blocked {
		return nil
	}
	newlyBound := false
	boundFence := fence
	if bound {
		if !link.isBound(fence) {
			if err := c.bindLink(ctx, link); err != nil {
				if isSessionError(err) {
					return c.resetPostBind(epoch, fence, link, err)
				}
				return err
			}
		}
	} else {
		for {
			credentials, enabled := c.signInCredentials()
			if !enabled {
				return nil
			}
			secret := vsr.NewBindSecret()
			var body []byte
			var err error
			code := command.LoginRegisterCode
			if credentials.personalAccessToken != "" {
				code = command.LoginRegisterWithPATCode
				body, err = vsr.SerializeLoginRegisterWithToken(credentials.personalAccessToken, iggcon.Version, secret)
			} else {
				body, err = vsr.SerializeLoginRegister(credentials.username, credentials.password, iggcon.Version, secret)
			}
			if err != nil {
				return err
			}
			if _, err = c.signIn(ctx, link, uint32(code), body, secret, credentials, true); err == nil {
				newlyBound = true
				c.mtx.Lock()
				boundFence = c.sessionFence
				c.mtx.Unlock()
				break
			}
			var postBind *postBindFailure
			if errors.As(err, &postBind) {
				return err
			}
			var refusal *signInRefusal
			if errors.As(err, &refusal) {
				err = refusal.err
				retry, refused := c.endRefusedSignIn(epoch, credentials, err)
				if retry {
					link.close(err)
					link, err = c.links.connect(ctx)
					if err != nil {
						return err
					}
					continue
				}
				if refused {
					// Connect returns its own refusal, also when it ended the epoch.
					link.close(err)
					return refusal
				}
			}
			link.close(err)
			return err
		}
	}
	if err := c.refreshRoster(ctx, link); err != nil {
		if newlyBound && (recovering || isSessionError(err) || unanswered(err) || !linkReady(link) || ctx.Err() != nil) {
			return c.resetPostBind(epoch, boundFence, link, err)
		}
		return err
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if err := epoch.err(); err != nil {
		return err
	}
	c.links.startHeartbeat()
	return nil
}

func (c *IggyTcpClient) bindLink(ctx context.Context, link *tcpLink) error {
	if fence := c.sessionFenceAtomic.Load(); fence != 0 && link.boundFenceAtomic.Load() == fence && c.session.Bound() {
		return nil
	}
	select {
	case link.bindGate <- struct{}{}:
	case <-ctx.Done():
		return ierror.ErrTransientNotAccepted
	case <-link.closed:
		return ierror.ErrTransientNotAccepted
	}
	defer func() { <-link.bindGate }()
	c.mtx.Lock()
	if !c.session.Bound() {
		c.mtx.Unlock()
		return ierror.ErrUnauthenticated
	}
	identity := consumerSession{client: c.session.ClientID(), session: c.session.SessionID(), watermark: c.metadataWatermark.Load()}
	secret := c.session.BindSecret()
	fence := c.sessionFence
	protocol := max(c.sessionProtocol, vsr.ProtocolVersionMin)
	c.mtx.Unlock()
	if link.isBound(fence) {
		return nil
	}
	var refused uint32
	probe := true
	for {
		body, err := vsr.SerializeBindSessionAt(identity.bytes(), iggcon.Version, secret, protocol)
		if err != nil {
			return err
		}
		response, err := c.readOnLink(ctx, link, command.BindSessionCode, body, nil)
		if errors.Is(err, ierror.ErrIncompatibleProtocolVersion) && protocol != vsr.ProtocolVersionMin && refused == 0 {
			refused = protocol
			protocol = vsr.ProtocolVersionMin
			probe = true
			if !linkReady(link) {
				return ierror.ErrTransientNotAccepted
			}
			continue
		}
		if errors.Is(err, ierror.ErrTransientNotAccepted) || errors.Is(err, ierror.ErrNotPrimary) {
			if !linkReady(link) {
				return err
			}
			if err = c.pause(ctx, reconnectDelay(replayInterval, 0)); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		bound, err := vsr.DecodeLoginRegister(response)
		if err != nil {
			return err
		}
		c.mtx.Lock()
		current := c.sessionFence == fence
		valid := c.session.ClientID() == identity.client && c.session.SessionID() == identity.session && bound.Session == identity.session
		c.mtx.Unlock()
		// A session change during the bind ends the call like one during any
		// other exchange, so a recovery can restart it.
		if !current {
			return ierror.ErrUnauthenticated
		}
		if !valid {
			return ierror.ErrSessionMismatch
		}
		negotiated := vsr.ServerProtocol(bound.ServerProtocolVersion)
		if probe && negotiated != protocol && negotiated != refused {
			probe = false
			protocol = negotiated
			continue
		}
		link.bindProtocol(fence, protocol)
		return nil
	}
}

// resetSession ends the session for a logout or disconnect of the caller.
func (c *IggyTcpClient) resetSession(forget bool) *signInEpoch {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	c.resetSessionLocked(forget)
	return c.epoch.Load()
}

func (c *IggyTcpClient) resetSessionLocked(forget bool) {
	c.links.stopHeartbeat()
	c.endRecoveryLocked()
	c.endSignInEpochLocked(nil)
	c.session.Reset()
	c.invalidateSessionLocked()
	if forget {
		c.rememberedLogin = AutoLogin{}
		c.loggedOut = true
	}
}

func (c *IggyTcpClient) invalidateSessionLocked() {
	c.sessionFence++
	c.sessionFenceAtomic.Store(c.sessionFence)
	c.sessionProtocol = vsr.ProtocolVersionMin
	c.operations.reset()
	c.polls.reset()
	c.groups.clear()
	c.topics.clearCounts()
}

// signInEpoch lasts from one sign-in, logout or disconnect of the caller, or
// one refusal of the credentials of an automatic sign-in, to the next. A call keeps its
// starting epoch, so only the SDK's own recovery continues it, and no call goes out
// under a later sign-in. The client replaces its epoch only under mtx, and a
// call reads it without the lock as it starts.
type signInEpoch struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	ended  <-chan struct{}
}

func newSignInEpoch() *signInEpoch {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &signInEpoch{ctx: ctx, cancel: cancel, ended: ctx.Done()}
}

func (e *signInEpoch) over() bool { return e.err() != nil }

func (e *signInEpoch) err() error {
	// Cause alone can miss the cause of an epoch that ends during the call, and
	// then returns the plain context.Canceled.
	if e.ctx.Err() == nil {
		return nil
	}
	return context.Cause(e.ctx)
}

// endSignInEpochLocked also cancels registration waits of the old owner.
func (c *IggyTcpClient) endSignInEpochLocked(cause error) {
	c.logoutInFlight = 0
	epoch := c.epoch.Swap(newSignInEpoch())
	var failure error = ierror.ErrUnauthenticated
	if cause != nil {
		failure = fmt.Errorf("%w: %w", ierror.ErrUnauthenticated, cause)
	}
	epoch.cancel(failure)
}

// endRecoveryLocked stops the automatic sign-in that follows a session loss.
func (c *IggyTcpClient) endRecoveryLocked() {
	if c.recoveryCancel != nil {
		c.recoveryCancel()
		c.recovery, c.recoveryCancel = nil, nil
	}
}

func (c *IggyTcpClient) recoverSession(expected uint64) {
	c.mtx.Lock()
	if c.sessionFence != expected || !c.session.Bound() {
		c.mtx.Unlock()
		return
	}
	c.session.Reset()
	c.invalidateSessionLocked()
	stopped := c.links.detach()
	if c.logoutInFlight == 0 {
		c.startRecoveryLocked()
	}
	c.mtx.Unlock()
	stopped(false)
}

func (c *IggyTcpClient) startRecoveryLocked() {
	c.endRecoveryLocked()
	ctx, cancel := context.WithCancel(context.Background())
	c.recovery, c.recoveryCancel = ctx, cancel
	go func() {
		defer cancel()
		c.connectMu.Lock()
		attempt := c.connectionAttempt
		c.connectMu.Unlock()
		if attempt != nil {
			select {
			case <-attempt.done:
			case <-ctx.Done():
				return
			}
		}
		// The session loss stopped every link and the heartbeat, so only
		// this task brings the client back. A sign-in that the server never
		// answered, or refused for a reason other than its credentials, goes
		// again, until a session, a refusal of the credentials, a sign-in by
		// the caller or a disconnect ends the recovery.
		for retry := uint32(0); ; retry++ {
			signInCtx, endSignIn := context.WithTimeout(ctx, responseReadTimeout)
			err := c.connect(signInCtx)
			endSignIn()
			var refusal *signInRefusal
			var postBind *postBindFailure
			owed := unanswered(err) ||
				errors.As(err, &refusal) && !credentialRefused(refusal.err) ||
				errors.As(err, &postBind) && (unanswered(postBind.err) || isSessionError(postBind.err))
			if err == nil || !c.config.reconnection.enabled || !owed ||
				c.pause(ctx, reconnectDelay(c.config.reconnection.interval, retry)) != nil {
				return
			}
		}
	}()
}

// postBindFailure wraps an error from bindLink or refreshRoster after
// session.Bind succeeded. The tentative session has already been reset so
// automatic recovery keeps the session owed while Connect returns the cause.
type postBindFailure struct{ err error }

func (e *postBindFailure) Error() string { return e.err.Error() }
func (e *postBindFailure) Unwrap() error { return e.err }

func (c *IggyTcpClient) resetPostBind(epoch *signInEpoch, fence uint64, link *tcpLink, err error) error {
	c.mtx.Lock()
	sameOwner := c.epoch.Load() == epoch && c.sessionFence == fence
	var stopped func(bool)
	if sameOwner {
		c.session.Reset()
		c.invalidateSessionLocked()
		stopped = c.links.detach()
	}
	c.mtx.Unlock()
	if stopped != nil {
		stopped(false)
	} else if link != nil {
		link.close(err)
	}
	if !sameOwner {
		if ended := epoch.err(); ended != nil {
			return ended
		}
		return err
	}
	return &postBindFailure{err: err}
}

// signInRefusal wraps the refusal of a sign-in by the server, an eviction or a
// status. It tells the refusal apart from the local errors of signIn, such as
// the 40 of a sign-in that a newer one overtook.
type signInRefusal struct{ err error }

func (r *signInRefusal) Error() string { return r.err.Error() }
func (r *signInRefusal) Unwrap() error { return r.err }

// endRefusedSignIn retries only credentials updated by this same owner.
// A refusal of its current credentials ends the epoch and blocks fallback until
// an explicit login. Any other refusal keeps the epoch, so the session stays
// owed. refused reports whether the refusal answers the current epoch. It is
// false when a newer owner ended the epoch first.
func (c *IggyTcpClient) endRefusedSignIn(epoch *signInEpoch, attempted Credentials, refusal error) (retry, refused bool) {
	c.logger.Error("The server refused the automatic sign-in", slog.Any("error", refusal))
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.epoch.Load() != epoch {
		return false, false
	}
	if !credentialRefused(refusal) {
		return false, true
	}
	current, enabled := c.signInCredentialsLocked()
	if enabled && current != attempted {
		return true, false
	}
	c.rememberedLogin = AutoLogin{}
	c.autoLoginBlocked = true
	c.loggedOut = true
	c.endSignInEpochLocked(refusal)
	return false, true
}

func credentialRefused(refusal error) bool {
	return errors.Is(refusal, ierror.ErrInvalidCredentials) || errors.Is(refusal, ierror.ErrInvalidUsername) ||
		errors.Is(refusal, ierror.ErrInvalidPassword) || errors.Is(refusal, ierror.ErrUnauthenticated) ||
		errors.Is(refusal, ierror.ErrUserInactive) || errors.Is(refusal, ierror.ErrInvalidPersonalAccessToken) ||
		errors.Is(refusal, ierror.ErrPersonalAccessTokenExpired) || errors.Is(refusal, ierror.ErrInvalidFormat)
}

// unanswered reports whether a sign-in failed before the server answered it,
// so trying it again can succeed.
func unanswered(err error) bool {
	return retryBeforeAdmission(err) || errors.Is(err, ierror.ErrCannotEstablishConnection) || errors.Is(err, context.DeadlineExceeded)
}

// logoutBoundSession attempts to log out the currently bound session before a
// re-login replaces it. It tries the metadata primary first and then other
// ready links within budget so a view change or silent node does not leave the
// old session alive unnecessarily.
func (c *IggyTcpClient) logoutBoundSession(ctx context.Context, preferred *tcpLink, budget time.Duration) {
	candidates := make([]*tcpLink, 0, 4)
	addCandidate := func(candidate *tcpLink) {
		if candidate == nil {
			return
		}
		for _, existing := range candidates {
			if existing == candidate {
				return
			}
		}
		candidates = append(candidates, candidate)
	}
	addCandidate(c.links.metadata())
	addCandidate(preferred)
	for _, peer := range c.links.rosterCandidates(nil) {
		addCandidate(peer)
	}
	if len(candidates) == 0 {
		return
	}
	deadline := time.Now().Add(budget)
	for idx, candidate := range candidates {
		remaining := time.Until(deadline)
		if remaining <= 0 || ctx.Err() != nil {
			return
		}
		share := remaining / time.Duration(len(candidates)-idx)
		if share < 10*time.Millisecond {
			share = remaining
		}
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, share)
		if candidate != preferred {
			if bindErr := c.bindLink(attemptCtx, candidate); bindErr != nil {
				timedOut := ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
				cancelAttempt()
				if timedOut {
					c.links.markSignInFailed(candidate.endpoint)
				}
				if errors.Is(bindErr, ierror.ErrUnauthenticated) {
					return
				}
				continue
			}
		}
		_, logoutErr := c.readOnLink(attemptCtx, candidate, command.LogoutUserCode, nil, nil)
		timedOut := logoutErr != nil && ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancelAttempt()
		if timedOut {
			c.links.markSignInFailed(candidate.endpoint)
		}
		if logoutErr == nil || errors.Is(logoutErr, ierror.ErrUnauthenticated) || !retryBeforeAdmission(logoutErr) {
			return
		}
	}
}

func (c *IggyTcpClient) LogoutUser(ctx context.Context) error {
	if ctx == nil {
		return ierror.ErrNilContext
	}
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	epoch := c.callEpoch(ctx)
	c.mtx.Lock()
	if err := epoch.err(); err != nil {
		c.mtx.Unlock()
		return err
	}
	if err := ctx.Err(); err != nil {
		c.mtx.Unlock()
		return err
	}
	marked := false
	if c.epoch.Load() == epoch && (c.session.Bound() || c.recovery != nil || c.logoutInFlight > 0) {
		c.logoutInFlight++
		c.endRecoveryLocked()
		marked = true
	}
	c.mtx.Unlock()
	_, committed, err := c.doWithOutcome(ctx, &command.LogoutUser{})
	if err == nil {
		c.finishLogout(epoch)
		return nil
	}
	// ErrUnauthenticated arrives here either from a committed server reply or
	// as a local stamp refusal when LogoutUser ended automatic recovery on an
	// already-unbound session. In both cases no server session remains bound.
	if errors.Is(err, ierror.ErrUnauthenticated) {
		if marked {
			c.mtx.Lock()
			sameEpoch := c.epoch.Load() == epoch
			c.mtx.Unlock()
			if sameEpoch {
				c.finishLogout(epoch)
				return nil
			}
		}
		return err
	}
	var uncertain ierror.OperationUncertain
	if committed || errors.Is(err, ierror.ErrTransientNotCommitted) || errors.As(err, &uncertain) {
		c.finishLogout(epoch)
		return err
	}
	// The logout never committed and is not uncertain (for example
	// ErrTransientNotAccepted, ErrLifecycleBusy, ErrFreeSpaceReserveReached,
	// ErrNotConnected, ErrClientShutdown, LaneBlocked, or a context error),
	// so keep the sign-in and restore automatic recovery if needed.
	if marked {
		c.mtx.Lock()
		if c.epoch.Load() == epoch && c.logoutInFlight > 0 {
			c.logoutInFlight--
			if c.logoutInFlight == 0 && !c.session.Bound() && !c.loggedOut && c.closeCtx.Err() == nil {
				c.startRecoveryLocked()
			}
		}
		c.mtx.Unlock()
	}
	return err
}

func (c *IggyTcpClient) finishLogout(epoch *signInEpoch) {
	c.mtx.Lock()
	if c.epoch.Load() != epoch {
		c.mtx.Unlock()
		return
	}
	c.resetSessionLocked(true)
	stopped := c.links.detach()
	c.mtx.Unlock()
	stopped(true)
}

// signInCredentials are the last sign-in, else the configured AutoLogin. A
// client recovers as whoever it last signed in as, so its calls never
// continue as another user.
func (c *IggyTcpClient) signInCredentials() (Credentials, bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.signInCredentialsLocked()
}

func (c *IggyTcpClient) signInCredentialsLocked() (Credentials, bool) {
	if c.autoLoginBlocked {
		return Credentials{}, false
	}
	if c.rememberedLogin.enabled {
		return c.rememberedLogin.credentials, true
	}
	return c.config.autoLogin.credentials, c.config.autoLogin.enabled
}
func (c *IggyTcpClient) forgetLogin() { c.mtx.Lock(); c.rememberedLogin = AutoLogin{}; c.mtx.Unlock() }
