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
	"errors"
	"fmt"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
)

type completedResultError struct{ err error }

func (e *completedResultError) Error() string { return e.err.Error() }
func (e *completedResultError) Unwrap() error { return e.err }

// drive runs the request of frame and returns the body of its reply. Each
// attempt sends a copy of frame, so the caller can reuse its bytes once drive
// returns. The operation keeps query as it is, also when it stays retained, so
// the caller must not write to query afterwards.
func (c *IggyTcpClient) drive(ctx context.Context, code command.Code, query, frame []byte, exact *iggcon.PartitionContext, replica *uint8) ([]byte, error) {
	return c.driveWithProtocol(ctx, code, query, frame, exact, replica, nil)
}

func (c *IggyTcpClient) driveWithProtocol(ctx context.Context, code command.Code, query, frame []byte, exact *iggcon.PartitionContext, replica *uint8, replyProtocol *uint32) ([]byte, error) {
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	epoch := c.callEpoch(ctx)
	_, mutation := vsr.ReplicatedOperation(uint32(code))
	progress := isProgressPoll(code, frame[vsr.HeaderSize:])
	// Offset calls queue with the progress polls of their partition, so an
	// offset read does not overtake a poll that moves the offset.
	progressLane := progress || code == command.GetOffsetCode || changesProgress(code)
	// A plain read reports a context that is done before its first attempt.
	// Later, also when a session recovery restarts the call, it ends with 58.
	if err := ctx.Err(); err != nil && !mutation && !progress {
		return nil, err
	}
	budget := newDeferredBudget(ctx, code, frame)
	// A poll or fetch that stores its offset blocks the progress of its
	// partitions until the caller abandons it when its outcome is unknown.
	committing := storesOnRead(code, frame[vsr.HeaderSize:])
	slotTaken := false
	defer func() {
		if slotTaken {
			<-c.deferred
		}
	}()
	historyRefreshed := false
	keptContext := exact
	// A zero context carries nothing, so it counts as none and takes the
	// context of the route. A fetch keeps a header without a history, since
	// each of its targets names its own.
	if exact != nil && *exact == (iggcon.PartitionContext{}) && fencedByHistory(code) {
		keptContext = nil
	}
	lifecycleDelay := replayInterval
	lookupDelay := replayInterval
	var ticket *laneTicket
	defer func() {
		if ticket != nil {
			ticket.finish(false)
		}
	}()
	for {
		if ctx.Err() != nil {
			return nil, ierror.ErrTransientNotAccepted
		}
		select {
		case <-c.closed:
			return nil, ierror.ErrClientShutdown
		default:
		}
		if err := c.waitForRecovery(ctx); err != nil {
			return nil, err
		}
		var route pollRoute
		var captured iggcon.PartitionContext
		if query != nil {
			var err error
			route, err = c.consumerRoute(ctx, query)
			if err != nil {
				if retryBeforeAdmission(err) {
					if err = c.pause(ctx, nextLookupBackoff(&lookupDelay)); err == nil {
						continue
					}
					return nil, ierror.ErrTransientNotAccepted
				}
				if c.sessionRecovers(ctx, err) {
					continue
				}
				return nil, err
			}
			captured = route.context
		} else {
			captured.MetadataOp = c.metadataWatermark.Load()
		}
		if keptContext != nil {
			if keptContext.Incarnation == 0 && fencedByHistory(code) {
				// A caller context without a history takes the incarnation of
				// the route, once, so every attempt names the same history. It
				// keeps its owner and op, so the owner check still applies.
				filled := *keptContext
				filled.Incarnation = route.context.Incarnation
				keptContext = &filled
			}
			captured = *keptContext
		} else if query != nil {
			saved := captured
			keptContext = &saved
		}
		// A route without a history is not ready yet. The next call looks it
		// up again.
		if captured.Incarnation == 0 && fencedByHistory(code) {
			c.polls.invalidate(route, false)
			return nil, ierror.ErrTransientNotAccepted
		}
		if ticket == nil && (mutation || progressLane) {
			key := laneKey{}
			if query != nil {
				key = laneKey{incarnation: captured.Incarnation, partition: route.key.partition}
			}
			var err error
			switch {
			case code == command.FetchMessagesCode:
				// Each target of a fetch carries its own incarnation.
				ticket, err = c.operations.enterLanes(ctx, fetchLanes(frame[vsr.HeaderSize:]))
			case code == command.GetOffsetCode:
				ticket, err = c.operations.enterLane(ctx, key.progressLane(), true)
			case progressLane:
				ticket, err = c.operations.enterProgress(ctx, key, mutation)
			default:
				ticket, err = c.operations.enter(ctx, key)
			}
			if err != nil {
				return nil, err
			}
		}
		// After the lanes, so that a poll queued behind a parked poll of its
		// partition leaves the slot to deferred calls of other partitions.
		if budget != nil && !slotTaken && ctx.Value(deferredSlotKey{}) == nil {
			select {
			case c.deferred <- struct{}{}:
				slotTaken = true
			case <-ctx.Done():
				return nil, ierror.ErrTransientNotAccepted
			case <-c.closed:
				return nil, ierror.ErrClientShutdown
			}
		}
		if mutation {
			if err := ticket.reserve(ctx, len(frame)); err != nil {
				if c.sessionRecovers(ctx, err) {
					continue
				}
				return nil, err
			}
		}
		if committing {
			if err := ticket.reserveFetch(); err != nil {
				return nil, err
			}
		}
		// The operation owns a copy of the frame, because each attempt stamps it
		// and a replay sends it again.
		owned := copyFrame(frame)
		frozen := owned.data
		c.mtx.Lock()
		fence := c.sessionFence
		err := epoch.err()
		if err == nil {
			if ticket != nil && !ticket.renew() {
				err = ierror.ErrUnauthenticated
			} else {
				err = vsr.StampRequestHeader(c.session, uint32(code), frozen)
			}
		}
		if err == nil {
			vsr.StampPartitionContext((*[vsr.HeaderSize]byte)(frozen), captured)
		}
		c.mtx.Unlock()
		if err != nil {
			// No operation took the copy.
			owned.release()
			if c.sessionRecovers(ctx, err) {
				if ticket != nil {
					ticket.releaseOperation()
				}
				continue
			}
			if ticket != nil {
				ticket.finish(false)
			}
			return nil, err
		}
		var operation *pendingOperation
		if ticket != nil {
			operation = ticket.freeze(code, query, owned)
		} else {
			operation = &pendingOperation{id: vsr.StampedRequestID(frozen), code: code, query: query, fence: fence, frame: owned, replica: replica}
		}
		operation.budget = budget
		operation.replyProtocol = replyProtocol
		operation.frame.uncancellable = committing
		if committing && !c.startCommit() {
			return nil, ierror.ErrClientShutdown
		}
		response, err := c.driveOperation(ctx, operation, ticket, false, mutation)
		if committing {
			c.commits.Done()
		}
		var completed *completedResultError
		if errors.As(err, &completed) {
			return nil, completed.err
		}
		if c.sessionRecovers(ctx, err) {
			continue
		}
		if errors.Is(err, ierror.ErrLifecycleBusy) {
			if waitErr := c.pause(ctx, lifecycleDelay); waitErr != nil {
				return nil, ierror.ErrLifecycleBusy
			}
			lifecycleDelay = min(lifecycleDelay*2, lifecycleRetryMaxInterval)
			continue
		}
		if errors.Is(err, ierror.ErrHistoryUnavailable) && code == command.SendMessagesCode && exact == nil && !historyRefreshed {
			ticket = nil
			historyRefreshed = true
			keptContext = nil
			continue
		}
		return response, err
	}
}

func (c *IggyTcpClient) driveRetained(ctx context.Context, ticket *laneTicket) ([]byte, error) {
	response, err := c.driveOperation(ctx, ticket.operation, ticket, true, true)
	var completed *completedResultError
	if errors.As(err, &completed) {
		err = completed.err
	}
	return response, err
}

func (c *IggyTcpClient) driveOperation(ctx context.Context, operation *pendingOperation, ticket *laneTicket, uncertain, mutation bool) (response []byte, err error) {
	retain := false
	rosterRefreshed := false
	var refreshedEpoch map[uint8]uint64
	notPrimarySeen := false
	lookupDelay := replayInterval
	progress := isProgressPoll(operation.code, operation.frame.data[vsr.HeaderSize:])
	committing := storesOnRead(operation.code, operation.frame.data[vsr.HeaderSize:])
	possiblySent := false
	defer func() {
		if committing && possiblySent && err != nil {
			err = ticket.retainFetch(ticket.fetch.keys)
		}
		if ticket == nil {
			operation.frame.release()
			return
		}
		// A replay returns nil or a completed result only with a committed proof.
		var completed *completedResultError
		switch {
		// The call keeps its lane to start a new operation. Unauthenticated
		// ends only a call that cannot have changed server state, and it can
		// restart under the session that replaces the lost one.
		case !uncertain && (errors.Is(err, ierror.ErrLifecycleBusy) || errors.Is(err, ierror.ErrUnauthenticated)):
			ticket.releaseOperation()
		case err == nil:
			ticket.prove(nil)
		case errors.As(err, &completed):
			ticket.prove(completed.err)
			// Only after the proof: the reset releases the operation, so a
			// concurrent resolver that misses it must find its outcome recorded.
			if isSessionError(completed.err) {
				c.recoverSession(operation.fence)
			}
		default:
			ticket.finish(retain)
		}
	}()
	finishUncertain := func() error { retain = mutation; return ierror.OperationUncertain{OperationID: operation.id} }
	sessionChanged := func(sent bool) error {
		if progress && sent {
			return ierror.ErrTransientNotCommitted
		}
		if mutation && (sent || uncertain) {
			return finishUncertain()
		}
		return ierror.ErrUnauthenticated
	}
	for {
		c.mtx.Lock()
		current := c.sessionFence == operation.fence
		c.mtx.Unlock()
		if ticket != nil {
			current = current && ticket.current()
		}
		if !current {
			return nil, sessionChanged(false)
		}
		if stopped := c.stopped(); stopped != nil {
			if uncertain && mutation {
				return nil, finishUncertain()
			}
			if uncertain {
				return nil, ierror.ErrTransientNotCommitted
			}
			return nil, stopped
		}
		if ctx.Err() != nil {
			if uncertain && mutation {
				return nil, finishUncertain()
			}
			if uncertain {
				return nil, ierror.ErrTransientNotCommitted
			}
			return nil, ierror.ErrTransientNotAccepted
		}
		var link *tcpLink
		var route pollRoute
		readyLink := c.links.nextReadyLink()
		if operation.query != nil {
			route, err = c.consumerRoute(ctx, operation.query)
			if err == nil {
				link = c.links.replica(route.primary)
				if link == nil {
					epoch, refreshed := refreshedEpoch[route.primary]
					if !refreshed || epoch != route.configurationEpoch {
						if c.refreshRoster(ctx, c.links.any()) == nil {
							if refreshedEpoch == nil {
								refreshedEpoch = make(map[uint8]uint64)
							}
							refreshedEpoch[route.primary] = route.configurationEpoch
						}
						link = c.links.replica(route.primary)
					}
				}
			}
		} else if operation.replica != nil {
			link = c.links.replica(*operation.replica)
			if link == nil {
				if !rosterRefreshed {
					rosterRefreshed = c.refreshRoster(ctx, nil) == nil
				}
				if rosterRefreshed && !c.links.contains(*operation.replica) {
					return nil, ierror.ErrInvalidIdentifier
				}
				link = c.links.replica(*operation.replica)
			}
		} else {
			link = c.links.metadata()
			if link == nil && operation.code != command.GetClusterMetadataCode {
				_ = c.refreshRoster(ctx, c.links.any())
				link = c.links.metadata()
			}
			if link == nil && operation.code == command.GetClusterMetadataCode {
				link = c.links.any()
			}
		}
		if err != nil || link == nil {
			if err != nil && !retryBeforeAdmission(err) {
				if uncertain && mutation {
					return nil, finishUncertain()
				}
				return nil, err
			}
			if waitErr := c.pauseUntil(ctx, nextLookupBackoff(&lookupDelay), readyLink); waitErr != nil {
				if uncertain && mutation {
					return nil, finishUncertain()
				}
				if uncertain {
					return nil, ierror.ErrTransientNotCommitted
				}
				return nil, ierror.ErrTransientNotAccepted
			}
			if err == nil && operation.query != nil && c.links.routeUnavailable(route.primary) {
				c.polls.invalidate(route, false)
			}
			err = nil
			continue
		}
		c.mtx.Lock()
		bound := c.session.Bound()
		c.mtx.Unlock()
		if bound {
			if err = c.bindLink(ctx, link); err != nil {
				if isSessionError(err) {
					c.recoverSession(operation.fence)
					if uncertain && mutation {
						return nil, finishUncertain()
					}
					return nil, err
				}
				if !retryBeforeAdmission(err) {
					if uncertain && mutation {
						return nil, finishUncertain()
					}
					return nil, err
				}
				if waitErr := c.pause(ctx, nextLookupBackoff(&lookupDelay)); waitErr != nil {
					if uncertain && mutation {
						return nil, finishUncertain()
					}
					if uncertain {
						return nil, ierror.ErrTransientNotCommitted
					}
					return nil, ierror.ErrTransientNotAccepted
				}
				continue
			}
		}
		attempt := operation.frame
		if operation.budget != nil {
			if attempt, err = operation.budget.attempt(ctx, operation.frame.data); err != nil {
				if uncertain {
					return nil, ierror.ErrTransientNotCommitted
				}
				return nil, err
			}
		}
		var protocol uint32
		if operation.replyProtocol != nil {
			protocol = link.protocolAt(operation.fence)
		}
		reply, sent := link.exchange(ctx, attempt)
		possiblySent = possiblySent || sent
		if attempt != operation.frame {
			attempt.release()
		}
		c.mtx.Lock()
		current = c.sessionFence == operation.fence
		c.mtx.Unlock()
		if ticket != nil {
			current = current && ticket.current()
		}
		if !current && (!committing || reply.err != nil) {
			return nil, sessionChanged(sent)
		}
		if reply.err != nil {
			if sent {
				uncertain = true
			}
			if bound && isDetachedError(reply.err) {
				reply.err = ierror.ErrTransientNotCommitted
			} else if isSessionError(reply.err) {
				c.recoverSession(operation.fence)
			}
			if progress && sent {
				return nil, ierror.ErrTransientNotCommitted
			}
			if !retryBeforeAdmission(reply.err) {
				if uncertain && mutation {
					return nil, finishUncertain()
				}
				return nil, reply.err
			}
			if operation.query != nil {
				// A caller that stopped waiting for a parked deferred request
				// says nothing about its route.
				if operation.budget == nil || ctx.Err() == nil {
					c.polls.invalidate(route, false)
				}
			} else if sent && linkReady(link) && operation.replica == nil {
				c.links.invalidateMetadataPrimary(link)
			}
			if ctx.Err() != nil {
				if uncertain && mutation {
					return nil, finishUncertain()
				}
				if uncertain {
					return nil, ierror.ErrTransientNotCommitted
				}
				return nil, ierror.ErrTransientNotAccepted
			}
			if err = c.pause(ctx, nextLookupBackoff(&lookupDelay)); err != nil {
				if uncertain && mutation {
					return nil, finishUncertain()
				}
				if uncertain {
					return nil, ierror.ErrTransientNotCommitted
				}
				return nil, ierror.ErrTransientNotAccepted
			}
			continue
		}
		outcome, decodeErr := vsr.DecodeReplyFor((*[vsr.HeaderSize]byte)(operation.frame.data), &reply.header, reply.body)
		if decodeErr != nil {
			link.close(decodeErr)
			if mutation {
				uncertain = true
				continue
			}
			if progress {
				return nil, ierror.ErrTransientNotCommitted
			}
			return nil, decodeErr
		}
		if !vsr.ReplyOperationMatches(vsr.Operation(operation.frame.data[frameOffsetOperationValue]), vsr.ReadReplyOperation(&reply.header)) {
			link.close(ierror.ErrInvalidCommand)
			if mutation {
				uncertain = true
				continue
			}
			if progress {
				return nil, ierror.ErrTransientNotCommitted
			}
			return nil, ierror.ErrInvalidCommand
		}
		publishCredentials := outcome.Err == nil && (!uncertain || !mutation || outcome.Committed)
		// A correlated fetch table settles progress even if recovery replaced
		// its session or the caller's sign-in ended.
		accepted := c.acceptOperationReply(c.callEpoch(ctx), operation, &reply.header, publishCredentials)
		if !accepted && !committing {
			return nil, sessionChanged(sent)
		}
		if outcome.Err == nil {
			if uncertain && mutation && !outcome.Committed {
				if err = c.pause(ctx, nextLookupBackoff(&lookupDelay)); err != nil {
					return nil, finishUncertain()
				}
				continue
			}
			if committing {
				if operation.code == command.FetchMessagesCode {
					if err = classifyFetchReply(ctx, operation, ticket, outcome.Body); err != nil {
						return nil, err
					}
				}
				possiblySent = false
			}
			// Only the balanced sends of a client with a rack read the age.
			if operation.query != nil && c.config.clientRack != "" {
				c.polls.confirm(operation.query, route, time.Now())
			}
			c.refreshMembership(operation.code, operation.frame.data[vsr.HeaderSize:])
			c.refreshAssignment(operation, &reply.header, outcome.Body)
			if operation.replyProtocol != nil {
				*operation.replyProtocol = protocol
			}
			return outcome.Body, nil
		}
		if committing {
			if !fetchRefusedBeforeAdmission(outcome.Err, false) {
				if !closeIfDetached(link, outcome, bound) && isSessionError(outcome.Err) {
					c.recoverSession(operation.fence)
				}
				return nil, outcome.Err
			}
			possiblySent = false
			if !accepted {
				if ended := c.callEpoch(ctx).err(); ended != nil {
					return nil, ended
				}
				return nil, outcome.Err
			}
		}
		if uncertain && outcome.Committed {
			return nil, &completedResultError{err: outcome.Err}
		}
		err = outcome.Err
		switch {
		case errors.Is(err, ierror.ErrTransientNotCommitted):
			if progress {
				return nil, err
			}
			uncertain = true
		case errors.Is(err, ierror.ErrTransientNotAccepted):
			if operation.query != nil {
				c.polls.invalidate(route, false)
			} else if operation.code != command.GetClusterMetadataCode && operation.replica == nil {
				_ = c.refreshRoster(ctx, link)
			}
		case errors.Is(err, ierror.ErrDeferredPollCapacityExceeded):
			// The primary parks as many deferred requests of the session as it
			// admits. The route is right, so the same primary is asked again.
		case errors.Is(err, ierror.ErrNotPrimary) && operation.replica != nil:
			// The caller chose the replica, so its refusal is the answer.
			return nil, err
		case errors.Is(err, ierror.ErrNotPrimary) &&
			operation.code == command.FetchMessagesCode:
			// The refusal does not name the partition that moved, so the
			// sender of the wait or the fetch marks the route of each of its
			// partitions.
			return nil, err
		case errors.Is(err, ierror.ErrNotPrimary):
			firstRefusal := !notPrimarySeen
			notPrimarySeen = true
			if operation.query != nil {
				c.polls.invalidate(route, true)
			} else {
				_ = c.refreshRoster(ctx, link)
			}
			if firstRefusal {
				err = nil
				continue
			}
		case errors.Is(err, ierror.ErrRequestTooOld):
			if mutation {
				return nil, finishUncertain()
			}
			return nil, err
		case operation.query != nil && isNamespaceMiss(err) && !c.isMetadataPrimary(ctx, link):
			c.polls.relookup(route)
		default:
			if closeIfDetached(link, outcome, bound) {
				if errors.Is(err, ierror.ErrUnauthenticated) {
					err = nil
					continue
				}
			} else if isSessionError(err) {
				c.recoverSession(operation.fence)
			}
			if operation.query != nil && needsRelookup(err) {
				c.polls.relookup(route)
			}
			if uncertain && mutation {
				return nil, finishUncertain()
			}
			return nil, err
		}
		if waitErr := c.pause(ctx, nextLookupBackoff(&lookupDelay)); waitErr != nil {
			if uncertain && mutation {
				return nil, finishUncertain()
			}
			if uncertain {
				return nil, ierror.ErrTransientNotCommitted
			}
			return nil, ierror.ErrTransientNotAccepted
		}
		err = nil
	}
}

const frameOffsetOperationValue = 176

func nextLookupBackoff(delay *time.Duration) time.Duration {
	interval := reconnectDelay(*delay, 0)
	*delay = min(*delay*2, lifecycleRetryMaxInterval)
	return interval
}

func retryBeforeAdmission(err error) bool {
	return errors.Is(err, ierror.ErrTransientNotAccepted) || errors.Is(err, ierror.ErrNotPrimary) || errors.Is(err, ierror.ErrNotConnected) || errors.Is(err, ierror.ErrDisconnected) || errors.Is(err, ierror.ErrTransientNotCommitted)
}

func isProgressPoll(code command.Code, body []byte) bool {
	switch code {
	case command.PollMessagesCode:
	case command.PollMessagesDeferredCode:
		if len(body) < deferredParametersSize {
			return false
		}
		body = body[:len(body)-deferredParametersSize]
	case command.FetchMessagesCode:
		return isProgressFetch(body)
	default:
		return false
	}
	if len(body) < pollParametersSize {
		return false
	}
	parameters := body[len(body)-pollParametersSize:]
	return parameters[0] == byte(iggcon.POLLING_NEXT) || parameters[len(parameters)-1] != 0
}

// fencedByHistory reports whether the server refuses a request of code with
// HistoryUnavailable when its header names a partition history other than
// the current one, which is never 0.
func fencedByHistory(code command.Code) bool {
	switch code {
	case command.PollMessagesCode, command.PollMessagesDeferredCode, command.GetOffsetCode,
		command.StoreOffsetCode, command.DeleteConsumerOffsetCode:
		return true
	default:
		return false
	}
}

func (c *IggyTcpClient) readOnLink(ctx context.Context, link *tcpLink, code command.Code, body []byte, captured *iggcon.PartitionContext) ([]byte, error) {
	return c.readInSlot(ctx, link, code, body, captured, false)
}

// probeLink pings link for the heartbeat, in the probe slot of the link.
func (c *IggyTcpClient) probeLink(ctx context.Context, link *tcpLink) error {
	_, err := c.readInSlot(ctx, link, command.PingCode, nil, nil, true)
	return err
}

func (c *IggyTcpClient) readInSlot(ctx context.Context, link *tcpLink, code command.Code, body []byte, captured *iggcon.PartitionContext, probe bool) ([]byte, error) {
	if link == nil {
		return nil, ierror.ErrTransientNotAccepted
	}
	frame := append(reserveHeader(nil), body...)
	c.mtx.Lock()
	fence := c.sessionFence
	bound := c.session.Bound() && code != command.BindSessionCode
	err := vsr.StampRequestHeader(c.session, uint32(code), frame)
	if captured == nil {
		captured = &iggcon.PartitionContext{MetadataOp: c.metadataWatermark.Load()}
	}
	if err == nil {
		vsr.StampPartitionContext((*[vsr.HeaderSize]byte)(frame), *captured)
	}
	c.mtx.Unlock()
	if err != nil {
		return nil, err
	}
	owned := newOperationFrame(frame, nil)
	owned.probe = probe
	defer owned.release()
	reply, _ := link.exchange(ctx, owned)
	c.mtx.Lock()
	current := c.sessionFence == fence
	c.mtx.Unlock()
	if !current {
		return nil, ierror.ErrUnauthenticated
	}
	if reply.err != nil {
		if bound && isDetachedError(reply.err) {
			return nil, &detachedLinkError{err: ierror.ErrTransientNotCommitted}
		}
		return nil, reply.err
	}
	outcome, err := vsr.DecodeReplyFor((*[vsr.HeaderSize]byte)(frame), &reply.header, reply.body)
	if err != nil {
		return nil, err
	}
	if !c.observeMetadataFor(fence, &reply.header) {
		return nil, ierror.ErrUnauthenticated
	}
	if code != command.BindSessionCode && closeIfDetached(link, outcome, bound) && errors.Is(outcome.Err, ierror.ErrUnauthenticated) {
		return nil, &detachedLinkError{err: ierror.ErrTransientNotAccepted}
	}
	return outcome.Body, outcome.Err
}

// A detached connection can still belong to a live session. Only its next
// bind can decide whether to discard the session's retained operations.
func closeIfDetached(link *tcpLink, outcome vsr.ReplyOutcome, bound bool) bool {
	if outcome.Committed || !errors.Is(outcome.Err, ierror.ErrStaleClient) && (!bound || !errors.Is(outcome.Err, ierror.ErrUnauthenticated)) {
		return false
	}
	link.close(ierror.ErrTransientNotCommitted)
	return true
}

func isDetachedError(err error) bool {
	var eviction *vsr.EvictionError
	return errors.As(err, &eviction) && (eviction.Reason == vsr.EvictionNoSession || eviction.Reason == vsr.EvictionStaleClient)
}

// detachedLinkError is the transient error of a link that the server
// detached from a session that is still bound. The next bind of the link
// decides, so the failure says nothing of the node behind the link.
type detachedLinkError struct{ err error }

func (e *detachedLinkError) Error() string { return e.err.Error() }
func (e *detachedLinkError) Unwrap() error { return e.err }

// Acceptance and credential publication share a lock: a concurrent refusal
// must compare the credentials from every successful reply already accepted.
func (c *IggyTcpClient) acceptOperationReply(epoch *signInEpoch, operation *pendingOperation, header *[vsr.HeaderSize]byte, publishCredentials bool) bool {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.sessionFence != operation.fence {
		return false
	}
	c.observeMetadata(header)
	if publishCredentials {
		c.refreshSignInLocked(epoch, operation.code, operation.frame.data[vsr.HeaderSize:])
	}
	return true
}

func (c *IggyTcpClient) observeMetadataFor(fence uint64, header *[vsr.HeaderSize]byte) bool {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.sessionFence != fence {
		return false
	}
	c.observeMetadata(header)
	return true
}

func (c *IggyTcpClient) observeMetadata(header *[vsr.HeaderSize]byte) {
	c.raiseMetadataWatermark(vsr.MetadataCommit(header))
}

func (c *IggyTcpClient) raiseMetadataWatermark(commit uint64) {
	for {
		previous := c.metadataWatermark.Load()
		if commit <= previous || c.metadataWatermark.CompareAndSwap(previous, commit) {
			return
		}
	}
}

// MetadataWatermark returns the highest metadata op that the replies of the
// client reported as committed: the reply that bound its session, every reply
// of a replicated metadata command and each sync reply that changed the cached
// assignment. A request without a partition context names it as its minimum
// metadata op.
func (c *IggyTcpClient) MetadataWatermark() uint64 {
	return c.metadataWatermark.Load()
}

func (c *IggyTcpClient) waitBeforeReplay(ctx context.Context, deadline time.Time) error {
	return c.pause(ctx, min(replayInterval, time.Until(deadline)))
}

func (c *IggyTcpClient) stopped() error {
	select {
	case <-c.closed:
		return ierror.ErrClientShutdown
	default:
	}
	c.links.mu.Lock()
	stopped := c.links.ctx == nil || c.links.anyLocked() == nil && (!c.config.reconnection.enabled || len(c.links.slots) == 0 && c.links.connectAttempt == nil)
	c.links.mu.Unlock()
	if stopped {
		c.mtx.Lock()
		loggedOut := c.loggedOut
		c.mtx.Unlock()
		if loggedOut {
			return ierror.ErrUnauthenticated
		}
		return ierror.ErrNotConnected
	}
	return nil
}

// sessionRecovers reports whether err ends a call without a current session
// while an automatic recovery runs or after it bound a new session. Such a
// call cannot have changed server state, so it restarts under the new
// session. After a failed recovery, and once the caller signs in, logs out or
// disconnects or the server refuses an automatic sign-in after the call
// started, the call ends with err.
func (c *IggyTcpClient) sessionRecovers(ctx context.Context, err error) bool {
	if !errors.Is(err, ierror.ErrUnauthenticated) || c.callEpoch(ctx).over() {
		return false
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.recovery != nil && !c.loggedOut && (c.recovery.Err() == nil || c.session.Bound())
}

// waitForRecovery waits while an automatic recovery replaces a lost session,
// or a Connect signs in, so a call that starts or restarts meanwhile runs
// under the new session. A sign-in that binds no session by the deadline ends
// the call with 58, and so does a Connect that the server refuses for a reason
// other than its credentials. A sign-in, logout or disconnect of the caller,
// and a refusal of the credentials of an automatic sign-in, end the calls that
// started before them with 40.
func (c *IggyTcpClient) waitForRecovery(ctx context.Context) error {
	epoch := c.callEpoch(ctx)
	for {
		c.mtx.Lock()
		recovery := c.recovery
		unbound := !c.loggedOut && !c.session.Bound()
		_, signsIn := c.signInCredentialsLocked()
		c.mtx.Unlock()
		if err := epoch.err(); err != nil {
			return err
		}
		var signInEnded <-chan struct{}
		var attempt *connectAttempt
		if unbound && recovery != nil && recovery.Err() == nil {
			signInEnded = recovery.Done()
		} else if unbound && signsIn {
			c.connectMu.Lock()
			if attempt = c.connectionAttempt; attempt != nil {
				signInEnded = attempt.done
			}
			c.connectMu.Unlock()
		}
		if signInEnded == nil {
			return nil
		}
		select {
		case <-signInEnded:
			var refusal *signInRefusal
			if attempt != nil && errors.As(attempt.err, &refusal) && !epoch.over() {
				return fmt.Errorf("%w: %w", ierror.ErrTransientNotAccepted, refusal.err)
			}
		case <-epoch.ended:
		case <-ctx.Done():
			return ierror.ErrTransientNotAccepted
		case <-c.closed:
			return ierror.ErrClientShutdown
		}
	}
}
