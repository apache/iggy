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

func (c *IggyTcpClient) driveWithProtocol(ctx context.Context, code command.Code, query, frame []byte, exact *iggcon.PartitionContext, replica *uint8, replyProtocol *uint32) (result []byte, resultErr error) {
	return c.driveWithOptions(ctx, code, query, frame, nil, exact, replica, replyProtocol, nil)
}

func (c *IggyTcpClient) driveWithOptions(ctx context.Context, code command.Code, query, frame []byte, ownedBuf **[]byte, exact *iggcon.PartitionContext, replica *uint8, replyProtocol *uint32, replyCommitted *bool) (result []byte, resultErr error) {
	ctx, op := c.beginOp(ctx)
	if op != nil {
		defer op.release()
	}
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
	var ticket *laneTicket
	defer func() {
		if ticket != nil {
			ticket.recycle()
		}
	}()
	caller := ctx
	if committing {
		var stop context.CancelFunc
		ctx, caller, stop = c.closeBoundContext(ctx)
		defer stop()
		defer func() {
			if resultErr != nil && c.closeCtx.Err() != nil && (ticket == nil || ticket.operation == nil) {
				resultErr = ierror.ErrClientShutdown
			}
		}()
	}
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
	var reusableOwned *operationFrame
	defer func() {
		if reusableOwned != nil {
			reusableOwned.release()
		}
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
		// Transfer ownership of the caller's pooled request buffer directly
		// into the operationFrame when possible, avoiding a full-frame copy.
		var owned *operationFrame
		var transferred bool
		switch {
		case reusableOwned != nil:
			owned = reusableOwned
			reusableOwned = nil
			transferred = true
		case ownedBuf != nil && *ownedBuf != nil:
			owned = takeOwnedFrame(frame, ownedBuf)
			transferred = *ownedBuf == nil
		default:
			owned = copyFrame(frame)
		}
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
			if c.sessionRecovers(ctx, err) {
				if ticket != nil {
					ticket.releaseOperation()
				}
				if transferred {
					reusableOwned = owned
				} else {
					owned.release()
				}
				continue
			}
			// No operation took the copy.
			owned.release()
			if ticket != nil {
				ticket.finish(false)
			}
			return nil, err
		}
		var held *operationFrame
		if transferred {
			// Keep a ref while driveOperation runs so a rare retry can reuse
			// or clone the bytes before they return to requestBufPool.
			held = owned.acquire()
		}
		var operation *pendingOperation
		if ticket != nil {
			operation = ticket.freeze(code, query, owned)
		} else {
			operation = &pendingOperation{id: vsr.StampedRequestID(frozen), code: code, query: query, fence: fence, frame: owned, replica: replica}
		}
		operation.budget = budget
		operation.replyProtocol = replyProtocol
		operation.replyCommitted = replyCommitted
		operation.frame.uncancellable = committing
		response, err := c.driveOperation(ctx, caller, operation, ticket, false, mutation)
		var completed *completedResultError
		if errors.As(err, &completed) {
			if held != nil {
				held.release()
			}
			return nil, completed.err
		}
		if c.sessionRecovers(ctx, err) {
			reusableOwned, frame = retainHeldForRetry(held, frame)
			continue
		}
		if errors.Is(err, ierror.ErrLifecycleBusy) {
			if waitErr := c.pause(ctx, lifecycleDelay); waitErr != nil {
				if held != nil {
					held.release()
				}
				return nil, ierror.ErrLifecycleBusy
			}
			lifecycleDelay = min(lifecycleDelay*2, lifecycleRetryMaxInterval)
			reusableOwned, frame = retainHeldForRetry(held, frame)
			continue
		}
		if errors.Is(err, ierror.ErrHistoryUnavailable) && code == command.SendMessagesCode && exact == nil && !historyRefreshed {
			if ticket != nil {
				ticket.finish(false)
				ticket.recycle()
				ticket = nil
			}
			historyRefreshed = true
			keptContext = nil
			reusableOwned, frame = retainHeldForRetry(held, frame)
			continue
		}
		if held != nil {
			held.release()
		}
		return response, err
	}
}

func retainHeldForRetry(held *operationFrame, frame []byte) (*operationFrame, []byte) {
	if held == nil {
		return nil, frame
	}
	if held.refs.Load() == 1 && held.reservation == nil {
		return held, frame
	}
	cloned := append([]byte(nil), held.data...)
	held.release()
	return nil, cloned
}

func (c *IggyTcpClient) driveRetained(ctx context.Context, ticket *laneTicket) ([]byte, error) {
	response, err := c.driveOperation(ctx, ctx, ticket.operation, ticket, true, true)
	var completed *completedResultError
	if errors.As(err, &completed) {
		err = completed.err
	}
	return response, err
}

type rosterRefreshRecord struct {
	epoch uint64
	at    time.Time
}

func (c *IggyTcpClient) driveOperation(ctx, caller context.Context, operation *pendingOperation, ticket *laneTicket, uncertain, mutation bool) (response []byte, err error) {
	retain := false
	rosterRefreshed := false
	var refreshedEpoch map[uint8]rosterRefreshRecord
	var refusedLinks map[*tcpLink]struct{}
	var refusedReplicas map[uint8]struct{}
	var walkedLeaders map[uint8]struct{}
	notPrimarySeen := false
	missConfirmed := false
	lookupDelay := replayInterval
	progress := isProgressPoll(operation.code, operation.frame.data[vsr.HeaderSize:])
	committing := storesOnRead(operation.code, operation.frame.data[vsr.HeaderSize:])
	possiblySent := false
	counted := false
	defer func() {
		if counted {
			c.commits.Done()
		}
	}()
	// What an operation that runs out of time ends with: the refusal of its
	// last attempt.
	var refusal error = ierror.ErrTransientNotAccepted
	defer func() {
		if committing && err != nil {
			if possiblySent {
				err = ticket.retainFetch(ticket.fetch.keys)
			} else if !counted && c.closeCtx.Err() != nil {
				err = ierror.ErrClientShutdown
			}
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
		case (!uncertain || !mutation && !progress) && (errors.Is(err, ierror.ErrLifecycleBusy) || errors.Is(err, ierror.ErrUnauthenticated)):
			ticket.releaseOperation()
		case err == nil:
			ticket.prove(nil)
		case errors.As(err, &completed):
			fence := operation.fence
			ticket.prove(completed.err)
			// Only after the proof: the reset releases the operation, so a
			// concurrent resolver that misses it must find its outcome recorded.
			if isSessionError(completed.err) {
				c.recoverSession(fence)
			}
		default:
			ticket.finish(retain)
		}
	}()
	finishUncertain := func() error { retain = mutation; return ierror.OperationUncertain{OperationID: operation.id} }
	outOfTime := func() error {
		if uncertain && mutation {
			return finishUncertain()
		}
		if uncertain {
			return ierror.ErrTransientNotCommitted
		}
		return refusal
	}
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
		if counted {
			// A definitive refusal ended the previous attempt. Its retry has
			// to enter the write queue again before Close can wait for it.
			c.commits.Done()
			counted = false
		}
		current := c.sessionFenceAtomic.Load() == operation.fence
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
			return nil, outOfTime()
		}
		var link *tcpLink
		var route pollRoute
		readyLink := c.links.nextReadyLink()
		if operation.query != nil {
			route, err = c.consumerRoute(ctx, operation.query)
			if err == nil {
				link = c.links.replica(route.primary)
				if link == nil {
					rec, refreshed := refreshedEpoch[route.primary]
					if !refreshed || rec.epoch != route.configurationEpoch || time.Since(rec.at) >= lifecycleRetryMaxInterval {
						ready := func() bool { return c.links.replica(route.primary) != nil }
						if c.refreshRosterWalk(ctx, nil, readyLink, ready, nil) == nil {
							if refreshedEpoch == nil {
								refreshedEpoch = make(map[uint8]rosterRefreshRecord)
							}
							refreshedEpoch[route.primary] = rosterRefreshRecord{epoch: route.configurationEpoch, at: time.Now()}
						}
						link = c.links.replica(route.primary)
					}
				}
			}
		} else if operation.replica != nil {
			link = c.links.replica(*operation.replica)
			if link == nil {
				if !rosterRefreshed {
					target := *operation.replica
					rosterRefreshed = c.refreshRosterWalk(ctx, nil, readyLink, func() bool {
						return c.links.replica(target) != nil
					}, nil) == nil
				}
				if rosterRefreshed && !c.links.contains(*operation.replica) {
					return nil, ierror.ErrInvalidIdentifier
				}
				link = c.links.replica(*operation.replica)
			}
		} else {
			link = c.links.metadata()
			if link == nil && operation.code != command.GetClusterMetadataCode {
				hasMeta := func() bool { return c.links.metadata() != nil }
				_ = c.refreshRosterWalk(ctx, refusedLinks, readyLink, hasMeta, hasMeta)
				link = c.links.metadata()
			}
			if link == nil && operation.code == command.GetClusterMetadataCode {
				link = c.links.any()
			}
		}
		if err != nil || link == nil {
			select {
			case <-c.closed:
				if !uncertain && !possiblySent {
					return nil, ierror.ErrClientShutdown
				}
			default:
			}
			if err != nil && !retryBeforeAdmission(err) {
				if uncertain && mutation {
					return nil, finishUncertain()
				}
				return nil, err
			}
			// Nothing to send to, so the deadline does not report an older refusal.
			refusal = ierror.ErrTransientNotAccepted
			if waitErr := c.pauseUntil(ctx, nextLookupBackoff(&lookupDelay), readyLink); waitErr != nil {
				return nil, outOfTime()
			}
			if err == nil && operation.query != nil && c.links.routeUnavailable(route.primary) {
				c.polls.invalidate(route, false)
			}
			err = nil
			continue
		}
		// Only an attempt with a bound session can report that session as lost.
		// An unbound read can share the fence of a sign-in in flight, which
		// binds its session at that same fence.
		bound := c.session.Bound()
		if bound {
			if err = c.bindLink(ctx, link); err != nil {
				select {
				case <-c.closed:
					if !uncertain && !possiblySent {
						return nil, ierror.ErrClientShutdown
					}
				default:
				}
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
				refusal = ierror.ErrTransientNotAccepted
				if waitErr := c.pause(ctx, nextLookupBackoff(&lookupDelay)); waitErr != nil {
					return nil, outOfTime()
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
				return nil, refusal
			}
		}
		var protocol uint32
		if operation.replyProtocol != nil {
			protocol = link.protocolAt(operation.fence)
		}
		refusal = ierror.ErrTransientNotAccepted
		reply, sent := link.exchangeWithClose(caller, c, attempt)
		if committing && sent {
			counted = true
		}
		possiblySent = possiblySent || sent
		if attempt != operation.frame {
			attempt.release()
		}
		if !sent && errors.Is(reply.err, ierror.ErrClientShutdown) && !uncertain && !possiblySent {
			return nil, ierror.ErrClientShutdown
		}
		current = c.sessionFenceAtomic.Load() == operation.fence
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
			} else if bound && isSessionError(reply.err) {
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
				return nil, outOfTime()
			}
			if err = c.pause(ctx, nextLookupBackoff(&lookupDelay)); err != nil {
				return nil, outOfTime()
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
			if operation.replyCommitted != nil && outcome.Committed {
				*operation.replyCommitted = true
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
		if operation.replyCommitted != nil && outcome.Committed {
			*operation.replyCommitted = true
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
		case operation.code == command.LogoutUserCode && errors.Is(err, ierror.ErrUnauthenticated) && (outcome.Committed || !bound):
			return nil, err
		case errors.Is(err, ierror.ErrTransientNotCommitted):
			if progress {
				return nil, err
			}
			uncertain = true
		case errors.Is(err, ierror.ErrTransientNotAccepted):
			if operation.query != nil {
				c.polls.invalidate(route, false)
			} else if operation.code != command.GetClusterMetadataCode && operation.replica == nil {
				c.refreshAfterMetadataRefusal(ctx, link, &refusedLinks, &refusedReplicas, &walkedLeaders)
			}
		case errors.Is(err, ierror.ErrDeferredPollCapacityExceeded),
			errors.Is(err, ierror.ErrFreeSpaceReserveReached):
			// The primary parks no more deferred requests of the session, or
			// has no room on its data disk, and its partition committed
			// nothing. The route is right, so the same primary is asked again,
			// and the deadline reports this refusal, as in the Rust SDK.
			refusal = err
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
				c.refreshAfterMetadataRefusal(ctx, link, &refusedLinks, &refusedReplicas, &walkedLeaders)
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
		case operation.query != nil && isNamespaceMiss(err):
			if !c.isMetadataPrimaryDirect(ctx, link) {
				c.polls.relookup(route)
				break
			}
			if !missConfirmed {
				missConfirmed = true
				err = nil
				continue
			}
			_, otherLeader, peerErr := c.peerLeader(ctx, link)
			c.polls.relookup(route)
			if otherLeader || peerErr != nil {
				break
			}
			if uncertain && mutation {
				return nil, finishUncertain()
			}
			return nil, err
		default:
			if closeIfDetached(link, outcome, bound) {
				if errors.Is(err, ierror.ErrUnauthenticated) {
					err = nil
					continue
				}
			} else if bound && isSessionError(err) {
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
		if counted {
			// A definitive refusal ended this attempt; release the count
			// before waiting in backoff so Close returns ErrClientShutdown
			// instead of waiting for the sleep or reporting the refusal.
			c.commits.Done()
			counted = false
		}
		if waitErr := c.pause(ctx, nextLookupBackoff(&lookupDelay)); waitErr != nil {
			return nil, outOfTime()
		}
		err = nil
	}
}

const frameOffsetOperationValue = 176

func (c *IggyTcpClient) refreshAfterMetadataRefusal(
	ctx context.Context,
	link *tcpLink,
	refusedLinks *map[*tcpLink]struct{},
	refusedReplicas *map[uint8]struct{},
	walkedLeaders *map[uint8]struct{},
) {
	if *refusedLinks == nil {
		*refusedLinks = make(map[*tcpLink]struct{})
	}
	(*refusedLinks)[link] = struct{}{}
	var refusedBefore bool
	if id, known := c.links.replicaID(link); known {
		if *refusedReplicas == nil {
			*refusedReplicas = make(map[uint8]struct{})
		}
		_, refusedBefore = (*refusedReplicas)[id]
		(*refusedReplicas)[id] = struct{}{}
	}
	attempt, cancel := context.WithTimeout(ctx, partitionLookupTimeout)
	metadata, err := c.refreshRosterMetadata(attempt, link)
	timedOut := errors.Is(attempt.Err(), context.DeadlineExceeded)
	cancel()
	if err == nil {
		leader, named := rosterLeader(metadata)
		if !named {
			return
		}
		if _, refused := (*refusedReplicas)[leader]; !refused {
			return
		}
		if !refusedBefore {
			return
		}
		if _, walked := (*walkedLeaders)[leader]; walked {
			return
		}
		if *walkedLeaders == nil {
			*walkedLeaders = make(map[uint8]struct{})
		}
		(*walkedLeaders)[leader] = struct{}{}
	} else if !timedOut || ctx.Err() != nil {
		return
	}
	c.links.invalidateMetadataPrimary(link)
	_ = c.refreshRosterWalk(ctx, *refusedLinks, nil, nil, func() bool {
		id, ok := c.links.metadataPrimary()
		if !ok {
			return false
		}
		if _, refused := (*refusedReplicas)[id]; refused {
			return false
		}
		return c.links.replica(id) != nil
	})
}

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
	// The epoch changes only under mtx, so a call that a sign-in or a logout
	// ended never stamps the session that replaced its own.
	if ended := c.callEpoch(ctx).err(); ended != nil {
		c.mtx.Unlock()
		return nil, ended
	}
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
		// A session loss closes its links with the shutdown error, also under a
		// read that started after it. The client is still open, so the read can
		// go again like one on any other lost link.
		if errors.Is(reply.err, ierror.ErrClientShutdown) && !c.isClosed.Load() {
			return nil, ierror.ErrTransientNotCommitted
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
		payload := operation.frame.data[vsr.HeaderSize:]
		c.refreshSignInLocked(epoch, operation.code, payload)
		if invalidatesTopologyCache(operation.code, payload) {
			switch operation.code {
			case command.DeleteStreamCode:
				c.topics.dropStream(string(payload))
				c.polls.clearRoutes()
			case command.DeleteTopicCode:
				stream, topic, _ := splitIdentifier(payload)
				c.topics.drop(topicKey{stream: stream, topic: string(topic)})
				c.polls.clearRoutes()
			case command.UpdateResourceCode:
				scope, renames, ok := updateResourceRenameScope(payload)
				switch {
				case !ok:
					c.topics.invalidateAll()
					c.polls.clearRoutes()
				case !renames:
				case scope == iggcon.OptionsScopeStream:
					c.topics.invalidateNamedStreams()
					c.polls.staleNamedRoutes(iggcon.OptionsScopeStream)
				case scope == iggcon.OptionsScopeTopic:
					c.topics.invalidateNamedTopics()
					c.polls.staleNamedRoutes(iggcon.OptionsScopeTopic)
				}
			default:
				c.topics.invalidateAll()
				c.polls.clearRoutes()
			}
		}
	}
	return true
}

func invalidatesTopologyCache(code command.Code, payload []byte) bool {
	switch code {
	case command.DeleteStreamCode, command.DeleteTopicCode,
		command.CreatePartitionsCode, command.DeletePartitionsCode:
		return true
	case command.UpdateResourceCode:
		return len(payload) > 0 && payload[0] != byte(iggcon.OptionsScopeUser)
	default:
		return false
	}
}

// updateResourceRenameScope reports whether a stream or topic UpdateResource
// payload changes the resource name. Changes that only touch expiry, size or
// other options keep all cached topic counts and partition routes valid.
func updateResourceRenameScope(payload []byte) (iggcon.OptionsScope, bool, bool) {
	if len(payload) == 0 {
		return 0, false, false
	}
	scope := iggcon.OptionsScope(payload[0])
	rest := payload[1:]
	switch scope {
	case iggcon.OptionsScopeStream:
		var ok bool
		if _, rest, ok = splitIdentifier(rest); !ok {
			return scope, false, false
		}
	case iggcon.OptionsScopeTopic:
		var ok bool
		if _, rest, ok = splitIdentifier(rest); !ok {
			return scope, false, false
		}
		if _, rest, ok = splitIdentifier(rest); !ok {
			return scope, false, false
		}
	default:
		return scope, false, true
	}
	if len(rest) == 0 {
		return scope, false, false
	}
	resetCount := int(rest[0])
	rest = rest[1:]
	for range resetCount {
		var ok bool
		if _, rest, ok = splitName(rest); !ok {
			return scope, false, false
		}
	}
	options, err := iggcon.DeserializeHeaders(rest)
	if err != nil {
		return scope, false, false
	}
	for _, entry := range options {
		if entry.Key.Kind == iggcon.String && string(entry.Key.Value) == string(iggcon.TopicOptionName) {
			return scope, true, true
		}
	}
	return scope, false, true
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
	return c.recovery != nil && !c.loggedOut && c.logoutInFlight == 0 && (c.recovery.Err() == nil || c.session.Bound())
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
		unbound := !c.loggedOut && c.logoutInFlight == 0 && !c.session.Bound()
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
