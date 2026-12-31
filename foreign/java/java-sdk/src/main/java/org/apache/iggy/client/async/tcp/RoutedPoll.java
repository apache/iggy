/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.client.async.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrOperation;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.CommandCode;

import java.math.BigInteger;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** One poll, fetch or offset/message write tracked by {@link PollRouter}. */
@SuppressWarnings("checkstyle:VisibilityModifier")
final class RoutedPoll {
    private static final long RETRY_INTERVAL_MILLIS = 50;

    final TargetKey key;
    final byte[] routingBody;
    final int dataCommand;
    final ByteBuf payload;
    ConsensusSession.Ticket payloadLease;
    final CompletableFuture<ByteBuf> result = new CompletableFuture<>();
    final CompletableFuture<Void> settled = new CompletableFuture<>();
    final long deadline;
    long attemptDeadline;
    volatile CompletableFuture<ByteBuf> activeExchange;
    // A read on a replica that goes before the primary, see PollRouter#fetchRequest.
    volatile Supplier<CompletableFuture<ByteBuf>> nearby;
    CompletableFuture<ByteBuf> movedExchange;
    boolean dispatching;
    boolean finished;
    Throwable finishError;
    boolean deferredAdmitted;
    // Fixed within one operation once the first route filled it, see RoutedContext.
    final AtomicReference<PartitionContext> context;
    // Read once, since the deadline timer can run after the payload was released.
    final boolean requiresLane;
    // A poll or fetch that commits on the server. Its cancel waits for the reply, which tells whether it stored.
    final boolean commits;
    BigInteger refusedIncarnation;
    boolean retryingRefusal;
    boolean notPrimarySeen;
    long notPrimaryRetryMillis = RETRY_INTERVAL_MILLIS;
    boolean terminalRoutingRefusal;
    boolean refreshAfterLoss;
    boolean dataSent;
    // The lookups until a route is used start at the metadata primary, which a backup that missed the namespace
    // lags behind.
    boolean backupMiss;
    long lifecycleRetryMillis = RETRY_INTERVAL_MILLIS;
    IggyServerException lifecycleRefusal;
    PollRouter.Route route;
    long lookupFence;
    AsyncTcpConnection lookupSource;
    final Set<ConnectionInfo> lookupVisited = new HashSet<>();
    AsyncTcpConnection.TransientFailoverState state;

    private final AtomicBoolean ticketSettled = new AtomicBoolean();
    private final boolean hasCallerContext;
    private final List<ConsensusSession.LaneKey> fetchLanes;
    private boolean historyRefreshed;
    // The last capacity refusal, deferred poll capacity or the free-space reserve of the primary, which the call
    // reports when its deadline ends the retries. A budget too short for another attempt also ends them with 58,
    // which would hide it.
    private IggyServerException capacityRefusal;

    RoutedPoll(
            byte[] routingBody,
            int dataCommand,
            ByteBuf payload,
            long deadline,
            Optional<PartitionContext> callerContext,
            AsyncTcpConnection.TransientFailoverState state) {
        this.key = TargetKey.of(routingBody);
        this.routingBody = routingBody;
        this.dataCommand = dataCommand;
        this.payload = payload;
        this.deadline = deadline;
        this.state = state;
        this.context = new AtomicReference<>(callerContext.orElse(null));
        this.hasCallerContext = callerContext.isPresent();
        int pollEnd = payload.writerIndex()
                - (dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue()
                        ? PollRouter.DEFERRED_PARAMETERS_BYTES
                        : 0);
        boolean fetch = dataCommand == CommandCode.Messages.FETCH_MESSAGES.getValue();
        // Mirrors FetchMessages.keepsReplyMargin, which also applies to a fetch with zero wait.
        this.attemptDeadline = fetch ? deadline - DeferredPollOptions.REPLY_MARGIN.toNanos() : deadline;
        this.fetchLanes = fetch ? FetchMessages.progressLanes(payload) : List.of();
        this.commits = CommittingRead.commits(dataCommand, payload);
        this.requiresLane = isMutation()
                || dataCommand == CommandCode.ConsumerOffset.GET.getValue()
                || !fetchLanes.isEmpty()
                || ((dataCommand == CommandCode.Messages.POLL.getValue()
                                || dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue())
                        && (payload.getUnsignedByte(pollEnd - 1) != 0
                                || payload.getUnsignedByte(pollEnd - PollRouter.POLL_PARAMETERS_BYTES)
                                        == PollingKind.Next.asCode()));
    }

    boolean isMutation() {
        return VsrOperation.operationForCode(dataCommand) != VsrOperation.NON_REPLICATED;
    }

    boolean advancesProgress() {
        return requiresLane && !isMutation() && dataCommand != CommandCode.ConsumerOffset.GET.getValue();
    }

    List<ConsensusSession.LaneKey> lanesFor(PartitionContext fallback) {
        return dataCommand == CommandCode.Messages.FETCH_MESSAGES.getValue() ? fetchLanes : List.of(laneFor(fallback));
    }

    private ConsensusSession.LaneKey laneFor(PartitionContext fallback) {
        PartitionContext captured = context.get();
        long incarnation = captured == null ? 0 : captured.incarnation().longValue();
        ByteBuf query = Unpooled.wrappedBuffer(routingBody);
        try {
            return new ConsensusSession.LaneKey(
                    incarnation == 0 ? fallback.incarnation().longValue() : incarnation,
                    query.getUnsignedIntLE(query.writerIndex() - Integer.BYTES),
                    dataCommand != CommandCode.Messages.SEND.getValue());
        } finally {
            query.release();
        }
    }

    boolean isLifecycleRefusal(IggyServerException refusal) {
        return dataSent
                && !state.wasUncertain()
                && refusal != null
                && refusal.getRawErrorCode() == IggyErrorCode.LIFECYCLE_BUSY.getCode();
    }

    boolean restartHistory(IggyServerException refusal) {
        if (dataCommand != CommandCode.Messages.SEND.getValue()
                || hasCallerContext
                || historyRefreshed
                || state.wasUncertain()
                || refusal == null
                || refusal.getRawErrorCode() != IggyErrorCode.HISTORY_UNAVAILABLE.getCode()) {
            return false;
        }
        historyRefreshed = true;
        PartitionContext refused = context.get();
        refusedIncarnation = refused != null
                ? refused.incarnation()
                : route != null ? route.context().incarnation() : null;
        backupMiss = true;
        if (state.ticket() != null) {
            state.ticket().complete();
        }
        context.set(null);
        state = state.nextHistory();
        lookupVisited.clear();
        return true;
    }

    synchronized boolean consumeMovedExchange() {
        if (movedExchange != null && movedExchange == activeExchange) {
            movedExchange = null;
            return true;
        }
        return false;
    }

    // A refusal leaves nothing in flight on a primary until the next route is known,
    // so the flag must survive the route lookup that follows it.
    synchronized void routed() {
        retryingRefusal = false;
        lifecycleRefusal = null;
    }

    /**
     * Whether a refused attempt gets a retry after {@code delayMillis}. A retry of a deferred poll leaves
     * {@link DeferredPollOptions#REPLY_MARGIN} for the reply, as each attempt of a fetch does, and the resend after
     * a first NOT_PRIMARY is a retry too. So a poll with that margin or less of its budget left gets no retry, also
     * a poll without a wait whose whole budget is that short. It ends with {@link #deadlineRefusal()}.
     */
    synchronized boolean retryRefusal(long delayMillis, IggyServerException refusal) {
        retryingRefusal = true;
        if (dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue()) {
            attemptDeadline = deadline - DeferredPollOptions.REPLY_MARGIN.toNanos();
        }
        // A later refusal of another kind supersedes it, so the call reports the last one.
        capacityRefusal = PollPayloads.isCapacityRefusal(refusal) ? refusal : null;
        if (attemptDeadline - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(delayMillis)) {
            fail(deadlineRefusal());
            return false;
        }
        return !result.isDone();
    }

    void finish(Throwable error) {
        CompletableFuture<ByteBuf> exchange;
        boolean waitForDispatch;
        synchronized (this) {
            finished = true;
            finishError = error;
            exchange = activeExchange;
            waitForDispatch = dispatching;
        }
        if (error != null && exchange != null) {
            exchange.cancel(false);
        }
        payload.release();
        if (payloadLease != null) {
            payloadLease.finishWrite();
        }
        if (waitForDispatch) {
            return;
        }
        settleAfterExchange(error);
    }

    void settleAfterExchange(Throwable error) {
        CompletableFuture<Void> exchangeSettled = state.exchangeSettled();
        if (exchangeSettled != null && !exchangeSettled.isDone()) {
            exchangeSettled.whenComplete((ignored, settleError) -> settleAfterAttempt(error));
            return;
        }
        settleAfterAttempt(error);
    }

    private void settleAfterAttempt(Throwable error) {
        CompletableFuture<Void> attemptSettled =
                state.ticket() == null ? null : state.ticket().attemptSettled();
        if (attemptSettled != null && !attemptSettled.isDone()) {
            attemptSettled.whenComplete((ignored, attemptError) -> settleTicketOnce(error));
        } else {
            settleTicketOnce(error);
        }
    }

    private void settleTicketOnce(Throwable error) {
        if (!ticketSettled.compareAndSet(false, true)) {
            return;
        }
        try {
            if (state.ticket() != null) {
                settleTicket(error);
            }
        } finally {
            settled.complete(null);
        }
    }

    private void settleTicket(Throwable error) {
        if (error != null
                && !state.committed()
                && (state.wasUncertain()
                        || PollPayloads.unwrap(error) instanceof IggyOperationException operationError
                                && operationError.getErrorCode() == IggyErrorCode.OPERATION_UNCERTAIN)) {
            state.retainTicket();
        } else {
            state.ticket().complete();
        }
    }

    /**
     * Starts the {@link #nearby} read, if there is one, and reports whether it started. Its reply ends this poll, a
     * null reply runs {@code primary} in the same deferred slot, and a failure ends this poll.
     */
    boolean startNearby(Runnable primary) {
        Supplier<CompletableFuture<ByteBuf>> start = nearby;
        nearby = null;
        if (start == null) {
            return false;
        }
        CompletableFuture<ByteBuf> read = start.get();
        activeExchange = read;
        if (result.isDone()) {
            read.cancel(false);
        }
        read.whenComplete((body, error) -> {
            if (error != null) {
                fail(error);
            } else if (body == null) {
                primary.run();
            } else if (!result.complete(body)) {
                body.release();
            }
        });
        return true;
    }

    void fail(Throwable error) {
        result.completeExceptionally(
                state.ticket() != null && state.wasUncertain() && !state.committed()
                        ? state.retainTicket()
                        : PollPayloads.unwrap(error));
    }

    /** Ends a poll between attempts, preserving uncertainty once its frame may have been sent. */
    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    synchronized void endPending() {
        if (result.isDone()) {
            return;
        }
        // Admission supplies the ticket before a lane-bound request can be written.
        boolean mayBeWritten = dataSent && (!requiresLane || state.ticket() != null);
        fail(
                state.ticket() != null && dataSent && !retryingRefusal && lifecycleRefusal == null
                        ? state.retainTicket()
                        : state.signedOut()
                                ? state.lineageEnded(null)
                                : lifecycleRefusal != null
                                        ? lifecycleRefusal
                                        : retryingRefusal
                                                ? deadlineRefusal()
                                                : !mayBeWritten ? PollRouter.notAccepted() : PollRouter.uncommitted());
    }

    synchronized IggyServerException deadlineRefusal() {
        return capacityRefusal != null ? capacityRefusal : PollRouter.notAccepted();
    }
}
