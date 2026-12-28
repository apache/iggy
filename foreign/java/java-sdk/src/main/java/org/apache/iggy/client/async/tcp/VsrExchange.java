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
import io.netty.channel.Channel;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrHeaders;
import org.apache.iggy.client.async.tcp.vsr.VsrResponseHandler;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.serde.CommandCode;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static org.apache.iggy.client.async.tcp.PollPayloads.unwrap;
import static org.apache.iggy.client.async.tcp.TcpConnectionSupport.preserveUncertainOutcome;

/** What every write attempt of one request on one channel shares. */
record VsrExchange(
        Channel channel,
        VsrResponseHandler handler,
        CompletableFuture<ByteBuf> responseFuture,
        CompletableFuture<ByteBuf> callerFuture,
        int commandCode,
        AsyncTcpConnection.TransientFailoverState failoverState,
        long requestDeadlineNanos,
        long deadlineNanos,
        long notAcceptedDeadlineNanos) {

    /**
     * The frame of the next attempt, which takes the place of {@code retainedFrame}. A deferred request sends the wait
     * and the request timeout that its deadline leaves, and a fetch lowers its byte limits until its reply fits in
     * {@code maxReplyBody}. If this throws, the caller still owns {@code retainedFrame}.
     */
    ByteBuf frameForAttempt(ByteBuf retainedFrame, long maxReplyBody) {
        int wait;
        int timeout;
        if (commandCode == CommandCode.Messages.POLL_DEFERRED.getValue()) {
            wait = PollPayloads.deferredWait(retainedFrame);
            timeout = PollPayloads.deferredTimeout(retainedFrame);
        } else if (commandCode == CommandCode.Messages.FETCH_MESSAGES.getValue()) {
            wait = PollPayloads.waitParameters(retainedFrame, retainedFrame.readerIndex() + VsrHeaders.HEADER_SIZE);
            timeout = wait + Long.BYTES;
        } else {
            return retainedFrame;
        }
        var options = PollPayloads.deferredBudget(retainedFrame.getLongLE(wait), retainedFrame.getLongLE(timeout));
        var remaining =
                options.remaining(options.requestTimeout().minusNanos(requestDeadlineNanos - System.nanoTime()));
        if (remaining.isEmpty()
                || (commandCode == CommandCode.Messages.FETCH_MESSAGES.getValue()
                        && !FetchMessages.keepsReplyMargin(remaining.get()))) {
            throw AsyncTcpConnection.notAccepted();
        }
        // A progress ticket and pending writers share the frozen frame. Only this attempt's copy changes.
        ByteBuf frame = retainedFrame.copy();
        try {
            frame.setLongLE(wait - retainedFrame.readerIndex(), remaining.get().maxWaitMicros());
            frame.setLongLE(
                    timeout - retainedFrame.readerIndex(), remaining.get().requestTimeoutMicros());
            if (commandCode == CommandCode.Messages.FETCH_MESSAGES.getValue()) {
                FetchMessages.fitReply(frame, wait - retainedFrame.readerIndex(), maxReplyBody);
            }
        } catch (RuntimeException error) {
            frame.release();
            throw error;
        }
        retainedFrame.release();
        return frame;
    }

    void awaitWritable(ByteBuf retainedFrame, boolean uncertain, Runnable whenWritable) {
        CompletableFuture<Void> writable = handler.awaitWritable(channel, requestDeadlineNanos, commandCode);
        callerFuture.whenComplete((response, error) -> {
            if (callerFuture.isCancelled()) {
                writable.cancel(false);
            }
        });
        writable.whenComplete((ignored, waitError) -> {
            if (waitError != null) {
                Throwable cause = unwrap(waitError);
                if (failoverState.ticket() != null) {
                    failoverState.ticket().settleSent(uncertain);
                }
                releaseFrame(retainedFrame);
                responseFuture.completeExceptionally(preserveUncertainOutcome(cause, uncertain));
                return;
            }
            whenWritable.run();
        });
    }

    boolean outboundMadeProgress(long progressBeforeWrite, long writableAfterWrite, long unwritableAfterWrite) {
        return handler.writeProgress() != progressBeforeWrite
                || channel.bytesBeforeWritable() < writableAfterWrite
                || channel.bytesBeforeUnwritable() > unwritableAfterWrite;
    }

    @SuppressWarnings({"checkstyle:ParameterNumber", "checkstyle:CyclomaticComplexity"})
    void settleAttemptOutcome(
            VsrResponseHandler.PendingRequest pending,
            CompletableFuture<Boolean> writeFinished,
            AtomicBoolean writeFailedSnapshot,
            long progressBeforeWrite,
            AtomicLong writableAfterWrite,
            AtomicLong unwritableAfterWrite,
            Consumer<Throwable> onConnectionFailure,
            BiConsumer<ByteBuf, Throwable> onAttemptDone,
            ByteBuf response,
            Throwable error) {
        if (writeFinished.isDone()) {
            writeFailedSnapshot.set(Boolean.TRUE.equals(writeFinished.getNow(false)));
            onAttemptDone.accept(response, error);
            return;
        }
        if (pending.isFailedByLink() && !channel.eventLoop().isShuttingDown()) {
            writeFinished.whenComplete((failed, ignoredErr) -> {
                writeFailedSnapshot.set(Boolean.TRUE.equals(failed));
                onAttemptDone.accept(response, error);
            });
            return;
        }
        if (error instanceof IggyTimeoutException
                && !outboundMadeProgress(progressBeforeWrite, writableAfterWrite.get(), unwritableAfterWrite.get())) {
            IggyConnectionException stall = new IggyConnectionException(
                    "Outbound write stalled before command code " + commandCode + " could flush", error);
            handler.closeChannel(channel, stall);
            onConnectionFailure.accept(stall);
            if (writeFinished.isDone() || channel.eventLoop().isShuttingDown()) {
                writeFailedSnapshot.set(Boolean.TRUE.equals(writeFinished.getNow(false)));
                onAttemptDone.accept(response, error);
            } else {
                writeFinished.whenComplete((failed, ignoredErr) -> {
                    writeFailedSnapshot.set(Boolean.TRUE.equals(failed));
                    onAttemptDone.accept(response, error);
                });
            }
            return;
        }
        // Keep writeFailedSnapshot false while the write is still pending on a live channel so the attempt
        // stays uncertain, because Netty can still flush the frame.
        onAttemptDone.accept(response, error);
    }

    boolean prepareInPlaceRetry(ByteBuf frame, boolean uncertain) {
        ConsensusSession.Ticket ticket = failoverState.ticket();
        if (ticket == null) {
            if (failoverState.signedOut()) {
                releaseFrame(frame);
                responseFuture.completeExceptionally(
                        preserveUncertainOutcome(failoverState.lineageEnded(null), uncertain));
                return false;
            }
            return true;
        }
        try {
            if (ticket.prepareWrite(channel.isActive(), failoverState.lineage())) {
                failoverState.renewRequestId();
                releaseFrame(frame);
                responseFuture.completeExceptionally(
                        preserveUncertainOutcome(AsyncTcpConnection.notAccepted(), uncertain));
                return false;
            }
            return true;
        } catch (RuntimeException error) {
            releaseFrame(frame);
            Throwable outcome =
                    error instanceof IggyOperationException ? error : preserveUncertainOutcome(error, uncertain);
            responseFuture.completeExceptionally(outcome);
            return false;
        }
    }

    void releaseFrame(ByteBuf frame) {
        frame.release();
        if (failoverState.ticket() != null) {
            failoverState.ticket().finishWrite();
        }
    }

    /** Closes a detached link before its caller retries by binding or registering on a replacement. */
    void closeIfDetached(VsrResponseHandler.PendingRequest pending, IggyServerException serverError) {
        if (serverError != null
                && serverError.getRawErrorCode() == IggyErrorCode.STALE_CLIENT.getCode()
                && !pending.isFailedByLink()
                && commandCode != CommandCode.System.BIND_SESSION.getValue()) {
            handler.closeChannel(
                    channel, new IggyConnectionException("The server detached this connection from its session"));
        }
    }
}
