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

package org.apache.iggy.connector.flink.source;

import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.PartitionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.math.BigInteger;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Stores the external offsets of one split, one store at a time. A store on a geo or shadow topic is answered only once
 * the server uploaded its position, so an offset that arrives while a store runs waits, and a newer one replaces it.
 * The stores of different splits run in parallel.
 *
 * <p>Each store carries the partition context that its offset was polled under, so the server refuses an offset of a
 * partition that was recreated since. A store whose outcome the client cannot know blocks every later store of the
 * partition on the client until it is abandoned, so this abandons it before the next store: that store overwrites
 * whatever the uncertain one did.
 */
final class SplitOffsetStore {

    private static final Logger log = LoggerFactory.getLogger(SplitOffsetStore.class);

    private final String splitId;
    private final StreamId streamId;
    private final TopicId topicId;
    private final long partitionId;
    private final Consumer externalGroup;

    // Guarded by this: the stores complete on the event loop of the client.
    @Nullable private Position stored;

    @Nullable private Position queued;

    private boolean storing;
    private CompletableFuture<Void> idle = CompletableFuture.completedFuture(null);

    SplitOffsetStore(IggySourceSplit split, Consumer externalGroup) {
        this.splitId = split.splitId();
        this.streamId = IggyIdentifiers.streamId(split);
        this.topicId = IggyIdentifiers.topicId(split);
        this.partitionId = split.getPartitionId();
        this.externalGroup = externalGroup;
    }

    /**
     * Stores {@code offset}, polled under {@code context}, unless it is the position stored last. While a store runs,
     * it keeps only the newest position and stores it once that store ends.
     */
    void store(AsyncIggyTcpClient client, long offset, Optional<PartitionContext> context) {
        Position position = new Position(offset, context.orElse(PartitionContext.EMPTY));
        synchronized (this) {
            if (storing) {
                queued = position;
                return;
            }
            if (position.equals(stored)) {
                return;
            }
            storing = true;
            idle = new CompletableFuture<>();
        }
        send(client, position);
    }

    /** Completes once no store runs or waits. */
    synchronized CompletableFuture<Void> idle() {
        return idle;
    }

    private void send(AsyncIggyTcpClient client, Position position) {
        CompletableFuture<Void> sent;
        try {
            sent = client.consumerOffsets()
                    .storeConsumerOffset(
                            streamId,
                            topicId,
                            partitionId,
                            externalGroup,
                            BigInteger.valueOf(position.offset()),
                            position.context());
        } catch (RuntimeException e) {
            sent = CompletableFuture.failedFuture(e);
        }
        sent.whenComplete((ignored, error) -> {
            if (error == null) {
                finish(client, position, true);
                return;
            }
            log.warn(
                    "Failed to store offset {} of split {} as an external offset of consumer group {}: {}",
                    position.offset(),
                    splitId,
                    externalGroup.id(),
                    error.getMessage());
            Optional<Long> uncertain = uncertainOperation(error);
            if (uncertain.isEmpty()) {
                finish(client, position, false);
                return;
            }
            abandon(client, uncertain.get()).whenComplete((released, abandonError) -> finish(client, position, false));
        });
    }

    private void finish(AsyncIggyTcpClient client, Position position, boolean succeeded) {
        Position next;
        CompletableFuture<Void> drained = null;
        synchronized (this) {
            // A failed store is sent again with the next checkpoint.
            stored = succeeded ? position : null;
            next = queued;
            queued = null;
            if (next == null || next.equals(stored)) {
                storing = false;
                drained = idle;
                next = null;
            }
        }
        if (drained != null) {
            drained.complete(null);
        } else {
            send(client, next);
        }
    }

    private CompletableFuture<Void> abandon(AsyncIggyTcpClient client, long operationId) {
        CompletableFuture<Void> abandoned;
        try {
            abandoned = client.abandonOperation(operationId);
        } catch (RuntimeException e) {
            abandoned = CompletableFuture.failedFuture(e);
        }
        return abandoned.exceptionally(error -> {
            log.warn(
                    "Failed to abandon the uncertain store {} of split {}: {}",
                    Long.toUnsignedString(operationId),
                    splitId,
                    error.getMessage());
            return null;
        });
    }

    private static Optional<Long> uncertainOperation(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause instanceof IggyOperationException operation
                        && operation.getErrorCode() == IggyErrorCode.OPERATION_UNCERTAIN
                ? Optional.of(operation.getOperationId())
                : Optional.empty();
    }

    private record Position(long offset, PartitionContext context) {}
}
