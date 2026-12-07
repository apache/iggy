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

import org.apache.iggy.client.async.ConsumerOffsetsClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Stores the external offsets of one split, one store at a time. A store on a geo or shadow topic is answered only once
 * the server uploaded its position, so an offset that arrives while a store runs waits, and a newer one replaces it.
 * The stores of different splits run in parallel.
 */
final class SplitOffsetStore {

    private static final Logger log = LoggerFactory.getLogger(SplitOffsetStore.class);
    private static final long NONE = -1L;

    private final String splitId;
    private final StreamId streamId;
    private final TopicId topicId;
    private final Optional<Long> partitionId;
    private final Consumer externalGroup;

    // Guarded by this: the stores complete on the event loop of the client.
    private long stored = NONE;
    private long queued = NONE;
    private boolean storing;
    private CompletableFuture<Void> idle = CompletableFuture.completedFuture(null);

    SplitOffsetStore(IggySourceSplit split, Consumer externalGroup) {
        this.splitId = split.splitId();
        this.streamId = IggyIdentifiers.streamId(split);
        this.topicId = IggyIdentifiers.topicId(split);
        this.partitionId = Optional.of((long) split.getPartitionId());
        this.externalGroup = externalGroup;
    }

    /**
     * Stores {@code offset}, unless it is the offset stored last. While a store runs, it keeps only the newest offset
     * and stores it once that store ends.
     */
    void store(ConsumerOffsetsClient offsets, long offset) {
        synchronized (this) {
            if (storing) {
                queued = offset;
                return;
            }
            if (offset == stored) {
                return;
            }
            storing = true;
            idle = new CompletableFuture<>();
        }
        send(offsets, offset);
    }

    /** Completes once no store runs or waits. */
    synchronized CompletableFuture<Void> idle() {
        return idle;
    }

    private void send(ConsumerOffsetsClient offsets, long offset) {
        CompletableFuture<Void> sent;
        try {
            sent = offsets.storeConsumerOffset(
                    streamId, topicId, partitionId, externalGroup, BigInteger.valueOf(offset));
        } catch (RuntimeException e) {
            sent = CompletableFuture.failedFuture(e);
        }
        sent.whenComplete((ignored, error) -> {
            if (error != null) {
                log.warn(
                        "Failed to store offset {} of split {} as an external offset of consumer group {}: {}",
                        offset,
                        splitId,
                        externalGroup.id(),
                        error.getMessage());
            }
            long next;
            CompletableFuture<Void> drained = null;
            synchronized (this) {
                // A failed store is sent again with the next checkpoint.
                stored = error == null ? offset : NONE;
                next = queued;
                queued = NONE;
                if (next == NONE || next == stored) {
                    storing = false;
                    drained = idle;
                    next = NONE;
                }
            }
            if (drained != null) {
                drained.complete(null);
            } else {
                send(offsets, next);
            }
        });
    }
}
