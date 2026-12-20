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

package org.apache.iggy.client.async.reader;

import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static org.apache.iggy.client.async.reader.ReaderSupport.unknownOutcome;
import static org.apache.iggy.client.async.reader.ReaderSupport.unwrap;

/**
 * Tracks the offset that a reader last stored for each partition, for {@link PartitionReader#lastStoredOffset}. The
 * reader sends its requests through {@link #track}, which records what they stored: a store records its offset once it
 * succeeds, and a committing read records the end of each section that returned messages. Both record before their
 * future completes, so whoever sees the reply also sees the offset. A delete forgets the offset unless the server
 * refused it. A cancelled read and a store or read with an unknown outcome record nothing. A lookup records nothing,
 * except the lookup of the close, which calls {@link #forget} when the server holds no offset. Any thread can read the
 * offsets. The reader calls {@link #recordMove} and {@link #recordHandOver} under every policy, and both record only
 * under {@code OnRead}, where seeks and reads store.
 */
final class OffsetTracker {
    private final ConcurrentMap<Long, BigInteger> storedOffsets = new ConcurrentHashMap<>();
    private final boolean onRead;

    OffsetTracker(boolean onRead) {
        this.onRead = onRead;
    }

    /** The tracked offset of {@code partitionId}, or empty if none is tracked. */
    Optional<BigInteger> lastStoredOffset(long partitionId) {
        return Optional.ofNullable(storedOffsets.get(partitionId));
    }

    /**
     * A transport that sends each request through {@code transport} and records in this tracker the offsets that its
     * stores, deletes and committing reads leave on the server.
     */
    ReaderTransport track(ReaderTransport transport) {
        return new OffsetTrackingTransport(transport, storedOffsets);
    }

    /**
     * Records a seek under {@code OnRead} to {@code target}. A seek to an offset above 0 stored the offset before it,
     * and one to offset 0 left the server without an offset. Other targets wrote nothing.
     */
    void recordMove(long partitionId, PollingStrategy target) {
        if (onRead && target.kind() == PollingKind.Offset) {
            if (target.value().signum() > 0) {
                storedOffsets.put(partitionId, target.value().subtract(BigInteger.ONE));
            } else {
                storedOffsets.remove(partitionId);
            }
        }
    }

    /**
     * Records the last offset of {@code batch} under {@code OnRead} before the reader hands it over, so the caller sees
     * the value together with the batch. The read of the batch, or a lost read that it reads again, stored that offset.
     * A higher value stays: a later read already stored past the batch, as for a gap batch handed over after the read
     * that found the gap. The returned undo restores the earlier value for a batch that no caller took, unless a later
     * write changed it.
     */
    Runnable recordHandOver(PolledMessages batch) {
        if (!onRead) {
            return () -> {};
        }
        Checkpoint last = batch.checkpoint().orElse(null);
        if (last == null) {
            return () -> {};
        }

        // The read of the batch usually recorded this offset already, so most batches end here without a bin lock.
        BigInteger tracked = storedOffsets.get(last.partitionId());
        if (tracked != null && tracked.compareTo(last.offset()) >= 0) {
            return () -> {};
        }
        return raise(last.partitionId(), last.offset());
    }

    /** Raises the offset of {@code partitionId} to {@code offset}, and returns the undo of {@link #recordHandOver}. */
    private Runnable raise(long partitionId, BigInteger offset) {
        // Stores and reads record from other threads, so the comparison and the write happen in one step.
        BigInteger[] previous = new BigInteger[1];
        storedOffsets.compute(partitionId, (id, current) -> {
            previous[0] = current;
            return current == null || current.compareTo(offset) < 0 ? offset : current;
        });

        BigInteger before = previous[0];
        if (before != null && before.compareTo(offset) >= 0) {
            return () -> {};
        }
        return () -> {
            // A value that changed since then came from a later write, so it stays.
            if (before == null) {
                storedOffsets.remove(partitionId, offset);
            } else {
                storedOffsets.replace(partitionId, offset, before);
            }
        };
    }

    /**
     * Forgets the offset of {@code partition} if it equals the last message that the reader delivered from it. A lost
     * read or a seek write with an unknown outcome can have stored past it, so that value is no longer known. A seek
     * write of an earlier assignment can end after the partition came back as {@code current}, which keeps its value.
     */
    void forgetDelivered(Partition partition, Partition current) {
        Checkpoint delivered = partition.delivered;
        if (delivered != null && (current == null || current == partition)) {
            storedOffsets.remove(partition.id, delivered.offset());
        }
    }

    /** Forgets the offset of {@code partition}, for when a lookup shows that the server holds none. */
    void forget(long partition) {
        storedOffsets.remove(partition);
    }

    /** Sends each request through {@code transport} and records what its writes and committing reads stored. */
    private static final class OffsetTrackingTransport implements ReaderTransport {
        private final ReaderTransport transport;
        private final ConcurrentMap<Long, BigInteger> storedOffsets;

        OffsetTrackingTransport(ReaderTransport transport, ConcurrentMap<Long, BigInteger> storedOffsets) {
            this.transport = transport;
            this.storedOffsets = storedOffsets;
        }

        @Override
        public boolean group() {
            return transport.group();
        }

        @Override
        public CompletableFuture<List<List<Long>>> groups(List<Long> partitions) {
            return transport.groups(partitions);
        }

        /**
         * Records the end of each section of a committing read that returned messages, then completes
         * with the reply, so the reader never hands over a batch before its offset is recorded. The end
         * is recorded even when the server already held a higher offset. A cancel of the returned
         * future cancels the read of the transport, which decides whether the cancel won. A cancelled
         * or failed read records nothing, even when the server stored before it answered.
         */
        @Override
        public CompletableFuture<List<FetchedMessages>> read(
                Map<Long, PollingStrategy> targets, long count, boolean commit, DeferredPollOptions options) {
            CompletableFuture<List<FetchedMessages>> sent = transport.read(targets, count, commit, options);
            if (!commit) {
                return sent;
            }
            CompletableFuture<List<FetchedMessages>> recorded = new CompletableFuture<>() {
                @Override
                public boolean cancel(boolean mayInterruptIfRunning) {
                    return sent.cancel(mayInterruptIfRunning);
                }
            };
            sent.whenComplete((sections, error) -> {
                if (error == null) {
                    recordRead(sections);
                    recorded.complete(sections);
                } else {
                    recorded.completeExceptionally(error);
                }
            });
            return recorded;
        }

        @Override
        public CompletableFuture<PolledMessages> poll(
                long partition, PollingStrategy strategy, long count, DeferredPollOptions options) {
            return transport.poll(partition, strategy, count, options);
        }

        @Override
        public CompletableFuture<PartitionContext> pollContext(
                long partition, PollingStrategy strategy, long count, DeferredPollOptions options) {
            return transport.pollContext(partition, strategy, count, options);
        }

        @Override
        public CompletableFuture<Void> store(long partition, BigInteger offset, PartitionContext context) {
            return transport.store(partition, offset, context).whenComplete((ignored, error) -> {
                if (error == null) {
                    storedOffsets.put(partition, offset);
                }
            });
        }

        /**
         * Forgets the offset once the delete completes, unless the server refused it, since a delete
         * with an unknown outcome or a cancel can have landed. Only the value tracked when the delete
         * was sent is forgotten. A value recorded while the delete was in flight stays: it came from a
         * later read, or from a batch handed over during the seek, which the seek clears once its
         * delete succeeds or ends with an unknown outcome.
         */
        @Override
        public CompletableFuture<Void> delete(long partition, PartitionContext context) {
            BigInteger before = storedOffsets.get(partition);
            return transport.delete(partition, context).whenComplete((ignored, error) -> {
                boolean mayHaveLanded =
                        error == null || unknownOutcome(error) || unwrap(error) instanceof CancellationException;
                if (mayHaveLanded && before != null) {
                    storedOffsets.remove(partition, before);
                }
            });
        }

        @Override
        public BigInteger metadataWatermark() {
            return transport.metadataWatermark();
        }

        @Override
        public CompletableFuture<Optional<ConsumerOffsetInfo>> storedOffset(long partition) {
            return transport.storedOffset(partition);
        }

        @Override
        public CompletableFuture<Void> join() {
            return transport.join();
        }

        @Override
        public CompletableFuture<Optional<ConsumerGroupAssignment>> assignment() {
            return transport.assignment();
        }

        @Override
        public CompletableFuture<Void> leave() {
            return transport.leave();
        }

        @Override
        public CompletableFuture<Void> abandon(long operationId) {
            return transport.abandon(operationId);
        }

        @Override
        public CompletableFuture<Void> cancelledReadsSettled() {
            return transport.cancelledReadsSettled();
        }

        @Override
        public CompletableFuture<Void> abandonLost() {
            return transport.abandonLost();
        }

        @Override
        public Optional<TopicDirectory> directory() {
            return transport.directory();
        }

        private void recordRead(List<FetchedMessages> sections) {
            for (FetchedMessages section : sections) {
                if (section.recoveryOperationId().isEmpty()
                        && section.status() == FetchedMessages.STATUS_OK
                        && section.count() > 0) {
                    storedOffsets.put(
                            section.partitionId(), section.nextOffset().subtract(BigInteger.ONE));
                }
            }
        }
    }
}
