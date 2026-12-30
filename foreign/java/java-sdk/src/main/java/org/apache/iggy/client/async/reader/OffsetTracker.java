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
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PolledMessages;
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
import java.util.concurrent.Executor;

import static org.apache.iggy.client.async.reader.ReaderSupport.expected;
import static org.apache.iggy.client.async.reader.ReaderSupport.unknownOutcome;
import static org.apache.iggy.client.async.reader.ReaderSupport.unwrap;

/**
 * Tracks the offset that a reader last stored for each partition, for {@link PartitionReader#lastStoredOffset}. The
 * reader sends its requests through {@link #track}, which records what they stored: a store records its offset once it
 * succeeds, and a committing read records the end of each section that returned messages. Both record before their
 * future completes, so whoever sees the reply also sees the offset. A delete forgets the offset unless the server
 * refused it. A cancelled read and a store or read with an unknown outcome record nothing. A lookup records nothing,
 * except the lookup of the close, which calls {@link #forget} when the server holds no offset. Under {@code OnRead} a
 * seek to offset 0 also calls it, since the server then holds none. Under {@code Manual} and {@code Auto} a seek writes
 * nothing, so the tracked offset stays. Any thread can read the offsets. A batch records nothing when the reader hands
 * it over, because its read already recorded it. So under {@code OnRead} the value can be ahead of the batches handed
 * over.
 */
final class OffsetTracker {
    private final ConcurrentMap<Long, BigInteger> storedOffsets = new ConcurrentHashMap<>();

    /** The tracked offset of {@code partitionId}, or empty if none is tracked. */
    Optional<BigInteger> lastStoredOffset(long partitionId) {
        return Optional.ofNullable(storedOffsets.get(partitionId));
    }

    /**
     * A transport that sends each request through {@code transport} and records in this tracker the offsets that its
     * stores, deletes and committing reads leave on the server.
     */
    ReaderTransport track(ReaderTransport transport) {
        return new OffsetTrackingTransport(transport);
    }

    /**
     * Forgets the offset of {@code partition} if it equals the offset before its next read. A lost read or a seek write
     * with an unknown outcome can have stored past it, so that value is no longer known. The next read starts after the
     * last delivered message, or after the offset that a seek stored, since a seek clears the delivered message. A seek
     * write of an earlier assignment can end after the partition came back as {@code current}, which keeps its value.
     */
    void forgetBeforeExpected(Partition partition, Partition current) {
        BigInteger expected = expected(partition);
        if (expected != null && expected.signum() > 0 && (current == null || current == partition)) {
            storedOffsets.remove(partition.id, expected.subtract(BigInteger.ONE));
        }
    }

    /** Forgets the offset of {@code partitionId}, for when the server holds none. */
    void forget(long partitionId) {
        storedOffsets.remove(partitionId);
    }

    /** Sends each request through {@code transport} and records what its writes and committing reads stored. */
    private final class OffsetTrackingTransport implements ReaderTransport {
        private final ReaderTransport transport;

        OffsetTrackingTransport(ReaderTransport transport) {
            this.transport = transport;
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

        /**
         * Reads through the decoding read of the transport, on {@code decodeExecutor}, and records a committing read
         * as {@link #read} does, from the decoded sections.
         */
        @Override
        public CompletableFuture<List<DecodedSection>> readDecoded(
                Map<Long, PollingStrategy> targets,
                long count,
                boolean commit,
                DeferredPollOptions options,
                Executor decodeExecutor) {
            CompletableFuture<List<DecodedSection>> sent =
                    transport.readDecoded(targets, count, commit, options, decodeExecutor);
            if (!commit) {
                return sent;
            }
            CompletableFuture<List<DecodedSection>> recorded = new CompletableFuture<>() {
                @Override
                public boolean cancel(boolean mayInterruptIfRunning) {
                    return sent.cancel(mayInterruptIfRunning);
                }
            };
            sent.whenComplete((sections, error) -> {
                if (error == null) {
                    recordDecoded(sections);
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
         * was sent is forgotten. A value recorded while the delete was in flight stays, because it
         * came from a later read.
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

        private void recordDecoded(List<DecodedSection> sections) {
            for (DecodedSection section : sections) {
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
