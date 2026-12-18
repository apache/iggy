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
import org.apache.iggy.message.CommitPolicy;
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
 * A {@link ReaderTransport} that records the offset of each store that succeeds before the future of the request
 * completes, and forgets it when it sends a delete, as the Rust SDK does. A committing read records its end the same
 * way, before the reader takes in the reply, and under {@code OnRead} the reader records each batch that it hands
 * over. Any thread reads the offsets, so each is set before the future that reveals it completes. A cancelled or lost
 * committing read and a store with an unknown outcome record nothing. After a lost read or a seek write with an
 * unknown outcome, the reader forgets an offset that equals its last delivered message, as the Rust SDK does, since
 * either can have stored past it. A lookup of the stored offset records nothing.
 */
final class ReaderTransportWithOffsetTracker implements ReaderTransport {
    private final ReaderTransport transport;
    private final CommitPolicy commitPolicy;
    private final ConcurrentMap<Long, BigInteger> storedOffsets = new ConcurrentHashMap<>();

    ReaderTransportWithOffsetTracker(ReaderTransport transport, CommitPolicy commitPolicy) {
        this.transport = transport;
        this.commitPolicy = commitPolicy;
    }

    /**
     * The offset of the last store, committing read or batch handed over of {@code partitionId}, or empty before one,
     * after a delete was sent, and after it was forgotten.
     */
    Optional<BigInteger> getStoredOffset(long partitionId) {
        return Optional.ofNullable(storedOffsets.get(partitionId));
    }

    /**
     * Records a seek under {@code OnRead} that moved its partition to {@code target}. A seek above offset 0 stored the
     * offset before it. At offset 0 the server holds no offset anymore. Under another policy, or for a target other
     * than an offset, the seek wrote nothing, so nothing is recorded.
     */
    void recordMove(long partitionId, PollingStrategy target) {
        if (!(commitPolicy instanceof CommitPolicy.OnRead) || target.kind() != PollingKind.Offset) {
            return;
        }
        if (target.value().signum() > 0) {
            storedOffsets.put(partitionId, target.value().subtract(BigInteger.ONE));
        } else {
            storedOffsets.remove(partitionId);
        }
    }

    /**
     * Records the last offset of a batch under {@code OnRead} before the reader gives the batch to its caller, as the
     * Rust SDK does, so the caller sees the value with the batch. Its read stored it, or a lost read that the batch
     * reads again did. The returned undo puts the value from before back for a batch that no caller took.
     */
    Runnable recordHandOver(PolledMessages batch) {
        Checkpoint last =
                commitPolicy instanceof CommitPolicy.OnRead ? batch.checkpoint().orElse(null) : null;
        if (last == null) {
            return () -> {};
        }
        long partitionId = last.partitionId();
        BigInteger offset = last.offset();
        BigInteger before = storedOffsets.put(partitionId, offset);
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
     * Forgets the offset of {@code partitionId} if it is {@code delivered}, the last message that the reader delivered,
     * as the Rust SDK does after a lost read or a seek write with an unknown outcome, which can have stored past it.
     */
    void forgetDelivered(long partitionId, Checkpoint delivered) {
        if (delivered != null) {
            storedOffsets.remove(partitionId, delivered.offset());
        }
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
     * Forgets the offset before the delete is sent, as the Rust SDK does, since a delete with an unknown outcome or a
     * cancel can have landed. A refusal leaves the offset on the server, so it comes back unless a newer record
     * replaced it.
     */
    @Override
    public CompletableFuture<Void> delete(long partition, PartitionContext context) {
        BigInteger removed = storedOffsets.remove(partition);
        CompletableFuture<Void> deleted;
        try {
            deleted = transport.delete(partition, context);
        } catch (RuntimeException refused) {
            restore(partition, removed);
            throw refused;
        }
        return deleted.whenComplete((ignored, error) -> {
            if (error != null && !unknownOutcome(error) && !(unwrap(error) instanceof CancellationException)) {
                restore(partition, removed);
            }
        });
    }

    /**
     * Deletes the stored offset if the server holds one, as a move before offset 0 does. As the Rust SDK does, the
     * offset is forgotten once the lookup answers, also when the server holds none, so a value of an earlier
     * assignment that another member deleted goes too. A failed lookup leaves it as it was.
     */
    CompletableFuture<Void> deleteIfStored(long partition, PartitionContext context) {
        return storedOffset(partition).thenCompose(stored -> {
            if (stored.isPresent()) {
                return delete(partition, context);
            }
            storedOffsets.remove(partition);
            return CompletableFuture.completedFuture(null);
        });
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
     * A committing read completes with its reply once the offset that it stored is recorded: the last offset of each
     * section that returned messages. As the Rust SDK records the batch of a read, that end counts also when it is
     * below an offset that the server keeps. The reader takes in the reply only through the returned future, so
     * {@link #getStoredOffset} covers each batch it hands over and a later seek records over it. A cancel of the
     * returned future cancels the read of the transport, so the transport sees the cancel, and that read alone decides
     * whether the cancel won. A cancelled or lost read records nothing, also when the server stored before it answered
     * the cancel.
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

    private void restore(long partition, BigInteger removed) {
        if (removed != null) {
            storedOffsets.putIfAbsent(partition, removed);
        }
    }

    private void recordRead(List<FetchedMessages> sections) {
        for (FetchedMessages section : sections) {
            if (section.recoveryOperationId().isEmpty()
                    && section.status() == FetchedMessages.STATUS_OK
                    && section.count() > 0) {
                storedOffsets.put(section.partitionId(), section.nextOffset().subtract(BigInteger.ONE));
            }
        }
    }
}
