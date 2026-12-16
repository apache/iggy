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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * A {@link ReaderTransport} that records the offset of each store that succeeds, and forgets it at each delete that
 * succeeds, before the future of the request completes. A committing read hands over the future of the transport
 * itself, so the reader records its end with {@link #trackRead} before it takes in the reply. Any thread reads the
 * offsets, so each is set before the future that reveals it completes. A cancelled or lost committing read and a write
 * with an unknown outcome record nothing, as in the Rust SDK: the offset of their partitions stays as it was until a
 * later write or read that succeeds. A lookup of the stored offset records nothing either.
 */
final class ReaderTransportWithOffsetTracker implements ReaderTransport {
    private final ReaderTransport transport;
    private final CommitPolicy commitPolicy;
    // Written under the lock of the tracker, read without it.
    private final ConcurrentMap<Long, BigInteger> storedOffsets = new ConcurrentHashMap<>();

    ReaderTransportWithOffsetTracker(ReaderTransport transport, CommitPolicy commitPolicy) {
        this.transport = transport;
        this.commitPolicy = commitPolicy;
    }

    /**
     * The offset of the last store or committing read of {@code partitionId} that succeeded, or empty before one or
     * after a delete.
     */
    Optional<BigInteger> getStoredOffset(long partitionId) {
        return Optional.ofNullable(storedOffsets.get(partitionId));
    }

    /**
     * Records a seek under {@code OnRead} that moved its partition to {@code target}. A seek above offset 0 stored the
     * offset before it. At offset 0 the server holds no offset any more. Under another policy, or for a target other
     * than an offset, the seek wrote nothing, so nothing is recorded.
     */
    void recordMove(long partitionId, PollingStrategy target) {
        if (!(commitPolicy instanceof CommitPolicy.OnRead) || target.kind() != PollingKind.Offset) {
            return;
        }
        synchronized (this) {
            record(
                    partitionId,
                    target.value().signum() > 0
                            ? Optional.of(target.value().subtract(BigInteger.ONE))
                            : Optional.empty());
        }
    }

    /**
     * Tracks the committing read {@code sent} of {@code targets}. The returned future completes with its reply once the
     * offset that the read stored is recorded: the last offset of each section that returned messages. A read from the
     * next offset starts after the stored offset, so the server stored exactly that end. The server never moves the
     * offset back for a read, so a read from an explicit offset keeps a higher known offset. The reader takes in the
     * reply only through the returned future, so {@link #getStoredOffset} covers each batch it hands over and a later
     * seek records over it. A cancel of the returned future does not reach {@code sent}, so the reader cancels
     * {@code sent} itself, and the transport sees the cancel. A cancelled or lost read records nothing, also when the
     * server stored before it answered the cancel.
     */
    CompletableFuture<List<FetchedMessages>> trackRead(
            Map<Long, PollingStrategy> targets, CompletableFuture<List<FetchedMessages>> sent) {
        return sent.whenComplete((sections, error) -> {
            if (error == null) {
                recordRead(targets, sections);
            }
        });
    }

    @Override
    public CompletableFuture<Void> store(long partition, BigInteger offset, PartitionContext context) {
        return transport
                .store(partition, offset, context)
                .whenComplete((ignored, error) -> recordWrite(partition, Optional.of(offset), error));
    }

    @Override
    public CompletableFuture<Void> delete(long partition, PartitionContext context) {
        return transport
                .delete(partition, context)
                .whenComplete((ignored, error) -> recordWrite(partition, Optional.empty(), error));
    }

    @Override
    public boolean group() {
        return transport.group();
    }

    @Override
    public CompletableFuture<List<List<Long>>> groups(List<Long> partitions) {
        return transport.groups(partitions);
    }

    @Override
    public CompletableFuture<List<FetchedMessages>> read(
            Map<Long, PollingStrategy> targets, long count, boolean commit, DeferredPollOptions options) {
        return transport.read(targets, count, commit, options);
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

    private synchronized void recordRead(Map<Long, PollingStrategy> targets, List<FetchedMessages> sections) {
        for (FetchedMessages section : sections) {
            long partition = section.partitionId();
            if (section.recoveryOperationId().isEmpty()
                    && section.status() == FetchedMessages.STATUS_OK
                    && section.count() > 0) {
                BigInteger end = section.nextOffset().subtract(BigInteger.ONE);
                PollingStrategy target = targets.get(partition);
                if (target != null && target.kind() == PollingKind.Next) {
                    record(partition, Optional.of(end));
                } else {
                    recordAtLeast(partition, end);
                }
            }
        }
    }

    private synchronized void recordWrite(long partition, Optional<BigInteger> offset, Throwable error) {
        if (error == null) {
            record(partition, offset);
        }
    }

    // Guarded by this.
    private void record(long partition, Optional<BigInteger> offset) {
        offset.ifPresentOrElse(value -> storedOffsets.put(partition, value), () -> storedOffsets.remove(partition));
    }

    // Guarded by this. A committing read stores at least up to its end, and it never moves the stored offset back.
    private void recordAtLeast(long partition, BigInteger end) {
        storedOffsets.merge(partition, end, BigInteger::max);
    }
}
