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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * A {@link ReaderTransport} that records the offset of each store that succeeds, and forgets it at each delete that
 * succeeds, before the future of the request completes. A committing read hands over the future of the transport
 * itself, so the reader records its end with {@link #trackRead} before it takes in the reply. Any thread reads the
 * offsets, so each is set before the future that reveals it completes.
 */
final class ReaderTransportWithOffsetTracker implements ReaderTransport {
    private final ReaderTransport transport;
    private final ConcurrentMap<Long, BigInteger> storedOffsets = new ConcurrentHashMap<>();
    private final Set<Long> unsettled = ConcurrentHashMap.newKeySet();

    private final CommitPolicy commitPolicy;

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
        if (target.value().signum() > 0) {
            storedOffsets.put(partitionId, target.value().subtract(BigInteger.ONE));
        } else {
            storedOffsets.remove(partitionId);
        }
    }

    /**
     * Tracks the committing read {@code sent} of {@code targets}. The returned future completes with its reply once the
     * offset that the read stored is recorded: the last offset of each section that returned messages. A read from the
     * next offset starts after the stored offset, so the server stored exactly that end. The server never moves the
     * offset back for a read, so a read from an explicit offset keeps a higher recorded offset. The reader takes in the
     * reply only through the returned future, so {@link #getStoredOffset} covers each batch it hands over and a later
     * seek records over it. A cancel of the returned future does not reach {@code sent}, so the reader cancels
     * {@code sent} itself, and the transport sees the cancel. The server can store until it answers that cancel, so the
     * partitions of a cancelled read stay unsettled until {@link #recordCancelledReads}.
     */
    CompletableFuture<List<FetchedMessages>> trackRead(
            Map<Long, PollingStrategy> targets, CompletableFuture<List<FetchedMessages>> sent) {
        sent.whenComplete((sections, error) -> {
            if (sent.isCancelled()) {
                unsettled.addAll(targets.keySet());
            }
        });
        return sent.thenApply(sections -> {
            sections.stream()
                    .filter(section -> section.status() == FetchedMessages.STATUS_OK
                            && section.count() > 0
                            && section.recoveryOperationId().isEmpty())
                    .forEach(section -> recordRead(targets.get(section.partitionId()), section));
            return sections;
        });
    }

    /**
     * Records what the cancelled committing reads of {@code partitionIds} stored, once the close ended its writes. The
     * reader never sees the reply of a cancelled read, so this looks up the stored offset of each partition that is
     * still unsettled: one that the close neither wrote nor looked up. A partition left out, as one that left the
     * assignment, is not looked up, since another member stores it. A failed lookup records nothing, and the returned
     * future never fails.
     */
    CompletableFuture<Void> recordCancelledReads(Set<Long> partitionIds) {
        return CompletableFuture.allOf(partitionIds.stream()
                .filter(unsettled::contains)
                .map(id -> CompletableFuture.completedFuture(id)
                        .thenCompose(this::storedOffset)
                        .exceptionally(error -> Optional.empty()))
                .toArray(CompletableFuture[]::new));
    }

    @Override
    public CompletableFuture<Void> store(long partition, BigInteger offset, PartitionContext context) {
        return transport.store(partition, offset, context).thenRun(() -> {
            storedOffsets.put(partition, offset);
            unsettled.remove(partition);
        });
    }

    @Override
    public CompletableFuture<Void> delete(long partition, PartitionContext context) {
        return transport.delete(partition, context).thenRun(() -> {
            storedOffsets.remove(partition);
            unsettled.remove(partition);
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

    /**
     * Looks the stored offset up. For an unsettled partition it also records what the cancelled read stored. A
     * committing read never moves the stored offset back, so only an offset above the recorded one is taken: a lower or
     * missing one comes from another writer.
     */
    @Override
    public CompletableFuture<Optional<ConsumerOffsetInfo>> storedOffset(long partition) {
        return transport.storedOffset(partition).thenApply(stored -> {
            if (unsettled.remove(partition)) {
                stored.ifPresent(info -> storedOffsets.merge(partition, info.storedOffset(), BigInteger::max));
            }
            return stored;
        });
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

    private void recordRead(PollingStrategy target, FetchedMessages section) {
        BigInteger end = section.nextOffset().subtract(BigInteger.ONE);
        if (target != null && target.kind() == PollingKind.Next) {
            storedOffsets.put(section.partitionId(), end);
        } else {
            storedOffsets.merge(section.partitionId(), end, BigInteger::max);
        }
    }
}
