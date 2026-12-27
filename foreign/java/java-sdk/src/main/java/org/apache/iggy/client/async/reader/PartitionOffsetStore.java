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

import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.partition.PartitionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.apache.iggy.client.async.reader.ReaderSupport.cancel;
import static org.apache.iggy.client.async.reader.ReaderSupport.closedError;
import static org.apache.iggy.client.async.reader.ReaderSupport.complete;
import static org.apache.iggy.client.async.reader.ReaderSupport.installedContext;
import static org.apache.iggy.client.async.reader.ReaderSupport.notOwned;
import static org.apache.iggy.client.async.reader.ReaderSupport.outcome;
import static org.apache.iggy.client.async.reader.ReaderSupport.releaseUnknown;
import static org.apache.iggy.client.async.reader.ReaderSupport.settle;
import static org.apache.iggy.client.async.reader.ReaderSupport.storeDue;
import static org.apache.iggy.client.async.reader.ReaderSupport.unwrap;

/**
 * Serializes manual commits and automatic offset stores per partition on the reader loop, keeping a single forward-only
 * highest-stored offset per generation and re-verifying partition ownership after every owner poll.
 */
final class PartitionOffsetStore {
    private static final Logger log = LoggerFactory.getLogger(PartitionReader.class);

    private final ReaderTransport transport;
    private final PollOptions options;
    private final Optional<AutoCommit> autoCommit;
    private final ScheduledExecutorService loop;
    private final long retryIntervalNanos;
    private final Map<Long, Partition> partitions;
    private final Map<Long, Partition> left;
    private final BooleanSupplier untilClose;
    private final BooleanSupplier untilCloseBudget;
    private final OwnerLossHandler onOwnerLost;
    private final Set<CompletableFuture<Void>> queuedCommits = new HashSet<>();

    private CompletableFuture<Void> flushing;
    private boolean flushAgain;
    private ScheduledFuture<?> flushRetry;

    @SuppressWarnings("checkstyle:ParameterNumber")
    PartitionOffsetStore(
            ReaderTransport transport,
            PollOptions options,
            Optional<AutoCommit> autoCommit,
            ScheduledExecutorService loop,
            long retryIntervalNanos,
            Map<Long, Partition> partitions,
            Map<Long, Partition> left,
            BooleanSupplier untilClose,
            BooleanSupplier untilCloseBudget,
            OwnerLossHandler onOwnerLost) {
        this.transport = transport;
        this.options = options;
        this.autoCommit = autoCommit;
        this.loop = loop;
        this.retryIntervalNanos = retryIntervalNanos;
        this.partitions = partitions;
        this.left = left;
        this.untilClose = untilClose;
        this.untilCloseBudget = untilCloseBudget;
        this.onOwnerLost = onOwnerLost;
    }

    void beginClose() {
        cancelPendingRetry();
        queuedCommits.forEach(commit -> commit.completeExceptionally(closedError()));
        queuedCommits.clear();
    }

    private void cancelPendingRetry() {
        cancel(flushRetry);
        flushRetry = null;
    }

    CompletableFuture<Void> commit(Partition partition, Checkpoint checkpoint, CompletableFuture<Void> callerFuture) {
        if (!partition.delivered(checkpoint) || partition.isAtOrBelowCommitted(checkpoint.offset())) {
            return CompletableFuture.completedFuture(null);
        }
        long generation = partition.generation;
        BooleanSupplier retries = () -> !callerFuture.isCancelled() && untilClose.getAsBoolean();
        if (partition.storing != null && !partition.storing.isDone()) {
            queuedCommits.add(callerFuture);
        }
        return enqueueWrite(
                partition,
                () -> {
                    queuedCommits.remove(callerFuture);
                    return retries.getAsBoolean();
                },
                () -> {
                    if (assignedOrLeft(partition.id) != partition
                            || partition.generation != generation
                            || !partition.delivered(checkpoint)
                            || partition.isAtOrBelowCommitted(checkpoint.offset())) {
                        return CompletableFuture.completedFuture(null);
                    }
                    PartitionContext context = storeContext(partition, checkpoint);
                    return owned(partition, checkpoint.offset(), context, ReaderTransport::store, retries)
                            .exceptionallyCompose(error -> releaseUnknown(transport, error))
                            .thenCompose(ignored -> recordCommit(partition, checkpoint, generation));
                });
    }

    private CompletableFuture<Void> recordCommit(Partition partition, Checkpoint checkpoint, long generation) {
        try {
            return CompletableFuture.runAsync(
                    () -> {
                        if (assignedOrLeft(partition.id) == partition) {
                            partition.recordStored(checkpoint, generation);
                            settle(left, partition);
                        }
                    },
                    loop);
        } catch (RejectedExecutionException stopped) {
            return CompletableFuture.completedFuture(null);
        }
    }

    void count(Partition partition, Checkpoint checkpoint, long messages, boolean endsBatch) {
        if (autoCommit.isEmpty()) {
            return;
        }
        if (partition.isAtOrBelowCommitted(checkpoint.offset())) {
            return;
        }
        boolean advances = partition.counted == null || checkpoint.offset().compareTo(partition.counted.offset()) > 0;
        if (advances) {
            partition.counted = checkpoint;
        }
        if (left.get(partition.id) == partition) {
            // The handoff waits for this store, so it does not wait for the interval or the event of the policy. A
            // flush in flight stores only the latest counted position after it.
            if (advances) {
                flush();
            }
            return;
        }
        partition.sinceStore += messages;
        if (storeDue(autoCommit.get(), partition.sinceStore, endsBatch)) {
            flush();
        }
    }

    /** Stores the counted positions once the store in flight ends. */
    void flush() {
        if (!untilClose.getAsBoolean()) {
            return;
        }
        if (flushing != null) {
            flushAgain = true;
            return;
        }
        cancelPendingRetry();
        flushing = storeCounted(untilClose);
        flushing.whenCompleteAsync(
                (ignored, error) -> {
                    flushing = null;
                    if (error != null) {
                        log.error(
                                "Failed to store the counted offsets of a reader: {}",
                                unwrap(error).getMessage());
                    }
                    if (!untilClose.getAsBoolean()) {
                        flushAgain = false;
                        return;
                    }
                    if (flushAgain) {
                        flushAgain = false;
                        flush();
                    } else if (error != null && left.values().stream().anyMatch(ReaderSupport::storable)) {
                        // The handoff waits for these stores, so they go again without waiting for the policy.
                        cancelPendingRetry();
                        try {
                            flushRetry = loop.schedule(
                                    () -> {
                                        if (untilClose.getAsBoolean()) {
                                            flush();
                                        }
                                    },
                                    retryIntervalNanos,
                                    TimeUnit.NANOSECONDS);
                        } catch (RejectedExecutionException closedReader) {
                            log.debug("The reader is closed: {}", closedReader.getMessage());
                        }
                    }
                },
                loop);
    }

    /** With {@code Auto}, waits for any active flush and sends the final store of each partition. */
    CompletableFuture<Void> flushThen() {
        if (autoCommit.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> pending = flushing == null ? CompletableFuture.completedFuture(null) : flushing;
        return pending.handle((ignored, error) -> null)
                .thenComposeAsync(ignored -> storeCounted(untilCloseBudget), loop);
    }

    /** Stores the counted positions of the partitions that left, then of the assigned ones, one at a time. */
    private CompletableFuture<Void> storeCounted(BooleanSupplier retries) {
        List<Partition> targets = new ArrayList<>();
        left.values().stream().filter(ReaderSupport::storable).forEach(targets::add);
        partitions.values().stream().filter(Partition::hasPendingStore).forEach(targets::add);
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        List<Throwable> failures = new ArrayList<>();
        for (Partition partition : targets) {
            chain = chain.thenCompose(ignored -> storePartitionCounted(partition, retries)
                    .handle((stored, error) -> {
                        if (error != null) {
                            failures.add(unwrap(error));
                        }
                        return null;
                    }));
        }
        return chain.thenCompose(ignored -> outcome(failures.isEmpty() ? null : failures.get(0)));
    }

    private boolean canStore(Partition partition) {
        if (partitions.get(partition.id) == partition) {
            return partition.hasPendingStore();
        }
        return left.get(partition.id) == partition && ReaderSupport.storable(partition);
    }

    private CompletableFuture<Void> storePartitionCounted(Partition partition, BooleanSupplier retries) {
        return enqueueWrite(partition, () -> true, () -> {
            if (!canStore(partition)) {
                return CompletableFuture.completedFuture(null);
            }
            Checkpoint checkpoint = partition.counted;
            long generation = partition.generation;
            PartitionContext context = storeContext(partition, checkpoint);
            long sinceStore = Optional.ofNullable(partitions.get(partition.id))
                    .map(assigned -> assigned.sinceStore)
                    .orElse(0L);
            return owned(partition, checkpoint.offset(), context, ReaderTransport::store, retries)
                    .exceptionallyCompose(error -> releaseUnknown(transport, error))
                    .handleAsync(
                            (stored, error) -> {
                                if (error != null) {
                                    if (notOwned(error)) {
                                        // The server handed the partition over, so no later store of it can succeed.
                                        left.remove(partition.id, partition);
                                    }
                                    return CompletableFuture.<Void>failedFuture(unwrap(error));
                                }
                                if (assignedOrLeft(partition.id) == partition
                                        && partition.generation == generation
                                        && partition.delivered(checkpoint)) {
                                    partition.recordStored(checkpoint, generation);
                                    partition.sinceStore = Math.max(0, partition.sinceStore - sinceStore);
                                    settle(left, partition);
                                }
                                return CompletableFuture.<Void>completedFuture(null);
                            },
                            loop)
                    .thenCompose(done -> done);
        });
    }

    private CompletableFuture<Void> enqueueWrite(
            Partition partition, BooleanSupplier allowStart, Supplier<CompletableFuture<Void>> writeAction) {
        CompletableFuture<Void> previous = partition.storing;
        CompletableFuture<Void> gate = new CompletableFuture<>();
        partition.storing = gate;
        CompletableFuture<Void> result = new CompletableFuture<>();
        Runnable launch = () -> {
            if (!allowStart.getAsBoolean()) {
                releaseGate(partition, gate);
                IggyClientException closed = untilClose.getAsBoolean() ? null : closedError();
                result.completeExceptionally(closed != null ? closed : new CancellationException());
                return;
            }
            CompletableFuture<Void> write;
            try {
                write = writeAction.get();
            } catch (RuntimeException error) {
                releaseGate(partition, gate);
                result.completeExceptionally(error);
                return;
            }
            write.whenComplete((ignored, error) -> finishWrite(partition, gate, result, error));
        };
        if (previous == null || previous.isDone()) {
            launch.run();
        } else {
            previous.whenComplete((ignored, error) -> {
                try {
                    loop.execute(launch);
                } catch (RejectedExecutionException closedReader) {
                    gate.complete(null);
                    result.completeExceptionally(closedError());
                }
            });
        }
        return result;
    }

    private void finishWrite(
            Partition partition, CompletableFuture<Void> gate, CompletableFuture<Void> result, Throwable error) {
        Runnable done = () -> {
            releaseGate(partition, gate);
            complete(result, error);
        };
        try {
            loop.execute(done);
        } catch (RejectedExecutionException closedReader) {
            gate.complete(null);
            complete(result, error);
        }
    }

    private static void releaseGate(Partition partition, CompletableFuture<Void> gate) {
        if (partition.storing == gate) {
            partition.storing = null;
        }
        gate.complete(null);
    }

    /** The context of an offset write of {@code partition} from {@code source}, as {@link PartitionOwners#write}. */
    PartitionContext writeContext(Partition partition, PartitionContext source) {
        return partition.owners.write(source, partition.context, transport.metadataWatermark());
    }

    private PartitionContext storeContext(Partition partition, Checkpoint checkpoint) {
        return partitions.get(partition.id) == partition || !partition.owners.lost(partition.context)
                ? writeContext(partition, checkpoint.context())
                // Owner generation 0 could bind to a later owner of this member and move its offset back.
                : checkpoint.context();
    }

    /** The partition of the assignment, or the one that left it and can still store, or null. */
    Partition assignedOrLeft(long id) {
        Partition partition = partitions.get(id);
        return partition != null ? partition : left.get(id);
    }

    /**
     * Sends {@code write}. A refusal as not the owner is no leave either: the session can have changed after the write
     * took its context, or a rebalance gave the partition to the member at an op that no reply of the client named. So
     * after such a refusal, if a poll returns the context of the owner that the server installed, and that
     * context serves the incarnation of the write, the write goes once more with its owner and op. Otherwise the
     * refusal stands.
     */
    CompletableFuture<Void> owned(
            Partition partition,
            BigInteger offset,
            PartitionContext context,
            ReaderSupport.OffsetWrite write,
            BooleanSupplier retries) {
        long expectedEpoch = partition.assignmentEpoch;
        return write.write(transport, partition.id, offset, context).exceptionallyCompose(error -> {
            Throwable failure = unwrap(error);
            if (!notOwned(failure)) {
                return CompletableFuture.failedFuture(failure);
            }
            return onLoop(
                    () -> {
                        if (!stillAssigned(partition, expectedEpoch, retries)) {
                            return CompletableFuture.failedFuture(failure);
                        }
                        onOwnerLost.onOwnerLost(partition);
                        return installedContext(transport, options, partition.id, loop, retryIntervalNanos, retries)
                                .thenCompose(found -> ReaderSupport.reowned(context, found)
                                        .map(owner -> onLoop(
                                                () -> stillAssigned(partition, expectedEpoch, retries)
                                                        ? write.write(transport, partition.id, offset, owner)
                                                        : CompletableFuture.failedFuture(failure),
                                                failure))
                                        .orElseGet(() -> CompletableFuture.failedFuture(failure)));
                    },
                    failure);
        });
    }

    private boolean stillAssigned(Partition partition, long expectedEpoch, BooleanSupplier retries) {
        return retries.getAsBoolean()
                && partitions.get(partition.id) == partition
                && partition.assignmentEpoch == expectedEpoch;
    }

    private CompletableFuture<Void> onLoop(Supplier<CompletableFuture<Void>> action, Throwable refusal) {
        try {
            return CompletableFuture.supplyAsync(action, loop).thenCompose(result -> result);
        } catch (RejectedExecutionException stopped) {
            return CompletableFuture.failedFuture(refusal);
        }
    }

    @FunctionalInterface
    interface OwnerLossHandler {
        void onOwnerLost(Partition partition);
    }
}
