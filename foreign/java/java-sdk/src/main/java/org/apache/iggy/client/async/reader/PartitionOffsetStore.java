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
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.partition.PartitionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.apache.iggy.client.async.reader.ReaderSupport.cancel;
import static org.apache.iggy.client.async.reader.ReaderSupport.closedError;
import static org.apache.iggy.client.async.reader.ReaderSupport.complete;
import static org.apache.iggy.client.async.reader.ReaderSupport.installedContext;
import static org.apache.iggy.client.async.reader.ReaderSupport.invalid;
import static org.apache.iggy.client.async.reader.ReaderSupport.notOwned;
import static org.apache.iggy.client.async.reader.ReaderSupport.outcome;
import static org.apache.iggy.client.async.reader.ReaderSupport.releaseUnknown;
import static org.apache.iggy.client.async.reader.ReaderSupport.settle;
import static org.apache.iggy.client.async.reader.ReaderSupport.storeDue;
import static org.apache.iggy.client.async.reader.ReaderSupport.unwrap;

/**
 * Serializes manual commits and automatic offset stores per partition on the reader loop, merging pipelined commits
 * of the same generation, keeping a single forward-only highest-stored offset per generation, and re-verifying
 * partition ownership after every owner poll.
 */
final class PartitionOffsetStore {
    static final int MAX_CONCURRENT_AUTO_STORES = 16;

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
    private volatile long commitOwnerReadBudgetNanos = PartitionReader.CLOSE_BUDGET.toNanos();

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

    void commitOwnerReadBudget(Duration budget) {
        this.commitOwnerReadBudgetNanos = budget.toNanos();
    }

    void beginClose() {
        cancelPendingRetry();
        IggyClientException closing = closedError();
        failPendingCommits(partitions.values(), closing);
        failPendingCommits(left.values(), closing);
    }

    private static void failPendingCommits(Iterable<Partition> targets, IggyClientException closing) {
        for (Partition partition : targets) {
            failQueuedCommits(partition, closing);
        }
    }

    private static void failQueuedCommits(Partition partition, Throwable error) {
        while (!partition.pendingCommits.isEmpty()) {
            PendingCommit pending = partition.pendingCommits.pollFirst();
            pending.cancelTimeout();
            pending.result().completeExceptionally(error);
            pending.callerFuture().completeExceptionally(error);
        }
    }

    private void cancelPendingRetry() {
        cancel(flushRetry);
        flushRetry = null;
    }

    CompletableFuture<Void> commit(Partition partition, Checkpoint checkpoint, CompletableFuture<Void> callerFuture) {
        if (!partition.delivered(checkpoint) || partition.isAtOrBelowCommitted(checkpoint.offset())) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        long budgetNanos = Math.max(0L, commitOwnerReadBudgetNanos);
        long deadlineNanos = System.nanoTime() + budgetNanos;
        PendingCommit pending =
                new PendingCommit(checkpoint, partition.generation, callerFuture, result, deadlineNanos);
        partition.pendingCommits.addLast(pending);
        scheduleOrDrain(partition);
        if (partition.pendingCommits.contains(pending)) {
            try {
                pending.setTimeout(loop.schedule(
                        () -> {
                            if (partition.pendingCommits.remove(pending)) {
                                Throwable error = pending.callerFuture().isCancelled()
                                        ? new CancellationException()
                                        : new IggyTimeoutException(
                                                "Timed out waiting to store offset for partition " + partition.id);
                                pending.result().completeExceptionally(error);
                            }
                        },
                        Math.max(0L, deadlineNanos - System.nanoTime()),
                        TimeUnit.NANOSECONDS));
            } catch (RejectedExecutionException closedReader) {
                if (partition.pendingCommits.remove(pending)) {
                    pending.result().completeExceptionally(closedError());
                }
            }
        }
        return result;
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

    /**
     * With {@code Auto}, waits for any active flush and sends the final store of each partition. For a group reader,
     * also waits for any in-flight manual commit gates to settle before the caller sends {@code LeaveGroup}.
     */
    CompletableFuture<Void> flushThen() {
        if (autoCommit.isEmpty()) {
            return transport.group() ? storingSettled() : CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> pending = flushing == null ? CompletableFuture.completedFuture(null) : flushing;
        CompletableFuture<Void> stored = pending.handle((ignored, error) -> null)
                .thenComposeAsync(ignored -> storeCounted(untilCloseBudget), loop);
        if (!transport.group()) {
            return stored;
        }
        return stored.handle((ignored, error) -> error)
                .thenComposeAsync(storeError -> storingSettled().thenCompose(ignored -> outcome(storeError)), loop);
    }

    /** Completes once every currently active per-partition store gate has settled, ignoring individual errors. */
    CompletableFuture<Void> storingSettled() {
        List<CompletableFuture<Void>> active = new ArrayList<>();
        collectActiveGates(partitions.values(), active);
        collectActiveGates(left.values(), active);
        return active.isEmpty()
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.allOf(active.toArray(CompletableFuture[]::new));
    }

    private static void collectActiveGates(Iterable<Partition> source, List<CompletableFuture<Void>> active) {
        for (Partition partition : source) {
            CompletableFuture<Void> gate = partition.storing;
            if (gate != null && !gate.isDone()) {
                active.add(gate.handle((ignored, error) -> null));
            }
        }
    }

    /** Stores the counted positions of the partitions that left, then of the assigned ones, with bounded fan-out. */
    private CompletableFuture<Void> storeCounted(BooleanSupplier retries) {
        List<Partition> targets = new ArrayList<>();
        left.values().stream().filter(ReaderSupport::storable).forEach(targets::add);
        partitions.values().stream().filter(Partition::hasPendingStore).forEach(targets::add);
        if (targets.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger nextIndex = new AtomicInteger();
        AtomicInteger inFlight = new AtomicInteger();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        Runnable launchMore = new Runnable() {
            @Override
            public void run() {
                while (inFlight.get() < MAX_CONCURRENT_AUTO_STORES) {
                    int index = nextIndex.getAndIncrement();
                    if (index >= targets.size()) {
                        if (inFlight.get() == 0) {
                            complete(done, firstFailure.get());
                        }
                        return;
                    }
                    inFlight.incrementAndGet();
                    Partition partition = targets.get(index);
                    storePartitionCounted(partition, retries).whenComplete((ignored, error) -> {
                        if (error != null) {
                            firstFailure.compareAndSet(null, unwrap(error));
                        }
                        inFlight.decrementAndGet();
                        try {
                            loop.execute(this);
                        } catch (RejectedExecutionException closedReader) {
                            if (inFlight.get() == 0) {
                                complete(done, firstFailure.get());
                            }
                        }
                    });
                }
            }
        };
        launchMore.run();
        return done;
    }

    private boolean canStore(Partition partition) {
        if (partitions.get(partition.id) == partition) {
            return partition.hasPendingStore();
        }
        return left.get(partition.id) == partition && ReaderSupport.storable(partition);
    }

    private CompletableFuture<Void> storePartitionCounted(Partition partition, BooleanSupplier retries) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (partition.pendingAutoStore == null) {
            partition.pendingAutoStore = new PendingAutoStore(retries);
        } else {
            partition.pendingAutoStore.setRetries(retries);
        }
        partition.pendingAutoStore.addWaiter(result);
        scheduleOrDrain(partition);
        return result;
    }

    private void scheduleOrDrain(Partition partition) {
        CompletableFuture<Void> active = partition.storing;
        if (active == null || active.isDone()) {
            if (active != null) {
                partition.storing = null;
            }
            drainPartition(partition);
            return;
        }
        if (partition.drainScheduled) {
            return;
        }
        partition.drainScheduled = true;
        active.whenComplete((ignored, error) -> {
            try {
                loop.execute(() -> {
                    partition.drainScheduled = false;
                    if (partition.storing == active) {
                        partition.storing = null;
                    }
                    drainPartition(partition);
                });
            } catch (RejectedExecutionException closedReader) {
                partition.drainScheduled = false;
                failQueuedCommits(partition, closedError());
                failPendingAutoStore(partition, closedError());
            }
        });
    }

    private static void failPendingAutoStore(Partition partition, Throwable error) {
        PendingAutoStore autoStore = partition.pendingAutoStore;
        if (autoStore != null) {
            partition.pendingAutoStore = null;
            autoStore.waiters().forEach(waiter -> waiter.completeExceptionally(error));
        }
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private void drainPartition(Partition partition) {
        if (partition.storing != null && !partition.storing.isDone()) {
            scheduleOrDrain(partition);
            return;
        }
        partition.storing = null;
        if (!untilClose.getAsBoolean()) {
            failQueuedCommits(partition, closedError());
        } else if (launchMergedCommits(partition)) {
            return;
        }
        PendingAutoStore autoStore = partition.pendingAutoStore;
        if (autoStore == null) {
            return;
        }
        partition.pendingAutoStore = null;
        if (!canStore(partition)) {
            autoStore.waiters().forEach(waiter -> waiter.complete(null));
            return;
        }
        launchAutoStore(partition, autoStore);
    }

    /**
     * Evaluates queued manual commits in order, failing stale/unassigned ones and merging all valid commits of the
     * current generation into a single store RPC for the highest offset. Returns true if a store was launched.
     */
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private boolean launchMergedCommits(Partition partition) {
        List<PendingCommit> batch = null;
        PendingCommit highest = null;
        long batchDeadlineNanos = 0;
        long targetGeneration = 0;
        while (!partition.pendingCommits.isEmpty()) {
            PendingCommit next = partition.pendingCommits.peekFirst();
            if (next.callerFuture().isCancelled()) {
                partition.pendingCommits.pollFirst();
                next.cancelTimeout();
                next.result().completeExceptionally(new CancellationException());
                continue;
            }
            if (System.nanoTime() - next.deadlineNanos() >= 0) {
                partition.pendingCommits.pollFirst();
                next.cancelTimeout();
                next.result()
                        .completeExceptionally(new IggyTimeoutException(
                                "Timed out waiting to store offset for partition " + partition.id));
                continue;
            }
            if (batch != null && next.generation() != targetGeneration) {
                break;
            }
            partition.pendingCommits.pollFirst();
            next.cancelTimeout();
            Throwable invalidReason = validateQueuedCommit(partition, next);
            if (invalidReason != null) {
                next.result().completeExceptionally(invalidReason);
                continue;
            }
            if (partition.isAtOrBelowCommitted(next.checkpoint().offset())) {
                next.result().complete(null);
                continue;
            }
            if (batch == null) {
                batch = new ArrayList<>();
                targetGeneration = next.generation();
                highest = next;
                batchDeadlineNanos = next.deadlineNanos();
            } else {
                if (next.checkpoint().offset().compareTo(highest.checkpoint().offset()) > 0) {
                    highest = next;
                }
                if (next.deadlineNanos() - batchDeadlineNanos > 0) {
                    batchDeadlineNanos = next.deadlineNanos();
                }
            }
            batch.add(next);
        }
        if (batch == null) {
            return false;
        }
        List<PendingCommit> merged = batch;
        Checkpoint target = highest.checkpoint();
        long generation = targetGeneration;
        long deadline = batchDeadlineNanos;
        BooleanSupplier retries =
                () -> anyUncancelled(merged) && untilClose.getAsBoolean() && System.nanoTime() - deadline < 0;
        CompletableFuture<Void> gate = new CompletableFuture<>();
        partition.storing = gate;
        CompletableFuture<Void> write;
        try {
            PartitionContext context = storeContext(partition, target);
            write = owned(partition, target.offset(), context, ReaderTransport::store, retries)
                    .exceptionallyCompose(error -> releaseUnknown(transport, error));
        } catch (RuntimeException error) {
            finishCommitBatch(partition, gate, merged, target, generation, error);
            return true;
        }
        write.whenComplete((ignored, error) -> finishCommitBatch(partition, gate, merged, target, generation, error));
        return true;
    }

    private Throwable validateQueuedCommit(Partition partition, PendingCommit commit) {
        if (assignedOrLeft(partition.id) != partition) {
            return transport.group()
                    ? new IggyServerException(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED.getCode())
                    : invalid("This reader does not read partition " + partition.id);
        }
        if (partition.generation != commit.generation()) {
            return partition.ungranted
                    ? new IggyServerException(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED.getCode())
                    : invalid("Partition " + partition.id + " moved to a new generation before commit");
        }
        if (!partition.delivered(commit.checkpoint())) {
            return invalid("This reader did not deliver "
                    + commit.checkpoint()
                    + " in the current generation of its partition");
        }
        return null;
    }

    private static boolean anyUncancelled(List<PendingCommit> batch) {
        for (PendingCommit commit : batch) {
            if (!commit.callerFuture().isCancelled()) {
                return true;
            }
        }
        return false;
    }

    private void finishCommitBatch(
            Partition partition,
            CompletableFuture<Void> gate,
            List<PendingCommit> batch,
            Checkpoint target,
            long generation,
            Throwable error) {
        Runnable done = () -> {
            if (error == null && assignedOrLeft(partition.id) == partition) {
                partition.recordStored(target, generation);
                settle(left, partition);
            }
            if (partition.storing == gate) {
                partition.storing = null;
            }
            gate.complete(null);
            for (PendingCommit commit : batch) {
                complete(commit.result(), error);
            }
            drainPartition(partition);
        };
        try {
            loop.execute(done);
        } catch (RejectedExecutionException closedReader) {
            gate.complete(null);
            for (PendingCommit commit : batch) {
                complete(commit.result(), error);
            }
        }
    }

    private void launchAutoStore(Partition partition, PendingAutoStore autoStore) {
        Checkpoint checkpoint = partition.counted;
        long generation = partition.generation;
        PartitionContext context = storeContext(partition, checkpoint);
        long sinceStore = Optional.ofNullable(partitions.get(partition.id))
                .map(assigned -> assigned.sinceStore)
                .orElse(0L);
        CompletableFuture<Void> gate = new CompletableFuture<>();
        partition.storing = gate;
        long autoDeadlineNanos = System.nanoTime() + Math.max(0L, commitOwnerReadBudgetNanos);
        BooleanSupplier boundedRetries =
                () -> autoStore.retries().getAsBoolean() && System.nanoTime() - autoDeadlineNanos < 0;
        CompletableFuture<Void> write;
        try {
            write = owned(partition, checkpoint.offset(), context, ReaderTransport::store, boundedRetries)
                    .exceptionallyCompose(error -> releaseUnknown(transport, error));
        } catch (RuntimeException error) {
            finishAutoStore(partition, gate, autoStore.waiters(), checkpoint, generation, sinceStore, error);
            return;
        }
        write.whenComplete((ignored, error) ->
                finishAutoStore(partition, gate, autoStore.waiters(), checkpoint, generation, sinceStore, error));
    }

    private void finishAutoStore(
            Partition partition,
            CompletableFuture<Void> gate,
            List<CompletableFuture<Void>> waiters,
            Checkpoint checkpoint,
            long generation,
            long sinceStore,
            Throwable error) {
        Throwable failure = error == null ? null : unwrap(error);
        Runnable done = () -> {
            applyAutoStoreOutcome(partition, checkpoint, generation, sinceStore, failure);
            if (partition.storing == gate) {
                partition.storing = null;
            }
            gate.complete(null);
            waiters.forEach(waiter -> complete(waiter, failure));
            drainPartition(partition);
        };
        try {
            loop.execute(done);
        } catch (RejectedExecutionException closedReader) {
            gate.complete(null);
            waiters.forEach(waiter -> complete(waiter, failure));
        }
    }

    private void applyAutoStoreOutcome(
            Partition partition, Checkpoint checkpoint, long generation, long sinceStore, Throwable failure) {
        if (failure != null) {
            if (notOwned(failure)) {
                // The server handed the partition over, so no later store of it can succeed.
                left.remove(partition.id, partition);
            }
            return;
        }
        if (assignedOrLeft(partition.id) == partition
                && partition.generation == generation
                && partition.delivered(checkpoint)) {
            partition.recordStored(checkpoint, generation);
            partition.sinceStore = Math.max(0, partition.sinceStore - sinceStore);
            settle(left, partition);
        }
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

    static final class PendingCommit {
        private final Checkpoint checkpoint;
        private final long generation;
        private final CompletableFuture<Void> callerFuture;
        private final CompletableFuture<Void> result;
        private final long deadlineNanos;
        private ScheduledFuture<?> timeout;

        PendingCommit(
                Checkpoint checkpoint,
                long generation,
                CompletableFuture<Void> callerFuture,
                CompletableFuture<Void> result,
                long deadlineNanos) {
            this.checkpoint = checkpoint;
            this.generation = generation;
            this.callerFuture = callerFuture;
            this.result = result;
            this.deadlineNanos = deadlineNanos;
        }

        Checkpoint checkpoint() {
            return checkpoint;
        }

        long generation() {
            return generation;
        }

        CompletableFuture<Void> callerFuture() {
            return callerFuture;
        }

        CompletableFuture<Void> result() {
            return result;
        }

        long deadlineNanos() {
            return deadlineNanos;
        }

        void setTimeout(ScheduledFuture<?> timeout) {
            this.timeout = timeout;
        }

        void cancelTimeout() {
            cancel(timeout);
            timeout = null;
        }
    }

    static final class PendingAutoStore {
        private BooleanSupplier retries;
        private final List<CompletableFuture<Void>> waiters = new ArrayList<>();

        PendingAutoStore(BooleanSupplier retries) {
            this.retries = retries;
        }

        BooleanSupplier retries() {
            return retries;
        }

        void setRetries(BooleanSupplier nextRetries) {
            this.retries = nextRetries;
        }

        List<CompletableFuture<Void>> waiters() {
            return waiters;
        }

        void addWaiter(CompletableFuture<Void> waiter) {
            waiters.add(waiter);
        }
    }

    @FunctionalInterface
    interface OwnerLossHandler {
        void onOwnerLost(Partition partition);
    }
}
