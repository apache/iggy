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
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Reads one message at a time from a {@link PartitionReader}: a standalone consumer over its partitions, or a
 * consumer group member over its assignment. The commit policy of the reader options applies per message:
 *
 * <ul>
 *   <li>{@link #next()}: under {@link CommitAfter#DELIVERY} a message counts when it is returned, under
 *       {@link CommitAfter#PROCESSING} when the next one is asked for or at {@link #shutdown()}.
 *   <li>{@link #consume}: under {@link CommitAfter#DELIVERY} a message counts before its handler runs, under
 *       {@link CommitAfter#PROCESSING} once its handler succeeds. A handler that fails leaves its message uncounted and
 *       ends the loop with its error.
 *   <li>Under {@link CommitAfter#MARKED} only {@link #mark} counts. Under {@code OnRead} the server stores each read,
 *       and {@link #shutdown()} moves the offset back to the last message handed over.
 * </ul>
 *
 * <p>When a partition leaves the assignment, the consumer drops its held messages under {@code Manual} and
 * {@code Auto}, as it does after a lost membership. Under {@code OnRead} it still hands them over.
 *
 * <p>One caller at a time calls {@link #next()} or runs {@link #consume}.
 */
public final class IggyConsumer {
    private final PartitionReader reader;
    private final CommitAfter after;
    private final Deque<Held> held = new ArrayDeque<>();
    // The partitions of the seeks that the reader has not applied yet, each with its latest seek and its batches. A
    // seek that moves drops them, and a failed one hands them over.
    private final Map<Long, Parked> parked = new HashMap<>();
    private long seeks;
    private ReceivedMessage uncounted;
    private Pending<ReceivedMessage> waiting;
    // The wait of an IggyGeoConsumer for a held message, which hands nothing over.
    private Pending<Void> arrival;
    private CompletableFuture<PartitionReader.Entry> reading;
    // A read error that arrived after the active waiter was cancelled, timed out, or completed externally.
    private Throwable pendingError;
    private boolean waitingProcesses;
    private volatile boolean stopping;
    private CompletableFuture<Void> loop = CompletableFuture.completedFuture(null);

    private IggyConsumer(PartitionReader reader) {
        this.reader = reader;
        this.after = reader.autoCommit().map(AutoCommit::after).orElse(CommitAfter.MARKED);
    }

    /** Builds the reader of {@code builder} and a consumer on it, a group member once it joined its group. */
    public static CompletableFuture<IggyConsumer> build(PartitionReaderBuilder builder) {
        return builder.build().thenApply(IggyConsumer::new);
    }

    /**
     * The next message. Fails with a {@link ReadException} for an error of a read, after which the consumer goes on.
     *
     * <p>Cancelling, timing out (for example with {@link CompletableFuture#orTimeout}), or completing the returned
     * future externally before a result is claimed leaves any unread message or read error in the consumer for the
     * next call and stops an idle read. Once the consumer claims a result, a timeout leaves it intact and
     * {@link CompletableFuture#cancel} returns {@code false}. In the narrow window between that claim and the handover
     * completion, {@code cancel()} and external completion return {@code false} while {@code isDone()} is still
     * {@code false}.
     */
    public CompletableFuture<ReceivedMessage> next() {
        Handover handover;
        Pending<ReceivedMessage> result;
        synchronized (this) {
            countUncounted();
            result = new Pending<>();
            waiting = result;
            waitingProcesses = true;
            handover = resumeTakeLocked();
        }
        handover.run();
        return result;
    }

    /**
     * Runs {@code handler} on each message, one after another, until {@link #shutdown()} or the first failure of a
     * handler or a read. A sign-in {@link ReadException} caused by {@link IggyErrorCode#UNAUTHENTICATED} (40) is
     * non-fatal: the loop keeps running so the reader resumes reading by itself after the next login.
     *
     * @return a future that ends with the shutdown, or fails with the first error
     */
    public CompletableFuture<Void> consume(Function<ReceivedMessage, CompletableFuture<Void>> handler) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        synchronized (this) {
            countUncounted();
            loop = done;
        }
        step(handler, done);
        return done;
    }

    /**
     * Hands the next held message over at once, as {@link #next()} does, or returns empty when the consumer holds none.
     * An {@link IggyGeoConsumer} takes a message only when it yields it, so the messages that it does not yield stay
     * uncounted.
     */
    synchronized Optional<ReceivedMessage> poll() {
        countUncounted();
        if (stopping) {
            return Optional.empty();
        }
        ReceivedMessage message = takeHeld();
        if (message == null) {
            return Optional.empty();
        }
        if (after == CommitAfter.PROCESSING) {
            uncounted = message;
        }
        return Optional.of(message);
    }

    /**
     * Completes once the consumer holds a message for {@link #poll()}, and fails with the error of a read. It hands
     * nothing over, and a cancel or timeout leaves the batch of its read in the reader.
     */
    CompletableFuture<Void> awaitHeld() {
        Handover handover;
        Pending<Void> result;
        synchronized (this) {
            result = new Pending<>();
            arrival = result;
            handover = resumeArrivalLocked();
        }
        handover.run();
        return result;
    }

    /** See {@link PartitionReader#commit}. */
    public CompletableFuture<Void> commit(Checkpoint checkpoint) {
        return reader.commit(checkpoint);
    }

    /** See {@link PartitionReader#mark}. */
    public CompletableFuture<Void> mark(Checkpoint checkpoint) {
        return reader.mark(checkpoint);
    }

    /**
     * See {@link PartitionReader#seek}. The consumer holds the messages of the partition back until the seek ends. A
     * seek that moves drops them, and a failed one hands them over.
     */
    public synchronized CompletableFuture<Void> seek(long partitionId, PollingStrategy start) {
        // A refused seek changes nothing, so the batches stay with an earlier seek of the partition.
        start.requirePartition(partitionId);
        if (uncounted != null && uncounted.partitionId() == partitionId) {
            uncounted = null;
        }
        long seek = ++seeks;
        Parked earlier = parked.get(partitionId);
        List<Held> kept = earlier == null ? new ArrayList<>() : earlier.batches();
        parked.put(partitionId, new Parked(seek, kept));
        for (Iterator<Held> batches = held.iterator(); batches.hasNext(); ) {
            Held next = batches.next();
            if (next.batch.partitionId() == partitionId) {
                kept.add(next);
                batches.remove();
            }
        }
        return reader.seek(partitionId, start, moved -> applied(partitionId, seek, moved));
    }

    /** The partitions of the reader. */
    public List<Long> partitions() {
        return reader.partitions();
    }

    /**
     * The offset that this consumer last stored for {@code partitionId}. It is empty until the consumer stores. Under
     * {@code OnRead} the delete that a seek to offset 0 or the close sends empties it, and a delete by the client does
     * not. The call sends no request. Under
     * {@code OnRead} the value can be ahead of the messages that the consumer handed over. See
     * {@link PartitionReader#lastStoredOffset}.
     */
    public Optional<BigInteger> lastStoredOffset(long partitionId) {
        return reader.lastStoredOffset(partitionId);
    }

    /**
     * Stops a running {@link #consume} after its current handler, counts the last message under
     * {@link CommitAfter#PROCESSING}, and closes the reader, which stores, moves offsets back and leaves its group as
     * its commit policy says. A cancel of the returned future cancels that close, as {@link PartitionReader#closeAsync()}
     * describes.
     */
    public CompletableFuture<Void> shutdown() {
        stopping = true;
        CompletableFuture<Void> running;
        Pending<ReceivedMessage> abandonedWaiting = null;
        Pending<Void> abandonedArrival = null;
        synchronized (this) {
            if (waiting != null && !waiting.claimed) {
                waiting.claimed = true;
                abandonedWaiting = waiting;
                waiting = null;
            }
            if (arrival != null && !arrival.claimed) {
                arrival.claimed = true;
                abandonedArrival = arrival;
                arrival = null;
            }
            pendingError = null;
            running = loop;
        }
        IggyClientException shutDown = new IggyClientException("The consumer is shut down");
        if (abandonedWaiting != null) {
            abandonedWaiting.deliver(null, shutDown);
        }
        if (abandonedArrival != null) {
            abandonedArrival.deliver(null, shutDown);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        running.handle((ignored, error) -> null)
                .thenCompose(ignored -> {
                    synchronized (this) {
                        countUncounted();
                    }
                    CompletableFuture<Void> closing = reader.closeAsync();
                    result.whenComplete((done, error) -> {
                        if (result.isCancelled()) {
                            closing.cancel(false);
                        }
                    });
                    return closing;
                })
                .whenComplete((ignored, error) -> ReaderSupport.complete(result, error));
        return result;
    }

    private void step(Function<ReceivedMessage, CompletableFuture<Void>> handler, CompletableFuture<Void> done) {
        // Held messages and quick handlers complete at once, so the loop goes on here instead of nesting callbacks.
        while (!stopping) {
            CompletableFuture<Void> handled = handleNext(handler);
            if (!handled.isDone()) {
                handled.whenComplete((ignored, error) -> {
                    if (stopping) {
                        done.complete(null);
                    } else if (error != null) {
                        done.completeExceptionally(unwrap(error));
                    } else {
                        step(handler, done);
                    }
                });
                return;
            }
            if (handled.isCompletedExceptionally()) {
                handled.whenComplete((ignored, error) -> done.completeExceptionally(unwrap(error)));
                return;
            }
        }
        done.complete(null);
    }

    private CompletableFuture<Void> handleNext(Function<ReceivedMessage, CompletableFuture<Void>> handler) {
        Handover handover;
        Pending<ReceivedMessage> taken;
        synchronized (this) {
            taken = new Pending<>();
            waiting = taken;
            waitingProcesses = false;
            handover = resumeTakeLocked();
        }
        handover.run();
        return taken.handle((message, readError) -> {
                    if (readError != null) {
                        Throwable cause = unwrap(readError);
                        if (isSignInReadError(cause)) {
                            return CompletableFuture.<Void>completedFuture(null);
                        }
                        return CompletableFuture.<Void>failedFuture(cause);
                    }
                    CompletableFuture<Void> handled;
                    try {
                        handled = handler.apply(message);
                    } catch (RuntimeException failure) {
                        handled = CompletableFuture.failedFuture(failure);
                    }
                    return handled.thenCompose(ignored -> after == CommitAfter.PROCESSING
                            ? reader.countDelivered(message.checkpoint(), 1, message.endsBatch())
                            : CompletableFuture.completedFuture(null));
                })
                .thenCompose(Function.identity());
    }

    private static boolean isSignInReadError(Throwable error) {
        return error instanceof ReadException readError
                && readError.getCause() instanceof IggyServerException server
                && server.getRawErrorCode() == IggyErrorCode.UNAUTHENTICATED.getCode();
    }

    private static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }

    private Handover resumeTakeLocked() {
        if (waiting == null || waiting.claimed) {
            return Handover.NONE;
        }
        if (stopping) {
            Pending<ReceivedMessage> result = claimWaiting();
            return Handover.of(result, null, new IggyClientException("The consumer is shut down"));
        }
        ReceivedMessage message = takeHeld();
        if (message != null) {
            Pending<ReceivedMessage> result = claimWaiting();
            if (waitingProcesses && after == CommitAfter.PROCESSING) {
                uncounted = message;
            }
            return Handover.of(result, message, null);
        }
        if (pendingError != null) {
            Pending<ReceivedMessage> result = claimWaiting();
            Throwable error = pendingError;
            pendingError = null;
            return Handover.of(result, null, error);
        }
        read();
        return Handover.NONE;
    }

    private Handover resumeArrivalLocked() {
        if (arrival == null || arrival.claimed) {
            return Handover.NONE;
        }
        if (stopping) {
            Pending<Void> ready = claimArrival();
            return Handover.of(ready, null, new IggyClientException("The consumer is shut down"));
        }
        dropUndeliverable();
        if (!held.isEmpty()) {
            Pending<Void> ready = claimArrival();
            return Handover.of(ready, null, null);
        }
        if (pendingError != null) {
            Pending<Void> ready = claimArrival();
            Throwable error = pendingError;
            pendingError = null;
            return Handover.of(ready, null, error);
        }
        read();
        return Handover.NONE;
    }

    private Pending<ReceivedMessage> claimWaiting() {
        Pending<ReceivedMessage> result = waiting;
        result.claimed = true;
        waiting = null;
        return result;
    }

    private Pending<Void> claimArrival() {
        Pending<Void> ready = arrival;
        ready.claimed = true;
        arrival = null;
        return ready;
    }

    private void read() {
        if (reading != null) {
            return;
        }
        reading = reader.nextBatch();
        reading.whenComplete(this::receiveBatch);
    }

    /**
     * Drops the batches at the head of {@link #held} that have no message to hand over. Under Manual and Auto these
     * include the batches of an earlier generation: the owner after it reads from the stored offset, so their messages
     * would arrive twice. Under OnRead the server already stored them, so they are still handed over.
     */
    private void dropUndeliverable() {
        while (!held.isEmpty() && !deliverable(held.peekFirst())) {
            held.pollFirst();
        }
    }

    private boolean deliverable(Held next) {
        return next.index < next.batch.messages().size()
                && (reader.commitsOnRead() || next.generation == reader.partitionGeneration(next.batch.partitionId()));
    }

    /** The reader hands a batch of a sought partition over before it applies the seek, so the batch waits for it. */
    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private void receiveBatch(PartitionReader.Entry next, Throwable error) {
        Handover takeHandover = Handover.NONE;
        Handover arrivalHandover = Handover.NONE;
        synchronized (this) {
            reading = null;
            if (error != null) {
                Throwable cause = unwrap(error);
                if (waiting != null && !waiting.claimed) {
                    takeHandover = Handover.of(claimWaiting(), null, cause);
                }
                if (arrival != null && !arrival.claimed) {
                    arrivalHandover = Handover.of(claimArrival(), null, cause);
                }
                if (takeHandover == Handover.NONE
                        && arrivalHandover == Handover.NONE
                        && !stopping
                        && !(cause instanceof CancellationException)
                        && pendingError == null) {
                    pendingError = cause;
                }
            } else {
                Parked kept = parked.get(next.partition());
                if (kept != null) {
                    kept.batches().add(new Held(next));
                } else {
                    held.addLast(new Held(next));
                }
                takeHandover = resumeTakeLocked();
                arrivalHandover = resumeArrivalLocked();
            }
        }
        takeHandover.run();
        arrivalHandover.run();
    }

    private void applied(long partitionId, long seek, boolean moved) {
        Handover takeHandover = Handover.NONE;
        Handover arrivalHandover = Handover.NONE;
        synchronized (this) {
            Parked kept = parked.get(partitionId);
            if (kept == null) {
                return;
            }
            if (moved) {
                kept.batches().clear();
            }
            // A later seek of the partition decides what the batches before it become.
            if (kept.seek() == seek) {
                parked.remove(partitionId);
                held.addAll(kept.batches());
                takeHandover = resumeTakeLocked();
                arrivalHandover = resumeArrivalLocked();
            }
        }
        takeHandover.run();
        arrivalHandover.run();
    }

    private ReceivedMessage takeHeld() {
        while (!held.isEmpty()) {
            Held next = held.peekFirst();
            if (next.index >= next.batch.messages().size()) {
                held.pollFirst();
                continue;
            }
            ReceivedMessage message = tryHandOver(next);
            if (message != null) {
                return message;
            }
            held.pollFirst();
        }
        return null;
    }

    private ReceivedMessage tryHandOver(Held next) {
        int at = next.index;
        PolledMessages batch = next.batch;
        Checkpoint checkpoint = batch.checkpointAt(at).orElseThrow();
        if (!reader.commitsOnRead()) {
            if (!next.deliveryResolved) {
                next.delivery = reader.deliveryFor(batch.partitionId(), next.generation);
                next.deliveryResolved = true;
            }
            if (next.delivery == null || !next.delivery.claim(checkpoint.offset(), checkpoint)) {
                return null;
            }
        }
        next.index = at + 1;
        ReceivedMessage message = new ReceivedMessage(
                batch.partitionId(),
                batch.messages().get(at),
                checkpoint,
                at == batch.messages().size() - 1);
        reader.deliverMessage(checkpoint, next.generation);
        if (after == CommitAfter.DELIVERY) {
            reader.countDelivered(checkpoint, 1, message.endsBatch());
        }
        return message;
    }

    /** Under {@link CommitAfter#PROCESSING}, counts the message that {@link #next()} handed over last. */
    synchronized void countUncounted() {
        if (uncounted != null) {
            ReceivedMessage message = uncounted;
            uncounted = null;
            reader.countDelivered(message.checkpoint(), 1, message.endsBatch());
        }
    }

    /**
     * The future of {@link #next()} or {@link #awaitHeld()}. Once the consumer claims it for a handover, a later
     * timeout cannot replace the result. Before that claim, the external call takes it back and
     * cancels an idle read.
     */
    private final class Pending<T> extends CompletableFuture<T> {
        // Guarded by IggyConsumer.this.
        private boolean claimed;

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return release() && super.cancel(mayInterruptIfRunning);
        }

        @Override
        public boolean complete(T value) {
            return release() && super.complete(value);
        }

        @Override
        public boolean completeExceptionally(Throwable error) {
            Objects.requireNonNull(error);
            return release() && super.completeExceptionally(error);
        }

        @Override
        public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier) {
            return completeAsync(supplier, defaultExecutor());
        }

        @Override
        public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier, Executor executor) {
            Objects.requireNonNull(supplier);
            CompletableFuture.supplyAsync(() -> isDone() ? null : supplier.get(), executor)
                    .whenComplete((value, error) -> {
                        if (error == null) {
                            complete(value);
                        } else {
                            completeExceptionally(error);
                        }
                    });
            return this;
        }

        @Override
        public void obtrudeValue(T value) {
            if (isDone() || release()) {
                super.obtrudeValue(value);
            }
        }

        @Override
        public void obtrudeException(Throwable error) {
            Objects.requireNonNull(error);
            if (isDone() || release()) {
                super.obtrudeException(error);
            }
        }

        private boolean release() {
            CompletableFuture<PartitionReader.Entry> toCancel = null;
            synchronized (IggyConsumer.this) {
                if (claimed) {
                    return false;
                }
                claimed = true;
                if (waiting == this) {
                    waiting = null;
                }
                if (arrival == this) {
                    arrival = null;
                }
                if (reading != null && waiting == null && arrival == null) {
                    toCancel = reading;
                }
            }
            if (toCancel != null) {
                toCancel.cancel(false);
            }
            return true;
        }

        private void deliver(T value, Throwable error) {
            if (error == null) {
                super.complete(value);
            } else {
                super.completeExceptionally(error);
            }
        }
    }

    /** The completion of a claimed future, run after the consumer monitor is released. */
    private interface Handover {
        Handover NONE = () -> {};

        void run();

        static <T> Handover of(Pending<T> future, T value, Throwable error) {
            return () -> future.deliver(value, error);
        }
    }

    /** A batch, the generation that read it, and the index of its next message to hand over. */
    private static final class Held {
        private final PolledMessages batch;
        private final long generation;
        private PartitionReader.PartitionDelivery delivery;
        private boolean deliveryResolved;
        private int index;

        private Held(PartitionReader.Entry entry) {
            this.batch = entry.batch();
            this.generation = entry.generation();
        }
    }

    /** The number of the latest seek of a partition, and the batches of the partition that wait for it. */
    private record Parked(long seek, List<Held> batches) {}
}
