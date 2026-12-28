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

import org.apache.iggy.client.async.reader.FakeTransport.Store;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.PollOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.CONTEXT;
import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.serverError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionOffsetStoreTest {
    private final ScheduledExecutorService loop = Executors.newSingleThreadScheduledExecutor();
    private final FakeTransport transport = new FakeTransport(true);
    private final Map<Long, Partition> assigned = new HashMap<>();
    private final Map<Long, Partition> left = new HashMap<>();
    private final Partition partition = new Partition(1);
    private final Checkpoint checkpoint = section(1, 5).decode().checkpoint().orElseThrow();
    private boolean open = true;

    PartitionOffsetStoreTest() {
        partition.context = partition.owners.take(CONTEXT);
        partition.deliver(BigInteger.ZERO, checkpoint, partition.generation);
        assigned.put(partition.id, partition);
    }

    @AfterEach
    void shutdown() {
        loop.shutdownNow();
    }

    @Test
    void shouldReleaseTheQueueWhenTheTransportThrowsBeforeSending() throws Exception {
        PartitionOffsetStore store = offsets(MANUAL);
        store.count(partition, checkpoint, 1, true);
        assertThat(partition.counted).isNull();
        IggyClientException refused = new IggyClientException("transport closed");
        transport.storeRefusal = refused;
        var failed = store.commit(partition, checkpoint, new CompletableFuture<>());
        assertThatThrownBy(failed::join).hasCause(refused);
        assertThat(partition.storing).isNull();

        store.commit(partition, checkpoint, new CompletableFuture<>()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.sent).containsExactly(new Store(1, 5));
        assertThat(partition.committed).isEqualTo(checkpoint.offset());
    }

    @Test
    void shouldPreserveTheOwnershipRefusalWhenTheLoopCannotRepoll() {
        var refusal = serverError(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED);
        transport.storeFailures.add(refusal);
        loop.shutdown();
        var result = offsets(MANUAL).commit(partition, checkpoint, new CompletableFuture<>());
        assertThatThrownBy(result::join).hasCause(refusal);
        assertThat(transport.sent).containsExactly(new Store(1, 5));
        assertThat(transport.reads).isEmpty();
    }

    @Test
    void shouldFailAQueuedCommitIfTheReaderClosesBeforeItCanStart() throws Exception {
        PartitionOffsetStore store = offsets(IggyConsumerTest.auto(CommitAfter.DELIVERY));
        var previous = new CompletableFuture<Void>();
        partition.storing = previous;
        var result = store.commit(partition, checkpoint, new CompletableFuture<>());
        assertThat(result).isNotDone();
        open = false;
        store.beginClose();
        partition.counted = checkpoint;
        store.flush();
        previous.complete(null);
        assertThatThrownBy(() -> result.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyClientException.class);
        loop.submit(() -> {}).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.sent).isEmpty();
        assertThat(partition.storing).isNull();
    }

    @Test
    void shouldFailQueuedCommitAndIgnoreInFlightStoreAfterThePartitionIsReplaced() throws Exception {
        PartitionOffsetStore store = offsets(MANUAL);
        transport.storeReply = new CompletableFuture<>();
        var first = store.commit(partition, checkpoint, new CompletableFuture<>());
        var queued = store.commit(partition, checkpoint, new CompletableFuture<>());
        Partition replacement = new Partition(partition.id);
        assigned.put(partition.id, replacement);

        transport.storeReply.complete(null);
        first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThatThrownBy(() -> queued.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        org.apache.iggy.exception.IggyServerException.class,
                        err -> assertThat(err.getRawErrorCode())
                                .isEqualTo(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED.getCode()));
        assertThat(transport.sent).containsExactly(new Store(1, 5));
        assertThat(partition.committed).isNull();
        assertThat(replacement.committed).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldSkipAQueuedHandoffStoreAfterTheOwnerOrDeliveryIsLost(boolean replaced) throws Exception {
        PartitionOffsetStore store = offsets(IggyConsumerTest.auto(CommitAfter.DELIVERY));
        assigned.clear();
        left.put(partition.id, partition);
        partition.counted = checkpoint;
        CompletableFuture<Void> previous = new CompletableFuture<>();
        partition.storing = previous;
        var flushing = store.flushThen();
        loop.submit(() -> {
                    if (replaced) {
                        left.remove(partition.id);
                    } else {
                        partition.deliveredAtLoss = checkpoint.offset();
                    }
                    previous.complete(null);
                })
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        flushing.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.sent).isEmpty();
        assertThat(partition.committed).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotCreditAnAutomaticStoreToANewAssignmentOrGeneration(boolean replaced) throws Exception {
        PartitionOffsetStore store = offsets(IggyConsumerTest.auto(CommitAfter.DELIVERY));
        transport.storeReply = new CompletableFuture<>();
        partition.counted = checkpoint;
        partition.sinceStore = 1;
        var flushing = store.flushThen();
        loop.submit(() -> {
                    if (replaced) {
                        assigned.put(partition.id, new Partition(partition.id));
                    } else {
                        partition.generation++;
                    }
                    transport.storeReply.complete(null);
                })
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        flushing.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.stores).containsExactly(new Store(1, 5));
        assertThat(partition.committed).isNull();
        assertThat(assigned.get(1L).committed).isNull();
        assertThat(partition.sinceStore).isOne();
    }

    @Test
    void shouldIgnoreAStaleStoreAndKeepTheHighestOffsetOfThisGeneration() {
        Checkpoint earlier = section(1, 3).decode().checkpoint().orElseThrow();
        partition.recordStored(checkpoint, partition.generation);
        partition.recordStored(earlier, partition.generation);
        partition.counted = earlier;
        assertThat(partition.committed).isEqualTo(checkpoint.offset());
        assertThat(partition.hasPendingStore()).isFalse();
    }

    @Test
    void shouldMergePipelinedCommitsIntoOneHighestStoreAndPropagateFailureToAllMergedCallers() throws Exception {
        PartitionOffsetStore store = offsets(MANUAL);
        Checkpoint highest = section(1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
                .decode()
                .checkpoint()
                .orElseThrow();
        partition.deliver(BigInteger.ZERO, highest, partition.generation);

        transport.storeReply = new CompletableFuture<>();
        CompletableFuture<Void> first =
                store.commit(partition, section(1, 1).decode().checkpoint().orElseThrow(), new CompletableFuture<>());
        List<CompletableFuture<Void>> queued = new ArrayList<>();
        for (int offset = 2; offset <= 10; offset++) {
            Checkpoint cp = section(1, offset).decode().checkpoint().orElseThrow();
            queued.add(store.commit(partition, cp, new CompletableFuture<>()));
        }
        assertThat(transport.sent).containsExactly(new Store(1, 1));

        transport.storeReply.complete(null);
        first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture.allOf(queued.toArray(CompletableFuture[]::new))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.sent).containsExactly(new Store(1, 1), new Store(1, 10));

        // Now verify a merged failure fails every caller in the merged batch.
        Checkpoint higher = section(1, 12).decode().checkpoint().orElseThrow();
        partition.deliver(BigInteger.ZERO, higher, partition.generation);
        CompletableFuture<Void> gateReply = new CompletableFuture<>();
        transport.storeReply = gateReply;
        CompletableFuture<Void> gate =
                store.commit(partition, section(1, 11).decode().checkpoint().orElseThrow(), new CompletableFuture<>());
        CompletableFuture<Void> mergedA =
                store.commit(partition, section(1, 12).decode().checkpoint().orElseThrow(), new CompletableFuture<>());
        Checkpoint thirteen = section(1, 13).decode().checkpoint().orElseThrow();
        partition.deliver(BigInteger.ZERO, thirteen, partition.generation);
        CompletableFuture<Void> mergedB = store.commit(partition, thirteen, new CompletableFuture<>());

        CompletableFuture<Void> mergedReply = new CompletableFuture<>();
        transport.storeReply = mergedReply;
        gateReply.complete(null);
        gate.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        IggyClientException storeError = new IggyClientException("store failed");
        transport.storeFailures.add(storeError);
        mergedReply.complete(null);
        assertThatThrownBy(() -> mergedA.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCause(storeError);
        assertThatThrownBy(() -> mergedB.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCause(storeError);
    }

    @Test
    void shouldBoundCommitOwnerReReadByDeadlineAndUnblockAutoStoresBehindIt() throws Exception {
        PartitionOffsetStore store = new PartitionOffsetStore(
                transport,
                IggyConsumerTest.auto(CommitAfter.DELIVERY),
                IggyConsumerTest.auto(CommitAfter.DELIVERY).autoCommit(),
                loop,
                Duration.ofMillis(10).toNanos(),
                assigned,
                left,
                () -> open,
                () -> true,
                ignored -> {});
        store.commitOwnerReadBudget(Duration.ofMillis(40));
        var refusal = serverError(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED);
        transport.storeFailures.add(refusal);

        CompletableFuture<Void> commit = store.commit(partition, checkpoint, new CompletableFuture<>());
        // Answer owner re-read polls with transient refusals until the commit budget expires.
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!commit.isDone() && System.nanoTime() - deadline < 0) {
            FakeTransport.Read poll = transport.reads.poll(20, TimeUnit.MILLISECONDS);
            if (poll != null) {
                poll.answer(FakeTransport.refused(1, IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode()));
            }
        }
        assertThat(commit).isDone();
        assertThatThrownBy(() -> commit.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCause(refusal);

        // Auto store queued after the bounded commit succeeds without being blocked forever.
        partition.counted = checkpoint;
        store.flushThen().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(partition.committed).isEqualTo(checkpoint.offset());
    }

    @Test
    void shouldBoundAutoStoreOwnerReReadAndFailQueuedCommitAtDeadline() throws Exception {
        PartitionOffsetStore store = new PartitionOffsetStore(
                transport,
                IggyConsumerTest.auto(CommitAfter.DELIVERY),
                IggyConsumerTest.auto(CommitAfter.DELIVERY).autoCommit(),
                loop,
                Duration.ofMillis(10).toNanos(),
                assigned,
                left,
                () -> open,
                () -> true,
                ignored -> {});
        store.commitOwnerReadBudget(Duration.ofMillis(60));
        var refusal = serverError(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED);
        transport.storeFailures.add(refusal);
        partition.counted = checkpoint;

        // Auto store starts, hits 5009, and re-reads owner until its bounded deadline expires.
        CompletableFuture<Void> autoFlush = store.flushThen();
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!autoFlush.isDone() && System.nanoTime() - deadline < 0) {
            FakeTransport.Read poll = transport.reads.poll(20, TimeUnit.MILLISECONDS);
            if (poll != null) {
                poll.answer(FakeTransport.refused(1, IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode()));
            }
        }
        assertThat(autoFlush).isDone();
        assertThatThrownBy(() -> autoFlush.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCause(refusal);
        loop.submit(() -> {}).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(partition.storing).isNull();

        // A queued manual commit behind an in-flight store fails once its own deadline elapses.
        CompletableFuture<Void> heldStore = new CompletableFuture<>();
        partition.storing = heldStore;
        CompletableFuture<Void> queuedCommit = store.commit(partition, checkpoint, new CompletableFuture<>());
        assertThatThrownBy(() -> queuedCommit.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyTimeoutException.class);
        assertThat(partition.pendingCommits).isEmpty();
        heldStore.complete(null);
        loop.submit(() -> {}).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(partition.storing).isNull();
    }

    @Test
    void shouldFanOutAutoStoresAcrossPartitionsWithoutBlockingOtherPartitions() throws Exception {
        Partition second = new Partition(2);
        Checkpoint secondCp = section(2, 7).decode().checkpoint().orElseThrow();
        second.context = second.owners.take(CONTEXT);
        second.deliver(BigInteger.ZERO, secondCp, second.generation);
        assigned.put(second.id, second);

        CompletableFuture<Void> holdPartition1 = new CompletableFuture<>();
        transport.storeReplies.put(1L, holdPartition1);
        PartitionOffsetStore store = offsets(IggyConsumerTest.auto(CommitAfter.DELIVERY));
        partition.counted = checkpoint;
        second.counted = secondCp;

        CompletableFuture<Void> flush = store.flushThen();
        PartitionReaderStoredOffsetTest.await(() -> secondCp.offset().equals(second.committed));
        assertThat(second.committed)
                .as("partition 2 must store while partition 1 is still in flight")
                .isEqualTo(secondCp.offset());
        assertThat(flush).isNotDone();

        holdPartition1.complete(null);
        flush.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(partition.committed).isEqualTo(checkpoint.offset());
    }

    @Test
    void shouldKeepMaxDeliveredOffsetWithinGeneration() {
        Partition fresh = new Partition(2);
        Checkpoint offset5 = section(2, 5).decode().checkpoint().orElseThrow();
        Checkpoint offset4 = section(2, 4).decode().checkpoint().orElseThrow();
        fresh.deliver(BigInteger.valueOf(5), offset5, fresh.generation);
        fresh.deliver(BigInteger.valueOf(4), offset4, fresh.generation);
        assertThat(fresh.delivered.offset()).isEqualTo(BigInteger.valueOf(5));
        assertThat(fresh.firstDelivered).isEqualTo(BigInteger.valueOf(4));
    }

    private PartitionOffsetStore offsets(PollOptions options) {
        return new PartitionOffsetStore(
                transport,
                options,
                options.autoCommit(),
                loop,
                TIMEOUT.toNanos(),
                assigned,
                left,
                () -> open,
                () -> true,
                ignored -> {});
    }
}
