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
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.PollOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.util.HashMap;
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
    void shouldFailAQueuedCommitIfTheReaderClosesBeforeItCanStart() {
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
        assertThat(transport.sent).isEmpty();
        assertThat(partition.storing).isNull();
    }

    @Test
    void shouldIgnoreInFlightAndQueuedCommitsAfterThePartitionIsReplaced() throws Exception {
        PartitionOffsetStore store = offsets(MANUAL);
        transport.storeReply = new CompletableFuture<>();
        var first = store.commit(partition, checkpoint, new CompletableFuture<>());
        var queued = store.commit(partition, checkpoint, new CompletableFuture<>());
        Partition replacement = new Partition(partition.id);
        assigned.put(partition.id, replacement);

        transport.storeReply.complete(null);
        CompletableFuture.allOf(first, queued).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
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
