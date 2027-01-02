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

import org.apache.iggy.client.async.reader.FakeTransport.Read;
import org.apache.iggy.client.async.reader.FakeTransport.Store;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitEvery;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderLastStoredOffsetTest.assertLastStoredOffset;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assertInvalidCommand;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assignment;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.closeGroupReader;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionReaderCommitTest {
    @Test
    void shouldStoreACommittedCheckpointUnderManualAndRefuseOneUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader manual = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            PolledMessages batch = next(manual);

            manual.commit(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            manual.commit(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 3));
        } finally {
            manual.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(manual::lastStoredOffset, transport);
        FakeTransport onReadTransport = new FakeTransport(false);
        onReadTransport.starts.put(1L, 3L);
        PartitionReader onRead = standalone(onReadTransport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> polled = onRead.next();
            onReadTransport.nextRead().answer(section(1, 3));
            var checkpoint = polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .checkpoint()
                    .orElseThrow();

            assertInvalidCommand(onRead.commit(checkpoint));
            assertInvalidCommand(onRead.mark(checkpoint));
        } finally {
            onRead.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(onRead::lastStoredOffset, onReadTransport);
    }

    @Test
    void shouldCountABatchOnceTheNextIsAskedForAndStoreTheCountedPositionOnClose() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        AutoCommit everyThousand =
                new AutoCommit(Optional.empty(), Optional.of(CommitEvery.messages(1000)), CommitAfter.PROCESSING);
        PartitionReader reader = standalone(transport, MANUAL.withCommit(CommitPolicy.auto(everyThousand)), 1L);
        transport.nextRead().answer(section(1, 0, 1));
        next(reader);
        transport.nextRead().answer(section(1, 2));
        next(reader);

        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.stores)
                .as("the last batch counts at the close, after the first counted at the second call")
                .containsExactly(new Store(1, 2));
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldStoreEachBatchAtDeliveryUnderAutoCommitEveryBatch() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        AutoCommit eachBatch = new AutoCommit(Optional.empty(), Optional.of(CommitEvery.batch()), CommitAfter.DELIVERY);
        PartitionReader reader = standalone(transport, MANUAL.withCommit(CommitPolicy.auto(eachBatch)), 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            next(reader);

            awaitStores(transport, 1);
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /**
     * An automatic store with an unknown outcome blocks the later stores of its partition on the client. The reader
     * releases it, so the store of the close goes through.
     */
    @Test
    void shouldReleaseAnAutomaticStoreWithAnUnknownOutcomeSoTheCloseStores() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        AutoCommit eachBatch = new AutoCommit(Optional.empty(), Optional.of(CommitEvery.batch()), CommitAfter.DELIVERY);
        PartitionReader reader = standalone(transport, MANUAL.withCommit(CommitPolicy.auto(eachBatch)), 1L);
        transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));
        transport.nextRead().answer(section(1, 0, 1));
        next(reader);

        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.abandoned).containsExactly(42L);
        assertThat(transport.stores).containsExactly(new Store(1, 1));
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** A commit whose store has an unknown outcome fails, and the reader releases the store, so a retry stores. */
    @Test
    void shouldReleaseACommitStoreWithAnUnknownOutcomeSoARetryStores() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            Checkpoint checkpoint = next(reader).checkpoint().orElseThrow();
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));

            assertThatThrownBy(() -> reader.commit(checkpoint).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyOperationException.class);
            assertThat(transport.abandoned).containsExactly(42L);
            reader.commit(checkpoint).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldCountOnlyMarkedCheckpointsUnderAutoCommitAfterMarks() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        AutoCommit marked = new AutoCommit(Optional.empty(), Optional.of(CommitEvery.message()), CommitAfter.MARKED);
        PartitionReader reader = standalone(transport, MANUAL.withCommit(CommitPolicy.auto(marked)), 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            PolledMessages batch = next(reader);
            assertThat(transport.stores).isEmpty();

            reader.mark(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            awaitStores(transport, 1);
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** A rebalance takes a partition away only after its counted position is stored. */
    @Test
    void shouldFollowTheAssignmentOfItsMemberAndStoreTheCountedPositionOfAPartitionThatLeaves() throws Exception {
        FakeTransport transport = new FakeTransport(true)
                .groupedBy(partitions -> partitions.stream().map(List::of).toList());
        AutoCommit atDelivery =
                new AutoCommit(Optional.empty(), Optional.of(CommitEvery.messages(1000)), CommitAfter.DELIVERY);
        PartitionReader reader = PartitionReader.builder(transport)
                .options(MANUAL.withCommit(CommitPolicy.auto(atDelivery)))
                .retryInterval(RETRY_INTERVAL)
                .build()
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        try {
            assignment(transport, 1L, 2L);
            Read first = transport.nextRead();
            Read second = transport.nextRead();
            Read partitionOne = first.targets().containsKey(1L) ? first : second;
            partitionOne.answer(section(1, 7));
            next(reader);
            assertThat(reader.partitions()).containsExactly(1L, 2L);

            assignment(transport, 2L);

            awaitStores(transport, 1);
            assertThat(transport.stores).containsExactly(new Store(1, 7));
            assertThat(reader.partitions()).containsExactly(2L);
        } finally {
            closeGroupReader(reader, transport);
        }
        assertThat(transport.membership).containsExactly("join", "leave");
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldStoreACommitAgainAfterItsFirstStoreFailed() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            Checkpoint last = next(reader).checkpoint().orElseThrow();
            transport.storeFailures.add(new IggyClientException("The connection dropped"));

            assertThatThrownBy(() -> reader.commit(last).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyClientException.class);
            reader.commit(last).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** The server raises the metadata op of a section after any metadata change, in the same history. */
    @Test
    void shouldCommitAnEarlierCheckpointAfterTheServerRaisedTheMetadataOp() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        PartitionContext raised = new PartitionContext(
                FakeTransport.CONTEXT.incarnation(), FakeTransport.CONTEXT.ownerGeneration(), BigInteger.TWO);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            PolledMessages first = next(reader);
            transport.nextRead().answer(section(1, raised, 2, 3));
            next(reader);

            reader.commit(first.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 0));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    private static void awaitStores(FakeTransport transport, int count) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (transport.stores.size() < count && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(5);
        }
    }
}
