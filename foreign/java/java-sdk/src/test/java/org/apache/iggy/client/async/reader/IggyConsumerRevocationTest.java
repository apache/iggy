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

import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitEvery;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assignment;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The consumer does not deliver messages from a partition after a rebalance revokes it.
 *
 * <p>When the assignment changes mid-batch, the old owner must drop the unread messages of the revoked
 * partition under Manual and Auto commits. The new owner reads from the last committed offset, so handing
 * the remaining messages over would cause duplicates with no error. Under OnRead the server already stored
 * the read, so the existing handover behaviour is correct and is not tested here.
 */
class IggyConsumerRevocationTest {

    static Stream<PollOptions> commitModes() {
        PollOptions auto = PollOptions.waitFor(Duration.ofSeconds(1))
                .withCommit(CommitPolicy.auto(
                        new AutoCommit(Optional.empty(), Optional.of(CommitEvery.message()), CommitAfter.DELIVERY)));
        return Stream.of(MANUAL, auto);
    }

    /**
     * The consumer reads partition 1 offset 0 from a two-message batch, then the assignment is revoked to
     * partition 2 only. The next call must return a message from partition 2, not partition 1 offset 1.
     */
    @ParameterizedTest(name = "commit mode: {0}")
    @MethodSource("commitModes")
    void shouldDiscardUnreadBatchMessagesAfterPartitionRevocation(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 10L);
        IggyConsumer consumer = IggyConsumer.build(
                        PartitionReader.builder(transport).options(options).retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        try {
            // Assign partition 1; deliver a two-message batch (offsets 0 and 1).
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 0, 1));
            ReceivedMessage first = consumer.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(first.partitionId()).isEqualTo(1L);
            assertThat(first.checkpoint().offset().longValue()).isZero();

            // Revoke partition 1; assign partition 2 only.
            assignment(transport, 2L);
            await(() -> consumer.partitions().equals(List.of(2L)));

            // The reader prefetches: drain any stale reads for the revoked partition 1, then answer
            // the partition 2 read so the consumer can resume.
            CompletableFuture<ReceivedMessage> second = consumer.next();
            nextReadOf(transport, 2L).answer(section(2, 10, 11));
            ReceivedMessage secondMessage = second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // The old partition 1 offset 1 must not have been delivered.
            assertThat(secondMessage.partitionId())
                    .as(
                            "assignment is %s, but next() delivered partition %d offset %d — "
                                    + "unread messages from the revoked partition were not discarded",
                            consumer.partitions(),
                            secondMessage.partitionId(),
                            secondMessage.checkpoint().offset().longValue())
                    .isEqualTo(2L);
            assertThat(secondMessage.checkpoint().offset().longValue()).isEqualTo(10L);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /**
     * The consumer continues delivering messages from partitions that remain assigned after the revocation of
     * another partition mid-batch.
     */
    @ParameterizedTest(name = "commit mode: {0}")
    @MethodSource("commitModes")
    void shouldContinueDeliveringMessagesFromPartitionsThatRemainAssigned(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 5L);
        IggyConsumer consumer = IggyConsumer.build(
                        PartitionReader.builder(transport).options(options).retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        try {
            // Assign both partitions; answer a combined read for both.
            assignment(transport, 1L, 2L);
            transport.nextRead().answer(section(1, 0, 1), section(2, 5, 6));

            ReceivedMessage first = consumer.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(first.partitionId()).isEqualTo(1L);
            assertThat(first.checkpoint().offset().longValue()).isZero();

            // Revoke partition 1; keep partition 2.
            assignment(transport, 2L);
            await(() -> consumer.partitions().equals(List.of(2L)));

            // Partition 2's batch is already held — no new read needed. next() must return offset 5.
            ReceivedMessage second = consumer.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(second.partitionId()).isEqualTo(2L);
            assertThat(second.checkpoint().offset().longValue()).isEqualTo(5L);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Drains reads from the transport until one targets {@code partition}. */
    static FakeTransport.Read nextReadOf(FakeTransport transport, long partition) throws InterruptedException {
        FakeTransport.Read read = transport.nextRead();
        while (!read.targets().containsKey(partition)) {
            read = transport.nextRead();
        }
        return read;
    }
}
