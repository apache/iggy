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

package org.apache.iggy.connector.flink.sink;

import org.apache.iggy.connector.flink.source.FakeIggy;
import org.apache.iggy.connector.serialization.SerializationSchema;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PartitioningKind;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggySinkWriterTest {

    @Test
    void bufferedRecordsKeepTheirBytesWhenFlinkReusesTheInput() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 1);
        try (var writer = new IggySinkWriter<byte[]>(
                iggy.blockingClient(),
                "orders",
                "payments",
                bytes -> bytes,
                3,
                Duration.ofHours(1),
                IggySinkWriter.PartitioningStrategy.BALANCED)) {
            byte[] input = new byte[1];
            for (byte value : "ABC".getBytes(StandardCharsets.UTF_8)) {
                input[0] = value;
                writer.write(input, null);
            }
            assertThat(iggy.messages("orders", "payments", 0)).containsExactly("A", "B", "C");
        }
    }

    @Test
    void aBalancedWriterNeverAsksForAPartitionKey() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 1);
        IggySinkWriter<String> writer = new IggySinkWriter<>(
                iggy.blockingClient(),
                "orders",
                "payments",
                new KeyFailingSchema(),
                10,
                Duration.ofHours(1),
                IggySinkWriter.PartitioningStrategy.BALANCED);

        writer.write("card", null);
        writer.close();

        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("card");
    }

    @Test
    void eachRecordUsesItsOwnPartitionAcrossBatches() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 4);
        IggySinkWriter<Integer> writer = keyedWriter(iggy, 4, IggySinkWriter.PartitioningStrategy.PARTITION_ID);
        for (int key : new int[] {0, 1, 2, 3, 1, 2, 3, 0}) {
            writer.write(key, null);
        }
        writer.close();
        for (int key = 0; key < 4; key++) {
            assertThat(iggy.messages("orders", "payments", key)).containsExactly("key-" + key, "key-" + key);
        }
        assertThat(writer.getTotalWritten()).isEqualTo(8);
        assertThat(writer.getBufferSize()).isZero();
    }

    @Test
    void messageKeysAreGroupedWithoutChangingTheirOrder() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 4);
        IggySinkWriter<Integer> writer = keyedWriter(iggy, 10, IggySinkWriter.PartitioningStrategy.MESSAGE_KEY);
        for (int key : new int[] {2, 1, 6, 3, 5}) {
            writer.write(key, null);
        }
        writer.close();
        assertThat(iggy.sentPartitionings())
                .allSatisfy(partitioning -> assertThat(partitioning.kind()).isEqualTo(PartitioningKind.MessagesKey));
        assertThat(iggy.sentPartitionings())
                .extracting(p -> new String(p.value(), StandardCharsets.UTF_8))
                .containsExactly("2", "1", "3");
        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("key-2", "key-6", "key-1", "key-5", "key-3");
    }

    @Test
    void recordsWithoutKeysUseBalancedPartitioning() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 4);
        IggySinkWriter<Integer> writer = keyedWriter(iggy, 10, IggySinkWriter.PartitioningStrategy.PARTITION_ID);
        writer.write(2, null);
        writer.write(-1, null);
        writer.write(2, null);
        writer.close();
        assertThat(iggy.sentPartitionings())
                .extracting(Partitioning::kind)
                .containsExactly(PartitioningKind.PartitionId, PartitioningKind.Balanced);
        assertThat(iggy.messages("orders", "payments", 2)).containsExactly("key-2", "key-2");
        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("key--1");
    }

    @Test
    void aPartialFlushKeepsOnlyTheUnsentGroups() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 4);
        AtomicBoolean failed = new AtomicBoolean();
        iggy.failSends(partitioning -> {
            int partition = ByteBuffer.wrap(partitioning.value())
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .getInt();
            return partition == 1 && !failed.getAndSet(true) ? new IllegalStateException("send failed") : null;
        });
        IggySinkWriter<Integer> writer = keyedWriter(iggy, 10, IggySinkWriter.PartitioningStrategy.PARTITION_ID);
        writer.write(0, null);
        writer.write(1, null);
        writer.write(0, null);
        assertThatThrownBy(() -> writer.flush(false)).hasMessageContaining("Failed to send");
        assertThat(writer.getTotalWritten()).isEqualTo(2);
        assertThat(writer.getBufferSize()).isEqualTo(1);
        writer.close();
        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("key-0", "key-0");
        assertThat(iggy.messages("orders", "payments", 1)).containsExactly("key-1");
        assertThat(writer.getTotalWritten()).isEqualTo(3);
    }

    private IggySinkWriter<Integer> keyedWriter(
            FakeIggy iggy, int batchSize, IggySinkWriter.PartitioningStrategy strategy) {
        return new IggySinkWriter<>(
                iggy.blockingClient(),
                "orders",
                "payments",
                new IntegerKeySchema(),
                batchSize,
                Duration.ofHours(1),
                strategy);
    }

    private static final class IntegerKeySchema implements SerializationSchema<Integer> {
        @Override
        public byte[] serialize(Integer key) {
            return ("key-" + key).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Optional<Integer> extractPartitionKey(Integer key) {
            return key < 0 ? Optional.empty() : Optional.of(key % 4);
        }
    }

    /** Encodes a string as UTF-8 and fails whenever it is asked for a partition key. */
    private static final class KeyFailingSchema implements SerializationSchema<String> {

        @Override
        public byte[] serialize(String element) {
            return element.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Optional<Integer> extractPartitionKey(String element) {
            throw new IllegalStateException("no partition key for " + element);
        }
    }
}
