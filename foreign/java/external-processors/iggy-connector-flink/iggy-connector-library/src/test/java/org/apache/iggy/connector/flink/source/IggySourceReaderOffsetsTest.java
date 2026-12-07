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

package org.apache.iggy.connector.flink.source;

import org.apache.flink.core.io.InputStatus;
import org.apache.iggy.connector.config.OffsetConfig.OffsetResetStrategy;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.StringDeserializationSchema;
import org.apache.iggy.identifier.ConsumerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Where the splits of a reader start, how it stores their offsets, and when it polls. */
class IggySourceReaderOffsetsTest {

    private static final String STREAM = "orders";
    private static final String TOPIC = "payments";
    private static final String SHADOW = "__shadow_dc-b_orders";
    private static final String GROUP = "flink-job";
    private static final List<String> INPUT =
            IntStream.range(0, 10).mapToObj(index -> "record-" + index).toList();

    private final FakeIggy iggy = new FakeIggy();

    @BeforeEach
    void appendInputAndCreateGroup() {
        iggy.append(STREAM, TOPIC, 0, INPUT);
        iggy.append(STREAM, TOPIC, 1, INPUT);
        iggy.createGroup(STREAM, TOPIC, GROUP);
    }

    @Test
    void storesOfASplitRunOneAtATimeAndAQueuedOffsetGivesWayToANewerOne() throws Exception {
        iggy.holdStores();
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(
                OffsetResetStrategy.EARLIEST,
                IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0),
                IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 1))) {
            emit(reader, output, 4);
            reader.snapshotState(1L);
            reader.notifyCheckpointComplete(1L);
            assertThat(iggy.storeRequests()).containsExactly("orders/payments/0=1", "orders/payments/1=1");

            emit(reader, output, 4);
            reader.snapshotState(2L);
            reader.notifyCheckpointComplete(2L);
            emit(reader, output, 4);
            reader.snapshotState(3L);
            reader.notifyCheckpointComplete(3L);
            assertThat(iggy.storeRequests()).hasSize(2);

            iggy.releaseStores();

            assertThat(iggy.storeRequests())
                    .containsExactly(
                            "orders/payments/0=1", "orders/payments/1=1", "orders/payments/0=5", "orders/payments/1=5");
            assertThat(iggy.externalOffset(STREAM, TOPIC, 0)).contains(5L);
        }
    }

    @Test
    void closeWaitsForTheStoresOfTheLastCompletedCheckpoint() throws Exception {
        iggy.holdStores();
        IggySourceReader<String> reader = reader(OffsetResetStrategy.EARLIEST, split(0));
        emit(reader, new RecordingOutput<>(), 3);
        reader.snapshotState(1L);
        reader.notifyCheckpointComplete(1L);

        FutureTask<Void> closed = new FutureTask<>(() -> {
            reader.close();
            return null;
        });
        new Thread(closed).start();
        Thread.sleep(200);
        assertThat(closed.isDone()).isFalse();
        iggy.releaseStores();

        closed.get(5, TimeUnit.SECONDS);
        assertThat(iggy.externalOffset(STREAM, TOPIC, 0)).contains(2L);
    }

    @Test
    void aReaderWithoutSplitsWaitsUntilASplitArrives() throws Exception {
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.EARLIEST)) {
            assertThat(reader.pollNext(new RecordingOutput<>())).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            CompletableFuture<Void> available = reader.isAvailable();
            assertThat(available).isNotDone();

            reader.addSplits(List.of(split(0)));

            assertThat(available).isDone();
        }
    }

    @Test
    void aReaderThatFoundNothingPollsAgainAfterTheIdleDelay() throws Exception {
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.LATEST, split(0))) {
            assertThat(reader.pollNext(new RecordingOutput<>())).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            CompletableFuture<Void> available = reader.isAvailable();
            assertThat(available).isNotDone();

            available.get(IggySourceReader.IDLE_POLL_DELAY.toMillis() * 20, TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void latestStartsAfterTheLastMessageWhenTheGroupStoredNoOffset() throws Exception {
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.LATEST, split(0))) {
            drain(reader, output);
            assertThat(output.values()).isEmpty();

            iggy.append(STREAM, TOPIC, 0, List.of("record-10"));
            drain(reader, output);
        }
        assertThat(output.values()).containsExactly("record-10");
    }

    @Test
    void latestDoesNotSkipAStoredOffset() throws Exception {
        iggy.storeExternalOffset(STREAM, TOPIC, 0, 7L);
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.LATEST, split(0))) {
            drain(reader, output);
        }
        assertThat(output.values()).containsExactly("record-8", "record-9");
    }

    @Test
    void earliestStartsAtTheFirstMessageThatRetentionKept() throws Exception {
        iggy.retainFrom(STREAM, TOPIC, 0, 6L);
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.EARLIEST, split(0))) {
            drain(reader, output);
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT.subList(6, 10));
    }

    @Test
    void noneFailsASplitWithoutStoredOffsets() {
        assertThatThrownBy(() -> {
                    try (IggySourceReader<String> reader = reader(OffsetResetStrategy.NONE, split(0))) {
                        reader.pollNext(new RecordingOutput<>());
                    }
                })
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("NONE");
    }

    @Test
    void aCheckpointedSplitNamesTheClusterItWasReadFrom() throws Exception {
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.EARLIEST, split(0))) {
            emit(reader, new RecordingOutput<>(), 3);
            IggySourceSplit checkpointed = reader.snapshotState(1L).get(0);

            assertThat(checkpointed.getNextOffset()).hasValue(3L);
            assertThat(checkpointed.getCluster()).hasValue("dc-a");
        }
    }

    @Test
    void aSplitOfAnotherClusterStartsAfterTheExternalOffset() throws Exception {
        iggy.storeExternalOffset(STREAM, TOPIC, 0, 6L);
        RecordingOutput<String> output = new RecordingOutput<>();
        IggySourceSplit fromDcB = IggySourceSplit.atOffset(STREAM, TOPIC, 0, 2L).withCluster("dc-b");
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.EARLIEST, fromDcB)) {
            drain(reader, output);
            assertThat(reader.snapshotState(1L).get(0).getCluster()).hasValue("dc-a");
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT.subList(7, 10));
    }

    @Test
    void aSplitOfThisClusterKeepsItsOffset() throws Exception {
        iggy.storeExternalOffset(STREAM, TOPIC, 0, 6L);
        RecordingOutput<String> output = new RecordingOutput<>();
        IggySourceSplit fromDcA = IggySourceSplit.atOffset(STREAM, TOPIC, 0, 2L).withCluster("dc-a");
        try (IggySourceReader<String> reader = reader(OffsetResetStrategy.EARLIEST, fromDcA)) {
            drain(reader, output);
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT.subList(2, 10));
    }

    @Test
    void aShadowTopicWhoseNameIsANumberIsReadAndStoredByName() throws Exception {
        iggy.createShadow("dc-b", STREAM, "2024", 1);
        iggy.createGroup(SHADOW, "2024", GROUP);
        iggy.append(SHADOW, "2024", 0, List.of("remote-0", "remote-1"));
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(
                OffsetResetStrategy.EARLIEST,
                IggySourceSplit.fromGroupOffset(SHADOW, "2024", 0).withOrigin("dc-b"))) {
            drain(reader, output);
            reader.snapshotState(1L);
            reader.notifyCheckpointComplete(1L);
        }
        assertThat(output.values()).containsExactly("remote-0", "remote-1");
        assertThat(iggy.externalOffset(SHADOW, "2024", 0)).contains(1L);
    }

    private IggySourceReader<String> reader(OffsetResetStrategy resetStrategy, IggySourceSplit... splits) {
        IggySourceReader<String> reader = new IggySourceReader<>(
                null,
                iggy.client(),
                new StringDeserializationSchema(),
                ConsumerId.of(GROUP),
                2L,
                Duration.ofSeconds(5),
                resetStrategy);
        reader.start();
        if (splits.length > 0) {
            reader.addSplits(List.of(splits));
        }
        return reader;
    }

    private static IggySourceSplit split(int partition) {
        return IggySourceSplit.fromGroupOffset(STREAM, TOPIC, partition);
    }

    private static void emit(IggySourceReader<String> reader, RecordingOutput<String> output, int count)
            throws Exception {
        int target = output.values().size() + count;
        for (int attempt = 0; attempt < INPUT.size() * 4 && output.values().size() < target; attempt++) {
            reader.pollNext(output);
        }
        assertThat(output.values()).hasSize(target);
    }

    private static void drain(IggySourceReader<String> reader, RecordingOutput<String> output) throws Exception {
        for (int attempt = 0; attempt < INPUT.size() * 4; attempt++) {
            reader.pollNext(output);
        }
    }
}
