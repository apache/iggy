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

import org.apache.iggy.connector.serialization.StringDeserializationSchema;
import org.apache.iggy.identifier.ConsumerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class IggySourceRecoveryTest {

    private static final String STREAM = "orders";
    private static final String TOPIC = "payments";
    private static final String GROUP = "flink-job";
    private static final List<String> INPUT =
            IntStream.range(0, 10).mapToObj(index -> "record-" + index).toList();

    private final FakeIggy iggy = new FakeIggy();

    @BeforeEach
    void appendInputAndCreateGroup() {
        iggy.append(STREAM, TOPIC, 0, INPUT);
        iggy.createGroup(STREAM, TOPIC, GROUP);
    }

    @Test
    void uninterruptedReaderEmitsEveryRecord() throws Exception {
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            drain(reader, output);
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT);
    }

    @Test
    void restoreReplaysRecordsEmittedOrBufferedAfterTheCheckpoint() throws Exception {
        RecordingOutput<String> beforeFailure = new RecordingOutput<>();
        IggySourceSplit checkpointed;
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            emit(reader, beforeFailure, 3);
            checkpointed = throughCheckpoint(reader.snapshotState(1L));
            reader.notifyCheckpointComplete(1L);
            emit(reader, beforeFailure, 3);
        }
        assertThat(beforeFailure.values()).containsExactlyElementsOf(INPUT.subList(0, 6));

        RecordingOutput<String> afterRestore = new RecordingOutput<>();
        try (IggySourceReader<String> restored = reader(checkpointed)) {
            drain(restored, afterRestore);
        }
        assertThat(afterRestore.values()).containsExactlyElementsOf(INPUT.subList(3, 10));
    }

    @Test
    void restoreStartsAtTheCheckpointWhateverTheGroupOffset() throws Exception {
        IggySourceSplit checkpointed;
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            emit(reader, new RecordingOutput<>(), 3);
            checkpointed = throughCheckpoint(reader.snapshotState(1L));
        }
        iggy.storeExternalOffset(STREAM, TOPIC, 0, 7L);

        RecordingOutput<String> afterRestore = new RecordingOutput<>();
        try (IggySourceReader<String> restored = reader(checkpointed)) {
            drain(restored, afterRestore);
        }
        assertThat(afterRestore.values()).containsExactlyElementsOf(INPUT.subList(3, 10));
    }

    @Test
    void externalOffsetIsStoredOnlyWhenTheCheckpointCompletes() throws Exception {
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            emit(reader, output, 3);
            reader.snapshotState(1L);
            emit(reader, output, 2);
            assertThat(iggy.stores()).isEmpty();

            reader.notifyCheckpointComplete(1L);

            assertThat(iggy.stores()).containsExactly("orders/payments/0=2");
        }
    }

    @Test
    void skippedNotificationStoresTheNewestCompletedCheckpoint() throws Exception {
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            emit(reader, output, 2);
            reader.snapshotState(1L);
            emit(reader, output, 2);
            reader.snapshotState(2L);
            emit(reader, output, 2);
            reader.snapshotState(3L);

            reader.notifyCheckpointComplete(2L);
            reader.notifyCheckpointComplete(1L);

            assertThat(iggy.stores()).containsExactly("orders/payments/0=3");
        }
    }

    @Test
    void unchangedOffsetIsNotStoredAgain() throws Exception {
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            emit(reader, output, 2);
            reader.snapshotState(1L);
            reader.notifyCheckpointComplete(1L);
            reader.snapshotState(2L);
            reader.notifyCheckpointComplete(2L);

            assertThat(iggy.stores()).containsExactly("orders/payments/0=1");
        }
    }

    @Test
    void splitWithoutOffsetResumesAfterTheExternalOffset() throws Exception {
        iggy.storeExternalOffset(STREAM, TOPIC, 0, 4L);
        iggy.storeGroupOffset(STREAM, TOPIC, 0, 1L);
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            drain(reader, output);
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT.subList(5, 10));
    }

    @Test
    void splitWithoutAnyOffsetStartsAtTheFirstMessage() throws Exception {
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            drain(reader, output);
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT);
    }

    /** A source of an earlier version joined the group and stored the offsets of the group itself. */
    @Test
    void splitWithoutExternalOffsetResumesAfterTheOffsetTheGroupStoredAsItself() throws Exception {
        iggy.storeGroupOffset(STREAM, TOPIC, 0, 4L);
        RecordingOutput<String> output = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            emit(reader, output, 2);
            reader.snapshotState(1L);
            reader.notifyCheckpointComplete(1L);
            drain(reader, output);
        }
        assertThat(output.values()).containsExactlyElementsOf(INPUT.subList(5, 10));
        assertThat(iggy.externalOffset(STREAM, TOPIC, 0)).contains(6L);
        assertThat(iggy.groupOffset(STREAM, TOPIC, 0)).contains(4L);
    }

    @Test
    void checkpointBeforeTheFirstPollHoldsTheOffsetTheSplitStartsAt() throws Exception {
        iggy.storeExternalOffset(STREAM, TOPIC, 0, 4L);
        IggySourceSplit checkpointed;
        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            reader.pollNext(new RecordingOutput<>());
            checkpointed = throughCheckpoint(reader.snapshotState(1L));
        }
        assertThat(checkpointed.getNextOffset()).hasValue(6L);

        try (IggySourceReader<String> reader = reader(IggySourceSplit.fromGroupOffset(STREAM, TOPIC, 0))) {
            checkpointed = throughCheckpoint(reader.snapshotState(1L));
        }
        assertThat(checkpointed.getNextOffset()).hasValue(5L);
    }

    @Test
    void readerNeverJoinsTheGroupNorCommitsOnPoll() throws Exception {
        try (IggySourceReader<String> reader = reader(IggySourceSplit.atOffset(STREAM, TOPIC, 0, 0L))) {
            drain(reader, new RecordingOutput<>());
        }
        assertThat(iggy.joins()).isEmpty();
        assertThat(iggy.groupOffset(STREAM, TOPIC, 0)).isEmpty();
        assertThat(iggy.externalOffset(STREAM, TOPIC, 0)).isEmpty();
    }

    private IggySourceReader<String> reader(IggySourceSplit split) {
        IggySourceReader<String> reader = new IggySourceReader<>(
                null, iggy.client(), new StringDeserializationSchema(), ConsumerId.of(GROUP), 10L);
        reader.start();
        reader.addSplits(List.of(split));
        return reader;
    }

    private static IggySourceSplit throughCheckpoint(List<IggySourceSplit> splits) throws IOException {
        assertThat(splits).hasSize(1);
        IggySourceSplitSerializer serializer = new IggySourceSplitSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(splits.get(0)));
    }

    private static void emit(IggySourceReader<String> reader, RecordingOutput<String> output, int count)
            throws Exception {
        int target = output.values().size() + count;
        for (int attempt = 0; attempt < INPUT.size() * 2 && output.values().size() < target; attempt++) {
            reader.pollNext(output);
        }
        assertThat(output.values()).hasSize(target);
    }

    private static void drain(IggySourceReader<String> reader, RecordingOutput<String> output) throws Exception {
        for (int attempt = 0; attempt < INPUT.size() * 2; attempt++) {
            reader.pollNext(output);
        }
    }
}
