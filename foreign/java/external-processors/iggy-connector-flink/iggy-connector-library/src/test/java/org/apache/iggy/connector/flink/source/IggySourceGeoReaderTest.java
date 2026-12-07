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

import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.connector.serialization.StringDeserializationSchema;
import org.apache.iggy.connector.serialization.TypeDescriptor;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.identifier.ConsumerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggySourceGeoReaderTest {

    private static final String SHADOW = "__shadow_dc-b_orders";
    private static final String GROUP = "billing";
    private static final IggySourceSplit LOCAL = IggySourceSplit.fromGroupOffset("orders", "payments", 0);
    private static final IggySourceSplit SHADOW_SPLIT =
            IggySourceSplit.fromGroupOffset(SHADOW, "payments", 0).withOrigin("dc-b");

    private final FakeIggy iggy = new FakeIggy();

    @BeforeEach
    void createGroups() {
        iggy.createGroup("orders", "payments", GROUP);
        iggy.createGroup(SHADOW, "payments", GROUP);
    }

    @Test
    void eachRecordCarriesItsOriginAndAppendTime() throws Exception {
        iggy.append("orders", "payments", 0, List.of("local-0"));
        iggy.append(SHADOW, "payments", 0, List.of("remote-0", "remote-1"));
        RecordingOutput<RecordMetadata> output = new RecordingOutput<>();

        try (IggySourceReader<RecordMetadata> reader = reader(new MetadataSchema(), LOCAL, SHADOW_SPLIT)) {
            drain(reader, output);
        }

        assertThat(output.emitted())
                .extracting(RecordingOutput.Emitted::splitId)
                .containsExactly(LOCAL.splitId(), SHADOW_SPLIT.splitId(), SHADOW_SPLIT.splitId());
        long firstMicros = FakeIggy.FIRST_TIMESTAMP_MICROS;
        assertThat(output.values())
                .containsExactly(
                        RecordMetadata.of("orders", "payments", 0, 0L, Optional.empty(), firstMicros, Map.of()),
                        RecordMetadata.of(SHADOW, "payments", 0, 0L, Optional.of("dc-b"), firstMicros, Map.of()),
                        RecordMetadata.of(
                                SHADOW, "payments", 0, 1L, Optional.of("dc-b"), firstMicros + 1000, Map.of()));
        long firstMillis = firstMicros / 1000;
        assertThat(output.emitted())
                .extracting(RecordingOutput.Emitted::timestamp)
                .containsExactly(firstMillis, firstMillis, firstMillis + 1);
    }

    @Test
    void anIdleSplitHasItsOwnOutputFromTheStart() throws Exception {
        iggy.append("orders", "payments", 0, List.of("local-0"));
        RecordingOutput<String> output = new RecordingOutput<>();

        try (IggySourceReader<String> reader = reader(new StringDeserializationSchema(), LOCAL, SHADOW_SPLIT)) {
            reader.pollNext(output);
        }

        assertThat(output.createdOutputs()).containsExactly(LOCAL.splitId(), SHADOW_SPLIT.splitId());
    }

    @Test
    void aRetiredSplitIsDroppedWithItsBufferedRecordsAndOutput() throws Exception {
        iggy.append("orders", "payments", 0, List.of("local-0"));
        iggy.append(SHADOW, "payments", 0, List.of("remote-0", "remote-1", "remote-2"));
        RecordingOutput<String> output = new RecordingOutput<>();

        try (IggySourceReader<String> reader = reader(new StringDeserializationSchema(), LOCAL, SHADOW_SPLIT)) {
            reader.pollNext(output);
            reader.pollNext(output);
            reader.snapshotState(1L);
            reader.handleSourceEvents(new IggySplitsRetiredEvent(Set.of(SHADOW_SPLIT.splitId(), "unknown-split-0")));
            drain(reader, output);
            reader.notifyCheckpointComplete(1L);

            assertThat(reader.snapshotState(2L))
                    .extracting(IggySourceSplit::splitId)
                    .containsExactly(LOCAL.splitId());
        }

        assertThat(output.values()).containsExactly("local-0", "remote-0");
        assertThat(output.releasedOutputs()).containsExactly(SHADOW_SPLIT.splitId());
        assertThat(iggy.stores()).containsExactly("orders/payments/0=0");
    }

    @Test
    void aShadowWhoseTopicIsGoneWaitsInsteadOfFailingTheJob() throws Exception {
        iggy.append("orders", "payments", 0, List.of("local-0", "local-1"));
        iggy.failPolls(
                topic -> topic.startsWith(SHADOW) ? FakeIggy.serverError(IggyErrorCode.STREAM_NAME_NOT_FOUND) : null);
        RecordingOutput<String> output = new RecordingOutput<>();

        try (IggySourceReader<String> reader = reader(new StringDeserializationSchema(), LOCAL, SHADOW_SPLIT)) {
            drain(reader, output);
        }

        assertThat(output.values()).containsExactly("local-0", "local-1");
    }

    @Test
    void aShadowIsPolledAgainOnceItCanBeRead() throws Exception {
        iggy.append(SHADOW, "payments", 0, List.of("remote-0"));
        iggy.failPolls(topic -> FakeIggy.serverError(IggyErrorCode.TOPIC_NAME_NOT_FOUND));
        RecordingOutput<String> output = new RecordingOutput<>();

        try (IggySourceReader<String> reader =
                reader(new StringDeserializationSchema(), Duration.ofMillis(1), SHADOW_SPLIT)) {
            drain(reader, output);
            iggy.failPolls(topic -> null);
            Thread.sleep(5);
            drain(reader, output);
        }

        assertThat(output.values()).containsExactly("remote-0");
    }

    @Test
    void theLocalTopicStillFailsTheJobWhenItIsGone() throws Exception {
        iggy.failPolls(topic -> FakeIggy.serverError(IggyErrorCode.STREAM_NAME_NOT_FOUND));

        try (IggySourceReader<String> reader = reader(new StringDeserializationSchema(), LOCAL)) {
            assertThatThrownBy(() -> reader.pollNext(new RecordingOutput<>())).isInstanceOf(ConnectorException.class);
        }
    }

    @Test
    void aShadowFailingForAnotherReasonFailsTheJob() throws Exception {
        iggy.failPolls(topic -> FakeIggy.serverError(IggyErrorCode.UNAUTHORIZED));

        try (IggySourceReader<String> reader = reader(new StringDeserializationSchema(), SHADOW_SPLIT)) {
            assertThatThrownBy(() -> reader.pollNext(new RecordingOutput<>())).isInstanceOf(ConnectorException.class);
        }
    }

    private <T> IggySourceReader<T> reader(DeserializationSchema<T> schema, IggySourceSplit... splits) {
        return reader(schema, Duration.ofHours(1), splits);
    }

    private <T> IggySourceReader<T> reader(
            DeserializationSchema<T> schema, Duration shadowRetryInterval, IggySourceSplit... splits) {
        IggySourceReader<T> reader =
                new IggySourceReader<>(null, iggy.client(), schema, ConsumerId.of(GROUP), 10L, shadowRetryInterval);
        reader.start();
        reader.addSplits(List.of(splits));
        return reader;
    }

    private static <T> void drain(IggySourceReader<T> reader, RecordingOutput<T> output) throws Exception {
        for (int attempt = 0; attempt < 20; attempt++) {
            reader.pollNext(output);
        }
    }

    private static final class MetadataSchema implements DeserializationSchema<RecordMetadata> {
        @Override
        public RecordMetadata deserialize(byte[] data, RecordMetadata metadata) {
            return metadata;
        }

        @Override
        public TypeDescriptor<RecordMetadata> getProducedType() {
            return TypeDescriptor.of(RecordMetadata.class);
        }
    }
}
