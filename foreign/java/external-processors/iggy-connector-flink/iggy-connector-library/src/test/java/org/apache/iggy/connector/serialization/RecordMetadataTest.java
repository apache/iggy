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

package org.apache.iggy.connector.serialization;

import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class RecordMetadataTest {

    @Test
    void shouldCreateMetadataWithAllParameters() {
        RecordMetadata metadata = RecordMetadata.of("stream1", "topic1", 5, 1000L);

        assertThat(metadata.getStreamId()).isEqualTo("stream1");
        assertThat(metadata.getTopicId()).isEqualTo("topic1");
        assertThat(metadata.getPartitionId()).isEqualTo(5);
        assertThat(metadata.getOffset()).isEqualTo(1000L);
    }

    @Test
    void shouldCarryTheOriginOfAShadowTopic() {
        RecordMetadata shadow = RecordMetadata.of("__shadow_dc-b_orders", "payments", 0, 7L, Optional.of("dc-b"));
        RecordMetadata local = RecordMetadata.of("orders", "payments", 0, 7L);

        assertThat(shadow.getOrigin()).hasValue("dc-b");
        assertThat(local.getOrigin()).isEmpty();
        assertThat(RecordMetadata.empty().getOrigin()).isEmpty();
        assertThat(shadow)
                .isNotEqualTo(RecordMetadata.of("__shadow_dc-b_orders", "payments", 0, 7L, Optional.of("dc-c")));
        assertThat(shadow).isEqualTo(RecordMetadata.of("__shadow_dc-b_orders", "payments", 0, 7L, Optional.of("dc-b")));
        assertThat(shadow.toString()).contains("origin='dc-b'");
    }

    @Test
    void shouldCreateEmptyMetadata() {
        RecordMetadata metadata = RecordMetadata.empty();

        assertThat(metadata.getStreamId()).isNull();
        assertThat(metadata.getTopicId()).isNull();
        assertThat(metadata.getPartitionId()).isNull();
        assertThat(metadata.getOffset()).isNull();
    }

    @Test
    void shouldAllowNullValues() {
        RecordMetadata metadata = RecordMetadata.of(null, null, null, null);

        assertThat(metadata.getStreamId()).isNull();
        assertThat(metadata.getTopicId()).isNull();
        assertThat(metadata.getPartitionId()).isNull();
        assertThat(metadata.getOffset()).isNull();
    }

    @Test
    void shouldSupportPartialMetadata() {
        RecordMetadata streamOnly = RecordMetadata.of("stream1", null, null, null);
        assertThat(streamOnly.getStreamId()).isEqualTo("stream1");
        assertThat(streamOnly.getTopicId()).isNull();

        RecordMetadata streamAndTopic = RecordMetadata.of("stream1", "topic1", null, null);
        assertThat(streamAndTopic.getStreamId()).isEqualTo("stream1");
        assertThat(streamAndTopic.getTopicId()).isEqualTo("topic1");
        assertThat(streamAndTopic.getPartitionId()).isNull();
    }

    @Test
    void shouldSupportZeroValues() {
        RecordMetadata metadata = RecordMetadata.of("stream1", "topic1", 0, 0L);

        assertThat(metadata.getPartitionId()).isZero();
        assertThat(metadata.getOffset()).isZero();
    }

    @Test
    void shouldSupportLargeOffsets() {
        RecordMetadata metadata = RecordMetadata.of("stream1", "topic1", 999, Long.MAX_VALUE);

        assertThat(metadata.getPartitionId()).isEqualTo(999);
        assertThat(metadata.getOffset()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    void shouldImplementEqualsCorrectly() {
        RecordMetadata metadata1 = RecordMetadata.of("stream1", "topic1", 5, 1000L);
        RecordMetadata metadata2 = RecordMetadata.of("stream1", "topic1", 5, 1000L);
        RecordMetadata metadata3 = RecordMetadata.of("stream2", "topic1", 5, 1000L);
        RecordMetadata metadata4 = RecordMetadata.of("stream1", "topic2", 5, 1000L);
        RecordMetadata metadata5 = RecordMetadata.of("stream1", "topic1", 6, 1000L);
        RecordMetadata metadata6 = RecordMetadata.of("stream1", "topic1", 5, 2000L);

        assertThat(metadata1).isEqualTo(metadata2);
        assertThat(metadata1).hasSameHashCodeAs(metadata2);
        assertThat(metadata1).isNotEqualTo(metadata3);
        assertThat(metadata1).isNotEqualTo(metadata4);
        assertThat(metadata1).isNotEqualTo(metadata5);
        assertThat(metadata1).isNotEqualTo(metadata6);
        assertThat(metadata1).isEqualTo(metadata1);
        assertThat(metadata1).isNotEqualTo(null);
        assertThat(metadata1).isNotEqualTo(new Object());
    }

    @Test
    void shouldHandleEqualsWithNullFields() {
        RecordMetadata empty1 = RecordMetadata.empty();
        RecordMetadata empty2 = RecordMetadata.empty();
        RecordMetadata partial = RecordMetadata.of("stream1", null, null, null);

        assertThat(empty1).isEqualTo(empty2);
        assertThat(empty1).hasSameHashCodeAs(empty2);
        assertThat(empty1).isNotEqualTo(partial);
    }

    @Test
    void shouldImplementToStringCorrectly() {
        RecordMetadata metadata = RecordMetadata.of("stream1", "topic1", 5, 1000L);

        String toString = metadata.toString();
        assertThat(toString).contains("RecordMetadata");
        assertThat(toString).contains("stream1");
        assertThat(toString).contains("topic1");
        assertThat(toString).contains("partitionId=5");
        assertThat(toString).contains("offset=1000");
    }

    @Test
    void shouldHandleToStringWithNullFields() {
        RecordMetadata metadata = RecordMetadata.empty();

        String toString = metadata.toString();
        assertThat(toString).contains("RecordMetadata");
        assertThat(toString).contains("null");
    }

    @Test
    void shouldBeSerializable() {
        RecordMetadata metadata = RecordMetadata.of("stream1", "topic1", 5, 1000L);
        assertThat(metadata).isInstanceOf(java.io.Serializable.class);
    }

    @Test
    void shouldReuseEmptyInstance() {
        RecordMetadata empty1 = RecordMetadata.empty();
        RecordMetadata empty2 = RecordMetadata.empty();

        assertThat(empty1).isSameAs(empty2);
    }

    @Test
    void aStringKeyAndANumericKeyWithTheSameBytesAreTwoHeaders() {
        Map<HeaderKey, HeaderValue> userHeaders = Map.of(
                HeaderKey.fromString("A"),
                HeaderValue.fromString("text"),
                new HeaderKey(HeaderKind.Uint8, new byte[] {65}),
                HeaderValue.fromUint8((short) 7));

        RecordMetadata metadata =
                RecordMetadata.ofPolled("orders", "payments", 0, 7L, Optional.empty(), 1_000L, userHeaders);

        assertThat(metadata.getHeaders()).isEqualTo(userHeaders);
    }

    @Test
    void headersSurviveJavaSerialization() throws Exception {
        RecordMetadata polled = polledWithHeaders();

        RecordMetadata restored = roundTrip(polled);

        assertThat(restored).isEqualTo(polled).hasSameHashCodeAs(polled);
        assertThat(restored.getHeaders()).isEqualTo(polled.getHeaders());
    }

    @Test
    void headersSurviveKryoThatFlinkUsesForAShuffleOrAState() throws Exception {
        RecordMetadata polled = polledWithHeaders();
        KryoSerializer<RecordMetadata> serializer =
                new KryoSerializer<>(RecordMetadata.class, new SerializerConfigImpl());
        DataOutputSerializer out = new DataOutputSerializer(256);

        serializer.serialize(polled, out);
        RecordMetadata restored = serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));

        assertThat(restored.getHeaders()).isEqualTo(polled.getHeaders());
        assertThat(restored).isEqualTo(polled);
        assertThat(serializer.copy(polled).getHeaders()).isEqualTo(polled.getHeaders());
    }

    @Test
    void metadataWrittenBeforeHeadersExistedReadsAsNoHeaders() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(new org.apache.iggy.connector.serialization.legacy.RecordMetadata(
                    "orders", "payments", 2, 9L, "dc-b"));
        }

        RecordMetadata restored;
        try (ObjectInputStream in = new LegacyClassInputStream(bytes.toByteArray())) {
            restored = (RecordMetadata) in.readObject();
        }

        assertThat(restored.getHeaders()).isEmpty();
        assertThat(restored.getOrigin()).hasValue("dc-b");
        assertThat(restored.toString()).contains("offset=9");
        assertThat(restored).isEqualTo(RecordMetadata.of("orders", "payments", 2, 9L, Optional.of("dc-b")));
        assertThat(restored).hasSameHashCodeAs(RecordMetadata.of("orders", "payments", 2, 9L, Optional.of("dc-b")));
        assertThat(roundTrip(restored)).isEqualTo(restored);
    }

    @Test
    void aPolledMessageWithoutHeadersHasNone() {
        assertThat(RecordMetadata.ofPolled("orders", "payments", 0, 7L, Optional.empty(), 1_000L, Map.of())
                        .getHeaders())
                .isEmpty();
        assertThat(RecordMetadata.ofPolled("orders", "payments", 0, 7L, Optional.empty(), 1_000L, null)
                        .getHeaders())
                .isEmpty();
    }

    private static RecordMetadata polledWithHeaders() {
        Map<HeaderKey, HeaderValue> userHeaders = new HashMap<>();
        userHeaders.put(HeaderKey.fromString("trace"), HeaderValue.fromString("t-1"));
        userHeaders.put(new HeaderKey(HeaderKind.Uint8, new byte[] {65}), HeaderValue.fromInt64(42L));
        return RecordMetadata.ofPolled("orders", "payments", 0, 7L, Optional.of("dc-b"), 1_000L, userHeaders);
    }

    private static RecordMetadata roundTrip(RecordMetadata metadata) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(metadata);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (RecordMetadata) in.readObject();
        }
    }

    /** Reads the test's copy of the previous version of the class as the current one, as a restored savepoint does. */
    private static final class LegacyClassInputStream extends ObjectInputStream {

        private LegacyClassInputStream(byte[] bytes) throws IOException {
            super(new ByteArrayInputStream(bytes));
        }

        @Override
        protected Class<?> resolveClass(ObjectStreamClass desc) throws IOException, ClassNotFoundException {
            if (desc.getName().equals(org.apache.iggy.connector.serialization.legacy.RecordMetadata.class.getName())) {
                return RecordMetadata.class;
            }
            return super.resolveClass(desc);
        }
    }
}
