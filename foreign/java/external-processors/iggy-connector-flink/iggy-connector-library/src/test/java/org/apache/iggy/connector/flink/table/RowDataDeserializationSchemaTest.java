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

package org.apache.iggy.connector.flink.table;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.util.Collector;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowDataDeserializationSchemaTest {

    private static final long APPEND_MICROS = 1_767_225_600_123_456L;
    private static final byte[] PAYLOAD = "payment-1".getBytes(StandardCharsets.UTF_8);
    private static final TypeSerializer<RowData> TEXT_ROW = InternalTypeInfo.of(
                    RowType.of(new VarCharType(VarCharType.MAX_LENGTH)))
            .createSerializer(new SerializerConfigImpl());

    @Test
    void eachMetadataColumnReadsItsField() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.values()));
        RecordMetadata metadata = RecordMetadata.of(
                "__shadow_dc-b_orders",
                "payments",
                3,
                41L,
                Optional.of("dc-b"),
                APPEND_MICROS,
                Map.of(HeaderKey.fromString("trace"), HeaderValue.fromString("abc")));

        RowData row = schema.deserialize(PAYLOAD, metadata);

        assertThat(row.getArity()).isEqualTo(1 + ReadableMetadata.values().length);
        assertThat(row.getString(0).toString()).isEqualTo("payment-1");
        assertThat(row.getString(1).toString()).isEqualTo("dc-b");
        assertThat(row.getString(2).toString()).isEqualTo("__shadow_dc-b_orders");
        assertThat(row.getString(3).toString()).isEqualTo("payments");
        assertThat(row.getInt(4)).isEqualTo(3);
        assertThat(row.getLong(5)).isEqualTo(41L);
        assertThat(row.getTimestamp(6, 3)).isEqualTo(TimestampData.fromEpochMillis(APPEND_MICROS / 1000));
        MapData headers = row.getMap(7);
        assertThat(headers.size()).isEqualTo(1);
        assertThat(headers.keyArray().getString(0).toString()).isEqualTo("trace");
        assertThat(new String(headers.valueArray().getBinary(0), StandardCharsets.UTF_8))
                .isEqualTo("abc");
    }

    @Test
    void theOriginOfARecordOfTheLocalTopicIsNull() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.ORIGIN));

        RowData row = schema.deserialize(
                PAYLOAD, RecordMetadata.of("orders", "payments", 0, 0L, Optional.empty(), APPEND_MICROS, Map.of()));

        assertThat(row.isNullAt(1)).isTrue();
    }

    @Test
    void theColumnsFollowTheOrderOfTheQuery() {
        RowDataDeserializationSchema schema = new RowDataDeserializationSchema(
                new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.OFFSET, ReadableMetadata.PARTITION));

        RowData row = schema.deserialize(
                PAYLOAD, RecordMetadata.of("orders", "payments", 2, 9L, Optional.empty(), APPEND_MICROS, Map.of()));

        assertThat(row.getLong(1)).isEqualTo(9L);
        assertThat(row.getInt(2)).isEqualTo(2);
    }

    @Test
    void withoutMetadataColumnsTheRowIsTheFormatsRow() {
        RowDataDeserializationSchema schema = new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of());

        RowData row = schema.deserialize(PAYLOAD, RecordMetadata.of("orders", "payments", 0, 0L));

        assertThat(row).isInstanceOf(GenericRowData.class);
        assertThat(row.getArity()).isEqualTo(1);
    }

    @Test
    void aMessageThatTheFormatSkipsIsSkipped() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.OFFSET));

        assertThat(schema.deserialize(new byte[0], RecordMetadata.of("orders", "payments", 0, 0L)))
                .isNull();
    }

    @Test
    void aMessageThatTheFormatCannotDecodeFailsTheSource() {
        RowDataDeserializationSchema schema = new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of());
        byte[] undecodable = {(byte) 0xff};

        assertThatThrownBy(() -> schema.deserialize(undecodable, RecordMetadata.of("orders", "payments", 1, 5L)))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("offset 5 of partition 1 of orders/payments");
    }

    @Test
    void eachRowOfAMessageGetsTheMessagesMetadata() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.OFFSET));
        List<RowData> rows = new ArrayList<>();

        schema.deserialize(
                "card,cash".getBytes(StandardCharsets.UTF_8),
                RecordMetadata.of("orders", "payments", 0, 12L),
                rows::add);

        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getString(0).toString()).isEqualTo("card");
        assertThat(rows.get(1).getString(0).toString()).isEqualTo("cash");
        assertThat(rows).allSatisfy(row -> assertThat(row.getLong(1)).isEqualTo(12L));
    }

    @Test
    void theRowsOfAFormatThatReusesOneRowStayApart() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new ReusingTextFormat(), TEXT_ROW, List.of(ReadableMetadata.OFFSET));
        List<RowData> rows = new ArrayList<>();

        schema.deserialize(
                "card,cash".getBytes(StandardCharsets.UTF_8),
                RecordMetadata.of("orders", "payments", 0, 12L),
                rows::add);
        RowData single = schema.deserialize(PAYLOAD, RecordMetadata.of("orders", "payments", 0, 13L));
        schema.deserialize("cheque".getBytes(StandardCharsets.UTF_8), RecordMetadata.of("orders", "payments", 0, 14L));

        assertThat(rows).extracting(row -> row.getString(0).toString()).containsExactly("card", "cash");
        assertThat(single.getString(0).toString()).isEqualTo("payment-1");
    }

    @Test
    void theRowsOfAMessageShareOneMetadataRow() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.HEADERS));
        List<RowData> rows = new ArrayList<>();

        schema.deserialize(
                "card,cash".getBytes(StandardCharsets.UTF_8),
                RecordMetadata.of(
                        "orders",
                        "payments",
                        0,
                        12L,
                        Optional.empty(),
                        APPEND_MICROS,
                        Map.of(HeaderKey.fromString("trace"), HeaderValue.fromString("abc"))),
                rows::add);

        assertThat(rows).hasSize(2);
        assertThat(rows.get(1).getMap(1)).isSameAs(rows.get(0).getMap(1));
    }

    @Test
    void aStringHeaderKeyAndANumericOneAreTwoColumnKeys() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.HEADERS));

        RowData row = schema.deserialize(
                PAYLOAD,
                RecordMetadata.of(
                        "orders",
                        "payments",
                        0,
                        12L,
                        Optional.empty(),
                        APPEND_MICROS,
                        Map.of(
                                HeaderKey.fromString("A"),
                                HeaderValue.fromString("text"),
                                new HeaderKey(HeaderKind.Uint8, new byte[] {65}),
                                HeaderValue.fromUint8((short) 7))));

        assertThat(headersByKey(row.getMap(1)))
                .containsOnlyKeys("A", "uint8:41")
                .hasEntrySatisfying("A", value -> assertThat(value).isEqualTo("text".getBytes(StandardCharsets.UTF_8)))
                .hasEntrySatisfying("uint8:41", value -> assertThat(value).isEqualTo(new byte[] {7}));
    }

    @Test
    void aStringHeaderKeyThatSpellsANumericKeyOfTheSameMessageFailsTheSource() {
        RowDataDeserializationSchema schema =
                new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of(ReadableMetadata.HEADERS));
        RecordMetadata metadata = RecordMetadata.of(
                "orders",
                "payments",
                1,
                5L,
                Optional.empty(),
                APPEND_MICROS,
                Map.of(
                        HeaderKey.fromString("uint8:41"),
                        HeaderValue.fromString("text"),
                        new HeaderKey(HeaderKind.Uint8, new byte[] {65}),
                        HeaderValue.fromUint8((short) 7)));

        assertThatThrownBy(() -> schema.deserialize(PAYLOAD, metadata))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("offset 5 of partition 1 of orders/payments")
                .hasMessageContaining("'uint8:41'");
    }

    @Test
    void aMessageWithSeveralRowsThatTheFormatCannotDecodeFailsTheSource() {
        RowDataDeserializationSchema schema = new RowDataDeserializationSchema(new TextFormat(), TEXT_ROW, List.of());
        byte[] undecodable = {(byte) 0xff};

        assertThatThrownBy(() ->
                        schema.deserialize(undecodable, RecordMetadata.of("orders", "payments", 1, 5L), row -> {}))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("offset 5 of partition 1 of orders/payments");
    }

    private static Map<String, byte[]> headersByKey(MapData headers) {
        Map<String, byte[]> byKey = new HashMap<>();
        for (int position = 0; position < headers.size(); position++) {
            byKey.put(
                    headers.keyArray().getString(position).toString(),
                    headers.valueArray().getBinary(position));
        }
        return byKey;
    }

    /**
     * One STRING column of the UTF-8 payload; skips an empty payload and fails on a 0xff byte. Given a collector, it
     * emits a row for each comma separated part, as flink-json does for each object of an array.
     */
    private static final class TextFormat implements DeserializationSchema<RowData> {

        @Override
        public RowData deserialize(byte[] message) throws IOException {
            if (message.length == 0) {
                return null;
            }
            if (message[0] == (byte) 0xff) {
                throw new IOException("not text");
            }
            return GenericRowData.of(StringData.fromBytes(message));
        }

        @Override
        public void deserialize(byte[] message, Collector<RowData> out) throws IOException {
            if (message.length > 0 && message[0] == (byte) 0xff) {
                throw new IOException("not text");
            }
            for (String part : new String(message, StandardCharsets.UTF_8).split(",")) {
                if (!part.isEmpty()) {
                    out.collect(GenericRowData.of(StringData.fromString(part)));
                }
            }
        }

        @Override
        public boolean isEndOfStream(RowData nextElement) {
            return false;
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return null;
        }
    }

    /** Decodes as {@link TextFormat} does into a single row that it changes for each row it decodes. */
    private static final class ReusingTextFormat implements DeserializationSchema<RowData> {

        private final GenericRowData reused = new GenericRowData(1);

        @Override
        public RowData deserialize(byte[] message) {
            reused.setField(0, StringData.fromBytes(message));
            return reused;
        }

        @Override
        public void deserialize(byte[] message, Collector<RowData> out) {
            for (String part : new String(message, StandardCharsets.UTF_8).split(",")) {
                reused.setField(0, StringData.fromString(part));
                out.collect(reused);
            }
        }

        @Override
        public boolean isEndOfStream(RowData nextElement) {
            return false;
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return null;
        }
    }
}
