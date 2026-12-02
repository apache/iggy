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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.iggy.connector.serialization.RecordMetadata;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/** The metadata columns that a table of the Iggy connector reads, by the key of {@code METADATA FROM}. */
enum ReadableMetadata {
    ORIGIN(
            "origin",
            DataTypes.STRING().nullable(),
            metadata -> metadata.getOrigin().map(StringData::fromString).orElse(null)),
    STREAM("stream", DataTypes.STRING().notNull(), metadata -> StringData.fromString(metadata.getStreamId())),
    TOPIC("topic", DataTypes.STRING().notNull(), metadata -> StringData.fromString(metadata.getTopicId())),
    PARTITION("partition", DataTypes.INT().notNull(), RecordMetadata::getPartitionId),
    OFFSET("offset", DataTypes.BIGINT().notNull(), RecordMetadata::getOffset),
    TIMESTAMP(
            "timestamp",
            DataTypes.TIMESTAMP_LTZ(3).notNull(),
            metadata -> TimestampData.fromEpochMillis(Math.floorDiv(metadata.getTimestampMicros(), 1_000L))),
    HEADERS(
            "headers",
            DataTypes.MAP(DataTypes.STRING().nullable(), DataTypes.BYTES().nullable())
                    .notNull(),
            ReadableMetadata::headers);

    private final String key;
    private final DataType dataType;
    private final Function<RecordMetadata, Object> converter;

    ReadableMetadata(String key, DataType dataType, Function<RecordMetadata, Object> converter) {
        this.key = key;
        this.dataType = dataType;
        this.converter = converter;
    }

    static ReadableMetadata ofKey(String key) {
        for (ReadableMetadata metadata : values()) {
            if (metadata.key.equals(key)) {
                return metadata;
            }
        }
        throw new IllegalArgumentException("Unknown metadata key: " + key);
    }

    String key() {
        return key;
    }

    DataType dataType() {
        return dataType;
    }

    /** The value of the column in Flink's internal data structures. */
    Object read(RecordMetadata metadata) {
        return converter.apply(metadata);
    }

    private static Object headers(RecordMetadata metadata) {
        Map<StringData, byte[]> headers = new HashMap<>(metadata.getHeaders().size() * 2);
        metadata.getHeaders().forEach((key, value) -> headers.put(StringData.fromString(key), value));
        return new GenericMapData(headers);
    }
}
