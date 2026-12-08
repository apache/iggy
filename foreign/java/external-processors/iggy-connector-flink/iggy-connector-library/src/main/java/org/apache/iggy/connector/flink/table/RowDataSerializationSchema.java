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

import org.apache.flink.api.common.serialization.SerializationSchema.InitializationContext;
import org.apache.flink.table.data.RowData;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.SerializationSchema;

import javax.annotation.Nullable;
import java.util.Optional;

/** Encodes a row with the table's format, and names the partition of {@code 'sink.partition-id'}, if any. */
final class RowDataSerializationSchema implements SerializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final org.apache.flink.api.common.serialization.SerializationSchema<RowData> format;

    @Nullable private final Integer partitionId;

    RowDataSerializationSchema(
            org.apache.flink.api.common.serialization.SerializationSchema<RowData> format,
            @Nullable Integer partitionId) {
        this.format = format;
        this.partitionId = partitionId;
    }

    @SuppressWarnings("checkstyle:IllegalThrows")
    void open(InitializationContext context) throws Exception {
        format.open(context);
    }

    @Override
    public byte[] serialize(RowData row) {
        byte[] payload = format.serialize(row);
        if (payload == null) {
            // The raw format encodes a NULL value as null, a tombstone for Kafka, which no Iggy message can carry.
            throw new ConnectorException(
                    "The format encoded a row as null, as the raw format does for a NULL value, and an Iggy message"
                            + " needs a payload",
                    ConnectorException.ErrorCode.SERIALIZATION_ERROR,
                    false);
        }
        return payload;
    }

    @Override
    public Optional<Integer> extractPartitionKey(RowData row) {
        return Optional.ofNullable(partitionId);
    }
}
