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

import org.apache.flink.api.common.serialization.DeserializationSchema.InitializationContext;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.util.Collector;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.connector.serialization.TypeDescriptor;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.function.Consumer;

/**
 * Decodes a message with the table's format and appends the metadata columns that the query reads.
 *
 * <p>A message that the format cannot decode fails the source, as Flink's other SQL connectors do. A format option
 * such as {@code 'json.ignore-parse-errors'} makes the format skip it instead. A message may hold several rows, such
 * as a JSON array of objects, and each becomes a row of the table.
 *
 * <p>The source holds the rows of a polled batch before it emits them, while a format may hand out one mutable row
 * for every row it decodes, so each row is copied.
 */
final class RowDataDeserializationSchema implements DeserializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final org.apache.flink.api.common.serialization.DeserializationSchema<RowData> format;
    private final TypeSerializer<RowData> physicalSerializer;
    private final List<ReadableMetadata> metadataColumns;

    RowDataDeserializationSchema(
            org.apache.flink.api.common.serialization.DeserializationSchema<RowData> format,
            TypeSerializer<RowData> physicalSerializer,
            List<ReadableMetadata> metadataColumns) {
        this.format = format;
        this.physicalSerializer = physicalSerializer;
        this.metadataColumns = List.copyOf(metadataColumns);
    }

    @SuppressWarnings("checkstyle:IllegalThrows")
    void open(InitializationContext context) throws Exception {
        format.open(context);
    }

    @Override
    public RowData deserialize(byte[] data, RecordMetadata metadata) {
        RowData physical;
        try {
            physical = format.deserialize(data);
        } catch (IOException e) {
            throw decodeFailure(metadata, e);
        }
        return physical == null ? null : withMetadata(physicalSerializer.copy(physical), metadataRow(metadata));
    }

    @Override
    public void deserialize(byte[] data, RecordMetadata metadata, Consumer<RowData> out) {
        try {
            format.deserialize(data, new Collector<>() {
                @Nullable private GenericRowData metadataRow;

                @Override
                public void collect(RowData physical) {
                    if (metadataRow == null) {
                        metadataRow = metadataRow(metadata);
                    }
                    out.accept(withMetadata(physicalSerializer.copy(physical), metadataRow));
                }

                @Override
                public void close() {}
            });
        } catch (IOException e) {
            throw decodeFailure(metadata, e);
        }
    }

    @Nullable private GenericRowData metadataRow(RecordMetadata metadata) {
        if (metadataColumns.isEmpty()) {
            return null;
        }
        GenericRowData metadataRow = new GenericRowData(metadataColumns.size());
        for (int position = 0; position < metadataColumns.size(); position++) {
            metadataRow.setField(position, metadataColumns.get(position).read(metadata));
        }
        return metadataRow;
    }

    private static RowData withMetadata(RowData physical, @Nullable GenericRowData metadataRow) {
        return metadataRow == null ? physical : new JoinedRowData(physical.getRowKind(), physical, metadataRow);
    }

    private static ConnectorException decodeFailure(RecordMetadata metadata, IOException cause) {
        return new ConnectorException(
                "Failed to decode the message at offset " + metadata.getOffset() + " of partition "
                        + metadata.getPartitionId() + " of " + metadata.getStreamId() + "/" + metadata.getTopicId(),
                cause,
                ConnectorException.ErrorCode.SERIALIZATION_ERROR,
                false);
    }

    @Override
    public TypeDescriptor<RowData> getProducedType() {
        return TypeDescriptor.of(RowData.class);
    }
}
