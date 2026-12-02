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
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.connector.serialization.TypeDescriptor;

import java.io.IOException;
import java.util.List;

/**
 * Decodes a message with the table's format and appends the metadata columns that the query reads.
 *
 * <p>A message that the format cannot decode fails the source, as Flink's other SQL connectors do. A format option
 * such as {@code 'json.ignore-parse-errors'} makes the format skip it instead.
 */
final class RowDataDeserializationSchema implements DeserializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final org.apache.flink.api.common.serialization.DeserializationSchema<RowData> format;
    private final List<ReadableMetadata> metadataColumns;

    RowDataDeserializationSchema(
            org.apache.flink.api.common.serialization.DeserializationSchema<RowData> format,
            List<ReadableMetadata> metadataColumns) {
        this.format = format;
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
            throw new ConnectorException(
                    "Failed to decode the message at offset " + metadata.getOffset() + " of partition "
                            + metadata.getPartitionId() + " of " + metadata.getStreamId() + "/"
                            + metadata.getTopicId(),
                    e,
                    ConnectorException.ErrorCode.SERIALIZATION_ERROR,
                    false);
        }
        if (physical == null || metadataColumns.isEmpty()) {
            return physical;
        }
        GenericRowData metadataRow = new GenericRowData(metadataColumns.size());
        for (int position = 0; position < metadataColumns.size(); position++) {
            metadataRow.setField(position, metadataColumns.get(position).read(metadata));
        }
        return new JoinedRowData(physical.getRowKind(), physical, metadataRow);
    }

    @Override
    public TypeDescriptor<RowData> getProducedType() {
        return TypeDescriptor.of(RowData.class);
    }
}
