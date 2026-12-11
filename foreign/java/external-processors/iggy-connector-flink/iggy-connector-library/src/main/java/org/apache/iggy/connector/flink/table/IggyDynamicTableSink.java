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

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;

import javax.annotation.Nullable;

/**
 * The write of an Iggy table: an insert-only {@link org.apache.iggy.connector.flink.sink.IggySink} that encodes each
 * row with the table's format and sends it to a topic of this cluster.
 */
final class IggyDynamicTableSink implements DynamicTableSink {

    private final SinkSettings settings;
    private final EncodingFormat<SerializationSchema<RowData>> encodingFormat;
    private final DataType physicalDataType;
    private final String tableName;

    @Nullable private final IggyClientFactory clientFactory;

    IggyDynamicTableSink(
            SinkSettings settings,
            EncodingFormat<SerializationSchema<RowData>> encodingFormat,
            DataType physicalDataType,
            String tableName,
            @Nullable IggyClientFactory clientFactory) {
        this.settings = settings;
        this.encodingFormat = encodingFormat;
        this.physicalDataType = physicalDataType;
        this.tableName = tableName;
        this.clientFactory = clientFactory;
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        return ChangelogMode.insertOnly();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        SerializationSchema<RowData> format = encodingFormat.createRuntimeEncoder(context, physicalDataType);
        RowDataIggySink sink = new RowDataIggySink(
                settings, new RowDataSerializationSchema(format, settings.partitionId()), clientFactory);
        return SinkV2Provider.of(sink, settings.parallelism());
    }

    @Override
    public DynamicTableSink copy() {
        return new IggyDynamicTableSink(settings, encodingFormat, physicalDataType, tableName, clientFactory);
    }

    @Override
    public String asSummaryString() {
        return "Iggy table sink " + tableName;
    }

    SinkSettings settings() {
        return settings;
    }
}
