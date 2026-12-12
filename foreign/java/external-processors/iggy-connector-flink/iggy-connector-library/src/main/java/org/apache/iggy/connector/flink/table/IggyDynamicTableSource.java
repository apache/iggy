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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.abilities.SupportsWatermarkPushDown;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The scan of an Iggy table: an unbounded, insert-only {@link IggySource} that decodes each message with the table's
 * format and appends the metadata columns that the query reads.
 *
 * <p>The source takes the watermark strategy of the table, so each partition generates its own watermark, and a
 * partition that stays idle for {@code 'scan.watermark.idle-timeout'} stops holding back event time.
 */
final class IggyDynamicTableSource implements ScanTableSource, SupportsReadingMetadata, SupportsWatermarkPushDown {

    private static final String OPERATOR_NAME = "IggySource";

    private final ScanSettings settings;
    private final DecodingFormat<DeserializationSchema<RowData>> decodingFormat;
    private final DataType physicalDataType;
    private final String tableName;

    @Nullable private final IggyClientFactory clientFactory;

    private DataType producedDataType;
    private List<ReadableMetadata> metadataColumns = List.of();

    @Nullable private WatermarkStrategy<RowData> watermarkStrategy;

    IggyDynamicTableSource(
            ScanSettings settings,
            DecodingFormat<DeserializationSchema<RowData>> decodingFormat,
            DataType physicalDataType,
            String tableName,
            @Nullable IggyClientFactory clientFactory) {
        this.settings = settings;
        this.decodingFormat = decodingFormat;
        this.physicalDataType = physicalDataType;
        this.producedDataType = physicalDataType;
        this.tableName = tableName;
        this.clientFactory = clientFactory;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        DeserializationSchema<RowData> format = decodingFormat.createRuntimeDecoder(context, physicalDataType);
        TypeSerializer<RowData> physicalSerializer =
                context.<RowData>createTypeInformation(physicalDataType).createSerializer(new SerializerConfigImpl());
        RowDataIggySource source = new RowDataIggySource(
                settings, new RowDataDeserializationSchema(format, physicalSerializer, metadataColumns), clientFactory);
        TypeInformation<RowData> producedType = context.createTypeInformation(producedDataType);
        WatermarkStrategy<RowData> strategy =
                watermarkStrategy == null ? WatermarkStrategy.noWatermarks() : watermarkStrategy;

        return new DataStreamScanProvider() {
            @Override
            public DataStream<RowData> produceDataStream(
                    ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
                DataStreamSource<RowData> stream = execEnv.fromSource(source, strategy, OPERATOR_NAME, producedType);
                providerContext.generateUid(OPERATOR_NAME).ifPresent(stream::uid);
                return stream;
            }

            @Override
            public boolean isBounded() {
                return false;
            }
        };
    }

    @Override
    public Map<String, DataType> listReadableMetadata() {
        Map<String, DataType> metadata = new LinkedHashMap<>();
        for (ReadableMetadata column : ReadableMetadata.values()) {
            metadata.put(column.key(), column.dataType());
        }
        return metadata;
    }

    @Override
    public void applyReadableMetadata(List<String> metadataKeys, DataType producedDataType) {
        List<ReadableMetadata> columns = new ArrayList<>(metadataKeys.size());
        for (String key : metadataKeys) {
            columns.add(ReadableMetadata.ofKey(key));
        }
        this.metadataColumns = List.copyOf(columns);
        this.producedDataType = producedDataType;
    }

    @Override
    public void applyWatermark(WatermarkStrategy<RowData> watermarkStrategy) {
        this.watermarkStrategy = watermarkStrategy;
    }

    @Override
    public DynamicTableSource copy() {
        IggyDynamicTableSource copy =
                new IggyDynamicTableSource(settings, decodingFormat, physicalDataType, tableName, clientFactory);
        copy.producedDataType = producedDataType;
        copy.metadataColumns = metadataColumns;
        copy.watermarkStrategy = watermarkStrategy;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "Iggy table source " + tableName;
    }

    List<ReadableMetadata> metadataColumns() {
        return metadataColumns;
    }

    ScanSettings settings() {
        return settings;
    }
}
