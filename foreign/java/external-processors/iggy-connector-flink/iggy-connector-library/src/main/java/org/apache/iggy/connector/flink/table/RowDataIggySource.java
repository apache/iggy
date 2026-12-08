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
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.UserCodeClassLoader;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.connector.config.OffsetConfig;
import org.apache.iggy.connector.flink.source.IggySource;
import org.apache.iggy.connector.flink.source.IggySourceSplit;

import javax.annotation.Nullable;

/** The source of an Iggy table: an {@link IggySource} that opens the table's format before each reader reads. */
final class RowDataIggySource extends IggySource<RowData> {

    private static final long serialVersionUID = 1L;

    private final RowDataDeserializationSchema rowDeserializer;

    @Nullable private final IggyClientFactory clientFactory;

    RowDataIggySource(
            ScanSettings settings,
            RowDataDeserializationSchema rowDeserializer,
            @Nullable IggyClientFactory clientFactory) {
        super(
                settings.connectionConfig(),
                settings.stream(),
                settings.topic(),
                settings.consumerGroup(),
                rowDeserializer,
                OffsetConfig.builder()
                        .resetStrategy(OffsetConfig.OffsetResetStrategy.EARLIEST)
                        .build(),
                settings.pollBatchSize(),
                settings.geoSources(),
                settings.discoveryInterval());
        this.rowDeserializer = rowDeserializer;
        this.clientFactory = clientFactory;
    }

    @Override
    public SourceReader<RowData, IggySourceSplit> createReader(SourceReaderContext readerContext) throws Exception {
        rowDeserializer.open(new InitializationContext() {
            @Override
            public MetricGroup getMetricGroup() {
                return readerContext.metricGroup().addGroup("deserializer");
            }

            @Override
            public UserCodeClassLoader getUserCodeClassLoader() {
                return readerContext.getUserCodeClassLoader();
            }
        });
        return super.createReader(readerContext);
    }

    @Override
    protected AsyncIggyTcpClient createAsyncIggyClient() {
        return clientFactory == null ? super.createAsyncIggyClient() : clientFactory.asyncClient(getConnectionConfig());
    }
}
