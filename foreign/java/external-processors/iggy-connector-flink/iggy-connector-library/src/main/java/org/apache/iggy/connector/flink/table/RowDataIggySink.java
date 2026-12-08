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

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.table.data.RowData;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.connector.flink.sink.IggySink;

import javax.annotation.Nullable;
import java.io.IOException;

/** The sink of an Iggy table: an {@link IggySink} that opens the table's format before each writer writes. */
final class RowDataIggySink extends IggySink<RowData> {

    private static final long serialVersionUID = 1L;

    private final RowDataSerializationSchema rowSerializer;

    @Nullable private final IggyClientFactory clientFactory;

    RowDataIggySink(
            SinkSettings settings,
            RowDataSerializationSchema rowSerializer,
            @Nullable IggyClientFactory clientFactory) {
        super(
                settings.connectionConfig(),
                settings.stream(),
                settings.topic(),
                rowSerializer,
                settings.batchSize(),
                settings.flushInterval(),
                settings.partitioningStrategy());
        this.rowSerializer = rowSerializer;
        this.clientFactory = clientFactory;
    }

    @Override
    @SuppressWarnings("checkstyle:IllegalCatch")
    public SinkWriter<RowData> createWriter(WriterInitContext context) throws IOException {
        try {
            rowSerializer.open(context.asSerializationSchemaInitializationContext());
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to open the format of the Iggy sink", e);
        }
        return super.createWriter(context);
    }

    @Override
    protected IggyTcpClient createTcpClient() {
        return clientFactory == null ? super.createTcpClient() : clientFactory.blockingClient(getConnectionConfig());
    }
}
