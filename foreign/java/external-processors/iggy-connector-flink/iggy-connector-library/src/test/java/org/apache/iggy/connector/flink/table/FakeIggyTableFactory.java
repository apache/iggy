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

import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.flink.source.FakeIggy;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The factory of {@code 'connector' = 'iggy-fake'} tables: Iggy tables whose clients talk to the {@link FakeIggy}
 * registered under the table's {@code 'address'}, so that SQL runs in a mini cluster without a server.
 */
public final class FakeIggyTableFactory extends IggyDynamicTableFactory {

    static final String IDENTIFIER = "iggy-fake";

    private static final Map<String, FakeIggy> SERVERS = new ConcurrentHashMap<>();

    public FakeIggyTableFactory() {
        super(new FakeClients());
    }

    /** Registers {@code iggy} under {@code address}, the value of the tables' {@code 'address'} option. */
    static void register(String address, FakeIggy iggy) {
        SERVERS.put(address, iggy);
    }

    static void unregister(String address) {
        SERVERS.remove(address);
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    private static final class FakeClients implements IggyClientFactory {

        private static final long serialVersionUID = 1L;

        @Override
        public AsyncIggyTcpClient asyncClient(IggyConnectionConfig connectionConfig) {
            return server(connectionConfig).client();
        }

        @Override
        public IggyTcpClient blockingClient(IggyConnectionConfig connectionConfig) {
            return server(connectionConfig).blockingClient();
        }

        private static FakeIggy server(IggyConnectionConfig connectionConfig) {
            FakeIggy iggy = SERVERS.get(connectionConfig.getServerAddress());
            if (iggy == null) {
                throw new IllegalStateException("No fake Iggy at " + connectionConfig.getServerAddress());
            }
            return iggy;
        }
    }
}
