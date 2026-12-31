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

package org.apache.iggy.client.blocking.http;

import com.sun.net.httpserver.HttpServer;
import org.apache.iggy.system.ClientInfoDetails;
import org.apache.iggy.system.ConsumerGroupInfo;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class SystemHttpClientGetClientTest {

    // The body of GET /clients/{id} for a client in one consumer group, as the server writes it.
    private static final String CLIENT = """
            {"client_id": 5, "user_id": 0, "address": "127.0.0.1:50000", "transport": "TCP",
             "consumer_groups_count": 1,
             "consumer_groups": [{"stream_id": 1, "topic_id": 2, "group_id": 3}]}
            """;

    @Test
    void shouldReadTheGroupIdOfEachMembership() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/clients/5", exchange -> {
            byte[] body = CLIENT.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        try (var client =
                new IggyHttpClient("http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
                        + server.getAddress().getPort())) {
            var found = client.system().getClient(5L);

            assertThat(found)
                    .map(ClientInfoDetails::consumerGroups)
                    .hasValueSatisfying(
                            groups -> assertThat(groups).containsExactly(new ConsumerGroupInfo(1L, 2L, 3L)));
        } finally {
            server.stop(0);
        }
    }
}
