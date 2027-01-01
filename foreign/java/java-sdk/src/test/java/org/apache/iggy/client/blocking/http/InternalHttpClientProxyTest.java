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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class InternalHttpClientProxyTest {

    private final List<URI> proxiedRequests = new CopyOnWriteArrayList<>();
    private ProxySelector previousSelector;
    private HttpServer server;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            var body = "{}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        previousSelector = ProxySelector.getDefault();
        ProxySelector.setDefault(new RecordingSelector());
    }

    @AfterEach
    void tearDown() {
        ProxySelector.setDefault(previousSelector);
        server.stop(0);
    }

    @Test
    void givenJvmProxyWhenSendingRequestShouldConnectDirectly() throws IOException {
        try (var client = client()) {
            client.execute(client.prepareGetRequest("/stats"), Map.class);
        }

        assertThat(proxiedRequests).isEmpty();
    }

    @Test
    void givenJvmProxyWhenSendingDeferredRequestShouldConnectDirectly() throws IOException {
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        try (var client = client()) {
            client.executeDeferred(client.prepareGetRequest("/messages"), Map.class, deadlineNanos, 1024);
        }

        assertThat(proxiedRequests).isEmpty();
    }

    private InternalHttpClient client() {
        var url = "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
                + server.getAddress().getPort();
        return new InternalHttpClient(url, Optional.empty(), Optional.empty(), Optional.empty());
    }

    /** Every plain socket also asks the selector for a SOCKS proxy, so only the HTTP lookups count. */
    private final class RecordingSelector extends ProxySelector {
        @Override
        public List<Proxy> select(URI uri) {
            if ("http".equals(uri.getScheme())) {
                proxiedRequests.add(uri);
            }
            return List.of(Proxy.NO_PROXY);
        }

        @Override
        public void connectFailed(URI uri, SocketAddress address, IOException failure) {}
    }
}
