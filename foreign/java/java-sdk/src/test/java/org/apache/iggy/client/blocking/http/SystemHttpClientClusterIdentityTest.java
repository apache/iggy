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
import org.apache.iggy.cluster.ClusterIdentity;
import org.apache.iggy.cluster.ClusterUid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.core.JacksonException;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SystemHttpClientClusterIdentityTest {

    private static final BigInteger U128_MAX = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);

    @Test
    void shouldGetTheIdentityRouteAndReadTheUidFromItsHexText() throws IOException {
        String body = """
                {"name":"iggy-cluster","geo_origin":"dc-a","cluster_uid":"fffffffffffffffffffffffffffffffd"}""";
        try (var server = new IdentityServer(body);
                var client = new IggyHttpClient(server.url())) {
            ClusterIdentity identity = client.system().getClusterIdentity();

            assertThat(server.requests).containsExactly("GET /cluster/identity");
            assertThat(identity)
                    .isEqualTo(new ClusterIdentity(
                            "iggy-cluster",
                            Optional.of("dc-a"),
                            Optional.of(new ClusterUid(U128_MAX.subtract(BigInteger.TWO)))));
        }
    }

    @Test
    void shouldReadNullsAsAClusterWithoutAnOriginOrAUid() throws IOException {
        String body = """
                {"name":"iggy-cluster","geo_origin":null,"cluster_uid":null}""";
        try (var server = new IdentityServer(body);
                var client = new IggyHttpClient(server.url())) {
            ClusterIdentity identity = client.system().getClusterIdentity();

            assertThat(identity).isEqualTo(new ClusterIdentity("iggy-cluster", Optional.empty(), Optional.empty()));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"7\"", "7", "\"+0000000000000000000000000000007\""})
    void shouldRefuseAUidThatIsNot32HexCharacters(String clusterUid) throws IOException {
        String body = """
                {"name":"iggy-cluster","geo_origin":"dc-a","cluster_uid":%s}""".formatted(clusterUid);
        try (var server = new IdentityServer(body);
                var client = new IggyHttpClient(server.url())) {
            assertThatThrownBy(() -> client.system().getClusterIdentity()).isInstanceOf(JacksonException.class);
        }
    }

    @Test
    void shouldWriteTheUidBackAsTheHexTextTheServerSent() {
        var identity = new ClusterIdentity(
                "iggy-cluster", Optional.of("dc-a"), Optional.of(new ClusterUid(BigInteger.valueOf(0x0102))));

        String json = ObjectMapperFactory.getInstance().writeValueAsString(identity);

        assertThat(json).isEqualTo("""
                        {"name":"iggy-cluster","geo_origin":"dc-a","cluster_uid":"00000000000000000000000000000102"}""");
    }

    private static final class IdentityServer implements AutoCloseable {
        private final HttpServer server;
        private final List<String> requests = new CopyOnWriteArrayList<>();

        IdentityServer(String body) throws IOException {
            byte[] answer = body.getBytes(StandardCharsets.UTF_8);
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", exchange -> {
                requests.add(exchange.getRequestMethod() + " "
                        + exchange.getRequestURI().getRawPath());
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, answer.length);
                exchange.getResponseBody().write(answer);
                exchange.close();
            });
            server.start();
        }

        String url() {
            return "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
                    + server.getAddress().getPort();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
