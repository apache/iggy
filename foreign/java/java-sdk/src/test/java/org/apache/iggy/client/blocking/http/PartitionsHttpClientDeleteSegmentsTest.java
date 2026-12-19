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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionsHttpClientDeleteSegmentsTest {

    @Test
    void shouldSendTheStreamAndTheTopicAsEscapedPathSegments() throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            client.partitions().deleteSegments(StreamId.of(1L), TopicId.of(2L), 3L, 5L);
            client.partitions().deleteSegments(StreamId.of("my stream"), TopicId.of("a/b?c#d"), 3L, 5L);

            assertThat(server.requests)
                    .containsExactly(
                            "DELETE /streams/1/topics/2/partitions/3?segments_count=5",
                            "DELETE /streams/my%20stream/topics/a%2Fb%3Fc%23d/partitions/3?segments_count=5");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "007", "+1", "4294967295"})
    void shouldRefuseANameThatReadsAsANumberWithoutSendingARequest(String name) throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            assertThatThrownBy(() -> client.partitions().deleteSegments(StreamId.of(name), TopicId.of(2L), 3L, 5L))
                    .isInstanceOf(IggyInvalidArgumentException.class);
            assertThatThrownBy(() -> client.partitions().deleteSegments(StreamId.of(1L), TopicId.of(name), 3L, 5L))
                    .isInstanceOf(IggyInvalidArgumentException.class);

            assertThat(server.requests).isEmpty();
        }
    }

    @Test
    void shouldNotResendADeleteWhoseAnswerIsLost() throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(HttpExchange::close);

            assertThatThrownBy(() -> client.partitions().deleteSegments(StreamId.of(1L), TopicId.of(2L), 3L, 5L))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly("DELETE /streams/1/topics/2/partitions/3?segments_count=5");
        }
    }

    private static final class RecordingServer implements AutoCloseable {
        private final HttpServer server;
        private final List<String> requests = new CopyOnWriteArrayList<>();
        // Answers given in place of a 204, one per request.
        private final Queue<HttpHandler> scriptedAnswers = new ConcurrentLinkedQueue<>();

        RecordingServer() throws IOException {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", exchange -> {
                requests.add(exchange.getRequestMethod() + " "
                        + exchange.getRequestURI().getRawPath() + "?"
                        + exchange.getRequestURI().getRawQuery());
                HttpHandler scripted = scriptedAnswers.poll();
                if (scripted != null) {
                    scripted.handle(exchange);
                    return;
                }
                exchange.sendResponseHeaders(204, -1);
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
