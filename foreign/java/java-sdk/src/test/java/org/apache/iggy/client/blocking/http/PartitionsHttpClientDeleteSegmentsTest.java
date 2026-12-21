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
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

class PartitionsHttpClientDeleteSegmentsTest {

    @Test
    void shouldSendTheStreamAndTheTopicAsEscapedPathSegments() throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            client.partitions().deleteSegments(StreamId.of(1L), TopicId.of(2L), 0L, 4294967295L);
            client.partitions().deleteSegments(StreamId.of("my stream"), TopicId.of("a/b?c#d"), 4294967295L, 0L);

            assertThat(server.requests)
                    .containsExactly(
                            "DELETE /streams/1/topics/2/partitions/0?segments_count=4294967295",
                            "DELETE /streams/my%20stream/topics/a%2Fb%3Fc%23d/partitions/4294967295?segments_count=0");
        }
    }

    @ParameterizedTest
    @CsvSource({"3, -1", "3, 4294967296", "-1, 5", "4294967296, 5", ", 5", "3,"})
    void shouldRefuseInvalidArgumentsBeforeSendingARequest(Long partitionId, Long segmentsCount) throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            assertThatThrownBy(() -> client.partitions()
                            .deleteSegments(StreamId.of(1L), TopicId.of(2L), partitionId, segmentsCount))
                    .isInstanceOf(IggyInvalidArgumentException.class);
            assertThat(server.requests).isEmpty();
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

            assertThat(deleteOnce(client, server))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED));
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            503 | Service unavailable                        | TRANSIENT_NOT_COMMITTED
            503 | {"code":{}}                                | TRANSIENT_NOT_COMMITTED
            503 | {"id":57,"id":58,"code":"server_busy"}     | TRANSIENT_NOT_COMMITTED
            503 | {"id":58,"code":"server_busy"} {}          | TRANSIENT_NOT_COMMITTED
            503 | {"id":57,"code":"transient_not_committed"} | TRANSIENT_NOT_COMMITTED
            503 | {"id":57,"code":"transient_not_accepted"}  | TRANSIENT_NOT_COMMITTED
            503 | {"id":58,"code":"transient_not_committed"} | TRANSIENT_NOT_COMMITTED
            504 | Gateway timeout                            | TRANSIENT_NOT_COMMITTED
            503 | {"id":58,"code":"transient_not_accepted"}  | TRANSIENT_NOT_ACCEPTED
            503 | {"id":58,"code":"server_busy"}             | TRANSIENT_NOT_ACCEPTED
            429 | {"id":58,"code":"transient_not_accepted"}  | TRANSIENT_NOT_ACCEPTED
            """)
    void shouldReportTheOutcomeWithoutResendingTheDelete(int status, String body, IggyErrorCode expected)
            throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(reply(status, body, false));

            assertThat(deleteOnce(client, server))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getErrorCode()).isEqualTo(expected));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldTreatAnOversizedRefusalAsUncertain(boolean chunked) throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            String body = "{\"id\":58,\"code\":\"transient_not_accepted\"}" + " ".repeat(64 * 1024);
            server.scriptedAnswers.add(reply(HttpStatus.SC_SERVICE_UNAVAILABLE, body, chunked));

            assertThat(deleteOnce(client, server))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED))
                    .hasCauseInstanceOf(IggyMalformedResponseException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {HttpStatus.SC_SEE_OTHER, HttpStatus.SC_TEMPORARY_REDIRECT})
    void shouldNotFollowARedirectToAnotherPartition(int status) throws IOException {
        try (var server = new RecordingServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(exchange -> {
                exchange.getResponseHeaders()
                        .set(HttpHeaders.LOCATION, "/streams/1/topics/2/partitions/4?segments_count=5");
                exchange.sendResponseHeaders(status, -1);
                exchange.close();
            });

            assertThat(deleteOnce(client, server))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("HTTP " + status);
        }
    }

    @Test
    void shouldKeepTheConfiguredResponseTimeout() throws IOException {
        try (var server = new RecordingServer();
                var client = IggyHttpClient.builder()
                        .url(server.url())
                        .requestTimeout(Duration.ofMillis(250))
                        .build()) {
            var release = new CountDownLatch(1);
            server.scriptedAnswers.add(exchange -> {
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    exchange.close();
                }
            });

            try {
                assertThat(deleteOnce(client, server))
                        .isInstanceOfSatisfying(
                                IggyServerException.class,
                                error -> assertThat(error.getErrorCode())
                                        .isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED))
                        .hasRootCauseInstanceOf(SocketTimeoutException.class);
            } finally {
                release.countDown();
            }
        }
    }

    private static HttpHandler reply(int status, String body, boolean chunked) {
        return exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, chunked ? 0 : bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        };
    }

    private static Throwable deleteOnce(IggyHttpClient client, RecordingServer server) {
        var failure = catchThrowable(() -> client.partitions().deleteSegments(StreamId.of(1L), TopicId.of(2L), 3L, 5L));
        assertThat(server.requests).containsExactly("DELETE /streams/1/topics/2/partitions/3?segments_count=5");
        return failure;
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
