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
import org.apache.hc.core5.http.HttpStatus;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageId;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MessagesHttpClientSendContextTest {

    private static final ObjectMapper MAPPER = ObjectMapperFactory.getInstance();
    private static final StreamId STREAM = StreamId.of(1L);
    private static final TopicId TOPIC = TopicId.of(2L);
    private static final String GET_TOPIC = "GET /streams/1/topics/2";
    private static final String POST_MESSAGES = "POST /streams/1/topics/2/messages";
    private static final String POLL_MESSAGES = "GET /streams/1/topics/2/messages";
    private static final String POST_DEFERRED_POLL = "POST /streams/1/topics/2/messages/deferred";
    private static final String DELETE_STREAM = "DELETE /streams/1";
    private static final String STORE_OFFSET = "PUT /streams/1/topics/2/consumer-offsets";
    private static final String DELETE_OFFSET = "DELETE /streams/1/topics/2/consumer-offsets/7";
    private static final org.apache.iggy.consumergroup.Consumer CONSUMER =
            org.apache.iggy.consumergroup.Consumer.of(7L);
    // A context with incarnation 0 that names an owner and an op, which the server refuses with HistoryUnavailable.
    private static final PartitionContext ZERO_INCARNATION =
            new PartitionContext(BigInteger.ZERO, BigInteger.valueOf(9), BigInteger.valueOf(100));
    private static final int TRANSIENT_NOT_COMMITTED = 57;
    private static final int FREE_SPACE_RESERVE_REACHED = 4109;
    private static final int FETCH_PROGRESS_UNCERTAIN = 14010;
    private static final int HISTORY_UNAVAILABLE = 87;
    private static final int UNAUTHORIZED = 41;
    private static final int CONSUMER_OFFSET_NOT_FOUND = 3021;

    @Test
    void shouldFenceOnlyExplicitPartitionSendsWithTheContextTheTopicDetailsReport() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            send(client, Partitioning.partitionId(1L));
            send(client, Partitioning.balanced());
            send(client, Partitioning.messagesKey("key"));

            assertThat(server.requests)
                    .containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES);
            assertThat(server.sends.get(0).get("context")).isEqualTo(context(103));
            assertThat(server.sends.get(1).get("context")).isEqualTo(context(101));
            assertThat(server.sends.get(2).has("context")).isFalse();
            assertThat(server.sends.get(3).has("context")).isFalse();
        }
    }

    @Test
    void shouldResendOnceUnderTheContextReadAgainWhenThePartitionWasRecreated() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.recreatePartitions();

            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests)
                    .containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, GET_TOPIC, POST_MESSAGES);
            assertThat(server.sends.get(1).get("context")).isEqualTo(context(103));
            assertThat(server.sends.get(2).get("context")).isEqualTo(context(203));
        }
    }

    @Test
    void shouldReportAnUnknownOutcomeWhenTheAutomaticResendOfASendIsRefused() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.interruptNextRequest(HttpStatus.SC_SERVICE_UNAVAILABLE);

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES);
        }
    }

    @Test
    void shouldResendUnderTheContextReadAgainWhenTheResendAfterATooManyRequestsAnswerIsRefused() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            // A 429 proves the server never took the send, so its refused resend was the only attempt.
            server.interruptNextRequest(HttpStatus.SC_TOO_MANY_REQUESTS);

            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests)
                    .containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES, GET_TOPIC, POST_MESSAGES);
        }
    }

    @Test
    void shouldResendASendRefusedBelowTheFreeSpaceReserveUntilSpaceReturns() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.refuseNextRequest(507, FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached");
            server.refuseNextRequest(507, FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached");

            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests)
                    .containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES);
        }
    }

    @Test
    void shouldReturnFreeSpaceReserveReachedWhenTheRefusalsOutlastTheRequestTimeout() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url(), null, null, null, Duration.ofSeconds(1), null)) {
            send(client, Partitioning.partitionId(3L));
            for (int refusal = 0; refusal < 10; refusal++) {
                server.refuseNextRequest(507, FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached");
            }

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(FREE_SPACE_RESERVE_REACHED));
            // The pauses double from 50 ms. After 50 + 100 + 200 + 400 ms, the next pause of 800 ms passes 1 s, so the
            // refused send takes at most five POSTs. A slow machine fits fewer, but more than the two of one resend.
            List<String> refusedSend = server.requests.subList(2, server.requests.size());
            assertThat(refusedSend).hasSizeBetween(3, 5).containsOnly(POST_MESSAGES);
        }
    }

    /**
     * A proxy can answer 507 after the server stored the send, so only the server's refusal with
     * {@code FREE_SPACE_RESERVE_REACHED} allows a resend.
     */
    @ParameterizedTest(name = "a 507 with {0}")
    @EnumSource(NotTheServers507.class)
    void shouldReportAnUnknownOutcomeWhenASendGetsA507ThatIsNotTheServers(NotTheServers507 answer) throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, 507, answer.body));

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES);
        }
    }

    @Test
    void shouldReportAnUnknownOutcomeWhenTheBodyOfA507EndsEarly() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.scriptedAnswers.add(exchange -> {
                byte[] refusal = FakeServer.error(FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(507, refusal.length * 2L);
                exchange.getResponseBody().write(refusal);
                // The connection closes before the body reaches the length that the head announced.
                exchange.close();
            });

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED))
                    .hasCauseInstanceOf(IOException.class);
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES);
        }
    }

    /** The server's refusal is a short object, so a longer body proves nothing, even one that starts as it. */
    @ParameterizedTest(name = "announces its length: {0}")
    @ValueSource(booleans = {true, false})
    void shouldReportAnUnknownOutcomeWhenTheBodyOfA507IsTooLong(boolean announcesLength) throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            byte[] body = (FakeServer.error(FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached")
                            + " ".repeat(4096))
                    .getBytes(StandardCharsets.UTF_8);
            server.scriptedAnswers.add(exchange -> {
                // A length of zero sends the body in chunks.
                exchange.sendResponseHeaders(507, announcesLength ? body.length : 0);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(body);
                }
            });

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES);
        }
    }

    /**
     * Each byte of the body arrives within the request timeout, so only the deadline of the send ends the read. A
     * body that is still arriving at the deadline proves nothing.
     */
    @Test
    void shouldReportAnUnknownOutcomeWhenTheBodyOfA507ArrivesAfterTheDeadline() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url(), null, null, null, Duration.ofSeconds(1), null)) {
            send(client, Partitioning.partitionId(3L));
            byte[] refusal = FakeServer.error(FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached")
                    .getBytes(StandardCharsets.UTF_8);
            server.scriptedAnswers.add(exchange -> {
                exchange.sendResponseHeaders(507, refusal.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    for (byte next : refusal) {
                        output.write(next);
                        output.flush();
                        Thread.sleep(100);
                    }
                } catch (InterruptedException interrupted) {
                    throw new InterruptedIOException();
                }
            });

            long start = System.nanoTime();
            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED))
                    .hasCauseInstanceOf(IOException.class);
            // The whole body takes about 9 s to arrive.
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES);
        }
    }

    /** {@code close()} stops the timer of the client first, so a 507 that arrives then cannot bound its body read. */
    @Test
    void shouldReportAnUnknownOutcomeWhenA507ArrivesAfterTheTimerStopped() throws Exception {
        try (var server = new FakeServer();
                var client =
                        new InternalHttpClient(server.url(), Optional.empty(), Optional.empty(), Optional.empty())) {
            deadlineTimer(client).shutdownNow();
            server.refuseNextRequest(507, FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached");

            assertThatThrownBy(() -> client.executeWithStringResponse(
                            client.preparePostRequest("/streams/1/topics/2/messages", Map.of())))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED))
                    .hasCauseInstanceOf(RejectedExecutionException.class);
            assertThat(server.requests).containsExactly(POST_MESSAGES);
        }
    }

    /** The name of an error proves nothing without the status and the numeric id the server sends it with. */
    @ParameterizedTest
    @CsvSource({
        "504, 57, free_space_reserve_reached",
        "504, 4109, free_space_reserve_reached",
        "507, 57, free_space_reserve_reached",
        "507, \"4109\", free_space_reserve_reached",
        "504, 87, history_unavailable",
        "507, 87, history_unavailable",
        "400, 57, history_unavailable"
    })
    void shouldReportAnUnknownOutcomeWhenTheStatusOrTheIdDoesNotMatchTheRefusal(int status, String id, String code)
            throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            String body = "{\"id\": " + id + ", \"code\": \"" + code + "\"}";
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, status, body));

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED))
                    .hasMessageContaining("HTTP " + status + " with error " + code.toUpperCase(Locale.ROOT))
                    .hasMessageContaining(id.startsWith("\"") ? "no numeric id" : "id " + id);
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES);
        }
    }

    /** A request timeout of zero disables the timeout, so it leaves the default budget for the resend. */
    @Test
    void shouldResendUnderTheContextReadAgainWhenTheRequestTimeoutIsZero() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url(), null, null, null, Duration.ZERO, null)) {
            send(client, Partitioning.partitionId(3L));
            server.recreatePartitions();

            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests)
                    .containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, GET_TOPIC, POST_MESSAGES);
        }
    }

    @Test
    void shouldKeepOneDeadlineWhenAHistoryRefusalIsFollowedByRefusalsBelowTheFreeSpaceReserve() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url(), null, null, null, Duration.ofSeconds(4), null)) {
            send(client, Partitioning.partitionId(3L));
            server.answerNextRequestAfter(3000, 400, FakeServer.error(HISTORY_UNAVAILABLE, "history_unavailable"));
            server.answerNextRequestAfter(0, 200, server.topicDetails());
            for (int refusal = 0; refusal < 10; refusal++) {
                server.refuseNextRequest(507, FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached");
            }

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(FREE_SPACE_RESERVE_REACHED));
            // 1 s of the 4 s remains, which fits the pauses of 50 + 100 + 200 + 400 ms. A fresh budget fits eight
            // POSTs.
            List<String> resends = server.requests.subList(4, server.requests.size());
            assertThat(resends).hasSizeBetween(1, 5).containsOnly(POST_MESSAGES);
        }
    }

    @Test
    void shouldNotResendWhenTheContextReadAgainOutlivesTheDeadline() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url(), null, null, null, Duration.ofSeconds(3), null)) {
            send(client, Partitioning.partitionId(3L));
            server.answerNextRequestAfter(1600, 400, FakeServer.error(HISTORY_UNAVAILABLE, "history_unavailable"));
            server.answerNextRequestAfter(1600, 200, server.topicDetails());

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(HISTORY_UNAVAILABLE));
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, GET_TOPIC);
        }
    }

    /** A 503 does not prove that the first attempt was not stored, so a refusal of the resend cannot settle it. */
    @Test
    void shouldReportAnUnknownOutcomeWhenTheResendAfterA503IsRefusedBelowTheFreeSpaceReserve() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, HttpStatus.SC_SERVICE_UNAVAILABLE, ""));
            server.refuseNextRequest(507, FREE_SPACE_RESERVE_REACHED, "free_space_reserve_reached");

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES, POST_MESSAGES);
        }
    }

    @ParameterizedTest
    @CsvSource({"400, 88, lifecycle_busy", "403, 41, unauthorized", "401, 40, unauthenticated"})
    void shouldReportAnUnknownOutcomeWhenTheResendOfAnUnansweredDeleteIsRefused(int status, int id, String code)
            throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            // Closing an exchange without an answer drops the connection after the server took the delete.
            server.scriptedAnswers.add(HttpExchange::close);
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, status, FakeServer.error(id, code)));

            assertThatThrownBy(() -> client.streams().deleteStream(STREAM))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(DELETE_STREAM, DELETE_STREAM);
        }
    }

    @Test
    void shouldSendWithoutAContextWhenTheAutomaticResendOfTheTopicReadIsRefused() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.topicReadable = false;
            server.interruptNextRequest(HttpStatus.SC_SERVICE_UNAVAILABLE);

            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests).containsExactly(GET_TOPIC, GET_TOPIC, POST_MESSAGES);
            assertThat(server.sends).noneMatch(send -> send.has("context"));
        }
    }

    @Test
    void shouldReturnHistoryUnavailableWhenTheResendIsRefusedToo() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.recreateAfterEachRead = true;

            assertThatThrownBy(() -> send(client, Partitioning.partitionId(3L)))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(HISTORY_UNAVAILABLE));
            server.recreateAfterEachRead = false;
            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests)
                    .containsExactly(GET_TOPIC, POST_MESSAGES, GET_TOPIC, POST_MESSAGES, GET_TOPIC, POST_MESSAGES);
            assertThat(server.sends.get(2).get("context")).isEqualTo(context(303));
        }
    }

    @ParameterizedTest
    @EnumSource(LayoutChange.class)
    void shouldReadTheTopicAgainAfterThisClientChangesALayout(LayoutChange change) throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.recreatePartitions();

            change.apply(client);
            send(client, Partitioning.partitionId(3L));

            assertThat(server.sends.get(1).get("context")).isEqualTo(context(203));
            assertThat(server.requests).filteredOn(GET_TOPIC::equals).hasSize(2);
        }
    }

    @Test
    void shouldKeepTheSendContextsWhenThisClientCreatesAStreamOrATopic() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));

            client.streams().createStream("stream");
            client.topics().createTopic(STREAM, "topic", 1L);
            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests).filteredOn(GET_TOPIC::equals).hasSize(1);
        }
    }

    @Test
    void shouldSendWithoutAContextWhenTheCallerMayNotReadTheTopic() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.topicReadable = false;

            send(client, Partitioning.partitionId(3L));
            send(client, Partitioning.partitionId(3L));

            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, POST_MESSAGES);
            assertThat(server.sends).noneMatch(send -> send.has("context"));
        }
    }

    @Test
    void shouldReadTheTopicAgainForAPartitionCreatedSinceTheLastRead() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            send(client, Partitioning.partitionId(3L));
            server.partitionIds = List.of(1L, 3L, 4L);

            send(client, Partitioning.partitionId(4L));

            assertThat(server.requests).containsExactly(GET_TOPIC, POST_MESSAGES, GET_TOPIC, POST_MESSAGES);
            assertThat(server.sends.get(1).get("context")).isEqualTo(context(104));
        }
    }

    @Test
    void shouldReportAnUnknownOutcomeWithoutResendingACommittingPollThatLostItsAnswer() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            // The server stores the offset when it reads, so a resend from Next would skip the batch.
            server.scriptedAnswers.add(HttpExchange::close);

            assertThatThrownBy(() -> poll(client, PollingStrategy.next(), true))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(FETCH_PROGRESS_UNCERTAIN));
            assertThat(server.requests).containsExactly(POST_DEFERRED_POLL);
        }
    }

    @Test
    void shouldResendAPollThatOnlyReadsAfterItLostItsAnswer() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(HttpExchange::close);

            poll(client, PollingStrategy.offset(BigInteger.valueOf(5)), false);

            assertThat(server.requests).containsExactly(POLL_MESSAGES, POLL_MESSAGES);
        }
    }

    /** A proxy or a client library may resend a GET, so a poll that stores its offset is a POST. */
    @Test
    void shouldPostACommittingPollAndNeverResendIt() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, HttpStatus.SC_SERVICE_UNAVAILABLE, ""));

            assertThatThrownBy(() -> poll(client, PollingStrategy.next(), true));
            assertThat(server.requests).containsExactly(POST_DEFERRED_POLL);
            assertThat(queryParameter(server.polls.get(0), "auto_commit")).contains("true");
            assertThat(queryParameter(server.polls.get(0), "wait_us")).contains("0");
        }
    }

    @Test
    void shouldSendTheCallerPollContextAsAQueryParameter() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            var context = new PartitionContext(BigInteger.valueOf(41), BigInteger.valueOf(42), BigInteger.valueOf(43));

            poll(client, PollingStrategy.offset(BigInteger.valueOf(5)).withContext(context));
            poll(client, PollingStrategy.offset(BigInteger.valueOf(5)));

            assertThat(server.requests).containsExactly(POLL_MESSAGES, POLL_MESSAGES);
            assertThat(queryParameter(server.polls.get(0), "context").map(MAPPER::readTree))
                    .contains(MAPPER.readTree("{\"incarnation\": 41, \"owner_generation\": 42, \"metadata_op\": 43}"));
            assertThat(queryParameter(server.polls.get(1), "context")).isEmpty();
        }
    }

    /** A poll context that is all zero counts as no context. Any other context goes as it is. */
    @Test
    void shouldPollWithAContextThatIsAllZeroAsWithoutAContext() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            poll(client, PollingStrategy.offset(BigInteger.valueOf(5)).withContext(PartitionContext.EMPTY));
            poll(client, PollingStrategy.offset(BigInteger.valueOf(5)).withContext(ZERO_INCARNATION));

            assertThat(server.requests).containsExactly(POLL_MESSAGES, POLL_MESSAGES);
            assertThat(queryParameter(server.polls.get(0), "context")).isEmpty();
            assertThat(queryParameter(server.polls.get(1), "context").map(MAPPER::readTree))
                    .contains(MAPPER.readTree("{\"incarnation\": 0, \"owner_generation\": 9, \"metadata_op\": 100}"));
        }
    }

    /** An offset store context that is all zero counts as no context. Any other context goes as it is. */
    @Test
    void shouldStoreWithAContextThatIsAllZeroAsWithoutAContext() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            var offsets = client.consumerOffsets();
            offsets.storeConsumerOffset(STREAM, TOPIC, Optional.of(3L), CONSUMER, BigInteger.ONE);
            offsets.storeConsumerOffset(STREAM, TOPIC, 3L, CONSUMER, BigInteger.ONE, PartitionContext.EMPTY);
            offsets.storeConsumerOffset(STREAM, TOPIC, 3L, CONSUMER, BigInteger.ONE, ZERO_INCARNATION);

            assertThat(server.requests).containsExactly(STORE_OFFSET, STORE_OFFSET, STORE_OFFSET);
            assertThat(server.stores.get(1)).isEqualTo(server.stores.get(0));
            assertThat(server.stores.get(2).get("context"))
                    .isEqualTo(MAPPER.readTree("{\"incarnation\": 0, \"owner_generation\": 9, \"metadata_op\": 100}"));
        }
    }

    @Test
    void shouldTreatGatewayTimeoutOnOffsetDeleteAsUnknown() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(
                    exchange -> FakeServer.reply(exchange, 504, FakeServer.error(504, "offset_write_timeout")));

            assertThatThrownBy(() -> deleteOffset(client))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(DELETE_OFFSET);
        }
    }

    @Test
    void shouldTreatBadGatewayOnOffsetDeleteAsUnknown() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, 502, "Bad Gateway"));

            assertThatThrownBy(() -> deleteOffset(client))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(DELETE_OFFSET);
        }
    }

    @Test
    void shouldNotResendAnUnansweredOffsetDelete() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(HttpExchange::close);

            assertThatThrownBy(() -> deleteOffset(client))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_COMMITTED));
            assertThat(server.requests).containsExactly(DELETE_OFFSET);
        }
    }

    @Test
    void shouldResendAnOffsetDeleteAfterServiceUnavailable() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(exchange -> FakeServer.reply(exchange, HttpStatus.SC_SERVICE_UNAVAILABLE, ""));
            deleteOffset(client);
            assertThat(server.requests).containsExactly(DELETE_OFFSET, DELETE_OFFSET);
        }
    }

    @Test
    void shouldReportTheDeleteOfAMissingOffsetAsConsumerOffsetNotFound() throws IOException {
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            server.scriptedAnswers.add(exchange -> FakeServer.reply(
                    exchange, 404, FakeServer.error(CONSUMER_OFFSET_NOT_FOUND, "consumer_offset_not_found")));

            assertThatThrownBy(() -> deleteOffset(client)).isInstanceOfSatisfying(IggyServerException.class, error -> {
                assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.CONSUMER_OFFSET_NOT_FOUND);
                assertThat(error.getRawErrorCode()).isEqualTo(CONSUMER_OFFSET_NOT_FOUND);
            });
            assertThat(server.requests).containsExactly(DELETE_OFFSET);
        }
    }

    @Test
    void shouldSendAnExplicitMessageIdAsTopLevelDecimalText() throws IOException {
        var largest = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);
        try (var server = new FakeServer();
                var client = new IggyHttpClient(server.url())) {
            client.messages()
                    .sendMessages(
                            STREAM,
                            TOPIC,
                            Partitioning.balanced(),
                            List.of(
                                    Message.of(MessageId.from(BigInteger.valueOf(7)), new byte[] {1}, Map.of()),
                                    Message.of(MessageId.from(largest), new byte[] {2}, Map.of()),
                                    Message.of("generated")));

            JsonNode messages = server.sends.get(0).get("messages");
            assertThat(messages.get(0))
                    .isEqualTo(MAPPER.readTree("{\"id\": \"7\", \"payload\": \"AQ==\", \"user_headers\": []}"));
            assertThat(messages.get(1).get("id")).isEqualTo(MAPPER.readTree("\"" + largest + "\""));
            assertThat(messages.get(2).has("id")).isFalse();
        }
    }

    private static void deleteOffset(IggyHttpClient client) {
        client.consumerOffsets().deleteConsumerOffset(STREAM, TOPIC, Optional.of(1L), CONSUMER);
    }

    private static void send(IggyHttpClient client, Partitioning partitioning) {
        client.messages().sendMessages(STREAM, TOPIC, partitioning, List.of(Message.of("payload")));
    }

    private static void poll(IggyHttpClient client, PollingStrategy strategy) {
        poll(client, strategy, false);
    }

    private static void poll(IggyHttpClient client, PollingStrategy strategy, boolean autoCommit) {
        client.messages().pollMessages(1L, 2L, Optional.of(3L), 7L, strategy, 10L, autoCommit);
    }

    private static Optional<String> queryParameter(String query, String name) {
        return Arrays.stream(query.split("&"))
                .filter(parameter -> parameter.startsWith(name + "="))
                .map(parameter -> URLDecoder.decode(parameter.substring(name.length() + 1), StandardCharsets.UTF_8))
                .findFirst();
    }

    private static ScheduledThreadPoolExecutor deadlineTimer(InternalHttpClient client)
            throws ReflectiveOperationException {
        Field field = InternalHttpClient.class.getDeclaredField("deadlines");
        field.setAccessible(true);
        return (ScheduledThreadPoolExecutor) field.get(client);
    }

    private static JsonNode context(long incarnation) {
        return MAPPER.readTree("{\"incarnation\": " + incarnation + ", \"owner_generation\": 0, \"metadata_op\": 52}");
    }

    enum NotTheServers507 {
        A_PROXY_HTML_PAGE("<html><body><h1>507 Insufficient Storage</h1></body></html>"),
        NO_BODY(""),
        // The server answers TRANSIENT_NOT_ACCEPTED with a 503, never with a 507.
        A_SERVER_ERROR_OTHER_THAN_4109(FakeServer.error(58, "transient_not_accepted")),
        AN_ID_THAT_APPEARS_TWICE("{\"id\": 57, \"id\": 4109, \"code\": \"free_space_reserve_reached\"}"),
        A_CODE_OF_ANOTHER_ERROR("{\"id\": 4109, \"code\": \"other\"}"),
        // IggyErrorCode.fromString reads both as error 4109, but the server sends only its snake case name.
        THE_ID_AS_THE_CODE("{\"id\": 4109, \"code\": \"4109\"}"),
        THE_ENUM_NAME_AS_THE_CODE("{\"id\": 4109, \"code\": \"FREE_SPACE_RESERVE_REACHED\"}");

        private final String body;

        NotTheServers507(String body) {
            this.body = body;
        }
    }

    enum LayoutChange {
        DELETE_STREAM(client -> client.streams().deleteStream(STREAM)),
        DELETE_TOPIC(client -> client.topics().deleteTopic(STREAM, TOPIC)),
        CREATE_PARTITIONS(client -> client.partitions().createPartitions(STREAM, TOPIC, 1L)),
        DELETE_PARTITIONS(client -> client.partitions().deletePartitions(STREAM, TOPIC, 1L));

        private final Consumer<IggyHttpClient> change;

        LayoutChange(Consumer<IggyHttpClient> change) {
            this.change = change;
        }

        void apply(IggyHttpClient client) {
            change.accept(client);
        }
    }

    /**
     * Answers the REST calls these tests make. A partition's incarnation is the layout epoch times
     * 100 plus its id, and a send whose context names an older epoch is refused as the server
     * refuses a recreated partition.
     */
    private static final class FakeServer implements AutoCloseable {
        private static final long EPOCH_STRIDE = 100;

        private final HttpServer server;
        private final List<String> requests = new CopyOnWriteArrayList<>();
        private final List<JsonNode> sends = new CopyOnWriteArrayList<>();
        private final List<String> polls = new CopyOnWriteArrayList<>();
        private final List<JsonNode> stores = new CopyOnWriteArrayList<>();
        // Answers given in place of the server's, one per request.
        private final Queue<HttpHandler> scriptedAnswers = new ConcurrentLinkedQueue<>();
        private volatile long epoch = 1;
        private volatile List<Long> partitionIds = List.of(1L, 3L);
        private volatile boolean topicReadable = true;
        private volatile boolean recreateAfterEachRead;

        FakeServer() throws IOException {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", this::receive);
            server.start();
        }

        String url() {
            return "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
                    + server.getAddress().getPort();
        }

        void recreatePartitions() {
            epoch++;
        }

        /**
         * Answers the next request with {@code status} in place of the server, and another client
         * recreates the partitions before the request is sent again.
         */
        void interruptNextRequest(int status) {
            scriptedAnswers.add(exchange -> {
                recreatePartitions();
                reply(exchange, status, "");
            });
        }

        /** Answers the next request with {@code status} and the error {@code id} in place of the server. */
        void refuseNextRequest(int status, int id, String code) {
            scriptedAnswers.add(exchange -> reply(exchange, status, error(id, code)));
        }

        /** Answers the next request in place of the server, after {@code delayMillis}. */
        void answerNextRequestAfter(long delayMillis, int status, String body) {
            scriptedAnswers.add(exchange -> {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException interrupted) {
                    throw new InterruptedIOException();
                }
                reply(exchange, status, body);
            });
        }

        private void receive(HttpExchange exchange) throws IOException {
            String request =
                    exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath();
            byte[] body = exchange.getRequestBody().readAllBytes();
            requests.add(request);
            if (request.equals(POLL_MESSAGES) || request.equals(POST_DEFERRED_POLL)) {
                polls.add(exchange.getRequestURI().getRawQuery());
            }
            if (request.equals(STORE_OFFSET)) {
                stores.add(MAPPER.readTree(body));
            }
            HttpHandler scripted = scriptedAnswers.poll();
            if (scripted != null) {
                scripted.handle(exchange);
            } else {
                handle(exchange, request, body);
            }
        }

        private void handle(HttpExchange exchange, String request, byte[] body) throws IOException {
            switch (request) {
                case GET_TOPIC -> {
                    if (topicReadable) {
                        String details = topicDetails();
                        // Another client recreates the partitions right after this read, so every
                        // context it reports is stale by the time a send carries it.
                        if (recreateAfterEachRead) {
                            recreatePartitions();
                        }
                        reply(exchange, 200, details);
                    } else {
                        reply(exchange, 403, error(UNAUTHORIZED, "unauthorized"));
                    }
                }
                case POST_MESSAGES -> {
                    JsonNode send = MAPPER.readTree(body);
                    sends.add(send);
                    JsonNode context = send.get("context");
                    if (context != null && context.get("incarnation").asLong() / EPOCH_STRIDE != epoch) {
                        reply(exchange, 400, error(HISTORY_UNAVAILABLE, "history_unavailable"));
                    } else {
                        reply(exchange, 201, "{\"confirmations\": []}");
                    }
                }
                case POLL_MESSAGES, POST_DEFERRED_POLL -> {
                    reply(exchange, 200, """
                            {"partition_id": 3, "current_offset": 0, "count": 0, "messages": [],
                             "context": {"incarnation": 103, "owner_generation": 0, "metadata_op": 52}}
                            """);
                }
                case "POST /streams" -> reply(exchange, 201, """
                        {"id": 1, "created_at": 0, "name": "stream", "size": "0 B", "messages_count": 0,
                         "topics_count": 0, "topics": []}
                        """);
                case "POST /streams/1/topics" -> reply(exchange, 201, topicDetails());
                default -> reply(exchange, 204, "");
            }
        }

        private String topicDetails() {
            List<Long> ids = partitionIds;
            return """
                    {"id": 2, "created_at": 0, "name": "topic", "size": "0 B", "message_expiry": 0,
                     "compression_algorithm": "none", "max_topic_size": 0, "messages_count": 0,
                     "partitions_count": %d, "partitions": [%s], "options": {}}
                    """.formatted(ids.size(), ids.stream().map(this::partition).collect(Collectors.joining(", ")));
        }

        private String partition(long id) {
            return """
                    {"id": %d, "created_at": 0, "segments_count": 1, "current_offset": 0, "size": "0 B",
                     "messages_count": 0,
                     "context": {"incarnation": %d, "owner_generation": 0, "metadata_op": 52}}
                    """.formatted(id, epoch * EPOCH_STRIDE + id);
        }

        private static String error(int id, String code) {
            return "{\"id\": " + id + ", \"code\": \"" + code + "\", \"reason\": \"" + code + "\"}";
        }

        private static void reply(HttpExchange exchange, int status, String body) throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(bytes);
            }
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
