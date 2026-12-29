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
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyException;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The HTTP deferred poll against a peer that can misbehave: the route and its
 * query, the local refusal a stateless transport forces, the retry rule, and
 * the body bound a well-behaved server never exercises.
 */
class MessagesHttpDeferredTest {

    private static final String EMPTY_POLL = "{\"partition_id\":0,\"current_offset\":0,\"count\":0,"
            + "\"context\":{\"incarnation\":1,\"owner_generation\":1,\"metadata_op\":1},\"messages\":[]}";
    private static final String NOT_ACCEPTED =
            "{\"id\":58,\"code\":\"transient_not_accepted\",\"reason\":\"no admission\"}";
    private static final String CAPACITY_EXCEEDED =
            "{\"id\":90,\"code\":\"deferred_poll_capacity_exceeded\",\"reason\":\"at capacity\"}";
    private static final String NOT_COMMITTED =
            "{\"id\":57,\"code\":\"transient_not_committed\",\"reason\":\"unknown outcome\"}";
    private static final String TIERED_READ_FAILED =
            "{\"id\":96,\"code\":\"tiered_read_failed\",\"reason\":\"object store refused\",\"field\":null}";
    private static final int SERVICE_UNAVAILABLE = 503;
    private static final int FAILED_DEPENDENCY = 424;
    private static final int TRANSIENT_NOT_COMMITTED = 57;
    private static final int DEFERRED_CONNECTION_LIMIT = 64;
    private static final Duration STALL = Duration.ofMinutes(1);
    private static final Duration DEADLINE_SLACK = Duration.ofMillis(500);

    @Test
    void shouldSendTheDeclaredLimitsToTheDeferredRoute() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, 200, EMPTY_POLL));
        try (var server = peer.start();
                var client = client(peer)) {
            var options = DeferredPollOptions.defaults()
                    .withMaxWait(Duration.ofSeconds(2))
                    .withMinCount(4)
                    .withMaxBytes(2048)
                    .withRequestTimeout(Duration.ofSeconds(9));

            PolledMessages polled = poll(client, Consumer.of(3L), options);

            assertThat(polled.messages()).isEmpty();
            assertThat(peer.paths).containsExactly("/streams/1/topics/1/messages/deferred");
            Map<String, String> query = peer.queries.get(0);
            assertThat(Long.parseLong(query.get("wait_us")))
                    .as("both budgets are reduced by the time already spent")
                    .isPositive()
                    .isLessThanOrEqualTo(options.maxWaitMicros());
            assertThat(query.get("min_count")).isEqualTo("4");
            assertThat(query.get("max_bytes")).isEqualTo("2048");
            assertThat(Long.parseLong(query.get("request_timeout_us")))
                    .isPositive()
                    .isLessThanOrEqualTo(options.requestTimeoutMicros());
            assertThat(query.get("consumer_id")).isEqualTo("3");
            assertThat(query.get("partition_id")).isEqualTo("0");
            assertThat(query.get("count")).isEqualTo("10");
            assertThat(query.get("auto_commit")).isEqualTo("false");
        }
    }

    @Test
    void shouldRefuseAGroupConsumerWithoutReachingTheServer() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, 200, EMPTY_POLL));
        try (var server = peer.start();
                var client = client(peer)) {

            assertThatThrownBy(() -> poll(client, Consumer.group(3L), DeferredPollOptions.defaults()))
                    .isInstanceOf(IggyOperationNotSupportedException.class);

            assertThat(peer.paths)
                    .as("the server refuses a group consumer over HTTP, so the client refuses it first")
                    .isEmpty();
        }
    }

    @Test
    void shouldSendThePollContextSoTheServerCanRefuseARecreatedPartition() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, 200, EMPTY_POLL));
        try (var server = peer.start();
                var client = client(peer)) {
            var context = new PartitionContext(BigInteger.valueOf(7), BigInteger.valueOf(3), BigInteger.valueOf(11));

            client.messages()
                    .pollMessagesDeferred(
                            StreamId.of(1L),
                            TopicId.of(1L),
                            Optional.of(0L),
                            Consumer.of(3L),
                            PollingStrategy.offset(BigInteger.TEN).withContext(context),
                            10L,
                            false,
                            DeferredPollOptions.defaults());

            Map<String, String> query = peer.queries.get(0);
            assertThat(query).containsKey("context");
            String sent = URLDecoder.decode(query.get("context"), StandardCharsets.UTF_8);
            assertThat(ObjectMapperFactory.getInstance().readValue(sent, PartitionContext.class))
                    .isEqualTo(context);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"<html>Service Unavailable</html>", ""})
    void shouldReportAnErrorBodyThatIsNoIggyError(String body) throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, SERVICE_UNAVAILABLE, body));
        try (var server = peer.start();
                var client = client(peer)) {

            assertThatThrownBy(() -> poll(client, Consumer.of(3L), DeferredPollOptions.defaults()))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining(String.valueOf(SERVICE_UNAVAILABLE));
        }
    }

    @Test
    void shouldDiscardARefusedBodyInsteadOfWaitingForTheRest() throws Exception {
        var release = new CountDownLatch(1);
        var peer = new FakePeer(exchange -> {
            exchange.sendResponseHeaders(
                    200, Math.multiplyExact(DeferredPollOptions.MAX_RECORD_POLL_REPLY_SIZE, 16L) + 1);
            OutputStream body = exchange.getResponseBody();
            body.write(new byte[8 * 1024]);
            body.flush();
            hold(release, STALL);
        });
        try (var server = peer.start();
                var client = client(peer)) {
            try {
                var options = DeferredPollOptions.defaults().withMaxBytes(1024);
                long startNanos = System.nanoTime();

                assertThatThrownBy(() -> poll(client, Consumer.of(3L), options))
                        .isInstanceOf(IggyException.class)
                        .hasMessageContaining("bytes");

                assertThat(Duration.ofNanos(System.nanoTime() - startNanos))
                        .as("reading the rest would wait for a peer that never sends it")
                        .isLessThan(options.requestTimeout().dividedBy(2));
            } finally {
                release.countDown();
            }
        }
    }

    // Headers at once, near the deadline, and after it: each wait restarts the library's own timeout.
    @ParameterizedTest
    @ValueSource(longs = {0, 700, 1500})
    void shouldAbortTheExchangeAtTheDeadline(long headerDelayMillis) throws Exception {
        var release = new CountDownLatch(1);
        var peer = new FakePeer(exchange -> {
            hold(release, Duration.ofMillis(headerDelayMillis));
            exchange.sendResponseHeaders(200, 1024);
            OutputStream body = exchange.getResponseBody();
            body.write(new byte[16]);
            body.flush();
            hold(release, STALL);
        });
        try (var server = peer.start();
                var client = client(peer)) {
            try {
                var options = DeferredPollOptions.defaults()
                        .withMaxWait(Duration.ZERO)
                        .withRequestTimeout(Duration.ofSeconds(1));
                long startNanos = System.nanoTime();

                assertThatThrownBy(() -> poll(client, Consumer.of(3L), options))
                        .isInstanceOf(IggyServerException.class)
                        .extracting(error -> ((IggyServerException) error).getErrorCode())
                        .isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED);

                assertThat(Duration.ofNanos(System.nanoTime() - startNanos))
                        .as("a wait that starts near the deadline must not outlive it")
                        .isLessThan(options.requestTimeout().plus(DEADLINE_SLACK));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void shouldEndAPollWaitingForItsHeadersWhenTheCallerIsInterrupted() throws Exception {
        var arrived = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var peer = new FakePeer(exchange -> {
            arrived.countDown();
            hold(release, STALL);
        });
        Thread caller = Thread.currentThread();
        var interrupter = Executors.newSingleThreadExecutor();
        try (var server = peer.start();
                var client = client(peer)) {
            try {
                interrupter.execute(() -> {
                    hold(arrived, STALL);
                    caller.interrupt();
                });
                var options = DeferredPollOptions.defaults()
                        .withMaxWait(Duration.ofSeconds(10))
                        .withRequestTimeout(Duration.ofSeconds(11));
                long startNanos = System.nanoTime();

                assertThatThrownBy(() -> poll(client, Consumer.of(3L), options))
                        .isInstanceOf(IggyServerException.class)
                        .extracting(error -> ((IggyServerException) error).getErrorCode())
                        .isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED);

                assertThat(Duration.ofNanos(System.nanoTime() - startNanos))
                        .as("an interrupt ends the wait long before the request timeout")
                        .isLessThan(Duration.ofSeconds(2));
                assertThat(caller.isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
                release.countDown();
                interrupter.shutdownNow();
            }
        }
    }

    @Test
    void shouldAbortADeferredPollWaitingForAConnectionLease() throws Exception {
        var parked = new CountDownLatch(DEFERRED_CONNECTION_LIMIT);
        var release = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(DEFERRED_CONNECTION_LIMIT * 2);
        var peer = new FakePeer(exchange -> {
            parked.countDown();
            hold(release, STALL);
            respond(exchange, 200, EMPTY_POLL);
        });
        try (var server = peer.start(executor);
                var client = client(peer)) {
            try {
                var longPoll = DeferredPollOptions.defaults().withRequestTimeout(STALL);
                List<Future<PolledMessages>> holders = new ArrayList<>();
                for (int connection = 0; connection < DEFERRED_CONNECTION_LIMIT; connection++) {
                    holders.add(executor.submit(() -> poll(client, Consumer.of(1L), longPoll)));
                }
                assertThat(parked.await(5, TimeUnit.SECONDS))
                        .as("every deferred connection must be leased before the next poll starts")
                        .isTrue();
                var shortPoll = DeferredPollOptions.defaults()
                        .withMaxWait(Duration.ZERO)
                        .withRequestTimeout(Duration.ofSeconds(1));

                long startNanos = System.nanoTime();
                assertThatThrownBy(() -> poll(client, Consumer.of(2L), shortPoll))
                        .isInstanceOfSatisfying(IggyServerException.class, error -> {
                            assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.TRANSIENT_NOT_ACCEPTED);
                            // The SDK cancellation and the HTTP pool's lease timeout share the same deadline.
                            assertThat(error.getCause())
                                    .isInstanceOfAny(
                                            CancellationException.class, ConnectionRequestTimeoutException.class);
                        });
                assertThat(Duration.ofNanos(System.nanoTime() - startNanos))
                        .isBetween(
                                shortPoll.requestTimeout().minus(DEADLINE_SLACK),
                                shortPoll.requestTimeout().plus(Duration.ofSeconds(10)));

                assertThat(peer.queries).hasSize(DEFERRED_CONNECTION_LIMIT);
                release.countDown();
                for (Future<PolledMessages> holder : holders) {
                    assertThat(holder.get(5, TimeUnit.SECONDS).messages()).isEmpty();
                }
                assertThat(poll(client, Consumer.of(3L), shortPoll).messages()).isEmpty();
                assertThat(peer.queries)
                        .extracting(query -> query.get("consumer_id"))
                        .containsOnly("1", "3")
                        .hasSize(DEFERRED_CONNECTION_LIMIT + 1);
            } finally {
                release.countDown();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRefuseAnExpiredBudgetWithoutReachingTheServer() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, 200, EMPTY_POLL));
        try (var server = peer.start();
                var client = new InternalHttpClient(
                        "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + peer.port,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty())) {
            var request = client.prepareGetRequest("/streams/1/topics/1/messages/deferred");

            assertThatThrownBy(() -> client.executeDeferred(
                            request,
                            PolledMessages.class,
                            System.nanoTime(),
                            DeferredPollOptions.defaults().maxBytes()))
                    .isInstanceOf(IggyServerException.class)
                    .hasCauseInstanceOf(IggyTimeoutException.class)
                    .extracting(error -> ((IggyServerException) error).getErrorCode())
                    .isEqualTo(IggyErrorCode.TRANSIENT_NOT_ACCEPTED);
            assertThat(peer.queries).isEmpty();
        }
    }

    @Test
    void shouldReportAConnectionRefusalAsNotAccepted() throws Exception {
        int port;
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = socket.getLocalPort();
        }
        try (var client = new InternalHttpClient(
                "http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + port,
                Optional.empty(),
                Optional.empty(),
                Optional.empty())) {
            var options = DeferredPollOptions.defaults();
            var request = client.prepareGetRequest("/streams/1/topics/1/messages/deferred");

            assertThatThrownBy(() -> client.executeDeferred(
                            request,
                            PolledMessages.class,
                            System.nanoTime() + options.requestTimeout().toNanos(),
                            options.maxBytes()))
                    .isInstanceOf(IggyServerException.class)
                    .hasCauseInstanceOf(IOException.class)
                    .extracting(error -> ((IggyServerException) error).getErrorCode())
                    .isEqualTo(IggyErrorCode.TRANSIENT_NOT_ACCEPTED);
        }
    }

    @Test
    void shouldReportALostCommittingReplyAsUncertainProgressWithoutRetrying() throws Exception {
        var peer = new FakePeer(HttpExchange::close);
        try (var server = peer.start();
                var client = client(peer)) {
            assertThatThrownBy(() -> client.messages()
                            .pollMessagesDeferred(
                                    StreamId.of(1L),
                                    TopicId.of(1L),
                                    Optional.of(0L),
                                    Consumer.of(3L),
                                    PollingStrategy.first(),
                                    10L,
                                    true,
                                    DeferredPollOptions.defaults()))
                    .isInstanceOf(IggyServerException.class)
                    .hasCauseInstanceOf(IOException.class)
                    .extracting(error -> ((IggyServerException) error).getErrorCode())
                    .isEqualTo(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN);
            assertThat(peer.methods).containsExactly("POST");
            assertThat(peer.queries.get(0).get("auto_commit")).isEqualTo("true");
        }
    }

    /**
     * The server can have stored the offset of a committing poll whose answer is lost, so its partition takes no
     * committing poll and no offset store on this client until the caller abandons that poll.
     */
    @Test
    void shouldBlockThePartitionOfALostCommittingPollUntilItIsAbandoned() throws Exception {
        var answers = new AtomicInteger();
        var peer = new FakePeer(exchange -> {
            if (answers.getAndIncrement() > 0) {
                respond(exchange, 200, EMPTY_POLL);
            }
        });
        try (var server = peer.start();
                var client = client(peer)) {
            var lost = (IggyOperationException) catchThrowable(() -> committingPoll(client));
            assertThat(lost.getErrorCode()).isEqualTo(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN);

            assertBlockedBy(catchThrowable(() -> committingPoll(client)), lost.getOperationId());
            assertBlockedBy(
                    catchThrowable(() -> client.consumerOffsets()
                            .storeConsumerOffset(
                                    StreamId.of(1L), TopicId.of(1L), Optional.of(0L), Consumer.of(3L), BigInteger.ONE)),
                    lost.getOperationId());
            assertThat(peer.methods).containsExactly("POST");
            client.abandonOperation(lost.getOperationId());

            assertThat(committingPoll(client).messages()).isEmpty();
            assertThat(peer.methods).containsExactly("POST", "POST");
        }
    }

    /**
     * Progress polls of one partition take turns, so a committing poll that starts while another one of its partition
     * waits for its answer goes out only after it, and then meets the block that the lost answer left.
     */
    @Test
    void shouldLetASecondCommittingPollWaitForTheFirstAndMeetItsBlock() throws Exception {
        var firstArrived = new CountDownLatch(1);
        var secondArrived = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var requests = new AtomicInteger();
        var peer = new FakePeer(exchange -> {
            if (requests.getAndIncrement() == 0) {
                firstArrived.countDown();
                hold(release, STALL);
                return;
            }
            secondArrived.countDown();
            respond(exchange, 200, EMPTY_POLL);
        });
        var callers = Executors.newFixedThreadPool(2);
        try (var server = peer.start(Executors.newCachedThreadPool());
                var client = client(peer)) {
            Future<Throwable> first = callers.submit(() -> catchThrowable(() -> committingPoll(client)));
            assertThat(firstArrived.await(STALL.toMillis(), TimeUnit.MILLISECONDS))
                    .isTrue();
            Future<Throwable> second = callers.submit(() -> catchThrowable(() -> committingPoll(client)));
            // The second poll gets the time to go out, which only a missing lane lets it do.
            assertThat(secondArrived.await(DEADLINE_SLACK.toMillis(), TimeUnit.MILLISECONDS))
                    .isFalse();
            release.countDown();

            var lost = (IggyOperationException) first.get(STALL.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(lost.getErrorCode()).isEqualTo(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN);
            assertBlockedBy(second.get(STALL.toMillis(), TimeUnit.MILLISECONDS), lost.getOperationId());
            assertThat(requests).hasValue(1);
        } finally {
            release.countDown();
            callers.shutdownNow();
        }
    }

    /**
     * A block covers its partition for every consumer of the client, and in any spelling of the stream and topic for
     * a call that carries the context of the same incarnation.
     */
    @Test
    void shouldBlockAnotherConsumerAndAnotherSpellingOfTheSameIncarnation() throws Exception {
        var peer = new FakePeer(exchange -> {});
        var context = new PartitionContext(BigInteger.valueOf(7), BigInteger.ONE, BigInteger.ONE);
        try (var server = peer.start();
                var client = client(peer)) {
            var lost = (IggyOperationException) catchThrowable(() -> client.messages()
                    .pollMessagesDeferred(
                            StreamId.of(1L),
                            TopicId.of(1L),
                            Optional.of(0L),
                            Consumer.of(3L),
                            PollingStrategy.next().withContext(context),
                            10L,
                            true,
                            DeferredPollOptions.defaults()));
            assertThat(lost.getErrorCode()).isEqualTo(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN);

            assertBlockedBy(
                    catchThrowable(() -> client.consumerOffsets()
                            .storeConsumerOffset(
                                    StreamId.of(1L), TopicId.of(1L), Optional.of(0L), Consumer.of(4L), BigInteger.ONE)),
                    lost.getOperationId());
            assertBlockedBy(
                    catchThrowable(() -> client.consumerOffsets()
                            .storeConsumerOffset(
                                    StreamId.of("orders"),
                                    TopicId.of("events"),
                                    0L,
                                    Consumer.of(4L),
                                    BigInteger.ONE,
                                    context)),
                    lost.getOperationId());
            assertThat(peer.methods).containsExactly("POST");
        }
    }

    @ParameterizedTest(name = "on read={0}")
    @ValueSource(booleans = {false, true})
    void shouldSendAPollOfOnePartitionWithItsOptionsAndPostItWhenItStores(boolean onRead) throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, 200, EMPTY_POLL));
        try (var server = peer.start();
                var client = client(peer)) {
            var options = PollOptions.waitFor(Duration.ofSeconds(2))
                    .withCount(7)
                    .withMinCount(2)
                    .withMaxBytes(4096)
                    .withCommit(onRead ? CommitPolicy.onRead() : CommitPolicy.manual());

            client.messages()
                    .pollMessages(
                            StreamId.of(1L), TopicId.of(1L), 0L, Consumer.of(3L), PollingStrategy.next(), options);

            assertThat(peer.methods).containsExactly(onRead ? "POST" : "GET");
            assertThat(peer.paths).containsExactly("/streams/1/topics/1/messages/deferred");
            Map<String, String> query = peer.queries.get(0);
            assertThat(query.get("auto_commit")).isEqualTo(Boolean.toString(onRead));
            assertThat(query.get("count")).isEqualTo("7");
            assertThat(query.get("min_count")).isEqualTo("2");
            assertThat(query.get("max_bytes")).isEqualTo("4096");
            assertThat(Long.parseLong(query.get("request_timeout_us")))
                    .isGreaterThan(Long.parseLong(query.get("wait_us")) + 9_000_000L);
        }
    }

    @Test
    void shouldRefuseAnAutomaticCommitOfOnePollWithoutReachingTheServer() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, 200, EMPTY_POLL));
        try (var server = peer.start();
                var client = client(peer)) {
            var options = PollOptions.defaults().withCommit(CommitPolicy.auto());

            assertThatThrownBy(() -> client.messages()
                            .pollMessages(
                                    StreamId.of(1L),
                                    TopicId.of(1L),
                                    0L,
                                    Consumer.of(3L),
                                    PollingStrategy.next(),
                                    options))
                    .isInstanceOf(IggyServerException.class)
                    .extracting(error -> ((IggyServerException) error).getErrorCode())
                    .isEqualTo(IggyErrorCode.INVALID_CONFIGURATION);
            assertThat(peer.paths).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {NOT_ACCEPTED, CAPACITY_EXCEEDED})
    void shouldPreserveNonAdmissionWhenRetryBackoffIsInterrupted(String refusal) throws Exception {
        Thread caller = Thread.currentThread();
        var peer = new FakePeer(exchange -> {
            respond(exchange, SERVICE_UNAVAILABLE, refusal);
            long deadline = System.nanoTime() + DEADLINE_SLACK.toNanos();
            // Interrupting the socket read before the refusal is decoded would leave an unknown outcome.
            while (System.nanoTime() < deadline) {
                for (StackTraceElement frame : caller.getStackTrace()) {
                    if (frame.getClassName().equals(MessagesHttpClient.class.getName())
                            && frame.getMethodName().equals("sleepBeforeRetry")) {
                        caller.interrupt();
                        return;
                    }
                }
                Thread.yield();
            }
        });
        try (var server = peer.start();
                var client = client(peer)) {
            try {
                var options = DeferredPollOptions.defaults()
                        .withMaxWait(Duration.ZERO)
                        .withRequestTimeout(Duration.ofSeconds(1));

                assertThatThrownBy(() -> poll(client, Consumer.of(3L), options))
                        .isInstanceOf(IggyServerException.class)
                        .hasCauseInstanceOf(InterruptedException.class)
                        .extracting(error -> ((IggyServerException) error).getErrorCode())
                        .isEqualTo(IggyErrorCode.TRANSIENT_NOT_ACCEPTED);
                assertThat(caller.isInterrupted()).isTrue();
                assertThat(peer.queries).hasSize(1);
            } finally {
                Thread.interrupted();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {NOT_ACCEPTED, CAPACITY_EXCEEDED})
    void shouldRetryAnExplicitRefusalWithWhatIsLeftOfTheBudget(String refusal) throws Exception {
        var refusals = new AtomicInteger(2);
        var peer = new FakePeer(exchange -> {
            if (refusals.getAndDecrement() > 0) {
                respond(exchange, SERVICE_UNAVAILABLE, refusal);
            } else {
                respond(exchange, 200, EMPTY_POLL);
            }
        });
        try (var server = peer.start();
                var client = client(peer)) {

            poll(client, Consumer.of(3L), DeferredPollOptions.defaults());

            assertThat(peer.queries).hasSize(3);
            long firstWait = Long.parseLong(peer.queries.get(0).get("wait_us"));
            long lastWait = Long.parseLong(peer.queries.get(2).get("wait_us"));
            assertThat(lastWait).isLessThan(firstWait);
        }
    }

    /** The object store failed for good, so the poll is not sent again. */
    @Test
    void shouldReportATieredReadFailureWithoutSendingThePollAgain() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, FAILED_DEPENDENCY, TIERED_READ_FAILED));
        try (var server = peer.start();
                var client = client(peer)) {

            assertThatThrownBy(() -> poll(client, Consumer.of(3L), DeferredPollOptions.defaults()))
                    .isInstanceOf(IggyServerException.class)
                    .extracting(error -> ((IggyServerException) error).getErrorCode())
                    .isEqualTo(IggyErrorCode.TIERED_READ_FAILED);
            assertThat(peer.queries).hasSize(1);
        }
    }

    /** A refused read returns no messages, so a committing poll stored nothing and leaves its partition open. */
    @Test
    void shouldReportATieredReadFailureOfACommittingPollWithoutABlock() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, FAILED_DEPENDENCY, TIERED_READ_FAILED));
        try (var server = peer.start();
                var client = client(peer)) {

            for (int poll = 0; poll < 2; poll++) {
                assertThatThrownBy(() -> committingPoll(client))
                        .isInstanceOf(IggyServerException.class)
                        .extracting(error -> ((IggyServerException) error).getErrorCode())
                        .isEqualTo(IggyErrorCode.TIERED_READ_FAILED);
            }
            assertThat(peer.queries).hasSize(2);
        }
    }

    @Test
    void shouldNotReplayAnAmbiguousRefusal() throws Exception {
        var peer = new FakePeer(exchange -> respond(exchange, SERVICE_UNAVAILABLE, NOT_COMMITTED));
        try (var server = peer.start();
                var client = client(peer)) {

            assertThatThrownBy(() -> poll(client, Consumer.of(3L), DeferredPollOptions.defaults()))
                    .isInstanceOf(IggyServerException.class)
                    .extracting(error -> ((IggyServerException) error).getRawErrorCode())
                    .isEqualTo(TRANSIENT_NOT_COMMITTED);
            assertThat(peer.queries)
                    .as("an auto-commit poll that may have been served is never replayed")
                    .hasSize(1);
        }
    }

    /** A first message larger than the byte limit comes alone, so the bound holds one of the largest size. */
    @Test
    void shouldRefuseABodyLargerThanTheDeclaredBound() throws Exception {
        long beyondBound = Math.multiplyExact(DeferredPollOptions.MAX_RECORD_POLL_REPLY_SIZE, 16L) + 1;
        var peer = new FakePeer(exchange -> exchange.sendResponseHeaders(200, beyondBound));
        try (var server = peer.start();
                var client = client(peer)) {
            var options = DeferredPollOptions.defaults().withMaxBytes(1024);

            assertThatThrownBy(() -> poll(client, Consumer.of(3L), options))
                    .isInstanceOf(IggyException.class)
                    .hasMessageContaining("bytes");
        }
    }

    private static PolledMessages committingPoll(IggyHttpClient client) {
        return client.messages()
                .pollMessagesDeferred(
                        StreamId.of(1L),
                        TopicId.of(1L),
                        Optional.of(0L),
                        Consumer.of(3L),
                        PollingStrategy.next(),
                        10L,
                        true,
                        DeferredPollOptions.defaults());
    }

    private static void assertBlockedBy(Throwable failure, long operation) {
        assertThat(failure).isInstanceOf(IggyOperationException.class);
        var blocked = (IggyOperationException) failure;
        assertThat(blocked.getErrorCode()).isEqualTo(IggyErrorCode.PARTITION_LANE_BLOCKED);
        assertThat(blocked.getOperationId()).isEqualTo(operation);
        assertThat(blocked.getPartitionId()).hasValue(0);
    }

    private static IggyHttpClient client(FakePeer peer) {
        return new IggyHttpClient("http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + peer.port);
    }

    private static PolledMessages poll(IggyHttpClient client, Consumer consumer, DeferredPollOptions options) {
        return client.messages()
                .pollMessagesDeferred(
                        StreamId.of(1L),
                        TopicId.of(1L),
                        Optional.of(0L),
                        consumer,
                        PollingStrategy.first(),
                        10L,
                        false,
                        options);
    }

    /** Holds the server's only exchange thread, which stopping the server joins, so a test releases it first. */
    private static void hold(CountDownLatch release, Duration limit) {
        try {
            release.await(limit.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static final class FakePeer implements HttpHandler {
        private final List<String> paths = new CopyOnWriteArrayList<>();
        private final List<String> methods = new CopyOnWriteArrayList<>();
        private final List<Map<String, String>> queries = new CopyOnWriteArrayList<>();
        private final HttpHandler handler;
        private int port;

        private FakePeer(HttpHandler handler) {
            this.handler = handler;
        }

        private ServerHandle start() throws IOException {
            return start(null);
        }

        private ServerHandle start(Executor executor) throws IOException {
            HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", this);
            server.setExecutor(executor);
            server.start();
            port = server.getAddress().getPort();
            return new ServerHandle(server);
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            paths.add(exchange.getRequestURI().getPath());
            methods.add(exchange.getRequestMethod());
            queries.add(parseQuery(exchange.getRequestURI().getRawQuery()));
            try {
                handler.handle(exchange);
            } finally {
                exchange.close();
            }
        }

        private static Map<String, String> parseQuery(String rawQuery) {
            Map<String, String> parsed = new HashMap<>();
            if (rawQuery == null) {
                return parsed;
            }
            for (String pair : rawQuery.split("&")) {
                int separator = pair.indexOf('=');
                if (separator > 0) {
                    parsed.put(pair.substring(0, separator), pair.substring(separator + 1));
                }
            }
            return parsed;
        }
    }

    private record ServerHandle(HttpServer server) implements AutoCloseable {
        @Override
        public void close() {
            server.stop(0);
        }
    }
}
