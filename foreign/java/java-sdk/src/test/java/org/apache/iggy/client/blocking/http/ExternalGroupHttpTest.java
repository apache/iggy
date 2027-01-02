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
import com.sun.net.httpserver.HttpServer;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The offset requests over HTTP, which name the kind of each consumer, and the polls of an external group. */
class ExternalGroupHttpTest {

    private static final StreamId STREAM = StreamId.of("orders");
    private static final TopicId TOPIC = TopicId.of("payments");
    private static final Consumer EXTERNAL = Consumer.externalGroup(ConsumerId.of("flink-job"));

    private final List<String> queries = new CopyOnWriteArrayList<>();
    private final List<String> bodies = new CopyOnWriteArrayList<>();
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private IggyHttpClient client;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.start();
        client = new IggyHttpClient("http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
                + server.getAddress().getPort());
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        server.stop(0);
    }

    @Test
    void shouldNameTheExternalGroupKindWhenStoringAnOffset() {
        client.consumerOffsets().storeConsumerOffset(STREAM, TOPIC, Optional.of(2L), EXTERNAL, BigInteger.TEN);

        JsonNode body = new ObjectMapper().readTree(bodies.get(0));
        assertThat(body.get("consumer_kind").asString()).isEqualTo("external_group");
        assertThat(body.get("consumer_id").asString()).isEqualTo("flink-job");
        assertThat(body.get("partition_id").asLong()).isEqualTo(2L);
    }

    @Test
    void shouldNameTheConsumerKindWhenAPlainConsumerStoresAnOffset() {
        client.consumerOffsets().storeConsumerOffset(STREAM, TOPIC, Optional.of(2L), Consumer.of(7L), BigInteger.TEN);

        assertThat(new ObjectMapper()
                        .readTree(bodies.get(0))
                        .get("consumer_kind")
                        .asString())
                .isEqualTo("consumer");
    }

    @Test
    void shouldNameTheGroupKindWhenReadingTheOffsetOfAGroup() {
        client.consumerOffsets()
                .getConsumerOffset(STREAM, TOPIC, Optional.of(2L), Consumer.group(ConsumerId.of("flink-job")));

        assertThat(queries.get(0)).contains("consumer_kind=consumer_group").contains("consumer_id=flink-job");
    }

    @Test
    void shouldNameTheConsumerKindWhenAPlainConsumerReadsAnOffset() {
        client.consumerOffsets().getConsumerOffset(STREAM, TOPIC, Optional.of(2L), Consumer.of(7L));

        assertThat(queries.get(0))
                .contains("consumer_kind=consumer")
                .contains("consumer_id=7")
                .contains("partition_id=2");
    }

    @Test
    void shouldLeaveThePartitionOutOfAnOffsetQueryThatNamesNone() {
        client.consumerOffsets().getConsumerOffset(STREAM, TOPIC, Optional.empty(), Consumer.of(7L));

        assertThat(queries.get(0)).contains("consumer_kind=consumer").doesNotContain("partition_id");
    }

    @Test
    void shouldNameTheExternalGroupKindWhenReadingAnOffset() {
        Optional<ConsumerOffsetInfo> offset =
                client.consumerOffsets().getConsumerOffset(STREAM, TOPIC, Optional.of(2L), EXTERNAL);

        assertThat(offset).map(ConsumerOffsetInfo::storedOffset).contains(BigInteger.valueOf(4));
        assertThat(queries.get(0)).contains("consumer_kind=external_group").contains("consumer_id=flink-job");
    }

    @Test
    void shouldRefuseToPollAsAnExternalGroupWithoutReachingTheServer() {
        assertThatThrownBy(() -> client.messages()
                        .pollMessages(STREAM, TOPIC, Optional.of(0L), EXTERNAL, PollingStrategy.first(), 10L, false))
                .isInstanceOf(IggyOperationNotSupportedException.class);
        assertThatThrownBy(() -> client.messages()
                        .pollMessagesDeferred(
                                STREAM,
                                TOPIC,
                                Optional.of(0L),
                                EXTERNAL,
                                PollingStrategy.first(),
                                10L,
                                false,
                                DeferredPollOptions.defaults()))
                .isInstanceOf(IggyOperationNotSupportedException.class);

        assertThat(queries).isEmpty();
    }

    @Test
    void shouldDeleteAnOffsetAtThePathOfItsConsumer() {
        client.consumerOffsets().deleteConsumerOffset(STREAM, TOPIC, Optional.of(2L), EXTERNAL);

        assertThat(requests.get(0)).isEqualTo("DELETE /streams/orders/topics/payments/consumer-offsets/flink-job");
        assertThat(queries.get(0))
                .contains("consumer_kind=external_group")
                .contains("partition_id=2")
                .doesNotContain("consumer_id");
    }

    @Test
    void shouldLeaveThePartitionOutOfADeleteThatNamesNone() {
        client.consumerOffsets().deleteConsumerOffset(STREAM, TOPIC, Optional.empty(), Consumer.of(7L));

        assertThat(queries.get(0)).contains("consumer_kind=consumer").doesNotContain("partition_id");
    }

    @Test
    void shouldEscapeTheConsumerNameInTheDeletePath() {
        var named = Consumer.externalGroup(ConsumerId.of("flink job/1"));

        client.consumerOffsets().deleteConsumerOffset(STREAM, TOPIC, Optional.of(2L), named);

        assertThat(requests.get(0)).endsWith("/consumer-offsets/flink%20job%2F1");
    }

    @Test
    void shouldEscapeTheStreamAndTopicNamesInTheDeletePath() {
        client.consumerOffsets()
                .deleteConsumerOffset(StreamId.of("a%62"), TopicId.of("pay/ments"), Optional.of(2L), EXTERNAL);

        assertThat(requests.get(0)).isEqualTo("DELETE /streams/a%2562/topics/pay%2Fments/consumer-offsets/flink-job");
    }

    @ParameterizedTest
    @ValueSource(strings = {"1", "007", "+1", "4294967295"})
    void shouldRefuseAStreamNameThatReadsAsANumber(String name) {
        assertThatThrownBy(() -> client.consumerOffsets()
                        .deleteConsumerOffset(StreamId.of(name), TOPIC, Optional.of(2L), EXTERNAL))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThat(requests).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"1", "007", "+1", "4294967295"})
    void shouldRefuseATopicNameThatReadsAsANumber(String name) {
        assertThatThrownBy(() -> client.consumerOffsets()
                        .deleteConsumerOffset(STREAM, TopicId.of(name), Optional.of(2L), EXTERNAL))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThat(requests).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"1", "007", "+1", "4294967295"})
    void shouldRefuseAConsumerNameThatReadsAsANumber(String name) {
        var named = Consumer.externalGroup(ConsumerId.of(name));

        assertThatThrownBy(() -> client.consumerOffsets().deleteConsumerOffset(STREAM, TOPIC, Optional.of(2L), named))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThat(requests).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"4294967296", "-1", "1.0", "\u0661"})
    void shouldSendAStreamNameThatDoesNotReadAsANumber(String name) {
        client.consumerOffsets().deleteConsumerOffset(StreamId.of(name), TOPIC, Optional.of(2L), EXTERNAL);

        assertThat(requests).hasSize(1);
        assertThat(requests.get(0))
                .startsWith("DELETE /streams/" + URLEncoder.encode(name, StandardCharsets.UTF_8) + "/topics/");
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            queries.add(String.valueOf(exchange.getRequestURI().getRawQuery()));
            bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            requests.add(
                    exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath());
            if ("GET".equals(exchange.getRequestMethod())) {
                byte[] reply = "{\"partition_id\":2,\"current_offset\":9,\"stored_offset\":4}"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, reply.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(reply);
                }
            } else {
                exchange.sendResponseHeaders(204, -1);
            }
        } finally {
            exchange.close();
        }
    }
}
