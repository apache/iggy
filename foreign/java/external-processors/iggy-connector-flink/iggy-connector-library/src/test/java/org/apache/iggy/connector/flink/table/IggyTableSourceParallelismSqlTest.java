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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iggy.connector.flink.source.FakeIggy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs SQL over Iggy tables in a mini cluster at a parallelism above one, against a server in memory that accepts a
 * group's polls only on the partitions it assigned to the member.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class IggyTableSourceParallelismSqlTest {

    private static final String GROUP = "billing";
    private static final int RECORDS_PER_PARTITION = 5;

    private final FakeIggy iggy = new FakeIggy();
    private final String address = "fake-" + UUID.randomUUID() + ":8090";

    @BeforeEach
    void registerServer() {
        FakeIggyTableFactory.register(address, iggy);
    }

    @AfterEach
    void unregisterServer() {
        FakeIggyTableFactory.unregister(address);
    }

    @ParameterizedTest(name = "parallelism {0}")
    @ValueSource(ints = {2, 3})
    void eachReaderReadsItsPartitionsAndEveryMessageArrivesOnce(int parallelism) throws Exception {
        iggy.createTopic("orders", "payments", 4);
        iggy.createGroup("orders", "payments", GROUP);
        List<Row> expected = appendToEachPartition("orders", 4, 0L);
        TableEnvironment tableEnv = tableEnvironment(parallelism, new Configuration());
        tableEnv.executeSql(
                createTable("id BIGINT, `partition` INT METADATA VIRTUAL, `offset` BIGINT METADATA VIRTUAL", ""));

        List<Row> rows = take(tableEnv.executeSql("SELECT id, `partition`, `offset` FROM payments"), expected.size());

        assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(new HashSet<>(polledBy("orders/payments", 4))).hasSize(parallelism);
    }

    @Test
    void theTopicAndItsShadowAreSpreadOverTheReadersWithTheirOrigins() throws Exception {
        iggy.createGeoTopic("orders", "payments", 3);
        iggy.createGroup("orders", "payments", GROUP);
        String shadowStream = iggy.createShadow("dc-b", "orders", "payments", 2);
        iggy.createGroup(shadowStream, "payments", GROUP);
        List<Row> expected = new ArrayList<>();
        appendToEachPartition("orders", 3, 0L).forEach(row -> expected.add(Row.join(row, Row.of((String) null))));
        appendToEachPartition(shadowStream, 2, 10_000L).forEach(row -> expected.add(Row.join(row, Row.of("dc-b"))));
        TableEnvironment tableEnv = tableEnvironment(2, new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, origin STRING METADATA VIRTUAL, `partition` INT METADATA VIRTUAL,"
                        + " `offset` BIGINT METADATA VIRTUAL",
                ", 'shadows' = 'true'"));

        List<Row> rows =
                take(tableEnv.executeSql("SELECT id, `partition`, `offset`, origin FROM payments"), expected.size());

        assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
        Set<Integer> clients = new HashSet<>(polledBy("orders/payments", 3));
        clients.addAll(polledBy(shadowStream + "/payments", 2));
        assertThat(clients).hasSize(2);
    }

    @Test
    void aCompletedCheckpointStoresTheOffsetsOfThePartitionsOfEachReader() throws Exception {
        iggy.createGeoTopic("orders", "payments", 4);
        iggy.createGroup("orders", "payments", GROUP);
        String shadowStream = iggy.createShadow("dc-b", "orders", "payments", 2);
        iggy.createGroup(shadowStream, "payments", GROUP);
        int rowCount = appendToEachPartition("orders", 4, 0L).size()
                + appendToEachPartition(shadowStream, 2, 10_000L).size();
        Configuration configuration = new Configuration();
        configuration.setString("execution.checkpointing.interval", "100 ms");
        TableEnvironment tableEnv = tableEnvironment(2, configuration);
        tableEnv.executeSql(createTable("id BIGINT", ", 'shadows' = 'true'"));

        TableResult result = tableEnv.executeSql("SELECT id FROM payments");
        try (CloseableIterator<Row> iterator = result.collect()) {
            for (int read = 0; read < rowCount; read++) {
                iterator.next();
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (!(allStored("orders", 4) && allStored(shadowStream, 2)) && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
        }

        Optional<Long> last = Optional.of(RECORDS_PER_PARTITION - 1L);
        for (int partition = 0; partition < 4; partition++) {
            assertThat(iggy.externalOffset("orders", "payments", partition)).isEqualTo(last);
        }
        for (int partition = 0; partition < 2; partition++) {
            assertThat(iggy.externalOffset(shadowStream, "payments", partition)).isEqualTo(last);
        }
        Set<Integer> clients = new HashSet<>(polledBy("orders/payments", 4));
        clients.addAll(polledBy(shadowStream + "/payments", 2));
        assertThat(clients).hasSize(2);
    }

    @Test
    void aWindowFiresWhenTheIdleShadowPartitionsStopHoldingBackEventTime() throws Exception {
        String shadowStream = createTopicWithQuietShadow();
        TableEnvironment tableEnv = tableEnvironment(2, new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, event_time TIMESTAMP(3), WATERMARK FOR event_time AS event_time",
                ", 'shadows' = 'true', 'scan.watermark.idle-timeout' = '100 ms'"));

        List<Row> windows = take(tableEnv.executeSql(windowQuery()), 1);

        assertThat(windows).containsExactly(Row.of(LocalDateTime.of(2026, 1, 1, 0, 0), 2L));
        assertThat(new HashSet<>(polledBy("orders/payments", 2))).hasSize(2);
        assertThat(new HashSet<>(polledBy(shadowStream + "/payments", 2))).hasSize(2);
    }

    @Test
    void withoutAnIdleTimeoutTheQuietShadowPartitionsHoldBackTheWindow() throws Exception {
        createTopicWithQuietShadow();
        TableEnvironment tableEnv = tableEnvironment(2, new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, event_time TIMESTAMP(3), WATERMARK FOR event_time AS event_time", ", 'shadows' = 'true'"));

        try (CloseableIterator<Row> iterator =
                tableEnv.executeSql(windowQuery()).collect()) {
            CompletableFuture<Boolean> fired = CompletableFuture.supplyAsync(iterator::hasNext);
            assertThatThrownBy(() -> fired.get(3, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
            assertThat(new HashSet<>(polledBy("orders/payments", 2))).hasSize(2);
        }
    }

    private String createTopicWithQuietShadow() {
        iggy.createGeoTopic("orders", "payments", 2);
        iggy.createGroup("orders", "payments", GROUP);
        String shadowStream = iggy.createShadow("dc-b", "orders", "payments", 2);
        iggy.createGroup(shadowStream, "payments", GROUP);
        iggy.append(
                "orders",
                "payments",
                0,
                List.of(
                        "{\"id\": 1, \"event_time\": \"2026-01-01 00:00:10\"}",
                        "{\"id\": 3, \"event_time\": \"2026-01-01 00:01:30\"}"));
        iggy.append(
                "orders",
                "payments",
                1,
                List.of(
                        "{\"id\": 2, \"event_time\": \"2026-01-01 00:00:20\"}",
                        "{\"id\": 4, \"event_time\": \"2026-01-01 00:01:40\"}"));
        return shadowStream;
    }

    private static String windowQuery() {
        return "SELECT window_start, COUNT(*) FROM TABLE("
                + "TUMBLE(TABLE payments, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))"
                + " GROUP BY window_start, window_end";
    }

    /** Appends messages with ids from {@code firstId} to each partition and returns their id, partition and offset. */
    private List<Row> appendToEachPartition(String stream, int partitions, long firstId) {
        List<Row> rows = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            long base = firstId + partition * 100L;
            List<String> payloads = new ArrayList<>(RECORDS_PER_PARTITION);
            for (int offset = 0; offset < RECORDS_PER_PARTITION; offset++) {
                payloads.add("{\"id\": " + (base + offset) + "}");
                rows.add(Row.of(base + offset, partition, (long) offset));
            }
            iggy.append(stream, "payments", partition, payloads);
        }
        return rows;
    }

    /** The client that polled each partition, failing for a partition that more than one client polled. */
    private List<Integer> polledBy(String topic, int partitions) {
        Map<String, Set<Integer>> polling = iggy.pollingClients();
        List<Integer> clients = new ArrayList<>(partitions);
        for (int partition = 0; partition < partitions; partition++) {
            Set<Integer> polled = polling.getOrDefault(topic + "/" + partition, Set.of());
            assertThat(polled)
                    .as("the clients that polled %s/%d", topic, partition)
                    .hasSize(1);
            clients.add(polled.iterator().next());
        }
        return clients;
    }

    private boolean allStored(String stream, int partitions) {
        for (int partition = 0; partition < partitions; partition++) {
            if (!iggy.externalOffset(stream, "payments", partition).equals(Optional.of(RECORDS_PER_PARTITION - 1L))) {
                return false;
            }
        }
        return true;
    }

    private String createTable(String columns, String extraOptions) {
        return "CREATE TABLE payments (" + columns + ") WITH ("
                + "'connector' = '" + FakeIggyTableFactory.IDENTIFIER + "',"
                + " 'address' = '" + address + "',"
                + " 'username' = 'iggy',"
                + " 'password' = 'iggy',"
                + " 'stream' = 'orders',"
                + " 'topic' = 'payments',"
                + " 'consumer-group' = '" + GROUP + "',"
                + " 'format' = 'json'"
                + extraOptions + ")";
    }

    private static TableEnvironment tableEnvironment(int parallelism, Configuration configuration) {
        configuration.setString("parallelism.default", String.valueOf(parallelism));
        configuration.setString("table.exec.resource.default-parallelism", String.valueOf(parallelism));
        configuration.setString("table.local-time-zone", "UTC");
        return TableEnvironment.create(EnvironmentSettings.newInstance()
                .inStreamingMode()
                .withConfiguration(configuration)
                .build());
    }

    private static List<Row> take(TableResult result, int count) throws Exception {
        List<Row> rows = new ArrayList<>(count);
        try (CloseableIterator<Row> iterator = result.collect()) {
            while (rows.size() < count && iterator.hasNext()) {
                rows.add(iterator.next());
            }
        }
        return rows;
    }
}
