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
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs SQL over Iggy tables in a mini cluster, against a server in memory. */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class IggyTableSourceSqlTest {

    private static final String GROUP = "billing";

    private final FakeIggy iggy = new FakeIggy();
    private final String address = "fake-" + UUID.randomUUID() + ":8090";
    private String shadowStream;

    @BeforeEach
    void registerServer() {
        FakeIggyTableFactory.register(address, iggy);
        iggy.createGeoTopic("orders", "payments", 1);
        iggy.createGroup("orders", "payments", GROUP);
        shadowStream = iggy.createShadow("dc-b", "orders", "payments", 1);
        iggy.createGroup(shadowStream, "payments", GROUP);
    }

    @AfterEach
    void unregisterServer() {
        FakeIggyTableFactory.unregister(address);
    }

    @Test
    void selectReadsTheTopicWithItsShadowsAndTheirMetadata() throws Exception {
        iggy.append(
                "orders",
                "payments",
                0,
                "{\"id\": 1, \"amount\": 10}",
                Map.of(HeaderKey.fromString("trace"), HeaderValue.fromString("t-1")));
        iggy.append(shadowStream, "payments", 0, List.of("{\"id\": 2, \"amount\": 20}", "{\"id\": 3, \"amount\": 30}"));
        TableEnvironment tableEnv = tableEnvironment(new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, amount INT,"
                        + " origin STRING METADATA VIRTUAL,"
                        + " stream_name STRING METADATA FROM 'stream' VIRTUAL,"
                        + " `partition` INT METADATA VIRTUAL,"
                        + " `offset` BIGINT METADATA VIRTUAL,"
                        + " append_time TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,"
                        + " headers MAP<STRING, BYTES> METADATA VIRTUAL",
                "'shadows' = 'true'"));

        List<Row> rows = take(
                tableEnv.executeSql("SELECT id, amount, origin, stream_name, `partition`, `offset`, append_time,"
                        + " headers['trace'] FROM payments"),
                3);

        long firstMillis = FakeIggy.FIRST_TIMESTAMP_MICROS / 1000;
        assertThat(rows)
                .containsExactlyInAnyOrder(
                        Row.of(
                                1L,
                                10,
                                null,
                                "orders",
                                0,
                                0L,
                                Instant.ofEpochMilli(firstMillis),
                                "t-1".getBytes(StandardCharsets.UTF_8)),
                        Row.of(2L, 20, "dc-b", shadowStream, 0, 0L, Instant.ofEpochMilli(firstMillis), null),
                        Row.of(3L, 30, "dc-b", shadowStream, 0, 1L, Instant.ofEpochMilli(firstMillis + 1), null));
    }

    @Test
    void aMessageWithAJsonArrayBecomesARowPerObject() throws Exception {
        iggy.append(
                "orders",
                "payments",
                0,
                List.of("[{\"id\": 1, \"amount\": 10}, {\"id\": 2, \"amount\": 20}]", "{\"id\": 3, \"amount\": 30}"));
        TableEnvironment tableEnv = tableEnvironment(new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, amount INT, `offset` BIGINT METADATA VIRTUAL", "'json.ignore-parse-errors' = 'true'"));

        List<Row> rows = take(tableEnv.executeSql("SELECT id, amount, `offset` FROM payments"), 3);

        assertThat(rows).containsExactly(Row.of(1L, 10, 0L), Row.of(2L, 20, 0L), Row.of(3L, 30, 1L));
    }

    @Test
    void shadowsOnlyReadsNoRowOfTheLocalTopic() throws Exception {
        iggy.append("orders", "payments", 0, List.of("{\"id\": 1, \"amount\": 10}"));
        iggy.append(shadowStream, "payments", 0, List.of("{\"id\": 2, \"amount\": 20}"));
        TableEnvironment tableEnv = tableEnvironment(new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, amount INT, origin STRING METADATA VIRTUAL",
                "'shadows' = 'true', 'shadows.sources' = 'shadows-only'"));

        List<Row> rows = take(tableEnv.executeSql("SELECT id, origin FROM payments"), 1);

        assertThat(rows).containsExactly(Row.of(2L, "dc-b"));
    }

    @Test
    void theWatermarkIsPushedIntoTheSource() {
        TableEnvironment tableEnv = tableEnvironment(new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, event_time TIMESTAMP(3), WATERMARK FOR event_time AS event_time", "'shadows' = 'true'"));

        String plan = tableEnv.explainSql("SELECT id FROM payments");

        String optimized = plan.substring(plan.indexOf("== Optimized Physical Plan =="));
        assertThat(optimized)
                .contains("TableSourceScan(table=[[default_catalog, default_database, payments, watermark=[")
                .doesNotContain("WatermarkAssigner");
    }

    @Test
    void aQuietShadowStopsHoldingBackEventTimeAfterTheIdleTimeout() throws Exception {
        iggy.append(
                "orders",
                "payments",
                0,
                List.of(
                        "{\"id\": 1, \"event_time\": \"2026-01-01 00:00:10\"}",
                        "{\"id\": 2, \"event_time\": \"2026-01-01 00:00:20\"}",
                        "{\"id\": 3, \"event_time\": \"2026-01-01 00:01:30\"}"));
        TableEnvironment tableEnv = tableEnvironment(new Configuration());
        tableEnv.executeSql(createTable(
                "id BIGINT, event_time TIMESTAMP(3), WATERMARK FOR event_time AS event_time",
                "'shadows' = 'true', 'scan.watermark.idle-timeout' = '100 ms'"));

        List<Row> windows = take(
                tableEnv.executeSql("SELECT window_start, COUNT(*) FROM TABLE("
                        + "TUMBLE(TABLE payments, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))"
                        + " GROUP BY window_start, window_end"),
                1);

        assertThat(windows).hasSize(1);
        assertThat(windows.get(0).getField(1)).isEqualTo(2L);
    }

    @Test
    void aCompletedCheckpointStoresTheOffsetsOfEachTopic() throws Exception {
        iggy.append("orders", "payments", 0, List.of("{\"id\": 1}", "{\"id\": 2}"));
        iggy.append(shadowStream, "payments", 0, List.of("{\"id\": 3}"));
        Configuration configuration = new Configuration();
        configuration.setString("execution.checkpointing.interval", "100 ms");
        TableEnvironment tableEnv = tableEnvironment(configuration);
        tableEnv.executeSql(createTable("id BIGINT", "'shadows' = 'true'"));

        TableResult result = tableEnv.executeSql("SELECT id FROM payments");
        try (CloseableIterator<Row> iterator = result.collect()) {
            for (int read = 0; read < 3; read++) {
                iterator.next();
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (!(iggy.externalOffset("orders", "payments", 0).equals(Optional.of(1L))
                            && iggy.externalOffset(shadowStream, "payments", 0).equals(Optional.of(0L)))
                    && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
        }

        assertThat(iggy.externalOffset("orders", "payments", 0)).hasValue(1L);
        assertThat(iggy.externalOffset(shadowStream, "payments", 0)).hasValue(0L);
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
                + " 'format' = 'json',"
                + " " + extraOptions + ")";
    }

    private static TableEnvironment tableEnvironment(Configuration configuration) {
        configuration.setString("parallelism.default", "1");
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
