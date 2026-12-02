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
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iggy.connector.flink.source.FakeIggy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs INSERT INTO an Iggy table in a mini cluster, against a server in memory. */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class IggyTableSinkSqlTest {

    private static final Pattern ID = Pattern.compile("\"id\":(\\d+),");

    private final FakeIggy iggy = new FakeIggy();
    private final String address = "fake-" + UUID.randomUUID() + ":8090";

    @BeforeEach
    void registerServer() {
        FakeIggyTableFactory.register(address, iggy);
        iggy.createTopic("orders", "payments", 3);
    }

    @AfterEach
    void unregisterServer() {
        FakeIggyTableFactory.unregister(address);
    }

    @Test
    void insertSendsEachRowAsAMessageInTheFormat() throws Exception {
        TableEnvironment tableEnv = tableEnvironment();
        tableEnv.executeSql(createTable("payments", "orders", "'sink.batch-size' = '2'"));

        tableEnv.executeSql("INSERT INTO payments VALUES (1, 'card'), (2, 'cash'), (3, 'card')")
                .await();

        assertThat(iggy.messages("orders", "payments", 0))
                .containsExactly(
                        "{\"id\":1,\"kind\":\"card\"}", "{\"id\":2,\"kind\":\"cash\"}", "{\"id\":3,\"kind\":\"card\"}");
        assertThat(iggy.sends()).containsExactly("orders/payments Balanced(0) 2", "orders/payments Balanced(0) 1");
    }

    @Test
    void thePartitionIdPartitionerSendsEveryRowToItsPartition() throws Exception {
        TableEnvironment tableEnv = tableEnvironment();
        tableEnv.executeSql(
                createTable("payments", "orders", "'sink.partitioner' = 'partition-id', 'sink.partition-id' = '2'"));

        tableEnv.executeSql("INSERT INTO payments VALUES (1, 'card'), (2, 'cash')")
                .await();

        assertThat(iggy.messages("orders", "payments", 2)).hasSize(2);
        assertThat(iggy.messages("orders", "payments", 0)).isEmpty();
    }

    @Test
    void whatTheSinkWritesTheSourceReads() throws Exception {
        iggy.createGroup("orders", "payments", "billing");
        TableEnvironment tableEnv = tableEnvironment();
        tableEnv.executeSql(createTable("payments", "orders", "'consumer-group' = 'billing'"));

        tableEnv.executeSql("INSERT INTO payments VALUES (7, 'card')").await();
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator =
                tableEnv.executeSql("SELECT id, kind FROM payments").collect()) {
            rows.add(iterator.next());
        }

        assertThat(rows).containsExactly(Row.of(7L, "card"));
    }

    @Test
    void aSinkOnAShadowStreamFailsBeforeItSends() {
        String shadowStream = iggy.createShadow("dc-b", "orders", "payments", 1);
        TableEnvironment tableEnv = tableEnvironment();
        tableEnv.executeSql(createTable("shadow_payments", shadowStream, ""));

        assertThatThrownBy(() -> tableEnv.executeSql("INSERT INTO shadow_payments VALUES (1, 'card')")
                        .await())
                .hasStackTraceContaining("is the shadow stream of origin dc-b, which takes no writes");
        assertThat(iggy.sends()).isEmpty();
    }

    @Test
    void aSinkOnAGeoTopicOfThisClusterWrites() throws Exception {
        iggy.createGeoTopic("geo_orders", "payments", 1);
        TableEnvironment tableEnv = tableEnvironment();
        tableEnv.executeSql(createTable("geo_payments", "geo_orders", ""));

        tableEnv.executeSql("INSERT INTO geo_payments VALUES (1, 'card')").await();

        assertThat(iggy.messages("geo_orders", "payments", 0)).hasSize(1);
    }

    @Test
    void twoWritersSendEveryRowOnceAcrossThePartitions() throws Exception {
        TableEnvironment tableEnv = tableEnvironment(2);
        tableEnv.executeSql(
                createTable("payments", "orders", "'sink.partitioner' = 'balanced', 'sink.batch-size' = '7'"));
        tableEnv.executeSql("CREATE TABLE generated (id BIGINT, kind STRING) WITH ("
                + "'connector' = 'datagen',"
                + " 'fields.id.kind' = 'sequence', 'fields.id.start' = '1', 'fields.id.end' = '200',"
                + " 'fields.kind.length' = '4')");

        tableEnv.executeSql("INSERT INTO payments SELECT id, kind FROM generated")
                .await();

        List<Long> ids = new ArrayList<>();
        for (int partition = 0; partition < 3; partition++) {
            for (String message : iggy.messages("orders", "payments", partition)) {
                Matcher id = ID.matcher(message);
                assertThat(id.find()).as("the id of %s", message).isTrue();
                ids.add(Long.parseLong(id.group(1)));
            }
        }
        assertThat(ids)
                .containsExactlyInAnyOrderElementsOf(
                        LongStream.rangeClosed(1, 200).boxed().toList());
        assertThat(iggy.sendingClients()).hasSize(2);
        assertThat(iggy.sends()).allMatch(send -> send.startsWith("orders/payments Balanced("));
    }

    private String createTable(String table, String stream, String extraOptions) {
        return "CREATE TABLE " + table + " (id BIGINT, kind STRING) WITH ("
                + "'connector' = '" + FakeIggyTableFactory.IDENTIFIER + "',"
                + " 'address' = '" + address + "',"
                + " 'username' = 'iggy',"
                + " 'password' = 'iggy',"
                + " 'stream' = '" + stream + "',"
                + " 'topic' = 'payments',"
                + " 'format' = 'json'"
                + (extraOptions.isEmpty() ? "" : ", " + extraOptions) + ")";
    }

    private static TableEnvironment tableEnvironment() {
        return tableEnvironment(1);
    }

    private static TableEnvironment tableEnvironment(int parallelism) {
        Configuration configuration = new Configuration();
        configuration.setString("parallelism.default", String.valueOf(parallelism));
        configuration.setString("table.exec.resource.default-parallelism", String.valueOf(parallelism));
        return TableEnvironment.create(EnvironmentSettings.newInstance()
                .inStreamingMode()
                .withConfiguration(configuration)
                .build());
    }
}
