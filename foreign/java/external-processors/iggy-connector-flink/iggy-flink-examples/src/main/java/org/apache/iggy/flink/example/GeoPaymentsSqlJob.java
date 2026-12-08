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

package org.apache.iggy.flink.example;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

/**
 * Counts the payments of a geo topic per minute and per datacenter with Flink SQL.
 *
 * <p>This job:
 * <ul>
 *   <li>Reads JSON payments from the geo topic "orders/payments" and its shadow topics, the payments written in the
 *       other datacenters</li>
 *   <li>Counts them in 1-minute event-time windows, per origin, the datacenter that wrote them</li>
 *   <li>Writes the counts as JSON to the topic "payment-stats/per-origin" of this cluster</li>
 * </ul>
 *
 * <p>Create the consumer group "payment-stats" on the geo topic and on each shadow topic first. With
 * {@code GEO_SHADOWS=false} the job reads the topic alone, which needs no geo setup.
 *
 * <pre>
 * flink run -c org.apache.iggy.flink.example.GeoPaymentsSqlJob build/libs/flink-iggy-examples.jar
 * </pre>
 */
public final class GeoPaymentsSqlJob {

    private static final String IGGY_SERVER = getEnv("IGGY_SERVER", "localhost:8090");
    private static final String IGGY_USERNAME = getEnv("IGGY_USERNAME", "iggy");
    private static final String IGGY_PASSWORD = getEnv("IGGY_PASSWORD", "iggy");
    private static final String GEO_SHADOWS = getEnv("GEO_SHADOWS", "true");

    private GeoPaymentsSqlJob() {}

    public static void main(String[] args) {
        TableEnvironment tableEnv = TableEnvironment.create(
                EnvironmentSettings.newInstance().inStreamingMode().build());
        tableEnv.getConfig().set("execution.checkpointing.interval", "30 s");

        tableEnv.executeSql("CREATE TABLE payments ("
                + " id BIGINT,"
                + " amount DECIMAL(10, 2),"
                + " event_time TIMESTAMP(3),"
                + " origin STRING METADATA VIRTUAL,"
                + " WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND"
                + ") WITH ("
                + connection("orders", "payments")
                + " 'consumer-group' = 'payment-stats',"
                + " 'shadows' = '" + GEO_SHADOWS + "',"
                + " 'scan.watermark.idle-timeout' = '30 s'"
                + ")");

        tableEnv.executeSql("CREATE TABLE payments_per_origin ("
                + " window_start TIMESTAMP(3),"
                + " origin STRING,"
                + " payments BIGINT,"
                + " total DECIMAL(20, 2)"
                + ") WITH ("
                + connection("payment-stats", "per-origin")
                + " 'sink.batch-size' = '50'"
                + ")");

        tableEnv.executeSql("INSERT INTO payments_per_origin"
                + " SELECT window_start, COALESCE(origin, 'local'), COUNT(*), SUM(amount)"
                + " FROM TABLE(TUMBLE(TABLE payments, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))"
                + " GROUP BY window_start, window_end, COALESCE(origin, 'local')");
    }

    private static String connection(String stream, String topic) {
        return " 'connector' = 'iggy',"
                + " 'address' = '" + IGGY_SERVER + "',"
                + " 'username' = '" + IGGY_USERNAME + "',"
                + " 'password' = '" + IGGY_PASSWORD + "',"
                + " 'stream' = '" + stream + "',"
                + " 'topic' = '" + topic + "',"
                + " 'format' = 'json',";
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value != null ? value : defaultValue;
    }
}
