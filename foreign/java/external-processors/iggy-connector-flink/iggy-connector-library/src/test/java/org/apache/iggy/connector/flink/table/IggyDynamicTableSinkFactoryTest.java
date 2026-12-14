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
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.iggy.connector.flink.sink.IggySinkWriter;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.apache.iggy.connector.flink.table.IggyDynamicTableSourceFactoryTest.catalogTable;
import static org.apache.iggy.connector.flink.table.IggyDynamicTableSourceFactoryTest.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggyDynamicTableSinkFactoryTest {

    @Test
    void theOptionsConfigureTheSink() {
        Map<String, String> options = sinkOptions();
        options.put("sink.batch-size", "10");
        options.put("sink.flush-interval", "250 ms");
        options.put("sink.parallelism", "2");

        SinkSettings settings = createIggySink(options).settings();

        assertThat(settings.connectionConfig().getServerAddress()).isEqualTo("localhost:8090");
        assertThat(settings.stream()).isEqualTo("orders");
        assertThat(settings.topic()).isEqualTo("payments");
        assertThat(settings.batchSize()).isEqualTo(10);
        assertThat(settings.flushInterval()).isEqualTo(Duration.ofMillis(250));
        assertThat(settings.partitioningStrategy()).isEqualTo(IggySinkWriter.PartitioningStrategy.BALANCED);
        assertThat(settings.partitionId()).isNull();
        assertThat(settings.parallelism()).isEqualTo(2);
    }

    @Test
    void writingNeedsNoConsumerGroup() {
        assertThat(createSink(sinkOptions())).isInstanceOf(IggyDynamicTableSink.class);
    }

    @Test
    void thePartitionIdPartitionerSendsToTheNamedPartition() {
        Map<String, String> options = sinkOptions();
        options.put("sink.partitioner", "partition-id");
        options.put("sink.partition-id", "3");

        SinkSettings settings = createIggySink(options).settings();

        assertThat(settings.partitioningStrategy()).isEqualTo(IggySinkWriter.PartitioningStrategy.PARTITION_ID);
        assertThat(settings.partitionId()).isEqualTo(3);
    }

    @Test
    void thePartitionIdPartitionerNeedsAPartition() {
        Map<String, String> options = sinkOptions();
        options.put("sink.partitioner", "partition-id");

        assertThatThrownBy(() -> createSink(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("'sink.partition-id' must name a partition");
    }

    @Test
    void aPartitionIdIsRefusedWithAnotherPartitioner() {
        Map<String, String> options = sinkOptions();
        options.put("sink.partition-id", "1");

        assertThatThrownBy(() -> createSink(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("applies only with 'sink.partitioner' = 'partition-id'");
    }

    @Test
    void badValuesAreRefused() {
        assertRefused("sink.batch-size", "0", "must be positive");
        assertRefused("sink.partitioner", "round-robin", "sink.partitioner");
        assertRefused("sink.flush-interval", "soon", "sink.flush-interval");
        assertRefused("address", "tcp://localhost:0", "is not a TCP address");
    }

    @Test
    void aChangelogFormatIsRefused() {
        Map<String, String> options = sinkOptions();
        options.put("format", "debezium-json");

        assertThatThrownBy(() -> createSink(options))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("insert-only");
    }

    @Test
    void theSinkIsInsertOnly() {
        assertThat(createIggySink(sinkOptions()).getChangelogMode(ChangelogMode.all()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    private static Map<String, String> sinkOptions() {
        Map<String, String> options = options();
        options.remove("consumer-group");
        return options;
    }

    private static void assertRefused(String key, String value, String message) {
        Map<String, String> options = sinkOptions();
        options.put(key, value);

        assertThatThrownBy(() -> createSink(options))
                .as(key)
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining(message);
    }

    private static IggyDynamicTableSink createIggySink(Map<String, String> options) {
        return (IggyDynamicTableSink) createSink(options);
    }

    private static DynamicTableSink createSink(Map<String, String> options) {
        return FactoryUtil.createDynamicTableSink(
                null,
                ObjectIdentifier.of("default", "default", "payments"),
                catalogTable(options),
                Map.of(),
                new Configuration(),
                IggyDynamicTableSinkFactoryTest.class.getClassLoader(),
                false);
    }
}
