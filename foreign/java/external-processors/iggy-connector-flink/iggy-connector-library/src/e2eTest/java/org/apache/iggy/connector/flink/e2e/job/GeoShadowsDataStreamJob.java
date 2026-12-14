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

package org.apache.iggy.connector.flink.e2e.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.flink.sink.IggySink;
import org.apache.iggy.connector.flink.source.IggySource;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.connector.serialization.SerializationSchema;
import org.apache.iggy.connector.serialization.TypeDescriptor;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Copies a geo topic and its shadow topics to a topic of this cluster with the DataStream API, adding to each JSON
 * message the origin, partition and offset that the source read it from.
 *
 * <p>Arguments: address, stream, topic, consumer group, output stream, output topic.
 */
public final class GeoShadowsDataStreamJob {

    private GeoShadowsDataStreamJob() {}

    @SuppressWarnings("checkstyle:IllegalThrows")
    public static void main(String[] args) throws Exception {
        if (args.length != 6) {
            throw new IllegalArgumentException(
                    "expected: address stream topic consumer-group output-stream output-topic");
        }
        IggyConnectionConfig connection = IggyConnectionConfig.builder()
                .serverAddress(args[0])
                .username("iggy")
                .password("iggy")
                .build();
        IggySource<String> source = IggySource.<String>builder()
                .setConnectionConfig(connection)
                .setStreamId(args[1])
                .setTopicId(args[2])
                .setConsumerGroup(args[3])
                .setDeserializer(new WithSourcePosition())
                .withShadows()
                .setDiscoveryInterval(Duration.ofSeconds(1))
                .build();
        IggySink<String> sink = IggySink.<String>builder()
                .setConnectionConfig(connection)
                .setStreamId(args[4])
                .setTopicId(args[5])
                .setSerializer(new Utf8())
                .setBatchSize(10)
                .setFlushInterval(Duration.ofMillis(200))
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "iggy-geo-source", Types.STRING)
                .sinkTo(sink)
                .name("iggy-sink");
        env.execute("iggy-e2e-datastream-shadows");
    }

    /** The JSON object of the message with {@code origin}, {@code src_partition} and {@code src_offset} added. */
    private static final class WithSourcePosition implements DeserializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public String deserialize(byte[] data, RecordMetadata metadata) {
            String json = new String(data, StandardCharsets.UTF_8).strip();
            String origin =
                    metadata.getOrigin().map(value -> "\"" + value + "\"").orElse("null");
            return json.substring(0, json.lastIndexOf('}'))
                    + ",\"origin\":" + origin
                    + ",\"src_partition\":" + metadata.getPartitionId()
                    + ",\"src_offset\":" + metadata.getOffset()
                    + "}";
        }

        @Override
        public TypeDescriptor<String> getProducedType() {
            return TypeDescriptor.of(String.class);
        }
    }

    private static final class Utf8 implements SerializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(String element) {
            return element.getBytes(StandardCharsets.UTF_8);
        }
    }
}
