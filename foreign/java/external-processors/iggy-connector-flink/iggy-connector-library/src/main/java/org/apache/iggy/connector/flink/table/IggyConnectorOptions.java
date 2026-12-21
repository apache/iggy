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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.DescribedEnum;
import org.apache.flink.configuration.description.InlineElement;
import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.client.async.reader.IggyGeoConsumerBuilder;

import java.time.Duration;

import static org.apache.flink.configuration.description.TextElement.text;

/** The options of the {@code 'connector' = 'iggy'} tables. */
public final class IggyConnectorOptions {

    public static final ConfigOption<String> ADDRESS = ConfigOptions.key("address")
            .stringType()
            .noDefaultValue()
            .withDescription("The TCP address of the Iggy server: host, host:port or tcp://host:port.");

    public static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username").stringType().noDefaultValue().withDescription("The Iggy user.");

    public static final ConfigOption<String> PASSWORD = ConfigOptions.key("password")
            .stringType()
            .noDefaultValue()
            .withDescription("The password of the Iggy user.");

    public static final ConfigOption<Boolean> TLS =
            ConfigOptions.key("tls").booleanType().defaultValue(false).withDescription("Whether to connect with TLS.");

    public static final ConfigOption<Duration> CONNECTION_TIMEOUT = ConfigOptions.key("connection.timeout")
            .durationType()
            .defaultValue(Duration.ofSeconds(30))
            .withDescription("How long to wait for the connection to the server.");

    public static final ConfigOption<Duration> REQUEST_TIMEOUT = ConfigOptions.key("request.timeout")
            .durationType()
            .defaultValue(Duration.ofSeconds(30))
            .withDescription("How long to wait for the answer to a request.");

    public static final ConfigOption<Integer> RETRIES = ConfigOptions.key("retries")
            .intType()
            .defaultValue(3)
            .withDescription(
                    "How many times the client tries to reconnect after it loses the connection to the server.");

    public static final ConfigOption<Duration> RETRY_BACKOFF = ConfigOptions.key("retry.backoff")
            .durationType()
            .defaultValue(Duration.ofMillis(100))
            .withDescription("How long the client waits between two attempts to reconnect.");

    public static final ConfigOption<String> STREAM = ConfigOptions.key("stream")
            .stringType()
            .noDefaultValue()
            .withDescription("The stream, by name or numeric id.");

    public static final ConfigOption<String> TOPIC = ConfigOptions.key("topic")
            .stringType()
            .noDefaultValue()
            .withDescription("The topic, by name or numeric id.");

    public static final ConfigOption<String> CONSUMER_GROUP = ConfigOptions.key("consumer-group")
            .stringType()
            .noDefaultValue()
            .withDescription("The consumer group that the source reads as and stores its offsets for. "
                    + "Required to read the table.");

    public static final ConfigOption<Long> SCAN_POLL_BATCH_SIZE = ConfigOptions.key("scan.poll.batch-size")
            .longType()
            .defaultValue(100L)
            .withDescription("How many messages the source polls from a partition at once, at most 4294967295.");

    public static final ConfigOption<Boolean> SHADOWS = ConfigOptions.key("shadows")
            .booleanType()
            .defaultValue(false)
            .withDescription("Whether to read the geo topic with its shadow topics, the topics of this cluster that "
                    + "serve the messages written in the other datacenters.");

    public static final ConfigOption<ShadowSources> SHADOWS_SOURCES = ConfigOptions.key("shadows.sources")
            .enumType(ShadowSources.class)
            .defaultValue(ShadowSources.BOTH)
            .withDescription(
                    "The topics to read with 'shadows': the topic of this cluster, its shadow topics, " + "or both.");

    public static final ConfigOption<Duration> SHADOWS_DISCOVERY_INTERVAL = ConfigOptions.key(
                    "shadows.discovery-interval")
            .durationType()
            .defaultValue(IggyGeoConsumerBuilder.DEFAULT_DISCOVERY_INTERVAL)
            .withDescription(
                    "How often the source looks for shadow topics that appeared or went away, " + "with 'shadows'.");

    public static final ConfigOption<Integer> SINK_BATCH_SIZE = ConfigOptions.key("sink.batch-size")
            .intType()
            .defaultValue(100)
            .withDescription("How many rows the sink buffers before it sends them.");

    public static final ConfigOption<Duration> SINK_FLUSH_INTERVAL = ConfigOptions.key("sink.flush-interval")
            .durationType()
            .defaultValue(Duration.ofSeconds(5))
            .withDescription("How old the buffer of the sink may get before the next row sends it. "
                    + "A checkpoint sends it too.");

    public static final ConfigOption<SinkPartitioner> SINK_PARTITIONER = ConfigOptions.key("sink.partitioner")
            .enumType(SinkPartitioner.class)
            .defaultValue(SinkPartitioner.BALANCED)
            .withDescription("How the sink chooses the partition of a message.");

    public static final ConfigOption<Integer> SINK_PARTITION_ID = ConfigOptions.key("sink.partition-id")
            .intType()
            .noDefaultValue()
            .withDescription("The partition that every message goes to, with 'sink.partitioner' = 'partition-id'.");

    private IggyConnectorOptions() {}

    /** The topics that a source with {@code 'shadows' = 'true'} reads. */
    public enum ShadowSources implements DescribedEnum {
        BOTH("both", "The topic of this cluster and its shadow topics.", GeoSources.BOTH),
        LOCAL_ONLY("local-only", "The topic of this cluster alone.", GeoSources.LOCAL_ONLY),
        SHADOWS_ONLY("shadows-only", "The shadow topics alone.", GeoSources.SHADOWS_ONLY);

        private final String value;
        private final String description;
        private final GeoSources geoSources;

        ShadowSources(String value, String description, GeoSources geoSources) {
            this.value = value;
            this.description = description;
            this.geoSources = geoSources;
        }

        /**
         * The geo sources of the source builder.
         *
         * @return the geo sources
         */
        public GeoSources geoSources() {
            return geoSources;
        }

        @Override
        public String toString() {
            return value;
        }

        @Override
        public InlineElement getDescription() {
            return text(description);
        }
    }

    /** How the sink chooses the partition of a message. */
    public enum SinkPartitioner implements DescribedEnum {
        BALANCED("balanced", "The server spreads the messages over the partitions."),
        PARTITION_ID("partition-id", "Every message goes to the partition of 'sink.partition-id'.");

        private final String value;
        private final String description;

        SinkPartitioner(String value, String description) {
            this.value = value;
            this.description = description;
        }

        @Override
        public String toString() {
            return value;
        }

        @Override
        public InlineElement getDescription() {
            return text(description);
        }
    }
}
