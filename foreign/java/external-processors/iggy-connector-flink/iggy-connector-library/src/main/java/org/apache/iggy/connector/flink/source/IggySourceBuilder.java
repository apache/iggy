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

package org.apache.iggy.connector.flink.source;

import org.apache.commons.lang3.StringUtils;
import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.client.async.reader.IggyGeoConsumerBuilder;
import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.config.OffsetConfig;
import org.apache.iggy.connector.serialization.DeserializationSchema;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;

/**
 * Builder for creating IggySource instances with fluent API.
 *
 * @param <T> the type of records produced by the source
 */
public class IggySourceBuilder<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    private IggyConnectionConfig connectionConfig;
    private String streamId;
    private String topicId;
    private String consumerGroupName; // Store as String for serialization
    private DeserializationSchema<T> deserializer;
    private OffsetConfig offsetConfig = OffsetConfig.builder()
            .resetStrategy(OffsetConfig.OffsetResetStrategy.EARLIEST)
            .build();
    private long pollBatchSize = 100L;
    private boolean shadows;
    private boolean geoOptionsSet;
    private GeoSources geoSources = GeoSources.BOTH;
    private Duration discoveryInterval = IggyGeoConsumerBuilder.DEFAULT_DISCOVERY_INTERVAL;

    /**
     * Sets the connection configuration.
     *
     * @param connectionConfig the connection configuration
     * @return this builder
     */
    public IggySourceBuilder<T> setConnectionConfig(IggyConnectionConfig connectionConfig) {
        this.connectionConfig = connectionConfig;
        return this;
    }

    /**
     * Sets the stream identifier.
     *
     * @param streamId the stream ID (numeric or string)
     * @return this builder
     */
    public IggySourceBuilder<T> setStreamId(String streamId) {
        this.streamId = streamId;
        return this;
    }

    /**
     * Sets the stream identifier (numeric).
     *
     * @param streamId the stream ID
     * @return this builder
     */
    public IggySourceBuilder<T> setStreamId(long streamId) {
        this.streamId = String.valueOf(streamId);
        return this;
    }

    /**
     * Sets the topic identifier.
     *
     * @param topicId the topic ID (numeric or string)
     * @return this builder
     */
    public IggySourceBuilder<T> setTopicId(String topicId) {
        this.topicId = topicId;
        return this;
    }

    /**
     * Sets the topic identifier (numeric).
     *
     * @param topicId the topic ID
     * @return this builder
     */
    public IggySourceBuilder<T> setTopicId(long topicId) {
        this.topicId = String.valueOf(topicId);
        return this;
    }

    /**
     * Sets the Iggy consumer group whose external offsets hold the positions of the source. The readers never join
     * it: Flink assigns the partitions, and each reader stores the offsets of its partitions as the group's external
     * offsets when a checkpoint completes. The group must exist on the topic, and the source reads a topic only once
     * it does.
     *
     * @param consumerGroup the consumer group name
     * @return this builder
     */
    public IggySourceBuilder<T> setConsumerGroup(String consumerGroup) {
        this.consumerGroupName = consumerGroup;
        return this;
    }

    /**
     * Sets the deserialization schema.
     *
     * @param deserializer the deserialization schema
     * @return this builder
     */
    public IggySourceBuilder<T> setDeserializer(DeserializationSchema<T> deserializer) {
        this.deserializer = deserializer;
        return this;
    }

    /**
     * Sets the offset configuration. The source applies only its reset strategy: where a partition starts when the
     * consumer group stored no offset for it, neither as an external offset nor as itself. {@code EARLIEST} starts at
     * the first message that retention kept, {@code LATEST} after the last message when the partition is first read,
     * and {@code NONE} fails the job. Without this call the source starts at the first message. The commit settings do
     * not apply: the source stores offsets when a checkpoint completes.
     *
     * @param offsetConfig the offset configuration
     * @return this builder
     */
    public IggySourceBuilder<T> setOffsetConfig(OffsetConfig offsetConfig) {
        this.offsetConfig = offsetConfig;
        return this;
    }

    /**
     * Sets the number of messages to fetch per poll.
     *
     * @param pollBatchSize the batch size
     * @return this builder
     */
    public IggySourceBuilder<T> setPollBatchSize(long pollBatchSize) {
        if (pollBatchSize <= 0) {
            throw new IllegalArgumentException("pollBatchSize must be > 0");
        }
        this.pollBatchSize = pollBatchSize;
        return this;
    }

    /**
     * Reads the geo topic with its shadow topics: the topic of each shadow stream of the stream, which serves the
     * messages written in another datacenter. The source finds the shadows by {@code shadow_origin} and by name, as
     * the SDK's geo consumer does, and looks for new or retired shadows every discovery interval. Each record's
     * {@link org.apache.iggy.connector.serialization.RecordMetadata#getOrigin()} names the datacenter that wrote it.
     *
     * <p>The topic must be a geo topic in a stream that is not a shadow stream, and the consumer group must exist on
     * the topic and on each shadow topic before the source reads it. The external offsets move between the
     * datacenters, so a job that moves to another datacenter resumes where it stopped. They have no members, so a
     * position stored in another datacenter moves them at any time: run one job per group in one datacenter at a
     * time.
     *
     * @return this builder
     */
    public IggySourceBuilder<T> withShadows() {
        this.shadows = true;
        return this;
    }

    /**
     * Sets the topics that the source reads with {@link #withShadows()}: the topic in this cluster, its shadow topics,
     * or both. Default both.
     *
     * @param geoSources the topics to read
     * @return this builder
     */
    public IggySourceBuilder<T> setGeoSources(GeoSources geoSources) {
        this.geoSources = Objects.requireNonNull(geoSources, "geoSources");
        this.geoOptionsSet = true;
        return this;
    }

    /**
     * Sets how often the source looks for shadow topics that appeared or went away, with {@link #withShadows()}.
     * Default 5 s.
     *
     * @param discoveryInterval the discovery interval
     * @return this builder
     */
    public IggySourceBuilder<T> setDiscoveryInterval(Duration discoveryInterval) {
        Objects.requireNonNull(discoveryInterval, "discoveryInterval");
        if (discoveryInterval.toMillis() <= 0) {
            throw new IllegalArgumentException("discoveryInterval must be at least 1 ms");
        }
        this.discoveryInterval = discoveryInterval;
        this.geoOptionsSet = true;
        return this;
    }

    /**
     * Builds the IggySource instance.
     *
     * @return the configured IggySource
     * @throws IllegalStateException if required configuration is missing
     */
    public IggySource<T> build() {
        validate();

        return new IggySource<>(
                connectionConfig,
                streamId,
                topicId,
                consumerGroupName,
                deserializer,
                offsetConfig,
                pollBatchSize,
                shadows ? geoSources : null,
                discoveryInterval);
    }

    /**
     * Validates the builder configuration.
     *
     * @throws IllegalStateException if required configuration is missing
     */
    private void validate() {
        if (connectionConfig == null) {
            throw new IllegalStateException("connectionConfig is required");
        }
        if (StringUtils.isBlank(streamId)) {
            throw new IllegalStateException("streamId is required");
        }
        if (StringUtils.isBlank(topicId)) {
            throw new IllegalStateException("topicId is required");
        }
        if (StringUtils.isBlank(consumerGroupName)) {
            throw new IllegalStateException("consumerGroup is required (use setConsumerGroup)");
        }
        if (deserializer == null) {
            throw new IllegalStateException("deserializer is required");
        }
        if (offsetConfig == null) {
            throw new IllegalStateException("offsetConfig cannot be null");
        }
        if (geoOptionsSet && !shadows) {
            throw new IllegalStateException("geoSources and discoveryInterval apply only with withShadows()");
        }
    }
}
