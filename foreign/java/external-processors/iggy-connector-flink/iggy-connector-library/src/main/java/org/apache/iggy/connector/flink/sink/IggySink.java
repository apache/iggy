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

package org.apache.iggy.connector.flink.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.config.RetryPolicy;
import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.config.TcpEndpoint;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.SerializationSchema;
import org.apache.iggy.stream.StreamDetails;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.time.Duration;
import java.util.Optional;

/**
 * Flink Sink implementation for writing to Iggy streams.
 * Implements the Flink Sink V2 API for integration with DataStream API.
 *
 * <p>
 * Example usage:
 *
 * <pre>{@code
 * events.sinkTo(
 *         IggySink.<Event>builder()
 *                 .setConnectionConfig(connectionConfig)
 *                 .setStreamId("my-stream")
 *                 .setTopicId("my-topic")
 *                 .setSerializer(new JsonSerializationSchema<>())
 *                 .setBatchSize(100)
 *                 .setFlushInterval(Duration.ofSeconds(5))
 *                 .withBalancedPartitioning()
 *                 .build())
 *         .name("Iggy Sink");
 * }</pre>
 *
 * <p>The sink writes to a topic of this cluster. It refuses a shadow stream, which serves the messages that another
 * datacenter wrote to a geo topic and takes no writes: write to the geo topic in that datacenter instead.
 *
 * @param <T> the type of records to write
 */
public class IggySink<T> implements Sink<T>, Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger log = LoggerFactory.getLogger(IggySink.class);

    private final IggyConnectionConfig connectionConfig;
    private final String streamId;
    private final String topicId;
    private final SerializationSchema<T> serializer;
    private final int batchSize;
    private final Duration flushInterval;
    private final IggySinkWriter.PartitioningStrategy partitioningStrategy;

    /**
     * Creates a new Iggy sink.
     * Use {@link #builder()} to construct instances.
     *
     * @param connectionConfig     the connection configuration
     * @param streamId             the stream identifier
     * @param topicId              the topic identifier
     * @param serializer           the serialization schema
     * @param batchSize            the batch size for buffering
     * @param flushInterval        the maximum flush interval
     * @param partitioningStrategy the partitioning strategy
     */
    public IggySink(
            IggyConnectionConfig connectionConfig,
            String streamId,
            String topicId,
            SerializationSchema<T> serializer,
            int batchSize,
            Duration flushInterval,
            IggySinkWriter.PartitioningStrategy partitioningStrategy) {

        this.connectionConfig = connectionConfig;
        this.streamId = streamId;
        this.topicId = topicId;
        this.serializer = serializer;
        this.batchSize = batchSize;
        this.flushInterval = flushInterval;
        this.partitioningStrategy = partitioningStrategy;
    }

    /**
     * Creates a new builder for configuring the sink.
     *
     * @param <T> the type of records to write
     * @return a new builder instance
     */
    public static <T> IggySinkBuilder<T> builder() {
        return new IggySinkBuilder<>();
    }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) throws IOException {
        IggyTcpClient tcpClient = createTcpClient();
        try {
            refuseShadowStream(tcpClient);
        } catch (RuntimeException e) {
            try {
                tcpClient.close();
            } catch (RuntimeException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
        return new IggySinkWriter<>(
                tcpClient, streamId, topicId, serializer, batchSize, flushInterval, partitioningStrategy);
    }

    private void refuseShadowStream(IggyTcpClient tcpClient) {
        Optional<String> shadowOrigin;
        try {
            shadowOrigin = tcpClient
                    .streams()
                    .getStream(IggySinkWriter.parseStreamId(streamId))
                    .flatMap(StreamDetails::shadowOrigin);
        } catch (RuntimeException e) {
            // A user that may send to the stream need not be allowed to read it.
            log.warn("Could not read stream {} to check that it is not a shadow stream: {}", streamId, e.getMessage());
            return;
        }
        if (shadowOrigin.isPresent()) {
            throw new ConnectorException(
                    "Stream " + streamId + " is the shadow stream of origin " + shadowOrigin.get()
                            + ", which takes no writes. Write to the geo topic in the cluster of " + shadowOrigin.get()
                            + " instead.",
                    ConnectorException.ErrorCode.CONFIGURATION_ERROR,
                    false);
        }
    }

    /**
     * Creates a TCP Iggy client based on connection configuration, connected and logged in.
     *
     * @return configured TCP Iggy client
     */
    protected IggyTcpClient createTcpClient() {
        try {
            TcpEndpoint endpoint = TcpEndpoint.parse(connectionConfig.getServerAddress());

            return IggyTcpClient.builder()
                    .host(endpoint.host())
                    .port(endpoint.port())
                    .credentials(connectionConfig.getUsername(), connectionConfig.getPassword())
                    .connectionTimeout(connectionConfig.getConnectionTimeout())
                    .requestTimeout(connectionConfig.getRequestTimeout())
                    .retryPolicy(RetryPolicy.fixedDelay(
                            connectionConfig.getMaxRetries(), connectionConfig.getRetryBackoff()))
                    .tls(connectionConfig.isEnableTls())
                    .buildAndLogin();
        } catch (RuntimeException e) {
            throw new RuntimeException("Failed to create TCP Iggy client", e);
        }
    }

    /**
     * Gets the connection configuration.
     *
     * @return connection configuration
     */
    public IggyConnectionConfig getConnectionConfig() {
        return connectionConfig;
    }

    /**
     * Gets the stream identifier.
     *
     * @return stream ID
     */
    public String getStreamId() {
        return streamId;
    }

    /**
     * Gets the topic identifier.
     *
     * @return topic ID
     */
    public String getTopicId() {
        return topicId;
    }

    /**
     * Gets the serialization schema.
     *
     * @return serializer
     */
    public SerializationSchema<T> getSerializer() {
        return serializer;
    }

    /**
     * Gets the batch size.
     *
     * @return batch size
     */
    public int getBatchSize() {
        return batchSize;
    }

    /**
     * Gets the flush interval.
     *
     * @return flush interval
     */
    public Duration getFlushInterval() {
        return flushInterval;
    }

    /**
     * Gets the partitioning strategy.
     *
     * @return partitioning strategy
     */
    public IggySinkWriter.PartitioningStrategy getPartitioningStrategy() {
        return partitioningStrategy;
    }
}
