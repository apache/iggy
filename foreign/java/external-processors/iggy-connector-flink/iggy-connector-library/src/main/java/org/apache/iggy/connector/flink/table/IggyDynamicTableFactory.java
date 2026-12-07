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

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DeserializationFormatFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.SerializationFormatFactory;
import org.apache.flink.types.RowKind;
import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.config.TcpEndpoint;
import org.apache.iggy.connector.flink.sink.IggySinkWriter;

import javax.annotation.Nullable;
import java.time.Duration;
import java.util.Set;

import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.ADDRESS;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.CONNECTION_TIMEOUT;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.CONSUMER_GROUP;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.PASSWORD;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.REQUEST_TIMEOUT;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.RETRIES;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.RETRY_BACKOFF;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SCAN_POLL_BATCH_SIZE;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SHADOWS;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SHADOWS_DISCOVERY_INTERVAL;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SHADOWS_SOURCES;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SINK_BATCH_SIZE;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SINK_FLUSH_INTERVAL;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SINK_PARTITIONER;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.SINK_PARTITION_ID;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.STREAM;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.TLS;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.TOPIC;
import static org.apache.iggy.connector.flink.table.IggyConnectorOptions.USERNAME;

/**
 * The factory of the {@code 'connector' = 'iggy'} tables, for Flink SQL and the Table API.
 *
 * <p>The table reads a topic, or a geo topic with its shadow topics, as an unbounded, insert-only source, and writes
 * insert-only rows to a topic of this cluster. The format of the {@code 'format'} option decodes and encodes the
 * messages. See {@link IggyConnectorOptions} for the options.
 */
public class IggyDynamicTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    /** The value of the {@code 'connector'} option. */
    public static final String IDENTIFIER = "iggy";

    // A poll carries its count as a u32, and the encoder keeps only the low 32 bits of a larger one.
    private static final long MAX_POLL_BATCH_SIZE = 0xFFFF_FFFFL;

    @Nullable private final IggyClientFactory clientFactory;

    /** Creates the factory that Flink discovers. */
    public IggyDynamicTableFactory() {
        this(null);
    }

    IggyDynamicTableFactory(@Nullable IggyClientFactory clientFactory) {
        this.clientFactory = clientFactory;
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(ADDRESS, USERNAME, PASSWORD, STREAM, TOPIC, FactoryUtil.FORMAT);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(
                TLS,
                CONNECTION_TIMEOUT,
                REQUEST_TIMEOUT,
                RETRIES,
                RETRY_BACKOFF,
                CONSUMER_GROUP,
                SCAN_POLL_BATCH_SIZE,
                SHADOWS,
                SHADOWS_SOURCES,
                SHADOWS_DISCOVERY_INTERVAL,
                SINK_BATCH_SIZE,
                SINK_FLUSH_INTERVAL,
                SINK_PARTITIONER,
                SINK_PARTITION_ID,
                FactoryUtil.SINK_PARALLELISM);
    }

    @Override
    public Set<ConfigOption<?>> forwardOptions() {
        return Set.of(ADDRESS, USERNAME, PASSWORD, TLS, STREAM, TOPIC);
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        DecodingFormat<DeserializationSchema<RowData>> decodingFormat =
                helper.discoverDecodingFormat(DeserializationFormatFactory.class, FactoryUtil.FORMAT);
        helper.validate();
        if (!decodingFormat.getChangelogMode().containsOnly(RowKind.INSERT)) {
            throw new ValidationException("An Iggy table reads insert-only rows, and format '"
                    + helper.getOptions().get(FactoryUtil.FORMAT) + "' decodes a changelog.");
        }

        ReadableConfig options = helper.getOptions();
        return new IggyDynamicTableSource(
                scanSettings(options),
                decodingFormat,
                context.getPhysicalRowDataType(),
                context.getObjectIdentifier().asSummaryString(),
                clientFactory);
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        EncodingFormat<SerializationSchema<RowData>> encodingFormat =
                helper.discoverEncodingFormat(SerializationFormatFactory.class, FactoryUtil.FORMAT);
        helper.validate();
        if (!encodingFormat.getChangelogMode().containsOnly(RowKind.INSERT)) {
            throw new ValidationException("An Iggy table writes insert-only rows, and format '"
                    + helper.getOptions().get(FactoryUtil.FORMAT) + "' encodes a changelog.");
        }

        return new IggyDynamicTableSink(
                sinkSettings(helper.getOptions()),
                encodingFormat,
                context.getPhysicalRowDataType(),
                context.getObjectIdentifier().asSummaryString(),
                clientFactory);
    }

    private static ScanSettings scanSettings(ReadableConfig options) {
        String consumerGroup = options.getOptional(CONSUMER_GROUP)
                .filter(group -> !group.isBlank())
                .orElseThrow(() -> new ValidationException(
                        "Option '" + CONSUMER_GROUP.key() + "' is required to read an Iggy table."));
        long pollBatchSize = options.get(SCAN_POLL_BATCH_SIZE);
        if (pollBatchSize <= 0 || pollBatchSize > MAX_POLL_BATCH_SIZE) {
            throw new ValidationException("Option '" + SCAN_POLL_BATCH_SIZE.key() + "' must be between 1 and "
                    + MAX_POLL_BATCH_SIZE + ", got " + pollBatchSize + ".");
        }
        Duration discoveryInterval = options.get(SHADOWS_DISCOVERY_INTERVAL);
        GeoSources geoSources = null;
        if (options.get(SHADOWS)) {
            if (discoveryInterval.toMillis() <= 0) {
                throw new ValidationException("Option '" + SHADOWS_DISCOVERY_INTERVAL.key()
                        + "' must be at least 1 ms, got " + discoveryInterval + ".");
            }
            geoSources = options.get(SHADOWS_SOURCES).geoSources();
        } else if (options.getOptional(SHADOWS_SOURCES).isPresent()
                || options.getOptional(SHADOWS_DISCOVERY_INTERVAL).isPresent()) {
            throw new ValidationException("Options '" + SHADOWS_SOURCES.key() + "' and '"
                    + SHADOWS_DISCOVERY_INTERVAL.key() + "' apply only with '" + SHADOWS.key() + "' = 'true'.");
        }
        return new ScanSettings(
                connectionConfig(options),
                requireNotBlank(options, STREAM),
                requireNotBlank(options, TOPIC),
                consumerGroup,
                pollBatchSize,
                geoSources,
                discoveryInterval);
    }

    private static SinkSettings sinkSettings(ReadableConfig options) {
        int batchSize = options.get(SINK_BATCH_SIZE);
        if (batchSize <= 0) {
            throw new ValidationException(
                    "Option '" + SINK_BATCH_SIZE.key() + "' must be positive, got " + batchSize + ".");
        }
        Duration flushInterval = options.get(SINK_FLUSH_INTERVAL);
        if (flushInterval.isNegative()) {
            throw new ValidationException(
                    "Option '" + SINK_FLUSH_INTERVAL.key() + "' must not be negative, got " + flushInterval + ".");
        }
        Integer partitionId = options.getOptional(SINK_PARTITION_ID).orElse(null);
        IggySinkWriter.PartitioningStrategy partitioningStrategy;
        switch (options.get(SINK_PARTITIONER)) {
            case PARTITION_ID -> {
                if (partitionId == null || partitionId < 0) {
                    throw new ValidationException("Option '" + SINK_PARTITION_ID.key()
                            + "' must name a partition, from 0, with '" + SINK_PARTITIONER.key()
                            + "' = 'partition-id'.");
                }
                partitioningStrategy = IggySinkWriter.PartitioningStrategy.PARTITION_ID;
            }
            default -> {
                if (partitionId != null) {
                    throw new ValidationException("Option '" + SINK_PARTITION_ID.key() + "' applies only with '"
                            + SINK_PARTITIONER.key() + "' = 'partition-id'.");
                }
                partitioningStrategy = IggySinkWriter.PartitioningStrategy.BALANCED;
            }
        }
        return new SinkSettings(
                connectionConfig(options),
                requireNotBlank(options, STREAM),
                requireNotBlank(options, TOPIC),
                batchSize,
                flushInterval,
                partitioningStrategy,
                partitionId,
                options.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null));
    }

    static IggyConnectionConfig connectionConfig(ReadableConfig options) {
        String address = requireNotBlank(options, ADDRESS);
        try {
            TcpEndpoint.parse(address);
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Option '" + ADDRESS.key() + "' is not a TCP address: " + e.getMessage(), e);
        }
        int retries = options.get(RETRIES);
        if (retries < 0) {
            throw new ValidationException("Option '" + RETRIES.key() + "' must not be negative, got " + retries + ".");
        }
        return IggyConnectionConfig.builder()
                .serverAddress(address)
                .username(requireNotBlank(options, USERNAME))
                .password(options.get(PASSWORD))
                .enableTls(options.get(TLS))
                .connectionTimeout(options.get(CONNECTION_TIMEOUT))
                .requestTimeout(options.get(REQUEST_TIMEOUT))
                .maxRetries(retries)
                .retryBackoff(options.get(RETRY_BACKOFF))
                .build();
    }

    static String requireNotBlank(ReadableConfig options, ConfigOption<String> option) {
        String value = options.get(option);
        if (value == null || value.isBlank()) {
            throw new ValidationException("Option '" + option.key() + "' must not be blank.");
        }
        return value;
    }
}
