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

package org.apache.iggy.client.async.reader;

import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyValidationException;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import static org.apache.iggy.client.async.reader.IggyGeoConsumer.MAX_REFUSAL_BACKOFF_STEPS;
import static org.apache.iggy.client.async.reader.IggyGeoConsumer.refusal;

/**
 * Builds an {@link IggyGeoConsumer}. Get one from the builder of a consumer group's reader with
 * {@link PartitionReaderBuilder#withShadows()}: the options set there apply to the reader of each topic that the geo
 * consumer reads.
 */
public final class IggyGeoConsumerBuilder {
    /** How often the consumer lists the streams for shadow topics unless the builder sets another interval. */
    public static final Duration DEFAULT_DISCOVERY_INTERVAL = Duration.ofSeconds(5);

    private final PartitionReaderBuilder reader;
    private GeoSources sources = GeoSources.BOTH;
    private Duration discoveryInterval = DEFAULT_DISCOVERY_INTERVAL;

    IggyGeoConsumerBuilder(PartitionReaderBuilder reader) {
        this.reader = reader;
    }

    /** The topics that the consumer reads: the topic in this cluster, its shadow topics, or both. Default both. */
    public IggyGeoConsumerBuilder sources(GeoSources sources) {
        this.sources = Objects.requireNonNull(sources, "sources");
        return this;
    }

    /** How often the consumer looks for shadow topics that appeared or went away. Default 5 s. */
    public IggyGeoConsumerBuilder discoveryInterval(Duration interval) {
        this.discoveryInterval = Objects.requireNonNull(interval, "interval");
        return this;
    }

    /**
     * Starts the consumer. When it reads the topic in this cluster, it looks up the stream and the topic, checks that
     * the topic is a geo topic in a stream that is not a shadow stream, and only then joins its group. It lists the
     * streams and starts a reader for each shadow topic, without waiting for those to join their groups: each shadow
     * topic is read from the moment its reader joins. A shadow topic that fails to open does not fail the build: its
     * error comes from {@link IggyGeoConsumer#next()}, and the consumer tries it again later.
     *
     * @return the consumer, or a future that fails with {@link IggyErrorCode#INVALID_CONFIGURATION} for a topic that is
     *         not a geo topic and for a shadow stream when it reads the topic in this cluster, with the error of a lookup
     *         of the stream or the topic, or with the error of the join of the topic in this cluster
     * @throws IggyValidationException with {@link IggyErrorCode#INVALID_CONFIGURATION} for a standalone consumer, a
     *                                 group named by its id and a discovery interval too long to schedule, with
     *                                 {@link IggyErrorCode#FEATURE_UNAVAILABLE} for a transport that cannot list the
     *                                 streams and open other topics, and the refusals of
     *                                 {@link PartitionReaderBuilder#build()}, before anything is sent
     * @throws IggyInvalidArgumentException for a discovery interval that is not positive, and the refusals of
     *                                      {@link PartitionReaderBuilder#build()}
     */
    public CompletableFuture<IggyGeoConsumer> build() {
        ReaderTransport transport = reader.transport();
        if (!transport.group()) {
            throw refusal(
                    IggyErrorCode.INVALID_CONFIGURATION, "Only a consumer group reads a geo topic with its shadows");
        }
        reader.validate();
        if (discoveryInterval.isNegative() || discoveryInterval.isZero()) {
            throw new IggyInvalidArgumentException("A geo consumer needs a positive discovery interval");
        }
        try {
            discoveryInterval.multipliedBy(1L << MAX_REFUSAL_BACKOFF_STEPS).toNanos();
        } catch (ArithmeticException tooLong) {
            throw refusal(
                    IggyErrorCode.INVALID_CONFIGURATION,
                    "The discovery interval " + discoveryInterval + " is too long to schedule");
        }
        TopicDirectory directory = transport
                .directory()
                .orElseThrow(() -> refusal(
                        IggyErrorCode.FEATURE_UNAVAILABLE,
                        "This transport cannot list the streams and open the shadow topics"));
        String group = directory.consumer().id().getName();
        if (group == null) {
            throw refusal(
                    IggyErrorCode.INVALID_CONFIGURATION,
                    "A geo consumer joins a group of the same name on each topic, so its group needs a name");
        }
        return new IggyGeoConsumer(
                        group,
                        directory.stream(),
                        directory.topic(),
                        sources,
                        discoveryInterval,
                        new ClientCatalog(reader.copyFor(transport), directory))
                .start();
    }
}
