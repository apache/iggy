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

import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.connector.config.IggyConnectionConfig;

import javax.annotation.Nullable;
import java.io.Serializable;
import java.time.Duration;
import java.util.Optional;

/**
 * The validated options of an Iggy table source, apart from its format.
 *
 * @param connectionConfig the connection to the server
 * @param stream the stream, by name or numeric id
 * @param topic the topic, by name or numeric id
 * @param consumerGroup the consumer group that the source reads as
 * @param pollBatchSize how many messages to poll from a partition at once
 * @param geoSources the topics of a geo topic to read, or null to read the topic alone
 * @param discoveryInterval how often to look for shadow topics, with geo sources
 */
record ScanSettings(
        IggyConnectionConfig connectionConfig,
        String stream,
        String topic,
        String consumerGroup,
        long pollBatchSize,
        @Nullable GeoSources geoSources,
        Duration discoveryInterval)
        implements Serializable {

    Optional<GeoSources> shadows() {
        return Optional.ofNullable(geoSources);
    }
}
