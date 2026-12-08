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

import org.apache.iggy.connector.config.IggyConnectionConfig;
import org.apache.iggy.connector.flink.sink.IggySinkWriter;

import javax.annotation.Nullable;
import java.io.Serializable;
import java.time.Duration;

/**
 * The validated options of an Iggy table sink, apart from its format.
 *
 * @param connectionConfig the connection to the server
 * @param stream the stream, by name or numeric id
 * @param topic the topic, by name or numeric id
 * @param batchSize how many rows to buffer before sending them
 * @param flushInterval how old the buffer may get before the next row sends it
 * @param partitioningStrategy how to choose the partition of a message
 * @param partitionId the partition of every message with {@code PARTITION_ID}, null otherwise
 * @param parallelism the parallelism of the sink, or null for the parallelism of its input
 */
record SinkSettings(
        IggyConnectionConfig connectionConfig,
        String stream,
        String topic,
        int batchSize,
        Duration flushInterval,
        IggySinkWriter.PartitioningStrategy partitioningStrategy,
        @Nullable Integer partitionId,
        @Nullable Integer parallelism)
        implements Serializable {}
