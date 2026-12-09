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

package org.apache.iggy.connector.flink.e2e;

import org.apache.iggy.client.blocking.IggyBaseClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Reads every message of a topic from the start, as a plain consumer that stores no offset, and keeps what it read.
 * Each call reads what arrived since the last one.
 */
final class TopicReader {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final long BATCH = 1000;
    // A consumer id of its own, so the reads touch no offset of the jobs under test.
    private static final Consumer READER = Consumer.of(424_242L);

    private final IggyBaseClient client;
    private final String stream;
    private final String topic;
    private final long[] nextOffsets;
    private final List<Row> rows = new ArrayList<>();

    TopicReader(IggyBaseClient client, String stream, String topic, int partitions) {
        this.client = client;
        this.stream = stream;
        this.topic = topic;
        this.nextOffsets = new long[partitions];
    }

    /** Reads what arrived since the last call and returns every row read so far. */
    synchronized List<Row> read() {
        for (int partition = 0; partition < nextOffsets.length; partition++) {
            while (true) {
                PolledMessages polled;
                try {
                    polled = client.messages()
                            .pollMessages(
                                    StreamId.of(stream),
                                    TopicId.of(topic),
                                    Optional.of((long) partition),
                                    READER,
                                    PollingStrategy.offset(BigInteger.valueOf(nextOffsets[partition])),
                                    BATCH,
                                    false);
                } catch (IggyServerException e) {
                    // A geo or shadow topic answers plain consumers so until the peer's positions arrived.
                    if (e.getErrorCode() == IggyErrorCode.TRANSIENT_NOT_ACCEPTED) {
                        break;
                    }
                    throw e;
                }
                if (polled.messages().isEmpty()) {
                    break;
                }
                for (Message message : polled.messages()) {
                    long offset = message.header().offset().longValueExact();
                    rows.add(Row.parse(partition, offset, new String(message.payload(), StandardCharsets.UTF_8)));
                    nextOffsets[partition] = offset + 1;
                }
            }
        }
        return Collections.unmodifiableList(new ArrayList<>(rows));
    }

    /**
     * A message: the id, origin and sequence that the producer wrote, the origin and source position that a job
     * added, and where this reader found it.
     *
     * @param id the message id of the producer
     * @param dc the datacenter that the producer wrote to
     * @param seq the producer's sequence number
     * @param origin the origin that the job read, or {@code null}
     * @param sourcePartition the partition that the job read the message from, or -1
     * @param sourceOffset the offset that the job read the message from, or -1
     * @param partition the partition of this topic that holds the row
     * @param offset the offset of this topic that holds the row
     * @param json the row as it was written
     */
    record Row(
            String id,
            String dc,
            long seq,
            String origin,
            int sourcePartition,
            long sourceOffset,
            int partition,
            long offset,
            String json) {

        static Row parse(int partition, long offset, String json) {
            JsonNode node = JSON.readTree(json);
            return new Row(
                    text(node, "id"),
                    text(node, "dc"),
                    node.path("seq").asLong(-1),
                    text(node, "origin"),
                    node.path("src_partition").asInt(-1),
                    node.path("src_offset").asLong(-1),
                    partition,
                    offset,
                    json);
        }

        private static String text(JsonNode node, String field) {
            JsonNode value = node.get(field);
            return value == null || value.isNull() ? null : value.asString();
        }
    }
}
