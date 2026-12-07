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

package org.apache.iggy.connector.serialization;

import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderValue;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Metadata about a record from Iggy.
 * Contains information like offset, partition, timestamp that may be
 * useful during deserialization.
 *
 * <p>A record of a shadow topic carries its origin: the datacenter that wrote it, as the {@code shadow_origin} of the
 * shadow stream names it. A record of a topic of this cluster has no origin.
 *
 * <p>A record that a source polled also carries the time the message was appended to the log and the message's user
 * headers.
 */
public final class RecordMetadata implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final RecordMetadata EMPTY = new RecordMetadata(null, null, null, null, null, null, Map.of());

    private final String streamId;
    private final String topicId;
    private final Integer partitionId;
    private final Long offset;
    private final String origin;
    private final Long timestampMicros;
    private Map<String, byte[]> headers;

    // Most deserializers read no header, so a polled message's headers are converted only when getHeaders() asks for
    // them.
    private transient Map<HeaderKey, HeaderValue> userHeaders;

    private RecordMetadata(
            String streamId,
            String topicId,
            Integer partitionId,
            Long offset,
            String origin,
            Long timestampMicros,
            Map<String, byte[]> headers) {
        this.streamId = streamId;
        this.topicId = topicId;
        this.partitionId = partitionId;
        this.offset = offset;
        this.origin = origin;
        this.timestampMicros = timestampMicros;
        this.headers = headers;
    }

    public static RecordMetadata empty() {
        return EMPTY;
    }

    public static RecordMetadata of(String streamId, String topicId, Integer partitionId, Long offset) {
        return new RecordMetadata(streamId, topicId, partitionId, offset, null, null, Map.of());
    }

    public static RecordMetadata of(
            String streamId, String topicId, Integer partitionId, Long offset, Optional<String> origin) {
        return new RecordMetadata(streamId, topicId, partitionId, offset, origin.orElse(null), null, Map.of());
    }

    /**
     * The metadata of a polled message.
     *
     * @param streamId the stream the message was read from
     * @param topicId the topic the message was read from
     * @param partitionId the partition the message was read from
     * @param offset the offset of the message
     * @param origin the origin of a message of a shadow topic, empty for a topic of this cluster
     * @param timestampMicros the time the message was appended to the log, in microseconds since the epoch
     * @param headers the user headers of the message, each value in the bytes that Iggy stores for it
     * @return the metadata
     */
    public static RecordMetadata of(
            String streamId,
            String topicId,
            Integer partitionId,
            Long offset,
            Optional<String> origin,
            long timestampMicros,
            Map<String, byte[]> headers) {
        return new RecordMetadata(
                streamId,
                topicId,
                partitionId,
                offset,
                origin.orElse(null),
                timestampMicros,
                Map.copyOf(Objects.requireNonNull(headers, "headers")));
    }

    /**
     * The metadata of a message that a source polled, with the message's user headers as Iggy returned them.
     *
     * @param streamId the stream the message was read from
     * @param topicId the topic the message was read from
     * @param partitionId the partition the message was read from
     * @param offset the offset of the message
     * @param origin the origin of a message of a shadow topic, empty for a topic of this cluster
     * @param timestampMicros the time the message was appended to the log, in microseconds since the epoch
     * @param userHeaders the user headers of the message, which the metadata reads and does not change
     * @return the metadata
     */
    public static RecordMetadata ofPolled(
            String streamId,
            String topicId,
            Integer partitionId,
            Long offset,
            Optional<String> origin,
            long timestampMicros,
            Map<HeaderKey, HeaderValue> userHeaders) {
        if (userHeaders == null || userHeaders.isEmpty()) {
            return new RecordMetadata(
                    streamId, topicId, partitionId, offset, origin.orElse(null), timestampMicros, Map.of());
        }
        RecordMetadata metadata =
                new RecordMetadata(streamId, topicId, partitionId, offset, origin.orElse(null), timestampMicros, null);
        metadata.userHeaders = userHeaders;
        return metadata;
    }

    public String getStreamId() {
        return streamId;
    }

    public String getTopicId() {
        return topicId;
    }

    public Integer getPartitionId() {
        return partitionId;
    }

    public Long getOffset() {
        return offset;
    }

    /**
     * The origin of a record of a shadow topic, empty for a record of a topic of this cluster.
     *
     * @return the origin
     */
    public Optional<String> getOrigin() {
        return Optional.ofNullable(origin);
    }

    /**
     * The time the message was appended to the log, in microseconds since the epoch, or null when the metadata was
     * not made from a polled message.
     *
     * @return the append time
     */
    public Long getTimestampMicros() {
        return timestampMicros;
    }

    /**
     * The user headers of the message by key. A value holds the bytes that Iggy stores for it, whatever its kind: the
     * UTF-8 bytes of a string, the little-endian bytes of a number.
     *
     * @return the headers, empty when the message has none
     */
    public Map<String, byte[]> getHeaders() {
        if (headers == null) {
            Map<String, byte[]> converted = new HashMap<>(userHeaders.size() * 2);
            userHeaders.forEach((key, value) -> converted.put(key.toString(), value.value()));
            headers = Collections.unmodifiableMap(converted);
            userHeaders = null;
        }
        return headers;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        RecordMetadata that = (RecordMetadata) o;
        return Objects.equals(streamId, that.streamId)
                && Objects.equals(topicId, that.topicId)
                && Objects.equals(partitionId, that.partitionId)
                && Objects.equals(offset, that.offset)
                && Objects.equals(origin, that.origin)
                && Objects.equals(timestampMicros, that.timestampMicros)
                && headersEqual(getHeaders(), that.getHeaders());
    }

    @Override
    public int hashCode() {
        int headersHash = 0;
        for (Map.Entry<String, byte[]> header : getHeaders().entrySet()) {
            headersHash += header.getKey().hashCode() ^ Arrays.hashCode(header.getValue());
        }
        return Objects.hash(streamId, topicId, partitionId, offset, origin, timestampMicros, headersHash);
    }

    @Override
    public String toString() {
        return "RecordMetadata{"
                + "streamId='" + streamId + '\''
                + ", topicId='" + topicId + '\''
                + ", partitionId=" + partitionId
                + ", offset=" + offset
                + (origin == null ? "" : ", origin='" + origin + '\'')
                + (timestampMicros == null ? "" : ", timestampMicros=" + timestampMicros)
                + (getHeaders().isEmpty() ? "" : ", headers=" + getHeaders().keySet())
                + '}';
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
        getHeaders();
        out.defaultWriteObject();
    }

    private static boolean headersEqual(Map<String, byte[]> left, Map<String, byte[]> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (Map.Entry<String, byte[]> header : left.entrySet()) {
            if (!Arrays.equals(header.getValue(), right.get(header.getKey()))) {
                return false;
            }
        }
        return true;
    }
}
