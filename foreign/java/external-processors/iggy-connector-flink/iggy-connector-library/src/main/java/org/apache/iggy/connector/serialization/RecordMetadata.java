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
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;

import java.io.Serializable;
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
    private static final Header[] NO_HEADERS = new Header[0];
    private static final RecordMetadata EMPTY = new RecordMetadata(null, null, null, null, null, null, NO_HEADERS);

    private final String streamId;
    private final String topicId;
    private final Integer partitionId;
    private final Long offset;
    private final String origin;
    private final Long timestampMicros;

    // Kryo writes only the fields that are not transient and Java serialization reads null for a field that an older
    // version of this class did not have, so the headers live in this array, which both write, and a null reads as
    // no headers.
    private final Header[] headers;

    private transient Map<HeaderKey, HeaderValue> headerMap;

    private RecordMetadata(
            String streamId,
            String topicId,
            Integer partitionId,
            Long offset,
            String origin,
            Long timestampMicros,
            Header[] headers) {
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
        return new RecordMetadata(streamId, topicId, partitionId, offset, null, null, NO_HEADERS);
    }

    public static RecordMetadata of(
            String streamId, String topicId, Integer partitionId, Long offset, Optional<String> origin) {
        return new RecordMetadata(streamId, topicId, partitionId, offset, origin.orElse(null), null, NO_HEADERS);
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
     * @param headers the user headers of the message
     * @return the metadata
     */
    public static RecordMetadata of(
            String streamId,
            String topicId,
            Integer partitionId,
            Long offset,
            Optional<String> origin,
            long timestampMicros,
            Map<HeaderKey, HeaderValue> headers) {
        return ofPolled(
                streamId,
                topicId,
                partitionId,
                offset,
                origin,
                timestampMicros,
                Objects.requireNonNull(headers, "headers"));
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
     * @param userHeaders the user headers of the message, null for none, which the metadata reads and does not change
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
                    streamId, topicId, partitionId, offset, origin.orElse(null), timestampMicros, NO_HEADERS);
        }
        Header[] headers = new Header[userHeaders.size()];
        int index = 0;
        for (Map.Entry<HeaderKey, HeaderValue> header : userHeaders.entrySet()) {
            headers[index++] = new Header(header.getKey(), header.getValue());
        }
        RecordMetadata metadata = new RecordMetadata(
                streamId, topicId, partitionId, offset, origin.orElse(null), timestampMicros, headers);
        metadata.headerMap = Collections.unmodifiableMap(userHeaders);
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
     * The user headers of the message, as Iggy stores them: a key and a value each keep their kind and their bytes, so
     * a string key {@code "A"} and a uint8 key {@code 65} are two headers.
     *
     * @return the headers, empty when the message has none
     */
    public Map<HeaderKey, HeaderValue> getHeaders() {
        if (headerMap == null) {
            Header[] stored = headers == null ? NO_HEADERS : headers;
            Map<HeaderKey, HeaderValue> converted = new HashMap<>(stored.length * 2);
            for (Header header : stored) {
                converted.put(
                        new HeaderKey(header.keyKind, header.key), new HeaderValue(header.valueKind, header.value));
            }
            headerMap = Collections.unmodifiableMap(converted);
        }
        return headerMap;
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
                && getHeaders().equals(that.getHeaders());
    }

    @Override
    public int hashCode() {
        return Objects.hash(streamId, topicId, partitionId, offset, origin, timestampMicros, getHeaders());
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

    /**
     * A user header in plain fields, which Java serialization and Kryo both write: the SDK's records are not
     * Serializable.
     */
    private static final class Header implements Serializable {

        private static final long serialVersionUID = 1L;

        private final HeaderKind keyKind;
        private final byte[] key;
        private final HeaderKind valueKind;
        private final byte[] value;

        private Header(HeaderKey key, HeaderValue value) {
            this.keyKind = key.kind();
            this.key = key.value();
            this.valueKind = value.kind();
            this.value = value.value();
        }
    }
}
