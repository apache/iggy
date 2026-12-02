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

import org.apache.flink.api.connector.source.SourceSplit;

import java.io.Serializable;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * One partition of an Iggy topic as a Flink source split, with the offset of the next message to emit.
 *
 * <p>A split without an offset starts where the consumer group stored its offset for the partition. A split read from
 * a checkpoint starts at the offset that the checkpoint holds, so the messages polled after that checkpoint are read
 * again.
 */
public final class IggySourceSplit implements SourceSplit, Serializable {

    private static final long serialVersionUID = 2L;
    private static final long GROUP_OFFSET = -1L;

    private final String streamId;
    private final String topicId;
    private final int partitionId;
    private final long nextOffset;

    private IggySourceSplit(String streamId, String topicId, int partitionId, long nextOffset) {
        if (streamId == null || streamId.isEmpty()) {
            throw new IllegalArgumentException("streamId cannot be null or empty");
        }
        if (topicId == null || topicId.isEmpty()) {
            throw new IllegalArgumentException("topicId cannot be null or empty");
        }
        if (partitionId < 0) {
            throw new IllegalArgumentException("partitionId must be >= 0");
        }
        if (nextOffset < GROUP_OFFSET) {
            throw new IllegalArgumentException("nextOffset must be >= 0");
        }
        this.streamId = streamId;
        this.topicId = topicId;
        this.partitionId = partitionId;
        this.nextOffset = nextOffset;
    }

    /**
     * Creates a split that starts where the consumer group stored its offset, or at the first message of the
     * partition when the group stored none.
     *
     * @param streamId the stream identifier
     * @param topicId the topic identifier
     * @param partitionId the partition ID
     * @return a new source split
     */
    public static IggySourceSplit fromGroupOffset(String streamId, String topicId, int partitionId) {
        return new IggySourceSplit(streamId, topicId, partitionId, GROUP_OFFSET);
    }

    /**
     * Creates a split that starts at {@code nextOffset}.
     *
     * @param streamId the stream identifier
     * @param topicId the topic identifier
     * @param partitionId the partition ID
     * @param nextOffset the offset of the next message to emit
     * @return a new source split
     */
    public static IggySourceSplit atOffset(String streamId, String topicId, int partitionId, long nextOffset) {
        if (nextOffset < 0) {
            throw new IllegalArgumentException("nextOffset must be >= 0");
        }
        return new IggySourceSplit(streamId, topicId, partitionId, nextOffset);
    }

    @Override
    public String splitId() {
        return String.format("%s-%s-%d", streamId, topicId, partitionId);
    }

    /**
     * Creates a copy of this split that starts at {@code offset}.
     *
     * @param offset the offset of the next message to emit
     * @return a new split
     */
    public IggySourceSplit withNextOffset(long offset) {
        return atOffset(streamId, topicId, partitionId, offset);
    }

    public String getStreamId() {
        return streamId;
    }

    public String getTopicId() {
        return topicId;
    }

    public int getPartitionId() {
        return partitionId;
    }

    /**
     * The offset of the next message to emit, or empty when the split starts where the consumer group stored its
     * offset.
     *
     * @return the next offset
     */
    public OptionalLong getNextOffset() {
        return nextOffset == GROUP_OFFSET ? OptionalLong.empty() : OptionalLong.of(nextOffset);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        IggySourceSplit that = (IggySourceSplit) o;
        return partitionId == that.partitionId
                && nextOffset == that.nextOffset
                && Objects.equals(streamId, that.streamId)
                && Objects.equals(topicId, that.topicId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(streamId, topicId, partitionId, nextOffset);
    }

    @Override
    public String toString() {
        return "IggySourceSplit{"
                + "streamId='" + streamId + '\''
                + ", topicId='" + topicId + '\''
                + ", partitionId=" + partitionId
                + ", nextOffset=" + (nextOffset == GROUP_OFFSET ? "group" : nextOffset)
                + '}';
    }
}
