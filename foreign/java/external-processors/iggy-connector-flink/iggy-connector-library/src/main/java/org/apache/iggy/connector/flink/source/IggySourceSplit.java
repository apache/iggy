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
import org.apache.iggy.partition.PartitionContext;

import javax.annotation.Nullable;
import java.io.Serializable;
import java.math.BigInteger;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * One partition of an Iggy topic as a Flink source split, with the offset of the next message to emit.
 *
 * <p>A split is named by its stream, topic and partition. A split of a shadow topic is a split of the topic of the
 * shadow stream, and carries the origin of that stream for the records it emits.
 *
 * <p>A split without an offset starts where the consumer group stored its offset for the partition. A split read from
 * a checkpoint starts at the offset that the checkpoint holds, so the messages polled after that checkpoint are read
 * again. Its offset is one of the log of the cluster that the split names: a stream and topic of the same names in
 * another cluster hold another log, so there the split starts where the consumer group stored its offset. A partition
 * that was deleted and recreated holds another log too, so a split also records the partition context that its offset
 * was polled under, and a poll or store under that context fails once the partition was recreated.
 */
public final class IggySourceSplit implements SourceSplit, Serializable {

    private static final long serialVersionUID = 5L;
    private static final long GROUP_OFFSET = -1L;

    private final String streamId;
    private final String topicId;
    private final int partitionId;
    private final long nextOffset;
    private final String splitId;

    @Nullable private final String origin;

    @Nullable private final String cluster;

    @Nullable private final StoredContext context;

    @SuppressWarnings("checkstyle:ParameterNumber")
    private IggySourceSplit(
            String streamId,
            String topicId,
            int partitionId,
            long nextOffset,
            @Nullable String origin,
            @Nullable String cluster,
            @Nullable PartitionContext context) {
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
        this.origin = origin;
        this.cluster = cluster;
        this.context = context == null ? null : StoredContext.of(context);
        this.splitId = streamId + "-" + topicId + "-" + partitionId;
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
        return new IggySourceSplit(streamId, topicId, partitionId, GROUP_OFFSET, null, null, null);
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
        return new IggySourceSplit(streamId, topicId, partitionId, nextOffset, null, null, null);
    }

    @Override
    public String splitId() {
        return splitId;
    }

    /**
     * Creates a copy of this split that starts at {@code offset}.
     *
     * @param offset the offset of the next message to emit
     * @return a new split
     */
    public IggySourceSplit withNextOffset(long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException("nextOffset must be >= 0");
        }
        return new IggySourceSplit(
                streamId,
                topicId,
                partitionId,
                offset,
                origin,
                cluster,
                getContext().orElse(null));
    }

    /**
     * Creates a copy of this split that starts where the consumer group stored its offset.
     *
     * @return a new split
     */
    public IggySourceSplit withGroupOffset() {
        return new IggySourceSplit(streamId, topicId, partitionId, GROUP_OFFSET, origin, null, null);
    }

    /**
     * Creates a copy of this split that reads a shadow topic of {@code origin}.
     *
     * @param origin the {@code shadow_origin} of the split's stream
     * @return a new split
     */
    public IggySourceSplit withOrigin(String origin) {
        return new IggySourceSplit(
                streamId,
                topicId,
                partitionId,
                nextOffset,
                Objects.requireNonNull(origin, "origin"),
                cluster,
                getContext().orElse(null));
    }

    /**
     * Creates a copy of this split whose offset is one of the log of {@code cluster}.
     *
     * @param cluster the name of the cluster, as the server reports it in its cluster metadata
     * @return a new split
     */
    public IggySourceSplit withCluster(String cluster) {
        return new IggySourceSplit(
                streamId,
                topicId,
                partitionId,
                nextOffset,
                origin,
                Objects.requireNonNull(cluster, "cluster"),
                getContext().orElse(null));
    }

    /**
     * Creates a copy of this split whose offset was polled under {@code context}.
     *
     * @param context the partition context of the poll that the offset came from
     * @return a new split
     */
    public IggySourceSplit withContext(PartitionContext context) {
        return new IggySourceSplit(
                streamId,
                topicId,
                partitionId,
                nextOffset,
                origin,
                cluster,
                Objects.requireNonNull(context, "context"));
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

    /**
     * The origin of a split of a shadow topic: the datacenter that wrote its messages. Empty for a topic of this
     * cluster.
     *
     * @return the origin
     */
    public Optional<String> getOrigin() {
        return Optional.ofNullable(origin);
    }

    /**
     * The cluster whose log the offset of the split belongs to. Empty for a split without an offset, and for one that a
     * version of the connector that recorded no cluster checkpointed.
     *
     * @return the cluster
     */
    public Optional<String> getCluster() {
        return Optional.ofNullable(cluster);
    }

    /**
     * The partition context that the offset of the split was polled under. Empty for a split without an offset, and
     * for one that a version of the connector that recorded no context checkpointed.
     *
     * @return the partition context
     */
    public Optional<PartitionContext> getContext() {
        return Optional.ofNullable(context).map(StoredContext::toPartitionContext);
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
                && Objects.equals(topicId, that.topicId)
                && Objects.equals(origin, that.origin)
                && Objects.equals(cluster, that.cluster)
                && Objects.equals(context, that.context);
    }

    @Override
    public int hashCode() {
        return Objects.hash(streamId, topicId, partitionId, nextOffset, origin, cluster, context);
    }

    @Override
    public String toString() {
        return "IggySourceSplit{"
                + "streamId='" + streamId + '\''
                + ", topicId='" + topicId + '\''
                + ", partitionId=" + partitionId
                + ", nextOffset=" + (nextOffset == GROUP_OFFSET ? "group" : nextOffset)
                + (origin == null ? "" : ", origin='" + origin + '\'')
                + (cluster == null ? "" : ", cluster='" + cluster + '\'')
                + (context == null ? "" : ", context=" + context.toPartitionContext())
                + '}';
    }

    /** A partition context as unsigned 64-bit values, since {@link PartitionContext} is not serializable. */
    private record StoredContext(long incarnation, long ownerGeneration, long metadataOp) implements Serializable {

        static StoredContext of(PartitionContext context) {
            return new StoredContext(
                    context.incarnation().longValue(),
                    context.ownerGeneration().longValue(),
                    context.metadataOp().longValue());
        }

        PartitionContext toPartitionContext() {
            return new PartitionContext(unsigned(incarnation), unsigned(ownerGeneration), unsigned(metadataOp));
        }

        private static BigInteger unsigned(long value) {
            return new BigInteger(Long.toUnsignedString(value));
        }
    }
}
