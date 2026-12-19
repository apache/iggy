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

package org.apache.iggy.client.blocking;

import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;

public interface PartitionsClient {

    default void createPartitions(Long streamId, Long topicId, Long partitionsCount) {
        createPartitions(StreamId.of(streamId), TopicId.of(topicId), partitionsCount);
    }

    void createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount);

    default void deletePartitions(Long streamId, Long topicId, Long partitionsCount) {
        deletePartitions(StreamId.of(streamId), TopicId.of(topicId), partitionsCount);
    }

    void deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount);

    /**
     * Requests deletion by numeric ID. Success confirms the metadata commit. Replicas can remove segments later.
     * See {@link #deleteSegments(StreamId, TopicId, Long, Long)} for HTTP retry and offset rules.
     */
    default void deleteSegments(Long streamId, Long topicId, Long partitionId, Long segmentsCount) {
        deleteSegments(StreamId.of(streamId), TopicId.of(topicId), partitionId, segmentsCount);
    }

    /**
     * Requests deletion of up to {@code segmentsCount} of the oldest sealed segments. Requires the same
     * permission as {@code updateTopic}. Success confirms the metadata commit. Replicas can remove segments
     * later as consumers advance. External group offsets do not protect messages from deletion.
     *
     * <p>HTTP rejects names that the server reads as numeric IDs. Do not retry after
     * {@code TRANSIENT_NOT_COMMITTED} (57). The first request can still take effect.
     */
    default void deleteSegments(StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount) {
        throw new IggyOperationNotSupportedException(
                "deleteSegments", getClass().getSimpleName());
    }

    /** Gets one page of partitions. A query that breaks the page rules fails with an invalid command error. */
    Page<Partition> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query);
}
