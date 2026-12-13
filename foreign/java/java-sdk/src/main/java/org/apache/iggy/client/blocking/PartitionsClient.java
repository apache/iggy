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

    default void deleteSegments(Long streamId, Long topicId, Long partitionId, Long segmentsCount) {
        deleteSegments(StreamId.of(streamId), TopicId.of(topicId), partitionId, segmentsCount);
    }

    /**
     * Deletes the oldest {@code segmentsCount} sealed segments of a partition. The active segment and its messages stay.
     *
     * <p>Over HTTP, a stream or topic name that the server would read as a numeric id is refused before sending. A
     * delete whose answer is lost or times out on the server is not resent, because the resend would delete the next
     * sealed segments. It fails with error 57 (transient not committed), and the delete can still take effect later.
     */
    void deleteSegments(StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount);

    /** Gets one page of partitions. A query that breaks the page rules fails with an invalid command error. */
    Page<Partition> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query);
}
