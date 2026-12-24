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

package org.apache.iggy.client.blocking.tcp;

import org.apache.iggy.client.blocking.PartitionsClient;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;

final class PartitionsTcpClient implements PartitionsClient {

    private final org.apache.iggy.client.async.PartitionsClient delegate;

    PartitionsTcpClient(org.apache.iggy.client.async.PartitionsClient delegate) {
        this.delegate = delegate;
    }

    @Override
    public void createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
        FutureUtil.resolve(delegate.createPartitions(streamId, topicId, partitionsCount));
    }

    @Override
    public void deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
        FutureUtil.resolve(delegate.deletePartitions(streamId, topicId, partitionsCount));
    }

    @Override
    public void deleteSegments(StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount) {
        FutureUtil.resolve(delegate.deleteSegments(streamId, topicId, partitionId, segmentsCount));
    }

    @Override
    public Page<Partition> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query) {
        return FutureUtil.resolve(delegate.getPartitionsPage(streamId, topicId, query));
    }
}
