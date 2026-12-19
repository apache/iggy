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

package org.apache.iggy.client.blocking.http;

import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.iggy.client.PartitionArguments;
import org.apache.iggy.client.blocking.PartitionsClient;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import tools.jackson.core.type.TypeReference;

import java.util.function.Function;

class PartitionsHttpClient implements PartitionsClient {

    private static final String STREAMS = "/streams";
    private static final String TOPICS = "/topics";
    private static final String PARTITIONS = "/partitions";
    private final InternalHttpClient httpClient;
    private final SendContexts sendContexts;

    public PartitionsHttpClient(InternalHttpClient httpClient, SendContexts sendContexts) {
        this.httpClient = httpClient;
        this.sendContexts = sendContexts;
    }

    @Override
    public void createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
        var request = httpClient.preparePostRequest(
                STREAMS + "/" + streamId + TOPICS + "/" + topicId + PARTITIONS, new CreatePartitions(partitionsCount));
        httpClient.execute(request);
        sendContexts.clear();
    }

    @Override
    public void deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
        var request = httpClient.prepareDeleteRequest(
                STREAMS + "/" + streamId + TOPICS + "/" + topicId + PARTITIONS,
                new BasicNameValuePair("partitions_count", partitionsCount.toString()));
        httpClient.execute(request);
        sendContexts.clear();
    }

    @Override
    public void deleteSegments(StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount) {
        PartitionArguments.validateSegments(partitionId, segmentsCount);
        var request = httpClient.prepareDeleteRequest(
                STREAMS + "/" + PathSegment.encode(streamId, "Stream id") + TOPICS + "/"
                        + PathSegment.encode(topicId, "Topic id") + PARTITIONS + "/" + partitionId,
                new BasicNameValuePair("segments_count", segmentsCount.toString()));
        httpClient.executeUnrepeatable(request, InternalHttpClient.WriteRetry.NEVER);
    }

    @Override
    public Page<Partition> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query) {
        HttpPage<Partition> page = HttpPage.read(
                httpClient,
                STREAMS + "/" + streamId + TOPICS + "/" + topicId + PARTITIONS,
                new NamedPageQuery(query),
                new TypeReference<>() {});
        return page.toPage(Function.identity());
    }

    private record CreatePartitions(Long partitionsCount) {}
}
