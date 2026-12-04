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

import com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.iggy.client.blocking.ConsumerOffsetsClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.Optional;

class ConsumerOffsetsHttpClient implements ConsumerOffsetsClient {

    private static final String DEFAULT_PARTITION_ID = "1";
    private static final String CONSUMER_KIND = "consumer_kind";
    private static final String EXTERNAL_GROUP = "external_group";
    private final InternalHttpClient httpClient;

    public ConsumerOffsetsHttpClient(InternalHttpClient httpClient) {
        this.httpClient = httpClient;
    }

    @Override
    public void storeConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer, BigInteger offset) {
        store(
                streamId,
                topicId,
                new StoreConsumerOffset(
                        consumer.id().toString(), externalKind(consumer), partitionId, offset, Optional.empty()));
    }

    @Override
    public void storeConsumerOffset(
            StreamId streamId,
            TopicId topicId,
            Long partitionId,
            Consumer consumer,
            BigInteger offset,
            PartitionContext context) {
        // A context that is all zero counts as no context.
        Optional<PartitionContext> named = Optional.of(context).filter(sent -> !sent.equals(PartitionContext.EMPTY));
        store(
                streamId,
                topicId,
                new StoreConsumerOffset(
                        consumer.id().toString(), externalKind(consumer), Optional.of(partitionId), offset, named));
    }

    @Override
    public Optional<ConsumerOffsetInfo> getConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer) {
        var request = httpClient.prepareGetRequest(
                path(streamId, topicId),
                new BasicNameValuePair("consumer_id", consumer.id().toString()),
                externalKind(consumer)
                        .map(kind -> new BasicNameValuePair(CONSUMER_KIND, kind))
                        .orElse(null),
                new BasicNameValuePair(
                        "partition_id", partitionId.map(Object::toString).orElse(DEFAULT_PARTITION_ID)));
        return httpClient.executeWithOptionalResponse(request, ConsumerOffsetInfo.class);
    }

    private void store(StreamId streamId, TopicId topicId, StoreConsumerOffset command) {
        httpClient.checkProgress(
                InternalHttpClient.ProgressKey.of(streamId, topicId, command.partitionId(), command.context()));
        httpClient.execute(httpClient.preparePutRequest(path(streamId, topicId), command));
    }

    /**
     * The kind that the request names, only for an external group. The other kinds keep the requests they always sent,
     * which name no kind and so address a plain consumer.
     */
    private static Optional<String> externalKind(Consumer consumer) {
        return consumer.kind() == Consumer.Kind.ExternalGroup ? Optional.of(EXTERNAL_GROUP) : Optional.empty();
    }

    private static String path(StreamId streamId, TopicId topicId) {
        return "/streams/" + streamId + "/topics/" + topicId + "/consumer-offsets";
    }

    private record StoreConsumerOffset(
            String consumerId,
            @JsonInclude(JsonInclude.Include.NON_ABSENT) Optional<String> consumerKind,
            Optional<Long> partitionId,
            BigInteger offset,
            Optional<PartitionContext> context) {}
}
