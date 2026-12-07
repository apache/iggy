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

package org.apache.iggy.client.async.tcp;

import org.apache.iggy.client.async.reader.ReaderTransport;
import org.apache.iggy.client.async.reader.TopicDirectory;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumergroup.ConsumerGroupDetails;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.topic.TopicDetails;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** The lookups of a geo consumer over the TCP client of its reader. */
final class TcpTopicDirectory implements TopicDirectory {
    private final AsyncIggyTcpClient client;
    private final StreamId stream;
    private final TopicId topic;
    private final Consumer consumer;

    TcpTopicDirectory(AsyncIggyTcpClient client, StreamId stream, TopicId topic, Consumer consumer) {
        this.client = client;
        this.stream = stream;
        this.topic = topic;
        this.consumer = consumer;
    }

    @Override
    public StreamId stream() {
        return stream;
    }

    @Override
    public TopicId topic() {
        return topic;
    }

    @Override
    public Consumer consumer() {
        return consumer;
    }

    @Override
    public CompletableFuture<Optional<StreamDetails>> getStream(StreamId streamId) {
        return client.streams().getStream(streamId);
    }

    @Override
    public CompletableFuture<Optional<TopicDetails>> getTopic(StreamId streamId, TopicId topicId) {
        return client.topics().getTopic(streamId, topicId);
    }

    @Override
    public CompletableFuture<Page<StreamBase>> getStreamsPage(NamedPageQuery query) {
        return client.streams().getStreamsPage(query);
    }

    @Override
    public CompletableFuture<Optional<ConsumerGroupDetails>> getConsumerGroup(
            StreamId streamId, TopicId topicId, ConsumerId groupId) {
        return client.consumerGroups().getConsumerGroup(streamId, topicId, groupId);
    }

    @Override
    public CompletableFuture<ConsumerGroupDetails> createConsumerGroup(
            StreamId streamId, TopicId topicId, String name) {
        return client.consumerGroups().createConsumerGroup(streamId, topicId, name);
    }

    @Override
    public ReaderTransport transport(StreamId streamId, TopicId topicId) {
        return new TcpReaderTransport(client, streamId, topicId, consumer);
    }
}
