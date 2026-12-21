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

package org.apache.iggy.client.async.reader;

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

/**
 * The lookups that an {@link IggyGeoConsumer} sends through the client of a {@link ReaderTransport}, and the transports
 * of the same consumer on other topics. The clients of the SDK implement it, an application does not call it.
 */
public interface TopicDirectory {

    /** The stream of the transport that this directory came from. */
    StreamId stream();

    /** The topic of the transport that this directory came from. */
    TopicId topic();

    /** The consumer of the transport that this directory came from. */
    Consumer consumer();

    CompletableFuture<Optional<StreamDetails>> getStream(StreamId streamId);

    CompletableFuture<Optional<TopicDetails>> getTopic(StreamId streamId, TopicId topicId);

    CompletableFuture<Page<StreamBase>> getStreamsPage(NamedPageQuery query);

    CompletableFuture<Optional<ConsumerGroupDetails>> getConsumerGroup(
            StreamId streamId, TopicId topicId, ConsumerId groupId);

    CompletableFuture<ConsumerGroupDetails> createConsumerGroup(StreamId streamId, TopicId topicId, String name);

    /** The transport of {@link #consumer()} on {@code topicId} of {@code streamId}. */
    ReaderTransport transport(StreamId streamId, TopicId topicId);
}
