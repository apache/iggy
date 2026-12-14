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

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Where an {@link IggyGeoConsumer} finds and opens its topics: the client, or a fake in the tests. */
interface LogCatalog {

    /** Looks up the stream and the topic in this cluster. */
    CompletableFuture<LocalTopic> findLocal();

    /** Opens the consumer of the topic in this cluster, which {@link #findLocal()} found. */
    CompletableFuture<LogConsumer> openLocal();

    /** The names of the stream and the topic of the consumer now. */
    CompletableFuture<TopicNames> names();

    /** Every shadow stream in the list of the streams that the user may read. */
    CompletableFuture<List<ShadowStream>> shadowStreams();

    CompletableFuture<Boolean> holdsTopic(String stream, String topic);

    /** Opens the consumer of {@code topic} in a shadow stream, which {@link #holdsTopic} found. */
    CompletableFuture<LogConsumer> openShadow(String stream, String topic);

    /** The names of the stream and the topic of the consumer, which its shadow topics share. */
    record TopicNames(String stream, String topic) {}

    /**
     * The stream and the topic in this cluster.
     *
     * @param shadowOrigin the {@code shadow_origin} of the stream, set when it is a shadow stream
     */
    record LocalTopic(TopicNames names, Optional<String> shadowOrigin, boolean geo) {}

    /** A stream that the server marks as a shadow stream, with the origin that it serves. */
    record ShadowStream(String name, String origin) {}
}
