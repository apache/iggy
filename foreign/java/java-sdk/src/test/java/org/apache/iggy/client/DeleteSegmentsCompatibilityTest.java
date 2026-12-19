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

package org.apache.iggy.client;

import org.apache.iggy.client.blocking.PartitionsClient;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeleteSegmentsCompatibilityTest {

    @Test
    void shouldReportMissingSupportFromABlockingImplementation() {
        var client = new LegacyBlockingClient();
        assertThatThrownBy(() -> client.deleteSegments(1L, 2L, 0L, 1L))
                .isInstanceOf(IggyOperationNotSupportedException.class);
    }

    @Test
    void shouldReturnAFailedFutureFromAnAsyncImplementation() {
        var client = new LegacyAsyncClient();
        var result = client.deleteSegments(1L, 2L, 0L, 1L);
        assertThatThrownBy(result::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IggyOperationNotSupportedException.class);
    }

    private static final class LegacyBlockingClient implements PartitionsClient {
        @Override
        public void createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {}

        @Override
        public void deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {}

        @Override
        public Page<Partition> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query) {
            throw new AssertionError();
        }
    }

    private static final class LegacyAsyncClient implements org.apache.iggy.client.async.PartitionsClient {
        @Override
        public CompletableFuture<Void> createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
            throw new AssertionError();
        }

        @Override
        public CompletableFuture<Void> deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
            throw new AssertionError();
        }

        @Override
        public CompletableFuture<Page<Partition>> getPartitionsPage(
                StreamId streamId, TopicId topicId, PageQuery query) {
            throw new AssertionError();
        }
    }
}
