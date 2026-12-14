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

import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.identifier.Identifier;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;

import java.nio.charset.StandardCharsets;

/** Wire-level validation shared by the transports. */
public final class PartitionArguments {

    private static final long U32_MAX = 4294967295L;

    private PartitionArguments() {}

    public static void validateSegments(StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount) {
        validateName(streamId, "Stream");
        validateName(topicId, "Topic");
        validateSegments(partitionId, segmentsCount);
    }

    public static void validateSegments(Long partitionId, Long segmentsCount) {
        if (partitionId == null || partitionId < 0 || partitionId > U32_MAX) {
            throw new IggyInvalidArgumentException("Partition ID must be between 0 and 4294967295");
        }
        if (segmentsCount == null || segmentsCount < 0 || segmentsCount > U32_MAX) {
            throw new IggyInvalidArgumentException("Segments count must be between 0 and 4294967295");
        }
    }

    private static void validateName(Identifier identifier, String field) {
        String name = identifier.getName();
        if (name == null) {
            return;
        }
        // A lone surrogate is replaced with '?' when encoded, which can name another resource.
        if (!name.equals(new String(name.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8))) {
            throw new IggyInvalidArgumentException(field + " name must be valid Unicode");
        }
    }
}
