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

package org.apache.iggy.connector.flink.source;

import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;

/** Turns the stream and topic of the source configuration, a number or a name, into identifiers. */
final class IggyIdentifiers {

    private IggyIdentifiers() {}

    static StreamId streamId(String stream) {
        try {
            return StreamId.of(Long.parseLong(stream));
        } catch (NumberFormatException e) {
            return StreamId.of(stream);
        }
    }

    /**
     * The stream of {@code split}. A shadow stream is named by the server, so its name is never read as a number, nor
     * is the name of its topic, which is the name of the topic it shadows.
     */
    static StreamId streamId(IggySourceSplit split) {
        return split.getOrigin().isPresent() ? StreamId.of(split.getStreamId()) : streamId(split.getStreamId());
    }

    static TopicId topicId(IggySourceSplit split) {
        return split.getOrigin().isPresent() ? TopicId.of(split.getTopicId()) : topicId(split.getTopicId());
    }

    static TopicId topicId(String topic) {
        try {
            return TopicId.of(Long.parseLong(topic));
        } catch (NumberFormatException e) {
            return TopicId.of(topic);
        }
    }
}
