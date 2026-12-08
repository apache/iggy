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

package org.apache.iggy.connector.serialization.legacy;

import java.io.Serializable;

/**
 * The serialized fields of {@link org.apache.iggy.connector.serialization.RecordMetadata} before it carried the append
 * time and the headers. Java serialization matches a class by its simple name and serialVersionUID, so a stream of this
 * class reads as the current one.
 */
public final class RecordMetadata implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String streamId;
    private final String topicId;
    private final Integer partitionId;
    private final Long offset;
    private final String origin;

    public RecordMetadata(String streamId, String topicId, Integer partitionId, Long offset, String origin) {
        this.streamId = streamId;
        this.topicId = topicId;
        this.partitionId = partitionId;
        this.offset = offset;
        this.origin = origin;
    }
}
