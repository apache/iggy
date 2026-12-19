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

/** Wire-level validation shared by the transports. */
public final class PartitionArguments {

    private static final long U32_MAX = 4294967295L;

    private PartitionArguments() {}

    public static void validateSegments(Long partitionId, Long segmentsCount) {
        if (partitionId == null || partitionId < 0 || partitionId > U32_MAX) {
            throw new IggyInvalidArgumentException("Partition ID must be between 0 and " + U32_MAX);
        }
        if (segmentsCount == null || segmentsCount < 0 || segmentsCount > U32_MAX) {
            throw new IggyInvalidArgumentException("Segments count must be between 0 and " + U32_MAX);
        }
    }
}
