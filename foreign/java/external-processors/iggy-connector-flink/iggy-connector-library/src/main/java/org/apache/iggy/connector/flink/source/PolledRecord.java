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

import javax.annotation.Nullable;

/**
 * A message that a split reader polled and the source reader has not emitted yet.
 *
 * @param split the reader of the partition that the message came from
 * @param offset the offset of the message
 * @param timestampMillis the time the message was appended to the log, in milliseconds
 * @param value the deserialized message, or null when it could not be deserialized
 */
record PolledRecord<T>(
        IggyPartitionSplitReader<T> split,
        long offset,
        long timestampMillis,
        @Nullable T value) {}
