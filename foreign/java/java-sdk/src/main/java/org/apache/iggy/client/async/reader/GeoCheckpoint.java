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

import org.apache.iggy.message.Checkpoint;

/**
 * The position after one message of an {@link IggyGeoConsumer}, in the log that yielded it. Only the consumer makes
 * one, and {@link IggyGeoConsumer#commit} and {@link IggyGeoConsumer#mark} take it to that log.
 */
public final class GeoCheckpoint {
    private final GeoOrigin origin;
    private final Checkpoint checkpoint;
    // The consumer and its log that yielded it, so a checkpoint reaches neither the log of another consumer nor the
    // new reader of a shadow topic that was dropped and joined again.
    private final IggyGeoConsumer owner;
    private final long log;

    GeoCheckpoint(GeoOrigin origin, Checkpoint checkpoint, IggyGeoConsumer owner, long log) {
        this.origin = origin;
        this.checkpoint = checkpoint;
        this.owner = owner;
        this.log = log;
    }

    /** The origin of the log of the message. */
    public GeoOrigin origin() {
        return origin;
    }

    /** The position in the topic of {@link #origin()}. */
    public Checkpoint checkpoint() {
        return checkpoint;
    }

    IggyGeoConsumer owner() {
        return owner;
    }

    long log() {
        return log;
    }

    @Override
    public String toString() {
        return "GeoCheckpoint[origin=" + origin + ", checkpoint=" + checkpoint + "]";
    }
}
