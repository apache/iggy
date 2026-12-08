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

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;

import java.util.ArrayList;
import java.util.List;

/** Records what a source reader emits, and through which split output. */
final class RecordingOutput<T> implements ReaderOutput<T> {

    /** The record timestamp of a record collected without one. */
    static final long NO_TIMESTAMP = Long.MIN_VALUE;

    private final List<Emitted<T>> emitted = new ArrayList<>();
    private final List<String> createdOutputs = new ArrayList<>();
    private final List<String> releasedOutputs = new ArrayList<>();

    List<T> values() {
        return emitted.stream().map(Emitted::value).toList();
    }

    List<Emitted<T>> emitted() {
        return emitted;
    }

    List<String> createdOutputs() {
        return createdOutputs;
    }

    List<String> releasedOutputs() {
        return releasedOutputs;
    }

    @Override
    public void collect(T record) {
        emitted.add(new Emitted<>(null, record, NO_TIMESTAMP));
    }

    @Override
    public void collect(T record, long timestamp) {
        emitted.add(new Emitted<>(null, record, timestamp));
    }

    @Override
    public void emitWatermark(Watermark watermark) {}

    @Override
    public void markIdle() {}

    @Override
    public void markActive() {}

    @Override
    public SourceOutput<T> createOutputForSplit(String splitId) {
        if (createdOutputs.contains(splitId) && !releasedOutputs.contains(splitId)) {
            throw new AssertionError("The output of split " + splitId + " already exists");
        }
        createdOutputs.add(splitId);
        return new SplitOutput(splitId);
    }

    @Override
    public void releaseOutputForSplit(String splitId) {
        releasedOutputs.add(splitId);
    }

    /**
     * One emitted record.
     *
     * @param splitId the split whose output emitted it, null for the reader's own output
     */
    record Emitted<T>(String splitId, T value, long timestamp) {}

    private final class SplitOutput implements SourceOutput<T> {
        private final String splitId;

        private SplitOutput(String splitId) {
            this.splitId = splitId;
        }

        @Override
        public void collect(T record) {
            emitted.add(new Emitted<>(splitId, record, NO_TIMESTAMP));
        }

        @Override
        public void collect(T record, long timestamp) {
            emitted.add(new Emitted<>(splitId, record, timestamp));
        }

        @Override
        public void emitWatermark(Watermark watermark) {}

        @Override
        public void markIdle() {}

        @Override
        public void markActive() {}
    }
}
