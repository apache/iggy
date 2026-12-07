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

import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.function.BiConsumer;

/** Runs the asynchronous calls of an enumerator when the test says so, on the test's thread. */
final class FakeEnumeratorContext implements SplitEnumeratorContext<IggySourceSplit> {

    private final int parallelism;
    private final Map<Integer, ReaderInfo> readers = new TreeMap<>();
    private final Map<Integer, List<IggySourceSplit>> assigned = new LinkedHashMap<>();
    private final Map<Integer, List<SourceEvent>> events = new LinkedHashMap<>();
    private final List<Runnable> oneShotCalls = new ArrayList<>();
    private final List<Runnable> periodicCalls = new ArrayList<>();
    private final List<Long> periods = new ArrayList<>();

    FakeEnumeratorContext() {
        this(1);
    }

    FakeEnumeratorContext(int parallelism) {
        this.parallelism = parallelism;
    }

    void registerReader(int subtaskId) {
        registerReader(subtaskId, List.of());
    }

    /** Registers a restored reader that reports the splits of its checkpoint, as a source with split reassignment. */
    void registerReader(int subtaskId, List<IggySourceSplit> reported) {
        if (subtaskId >= parallelism) {
            throw new AssertionError("Reader " + subtaskId + " is not a subtask at parallelism " + parallelism);
        }
        readers.put(subtaskId, ReaderInfo.createReaderInfo(subtaskId, "localhost", reported));
    }

    void unregisterReader(int subtaskId) {
        readers.remove(subtaskId);
    }

    /** The splits assigned to each reader so far. */
    Map<Integer, List<IggySourceSplit>> assigned() {
        return assigned;
    }

    List<IggySourceSplit> assignedTo(int subtaskId) {
        return assigned.getOrDefault(subtaskId, List.of());
    }

    List<SourceEvent> eventsTo(int subtaskId) {
        return events.getOrDefault(subtaskId, List.of());
    }

    /** The periods of the periodic calls, in milliseconds. */
    List<Long> periods() {
        return periods;
    }

    /** Runs each pending one-shot call once, then each periodic call once. */
    void runCalls() {
        List<Runnable> due = new ArrayList<>(oneShotCalls);
        oneShotCalls.clear();
        due.addAll(periodicCalls);
        due.forEach(Runnable::run);
    }

    @Override
    public SplitEnumeratorMetricGroup metricGroup() {
        return null;
    }

    @Override
    public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
        events.computeIfAbsent(subtaskId, ignored -> new ArrayList<>()).add(event);
    }

    @Override
    public int currentParallelism() {
        return parallelism;
    }

    @Override
    public Map<Integer, ReaderInfo> registeredReaders() {
        return new TreeMap<>(readers);
    }

    @Override
    public void assignSplits(SplitsAssignment<IggySourceSplit> newAssignments) {
        newAssignments
                .assignment()
                .forEach((reader, splits) -> assigned.computeIfAbsent(reader, ignored -> new ArrayList<>())
                        .addAll(splits));
    }

    @Override
    public void signalNoMoreSplits(int subtask) {
        throw new AssertionError("An unbounded source never signals the end of its splits");
    }

    @Override
    public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
        oneShotCalls.add(() -> call(callable, handler));
    }

    @Override
    public <T> void callAsync(
            Callable<T> callable, BiConsumer<T, Throwable> handler, long initialDelayMillis, long periodMillis) {
        periods.add(periodMillis);
        periodicCalls.add(() -> call(callable, handler));
    }

    @Override
    public void runInCoordinatorThread(Runnable runnable) {
        runnable.run();
    }

    private static <T> void call(Callable<T> callable, BiConsumer<T, Throwable> handler) {
        FutureTask<T> task = new FutureTask<>(callable);
        task.run();
        T result;
        try {
            result = task.get();
        } catch (ExecutionException e) {
            handler.accept(null, e.getCause());
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while running an enumerator call", e);
        }
        handler.accept(result, null);
    }
}
