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

package org.apache.iggy.bench.report;

import org.apache.iggy.bench.common.enums.ActorKind;
import org.apache.iggy.bench.common.enums.BenchmarkKind;
import org.apache.iggy.bench.models.cli.GlobalCliArgs;
import org.apache.iggy.bench.models.report.metrics.BenchmarkRecord;
import org.apache.iggy.bench.models.report.metrics.IndividualMetrics;
import org.apache.iggy.bench.models.report.metrics.TimePoint;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GroupMetricsCalculatorTest {

    private static final int SAMPLING_TIME_MS = 10;
    private static final int MOVING_AVERAGE_WINDOW = 20;

    @Test
    void shouldReportRawLatencySpreadAcrossProducers() {
        // given
        var producers = List.of(
                producer(1, List.of(record(1_000, 1_000), record(2_000, 2_000))),
                producer(2, List.of(record(1_000, 10_000))));
        var args = new GlobalCliArgs(
                1, 1, 1, 0, 0, 0, SAMPLING_TIME_MS, MOVING_AVERAGE_WINDOW, "username", "password", false);

        // when
        var groups = new GroupMetricsCalculator(producers, args).calculate();

        // then
        assertThat(groups).hasSize(1);
        var group = groups.get(0);
        assertThat(group.avgLatencyTs().points()).containsExactly(new TimePoint(0.0, 1.5));

        var summary = group.summary();
        assertThat(summary.minLatencyMs()).isEqualTo(1.0);
        assertThat(summary.maxLatencyMs()).isEqualTo(10.0);
        assertThat(summary.stdDevLatencyMs()).isEqualTo(4.028);
    }

    private static IndividualMetrics producer(int actorId, List<BenchmarkRecord> records) {
        return new IndividualMetricsCalculator(
                        records,
                        BenchmarkKind.PINNED_PRODUCER,
                        ActorKind.PRODUCER,
                        actorId,
                        SAMPLING_TIME_MS,
                        MOVING_AVERAGE_WINDOW)
                .calculate();
    }

    private static BenchmarkRecord record(long elapsedTimeUs, long latencyUs) {
        return new BenchmarkRecord(elapsedTimeUs, latencyUs, 1, 1, 1, 1);
    }
}
