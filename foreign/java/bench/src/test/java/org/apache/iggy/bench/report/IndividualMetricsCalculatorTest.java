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
import org.apache.iggy.bench.models.report.metrics.BenchmarkRecord;
import org.apache.iggy.bench.models.report.metrics.IndividualMetrics;
import org.apache.iggy.bench.models.report.metrics.TimePoint;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IndividualMetricsCalculatorTest {

    @Test
    void shouldReportRawLatencyExtremesWhenSendsShareOneWindow() {
        // given
        var records = List.of(record(1_000, 1_000), record(2_000, 2_000), record(3_000, 10_000));

        // when
        var metrics = calculate(records);

        // then
        assertThat(metrics.latencyTs().points()).containsExactly(new TimePoint(0.0, 4.333));

        var summary = metrics.summary();
        assertThat(summary.minLatencyMs()).isEqualTo(1.0);
        assertThat(summary.maxLatencyMs()).isEqualTo(10.0);
        assertThat(summary.stdDevLatencyMs()).isEqualTo(4.028);
        assertThat(summary.maxLatencyMs()).isGreaterThanOrEqualTo(summary.p9999LatencyMs());
    }

    @Test
    void shouldReportItsLatencyAsMinAndMaxForSingleSend() {
        // given
        var records = List.of(record(1_000, 1_000));

        // when
        var metrics = calculate(records);

        // then
        assertThat(metrics.latencyTs().points()).isEmpty();

        var summary = metrics.summary();
        assertThat(summary.minLatencyMs()).isEqualTo(1.0);
        assertThat(summary.maxLatencyMs()).isEqualTo(1.0);
        assertThat(summary.stdDevLatencyMs()).isZero();
    }

    private static IndividualMetrics calculate(List<BenchmarkRecord> records) {
        return new IndividualMetricsCalculator(records, BenchmarkKind.PINNED_PRODUCER, ActorKind.PRODUCER, 1, 10, 20)
                .calculate();
    }

    private static BenchmarkRecord record(long elapsedTimeUs, long latencyUs) {
        return new BenchmarkRecord(elapsedTimeUs, latencyUs, 1, 1, 1, 1);
    }
}
