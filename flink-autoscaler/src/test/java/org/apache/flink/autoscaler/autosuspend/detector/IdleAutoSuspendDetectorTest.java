/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.autoscaler.autosuspend.detector;

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.metrics.CollectedMetricHistory;
import org.apache.flink.autoscaler.metrics.CollectedMetrics;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.VertexInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.AUTO_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTORS;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.IDLE_DURATION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.IDLE_MAX_INPUT_RATE;
import static org.apache.flink.autoscaler.topology.ShipStrategy.REBALANCE;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link IdleAutoSuspendDetector}. */
class IdleAutoSuspendDetectorTest {

    private static final Instant START = Instant.parse("2026-12-01T10:00:00Z");
    private static final Instant JOB_RUNNING_TS = START.minus(Duration.ofHours(1));

    private final JobVertexID source = new JobVertexID();
    private final JobVertexID sink = new JobVertexID();

    private Configuration conf;
    private JobStateOverride state;
    private CollectedMetricHistory collected;
    private IdleAutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>> detector;

    @BeforeEach
    void setup() {
        conf = new Configuration();
        conf.set(IDLE_DURATION, Duration.ofMinutes(30));
        state = new JobStateOverride();
        detector = new IdleAutoSuspendDetector<>(ctx -> Optional.ofNullable(collected));
    }

    @Test
    void testIdleJobIsSuspendedAfterTheIdleDuration() throws Exception {
        // 10 idle minutes are not enough, but the idle period is remembered
        collected = metrics(START, 0, 100, 100, 100);
        assertThat(evaluate()).isEmpty();
        assertThat(state.getIdleSince()).isEqualTo(START);

        // The metric window moved on, the remembered start still counts
        collected = metrics(START.plus(Duration.ofMinutes(25)), 0, 100, 100, 100);
        assertThat(evaluate()).contains("idle for 35 min");
        assertThat(state.getIdleSince()).isEqualTo(START);
    }

    @Test
    void testIdleTimeIsReportedInWholeSeconds() throws Exception {
        conf.set(IDLE_DURATION, Duration.ofMinutes(5));
        // The samples are never taken at exact intervals
        collected = metrics(START.plusNanos(535_000_001), 0, 100, 100, 100);
        state.setIdleSince(START.minusSeconds(61));

        assertThat(evaluate()).contains("idle for 661 s");
    }

    @Test
    void testInputResetsTheIdlePeriod() throws Exception {
        state.setIdleSince(START.minus(Duration.ofHours(1)));
        collected = metrics(START, 0, 100, 100, 101);

        assertThat(evaluate()).isEmpty();
        assertThat(state.getIdleSince()).isNull();
    }

    @Test
    void testPendingRecordsAreNotIdle() throws Exception {
        state.setIdleSince(START.minus(Duration.ofHours(1)));
        collected = metrics(START, 5, 100, 100, 100);

        assertThat(evaluate()).isEmpty();
        assertThat(state.getIdleSince()).isNull();
    }

    @Test
    void testInputRateBelowTheThresholdIsIdle() throws Exception {
        // One record in 10 minutes
        collected = metrics(START, 0, 100, 100, 101);
        conf.set(IDLE_MAX_INPUT_RATE, 0.01);

        evaluate();

        assertThat(state.getIdleSince()).isEqualTo(START);
    }

    @Test
    void testUnknownInputRateIsNotIdle() throws Exception {
        // A single sample gives no rate
        collected = metrics(START, 0, 100);

        evaluate();

        assertThat(state.getIdleSince()).isNull();
    }

    @Test
    void testMetricWindowMustBeFull() throws Exception {
        state.setIdleSince(START.minus(Duration.ofHours(1)));
        collected = metrics(START, 0, 100, 100, 100);
        collected.setFullyCollected(false);

        assertThat(evaluate()).isEmpty();
        assertThat(state.getIdleSince()).isNull();
    }

    @Test
    void testMissingMetricsKeepTheIdlePeriod() throws Exception {
        var idleSince = START.minus(Duration.ofHours(1));
        state.setIdleSince(idleSince);
        collected = null;

        assertThat(evaluate()).isEmpty();
        assertThat(state.getIdleSince()).isEqualTo(idleSince);
    }

    @Test
    void testIdlePeriodOfAPreviousRunIsNotCounted() throws Exception {
        state.setIdleSince(JOB_RUNNING_TS.minus(Duration.ofHours(5)));
        collected = metrics(START, 0, 100, 100, 100);

        assertThat(evaluate()).isEmpty();
        assertThat(state.getIdleSince()).isEqualTo(START);
    }

    @Test
    void testJobWithFinishedVerticesIsNotIdle() throws Exception {
        var topology =
                new JobTopology(
                        new VertexInfo(source, Collections.emptyMap(), 1, 1, true, null),
                        new VertexInfo(sink, Map.of(source, REBALANCE), 1, 1, null));
        collected = metrics(topology, START, 0, 100, 100, 100);

        evaluate();

        assertThat(state.getIdleSince()).isNull();
    }

    @Test
    void testIsEnabled() {
        assertThat(IdleAutoSuspendDetector.isEnabled(conf)).isFalse();

        conf.set(AUTO_SUSPEND_ENABLED, true);
        assertThat(IdleAutoSuspendDetector.isEnabled(conf)).isTrue();

        conf.set(DETECTORS, List.of(DetectorType.CRON));
        assertThat(IdleAutoSuspendDetector.isEnabled(conf)).isFalse();
    }

    private Optional<String> evaluate() throws Exception {
        var ctx =
                new JobAutoSuspendContext<>(
                        new JobID(), conf, DesiredJobState.RUNNING, JOB_RUNNING_TS);
        return detector.shouldSuspend(ctx, state, Instant.now());
    }

    private CollectedMetricHistory metrics(Instant windowStart, double lag, double... recordsIn) {
        var topology =
                new JobTopology(
                        new VertexInfo(source, Collections.emptyMap(), 1, 1, null),
                        new VertexInfo(sink, Map.of(source, REBALANCE), 1, 1, null));
        return metrics(topology, windowStart, lag, recordsIn);
    }

    // One sample every 5 minutes, starting at the given time
    private CollectedMetricHistory metrics(
            JobTopology topology, Instant windowStart, double lag, double... recordsIn) {
        var history = new TreeMap<Instant, CollectedMetrics>();
        for (int i = 0; i < recordsIn.length; i++) {
            var vertexMetrics =
                    Map.of(
                            source,
                            Map.of(
                                    ScalingMetric.NUM_RECORDS_IN,
                                    recordsIn[i],
                                    ScalingMetric.LAG,
                                    lag),
                            sink,
                            Map.of(ScalingMetric.NUM_RECORDS_IN, recordsIn[i]));
            history.put(
                    windowStart.plus(Duration.ofMinutes(5L * i)),
                    new CollectedMetrics(vertexMetrics, Map.of()));
        }
        var metrics = new CollectedMetricHistory(topology, history, JOB_RUNNING_TS);
        metrics.setFullyCollected(true);
        return metrics;
    }
}
