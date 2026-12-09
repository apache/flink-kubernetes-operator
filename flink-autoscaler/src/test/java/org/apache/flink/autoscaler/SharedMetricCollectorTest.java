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

package org.apache.flink.autoscaler;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.metrics.TestMetrics;
import org.apache.flink.autoscaler.state.InMemoryAutoScalerStateStore;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.VertexInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static org.apache.flink.autoscaler.TestingAutoscalerUtils.createDefaultJobAutoScalerContext;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.AUTOSCALER_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.AUTO_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTORS;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SharedMetricCollector}. */
class SharedMetricCollectorTest {

    private static final Instant NOW = Instant.parse("2026-12-01T12:00:00Z");

    private JobAutoScalerContext<JobID> context;
    private FlushCountingStateStore stateStore;
    private TestingMetricsCollector<JobID, JobAutoScalerContext<JobID>> metricsCollector;
    private SharedMetricCollector<JobID, JobAutoScalerContext<JobID>> sharedCollector;

    @BeforeEach
    void setup() {
        context = createDefaultJobAutoScalerContext();
        stateStore = new FlushCountingStateStore();

        var vertex = new JobVertexID();
        metricsCollector =
                new TestingMetricsCollector<>(
                        new JobTopology(new VertexInfo(vertex, Map.of(), 1, 10)), stateStore);
        metricsCollector.updateMetrics(
                vertex,
                TestMetrics.builder()
                        .numRecordsIn(0)
                        .numRecordsOut(0)
                        .numRecordsInPerSec(0.)
                        .maxBusyTimePerSec(0)
                        .pendingRecords(0L)
                        .build());
        metricsCollector.setClock(Clock.fixed(NOW, ZoneId.systemDefault()));
        sharedCollector = new SharedMetricCollector<>(metricsCollector, stateStore);
    }

    @Test
    void testMetricsAreCollectedOncePerCycle() throws Exception {
        var first = sharedCollector.collect(context);
        var second = sharedCollector.collect(context);

        assertThat(first).isPresent();
        assertThat(second.get()).isSameAs(first.get());
        assertThat(stateStore.getCollectedMetrics(context)).hasSize(1);
        assertThat(stateStore.flushCount).isEqualTo(1);

        // A new context stands for the next cycle
        metricsCollector.setClock(
                Clock.fixed(NOW.plus(Duration.ofMinutes(1)), ZoneId.systemDefault()));
        var nextCycle = sharedCollector.collect(context.toBuilder().build());

        assertThat(nextCycle.get().getMetricHistory()).hasSize(2);
        assertThat(stateStore.flushCount).isEqualTo(2);
    }

    @Test
    void testMetricsCollectedByTheAutoscalerAreReused() throws Exception {
        metricsCollector.collect(context);

        var collected = sharedCollector.collect(context);

        assertThat(collected.get()).isSameAs(context.getScalingCycleState().getCollectedMetrics());
        assertThat(stateStore.getCollectedMetrics(context)).hasSize(1);
        // The autoscaler flushes its own cycle
        assertThat(stateStore.flushCount).isZero();
    }

    @Test
    void testNothingIsCollectedForAJobThatIsNotRunning() throws Exception {
        var suspended = context.toBuilder().jobStatus(JobStatus.FINISHED).build();

        assertThat(sharedCollector.collect(suspended)).isEmpty();
        assertThat(stateStore.getCollectedMetrics(suspended)).isEmpty();
    }

    @Test
    void testIsRequired() {
        var conf = new Configuration();
        assertThat(SharedMetricCollector.isRequired(conf)).isFalse();

        conf.set(AUTOSCALER_ENABLED, true);
        assertThat(SharedMetricCollector.isRequired(conf)).isTrue();

        conf.set(AUTOSCALER_ENABLED, false);
        conf.set(AUTO_SUSPEND_ENABLED, true);
        assertThat(SharedMetricCollector.isRequired(conf)).isTrue();

        conf.set(DETECTORS, List.of(DetectorType.CRON));
        assertThat(SharedMetricCollector.isRequired(conf)).isFalse();
    }

    private static class FlushCountingStateStore
            extends InMemoryAutoScalerStateStore<JobID, JobAutoScalerContext<JobID>> {

        private int flushCount;

        @Override
        public void flush(JobAutoScalerContext<JobID> jobContext) {
            flushCount++;
        }
    }
}
