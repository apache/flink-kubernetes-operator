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

import org.apache.flink.autoscaler.ScalingMetricEvaluator;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.metrics.CollectedMetricHistory;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.TimeUtils;
import org.apache.flink.util.function.FunctionWithException;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.AUTO_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTORS;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.IDLE_DURATION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.IDLE_MAX_INPUT_RATE;

/**
 * Suspends a job whose sources received no input and have no pending records for the configured
 * duration. It reads the metrics of the shared metric collection and does not collect any itself.
 */
public class IdleAutoSuspendDetector<KEY, Context extends JobAutoSuspendContext<KEY>>
        implements AutoSuspendDetector<KEY, Context> {

    private final FunctionWithException<Context, Optional<CollectedMetricHistory>, Exception>
            metricsProvider;

    public IdleAutoSuspendDetector(
            FunctionWithException<Context, Optional<CollectedMetricHistory>, Exception>
                    metricsProvider) {
        this.metricsProvider = metricsProvider;
    }

    public static boolean isEnabled(Configuration conf) {
        return conf.get(AUTO_SUSPEND_ENABLED) && conf.get(DETECTORS).contains(DetectorType.IDLE);
    }

    @Override
    public Optional<String> shouldSuspend(Context ctx, JobStateOverride state, Instant now)
            throws Exception {
        var collected = metricsProvider.apply(ctx).orElse(null);
        if (collected == null) {
            return Optional.empty();
        }

        var conf = ctx.getConfiguration();
        if (!collected.isFullyCollected() || !isIdle(conf, collected)) {
            state.setIdleSince(null);
            return Optional.empty();
        }

        var idleSince = state.getIdleSince();
        if (idleSince == null || idleSince.isBefore(collected.getJobRunningTs())) {
            // The whole metric window shows no input, so the job is idle since its first sample
            idleSince = collected.getMetricHistory().firstKey();
            state.setIdleSince(idleSince);
        }

        var idleFor =
                Duration.between(idleSince, collected.getMetricHistory().lastKey())
                        .truncatedTo(ChronoUnit.SECONDS);
        return idleFor.compareTo(conf.get(IDLE_DURATION)) >= 0
                ? Optional.of("idle for " + TimeUtils.formatWithHighestUnit(idleFor))
                : Optional.empty();
    }

    private static boolean isIdle(Configuration conf, CollectedMetricHistory collected) {
        var topology = collected.getJobTopology();
        if (!topology.getFinishedVertices().isEmpty()) {
            // A job with finished vertices is about to end, it is not waiting for input
            return false;
        }

        var history = collected.getMetricHistory();
        var latest = history.get(history.lastKey()).getVertexMetrics();
        var maxInputRate = conf.get(IDLE_MAX_INPUT_RATE);
        boolean hasSource = false;
        for (var vertex : topology.getVerticesInTopologicalOrder()) {
            if (!topology.isSource(vertex)) {
                continue;
            }
            hasSource = true;
            var inputRate =
                    ScalingMetricEvaluator.getRate(ScalingMetric.NUM_RECORDS_IN, vertex, history);
            var lag = latest.get(vertex).getOrDefault(ScalingMetric.LAG, 0.);
            // An unknown (NaN) input rate must not count as idle
            if (!(inputRate <= maxInputRate) || lag > 0) {
                return false;
            }
        }
        return hasSource;
    }
}
