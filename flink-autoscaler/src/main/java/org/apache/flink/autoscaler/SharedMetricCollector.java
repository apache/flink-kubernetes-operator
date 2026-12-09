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

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.autosuspend.detector.IdleAutoSuspendDetector;
import org.apache.flink.autoscaler.exceptions.NotReadyException;
import org.apache.flink.autoscaler.metrics.CollectedMetricHistory;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.configuration.Configuration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoScalerOptions.AUTOSCALER_ENABLED;

/**
 * The metric collection shared by the features that consume the job metrics. The metrics of a job
 * are collected at most once per cycle: by the autoscaler when it is enabled, otherwise by the
 * first feature that asks for them. The collection is therefore independent of whether the job is
 * actually scaled.
 */
public class SharedMetricCollector<KEY, Context extends JobAutoScalerContext<KEY>> {

    private static final Logger LOG = LoggerFactory.getLogger(SharedMetricCollector.class);

    private final ScalingMetricCollector<KEY, Context> metricCollector;
    private final AutoScalerStateStore<KEY, Context> stateStore;

    public SharedMetricCollector(
            ScalingMetricCollector<KEY, Context> metricCollector,
            AutoScalerStateStore<KEY, Context> stateStore) {
        this.metricCollector = metricCollector;
        this.stateStore = stateStore;
    }

    public static boolean isRequired(Configuration conf) {
        return conf.get(AUTOSCALER_ENABLED) || IdleAutoSuspendDetector.isEnabled(conf);
    }

    public Optional<CollectedMetricHistory> collect(Context ctx) throws Exception {
        if (ctx.getJobStatus() != JobStatus.RUNNING) {
            return Optional.empty();
        }

        var cycleState = ctx.getScalingCycleState();
        if (cycleState.getCollectedMetrics() == null) {
            try {
                metricCollector.collectMetrics(ctx);
            } catch (NotReadyException e) {
                LOG.debug("Metrics are not ready yet", e);
                return Optional.empty();
            }
            stateStore.flush(ctx);
        }
        return Optional.of(cycleState.getCollectedMetrics());
    }
}
