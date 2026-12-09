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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.event.AutoScalerEventHandler;
import org.apache.flink.autoscaler.exceptions.NotReadyException;
import org.apache.flink.autoscaler.metrics.AutoscalerFlinkMetrics;
import org.apache.flink.autoscaler.realizer.ScalingRealizer;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.autoscaler.tuning.ConfigChanges;
import org.apache.flink.autoscaler.tuning.MemoryTuning;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static org.apache.flink.autoscaler.config.AutoScalerOptions.AUTOSCALER_ENABLED;

/** The default implementation of {@link JobAutoScaler}. */
public class JobAutoScalerImpl<KEY, Context extends JobAutoScalerContext<KEY>>
        implements JobAutoScaler<KEY, Context> {

    private static final Logger LOG = LoggerFactory.getLogger(JobAutoScalerImpl.class);

    @VisibleForTesting protected static final String AUTOSCALER_ERROR = "AutoscalerError";

    private final ScalingMetricCollector<KEY, Context> metricsCollector;
    @VisibleForTesting final ScalingMetricEvaluator<KEY, Context> metricsEvaluator;
    private final ScalingExecutor<KEY, Context> scalingExecutor;
    private final AutoScalerEventHandler<KEY, Context> eventHandler;
    private final ScalingRealizer<KEY, Context> scalingRealizer;
    private final AutoScalerStateStore<KEY, Context> stateStore;

    private Clock clock = Clock.systemDefaultZone();

    @VisibleForTesting
    final Map<KEY, AutoscalerFlinkMetrics> flinkMetrics = new ConcurrentHashMap<>();

    public JobAutoScalerImpl(
            ScalingMetricCollector<KEY, Context> metricsCollector,
            ScalingMetricEvaluator<KEY, Context> metricsEvaluator,
            ScalingExecutor<KEY, Context> scalingExecutor,
            AutoScalerEventHandler<KEY, Context> eventHandler,
            ScalingRealizer<KEY, Context> scalingRealizer,
            AutoScalerStateStore<KEY, Context> stateStore) {
        this.metricsCollector = metricsCollector;
        this.metricsEvaluator = metricsEvaluator;
        this.scalingExecutor = scalingExecutor;
        this.eventHandler = eventHandler;
        this.scalingRealizer = scalingRealizer;
        this.stateStore = stateStore;
    }

    @Override
    public void scale(Context ctx) throws Exception {
        var autoscalerMetrics = getOrInitAutoscalerFlinkMetrics(ctx);

        try {
            if (!ctx.getConfiguration().get(AUTOSCALER_ENABLED)) {
                LOG.debug("Autoscaler is disabled");
                clearState(ctx);
                stateStore.flush(ctx);
                return;
            }

            if (ctx.getJobStatus() != JobStatus.RUNNING) {
                LOG.debug("Autoscaler is waiting for stable, running state");
                metricsEvaluator.cleanup(ctx.getJobKey());
                return;
            }

            runScalingLogic(ctx, autoscalerMetrics);
            stateStore.flush(ctx);
        } catch (NotReadyException e) {
            LOG.debug("Not ready for scaling", e);
        } catch (Throwable e) {
            onError(ctx, autoscalerMetrics, e);
        } finally {
            try {
                applyParallelismOverrides(ctx);
                applyConfigOverrides(ctx);
            } catch (Exception e) {
                LOG.error("Error applying overrides.", e);
                onError(ctx, autoscalerMetrics, e);
            }
        }
    }

    private void clearState(Context ctx) throws Exception {
        if (!SharedMetricCollector.isRequired(ctx.getConfiguration())) {
            stateStore.clearAll(ctx);
            return;
        }
        // The collected metrics are still consumed by other features, only drop the scaling state
        stateStore.removeScalingHistory(ctx);
        stateStore.removeScalingTracking(ctx);
        stateStore.removeParallelismOverrides(ctx);
        stateStore.removeConfigChanges(ctx);
        stateStore.removeDelayedScaleDown(ctx);
    }

    @Override
    public void cleanup(Context ctx) {
        LOG.info("Cleaning up autoscaling meta data");
        metricsCollector.cleanup(ctx.getJobKey());
        metricsEvaluator.cleanup(ctx.getJobKey());
        flinkMetrics.remove(ctx.getJobKey());
        try {
            stateStore.clearAll(ctx);
            stateStore.flush(ctx);
        } catch (Exception e) {
            LOG.error("Error cleaning up autoscaling meta data for {}", ctx.getJobKey(), e);
        }
    }

    @VisibleForTesting
    protected Map<String, String> getParallelismOverrides(Context ctx) throws Exception {
        return stateStore.getParallelismOverrides(ctx);
    }

    /**
     * If there are any parallelism overrides by the {@link JobAutoScaler} apply them to the
     * scalingRealizer.
     *
     * @param ctx Job context
     */
    @VisibleForTesting
    protected void applyParallelismOverrides(Context ctx) throws Exception {
        var overrides = getParallelismOverrides(ctx);
        if (overrides.isEmpty()) {
            return;
        }
        LOG.debug("Applying parallelism overrides: {}", overrides);

        var conf = ctx.getConfiguration();
        var userOverrides = new HashMap<>(conf.get(PipelineOptions.PARALLELISM_OVERRIDES));
        var exclusions = conf.get(AutoScalerOptions.VERTEX_EXCLUDE_IDS);

        overrides.forEach(
                (k, v) -> {
                    // Respect user override for excluded vertices
                    if (exclusions.contains(k)) {
                        userOverrides.putIfAbsent(k, v);
                    } else {
                        userOverrides.put(k, v);
                    }
                });
        scalingRealizer.realizeParallelismOverrides(ctx, userOverrides);
    }

    @VisibleForTesting
    void applyConfigOverrides(Context ctx) throws Exception {
        if (!ctx.getConfiguration().get(AutoScalerOptions.MEMORY_TUNING_ENABLED)) {
            return;
        }

        ConfigChanges configChanges = stateStore.getConfigChanges(ctx);
        dropNonTunableKeys(ctx, configChanges);
        LOG.debug("Applying config overrides: {}", configChanges);
        scalingRealizer.realizeConfigOverrides(ctx, configChanges);
    }

    /**
     * Drops any override or removal key that is not one memory tuning is allowed to set. The config
     * overrides are read back from the autoscaler state, which is writable by any workload in the
     * namespace, so without this filter a poisoned entry could inject arbitrary Flink configuration
     * (for example {@code env.java.opts} or a pod template) into the managed deployment spec.
     */
    private void dropNonTunableKeys(Context ctx, ConfigChanges configChanges) {
        Set<String> allowed = MemoryTuning.TUNABLE_CONFIG_KEYS;
        Set<String> droppedOverrides =
                configChanges.getOverrides().keySet().stream()
                        .filter(key -> !allowed.contains(key))
                        .collect(Collectors.toSet());
        Set<String> droppedRemovals =
                configChanges.getRemovals().stream()
                        .filter(key -> !allowed.contains(key))
                        .collect(Collectors.toSet());
        if (droppedOverrides.isEmpty() && droppedRemovals.isEmpty()) {
            return;
        }
        LOG.warn(
                "Ignoring unexpected autoscaler config-override keys for {}: overrides={}, removals={}. "
                        + "Only memory-tuning keys are applied.",
                ctx.getJobKey(),
                droppedOverrides,
                droppedRemovals);
        configChanges.getOverrides().keySet().removeAll(droppedOverrides);
        configChanges.getRemovals().removeAll(droppedRemovals);
    }

    private void runScalingLogic(Context ctx, AutoscalerFlinkMetrics autoscalerMetrics)
            throws Exception {
        var cycleState = ctx.getScalingCycleState();
        cycleState.setNow(clock.instant());
        cycleState.setAutoscalerMetrics(autoscalerMetrics);

        if (!metricsCollector.collect(ctx)) {
            return;
        }
        if (!metricsEvaluator.evaluate(ctx)) {
            return;
        }
        if (scalingExecutor.execute(ctx)) {
            autoscalerMetrics.incrementScaling();
        } else {
            autoscalerMetrics.incrementBalanced();
        }
    }

    private void onError(Context ctx, AutoscalerFlinkMetrics autoscalerMetrics, Throwable e) {
        LOG.error("Error while scaling job", e);
        autoscalerMetrics.incrementError();
        eventHandler.handleException(ctx, AUTOSCALER_ERROR, e);
    }

    private AutoscalerFlinkMetrics getOrInitAutoscalerFlinkMetrics(Context ctx) {
        return this.flinkMetrics.computeIfAbsent(
                ctx.getJobKey(),
                id -> new AutoscalerFlinkMetrics(ctx.getMetricGroup().addGroup("AutoScaler")));
    }

    @VisibleForTesting
    void setClock(Clock clock) {
        this.clock = Preconditions.checkNotNull(clock);
        this.metricsCollector.setClock(clock);
        this.scalingExecutor.setClock(clock);
    }
}
