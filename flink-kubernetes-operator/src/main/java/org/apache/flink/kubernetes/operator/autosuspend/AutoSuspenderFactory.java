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

package org.apache.flink.kubernetes.operator.autosuspend;

import org.apache.flink.autoscaler.SharedMetricCollector;
import org.apache.flink.autoscaler.autosuspend.JobAutoSuspender;
import org.apache.flink.autoscaler.autosuspend.JobAutoSuspenderImpl;
import org.apache.flink.autoscaler.autosuspend.detector.CronAutoSuspendDetector;
import org.apache.flink.autoscaler.autosuspend.detector.IdleAutoSuspendDetector;
import org.apache.flink.autoscaler.autosuspend.detector.PrometheusAutoSuspendDetector;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.prometheus.PrometheusClient;
import org.apache.flink.kubernetes.operator.autoscaler.KubernetesJobAutoScalerContext;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateEventHandler;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateOverrideStore;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateRealizer;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import io.javaoperatorsdk.operator.processing.event.ResourceID;

import java.util.Map;

/** The factory of {@link JobAutoSuspender}. */
public class AutoSuspenderFactory {

    public static JobAutoSuspender<ResourceID, KubernetesJobAutoSuspendContext> create(
            EventRecorder eventRecorder,
            SharedMetricCollector<ResourceID, KubernetesJobAutoScalerContext> metricCollector) {

        // The idle detector reads the metrics of the shared collection for the current cycle
        var idleDetector =
                new IdleAutoSuspendDetector<ResourceID, KubernetesJobAutoSuspendContext>(
                        ctx ->
                                metricCollector.collect(
                                        ctx.getResourceContext().getJobAutoScalerContext()));

        return new JobAutoSuspenderImpl<>(
                Map.of(
                        DetectorType.IDLE,
                        idleDetector,
                        DetectorType.CRON,
                        new CronAutoSuspendDetector<>(),
                        DetectorType.PROMETHEUS,
                        new PrometheusAutoSuspendDetector<>(new PrometheusClient())),
                new KubernetesJobStateOverrideStore<>(),
                new KubernetesJobStateRealizer<>(),
                new KubernetesJobStateEventHandler<>(eventRecorder));
    }
}
