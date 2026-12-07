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

package org.apache.flink.kubernetes.operator.autoresume;

import org.apache.flink.autoscaler.autoresume.JobAutoResumer;
import org.apache.flink.autoscaler.autoresume.JobAutoResumerImpl;
import org.apache.flink.autoscaler.autoresume.trigger.CronAutoResumeTrigger;
import org.apache.flink.autoscaler.autoresume.trigger.PrometheusAutoResumeTrigger;
import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerType;
import org.apache.flink.autoscaler.prometheus.PrometheusClient;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateEventHandler;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateOverrideStore;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateRealizer;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import io.javaoperatorsdk.operator.processing.event.ResourceID;

import java.util.Map;

/** The factory of {@link JobAutoResumer}. */
public class AutoResumerFactory {

    public static JobAutoResumer<ResourceID, KubernetesJobAutoResumeContext> create(
            EventRecorder eventRecorder) {
        return new JobAutoResumerImpl<>(
                Map.of(
                        TriggerType.CRON,
                        new CronAutoResumeTrigger<>(),
                        TriggerType.PROMETHEUS,
                        new PrometheusAutoResumeTrigger<>(new PrometheusClient())),
                new KubernetesJobStateOverrideStore<>(),
                new KubernetesJobStateRealizer<>(),
                new KubernetesJobStateEventHandler<>(eventRecorder));
    }
}
