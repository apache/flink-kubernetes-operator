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

package org.apache.flink.kubernetes.operator.autofeatures;

import org.apache.flink.autoscaler.RestApiMetricsCollector;
import org.apache.flink.autoscaler.SharedMetricCollector;
import org.apache.flink.kubernetes.operator.autoresume.AutoResumerFactory;
import org.apache.flink.kubernetes.operator.autoscaler.AutoscalerFactory;
import org.apache.flink.kubernetes.operator.autoscaler.AutoscalerPlugins;
import org.apache.flink.kubernetes.operator.autoscaler.state.ConfigMapStore;
import org.apache.flink.kubernetes.operator.autoscaler.state.KubernetesAutoScalerStateStore;
import org.apache.flink.kubernetes.operator.autosuspend.AutoSuspenderFactory;
import org.apache.flink.kubernetes.operator.resources.ClusterResourceManager;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import io.fabric8.kubernetes.client.KubernetesClient;

/**
 * The factory of {@link AutoFeatures}. It wraps the factory of each feature and creates what the
 * features share, which is the metric collection.
 */
public class AutoFeaturesFactory {

    public static AutoFeatures create(
            KubernetesClient client,
            EventRecorder eventRecorder,
            ClusterResourceManager clusterResourceManager,
            AutoscalerPlugins plugins) {

        var stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(client));
        var metricCollector = new RestApiMetricsCollector<>(stateStore);

        return new AutoFeatures(
                AutoscalerFactory.create(
                        eventRecorder,
                        clusterResourceManager,
                        plugins,
                        stateStore,
                        metricCollector),
                AutoSuspenderFactory.create(
                        eventRecorder, new SharedMetricCollector<>(metricCollector, stateStore)),
                AutoResumerFactory.create(eventRecorder));
    }
}
