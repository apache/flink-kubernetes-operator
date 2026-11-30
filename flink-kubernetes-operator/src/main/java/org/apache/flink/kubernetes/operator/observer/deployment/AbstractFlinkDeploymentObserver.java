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

package org.apache.flink.kubernetes.operator.observer.deployment;

import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.status.TaskManagerInfo;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.observer.AbstractClusterDeploymentObserver;
import org.apache.flink.kubernetes.operator.service.AbstractFlinkService;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.FlinkUtils;

import io.fabric8.kubernetes.api.model.PodList;

import java.util.Map;

/** Base observer for session and application clusters. */
public abstract class AbstractFlinkDeploymentObserver
        extends AbstractClusterDeploymentObserver<FlinkDeployment> {

    public AbstractFlinkDeploymentObserver(EventRecorder eventRecorder) {
        super(eventRecorder);
    }

    @Override
    protected Map<String, String> getClusterInfo(FlinkDeployment flinkApp) {
        return flinkApp.getStatus().getClusterInfo();
    }

    @Override
    protected void observeClusterResources(FlinkResourceContext<FlinkDeployment> ctx) {
        var flinkApp = ctx.getResource();
        var conf = ctx.getObserveConfig();
        try {
            int replicas = ctx.getFlinkService().getTaskManagerReplicas(conf);
            var clusterInfo = flinkApp.getStatus().getClusterInfo();
            clusterInfo.put(
                    AbstractFlinkService.FIELD_NAME_TOTAL_CPU,
                    String.valueOf(FlinkUtils.calculateClusterCpuUsage(conf, replicas)));
            clusterInfo.put(
                    AbstractFlinkService.FIELD_NAME_TOTAL_MEMORY,
                    String.valueOf(FlinkUtils.calculateClusterMemoryUsage(conf, replicas)));
            logger.debug("ClusterInfo: {}", clusterInfo);

            var labelSelector =
                    FlinkUtils.getTaskManagerLabelSelector(flinkApp.getMetadata().getName());
            flinkApp.getStatus().setTaskManager(new TaskManagerInfo(labelSelector, replicas));
        } catch (Exception e) {
            logger.warn("Exception while fetching TaskManager info", e);
        }
    }

    @Override
    protected PodList getJmPodList(FlinkResourceContext<FlinkDeployment> ctx) {
        return ctx.getFlinkService().getJmPodList(ctx.getResource(), ctx.getObserveConfig());
    }

    @Override
    protected String getJmDescription() {
        return "JobManager";
    }
}
