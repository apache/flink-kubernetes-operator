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

import org.apache.flink.api.common.JobID;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.observer.ClusterHealthObserver;
import org.apache.flink.kubernetes.operator.observer.JobStatusObserver;
import org.apache.flink.kubernetes.operator.observer.SnapshotObserver;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.service.AbstractFlinkService;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_CLUSTER_HEALTH_CHECK_ENABLED;

/** The observer of {@link org.apache.flink.kubernetes.operator.api.Mode#APPLICATION} cluster. */
public class ApplicationObserver extends AbstractFlinkDeploymentObserver {

    private final SnapshotObserver<FlinkDeployment, FlinkDeploymentStatus> savepointObserver;
    private final JobStatusObserver<FlinkDeployment> jobStatusObserver;

    private final ClusterHealthObserver clusterHealthObserver;

    public ApplicationObserver(EventRecorder eventRecorder) {
        super(eventRecorder);
        this.savepointObserver = new SnapshotObserver<>(eventRecorder);
        this.jobStatusObserver = new JobStatusObserver<>(eventRecorder);
        this.clusterHealthObserver = new ClusterHealthObserver();
    }

    @Override
    protected void observeJob(FlinkResourceContext<FlinkDeployment> ctx) {
        logger.debug("Observing application job");
        boolean jobFound = jobStatusObserver.observe(ctx);
        if (jobFound) {
            var observeConfig = ctx.getObserveConfig();
            savepointObserver.observeSavepointStatus(ctx);
            savepointObserver.observeCheckpointStatus(ctx);
            observeStateSize(ctx);
            if (observeConfig.get(OPERATOR_CLUSTER_HEALTH_CHECK_ENABLED)
                    && !ReconciliationUtils.isJobInTerminalState(ctx.getResource().getStatus())) {
                clusterHealthObserver.observe(ctx, ctx.getResource().getStatus().getClusterInfo());
            }
        }
    }

    private void observeStateSize(FlinkResourceContext<FlinkDeployment> ctx) {
        var status = ctx.getResource().getStatus();
        try {
            ctx.getFlinkService()
                    .getStateSize(
                            ctx.getObserveConfig(),
                            JobID.fromHexString(status.getJobStatus().getJobId()))
                    .ifPresent(
                            stateSize ->
                                    status.getClusterInfo()
                                            .put(
                                                    AbstractFlinkService.FIELD_NAME_STATE_SIZE,
                                                    String.valueOf(stateSize)));
        } catch (Exception e) {
            logger.warn("Exception while fetching the state size", e);
        }
    }
}
