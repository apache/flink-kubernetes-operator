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

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.jobstate.JobStateOverrideUtils;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateContext;

import io.javaoperatorsdk.operator.processing.event.ResourceID;
import lombok.Getter;

import javax.annotation.Nullable;

import java.time.Instant;

/** An implementation of JobAutoSuspendContext for Kubernetes. */
public class KubernetesJobAutoSuspendContext extends JobAutoSuspendContext<ResourceID>
        implements KubernetesJobStateContext {

    @Getter private final FlinkResourceContext<?> resourceContext;

    public KubernetesJobAutoSuspendContext(FlinkResourceContext<?> resourceContext) {
        super(
                ResourceID.fromResource(resourceContext.getResource()),
                resourceContext.getObserveConfig(),
                JobStateOverrideUtils.getRequestedState(resourceContext.getResource()),
                getRunningSince(resourceContext.getResource()));
        this.resourceContext = resourceContext;
    }

    @Nullable
    private static Instant getRunningSince(AbstractFlinkResource<?, ?> resource) {
        var jobStatus = resource.getStatus().getJobStatus();
        if (jobStatus.getState() != JobStatus.RUNNING
                || jobStatus.getUpdateTime() == null
                || !JobStateOverrideUtils.isSteadilyDeployed(resource, JobState.RUNNING)) {
            return null;
        }
        return Instant.ofEpochMilli(Long.parseLong(jobStatus.getUpdateTime()));
    }
}
