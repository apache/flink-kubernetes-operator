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

package org.apache.flink.kubernetes.operator.jobstate;

import org.apache.flink.autoscaler.config.AutoResumeOptions;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;

import io.fabric8.kubernetes.api.model.HasMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;

/**
 * Utilities for the job state override, the job state the operator enforces in place of the one in
 * the spec. The override lives in the resource status and is applied to the in-memory spec only,
 * the spec on the API server is never changed.
 */
public class JobStateOverrideUtils {

    private static final Logger LOG = LoggerFactory.getLogger(JobStateOverrideUtils.class);

    private static final String BLUE_GREEN_KIND =
            HasMetadata.getKind(FlinkBlueGreenDeployment.class);

    public static void applyOverride(AbstractFlinkResource<?, ?> resource) {
        var job = resource.getSpec().getJob();
        var override = resource.getStatus().getJobStatus().getStateOverride();
        if (job == null || override == null || override.getState() == null) {
            return;
        }

        // The spec is still the one of the user here. If it asks for the enforced state itself,
        // the user took over and the override is dropped.
        if (job.getState() == override.getState()) {
            LOG.info(
                    "The spec requests the {} job state, following the spec again", job.getState());
            override.setState(null);
            override.setExpired(false);
        } else {
            job.setState(override.getState());
        }
    }

    public static DesiredJobState getRequestedState(AbstractFlinkResource<?, ?> resource) {
        var specState = resource.getSpec().getJob().getState();
        var override = resource.getStatus().getJobStatus().getStateOverride();
        if (override == null || override.getState() == null) {
            return toDesiredState(specState);
        }
        // An override only exists while it differs from the requested state
        return override.getState() == JobState.SUSPENDED
                ? DesiredJobState.RUNNING
                : DesiredJobState.SUSPENDED;
    }

    public static boolean isSteadilyDeployed(AbstractFlinkResource<?, ?> resource, JobState state) {
        var reconciliationStatus = resource.getStatus().getReconciliationStatus();
        return reconciliationStatus.getState() == ReconciliationState.DEPLOYED
                && reconciliationStatus.deserializeLastReconciledSpec().getJob().getState() == state
                && !isBlueGreenChild(resource);
    }

    public static boolean isSuspendOverridden(AbstractFlinkResource<?, ?> resource) {
        var override = resource.getStatus().getJobStatus().getStateOverride();
        return override != null && override.getState() == JobState.SUSPENDED;
    }

    public static Optional<Duration> getResumeReconcileInterval(FlinkResourceContext<?> ctx) {
        var resource = ctx.getResource();
        if (resource.getSpec().getJob() == null
                || resource.getStatus().getReconciliationStatus().isBeforeFirstDeployment()
                || !isSteadilyDeployed(resource, JobState.SUSPENDED)) {
            return Optional.empty();
        }
        var conf = ctx.getObserveConfig();
        // Only for a job that auto-resume would act on, the same scope as in the resumer
        boolean resumable =
                conf.get(AutoResumeOptions.AUTO_RESUME_ENABLED)
                        && (isSuspendOverridden(resource)
                                || conf.get(AutoResumeOptions.MANUAL_SUSPEND_ENABLED));
        return resumable
                ? conf.getOptional(AutoResumeOptions.RECONCILE_INTERVAL)
                : Optional.empty();
    }

    private static boolean isBlueGreenChild(AbstractFlinkResource<?, ?> resource) {
        return resource.getMetadata().getOwnerReferences().stream()
                .anyMatch(owner -> BLUE_GREEN_KIND.equals(owner.getKind()));
    }

    private static DesiredJobState toDesiredState(JobState state) {
        return state == JobState.SUSPENDED ? DesiredJobState.SUSPENDED : DesiredJobState.RUNNING;
    }
}
