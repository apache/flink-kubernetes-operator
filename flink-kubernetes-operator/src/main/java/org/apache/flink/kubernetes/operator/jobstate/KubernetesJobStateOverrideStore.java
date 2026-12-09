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

import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.jobstate.JobStateOverrideStore;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.status.JobStateOverrideStatus;

import io.javaoperatorsdk.operator.processing.event.ResourceID;

import javax.annotation.Nullable;

import java.time.Instant;

/**
 * A JobStateOverrideStore which keeps the override in the status of the Flink resource. The status
 * is patched by the reconciler right after the feature ran, before it acts on the job state.
 */
public class KubernetesJobStateOverrideStore<Context extends KubernetesJobStateContext>
        implements JobStateOverrideStore<ResourceID, Context> {

    @Override
    public JobStateOverride get(Context ctx) {
        var status = ctx.getResourceContext().getResource().getStatus().getJobStatus();
        var stored = status.getStateOverride();
        if (stored == null) {
            return new JobStateOverride();
        }
        return JobStateOverride.builder()
                .state(
                        stored.getState() == null
                                ? null
                                : DesiredJobState.valueOf(stored.getState().name()))
                .idleSince(toInstant(stored.getIdleSince()))
                .lastSuspendTime(toInstant(stored.getLastSuspendTime()))
                .lastSuspendReason(stored.getLastSuspendReason())
                .lastResumeTime(toInstant(stored.getLastResumeTime()))
                .lastResumeReason(stored.getLastResumeReason())
                .expired(stored.isExpired())
                .build();
    }

    @Override
    public void store(Context ctx, JobStateOverride override) {
        var status = ctx.getResourceContext().getResource().getStatus().getJobStatus();
        status.setStateOverride(
                JobStateOverrideStatus.builder()
                        .state(
                                override.getState() == null
                                        ? null
                                        : JobState.valueOf(override.getState().name()))
                        .idleSince(toString(override.getIdleSince()))
                        .lastSuspendTime(toString(override.getLastSuspendTime()))
                        .lastSuspendReason(override.getLastSuspendReason())
                        .lastResumeTime(toString(override.getLastResumeTime()))
                        .lastResumeReason(override.getLastResumeReason())
                        .expired(override.isExpired())
                        .build());
    }

    @Nullable
    private static Instant toInstant(@Nullable String timestamp) {
        return timestamp == null ? null : Instant.parse(timestamp);
    }

    @Nullable
    private static String toString(@Nullable Instant timestamp) {
        return timestamp == null ? null : timestamp.toString();
    }
}
