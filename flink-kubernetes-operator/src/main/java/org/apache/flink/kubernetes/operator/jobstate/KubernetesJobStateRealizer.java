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

import org.apache.flink.autoscaler.jobstate.JobStateRealizer;
import org.apache.flink.kubernetes.operator.api.spec.JobState;

import io.javaoperatorsdk.operator.processing.event.ResourceID;

/**
 * The Kubernetes implementation of JobStateRealizer. It sets the job state on the in-memory spec of
 * the resource, which the reconciler then acts on like on any other spec change.
 */
public class KubernetesJobStateRealizer<Context extends KubernetesJobStateContext>
        implements JobStateRealizer<ResourceID, Context> {

    @Override
    public void realizeSuspended(Context ctx) {
        setJobState(ctx, JobState.SUSPENDED);
    }

    @Override
    public void realizeRunning(Context ctx) {
        setJobState(ctx, JobState.RUNNING);
    }

    private void setJobState(Context ctx, JobState state) {
        ctx.getResourceContext().getResource().getSpec().getJob().setState(state);
    }
}
