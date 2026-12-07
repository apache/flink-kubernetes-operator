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

import org.apache.flink.autoscaler.event.AutoScalerEventHandler.Type;
import org.apache.flink.autoscaler.jobstate.JobStateEventHandler;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import io.javaoperatorsdk.operator.processing.event.ResourceID;

/** An event handler which posts the job state events to the Kubernetes events API. */
public class KubernetesJobStateEventHandler<Context extends KubernetesJobStateContext>
        implements JobStateEventHandler<ResourceID, Context> {

    private final EventRecorder eventRecorder;

    public KubernetesJobStateEventHandler(EventRecorder eventRecorder) {
        this.eventRecorder = eventRecorder;
    }

    @Override
    public void handleEvent(Context ctx, Type type, String reason, String message) {
        var resourceContext = ctx.getResourceContext();
        eventRecorder.triggerEvent(
                resourceContext.getResource(),
                EventRecorder.Type.valueOf(type.name()),
                reason,
                message,
                EventRecorder.Component.Job,
                resourceContext.getKubernetesClient());
    }
}
