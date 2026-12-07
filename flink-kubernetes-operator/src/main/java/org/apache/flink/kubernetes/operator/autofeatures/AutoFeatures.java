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

import org.apache.flink.autoscaler.JobAutoScaler;
import org.apache.flink.autoscaler.autoresume.JobAutoResumer;
import org.apache.flink.autoscaler.autosuspend.JobAutoSuspender;
import org.apache.flink.kubernetes.operator.autoresume.KubernetesJobAutoResumeContext;
import org.apache.flink.kubernetes.operator.autoscaler.KubernetesJobAutoScalerContext;
import org.apache.flink.kubernetes.operator.autosuspend.KubernetesJobAutoSuspendContext;

import io.javaoperatorsdk.operator.processing.event.ResourceID;
import lombok.Value;

/** The features that act on a job automatically, wired for Kubernetes. */
@Value
public class AutoFeatures {

    JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext> autoscaler;

    JobAutoSuspender<ResourceID, KubernetesJobAutoSuspendContext> autoSuspender;

    JobAutoResumer<ResourceID, KubernetesJobAutoResumeContext> autoResumer;
}
