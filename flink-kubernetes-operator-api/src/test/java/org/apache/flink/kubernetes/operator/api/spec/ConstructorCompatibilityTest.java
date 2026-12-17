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

package org.apache.flink.kubernetes.operator.api.spec;

import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentReconciliationStatus;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.JobManagerDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.TaskManagerInfo;

import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ConstructorCompatibilityTest {
    @Test
    void legacySpecConstructorRemainsAvailable() throws Exception {
        final var spec =
                FlinkDeploymentSpec.class
                        .getConstructor(
                                String.class,
                                String.class,
                                String.class,
                                FlinkVersion.class,
                                IngressSpec.class,
                                PodTemplateSpec.class,
                                JobManagerSpec.class,
                                TaskManagerSpec.class,
                                Map.class,
                                KubernetesDeploymentMode.class)
                        .newInstance(
                                "image",
                                "policy",
                                "account",
                                FlinkVersion.v1_20,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null);
        assertThat(spec.getImage()).isEqualTo("image");
        assertThat(spec.getHttpRoute()).isNull();
    }

    @Test
    void legacyStatusConstructorRemainsAvailable() throws Exception {
        final var status =
                FlinkDeploymentStatus.class
                        .getConstructor(
                                Map.class,
                                JobManagerDeploymentStatus.class,
                                FlinkDeploymentReconciliationStatus.class,
                                TaskManagerInfo.class,
                                List.class)
                        .newInstance(
                                Map.of("key", "value"),
                                JobManagerDeploymentStatus.MISSING,
                                null,
                                null,
                                List.of());
        assertThat(status.getClusterInfo()).containsEntry("key", "value");
        assertThat(status.getHttpRouteManaged()).isNull();
    }
}
