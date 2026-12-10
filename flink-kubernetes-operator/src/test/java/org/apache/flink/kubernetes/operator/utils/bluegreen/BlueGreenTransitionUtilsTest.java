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

package org.apache.flink.kubernetes.operator.utils.bluegreen;

import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.spec.ConfigObjectNode;
import org.apache.flink.kubernetes.operator.api.spec.FlinkBlueGreenDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentTemplateSpec;
import org.apache.flink.kubernetes.operator.api.spec.GateSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.FlinkBlueGreenDeploymentStatus;
import org.apache.flink.kubernetes.operator.controller.bluegreen.BlueGreenContext;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;

import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.BLUEGREEN_DEPLOYMENT_DELETION_DELAY;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.BLUEGREEN_GATE_TIMEOUT;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for {@link BlueGreenTransitionUtils} config validation. */
public class BlueGreenTransitionUtilsTest {

    @Test
    public void testValidate_gateDisabled_skipsValidation() {
        BlueGreenContext context = buildContext(false);
        Optional<String> result = BlueGreenTransitionUtils.validateGateConfig(context);
        assertFalse(result.isPresent());
    }

    @Test
    public void testValidate_gateEnabled_needsNoStrategyConfig() {
        // The job places the gate in its code, so the spec declares nothing about it
        BlueGreenContext context = buildContext(true);
        Optional<String> result = BlueGreenTransitionUtils.validateGateConfig(context);
        assertFalse(result.isPresent(), result.orElse(""));
    }

    @Test
    public void testValidate_gateTimeoutNotLongerThanDeletionDelay_returnsError() {
        BlueGreenContext context = buildContext(true);
        var configuration = context.getBgDeployment().getSpec().getConfiguration();
        configuration.put(BLUEGREEN_GATE_TIMEOUT.key(), "60000");
        configuration.put(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), "60000");

        Optional<String> result = BlueGreenTransitionUtils.validateGateConfig(context);
        assertTrue(result.isPresent());
        assertTrue(result.get().contains("must be longer than"), result.get());

        configuration.put(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), "59999");
        assertFalse(BlueGreenTransitionUtils.validateGateConfig(context).isPresent());
    }

    @Test
    public void testValidate_deletionDelayUnset_returnsError() {
        BlueGreenContext context = buildContext(true);
        var configuration = context.getBgDeployment().getSpec().getConfiguration();
        configuration.remove(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key());

        // The default 0 ms is a cutover right at the old deployment's watermark, which is too
        // early unless the job's event times never go backwards, so it must be chosen explicitly
        Optional<String> result = BlueGreenTransitionUtils.validateGateConfig(context);
        assertTrue(result.isPresent());
        assertTrue(result.get().contains(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key()), result.get());
        assertTrue(result.get().contains("out-of-orderness"), result.get());

        configuration.put(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), "0ms");
        assertFalse(BlueGreenTransitionUtils.validateGateConfig(context).isPresent());
    }

    @Test
    public void testValidate_statelessUpgradeMode_returnsError() {
        BlueGreenContext context = buildContext(true);
        context.getBgDeployment()
                .getSpec()
                .getTemplate()
                .getSpec()
                .getJob()
                .setUpgradeMode(UpgradeMode.STATELESS);

        Optional<String> result = BlueGreenTransitionUtils.validateGateConfig(context);
        assertTrue(result.isPresent());
        assertTrue(result.get().contains("not STATELESS"), result.get());
        assertTrue(result.get().endsWith("Otherwise data loss may occur."), result.get());
    }

    // ==================== Helpers ====================

    private static BlueGreenContext buildContext(boolean gateEnabled) {
        var deployment = new FlinkBlueGreenDeployment();
        deployment.setMetadata(
                new ObjectMetaBuilder()
                        .withName("test-app")
                        .withNamespace("test-ns")
                        .withUid(UUID.randomUUID().toString())
                        .build());

        var flinkDeploymentSpec =
                FlinkDeploymentSpec.builder()
                        .flinkConfiguration(new ConfigObjectNode())
                        .job(JobSpec.builder().upgradeMode(UpgradeMode.LAST_STATE).build())
                        .build();

        // The gate rejects an unset deletion delay, as a test above checks
        var configuration = new HashMap<String, String>();
        configuration.put(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), "0ms");
        var bgDeploymentSpec =
                new FlinkBlueGreenDeploymentSpec(
                        configuration,
                        null,
                        gateEnabled ? new GateSpec(true) : null,
                        FlinkDeploymentTemplateSpec.builder().spec(flinkDeploymentSpec).build());

        deployment.setSpec(bgDeploymentSpec);
        deployment.setStatus(new FlinkBlueGreenDeploymentStatus());
        return new BlueGreenContext(deployment, deployment.getStatus(), null, null, null);
    }
}
