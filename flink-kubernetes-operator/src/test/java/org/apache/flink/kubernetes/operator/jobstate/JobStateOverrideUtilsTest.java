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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.status.JobStateOverrideStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for {@link JobStateOverrideUtils}. */
public class JobStateOverrideUtilsTest {

    private FlinkDeployment deployment;

    @BeforeEach
    public void setup() {
        deployment = TestUtils.buildApplicationCluster();
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());
    }

    @Test
    public void testOverrideReplacesTheJobStateOfTheSpec() {
        override(JobState.SUSPENDED);

        JobStateOverrideUtils.applyOverride(deployment);

        assertEquals(JobState.SUSPENDED, deployment.getSpec().getJob().getState());
        assertEquals(JobState.SUSPENDED, overriddenState());
        assertEquals(DesiredJobState.RUNNING, JobStateOverrideUtils.getRequestedState(deployment));
        assertTrue(JobStateOverrideUtils.isSuspendOverridden(deployment));
    }

    @Test
    public void testOverrideIsDroppedWhenTheSpecRequestsTheSameState() {
        override(JobState.SUSPENDED);
        deployment.getSpec().getJob().setState(JobState.SUSPENDED);

        JobStateOverrideUtils.applyOverride(deployment);

        assertEquals(JobState.SUSPENDED, deployment.getSpec().getJob().getState());
        assertNull(overriddenState());
        assertEquals(
                DesiredJobState.SUSPENDED, JobStateOverrideUtils.getRequestedState(deployment));
        assertFalse(JobStateOverrideUtils.isSuspendOverridden(deployment));
    }

    @Test
    public void testSpecIsFollowedWithoutOverride() {
        JobStateOverrideUtils.applyOverride(deployment);

        assertEquals(JobState.RUNNING, deployment.getSpec().getJob().getState());
        assertEquals(DesiredJobState.RUNNING, JobStateOverrideUtils.getRequestedState(deployment));
    }

    @Test
    public void testSteadilyDeployed() {
        assertTrue(JobStateOverrideUtils.isSteadilyDeployed(deployment, JobState.RUNNING));
        assertFalse(JobStateOverrideUtils.isSteadilyDeployed(deployment, JobState.SUSPENDED));

        deployment.getStatus().getReconciliationStatus().setState(ReconciliationState.UPGRADING);
        assertFalse(JobStateOverrideUtils.isSteadilyDeployed(deployment, JobState.RUNNING));
    }

    @Test
    public void testBlueGreenChildIsNeverSteadilyDeployed() {
        deployment
                .getMetadata()
                .setOwnerReferences(
                        List.of(
                                new OwnerReferenceBuilder()
                                        .withKind(
                                                HasMetadata.getKind(FlinkBlueGreenDeployment.class))
                                        .withName("parent")
                                        .build()));

        assertFalse(JobStateOverrideUtils.isSteadilyDeployed(deployment, JobState.RUNNING));
    }

    private void override(JobState state) {
        deployment
                .getStatus()
                .getJobStatus()
                .setStateOverride(JobStateOverrideStatus.builder().state(state).build());
    }

    private JobState overriddenState() {
        return deployment.getStatus().getJobStatus().getStateOverride().getState();
    }
}
