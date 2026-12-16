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

package org.apache.flink.kubernetes.operator.controller;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.ConfigObjectNode;
import org.apache.flink.kubernetes.operator.api.spec.FlinkBlueGreenDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentTemplateSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkVersion;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.api.spec.IngressSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobManagerSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.Resource;
import org.apache.flink.kubernetes.operator.api.spec.TaskManagerSpec;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.FlinkBlueGreenDeploymentState;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.api.utils.SpecUtils;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.health.CanaryResourceManager;
import org.apache.flink.kubernetes.operator.metrics.MetricManager;
import org.apache.flink.kubernetes.operator.utils.IngressUtils;
import org.apache.flink.kubernetes.operator.utils.StatusRecorder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.StatusBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.Ingress;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.apache.flink.configuration.StateRecoveryOptions.SAVEPOINT_PATH;
import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.SAMPLE_JAR;
import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.TEST_DEPLOYMENT_NAME;
import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.TEST_NAMESPACE;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.BLUEGREEN_ABORT_GRACE_PERIOD;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.BLUEGREEN_DEPLOYMENT_DELETION_DELAY;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.BLUEGREEN_RECONCILIATION_RESCHEDULING_INTERVAL;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_MANAGE_INGRESS;
import static org.apache.flink.kubernetes.operator.utils.bluegreen.BlueGreenUtils.instantStrToMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link FlinkBlueGreenDeploymentController} tests. */
@EnableKubernetesMockClient(crud = true)
public class FlinkBlueGreenDeploymentControllerTest {

    public static final String SERVICE_ACCOUNT = "flink-operator";
    public static final String FLINK_VERSION = "latest";
    public static final String IMAGE = String.format("flink:%s", FLINK_VERSION);
    public static final String IMAGE_POLICY = "IfNotPresent";

    private static final String CUSTOM_CONFIG_FIELD = "custom-configuration-field";
    private static final int DEFAULT_DELETION_DELAY_VALUE = 500;
    private static final int ALT_DELETION_DELAY_VALUE = 1000;
    private static final int MINIMUM_ABORT_GRACE_PERIOD = 1000;
    private static final String TEST_CHECKPOINT_PATH = "/tmp/checkpoints";
    private static final String TEST_INITIAL_SAVEPOINT_PATH = "/tmp/savepoints";
    private static final String BLUE_CLUSTER_ID = TEST_DEPLOYMENT_NAME + "-blue";
    private static final String GREEN_CLUSTER_ID = TEST_DEPLOYMENT_NAME + "-green";
    private static final String REST_SVC_NAME_SUFFIX = "-rest";
    private static final String GATEWAY_GROUP = "gateway.networking.k8s.io";
    private static final String GATEWAY_CONTROLLER = "example.com/gateway-controller";
    private static final String GATEWAY_NAME = "flink-gateway";
    private static final String GATEWAY_NAMESPACE = "gateways";
    private static final String GATEWAY_LISTENER = "https";
    private static final String ROUTE_HOSTNAME = "flink.example.com";
    private static final int ROUTE_REST_PORT = 8085;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final ResourceDefinitionContext HTTP_ROUTE =
            new ResourceDefinitionContext.Builder()
                    .withGroup(GATEWAY_GROUP)
                    .withVersion("v1")
                    .withKind("HTTPRoute")
                    .withPlural("httproutes")
                    .withNamespaced(true)
                    .build();
    private final FlinkConfigManager configManager = new FlinkConfigManager(new Configuration());
    private TestingFlinkService flinkService;
    private Context<FlinkBlueGreenDeployment> context;
    private TestingFlinkBlueGreenDeploymentController testController;

    private KubernetesClient kubernetesClient;
    private KubernetesMockServer mockServer;

    @BeforeEach
    public void setup() {
        flinkService = new TestingFlinkService(kubernetesClient);
        context = flinkService.getContext();
        testController = new TestingFlinkBlueGreenDeploymentController(configManager, flinkService);
    }

    @Test
    public void verifyCanaryIsNotReconciled() throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        FlinkVersion.v1_20,
                        null,
                        UpgradeMode.STATELESS);
        blueGreenDeployment
                .getMetadata()
                .setLabels(Map.of(CanaryResourceManager.CANARY_LABEL, "true"));
        kubernetesClient.resource(blueGreenDeployment).create();

        var rs = reconcile(blueGreenDeployment);
        assertTrue(rs.updateControl.isNoUpdate());
        assertNull(rs.reconciledStatus);
        assertTrue(getFlinkDeployments().isEmpty());
    }

    @ParameterizedTest
    @MethodSource("flinkVersionsAndSavepointPaths")
    public void verifyBasicDeployment(FlinkVersion flinkVersion, String initialSavepointPath)
            throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        initialSavepointPath,
                        UpgradeMode.STATELESS);
        executeBasicDeployment(flinkVersion, blueGreenDeployment, true, initialSavepointPath);
    }

    @ParameterizedTest
    @MethodSource("flinkVersionsAndSavepointPathsAndUpgradeModes")
    public void verifyBasicTransition(
            FlinkVersion flinkVersion, String initialSavepointPath, UpgradeMode upgradeMode)
            throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME, TEST_NAMESPACE, flinkVersion, null, upgradeMode);
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        // Simulate a change in the spec to trigger a Green deployment
        String customValue = UUID.randomUUID().toString();
        simulateChangeInSpec(
                rs.deployment, customValue, ALT_DELETION_DELAY_VALUE, initialSavepointPath);

        var expectedSavepointPath = initialSavepointPath;

        if (upgradeMode != UpgradeMode.STATELESS) {
            // In this case there will ALWAYS be a savepoint generated with this value,
            // regardless of the initialSavepointPath
            expectedSavepointPath = "savepoint_1";
            rs = handleSavepoint(rs);
        }

        // Transitioning to the Green deployment

        testTransitionToGreen(rs, customValue, expectedSavepointPath);
    }

    @Nonnull
    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult handleSavepoint(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs)
            throws Exception {

        var triggers = flinkService.getSavepointTriggers();
        triggers.clear();

        rs = reconcile(rs.deployment);

        // Simulating a pending savepoint
        triggers.put(rs.deployment.getStatus().getSavepointTriggerId(), false);

        // Should be in SAVEPOINTING_BLUE state first
        assertEquals(
                FlinkBlueGreenDeploymentState.SAVEPOINTING_BLUE,
                rs.reconciledStatus.getBlueGreenState());
        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(rs.updateControl.getScheduleDelay().isPresent());

        // This next reconciliation should continue waiting on the pending savepoint
        rs = reconcile(rs.deployment);

        // NOTE: internally the above reconcile call invokes the fetchSavepointInfo on the trigger,
        // the TestFlinkService automatically sets it to "true" (completed)

        assertTrue(rs.updateControl.isNoUpdate());
        assertTrue(rs.updateControl.getScheduleDelay().isPresent());

        // Completing the savepoint
        triggers.put(rs.deployment.getStatus().getSavepointTriggerId(), true);

        // This next reconciliation should move on to the next state
        rs = reconcile(rs.deployment);

        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE, rs.reconciledStatus.getBlueGreenState());
        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(rs.updateControl.getScheduleDelay().isPresent());
        return rs;
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySavepointRedeployNonceTriggersTransitionWithInitialSavepointPath(
            FlinkVersion flinkVersion) throws Exception {
        // Start with SAVEPOINT upgrade mode so normally a savepoint would be taken
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.SAVEPOINT);
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        // Set initialSavepointPath and bump savepointRedeployNonce
        String userSpecifiedSavepoint = "s3://bucket/my-specific-savepoint";
        rs.deployment
                .getSpec()
                .getTemplate()
                .getSpec()
                .getJob()
                .setInitialSavepointPath(userSpecifiedSavepoint);
        rs.deployment.getSpec().getTemplate().getSpec().getJob().setSavepointRedeployNonce(12345L);
        rs.deployment
                .getSpec()
                .getConfiguration()
                .put(
                        BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(),
                        String.valueOf(ALT_DELETION_DELAY_VALUE));
        kubernetesClient.resource(rs.deployment).createOrReplace();

        // Reconcile - should skip savepointing and go directly to transition
        rs = reconcile(rs.deployment);

        // Verify: Should be TRANSITIONING_TO_GREEN (not SAVEPOINTING_BLUE)
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN,
                rs.reconciledStatus.getBlueGreenState());

        // Verify: Green deployment should use the user-specified initialSavepointPath
        var flinkDeployments = getFlinkDeployments();
        assertEquals(2, flinkDeployments.size());
        assertEquals(
                userSpecifiedSavepoint,
                flinkDeployments.get(1).getSpec().getJob().getInitialSavepointPath());

        // Complete the transition
        simulateSuccessfulJobStart(flinkDeployments.get(1));
        rs = reconcile(rs.deployment);

        // Wait for deletion delay
        Thread.sleep(rs.updateControl.getScheduleDelay().get());
        reconcile(rs.deployment);

        // Verify Green is now active
        flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());

        rs = reconcile(rs.deployment);
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_GREEN,
                rs.reconciledStatus.getBlueGreenState());
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySuspendAndResumeInPlace(FlinkVersion flinkVersion) throws Exception {
        var rs = setupActiveBlueDeployment(flinkVersion);
        assertEquals(1, getFlinkDeployments().size());
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE,
                rs.reconciledStatus.getBlueGreenState(),
                "Should start as ACTIVE_BLUE");

        // Suspend in-place with spec change (parallelism bump)
        var deployment = rs.deployment;
        deployment.getSpec().getTemplate().getSpec().getJob().setState(JobState.SUSPENDED);
        deployment.getSpec().getTemplate().getSpec().getJob().setParallelism(5);
        kubernetesClient.resource(deployment).createOrReplace();

        rs = reconcile(deployment);
        deployment = rs.deployment;
        // Verify BG goes through TRANSITIONING_TO_BLUE state (unified patch mechanism)
        assertEquals(
                JobStatus.RECONCILING,
                rs.reconciledStatus.getJobStatus().getState(),
                "BG status should be RECONCILING after suspend initiated");
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_BLUE,
                rs.reconciledStatus.getBlueGreenState(),
                "Should go through TRANSITIONING_TO_BLUE during suspend");

        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size(), "Suspend should keep single child");
        var child = flinkDeployments.get(0);
        assertTrue(
                child.getMetadata().getName().endsWith("-blue"), "Child should be blue deployment");
        assertEquals(
                JobState.SUSPENDED,
                child.getSpec().getJob().getState(),
                "Child should be suspended");
        assertEquals(5, child.getSpec().getJob().getParallelism(), "Spec change should be applied");

        // Simulate child becoming suspended (lifecycleState is computed from lastReconciledSpec)
        simulateSuccessfulSuspend(child);
        rs = reconcile(deployment);
        deployment = rs.deployment;
        assertEquals(JobStatus.SUSPENDED, rs.reconciledStatus.getJobStatus().getState());
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE,
                rs.reconciledStatus.getBlueGreenState(),
                "Should finalize to ACTIVE_BLUE when suspended");

        // Resume in-place with another spec change
        deployment.getSpec().getTemplate().getSpec().getJob().setState(JobState.RUNNING);
        deployment.getSpec().getTemplate().getSpec().getJob().setParallelism(6);
        kubernetesClient.resource(deployment).createOrReplace();

        rs = reconcile(deployment);
        deployment = rs.deployment;
        // Resume also goes through TRANSITIONING_TO_BLUE (unified patch mechanism)
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_BLUE,
                rs.reconciledStatus.getBlueGreenState(),
                "Should go through TRANSITIONING_TO_BLUE during resume");
        // Persist the BG status update to kubernetes for the next reconcile
        kubernetesClient.resource(deployment).updateStatus();

        flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size(), "Resume should keep single child");
        child = flinkDeployments.get(0);
        assertTrue(
                child.getMetadata().getName().endsWith("-blue"),
                "Child should still be blue deployment");
        assertEquals(JobState.RUNNING, child.getSpec().getJob().getState(), "Child should resume");
        assertEquals(6, child.getSpec().getJob().getParallelism(), "Latest spec should be applied");

        // Simulate child becoming running and verify BG status syncs
        simulateSuccessfulJobStart(child);
        rs = reconcile(deployment);
        assertEquals(JobStatus.RUNNING, rs.reconciledStatus.getJobStatus().getState());
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE,
                rs.reconciledStatus.getBlueGreenState(),
                "Should finalize to ACTIVE_BLUE after resume");
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySuspendDuringTransitionIsBlockedUntilComplete(FlinkVersion flinkVersion)
            throws Exception {
        // Start with a running Blue deployment with longer abort grace period
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.STATELESS); // STATELESS to skip savepointing
        // Set longer abort grace period BEFORE deployment to avoid abort during transition test
        blueGreenDeployment
                .getSpec()
                .getConfiguration()
                .put(BLUEGREEN_ABORT_GRACE_PERIOD.key(), "60000");
        // Use zero deletion delay to avoid timing-based flakiness during transition completion
        blueGreenDeployment
                .getSpec()
                .getConfiguration()
                .put(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), "0");
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        // === TRIGGER TRANSITION ===
        rs.deployment.getSpec().getTemplate().getSpec().getJob().setParallelism(5);
        kubernetesClient.resource(rs.deployment).createOrReplace();

        // Reconcile - start transition to GREEN
        rs = reconcile(rs.deployment);

        // GREEN deployment should be created
        var flinkDeployments = getFlinkDeployments();
        assertEquals(2, flinkDeployments.size());

        // === SUSPEND DURING TRANSITION ===
        rs.deployment.getSpec().getTemplate().getSpec().getJob().setState(JobState.SUSPENDED);
        kubernetesClient.resource(rs.deployment).createOrReplace();

        // Reconcile - suspend should be BLOCKED, transition continues
        rs = reconcile(rs.deployment);

        // GREEN deployment should NOT be suspended yet
        flinkDeployments = getFlinkDeployments();
        var greenDeployment =
                flinkDeployments.stream()
                        .filter(fd -> fd.getMetadata().getName().endsWith("-green"))
                        .findFirst()
                        .orElseThrow();
        assertEquals(JobState.RUNNING, greenDeployment.getSpec().getJob().getState());

        // === TRANSITION COMPLETES ===
        // Simulate GREEN becoming ready
        simulateSuccessfulJobStart(greenDeployment);

        // Reconcile to complete transition and process pending suspend
        // (sets timestamp, deletes BLUE, finalizes to ACTIVE_GREEN, then processes suspend
        // via TRANSITIONING_TO_GREEN)
        for (int i = 0; i < 5; i++) {
            rs = reconcile(rs.deployment);
        }
        // Persist the BG status update to kubernetes for the next reconcile
        kubernetesClient.resource(rs.deployment).updateStatus();

        // GREEN should now be suspended in spec (via patchFlinkDeployment)
        flinkDeployments = getFlinkDeployments();
        greenDeployment =
                flinkDeployments.stream()
                        .filter(fd -> fd.getMetadata().getName().endsWith("-green"))
                        .findFirst()
                        .orElseThrow();
        assertEquals(JobState.SUSPENDED, greenDeployment.getSpec().getJob().getState());

        // Simulate GREEN child becoming suspended (lifecycleState is computed from
        // lastReconciledSpec)
        simulateSuccessfulSuspend(greenDeployment);

        // Reconcile - finalizeSuspendedDeployment should set BG job status to SUSPENDED
        rs = reconcile(rs.deployment);
        assertEquals(JobStatus.SUSPENDED, rs.reconciledStatus.getJobStatus().getState());
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_GREEN,
                rs.reconciledStatus.getBlueGreenState());
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyFailureBeforeTransition(FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        TEST_INITIAL_SAVEPOINT_PATH,
                        UpgradeMode.STATELESS);
        var rs =
                executeBasicDeployment(
                        flinkVersion, blueGreenDeployment, false, TEST_INITIAL_SAVEPOINT_PATH);

        // Simulate a change in the spec to trigger a Blue deployment
        simulateChangeInSpec(rs.deployment, UUID.randomUUID().toString(), 0, null);

        // Simulate a failure in the running deployment
        simulateJobFailure(getFlinkDeployments().get(0));

        // Initiate the Green deployment
        var minReconciliationTs = System.currentTimeMillis() - 1;
        rs = reconcile(rs.deployment);

        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(
                minReconciliationTs
                        < instantStrToMillis(rs.reconciledStatus.getLastReconciledTimestamp()));

        assertFailingJobStatus(rs);

        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
        assertEquals(
                JobStatus.RECONCILING,
                flinkDeployments.get(0).getStatus().getJobStatus().getState());
        assertEquals(
                ReconciliationState.UPGRADING,
                flinkDeployments.get(0).getStatus().getReconciliationStatus().getState());

        // No update
        rs = reconcile(rs.deployment);
        assertTrue(rs.updateControl.isNoUpdate());
    }

    @ParameterizedTest
    @MethodSource({"org.apache.flink.kubernetes.operator.TestUtils#flinkVersions"})
    public void verifyFailureDuringTransition(FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.STATELESS);

        // Overriding the maxNumRetries and Reschedule Interval
        var abortGracePeriodMs = 1200;
        var reconciliationReschedulingIntervalMs = 3000;
        Map<String, String> configuration = blueGreenDeployment.getSpec().getConfiguration();
        configuration.put(BLUEGREEN_ABORT_GRACE_PERIOD.key(), String.valueOf(abortGracePeriodMs));
        configuration.put(
                BLUEGREEN_RECONCILIATION_RESCHEDULING_INTERVAL.key(),
                String.valueOf(reconciliationReschedulingIntervalMs));

        var rs =
                executeBasicDeployment(
                        flinkVersion, blueGreenDeployment, false, TEST_INITIAL_SAVEPOINT_PATH);

        // Simulate a change in the spec to trigger a Blue deployment
        String customValue = UUID.randomUUID().toString();
        simulateChangeInSpec(rs.deployment, customValue, 0, null);

        // Initiate the Green deployment
        rs = reconcile(rs.deployment);

        // We should be TRANSITIONING_TO_GREEN at this point
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN,
                rs.reconciledStatus.getBlueGreenState());
        assertEquals(
                customValue,
                getFlinkConfigurationValue(
                        rs.deployment.getSpec().getTemplate().getSpec(), CUSTOM_CONFIG_FIELD));

        // Simulating the Blue deployment doesn't start correctly (status will remain the same)
        Long reschedDelayMs = 0L;
        for (int i = 0; i < 2; i++) {
            rs = reconcile(rs.deployment);
            assertTrue(rs.updateControl.isPatchStatus());
            assertFalse(rs.updateControl.isPatchResource());
            assertTrue(rs.updateControl.getScheduleDelay().isPresent());
            reschedDelayMs = rs.updateControl.getScheduleDelay().get();
            assertTrue(
                    reschedDelayMs == reconciliationReschedulingIntervalMs && reschedDelayMs > 0);
            assertTrue(
                    instantStrToMillis(rs.reconciledStatus.getAbortTimestamp())
                            > System.currentTimeMillis());
        }

        // Wait until the delay
        Thread.sleep(reschedDelayMs);

        // After the retries are exhausted
        rs = reconcile(rs.deployment);

        assertTrue(rs.updateControl.isPatchStatus());

        // The first job should be RUNNING, the second should be SUSPENDED
        assertFailingJobStatus(rs);
        // No longer TRANSITIONING_TO_GREEN and rolled back to ACTIVE_BLUE
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE, rs.reconciledStatus.getBlueGreenState());
        var flinkDeployments = getFlinkDeployments();
        assertEquals(2, flinkDeployments.size());
        assertEquals(
                JobStatus.RUNNING, flinkDeployments.get(0).getStatus().getJobStatus().getState());
        assertEquals(
                ReconciliationState.DEPLOYED,
                flinkDeployments.get(0).getStatus().getReconciliationStatus().getState());
        // The B/G controller changes the State = SUSPENDED, the actual suspension is done by the
        // FlinkDeploymentController
        assertEquals(JobState.SUSPENDED, flinkDeployments.get(1).getSpec().getJob().getState());
        assertEquals(
                ReconciliationState.UPGRADING,
                flinkDeployments.get(1).getStatus().getReconciliationStatus().getState());
        assertEquals(0, instantStrToMillis(rs.reconciledStatus.getAbortTimestamp()));
        // savepointTriggerId must be cleared on abort so the next transition
        // triggers a fresh savepoint instead of reusing a stale triggerId
        assertNull(rs.reconciledStatus.getSavepointTriggerId());

        // Simulate another change in the spec to trigger a redeployment
        customValue = UUID.randomUUID().toString();
        simulateChangeInSpec(rs.deployment, customValue, ALT_DELETION_DELAY_VALUE, null);

        // Initiate the redeployment
        testTransitionToGreen(rs, customValue, null);
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyGreenNotAbortedWhenNotReadyAfterBlueDeleted(FlinkVersion flinkVersion)
            throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.STATELESS);
        // Tiny abort grace so the abort deadline is already expired by the time Blue is deleted.
        var configuration = blueGreenDeployment.getSpec().getConfiguration();
        configuration.put(BLUEGREEN_ABORT_GRACE_PERIOD.key(), "1");
        configuration.put(BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), "0");

        blueGreenDeployment
                .getSpec()
                .setIngress(
                        IngressSpec.builder()
                                .template("{{name}}.{{namespace}}.example.com")
                                .className("nginx")
                                .build());

        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);
        assertIngressPointsToService(BLUE_CLUSTER_ID + REST_SVC_NAME_SUFFIX);

        // Trigger the transition to Green
        simulateChangeInSpec(rs.deployment, UUID.randomUUID().toString(), 0, null);
        rs = reconcile(rs.deployment);
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN,
                rs.reconciledStatus.getBlueGreenState());
        assertEquals(2, getFlinkDeployments().size());

        // Green becomes ready -> marks the ready timestamp and schedules deletion of Blue.
        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));

        // Reconcile until the (zero) deletion delay elapses: Blue is deleted at cutover and the
        // transition finalizes forward to ACTIVE_GREEN.
        var latestRs = new AtomicReference<>(rs);
        await().atMost(Duration.ofSeconds(10))
                .until(
                        () -> {
                            latestRs.set(reconcile(latestRs.get().deployment));
                            return latestRs.get().reconciledStatus.getBlueGreenState()
                                    == FlinkBlueGreenDeploymentState.ACTIVE_GREEN;
                        });
        rs = latestRs.get();

        assertEquals(1, getFlinkDeployments().size(), "Blue should be deleted at cutover");
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_GREEN,
                rs.reconciledStatus.getBlueGreenState(),
                "Transition must commit forward to ACTIVE_GREEN when Blue is deleted");
        assertEquals(
                0,
                instantStrToMillis(rs.reconciledStatus.getAbortTimestamp()),
                "Abort timer must be cleared once finalized");
        assertIngressPointsToService(GREEN_CLUSTER_ID + REST_SVC_NAME_SUFFIX);

        // Post-cutover restart: Green briefly goes not-ready
        simulateJobFailure(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs = reconcile(rs.deployment);

        assertEquals(1, getFlinkDeployments().size(), "Green must still exist");
        assertNotEquals(
                JobState.SUSPENDED,
                getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState(),
                "Green must not be suspended by a post-cutover not-ready blip");
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_GREEN,
                rs.reconciledStatus.getBlueGreenState(),
                "Must remain ACTIVE_GREEN; must not roll back after cutover");
    }

    /** Regression test: an aborted transition must reset the delete-Blue deletion delay. */
    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyReadyTimestampResetOnAbortPreventsPrematureBlueDelete(
            FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.SAVEPOINT);

        // Abort grace long enough to let Green be marked ready before any abort fires;
        // a non-trivial deletion delay so the delete-Blue wait is observable.
        var abortGracePeriodMs = 1500;
        var deletionDelayMs = 1000;
        Map<String, String> configuration = blueGreenDeployment.getSpec().getConfiguration();
        configuration.put(BLUEGREEN_ABORT_GRACE_PERIOD.key(), String.valueOf(abortGracePeriodMs));
        configuration.put(
                BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(), String.valueOf(deletionDelayMs));
        configuration.put(BLUEGREEN_RECONCILIATION_RESCHEDULING_INTERVAL.key(), "500");

        // 1) Bring up ACTIVE_BLUE.
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);
        assertEquals(
                1, getFlinkDeployments().size(), "only Blue should exist before any transition");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(0).getSpec().getJob().getState(),
                "Blue must be running once ACTIVE_BLUE is established");

        // 2) Spec change -> savepoint Blue (sets savepointTriggerId) -> start the (first)
        //    transition to Green.
        simulateChangeInSpec(rs.deployment, UUID.randomUUID().toString(), 0, null);
        rs = handleSavepoint(rs);
        rs = reconcile(rs.deployment);
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN,
                rs.reconciledStatus.getBlueGreenState());
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(0).getSpec().getJob().getState(),
                "Blue must keep running when the transition to Green starts");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(1).getSpec().getJob().getState(),
                "Green must be running once the transition initiates it");

        // 3) Green becomes ready -> controller marks it ready and arms the delete-Blue delay.
        //    Blue is intentionally NOT deleted yet (still waiting out the deletion delay).
        simulateSuccessfulJobStart(getFlinkDeployments().get(1));
        rs = reconcile(rs.deployment);

        var firstReadyTimestamp =
                instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp());
        var firstAbortTimestamp = instantStrToMillis(rs.reconciledStatus.getAbortTimestamp());
        var firstSavepointTriggerId = rs.reconciledStatus.getSavepointTriggerId();
        assertEquals(
                2, getFlinkDeployments().size(), "Blue must still exist during the delete delay");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(0).getSpec().getJob().getState(),
                "Blue must keep running while Green transitions");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(1).getSpec().getJob().getState(),
                "Green must be running once started");
        assertTrue(
                firstReadyTimestamp > 0,
                "Green should be marked ready, setting deploymentReadyTimestamp");
        assertTrue(
                firstAbortTimestamp > 0,
                "abortTimestamp should be set while transitioning, before the abort");
        assertNotNull(
                firstSavepointTriggerId,
                "savepointTriggerId should be set by the transition's savepoint before the abort");

        // 4) Green then goes unhealthy and the abort grace elapses -> abort back to ACTIVE_BLUE.
        simulateJobFailure(getFlinkDeployments().get(1));
        var abortRef = new AtomicReference<>(rs);
        await().atMost(2L * abortGracePeriodMs, TimeUnit.MILLISECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            abortRef.set(reconcile(abortRef.get().deployment));
                            assertEquals(
                                    FlinkBlueGreenDeploymentState.ACTIVE_BLUE,
                                    abortRef.get().reconciledStatus.getBlueGreenState());
                        });
        rs = abortRef.get();

        assertFailingJobStatus(rs);
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE, rs.reconciledStatus.getBlueGreenState());
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(0).getSpec().getJob().getState(),
                "Blue must keep running after the abort");
        assertEquals(
                JobState.SUSPENDED,
                getFlinkDeployments().get(1).getSpec().getJob().getState(),
                "Green must be suspended on abort while Blue keeps running");
        assertEquals(
                0,
                instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()),
                "deploymentReadyTimestamp must be reset to 0 on abort so the next transition re-arms the delete-Blue delay");
        assertEquals(
                0,
                instantStrToMillis(rs.reconciledStatus.getAbortTimestamp()),
                "abortTimestamp must be reset to 0 on abort, matching the finalize paths");
        assertNull(
                rs.reconciledStatus.getSavepointTriggerId(),
                "savepointTriggerId must be cleared on abort");

        // 5) Redeploy: another spec change -> savepoint Blue again -> transition to Green again.
        simulateChangeInSpec(rs.deployment, UUID.randomUUID().toString(), 0, null);
        rs = handleSavepoint(rs);
        rs = reconcile(rs.deployment);
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN,
                rs.reconciledStatus.getBlueGreenState());
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(0).getSpec().getJob().getState(),
                "Blue must keep running during the redeploy transition");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(1).getSpec().getJob().getState(),
                "Green must be running again after the redeploy re-initiates it");
        assertEquals(
                0,
                instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()),
                "delete-Blue delay must not be armed until Green reports ready");
        assertTrue(
                instantStrToMillis(rs.reconciledStatus.getAbortTimestamp()) > firstAbortTimestamp,
                "redeploy must set a fresh abortTimestamp, later than the aborted transition's");
        var redeploySavepointTriggerId = rs.reconciledStatus.getSavepointTriggerId();
        assertNotNull(redeploySavepointTriggerId, "redeploy must set a savepointTriggerId");
        assertNotEquals(
                firstSavepointTriggerId,
                redeploySavepointTriggerId,
                "redeploy must set a fresh savepointTriggerId, not reuse the aborted transition's");

        // 6) Green becomes ready again. Blue MUST NOT be deleted immediately — the controller must
        //    re-arm and wait the full deletion delay first (mark-ready + reschedule), exactly as it
        //    does on a first transition.
        simulateSuccessfulJobStart(getFlinkDeployments().get(1));
        rs = reconcile(rs.deployment);
        assertTrue(
                rs.updateControl.isPatchStatus(),
                "on redeploy, Green becoming ready must mark-ready and reschedule, not immediately delete Blue");
        assertTrue(rs.updateControl.getScheduleDelay().isPresent());
        assertEquals(
                deletionDelayMs,
                (long) rs.updateControl.getScheduleDelay().get(),
                "the delete-Blue deletion delay must be honored on the redeploy");
        assertEquals(
                2,
                getFlinkDeployments().size(),
                "Blue must still be running while the delete-Blue delay is pending");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(0).getSpec().getJob().getState(),
                "Blue must keep running while the delete-Blue delay is pending");
        assertEquals(
                JobState.RUNNING,
                getFlinkDeployments().get(1).getSpec().getJob().getState(),
                "Green must be running while awaiting Blue deletion");
        assertTrue(
                instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp())
                        > firstReadyTimestamp,
                "Green reporting ready must arm a fresh delete-Blue delay, later than the aborted transition's");

        // 7) Wait out the (re-armed) delete-Blue delay, then reconcile -> Blue is finally deleted
        //    and only Green remains.
        var greenDeploymentName = getFlinkDeployments().get(1).getMetadata().getName();
        var deleteRef = new AtomicReference<>(rs);
        await().atMost(2L * deletionDelayMs, TimeUnit.MILLISECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            deleteRef.set(reconcile(deleteRef.get().deployment));
                            assertEquals(1, getFlinkDeployments().size());
                        });
        rs = deleteRef.get();

        var flinkDeployments = getFlinkDeployments();
        assertEquals(
                1,
                flinkDeployments.size(),
                "Blue must be deleted once the re-armed deletion delay elapses");
        assertEquals(
                greenDeploymentName,
                flinkDeployments.get(0).getMetadata().getName(),
                "the surviving deployment must be Green");
        assertEquals(
                JobState.RUNNING,
                flinkDeployments.get(0).getSpec().getJob().getState(),
                "Green must remain running after Blue is deleted");

        // 8) Final reconcile finalizes the transition -> ACTIVE_GREEN.
        rs = reconcile(rs.deployment);
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_GREEN,
                rs.reconciledStatus.getBlueGreenState(),
                "Green must become the active state after Blue is deleted");
    }

    private static String getFlinkConfigurationValue(
            FlinkDeploymentSpec flinkDeploymentSpec, String propertyName) {
        return flinkDeploymentSpec.getFlinkConfiguration().get(propertyName).asText();
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySpecChangeDuringTransition(FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        TEST_INITIAL_SAVEPOINT_PATH,
                        UpgradeMode.STATELESS);

        // Initiate the Blue deployment
        var originalSpec = blueGreenDeployment.getSpec();
        var rs = initialPhaseBasicDeployment(blueGreenDeployment, false);

        // Job starting...
        simulateSubmitAndSuccessfulJobStart(getFlinkDeployments().get(0));

        // Simulate a spec change before the transition is complete
        simulateChangeInSpec(rs.deployment, "MODIFIED_VALUE", 0, null);
        var moddedSpec = rs.deployment.getSpec();
        rs = reconcile(rs.deployment);

        // The spec change should have been preserved
        assertNotEquals(
                SpecUtils.writeSpecAsJSON(originalSpec, "spec"),
                SpecUtils.writeSpecAsJSON(rs.deployment.getSpec(), "spec"));

        assertEquals(
                SpecUtils.writeSpecAsJSON(moddedSpec, "spec"),
                rs.deployment.getStatus().getLastReconciledSpec(),
                "spec");
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyFailureBeforeFirstDeployment(FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        TEST_INITIAL_SAVEPOINT_PATH,
                        UpgradeMode.STATELESS);

        // Initiate the Blue deployment
        var rs = initialPhaseBasicDeployment(blueGreenDeployment, false);

        // Simulating the job did not start correctly before the AbortGracePeriodMs
        Thread.sleep(MINIMUM_ABORT_GRACE_PERIOD);

        rs = reconcile(rs.deployment);

        assertFailingJobStatus(rs);

        // No longer TRANSITIONING_TO_GREEN and rolled back to INITIALIZING_BLUE
        assertEquals(
                FlinkBlueGreenDeploymentState.INITIALIZING_BLUE,
                rs.reconciledStatus.getBlueGreenState());
        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
        // The B/G controller changes the State = SUSPENDED, the actual suspension is done by the
        // FlinkDeploymentController
        assertEquals(JobState.SUSPENDED, flinkDeployments.get(0).getSpec().getJob().getState());

        // No-op if the spec remains the same
        rs = reconcile(rs.deployment);
        assertTrue(rs.updateControl.isNoUpdate());

        simulateChangeInSpec(rs.deployment, "MODIFIED_VALUE", 0, null);

        // Resubmitting should re-start the Initialization to Blue
        rs = reconcile(rs.deployment);

        // Any error should've been cleaned up
        assertNull(rs.reconciledStatus.getError());
        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(
                rs.updateControl.getScheduleDelay().isPresent()
                        && rs.updateControl.getScheduleDelay().get() > 0);
        flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_BLUE,
                rs.reconciledStatus.getBlueGreenState());
    }

    @ParameterizedTest
    @MethodSource("patchScenarioProvider")
    public void verifyPatchScenario(FlinkVersion flinkVersion, PatchTestCase testCase)
            throws Exception {
        var rs = setupActiveBlueDeployment(flinkVersion);

        testCase.applyChanges(rs.deployment, kubernetesClient);

        // PatchTopLevelTestCase should now be ignored (return noUpdate)
        if (testCase instanceof PatchTopLevelTestCase) {
            var result = reconcileAndVerifyIgnoreBehavior(rs);
            testCase.verifySpecificBehavior(result, getFlinkDeployments());
        } else {
            var result = reconcileAndVerifyPatchBehavior(rs);
            testCase.verifySpecificBehavior(result, getFlinkDeployments());
            assertFinalized(
                    result.minReconciliationTs,
                    result.rs,
                    FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        }
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySavepointFailureRecovery(FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.LAST_STATE);

        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        // First attempt: Configure service to throw exception
        flinkService.setSavepointTriggerException(
                new IllegalStateException("Job not in valid state for savepoint"));

        String customValue = UUID.randomUUID().toString();
        simulateSpecChange(rs.deployment, customValue);

        // Should fail with savepoint error
        rs = reconcile(rs.deployment);
        assertFailingWithError(rs, "Job not in valid state for savepoint");

        // Recovery: Clear the exception and try again with new spec change
        flinkService.clearSavepointTriggerException();
        customValue = UUID.randomUUID().toString() + "_recovery";
        simulateChangeInSpec(rs.deployment, customValue, ALT_DELETION_DELAY_VALUE, null);

        // Should now succeed and trigger savepoint properly
        rs = handleSavepoint(rs);

        // Continue with successful transition
        testTransitionToGreen(rs, customValue, "savepoint_1");
    }

    @ParameterizedTest
    @MethodSource("savepointExceptionProvider")
    public void verifySavepointFailureWithDifferentExceptionTypes(
            FlinkVersion flinkVersion, Exception savepointException) throws Exception {

        String expectedErrorFragment = savepointException.getMessage();

        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.SAVEPOINT);
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        flinkService.setSavepointTriggerException(savepointException);
        simulateChangeInSpec(rs.deployment, UUID.randomUUID().toString(), 0, null);

        rs = reconcile(rs.deployment);

        assertFailingJobStatus(rs);
        assertTrue(rs.reconciledStatus.getError().contains("Could not trigger Savepoint"));
        assertTrue(rs.reconciledStatus.getError().contains(expectedErrorFragment));

        // Should remain in ACTIVE_BLUE state (no transition started)
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE, rs.reconciledStatus.getBlueGreenState());

        // Verify only Blue deployment exists (Green was never created)
        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySavepointFetchFailureRecovery(FlinkVersion flinkVersion) throws Exception {
        String error = "Savepoint corrupted or not found";

        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.SAVEPOINT);

        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        String customValue = UUID.randomUUID().toString();
        simulateSpecChange(rs.deployment, customValue);

        // Trigger savepoint successfully and go through savepointing flow
        rs = handleSavepoint(rs);

        // Configure service to return fetch error
        flinkService.setSavepointFetchError(error);

        // The next reconciliation will fail in configureInitialSavepoint due to fetch error
        rs = reconcile(rs.deployment);
        assertFailingWithError(rs, "Could not start Transition", error);

        // Recovery: Clear the fetch error and try again with new spec change
        flinkService.clearSavepointFetchError();
        customValue = UUID.randomUUID().toString() + "_recovery";
        simulateChangeInSpec(rs.deployment, customValue, ALT_DELETION_DELAY_VALUE, null);

        // Should now succeed and complete transition properly
        rs = handleSavepoint(rs);

        // Continue with successful transition - second savepoint will be "savepoint_2"
        testTransitionToGreen(rs, customValue, "savepoint_2");
    }

    @ParameterizedTest
    @MethodSource("savepointErrorProvider")
    public void verifySavepointFetchFailureWithDifferentErrors(
            FlinkVersion flinkVersion, String errorMessage, boolean isFetchError) throws Exception {

        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.SAVEPOINT);
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        simulateSpecChange(rs.deployment, UUID.randomUUID().toString());

        if (isFetchError) {
            // Trigger savepoint successfully and go through savepointing flow
            rs = handleSavepoint(rs);

            // Configure service to return fetch error
            flinkService.setSavepointFetchError(errorMessage);

            // The next reconciliation will fail in configureInitialSavepoint due to fetch error
            rs = reconcile(rs.deployment);
            assertFailingWithError(rs, "Could not start Transition", errorMessage);
        } else {
            // Configure service to throw trigger exception
            flinkService.setSavepointTriggerException(new RuntimeException(errorMessage));

            rs = reconcile(rs.deployment);
            assertFailingWithError(rs, "Could not trigger Savepoint", errorMessage);
        }

        // Should remain in ACTIVE_BLUE state after failure
        assertEquals(
                FlinkBlueGreenDeploymentState.ACTIVE_BLUE, rs.reconciledStatus.getBlueGreenState());

        // Only Blue deployment should exist (Green transition never started)
        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifySuspendWhenChildNotReadyPatchesWithoutFailing(FlinkVersion flinkVersion)
            throws Exception {
        var rs = setupActiveBlueDeployment(flinkVersion);

        // Mark the active child as not ready
        var child = getFlinkDeployments().get(0);
        child.getStatus().getJobStatus().setState(JobStatus.RECONCILING);
        kubernetesClient.resource(child).update();

        // Suspend and bump parallelism
        var deployment = rs.deployment;
        deployment.getSpec().getTemplate().getSpec().getJob().setState(JobState.SUSPENDED);
        deployment.getSpec().getTemplate().getSpec().getJob().setParallelism(9);
        kubernetesClient.resource(deployment).createOrReplace();

        rs = reconcile(deployment);

        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size(), "Should not create new child");
        child = flinkDeployments.get(0);
        assertEquals(JobState.SUSPENDED, child.getSpec().getJob().getState());
        assertEquals(9, child.getSpec().getJob().getParallelism(), "Spec change should apply");
        assertNotEquals(
                JobStatus.FAILING,
                rs.reconciledStatus.getJobStatus().getState(),
                "Should not mark parent failing when suspending not-ready child");
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyInitialSuspendedIsBlockedThenDeploysOnRunning(FlinkVersion flinkVersion)
            throws Exception {
        var bg =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.STATELESS);
        bg.getSpec().getTemplate().getSpec().getJob().setState(JobState.SUSPENDED);
        kubernetesClient.resource(bg).createOrReplace();

        // First reconcile initializes status to INITIALIZING_BLUE
        var rs = reconcile(bg);
        // Second reconcile: handler detects SUSPENDED and blocks
        rs = reconcile(rs.deployment);

        // Block child creation when initial state is SUSPENDED
        assertEquals(0, getFlinkDeployments().size(), "No child should be created");
        assertEquals(
                JobStatus.SUSPENDED,
                rs.reconciledStatus.getJobStatus().getState(),
                "Job status should be SUSPENDED when initial deployment is blocked");

        // Flip to RUNNING and reconcile again
        bg = rs.deployment;
        bg.getSpec().getTemplate().getSpec().getJob().setState(JobState.RUNNING);
        kubernetesClient.resource(bg).createOrReplace();

        rs = reconcile(bg);

        assertEquals(1, getFlinkDeployments().size(), "Child should be created after fix");
        assertEquals(
                JobStatus.RECONCILING,
                rs.reconciledStatus.getJobStatus().getState(),
                "Job status should be RECONCILING after deployment initiated");
    }

    // ==================== Parameterized Test Inputs ====================

    static Stream<Arguments> savepointErrorProvider() {
        return TestUtils.flinkVersions()
                .flatMap(
                        flinkVersionArgs -> {
                            FlinkVersion version = (FlinkVersion) flinkVersionArgs.get()[0];
                            return Stream.of(
                                    // Fetch errors
                                    Arguments.of(version, "Savepoint file corrupted", true),
                                    Arguments.of(version, "Storage system unavailable", true),
                                    Arguments.of(
                                            version, "Access denied to savepoint location", true),
                                    Arguments.of(version, "Savepoint metadata missing", true),
                                    // Trigger exceptions
                                    Arguments.of(version, "Network timeout", false),
                                    Arguments.of(version, "Job not running", false),
                                    Arguments.of(version, "Service unavailable", false),
                                    Arguments.of(version, "Generic error", false));
                        });
    }

    static Stream<Arguments> savepointExceptionProvider() {
        return TestUtils.flinkVersions()
                .flatMap(
                        flinkVersionArgs -> {
                            FlinkVersion version = (FlinkVersion) flinkVersionArgs.get()[0];
                            return Stream.of(
                                    Arguments.of(version, new IOException("Network timeout")),
                                    Arguments.of(
                                            version, new IllegalStateException("Job not running")),
                                    Arguments.of(
                                            version, new RuntimeException("Service unavailable")),
                                    Arguments.of(version, new Exception("Generic error")));
                        });
    }

    static Stream<Arguments> patchScenarioProvider() {
        // Extract FlinkVersions from TestUtils and combine with PatchTypes
        return TestUtils.flinkVersions()
                .flatMap(
                        args -> {
                            FlinkVersion version = (FlinkVersion) args.get()[0];
                            return Stream.of(
                                    Arguments.of(version, new PatchChildTestCase()),
                                    Arguments.of(version, new PatchTopLevelTestCase()),
                                    Arguments.of(version, new PatchBothTestCase()));
                        });
    }

    static Stream<Arguments> flinkVersionsAndSavepointPaths() {
        return TestUtils.flinkVersions()
                .flatMap(
                        args -> {
                            FlinkVersion version = (FlinkVersion) args.get()[0];
                            return Stream.of(
                                    Arguments.of(version, null),
                                    Arguments.of(version, TEST_INITIAL_SAVEPOINT_PATH));
                        });
    }

    static Stream<Arguments> flinkVersionsAndSavepointPathsAndUpgradeModes() {
        return TestUtils.flinkVersions()
                .flatMap(
                        args -> {
                            FlinkVersion version = (FlinkVersion) args.get()[0];
                            return Stream.of(
                                    Arguments.of(version, null, UpgradeMode.SAVEPOINT),
                                    Arguments.of(version, null, UpgradeMode.LAST_STATE),
                                    Arguments.of(version, null, UpgradeMode.STATELESS),
                                    Arguments.of(
                                            version,
                                            TEST_INITIAL_SAVEPOINT_PATH,
                                            UpgradeMode.SAVEPOINT),
                                    Arguments.of(
                                            version,
                                            TEST_INITIAL_SAVEPOINT_PATH,
                                            UpgradeMode.LAST_STATE),
                                    Arguments.of(
                                            version,
                                            TEST_INITIAL_SAVEPOINT_PATH,
                                            UpgradeMode.STATELESS));
                        });
    }

    // ==================== Test Case Interfaces and Implementations ====================

    interface PatchTestCase {
        void applyChanges(FlinkBlueGreenDeployment deployment, KubernetesClient client);

        void verifySpecificBehavior(ReconcileResult result, List<FlinkDeployment> deployments);
    }

    static class PatchChildTestCase implements PatchTestCase {
        @Override
        public void applyChanges(FlinkBlueGreenDeployment deployment, KubernetesClient client) {
            FlinkDeploymentSpec spec = deployment.getSpec().getTemplate().getSpec();

            // Add a configuration change that ReflectiveDiffBuilder considers ignorable
            spec.getFlinkConfiguration()
                    .put("kubernetes.operator.reconcile.interval", "100 SECONDS");

            deployment.getSpec().getTemplate().setSpec(spec);
            client.resource(deployment).createOrReplace();
        }

        @Override
        public void verifySpecificBehavior(
                ReconcileResult result, List<FlinkDeployment> deployments) {
            assertEquals(1, deployments.size());
            assertEquals(
                    "100 SECONDS",
                    getFlinkConfigurationValue(
                            deployments.get(0).getSpec(),
                            "kubernetes.operator.reconcile.interval"));
        }
    }

    static class PatchTopLevelTestCase implements PatchTestCase {
        @Override
        public void applyChanges(FlinkBlueGreenDeployment deployment, KubernetesClient client) {
            FlinkBlueGreenDeploymentSpec bgSpec = deployment.getSpec();
            FlinkDeploymentTemplateSpec template = bgSpec.getTemplate();
            Map<String, String> configuration = new HashMap<>(bgSpec.getConfiguration());
            configuration.put("custom.top.level", "custom-top-level-value");
            bgSpec.setConfiguration(configuration);
            bgSpec.setTemplate(template);
            client.resource(deployment).createOrReplace();
        }

        @Override
        public void verifySpecificBehavior(
                ReconcileResult result, List<FlinkDeployment> deployments) {
            assertEquals(1, deployments.size());
            var existingDeployment = result.existingFlinkDeployment;
            var currentDeployment = deployments.get(0);

            // FlinkDeployment should remain unchanged for top-level only changes
            assertEquals(existingDeployment, currentDeployment);
        }
    }

    static class PatchBothTestCase implements PatchTestCase {
        @Override
        public void applyChanges(FlinkBlueGreenDeployment deployment, KubernetesClient client) {
            FlinkBlueGreenDeploymentSpec bgSpec = deployment.getSpec();
            FlinkDeploymentTemplateSpec template = bgSpec.getTemplate();

            // 1. Add top-level configuration change
            Map<String, String> configuration = new HashMap<>(bgSpec.getConfiguration());
            configuration.put("custom.both.level", "custom-both-level-value");
            bgSpec.setConfiguration(configuration);

            // 2. Add nested spec change
            FlinkDeploymentSpec spec = template.getSpec();
            spec.getFlinkConfiguration()
                    .put("kubernetes.operator.reconcile.interval", "100 SECONDS");
            template.setSpec(spec);

            bgSpec.setTemplate(template);
            client.resource(deployment).createOrReplace();
        }

        @Override
        public void verifySpecificBehavior(
                ReconcileResult result, List<FlinkDeployment> deployments) {
            assertEquals(1, deployments.size());

            // Child spec change should be applied to FlinkDeployment
            assertEquals(
                    "100 SECONDS",
                    getFlinkConfigurationValue(
                            deployments.get(0).getSpec(),
                            "kubernetes.operator.reconcile.interval"));

            // Top-level changes should be preserved in reconciled spec
            assertNotNull(result.rs.reconciledStatus.getLastReconciledSpec());
            assertEquals(
                    SpecUtils.writeSpecAsJSON(result.rs.deployment.getSpec(), "spec"),
                    result.rs.reconciledStatus.getLastReconciledSpec());
        }
    }

    // ==================== Helper Classes ====================

    static class ReconcileResult {
        final long minReconciliationTs;
        final TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs;
        final FlinkDeployment existingFlinkDeployment;

        ReconcileResult(
                long minReconciliationTs,
                TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs,
                FlinkDeployment existingFlinkDeployment) {
            this.minReconciliationTs = minReconciliationTs;
            this.rs = rs;
            this.existingFlinkDeployment = existingFlinkDeployment;
        }
    }

    // ==================== Common Test Helper Methods ====================

    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult
            setupActiveBlueDeployment(FlinkVersion flinkVersion) throws Exception {
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        TEST_INITIAL_SAVEPOINT_PATH,
                        UpgradeMode.STATELESS);
        return executeBasicDeployment(
                flinkVersion, blueGreenDeployment, false, TEST_INITIAL_SAVEPOINT_PATH);
    }

    private ReconcileResult reconcileAndVerifyPatchBehavior(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs)
            throws Exception {

        // Initiating a patch operation
        var minReconciliationTs = System.currentTimeMillis() - 1;
        rs = reconcile(rs.deployment);

        assertPatchOperationTriggered(rs, minReconciliationTs);
        assertTransitioningState(rs);

        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());

        // The patch operation reinitialized the deployment, simulating startup
        simulateSuccessfulJobStart(flinkDeployments.get(0));

        minReconciliationTs = System.currentTimeMillis() - 1;
        rs = reconcile(rs.deployment);

        return new ReconcileResult(minReconciliationTs, rs, null);
    }

    private ReconcileResult reconcileAndVerifyIgnoreBehavior(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs)
            throws Exception {

        var flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
        var existingFlinkDeployment = flinkDeployments.get(0);

        var minReconciliationTs = System.currentTimeMillis() - 1;
        rs = reconcile(rs.deployment);

        assertIgnoreOperationTriggered(rs);

        return new ReconcileResult(minReconciliationTs, rs, existingFlinkDeployment);
    }

    private void assertIgnoreOperationTriggered(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs) {
        // For IGNORE behavior, we expect noUpdate (no patch status, no reschedule)
        assertFalse(rs.updateControl.isPatchStatus());
        assertFalse(rs.updateControl.isPatchResource());
        assertFalse(rs.updateControl.getScheduleDelay().isPresent());
    }

    private void assertPatchOperationTriggered(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs,
            long minReconciliationTs) {
        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(rs.updateControl.getScheduleDelay().isPresent());
        assertTrue(rs.updateControl.getScheduleDelay().get() > 0);
        assertTrue(
                minReconciliationTs
                        < instantStrToMillis(rs.reconciledStatus.getLastReconciledTimestamp()));
    }

    private void assertTransitioningState(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs) {
        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_BLUE,
                rs.reconciledStatus.getBlueGreenState());
        assertEquals(JobStatus.RECONCILING, rs.reconciledStatus.getJobStatus().getState());
    }

    private static void assertFailingJobStatus(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs) {
        assertEquals(JobStatus.FAILING, rs.reconciledStatus.getJobStatus().getState());
        assertNotNull(rs.reconciledStatus.getError());
    }

    private static void assertFailingWithError(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs,
            String... expectedErrorFragments) {
        assertFailingJobStatus(rs);
        for (String fragment : expectedErrorFragments) {
            assertTrue(rs.reconciledStatus.getError().contains(fragment));
        }
    }

    private void assertFinalized(
            long minReconciliationTs,
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs,
            FlinkBlueGreenDeploymentState expectedBGDeploymentState)
            throws Exception {
        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(
                minReconciliationTs
                        < instantStrToMillis(rs.reconciledStatus.getLastReconciledTimestamp()));
        assertNotNull(rs.reconciledStatus.getLastReconciledSpec());
        assertEquals(
                SpecUtils.writeSpecAsJSON(rs.deployment.getSpec(), "spec"),
                rs.reconciledStatus.getLastReconciledSpec());
        assertEquals(expectedBGDeploymentState, rs.reconciledStatus.getBlueGreenState());
        assertEquals(JobStatus.RUNNING, rs.reconciledStatus.getJobStatus().getState());
        assertEquals(0, instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()));
        assertEquals(0, instantStrToMillis(rs.reconciledStatus.getAbortTimestamp()));

        // Subsequent reconciliation calls after finalization = NO-OP
        rs = reconcile(rs.deployment);
        assertTrue(rs.updateControl.isNoUpdate());
    }

    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult
            executeBasicDeployment(
                    FlinkVersion flinkVersion,
                    FlinkBlueGreenDeployment blueGreenDeployment,
                    boolean execAssertions,
                    String expectedInitialSavepointPath)
                    throws Exception {

        // 1. Initiate the Blue deployment
        var rs = initialPhaseBasicDeployment(blueGreenDeployment, execAssertions);

        var flinkDeployments = getFlinkDeployments();
        var deploymentA = flinkDeployments.get(0);

        if (execAssertions) {
            assertEquals(1, flinkDeployments.size());
            verifyOwnerReferences(rs.deployment, deploymentA);
            assertEquals(
                    expectedInitialSavepointPath,
                    deploymentA.getSpec().getJob().getInitialSavepointPath());
        }

        simulateSubmitAndSuccessfulJobStart(deploymentA);

        // 2. Mark the Blue deployment ready and finalize it
        var minReconciliationTs = System.currentTimeMillis() - 1;
        rs = reconcile(rs.deployment);

        if (execAssertions) {
            assertFinalized(minReconciliationTs, rs, FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        }

        return rs;
    }

    @Nonnull
    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult
            initialPhaseBasicDeployment(
                    FlinkBlueGreenDeployment blueGreenDeployment, boolean execAssertions)
                    throws Exception {
        Long minReconciliationTs = System.currentTimeMillis() - 1;

        // Create the resource in the mock server before reconciling
        var storedDeployment = kubernetesClient.resource(blueGreenDeployment).createOrReplace();

        // 1a. Initializing deploymentStatus with this call
        var rs = reconcile(storedDeployment);

        if (execAssertions) {
            assertTrue(rs.updateControl.getScheduleDelay().isPresent());
            assertEquals(0, (long) rs.updateControl.getScheduleDelay().get());
            assertEquals(
                    FlinkBlueGreenDeploymentState.INITIALIZING_BLUE,
                    rs.reconciledStatus.getBlueGreenState());
        }

        // 1b. Executing the actual deployment
        rs = reconcile(rs.deployment);

        if (execAssertions) {
            assertTrue(rs.updateControl.isPatchStatus());
            assertTrue(
                    minReconciliationTs
                            < instantStrToMillis(rs.reconciledStatus.getLastReconciledTimestamp()));

            // check the status (reconciled spec, reconciled ts, a/b state)
            assertEquals(
                    FlinkBlueGreenDeploymentState.TRANSITIONING_TO_BLUE,
                    rs.reconciledStatus.getBlueGreenState());
            assertNotNull(rs.reconciledStatus.getLastReconciledSpec());
            assertEquals(JobStatus.RECONCILING, rs.reconciledStatus.getJobStatus().getState());
            assertNull(rs.reconciledStatus.getDeploymentReadyTimestamp());
        }

        return rs;
    }

    private void assertDeploymentDeleted(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs,
            long expectedDeletionDelay,
            FlinkBlueGreenDeploymentSpec bgSpecBefore)
            throws Exception {
        var deletionDelay = rs.updateControl.getScheduleDelay().get();

        assertTrue(rs.updateControl.isPatchStatus());
        assertEquals(expectedDeletionDelay, deletionDelay);
        assertTrue(instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()) > 0);
        assertEquals(
                SpecUtils.writeSpecAsJSON(bgSpecBefore, "spec"),
                rs.reconciledStatus.getLastReconciledSpec());

        // A reconciliation before the deletion delay has expired should result in no-op
        rs = reconcile(rs.deployment);
        var remainingDeletionDelay = rs.updateControl.getScheduleDelay().get();
        assertTrue(remainingDeletionDelay <= expectedDeletionDelay);
        assertTrue(rs.updateControl.isNoUpdate());

        Thread.sleep(remainingDeletionDelay);
    }

    private void testTransitionToGreen(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs,
            String customValue,
            String expectedSavepointPath)
            throws Exception {

        // Initiate the Green deployment
        Long minReconciliationTs = System.currentTimeMillis() - 1;
        var bgSpecBefore = rs.deployment.getSpec();
        rs = reconcile(rs.deployment);

        var flinkDeployments = getFlinkDeployments();
        var greenDeploymentName = flinkDeployments.get(1).getMetadata().getName();

        // Any error should've been cleaned up
        assertNull(rs.reconciledStatus.getError());
        assertTrue(rs.updateControl.isPatchStatus());
        assertTrue(
                minReconciliationTs
                        < instantStrToMillis(rs.reconciledStatus.getLastReconciledTimestamp()));
        assertEquals(2, flinkDeployments.size());
        assertNull(flinkDeployments.get(0).getSpec().getJob().getInitialSavepointPath());
        assertEquals(
                expectedSavepointPath,
                flinkDeployments.get(1).getSpec().getJob().getInitialSavepointPath());

        assertEquals(
                FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN,
                rs.reconciledStatus.getBlueGreenState());
        assertNotNull(rs.reconciledStatus.getLastReconciledSpec());
        assertEquals(0, instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()));
        assertEquals(
                customValue,
                getFlinkConfigurationValue(
                        rs.deployment.getSpec().getTemplate().getSpec(), CUSTOM_CONFIG_FIELD));

        // Initiate and mark the Green deployment ready
        simulateSuccessfulJobStart(getFlinkDeployments().get(1));
        rs = reconcile(rs.deployment);

        // Logic for the deployment to get deleted
        assertDeploymentDeleted(rs, ALT_DELETION_DELAY_VALUE, bgSpecBefore);

        // Calling the rescheduled reconciliation (will delete the deployment)
        reconcile(rs.deployment);

        // Old Blue deployment deleted, Green is the active one
        flinkDeployments = getFlinkDeployments();
        assertEquals(1, flinkDeployments.size());
        assertEquals(greenDeploymentName, flinkDeployments.get(0).getMetadata().getName());

        minReconciliationTs = System.currentTimeMillis() - 1;
        rs = reconcile(rs.deployment);

        assertTrue(rs.updateControl.isPatchStatus());
        assertFinalized(minReconciliationTs, rs, FlinkBlueGreenDeploymentState.ACTIVE_GREEN);
    }

    private void simulateChangeInSpec(
            FlinkBlueGreenDeployment blueGreenDeployment,
            String customFieldValue,
            int customDeletionDelayMs,
            String initialSavepointPath) {
        FlinkBlueGreenDeploymentSpec bgSpec = blueGreenDeployment.getSpec();
        FlinkDeploymentTemplateSpec template = bgSpec.getTemplate();

        if (customDeletionDelayMs > 0) {
            bgSpec.getConfiguration()
                    .put(
                            BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(),
                            String.valueOf(customDeletionDelayMs));
        }

        FlinkDeploymentSpec spec = template.getSpec();
        spec.getFlinkConfiguration().put(CUSTOM_CONFIG_FIELD, customFieldValue);

        if (initialSavepointPath != null) {
            spec.getJob().setInitialSavepointPath(initialSavepointPath);
        }

        template.setSpec(spec);
        kubernetesClient.resource(blueGreenDeployment).createOrReplace();
    }

    private void simulateSpecChange(FlinkBlueGreenDeployment deployment, String customValue) {
        simulateChangeInSpec(deployment, customValue, 0, null);
    }

    /*
    Convenience function to reconcile and get the frequently used `BlueGreenReconciliationResult`
     */
    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult reconcile(
            FlinkBlueGreenDeployment blueGreenDeployment) throws Exception {
        UpdateControl<FlinkBlueGreenDeployment> updateControl =
                testController.reconcile(blueGreenDeployment, context);

        return new TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult(
                updateControl,
                updateControl.isNoUpdate()
                        ? blueGreenDeployment
                        : updateControl.getResource().get(),
                updateControl.isNoUpdate()
                        ? blueGreenDeployment.getStatus()
                        : updateControl.getResource().get().getStatus());
    }

    private void simulateSubmitAndSuccessfulJobStart(FlinkDeployment deployment) throws Exception {
        // TODO: is this correct? Doing this to give the TestingFlinkService awareness of the job
        JobSpec jobSpec = deployment.getSpec().getJob();
        Configuration conf = new Configuration();
        conf.set(SAVEPOINT_PATH, TEST_CHECKPOINT_PATH);
        flinkService.submitApplicationCluster(jobSpec, conf, false);
        var jobId = flinkService.listJobs().get(0).f1.getJobId().toString();
        deployment.getStatus().getJobStatus().setJobId(jobId);
        simulateSuccessfulJobStart(deployment);
    }

    private void simulateSuccessfulJobStart(FlinkDeployment deployment) {
        deployment.getStatus().getJobStatus().setState(JobStatus.RUNNING);
        deployment.getStatus().getReconciliationStatus().setState(ReconciliationState.DEPLOYED);
        deployment
                .getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(deployment.getSpec(), deployment);
        deployment.getStatus().getReconciliationStatus().markReconciledSpecAsStable();
        kubernetesClient.resource(deployment).update();
    }

    private void simulateSuccessfulSuspend(FlinkDeployment deployment) {
        deployment.getStatus().getJobStatus().setState(JobStatus.FINISHED);
        deployment.getStatus().getReconciliationStatus().setState(ReconciliationState.DEPLOYED);
        deployment
                .getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(deployment.getSpec(), deployment);
        kubernetesClient.resource(deployment).update();
    }

    private void simulateJobFailure(FlinkDeployment deployment) {
        deployment.getStatus().getJobStatus().setState(JobStatus.RECONCILING);
        deployment.getStatus().getReconciliationStatus().setState(ReconciliationState.UPGRADING);
        kubernetesClient.resource(deployment).update();
    }

    private static void verifyOwnerReferences(
            FlinkBlueGreenDeployment parent, FlinkDeployment child) {
        var ownerReferences = child.getMetadata().getOwnerReferences();
        assertEquals(1, ownerReferences.size());
        var ownerRef = ownerReferences.get(0);
        assertEquals(parent.getMetadata().getName(), ownerRef.getName());
        assertEquals(parent.getKind(), ownerRef.getKind());
        assertEquals(parent.getApiVersion(), ownerRef.getApiVersion());
    }

    private List<FlinkDeployment> getFlinkDeployments() {
        return kubernetesClient
                .resources(FlinkDeployment.class)
                .inNamespace(TEST_NAMESPACE)
                .list()
                .getItems();
    }

    private FlinkDeployment getFlinkDeploymentByName(String name) {
        return getFlinkDeployments().stream()
                .filter(d -> name.equals(d.getMetadata().getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("FlinkDeployment '" + name + "' not found"));
    }

    private static FlinkBlueGreenDeployment buildSessionCluster(
            String name,
            String namespace,
            FlinkVersion version,
            String initialSavepointPath,
            UpgradeMode upgradeMode) {
        var deployment = new FlinkBlueGreenDeployment();
        deployment.setMetadata(
                new ObjectMetaBuilder()
                        .withName(name)
                        .withNamespace(namespace)
                        .withCreationTimestamp(Instant.now().toString())
                        .withUid(UUID.randomUUID().toString())
                        .withResourceVersion("1")
                        .build());
        var bgDeploymentSpec = getTestFlinkDeploymentSpec(version);

        bgDeploymentSpec
                .getTemplate()
                .getSpec()
                .setJob(
                        JobSpec.builder()
                                .jarURI(SAMPLE_JAR)
                                .parallelism(1)
                                .upgradeMode(upgradeMode)
                                .state(JobState.RUNNING)
                                .initialSavepointPath(initialSavepointPath)
                                .build());

        deployment.setSpec(bgDeploymentSpec);
        return deployment;
    }

    private static FlinkBlueGreenDeploymentSpec getTestFlinkDeploymentSpec(FlinkVersion version) {
        Map<String, String> conf = new HashMap<>();
        conf.put(TaskManagerOptions.NUM_TASK_SLOTS.key(), "2");
        conf.put(CheckpointingOptions.SAVEPOINT_DIRECTORY.key(), "test-savepoint-dir");
        conf.put(CheckpointingOptions.INCREMENTAL_CHECKPOINTS.key(), "true");
        conf.put(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS.key(), "10");
        conf.put(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(),
                "file:///test/test-checkpoint-dir");

        var flinkDeploymentSpec =
                FlinkDeploymentSpec.builder()
                        .image(IMAGE)
                        .imagePullPolicy(IMAGE_POLICY)
                        .serviceAccount(SERVICE_ACCOUNT)
                        .flinkVersion(version)
                        .flinkConfiguration(new ConfigObjectNode())
                        .jobManager(
                                JobManagerSpec.builder()
                                        .resource(new Resource(1.0, "2048m", "2G"))
                                        .replicas(1)
                                        .build())
                        .taskManager(
                                TaskManagerSpec.builder()
                                        .resource(new Resource(1.0, "2048m", "2G"))
                                        .build())
                        .build();

        flinkDeploymentSpec.setFlinkConfiguration(conf);

        Map<String, String> configuration = new HashMap<>();
        configuration.put(BLUEGREEN_ABORT_GRACE_PERIOD.key(), "1");
        configuration.put(BLUEGREEN_RECONCILIATION_RESCHEDULING_INTERVAL.key(), "500");
        configuration.put(
                BLUEGREEN_DEPLOYMENT_DELETION_DELAY.key(),
                String.valueOf(DEFAULT_DELETION_DELAY_VALUE));

        var flinkDeploymentTemplateSpec =
                FlinkDeploymentTemplateSpec.builder().spec(flinkDeploymentSpec).build();

        return new FlinkBlueGreenDeploymentSpec(configuration, null, flinkDeploymentTemplateSpec);
    }

    // ==================== Ingress Helper Methods ====================

    private void assertIngressPointsToService(String expectedServiceName) {
        if (IngressUtils.ingressInNetworkingV1(kubernetesClient)) {
            Ingress ingress = getIngressV1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE);
            assertNotNull(ingress);
            assertEquals(
                    expectedServiceName,
                    ingress.getSpec()
                            .getRules()
                            .get(0)
                            .getHttp()
                            .getPaths()
                            .get(0)
                            .getBackend()
                            .getService()
                            .getName());
        } else {
            io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress ingressV1beta1 =
                    getIngressV1beta1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE);
            assertNotNull(ingressV1beta1);
            assertEquals(
                    expectedServiceName,
                    ingressV1beta1
                            .getSpec()
                            .getRules()
                            .get(0)
                            .getHttp()
                            .getPaths()
                            .get(0)
                            .getBackend()
                            .getServiceName());
        }
    }

    private void assertIngressDoesNotExist() {
        if (IngressUtils.ingressInNetworkingV1(kubernetesClient)) {
            assertNull(getIngressV1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE));
        } else {
            assertNull(getIngressV1beta1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE));
        }
    }

    private Ingress getIngressV1(String name, String namespace) {
        return kubernetesClient
                .network()
                .v1()
                .ingresses()
                .inNamespace(namespace)
                .withName(name)
                .get();
    }

    private io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress getIngressV1beta1(
            String name, String namespace) {
        return kubernetesClient
                .network()
                .v1beta1()
                .ingresses()
                .inNamespace(namespace)
                .withName(name)
                .get();
    }

    // ==================== Ingress Rotation Tests ====================

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyIngressSwitchesDuringTransition(FlinkVersion flinkVersion) throws Exception {
        // Build deployment with ingress spec
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.STATELESS);

        IngressSpec ingressSpec =
                IngressSpec.builder()
                        .template("{{name}}.{{namespace}}.example.com")
                        .className("nginx")
                        .annotations(Map.of("nginx.ingress.kubernetes.io/rewrite-target", "/"))
                        .build();
        blueGreenDeployment.getSpec().setIngress(ingressSpec);

        // 1. Deploy Blue with ingress
        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        // 2. Verify ingress points to Blue
        assertIngressPointsToService(BLUE_CLUSTER_ID + REST_SVC_NAME_SUFFIX);
        assertThat(getHttpRoute()).isNull();

        // 3. Trigger transition to Green
        String customValue = UUID.randomUUID().toString();
        simulateChangeInSpec(rs.deployment, customValue, ALT_DELETION_DELAY_VALUE, null);

        // Transition to Green
        testTransitionToGreen(rs, customValue, null);

        // 4. Verify ingress now points to Green
        assertIngressPointsToService(GREEN_CLUSTER_ID + REST_SVC_NAME_SUFFIX);
        assertThat(getHttpRoute()).isNull();
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void verifyIngressCreatedOnlyWhenConfigured(FlinkVersion flinkVersion) throws Exception {
        // 1. Deploy Blue without ingress spec
        var blueGreenDeployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        flinkVersion,
                        null,
                        UpgradeMode.STATELESS);

        var rs = executeBasicDeployment(flinkVersion, blueGreenDeployment, false, null);

        // 2. Verify no ingress created initially
        assertIngressDoesNotExist();

        // 3. Add ingress spec and trigger transition to Green
        IngressSpec ingressSpec =
                IngressSpec.builder()
                        .template("{{name}}.{{namespace}}.example.com")
                        .className("nginx")
                        .build();
        rs.deployment.getSpec().setIngress(ingressSpec);
        kubernetesClient.resource(rs.deployment).createOrReplace();

        String customValue = UUID.randomUUID().toString();
        simulateChangeInSpec(rs.deployment, customValue, ALT_DELETION_DELAY_VALUE, null);

        // Complete transition to Green (this reconciles ingress)
        testTransitionToGreen(rs, customValue, null);

        // 4. Verify ingress created and points to Green after transition completes
        assertIngressPointsToService(GREEN_CLUSTER_ID + REST_SVC_NAME_SUFFIX);
    }

    @Test
    void verifyHttpRouteCreatedOnReadinessAndDoesNotRewriteUnchangedSpec() throws Exception {
        configManager.updateDefaultConfig(new Configuration().set(OPERATOR_MANAGE_INGRESS, false));
        var deployment = buildHttpRouteDeployment();
        deployment.getSpec().setIngress(IngressSpec.builder().template(ROUTE_HOSTNAME).build());
        deployment
                .getSpec()
                .getTemplate()
                .getSpec()
                .getFlinkConfiguration()
                .put(RestOptions.PORT.key(), Integer.toString(ROUTE_REST_PORT));

        var rs = initialPhaseBasicDeployment(deployment, true);
        assertThat(getHttpRoute()).isNull();

        simulateSubmitAndSuccessfulJobStart(getFlinkDeploymentByName(BLUE_CLUSTER_ID));
        rs = reconcile(rs.deployment);

        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertIngressDoesNotExist();
        var route = assertHttpRouteBackend(BLUE_CLUSTER_ID);
        var deploymentUid = rs.deployment.getMetadata().getUid();
        assertThat(route.getApiVersion()).isEqualTo(GATEWAY_GROUP + "/v1");
        assertThat(route.getKind()).isEqualTo("HTTPRoute");
        assertThat(route.getMetadata().getOwnerReferences())
                .singleElement()
                .satisfies(
                        owner -> {
                            assertThat(owner.getApiVersion()).isEqualTo(deployment.getApiVersion());
                            assertThat(owner.getKind()).isEqualTo(deployment.getKind());
                            assertThat(owner.getName()).isEqualTo(TEST_DEPLOYMENT_NAME);
                            assertThat(owner.getUid()).isEqualTo(deploymentUid);
                            assertThat(owner.getController()).isTrue();
                        });
        var spec = httpRouteSpec(route);
        assertThat(spec.path("parentRefs")).hasSize(1);
        assertThat(spec.at("/parentRefs/0/group").asText()).isEqualTo(GATEWAY_GROUP);
        assertThat(spec.at("/parentRefs/0/kind").asText()).isEqualTo("Gateway");
        assertThat(spec.at("/parentRefs/0/name").asText()).isEqualTo(GATEWAY_NAME);
        assertThat(spec.at("/parentRefs/0/namespace").asText()).isEqualTo(GATEWAY_NAMESPACE);
        assertThat(spec.at("/parentRefs/0/sectionName").asText()).isEqualTo(GATEWAY_LISTENER);
        assertThat(spec.path("hostnames"))
                .extracting(JsonNode::asText)
                .containsExactly(ROUTE_HOSTNAME);
        assertThat(spec.at("/rules/0/backendRefs/0/port").asInt()).isEqualTo(ROUTE_REST_PORT);

        var resourceVersion = route.getMetadata().getResourceVersion();
        assertThat(resourceVersion).isNotBlank();
        assertThat(reconcile(rs.deployment).updateControl.isNoUpdate()).isTrue();
        var unchanged = getHttpRoute();
        assertThat(unchanged.getMetadata().getResourceVersion()).isEqualTo(resourceVersion);
        assertThat(httpRouteSpec(unchanged)).isEqualTo(spec);
    }

    @Test
    void verifyHttpRoutePromotionWaitsForCurrentGatewayStatusAndRechecksBeforeDeletion()
            throws Exception {
        var rs = startHttpRouteTransition();
        rs = reconcile(rs.deployment);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);

        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs = reconcile(rs.deployment);
        var route = assertHttpRouteBackend(GREEN_CLUSTER_ID);
        var generation = setMockRouteGeneration(route, 2L);
        assertHttpRouteTransitionPending(rs);
        assertThat(
                        kubernetesClient
                                .resource(rs.deployment)
                                .get()
                                .getStatus()
                                .getHttpRouteReadyRevision())
                .isNull();

        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, "other-listener", true);
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(rs);

        setHttpRouteStatus(generation, "example.com/other-controller", GATEWAY_LISTENER, true);
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(rs);

        setHttpRouteStatus(generation - 1, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(rs);

        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, false);
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(rs);
        assertThat(
                        kubernetesClient
                                .resource(rs.deployment)
                                .get()
                                .getStatus()
                                .getHttpRouteReadyRevision())
                .isNull();

        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(rs.deployment);
        assertThat(instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()))
                .isPositive();
        assertThat(getFlinkDeployments()).hasSize(2);
        assertThat(reconcile(rs.deployment).updateControl.getScheduleDelay()).isPresent();
        assertThat(getFlinkDeployments()).hasSize(2);

        rs.reconciledStatus.setDeploymentReadyTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, false);
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(reconcile(kubernetesClient.resource(rs.deployment).get()));

        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(kubernetesClient.resource(rs.deployment).get());
        assertThat(instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()))
                .isPositive();
        assertThat(getFlinkDeployments()).hasSize(2);
        rs.reconciledStatus.setDeploymentReadyTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        rs = reconcile(rs.deployment);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_GREEN);
        assertThat(getFlinkDeployments())
                .extracting(d -> d.getMetadata().getName())
                .containsExactly(GREEN_CLUSTER_ID);
        assertHttpRouteBackend(GREEN_CLUSTER_ID);
    }

    @Test
    void verifyHttpRouteReconcileReplaysAfterRouteWriteBeforeStatus() throws Exception {
        var rs = startHttpRouteTransition();
        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));

        var deployment = rs.deployment;
        crashBeforeParentStatusWrite(
                deployment,
                resource ->
                        httpRouteSpec(getHttpRoute())
                                .at("/rules/0/backendRefs/0/name")
                                .asText()
                                .equals(GREEN_CLUSTER_ID + REST_SVC_NAME_SUFFIX));
        var writtenRoute = assertHttpRouteBackend(GREEN_CLUSTER_ID);
        var writtenVersion = writtenRoute.getMetadata().getResourceVersion();

        testController = new TestingFlinkBlueGreenDeploymentController(configManager, flinkService);
        rs = reconcile(kubernetesClient.resource(deployment).get());

        assertHttpRouteTransitionPending(rs);
        var recoveredRoute = assertHttpRouteBackend(GREEN_CLUSTER_ID);
        assertThat(recoveredRoute.getMetadata().getResourceVersion()).isEqualTo(writtenVersion);
        assertThat(httpRouteSpec(recoveredRoute)).isEqualTo(httpRouteSpec(writtenRoute));

        simulateJobFailure(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs.reconciledStatus.setAbortTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(rs);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);
    }

    @Test
    void verifyHttpRouteRollbackDrainsBeforeFailedChildIsSuspended() throws Exception {
        var rs = startHttpRouteTransition();
        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs = reconcile(rs.deployment);

        var promotedGeneration =
                setMockRouteGeneration(assertHttpRouteBackend(GREEN_CLUSTER_ID), 2L);
        setHttpRouteStatus(promotedGeneration, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(rs.deployment);
        simulateJobFailure(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs.reconciledStatus.setAbortTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        rs = reconcile(rs.deployment);

        var restoredGeneration =
                setMockRouteGeneration(assertHttpRouteBackend(BLUE_CLUSTER_ID), 3L);
        setHttpRouteStatus(promotedGeneration, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(rs.deployment);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN);
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);

        setHttpRouteStatus(restoredGeneration, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(rs.deployment);
        var draining = kubernetesClient.resource(rs.deployment).get();
        assertThat(draining.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN);
        assertThat(instantStrToMillis(draining.getStatus().getDeploymentReadyTimestamp()))
                .isPositive();
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);

        draining.getStatus().setDeploymentReadyTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        setHttpRouteStatus(restoredGeneration, GATEWAY_CONTROLLER, GATEWAY_LISTENER, false);
        rs = reconcile(draining);
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);

        setHttpRouteStatus(restoredGeneration, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(kubernetesClient.resource(rs.deployment).get());
        draining = kubernetesClient.resource(rs.deployment).get();
        assertThat(draining.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN);
        assertThat(instantStrToMillis(draining.getStatus().getDeploymentReadyTimestamp()))
                .isPositive();
        draining.getStatus().setDeploymentReadyTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        rs = reconcile(draining);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.SUSPENDED);
        assertThat(getFlinkDeploymentByName(BLUE_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
    }

    @ParameterizedTest(name = "source route acknowledged = {0}")
    @ValueSource(booleans = {false, true})
    void verifyHttpRouteAbortReplaysWhenFailedChildSuspendedBeforeParentStatusWrite(
            boolean sourceRouteAcknowledged) throws Exception {
        var rs = startHttpRouteTransition();
        var generation = setMockRouteGeneration(assertHttpRouteBackend(BLUE_CLUSTER_ID), 1L);
        setHttpRouteStatus(
                generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, sourceRouteAcknowledged);
        rs.reconciledStatus.setAbortTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        var deployment = kubernetesClient.resource(rs.deployment).updateStatus();

        crashBeforeParentStatusWrite(
                deployment,
                resource ->
                        getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState()
                                == JobState.SUSPENDED);
        simulateSuccessfulSuspend(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        var persisted = kubernetesClient.resource(deployment).get();
        assertThat(persisted.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN);

        testController = new TestingFlinkBlueGreenDeploymentController(configManager, flinkService);
        rs = reconcile(persisted);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertThat(rs.reconciledStatus.getJobStatus().getState()).isEqualTo(JobStatus.FAILING);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);

        reconcile(rs.deployment);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
    }

    private void crashBeforeParentStatusWrite(
            FlinkBlueGreenDeployment deployment,
            Predicate<FlinkBlueGreenDeployment> sideEffectObserved) {
        var crashingController =
                new FlinkBlueGreenDeploymentController(
                        testController.getContextFactory(),
                        configManager,
                        new StatusRecorder<>(new MetricManager<>(), (resource, status) -> {}) {
                            @Override
                            public void patchAndCacheStatus(
                                    FlinkBlueGreenDeployment resource, KubernetesClient client) {
                                if (sideEffectObserved.test(resource)) {
                                    throw new IllegalStateException(
                                            "Simulated stop before status write");
                                }
                                super.patchAndCacheStatus(resource, client);
                            }
                        });
        assertThatIllegalStateException()
                .isThrownBy(() -> crashingController.reconcile(deployment, context))
                .withMessage("Simulated stop before status write");
    }

    @ParameterizedTest(name = "source terminating = {0}")
    @ValueSource(booleans = {false, true})
    void verifyHttpRoutePromotionReplaysAfterSourceDeleteBeforeParentStatusWrite(
            boolean sourceTerminating) throws Exception {
        var rs = startHttpRouteTransition();
        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs = reconcile(rs.deployment);
        var generation = setMockRouteGeneration(assertHttpRouteBackend(GREEN_CLUSTER_ID), 2L);
        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs = reconcile(kubernetesClient.resource(rs.deployment).get());
        assertThat(instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp()))
                .isPositive();

        rs.reconciledStatus.setDeploymentReadyTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        rs.reconciledStatus.setAbortTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        var deployment = kubernetesClient.resource(rs.deployment).updateStatus();

        if (sourceTerminating) {
            // Hold the deleted source in the API server while its finalizer is pending.
            var blue = getFlinkDeploymentByName(BLUE_CLUSTER_ID);
            blue.getMetadata().setFinalizers(List.of("test.io/block"));
            kubernetesClient.resource(blue).update();
        }
        crashBeforeParentStatusWrite(
                deployment,
                resource ->
                        resource.getStatus().getBlueGreenState()
                                == FlinkBlueGreenDeploymentState.ACTIVE_GREEN);
        assertHttpRouteBackend(GREEN_CLUSTER_ID);
        simulateJobFailure(getFlinkDeploymentByName(GREEN_CLUSTER_ID));

        var persisted = kubernetesClient.resource(deployment).get();
        assertThat(persisted.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN);
        assertThat(persisted.getStatus().getHttpRouteDrainPending()).isTrue();

        var childrenAfterRestart = context.getSecondaryResources(FlinkDeployment.class);
        if (sourceTerminating) {
            assertThat(childrenAfterRestart)
                    .extracting(d -> d.getMetadata().getName())
                    .containsExactlyInAnyOrder(BLUE_CLUSTER_ID, GREEN_CLUSTER_ID);
            assertThat(childrenAfterRestart)
                    .filteredOn(d -> BLUE_CLUSTER_ID.equals(d.getMetadata().getName()))
                    .singleElement()
                    .satisfies(
                            blue -> {
                                assertThat(blue.getMetadata().getDeletionTimestamp()).isNotBlank();
                                assertThat(blue.getSpec().getJob().getState())
                                        .isEqualTo(JobState.RUNNING);
                            });
        } else {
            assertThat(childrenAfterRestart)
                    .extracting(d -> d.getMetadata().getName())
                    .containsExactly(GREEN_CLUSTER_ID);
        }
        assertThat(childrenAfterRestart)
                .filteredOn(d -> GREEN_CLUSTER_ID.equals(d.getMetadata().getName()))
                .singleElement()
                .satisfies(
                        green ->
                                assertThat(green.getStatus().getJobStatus().getState())
                                        .isEqualTo(JobStatus.RECONCILING));

        testController = new TestingFlinkBlueGreenDeploymentController(configManager, flinkService);
        rs = reconcile(persisted);
        assertHttpRouteBackend(GREEN_CLUSTER_ID);
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_GREEN);
        assertThat(rs.reconciledStatus.getJobStatus().getState()).isEqualTo(JobStatus.RECONCILING);

        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));
        rs = reconcile(kubernetesClient.resource(rs.deployment).get());
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_GREEN);
        assertThat(rs.reconciledStatus.getJobStatus().getState()).isEqualTo(JobStatus.RUNNING);
        assertHttpRouteBackend(GREEN_CLUSTER_ID);
    }

    @Test
    void verifyHttpRouteNeverSelectsRetainedChildDuringInPlaceSuspendAndResume() throws Exception {
        var rs = startHttpRouteTransition();
        var generation = setMockRouteGeneration(assertHttpRouteBackend(BLUE_CLUSTER_ID), 1L);
        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, true);
        rs.reconciledStatus.setAbortTimestamp(Instant.EPOCH.plusSeconds(1).toString());
        rs = reconcile(rs.deployment);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        var retained = getFlinkDeploymentByName(GREEN_CLUSTER_ID);
        assertThat(retained.getSpec().getJob().getState()).isEqualTo(JobState.SUSPENDED);
        simulateSuccessfulSuspend(retained);

        // The active Service can be unavailable while Blue is suspended.
        setHttpRouteStatus(generation, GATEWAY_CONTROLLER, GATEWAY_LISTENER, false);
        var existingRoute = assertHttpRouteBackend(BLUE_CLUSTER_ID);
        var version = existingRoute.getMetadata().getResourceVersion();
        rs = changeActiveJobState(rs.deployment, JobState.SUSPENDED);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
        var blue = getFlinkDeploymentByName(BLUE_CLUSTER_ID);
        assertThat(blue.getSpec().getJob().getState()).isEqualTo(JobState.SUSPENDED);
        simulateSuccessfulSuspend(blue);

        rs = reconcile(rs.deployment);
        assertThat(assertHttpRouteBackend(BLUE_CLUSTER_ID).getMetadata().getResourceVersion())
                .isEqualTo(version);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertThat(rs.reconciledStatus.getJobStatus().getState()).isEqualTo(JobStatus.SUSPENDED);

        rs = changeActiveJobState(rs.deployment, JobState.RUNNING);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
        rs = reconcile(rs.deployment);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
        simulateSuccessfulJobStart(getFlinkDeploymentByName(BLUE_CLUSTER_ID));

        rs = reconcile(rs.deployment);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertThat(rs.reconciledStatus.getJobStatus().getState()).isEqualTo(JobStatus.RUNNING);
        assertThat(assertHttpRouteBackend(BLUE_CLUSTER_ID).getMetadata().getResourceVersion())
                .isEqualTo(version);
        assertThat(getFlinkDeploymentByName(GREEN_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.SUSPENDED);
    }

    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult
            changeActiveJobState(FlinkBlueGreenDeployment deployment, JobState state)
                    throws Exception {
        deployment.getSpec().getTemplate().getSpec().getJob().setState(state);
        kubernetesClient.resource(deployment).createOrReplace();
        return reconcile(deployment);
    }

    @ParameterizedTest
    @ValueSource(ints = {HttpURLConnection.HTTP_FORBIDDEN, HttpURLConnection.HTTP_NOT_FOUND})
    void verifyHttpRouteWriteFailureCanBeRetried(int code) throws Exception {
        var rs = initialPhaseBasicDeployment(buildHttpRouteDeployment(), true);
        simulateSubmitAndSuccessfulJobStart(getFlinkDeploymentByName(BLUE_CLUSTER_ID));
        var deployment = rs.deployment;

        mockServer
                .expect()
                .post()
                .withPath(
                        "/apis/"
                                + GATEWAY_GROUP
                                + "/v1/namespaces/"
                                + TEST_NAMESPACE
                                + "/httproutes")
                .andReturn(code, new StatusBuilder().withCode(code).build())
                .once();

        assertThatExceptionOfType(KubernetesClientException.class)
                .isThrownBy(() -> reconcile(deployment))
                .satisfies(error -> assertThat(error.getCode()).isEqualTo(code));
        assertThat(getHttpRoute()).isNull();
        assertThat(getFlinkDeployments())
                .extracting(d -> d.getMetadata().getName())
                .containsExactly(BLUE_CLUSTER_ID);

        rs = reconcile(deployment);
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
    }

    @Test
    void verifyHttpRoutePromotionRetriesConflictWithoutRetiringSource() throws Exception {
        var rs = startHttpRouteTransition();
        var route = assertHttpRouteBackend(BLUE_CLUSTER_ID);
        var deployment = rs.deployment;
        simulateSuccessfulJobStart(getFlinkDeploymentByName(GREEN_CLUSTER_ID));

        mockServer
                .expect()
                .put()
                .withPath(
                        "/apis/"
                                + GATEWAY_GROUP
                                + "/v1/namespaces/"
                                + TEST_NAMESPACE
                                + "/httproutes/"
                                + TEST_DEPLOYMENT_NAME)
                .andReturn(
                        HttpURLConnection.HTTP_CONFLICT,
                        new StatusBuilder().withCode(HttpURLConnection.HTTP_CONFLICT).build())
                .once();

        assertThatExceptionOfType(KubernetesClientException.class)
                .isThrownBy(() -> reconcile(deployment))
                .satisfies(
                        error ->
                                assertThat(error.getCode())
                                        .isEqualTo(HttpURLConnection.HTTP_CONFLICT));
        assertThat(assertHttpRouteBackend(BLUE_CLUSTER_ID).getMetadata().getResourceVersion())
                .isEqualTo(route.getMetadata().getResourceVersion());

        var persisted = kubernetesClient.resource(deployment).get();
        assertThat(persisted.getStatus().getHttpRouteDrainPending()).isTrue();
        assertThat(persisted.getStatus().getHttpRouteReadyRevision()).isNull();
        assertThat(getFlinkDeploymentByName(BLUE_CLUSTER_ID).getSpec().getJob().getState())
                .isEqualTo(JobState.RUNNING);

        testController = new TestingFlinkBlueGreenDeploymentController(configManager, flinkService);
        rs = reconcile(persisted);
        assertHttpRouteTransitionPending(rs);
        assertHttpRouteBackend(GREEN_CLUSTER_ID);
    }

    @Test
    void verifyHttpRouteOptOutRemovesOwnedRouteAndPreservesForeignRoute() throws Exception {
        var rs = initialPhaseBasicDeployment(buildHttpRouteDeployment(), true);
        simulateSubmitAndSuccessfulJobStart(getFlinkDeploymentByName(BLUE_CLUSTER_ID));
        rs = reconcile(rs.deployment);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);

        var deployment = rs.deployment;
        var routeSpec = deployment.getSpec().getHttpRoute();
        deployment.getSpec().setHttpRoute(null);
        rs = reconcile(deployment);
        assertThat(getHttpRoute()).isNull();
        assertThat(getFlinkDeployments()).hasSize(1);

        deployment = rs.deployment;
        routeSpec.setGatewayNamespace(null);
        routeSpec.setSectionName(null);
        routeSpec.setHostnames(null);
        deployment.getSpec().setHttpRoute(routeSpec);
        rs = reconcile(deployment);
        assertThat(getFlinkDeployments()).hasSize(1);
        var ownedRoute = assertHttpRouteBackend(BLUE_CLUSTER_ID);
        var parentRef = httpRouteSpec(ownedRoute).at("/parentRefs/0");
        assertThat(parentRef.path("namespace").asText(TEST_NAMESPACE)).isEqualTo(TEST_NAMESPACE);
        assertThat(parentRef.hasNonNull("sectionName")).isFalse();
        assertThat(httpRouteSpec(ownedRoute).path("hostnames").isEmpty()).isTrue();
        kubernetesClient.resource(ownedRoute).delete();

        var foreignRoute =
                new GenericKubernetesResourceBuilder()
                        .withApiVersion(GATEWAY_GROUP + "/v1")
                        .withKind("HTTPRoute")
                        .withNewMetadata()
                        .withName(TEST_DEPLOYMENT_NAME)
                        .withNamespace(TEST_NAMESPACE)
                        .withOwnerReferences(
                                new OwnerReferenceBuilder()
                                        .withApiVersion(deployment.getApiVersion())
                                        .withKind(deployment.getKind())
                                        .withName(TEST_DEPLOYMENT_NAME)
                                        .withUid(UUID.randomUUID().toString())
                                        .withController(true)
                                        .build())
                        .endMetadata()
                        .build();
        var created = kubernetesClient.resource(foreignRoute).create();
        deployment = rs.deployment;
        deployment.getSpec().setHttpRoute(routeSpec);
        var optedIn = deployment;

        assertThatIllegalStateException().isThrownBy(() -> reconcile(optedIn));
        assertThat(getHttpRoute().getMetadata().getResourceVersion())
                .isEqualTo(created.getMetadata().getResourceVersion());

        deployment.getSpec().setHttpRoute(null);
        reconcile(deployment);
        assertThat(getHttpRoute().getMetadata().getResourceVersion())
                .isEqualTo(created.getMetadata().getResourceVersion());
    }

    private FlinkBlueGreenDeployment buildHttpRouteDeployment() {
        var deployment =
                buildSessionCluster(
                        TEST_DEPLOYMENT_NAME,
                        TEST_NAMESPACE,
                        FlinkVersion.v1_20,
                        null,
                        UpgradeMode.STATELESS);
        var routeSpec = new HttpRouteSpec();
        routeSpec.setGatewayName(GATEWAY_NAME);
        routeSpec.setGatewayNamespace(GATEWAY_NAMESPACE);
        routeSpec.setSectionName(GATEWAY_LISTENER);
        routeSpec.setControllerName(GATEWAY_CONTROLLER);
        routeSpec.setHostnames(List.of(ROUTE_HOSTNAME));
        deployment.getSpec().setHttpRoute(routeSpec);
        deployment.getSpec().getConfiguration().put(BLUEGREEN_ABORT_GRACE_PERIOD.key(), "60000");
        return deployment;
    }

    private TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult
            startHttpRouteTransition() throws Exception {
        var deployment = buildHttpRouteDeployment();
        var rs = executeBasicDeployment(FlinkVersion.v1_20, deployment, false, null);
        assertHttpRouteBackend(BLUE_CLUSTER_ID);
        simulateChangeInSpec(rs.deployment, "green", 60_000, null);
        rs = reconcile(rs.deployment);
        assertHttpRouteTransitionPending(rs);
        return rs;
    }

    private void assertHttpRouteTransitionPending(
            TestingFlinkBlueGreenDeploymentController.BlueGreenReconciliationResult rs) {
        assertThat(rs.reconciledStatus.getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.TRANSITIONING_TO_GREEN);
        assertThat(instantStrToMillis(rs.reconciledStatus.getDeploymentReadyTimestamp())).isZero();
        assertThat(getFlinkDeployments()).hasSize(2);
    }

    private GenericKubernetesResource getHttpRoute() {
        return kubernetesClient
                .genericKubernetesResources(HTTP_ROUTE)
                .inNamespace(TEST_NAMESPACE)
                .withName(TEST_DEPLOYMENT_NAME)
                .get();
    }

    private GenericKubernetesResource assertHttpRouteBackend(String clusterId) {
        var route = getHttpRoute();
        assertThat(route).isNotNull();
        var spec = httpRouteSpec(route);
        assertThat(spec.path("rules")).hasSize(1);
        assertThat(spec.at("/rules/0/backendRefs")).hasSize(1);
        assertThat(spec.at("/rules/0/backendRefs/0/name").asText())
                .isEqualTo(clusterId + REST_SVC_NAME_SUFFIX);
        return route;
    }

    private JsonNode httpRouteSpec(GenericKubernetesResource route) {
        return OBJECT_MAPPER.valueToTree(route.getAdditionalProperties().get("spec"));
    }

    private long setMockRouteGeneration(GenericKubernetesResource route, long generation) {
        // Keep the generation explicit when publishing synthetic Gateway status.
        route.getMetadata().setGeneration(generation);
        return kubernetesClient.resource(route).update().getMetadata().getGeneration();
    }

    private void setHttpRouteStatus(
            long generation, String controllerName, String sectionName, boolean resolvedRefs) {
        var route = getHttpRoute();
        route.setAdditionalProperty(
                "status",
                Map.of(
                        "parents",
                        List.of(
                                Map.of(
                                        "parentRef",
                                        Map.of(
                                                "group", GATEWAY_GROUP,
                                                "kind", "Gateway",
                                                "name", GATEWAY_NAME,
                                                "namespace", GATEWAY_NAMESPACE,
                                                "sectionName", sectionName),
                                        "controllerName",
                                        controllerName,
                                        "conditions",
                                        List.of(
                                                Map.of(
                                                        "type", "Accepted",
                                                        "status", "True",
                                                        "observedGeneration", generation),
                                                Map.of(
                                                        "type",
                                                        "ResolvedRefs",
                                                        "status",
                                                        resolvedRefs ? "True" : "False",
                                                        "observedGeneration",
                                                        generation))))));
        kubernetesClient.resource(route).updateStatus();
    }
}
