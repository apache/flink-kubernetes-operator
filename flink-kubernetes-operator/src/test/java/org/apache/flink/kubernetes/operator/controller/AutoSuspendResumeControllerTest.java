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
import org.apache.flink.autoscaler.NoopJobAutoscaler;
import org.apache.flink.autoscaler.autoresume.JobAutoResumerImpl;
import org.apache.flink.autoscaler.autoresume.trigger.AutoResumeTrigger;
import org.apache.flink.autoscaler.autosuspend.JobAutoSuspenderImpl;
import org.apache.flink.autoscaler.autosuspend.detector.AutoSuspendDetector;
import org.apache.flink.autoscaler.config.AutoResumeOptions;
import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerType;
import org.apache.flink.autoscaler.config.AutoSuspendOptions;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.lifecycle.ResourceLifecycleState;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.JobManagerDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.autofeatures.AutoFeatures;
import org.apache.flink.kubernetes.operator.autoresume.KubernetesJobAutoResumeContext;
import org.apache.flink.kubernetes.operator.autoscaler.KubernetesJobAutoScalerContext;
import org.apache.flink.kubernetes.operator.autosuspend.KubernetesJobAutoSuspendContext;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateEventHandler;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateOverrideStore;
import org.apache.flink.kubernetes.operator.jobstate.KubernetesJobStateRealizer;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import io.fabric8.kubernetes.api.model.Event;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.operator.TestUtils.MAX_RECONCILE_TIMES;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_JOB_UPGRADE_LAST_STATE_CANCEL_JOB;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for auto-suspend and auto-resume through the whole reconciliation of a FlinkDeployment. The
 * decisions are taken by the test, everything else is the real wiring.
 */
@EnableKubernetesMockClient(crud = true)
public class AutoSuspendResumeControllerTest {

    private final FlinkConfigManager configManager = new FlinkConfigManager(new Configuration());
    private TestingFlinkService flinkService;
    private Context<FlinkDeployment> context;
    private TestingFlinkDeploymentController testController;

    private KubernetesMockServer mockServer;
    private KubernetesClient kubernetesClient;

    private Optional<String> suspendDecision = Optional.empty();
    private Optional<String> resumeDecision = Optional.empty();
    private Consumer<FlinkDeployment> autoscalerOverride = deployment -> {};

    @BeforeEach
    public void setup() {
        flinkService = new TestingFlinkService(kubernetesClient);
        context = flinkService.getContext();
        testController =
                new TestingFlinkDeploymentController(
                        configManager, flinkService, this::createFeatures);
        kubernetesClient.resource(TestUtils.buildApplicationCluster()).createOrReplace();
    }

    @ParameterizedTest
    @EnumSource(UpgradeMode.class)
    public void testSuspendAndResumeActInTheSameReconciliation(UpgradeMode upgradeMode)
            throws Exception {
        var appCluster = runningJob(upgradeMode);

        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();

        assertAutoSuspended(appCluster);
        assertEquals(0, flinkService.getRunningCount());
        assertThat(eventReasons()).contains("AutoSuspended");

        // The suspension is kept and the cluster is released, whatever the upgrade mode
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertAutoSuspended(appCluster);
        }
        assertThat(flinkService.listJobs()).isEmpty();
        assertEquals(
                JobManagerDeploymentStatus.MISSING,
                appCluster.getStatus().getJobManagerDeploymentStatus());

        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);
        resumeDecision = Optional.empty();

        assertNull(appCluster.getStatus().getJobStatus().getStateOverride().getState());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        assertEquals(1, flinkService.getRunningCount());
        assertThat(eventReasons()).contains("AutoResumed");
        if (upgradeMode == UpgradeMode.SAVEPOINT) {
            assertEquals("savepoint_0", flinkService.listJobs().get(0).f0);
        }

        // The resumed job keeps running
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
        }
        assertEquals(JobStatus.RUNNING, appCluster.getStatus().getJobStatus().getState());
        assertEquals(ResourceLifecycleState.STABLE, appCluster.getStatus().getLifecycleState());
    }

    @Test
    public void testNoDecisionBeforeTheJobRunsSteadily() throws Exception {
        var appCluster = newJob(UpgradeMode.SAVEPOINT, Map.of());
        suspendDecision = Optional.of("idle");

        // The deployment is still in progress
        for (int i = 0; i < 2; i++) {
            testController.reconcile(appCluster, context);
            assertNull(appCluster.getStatus().getJobStatus().getStateOverride());
        }

        // The job is observed running, which is the first moment it can be suspended
        testController.reconcile(appCluster, context);
        assertAutoSuspended(appCluster);
    }

    @Test
    public void testSuspendCompletesAfterAsyncCancellation() throws Exception {
        var appCluster =
                runningJob(
                        UpgradeMode.LAST_STATE,
                        Map.of(OPERATOR_JOB_UPGRADE_LAST_STATE_CANCEL_JOB.key(), "true"));

        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();

        assertEquals(JobStatus.CANCELLING, appCluster.getStatus().getJobStatus().getState());
        assertEquals(
                ReconciliationState.UPGRADING,
                appCluster.getStatus().getReconciliationStatus().getState());

        // The observer only completes the suspend if it sees the enforced job state
        testController.reconcile(appCluster, context);
        assertAutoSuspended(appCluster);

        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);
        assertEquals(1, flinkService.getRunningCount());
    }

    @Test
    public void testSavepointSuspendReleasesTheJobManager() throws Exception {
        var appCluster = runningJob(UpgradeMode.SAVEPOINT);

        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();

        // The savepoint suspend itself leaves the JobManager of the finished job behind
        assertThat(flinkService.listJobs()).hasSize(1);
        assertEquals(
                "savepoint_0", appCluster.getStatus().getJobStatus().getUpgradeSavepointPath());

        testController.reconcile(appCluster, context);
        assertThat(flinkService.listJobs()).isEmpty();
        assertAutoSuspended(appCluster);
    }

    @Test
    public void testManualSavepointSuspendKeepsTheJobManager() throws Exception {
        var appCluster = runningJob(UpgradeMode.SAVEPOINT);

        appCluster.getSpec().getJob().setState(JobState.SUSPENDED);
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
        }

        assertThat(flinkService.listJobs()).hasSize(1);
    }

    @Test
    public void testSpecChangeWhileSuspendedIsAppliedByTheResume() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);

        appCluster.getSpec().getJob().setParallelism(7);
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertAutoSuspended(appCluster);
        }
        assertThat(lastReconciledParallelism(appCluster)).isNotEqualTo(7);

        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);

        assertEquals(7, lastReconciledParallelism(appCluster));
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        assertEquals(1, flinkService.getRunningCount());
    }

    @Test
    public void testUserTakesOverTheSuspension() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);

        // The spec now asks for what the operator was enforcing
        appCluster.getSpec().getJob().setState(JobState.SUSPENDED);
        testController.reconcile(appCluster, context);

        assertNull(appCluster.getStatus().getJobStatus().getStateOverride().getState());
        assertEquals(ResourceLifecycleState.SUSPENDED, appCluster.getStatus().getLifecycleState());

        // A manually suspended job is not resumed automatically by default
        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);
        assertEquals(0, flinkService.getRunningCount());
        resumeDecision = Optional.empty();

        appCluster.getSpec().getJob().setState(JobState.RUNNING);
        testController.reconcile(appCluster, context);
        assertEquals(1, flinkService.getRunningCount());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
    }

    @Test
    public void testDisablingAutoSuspendResumesTheJob() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);

        appCluster
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoSuspendOptions.AUTO_SUSPEND_ENABLED.key(), "false");
        testController.reconcile(appCluster, context);

        assertNull(appCluster.getStatus().getJobStatus().getStateOverride().getState());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        assertEquals(1, flinkService.getRunningCount());
    }

    @Test
    public void testDisablingBothAfterSuspendAndResumeKeepsTheJobRunning() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);
        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);
        resumeDecision = Optional.empty();
        assertEquals(1, flinkService.getRunningCount());

        var flinkConfiguration = appCluster.getSpec().getFlinkConfiguration();
        flinkConfiguration.put(AutoSuspendOptions.AUTO_SUSPEND_ENABLED.key(), "false");
        flinkConfiguration.put(AutoResumeOptions.AUTO_RESUME_ENABLED.key(), "false");
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertEquals(1, flinkService.getRunningCount());
        }

        assertNull(appCluster.getStatus().getJobStatus().getStateOverride().getState());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        assertEquals(JobStatus.RUNNING, appCluster.getStatus().getJobStatus().getState());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testJobSuspendedBeforeEnablingStaysSuspendedAfterDisabling(
            boolean resumeManualSuspend) throws Exception {
        // The user suspends the job while both features are still off
        var appCluster =
                runningJob(
                        UpgradeMode.SAVEPOINT,
                        Map.of(
                                AutoSuspendOptions.AUTO_SUSPEND_ENABLED.key(), "false",
                                AutoResumeOptions.AUTO_RESUME_ENABLED.key(), "false"));
        appCluster.getSpec().getJob().setState(JobState.SUSPENDED);
        testController.reconcile(appCluster, context);
        assertEquals(JobState.SUSPENDED, lastReconciledJobState(appCluster));

        var flinkConfiguration = appCluster.getSpec().getFlinkConfiguration();
        flinkConfiguration.put(AutoSuspendOptions.AUTO_SUSPEND_ENABLED.key(), "true");
        flinkConfiguration.put(AutoResumeOptions.AUTO_RESUME_ENABLED.key(), "true");
        flinkConfiguration.put(
                AutoResumeOptions.MANUAL_SUSPEND_ENABLED.key(),
                String.valueOf(resumeManualSuspend));
        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);
        resumeDecision = Optional.empty();
        // Only brought back if the resume of manually suspended jobs was asked for
        assertEquals(resumeManualSuspend ? 1 : 0, flinkService.getRunningCount());

        flinkConfiguration.put(AutoSuspendOptions.AUTO_SUSPEND_ENABLED.key(), "false");
        flinkConfiguration.put(AutoResumeOptions.AUTO_RESUME_ENABLED.key(), "false");
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertEquals(0, flinkService.getRunningCount());
        }

        // The job is back to what the spec asks for
        assertEquals(JobState.SUSPENDED, appCluster.getSpec().getJob().getState());
        assertEquals(JobState.SUSPENDED, lastReconciledJobState(appCluster));
        assertEquals(ResourceLifecycleState.SUSPENDED, appCluster.getStatus().getLifecycleState());
        var override = appCluster.getStatus().getJobStatus().getStateOverride();
        assertTrue(override == null || override.getState() == null);
    }

    @Test
    public void testExpiredSuspensionIsResumed() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);

        var flinkConfiguration = appCluster.getSpec().getFlinkConfiguration();
        flinkConfiguration.put(AutoSuspendOptions.EXPIRATION_DURATION.key(), "1 ms");
        flinkConfiguration.put(AutoSuspendOptions.EXPIRATION_ACTION.key(), "resume");
        Thread.sleep(5);
        testController.reconcile(appCluster, context);

        var override = appCluster.getStatus().getJobStatus().getStateOverride();
        assertNull(override.getState());
        assertEquals("suspended for more than 1 ms", override.getLastResumeReason());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        assertEquals(1, flinkService.getRunningCount());
        assertThat(eventReasons()).contains("AutoSuspendExpired");
    }

    @Test
    public void testExpiredSuspensionIsReportedByDefault() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);

        appCluster
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoSuspendOptions.EXPIRATION_DURATION.key(), "1 ms");
        Thread.sleep(5);
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertAutoSuspended(appCluster);
        }

        assertTrue(appCluster.getStatus().getJobStatus().getStateOverride().isExpired());
        assertThat(eventReasons()).containsOnlyOnce("AutoSuspendExpired");
    }

    @Test
    public void testResumeCandidateIsReconciledAtTheResumeInterval() throws Exception {
        var reconcileInterval =
                configManager.getOperatorConfiguration().getReconcileInterval().toMillis();
        var appCluster =
                runningJob(
                        UpgradeMode.LAST_STATE,
                        Map.of(AutoResumeOptions.RECONCILE_INTERVAL.key(), "7 s"));

        // A running job is not waiting for a resume
        var updateControl = testController.reconcile(appCluster, context);
        assertEquals(Optional.of(reconcileInterval), updateControl.getScheduleDelay());

        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();
        updateControl = testController.reconcile(appCluster, context);
        assertAutoSuspended(appCluster);
        assertEquals(Optional.of(7000L), updateControl.getScheduleDelay());

        // A manually suspended job is only a candidate if its resume was asked for
        appCluster.getSpec().getJob().setState(JobState.SUSPENDED);
        updateControl = testController.reconcile(appCluster, context);
        assertEquals(Optional.of(reconcileInterval), updateControl.getScheduleDelay());

        appCluster
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoResumeOptions.MANUAL_SUSPEND_ENABLED.key(), "true");
        updateControl = testController.reconcile(appCluster, context);
        assertEquals(Optional.of(7000L), updateControl.getScheduleDelay());
    }

    @Test
    public void testManuallySuspendedJobIsResumedOnlyWhenEnabled() throws Exception {
        var appCluster = runningJob(UpgradeMode.SAVEPOINT);

        appCluster.getSpec().getJob().setState(JobState.SUSPENDED);
        testController.reconcile(appCluster, context);
        assertEquals(JobState.SUSPENDED, lastReconciledJobState(appCluster));

        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);
        assertEquals(0, flinkService.getRunningCount());

        appCluster
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoResumeOptions.MANUAL_SUSPEND_ENABLED.key(), "true");
        testController.reconcile(appCluster, context);
        resumeDecision = Optional.empty();

        // The job runs although the spec still asks for a suspended job
        assertEquals(
                JobState.RUNNING,
                appCluster.getStatus().getJobStatus().getStateOverride().getState());
        assertEquals(JobState.SUSPENDED, appCluster.getSpec().getJob().getState());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertEquals(1, flinkService.getRunningCount());
        }
        assertEquals(JobStatus.RUNNING, appCluster.getStatus().getJobStatus().getState());

        // Auto-suspend can bring it back to the state of the spec, with no override left
        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();

        assertNull(appCluster.getStatus().getJobStatus().getStateOverride().getState());
        assertEquals(JobState.SUSPENDED, lastReconciledJobState(appCluster));
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertEquals(0, flinkService.getRunningCount());
        }
    }

    @Test
    public void testSuspensionSurvivesAnOperatorRestart() throws Exception {
        var appCluster = autoSuspendedJob(UpgradeMode.SAVEPOINT);

        // A new controller has no cached status and no reconciler state
        testController =
                new TestingFlinkDeploymentController(
                        configManager, flinkService, this::createFeatures);
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
            assertAutoSuspended(appCluster);
        }
        assertEquals(0, flinkService.getRunningCount());
    }

    @Test
    public void testFeatureConfigChangeDoesNotRestartTheJob() throws Exception {
        var appCluster = runningJob(UpgradeMode.SAVEPOINT);
        var jobId = flinkService.listJobs().get(0).f1.getJobId();

        var flinkConfiguration = appCluster.getSpec().getFlinkConfiguration();
        flinkConfiguration.put(AutoSuspendOptions.IDLE_DURATION.key(), "2 h");
        flinkConfiguration.put(AutoResumeOptions.CRON_EXPRESSION.key(), "0 30 7 * * ?");
        for (int i = 0; i < MAX_RECONCILE_TIMES; i++) {
            testController.reconcile(appCluster, context);
        }

        assertEquals(jobId, flinkService.listJobs().get(0).f1.getJobId());
        assertEquals(0, flinkService.getCancelJobCallCount());
        assertEquals(
                ReconciliationState.DEPLOYED,
                appCluster.getStatus().getReconciliationStatus().getState());
    }

    @Test
    public void testScalingDecisionIsAbsorbedByTheSuspend() throws Exception {
        var appCluster = runningJob(UpgradeMode.SAVEPOINT);
        var overrides = "c7f2e6d1a0b94c3e8f5a6b7c8d9e0f1a:2";

        // The autoscaler scales down in the very reconciliation the job is suspended in
        autoscalerOverride =
                deployment ->
                        deployment
                                .getSpec()
                                .getFlinkConfiguration()
                                .put(PipelineOptions.PARALLELISM_OVERRIDES.key(), overrides);
        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();

        // One stop, and the scaling decision is part of what was reconciled
        assertAutoSuspended(appCluster);
        assertEquals(1, flinkService.getCancelJobCallCount());
        assertEquals(overrides, lastReconciledParallelismOverrides(appCluster));

        resumeDecision = Optional.of("cron");
        testController.reconcile(appCluster, context);

        assertEquals(1, flinkService.getRunningCount());
        assertEquals(1, flinkService.getCancelJobCallCount());
        assertEquals(
                Map.of("c7f2e6d1a0b94c3e8f5a6b7c8d9e0f1a", "2"),
                flinkService.listJobs().get(0).f2.get(PipelineOptions.PARALLELISM_OVERRIDES));
    }

    @Test
    public void testCronSuspendAndResumeWithTheDefaultWiring() throws Exception {
        // The real detector and trigger decide here, on a schedule that is due every second
        testController = new TestingFlinkDeploymentController(configManager, flinkService);
        var everySecond = "* * * * * ?";
        var appCluster =
                newJob(
                        UpgradeMode.SAVEPOINT,
                        Map.of(
                                AutoSuspendOptions.DETECTORS.key(), "cron",
                                AutoSuspendOptions.CRON_EXPRESSION.key(), everySecond,
                                AutoResumeOptions.CRON_EXPRESSION.key(), everySecond));

        reconcileUntil(appCluster, () -> overriddenState(appCluster) == JobState.SUSPENDED);
        var override = appCluster.getStatus().getJobStatus().getStateOverride();
        assertEquals("cron " + everySecond, override.getLastSuspendReason());
        assertEquals(JobState.SUSPENDED, lastReconciledJobState(appCluster));
        assertEquals(0, flinkService.getRunningCount());
        assertEquals(
                "savepoint_0", appCluster.getStatus().getJobStatus().getUpgradeSavepointPath());

        reconcileUntil(
                appCluster,
                () ->
                        appCluster.getStatus().getJobStatus().getStateOverride().getLastResumeTime()
                                != null);
        override = appCluster.getStatus().getJobStatus().getStateOverride();
        assertNull(override.getState());
        assertEquals("cron " + everySecond, override.getLastResumeReason());
        assertEquals(JobState.RUNNING, lastReconciledJobState(appCluster));
        assertEquals(1, flinkService.getRunningCount());
        assertEquals("savepoint_0", flinkService.listJobs().get(0).f0);
    }

    private void reconcileUntil(FlinkDeployment appCluster, BooleanSupplier condition)
            throws Exception {
        var deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, "Not reached in time");
            testController.reconcile(appCluster, context);
            Thread.sleep(50);
        }
    }

    private static JobState overriddenState(FlinkDeployment appCluster) {
        var override = appCluster.getStatus().getJobStatus().getStateOverride();
        return override == null ? null : override.getState();
    }

    private AutoFeatures createFeatures(EventRecorder eventRecorder) {
        var autoscaler =
                new NoopJobAutoscaler<ResourceID, KubernetesJobAutoScalerContext>() {
                    @Override
                    public void scale(KubernetesJobAutoScalerContext ctx) {
                        autoscalerOverride.accept((FlinkDeployment) ctx.getResource());
                    }
                };
        AutoSuspendDetector<ResourceID, KubernetesJobAutoSuspendContext> detector =
                (ctx, state, now) -> suspendDecision;
        AutoResumeTrigger<ResourceID, KubernetesJobAutoResumeContext> trigger =
                (ctx, now) -> resumeDecision;
        return new AutoFeatures(
                autoscaler,
                new JobAutoSuspenderImpl<>(
                        Map.of(DetectorType.IDLE, detector),
                        new KubernetesJobStateOverrideStore<>(),
                        new KubernetesJobStateRealizer<>(),
                        new KubernetesJobStateEventHandler<>(eventRecorder)),
                new JobAutoResumerImpl<>(
                        Map.of(TriggerType.CRON, trigger),
                        new KubernetesJobStateOverrideStore<>(),
                        new KubernetesJobStateRealizer<>(),
                        new KubernetesJobStateEventHandler<>(eventRecorder)));
    }

    private FlinkDeployment runningJob(UpgradeMode upgradeMode) throws Exception {
        return runningJob(upgradeMode, Map.of());
    }

    private FlinkDeployment runningJob(UpgradeMode upgradeMode, Map<String, String> config)
            throws Exception {
        var appCluster = newJob(upgradeMode, config);

        // Deploying an application cluster takes several reconciliations to reach a running job
        for (int i = 0; i < 4; i++) {
            testController.reconcile(appCluster, context);
        }
        assertEquals(JobStatus.RUNNING, appCluster.getStatus().getJobStatus().getState());
        assertEquals(ResourceLifecycleState.STABLE, appCluster.getStatus().getLifecycleState());
        return appCluster;
    }

    private FlinkDeployment newJob(UpgradeMode upgradeMode, Map<String, String> config) {
        var appCluster = TestUtils.buildApplicationCluster();
        appCluster.getSpec().getJob().setUpgradeMode(upgradeMode);
        var flinkConfiguration = appCluster.getSpec().getFlinkConfiguration();
        flinkConfiguration.put(AutoSuspendOptions.AUTO_SUSPEND_ENABLED.key(), "true");
        flinkConfiguration.put(AutoSuspendOptions.STABILIZATION_INTERVAL.key(), "0 ms");
        flinkConfiguration.put(AutoResumeOptions.AUTO_RESUME_ENABLED.key(), "true");
        flinkConfiguration.put(AutoResumeOptions.TRIGGERS.key(), "cron");
        flinkConfiguration.put(AutoResumeOptions.CRON_EXPRESSION.key(), "0 0 9 * * ?");
        flinkConfiguration.put(AutoResumeOptions.STABILIZATION_INTERVAL.key(), "0 ms");
        config.forEach(flinkConfiguration::put);
        return appCluster;
    }

    private FlinkDeployment autoSuspendedJob(UpgradeMode upgradeMode) throws Exception {
        var appCluster = runningJob(upgradeMode);
        suspendDecision = Optional.of("idle");
        testController.reconcile(appCluster, context);
        suspendDecision = Optional.empty();
        testController.reconcile(appCluster, context);
        assertAutoSuspended(appCluster);
        return appCluster;
    }

    private static void assertAutoSuspended(FlinkDeployment appCluster) {
        var status = appCluster.getStatus();
        var override = status.getJobStatus().getStateOverride();
        assertEquals(JobState.SUSPENDED, override.getState());
        assertEquals("idle", override.getLastSuspendReason());
        assertEquals(JobState.SUSPENDED, lastReconciledJobState(appCluster));
        assertEquals(ReconciliationState.DEPLOYED, status.getReconciliationStatus().getState());
        assertEquals(ResourceLifecycleState.SUSPENDED, status.getLifecycleState());
        assertNull(status.getError());
        // The spec of the user is never touched
        assertEquals(JobState.RUNNING, appCluster.getSpec().getJob().getState());
    }

    private static JobState lastReconciledJobState(FlinkDeployment appCluster) {
        return appCluster
                .getStatus()
                .getReconciliationStatus()
                .deserializeLastReconciledSpec()
                .getJob()
                .getState();
    }

    private static int lastReconciledParallelism(FlinkDeployment appCluster) {
        return appCluster
                .getStatus()
                .getReconciliationStatus()
                .deserializeLastReconciledSpec()
                .getJob()
                .getParallelism();
    }

    private static String lastReconciledParallelismOverrides(FlinkDeployment appCluster) {
        return appCluster
                .getStatus()
                .getReconciliationStatus()
                .deserializeLastReconciledSpec()
                .getFlinkConfiguration()
                .asFlatMap()
                .get(PipelineOptions.PARALLELISM_OVERRIDES.key());
    }

    private List<String> eventReasons() {
        return testController.flinkResourceEvents().stream()
                .map(Event::getReason)
                .collect(Collectors.toList());
    }
}
