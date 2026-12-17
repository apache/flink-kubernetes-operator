/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.JobManagerDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.service.CheckpointHistoryWrapper;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.state.memory.NonPersistentMetadataCheckpointStorageLocation;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.StateRecoveryOptions.SAVEPOINT_PATH;
import static org.apache.flink.kubernetes.operator.api.status.CommonStatus.MSG_MANUAL_RESTORE_REQUIRED;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_JOB_RESTART_FAILED;
import static org.assertj.core.api.Assertions.assertThat;

@EnableKubernetesMockClient(crud = true)
public class NonPersistentCheckpointReconcileTest {

    private final FlinkConfigManager configManager = new FlinkConfigManager(new Configuration());
    private TestingFlinkService flinkService;
    private Context<FlinkDeployment> context;
    private TestingFlinkDeploymentController testController;
    private KubernetesClient kubernetesClient;

    @BeforeEach
    public void setup() {
        flinkService = new TestingFlinkService(kubernetesClient);
        context = flinkService.getContext();
        testController = new TestingFlinkDeploymentController(configManager, flinkService);
        kubernetesClient.resource(TestUtils.buildApplicationCluster()).createOrReplace();
    }

    /** The scenario of the ticket: a finished stateless job must still be suspendable. */
    @Test
    public void finishedStatelessJobCanBeSuspended() throws Exception {
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.STATELESS);
        deployAndRun(app);

        endJob(JobStatus.FINISHED);
        testController.reconcile(app, context);
        assertThat(app.getStatus().getJobStatus().getState()).isEqualTo(JobStatus.FINISHED);

        app.getSpec().getJob().setState(JobState.SUSPENDED);
        reconcileTimes(app, 3);

        assertThat(lastReconciledState(app)).isEqualTo(JobState.SUSPENDED);
        assertThat(app.getStatus().getError()).isNull();
    }

    /** A finished BATCH job is upgraded as stateless even with a stateful upgrade mode. */
    @Test
    public void finishedBatchJobWithSavepointModeCanBeSuspended() throws Exception {
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);
        app.getSpec().getFlinkConfiguration().put(ExecutionOptions.RUNTIME_MODE.key(), "BATCH");
        deployAndRun(app);

        endJob(JobStatus.FINISHED);
        testController.reconcile(app, context);

        app.getSpec().getJob().setState(JobState.SUSPENDED);
        reconcileTimes(app, 3);

        assertThat(lastReconciledState(app)).isEqualTo(JobState.SUSPENDED);
    }

    /**
     * A streaming job that took an upgrade savepoint, kept checkpointing in memory and then ended
     * has lost the state after that savepoint. Restoring it from the old savepoint, or with no
     * state, would silently rewind or drop its state, so the operator must keep asking for a manual
     * restore instead.
     */
    @ParameterizedTest
    @EnumSource(
            value = JobStatus.class,
            names = {"CANCELED", "FAILED", "FINISHED"})
    public void terminalStreamingJobIsNotRestoredFromStaleState(JobStatus terminalState)
            throws Exception {
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);
        deployAndRun(app);

        // Savepoint upgrade, so the status has an upgrade savepoint
        app.getSpec().setServiceAccount(app.getSpec().getServiceAccount() + "-2");
        reconcileUntilJobIn(app, JobStatus.RUNNING);
        var oldSavepoint = app.getStatus().getJobStatus().getUpgradeSavepointPath();
        assertThat(oldSavepoint).startsWith("savepoint_");

        // Without HA metadata the operator trusts the observed terminal state
        flinkService.setHaDataAvailable(false);
        endJob(terminalState);
        testController.reconcile(app, context);

        app.getSpec().setServiceAccount(app.getSpec().getServiceAccount() + "-3");
        reconcileTimes(app, 3);

        assertThat(flinkService.getRunningCount())
                .as(
                        "the job must not be restarted from stale or empty state, restored from %s",
                        flinkService.listJobs().stream()
                                .filter(j -> !j.f1.getJobState().isGloballyTerminalState())
                                .map(j -> String.valueOf(j.f0))
                                .collect(Collectors.toList()))
                .isZero();
        assertThat(app.getStatus().getError()).contains(MSG_MANUAL_RESTORE_REQUIRED);
    }

    /**
     * A stateless suspend discards the state, so a later resume with a stateful spec inherits the
     * stateless restore, even though the latest checkpoint before the suspend was unknown.
     */
    @Test
    public void statelessSuspendedJobResumesWithoutState() throws Exception {
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.STATELESS);
        deployAndRun(app);

        endJob(JobStatus.FINISHED);
        testController.reconcile(app, context);
        app.getSpec().getJob().setState(JobState.SUSPENDED);
        reconcileTimes(app, 3);
        assertThat(lastReconciledState(app)).isEqualTo(JobState.SUSPENDED);

        app.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);
        app.getSpec().getJob().setState(JobState.RUNNING);
        reconcileTimes(app, 3);

        assertThat(flinkService.getRunningCount()).isEqualTo(1);
        assertThat(flinkService.getSubmittedConf().get(SAVEPOINT_PATH)).isNull();
        assertThat(app.getStatus().getError()).isNull();
    }

    /**
     * Restarting a failed job whose latest state is unknown would be refused, so the operator must
     * not delete its JobManager first: it stays for inspection until the regular TTL cleanup.
     */
    @Test
    public void failedJobWithUnknownStateIsNotRestarted() throws Exception {
        enableFailedJobRestart();
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);
        deployAndRun(app);

        endJob(JobStatus.FAILED);
        reconcileTimes(app, 3);

        assertThat(app.getStatus().getJobManagerDeploymentStatus())
                .isEqualTo(JobManagerDeploymentStatus.READY);
        assertThat(flinkService.listJobs())
                .singleElement()
                .satisfies(job -> assertThat(job.f1.getJobState()).isEqualTo(JobStatus.FAILED));
        assertThat(app.getStatus().getError()).contains(MSG_MANUAL_RESTORE_REQUIRED);
    }

    /**
     * A job last deployed from a savepoint is restarted from its latest state even after its spec
     * was switched to stateless, so its JobManager must be kept as well when that state is unknown.
     */
    @Test
    public void failedJobLastDeployedFromSavepointIsNotTornDown() throws Exception {
        enableFailedJobRestart();
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setInitialSavepointPath("savepoint_initial");
        deployAndRun(app);
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.STATELESS);

        endJob(JobStatus.FAILED);
        reconcileTimes(app, 3);

        assertThat(app.getStatus().getJobManagerDeploymentStatus())
                .isEqualTo(JobManagerDeploymentStatus.READY);
        assertThat(app.getStatus().getError()).contains(MSG_MANUAL_RESTORE_REQUIRED);
    }

    /** A failed BATCH job has no state to carry over, so it is restarted stateless. */
    @Test
    public void failedBatchJobWithSavepointModeIsRestarted() throws Exception {
        enableFailedJobRestart();
        var app = TestUtils.buildApplicationCluster();
        app.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);
        app.getSpec().getFlinkConfiguration().put(ExecutionOptions.RUNTIME_MODE.key(), "BATCH");
        deployAndRun(app);

        endJob(JobStatus.FAILED);
        testController.reconcile(app, context);

        assertThat(flinkService.getRunningCount()).isEqualTo(1);
        assertThat(flinkService.getSubmittedConf().get(SAVEPOINT_PATH)).isNull();
        assertThat(app.getStatus().getError()).isNull();
    }

    private void enableFailedJobRestart() {
        var conf = new Configuration();
        conf.set(OPERATOR_JOB_RESTART_FAILED, true);
        testController =
                new TestingFlinkDeploymentController(new FlinkConfigManager(conf), flinkService);
    }

    private void deployAndRun(FlinkDeployment app) throws Exception {
        reconcileUntilJobIn(app, JobStatus.RUNNING, JobStatus.CREATED);
    }

    /** Reconciles until the observed job is in one of the given states, like the real loop. */
    private void reconcileUntilJobIn(FlinkDeployment app, JobStatus... states) throws Exception {
        var expected = List.of(states);
        for (int i = 0; i < 10; i++) {
            testController.reconcile(app, context);
            if (expected.contains(app.getStatus().getJobStatus().getState())
                    && app.getStatus().getReconciliationStatus().getState()
                            == ReconciliationState.DEPLOYED) {
                return;
            }
        }
        assertThat(app.getStatus().getJobStatus().getState()).isIn(expected);
    }

    private void reconcileTimes(FlinkDeployment app, int times) throws Exception {
        for (int i = 0; i < times; i++) {
            testController.reconcile(app, context);
        }
    }

    /** Ends the running job, leaving an in-memory checkpoint as its latest one. */
    private void endJob(JobStatus terminalState) {
        for (var job : flinkService.listJobs()) {
            if (!job.f1.getJobState().isGloballyTerminalState()) {
                job.f1 =
                        new JobStatusMessage(
                                job.f1.getJobId(),
                                job.f1.getJobName(),
                                terminalState,
                                job.f1.getStartTime());
            }
        }
        flinkService.setCheckpointInfo(
                Tuple2.of(
                        Optional.of(
                                new CheckpointHistoryWrapper.CompletedCheckpointInfo(
                                        1L,
                                        NonPersistentMetadataCheckpointStorageLocation
                                                .EXTERNAL_POINTER,
                                        System.currentTimeMillis())),
                        Optional.empty()));
    }

    private static JobState lastReconciledState(FlinkDeployment app) {
        return app.getStatus()
                .getReconciliationStatus()
                .deserializeLastReconciledSpec()
                .getJob()
                .getState();
    }
}
