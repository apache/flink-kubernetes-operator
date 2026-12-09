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

package org.apache.flink.kubernetes.operator.reconciler.sessionjob;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.autoscaler.NoopJobAutoscaler;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.kubernetes.operator.OperatorTestBase;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.api.CrdConstants;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.lifecycle.ResourceLifecycleState;
import org.apache.flink.kubernetes.operator.api.spec.FlinkSessionJobSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.FlinkSessionJobStatus;
import org.apache.flink.kubernetes.operator.api.status.JobStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.api.status.SnapshotTriggerType;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.reconciler.TestReconcilerAdapter;
import org.apache.flink.kubernetes.operator.service.SuspendMode;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.SnapshotUtils;
import org.apache.flink.runtime.client.JobStatusMessage;

import io.fabric8.kubernetes.api.model.Event;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import lombok.Getter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.api.common.JobStatus.CANCELED;
import static org.apache.flink.api.common.JobStatus.CANCELLING;
import static org.apache.flink.api.common.JobStatus.CREATED;
import static org.apache.flink.api.common.JobStatus.FAILED;
import static org.apache.flink.api.common.JobStatus.FAILING;
import static org.apache.flink.api.common.JobStatus.FINISHED;
import static org.apache.flink.api.common.JobStatus.INITIALIZING;
import static org.apache.flink.api.common.JobStatus.RECONCILING;
import static org.apache.flink.api.common.JobStatus.RESTARTING;
import static org.apache.flink.api.common.JobStatus.RUNNING;
import static org.apache.flink.api.common.JobStatus.SUSPENDED;
import static org.apache.flink.kubernetes.operator.api.utils.FlinkResourceUtils.getCheckpointInfo;
import static org.apache.flink.kubernetes.operator.api.utils.FlinkResourceUtils.getJobSpec;
import static org.apache.flink.kubernetes.operator.api.utils.FlinkResourceUtils.getJobStatus;
import static org.apache.flink.kubernetes.operator.api.utils.FlinkResourceUtils.getReconciledJobSpec;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_JOB_RESTART_FAILED;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.SNAPSHOT_RESOURCE_ENABLED;
import static org.apache.flink.kubernetes.operator.reconciler.SnapshotType.CHECKPOINT;
import static org.apache.flink.kubernetes.operator.reconciler.SnapshotType.SAVEPOINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for {@link SessionJobReconciler}. */
@EnableKubernetesMockClient(crud = true)
public class SessionJobReconcilerTest extends OperatorTestBase {

    @Getter private KubernetesClient kubernetesClient;

    private TestReconcilerAdapter<FlinkSessionJob, FlinkSessionJobSpec, FlinkSessionJobStatus>
            reconciler;

    private SessionJobReconciler sessionJobReconciler;
    private Clock testClock = Clock.systemDefaultZone();

    @Override
    public void setup() {
        var configuration = new Configuration();
        configuration.set(OPERATOR_JOB_RESTART_FAILED, true);
        configManager = new FlinkConfigManager(configuration);
        sessionJobReconciler =
                new SessionJobReconciler(eventRecorder, statusRecorder, new NoopJobAutoscaler<>());
        reconciler = new TestReconcilerAdapter<>(this, sessionJobReconciler);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testSubmitAndCleanUpWithSavepoint(boolean legacySnapshots) throws Exception {
        var conf = configManager.getDefaultConfig();
        conf.set(KubernetesOperatorConfigOptions.SAVEPOINT_ON_DELETION, true);
        if (legacySnapshots) {
            conf.set(SNAPSHOT_RESOURCE_ENABLED, false);
        }

        configManager.updateDefaultConfig(conf);

        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // session ready
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // clean up
        reconciler.cleanup(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));

        if (legacySnapshots) {
            assertEquals(
                    "savepoint_0", sessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
        } else {
            var snapshots =
                    TestUtils.getFlinkStateSnapshotsForResource(
                            flinkService.getKubernetesClient(), sessionJob);
            assertThat(snapshots).isNotEmpty();
            assertEquals("savepoint_0", snapshots.get(0).getSpec().getSavepoint().getPath());
            assertEquals(
                    snapshots.get(0).getSpec().getSavepoint().getPath(),
                    sessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testSubmitAndCleanUpWithSavepointOnResource(boolean legacySnapshots)
            throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        sessionJob
                .getSpec()
                .getFlinkConfiguration()
                .put(KubernetesOperatorConfigOptions.SAVEPOINT_ON_DELETION.key(), "true");

        if (legacySnapshots) {
            sessionJob
                    .getSpec()
                    .getFlinkConfiguration()
                    .put(SNAPSHOT_RESOURCE_ENABLED.key(), "false");
        }

        // session ready
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // clean up
        reconciler.cleanup(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        if (legacySnapshots) {
            assertEquals(
                    "savepoint_0", sessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
        } else {
            var snapshots =
                    TestUtils.getFlinkStateSnapshotsForResource(
                            flinkService.getKubernetesClient(), sessionJob);
            assertThat(snapshots).isNotEmpty();
            assertEquals("savepoint_0", snapshots.get(0).getSpec().getSavepoint().getPath());
            assertEquals(
                    "savepoint_0", sessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
        }
    }

    @Test
    public void testCleanupOfBatchJobWithSavepointOnDeletionCancelsWithoutSavepoint()
            throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        var flinkConf = sessionJob.getSpec().getFlinkConfiguration();
        flinkConf.put(KubernetesOperatorConfigOptions.SAVEPOINT_ON_DELETION.key(), "true");
        flinkConf.put(ExecutionOptions.RUNTIME_MODE.key(), "BATCH");

        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        reconciler.cleanup(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));

        assertThat(
                        TestUtils.getFlinkStateSnapshotsForResource(
                                flinkService.getKubernetesClient(), sessionJob))
                .isEmpty();
        assertNull(sessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
    }

    @Test
    public void testSubmitAndCleanUp() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // session not found
        reconciler.reconcile(sessionJob, TestUtils.createEmptyContext());
        assertEquals(0, flinkService.listJobs().size());

        // session not ready
        reconciler.reconcile(sessionJob, TestUtils.createContextWithNotReadyFlinkDeployment());
        assertEquals(0, flinkService.listJobs().size());

        // session ready
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        // clean up
        reconciler.cleanup(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(CANCELED, flinkService.listJobs().get(0).f1.getJobState());
    }

    @Test
    public void testCancelJobRescheduled() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // session ready
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        // clean up
        flinkService.setPortReady(false);
        assertCleanupFails(sessionJob);
        assertEquals(RUNNING, flinkService.listJobs().get(0).f1.getJobState());

        flinkService.setPortReady(true);
        reconciler.cleanup(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        sessionJob
                .getStatus()
                .getJobStatus()
                .setState(org.apache.flink.api.common.JobStatus.CANCELED);
        var deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertTrue(deleteControl.isRemoveFinalizer());
        assertEquals(CANCELED, flinkService.listJobs().get(0).f1.getJobState());
    }

    @Test
    public void testCancelJobTerminatedWithoutCancellation() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // session ready
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        // clean up
        flinkService.setFlinkJobTerminatedWithoutCancellation(true);
        var deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        sessionJob
                .getStatus()
                .getJobStatus()
                .setState(org.apache.flink.api.common.JobStatus.CANCELED);

        deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(true, deleteControl.isRemoveFinalizer());
    }

    @Test
    public void testRestart() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // session ready
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        sessionJob.getSpec().setRestartNonce(2L);
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(CANCELED, flinkService.listJobs().get(0).f1.getJobState());
        sessionJob
                .getStatus()
                .getJobStatus()
                .setState(org.apache.flink.api.common.JobStatus.CANCELED);
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
    }

    @Test
    public void testRestartWhenFailed() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);

        // session ready
        reconciler.reconcile(sessionJob, readyContext);
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        sessionJob.getStatus().getJobStatus().setState(FAILED);
        reconciler.reconcile(sessionJob, readyContext);
        assertEquals(2, flinkService.listJobs().size());
        assertEquals(RUNNING, flinkService.listJobs().get(1).f1.getJobState());
    }

    @Test
    public void testSubmitWithInitialSavepointPath() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        var initSavepointPath = "file:///init-sp";
        sessionJob.getSpec().getJob().setInitialSavepointPath(initSavepointPath);
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        verifyAndSetRunningJobsToStatus(
                sessionJob,
                JobState.RUNNING,
                RECONCILING,
                initSavepointPath,
                flinkService.listJobs());
    }

    @Test
    public void testStatelessUpgrade() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        reconciler.reconcile(sessionJob, readyContext);
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        var statelessSessionJob = ReconciliationUtils.clone(sessionJob);
        statelessSessionJob.getSpec().getJob().setUpgradeMode(UpgradeMode.STATELESS);
        statelessSessionJob.getSpec().getJob().setParallelism(2);
        // job suspended first
        reconciler.reconcile(statelessSessionJob, readyContext);
        assertEquals(CANCELED, flinkService.listJobs().get(0).f1.getJobState());
        verifyJobState(
                statelessSessionJob,
                JobState.RUNNING,
                org.apache.flink.api.common.JobStatus.CANCELLING);
        statelessSessionJob
                .getStatus()
                .getJobStatus()
                .setState(org.apache.flink.api.common.JobStatus.CANCELED);

        flinkService.clear();
        reconciler.reconcile(statelessSessionJob, readyContext);
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                statelessSessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testSavepointUpgrade(boolean legacySnapshots) throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        if (legacySnapshots) {
            sessionJob
                    .getSpec()
                    .getFlinkConfiguration()
                    .put(SNAPSHOT_RESOURCE_ENABLED.key(), "false");
        }

        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        reconciler.reconcile(sessionJob, readyContext);
        // start the job
        assertEquals(1, flinkService.listJobs().size());
        assertTrue(
                sessionJob
                        .getStatus()
                        .getJobStatus()
                        .getSavepointInfo()
                        .getSavepointHistory()
                        .isEmpty());

        // update job spec
        var statefulSessionJob = ReconciliationUtils.clone(sessionJob);
        statefulSessionJob.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);
        statefulSessionJob.getSpec().getJob().setParallelism(3);

        verifyAndSetRunningJobsToStatus(
                statefulSessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        reconciler.reconcile(statefulSessionJob, readyContext);

        // job suspended first
        assertEquals(FINISHED, flinkService.listJobs().get(0).f1.getJobState());
        verifyJobState(statefulSessionJob, JobState.SUSPENDED, FINISHED);
        if (legacySnapshots) {
            assertEquals(
                    "savepoint_0",
                    statefulSessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
        } else {
            var snapshots =
                    TestUtils.getFlinkStateSnapshotsForResource(
                            flinkService.getKubernetesClient(), statefulSessionJob);
            assertThat(snapshots).isNotEmpty();
            assertEquals(
                    SnapshotTriggerType.UPGRADE.name(),
                    snapshots
                            .get(0)
                            .getMetadata()
                            .getLabels()
                            .get(CrdConstants.LABEL_SNAPSHOT_TRIGGER_TYPE));
            assertEquals(
                    snapshots.get(0).getSpec().getSavepoint().getPath(),
                    statefulSessionJob.getStatus().getJobStatus().getUpgradeSavepointPath());
        }

        flinkService.clear();
        // upgraded
        reconciler.reconcile(statefulSessionJob, readyContext);
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                statefulSessionJob,
                JobState.RUNNING,
                RECONCILING,
                "savepoint_0",
                flinkService.listJobs());
    }

    @Test
    public void testTriggerSavepointLegacyLegacy() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        sessionJob.getSpec().getFlinkConfiguration().put(SNAPSHOT_RESOURCE_ENABLED.key(), "false");

        assertFalse(SnapshotUtils.savepointInProgress(sessionJob.getStatus().getJobStatus()));

        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        reconciler.reconcile(sessionJob, readyContext);
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        assertFalse(SnapshotUtils.savepointInProgress(sessionJob.getStatus().getJobStatus()));

        // trigger savepoint
        var sp1SessionJob = ReconciliationUtils.clone(sessionJob);

        // do not trigger savepoint if nonce is null
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertFalse(SnapshotUtils.savepointInProgress(sp1SessionJob.getStatus().getJobStatus()));

        sp1SessionJob.getSpec().getJob().setSavepointTriggerNonce(2L);
        sp1SessionJob.getStatus().getJobStatus().setState(CREATED);
        reconciler.reconcile(sp1SessionJob, readyContext);
        // do not trigger savepoint if job is not running
        assertFalse(SnapshotUtils.savepointInProgress(sp1SessionJob.getStatus().getJobStatus()));

        sp1SessionJob.getStatus().getJobStatus().setState(RUNNING);

        reconciler.reconcile(sp1SessionJob, readyContext);
        assertTrue(SnapshotUtils.savepointInProgress(sp1SessionJob.getStatus().getJobStatus()));

        // the last reconcile nonce updated
        assertNull(
                sp1SessionJob
                        .getStatus()
                        .getReconciliationStatus()
                        .deserializeLastReconciledSpec()
                        .getJob()
                        .getSavepointTriggerNonce());

        // don't trigger new savepoint when savepoint is in progress
        sp1SessionJob.getSpec().getJob().setSavepointTriggerNonce(3L);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertEquals(
                "savepoint_trigger_0",
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerId());

        // don't trigger upgrade when savepoint is in progress
        assertEquals(
                1,
                sp1SessionJob
                        .getStatus()
                        .getReconciliationStatus()
                        .deserializeLastReconciledSpec()
                        .getJob()
                        .getParallelism());
        sp1SessionJob.getSpec().getJob().setParallelism(100);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertEquals(
                "savepoint_trigger_0",
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerId());
        assertEquals(
                SnapshotTriggerType.MANUAL,
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerType());

        // parallelism not changed
        assertEquals(
                1,
                sp1SessionJob
                        .getStatus()
                        .getReconciliationStatus()
                        .deserializeLastReconciledSpec()
                        .getJob()
                        .getParallelism());

        sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().resetTrigger();
        ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerType(),
                sp1SessionJob,
                SAVEPOINT);

        // running -> suspended
        reconciler.reconcile(sp1SessionJob, readyContext);
        sp1SessionJob
                .getStatus()
                .getJobStatus()
                .setState(org.apache.flink.api.common.JobStatus.CANCELED);
        // suspended -> running
        reconciler.reconcile(sp1SessionJob, readyContext);
        // parallelism changed
        assertEquals(
                100,
                sp1SessionJob
                        .getStatus()
                        .getReconciliationStatus()
                        .deserializeLastReconciledSpec()
                        .getJob()
                        .getParallelism());
        verifyAndSetRunningJobsToStatus(
                sp1SessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().resetTrigger();
        ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerType(),
                sp1SessionJob,
                SAVEPOINT);

        // trigger when new nonce is defined
        sp1SessionJob.getSpec().getJob().setSavepointTriggerNonce(4L);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertEquals(
                "savepoint_trigger_1",
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerId());

        sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().resetTrigger();
        ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                sp1SessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerType(),
                sp1SessionJob,
                SAVEPOINT);

        // don't trigger when nonce is cleared
        sp1SessionJob.getSpec().getJob().setSavepointTriggerNonce(null);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertFalse(SnapshotUtils.savepointInProgress(sp1SessionJob.getStatus().getJobStatus()));
    }

    @Test
    public void testTriggerCheckpoint() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        sessionJob.getSpec().getFlinkConfiguration().put(SNAPSHOT_RESOURCE_ENABLED.key(), "false");

        assertFalse(SnapshotUtils.checkpointInProgress(getJobStatus(sessionJob)));

        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        reconciler.reconcile(sessionJob, readyContext);
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        assertFalse(SnapshotUtils.checkpointInProgress(getJobStatus(sessionJob)));

        // trigger checkpoint
        var sp1SessionJob = ReconciliationUtils.clone(sessionJob);

        // do not trigger checkpoint if nonce is null
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertFalse(SnapshotUtils.checkpointInProgress(getJobStatus(sp1SessionJob)));

        getJobSpec(sp1SessionJob).setCheckpointTriggerNonce(2L);
        getJobStatus(sp1SessionJob).setState(CREATED);
        reconciler.reconcile(sp1SessionJob, readyContext);
        // do not trigger checkpoint if job is not running
        assertFalse(SnapshotUtils.checkpointInProgress(getJobStatus(sp1SessionJob)));

        getJobStatus(sp1SessionJob).setState(RUNNING);

        reconciler.reconcile(sp1SessionJob, readyContext);
        assertTrue(SnapshotUtils.checkpointInProgress(getJobStatus(sp1SessionJob)));

        // the last reconcile nonce updated
        assertNull(getReconciledJobSpec(sp1SessionJob).getCheckpointTriggerNonce());

        // don't trigger new checkpoint when checkpoint is in progress
        getJobSpec(sp1SessionJob).setCheckpointTriggerNonce(3L);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertEquals("checkpoint_trigger_0", getCheckpointInfo(sp1SessionJob).getTriggerId());

        // trigger when new nonce is defined
        getJobSpec(sp1SessionJob).setCheckpointTriggerNonce(4L);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertEquals("checkpoint_trigger_0", getCheckpointInfo(sp1SessionJob).getTriggerId());

        getCheckpointInfo(sp1SessionJob).resetTrigger();
        ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                getCheckpointInfo(sp1SessionJob).getTriggerType(), sp1SessionJob, CHECKPOINT);

        // don't trigger when nonce is cleared
        getJobSpec(sp1SessionJob).setCheckpointTriggerNonce(null);
        reconciler.reconcile(sp1SessionJob, readyContext);
        assertFalse(SnapshotUtils.checkpointInProgress(getJobStatus(sp1SessionJob)));
    }

    @Test
    public void testCancelStatelessSessionJob() throws Exception {
        testCancelStatelessSessionJob(SuspendMode.STATELESS);
    }

    @Test
    public void testCancelSessionJob() throws Exception {
        testCancelStatelessSessionJob(SuspendMode.CANCEL);
    }

    public void testCancelStatelessSessionJob(SuspendMode suspendMode) throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);

        reconciler.reconcile(sessionJob, readyContext);
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        var job = flinkService.listJobs().get(0);
        var jobStatusMessage = job.f1;
        var jobConfig = job.f2;

        sessionJob.getSpec().getJob().setUpgradeMode(UpgradeMode.STATELESS);

        // Set JobStatusMessage which may be overwritten by cancel
        job.f1 =
                new JobStatusMessage(
                        jobStatusMessage.getJobId(),
                        jobStatusMessage.getJobName(),
                        RUNNING,
                        jobStatusMessage.getStartTime());
        // Set state which must be overwritten by cancelSessionJob
        sessionJob
                .getStatus()
                .getJobStatus()
                .setState(org.apache.flink.api.common.JobStatus.RUNNING);

        flinkService.cancelSessionJob(sessionJob, suspendMode, jobConfig);

        assertEquals(1, flinkService.getCancelJobCallCount());
        assertEquals(CANCELED, job.f1.getJobState());
        assertEquals(CANCELLING, sessionJob.getStatus().getJobStatus().getState());
    }

    private static Stream<Arguments> cancelSavepointSessionJobParams() {
        return Stream.of(
                Arguments.of(INITIALIZING, true, false),
                Arguments.of(CREATED, true, false),
                Arguments.of(RUNNING, false, true),
                Arguments.of(FAILING, true, false),
                Arguments.of(CANCELLING, true, false),
                Arguments.of(CANCELED, true, false),
                Arguments.of(FINISHED, true, false),
                Arguments.of(FAILED, true, false),
                Arguments.of(RESTARTING, true, false),
                Arguments.of(SUSPENDED, true, false),
                Arguments.of(RECONCILING, true, false));
    }

    @Test
    public void testCancelSavepointSessionJobParams() {
        assertEquals(
                org.apache.flink.api.common.JobStatus.values().length,
                cancelSavepointSessionJobParams().count());
    }

    @ParameterizedTest
    @MethodSource("cancelSavepointSessionJobParams")
    public void testCancelSavepointSessionJob(
            org.apache.flink.api.common.JobStatus fromJobStatus,
            boolean shouldThrowException,
            boolean shouldCallCancel)
            throws Exception {
        assertTrue(
                !shouldThrowException || !shouldCallCancel,
                "Expecting an exception and cancel to be called is and oxymoron");

        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);

        reconciler.reconcile(sessionJob, readyContext);
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        var job = flinkService.listJobs().get(0);
        var jobStatusMessage = job.f1;
        var jobConfig = job.f2;

        sessionJob.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);

        // Set JobStatusMessage which may be overwritten by cancel
        job.f1 =
                new JobStatusMessage(
                        jobStatusMessage.getJobId(),
                        jobStatusMessage.getJobName(),
                        fromJobStatus,
                        jobStatusMessage.getStartTime());
        // Set state which must be overwritten by cancelSessionJob
        sessionJob.getStatus().getJobStatus().setState(fromJobStatus);

        if (!shouldThrowException) {
            flinkService.cancelSessionJob(sessionJob, SuspendMode.SAVEPOINT, jobConfig);
        } else {
            var e =
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    flinkService.cancelSessionJob(
                                            sessionJob, SuspendMode.SAVEPOINT, jobConfig));
            Assertions.assertTrue(e.getMessage().contains("Unexpected job status"));
        }

        if (!shouldCallCancel) {
            assertEquals(0, flinkService.getCancelJobCallCount());
            assertNull(job.f0);
            assertEquals(fromJobStatus, job.f1.getJobState());
        } else {
            assertEquals(1, flinkService.getCancelJobCallCount());
            assertEquals("savepoint_0", job.f0);
            assertEquals(FINISHED, job.f1.getJobState());
        }
        if (!shouldThrowException) {
            assertEquals(FINISHED, sessionJob.getStatus().getJobStatus().getState());
        }
    }

    private Tuple3<String, JobStatusMessage, Configuration> verifyAndReturnTheSubmittedJob(
            FlinkSessionJob sessionJob,
            List<Tuple3<String, JobStatusMessage, Configuration>> jobs) {
        var jobID = JobID.fromHexString(sessionJob.getStatus().getJobStatus().getJobId());
        var submittedJobInfo =
                jobs.stream().filter(t -> t.f1.getJobId().equals(jobID)).findAny().get();
        Assertions.assertNotNull(submittedJobInfo);
        return submittedJobInfo;
    }

    private void verifyAndSetRunningJobsToStatus(
            FlinkSessionJob sessionJob,
            JobState expectedState,
            org.apache.flink.api.common.JobStatus jobStatusObserved,
            @Nullable String expectedSavepointPath,
            List<Tuple3<String, JobStatusMessage, Configuration>> jobs) {

        var submittedJobInfo = verifyAndReturnTheSubmittedJob(sessionJob, jobs);
        assertEquals(expectedSavepointPath, submittedJobInfo.f0);

        verifyJobState(sessionJob, expectedState, jobStatusObserved);
        JobStatus jobStatus = sessionJob.getStatus().getJobStatus();
        jobStatus.setJobName(submittedJobInfo.f1.getJobName());
        jobStatus.setState(org.apache.flink.api.common.JobStatus.RUNNING);
    }

    private void verifyJobState(
            FlinkSessionJob sessionJob,
            JobState expectedState,
            org.apache.flink.api.common.JobStatus jobStatusObserved) {
        assertEquals(
                expectedState,
                sessionJob
                        .getStatus()
                        .getReconciliationStatus()
                        .deserializeLastReconciledSpec()
                        .getJob()
                        .getState());

        assertEquals(jobStatusObserved, sessionJob.getStatus().getJobStatus().getState());
    }

    @Test
    public void testJobUpgradeIgnorePendingSavepoint() throws Exception {
        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        reconciler.reconcile(sessionJob, readyContext);
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        FlinkSessionJob spSessionJob = ReconciliationUtils.clone(sessionJob);
        spSessionJob
                .getSpec()
                .getFlinkConfiguration()
                .put(SNAPSHOT_RESOURCE_ENABLED.key(), "false");
        spSessionJob
                .getSpec()
                .getJob()
                .setSavepointTriggerNonce(ThreadLocalRandom.current().nextLong());
        reconciler.reconcile(spSessionJob, readyContext);
        assertEquals(
                "savepoint_trigger_0",
                spSessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerId());
        assertEquals(
                org.apache.flink.api.common.JobStatus.RUNNING,
                spSessionJob.getStatus().getJobStatus().getState());

        configManager.updateDefaultConfig(
                Configuration.fromMap(
                        Map.of(
                                KubernetesOperatorConfigOptions.JOB_UPGRADE_IGNORE_PENDING_SAVEPOINT
                                        .key(),
                                "true")));
        // Force upgrade when savepoint is in progress.
        spSessionJob.getSpec().getJob().setParallelism(100);
        reconciler.reconcile(spSessionJob, readyContext);
        assertEquals(
                "savepoint_trigger_0",
                spSessionJob.getStatus().getJobStatus().getSavepointInfo().getTriggerId());
        assertEquals(CANCELLING, spSessionJob.getStatus().getJobStatus().getState());
    }

    @Test
    public void testJobIdGeneration() throws Exception {
        var sessionJob = TestUtils.buildSessionJob();
        sessionJob.getMetadata().setGeneration(10L);
        var readyContext = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);

        reconciler.reconcile(sessionJob, readyContext);
        Assertions.assertEquals(
                ReconciliationState.DEPLOYED,
                sessionJob.getStatus().getReconciliationStatus().getState());
        var jobID = sessionJob.getStatus().getJobStatus().getJobId();
        Assertions.assertEquals(RECONCILING, sessionJob.getStatus().getJobStatus().getState());
        Assertions.assertEquals(jobID, flinkService.listJobs().get(0).f1.getJobId().toString());

        flinkService.setSessionJobSubmittedCallback(
                () -> {
                    throw new RuntimeException("Failed after submitted job");
                });
        sessionJob.getSpec().getJob().setParallelism(10);
        // upgrade
        Assertions.assertThrows(
                RuntimeException.class,
                () -> {
                    // suspend
                    reconciler.reconcile(sessionJob, readyContext);
                    sessionJob
                            .getStatus()
                            .getJobStatus()
                            .setState(org.apache.flink.api.common.JobStatus.CANCELED);
                    // upgrade
                    reconciler.reconcile(sessionJob, readyContext);
                });

        Assertions.assertEquals(
                ReconciliationState.UPGRADING,
                sessionJob.getStatus().getReconciliationStatus().getState());
        // New jobID recorded despite failure
        Assertions.assertNotEquals(jobID, sessionJob.getStatus().getJobStatus().getJobId());
    }

    @Test
    public void testCleanupGivesUpAfterFailingForFinalizerTimeout() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        flinkService.setPortReady(false);

        // The first failure never gives up, e.g. if the operator was down for a long time
        setDeletedAgo(sessionJob, Duration.ofHours(5));
        assertCleanupFails(sessionJob);

        // Failures are propagated so JOSDK retries them until the finalizer timeout
        setDeletedAgo(sessionJob, Duration.ofMinutes(60));
        assertCleanupFails(sessionJob, 3, false);
        assertTrue(cleanupFailedEvents().stream().noneMatch(e -> isFinalizerRemoval(e)));

        // After that the finalizer is removed even though the cleanup keeps failing
        setDeletedAgo(sessionJob, Duration.ofMinutes(121));
        var deleteControl = reconciler.cleanup(sessionJob, retryContext(4, false));
        assertTrue(deleteControl.isRemoveFinalizer());
        assertEquals(1, cleanupFailedEvents().stream().filter(e -> isFinalizerRemoval(e)).count());
    }

    @Test
    public void testCleanupKeepsPollingAfterLastRetryAttempt() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        flinkService.setPortReady(false);
        setDeletedAgo(sessionJob, Duration.ofMinutes(1));

        // JOSDK stops retrying after the last attempt, so we reschedule instead of giving up early
        var deleteControl = reconciler.cleanup(sessionJob, retryContext(15, true));
        assertFalse(deleteControl.isRemoveFinalizer());
        assertTrue(deleteControl.getScheduleDelay().isPresent());

        // Same when giving up is disabled, we never give up
        var conf = configManager.getDefaultConfig();
        conf.set(
                KubernetesOperatorConfigOptions.OPERATOR_RESOURCE_CLEANUP_FINALIZER_TIMEOUT,
                Duration.ZERO);
        configManager.updateDefaultConfig(conf);
        setDeletedAgo(sessionJob, Duration.ofDays(2));
        assertCleanupFails(sessionJob, 5, false);
        deleteControl = reconciler.cleanup(sessionJob, retryContext(15, true));
        assertFalse(deleteControl.isRemoveFinalizer());
        assertTrue(deleteControl.getScheduleDelay().isPresent());
    }

    @Test
    public void testCleanupStopsWaitingForCancellationThatNeverCompletes() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        sessionJob.getStatus().getJobStatus().setState(CANCELLING);
        sessionJob
                .getStatus()
                .getJobStatus()
                .setUpdateTime(String.valueOf(System.currentTimeMillis()));

        var readyCtx = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        assertFalse(reconciler.cleanup(sessionJob, readyCtx).isRemoveFinalizer());

        // The default cluster shutdown timeout is 5 minutes
        offsetReconcilerClock(Duration.ofMinutes(6));
        assertTrue(reconciler.cleanup(sessionJob, readyCtx).isRemoveFinalizer());
        assertTrue(cleanupFailedEvents().isEmpty());
    }

    private void assertCleanupFails(FlinkSessionJob sessionJob) {
        Assertions.assertThrows(
                RuntimeException.class,
                () ->
                        reconciler.cleanup(
                                sessionJob,
                                TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient)));
    }

    private void assertCleanupFails(FlinkSessionJob sessionJob, int attempt, boolean last) {
        Assertions.assertThrows(
                RuntimeException.class,
                () -> reconciler.cleanup(sessionJob, retryContext(attempt, last)));
    }

    private Context<FlinkSessionJob> retryContext(int attemptCount, boolean lastAttempt) {
        return TestUtils.withRetryInfo(
                TestUtils.<FlinkSessionJob>createContextWithReadyFlinkDeployment(kubernetesClient),
                attemptCount,
                lastAttempt);
    }

    private static void setDeletedAgo(FlinkSessionJob sessionJob, Duration ago) {
        sessionJob.getMetadata().setDeletionTimestamp(Instant.now().minus(ago).toString());
    }

    private void offsetReconcilerClock(Duration offset) {
        testClock = Clock.offset(testClock, offset);
        sessionJobReconciler.setClock(testClock);
    }

    private static boolean isFinalizerRemoval(Event event) {
        return event.getMessage().contains("removing finalizer");
    }

    private List<Event> eventsWithReason(EventRecorder.Reason reason) {
        return flinkResourceEventCollector.events.stream()
                .filter(e -> reason.name().equals(e.getReason()))
                .collect(Collectors.toList());
    }

    private List<Event> cleanupFailedEvents() {
        return flinkResourceEventCollector.events.stream()
                .filter(e -> EventRecorder.Reason.CleanupFailed.name().equals(e.getReason()))
                .collect(Collectors.toList());
    }

    @Test
    public void testCleanupWithDeletingSessionCluster() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Cleanup with session cluster in DELETING state - should proceed without cancellation
        var deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithFlinkDeploymentInLifecycleState(
                                ResourceLifecycleState.DELETING));
        assertTrue(deleteControl.isRemoveFinalizer());
        // No cancellation attempted, job still in RUNNING state
        assertEquals(RUNNING, flinkService.listJobs().get(0).f1.getJobState());
    }

    @Test
    public void testCleanupWithDeletedSessionCluster() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Cleanup with session cluster in DELETED state - should proceed without cancellation
        var deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithFlinkDeploymentInLifecycleState(
                                ResourceLifecycleState.DELETED));
        assertTrue(deleteControl.isRemoveFinalizer());
        // No cancellation attempted, job still in RUNNING state
        assertEquals(RUNNING, flinkService.listJobs().get(0).f1.getJobState());
    }

    @ParameterizedTest
    @EnumSource(
            value = ResourceLifecycleState.class,
            names = {"DELETING", "DELETED"})
    public void testCleanupWithDeletingClusterBlockOnSessionJobsDisabled(
            ResourceLifecycleState lifecycleState) throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        var ctx =
                TestUtils.createContextWithReadyFlinkDeploymentInLifecycleState(
                        lifecycleState,
                        Map.of(
                                KubernetesOperatorConfigOptions.BLOCK_ON_SESSION_JOBS.key(),
                                "false"));
        var deleteControl = reconciler.cleanup(sessionJob, ctx);

        assertTrue(deleteControl.isRemoveFinalizer());
        // Bypass fired: no cancellation attempted, job still RUNNING.
        assertEquals(RUNNING, flinkService.listJobs().get(0).f1.getJobState());
    }

    @ParameterizedTest
    @EnumSource(
            value = ResourceLifecycleState.class,
            names = {"DELETING", "DELETED"})
    public void testCleanupWithDeletingClusterBlockOnSessionJobsEnabled(
            ResourceLifecycleState lifecycleState) throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        var ctx =
                TestUtils.createContextWithReadyFlinkDeploymentInLifecycleState(
                        lifecycleState,
                        Map.of(
                                KubernetesOperatorConfigOptions.BLOCK_ON_SESSION_JOBS.key(),
                                "true"));
        var deleteControl = reconciler.cleanup(sessionJob, ctx);

        // Cancellation was initiated: cancelJobOrError returns pending so the reconciler
        // reschedules and holds the finalizer until the cancel is re-observed. The job has
        // already transitioned to CANCELED on the cluster side (TestingFlinkService).
        assertFalse(deleteControl.isRemoveFinalizer());
        assertEquals(10_000L, deleteControl.getScheduleDelay().orElse(null));
        assertEquals(CANCELED, flinkService.listJobs().get(0).f1.getJobState());
    }

    @Test
    public void testCleanupWithUnhealthySessionClusterNoHa() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Cleanup with unhealthy session cluster and no HA - should proceed without cancellation
        var deleteControl =
                reconciler.cleanup(
                        sessionJob, TestUtils.createContextWithUnhealthyFlinkDeployment(false));
        assertTrue(deleteControl.isRemoveFinalizer());
        // No cancellation attempted, job still in RUNNING state
        assertEquals(RUNNING, flinkService.listJobs().get(0).f1.getJobState());
    }

    @Test
    public void testCleanupWithUnhealthySessionClusterWithHa() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Cleanup with unhealthy session cluster and HA enabled - should reschedule and wait
        var deleteControl =
                reconciler.cleanup(
                        sessionJob, TestUtils.createContextWithUnhealthyFlinkDeployment(true));
        assertFalse(deleteControl.isRemoveFinalizer());
        assertEquals(10_000, deleteControl.getScheduleDelay().get());
        // No cancellation attempted, job still in RUNNING state
        assertEquals(RUNNING, flinkService.listJobs().get(0).f1.getJobState());
    }

    @Test
    public void testCleanupWithPendingCancellationAndClusterNotFound() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Simulate a pending cancellation (e.g. cancel was initiated in a prior reconciliation)
        sessionJob.getStatus().getJobStatus().setState(CANCELLING);

        // Cluster is no longer available - should proceed with deletion rather than being blocked
        var deleteControl = reconciler.cleanup(sessionJob, TestUtils.createEmptyContext());
        assertTrue(deleteControl.isRemoveFinalizer());
    }

    @Test
    public void testCleanupWithPendingCancellationAndDeletingCluster() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Simulate a pending cancellation
        sessionJob.getStatus().getJobStatus().setState(CANCELLING);

        // Cluster is being deleted - should proceed with deletion rather than being blocked
        var deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithFlinkDeploymentInLifecycleState(
                                ResourceLifecycleState.DELETING));
        assertTrue(deleteControl.isRemoveFinalizer());
    }

    @Test
    public void testCleanupWithPendingCancellationAndUnhealthyClusterNoHa() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Simulate a pending cancellation
        sessionJob.getStatus().getJobStatus().setState(CANCELLING);

        // Cluster is unhealthy with no HA - should proceed with deletion rather than being blocked
        var deleteControl =
                reconciler.cleanup(
                        sessionJob, TestUtils.createContextWithUnhealthyFlinkDeployment(false));
        assertTrue(deleteControl.isRemoveFinalizer());
    }

    @Test
    public void testCleanupWithPendingCancellationAndReadyCluster() throws Exception {
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        // Submit and set running
        reconciler.reconcile(
                sessionJob, TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertEquals(1, flinkService.listJobs().size());
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        // Simulate a pending cancellation
        sessionJob.getStatus().getJobStatus().setState(CANCELLING);

        // Cluster is ready - should still wait for the pending cancellation to complete
        var deleteControl =
                reconciler.cleanup(
                        sessionJob,
                        TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient));
        assertFalse(deleteControl.isRemoveFinalizer());
        assertEquals(10_000, deleteControl.getScheduleDelay().get());
    }

    @Test
    public void testSavepointRedeployAfterSavepointSuspend() throws Exception {
        // submit job
        var readyCtx = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();
        sessionJob.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);

        // reconcile and verify
        reconciler.reconcile(sessionJob, readyCtx);
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());
        Assertions.assertNotNull(sessionJob.getStatus().getJobStatus().getJobId());

        // savepoint suspend
        sessionJob.getSpec().getJob().setState(JobState.SUSPENDED);

        // reconcile and verify
        reconciler.reconcile(sessionJob, readyCtx);
        verifyJobState(sessionJob, JobState.SUSPENDED, FINISHED);
        assertNull(sessionJob.getStatus().getJobStatus().getJobId());

        flinkService.clear();

        // request redeploy from explicit savepoint
        sessionJob.getSpec().getJob().setState(JobState.RUNNING);
        sessionJob.getSpec().getJob().setInitialSavepointPath("s3://bucket/savepoint-explicit");
        sessionJob.getSpec().getJob().setSavepointRedeployNonce(1L);

        // reconcile and verify
        reconciler.reconcile(sessionJob, readyCtx);
        assertEquals(1, flinkService.listJobs().size());
        assertEquals(
                "s3://bucket/savepoint-explicit",
                verifyAndReturnTheSubmittedJob(sessionJob, flinkService.listJobs()).f0);
    }

    @Test
    public void testSavepointRedeployRecoversFromFailedDeployment() throws Exception {
        var readyCtx = TestUtils.createContextWithReadyFlinkDeployment(kubernetesClient);
        FlinkSessionJob sessionJob = TestUtils.buildSessionJob();

        reconciler.reconcile(sessionJob, readyCtx);
        verifyAndSetRunningJobsToStatus(
                sessionJob, JobState.RUNNING, RECONCILING, null, flinkService.listJobs());

        sessionJob.getSpec().getJob().setInitialSavepointPath("s3://bucket/savepoint-explicit");
        sessionJob.getSpec().getJob().setSavepointRedeployNonce(1L);

        // The running job is cancelled but the deployment attempt fails
        flinkService.setDeployFailure(true);
        assertThrows(Exception.class, () -> reconciler.reconcile(sessionJob, readyCtx));
        statusRecorder.updateStatusFromCache(sessionJob);

        // The target spec must be recorded before the deployment attempt, otherwise the next
        // reconciliation would detect the savepointRedeployNonce change again and repeat the
        // cancel + redeploy cycle forever
        var status = sessionJob.getStatus();
        assertEquals(ReconciliationState.UPGRADING, status.getReconciliationStatus().getState());
        var lastReconciledJob =
                status.getReconciliationStatus().deserializeLastReconciledSpec().getJob();
        assertEquals(1L, lastReconciledJob.getSavepointRedeployNonce());
        assertEquals(JobState.SUSPENDED, lastReconciledJob.getState());
        assertEquals(UpgradeMode.SAVEPOINT, lastReconciledJob.getUpgradeMode());
        assertEquals(
                "s3://bucket/savepoint-explicit", status.getJobStatus().getUpgradeSavepointPath());

        // The next reconciliation restores from the recorded savepoint
        flinkService.setDeployFailure(false);
        reconciler.reconcile(sessionJob, readyCtx);
        assertEquals(
                "s3://bucket/savepoint-explicit",
                verifyAndReturnTheSubmittedJob(sessionJob, flinkService.listJobs()).f0);
        assertEquals(ReconciliationState.DEPLOYED, status.getReconciliationStatus().getState());
        lastReconciledJob =
                status.getReconciliationStatus().deserializeLastReconciledSpec().getJob();
        assertEquals(1L, lastReconciledJob.getSavepointRedeployNonce());
        assertEquals(JobState.RUNNING, lastReconciledJob.getState());
        // Like a redeploy that succeeds on the first attempt, a retried one cannot be rolled back
        assertTrue(status.getReconciliationStatus().isLastReconciledSpecStable());
    }
}
