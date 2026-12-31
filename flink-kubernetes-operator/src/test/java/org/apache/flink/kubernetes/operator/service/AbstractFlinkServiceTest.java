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

package org.apache.flink.kubernetes.operator.service;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingClusterClient;
import org.apache.flink.kubernetes.operator.TestingRestClient;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.FlinkVersion;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.status.CheckpointType;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.JobManagerDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.JobStatus;
import org.apache.flink.kubernetes.operator.api.status.SnapshotTriggerType;
import org.apache.flink.kubernetes.operator.artifact.ArtifactManager;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.config.FlinkOperatorConfiguration;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.exception.UpgradeFailureException;
import org.apache.flink.kubernetes.operator.observer.CheckpointFetchResult;
import org.apache.flink.kubernetes.operator.observer.SavepointFetchResult;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.runtime.checkpoint.CheckpointStatsStatus;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.highavailability.nonha.standalone.StandaloneClientHAServices;
import org.apache.flink.runtime.instance.HardwareDescription;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.webmonitor.JobDetails;
import org.apache.flink.runtime.messages.webmonitor.MultipleJobsDetails;
import org.apache.flink.runtime.rest.RestClient;
import org.apache.flink.runtime.rest.handler.async.AsynchronousOperationResult;
import org.apache.flink.runtime.rest.handler.async.TriggerResponse;
import org.apache.flink.runtime.rest.messages.DashboardConfiguration;
import org.apache.flink.runtime.rest.messages.JobExceptionsInfoWithHistory;
import org.apache.flink.runtime.rest.messages.JobPlanInfo;
import org.apache.flink.runtime.rest.messages.JobVertexIdPathParameter;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.MessageParameters;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.TriggerId;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointInfo;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatistics;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatusMessageParameters;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointTriggerMessageParameters;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointingStatistics;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointingStatisticsHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.UpperLimitExceptionParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetric;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetricsResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsParameters;
import org.apache.flink.runtime.rest.messages.job.metrics.IOMetricsInfo;
import org.apache.flink.runtime.rest.messages.job.metrics.JobMetricsMessageParameters;
import org.apache.flink.runtime.rest.messages.job.metrics.Metric;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricCollectionResponseBody;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointDisposalRequest;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointInfo;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointStatusMessageParameters;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointTriggerMessageParameters;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointTriggerRequestBody;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerInfo;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersInfo;
import org.apache.flink.runtime.rest.util.RestClientException;
import org.apache.flink.runtime.rest.util.RestMapperUtils;
import org.apache.flink.runtime.scheduler.stopwithsavepoint.StopWithSavepointStoppingException;
import org.apache.flink.runtime.state.memory.NonPersistentMetadataCheckpointStorageLocation;
import org.apache.flink.runtime.taskexecutor.TaskExecutorMemoryConfiguration;
import org.apache.flink.runtime.webmonitor.handlers.JarDeleteHeaders;
import org.apache.flink.runtime.webmonitor.handlers.JarRunRequestBody;
import org.apache.flink.runtime.webmonitor.handlers.JarUploadHeaders;
import org.apache.flink.runtime.webmonitor.handlers.JarUploadResponseBody;
import org.apache.flink.util.ConfigurationException;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.SerializedThrowable;
import org.apache.flink.util.concurrent.Executors;
import org.apache.flink.util.function.TriFunction;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.TooLongFrameException;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.fabric8.kubernetes.api.model.ListMeta;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.api.model.WatchEvent;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentList;
import io.fabric8.kubernetes.api.model.apps.DeploymentListBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.KubernetesClientTimeoutException;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.flink.api.common.JobStatus.CANCELLING;
import static org.apache.flink.api.common.JobStatus.CREATED;
import static org.apache.flink.api.common.JobStatus.FAILING;
import static org.apache.flink.api.common.JobStatus.FINISHED;
import static org.apache.flink.api.common.JobStatus.RUNNING;
import static org.apache.flink.kubernetes.operator.config.FlinkConfigBuilder.FLINK_VERSION;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_SAVEPOINT_FORMAT_TYPE;
import static org.apache.flink.util.ExceptionUtils.findThrowable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * @link FlinkService unit tests
 */
@EnableKubernetesMockClient(crud = true)
public class AbstractFlinkServiceTest {

    @TempDir Path tempDir;
    File testJar;

    private KubernetesClient client;
    private KubernetesMockServer mockServer;
    private final Configuration configuration = new Configuration();

    private final FlinkConfigManager configManager = new FlinkConfigManager(configuration);
    private FlinkOperatorConfiguration operatorConfig;
    private ExecutorService executorService;

    private ArtifactManager artifactManager;

    @BeforeEach
    public void setup() {
        configuration.set(KubernetesConfigOptions.CLUSTER_ID, TestUtils.TEST_DEPLOYMENT_NAME);
        configuration.set(KubernetesConfigOptions.NAMESPACE, TestUtils.TEST_NAMESPACE);
        configuration.set(FLINK_VERSION, FlinkVersion.v1_18);
        operatorConfig = FlinkOperatorConfiguration.fromConfiguration(configuration);
        executorService = Executors.newDirectExecutorService();
        testJar = tempDir.resolve("test.jar").toFile();
        artifactManager =
                new ArtifactManager(configManager) {
                    @Override
                    public File fetch(
                            String jarURI, Configuration flinkConfiguration, String targetDirStr)
                            throws IOException {
                        Files.writeString(testJar.toPath(), "test");
                        return testJar;
                    }
                };
    }

    @ParameterizedTest
    @MethodSource("org.apache.flink.kubernetes.operator.TestUtils#flinkVersions")
    public void sessionJobSubmissionTest(FlinkVersion flinkVersion) throws Exception {
        var jarRuns = new ArrayList<JarRunRequestBody>();
        var flinkService =
                getTestingService(
                        (h, p, b) -> {
                            if (b instanceof JarRunRequestBody) {
                                jarRuns.add((JarRunRequestBody) b);
                                return CompletableFuture.completedFuture(null);
                            } else if (h instanceof JarUploadHeaders) {
                                return CompletableFuture.completedFuture(
                                        new JarUploadResponseBody("test"));
                            } else if (h instanceof JarDeleteHeaders) {
                                return CompletableFuture.completedFuture(null);
                            }

                            throw new UnsupportedOperationException("Unknown request");
                        });
        var session = TestUtils.buildSessionCluster(flinkVersion);
        session.getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(session.getSpec(), session);

        var job = TestUtils.buildSessionJob();
        var deployConf =
                configManager.getSessionJobConfig(
                        job.getMetadata().getName(), session, job.getSpec());
        flinkService.submitJobToSessionCluster(
                job.getMetadata(), job.getSpec(), JobID.generate(), deployConf, null);

        // Make sure that deploy conf was passed to jar run
        if (flinkVersion.isEqualOrNewer(FlinkVersion.v1_17)) {
            assertEquals(deployConf.toMap(), jarRuns.get(0).getFlinkConfiguration().toMap());
        } else {
            assertTrue(jarRuns.get(0).getFlinkConfiguration().toMap().isEmpty());
        }
    }

    @Test
    public void jarRunErrorHandlingTest() throws Exception {
        List<JarRunRequestBody> jarRuns = new ArrayList<>();
        AtomicBoolean deleted = new AtomicBoolean(false);
        var flinkService =
                getTestingService(
                        (h, p, b) -> {
                            if (b instanceof JarRunRequestBody) {
                                jarRuns.add((JarRunRequestBody) b);
                                return CompletableFuture.failedFuture(
                                        new Exception("RunException"));
                            } else if (h instanceof JarDeleteHeaders) {
                                deleted.set(true);
                                return CompletableFuture.failedFuture(
                                        new Exception("DeleteException"));
                            }

                            fail();
                            return null;
                        });

        var job = TestUtils.buildSessionJob();
        var jobId = new JobID();

        assertThrows(
                FlinkRuntimeException.class,
                () ->
                        flinkService.runJar(
                                job.getSpec().getJob(),
                                jobId,
                                new JarUploadResponseBody("test"),
                                configuration,
                                null));
        assertEquals(jobId, jarRuns.get(0).getJobId());
        assertTrue(deleted.get());
    }

    private TestingService getTestingService(
            TriFunction<
                            MessageHeaders<?, ?, ?>,
                            MessageParameters,
                            RequestBody,
                            CompletableFuture<ResponseBody>>
                    requestProcessor)
            throws Exception {
        var testingClusterClient = new TestingClusterClient<String>(configuration);
        testingClusterClient.setRequestProcessor(requestProcessor);
        var testingRestClient = new TestingRestClient(configuration);
        testingRestClient.setRequestProcessor(requestProcessor);
        return new TestingService(testingClusterClient, testingRestClient);
    }

    @Test
    public void cancelJobWithStatelessUpgradeModeTest() throws Exception {
        final TestingClusterClient<String> testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        final CompletableFuture<JobID> cancelFuture = new CompletableFuture<>();
        testingClusterClient.setCancelFunction(
                jobID -> {
                    cancelFuture.complete(jobID);
                    return CompletableFuture.completedFuture(Acknowledge.get());
                });

        var flinkService = new TestingService(testingClusterClient);

        JobID jobID = JobID.generate();
        FlinkDeployment deployment = TestUtils.buildApplicationCluster();
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());

        deployment.getStatus().setJobManagerDeploymentStatus(JobManagerDeploymentStatus.READY);
        deployment.getStatus().getJobStatus().setState(RUNNING);
        flinkService.cancelJob(
                deployment,
                SuspendMode.STATELESS,
                configManager.getObserveConfig(deployment),
                false);
        assertTrue(cancelFuture.isDone());
        assertEquals(jobID, cancelFuture.get());
        assertNull(jobStatus.getSavepointInfo().getLastSavepoint());
        assertNull(jobStatus.getUpgradeSavepointPath());
        assertEquals(FINISHED, jobStatus.getState());
        assertEquals(
                List.of(
                        Tuple2.of(
                                deployment.getMetadata().getNamespace(),
                                deployment.getMetadata().getName())),
                flinkService.deleted);
        assertEquals(
                List.of(
                        Tuple2.of(
                                deployment.getMetadata().getNamespace(),
                                deployment.getMetadata().getName())),
                flinkService.haDeleted);
    }

    @ParameterizedTest
    @ValueSource(ints = {404, 409, 500})
    public void cancelErrorHandling(int statusCode) throws Exception {

        var flinkService = getTestingService("errrr", HttpResponseStatus.valueOf(statusCode));

        JobID jobID = JobID.generate();
        var job = TestUtils.buildSessionJob();
        var jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(job, new Configuration());

        if (statusCode == 500) {
            assertThrows(
                    Exception.class,
                    () ->
                            flinkService.cancelSessionJob(
                                    job, SuspendMode.STATELESS, new Configuration()));
            assertEquals(RUNNING, jobStatus.getState());
        } else {
            flinkService.cancelSessionJob(job, SuspendMode.STATELESS, new Configuration());
            assertEquals(FINISHED, jobStatus.getState());
            assertNull(jobStatus.getJobId());
        }
    }

    @Test
    public void cancelErrorHandlingWithTerminalStateMessage() throws Exception {
        var flinkService =
                getTestingService(
                        "Job cancellation failed because the job has already reached another terminal state (FAILED).",
                        HttpResponseStatus.BAD_REQUEST);

        JobID jobID = JobID.generate();
        var job = TestUtils.buildSessionJob();
        var jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(job, new Configuration());

        flinkService.cancelSessionJob(job, SuspendMode.STATELESS, new Configuration());
        assertEquals(FINISHED, jobStatus.getState());
        assertNull(jobStatus.getJobId());
    }

    /**
     * A session job suspended with a savepoint has its jobId cleared and a terminal state.
     * Redeploying from that state should recognise the null jobId as an already-missing job instead
     * of trying to parse it.
     */
    @Test
    public void cancelSessionJobWithStatelessModeAndNoJobId() throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        testingClusterClient.setCancelFunction(
                jobID -> {
                    fail("cancel should not be called for a job with no recorded jobId");
                    return null;
                });
        var flinkService = new TestingService(testingClusterClient);

        var job = TestUtils.buildSessionJob();
        var jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(null);
        jobStatus.setState(FINISHED);
        ReconciliationUtils.updateStatusForDeployedSpec(job, new Configuration());

        var result = flinkService.cancelSessionJob(job, SuspendMode.STATELESS, new Configuration());
        assertFalse(result.isPending());
        assertEquals(FINISHED, jobStatus.getState());
        assertNull(jobStatus.getJobId());
    }

    /**
     * Reproduces the operator-upgrade scenario for Session Mode with CANCEL upgrade mode: when a
     * running session job's JobManager has already moved the job into a terminal state (e.g.
     * FAILED) and the operator (after a restart/upgrade) tries to cancel it, the cancellation
     * request comes back with "already reached another terminal state". Previously this caused the
     * finalizer to never be removed, leaving the CR stuck in Terminating.
     */
    @Test
    public void cancelSessionJobWithCancelModeAndTerminalStateMessage() throws Exception {
        var flinkService =
                getTestingService(
                        "Job cancellation failed because the job has already reached another terminal state (FAILED).",
                        HttpResponseStatus.BAD_REQUEST);

        JobID jobID = JobID.generate();
        var job = TestUtils.buildSessionJob();
        var jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(job, new Configuration());

        var result = flinkService.cancelSessionJob(job, SuspendMode.CANCEL, new Configuration());
        // Must NOT be pending — the CR would otherwise be stuck in Terminating indefinitely
        assertFalse(result.isPending());
        assertEquals(FINISHED, jobStatus.getState());
        assertNull(jobStatus.getJobId());
    }

    @Nonnull
    private TestingService getTestingService(String message, HttpResponseStatus badRequest)
            throws Exception {
        final var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        testingClusterClient.setCancelFunction(
                jobID ->
                        CompletableFuture.failedFuture(
                                new RuntimeException(
                                        new RestClientException(message, badRequest))));
        return new TestingService(testingClusterClient);
    }

    /**
     * Reproduces FLINK-37766 for Application Mode: when a running application job's JobManager has
     * moved the job to a terminal state (e.g. FAILED due to HA desync) and the operator tries to
     * cancel the job with CANCEL suspend mode (used for last-state upgrades), the "already reached
     * another terminal state" response previously caused the operator to always return
     * CancelResult.pending(), looping forever without completing the upgrade/deletion.
     */
    @Test
    public void cancelApplicationJobWithCancelModeAndTerminalStateMessage() throws Exception {
        var flinkService =
                getTestingService(
                        "Job cancellation failed because the job has already reached another terminal state (FAILED).",
                        HttpResponseStatus.BAD_REQUEST);

        JobID jobID = JobID.generate();
        FlinkDeployment deployment = TestUtils.buildApplicationCluster();
        deployment.getStatus().setJobManagerDeploymentStatus(JobManagerDeploymentStatus.READY);
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());

        var result =
                flinkService.cancelJob(
                        deployment,
                        SuspendMode.CANCEL,
                        configManager.getObserveConfig(deployment),
                        false);
        // Must NOT be pending — the operator would otherwise loop forever on the upgrade
        assertFalse(result.isPending());
        assertEquals(FINISHED, jobStatus.getState());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void cancelJobWithSavepointUpgradeModeTest(boolean deleteAfterSavepoint)
            throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        CompletableFuture<Tuple3<JobID, Boolean, String>> stopWithSavepointFuture =
                new CompletableFuture<>();
        var savepointPath = "file:///path/of/svp-1";
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);
        testingClusterClient.setStopWithSavepointFunction(
                (jobID, advanceToEndOfEventTime, savepointDir) -> {
                    stopWithSavepointFuture.complete(
                            new Tuple3<>(jobID, advanceToEndOfEventTime, savepointDir));
                    return CompletableFuture.completedFuture(savepointPath);
                });

        var flinkService = new TestingService(testingClusterClient);

        JobID jobID = JobID.generate();
        FlinkDeployment deployment = TestUtils.buildApplicationCluster();
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(CheckpointingOptions.SAVEPOINT_DIRECTORY.key(), savepointPath);
        deployment.getStatus().setJobManagerDeploymentStatus(JobManagerDeploymentStatus.READY);
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());

        var result =
                flinkService.cancelJob(
                        deployment,
                        SuspendMode.SAVEPOINT,
                        configManager.getObserveConfig(deployment),
                        deleteAfterSavepoint);
        assertEquals(savepointPath, result.getSavepointPath().get());

        assertTrue(stopWithSavepointFuture.isDone());
        assertEquals(jobID, stopWithSavepointFuture.get().f0);
        assertFalse(stopWithSavepointFuture.get().f1);
        assertEquals(savepointPath, stopWithSavepointFuture.get().f2);

        assertEquals(jobStatus.getState(), org.apache.flink.api.common.JobStatus.FINISHED);
        assertEquals(
                deployment.getStatus().getJobManagerDeploymentStatus(),
                deleteAfterSavepoint
                        ? JobManagerDeploymentStatus.MISSING
                        : JobManagerDeploymentStatus.READY);
        if (deleteAfterSavepoint) {
            assertEquals(
                    List.of(
                            Tuple2.of(
                                    deployment.getMetadata().getNamespace(),
                                    deployment.getMetadata().getName())),
                    flinkService.deleted);
        } else {
            assertTrue(flinkService.deleted.isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void savepointErrorTest(boolean deserializable) throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        var savepointPath = "file:///path/of/svp-1";
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);

        var savepointErr = new SerializedThrowable(new Exception("sp test err"));
        if (!deserializable) {
            var cachedException = SerializedThrowable.class.getDeclaredField("cachedException");
            cachedException.setAccessible(true);
            cachedException.set(savepointErr, null);

            var bytes = SerializedThrowable.class.getDeclaredField("serializedException");
            bytes.setAccessible(true);
            bytes.set(savepointErr, new byte[] {1, 2, 3});
        }

        testingClusterClient.setStopWithSavepointFunction(
                (jobID, advanceToEndOfEventTime, savepointDir) -> {
                    CompletableFuture<String> result = new CompletableFuture<>();
                    result.completeExceptionally(savepointErr);
                    return result;
                });

        var flinkService = new TestingService(testingClusterClient);

        FlinkDeployment deployment = TestUtils.buildApplicationCluster();
        deployment.getStatus().setJobManagerDeploymentStatus(JobManagerDeploymentStatus.READY);
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(JobID.generate().toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());

        assertThrows(
                UpgradeFailureException.class,
                () ->
                        flinkService.cancelJob(
                                deployment,
                                SuspendMode.SAVEPOINT,
                                configManager.getObserveConfig(deployment),
                                true),
                "sp test err");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void cancelJobWithDrainOnSavepointUpgradeModeTest(boolean drainOnSavepoint)
            throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        CompletableFuture<Tuple3<JobID, Boolean, String>> stopWithSavepointFuture =
                new CompletableFuture<>();
        var savepointPath = "file:///path/of/svp-1";
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);

        testingClusterClient.setStopWithSavepointFunction(
                (jobID, advanceToEndOfEventTime, savepointDir) -> {
                    stopWithSavepointFuture.complete(
                            new Tuple3<>(jobID, advanceToEndOfEventTime, savepointDir));
                    return CompletableFuture.completedFuture(savepointPath);
                });

        var flinkService = new TestingService(testingClusterClient);

        JobID jobID = JobID.generate();
        FlinkDeployment deployment = TestUtils.buildApplicationCluster();
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(CheckpointingOptions.SAVEPOINT_DIRECTORY.key(), savepointPath);
        deployment.getStatus().setJobManagerDeploymentStatus(JobManagerDeploymentStatus.READY);
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());

        if (drainOnSavepoint) {
            deployment
                    .getSpec()
                    .getFlinkConfiguration()
                    .put(KubernetesOperatorConfigOptions.SAVEPOINT_ON_DELETION.key(), "true");
            deployment
                    .getSpec()
                    .getFlinkConfiguration()
                    .put(KubernetesOperatorConfigOptions.DRAIN_ON_SAVEPOINT_DELETION.key(), "true");
        }

        var result =
                flinkService.cancelJob(
                        deployment,
                        SuspendMode.SAVEPOINT,
                        configManager.getObserveConfig(deployment),
                        true);
        assertEquals(savepointPath, result.getSavepointPath().get());

        assertTrue(stopWithSavepointFuture.isDone());
        assertEquals(jobID, stopWithSavepointFuture.get().f0);
        assertEquals(jobStatus.getState(), org.apache.flink.api.common.JobStatus.FINISHED);

        if (drainOnSavepoint) {
            assertTrue(stopWithSavepointFuture.get().f1);
        } else {
            assertFalse(stopWithSavepointFuture.get().f1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void cancelSessionJobWithDrainOnSavepointUpgradeModeTest(boolean drainOnSavepoint)
            throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        CompletableFuture<Tuple3<JobID, Boolean, String>> stopWithSavepointFuture =
                new CompletableFuture<>();
        var savepointPath = "file:///path/of/svp-1";
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);

        testingClusterClient.setStopWithSavepointFunction(
                (jobID, advanceToEndOfEventTime, savepointDir) -> {
                    stopWithSavepointFuture.complete(
                            new Tuple3<>(jobID, advanceToEndOfEventTime, savepointDir));
                    return CompletableFuture.completedFuture(savepointPath);
                });

        var flinkService = new TestingService(testingClusterClient);

        JobID jobID = JobID.generate();
        var session = TestUtils.buildSessionCluster(configuration.get(FLINK_VERSION));
        session.getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(session.getSpec(), session);
        var job = TestUtils.buildSessionJob();

        job.getSpec()
                .getFlinkConfiguration()
                .put(CheckpointingOptions.SAVEPOINT_DIRECTORY.key(), savepointPath);

        JobStatus jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(job, new Configuration());

        if (drainOnSavepoint) {
            job.getSpec()
                    .getFlinkConfiguration()
                    .put(KubernetesOperatorConfigOptions.SAVEPOINT_ON_DELETION.key(), "true");
            job.getSpec()
                    .getFlinkConfiguration()
                    .put(KubernetesOperatorConfigOptions.DRAIN_ON_SAVEPOINT_DELETION.key(), "true");
        }
        var deployConf =
                configManager.getSessionJobConfig(
                        job.getMetadata().getName(), session, job.getSpec());

        var result = flinkService.cancelSessionJob(job, SuspendMode.SAVEPOINT, deployConf);
        assertTrue(stopWithSavepointFuture.isDone());
        assertEquals(jobID, stopWithSavepointFuture.get().f0);
        assertEquals(jobStatus.getState(), org.apache.flink.api.common.JobStatus.FINISHED);

        assertEquals(savepointPath, result.getSavepointPath().get());

        if (drainOnSavepoint) {
            assertTrue(stopWithSavepointFuture.get().f1);
        } else {
            assertFalse(stopWithSavepointFuture.get().f1);
        }
    }

    @Test
    public void jobCancelTest() throws Exception {
        var deployment = TestUtils.buildApplicationCluster();
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        var flinkService = new TestingService(testingClusterClient);

        JobID jobID = JobID.generate();
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(FAILING);

        flinkService.cancelJob(
                deployment, SuspendMode.CANCEL, configManager.getObserveConfig(deployment), false);
        assertTrue(flinkService.haDeleted.isEmpty());
        assertTrue(flinkService.deleted.isEmpty());
        assertEquals(CANCELLING, jobStatus.getState());
    }

    @Test
    public void getJobStatusReportsPartlyStartedJobAsRunningOnlyInBatchModeTest() throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        var flinkService = new TestingService(testingClusterClient);
        var jobId = new JobID();
        var tasksPerState = new int[ExecutionState.values().length];
        tasksPerState[ExecutionState.FINISHED.ordinal()] = 2;
        tasksPerState[ExecutionState.RUNNING.ordinal()] = 1;
        tasksPerState[ExecutionState.CREATED.ordinal()] = 1;
        var jobDetailsWithCreatedTask =
                new JobDetails(jobId, "batch-job", 0, -1, 0, RUNNING, 0, tasksPerState, 4);
        testingClusterClient.setRequestProcessor(
                (headers, parameters, request) ->
                        CompletableFuture.completedFuture(
                                new MultipleJobsDetails(List.of(jobDetailsWithCreatedTask))));

        assertThat(flinkService.getJobStatus(configuration, jobId).get().getJobState())
                .isEqualTo(CREATED);

        var batchConf = new Configuration(configuration);
        batchConf.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);

        assertThat(flinkService.getJobStatus(batchConf, jobId).get().getJobState())
                .isEqualTo(RUNNING);
    }

    @Test
    public void getJobStatusReportsUnparseableRuntimeModeAsStreamingTest() throws Exception {
        var testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        var flinkService = new TestingService(testingClusterClient);
        var jobId = new JobID();
        var tasksPerState = new int[ExecutionState.values().length];
        tasksPerState[ExecutionState.RUNNING.ordinal()] = 1;
        tasksPerState[ExecutionState.CREATED.ordinal()] = 1;
        var jobDetails = new JobDetails(jobId, "job", 0, -1, 0, RUNNING, 0, tasksPerState, 2);
        testingClusterClient.setRequestProcessor(
                (headers, parameters, request) ->
                        CompletableFuture.completedFuture(
                                new MultipleJobsDetails(List.of(jobDetails))));

        var conf = new Configuration(configuration);
        conf.setString(ExecutionOptions.RUNTIME_MODE.key(), "BACTH");

        assertThat(flinkService.getJobStatus(conf, jobId).get().getJobState()).isEqualTo(CREATED);
    }

    @Test
    public void deletionPropagationTest() {
        var propagation = new ArrayList<DeletionPropagation>();
        TestingService flinkService =
                new TestingService(null) {
                    @Override
                    protected void deleteClusterInternal(
                            String ns,
                            String clusterId,
                            Configuration conf,
                            DeletionPropagation deletionPropagation) {
                        propagation.add(deletionPropagation);
                    }
                };

        flinkService.deleteClusterDeployment(
                new ObjectMeta(), new FlinkDeploymentStatus(), configuration, true);
        assertEquals(DeletionPropagation.FOREGROUND, propagation.get(0));

        configuration.set(
                KubernetesOperatorConfigOptions.RESOURCE_DELETION_PROPAGATION,
                DeletionPropagation.BACKGROUND);
        operatorConfig = FlinkOperatorConfiguration.fromConfiguration(configuration);

        flinkService =
                new TestingService(null) {
                    @Override
                    protected void deleteClusterInternal(
                            String ns,
                            String clusterId,
                            Configuration conf,
                            DeletionPropagation deletionPropagation) {
                        propagation.add(deletionPropagation);
                    }
                };
        flinkService.deleteClusterDeployment(
                new ObjectMeta(), new FlinkDeploymentStatus(), configuration, true);
        assertEquals(DeletionPropagation.BACKGROUND, propagation.get(1));
    }

    @Test
    public void triggerSavepointTest() throws Exception {
        CompletableFuture<Tuple3<JobID, String, Boolean>> triggerSavepointFuture =
                new CompletableFuture<>();
        String savepointPath = "file:///path/of/svp";
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);
        var flinkService =
                getTestingService(
                        (headers, parameters, requestBody) -> {
                            triggerSavepointFuture.complete(
                                    new Tuple3<>(
                                            ((SavepointTriggerMessageParameters) parameters)
                                                    .jobID.getValue(),
                                            ((SavepointTriggerRequestBody) requestBody)
                                                    .getTargetDirectory()
                                                    .get(),
                                            ((SavepointTriggerRequestBody) requestBody)
                                                    .isCancelJob()));
                            return CompletableFuture.completedFuture(
                                    new TriggerResponse(new TriggerId()));
                        });

        var jobID = JobID.generate();
        var flinkDeployment = TestUtils.buildApplicationCluster();
        ReconciliationUtils.updateStatusForDeployedSpec(flinkDeployment, new Configuration());
        JobStatus jobStatus = new JobStatus();
        jobStatus.setJobId(jobID.toString());
        flinkDeployment.getStatus().setJobStatus(jobStatus);
        flinkService.triggerSavepoint(
                flinkDeployment.getStatus().getJobStatus().getJobId(),
                SavepointFormatType.NATIVE,
                savepointPath,
                new Configuration());
        assertTrue(triggerSavepointFuture.isDone());
        assertEquals(jobID, triggerSavepointFuture.get().f0);
        assertEquals(savepointPath, triggerSavepointFuture.get().f1);
        assertFalse(triggerSavepointFuture.get().f2);
    }

    @Test
    public void testTriggerCheckpoint() throws Exception {
        final CompletableFuture<JobID> triggerCheckpointFuture = new CompletableFuture<>();
        var flinkService =
                getTestingService(
                        (headers, parameters, requestBody) -> {
                            triggerCheckpointFuture.complete(
                                    ((CheckpointTriggerMessageParameters) parameters)
                                            .jobID.getValue());
                            return CompletableFuture.completedFuture(
                                    new TriggerResponse(new TriggerId()));
                        });

        final JobID jobID = JobID.generate();
        final FlinkDeployment flinkDeployment = TestUtils.buildApplicationCluster();
        ReconciliationUtils.updateStatusForDeployedSpec(flinkDeployment, new Configuration());
        JobStatus jobStatus = new JobStatus();
        jobStatus.setJobId(jobID.toString());
        flinkDeployment.getStatus().setJobStatus(jobStatus);
        var triggerId =
                flinkService.triggerCheckpoint(
                        flinkDeployment.getStatus().getJobStatus().getJobId(),
                        org.apache.flink.core.execution.CheckpointType.FULL,
                        configuration);
        flinkDeployment
                .getStatus()
                .getJobStatus()
                .getCheckpointInfo()
                .setTrigger(triggerId, SnapshotTriggerType.MANUAL, CheckpointType.FULL);
        assertTrue(triggerCheckpointFuture.isDone());
        assertEquals(jobID, triggerCheckpointFuture.get());
    }

    @Test
    public void disposeSavepointTest() throws Exception {
        var savepointPath = "file:///path/of/svp";
        var tested = new AtomicBoolean(false);
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);
        var flinkService =
                getTestingService(
                        (h, p, r) -> {
                            if (r instanceof SavepointDisposalRequest) {
                                var dr = (SavepointDisposalRequest) r;
                                assertEquals(savepointPath, dr.getSavepointPath());
                                tested.set(true);
                                return CompletableFuture.completedFuture(null);
                            }
                            fail("unknown request");
                            return null;
                        });
        flinkService.disposeSavepoint(savepointPath, configuration);
        assertTrue(tested.get());
    }

    @Test
    public void nativeSavepointFormatTest() throws Exception {
        runNativeSavepointFormatTest(false);
    }

    @Test
    public void testSavepointCompletesButJobFailsAfterwards() throws Exception {
        runNativeSavepointFormatTest(true);
    }

    private void runNativeSavepointFormatTest(boolean failAfterSavepointCompletes)
            throws Exception {
        final TestingClusterClient<String> testingClusterClient =
                new TestingClusterClient<>(configuration, TestUtils.TEST_DEPLOYMENT_NAME);
        final JobID jobID = JobID.generate();
        final String savepointPath = "file:///path/of/svp";
        final CompletableFuture<Tuple4<JobID, String, Boolean, SavepointFormatType>>
                triggerSavepointFuture = new CompletableFuture<>();
        configuration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointPath);
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    triggerSavepointFuture.complete(
                            new Tuple4<>(
                                    ((SavepointTriggerMessageParameters) parameters)
                                            .jobID.getValue(),
                                    ((SavepointTriggerRequestBody) requestBody)
                                            .getTargetDirectory()
                                            .get(),
                                    ((SavepointTriggerRequestBody) requestBody).isCancelJob(),
                                    ((SavepointTriggerRequestBody) requestBody).getFormatType()));
                    return CompletableFuture.completedFuture(new TriggerResponse(new TriggerId()));
                });
        final CompletableFuture<Tuple3<JobID, SavepointFormatType, String>>
                stopWithSavepointFuture = new CompletableFuture<>();
        testingClusterClient.setStopWithSavepointFormat(
                (id, formatType, savepointDir) -> {
                    if (failAfterSavepointCompletes) {
                        CompletableFuture<String> result = new CompletableFuture<>();
                        stopWithSavepointFuture.completeExceptionally(new Exception());
                        result.completeExceptionally(
                                new CompletionException(
                                        new SerializedThrowable(
                                                new StopWithSavepointStoppingException(
                                                        savepointPath, jobID))));
                        return result;
                    } else {
                        stopWithSavepointFuture.complete(
                                new Tuple3<>(id, formatType, savepointDir));
                    }
                    return CompletableFuture.completedFuture(savepointPath);
                });

        var flinkService = new TestingService(testingClusterClient);

        final FlinkDeployment deployment = TestUtils.buildApplicationCluster();
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(CheckpointingOptions.SAVEPOINT_DIRECTORY.key(), savepointPath);
        deployment.getStatus().setJobManagerDeploymentStatus(JobManagerDeploymentStatus.READY);
        JobStatus jobStatus = deployment.getStatus().getJobStatus();
        jobStatus.setJobId(jobID.toHexString());
        jobStatus.setState(RUNNING);
        ReconciliationUtils.updateStatusForDeployedSpec(deployment, new Configuration());

        jobStatus.setJobId(jobID.toString());
        deployment.getStatus().setJobStatus(jobStatus);
        flinkService.triggerSavepoint(
                deployment.getStatus().getJobStatus().getJobId(),
                SavepointFormatType.NATIVE,
                savepointPath,
                new Configuration());
        assertTrue(triggerSavepointFuture.isDone());
        assertEquals(jobID, triggerSavepointFuture.get().f0);
        assertEquals(savepointPath, triggerSavepointFuture.get().f1);
        assertFalse(triggerSavepointFuture.get().f2);
        assertEquals(SavepointFormatType.NATIVE, triggerSavepointFuture.get().f3);

        var conf =
                new Configuration(configManager.getObserveConfig(deployment))
                        .set(OPERATOR_SAVEPOINT_FORMAT_TYPE, SavepointFormatType.NATIVE);
        var result = flinkService.cancelJob(deployment, SuspendMode.SAVEPOINT, conf, false);

        assertTrue(stopWithSavepointFuture.isDone());
        assertEquals(
                failAfterSavepointCompletes, stopWithSavepointFuture.isCompletedExceptionally());
        assertEquals(savepointPath, result.getSavepointPath().get());
    }

    @Test
    public void getLastCheckpointTest() throws Exception {
        ObjectMapper objectMapper = RestMapperUtils.getStrictObjectMapper();

        var responseContainer = new ArrayList<CheckpointHistoryWrapper>();
        var flinkService =
                getTestingService(
                        (headers, parameters, requestBody) -> {
                            if (headers instanceof CustomCheckpointingStatisticsHeaders) {
                                return CompletableFuture.completedFuture(responseContainer.get(0));
                            }
                            fail("unknown request");
                            return null;
                        });

        String responseWithHistory =
                "{\"counts\":{\"restored\":1,\"total\":79,\"in_progress\":0,\"completed\":69,\"failed\":10},\"summary\":{\"checkpointed_size\":{\"min\":23928,\"max\":53670,\"avg\":28551,\"p50\":28239,\"p90\":28563,\"p95\":28635,\"p99\":53670,\"p999\":53670},\"state_size\":{\"min\":23928,\"max\":53670,\"avg\":28551,\"p50\":28239,\"p90\":28563,\"p95\":28635,\"p99\":53670,\"p999\":53670},\"end_to_end_duration\":{\"min\":14,\"max\":117,\"avg\":24,\"p50\":22,\"p90\":32,\"p95\":40.5,\"p99\":117,\"p999\":117},\"alignment_buffered\":{\"min\":0,\"max\":0,\"avg\":0,\"p50\":0,\"p90\":0,\"p95\":0,\"p99\":0,\"p999\":0},\"processed_data\":{\"min\":0,\"max\":1274,\"avg\":280,\"p50\":112,\"p90\":840,\"p95\":1071,\"p99\":1274,\"p999\":1274},\"persisted_data\":{\"min\":0,\"max\":0,\"avg\":0,\"p50\":0,\"p90\":0,\"p95\":0,\"p99\":0,\"p999\":0}},\"latest\":{\"completed\":{\"className\":\"completed\",\"id\":96,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212837604,\"latest_ack_timestamp\":1653212837621,\"checkpointed_size\":28437,\"state_size\":28437,\"end_to_end_duration\":17,\"alignment_buffered\":0,\"processed_data\":560,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-96\",\"discarded\":false},\"savepoint\":{\"className\":\"completed\",\"id\":51,\"status\":\"COMPLETED\",\"is_savepoint\":true,\"trigger_timestamp\":1653212748176,\"latest_ack_timestamp\":1653212748233,\"checkpointed_size\":53670,\"state_size\":53670,\"end_to_end_duration\":57,\"alignment_buffered\":0,\"processed_data\":483,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"SAVEPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/savepoints/savepoint-000000-e8ea2482ce4f\",\"discarded\":false},\"failed\":null,\"restored\":{\"id\":27,\"restore_timestamp\":1653212683022,\"is_savepoint\":true,\"external_path\":\"file:/flink-data/savepoints/savepoint-000000-5930e5326ca7\"}},\"history\":[{\"className\":\"completed\",\"id\":96,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212837604,\"latest_ack_timestamp\":1653212837621,\"checkpointed_size\":28437,\"state_size\":28437,\"end_to_end_duration\":17,\"alignment_buffered\":0,\"processed_data\":560,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-96\",\"discarded\":false},{\"className\":\"completed\",\"id\":95,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212835603,\"latest_ack_timestamp\":1653212835622,\"checkpointed_size\":28473,\"state_size\":28473,\"end_to_end_duration\":19,\"alignment_buffered\":0,\"processed_data\":42,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-95\",\"discarded\":true},{\"className\":\"completed\",\"id\":94,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212833603,\"latest_ack_timestamp\":1653212833623,\"checkpointed_size\":27969,\"state_size\":27969,\"end_to_end_duration\":20,\"alignment_buffered\":0,\"processed_data\":28,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-94\",\"discarded\":true},{\"className\":\"completed\",\"id\":93,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212831603,\"latest_ack_timestamp\":1653212831621,\"checkpointed_size\":28113,\"state_size\":28113,\"end_to_end_duration\":18,\"alignment_buffered\":0,\"processed_data\":138,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-93\",\"discarded\":true},{\"className\":\"completed\",\"id\":92,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212829603,\"latest_ack_timestamp\":1653212829621,\"checkpointed_size\":28293,\"state_size\":28293,\"end_to_end_duration\":18,\"alignment_buffered\":0,\"processed_data\":196,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-92\",\"discarded\":true},{\"className\":\"completed\",\"id\":91,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212827603,\"latest_ack_timestamp\":1653212827629,\"checkpointed_size\":27969,\"state_size\":27969,\"end_to_end_duration\":26,\"alignment_buffered\":0,\"processed_data\":0,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-91\",\"discarded\":true},{\"className\":\"completed\",\"id\":90,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212825603,\"latest_ack_timestamp\":1653212825641,\"checkpointed_size\":27735,\"state_size\":27735,\"end_to_end_duration\":38,\"alignment_buffered\":0,\"processed_data\":0,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-90\",\"discarded\":true},{\"className\":\"completed\",\"id\":89,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212823603,\"latest_ack_timestamp\":1653212823618,\"checkpointed_size\":28545,\"state_size\":28545,\"end_to_end_duration\":15,\"alignment_buffered\":0,\"processed_data\":364,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-89\",\"discarded\":true},{\"className\":\"completed\",\"id\":88,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212821603,\"latest_ack_timestamp\":1653212821619,\"checkpointed_size\":28275,\"state_size\":28275,\"end_to_end_duration\":16,\"alignment_buffered\":0,\"processed_data\":0,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-88\",\"discarded\":true},{\"className\":\"completed\",\"id\":87,\"status\":\"COMPLETED\",\"is_savepoint\":false,\"trigger_timestamp\":1653212819604,\"latest_ack_timestamp\":1653212819622,\"checkpointed_size\":28518,\"state_size\":28518,\"end_to_end_duration\":18,\"alignment_buffered\":0,\"processed_data\":0,\"persisted_data\":0,\"num_subtasks\":4,\"num_acknowledged_subtasks\":4,\"checkpoint_type\":\"CHECKPOINT\",\"tasks\":{},\"external_path\":\"file:/flink-data/checkpoints/00000000000000000000000000000000/chk-87\",\"discarded\":true}]}";
        String responseWithoutHistory =
                "{\"counts\":{\"restored\":1,\"total\":79,\"in_progress\":0,\"completed\":69,\"failed\":10},\"summary\":{\"checkpointed_size\":{\"min\":23928,\"max\":53670,\"avg\":28551,\"p50\":28239,\"p90\":28563,\"p95\":28635,\"p99\":53670,\"p999\":53670},\"state_size\":{\"min\":23928,\"max\":53670,\"avg\":28551,\"p50\":28239,\"p90\":28563,\"p95\":28635,\"p99\":53670,\"p999\":53670},\"end_to_end_duration\":{\"min\":14,\"max\":117,\"avg\":24,\"p50\":22,\"p90\":32,\"p95\":40.5,\"p99\":117,\"p999\":117},\"alignment_buffered\":{\"min\":0,\"max\":0,\"avg\":0,\"p50\":0,\"p90\":0,\"p95\":0,\"p99\":0,\"p999\":0},\"processed_data\":{\"min\":0,\"max\":1274,\"avg\":280,\"p50\":112,\"p90\":840,\"p95\":1071,\"p99\":1274,\"p999\":1274},\"persisted_data\":{\"min\":0,\"max\":0,\"avg\":0,\"p50\":0,\"p90\":0,\"p95\":0,\"p99\":0,\"p999\":0}},\"latest\":{\"completed\":null,\"savepoint\":null,\"failed\":null,\"restored\":{\"id\":27,\"restore_timestamp\":1653212683022,\"is_savepoint\":true,\"external_path\":\"file:/flink-data/savepoints/savepoint-000000-5930e5326ca7\"}},\"history\":[]}";
        String responseWithoutHistoryInternal =
                "{\"counts\":{\"restored\":1,\"total\":79,\"in_progress\":0,\"completed\":69,\"failed\":10},\"summary\":{\"checkpointed_size\":{\"min\":23928,\"max\":53670,\"avg\":28551,\"p50\":28239,\"p90\":28563,\"p95\":28635,\"p99\":53670,\"p999\":53670},\"state_size\":{\"min\":23928,\"max\":53670,\"avg\":28551,\"p50\":28239,\"p90\":28563,\"p95\":28635,\"p99\":53670,\"p999\":53670},\"end_to_end_duration\":{\"min\":14,\"max\":117,\"avg\":24,\"p50\":22,\"p90\":32,\"p95\":40.5,\"p99\":117,\"p999\":117},\"alignment_buffered\":{\"min\":0,\"max\":0,\"avg\":0,\"p50\":0,\"p90\":0,\"p95\":0,\"p99\":0,\"p999\":0},\"processed_data\":{\"min\":0,\"max\":1274,\"avg\":280,\"p50\":112,\"p90\":840,\"p95\":1071,\"p99\":1274,\"p999\":1274},\"persisted_data\":{\"min\":0,\"max\":0,\"avg\":0,\"p50\":0,\"p90\":0,\"p95\":0,\"p99\":0,\"p999\":0}},\"latest\":{\"completed\":null,\"savepoint\":null,\"failed\":null,\"restored\":{\"id\":27,\"restore_timestamp\":1653212683022,\"is_savepoint\":true,\"external_path\":\"<checkpoint-not-externally-addressable>\"}},\"history\":[]}";

        responseContainer.add(
                objectMapper.readValue(responseWithHistory, CheckpointHistoryWrapper.class));
        var checkpointOpt = flinkService.getLastCheckpoint(new JobID(), new Configuration());
        assertEquals(
                "file:/flink-data/checkpoints/00000000000000000000000000000000/chk-96",
                checkpointOpt.get().getLocation());

        responseContainer.set(
                0, objectMapper.readValue(responseWithoutHistory, CheckpointHistoryWrapper.class));
        checkpointOpt = flinkService.getLastCheckpoint(new JobID(), new Configuration());
        assertEquals(
                "file:/flink-data/savepoints/savepoint-000000-5930e5326ca7",
                checkpointOpt.get().getLocation());

        responseContainer.set(
                0,
                objectMapper.readValue(
                        responseWithoutHistoryInternal, CheckpointHistoryWrapper.class));
        // An in-memory checkpoint is reported with its pointer, the caller decides what it means
        checkpointOpt = flinkService.getLastCheckpoint(new JobID(), new Configuration());
        assertEquals(
                NonPersistentMetadataCheckpointStorageLocation.EXTERNAL_POINTER,
                checkpointOpt.get().getLocation());
    }

    @Test
    public void fetchSavepointInfoTest() throws Exception {
        var triggerId = new TriggerId();
        var jobId = new JobID();
        var response = new AtomicReference<AsynchronousOperationResult<SavepointInfo>>();
        var flinkService =
                getTestingService(
                        (h, p, r) -> {
                            if (p instanceof SavepointStatusMessageParameters) {
                                var params = (SavepointStatusMessageParameters) p;
                                assertEquals(jobId, params.jobIdPathParameter.getValue());
                                assertEquals(triggerId, params.triggerIdPathParameter.getValue());
                                if (response.get() == null) {
                                    return CompletableFuture.failedFuture(new Exception("fail"));
                                }
                                return CompletableFuture.completedFuture(response.get());
                            }
                            fail("unknown request");
                            return null;
                        });

        response.set(AsynchronousOperationResult.completed(new SavepointInfo("l", null)));
        assertEquals(
                SavepointFetchResult.completed("l"),
                flinkService.fetchSavepointInfo(
                        triggerId.toString(), jobId.toString(), configuration));

        response.set(AsynchronousOperationResult.inProgress());
        assertEquals(
                SavepointFetchResult.pending(),
                flinkService.fetchSavepointInfo(
                        triggerId.toString(), jobId.toString(), configuration));

        response.set(
                AsynchronousOperationResult.completed(
                        new SavepointInfo(
                                null, new SerializedThrowable(new Exception("testErr")))));
        assertTrue(
                flinkService
                        .fetchSavepointInfo(triggerId.toString(), jobId.toString(), configuration)
                        .getError()
                        .contains("testErr"));

        response.set(null);
        assertTrue(
                flinkService
                        .fetchSavepointInfo(triggerId.toString(), jobId.toString(), configuration)
                        .getError()
                        .contains("fail"));
    }

    @Test
    public void fetchCheckpointInfoTest() throws Exception {
        var triggerId = new TriggerId();
        var jobId = new JobID();
        var response = new AtomicReference<AsynchronousOperationResult<CheckpointInfo>>();
        var flinkService =
                getTestingService(
                        (h, p, r) -> {
                            if (p instanceof CheckpointStatusMessageParameters) {
                                var params = (CheckpointStatusMessageParameters) p;
                                assertEquals(jobId, params.jobIdPathParameter.getValue());
                                assertEquals(triggerId, params.triggerIdPathParameter.getValue());
                                if (response.get() == null) {
                                    return CompletableFuture.failedFuture(new Exception("fail"));
                                }
                                return CompletableFuture.completedFuture(response.get());
                            }
                            fail("unknown request");
                            return null;
                        });

        response.set(AsynchronousOperationResult.completed(new CheckpointInfo(123L, null)));
        assertEquals(
                CheckpointFetchResult.completed(123L),
                flinkService.fetchCheckpointInfo(
                        triggerId.toString(), jobId.toString(), configuration));

        response.set(AsynchronousOperationResult.inProgress());
        assertEquals(
                CheckpointFetchResult.pending(),
                flinkService.fetchCheckpointInfo(
                        triggerId.toString(), jobId.toString(), configuration));

        response.set(
                AsynchronousOperationResult.completed(
                        new CheckpointInfo(
                                null, new SerializedThrowable(new Exception("testErr")))));
        assertTrue(
                flinkService
                        .fetchCheckpointInfo(triggerId.toString(), jobId.toString(), configuration)
                        .getError()
                        .contains("testErr"));

        response.set(null);
        assertTrue(
                flinkService
                        .fetchCheckpointInfo(triggerId.toString(), jobId.toString(), configuration)
                        .getError()
                        .contains("fail"));
    }

    @Test
    public void removeOperatorConfigTest() {
        var opKey1 = "kubernetes.operator.meyKey";
        var opKey2 = "job.autoscaler.";
        var regularKey = "k";
        var deployConfig =
                Configuration.fromMap(Map.of(opKey1, "v", opKey2, "v", regularKey, "v1"));
        var newConf = AbstractFlinkService.removeOperatorConfigs(deployConfig);
        assertFalse(newConf.containsKey(opKey1));
        assertFalse(newConf.containsKey(opKey2));
        assertTrue(newConf.containsKey(regularKey));
    }

    @Test
    public void removeOperatorConfigsKeepsTypedValuesTest() {
        // Simulate an operator process running on standard config.yaml.
        boolean previousDialect = GlobalConfiguration.isStandardYaml();
        GlobalConfiguration.setStandardYaml(true);
        try {
            var jars = List.of("local:///opt/flink/job.jar");
            var deployConfig = new Configuration(true);
            deployConfig.set(PipelineOptions.JARS, jars);
            deployConfig.setString("kubernetes.operator.myKey", "v");

            var newConf = AbstractFlinkService.removeOperatorConfigs(deployConfig);

            assertFalse(newConf.containsKey("kubernetes.operator.myKey"));
            // Typed values must survive so write boundaries can render them per Flink version.
            assertEquals(jars, newConf.get(PipelineOptions.JARS));
            assertEquals(
                    Map.of("pipeline.jars", "local:///opt/flink/job.jar"),
                    AbstractFlinkService.configToMapWithVersionDialect(
                            newConf, FlinkVersion.v1_20));
            assertEquals(
                    Map.of("pipeline.jars", "['local:///opt/flink/job.jar']"),
                    AbstractFlinkService.configToMapWithVersionDialect(newConf, FlinkVersion.v2_0));
        } finally {
            GlobalConfiguration.setStandardYaml(previousDialect);
        }
    }

    @Test
    public void getMetricsTest() throws Exception {
        var jobId = new JobID();
        var metricNames = List.of("m1", "m2");
        var flinkService =
                getTestingService(
                        (h, p, r) -> {
                            if (p instanceof JobMetricsMessageParameters) {
                                var jmmp = ((JobMetricsMessageParameters) p);
                                assertEquals(jobId, jmmp.jobPathParameter.getValue());
                                var output =
                                        jmmp.metricsFilterParameter.getValue().stream()
                                                .map(s -> new Metric(s, s))
                                                .collect(Collectors.toList());
                                return CompletableFuture.completedFuture(
                                        new MetricCollectionResponseBody(output));
                            }
                            fail("unknown request");
                            return null;
                        });
        assertEquals(
                Map.of("m1", "m1", "m2", "m2"),
                flinkService.getMetrics(configuration, jobId.toHexString(), metricNames));
    }

    @Test
    public void getClusterInfoTest() throws Exception {
        var config = new CustomDashboardConfiguration();
        var testVersion = "testVersion";
        var testRevision = "testRevision";
        config.setFlinkVersion(testVersion);
        config.setFlinkRevision(testRevision);

        var tmInfo =
                new TaskManagerInfo(
                        ResourceID.generate(),
                        "",
                        0,
                        0,
                        0L,
                        0,
                        0,
                        ResourceProfile.UNKNOWN,
                        ResourceProfile.UNKNOWN,
                        new HardwareDescription(1, 0L, 0L, 0L),
                        new TaskExecutorMemoryConfiguration(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L),
                        null);
        var tmsInfo = new TaskManagersInfo(List.of(tmInfo));

        var checkpointingStatistics =
                new CheckpointingStatistics(
                        new CheckpointingStatistics.Counts(-1, -1, -1, -1, -1),
                        new CheckpointingStatistics.Summary(null, null, null, null, null, null),
                        new CheckpointingStatistics.LatestCheckpoints(
                                new CheckpointStatistics.CompletedCheckpointStatistics(
                                        42,
                                        CheckpointStatsStatus.COMPLETED,
                                        false,
                                        null,
                                        123,
                                        1234,
                                        -1,
                                        42424242,
                                        -1,
                                        -1,
                                        -1,
                                        -1,
                                        0,
                                        0,
                                        CheckpointStatistics.RestAPICheckpointType.CHECKPOINT,
                                        Map.of(),
                                        "path",
                                        false),
                                null,
                                null,
                                null),
                        List.of());
        var checkpointingStatisticsResponse =
                new AtomicReference<CompletableFuture<ResponseBody>>(
                        CompletableFuture.completedFuture(checkpointingStatistics));

        var flinkService =
                getTestingService(
                        (h, p, r) -> {
                            if (h instanceof CustomDashboardConfigurationHeaders) {
                                return CompletableFuture.completedFuture(config);
                            } else if (h instanceof TaskManagersHeaders) {
                                return CompletableFuture.completedFuture(tmsInfo);
                            } else if (h instanceof CheckpointingStatisticsHeaders) {
                                return checkpointingStatisticsResponse.get();
                            }
                            fail("unknown request");
                            return null;
                        });

        var conf = new Configuration();

        assertEquals(
                Map.of(
                        DashboardConfiguration.FIELD_NAME_FLINK_VERSION,
                        testVersion,
                        DashboardConfiguration.FIELD_NAME_FLINK_REVISION,
                        testRevision),
                flinkService.getClusterInfo(conf));
        assertEquals(1, flinkService.getTaskManagerReplicas(conf));
        assertEquals(Optional.of(42424242L), flinkService.getStateSize(conf, JobID.generate()));

        // No completed checkpoint yet
        checkpointingStatisticsResponse.set(
                CompletableFuture.completedFuture(
                        new CheckpointingStatistics(
                                checkpointingStatistics.getCounts(),
                                checkpointingStatistics.getSummary(),
                                new CheckpointingStatistics.LatestCheckpoints(
                                        null, null, null, null),
                                List.of())));
        assertEquals(Optional.empty(), flinkService.getStateSize(conf, JobID.generate()));

        // Jobs without checkpointing (e.g. batch jobs) have no checkpoint statistics
        checkpointingStatisticsResponse.set(
                CompletableFuture.failedFuture(
                        new RestClientException(
                                "[Checkpointing has not been enabled.]",
                                HttpResponseStatus.NOT_FOUND)));
        assertEquals(Optional.empty(), flinkService.getStateSize(conf, JobID.generate()));

        // Any other checkpoint statistics failure still fails the state size
        checkpointingStatisticsResponse.set(
                CompletableFuture.failedFuture(
                        new RestClientException(
                                "Internal server error",
                                HttpResponseStatus.INTERNAL_SERVER_ERROR)));
        assertThrows(
                ExecutionException.class, () -> flinkService.getStateSize(conf, JobID.generate()));
    }

    @Test
    public void isJobManagerReadyTest() throws Exception {
        AtomicReference<String> url = new AtomicReference<>();
        var clusterClient =
                new TestingClusterClient<String>(configuration) {
                    @Override
                    public String getWebInterfaceURL() {
                        return url.get();
                    }
                };
        var flinkService = new TestingService(clusterClient);

        assertThrows(
                FlinkRuntimeException.class,
                () -> flinkService.isJobManagerPortReady(configuration));

        int port = 6868;
        url.set("http://127.0.0.1:" + port);

        assertFalse(flinkService.isJobManagerPortReady(configuration));
        try (var socket = new ServerSocket(port)) {
            assertTrue(flinkService.isJobManagerPortReady(configuration));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"http://127.0.0.1:8081", "http://dev-test:8081", "http://dev-test.01:8081"})
    void testValidSocketAddresses(String inputAddress) throws Exception {

        var clusterClient =
                new TestingClusterClient<String>(configuration) {
                    @Override
                    public String getWebInterfaceURL() {
                        return inputAddress;
                    }
                };
        var flinkService = new TestingService(clusterClient);

        assertDoesNotThrow(
                () -> {
                    flinkService.getSocketAddress(clusterClient);
                });
    }

    @Test
    public void testBlockingDeploymentDeletion() {
        String deploymentName = "test-cluster";
        String namespace = "test-namespace";
        String getUrl =
                String.format(
                        "/apis/apps/v1/namespaces/%s/deployments?fieldSelector=metadata.name%%3D%s",
                        namespace, deploymentName);
        String watchUrl =
                String.format(
                        "/apis/apps/v1/namespaces/%s/deployments?allowWatchBookmarks=true&fieldSelector=metadata.name%%3D%s&timeoutSeconds=600&watch=true",
                        namespace, deploymentName);

        var flinkService = new TestingService(null);

        Deployment deployment =
                new DeploymentBuilder()
                        .withNewMetadata()
                        .withName(deploymentName)
                        .withNamespace(namespace)
                        .endMetadata()
                        .build();

        DeploymentList deploymentList =
                new DeploymentListBuilder()
                        .withMetadata(new ListMeta())
                        .withItems(deployment)
                        .build();

        mockServer
                .expect()
                .get()
                .withPath(getUrl)
                .andReturn(HttpURLConnection.HTTP_OK, deploymentList)
                .always();

        long deleteDelay = 1000;
        mockServer
                .expect()
                .get()
                .withPath(watchUrl)
                .andUpgradeToWebSocket()
                .open()
                .waitFor(deleteDelay)
                .andEmit(new WatchEvent(deployment, "DELETED"))
                .done()
                .always();

        long start = System.currentTimeMillis();
        long remainingMillis =
                flinkService
                        .deleteDeploymentBlocking(
                                "Test",
                                client.apps()
                                        .deployments()
                                        .inNamespace(namespace)
                                        .withName(deploymentName),
                                DeletionPropagation.BACKGROUND,
                                Duration.ofMillis(10000))
                        .toMillis();
        long deleteTime = System.currentTimeMillis() - start;

        // We make sure that delete waits until it gets the event
        // This logic is not the best but seems to be good enough to capture the expectation
        assertTrue(deleteTime > deleteDelay / 2);
        assertEquals(3, mockServer.getRequestCount());
        assertTrue(remainingMillis > 0);
        assertTrue(remainingMillis < 10000 - deleteDelay / 2);

        // Timeout waiting for deletion should throw, not silently return
        Assertions.assertThrows(
                KubernetesClientTimeoutException.class,
                () ->
                        flinkService.deleteDeploymentBlocking(
                                "Test",
                                client.apps()
                                        .deployments()
                                        .inNamespace(namespace)
                                        .withName(deploymentName),
                                DeletionPropagation.BACKGROUND,
                                Duration.ofMillis(10)));
    }

    @Test
    public void testDeleteBlockingTimeoutThrows() {
        String deploymentName = "test-cluster";
        String namespace = "test-namespace";
        String getUrl =
                String.format(
                        "/apis/apps/v1/namespaces/%s/deployments?fieldSelector=metadata.name%%3D%s",
                        namespace, deploymentName);
        String watchUrl =
                String.format(
                        "/apis/apps/v1/namespaces/%s/deployments?allowWatchBookmarks=true&fieldSelector=metadata.name%%3D%s&timeoutSeconds=600&watch=true",
                        namespace, deploymentName);

        Deployment deployment =
                new DeploymentBuilder()
                        .withNewMetadata()
                        .withName(deploymentName)
                        .withNamespace(namespace)
                        .endMetadata()
                        .build();
        DeploymentList deploymentList =
                new DeploymentListBuilder()
                        .withMetadata(new ListMeta())
                        .withItems(deployment)
                        .build();

        // GET always returns the deployment; watch never emits DELETED within the test window
        mockServer
                .expect()
                .get()
                .withPath(getUrl)
                .andReturn(HttpURLConnection.HTTP_OK, deploymentList)
                .always();
        mockServer
                .expect()
                .get()
                .withPath(watchUrl)
                .andUpgradeToWebSocket()
                .open()
                .waitFor(5000)
                .andEmit(new WatchEvent(deployment, "DELETED"))
                .done()
                .always();

        Assertions.assertThrows(
                KubernetesClientTimeoutException.class,
                () ->
                        AbstractFlinkService.deleteBlocking(
                                "Test",
                                () ->
                                        client.apps()
                                                .deployments()
                                                .inNamespace(namespace)
                                                .withName(deploymentName),
                                Duration.ofMillis(100)));
    }

    @ParameterizedTest
    @ValueSource(ints = {HttpURLConnection.HTTP_NOT_FOUND, HttpURLConnection.HTTP_BAD_REQUEST})
    public void testBlockingDeletionWaitErrorHandling(int errorCode) {
        int reqCount = mockServer.getRequestCount();
        String deploymentName = "test-cluster";
        String namespace = "test-namespace";
        String getUrl =
                String.format(
                        "/apis/apps/v1/namespaces/%s/deployments?fieldSelector=metadata.name%%3D%s",
                        namespace, deploymentName);

        // Throw error when we try to wait for deletion
        mockServer
                .expect()
                .get()
                .withPath(getUrl)
                .andReply(
                        errorCode,
                        recordedRequest -> {
                            // Send error after a short delay
                            try {
                                Thread.sleep(10);
                            } catch (Exception e) {
                            }
                            return null;
                        })
                .always();

        var remaining =
                AbstractFlinkService.deleteBlocking(
                        "Test",
                        () ->
                                client.apps()
                                        .deployments()
                                        .inNamespace(namespace)
                                        .withName(deploymentName),
                        Duration.ofMillis(1000));

        assertEquals(1, mockServer.getRequestCount() - reqCount);
        assertTrue(remaining.toMillis() < 1000);
    }

    @Test
    public void testBlockingDeletionDeleteCallErrorHandling() {
        // Non not-found errors should be thrown
        Assertions.assertThrows(
                KubernetesClientException.class,
                () ->
                        AbstractFlinkService.deleteBlocking(
                                "Test",
                                () -> {
                                    throw new KubernetesClientException(
                                            null, HttpURLConnection.HTTP_BAD_REQUEST, null);
                                },
                                Duration.ofMillis(1000)));

        // Not found errors should be ignored
        var remaining =
                AbstractFlinkService.deleteBlocking(
                        "Test",
                        () -> {
                            Thread.sleep(10);
                            throw new KubernetesClientException(
                                    null, HttpURLConnection.HTTP_NOT_FOUND, null);
                        },
                        Duration.ofMillis(1000));

        assertTrue(remaining.toMillis() > 0);
        assertTrue(remaining.toMillis() < 1000);
    }

    @Test
    public void listingJobExceptionsIsCompatibleWihFlinkV1_17Test() throws Exception {
        var flinkV117JsonResponse =
                "{\n"
                        + "  \"root-exception\": \"org.apache.flink.util.FlinkExpectedException: The TaskExecutor is shutting down.\\n\\tat org.apache.flink.runtime.taskexecutor.TaskExecutor.onStop(TaskExecutor.java:476)\\n\\tat org.apache.flink.runtime.rpc.RpcEndpoint.internalCallOnStop(RpcEndpoint.java:239)\\n\\tat org.apache.flink.runtime.rpc.akka.AkkaRpcActor$StartedState.lambda$terminate$0(AkkaRpcActor.java:578)\\n\\tat org.apache.flink.runtime.concurrent.akka.ClassLoadingUtils.runWithContextClassLoader(ClassLoadingUtils.java:83)\\n\\tat org.apache.flink.runtime.rpc.akka.AkkaRpcActor$StartedState.terminate(AkkaRpcActor.java:577)\\n\\tat org.apache.flink.runtime.rpc.akka.AkkaRpcActor.handleControlMessage(AkkaRpcActor.java:196)\\n\\tat akka.japi.pf.UnitCaseStatement.apply(CaseStatements.scala:24)\\n\\tat akka.japi.pf.UnitCaseStatement.apply(CaseStatements.scala:20)\\n\\tat scala.PartialFunction.applyOrElse(PartialFunction.scala:127)\\n\\tat scala.PartialFunction.applyOrElse$(PartialFunction.scala:126)\\n\\tat akka.japi.pf.UnitCaseStatement.applyOrElse(CaseStatements.scala:20)\\n\\tat scala.PartialFunction$OrElse.applyOrElse(PartialFunction.scala:175)\\n\\tat scala.PartialFunction$OrElse.applyOrElse(PartialFunction.scala:176)\\n\\tat akka.actor.Actor.aroundReceive(Actor.scala:537)\\n\\tat akka.actor.Actor.aroundReceive$(Actor.scala:535)\\n\\tat akka.actor.AbstractActor.aroundReceive(AbstractActor.scala:220)\\n\\tat akka.actor.ActorCell.receiveMessage(ActorCell.scala:579)\\n\\tat akka.actor.ActorCell.invoke(ActorCell.scala:547)\\n\\tat akka.dispatch.Mailbox.processMailbox(Mailbox.scala:270)\\n\\tat akka.dispatch.Mailbox.run(Mailbox.scala:231)\\n\\tat akka.dispatch.Mailbox.exec(Mailbox.scala:243)\\n\\tat java.base/java.util.concurrent.ForkJoinTask.doExec(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinPool$WorkQueue.topLevelExec(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinPool.scan(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinPool.runWorker(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinWorkerThread.run(Unknown Source)\\n\",\n"
                        + "  \"timestamp\": 1755995361447,\n"
                        + "  \"all-exceptions\": [],\n"
                        + "  \"truncated\": false,\n"
                        + "  \"exceptionHistory\": {\n"
                        + "    \"entries\": [\n"
                        + "      {\n"
                        + "        \"exceptionName\": \"org.apache.flink.util.FlinkExpectedException\",\n"
                        + "        \"stacktrace\": \"org.apache.flink.util.FlinkExpectedException: The TaskExecutor is shutting down.\\n\\tat org.apache.flink.runtime.taskexecutor.TaskExecutor.onStop(TaskExecutor.java:476)\\n\\tat org.apache.flink.runtime.rpc.RpcEndpoint.internalCallOnStop(RpcEndpoint.java:239)\\n\\tat org.apache.flink.runtime.rpc.akka.AkkaRpcActor$StartedState.lambda$terminate$0(AkkaRpcActor.java:578)\\n\\tat org.apache.flink.runtime.concurrent.akka.ClassLoadingUtils.runWithContextClassLoader(ClassLoadingUtils.java:83)\\n\\tat org.apache.flink.runtime.rpc.akka.AkkaRpcActor$StartedState.terminate(AkkaRpcActor.java:577)\\n\\tat org.apache.flink.runtime.rpc.akka.AkkaRpcActor.handleControlMessage(AkkaRpcActor.java:196)\\n\\tat akka.japi.pf.UnitCaseStatement.apply(CaseStatements.scala:24)\\n\\tat akka.japi.pf.UnitCaseStatement.apply(CaseStatements.scala:20)\\n\\tat scala.PartialFunction.applyOrElse(PartialFunction.scala:127)\\n\\tat scala.PartialFunction.applyOrElse$(PartialFunction.scala:126)\\n\\tat akka.japi.pf.UnitCaseStatement.applyOrElse(CaseStatements.scala:20)\\n\\tat scala.PartialFunction$OrElse.applyOrElse(PartialFunction.scala:175)\\n\\tat scala.PartialFunction$OrElse.applyOrElse(PartialFunction.scala:176)\\n\\tat akka.actor.Actor.aroundReceive(Actor.scala:537)\\n\\tat akka.actor.Actor.aroundReceive$(Actor.scala:535)\\n\\tat akka.actor.AbstractActor.aroundReceive(AbstractActor.scala:220)\\n\\tat akka.actor.ActorCell.receiveMessage(ActorCell.scala:579)\\n\\tat akka.actor.ActorCell.invoke(ActorCell.scala:547)\\n\\tat akka.dispatch.Mailbox.processMailbox(Mailbox.scala:270)\\n\\tat akka.dispatch.Mailbox.run(Mailbox.scala:231)\\n\\tat akka.dispatch.Mailbox.exec(Mailbox.scala:243)\\n\\tat java.base/java.util.concurrent.ForkJoinTask.doExec(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinPool$WorkQueue.topLevelExec(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinPool.scan(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinPool.runWorker(Unknown Source)\\n\\tat java.base/java.util.concurrent.ForkJoinWorkerThread.run(Unknown Source)\\n\",\n"
                        + "        \"timestamp\": 1755995361447,\n"
                        + "        \"taskName\": \"Source: Custom Source (2/2) - execution #0\",\n"
                        + "        \"location\": \"10.244.0.93:37079\",\n"
                        + "        \"taskManagerId\": \"basic-example-taskmanager-1-1\",\n"
                        + "        \"concurrentExceptions\": []\n"
                        + "      }\n"
                        + "    ],\n"
                        + "    \"truncated\": false\n"
                        + "  }\n"
                        + "}";
        var flinkService =
                getTestingService(
                        (messageHeaders, messageParameters, requestBody) ->
                                CompletableFuture.completedFuture(
                                        parseExceptionsJsonResponse(flinkV117JsonResponse)));

        var jobExceptions =
                flinkService.getJobExceptions(
                        TestUtils.buildApplicationCluster(),
                        new JobID(),
                        10,
                        MemorySize.ofMebiBytes(10),
                        new Configuration());
        assertNotNull(jobExceptions);
        assertEquals(1, jobExceptions.getExceptionHistory().getEntries().size());
    }

    @Test
    void getJobExceptionsRequestsAtMostMaxExceptions() throws Exception {
        var requestedLimit = new AtomicReference<List<Integer>>();
        var flinkService =
                getTestingService(
                        (messageHeaders, messageParameters, requestBody) -> {
                            messageParameters.getQueryParameters().stream()
                                    .filter(UpperLimitExceptionParameter.class::isInstance)
                                    .forEach(
                                            parameter ->
                                                    requestedLimit.set(
                                                            ((UpperLimitExceptionParameter)
                                                                            parameter)
                                                                    .getValue()));
                            return CompletableFuture.completedFuture(
                                    new JobExceptionsInfoWithHistory(
                                            new JobExceptionsInfoWithHistory.JobExceptionHistory(
                                                    List.of(), false)));
                        });

        flinkService.getJobExceptions(
                TestUtils.buildApplicationCluster(),
                new JobID(),
                7,
                MemorySize.ofMebiBytes(10),
                new Configuration());

        assertThat(requestedLimit.get()).containsExactly(7);
    }

    @Test
    void getJobExceptionsRejectsResponseLargerThanMaxResponseSize() throws Exception {
        var history =
                new JobExceptionsInfoWithHistory(
                        new JobExceptionsInfoWithHistory.JobExceptionHistory(
                                List.of(
                                        new JobExceptionsInfoWithHistory.RootExceptionInfo(
                                                "java.lang.RuntimeException",
                                                "x".repeat(4096),
                                                1L,
                                                Map.of(),
                                                List.of())),
                                false));
        byte[] response = RestMapperUtils.getStrictObjectMapper().writeValueAsBytes(history);
        var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, response.length);
                    try (var body = exchange.getResponseBody()) {
                        body.write(response);
                    }
                });
        server.start();
        try {
            String address = "http://localhost:" + server.getAddress().getPort();
            var flinkService =
                    new TestingService(null) {
                        @Override
                        public RestClusterClient<String> getClusterClient(Configuration config)
                                throws Exception {
                            return new RestClusterClient<>(
                                    config,
                                    "test-cluster",
                                    (c, e) -> new StandaloneClientHAServices(address));
                        }
                    };
            var resource = TestUtils.buildApplicationCluster();

            for (var maxResponseSize : List.of(MemorySize.ZERO, MemorySize.parse("1kb"))) {
                assertThatThrownBy(
                                () ->
                                        flinkService.getJobExceptions(
                                                resource,
                                                new JobID(),
                                                10,
                                                maxResponseSize,
                                                new Configuration()))
                        .satisfies(
                                e ->
                                        assertThat(findThrowable(e, TooLongFrameException.class))
                                                .isPresent());
            }
            assertThat(
                            flinkService
                                    .getJobExceptions(
                                            resource,
                                            new JobID(),
                                            10,
                                            MemorySize.parse("64kb"),
                                            new Configuration())
                                    .getExceptionHistory()
                                    .getEntries())
                    .hasSize(1);
        } finally {
            server.stop(0);
        }
    }

    @SneakyThrows
    private static JobExceptionsInfoWithHistory parseExceptionsJsonResponse(
            String flinkV117JsonResponse) {
        var jsonNode = RestMapperUtils.getStrictObjectMapper().readTree(flinkV117JsonResponse);
        var jsonParser = RestMapperUtils.getStrictObjectMapper().treeAsTokens(jsonNode);
        return RestMapperUtils.getFlexibleObjectMapper()
                .readValue(jsonParser, JobExceptionsInfoWithHistory.class);
    }

    class TestingService extends AbstractFlinkService {

        RestClusterClient<String> clusterClient;
        RestClient restClient;
        List<Tuple2<String, String>> deleted = new ArrayList<>();
        List<Tuple2<String, String>> haDeleted = new ArrayList<>();

        Map<Tuple2<String, String>, PodList> jmPods = new HashMap<>();
        Map<Tuple2<String, String>, PodList> tmPods = new HashMap<>();

        TestingService(RestClusterClient<String> clusterClient) {
            this(clusterClient, null);
        }

        TestingService(RestClusterClient<String> clusterClient, RestClient restClient) {
            super(
                    client,
                    AbstractFlinkServiceTest.this.artifactManager,
                    AbstractFlinkServiceTest.this.executorService,
                    AbstractFlinkServiceTest.this.operatorConfig);
            this.clusterClient = clusterClient;
            this.restClient = restClient;
        }

        @Override
        public RestClusterClient<String> getClusterClient(Configuration config) throws Exception {
            return clusterClient;
        }

        @Override
        protected RestClient getRestClient(Configuration conf) throws ConfigurationException {
            return restClient;
        }

        @Override
        protected PodList getJmPodList(String namespace, String clusterId) {
            return jmPods.getOrDefault(Tuple2.of(namespace, clusterId), new PodList());
        }

        @Override
        protected void deployApplicationCluster(JobSpec jobSpec, Configuration conf) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deploySessionCluster(Configuration conf) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CancelResult cancelJob(
                FlinkDeployment deployment, SuspendMode upgradeMode, Configuration conf) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean scale(FlinkResourceContext<?> resourceContext, Configuration conf) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void deleteClusterInternal(
                String namespace,
                String clusterId,
                Configuration conf,
                DeletionPropagation deletionPropagation) {
            deleted.add(Tuple2.of(namespace, clusterId));
        }

        @Override
        protected void deleteHAData(String namespace, String clusterId, Configuration conf) {
            haDeleted.add(Tuple2.of(namespace, clusterId));
        }
    }

    /**
     * Exercises the real REST wiring of {@link AbstractFlinkService#getSourcePendingRecords}: the
     * job-details request that discovers the vertices, the per-vertex aggregated-subtask metrics
     * request filtered on {@code pendingRecords}, and the summing of the responses. Vertices not
     * reporting the metric (non-sources, idle or legacy sources) must contribute zero.
     */
    @Test
    public void getSourcePendingRecordsSumsSourceVertexMetrics() throws Exception {
        var jobId = JobID.generate();
        var sourceVertex = new JobVertexID();
        var mapVertex = new JobVertexID();

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        var queriedVertices = new ArrayList<String>();
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfo(jobId, List.of(sourceVertex, mapVertex)));
                    }
                    if (headers instanceof AggregatedSubtaskMetricsHeaders) {
                        var params = (AggregatedSubtaskMetricsParameters) parameters;
                        var vertexId =
                                params.getPathParameters().stream()
                                        .filter(p -> p instanceof JobVertexIdPathParameter)
                                        .map(p -> p.getValue().toString())
                                        .findFirst()
                                        .orElseThrow();
                        queriedVertices.add(vertexId);
                        // Only the source vertex reports pendingRecords, and the real REST
                        // API prefixes the metric with its operator name
                        if (vertexId.equals(sourceVertex.toString())) {
                            return CompletableFuture.completedFuture(
                                    new AggregatedMetricsResponseBody(
                                            List.of(
                                                    new AggregatedMetric(
                                                            "Source__MySource.pendingRecords",
                                                            null,
                                                            null,
                                                            null,
                                                            1234.0,
                                                            null))));
                        }
                        return CompletableFuture.completedFuture(
                                new AggregatedMetricsResponseBody(List.of()));
                    }
                    fail("unexpected request: " + headers);
                    return null;
                });

        var flinkService = new TestingService(testingClusterClient);

        var snapshot = flinkService.getSourcePendingRecords(configuration, jobId.toHexString());
        assertEquals(
                OptionalLong.of(1234L),
                snapshot.getPendingRecords(),
                "the source vertex backlog must be returned, non-reporting vertices adding zero");
        assertEquals(
                Set.of(sourceVertex),
                snapshot.getReportingSources(),
                "the snapshot must identify which sources produced the reading");
        assertEquals(
                TEST_RUNNING_TS,
                snapshot.getJobRunningTimestamp(),
                "the snapshot must carry the incarnation that produced the reading");
        assertEquals(
                2,
                queriedVertices.size(),
                "only the source vertex is queried - once to discover its metric names and once for"
                        + " the value - while the downstream vertex is skipped entirely");
    }

    /**
     * The aggregated metrics endpoint names the metric after its operator, so a filter on the bare
     * name matches nothing. Returning nothing must read as unknown, never as a drained backlog -
     * this is what let a premature cutover through on a real cluster.
     */
    @Test
    public void getSourcePendingRecordsIsEmptyWhenNoOperatorReportsIt() throws Exception {
        var jobId = JobID.generate();
        var vertex = new JobVertexID();
        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfo(jobId, List.of(vertex)));
                    }
                    // a vertex that only exposes unrelated metrics
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(
                                    List.of(
                                            new AggregatedMetric(
                                                    "Sink__MySink.pendingCommittables",
                                                    null,
                                                    null,
                                                    null,
                                                    7.0,
                                                    null))));
                });

        var flinkService = new TestingService(testingClusterClient);

        assertEquals(
                OptionalLong.empty(),
                flinkService
                        .getSourcePendingRecords(configuration, jobId.toHexString())
                        .getPendingRecords(),
                "a job whose operators do not expose pendingRecords must report unknown");
    }

    /**
     * Sources initialise the metric lazily on their first record, so an idle source never exposes
     * it at all. Flink reads that as no pending records (see {@code ScalingMetrics}, which maps a
     * missing metric to a lag of zero), so a partially reporting job must sum the reporters rather
     * than read as unknown - otherwise a job with any permanently idle source could never cut over.
     */
    @Test
    public void getSourcePendingRecordsCountsSilentSourcesAsDrained() throws Exception {
        var jobId = JobID.generate();
        var reportingSource = new JobVertexID();
        var silentSource = new JobVertexID();

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfoWithSources(
                                        jobId, List.of(reportingSource, silentSource), Set.of()));
                    }
                    var vertexId = queriedVertexId(parameters);
                    if (vertexId.equals(reportingSource.toString())) {
                        return CompletableFuture.completedFuture(
                                new AggregatedMetricsResponseBody(
                                        List.of(
                                                new AggregatedMetric(
                                                        "Source__Reporting.pendingRecords",
                                                        null,
                                                        null,
                                                        null,
                                                        0.0,
                                                        null))));
                    }
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(List.of()));
                });

        var flinkService = new TestingService(testingClusterClient);

        var snapshot = flinkService.getSourcePendingRecords(configuration, jobId.toHexString());
        assertEquals(
                OptionalLong.of(0L),
                snapshot.getPendingRecords(),
                "the reporting source is drained and the silent source has no backlog to add");
        assertEquals(
                1,
                snapshot.getReportingSources().size(),
                "only the reporting source may appear in the reporting set");
        assertEquals(
                2,
                snapshot.getRunningSources(),
                "the silent source still counts as running, so partial coverage is visible");
    }

    /**
     * A source that exposes no pendingRecords is recorded with the idleness it reports, so the gate
     * can tell an idle topic from a source whose backlog cannot be observed.
     */
    @Test
    public void getSourcePendingRecordsRecordsTheIdlenessOfSilentSources() throws Exception {
        var jobId = JobID.generate();
        var idleSource = new JobVertexID();
        var opaqueSource = new JobVertexID();

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfoWithSources(
                                        jobId, List.of(idleSource, opaqueSource), Set.of()));
                    }
                    if (queriedVertexId(parameters).equals(idleSource.toString())) {
                        return CompletableFuture.completedFuture(
                                new AggregatedMetricsResponseBody(
                                        List.of(
                                                new AggregatedMetric(
                                                        "Source__Idle.sourceIdleTime",
                                                        42_000.0,
                                                        90_000.0,
                                                        60_000.0,
                                                        120_000.0,
                                                        null))));
                    }
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(List.of()));
                });

        var snapshot =
                new TestingService(testingClusterClient)
                        .getSourcePendingRecords(configuration, jobId.toHexString());

        assertEquals(OptionalLong.empty(), snapshot.getPendingRecords());
        assertEquals(2, snapshot.getRunningSources());
        assertEquals(
                OptionalLong.of(42_000L),
                snapshot.getSilentSources().get(idleSource),
                "the least idle subtask decides how long the source has been idle");
        assertEquals(
                OptionalLong.empty(),
                snapshot.getSilentSources().get(opaqueSource),
                "a source that exposes neither metric is recorded as unknown");
    }

    /**
     * A bounded source that has already finished cannot hold a backlog and never reports the
     * metric, so requiring it to report would leave the backlog permanently unknown and stall every
     * cutover until the drain timeout.
     */
    @Test
    public void getSourcePendingRecordsIgnoresFinishedSources() throws Exception {
        var jobId = JobID.generate();
        var runningSource = new JobVertexID();
        var finishedSource = new JobVertexID();

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        var queriedVertices = new ArrayList<String>();
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfoWithSources(
                                        jobId,
                                        List.of(runningSource, finishedSource),
                                        Set.of(finishedSource)));
                    }
                    queriedVertices.add(queriedVertexId(parameters));
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(
                                    List.of(
                                            new AggregatedMetric(
                                                    "Source__Running.pendingRecords",
                                                    null,
                                                    null,
                                                    null,
                                                    0.0,
                                                    null))));
                });

        var flinkService = new TestingService(testingClusterClient);

        var snapshot = flinkService.getSourcePendingRecords(configuration, jobId.toHexString());
        assertEquals(
                OptionalLong.of(0L),
                snapshot.getPendingRecords(),
                "the drained running source must be reported, the finished source ignored");
        assertEquals(
                1, snapshot.getRunningSources(), "a finished source must not count as running");
        assertTrue(
                queriedVertices.stream().noneMatch(v -> v.equals(finishedSource.toString())),
                "a finished source must not be queried at all");
    }

    /**
     * {@code timestamps[RUNNING]} is historical: it stays set while the job is RESTARTING, so a
     * reading taken then would be tagged with the incarnation that no longer runs. The snapshot
     * must come back unanchored, without querying any metrics at all.
     */
    @Test
    public void getSourcePendingRecordsDiscardsReadingWhileJobIsRestarting() throws Exception {
        var jobId = JobID.generate();
        var vertex = new JobVertexID();
        var metricRequests = new int[1];

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfo(
                                        jobId,
                                        List.of(vertex),
                                        Set.of(),
                                        false,
                                        org.apache.flink.api.common.JobStatus.RESTARTING,
                                        Map.of(),
                                        TEST_VERTEX_START_TS));
                    }
                    metricRequests[0]++;
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(List.of()));
                });

        var snapshot =
                new TestingService(testingClusterClient)
                        .getSourcePendingRecords(configuration, jobId.toHexString());
        assertEquals(
                OptionalLong.empty(),
                snapshot.getPendingRecords(),
                "a restarting job has no observable backlog");
        assertEquals(
                0L,
                snapshot.getJobRunningTimestamp(),
                "a reading without a stably running job must carry no anchor");
        assertEquals(0, metricRequests[0], "no metrics are queried for an unobservable job");
    }

    /**
     * A regional restart can leave the job RUNNING while a source vertex is redeploying; a zero
     * from that source's fresh gauge would be attributed to the execution that produced the
     * backlog. Any unfinished source not in RUNNING must make the whole reading unobservable.
     */
    @Test
    public void getSourcePendingRecordsDiscardsReadingWhileASourceIsNotRunning() throws Exception {
        var jobId = JobID.generate();
        var vertex = new JobVertexID();

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfo(
                                        jobId,
                                        List.of(vertex),
                                        Set.of(),
                                        false,
                                        org.apache.flink.api.common.JobStatus.RUNNING,
                                        Map.of(vertex, ExecutionState.DEPLOYING),
                                        TEST_VERTEX_START_TS));
                    }
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(List.of()));
                });

        var snapshot =
                new TestingService(testingClusterClient)
                        .getSourcePendingRecords(configuration, jobId.toHexString());
        assertEquals(
                OptionalLong.empty(),
                snapshot.getPendingRecords(),
                "a redeploying source makes the backlog unobservable");
        assertEquals(
                0L,
                snapshot.getJobRunningTimestamp(),
                "a reading with a non-running source must carry no anchor");
    }

    /**
     * The anchors are sampled before the metric reads, so a source restarting in between would tag
     * a zero from its fresh gauge with the old anchors - and that zero could complete an
     * already-open confirmation window. A zero reading must therefore re-verify the anchors and be
     * discarded when they moved.
     */
    @Test
    public void getSourcePendingRecordsDiscardsZeroWhenAnchorsMoveDuringTheRead() throws Exception {
        var jobId = JobID.generate();
        var vertex = new JobVertexID();
        var detailsCalls = new int[1];

        var testingClusterClient = new TestingClusterClient<>(configuration, "test-cluster");
        testingClusterClient.setRequestProcessor(
                (headers, parameters, requestBody) -> {
                    if (headers instanceof JobDetailsHeaders) {
                        // the source restarts between the first read and the re-verification
                        long startTime =
                                ++detailsCalls[0] == 1
                                        ? TEST_VERTEX_START_TS
                                        : TEST_VERTEX_START_TS + 1000;
                        return CompletableFuture.completedFuture(
                                buildJobDetailsInfo(
                                        jobId,
                                        List.of(vertex),
                                        Set.of(),
                                        false,
                                        org.apache.flink.api.common.JobStatus.RUNNING,
                                        Map.of(),
                                        startTime));
                    }
                    return CompletableFuture.completedFuture(
                            new AggregatedMetricsResponseBody(
                                    List.of(
                                            new AggregatedMetric(
                                                    "Source__MySource.pendingRecords",
                                                    null,
                                                    null,
                                                    null,
                                                    0.0,
                                                    null))));
                });

        var snapshot =
                new TestingService(testingClusterClient)
                        .getSourcePendingRecords(configuration, jobId.toHexString());
        assertEquals(2, detailsCalls[0], "a zero reading must re-verify the anchors");
        assertEquals(
                OptionalLong.empty(),
                snapshot.getPendingRecords(),
                "a zero straddling a source restart must be discarded, not reported as drained");
        assertEquals(
                0L, snapshot.getJobRunningTimestamp(), "a discarded reading must carry no anchor");
    }

    private static String queriedVertexId(MessageParameters parameters) {
        return parameters.getPathParameters().stream()
                .filter(p -> p instanceof JobVertexIdPathParameter)
                .map(p -> p.getValue().toString())
                .findFirst()
                .orElseThrow();
    }

    /** Builds job details whose json plan makes every listed vertex an independent source. */
    private static JobDetailsInfo buildJobDetailsInfoWithSources(
            JobID jobId, List<JobVertexID> sources, Set<JobVertexID> finished) {
        return buildJobDetailsInfo(jobId, sources, finished, true);
    }

    private static final long TEST_RUNNING_TS = 1_700_000_000_000L;
    private static final long TEST_VERTEX_START_TS = 1_700_000_000_500L;

    private static JobDetailsInfo buildJobDetailsInfo(JobID jobId, List<JobVertexID> vertices) {
        return buildJobDetailsInfo(jobId, vertices, Set.of());
    }

    /**
     * Builds job details whose json plan makes the first vertex a source (no inputs) and chains
     * every later vertex behind it, so the topology derived from it distinguishes sources from
     * downstream operators the way a real job plan does.
     */
    private static JobDetailsInfo buildJobDetailsInfo(
            JobID jobId, List<JobVertexID> vertices, Set<JobVertexID> finished) {
        return buildJobDetailsInfo(jobId, vertices, finished, false);
    }

    private static JobDetailsInfo buildJobDetailsInfo(
            JobID jobId,
            List<JobVertexID> vertices,
            Set<JobVertexID> finished,
            boolean allSources) {
        return buildJobDetailsInfo(
                jobId,
                vertices,
                finished,
                allSources,
                org.apache.flink.api.common.JobStatus.RUNNING,
                Map.of(),
                TEST_VERTEX_START_TS);
    }

    private static JobDetailsInfo buildJobDetailsInfo(
            JobID jobId,
            List<JobVertexID> vertices,
            Set<JobVertexID> finished,
            boolean allSources,
            org.apache.flink.api.common.JobStatus jobStatus,
            Map<JobVertexID, ExecutionState> stateOverrides,
            long vertexStartTs) {
        var vertexInfos = new ArrayList<JobDetailsInfo.JobVertexDetailsInfo>();
        for (var vertexId : vertices) {
            vertexInfos.add(
                    new JobDetailsInfo.JobVertexDetailsInfo(
                            vertexId,
                            null,
                            vertexId.toString(),
                            1,
                            1,
                            stateOverrides.getOrDefault(
                                    vertexId,
                                    finished.contains(vertexId)
                                            ? ExecutionState.FINISHED
                                            : ExecutionState.RUNNING),
                            vertexStartTs,
                            0L,
                            0L,
                            Map.of(),
                            new IOMetricsInfo(
                                    0, false, 0, false, 0, false, 0, false, 0L, 0L, 0.0)));
        }
        return new JobDetailsInfo(
                jobId,
                "test-job",
                false,
                jobStatus,
                0L,
                0L,
                0L,
                0L,
                0L,
                Map.of(org.apache.flink.api.common.JobStatus.RUNNING, TEST_RUNNING_TS),
                vertexInfos,
                Map.of(),
                new JobPlanInfo.RawJson(buildJsonPlan(vertices, allSources)));
    }

    private static String buildJsonPlan(List<JobVertexID> vertices, boolean allSources) {
        var nodes = new ArrayList<String>();
        for (int i = 0; i < vertices.size(); i++) {
            var inputs =
                    (i == 0 || allSources)
                            ? ""
                            : String.format(
                                    ",\"inputs\":[{\"id\":\"%s\",\"ship_strategy\":\"FORWARD\"}]",
                                    vertices.get(0));
            nodes.add(
                    String.format("{\"id\":\"%s\",\"parallelism\":1%s}", vertices.get(i), inputs));
        }
        return "{\"nodes\":[" + String.join(",", nodes) + "]}";
    }
}
