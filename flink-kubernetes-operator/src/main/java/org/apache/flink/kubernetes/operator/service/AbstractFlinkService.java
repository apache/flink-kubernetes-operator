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

package org.apache.flink.kubernetes.operator.service;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.metrics.FlinkMetric;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.utils.JobStatusUtils;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.core.execution.RestoreMode;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.kubeclient.decorators.ExternalServiceDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.FlinkConfMountDecorator;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.spec.FlinkSessionJobSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkVersion;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.status.CommonStatus;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.JobManagerDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.Savepoint;
import org.apache.flink.kubernetes.operator.api.status.SnapshotTriggerType;
import org.apache.flink.kubernetes.operator.artifact.ArtifactManager;
import org.apache.flink.kubernetes.operator.config.FlinkOperatorConfiguration;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.exception.ReconciliationException;
import org.apache.flink.kubernetes.operator.exception.UpgradeFailureException;
import org.apache.flink.kubernetes.operator.observer.CheckpointFetchResult;
import org.apache.flink.kubernetes.operator.observer.CheckpointStatsResult;
import org.apache.flink.kubernetes.operator.observer.SavepointFetchResult;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.utils.EnvUtils;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.EventUtils;
import org.apache.flink.kubernetes.operator.utils.ExceptionUtils;
import org.apache.flink.kubernetes.operator.utils.FlinkUtils;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.highavailability.nonha.standalone.StandaloneClientHAServices;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.messages.FlinkJobTerminatedWithoutCancellationException;
import org.apache.flink.runtime.rest.FileUpload;
import org.apache.flink.runtime.rest.RestClient;
import org.apache.flink.runtime.rest.handler.async.AsynchronousOperationResult;
import org.apache.flink.runtime.rest.messages.DashboardConfiguration;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobExceptionsHeaders;
import org.apache.flink.runtime.rest.messages.JobExceptionsInfoWithHistory;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.JobVertexIdPathParameter;
import org.apache.flink.runtime.rest.messages.JobsOverviewHeaders;
import org.apache.flink.runtime.rest.messages.TriggerId;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointIdPathParameter;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointInfo;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatisticDetailsHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatistics;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatusHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatusMessageParameters;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointTriggerHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointTriggerRequestBody;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointingStatistics;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointingStatisticsHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.JobExceptionsMessageParameters;
import org.apache.flink.runtime.rest.messages.job.UpperLimitExceptionParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetric;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetricsResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsParameters;
import org.apache.flink.runtime.rest.messages.job.metrics.JobMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointDisposalRequest;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointDisposalTriggerHeaders;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointInfo;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointStatusHeaders;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointStatusMessageParameters;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointTriggerHeaders;
import org.apache.flink.runtime.rest.messages.job.savepoints.SavepointTriggerRequestBody;
import org.apache.flink.runtime.rest.messages.queue.QueueStatus;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersInfo;
import org.apache.flink.runtime.rest.util.RestClientException;
import org.apache.flink.runtime.rest.util.RestConstants;
import org.apache.flink.runtime.scheduler.stopwithsavepoint.StopWithSavepointStoppingException;
import org.apache.flink.runtime.webmonitor.handlers.JarDeleteHeaders;
import org.apache.flink.runtime.webmonitor.handlers.JarDeleteMessageParameters;
import org.apache.flink.runtime.webmonitor.handlers.JarRunHeaders;
import org.apache.flink.runtime.webmonitor.handlers.JarRunMessageParameters;
import org.apache.flink.runtime.webmonitor.handlers.JarRunRequestBody;
import org.apache.flink.runtime.webmonitor.handlers.JarUploadHeaders;
import org.apache.flink.runtime.webmonitor.handlers.JarUploadResponseBody;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.TooLongFrameException;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import com.google.common.collect.Iterables;
import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.KubernetesClientTimeoutException;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.fabric8.kubernetes.client.dsl.Waitable;
import lombok.SneakyThrows;
import org.apache.commons.lang3.ObjectUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.operator.api.status.CommonStatus.MSG_HA_METADATA_NOT_AVAILABLE;
import static org.apache.flink.kubernetes.operator.api.status.CommonStatus.MSG_JOB_FINISHED_OR_CONFIGMAPS_DELETED;
import static org.apache.flink.kubernetes.operator.config.FlinkConfigBuilder.FLINK_VERSION;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.K8S_OP_CONF_PREFIX;
import static org.apache.flink.util.ExceptionUtils.findThrowable;

/**
 * An abstract {@link FlinkService} containing some common implementations for the native and
 * standalone Flink Services.
 */
public abstract class AbstractFlinkService implements FlinkService {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractFlinkService.class);
    private static final String EMPTY_JAR_FILENAME = "empty.jar";
    private static final String FORCE_DELETED_EVENT_KEY = "ForceDeleted";
    public static final String FIELD_NAME_TOTAL_CPU = "total-cpu";
    public static final String FIELD_NAME_TOTAL_MEMORY = "total-memory";
    public static final String FIELD_NAME_STATE_SIZE = "state-size";

    protected final KubernetesClient kubernetesClient;
    protected final ExecutorService executorService;
    protected final FlinkOperatorConfiguration operatorConfig;
    protected final ArtifactManager artifactManager;
    private static final String EMPTY_JAR = createEmptyJar();

    public AbstractFlinkService(
            KubernetesClient kubernetesClient,
            ArtifactManager artifactManager,
            ExecutorService executorService,
            FlinkOperatorConfiguration operatorConfig) {
        this.kubernetesClient = kubernetesClient;
        this.artifactManager = artifactManager;
        this.executorService = executorService;
        this.operatorConfig = operatorConfig;
    }

    protected abstract PodList getJmPodList(String namespace, String clusterId);

    protected abstract void deployApplicationCluster(JobSpec jobSpec, Configuration conf)
            throws Exception;

    protected abstract void deploySessionCluster(Configuration conf) throws Exception;

    @Override
    public KubernetesClient getKubernetesClient() {
        return kubernetesClient;
    }

    @Override
    public void submitApplicationCluster(
            JobSpec jobSpec, Configuration conf, boolean requireHaMetadata) throws Exception {
        LOG.info(
                "Deploying application cluster{}",
                requireHaMetadata ? " requiring last-state from HA metadata" : "");

        // If Kubernetes or Zookeeper HA are activated, delete the job graph in HA storage so that
        // the newly changed job config (e.g. parallelism) could take effect
        if (FlinkUtils.isKubernetesHAActivated(conf)) {
            final String clusterId = conf.get(KubernetesConfigOptions.CLUSTER_ID);
            final String namespace = conf.get(KubernetesConfigOptions.NAMESPACE);
            FlinkUtils.deleteJobGraphInKubernetesHA(clusterId, namespace, kubernetesClient);
        } else if (FlinkUtils.isZookeeperHAActivated(conf)) {
            FlinkUtils.deleteJobGraphInZookeeperHA(conf);
        }

        if (requireHaMetadata) {
            validateHaMetadataExists(conf);
        }

        deployApplicationCluster(jobSpec, removeOperatorConfigs(conf));
    }

    @Override
    public void submitSessionCluster(Configuration conf) throws Exception {
        deploySessionCluster(conf);
    }

    @Override
    public boolean isHaMetadataAvailable(Configuration conf) {
        if (FlinkUtils.isKubernetesHAActivated(conf)) {
            return FlinkUtils.isKubernetesHaMetadataAvailable(conf, kubernetesClient);
        } else if (FlinkUtils.isZookeeperHAActivated(conf)) {
            return FlinkUtils.isZookeeperHaMetadataAvailable(conf);
        }

        return false;
    }

    @Override
    public boolean atLeastOneCheckpoint(Configuration conf) {
        if (FlinkUtils.isKubernetesHAActivated(conf)) {
            return FlinkUtils.isKubernetesHaMetadataAvailableWithCheckpoint(conf, kubernetesClient);
        } else {
            return isHaMetadataAvailable(conf);
        }
    }

    @Override
    public JobID submitJobToSessionCluster(
            ObjectMeta meta,
            FlinkSessionJobSpec spec,
            JobID jobID,
            Configuration conf,
            @Nullable String savepoint)
            throws Exception {
        runJar(spec.getJob(), jobID, uploadJar(meta, spec, conf), conf, savepoint);
        LOG.info("Submitted job: {} to session cluster.", jobID);
        return jobID;
    }

    @Override
    public boolean isJobManagerPortReady(Configuration config) {
        SocketAddress socketAddress;
        try (var clusterClient = getClusterClient(config)) {
            socketAddress = getSocketAddress(clusterClient);

        } catch (Exception ex) {
            throw new FlinkRuntimeException(ex);
        }

        try (Socket socket = new Socket()) {
            socket.connect(socketAddress, 1000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    protected SocketAddress getSocketAddress(RestClusterClient<String> clusterClient)
            throws MalformedURLException {
        final URL url = new URL(clusterClient.getWebInterfaceURL());
        LOG.debug("JobManager webinterface url {}", clusterClient.getWebInterfaceURL());
        return new InetSocketAddress(url.getHost(), url.getPort());
    }

    @Override
    public Optional<JobStatusMessage> getJobStatus(Configuration conf, JobID jobId)
            throws Exception {
        var runtimeMode =
                JobStatusUtils.isBatchJob(conf)
                        ? RuntimeExecutionMode.BATCH
                        : RuntimeExecutionMode.STREAMING;
        try (var clusterClient = getClusterClient(conf)) {
            return clusterClient
                    .sendRequest(
                            JobsOverviewHeaders.getInstance(),
                            EmptyMessageParameters.getInstance(),
                            EmptyRequestBody.getInstance())
                    .thenApply(
                            mjd -> {
                                if (mjd.getJobs() == null) {
                                    return Optional.<JobStatusMessage>empty();
                                }
                                return mjd.getJobs().stream()
                                        .filter(jd -> jd.getJobId().equals(jobId))
                                        .findAny()
                                        .map(
                                                jd ->
                                                        JobStatusUtils.toJobStatusMessage(
                                                                jd, runtimeMode));
                            })
                    .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
        }
    }

    @Override
    public JobResult requestJobResult(Configuration conf, JobID jobID) throws Exception {
        try (var clusterClient = getClusterClient(conf)) {
            return clusterClient
                    .requestJobResult(jobID)
                    .get(operatorConfig.getFlinkClientTimeout().getSeconds(), TimeUnit.SECONDS);
        }
    }

    protected CancelResult cancelJob(
            FlinkDeployment deployment,
            SuspendMode suspendMode,
            Configuration conf,
            boolean deleteCluster)
            throws Exception {
        var status = deployment.getStatus();
        String savepointPath = null;
        try (var clusterClient = getClusterClient(conf)) {
            switch (suspendMode) {
                case SAVEPOINT:
                    savepointPath = savepointJobOrError(clusterClient, status, conf);
                    break;
                case STATELESS:
                    if (status.isJobCancellable()) {
                        try {
                            cancelJobOrError(clusterClient, status, true);
                        } catch (Exception ex) {
                            // We can simply delete the deployment for stateless
                        }
                    }
                    break;
                case CANCEL:
                    if (!cancelJobOrError(clusterClient, status, false)) {
                        // This is async we need to return
                        return CancelResult.pending();
                    }
                    break;
            }
        }
        if (suspendMode.deleteCluster() || deleteCluster) {
            deleteClusterDeployment(
                    deployment.getMetadata(), status, conf, suspendMode.deleteHaMeta());
        }

        status.getJobStatus().setState(JobStatus.FINISHED);
        return CancelResult.completed(savepointPath);
    }

    @Override
    public CancelResult cancelSessionJob(
            FlinkSessionJob sessionJob, SuspendMode suspendMode, Configuration conf)
            throws Exception {

        var status = sessionJob.getStatus();
        String savepointPath = null;
        try (var clusterClient = getClusterClient(conf)) {
            switch (suspendMode) {
                case STATELESS:
                    if (!cancelJobOrError(clusterClient, status, true)) {
                        // This is async we need to return and re-observe
                        return CancelResult.pending();
                    }
                    break;
                case CANCEL:
                    if (!cancelJobOrError(clusterClient, status, false)) {
                        // This is async we need to return and re-observe
                        return CancelResult.pending();
                    }
                    break;
                case SAVEPOINT:
                    savepointPath = savepointJobOrError(clusterClient, status, conf);
                    break;
            }
        }
        status.getJobStatus().setState(JobStatus.FINISHED);
        status.getJobStatus().setJobId(null);
        return CancelResult.completed(savepointPath);
    }

    /**
     * Attempts to cancel a Flink job given its current status. If the job is already in the process
     * of being cancelled or has been terminated, the method handles these cases accordingly.
     *
     * @param clusterClient the {@code RestClusterClient} instance used to interact with the Flink
     *     cluster.
     * @param status the current status of the job, encapsulated in a {@code CommonStatus} object.
     * @param ignoreMissing a flag indicating whether the absence of the job should be ignored. If
     *     {@code true}, the method will return {@code true} when the job is missing. If {@code
     *     false}, an exception will be thrown when the job cannot be found.
     * @return {@code true} if the job was already missing or terminated, and no further action is
     *     needed. {@code false} if cancellation was successfully initiated and is still pending
     *     (the caller should await completion before proceeding).
     * @throws UpgradeFailureException if the job cannot be cancelled due to an unexpected error, or
     *     if the job is missing and {@code ignoreMissing} is set to {@code false}.
     */
    public boolean cancelJobOrError(
            RestClusterClient<String> clusterClient,
            CommonStatus<?> status,
            boolean ignoreMissing) {
        var jobIdString = status.getJobStatus().getJobId();
        if (jobIdString == null) {
            if (ignoreMissing) {
                LOG.info("Job already missing");
                return true;
            }
            throw new UpgradeFailureException(
                    "Cannot find job when trying to cancel",
                    EventRecorder.Reason.CleanupFailed.name());
        }
        var jobID = JobID.fromHexString(jobIdString);
        if (ReconciliationUtils.isJobCancelling(status)) {
            LOG.info("Job already cancelling");
            return false;
        }
        LOG.info("Cancelling job");
        try {
            clusterClient
                    .cancel(jobID)
                    .get(operatorConfig.getFlinkCancelJobTimeout().toSeconds(), TimeUnit.SECONDS);
            LOG.info("Cancellation successfully initiated");
        } catch (Exception e) {
            if (isJobMissing(e)) {
                if (ignoreMissing) {
                    LOG.info("Job already missing");
                    return true;
                } else {
                    throw new UpgradeFailureException(
                            "Cannot find job when trying to cancel",
                            EventRecorder.Reason.CleanupFailed.name(),
                            e);
                }
            } else if (isJobTerminated(e)) {
                LOG.info("Job already terminated");
                return true;
            } else {
                LOG.warn("Error while cancelling job", e);
                throw new UpgradeFailureException(
                        "Cancellation Error", EventRecorder.Reason.CleanupFailed.name(), e);
            }
        }
        status.getJobStatus().setState(JobStatus.CANCELLING);
        status.getJobStatus().setUpdateTime(String.valueOf(System.currentTimeMillis()));
        return false;
    }

    public String savepointJobOrError(
            RestClusterClient<String> clusterClient, CommonStatus<?> status, Configuration conf) {
        var jobID = JobID.fromHexString(status.getJobStatus().getJobId());
        String savepointDirectory = conf.get(CheckpointingOptions.SAVEPOINT_DIRECTORY);
        var savepointFormatType =
                conf.get(KubernetesOperatorConfigOptions.OPERATOR_SAVEPOINT_FORMAT_TYPE);
        long timeout = conf.get(CheckpointingOptions.CHECKPOINTING_TIMEOUT).getSeconds();
        String savepointPath;
        if (ReconciliationUtils.isJobRunning(status)) {
            LOG.info("Suspending job with savepoint");
            try {
                savepointPath =
                        clusterClient
                                .stopWithSavepoint(
                                        jobID,
                                        conf.get(
                                                KubernetesOperatorConfigOptions
                                                        .DRAIN_ON_SAVEPOINT_DELETION),
                                        savepointDirectory,
                                        savepointFormatType)
                                .get(timeout, TimeUnit.SECONDS);
            } catch (TimeoutException exception) {
                throw new UpgradeFailureException(
                        String.format(
                                "Timed out stopping the job %s with savepoint, "
                                        + "please configure a larger timeout via '%s'",
                                jobID, CheckpointingOptions.CHECKPOINTING_TIMEOUT.key()),
                        EventRecorder.Reason.SavepointError.name(),
                        exception);
            } catch (Exception e) {
                var stopWithSavepointException =
                        ExceptionUtils.findThrowableSerializedAware(
                                e,
                                StopWithSavepointStoppingException.class,
                                getClass().getClassLoader());
                if (stopWithSavepointException.isPresent()) {
                    // Handle edge case where the savepoint completes but the job fails
                    // right afterward.
                    savepointPath = stopWithSavepointException.get().getSavepointPath();
                } else {
                    // Rethrow if savepoint was not completed successfully.
                    throw new UpgradeFailureException(
                            "Savepoint Error", EventRecorder.Reason.SavepointError.name(), e);
                }
            }
        } else {
            throw new RuntimeException("Unexpected job status: " + status);
        }
        LOG.info("Job successfully suspended with savepoint {}", savepointPath);
        return savepointPath;
    }

    public static boolean isJobMissing(Exception e) {
        if (findThrowable(e, FlinkJobNotFoundException.class).isPresent()) {
            return true;
        }

        return findThrowable(e, RestClientException.class)
                .map(RestClientException::getHttpResponseStatus)
                .map(respCode -> HttpResponseStatus.NOT_FOUND == respCode)
                .orElse(false);
    }

    public static boolean isJobTerminated(Exception e) {
        if (findThrowable(e, FlinkJobTerminatedWithoutCancellationException.class).isPresent()) {
            return true;
        }

        if (findThrowable(e, RestClientException.class)
                .map(RestClientException::getHttpResponseStatus)
                .map(respCode -> HttpResponseStatus.CONFLICT == respCode)
                .orElse(false)) {
            return true;
        }

        return Optional.ofNullable(ExceptionUtils.getExceptionMessage(e))
                .map(String::toLowerCase)
                .map(msg -> msg.contains("already reached another terminal state"))
                .orElse(false);
    }

    @Override
    public String triggerSavepoint(
            String jobId,
            org.apache.flink.core.execution.SavepointFormatType savepointFormatType,
            String savepointDirectory,
            Configuration conf)
            throws Exception {
        try (var clusterClient = getClusterClient(conf)) {
            var savepointTriggerHeaders = SavepointTriggerHeaders.getInstance();
            var savepointTriggerMessageParameters =
                    savepointTriggerHeaders.getUnresolvedMessageParameters();
            savepointTriggerMessageParameters.jobID.resolve(JobID.fromHexString(jobId));

            var timeout = operatorConfig.getFlinkClientTimeout().getSeconds();

            var response =
                    clusterClient
                            .sendRequest(
                                    savepointTriggerHeaders,
                                    savepointTriggerMessageParameters,
                                    new SavepointTriggerRequestBody(
                                            savepointDirectory, false, savepointFormatType, null))
                            .get(timeout, TimeUnit.SECONDS);
            LOG.info("Savepoint successfully triggered: " + response.getTriggerId().toHexString());

            return response.getTriggerId().toHexString();
        }
    }

    @Override
    public String triggerCheckpoint(
            String jobId,
            org.apache.flink.core.execution.CheckpointType checkpointType,
            Configuration conf)
            throws Exception {
        LOG.info("Triggering new checkpoint");
        try (var clusterClient = getClusterClient(conf)) {
            var checkpointTriggerHeaders = CheckpointTriggerHeaders.getInstance();
            var checkpointTriggerMessageParameters =
                    checkpointTriggerHeaders.getUnresolvedMessageParameters();
            checkpointTriggerMessageParameters.jobID.resolve(JobID.fromHexString(jobId));

            var timeout = operatorConfig.getFlinkClientTimeout().getSeconds();

            var response =
                    clusterClient
                            .sendRequest(
                                    checkpointTriggerHeaders,
                                    checkpointTriggerMessageParameters,
                                    new CheckpointTriggerRequestBody(checkpointType, null))
                            .get(timeout, TimeUnit.SECONDS);
            LOG.info("Checkpoint successfully triggered: " + response.getTriggerId().toHexString());
            return response.getTriggerId().toHexString();
        }
    }

    @Override
    public Optional<Savepoint> getLastCheckpoint(JobID jobId, Configuration conf) {
        Optional<CheckpointHistoryWrapper.CompletedCheckpointInfo> latestCheckpointOpt;
        try {
            latestCheckpointOpt = getCheckpointInfo(jobId, conf).f0;
        } catch (Exception e) {
            if (isCheckpointingDisabled(e)) {
                LOG.debug("Checkpointing not enabled for job {}", jobId);
                return Optional.empty();
            }
            throw new ReconciliationException("Could not observe latest savepoint information", e);
        }

        return latestCheckpointOpt.map(
                pointer ->
                        Savepoint.of(
                                pointer.getExternalPointer(),
                                pointer.getTimestamp(),
                                SnapshotTriggerType.UNKNOWN));
    }

    @Override
    public Tuple2<
                    Optional<CheckpointHistoryWrapper.CompletedCheckpointInfo>,
                    Optional<CheckpointHistoryWrapper.PendingCheckpointInfo>>
            getCheckpointInfo(JobID jobId, Configuration conf) throws Exception {
        try (var clusterClient = getClusterClient(conf)) {

            var headers = CustomCheckpointingStatisticsHeaders.getInstance();
            var params = headers.getUnresolvedMessageParameters();
            params.jobPathParameter.resolve(jobId);

            CompletableFuture<CheckpointHistoryWrapper> response =
                    clusterClient.sendRequest(headers, params, EmptyRequestBody.getInstance());

            var checkpoints =
                    response.get(
                            operatorConfig.getFlinkClientTimeout().getSeconds(), TimeUnit.SECONDS);

            return Tuple2.of(
                    checkpoints.getLatestCompletedCheckpoint(),
                    checkpoints.getInProgressCheckpoint());
        }
    }

    @Override
    public void disposeSavepoint(String savepointPath, Configuration conf) throws Exception {
        try (var clusterClient = getClusterClient(conf)) {
            clusterClient
                    .sendRequest(
                            SavepointDisposalTriggerHeaders.getInstance(),
                            EmptyMessageParameters.getInstance(),
                            new SavepointDisposalRequest(savepointPath))
                    .get(operatorConfig.getFlinkClientTimeout().getSeconds(), TimeUnit.SECONDS);
        }
    }

    @Override
    public SavepointFetchResult fetchSavepointInfo(
            String triggerId, String jobId, Configuration conf) {
        LOG.info("Fetching savepoint result with triggerId: " + triggerId);
        try (var clusterClient = getClusterClient(conf)) {
            SavepointStatusHeaders savepointStatusHeaders = SavepointStatusHeaders.getInstance();
            SavepointStatusMessageParameters savepointStatusMessageParameters =
                    savepointStatusHeaders.getUnresolvedMessageParameters();
            savepointStatusMessageParameters.jobIdPathParameter.resolve(JobID.fromHexString(jobId));
            savepointStatusMessageParameters.triggerIdPathParameter.resolve(
                    TriggerId.fromHexString(triggerId));
            CompletableFuture<AsynchronousOperationResult<SavepointInfo>> response =
                    clusterClient.sendRequest(
                            savepointStatusHeaders,
                            savepointStatusMessageParameters,
                            EmptyRequestBody.getInstance());

            if (response.get() == null || response.get().resource() == null) {
                return SavepointFetchResult.pending();
            }

            if (response.get().resource().getLocation() == null) {
                if (response.get().resource().getFailureCause() != null) {
                    LOG.error(
                            "Failure occurred while fetching the savepoint result",
                            response.get().resource().getFailureCause());
                    return SavepointFetchResult.error(
                            response.get().resource().getFailureCause().toString());
                } else {
                    return SavepointFetchResult.pending();
                }
            }
            String location = response.get().resource().getLocation();
            LOG.info("Savepoint result: {}", location);
            return SavepointFetchResult.completed(location);
        } catch (Exception e) {
            LOG.error("Exception while fetching the savepoint result", e);
            return SavepointFetchResult.error(e.getMessage());
        }
    }

    @Override
    public CheckpointFetchResult fetchCheckpointInfo(
            String triggerId, String jobId, Configuration conf) {
        LOG.info("Fetching checkpoint result with triggerId: " + triggerId);
        try (RestClusterClient<String> clusterClient = getClusterClient(conf)) {
            CheckpointStatusHeaders checkpointStatusHeaders = CheckpointStatusHeaders.getInstance();
            CheckpointStatusMessageParameters checkpointStatusMessageParameters =
                    checkpointStatusHeaders.getUnresolvedMessageParameters();
            checkpointStatusMessageParameters.jobIdPathParameter.resolve(
                    JobID.fromHexString(jobId));
            checkpointStatusMessageParameters.triggerIdPathParameter.resolve(
                    TriggerId.fromHexString(triggerId));
            CompletableFuture<AsynchronousOperationResult<CheckpointInfo>> response =
                    clusterClient.sendRequest(
                            checkpointStatusHeaders,
                            checkpointStatusMessageParameters,
                            EmptyRequestBody.getInstance());

            if (response.get() == null || response.get().resource() == null) {
                return CheckpointFetchResult.pending();
            }

            if (response.get().resource().getFailureCause() != null) {
                LOG.error(
                        "Failure occurred while fetching the checkpoint result",
                        response.get().resource().getFailureCause());
                return CheckpointFetchResult.error(
                        response.get().resource().getFailureCause().toString());
            }

            QueueStatus.Id operationStatus = response.get().queueStatus().getId();
            switch (operationStatus) {
                case IN_PROGRESS:
                    return CheckpointFetchResult.pending();
                case COMPLETED:
                    LOG.info(
                            "Checkpoint {} triggered by the operator for job {} completed:",
                            triggerId,
                            jobId);
                    return CheckpointFetchResult.completed(
                            response.get().resource().getCheckpointId());
                default:
                    throw new IllegalStateException(
                            String.format(
                                    "Checkpoint %s for job %s is reported to be in an unknown status: %s",
                                    triggerId, jobId, operationStatus.name()));
            }
        } catch (Exception e) {
            LOG.error("Exception while fetching the checkpoint result", e);
            return CheckpointFetchResult.error(e.getMessage());
        }
    }

    @Override
    public CheckpointStatsResult fetchCheckpointStats(
            String jobId, Long checkpointId, Configuration conf) {
        try (RestClusterClient<String> clusterClient = getClusterClient(conf)) {
            var checkpointStatusHeaders = CheckpointStatisticDetailsHeaders.getInstance();
            var parameters = checkpointStatusHeaders.getUnresolvedMessageParameters();
            parameters.jobPathParameter.resolve(JobID.fromHexString(jobId));

            // This was needed because the parameter is protected
            var checkpointIdPathParameter =
                    (CheckpointIdPathParameter) Iterables.getLast(parameters.getPathParameters());
            checkpointIdPathParameter.resolve(checkpointId);

            var response =
                    clusterClient.sendRequest(
                            checkpointStatusHeaders, parameters, EmptyRequestBody.getInstance());

            var stats = response.get();
            if (stats == null) {
                throw new IllegalStateException(
                        String.format(
                                "Checkpoint ID %d for job %s does not exist!",
                                checkpointId, jobId));
            } else if (stats instanceof CheckpointStatistics.CompletedCheckpointStatistics) {
                return CheckpointStatsResult.completed(
                        ((CheckpointStatistics.CompletedCheckpointStatistics) stats)
                                .getExternalPath());
            } else if (stats instanceof CheckpointStatistics.FailedCheckpointStatistics) {
                return CheckpointStatsResult.error(
                        ((CheckpointStatistics.FailedCheckpointStatistics) stats)
                                .getFailureMessage());
            } else if (stats instanceof CheckpointStatistics.PendingCheckpointStatistics) {
                return CheckpointStatsResult.pending();
            } else {
                throw new IllegalArgumentException(
                        String.format(
                                "Unknown checkpoint statistics result class: %s",
                                stats.getClass().getSimpleName()));
            }
        } catch (Exception e) {
            return CheckpointStatsResult.error(e.getMessage());
        }
    }

    @Override
    public Map<String, String> getClusterInfo(Configuration conf) throws Exception {
        try (var clusterClient = getClusterClient(conf)) {
            CustomDashboardConfiguration dashboardConfiguration =
                    clusterClient
                            .sendRequest(
                                    CustomDashboardConfigurationHeaders.getInstance(),
                                    EmptyMessageParameters.getInstance(),
                                    EmptyRequestBody.getInstance())
                            .get(
                                    operatorConfig.getFlinkClientTimeout().toSeconds(),
                                    TimeUnit.SECONDS);

            Map<String, String> clusterInfo = new HashMap<>();
            clusterInfo.put(
                    DashboardConfiguration.FIELD_NAME_FLINK_VERSION,
                    dashboardConfiguration.getFlinkVersion());
            clusterInfo.put(
                    DashboardConfiguration.FIELD_NAME_FLINK_REVISION,
                    dashboardConfiguration.getFlinkRevision());
            return clusterInfo;
        }
    }

    @Override
    public int getTaskManagerReplicas(Configuration conf) throws Exception {
        return getTaskManagersInfo(conf).getTaskManagerInfos().size();
    }

    @Override
    public Optional<Long> getStateSize(Configuration conf, JobID jobId) throws Exception {
        try (RestClusterClient<String> clusterClient = getClusterClient(conf)) {
            var checkpointingStatisticsHeaders = CheckpointingStatisticsHeaders.getInstance();
            var parameters = checkpointingStatisticsHeaders.getUnresolvedMessageParameters();
            parameters.jobPathParameter.resolve(jobId);

            CheckpointingStatistics checkpointingStatistics;
            try {
                checkpointingStatistics =
                        clusterClient
                                .sendRequest(
                                        checkpointingStatisticsHeaders,
                                        parameters,
                                        EmptyRequestBody.getInstance())
                                .get(
                                        operatorConfig.getFlinkClientTimeout().toSeconds(),
                                        TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                if (isCheckpointingDisabled(e)) {
                    // Jobs without checkpointing (e.g. batch jobs) have no state size
                    return Optional.empty();
                }
                throw e;
            }
            return Optional.ofNullable(
                            checkpointingStatistics
                                    .getLatestCheckpoints()
                                    .getCompletedCheckpointStatistics())
                    .map(CheckpointStatistics.CompletedCheckpointStatistics::getStateSize);
        }
    }

    private static boolean isCheckpointingDisabled(Exception e) {
        return e instanceof ExecutionException
                && e.getMessage() != null
                && e.getMessage().contains("Checkpointing has not been enabled");
    }

    @Override
    public PodList getJmPodList(FlinkDeployment deployment, Configuration conf) {
        final String namespace = conf.get(KubernetesConfigOptions.NAMESPACE);
        final String clusterId = conf.get(KubernetesConfigOptions.CLUSTER_ID);
        return getJmPodList(namespace, clusterId);
    }

    @Override
    public RestClusterClient<String> getClusterClient(Configuration conf) throws Exception {
        final String clusterId = conf.get(KubernetesConfigOptions.CLUSTER_ID);
        final String namespace = conf.get(KubernetesConfigOptions.NAMESPACE);
        final int port = conf.get(RestOptions.PORT);
        Configuration operatorRestConf = conf;
        if (SecurityOptions.isRestSSLEnabled(conf)) {
            operatorRestConf = getOperatorRestConfig(conf);
        }
        final String host =
                ObjectUtils.firstNonNull(
                        operatorConfig.getFlinkServiceHostOverride(),
                        ExternalServiceDecorator.getNamespacedExternalServiceName(
                                clusterId, namespace));
        final String restServerAddress = String.format("http://%s:%s", host, port);
        return new RestClusterClient<>(
                operatorRestConf,
                clusterId,
                (c, e) -> new StandaloneClientHAServices(restServerAddress));
    }

    @Override
    public JobExceptionsInfoWithHistory getJobExceptions(
            AbstractFlinkResource resource,
            JobID jobId,
            int maxExceptions,
            MemorySize maxResponseSize,
            Configuration observeConfig)
            throws Exception {
        JobExceptionsHeaders jobExceptionsHeaders = JobExceptionsHeaders.getInstance();
        JobExceptionsMessageParameters params = new JobExceptionsMessageParameters();
        params.jobPathParameter.resolve(jobId);
        // The upper limit parameter field is private before Flink 2.4 (FLINK-39711)
        params.getQueryParameters().stream()
                .filter(UpperLimitExceptionParameter.class::isInstance)
                .map(UpperLimitExceptionParameter.class::cast)
                .forEach(parameter -> parameter.resolve(List.of(maxExceptions)));

        // The REST client rejects a larger response before reading its body, and needs a limit of
        // at least one byte
        var conf = new Configuration(observeConfig);
        conf.set(
                RestOptions.CLIENT_MAX_CONTENT_LENGTH,
                (int) Math.min(Integer.MAX_VALUE, Math.max(1L, maxResponseSize.getBytes())));
        try (var clusterClient = getClusterClient(conf)) {
            return clusterClient
                    .sendRequest(jobExceptionsHeaders, params, EmptyRequestBody.getInstance())
                    .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            // The observer reports an oversized history as an event
            if (findThrowable(e, TooLongFrameException.class).isPresent()) {
                throw e;
            }
            LOG.warn(
                    String.format(
                            "Failed to fetch job exceptions from REST API for jobId %s", jobId),
                    e);
            return null;
        }
    }

    @VisibleForTesting
    protected void runJar(
            JobSpec job,
            JobID jobID,
            JarUploadResponseBody response,
            Configuration conf,
            String savepoint) {
        String jarId =
                response.getFilename().substring(response.getFilename().lastIndexOf("/") + 1);
        try (var clusterClient = getClusterClient(conf)) {
            JarRunHeaders headers = JarRunHeaders.getInstance();
            JarRunMessageParameters parameters = headers.getUnresolvedMessageParameters();
            parameters.jarIdPathParameter.resolve(jarId);
            var flinkVersion = conf.get(FLINK_VERSION);
            JarRunRequestBody runRequestBody =
                    new JarRunRequestBody(
                            job.getEntryClass(),
                            null,
                            job.getArgs() == null ? null : Arrays.asList(job.getArgs()),
                            job.getParallelism() > 0 ? job.getParallelism() : null,
                            jobID,
                            job.getAllowNonRestoredState(),
                            savepoint,
                            flinkVersion.isEqualOrNewer(FlinkVersion.v1_20)
                                    ? null
                                    : RestoreMode.DEFAULT,
                            flinkVersion.isEqualOrNewer(FlinkVersion.v1_20)
                                    ? RestoreMode.DEFAULT
                                    : null,
                            conf.get(FLINK_VERSION).isEqualOrNewer(FlinkVersion.v1_17)
                                    ? configToMapWithVersionDialect(conf, flinkVersion)
                                    : null);
            LOG.info("Submitting job: {} to session cluster.", jobID);
            clusterClient
                    .sendRequest(headers, parameters, runRequestBody)
                    .get(operatorConfig.getJobSubmissionTimeout().toSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            LOG.error("Failed to submit job to session cluster.", e);
            throw new FlinkRuntimeException(e);
        } finally {
            deleteJar(conf, jarId);
        }
    }

    @VisibleForTesting
    protected JarUploadResponseBody uploadJar(
            ObjectMeta objectMeta, FlinkSessionJobSpec spec, Configuration conf) throws Exception {
        String targetDir = artifactManager.generateJarDir(objectMeta, spec);
        File jarFile = artifactManager.fetch(findJarURI(spec.getJob()), conf, targetDir);
        Preconditions.checkArgument(
                jarFile.exists(),
                String.format("The jar file %s not exists", jarFile.getAbsolutePath()));
        JarUploadHeaders headers = JarUploadHeaders.getInstance();
        String clusterId = spec.getDeploymentName();
        String namespace = objectMeta.getNamespace();
        int port = conf.get(RestOptions.PORT);
        String host =
                ObjectUtils.firstNonNull(
                        operatorConfig.getFlinkServiceHostOverride(),
                        ExternalServiceDecorator.getNamespacedExternalServiceName(
                                clusterId, namespace));
        try (var restClient = getRestClient(conf)) {
            return restClient
                    .sendRequest(
                            host,
                            port,
                            headers,
                            EmptyMessageParameters.getInstance(),
                            EmptyRequestBody.getInstance(),
                            Collections.singletonList(
                                    new FileUpload(
                                            jarFile.toPath(), RestConstants.CONTENT_TYPE_JAR)))
                    .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
        } finally {
            LOG.debug("Deleting the jar file {}", jarFile);
            FileUtils.deleteFileOrDirectory(jarFile);
        }
    }

    @VisibleForTesting
    protected RestClient getRestClient(Configuration conf) throws Exception {
        Configuration operatorRestConf = conf;
        if (SecurityOptions.isRestSSLEnabled(conf)) {
            operatorRestConf = getOperatorRestConfig(operatorRestConf);
        }
        return new RestClient(operatorRestConf, executorService);
    }

    private String findJarURI(JobSpec jobSpec) {
        if (jobSpec.getJarURI() != null) {
            return jobSpec.getJarURI();
        } else {
            return EMPTY_JAR;
        }
    }

    private void deleteJar(Configuration conf, String jarId) {
        LOG.debug("Deleting the jar: {}", jarId);
        try (var clusterClient = getClusterClient(conf)) {
            JarDeleteHeaders headers = JarDeleteHeaders.getInstance();
            JarDeleteMessageParameters parameters = headers.getUnresolvedMessageParameters();
            parameters.jarIdPathParameter.resolve(jarId);
            clusterClient
                    .sendRequest(headers, parameters, EmptyRequestBody.getInstance())
                    .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            LOG.error("Failed to delete the jar: {}.", jarId, e);
        }
    }

    /**
     * Wait until Deployment is removed, return remaining timeout.
     *
     * @param name name of the deployment
     * @param deployment The deployment resource
     * @param propagation DeletePropagation
     * @param timeout Timeout to wait
     * @return remaining timeout after deletion
     */
    @VisibleForTesting
    protected Duration deleteDeploymentBlocking(
            String name,
            Resource<Deployment> deployment,
            DeletionPropagation propagation,
            Duration timeout) {
        return deleteBlocking(
                String.format("Deleting %s Deployment", name),
                () -> {
                    deployment.withPropagationPolicy(propagation).delete();
                    return deployment;
                },
                timeout);
    }

    /**
     * Remove operator-only keys, preserving raw values so the write boundaries can serialize them
     * in the target Flink version's YAML dialect.
     */
    @VisibleForTesting
    protected static Configuration removeOperatorConfigs(Configuration config) {
        Configuration newConfig = new Configuration(config);
        for (String key : config.keySet()) {
            if (key.startsWith(K8S_OP_CONF_PREFIX)
                    || key.startsWith(AutoScalerOptions.AUTOSCALER_CONF_PREFIX)) {
                newConfig.removeKey(key);
            }
        }
        return newConfig;
    }

    private static final String SOURCE_IDLE_TIME_SUFFIX = ".sourceIdleTime";

    /**
     * Serialize the config in the YAML dialect of the given Flink version so the receiving cluster
     * can parse the values regardless of the operator's own config format.
     *
     * @param conf Config to serialize
     * @param flinkVersion Flink version of the receiving cluster
     * @return Map of config entries in the target version's string format
     */
    @VisibleForTesting
    protected static Map<String, String> configToMapWithVersionDialect(
            Configuration conf, FlinkVersion flinkVersion) {
        var copy = new Configuration(FlinkConfMountDecorator.useStandardYamlConfig(flinkVersion));
        copy.addAll(conf);
        return copy.toMap();
    }

    private void validateHaMetadataExists(Configuration conf) {
        if (!isHaMetadataAvailable(conf)) {
            throw new UpgradeFailureException(
                    MSG_HA_METADATA_NOT_AVAILABLE
                            + " to restore from last state."
                            + MSG_JOB_FINISHED_OR_CONFIGMAPS_DELETED,
                    "RestoreFailed");
        }
    }

    private static String createEmptyJar() {
        try {
            String emptyJarPath =
                    Files.createTempDirectory("flink").toString() + "/" + EMPTY_JAR_FILENAME;

            LOG.debug("Creating empty jar to {}", emptyJarPath);
            JarOutputStream target =
                    new JarOutputStream(new FileOutputStream(emptyJarPath), new Manifest());
            target.close();

            return emptyJarPath;
        } catch (Exception e) {
            throw new RuntimeException("Failed to create empty jar", e);
        }
    }

    @Override
    public SourceBacklogSnapshot getSourcePendingRecords(Configuration conf, String jobId)
            throws Exception {
        var flinkJobId = JobID.fromHexString(jobId);
        try (var clusterClient = getClusterClient(conf)) {
            var jobDetails = fetchJobDetails(clusterClient, flinkJobId);
            var topology = JobTopology.fromJobDetails(jobDetails);

            // The same response carries the identity of this observation: when the current
            // incarnation of the job entered RUNNING, and when each vertex's current execution
            // started. Both move forward on a restart, so a reading can never be mistaken for
            // one from an execution that no longer exists.
            long jobRunningTimestamp =
                    jobDetails.getTimestamps().getOrDefault(JobStatus.RUNNING, 0L);
            var vertexStartTimes = new HashMap<JobVertexID, Long>();
            var vertexStates = new HashMap<JobVertexID, ExecutionState>();
            var vertexNames = new HashMap<JobVertexID, String>();
            jobDetails
                    .getJobVertexInfos()
                    .forEach(
                            v -> {
                                vertexStartTimes.put(v.getJobVertexID(), v.getStartTime());
                                vertexStates.put(v.getJobVertexID(), v.getExecutionState());
                                vertexNames.put(v.getJobVertexID(), shortVertexName(v.getName()));
                            });

            var sourceVertices = new ArrayList<JobVertexID>();
            var sourceNames = new HashMap<JobVertexID, String>();
            long sourcesEpoch = 0;
            // A reading is only attributable while the job and all its unfinished sources are
            // actually RUNNING: timestamps[RUNNING] is historical and survives into RESTARTING,
            // and a regional restart can leave the job RUNNING while a source is not. Only
            // sources matter here - a bounded source that already finished cannot hold a backlog,
            // so it is excluded exactly as the autoscaler excludes finished vertices.
            boolean observable = jobDetails.getJobStatus() == JobStatus.RUNNING;
            for (var vertexId : topology.getVertexInfos().keySet()) {
                if (!topology.isSource(vertexId)
                        || topology.getFinishedVertices().contains(vertexId)) {
                    continue;
                }
                sourceVertices.add(vertexId);
                sourceNames.put(vertexId, vertexNames.getOrDefault(vertexId, vertexId.toString()));
                sourcesEpoch = Math.max(sourcesEpoch, vertexStartTimes.getOrDefault(vertexId, 0L));
                observable &= vertexStates.get(vertexId) == ExecutionState.RUNNING;
            }
            if (!observable) {
                LOG.debug("Job {} is not stably RUNNING, backlog reading discarded", jobId);
                return SourceBacklogSnapshot.unobservable();
            }

            long pendingRecords = 0;
            int runningSources = 0;
            var reportingSources = new HashSet<JobVertexID>();
            var silentSources = new HashMap<JobVertexID, OptionalLong>();

            for (var vertexId : sourceVertices) {
                runningSources++;
                // The metric is exposed per operator, so its name carries the operator as a prefix
                // (for example "Source__MySource.pendingRecords"). Ask the vertex which metrics it
                // has before querying, exactly as the autoscaler does - a filter on the bare name
                // matches nothing and would look identical to a drained backlog.
                var allNames =
                        queryVertexMetrics(clusterClient, flinkJobId, vertexId, null)
                                .getMetrics()
                                .stream()
                                .map(AggregatedMetric::getId)
                                .collect(Collectors.toList());
                var names = FlinkMetric.PENDING_RECORDS.findAll(allNames);

                // Sources initialise pendingRecords lazily, on the first record they fetch, so a
                // source on an idle topic never exposes it - and neither does a source type that
                // does not implement it. The two are told apart by sourceIdleTime, which every
                // FLIP-27 source exposes from the start: it is recorded here and judged by the
                // gate. A source that exposes neither is recorded as unknown.
                if (names.isEmpty()) {
                    var idleNames =
                            allNames.stream()
                                    .filter(n -> n.endsWith(SOURCE_IDLE_TIME_SUFFIX))
                                    .collect(Collectors.toList());
                    var idle = OptionalLong.empty();
                    if (!idleNames.isEmpty()) {
                        for (var metric :
                                queryVertexMetrics(clusterClient, flinkJobId, vertexId, idleNames)
                                        .getMetrics()) {
                            if (metric.getMin() != null) {
                                long min = metric.getMin().longValue();
                                idle =
                                        OptionalLong.of(
                                                idle.isPresent()
                                                        ? Math.min(idle.getAsLong(), min)
                                                        : min);
                            }
                        }
                    }
                    silentSources.put(vertexId, idle);
                    LOG.debug(
                            "Source {} does not expose pendingRecords, sourceIdleTime={}",
                            vertexId,
                            idle);
                    continue;
                }

                for (var metric :
                        queryVertexMetrics(clusterClient, flinkJobId, vertexId, names)
                                .getMetrics()) {
                    if (metric.getSum() != null) {
                        pendingRecords += metric.getSum().longValue();
                        reportingSources.add(vertexId);
                        LOG.debug(
                                "Source {} reports {}={}",
                                vertexId,
                                metric.getId(),
                                metric.getSum().longValue());
                    }
                }
            }

            // The anchors were sampled before the metric reads. If a source restarted in
            // between, a zero from its fresh gauge would be tagged with the old anchors and
            // could complete an already-open confirmation window - the exact promotion this
            // gate exists to prevent, and the only reading dangerous enough to re-verify.
            // Re-read the job details and discard the observation unless the job is still
            // RUNNING on the same anchors.
            if (pendingRecords == 0 && (!reportingSources.isEmpty() || !silentSources.isEmpty())) {
                var recheck = fetchJobDetails(clusterClient, flinkJobId);
                var recheckStartTimes = new HashMap<JobVertexID, Long>();
                var recheckStates = new HashMap<JobVertexID, ExecutionState>();
                recheck.getJobVertexInfos()
                        .forEach(
                                v -> {
                                    recheckStartTimes.put(v.getJobVertexID(), v.getStartTime());
                                    recheckStates.put(v.getJobVertexID(), v.getExecutionState());
                                });
                boolean unchanged =
                        recheck.getJobStatus() == JobStatus.RUNNING
                                && recheck.getTimestamps().getOrDefault(JobStatus.RUNNING, 0L)
                                        == jobRunningTimestamp;
                for (var vertexId : sourceVertices) {
                    unchanged &=
                            recheckStates.get(vertexId) == ExecutionState.RUNNING
                                    && vertexStartTimes
                                            .get(vertexId)
                                            .equals(recheckStartTimes.get(vertexId));
                }
                if (!unchanged) {
                    LOG.debug(
                            "Job {} restarted while its backlog was read, zero reading discarded",
                            jobId);
                    return SourceBacklogSnapshot.unobservable();
                }
            }

            // No source reporting at all is not a drained job, it is a job whose backlog could
            // not be observed. That is what a query for the un-prefixed metric name used to look
            // like, and it let a cutover through while the backlog was still growing.
            var backlog =
                    reportingSources.isEmpty()
                            ? OptionalLong.empty()
                            : OptionalLong.of(pendingRecords);
            return new SourceBacklogSnapshot(
                    backlog,
                    runningSources,
                    reportingSources,
                    jobRunningTimestamp,
                    sourcesEpoch,
                    sourceNames,
                    silentSources);
        }
    }

    /**
     * A vertex name is the whole chained operator name ("Source: packets -> Filter -> ..."); for
     * the cutover audit log only its head identifies the source, bounded so one exotic name cannot
     * flood the line.
     */
    private static String shortVertexName(String name) {
        if (name == null) {
            return "?";
        }
        int arrow = name.indexOf(" -> ");
        String head = arrow > 0 ? name.substring(0, arrow) : name;
        return head.length() > 60 ? head.substring(0, 57) + "..." : head;
    }

    private JobDetailsInfo fetchJobDetails(
            RestClusterClient<String> clusterClient, JobID flinkJobId) throws Exception {
        var detailsParameters = new JobMessageParameters();
        detailsParameters.jobPathParameter.resolve(flinkJobId);
        return clusterClient
                .sendRequest(
                        JobDetailsHeaders.getInstance(),
                        detailsParameters,
                        EmptyRequestBody.getInstance())
                .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
    }

    private AggregatedMetricsResponseBody queryVertexMetrics(
            RestClusterClient<String> clusterClient,
            JobID jobId,
            JobVertexID vertexId,
            @Nullable List<String> metricNames)
            throws Exception {
        var parameters = new AggregatedSubtaskMetricsParameters();
        var pathIt = parameters.getPathParameters().iterator();
        ((JobIDPathParameter) pathIt.next()).resolve(jobId);
        ((JobVertexIdPathParameter) pathIt.next()).resolve(vertexId);
        if (metricNames != null) {
            parameters
                    .getQueryParameters()
                    .iterator()
                    .next()
                    .resolveFromString(String.join(",", metricNames));
        }
        return clusterClient
                .sendRequest(
                        AggregatedSubtaskMetricsHeaders.getInstance(),
                        parameters,
                        EmptyRequestBody.getInstance())
                .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
    }

    @Override
    public Map<String, String> getMetrics(
            Configuration conf, String jobId, List<String> metricNames) throws Exception {
        try (var clusterClient = getClusterClient(conf)) {
            var jobMetricsMessageParameters =
                    JobMetricsHeaders.getInstance().getUnresolvedMessageParameters();
            jobMetricsMessageParameters.jobPathParameter.resolve(JobID.fromHexString(jobId));
            jobMetricsMessageParameters.metricsFilterParameter.resolve(metricNames);
            var responseBody =
                    clusterClient
                            .sendRequest(
                                    JobMetricsHeaders.getInstance(),
                                    jobMetricsMessageParameters,
                                    EmptyRequestBody.getInstance())
                            .get(
                                    operatorConfig.getFlinkClientTimeout().toSeconds(),
                                    TimeUnit.SECONDS);
            return responseBody.getMetrics().stream()
                    .map(metric -> Tuple2.of(metric.getId(), metric.getValue()))
                    .collect(Collectors.toMap((t) -> t.f0, (t) -> t.f1));
        }
    }

    private TaskManagersInfo getTaskManagersInfo(Configuration conf) throws Exception {
        try (var clusterClient = getClusterClient(conf)) {
            return clusterClient
                    .sendRequest(
                            TaskManagersHeaders.getInstance(),
                            EmptyMessageParameters.getInstance(),
                            EmptyRequestBody.getInstance())
                    .get(operatorConfig.getFlinkClientTimeout().toSeconds(), TimeUnit.SECONDS);
        }
    }

    @Override
    public final void deleteClusterDeployment(
            ObjectMeta meta,
            FlinkDeploymentStatus status,
            Configuration conf,
            boolean deleteHaData) {

        var namespace = meta.getNamespace();
        var clusterId = meta.getName();

        var deletionPropagation = operatorConfig.getDeletionPropagation();
        LOG.info("Deleting cluster with {} propagation", deletionPropagation);
        deleteClusterInternal(namespace, clusterId, conf, deletionPropagation);
        if (deleteHaData) {
            deleteHAData(namespace, clusterId, conf);
        } else {
            LOG.info("Keeping HA metadata for last-state restore");
        }
        updateStatusAfterClusterDeletion(status);
    }

    /**
     * Delete Flink kubernetes cluster by deleting the kubernetes resources directly.
     *
     * @param namespace Namespace
     * @param clusterId ClusterId
     * @param conf Configuration of the Flink application
     * @param deletionPropagation Resource deletion propagation policy
     */
    protected abstract void deleteClusterInternal(
            String namespace,
            String clusterId,
            Configuration conf,
            DeletionPropagation deletionPropagation);

    protected void deleteHAData(String namespace, String clusterId, Configuration conf) {
        if (FlinkUtils.isKubernetesHAActivated(conf)) {
            LOG.info("Deleting Kubernetes HA metadata");
            FlinkUtils.deleteKubernetesHAMetadata(clusterId, namespace, kubernetesClient);
        } else if (FlinkUtils.isZookeeperHAActivated(conf)) {
            LOG.info("Deleting Zookeeper HA metadata");
            FlinkUtils.deleteZookeeperHAMetadata(conf);
        }
    }

    protected void updateStatusAfterClusterDeletion(FlinkDeploymentStatus status) {
        status.setJobManagerDeploymentStatus(JobManagerDeploymentStatus.MISSING);
        var currentJobState = status.getJobStatus().getState();
        if (currentJobState == null || !currentJobState.isGloballyTerminalState()) {
            status.getJobStatus().setState(JobStatus.FINISHED);
        }
    }

    private static Configuration getOperatorRestConfig(Configuration origConfig)
            throws IOException {
        Configuration conf = new Configuration(origConfig);
        EnvUtils.get(EnvUtils.ENV_OPERATOR_TRUSTSTORE_PATH)
                .ifPresent(
                        path -> {
                            if (Files.notExists(Paths.get(path))) {
                                return;
                            }
                            conf.set(
                                    SecurityOptions.SSL_REST_TRUSTSTORE,
                                    EnvUtils.getRequired(EnvUtils.ENV_OPERATOR_TRUSTSTORE_PATH));
                            conf.set(
                                    SecurityOptions.SSL_REST_TRUSTSTORE_PASSWORD,
                                    EnvUtils.getRequired(EnvUtils.ENV_OPERATOR_KEYSTORE_PASSWORD));
                            if (SecurityOptions.isRestSSLAuthenticationEnabled(conf)
                                    && EnvUtils.get(EnvUtils.ENV_OPERATOR_KEYSTORE_PATH)
                                            .isPresent()) {
                                conf.set(
                                        SecurityOptions.SSL_REST_KEYSTORE,
                                        EnvUtils.getRequired(EnvUtils.ENV_OPERATOR_KEYSTORE_PATH));
                                conf.set(
                                        SecurityOptions.SSL_REST_KEYSTORE_PASSWORD,
                                        EnvUtils.getRequired(
                                                EnvUtils.ENV_OPERATOR_KEYSTORE_PASSWORD));
                                conf.set(
                                        SecurityOptions.SSL_REST_KEY_PASSWORD,
                                        EnvUtils.getRequired(
                                                EnvUtils.ENV_OPERATOR_KEYSTORE_PASSWORD));
                            } else {
                                conf.removeConfig(SecurityOptions.SSL_REST_KEYSTORE);
                                conf.removeConfig(SecurityOptions.SSL_REST_KEYSTORE_PASSWORD);
                            }
                            conf.removeConfig(SecurityOptions.SSL_TRUSTSTORE);
                            conf.removeConfig(SecurityOptions.SSL_TRUSTSTORE_PASSWORD);
                            conf.removeConfig(SecurityOptions.SSL_KEYSTORE);
                            conf.removeConfig(SecurityOptions.SSL_KEYSTORE_PASSWORD);
                        });
        return conf;
    }

    @VisibleForTesting
    protected void forceDeleteStuckPods(Map<String, String> labels, Deployment deployment) {
        var now = Instant.now();
        var stuckPods =
                kubernetesClient
                        .pods()
                        .inNamespace(deployment.getMetadata().getNamespace())
                        .withLabels(labels)
                        .list()
                        .getItems()
                        .stream()
                        .filter(pod -> isPastDeletionDeadline(pod, now))
                        .collect(Collectors.toList());
        stuckPods.forEach(pod -> kubernetesClient.resource(pod).withGracePeriod(0).delete());

        if (!stuckPods.isEmpty()) {
            EventUtils.createOrUpdateEventWithInterval(
                    kubernetesClient,
                    deployment,
                    EventRecorder.Type.Warning,
                    FORCE_DELETED_EVENT_KEY,
                    String.format(
                            "Force deleted %d pod(s) that did not terminate in time "
                                    + "(likely their node became unreachable), blocking cluster resource cleanup.",
                            stuckPods.size()),
                    EventRecorder.Component.Operator,
                    event -> {},
                    FORCE_DELETED_EVENT_KEY,
                    null);
        }
    }

    // The deletion timestamp of a pod already includes its termination grace period
    private static boolean isPastDeletionDeadline(Pod pod, Instant now) {
        var deletionTimestamp = pod.getMetadata().getDeletionTimestamp();
        return deletionTimestamp != null && now.isAfter(Instant.parse(deletionTimestamp));
    }

    protected Duration deleteDeploymentBlockingWithForceDelete(
            String name,
            Resource<Deployment> deployment,
            DeletionPropagation propagation,
            Duration timeout,
            Map<String, String> podLabels,
            Configuration conf) {
        if (!conf.get(
                KubernetesOperatorConfigOptions
                        .OPERATOR_RESOURCE_CLEANUP_FORCE_DELETE_STUCK_PODS)) {
            return deleteDeploymentBlocking(name, deployment, propagation, timeout);
        }

        // Give the pods half of the timeout to terminate on their own, then force delete the ones
        // that are stuck and wait for the rest of the timeout
        var firstWait = timeout.dividedBy(2);
        var remaining = timeout.minus(firstWait);

        try {
            return remaining.plus(
                    deleteDeploymentBlocking(name, deployment, propagation, firstWait));
        } catch (KubernetesClientTimeoutException timeoutException) {
            var current = deployment.get();
            if (current != null) {
                forceDeleteStuckPods(podLabels, current);
            }
            return deleteDeploymentBlocking(name, deployment, propagation, remaining);
        }
    }

    /**
     * Generic blocking delete operation implementation for triggering and waiting for removal of
     * the selected resources. By returning the remaining timeout we allow chaining multiple delete
     * operations under a single timeout setting easily.
     *
     * @param operation Name of the operation for logging
     * @param delete Call that should trigger the async deletion and return the resource to be
     *     watched
     * @param timeout Timeout for the operation
     * @return Remaining timeout after deletion.
     */
    @SneakyThrows
    protected static Duration deleteBlocking(
            String operation, Callable<Waitable> delete, Duration timeout) {
        LOG.info("{} with {} seconds timeout...", operation, timeout.toSeconds());
        long start = System.currentTimeMillis();

        Waitable deleted = null;
        try {
            deleted = delete.call();
        } catch (KubernetesClientException kce) {
            // During the deletion we need to throw other types of errors
            if (kce.getCode() != HttpURLConnection.HTTP_NOT_FOUND) {
                throw kce;
            }
        }

        if (deleted != null) {
            try {
                deleted.waitUntilCondition(
                        Objects::isNull, timeout.toMillis(), TimeUnit.MILLISECONDS);
                LOG.info("Completed {}", operation);
            } catch (KubernetesClientTimeoutException e) {
                // Rethrow timeouts before the broader catch swallows it
                throw e;
            } catch (KubernetesClientException kce) {
                // We completely ignore not found errors and simply log others
                if (kce.getCode() != HttpURLConnection.HTTP_NOT_FOUND) {
                    LOG.warn("Error while " + operation, kce);
                }
            }
        }

        long elapsedMillis = System.currentTimeMillis() - start;
        return Duration.ofMillis(Math.max(0, timeout.toMillis() - elapsedMillis));
    }
}
