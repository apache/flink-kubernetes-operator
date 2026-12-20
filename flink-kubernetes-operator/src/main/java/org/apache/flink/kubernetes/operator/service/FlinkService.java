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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.spec.FlinkSessionJobSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.Savepoint;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.observer.CheckpointFetchResult;
import org.apache.flink.kubernetes.operator.observer.CheckpointStatsResult;
import org.apache.flink.kubernetes.operator.observer.SavepointFetchResult;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.rest.messages.JobExceptionsInfoWithHistory;

import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.client.KubernetesClient;
import lombok.AllArgsConstructor;
import lombok.Getter;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** Service for submitting and interacting with Flink clusters and jobs. */
public interface FlinkService {

    KubernetesClient getKubernetesClient();

    void submitApplicationCluster(JobSpec jobSpec, Configuration conf, boolean requireHaMetadata)
            throws Exception;

    boolean isHaMetadataAvailable(Configuration conf);

    boolean atLeastOneCheckpoint(Configuration conf);

    void submitSessionCluster(Configuration conf) throws Exception;

    JobID submitJobToSessionCluster(
            ObjectMeta meta,
            FlinkSessionJobSpec spec,
            JobID jobID,
            Configuration conf,
            @Nullable String savepoint)
            throws Exception;

    boolean isJobManagerPortReady(Configuration config);

    Optional<JobStatusMessage> getJobStatus(Configuration conf, JobID jobId) throws Exception;

    JobResult requestJobResult(Configuration conf, JobID jobID) throws Exception;

    CancelResult cancelJob(FlinkDeployment deployment, SuspendMode suspendMode, Configuration conf)
            throws Exception;

    void deleteClusterDeployment(
            ObjectMeta meta,
            FlinkDeploymentStatus status,
            Configuration conf,
            boolean deleteHaData);

    CancelResult cancelSessionJob(
            FlinkSessionJob sessionJob, SuspendMode suspendMode, Configuration conf)
            throws Exception;

    String triggerSavepoint(
            String jobId,
            org.apache.flink.core.execution.SavepointFormatType savepointFormatType,
            String savepointDirectory,
            Configuration conf)
            throws Exception;

    String triggerCheckpoint(
            String jobId,
            org.apache.flink.core.execution.CheckpointType checkpointType,
            Configuration conf)
            throws Exception;

    Optional<Savepoint> getLastCheckpoint(JobID jobId, Configuration conf);

    SavepointFetchResult fetchSavepointInfo(String triggerId, String jobId, Configuration conf);

    CheckpointFetchResult fetchCheckpointInfo(String triggerId, String jobId, Configuration conf);

    CheckpointStatsResult fetchCheckpointStats(String jobId, Long checkpointId, Configuration conf);

    Tuple2<
                    Optional<CheckpointHistoryWrapper.CompletedCheckpointInfo>,
                    Optional<CheckpointHistoryWrapper.PendingCheckpointInfo>>
            getCheckpointInfo(JobID jobId, Configuration conf) throws Exception;

    void disposeSavepoint(String savepointPath, Configuration conf) throws Exception;

    Map<String, String> getClusterInfo(Configuration conf) throws Exception;

    int getTaskManagerReplicas(Configuration conf) throws Exception;

    Optional<Long> getStateSize(Configuration conf, JobID jobId) throws Exception;

    PodList getJmPodList(FlinkDeployment deployment, Configuration conf);

    boolean scale(FlinkResourceContext<?> resourceContext, Configuration deployConfig)
            throws Exception;

    /**
     * Reads the job's source backlog: the {@code pendingRecords} metric summed over its running
     * sources, together with the identity of the observation - which sources reported, and which
     * incarnation of the job produced the reading.
     *
     * <p>A source that does not expose the metric contributes nothing, matching how the autoscaler
     * reads it: sources initialise it lazily on their first record (FLIP-33 marks the metric
     * optional), so an idle source never exposes it. Finished sources are skipped - a bounded
     * source that completed cannot hold a backlog.
     *
     * <p>{@code pendingRecords} is empty only when no source reports the metric at all, which means
     * the backlog could not be observed rather than that it is drained. The incarnation fields let
     * callers detect that a reading belongs to a different execution of the job than the previous
     * one: {@code jobRunningTimestamp} is the last time the job entered RUNNING and {@code
     * sourcesEpoch} advances whenever a running source vertex was (re)started, both taken from the
     * same job-details response as the backlog itself.
     *
     * @param conf the configuration to use for the REST client
     * @param jobId the job to query
     * @return the backlog observation
     * @throws Exception in case of REST failures
     */
    SourceBacklogSnapshot getSourcePendingRecords(Configuration conf, String jobId)
            throws Exception;

    /** One observation of a job's source backlog, tied to the job incarnation that produced it. */
    @AllArgsConstructor
    @Getter
    class SourceBacklogSnapshot {
        private final OptionalLong pendingRecords;
        private final int runningSources;
        private final Set<JobVertexID> reportingSources;
        private final long jobRunningTimestamp;
        private final long sourcesEpoch;
        // Human-readable names of the running source vertices, for the audit log only -
        // identity comparisons stay on the vertex ids above.
        private final Map<JobVertexID, String> sourceNames;
        // Running sources that do not expose pendingRecords, with the shortest time any of their
        // subtasks has gone without emitting a record (sourceIdleTime, in milliseconds). Empty
        // when the source exposes no idleness either, so nothing at all is known about it.
        private final Map<JobVertexID, OptionalLong> silentSources;

        public SourceBacklogSnapshot(
                OptionalLong pendingRecords,
                int runningSources,
                Set<JobVertexID> reportingSources,
                long jobRunningTimestamp,
                long sourcesEpoch,
                Map<JobVertexID, String> sourceNames) {
            this(
                    pendingRecords,
                    runningSources,
                    reportingSources,
                    jobRunningTimestamp,
                    sourcesEpoch,
                    sourceNames,
                    Map.of());
        }

        /**
         * A reading taken while the job was not stably RUNNING - during a restart, or when the
         * anchors moved between the topology and metric reads. It carries no anchor, so the gate
         * holds on it and restarts its confirmation window.
         */
        public static SourceBacklogSnapshot unobservable() {
            return new SourceBacklogSnapshot(OptionalLong.empty(), 0, Set.of(), 0L, 0L, Map.of());
        }
    }

    Map<String, String> getMetrics(Configuration conf, String jobId, List<String> metricNames)
            throws Exception;

    RestClusterClient<String> getClusterClient(Configuration conf) throws Exception;

    JobExceptionsInfoWithHistory getJobExceptions(
            AbstractFlinkResource resource,
            JobID jobId,
            int maxExceptions,
            MemorySize maxResponseSize,
            Configuration observeConfig)
            throws Exception;

    /** Result of a cancel operation. */
    @AllArgsConstructor
    class CancelResult {
        @Getter boolean pending;
        String savepointPath;

        public static CancelResult completed(String path) {
            return new CancelResult(false, path);
        }

        public static CancelResult pending() {
            return new CancelResult(true, null);
        }

        public Optional<String> getSavepointPath() {
            return Optional.ofNullable(savepointPath);
        }
    }
}
