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

package org.apache.flink.kubernetes.operator.observer;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.utils.DateTimeUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.FlinkStateSnapshot;
import org.apache.flink.kubernetes.operator.api.status.Checkpoint;
import org.apache.flink.kubernetes.operator.api.status.CheckpointInfo;
import org.apache.flink.kubernetes.operator.api.status.CommonStatus;
import org.apache.flink.kubernetes.operator.api.status.FlinkStateSnapshotStatus;
import org.apache.flink.kubernetes.operator.api.status.Savepoint;
import org.apache.flink.kubernetes.operator.api.status.SnapshotTriggerType;
import org.apache.flink.kubernetes.operator.config.FlinkOperatorConfiguration;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.reconciler.SnapshotType;
import org.apache.flink.kubernetes.operator.reconciler.deployment.AbstractJobReconciler;
import org.apache.flink.kubernetes.operator.utils.ConfigOptionUtils;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.FlinkStateSnapshotUtils;
import org.apache.flink.kubernetes.operator.utils.SnapshotUtils;
import org.apache.flink.runtime.state.memory.NonPersistentMetadataCheckpointStorageLocation;
import org.apache.flink.util.CollectionUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.apache.flink.configuration.CheckpointingOptions.MAX_RETAINED_CHECKPOINTS;
import static org.apache.flink.kubernetes.operator.api.status.FlinkStateSnapshotStatus.State.ABANDONED;
import static org.apache.flink.kubernetes.operator.api.status.FlinkStateSnapshotStatus.State.COMPLETED;
import static org.apache.flink.kubernetes.operator.api.status.FlinkStateSnapshotStatus.State.FAILED;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_SAVEPOINT_CLEANUP_ENABLED;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_SAVEPOINT_HISTORY_MAX_AGE;
import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_SAVEPOINT_HISTORY_MAX_COUNT;
import static org.apache.flink.kubernetes.operator.reconciler.SnapshotType.CHECKPOINT;
import static org.apache.flink.kubernetes.operator.reconciler.SnapshotType.SAVEPOINT;
import static org.apache.flink.kubernetes.operator.utils.SnapshotUtils.isSnapshotTriggeringSupported;

/** An observer of savepoint progress. */
public class SnapshotObserver<
        CR extends AbstractFlinkResource<?, STATUS>, STATUS extends CommonStatus<?>> {

    private static final Logger LOG = LoggerFactory.getLogger(SnapshotObserver.class);
    public static final Function<FlinkStateSnapshot, Instant> EXTRACT_SNAPSHOT_TIME =
            s -> DateTimeUtils.parseKubernetes(s.getMetadata().getCreationTimestamp());
    private static final Set<SnapshotTriggerType> CLEAN_UP_SNAPSHOT_TRIGGER_TYPES =
            Set.of(SnapshotTriggerType.PERIODIC, SnapshotTriggerType.UPGRADE);
    private static final Set<FlinkStateSnapshotStatus.State> TERMINAL_SNAPSHOT_STATES =
            EnumSet.of(COMPLETED, FAILED, ABANDONED);
    private static final String CHECKPOINT_NOT_FOUND = "CheckpointNotFound";

    private final EventRecorder eventRecorder;

    public SnapshotObserver(EventRecorder eventRecorder) {
        this.eventRecorder = eventRecorder;
    }

    public void observeSavepointStatus(FlinkResourceContext<CR> ctx) {
        LOG.debug("Observing savepoint status");
        var resource = ctx.getResource();
        var jobStatus = resource.getStatus().getJobStatus();
        var jobId = jobStatus.getJobId();

        // If any manual or periodic savepoint is in progress, observe it
        if (SnapshotUtils.savepointInProgress(jobStatus)) {
            observeTriggeredSavepoint(ctx, jobId);
        }

        // If job is in globally terminal state, observe last savepoint
        if (ReconciliationUtils.isJobInTerminalState(resource.getStatus())) {
            observeLatestCheckpoint(ctx, jobId);
        }

        cleanupSavepointHistory(ctx);
    }

    public void observeCheckpointStatus(FlinkResourceContext<CR> ctx) {
        if (!isSnapshotTriggeringSupported(ctx.getObserveConfig())) {
            return;
        }
        var resource = ctx.getResource();
        var jobStatus = resource.getStatus().getJobStatus();
        var jobId = jobStatus.getJobId();

        // If any manual or periodic checkpoint is in progress, observe it
        if (SnapshotUtils.checkpointInProgress(jobStatus)) {
            observeTriggeredCheckpoint(ctx, jobId);
        }
    }

    private void observeTriggeredSavepoint(FlinkResourceContext<CR> ctx, String jobID) {
        var resource = (AbstractFlinkResource<?, ?>) ctx.getResource();

        var savepointInfo = resource.getStatus().getJobStatus().getSavepointInfo();

        LOG.debug("Observing in-progress savepoint");
        var savepointFetchResult =
                ctx.getFlinkService()
                        .fetchSavepointInfo(
                                savepointInfo.getTriggerId(), jobID, ctx.getObserveConfig());

        if (savepointFetchResult.isPending()) {
            LOG.info("Savepoint operation not finished yet...");
            return;
        }

        if (savepointFetchResult.getError() != null) {
            var err = savepointFetchResult.getError();
            Duration gracePeriod =
                    ctx.getObserveConfig()
                            .get(
                                    KubernetesOperatorConfigOptions
                                            .OPERATOR_SAVEPOINT_TRIGGER_GRACE_PERIOD);
            if (SnapshotUtils.gracePeriodEnded(gracePeriod, savepointInfo)) {
                LOG.error(
                        "Savepoint attempt failed after grace period. Won't be retried again: "
                                + err);
                ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                        savepointInfo.getTriggerType(),
                        (AbstractFlinkResource) resource,
                        SAVEPOINT);
            } else {
                LOG.warn("Savepoint failed within grace period, retrying: " + err);
            }
            eventRecorder.triggerEvent(
                    resource,
                    EventRecorder.Type.Warning,
                    EventRecorder.Reason.SavepointError,
                    EventRecorder.Component.Operator,
                    savepointInfo.formatErrorMessage(
                            resource.getSpec().getJob().getSavepointTriggerNonce()),
                    ctx.getKubernetesClient());
            savepointInfo.resetTrigger();
            return;
        }

        var savepoint =
                new Savepoint(
                        savepointInfo.getTriggerTimestamp(),
                        savepointFetchResult.getLocation(),
                        savepointInfo.getTriggerType(),
                        savepointInfo.getFormatType(),
                        SnapshotTriggerType.MANUAL == savepointInfo.getTriggerType()
                                ? resource.getSpec().getJob().getSavepointTriggerNonce()
                                : null);

        ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                savepointInfo.getTriggerType(), resource, SAVEPOINT);

        // In case of periodic and manual savepoint, we still use lastSavepoint
        savepointInfo.updateLastSavepoint(savepoint);

        // Restores prefer the upgrade savepoint over lastSavepoint, so it has to follow the newest
        // savepoint, otherwise a restore rolls the job back to the state of the last upgrade.
        // Without one restores already use lastSavepoint, and the last-state marker means the
        // latest state is only available in the HA metadata.
        var jobStatus = resource.getStatus().getJobStatus();
        var upgradeSavepointPath = jobStatus.getUpgradeSavepointPath();
        if (upgradeSavepointPath != null
                && !AbstractJobReconciler.LAST_STATE_DUMMY_SP_PATH.equals(upgradeSavepointPath)) {
            jobStatus.setUpgradeSavepointPath(savepoint.getLocation());
        }
    }

    private void observeTriggeredCheckpoint(FlinkResourceContext<CR> ctx, String jobID) {
        var resource = (AbstractFlinkResource<?, ?>) ctx.getResource();

        CheckpointInfo checkpointInfo = resource.getStatus().getJobStatus().getCheckpointInfo();

        LOG.info("Observing checkpoint status.");
        var checkpointFetchResult =
                ctx.getFlinkService()
                        .fetchCheckpointInfo(
                                checkpointInfo.getTriggerId(), jobID, ctx.getObserveConfig());

        if (checkpointFetchResult.isPending()) {
            LOG.info("Checkpoint operation not finished yet...");
            return;
        }

        if (checkpointFetchResult.getError() != null) {
            var err = checkpointFetchResult.getError();
            Duration gracePeriod =
                    ctx.getObserveConfig()
                            .get(
                                    KubernetesOperatorConfigOptions
                                            .OPERATOR_CHECKPOINT_TRIGGER_GRACE_PERIOD);
            if (SnapshotUtils.gracePeriodEnded(gracePeriod, checkpointInfo)) {
                LOG.error(
                        "Checkpoint attempt failed after grace period. Won't be retried again: "
                                + err);
                ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                        checkpointInfo.getTriggerType(),
                        (AbstractFlinkResource) resource,
                        CHECKPOINT);
            } else {
                LOG.warn("Checkpoint failed within grace period, retrying: " + err);
            }
            eventRecorder.triggerEvent(
                    resource,
                    EventRecorder.Type.Warning,
                    EventRecorder.Reason.CheckpointError,
                    EventRecorder.Component.Operator,
                    checkpointInfo.formatErrorMessage(
                            resource.getSpec().getJob().getCheckpointTriggerNonce()),
                    ctx.getKubernetesClient());
            checkpointInfo.resetTrigger();
            return;
        }

        var checkpoint =
                new Checkpoint(
                        checkpointInfo.getTriggerTimestamp(),
                        checkpointInfo.getTriggerType(),
                        checkpointInfo.getFormatType(),
                        SnapshotTriggerType.MANUAL == checkpointInfo.getTriggerType()
                                ? resource.getSpec().getJob().getCheckpointTriggerNonce()
                                : null);

        ReconciliationUtils.updateLastReconciledSnapshotTriggerNonce(
                checkpointInfo.getTriggerType(), resource, CHECKPOINT);
        checkpointInfo.updateLastCheckpoint(checkpoint);
    }

    /** Clean up and dispose savepoints according to the configured max size/age. */
    private void cleanupSavepointHistory(FlinkResourceContext<CR> ctx) {
        var snapshots = FlinkStateSnapshotUtils.getFlinkStateSnapshotsSupplier(ctx).get();

        cleanupSavepointHistoryLegacy(ctx, snapshots);

        if (CollectionUtil.isNullOrEmpty(snapshots)) {
            return;
        }
        if (ctx.getObserveConfig().get(OPERATOR_SAVEPOINT_CLEANUP_ENABLED)) {
            var savepointsToDelete =
                    getFlinkStateSnapshotsToCleanUp(
                            snapshots, ctx.getObserveConfig(), ctx.getOperatorConfig(), SAVEPOINT);
            var checkpointsToDelete =
                    getFlinkStateSnapshotsToCleanUp(
                            snapshots, ctx.getObserveConfig(), ctx.getOperatorConfig(), CHECKPOINT);
            Stream.concat(savepointsToDelete.stream(), checkpointsToDelete.stream())
                    .forEach(
                            snapshot ->
                                    ctx.getKubernetesClient()
                                            .resource(snapshot)
                                            .withTimeoutInMillis(0L)
                                            .delete());
        }
    }

    /**
     * Returns a list of FlinkStateSnapshot resources that should be cleaned up based on age/count
     * policies. The age policy applies to snapshots in any state, a snapshot that is still pending
     * or in progress after the maximum age is stale. The count policy only considers snapshots in a
     * terminal state, pending and in-progress ones neither count towards the maximum nor get
     * evicted by it. The newest completed snapshot is always retained.
     *
     * @param snapshots list of all snapshots
     * @param observeConfig observe config
     * @param operatorConfig operator config
     * @param snapshotType checkpoint or savepoint
     * @return set of FlinkStateSnapshot resources to delete
     */
    @VisibleForTesting
    Set<FlinkStateSnapshot> getFlinkStateSnapshotsToCleanUp(
            Collection<FlinkStateSnapshot> snapshots,
            Configuration observeConfig,
            FlinkOperatorConfiguration operatorConfig,
            SnapshotType snapshotType) {
        var candidates =
                snapshots.stream()
                        .filter(s -> !s.isMarkedForDeletion())
                        .filter(
                                s ->
                                        CLEAN_UP_SNAPSHOT_TRIGGER_TYPES.contains(
                                                FlinkStateSnapshotUtils.getSnapshotTriggerType(s)))
                        .filter(s -> s.getSpec().isSavepoint() == (snapshotType == SAVEPOINT))
                        .sorted(Comparator.comparing(EXTRACT_SNAPSHOT_TIME))
                        .toList();
        var result = new HashSet<FlinkStateSnapshot>();
        if (candidates.size() < 2) {
            return result;
        }

        // The newest completed snapshot is always retained, the newest one if none completed
        var retained =
                candidates.stream()
                        .filter(s -> COMPLETED.equals(stateOf(s)))
                        .reduce((older, newer) -> newer)
                        .orElse(candidates.get(candidates.size() - 1));

        // Age rule, any state
        var minTimestamp = getMinAgeForSnapshotType(observeConfig, operatorConfig, snapshotType);
        candidates.stream()
                .filter(s -> s != retained)
                .filter(s -> EXTRACT_SNAPSHOT_TIME.apply(s).toEpochMilli() < minTimestamp)
                .forEach(result::add);

        // Count rule, terminal states only, oldest first
        var terminal =
                candidates.stream()
                        .filter(s -> !result.contains(s))
                        .filter(s -> TERMINAL_SNAPSHOT_STATES.contains(stateOf(s)))
                        .toList();
        var maxCount = getMaxCountForSnapshotType(observeConfig, operatorConfig, snapshotType);
        terminal.stream()
                .filter(s -> s != retained)
                .limit(Math.max(0, terminal.size() - maxCount))
                .forEach(result::add);
        return result;
    }

    private static FlinkStateSnapshotStatus.State stateOf(FlinkStateSnapshot snapshot) {
        return snapshot.getStatus() == null ? null : snapshot.getStatus().getState();
    }

    /**
     * Cleans up the savepoint history of a Flink resource from the old, deprecated
     * savepoint-history. Secondary resources of FlinkStateSnapshot are used to determine count of
     * completed savepoints to be able to properly clean old savepoints based on the count policy.
     *
     * @param ctx flink resource context
     * @param allSecondarySnapshotResources all snapshot resources linked to this Flink resource
     */
    @VisibleForTesting
    void cleanupSavepointHistoryLegacy(
            FlinkResourceContext<CR> ctx, Set<FlinkStateSnapshot> allSecondarySnapshotResources) {
        var maxTms =
                getMinAgeForSnapshotType(
                        ctx.getObserveConfig(), ctx.getOperatorConfig(), SAVEPOINT);
        var maxCount =
                getMaxCountForSnapshotType(
                        ctx.getObserveConfig(), ctx.getOperatorConfig(), SAVEPOINT);

        var completedSavepointCrs =
                allSecondarySnapshotResources.stream()
                        .filter(
                                s ->
                                        s.getStatus() != null
                                                && COMPLETED.equals(s.getStatus().getState()))
                        .filter(s -> s.getSpec().isSavepoint())
                        .count();
        maxCount = Math.max(0, maxCount - completedSavepointCrs);

        var savepointHistory =
                ctx.getResource()
                        .getStatus()
                        .getJobStatus()
                        .getSavepointInfo()
                        .getSavepointHistory();

        var savepointCleanupEnabled =
                ctx.getObserveConfig().get(OPERATOR_SAVEPOINT_CLEANUP_ENABLED);

        // If we have a single new FlinkStateSnapshot CR, we can clean up the last entry.
        if (savepointHistory.isEmpty()
                || (savepointHistory.size() == 1 && completedSavepointCrs == 0)) {
            return;
        }
        var lastSavepoint = savepointHistory.get(savepointHistory.size() - 1);

        while (savepointHistory.size() > maxCount) {
            // Remove oldest entry only after successful dispose to avoid orphaning files.
            // Break on failure — entries are ordered oldest-first so we cannot skip this one
            // and remove a newer entry instead, as that would leave the oldest orphaned.
            var sp = savepointHistory.get(0);
            if (!savepointCleanupEnabled || disposeSavepointQuietly(ctx, sp.getLocation())) {
                savepointHistory.remove(0);
            } else {
                break;
            }
        }

        var it = savepointHistory.iterator();
        while (it.hasNext()) {
            var sp = it.next();
            if (sp == lastSavepoint && completedSavepointCrs == 0) {
                continue;
            }
            if (sp.getTimeStamp() < maxTms) {
                // Remove entry only after successful dispose to avoid orphaning files.
                // Each entry is independent here so we continue on failure rather than breaking.
                if (!savepointCleanupEnabled || disposeSavepointQuietly(ctx, sp.getLocation())) {
                    it.remove();
                }
            }
        }
    }

    private boolean disposeSavepointQuietly(FlinkResourceContext<CR> ctx, String path) {
        try {
            LOG.info("Disposing savepoint {}", path);
            ctx.getFlinkService().disposeSavepoint(path, ctx.getObserveConfig());
            return true;
        } catch (Exception e) {
            // savepoint dispose error should not affect the deployment
            LOG.error(
                    "Exception while disposing savepoint {}, will retry on next reconcile",
                    path,
                    e);
            return false;
        }
    }

    private long getMinAgeForSnapshotType(
            Configuration observeConfig,
            FlinkOperatorConfiguration operatorConfig,
            SnapshotType snapshotType) {
        switch (snapshotType) {
            case CHECKPOINT:
                return 0;
            case SAVEPOINT:
                var maxAge =
                        ConfigOptionUtils.getValueWithThreshold(
                                observeConfig,
                                OPERATOR_SAVEPOINT_HISTORY_MAX_AGE,
                                operatorConfig.getSavepointHistoryAgeThreshold());
                return System.currentTimeMillis() - maxAge.toMillis();
            default:
                throw new IllegalArgumentException(
                        String.format("Unknown snapshot type %s", snapshotType.name()));
        }
    }

    private long getMaxCountForSnapshotType(
            Configuration observeConfig,
            FlinkOperatorConfiguration operatorConfig,
            SnapshotType snapshotType) {
        switch (snapshotType) {
            case CHECKPOINT:
                return Math.max(1, observeConfig.get(MAX_RETAINED_CHECKPOINTS));
            case SAVEPOINT:
                return Math.max(
                        1,
                        ConfigOptionUtils.getValueWithThreshold(
                                observeConfig,
                                OPERATOR_SAVEPOINT_HISTORY_MAX_COUNT,
                                operatorConfig.getSavepointHistoryCountThreshold()));
            default:
                throw new IllegalArgumentException(
                        String.format("Unknown snapshot type %s", snapshotType.name()));
        }
    }

    private void observeLatestCheckpoint(FlinkResourceContext<CR> ctx, String jobId) {
        var resource = ctx.getResource();
        var status = resource.getStatus();
        var jobStatus = status.getJobStatus();

        ctx.getFlinkService()
                .getLastCheckpoint(JobID.fromHexString(jobId), ctx.getObserveConfig())
                .ifPresentOrElse(
                        snapshot -> {
                            // The pointer of an in-memory checkpoint is recorded as it is:
                            // SnapshotUtils.lastSavepointKnown treats it as unknown, so only a
                            // stateful restore is refused and other spec changes go through.
                            if (NonPersistentMetadataCheckpointStorageLocation.EXTERNAL_POINTER
                                    .equals(snapshot.getLocation())) {
                                eventRecorder.triggerEvent(
                                        resource,
                                        EventRecorder.Type.Warning,
                                        CHECKPOINT_NOT_FOUND,
                                        "Latest checkpoint is not externally addressable,"
                                                + " so the latest state of the job is unknown"
                                                + " and a stateful restore will be refused.",
                                        EventRecorder.Component.Job,
                                        CHECKPOINT_NOT_FOUND,
                                        ctx.getKubernetesClient());
                            }
                            jobStatus.setUpgradeSavepointPath(snapshot.getLocation());
                        },
                        () -> {
                            if (ReconciliationUtils.isJobCancelled(status)) {
                                // For cancelled jobs the observed savepoint is always definite,
                                // so if empty we know the job doesn't have any
                                // checkpoints/savepoints
                                jobStatus.setUpgradeSavepointPath(null);
                            }
                        });
    }
}
