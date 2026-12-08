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

package org.apache.flink.kubernetes.operator.bluegreen.client;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.kubernetes.operator.api.bluegreen.BlueGreenDeploymentType;
import org.apache.flink.kubernetes.operator.api.bluegreen.GateContext;
import org.apache.flink.kubernetes.operator.api.bluegreen.GateContextOptions;
import org.apache.flink.kubernetes.operator.api.bluegreen.GateKubernetesService;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.util.Preconditions;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.client.informers.ResourceEventHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.operator.api.bluegreen.GateContextOptions.TRANSITION_STAGE;
import static org.apache.flink.kubernetes.operator.api.bluegreen.TransitionStage.CLEAR_TO_TEARDOWN;
import static org.apache.flink.kubernetes.operator.api.bluegreen.TransitionStage.TRANSITIONING;

/**
 * Base class of the gates. A gate follows the Blue/Green ConfigMap and performs its subtask's
 * writes to it. It is not a Flink function itself: the function holding it opens it with its
 * runtime context and asks it about every record, see {@link WatermarkGate}.
 */
abstract class Gate implements Serializable {
    private static final Logger logger = LoggerFactory.getLogger(Gate.class);

    protected final BlueGreenDeploymentType blueGreenDeploymentType;

    // How long (ms) to wait after a write condition is first detected before writing to the
    // ConfigMap. This window gives other subtasks a chance to observe the write via the informer,
    // reducing duplicate K8s API calls.
    private static final long WRITE_DEDUP_DELAY_MS = 500L;
    // Each subtask adds a random share of this to its wait, so that the subtasks noticing a write
    // condition together do not all read the ConfigMap at once: the first write usually reaches
    // the others through the informer before they look.
    private static final long WRITE_JITTER_MS = 2000L;

    // Chosen per subtask in open(); the gate object itself is shared by all subtasks.
    private long writeDelayMs = WRITE_DEDUP_DELAY_MS;

    // Processing time (ms) when a pending write was first requested; -1 means no write pending.
    private long pendingWriteSince = -1L;
    // Set by notifyClearToTeardown() so that maybePerformPendingWrite() performs the teardown
    // write even if the pending write was originally scheduled for a different operation.
    private boolean pendingClearToTeardown = false;

    private GateKubernetesService gateKubernetesService;
    protected GateContext baseContext;
    private String namespace;
    private String configMapName;
    private int subtaskIndex;

    protected abstract void onContextUpdate(GateContext baseContext, Map<String, String> data);

    /**
     * Reads from the job's configuration, {@code env.getConfiguration()}, what the operator sets on
     * the deployments of a FlinkBlueGreenDeployment in the ADVANCED transition mode: the
     * deployment's color (BLUE or GREEN), its namespace and the name of the ConfigMap the gates
     * coordinate through. They stay the same for the deployment's lifetime: whether its gate is the
     * active or the standby one is read from the ConfigMap as it changes.
     */
    Gate(ReadableConfig jobConfiguration) {
        this.blueGreenDeploymentType =
                BlueGreenDeploymentType.valueOf(
                        requireConfigKey(jobConfiguration, "bluegreen.active-deployment-type"));
        Preconditions.checkArgument(
                blueGreenDeploymentType == BlueGreenDeploymentType.BLUE
                        || blueGreenDeploymentType == BlueGreenDeploymentType.GREEN,
                "Invalid deployment type: " + blueGreenDeploymentType);
        this.namespace = requireConfigKey(jobConfiguration, "kubernetes.namespace");
        this.configMapName = requireConfigKey(jobConfiguration, "bluegreen.configmap.name");
    }

    private static String requireConfigKey(ReadableConfig config, String key) {
        return config.getOptional(ConfigOptions.key(key).stringType().noDefaultValue())
                .orElseThrow(
                        () ->
                                new IllegalArgumentException(
                                        "The Blue/Green gate requires config key '"
                                                + key
                                                + "' to be set. The operator sets it on the"
                                                + " deployments of a FlinkBlueGreenDeployment in"
                                                + " the ADVANCED transition mode: pass the job's"
                                                + " configuration, env.getConfiguration()."));
    }

    /**
     * Opens the gate in a subtask: reads the ConfigMap, and follows it from then on. Call it from
     * the open method of the function holding the gate.
     */
    public void open(RuntimeContext runtimeContext) throws Exception {
        // Via getTaskInfo() rather than RuntimeContext.getIndexOfThisSubtask() directly, which
        // Flink 2.x removed from RuntimeContext (present on TaskInfo in both 1.x and 2.x).
        subtaskIndex = runtimeContext.getTaskInfo().getIndexOfThisSubtask();
        writeDelayMs = WRITE_DEDUP_DELAY_MS + ThreadLocalRandom.current().nextLong(WRITE_JITTER_MS);
        setKubernetesEnvironment();
        processConfigMap(gateKubernetesService.parseConfigMap());
    }

    /** Closes the gate. Call it from the close method of the function holding the gate. */
    public void close() {
        if (gateKubernetesService != null) {
            gateKubernetesService.getKubernetesClient().close();
        }
    }

    /**
     * Records the current processing time as the start of a pending write window. No-op if a write
     * is already pending. The actual write is performed by {@link #maybePerformPendingWrite} on the
     * next element processed after the dedup delay has elapsed.
     */
    protected final void scheduleWrite(TimerService timerService) {
        if (pendingWriteSince < 0) {
            pendingWriteSince = timerService.currentProcessingTime();
        }
    }

    protected abstract boolean shouldEmitActive(Long timestamp, TimerService timerService)
            throws IllegalAccessException;

    protected abstract boolean shouldEmitStandby(Long timestamp, TimerService timerService)
            throws IllegalAccessException;

    /**
     * Whether this subtask writes a record. Call it for every record that reaches the gate.
     *
     * @param timestamp the record's event time in epoch milliseconds, the time the job's watermark
     *     is built from
     * @param timerService the timer service of the function holding the gate, for the current
     *     watermark and processing time
     */
    public final boolean shouldEmit(Long timestamp, TimerService timerService) throws Exception {
        if (baseContext == null) {
            // open() reads the ConfigMap: a function holding the gate must call it first
            throw new IllegalStateException(
                    "The Blue/Green gate is not open: call gate.open(getRuntimeContext()) in the"
                            + " open method of the function holding it.");
        }
        maybePerformPendingWrite(timerService);
        switch (baseContext.getOutputMode()) {
            case ACTIVE:
                return shouldEmitActive(timestamp, timerService);
            case STANDBY:
                return shouldEmitStandby(timestamp, timerService);
            default:
                String error = "Invalid OutputMode caught";
                logger.error(error);
                throw new IllegalStateException(error);
        }
    }

    private void maybePerformPendingWrite(TimerService timerService) throws Exception {
        if (pendingWriteSince < 0) {
            return;
        }
        long now = timerService.currentProcessingTime();
        if (now - pendingWriteSince < writeDelayMs) {
            return;
        }
        pendingWriteSince = -1L;
        boolean handled = handleScheduledWrite(timerService);
        if (!handled && pendingClearToTeardown) {
            pendingClearToTeardown = false;
            if (baseContext.getGateStage() != CLEAR_TO_TEARDOWN) {
                // Only from TRANSITIONING: a late write must not undo an abort or a new transition
                var stage =
                        gateKubernetesService.compareAndSet(
                                baseContext.getActiveBlueGreenDeploymentType(),
                                TRANSITION_STAGE.getLabel(),
                                TRANSITIONING.toString(),
                                Map.of(TRANSITION_STAGE.getLabel(), CLEAR_TO_TEARDOWN.toString()));
                logInfo("Transition stage is " + stage.orElse("unset"));
            } else {
                logDebug(CLEAR_TO_TEARDOWN + " already set, skipping");
            }
        }
    }

    private void setKubernetesEnvironment() {
        this.gateKubernetesService = new GateKubernetesService(namespace, configMapName);

        var resourceEventHandler =
                new ResourceEventHandler<ConfigMap>() {
                    @Override
                    public void onAdd(ConfigMap obj) {
                        // The informer's first listing, of the ConfigMap open() has already read
                        logDebug("ConfigMap listed: " + obj.getData());
                    }

                    @Override
                    public void onUpdate(ConfigMap oldObj, ConfigMap newObj) {
                        if (!oldObj.equals(newObj)) {
                            var oldState = oldObj.getData().get(TRANSITION_STAGE.getLabel());
                            var newState = newObj.getData().get(TRANSITION_STAGE.getLabel());

                            logDebug(
                                    "ConfigMap updated, transition stage "
                                            + oldState
                                            + " to "
                                            + newState);

                            processConfigMap(newObj);
                        }
                    }

                    @Override
                    public void onDelete(ConfigMap obj, boolean deletedFinalStateUnknown) {
                        logger.warn(
                                "ConfigMap deleted: "
                                        + obj
                                        + ", final state unknown: "
                                        + deletedFinalStateUnknown);
                    }
                };

        gateKubernetesService.setInformers(resourceEventHandler);
        logInfo("Watching the ConfigMap " + configMapName);
    }

    private void processConfigMap(ConfigMap configMap) {
        this.baseContext = GateContext.create(configMap.getData(), blueGreenDeploymentType);

        // Filtering the "custom" entries only
        var baseKeys =
                Arrays.stream(GateContextOptions.values())
                        .map(GateContextOptions::getLabel)
                        .collect(Collectors.toSet());
        var allConfigMapKeys = new HashSet<>(configMap.getData().keySet());
        // Set difference:
        allConfigMapKeys.removeAll(baseKeys);

        var filteredData =
                configMap.getData().entrySet().stream()
                        .filter(kvp -> allConfigMapKeys.contains(kvp.getKey()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        onContextUpdate(baseContext, filteredData);
    }

    protected final void notifyClearToTeardown(TimerService timerService) {
        pendingClearToTeardown = true;
        scheduleWrite(timerService);
    }

    /**
     * Hook for subclasses to handle watermark-specific ConfigMap writes when the dedup window
     * elapses. Returns {@code true} if the write was handled (base-class CLEAR_TO_TEARDOWN logic is
     * skipped), {@code false} to fall through.
     */
    protected boolean handleScheduledWrite(TimerService timerService) throws Exception {
        return false;
    }

    /**
     * Writes custom (strategy) entries only while {@code key} still holds {@code expected} ({@code
     * null}: absent) in this transition's ConfigMap, and returns the value {@code key} holds
     * afterwards. See {@link GateKubernetesService#compareAndSet}.
     */
    protected final Optional<String> compareAndSetCustomEntries(
            String key, String expected, Map<String, String> customEntries)
            throws IllegalAccessException {
        // Validating only "custom" entries/keys can be updated
        var keysToUpdate = customEntries.keySet();
        var baseContextKeys =
                Arrays.stream(GateContextOptions.values())
                        .map(GateContextOptions::getLabel)
                        .collect(Collectors.toCollection(HashSet::new));
        // Set intersection:
        baseContextKeys.retainAll(keysToUpdate);

        if (!baseContextKeys.isEmpty()) {
            var error = "Attempted to update read-only base keys" + baseContextKeys;
            logger.error(error);
            throw new IllegalAccessException(error);
        }
        logDebug("Writing custom entries " + customEntries + " if " + key + " is " + expected);
        return gateKubernetesService.compareAndSet(
                baseContext.getActiveBlueGreenDeploymentType(), key, expected, customEntries);
    }

    /** Logs a change in this subtask's state. Never called for every record. */
    protected void logInfo(String message) {
        logger.info(subtaskPrefix() + message);
    }

    protected void logDebug(String message) {
        if (logger.isDebugEnabled()) {
            logger.debug(subtaskPrefix() + message);
        }
    }

    private String subtaskPrefix() {
        return "[BlueGreen Gate-" + subtaskIndex + "]:";
    }
}
