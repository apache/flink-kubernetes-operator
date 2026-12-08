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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.kubernetes.operator.api.bluegreen.GateContext;
import org.apache.flink.kubernetes.operator.api.bluegreen.GateMetrics;
import org.apache.flink.kubernetes.operator.api.bluegreen.GateOutputMode;
import org.apache.flink.kubernetes.operator.api.bluegreen.TransitionStage;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.TimerService;

import java.util.Map;
import java.util.Objects;

/**
 * The gate of a job deployed by a FlinkBlueGreenDeployment in the ADVANCED transition mode, which
 * decides from each record's event time whether this deployment writes it. A function the job
 * already has can hold it, in front of the operator that writes the records:
 *
 * <pre>{@code
 * class Enrich extends ProcessFunction<Event, Event> {
 *     private final WatermarkGate gate;
 *
 *     Enrich(ReadableConfig jobConfiguration) {
 *         gate = WatermarkGate.create(jobConfiguration);
 *     }
 *
 *     public void open(OpenContext openContext) throws Exception {
 *         gate.open(getRuntimeContext());
 *     }
 *
 *     public void processElement(Event event, Context ctx, Collector<Event> out) throws Exception {
 *         if (gate.shouldEmit(ctx.timestamp(), ctx.timerService())) {
 *             out.collect(enrich(event));
 *         }
 *     }
 *
 *     public void close() throws Exception {
 *         gate.close();
 *     }
 * }
 *
 * events.process(new Enrich(env.getConfiguration())).sinkTo(sink);
 * }</pre>
 *
 * <p>{@link WatermarkGateProcessFunction} is such a function, for a job that places the gate on a
 * stream of its own.
 */
public class WatermarkGate extends Gate {

    // A standby subtask without a record for this long since it learned the toggle owes nothing to
    // the hand-over: there is nothing it could still emit before its watermark passes the toggle.
    @VisibleForTesting static final long IDLE_DONE_MS = 30_000L;

    private WatermarkGateContext currentWatermarkGateContext;

    // Hand-over progress, read by the HAND_OVER_DONE gauge from the metric reporter's thread
    private transient volatile boolean pastToggle;
    private transient volatile long toggleKnownSince = -1L;
    private transient volatile long lastRecordAt = -1L;

    // What this subtask does with its records, and for which toggle, as last logged
    private transient Decision decision;
    private transient Long decisionToggle;
    private transient boolean noWatermarkLogged;

    WatermarkGate(ReadableConfig jobConfiguration) {
        super(jobConfiguration);
    }

    /**
     * Creates the gate from the job's configuration, {@code env.getConfiguration()}, in which the
     * operator sets the deployment's color (BLUE or GREEN), its namespace and the name of the
     * ConfigMap the gates coordinate through. They stay the same for the deployment's lifetime:
     * whether its gate is the active or the standby one is read from the ConfigMap as it changes.
     */
    public static WatermarkGate create(ReadableConfig jobConfiguration) {
        return new WatermarkGate(jobConfiguration);
    }

    @Override
    public void open(RuntimeContext runtimeContext) throws Exception {
        // Deserialization does not run field initializers: set the progress before super.open()
        // reads the ConfigMap for the first time
        pastToggle = false;
        toggleKnownSince = -1L;
        lastRecordAt = -1L;
        decision = null;
        decisionToggle = null;
        noWatermarkLogged = false;
        super.open(runtimeContext);
        runtimeContext
                .getMetricGroup()
                .gauge(
                        GateMetrics.HAND_OVER_DONE,
                        (Gauge<Integer>) () -> isHandOverDone(System.currentTimeMillis()) ? 1 : 0);
    }

    /**
     * Whether this subtask, as the standby, has nothing left to emit for the hand-over: its
     * watermark has passed the toggle, or it has had no record for {@link #IDLE_DONE_MS} since it
     * learned the toggle. A subtask that receives no records never sees its watermark pass the
     * toggle, but it owes nothing either.
     */
    @VisibleForTesting
    boolean isHandOverDone(long now) {
        if (pastToggle) {
            return true;
        }
        long since = toggleKnownSince;
        return since >= 0 && now - Math.max(since, lastRecordAt) >= IDLE_DONE_MS;
    }

    @Override
    protected void onContextUpdate(GateContext baseContext, Map<String, String> data) {
        var fetchedWatermarkContext = WatermarkGateContext.create(baseContext, data);
        logDebug("Refreshing WatermarkGateContext with data: " + data);

        if (currentWatermarkGateContext == null) {
            logInfo("currentWatermarkGateContext INITIALIZED: " + fetchedWatermarkContext);
            currentWatermarkGateContext = fetchedWatermarkContext;
        } else if (!currentWatermarkGateContext.equals(fetchedWatermarkContext)) {
            logInfo("currentWatermarkGateContext UPDATED: " + fetchedWatermarkContext);
            currentWatermarkGateContext = fetchedWatermarkContext;
        }
        trackToggle(currentWatermarkGateContext.getWatermarkToggleValue());
    }

    /** A new transition starts without a toggle, which resets the hand-over progress. */
    private void trackToggle(Long toggle) {
        if (toggle == null) {
            pastToggle = false;
            toggleKnownSince = -1L;
        } else {
            noWatermarkLogged = false;
            if (toggleKnownSince < 0) {
                toggleKnownSince = System.currentTimeMillis();
            }
        }
    }

    @Override
    protected boolean shouldEmitActive(Long timestamp, TimerService timerService)
            throws IllegalAccessException {
        long eventTime = eventTimeOf(timestamp);
        Long wmToggleValue = currentWatermarkGateContext.getWatermarkToggleValue();
        if (wmToggleValue != null) {
            if (isFullyOpen(timerService, wmToggleValue)) {
                decide(
                        currentWatermarkGateContext.getBaseContext().isFirstDeployment()
                                ? Decision.PASS_ALL
                                : Decision.PASS_ALL_PAST_TOGGLE,
                        wmToggleValue);
                return true;
            }
            decide(Decision.PASS_FROM_TOGGLE, wmToggleValue);
            return wmToggleValue <= eventTime;
        } else {
            // Transitioning to Active
            var currentGateStage = currentWatermarkGateContext.getBaseContext().getGateStage();
            if (currentGateStage == TransitionStage.TRANSITIONING) {
                decide(Decision.HOLD_UNTIL_TOGGLE, null);
                notifyWaitingForWatermark(timerService);
            } else {
                decide(Decision.HOLD_UNTIL_TRANSITION, null);
            }
            return false;
        }
    }

    @Override
    protected boolean shouldEmitStandby(Long timestamp, TimerService timerService)
            throws IllegalAccessException {
        long eventTime = eventTimeOf(timestamp);
        lastRecordAt = System.currentTimeMillis();
        if (currentWatermarkGateContext.getWatermarkToggleValue() != null) {
            var watermarkToggleValue = currentWatermarkGateContext.getWatermarkToggleValue();

            if (timerService.currentWatermark() <= watermarkToggleValue) {
                decide(Decision.PASS_BEFORE_TOGGLE, watermarkToggleValue);
                return watermarkToggleValue > eventTime;
            } else {
                decide(Decision.HOLD_ALL_PAST_TOGGLE, watermarkToggleValue);
                pastToggle = true;
                notifyClearToTeardown(timerService);
                return false;
            }
        } else {
            // This ACTIVE job is transitioning to STANDBY, output elements
            decide(Decision.PASS_ALL_UNTIL_TOGGLE, null);
            // Set the watermark when the other new job is ready
            updateWatermarkInConfigMap(timerService);
            return true;
        }
    }

    /**
     * The active gate passes every record when there is no standby deployment to share the stream
     * with (a first deployment, or the deployment kept after an abort), or once this subtask's own
     * watermark has passed the toggle. The standby's gate stops at that same point, so it never
     * emits the records that arrive after it, including late ones older than the toggle. Only the
     * record-time watermark counts: until the first one arrives, currentWatermark() is
     * Long.MIN_VALUE and records are compared with the toggle one by one.
     */
    private boolean isFullyOpen(TimerService timerService, long wmToggleValue) {
        return currentWatermarkGateContext.getBaseContext().isFirstDeployment()
                || timerService.currentWatermark() > wmToggleValue;
    }

    /**
     * The record's event time. Every record must have one: the gate places each record on one side
     * of the toggle by it, and a record without one belongs to neither, so it fails the job rather
     * than being written by both deployments or by none.
     */
    private static long eventTimeOf(Long timestamp) {
        if (timestamp == null) {
            throw new IllegalArgumentException(
                    "The Blue/Green gate got a record without an event time. Every record needs"
                            + " one: assign it in the job's WatermarkStrategy, with"
                            + " withTimestampAssigner, or pass a function returning it to"
                            + " WatermarkGateProcessFunction.create, or, holding a WatermarkGate,"
                            + " to shouldEmit.");
        }
        return timestamp;
    }

    /**
     * The toggle the standby proposes: its own record-time watermark plus the deletion delay, or
     * null while no watermark has reached this subtask. It is never taken from the wall clock.
     */
    @VisibleForTesting
    static Long nextWatermarkToggleValue(long currentWatermark, long deploymentTeardownDelayMs) {
        return currentWatermark > 0 ? currentWatermark + deploymentTeardownDelayMs : null;
    }

    /**
     * Logs what this subtask does with its records when that changes. Called for every record, it
     * only compares in between.
     */
    private void decide(Decision next, Long toggle) {
        if (next != decision || !Objects.equals(toggle, decisionToggle)) {
            decision = next;
            decisionToggle = toggle;
            logInfo(String.format(next.message, toggle));
        }
    }

    /** What a subtask does with its records, for a given toggle. */
    private enum Decision {
        PASS_ALL("Passing every record, no other deployment shares the stream"),
        HOLD_UNTIL_TRANSITION("Holding back every record until the transition starts"),
        HOLD_UNTIL_TOGGLE("Holding back every record until the watermark toggle is set"),
        PASS_FROM_TOGGLE(
                "Passing the records from the watermark toggle %d on, until this subtask's"
                        + " watermark passes it"),
        PASS_ALL_PAST_TOGGLE(
                "Passing every record, this subtask's watermark passed the watermark toggle %d"),
        PASS_ALL_UNTIL_TOGGLE("Passing every record until the watermark toggle is set"),
        PASS_BEFORE_TOGGLE(
                "Passing the records older than the watermark toggle %d, until this subtask's"
                        + " watermark passes it"),
        HOLD_ALL_PAST_TOGGLE(
                "Holding back every record, this subtask's watermark passed the watermark toggle"
                        + " %d");

        private final String message;

        Decision(String message) {
            this.message = message;
        }
    }

    protected void updateWatermarkInConfigMap(TimerService timerService) {
        scheduleWrite(timerService);
    }

    protected void notifyWaitingForWatermark(TimerService timerService) {
        scheduleWrite(timerService);
    }

    @Override
    protected boolean handleScheduledWrite(TimerService timerService) throws Exception {
        var wmCtx = currentWatermarkGateContext;
        // Each write belongs to one side. The active job started from a savepoint of the standby
        // and is behind it: a toggle from its watermark would stop the standby at once and leave
        // the records in between to both jobs.
        boolean standby = baseContext.getOutputMode() == GateOutputMode.STANDBY;

        // Standby job: the active job has signalled it's waiting, compute and write the toggle.
        if (standby
                && wmCtx.getWatermarkGateStage() == WatermarkGateStage.WAITING_FOR_WATERMARK
                && wmCtx.getWatermarkToggleValue() == null) {
            Long nextWatermarkToggleValue =
                    nextWatermarkToggleValue(
                            timerService.currentWatermark(),
                            wmCtx.getBaseContext().getDeploymentTeardownDelayMs());
            if (nextWatermarkToggleValue == null) {
                // Retried on the next record, which reschedules this write. A job that never
                // produces watermarks never gets a toggle, and the transition hits the gate
                // timeout.
                if (!noWatermarkLogged) {
                    noWatermarkLogged = true;
                    logInfo("No watermark has reached this subtask yet, the toggle waits for one");
                }
                return false;
            }
            // Every standby subtask may propose a toggle; the first one written wins and all of
            // them use the stored value, never their own proposal.
            var toggle =
                    compareAndSetCustomEntries(
                            WatermarkGateContext.WATERMARK_TOGGLE_VALUE,
                            null,
                            Map.of(
                                    WatermarkGateContext.WATERMARK_TOGGLE_VALUE,
                                            Long.toString(nextWatermarkToggleValue),
                                    WatermarkGateContext.WATERMARK_STAGE,
                                            WatermarkGateStage.WATERMARK_SET.toString()));
            toggle.ifPresent(
                    value ->
                            currentWatermarkGateContext.setWatermarkToggleValue(
                                    Long.parseLong(value)));
            trackToggle(currentWatermarkGateContext.getWatermarkToggleValue());
            logInfo("Watermark toggle value: " + toggle.orElse("none, another transition"));
            return true;
        }

        // Active job: signal that it is waiting for the standby job to provide the toggle.
        if (!standby
                && wmCtx.getBaseContext().getGateStage() == TransitionStage.TRANSITIONING
                && wmCtx.getWatermarkToggleValue() == null
                && wmCtx.getWatermarkGateStage() != WatermarkGateStage.WAITING_FOR_WATERMARK) {
            // Only while no stage is set: a late subtask must not undo WATERMARK_SET
            var stage =
                    compareAndSetCustomEntries(
                            WatermarkGateContext.WATERMARK_STAGE,
                            null,
                            Map.of(
                                    WatermarkGateContext.WATERMARK_STAGE,
                                    WatermarkGateStage.WAITING_FOR_WATERMARK.toString()));
            logInfo("Watermark stage is " + stage.orElse("unset"));
            return true;
        }

        return false; // fall through to base-class CLEAR_TO_TEARDOWN handling
    }
}
