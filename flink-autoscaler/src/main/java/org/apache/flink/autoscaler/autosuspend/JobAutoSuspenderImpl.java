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

package org.apache.flink.autoscaler.autosuspend;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.autosuspend.detector.AutoSuspendDetector;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorMode;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.ExpirationAction;
import org.apache.flink.autoscaler.event.AutoScalerEventHandler.Type;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateEventHandler;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.jobstate.JobStateOverrideStore;
import org.apache.flink.autoscaler.jobstate.JobStateRealizer;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.TimeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.AUTO_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTORS;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTOR_MODE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.EXPIRATION_ACTION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.EXPIRATION_DURATION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.STABILIZATION_INTERVAL;

/** The default implementation of {@link JobAutoSuspender}. */
public class JobAutoSuspenderImpl<KEY, Context extends JobAutoSuspendContext<KEY>>
        implements JobAutoSuspender<KEY, Context> {

    private static final Logger LOG = LoggerFactory.getLogger(JobAutoSuspenderImpl.class);

    @VisibleForTesting static final String AUTO_SUSPENDED = "AutoSuspended";
    @VisibleForTesting static final String DETECTOR_ERROR = "AutoSuspendDetectorError";
    @VisibleForTesting static final String SUSPEND_EXPIRED = "AutoSuspendExpired";

    private final Map<DetectorType, AutoSuspendDetector<KEY, Context>> detectors;
    private final JobStateOverrideStore<KEY, Context> stateStore;
    private final JobStateRealizer<KEY, Context> realizer;
    private final JobStateEventHandler<KEY, Context> eventHandler;

    private Clock clock = Clock.systemDefaultZone();

    public JobAutoSuspenderImpl(
            Map<DetectorType, AutoSuspendDetector<KEY, Context>> detectors,
            JobStateOverrideStore<KEY, Context> stateStore,
            JobStateRealizer<KEY, Context> realizer,
            JobStateEventHandler<KEY, Context> eventHandler) {
        this.detectors = detectors;
        this.stateStore = stateStore;
        this.realizer = realizer;
        this.eventHandler = eventHandler;
    }

    @Override
    public void suspend(Context ctx) throws Exception {
        var stored = stateStore.get(ctx);
        var state = stored.toBuilder().build();

        if (!ctx.getConfiguration().get(AUTO_SUSPEND_ENABLED)) {
            release(ctx, state);
            return;
        }

        var now = clock.instant();
        if (state.getState() == DesiredJobState.SUSPENDED) {
            if (!resumeExpired(ctx, state, now)) {
                realizer.realizeSuspended(ctx);
            }
            return;
        }

        var runningSince = ctx.getRunningSince().orElse(null);
        if (runningSince == null || !isSupposedToRun(ctx, state)) {
            return;
        }

        // The detectors already run during the stabilization interval, so that their bookkeeping
        // and the metric collection are ready when it ends. The job is only suspended after it.
        var stabilization = ctx.getConfiguration().get(STABILIZATION_INTERVAL);
        boolean stabilized = !now.isBefore(runningSince.plus(stabilization));
        var reason = evaluateDetectors(ctx, state, now).filter(r -> stabilized);
        if (reason.isPresent()) {
            // An override is only needed while the requested state differs from the decision
            state.setState(
                    ctx.getRequestedState() == DesiredJobState.RUNNING
                            ? DesiredJobState.SUSPENDED
                            : null);
            state.setIdleSince(null);
            state.setExpired(false);
            state.setLastSuspendTime(now);
            state.setLastSuspendReason(reason.get());
        }
        if (!state.equals(stored)) {
            stateStore.store(ctx, state);
        }
        if (reason.isPresent()) {
            LOG.info("Suspending the job: {}", reason.get());
            eventHandler.handleEvent(
                    ctx, Type.Normal, AUTO_SUSPENDED, "Suspending the job: " + reason.get());
            realizer.realizeSuspended(ctx);
        }
    }

    private void release(Context ctx, JobStateOverride state) throws Exception {
        // Only a job this feature suspended is released. A RUNNING override belongs to auto-resume.
        boolean suspended = state.getState() == DesiredJobState.SUSPENDED;
        if (!suspended && state.getIdleSince() == null) {
            return;
        }
        state.setIdleSince(null);
        if (suspended) {
            state.setState(null);
            state.setExpired(false);
        }
        stateStore.store(ctx, state);
        if (suspended) {
            LOG.info("Auto-suspend is disabled, resuming the suspended job");
            realizer.realizeRunning(ctx);
        }
    }

    // Handles a job that stayed suspended for too long, returns true if it was resumed
    private boolean resumeExpired(Context ctx, JobStateOverride state, Instant now)
            throws Exception {
        var conf = ctx.getConfiguration();
        var maxDuration = conf.get(EXPIRATION_DURATION);
        if (maxDuration == null
                || state.getLastSuspendTime() == null
                || now.isBefore(state.getLastSuspendTime().plus(maxDuration))) {
            return false;
        }

        var expiration = "suspended for more than " + TimeUtils.formatWithHighestUnit(maxDuration);
        if (conf.get(EXPIRATION_ACTION) == ExpirationAction.RESUME) {
            state.setState(null);
            state.setExpired(false);
            state.setLastResumeTime(now);
            state.setLastResumeReason(expiration);
            stateStore.store(ctx, state);
            LOG.info("Resuming the job: {}", expiration);
            eventHandler.handleEvent(
                    ctx, Type.Warning, SUSPEND_EXPIRED, "Resuming the job: " + expiration);
            realizer.realizeRunning(ctx);
            return true;
        }

        // Reported once per suspension
        if (!state.isExpired()) {
            state.setExpired(true);
            stateStore.store(ctx, state);
            eventHandler.handleEvent(
                    ctx, Type.Warning, SUSPEND_EXPIRED, "The job is " + expiration);
        }
        return false;
    }

    private boolean isSupposedToRun(Context ctx, JobStateOverride state) {
        return ctx.getRequestedState() == DesiredJobState.RUNNING
                || state.getState() == DesiredJobState.RUNNING;
    }

    private Optional<String> evaluateDetectors(Context ctx, JobStateOverride state, Instant now) {
        var types = ctx.getConfiguration().get(DETECTORS);
        var reasons = new ArrayList<String>();
        // Every detector is evaluated, so that each one keeps its bookkeeping up to date
        for (var type : types) {
            try {
                detectors.get(type).shouldSuspend(ctx, state, now).ifPresent(reasons::add);
            } catch (Exception e) {
                LOG.error("Auto-suspend detector {} failed", type, e);
                eventHandler.handleEvent(
                        ctx,
                        Type.Warning,
                        DETECTOR_ERROR,
                        String.format("Detector %s failed: %s", type, e.getMessage()));
            }
        }
        boolean fired =
                ctx.getConfiguration().get(DETECTOR_MODE) == DetectorMode.ALL
                        ? reasons.size() == types.size()
                        : !reasons.isEmpty();
        return !types.isEmpty() && fired
                ? Optional.of(String.join(", ", reasons))
                : Optional.empty();
    }

    @VisibleForTesting
    void setClock(Clock clock) {
        this.clock = Preconditions.checkNotNull(clock);
    }
}
