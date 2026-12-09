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

package org.apache.flink.autoscaler.autoresume;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.autoscaler.autoresume.context.JobAutoResumeContext;
import org.apache.flink.autoscaler.autoresume.trigger.AutoResumeTrigger;
import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerMode;
import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerType;
import org.apache.flink.autoscaler.event.AutoScalerEventHandler.Type;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateEventHandler;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.jobstate.JobStateOverrideStore;
import org.apache.flink.autoscaler.jobstate.JobStateRealizer;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoResumeOptions.AUTO_RESUME_ENABLED;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.MANUAL_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.STABILIZATION_INTERVAL;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.TRIGGERS;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.TRIGGER_MODE;

/** The default implementation of {@link JobAutoResumer}. */
public class JobAutoResumerImpl<KEY, Context extends JobAutoResumeContext<KEY>>
        implements JobAutoResumer<KEY, Context> {

    private static final Logger LOG = LoggerFactory.getLogger(JobAutoResumerImpl.class);

    @VisibleForTesting static final String AUTO_RESUMED = "AutoResumed";
    @VisibleForTesting static final String TRIGGER_ERROR = "AutoResumeTriggerError";

    private final Map<TriggerType, AutoResumeTrigger<KEY, Context>> triggers;
    private final JobStateOverrideStore<KEY, Context> stateStore;
    private final JobStateRealizer<KEY, Context> realizer;
    private final JobStateEventHandler<KEY, Context> eventHandler;

    private Clock clock = Clock.systemDefaultZone();

    public JobAutoResumerImpl(
            Map<TriggerType, AutoResumeTrigger<KEY, Context>> triggers,
            JobStateOverrideStore<KEY, Context> stateStore,
            JobStateRealizer<KEY, Context> realizer,
            JobStateEventHandler<KEY, Context> eventHandler) {
        this.triggers = triggers;
        this.stateStore = stateStore;
        this.realizer = realizer;
        this.eventHandler = eventHandler;
    }

    @Override
    public void resume(Context ctx) throws Exception {
        var conf = ctx.getConfiguration();
        var state = stateStore.get(ctx).toBuilder().build();
        boolean resumed = state.getState() == DesiredJobState.RUNNING;

        // A job resumed against the spec only keeps running while that is still wanted
        if (!conf.get(AUTO_RESUME_ENABLED) || (resumed && !conf.get(MANUAL_SUSPEND_ENABLED))) {
            release(ctx, state);
            return;
        }

        if (resumed) {
            realizer.realizeRunning(ctx);
            return;
        }

        var now = clock.instant();
        if (!isSuspendedSteadily(ctx, state, now)) {
            return;
        }

        var reason = evaluateTriggers(ctx, now);
        if (reason.isEmpty()) {
            return;
        }

        // An override is only needed while the requested state differs from the decision
        state.setState(
                ctx.getRequestedState() == DesiredJobState.SUSPENDED
                        ? DesiredJobState.RUNNING
                        : null);
        state.setExpired(false);
        state.setLastResumeTime(now);
        state.setLastResumeReason(reason.get());
        stateStore.store(ctx, state);

        LOG.info("Resuming the job: {}", reason.get());
        eventHandler.handleEvent(
                ctx, Type.Normal, AUTO_RESUMED, "Resuming the job: " + reason.get());
        realizer.realizeRunning(ctx);
    }

    private void release(Context ctx, JobStateOverride state) throws Exception {
        // Only a job this feature resumed is released. A SUSPENDED override belongs to
        // auto-suspend.
        if (state.getState() != DesiredJobState.RUNNING) {
            return;
        }
        state.setState(null);
        stateStore.store(ctx, state);
        LOG.info("Auto-resume is disabled, suspending the resumed job again");
        realizer.realizeSuspended(ctx);
    }

    private boolean isSuspendedSteadily(Context ctx, JobStateOverride state, Instant now) {
        var conf = ctx.getConfiguration();
        boolean inScope =
                state.getState() == DesiredJobState.SUSPENDED
                        || (ctx.getRequestedState() == DesiredJobState.SUSPENDED
                                && conf.get(MANUAL_SUSPEND_ENABLED));
        var stabilization = conf.get(STABILIZATION_INTERVAL);
        return inScope
                && ctx.getSuspendedSince()
                        .map(since -> !now.isBefore(since.plus(stabilization)))
                        .orElse(false);
    }

    private Optional<String> evaluateTriggers(Context ctx, Instant now) {
        var conf = ctx.getConfiguration();
        var types = conf.get(TRIGGERS);
        boolean any = conf.get(TRIGGER_MODE) == TriggerMode.ANY;
        var reasons = new ArrayList<String>();
        for (var type : types) {
            try {
                triggers.get(type).shouldResume(ctx, now).ifPresent(reasons::add);
            } catch (Exception e) {
                LOG.error("Auto-resume trigger {} failed", type, e);
                eventHandler.handleEvent(
                        ctx,
                        Type.Warning,
                        TRIGGER_ERROR,
                        String.format("Trigger %s failed: %s", type, e.getMessage()));
            }
            if (any && !reasons.isEmpty()) {
                break;
            }
        }
        boolean fired = any ? !reasons.isEmpty() : reasons.size() == types.size();
        return !types.isEmpty() && fired
                ? Optional.of(String.join(", ", reasons))
                : Optional.empty();
    }

    @VisibleForTesting
    void setClock(Clock clock) {
        this.clock = Preconditions.checkNotNull(clock);
    }
}
