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

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.autoresume.context.JobAutoResumeContext;
import org.apache.flink.autoscaler.autoresume.trigger.AutoResumeTrigger;
import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerMode;
import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerType;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.jobstate.TestingJobStateEventCollector;
import org.apache.flink.autoscaler.jobstate.TestingJobStateOverrideStore;
import org.apache.flink.autoscaler.jobstate.TestingJobStateRealizer;
import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.autoscaler.autoresume.JobAutoResumerImpl.AUTO_RESUMED;
import static org.apache.flink.autoscaler.autoresume.JobAutoResumerImpl.TRIGGER_ERROR;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.AUTO_RESUME_ENABLED;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.MANUAL_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.STABILIZATION_INTERVAL;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.TRIGGERS;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.TRIGGER_MODE;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link JobAutoResumerImpl}. */
class JobAutoResumerImplTest {

    private static final Instant NOW = Instant.parse("2026-12-01T12:00:00Z");
    private static final Instant LONG_SUSPENDED = NOW.minus(Duration.ofHours(1));

    private Configuration conf;
    private TestingJobStateOverrideStore<JobID, JobAutoResumeContext<JobID>> stateStore;
    private TestingJobStateRealizer<JobID, JobAutoResumeContext<JobID>> realizer;
    private TestingJobStateEventCollector<JobID, JobAutoResumeContext<JobID>> events;
    private JobAutoResumerImpl<JobID, JobAutoResumeContext<JobID>> resumer;

    private Optional<String> cronDecision = Optional.empty();
    private Optional<String> prometheusDecision = Optional.empty();
    private boolean cronFails;

    @BeforeEach
    void setup() {
        conf = new Configuration();
        conf.set(AUTO_RESUME_ENABLED, true);
        conf.set(TRIGGERS, List.of(TriggerType.CRON));
        stateStore = new TestingJobStateOverrideStore<>();
        realizer = new TestingJobStateRealizer<>();
        events = new TestingJobStateEventCollector<>();

        AutoResumeTrigger<JobID, JobAutoResumeContext<JobID>> cron =
                (ctx, now) -> {
                    if (cronFails) {
                        throw new IllegalStateException("broken");
                    }
                    return cronDecision;
                };
        AutoResumeTrigger<JobID, JobAutoResumeContext<JobID>> prometheus =
                (ctx, now) -> prometheusDecision;
        resumer =
                new JobAutoResumerImpl<>(
                        Map.of(TriggerType.CRON, cron, TriggerType.PROMETHEUS, prometheus),
                        stateStore,
                        realizer,
                        events);
        resumer.setClock(Clock.fixed(NOW, ZoneId.systemDefault()));
    }

    @Test
    void testResumesAnAutoSuspendedJob() throws Exception {
        autoSuspended();
        cronDecision = Optional.of("cron");

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        var override = stateStore.getOverride();
        assertThat(override.getState()).isNull();
        assertThat(override.getLastResumeTime()).isEqualTo(NOW);
        assertThat(override.getLastResumeReason()).isEqualTo("cron");
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(events.getReasons()).containsExactly(AUTO_RESUMED);
    }

    @Test
    void testStaysSuspendedWhileNoTriggerFires() throws Exception {
        autoSuspended();

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(realizer.getRealized()).isNull();
    }

    @Test
    void testAnyTriggerIsEnoughByDefault() throws Exception {
        autoSuspended();
        conf.set(TRIGGERS, List.of(TriggerType.CRON, TriggerType.PROMETHEUS));
        prometheusDecision = Optional.of("prometheus");

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(stateStore.getOverride().getLastResumeReason()).isEqualTo("prometheus");
    }

    @Test
    void testAllTriggersAreNeededInAllMode() throws Exception {
        autoSuspended();
        conf.set(TRIGGERS, List.of(TriggerType.CRON, TriggerType.PROMETHEUS));
        conf.set(TRIGGER_MODE, TriggerMode.ALL);
        prometheusDecision = Optional.of("prometheus");

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));
        assertThat(realizer.getRealized()).isNull();

        cronDecision = Optional.of("cron");
        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(stateStore.getOverride().getLastResumeReason()).isEqualTo("cron, prometheus");
    }

    @Test
    void testResumeEndsAnExpiredSuspension() throws Exception {
        stateStore.setOverride(
                JobStateOverride.builder().state(DesiredJobState.SUSPENDED).expired(true).build());
        cronDecision = Optional.of("cron");

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        assertThat(stateStore.getOverride().getState()).isNull();
        assertThat(stateStore.getOverride().isExpired()).isFalse();
    }

    @Test
    void testFailingTriggerNeverResumes() throws Exception {
        autoSuspended();
        cronFails = true;

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        assertThat(realizer.getRealized()).isNull();
        assertThat(events.getReasons()).containsExactly(TRIGGER_ERROR);
    }

    @Test
    void testNoDecisionWhileNotSuspendedSteadily() throws Exception {
        autoSuspended();
        cronDecision = Optional.of("cron");

        // The suspension is still in progress
        resumer.resume(context(DesiredJobState.RUNNING, null));
        assertThat(realizer.getRealized()).isNull();

        // Still within the stabilization interval
        conf.set(STABILIZATION_INTERVAL, Duration.ofMinutes(1));
        resumer.resume(context(DesiredJobState.RUNNING, NOW.minus(Duration.ofSeconds(59))));
        assertThat(realizer.getRealized()).isNull();

        resumer.resume(context(DesiredJobState.RUNNING, NOW.minus(Duration.ofSeconds(60))));
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
    }

    @Test
    void testDisabledNeverResumes() throws Exception {
        autoSuspended();
        conf.set(AUTO_RESUME_ENABLED, false);
        cronDecision = Optional.of("cron");

        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(realizer.getRealized()).isNull();
    }

    @Test
    void testManuallySuspendedJobIsOnlyResumedWhenEnabled() throws Exception {
        cronDecision = Optional.of("cron");

        resumer.resume(context(DesiredJobState.SUSPENDED, LONG_SUSPENDED));
        assertThat(realizer.getRealized()).isNull();

        conf.set(MANUAL_SUSPEND_ENABLED, true);
        resumer.resume(context(DesiredJobState.SUSPENDED, LONG_SUSPENDED));

        // The spec still asks for a suspended job, so the decision is kept as an override
        assertThat(stateStore.getOverride().getState()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(events.getReasons()).containsExactly(AUTO_RESUMED);
    }

    @Test
    void testRunningOverrideIsReappliedWithoutNewDecision() throws Exception {
        conf.set(MANUAL_SUSPEND_ENABLED, true);
        stateStore.setOverride(JobStateOverride.builder().state(DesiredJobState.RUNNING).build());

        resumer.resume(context(DesiredJobState.SUSPENDED, null));

        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(events.getReasons()).isEmpty();
    }

    @Test
    void testDisablingSuspendsTheResumedJobAgain() throws Exception {
        stateStore.setOverride(JobStateOverride.builder().state(DesiredJobState.RUNNING).build());

        // The resume of manually suspended jobs is not enabled any more
        resumer.resume(context(DesiredJobState.SUSPENDED, null));

        assertThat(stateStore.getOverride().getState()).isNull();
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
    }

    @Test
    void testNoDecisionForAJobTheUserIsResuming() throws Exception {
        conf.set(MANUAL_SUSPEND_ENABLED, true);
        cronDecision = Optional.of("cron");

        // The job is still suspended, but the spec already asks for a running job
        resumer.resume(context(DesiredJobState.RUNNING, LONG_SUSPENDED));

        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(events.getReasons()).isEmpty();
    }

    private void autoSuspended() {
        stateStore.setOverride(JobStateOverride.builder().state(DesiredJobState.SUSPENDED).build());
    }

    private JobAutoResumeContext<JobID> context(DesiredJobState requested, Instant suspendedSince) {
        return new JobAutoResumeContext<>(new JobID(), conf, requested, suspendedSince);
    }
}
