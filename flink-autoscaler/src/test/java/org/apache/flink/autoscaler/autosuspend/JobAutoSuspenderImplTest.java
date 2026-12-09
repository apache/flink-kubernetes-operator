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

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.autosuspend.detector.AutoSuspendDetector;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorMode;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.config.AutoSuspendOptions.ExpirationAction;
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

import static org.apache.flink.autoscaler.autosuspend.JobAutoSuspenderImpl.AUTO_SUSPENDED;
import static org.apache.flink.autoscaler.autosuspend.JobAutoSuspenderImpl.DETECTOR_ERROR;
import static org.apache.flink.autoscaler.autosuspend.JobAutoSuspenderImpl.SUSPEND_EXPIRED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.AUTO_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTORS;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTOR_MODE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.EXPIRATION_ACTION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.EXPIRATION_DURATION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.STABILIZATION_INTERVAL;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link JobAutoSuspenderImpl}. */
class JobAutoSuspenderImplTest {

    private static final Instant NOW = Instant.parse("2026-12-01T12:00:00Z");
    private static final Instant LONG_RUNNING = NOW.minus(Duration.ofHours(1));

    private Configuration conf;
    private TestingJobStateOverrideStore<JobID, JobAutoSuspendContext<JobID>> stateStore;
    private TestingJobStateRealizer<JobID, JobAutoSuspendContext<JobID>> realizer;
    private TestingJobStateEventCollector<JobID, JobAutoSuspendContext<JobID>> events;
    private JobAutoSuspenderImpl<JobID, JobAutoSuspendContext<JobID>> suspender;

    private Optional<String> idleDecision = Optional.empty();
    private Optional<String> cronDecision = Optional.empty();
    private boolean cronFails;

    @BeforeEach
    void setup() {
        conf = new Configuration();
        conf.set(AUTO_SUSPEND_ENABLED, true);
        stateStore = new TestingJobStateOverrideStore<>();
        realizer = new TestingJobStateRealizer<>();
        events = new TestingJobStateEventCollector<>();

        AutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>> idle =
                (ctx, state, now) -> idleDecision;
        AutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>> cron =
                (ctx, state, now) -> {
                    if (cronFails) {
                        throw new IllegalStateException("broken");
                    }
                    return cronDecision;
                };
        suspender =
                new JobAutoSuspenderImpl<>(
                        Map.of(DetectorType.IDLE, idle, DetectorType.CRON, cron),
                        stateStore,
                        realizer,
                        events);
        suspender.setClock(Clock.fixed(NOW, ZoneId.systemDefault()));
    }

    @Test
    void testSuspendsWhenDetectorFires() throws Exception {
        idleDecision = Optional.of("idle");

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        var override = stateStore.getOverride();
        assertThat(override.getState()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(override.getLastSuspendTime()).isEqualTo(NOW);
        assertThat(override.getLastSuspendReason()).isEqualTo("idle");
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(events.getReasons()).containsExactly(AUTO_SUSPENDED);
    }

    @Test
    void testKeepsRunningWhileNoDetectorFires() throws Exception {
        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(realizer.getRealized()).isNull();
        assertThat(events.getReasons()).isEmpty();
    }

    @Test
    void testRequiresAllDetectors() throws Exception {
        conf.set(DETECTORS, List.of(DetectorType.IDLE, DetectorType.CRON));
        idleDecision = Optional.of("idle");

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));
        assertThat(realizer.getRealized()).isNull();

        cronDecision = Optional.of("cron");
        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(stateStore.getOverride().getLastSuspendReason()).isEqualTo("idle, cron");
    }

    @Test
    void testAnyDetectorIsEnoughInAnyMode() throws Exception {
        conf.set(DETECTORS, List.of(DetectorType.IDLE, DetectorType.CRON));
        conf.set(DETECTOR_MODE, DetectorMode.ANY);
        cronDecision = Optional.of("cron");

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(stateStore.getOverride().getLastSuspendReason()).isEqualTo("cron");
    }

    @Test
    void testFailingDetectorDoesNotBlockAnyMode() throws Exception {
        conf.set(DETECTORS, List.of(DetectorType.IDLE, DetectorType.CRON));
        conf.set(DETECTOR_MODE, DetectorMode.ANY);
        idleDecision = Optional.of("idle");
        cronFails = true;

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(events.getReasons()).containsExactly(DETECTOR_ERROR, AUTO_SUSPENDED);
    }

    @Test
    void testExpiredSuspensionIsReportedOnce() throws Exception {
        conf.set(EXPIRATION_DURATION, Duration.ofDays(5));
        suspendedSince(NOW.minus(Duration.ofDays(4)));

        suspender.suspend(context(DesiredJobState.RUNNING, null));
        assertThat(stateStore.getOverride().isExpired()).isFalse();
        assertThat(events.getReasons()).isEmpty();

        suspendedSince(NOW.minus(Duration.ofDays(5)));
        suspender.suspend(context(DesiredJobState.RUNNING, null));
        suspender.suspend(context(DesiredJobState.RUNNING, null));

        // The job stays suspended, the expiration is only made visible
        assertThat(stateStore.getOverride().getState()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(stateStore.getOverride().isExpired()).isTrue();
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(events.getReasons()).containsExactly(SUSPEND_EXPIRED);
    }

    @Test
    void testExpiredSuspensionIsResumed() throws Exception {
        conf.set(EXPIRATION_DURATION, Duration.ofDays(5));
        conf.set(EXPIRATION_ACTION, ExpirationAction.RESUME);
        suspendedSince(NOW.minus(Duration.ofDays(5)));

        suspender.suspend(context(DesiredJobState.RUNNING, null));

        var override = stateStore.getOverride();
        assertThat(override.getState()).isNull();
        assertThat(override.getLastResumeTime()).isEqualTo(NOW);
        assertThat(override.getLastResumeReason()).isEqualTo("suspended for more than 5 d");
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
        assertThat(events.getReasons()).containsExactly(SUSPEND_EXPIRED);
    }

    @Test
    void testNewSuspensionIsNotExpired() throws Exception {
        stateStore.setOverride(JobStateOverride.builder().expired(true).build());
        idleDecision = Optional.of("idle");

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        assertThat(stateStore.getOverride().getState()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(stateStore.getOverride().isExpired()).isFalse();
    }

    @Test
    void testFailingDetectorNeverSuspends() throws Exception {
        conf.set(DETECTORS, List.of(DetectorType.IDLE, DetectorType.CRON));
        idleDecision = Optional.of("idle");
        cronFails = true;

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        assertThat(realizer.getRealized()).isNull();
        assertThat(events.getReasons()).containsExactly(DETECTOR_ERROR);
    }

    @Test
    void testNoDecisionWhileNotRunningSteadily() throws Exception {
        idleDecision = Optional.of("idle");

        // Another operation is in progress
        suspender.suspend(context(DesiredJobState.RUNNING, null));
        assertThat(realizer.getRealized()).isNull();

        // Still within the stabilization interval
        conf.set(STABILIZATION_INTERVAL, Duration.ofMinutes(5));
        suspender.suspend(context(DesiredJobState.RUNNING, NOW.minus(Duration.ofMinutes(4))));
        assertThat(realizer.getRealized()).isNull();

        suspender.suspend(context(DesiredJobState.RUNNING, NOW.minus(Duration.ofMinutes(5))));
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
    }

    @Test
    void testOverrideIsReappliedWithoutNewDecision() throws Exception {
        stateStore.setOverride(JobStateOverride.builder().state(DesiredJobState.SUSPENDED).build());

        // The suspended job is neither running nor evaluated
        suspender.suspend(context(DesiredJobState.RUNNING, null));

        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(events.getReasons()).isEmpty();
    }

    @Test
    void testDisablingReleasesTheSuspendedJob() throws Exception {
        stateStore.setOverride(
                JobStateOverride.builder().state(DesiredJobState.SUSPENDED).idleSince(NOW).build());
        conf.set(AUTO_SUSPEND_ENABLED, false);

        suspender.suspend(context(DesiredJobState.RUNNING, null));

        assertThat(stateStore.getOverride().getState()).isNull();
        assertThat(stateStore.getOverride().getIdleSince()).isNull();
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.RUNNING);
    }

    @Test
    void testDisabledDoesNothingWithoutOverride() throws Exception {
        conf.set(AUTO_SUSPEND_ENABLED, false);
        idleDecision = Optional.of("idle");

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(realizer.getRealized()).isNull();
    }

    @Test
    void testSuspendingAResumedJobDropsTheRunningOverride() throws Exception {
        // The user suspended the job and auto-resume brought it back
        stateStore.setOverride(JobStateOverride.builder().state(DesiredJobState.RUNNING).build());
        idleDecision = Optional.of("idle");

        suspender.suspend(context(DesiredJobState.SUSPENDED, LONG_RUNNING));

        assertThat(stateStore.getOverride().getState()).isNull();
        assertThat(realizer.getRealized()).isEqualTo(DesiredJobState.SUSPENDED);
        assertThat(events.getReasons()).containsExactly(AUTO_SUSPENDED);
    }

    @Test
    void testNoDecisionForAJobTheUserIsSuspending() throws Exception {
        idleDecision = Optional.of("idle");

        suspender.suspend(context(DesiredJobState.SUSPENDED, LONG_RUNNING));

        assertThat(stateStore.getStoreCount()).isZero();
        assertThat(events.getReasons()).isEmpty();
    }

    @Test
    void testDetectorsAlreadyRunDuringTheStabilizationInterval() throws Exception {
        conf.set(STABILIZATION_INTERVAL, Duration.ofMinutes(5));
        var idleSince = NOW.minus(Duration.ofMinutes(1));
        AutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>> tracking =
                (ctx, state, now) -> {
                    state.setIdleSince(idleSince);
                    return Optional.of("idle");
                };
        suspender =
                new JobAutoSuspenderImpl<>(
                        Map.of(DetectorType.IDLE, tracking), stateStore, realizer, events);
        suspender.setClock(Clock.fixed(NOW, ZoneId.systemDefault()));

        suspender.suspend(context(DesiredJobState.RUNNING, NOW.minus(Duration.ofMinutes(2))));

        // The bookkeeping is kept, the decision is not taken yet
        assertThat(stateStore.getOverride().getIdleSince()).isEqualTo(idleSince);
        assertThat(stateStore.getOverride().getState()).isNull();
        assertThat(realizer.getRealized()).isNull();
        assertThat(events.getReasons()).isEmpty();
    }

    @Test
    void testDetectorBookkeepingIsStored() throws Exception {
        var idleSince = NOW.minus(Duration.ofMinutes(10));
        AutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>> tracking =
                (ctx, state, now) -> {
                    state.setIdleSince(idleSince);
                    return Optional.empty();
                };
        suspender =
                new JobAutoSuspenderImpl<>(
                        Map.of(DetectorType.IDLE, tracking), stateStore, realizer, events);
        suspender.setClock(Clock.fixed(NOW, ZoneId.systemDefault()));

        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));
        suspender.suspend(context(DesiredJobState.RUNNING, LONG_RUNNING));

        // Only the change is stored
        assertThat(stateStore.getStoreCount()).isEqualTo(1);
        assertThat(stateStore.getOverride().getIdleSince()).isEqualTo(idleSince);
        assertThat(realizer.getRealized()).isNull();
    }

    private void suspendedSince(Instant lastSuspendTime) {
        stateStore.setOverride(
                JobStateOverride.builder()
                        .state(DesiredJobState.SUSPENDED)
                        .lastSuspendTime(lastSuspendTime)
                        .expired(stateStore.getOverride().isExpired())
                        .build());
    }

    private JobAutoSuspendContext<JobID> context(DesiredJobState requested, Instant runningSince) {
        return new JobAutoSuspendContext<>(new JobID(), conf, requested, runningSince);
    }
}
