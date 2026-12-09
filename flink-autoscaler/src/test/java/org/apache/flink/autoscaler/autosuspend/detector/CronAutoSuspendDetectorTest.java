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

package org.apache.flink.autoscaler.autosuspend.detector;

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_EXPRESSION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_TIMEZONE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_WINDOW;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CronAutoSuspendDetector}. */
class CronAutoSuspendDetectorTest {

    private final CronAutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>> detector =
            new CronAutoSuspendDetector<>();

    private Configuration conf;

    @BeforeEach
    void setup() {
        conf = new Configuration();
        conf.set(CRON_EXPRESSION, "0 0 20 * * ?");
        conf.set(CRON_TIMEZONE, "UTC");
    }

    @Test
    void testFiresOnceTheScheduledTimePassed() throws Exception {
        var runningSince = Instant.parse("2026-12-01T09:00:00Z");

        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T19:59:59Z"))).isEmpty();
        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T20:00:00Z")))
                .contains("cron 0 0 20 * * ?");
        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T23:00:00Z"))).isPresent();
    }

    @Test
    void testJobStartedAfterTheScheduledTimeKeepsRunning() throws Exception {
        // Resumed shortly after the scheduled time, the next one is on the following day
        var runningSince = Instant.parse("2026-12-01T20:05:00Z");

        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T23:00:00Z"))).isEmpty();
        assertThat(evaluate(runningSince, Instant.parse("2026-12-02T20:00:00Z"))).isPresent();
    }

    @Test
    void testTimeZoneIsRespected() throws Exception {
        conf.set(CRON_TIMEZONE, "Europe/Bucharest");
        var runningSince = Instant.parse("2026-12-01T09:00:00Z");

        // 20:00 in Bucharest is 18:00 UTC in winter
        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T17:59:59Z"))).isEmpty();
        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T18:00:00Z"))).isPresent();
    }

    @Test
    void testScheduledTimeOnlyCountsWithinTheWindow() throws Exception {
        conf.set(CRON_WINDOW, Duration.ofHours(12));
        var runningSince = Instant.parse("2026-12-01T09:00:00Z");

        assertThat(evaluate(runningSince, Instant.parse("2026-12-01T20:00:00Z"))).isPresent();
        assertThat(evaluate(runningSince, Instant.parse("2026-12-02T07:59:59Z"))).isPresent();
        // The night is over, the scheduled time of yesterday does not count any more
        assertThat(evaluate(runningSince, Instant.parse("2026-12-02T08:00:00Z"))).isEmpty();
        assertThat(evaluate(runningSince, Instant.parse("2026-12-02T20:00:00Z"))).isPresent();
    }

    @Test
    void testMissingExpressionFails() {
        conf.removeConfig(CRON_EXPRESSION);

        assertThatThrownBy(
                        () ->
                                evaluate(
                                        Instant.parse("2026-12-01T09:00:00Z"),
                                        Instant.parse("2026-12-01T23:00:00Z")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private Optional<String> evaluate(Instant runningSince, Instant now) throws Exception {
        var ctx =
                new JobAutoSuspendContext<>(
                        new JobID(), conf, DesiredJobState.RUNNING, runningSince);
        return detector.shouldSuspend(ctx, new JobStateOverride(), now);
    }
}
