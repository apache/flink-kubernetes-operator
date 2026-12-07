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

package org.apache.flink.autoscaler.autoresume.trigger;

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.autoresume.context.JobAutoResumeContext;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_EXPRESSION;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_TIMEZONE;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_WINDOW;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CronAutoResumeTrigger}. */
class CronAutoResumeTriggerTest {

    private final CronAutoResumeTrigger<JobID, JobAutoResumeContext<JobID>> trigger =
            new CronAutoResumeTrigger<>();

    private Duration window;

    @Test
    void testFiresOnceTheScheduledTimePassed() throws Exception {
        var suspendedSince = Instant.parse("2026-12-01T20:00:30Z");

        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-02T08:59:59Z"))).isEmpty();
        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-02T09:00:00Z")))
                .contains("cron 0 0 9 * * ?");
    }

    @Test
    void testJobSuspendedAfterTheScheduledTimeStaysSuspended() throws Exception {
        var suspendedSince = Instant.parse("2026-12-02T09:30:00Z");

        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-02T23:00:00Z"))).isEmpty();
        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-03T09:00:00Z"))).isPresent();
    }

    @Test
    void testScheduledTimeOnlyCountsWithinTheWindow() throws Exception {
        window = Duration.ofHours(10);
        var suspendedSince = Instant.parse("2026-12-01T20:00:30Z");

        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-02T09:00:00Z"))).isPresent();
        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-02T18:59:59Z"))).isPresent();
        assertThat(evaluate(suspendedSince, Instant.parse("2026-12-02T19:00:00Z"))).isEmpty();
    }

    private Optional<String> evaluate(Instant suspendedSince, Instant now) throws Exception {
        var conf = new Configuration();
        conf.set(CRON_EXPRESSION, "0 0 9 * * ?");
        conf.set(CRON_TIMEZONE, "UTC");
        if (window != null) {
            conf.set(CRON_WINDOW, window);
        }
        var ctx =
                new JobAutoResumeContext<>(
                        new JobID(), conf, DesiredJobState.RUNNING, suspendedSince);
        return trigger.shouldResume(ctx, now);
    }
}
