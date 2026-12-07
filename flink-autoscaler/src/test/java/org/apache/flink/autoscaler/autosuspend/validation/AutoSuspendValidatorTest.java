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

package org.apache.flink.autoscaler.autosuspend.validation;

import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link AutoSuspendValidator}. */
class AutoSuspendValidatorTest {

    private Configuration conf;

    @BeforeEach
    void setup() {
        conf = new Configuration();
        conf.setString("job.autosuspend.enabled", "true");
    }

    @Test
    void testDefaultsAreValid() {
        assertThat(AutoSuspendValidator.validate(conf)).isEmpty();
    }

    @Test
    void testNothingIsValidatedWhileDisabled() {
        conf.setString("job.autosuspend.enabled", "false");
        conf.setString("job.autosuspend.detectors", "unknown");

        assertThat(AutoSuspendValidator.validate(conf)).isEmpty();
    }

    @Test
    void testDetectors() {
        conf.setString("job.autosuspend.detectors", "");
        assertInvalid("job.autosuspend.detectors");

        conf.setString("job.autosuspend.detectors", "idle;unknown");
        assertInvalid("Invalid auto-suspend configuration");

        conf.setString("job.autosuspend.detectors", "idle");
        conf.setString("job.autosuspend.detector.mode", "some");
        assertInvalid("Invalid auto-suspend configuration");
    }

    @Test
    void testIdleDetector() {
        conf.setString("job.autosuspend.idle.duration", "0 s");
        assertInvalid("job.autosuspend.idle.duration");

        conf.setString("job.autosuspend.idle.duration", "10 min");
        conf.setString("job.autosuspend.idle.max-input-rate", "-1");
        assertInvalid("job.autosuspend.idle.max-input-rate");
    }

    @Test
    void testCronDetector() {
        conf.setString("job.autosuspend.detectors", "cron");
        assertInvalid("job.autosuspend.cron.expression");

        conf.setString("job.autosuspend.cron.expression", "every evening");
        assertInvalid("job.autosuspend.cron.expression");

        conf.setString("job.autosuspend.cron.expression", "0 0 20 ? * MON-FRI");
        assertThat(AutoSuspendValidator.validate(conf)).isEmpty();

        conf.setString("job.autosuspend.cron.timezone", "Europe/Nowhere");
        assertInvalid("job.autosuspend.cron.timezone");

        conf.setString("job.autosuspend.cron.timezone", "Europe/Bucharest");
        conf.setString("job.autosuspend.cron.window", "0 s");
        assertInvalid("job.autosuspend.cron.window");
    }

    @Test
    void testPrometheusDetector() {
        conf.setString("job.autosuspend.detectors", "prometheus");
        assertInvalid("job.autosuspend.prometheus.endpoint");

        conf.setString("job.autosuspend.prometheus.endpoint", "http://prometheus:9090");
        assertInvalid("job.autosuspend.prometheus.query");

        conf.setString("job.autosuspend.prometheus.query", "sum(up) == bool 0");
        assertThat(AutoSuspendValidator.validate(conf)).isEmpty();

        conf.setString("job.autosuspend.prometheus.timeout", "0 s");
        assertInvalid("job.autosuspend.prometheus.timeout");
    }

    @Test
    void testDurations() {
        conf.setString("job.autosuspend.stabilization.interval", "0 s");
        assertThat(AutoSuspendValidator.validate(conf)).isEmpty();

        conf.setString("job.autosuspend.expiration.duration", "0 s");
        assertInvalid("job.autosuspend.expiration.duration");

        conf.setString("job.autosuspend.expiration.duration", "5 d");
        conf.setString("job.autosuspend.expiration.action", "delete");
        assertInvalid("Invalid auto-suspend configuration");
    }

    private void assertInvalid(String expectedInMessage) {
        assertThat(AutoSuspendValidator.validate(conf))
                .hasValueSatisfying(error -> assertThat(error).contains(expectedInMessage));
    }
}
