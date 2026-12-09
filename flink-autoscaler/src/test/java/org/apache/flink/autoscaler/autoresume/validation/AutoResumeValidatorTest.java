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

package org.apache.flink.autoscaler.autoresume.validation;

import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link AutoResumeValidator}. */
class AutoResumeValidatorTest {

    private Configuration conf;

    @BeforeEach
    void setup() {
        conf = new Configuration();
        conf.setString("job.autoresume.enabled", "true");
        conf.setString("job.autoresume.triggers", "cron");
        conf.setString("job.autoresume.cron.expression", "0 0 9 ? * MON-FRI");
    }

    @Test
    void testValid() {
        assertThat(AutoResumeValidator.validate(conf)).isEmpty();
    }

    @Test
    void testNothingIsValidatedWhileDisabled() {
        conf.setString("job.autoresume.enabled", "false");
        conf.setString("job.autoresume.triggers", "unknown");

        assertThat(AutoResumeValidator.validate(conf)).isEmpty();
    }

    @Test
    void testTriggers() {
        conf.removeKey("job.autoresume.triggers");
        assertInvalid("job.autoresume.triggers");

        conf.setString("job.autoresume.triggers", "idle");
        assertInvalid("Invalid auto-resume configuration");

        conf.setString("job.autoresume.triggers", "cron");
        conf.setString("job.autoresume.trigger.mode", "some");
        assertInvalid("Invalid auto-resume configuration");
    }

    @Test
    void testCronTrigger() {
        conf.setString("job.autoresume.cron.expression", "every morning");
        assertInvalid("job.autoresume.cron.expression");

        conf.setString("job.autoresume.cron.expression", "0 0 9 ? * MON-FRI");
        conf.setString("job.autoresume.cron.timezone", "Europe/Nowhere");
        assertInvalid("job.autoresume.cron.timezone");

        conf.setString("job.autoresume.cron.timezone", "Europe/Bucharest");
        conf.setString("job.autoresume.cron.window", "-1 s");
        assertInvalid("job.autoresume.cron.window");
    }

    @Test
    void testPrometheusTrigger() {
        conf.setString("job.autoresume.triggers", "prometheus");
        assertInvalid("job.autoresume.prometheus.endpoint");

        conf.setString("job.autoresume.prometheus.endpoint", "prometheus");
        assertInvalid("job.autoresume.prometheus.endpoint");

        conf.setString("job.autoresume.prometheus.endpoint", "https://prometheus.example.com");
        assertInvalid("job.autoresume.prometheus.query");

        conf.setString("job.autoresume.prometheus.query", "sum(lag) > 0");
        assertThat(AutoResumeValidator.validate(conf)).isEmpty();
    }

    @Test
    void testDurations() {
        conf.setString("job.autoresume.stabilization.interval", "-1 s");
        assertInvalid("job.autoresume.stabilization.interval");

        conf.setString("job.autoresume.stabilization.interval", "0 s");
        conf.setString("job.autoresume.reconcile.interval", "0 s");
        assertInvalid("job.autoresume.reconcile.interval");

        conf.setString("job.autoresume.reconcile.interval", "15 s");
        assertThat(AutoResumeValidator.validate(conf)).isEmpty();
    }

    private void assertInvalid(String expectedInMessage) {
        assertThat(AutoResumeValidator.validate(conf))
                .hasValueSatisfying(error -> assertThat(error).contains(expectedInMessage));
    }
}
