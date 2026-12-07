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

import org.apache.flink.autoscaler.config.AutoResumeOptions.TriggerType;
import org.apache.flink.autoscaler.prometheus.PrometheusClient;
import org.apache.flink.autoscaler.utils.CalendarUtils;
import org.apache.flink.configuration.Configuration;

import java.util.Optional;
import java.util.stream.Stream;

import static org.apache.flink.autoscaler.config.AutoResumeOptions.AUTO_RESUME_ENABLED;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_EXPRESSION;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_TIMEZONE;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_WINDOW;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.PROMETHEUS_ENDPOINT;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.PROMETHEUS_QUERY;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.PROMETHEUS_TIMEOUT;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.RECONCILE_INTERVAL;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.STABILIZATION_INTERVAL;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.TRIGGERS;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.TRIGGER_MODE;
import static org.apache.flink.autoscaler.jobstate.JobStateValidationUtils.validateNotNegative;
import static org.apache.flink.autoscaler.jobstate.JobStateValidationUtils.validatePositive;

/** Validator for the configuration of the job auto-resume feature. */
public class AutoResumeValidator {

    public static Optional<String> validate(Configuration conf) {
        try {
            if (!conf.get(AUTO_RESUME_ENABLED)) {
                return Optional.empty();
            }
            // Reading the enum option fails on a value that is not one of the constants
            conf.get(TRIGGER_MODE);
            var triggers = conf.get(TRIGGERS);
            if (triggers.isEmpty()) {
                return Optional.of(
                        String.format("At least one trigger is needed in %s", TRIGGERS.key()));
            }

            var errors =
                    Stream.of(
                            validateNotNegative(conf, STABILIZATION_INTERVAL),
                            validatePositive(conf, RECONCILE_INTERVAL));
            if (triggers.contains(TriggerType.CRON)) {
                errors =
                        Stream.concat(
                                errors,
                                Stream.of(
                                        CalendarUtils.validateCron(
                                                CRON_EXPRESSION.key(),
                                                conf.get(CRON_EXPRESSION),
                                                CRON_TIMEZONE.key(),
                                                conf.get(CRON_TIMEZONE)),
                                        validatePositive(conf, CRON_WINDOW)));
            }
            if (triggers.contains(TriggerType.PROMETHEUS)) {
                errors =
                        Stream.concat(
                                errors,
                                Stream.of(
                                        PrometheusClient.validate(
                                                PROMETHEUS_ENDPOINT.key(),
                                                conf.get(PROMETHEUS_ENDPOINT),
                                                PROMETHEUS_QUERY.key(),
                                                conf.get(PROMETHEUS_QUERY)),
                                        validatePositive(conf, PROMETHEUS_TIMEOUT)));
            }
            return errors.flatMap(Optional::stream).findFirst();
        } catch (IllegalArgumentException e) {
            return Optional.of("Invalid auto-resume configuration: " + e.getMessage());
        }
    }
}
