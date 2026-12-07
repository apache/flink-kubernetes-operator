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

import org.apache.flink.autoscaler.config.AutoSuspendOptions.DetectorType;
import org.apache.flink.autoscaler.prometheus.PrometheusClient;
import org.apache.flink.autoscaler.utils.CalendarUtils;
import org.apache.flink.configuration.Configuration;

import java.util.Optional;
import java.util.stream.Stream;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.AUTO_SUSPEND_ENABLED;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_EXPRESSION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_TIMEZONE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_WINDOW;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTORS;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.DETECTOR_MODE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.EXPIRATION_ACTION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.EXPIRATION_DURATION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.IDLE_DURATION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.IDLE_MAX_INPUT_RATE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_ENDPOINT;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_QUERY;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_TIMEOUT;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.STABILIZATION_INTERVAL;
import static org.apache.flink.autoscaler.jobstate.JobStateValidationUtils.validateNotNegative;
import static org.apache.flink.autoscaler.jobstate.JobStateValidationUtils.validatePositive;

/** Validator for the configuration of the job auto-suspend feature. */
public class AutoSuspendValidator {

    public static Optional<String> validate(Configuration conf) {
        try {
            if (!conf.get(AUTO_SUSPEND_ENABLED)) {
                return Optional.empty();
            }
            // Reading the enum options fails on values that are not one of the constants
            conf.get(DETECTOR_MODE);
            conf.get(EXPIRATION_ACTION);
            var detectors = conf.get(DETECTORS);
            if (detectors.isEmpty()) {
                return Optional.of(
                        String.format("At least one detector is needed in %s", DETECTORS.key()));
            }

            var errors =
                    Stream.of(
                            validateNotNegative(conf, STABILIZATION_INTERVAL),
                            validatePositive(conf, EXPIRATION_DURATION));
            if (detectors.contains(DetectorType.IDLE)) {
                errors =
                        Stream.concat(
                                errors,
                                Stream.of(
                                        validatePositive(conf, IDLE_DURATION),
                                        conf.get(IDLE_MAX_INPUT_RATE) < 0
                                                ? Optional.of(
                                                        IDLE_MAX_INPUT_RATE.key()
                                                                + " must not be negative")
                                                : Optional.<String>empty()));
            }
            if (detectors.contains(DetectorType.CRON)) {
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
            if (detectors.contains(DetectorType.PROMETHEUS)) {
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
            return Optional.of("Invalid auto-suspend configuration: " + e.getMessage());
        }
    }
}
