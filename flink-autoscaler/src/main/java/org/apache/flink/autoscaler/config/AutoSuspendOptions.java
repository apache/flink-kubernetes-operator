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

package org.apache.flink.autoscaler.config;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import java.time.Duration;
import java.util.List;

/** Config options of the job auto-suspend feature. */
public class AutoSuspendOptions {

    public static final String AUTO_SUSPEND_CONF_PREFIX = "job.autosuspend.";

    private static ConfigOptions.OptionBuilder autoSuspendConfig(String key) {
        return ConfigOptions.key(AUTO_SUSPEND_CONF_PREFIX + key);
    }

    private static String operatorConfigKey(String key) {
        return AutoScalerOptions.OLD_K8S_OP_CONF_PREFIX + AUTO_SUSPEND_CONF_PREFIX + key;
    }

    public static final ConfigOption<Boolean> AUTO_SUSPEND_ENABLED =
            autoSuspendConfig("enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withFallbackKeys(operatorConfigKey("enabled"))
                    .withDescription(
                            "Enable automatic suspension of the job. A suspended job keeps its state and releases its cluster.");

    public static final ConfigOption<List<DetectorType>> DETECTORS =
            autoSuspendConfig("detectors")
                    .enumType(DetectorType.class)
                    .asList()
                    .defaultValues(DetectorType.IDLE)
                    .withFallbackKeys(operatorConfigKey("detectors"))
                    .withDescription(
                            "A (semicolon-separated) list of detectors deciding when the job is suspended.");

    public static final ConfigOption<DetectorMode> DETECTOR_MODE =
            autoSuspendConfig("detector.mode")
                    .enumType(DetectorMode.class)
                    .defaultValue(DetectorMode.ALL)
                    .withFallbackKeys(operatorConfigKey("detector.mode"))
                    .withDescription(
                            "Whether all of the detectors have to agree to suspend the job, or any of them is enough.");

    public static final ConfigOption<Duration> STABILIZATION_INTERVAL =
            autoSuspendConfig("stabilization.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withFallbackKeys(operatorConfigKey("stabilization.interval"))
                    .withDescription(
                            "Period after the job started running in which it is not suspended.");

    public static final ConfigOption<Duration> EXPIRATION_DURATION =
            autoSuspendConfig("expiration.duration")
                    .durationType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("expiration.duration"))
                    .withDescription(
                            "Time an automatically suspended job may stay suspended. Unlimited by default.");

    public static final ConfigOption<ExpirationAction> EXPIRATION_ACTION =
            autoSuspendConfig("expiration.action")
                    .enumType(ExpirationAction.class)
                    .defaultValue(ExpirationAction.WARN)
                    .withFallbackKeys(operatorConfigKey("expiration.action"))
                    .withDescription(
                            "What happens to a job that stayed suspended longer than the expiration duration: report it with an event, or resume it.");

    public static final ConfigOption<Duration> IDLE_DURATION =
            autoSuspendConfig("idle.duration")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(30))
                    .withFallbackKeys(operatorConfigKey("idle.duration"))
                    .withDescription(
                            "Time all sources must be idle before the idle detector suspends the job.");

    public static final ConfigOption<Double> IDLE_MAX_INPUT_RATE =
            autoSuspendConfig("idle.max-input-rate")
                    .doubleType()
                    .defaultValue(0.)
                    .withFallbackKeys(operatorConfigKey("idle.max-input-rate"))
                    .withDescription(
                            "Input rate (records per second) up to which a source without pending records counts as idle.");

    public static final ConfigOption<String> CRON_EXPRESSION =
            autoSuspendConfig("cron.expression")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("cron.expression"))
                    .withDescription(
                            "Cron expression in Quartz format (6 or 7 positions) at which the cron detector suspends the job, for example 0 0 20 ? * MON-FRI.");

    public static final ConfigOption<String> CRON_TIMEZONE =
            autoSuspendConfig("cron.timezone")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("cron.timezone"))
                    .withDescription(
                            "Time zone of the cron expression, for example Europe/Bucharest. Defaults to the time zone of the operator.");

    public static final ConfigOption<Duration> CRON_WINDOW =
            autoSuspendConfig("cron.window")
                    .durationType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("cron.window"))
                    .withDescription(
                            "Time after a scheduled time during which the cron detector still asks for the suspension. Without it, a scheduled time counts until the job is suspended.");

    public static final ConfigOption<String> PROMETHEUS_ENDPOINT =
            autoSuspendConfig("prometheus.endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("prometheus.endpoint"))
                    .withDescription(
                            "Address of the Prometheus server queried by the prometheus detector, for example http://prometheus:9090.");

    public static final ConfigOption<String> PROMETHEUS_QUERY =
            autoSuspendConfig("prometheus.query")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("prometheus.query"))
                    .withDescription(
                            "Instant query of the prometheus detector. The job is suspended while the result holds a sample with a non-zero value.");

    public static final ConfigOption<Duration> PROMETHEUS_TIMEOUT =
            autoSuspendConfig("prometheus.timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withFallbackKeys(operatorConfigKey("prometheus.timeout"))
                    .withDescription("Timeout of the query of the prometheus detector.");

    /** The built-in detectors. */
    public enum DetectorType {
        IDLE,
        CRON,
        PROMETHEUS
    }

    /** How the decisions of several detectors are combined. */
    public enum DetectorMode {
        ALL,
        ANY
    }

    /** What happens to a job that stayed suspended for too long. */
    public enum ExpirationAction {
        WARN,
        RESUME
    }
}
