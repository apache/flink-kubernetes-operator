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

/** Config options of the job auto-resume feature. */
public class AutoResumeOptions {

    public static final String AUTO_RESUME_CONF_PREFIX = "job.autoresume.";

    private static ConfigOptions.OptionBuilder autoResumeConfig(String key) {
        return ConfigOptions.key(AUTO_RESUME_CONF_PREFIX + key);
    }

    private static String operatorConfigKey(String key) {
        return AutoScalerOptions.OLD_K8S_OP_CONF_PREFIX + AUTO_RESUME_CONF_PREFIX + key;
    }

    public static final ConfigOption<Boolean> AUTO_RESUME_ENABLED =
            autoResumeConfig("enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withFallbackKeys(operatorConfigKey("enabled"))
                    .withDescription("Enable automatic resume of a suspended job.");

    public static final ConfigOption<List<TriggerType>> TRIGGERS =
            autoResumeConfig("triggers")
                    .enumType(TriggerType.class)
                    .asList()
                    .defaultValues()
                    .withFallbackKeys(operatorConfigKey("triggers"))
                    .withDescription(
                            "A (semicolon-separated) list of triggers deciding when the job is resumed.");

    public static final ConfigOption<TriggerMode> TRIGGER_MODE =
            autoResumeConfig("trigger.mode")
                    .enumType(TriggerMode.class)
                    .defaultValue(TriggerMode.ANY)
                    .withFallbackKeys(operatorConfigKey("trigger.mode"))
                    .withDescription(
                            "Whether any of the triggers is enough to resume the job, or all of them have to fire.");

    public static final ConfigOption<Boolean> MANUAL_SUSPEND_ENABLED =
            autoResumeConfig("manual-suspend.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withFallbackKeys(operatorConfigKey("manual-suspend.enabled"))
                    .withDescription(
                            "Also resume jobs that were suspended through the job state of the resource spec, not only automatically suspended ones.");

    public static final ConfigOption<Duration> STABILIZATION_INTERVAL =
            autoResumeConfig("stabilization.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withFallbackKeys(operatorConfigKey("stabilization.interval"))
                    .withDescription(
                            "Period after the job was suspended in which it is not resumed.");

    public static final ConfigOption<Duration> RECONCILE_INTERVAL =
            autoResumeConfig("reconcile.interval")
                    .durationType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("reconcile.interval"))
                    .withDescription(
                            "Interval at which a suspended job that can be resumed automatically is reconciled, if shorter than the reconcile interval of the operator. It bounds how long a trigger goes unnoticed.");

    public static final ConfigOption<String> CRON_EXPRESSION =
            autoResumeConfig("cron.expression")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("cron.expression"))
                    .withDescription(
                            "Cron expression in Quartz format (6 or 7 positions) at which the cron trigger resumes the job, for example 0 0 9 ? * MON-FRI.");

    public static final ConfigOption<String> CRON_TIMEZONE =
            autoResumeConfig("cron.timezone")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("cron.timezone"))
                    .withDescription(
                            "Time zone of the cron expression, for example Europe/Bucharest. Defaults to the time zone of the operator.");

    public static final ConfigOption<Duration> CRON_WINDOW =
            autoResumeConfig("cron.window")
                    .durationType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("cron.window"))
                    .withDescription(
                            "Time after a scheduled time during which the cron trigger still asks for the resume. Without it, a scheduled time counts until the job is resumed.");

    public static final ConfigOption<String> PROMETHEUS_ENDPOINT =
            autoResumeConfig("prometheus.endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("prometheus.endpoint"))
                    .withDescription(
                            "Address of the Prometheus server queried by the prometheus trigger, for example http://prometheus:9090.");

    public static final ConfigOption<String> PROMETHEUS_QUERY =
            autoResumeConfig("prometheus.query")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys(operatorConfigKey("prometheus.query"))
                    .withDescription(
                            "Instant query of the prometheus trigger. The job is resumed once the result holds a sample with a non-zero value.");

    public static final ConfigOption<Duration> PROMETHEUS_TIMEOUT =
            autoResumeConfig("prometheus.timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withFallbackKeys(operatorConfigKey("prometheus.timeout"))
                    .withDescription("Timeout of the query of the prometheus trigger.");

    /** The built-in triggers. */
    public enum TriggerType {
        CRON,
        PROMETHEUS
    }

    /** How the decisions of several triggers are combined. */
    public enum TriggerMode {
        ANY,
        ALL
    }
}
