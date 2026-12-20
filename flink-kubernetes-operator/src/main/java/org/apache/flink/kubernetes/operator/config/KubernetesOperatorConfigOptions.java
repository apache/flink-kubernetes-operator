/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.operator.config;

import org.apache.flink.annotation.docs.Documentation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.kubernetes.operator.api.status.CheckpointType;

import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.javaoperatorsdk.operator.api.config.ConfigurationService;
import io.javaoperatorsdk.operator.api.config.LeaderElectionConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Constants;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** This class holds configuration constants used by flink operator. */
public class KubernetesOperatorConfigOptions {

    public static final String K8S_OP_CONF_PREFIX = "kubernetes.operator.";

    private static final String DEFAULT_CONF_PREFIX = K8S_OP_CONF_PREFIX + "default-configuration.";
    public static final String VERSION_CONF_PREFIX = DEFAULT_CONF_PREFIX + "flink-version.";
    public static final String FLINK_VERSION_GREATER_THAN_SUFFIX = "+";
    public static final String NAMESPACE_CONF_PREFIX = DEFAULT_CONF_PREFIX + "namespace.";

    /**
     * System options that are read inside the reconcile loop and therefore pick up dynamic
     * ConfigMap updates on the next cycle.
     */
    public static final String SECTION_SYSTEM_RECONCILE = "system_reconcile";

    /**
     * System options that are read once at operator startup (JOSDK plumbing, leader election,
     * watched namespaces) and require an operator restart to take effect.
     */
    public static final String SECTION_SYSTEM_STARTUP = "system_startup";

    /**
     * Umbrella string kept for backwards compatibility. New options should pick {@link
     * #SECTION_SYSTEM_RECONCILE} or {@link #SECTION_SYSTEM_STARTUP} instead.
     */
    public static final String SECTION_SYSTEM = "system";

    /**
     * Advanced options that influence behavior inside the reconcile loop (observer cadence, event
     * caps, deletion semantics, label selectors, ingress management, savepoint history thresholds).
     */
    public static final String SECTION_ADVANCED_RECONCILE = "system_advanced_reconcile";

    /**
     * Advanced options that govern operator subsystems and are read once at operator startup
     * (dynamic config watcher, cache, health probe, canary, cluster resource view, termination,
     * informer error handling). Require an operator restart to take effect.
     */
    public static final String SECTION_ADVANCED_STARTUP = "system_advanced_startup";

    /**
     * Umbrella string kept for backwards compatibility. New options should pick {@link
     * #SECTION_ADVANCED_RECONCILE} or {@link #SECTION_ADVANCED_STARTUP} instead.
     */
    public static final String SECTION_ADVANCED = "system_advanced";

    public static final String SECTION_DYNAMIC = "dynamic";

    /**
     * Options of the blue/green deployments, read from the {@code spec.configuration} map of the
     * {@code FlinkBlueGreenDeployment} resource rather than from the operator configuration.
     */
    public static final String SECTION_BLUEGREEN = "bluegreen";

    public static ConfigOptions.OptionBuilder operatorConfig(String key) {
        return ConfigOptions.key(K8S_OP_CONF_PREFIX + key);
    }

    public static String operatorConfigKey(String key) {
        return K8S_OP_CONF_PREFIX + key;
    }

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_RECONCILE_INTERVAL =
            operatorConfig("reconcile.interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(60))
                    .withDeprecatedKeys(K8S_OP_CONF_PREFIX + "reconciler.reschedule.interval")
                    .withDescription(
                            "The interval for the controller to reschedule the reconcile process.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_OBSERVER_REST_READY_DELAY =
            operatorConfig("observer.rest-ready.delay")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDescription(
                            "Delay between the JobManager REST port becoming accessible and the first readiness check of the REST API, and the interval between checks until the API answers.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Integer> OPERATOR_RECONCILE_PARALLELISM =
            operatorConfig("reconcile.parallelism")
                    .intType()
                    .defaultValue(ConfigurationService.DEFAULT_RECONCILIATION_THREADS_NUMBER)
                    .withDeprecatedKeys(operatorConfigKey("reconciler.max.parallelism"))
                    .withDescription(
                            "The maximum number of threads running the reconciliation loop. Use -1 for infinite.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_OBSERVER_PROGRESS_CHECK_INTERVAL =
            operatorConfig("observer.progress-check.interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDescription(
                            "The interval for observing status for in-progress operations such as deployment and savepoints.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> OPERATOR_SAVEPOINT_TRIGGER_GRACE_PERIOD =
            operatorConfig("savepoint.trigger.grace-period")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDeprecatedKeys(
                            operatorConfigKey("observer.savepoint.trigger.grace-period"))
                    .withDescription(
                            "The interval before a savepoint trigger attempt is marked as unsuccessful.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> OPERATOR_CHECKPOINT_TRIGGER_GRACE_PERIOD =
            operatorConfig("checkpoint.trigger.grace-period")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDescription(
                            "The interval before a checkpoint trigger attempt is marked as unsuccessful.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_FLINK_CLIENT_TIMEOUT =
            operatorConfig("flink.client.timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDeprecatedKeys(operatorConfigKey("observer.flink.client.timeout"))
                    .withDescription(
                            "The timeout for the observer to wait the flink rest client to return.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_FLINK_CLIENT_CANCEL_TIMEOUT =
            operatorConfig("flink.client.cancel.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDeprecatedKeys(operatorConfigKey("reconciler.flink.cancel.job.timeout"))
                    .withDescription(
                            "The timeout for the reconciler to wait for flink to cancel job.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_RESOURCE_CLEANUP_TIMEOUT =
            operatorConfig("resource.cleanup.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDeprecatedKeys(
                            operatorConfigKey("reconciler.flink.cluster.shutdown.timeout"))
                    .withDescription(
                            "The timeout for the resource clean up to wait for flink to shutdown cluster. "
                                    + "It is also the time after which an in-progress job cancellation is "
                                    + "considered stuck during upgrades and deletion.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Boolean> OPERATOR_RESOURCE_CLEANUP_FORCE_DELETE_STUCK_PODS =
            operatorConfig("resource.cleanup.force-delete-stuck-pods.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to force delete (grace period 0) the JobManager/TaskManager pods that are "
                                    + "still Terminating past their deletion deadline (e.g. stuck due to their node "
                                    + "becoming unreachable) while waiting for the cluster resources to be deleted. "
                                    + "Stuck pods are force deleted once, after half of resource.cleanup.timeout has "
                                    + "elapsed. Pods whose termination grace period is longer than that are left "
                                    + "alone, increase resource.cleanup.timeout for those.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_RESOURCE_CLEANUP_FINALIZER_TIMEOUT =
            operatorConfig("resource.cleanup.finalizer.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(120))
                    .withDescription(
                            "Maximum amount of time after the deletion of a resource that a failing cleanup "
                                    + "is retried. After this the operator gives up and removes the finalizer. "
                                    + "Without this a resource whose cleanup can never succeed (e.g. a pod stuck "
                                    + "Terminating) would stay in Terminating state forever, blocking any future "
                                    + "redeploy under the same name. Resources may be orphaned when this happens and "
                                    + "require manual cleanup. Set to 0 to never give up, the cleanup is then only "
                                    + "retried according to the kubernetes.operator.retry.* settings.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_JOB_SUBMISSION_TIMEOUT =
            operatorConfig("job.submission.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription("The timeout for session job submissions.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> DEPLOYMENT_ROLLBACK_ENABLED =
            operatorConfig("deployment.rollback.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to enable rolling back failed deployment upgrades.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> DEPLOYMENT_READINESS_TIMEOUT =
            operatorConfig("deployment.readiness.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription(
                            "The timeout for deployments to become ready/stable "
                                    + "before being rolled back if rollback is enabled.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<String> OPERATOR_USER_ARTIFACTS_BASE_DIR =
            operatorConfig("user.artifacts.base.dir")
                    .stringType()
                    .defaultValue("/opt/flink/artifacts")
                    .withDescription("The base dir to put the session job artifacts.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> JOB_UPGRADE_IGNORE_PENDING_SAVEPOINT =
            operatorConfig("job.upgrade.ignore-pending-savepoint")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to ignore pending savepoint during job upgrade.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> JOB_UPGRADE_INPLACE_SCALING_ENABLED =
            operatorConfig("job.upgrade.inplace-scaling.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to enable inplace scaling for Flink 1.18+ using the resource requirements API. On failure or earlier Flink versions it falls back to regular full redeployment.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> JOB_PARALLELISM_DERIVE_FROM_REPLICAS =
            operatorConfig("job.parallelism.derive-from-replicas")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether, in standalone mode, the job parallelism is derived from the TaskManager replicas times the number of task slots when the TaskManager replicas are set, ignoring the job parallelism. If false, a job parallelism larger than 0 is used as is and the remaining slots stay free, for example as standby capacity. Has no effect in native mode, where slotmanager.redundant-taskmanager-num can be used instead.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Boolean> OPERATOR_DYNAMIC_CONFIG_ENABLED =
            operatorConfig("dynamic.config.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to enable on-the-fly config changes through the operator configmap.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_DYNAMIC_CONFIG_CHECK_INTERVAL =
            operatorConfig("dynamic.config.check.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription("Time interval for checking config changes.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_CONFIG_CACHE_TIMEOUT =
            operatorConfig("config.cache.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription("Expiration time for cached configs.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Integer> OPERATOR_CONFIG_CACHE_SIZE =
            operatorConfig("config.cache.size")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Max config cache size.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_JM_DEPLOYMENT_RECOVERY_ENABLED =
            operatorConfig("jm-deployment-recovery.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDeprecatedKeys(
                            operatorConfigKey("reconciler.jm-deployment-recovery.enabled"))
                    .withDescription(
                            "Whether to enable recovery of missing/deleted jobmanager deployments.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_JOB_SAVEPOINT_DISPOSE_ON_DELETE =
            operatorConfig("savepoint.dispose-on-delete")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Savepoint data for FlinkStateSnapshot resources created by the operator during upgrades and periodic savepoints will be disposed of automatically when the generated Kubernetes resource is deleted.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<SavepointFormatType> OPERATOR_SAVEPOINT_FORMAT_TYPE =
            operatorConfig("savepoint.format.type")
                    .enumType(SavepointFormatType.class)
                    .defaultValue(SavepointFormatType.DEFAULT)
                    .withDescription(
                            "Type of the binary format in which a savepoint should be taken.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<CheckpointType> OPERATOR_CHECKPOINT_TYPE =
            operatorConfig("checkpoint.type")
                    .enumType(CheckpointType.class)
                    .defaultValue(CheckpointType.FULL)
                    .withDescription("Type of checkpoint.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_SAVEPOINT_CLEANUP_ENABLED =
            operatorConfig("savepoint.cleanup.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            String.format(
                                    "Whether to enable clean up of savepoint FlinkStateSnapshot resources. Savepoint state will be disposed of as well if the snapshot CR spec is configured as such. For automatic savepoints this can be configured via the %s config option.",
                                    OPERATOR_JOB_SAVEPOINT_DISPOSE_ON_DELETE.key()));

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Integer> OPERATOR_SAVEPOINT_HISTORY_MAX_COUNT =
            operatorConfig("savepoint.history.max.count")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "Maximum number of savepoint FlinkStateSnapshot resources entries to retain.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_SAVEPOINT_HISTORY_MAX_COUNT_THRESHOLD =
            ConfigOptions.key(OPERATOR_SAVEPOINT_HISTORY_MAX_COUNT.key() + ".threshold")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Maximum number threshold of savepoint FlinkStateSnapshot resources to retain.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> OPERATOR_SAVEPOINT_HISTORY_MAX_AGE =
            operatorConfig("savepoint.history.max.age")
                    .durationType()
                    .defaultValue(Duration.ofHours(24))
                    .withDescription(
                            "Maximum age for savepoint FlinkStateSnapshot resources to retain. Due to lazy clean-up, the most recent savepoint may live longer than the max age.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Duration> OPERATOR_SAVEPOINT_HISTORY_MAX_AGE_THRESHOLD =
            ConfigOptions.key(OPERATOR_SAVEPOINT_HISTORY_MAX_AGE.key() + ".threshold")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Maximum age threshold for FlinkStateSnapshot resources to retain.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Boolean> OPERATOR_EXCEPTION_STACK_TRACE_ENABLED =
            operatorConfig("exception.stacktrace.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enable exception stacktrace to be included in CR status error field.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_EXCEPTION_STACK_TRACE_MAX_LENGTH =
            operatorConfig("exception.stacktrace.max.length")
                    .intType()
                    .defaultValue(2048)
                    .withDescription(
                            "Maximum length of stacktrace to be included in CR status error field.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_EXCEPTION_FIELD_MAX_LENGTH =
            operatorConfig("exception.field.max.length")
                    .intType()
                    .defaultValue(2048)
                    .withDescription(
                            "Maximum length of each exception field including stack trace to be included in CR status error field.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_EXCEPTION_THROWABLE_LIST_MAX_COUNT =
            operatorConfig("exception.throwable.list.max.count")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Maximum number of throwable to be included in CR status error field.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Map<String, String>> OPERATOR_EXCEPTION_LABEL_MAPPER =
            operatorConfig("exception.label.mapper")
                    .mapType()
                    .defaultValue(new HashMap<>())
                    .withDescription(
                            "Key-Value pair where key is the REGEX to filter through the exception messages and value is the string to be included in CR status error label field if the REGEX matches. Expected format: headerKey1:headerValue1,headerKey2:headerValue2.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Map<String, String>> JAR_ARTIFACT_HTTP_HEADER =
            operatorConfig("user.artifacts.http.header")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "Custom HTTP header for HttpArtifactFetcher. The header will be applied when getting the session job artifacts. "
                                    + "Expected format: headerKey1:headerValue1,headerKey2:headerValue2.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<List<String>> JAR_URI_ALLOWED_SCHEMES =
            operatorConfig("user.artifacts.allowed-schemes")
                    .stringType()
                    .asList()
                    .defaultValues("https")
                    .withDescription(
                            "Comma separated list of URI schemes that are allowed for the FlinkSessionJob jarURI. "
                                    + "Only 'https' is allowed by default. Operators that need to fetch artifacts "
                                    + "via other schemes (such as 's3' or 'hdfs') can extend this list. "
                                    + "Scheme matching is case-insensitive.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Boolean> JAR_URI_DISALLOW_RESTRICTED_HOSTS =
            operatorConfig("user.artifacts.disallow-restricted-hosts")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "If enabled, FlinkSessionJob jarURI hosts that resolve to loopback, link-local, "
                                    + "site-local, wildcard or multicast addresses are rejected during validation. "
                                    + "Disable only if the operator legitimately needs to fetch from such addresses.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> JAR_FETCH_SOCKET_TIMEOUT =
            operatorConfig("user.artifacts.http.socket-timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "The connect and socket read timeout for downloading a FlinkSessionJob jarURI "
                                    + "over http(s). Bounds how long the reconcile thread can be blocked "
                                    + "establishing the connection, or waiting for the next byte, from an "
                                    + "unresponsive artifact host.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> JAR_FETCH_TOTAL_TIMEOUT =
            operatorConfig("user.artifacts.http.total-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription(
                            "The total wall-clock budget for downloading a FlinkSessionJob jarURI over "
                                    + "http(s), covering all redirects and the full body transfer. Unlike "
                                    + "the socket timeout, this bounds the overall download even against "
                                    + "a slow host that keeps trickling data fast enough to avoid tripping "
                                    + "it.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<MemorySize> JAR_ARTIFACT_MAX_SIZE =
            operatorConfig("user.artifacts.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(1024))
                    .withDescription(
                            "The maximum size of a FlinkSessionJob jarURI artifact fetched over http(s). "
                                    + "The download is rejected once it exceeds this size, whether or not the "
                                    + "server declares a Content-Length up front.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> SNAPSHOT_RESOURCE_ENABLED =
            operatorConfig("snapshot.resource.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Create new FlinkStateSnapshot resources for storing snapshots. "
                                    + "Disable if you wish to use the deprecated mode and save snapshot results to "
                                    + "FlinkDeployment/FlinkSessionJob status fields. The Operator will fallback to "
                                    + "legacy mode during runtime if the CRD is not found, "
                                    + "even if this value is true.");

    @Documentation.Section(SECTION_SYSTEM_RECONCILE)
    public static final ConfigOption<Duration> SNAPSHOT_CLEANUP_TIMEOUT =
            operatorConfig("snapshot.cleanup.timeout")
                    .durationType()
                    .defaultValue(Duration.ofHours(1))
                    .withDescription(
                            "Maximum time the operator keeps trying to clean up a FlinkStateSnapshot "
                                    + "after its deletion was requested, measured from the deletion "
                                    + "timestamp. While the savepoint is still in progress or its "
                                    + "disposal keeps failing, the cleanup is retried once per reconcile "
                                    + "interval. Past the timeout the resource is released anyway and a "
                                    + "CleanupFailed warning event names the savepoint path that may be "
                                    + "left behind. Zero disables the limit.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<String> PERIODIC_SAVEPOINT_INTERVAL =
            operatorConfig("periodic.savepoint.interval")
                    .stringType()
                    .defaultValue("")
                    .withDescription(
                            "Option to enable automatic savepoint triggering. Can be specified "
                                    + "either as a Duration type (i.e. '10m') or as a cron expression "
                                    + "in Quartz format (6 or 7 positions, see "
                                    + "http://www.quartz-scheduler.org/documentation/quartz-2.3.0/tutorials/crontrigger.html)."
                                    + "The triggering schedule is not guaranteed, savepoints will be "
                                    + "triggered as part of the regular reconcile loop. "
                                    + "WARNING: not intended to be used together with the cron-based "
                                    + "periodic savepoint triggering");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<String> PERIODIC_CHECKPOINT_INTERVAL =
            operatorConfig("periodic.checkpoint.interval")
                    .stringType()
                    .defaultValue("")
                    .withDescription(
                            "Option to enable automatic checkpoint triggering. Can be specified "
                                    + "either as a Duration type (i.e. '10m') or as a cron expression "
                                    + "in Quartz format (6 or 7 positions, see "
                                    + "http://www.quartz-scheduler.org/documentation/quartz-2.3.0/tutorials/crontrigger.html)."
                                    + "The triggering schedule is not guaranteed, checkpoints will "
                                    + "be triggered as part of the regular reconcile loop. "
                                    + "NOTE: checkpoints are generally managed by Flink. This "
                                    + "setting isn't meant to replace Flink's checkpoint settings, "
                                    + "but to complement them in special cases. For instance, a "
                                    + "full checkpoint might need to be occasionally triggered to "
                                    + "break the chain of incremental checkpoints and consolidate "
                                    + "the partial incremental files. "
                                    + "WARNING: not intended to be used together with the cron-based "
                                    + "periodic checkpoint triggering");

    @SuppressWarnings("unused")
    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<String> PLUGINS_LISTENERS_CLASS =
            operatorConfig("plugins.listeners.<listener-name>.class")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Custom plugins listener class, 'listener-name' is the name of the plugin listener, and its value is a fully qualified class name.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<String> OPERATOR_WATCHED_NAMESPACES =
            operatorConfig("watched.namespaces")
                    .stringType()
                    .defaultValue(Constants.WATCH_ALL_NAMESPACES)
                    .withDescription(
                            "Comma separated list of namespaces the operator monitors for custom resources.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<String> OPERATOR_LABEL_SELECTOR =
            operatorConfig("label.selector")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Label selector of the custom resources to be watched. Please see "
                                    + "https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/#label-selectors for the format supported.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Boolean> OPERATOR_DYNAMIC_NAMESPACES_ENABLED =
            operatorConfig("dynamic.namespaces.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enables the operator to dynamically update the list of namespaces it watches. Requires dynamic.config.enabled to be set to true.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_RETRY_INITIAL_INTERVAL =
            operatorConfig("retry.initial.interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withDescription("Initial interval of retries on unhandled controller errors.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_RETRY_MAX_INTERVAL =
            operatorConfig("retry.max.interval")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("Max interval of retries on unhandled controller errors.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Double> OPERATOR_RETRY_INTERVAL_MULTIPLIER =
            operatorConfig("retry.interval.multiplier")
                    .doubleType()
                    .defaultValue(1.5)
                    .withDescription(
                            "Interval multiplier of retries on unhandled controller errors.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Integer> OPERATOR_RETRY_MAX_ATTEMPTS =
            operatorConfig("retry.max.attempts")
                    .intType()
                    .defaultValue(15)
                    .withDescription("Max attempts of retries on unhandled controller errors.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_RATE_LIMITER_PERIOD =
            operatorConfig("rate-limiter.refresh-period")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(15))
                    .withDescription("Operator rate limiter refresh period for each resource.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Integer> OPERATOR_RATE_LIMITER_LIMIT =
            operatorConfig("rate-limiter.limit")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "Max number of reconcile loops triggered within the rate limiter refresh period for each resource. Setting the limit <= 0 disables the limiter.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_JOB_UPGRADE_LAST_STATE_FALLBACK_ENABLED =
            operatorConfig("job.upgrade.last-state-fallback.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Enables last-state fallback for savepoint upgrade mode. When the job is not running thus savepoint cannot be triggered but HA metadata is available for last state restore the operator can initiate the upgrade process when the flag is enabled.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> OPERATOR_JOB_UPGRADE_LAST_STATE_CHECKPOINT_MAX_AGE =
            operatorConfig("job.upgrade.last-state.max.allowed.checkpoint.age")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Max allowed checkpoint age for initiating last-state upgrades on running jobs. If a checkpoint is not available within the desired age (and nothing in progress) a savepoint will be triggered.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_JOB_UPGRADE_LAST_STATE_CANCEL_JOB =
            operatorConfig("job.upgrade.last-state.job-cancel.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Cancel jobs during last-state upgrade. This config is ignored for session jobs where cancel is the only mechanism to perform this type of upgrade.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Boolean> OPERATOR_HEALTH_PROBE_ENABLED =
            operatorConfig("health.probe.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Enables health probe for the kubernetes operator.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Integer> OPERATOR_HEALTH_PROBE_PORT =
            operatorConfig("health.probe.port")
                    .intType()
                    .defaultValue(8085)
                    .withDescription("The port the health probe will use to expose the status.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_HEALTH_PROBE_INFORMER_STALE_TIMEOUT =
            operatorConfig("health.probe.informer.stale-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(15))
                    .withDescription(
                            "How long an informer may go without receiving any watch event or bookmark before the health probe reports it stale and fails. A healthy watch receives a bookmark from the API server about once a minute when the API server serves it from its watch cache, which is the default. Without the watch cache bookmarks only follow the etcd progress notifications, 10 minutes apart by default, so keep the timeout above that. Set to 0 to disable the check.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Boolean> OPERATOR_STOP_ON_INFORMER_ERROR =
            operatorConfig("startup.stop-on-informer-error")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether informer errors should stop operator startup. If false, the startup will ignore recoverable errors, caused for example by RBAC issues and will retry periodically.");

    public static final int DEFAULT_TERMINATION_TIMEOUT_SECONDS = 10;

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_TERMINATION_TIMEOUT =
            operatorConfig("termination.timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(DEFAULT_TERMINATION_TIMEOUT_SECONDS))
                    .withDescription(
                            "Operator shutdown timeout before reconciliation threads are killed.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_CLUSTER_HEALTH_CHECK_ENABLED =
            operatorConfig("cluster.health-check.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to enable health check for clusters.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> OPERATOR_CLUSTER_HEALTH_CHECK_RESTARTS_WINDOW =
            operatorConfig("cluster.health-check.restarts.window")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(2))
                    .withDescription(
                            "The duration of the time window where job restart count measured.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Integer> OPERATOR_CLUSTER_HEALTH_CHECK_RESTARTS_THRESHOLD =
            operatorConfig("cluster.health-check.restarts.threshold")
                    .intType()
                    .defaultValue(64)
                    .withDescription(
                            "The threshold which is checked against job restart count within a configured window. "
                                    + "If the restart count is reaching the threshold then full cluster restart is initiated.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean>
            OPERATOR_CLUSTER_HEALTH_CHECK_CHECKPOINT_PROGRESS_ENABLED =
                    operatorConfig("cluster.health-check.checkpoint-progress.enabled")
                            .booleanType()
                            .defaultValue(true)
                            .withDescription(
                                    "Whether to enable checkpoint progress health check for clusters.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration>
            OPERATOR_CLUSTER_HEALTH_CHECK_CHECKPOINT_PROGRESS_WINDOW =
                    operatorConfig("cluster.health-check.checkpoint-progress.window")
                            .durationType()
                            .noDefaultValue()
                            .withDescription(
                                    "If no checkpoints are completed within the defined time window, the job is considered unhealthy. The minimum window size is `max(checkpointingInterval, checkpointTimeout) * (tolerableCheckpointFailures + 2)`, which also serves as the default value when checkpointing is enabled. For example with checkpoint interval 10 minutes and 0 tolerable failures, the default progress check window will be 20 minutes.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_JOB_RESTART_FAILED =
            operatorConfig("job.restart.failed")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to restart failed jobs.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Boolean> OPERATOR_LEADER_ELECTION_ENABLED =
            operatorConfig("leader-election.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enable leader election for the operator to allow running standby instances.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<String> OPERATOR_LEADER_ELECTION_LEASE_NAME =
            operatorConfig("leader-election.lease-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Leader election lease name, must be unique for leases in the same namespace.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_LEADER_ELECTION_LEASE_DURATION =
            operatorConfig("leader-election.lease-duration")
                    .durationType()
                    .defaultValue(LeaderElectionConfiguration.LEASE_DURATION_DEFAULT_VALUE)
                    .withDescription("Leader election lease duration.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_LEADER_ELECTION_RENEW_DEADLINE =
            operatorConfig("leader-election.renew-deadline")
                    .durationType()
                    .defaultValue(LeaderElectionConfiguration.RENEW_DEADLINE_DEFAULT_VALUE)
                    .withDescription("Leader election renew deadline.");

    @Documentation.Section(SECTION_SYSTEM_STARTUP)
    public static final ConfigOption<Duration> OPERATOR_LEADER_ELECTION_RETRY_PERIOD =
            operatorConfig("leader-election.retry-period")
                    .durationType()
                    .defaultValue(LeaderElectionConfiguration.RETRY_PERIOD_DEFAULT_VALUE)
                    .withDescription("Leader election retry period.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Duration> OPERATOR_JM_SHUTDOWN_TTL =
            operatorConfig("jm-deployment.shutdown-ttl")
                    .durationType()
                    .defaultValue(Duration.ofDays(1))
                    .withDescription(
                            "Time after which jobmanager pods of terminal application deployments are shut down.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Duration> CANARY_RESOURCE_TIMEOUT =
            operatorConfig("health.canary.resource.timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDescription(
                            "Allowed max time between spec update and reconciliation for canary resources.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> OPERATOR_JM_STARTUP_PROBE_ENABLED =
            operatorConfig("jm-deployment.startup.probe.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Enable job manager startup probe to allow detecting when the jobmanager could not submit the job.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> POD_TEMPLATE_MERGE_BY_NAME =
            operatorConfig("pod-template.merge-arrays-by-name")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Configure the array merge behavior during pod merging. Arrays can be either merged by position or name matching.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<DeletionPropagation> RESOURCE_DELETION_PROPAGATION =
            operatorConfig("resource.deletion.propagation")
                    .enumType(DeletionPropagation.class)
                    .defaultValue(DeletionPropagation.FOREGROUND)
                    .withDescription("JM/TM Deployment deletion propagation.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> SAVEPOINT_ON_DELETION =
            operatorConfig("job.savepoint-on-deletion")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Indicate whether a savepoint must be taken when deleting a FlinkDeployment or FlinkSessionJob.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> DRAIN_ON_SAVEPOINT_DELETION =
            operatorConfig("job.drain-on-savepoint-deletion")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Indicate whether the job should be drained when stopping with savepoint.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> BLOCK_ON_UNMANAGED_JOBS =
            operatorConfig("session.deletion.block-on-unmanaged-jobs")
                    .booleanType()
                    .defaultValue(true)
                    .withDeprecatedKeys(operatorConfigKey("session.block-on-unmanaged-jobs"))
                    .withDescription(
                            "Block FlinkDeployment deletion if unmanaged jobs (jobs not managed by FlinkSessionJob resources) are running in the session cluster. Example: Jobs submitted via CLI.");

    @Documentation.Section(SECTION_DYNAMIC)
    public static final ConfigOption<Boolean> BLOCK_ON_SESSION_JOBS =
            operatorConfig("session.deletion.block-on-session-jobs")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Block FlinkDeployment deletion if managed jobs are running in the session cluster.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Duration> REFRESH_CLUSTER_RESOURCE_VIEW =
            operatorConfig("cluster.resource-view.refresh-interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(-1))
                    .withDescription(
                            "How often to retrieve Kubernetes cluster resource usage information. This information is used to avoid running out of cluster resources when scaling up resources. Negative values disable the feature.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_EVENT_EXCEPTION_STACKTRACE_MAX_LENGTH =
            operatorConfig("events.exceptions.stacktrace.max.length")
                    .intType()
                    .defaultValue(2048)
                    .withDescription(
                            "Maximum number of characters of exception text to include in Kubernetes events: the stack trace, task name and failure labels of JobException events, and the message of the Error event for a failed job. The text is truncated by size, regardless of how many lines it spans. Negative values disable the limit.");

    /**
     * @deprecated Use {@link #OPERATOR_EVENT_EXCEPTION_STACKTRACE_MAX_LENGTH}; a line limit does
     *     not bound a single line of any size.
     */
    @Deprecated
    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_EVENT_EXCEPTION_STACKTRACE_LINES =
            operatorConfig("events.exceptions.stacktrace-lines")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            String.format(
                                    "Deprecated, use %s instead. If only this option is set, it is read as a limit of %d characters per line.",
                                    OPERATOR_EVENT_EXCEPTION_STACKTRACE_MAX_LENGTH.key(),
                                    FlinkOperatorConfiguration.DEPRECATED_STACKTRACE_LINE_LENGTH));

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Integer> OPERATOR_EVENT_EXCEPTION_LIMIT =
            operatorConfig("events.exceptions.limit-per-reconciliation")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "Maximum number of exception-related Kubernetes events emitted per reconciliation cycle.");

    @Documentation.Section(SECTION_ADVANCED_STARTUP)
    public static final ConfigOption<Map<String, String>> OPERATOR_EVENT_LABELS =
            operatorConfig("events.labels")
                    .mapType()
                    .defaultValue(new HashMap<>())
                    .withDescription(
                            "Labels to be added to the metadata of every Kubernetes event created by the operator. "
                                    + "Keys and values must be valid Kubernetes label keys/values, otherwise event creation will fail. "
                                    + "Expected format: labelKey1:labelValue1,labelKey2:labelValue2. "
                                    + "Changing this requires an operator restart.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<MemorySize> OPERATOR_EVENT_EXCEPTION_MAX_RESPONSE_SIZE =
            operatorConfig("events.exceptions.max-response-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(10))
                    .withDescription(
                            "Maximum size of the exception history that the operator fetches from the JobManager to emit JobException events. A smaller rest.client.max-content-length still applies. A larger response is not read, and a JobExceptionHistoryTooLarge event reports that instead.");

    @Documentation.Section(SECTION_ADVANCED_RECONCILE)
    public static final ConfigOption<Boolean> OPERATOR_MANAGE_INGRESS =
            operatorConfig("ingress.manage")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Feature flag if operator will manage the Ingress resource. If false, no InformerEventSource will be registered for Ingress, and Ingress won't be created.");

    @Documentation.Section(SECTION_BLUEGREEN)
    public static final ConfigOption<Duration> BLUEGREEN_ABORT_GRACE_PERIOD =
            operatorConfig("bluegreen.abort.grace-period")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The max time to wait for a deployment to become ready before aborting it.");

    @Documentation.Section(SECTION_BLUEGREEN)
    public static final ConfigOption<Duration> BLUEGREEN_RECONCILIATION_RESCHEDULING_INTERVAL =
            operatorConfig("bluegreen.reconciliation.reschedule-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(15))
                    .withDescription(
                            "Configurable delay to use when the operator reschedules a reconciliation.");

    @Documentation.Section(SECTION_BLUEGREEN)
    public static final ConfigOption<Duration> BLUEGREEN_DEPLOYMENT_DELETION_DELAY =
            operatorConfig("bluegreen.deployment-deletion.delay")
                    .durationType()
                    .defaultValue(Duration.ofMillis(0))
                    .withDescription(
                            "Configurable delay before deleting a deployment after being marked done.");

    @Documentation.Section(SECTION_BLUEGREEN)
    public static final ConfigOption<Boolean> BLUEGREEN_CUTOVER_WAIT_FOR_SOURCE_DRAIN =
            operatorConfig("bluegreen.cutover.wait-for-source-drain")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If enabled, the previous deployment is kept running until the new deployment has"
                                    + " drained its source backlog (no pending records), instead of being deleted as"
                                    + " soon as the new deployment is ready. A deployment restored from a savepoint is"
                                    + " ready while it still replays the records that arrived since that savepoint, so"
                                    + " its output is behind until it has caught up. Both deployments emit while the"
                                    + " cutover is held, so the sinks should tolerate duplicates. A source that reports"
                                    + " no pendingRecords counts as drained only if it has emitted nothing for the"
                                    + " confirmation window (sourceIdleTime); a job with a source that reports neither"
                                    + " never confirms as drained and the transition is aborted once"
                                    + " bluegreen.cutover.drain-timeout expires.");

    @Documentation.Section(SECTION_BLUEGREEN)
    public static final ConfigOption<Duration> BLUEGREEN_CUTOVER_DRAIN_TIMEOUT =
            operatorConfig("bluegreen.cutover.drain-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(30))
                    .withDescription(
                            "The max time to wait for the new deployment to drain its source backlog when"
                                    + " bluegreen.cutover.wait-for-source-drain is enabled, measured from the moment"
                                    + " the new deployment became ready. If exceeded, the transition is aborted: the"
                                    + " new deployment is suspended and the previous one remains active.");

    @Documentation.Section(SECTION_BLUEGREEN)
    public static final ConfigOption<Duration> BLUEGREEN_CUTOVER_DRAIN_CONFIRMATION_WINDOW =
            operatorConfig("bluegreen.cutover.drain-confirmation-window")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "How long the new deployment's backlog must be read as continuously empty before the"
                                    + " cutover proceeds when bluegreen.cutover.wait-for-source-drain is enabled. The"
                                    + " window is measured from the first zero reading of the current incarnation of"
                                    + " the job - never from wall time alone: a single reading is not evidence, since"
                                    + " sources initialise pendingRecords lazily and a restart wipes the gauge. The"
                                    + " window restarts whenever a non-zero backlog is read, no source reports the"
                                    + " metric, the job or one of its source vertices restarts, or the set of"
                                    + " reporting sources changes.");
}
