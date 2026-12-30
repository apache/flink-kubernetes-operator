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

package org.apache.flink.kubernetes.operator.validation;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.validation.AutoscalerValidator;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.CrdConstants;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkMiniCluster;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.FlinkStateSnapshot;
import org.apache.flink.kubernetes.operator.api.spec.ConfigObjectNode;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkVersion;
import org.apache.flink.kubernetes.operator.api.spec.IngressSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobManagerSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.KubernetesDeploymentMode;
import org.apache.flink.kubernetes.operator.api.spec.Resource;
import org.apache.flink.kubernetes.operator.api.spec.TaskManagerSpec;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.FlinkStateSnapshotStatus;
import org.apache.flink.kubernetes.operator.api.validation.FlinkResourceValidator;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.config.MiniClusterResourceConfigUtils;
import org.apache.flink.kubernetes.operator.exception.ReconciliationException;
import org.apache.flink.kubernetes.operator.utils.FlinkStateSnapshotUtils;
import org.apache.flink.kubernetes.operator.utils.IngressUtils;
import org.apache.flink.kubernetes.operator.utils.JarUriValidationUtils;
import org.apache.flink.kubernetes.operator.utils.ResourceConfigUtils;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils;
import org.apache.flink.runtime.jobmanager.HighAvailabilityMode;
import org.apache.flink.runtime.jobmanager.JobManagerProcessUtils;
import org.apache.flink.util.StringUtils;

import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Default validator implementation for {@link FlinkDeployment}. */
public class DefaultValidator implements FlinkResourceValidator {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultValidator.class);

    /**
     * Earliest Flink version that ships the {@code bin/minicluster.sh} launcher that {@link
     * FlinkMiniCluster} resources are run with. Earlier images cannot run a MiniCluster.
     */
    @VisibleForTesting static final FlinkVersion MINICLUSTER_MIN_VERSION = FlinkVersion.v2_4;

    private static final Pattern DEPLOYMENT_NAME_PATTERN =
            Pattern.compile("[a-z]([-a-z\\d]{0,43}[a-z\\d])?");
    private static final String[] FORBIDDEN_CONF_KEYS =
            new String[] {
                KubernetesConfigOptions.NAMESPACE.key(),
                KubernetesConfigOptions.CLUSTER_ID.key(),
                HighAvailabilityOptions.HA_CLUSTER_ID.key()
            };

    private static final Set<String> ALLOWED_LOG_CONF_KEYS =
            Set.of(Constants.CONFIG_FILE_LOG4J_NAME, Constants.CONFIG_FILE_LOGBACK_NAME);

    private final FlinkConfigManager configManager;
    private final AutoscalerValidator autoscalerValidator;

    public DefaultValidator(FlinkConfigManager configManager) {
        this.configManager = configManager;
        this.autoscalerValidator = new AutoscalerValidator();
    }

    @Override
    public Optional<String> validateDeployment(FlinkDeployment deployment) {
        FlinkDeploymentSpec spec = deployment.getSpec();
        Map<String, String> effectiveConfig =
                getEffectiveConfig(
                        deployment.getMetadata().getNamespace(),
                        spec.getFlinkVersion(),
                        spec.getFlinkConfiguration());
        return firstPresent(
                validateDeploymentName(deployment.getMetadata().getName()),
                validateFlinkVersion(deployment),
                validateFlinkDeploymentConfig(effectiveConfig),
                validateIngress(
                        spec.getIngress(),
                        deployment.getMetadata().getName(),
                        deployment.getMetadata().getNamespace()),
                validateLogConfig(spec.getLogConfiguration()),
                validateJobSpec(
                        spec.getJob(),
                        spec.getTaskManager(),
                        KubernetesDeploymentMode.getDeploymentMode(spec),
                        effectiveConfig),
                validateJmSpec(spec.getJobManager(), effectiveConfig),
                validateTmSpec(spec.getTaskManager(), effectiveConfig),
                validateSpecChange(deployment),
                validateServiceAccount(spec.getServiceAccount()),
                validateAutoScalerFlinkConfiguration(effectiveConfig));
    }

    private Map<String, String> getEffectiveConfig(
            String namespace,
            FlinkVersion flinkVersion,
            @Nullable ConfigObjectNode flinkConfiguration) {
        Map<String, String> effectiveConfig =
                configManager.getDefaultConfig(namespace, flinkVersion).toMap();
        if (flinkConfiguration != null) {
            effectiveConfig.putAll(flinkConfiguration.asFlatMap());
        }
        return effectiveConfig;
    }

    @SafeVarargs
    private static Optional<String> firstPresent(Optional<String>... errOpts) {
        for (Optional<String> opt : errOpts) {
            if (opt.isPresent()) {
                return opt;
            }
        }
        return Optional.empty();
    }

    private Optional<String> validateDeploymentName(String name) {
        return validateResourceName(CrdConstants.KIND_FLINK_DEPLOYMENT, name);
    }

    private Optional<String> validateResourceName(String kind, String name) {
        Matcher matcher = DEPLOYMENT_NAME_PATTERN.matcher(name);
        if (!matcher.matches()) {
            return Optional.of(
                    String.format(
                            "The %s name: %s is invalid, must consist of lower case alphanumeric characters or '-', start with an alphabetic character, and end with an alphanumeric character (e.g. 'my-name',  or 'abc-123'), and the length must be no more than 45 characters.",
                            kind, name));
        }
        return Optional.empty();
    }

    private Optional<String> validateFlinkVersion(FlinkDeployment deployment) {
        var spec = deployment.getSpec();
        var lastReconciledSpec =
                deployment.getStatus().getReconciliationStatus().deserializeLastReconciledSpec();
        return validateFlinkVersion(
                spec.getFlinkVersion(),
                spec.getJob(),
                lastReconciledSpec == null ? null : lastReconciledSpec.getFlinkVersion(),
                lastReconciledSpec == null ? null : lastReconciledSpec.getJob());
    }

    private Optional<String> validateFlinkVersion(
            @Nullable FlinkVersion version,
            @Nullable JobSpec job,
            @Nullable FlinkVersion lastReconciledVersion,
            @Nullable JobSpec lastReconciledJob) {
        if (version == null) {
            return Optional.of("Flink Version must be defined.");
        }

        if (!FlinkVersion.isSupported(version)) {
            return Optional.of(
                    "Flink version " + version + " is not supported by this operator version");
        }

        if (lastReconciledJob != null
                && job != null
                && job.getUpgradeMode() != UpgradeMode.STATELESS) {
            if (lastReconciledJob.getState() == JobState.SUSPENDED
                    && lastReconciledJob.getUpgradeMode() == UpgradeMode.LAST_STATE
                    && lastReconciledVersion != version) {
                return Optional.of(
                        "Changing flinkVersion after last-state suspend is not allowed. Restore your cluster with the current flinkVersion and perform the version upgrade afterwards.");
            }
        }

        return Optional.empty();
    }

    private Optional<String> validateIngress(IngressSpec ingress, String name, String namespace) {
        if (ingress == null) {
            return Optional.empty();
        }
        if (ingress.getTemplate() == null) {
            return Optional.of("Ingress template must be defined");
        }
        try {
            IngressUtils.getIngressUrl(ingress.getTemplate(), name, namespace);
        } catch (ReconciliationException e) {
            return Optional.of(e.getMessage());
        }

        return Optional.empty();
    }

    private Optional<String> validateFlinkDeploymentConfig(Map<String, String> confMap) {
        if (confMap == null) {
            return Optional.empty();
        }
        Configuration conf = Configuration.fromMap(confMap);
        for (String key : FORBIDDEN_CONF_KEYS) {
            if (conf.containsKey(key)) {
                return Optional.of("Forbidden Flink config key: " + key);
            }
        }

        if (conf.get(KubernetesOperatorConfigOptions.DEPLOYMENT_ROLLBACK_ENABLED)
                && !HighAvailabilityMode.isHighAvailabilityModeActivated(conf)) {
            return Optional.of("HA must be enabled for rollback support.");
        }

        if (conf.get(KubernetesOperatorConfigOptions.OPERATOR_CLUSTER_HEALTH_CHECK_ENABLED)
                && !conf.get(
                        KubernetesOperatorConfigOptions.OPERATOR_JM_DEPLOYMENT_RECOVERY_ENABLED)) {
            return Optional.of(
                    "Deployment recovery ("
                            + KubernetesOperatorConfigOptions
                                    .OPERATOR_JM_DEPLOYMENT_RECOVERY_ENABLED
                                    .key()
                            + ") must be enabled for job health check ("
                            + KubernetesOperatorConfigOptions.OPERATOR_CLUSTER_HEALTH_CHECK_ENABLED
                                    .key()
                            + ") support.");
        }

        return Optional.empty();
    }

    private Optional<String> validateLogConfig(Map<String, String> confMap) {
        if (confMap == null) {
            return Optional.empty();
        }
        for (String key : confMap.keySet()) {
            if (!ALLOWED_LOG_CONF_KEYS.contains(key)) {
                return Optional.of(
                        String.format(
                                "Invalid log config key: %s. Allowed keys are %s",
                                key, ALLOWED_LOG_CONF_KEYS));
            }
        }
        return Optional.empty();
    }

    private Optional<String> validateJobSpec(
            JobSpec job,
            @Nullable TaskManagerSpec tm,
            @Nullable KubernetesDeploymentMode mode,
            Map<String, String> confMap) {
        if (job == null) {
            return Optional.empty();
        }

        Configuration configuration = Configuration.fromMap(confMap);

        if (job.getUpgradeMode() != UpgradeMode.STATELESS) {
            if (StringUtils.isNullOrWhitespaceOnly(
                    configuration.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY))) {
                return Optional.of(
                        String.format(
                                "Checkpoint directory[%s] must be defined for last-state and savepoint upgrade modes",
                                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key()));
            }
        }

        if (StringUtils.isNullOrWhitespaceOnly(
                configuration.get(CheckpointingOptions.SAVEPOINT_DIRECTORY))) {
            if (job.getUpgradeMode() == UpgradeMode.SAVEPOINT) {
                return Optional.of(
                        String.format(
                                "Job could not be upgraded with savepoint while config key[%s] is not set",
                                CheckpointingOptions.SAVEPOINT_DIRECTORY.key()));
            } else if (job.getSavepointTriggerNonce() != null) {
                return Optional.of(
                        String.format(
                                "Savepoint could not be manually triggered for the running job while config key[%s] is not set",
                                CheckpointingOptions.SAVEPOINT_DIRECTORY.key()));
            } else if (configuration.contains(
                    KubernetesOperatorConfigOptions.PERIODIC_SAVEPOINT_INTERVAL)) {
                return Optional.of(
                        String.format(
                                "Periodic savepoints cannot be enabled when config key[%s] is not set",
                                CheckpointingOptions.SAVEPOINT_DIRECTORY.key()));
            } else if (configuration.get(
                            KubernetesOperatorConfigOptions
                                    .OPERATOR_JOB_UPGRADE_LAST_STATE_CHECKPOINT_MAX_AGE)
                    != null) {
                return Optional.of(
                        String.format(
                                "In order to use max-checkpoint age functionality config key[%s] must be set to allow triggering savepoint upgrades.",
                                CheckpointingOptions.SAVEPOINT_DIRECTORY.key()));
            }
        }

        var tmReplicasDefined = tm != null && tm.getReplicas() != null;

        if (tmReplicasDefined && tm.getReplicas() < 1) {
            return Optional.of("TaskManager replicas must be larger than 0");
        } else if (!tmReplicasDefined && job.getParallelism() < 1) {
            return Optional.of("Job parallelism must be larger than 0");
        }

        if (tmReplicasDefined
                && mode == KubernetesDeploymentMode.STANDALONE
                && !configuration.get(
                        KubernetesOperatorConfigOptions.JOB_PARALLELISM_DERIVE_FROM_REPLICAS)) {
            final int slots =
                    tm.getReplicas() * configuration.get(TaskManagerOptions.NUM_TASK_SLOTS);
            final int maxParallelismOverride;
            try {
                maxParallelismOverride =
                        configuration
                                .getOptional(PipelineOptions.PARALLELISM_OVERRIDES)
                                .flatMap(
                                        overrides ->
                                                overrides.values().stream()
                                                        .map(Integer::valueOf)
                                                        .max(Integer::compareTo))
                                .orElse(0);
            } catch (IllegalArgumentException e) {
                return Optional.of(
                        String.format(
                                "%s parse error: %s",
                                PipelineOptions.PARALLELISM_OVERRIDES.key(), e.getMessage()));
            }
            final int parallelism = Math.max(job.getParallelism(), maxParallelismOverride);
            if (parallelism > slots) {
                return Optional.of(
                        String.format(
                                "Job parallelism %d is larger than the %d task slots of the TaskManager replicas, which a standalone cluster cannot exceed when %s is false",
                                parallelism,
                                slots,
                                KubernetesOperatorConfigOptions.JOB_PARALLELISM_DERIVE_FROM_REPLICAS
                                        .key()));
            }
        }

        return Optional.empty();
    }

    private static boolean isMemoryDefined(Resource resource) {
        return resource != null && !StringUtils.isNullOrWhitespaceOnly(resource.getMemory());
    }

    private static boolean isMemoryDefined(ResourceRequirements resources) {
        // Kubernetes defaults requests to limits, so memory defined via either is sufficient.
        return ResourceConfigUtils.isMemoryDefined(resources);
    }

    @VisibleForTesting
    static Optional<String> validateJarURI(
            String jarURI, Collection<String> allowedSchemes, boolean disallowRestrictedHosts) {
        return JarUriValidationUtils.validateJarURI(
                jarURI, allowedSchemes, disallowRestrictedHosts);
    }

    private Optional<String> validateSessionJobJarURI(FlinkSessionJob sessionJob) {
        var jobSpec = sessionJob.getSpec().getJob();
        if (jobSpec == null) {
            return Optional.empty();
        }
        var operatorConfiguration = configManager.getOperatorConfiguration();
        return validateJarURI(
                jobSpec.getJarURI(),
                operatorConfiguration.getJarUriAllowedSchemes(),
                operatorConfiguration.isJarUriDisallowRestrictedHosts());
    }

    private Optional<String> validateJmSpec(JobManagerSpec jmSpec, Map<String, String> confMap) {
        Configuration conf = Configuration.fromMap(confMap);
        // Either the resource memory or the resource requirements memory must be defined.
        boolean jmMemoryDefined =
                jmSpec != null
                        && (isMemoryDefined(jmSpec.getResource())
                                || isMemoryDefined(jmSpec.getResources()));
        Optional<String> jmMemoryValidation =
                jmMemoryDefined ? Optional.empty() : validateJmMemoryConfig(conf);

        if (jmSpec == null) {
            return jmMemoryValidation;
        }

        return firstPresent(
                jmMemoryValidation,
                validateResources("JobManager", jmSpec.getResource()),
                validateResourceRequirements("JobManager", jmSpec.getResources()),
                validateJmReplicas(jmSpec.getReplicas(), confMap));
    }

    private Optional<String> validateJmMemoryConfig(Configuration conf) {
        try {
            JobManagerProcessUtils.processSpecFromConfigWithNewOptionToInterpretLegacyHeap(
                    conf, JobManagerOptions.JVM_HEAP_MEMORY);
        } catch (Exception e) {
            return Optional.of(
                    "JobManager resource memory must be defined using `spec.jobManager.resource.memory`"
                            + " or `spec.jobManager.resources.requests.memory`");
        }

        return Optional.empty();
    }

    private Optional<String> validateJmReplicas(int replicas, Map<String, String> confMap) {
        if (replicas < 1) {
            return Optional.of("JobManager replicas should not be configured less than one.");
        } else if (replicas > 1
                && !HighAvailabilityMode.isHighAvailabilityModeActivated(
                        Configuration.fromMap(confMap))) {
            return Optional.of(
                    "High availability should be enabled when starting standby JobManagers.");
        }
        return Optional.empty();
    }

    private Optional<String> validateTmSpec(TaskManagerSpec tmSpec, Map<String, String> confMap) {
        Configuration conf = Configuration.fromMap(confMap);

        var tmMemoryDefined =
                tmSpec != null
                        && (isMemoryDefined(tmSpec.getResource())
                                || isMemoryDefined(tmSpec.getResources()));
        Optional<String> tmMemoryConfigValidation =
                tmMemoryDefined ? Optional.empty() : validateTmMemoryConfig(conf);

        if (tmSpec == null) {
            return tmMemoryConfigValidation;
        }

        return firstPresent(
                tmMemoryConfigValidation,
                validateResources("TaskManager", tmSpec.getResource()),
                validateResourceRequirements("TaskManager", tmSpec.getResources()),
                validateTmReplicas(tmSpec));
    }

    private Optional<String> validateTmMemoryConfig(Configuration conf) {
        try {
            TaskExecutorProcessUtils.processSpecFromConfig(conf);
        } catch (Exception e) {
            return Optional.of(
                    "TaskManager resource memory must be defined using `spec.taskManager.resource.memory`"
                            + " or `spec.taskManager.resources.requests.memory`");
        }
        return Optional.empty();
    }

    private Optional<String> validateTmReplicas(TaskManagerSpec tmSpec) {
        if (tmSpec.getReplicas() != null && tmSpec.getReplicas() < 1) {
            return Optional.of("TaskManager replicas should not be configured less than one.");
        }
        return Optional.empty();
    }

    private Optional<String> validateResources(String component, Resource resource) {
        if (resource == null) {
            return Optional.empty();
        }

        String memory = resource.getMemory();
        String storage = resource.getEphemeralStorage();
        StringBuilder builder = new StringBuilder();

        if (memory != null) {
            try {
                MemorySize.parse(
                        ResourceConfigUtils.parseResourceMemoryString(resource.getMemory()));
            } catch (IllegalArgumentException iae) {
                builder.append(component + " resource memory parse error: " + iae.getMessage());
            }
        }

        if (storage != null) {
            try {
                Quantity quantity = Quantity.parse(storage);
                Quantity.getAmountInBytes(quantity);
            } catch (IllegalArgumentException iae) {
                builder.append(
                        component + " resource ephemeral storage parse error: " + iae.getMessage());
            }
        }

        String errorMessage = builder.toString();
        if (!StringUtils.isNullOrWhitespaceOnly(errorMessage)) {
            return Optional.of(errorMessage);
        }

        return Optional.empty();
    }

    private Optional<String> validateResourceRequirements(
            String component, ResourceRequirements resourceRequirements) {
        if (resourceRequirements == null) {
            return Optional.empty();
        }

        List<String> errors = new ArrayList<>();
        validateQuantities(component, "requests", resourceRequirements.getRequests(), errors);
        validateQuantities(component, "limits", resourceRequirements.getLimits(), errors);
        validateRequestNotAboveLimit(component, resourceRequirements, CrdConstants.CPU, errors);
        validateRequestNotAboveLimit(component, resourceRequirements, CrdConstants.MEMORY, errors);

        if (errors.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(String.join("; ", errors));
    }

    /**
     * Rejects a request that exceeds its corresponding limit for the given resource key (Kubernetes
     * itself rejects such a pod). Quantities that fail to parse are skipped here since {@link
     * #validateQuantities} already reports them.
     */
    private void validateRequestNotAboveLimit(
            String component, ResourceRequirements resources, String key, List<String> errors) {
        Map<String, Quantity> requests = resources.getRequests();
        Map<String, Quantity> limits = resources.getLimits();
        if (requests == null
                || requests.get(key) == null
                || limits == null
                || limits.get(key) == null) {
            return;
        }
        try {
            if (toComparableAmount(key, requests.get(key))
                    > toComparableAmount(key, limits.get(key))) {
                errors.add(
                        String.format(
                                "%s resource requirements %s request (%s) must not exceed its"
                                        + " limit (%s)",
                                component,
                                key,
                                requests.get(key).toString(),
                                limits.get(key).toString()));
            }
        } catch (IllegalArgumentException iae) {
            // Unparseable quantities are already reported by validateQuantities.
        }
    }

    private static double toComparableAmount(String key, Quantity quantity) {
        if (CrdConstants.MEMORY.equals(key)) {
            return ResourceConfigUtils.parseMemoryQuantity(quantity).getBytes();
        }
        return quantity.getNumericalAmount().doubleValue();
    }

    private void validateQuantities(
            String component,
            String section,
            Map<String, Quantity> quantities,
            List<String> errors) {
        if (quantities == null) {
            return;
        }
        for (Map.Entry<String, Quantity> entry : quantities.entrySet()) {
            String key = entry.getKey();
            Quantity quantity = entry.getValue();
            if (quantity == null) {
                continue;
            }
            try {
                if (CrdConstants.MEMORY.equals(key)) {
                    // Validate the full quantity including its unit (e.g. "2Gi"); getAmount()
                    // would drop the unit. A negative memory value also fails to parse here.
                    var memory = ResourceConfigUtils.parseMemoryQuantity(quantity);
                    if (memory.getBytes() <= 0) {
                        errors.add(
                                String.format(
                                        "%s resource requirements %s %s must be positive: %s",
                                        component, section, key, quantity.toString()));
                    }
                } else if (CrdConstants.CPU.equals(key)) {
                    // cpu parses fine as zero/negative, but neither is a usable request/limit.
                    if (Quantity.getAmountInBytes(quantity).signum() <= 0) {
                        errors.add(
                                String.format(
                                        "%s resource requirements %s %s must be positive: %s",
                                        component, section, key, quantity.toString()));
                    }
                } else if (Quantity.getAmountInBytes(quantity).signum() < 0) {
                    // Other resources (e.g. ephemeral-storage) parse fine as negative numbers, so
                    // reject them explicitly (Kubernetes would otherwise reject the pod
                    // downstream).
                    errors.add(
                            String.format(
                                    "%s resource requirements %s %s must not be negative: %s",
                                    component, section, key, quantity.toString()));
                }
            } catch (IllegalArgumentException iae) {
                errors.add(
                        String.format(
                                "%s resource requirements %s %s parse error: %s",
                                component, section, key, iae.getMessage()));
            }
        }
    }

    private Optional<String> validateSpecChange(FlinkDeployment deployment) {
        FlinkDeploymentSpec newSpec = deployment.getSpec();

        if (deployment.getStatus().getReconciliationStatus().isBeforeFirstDeployment()) {
            return Optional.empty();
        }

        FlinkDeploymentSpec oldSpec =
                deployment.getStatus().getReconciliationStatus().deserializeLastReconciledSpec();

        if (newSpec.getJob() != null && oldSpec.getJob() == null) {
            return Optional.of("Cannot switch from session to job cluster");
        }

        if (newSpec.getJob() == null && oldSpec.getJob() != null) {
            return Optional.of("Cannot switch from job to session cluster");
        }

        KubernetesDeploymentMode oldDeploymentMode =
                oldSpec.getMode() == null ? KubernetesDeploymentMode.NATIVE : oldSpec.getMode();

        KubernetesDeploymentMode newDeploymentMode =
                newSpec.getMode() == null ? KubernetesDeploymentMode.NATIVE : newSpec.getMode();

        if (oldDeploymentMode == KubernetesDeploymentMode.NATIVE
                && newDeploymentMode != KubernetesDeploymentMode.NATIVE) {
            return Optional.of(
                    "Cannot switch from native kubernetes to standalone kubernetes cluster");
        }

        if (oldDeploymentMode == KubernetesDeploymentMode.STANDALONE
                && newDeploymentMode != KubernetesDeploymentMode.STANDALONE) {
            return Optional.of(
                    "Cannot switch from standalone kubernetes to native kubernetes cluster");
        }

        return validateSavepointRedeployNonce(oldSpec.getJob(), newSpec.getJob());
    }

    private static Optional<String> validateSavepointRedeployNonce(
            @Nullable JobSpec oldJob, @Nullable JobSpec newJob) {
        if (oldJob != null && newJob != null) {
            if (newJob.getSavepointRedeployNonce() != null
                    && !newJob.getSavepointRedeployNonce()
                            .equals(oldJob.getSavepointRedeployNonce())) {
                if (StringUtils.isNullOrWhitespaceOnly(newJob.getInitialSavepointPath())) {
                    return Optional.of(
                            "InitialSavepointPath must not be empty for savepoint redeployment");
                }
            }
        }

        return Optional.empty();
    }

    // validate MiniCluster

    @Override
    public Optional<String> validateMiniCluster(FlinkMiniCluster miniCluster) {
        var spec = miniCluster.getSpec();
        var name = miniCluster.getMetadata().getName();
        var namespace = miniCluster.getMetadata().getNamespace();
        Map<String, String> effectiveConfig =
                getEffectiveConfig(namespace, spec.getFlinkVersion(), spec.getFlinkConfiguration());
        return firstPresent(
                validateResourceName(CrdConstants.KIND_FLINK_MINI_CLUSTER, name),
                validateFlinkVersion(miniCluster),
                validateJobNotEmpty(spec.getJob()),
                validateMiniClusterResources(spec.getResources()),
                validateFlinkDeploymentConfig(effectiveConfig),
                validateIngress(spec.getIngress(), name, namespace),
                validateLogConfig(spec.getLogConfiguration()),
                validateJobSpec(spec.getJob(), null, null, effectiveConfig),
                validateMiniClusterParallelism(spec.getJob(), effectiveConfig),
                validateMiniClusterAutoscaler(spec.getFlinkConfiguration()),
                validateSpecChange(miniCluster),
                validateServiceAccount(spec.getServiceAccount()));
    }

    private Optional<String> validateFlinkVersion(FlinkMiniCluster miniCluster) {
        var spec = miniCluster.getSpec();
        var lastReconciledSpec =
                miniCluster.getStatus().getReconciliationStatus().deserializeLastReconciledSpec();
        var error =
                validateFlinkVersion(
                        spec.getFlinkVersion(),
                        spec.getJob(),
                        lastReconciledSpec == null ? null : lastReconciledSpec.getFlinkVersion(),
                        lastReconciledSpec == null ? null : lastReconciledSpec.getJob());
        if (error.isPresent()) {
            return error;
        }
        if (!spec.getFlinkVersion().isEqualOrNewer(MINICLUSTER_MIN_VERSION)) {
            return Optional.of(
                    String.format(
                            "%s requires Flink version %s or newer, but %s was requested",
                            CrdConstants.KIND_FLINK_MINI_CLUSTER,
                            MINICLUSTER_MIN_VERSION,
                            spec.getFlinkVersion()));
        }
        return Optional.empty();
    }

    private static Optional<String> validateMiniClusterParallelism(
            @Nullable JobSpec job, Map<String, String> effectiveConfig) {
        if (job == null) {
            return Optional.empty();
        }
        // A MiniCluster runs a single TaskManager, so unlike a FlinkDeployment there is no
        // way to add TaskManagers to provide the slots that the job parallelism needs. When the
        // slot count is not configured, the operator sizes it from the job parallelism, so only
        // an explicitly configured slot count can conflict with it.
        final var conf = Configuration.fromMap(effectiveConfig);
        if (!conf.contains(TaskManagerOptions.NUM_TASK_SLOTS)) {
            return Optional.empty();
        }
        final int slots;
        try {
            slots = conf.get(TaskManagerOptions.NUM_TASK_SLOTS);
        } catch (IllegalArgumentException iae) {
            return Optional.of(
                    String.format(
                            "Invalid value for %s: %s",
                            TaskManagerOptions.NUM_TASK_SLOTS.key(), iae.getMessage()));
        }
        if (job.getParallelism() > slots) {
            return Optional.of(
                    String.format(
                            "Job parallelism (%d) must not exceed the MiniCluster task slots (%s=%d)",
                            job.getParallelism(), TaskManagerOptions.NUM_TASK_SLOTS.key(), slots));
        }
        return Optional.empty();
    }

    private static Optional<String> validateMiniClusterAutoscaler(
            @Nullable ConfigObjectNode flinkConfiguration) {
        if (flinkConfiguration == null) {
            return Optional.empty();
        }
        // The autoscaler does not run for MiniClusters, so other autoscaler options are not
        // validated. Only the resource's own configuration is checked, so that an operator-wide
        // default enabling the autoscaler for FlinkDeployments does not reject every MiniCluster.
        final boolean autoscalerEnabled;
        try {
            autoscalerEnabled =
                    flinkConfiguration.asConfiguration().get(AutoScalerOptions.AUTOSCALER_ENABLED);
        } catch (IllegalArgumentException iae) {
            return Optional.of(
                    String.format(
                            "Invalid value for %s: %s",
                            AutoScalerOptions.AUTOSCALER_ENABLED.key(), iae.getMessage()));
        }
        if (autoscalerEnabled) {
            return Optional.of(
                    String.format(
                            "The autoscaler is not supported for %s resources, %s must not be enabled",
                            CrdConstants.KIND_FLINK_MINI_CLUSTER,
                            AutoScalerOptions.AUTOSCALER_ENABLED.key()));
        }
        return Optional.empty();
    }

    private Optional<String> validateMiniClusterResources(
            @Nullable ResourceRequirements resources) {
        // The MiniCluster memory configuration is derived from the container memory.
        // Without it there is nothing to size the JVM against.
        if (!isMemoryDefined(resources)) {
            return Optional.of(
                    "MiniCluster memory must be defined using spec.resources.requests.memory or spec.resources.limits.memory");
        }
        final var error = validateResourceRequirements("MiniCluster", resources);
        if (error.isPresent()) {
            return error;
        }
        // The request, or the limit without one, is what the memory configuration is derived from
        final var memory = ResourceConfigUtils.getRequestOrLimit(resources, CrdConstants.MEMORY);
        if (ResourceConfigUtils.parseMemoryQuantity(memory)
                        .compareTo(MiniClusterResourceConfigUtils.MIN_MEMORY)
                < 0) {
            return Optional.of(
                    String.format(
                            "MiniCluster memory must be at least %dMi, as less leaves no room for the JVM: %s",
                            MiniClusterResourceConfigUtils.MIN_MEMORY.getMebiBytes(), memory));
        }
        return Optional.empty();
    }

    private Optional<String> validateSpecChange(FlinkMiniCluster miniCluster) {
        var reconciliationStatus = miniCluster.getStatus().getReconciliationStatus();
        if (reconciliationStatus.isBeforeFirstDeployment()) {
            return Optional.empty();
        }
        var oldSpec = reconciliationStatus.deserializeLastReconciledSpec();
        return validateSavepointRedeployNonce(oldSpec.getJob(), miniCluster.getSpec().getJob());
    }

    // validate session job

    @Override
    public Optional<String> validateSessionJob(
            FlinkSessionJob sessionJob, Optional<FlinkDeployment> sessionOpt) {

        if (sessionOpt.isEmpty()) {
            return validateSessionJobOnly(sessionJob);
        } else {
            return firstPresent(
                    validateSessionJobOnly(sessionJob),
                    validateSessionJobWithCluster(sessionJob, sessionOpt.get()));
        }
    }

    @Override
    public Optional<String> validateStateSnapshot(
            FlinkStateSnapshot snapshot, Optional<AbstractFlinkResource<?, ?>> target) {
        var spec = snapshot.getSpec();

        if ((!spec.isSavepoint() && !spec.isCheckpoint())
                || (spec.isSavepoint() && spec.isCheckpoint())) {
            return Optional.of(
                    "Exactly one of checkpoint or savepoint configurations has to be set.");
        }

        if (spec.isSavepoint() && spec.getSavepoint().getAlreadyExists()) {
            return Optional.empty();
        }

        // The remaining checks are not required if savepoint already exists.
        if (spec.getJobReference() == null) {
            return Optional.of("Job reference must be supplied for this snapshot");
        }

        // If the savepoint has already been processed by the operator, we don't need to check the
        // job reference.
        if (target.isEmpty()
                && (snapshot.getStatus() == null
                        || FlinkStateSnapshotStatus.State.TRIGGER_PENDING.equals(
                                snapshot.getStatus().getState()))) {
            var resourceId = FlinkStateSnapshotUtils.getSnapshotJobReferenceResourceId(snapshot);
            return Optional.of(
                    String.format(
                            "Target for snapshot %s/%s was not found",
                            resourceId.getNamespace().orElse(null), resourceId.getName()));
        }

        return Optional.empty();
    }

    private Optional<String> validateSessionJobOnly(FlinkSessionJob sessionJob) {
        return firstPresent(
                validateDeploymentName(sessionJob.getSpec().getDeploymentName()),
                validateJobNotEmpty(sessionJob.getSpec().getJob()),
                validateSpecChange(sessionJob),
                validateSessionJobJarURI(sessionJob));
    }

    private Optional<String> validateSessionJobWithCluster(
            FlinkSessionJob sessionJob, FlinkDeployment sessionCluster) {
        Map<String, String> effectiveConfig =
                getEffectiveConfig(
                        sessionJob.getMetadata().getNamespace(),
                        sessionCluster.getSpec().getFlinkVersion(),
                        sessionCluster.getSpec().getFlinkConfiguration());
        if (sessionJob.getSpec().getFlinkConfiguration() != null) {
            effectiveConfig.putAll(sessionJob.getSpec().getFlinkConfiguration().asFlatMap());
        }

        return firstPresent(
                validateNotApplicationCluster(sessionCluster),
                validateSessionClusterId(sessionJob, sessionCluster),
                validateJobSpec(sessionJob.getSpec().getJob(), null, null, effectiveConfig),
                validateAutoScalerFlinkConfiguration(effectiveConfig));
    }

    private static Optional<String> validateJobNotEmpty(@Nullable JobSpec job) {
        if (job == null) {
            return Optional.of("The job spec should not be empty");
        }
        return Optional.empty();
    }

    private Optional<String> validateNotApplicationCluster(FlinkDeployment session) {
        if (session.getSpec().getJob() != null) {
            return Optional.of("Can not submit session job to application cluster");
        } else {
            return Optional.empty();
        }
    }

    private Optional<String> validateSessionClusterId(
            FlinkSessionJob sessionJob, FlinkDeployment session) {
        var deploymentName = session.getMetadata().getName();
        if (!deploymentName.equals(sessionJob.getSpec().getDeploymentName())) {
            return Optional.of(
                    "The session job's cluster id is not match with the session cluster");
        } else {
            return Optional.empty();
        }
    }

    private Optional<String> validateSpecChange(FlinkSessionJob sessionJob) {
        if (sessionJob.getStatus().getReconciliationStatus().isBeforeFirstDeployment()) {
            return Optional.empty();
        } else {
            var lastReconciledSpec =
                    sessionJob
                            .getStatus()
                            .getReconciliationStatus()
                            .deserializeLastReconciledSpec();
            if (!lastReconciledSpec
                    .getDeploymentName()
                    .equals(sessionJob.getSpec().getDeploymentName())) {
                return Optional.of("The deploymentName can't be changed");
            }
        }

        return Optional.empty();
    }

    private Optional<String> validateServiceAccount(String serviceAccount) {
        if (serviceAccount == null) {
            return Optional.of(
                    "spec.serviceAccount must be defined. If you use helm, its value should be the same with the name of jobServiceAccount.");
        }
        return Optional.empty();
    }

    public Optional<String> validateAutoScalerFlinkConfiguration(
            Map<String, String> effectiveConfig) {
        if (effectiveConfig == null) {
            return Optional.empty();
        }
        Configuration flinkConfiguration = Configuration.fromMap(effectiveConfig);
        return firstPresent(
                autoscalerValidator.validateAutoscalerOptions(flinkConfiguration),
                validateMetricsWindow(flinkConfiguration));
    }

    private Optional<String> validateMetricsWindow(Configuration conf) {
        if (!conf.get(AutoScalerOptions.AUTOSCALER_ENABLED)) {
            return Optional.empty();
        }
        // The autoscaler collects one metric sample per reconcile loop and requires at least two
        // samples within the metric window to evaluate scaling. If the window is smaller than the
        // reconcile interval, the window is trimmed down to a single sample on every loop and
        // autoscaling is never applied.
        var metricsWindow = conf.get(AutoScalerOptions.METRICS_WINDOW);
        var reconcileInterval =
                conf.get(KubernetesOperatorConfigOptions.OPERATOR_RECONCILE_INTERVAL);
        if (metricsWindow.compareTo(reconcileInterval) < 0) {
            return Optional.of(
                    String.format(
                            "The autoscaler metric window (%s=%s) must not be smaller than the operator reconcile interval (%s=%s), otherwise fewer than two metric samples are retained and autoscaling is never applied.",
                            AutoScalerOptions.METRICS_WINDOW.key(),
                            metricsWindow,
                            KubernetesOperatorConfigOptions.OPERATOR_RECONCILE_INTERVAL.key(),
                            reconcileInterval));
        }
        return Optional.empty();
    }
}
