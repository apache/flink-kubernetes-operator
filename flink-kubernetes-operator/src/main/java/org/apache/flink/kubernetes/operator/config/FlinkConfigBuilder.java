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

package org.apache.flink.kubernetes.operator.config;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.client.deployment.application.ApplicationConfiguration;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.DeploymentOptionsInternal;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.configuration.KubernetesDeploymentTarget;
import org.apache.flink.kubernetes.operator.api.CrdConstants;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkMiniCluster;
import org.apache.flink.kubernetes.operator.api.spec.ConfigObjectNode;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkMiniClusterSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkVersion;
import org.apache.flink.kubernetes.operator.api.spec.JobSpec;
import org.apache.flink.kubernetes.operator.api.spec.KubernetesDeploymentMode;
import org.apache.flink.kubernetes.operator.api.spec.Resource;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.standalone.StandaloneKubernetesConfigOptionsInternal;
import org.apache.flink.kubernetes.operator.utils.FlinkUtils;
import org.apache.flink.kubernetes.operator.utils.ResourceConfigUtils;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.runtime.jobmanager.HighAvailabilityMode;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.StringUtils;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.client.utils.Serialization;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.configuration.DeploymentOptions.SHUTDOWN_ON_APPLICATION_FINISH;
import static org.apache.flink.configuration.DeploymentOptions.SUBMIT_FAILED_JOB_ON_APPLICATION_ERROR;
import static org.apache.flink.configuration.DeploymentOptionsInternal.CONF_DIR;
import static org.apache.flink.configuration.WebOptions.CANCEL_ENABLE;
import static org.apache.flink.kubernetes.configuration.KubernetesConfigOptions.REST_SERVICE_EXPOSED_TYPE;
import static org.apache.flink.kubernetes.operator.standalone.StandaloneKubernetesConfigOptionsInternal.ClusterMode.APPLICATION;
import static org.apache.flink.kubernetes.operator.standalone.StandaloneKubernetesConfigOptionsInternal.ClusterMode.SESSION;
import static org.apache.flink.kubernetes.operator.utils.FlinkUtils.mergePodTemplates;
import static org.apache.flink.kubernetes.utils.Constants.CONFIG_FILE_LOG4J_NAME;
import static org.apache.flink.kubernetes.utils.Constants.CONFIG_FILE_LOGBACK_NAME;

/**
 * Builder to get effective flink config from {@link FlinkDeployment} or {@link FlinkMiniCluster}.
 */
public class FlinkConfigBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkConfigBuilder.class);

    public static final ConfigOption<FlinkVersion> FLINK_VERSION =
            ConfigOptions.key("$internal.flink.version")
                    .enumType(FlinkVersion.class)
                    .noDefaultValue();

    protected static final String GENERATED_FILE_PREFIX = "flink_op_generated_";
    protected static final Duration DEFAULT_CHECKPOINTING_INTERVAL = Duration.ofMinutes(5);

    private final String namespace;
    private final String clusterId;
    private final FlinkDeploymentSpec spec;
    private final Configuration effectiveConfig;

    protected FlinkConfigBuilder(FlinkDeployment deployment, Configuration flinkConf) {
        this(
                deployment.getMetadata().getNamespace(),
                deployment.getMetadata().getName(),
                deployment.getSpec(),
                flinkConf);
    }

    protected FlinkConfigBuilder(
            String namespace, String clusterId, FlinkDeploymentSpec spec, Configuration flinkConf) {
        this.namespace = namespace;
        this.clusterId = clusterId;
        this.spec = spec;
        this.effectiveConfig = flinkConf;
    }

    protected FlinkConfigBuilder applyImage() {
        applyImage(effectiveConfig, spec.getImage(), spec.getFlinkVersion());
        return this;
    }

    private static void applyImage(Configuration conf, String image, FlinkVersion flinkVersion) {
        if (!StringUtils.isNullOrWhitespaceOnly(image)) {
            String configKey;
            if (flinkVersion.isEqualOrNewer(FlinkVersion.v1_17)) {
                configKey = KubernetesConfigOptions.CONTAINER_IMAGE.key();
            } else {
                configKey = "kubernetes.container.image";
            }
            conf.setString(configKey, image);
        }
    }

    protected FlinkConfigBuilder applyImagePullPolicy() {
        applyImagePullPolicy(effectiveConfig, spec.getImagePullPolicy());
        return this;
    }

    private static void applyImagePullPolicy(Configuration conf, String imagePullPolicy) {
        if (!StringUtils.isNullOrWhitespaceOnly(imagePullPolicy)) {
            conf.set(
                    KubernetesConfigOptions.CONTAINER_IMAGE_PULL_POLICY,
                    KubernetesConfigOptions.ImagePullPolicy.valueOf(imagePullPolicy));
        }
    }

    protected FlinkConfigBuilder applyFlinkConfiguration() {
        applyFlinkConfiguration(
                effectiveConfig, spec.getFlinkConfiguration(), spec.getFlinkVersion());
        return this;
    }

    private static void applyFlinkConfiguration(
            Configuration conf, ConfigObjectNode flinkConfiguration, FlinkVersion flinkVersion) {
        // Parse config from spec's flinkConfiguration
        if (flinkConfiguration != null && !flinkConfiguration.isEmpty()) {
            flinkConfiguration.asFlatMap().forEach(conf::setString);
        }

        // Adapt default rest service type from 1.15+
        setDefaultConf(
                conf,
                REST_SERVICE_EXPOSED_TYPE,
                KubernetesConfigOptions.ServiceExposedType.ClusterIP);
        // Set 'web.cancel.enable' to false to avoid users accidentally cancelling jobs.
        setDefaultConf(conf, CANCEL_ENABLE, false);
        conf.set(FLINK_VERSION, flinkVersion);
    }

    protected static void applyJobConfig(String name, Configuration conf, JobSpec jobSpec) {
        // Set 'pipeline.name' to resource name by default for application deployments.
        setDefaultConf(conf, PipelineOptions.NAME, name);

        // With last-state upgrade mode, set the default value of
        // 'execution.checkpointing.interval'
        // to 5 minutes when HA is enabled.
        if (jobSpec.getUpgradeMode() == UpgradeMode.LAST_STATE) {
            setDefaultConf(
                    conf,
                    CheckpointingOptions.CHECKPOINTING_INTERVAL,
                    DEFAULT_CHECKPOINTING_INTERVAL);
        }
        setDefaultConf(
                conf,
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        if (jobSpec.getAllowNonRestoredState() != null) {
            FlinkUtils.setStateRecoveryOption(
                    conf,
                    StateRecoveryOptions.SAVEPOINT_IGNORE_UNCLAIMED_STATE,
                    jobSpec.getAllowNonRestoredState());
        }

        if (jobSpec.getEntryClass() != null) {
            conf.set(ApplicationConfiguration.APPLICATION_MAIN_CLASS, jobSpec.getEntryClass());
        }

        if (jobSpec.getArgs() != null) {
            conf.set(ApplicationConfiguration.APPLICATION_ARGS, Arrays.asList(jobSpec.getArgs()));
        }
    }

    protected FlinkConfigBuilder applyLogConfiguration() throws IOException {
        applyLogConfiguration(effectiveConfig, spec.getLogConfiguration());
        return this;
    }

    private static void applyLogConfiguration(
            Configuration conf, Map<String, String> logConfiguration) throws IOException {
        if (logConfiguration != null) {
            String confDir =
                    createLogConfigFiles(
                            logConfiguration.get(CONFIG_FILE_LOG4J_NAME),
                            logConfiguration.get(CONFIG_FILE_LOGBACK_NAME));
            conf.set(CONF_DIR, confDir);
        }
    }

    @VisibleForTesting
    protected static PodTemplateSpec applyResourceRequirementsToPodTemplate(
            PodTemplateSpec podTemplate, ResourceRequirements requirements) {
        if (requirements == null) {
            return podTemplate;
        }

        // cpu and memory are applied through Flink configuration; only the remaining resources
        // (e.g. ephemeral-storage) are carried in the pod template to avoid configuring them twice.
        Map<String, Quantity> requests = filterPodTemplateResources(requirements.getRequests());
        Map<String, Quantity> limits = filterPodTemplateResources(requirements.getLimits());

        if (requests.isEmpty() && limits.isEmpty()) {
            return podTemplate;
        }

        PodTemplateSpec outPodTemplate =
                (podTemplate == null)
                        ? new PodTemplateSpec()
                        : ReconciliationUtils.clone(podTemplate);

        if (outPodTemplate.getSpec() == null) {
            outPodTemplate.setSpec(new PodSpec());
        }
        PodSpec podSpec = outPodTemplate.getSpec();

        Optional<Container> mainContainerOpt =
                podSpec.getContainers().stream()
                        .filter(c -> c.getName().equals(Constants.MAIN_CONTAINER_NAME))
                        .findFirst();

        Container mainContainer;
        if (mainContainerOpt.isPresent()) {
            mainContainer = mainContainerOpt.get();
        } else {
            mainContainer = new Container();
            mainContainer.setName(Constants.MAIN_CONTAINER_NAME);
            podSpec.getContainers().add(mainContainer);
        }

        if (mainContainer.getResources() == null) {
            mainContainer.setResources(new ResourceRequirements());
        }

        // Merge requests, overwriting any existing values
        if (!requests.isEmpty()) {
            if (mainContainer.getResources().getRequests() == null) {
                mainContainer.getResources().setRequests(new HashMap<>());
            }
            mainContainer.getResources().getRequests().putAll(requests);
        }

        // Merge limits, overwriting any existing values
        if (!limits.isEmpty()) {
            if (mainContainer.getResources().getLimits() == null) {
                mainContainer.getResources().setLimits(new HashMap<>());
            }
            mainContainer.getResources().getLimits().putAll(limits);
        }

        return outPodTemplate;
    }

    /**
     * Returns a copy of the given resource map with cpu/memory removed, since those are routed
     * through Flink configuration rather than the pod template.
     */
    private static Map<String, Quantity> filterPodTemplateResources(
            Map<String, Quantity> resources) {
        Map<String, Quantity> filtered = new HashMap<>();
        if (resources != null) {
            for (Map.Entry<String, Quantity> entry : resources.entrySet()) {
                if (!CrdConstants.CPU.equals(entry.getKey())
                        && !CrdConstants.MEMORY.equals(entry.getKey())) {
                    filtered.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return filtered;
    }

    protected FlinkConfigBuilder applyPodTemplate() throws IOException {
        PodTemplateSpec commonPodTemplate = spec.getPodTemplate();
        boolean mergeByName =
                effectiveConfig.get(KubernetesOperatorConfigOptions.POD_TEMPLATE_MERGE_BY_NAME);

        PodTemplateSpec jmPodTemplate;
        if (spec.getJobManager() != null) {
            jmPodTemplate =
                    mergePodTemplates(
                            commonPodTemplate, spec.getJobManager().getPodTemplate(), mergeByName);

            jmPodTemplate =
                    applyResourcesToPodTemplate(
                            jmPodTemplate,
                            spec.getJobManager().getResources(),
                            spec.getJobManager().getResource());
        } else {
            jmPodTemplate = ReconciliationUtils.clone(commonPodTemplate);
        }

        if (effectiveConfig.get(
                KubernetesOperatorConfigOptions.OPERATOR_JM_STARTUP_PROBE_ENABLED)) {
            if (jmPodTemplate == null) {
                jmPodTemplate = new PodTemplateSpec();
            }
            FlinkUtils.addStartupProbe(jmPodTemplate);
        }

        String jmTemplateFile = null;
        if (jmPodTemplate != null) {
            jmTemplateFile = createTempFile(jmPodTemplate);
            effectiveConfig.set(KubernetesConfigOptions.JOB_MANAGER_POD_TEMPLATE, jmTemplateFile);
        }

        PodTemplateSpec tmPodTemplate;
        if (spec.getTaskManager() != null) {
            tmPodTemplate =
                    mergePodTemplates(
                            commonPodTemplate, spec.getTaskManager().getPodTemplate(), mergeByName);

            tmPodTemplate =
                    applyResourcesToPodTemplate(
                            tmPodTemplate,
                            spec.getTaskManager().getResources(),
                            spec.getTaskManager().getResource());
        } else {
            tmPodTemplate = ReconciliationUtils.clone(commonPodTemplate);
        }

        if (tmPodTemplate != null) {
            effectiveConfig.set(
                    KubernetesConfigOptions.TASK_MANAGER_POD_TEMPLATE,
                    tmPodTemplate.equals(jmPodTemplate)
                            ? jmTemplateFile
                            : createTempFile(tmPodTemplate));
        }

        return this;
    }

    protected FlinkConfigBuilder applyServiceAccount() {
        applyServiceAccount(effectiveConfig, spec.getServiceAccount());
        return this;
    }

    private static void applyServiceAccount(Configuration conf, String serviceAccount) {
        if (serviceAccount != null) {
            conf.set(KubernetesConfigOptions.KUBERNETES_SERVICE_ACCOUNT, serviceAccount);
        }
    }

    protected FlinkConfigBuilder applyJobManagerSpec() {
        if (spec.getJobManager() != null) {
            applyResourceConfig(
                    spec.getJobManager().getResources(), spec.getJobManager().getResource(), true);
            if (spec.getJobManager().getReplicas() > 0) {
                effectiveConfig.set(
                        KubernetesConfigOptions.KUBERNETES_JOBMANAGER_REPLICAS,
                        spec.getJobManager().getReplicas());
            }
        }
        return this;
    }

    /**
     * Routes a JobManager/TaskManager resource definition into the Flink configuration, preferring
     * the new {@code resources} field and falling back to the deprecated {@code resource} field.
     * When both are set the deprecated field is ignored, matching {@link
     * #applyResourcesToPodTemplate}.
     */
    private void applyResourceConfig(
            ResourceRequirements resources, Resource resource, boolean isJM) {
        if (ResourceConfigUtils.hasResourceRequirements(resources)) {
            if (resource != null) {
                LOG.warn(
                        "Both the deprecated 'resource' and the new 'resources' fields are set for "
                                + "the {}; the deprecated 'resource' field is ignored in favor of "
                                + "'resources'.",
                        isJM ? "JobManager" : "TaskManager");
            }
            setResourceRequirements(resources, effectiveConfig, isJM);
        } else if (resource != null) {
            setResource(resource, effectiveConfig, isJM);
        }
    }

    /**
     * Applies a JobManager/TaskManager resource definition to its pod template, preferring the new
     * {@code resources} field and falling back to the deprecated {@code resource} field. Mirrors
     * the precedence in {@link #applyResourceConfig}.
     */
    private PodTemplateSpec applyResourcesToPodTemplate(
            PodTemplateSpec podTemplate, ResourceRequirements resources, Resource resource) {
        if (ResourceConfigUtils.hasResourceRequirements(resources)) {
            return applyResourceRequirementsToPodTemplate(podTemplate, resources);
        }
        return applyResourceToPodTemplate(podTemplate, resource);
    }

    /**
     * Sets Flink configuration from Kubernetes ResourceRequirements, handling both requests (for
     * Flink config values) and limits (for computing limit factors).
     *
     * @param resourceRequirements the Kubernetes resource requirements
     * @param effectiveConfig the Flink configuration to populate
     * @param isJM true for JobManager, false for TaskManager
     */
    private void setResourceRequirements(
            ResourceRequirements resourceRequirements,
            Configuration effectiveConfig,
            boolean isJM) {
        if (!ResourceConfigUtils.hasResourceRequirements(resourceRequirements)) {
            return;
        }

        var memoryConfigOption =
                isJM
                        ? JobManagerOptions.TOTAL_PROCESS_MEMORY
                        : TaskManagerOptions.TOTAL_PROCESS_MEMORY;

        // Kubernetes defaults requests to limits when requests are omitted, so derive the Flink
        // configuration values from requests and fall back to limits when a request is absent.
        Quantity memory =
                ResourceConfigUtils.getRequestOrLimit(resourceRequirements, CrdConstants.MEMORY);
        if (memory != null) {
            effectiveConfig.setString(
                    memoryConfigOption.key(),
                    ResourceConfigUtils.parseResourceMemoryString(memory.toString()));
        }

        Quantity cpu =
                ResourceConfigUtils.getRequestOrLimit(resourceRequirements, CrdConstants.CPU);
        if (cpu != null) {
            configureCpu(cpu.getNumericalAmount().doubleValue(), effectiveConfig, isJM);
        }

        // Limit factors (limits / requests) are only meaningful when both are explicitly set.
        ResourceConfigUtils.computeLimitFactor(resourceRequirements, CrdConstants.CPU)
                .ifPresent(
                        factor ->
                                effectiveConfig.set(
                                        isJM
                                                ? KubernetesConfigOptions
                                                        .JOB_MANAGER_CPU_LIMIT_FACTOR
                                                : KubernetesConfigOptions
                                                        .TASK_MANAGER_CPU_LIMIT_FACTOR,
                                        factor));
        ResourceConfigUtils.computeLimitFactor(resourceRequirements, CrdConstants.MEMORY)
                .ifPresent(
                        factor ->
                                effectiveConfig.set(
                                        isJM
                                                ? KubernetesConfigOptions
                                                        .JOB_MANAGER_MEMORY_LIMIT_FACTOR
                                                : KubernetesConfigOptions
                                                        .TASK_MANAGER_MEMORY_LIMIT_FACTOR,
                                        factor));
    }

    protected FlinkConfigBuilder applyTaskManagerSpec() {
        if (spec.getTaskManager() != null) {
            applyResourceConfig(
                    spec.getTaskManager().getResources(),
                    spec.getTaskManager().getResource(),
                    false);
            if (spec.getTaskManager().getReplicas() != null
                    && spec.getTaskManager().getReplicas() > 0) {
                effectiveConfig.set(
                        StandaloneKubernetesConfigOptionsInternal.KUBERNETES_TASKMANAGER_REPLICAS,
                        spec.getTaskManager().getReplicas());
            }
        }

        if (spec.getJob() != null
                && KubernetesDeploymentMode.getDeploymentMode(spec)
                        == KubernetesDeploymentMode.STANDALONE) {
            if (!effectiveConfig.contains(
                    StandaloneKubernetesConfigOptionsInternal.KUBERNETES_TASKMANAGER_REPLICAS)) {
                effectiveConfig.set(
                        StandaloneKubernetesConfigOptionsInternal.KUBERNETES_TASKMANAGER_REPLICAS,
                        FlinkUtils.getNumTaskManagers(effectiveConfig, getParallelism()));
            }
        }
        return this;
    }

    protected FlinkConfigBuilder applyJobOrSessionSpec() throws URISyntaxException {
        KubernetesDeploymentMode deploymentMode = KubernetesDeploymentMode.getDeploymentMode(spec);

        if (spec.getJob() != null) {
            JobSpec jobSpec = spec.getJob();
            effectiveConfig.set(
                    DeploymentOptions.TARGET, KubernetesDeploymentTarget.APPLICATION.getName());

            if (deploymentMode == KubernetesDeploymentMode.NATIVE && jobSpec.getJarURI() != null) {
                effectiveConfig.set(
                        PipelineOptions.JARS,
                        Collections.singletonList(new URI(jobSpec.getJarURI()).toString()));
            }
            effectiveConfig.set(CoreOptions.DEFAULT_PARALLELISM, getParallelism());

            applyApplicationJobConfig(clusterId, effectiveConfig, jobSpec);
        } else {
            effectiveConfig.set(
                    DeploymentOptions.TARGET, KubernetesDeploymentTarget.SESSION.getName());
        }

        if (deploymentMode == KubernetesDeploymentMode.STANDALONE) {
            effectiveConfig.set(DeploymentOptions.TARGET, "remote");
            effectiveConfig.set(
                    StandaloneKubernetesConfigOptionsInternal.CLUSTER_MODE,
                    spec.getJob() == null ? SESSION : APPLICATION);

            if (spec.getJob() != null && spec.getJob().getJarURI() != null) {
                if (isFetchedByStandaloneEntrypoint(spec.getJob())) {
                    effectiveConfig.set(
                            StandaloneKubernetesConfigOptionsInternal.APPLICATION_JAR_URI,
                            new URI(spec.getJob().getJarURI()).toString());
                } else {
                    effectiveConfig.set(
                            PipelineOptions.CLASSPATHS,
                            Collections.singletonList(getStandaloneJarURI(spec.getJob())));
                }
            }
        }
        return this;
    }

    /**
     * JARs the JVM cannot open as a {@link URL}, like S3 ones, fail on {@code pipeline.classpaths},
     * so they go to the standalone entrypoint's {@code --jars} option (Flink 1.19+). Other jars
     * stay on the classpath, as {@code --jars} refuses raw http by default.
     */
    private boolean isFetchedByStandaloneEntrypoint(JobSpec jobSpec) throws URISyntaxException {
        URI jarURI = new URI(jobSpec.getJarURI());
        if (jarURI.getScheme() == null
                || "local".equals(jarURI.getScheme())
                || !spec.getFlinkVersion().isEqualOrNewer(FlinkVersion.v1_19)) {
            return false;
        }

        try {
            jarURI.toURL();
            return false;
        } catch (MalformedURLException ignored) {
            return true;
        }
    }

    /** Job config for application clusters, which run a single job. */
    private static void applyApplicationJobConfig(
            String clusterId, Configuration conf, JobSpec jobSpec) {
        // We need to keep the application clusters around for proper operator behaviour
        conf.set(SHUTDOWN_ON_APPLICATION_FINISH, false);
        setDefaultConf(conf, SUBMIT_FAILED_JOB_ON_APPLICATION_ERROR, true);

        // Generic shared job config logic
        applyJobConfig(clusterId, conf, jobSpec);
    }

    private String getStandaloneJarURI(JobSpec jobSpec) throws URISyntaxException {
        URI uri = new URI(jobSpec.getJarURI());

        // Standalone mode takes file:// for a jar inside the image, while native mode takes
        // local://, so convert local:// and a path without a scheme to file://
        if (uri.getScheme() == null || "local".equals(uri.getScheme())) {
            uri =
                    new URI(
                            "file",
                            uri.getAuthority() == null ? "" : uri.getAuthority(),
                            uri.getPath(),
                            uri.getQuery(),
                            uri.getFragment());
        }

        return uri.toASCIIString();
    }

    private int getParallelism() {
        if (spec.getTaskManager() != null && spec.getTaskManager().getReplicas() != null) {
            if (spec.getJob().getParallelism() > 0) {
                if (KubernetesDeploymentMode.STANDALONE.equals(spec.getMode())
                        && !effectiveConfig.get(
                                KubernetesOperatorConfigOptions
                                        .JOB_PARALLELISM_DERIVE_FROM_REPLICAS)) {
                    return spec.getJob().getParallelism();
                }
                LOG.warn(
                        "Job parallelism setting is ignored as TaskManager replicas are set, in standalone mode set {} to false to use it",
                        KubernetesOperatorConfigOptions.JOB_PARALLELISM_DERIVE_FROM_REPLICAS.key());
            }
            return spec.getTaskManager().getReplicas()
                    * effectiveConfig.get(TaskManagerOptions.NUM_TASK_SLOTS);
        }

        if (KubernetesDeploymentMode.STANDALONE.equals(spec.getMode())) {
            Optional<Integer> maxOverrideParallelism =
                    getMaxParallelismFromOverrideConfig(effectiveConfig);
            if (maxOverrideParallelism.isPresent() && maxOverrideParallelism.get() > 0) {
                return maxOverrideParallelism.get();
            }
        }

        return spec.getJob().getParallelism();
    }

    private static Optional<Integer> getMaxParallelismFromOverrideConfig(Configuration conf) {
        return conf.getOptional(PipelineOptions.PARALLELISM_OVERRIDES)
                .flatMap(
                        overrides ->
                                overrides.values().stream()
                                        .map(Integer::valueOf)
                                        .max(Integer::compareTo));
    }

    protected Configuration build() {
        applyClusterConfig(effectiveConfig, namespace, clusterId);
        return effectiveConfig;
    }

    private static void applyClusterConfig(Configuration conf, String namespace, String clusterId) {
        // Set cluster config
        conf.set(KubernetesConfigOptions.NAMESPACE, namespace);
        conf.set(KubernetesConfigOptions.CLUSTER_ID, clusterId);
        if (HighAvailabilityMode.isHighAvailabilityModeActivated(conf)) {
            conf.set(HighAvailabilityOptions.HA_CLUSTER_ID, clusterId);
        }
    }

    public static Configuration buildFrom(
            String namespace, String clusterId, FlinkDeploymentSpec spec, Configuration flinkConfig)
            throws IOException, URISyntaxException {
        return new FlinkConfigBuilder(namespace, clusterId, spec, flinkConfig)
                .applyFlinkConfiguration()
                .applyLogConfiguration()
                .applyImage()
                .applyImagePullPolicy()
                .applyServiceAccount()
                .applyPodTemplate()
                .applyJobManagerSpec()
                .applyTaskManagerSpec()
                .applyJobOrSessionSpec()
                .build();
    }

    /**
     * Builds the effective config for a {@link FlinkMiniCluster}. The pod template and resources
     * aren't included, as the MiniCluster pod is built from the spec directly, but the CPU and
     * memory configuration is derived from the resources.
     */
    public static Configuration buildFrom(
            String namespace,
            String clusterId,
            FlinkMiniClusterSpec spec,
            Configuration flinkConfig)
            throws IOException {
        applyFlinkConfiguration(flinkConfig, spec.getFlinkConfiguration(), spec.getFlinkVersion());
        // After flinkConfiguration, so CPU and memory options there take precedence
        MiniClusterResourceConfigUtils.applyResourceConfig(
                flinkConfig, spec.getResources(), spec.getPodTemplate());
        applyLogConfiguration(flinkConfig, spec.getLogConfiguration());
        applyImage(flinkConfig, spec.getImage(), spec.getFlinkVersion());
        applyImagePullPolicy(flinkConfig, spec.getImagePullPolicy());
        applyServiceAccount(flinkConfig, spec.getServiceAccount());

        var job = spec.getJob();
        flinkConfig.set(CoreOptions.DEFAULT_PARALLELISM, job.getParallelism());
        // MiniClusters can't add TaskManagers after startup, so default task slots if not
        // specified. As for a standalone FlinkDeployment, this covers parallelism overrides.
        var slots =
                Math.max(
                        job.getParallelism(),
                        getMaxParallelismFromOverrideConfig(flinkConfig).orElse(0));
        setDefaultConf(flinkConfig, TaskManagerOptions.NUM_TASK_SLOTS, slots);
        applyApplicationJobConfig(clusterId, flinkConfig, job);

        applyClusterConfig(flinkConfig, namespace, clusterId);
        return flinkConfig;
    }

    private static <T> void setDefaultConf(Configuration conf, ConfigOption<T> option, T value) {
        if (!conf.contains(option)) {
            conf.set(option, value);
        }
    }

    private void setResource(Resource resource, Configuration effectiveConfig, boolean isJM) {
        if (resource != null) {
            var memoryConfigOption =
                    isJM
                            ? JobManagerOptions.TOTAL_PROCESS_MEMORY
                            : TaskManagerOptions.TOTAL_PROCESS_MEMORY;
            if (resource.getMemory() != null) {
                effectiveConfig.setString(
                        memoryConfigOption.key(),
                        ResourceConfigUtils.parseResourceMemoryString(resource.getMemory()));
            }

            configureCpu(resource, effectiveConfig, isJM);
        }
    }

    private void configureCpu(Resource resource, Configuration conf, boolean isJM) {
        if (resource.getCpu() == null) {
            return;
        }
        configureCpu(resource.getCpu(), conf, isJM);
    }

    private void configureCpu(double cpu, Configuration conf, boolean isJM) {
        ConfigOption<Double> cpuConfigOption =
                isJM
                        ? KubernetesConfigOptions.JOB_MANAGER_CPU
                        : KubernetesConfigOptions.TASK_MANAGER_CPU;
        // Set new config all the time to simplify reading side
        conf.set(cpuConfigOption, cpu);

        if (!spec.getFlinkVersion().isEqualOrNewer(FlinkVersion.v1_17)) {
            String legacyKey = isJM ? "kubernetes.jobmanager.cpu" : "kubernetes.taskmanager.cpu";
            conf.set(ConfigOptions.key(legacyKey).doubleType().noDefaultValue(), cpu);
        }
    }

    @VisibleForTesting
    protected static PodTemplateSpec applyResourceToPodTemplate(
            PodTemplateSpec podTemplate, Resource resource) {
        if (resource == null
                || StringUtils.isNullOrWhitespaceOnly(resource.getEphemeralStorage())) {
            return podTemplate;
        }

        if (podTemplate == null) {
            var newPodTemplate = new PodTemplateSpec();
            newPodTemplate.setSpec(createPodSpecWithResource(resource));
            return newPodTemplate;
        } else if (podTemplate.getSpec() == null) {
            podTemplate.setSpec(createPodSpecWithResource(resource));
            return podTemplate;
        } else {
            boolean hasMainContainer = false;
            for (Container container : podTemplate.getSpec().getContainers()) {
                if (container.getName().equals(Constants.MAIN_CONTAINER_NAME)) {
                    decorateContainerWithEphemeralStorage(
                            container, resource.getEphemeralStorage());
                    hasMainContainer = true;
                }
            }

            if (!hasMainContainer) {
                podTemplate
                        .getSpec()
                        .getContainers()
                        .add(
                                decorateContainerWithEphemeralStorage(
                                        new Container(), resource.getEphemeralStorage()));
            }
        }

        return podTemplate;
    }

    private static PodSpec createPodSpecWithResource(Resource resource) {
        PodSpec spec = new PodSpec();
        spec.getContainers()
                .add(
                        decorateContainerWithEphemeralStorage(
                                new Container(), resource.getEphemeralStorage()));

        return spec;
    }

    private static Container decorateContainerWithEphemeralStorage(
            Container container, String ephemeralStorage) {
        container.setName(Constants.MAIN_CONTAINER_NAME);
        ResourceRequirements resourceRequirements =
                container.getResources() == null
                        ? new ResourceRequirements()
                        : container.getResources();
        resourceRequirements
                .getLimits()
                .put(CrdConstants.EPHEMERAL_STORAGE, Quantity.parse(ephemeralStorage));
        resourceRequirements
                .getRequests()
                .put(CrdConstants.EPHEMERAL_STORAGE, Quantity.parse(ephemeralStorage));
        container.setResources(resourceRequirements);
        return container;
    }

    private static String createLogConfigFiles(String log4jConf, String logbackConf)
            throws IOException {
        File tmpDir = Files.createTempDirectory(GENERATED_FILE_PREFIX + "conf_").toFile();

        if (log4jConf != null) {
            File log4jConfFile = new File(tmpDir.getAbsolutePath(), CONFIG_FILE_LOG4J_NAME);
            Files.write(log4jConfFile.toPath(), log4jConf.getBytes());
        }

        if (logbackConf != null) {
            File logbackConfFile = new File(tmpDir.getAbsolutePath(), CONFIG_FILE_LOGBACK_NAME);
            Files.write(logbackConfFile.toPath(), logbackConf.getBytes());
        }
        return tmpDir.getAbsolutePath();
    }

    private static String createTempFile(PodTemplateSpec podTemplate) throws IOException {
        final File tmp = File.createTempFile(GENERATED_FILE_PREFIX + "podTemplate_", ".yaml");
        Files.write(tmp.toPath(), Serialization.asYaml(podTemplate).getBytes());
        return tmp.getAbsolutePath();
    }

    protected static void cleanupTmpFiles(Configuration configuration) {
        configuration
                .getOptional(KubernetesConfigOptions.JOB_MANAGER_POD_TEMPLATE)
                .ifPresent(FlinkConfigBuilder::deleteSilentlyIfGenerated);
        configuration
                .getOptional(KubernetesConfigOptions.TASK_MANAGER_POD_TEMPLATE)
                .ifPresent(FlinkConfigBuilder::deleteSilentlyIfGenerated);
        configuration
                .getOptional(DeploymentOptionsInternal.CONF_DIR)
                .ifPresent(FlinkConfigBuilder::deleteSilentlyIfGenerated);
    }

    private static void deleteSilentlyIfGenerated(String file) {
        try {
            File localFile = new File(file);
            if (!localFile.getName().startsWith(FlinkConfigBuilder.GENERATED_FILE_PREFIX)) {
                return;
            }
            LOG.debug("Deleting tmp config file {}", localFile);
            FileUtils.deleteFileOrDirectory(localFile);
        } catch (Exception err) {
            LOG.error("Could not clean up file " + file, err);
        }
    }
}
