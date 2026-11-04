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

package org.apache.flink.kubernetes.operator.reconciler.diff;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.kubernetes.operator.api.bluegreen.BlueGreenDiffType;
import org.apache.flink.kubernetes.operator.api.diff.DiffType;
import org.apache.flink.kubernetes.operator.api.spec.FlinkBlueGreenDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.KubernetesDeploymentMode;

import io.fabric8.kubernetes.api.model.ObjectMeta;
import lombok.NonNull;

import java.util.Map;
import java.util.Optional;

/**
 * Diff class for comparing FlinkBlueGreenDeploymentSpec objects. Provides specialized comparison
 * logic that delegates nested FlinkDeploymentSpec comparison to ReflectiveDiffBuilder.
 */
@Experimental
public class FlinkBlueGreenDeploymentSpecDiff {

    private final FlinkBlueGreenDeploymentSpec left;
    private final FlinkBlueGreenDeploymentSpec right;
    private final KubernetesDeploymentMode deploymentMode;

    public FlinkBlueGreenDeploymentSpecDiff(
            KubernetesDeploymentMode deploymentMode,
            @NonNull FlinkBlueGreenDeploymentSpec left,
            @NonNull FlinkBlueGreenDeploymentSpec right) {
        this.deploymentMode = deploymentMode;
        this.left = left;
        this.right = right;

        // Validate that neither spec is null
        validateSpecs();
    }

    /**
     * Compares the Blue/Green deployment specs and returns the appropriate diff type. The
     * comparison focuses on the nested FlinkDeploymentSpec differences, plus the template labels,
     * which are copied to the child.
     *
     * @return BlueGreenDiffType indicating the type of difference found
     */
    public BlueGreenDiffType compare() {
        FlinkDeploymentSpec leftSpec = left.getTemplate().getSpec();
        FlinkDeploymentSpec rightSpec = right.getTemplate().getSpec();

        // Check for suspend/resume state changes first - these take highest precedence
        // for in-place suspension handling
        JobState leftJobState = getJobState(leftSpec);
        JobState rightJobState = getJobState(rightSpec);

        if (leftJobState != rightJobState) {
            if (rightJobState == JobState.SUSPENDED) {
                return BlueGreenDiffType.SUSPEND;
            } else if (leftJobState == JobState.SUSPENDED && rightJobState == JobState.RUNNING) {
                return BlueGreenDiffType.RESUME;
            }
        }

        // Used in Case 2, 3 & 4: Delegate to ReflectiveDiffBuilder for nested spec comparison
        // Calculate diffResult before comparison to apply in-place removal of ignored fields
        DiffResult<FlinkDeploymentSpec> diffResult =
                new ReflectiveDiffBuilder<>(deploymentMode, leftSpec, rightSpec).build();

        // Extract the diff type from ReflectiveDiffBuilder result
        DiffType diffType = diffResult.getType();

        // Case 1: Check for savepoint redeploy first (savepointRedeployNonce changed)
        // This takes precedence as it indicates user wants to redeploy from their
        // initialSavepointPath
        if (diffType == DiffType.SAVEPOINT_REDEPLOY) {
            return BlueGreenDiffType.SAVEPOINT_REDEPLOY;
        }

        // Case 2: FlinkDeploymentSpecs are identical. The template labels are copied to the
        // child, so a change to them alone still has to be patched into it
        if (leftSpec.equals(rightSpec)) {
            return templateLabels(left).equals(templateLabels(right))
                    ? BlueGreenDiffType.IGNORE
                    : BlueGreenDiffType.PATCH_CHILD;
        }

        // Case 3: ReflectiveDiffBuilder returns IGNORE
        if (diffType == DiffType.IGNORE) {
            return BlueGreenDiffType.PATCH_CHILD;
        } else {
            // Case 4: ReflectiveDiffBuilder returns anything else map it to TRANSITION
            return BlueGreenDiffType.TRANSITION;
        }
    }

    /** Gets the labels of the template metadata, empty if there are none. */
    private static Map<String, String> templateLabels(FlinkBlueGreenDeploymentSpec spec) {
        return Optional.ofNullable(spec.getTemplate().getMetadata())
                .map(ObjectMeta::getLabels)
                .orElse(Map.of());
    }

    /**
     * Gets the job state from the spec, defaulting to RUNNING if not set.
     *
     * @param spec the FlinkDeploymentSpec
     * @return the job state, or RUNNING if job or state is null
     */
    private JobState getJobState(FlinkDeploymentSpec spec) {
        if (spec.getJob() == null || spec.getJob().getState() == null) {
            return JobState.RUNNING;
        }
        return spec.getJob().getState();
    }

    /**
     * Validates that the specs and their nested components are not null. Throws
     * IllegalArgumentException if any required component is null.
     */
    private void validateSpecs() {
        if (left.getTemplate() == null) {
            throw new IllegalArgumentException("Left spec template cannot be null");
        }
        if (right.getTemplate() == null) {
            throw new IllegalArgumentException("Right spec template cannot be null");
        }
        if (left.getTemplate().getSpec() == null) {
            throw new IllegalArgumentException("Left spec template.spec cannot be null");
        }
        if (right.getTemplate().getSpec() == null) {
            throw new IllegalArgumentException("Right spec template.spec cannot be null");
        }
    }
}
