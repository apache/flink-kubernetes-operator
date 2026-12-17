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

package org.apache.flink.kubernetes.operator.utils;

import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.operator.api.CrdConstants;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.api.status.FlinkDeploymentStatus;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteRuleBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReference;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReferenceBuilder;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Manages Gateway API v1 routes to Flink REST services. */
public final class HttpRouteUtils {

    private static final String ROOT = "/";

    private HttpRouteUtils() {}

    @Nullable
    public static HttpRouteSpec getHttpRouteSpec(FlinkDeployment deployment) {
        final var spec = deployment.getSpec().getHttpRoute();
        final var owners = deployment.getMetadata().getOwnerReferences();
        if (spec == null || owners == null) {
            return spec;
        }
        // Blue/green children have non-controller owner references. Publishing a child route
        // would expose the candidate before cutover, even on clusters with older CRDs.
        for (final var owner : owners) {
            if (FlinkBlueGreenDeployment.class.getSimpleName().equals(owner.getKind())
                    && owner.getApiVersion() != null
                    && owner.getApiVersion().startsWith(CrdConstants.API_GROUP + "/")) {
                return null;
            }
        }
        return spec;
    }

    public static void reconcileHttpRoute(
            FlinkResourceContext<FlinkDeployment> ctx,
            FlinkDeployment requestedDeployment,
            StatusRecorder<FlinkDeployment, FlinkDeploymentStatus> recorder) {
        final var spec = getHttpRouteSpec(requestedDeployment);
        final var deployment = ctx.getResource();
        final var status = deployment.getStatus();
        final boolean managed = Boolean.TRUE.equals(status.getHttpRouteManaged());
        if (spec == null && !managed) {
            return;
        }
        if (spec != null && status.getReconciliationStatus().isBeforeFirstDeployment()) {
            return;
        }

        // Retrying a failed Gateway API call must not resubmit a successfully deployed cluster.
        final var client = ctx.getKubernetesClient();
        recorder.patchAndCacheStatus(deployment, client);
        final var meta = deployment.getMetadata();
        final var route =
                client.resources(HTTPRoute.class)
                        .inNamespace(meta.getNamespace())
                        .withName(meta.getName())
                        .get();
        if (spec == null) {
            if (route != null && isOwnedBy(route, deployment)) {
                client.resource(route).lockResourceVersion().delete();
            }
            status.setHttpRouteManaged(null);
            return;
        }
        if (route != null && !isOwnedBy(route, deployment)) {
            throw new IllegalStateException(
                    "HTTPRoute " + meta.getName() + " is not controlled by this FlinkDeployment");
        }
        if (!managed) {
            // Persist cleanup intent before creation, even if the API response is lost.
            status.setHttpRouteManaged(true);
            recorder.patchAndCacheStatus(deployment, client);
        }
        final var config = ctx.getDeployConfig(ReconciliationUtils.getDeployedSpec(deployment));
        final var desired =
                buildHttpRoute(
                        deployment, spec, meta.getName() + "-rest", config.get(RestOptions.PORT));
        if (route == null) {
            client.resource(desired).create();
        } else if (route.getMetadata().getDeletionTimestamp() == null
                && (!desired.getSpec().equals(route.getSpec())
                        || !Objects.equals(
                                desired.getMetadata().getLabels(), route.getMetadata().getLabels())
                        || !Objects.equals(
                                desired.getMetadata().getAnnotations(),
                                route.getMetadata().getAnnotations()))) {
            route.setSpec(desired.getSpec());
            route.getMetadata().setLabels(desired.getMetadata().getLabels());
            route.getMetadata().setAnnotations(desired.getMetadata().getAnnotations());
            client.resource(route).lockResourceVersion().update();
        }
    }

    public static boolean isOwnedBy(HTTPRoute route, HasMetadata parent) {
        return route.getOwnerReferenceFor(parent)
                .filter(
                        owner ->
                                Boolean.TRUE.equals(owner.getController())
                                        && parent.getKind().equals(owner.getKind())
                                        && parent.getApiVersion().equals(owner.getApiVersion())
                                        && parent.getMetadata().getName().equals(owner.getName()))
                .isPresent();
    }

    // Make Gateway API defaults explicit to avoid repeated writes after API server defaulting.
    public static HTTPRoute buildHttpRoute(
            HasMetadata owner, HttpRouteSpec spec, String serviceName, int port) {
        final var meta = owner.getMetadata();
        final String path =
                Optional.ofNullable(spec.getPathPrefix())
                        .map(p -> substitute(p, meta))
                        .orElse(ROOT);
        final boolean rewrite =
                !ROOT.equals(path) && !Boolean.FALSE.equals(spec.getRewritePrefix());

        final var rule =
                new HTTPRouteRuleBuilder()
                        .addNewMatch()
                        .withNewPath()
                        .withType("PathPrefix")
                        .withValue(path)
                        .endPath()
                        .endMatch()
                        .addNewBackendRef()
                        .withGroup("")
                        .withKind("Service")
                        .withName(serviceName)
                        .withWeight(1)
                        .withPort(port)
                        .endBackendRef();
        if (rewrite) {
            rule.addNewFilter()
                    .withType("URLRewrite")
                    .withNewUrlRewrite()
                    .withNewPath()
                    .withType("ReplacePrefixMatch")
                    .withReplacePrefixMatch(ROOT)
                    .endPath()
                    .endUrlRewrite()
                    .endFilter();
        }

        final var hostnames =
                Optional.ofNullable(spec.getHostnames()).orElse(List.of()).stream()
                        .map(h -> substitute(h, meta))
                        .toList();

        final var route =
                new HTTPRouteBuilder()
                        .withNewMetadata()
                        .withName(meta.getName())
                        .withNamespace(meta.getNamespace())
                        .withLabels(Objects.requireNonNullElse(spec.getLabels(), Map.of()))
                        .withAnnotations(
                                Objects.requireNonNullElse(spec.getAnnotations(), Map.of()))
                        .endMetadata()
                        .withNewSpec()
                        .withParentRefs(toParentRefs(spec.getParentRefs()))
                        .withHostnames(hostnames)
                        .withRules(rule.build())
                        .endSpec()
                        .build();
        route.addOwnerReference(owner, true, true);
        return route;
    }

    private static List<ParentReference> toParentRefs(List<HttpRouteSpec.ParentReference> refs) {
        return refs.stream()
                .map(
                        r ->
                                new ParentReferenceBuilder()
                                        .withGroup("gateway.networking.k8s.io")
                                        .withKind("Gateway")
                                        .withName(r.getName())
                                        .withNamespace(r.getNamespace())
                                        .withSectionName(r.getSectionName())
                                        .build())
                .toList();
    }

    public static String substitute(String template, ObjectMeta meta) {
        return template.replace("{{name}}", meta.getName())
                .replace("{{namespace}}", meta.getNamespace());
    }
}
