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

package org.apache.flink.kubernetes.operator.controller.bluegreen;

import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;

import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReference;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.RouteParentStatus;
import io.fabric8.kubernetes.client.KubernetesClient;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Objects;

/** Manages one Gateway API HTTPRoute owned by a blue/green deployment. */
public final class BlueGreenHttpRoute {

    private static final String GROUP = "gateway.networking.k8s.io";
    private static final String GATEWAY = "Gateway";

    private BlueGreenHttpRoute() {}

    public static void remove(BlueGreenContext context) {
        final var parent = context.getBgDeployment();
        final var client = context.getJosdkContext().getClient();
        final var route = get(client, parent);
        if (route != null && isOwnedBy(route, parent)) {
            client.resource(route).lockResourceVersion().delete();
        }
        context.getDeploymentStatus().setHttpRouteManaged(null);
        context.getDeploymentStatus().setHttpRouteDrainPending(null);
        context.getDeploymentStatus().setHttpRouteReadyRevision(null);
    }

    /** Return the acknowledged revision, never trusting conditions returned by a write. */
    @Nullable
    static String reconcile(BlueGreenContext context, FlinkDeployment target) {
        final var parent = context.getBgDeployment();
        final var spec = parent.getSpec().getHttpRoute();
        final var client = context.getJosdkContext().getClient();
        final var desired = buildRoute(context, target, spec);
        final var route = get(client, parent);
        if (route == null) {
            client.resource(desired).create();
            return null;
        }
        if (!isOwnedBy(route, parent)) {
            throw new IllegalStateException(
                    "HTTPRoute "
                            + context.getDeploymentName()
                            + " is not controlled by this FlinkBlueGreenDeployment");
        }
        if (route.getMetadata().getDeletionTimestamp() != null) {
            return null;
        }
        if (!desired.getSpec().equals(route.getSpec())) {
            route.setSpec(desired.getSpec());
            client.resource(route).lockResourceVersion().update();
            return null;
        }

        final var generation = route.getMetadata().getGeneration();
        if (generation == null || route.getStatus() == null) {
            return null;
        }
        for (final var status : route.getStatus().getParents()) {
            if (spec.getControllerName().equals(status.getControllerName())
                    && matchesGateway(
                            status.getParentRef(), spec, parent.getMetadata().getNamespace())
                    && confirmed(status, "Accepted", generation)
                    && confirmed(status, "ResolvedRefs", generation)) {
                return route.getMetadata().getUid()
                        + "/"
                        + generation
                        + "/"
                        + spec.getControllerName();
            }
        }
        return null;
    }

    private static HTTPRoute get(KubernetesClient client, FlinkBlueGreenDeployment parent) {
        return client.resources(HTTPRoute.class)
                .inNamespace(parent.getMetadata().getNamespace())
                .withName(parent.getMetadata().getName())
                .get();
    }

    private static boolean isOwnedBy(HTTPRoute route, FlinkBlueGreenDeployment parent) {
        return route.getOwnerReferenceFor(parent)
                .filter(
                        owner ->
                                Boolean.TRUE.equals(owner.getController())
                                        && parent.getKind().equals(owner.getKind())
                                        && parent.getApiVersion().equals(owner.getApiVersion())
                                        && parent.getMetadata().getName().equals(owner.getName()))
                .isPresent();
    }

    private static boolean matchesGateway(
            ParentReference ref, HttpRouteSpec spec, String namespace) {
        return ref != null
                && GATEWAY.equals(Objects.requireNonNullElse(ref.getKind(), GATEWAY))
                && GROUP.equals(Objects.requireNonNullElse(ref.getGroup(), GROUP))
                && spec.getGatewayName().equals(ref.getName())
                && Objects.requireNonNullElse(spec.getGatewayNamespace(), namespace)
                        .equals(Objects.requireNonNullElse(ref.getNamespace(), namespace))
                && Objects.equals(spec.getSectionName(), ref.getSectionName())
                && ref.getPort() == null;
    }

    private static boolean confirmed(RouteParentStatus status, String type, Long generation) {
        return status.getConditions().stream()
                .anyMatch(
                        condition ->
                                type.equals(condition.getType())
                                        && "True".equals(condition.getStatus())
                                        && generation.equals(condition.getObservedGeneration()));
    }

    private static HTTPRoute buildRoute(
            BlueGreenContext context, FlinkDeployment target, HttpRouteSpec spec) {
        final var parent = context.getBgDeployment();
        final var config =
                context.getCtxFactory()
                        .getResourceContext(target, context.getJosdkContext())
                        .getDeployConfig(target.getSpec());
        // Make Gateway API defaults explicit so API-server defaulting does not cause repeated
        // writes.
        final var route =
                new HTTPRouteBuilder()
                        .withNewMetadata()
                        .withName(context.getDeploymentName())
                        .withNamespace(parent.getMetadata().getNamespace())
                        .endMetadata()
                        .withNewSpec()
                        .addNewParentRef()
                        .withGroup(GROUP)
                        .withKind(GATEWAY)
                        .withName(spec.getGatewayName())
                        .withNamespace(spec.getGatewayNamespace())
                        .withSectionName(spec.getSectionName())
                        .endParentRef()
                        .withHostnames(Objects.requireNonNullElse(spec.getHostnames(), List.of()))
                        .addNewRule()
                        .addNewMatch()
                        .withNewPath("PathPrefix", "/")
                        .endMatch()
                        .addNewBackendRef()
                        .withGroup("")
                        .withKind("Service")
                        .withName(target.getMetadata().getName() + "-rest")
                        .withPort(config.get(RestOptions.PORT))
                        .withWeight(1)
                        .endBackendRef()
                        .endRule()
                        .endSpec()
                        .build();
        route.addOwnerReference(parent, true, true);
        return route;
    }
}
