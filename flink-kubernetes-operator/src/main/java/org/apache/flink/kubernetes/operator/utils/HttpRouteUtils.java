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

package org.apache.flink.kubernetes.operator.utils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.utils.Constants;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteRuleBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReference;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReferenceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.operator.utils.EventSourceUtils.LABEL_COMPONENT_HTTPROUTE;

/** HTTPRoute utilities. */
@Slf4j
public class HttpRouteUtils {

    private static final String REST_SVC_NAME_SUFFIX = "-rest";
    public static final String ROOT = "/";
    public static final String DEFAULT_GATEWAY_GROUP = "gateway.networking.k8s.io";
    public static final String DEFAULT_GATEWAY_KIND = "Gateway";

    public static final String HTTPROUTE_MANAGEMENT_OFF_BUT_SPEC_SET =
            "HTTPRoute management is turned off but httpRoute set in spec";
    public static final String HTTPROUTE_MANAGEMENT = "HttpRouteManagement";

    public static void reconcileHttpRoute(
            FlinkResourceContext<?> ctx,
            FlinkDeploymentSpec spec,
            Configuration effectiveConfig,
            KubernetesClient client,
            EventRecorder eventRecorder) {
        if (!ctx.getOperatorConfig().isManageHttpRoute()) {
            if (spec.getHttpRoute() != null) {
                eventRecorder.triggerEvent(
                        ctx.getResource(),
                        EventRecorder.Type.Warning,
                        HTTPROUTE_MANAGEMENT,
                        HTTPROUTE_MANAGEMENT_OFF_BUT_SPEC_SET,
                        EventRecorder.Component.Operator,
                        client);
            }
            return;
        }

        var objectMeta = ctx.getResource().getMetadata();
        if (spec.getHttpRoute() != null) {
            var route =
                    getHttpRoute(
                            objectMeta,
                            spec.getHttpRoute(),
                            effectiveConfig,
                            objectMeta.getName() + REST_SVC_NAME_SUFFIX);
            setOwnerReference(ctx.getResource(), Collections.singletonList(route));
            log.info("Updating HTTPRoute {}", route.getMetadata().getName());
            client.resource(route)
                    .inNamespace(objectMeta.getNamespace())
                    .createOr(NonDeletingOperation::update);
        } else {
            if (ctx.getJosdkContext() != null) {
                ctx.getJosdkContext()
                        .getSecondaryResource(HTTPRoute.class)
                        .ifPresent(r -> client.resource(r).delete());
            }
        }
    }

    public static HTTPRoute getHttpRoute(
            ObjectMeta objectMeta,
            HttpRouteSpec spec,
            Configuration effectiveConfig,
            String serviceName) {
        var labels = new HashMap<>(Optional.ofNullable(spec.getLabels()).orElse(Map.of()));
        labels.put(Constants.LABEL_COMPONENT_KEY, LABEL_COMPONENT_HTTPROUTE);

        final var restPort = effectiveConfig.get(RestOptions.PORT);
        final var name = objectMeta.getName();
        final var namespace = objectMeta.getNamespace();

        var path =
                Optional.ofNullable(spec.getPathPrefix())
                        .filter(StringUtils::isNotBlank)
                        .map(p -> substitute(p, name, namespace))
                        .orElse(ROOT);

        var rewrite = !ROOT.equals(path) && !Boolean.FALSE.equals(spec.getRewritePrefix());

        var ruleBuilder =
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
                        .withPort(restPort)
                        .withWeight(1)
                        .endBackendRef();

        if (rewrite) {
            ruleBuilder
                    .addNewFilter()
                    .withType("URLRewrite")
                    .withNewUrlRewrite()
                    .withNewPath()
                    .withType("ReplacePrefixMatch")
                    .withReplacePrefixMatch(ROOT)
                    .endPath()
                    .endUrlRewrite()
                    .endFilter();
        }

        var hostnames =
                Optional.ofNullable(spec.getHostnames()).orElse(List.of()).stream()
                        .map(h -> substitute(h, name, namespace))
                        .collect(Collectors.toList());

        var parentRefs = toParentRefs(spec.getParentRefs());

        return new HTTPRouteBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .withLabels(labels)
                .withAnnotations(spec.getAnnotations())
                .endMetadata()
                .withNewSpec()
                .withParentRefs(parentRefs)
                .withHostnames(hostnames)
                .withRules(ruleBuilder.build())
                .endSpec()
                .build();
    }

    public static List<ParentReference> toParentRefs(List<ParentReference> refs) {
        if (refs == null) {
            return Collections.emptyList();
        }
        return refs.stream()
                .map(
                        r -> {
                            var builder =
                                    new ParentReferenceBuilder()
                                            .withName(r.getName())
                                            .withGroup(
                                                    Optional.ofNullable(r.getGroup())
                                                            .orElse(DEFAULT_GATEWAY_GROUP))
                                            .withKind(
                                                    Optional.ofNullable(r.getKind())
                                                            .orElse(DEFAULT_GATEWAY_KIND));

                            Optional.ofNullable(r.getNamespace()).ifPresent(builder::withNamespace);
                            Optional.ofNullable(r.getSectionName())
                                    .ifPresent(builder::withSectionName);
                            Optional.ofNullable(r.getPort()).ifPresent(builder::withPort);

                            return builder.build();
                        })
                .collect(Collectors.toList());
    }

    private static void setOwnerReference(HasMetadata owner, List<HasMetadata> resources) {
        final var ownerReference =
                new OwnerReferenceBuilder()
                        .withName(owner.getMetadata().getName())
                        .withApiVersion(owner.getApiVersion())
                        .withUid(owner.getMetadata().getUid())
                        .withKind(owner.getKind())
                        .withController(true)
                        .withBlockOwnerDeletion(true)
                        .build();
        resources.forEach(
                resource ->
                        resource.getMetadata()
                                .setOwnerReferences(Collections.singletonList(ownerReference)));
    }

    public static String substitute(String template, String name, String namespace) {
        if (template == null) {
            return null;
        }

        return RoutingConstants.NAMESPACE_PTN
                .matcher(RoutingConstants.NAME_PTN.matcher(template).replaceAll(name))
                .replaceAll(namespace);
    }
}
