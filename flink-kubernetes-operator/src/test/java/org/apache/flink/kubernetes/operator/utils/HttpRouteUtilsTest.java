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
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.controller.FlinkDeploymentContext;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.utils.Constants;

import io.fabric8.kubernetes.api.model.Event;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReferenceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions.OPERATOR_MANAGE_HTTPROUTE;
import static org.apache.flink.kubernetes.operator.utils.EventSourceUtils.LABEL_COMPONENT_HTTPROUTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test class for {@link HttpRouteUtils}. */
@EnableKubernetesMockClient(crud = true)
class HttpRouteUtilsTest {

    KubernetesClient client;

    TestingJosdkContext<FlinkDeployment> testingJosdkContext;

    private FlinkResourceContext<?> createResourceContext(FlinkDeployment appCluster) {
        return createResourceContext(
                appCluster,
                new FlinkConfigManager(
                        Configuration.fromMap(Map.of(OPERATOR_MANAGE_HTTPROUTE.key(), "true"))));
    }

    private FlinkResourceContext<?> createResourceContext(
            FlinkDeployment appCluster, FlinkConfigManager configManager) {
        testingJosdkContext = new TestingJosdkContext<>(client);
        return new FlinkDeploymentContext(
                appCluster, testingJosdkContext, null, configManager, null, null);
    }

    @Test
    void testHttpRoute() {
        var appCluster = TestUtils.buildApplicationCluster();
        Configuration config;

        try (var configManager = new FlinkConfigManager(new Configuration())) {
            config = configManager.getDeployConfig(appCluster.getMetadata(), appCluster.getSpec());
        }

        // no httpRoute when httpRoute is null
        HttpRouteUtils.reconcileHttpRoute(
                createResourceContext(appCluster), appCluster.getSpec(), config, client, null);
        assertNull(
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get());

        // host based routing
        var parentRef = new ParentReferenceBuilder().withName("my-gateway").build();
        appCluster
                .getSpec()
                .setHttpRoute(
                        HttpRouteSpec.builder()
                                .parentRefs(List.of(parentRef))
                                .hostnames(List.of("{{name}}.{{namespace}}.example.com"))
                                .build());

        HttpRouteUtils.reconcileHttpRoute(
                createResourceContext(appCluster), appCluster.getSpec(), config, client, null);

        var route =
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get();
        assertNotNull(route);
        assertEquals(1, route.getSpec().getHostnames().size());
        assertEquals(
                appCluster.getMetadata().getName()
                        + "."
                        + appCluster.getMetadata().getNamespace()
                        + ".example.com",
                route.getSpec().getHostnames().get(0));
        assertEquals(1, route.getSpec().getRules().size());
        assertEquals(
                "/", route.getSpec().getRules().get(0).getMatches().get(0).getPath().getValue());
        assertTrue(
                route.getSpec().getRules().get(0).getFilters() == null
                        || route.getSpec().getRules().get(0).getFilters().isEmpty());

        // path based routing
        appCluster
                .getSpec()
                .setHttpRoute(
                        HttpRouteSpec.builder()
                                .parentRefs(List.of(parentRef))
                                .pathPrefix("/{{namespace}}/{{name}}")
                                .rewritePrefix(true)
                                .annotations(Map.of("custom-anno", "val"))
                                .labels(Map.of("custom-label", "val"))
                                .build());

        HttpRouteUtils.reconcileHttpRoute(
                createResourceContext(appCluster), appCluster.getSpec(), config, client, null);

        route =
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get();
        assertNotNull(route);
        assertTrue(
                route.getSpec().getHostnames() == null || route.getSpec().getHostnames().isEmpty());
        assertEquals(
                "/"
                        + appCluster.getMetadata().getNamespace()
                        + "/"
                        + appCluster.getMetadata().getName(),
                route.getSpec().getRules().get(0).getMatches().get(0).getPath().getValue());
        assertEquals(1, route.getSpec().getRules().get(0).getFilters().size());
        assertEquals(
                "/",
                route.getSpec()
                        .getRules()
                        .get(0)
                        .getFilters()
                        .get(0)
                        .getUrlRewrite()
                        .getPath()
                        .getReplacePrefixMatch());
        assertEquals(Map.of("custom-anno", "val"), route.getMetadata().getAnnotations());
        assertEquals("val", route.getMetadata().getLabels().get("custom-label"));
        assertEquals(
                LABEL_COMPONENT_HTTPROUTE,
                route.getMetadata().getLabels().get(Constants.LABEL_COMPONENT_KEY));

        // host + path based routing
        appCluster
                .getSpec()
                .setHttpRoute(
                        HttpRouteSpec.builder()
                                .parentRefs(List.of(parentRef))
                                .hostnames(List.of("example.com"))
                                .pathPrefix("/{{namespace}}/{{name}}")
                                .build());

        HttpRouteUtils.reconcileHttpRoute(
                createResourceContext(appCluster), appCluster.getSpec(), config, client, null);

        route =
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get();
        assertNotNull(route);
        assertEquals(List.of("example.com"), route.getSpec().getHostnames());
        assertEquals(
                "/"
                        + appCluster.getMetadata().getNamespace()
                        + "/"
                        + appCluster.getMetadata().getName(),
                route.getSpec().getRules().get(0).getMatches().get(0).getPath().getValue());
    }

    @Test
    void testParentRefs() {
        var parentRef =
                new ParentReferenceBuilder()
                        .withName("my-gateway")
                        .withNamespace("gw-ns")
                        .withSectionName("https")
                        .withPort(8443)
                        .build();

        var resolved = HttpRouteUtils.toParentRefs(List.of(parentRef));
        assertEquals(1, resolved.size());
        var ref = resolved.get(0);
        assertEquals("my-gateway", ref.getName());
        assertEquals("gw-ns", ref.getNamespace());
        assertEquals("https", ref.getSectionName());
        assertEquals(8443, ref.getPort());
        assertEquals(HttpRouteUtils.DEFAULT_GATEWAY_GROUP, ref.getGroup());
        assertEquals(HttpRouteUtils.DEFAULT_GATEWAY_KIND, ref.getKind());

        // empty / null handling
        assertTrue(HttpRouteUtils.toParentRefs(null).isEmpty());
        assertTrue(HttpRouteUtils.toParentRefs(Collections.emptyList()).isEmpty());
    }

    @Test
    void testSubstitute() {
        var template = "{{name}}.{{namespace}}.example.com";
        var resolved = HttpRouteUtils.substitute(template, "basic-route", "default");
        assertEquals("basic-route.default.example.com", resolved);

        template = "/{{namespace}}/{{name}}";
        resolved = HttpRouteUtils.substitute(template, "basic-route", "default");
        assertEquals("/default/basic-route", resolved);

        template = "{{NAME}}.{{NAMESPACE}}.example.com";
        resolved = HttpRouteUtils.substitute(template, "basic-route", "default");
        assertEquals("basic-route.default.example.com", resolved);

        assertNull(HttpRouteUtils.substitute(null, "basic-route", "default"));
    }

    @Test
    void testDeletesHttpRoute() {
        var appCluster = TestUtils.buildApplicationCluster();
        appCluster.getSpec().setHttpRoute(null);

        var route =
                new HTTPRouteBuilder()
                        .withNewMetadata()
                        .withName(appCluster.getMetadata().getName())
                        .withNamespace(appCluster.getMetadata().getNamespace())
                        .endMetadata()
                        .build();

        client.resources(HTTPRoute.class).resource(route).create();
        var context = createResourceContext(appCluster);
        testingJosdkContext.setSecondaryResources(Map.of(HTTPRoute.class, List.of(route)));

        HttpRouteUtils.reconcileHttpRoute(context, appCluster.getSpec(), null, client, null);

        var deletedRoute =
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get();
        assertThat(deletedRoute).isNull();
    }

    @Test
    void skipHttpRouteReconciliationIfFeatureFlagOff() {
        var events = new ArrayList<Event>();
        var eventRecorder = new EventRecorder((a, event) -> events.add(event), (a, b) -> {});
        var appCluster = TestUtils.buildApplicationCluster();
        var manager =
                new FlinkConfigManager(
                        Configuration.fromMap(Map.of(OPERATOR_MANAGE_HTTPROUTE.key(), "false")));
        var context = createResourceContext(appCluster, manager);
        context.getOperatorConfig();
        Configuration config;

        try (var configManager = new FlinkConfigManager(new Configuration())) {
            config = configManager.getDeployConfig(appCluster.getMetadata(), appCluster.getSpec());
        }

        appCluster
                .getSpec()
                .setHttpRoute(
                        HttpRouteSpec.builder()
                                .parentRefs(
                                        List.of(
                                                new ParentReferenceBuilder()
                                                        .withName("gw")
                                                        .build()))
                                .hostnames(List.of("{{name}}.{{namespace}}.example.com"))
                                .build());

        HttpRouteUtils.reconcileHttpRoute(
                context, appCluster.getSpec(), config, client, eventRecorder);

        var route =
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get();
        assertThat(route).isNull();
        assertThat(events).hasSize(1);
        assertEquals(
                HttpRouteUtils.HTTPROUTE_MANAGEMENT_OFF_BUT_SPEC_SET, events.get(0).getMessage());
    }

    @Test
    void testPathPrefixWithoutRewrite() {
        var appCluster = TestUtils.buildApplicationCluster();
        Configuration config;

        try (var configManager = new FlinkConfigManager(new Configuration())) {
            config = configManager.getDeployConfig(appCluster.getMetadata(), appCluster.getSpec());
        }

        var parentRef = new ParentReferenceBuilder().withName("my-gateway").build();
        appCluster
                .getSpec()
                .setHttpRoute(
                        HttpRouteSpec.builder()
                                .parentRefs(List.of(parentRef))
                                .pathPrefix("/{{namespace}}/{{name}}")
                                .rewritePrefix(false)
                                .build());

        HttpRouteUtils.reconcileHttpRoute(
                createResourceContext(appCluster), appCluster.getSpec(), config, client, null);

        var route =
                client.resources(HTTPRoute.class)
                        .inNamespace(appCluster.getMetadata().getNamespace())
                        .withName(appCluster.getMetadata().getName())
                        .get();
        assertNotNull(route);
        assertEquals(
                "/"
                        + appCluster.getMetadata().getNamespace()
                        + "/"
                        + appCluster.getMetadata().getName(),
                route.getSpec().getRules().get(0).getMatches().get(0).getPath().getValue());
        assertTrue(
                route.getSpec().getRules().get(0).getFilters() == null
                        || route.getSpec().getRules().get(0).getFilters().isEmpty());
    }
}
