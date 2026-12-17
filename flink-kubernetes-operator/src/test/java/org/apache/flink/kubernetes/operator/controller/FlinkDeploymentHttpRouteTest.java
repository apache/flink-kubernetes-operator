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

package org.apache.flink.kubernetes.operator.controller;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.api.status.JobManagerDeploymentStatus;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.controller.bluegreen.BlueGreenKubernetesService;
import org.apache.flink.kubernetes.operator.exception.ReconciliationException;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.StatusBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteBuilder;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRouteRule;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.http.RecordedRequest;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests HTTPRoute reconciliation through the FlinkDeployment controller. */
@EnableKubernetesMockClient(crud = true)
class FlinkDeploymentHttpRouteTest {

    private static final String HTTP_ROUTE_API = "/apis/gateway.networking.k8s.io";
    private static final String GATEWAY_NAME = "flink-gateway";

    private KubernetesClient kubernetesClient;
    private KubernetesMockServer mockServer;
    private FlinkConfigManager configManager;
    private TestingFlinkService flinkService;
    private Context<FlinkDeployment> context;
    private TestingFlinkDeploymentController controller;

    @BeforeEach
    void setup() {
        configManager = new FlinkConfigManager(new Configuration());
        flinkService = new TestingFlinkService(kubernetesClient);
        context = flinkService.getContext();
        controller = new TestingFlinkDeploymentController(configManager, flinkService);
    }

    @Test
    void testApplicationRouteLifecycleDoesNotRedeployJob() throws Exception {
        final var app = kubernetesClient.resource(TestUtils.buildApplicationCluster()).create();
        final var name = app.getMetadata().getName();
        final var namespace = app.getMetadata().getNamespace();
        app.getSpec().getFlinkConfiguration().put(RestOptions.PORT.key(), "8181");

        controller.reconcile(app, context);
        controller.reconcile(app, context);
        controller.reconcile(app, context);
        assertThat(app.getStatus().getJobManagerDeploymentStatus())
                .isEqualTo(JobManagerDeploymentStatus.READY);
        final var job = flinkService.listJobs().get(0);
        assertThat(gatewayRequests()).isEmpty();

        final var spec = routeSpec();
        spec.setHostnames(List.of("{{name}}.{{namespace}}.example.test"));
        spec.setPathPrefix("/{{namespace}}/{{name}}");
        spec.setLabels(Map.of("exposure", "flink"));
        spec.setAnnotations(Map.of("example.test/initial", "true"));
        app.getSpec().setHttpRoute(spec);
        controller.reconcile(app, context);

        final var route = routeResource(app).get();
        assertThat(route).isNotNull();
        assertThat(route.getMetadata().getOwnerReferences())
                .singleElement()
                .satisfies(owner -> assertOwner(owner, app));
        assertThat(route.getMetadata().getLabels()).containsEntry("exposure", "flink");
        assertThat(route.getMetadata().getAnnotations())
                .containsEntry("example.test/initial", "true");
        assertThat(route.getSpec().getHostnames())
                .containsExactly(name + "." + namespace + ".example.test");
        assertThat(route.getSpec().getParentRefs())
                .singleElement()
                .satisfies(
                        parent -> {
                            assertThat(parent.getName()).isEqualTo(GATEWAY_NAME);
                            assertThat(parent.getNamespace()).isEqualTo("gateway-system");
                            assertThat(parent.getSectionName()).isEqualTo("web");
                        });
        final var rule = assertBackend(route, app, 8181);
        assertPath(rule, "/" + namespace + "/" + name);
        assertThat(rule.getFilters())
                .singleElement()
                .satisfies(
                        filter -> {
                            assertThat(filter.getType()).isEqualTo("URLRewrite");
                            assertThat(filter.getUrlRewrite().getPath().getType())
                                    .isEqualTo("ReplacePrefixMatch");
                            assertThat(filter.getUrlRewrite().getPath().getReplacePrefixMatch())
                                    .isEqualTo("/");
                        });

        spec.setHostnames(List.of("updated.example.test"));
        spec.setPathPrefix("/new");
        spec.setRewritePrefix(false);
        controller.reconcile(app, context);

        final var updated = routeResource(app).get();
        assertThat(updated.getSpec().getHostnames()).containsExactly("updated.example.test");
        final var updatedRule = assertBackend(updated, app, 8181);
        assertPath(updatedRule, "/new");
        assertThat(updatedRule.getFilters()).isEmpty();
        assertThat(flinkService.listJobs()).singleElement().isSameAs(job);

        routeResource(app).delete();
        assertThat(routeResource(app).get()).isNull();
        controller.reconcile(app, context);
        assertThat(routeResource(app).get().getSpec()).isEqualTo(updated.getSpec());

        app.getSpec().setHttpRoute(null);
        controller.reconcile(app, context);
        assertThat(routeResource(app).get()).isNull();
        assertThat(flinkService.listJobs()).singleElement().isSameAs(job);
    }

    @Test
    void testSessionRouteUsesEffectiveDefaultRestPort() throws Exception {
        final var configuration = new Configuration();
        configuration.set(RestOptions.PORT, 8282);
        configManager.updateDefaultConfig(configuration);
        final var deployment = TestUtils.buildSessionCluster();
        deployment.getSpec().setHttpRoute(routeSpec());
        final var session = kubernetesClient.resource(deployment).create();

        controller.reconcile(session, context);

        final var route = routeResource(session).get();
        assertThat(route).isNotNull();
        final var rule = assertBackend(route, session, 8282);
        assertPath(rule, "/");
        assertThat(rule.getFilters()).isEmpty();
        assertThat(flinkService.getSessions()).containsExactly(session.getMetadata().getName());

        assertThat(gatewayRequests())
                .anySatisfy(request -> assertThat(request.getMethod()).isEqualTo("POST"));
        controller.reconcile(session, context);
        controller.reconcile(session, context);
        controller.reconcile(session, context);
        assertThat(gatewayRequests())
                .allSatisfy(request -> assertThat(request.getMethod()).isEqualTo("GET"));
    }

    @Test
    void testRouteFailureCanBeRetriedAfterControllerRestart() throws Exception {
        final var deployment = TestUtils.buildApplicationCluster();
        deployment.getSpec().setHttpRoute(routeSpec());
        final var resource = kubernetesClient.resource(deployment);
        final var app = resource.create();
        final var routePath = routePath(app);
        final var forbidden =
                new StatusBuilder()
                        .withCode(403)
                        .withReason("Forbidden")
                        .withMessage("HTTPRoute write denied")
                        .build();
        mockServer.expect().post().withPath(routePath).andReturn(403, forbidden).once();

        assertThatThrownBy(() -> controller.reconcile(app, context))
                .isInstanceOf(ReconciliationException.class)
                .hasRootCauseInstanceOf(KubernetesClientException.class);
        assertThat(routeResource(app).get()).isNull();
        final var job = flinkService.listJobs().get(0);

        controller = new TestingFlinkDeploymentController(configManager, flinkService);
        controller.reconcile(resource.get(), context);
        assertThat(routeResource(app).get()).isNotNull();
        assertThat(flinkService.listJobs()).singleElement().isSameAs(job);

        final var withoutRoute = resource.get();
        withoutRoute.getSpec().setHttpRoute(null);
        kubernetesClient.resource(withoutRoute).update();
        mockServer
                .expect()
                .delete()
                .withPath(routePath + "/" + app.getMetadata().getName())
                .andReturn(403, forbidden)
                .once();

        assertThatThrownBy(() -> controller.reconcile(resource.get(), context))
                .isInstanceOf(ReconciliationException.class)
                .hasRootCauseInstanceOf(KubernetesClientException.class);
        assertThat(routeResource(app).get()).isNotNull();

        controller = new TestingFlinkDeploymentController(configManager, flinkService);
        controller.reconcile(resource.get(), context);
        assertThat(routeResource(app).get()).isNull();
        assertThat(flinkService.listJobs()).singleElement().isSameAs(job);
    }

    @Test
    void testForeignSameNameRouteIsPreserved() throws Exception {
        final var deployment = TestUtils.buildSessionCluster();
        deployment.getSpec().setHttpRoute(routeSpec());
        final var session = kubernetesClient.resource(deployment).create();
        final var foreignRoute =
                kubernetesClient
                        .resource(
                                new HTTPRouteBuilder()
                                        .withNewMetadata()
                                        .withName(session.getMetadata().getName())
                                        .withNamespace(session.getMetadata().getNamespace())
                                        .addNewOwnerReference()
                                        .withApiVersion(session.getApiVersion())
                                        .withKind(session.getKind())
                                        .withName(session.getMetadata().getName())
                                        .withUid("different-flink-deployment-uid")
                                        .withController(true)
                                        .endOwnerReference()
                                        .endMetadata()
                                        .withNewSpec()
                                        .withHostnames("foreign.example.test")
                                        .endSpec()
                                        .build())
                        .create();

        assertThatThrownBy(() -> controller.reconcile(session, context))
                .isInstanceOf(ReconciliationException.class);
        assertThat(routeResource(session).get()).isEqualTo(foreignRoute);

        session.getSpec().setHttpRoute(null);
        controller.reconcile(session, context);
        assertThat(routeResource(session).get()).isEqualTo(foreignRoute);
    }

    @Test
    void testUnconfiguredDeploymentDoesNotUseUnavailableGatewayApi() throws Exception {
        mockServer.setUnsupported(HTTP_ROUTE_API);
        final var session = kubernetesClient.resource(TestUtils.buildSessionCluster()).create();

        controller.reconcile(session, context);
        controller.reconcile(session, context);
        controller.reconcile(session, context);

        assertThat(session.getStatus().getJobManagerDeploymentStatus())
                .isEqualTo(JobManagerDeploymentStatus.READY);
        assertThat(gatewayRequests()).isEmpty();
    }

    @Test
    void testBlueGreenChildDoesNotWriteRoute() throws Exception {
        final var deployment = TestUtils.buildApplicationCluster();
        final var parent = new FlinkBlueGreenDeployment();
        parent.setMetadata(
                new ObjectMetaBuilder()
                        .withName("blue-green-parent")
                        .withNamespace(deployment.getMetadata().getNamespace())
                        .withUid("8626a04e-fd85-4467-a067-b535a7e55c3b")
                        .build());
        deployment
                .getMetadata()
                .setOwnerReferences(
                        BlueGreenKubernetesService.getDependentObjectMeta(parent)
                                .getOwnerReferences());
        deployment.getSpec().setHttpRoute(routeSpec());
        final var child = kubernetesClient.resource(deployment).create();

        controller.reconcile(child, context);

        assertThat(flinkService.listJobs()).hasSize(1);
        assertThat(gatewayRequests())
                .extracting(RecordedRequest::getMethod)
                .doesNotContain("POST", "PUT", "PATCH", "DELETE");
    }

    @ParameterizedTest
    @ValueSource(strings = {"parentRefs", "pathPrefix"})
    void testInvalidRouteSpecIsRejectedBeforeDeployment(String field) throws Exception {
        final var spec = routeSpec();
        if (field.equals("parentRefs")) {
            spec.getParentRefs().get(0).setName("");
        } else {
            spec.setPathPrefix("relative/path");
        }
        final var deployment = TestUtils.buildApplicationCluster();
        deployment.getSpec().setHttpRoute(spec);
        final var app = kubernetesClient.resource(deployment).create();

        controller.reconcile(app, context);

        assertThat(controller.flinkResourceEvents())
                .anySatisfy(
                        event ->
                                assertThat(event.getReason())
                                        .isEqualTo(EventRecorder.Reason.ValidationError.name()));
        assertThat(app.getStatus().getError()).containsIgnoringCase(field);
        assertThat(flinkService.listJobs()).isEmpty();
        assertThat(gatewayRequests()).isEmpty();
    }

    private Resource<HTTPRoute> routeResource(FlinkDeployment deployment) {
        return kubernetesClient
                .resources(HTTPRoute.class)
                .inNamespace(deployment.getMetadata().getNamespace())
                .withName(deployment.getMetadata().getName());
    }

    private static String routePath(FlinkDeployment deployment) {
        return HTTP_ROUTE_API
                + "/v1/namespaces/"
                + deployment.getMetadata().getNamespace()
                + "/httproutes";
    }

    private static HttpRouteSpec routeSpec() {
        final var parent = new HttpRouteSpec.ParentReference();
        parent.setName(GATEWAY_NAME);
        parent.setNamespace("gateway-system");
        parent.setSectionName("web");
        final var spec = new HttpRouteSpec();
        spec.setParentRefs(List.of(parent));
        return spec;
    }

    private static void assertOwner(OwnerReference owner, FlinkDeployment deployment) {
        assertThat(owner.getUid()).isEqualTo(deployment.getMetadata().getUid()).isNotBlank();
        assertThat(owner.getName()).isEqualTo(deployment.getMetadata().getName());
        assertThat(owner.getKind()).isEqualTo(deployment.getKind());
        assertThat(owner.getApiVersion()).isEqualTo(deployment.getApiVersion());
        assertThat(owner.getController()).isTrue();
    }

    private static HTTPRouteRule assertBackend(
            HTTPRoute route, FlinkDeployment deployment, int port) {
        assertThat(route.getSpec().getRules()).hasSize(1);
        final var rule = route.getSpec().getRules().get(0);
        assertThat(rule.getBackendRefs())
                .singleElement()
                .satisfies(
                        backend -> {
                            assertThat(backend.getName())
                                    .isEqualTo(deployment.getMetadata().getName() + "-rest");
                            assertThat(backend.getPort()).isEqualTo(port);
                        });
        return rule;
    }

    private static void assertPath(HTTPRouteRule rule, String path) {
        assertThat(rule.getMatches())
                .singleElement()
                .satisfies(
                        match -> {
                            assertThat(match.getPath().getType()).isEqualTo("PathPrefix");
                            assertThat(match.getPath().getValue()).isEqualTo(path);
                        });
    }

    private List<RecordedRequest> gatewayRequests() throws InterruptedException {
        final var requests = new ArrayList<RecordedRequest>();
        RecordedRequest request;
        while ((request = mockServer.takeRequest(50, TimeUnit.MILLISECONDS)) != null) {
            if (request.getPath().startsWith(HTTP_ROUTE_API)) {
                requests.add(request);
            }
        }
        return requests;
    }
}
