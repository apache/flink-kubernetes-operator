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

package org.apache.flink.autoscaler.prometheus;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PrometheusClient}. */
class PrometheusClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final PrometheusClient client = new PrometheusClient();

    private HttpServer server;
    private String endpoint;
    private volatile int status = 200;
    private volatile String body;
    private volatile long delayMillis;
    private volatile String requestedQuery;

    @BeforeEach
    void setup() throws IOException {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext(
                "/api/v1/query",
                exchange -> {
                    requestedQuery =
                            URLDecoder.decode(
                                    exchange.getRequestURI().getRawQuery(), StandardCharsets.UTF_8);
                    try {
                        Thread.sleep(delayMillis);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    var bytes = body.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(status, bytes.length);
                    exchange.getResponseBody().write(bytes);
                    exchange.close();
                });
        server.start();
        endpoint = "http://localhost:" + server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void testVectorResult() throws Exception {
        body = vector("0", "3.5");
        assertThat(client.hasNonZeroSample(endpoint, "up", TIMEOUT)).isTrue();

        body = vector("0", "0");
        assertThat(client.hasNonZeroSample(endpoint, "up", TIMEOUT)).isFalse();

        // A comparison without the bool modifier returns no sample when it does not hold
        body = vector();
        assertThat(client.hasNonZeroSample(endpoint, "up", TIMEOUT)).isFalse();

        body = vector("NaN");
        assertThat(client.hasNonZeroSample(endpoint, "up", TIMEOUT)).isFalse();
    }

    @Test
    void testScalarResult() throws Exception {
        body =
                "{\"status\":\"success\",\"data\":{\"resultType\":\"scalar\",\"result\":[1.5,\"1\"]}}";
        assertThat(client.hasNonZeroSample(endpoint, "scalar(up)", TIMEOUT)).isTrue();

        body =
                "{\"status\":\"success\",\"data\":{\"resultType\":\"scalar\",\"result\":[1.5,\"0\"]}}";
        assertThat(client.hasNonZeroSample(endpoint, "scalar(up)", TIMEOUT)).isFalse();
    }

    @Test
    void testQueryIsEncodedAndEndpointMayEndWithSlash() throws Exception {
        body = vector("1");
        var query = "sum(rate(messages_total{topic=\"orders\"}[1m])) > 0";

        assertThat(client.hasNonZeroSample(endpoint + "/", query, TIMEOUT)).isTrue();
        assertThat(requestedQuery).isEqualTo("query=" + query);
    }

    @Test
    void testFailedQueryIsAnError() {
        status = 422;
        body = "{\"status\":\"error\",\"error\":\"parse error\"}";

        assertThatThrownBy(() -> client.hasNonZeroSample(endpoint, "up{", TIMEOUT))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("422")
                .hasMessageContaining("parse error");
    }

    @Test
    void testTimeout() {
        body = vector("1");
        delayMillis = 2000;

        assertThatThrownBy(() -> client.hasNonZeroSample(endpoint, "up", Duration.ofMillis(200)))
                .isInstanceOf(HttpTimeoutException.class);
    }

    @Test
    void testValidate() {
        assertThat(PrometheusClient.validate("endpoint", "http://prometheus:9090", "query", "up"))
                .isEmpty();
        assertThat(PrometheusClient.validate("endpoint", null, "query", "up")).isPresent();
        assertThat(PrometheusClient.validate("endpoint", "prometheus:9090", "query", "up"))
                .isPresent();
        assertThat(PrometheusClient.validate("endpoint", "http://prometheus:9090", "query", " "))
                .isPresent();
    }

    private static String vector(String... values) {
        var samples = new StringBuilder();
        for (var value : values) {
            if (samples.length() > 0) {
                samples.append(',');
            }
            samples.append("{\"metric\":{},\"value\":[1.5,\"").append(value).append("\"]}");
        }
        return "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":["
                + samples
                + "]}}";
    }
}
