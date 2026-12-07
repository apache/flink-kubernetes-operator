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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.commons.lang3.StringUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;

/** Runs instant queries against the HTTP API of a Prometheus server. */
public class PrometheusClient {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final HttpClient httpClient = HttpClient.newHttpClient();

    public boolean hasNonZeroSample(String endpoint, String query, Duration timeout)
            throws Exception {
        var uri =
                URI.create(
                        StringUtils.stripEnd(endpoint, "/")
                                + "/api/v1/query?query="
                                + URLEncoder.encode(query, StandardCharsets.UTF_8));
        var request = HttpRequest.newBuilder(uri).timeout(timeout).GET().build();
        var response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException(
                    String.format(
                            "Prometheus query failed with status %d: %s",
                            response.statusCode(), StringUtils.abbreviate(response.body(), 256)));
        }

        var data = MAPPER.readTree(response.body()).path("data");
        var result = data.path("result");
        // A scalar result is one [timestamp, value] pair, a vector result holds one per sample
        if ("scalar".equals(data.path("resultType").asText())) {
            return isNonZero(result);
        }
        for (var sample : result) {
            if (isNonZero(sample.path("value"))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isNonZero(JsonNode timestampAndValue) {
        var value = Double.parseDouble(timestampAndValue.path(1).asText("0"));
        return !Double.isNaN(value) && value != 0;
    }

    public static Optional<String> validate(
            String endpointKey,
            @Nullable String endpoint,
            String queryKey,
            @Nullable String query) {
        if (endpoint == null || !isHttpAddress(endpoint)) {
            return Optional.of(
                    String.format("Invalid Prometheus address %s in %s", endpoint, endpointKey));
        }
        if (StringUtils.isBlank(query)) {
            return Optional.of(String.format("The Prometheus query %s must be set", queryKey));
        }
        return Optional.empty();
    }

    private static boolean isHttpAddress(String endpoint) {
        try {
            var uri = URI.create(endpoint);
            return uri.getHost() != null
                    && ("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
