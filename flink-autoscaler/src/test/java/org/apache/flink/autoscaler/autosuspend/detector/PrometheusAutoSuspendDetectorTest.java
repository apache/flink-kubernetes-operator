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

package org.apache.flink.autoscaler.autosuspend.detector;

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.prometheus.TestingPrometheusClient;
import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_ENDPOINT;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_QUERY;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link PrometheusAutoSuspendDetector}. */
class PrometheusAutoSuspendDetectorTest {

    @Test
    void testFiresWhileTheQueryReturnsANonZeroSample() throws Exception {
        var client = new TestingPrometheusClient();
        var detector =
                new PrometheusAutoSuspendDetector<JobID, JobAutoSuspendContext<JobID>>(client);
        var conf = new Configuration();
        conf.set(PROMETHEUS_ENDPOINT, "http://prometheus:9090");
        conf.set(PROMETHEUS_QUERY, "sum(rate(in[10m])) == bool 0");
        conf.set(PROMETHEUS_TIMEOUT, Duration.ofSeconds(2));
        var ctx =
                new JobAutoSuspendContext<>(
                        new JobID(), conf, DesiredJobState.RUNNING, Instant.now());

        assertThat(detector.shouldSuspend(ctx, new JobStateOverride(), Instant.now())).isEmpty();
        assertThat(client.getEndpoint()).isEqualTo("http://prometheus:9090");
        assertThat(client.getQuery()).isEqualTo("sum(rate(in[10m])) == bool 0");
        assertThat(client.getTimeout()).isEqualTo(Duration.ofSeconds(2));

        client.setNonZeroSample(true);
        assertThat(detector.shouldSuspend(ctx, new JobStateOverride(), Instant.now()))
                .contains("prometheus sum(rate(in[10m])) == bool 0");
    }
}
