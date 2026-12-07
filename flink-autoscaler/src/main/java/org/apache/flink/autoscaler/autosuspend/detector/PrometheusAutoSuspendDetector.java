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

import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;
import org.apache.flink.autoscaler.prometheus.PrometheusClient;

import java.time.Instant;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_ENDPOINT;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_QUERY;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.PROMETHEUS_TIMEOUT;

/**
 * Suspends a job while the configured Prometheus query returns a sample with a non-zero value. A
 * condition that has to hold for some time is expressed in the query itself.
 */
public class PrometheusAutoSuspendDetector<KEY, Context extends JobAutoSuspendContext<KEY>>
        implements AutoSuspendDetector<KEY, Context> {

    private final PrometheusClient prometheusClient;

    public PrometheusAutoSuspendDetector(PrometheusClient prometheusClient) {
        this.prometheusClient = prometheusClient;
    }

    @Override
    public Optional<String> shouldSuspend(Context ctx, JobStateOverride state, Instant now)
            throws Exception {
        var conf = ctx.getConfiguration();
        var query = conf.get(PROMETHEUS_QUERY);
        return prometheusClient.hasNonZeroSample(
                        conf.get(PROMETHEUS_ENDPOINT), query, conf.get(PROMETHEUS_TIMEOUT))
                ? Optional.of("prometheus " + query)
                : Optional.empty();
    }
}
