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

package org.apache.flink.autoscaler.autoresume.trigger;

import org.apache.flink.autoscaler.autoresume.context.JobAutoResumeContext;
import org.apache.flink.autoscaler.prometheus.PrometheusClient;

import java.time.Instant;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoResumeOptions.PROMETHEUS_ENDPOINT;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.PROMETHEUS_QUERY;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.PROMETHEUS_TIMEOUT;

/**
 * Resumes a job once the configured Prometheus query returns a sample with a non-zero value. The
 * query has to look at something outside the job, as a suspended job reports no metrics.
 */
public class PrometheusAutoResumeTrigger<KEY, Context extends JobAutoResumeContext<KEY>>
        implements AutoResumeTrigger<KEY, Context> {

    private final PrometheusClient prometheusClient;

    public PrometheusAutoResumeTrigger(PrometheusClient prometheusClient) {
        this.prometheusClient = prometheusClient;
    }

    @Override
    public Optional<String> shouldResume(Context ctx, Instant now) throws Exception {
        var conf = ctx.getConfiguration();
        var query = conf.get(PROMETHEUS_QUERY);
        return prometheusClient.hasNonZeroSample(
                        conf.get(PROMETHEUS_ENDPOINT), query, conf.get(PROMETHEUS_TIMEOUT))
                ? Optional.of("prometheus " + query)
                : Optional.empty();
    }
}
