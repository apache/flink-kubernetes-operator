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
import org.apache.flink.autoscaler.utils.CalendarUtils;

import java.time.Instant;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_EXPRESSION;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_TIMEZONE;
import static org.apache.flink.autoscaler.config.AutoSuspendOptions.CRON_WINDOW;

/**
 * Suspends a job once a time of the configured cron expression has passed since the job started
 * running. A job that was resumed after such a time is therefore not suspended again by it.
 */
public class CronAutoSuspendDetector<KEY, Context extends JobAutoSuspendContext<KEY>>
        implements AutoSuspendDetector<KEY, Context> {

    @Override
    public Optional<String> shouldSuspend(Context ctx, JobStateOverride state, Instant now)
            throws Exception {
        var runningSince = ctx.getRunningSince();
        if (runningSince.isEmpty()) {
            return Optional.empty();
        }
        var conf = ctx.getConfiguration();
        var expression = conf.get(CRON_EXPRESSION);
        return CalendarUtils.hasFireTimeBetween(
                        expression,
                        conf.get(CRON_TIMEZONE),
                        conf.get(CRON_WINDOW),
                        runningSince.get(),
                        now)
                ? Optional.of("cron " + expression)
                : Optional.empty();
    }
}
