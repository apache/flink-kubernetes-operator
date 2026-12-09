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
import org.apache.flink.autoscaler.utils.CalendarUtils;

import java.time.Instant;
import java.util.Optional;

import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_EXPRESSION;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_TIMEZONE;
import static org.apache.flink.autoscaler.config.AutoResumeOptions.CRON_WINDOW;

/**
 * Resumes a job once a time of the configured cron expression has passed since the job was
 * suspended.
 */
public class CronAutoResumeTrigger<KEY, Context extends JobAutoResumeContext<KEY>>
        implements AutoResumeTrigger<KEY, Context> {

    @Override
    public Optional<String> shouldResume(Context ctx, Instant now) throws Exception {
        var suspendedSince = ctx.getSuspendedSince();
        if (suspendedSince.isEmpty()) {
            return Optional.empty();
        }
        var conf = ctx.getConfiguration();
        var expression = conf.get(CRON_EXPRESSION);
        return CalendarUtils.hasFireTimeBetween(
                        expression,
                        conf.get(CRON_TIMEZONE),
                        conf.get(CRON_WINDOW),
                        suspendedSince.get(),
                        now)
                ? Optional.of("cron " + expression)
                : Optional.empty();
    }
}
