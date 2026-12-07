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

package org.apache.flink.autoscaler.autosuspend.context;

import org.apache.flink.annotation.Experimental;
import org.apache.flink.autoscaler.jobstate.DesiredJobState;
import org.apache.flink.configuration.Configuration;

import lombok.Getter;
import lombok.ToString;

import javax.annotation.Nullable;

import java.time.Instant;
import java.util.Optional;

/**
 * The job as seen by an auto-suspend decision. The requested state is the one the user asks for.
 * The running time is only set while the job runs with no other operation in progress, which is the
 * only situation in which a suspend decision is taken.
 *
 * @param <KEY> The job key.
 */
@Experimental
@ToString
public class JobAutoSuspendContext<KEY> {

    @Getter private final KEY jobKey;

    @Getter private final Configuration configuration;

    @Getter private final DesiredJobState requestedState;

    @Nullable private final Instant runningSince;

    public JobAutoSuspendContext(
            KEY jobKey,
            Configuration configuration,
            DesiredJobState requestedState,
            @Nullable Instant runningSince) {
        this.jobKey = jobKey;
        this.configuration = configuration;
        this.requestedState = requestedState;
        this.runningSince = runningSince;
    }

    public Optional<Instant> getRunningSince() {
        return Optional.ofNullable(runningSince);
    }
}
