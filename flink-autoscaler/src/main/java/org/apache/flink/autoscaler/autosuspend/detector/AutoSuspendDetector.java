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

import org.apache.flink.annotation.Internal;
import org.apache.flink.autoscaler.autosuspend.context.JobAutoSuspendContext;
import org.apache.flink.autoscaler.jobstate.JobStateOverride;

import java.time.Instant;
import java.util.Optional;

/**
 * Decides whether a running job should be suspended. Returns the reason to suspend, or empty to
 * keep the job running. A detector may keep its bookkeeping in the given state.
 *
 * @param <KEY> The job key.
 * @param <Context> Instance of {@link JobAutoSuspendContext}.
 */
@Internal
public interface AutoSuspendDetector<KEY, Context extends JobAutoSuspendContext<KEY>> {

    Optional<String> shouldSuspend(Context ctx, JobStateOverride state, Instant now)
            throws Exception;
}
