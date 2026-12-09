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

import org.apache.flink.annotation.Internal;
import org.apache.flink.autoscaler.autoresume.context.JobAutoResumeContext;

import java.time.Instant;
import java.util.Optional;

/**
 * Decides whether a suspended job should be resumed. Returns the reason to resume, or empty to keep
 * the job suspended.
 *
 * @param <KEY> The job key.
 * @param <Context> Instance of {@link JobAutoResumeContext}.
 */
@Internal
public interface AutoResumeTrigger<KEY, Context extends JobAutoResumeContext<KEY>> {

    Optional<String> shouldResume(Context ctx, Instant now) throws Exception;
}
