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

package org.apache.flink.autoscaler.jobstate;

import org.apache.flink.annotation.Experimental;

/**
 * Stores the {@link JobStateOverride} of a job. A stored override has to be durable before the job
 * state is actually changed, otherwise a crash in between loses the decision.
 *
 * @param <KEY> The job key.
 * @param <Context> The context of the feature using the store.
 */
@Experimental
public interface JobStateOverrideStore<KEY, Context> {

    JobStateOverride get(Context ctx) throws Exception;

    void store(Context ctx, JobStateOverride override) throws Exception;
}
