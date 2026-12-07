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

package org.apache.flink.autoscaler.autoresume;

import org.apache.flink.annotation.Internal;
import org.apache.flink.autoscaler.autoresume.context.JobAutoResumeContext;

/**
 * Flink Job AutoResumer. Decides whether a suspended job should be resumed and keeps a job it
 * resumed against the requested state running.
 *
 * @param <KEY> The job key.
 * @param <Context> Instance of {@link JobAutoResumeContext}.
 */
@Internal
public interface JobAutoResumer<KEY, Context extends JobAutoResumeContext<KEY>> {

    void resume(Context context) throws Exception;
}
