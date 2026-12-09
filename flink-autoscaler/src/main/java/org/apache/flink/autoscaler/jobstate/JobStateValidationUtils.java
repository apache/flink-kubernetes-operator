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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;

import java.time.Duration;
import java.util.Optional;

/** Checks shared by the validators of the auto-suspend and auto-resume features. */
public class JobStateValidationUtils {

    public static Optional<String> validatePositive(
            Configuration conf, ConfigOption<Duration> option) {
        var value = conf.get(option);
        return value != null && (value.isNegative() || value.isZero())
                ? Optional.of(option.key() + " must be positive")
                : Optional.empty();
    }

    public static Optional<String> validateNotNegative(
            Configuration conf, ConfigOption<Duration> option) {
        var value = conf.get(option);
        return value != null && value.isNegative()
                ? Optional.of(option.key() + " must not be negative")
                : Optional.empty();
    }
}
