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

package org.apache.flink.kubernetes.operator.api.spec;

import org.apache.flink.annotation.Experimental;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.fabric8.generator.annotation.Pattern;
import io.fabric8.generator.annotation.Required;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/** Gateway API routing for the active blue/green JobManager REST service. */
@Experimental
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class HttpRouteSpec {

    /** Name of the existing Gateway. */
    @Required
    @Pattern("^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")
    private String gatewayName;

    /** Controller name from the GatewayClass whose route conditions acknowledge traffic changes. */
    @Required
    @Pattern("^[^/ ]+/[^ ]+$")
    private String controllerName;

    /** Namespace of the Gateway. Defaults to the blue/green deployment namespace. */
    private String gatewayNamespace;

    /** Listener name on the Gateway. Defaults to all compatible listeners. */
    private String sectionName;

    /** Hostnames matched by the route. Defaults to all hostnames allowed by the listener. */
    private List<String> hostnames;
}
