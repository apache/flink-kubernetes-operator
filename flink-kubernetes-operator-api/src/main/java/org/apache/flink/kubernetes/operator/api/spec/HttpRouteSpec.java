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
import io.fabric8.generator.annotation.Required;
import io.fabric8.generator.annotation.Size;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/** Gateway API HTTPRoute spec for exposing the Flink REST/UI endpoint. */
@Experimental
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class HttpRouteSpec {

    /** Gateways to which the route should attach. */
    @Required
    @Size(min = 1, max = 32)
    private List<ParentReference> parentRefs;

    /** Hostnames for the route. Supports {{name}} and {{namespace}} placeholders. */
    @Size(max = 16)
    private List<String> hostnames;

    /** Optional path prefix. Supports {{name}} and {{namespace}}. Defaults to "/". */
    private String pathPrefix;

    /** Rewrite a non-root path prefix to "/" before forwarding. Defaults to true. */
    private Boolean rewritePrefix;

    /** Route annotations. */
    private Map<String, String> annotations;

    /** Route labels. */
    private Map<String, String> labels;

    /** Reference to an existing Gateway and optionally one of its listeners. */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class ParentReference {
        /** Gateway name. */
        @Required private String name;

        /** Gateway namespace. Defaults to the FlinkDeployment namespace. */
        private String namespace;

        /** Gateway listener name. Defaults to all compatible listeners. */
        private String sectionName;
    }
}
