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
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReference;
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

    /** Gateway API parent references. */
    private List<ParentReference> parentRefs;

    /** Hostnames for the route. Supports {{name}} and {{namespace}} placeholders. */
    private List<String> hostnames;

    /** Optional path prefix. Defaults to "/". */
    private String pathPrefix;

    /**
     * Whether to rewrite the path prefix to "/" before forwarding. Defaults to true when pathPrefix
     * is not "/".
     */
    private Boolean rewritePrefix;

    /** Route annotations. */
    private Map<String, String> annotations;

    /** Route labels. */
    private Map<String, String> labels;
}
