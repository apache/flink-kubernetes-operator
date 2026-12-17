---
title: "Gateway API HTTPRoute"
weight: 5
type: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Gateway API HTTPRoute

Set `spec.httpRoute` on an application or session `FlinkDeployment` to expose the JobManager REST API and Web UI through an existing Gateway.
Deployments that have never set this field require no Gateway API resources or permissions.
[Ingress]({{< ref "docs/custom-resource/ingress" >}}) continues to work independently.

This field is for `FlinkDeployment` resources outside a blue/green rollout.
On Kubernetes clusters that enforce CRD CEL validation, the blue/green CRD rejects `spec.template.spec.httpRoute` because exposing both child deployments would send traffic to the candidate before cutover.
On clusters that do not enforce CEL validation, or with older CRDs, the operator ignores this field on blue/green children and removes any route it previously managed for the child.

## Prerequisites

- Install the Gateway API v1 HTTPRoute CRD and a compatible Gateway controller. Configure a Gateway listener that allows routes from the deployment namespace.
- Update the operator CRDs and install or upgrade the Helm chart with `--set rbac.httpRouteRule.create=true`. This option defaults to `false`. If you manage RBAC separately, grant the operator `get`, `create`, `update` and `delete` on `httproutes.gateway.networking.k8s.io` in each watched deployment namespace.
- Configure DNS, TLS and access controls at the Gateway. The Web UI shares its endpoint with the REST API, which can run and cancel jobs.

## Route a deployment

Add this fragment to a `FlinkDeployment` whose Gateway is named `shared` in the `networking` namespace.

```yaml
spec:
  httpRoute:
    parentRefs:
      - name: shared
        namespace: networking
        sectionName: https
    hostnames:
      - "{{name}}.{{namespace}}.example.com"
```

For a deployment called `orders` in namespace `jobs`, the operator creates an HTTPRoute named `orders` in `jobs`.
Requests for `orders.jobs.example.com` match the path prefix `/` and go to the `orders-rest` Service on the effective Flink `rest.port` (default `8081`).
Use `kubectl describe httproute orders -n jobs` to check the Gateway controller's `Accepted` and `ResolvedRefs` conditions.
The operator does not wait for these conditions before running Flink.

Specify at least one Gateway in `parentRefs`. Omit `namespace` for a Gateway in the deployment namespace and `sectionName` for all compatible listeners.
Omitting `hostnames` matches all hosts allowed by the listener.
Both `hostnames` and `pathPrefix` accept `{{name}}` and `{{namespace}}`.

For path-based routing, set `pathPrefix: "/{{namespace}}/{{name}}"` and open the UI at `/jobs/orders/`.
By default the operator rewrites a non-root prefix to `/` using the Gateway API `URLRewrite` filter.
Use a controller that supports prefix rewriting, or set `rewritePrefix: false` to pass the path through unchanged.
Optional `labels` and `annotations` apply to the HTTPRoute.

## Updates and removal

The operator checks the route on each normal reconciliation after deploying Flink.
Changing only `httpRoute` updates routing without restarting Flink. The operator recreates a missing route and leaves any same-name route owned by someone else untouched.
If a route operation fails, check operator events and permissions. The operator retries independently of Flink submission.

Remove `spec.httpRoute` to delete the managed route. Wait for removal before revoking permissions.
When you delete the FlinkDeployment, Kubernetes garbage collection removes its route through the owner reference.
