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

# CRD group rebrand (`flink.apache.org` → `flink.acceldata.io`)

This tooling turns **any** upstream release of the Flink Kubernetes Operator into a
build whose CRDs live in our own API group, so it can run in a shared cluster next
to an upstream install without the two fighting over the same CRDs:

| upstream                                     | rebranded                                      |
|----------------------------------------------|------------------------------------------------|
| `flinkdeployments.flink.apache.org`          | `flinkdeployments.flink.acceldata.io`          |
| `flinksessionjobs.flink.apache.org`          | `flinksessionjobs.flink.acceldata.io`          |
| `flinkstatesnapshots.flink.apache.org`       | `flinkstatesnapshots.flink.acceldata.io`       |
| `flinkbluegreendeployments.flink.apache.org` | `flinkbluegreendeployments.flink.acceldata.io` |

Upstream code is never edited by hand. Each rebranded branch is
**upstream ref + one generated commit**, so moving to a new release means
re-running one command instead of resolving merge conflicts.

## Files

```
hack/
  rebrand-core.sh   # engine: --dry-run / apply / --verify / --ref (new branch from any release)
  rebrand-test.sh   # local-cluster checks T1–T8
  rebrand.conf      # the only rebrand-specific input: groups, CRD plurals, protected lines
  REBRAND.md        # this file
```

## Rebranding a release

```bash
# 0. Make the upstream ref available locally if it is not yet (e.g. a new release tag)
git fetch https://github.com/apache/flink-kubernetes-operator.git 'refs/tags/release-1.17.0:refs/tags/release-1.17.0'

# 1. Preview. Review the "kept" section: anything new there that IS the CRD group
#    means the release encodes the group in a new way (see "When to touch the engine").
hack/rebrand-core.sh --ref release-1.16 --dry-run

# 2. Generate the branch feature/rebrand-release-1-16 (your checkout is not touched)
hack/rebrand-core.sh --ref release-1.16

# 3. Zero-drift proof: the build regenerates the CRDs from CrdConstants.API_GROUP and
#    copies them into helm/.../crds. If the rebrand is complete nothing changes.
git checkout feature/rebrand-release-1-16
mvn clean install -DskipTests -T1C && git status --short      # expect: empty
hack/rebrand-core.sh --verify

# 4. Unit tests, as for any upstream build
mvn clean verify
```

`--ref` accepts any branch, tag or SHA (`release-1.16`, `release-1.16.1`, `origin/main`, …).
Use `--branch-name` to pick the branch name. Nothing is pushed. The tooling itself
lives on `feature/crd-rebrand-tooling` and is copied into every generated branch.

In CI, rebrand a fresh upstream clone in place instead:

```bash
git clone --depth 1 -b release-1.16.0 https://github.com/apache/flink-kubernetes-operator.git upstream
hack/rebrand-core.sh --dir upstream            # rewrite in place, fails if incomplete
docker build -t <registry>/flink-kubernetes-operator:1.16.0-acceldata upstream
```

## What is rewritten — and what is deliberately not

`flink.apache.org` is also the Apache Flink website/mailing-list domain and a label
prefix, so the engine never does a blunt find/replace. It rewrites the string only
where it is used **as the CRD group**:

| pattern                                  | where it shows up                                                     |
|------------------------------------------|-----------------------------------------------------------------------|
| `"flink.apache.org"`                     | `CrdConstants.API_GROUP` (the source of truth), webhook `apiGroups`   |
| `<plural>.flink.apache.org`              | CRD names, generated CRD file names, pom includes/RAT excludes, docs  |
| `flink.apache.org/<version>`             | `apiVersion` in examples, e2e data, tests, docs                       |
| `group:` / `- flink.apache.org`          | CRD `spec.group`, Helm RBAC `apiGroups` lists                         |
| `flink.apache.org_<plural>.yaml`         | OLM bundle file names                                                 |

Kept as-is (they are not the CRD group, and only ever touch objects the rebranded
operator owns, so they cannot clash with an upstream install):

- `flink.apache.org/canary` label, `flinkdeployment.flink.apache.org/generation` label
- `mutationwebhook.flink.apache.org` / `validationwebhook.flink.apache.org` webhook entry names
- website, mailing-list and Maven `<url>` references
- `raw.githubusercontent.com/apache/flink-kubernetes-operator/...` — the upstream CRD
  schema baselines used by `CrdCompatibilityChecker` (it compares schemas only, so the
  upstream files remain valid baselines). Protected via `PROTECT_LINE_PATTERNS`.

Everything JOSDK and fabric8 derive from the CRD class follows automatically: the
watched resources, finalizer (`flinkdeployments.flink.acceldata.io/finalizer`),
owner references on the JobManager Deployment, and the CRD YAML.

## Testing in a local cluster

```bash
# CRD-level checks (T1–T7) — needs only kubectl + helm and a local cluster
hack/rebrand-test.sh --context kind-<cluster> --install-old

# Full operator reconcile (T8) — build the image from the rebranded tree and load it
docker build -t localhost/flink-kubernetes-operator:rebrand .
kind load docker-image localhost/flink-kubernetes-operator:rebrand --name <cluster>
#   (podman: podman save -o op.tar <img> &&
#    KIND_EXPERIMENTAL_PROVIDER=podman kind load image-archive op.tar --name <cluster>)
hack/rebrand-test.sh --context kind-<cluster> --install-old \
    --operator-image localhost/flink-kubernetes-operator:rebrand

hack/rebrand-test.sh --context kind-<cluster> --cleanup
```

The test script refuses non-local kube-contexts unless `--allow-any-context` is passed.
Use `--helm-arg` (repeatable) to pass extra Helm flags to the T8 install, such as a
registry pull secret or a longer `--timeout`.

### amd64 image from an Apple Silicon machine

Build the Maven stage natively (jars are architecture-independent) and only the
runtime stage as amd64, which is much faster than emulating the whole build:

```bash
sed 's#^FROM maven:#FROM --platform=$BUILDPLATFORM maven:#' Dockerfile > /tmp/Dockerfile.amd64
podman build --platform linux/amd64 -f /tmp/Dockerfile.amd64 -t <registry>/flink-kubernetes-operator:<tag> .
```

To run that amd64 image on an arm64 kind cluster (qemu emulation), add
`--helm-arg '--set=operatorPod.env[0].name=DISABLE_JEMALLOC' --helm-arg '--set-string=operatorPod.env[0].value=true'`
and a longer startup probe (`--helm-arg --set=operatorHealth.startupProbe.failureThreshold=120 --helm-arg --timeout=25m`).
jemalloc hangs under qemu-user. This only affects emulation, so keep jemalloc on real amd64 nodes.

## Installing next to an upstream operator

The CRDs no longer collide, but a few **cluster-scoped** Helm objects are still
named by values, not by group. Give them distinct names:

```bash
helm install flink-operator-acceldata helm/flink-kubernetes-operator -n <our-namespace> \
  --set rbac.operatorRole.name=flink-operator-acceldata \
  --set rbac.operatorRoleBinding.name=flink-operator-acceldata-role-binding \
  --set image.repository=<registry>/flink-kubernetes-operator --set image.tag=<tag>
```

The webhook configurations are named `flink-operator-<namespace>-webhook-configuration`,
so use a different namespace from the upstream operator. With both CRDs installed,
short names such as `kubectl get flinkdeployments` are ambiguous; use the fully
qualified `flinkdeployments.flink.acceldata.io`.

**Migration:** `flinkdeployments.flink.acceldata.io` is a distinct kind from the
upstream one and has no conversion path. Existing `flink.apache.org` resources are
not adopted. Re-create them with `apiVersion: flink.acceldata.io/v1beta1`.

## When to touch the engine

- **New CRD in a future release:** picked up automatically from
  `helm/*/crds/<plural>.flink.apache.org-v*.yml` (with a warning). Add it to
  `PLURALS` in `rebrand.conf` to silence the warning.
- **New upstream URL that must keep pointing upstream:** add a regex to
  `PROTECT_LINE_PATTERNS`.
- **`--dry-run` shows a "kept" line that is really the CRD group** (for example the
  group built by string concatenation): extend the rules in `rebrand-core.sh`, then
  confirm with the zero-drift build and `--verify`.
