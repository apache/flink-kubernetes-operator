---
title: "MiniCluster Deployments"
weight: 6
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

# MiniCluster Deployments

A `FlinkMiniCluster` runs a single Flink job in a single pod, with the JobManager and the TaskManager merged into one JVM process. 
It is an alternative to a `FlinkDeployment` for small low-throughput jobs that require isolation. 

The MiniCluster runs the same Flink components as a distributed cluster, so the operation of the Flink cluster is mostly the same:

- **The same job**: a job needs nothing MiniCluster-specific. A DataStream job gets its execution environment as it would on any cluster, and SQL jobs can run with the SQL runner from the [examples](https://github.com/apache/flink-kubernetes-operator/tree/main/examples/flink-sql-runner-example).
- **The same state**: checkpoints and savepoints are format-compatible with a distributed cluster, so a job can move between a `FlinkMiniCluster` and a `FlinkDeployment` by using a savepoint.
- **The same operations**: lifecycle management, status reporting, snapshots through `FlinkStateSnapshot`, the Flink Web UI, and metric reporters all work the way they do for a `FlinkDeployment`.

## When to Use a MiniCluster

A `FlinkMiniCluster` suits small, low-throughput or intermittent jobs that need to run in isolation (so can't share a session cluster) and that don't need to scale beyond a single process.

|                        | `FlinkMiniCluster`                            | `FlinkDeployment` (application mode)                                                                 |
|------------------------|-----------------------------------------------|------------------------------------------------------------------------------------------------------|
| Pods per job           | One                                           | One JobManager plus one or more TaskManagers                                                         |
| Scaling                | Vertical, by resizing the pod                 | Horizontal, by adding TaskManagers                                                                   |
| Failure domain         | Every pod restart restarts the JobManager too | A TaskManager can fail and be replaced while the JobManager keeps running                            |
| Autoscaler             | Not supported                                 | Supported                                                                                            |
| Blue/green deployments | Not supported                                 | Supported through `FlinkBlueGreenDeployment`                                                         |
| Session jobs           | Not supported, the MiniCluster runs one job   | Supported in session mode                                                                            |
| Minimum Flink version  | 2.4                                           | See [Supported Flink Versions]({{< ref "docs/deployment/compatibility#supported-flink-versions" >}}) |

A `FlinkDeployment` always needs at least two pods, the Service that connects them, and the time for the JobManager and TaskManagers to find each other on startup. 
A `FlinkMiniCluster` avoids this.

A job that outgrows its MiniCluster can be moved to a `FlinkDeployment`, as described under [Moving Between a MiniCluster and a FlinkDeployment](#moving-between-a-minicluster-and-a-flinkdeployment).

## Requirements

- **Flink 2.4 or later**: the Operator starts the MiniCluster using the `bin/minicluster.sh` launcher, which was introduced in Flink 2.4. Set `spec.flinkVersion` to `v2_4` or later.
- **An image**: set `spec.image` to a Flink 2.4 or later image. The image is resolved the same way as for a `FlinkDeployment` (`spec.image`, then `kubernetes.container.image`, then the image of the pod template's main container).
- **A job**: `spec.job` is required. There is no session variant of a `FlinkMiniCluster` that waits for jobs to be submitted.
- **Memory**: `spec.resources` must set a memory request or limit of at least 64Mi, because the MiniCluster's memory configuration is derived from it. See [MiniCluster Resources]({{< ref "docs/managing/minicluster-resources" >}}).

## Creating a MiniCluster

A minimal `FlinkMiniCluster`, short name `flinkmc`:

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkMiniCluster
metadata:
  name: basic-minicluster
spec:
  image: flink:2.4
  flinkVersion: v2_4
  serviceAccount: flink
  resources:
    requests:
      memory: "512Mi"
      cpu: "0.5"
    limits:
      memory: "1Gi"
      cpu: "1"
  job:
    jarURI: local:///opt/flink/examples/streaming/StateMachineExample.jar
    parallelism: 1
    upgradeMode: stateless
```

The spec reuses the fields of a `FlinkDeployment` wherever the concept is the same, so a job definition can be copied between the two kinds:

| `FlinkDeployment` field                                                                                                              | `FlinkMiniCluster` field              |
|--------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------|
| `image`, `imagePullPolicy`, `flinkVersion`, `serviceAccount`, `flinkConfiguration`, `logConfiguration`, `ingress`, `restartNonce`    | The same                              |
| `job` (`jarURI`, `entryClass`, `args`, `parallelism`, `state`, `upgradeMode`, `initialSavepointPath`, `savepointRedeployNonce`, ...) | The same                              |
| `jobManager.resources`, `taskManager.resources`                                                                                      | `resources`, for the single container |
| `podTemplate`, `jobManager.podTemplate`, `taskManager.podTemplate`                                                                   | `podTemplate`, for the single pod     |
| `mode` (`native` or `standalone`), `jobManager.replicas`, `taskManager.replicas`                                                     | None (there is only one pod)          |

Every field is listed in the [Reference]({{< ref "docs/custom-resource/reference#flinkminicluster" >}}).

### Job Jar

`spec.job.jarURI` supports the same schemes as for a `FlinkDeployment`. 
A `local://` URI points to a jar inside the image. 
A remote URI, such as `https://` or a Flink file system like `s3://`, is downloaded into `user.artifacts.base-dir` (default `/opt/flink/artifacts`) when the pod starts. 
That directory is an `emptyDir` volume, so remote jars can be downloaded even with a read-only root file system. 
Flink also writes to `/tmp` and `/opt/flink/log`, so a read-only root file system needs writable volumes mounted at those paths too, through `spec.podTemplate`. 
A remote jar on a Flink file system needs the matching [filesystem plugin](https://nightlies.apache.org/flink/flink-docs-master/docs/deployment/filesystems/plugins/) enabled in the image.

### Task Slots and Parallelism

A MiniCluster has a single TaskManager, so all of a job's parallel tasks have to fit into its task slots. 
When `taskmanager.numberOfTaskSlots` is not configured, the operator sets it to `spec.job.parallelism`, and the job runs at the requested parallelism.

A slot count that is configured explicitly, in the resource's `flinkConfiguration` or in the operator's default configuration, is kept as it is. 
If it is lower than `spec.job.parallelism`, the resource is rejected. 
(This is different to a `FlinkDeployment`, which adds TaskManagers until there are enough slots, because a MiniCluster can't add a second TaskManager.)

Per-vertex parallelism overrides (`pipeline.jobvertex-parallelism-overrides`) are taken into account when the slot count is set (as they are for a standalone `FlinkDeployment`). The slot count is the highest override when it is above `job.parallelism`. 
An explicit slot count is only checked against `job.parallelism`.

### Status

The status has the same shape as a `FlinkDeployment`'s, so tooling that reads `jobStatus`, `lifecycleState`, `reconciliationStatus` or `error` works unchanged. 
There are two differences. 
`podDeploymentStatus` takes the place of `jobManagerDeploymentStatus`, because there is no separate JobManager Deployment, and reports the same values: `DEPLOYING`, `DEPLOYED_NOT_READY`, `READY`, `MISSING` and `ERROR`. 
There is no `taskManager` field, because there are no separate TaskManager pods, so a `FlinkMiniCluster` can't be scaled with `kubectl scale` or a HorizontalPodAutoscaler.

The job status and the lifecycle state are shown as printer columns:

```shell
kubectl get flinkmc basic-minicluster
```

```
NAME                JOB STATUS   LIFECYCLE STATE
basic-minicluster   RUNNING      STABLE
```

The states are described under [Status and Lifecycle]({{< ref "docs/custom-resource/status-and-lifecycle" >}}).

## Example: A Batch Job

This example runs a batch SQL job without high availability. 
It's based on `minicluster-batch.yaml` in the [MiniCluster example](https://github.com/apache/flink-kubernetes-operator/tree/main/examples/flink-minicluster-example), whose README has the steps to build the image, which adds the SQL runner jar and the SQL script to a Flink 2.4 image.

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkMiniCluster
metadata:
  name: minicluster-batch-example
spec:
  image: flink-minicluster-example:latest
  flinkVersion: v2_4
  flinkConfiguration:
    execution.runtime-mode: BATCH
  serviceAccount: flink
  resources:
    requests:
      memory: "512Mi"
      cpu: "0.5"
    limits:
      memory: "1Gi"
      cpu: "1"
  job:
    jarURI: local:///opt/flink/usrlib/sql-runner.jar
    args: ["/opt/flink/usrlib/sql-scripts/batch.sql"]
    parallelism: 1
    upgradeMode: stateless
```

Apply it, and wait for the job to finish:

```shell
kubectl apply -f minicluster-batch.yaml
kubectl get flinkmc minicluster-batch-example
```

```
NAME                        JOB STATUS   LIFECYCLE STATE
minicluster-batch-example   FINISHED     STABLE
```

The results are printed to the pod's log:

```shell
kubectl logs deployment/minicluster-batch-example | grep '^+I'
```

The pod keeps running after the job has finished, so that the Operator can observe the final job status. 
The Operator deletes it once `kubernetes.operator.jm-deployment.shutdown-ttl` has passed (default 1 day).

Without high availability, every restart of the pod runs the job again from the beginning. 
A job that needs to carry progress across restarts should be set up like the next example.

## Example: A Stateful Job with Kubernetes HA

This example runs a streaming job that checkpoints its state and uses Kubernetes high availability, so that it carries on from its last checkpoint when the pod restarts. 
It's based on `minicluster-streaming.yaml` in the [MiniCluster example](https://github.com/apache/flink-kubernetes-operator/tree/main/examples/flink-minicluster-example), and runs a jar that is already in the official Flink image.

The job keeps its checkpoints, savepoints and high availability metadata on a volume mounted into the pod. 
The example uses a `hostPath` volume for local testing with minikube, which needs a local directory mounted into the minikube node first:

```shell
mkdir /tmp/flink
minikube mount --uid=9999 --gid=9999 /tmp/flink:/tmp/flink
```

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkMiniCluster
metadata:
  name: minicluster-streaming-example
spec:
  image: flink:2.4
  flinkVersion: v2_4
  flinkConfiguration:
    state:
      savepoints.dir: file:///flink-data/savepoints
      checkpoints.dir: file:///flink-data/checkpoints
    high-availability:
      type: kubernetes
      storageDir: file:///flink-data/ha
  serviceAccount: flink
  resources:
    requests:
      memory: "512Mi"
      cpu: "0.5"
    limits:
      memory: "1Gi"
      cpu: "1"
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          volumeMounts:
            - mountPath: /flink-data
              name: flink-volume
      volumes:
        - name: flink-volume
          hostPath:
            path: /tmp/flink
            type: Directory
  job:
    jarURI: local:///opt/flink/examples/streaming/StateMachineExample.jar
    parallelism: 1
    upgradeMode: savepoint
    state: running
```

What each part does:

- `high-availability.type: kubernetes` and `high-availability.storageDir` turn on Kubernetes HA, as for a `FlinkDeployment`. The Operator runs the job under a fixed JobID, so when the pod restarts, Flink recovers the job from the HA metadata and continues from its latest checkpoint.
- `state.checkpoints.dir` and `state.savepoints.dir` set where checkpoints and savepoints are written. Both are needed for the `savepoint` upgrade mode.
- The `podTemplate` mounts the volume into the main container, `flink-main-container`, as it would for a `FlinkDeployment`'s JobManager or TaskManager pods.

Apply it, and open the Flink Web UI through the REST Service the operator creates:

```shell
kubectl apply -f minicluster-streaming.yaml
kubectl get flinkmc minicluster-streaming-example
kubectl port-forward svc/minicluster-streaming-example-rest 8081
```

The Web UI is then available at http://localhost:8081

### Recovering From a Pod Restart

To see the recovery, delete the pod once the job has completed a checkpoint:

```shell
kubectl delete pod -l app=minicluster-streaming-example,component=minicluster
```

Kubernetes creates a new pod, and the job comes back with the same JobID, restored from its latest checkpoint rather than started from empty state. The checkpoint history in the Web UI continues where it left off.

### Taking a Savepoint

Savepoints and checkpoints are taken with a `FlinkStateSnapshot`, with `jobReference.kind` set to `FlinkMiniCluster`:

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkStateSnapshot
metadata:
  name: minicluster-streaming-savepoint
spec:
  backoffLimit: 0
  jobReference:
    kind: FlinkMiniCluster
    name: minicluster-streaming-example
  savepoint:
    formatType: NATIVE
```

```shell
kubectl apply -f minicluster-streaming-savepoint.yaml
kubectl get flinksnp minicluster-streaming-savepoint -o jsonpath='{.status.path}'
```

The savepoint is written under `state.savepoints.dir`, and `status.path` holds its location. 
Periodic, upgrade and manual snapshots, and their history, are covered under [Snapshot Management]({{< ref "docs/managing/snapshot-management" >}}).

### Upgrading and Suspending

Changes to the spec are applied the way they are for a `FlinkDeployment`: with `upgradeMode: savepoint`, the operator stops the job with a savepoint and starts it again from that savepoint with the new spec. 
Setting `spec.job.state` to `suspended` stops the job with a savepoint. 
The pod keeps running until `kubernetes.operator.jm-deployment.shutdown-ttl` has passed (default 1 day). 
Setting `spec.job.state` back to `running` starts the job again from where it stopped. 
The upgrade modes and their requirements are described under [Job Management → Upgrades]({{< ref "docs/managing/job-management#upgrades" >}}).

## Recovery

Task failures are handled inside the JVM by the job's restart strategy.

The difference is in what happens when the pod itself restarts, whether because of a crash, an out-of-memory kill, an eviction, the loss of a node, or a deleted pod. 
On a `FlinkDeployment`, a TaskManager can fail and be replaced while the JobManager keeps running and coordinates the recovery. 
On a `FlinkMiniCluster`, the JobManager and the TaskManager are the same process, so every pod restart brings the whole cluster back up from scratch:

- **With Kubernetes HA**, the restarted MiniCluster recovers the job from the HA metadata, under the same JobID, and continues from its latest checkpoint.
- **Without HA**, there is nothing to recover from, and the job starts again from empty state, or from `job.initialSavepointPath` if one is set.

Most stateful MiniCluster jobs should run with HA. 
It isn't required. 
Upgrade modes with and without HA behave as described under [Job Management → Upgrades]({{< ref "docs/managing/job-management#upgrades" >}}).

## Kubernetes Resources

For each `FlinkMiniCluster`, the Operator creates:

- a Deployment, named after the resource, that runs the single MiniCluster pod
- a Service, `<name>-rest`, for the REST endpoint and the Web UI
- a ConfigMap with the Flink and logging configuration that the pod reads on startup
- an Ingress, when `spec.ingress` is set and the operator manages ingresses (`kubernetes.operator.ingress.manage`), as described under [Ingress]({{< ref "docs/custom-resource/ingress" >}})

With Kubernetes HA, Flink also creates its own HA ConfigMaps.

### Labels

The objects carry these labels, which can be used to select them with `kubectl`, in monitoring, or in network policies:

| Label       | Value                | On                                         |
|-------------|----------------------|--------------------------------------------|
| `type`      | `flink-minicluster`  | The Deployment, pod, Service and ConfigMap |
| `app`       | The resource's name  | The Deployment, pod, Service and ConfigMap |
| `component` | `minicluster`        | The Deployment and pod                     |

The Ingress has the `component=ingress` label, plus any labels set in `spec.ingress.labels`. 
HA ConfigMaps created by Flink have `type=flink-native-kubernetes` labels.

## Configuration

`spec.flinkConfiguration` works the same way as for a `FlinkDeployment`, so there is no MiniCluster-specific configuration to learn. 
This section describes considerations when moving a configuration between the two kinds.

### Kubernetes Options

The MiniCluster pod is built from Flink's own pod decorators, the same way as a standalone `FlinkDeployment`'s JobManager pod. 
`kubernetes.*` options that apply to the JobManager pod apply to the MiniCluster pod as well, including:

- the JobManager pod's labels, annotations, node selector, tolerations and service account (`kubernetes.jobmanager.*`)
- container images, pull policy and pull secrets (`kubernetes.container.image*`)
- environment variables and secrets (`containerized.master.env.*`, `kubernetes.env.secretKeyRef`, `kubernetes.secrets`)
- the REST Service's type and annotations (`kubernetes.rest-service.exposed.type`, `kubernetes.rest-service.annotations`)
- Hadoop and Kerberos configuration

These options are accepted without error, however have no effect on a MiniCluster:

| Options                                                          | Why                                                                                                              |
|------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------|
| `kubernetes.jobmanager.cpu*`, and JobManager memory options      | The container is sized from `spec.resources`, see [MiniCluster Resources]({{< ref "docs/managing/minicluster-resources" >}}) |
| JobManager RPC and blob server ports                             | The JobManager and TaskManager are in the same process, so these ports aren't exposed                            |
| internal Service options                                         | No internal Service is created, because no TaskManager pods need to reach the JobManager                         |
| `kubernetes.taskmanager.*` options                               | There are no TaskManager pods                                                                                    |
| `env.java.opts.taskmanager`, `env.java.default-opts.taskmanager` | The MiniCluster is started with the JobManager's JVM options, `env.java.opts.all` and `env.java.opts.jobmanager` |

### Storage

Volumes and volume mounts are added through `spec.podTemplate`, the same way as for a `FlinkDeployment`, and `state.checkpoints.dir`, `state.savepoints.dir`, `high-availability.storageDir` and the RocksDB local directories are ordinary configuration options.

A `ReadWriteOnce` PersistentVolumeClaim fits a MiniCluster better than a distributed cluster, because only one pod ever writes to it. 
Where volumes are bound to a node, a replacement pod may have to wait for the volume to be released, or may not be able to start at all if the node is lost. 
For jobs that can't tolerate that delay, object storage is a better choice.

### Metrics

[Metric reporters]({{< ref "docs/operations/metrics#configuring-reporters-on-a-flinkdeployment" >}}) are configured with `metrics.reporter.*` options in `flinkConfiguration`, together with whatever pod annotations a scraper needs in `spec.podTemplate`, as for a `FlinkDeployment`. 
The MiniCluster pod then exposes both the JobManager and the TaskManager metrics.

## Resources and Memory

`spec.resources` sets the requests and limits of the single container, and the operator derives the MiniCluster's memory configuration from it, so that a job runs in a small pod without hand-tuning. 
How memory and CPU are read, what is derived from them, and how to override it are described under [MiniCluster Resources]({{< ref "docs/managing/minicluster-resources" >}}).

## Moving Between a MiniCluster and a FlinkDeployment

A job can be moved between a `FlinkMiniCluster` and a `FlinkDeployment` by using a savepoint. 

### Promoting a MiniCluster Job to a FlinkDeployment

1. **Stop the MiniCluster job with a savepoint**, so that the two jobs don't run at the same time. How depends on the job's `upgradeMode`:
   - With `upgradeMode: savepoint`, set `spec.job.state` to `suspended`. The operator stops the job with a savepoint, so the savepoint holds everything the job processed, and nothing is processed twice after the move. Its location is recorded in `status.jobStatus.upgradeSavepointPath`. If that is empty, the job wasn't running when it was suspended, and no savepoint was taken.
   - With `upgradeMode: stateless` or `last-state`, suspending doesn't take a savepoint. Take one first with a `FlinkStateSnapshot`, as described under [Taking a Savepoint](#taking-a-savepoint), note its `status.path`, and then set `spec.job.state` to `suspended`. Anything the job processes between the savepoint and the suspend is processed again by the `FlinkDeployment`, as after any restore from a savepoint, so suspend it soon after the savepoint completes.
2. **Create a `FlinkDeployment`** that runs the same job:
   - the same `image`, and the same unmodified job jar, `entryClass` and `args`
   - `job.initialSavepointPath` set to the savepoint's path
   - `jobManager.resources` and `taskManager.resources` in place of `resources`, sized for each pod, and the `podTemplate` contents moved to the pod templates they belong to
   - `taskmanager.numberOfTaskSlots`, because a `FlinkDeployment` doesn't derive it from the parallelism
   - checkpoint, savepoint and HA storage that every pod can reach, because a volume that only one pod can mount no longer works
   - label selectors updated, as described under [Labels](#labels)
3. **Check that the `FlinkDeployment` is running** and has restored the job's state.
4. **Delete the `FlinkMiniCluster`.**

Memory options that the operator derived for the MiniCluster are not carried over. 
A `FlinkDeployment` derives its own from `jobManager.resources` and `taskManager.resources`.

### Moving a FlinkDeployment Job to a MiniCluster

The same steps work in reverse, with a savepoint taken from the `FlinkDeployment` and used as the `FlinkMiniCluster`'s `job.initialSavepointPath`. 
A few parts of a `FlinkDeployment` spec need changing first:

- **The autoscaler**: `job.autoscaler.enabled: true` in `flinkConfiguration` is rejected, so remove it. `job.autoscalerResetNonce` is accepted, but has no effect.
- **The slot count**: an explicit `taskmanager.numberOfTaskSlots` lower than `job.parallelism` is rejected, because the job no longer gets more TaskManagers to make up the difference. Remove it, or raise it to the parallelism. See [Task Slots and Parallelism](#task-slots-and-parallelism).
- **The resources and pod templates**: merge `jobManager` and `taskManager` into the single `resources` and `podTemplate`, and remove `mode` and the replica counts.
- **The Kubernetes options**: options that have no effect on a MiniCluster are listed under [Kubernetes Options](#kubernetes-options).
- **The image**: it must be Flink 2.4 or later, see [Requirements](#requirements).

## State

The status of a `FlinkMiniCluster` includes the same job and reconciliation information as a `FlinkDeployment`'s, as described under [Status](#status). 
The fields are listed in full in the [Reference]({{< ref "docs/custom-resource/reference#flinkminiclusterstatus" >}}).

## Metrics

The operator reports metrics for `FlinkMiniCluster` resources alongside its other resource metrics: how many there are, their pod deployment status and Flink versions, and their resource usage per namespace. 
They are listed under [Metrics]({{< ref "docs/operations/metrics#flinkminicluster-metrics" >}}).

## Events

A `FlinkMiniCluster` emits the standard operator events for submissions, upgrades, job status changes and errors, catalogued under [Events]({{< ref "docs/operations/events#operator-events" >}}). 
It also emits an `InsufficientMemory` warning when it is deployed with less memory than it is likely to need, as described under [MiniCluster Resources → Memory Budget]({{< ref "docs/managing/minicluster-resources#memory-budget" >}}).

## Limitations

- Flink 2.4 or later is required, and the image must be set, through `spec.image`, `kubernetes.container.image` or the pod template, to an image of that version.
- There is no session variant: each `FlinkMiniCluster` runs exactly one job, and `FlinkSessionJob` resources can't be submitted to it.
- A MiniCluster scales vertically only. An explicit `taskmanager.numberOfTaskSlots` lower than `job.parallelism` is rejected.
- The autoscaler is not supported: `job.autoscaler.enabled: true` is rejected, and `job.autoscalerResetNonce` has no effect.
- `FlinkBlueGreenDeployment` can't manage a MiniCluster.
- Rollbacks are only supported for `FlinkDeployment` resources, as described under [Job Management → Limitations]({{< ref "docs/managing/job-management#limitations" >}}).
- The JobManager and TaskManager share one failure domain: every pod restart restarts the whole cluster, and without HA, the job starts again from empty state.
- `kubernetes.taskmanager.*` options, the JobManager CPU and memory options, and other options listed under [Kubernetes Options](#kubernetes-options) are accepted but have no effect.
- Many of Flink's process memory options don't apply, because a MiniCluster uses Flink's local execution memory model, see [MiniCluster Resources]({{< ref "docs/managing/minicluster-resources" >}}).
- The job's status can only be observed while the pod is running, because the REST endpoint runs in the same process as the job.
- The objects the Operator creates are named after the resource. If a Deployment with the same name already exists, creating the MiniCluster fails. An existing Service named `<name>-rest` is replaced and taken over (as for a standalone `FlinkDeployment`) and is deleted with the MiniCluster.
- Custom [validator and mutator plugins]({{< ref "docs/deployment/plugins" >}}) don't check or change `FlinkMiniCluster` resources unless they implement `validateMiniCluster` and `mutateMiniCluster`.
