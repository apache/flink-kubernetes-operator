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

# Flink Kubernetes Operator MiniCluster Example

## Overview

A `FlinkMiniCluster` runs a single Flink job in a single pod, with the JobManager and TaskManager merged into one process. 
It is a lighter-weight alternative to a `FlinkDeployment` for low-throughput jobs that need isolation. 

The job uses the same Flink components as a distributed cluster, so the same job jar, image, checkpoints and savepoints can be used with a `FlinkMiniCluster` or a `FlinkDeployment`.

*What's in this example?*

 1. `minicluster-streaming.yaml`: a streaming job, using the standard Flink `StateMachineExample`, with checkpoints, savepoints and Kubernetes high availability
 2. `minicluster-batch.yaml`: a batch job, using the [SQL runner](../flink-sql-runner-example/README.md) to run `sql-scripts/batch.sql`
 3. `Dockerfile` to build an image with the SQL runner and the batch SQL script

## Prerequisites

The following steps assume that you have the Flink Kubernetes Operator installed and running in your environment. 

`FlinkMiniCluster` requires Flink 2.4 or later (`flinkVersion: v2_4`), as the Operator uses the `bin/minicluster.sh` launcher introduced in Flink 2.4.

## Streaming job

The streaming job needs no custom image, as it runs a job jar that is already in the Flink image.

**Step 1**: Mount a volume to keep checkpoints, savepoints and high availability metadata

```bash
# Assuming minikube is used for local testing or alternatively ensure any other k8s cluster setup with access to a persistent volume
mkdir /tmp/flink # or any other local directory
minikube mount --uid=9999 --gid=9999 /tmp/flink:/tmp/flink
```

**Step 2**: Submit the FlinkMiniCluster

```bash
kubectl apply -f minicluster-streaming.yaml
```

The Operator creates a single pod that runs the job:

```bash
kubectl get flinkminicluster minicluster-streaming-example
```

```
NAME                            JOB STATUS   LIFECYCLE STATE
minicluster-streaming-example   RUNNING      STABLE
```

**Step 3**: Open the Flink web UI

```bash
kubectl port-forward svc/minicluster-streaming-example-rest 8081
```

The web UI is then available at http://localhost:8081, the same as it would be for the JobManager of a `FlinkDeployment`.

**Step 4**: Create a savepoint

Savepoints and checkpoints are taken with a `FlinkStateSnapshot`, the same as for a `FlinkDeployment`, by setting the `jobReference` kind to `FlinkMiniCluster`:

```bash
kubectl apply -f - <<EOF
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
EOF

kubectl get flinkstatesnapshot minicluster-streaming-savepoint
```

The savepoint is written under `/tmp/flink/savepoints`, and its path is shown in the `status.path` of the `FlinkStateSnapshot`.

Savepoints are compatible between a `FlinkMiniCluster` and a `FlinkDeployment`, so this savepoint can be used as the `job.initialSavepointPath` of a `FlinkDeployment` that runs the same job jar and image. This is useful if you want to move the job from a MiniCluster to a distributed cluster.

**Step 5**: Clean up

```bash
kubectl delete flinkstatesnapshot minicluster-streaming-savepoint
kubectl delete -f minicluster-streaming.yaml
```

## Batch job

**Step 1**: Build the SQL runner maven project

```bash
cd examples/flink-sql-runner-example
mvn clean package
```

**Step 2**: Build the container image

The image is built from the `examples` directory, so that the SQL runner jar is included.

```bash
# Uncomment when building for local minikube env:
# eval $(minikube docker-env)

cd examples
DOCKER_BUILDKIT=1 docker build -f flink-minicluster-example/Dockerfile -t flink-minicluster-example:latest .
```

This will create an image based on Flink's official base image, with the addition of the SQL runner jar and the `sql-scripts` from this example.

**Step 3**: Create the FlinkMiniCluster

```bash
cd examples/flink-minicluster-example
kubectl apply -f minicluster-batch.yaml
```

The job runs in batch mode, as `execution.runtime-mode: BATCH` is set in the `flinkConfiguration`.
It reads a bounded set of generated orders, and prints the order count and revenue for each product once all orders have been processed.

```bash
kubectl get flinkminicluster minicluster-batch-example
```

```
NAME                        JOB STATUS   LIFECYCLE STATE
minicluster-batch-example   FINISHED     STABLE
```

You can see the results in the pod logs. They will look similar to this:

```bash
kubectl logs deployment/minicluster-batch-example | grep '^+I'
```

```
+I[3, 2033, 101585.02]
+I[1, 2016, 100832.31]
+I[2, 2052, 103240.04]
+I[5, 1927, 98923.96]
+I[4, 1972, 101275.18]
```

The pod keeps running after the job has finished.

**Step 4**: Clean up

```bash
kubectl delete -f minicluster-batch.yaml
```
