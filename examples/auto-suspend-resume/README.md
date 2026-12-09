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

# Flink Kubernetes Operator Auto-Suspend and Auto-Resume Example

## Overview

This example shows a job that reads from Kafka and is suspended automatically while there is nothing to do, and resumed automatically when there is.

A suspended job keeps its state and releases its cluster: no JobManager and no TaskManager pods are left. The job state in the resource spec is never changed, the operator records what it enforces in `status.jobStatus.stateOverride`.

*What's in this example?*

 1. A single node Kafka broker with an exporter for its metrics (`kafka.yaml`), and a Prometheus server scraping it (`prometheus.yaml`)
 2. A SQL job that consumes the `orders` topic with the consumer group `orders-job` (`sql-scripts/kafka-orders.sql`)
 3. Three deployments of that job, one per way of deciding:

| File | Suspended | Resumed |
| ---- | --------- | ------- |
| `auto-suspend-cron.yaml` | on a schedule | on a schedule |
| `auto-suspend-idle.yaml` | when the Kafka source is idle, measured with the metrics of the job | when the consumer group falls behind the topic, a Prometheus query |
| `auto-suspend-prometheus.yaml` | when a Prometheus query says the topic is quiet and the job has caught up | when the consumer group falls behind the topic, a Prometheus query |

Nothing inside Flink can notice new input once the cluster of the job is gone. That is why the resume always looks at something outside the job: the clock, or the broker.

## Usage

The following steps assume that you have the Flink Kubernetes Operator installed and running in your environment, and that the `/tmp/flink` directory used for savepoints exists on the node (see `basic-checkpoint-ha.yaml`).

**Step 1**: Build the image of the [SQL runner example](../flink-sql-runner-example), then the image of this example on top of it
```bash
# Uncomment when building for local minikube env:
# eval $(minikube docker-env)

cd examples/flink-sql-runner-example
mvn clean package
DOCKER_BUILDKIT=1 docker build . -t flink-sql-runner-example:latest

cd ../auto-suspend-resume
DOCKER_BUILDKIT=1 docker build . -t flink-auto-suspend-resume-example:latest
```

**Step 2**: Start Kafka and Prometheus, and create the topic
```bash
kubectl apply -f kafka.yaml -f prometheus.yaml
kubectl wait --for=condition=Available deployment/kafka deployment/kafka-exporter deployment/prometheus
kubectl exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --topic orders --partitions 1
```

**Step 3**: Submit one of the deployments
```bash
kubectl apply -f auto-suspend-idle.yaml
```

**Step 4**: Write to the topic, stop, and watch
```bash
# Write 1000 orders
kubectl exec deploy/kafka -- /opt/kafka/bin/kafka-producer-perf-test.sh --topic orders \
    --num-records 1000 --record-size 100 --throughput 50 \
    --producer-props bootstrap.servers=kafka:9092

kubectl get flinkdeployment orders-idle -w
kubectl get flinkdeployment orders-idle -o jsonpath='{.status.jobStatus.stateOverride}'
kubectl get events --field-selector involvedObject.name=orders-idle
```

With `auto-suspend-idle.yaml` the job is suspended a few minutes after the last order was processed. Writing to the topic again resumes it from the savepoint taken at the suspension, so no order is lost or read twice.

## Notes

 - The lag based resume needs the consumer group to exist, which it does after the first checkpoint of the job. A job that is suspended before that is only resumed manually.
 - To resume or suspend a job by hand while the operator enforces the other state, set `spec.job.state` to the enforced state first and then to the wanted one. The first change hands the control back to the spec.
 - The durations in the example files are short so that the behaviour can be watched. Suspending and resuming a job costs a savepoint and a restart, so real values are much longer.
