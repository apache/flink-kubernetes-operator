#!/usr/bin/env bash
################################################################################
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

# This script tests that a FlinkMiniCluster with Kubernetes HA recovers its job from the
# latest checkpoint when its pod restarts, without resubmitting it or shutting down.
SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
source "${SCRIPT_DIR}/utils.sh"

CLUSTER_ID="flink-example-minicluster"
APPLICATION_YAML="${SCRIPT_DIR}/data/minicluster-cr.yaml"
APPLICATION_IDENTIFIER="flinkmc/$CLUSTER_ID"
COMPONENT="minicluster"
TIMEOUT=300

on_exit cleanup_and_exit "$APPLICATION_YAML" $TIMEOUT $CLUSTER_ID

retry_times 5 30 "kubectl apply -f $APPLICATION_YAML" || exit 1

wait_for_jobmanager_running $CLUSTER_ID $TIMEOUT $COMPONENT
pod_name=$(get_jm_pod_name $CLUSTER_ID $COMPONENT)

wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.podDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

job_id=$(kubectl get $APPLICATION_IDENTIFIER -o yaml | yq '.status.jobStatus.jobId')
if [ "$job_id" == "" ] || [ "$job_id" == "null" ];then
  echo "job ID not set in status"
  exit 1
fi
checkpoint_before_kill=$(kubectl logs $pod_name -c flink-main-container | grep -E -o 'Completed checkpoint [0-9]+ for job' | tail -n 1 | awk '{print $3}')

# Kill the MiniCluster
echo "Kill the $pod_name"
kubectl exec $pod_name -c flink-main-container -- /bin/sh -c "kill 1"
wait_for_container_restarts $pod_name 1 ${TIMEOUT}

# Check the restarted MiniCluster recovering from latest successful checkpoint
wait_for_logs $pod_name "Job $job_id is recovered successfully." ${TIMEOUT} || exit 1
wait_for_logs $pod_name "Restoring job $job_id from Checkpoint" ${TIMEOUT} || exit 1
wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
checkpoint_after_kill=$(kubectl logs $pod_name -c flink-main-container | grep -E -o 'Completed checkpoint [0-9]+ for job' | head -n 1 | awk '{print $3}')
if [ "$checkpoint_after_kill" -le "$checkpoint_before_kill" ];then
  echo "First checkpoint after the restart is $checkpoint_after_kill, expected more than $checkpoint_before_kill"
  exit 1
fi

# Check the recovery did not resubmit the job or shut the MiniCluster down
assert_no_logs $pod_name "Job $job_id is submitted."
assert_no_logs $pod_name "Could not run the application on a MiniCluster"
assert_no_logs $pod_name "failed. Shutting the MiniCluster down"
assert_no_logs $pod_name "Terminating the process with exit code"
assert_no_logs $pod_name "MiniCluster shut down before the application finished"

wait_for_status $APPLICATION_IDENTIFIER '.status.podDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

restarts=$(kubectl get pod $pod_name -o jsonpath='{.status.containerStatuses[?(@.name=="flink-main-container")].restartCount}')
if [ "$restarts" != "1" ];then
  echo "$pod_name restarted $restarts times, expected 1"
  exit 1
fi

echo "Successfully run the FlinkMiniCluster Kubernetes HA test"
