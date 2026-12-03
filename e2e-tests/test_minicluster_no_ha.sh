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

# This script tests that a FlinkMiniCluster without HA submits its job afresh, without
# restoring state, when its pod restarts.
SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
source "${SCRIPT_DIR}/utils.sh"

CLUSTER_ID="flink-example-minicluster"
APPLICATION_YAML=$(mktemp)
APPLICATION_IDENTIFIER="flinkmc/$CLUSTER_ID"
COMPONENT="minicluster"
TIMEOUT=300

yq 'del(.spec.flinkConfiguration."high-availability")' "${SCRIPT_DIR}/data/minicluster-cr.yaml" > $APPLICATION_YAML || exit 1

on_exit rm -f $APPLICATION_YAML
on_exit cleanup_and_exit "$APPLICATION_YAML" $TIMEOUT $CLUSTER_ID

retry_times 5 30 "kubectl apply -f $APPLICATION_YAML" || exit 1

wait_for_jobmanager_running $CLUSTER_ID $TIMEOUT $COMPONENT
pod_name=$(get_jm_pod_name $CLUSTER_ID $COMPONENT)

wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

job_id=$(kubectl get $APPLICATION_IDENTIFIER -o yaml | yq '.status.jobStatus.jobId')
if [ "$job_id" == "" ] || [ "$job_id" == "null" ];then
  echo "job ID not set in status"
  exit 1
fi

# Kill the MiniCluster
echo "Kill the $pod_name"
kubectl exec $pod_name -c flink-main-container -- /bin/sh -c "kill 1"
wait_for_container_restarts $pod_name 1 ${TIMEOUT}

# Check the restarted MiniCluster running the job from scratch
wait_for_logs $pod_name "Job $job_id is submitted." ${TIMEOUT} || exit 1
wait_for_logs $pod_name "Completed checkpoint 1 for job" ${TIMEOUT} || exit 1
assert_no_logs $pod_name "is recovered successfully"
assert_no_logs $pod_name "Restoring job"

wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

echo "Successfully run the FlinkMiniCluster no-HA test"
