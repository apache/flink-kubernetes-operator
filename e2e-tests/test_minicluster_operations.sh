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

# This script tests the FlinkMiniCluster job operations:
# 1. Trigger savepoint
# 2. last state mode upgrade
# 3. Deletion of the resources the operator created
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
kubectl wait --for=condition=Running --timeout=${TIMEOUT}s $APPLICATION_IDENTIFIER || exit 1
pod_name=$(get_jm_pod_name $CLUSTER_ID $COMPONENT)

wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.podDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.lifecycleState' STABLE ${TIMEOUT} || exit 1
assert_available_slots 0 $CLUSTER_ID

job_id=$(kubectl get $APPLICATION_IDENTIFIER -o yaml | yq '.status.jobStatus.jobId')
if [ "$job_id" == "" ] || [ "$job_id" == "null" ];then
  echo "job ID not set in status"
  exit 1
fi

# Testing trigger savepoint
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"job": {"savepointTriggerNonce": 123456 } } }'
wait_for_logs $pod_name "Triggering savepoint for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.savepointInfo.lastSavepoint.triggerNonce' 123456 $TIMEOUT || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.savepointInfo.triggerId' null $TIMEOUT || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.savepointInfo.triggerTimestamp' null $TIMEOUT || exit 1
location=$(kubectl get $APPLICATION_IDENTIFIER -o yaml | yq '.status.jobStatus.savepointInfo.lastSavepoint.location')
if [ "$location" == "" ] || [ "$location" == "null" ];then
  echo "lost savepoint location"
  exit 1
fi

# Testing last-state mode upgrade
# Update the FlinkMiniCluster and trigger the last state upgrade
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"job": {"parallelism": 1 } } }'
kubectl wait --for=delete deployment --timeout=${TIMEOUT}s --selector="app=${CLUSTER_ID}" || exit 1
wait_for_jobmanager_running $CLUSTER_ID $TIMEOUT $COMPONENT
pod_name=$(get_jm_pod_name $CLUSTER_ID $COMPONENT)

# Check the new MiniCluster recovering from latest successful checkpoint
wait_for_logs $pod_name "Restoring job $job_id from Checkpoint" ${TIMEOUT} || exit 1
wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.podDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1
# The task slots follow the parallelism, so none are left over
assert_available_slots 0 $CLUSTER_ID

echo "Successfully run the last-state upgrade test"

# Testing deletion
created_resources="deployment/${CLUSTER_ID} service/${CLUSTER_ID}-rest configmap/flink-config-${CLUSTER_ID} ingress/${CLUSTER_ID}"
kubectl get $created_resources || exit 1
kubectl delete $APPLICATION_IDENTIFIER --timeout=${TIMEOUT}s || exit 1
kubectl wait --for=delete $created_resources --timeout=${TIMEOUT}s || exit 1

echo "Successfully run the deletion test"
