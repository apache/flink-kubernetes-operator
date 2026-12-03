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

# This script tests promoting a FlinkMiniCluster job to a FlinkDeployment:
# 1. Suspend the FlinkMiniCluster in savepoint upgrade mode
# 2. Start a FlinkDeployment from the upgrade savepoint
# 3. Delete the FlinkMiniCluster, leaving the FlinkDeployment running
SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
source "${SCRIPT_DIR}/utils.sh"

MINICLUSTER_ID="flink-example-minicluster"
MINICLUSTER_YAML=$(mktemp)
MINICLUSTER_IDENTIFIER="flinkmc/$MINICLUSTER_ID"
COMPONENT="minicluster"

DEPLOYMENT_ID="flink-example-statemachine"
APPLICATION_YAML=$(mktemp)
APPLICATION_IDENTIFIER="flinkdep/$DEPLOYMENT_ID"

TIMEOUT=300

yq '(select(.kind == "FlinkMiniCluster") | .spec.job.upgradeMode) = "savepoint"' \
  "${SCRIPT_DIR}/data/minicluster-cr.yaml" > $MINICLUSTER_YAML || exit 1

on_exit rm -f $MINICLUSTER_YAML $APPLICATION_YAML
on_exit cleanup_and_exit "$MINICLUSTER_YAML" $TIMEOUT $MINICLUSTER_ID

retry_times 5 30 "kubectl apply -f $MINICLUSTER_YAML" || exit 1

wait_for_jobmanager_running $MINICLUSTER_ID $TIMEOUT $COMPONENT
pod_name=$(get_jm_pod_name $MINICLUSTER_ID $COMPONENT)

wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $MINICLUSTER_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

# Stop the MiniCluster job with a savepoint
kubectl patch $MINICLUSTER_IDENTIFIER --type merge --patch '{"spec":{"job":{"state":"suspended"}}}'
wait_for_status $MINICLUSTER_IDENTIFIER '.status.lifecycleState' "SUSPENDED" ${TIMEOUT} || exit 1

location=$(kubectl get $MINICLUSTER_IDENTIFIER -o yaml | yq '.status.jobStatus.upgradeSavepointPath')
if [ "$location" == "" ] || [ "$location" == "null" ]; then echo "Upgrade savepoint location was empty"; exit 1; fi

# Start a FlinkDeployment from the savepoint
# The suspended MiniCluster keeps its pod, so halve the FlinkDeployment's CPU requests
# to keep the total within what the e2e minikube node is known to schedule
yq "(select(.kind == \"FlinkDeployment\") | .spec.job.initialSavepointPath) = \"${location}\" |
    (select(.kind == \"FlinkDeployment\") | .spec.jobManager.resources.requests.cpu) = \"0.25\" |
    (select(.kind == \"FlinkDeployment\") | .spec.taskManager.resources.requests.cpu) = \"0.25\"" \
  "${SCRIPT_DIR}/data/flinkdep-cr.yaml" > $APPLICATION_YAML || exit 1
on_exit cleanup_and_exit "$APPLICATION_YAML" $TIMEOUT $DEPLOYMENT_ID

retry_times 5 30 "kubectl apply -f $APPLICATION_YAML" || exit 1

wait_for_jobmanager_running $DEPLOYMENT_ID $TIMEOUT
jm_pod_name=$(get_jm_pod_name $DEPLOYMENT_ID)

wait_for_logs $jm_pod_name "Restoring job .* from Savepoint" ${TIMEOUT} || exit 1
wait_for_logs $jm_pod_name "execution.(state-recovery|savepoint).path, ${location}" ${TIMEOUT} || exit 1
wait_for_logs $jm_pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobManagerDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

# Delete the MiniCluster
kubectl get ingress/${MINICLUSTER_ID} || exit 1
kubectl delete $MINICLUSTER_IDENTIFIER --timeout=${TIMEOUT}s || exit 1
kubectl wait --for=delete ingress/${MINICLUSTER_ID} --timeout=${TIMEOUT}s || exit 1
if [ "$(kubectl get deployment,service,configmap --selector="app=${MINICLUSTER_ID}" -o name)" ]; then
  echo "FlinkMiniCluster resources left after deletion"
  exit 1
fi

wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

echo "Successfully run the FlinkMiniCluster migration test"
