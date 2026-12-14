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

# This script tests the FlinkStateSnapshot CR with a FlinkMiniCluster:
# 1. Trigger and dispose of savepoint by creating a new FlinkStateSnapshot savepoint CR
# 2. Trigger savepoint by using savepoint trigger nonce
# 3. Trigger checkpoint by using trigger nonce
# 4. Test periodic savepoints triggered by the operator
# 5. Suspend job in savepoint upgrade mode and assert new FlinkStateSnapshot CR created and used on restart
SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
source "${SCRIPT_DIR}/utils.sh"

CLUSTER_ID="flink-example-minicluster"
APPLICATION_YAML=$(mktemp)
APPLICATION_IDENTIFIER="flinkmc/$CLUSTER_ID"
COMPONENT="minicluster"

SAVEPOINT_YAML=$(mktemp)
SAVEPOINT_IDENTIFIER="flinksnp/example-savepoint"

TIMEOUT=300

yq '(select(.kind == "FlinkMiniCluster") | .spec.job.upgradeMode) = "savepoint"
  | (select(.kind == "FlinkMiniCluster") | .spec.flinkConfiguration."web.checkpoints.history") = "1000"
  | (select(.kind == "FlinkMiniCluster") | .spec.flinkConfiguration."kubernetes.operator.snapshot.resource.enabled") = "true"' \
  "${SCRIPT_DIR}/data/minicluster-cr.yaml" > $APPLICATION_YAML || exit 1
yq ".spec.jobReference.kind = \"FlinkMiniCluster\" | .spec.jobReference.name = \"${CLUSTER_ID}\"" \
  "${SCRIPT_DIR}/data/savepoint.yaml" > $SAVEPOINT_YAML || exit 1

on_exit rm -f $APPLICATION_YAML $SAVEPOINT_YAML
on_exit cleanup_and_exit "$APPLICATION_YAML" $TIMEOUT $CLUSTER_ID
on_exit cleanup_snapshots "$CLUSTER_ID" $TIMEOUT

retry_times 5 30 "kubectl apply -f $APPLICATION_YAML" || exit 1

wait_for_jobmanager_running $CLUSTER_ID $TIMEOUT $COMPONENT
pod_name=$(get_jm_pod_name $CLUSTER_ID $COMPONENT)

wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.podDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1



# Testing manual savepoint trigger and disposal via CR
echo "Creating manual savepoint..."
retry_times 5 30 "kubectl apply -f $SAVEPOINT_YAML" || exit 1
wait_for_status $SAVEPOINT_IDENTIFIER '.status.state' "COMPLETED" $TIMEOUT || exit 1

location=$(kubectl get $SAVEPOINT_IDENTIFIER -o yaml | yq '.status.path')
if [ "$location" == "" ] || [ "$location" == "null" ]; then echo "Manual savepoint location was empty"; exit 1; fi

echo "Disposing manual savepoint..."
kubectl delete $SAVEPOINT_IDENTIFIER
wait_for_logs $pod_name "Disposing savepoint $location" ${TIMEOUT} || exit 1



# Testing manual savepoint via trigger nonce
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"job": {"savepointTriggerNonce": 123456 } } }'

echo "Waiting for manual savepoint..."
snapshot=$(wait_for_snapshot $CLUSTER_ID "savepoint" "manual" ${TIMEOUT})
if [ "$snapshot" == "" ]; then echo "Could not find snapshot"; exit 1; fi
echo "Found snapshot with name $snapshot"

wait_for_status flinksnp/$snapshot '.status.spec.checkpoint' null $TIMEOUT || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.savepointInfo.triggerId' null $TIMEOUT || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.savepointInfo.triggerTimestamp' null $TIMEOUT || exit 1
location=$(kubectl get flinksnp/$snapshot -o yaml | yq '.status.path')
if [ "$location" == "" ] || [ "$location" == "null" ]; then echo "Manual savepoint location was empty"; exit 1; fi
kubectl delete flinksnp/$snapshot



# Testing manual checkpoint via trigger nonce
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"job": {"checkpointTriggerNonce": 123456 } } }'

echo "Waiting for manual checkpoint..."
snapshot=$(wait_for_snapshot $CLUSTER_ID "checkpoint" "manual" ${TIMEOUT})
if [ "$snapshot" == "" ]; then echo "Could not find snapshot"; exit 1; fi

echo "Found checkpoint with name $snapshot"

wait_for_status flinksnp/$snapshot '.status.spec.savepoint' null $TIMEOUT || exit 1
location=$(kubectl get flinksnp/$snapshot -o yaml | yq '.status.path')
if [ "$location" == "" ] || [ "$location" == "null" ]; then echo "Manual checkpoint location was empty"; exit 1; fi
kubectl delete flinksnp/$snapshot



# Test periodic savepoints
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"flinkConfiguration":{"kubernetes.operator.periodic.savepoint.interval":"60s"}}}'
sleep 20

echo "Waiting for periodic savepoint..."
snapshot=$(wait_for_snapshot $CLUSTER_ID "savepoint" "periodic" ${TIMEOUT})
if [ "$snapshot" == "" ]; then echo "Could not find snapshot"; exit 1; fi

echo "Found periodic savepoint: $snapshot"
location=$(kubectl get flinksnp/$snapshot -o yaml | yq '.status.path')
if [ "$location" == "" ] || [ "$location" == "null" ]; then echo "Periodic savepoint location was empty"; exit 1; fi
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"flinkConfiguration":{"kubernetes.operator.periodic.savepoint.interval":""}}}'



# Test upgrade savepoint
echo "Suspending MiniCluster..."
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"job":{"state":"suspended"}}}'
wait_for_status $APPLICATION_IDENTIFIER '.status.lifecycleState' "SUSPENDED" ${TIMEOUT} || exit 1

echo "Waiting for upgrade savepoint..."
snapshot=$(wait_for_snapshot $CLUSTER_ID "savepoint" "upgrade" ${TIMEOUT})
if [ "$snapshot" == "" ]; then echo "Could not find snapshot"; exit 1; fi

location=$(kubectl get flinksnp/$snapshot -o yaml | yq '.status.path')
if [ "$location" == "" ] || [ "$location" == "null" ]; then echo "Upgrade savepoint location was empty"; exit 1; fi

wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.upgradeSavepointPath' "$location" ${TIMEOUT} || exit 1

echo "Restarting MiniCluster..."
kubectl patch $APPLICATION_IDENTIFIER --type merge --patch '{"spec":{"job": {"state": "running" } } }'
# The suspended MiniCluster kept its Deployment, which is replaced rather than updated
kubectl wait --for=delete deployment --timeout=${TIMEOUT}s --selector="app=${CLUSTER_ID}" || exit 1
wait_for_jobmanager_running $CLUSTER_ID $TIMEOUT $COMPONENT
wait_for_status $APPLICATION_IDENTIFIER '.status.podDeploymentStatus' READY ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1

pod_name=$(get_jm_pod_name $CLUSTER_ID $COMPONENT)

# Check the new MiniCluster restoring from the upgrade savepoint
wait_for_logs $pod_name "Restoring job .* from Savepoint" ${TIMEOUT} || exit 1
wait_for_logs $pod_name "execution.(state-recovery|savepoint).path, ${location}" ${TIMEOUT} || exit 1
wait_for_logs $pod_name "Completed checkpoint [0-9]+ for job" ${TIMEOUT} || exit 1

kubectl delete flinksnp/$snapshot

echo "Successfully run the FlinkMiniCluster FlinkStateSnapshot test"
