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

# This script tests the Blue/Green cutover gate (bluegreen.source-drain.enabled) with a
# job whose source does not report the pendingRecords metric:
# - Create a FlinkBlueGreenDeployment, which starts the "Blue" FlinkDeployment
# - Trigger a transition, which creates the "Green" FlinkDeployment
# - Green becomes ready, but its backlog is unknown, so the gate holds the cutover: Blue must stay
# - Once bluegreen.source-drain.timeout expires the transition is aborted: Green is suspended,
#   Blue keeps serving and the resource reports FAILING

SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
source "${SCRIPT_DIR}/utils.sh"

CLUSTER_ID="basic-bg-cutover-gate-example"
BG_CLUSTER_ID=$CLUSTER_ID
BLUE_CLUSTER_ID=$CLUSTER_ID"-blue"
GREEN_CLUSTER_ID=$CLUSTER_ID"-green"

APPLICATION_YAML="${SCRIPT_DIR}/data/bluegreen-cutover-gate.yaml"
APPLICATION_IDENTIFIER="flinkbgdep/$CLUSTER_ID"
BLUE_APPLICATION_IDENTIFIER="flinkdep/$BLUE_CLUSTER_ID"
GREEN_APPLICATION_IDENTIFIER="flinkdep/$GREEN_CLUSTER_ID"
TIMEOUT=300

retry_times 5 30 "kubectl apply -f $APPLICATION_YAML" || exit 1

sleep 1
wait_for_jobmanager_running $BLUE_CLUSTER_ID $TIMEOUT
wait_for_status $BLUE_APPLICATION_IDENTIFIER '.status.lifecycleState' STABLE ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.blueGreenState' ACTIVE_BLUE ${TIMEOUT} || exit 1

echo "PATCHING B/G deployment..."
kubectl patch flinkbgdep ${BG_CLUSTER_ID} --type merge --patch '{"spec":{"template":{"spec":{"flinkConfiguration":{"taskmanager.numberOfTaskSlots":"2"}}}}}'

# Green becomes ready, and without the gate Blue would be deleted 2 seconds later.
wait_for_status $GREEN_APPLICATION_IDENTIFIER '.status.lifecycleState' STABLE ${TIMEOUT} || exit 1
wait_for_event FlinkBlueGreenDeployment $BG_CLUSTER_ID '.reason == "SourceDrainWaiting"' ${TIMEOUT} || exit 1

# While the gate holds, both deployments exist and the transition is still in progress.
wait_for_status $APPLICATION_IDENTIFIER '.status.blueGreenState' TRANSITIONING_TO_GREEN 5 || exit 1
wait_for_status $BLUE_APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING 5 || exit 1

# The drain timeout expires: the transition is aborted and Blue keeps serving.
wait_for_event FlinkBlueGreenDeployment $BG_CLUSTER_ID '.reason == "SourceDrainTimedOut"' ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.blueGreenState' ACTIVE_BLUE ${TIMEOUT} || exit 1
wait_for_status $APPLICATION_IDENTIFIER '.status.jobStatus.state' FAILING ${TIMEOUT} || exit 1
wait_for_status $GREEN_APPLICATION_IDENTIFIER '.spec.job.state' suspended ${TIMEOUT} || exit 1
wait_for_status $BLUE_APPLICATION_IDENTIFIER '.status.jobStatus.state' RUNNING ${TIMEOUT} || exit 1
wait_for_status $BLUE_APPLICATION_IDENTIFIER '.status.lifecycleState' STABLE ${TIMEOUT} || exit 1

echo "Deleting test B/G resources" $BG_CLUSTER_ID
kubectl delete flinkbluegreendeployments/$BG_CLUSTER_ID &
echo "Waiting for deployment to be deleted..."
kubectl wait --for=delete flinkbluegreendeployments/$BG_CLUSTER_ID

echo "Successfully run the Flink Blue/Green cutover gate test"
