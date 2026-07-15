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

# This script tests active-active reconciliation:
# 1. Verify two operator replicas become READY and split two logical shards.
# 2. Verify each replica reconciles only the resource assigned to its shard.
# 3. Scale down to one replica and verify the moved resource is re-enqueued.
# 4. Scale back to two replicas and verify the newly acquired resource is re-enqueued.
# 5. Force-delete an owner and verify expiry, quarantine, and failover takeover.

SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/utils.sh"

APPLICATION_YAML="${SCRIPT_DIR}/data/active-active.yaml"
OPERATOR_DEPLOYMENT="flink-kubernetes-operator"
ASSIGNMENT_CONFIG_MAP="${OPERATOR_DEPLOYMENT}-reconciliation-shards"
MEMBERSHIP_LABELS="flink.apache.org/operator-name=${OPERATOR_DEPLOYMENT},flink.apache.org/component=reconciliation-sharding-member"
SHARD_ZERO_RESOURCE="active-active-1"
SHARD_ONE_RESOURCE="active-active-0"
# Must remain shorter than the sharding lease duration configured by the E2E workflow.
QUARANTINE_ASSERTION_DELAY=5
TIMEOUT=180

function cleanup_active_active_resources() {
  if [ "$TRAPPED_EXIT_CODE" != 0 ]; then
    debug_and_show_logs
  fi
  kubectl delete -f "${APPLICATION_YAML}" --ignore-not-found
}

function wait_for_ready_replicas() {
  local expected=$1

  echo "Waiting for ${expected} READY reconciliation replicas..."
  for _ in $(seq 1 ${TIMEOUT}); do
    local actual
    actual=$(kubectl get leases -n "${operator_namespace}" -l "${MEMBERSHIP_LABELS}" -o json \
      | jq '[.items[] | select(.metadata.annotations["flink.apache.org/reconciliation-sharding-state"] == "READY")] | length')
    if [ "${actual}" == "${expected}" ]; then
      echo "${expected} reconciliation replicas are READY."
      return 0
    fi
    sleep 1
  done

  echo "Expected ${expected} READY reconciliation replicas."
  return 1
}

function assignment_json() {
  kubectl get configmap "${ASSIGNMENT_CONFIG_MAP}" -n "${operator_namespace}" \
    -o jsonpath='{.data.assignment\.json}'
}

function wait_for_stable_assignment() {
  local expected_owner_count=$1

  echo "Waiting for a stable assignment with ${expected_owner_count} owner(s)..."
  for _ in $(seq 1 ${TIMEOUT}); do
    local config_map assignment transfer owner_count
    config_map=$(kubectl get configmap "${ASSIGNMENT_CONFIG_MAP}" -n "${operator_namespace}" \
      -o json 2>/dev/null) || true
    assignment=$(jq -r '.data["assignment.json"] // empty' <<< "${config_map}")
    transfer=$(jq -r '.data["transfer.json"] // empty' <<< "${config_map}")
    owner_count=$(jq -r '[.shardOwners[]] | unique | length' <<< "${assignment}" 2>/dev/null) || true
    if [ -n "${assignment}" ] && [ -z "${transfer}" ] \
      && [ "${owner_count}" == "${expected_owner_count}" ]; then
      echo "Stable assignment: ${assignment}"
      return 0
    fi
    sleep 1
  done

  echo "Stable assignment with ${expected_owner_count} owner(s) was not observed."
  return 1
}

function shard_owner() {
  local shard=$1
  assignment_json | jq -r --arg shard "${shard}" '.shardOwners[$shard]'
}

function assignment_generation() {
  assignment_json | jq -r '.generation'
}

function transfer_json() {
  kubectl get configmap "${ASSIGNMENT_CONFIG_MAP}" -n "${operator_namespace}" \
    -o jsonpath='{.data.transfer\.json}'
}

function wait_for_pending_transfer() {
  local shard=$1
  local failed_owner=$2

  echo "Waiting for a pending failover transfer from ${failed_owner}..."
  for _ in $(seq 1 ${TIMEOUT}); do
    local assignment transfer current_owner target_owner
    assignment=$(assignment_json)
    transfer=$(transfer_json)
    current_owner=$(jq -r --arg shard "${shard}" '.shardOwners[$shard]' \
      <<< "${assignment}")
    target_owner=$(jq -r --arg shard "${shard}" '.targetShardOwners[$shard]' \
      <<< "${transfer}" 2>/dev/null) || true
    if [ "${current_owner}" == "${failed_owner}" ] \
      && [ -n "${target_owner}" ] && [ "${target_owner}" != "${failed_owner}" ]; then
      echo "Pending failover transfer: ${transfer}"
      return 0
    fi
    sleep 1
  done

  echo "Pending failover transfer from ${failed_owner} was not observed."
  return 1
}

function wait_for_reconciliation() {
  local operator_pod=$1
  local resource=$2

  wait_for_operator_logs "${operator_pod}" \
    "default/${resource}.*Starting reconciliation" "${TIMEOUT}"
}

function wait_for_reconciliation_after() {
  local operator_pod=$1
  local resource=$2
  local since_time=$3

  echo "Waiting for ${operator_pod} to reconcile ${resource} after ${since_time}..."
  for _ in $(seq 1 ${TIMEOUT}); do
    if kubectl logs "${operator_pod}" -c flink-kubernetes-operator \
        -n "${operator_namespace}" --since-time="${since_time}" \
        | grep -E "default/${resource}.*Starting reconciliation" >/dev/null; then
      echo "${operator_pod} reconciled ${resource} after failover."
      return 0
    fi
    sleep 1
  done

  echo "${operator_pod} did not reconcile ${resource} after failover."
  return 1
}

function assert_not_reconciled_by() {
  local operator_pod=$1
  local resource=$2

  if kubectl logs "${operator_pod}" -c flink-kubernetes-operator \
      -n "${operator_namespace}" | grep -E "default/${resource}.*Starting reconciliation"; then
    echo "Resource ${resource} was reconciled by non-owner ${operator_pod}."
    return 1
  fi
}

on_exit cleanup_active_active_resources

operator_namespace=$(get_operator_pod_namespace)
wait_for_ready_replicas 2 || exit 1
wait_for_stable_assignment 2 || exit 1

initial_generation=$(assignment_generation)
shard_zero_owner=$(shard_owner 0)
shard_one_owner=$(shard_owner 1)

if [ "${shard_zero_owner}" == "${shard_one_owner}" ]; then
  echo "Expected the two logical shards to have different owners."
  exit 1
fi

kubectl apply -f "${APPLICATION_YAML}" || exit 1

wait_for_reconciliation "${shard_zero_owner}" "${SHARD_ZERO_RESOURCE}" || exit 1
wait_for_reconciliation "${shard_one_owner}" "${SHARD_ONE_RESOURCE}" || exit 1
sleep 5
assert_not_reconciled_by "${shard_one_owner}" "${SHARD_ZERO_RESOURCE}" || exit 1
assert_not_reconciled_by "${shard_zero_owner}" "${SHARD_ONE_RESOURCE}" || exit 1

echo "Scaling the active-active operator down to one replica."
kubectl scale deployment "${OPERATOR_DEPLOYMENT}" -n "${operator_namespace}" --replicas=1
kubectl rollout status deployment "${OPERATOR_DEPLOYMENT}" -n "${operator_namespace}" \
  --timeout="${TIMEOUT}s" || exit 1
wait_for_ready_replicas 1 || exit 1
wait_for_stable_assignment 1 || exit 1

scale_down_generation=$(assignment_generation)
if [ "${scale_down_generation}" -le "${initial_generation}" ]; then
  echo "Assignment generation did not advance during scale-down."
  exit 1
fi

remaining_owner=$(shard_owner 0)
if [ "${remaining_owner}" == "${shard_zero_owner}" ]; then
  moved_resource="${SHARD_ONE_RESOURCE}"
else
  moved_resource="${SHARD_ZERO_RESOURCE}"
fi
wait_for_reconciliation "${remaining_owner}" "${moved_resource}" || exit 1

echo "Scaling the active-active operator back to two replicas."
kubectl scale deployment "${OPERATOR_DEPLOYMENT}" -n "${operator_namespace}" --replicas=2
kubectl rollout status deployment "${OPERATOR_DEPLOYMENT}" -n "${operator_namespace}" \
  --timeout="${TIMEOUT}s" || exit 1
wait_for_ready_replicas 2 || exit 1
wait_for_stable_assignment 2 || exit 1

scale_up_generation=$(assignment_generation)
if [ "${scale_up_generation}" -le "${scale_down_generation}" ]; then
  echo "Assignment generation did not advance during scale-up."
  exit 1
fi

if [ "$(shard_owner 0)" != "${remaining_owner}" ]; then
  acquired_shard=0
  acquired_resource="${SHARD_ZERO_RESOURCE}"
else
  acquired_shard=1
  acquired_resource="${SHARD_ONE_RESOURCE}"
fi
new_owner=$(shard_owner "${acquired_shard}")
wait_for_reconciliation "${new_owner}" "${acquired_resource}" || exit 1

echo "Force-deleting shard owner ${new_owner} to test failover takeover."
failover_generation=$(assignment_generation)
failover_started_at=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
kubectl delete pod "${new_owner}" -n "${operator_namespace}" \
  --grace-period=0 --force --wait=true || exit 1

if kubectl get pod "${new_owner}" -n "${operator_namespace}" --ignore-not-found \
    -o name | grep -q .; then
  echo "Force-deleted owner pod ${new_owner} is still present."
  exit 1
fi

if [ "$(shard_owner "${acquired_shard}")" != "${new_owner}" ]; then
  echo "Shard ownership changed before membership expiry and quarantine."
  exit 1
fi

wait_for_pending_transfer "${acquired_shard}" "${new_owner}" || exit 1
sleep "${QUARANTINE_ASSERTION_DELAY}"

if [ "$(shard_owner "${acquired_shard}")" != "${new_owner}" ] \
    || [ -z "$(transfer_json)" ]; then
  echo "Failover transfer committed before the quarantine period elapsed."
  exit 1
fi

kubectl rollout status deployment "${OPERATOR_DEPLOYMENT}" -n "${operator_namespace}" \
  --timeout="${TIMEOUT}s" || exit 1
wait_for_ready_replicas 2 || exit 1
wait_for_stable_assignment 2 || exit 1

failover_takeover_generation=$(assignment_generation)
if [ "${failover_takeover_generation}" -le "${failover_generation}" ]; then
  echo "Assignment generation did not advance during failover takeover."
  exit 1
fi

failover_owner=$(shard_owner "${acquired_shard}")
if [ "${failover_owner}" == "${new_owner}" ]; then
  echo "Failed replica ${new_owner} still owns shard ${acquired_shard}."
  exit 1
fi
wait_for_reconciliation_after \
  "${failover_owner}" "${acquired_resource}" "${failover_started_at}" || exit 1

echo "Successfully verified active-active reconciliation, planned transfers, and failover takeover."
