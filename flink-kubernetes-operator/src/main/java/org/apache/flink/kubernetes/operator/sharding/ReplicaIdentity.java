/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.operator.sharding;

import org.apache.flink.kubernetes.operator.utils.EnvUtils;

import lombok.Value;

/** Identifies one operator replica and its Kubernetes coordination resources. */
@Value
public class ReplicaIdentity {

    private static final String MEMBERSHIP_LEASE_INFIX = "-reconciliation-member-";
    private static final String ASSIGNMENT_CONFIG_MAP_SUFFIX = "-reconciliation-shards";
    private static final String ASSIGNMENT_INITIALIZATION_CONFIG_MAP_SUFFIX =
            "-reconciliation-shards-initialized";
    private static final String COORDINATOR_LEASE_SUFFIX = "-reconciliation-shard-coordinator";

    String operatorName;
    String namespace;
    String replicaId;

    public ReplicaIdentity(String operatorName, String namespace, String replicaId) {
        this.operatorName = requireNonBlank(operatorName, "operatorName");
        this.namespace = requireNonBlank(namespace, "namespace");
        this.replicaId = requireNonBlank(replicaId, "replicaId");
    }

    public static ReplicaIdentity fromEnvironment() {
        return new ReplicaIdentity(
                EnvUtils.getRequired(EnvUtils.ENV_OPERATOR_NAME),
                EnvUtils.getRequired(EnvUtils.ENV_OPERATOR_NAMESPACE),
                EnvUtils.getRequired(EnvUtils.ENV_POD_NAME));
    }

    public String membershipLeaseName() {
        return operatorName + MEMBERSHIP_LEASE_INFIX + replicaId;
    }

    public String assignmentConfigMapName() {
        return operatorName + ASSIGNMENT_CONFIG_MAP_SUFFIX;
    }

    public String assignmentInitializationConfigMapName() {
        return operatorName + ASSIGNMENT_INITIALIZATION_CONFIG_MAP_SUFFIX;
    }

    public String coordinatorLeaseName() {
        return operatorName + COORDINATOR_LEASE_SUFFIX;
    }

    private static String requireNonBlank(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be blank.");
        }
        return value;
    }
}
