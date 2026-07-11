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

import lombok.Value;

import javax.annotation.Nullable;

import java.util.Optional;

/** Stable assignment together with an optional prepared ownership transfer. */
@Value
public class ShardAssignmentState {

    ShardAssignment assignment;
    @Nullable ShardTransferPlan transferPlan;

    public ShardAssignmentState(
            ShardAssignment assignment, @Nullable ShardTransferPlan transferPlan) {
        this.assignment = java.util.Objects.requireNonNull(assignment, "assignment");
        if (transferPlan != null) {
            transferPlan.validateAgainst(assignment);
        }
        this.transferPlan = transferPlan;
    }

    public static ShardAssignmentState stable(ShardAssignment assignment) {
        return new ShardAssignmentState(assignment, null);
    }

    public Optional<ShardTransferPlan> transferPlan() {
        return Optional.ofNullable(transferPlan);
    }
}
