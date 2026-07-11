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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/** Target ownership prepared for the next assignment generation. */
@Value
public class ShardTransferPlan {

    long generation;
    Map<Integer, String> targetShardOwners;

    @JsonCreator
    public ShardTransferPlan(
            @JsonProperty("generation") long generation,
            @JsonProperty("targetShardOwners") Map<Integer, String> targetShardOwners) {
        if (generation <= 0) {
            throw new IllegalArgumentException("Transfer generation must be positive.");
        }
        Objects.requireNonNull(targetShardOwners, "targetShardOwners");
        if (targetShardOwners.isEmpty()) {
            throw new IllegalArgumentException("Transfer target owners must not be empty.");
        }
        if (targetShardOwners.values().stream()
                .anyMatch(owner -> owner == null || owner.trim().isEmpty())) {
            throw new IllegalArgumentException("Transfer target owners must not be blank.");
        }
        this.generation = generation;
        this.targetShardOwners = Collections.unmodifiableMap(new TreeMap<>(targetShardOwners));
    }

    public Set<Integer> changedShards(ShardAssignment assignment) {
        validateAgainst(assignment);
        return targetShardOwners.entrySet().stream()
                .filter(entry -> !entry.getValue().equals(assignment.ownerOf(entry.getKey())))
                .map(Map.Entry::getKey)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    public void validateAgainst(ShardAssignment assignment) {
        if (generation != assignment.getGeneration() + 1) {
            throw new IllegalArgumentException(
                    "Transfer generation must immediately follow the active assignment.");
        }
        if (!targetShardOwners.keySet().equals(assignment.getShardOwners().keySet())) {
            throw new IllegalArgumentException(
                    "Transfer must define a target owner for every logical shard.");
        }
        if (targetShardOwners.equals(assignment.getShardOwners())) {
            throw new IllegalArgumentException("Transfer must change at least one shard owner.");
        }
    }

    public ShardAssignment targetAssignment(ShardAssignment current) {
        validateAgainst(current);
        return new ShardAssignment(generation, current.getLogicalShardCount(), targetShardOwners);
    }
}
