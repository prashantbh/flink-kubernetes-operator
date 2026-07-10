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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/** Computes deterministic and balanced logical shard assignments. */
public class ShardAssignmentPlanner {

    public ShardAssignment initialAssignment(
            long generation, int logicalShardCount, Collection<String> replicaIds) {
        List<String> replicas = normalizedReplicas(replicaIds);
        Map<Integer, String> owners = new LinkedHashMap<>();
        for (int shard = 0; shard < logicalShardCount; shard++) {
            owners.put(shard, replicas.get(shard % replicas.size()));
        }
        return new ShardAssignment(generation, logicalShardCount, owners);
    }

    public ShardAssignment rebalance(
            ShardAssignment current, long generation, Collection<String> replicaIds) {
        requireNewGeneration(current, generation);
        List<String> replicas = normalizedReplicas(replicaIds);
        Map<String, Integer> targets = targetShardCounts(current.getLogicalShardCount(), replicas);
        Map<String, Integer> assignedCounts = new HashMap<>();
        Map<Integer, String> owners = new LinkedHashMap<>();
        List<Integer> unassignedShards = new ArrayList<>();

        for (int shard = 0; shard < current.getLogicalShardCount(); shard++) {
            String currentOwner = current.ownerOf(shard);
            int assigned = assignedCounts.getOrDefault(currentOwner, 0);
            if (targets.containsKey(currentOwner) && assigned < targets.get(currentOwner)) {
                owners.put(shard, currentOwner);
                assignedCounts.put(currentOwner, assigned + 1);
            } else {
                unassignedShards.add(shard);
            }
        }

        int unassignedIndex = 0;
        for (String replica : replicas) {
            int deficit = targets.get(replica) - assignedCounts.getOrDefault(replica, 0);
            for (int i = 0; i < deficit; i++) {
                owners.put(unassignedShards.get(unassignedIndex++), replica);
            }
        }
        return new ShardAssignment(generation, current.getLogicalShardCount(), owners);
    }

    public ShardAssignment expand(
            ShardAssignment current, long generation, int newLogicalShardCount) {
        requireNewGeneration(current, generation);
        if (!ReconciliationShardingConfiguration.isPowerOfTwo(newLogicalShardCount)
                || newLogicalShardCount <= current.getLogicalShardCount()) {
            throw new IllegalArgumentException(
                    "Expanded logical shard count must be a larger power of two.");
        }

        Map<Integer, String> owners = new LinkedHashMap<>();
        for (int shard = 0; shard < newLogicalShardCount; shard++) {
            owners.put(shard, current.ownerOf(shard % current.getLogicalShardCount()));
        }
        return new ShardAssignment(generation, newLogicalShardCount, owners);
    }

    public ShardAssignment contract(
            ShardAssignment current, long generation, int newLogicalShardCount) {
        requireNewGeneration(current, generation);
        if (!ReconciliationShardingConfiguration.isPowerOfTwo(newLogicalShardCount)
                || newLogicalShardCount >= current.getLogicalShardCount()) {
            throw new IllegalArgumentException(
                    "Contracted logical shard count must be a smaller power of two.");
        }

        Map<Integer, String> owners = new LinkedHashMap<>();
        for (int parentShard = 0; parentShard < newLogicalShardCount; parentShard++) {
            String owner = current.ownerOf(parentShard);
            for (int childShard = parentShard + newLogicalShardCount;
                    childShard < current.getLogicalShardCount();
                    childShard += newLogicalShardCount) {
                if (!owner.equals(current.ownerOf(childShard))) {
                    throw new IllegalStateException(
                            "Cannot contract logical shards until every child shares its parent's owner.");
                }
            }
            owners.put(parentShard, owner);
        }
        return new ShardAssignment(generation, newLogicalShardCount, owners);
    }

    private static Map<String, Integer> targetShardCounts(
            int logicalShardCount, List<String> replicas) {
        Map<String, Integer> targets = new LinkedHashMap<>();
        int minimum = logicalShardCount / replicas.size();
        int remainder = logicalShardCount % replicas.size();
        for (int i = 0; i < replicas.size(); i++) {
            targets.put(replicas.get(i), minimum + (i < remainder ? 1 : 0));
        }
        return targets;
    }

    private static List<String> normalizedReplicas(Collection<String> replicaIds) {
        if (replicaIds == null || replicaIds.isEmpty()) {
            throw new IllegalArgumentException("At least one replica is required.");
        }
        TreeSet<String> replicas = new TreeSet<>();
        for (String replicaId : replicaIds) {
            if (replicaId == null || replicaId.trim().isEmpty()) {
                throw new IllegalArgumentException("Replica IDs must not be blank.");
            }
            if (!replicas.add(replicaId)) {
                throw new IllegalArgumentException("Replica IDs must be unique.");
            }
        }
        return List.copyOf(replicas);
    }

    private static void requireNewGeneration(ShardAssignment current, long generation) {
        if (generation <= current.getGeneration()) {
            throw new IllegalArgumentException(
                    "Assignment generation must increase monotonically.");
        }
    }
}
