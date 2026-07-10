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
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Immutable versioned ownership assignment for all logical shards. */
@Value
public class ShardAssignment {

    long generation;
    int logicalShardCount;
    Map<Integer, String> shardOwners;

    @JsonCreator
    public ShardAssignment(
            @JsonProperty("generation") long generation,
            @JsonProperty("logicalShardCount") int logicalShardCount,
            @JsonProperty("shardOwners") Map<Integer, String> shardOwners) {
        if (generation < 0) {
            throw new IllegalArgumentException("Assignment generation must not be negative.");
        }
        if (!ReconciliationShardingConfiguration.isPowerOfTwo(logicalShardCount)) {
            throw new IllegalArgumentException(
                    "Logical shard count must be a positive power of two.");
        }
        Objects.requireNonNull(shardOwners, "shardOwners");
        if (shardOwners.size() != logicalShardCount
                || !shardOwners
                        .keySet()
                        .equals(
                                IntStream.range(0, logicalShardCount)
                                        .boxed()
                                        .collect(Collectors.toSet()))) {
            throw new IllegalArgumentException("Every logical shard must have exactly one owner.");
        }
        if (shardOwners.values().stream()
                .anyMatch(owner -> owner == null || owner.trim().isEmpty())) {
            throw new IllegalArgumentException("Shard owners must not be blank.");
        }

        this.generation = generation;
        this.logicalShardCount = logicalShardCount;
        this.shardOwners = Collections.unmodifiableMap(new TreeMap<>(shardOwners));
    }

    public String ownerOf(int shard) {
        String owner = shardOwners.get(shard);
        if (owner == null) {
            throw new IllegalArgumentException("Unknown logical shard: " + shard);
        }
        return owner;
    }

    public Set<Integer> shardsOwnedBy(String replicaId) {
        return shardOwners.entrySet().stream()
                .filter(entry -> entry.getValue().equals(replicaId))
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }
}
