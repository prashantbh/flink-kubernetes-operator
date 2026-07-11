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

import java.util.Set;

/** Newly acquired logical shards under a specific assignment generation. */
@Value
public class ShardOwnershipChange {
    ShardAssignment assignment;
    Set<Integer> acquiredShards;

    public boolean includes(io.fabric8.kubernetes.api.model.HasMetadata resource) {
        var metadata = resource.getMetadata();
        if (metadata == null || metadata.getNamespace() == null || metadata.getName() == null) {
            return false;
        }
        int shard =
                new ResourceShardMapper(assignment.getLogicalShardCount())
                        .shardFor(metadata.getNamespace(), metadata.getName());
        return acquiredShards.contains(shard);
    }
}
