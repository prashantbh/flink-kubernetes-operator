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

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Deterministically maps a namespaced Kubernetes resource to a logical shard. */
public final class ResourceShardMapper {

    private static final long FNV_64_OFFSET_BASIS = 0xcbf29ce484222325L;
    private static final long FNV_64_PRIME = 0x100000001b3L;

    private final int logicalShardCount;

    public ResourceShardMapper(int logicalShardCount) {
        if (!ReconciliationShardingConfiguration.isPowerOfTwo(logicalShardCount)) {
            throw new IllegalArgumentException(
                    "Logical shard count must be a positive power of two.");
        }
        this.logicalShardCount = logicalShardCount;
    }

    public int shardFor(String namespace, String name) {
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(name, "name");

        long hash = hash(FNV_64_OFFSET_BASIS, namespace);
        hash = update(hash, (byte) 0);
        hash = hash(hash, name);
        long foldedHash = hash ^ (hash >>> Integer.SIZE);
        return (int) foldedHash & (logicalShardCount - 1);
    }

    private static long hash(long initialHash, String value) {
        long hash = initialHash;
        for (byte current : value.getBytes(StandardCharsets.UTF_8)) {
            hash = update(hash, current);
        }
        return hash;
    }

    private static long update(long hash, byte value) {
        return (hash ^ Byte.toUnsignedInt(value)) * FNV_64_PRIME;
    }
}
