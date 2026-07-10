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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests for deterministic resource-to-shard mapping. */
class ResourceShardMapperTest {

    @ParameterizedTest
    @MethodSource("resourceMappings")
    void testStableResourceMapping(String namespace, String name, int expectedShard) {
        ResourceShardMapper firstMapper = new ResourceShardMapper(128);
        ResourceShardMapper secondMapper = new ResourceShardMapper(128);

        assertEquals(expectedShard, firstMapper.shardFor(namespace, name));
        assertEquals(expectedShard, secondMapper.shardFor(namespace, name));
    }

    @ParameterizedTest
    @MethodSource("resourceIdentities")
    void testExpansionPreservesParentShard(String namespace, String name) {
        int parent = new ResourceShardMapper(128).shardFor(namespace, name);
        int child = new ResourceShardMapper(256).shardFor(namespace, name);

        assertEquals(parent, child % 128);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 3, 127})
    void testRejectsInvalidLogicalShardCounts(int logicalShardCount) {
        assertThrows(
                IllegalArgumentException.class, () -> new ResourceShardMapper(logicalShardCount));
    }

    private static Stream<Arguments> resourceMappings() {
        return Stream.of(
                Arguments.of("default", "job-a", 61),
                Arguments.of("default", "job-b", 8),
                Arguments.of("analytics", "word-count", 89),
                Arguments.of("ns-a", "same-name", 107),
                Arguments.of("ns-b", "same-name", 100));
    }

    private static Stream<Arguments> resourceIdentities() {
        return resourceMappings()
                .map(arguments -> Arguments.of(arguments.get()[0], arguments.get()[1]));
    }
}
