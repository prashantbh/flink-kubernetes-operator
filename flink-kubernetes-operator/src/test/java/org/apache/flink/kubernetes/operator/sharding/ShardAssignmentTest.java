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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests for immutable shard assignments. */
class ShardAssignmentTest {

    @ParameterizedTest
    @MethodSource("validAssignments")
    void testAssignmentIsImmutableAndQueryable(
            int logicalShardCount, Map<Integer, String> owners, String replica, int ownedCount) {
        ShardAssignment assignment = new ShardAssignment(1, logicalShardCount, owners);
        owners.put(0, "changed");

        assertEquals("replica-0", assignment.ownerOf(0));
        assertEquals(ownedCount, assignment.shardsOwnedBy(replica).size());
        assertThrows(
                UnsupportedOperationException.class,
                () -> assignment.getShardOwners().put(0, "changed"));
    }

    @ParameterizedTest
    @MethodSource("validAssignments")
    void testJsonRoundTrip(
            int logicalShardCount, Map<Integer, String> owners, String replica, int ownedCount)
            throws Exception {
        ShardAssignment assignment = new ShardAssignment(1, logicalShardCount, owners);
        ObjectMapper objectMapper = new ObjectMapper();

        ShardAssignment restored =
                objectMapper.readValue(
                        objectMapper.writeValueAsBytes(assignment), ShardAssignment.class);

        assertEquals(assignment, restored);
    }

    @ParameterizedTest
    @MethodSource("invalidAssignments")
    void testRejectsInvalidAssignments(
            long generation, int logicalShardCount, Map<Integer, String> owners) {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ShardAssignment(generation, logicalShardCount, owners));
    }

    private static Stream<Arguments> validAssignments() {
        return Stream.of(
                Arguments.of(2, owners(2, 2), "replica-0", 1),
                Arguments.of(4, owners(4, 2), "replica-1", 2));
    }

    private static Stream<Arguments> invalidAssignments() {
        Map<Integer, String> missingOwner = owners(4, 2);
        missingOwner.remove(3);
        Map<Integer, String> blankOwner = owners(2, 2);
        blankOwner.put(1, " ");
        return Stream.of(
                Arguments.of(-1, 2, owners(2, 2)),
                Arguments.of(1, 3, owners(3, 2)),
                Arguments.of(1, 4, missingOwner),
                Arguments.of(1, 2, blankOwner));
    }

    private static Map<Integer, String> owners(int shardCount, int replicaCount) {
        Map<Integer, String> owners = new HashMap<>();
        for (int shard = 0; shard < shardCount; shard++) {
            owners.put(shard, "replica-" + shard % replicaCount);
        }
        return owners;
    }
}
