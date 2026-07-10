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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests for deterministic shard assignment planning. */
class ShardAssignmentPlannerTest {

    private final ShardAssignmentPlanner planner = new ShardAssignmentPlanner();

    @ParameterizedTest
    @MethodSource("balancedAssignmentCases")
    void testInitialAssignmentIsBalancedAndIndependentOfReplicaOrder(
            int logicalShardCount, List<String> replicas) {
        ShardAssignment assignment = planner.initialAssignment(1, logicalShardCount, replicas);
        List<String> reversed = new ArrayList<>(replicas);
        java.util.Collections.reverse(reversed);
        ShardAssignment reversedAssignment =
                planner.initialAssignment(1, logicalShardCount, reversed);

        assertBalanced(assignment, replicas);
        assertEquals(assignment, reversedAssignment);
    }

    @ParameterizedTest
    @MethodSource("rebalanceCases")
    void testRebalanceForScaleUpAndDown(
            List<String> initialReplicas,
            List<String> rebalancedReplicas,
            int expectedMovedShards) {
        ShardAssignment initial = planner.initialAssignment(1, 16, initialReplicas);
        ShardAssignment rebalanced = planner.rebalance(initial, 2, rebalancedReplicas);

        assertBalanced(rebalanced, rebalancedReplicas);
        assertEquals(expectedMovedShards, movedShards(initial, rebalanced));
    }

    @ParameterizedTest
    @MethodSource("expansionCases")
    void testExpansionInheritsParentOwner(int oldShardCount, int newShardCount) {
        ShardAssignment current =
                planner.initialAssignment(1, oldShardCount, List.of("replica-0", "replica-1"));
        ShardAssignment expanded = planner.expand(current, 2, newShardCount);

        assertEquals(newShardCount, expanded.getLogicalShardCount());
        for (int child = 0; child < newShardCount; child++) {
            assertEquals(current.ownerOf(child % oldShardCount), expanded.ownerOf(child));
        }
    }

    @ParameterizedTest
    @MethodSource("contractionCases")
    void testSafeContraction(int oldShardCount, int newShardCount) {
        ShardAssignment parent =
                planner.initialAssignment(1, newShardCount, List.of("replica-0", "replica-1"));
        ShardAssignment expanded = planner.expand(parent, 2, oldShardCount);
        ShardAssignment contracted = planner.contract(expanded, 3, newShardCount);

        assertEquals(parent.getShardOwners(), contracted.getShardOwners());
    }

    @ParameterizedTest
    @MethodSource("unsafeContractionCases")
    void testContractionRejectsSplitChildOwnership(int oldShardCount, int newShardCount) {
        ShardAssignment current =
                planner.initialAssignment(1, oldShardCount, List.of("replica-0", "replica-1"));
        Map<Integer, String> splitOwners = new HashMap<>(current.getShardOwners());
        splitOwners.put(newShardCount, opposite(splitOwners.get(0)));
        ShardAssignment splitAssignment = new ShardAssignment(2, oldShardCount, splitOwners);

        assertThrows(
                IllegalStateException.class,
                () -> planner.contract(splitAssignment, 3, newShardCount));
    }

    private static Stream<Arguments> balancedAssignmentCases() {
        return Stream.of(
                Arguments.of(8, List.of("replica-0", "replica-1")),
                Arguments.of(16, List.of("replica-0", "replica-1", "replica-2")));
    }

    private static Stream<Arguments> rebalanceCases() {
        return Stream.of(
                Arguments.of(
                        List.of("replica-0", "replica-1"),
                        List.of("replica-0", "replica-1", "replica-2"),
                        5),
                Arguments.of(
                        List.of("replica-0", "replica-1", "replica-2"),
                        List.of("replica-0", "replica-1"),
                        5));
    }

    private static Stream<Arguments> expansionCases() {
        return Stream.of(Arguments.of(128, 256), Arguments.of(64, 256));
    }

    private static Stream<Arguments> contractionCases() {
        return Stream.of(Arguments.of(256, 128), Arguments.of(256, 64));
    }

    private static Stream<Arguments> unsafeContractionCases() {
        return Stream.of(Arguments.of(256, 128), Arguments.of(128, 32));
    }

    private static void assertBalanced(ShardAssignment assignment, List<String> replicas) {
        int minimum = assignment.getLogicalShardCount() / replicas.size();
        int maximum = (int) Math.ceil((double) assignment.getLogicalShardCount() / replicas.size());
        for (String replica : replicas) {
            int owned = assignment.shardsOwnedBy(replica).size();
            org.junit.jupiter.api.Assertions.assertTrue(owned >= minimum && owned <= maximum);
        }
    }

    private static int movedShards(ShardAssignment before, ShardAssignment after) {
        int moved = 0;
        for (int shard = 0; shard < before.getLogicalShardCount(); shard++) {
            if (!before.ownerOf(shard).equals(after.ownerOf(shard))) {
                moved++;
            }
        }
        return moved;
    }

    private static String opposite(String replica) {
        return replica.equals("replica-0") ? "replica-1" : "replica-0";
    }
}
