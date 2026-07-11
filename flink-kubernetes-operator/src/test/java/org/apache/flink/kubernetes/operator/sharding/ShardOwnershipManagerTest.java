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

import org.apache.flink.kubernetes.operator.api.FlinkDeployment;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ShardOwnershipManager}. */
class ShardOwnershipManagerTest {

    private static final String REPLICA_ID = "replica-1";

    @Test
    void testAssignmentOwnershipAndAcquiredShardDelta() {
        var changes = new ArrayList<ShardOwnershipChange>();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, changes::add);
        FlinkDeployment shardZero = resourceForShard(0, 2);
        FlinkDeployment shardOne = resourceForShard(1, 2);

        assertThat(manager.isOwner(shardZero)).isFalse();

        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        assertThat(manager.isOwner(shardZero)).isTrue();
        assertThat(manager.isOwner(shardOne)).isFalse();
        assertThat(changes)
                .singleElement()
                .extracting(ShardOwnershipChange::getAcquiredShards)
                .isEqualTo(java.util.Set.of(0));

        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, REPLICA_ID))));

        assertThat(manager.isOwner(shardOne)).isTrue();
        assertThat(changes.get(1).getAcquiredShards()).containsExactly(1);
    }

    @Test
    void testTransferBlocksNewWorkAndAcknowledgesAfterInflightDrain() {
        var drainedGenerations = new ArrayList<Long>();
        var manager =
                new ShardOwnershipManager(REPLICA_ID, null, ignored -> {}, drainedGenerations::add);
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment outgoing = resourceForShard(0, 2);
        ReconciliationGuard guard;

        manager.updateAssignment(stable(assignment));
        guard = manager.acquire(outgoing);
        manager.updateAssignment(
                Optional.of(
                        new ShardAssignmentState(
                                assignment,
                                new ShardTransferPlan(2, Map.of(0, "replica-2", 1, "replica-2")))));

        assertThat(manager.isOwner(outgoing)).isFalse();
        assertThat(manager.acquire(outgoing).isAcquired()).isFalse();
        assertThat(guard.isValid()).isTrue();
        assertThat(drainedGenerations).isEmpty();

        guard.close();

        assertThat(drainedGenerations).containsExactly(2L);
    }

    @Test
    void testCommitInvalidatesOldGenerationAndAcquiresTargetShard() {
        var changes = new ArrayList<ShardOwnershipChange>();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, changes::add);
        var assignment = new ShardAssignment(1, 2, Map.of(0, "replica-2", 1, REPLICA_ID));
        FlinkDeployment incoming = resourceForShard(0, 2);

        manager.updateAssignment(stable(assignment));
        manager.updateAssignment(
                Optional.of(
                        new ShardAssignmentState(
                                assignment,
                                new ShardTransferPlan(2, Map.of(0, REPLICA_ID, 1, REPLICA_ID)))));
        assertThat(manager.acquire(incoming).isAcquired()).isFalse();

        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, REPLICA_ID))));

        assertThat(manager.isOwner(incoming)).isTrue();
        assertThat(changes.get(changes.size() - 1).getAcquiredShards()).containsExactly(0);
    }

    @Test
    void testAbortReadmitsAndReenqueuesOutgoingShard() {
        var changes = new ArrayList<ShardOwnershipChange>();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, changes::add);
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment outgoing = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));
        manager.updateAssignment(
                Optional.of(
                        new ShardAssignmentState(
                                assignment,
                                new ShardTransferPlan(2, Map.of(0, "replica-2", 1, "replica-2")))));

        manager.updateAssignment(stable(new ShardAssignment(2, 2, assignment.getShardOwners())));

        assertThat(manager.isOwner(outgoing)).isTrue();
        assertThat(changes.get(changes.size() - 1).getAcquiredShards()).containsExactly(0);
    }

    @Test
    void testUnchangedShardGuardSurvivesTransferCommit() {
        var manager = new ShardOwnershipManager(REPLICA_ID, null, ignored -> {});
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment unchanged = resourceForShard(0, 2);

        manager.updateAssignment(stable(assignment));
        var guard = manager.acquire(unchanged);
        manager.updateAssignment(
                Optional.of(
                        new ShardAssignmentState(
                                assignment,
                                new ShardTransferPlan(2, Map.of(0, REPLICA_ID, 1, REPLICA_ID)))));
        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, REPLICA_ID))));

        assertThat(guard.isValid()).isTrue();
        guard.close();
    }

    @Test
    void testOutgoingShardGuardSurvivesTransferAbort() {
        var manager = new ShardOwnershipManager(REPLICA_ID, null, ignored -> {});
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment outgoing = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));
        var guard = manager.acquire(outgoing);

        manager.updateAssignment(
                Optional.of(
                        new ShardAssignmentState(
                                assignment,
                                new ShardTransferPlan(2, Map.of(0, "replica-2", 1, "replica-2")))));
        manager.updateAssignment(stable(new ShardAssignment(2, 2, assignment.getShardOwners())));

        assertThat(guard.isValid()).isTrue();
        guard.close();
    }

    @Test
    void testStaleAssignmentsAreIgnoredAndDeletionClearsOwnership() {
        var changes = new ArrayList<ShardOwnershipChange>();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, changes::add);
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, "replica-2", 1, REPLICA_ID))));

        assertThat(manager.isOwner(resource)).isTrue();
        assertThat(changes).hasSize(1);

        manager.updateAssignment(Optional.empty());

        assertThat(manager.isOwner(resource)).isFalse();
    }

    @Test
    void testFailedAcquisitionNotificationIsRetried() throws InterruptedException {
        var notifications = new ArrayList<ShardOwnershipChange>();
        var retryDelivered = new CountDownLatch(1);
        var retryExecutor = Executors.newSingleThreadScheduledExecutor();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        change -> {
                            if (notifications.isEmpty()) {
                                notifications.add(change);
                                throw new IllegalStateException("enqueue failed");
                            }
                            notifications.add(change);
                            retryDelivered.countDown();
                        },
                        retryExecutor,
                        true,
                        Duration.ofMillis(1));
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment resource = resourceForShard(0, 2);

        assertThatThrownBy(() -> manager.updateAssignment(stable(assignment)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("enqueue failed");

        assertThat(manager.isOwner(resource)).isTrue();
        assertThat(retryDelivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(notifications).hasSize(2);
        manager.close();
    }

    @Test
    void testFenceInvalidatesInflightGuard() {
        var manager = new ShardOwnershipManager(REPLICA_ID, null, ignored -> {});
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));
        var guard = manager.acquire(resource);

        manager.fence();

        assertThat(guard.isValid()).isFalse();
        assertThatThrownBy(guard::validate).isInstanceOf(StaleShardOwnershipException.class);
        guard.close();
    }

    @Test
    void testFencePermanentlyRejectsLaterAssignmentEvents() {
        var changes = new ArrayList<ShardOwnershipChange>();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, changes::add);
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));

        manager.fence();
        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        assertThat(manager.isOwner(resource)).isFalse();
        assertThat(manager.acquire(resource).isAcquired()).isFalse();
        assertThat(changes).hasSize(1);
    }

    @Test
    void testAssignmentDeletionTriggersTerminalListenerOnce() {
        var deletionCount = new AtomicInteger();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, ignored -> {});
        manager.setAssignmentDeletionListener(deletionCount::incrementAndGet);
        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        manager.updateAssignment(Optional.empty());
        manager.updateAssignment(Optional.empty());

        assertThat(deletionCount).hasValue(1);
    }

    @Test
    void testReplicaDrainStopsNewWorkButKeepsInflightGuardValid() {
        var manager = new ShardOwnershipManager(REPLICA_ID, null, ignored -> {});
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));
        var guard = manager.acquire(resource);

        manager.beginDrain();

        assertThat(manager.acquire(resource).isAcquired()).isFalse();
        assertThat(guard.isValid()).isTrue();
        guard.close();
    }

    @Test
    void testLateAssignmentAfterCloseIsIgnored() {
        var changes = new ArrayList<ShardOwnershipChange>();
        var manager = new ShardOwnershipManager(REPLICA_ID, null, changes::add);
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.close();

        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        assertThat(manager.isOwner(resource)).isFalse();
        assertThat(changes).isEmpty();
        assertThatThrownBy(manager::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Shard ownership manager has already been closed.");
    }

    private static Optional<ShardAssignmentState> stable(ShardAssignment assignment) {
        return Optional.of(ShardAssignmentState.stable(assignment));
    }

    private static FlinkDeployment resourceForShard(int targetShard, int shardCount) {
        ResourceShardMapper mapper = new ResourceShardMapper(shardCount);
        for (int suffix = 0; suffix < 1000; suffix++) {
            String name = "deployment-" + suffix;
            if (mapper.shardFor("default", name) == targetShard) {
                FlinkDeployment deployment = new FlinkDeployment();
                deployment.setMetadata(
                        new ObjectMetaBuilder().withNamespace("default").withName(name).build());
                return deployment;
            }
        }
        throw new AssertionError("Could not find a resource for shard " + targetShard);
    }
}
