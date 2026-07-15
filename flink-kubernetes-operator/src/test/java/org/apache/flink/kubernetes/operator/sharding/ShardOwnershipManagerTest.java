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
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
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
    void testAcquireInvalidatesLocalStateOncePerOwnershipEpoch() {
        var invalidatedResources = new ArrayList<FlinkDeployment>();
        var ownershipLosses = new ArrayList<ShardOwnershipLoss>();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        resource -> invalidatedResources.add((FlinkDeployment) resource),
                        ownershipLosses::add,
                        ignored -> {});
        FlinkDeployment resource = resourceForShard(0, 2);

        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));
        manager.acquire(resource).close();
        manager.acquire(resource).close();

        assertThat(invalidatedResources).containsExactly(resource);

        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, "replica-2", 1, REPLICA_ID))));

        assertThat(ownershipLosses)
                .singleElement()
                .satisfies(loss -> assertThat(loss.includes(resource)).isTrue());

        manager.updateAssignment(
                stable(new ShardAssignment(3, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));
        manager.acquire(resource).close();

        assertThat(invalidatedResources).containsExactly(resource, resource);
        manager.close();
    }

    @Test
    void testAcquireInvalidationDistinguishesResourceTypeAndUid() {
        var invalidatedResources = new ArrayList<HasMetadata>();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        invalidatedResources::add,
                        ignored -> {},
                        ignored -> {});
        FlinkDeployment deployment = resourceForShard(0, 2);
        deployment.getMetadata().setUid("deployment-uid-1");
        FlinkSessionJob sessionJob = new FlinkSessionJob();
        sessionJob.setMetadata(
                new ObjectMetaBuilder()
                        .withNamespace(deployment.getMetadata().getNamespace())
                        .withName(deployment.getMetadata().getName())
                        .withUid("session-job-uid")
                        .build());
        FlinkDeployment recreatedDeployment = new FlinkDeployment();
        recreatedDeployment.setMetadata(
                new ObjectMetaBuilder()
                        .withNamespace(deployment.getMetadata().getNamespace())
                        .withName(deployment.getMetadata().getName())
                        .withUid("deployment-uid-2")
                        .build());
        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        manager.acquire(deployment).close();
        manager.acquire(sessionJob).close();
        manager.acquire(recreatedDeployment).close();
        manager.acquire(recreatedDeployment).close();

        assertThat(invalidatedResources)
                .containsExactly(deployment, sessionJob, recreatedDeployment);
        manager.close();
    }

    @Test
    void testGenerationGapReloadsStillOwnedResource() {
        var invalidatedResources = new ArrayList<FlinkDeployment>();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        resource -> invalidatedResources.add((FlinkDeployment) resource),
                        ignored -> {},
                        ignored -> {});
        FlinkDeployment resource = resourceForShard(0, 2);
        Map<Integer, String> owners = Map.of(0, REPLICA_ID, 1, "replica-2");

        manager.updateAssignment(stable(new ShardAssignment(1, 2, owners)));
        manager.acquire(resource).close();
        manager.updateAssignment(stable(new ShardAssignment(3, 2, owners)));
        manager.acquire(resource).close();

        assertThat(invalidatedResources).containsExactly(resource, resource);
        manager.close();
    }

    @Test
    void testFailedLocalInvalidationRejectsAcquisitionUntilRetry() {
        var attempts = new AtomicInteger();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        ignored -> {
                            if (attempts.incrementAndGet() == 1) {
                                throw new IllegalStateException("invalidation failed");
                            }
                            return true;
                        },
                        ignored -> {},
                        ignored -> {});
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        assertThatThrownBy(() -> manager.acquire(resource))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("invalidation failed");

        manager.acquire(resource).close();
        assertThat(attempts).hasValue(2);
        manager.close();
    }

    @Test
    void testGracefulLossInvalidatesOnlyAfterTransferCommit() {
        var ownershipLosses = new ArrayList<ShardOwnershipLoss>();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        ignored -> false,
                        ownershipLosses::add,
                        ignored -> {});
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));

        manager.updateAssignment(
                Optional.of(
                        new ShardAssignmentState(
                                assignment,
                                new ShardTransferPlan(2, Map.of(0, "replica-2", 1, "replica-2")))));

        assertThat(ownershipLosses).isEmpty();

        manager.updateAssignment(
                stable(new ShardAssignment(2, 2, Map.of(0, "replica-2", 1, "replica-2"))));

        assertThat(ownershipLosses)
                .singleElement()
                .satisfies(loss -> assertThat(loss.includes(resource)).isTrue());
        manager.close();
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

        manager.updateAssignment(stable(assignment));

        assertThat(manager.isOwner(resource)).isTrue();
        assertThat(retryDelivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(notifications).hasSize(2);
        manager.close();
    }

    @Test
    void testNewAssignmentDuringRetryDoesNotLoseAcquiredShards() {
        var notifications = new ArrayList<ShardOwnershipChange>();
        var retryExecutor = Executors.newSingleThreadScheduledExecutor();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        change -> {
                            notifications.add(change);
                            if (notifications.size() == 1) {
                                throw new IllegalStateException("enqueue failed");
                            }
                        },
                        retryExecutor,
                        true,
                        Duration.ofMinutes(1));
        var firstAssignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        var secondAssignment = new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, REPLICA_ID));

        manager.updateAssignment(stable(firstAssignment));
        manager.updateAssignment(stable(secondAssignment));

        assertThat(notifications).hasSize(2);
        assertThat(notifications.get(0).getAcquiredShards()).containsExactly(0);
        assertThat(notifications.get(1).getAcquiredShards()).containsExactlyInAnyOrder(0, 1);
        manager.close();
    }

    @Test
    void testAssignmentDuringFailedDeliveryDropsStaleShardAndKeepsNewShard() throws Exception {
        var listenerStarted = new CountDownLatch(1);
        var releaseListener = new CountDownLatch(1);
        var retryDelivered = new CountDownLatch(1);
        var notifications = new java.util.concurrent.CopyOnWriteArrayList<ShardOwnershipChange>();
        var attempts = new AtomicInteger();
        var retryExecutor = Executors.newSingleThreadScheduledExecutor();
        var updateExecutor = Executors.newSingleThreadExecutor();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        change -> {
                            notifications.add(change);
                            if (attempts.incrementAndGet() == 1) {
                                listenerStarted.countDown();
                                await(releaseListener);
                                throw new IllegalStateException("enqueue failed");
                            }
                            retryDelivered.countDown();
                        },
                        retryExecutor,
                        true,
                        Duration.ofMillis(1));
        var firstAssignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        var secondAssignment = new ShardAssignment(2, 2, Map.of(0, "replica-2", 1, REPLICA_ID));

        var firstUpdate =
                updateExecutor.submit(() -> manager.updateAssignment(stable(firstAssignment)));
        assertThat(listenerStarted.await(5, TimeUnit.SECONDS)).isTrue();
        manager.updateAssignment(stable(secondAssignment));
        releaseListener.countDown();

        firstUpdate.get(5, TimeUnit.SECONDS);
        assertThat(retryDelivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(notifications).hasSize(2);
        assertThat(notifications.get(1).getAssignment()).isEqualTo(secondAssignment);
        assertThat(notifications.get(1).getAcquiredShards()).containsExactly(1);
        manager.close();
        updateExecutor.shutdownNow();
    }

    @Test
    void testRepeatedListenerFailuresAreRetriedSerially() throws InterruptedException {
        var attempts = new AtomicInteger();
        var delivered = new CountDownLatch(1);
        var retryExecutor = Executors.newSingleThreadScheduledExecutor();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {
                            if (attempts.incrementAndGet() < 3) {
                                throw new IllegalStateException("enqueue failed");
                            }
                            delivered.countDown();
                        },
                        retryExecutor,
                        true,
                        Duration.ofMillis(1));

        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(attempts).hasValue(3);
        manager.close();
    }

    @ParameterizedTest
    @EnumSource(OwnershipLifecycleOperation.class)
    void testFailedListenerIsNotRetriedAfterOwnershipStops(OwnershipLifecycleOperation operation)
            throws Exception {
        var listenerStarted = new CountDownLatch(1);
        var releaseListener = new CountDownLatch(1);
        var attempts = new AtomicInteger();
        var retryExecutor = Executors.newSingleThreadScheduledExecutor();
        var updateExecutor = Executors.newSingleThreadExecutor();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {
                            attempts.incrementAndGet();
                            listenerStarted.countDown();
                            await(releaseListener);
                            throw new IllegalStateException("enqueue failed");
                        },
                        retryExecutor,
                        true,
                        Duration.ofMillis(1));

        var update =
                updateExecutor.submit(
                        () ->
                                manager.updateAssignment(
                                        stable(
                                                new ShardAssignment(
                                                        1,
                                                        2,
                                                        Map.of(0, REPLICA_ID, 1, "replica-2")))));
        assertThat(listenerStarted.await(5, TimeUnit.SECONDS)).isTrue();
        operation.apply(manager);
        releaseListener.countDown();

        update.get(5, TimeUnit.SECONDS);
        Thread.sleep(50);
        assertThat(attempts).hasValue(1);
        manager.close();
        updateExecutor.shutdownNow();
    }

    @Test
    void testListenerErrorIsPropagatedWithoutRetry() throws InterruptedException {
        var attempts = new AtomicInteger();
        var retryExecutor = Executors.newSingleThreadScheduledExecutor();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {
                            attempts.incrementAndGet();
                            throw new AssertionError("fatal listener failure");
                        },
                        retryExecutor,
                        true,
                        Duration.ofMillis(1));

        assertThatThrownBy(
                        () ->
                                manager.updateAssignment(
                                        stable(
                                                new ShardAssignment(
                                                        1,
                                                        2,
                                                        Map.of(0, REPLICA_ID, 1, "replica-2")))))
                .isInstanceOf(AssertionError.class)
                .hasMessage("fatal listener failure");
        Thread.sleep(50);
        assertThat(attempts).hasValue(1);
        manager.close();
    }

    @ParameterizedTest
    @EnumSource(ConcurrentOwnershipOperation.class)
    void testBlockingOwnershipListenerDoesNotBlockOwnershipOperations(
            ConcurrentOwnershipOperation operation) throws Exception {
        var listenerStarted = new CountDownLatch(1);
        var releaseListener = new CountDownLatch(1);
        var notificationCount = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(3);
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {
                            if (notificationCount.incrementAndGet() == 2) {
                                listenerStarted.countDown();
                                await(releaseListener);
                            }
                        });
        var initialAssignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        var expandedOwnership = new ShardAssignment(2, 2, Map.of(0, REPLICA_ID, 1, REPLICA_ID));
        FlinkDeployment resource = resourceForShard(0, 2);

        manager.updateAssignment(stable(initialAssignment));
        var guardAcquired = new CountDownLatch(1);
        var releaseGuard = new CountDownLatch(1);
        var guardFuture =
                operation == ConcurrentOwnershipOperation.RELEASE_GUARD
                        ? executor.submit(
                                () -> {
                                    try (var ignored = manager.acquire(resource)) {
                                        guardAcquired.countDown();
                                        await(releaseGuard);
                                    }
                                })
                        : null;
        if (guardFuture != null) {
            assertThat(guardAcquired.await(5, TimeUnit.SECONDS)).isTrue();
        }
        var updateFuture =
                executor.submit(() -> manager.updateAssignment(stable(expandedOwnership)));
        assertThat(listenerStarted.await(5, TimeUnit.SECONDS)).isTrue();

        if (guardFuture != null) {
            releaseGuard.countDown();
            guardFuture.get(1, TimeUnit.SECONDS);
        } else {
            executor.submit(manager::fence).get(1, TimeUnit.SECONDS);
        }
        releaseListener.countDown();
        updateFuture.get(5, TimeUnit.SECONDS);
        manager.close();
        executor.shutdownNow();
    }

    @Test
    void testFenceInvalidatesInflightGuard() {
        var ownershipLosses = new ArrayList<ShardOwnershipLoss>();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        ignored -> false,
                        ownershipLosses::add,
                        ignored -> {});
        var assignment = new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"));
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(stable(assignment));
        var guard = manager.acquire(resource);

        manager.fence();

        assertThat(guard.isValid()).isFalse();
        assertThatThrownBy(guard::validate).isInstanceOf(StaleShardOwnershipException.class);
        assertThat(ownershipLosses)
                .singleElement()
                .satisfies(loss -> assertThat(loss.includes(resource)).isTrue());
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
        var ownershipLosses = new ArrayList<ShardOwnershipLoss>();
        var manager =
                new ShardOwnershipManager(
                        REPLICA_ID,
                        null,
                        ignored -> {},
                        ignored -> false,
                        ownershipLosses::add,
                        ignored -> {});
        manager.setAssignmentDeletionListener(deletionCount::incrementAndGet);
        FlinkDeployment resource = resourceForShard(0, 2);
        manager.updateAssignment(
                stable(new ShardAssignment(1, 2, Map.of(0, REPLICA_ID, 1, "replica-2"))));

        manager.updateAssignment(Optional.empty());
        manager.updateAssignment(Optional.empty());

        assertThat(deletionCount).hasValue(1);
        assertThat(ownershipLosses)
                .singleElement()
                .satisfies(loss -> assertThat(loss.includes(resource)).isTrue());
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

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for test latch.");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for test latch.", interrupted);
        }
    }

    private enum ConcurrentOwnershipOperation {
        RELEASE_GUARD,
        FENCE
    }

    private enum OwnershipLifecycleOperation {
        FENCE {
            @Override
            void apply(ShardOwnershipManager manager) {
                manager.fence();
            }
        },
        CLOSE {
            @Override
            void apply(ShardOwnershipManager manager) {
                manager.close();
            }
        };

        abstract void apply(ShardOwnershipManager manager);
    }
}
