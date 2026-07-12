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

import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.extended.leaderelection.resourcelock.LeaseLock;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Tests for {@link ShardCoordinator}. */
@EnableKubernetesMockClient(crud = true)
class ShardCoordinatorTest {

    KubernetesClient kubernetesClient;

    private ScheduledExecutorService membershipExecutor;
    private ScheduledExecutorService coordinatorExecutor;
    private ReplicaIdentity identity;
    private KubernetesReplicaMembership membership;
    private KubernetesShardAssignmentStore store;
    private ShardCoordinator coordinator;
    private AtomicLong coordinatorNanos;

    @BeforeEach
    void setup() {
        membershipExecutor = Executors.newSingleThreadScheduledExecutor();
        coordinatorExecutor = Executors.newSingleThreadScheduledExecutor();
        identity = new ReplicaIdentity("flink-operator", "operators", "replica-1");
        membership =
                membership(
                        identity,
                        membershipExecutor,
                        Clock.fixed(Instant.parse("2026-07-10T12:00:00Z"), ZoneOffset.UTC));
        store = new KubernetesShardAssignmentStore(kubernetesClient, identity);
        coordinatorNanos = new AtomicLong();
        coordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        configuration(4, Duration.ofSeconds(10)),
                        membership,
                        store,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false,
                        coordinatorNanos::get);
    }

    @AfterEach
    void cleanup() {
        coordinator.close();
        membership.close();
        coordinatorExecutor.shutdownNow();
        membershipExecutor.shutdownNow();
    }

    @Test
    void testInitializesAndRebalancesAssignments() {
        membership.heartbeat();
        coordinator.reconcileAssignment();

        var initial = store.get().orElseThrow().getAssignment();
        assertThat(initial.getGeneration()).isEqualTo(1);
        assertThat(initial.getShardOwners().values()).containsOnly("replica-1");

        var replica2Executor = Executors.newSingleThreadScheduledExecutor();
        var replica2 =
                membership(
                        new ReplicaIdentity(
                                identity.getOperatorName(), identity.getNamespace(), "replica-2"),
                        replica2Executor,
                        Clock.fixed(Instant.parse("2026-07-10T12:00:00Z"), ZoneOffset.UTC));
        try {
            replica2.heartbeat();
            coordinator.reconcileAssignment();

            var preparing = store.get().orElseThrow();
            assertThat(preparing.getAssignment().getGeneration()).isEqualTo(1);
            assertThat(preparing.getTransferPlan()).isPresent();
            membership.publishDrainedGeneration(
                    preparing.getTransferPlan().orElseThrow().getGeneration());
            membership.heartbeat();
            coordinator.reconcileAssignment();

            var balanced = store.get().orElseThrow().getAssignment();
            assertThat(balanced.getGeneration()).isEqualTo(2);
            assertThat(balanced.shardsOwnedBy("replica-1")).hasSize(2);
            assertThat(balanced.shardsOwnedBy("replica-2")).hasSize(2);

            coordinator.reconcileAssignment();
            assertThat(store.get().orElseThrow().getAssignment().getGeneration()).isEqualTo(2);

            replica2.markDraining();
            replica2.heartbeat();
            coordinator.reconcileAssignment();

            var drainTransfer = store.get().orElseThrow();
            assertThat(drainTransfer.getAssignment()).isEqualTo(balanced);
            replica2.publishDrainedGeneration(
                    drainTransfer.getTransferPlan().orElseThrow().getGeneration());
            replica2.heartbeat();
            coordinator.reconcileAssignment();

            var drained = store.get().orElseThrow().getAssignment();
            assertThat(drained.getGeneration()).isEqualTo(3);
            assertThat(drained.getShardOwners().values()).containsOnly("replica-1");
        } finally {
            replica2.close();
            replica2Executor.shutdownNow();
        }
    }

    @Test
    void testTargetLossAbortsPreparedTransfer() {
        membership.heartbeat();
        coordinator.reconcileAssignment();
        var replica2Executor = Executors.newSingleThreadScheduledExecutor();
        var replica2 =
                membership(
                        new ReplicaIdentity(
                                identity.getOperatorName(), identity.getNamespace(), "replica-2"),
                        replica2Executor,
                        Clock.fixed(Instant.parse("2026-07-10T12:00:00Z"), ZoneOffset.UTC));
        try {
            replica2.heartbeat();
            coordinator.reconcileAssignment();
            var prepared = store.get().orElseThrow();
            assertThat(prepared.getTransferPlan()).isPresent();

            replica2.close();
            coordinator.reconcileAssignment();

            var aborted = store.get().orElseThrow();
            assertThat(aborted.getTransferPlan()).isEmpty();
            assertThat(aborted.getAssignment().getGeneration()).isEqualTo(2);
            assertThat(aborted.getAssignment().getShardOwners().values()).containsOnly("replica-1");
        } finally {
            replica2.close();
            replica2Executor.shutdownNow();
        }
    }

    @Test
    void testSourceLossCommitsOnlyAfterQuarantine() {
        membership.heartbeat();
        var initial =
                new ShardAssignment(
                        1,
                        4,
                        java.util.Map.of(
                                0, "replica-1", 1, "replica-2", 2, "replica-1", 3, "replica-2"));
        store.create(initial);

        coordinator.reconcileAssignment();
        var prepared = store.get().orElseThrow();
        assertThat(prepared.getTransferPlan()).isPresent();

        coordinator.reconcileAssignment();

        var stillPreparing = store.get().orElseThrow();
        assertThat(stillPreparing.getTransferPlan()).isPresent();

        coordinatorNanos.addAndGet(Duration.ofSeconds(30).toNanos());
        coordinator.reconcileAssignment();

        var committed = store.get().orElseThrow();
        assertThat(committed.getTransferPlan()).isEmpty();
        assertThat(committed.getAssignment().getShardOwners().values()).containsOnly("replica-1");
    }

    @Test
    void testSourceLossDoesNotCommitWhileSourcePodStillExists() {
        membership.heartbeat();
        store.create(
                new ShardAssignment(
                        1,
                        4,
                        java.util.Map.of(
                                0, "replica-1", 1, "replica-2", 2, "replica-1", 3, "replica-2")));
        kubernetesClient
                .pods()
                .inNamespace(identity.getNamespace())
                .resource(
                        new PodBuilder()
                                .withNewMetadata()
                                .withName("replica-2")
                                .withNamespace(identity.getNamespace())
                                .endMetadata()
                                .build())
                .create();

        coordinator.reconcileAssignment();
        coordinator.reconcileAssignment();
        coordinatorNanos.addAndGet(Duration.ofSeconds(30).toNanos());
        coordinator.reconcileAssignment();

        assertThat(store.get().orElseThrow().getTransferPlan()).isPresent();

        kubernetesClient.pods().inNamespace(identity.getNamespace()).withName("replica-2").delete();
        coordinator.reconcileAssignment();

        assertThat(store.get().orElseThrow().getTransferPlan()).isEmpty();
        assertThat(store.get().orElseThrow().getAssignment().getShardOwners().values())
                .containsOnly("replica-1");
    }

    @Test
    void testCommittedTargetLossRecoversAllShards() {
        membership.heartbeat();
        coordinator.reconcileAssignment();
        var replica2Executor = Executors.newSingleThreadScheduledExecutor();
        var replica2 =
                membership(
                        new ReplicaIdentity(
                                identity.getOperatorName(), identity.getNamespace(), "replica-2"),
                        replica2Executor,
                        Clock.fixed(Instant.parse("2026-07-10T12:00:00Z"), ZoneOffset.UTC));
        try {
            replica2.heartbeat();
            coordinator.reconcileAssignment();
            var prepared = store.get().orElseThrow();
            membership.publishDrainedGeneration(
                    prepared.getTransferPlan().orElseThrow().getGeneration());
            membership.heartbeat();
            coordinator.reconcileAssignment();
            assertThat(store.get().orElseThrow().getAssignment().shardsOwnedBy("replica-2"))
                    .isNotEmpty();

            replica2.close();
            coordinator.reconcileAssignment();
            assertThat(store.get().orElseThrow().getTransferPlan()).isPresent();
            coordinator.reconcileAssignment();
            coordinatorNanos.addAndGet(Duration.ofSeconds(30).toNanos());
            coordinator.reconcileAssignment();

            assertThat(store.get().orElseThrow().getAssignment().getShardOwners().values())
                    .containsOnly("replica-1");
        } finally {
            replica2.close();
            replica2Executor.shutdownNow();
        }
    }

    @Test
    void testUnsupportedProtocolDefersTransfer() {
        membership.heartbeat();
        coordinator.reconcileAssignment();
        var replica2Executor = Executors.newSingleThreadScheduledExecutor();
        var replica2 =
                membership(
                        new ReplicaIdentity(
                                identity.getOperatorName(), identity.getNamespace(), "replica-2"),
                        replica2Executor,
                        Clock.fixed(Instant.parse("2026-07-10T12:00:00Z"), ZoneOffset.UTC));
        try {
            replica2.heartbeat();
            kubernetesClient
                    .leases()
                    .inNamespace(identity.getNamespace())
                    .withName(identity.membershipLeaseName())
                    .edit(
                            lease ->
                                    new io.fabric8.kubernetes.api.model.coordination.v1
                                                    .LeaseBuilder(lease)
                                            .editMetadata()
                                            .addToAnnotations(
                                                    KubernetesReplicaMembership
                                                            .ANNOTATION_PROTOCOL_VERSION,
                                                    "0")
                                            .endMetadata()
                                            .build());

            coordinator.reconcileAssignment();

            var unchanged = store.get().orElseThrow();
            assertThat(unchanged.getAssignment().getGeneration()).isEqualTo(1);
            assertThat(unchanged.getTransferPlan()).isEmpty();
        } finally {
            replica2.close();
            replica2Executor.shutdownNow();
        }
    }

    @Test
    void testMalformedLiveReplicaDefersTransfer() {
        membership.heartbeat();
        store.create(
                new ShardAssignment(
                        1,
                        4,
                        java.util.Map.of(
                                0, "replica-1", 1, "replica-2", 2, "replica-1", 3, "replica-2")));
        kubernetesClient
                .leases()
                .inNamespace(identity.getNamespace())
                .resource(
                        new io.fabric8.kubernetes.api.model.coordination.v1.LeaseBuilder()
                                .withNewMetadata()
                                .withName("member-replica-2")
                                .withNamespace(identity.getNamespace())
                                .addToLabels(
                                        KubernetesReplicaMembership.LABEL_OPERATOR_NAME,
                                        identity.getOperatorName())
                                .addToLabels(
                                        KubernetesReplicaMembership.LABEL_COMPONENT,
                                        KubernetesReplicaMembership.LABEL_COMPONENT_VALUE)
                                .addToAnnotations(
                                        KubernetesReplicaMembership.ANNOTATION_STATE, "UNKNOWN")
                                .endMetadata()
                                .withNewSpec()
                                .withHolderIdentity("replica-2")
                                .withRenewTime(
                                        ZonedDateTime.ofInstant(
                                                Instant.parse("2026-07-10T12:00:00Z"),
                                                ZoneOffset.UTC))
                                .withLeaseDurationSeconds(30)
                                .endSpec()
                                .build())
                .create();

        coordinator.reconcileAssignment();

        assertThat(store.get().orElseThrow().getTransferPlan()).isEmpty();
        assertThat(store.get().orElseThrow().getAssignment().getGeneration()).isEqualTo(1);
    }

    @Test
    void testCoordinatorReapsExpiredMembershipLeases() {
        membership.heartbeat();
        kubernetesClient
                .leases()
                .inNamespace(identity.getNamespace())
                .resource(
                        new io.fabric8.kubernetes.api.model.coordination.v1.LeaseBuilder()
                                .withNewMetadata()
                                .withName("member-replica-2")
                                .withNamespace(identity.getNamespace())
                                .addToLabels(
                                        KubernetesReplicaMembership.LABEL_OPERATOR_NAME,
                                        identity.getOperatorName())
                                .addToLabels(
                                        KubernetesReplicaMembership.LABEL_COMPONENT,
                                        KubernetesReplicaMembership.LABEL_COMPONENT_VALUE)
                                .addToAnnotations(
                                        KubernetesReplicaMembership.ANNOTATION_STATE, "READY")
                                .endMetadata()
                                .withNewSpec()
                                .withHolderIdentity("replica-2")
                                .withRenewTime(
                                        ZonedDateTime.ofInstant(
                                                Instant.parse("2026-07-10T11:59:00Z"),
                                                ZoneOffset.UTC))
                                .withLeaseDurationSeconds(30)
                                .endSpec()
                                .build())
                .create();

        coordinator.reconcileAssignment();

        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName("member-replica-2")
                                .get())
                .isNull();
    }

    @Test
    void testDefersLogicalShardCountChange() {
        membership.heartbeat();
        store.create(
                new ShardAssignmentPlanner()
                        .initialAssignment(1, 2, java.util.List.of("replica-1")));

        coordinator.reconcileAssignment();

        assertThat(store.get().orElseThrow().getAssignment().getLogicalShardCount()).isEqualTo(2);
        assertThat(store.get().orElseThrow().getAssignment().getGeneration()).isEqualTo(1);
    }

    @Test
    void testDoesNotRecreateAssignmentAfterObservedDeletion() {
        membership.heartbeat();
        coordinator.reconcileAssignment();
        kubernetesClient
                .configMaps()
                .inNamespace(identity.getNamespace())
                .withName(identity.assignmentConfigMapName())
                .delete();

        coordinator.reconcileAssignment();

        assertThat(store.get()).isEmpty();
    }

    @Test
    void testFollowerObservationPreventsRecreationAfterLeadershipChange() {
        membership.heartbeat();
        coordinator.reconcileAssignment();
        assertThat(store.isAssignmentInitialized()).isTrue();
        var followerStore = new KubernetesShardAssignmentStore(kubernetesClient, identity);
        var informer = followerStore.watch(ignored -> {});
        var followerCoordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        configuration(4, Duration.ofSeconds(10)),
                        membership,
                        followerStore,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false);
        try {
            await().atMost(Duration.ofSeconds(5))
                    .untilAsserted(
                            () ->
                                    assertThat(followerStore.wasAssignmentPreviouslyObserved())
                                            .isTrue());
            kubernetesClient
                    .configMaps()
                    .inNamespace(identity.getNamespace())
                    .withName(identity.assignmentConfigMapName())
                    .delete();

            followerCoordinator.reconcileAssignment();

            assertThat(followerStore.get()).isEmpty();
            assertThat(followerStore.isAssignmentInitialized()).isTrue();

            var replacementStore = new KubernetesShardAssignmentStore(kubernetesClient, identity);
            var replacementCoordinator =
                    new ShardCoordinator(
                            kubernetesClient,
                            identity,
                            configuration(4, Duration.ofSeconds(10)),
                            membership,
                            replacementStore,
                            new ShardAssignmentPlanner(),
                            coordinatorExecutor,
                            false);
            try {
                replacementCoordinator.reconcileAssignment();
                assertThat(replacementStore.get()).isEmpty();
            } finally {
                replacementCoordinator.close();
            }
        } finally {
            informer.close();
            followerCoordinator.close();
        }
    }

    @Test
    void testCreatesFabric8LeaseLockConfiguration() {
        var leaderElectionConfig = coordinator.createLeaderElectionConfig();

        assertThat(leaderElectionConfig.getLock()).isInstanceOf(LeaseLock.class);
        assertThat(leaderElectionConfig.getLock().identity()).isEqualTo("replica-1");
        assertThat(leaderElectionConfig.getLock().describe())
                .contains(identity.getNamespace(), identity.coordinatorLeaseName());
        assertThat(leaderElectionConfig.getLeaseDuration())
                .isGreaterThan(leaderElectionConfig.getRenewDeadline());
        assertThat(leaderElectionConfig.getRenewDeadline())
                .isGreaterThan(leaderElectionConfig.getRetryPeriod());
    }

    @Test
    void testLeaderElectionStartsAssignmentCoordination() {
        membership.heartbeat();
        coordinator.close();
        coordinatorExecutor.shutdownNow();
        coordinatorExecutor = Executors.newSingleThreadScheduledExecutor();
        coordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        configuration(4, Duration.ofMillis(50)),
                        membership,
                        store,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false);

        coordinator.start();

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(
                        () -> {
                            assertThat(coordinator.isLeading()).isTrue();
                            assertThat(store.get()).isPresent();
                            assertThat(
                                            kubernetesClient
                                                    .leases()
                                                    .inNamespace(identity.getNamespace())
                                                    .withName(identity.coordinatorLeaseName())
                                                    .get())
                                    .isNotNull();
                        });
    }

    @Test
    void testLeaderElectionRestartsAfterLeadershipLoss() {
        membership.heartbeat();
        coordinator.close();
        coordinatorExecutor.shutdownNow();
        coordinatorExecutor = Executors.newSingleThreadScheduledExecutor();
        coordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        new ReconciliationShardingConfiguration(
                                4, Duration.ofSeconds(3), Duration.ofMillis(50)),
                        membership,
                        store,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false);
        coordinator.start();

        var leaseResource =
                kubernetesClient
                        .leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.coordinatorLeaseName());
        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(coordinator.isLeading()).isTrue());

        leaseResource.edit(
                lease ->
                        new io.fabric8.kubernetes.api.model.coordination.v1.LeaseBuilder(lease)
                                .editSpec()
                                .withHolderIdentity("replica-2")
                                .withRenewTime(ZonedDateTime.now(ZoneOffset.UTC))
                                .endSpec()
                                .build());
        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(coordinator.isLeading()).isFalse());

        leaseResource.delete();

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(coordinator.isLeading()).isTrue());
    }

    @Test
    void testLateLeadershipCallbackIsIgnoredAfterClose() {
        coordinator.close();

        coordinator.onStartLeading();

        assertThat(coordinator.isLeading()).isFalse();
    }

    @Test
    void testLeadershipEpochPreventsStaleCycleFromCreatingAssignment() throws Exception {
        membership.heartbeat();
        var blockingStore = new BlockingAssignmentStore(kubernetesClient, identity);
        coordinator.close();
        coordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        configuration(4, Duration.ofSeconds(10)),
                        membership,
                        blockingStore,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false,
                        coordinatorNanos::get);

        coordinator.onStartLeading();
        assertThat(blockingStore.getStarted.await(5, TimeUnit.SECONDS)).isTrue();

        coordinator.onStopLeading();
        blockingStore.allowGet.countDown();

        assertThat(blockingStore.getCompleted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(
                        kubernetesClient
                                .configMaps()
                                .inNamespace(identity.getNamespace())
                                .withName(identity.assignmentConfigMapName())
                                .get())
                .isNull();
    }

    @Test
    void testNewLeadershipEpochCanProceedAfterStaleCycleFinishes() throws Exception {
        membership.heartbeat();
        var blockingStore = new BlockingAssignmentStore(kubernetesClient, identity);
        coordinator.close();
        coordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        configuration(4, Duration.ofSeconds(10)),
                        membership,
                        blockingStore,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false,
                        coordinatorNanos::get);

        coordinator.onStartLeading();
        assertThat(blockingStore.getStarted.await(5, TimeUnit.SECONDS)).isTrue();
        coordinator.onStopLeading();
        coordinator.onStartLeading();
        blockingStore.allowGet.countDown();

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(
                        () -> {
                            assertThat(store.get()).isPresent();
                            assertThat(store.get().orElseThrow().getAssignment().getGeneration())
                                    .isEqualTo(1);
                        });
    }

    private KubernetesReplicaMembership membership(
            ReplicaIdentity replicaIdentity, ScheduledExecutorService executor, Clock clock) {
        return new KubernetesReplicaMembership(
                kubernetesClient, replicaIdentity, Duration.ofSeconds(30), clock, executor, false);
    }

    private ReconciliationShardingConfiguration configuration(
            int logicalShards, Duration rebalanceInterval) {
        return new ReconciliationShardingConfiguration(
                logicalShards, Duration.ofSeconds(30), rebalanceInterval);
    }

    private static class BlockingAssignmentStore extends KubernetesShardAssignmentStore {

        private final CountDownLatch getStarted = new CountDownLatch(1);
        private final CountDownLatch allowGet = new CountDownLatch(1);
        private final CountDownLatch getCompleted = new CountDownLatch(1);
        private boolean blockNextGet = true;

        private BlockingAssignmentStore(
                KubernetesClient kubernetesClient, ReplicaIdentity identity) {
            super(kubernetesClient, identity);
        }

        @Override
        public Optional<StoredAssignment> get() {
            if (blockNextGet) {
                blockNextGet = false;
                getStarted.countDown();
                try {
                    if (!allowGet.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to unblock assignment read.");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(
                            "Interrupted while waiting to unblock assignment read.", interrupted);
                } finally {
                    getCompleted.countDown();
                }
            }
            return super.get();
        }
    }
}
