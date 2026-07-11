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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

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
        coordinator =
                new ShardCoordinator(
                        kubernetesClient,
                        identity,
                        configuration(4, Duration.ofSeconds(10)),
                        membership,
                        store,
                        new ShardAssignmentPlanner(),
                        coordinatorExecutor,
                        false);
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

            var balanced = store.get().orElseThrow().getAssignment();
            assertThat(balanced.getGeneration()).isEqualTo(2);
            assertThat(balanced.shardsOwnedBy("replica-1")).hasSize(2);
            assertThat(balanced.shardsOwnedBy("replica-2")).hasSize(2);

            coordinator.reconcileAssignment();
            assertThat(store.get().orElseThrow().getAssignment().getGeneration()).isEqualTo(2);

            replica2.markDraining();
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
}
