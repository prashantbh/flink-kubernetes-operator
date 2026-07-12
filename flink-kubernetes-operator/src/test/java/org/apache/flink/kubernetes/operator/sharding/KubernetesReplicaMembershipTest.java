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

import io.fabric8.kubernetes.api.model.coordination.v1.LeaseBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Tests for {@link KubernetesReplicaMembership}. */
@EnableKubernetesMockClient(crud = true)
class KubernetesReplicaMembershipTest {

    private static final Instant NOW = Instant.parse("2026-07-10T12:00:00Z");

    KubernetesClient kubernetesClient;

    private ScheduledExecutorService executor;
    private ScheduledExecutorService watchdogExecutor;
    private KubernetesReplicaMembership membership;
    private ReplicaIdentity identity;

    @BeforeEach
    void setup() {
        executor = Executors.newSingleThreadScheduledExecutor();
        watchdogExecutor = Executors.newSingleThreadScheduledExecutor();
        identity = new ReplicaIdentity("flink-operator", "operators", "replica-1");
        membership = membership(Duration.ofMillis(1500), Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void cleanup() {
        membership.close();
        executor.shutdownNow();
        watchdogExecutor.shutdownNow();
    }

    @Test
    void testHeartbeatCreatesAndUpdatesLease() {
        membership.heartbeat();

        var lease =
                kubernetesClient
                        .leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.membershipLeaseName())
                        .get();
        assertThat(lease.getSpec().getHolderIdentity()).isEqualTo("replica-1");
        assertThat(lease.getSpec().getLeaseDurationSeconds()).isEqualTo(2);
        assertThat(lease.getSpec().getRenewTime().toInstant()).isEqualTo(NOW);
        assertThat(lease.getMetadata().getAnnotations())
                .containsEntry(
                        KubernetesReplicaMembership.ANNOTATION_STATE,
                        KubernetesReplicaMembership.ReplicaState.READY.name())
                .containsEntry(
                        KubernetesReplicaMembership.ANNOTATION_PROTOCOL_VERSION,
                        String.valueOf(KubernetesReplicaMembership.PROTOCOL_VERSION))
                .containsEntry(KubernetesReplicaMembership.ANNOTATION_DRAINED_GENERATION, "0");

        membership.publishDrainedGeneration(7);
        membership.markDraining();
        membership.heartbeat();

        lease =
                kubernetesClient
                        .leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.membershipLeaseName())
                        .get();
        assertThat(lease.getMetadata().getAnnotations())
                .containsEntry(
                        KubernetesReplicaMembership.ANNOTATION_STATE,
                        KubernetesReplicaMembership.ReplicaState.DRAINING.name())
                .containsEntry(KubernetesReplicaMembership.ANNOTATION_DRAINED_GENERATION, "7");
    }

    @Test
    void testDiscoversProtocolAndDrainedGeneration() {
        membership.heartbeat();

        assertThat(membership.getActiveReplicaStatuses().get("replica-1"))
                .isEqualTo(
                        new KubernetesReplicaMembership.ReplicaStatus(
                                KubernetesReplicaMembership.ReplicaState.READY,
                                KubernetesReplicaMembership.PROTOCOL_VERSION,
                                0));
    }

    @Test
    void testReportsLeaseLossOnlyAfterLocalLeaseExpiry() {
        var mutableClock = new MutableClock(NOW);
        var lossCount = new AtomicInteger();
        membership.close();
        membership = membership(Duration.ofSeconds(3), mutableClock);
        membership.setLeaseLostListener(lossCount::incrementAndGet);
        membership.heartbeat();

        mutableClock.set(NOW.plusSeconds(2));
        membership.reportLeaseLossIfExpired();
        assertThat(lossCount).hasValue(0);

        mutableClock.set(NOW.plusSeconds(3));
        membership.reportLeaseLossIfExpired();
        membership.reportLeaseLossIfExpired();
        assertThat(lossCount).hasValue(1);
    }

    @Test
    void testDelayedHeartbeatCannotRenewAfterLeaseContinuityIsLost() {
        var mutableClock = new MutableClock(NOW);
        var lossCount = new AtomicInteger();
        membership.close();
        membership = membership(Duration.ofSeconds(3), mutableClock);
        membership.setLeaseLostListener(lossCount::incrementAndGet);
        membership.heartbeat();

        mutableClock.set(NOW.plusSeconds(3));
        membership.heartbeat();
        mutableClock.set(NOW.plusSeconds(4));
        membership.heartbeat();

        var lease =
                kubernetesClient
                        .leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.membershipLeaseName())
                        .get();
        assertThat(lossCount).hasValue(1);
        assertThat(lease.getSpec().getRenewTime().toInstant()).isEqualTo(NOW);
    }

    @Test
    void testSlowSuccessfulRenewalUsesPersistedRenewTimeForContinuity() {
        var mutableClock = new MutableClock(NOW.plusSeconds(4));
        var lossCount = new AtomicInteger();
        membership.close();
        membership = membership(Duration.ofSeconds(3), mutableClock);
        membership.setLeaseLostListener(lossCount::incrementAndGet);
        var persisted =
                new LeaseBuilder()
                        .withNewMetadata()
                        .withName(identity.membershipLeaseName())
                        .withNamespace(identity.getNamespace())
                        .withResourceVersion("1")
                        .endMetadata()
                        .withNewSpec()
                        .withRenewTime(ZonedDateTime.ofInstant(NOW, ZoneOffset.UTC))
                        .endSpec()
                        .build();

        var leaseLoss = membership.recordSuccessfulHeartbeat(persisted);
        assertThat(leaseLoss).isNotNull();
        leaseLoss.run();

        assertThat(lossCount).hasValue(1);
    }

    @Test
    void testWatchdogUsesRemainingPersistedLeaseLifetime() {
        var mutableClock = new MutableClock(NOW.plusMillis(2900));
        var lossCount = new AtomicInteger();
        membership.close();
        membership = membership(Duration.ofSeconds(3), mutableClock);
        membership.setLeaseLostListener(lossCount::incrementAndGet);
        membership.recordSuccessfulHeartbeat(persistedMembershipLease(NOW));
        membership.scheduleExpiryWatchdog();

        mutableClock.set(NOW.plusSeconds(3));

        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> assertThat(lossCount).hasValue(1));
    }

    @Test
    void testWatchdogRunsWhileHeartbeatExecutorIsBlocked() throws InterruptedException {
        var mutableClock = new MutableClock(NOW.plusMillis(2900));
        var lossCount = new AtomicInteger();
        var heartbeatBlocked = new CountDownLatch(1);
        var releaseHeartbeat = new CountDownLatch(1);
        membership.close();
        membership = membership(Duration.ofSeconds(3), mutableClock);
        membership.setLeaseLostListener(lossCount::incrementAndGet);
        executor.execute(
                () -> {
                    heartbeatBlocked.countDown();
                    try {
                        releaseHeartbeat.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
        assertThat(heartbeatBlocked.await(5, TimeUnit.SECONDS)).isTrue();
        membership.recordSuccessfulHeartbeat(persistedMembershipLease(NOW));
        membership.scheduleExpiryWatchdog();

        mutableClock.set(NOW.plusSeconds(3));

        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> assertThat(lossCount).hasValue(1));
        releaseHeartbeat.countDown();
    }

    @Test
    void testExpiredPersistedHeartbeatIsDeletedAfterTerminalFencing() {
        var mutableClock = new MutableClock(NOW.plusSeconds(3));
        var lossCount = new AtomicInteger();
        membership.close();
        membership = membership(Duration.ofSeconds(3), mutableClock);
        membership.setLeaseLostListener(lossCount::incrementAndGet);
        var persisted = persistedMembershipLease(NOW);

        var leaseLoss = membership.processPersistedHeartbeat(persisted);
        leaseLoss.run();

        assertThat(lossCount).hasValue(1);
        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName(identity.membershipLeaseName())
                                .get())
                .isNull();
    }

    @Test
    void testJoiningReplicaWaitsForUnversionedReplicasToLeave() {
        createLease("replica-2", NOW, 30, "READY");

        membership.start();

        var resource =
                kubernetesClient
                        .leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.membershipLeaseName());
        assertThat(resource.get().getMetadata().getAnnotations())
                .containsEntry(
                        KubernetesReplicaMembership.ANNOTATION_STATE,
                        KubernetesReplicaMembership.ReplicaState.JOINING.name());

        kubernetesClient
                .leases()
                .inNamespace(identity.getNamespace())
                .withName("member-replica-2")
                .delete();
        membership.heartbeatSafely();

        assertThat(resource.get().getMetadata().getAnnotations())
                .containsEntry(
                        KubernetesReplicaMembership.ANNOTATION_STATE,
                        KubernetesReplicaMembership.ReplicaState.READY.name());
    }

    @Test
    void testDiscoveryIsSideEffectFreeAndMarksMalformedLiveReplicasIncompatible() {
        membership.heartbeat();
        createLease("replica-2", NOW.minusSeconds(31), 30, "READY");
        createLease("replica-3", NOW, 30, "UNKNOWN");
        createLease("replica-4", NOW, 30, null);
        createLease("replica-5", NOW, 30, "READY");

        assertThat(membership.getActiveReplicas())
                .containsExactly(
                        java.util.Map.entry(
                                "replica-1", KubernetesReplicaMembership.ReplicaState.READY),
                        java.util.Map.entry(
                                "replica-3", KubernetesReplicaMembership.ReplicaState.INCOMPATIBLE),
                        java.util.Map.entry(
                                "replica-4", KubernetesReplicaMembership.ReplicaState.INCOMPATIBLE),
                        java.util.Map.entry(
                                "replica-5",
                                KubernetesReplicaMembership.ReplicaState.INCOMPATIBLE));
        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName("member-replica-2")
                                .get())
                .isNotNull();
    }

    @Test
    void testExplicitReaperDeletesOnlyExpiredLeases() {
        createLease("replica-2", NOW.minusSeconds(31), 30, "READY");
        createLease("replica-3", NOW, 30, "UNKNOWN");

        membership.reapExpiredReplicaLeases();

        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName("member-replica-2")
                                .get())
                .isNull();
        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName("member-replica-3")
                                .get())
                .isNotNull();
    }

    @Test
    void testStartHeartbeatsAndCannotBeRepeated() {
        membership.start();

        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName(identity.membershipLeaseName())
                                .get())
                .isNotNull();
        assertThatThrownBy(membership::start).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testCloseDeletesLeaseAndFencesFurtherHeartbeats() {
        membership.heartbeat();
        var resource =
                kubernetesClient
                        .leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.membershipLeaseName());
        membership.close();
        membership.heartbeat();

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(resource.get()).isNull());
        assertThatThrownBy(membership::start).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testRejectsInvalidLeaseDuration() {
        assertThatThrownBy(
                        () ->
                                new KubernetesReplicaMembership(
                                        kubernetesClient,
                                        identity,
                                        Duration.ZERO,
                                        Clock.systemUTC(),
                                        executor,
                                        false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private void createLease(
            String replicaId, Instant renewTime, int leaseDurationSeconds, String state) {
        createLease(replicaId, renewTime, leaseDurationSeconds, state, null);
    }

    private void createLease(
            String replicaId,
            Instant renewTime,
            int leaseDurationSeconds,
            String state,
            Integer protocolVersion) {
        var metadata =
                new io.fabric8.kubernetes.api.model.ObjectMetaBuilder()
                        .withName("member-" + replicaId)
                        .withNamespace(identity.getNamespace())
                        .addToLabels(
                                KubernetesReplicaMembership.LABEL_OPERATOR_NAME,
                                identity.getOperatorName())
                        .addToLabels(
                                KubernetesReplicaMembership.LABEL_COMPONENT,
                                KubernetesReplicaMembership.LABEL_COMPONENT_VALUE);
        if (state != null) {
            metadata.addToAnnotations(KubernetesReplicaMembership.ANNOTATION_STATE, state);
        }
        if (protocolVersion != null) {
            metadata.addToAnnotations(
                    KubernetesReplicaMembership.ANNOTATION_PROTOCOL_VERSION,
                    String.valueOf(protocolVersion));
        }

        kubernetesClient
                .leases()
                .inNamespace(identity.getNamespace())
                .resource(
                        new LeaseBuilder()
                                .withMetadata(metadata.build())
                                .withNewSpec()
                                .withHolderIdentity(replicaId)
                                .withRenewTime(ZonedDateTime.ofInstant(renewTime, ZoneOffset.UTC))
                                .withLeaseDurationSeconds(leaseDurationSeconds)
                                .endSpec()
                                .build())
                .create();
    }

    private io.fabric8.kubernetes.api.model.coordination.v1.Lease persistedMembershipLease(
            Instant renewTime) {
        return kubernetesClient
                .leases()
                .inNamespace(identity.getNamespace())
                .resource(
                        new LeaseBuilder()
                                .withNewMetadata()
                                .withName(identity.membershipLeaseName())
                                .withNamespace(identity.getNamespace())
                                .endMetadata()
                                .withNewSpec()
                                .withHolderIdentity(identity.getReplicaId())
                                .withRenewTime(ZonedDateTime.ofInstant(renewTime, ZoneOffset.UTC))
                                .withLeaseDurationSeconds(3)
                                .endSpec()
                                .build())
                .create();
    }

    private KubernetesReplicaMembership membership(Duration leaseDuration, Clock clock) {
        return new KubernetesReplicaMembership(
                kubernetesClient,
                identity,
                leaseDuration,
                clock,
                executor,
                watchdogExecutor,
                false);
    }

    private static class MutableClock extends Clock {

        private Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        private void set(Instant instant) {
            this.instant = instant;
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
