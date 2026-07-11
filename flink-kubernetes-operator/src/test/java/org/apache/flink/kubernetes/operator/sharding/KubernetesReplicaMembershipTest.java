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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KubernetesReplicaMembership}. */
@EnableKubernetesMockClient(crud = true)
class KubernetesReplicaMembershipTest {

    private static final Instant NOW = Instant.parse("2026-07-10T12:00:00Z");

    KubernetesClient kubernetesClient;

    private ScheduledExecutorService executor;
    private KubernetesReplicaMembership membership;
    private ReplicaIdentity identity;

    @BeforeEach
    void setup() {
        executor = Executors.newSingleThreadScheduledExecutor();
        identity = new ReplicaIdentity("flink-operator", "operators", "replica-1");
        membership =
                new KubernetesReplicaMembership(
                        kubernetesClient,
                        identity,
                        Duration.ofMillis(1500),
                        Clock.fixed(NOW, ZoneOffset.UTC),
                        executor,
                        false);
    }

    @AfterEach
    void cleanup() {
        membership.close();
        executor.shutdownNow();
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
                        KubernetesReplicaMembership.ReplicaState.READY.name());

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
                        KubernetesReplicaMembership.ReplicaState.DRAINING.name());
    }

    @Test
    void testDiscoversOnlyUnexpiredWellFormedReplicas() {
        membership.heartbeat();
        createLease("replica-2", NOW.minusSeconds(31), 30, "READY");
        createLease("replica-3", NOW, 30, "UNKNOWN");
        createLease("replica-4", NOW, 30, null);

        assertThat(membership.getActiveReplicas())
                .containsExactly(
                        java.util.Map.entry(
                                "replica-1", KubernetesReplicaMembership.ReplicaState.READY));
        assertThat(
                        kubernetesClient
                                .leases()
                                .inNamespace(identity.getNamespace())
                                .withName("member-replica-2")
                                .get())
                .isNull();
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

        assertThat(resource.get()).isNull();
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
}
