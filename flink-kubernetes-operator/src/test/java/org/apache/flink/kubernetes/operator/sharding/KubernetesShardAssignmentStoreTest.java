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
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KubernetesShardAssignmentStore}. */
@EnableKubernetesMockClient(crud = true)
class KubernetesShardAssignmentStoreTest {

    KubernetesClient kubernetesClient;

    private ReplicaIdentity identity;
    private KubernetesShardAssignmentStore store;
    private ShardAssignmentPlanner planner;

    @BeforeEach
    void setup() {
        identity = new ReplicaIdentity("flink-operator", "operators", "replica-1");
        store = new KubernetesShardAssignmentStore(kubernetesClient, identity);
        planner = new ShardAssignmentPlanner();
    }

    @Test
    void testCreateReadAndUpdate() {
        assertThat(store.get()).isEmpty();

        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        var created = store.create(initial);
        assertThat(created.getAssignment()).isEqualTo(initial);
        assertThat(created.getResourceVersion()).isNotBlank();
        assertThat(store.get()).contains(created);

        var updatedAssignment =
                planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2"));
        var updated = store.update(created, updatedAssignment);
        assertThat(updated.getAssignment()).isEqualTo(updatedAssignment);
        assertThat(updated.getResourceVersion()).isNotEqualTo(created.getResourceVersion());
    }

    @Test
    void testOptimisticUpdateRejectsStaleResourceVersion() {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        var created = store.create(initial);
        store.update(
                created,
                planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2")));

        assertThatThrownBy(
                        () ->
                                store.update(
                                        created,
                                        planner.rebalance(
                                                initial,
                                                3,
                                                java.util.List.of("replica-1", "replica-3"))))
                .isInstanceOf(KubernetesClientException.class);
    }

    @Test
    void testRejectsNonIncreasingGeneration() {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        var created = store.create(initial);

        assertThatThrownBy(() -> store.update(created, initial))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("monotonically");
    }

    @Test
    void testUpdatePreservesConfigMapMetadataAndOtherData() {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        store.create(initial);
        var configMapResource =
                kubernetesClient
                        .configMaps()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.assignmentConfigMapName());
        var externallyUpdated =
                new io.fabric8.kubernetes.api.model.ConfigMapBuilder(configMapResource.get())
                        .editMetadata()
                        .addToAnnotations("external", "value")
                        .endMetadata()
                        .addToData("external", "value")
                        .build();
        kubernetesClient.resource(externallyUpdated).lockResourceVersion().update();
        var current = store.get().orElseThrow();

        store.update(
                current,
                planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2")));

        var persisted = configMapResource.get();
        assertThat(persisted.getMetadata().getAnnotations()).containsEntry("external", "value");
        assertThat(persisted.getData()).containsEntry("external", "value");
    }

    @Test
    void testWatchReceivesCurrentUpdatesAndDeletion() throws Exception {
        var events = new LinkedBlockingQueue<Optional<ShardAssignment>>();
        try (var ignored = store.watch(events::add)) {
            assertThat(events.poll(5, TimeUnit.SECONDS)).isEmpty();

            var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
            var created = store.create(initial);
            assertThat(events.poll(5, TimeUnit.SECONDS)).contains(initial);

            var updatedAssignment =
                    planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2"));
            store.update(created, updatedAssignment);
            assertThat(events.poll(5, TimeUnit.SECONDS)).contains(updatedAssignment);

            kubernetesClient
                    .configMaps()
                    .inNamespace(identity.getNamespace())
                    .withName(identity.assignmentConfigMapName())
                    .delete();
            assertThat(events.poll(5, TimeUnit.SECONDS)).isEmpty();
        }
    }
}
