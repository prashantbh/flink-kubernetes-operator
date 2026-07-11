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
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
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
        assertThat(created.getConfigMap().getData())
                .containsEntry(
                        KubernetesShardAssignmentStore.FORMAT_VERSION_DATA_KEY,
                        String.valueOf(KubernetesShardAssignmentStore.CURRENT_FORMAT_VERSION));
        assertThat(store.get()).contains(created);

        var updatedAssignment =
                planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2"));
        var updated = store.update(created, updatedAssignment);
        assertThat(updated.getAssignment()).isEqualTo(updatedAssignment);
        assertThat(updated.getResourceVersion()).isNotEqualTo(created.getResourceVersion());
    }

    @Test
    void testResumesInterruptedInitialization() throws Exception {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        kubernetesClient
                .configMaps()
                .inNamespace(identity.getNamespace())
                .resource(
                        new ConfigMapBuilder()
                                .withNewMetadata()
                                .withName(identity.assignmentInitializationConfigMapName())
                                .withNamespace(identity.getNamespace())
                                .endMetadata()
                                .withData(
                                        Map.of(
                                                KubernetesShardAssignmentStore
                                                        .FORMAT_VERSION_DATA_KEY,
                                                String.valueOf(
                                                        KubernetesShardAssignmentStore
                                                                .CURRENT_FORMAT_VERSION),
                                                KubernetesShardAssignmentStore
                                                        .INITIALIZATION_STATE_DATA_KEY,
                                                KubernetesShardAssignmentStore
                                                        .INITIALIZATION_PENDING,
                                                KubernetesShardAssignmentStore
                                                        .INITIALIZATION_ASSIGNMENT_DATA_KEY,
                                                new ObjectMapper().writeValueAsString(initial)))
                                .build())
                .create();

        var resumed = store.resumePendingInitialization();

        assertThat(resumed).isPresent();
        assertThat(resumed.orElseThrow().getAssignment()).isEqualTo(initial);
        assertThat(store.isAssignmentInitialized()).isTrue();
        assertThat(
                        kubernetesClient
                                .configMaps()
                                .inNamespace(identity.getNamespace())
                                .withName(identity.assignmentInitializationConfigMapName())
                                .get()
                                .getData())
                .containsEntry(
                        KubernetesShardAssignmentStore.FORMAT_VERSION_DATA_KEY,
                        String.valueOf(KubernetesShardAssignmentStore.CURRENT_FORMAT_VERSION))
                .containsEntry(
                        KubernetesShardAssignmentStore.INITIALIZATION_STATE_DATA_KEY,
                        KubernetesShardAssignmentStore.INITIALIZATION_COMPLETED)
                .doesNotContainKey(
                        KubernetesShardAssignmentStore.INITIALIZATION_ASSIGNMENT_DATA_KEY);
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
    void testRejectsMissingAssignmentFormatVersion() throws Exception {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        createAssignmentConfigMap(
                Map.of(
                        KubernetesShardAssignmentStore.ASSIGNMENT_DATA_KEY,
                        new ObjectMapper().writeValueAsString(initial)));

        assertThatThrownBy(store::get)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("<missing>");
    }

    @Test
    void testRejectsUnsupportedAssignmentFormatVersion() throws Exception {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        createAssignmentConfigMap(
                Map.of(
                        KubernetesShardAssignmentStore.FORMAT_VERSION_DATA_KEY,
                        "2",
                        KubernetesShardAssignmentStore.ASSIGNMENT_DATA_KEY,
                        new ObjectMapper().writeValueAsString(initial)));

        assertThatThrownBy(store::get)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("version: 2");
    }

    @Test
    void testRejectsUnversionedPendingInitialization() throws Exception {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        kubernetesClient
                .configMaps()
                .inNamespace(identity.getNamespace())
                .resource(
                        new ConfigMapBuilder()
                                .withNewMetadata()
                                .withName(identity.assignmentInitializationConfigMapName())
                                .withNamespace(identity.getNamespace())
                                .endMetadata()
                                .withData(
                                        Map.of(
                                                KubernetesShardAssignmentStore
                                                        .INITIALIZATION_STATE_DATA_KEY,
                                                KubernetesShardAssignmentStore
                                                        .INITIALIZATION_PENDING,
                                                KubernetesShardAssignmentStore
                                                        .INITIALIZATION_ASSIGNMENT_DATA_KEY,
                                                new ObjectMapper().writeValueAsString(initial)))
                                .build())
                .create();

        assertThatThrownBy(store::resumePendingInitialization)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("<missing>");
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
    void testPrepareAndResolveTransfer() {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        var created = store.create(initial);
        var target = planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2"));
        var transfer = new ShardTransferPlan(2, target.getShardOwners());

        var prepared = store.beginTransfer(created, transfer);

        assertThat(prepared.getAssignment()).isEqualTo(initial);
        assertThat(prepared.getTransferPlan()).contains(transfer);
        assertThatThrownBy(() -> store.update(prepared, target))
                .isInstanceOf(IllegalStateException.class);

        var committed = store.resolveTransfer(prepared, target);

        assertThat(committed.getAssignment()).isEqualTo(target);
        assertThat(committed.getTransferPlan()).isEmpty();
        assertThat(committed.getConfigMap().getData())
                .doesNotContainKey(KubernetesShardAssignmentStore.TRANSFER_DATA_KEY);
    }

    @Test
    void testAbortConsumesTransferGeneration() {
        var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
        var created = store.create(initial);
        var target = planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2"));
        var prepared =
                store.beginTransfer(created, new ShardTransferPlan(2, target.getShardOwners()));
        var aborted =
                new ShardAssignment(2, initial.getLogicalShardCount(), initial.getShardOwners());

        var resolved = store.resolveTransfer(prepared, aborted);

        assertThat(resolved.getAssignment()).isEqualTo(aborted);
        assertThat(resolved.getTransferPlan()).isEmpty();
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
        var events = new LinkedBlockingQueue<Optional<ShardAssignmentState>>();
        try (var ignored = store.watch(events::add)) {
            assertThat(events.poll(200, TimeUnit.MILLISECONDS)).isNull();

            var initial = planner.initialAssignment(1, 4, java.util.List.of("replica-1"));
            var created = store.create(initial);
            assertThat(events.poll(5, TimeUnit.SECONDS))
                    .contains(ShardAssignmentState.stable(initial));

            var updatedAssignment =
                    planner.rebalance(initial, 2, java.util.List.of("replica-1", "replica-2"));
            store.update(created, updatedAssignment);
            assertThat(events.poll(5, TimeUnit.SECONDS))
                    .contains(ShardAssignmentState.stable(updatedAssignment));

            kubernetesClient
                    .configMaps()
                    .inNamespace(identity.getNamespace())
                    .withName(identity.assignmentConfigMapName())
                    .delete();
            assertThat(events.poll(5, TimeUnit.SECONDS)).isEmpty();
        }
    }

    private void createAssignmentConfigMap(Map<String, String> data) {
        kubernetesClient
                .configMaps()
                .inNamespace(identity.getNamespace())
                .resource(
                        new ConfigMapBuilder()
                                .withNewMetadata()
                                .withName(identity.assignmentConfigMapName())
                                .withNamespace(identity.getNamespace())
                                .endMetadata()
                                .withData(data)
                                .build())
                .create();
    }
}
