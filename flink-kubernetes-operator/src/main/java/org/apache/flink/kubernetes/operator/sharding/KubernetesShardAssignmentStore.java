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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.informers.ResourceEventHandler;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import lombok.Value;

import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

/** Persists the active logical shard assignment in one versioned Kubernetes ConfigMap. */
public class KubernetesShardAssignmentStore {

    static final String ASSIGNMENT_DATA_KEY = "assignment.json";
    static final String TRANSFER_DATA_KEY = "transfer.json";
    static final String FORMAT_VERSION_DATA_KEY = "format-version";
    static final String INITIALIZATION_STATE_DATA_KEY = "state";
    static final String INITIALIZATION_ASSIGNMENT_DATA_KEY = "initial-assignment.json";
    static final String INITIALIZATION_PENDING = "pending";
    static final String INITIALIZATION_COMPLETED = "completed";
    static final String LABEL_COMPONENT_VALUE = "reconciliation-shard-assignment";
    static final int CURRENT_FORMAT_VERSION = 1;

    private final KubernetesClient client;
    private final ReplicaIdentity identity;
    private final ObjectMapper objectMapper;
    private volatile boolean assignmentPreviouslyObserved;
    private volatile boolean assignmentInitializationRecorded;

    public KubernetesShardAssignmentStore(KubernetesClient client, ReplicaIdentity identity) {
        this(client, identity, new ObjectMapper());
    }

    KubernetesShardAssignmentStore(
            KubernetesClient client, ReplicaIdentity identity, ObjectMapper objectMapper) {
        this.client = client;
        this.identity = identity;
        this.objectMapper = objectMapper;
    }

    public Optional<StoredAssignment> get() {
        Optional<StoredAssignment> assignment =
                Optional.ofNullable(configMapResource().get()).map(this::deserialize);
        if (assignment.isPresent()) {
            recordObservedAssignmentInitialization();
            assignmentPreviouslyObserved = true;
        }
        return assignment;
    }

    public StoredAssignment create(ShardAssignment assignment) {
        ConfigMap initialization = prepareAssignmentInitialization(assignment);
        ConfigMap created;
        try {
            created = configMapResource().create(assignmentConfigMap(assignment));
        } catch (RuntimeException createFailure) {
            ConfigMap existing = configMapResource().get();
            if (existing == null || !deserialize(existing).getAssignment().equals(assignment)) {
                throw createFailure;
            }
            created = existing;
        }
        completeAssignmentInitialization(initialization);
        assignmentPreviouslyObserved = true;
        return deserialize(created);
    }

    public Optional<StoredAssignment> resumePendingInitialization() {
        ConfigMap initialization = assignmentInitializationResource().get();
        if (!isPendingInitialization(initialization)) {
            return Optional.empty();
        }
        return Optional.of(create(deserializePendingAssignment(initialization)));
    }

    boolean wasAssignmentPreviouslyObserved() {
        return assignmentPreviouslyObserved;
    }

    boolean isAssignmentInitialized() {
        if (!assignmentInitializationRecorded) {
            ConfigMap initialization = assignmentInitializationResource().get();
            assignmentInitializationRecorded =
                    initialization != null && !isPendingInitialization(initialization);
        }
        return assignmentInitializationRecorded;
    }

    private ConfigMap prepareAssignmentInitialization(ShardAssignment assignment) {
        ConfigMap existing = assignmentInitializationResource().get();
        if (existing != null) {
            if (isPendingInitialization(existing)
                    && deserializePendingAssignment(existing).equals(assignment)) {
                return existing;
            }
            throw new IllegalStateException(
                    "Shard assignment has already been initialized and cannot be recreated.");
        }
        try {
            return assignmentInitializationResource()
                    .create(initializationMarker(INITIALIZATION_PENDING, assignment));
        } catch (RuntimeException createFailure) {
            existing = assignmentInitializationResource().get();
            if (existing == null
                    || !isPendingInitialization(existing)
                    || !deserializePendingAssignment(existing).equals(assignment)) {
                throw createFailure;
            }
            return existing;
        }
    }

    private void recordObservedAssignmentInitialization() {
        if (isAssignmentInitialized()) {
            return;
        }
        ConfigMap existing = assignmentInitializationResource().get();
        if (existing != null) {
            completeAssignmentInitialization(existing);
            return;
        }
        try {
            assignmentInitializationResource()
                    .create(initializationMarker(INITIALIZATION_COMPLETED, null));
        } catch (RuntimeException createFailure) {
            existing = assignmentInitializationResource().get();
            if (existing == null) {
                throw createFailure;
            }
            completeAssignmentInitialization(existing);
            return;
        }
        assignmentInitializationRecorded = true;
    }

    private void completeAssignmentInitialization(ConfigMap initialization) {
        if (!isPendingInitialization(initialization)) {
            assignmentInitializationRecorded = true;
            return;
        }
        ConfigMap completed =
                new ConfigMapBuilder(initialization)
                        .editMetadata()
                        .withResourceVersion(initialization.getMetadata().getResourceVersion())
                        .endMetadata()
                        .addToData(INITIALIZATION_STATE_DATA_KEY, INITIALIZATION_COMPLETED)
                        .removeFromData(INITIALIZATION_ASSIGNMENT_DATA_KEY)
                        .build();
        try {
            client.resource(completed)
                    .lockResourceVersion(initialization.getMetadata().getResourceVersion())
                    .update();
        } catch (RuntimeException updateFailure) {
            ConfigMap current = assignmentInitializationResource().get();
            if (current == null || isPendingInitialization(current)) {
                throw updateFailure;
            }
        }
        assignmentInitializationRecorded = true;
    }

    private ConfigMap assignmentConfigMap(ShardAssignment assignment) {
        return new ConfigMapBuilder()
                .withNewMetadata()
                .withName(identity.assignmentConfigMapName())
                .withNamespace(identity.getNamespace())
                .addToLabels(
                        KubernetesReplicaMembership.LABEL_OPERATOR_NAME, identity.getOperatorName())
                .addToLabels(KubernetesReplicaMembership.LABEL_COMPONENT, LABEL_COMPONENT_VALUE)
                .endMetadata()
                .withData(
                        Map.of(
                                FORMAT_VERSION_DATA_KEY,
                                String.valueOf(CURRENT_FORMAT_VERSION),
                                ASSIGNMENT_DATA_KEY,
                                serialize(assignment)))
                .build();
    }

    private ConfigMap initializationMarker(String state, ShardAssignment assignment) {
        ConfigMapBuilder builder =
                new ConfigMapBuilder()
                        .withNewMetadata()
                        .withName(identity.assignmentInitializationConfigMapName())
                        .withNamespace(identity.getNamespace())
                        .addToLabels(
                                KubernetesReplicaMembership.LABEL_OPERATOR_NAME,
                                identity.getOperatorName())
                        .addToLabels(
                                KubernetesReplicaMembership.LABEL_COMPONENT, LABEL_COMPONENT_VALUE)
                        .endMetadata()
                        .addToData(FORMAT_VERSION_DATA_KEY, String.valueOf(CURRENT_FORMAT_VERSION))
                        .addToData(INITIALIZATION_STATE_DATA_KEY, state);
        if (assignment != null) {
            builder.addToData(INITIALIZATION_ASSIGNMENT_DATA_KEY, serialize(assignment));
        }
        return builder.build();
    }

    private boolean isPendingInitialization(ConfigMap initialization) {
        if (initialization == null) {
            return false;
        }
        validateFormatVersion(initialization);
        return INITIALIZATION_PENDING.equals(
                Optional.ofNullable(initialization.getData())
                        .map(data -> data.get(INITIALIZATION_STATE_DATA_KEY))
                        .orElse(null));
    }

    private ShardAssignment deserializePendingAssignment(ConfigMap initialization) {
        String serialized =
                Optional.ofNullable(initialization.getData())
                        .map(data -> data.get(INITIALIZATION_ASSIGNMENT_DATA_KEY))
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Pending shard assignment initialization has no assignment data."));
        try {
            return objectMapper.readValue(serialized, ShardAssignment.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Invalid pending shard assignment data.", e);
        }
    }

    public StoredAssignment update(StoredAssignment current, ShardAssignment nextAssignment) {
        if (current.getTransferPlan().isPresent()) {
            throw new IllegalStateException(
                    "Cannot directly update an assignment while a transfer is pending.");
        }
        if (nextAssignment.getGeneration() <= current.getAssignment().getGeneration()) {
            throw new IllegalArgumentException(
                    "Assignment generation must increase monotonically.");
        }

        ConfigMap updated =
                new ConfigMapBuilder(current.getConfigMap())
                        .editMetadata()
                        .withResourceVersion(current.getResourceVersion())
                        .endMetadata()
                        .addToData(ASSIGNMENT_DATA_KEY, serialize(nextAssignment))
                        .build();

        ConfigMap persisted =
                client.resource(updated).lockResourceVersion(current.getResourceVersion()).update();
        return deserialize(persisted);
    }

    public StoredAssignment beginTransfer(
            StoredAssignment current, ShardTransferPlan transferPlan) {
        if (current.getTransferPlan().isPresent()) {
            throw new IllegalStateException("A shard transfer is already pending.");
        }
        transferPlan.validateAgainst(current.getAssignment());

        ConfigMap updated =
                new ConfigMapBuilder(current.getConfigMap())
                        .editMetadata()
                        .withResourceVersion(current.getResourceVersion())
                        .endMetadata()
                        .addToData(TRANSFER_DATA_KEY, serialize(transferPlan))
                        .build();

        ConfigMap persisted =
                client.resource(updated).lockResourceVersion(current.getResourceVersion()).update();
        return deserialize(persisted);
    }

    public StoredAssignment resolveTransfer(
            StoredAssignment current, ShardAssignment resolvedAssignment) {
        ShardTransferPlan transferPlan =
                current.getTransferPlan()
                        .orElseThrow(
                                () -> new IllegalStateException("No shard transfer is pending."));
        if (resolvedAssignment.getGeneration() != transferPlan.getGeneration()) {
            throw new IllegalArgumentException(
                    "Resolved assignment must consume the pending transfer generation.");
        }
        if (!resolvedAssignment.getShardOwners().equals(current.getAssignment().getShardOwners())
                && !resolvedAssignment
                        .getShardOwners()
                        .equals(transferPlan.getTargetShardOwners())) {
            throw new IllegalArgumentException(
                    "Resolved assignment must either commit or abort the pending transfer.");
        }

        ConfigMap updated =
                new ConfigMapBuilder(current.getConfigMap())
                        .editMetadata()
                        .withResourceVersion(current.getResourceVersion())
                        .endMetadata()
                        .addToData(ASSIGNMENT_DATA_KEY, serialize(resolvedAssignment))
                        .removeFromData(TRANSFER_DATA_KEY)
                        .build();

        ConfigMap persisted =
                client.resource(updated).lockResourceVersion(current.getResourceVersion()).update();
        return deserialize(persisted);
    }

    /**
     * Delivers the current assignment and subsequent ConfigMap changes. Deletion is represented by
     * {@link Optional#empty()}.
     */
    public SharedIndexInformer<ConfigMap> watch(Consumer<Optional<ShardAssignmentState>> listener) {
        return configMapResource()
                .inform(
                        new ResourceEventHandler<>() {
                            private boolean assignmentObserved;

                            @Override
                            public void onNothing() {
                                if (assignmentObserved) {
                                    assignmentObserved = false;
                                    listener.accept(Optional.empty());
                                }
                            }

                            @Override
                            public void onAdd(ConfigMap resource) {
                                StoredAssignment assignment = deserialize(resource);
                                recordObservedAssignmentInitialization();
                                assignmentObserved = true;
                                assignmentPreviouslyObserved = true;
                                listener.accept(Optional.of(assignment.getState()));
                            }

                            @Override
                            public void onUpdate(ConfigMap oldResource, ConfigMap newResource) {
                                StoredAssignment assignment = deserialize(newResource);
                                recordObservedAssignmentInitialization();
                                assignmentObserved = true;
                                assignmentPreviouslyObserved = true;
                                listener.accept(Optional.of(assignment.getState()));
                            }

                            @Override
                            public void onDelete(
                                    ConfigMap resource, boolean deletedFinalStateUnknown) {
                                assignmentObserved = false;
                                listener.accept(Optional.empty());
                            }
                        });
    }

    private io.fabric8.kubernetes.client.dsl.Resource<ConfigMap> configMapResource() {
        return client.configMaps()
                .inNamespace(identity.getNamespace())
                .withName(identity.assignmentConfigMapName());
    }

    private io.fabric8.kubernetes.client.dsl.Resource<ConfigMap>
            assignmentInitializationResource() {
        return client.configMaps()
                .inNamespace(identity.getNamespace())
                .withName(identity.assignmentInitializationConfigMapName());
    }

    private StoredAssignment deserialize(ConfigMap configMap) {
        validateFormatVersion(configMap);
        String serialized =
                Optional.ofNullable(configMap.getData())
                        .map(data -> data.get(ASSIGNMENT_DATA_KEY))
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Shard assignment ConfigMap has no assignment data."));
        try {
            ShardAssignment assignment = objectMapper.readValue(serialized, ShardAssignment.class);
            ShardTransferPlan transferPlan = null;
            String serializedTransfer =
                    Optional.ofNullable(configMap.getData())
                            .map(data -> data.get(TRANSFER_DATA_KEY))
                            .orElse(null);
            if (serializedTransfer != null) {
                transferPlan = objectMapper.readValue(serializedTransfer, ShardTransferPlan.class);
            }
            return new StoredAssignment(
                    new ShardAssignmentState(assignment, transferPlan),
                    configMap.getMetadata().getResourceVersion(),
                    configMap);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Invalid shard assignment data.", e);
        }
    }

    private void validateFormatVersion(ConfigMap configMap) {
        String formatVersion =
                Optional.ofNullable(configMap.getData())
                        .map(data -> data.get(FORMAT_VERSION_DATA_KEY))
                        .orElse(null);
        if (!String.valueOf(CURRENT_FORMAT_VERSION).equals(formatVersion)) {
            throw new IllegalStateException(
                    "Unsupported reconciliation sharding state format version: "
                            + (formatVersion == null ? "<missing>" : formatVersion));
        }
    }

    private String serialize(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize shard assignment.", e);
        }
    }

    /** Assignment together with the ConfigMap resource version used for optimistic updates. */
    @Value
    public static class StoredAssignment {
        ShardAssignmentState state;
        String resourceVersion;
        ConfigMap configMap;

        public ShardAssignment getAssignment() {
            return state.getAssignment();
        }

        public Optional<ShardTransferPlan> getTransferPlan() {
            return state.transferPlan();
        }
    }
}
