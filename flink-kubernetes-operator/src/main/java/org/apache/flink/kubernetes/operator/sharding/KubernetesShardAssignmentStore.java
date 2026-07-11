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
    static final String LABEL_COMPONENT_VALUE = "reconciliation-shard-assignment";

    private final KubernetesClient client;
    private final ReplicaIdentity identity;
    private final ObjectMapper objectMapper;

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
        return Optional.ofNullable(configMapResource().get()).map(this::deserialize);
    }

    public StoredAssignment create(ShardAssignment assignment) {
        ConfigMap created =
                configMapResource()
                        .create(
                                new ConfigMapBuilder()
                                        .withNewMetadata()
                                        .withName(identity.assignmentConfigMapName())
                                        .withNamespace(identity.getNamespace())
                                        .addToLabels(
                                                KubernetesReplicaMembership.LABEL_OPERATOR_NAME,
                                                identity.getOperatorName())
                                        .addToLabels(
                                                KubernetesReplicaMembership.LABEL_COMPONENT,
                                                LABEL_COMPONENT_VALUE)
                                        .endMetadata()
                                        .withData(
                                                Map.of(ASSIGNMENT_DATA_KEY, serialize(assignment)))
                                        .build());
        return deserialize(created);
    }

    public StoredAssignment update(StoredAssignment current, ShardAssignment nextAssignment) {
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

    /**
     * Delivers the current assignment and subsequent ConfigMap changes. Deletion is represented by
     * {@link Optional#empty()}.
     */
    public SharedIndexInformer<ConfigMap> watch(Consumer<Optional<ShardAssignment>> listener) {
        return configMapResource()
                .inform(
                        new ResourceEventHandler<>() {
                            @Override
                            public void onNothing() {
                                listener.accept(Optional.empty());
                            }

                            @Override
                            public void onAdd(ConfigMap resource) {
                                listener.accept(Optional.of(deserialize(resource).getAssignment()));
                            }

                            @Override
                            public void onUpdate(ConfigMap oldResource, ConfigMap newResource) {
                                listener.accept(
                                        Optional.of(deserialize(newResource).getAssignment()));
                            }

                            @Override
                            public void onDelete(
                                    ConfigMap resource, boolean deletedFinalStateUnknown) {
                                listener.accept(Optional.empty());
                            }
                        });
    }

    private io.fabric8.kubernetes.client.dsl.Resource<ConfigMap> configMapResource() {
        return client.configMaps()
                .inNamespace(identity.getNamespace())
                .withName(identity.assignmentConfigMapName());
    }

    private StoredAssignment deserialize(ConfigMap configMap) {
        String serialized =
                Optional.ofNullable(configMap.getData())
                        .map(data -> data.get(ASSIGNMENT_DATA_KEY))
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Shard assignment ConfigMap has no assignment data."));
        try {
            return new StoredAssignment(
                    objectMapper.readValue(serialized, ShardAssignment.class),
                    configMap.getMetadata().getResourceVersion(),
                    configMap);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Invalid shard assignment data.", e);
        }
    }

    private String serialize(ShardAssignment assignment) {
        try {
            return objectMapper.writeValueAsString(assignment);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize shard assignment.", e);
        }
    }

    /** Assignment together with the ConfigMap resource version used for optimistic updates. */
    @Value
    public static class StoredAssignment {
        ShardAssignment assignment;
        String resourceVersion;
        ConfigMap configMap;
    }
}
