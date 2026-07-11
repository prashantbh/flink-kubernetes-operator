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
import io.javaoperatorsdk.operator.api.reconciler.IndexedResourceCache;
import io.javaoperatorsdk.operator.processing.event.Event;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.controller.ResourceEvent;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link PrimaryResourceEnqueuer}. */
class PrimaryResourceEnqueuerTest {

    @Test
    void testEnqueuesOnlyCachedResourcesFromAcquiredShardsAsResourceEvents() {
        List<FlinkDeployment> resources = List.of(resourceForShard(0, 2), resourceForShard(1, 2));
        IndexedResourceCache<FlinkDeployment> cache = cache(resources);
        List<Event> events = new ArrayList<>();

        ShardAssignment assignment =
                new ShardAssignment(1, 2, Map.of(0, "replica-1", 1, "replica-2"));
        PrimaryResourceEnqueuer.enqueue(
                cache, events::add, new ShardOwnershipChange(assignment, Set.of(0)));

        assertThat(events).singleElement().isInstanceOf(ResourceEvent.class);
        ResourceEvent event = (ResourceEvent) events.get(0);
        assertThat(event.getResource()).contains(resources.get(0));
    }

    private static IndexedResourceCache<FlinkDeployment> cache(List<FlinkDeployment> resources) {
        return new IndexedResourceCache<>() {
            @Override
            public List<FlinkDeployment> byIndex(String indexName, String indexValue) {
                return List.of();
            }

            @Override
            public Stream<FlinkDeployment> list(
                    String namespace, Predicate<FlinkDeployment> predicate) {
                return resources.stream()
                        .filter(resource -> namespace.equals(resource.getMetadata().getNamespace()))
                        .filter(predicate);
            }

            @Override
            public Optional<FlinkDeployment> get(ResourceID resourceID) {
                return resources.stream().filter(resourceID::isSameResource).findFirst();
            }

            @Override
            public Stream<ResourceID> keys() {
                return resources.stream().map(ResourceID::fromResource);
            }

            @Override
            public Stream<FlinkDeployment> list(Predicate<FlinkDeployment> predicate) {
                return resources.stream().filter(predicate);
            }
        };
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
