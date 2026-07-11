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

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.javaoperatorsdk.operator.api.reconciler.IndexedResourceCache;
import io.javaoperatorsdk.operator.processing.Controller;
import io.javaoperatorsdk.operator.processing.event.Event;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.controller.ResourceAction;
import io.javaoperatorsdk.operator.processing.event.source.controller.ResourceEvent;

import java.util.function.Consumer;

/** Enqueues cached primary resources after this replica acquires their logical shards. */
public final class PrimaryResourceEnqueuer {

    private PrimaryResourceEnqueuer() {}

    public static void enqueue(
            Controller<? extends HasMetadata> controller, ShardOwnershipChange ownershipChange) {
        enqueueTyped(controller, ownershipChange);
    }

    private static <P extends HasMetadata> void enqueueTyped(
            Controller<P> controller, ShardOwnershipChange ownershipChange) {
        enqueue(
                controller.eventSourceContext().getPrimaryCache(),
                controller.getEventProcessor()::handleEvent,
                ownershipChange);
    }

    static <P extends HasMetadata> void enqueue(
            IndexedResourceCache<P> primaryCache,
            Consumer<Event> eventSink,
            ShardOwnershipChange ownershipChange) {
        primaryCache
                .list(ownershipChange::includes)
                .forEach(
                        resource ->
                                eventSink.accept(
                                        new ResourceEvent(
                                                ResourceAction.UPDATED,
                                                ResourceID.fromResource(resource),
                                                resource)));
    }
}
