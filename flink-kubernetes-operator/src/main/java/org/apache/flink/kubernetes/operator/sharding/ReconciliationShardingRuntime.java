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
import io.fabric8.kubernetes.client.KubernetesClient;

import java.time.Duration;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Lifecycle for active-active reconciliation sharding on one operator replica. */
public class ReconciliationShardingRuntime implements AutoCloseable {

    private final ShardOwnershipManager ownershipManager;
    private final KubernetesReplicaMembership membership;
    private final ShardCoordinator coordinator;

    private boolean started;
    private boolean membershipStarted;
    private boolean draining;
    private boolean closed;

    public static ReconciliationShardingRuntime create(
            KubernetesClient client,
            ReconciliationShardingConfiguration configuration,
            Consumer<ShardOwnershipChange> ownershipChangeListener,
            Predicate<HasMetadata> ownershipAcquisitionListener,
            Consumer<ShardOwnershipLoss> ownershipLossListener) {
        ReplicaIdentity identity = ReplicaIdentity.fromEnvironment();
        KubernetesReplicaMembership membership =
                new KubernetesReplicaMembership(client, identity, configuration.getLeaseDuration());
        KubernetesShardAssignmentStore assignmentStore =
                new KubernetesShardAssignmentStore(client, identity);
        ShardOwnershipManager ownershipManager =
                new ShardOwnershipManager(
                        identity.getReplicaId(),
                        assignmentStore,
                        ownershipChangeListener,
                        ownershipAcquisitionListener,
                        ownershipLossListener,
                        membership::publishDrainedGeneration);
        ownershipManager.setAssignmentDeletionListener(membership::markDraining);
        membership.setLeaseLostListener(ownershipManager::fence);
        ShardCoordinator coordinator =
                new ShardCoordinator(client, identity, configuration, membership, assignmentStore);
        return new ReconciliationShardingRuntime(ownershipManager, membership, coordinator);
    }

    ReconciliationShardingRuntime(
            ShardOwnershipManager ownershipManager,
            KubernetesReplicaMembership membership,
            ShardCoordinator coordinator) {
        this.ownershipManager = ownershipManager;
        this.membership = membership;
        this.coordinator = coordinator;
    }

    public ResourceOwnership getResourceOwnership() {
        return ownershipManager;
    }

    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("Reconciliation sharding runtime has been closed.");
        }
        if (started) {
            throw new IllegalStateException("Reconciliation sharding runtime has already started.");
        }
        try {
            membership.start();
            membershipStarted = true;
            ownershipManager.start();
            coordinator.start();
            started = true;
        } catch (RuntimeException startupFailure) {
            try {
                close();
            } catch (RuntimeException closeFailure) {
                startupFailure.addSuppressed(closeFailure);
            }
            throw startupFailure;
        }
    }

    public boolean drainAndAwait(Duration timeout) {
        boolean canTransfer;
        synchronized (this) {
            if (closed || !membershipStarted) {
                return true;
            }
            canTransfer = membership.hasOtherReadyReplica();
            ownershipManager.beginDrain();
            if (!draining) {
                membership.markDraining();
                draining = true;
            }
        }
        if (!canTransfer) {
            return false;
        }
        try {
            return ownershipManager.awaitNoOwnedShards(timeout);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        RuntimeException closeFailure = null;
        if (membershipStarted && !draining) {
            closeFailure = runCleanup(closeFailure, membership::markDraining);
        }
        closeFailure = runCleanup(closeFailure, ownershipManager::close);
        closeFailure = runCleanup(closeFailure, coordinator::close);
        closeFailure = runCleanup(closeFailure, membership::close);
        if (closeFailure != null) {
            throw closeFailure;
        }
    }

    private static RuntimeException runCleanup(RuntimeException previousFailure, Runnable cleanup) {
        try {
            cleanup.run();
        } catch (RuntimeException currentFailure) {
            if (previousFailure == null) {
                return currentFailure;
            }
            previousFailure.addSuppressed(currentFailure);
        }
        return previousFailure;
    }
}
