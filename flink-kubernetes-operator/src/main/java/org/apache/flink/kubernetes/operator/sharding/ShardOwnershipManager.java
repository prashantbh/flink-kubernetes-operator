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

import org.apache.flink.util.concurrent.ExecutorThreadFactory;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Watches shard assignments and exposes the local replica's current ownership. */
public class ShardOwnershipManager implements ResourceOwnership, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ShardOwnershipManager.class);
    private static final Duration OWNERSHIP_CHANGE_RETRY_DELAY = Duration.ofSeconds(1);

    private final String replicaId;
    private final KubernetesShardAssignmentStore assignmentStore;
    private final Consumer<ShardOwnershipChange> ownershipChangeListener;
    private final ScheduledExecutorService retryExecutor;
    private final boolean shutdownRetryExecutor;
    private final Duration retryDelay;

    private volatile ShardAssignment currentAssignment;
    private ShardOwnershipChange pendingOwnershipChange;
    private ScheduledFuture<?> retryFuture;
    private SharedIndexInformer<ConfigMap> assignmentInformer;
    private boolean closed;

    public ShardOwnershipManager(
            String replicaId,
            KubernetesShardAssignmentStore assignmentStore,
            Consumer<ShardOwnershipChange> ownershipChangeListener) {
        this(
                replicaId,
                assignmentStore,
                ownershipChangeListener,
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("reconciliation-sharding-ownership")),
                true,
                OWNERSHIP_CHANGE_RETRY_DELAY);
    }

    ShardOwnershipManager(
            String replicaId,
            KubernetesShardAssignmentStore assignmentStore,
            Consumer<ShardOwnershipChange> ownershipChangeListener,
            ScheduledExecutorService retryExecutor,
            boolean shutdownRetryExecutor,
            Duration retryDelay) {
        this.replicaId = replicaId;
        this.assignmentStore = assignmentStore;
        this.ownershipChangeListener = ownershipChangeListener;
        this.retryExecutor = retryExecutor;
        this.shutdownRetryExecutor = shutdownRetryExecutor;
        this.retryDelay = retryDelay;
    }

    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("Shard ownership manager has already been closed.");
        }
        if (assignmentInformer != null) {
            throw new IllegalStateException("Shard ownership manager has already been started.");
        }
        assignmentInformer = assignmentStore.watch(this::updateAssignment);
    }

    @Override
    public boolean isOwner(HasMetadata resource) {
        ShardAssignment assignment = currentAssignment;
        if (assignment == null || resource == null || resource.getMetadata() == null) {
            return false;
        }
        String namespace = resource.getMetadata().getNamespace();
        String name = resource.getMetadata().getName();
        if (namespace == null || name == null) {
            return false;
        }
        int shard =
                new ResourceShardMapper(assignment.getLogicalShardCount())
                        .shardFor(namespace, name);
        return replicaId.equals(assignment.ownerOf(shard));
    }

    synchronized void updateAssignment(Optional<ShardAssignment> update) {
        if (closed) {
            return;
        }
        if (update.isEmpty()) {
            currentAssignment = null;
            clearPendingOwnershipChange();
            return;
        }

        ShardAssignment next = update.get();
        ShardAssignment previous = currentAssignment;
        if (previous != null && next.getGeneration() <= previous.getGeneration()) {
            return;
        }

        Set<Integer> acquired = new HashSet<>(next.shardsOwnedBy(replicaId));
        if (previous != null && previous.getLogicalShardCount() == next.getLogicalShardCount()) {
            acquired.removeAll(previous.shardsOwnedBy(replicaId));
        }
        if (pendingOwnershipChange != null) {
            Set<Integer> stillOwned = new HashSet<>(next.shardsOwnedBy(replicaId));
            stillOwned.retainAll(pendingOwnershipChange.getAcquiredShards());
            acquired.addAll(stillOwned);
        }
        currentAssignment = next;
        clearPendingOwnershipChange();
        if (!acquired.isEmpty()) {
            pendingOwnershipChange = new ShardOwnershipChange(next, Set.copyOf(acquired));
            try {
                deliverPendingOwnershipChange();
            } catch (RuntimeException | Error listenerFailure) {
                scheduleRetry();
                throw listenerFailure;
            }
        }
    }

    private void retryPendingOwnershipChange() {
        synchronized (this) {
            retryFuture = null;
            if (closed || pendingOwnershipChange == null) {
                return;
            }
            try {
                deliverPendingOwnershipChange();
            } catch (RuntimeException retryFailure) {
                LOG.warn("Failed to enqueue resources from newly acquired shards.", retryFailure);
                scheduleRetry();
            }
        }
    }

    private void deliverPendingOwnershipChange() {
        ownershipChangeListener.accept(pendingOwnershipChange);
        pendingOwnershipChange = null;
    }

    private void scheduleRetry() {
        if (!closed && retryFuture == null) {
            retryFuture =
                    retryExecutor.schedule(
                            this::retryPendingOwnershipChange,
                            retryDelay.toMillis(),
                            TimeUnit.MILLISECONDS);
        }
    }

    private void clearPendingOwnershipChange() {
        pendingOwnershipChange = null;
        if (retryFuture != null) {
            retryFuture.cancel(false);
            retryFuture = null;
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        currentAssignment = null;
        clearPendingOwnershipChange();
        try {
            if (assignmentInformer != null) {
                assignmentInformer.stop();
                assignmentInformer = null;
            }
        } finally {
            if (shutdownRetryExecutor) {
                retryExecutor.shutdownNow();
            }
        }
    }
}
