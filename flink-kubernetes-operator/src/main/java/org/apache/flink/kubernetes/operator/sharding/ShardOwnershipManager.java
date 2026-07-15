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
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import lombok.Value;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.Predicate;

/** Watches shard assignments and exposes the local replica's current ownership. */
public class ShardOwnershipManager implements ResourceOwnership, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ShardOwnershipManager.class);
    private static final Duration OWNERSHIP_CHANGE_RETRY_DELAY = Duration.ofSeconds(1);

    private final String replicaId;
    private final KubernetesShardAssignmentStore assignmentStore;
    private final Consumer<ShardOwnershipChange> ownershipChangeListener;
    private final Predicate<HasMetadata> ownershipAcquisitionListener;
    private final Consumer<ShardOwnershipLoss> ownershipLossListener;
    private final LongConsumer drainedGenerationPublisher;
    private final ScheduledExecutorService retryExecutor;
    private final boolean shutdownRetryExecutor;
    private final Duration retryDelay;

    private volatile ShardAssignmentState currentState;
    private Runnable assignmentDeletionListener = () -> {};
    private final Map<Integer, Long> shardEpochs = new HashMap<>();
    private final Map<Integer, Integer> inFlightReconciliations = new HashMap<>();
    private final Map<PreparedResourceKey, PreparedResourceEpoch> preparedResourceEpochs =
            new HashMap<>();
    private Set<Integer> outgoingShards = Set.of();
    private long outgoingGeneration;
    private long publishedDrainedGeneration;
    private ShardOwnershipChange pendingOwnershipChange;
    private boolean ownershipChangeDeliveryInProgress;
    private ScheduledFuture<?> retryFuture;
    private long retryGeneration;
    private SharedIndexInformer<ConfigMap> assignmentInformer;
    private volatile boolean replicaDraining;
    private boolean fenced;
    private boolean closed;

    public ShardOwnershipManager(
            String replicaId,
            KubernetesShardAssignmentStore assignmentStore,
            Consumer<ShardOwnershipChange> ownershipChangeListener) {
        this(
                replicaId,
                assignmentStore,
                ownershipChangeListener,
                ignored -> false,
                ignored -> {},
                ignored -> {});
    }

    public ShardOwnershipManager(
            String replicaId,
            KubernetesShardAssignmentStore assignmentStore,
            Consumer<ShardOwnershipChange> ownershipChangeListener,
            LongConsumer drainedGenerationPublisher) {
        this(
                replicaId,
                assignmentStore,
                ownershipChangeListener,
                ignored -> false,
                ignored -> {},
                drainedGenerationPublisher);
    }

    public ShardOwnershipManager(
            String replicaId,
            KubernetesShardAssignmentStore assignmentStore,
            Consumer<ShardOwnershipChange> ownershipChangeListener,
            Predicate<HasMetadata> ownershipAcquisitionListener,
            Consumer<ShardOwnershipLoss> ownershipLossListener,
            LongConsumer drainedGenerationPublisher) {
        this(
                replicaId,
                assignmentStore,
                ownershipChangeListener,
                ownershipAcquisitionListener,
                ownershipLossListener,
                drainedGenerationPublisher,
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
        this(
                replicaId,
                assignmentStore,
                ownershipChangeListener,
                ignored -> false,
                ignored -> {},
                ignored -> {},
                retryExecutor,
                shutdownRetryExecutor,
                retryDelay);
    }

    ShardOwnershipManager(
            String replicaId,
            KubernetesShardAssignmentStore assignmentStore,
            Consumer<ShardOwnershipChange> ownershipChangeListener,
            Predicate<HasMetadata> ownershipAcquisitionListener,
            Consumer<ShardOwnershipLoss> ownershipLossListener,
            LongConsumer drainedGenerationPublisher,
            ScheduledExecutorService retryExecutor,
            boolean shutdownRetryExecutor,
            Duration retryDelay) {
        this.replicaId = replicaId;
        this.assignmentStore = assignmentStore;
        this.ownershipChangeListener = ownershipChangeListener;
        this.ownershipAcquisitionListener = ownershipAcquisitionListener;
        this.ownershipLossListener = ownershipLossListener;
        this.drainedGenerationPublisher = drainedGenerationPublisher;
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

    public synchronized void setAssignmentDeletionListener(Runnable listener) {
        if (assignmentInformer != null) {
            throw new IllegalStateException(
                    "Assignment-deletion listener must be configured before ownership starts.");
        }
        assignmentDeletionListener =
                java.util.Objects.requireNonNull(listener, "assignmentDeletionListener");
    }

    @Override
    public boolean isOwner(HasMetadata resource) {
        ShardAssignmentState state = currentState;
        int shard = shardFor(state, resource);
        if (state == null || shard < 0) {
            return false;
        }
        return isAdmitted(state, shard);
    }

    @Override
    public synchronized ReconciliationGuard acquire(HasMetadata resource) {
        ShardAssignmentState state = currentState;
        int shard = shardFor(state, resource);
        if (closed || fenced || state == null || shard < 0 || !isAdmitted(state, shard)) {
            return ReconciliationGuard.REJECTED;
        }
        long shardEpoch = shardEpochs.getOrDefault(shard, 0L);
        ResourceID resourceID = ResourceID.fromResource(resource);
        PreparedResourceKey preparationKey =
                new PreparedResourceKey(resource.getApiVersion(), resource.getKind(), resourceID);
        PreparedResourceEpoch preparationEpoch =
                new PreparedResourceEpoch(resource.getMetadata().getUid(), shardEpoch);
        if (!preparationEpoch.equals(preparedResourceEpochs.get(preparationKey))) {
            if (ownershipAcquisitionListener.test(resource)) {
                preparedResourceEpochs.put(preparationKey, preparationEpoch);
            }
        }
        inFlightReconciliations.merge(shard, 1, Integer::sum);
        return ReconciliationMutationGuard.activate(new ManagedGuard(shard, shardEpoch));
    }

    void updateAssignment(Optional<ShardAssignmentState> update) {
        if (update.isEmpty()) {
            boolean notifyDeletion;
            ShardOwnershipLoss ownershipLoss;
            synchronized (this) {
                notifyDeletion = !closed && !fenced;
                ownershipLoss = notifyDeletion ? allCurrentOwnershipLoss() : null;
                if (notifyDeletion) {
                    fenceLocked();
                }
            }
            notifyOwnershipLoss(ownershipLoss);
            if (notifyDeletion) {
                assignmentDeletionListener.run();
            }
            return;
        }
        Long drainedGeneration;
        boolean deliverOwnershipChange;
        ShardOwnershipLoss ownershipLoss;
        synchronized (this) {
            ShardAssignment previousAssignment =
                    currentState == null ? null : currentState.getAssignment();
            drainedGeneration = updateAssignmentLocked(update);
            ownershipLoss =
                    ownershipLoss(
                            previousAssignment,
                            currentState == null ? null : currentState.getAssignment());
            if (ownershipLoss != null) {
                preparedResourceEpochs
                        .keySet()
                        .removeIf(key -> ownershipLoss.includes(key.getResourceID()));
            }
            deliverOwnershipChange = pendingOwnershipChange != null && retryFuture == null;
        }
        notifyOwnershipLoss(ownershipLoss);
        if (drainedGeneration != null) {
            drainedGenerationPublisher.accept(drainedGeneration);
        }
        if (deliverOwnershipChange) {
            deliverPendingOwnershipChanges();
        }
    }

    private Long updateAssignmentLocked(Optional<ShardAssignmentState> update) {
        if (closed || fenced) {
            return null;
        }
        ShardAssignmentState next = update.get();
        ShardAssignmentState previous = currentState;
        if (previous != null && stateSequence(next) <= stateSequence(previous)) {
            return null;
        }

        Set<Integer> acquired = admittedShards(next);
        if (previous != null
                && previous.getAssignment().getLogicalShardCount()
                        == next.getAssignment().getLogicalShardCount()) {
            acquired.removeAll(admittedShards(previous));
        }
        if (pendingOwnershipChange != null) {
            Set<Integer> stillOwned = admittedShards(next);
            stillOwned.retainAll(pendingOwnershipChange.getAcquiredShards());
            acquired.addAll(stillOwned);
        }
        updateShardEpochs(previous, next);
        currentState = next;
        updateOutgoingShards(next);
        clearPendingOwnershipChange();
        Long drainedGeneration = drainedGenerationIfReady();
        notifyAll();
        if (!acquired.isEmpty()) {
            pendingOwnershipChange =
                    new ShardOwnershipChange(next.getAssignment(), Set.copyOf(acquired));
        }
        return drainedGeneration;
    }

    private void retryPendingOwnershipChange(long scheduledRetryGeneration) {
        synchronized (this) {
            if (scheduledRetryGeneration != retryGeneration) {
                return;
            }
            retryFuture = null;
        }
        deliverPendingOwnershipChanges();
    }

    private void deliverPendingOwnershipChanges() {
        while (true) {
            ShardOwnershipChange ownershipChange;
            synchronized (this) {
                if (closed
                        || pendingOwnershipChange == null
                        || ownershipChangeDeliveryInProgress
                        || retryFuture != null) {
                    return;
                }
                ownershipChange = pendingOwnershipChange;
                pendingOwnershipChange = null;
                ownershipChangeDeliveryInProgress = true;
            }

            boolean delivered = false;
            boolean retryableFailure = false;
            try {
                ownershipChangeListener.accept(ownershipChange);
                delivered = true;
            } catch (RuntimeException listenerFailure) {
                retryableFailure = true;
                LOG.warn(
                        "Failed to enqueue resources from newly acquired shards.", listenerFailure);
            } finally {
                synchronized (this) {
                    ownershipChangeDeliveryInProgress = false;
                    if (retryableFailure && !closed && !fenced) {
                        mergePendingOwnershipChange(ownershipChange);
                        scheduleRetry();
                    }
                }
            }

            if (!delivered) {
                return;
            }
        }
    }

    private void mergePendingOwnershipChange(ShardOwnershipChange failedChange) {
        if (currentState == null) {
            return;
        }
        Set<Integer> acquired = admittedShards(currentState);
        acquired.retainAll(failedChange.getAcquiredShards());
        if (pendingOwnershipChange != null) {
            acquired.addAll(pendingOwnershipChange.getAcquiredShards());
        }
        if (!acquired.isEmpty()) {
            pendingOwnershipChange =
                    new ShardOwnershipChange(currentState.getAssignment(), Set.copyOf(acquired));
        }
    }

    private void scheduleRetry() {
        if (!closed && retryFuture == null) {
            long scheduledRetryGeneration = ++retryGeneration;
            retryFuture =
                    retryExecutor.schedule(
                            () -> retryPendingOwnershipChange(scheduledRetryGeneration),
                            retryDelay.toMillis(),
                            TimeUnit.MILLISECONDS);
        }
    }

    private void clearPendingOwnershipChange() {
        pendingOwnershipChange = null;
        retryGeneration++;
        if (retryFuture != null) {
            retryFuture.cancel(false);
            retryFuture = null;
        }
    }

    public void fence() {
        ShardOwnershipLoss ownershipLoss;
        synchronized (this) {
            ownershipLoss = !closed && !fenced ? allCurrentOwnershipLoss() : null;
            fenceLocked();
        }
        notifyOwnershipLoss(ownershipLoss);
    }

    private void fenceLocked() {
        fenced = true;
        clearAssignment();
    }

    private void clearAssignment() {
        currentState = null;
        shardEpochs.clear();
        preparedResourceEpochs.clear();
        outgoingShards = Set.of();
        outgoingGeneration = 0;
        clearPendingOwnershipChange();
        notifyAll();
    }

    public synchronized void beginDrain() {
        replicaDraining = true;
        clearPendingOwnershipChange();
        notifyAll();
    }

    public synchronized boolean awaitNoOwnedShards(Duration timeout) throws InterruptedException {
        long remainingNanos = timeout.toNanos();
        long deadline = System.nanoTime() + remainingNanos;
        while (!locallyOwnedShards().isEmpty() && remainingNanos > 0) {
            TimeUnit.NANOSECONDS.timedWait(this, remainingNanos);
            remainingNanos = deadline - System.nanoTime();
        }
        return locallyOwnedShards().isEmpty();
    }

    private boolean isPermitValid(int shard, long epoch) {
        ShardAssignmentState state = currentState;
        return !closed
                && !fenced
                && state != null
                && shardEpochs.getOrDefault(shard, 0L) == epoch
                && replicaId.equals(state.getAssignment().ownerOf(shard));
    }

    private void updateShardEpochs(ShardAssignmentState previous, ShardAssignmentState next) {
        for (Integer shard : next.getAssignment().getShardOwners().keySet()) {
            long epoch = shardEpochs.getOrDefault(shard, 0L);
            boolean lineageChanged =
                    previous == null
                            || previous.getAssignment().getLogicalShardCount()
                                    != next.getAssignment().getLogicalShardCount()
                            || !previous.getAssignment()
                                    .ownerOf(shard)
                                    .equals(next.getAssignment().ownerOf(shard))
                            || next.getAssignment().getGeneration()
                                    > previous.getAssignment().getGeneration() + 1;
            shardEpochs.put(shard, lineageChanged ? epoch + 1 : epoch);
        }
        shardEpochs.keySet().retainAll(next.getAssignment().getShardOwners().keySet());
    }

    private void release(int shard) {
        Long drainedGeneration;
        synchronized (this) {
            Integer count = inFlightReconciliations.get(shard);
            if (count == null || count <= 0) {
                throw new IllegalStateException(
                        "Reconciliation guard released without a matching acquisition.");
            }
            if (count == 1) {
                inFlightReconciliations.remove(shard);
            } else {
                inFlightReconciliations.put(shard, count - 1);
            }
            drainedGeneration = drainedGenerationIfReady();
            notifyAll();
        }
        if (drainedGeneration != null) {
            drainedGenerationPublisher.accept(drainedGeneration);
        }
    }

    private void updateOutgoingShards(ShardAssignmentState state) {
        outgoingShards =
                state.transferPlan()
                        .map(
                                transfer ->
                                        transfer.changedShards(state.getAssignment()).stream()
                                                .filter(
                                                        shard ->
                                                                replicaId.equals(
                                                                        state.getAssignment()
                                                                                .ownerOf(shard)))
                                                .collect(
                                                        java.util.stream.Collectors
                                                                .toUnmodifiableSet()))
                        .orElse(Set.of());
        outgoingGeneration =
                outgoingShards.isEmpty() ? 0 : state.transferPlan().orElseThrow().getGeneration();
    }

    private Long drainedGenerationIfReady() {
        if (outgoingGeneration <= publishedDrainedGeneration || outgoingShards.isEmpty()) {
            return null;
        }
        if (outgoingShards.stream()
                .allMatch(shard -> inFlightReconciliations.getOrDefault(shard, 0) == 0)) {
            publishedDrainedGeneration = outgoingGeneration;
            return outgoingGeneration;
        }
        return null;
    }

    private Set<Integer> admittedShards(ShardAssignmentState state) {
        if (replicaDraining) {
            return Set.of();
        }
        Set<Integer> shards = new HashSet<>(state.getAssignment().shardsOwnedBy(replicaId));
        state.transferPlan()
                .ifPresent(
                        transfer ->
                                transfer.changedShards(state.getAssignment()).stream()
                                        .filter(
                                                shard ->
                                                        replicaId.equals(
                                                                state.getAssignment()
                                                                        .ownerOf(shard)))
                                        .forEach(shards::remove));
        return shards;
    }

    private Set<Integer> locallyOwnedShards() {
        ShardAssignmentState state = currentState;
        return state == null ? Set.of() : state.getAssignment().shardsOwnedBy(replicaId);
    }

    private boolean isAdmitted(ShardAssignmentState state, int shard) {
        return !replicaDraining
                && replicaId.equals(state.getAssignment().ownerOf(shard))
                && state.transferPlan()
                        .map(
                                transfer ->
                                        !transfer.changedShards(state.getAssignment())
                                                .contains(shard))
                        .orElse(true);
    }

    private static int shardFor(ShardAssignmentState state, HasMetadata resource) {
        if (state == null || resource == null || resource.getMetadata() == null) {
            return -1;
        }
        String namespace = resource.getMetadata().getNamespace();
        String name = resource.getMetadata().getName();
        if (namespace == null || name == null) {
            return -1;
        }
        return new ResourceShardMapper(state.getAssignment().getLogicalShardCount())
                .shardFor(namespace, name);
    }

    private static long stateSequence(ShardAssignmentState state) {
        return state.getAssignment().getGeneration() * 2
                + (state.getTransferPlan() == null ? 0 : 1);
    }

    private ShardOwnershipLoss allCurrentOwnershipLoss() {
        ShardAssignmentState state = currentState;
        if (state == null) {
            return null;
        }
        Set<Integer> lostShards = state.getAssignment().shardsOwnedBy(replicaId);
        return lostShards.isEmpty()
                ? null
                : new ShardOwnershipLoss(state.getAssignment(), Set.copyOf(lostShards));
    }

    private ShardOwnershipLoss ownershipLoss(
            ShardAssignment previousAssignment, ShardAssignment nextAssignment) {
        if (previousAssignment == null || previousAssignment == nextAssignment) {
            return null;
        }
        Set<Integer> lostShards = new HashSet<>(previousAssignment.shardsOwnedBy(replicaId));
        if (nextAssignment != null
                && previousAssignment.getLogicalShardCount()
                        == nextAssignment.getLogicalShardCount()) {
            lostShards.removeAll(nextAssignment.shardsOwnedBy(replicaId));
        }
        return lostShards.isEmpty()
                ? null
                : new ShardOwnershipLoss(previousAssignment, Set.copyOf(lostShards));
    }

    private void notifyOwnershipLoss(ShardOwnershipLoss ownershipLoss) {
        if (ownershipLoss == null) {
            return;
        }
        try {
            ownershipLossListener.accept(ownershipLoss);
        } catch (RuntimeException listenerFailure) {
            LOG.warn("Failed to invalidate resources from lost shards.", listenerFailure);
        }
    }

    @Value
    private static class PreparedResourceKey {
        String apiVersion;
        String kind;
        ResourceID resourceID;
    }

    @Value
    private static class PreparedResourceEpoch {
        String uid;
        long shardEpoch;
    }

    @Override
    public synchronized void close() {
        closed = true;
        fenceLocked();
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

    private final class ManagedGuard implements ReconciliationGuard {

        private final int shard;
        private final long epoch;
        private volatile boolean released;

        private ManagedGuard(int shard, long epoch) {
            this.shard = shard;
            this.epoch = epoch;
        }

        @Override
        public boolean isAcquired() {
            return true;
        }

        @Override
        public boolean isValid() {
            synchronized (ShardOwnershipManager.this) {
                return !released && isPermitValid(shard, epoch);
            }
        }

        @Override
        public void close() {
            synchronized (this) {
                if (released) {
                    return;
                }
                released = true;
            }
            release(shard);
        }
    }
}
