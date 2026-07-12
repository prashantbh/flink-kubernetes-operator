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

import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.extended.leaderelection.LeaderCallbacks;
import io.fabric8.kubernetes.client.extended.leaderelection.LeaderElectionConfig;
import io.fabric8.kubernetes.client.extended.leaderelection.LeaderElector;
import io.fabric8.kubernetes.client.extended.leaderelection.resourcelock.LeaseLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Elects a lightweight coordinator that maintains logical shard assignments. */
public class ShardCoordinator implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ShardCoordinator.class);

    private final KubernetesClient client;
    private final ReplicaIdentity identity;
    private final ReconciliationShardingConfiguration configuration;
    private final KubernetesReplicaMembership membership;
    private final KubernetesShardAssignmentStore assignmentStore;
    private final ShardAssignmentPlanner assignmentPlanner;
    private final ScheduledExecutorService executor;
    private final boolean shutdownExecutor;
    private final LongSupplier nanoTime;
    private final Object assignmentMutationLock = new Object();
    private final Map<String, Long> missingSourceSinceNanos = new HashMap<>();

    private volatile boolean leading;
    private volatile long leadershipEpoch;
    private LeaderElector leaderElector;
    private CompletableFuture<?> electionFuture;
    private ScheduledFuture<?> rebalanceFuture;
    private boolean started;
    private volatile boolean closed;

    public ShardCoordinator(
            KubernetesClient client,
            ReplicaIdentity identity,
            ReconciliationShardingConfiguration configuration,
            KubernetesReplicaMembership membership,
            KubernetesShardAssignmentStore assignmentStore) {
        this(
                client,
                identity,
                configuration,
                membership,
                assignmentStore,
                new ShardAssignmentPlanner(),
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("reconciliation-shard-coordinator")),
                true,
                System::nanoTime);
    }

    ShardCoordinator(
            KubernetesClient client,
            ReplicaIdentity identity,
            ReconciliationShardingConfiguration configuration,
            KubernetesReplicaMembership membership,
            KubernetesShardAssignmentStore assignmentStore,
            ShardAssignmentPlanner assignmentPlanner,
            ScheduledExecutorService executor,
            boolean shutdownExecutor) {
        this(
                client,
                identity,
                configuration,
                membership,
                assignmentStore,
                assignmentPlanner,
                executor,
                shutdownExecutor,
                System::nanoTime);
    }

    ShardCoordinator(
            KubernetesClient client,
            ReplicaIdentity identity,
            ReconciliationShardingConfiguration configuration,
            KubernetesReplicaMembership membership,
            KubernetesShardAssignmentStore assignmentStore,
            ShardAssignmentPlanner assignmentPlanner,
            ScheduledExecutorService executor,
            boolean shutdownExecutor,
            LongSupplier nanoTime) {
        this.client = client;
        this.identity = identity;
        this.configuration = configuration;
        this.membership = membership;
        this.assignmentStore = assignmentStore;
        this.assignmentPlanner = assignmentPlanner;
        this.executor = executor;
        this.shutdownExecutor = shutdownExecutor;
        this.nanoTime = nanoTime;
    }

    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("Shard coordinator has already been closed.");
        }
        if (started) {
            throw new IllegalStateException("Shard coordinator has already been started.");
        }
        started = true;
        startLeaderElection();
    }

    private synchronized void startLeaderElection() {
        leaderElector = client.leaderElector().withConfig(createLeaderElectionConfig()).build();
        electionFuture = leaderElector.start();
        CompletableFuture<?> currentElection = electionFuture;
        currentElection.whenComplete(
                (ignored, error) -> onElectionComplete(currentElection, error));
    }

    private void onElectionComplete(CompletableFuture<?> completedElection, Throwable error) {
        synchronized (this) {
            if (electionFuture != completedElection) {
                return;
            }
            leaderElector = null;
            electionFuture = null;
        }
        onStopLeading();
        if (error != null) {
            LOG.warn("Reconciliation shard coordinator election stopped unexpectedly.", error);
        }
        synchronized (this) {
            if (!closed && electionFuture == null) {
                startLeaderElection();
            }
        }
    }

    LeaderElectionConfig createLeaderElectionConfig() {
        Duration leaseDuration = configuration.getLeaseDuration();
        long leaseMillis = leaseDuration.toMillis();
        if (leaseMillis < 4) {
            throw new IllegalArgumentException(
                    "Coordinator lease duration must be at least 4 milliseconds.");
        }

        Duration retryPeriod = Duration.ofMillis(Math.max(1, leaseMillis / 10));
        Duration renewDeadline =
                Duration.ofMillis(Math.max(retryPeriod.toMillis() * 3, leaseMillis / 2));

        return new LeaderElectionConfig(
                new LeaseLock(
                        identity.getNamespace(),
                        identity.coordinatorLeaseName(),
                        identity.getReplicaId()),
                leaseDuration,
                renewDeadline,
                retryPeriod,
                new LeaderCallbacks(
                        this::onStartLeading,
                        this::onStopLeading,
                        leader -> LOG.info("Reconciliation shard coordinator is now {}.", leader)),
                true,
                identity.coordinatorLeaseName());
    }

    void onStartLeading() {
        synchronized (assignmentMutationLock) {
            synchronized (this) {
                if (closed || leading) {
                    return;
                }
                leading = true;
                long currentLeadershipEpoch = ++leadershipEpoch;
                rebalanceFuture =
                        executor.scheduleWithFixedDelay(
                                () -> reconcileAssignmentSafely(currentLeadershipEpoch),
                                0,
                                configuration.getRebalanceInterval().toMillis(),
                                TimeUnit.MILLISECONDS);
            }
        }
    }

    void onStopLeading() {
        synchronized (assignmentMutationLock) {
            synchronized (this) {
                leading = false;
                leadershipEpoch++;
                if (rebalanceFuture != null) {
                    rebalanceFuture.cancel(false);
                    rebalanceFuture = null;
                }
            }
        }
    }

    void reconcileAssignment() {
        reconcileAssignment(() -> true);
    }

    private void reconcileAssignment(BooleanSupplier leadershipCurrent) {
        Map<String, KubernetesReplicaMembership.ReplicaStatus> activeReplicas =
                membership.getActiveReplicaStatuses();
        Set<String> readyReplicas = new TreeSet<>();
        activeReplicas.forEach(
                (replicaId, status) -> {
                    if (status.getState() == KubernetesReplicaMembership.ReplicaState.READY) {
                        readyReplicas.add(replicaId);
                    }
                });
        if (leadershipCurrent.getAsBoolean()) {
            membership.reapExpiredReplicaLeases();
        }
        if (readyReplicas.isEmpty()) {
            LOG.warn("No ready replicas are available for shard assignment.");
            return;
        }

        if (!leadershipCurrent.getAsBoolean()) {
            return;
        }
        var current = assignmentStore.get();
        if (current.isEmpty()) {
            Optional<Optional<KubernetesShardAssignmentStore.StoredAssignment>> resumed =
                    executeMutationIfCurrent(
                            leadershipCurrent, assignmentStore::resumePendingInitialization);
            if (resumed.isEmpty()) {
                return;
            }
            if (resumed.orElseThrow().isPresent()) {
                LOG.info("Resumed interrupted shard assignment initialization.");
                return;
            }
            if (assignmentStore.wasAssignmentPreviouslyObserved()
                    || assignmentStore.isAssignmentInitialized()) {
                LOG.error(
                        "Shard assignment disappeared after initialization; refusing to recreate it from a fenced replica.");
                return;
            }
            if (!leadershipCurrent.getAsBoolean()) {
                return;
            }
            executeMutationIfCurrent(
                    leadershipCurrent,
                    () ->
                            assignmentStore.create(
                                    assignmentPlanner.initialAssignment(
                                            1,
                                            configuration.getLogicalShardCount(),
                                            readyReplicas)));
            return;
        }

        ShardAssignment currentAssignment = current.get().getAssignment();
        if (current.get().getTransferPlan().isPresent()) {
            reconcileTransfer(current.get(), activeReplicas, leadershipCurrent);
            return;
        }
        missingSourceSinceNanos.clear();
        if (currentAssignment.getLogicalShardCount() != configuration.getLogicalShardCount()) {
            LOG.info(
                    "Deferring logical shard-count transition from {} to {}.",
                    currentAssignment.getLogicalShardCount(),
                    configuration.getLogicalShardCount());
            return;
        }
        if (activeReplicas.values().stream()
                .anyMatch(
                        status ->
                                status.getProtocolVersion()
                                        < KubernetesReplicaMembership.PROTOCOL_VERSION)) {
            LOG.info(
                    "Deferring shard transfer until all active replicas support protocol version {}.",
                    KubernetesReplicaMembership.PROTOCOL_VERSION);
            return;
        }

        ShardAssignment nextAssignment =
                assignmentPlanner.rebalance(
                        currentAssignment, currentAssignment.getGeneration() + 1, readyReplicas);
        if (!nextAssignment.getShardOwners().equals(currentAssignment.getShardOwners())
                && leadershipCurrent.getAsBoolean()) {
            executeMutationIfCurrent(
                    leadershipCurrent,
                    () ->
                            assignmentStore.beginTransfer(
                                    current.get(),
                                    new ShardTransferPlan(
                                            nextAssignment.getGeneration(),
                                            nextAssignment.getShardOwners())));
        }
    }

    private void reconcileTransfer(
            KubernetesShardAssignmentStore.StoredAssignment current,
            Map<String, KubernetesReplicaMembership.ReplicaStatus> activeReplicas,
            BooleanSupplier leadershipCurrent) {
        ShardAssignment assignment = current.getAssignment();
        ShardTransferPlan transferPlan = current.getTransferPlan().orElseThrow();
        Set<Integer> changedShards = transferPlan.changedShards(assignment);

        boolean targetUnavailable =
                changedShards.stream()
                        .map(transferPlan.getTargetShardOwners()::get)
                        .distinct()
                        .anyMatch(
                                target -> {
                                    var status = activeReplicas.get(target);
                                    return status == null
                                            || status.getState()
                                                    != KubernetesReplicaMembership.ReplicaState
                                                            .READY;
                                });
        if (targetUnavailable) {
            missingSourceSinceNanos.clear();
            if (leadershipCurrent.getAsBoolean()) {
                executeMutationIfCurrent(
                        leadershipCurrent,
                        () ->
                                assignmentStore.resolveTransfer(
                                        current,
                                        new ShardAssignment(
                                                transferPlan.getGeneration(),
                                                assignment.getLogicalShardCount(),
                                                assignment.getShardOwners())));
            }
            return;
        }

        boolean allSourcesDrained =
                changedShards.stream()
                        .map(assignment::ownerOf)
                        .distinct()
                        .allMatch(
                                source -> {
                                    var status = activeReplicas.get(source);
                                    if (status == null) {
                                        return sourceMissingBeyondQuarantine(source);
                                    }
                                    missingSourceSinceNanos.remove(source);
                                    return status.getDrainedGeneration()
                                            == transferPlan.getGeneration();
                                });
        if (allSourcesDrained) {
            missingSourceSinceNanos.clear();
            if (leadershipCurrent.getAsBoolean()) {
                executeMutationIfCurrent(
                        leadershipCurrent,
                        () ->
                                assignmentStore.resolveTransfer(
                                        current, transferPlan.targetAssignment(assignment)));
            }
        }
    }

    private boolean sourceMissingBeyondQuarantine(String source) {
        long now = nanoTime.getAsLong();
        long missingSince = missingSourceSinceNanos.computeIfAbsent(source, ignored -> now);
        if (now - missingSince < configuration.getLeaseDuration().toNanos()) {
            return false;
        }
        return client.pods().inNamespace(identity.getNamespace()).withName(source).get() == null;
    }

    private void reconcileAssignmentSafely(long expectedLeadershipEpoch) {
        if (!isLeadershipCurrent(expectedLeadershipEpoch)) {
            return;
        }
        try {
            reconcileAssignment(() -> isLeadershipCurrent(expectedLeadershipEpoch));
        } catch (Exception e) {
            if (isLeadershipCurrent(expectedLeadershipEpoch)) {
                LOG.warn("Failed to update reconciliation shard assignment.", e);
            } else {
                LOG.debug("Ignoring coordinator reconciliation failure after leadership loss.", e);
            }
        }
    }

    private boolean isLeadershipCurrent(long expectedLeadershipEpoch) {
        return !closed && leading && leadershipEpoch == expectedLeadershipEpoch;
    }

    private <T> Optional<T> executeMutationIfCurrent(
            BooleanSupplier leadershipCurrent, Supplier<T> mutation) {
        synchronized (assignmentMutationLock) {
            if (!leadershipCurrent.getAsBoolean()) {
                return Optional.empty();
            }
            return Optional.of(mutation.get());
        }
    }

    public boolean isLeading() {
        return leading;
    }

    @Override
    public void close() {
        CompletableFuture<?> future;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            future = electionFuture;
            electionFuture = null;
            leaderElector = null;
        }
        onStopLeading();
        if (future != null) {
            future.cancel(true);
        }
        if (shutdownExecutor) {
            executor.shutdownNow();
        }
    }
}
