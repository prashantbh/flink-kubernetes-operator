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
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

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
    private final Object coordinationLock = new Object();

    private volatile boolean leading;
    private LeaderElector leaderElector;
    private CompletableFuture<?> electionFuture;
    private ScheduledFuture<?> rebalanceFuture;
    private boolean started;
    private boolean closed;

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
                true);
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
        this.client = client;
        this.identity = identity;
        this.configuration = configuration;
        this.membership = membership;
        this.assignmentStore = assignmentStore;
        this.assignmentPlanner = assignmentPlanner;
        this.executor = executor;
        this.shutdownExecutor = shutdownExecutor;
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

    private synchronized void onElectionComplete(
            CompletableFuture<?> completedElection, Throwable error) {
        if (electionFuture != completedElection) {
            return;
        }
        leaderElector = null;
        electionFuture = null;
        onStopLeading();
        if (closed) {
            return;
        }
        if (error != null) {
            LOG.warn("Reconciliation shard coordinator election stopped unexpectedly.", error);
        }
        startLeaderElection();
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

    synchronized void onStartLeading() {
        if (closed || leading) {
            return;
        }
        leading = true;
        rebalanceFuture =
                executor.scheduleWithFixedDelay(
                        this::reconcileAssignmentSafely,
                        0,
                        configuration.getRebalanceInterval().toMillis(),
                        TimeUnit.MILLISECONDS);
    }

    void onStopLeading() {
        synchronized (this) {
            leading = false;
            if (rebalanceFuture != null) {
                rebalanceFuture.cancel(false);
                rebalanceFuture = null;
            }
        }
        synchronized (coordinationLock) {
            // Fence leadership loss against an in-progress assignment update.
        }
    }

    void reconcileAssignment() {
        Set<String> readyReplicas = new TreeSet<>();
        membership
                .getActiveReplicas()
                .forEach(
                        (replicaId, state) -> {
                            if (state == KubernetesReplicaMembership.ReplicaState.READY) {
                                readyReplicas.add(replicaId);
                            }
                        });
        if (readyReplicas.isEmpty()) {
            LOG.warn("No ready replicas are available for shard assignment.");
            return;
        }

        var current = assignmentStore.get();
        if (current.isEmpty()) {
            assignmentStore.create(
                    assignmentPlanner.initialAssignment(
                            1, configuration.getLogicalShardCount(), readyReplicas));
            return;
        }

        ShardAssignment currentAssignment = current.get().getAssignment();
        if (currentAssignment.getLogicalShardCount() != configuration.getLogicalShardCount()) {
            LOG.info(
                    "Deferring logical shard-count transition from {} to {}.",
                    currentAssignment.getLogicalShardCount(),
                    configuration.getLogicalShardCount());
            return;
        }

        ShardAssignment nextAssignment =
                assignmentPlanner.rebalance(
                        currentAssignment, currentAssignment.getGeneration() + 1, readyReplicas);
        if (!nextAssignment.getShardOwners().equals(currentAssignment.getShardOwners())) {
            assignmentStore.update(current.get(), nextAssignment);
        }
    }

    private void reconcileAssignmentSafely() {
        synchronized (coordinationLock) {
            if (!leading) {
                return;
            }
            try {
                reconcileAssignment();
            } catch (Exception e) {
                LOG.warn("Failed to update reconciliation shard assignment.", e);
            }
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
