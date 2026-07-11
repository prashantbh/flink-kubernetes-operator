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

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.coordination.v1.Lease;
import io.fabric8.kubernetes.api.model.coordination.v1.LeaseBuilder;
import io.fabric8.kubernetes.api.model.coordination.v1.LeaseSpecBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Maintains and discovers active operator replica membership through Kubernetes Leases. */
public class KubernetesReplicaMembership implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KubernetesReplicaMembership.class);

    static final String LABEL_OPERATOR_NAME = "flink.apache.org/operator-name";
    static final String LABEL_COMPONENT = "flink.apache.org/component";
    static final String LABEL_COMPONENT_VALUE = "reconciliation-sharding-member";
    static final String ANNOTATION_STATE = "flink.apache.org/reconciliation-sharding-state";

    private final KubernetesClient client;
    private final ReplicaIdentity identity;
    private final Duration leaseDuration;
    private final Clock clock;
    private final ScheduledExecutorService executor;
    private final boolean shutdownExecutor;

    private ReplicaState state = ReplicaState.READY;
    private ScheduledFuture<?> heartbeatFuture;
    private boolean closed;

    public KubernetesReplicaMembership(
            KubernetesClient client, ReplicaIdentity identity, Duration leaseDuration) {
        this(
                client,
                identity,
                leaseDuration,
                Clock.systemUTC(),
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("reconciliation-sharding-membership")),
                true);
    }

    KubernetesReplicaMembership(
            KubernetesClient client,
            ReplicaIdentity identity,
            Duration leaseDuration,
            Clock clock,
            ScheduledExecutorService executor,
            boolean shutdownExecutor) {
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("Lease duration must be greater than zero.");
        }
        this.client = client;
        this.identity = identity;
        this.leaseDuration = leaseDuration;
        this.clock = clock;
        this.executor = executor;
        this.shutdownExecutor = shutdownExecutor;
    }

    /**
     * Starts heartbeating this replica as ready. Call this only after controller caches have
     * synchronized.
     */
    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("Replica membership has already been closed.");
        }
        if (heartbeatFuture != null) {
            throw new IllegalStateException("Replica membership has already been started.");
        }
        heartbeat();
        long heartbeatIntervalMillis = Math.max(1, leaseDuration.toMillis() / 3);
        heartbeatFuture =
                executor.scheduleWithFixedDelay(
                        this::heartbeatSafely,
                        heartbeatIntervalMillis,
                        heartbeatIntervalMillis,
                        TimeUnit.MILLISECONDS);
    }

    public synchronized void markReady() {
        updateState(ReplicaState.READY);
    }

    public synchronized void markDraining() {
        updateState(ReplicaState.DRAINING);
    }

    public Map<String, ReplicaState> getActiveReplicas() {
        Instant now = clock.instant();
        Map<String, ReplicaState> activeReplicas = new TreeMap<>();
        for (Lease lease :
                client.leases()
                        .inNamespace(identity.getNamespace())
                        .withLabel(LABEL_OPERATOR_NAME, identity.getOperatorName())
                        .withLabel(LABEL_COMPONENT, LABEL_COMPONENT_VALUE)
                        .list()
                        .getItems()) {
            var replicaState = replicaState(lease, now);
            if (replicaState.isPresent()) {
                activeReplicas.put(lease.getSpec().getHolderIdentity(), replicaState.get());
            } else if (isExpired(lease, now)) {
                deleteExpiredLease(lease);
            }
        }
        return Collections.unmodifiableMap(activeReplicas);
    }

    synchronized void heartbeat() {
        if (closed) {
            return;
        }
        var resource =
                client.leases()
                        .inNamespace(identity.getNamespace())
                        .withName(identity.membershipLeaseName());
        Lease current = resource.get();
        Lease desired = buildLease(current);
        if (current == null) {
            resource.create(desired);
        } else {
            client.resource(desired)
                    .lockResourceVersion(current.getMetadata().getResourceVersion())
                    .update();
        }
    }

    private synchronized void updateState(ReplicaState newState) {
        state = newState;
        if (heartbeatFuture != null) {
            heartbeat();
        }
    }

    private void heartbeatSafely() {
        try {
            heartbeat();
        } catch (Exception e) {
            LOG.warn("Failed to renew reconciliation membership Lease.", e);
        }
    }

    private Lease buildLease(Lease current) {
        ZonedDateTime now = ZonedDateTime.ofInstant(clock.instant(), ZoneOffset.UTC);
        ZonedDateTime acquireTime =
                current == null
                                || current.getSpec() == null
                                || current.getSpec().getAcquireTime() == null
                        ? now
                        : current.getSpec().getAcquireTime();

        var metadataBuilder =
                current == null
                        ? new ObjectMetaBuilder()
                        : new ObjectMetaBuilder(current.getMetadata());
        metadataBuilder
                .withName(identity.membershipLeaseName())
                .withNamespace(identity.getNamespace())
                .addToLabels(LABEL_OPERATOR_NAME, identity.getOperatorName())
                .addToLabels(LABEL_COMPONENT, LABEL_COMPONENT_VALUE)
                .addToAnnotations(ANNOTATION_STATE, state.name());

        var specBuilder =
                current == null || current.getSpec() == null
                        ? new LeaseSpecBuilder()
                        : new LeaseSpecBuilder(current.getSpec());
        specBuilder
                .withHolderIdentity(identity.getReplicaId())
                .withLeaseDurationSeconds(leaseDurationSeconds())
                .withAcquireTime(acquireTime)
                .withRenewTime(now);

        return new LeaseBuilder()
                .withMetadata(metadataBuilder.build())
                .withSpec(specBuilder.build())
                .build();
    }

    private int leaseDurationSeconds() {
        long seconds = Math.max(1, (leaseDuration.toMillis() + 999) / 1000);
        return Math.toIntExact(seconds);
    }

    private static Optional<ReplicaState> replicaState(Lease lease, Instant now) {
        if (lease.getSpec() == null
                || lease.getSpec().getHolderIdentity() == null
                || lease.getSpec().getHolderIdentity().trim().isEmpty()
                || lease.getSpec().getRenewTime() == null
                || lease.getSpec().getLeaseDurationSeconds() == null
                || lease.getSpec().getLeaseDurationSeconds() <= 0) {
            return java.util.Optional.empty();
        }

        Instant expiresAt =
                lease.getSpec()
                        .getRenewTime()
                        .plusSeconds(lease.getSpec().getLeaseDurationSeconds())
                        .toInstant();
        if (!expiresAt.isAfter(now)
                || lease.getMetadata() == null
                || lease.getMetadata().getAnnotations() == null) {
            return java.util.Optional.empty();
        }

        String state = lease.getMetadata().getAnnotations().get(ANNOTATION_STATE);
        try {
            return Optional.of(ReplicaState.valueOf(state));
        } catch (IllegalArgumentException | NullPointerException ignored) {
            return Optional.empty();
        }
    }

    private static boolean isExpired(Lease lease, Instant now) {
        return lease.getSpec() != null
                && lease.getSpec().getRenewTime() != null
                && lease.getSpec().getLeaseDurationSeconds() != null
                && lease.getSpec().getLeaseDurationSeconds() > 0
                && !lease.getSpec()
                        .getRenewTime()
                        .plusSeconds(lease.getSpec().getLeaseDurationSeconds())
                        .toInstant()
                        .isAfter(now);
    }

    private void deleteExpiredLease(Lease lease) {
        if (lease.getMetadata() == null
                || lease.getMetadata().getName() == null
                || lease.getMetadata().getResourceVersion() == null) {
            return;
        }
        String leaseName = lease.getMetadata().getName();
        try {
            client.resource(lease)
                    .lockResourceVersion(lease.getMetadata().getResourceVersion())
                    .delete();
        } catch (Exception e) {
            LOG.debug("Failed to delete expired reconciliation membership Lease {}.", leaseName, e);
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
            heartbeatFuture = null;
        }
        try {
            client.leases()
                    .inNamespace(identity.getNamespace())
                    .withName(identity.membershipLeaseName())
                    .delete();
        } catch (Exception e) {
            LOG.warn("Failed to delete reconciliation membership Lease during shutdown.", e);
        }
        if (shutdownExecutor) {
            executor.shutdownNow();
        }
    }

    /** Membership state advertised by a live operator replica. */
    public enum ReplicaState {
        READY,
        DRAINING
    }
}
