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
import lombok.Value;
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
    static final String ANNOTATION_PROTOCOL_VERSION =
            "flink.apache.org/reconciliation-sharding-protocol-version";
    static final String ANNOTATION_DRAINED_GENERATION =
            "flink.apache.org/reconciliation-sharding-drained-generation";
    static final int PROTOCOL_VERSION = 1;

    private final KubernetesClient client;
    private final ReplicaIdentity identity;
    private final Duration leaseDuration;
    private final Clock clock;
    private final ScheduledExecutorService heartbeatExecutor;
    private final ScheduledExecutorService watchdogExecutor;
    private final boolean shutdownExecutors;

    private ReplicaState state = ReplicaState.READY;
    private long drainedGeneration;
    private Instant lastSuccessfulHeartbeat;
    private Lease lastSuccessfulLease;
    private Runnable leaseLostListener = () -> {};
    private ScheduledFuture<?> heartbeatFuture;
    private ScheduledFuture<?> expiryWatchdogFuture;
    private long expiryWatchdogGeneration;
    private boolean started;
    private boolean heartbeatInProgress;
    private boolean leaseLossReported;
    private boolean closed;

    public KubernetesReplicaMembership(
            KubernetesClient client, ReplicaIdentity identity, Duration leaseDuration) {
        this(
                client,
                identity,
                leaseDuration,
                Clock.systemUTC(),
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("reconciliation-sharding-membership-heartbeat")),
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("reconciliation-sharding-membership-watchdog")),
                true);
    }

    KubernetesReplicaMembership(
            KubernetesClient client,
            ReplicaIdentity identity,
            Duration leaseDuration,
            Clock clock,
            ScheduledExecutorService executor,
            boolean shutdownExecutor) {
        this(client, identity, leaseDuration, clock, executor, executor, shutdownExecutor);
    }

    KubernetesReplicaMembership(
            KubernetesClient client,
            ReplicaIdentity identity,
            Duration leaseDuration,
            Clock clock,
            ScheduledExecutorService heartbeatExecutor,
            ScheduledExecutorService watchdogExecutor,
            boolean shutdownExecutors) {
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("Lease duration must be greater than zero.");
        }
        this.client = client;
        this.identity = identity;
        this.leaseDuration = leaseDuration;
        this.clock = clock;
        this.heartbeatExecutor = heartbeatExecutor;
        this.watchdogExecutor = watchdogExecutor;
        this.shutdownExecutors = shutdownExecutors;
    }

    /**
     * Starts heartbeating this replica through the rollout barrier. Call this only after controller
     * caches have synchronized.
     */
    public void start() {
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("Replica membership has already been closed.");
            }
            if (started) {
                throw new IllegalStateException("Replica membership has already been started.");
            }
            started = true;
            // Joining replicas do not become assignment targets until all active memberships
            // advertise a compatible protocol version.
            if (state != ReplicaState.DRAINING) {
                state = ReplicaState.JOINING;
            }
        }
        heartbeat();
        long heartbeatIntervalMillis = Math.max(1, leaseDuration.toMillis() / 3);
        synchronized (this) {
            if (!closed && !leaseLossReported) {
                heartbeatFuture =
                        heartbeatExecutor.scheduleWithFixedDelay(
                                this::heartbeatSafely,
                                heartbeatIntervalMillis,
                                heartbeatIntervalMillis,
                                TimeUnit.MILLISECONDS);
            }
        }
        promoteJoiningReplicaIfCompatible();
    }

    public void markReady() {
        updateState(ReplicaState.READY);
    }

    public void markDraining() {
        updateState(ReplicaState.DRAINING);
    }

    public void publishDrainedGeneration(long generation) {
        boolean heartbeat;
        synchronized (this) {
            if (generation <= drainedGeneration) {
                return;
            }
            drainedGeneration = generation;
            heartbeat = heartbeatFuture != null;
        }
        if (heartbeat) {
            heartbeatSafely();
        }
    }

    public synchronized void setLeaseLostListener(Runnable leaseLostListener) {
        if (started) {
            throw new IllegalStateException(
                    "Lease-loss listener must be configured before membership starts.");
        }
        this.leaseLostListener =
                java.util.Objects.requireNonNull(leaseLostListener, "leaseLostListener");
    }

    public Map<String, ReplicaState> getActiveReplicas() {
        Map<String, ReplicaState> activeReplicas = new TreeMap<>();
        getActiveReplicaStatuses()
                .forEach((replicaId, status) -> activeReplicas.put(replicaId, status.getState()));
        return Collections.unmodifiableMap(activeReplicas);
    }

    public Map<String, ReplicaStatus> getActiveReplicaStatuses() {
        Instant now = clock.instant();
        Map<String, ReplicaStatus> activeReplicas = new TreeMap<>();
        for (Lease lease :
                client.leases()
                        .inNamespace(identity.getNamespace())
                        .withLabel(LABEL_OPERATOR_NAME, identity.getOperatorName())
                        .withLabel(LABEL_COMPONENT, LABEL_COMPONENT_VALUE)
                        .list()
                        .getItems()) {
            var replicaStatus = replicaStatus(lease, now);
            if (replicaStatus.isPresent()) {
                activeReplicas.put(lease.getSpec().getHolderIdentity(), replicaStatus.get());
            }
        }
        return Collections.unmodifiableMap(activeReplicas);
    }

    /** Deletes expired replica Leases. This must only be invoked by the elected coordinator. */
    public void reapExpiredReplicaLeases() {
        Instant now = clock.instant();
        client
                .leases()
                .inNamespace(identity.getNamespace())
                .withLabel(LABEL_OPERATOR_NAME, identity.getOperatorName())
                .withLabel(LABEL_COMPONENT, LABEL_COMPONENT_VALUE)
                .list()
                .getItems()
                .stream()
                .filter(lease -> isExpired(lease, now))
                .forEach(this::deleteExpiredLease);
    }

    public boolean hasOtherReadyReplica() {
        return getActiveReplicaStatuses().entrySet().stream()
                .anyMatch(
                        entry ->
                                !entry.getKey().equals(identity.getReplicaId())
                                        && entry.getValue().getState() == ReplicaState.READY);
    }

    void heartbeat() {
        Runnable continuityLost = null;
        synchronized (this) {
            if (closed || leaseLossReported) {
                return;
            }
            if (isLocalLeaseExpired()) {
                continuityLost = markLeaseLost();
            } else if (heartbeatInProgress) {
                return;
            } else {
                heartbeatInProgress = true;
            }
        }
        if (continuityLost != null) {
            continuityLost.run();
            return;
        }

        Runnable postUpdateLeaseLoss = null;
        try {
            var resource =
                    client.leases()
                            .inNamespace(identity.getNamespace())
                            .withName(identity.membershipLeaseName());
            Lease current = resource.get();
            reportLeaseLossIfExpired();
            Lease desired;
            synchronized (this) {
                if (closed || leaseLossReported) {
                    return;
                }
                desired = buildLease(current);
            }
            Lease persisted =
                    current == null
                            ? resource.create(desired)
                            : client.resource(desired)
                                    .lockResourceVersion(current.getMetadata().getResourceVersion())
                                    .update();
            postUpdateLeaseLoss = processPersistedHeartbeat(persisted);
        } finally {
            synchronized (this) {
                heartbeatInProgress = false;
            }
            if (postUpdateLeaseLoss != null) {
                postUpdateLeaseLoss.run();
            }
        }
    }

    private void updateState(ReplicaState newState) {
        boolean heartbeat;
        synchronized (this) {
            state = newState;
            heartbeat = heartbeatFuture != null;
        }
        if (heartbeat) {
            heartbeat();
        }
    }

    void heartbeatSafely() {
        try {
            heartbeat();
            promoteJoiningReplicaIfCompatible();
        } catch (Exception e) {
            LOG.warn("Failed to renew reconciliation membership Lease.", e);
            reportLeaseLossIfExpired();
        }
    }

    void reportLeaseLossIfExpired() {
        Runnable continuityLost = null;
        synchronized (this) {
            if (closed || leaseLossReported || !isLocalLeaseExpired()) {
                return;
            }
            continuityLost = markLeaseLost();
        }
        continuityLost.run();
    }

    private Runnable markLeaseLost() {
        leaseLossReported = true;
        state = ReplicaState.DRAINING;
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
            heartbeatFuture = null;
        }
        cancelExpiryWatchdog();
        return leaseLostListener;
    }

    synchronized Runnable recordSuccessfulHeartbeat(Lease persisted) {
        if (closed || leaseLossReported) {
            return null;
        }
        lastSuccessfulHeartbeat = persisted.getSpec().getRenewTime().toInstant();
        lastSuccessfulLease = persisted;
        return isLocalLeaseExpired() ? markLeaseLost() : null;
    }

    Runnable processPersistedHeartbeat(Lease persisted) {
        Runnable leaseLoss = recordSuccessfulHeartbeat(persisted);
        boolean discardPersistedLease;
        synchronized (this) {
            discardPersistedLease = closed || leaseLossReported;
        }
        if (discardPersistedLease) {
            deleteLeaseBestEffort(persisted);
        } else {
            scheduleExpiryWatchdog();
        }
        return leaseLoss;
    }

    void scheduleExpiryWatchdog() {
        long delayMillis;
        long scheduledGeneration;
        synchronized (this) {
            if (closed || leaseLossReported || lastSuccessfulHeartbeat == null) {
                return;
            }
            cancelExpiryWatchdog();
            long remainingNanos =
                    Duration.between(clock.instant(), lastSuccessfulHeartbeat.plus(leaseDuration))
                            .toNanos();
            delayMillis =
                    remainingNanos <= 0 ? 0 : Math.max(1, (remainingNanos + 999_999) / 1_000_000);
            scheduledGeneration = ++expiryWatchdogGeneration;
            expiryWatchdogFuture =
                    watchdogExecutor.schedule(
                            () -> runExpiryWatchdog(scheduledGeneration),
                            delayMillis,
                            TimeUnit.MILLISECONDS);
        }
    }

    private void runExpiryWatchdog(long scheduledGeneration) {
        synchronized (this) {
            if (scheduledGeneration != expiryWatchdogGeneration) {
                return;
            }
            expiryWatchdogFuture = null;
        }
        reportLeaseLossIfExpired();
    }

    private void cancelExpiryWatchdog() {
        expiryWatchdogGeneration++;
        if (expiryWatchdogFuture != null) {
            expiryWatchdogFuture.cancel(false);
            expiryWatchdogFuture = null;
        }
    }

    private void promoteJoiningReplicaIfCompatible() {
        synchronized (this) {
            if (closed || leaseLossReported || state != ReplicaState.JOINING) {
                return;
            }
        }
        boolean compatible =
                getActiveReplicaStatuses().values().stream()
                        .allMatch(status -> status.getProtocolVersion() >= PROTOCOL_VERSION);
        if (compatible) {
            updateState(ReplicaState.READY);
        }
    }

    private boolean isLocalLeaseExpired() {
        return lastSuccessfulHeartbeat != null
                && !clock.instant().isBefore(lastSuccessfulHeartbeat.plus(leaseDuration));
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
                .addToAnnotations(ANNOTATION_STATE, state.name())
                .addToAnnotations(ANNOTATION_PROTOCOL_VERSION, String.valueOf(PROTOCOL_VERSION))
                .addToAnnotations(ANNOTATION_DRAINED_GENERATION, String.valueOf(drainedGeneration));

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

    private static Optional<ReplicaStatus> replicaStatus(Lease lease, Instant now) {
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
        if (!expiresAt.isAfter(now) || lease.getMetadata() == null) {
            return java.util.Optional.empty();
        }

        Map<String, String> annotations =
                Optional.ofNullable(lease.getMetadata().getAnnotations()).orElse(Map.of());
        String state = annotations.get(ANNOTATION_STATE);
        try {
            int protocolVersion =
                    parseNonNegativeInt(annotations.get(ANNOTATION_PROTOCOL_VERSION), 0);
            long drainedGeneration =
                    parseNonNegativeLong(annotations.get(ANNOTATION_DRAINED_GENERATION), 0);
            ReplicaState replicaState = ReplicaState.valueOf(state);
            if (replicaState == ReplicaState.INCOMPATIBLE || protocolVersion == 0) {
                return Optional.of(new ReplicaStatus(ReplicaState.INCOMPATIBLE, 0, 0));
            }
            return Optional.of(new ReplicaStatus(replicaState, protocolVersion, drainedGeneration));
        } catch (IllegalArgumentException | NullPointerException ignored) {
            return Optional.of(new ReplicaStatus(ReplicaState.INCOMPATIBLE, 0, 0));
        }
    }

    private static int parseNonNegativeInt(String value, int defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        int parsed = Integer.parseInt(value);
        if (parsed < 0) {
            throw new IllegalArgumentException("Value must not be negative.");
        }
        return parsed;
    }

    private static long parseNonNegativeLong(String value, long defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        long parsed = Long.parseLong(value);
        if (parsed < 0) {
            throw new IllegalArgumentException("Value must not be negative.");
        }
        return parsed;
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
    public void close() {
        Lease leaseToDelete;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            leaseToDelete = lastSuccessfulLease;
            if (heartbeatFuture != null) {
                heartbeatFuture.cancel(false);
                heartbeatFuture = null;
            }
            cancelExpiryWatchdog();
        }
        if (shutdownExecutors) {
            heartbeatExecutor.shutdownNow();
            if (watchdogExecutor != heartbeatExecutor) {
                watchdogExecutor.shutdownNow();
            }
        }
        if (leaseToDelete != null) {
            deleteLeaseBestEffort(leaseToDelete);
        }
    }

    private void deleteLeaseBestEffort(Lease lease) {
        try {
            client.resource(lease)
                    .lockResourceVersion(lease.getMetadata().getResourceVersion())
                    .delete();
        } catch (Exception e) {
            LOG.warn("Failed to delete reconciliation membership Lease during shutdown.", e);
        }
    }

    /** Membership state advertised by a live operator replica. */
    public enum ReplicaState {
        JOINING,
        READY,
        DRAINING,
        INCOMPATIBLE
    }

    /** Parsed state advertised by one active replica membership Lease. */
    @Value
    public static class ReplicaStatus {
        ReplicaState state;
        int protocolVersion;
        long drainedGeneration;
    }
}
