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

import io.fabric8.kubernetes.client.http.AsyncBody;
import io.fabric8.kubernetes.client.http.BasicBuilder;
import io.fabric8.kubernetes.client.http.HttpRequest;
import io.fabric8.kubernetes.client.http.HttpResponse;
import io.fabric8.kubernetes.client.http.Interceptor;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Revalidates shard ownership immediately before Kubernetes mutations are sent. */
public class KubernetesMutationFencing implements Interceptor, AutoCloseable {

    private static final Set<String> MUTATING_METHODS = Set.of("POST", "PUT", "PATCH", "DELETE");
    private static final Duration ACTIVE_GUARD_RETENTION = Duration.ofMinutes(30);
    private static final Duration TOMBSTONE_RETENTION = Duration.ofMinutes(30);
    private static final int MAX_REQUEST_BINDINGS = 10_000;
    private static final int MAX_REQUEST_IDS_PER_BINDING = 64;
    static final String GUARD_HEADER = "X-Flink-Operator-Reconciliation-Guard";

    private final ConcurrentMap<String, RequestBinding> requestBindings = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, RequestBinding> requestIdBindings = new ConcurrentHashMap<>();
    private final Semaphore requestBindingCapacity;
    private final int maxRequestIdsPerBinding;
    private final ScheduledThreadPoolExecutor cleanupExecutor;
    private final AtomicBoolean closed = new AtomicBoolean();

    public KubernetesMutationFencing() {
        this(MAX_REQUEST_BINDINGS, MAX_REQUEST_IDS_PER_BINDING);
    }

    KubernetesMutationFencing(int maxRequestBindings) {
        this(maxRequestBindings, MAX_REQUEST_IDS_PER_BINDING);
    }

    KubernetesMutationFencing(int maxRequestBindings, int maxRequestIdsPerBinding) {
        if (maxRequestBindings <= 0 || maxRequestIdsPerBinding <= 0) {
            throw new IllegalArgumentException("maxRequestBindings must be larger than zero.");
        }
        requestBindingCapacity = new Semaphore(maxRequestBindings);
        this.maxRequestIdsPerBinding = maxRequestIdsPerBinding;
        cleanupExecutor = createCleanupExecutor();
    }

    @Override
    public void before(BasicBuilder builder, HttpRequest request, RequestTags tags) {
        if (MUTATING_METHODS.contains(request.method().toUpperCase(java.util.Locale.ROOT))) {
            ensureOpen();
            String token = request.header(GUARD_HEADER);
            UUID requestId = request.id();
            RequestBinding binding =
                    token != null
                            ? requestBindings.get(token)
                            : requestId == null ? null : requestIdBindings.get(requestId);
            if (binding != null) {
                binding.bind(requestId);
                binding.getGuard().validate();
                if (token == null) {
                    builder.setHeader(GUARD_HEADER, binding.getToken());
                }
                return;
            }
            if (token != null) {
                throw new StaleShardOwnershipException(
                        "A retried Kubernetes mutation no longer has an active reconciliation guard.");
            }
            ReconciliationGuard guard = ReconciliationMutationGuard.current();
            if (guard == null) {
                throw new StaleShardOwnershipException(
                        "Kubernetes mutation requires an active reconciliation guard.");
            }
            guard.validate();
            binding = admitBinding(guard);
            try {
                binding.bind(requestId);
                builder.setHeader(GUARD_HEADER, binding.getToken());
                scheduleCleanup(binding);
            } catch (RuntimeException admissionFailure) {
                removeBinding(binding);
                throw admissionFailure;
            }
        }
    }

    @Override
    public void after(
            HttpRequest request,
            HttpResponse<?> response,
            AsyncBody.Consumer<List<ByteBuffer>> consumer) {
        if (response.isSuccessful()) {
            forgetGuard(request);
        }
    }

    @Override
    public void afterConnectionFailure(HttpRequest request, Throwable failure) {
        // Keep the request-id binding for a possible Fabric8 retry. The bounded cleanup scheduled
        // at admission removes it if the request is not retried.
    }

    @Override
    public CompletableFuture<Boolean> afterFailure(
            BasicBuilder builder, HttpResponse<?> response, RequestTags tags) {
        validateRetry(response.request());
        return CompletableFuture.completedFuture(false);
    }

    public Interceptor fenceDirectRetries(Interceptor delegate) {
        return new RetryFencingInterceptor(delegate);
    }

    private void validateRetry(HttpRequest request) {
        if (!MUTATING_METHODS.contains(request.method().toUpperCase(java.util.Locale.ROOT))) {
            return;
        }
        ensureOpen();
        RequestBinding binding = boundBinding(request);
        if (binding != null) {
            binding.getGuard().validate();
        }
    }

    private RequestBinding boundBinding(HttpRequest request) {
        String token = request.header(GUARD_HEADER);
        if (token != null) {
            RequestBinding binding = requestBindings.get(token);
            if (binding == null) {
                throw new StaleShardOwnershipException(
                        "A retried Kubernetes mutation no longer has an active reconciliation guard.");
            }
            binding.bind(request.id());
            return binding;
        }
        UUID requestId = request.id();
        return requestId == null ? null : requestIdBindings.get(requestId);
    }

    private void forgetGuard(HttpRequest request) {
        RequestBinding binding = null;
        String requestToken = request.header(GUARD_HEADER);
        if (requestToken != null) {
            binding = requestBindings.get(requestToken);
        }
        if (binding == null && request.id() != null) {
            binding = requestIdBindings.get(request.id());
        }
        if (binding != null) {
            removeBinding(binding);
        }
    }

    private void scheduleCleanup(RequestBinding binding) {
        try {
            ScheduledFuture<?> releaseTask =
                    cleanupExecutor.schedule(
                            () -> releaseGuardReferences(binding),
                            ACTIVE_GUARD_RETENTION.toMillis(),
                            TimeUnit.MILLISECONDS);
            ScheduledFuture<?> removalTask =
                    cleanupExecutor.schedule(
                            () -> removeBinding(binding),
                            ACTIVE_GUARD_RETENTION.plus(TOMBSTONE_RETENTION).toMillis(),
                            TimeUnit.MILLISECONDS);
            binding.setCleanupTasks(releaseTask, removalTask);
        } catch (RejectedExecutionException cleanupRejected) {
            removeBinding(binding);
            var fencingClosed =
                    new StaleShardOwnershipException(
                            "Kubernetes mutation fencing has already been closed.");
            fencingClosed.initCause(cleanupRejected);
            throw fencingClosed;
        }
    }

    private static ScheduledThreadPoolExecutor createCleanupExecutor() {
        ScheduledThreadPoolExecutor executor =
                new ScheduledThreadPoolExecutor(
                        1,
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable, "flink-kubernetes-mutation-fencing-cleanup");
                            thread.setDaemon(true);
                            return thread;
                        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private RequestBinding admitBinding(ReconciliationGuard guard) {
        ensureOpen();
        if (!requestBindingCapacity.tryAcquire()) {
            throw new StaleShardOwnershipException(
                    "Kubernetes mutation fencing capacity is exhausted.");
        }
        while (true) {
            RequestBinding binding = new RequestBinding(UUID.randomUUID().toString(), guard);
            if (requestBindings.putIfAbsent(binding.getToken(), binding) == null) {
                if (closed.get()) {
                    removeBinding(binding);
                    ensureOpen();
                }
                return binding;
            }
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new StaleShardOwnershipException(
                    "Kubernetes mutation fencing has already been closed.");
        }
    }

    private void releaseGuardReferences(RequestBinding binding) {
        if (requestBindings.get(binding.getToken()) == binding) {
            binding.releaseGuard();
        }
    }

    private void removeBinding(RequestBinding binding) {
        if (requestBindings.remove(binding.getToken(), binding)) {
            binding.remove().forEach(id -> requestIdBindings.remove(id, binding));
            requestBindingCapacity.release();
        }
    }

    void releaseGuardReferences(UUID requestId) {
        RequestBinding binding = requestIdBindings.get(requestId);
        if (binding != null) {
            releaseGuardReferences(binding);
        }
    }

    void expireBinding(UUID requestId) {
        RequestBinding binding = requestIdBindings.get(requestId);
        if (binding != null) {
            removeBinding(binding);
        }
    }

    boolean hasRequestBinding(UUID requestId) {
        return requestIdBindings.containsKey(requestId);
    }

    int pendingCleanupTaskCount() {
        return cleanupExecutor.getQueue().size();
    }

    boolean isCleanupExecutorShutdown() {
        return cleanupExecutor.isShutdown();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        requestBindings.values().forEach(this::removeBinding);
        cleanupExecutor.shutdownNow();
    }

    private class RequestBinding {

        private final String token;
        private final Set<UUID> requestIds = new HashSet<>();
        private ReconciliationGuard guard;
        private ScheduledFuture<?> releaseTask;
        private ScheduledFuture<?> removalTask;
        private boolean removed;

        private RequestBinding(String token, ReconciliationGuard guard) {
            this.token = token;
            this.guard = guard;
        }

        private String getToken() {
            return token;
        }

        private synchronized ReconciliationGuard getGuard() {
            return guard;
        }

        private synchronized void bind(UUID requestId) {
            if (removed) {
                throw new StaleShardOwnershipException(
                        "A retried Kubernetes mutation no longer has an active reconciliation guard.");
            }
            if (requestId != null) {
                if (!requestIds.contains(requestId)
                        && requestIds.size() >= maxRequestIdsPerBinding) {
                    throw new StaleShardOwnershipException(
                            "Kubernetes mutation retry binding capacity is exhausted.");
                }
                requestIds.add(requestId);
                requestIdBindings.put(requestId, this);
            }
        }

        private synchronized void releaseGuard() {
            guard = ReconciliationGuard.REJECTED;
        }

        private synchronized void setCleanupTasks(
                ScheduledFuture<?> releaseTask, ScheduledFuture<?> removalTask) {
            if (removed) {
                releaseTask.cancel(false);
                removalTask.cancel(false);
                return;
            }
            this.releaseTask = releaseTask;
            this.removalTask = removalTask;
        }

        private synchronized Set<UUID> remove() {
            removed = true;
            guard = ReconciliationGuard.REJECTED;
            if (releaseTask != null) {
                releaseTask.cancel(false);
            }
            if (removalTask != null) {
                removalTask.cancel(false);
            }
            Set<UUID> boundRequestIds = Set.copyOf(requestIds);
            requestIds.clear();
            return boundRequestIds;
        }
    }

    private class RetryFencingInterceptor implements Interceptor {

        private final Interceptor delegate;

        private RetryFencingInterceptor(Interceptor delegate) {
            this.delegate = delegate;
        }

        @Override
        public void before(BasicBuilder builder, HttpRequest request, RequestTags tags) {
            delegate.before(builder, request, tags);
        }

        @Override
        public void after(
                HttpRequest request,
                HttpResponse<?> response,
                AsyncBody.Consumer<List<ByteBuffer>> consumer) {
            delegate.after(request, response, consumer);
        }

        @Override
        public AsyncBody.Consumer<List<ByteBuffer>> consumer(
                AsyncBody.Consumer<List<ByteBuffer>> consumer, HttpRequest request) {
            return delegate.consumer(consumer, request);
        }

        @Override
        public CompletableFuture<Boolean> afterFailure(
                BasicBuilder builder, HttpResponse<?> response, RequestTags tags) {
            return delegate.afterFailure(builder, response, tags)
                    .thenApply(
                            retry -> {
                                if (Boolean.TRUE.equals(retry)) {
                                    validateRetry(response.request());
                                }
                                return retry;
                            });
        }

        @Override
        public void afterConnectionFailure(HttpRequest request, Throwable failure) {
            delegate.afterConnectionFailure(request, failure);
        }
    }
}
