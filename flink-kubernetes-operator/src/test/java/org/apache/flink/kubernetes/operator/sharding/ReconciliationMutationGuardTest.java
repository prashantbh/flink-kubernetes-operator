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

import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.client.http.BasicBuilder;
import io.fabric8.kubernetes.client.http.HttpClient;
import io.fabric8.kubernetes.client.http.HttpRequest;
import io.fabric8.kubernetes.client.http.HttpResponse;
import io.fabric8.kubernetes.client.http.Interceptor;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for reconciliation-scoped mutation fencing. */
class ReconciliationMutationGuardTest {

    private final List<KubernetesMutationFencing> mutationFencings = new ArrayList<>();

    @AfterEach
    void closeMutationFencings() {
        mutationFencings.forEach(KubernetesMutationFencing::close);
    }

    @Test
    void testInvalidGenerationRejectsMutation() {
        var delegate = new TestingGuard();
        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            ReconciliationMutationGuard.validateMutation();
            delegate.valid = false;
            assertThatThrownBy(ReconciliationMutationGuard::validateMutation)
                    .isInstanceOf(StaleShardOwnershipException.class);
        }

        ReconciliationMutationGuard.validateMutation();
    }

    @Test
    void testKubernetesInterceptorOnlyFencesMutations() {
        var interceptor = mutationFencing();
        var delegate = new TestingGuard();
        var method = new AtomicReference<>("GET");
        var request =
                (HttpRequest)
                        Proxy.newProxyInstance(
                                HttpRequest.class.getClassLoader(),
                                new Class<?>[] {HttpRequest.class},
                                (proxy, invokedMethod, args) ->
                                        invokedMethod.getName().equals("method")
                                                ? method.get()
                                                : null);
        delegate.valid = false;

        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            interceptor.before(null, request, null);

            method.set("PATCH");
            assertThatThrownBy(() -> interceptor.before(null, request, null))
                    .isInstanceOf(StaleShardOwnershipException.class);
        }
    }

    @Test
    void testKubernetesInterceptorRejectsMutationWithoutGuard() {
        var interceptor = mutationFencing();
        var request = request("PATCH", null, UUID.randomUUID());

        assertThatThrownBy(() -> interceptor.before(null, request, null))
                .isInstanceOf(StaleShardOwnershipException.class)
                .hasMessageContaining("active reconciliation guard");
    }

    @Test
    void testKubernetesRetryRetainsAndRevalidatesOriginalGuard() {
        var interceptor = mutationFencing();
        var delegate = new TestingGuard();
        var requestId = UUID.randomUUID();
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> proxy);
        var initialRequest = request("PATCH", null, requestId);

        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            interceptor.before(builder, initialRequest, null);
        }

        delegate.valid = false;
        assertThatThrownBy(
                        () -> interceptor.before(builder, request("PATCH", null, requestId), null))
                .isInstanceOf(StaleShardOwnershipException.class);
    }

    @Test
    void testInterceptorDrivenRetryRevalidatesBoundGuard() {
        var interceptor = mutationFencing();
        var delegate = new TestingGuard();
        var requestId = UUID.randomUUID();
        var request = request("PATCH", null, requestId);
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> proxy);

        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            interceptor.before(builder, request, null);
        }
        delegate.valid = false;
        var response =
                (HttpResponse<?>)
                        Proxy.newProxyInstance(
                                HttpResponse.class.getClassLoader(),
                                new Class<?>[] {HttpResponse.class},
                                (proxy, method, args) ->
                                        method.getName().equals("request") ? request : null);

        assertThatThrownBy(() -> interceptor.afterFailure(builder, response, null))
                .isInstanceOf(StaleShardOwnershipException.class);
    }

    @Test
    void testDirectInterceptorRetryRevalidatesBoundGuard() {
        var interceptor = mutationFencing();
        var delegate = new TestingGuard();
        var requestId = UUID.randomUUID();
        var request = request("PATCH", null, requestId);
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> proxy);
        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            interceptor.before(builder, request, null);
        }
        delegate.valid = false;
        var response =
                (HttpResponse<?>)
                        Proxy.newProxyInstance(
                                HttpResponse.class.getClassLoader(),
                                new Class<?>[] {HttpResponse.class},
                                (proxy, method, args) ->
                                        method.getName().equals("request") ? request : null);
        Interceptor retrying =
                new Interceptor() {
                    @Override
                    public CompletableFuture<Boolean> afterFailure(
                            BasicBuilder ignoredBuilder,
                            HttpResponse<?> ignoredResponse,
                            RequestTags ignoredTags) {
                        return CompletableFuture.completedFuture(true);
                    }
                };

        assertThatThrownBy(
                        () ->
                                interceptor
                                        .fenceDirectRetries(retrying)
                                        .afterFailure(builder, response, null)
                                        .join())
                .hasCauseInstanceOf(StaleShardOwnershipException.class);
    }

    @Test
    void testCleanupRetainsFailClosedRequestTombstone() {
        var interceptor = mutationFencing();
        var delegate = new TestingGuard();
        var requestId = UUID.randomUUID();
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> proxy);
        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            interceptor.before(builder, request("PATCH", null, requestId), null);
        }

        interceptor.releaseGuardReferences(requestId);

        assertThatThrownBy(
                        () -> interceptor.before(builder, request("PATCH", null, requestId), null))
                .isInstanceOf(StaleShardOwnershipException.class);

        interceptor.expireBinding(requestId);
        assertThat(interceptor.hasRequestBinding(requestId)).isFalse();
    }

    @Test
    void testSuccessfulCompletionRemovesOriginalRequestBinding() {
        var interceptor = mutationFencing();
        var delegate = new TestingGuard();
        var originalRequestId = UUID.randomUUID();
        var effectiveRequestId = UUID.randomUUID();
        var guardToken = new AtomicReference<String>();
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("setHeader")
                                            && KubernetesMutationFencing.GUARD_HEADER.equals(
                                                    args[0])) {
                                        guardToken.set((String) args[1]);
                                    }
                                    return proxy;
                                });
        try (var ignored = ReconciliationMutationGuard.activate(delegate)) {
            interceptor.before(builder, request("PATCH", null, originalRequestId), null);
        }
        assertThat(interceptor.hasRequestBinding(originalRequestId)).isTrue();
        assertThat(interceptor.pendingCleanupTaskCount()).isEqualTo(2);
        var response =
                (HttpResponse<?>)
                        Proxy.newProxyInstance(
                                HttpResponse.class.getClassLoader(),
                                new Class<?>[] {HttpResponse.class},
                                (proxy, method, args) ->
                                        method.getName().equals("isSuccessful") ? true : null);

        interceptor.after(request("PATCH", guardToken.get(), effectiveRequestId), response, null);

        assertThat(interceptor.hasRequestBinding(originalRequestId)).isFalse();
        assertThat(interceptor.pendingCleanupTaskCount()).isZero();
    }

    @Test
    void testRequestBindingCapacityFailsClosedAndRecoversAfterCompletion() {
        var interceptor = mutationFencing(1, 64);
        var guard = new TestingGuard();
        var firstRequest = request("PATCH", null, UUID.randomUUID());
        var secondRequest = request("PATCH", null, UUID.randomUUID());
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> proxy);

        try (var ignored = ReconciliationMutationGuard.activate(guard)) {
            interceptor.before(builder, firstRequest, null);
            assertThatThrownBy(() -> interceptor.before(builder, secondRequest, null))
                    .isInstanceOf(StaleShardOwnershipException.class)
                    .hasMessageContaining("capacity");
        }

        var success =
                (HttpResponse<?>)
                        Proxy.newProxyInstance(
                                HttpResponse.class.getClassLoader(),
                                new Class<?>[] {HttpResponse.class},
                                (proxy, method, args) ->
                                        method.getName().equals("isSuccessful") ? true : null);
        interceptor.after(firstRequest, success, null);

        try (var ignored = ReconciliationMutationGuard.activate(guard)) {
            interceptor.before(builder, secondRequest, null);
        }
    }

    @Test
    void testRetryRequestIdCapacityFailsClosed() {
        var interceptor = mutationFencing(1, 1);
        var guard = new TestingGuard();
        var guardToken = new AtomicReference<String>();
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("setHeader")
                                            && KubernetesMutationFencing.GUARD_HEADER.equals(
                                                    args[0])) {
                                        guardToken.set((String) args[1]);
                                    }
                                    return proxy;
                                });

        try (var ignored = ReconciliationMutationGuard.activate(guard)) {
            interceptor.before(builder, request("PATCH", null, UUID.randomUUID()), null);
        }

        assertThatThrownBy(
                        () ->
                                interceptor.before(
                                        builder,
                                        request("PATCH", guardToken.get(), UUID.randomUUID()),
                                        null))
                .isInstanceOf(StaleShardOwnershipException.class)
                .hasMessageContaining("capacity");
    }

    @Test
    void testStandardHttpClientDirectRetryIsFenced() throws Exception {
        var requestCount = new AtomicInteger();
        var server = testServer(requestCount, false);
        var interceptor = mutationFencing();
        var guard = new TestingGuard();
        Interceptor directRetry =
                new Interceptor() {
                    @Override
                    public CompletableFuture<Boolean> afterFailure(
                            BasicBuilder builder, HttpResponse<?> response, RequestTags tags) {
                        guard.valid = false;
                        return CompletableFuture.completedFuture(response.code() == 401);
                    }
                };
        try (HttpClient client = httpClient(interceptor, directRetry)) {
            var request =
                    client.newHttpRequestBuilder()
                            .uri("http://localhost:" + server.getAddress().getPort() + "/mutation")
                            .patch("application/json", "{}")
                            .build();
            try (var ignored = ReconciliationMutationGuard.activate(guard)) {
                CompletableFuture<HttpResponse<String>> response =
                        client.sendAsync(request, String.class);
                assertThatThrownBy(response::join)
                        .hasCauseInstanceOf(StaleShardOwnershipException.class);
            }
            assertThat(requestCount).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testStandardHttpClientSuccessfulRetryCleansOriginalBinding() throws Exception {
        var requestCount = new AtomicInteger();
        var server = testServer(requestCount, true);
        var interceptor = mutationFencing();
        var guard = new TestingGuard();
        Interceptor directRetry =
                new Interceptor() {
                    @Override
                    public CompletableFuture<Boolean> afterFailure(
                            BasicBuilder builder, HttpResponse<?> response, RequestTags tags) {
                        return CompletableFuture.completedFuture(response.code() == 401);
                    }
                };
        try (HttpClient client = httpClient(interceptor, directRetry)) {
            var request =
                    client.newHttpRequestBuilder()
                            .uri("http://localhost:" + server.getAddress().getPort() + "/mutation")
                            .patch("application/json", "{}")
                            .build();
            try (var ignored = ReconciliationMutationGuard.activate(guard)) {
                assertThat(client.sendAsync(request, String.class).join().isSuccessful()).isTrue();
            }

            assertThat(requestCount).hasValue(2);
            assertThat(interceptor.hasRequestBinding(request.id())).isFalse();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testCloseRejectsMutationsAndReleasesCleanupState() {
        var interceptor = mutationFencing();
        var guard = new TestingGuard();
        var requestId = UUID.randomUUID();
        var builder =
                (BasicBuilder)
                        Proxy.newProxyInstance(
                                BasicBuilder.class.getClassLoader(),
                                new Class<?>[] {BasicBuilder.class},
                                (proxy, method, args) -> proxy);
        try (var ignored = ReconciliationMutationGuard.activate(guard)) {
            interceptor.before(builder, request("PATCH", null, requestId), null);
        }
        assertThat(interceptor.pendingCleanupTaskCount()).isEqualTo(2);

        interceptor.close();

        assertThat(interceptor.hasRequestBinding(requestId)).isFalse();
        assertThat(interceptor.pendingCleanupTaskCount()).isZero();
        assertThat(interceptor.isCleanupExecutorShutdown()).isTrue();
        try (var ignored = ReconciliationMutationGuard.activate(guard)) {
            assertThatThrownBy(
                            () ->
                                    interceptor.before(
                                            builder,
                                            request("PATCH", null, UUID.randomUUID()),
                                            null))
                    .isInstanceOf(StaleShardOwnershipException.class)
                    .hasMessageContaining("closed");
        }
    }

    private KubernetesMutationFencing mutationFencing() {
        return mutationFencing(10_000, 64);
    }

    private KubernetesMutationFencing mutationFencing(
            int maxRequestBindings, int maxRequestIdsPerBinding) {
        var mutationFencing =
                new KubernetesMutationFencing(maxRequestBindings, maxRequestIdsPerBinding);
        mutationFencings.add(mutationFencing);
        return mutationFencing;
    }

    private static HttpServer testServer(AtomicInteger requestCount, boolean retrySucceeds)
            throws Exception {
        var server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext(
                "/mutation",
                exchange -> {
                    exchange.getRequestBody().readAllBytes();
                    int currentRequest = requestCount.incrementAndGet();
                    int responseCode = retrySucceeds && currentRequest > 1 ? 200 : 401;
                    exchange.sendResponseHeaders(responseCode, -1);
                    exchange.close();
                });
        server.start();
        return server;
    }

    private static HttpClient httpClient(
            KubernetesMutationFencing fencing, Interceptor directRetry) {
        HttpClient.Builder builder = new JdkHttpClientFactory().newBuilder();
        builder.addOrReplaceInterceptor("direct-retry", fencing.fenceDirectRetries(directRetry));
        builder.addOrReplaceInterceptor("mutation-fencing", fencing);
        return builder.build();
    }

    private static HttpRequest request(String method, String guardToken, UUID requestId) {
        return (HttpRequest)
                Proxy.newProxyInstance(
                        HttpRequest.class.getClassLoader(),
                        new Class<?>[] {HttpRequest.class},
                        (proxy, invokedMethod, args) -> {
                            if (invokedMethod.getName().equals("method")) {
                                return method;
                            }
                            if (invokedMethod.getName().equals("id")) {
                                return requestId;
                            }
                            if (invokedMethod.getName().equals("header")) {
                                return KubernetesMutationFencing.GUARD_HEADER.equals(args[0])
                                        ? guardToken
                                        : null;
                            }
                            if (invokedMethod.getName().equals("headers")) {
                                return args == null || args.length == 0 ? Map.of() : List.of();
                            }
                            return null;
                        });
    }

    private static class TestingGuard implements ReconciliationGuard {

        private boolean valid = true;

        @Override
        public boolean isAcquired() {
            return true;
        }

        @Override
        public boolean isValid() {
            return valid;
        }

        @Override
        public void close() {}
    }
}
