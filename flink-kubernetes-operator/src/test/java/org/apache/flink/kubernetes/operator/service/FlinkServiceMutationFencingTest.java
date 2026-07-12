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

package org.apache.flink.kubernetes.operator.service;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.sharding.ReconciliationGuard;
import org.apache.flink.kubernetes.operator.sharding.ReconciliationMutationGuard;
import org.apache.flink.kubernetes.operator.sharding.StaleShardOwnershipException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlinkServiceMutationFencing}. */
class FlinkServiceMutationFencingTest {

    @Test
    void testMutationsAreFencedButReadsRemainAvailable() throws Exception {
        var mutationCalls = new AtomicInteger();
        var readCalls = new AtomicInteger();
        var delegate =
                (FlinkService)
                        Proxy.newProxyInstance(
                                FlinkService.class.getClassLoader(),
                                new Class<?>[] {FlinkService.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("isHaMetadataAvailable")) {
                                        readCalls.incrementAndGet();
                                        return true;
                                    }
                                    if (method.getName().equals("submitSessionCluster")) {
                                        mutationCalls.incrementAndGet();
                                    }
                                    return null;
                                });
        var service = FlinkServiceMutationFencing.wrap(delegate);
        var configuration = new Configuration();

        assertThat(service).isInstanceOf(FlinkServiceMutationFencing.class);
        try (var ignored = ReconciliationMutationGuard.activate(new InvalidGuard())) {
            assertThat(service.isHaMetadataAvailable(configuration)).isTrue();
            assertThatThrownBy(() -> service.submitSessionCluster(configuration))
                    .isInstanceOf(StaleShardOwnershipException.class);
        }

        assertThat(readCalls).hasValue(1);
        assertThat(mutationCalls).hasValue(0);
    }

    @Test
    void testOwnershipLossDuringDelegateIsDetectedBeforeReturning() {
        var guard = new MutableGuard();
        var mutationCalls = new AtomicInteger();
        var delegate =
                (FlinkService)
                        Proxy.newProxyInstance(
                                FlinkService.class.getClassLoader(),
                                new Class<?>[] {FlinkService.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("submitSessionCluster")) {
                                        mutationCalls.incrementAndGet();
                                        guard.valid = false;
                                    }
                                    return null;
                                });
        var service = FlinkServiceMutationFencing.wrap(delegate);

        try (var ignored = ReconciliationMutationGuard.activate(guard)) {
            assertThatThrownBy(() -> service.submitSessionCluster(new Configuration()))
                    .isInstanceOf(StaleShardOwnershipException.class);
        }

        assertThat(mutationCalls).hasValue(1);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("mutatingCalls")
    void testEveryMutationIsFenced(String name, MutationCall mutationCall) {
        var delegateCalls = new AtomicInteger();
        var delegate =
                (FlinkService)
                        Proxy.newProxyInstance(
                                FlinkService.class.getClassLoader(),
                                new Class<?>[] {FlinkService.class},
                                (proxy, method, args) -> {
                                    delegateCalls.incrementAndGet();
                                    return null;
                                });
        var service = FlinkServiceMutationFencing.wrap(delegate);

        try (var ignored = ReconciliationMutationGuard.activate(new InvalidGuard())) {
            assertThatThrownBy(() -> mutationCall.invoke(service))
                    .isInstanceOf(StaleShardOwnershipException.class);
        }

        assertThat(delegateCalls).hasValue(0);
    }

    private static Stream<Arguments> mutatingCalls() {
        return Stream.of(
                Arguments.of(
                        "submitApplicationCluster",
                        (MutationCall)
                                service -> service.submitApplicationCluster(null, null, false)),
                Arguments.of(
                        "submitSessionCluster",
                        (MutationCall) service -> service.submitSessionCluster(null)),
                Arguments.of(
                        "submitJobToSessionCluster",
                        (MutationCall)
                                service ->
                                        service.submitJobToSessionCluster(
                                                null, null, null, null, null)),
                Arguments.of(
                        "cancelJob", (MutationCall) service -> service.cancelJob(null, null, null)),
                Arguments.of(
                        "deleteClusterDeployment",
                        (MutationCall)
                                service ->
                                        service.deleteClusterDeployment(null, null, null, false)),
                Arguments.of(
                        "cancelSessionJob",
                        (MutationCall) service -> service.cancelSessionJob(null, null, null)),
                Arguments.of(
                        "triggerSavepoint",
                        (MutationCall) service -> service.triggerSavepoint(null, null, null, null)),
                Arguments.of(
                        "triggerCheckpoint",
                        (MutationCall) service -> service.triggerCheckpoint(null, null, null)),
                Arguments.of(
                        "disposeSavepoint",
                        (MutationCall) service -> service.disposeSavepoint(null, null)),
                Arguments.of("scale", (MutationCall) service -> service.scale(null, null)));
    }

    @FunctionalInterface
    private interface MutationCall {
        void invoke(FlinkService service) throws Exception;
    }

    private static class InvalidGuard implements ReconciliationGuard {

        @Override
        public boolean isAcquired() {
            return true;
        }

        @Override
        public boolean isValid() {
            return false;
        }

        @Override
        public void close() {}
    }

    private static class MutableGuard implements ReconciliationGuard {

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
