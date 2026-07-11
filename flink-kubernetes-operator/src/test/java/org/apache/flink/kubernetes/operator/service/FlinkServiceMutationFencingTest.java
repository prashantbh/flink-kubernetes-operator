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

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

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
