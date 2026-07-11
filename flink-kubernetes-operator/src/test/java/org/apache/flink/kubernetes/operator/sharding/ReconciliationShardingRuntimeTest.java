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

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ReconciliationShardingRuntime}. */
class ReconciliationShardingRuntimeTest {

    @Test
    void testLifecycleOrdering() {
        List<String> actions = new ArrayList<>();
        ReconciliationShardingRuntime runtime =
                new ReconciliationShardingRuntime(
                        new TestingOwnershipManager(actions),
                        new TestingMembership(actions),
                        new TestingCoordinator(actions, false));

        runtime.start();
        runtime.close();

        assertThat(actions)
                .containsExactly(
                        "membership-start",
                        "ownership-start",
                        "coordinator-start",
                        "membership-draining",
                        "ownership-close",
                        "coordinator-close",
                        "membership-close");
    }

    @Test
    void testStartupFailureRollsBackStartedComponents() {
        List<String> actions = new ArrayList<>();
        ReconciliationShardingRuntime runtime =
                new ReconciliationShardingRuntime(
                        new TestingOwnershipManager(actions),
                        new TestingMembership(actions),
                        new TestingCoordinator(actions, true));

        assertThatThrownBy(runtime::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("coordinator startup failed");
        assertThat(actions)
                .containsExactly(
                        "membership-start",
                        "ownership-start",
                        "coordinator-start",
                        "membership-draining",
                        "ownership-close",
                        "coordinator-close",
                        "membership-close");
    }

    @Test
    void testShutdownAttemptsAllCleanupAfterFailures() {
        List<String> actions = new ArrayList<>();
        ReconciliationShardingRuntime runtime =
                new ReconciliationShardingRuntime(
                        new TestingOwnershipManager(actions, true),
                        new TestingMembership(actions, true),
                        new TestingCoordinator(actions, false, true));
        runtime.start();

        assertThatThrownBy(runtime::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("membership draining failed")
                .satisfies(
                        failure ->
                                assertThat(failure.getSuppressed())
                                        .extracting(Throwable::getMessage)
                                        .containsExactly(
                                                "ownership close failed",
                                                "coordinator close failed"));
        assertThat(actions)
                .containsExactly(
                        "membership-start",
                        "ownership-start",
                        "coordinator-start",
                        "membership-draining",
                        "ownership-close",
                        "coordinator-close",
                        "membership-close");
    }

    @Test
    void testGracefulDrainPrecedesShutdown() {
        List<String> actions = new ArrayList<>();
        ReconciliationShardingRuntime runtime =
                new ReconciliationShardingRuntime(
                        new TestingOwnershipManager(actions),
                        new TestingMembership(actions),
                        new TestingCoordinator(actions, false));
        runtime.start();

        assertThat(runtime.drainAndAwait(Duration.ofSeconds(1))).isTrue();
        runtime.close();

        assertThat(actions)
                .containsExactly(
                        "membership-start",
                        "ownership-start",
                        "coordinator-start",
                        "membership-ready-check",
                        "ownership-draining",
                        "membership-draining",
                        "ownership-await",
                        "ownership-close",
                        "coordinator-close",
                        "membership-close");
    }

    private static class TestingOwnershipManager extends ShardOwnershipManager {

        private final List<String> actions;
        private final boolean failOnClose;

        private TestingOwnershipManager(List<String> actions) {
            this(actions, false);
        }

        private TestingOwnershipManager(List<String> actions, boolean failOnClose) {
            super("replica", null, ignored -> {});
            this.actions = actions;
            this.failOnClose = failOnClose;
        }

        @Override
        public synchronized void start() {
            actions.add("ownership-start");
        }

        @Override
        public synchronized void close() {
            actions.add("ownership-close");
            if (failOnClose) {
                throw new IllegalStateException("ownership close failed");
            }
        }

        @Override
        public synchronized boolean awaitNoOwnedShards(Duration timeout) {
            actions.add("ownership-await");
            return true;
        }

        @Override
        public synchronized void beginDrain() {
            actions.add("ownership-draining");
        }
    }

    private static class TestingMembership extends KubernetesReplicaMembership {

        private final List<String> actions;
        private final boolean failOnDraining;

        private TestingMembership(List<String> actions) {
            this(actions, false);
        }

        private TestingMembership(List<String> actions, boolean failOnDraining) {
            super(null, null, Duration.ofSeconds(30));
            this.actions = actions;
            this.failOnDraining = failOnDraining;
        }

        @Override
        public synchronized void start() {
            actions.add("membership-start");
        }

        @Override
        public synchronized void markDraining() {
            actions.add("membership-draining");
            if (failOnDraining) {
                throw new IllegalStateException("membership draining failed");
            }
        }

        @Override
        public synchronized void close() {
            actions.add("membership-close");
        }

        @Override
        public boolean hasOtherReadyReplica() {
            actions.add("membership-ready-check");
            return true;
        }
    }

    private static class TestingCoordinator extends ShardCoordinator {

        private final List<String> actions;
        private final boolean failOnStart;
        private final boolean failOnClose;

        private TestingCoordinator(List<String> actions, boolean failOnStart) {
            this(actions, failOnStart, false);
        }

        private TestingCoordinator(List<String> actions, boolean failOnStart, boolean failOnClose) {
            super(null, null, null, null, null);
            this.actions = actions;
            this.failOnStart = failOnStart;
            this.failOnClose = failOnClose;
        }

        @Override
        public synchronized void start() {
            actions.add("coordinator-start");
            if (failOnStart) {
                throw new IllegalStateException("coordinator startup failed");
            }
        }

        @Override
        public synchronized void close() {
            actions.add("coordinator-close");
            if (failOnClose) {
                throw new IllegalStateException("coordinator close failed");
            }
        }
    }
}
