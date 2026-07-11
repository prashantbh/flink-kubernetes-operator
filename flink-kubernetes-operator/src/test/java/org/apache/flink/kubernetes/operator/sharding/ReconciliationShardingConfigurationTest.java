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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for reconciliation sharding configuration. */
class ReconciliationShardingConfigurationTest {

    @ParameterizedTest
    @MethodSource("validConfigurations")
    void testValidConfiguration(
            Configuration configuration,
            boolean enabled,
            int logicalShardCount,
            Duration leaseDuration,
            Duration rebalanceInterval) {
        var shardingConfiguration =
                ReconciliationShardingConfiguration.fromConfiguration(configuration);

        assertEquals(enabled, shardingConfiguration.isEnabled());
        assertEquals(logicalShardCount, shardingConfiguration.getLogicalShardCount());
        assertEquals(leaseDuration, shardingConfiguration.getLeaseDuration());
        assertEquals(rebalanceInterval, shardingConfiguration.getRebalanceInterval());
    }

    @ParameterizedTest
    @ValueSource(ints = {-2, 0, 3, 127})
    void testRejectsNonPowerOfTwoShardCount(int logicalShardCount) {
        Configuration configuration = new Configuration();
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED, true);
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LOGICAL_SHARDS,
                logicalShardCount);

        assertThrows(
                IllegalConfigurationException.class,
                () -> ReconciliationShardingConfiguration.fromConfiguration(configuration));
    }

    @ParameterizedTest
    @MethodSource("invalidSettings")
    <T> void testRejectsInvalidPositiveSetting(ConfigOption<T> option, T value) {
        Configuration configuration = new Configuration();
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED, true);
        configuration.set(option, value);

        assertThrows(
                IllegalConfigurationException.class,
                () -> ReconciliationShardingConfiguration.fromConfiguration(configuration));
    }

    @ParameterizedTest
    @MethodSource("powerOfTwoCases")
    void testPowerOfTwoUtility(int value, boolean expected) {
        assertEquals(expected, ReconciliationShardingConfiguration.isPowerOfTwo(value));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEnabledFlag(boolean enabled) {
        Configuration configuration = new Configuration();
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED, enabled);

        if (enabled) {
            assertTrue(
                    ReconciliationShardingConfiguration.fromConfiguration(configuration)
                            .isEnabled());
        } else {
            assertFalse(
                    ReconciliationShardingConfiguration.fromConfiguration(configuration)
                            .isEnabled());
        }
    }

    @org.junit.jupiter.api.Test
    void testRejectsLeaderElectionWithSharding() {
        Configuration configuration = new Configuration();
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED, true);
        configuration.set(KubernetesOperatorConfigOptions.OPERATOR_LEADER_ELECTION_ENABLED, true);

        assertThrows(
                IllegalConfigurationException.class,
                () -> ReconciliationShardingConfiguration.fromConfiguration(configuration));
    }

    @org.junit.jupiter.api.Test
    void testDisabledShardingIgnoresDormantInvalidSettings() {
        Configuration configuration = new Configuration();
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED, false);
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LOGICAL_SHARDS, 3);
        configuration.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LEASE_DURATION,
                Duration.ZERO);

        assertFalse(
                ReconciliationShardingConfiguration.fromConfiguration(configuration).isEnabled());
    }

    private static Stream<Arguments> validConfigurations() {
        Configuration defaults = new Configuration();
        Configuration configured = new Configuration();
        configured.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED, true);
        configured.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LOGICAL_SHARDS,
                256);
        configured.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LEASE_DURATION,
                Duration.ofSeconds(45));
        configured.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_REBALANCE_INTERVAL,
                Duration.ofSeconds(15));
        return Stream.of(
                Arguments.of(defaults, false, 128, Duration.ofSeconds(30), Duration.ofSeconds(10)),
                Arguments.of(
                        configured, true, 256, Duration.ofSeconds(45), Duration.ofSeconds(15)));
    }

    private static Stream<Arguments> invalidSettings() {
        return Stream.of(
                Arguments.of(
                        KubernetesOperatorConfigOptions
                                .OPERATOR_RECONCILIATION_SHARDING_LEASE_DURATION,
                        Duration.ZERO),
                Arguments.of(
                        KubernetesOperatorConfigOptions
                                .OPERATOR_RECONCILIATION_SHARDING_LEASE_DURATION,
                        Duration.ofSeconds(-1)),
                Arguments.of(
                        KubernetesOperatorConfigOptions
                                .OPERATOR_RECONCILIATION_SHARDING_REBALANCE_INTERVAL,
                        Duration.ZERO),
                Arguments.of(
                        KubernetesOperatorConfigOptions
                                .OPERATOR_RECONCILIATION_SHARDING_REBALANCE_INTERVAL,
                        Duration.ofSeconds(-1)));
    }

    private static Stream<Arguments> powerOfTwoCases() {
        return Stream.of(Arguments.of(128, true), Arguments.of(0, false), Arguments.of(129, false));
    }
}
