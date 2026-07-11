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

import lombok.Value;

import java.time.Duration;

/** Immutable configuration for active-active reconciliation sharding. */
@Value
public class ReconciliationShardingConfiguration {

    boolean enabled;
    int logicalShardCount;
    Duration leaseDuration;
    Duration rebalanceInterval;

    public ReconciliationShardingConfiguration(
            int logicalShardCount, Duration leaseDuration, Duration rebalanceInterval) {
        this(true, logicalShardCount, leaseDuration, rebalanceInterval);
    }

    public ReconciliationShardingConfiguration(
            boolean enabled,
            int logicalShardCount,
            Duration leaseDuration,
            Duration rebalanceInterval) {
        this.enabled = enabled;
        this.logicalShardCount = logicalShardCount;
        this.leaseDuration = leaseDuration;
        this.rebalanceInterval = rebalanceInterval;
    }

    public static ReconciliationShardingConfiguration fromConfiguration(
            Configuration configuration) {
        var shardingConfiguration =
                new ReconciliationShardingConfiguration(
                        configuration.get(
                                KubernetesOperatorConfigOptions
                                        .OPERATOR_RECONCILIATION_SHARDING_ENABLED),
                        configuration.get(
                                KubernetesOperatorConfigOptions
                                        .OPERATOR_RECONCILIATION_SHARDING_LOGICAL_SHARDS),
                        configuration.get(
                                KubernetesOperatorConfigOptions
                                        .OPERATOR_RECONCILIATION_SHARDING_LEASE_DURATION),
                        configuration.get(
                                KubernetesOperatorConfigOptions
                                        .OPERATOR_RECONCILIATION_SHARDING_REBALANCE_INTERVAL));
        shardingConfiguration.validate(configuration);
        return shardingConfiguration;
    }

    public static boolean isPowerOfTwo(int value) {
        return value > 0 && (value & (value - 1)) == 0;
    }

    private void validate(Configuration configuration) {
        if (!enabled) {
            return;
        }
        if (enabled
                && configuration.get(
                        KubernetesOperatorConfigOptions.OPERATOR_LEADER_ELECTION_ENABLED)) {
            throw new IllegalConfigurationException(
                    KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_ENABLED.key()
                            + " cannot be enabled together with "
                            + KubernetesOperatorConfigOptions.OPERATOR_LEADER_ELECTION_ENABLED.key()
                            + ".");
        }
        if (!isPowerOfTwo(logicalShardCount)) {
            throw invalid(
                    KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LOGICAL_SHARDS,
                    "must be a positive power of two");
        }
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw invalid(
                    KubernetesOperatorConfigOptions.OPERATOR_RECONCILIATION_SHARDING_LEASE_DURATION,
                    "must be greater than zero");
        }
        if (rebalanceInterval.isZero() || rebalanceInterval.isNegative()) {
            throw invalid(
                    KubernetesOperatorConfigOptions
                            .OPERATOR_RECONCILIATION_SHARDING_REBALANCE_INTERVAL,
                    "must be greater than zero");
        }
    }

    private static IllegalConfigurationException invalid(
            ConfigOption<?> option, String requirement) {
        return new IllegalConfigurationException(option.key() + " " + requirement + ".");
    }
}
