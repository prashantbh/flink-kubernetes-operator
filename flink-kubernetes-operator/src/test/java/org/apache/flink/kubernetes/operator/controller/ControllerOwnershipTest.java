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

package org.apache.flink.kubernetes.operator.controller;

import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.FlinkStateSnapshot;
import org.apache.flink.kubernetes.operator.sharding.ReconciliationGuard;
import org.apache.flink.kubernetes.operator.sharding.ResourceOwnership;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies that controller callbacks do not execute after shard ownership is lost. */
class ControllerOwnershipTest {

    private static final ResourceOwnership DENY_ALL = resource -> false;

    @Test
    void testDeploymentControllerRejectsUnownedCallbacks() throws Exception {
        var controller =
                new FlinkDeploymentController(
                        null, null, null, null, null, null, null, null, DENY_ALL);
        var resource = new FlinkDeployment();

        assertThat(controller.reconcile(resource, null).isNoUpdate()).isTrue();
        assertThat(controller.cleanup(resource, null).isRemoveFinalizer()).isFalse();
        assertThat(controller.updateErrorStatus(resource, null, new Exception()).isNoRetry())
                .isTrue();
    }

    @Test
    void testSessionJobControllerRejectsUnownedCallbacks() {
        var controller =
                new FlinkSessionJobController(null, null, null, null, null, null, null, DENY_ALL);
        var resource = new FlinkSessionJob();

        assertThat(controller.reconcile(resource, null).isNoUpdate()).isTrue();
        assertThat(controller.cleanup(resource, null).isRemoveFinalizer()).isFalse();
        assertThat(controller.updateErrorStatus(resource, null, new Exception()).isNoRetry())
                .isTrue();
    }

    @Test
    void testSnapshotControllerRejectsUnownedCallbacks() {
        var controller =
                new FlinkStateSnapshotController(
                        null, null, null, null, null, null, null, DENY_ALL);
        var resource = new FlinkStateSnapshot();

        assertThat(controller.reconcile(resource, null).isNoUpdate()).isTrue();
        assertThat(controller.cleanup(resource, null).isRemoveFinalizer()).isFalse();
        assertThat(controller.updateErrorStatus(resource, null, new Exception()).isNoRetry())
                .isTrue();
    }

    @Test
    void testBlueGreenControllerRejectsUnownedReconciliation() throws Exception {
        var controller = new FlinkBlueGreenDeploymentController(null, null, null, DENY_ALL);

        assertThat(controller.reconcile(new FlinkBlueGreenDeployment(), null).isNoUpdate())
                .isTrue();
    }

    @Test
    void testGuardIsReleasedWhenCallbackFails() {
        var ownership = new TrackingOwnership();
        var controller =
                new FlinkDeploymentController(
                        null, null, null, null, null, null, null, null, ownership);

        assertThatThrownBy(() -> controller.reconcile(new FlinkDeployment(), null))
                .isInstanceOf(NullPointerException.class);
        assertThat(ownership.closed).isTrue();
    }

    private static class TrackingOwnership implements ResourceOwnership {

        private boolean closed;

        @Override
        public boolean isOwner(io.fabric8.kubernetes.api.model.HasMetadata resource) {
            return true;
        }

        @Override
        public ReconciliationGuard acquire(io.fabric8.kubernetes.api.model.HasMetadata resource) {
            return new ReconciliationGuard() {
                @Override
                public boolean isAcquired() {
                    return true;
                }

                @Override
                public boolean isValid() {
                    return true;
                }

                @Override
                public void close() {
                    closed = true;
                }
            };
        }
    }
}
