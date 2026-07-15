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

package org.apache.flink.kubernetes.operator;

import org.apache.flink.autoscaler.JobAutoScaler;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.FlinkStateSnapshot;
import org.apache.flink.kubernetes.operator.autoscaler.KubernetesJobAutoScalerContext;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests autoscaler local-state invalidation routing without starting the operator runtime. */
class FlinkOperatorAutoscalerInvalidationTest {

    @Test
    void testRoutesByResourceType() {
        var deploymentAutoscaler = new TestingJobAutoScaler();
        var sessionJobAutoscaler = new TestingJobAutoScaler();
        var deployment = resource(new FlinkDeployment(), "deployment");
        var sessionJob = resource(new FlinkSessionJob(), "session-job");
        var snapshot = resource(new FlinkStateSnapshot(), "snapshot");

        assertThat(
                        FlinkOperator.invalidateAutoscalerLocalState(
                                deployment, deploymentAutoscaler, sessionJobAutoscaler))
                .isTrue();
        assertThat(
                        FlinkOperator.invalidateAutoscalerLocalState(
                                sessionJob, deploymentAutoscaler, sessionJobAutoscaler))
                .isTrue();
        assertThat(
                        FlinkOperator.invalidateAutoscalerLocalState(
                                snapshot, deploymentAutoscaler, sessionJobAutoscaler))
                .isFalse();

        assertThat(deploymentAutoscaler.invalidatedResources)
                .containsExactly(ResourceID.fromResource(deployment));
        assertThat(sessionJobAutoscaler.invalidatedResources)
                .containsExactly(ResourceID.fromResource(sessionJob));
    }

    private static <T extends HasMetadata> T resource(T resource, String name) {
        resource.setMetadata(
                new ObjectMetaBuilder().withNamespace("default").withName(name).build());
        return resource;
    }

    private static class TestingJobAutoScaler
            implements JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext> {

        private final List<ResourceID> invalidatedResources = new ArrayList<>();

        @Override
        public void scale(KubernetesJobAutoScalerContext context) {}

        @Override
        public void invalidateLocalState(ResourceID jobKey) {
            invalidatedResources.add(jobKey);
        }

        @Override
        public void cleanup(KubernetesJobAutoScalerContext context) {}
    }
}
