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

import org.apache.flink.kubernetes.operator.api.FlinkDeployment;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.javaoperatorsdk.operator.api.config.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.DeleteControl;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for synchronous completion of mutations otherwise performed after callback return. */
@EnableKubernetesMockClient(crud = true)
class JosdkMutationFencingTest {

    KubernetesClient kubernetesClient;

    @Test
    void testFinalizerIsRemovedBeforeGuardedCleanupReturns() {
        String finalizer = "flinkdeployments.flink.apache.org/finalizer";
        var resource = new FlinkDeployment();
        resource.setMetadata(
                new ObjectMetaBuilder()
                        .withName("test")
                        .withNamespace("default")
                        .withFinalizers(finalizer)
                        .build());
        resource = kubernetesClient.resource(resource).create();

        ControllerConfiguration<FlinkDeployment> configuration =
                (ControllerConfiguration<FlinkDeployment>)
                        Proxy.newProxyInstance(
                                ControllerConfiguration.class.getClassLoader(),
                                new Class<?>[] {ControllerConfiguration.class},
                                (proxy, method, args) ->
                                        method.getName().equals("getFinalizerName")
                                                ? finalizer
                                                : null);
        Context<FlinkDeployment> context =
                (Context<FlinkDeployment>)
                        Proxy.newProxyInstance(
                                Context.class.getClassLoader(),
                                new Class<?>[] {Context.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("getClient")) {
                                        return kubernetesClient;
                                    }
                                    if (method.getName().equals("getControllerConfiguration")) {
                                        return configuration;
                                    }
                                    return null;
                                });

        var result =
                JosdkMutationFencing.completeFinalizerRemoval(
                        ignored -> true,
                        resource,
                        context,
                        kubernetesClient,
                        DeleteControl.defaultDelete());

        assertThat(result.isRemoveFinalizer()).isFalse();
        assertThat(kubernetesClient.resource(resource).get().getMetadata().getFinalizers())
                .isEqualTo(List.of());
    }
}
