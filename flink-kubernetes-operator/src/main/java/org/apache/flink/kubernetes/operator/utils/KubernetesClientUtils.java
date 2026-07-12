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

package org.apache.flink.kubernetes.operator.utils;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.kubernetes.operator.config.FlinkOperatorConfiguration;
import org.apache.flink.kubernetes.operator.metrics.KubernetesClientMetrics;
import org.apache.flink.kubernetes.operator.sharding.KubernetesMutationFencing;
import org.apache.flink.metrics.MetricGroup;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.http.StandardHttpClientBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Kubernetes client utils. */
public class KubernetesClientUtils {

    private static final Logger LOG = LoggerFactory.getLogger(KubernetesClientUtils.class);

    private static final String METRICS_INTERCEPTOR_NAME = "KubernetesClientMetrics";
    private static final String MUTATION_FENCING_INTERCEPTOR_NAME = "KubernetesMutationFencing";

    public static KubernetesClient getKubernetesClient(
            FlinkOperatorConfiguration operatorConfig, MetricGroup metricGroup) {
        return getKubernetesClient(operatorConfig, metricGroup, null, null);
    }

    @VisibleForTesting
    public static KubernetesClient getKubernetesClient(
            FlinkOperatorConfiguration operatorConfig,
            MetricGroup metricGroup,
            Config kubernetesClientConfig) {
        return getKubernetesClient(operatorConfig, metricGroup, kubernetesClientConfig, null);
    }

    public static KubernetesClient getKubernetesClient(
            FlinkOperatorConfiguration operatorConfig,
            MetricGroup metricGroup,
            Config kubernetesClientConfig,
            KubernetesMutationFencing mutationFencing) {
        KubernetesClientMetrics clientMetrics =
                operatorConfig.isKubernetesClientMetricsEnabled()
                        ? new KubernetesClientMetrics(metricGroup, operatorConfig)
                        : null;
        return getKubernetesClient(kubernetesClientConfig, clientMetrics, mutationFencing);
    }

    public static KubernetesClient getKubernetesClient(
            Config kubernetesClientConfig,
            KubernetesClientMetrics clientMetrics,
            KubernetesMutationFencing mutationFencing) {
        var clientBuilder = new KubernetesClientBuilder().withConfig(kubernetesClientConfig);

        if (clientMetrics != null || mutationFencing != null) {
            clientBuilder.withHttpClientBuilderConsumer(
                    httpClientBuilder -> {
                        if (clientMetrics != null) {
                            httpClientBuilder.addOrReplaceInterceptor(
                                    METRICS_INTERCEPTOR_NAME, clientMetrics);
                        }
                        if (mutationFencing != null) {
                            if (!(httpClientBuilder instanceof StandardHttpClientBuilder)) {
                                throw new IllegalStateException(
                                        "Mutation fencing requires Fabric8's standard HTTP client builder.");
                            }
                            ((StandardHttpClientBuilder<?, ?, ?>) httpClientBuilder)
                                    .getInterceptors()
                                    .replaceAll(
                                            (name, interceptor) ->
                                                    mutationFencing.fenceDirectRetries(
                                                            interceptor));
                            httpClientBuilder.addOrReplaceInterceptor(
                                    MUTATION_FENCING_INTERCEPTOR_NAME, mutationFencing);
                        }
                    });
        }

        return clientBuilder.build();
    }

    /**
     * Checks if the class for a Custom Resource is installed in the current Kubernetes cluster.
     * TODO: remove method when FlinkStateSnapshot CRD is made mandatory
     *
     * @param clazz class of Custom Resource
     * @return true if the CRD present in the Kubernetes cluster
     */
    public static boolean isCrdInstalled(Class<? extends HasMetadata> clazz) {
        try (var client = new KubernetesClientBuilder().build()) {
            client.resources(clazz).list().getItems();
            return true;
        } catch (Throwable t) {
            LOG.debug("Could not find CRD {}", clazz.getSimpleName());
            return false;
        }
    }
}
