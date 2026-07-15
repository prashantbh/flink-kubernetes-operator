/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.autoscaler.JobAutoScaler;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.plugin.PluginManager;
import org.apache.flink.core.plugin.PluginUtils;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.FlinkStateSnapshot;
import org.apache.flink.kubernetes.operator.api.listener.FlinkResourceListener;
import org.apache.flink.kubernetes.operator.autoscaler.AutoscalerFactory;
import org.apache.flink.kubernetes.operator.autoscaler.KubernetesJobAutoScalerContext;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.config.FlinkOperatorConfiguration;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.controller.FlinkBlueGreenDeploymentController;
import org.apache.flink.kubernetes.operator.controller.FlinkDeploymentController;
import org.apache.flink.kubernetes.operator.controller.FlinkSessionJobController;
import org.apache.flink.kubernetes.operator.controller.FlinkStateSnapshotController;
import org.apache.flink.kubernetes.operator.health.CanaryResourceManager;
import org.apache.flink.kubernetes.operator.health.HealthProbe;
import org.apache.flink.kubernetes.operator.health.OperatorHealthService;
import org.apache.flink.kubernetes.operator.listener.ListenerUtils;
import org.apache.flink.kubernetes.operator.metrics.KubernetesClientMetrics;
import org.apache.flink.kubernetes.operator.metrics.KubernetesOperatorMetricGroup;
import org.apache.flink.kubernetes.operator.metrics.MetricManager;
import org.apache.flink.kubernetes.operator.metrics.OperatorJosdkMetrics;
import org.apache.flink.kubernetes.operator.metrics.OperatorMetricUtils;
import org.apache.flink.kubernetes.operator.observer.deployment.FlinkDeploymentObserverFactory;
import org.apache.flink.kubernetes.operator.observer.sessionjob.FlinkSessionJobObserver;
import org.apache.flink.kubernetes.operator.observer.snapshot.StateSnapshotObserver;
import org.apache.flink.kubernetes.operator.reconciler.deployment.ReconcilerFactory;
import org.apache.flink.kubernetes.operator.reconciler.sessionjob.SessionJobReconciler;
import org.apache.flink.kubernetes.operator.reconciler.snapshot.StateSnapshotReconciler;
import org.apache.flink.kubernetes.operator.resources.ClusterResourceManager;
import org.apache.flink.kubernetes.operator.service.FlinkResourceContextFactory;
import org.apache.flink.kubernetes.operator.sharding.KubernetesMutationFencing;
import org.apache.flink.kubernetes.operator.sharding.PrimaryResourceEnqueuer;
import org.apache.flink.kubernetes.operator.sharding.ReconciliationShardingConfiguration;
import org.apache.flink.kubernetes.operator.sharding.ReconciliationShardingRuntime;
import org.apache.flink.kubernetes.operator.sharding.ResourceOwnership;
import org.apache.flink.kubernetes.operator.sharding.ShardOwnershipChange;
import org.apache.flink.kubernetes.operator.sharding.ShardOwnershipLoss;
import org.apache.flink.kubernetes.operator.utils.EnvUtils;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.KubernetesClientUtils;
import org.apache.flink.kubernetes.operator.utils.StatusRecorder;
import org.apache.flink.kubernetes.operator.utils.ValidatorUtils;
import org.apache.flink.kubernetes.operator.validation.FlinkResourceValidator;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.javaoperatorsdk.operator.Operator;
import io.javaoperatorsdk.operator.RegisteredController;
import io.javaoperatorsdk.operator.api.config.ConfigurationServiceOverrider;
import io.javaoperatorsdk.operator.api.config.ControllerConfigurationOverrider;
import io.javaoperatorsdk.operator.processing.Controller;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;

/** Main Class for Flink native k8s operator. */
public class FlinkOperator {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkOperator.class);

    private final Operator operator;

    private final KubernetesClient client;
    private final KubernetesClient reconciliationClient;
    private final boolean closeReconciliationClient;
    private final FlinkResourceContextFactory ctxFactory;
    private final FlinkConfigManager configManager;
    private final Set<FlinkResourceValidator> validators;
    @VisibleForTesting final Set<RegisteredController<?>> registeredControllers = new HashSet<>();
    private final KubernetesOperatorMetricGroup metricGroup;
    private final Collection<FlinkResourceListener> listeners;
    private final OperatorHealthService operatorHealthService;
    private final List<CanaryResourceManager<?>> canaryResourceManagers = new ArrayList<>();

    private final EventRecorder eventRecorder;
    private final Configuration baseConfig;
    private final ReconciliationShardingConfiguration shardingConfiguration;
    private final ResourceOwnership resourceOwnership;
    @Nullable private final ReconciliationShardingRuntime shardingRuntime;
    @Nullable private final KubernetesMutationFencing mutationFencing;

    @Nullable
    private volatile JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext> deploymentAutoscaler;

    @Nullable
    private volatile JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext> sessionJobAutoscaler;

    public FlinkOperator(@Nullable Configuration conf) {
        this(conf, null, null, false);
    }

    @VisibleForTesting
    FlinkOperator(@Nullable Configuration conf, KubernetesClient client) {
        this(conf, client, null, false);
    }

    @VisibleForTesting
    FlinkOperator(
            @Nullable Configuration conf,
            KubernetesClient client,
            ResourceOwnership resourceOwnership) {
        this(conf, client, resourceOwnership, true);
    }

    private FlinkOperator(
            @Nullable Configuration conf,
            KubernetesClient client,
            @Nullable ResourceOwnership resourceOwnershipOverride,
            boolean useResourceOwnershipOverride) {
        this.configManager =
                conf != null
                        ? new FlinkConfigManager(conf) // For testing only
                        : new FlinkConfigManager(
                                this::handleNamespaceChanges,
                                KubernetesClientUtils.isCrdInstalled(FlinkStateSnapshot.class));

        baseConfig = configManager.getDefaultConfig();
        shardingConfiguration = ReconciliationShardingConfiguration.fromConfiguration(baseConfig);
        this.metricGroup = OperatorMetricUtils.initOperatorMetrics(baseConfig);
        KubernetesMutationFencing configuredMutationFencing = null;
        if (client == null) {
            var operatorConfig = configManager.getOperatorConfiguration();
            KubernetesClientMetrics kubernetesClientMetrics =
                    operatorConfig.isKubernetesClientMetricsEnabled()
                            ? new KubernetesClientMetrics(this.metricGroup, operatorConfig)
                            : null;
            this.client =
                    KubernetesClientUtils.getKubernetesClient(null, kubernetesClientMetrics, null);
            if (shardingConfiguration.isEnabled()) {
                configuredMutationFencing = new KubernetesMutationFencing();
                try {
                    this.reconciliationClient =
                            KubernetesClientUtils.getKubernetesClient(
                                    null, kubernetesClientMetrics, configuredMutationFencing);
                } catch (RuntimeException clientCreationFailure) {
                    configuredMutationFencing.close();
                    try {
                        this.client.close();
                    } catch (RuntimeException clientCloseFailure) {
                        clientCreationFailure.addSuppressed(clientCloseFailure);
                    }
                    throw clientCreationFailure;
                }
                this.closeReconciliationClient = true;
            } else {
                this.reconciliationClient = this.client;
                this.closeReconciliationClient = false;
            }
        } else {
            this.client = client;
            this.reconciliationClient = client;
            this.closeReconciliationClient = false;
        }
        this.mutationFencing = configuredMutationFencing;
        if (shardingConfiguration.isEnabled()) {
            if (useResourceOwnershipOverride) {
                this.shardingRuntime = null;
                this.resourceOwnership = resourceOwnershipOverride;
            } else {
                this.shardingRuntime =
                        ReconciliationShardingRuntime.create(
                                this.client,
                                shardingConfiguration,
                                this::enqueueNewlyOwnedResources,
                                this::invalidateAutoscalerLocalState,
                                this::invalidateLostResources);
                this.resourceOwnership = this.shardingRuntime.getResourceOwnership();
            }
        } else {
            this.shardingRuntime = null;
            this.resourceOwnership = ResourceOwnership.ALLOW_ALL;
        }
        this.operator = createOperator();
        this.validators = ValidatorUtils.discoverValidators(configManager);
        this.listeners = ListenerUtils.discoverListeners(configManager);
        this.eventRecorder = EventRecorder.create(reconciliationClient, listeners);
        this.ctxFactory =
                new FlinkResourceContextFactory(
                        configManager,
                        metricGroup,
                        eventRecorder,
                        shardingConfiguration.isEnabled(),
                        reconciliationClient);
        PluginManager pluginManager = PluginUtils.createPluginManagerFromRootFolder(baseConfig);
        FileSystem.initialize(baseConfig, pluginManager);
        this.operatorHealthService = OperatorHealthService.fromConfig(configManager);
    }

    @VisibleForTesting
    protected Operator createOperator() {
        return new Operator(this::overrideOperatorConfigs);
    }

    @VisibleForTesting
    protected Operator getOperator() {
        return operator;
    }

    private void handleNamespaceChanges(Set<String> namespaces) {
        registeredControllers.forEach(
                controller -> {
                    if (controller.allowsNamespaceChanges()) {
                        LOG.info("Changing namespaces on {} to {}", controller, namespaces);
                        controller.changeNamespaces(namespaces);
                    }
                });
    }

    private void overrideOperatorConfigs(ConfigurationServiceOverrider overrider) {
        overrider.withKubernetesClient(client);
        var conf = configManager.getDefaultConfig();
        var operatorConf = FlinkOperatorConfiguration.fromConfiguration(conf);
        int parallelism = operatorConf.getReconcilerMaxParallelism();
        if (parallelism == -1) {
            LOG.info("Configuring operator with unbounded reconciliation thread pool.");
            overrider.withExecutorService(Executors.newCachedThreadPool());
        } else {
            LOG.info("Configuring operator with {} reconciliation threads.", parallelism);
            overrider.withConcurrentReconciliationThreads(parallelism);
        }

        if (operatorConf.isJosdkMetricsEnabled()) {
            overrider.withMetrics(new OperatorJosdkMetrics(metricGroup, configManager));
        }

        overrider.withReconciliationTerminationTimeout(shutdownPhaseTimeout());

        overrider.withStopOnInformerErrorDuringStartup(
                conf.get(KubernetesOperatorConfigOptions.OPERATOR_STOP_ON_INFORMER_ERROR));

        overrider.withUseSSAToPatchPrimaryResource(false);
        var leaderElectionConf = operatorConf.getLeaderElectionConfiguration();
        if (leaderElectionConf != null) {
            overrider.withLeaderElectionConfiguration(leaderElectionConf);
            LOG.info("Operator leader election is enabled.");
        } else if (shardingConfiguration.isEnabled()) {
            LOG.info("Active-active reconciliation sharding is enabled.");
        } else {
            LOG.info("Operator leader election is disabled.");
        }
    }

    @VisibleForTesting
    void registerDeploymentController() {
        var metricManager =
                MetricManager.createFlinkDeploymentMetricManager(baseConfig, metricGroup);
        var statusRecorder = StatusRecorder.create(reconciliationClient, metricManager, listeners);
        var clusterResourceManager =
                ClusterResourceManager.of(configManager.getDefaultConfig(), reconciliationClient);
        deploymentAutoscaler =
                AutoscalerFactory.create(
                        reconciliationClient, eventRecorder, clusterResourceManager);
        var reconcilerFactory =
                new ReconcilerFactory(eventRecorder, statusRecorder, deploymentAutoscaler);
        var observerFactory = new FlinkDeploymentObserverFactory(eventRecorder);
        var canaryResourceManager =
                new CanaryResourceManager<FlinkDeployment>(configManager, resourceOwnership);
        canaryResourceManagers.add(canaryResourceManager);
        HealthProbe.INSTANCE.registerCanaryResourceManager(canaryResourceManager);

        var controller =
                new FlinkDeploymentController(
                        validators,
                        ctxFactory,
                        reconcilerFactory,
                        observerFactory,
                        statusRecorder,
                        eventRecorder,
                        canaryResourceManager,
                        configManager,
                        resourceOwnership);
        registeredControllers.add(operator.register(controller, this::overrideControllerConfigs));
    }

    @VisibleForTesting
    void registerSessionJobController() {
        var eventRecorder = EventRecorder.create(reconciliationClient, listeners);
        var metricManager =
                MetricManager.createFlinkSessionJobMetricManager(baseConfig, metricGroup);
        var statusRecorder = StatusRecorder.create(reconciliationClient, metricManager, listeners);
        sessionJobAutoscaler = AutoscalerFactory.create(reconciliationClient, eventRecorder, null);
        var reconciler =
                new SessionJobReconciler(eventRecorder, statusRecorder, sessionJobAutoscaler);
        var observer = new FlinkSessionJobObserver(eventRecorder);
        var canaryResourceManager =
                new CanaryResourceManager<FlinkSessionJob>(configManager, resourceOwnership);
        canaryResourceManagers.add(canaryResourceManager);
        HealthProbe.INSTANCE.registerCanaryResourceManager(canaryResourceManager);

        var controller =
                new FlinkSessionJobController(
                        validators,
                        ctxFactory,
                        reconciler,
                        observer,
                        statusRecorder,
                        eventRecorder,
                        canaryResourceManager,
                        resourceOwnership);
        registeredControllers.add(operator.register(controller, this::overrideControllerConfigs));
    }

    @VisibleForTesting
    void registerSnapshotController() {
        if (!configManager.getOperatorConfiguration().isSnapshotResourcesEnabled()) {
            LOG.warn(
                    "Skipping registering snapshot controller as snapshot resources are disabled.");
            return;
        }
        var metricManager =
                MetricManager.createFlinkStateSnapshotMetricManager(baseConfig, metricGroup);
        var statusRecorder =
                StatusRecorder.createForFlinkStateSnapshot(
                        reconciliationClient, metricManager, listeners);
        var eventRecorder = EventRecorder.create(reconciliationClient, listeners);
        var reconciler = new StateSnapshotReconciler(ctxFactory, eventRecorder);
        var observer = new StateSnapshotObserver(ctxFactory, eventRecorder);
        var controller =
                new FlinkStateSnapshotController(
                        validators,
                        ctxFactory,
                        reconciler,
                        observer,
                        eventRecorder,
                        metricManager,
                        statusRecorder,
                        resourceOwnership);
        registeredControllers.add(operator.register(controller, this::overrideControllerConfigs));
    }

    @VisibleForTesting
    void registerBlueGreenController() {
        var metricManager =
                MetricManager.createFlinkBlueGreenDeploymentMetricManager(baseConfig, metricGroup);
        var statusRecorder =
                StatusRecorder.createForFlinkBlueGreenDeployment(
                        reconciliationClient, metricManager, listeners);
        var controller =
                new FlinkBlueGreenDeploymentController(
                        ctxFactory, configManager, statusRecorder, resourceOwnership);
        registeredControllers.add(operator.register(controller, this::overrideControllerConfigs));
    }

    private void overrideControllerConfigs(ControllerConfigurationOverrider<?> overrider) {
        var operatorConf = configManager.getOperatorConfiguration();
        var watchNamespaces = operatorConf.getWatchedNamespaces();
        LOG.info("Configuring operator to watch the following namespaces: {}.", watchNamespaces);
        overrider.settingNamespaces(operatorConf.getWatchedNamespaces());

        overrider.withRetry(operatorConf.getRetryConfiguration());
        overrider.withRateLimiter(operatorConf.getRateLimiter());

        var labelSelector = operatorConf.getLabelSelector();
        LOG.info(
                "Configuring operator to select custom resources with the {} labels.",
                labelSelector);
        overrider.withLabelSelector(labelSelector);
        if (shardingConfiguration.isEnabled()) {
            overrider.withGenericFilter(resourceOwnership::isOwner);
        }
    }

    private void enqueueNewlyOwnedResources(ShardOwnershipChange ownershipChange) {
        registeredControllers.forEach(
                registeredController -> {
                    if (registeredController instanceof Controller<?>) {
                        PrimaryResourceEnqueuer.enqueue(
                                (Controller<?>) registeredController, ownershipChange);
                    } else {
                        LOG.warn(
                                "Cannot enqueue newly owned resources for unsupported controller type {}.",
                                registeredController.getClass().getName());
                    }
                });
    }

    private boolean invalidateAutoscalerLocalState(HasMetadata resource) {
        return invalidateAutoscalerLocalState(resource, deploymentAutoscaler, sessionJobAutoscaler);
    }

    @VisibleForTesting
    static boolean invalidateAutoscalerLocalState(
            HasMetadata resource,
            @Nullable
                    JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext> deploymentAutoscaler,
            @Nullable
                    JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext>
                            sessionJobAutoscaler) {
        JobAutoScaler<ResourceID, KubernetesJobAutoScalerContext> autoscaler = null;
        if (resource instanceof FlinkDeployment) {
            autoscaler = deploymentAutoscaler;
        } else if (resource instanceof FlinkSessionJob) {
            autoscaler = sessionJobAutoscaler;
        }
        if (autoscaler != null) {
            autoscaler.invalidateLocalState(ResourceID.fromResource(resource));
            return true;
        }
        return false;
    }

    private void invalidateLostResources(ShardOwnershipLoss ownershipLoss) {
        registeredControllers.forEach(
                registeredController -> {
                    if (registeredController instanceof Controller<?>) {
                        invalidateLostResources(
                                (Controller<?>) registeredController, ownershipLoss);
                    }
                });
    }

    private <P extends HasMetadata> void invalidateLostResources(
            Controller<P> controller, ShardOwnershipLoss ownershipLoss) {
        controller
                .eventSourceContext()
                .getPrimaryCache()
                .list(ownershipLoss::includes)
                .forEach(this::invalidateAutoscalerLocalState);
    }

    public void run() {
        registerDeploymentController();
        registerSessionJobController();
        registerSnapshotController();
        registerBlueGreenController();
        if (shardingRuntime == null) {
            operator.installShutdownHook(
                    baseConfig.get(KubernetesOperatorConfigOptions.OPERATOR_TERMINATION_TIMEOUT));
        } else {
            Runtime.getRuntime().addShutdownHook(new Thread(this::stop));
        }
        operator.start();
        if (shardingRuntime != null) {
            try {
                shardingRuntime.start();
            } catch (RuntimeException startupFailure) {
                try {
                    operator.stop();
                } catch (RuntimeException stopFailure) {
                    startupFailure.addSuppressed(stopFailure);
                }
                try {
                    shardingRuntime.close();
                } catch (RuntimeException shardingStopFailure) {
                    startupFailure.addSuppressed(shardingStopFailure);
                }
                closeCanaryResourceManagers();
                if (closeReconciliationClient) {
                    try {
                        reconciliationClient.close();
                    } catch (RuntimeException clientCloseFailure) {
                        startupFailure.addSuppressed(clientCloseFailure);
                    }
                }
                if (mutationFencing != null) {
                    mutationFencing.close();
                }
                throw startupFailure;
            }
        }
        if (operatorHealthService != null) {
            HealthProbe.INSTANCE.setRuntimeInfo(operator.getRuntimeInfo());
            Runtime.getRuntime().addShutdownHook(new Thread(operatorHealthService::stop));
            operatorHealthService.start();
        }
    }

    public void stop() {
        RuntimeException stopFailure = null;
        if (shardingRuntime != null) {
            Duration timeout = shutdownPhaseTimeout();
            try {
                if (!shardingRuntime.drainAndAwait(timeout)) {
                    LOG.warn("Could not drain reconciliation shard ownership within {}.", timeout);
                }
            } catch (RuntimeException drainFailure) {
                stopFailure = drainFailure;
            }
        }
        try {
            operator.stop();
        } catch (RuntimeException operatorStopFailure) {
            if (stopFailure == null) {
                stopFailure = operatorStopFailure;
            } else {
                stopFailure.addSuppressed(operatorStopFailure);
            }
        } finally {
            if (shardingRuntime != null) {
                try {
                    shardingRuntime.close();
                } catch (RuntimeException shardingStopFailure) {
                    if (stopFailure == null) {
                        stopFailure = shardingStopFailure;
                    } else {
                        stopFailure.addSuppressed(shardingStopFailure);
                    }
                }
            }
            closeCanaryResourceManagers();
            if (closeReconciliationClient) {
                try {
                    reconciliationClient.close();
                } catch (RuntimeException clientCloseFailure) {
                    if (stopFailure == null) {
                        stopFailure = clientCloseFailure;
                    } else {
                        stopFailure.addSuppressed(clientCloseFailure);
                    }
                }
            }
            if (mutationFencing != null) {
                mutationFencing.close();
            }
        }
        if (stopFailure != null) {
            throw stopFailure;
        }
    }

    private void closeCanaryResourceManagers() {
        canaryResourceManagers.forEach(
                canaryResourceManager -> {
                    HealthProbe.INSTANCE.unregisterCanaryResourceManager(canaryResourceManager);
                    canaryResourceManager.close();
                });
    }

    private Duration shutdownPhaseTimeout() {
        Duration configured =
                baseConfig.get(KubernetesOperatorConfigOptions.OPERATOR_TERMINATION_TIMEOUT);
        if (!shardingConfiguration.isEnabled()) {
            return configured;
        }
        return Duration.ofMillis(Math.max(1, configured.toMillis() / 2));
    }

    public static void main(String... args) {
        EnvUtils.logEnvironmentInfo(LOG, "Flink Kubernetes Operator", args);
        new FlinkOperator(null).run();
    }
}
